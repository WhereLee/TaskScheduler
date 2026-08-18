package com.scheduler.server.cluster;

import com.scheduler.core.spi.LeaderGate;
import jakarta.annotation.PostConstruct;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.net.InetAddress;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Leader 选举器
 * 实现 SETNX + Fencing Token 选举、Lua 续期、故障自动晋升、脑裂防护
 *
 * 脑裂场景还原：
 * T1: A 是 Leader（token=5），分发任务 X 给 Worker，随后 A 发生长时间 GC 停顿
 * T2: A 的锁过期，B 抢到锁晋升 Leader（token=6），重新分发任务 X
 * T3: A 从 GC 恢复，仍以为自己是 Leader，收到 Worker 对任务 X 的回调
 * T4: A 尝试更新日志 → SQL 条件 fencing_token <= 5 不满足（B 已写入 6）→ 更新 0 行
 * T5: A 下一次 renew() 发现锁丢失 → 降级为 Follower
 */
@Slf4j
@Component
public class LeaderElector implements LeaderGate {

    private static final String LEADER_KEY = "sched:leader";
    private static final String TOKEN_KEY = "sched:fencing_token";

    private final StringRedisTemplate redis;

    @Getter
    private final String nodeId;

    @Getter
    private volatile boolean leader = false;

    @Getter
    private volatile long currentToken = -1;

    private final long lockTtlSeconds;

    /** 续期 Lua 脚本：if GET key == expected then EXPIRE key ttl return 1 else return 0 */
    private final DefaultRedisScript<Long> renewScript;

    private final List<LeaderChangeListener> listeners = new CopyOnWriteArrayList<>();

    public LeaderElector(StringRedisTemplate redis,
                          @org.springframework.beans.factory.annotation.Value("${scheduler.cluster.node-id:}") String configNodeId,
                          @org.springframework.beans.factory.annotation.Value("${scheduler.cluster.leader-lock-ttl:10}") long lockTtlSeconds) {
        this.redis = redis;
        this.lockTtlSeconds = lockTtlSeconds;
        this.nodeId = generateNodeId(configNodeId);

        // Lua 续期脚本
        this.renewScript = new DefaultRedisScript<>();
        renewScript.setScriptText(
                "if redis.call('GET', KEYS[1]) == ARGV[1] then " +
                "  redis.call('EXPIRE', KEYS[1], ARGV[2]) " +
                "  return 1 " +
                "else " +
                "  return 0 " +
                "end");
        renewScript.setResultType(Long.class);
    }

    @PostConstruct
    public void init() {
        log.info("LeaderElector 初始化: nodeId={}", nodeId);
    }

    /**
     * 每秒执行：Leader 续期 / Follower 抢锁
     * Redis 异常（renew 抛异常）时保守降级：宁可放弃 Leader 身份，
     * 也不能在锁已过期的情况下继续调度（双主脑裂风险）。
     */
    @Scheduled(fixedDelayString = "${scheduler.cluster.election-interval:1000}")
    public void tryAcquireOrRenew() {
        try {
            if (leader) {
                renew();
            } else {
                attemptTakeover();
            }
        } catch (Exception e) {
            log.error("选举异常: {}", e.getMessage(), e);
            if (leader) {
                demote();
            }
        }
    }

    /**
     * Follower 尝试抢锁晋升
     */
    private void attemptTakeover() {
        // 1. 原子递增 fencing token
        Long token = redis.opsForValue().increment(TOKEN_KEY);
        if (token == null) return;

        // 2. SETNX + EX（不存在才设置 + 过期时间）
        String value = nodeId + ":" + token;
        Boolean won = redis.opsForValue().setIfAbsent(LEADER_KEY, value, Duration.ofSeconds(lockTtlSeconds));
        if (Boolean.TRUE.equals(won)) {
            this.currentToken = token;
            this.leader = true;
            log.warn("⚡ 本节点晋升为 Leader: nodeId={}, token={}", nodeId, token);
            listeners.forEach(l -> l.onBecomeLeader(token));
        }
    }

    /**
     * Leader 续期（Lua 脚本保证原子性：校验 value 是自己才 EXPIRE）
     */
    private void renew() {
        String expected = nodeId + ":" + currentToken;
        Long result = redis.execute(renewScript,
                Collections.singletonList(LEADER_KEY),
                expected, String.valueOf(lockTtlSeconds));
        if (result == null || result == 0) {
            // 锁被抢走或过期 → 降级为 Follower
            demote();
        }
    }

    /**
     * 统一降级：清空 Leader 状态并通知监听器
     */
    private void demote() {
        this.leader = false;
        this.currentToken = -1;
        log.error("🔻 Leader 身份丢失，降级为 Follower");
        listeners.forEach(LeaderChangeListener::onLoseLeadership);
    }

    @Override
    public boolean isLeader() {
        return leader;
    }

    public long currentToken() {
        return leader ? currentToken : -1;
    }

    public void addListener(LeaderChangeListener listener) {
        listeners.add(listener);
    }

    /**
     * nodeId 生成规则：{ip}-{port}-{随机后缀}
     */
    private String generateNodeId(String configNodeId) {
        if (configNodeId != null && !configNodeId.isBlank() && !configNodeId.contains("${")) {
            return configNodeId;
        }
        try {
            String ip = InetAddress.getLocalHost().getHostAddress();
            String port = System.getProperty("server.port", "9000");
            String suffix = UUID.randomUUID().toString().substring(0, 4);
            return ip + "-" + port + "-" + suffix;
        } catch (Exception e) {
            return "unknown-" + UUID.randomUUID().toString().substring(0, 8);
        }
    }

    /**
     * Leader 变更监听器
     */
    public interface LeaderChangeListener {
        default void onBecomeLeader(long token) {}
        default void onLoseLeadership() {}
    }
}
