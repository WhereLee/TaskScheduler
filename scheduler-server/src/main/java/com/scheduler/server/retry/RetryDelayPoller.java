package com.scheduler.server.retry;

import com.scheduler.server.entity.SchedExecLog;
import com.scheduler.server.entity.SchedTask;
import com.scheduler.server.mapper.SchedExecLogMapper;
import com.scheduler.server.mapper.SchedTaskMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.Set;

/**
 * 延时重试消费器
 * 每秒扫描 Redis ZSet 中到期的重试任务，ZREM 原子抢占后重新分发
 *
 * 可靠性：ZREM 抢占成功后若处理异常，member 归还队列（+5s 降温），
 * 防止「抢占成功 → 进程崩溃/处理失败 → 任务永久丢失」。
 * 进程级崩溃窗口（ZREM 后、归还前挂掉）由 LostLogRecovery 的 RETRY_WAITING 兜底覆盖。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RetryDelayPoller {

    private static final String RETRY_QUEUE_KEY = "sched:retry_delay_queue";
    /** 失败归还的降温延迟（毫秒），避免热循环 */
    private static final long REQUEUE_DELAY_MS = 5000;

    private final StringRedisTemplate redis;
    private final SchedExecLogMapper execLogMapper;
    private final SchedTaskMapper taskMapper;
    private final com.scheduler.server.dispatch.TriggerDispatcher triggerDispatcher;
    private final com.scheduler.core.spi.LeaderGate leaderGate;

    @Scheduled(fixedDelay = 1000)
    public void poll() {
        if (!leaderGate.isLeader()) return;

        try {
            long nowMs = System.currentTimeMillis();
            // 取出到期项（score <= now）
            Set<String> members = redis.opsForZSet().rangeByScore(RETRY_QUEUE_KEY, 0, nowMs, 0, 100);
            if (members == null || members.isEmpty()) return;

            for (String member : members) {
                // ZREM 原子抢占
                Long removed;
                try {
                    removed = redis.opsForZSet().remove(RETRY_QUEUE_KEY, member);
                } catch (Exception e) {
                    log.error("重试队列 ZREM 失败: member={}, error={}", member, e.getMessage());
                    continue; // Redis 异常时 member 仍在队列，下轮重试
                }
                if (removed == null || removed == 0) {
                    // 被其他实例抢走
                    continue;
                }

                // 抢占成功后处理失败 → 归还队列，防止任务丢失
                try {
                    process(member);
                } catch (Exception e) {
                    log.error("重试消费失败，member 归还队列: member={}, error={}", member, e.getMessage(), e);
                    try {
                        redis.opsForZSet().add(RETRY_QUEUE_KEY, member, System.currentTimeMillis() + REQUEUE_DELAY_MS);
                    } catch (Exception re) {
                        // Redis 不可用：此时日志状态仍是 RETRY_WAITING（updateById 之前失败）
                        // 或 DISPATCHED（updateById 之后失败），均由 LostLogRecovery 兜底
                        log.error("重试 member 归还失败，等待兜底扫描: member={}", member, re);
                    }
                }
            }
        } catch (Exception e) {
            log.error("RetryDelayPoller 异常: {}", e.getMessage(), e);
        }
    }

    private void process(String member) {
        // 解析 member: "execLogId:retryRound"
        String[] parts = member.split(":");
        long execLogId = Long.parseLong(parts[0]);
        int retryRound = Integer.parseInt(parts[1]);

        SchedExecLog execLog = execLogMapper.selectById(execLogId);
        if (execLog == null) {
            log.warn("重试消费：日志 {} 不存在，丢弃 member", execLogId);
            return;
        }

        SchedTask task = taskMapper.selectById(execLog.getTaskId());
        if (task == null) {
            log.warn("重试消费：任务 {} 不存在，丢弃 member", execLog.getTaskId());
            return;
        }

        // 条件流转 RETRY_WAITING → DISPATCHED 原子抢占：
        // 影响行数 0 = 状态已被其他路径改变（如死信手动重试/回调抢先），放弃分发防止重复执行
        int rows = execLogMapper.updateStatusIfMatch(execLogId, "RETRY_WAITING", "DISPATCHED",
                LocalDateTime.now(), retryRound);
        if (rows == 0) {
            log.info("重试消费：日志 {} 状态已不是 RETRY_WAITING，放弃分发", execLogId);
            return;
        }
        execLog.setRetryRound(retryRound);
        execLog.setStatus("DISPATCHED");
        execLog.setDispatchTime(LocalDateTime.now());

        // 重新分发
        triggerDispatcher.dispatch(task, execLog);
        log.info("重试分发：execLogId={}, retryRound={}", execLogId, retryRound);
    }
}
