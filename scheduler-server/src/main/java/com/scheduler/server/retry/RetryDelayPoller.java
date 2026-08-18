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
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RetryDelayPoller {

    private static final String RETRY_QUEUE_KEY = "sched:retry_delay_queue";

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
                try {
                    // ZREM 原子抢占
                    Long removed = redis.opsForZSet().remove(RETRY_QUEUE_KEY, member);
                    if (removed == null || removed == 0) {
                        // 被其他实例抢走
                        continue;
                    }

                    // 解析 member: "execLogId:retryRound"
                    String[] parts = member.split(":");
                    long execLogId = Long.parseLong(parts[0]);
                    int retryRound = Integer.parseInt(parts[1]);

                    SchedExecLog execLog = execLogMapper.selectById(execLogId);
                    if (execLog == null) continue;

                    SchedTask task = taskMapper.selectById(execLog.getTaskId());
                    if (task == null) continue;

                    // 更新日志状态为 DISPATCHED（重新分发）
                    execLog.setRetryRound(retryRound);
                    execLog.setStatus("DISPATCHED");
                    execLog.setDispatchTime(LocalDateTime.now());
                    execLogMapper.updateById(execLog);

                    // 重新分发
                    triggerDispatcher.dispatch(task, execLog);
                    log.info("重试分发：execLogId={}, retryRound={}", execLogId, retryRound);
                } catch (Exception e) {
                    log.error("重试消费异常: member={}, error={}", member, e.getMessage(), e);
                }
            }
        } catch (Exception e) {
            log.error("RetryDelayPoller 异常: {}", e.getMessage(), e);
        }
    }
}
