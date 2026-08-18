package com.scheduler.server.retry;

import com.scheduler.server.entity.SchedDeadTask;
import com.scheduler.server.entity.SchedExecLog;
import com.scheduler.server.entity.SchedTask;
import com.scheduler.server.mapper.SchedDeadTaskMapper;
import com.scheduler.server.mapper.SchedExecLogMapper;
import com.scheduler.server.mapper.SchedTaskMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;

/**
 * 失败重试编排器
 * 回调失败 / 分发失败时调用，决定重试还是进死信
 * 延时重试使用 Redis ZSet 实现（score=执行时间戳ms，member=execLogId:retryRound）
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RetryOrchestrator {

    private static final String RETRY_QUEUE_KEY = "sched:retry_delay_queue";
    /** 指数退避上限：3600 秒 */
    private static final long MAX_DELAY_SECONDS = 3600;

    private final SchedExecLogMapper execLogMapper;
    private final SchedTaskMapper taskMapper;
    private final SchedDeadTaskMapper deadTaskMapper;
    private final StringRedisTemplate redis;

    /**
     * 回调失败时调用
     */
    public void onFailure(SchedExecLog execLog) {
        SchedTask task = taskMapper.selectById(execLog.getTaskId());
        if (task == null) {
            log.error("重试编排：任务 {} 不存在", execLog.getTaskId());
            return;
        }
        handleRetryOrDead(execLog, task);
    }

    /**
     * 分发失败时调用（HTTP 失败/无可用 Worker）
     */
    public void onDispatchFailure(long execLogId, long taskId, int retryRound) {
        SchedExecLog execLog = execLogMapper.selectById(execLogId);
        if (execLog == null) return;
        execLog.setRetryRound(retryRound);
        onFailure(execLog);
    }

    private void handleRetryOrDead(SchedExecLog execLog, SchedTask task) {
        int retryCount = task.getRetryCount() != null ? task.getRetryCount() : 0;
        int retryInterval = task.getRetryInterval() != null ? task.getRetryInterval() : 5;
        int currentRound = execLog.getRetryRound() != null ? execLog.getRetryRound() : 0;

        if (currentRound >= retryCount) {
            // 重试耗尽 → 进死信
            log.info("任务 {} 重试耗尽（{}/{}），进入死信", task.getId(), currentRound, retryCount);
            markAsDead(execLog, task);
        } else {
            // 计算指数退避延时：retryInterval * 2^retryRound
            long delaySeconds = (long) (retryInterval * Math.pow(2, currentRound));
            delaySeconds = Math.min(delaySeconds, MAX_DELAY_SECONDS);

            log.info("任务 {} 第 {} 轮重试，延时 {} 秒", task.getId(), currentRound + 1, delaySeconds);

            // 更新日志状态为 RETRY_WAITING
            execLog.setStatus("RETRY_WAITING");
            execLogMapper.updateById(execLog);

            // 投递到 Redis ZSet 延时队列
            long executeAtMs = System.currentTimeMillis() + delaySeconds * 1000;
            String member = execLog.getId() + ":" + (currentRound + 1);
            redis.opsForZSet().add(RETRY_QUEUE_KEY, member, executeAtMs);
        }
    }

    private void markAsDead(SchedExecLog execLog, SchedTask task) {
        // 更新日志终态
        execLog.setStatus("DEAD");
        execLog.setEndTime(LocalDateTime.now());
        execLogMapper.updateById(execLog);

        // 写死信表
        SchedDeadTask dead = new SchedDeadTask();
        dead.setTaskId(task.getId());
        dead.setExecLogId(execLog.getId());
        dead.setErrorMsg(execLog.getErrorMsg());
        dead.setHandled(0);
        deadTaskMapper.insert(dead);

        log.warn("死信记录创建：taskId={}, execLogId={}", task.getId(), execLog.getId());
    }
}
