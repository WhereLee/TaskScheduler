package com.scheduler.server.retry;

import com.scheduler.server.alert.AlertEngine;
import com.scheduler.server.entity.SchedDeadTask;
import com.scheduler.server.entity.SchedExecLog;
import com.scheduler.server.entity.SchedTask;
import com.scheduler.server.mapper.SchedDeadTaskMapper;
import com.scheduler.server.mapper.SchedExecLogMapper;
import com.scheduler.server.mapper.SchedTaskMapper;
import com.scheduler.server.metrics.SchedulerMetrics;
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
    /** 背压重试延时（秒）：Worker 队列满属瞬态拥堵，短延时后重投 */
    private static final long BACKPRESSURE_DELAY_SECONDS = 5;

    private final SchedExecLogMapper execLogMapper;
    private final SchedTaskMapper taskMapper;
    private final SchedDeadTaskMapper deadTaskMapper;
    private final StringRedisTemplate redis;
    private final SchedulerMetrics schedulerMetrics;
    private final AlertEngine alertEngine;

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

    /**
     * 背压型分发失败（Worker 队列满）：保底重试一次，不受 task.retryCount 约束。
     * 队列满是瞬态拥堵而非真实失败，retryCount=0 的任务不应因此直接进死信；
     * 重试一次后仍背压则回退普通编排（避免无限循环）。
     */
    public void onBackpressure(SchedExecLog execLog, String reason) {
        int round = execLog.getRetryRound() != null ? execLog.getRetryRound() : 0;
        if (round >= 1) {
            log.info("背压重试后仍拥堵，日志 {} 回退普通编排", execLog.getId());
            onFailure(execLog);
            return;
        }
        int rows = execLogMapper.updateStatusIfNotTerminal(execLog.getId(), "RETRY_WAITING", null, reason);
        if (rows == 0) {
            log.info("背压处理：日志 {} 已是终态（回调抢先），放弃", execLog.getId());
            return;
        }
        long executeAtMs = System.currentTimeMillis() + BACKPRESSURE_DELAY_SECONDS * 1000;
        redis.opsForZSet().add(RETRY_QUEUE_KEY, execLog.getId() + ":" + (round + 1), executeAtMs);
        log.info("背压重试：日志 {} 将在 {}s 后重新分发（{}）", execLog.getId(), BACKPRESSURE_DELAY_SECONDS, reason);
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

            // 条件流转：若日志已被更快的回调置为终态（如分发判定失败但 Worker 实际成功），
            // 不得再入队重试，否则覆盖成功结果 + 任务被重复执行
            int rows = execLogMapper.updateStatusIfNotTerminal(execLog.getId(), "RETRY_WAITING", null, null);
            if (rows == 0) {
                log.info("重试编排：日志 {} 已是终态（回调抢先），放弃重试", execLog.getId());
                return;
            }

            log.info("任务 {} 第 {} 轮重试，延时 {} 秒", task.getId(), currentRound + 1, delaySeconds);
            execLog.setStatus("RETRY_WAITING");

            // 投递到 Redis ZSet 延时队列
            long executeAtMs = System.currentTimeMillis() + delaySeconds * 1000;
            String member = execLog.getId() + ":" + (currentRound + 1);
            redis.opsForZSet().add(RETRY_QUEUE_KEY, member, executeAtMs);
        }
    }

    private void markAsDead(SchedExecLog execLog, SchedTask task) {
        // 条件流转 DEAD：仅非终态时才写入（防止覆盖迟到回调的 SUCCESS，造成假死信）
        int rows = execLogMapper.updateStatusIfNotTerminal(
                execLog.getId(), "DEAD", LocalDateTime.now(), execLog.getErrorMsg());
        if (rows == 0) {
            log.info("死信标记：日志 {} 已是终态（回调抢先），放弃", execLog.getId());
            return;
        }
        execLog.setStatus("DEAD");
        execLog.setEndTime(LocalDateTime.now());

        // 写死信表（uk_exec_log 唯一约束下，并发重复标记只保留一条）
        SchedDeadTask dead = new SchedDeadTask();
        dead.setTaskId(task.getId());
        dead.setExecLogId(execLog.getId());
        dead.setErrorMsg(execLog.getErrorMsg());
        dead.setHandled(0);
        try {
            deadTaskMapper.insert(dead);
        } catch (org.springframework.dao.DuplicateKeyException e) {
            log.warn("死信记录已存在（并发重复标记），忽略: taskId={}, execLogId={}", task.getId(), execLog.getId());
        }

        schedulerMetrics.recordDead();
        alertEngine.reportDeadLetter(task.getId(), execLog.getId());
        log.warn("死信记录创建：taskId={}, execLogId={}", task.getId(), execLog.getId());
    }
}
