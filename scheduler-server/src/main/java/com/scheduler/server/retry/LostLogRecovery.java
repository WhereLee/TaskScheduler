package com.scheduler.server.retry;

import com.scheduler.core.spi.LeaderGate;
import com.scheduler.server.entity.SchedExecLog;
import com.scheduler.server.mapper.SchedExecLogMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 调度中心启动时的兜底扫描
 * 1. 扫描 DISPATCHED 超过 10 分钟的记录（worker 回调丢失/调度中心重启期间错过回调）
 *    → 主动调 RetryOrchestrator.onFailure 重新编排
 * 2. 扫描 RETRY_WAITING 超过 10 分钟且 member 已不在 Redis ZSet 的记录
 *    （RetryDelayPoller ZREM 抢占成功但进程崩溃的丢失窗口）→ 重新入队
 *
 * 仅在 Leader 节点执行，防止多实例并发兜底导致重复编排/重复死信。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class LostLogRecovery {

    private static final String RETRY_QUEUE_KEY = "sched:retry_delay_queue";

    private final SchedExecLogMapper execLogMapper;
    private final RetryOrchestrator retryOrchestrator;
    private final StringRedisTemplate redis;
    private final LeaderGate leaderGate;

    private ScheduledExecutorService startupScheduler;

    @jakarta.annotation.PostConstruct
    public void init() {
        // 启动后延迟 10 秒执行一次兜底扫描
        startupScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "lost-log-recovery");
            t.setDaemon(true);
            return t;
        });
        startupScheduler.schedule(this::recover, 10, TimeUnit.SECONDS);
    }

    @jakarta.annotation.PreDestroy
    public void destroy() {
        if (startupScheduler != null) startupScheduler.shutdown();
    }

    /**
     * 每 10 分钟扫描一次悬挂日志（仅 Leader）
     */
    @Scheduled(fixedDelay = 600000)
    public void recover() {
        if (!leaderGate.isLeader()) return;
        try {
            LocalDateTime threshold = LocalDateTime.now().minusMinutes(10);

            // 1) DISPATCHED 悬挂日志 → 重新编排
            var dispatchedWrapper = new com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper<SchedExecLog>()
                    .eq(SchedExecLog::getStatus, "DISPATCHED")
                    .lt(SchedExecLog::getDispatchTime, threshold);
            List<SchedExecLog> lostLogs = execLogMapper.selectList(dispatchedWrapper);

            if (!lostLogs.isEmpty()) {
                log.warn("兜底扫描：发现 {} 条 DISPATCHED 悬挂日志，开始重试编排", lostLogs.size());
                for (SchedExecLog log_ : lostLogs) {
                    try {
                        retryOrchestrator.onFailure(log_);
                    } catch (Exception e) {
                        log.error("兜底处理日志 {} 失败: {}", log_.getId(), e.getMessage());
                    }
                }
            }

            // 2) RETRY_WAITING 丢失窗口恢复（ZREM 后进程崩溃）
            recoverLostRetryWaiting(threshold);

            if (lostLogs.isEmpty()) {
                log.info("兜底扫描：无悬挂日志");
            }
        } catch (Exception e) {
            log.error("兜底扫描异常: {}", e.getMessage(), e);
        }
    }

    /**
     * 恢复 RETRY_WAITING 状态中、member 已不在重试队列的日志（重新入队立即到期）
     * 仅处理 dispatch_time 非空的记录：重试分发的日志才可能经历 ZREM 丢失窗口，
     * 首次分发失败进入 RETRY_WAITING 的日志 dispatch_time 为空，member 正常在队列中。
     */
    private void recoverLostRetryWaiting(LocalDateTime threshold) {
        try {
            var wrapper = new com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper<SchedExecLog>()
                    .eq(SchedExecLog::getStatus, "RETRY_WAITING")
                    .isNotNull(SchedExecLog::getDispatchTime)
                    .lt(SchedExecLog::getDispatchTime, threshold);
            List<SchedExecLog> waitingLogs = execLogMapper.selectList(wrapper);

            int recovered = 0;
            for (SchedExecLog log_ : waitingLogs) {
                int nextRound = (log_.getRetryRound() != null ? log_.getRetryRound() : 0) + 1;
                String member = log_.getId() + ":" + nextRound;
                // member 仍在队列（正常等待退避到期）→ 跳过
                Double score = redis.opsForZSet().score(RETRY_QUEUE_KEY, member);
                if (score != null) continue;
                // 丢失恢复：立即到期重新入队
                redis.opsForZSet().add(RETRY_QUEUE_KEY, member, System.currentTimeMillis());
                recovered++;
                log.warn("恢复丢失的重试 member: {}", member);
            }
            if (recovered > 0) {
                log.warn("兜底扫描：恢复 {} 条丢失的重试任务", recovered);
            }
        } catch (Exception e) {
            log.error("RETRY_WAITING 丢失恢复扫描异常: {}", e.getMessage(), e);
        }
    }
}
