package com.scheduler.core.trigger;

import com.scheduler.common.enums.TriggerType;
import com.scheduler.core.dispatch.TaskDispatchTarget;
import com.scheduler.core.spi.ExecLogRecorder;
import com.scheduler.core.spi.LeaderGate;
import com.scheduler.core.spi.TaskLoader;
import com.scheduler.core.spi.TaskLoader.SchedTaskInfo;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.support.CronExpression;

import java.time.LocalDateTime;
import java.util.Collections;
import java.util.List;

/**
 * 调度扫描线程：每秒扫描一次启用状态的任务，触发到期任务
 * 单线程执行，避免并发重复触发；tick 内部异常 catch 不中断调度线程
 * Phase 2：执行出口改为 TaskDispatchTarget（由 TriggerDispatcher 实现）
 */
@Slf4j
public class TriggerScanner {

    private final TaskLoader taskLoader;
    private final ExecLogRecorder execLogRecorder;
    private final TaskDispatchTarget dispatchTarget;
    private final LeaderGate leaderGate;

    public TriggerScanner(TaskLoader taskLoader, ExecLogRecorder execLogRecorder,
                          TaskDispatchTarget dispatchTarget, LeaderGate leaderGate) {
        this.taskLoader = taskLoader;
        this.execLogRecorder = execLogRecorder;
        this.dispatchTarget = dispatchTarget;
        this.leaderGate = leaderGate;
    }

    /**
     * 每秒执行一次（由 SchedulerConfig 中的 ScheduledExecutorService 驱动）
     */
    public void tick() {
        // Leader 门禁：Follower 不扫描
        if (!leaderGate.isLeader()) return;
        try {
            LocalDateTime now = LocalDateTime.now().withNano(0);
            List<SchedTaskInfo> dueTasks = taskLoader.selectDueTasks(now);
            if (dueTasks == null) dueTasks = Collections.emptyList();

            for (SchedTaskInfo task : dueTasks) {
                try {
                    LocalDateTime nextTrigger = calcNext(task, now);
                    if (nextTrigger == null) {
                        // 触发时间计算失败（cron/fixedInterval 非法等）：
                        // 必须推进 next_trigger_time，否则任务永远处于 due 状态，
                        // 每秒被重复触发、重复写日志。清空后该任务不再被扫描，
                        // 由用户修正配置后重新启用。
                        log.warn("任务 {} 无下次触发时间（配置非法？），清空 next_trigger_time 停用自动调度", task.id());
                        taskLoader.casUpdateNextTrigger(task.id(), task.nextTriggerTime(), null);
                        continue;
                    }

                    boolean won = taskLoader.casUpdateNextTrigger(task.id(), task.nextTriggerTime(), nextTrigger);
                    if (!won) {
                        log.debug("任务 {} CAS 抢占失败，跳过", task.id());
                        continue;
                    }

                    // 写执行日志（WAITING）
                    long execLogId = execLogRecorder.insertWaiting(task.id(), now);

                    // Phase 2：分发到 Worker（替代 Phase 1 的 localExecutor.submit）
                    dispatchTarget.dispatch(task, execLogId, now);
                } catch (Exception e) {
                    log.error("处理任务 {} 异常: {}", task.id(), e.getMessage(), e);
                }
            }
        } catch (Exception e) {
            log.error("TriggerScanner.tick() 异常: {}", e.getMessage(), e);
        }
    }

    /**
     * 计算下次触发时间
     */
    LocalDateTime calcNext(SchedTaskInfo task, LocalDateTime now) {
        TriggerType type = TriggerType.valueOf(task.triggerType());
        return switch (type) {
            case CRON -> {
                if (task.cronExpr() == null) yield null;
                CronExpression cron = CronExpression.parse(task.cronExpr());
                yield cron.next(now);
            }
            case FIXED_RATE -> {
                if (task.fixedInterval() == null || task.fixedInterval() <= 0) yield null;
                yield now.plusSeconds(task.fixedInterval());
            }
            default -> null;
        };
    }
}
