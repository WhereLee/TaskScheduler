package com.scheduler.server.delay;

import com.scheduler.core.timewheel.HierarchicalWheelTimer;
import com.scheduler.core.timewheel.Timeout;
import com.scheduler.server.cluster.LeaderElector;
import com.scheduler.server.dispatch.TriggerDispatcher;
import com.scheduler.server.entity.SchedExecLog;
import com.scheduler.server.entity.SchedTask;
import com.scheduler.server.mapper.SchedExecLogMapper;
import com.scheduler.server.mapper.SchedTaskMapper;
import com.scheduler.core.spi.ExecLogRecorder;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 延时任务服务
 * 管理时间轮与调度系统的集成
 */
@Slf4j
@Service
public class DelayedTaskService {

    private final SchedTaskMapper taskMapper;
    private final SchedExecLogMapper execLogMapper;
    private final ExecLogRecorder execLogRecorder;
    private final TriggerDispatcher triggerDispatcher;
    private final LeaderElector leaderElector;

    private HierarchicalWheelTimer timer;
    private ScheduledExecutorService recoveryScheduler;
    /** execLogId → Timeout 映射（用于取消） */
    private final Map<Long, Timeout> timeoutMap = new ConcurrentHashMap<>();

    public DelayedTaskService(SchedTaskMapper taskMapper,
                              SchedExecLogMapper execLogMapper,
                              ExecLogRecorder execLogRecorder,
                              TriggerDispatcher triggerDispatcher,
                              LeaderElector leaderElector) {
        this.taskMapper = taskMapper;
        this.execLogMapper = execLogMapper;
        this.execLogRecorder = execLogRecorder;
        this.triggerDispatcher = triggerDispatcher;
        this.leaderElector = leaderElector;
    }

    @PostConstruct
    public void init() {
        timer = new HierarchicalWheelTimer();
        timer.start();
        // 启动 10 秒后恢复未完成的延时任务
        recoveryScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "delayed-task-recovery");
            t.setDaemon(true);
            return t;
        });
        recoveryScheduler.schedule(this::recoverDelayedTasks, 10, TimeUnit.SECONDS);
        // 挂钩 Leader 晋升事件：Follower 中途晋升后也要接管死掉 Leader 的延时任务
        // （否则恢复只在启动时跑一次，晋升节点永远不会接管）
        leaderElector.addListener(new LeaderElector.LeaderChangeListener() {
            @Override
            public void onBecomeLeader(long token) {
                recoveryScheduler.schedule(() -> recoverDelayedTasks(), 3, TimeUnit.SECONDS);
            }
        });
        log.info("DelayedTaskService 初始化完成");
    }

    @PreDestroy
    public void destroy() {
        if (recoveryScheduler != null) recoveryScheduler.shutdown();
        if (timer != null) timer.stop();
    }

    /**
     * 提交延时任务
     */
    public void submitDelayed(long taskId, long delaySeconds) {
        submitDelayed(taskId, delaySeconds, null);
    }

    /**
     * 提交延时任务（支持本次投递的临时参数覆盖，null = 用任务默认参数）。
     * 注意：覆盖参数只在本次内存调度中生效（闭包捕获任务对象）；
     * Leader 重启/切换后走 recoverDelayedTasks 恢复时回退 DB 任务默认参数。
     */
    public void submitDelayed(long taskId, long delaySeconds, String taskParamsOverride) {
        SchedTask task = taskMapper.selectById(taskId);
        if (task == null) {
            log.error("延时任务提交失败：任务 {} 不存在", taskId);
            return;
        }
        if (taskParamsOverride != null) {
            task.setTaskParams(taskParamsOverride);
        }

        LocalDateTime now = LocalDateTime.now();
        LocalDateTime expectedRunTime = now.plusSeconds(delaySeconds);

        // 写执行日志（WAITING）
        long execLogId = execLogRecorder.insertWaiting(taskId, now);

        // 更新 expected_run_time
        SchedExecLog logUpdate = new SchedExecLog();
        logUpdate.setId(execLogId);
        logUpdate.setTriggerTime(expectedRunTime); // 用 expected_run_time 代替 trigger_time
        execLogMapper.updateById(logUpdate);

        // 入时间轮
        long delayMs = delaySeconds * 1000L;
        Timeout timeout = timer.schedule(() -> {
            timeoutMap.remove(execLogId);
            SchedExecLog execLog = execLogMapper.selectById(execLogId);
            if (execLog == null || !"WAITING".equals(execLog.getStatus())) {
                log.info("延时任务已取消或已处理: execLogId={}", execLogId);
                return;
            }
            triggerDispatcher.dispatch(task, execLog);
        }, delayMs);

        timeoutMap.put(execLogId, timeout);
        log.info("延时任务提交: taskId={}, delay={}s, execLogId={}", taskId, delaySeconds, execLogId);
    }

    /**
     * 重启恢复/晋升接管：扫描 WAITING 的延时任务重新入轮（仅 Leader，防止多实例重复调度）
     * 覆盖两类：DELAYED 任务（手动提交延时）+ API 任务（/api/internal/submit 带延时投递）
     */
    private void recoverDelayedTasks() {
        if (!leaderElector.isLeader()) return;
        try {
            // 查找 WAITING 状态且 trigger_time（即 expected_run_time）在未来或刚过期的延时任务
            var wrapper = new com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper<SchedExecLog>()
                    .eq(SchedExecLog::getStatus, "WAITING")
                    .isNotNull(SchedExecLog::getTriggerTime);
            List<SchedExecLog> waitingLogs = execLogMapper.selectList(wrapper);

            int recovered = 0;
            for (SchedExecLog execLog : waitingLogs) {
                SchedTask task = taskMapper.selectById(execLog.getTaskId());
                if (task == null) continue;
                String tt = task.getTriggerType();
                if (!"DELAYED".equals(tt) && !"API".equals(tt)) continue;

                LocalDateTime expectedRun = execLog.getTriggerTime();
                long delayMs = java.time.Duration.between(LocalDateTime.now(), expectedRun).toMillis();
                if (delayMs < 0) delayMs = 0; // 已过期，立即执行

                final long finalDelayMs = delayMs;
                final SchedTask finalTask = task;
                Timeout timeout = timer.schedule(() -> {
                    timeoutMap.remove(execLog.getId());
                    SchedExecLog log_ = execLogMapper.selectById(execLog.getId());
                    if (log_ != null && "WAITING".equals(log_.getStatus())) {
                        triggerDispatcher.dispatch(finalTask, log_);
                    }
                }, delayMs);

                timeoutMap.put(execLog.getId(), timeout);
                recovered++;
            }
            if (recovered > 0) {
                log.info("延时任务恢复: {} 个任务重新入轮", recovered);
            }
        } catch (Exception e) {
            log.error("延时任务恢复异常: {}", e.getMessage(), e);
        }
    }
}
