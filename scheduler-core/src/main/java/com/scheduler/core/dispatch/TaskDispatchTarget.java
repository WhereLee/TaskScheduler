package com.scheduler.core.dispatch;

import com.scheduler.core.spi.TaskLoader.SchedTaskInfo;

import java.time.LocalDateTime;

/**
 * 任务分发目标接口
 * Phase 1：LocalExecutor 实现（进程内执行）
 * Phase 2：TriggerDispatcher 实现（HTTP 分发到 Worker）
 * 通过接口解耦调度引擎与执行方式
 */
public interface TaskDispatchTarget {

    /**
     * 分发任务执行
     *
     * @param task      任务信息
     * @param execLogId 已创建的执行日志 ID
     * @param triggerTime 触发时间
     */
    void dispatch(SchedTaskInfo task, long execLogId, LocalDateTime triggerTime);
}
