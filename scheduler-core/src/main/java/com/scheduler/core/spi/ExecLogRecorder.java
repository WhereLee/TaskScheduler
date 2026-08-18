package com.scheduler.core.spi;

import java.time.LocalDateTime;

/**
 * 执行日志记录接口（Phase 1 由 scheduler-server 的 Mapper 实现注入）
 */
public interface ExecLogRecorder {

    /**
     * 插入一条执行日志（WAITING 状态）
     *
     * @return 日志 ID
     */
    long insertWaiting(long taskId, LocalDateTime triggerTime);

    /**
     * 更新日志状态为 RUNNING
     */
    void updateRunning(long execLogId, LocalDateTime startTime);

    /**
     * 更新日志状态为终态（SUCCESS/FAILED/TIMEOUT）
     */
    void updateResult(long execLogId, String status, String execLogText, String errorMsg, LocalDateTime endTime);
}
