package com.scheduler.server.config;

import com.scheduler.core.spi.ExecLogRecorder;
import com.scheduler.server.entity.SchedExecLog;
import com.scheduler.server.mapper.SchedExecLogMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;

/**
 * ExecLogRecorder 的 MyBatis-Plus 实现
 * 将执行日志写入 sched_exec_log 表
 */
@Component
@RequiredArgsConstructor
public class ExecLogRecorderImpl implements ExecLogRecorder {

    private final SchedExecLogMapper execLogMapper;

    @Override
    public long insertWaiting(long taskId, LocalDateTime triggerTime) {
        SchedExecLog log = new SchedExecLog();
        log.setTaskId(taskId);
        log.setTriggerTime(triggerTime);
        log.setShardIndex(0);
        log.setShardTotal(1);
        log.setRetryRound(0);
        log.setStatus("WAITING");
        execLogMapper.insert(log);
        return log.getId();
    }

    @Override
    public void updateRunning(long execLogId, LocalDateTime startTime) {
        SchedExecLog log = new SchedExecLog();
        log.setId(execLogId);
        log.setStatus("RUNNING");
        log.setStartTime(startTime);
        execLogMapper.updateById(log);
    }

    @Override
    public void updateResult(long execLogId, String status, String execLogText, String errorMsg, LocalDateTime endTime) {
        SchedExecLog log = new SchedExecLog();
        log.setId(execLogId);
        log.setStatus(status);
        log.setEndTime(endTime);
        if (execLogText != null) log.setExecLog(execLogText);
        if (errorMsg != null) log.setErrorMsg(errorMsg);
        execLogMapper.updateById(log);
    }
}
