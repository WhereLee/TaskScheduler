package com.scheduler.server.config;

import com.scheduler.core.spi.TaskLoader;
import com.scheduler.server.entity.SchedTask;
import com.scheduler.server.mapper.SchedTaskMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.List;

/**
 * TaskLoader 的 MyBatis-Plus 实现
 * 将数据库查询代理到 SchedTaskMapper
 */
@Component
@RequiredArgsConstructor
public class TaskLoaderImpl implements TaskLoader {

    private final SchedTaskMapper taskMapper;

    @Override
    public List<SchedTaskInfo> selectDueTasks(LocalDateTime now) {
        List<SchedTask> tasks = taskMapper.selectDueTasks(now);
        return tasks.stream().map(this::toInfo).toList();
    }

    @Override
    public boolean casUpdateNextTrigger(long taskId, LocalDateTime oldNextTrigger, LocalDateTime newNextTrigger) {
        return taskMapper.casUpdateNextTrigger(taskId, oldNextTrigger, newNextTrigger) > 0;
    }

    private SchedTaskInfo toInfo(SchedTask t) {
        return new SchedTaskInfo(
                t.getId(), t.getTaskName(), t.getTaskGroup(),
                t.getJobHandler(), t.getTriggerType(), t.getCronExpr(),
                t.getFixedInterval(), t.getTaskParams(), t.getStatus(),
                t.getNextTriggerTime(), t.getTimeoutSeconds()
        );
    }
}
