package com.scheduler.server.service;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.metadata.IPage;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.scheduler.common.enums.TriggerType;
import com.scheduler.common.exception.BizException;
import com.scheduler.common.model.ErrorCode;
import com.scheduler.common.util.CronUtils;
import com.scheduler.core.spi.ExecLogRecorder;
import com.scheduler.server.dispatch.TriggerDispatcher;
import com.scheduler.server.entity.SchedExecLog;
import com.scheduler.server.entity.SchedTask;
import com.scheduler.server.mapper.SchedTaskMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.scheduling.support.CronExpression;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;

/**
 * 任务 CRUD 服务
 * Phase 2：手动触发改为通过 TriggerDispatcher 分发
 */
@Service
@RequiredArgsConstructor
public class TaskService {

    private final SchedTaskMapper taskMapper;
    private final ExecLogRecorder execLogRecorder;
    private final TriggerDispatcher triggerDispatcher;

    @Transactional
    public SchedTask create(SchedTask task) {
        if (task.getTaskName() == null || task.getTaskName().isBlank()
                || task.getTaskName().length() > 128) {
            throw new BizException(ErrorCode.PARAM_ERROR, "taskName 非空且不超过 128 字符");
        }
        if (task.getJobHandler() == null || task.getJobHandler().isBlank()) {
            throw new BizException(ErrorCode.PARAM_ERROR, "jobHandler 不能为空");
        }
        TriggerType type;
        try {
            type = TriggerType.valueOf(task.getTriggerType());
        } catch (IllegalArgumentException e) {
            throw new BizException(ErrorCode.PARAM_ERROR, "triggerType 不合法");
        }
        if (type == TriggerType.CRON) {
            if (!CronUtils.isValid(task.getCronExpr())) {
                throw new BizException(ErrorCode.PARAM_ERROR, "cronExpr 不合法");
            }
        }
        if (type == TriggerType.FIXED_RATE) {
            if (task.getFixedInterval() == null
                    || task.getFixedInterval() < 1
                    || task.getFixedInterval() > 86400) {
                throw new BizException(ErrorCode.PARAM_ERROR, "fixedInterval 必须在 [1, 86400] 范围");
            }
        }
        String group = task.getTaskGroup() == null ? "DEFAULT" : task.getTaskGroup();
        task.setTaskGroup(group);
        LambdaQueryWrapper<SchedTask> wrapper = new LambdaQueryWrapper<SchedTask>()
                .eq(SchedTask::getTaskName, task.getTaskName())
                .eq(SchedTask::getTaskGroup, group);
        if (taskMapper.selectCount(wrapper) > 0) {
            throw new BizException(ErrorCode.TASK_DUPLICATE);
        }
        if (task.getRouteStrategy() == null) task.setRouteStrategy("ROUND_ROBIN");
        if (task.getShardCount() == null) task.setShardCount(1);
        if (task.getRetryCount() == null) task.setRetryCount(0);
        if (task.getRetryInterval() == null) task.setRetryInterval(5);
        if (task.getTimeoutSeconds() == null) task.setTimeoutSeconds(300);
        if (task.getBlockStrategy() == null) task.setBlockStrategy("SERIAL");
        if (task.getStatus() == null) task.setStatus(1);
        task.setNextTriggerTime(calcNextTrigger(task));
        taskMapper.insert(task);
        return task;
    }

    @Transactional
    public void update(Long id, SchedTask update) {
        SchedTask existing = taskMapper.selectById(id);
        if (existing == null) throw new BizException(ErrorCode.TASK_NOT_FOUND);
        if (update.getTaskName() != null && !update.getTaskName().equals(existing.getTaskName())) {
            throw new BizException(ErrorCode.PARAM_ERROR, "禁止修改 taskName");
        }
        if (update.getCronExpr() != null) {
            if (!CronUtils.isValid(update.getCronExpr())) {
                throw new BizException(ErrorCode.PARAM_ERROR, "cronExpr 不合法");
            }
            existing.setCronExpr(update.getCronExpr());
        }
        if (update.getFixedInterval() != null) {
            if (update.getFixedInterval() < 1 || update.getFixedInterval() > 86400) {
                throw new BizException(ErrorCode.PARAM_ERROR, "fixedInterval 必须在 [1, 86400] 范围");
            }
            existing.setFixedInterval(update.getFixedInterval());
        }
        if (update.getTaskParams() != null) existing.setTaskParams(update.getTaskParams());
        if (update.getRouteStrategy() != null) existing.setRouteStrategy(update.getRouteStrategy());
        if (update.getShardCount() != null) existing.setShardCount(update.getShardCount());
        if (update.getRetryCount() != null) existing.setRetryCount(update.getRetryCount());
        if (update.getRetryInterval() != null) existing.setRetryInterval(update.getRetryInterval());
        if (update.getTimeoutSeconds() != null) existing.setTimeoutSeconds(update.getTimeoutSeconds());
        if (update.getBlockStrategy() != null) existing.setBlockStrategy(update.getBlockStrategy());
        if (update.getRemark() != null) existing.setRemark(update.getRemark());
        if (existing.getStatus() == 1) {
            existing.setNextTriggerTime(calcNextTrigger(existing));
        }
        taskMapper.updateById(existing);
    }

    public void updateStatus(Long id, int status) {
        SchedTask task = taskMapper.selectById(id);
        if (task == null) throw new BizException(ErrorCode.TASK_NOT_FOUND);
        task.setStatus(status);
        if (status == 1) {
            task.setNextTriggerTime(calcNextTrigger(task));
        } else {
            task.setNextTriggerTime(null);
        }
        taskMapper.updateById(task);
    }

    public void delete(Long id) {
        if (taskMapper.selectById(id) == null) throw new BizException(ErrorCode.TASK_NOT_FOUND);
        taskMapper.deleteById(id);
    }

    public SchedTask getById(Long id) {
        SchedTask task = taskMapper.selectById(id);
        if (task == null) throw new BizException(ErrorCode.TASK_NOT_FOUND);
        return task;
    }

    public IPage<SchedTask> listPage(int pageNum, int pageSize, String group, Integer status) {
        LambdaQueryWrapper<SchedTask> wrapper = new LambdaQueryWrapper<>();
        if (group != null) wrapper.eq(SchedTask::getTaskGroup, group);
        if (status != null) wrapper.eq(SchedTask::getStatus, status);
        wrapper.orderByDesc(SchedTask::getCreateTime);
        return taskMapper.selectPage(new Page<>(pageNum, pageSize), wrapper);
    }

    /**
     * 手动触发一次：写日志 + 通过 TriggerDispatcher 分发到 Worker
     */
    @Transactional
    public void triggerManual(Long id) {
        SchedTask task = getById(id);
        LocalDateTime now = LocalDateTime.now().withNano(0);
        long execLogId = execLogRecorder.insertWaiting(task.getId(), now);
        SchedExecLog execLog = new SchedExecLog();
        execLog.setId(execLogId);
        triggerDispatcher.dispatch(task, execLog);
    }

    private LocalDateTime calcNextTrigger(SchedTask task) {
        if (task.getTriggerType() == null) return null;
        TriggerType type = TriggerType.valueOf(task.getTriggerType());
        LocalDateTime now = LocalDateTime.now().withNano(0);
        return switch (type) {
            case CRON -> {
                if (task.getCronExpr() == null) yield null;
                yield CronExpression.parse(task.getCronExpr()).next(now);
            }
            case FIXED_RATE -> {
                if (task.getFixedInterval() == null) yield null;
                yield now.plusSeconds(task.getFixedInterval());
            }
            default -> null;
        };
    }
}
