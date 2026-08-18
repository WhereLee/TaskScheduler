package com.scheduler.server.controller;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.metadata.IPage;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.scheduler.common.exception.BizException;
import com.scheduler.common.model.ErrorCode;
import com.scheduler.common.model.Result;
import com.scheduler.server.entity.SchedDeadTask;
import com.scheduler.server.entity.SchedExecLog;
import com.scheduler.server.entity.SchedTask;
import com.scheduler.server.mapper.SchedDeadTaskMapper;
import com.scheduler.server.mapper.SchedExecLogMapper;
import com.scheduler.server.mapper.SchedTaskMapper;
import com.scheduler.server.dispatch.TriggerDispatcher;
import lombok.RequiredArgsConstructor;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;

/**
 * 死信管理 API
 */
@RestController
@RequestMapping("/api/dead-letters")
@RequiredArgsConstructor
public class DeadLetterController {

    private final SchedDeadTaskMapper deadTaskMapper;
    private final SchedExecLogMapper execLogMapper;
    private final SchedTaskMapper taskMapper;
    private final TriggerDispatcher triggerDispatcher;

    /**
     * 分页查询死信记录（支持 handled 过滤）
     */
    @GetMapping
    public Result<IPage<SchedDeadTask>> list(
            @RequestParam(defaultValue = "1") int pageNum,
            @RequestParam(defaultValue = "20") int pageSize,
            @RequestParam(required = false) Integer handled) {
        LambdaQueryWrapper<SchedDeadTask> wrapper = new LambdaQueryWrapper<>();
        if (handled != null) wrapper.eq(SchedDeadTask::getHandled, handled);
        wrapper.orderByDesc(SchedDeadTask::getCreateTime);
        return Result.ok(deadTaskMapper.selectPage(new Page<>(pageNum, pageSize), wrapper));
    }

    /**
     * 标记已人工处理
     */
    @PostMapping("/{id}/handle")
    public Result<Void> handle(@PathVariable Long id) {
        SchedDeadTask dead = deadTaskMapper.selectById(id);
        if (dead == null) return Result.fail(404, "死信记录不存在");
        dead.setHandled(1);
        dead.setHandleTime(LocalDateTime.now());
        deadTaskMapper.updateById(dead);
        return Result.ok();
    }

    /**
     * 手动重试：重置 retry_round=0，重新分发
     */
    @PostMapping("/{id}/retry")
    @Transactional
    public Result<Void> retry(@PathVariable Long id) {
        SchedDeadTask dead = deadTaskMapper.selectById(id);
        if (dead == null) return Result.fail(404, "死信记录不存在");

        // 校验任务状态
        SchedTask task = taskMapper.selectById(dead.getTaskId());
        if (task == null) throw new BizException(ErrorCode.TASK_NOT_FOUND, "任务已删除");
        if (task.getStatus() != 1) throw new BizException(ErrorCode.PARAM_ERROR, "任务已禁用");

        // 重置日志状态
        SchedExecLog execLog = execLogMapper.selectById(dead.getExecLogId());
        if (execLog == null) return Result.fail(404, "执行日志不存在");
        execLog.setRetryRound(0);
        execLog.setStatus("DISPATCHED");
        execLog.setDispatchTime(LocalDateTime.now());
        execLog.setErrorMsg(null);
        execLogMapper.updateById(execLog);

        // 删除死信记录
        deadTaskMapper.deleteById(id);

        // 重新分发
        triggerDispatcher.dispatch(task, execLog);
        return Result.ok();
    }
}
