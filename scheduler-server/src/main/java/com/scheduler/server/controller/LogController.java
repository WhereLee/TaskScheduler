package com.scheduler.server.controller;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.metadata.IPage;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.scheduler.common.model.Result;
import com.scheduler.server.entity.SchedExecLog;
import com.scheduler.server.mapper.SchedExecLogMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;

/**
 * 执行日志查询 REST 控制器
 */
@RestController
@RequestMapping("/api/logs")
@RequiredArgsConstructor
public class LogController {

    private final SchedExecLogMapper execLogMapper;

    /**
     * 执行日志分页查询（支持 taskId/status/时间范围过滤）
     */
    @GetMapping
    public Result<IPage<SchedExecLog>> list(
            @RequestParam(defaultValue = "1") int pageNum,
            @RequestParam(defaultValue = "20") int pageSize,
            @RequestParam(required = false) Long taskId,
            @RequestParam(required = false) String status,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) LocalDateTime startTime,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) LocalDateTime endTime) {

        LambdaQueryWrapper<SchedExecLog> wrapper = new LambdaQueryWrapper<>();
        if (taskId != null) wrapper.eq(SchedExecLog::getTaskId, taskId);
        if (status != null) wrapper.eq(SchedExecLog::getStatus, status);
        if (startTime != null) wrapper.ge(SchedExecLog::getTriggerTime, startTime);
        if (endTime != null) wrapper.le(SchedExecLog::getTriggerTime, endTime);
        wrapper.orderByDesc(SchedExecLog::getId);

        IPage<SchedExecLog> page = execLogMapper.selectPage(new Page<>(pageNum, pageSize), wrapper);
        return Result.ok(page);
    }

    /**
     * 日志详情（含 exec_log 全文）
     */
    @GetMapping("/{id}")
    public Result<SchedExecLog> getById(@PathVariable Long id) {
        SchedExecLog log = execLogMapper.selectById(id);
        return log == null ? Result.fail(404, "日志不存在") : Result.ok(log);
    }
}
