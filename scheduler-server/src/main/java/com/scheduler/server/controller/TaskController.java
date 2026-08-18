package com.scheduler.server.controller;

import com.baomidou.mybatisplus.core.metadata.IPage;
import com.scheduler.common.model.Result;
import com.scheduler.server.delay.DelayedTaskService;
import com.scheduler.server.entity.SchedTask;
import com.scheduler.server.service.TaskService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/**
 * 任务 CRUD REST 控制器
 */
@RestController
@RequestMapping("/api/tasks")
@RequiredArgsConstructor
public class TaskController {

    private final TaskService taskService;
    private final DelayedTaskService delayedTaskService;

    /**
     * 创建任务
     */
    @PostMapping
    public Result<SchedTask> create(@RequestBody SchedTask task) {
        return Result.ok(taskService.create(task));
    }

    /**
     * 任务列表（支持 group/status 过滤，分页）
     */
    @GetMapping
    public Result<IPage<SchedTask>> list(
            @RequestParam(defaultValue = "1") int pageNum,
            @RequestParam(defaultValue = "20") int pageSize,
            @RequestParam(required = false) String group,
            @RequestParam(required = false) Integer status) {
        return Result.ok(taskService.listPage(pageNum, pageSize, group, status));
    }

    /**
     * 任务详情
     */
    @GetMapping("/{id}")
    public Result<SchedTask> getById(@PathVariable Long id) {
        return Result.ok(taskService.getById(id));
    }

    /**
     * 更新任务（禁止修改 taskName）
     */
    @PutMapping("/{id}")
    public Result<Void> update(@PathVariable Long id, @RequestBody SchedTask task) {
        taskService.update(id, task);
        return Result.ok();
    }

    /**
     * 启用/禁用任务
     */
    @PutMapping("/{id}/status")
    public Result<Void> updateStatus(@PathVariable Long id, @RequestBody Map<String, Integer> body) {
        Integer status = body.get("status");
        if (status == null || (status != 0 && status != 1)) {
            return Result.fail(400, "status 必须为 0 或 1");
        }
        taskService.updateStatus(id, status);
        return Result.ok();
    }

    /**
     * 删除任务（物理删除，不删日志）
     */
    @DeleteMapping("/{id}")
    public Result<Void> delete(@PathVariable Long id) {
        taskService.delete(id);
        return Result.ok();
    }

    /**
     * 手动触发一次
     */
    @PostMapping("/{id}/trigger")
    public Result<Void> trigger(@PathVariable Long id) {
        taskService.getById(id); // 校验任务存在
        // 直接复用 TaskService 创建一条执行记录并提交
        // 这里简单地让 TaskService 处理手动触发逻辑
        taskService.triggerManual(id);
        return Result.ok();
    }

    /**
     * 提交延时执行（DELAYED 类型任务）
     */
    @PostMapping("/{id}/delayed")
    public Result<Void> delayed(@PathVariable Long id, @RequestBody Map<String, Long> body) {
        Long delaySeconds = body.get("delaySeconds");
        if (delaySeconds == null || delaySeconds <= 0) {
            return Result.fail(400, "delaySeconds 必须大于 0");
        }
        taskService.getById(id); // 校验任务存在
        delayedTaskService.submitDelayed(id, delaySeconds);
        return Result.ok();
    }
}
