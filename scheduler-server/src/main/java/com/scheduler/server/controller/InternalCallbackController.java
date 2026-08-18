package com.scheduler.server.controller;

import com.scheduler.common.dto.CallbackDTO;
import com.scheduler.core.spi.ExecLogRecorder;
import com.scheduler.server.delay.DelayedTaskService;
import com.scheduler.server.dispatch.TriggerDispatcher;
import com.scheduler.server.entity.SchedExecLog;
import com.scheduler.server.entity.SchedTask;
import com.scheduler.server.mapper.SchedExecLogMapper;
import com.scheduler.server.mapper.SchedTaskMapper;
import com.scheduler.server.metrics.SchedulerMetrics;
import com.scheduler.server.retry.RetryOrchestrator;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.Map;

/**
 * 内部回调接口：Worker 执行完毕后回调
 * Phase 3：失败走 RetryOrchestrator 重试编排
 * Phase 4：Fencing Token 与日志分发 token 比对（拦旧执行结果迟到）+ 条件 UPDATE 幂等；
 *          回调可发给任意实例（含 Follower），不得与当前 Leader token 比对
 */
@Slf4j
@RestController
@RequestMapping("/api/internal")
@RequiredArgsConstructor
public class InternalCallbackController {

    private final SchedExecLogMapper execLogMapper;
    private final SchedTaskMapper taskMapper;
    private final ExecLogRecorder execLogRecorder;
    private final RetryOrchestrator retryOrchestrator;
    private final TriggerDispatcher triggerDispatcher;
    private final DelayedTaskService delayedTaskService;
    private final SchedulerMetrics schedulerMetrics;

    @Value("${scheduler.internal-key:sched-internal-2026}")
    private String internalKey;

    @PostMapping("/callback")
    public ResponseEntity<Map<String, Object>> callback(
            @RequestHeader(value = "X-Internal-Key", required = false) String requestKey,
            @RequestBody CallbackDTO dto) {

        if (!internalKey.equals(requestKey)) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED)
                    .body(Map.of("success", false, "reason", "invalid key"));
        }

        // Fencing Token 校验：回调 token 必须与日志记录的分发 token 一致（而非当前 Leader 的 token）。
        // 原因：Leader 切换后，旧 Leader 分发的任务正常执行完回调给新 Leader 是合法场景，
        // 若与当前 Leader token 比对会误拒，导致结果丢失 + 兜底扫描误判失败重复执行。
        // 真正要拦的是：日志已被更高 token 重新分发（旧执行结果迟到）——比对日志自身 token 即可识别。
        SchedExecLog existing = execLogMapper.selectById(dto.getExecLogId());
        if (existing == null) {
            return ResponseEntity.ok(Map.of("success", false, "reason", "log not found"));
        }
        if (existing.getFencingToken() != null && dto.getFencingToken() != 0
                && !existing.getFencingToken().equals(dto.getFencingToken())) {
            log.warn("回调 fencing token 与分发记录不一致，拒绝写入（旧执行结果迟到）: execLogId={}, callbackToken={}, logToken={}",
                    dto.getExecLogId(), dto.getFencingToken(), existing.getFencingToken());
            return ResponseEntity.ok(Map.of("success", false, "reason", "stale fencing token"));
        }

        // 终态保护：SUCCESS/DEAD 是终态，任何迟到回调（含重试产生的重复执行）不得覆盖
        if ("SUCCESS".equals(existing.getStatus()) || "DEAD".equals(existing.getStatus())) {
            log.info("回调终态保护：日志 {} 已是终态 {}，忽略", dto.getExecLogId(), existing.getStatus());
            return ResponseEntity.ok(Map.of("success", true, "reason", "terminal state"));
        }

        // 条件 UPDATE（原子幂等）：仅 DISPATCHED/RUNNING 才写入，影响行数 0 = 已被其他回调/兜底处理
        String execLogText = dto.getExecLog() != null ? truncate(dto.getExecLog(), 65536) : null;
        if (dto.isSuccess()) {
            int rows = execLogMapper.updateResultIfPending(existing.getId(), "SUCCESS",
                    dto.getStartTime(), dto.getEndTime(), null, execLogText);
            if (rows == 0) {
                log.info("回调幂等：日志 {} 已被处理，忽略", dto.getExecLogId());
                return ResponseEntity.ok(Map.of("success", true, "reason", "already processed"));
            }
            schedulerMetrics.recordExec("SUCCESS");
        } else {
            // 失败：条件写入 FAILED 后走重试编排（可能 RETRY_WAITING 或 DEAD）
            String errorMsg = truncate(dto.getErrorMsg(), 2048);
            int rows = execLogMapper.updateResultIfPending(existing.getId(), "FAILED",
                    dto.getStartTime(), dto.getEndTime(), errorMsg, execLogText);
            if (rows == 0) {
                log.info("回调幂等：日志 {} 已被处理，忽略", dto.getExecLogId());
                return ResponseEntity.ok(Map.of("success", true, "reason", "already processed"));
            }
            schedulerMetrics.recordExec("FAILED");
            // 重新读库拿最新状态（含 retryRound）再编排，避免内存对象过时
            SchedExecLog latest = execLogMapper.selectById(existing.getId());
            if (latest != null) retryOrchestrator.onFailure(latest);
        }

        log.info("回调处理完成：execLogId={}, success={}", dto.getExecLogId(), dto.isSuccess());
        return ResponseEntity.ok(Map.of("success", true));
    }

    private static String truncate(String s, int maxLen) {
        if (s == null) return null;
        return s.length() <= maxLen ? s : s.substring(0, maxLen);
    }

    /**
     * Phase 5：业务系统异步任务投递入口
     * POST /api/internal/submit
     * delaySeconds=0 → 即时分发；>0 → 进时间轮延时执行
     * 任务必须是 trigger_type='API' 且启用状态的预注册任务（handler 白名单机制，
     * 不允许任意 handler 投递，防止外部绕过任务管理直接触发）
     */
    public record SubmitRequest(String jobHandler, String taskParams, long delaySeconds) {}

    @PostMapping("/submit")
    public ResponseEntity<Map<String, Object>> submit(
            @RequestHeader(value = "X-Internal-Key", required = false) String requestKey,
            @RequestBody SubmitRequest req) {

        if (!internalKey.equals(requestKey)) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED)
                    .body(Map.of("success", false, "reason", "invalid key"));
        }
        if (req.jobHandler() == null || req.jobHandler().isBlank()) {
            return ResponseEntity.badRequest().body(Map.of("success", false, "reason", "jobHandler required"));
        }

        // 按 handler 查找已注册的 API 类型任务（白名单）
        SchedTask task = taskMapper.selectOne(new LambdaQueryWrapper<SchedTask>()
                .eq(SchedTask::getJobHandler, req.jobHandler())
                .eq(SchedTask::getTriggerType, "API")
                .eq(SchedTask::getStatus, 1)
                .last("LIMIT 1"));
        if (task == null) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body(Map.of("success", false, "reason", "no active API task for handler: " + req.jobHandler()));
        }

        // 可选参数覆盖（投递时可传临时参数，不传用任务默认）
        if (req.taskParams() != null) task.setTaskParams(req.taskParams());

        if (req.delaySeconds() > 0) {
            // 延时投递：交给时间轮（内部写 WAITING 日志）；
            // 参数覆盖需显式传入：submitDelayed 内部会重新读库，仅改内存对象会丢失
            delayedTaskService.submitDelayed(task.getId(), req.delaySeconds(), req.taskParams());
            return ResponseEntity.ok(Map.of("success", true, "mode", "delayed", "delaySeconds", req.delaySeconds()));
        }

        // 即时投递：写 WAITING 日志 → 分发
        long execLogId = execLogRecorder.insertWaiting(task.getId(), LocalDateTime.now());
        SchedExecLog execLog = execLogMapper.selectById(execLogId);
        triggerDispatcher.dispatch(task, execLog);
        return ResponseEntity.ok(Map.of("success", true, "mode", "immediate", "execLogId", execLogId));
    }
}
