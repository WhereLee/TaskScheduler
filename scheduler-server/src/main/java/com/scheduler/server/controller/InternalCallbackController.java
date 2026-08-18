package com.scheduler.server.controller;

import com.scheduler.common.dto.CallbackDTO;
import com.scheduler.server.entity.SchedExecLog;
import com.scheduler.server.mapper.SchedExecLogMapper;
import com.scheduler.server.retry.RetryOrchestrator;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/**
 * 内部回调接口：Worker 执行完毕后回调
 * Phase 3：失败走 RetryOrchestrator 重试编排
 */
@Slf4j
@RestController
@RequestMapping("/api/internal")
@RequiredArgsConstructor
public class InternalCallbackController {

    private final SchedExecLogMapper execLogMapper;
    private final RetryOrchestrator retryOrchestrator;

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

        SchedExecLog existing = execLogMapper.selectById(dto.getExecLogId());
        if (existing == null) {
            return ResponseEntity.ok(Map.of("success", false, "reason", "log not found"));
        }
        // 幂等：只有 DISPATCHED/RUNNING 状态才更新
        if (!"DISPATCHED".equals(existing.getStatus()) && !"RUNNING".equals(existing.getStatus())) {
            log.info("回调幂等：日志 {} 已是 {} 状态，忽略", dto.getExecLogId(), existing.getStatus());
            return ResponseEntity.ok(Map.of("success", true, "reason", "already processed"));
        }

        // 更新日志
        existing.setStartTime(dto.getStartTime());
        existing.setEndTime(dto.getEndTime());
        if (dto.getExecLog() != null) existing.setExecLog(truncate(dto.getExecLog(), 65536));

        if (dto.isSuccess()) {
            existing.setStatus("SUCCESS");
            existing.setErrorMsg(null);
            execLogMapper.updateById(existing);
        } else {
            // 失败：走重试编排（可能 RETRY_WAITING 或 DEAD）
            existing.setStatus("FAILED");
            existing.setErrorMsg(truncate(dto.getErrorMsg(), 2048));
            execLogMapper.updateById(existing);
            retryOrchestrator.onFailure(existing);
        }

        log.info("回调处理完成：execLogId={}, success={}", dto.getExecLogId(), dto.isSuccess());
        return ResponseEntity.ok(Map.of("success", true));
    }

    private static String truncate(String s, int maxLen) {
        if (s == null) return null;
        return s.length() <= maxLen ? s : s.substring(0, maxLen);
    }
}
