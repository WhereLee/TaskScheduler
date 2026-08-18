package com.scheduler.worker.controller;

import com.scheduler.common.dto.TriggerRequest;
import com.scheduler.worker.core.WorkerExecutor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/**
 * Worker 触发控制器
 * POST /sched/trigger：接收调度请求 → 入队 → 异步执行
 * 注意：不再使用 @RestController，由 SchedulerWorkerAutoConfig 以 @Bean 方式注册
 */
@Slf4j
@RestController
@RequestMapping("/sched")
public class TriggerController {

    private final WorkerExecutor workerExecutor;
    private final String internalKey;

    public TriggerController(WorkerExecutor workerExecutor, String internalKey) {
        this.workerExecutor = workerExecutor;
        this.internalKey = internalKey;
    }

    @PostMapping(value = "/trigger", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Map<String, Object>> trigger(
            @RequestHeader(value = "X-Internal-Key", required = false) String requestKey,
            @RequestBody TriggerRequest request) {

        // 校验鉴权 key
        if (!internalKey.equals(requestKey)) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED)
                    .body(Map.of("accepted", false, "reason", "invalid key"));
        }

        // 入队执行
        boolean accepted = workerExecutor.submit(request);
        if (accepted) {
            return ResponseEntity.ok(Map.of("accepted", true, "execLogId", request.getExecLogId()));
        } else {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(Map.of("accepted", false, "reason", "queue full"));
        }
    }
}
