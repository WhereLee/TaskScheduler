package com.scheduler.worker.controller;

import com.scheduler.common.dto.TriggerRequest;
import com.scheduler.worker.core.WorkerExecutor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Worker 触发控制器
 * POST /sched/trigger：接收调度请求 → 入队 → 异步执行
 * 通过 SchedulerWorkerAutoConfig 以 @Bean 方式注册（@RestController 注解保留，
 * 使 RequestMappingHandlerMapping 能识别其路由方法）；
 * 宿主应用组件扫描若覆盖 com.scheduler.worker 包会重复注册，需注意
 */
@Slf4j
@RestController
@RequestMapping("/sched")
public class TriggerController {

    private final WorkerExecutor workerExecutor;
    private final String internalKey;
    /** 见过的最大 fencing token（轻量脑裂防护：显著落后的触发请求直接拒绝） */
    private final AtomicLong maxTokenSeen = new AtomicLong(0);
    /** 允许的 token 落后容忍度（网络乱序/多实例时钟微差，不追求严格一致） */
    private static final long STALE_GAP = 5;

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

        // Worker 侧轻量 fencing 校验：旧 Leader 假死恢复后的迟到触发会被拒绝（410）。
        // 最终防线仍在服务端回调的日志 token 比对，此处是减少无效执行的纵深防御。
        long token = request.getFencingToken();
        if (token > 0) {
            long max = maxTokenSeen.get();
            if (token < max - STALE_GAP) {
                log.warn("拒绝过期触发请求: taskId={}, token={}, maxSeen={}", request.getTaskId(), token, max);
                return ResponseEntity.status(HttpStatus.GONE)
                        .body(Map.of("accepted", false, "reason", "stale fencing token"));
            }
            maxTokenSeen.accumulateAndGet(token, Math::max);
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
