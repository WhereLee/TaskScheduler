package com.scheduler.server.dispatch;

import com.scheduler.common.dto.TriggerRequest;
import com.scheduler.core.dispatch.TaskDispatchTarget;
import com.scheduler.core.route.RouteStrategy;
import com.scheduler.core.route.RouteStrategyFactory;
import com.scheduler.core.spi.TaskLoader.SchedTaskInfo;
import com.scheduler.server.entity.SchedExecLog;
import com.scheduler.server.entity.SchedTask;
import com.scheduler.server.mapper.SchedExecLogMapper;
import com.scheduler.server.mapper.SchedTaskMapper;
import com.scheduler.server.retry.RetryOrchestrator;
import com.scheduler.server.worker.WorkerRegistryService;
import com.scheduler.server.cluster.LeaderElector;
import com.scheduler.server.dispatch.ShardingDispatcher;
import com.scheduler.server.metrics.SchedulerMetrics;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 触发分发器
 * Phase 3：分发失败走 RetryOrchestrator 重试编排
 */
@Slf4j
@Component
public class TriggerDispatcher implements TaskDispatchTarget {

    private final WorkerRegistryService workerRegistryService;
    private final RouteStrategyFactory routeStrategyFactory;
    private final SchedExecLogMapper execLogMapper;
    private final SchedTaskMapper taskMapper;
    private final RestTemplate restTemplate;
    private final RetryOrchestrator retryOrchestrator;
    private final LeaderElector leaderElector;
    private final ShardingDispatcher shardingDispatcher;
    private final SchedulerMetrics schedulerMetrics;

    @Value("${scheduler.internal-key:sched-internal-2026}")
    private String internalKey;

    public TriggerDispatcher(WorkerRegistryService workerRegistryService,
                             RouteStrategyFactory routeStrategyFactory,
                             SchedExecLogMapper execLogMapper,
                             SchedTaskMapper taskMapper,
                             RestTemplate restTemplate,
                             RetryOrchestrator retryOrchestrator,
                             LeaderElector leaderElector,
                             ShardingDispatcher shardingDispatcher,
                             SchedulerMetrics schedulerMetrics) {
        this.workerRegistryService = workerRegistryService;
        this.routeStrategyFactory = routeStrategyFactory;
        this.execLogMapper = execLogMapper;
        this.taskMapper = taskMapper;
        this.restTemplate = restTemplate;
        this.retryOrchestrator = retryOrchestrator;
        this.leaderElector = leaderElector;
        this.shardingDispatcher = shardingDispatcher;
        this.schedulerMetrics = schedulerMetrics;
    }

    @Override
    public void dispatch(SchedTaskInfo taskInfo, long execLogId, LocalDateTime triggerTime) {
        SchedTask task = taskMapper.selectById(taskInfo.id());
        if (task == null) {
            log.error("任务 {} 不存在，无法分发", taskInfo.id());
            return;
        }
        SchedExecLog execLog = execLogMapper.selectById(execLogId);
        if (execLog == null) {
            execLog = new SchedExecLog();
            execLog.setId(execLogId);
        }
        dispatch(task, execLog);
    }

    /**
     * 分发任务到 Worker
     * Phase 3：失败走重试编排（不再直接终态 FAILED）
     */
    public void dispatch(SchedTask task, SchedExecLog execLog) {
        // Phase 5：分片任务走 ShardingDispatcher
        if (task.getShardCount() != null && task.getShardCount() > 1) {
            // execLog.shardTotal > 1 说明这是分片执行日志（重试场景）→ 只重发该分片；
            // 否则是新触发（insertWaiting 默认 shardTotal=1）→ 全量广播
            if (execLog.getShardTotal() != null && execLog.getShardTotal() > 1) {
                shardingDispatcher.dispatchSingleShard(task, execLog);
            } else {
                shardingDispatcher.dispatchSharding(task, execLog.getTriggerTime() != null ? execLog.getTriggerTime() : LocalDateTime.now());
            }
            return;
        }

        // 1. 获取在线 Worker
        List<RouteStrategy.WorkerInfo> workers = workerRegistryService.listOnlineWorkers();
        if (workers.isEmpty()) {
            log.warn("无可用 Worker，任务 {} 进入重试编排", task.getId());
            onDispatchFailure(execLog, "无可用 Worker");
            return;
        }

        // 2. 路由选择 Worker
        RouteStrategy strategy = routeStrategyFactory.get(task.getRouteStrategy());
        RouteStrategy.WorkerInfo worker = strategy.route(task.getId(), workers);
        if (worker == null) {
            log.warn("路由失败，任务 {} 进入重试编排", task.getId());
            onDispatchFailure(execLog, "路由失败");
            return;
        }

        // 3. 构造触发请求
        TriggerRequest request = new TriggerRequest();
        request.setTaskId(task.getId());
        request.setExecLogId(execLog.getId());
        request.setJobHandler(task.getJobHandler());
        request.setTaskParams(task.getTaskParams());
        request.setShardIndex(0);
        request.setShardTotal(1);
        request.setTimeoutSeconds(task.getTimeoutSeconds());
        // Phase 4：携带 Fencing Token 防脑裂
        request.setFencingToken(leaderElector.currentToken());

        // 4. 先更新日志为 DISPATCHED（避免竞态：Worker 回调时日志还是 WAITING）
        SchedExecLog dispatchedLog = new SchedExecLog();
        dispatchedLog.setId(execLog.getId());
        dispatchedLog.setStatus("DISPATCHED");
        dispatchedLog.setDispatchTime(LocalDateTime.now());
        dispatchedLog.setWorkerId(worker.workerId());
        dispatchedLog.setFencingToken(leaderElector.currentToken());
        execLogMapper.updateById(dispatchedLog);

        // 5. HTTP POST 触发
        String url = "http://" + worker.ip() + ":" + worker.port() + "/sched/trigger";
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Internal-Key", internalKey);
        HttpEntity<TriggerRequest> httpEntity = new HttpEntity<>(request, headers);

        try {
            String response = restTemplate.postForObject(url, httpEntity, String.class);
            // 检查 Worker 是否接受（队列满可能返回 accepted=false）
            if (response != null && response.contains("\"accepted\":false")) {
                log.warn("Worker {} 队列满，任务 {} 进入背压重试", worker.workerId(), task.getId());
                onDispatchBackpressure(execLog, "Worker 队列满");
                return;
            }
            log.info("任务 {} 分发到 Worker {} (execLogId={})", task.getId(), worker.workerId(), execLog.getId());
            schedulerMetrics.recordTrigger(true);
        } catch (Exception e) {
            log.error("任务 {} HTTP 触发 Worker {} 失败: {}", task.getId(), worker.workerId(), e.getMessage());
            onDispatchFailure(execLog, "HTTP 触发失败: " + truncate(e.getMessage(), 2000));
        }
    }

    /**
     * 背压型分发失败（Worker 队列满）：条件写入 FAILED 后走背压重试（保底一次，不受 retryCount 约束）
     */
    private void onDispatchBackpressure(SchedExecLog execLog, String reason) {
        schedulerMetrics.recordTrigger(false);
        String msg = truncate(reason, 2048);
        int rows = execLogMapper.updateStatusIfNotTerminal(execLog.getId(), "FAILED", LocalDateTime.now(), msg);
        if (rows == 0) {
            log.info("背压处理：日志 {} 已是终态（回调抢先），放弃", execLog.getId());
            return;
        }
        execLog.setStatus("FAILED");
        execLog.setEndTime(LocalDateTime.now());
        execLog.setErrorMsg(msg);
        retryOrchestrator.onBackpressure(execLog, msg);
    }

    /**
     * 分发失败处理：条件写入 FAILED 后走重试编排。
     * 若日志已被更快的回调置为终态（HTTP 响应超时但 Worker 实际执行成功），
     * 影响行数 0 → 不得覆盖成功结果，也不得重试（避免任务重复执行）。
     */
    private void onDispatchFailure(SchedExecLog execLog, String errorMsg) {
        schedulerMetrics.recordTrigger(false);
        String msg = truncate(errorMsg, 2048);
        int rows = execLogMapper.updateStatusIfNotTerminal(execLog.getId(), "FAILED", LocalDateTime.now(), msg);
        if (rows == 0) {
            log.info("分发失败处理：日志 {} 已是终态（回调抢先），放弃重试编排", execLog.getId());
            return;
        }
        execLog.setStatus("FAILED");
        execLog.setEndTime(LocalDateTime.now());
        execLog.setErrorMsg(msg);
        retryOrchestrator.onFailure(execLog);
    }

    private static String truncate(String s, int maxLen) {
        if (s == null) return null;
        return s.length() <= maxLen ? s : s.substring(0, maxLen);
    }
}
