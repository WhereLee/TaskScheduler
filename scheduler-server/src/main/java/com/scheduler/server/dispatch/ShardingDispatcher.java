package com.scheduler.server.dispatch;

import com.scheduler.common.dto.TriggerRequest;
import com.scheduler.core.route.RouteStrategy;
import com.scheduler.core.spi.ExecLogRecorder;
import com.scheduler.server.cluster.LeaderElector;
import com.scheduler.server.entity.SchedExecLog;
import com.scheduler.server.entity.SchedTask;
import com.scheduler.server.mapper.SchedExecLogMapper;
import com.scheduler.server.retry.RetryOrchestrator;
import com.scheduler.server.worker.WorkerRegistryService;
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
 * 分片广播分发器
 * - dispatchSharding：新触发时广播全部分片，每片独立 exec_log
 * - dispatchSingleShard：重试场景只重发指定分片（复用已有 exec_log，不再重新广播）
 */
@Slf4j
@Component
public class ShardingDispatcher {

    private final WorkerRegistryService workerRegistryService;
    private final SchedExecLogMapper execLogMapper;
    private final ExecLogRecorder execLogRecorder;
    private final RestTemplate restTemplate;
    private final LeaderElector leaderElector;
    private final RetryOrchestrator retryOrchestrator;

    @Value("${scheduler.internal-key:sched-internal-2026}")
    private String internalKey;

    public ShardingDispatcher(WorkerRegistryService workerRegistryService,
                               SchedExecLogMapper execLogMapper,
                               ExecLogRecorder execLogRecorder,
                               RestTemplate restTemplate,
                               LeaderElector leaderElector,
                               RetryOrchestrator retryOrchestrator) {
        this.workerRegistryService = workerRegistryService;
        this.execLogMapper = execLogMapper;
        this.execLogRecorder = execLogRecorder;
        this.restTemplate = restTemplate;
        this.leaderElector = leaderElector;
        this.retryOrchestrator = retryOrchestrator;
    }

    /**
     * 分片广播分发（新触发，shardCount > 1）
     *
     * @param task        任务定义
     * @param triggerTime 触发时间
     */
    public void dispatchSharding(SchedTask task, LocalDateTime triggerTime) {
        List<RouteStrategy.WorkerInfo> workers = workerRegistryService.listOnlineWorkers();
        if (workers.isEmpty()) {
            log.warn("分片任务 {} 无可用 Worker", task.getId());
            return;
        }

        int shardCount = task.getShardCount();
        for (int shardIndex = 0; shardIndex < shardCount; shardIndex++) {
            // shard i 分配给 workers.get(i % workers.size())
            RouteStrategy.WorkerInfo worker = workers.get(shardIndex % workers.size());

            // 为每个分片创建独立的执行日志
            long execLogId = execLogRecorder.insertWaiting(task.getId(), triggerTime);

            // 更新分片信息
            SchedExecLog logUpdate = new SchedExecLog();
            logUpdate.setId(execLogId);
            logUpdate.setShardIndex(shardIndex);
            logUpdate.setShardTotal(shardCount);
            execLogMapper.updateById(logUpdate);

            // 构造触发请求
            TriggerRequest request = new TriggerRequest();
            request.setTaskId(task.getId());
            request.setExecLogId(execLogId);
            request.setJobHandler(task.getJobHandler());
            request.setTaskParams(task.getTaskParams());
            request.setShardIndex(shardIndex);
            request.setShardTotal(shardCount);
            request.setTimeoutSeconds(task.getTimeoutSeconds());
            request.setFencingToken(leaderElector.currentToken());

            // 先更新日志为 DISPATCHED（避免竞态：Worker 回调时日志还是 WAITING）
            SchedExecLog dispatched = new SchedExecLog();
            dispatched.setId(execLogId);
            dispatched.setStatus("DISPATCHED");
            dispatched.setDispatchTime(LocalDateTime.now());
            dispatched.setWorkerId(worker.workerId());
            dispatched.setFencingToken(leaderElector.currentToken());
            execLogMapper.updateById(dispatched);

            // HTTP POST 触发 Worker
            String url = "http://" + worker.ip() + ":" + worker.port() + "/sched/trigger";
            HttpHeaders headers = new HttpHeaders();
            headers.setContentType(MediaType.APPLICATION_JSON);
            headers.set("X-Internal-Key", internalKey);
            HttpEntity<TriggerRequest> httpEntity = new HttpEntity<>(request, headers);

            try {
                restTemplate.postForObject(url, httpEntity, String.class);
                log.info("分片任务 {} shard={}/{} 分发到 {}", task.getId(), shardIndex, shardCount, worker.workerId());
            } catch (Exception e) {
                log.error("分片任务 {} shard={} 分发失败: {}", task.getId(), shardIndex, e.getMessage());
                SchedExecLog failed = execLogMapper.selectById(execLogId);
                failShard(failed != null ? failed : dispatched, "分片分发失败: " + e.getMessage());
            }
        }
    }

    /**
     * 单分片重发（重试场景）
     * 复用已有 exec_log（保留 shardIndex/shardTotal/retryRound），不再创建新日志、不再广播其他分片
     */
    public void dispatchSingleShard(SchedTask task, SchedExecLog execLog) {
        List<RouteStrategy.WorkerInfo> workers = workerRegistryService.listOnlineWorkers();
        if (workers.isEmpty()) {
            log.warn("分片任务 {} 单分片重发失败：无可用 Worker", task.getId());
            failShard(execLog, "无可用 Worker");
            return;
        }

        int shardIndex = execLog.getShardIndex() != null ? execLog.getShardIndex() : 0;
        RouteStrategy.WorkerInfo worker = workers.get(shardIndex % workers.size());

        // 更新日志为 DISPATCHED
        SchedExecLog dispatched = new SchedExecLog();
        dispatched.setId(execLog.getId());
        dispatched.setStatus("DISPATCHED");
        dispatched.setDispatchTime(LocalDateTime.now());
        dispatched.setWorkerId(worker.workerId());
        dispatched.setFencingToken(leaderElector.currentToken());
        execLogMapper.updateById(dispatched);

        // 构造单分片触发请求
        TriggerRequest request = new TriggerRequest();
        request.setTaskId(task.getId());
        request.setExecLogId(execLog.getId());
        request.setJobHandler(task.getJobHandler());
        request.setTaskParams(task.getTaskParams());
        request.setShardIndex(shardIndex);
        request.setShardTotal(execLog.getShardTotal() != null ? execLog.getShardTotal() : task.getShardCount());
        request.setTimeoutSeconds(task.getTimeoutSeconds());
        request.setFencingToken(leaderElector.currentToken());

        String url = "http://" + worker.ip() + ":" + worker.port() + "/sched/trigger";
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Internal-Key", internalKey);
        HttpEntity<TriggerRequest> httpEntity = new HttpEntity<>(request, headers);

        try {
            String response = restTemplate.postForObject(url, httpEntity, String.class);
            if (response != null && response.contains("\"accepted\":false")) {
                // 队列满是瞬态背压：保底重试一次，不走失败编排（避免 retryCount=0 直接死信）
                backpressureShard(execLog, "Worker 队列满");
                return;
            }
            log.info("分片任务 {} 单分片重发 shard={} 到 {}", task.getId(), shardIndex, worker.workerId());
        } catch (Exception e) {
            log.error("分片任务 {} 单分片重发 shard={} 失败: {}", task.getId(), shardIndex, e.getMessage());
            failShard(execLog, "分片重发失败: " + e.getMessage());
        }
    }

    /**
     * 分片背压处理：条件写入 FAILED 后走背压重试（保底一次，不受 retryCount 约束）
     */
    private void backpressureShard(SchedExecLog execLog, String reason) {
        String msg = reason.length() <= 2048 ? reason : reason.substring(0, 2048);
        int rows = execLogMapper.updateStatusIfNotTerminal(execLog.getId(), "FAILED", LocalDateTime.now(), msg);
        if (rows == 0) {
            log.info("分片背压处理：日志 {} 已是终态（回调抢先），放弃", execLog.getId());
            return;
        }
        execLog.setStatus("FAILED");
        execLog.setEndTime(LocalDateTime.now());
        execLog.setErrorMsg(msg);
        retryOrchestrator.onBackpressure(execLog, msg);
    }

    /**
     * 分片失败处理：从 DB 读取真实 retryRound 后再走重试编排
     * （防止每次失败都从 round 0 重新计算，导致无限重试、永不死信）
     * 条件写入 FAILED：若 SUCCESS 回调已抢先到达（影响行数 0），不覆盖不重试。
     */
    private void failShard(SchedExecLog execLog, String errorMsg) {
        SchedExecLog current = execLogMapper.selectById(execLog.getId());
        if (current == null) {
            log.warn("分片失败处理：日志 {} 不存在", execLog.getId());
            return;
        }
        String msg = errorMsg.length() <= 2048 ? errorMsg : errorMsg.substring(0, 2048);
        int rows = execLogMapper.updateStatusIfNotTerminal(current.getId(), "FAILED", LocalDateTime.now(), msg);
        if (rows == 0) {
            log.info("分片失败处理：日志 {} 已是终态（回调抢先），放弃", current.getId());
            return;
        }
        current.setStatus("FAILED");
        current.setEndTime(LocalDateTime.now());
        current.setErrorMsg(msg);
        retryOrchestrator.onFailure(current);
    }
}
