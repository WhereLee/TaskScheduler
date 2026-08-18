package com.scheduler.server.dispatch;

import com.scheduler.common.dto.TriggerRequest;
import com.scheduler.core.route.RouteStrategy;
import com.scheduler.core.route.ShardAllocator;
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
 * 为每个 (Worker, shardIndex) 组合发一次触发请求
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
     * 分片广播分发
     *
     * @param task      任务定义（shardCount > 1）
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
                SchedExecLog failed = new SchedExecLog();
                failed.setId(execLogId);
                failed.setStatus("FAILED");
                failed.setEndTime(LocalDateTime.now());
                failed.setErrorMsg("分片分发失败: " + e.getMessage());
                execLogMapper.updateById(failed);
                // 分片失败也走重试编排
                retryOrchestrator.onFailure(failed);
            }
        }
    }
}
