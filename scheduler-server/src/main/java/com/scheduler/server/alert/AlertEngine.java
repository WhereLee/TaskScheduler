package com.scheduler.server.alert;

import com.scheduler.server.entity.SchedAlertLog;
import com.scheduler.server.mapper.SchedAlertLogMapper;
import com.scheduler.server.mapper.SchedExecLogMapper;
import com.scheduler.server.worker.WorkerRegistryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.scheduler.server.entity.SchedExecLog;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 告警引擎：每分钟检查一次规则
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class AlertEngine {

    private final SchedAlertLogMapper alertLogMapper;
    private final SchedExecLogMapper execLogMapper;
    private final WorkerRegistryService workerRegistryService;
    private final StringRedisTemplate redis;

    @Value("${scheduler.alert.consecutive-fail-threshold:3}")
    private int consecutiveFailThreshold;

    @Value("${scheduler.alert.webhook-url:}")
    private String webhookUrl;

    private int lastWorkerCount = -1;

    @Scheduled(fixedDelay = 60000)
    public void check() {
        try {
            checkConsecutiveFailures();
            checkWorkerOffline();
            checkQueueBacklog();
        } catch (Exception e) {
            log.error("告警检查异常: {}", e.getMessage(), e);
        }
    }

    /**
     * 任务连续失败检查
     */
    private void checkConsecutiveFailures() {
        // 查最近有失败记录的任务
        var wrapper = new LambdaQueryWrapper<SchedExecLog>()
                .eq(SchedExecLog::getStatus, "FAILED")
                .orderByDesc(SchedExecLog::getId)
                .last("LIMIT 100");
        List<SchedExecLog> failedLogs = execLogMapper.selectList(wrapper);

        java.util.Set<Long> checkedTasks = new java.util.HashSet<>();
        for (SchedExecLog log_ : failedLogs) {
            if (checkedTasks.contains(log_.getTaskId())) continue;
            checkedTasks.add(log_.getTaskId());

            // 查该任务最近 N 条记录
            var recentWrapper = new LambdaQueryWrapper<SchedExecLog>()
                    .eq(SchedExecLog::getTaskId, log_.getTaskId())
                    .orderByDesc(SchedExecLog::getId)
                    .last("LIMIT " + consecutiveFailThreshold);
            List<SchedExecLog> recent = execLogMapper.selectList(recentWrapper);

            if (recent.size() >= consecutiveFailThreshold) {
                boolean allFailed = recent.stream()
                        .allMatch(r -> "FAILED".equals(r.getStatus()) || "DEAD".equals(r.getStatus()));
                if (allFailed) {
                    createAlert("TASK_FAIL",
                            "任务 " + log_.getTaskId() + " 连续 " + consecutiveFailThreshold + " 次失败");
                }
            }
        }
    }

    /**
     * Worker 离线检查
     */
    private void checkWorkerOffline() {
        int currentCount = workerRegistryService.listOnlineWorkers().size();
        if (lastWorkerCount > 0 && currentCount < lastWorkerCount) {
            createAlert("WORKER_OFFLINE",
                    "在线 Worker 数从 " + lastWorkerCount + " 降为 " + currentCount);
        }
        lastWorkerCount = currentCount;
    }

    /**
     * 队列积压检查
     */
    private void checkQueueBacklog() {
        Long retryWaiting = redis.opsForZSet().zCard("sched:retry_delay_queue");
        if (retryWaiting != null && retryWaiting > 100) {
            createAlert("QUEUE_BACKLOG",
                    "重试队列积压: " + retryWaiting + " 条");
        }
    }

    /**
     * Leader 切换告警（由 LeaderElector 监听器调用）
     */
    public void onLeaderSwitch(String nodeId, long token) {
        createAlert("LEADER_SWITCH",
                "Leader 切换: nodeId=" + nodeId + ", token=" + token);
    }

    private void createAlert(String type, String content) {
        // 避免重复告警（1 分钟内同类型只发一次）
        var wrapper = new LambdaQueryWrapper<SchedAlertLog>()
                .eq(SchedAlertLog::getAlertType, type)
                .gt(SchedAlertLog::getCreateTime, LocalDateTime.now().minusMinutes(1));
        if (alertLogMapper.selectCount(wrapper) > 0) return;

        SchedAlertLog alert = new SchedAlertLog();
        alert.setAlertType(type);
        alert.setContent(content);
        alert.setCreateTime(LocalDateTime.now());
        alertLogMapper.insert(alert);
        log.warn("告警: [{}] {}", type, content);

        // Webhook 通知
        if (webhookUrl != null && !webhookUrl.isBlank()) {
            try {
                new RestTemplate().postForObject(webhookUrl,
                        new org.springframework.http.HttpEntity<>(java.util.Map.of("type", type, "content", content)),
                        String.class);
            } catch (Exception e) {
                log.warn("Webhook 通知失败: {}", e.getMessage());
            }
        }
    }
}
