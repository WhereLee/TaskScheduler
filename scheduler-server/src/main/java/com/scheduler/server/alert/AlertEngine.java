package com.scheduler.server.alert;

import com.scheduler.core.spi.LeaderGate;
import com.scheduler.server.cluster.LeaderElector;
import com.scheduler.server.entity.SchedAlertLog;
import com.scheduler.server.mapper.SchedAlertLogMapper;
import com.scheduler.server.mapper.SchedExecLogMapper;
import com.scheduler.server.worker.WorkerRegistryService;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.scheduler.server.entity.SchedExecLog;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

/**
 * 告警引擎：每分钟检查一次规则（仅 Leader 节点执行）
 * 注册 Leader 切换监听，Leader 晋升/降级时产生告警
 */
@Slf4j
@Component
public class AlertEngine {

    private final SchedAlertLogMapper alertLogMapper;
    private final SchedExecLogMapper execLogMapper;
    private final WorkerRegistryService workerRegistryService;
    private final StringRedisTemplate redis;
    private final LeaderGate leaderGate;
    private final LeaderElector leaderElector;
    private final RestTemplate restTemplate;

    @Value("${scheduler.alert.consecutive-fail-threshold:3}")
    private int consecutiveFailThreshold;

    @Value("${scheduler.alert.queue-backlog-threshold:100}")
    private long queueBacklogThreshold;

    @Value("${scheduler.alert.webhook-url:}")
    private String webhookUrl;

    private int lastWorkerCount = -1;

    public AlertEngine(SchedAlertLogMapper alertLogMapper,
                       SchedExecLogMapper execLogMapper,
                       WorkerRegistryService workerRegistryService,
                       StringRedisTemplate redis,
                       LeaderGate leaderGate,
                       LeaderElector leaderElector,
                       RestTemplate restTemplate) {
        this.alertLogMapper = alertLogMapper;
        this.execLogMapper = execLogMapper;
        this.workerRegistryService = workerRegistryService;
        this.redis = redis;
        this.leaderGate = leaderGate;
        this.leaderElector = leaderElector;
        this.restTemplate = restTemplate;
    }

    /**
     * 注册 Leader 切换监听（Leader 变更时告警）
     */
    @PostConstruct
    public void init() {
        leaderElector.addListener(new LeaderElector.LeaderChangeListener() {
            @Override
            public void onBecomeLeader(long token) {
                onLeaderSwitch(leaderElector.getNodeId(), token);
            }

            @Override
            public void onLoseLeadership() {
                createAlert("LEADER_SWITCH",
                        "节点失去 Leader 身份: nodeId=" + leaderElector.getNodeId());
            }
        });
    }

    @Scheduled(fixedDelay = 60000)
    public void check() {
        // 仅 Leader 检查，防止多实例重复告警
        if (!leaderGate.isLeader()) return;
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
                    // 去重维度：类型 + 任务 ID + 1 小时（持续失败的任务不会每分钟刷一条重复告警）
                    String content = "任务 " + log_.getTaskId() + " 连续 " + consecutiveFailThreshold + " 次失败";
                    if (!recentlyAlerted("TASK_FAIL", content, 60)) {
                        createAlert("TASK_FAIL", content);
                    }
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
        if (retryWaiting == null || retryWaiting <= queueBacklogThreshold) return;
        // 积压持续存在时内容里的条数会变，按类型做 10 分钟窗口抑制，避免每分钟刷告警
        if (recentlyAlertedType("QUEUE_BACKLOG", 10)) return;
        createAlert("QUEUE_BACKLOG",
                "重试队列积压: " + retryWaiting + " 条（阈值 " + queueBacklogThreshold + "）");
    }

    /**
     * Leader 切换告警（由 LeaderElector 监听器调用）
     */
    public void onLeaderSwitch(String nodeId, long token) {
        createAlert("LEADER_SWITCH",
                "Leader 切换: nodeId=" + nodeId + ", token=" + token);
    }

    /**
     * 死信告警（由 RetryOrchestrator 在死信落库后调用，补全设计中的 5 种告警规则）
     */
    public void reportDeadLetter(long taskId, long execLogId) {
        createAlert("DEAD_LETTER",
                "死信产生: taskId=" + taskId + ", execLogId=" + execLogId + "，请人工介入");
    }

    /**
     * 去重查询：同类型+同内容在指定分钟窗口内是否已告警过
     */
    private boolean recentlyAlerted(String type, String content, int windowMinutes) {
        var wrapper = new LambdaQueryWrapper<SchedAlertLog>()
                .eq(SchedAlertLog::getAlertType, type)
                .eq(SchedAlertLog::getContent, content)
                .gt(SchedAlertLog::getCreateTime, LocalDateTime.now().minusMinutes(windowMinutes));
        return alertLogMapper.selectCount(wrapper) > 0;
    }

    /**
     * 去重查询（类型级）：用于内容会变化但需按类型限频的告警（如队列积压）
     */
    private boolean recentlyAlertedType(String type, int windowMinutes) {
        var wrapper = new LambdaQueryWrapper<SchedAlertLog>()
                .eq(SchedAlertLog::getAlertType, type)
                .gt(SchedAlertLog::getCreateTime, LocalDateTime.now().minusMinutes(windowMinutes));
        return alertLogMapper.selectCount(wrapper) > 0;
    }

    private void createAlert(String type, String content) {
        // 去重维度：类型 + 内容（1 分钟窗口）。
        // 不能只按类型去重：否则同一分钟内不同任务的 TASK_FAIL 告警会被吞掉。
        if (recentlyAlerted(type, content, 1)) return;

        SchedAlertLog alert = new SchedAlertLog();
        alert.setAlertType(type);
        alert.setContent(content);
        alert.setCreateTime(LocalDateTime.now());
        alertLogMapper.insert(alert);
        log.warn("告警: [{}] {}", type, content);

        // Webhook 通知（复用带超时的 RestTemplate）
        if (webhookUrl != null && !webhookUrl.isBlank()) {
            try {
                restTemplate.postForObject(webhookUrl,
                        new HttpEntity<>(Map.of("type", type, "content", content)),
                        String.class);
            } catch (Exception e) {
                log.warn("Webhook 通知失败: {}", e.getMessage());
            }
        }
    }
}
