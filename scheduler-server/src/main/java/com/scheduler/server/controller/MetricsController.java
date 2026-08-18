package com.scheduler.server.controller;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.metadata.IPage;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.scheduler.common.model.Result;
import com.scheduler.server.cluster.LeaderElector;
import com.scheduler.server.entity.SchedAlertLog;
import com.scheduler.server.entity.SchedExecLog;
import com.scheduler.server.mapper.SchedAlertLogMapper;
import com.scheduler.server.mapper.SchedDeadTaskMapper;
import com.scheduler.server.mapper.SchedExecLogMapper;
import com.scheduler.server.worker.WorkerRegistryService;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.*;
import java.util.stream.Collectors;

/**
 * 告警 + 监控大盘 API
 */
@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
public class MetricsController {

    private final SchedAlertLogMapper alertLogMapper;
    private final SchedExecLogMapper execLogMapper;
    private final SchedDeadTaskMapper deadTaskMapper;
    private final WorkerRegistryService workerRegistryService;
    private final LeaderElector leaderElector;
    private final StringRedisTemplate redis;

    /**
     * 告警记录分页查询
     */
    @GetMapping("/alerts")
    public Result<IPage<SchedAlertLog>> alerts(
            @RequestParam(defaultValue = "1") int pageNum,
            @RequestParam(defaultValue = "20") int pageSize) {
        var wrapper = new LambdaQueryWrapper<SchedAlertLog>()
                .orderByDesc(SchedAlertLog::getCreateTime);
        return Result.ok(alertLogMapper.selectPage(new Page<>(pageNum, pageSize), wrapper));
    }

    /**
     * 大盘聚合数据
     */
    @GetMapping("/metrics/summary")
    public Result<Map<String, Object>> summary() {
        Map<String, Object> data = new HashMap<>();

        // 在线 Worker
        var workers = workerRegistryService.listOnlineWorkers();
        data.put("onlineWorkers", workers.size());
        data.put("workers", workers.stream().map(w -> Map.of(
                "workerId", w.workerId(),
                "ip", w.ip(),
                "port", w.port(),
                "runningCount", w.runningCount()
        )).collect(Collectors.toList()));

        // Leader 状态
        data.put("leaderNodeId", leaderElector.getNodeId());
        data.put("isLeader", leaderElector.isLeader());

        // 今日统计
        LocalDateTime todayStart = LocalDateTime.of(LocalDate.now(), LocalTime.MIN);
        var todayWrapper = new LambdaQueryWrapper<SchedExecLog>()
                .ge(SchedExecLog::getTriggerTime, todayStart);
        List<SchedExecLog> todayLogs = execLogMapper.selectList(todayWrapper);
        long todayTotal = todayLogs.size();
        long todaySuccess = todayLogs.stream().filter(l -> "SUCCESS".equals(l.getStatus())).count();
        data.put("todayTotal", todayTotal);
        data.put("todaySuccessRate", todayTotal > 0 ? Math.round(todaySuccess * 100.0 / todayTotal) / 100.0 : 1.0);

        // 死信数
        var deadWrapper = new LambdaQueryWrapper<com.scheduler.server.entity.SchedDeadTask>()
                .eq(com.scheduler.server.entity.SchedDeadTask::getHandled, 0);
        data.put("deadCount", deadTaskMapper.selectCount(deadWrapper));

        // 重试等待数
        Long retryWaiting = redis.opsForZSet().zCard("sched:retry_delay_queue");
        data.put("retryWaiting", retryWaiting != null ? retryWaiting : 0);

        // 状态分布
        Map<String, Long> distribution = todayLogs.stream()
                .collect(Collectors.groupingBy(SchedExecLog::getStatus, Collectors.counting()));
        data.put("statusDistribution", distribution);

        // 最近 1 小时按分钟聚合
        LocalDateTime hourAgo = LocalDateTime.now().minusHours(1);
        var recentWrapper = new LambdaQueryWrapper<SchedExecLog>()
                .ge(SchedExecLog::getTriggerTime, hourAgo)
                .orderByAsc(SchedExecLog::getTriggerTime);
        List<SchedExecLog> recentLogs = execLogMapper.selectList(recentWrapper);
        Map<String, Map<String, Long>> recentHour = new LinkedHashMap<>();
        for (SchedExecLog log_ : recentLogs) {
            String minute = log_.getTriggerTime().toString().substring(0, 16); // "2026-08-18T14:01"
            recentHour.computeIfAbsent(minute, k -> new HashMap<>());
            Map<String, Long> counts = recentHour.get(minute);
            counts.merge(log_.getStatus(), 1L, Long::sum);
        }
        data.put("recentHour", recentHour.entrySet().stream()
                .map(e -> {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("minute", e.getKey());
                    m.putAll(e.getValue());
                    return m;
                })
                .collect(Collectors.toList()));

        return Result.ok(data);
    }
}
