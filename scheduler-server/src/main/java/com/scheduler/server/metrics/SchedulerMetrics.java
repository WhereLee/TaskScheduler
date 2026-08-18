package com.scheduler.server.metrics;

import com.scheduler.server.cluster.LeaderElector;
import com.scheduler.server.worker.WorkerRegistryService;
import io.micrometer.core.instrument.*;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/**
 * 自定义指标组件
 * 绑定到 Micrometer，暴露 Prometheus 格式
 */
@Component
public class SchedulerMetrics {

    private final Gauge onlineWorkers;
    private final Gauge retryWaiting;
    private final Gauge isLeader;

    public SchedulerMetrics(MeterRegistry registry,
                             WorkerRegistryService workerRegistryService,
                             StringRedisTemplate redis,
                             LeaderElector leaderElector) {
        this.onlineWorkers = Gauge.builder("sched_online_workers",
                        workerRegistryService, ws -> ws.listOnlineWorkers().size())
                .description("在线 Worker 数")
                .register(registry);

        this.retryWaiting = Gauge.builder("sched_retry_waiting",
                        redis, r -> {
                            Long size = r.opsForZSet().zCard("sched:retry_delay_queue");
                            return size != null ? size : 0;
                        })
                .description("等待重试的任务数")
                .register(registry);

        this.isLeader = Gauge.builder("sched_leader",
                        leaderElector, le -> le.isLeader() ? 1 : 0)
                .description("本节点是否 Leader")
                .register(registry);
    }

    /**
     * 记录分发结果
     */
    public static void recordTrigger(MeterRegistry registry, boolean success) {
        Counter.builder("sched_trigger_total")
                .tag("result", success ? "success" : "fail")
                .description("分发总次数")
                .register(registry).increment();
    }

    /**
     * 记录执行结果
     */
    public static void recordExec(MeterRegistry registry, String status) {
        Counter.builder("sched_exec_total")
                .tag("status", status)
                .description("执行结果计数")
                .register(registry).increment();
    }

    /**
     * 记录死信
     */
    public static void recordDead(MeterRegistry registry) {
        Counter.builder("sched_dead_total")
                .description("进入死信的累计次数")
                .register(registry).increment();
    }
}
