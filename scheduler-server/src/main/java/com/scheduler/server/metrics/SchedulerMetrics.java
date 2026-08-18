package com.scheduler.server.metrics;

import com.scheduler.server.cluster.LeaderElector;
import com.scheduler.server.worker.WorkerRegistryService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/**
 * 自定义指标组件
 * 绑定到 Micrometer，暴露 Prometheus 格式
 * Counter 在构造时注册一次，实例方法供分发/回调/死信路径调用
 */
@Component
public class SchedulerMetrics {

    private final Gauge onlineWorkers;
    private final Gauge retryWaiting;
    private final Gauge isLeader;

    private final Counter triggerSuccess;
    private final Counter triggerFail;
    private final Counter execSuccess;
    private final Counter execFail;
    private final Counter deadTotal;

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

        this.triggerSuccess = Counter.builder("sched_trigger_total")
                .tag("result", "success")
                .description("分发成功次数")
                .register(registry);
        this.triggerFail = Counter.builder("sched_trigger_total")
                .tag("result", "fail")
                .description("分发失败次数")
                .register(registry);
        this.execSuccess = Counter.builder("sched_exec_total")
                .tag("status", "SUCCESS")
                .description("执行成功次数")
                .register(registry);
        this.execFail = Counter.builder("sched_exec_total")
                .tag("status", "FAILED")
                .description("执行失败次数")
                .register(registry);
        this.deadTotal = Counter.builder("sched_dead_total")
                .description("进入死信的累计次数")
                .register(registry);
    }

    /**
     * 记录分发结果
     */
    public void recordTrigger(boolean success) {
        (success ? triggerSuccess : triggerFail).increment();
    }

    /**
     * 记录执行结果
     */
    public void recordExec(String status) {
        if ("SUCCESS".equals(status)) {
            execSuccess.increment();
        } else {
            execFail.increment();
        }
    }

    /**
     * 记录死信
     */
    public void recordDead() {
        deadTotal.increment();
    }
}
