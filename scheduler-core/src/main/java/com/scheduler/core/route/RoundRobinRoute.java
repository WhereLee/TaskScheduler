package com.scheduler.core.route;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 轮询路由：每任务一个游标，依次分配
 * 文档要求用 Redis INCR sched:rr:{taskId}，本阶段先用本地计数器演示
 * Phase 4 多实例时切换为 Redis INCR
 */
public class RoundRobinRoute implements RouteStrategy {

    /** 全局轮询计数器（本地内存，Phase 4 替换为 Redis INCR） */
    private final AtomicLong counter = new AtomicLong(0);

    @Override
    public WorkerInfo route(long taskId, List<WorkerInfo> workers) {
        if (workers == null || workers.isEmpty()) return null;
        long idx = counter.getAndIncrement();
        int index = (int) (idx % workers.size());
        if (index < 0) index += workers.size();
        return workers.get(index);
    }
}
