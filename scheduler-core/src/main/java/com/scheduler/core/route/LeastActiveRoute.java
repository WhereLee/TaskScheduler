package com.scheduler.core.route;

import java.util.Comparator;
import java.util.List;

/**
 * 最小活跃数路由：选 runningCount 最小的 Worker（相同取字典序最小）
 */
public class LeastActiveRoute implements RouteStrategy {

    @Override
    public WorkerInfo route(long taskId, List<WorkerInfo> workers) {
        if (workers == null || workers.isEmpty()) return null;
        return workers.stream()
                .min(Comparator.comparingInt(WorkerInfo::runningCount)
                        .thenComparing(WorkerInfo::workerId))
                .orElse(null);
    }
}
