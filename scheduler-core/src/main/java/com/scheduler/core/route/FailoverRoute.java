package com.scheduler.core.route;

import java.util.List;

/**
 * 故障转移路由：按 workerId 字典序遍历，选第一个 runningCount 低于阈值的
 */
public class FailoverRoute implements RouteStrategy {

    /** runningCount 阈值，超过视为过载 */
    private static final int LOAD_THRESHOLD = 10;

    @Override
    public WorkerInfo route(long taskId, List<WorkerInfo> workers) {
        if (workers == null || workers.isEmpty()) return null;
        // 按 workerId 字典序排序
        List<WorkerInfo> sorted = workers.stream()
                .sorted(java.util.Comparator.comparing(WorkerInfo::workerId))
                .toList();
        // 选第一个 runningCount 低于阈值的
        for (WorkerInfo worker : sorted) {
            if (worker.runningCount() < LOAD_THRESHOLD) {
                return worker;
            }
        }
        // 所有过载，降级选字典序第一个
        return sorted.get(0);
    }
}
