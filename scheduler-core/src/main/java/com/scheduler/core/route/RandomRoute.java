package com.scheduler.core.route;

import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 随机路由：随机选择一个 Worker
 */
public class RandomRoute implements RouteStrategy {

    @Override
    public WorkerInfo route(long taskId, List<WorkerInfo> workers) {
        if (workers == null || workers.isEmpty()) return null;
        int index = ThreadLocalRandom.current().nextInt(workers.size());
        return workers.get(index);
    }
}
