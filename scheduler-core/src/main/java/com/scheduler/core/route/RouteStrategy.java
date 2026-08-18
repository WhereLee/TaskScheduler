package com.scheduler.core.route;

import java.util.List;

/**
 * 路由策略接口
 * 决定任务分发给哪个 Worker 执行
 */
public interface RouteStrategy {

    /**
     * 从在线 Worker 列表中选择一个
     *
     * @param taskId  任务 ID（用于一致性哈希等策略）
     * @param workers 在线 Worker 列表（至少 1 个）
     * @return 选中的 Worker
     */
    WorkerInfo route(long taskId, List<WorkerInfo> workers);

    /**
     * Worker 信息（路由策略内部使用）
     */
    record WorkerInfo(String workerId, String ip, int port, String appName, int runningCount) {
    }
}
