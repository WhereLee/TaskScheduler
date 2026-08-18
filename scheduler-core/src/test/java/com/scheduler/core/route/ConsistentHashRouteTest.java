package com.scheduler.core.route;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/**
 * ConsistentHashRoute 单测：相同 taskId 始终路由同一节点；增删节点后仅部分 key 迁移
 */
class ConsistentHashRouteTest {

    private final ConsistentHashRoute route = new ConsistentHashRoute();

    @Test
    void testSameTaskAlwaysRouteSameNode() {
        List<RouteStrategy.WorkerInfo> workers = List.of(
                new RouteStrategy.WorkerInfo("w1", "127.0.0.1", 9101, "app", 0),
                new RouteStrategy.WorkerInfo("w2", "127.0.0.1", 9102, "app", 0),
                new RouteStrategy.WorkerInfo("w3", "127.0.0.1", 9103, "app", 0)
        );
        // 相同 taskId 多次路由应得到同一结果
        RouteStrategy.WorkerInfo first = route.route(42, workers);
        for (int i = 0; i < 100; i++) {
            assertEquals(first.workerId(), route.route(42, workers).workerId());
        }
    }

    @Test
    void testAddNodeOnlyPartialMigration() {
        List<RouteStrategy.WorkerInfo> threeWorkers = List.of(
                new RouteStrategy.WorkerInfo("w1", "127.0.0.1", 9101, "app", 0),
                new RouteStrategy.WorkerInfo("w2", "127.0.0.1", 9102, "app", 0),
                new RouteStrategy.WorkerInfo("w3", "127.0.0.1", 9103, "app", 0)
        );
        // 记录 1000 个 key 在 3 节点时的路由结果
        java.util.Map<Integer, String> before = new java.util.HashMap<>();
        for (int i = 0; i < 1000; i++) {
            before.put(i, route.route(i, threeWorkers).workerId());
        }
        // 添加第 4 个节点
        List<RouteStrategy.WorkerInfo> fourWorkers = new ArrayList<>(threeWorkers);
        fourWorkers.add(new RouteStrategy.WorkerInfo("w4", "127.0.0.1", 9104, "app", 0));
        // 统计迁移的 key 数量
        int migrated = 0;
        for (int i = 0; i < 1000; i++) {
            String after = route.route(i, fourWorkers).workerId();
            if (!before.get(i).equals(after)) migrated++;
        }
        // 一致性哈希应该只有约 1/4 的 key 迁移（理论值 250），允许到 400
        assertTrue(migrated < 400, "迁移 key 数 " + migrated + " 过多，一致性哈希效果不佳");
        assertTrue(migrated > 50, "迁移 key 数 " + migrated + " 过少，可能有问题");
    }

    @Test
    void testEmptyWorkers() {
        assertNull(route.route(1, List.of()));
        assertNull(route.route(1, null));
    }
}
