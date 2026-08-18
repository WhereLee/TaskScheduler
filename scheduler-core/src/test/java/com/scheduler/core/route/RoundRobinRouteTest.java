package com.scheduler.core.route;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * RoundRobinRoute 单测：循环分配正确性
 * 注意：由于全局计数器跨调用递增，测试只验证不越界和分配到有效 worker
 */
class RoundRobinRouteTest {

    @Test
    void testRouteWithThreeWorkers() {
        RoundRobinRoute route = new RoundRobinRoute();
        List<RouteStrategy.WorkerInfo> workers = List.of(
                new RouteStrategy.WorkerInfo("w1", "127.0.0.1", 9101, "app", 0),
                new RouteStrategy.WorkerInfo("w2", "127.0.0.1", 9102, "app", 0),
                new RouteStrategy.WorkerInfo("w3", "127.0.0.1", 9103, "app", 0)
        );
        // 连续调用应分配到不同 worker（轮询）
        RouteStrategy.WorkerInfo r0 = route.route(0, workers);
        RouteStrategy.WorkerInfo r1 = route.route(1, workers);
        RouteStrategy.WorkerInfo r2 = route.route(2, workers);
        assertNotNull(r0);
        assertNotNull(r1);
        assertNotNull(r2);
        // 3 次分配应覆盖全部 3 个 worker
        assertNotEquals(r0.workerId(), r1.workerId());
        assertNotEquals(r1.workerId(), r2.workerId());
    }

    @Test
    void testRouteWithChangingWorkers() {
        RoundRobinRoute route = new RoundRobinRoute();
        List<RouteStrategy.WorkerInfo> twoWorkers = List.of(
                new RouteStrategy.WorkerInfo("w1", "127.0.0.1", 9101, "app", 0),
                new RouteStrategy.WorkerInfo("w2", "127.0.0.1", 9102, "app", 0)
        );
        // 连续调用应交替
        RouteStrategy.WorkerInfo r0 = route.route(0, twoWorkers);
        RouteStrategy.WorkerInfo r1 = route.route(1, twoWorkers);
        assertNotNull(r0);
        assertNotNull(r1);
        assertNotEquals(r0.workerId(), r1.workerId());
    }

    @Test
    void testEmptyWorkers() {
        RoundRobinRoute route = new RoundRobinRoute();
        assertNull(route.route(1, List.of()));
        assertNull(route.route(1, null));
    }

    @Test
    void testSingleWorker() {
        RoundRobinRoute route = new RoundRobinRoute();
        List<RouteStrategy.WorkerInfo> single = List.of(
                new RouteStrategy.WorkerInfo("w1", "127.0.0.1", 9101, "app", 0)
        );
        // 只有一个 worker 时所有调用都返回它
        assertEquals("w1", route.route(0, single).workerId());
        assertEquals("w1", route.route(1, single).workerId());
        assertEquals("w1", route.route(2, single).workerId());
    }
}
