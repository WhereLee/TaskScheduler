package com.scheduler.core.route;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * LeastActiveRoute 单测：runningCount 最小优先；平局取字典序
 */
class LeastActiveRouteTest {

    private final LeastActiveRoute route = new LeastActiveRoute();

    @Test
    void testSelectLeastActive() {
        List<RouteStrategy.WorkerInfo> workers = List.of(
                new RouteStrategy.WorkerInfo("w1", "127.0.0.1", 9101, "app", 5),
                new RouteStrategy.WorkerInfo("w2", "127.0.0.1", 9102, "app", 2),
                new RouteStrategy.WorkerInfo("w3", "127.0.0.1", 9103, "app", 8)
        );
        RouteStrategy.WorkerInfo selected = route.route(1, workers);
        assertNotNull(selected);
        assertEquals("w2", selected.workerId()); // runningCount=2 最小
    }

    @Test
    void testTieBreakByWorkerId() {
        List<RouteStrategy.WorkerInfo> workers = List.of(
                new RouteStrategy.WorkerInfo("w2", "127.0.0.1", 9102, "app", 3),
                new RouteStrategy.WorkerInfo("w1", "127.0.0.1", 9101, "app", 3),
                new RouteStrategy.WorkerInfo("w3", "127.0.0.1", 9103, "app", 3)
        );
        RouteStrategy.WorkerInfo selected = route.route(1, workers);
        assertNotNull(selected);
        assertEquals("w1", selected.workerId()); // 字典序最小
    }

    @Test
    void testEmptyWorkers() {
        assertNull(route.route(1, List.of()));
        assertNull(route.route(1, null));
    }
}
