package com.scheduler.core.route;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * FailoverRoute 单测：跳过超阈值节点
 */
class FailoverRouteTest {

    private final FailoverRoute route = new FailoverRoute();

    @Test
    void testSelectUnderThreshold() {
        List<RouteStrategy.WorkerInfo> workers = List.of(
                new RouteStrategy.WorkerInfo("w1", "127.0.0.1", 9101, "app", 15), // 过载
                new RouteStrategy.WorkerInfo("w2", "127.0.0.1", 9102, "app", 3),  // 正常
                new RouteStrategy.WorkerInfo("w3", "127.0.0.1", 9103, "app", 8)   // 正常
        );
        RouteStrategy.WorkerInfo selected = route.route(1, workers);
        assertNotNull(selected);
        // 字典序第一个低于阈值的是 w2（w1 过载被跳过）
        assertEquals("w2", selected.workerId());
    }

    @Test
    void testAllOverloaded() {
        List<RouteStrategy.WorkerInfo> workers = List.of(
                new RouteStrategy.WorkerInfo("w2", "127.0.0.1", 9102, "app", 20),
                new RouteStrategy.WorkerInfo("w1", "127.0.0.1", 9101, "app", 15)
        );
        RouteStrategy.WorkerInfo selected = route.route(1, workers);
        assertNotNull(selected);
        // 全过载降级选字典序第一个
        assertEquals("w1", selected.workerId());
    }

    @Test
    void testEmptyWorkers() {
        assertNull(route.route(1, List.of()));
        assertNull(route.route(1, null));
    }
}
