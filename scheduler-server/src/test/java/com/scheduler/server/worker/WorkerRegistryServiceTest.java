package com.scheduler.server.worker;

import com.scheduler.core.route.RouteStrategy;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.SetOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * WorkerRegistryService 单测（mock StringRedisTemplate）
 */
@ExtendWith(MockitoExtension.class)
class WorkerRegistryServiceTest {

    @Mock
    private StringRedisTemplate redis;

    @Mock
    private SetOperations<String, String> setOps;

    @InjectMocks
    private WorkerRegistryService workerRegistryService;

    @Test
    void testListOnlineWorkersEmpty() {
        when(redis.opsForSet()).thenReturn(setOps);
        when(setOps.members("sched:workers")).thenReturn(null);

        List<RouteStrategy.WorkerInfo> workers = workerRegistryService.listOnlineWorkers();
        assertNotNull(workers);
        assertTrue(workers.isEmpty());
    }

    @Test
    void testListOnlineWorkersWithExpiredWorker() {
        when(redis.opsForSet()).thenReturn(setOps);
        when(setOps.members("sched:workers")).thenReturn(java.util.Set.of("w1"));
        when(redis.hasKey("sched:worker:w1")).thenReturn(false);
        // w1 已过期，应被清理
        when(setOps.remove("sched:workers", "w1")).thenReturn(1L);

        List<RouteStrategy.WorkerInfo> workers = workerRegistryService.listOnlineWorkers();
        assertNotNull(workers);
        assertTrue(workers.isEmpty());
        verify(setOps).remove("sched:workers", "w1");
    }
}
