package com.scheduler.server.cluster;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * LeaderElector 单测
 * 验证抢锁成功/失败、续期失败降级、监听器回调
 */
@ExtendWith(MockitoExtension.class)
class LeaderElectorTest {

    @Mock
    private StringRedisTemplate redis;

    @Mock
    private ValueOperations<String, String> valueOps;

    private LeaderElector elector;

    @BeforeEach
    void setUp() {
        when(redis.opsForValue()).thenReturn(valueOps);
        elector = new LeaderElector(redis, "test-node", 10);
    }

    @Test
    void testAttemptTakeoverSuccess() {
        when(valueOps.increment("sched:fencing_token")).thenReturn(1L);
        when(valueOps.setIfAbsent(eq("sched:leader"), anyString(), any(Duration.class)))
                .thenReturn(true);

        elector.tryAcquireOrRenew();

        assertTrue(elector.isLeader());
        assertEquals(1L, elector.currentToken());
    }

    @Test
    void testAttemptTakeoverFailure() {
        when(valueOps.increment("sched:fencing_token")).thenReturn(1L);
        when(valueOps.setIfAbsent(eq("sched:leader"), anyString(), any(Duration.class)))
                .thenReturn(false);

        elector.tryAcquireOrRenew();

        assertFalse(elector.isLeader());
        assertEquals(-1, elector.currentToken());
    }

    @Test
    void testRenewSuccess() {
        // 先晋升为 Leader
        when(valueOps.increment("sched:fencing_token")).thenReturn(1L);
        when(valueOps.setIfAbsent(eq("sched:leader"), anyString(), any(Duration.class)))
                .thenReturn(true);
        elector.tryAcquireOrRenew();
        assertTrue(elector.isLeader());

        // 续期成功（Lua 脚本返回 1）
        when(redis.execute(any(), anyList(), anyString(), anyString())).thenReturn(1L);
        elector.tryAcquireOrRenew();
        assertTrue(elector.isLeader());
    }

    @Test
    void testRenewFailureDegrade() {
        // 先晋升为 Leader
        when(valueOps.increment("sched:fencing_token")).thenReturn(1L);
        when(valueOps.setIfAbsent(eq("sched:leader"), anyString(), any(Duration.class)))
                .thenReturn(true);
        elector.tryAcquireOrRenew();
        assertTrue(elector.isLeader());

        // 续期失败（Lua 脚本返回 0）→ 降级
        AtomicBoolean lost = new AtomicBoolean(false);
        elector.addListener(new LeaderElector.LeaderChangeListener() {
            @Override
            public void onLoseLeadership() {
                lost.set(true);
            }
        });
        when(redis.execute(any(), anyList(), anyString(), anyString())).thenReturn(0L);
        elector.tryAcquireOrRenew();

        assertFalse(elector.isLeader());
        assertTrue(lost.get(), "监听器应被触发");
    }

    @Test
    void testBecomeLeaderListener() {
        AtomicBoolean became = new AtomicBoolean(false);
        elector.addListener(new LeaderElector.LeaderChangeListener() {
            @Override
            public void onBecomeLeader(long token) {
                became.set(true);
            }
        });

        when(valueOps.increment("sched:fencing_token")).thenReturn(5L);
        when(valueOps.setIfAbsent(eq("sched:leader"), anyString(), any(Duration.class)))
                .thenReturn(true);
        elector.tryAcquireOrRenew();

        assertTrue(became.get());
    }
}
