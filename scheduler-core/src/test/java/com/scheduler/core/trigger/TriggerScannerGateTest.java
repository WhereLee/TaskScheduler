package com.scheduler.core.trigger;

import com.scheduler.core.dispatch.TaskDispatchTarget;
import com.scheduler.core.spi.ExecLogRecorder;
import com.scheduler.core.spi.LeaderGate;
import com.scheduler.core.spi.TaskLoader;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.List;

import static org.mockito.Mockito.*;

/**
 * TriggerScanner Leader 门禁测试
 * Follower 状态下 tick 直接返回，不查 DB
 */
class TriggerScannerGateTest {

    @Test
    void testFollowerDoesNotQueryDb() {
        TaskLoader taskLoader = mock(TaskLoader.class);
        ExecLogRecorder execLogRecorder = mock(ExecLogRecorder.class);
        TaskDispatchTarget dispatchTarget = mock(TaskDispatchTarget.class);
        LeaderGate leaderGate = () -> false; // Follower

        TriggerScanner scanner = new TriggerScanner(taskLoader, execLogRecorder, dispatchTarget, leaderGate);
        scanner.tick();

        // Follower 不应查 DB
        verify(taskLoader, never()).selectDueTasks(any());
    }

    @Test
    void testLeaderQueriesDb() {
        TaskLoader taskLoader = mock(TaskLoader.class);
        ExecLogRecorder execLogRecorder = mock(ExecLogRecorder.class);
        TaskDispatchTarget dispatchTarget = mock(TaskDispatchTarget.class);
        LeaderGate leaderGate = () -> true; // Leader

        when(taskLoader.selectDueTasks(any(LocalDateTime.class))).thenReturn(List.of());

        TriggerScanner scanner = new TriggerScanner(taskLoader, execLogRecorder, dispatchTarget, leaderGate);
        scanner.tick();

        verify(taskLoader).selectDueTasks(any());
    }
}
