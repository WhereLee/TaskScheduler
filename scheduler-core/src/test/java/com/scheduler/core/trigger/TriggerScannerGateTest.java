package com.scheduler.core.trigger;

import com.scheduler.core.dispatch.TaskDispatchTarget;
import com.scheduler.core.spi.ExecLogRecorder;
import com.scheduler.core.spi.LeaderGate;
import com.scheduler.core.spi.TaskLoader;
import com.scheduler.core.spi.TaskLoader.SchedTaskInfo;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.List;

import static org.mockito.ArgumentMatchers.*;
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

    /**
     * 触发时间计算失败的任务（如 fixedInterval 为空）：
     * 必须清空 next_trigger_time 停用调度，否则任务永远 due、每秒重复触发
     */
    @Test
    void testInvalidTaskClearsNextTriggerAndSkipsDispatch() {
        TaskLoader taskLoader = mock(TaskLoader.class);
        ExecLogRecorder execLogRecorder = mock(ExecLogRecorder.class);
        TaskDispatchTarget dispatchTarget = mock(TaskDispatchTarget.class);
        LeaderGate leaderGate = () -> true;

        LocalDateTime oldNext = LocalDateTime.of(2026, 1, 1, 0, 0, 0);
        SchedTaskInfo task = new SchedTaskInfo(1L, "t", "g", "h", "FIXED_RATE",
                null, null, null, 1, oldNext, 300);
        when(taskLoader.selectDueTasks(any())).thenReturn(List.of(task));
        when(taskLoader.casUpdateNextTrigger(eq(1L), eq(oldNext), isNull())).thenReturn(true);

        TriggerScanner scanner = new TriggerScanner(taskLoader, execLogRecorder, dispatchTarget, leaderGate);
        scanner.tick();

        // 清空 next_trigger_time（停用自动调度）
        verify(taskLoader).casUpdateNextTrigger(eq(1L), eq(oldNext), isNull());
        // 不写日志、不分发
        verify(execLogRecorder, never()).insertWaiting(anyLong(), any());
        verify(dispatchTarget, never()).dispatch(any(), anyLong(), any());
    }
}
