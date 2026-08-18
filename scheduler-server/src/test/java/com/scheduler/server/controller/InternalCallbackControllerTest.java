package com.scheduler.server.controller;

import com.scheduler.common.dto.CallbackDTO;
import com.scheduler.core.spi.ExecLogRecorder;
import com.scheduler.server.delay.DelayedTaskService;
import com.scheduler.server.dispatch.TriggerDispatcher;
import com.scheduler.server.entity.SchedExecLog;
import com.scheduler.server.mapper.SchedExecLogMapper;
import com.scheduler.server.mapper.SchedTaskMapper;
import com.scheduler.server.metrics.SchedulerMetrics;
import com.scheduler.server.retry.RetryOrchestrator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.ResponseEntity;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.LocalDateTime;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * 回调接口单元测试
 * 重点回归：Fencing Token 与日志分发 token 比对（而非当前 Leader token 比对）
 */
@ExtendWith(MockitoExtension.class)
class InternalCallbackControllerTest {

    @Mock SchedExecLogMapper execLogMapper;
    @Mock SchedTaskMapper taskMapper;
    @Mock ExecLogRecorder execLogRecorder;
    @Mock RetryOrchestrator retryOrchestrator;
    @Mock TriggerDispatcher triggerDispatcher;
    @Mock DelayedTaskService delayedTaskService;
    @Mock SchedulerMetrics schedulerMetrics;

    InternalCallbackController controller;

    @BeforeEach
    void setUp() {
        controller = new InternalCallbackController(
                execLogMapper, taskMapper, execLogRecorder, retryOrchestrator,
                triggerDispatcher, delayedTaskService, schedulerMetrics);
        ReflectionTestUtils.setField(controller, "internalKey", "test-key");
    }

    private CallbackDTO dto(long execLogId, boolean success, long token) {
        CallbackDTO dto = new CallbackDTO();
        dto.setExecLogId(execLogId);
        dto.setSuccess(success);
        dto.setStartTime(LocalDateTime.now());
        dto.setEndTime(LocalDateTime.now());
        dto.setFencingToken(token);
        return dto;
    }

    private SchedExecLog log(long id, String status, Long fencingToken) {
        SchedExecLog log = new SchedExecLog();
        log.setId(id);
        log.setTaskId(1L);
        log.setStatus(status);
        log.setFencingToken(fencingToken);
        log.setRetryRound(0);
        return log;
    }

    @Test
    @DisplayName("鉴权失败 → 401")
    void invalidKey_returns401() {
        ResponseEntity<Map<String, Object>> resp = controller.callback("wrong-key", dto(1, true, 5));
        assertThat(resp.getStatusCode().value()).isEqualTo(401);
        verifyNoInteractions(execLogMapper);
    }

    @Test
    @DisplayName("回调 token 与日志分发 token 一致 → 正常写入")
    void matchingToken_updatesResult() {
        when(execLogMapper.selectById(1L)).thenReturn(log(1L, "DISPATCHED", 5L));
        when(execLogMapper.updateResultIfPending(eq(1L), eq("SUCCESS"), any(), any(), isNull(), isNull()))
                .thenReturn(1);

        ResponseEntity<Map<String, Object>> resp = controller.callback("test-key", dto(1, true, 5));

        assertThat(resp.getBody().get("success")).isEqualTo(true);
        verify(execLogMapper).updateResultIfPending(eq(1L), eq("SUCCESS"), any(), any(), isNull(), isNull());
        verify(schedulerMetrics).recordExec("SUCCESS");
    }

    @Test
    @DisplayName("回归：Leader 切换后，旧 Leader 分发的任务（token=5）回调给新 Leader → 必须接受，不得误拒")
    void leaderSwitch_oldLeaderCallback_stillAccepted() {
        // 日志分发 token=5；若实现错误地与"当前 Leader token=6"比对，此场景会被误拒
        // 导致结果丢失 + 兜底扫描误判失败重复执行。正确实现只比对日志自身 token。
        when(execLogMapper.selectById(1L)).thenReturn(log(1L, "DISPATCHED", 5L));
        when(execLogMapper.updateResultIfPending(eq(1L), eq("SUCCESS"), any(), any(), isNull(), isNull()))
                .thenReturn(1);

        ResponseEntity<Map<String, Object>> resp = controller.callback("test-key", dto(1, true, 5));

        assertThat(resp.getBody().get("success")).isEqualTo(true);
        verify(execLogMapper).updateResultIfPending(eq(1L), eq("SUCCESS"), any(), any(), isNull(), isNull());
    }

    @Test
    @DisplayName("日志已被更高 token 重新分发，旧执行结果迟到 → 拒绝写入")
    void staleToken_rejected() {
        // 日志 fencing_token=6（新 Leader 重新分发），旧执行（token=5）迟到回调
        when(execLogMapper.selectById(1L)).thenReturn(log(1L, "DISPATCHED", 6L));

        ResponseEntity<Map<String, Object>> resp = controller.callback("test-key", dto(1, true, 5));

        assertThat(resp.getBody().get("success")).isEqualTo(false);
        assertThat(resp.getBody().get("reason")).isEqualTo("stale fencing token");
        verify(execLogMapper, never()).updateResultIfPending(anyLong(), any(), any(), any(), any(), any());
    }

    @Test
    @DisplayName("终态保护：SUCCESS 后迟到回调不覆盖")
    void terminalState_ignored() {
        when(execLogMapper.selectById(1L)).thenReturn(log(1L, "SUCCESS", 5L));

        ResponseEntity<Map<String, Object>> resp = controller.callback("test-key", dto(1, false, 5));

        assertThat(resp.getBody().get("success")).isEqualTo(true);
        assertThat(resp.getBody().get("reason")).isEqualTo("terminal state");
        verify(retryOrchestrator, never()).onFailure(any());
    }

    @Test
    @DisplayName("条件 UPDATE 影响 0 行 → 幂等忽略，不进重试编排")
    void zeroRows_idempotentSkip() {
        when(execLogMapper.selectById(1L)).thenReturn(log(1L, "DISPATCHED", 5L));
        when(execLogMapper.updateResultIfPending(anyLong(), any(), any(), any(), any(), any()))
                .thenReturn(0);

        ResponseEntity<Map<String, Object>> resp = controller.callback("test-key", dto(1, false, 5));

        assertThat(resp.getBody().get("reason")).isEqualTo("already processed");
        verify(retryOrchestrator, never()).onFailure(any());
    }

    @Test
    @DisplayName("失败回调写入成功 → 重新读库后走重试编排")
    void failure_triggersRetryOrchestration() {
        SchedExecLog dispatched = log(1L, "DISPATCHED", 5L);
        SchedExecLog failed = log(1L, "FAILED", 5L);
        when(execLogMapper.selectById(1L)).thenReturn(dispatched).thenReturn(failed);
        when(execLogMapper.updateResultIfPending(eq(1L), eq("FAILED"), any(), any(), any(), any()))
                .thenReturn(1);

        CallbackDTO dto = dto(1, false, 5);
        dto.setErrorMsg("boom");
        controller.callback("test-key", dto);

        verify(retryOrchestrator).onFailure(failed);
    }
}
