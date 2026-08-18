package com.scheduler.server.service;

import com.scheduler.common.exception.BizException;
import com.scheduler.core.spi.ExecLogRecorder;
import com.scheduler.server.dispatch.TriggerDispatcher;
import com.scheduler.server.entity.SchedTask;
import com.scheduler.server.mapper.SchedTaskMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/**
 * TaskService 单元测试（mock Mapper）
 */
@ExtendWith(MockitoExtension.class)
class TaskServiceTest {

    @Mock
    private SchedTaskMapper taskMapper;

    @Mock
    private ExecLogRecorder execLogRecorder;

    @Mock
    private TriggerDispatcher triggerDispatcher;

    @InjectMocks
    private TaskService taskService;

    private SchedTask validCronTask;

    @BeforeEach
    void setUp() {
        validCronTask = new SchedTask();
        validCronTask.setTaskName("test-cron");
        validCronTask.setJobHandler("helloJob");
        validCronTask.setTriggerType("CRON");
        validCronTask.setCronExpr("*/5 * * * * ?");
    }

    @Test
    void testCreateSuccess() {
        when(taskMapper.selectCount(any())).thenReturn(0L);
        when(taskMapper.insert(any(SchedTask.class))).thenAnswer(invocation -> {
            SchedTask t = invocation.getArgument(0);
            t.setId(1L);
            return 1;
        });
        SchedTask result = taskService.create(validCronTask);
        assertNotNull(result);
        assertEquals("test-cron", result.getTaskName());
        assertEquals("DEFAULT", result.getTaskGroup());
        assertNotNull(result.getNextTriggerTime());
        verify(taskMapper).insert(any(SchedTask.class));
    }

    @Test
    void testCreateWithEmptyName() {
        validCronTask.setTaskName("");
        assertThrows(BizException.class, () -> taskService.create(validCronTask));
    }

    @Test
    void testCreateWithNullHandler() {
        validCronTask.setJobHandler(null);
        assertThrows(BizException.class, () -> taskService.create(validCronTask));
    }

    @Test
    void testCreateWithInvalidTriggerType() {
        validCronTask.setTriggerType("INVALID");
        assertThrows(BizException.class, () -> taskService.create(validCronTask));
    }

    @Test
    void testCreateWithInvalidCronExpr() {
        validCronTask.setCronExpr("invalid");
        assertThrows(BizException.class, () -> taskService.create(validCronTask));
    }

    @Test
    void testCreateDuplicateName() {
        when(taskMapper.selectCount(any())).thenReturn(1L);
        assertThrows(BizException.class, () -> taskService.create(validCronTask));
    }

    @Test
    void testCreateFixedRateWithInvalidInterval() {
        SchedTask task = new SchedTask();
        task.setTaskName("test-fixed");
        task.setJobHandler("helloJob");
        task.setTriggerType("FIXED_RATE");
        task.setFixedInterval(0);
        assertThrows(BizException.class, () -> taskService.create(task));
    }

    @Test
    void testCreateFixedRateSuccess() {
        SchedTask task = new SchedTask();
        task.setTaskName("test-fixed");
        task.setJobHandler("helloJob");
        task.setTriggerType("FIXED_RATE");
        task.setFixedInterval(10);
        when(taskMapper.selectCount(any())).thenReturn(0L);
        when(taskMapper.insert(any(SchedTask.class))).thenAnswer(invocation -> {
            SchedTask t = invocation.getArgument(0);
            t.setId(2L);
            return 1;
        });
        SchedTask result = taskService.create(task);
        assertNotNull(result.getNextTriggerTime());
    }

    @Test
    void testGetByIdNotFound() {
        when(taskMapper.selectById(999L)).thenReturn(null);
        assertThrows(BizException.class, () -> taskService.getById(999L));
    }

    @Test
    void testUpdateTaskNameChange() {
        SchedTask existing = new SchedTask();
        existing.setId(1L);
        existing.setTaskName("original");
        when(taskMapper.selectById(1L)).thenReturn(existing);
        SchedTask update = new SchedTask();
        update.setTaskName("changed");
        assertThrows(BizException.class, () -> taskService.update(1L, update));
    }

    @Test
    void testUpdateSuccess() {
        SchedTask existing = new SchedTask();
        existing.setId(1L);
        existing.setTaskName("test");
        existing.setTriggerType("CRON");
        existing.setCronExpr("*/5 * * * * ?");
        existing.setStatus(1);
        when(taskMapper.selectById(1L)).thenReturn(existing);
        when(taskMapper.updateById(any(SchedTask.class))).thenReturn(1);
        SchedTask update = new SchedTask();
        update.setCronExpr("*/10 * * * * ?");
        taskService.update(1L, update);
        verify(taskMapper).updateById(any(SchedTask.class));
    }

    @Test
    void testDeleteNotFound() {
        when(taskMapper.selectById(999L)).thenReturn(null);
        assertThrows(BizException.class, () -> taskService.delete(999L));
    }

    @Test
    void testDeleteSuccess() {
        SchedTask existing = new SchedTask();
        existing.setId(1L);
        when(taskMapper.selectById(1L)).thenReturn(existing);
        when(taskMapper.deleteById(1L)).thenReturn(1);
        taskService.delete(1L);
        verify(taskMapper).deleteById(1L);
    }
}
