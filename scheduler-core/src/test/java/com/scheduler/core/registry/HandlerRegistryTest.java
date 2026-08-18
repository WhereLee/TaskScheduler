package com.scheduler.core.registry;

import com.scheduler.common.model.JobContext;
import com.scheduler.core.spi.JobHandler;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * HandlerRegistry 单元测试
 * 验证注册/查找/重复注册
 */
class HandlerRegistryTest {

    private HandlerRegistry registry;

    @BeforeEach
    void setUp() {
        registry = new HandlerRegistry();
    }

    @Test
    void testRegisterAndGet() throws Exception {
        JobHandler handler = ctx -> "ok";
        registry.register("testJob", handler);
        JobHandler found = registry.get("testJob");
        assertNotNull(found);
        assertEquals("ok", found.execute(null));
    }

    @Test
    void testGetNotFound() {
        assertNull(registry.get("nonExistent"));
    }

    @Test
    void testDuplicateRegister() throws Exception {
        // 重复注册不应抛异常，后注册的覆盖前一个
        registry.register("dupJob", ctx -> "first");
        registry.register("dupJob", ctx -> "second");
        JobHandler found = registry.get("dupJob");
        assertNotNull(found);
        assertEquals("second", found.execute(null));
    }

    @Test
    void testRegisterMultiple() {
        registry.register("job1", ctx -> "a");
        registry.register("job2", ctx -> "b");
        registry.register("job3", ctx -> "c");
        assertNotNull(registry.get("job1"));
        assertNotNull(registry.get("job2"));
        assertNotNull(registry.get("job3"));
        assertNull(registry.get("job4"));
    }
}
