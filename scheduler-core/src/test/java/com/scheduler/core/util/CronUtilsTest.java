package com.scheduler.core.util;

import com.scheduler.common.util.CronUtils;
import org.junit.jupiter.api.Test;
import org.springframework.scheduling.support.CronExpression;

import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.*;

/**
 * CronUtils 单元测试
 * 验证合法/非法表达式校验、next() 计算正确性
 */
class CronUtilsTest {

    @Test
    void testValidExpressions() {
        assertTrue(CronUtils.isValid("*/5 * * * * ?"));
        assertTrue(CronUtils.isValid("0 0 12 * * ?"));
        assertTrue(CronUtils.isValid("0 */2 * * * ?"));
        assertTrue(CronUtils.isValid("0 0 0 1 1 ?"));
    }

    @Test
    void testInvalidExpressions() {
        assertFalse(CronUtils.isValid(null));
        assertFalse(CronUtils.isValid(""));
        assertFalse(CronUtils.isValid("   "));
        assertFalse(CronUtils.isValid("invalid"));
        assertFalse(CronUtils.isValid("* * * *"));       // 只有 5 位
        assertFalse(CronUtils.isValid("60 * * * * ?"));   // 秒超出
    }

    @Test
    void testNextCalculation() {
        // 从 10:00:00 起，*/5 的下一个是 10:00:05
        LocalDateTime base = LocalDateTime.of(2026, 1, 1, 10, 0, 0);
        CronExpression cron = CronExpression.parse("*/5 * * * * ?");
        LocalDateTime next = cron.next(base);
        assertNotNull(next);
        assertEquals(LocalDateTime.of(2026, 1, 1, 10, 0, 5), next);
    }

    @Test
    void testNextChain() {
        // 验证连续调用 next 链的正确性
        LocalDateTime base = LocalDateTime.of(2026, 1, 1, 10, 0, 0);
        CronExpression cron = CronExpression.parse("*/5 * * * * ?");
        LocalDateTime n1 = cron.next(base);
        LocalDateTime n2 = cron.next(n1);
        LocalDateTime n3 = cron.next(n2);
        assertEquals(LocalDateTime.of(2026, 1, 1, 10, 0, 5), n1);
        assertEquals(LocalDateTime.of(2026, 1, 1, 10, 0, 10), n2);
        assertEquals(LocalDateTime.of(2026, 1, 1, 10, 0, 15), n3);
    }

    @Test
    void testCronWithSpecificTime() {
        // 每天 12:00:00
        LocalDateTime base = LocalDateTime.of(2026, 1, 1, 11, 0, 0);
        CronExpression cron = CronExpression.parse("0 0 12 * * ?");
        LocalDateTime next = cron.next(base);
        assertEquals(LocalDateTime.of(2026, 1, 1, 12, 0, 0), next);

        // 从 12:00:00 本身，下一个应该是明天 12:00:00
        LocalDateTime next2 = cron.next(next);
        assertEquals(LocalDateTime.of(2026, 1, 2, 12, 0, 0), next2);
    }
}
