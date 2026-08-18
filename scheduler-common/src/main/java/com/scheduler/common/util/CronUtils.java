package com.scheduler.common.util;

import org.springframework.scheduling.support.CronExpression;

/**
 * Cron 表达式工具类
 */
public class CronUtils {

    private CronUtils() {
    }

    /**
     * 校验 Cron 表达式是否合法（Spring 6 位格式，秒级）
     */
    public static boolean isValid(String expr) {
        if (expr == null || expr.isBlank()) {
            return false;
        }
        try {
            CronExpression.parse(expr);
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }
}
