package com.scheduler.core.timewheel;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 三层时间轮级联精度测试
 * 使用小尺寸参数化构造（秒轮 tick=10ms / 8 slots，覆盖 80ms；分轮 320ms；时轮 1280ms）
 *
 * 历史 bug 回归：级联降级时对剩余时间取模，导致超过秒轮一圈的任务被提前触发
 * （例：200ms 任务在 120ms 就执行）。本测试断言实际触发时间不得早于理论时间 - 容差。
 */
class HierarchicalWheelTimerTest {

    /** 秒轮覆盖 = 10ms * 8 = 80ms */
    private static final long SECOND_DURATION = 80;
    /** 分轮覆盖 = 80ms * 4 = 320ms */
    private static final long MINUTE_DURATION = 320;
    /** 计时容差（CI 抖动） */
    private static final long TOLERANCE_MS = 100;

    private HierarchicalWheelTimer newTimer() {
        HierarchicalWheelTimer timer = new HierarchicalWheelTimer(10, 8, 4);
        timer.start();
        return timer;
    }

    private long runAndMeasure(HierarchicalWheelTimer timer, long delayMs) throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicLong firedAt = new AtomicLong(-1);
        long start = System.currentTimeMillis();
        timer.schedule(() -> {
            firedAt.set(System.currentTimeMillis());
            latch.countDown();
        }, delayMs);
        assertTrue(latch.await(delayMs + 2000, TimeUnit.MILLISECONDS), "任务超时未触发: delay=" + delayMs + "ms");
        return firedAt.get() - start;
    }

    @Test
    void testSecondWheelDirect() throws InterruptedException {
        HierarchicalWheelTimer timer = newTimer();
        try {
            // 40ms 落在秒轮覆盖内，直接调度
            long actual = runAndMeasure(timer, 40);
            assertTrue(actual >= 40 - 10, "秒轮任务不应早于理论时间: actual=" + actual);
            assertTrue(actual <= 40 + TOLERANCE_MS, "秒轮任务延迟过大: actual=" + actual);
        } finally {
            timer.stop();
        }
    }

    @Test
    void testMinuteWheelCascadeNoTruncation() throws InterruptedException {
        HierarchicalWheelTimer timer = newTimer();
        try {
            // 200ms：分轮级联，remaining=120ms > 秒轮一圈(80ms)
            // 历史 bug：120 % 80 = 40 → 实际 80+40=120ms 触发；修复后应 ≈200ms
            long actual = runAndMeasure(timer, 200);
            assertTrue(actual >= 200 - 20, "分轮级联任务被提前触发（mod 截断回归）: actual=" + actual);
            assertTrue(actual <= 200 + TOLERANCE_MS, "分轮级联任务延迟过大: actual=" + actual);
        } finally {
            timer.stop();
        }
    }

    @Test
    void testMinuteWheelBoundary() throws InterruptedException {
        HierarchicalWheelTimer timer = newTimer();
        try {
            // 320ms：分轮覆盖边界，remaining=240ms
            // 历史 bug：240 % 80 = 0 → 实际 80ms 触发；修复后应 ≈320ms
            long actual = runAndMeasure(timer, MINUTE_DURATION);
            assertTrue(actual >= MINUTE_DURATION - 30, "分轮边界任务被提前触发: actual=" + actual);
            assertTrue(actual <= MINUTE_DURATION + TOLERANCE_MS, "分轮边界任务延迟过大: actual=" + actual);
        } finally {
            timer.stop();
        }
    }

    @Test
    void testHourWheelCascadeNoTruncation() throws InterruptedException {
        HierarchicalWheelTimer timer = newTimer();
        try {
            // 500ms：时轮级联，remainingAfterMinute=180ms > 80ms → r2=100ms
            // 历史 bug：100 % 80 = 20 → 实际 320+80+20=420ms 触发；修复后应 ≈500ms
            long actual = runAndMeasure(timer, 500);
            assertTrue(actual >= 500 - 40, "时轮级联任务被提前触发（mod 截断回归）: actual=" + actual);
            assertTrue(actual <= 500 + TOLERANCE_MS, "时轮级联任务延迟过大: actual=" + actual);
        } finally {
            timer.stop();
        }
    }
}
