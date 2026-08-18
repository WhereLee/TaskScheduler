package com.scheduler.core.timewheel;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * 三层时间轮
 * 第 1 层（秒轮）：tick=100ms，256 slots → 覆盖 25.6 秒
 * 第 2 层（分轮）：tick=25.6s，64 slots → 覆盖约 27 分钟
 * 第 3 层（时轮）：tick=27.3min，64 slots → 覆盖约 29 小时
 *
 * 级联规则：上层轮触发时把任务降级到下层轮继续等待剩余时间。
 * 下层 HashedWheelTimer 本身支持 rounds 转圈（延迟超过一圈也能精确调度），
 * 因此降级时直接传剩余毫秒数即可，禁止再取模 —— 取模会把超过一圈的延迟截断，
 * 导致任务提前执行（历史 bug：60s 任务在 34.4s 就被触发）。
 */
@Slf4j
public class HierarchicalWheelTimer {

    private final HashedWheelTimer secondWheel;
    private final HashedWheelTimer minuteWheel;
    private final HashedWheelTimer hourWheel;
    private final ExecutorService taskExecutor;
    private final ExecutorService cascadeMinuteExecutor;
    private final ExecutorService cascadeHourExecutor;
    private final long secondWheelDuration;
    private final long minuteWheelDuration;

    public HierarchicalWheelTimer() {
        this(100, 256, 64);
    }

    /**
     * 参数化构造（供测试与自定义覆盖范围）
     *
     * @param tickMs      秒轮 tick 间隔（毫秒）
     * @param wheelSize   秒轮 slot 数（覆盖 tickMs * wheelSize）
     * @param upperSlots  分轮/时轮的 slot 数
     */
    public HierarchicalWheelTimer(long tickMs, int wheelSize, int upperSlots) {
        this.taskExecutor = Executors.newFixedThreadPool(4, r -> {
            Thread t = new Thread(r, "sched-wheel-exec");
            t.setDaemon(true);
            return t;
        });
        this.secondWheel = new HashedWheelTimer(tickMs, wheelSize, taskExecutor);
        this.secondWheelDuration = tickMs * wheelSize;
        this.minuteWheelDuration = secondWheelDuration * upperSlots;
        this.cascadeMinuteExecutor = Executors.newSingleThreadExecutor(r -> { Thread t = new Thread(r, "cascade-min"); t.setDaemon(true); return t; });
        this.minuteWheel = new HashedWheelTimer(secondWheelDuration, upperSlots, cascadeMinuteExecutor);
        this.cascadeHourExecutor = Executors.newSingleThreadExecutor(r -> { Thread t = new Thread(r, "cascade-hour"); t.setDaemon(true); return t; });
        this.hourWheel = new HashedWheelTimer(minuteWheelDuration, upperSlots, cascadeHourExecutor);
    }

    public Timeout schedule(TimerTask task, long delayMs) {
        final long safeDelay = Math.max(0, delayMs);
        if (safeDelay <= secondWheelDuration) {
            // 秒轮直接覆盖
            return secondWheel.schedule(task, safeDelay);
        } else if (safeDelay <= minuteWheelDuration) {
            // 分轮级联：25.6s 后降级到秒轮等待剩余时间
            // 注意：remaining 可能超过秒轮一圈，由秒轮的 rounds 机制精确转圈，不得取模
            final long remaining = safeDelay - secondWheelDuration;
            return minuteWheel.schedule(() -> secondWheel.schedule(task, remaining), secondWheelDuration);
        } else {
            // 时轮级联：分轮覆盖一圈后降级到分轮，再降级到秒轮
            final long remainingAfterMinute = safeDelay - minuteWheelDuration;
            return hourWheel.schedule(() -> {
                if (remainingAfterMinute <= secondWheelDuration) {
                    secondWheel.schedule(task, remainingAfterMinute);
                } else {
                    final long r2 = remainingAfterMinute - secondWheelDuration;
                    minuteWheel.schedule(() -> secondWheel.schedule(task, r2), secondWheelDuration);
                }
            }, minuteWheelDuration);
        }
    }

    public void start() {
        secondWheel.start();
        minuteWheel.start();
        hourWheel.start();
        log.info("三层时间轮已启动: 秒轮覆盖 {}ms, 分轮覆盖 {}ms", secondWheelDuration, minuteWheelDuration);
    }

    public void stop() {
        secondWheel.stop();
        minuteWheel.stop();
        hourWheel.stop();
        cascadeMinuteExecutor.shutdown();
        cascadeHourExecutor.shutdown();
        taskExecutor.shutdown();
        log.info("三层时间轮已停止");
    }
}
