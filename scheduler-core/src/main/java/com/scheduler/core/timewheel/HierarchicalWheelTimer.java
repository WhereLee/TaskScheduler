package com.scheduler.core.timewheel;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * 三层时间轮
 * 第 1 层（秒轮）：tick=100ms，256 slots → 覆盖 25.6 秒
 * 第 2 层（分轮）：tick=25.6s，64 slots → 覆盖约 27 分钟
 * 第 3 层（时轮）：tick=27.3min，64 slots → 覆盖约 29 小时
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

    public HierarchicalWheelTimer() {
        this.taskExecutor = Executors.newFixedThreadPool(4, r -> {
            Thread t = new Thread(r, "sched-wheel-exec");
            t.setDaemon(true);
            return t;
        });
        this.secondWheel = new HashedWheelTimer(100, 256, taskExecutor);
        this.secondWheelDuration = 100 * 256;
        this.cascadeMinuteExecutor = Executors.newSingleThreadExecutor(r -> { Thread t = new Thread(r, "cascade-min"); t.setDaemon(true); return t; });
        this.minuteWheel = new HashedWheelTimer(secondWheelDuration, 64, cascadeMinuteExecutor);
        this.cascadeHourExecutor = Executors.newSingleThreadExecutor(r -> { Thread t = new Thread(r, "cascade-hour"); t.setDaemon(true); return t; });
        this.hourWheel = new HashedWheelTimer(secondWheelDuration * 64, 64, cascadeHourExecutor);
    }

    public Timeout schedule(TimerTask task, long delayMs) {
        final long safeDelay = Math.max(0, delayMs);
        if (safeDelay <= secondWheelDuration) {
            return secondWheel.schedule(task, safeDelay);
        } else if (safeDelay <= secondWheelDuration * 64L) {
            final long remaining = safeDelay - secondWheelDuration;
            return minuteWheel.schedule(() -> {
                secondWheel.schedule(task, remaining % secondWheelDuration);
            }, secondWheelDuration);
        } else {
            final long minuteWheelDuration = secondWheelDuration * 64L;
            final long remainingAfterMinute = safeDelay - minuteWheelDuration;
            return hourWheel.schedule(() -> {
                if (remainingAfterMinute <= secondWheelDuration) {
                    secondWheel.schedule(task, remainingAfterMinute);
                } else {
                    final long r2 = remainingAfterMinute - secondWheelDuration;
                    minuteWheel.schedule(() -> {
                        secondWheel.schedule(task, Math.max(0, r2 % secondWheelDuration));
                    }, secondWheelDuration);
                }
            }, minuteWheelDuration);
        }
    }

    public void start() {
        secondWheel.start();
        minuteWheel.start();
        hourWheel.start();
        log.info("三层时间轮已启动");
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
