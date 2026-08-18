package com.scheduler.core.timewheel;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 单层哈希时间轮
 * 参考 Netty HashedWheelTimer 的 bucket 链表结构
 * 每个 slot 一个双向链表，插入/取消 O(1)
 */
@Slf4j
public class HashedWheelTimer {

    /** 每个 tick 的时间间隔（毫秒） */
    private final long tickDuration;
    /** slot 数量 */
    private final int wheelSize;
    /** 一圈的总时长（毫秒） */
    private final long totalDuration;
    /** 时间轮：每个 slot 是一个双向链表头 */
    private final HashedWheelBucket[] wheel;
    /** 当前指针位置 */
    private int cursor = 0;
    /** 当前 tick 序号（用于计算任务剩余圈数） */
    private final AtomicLong tickCount = new AtomicLong(0);

    private final ScheduledExecutorService scheduler;
    private final ExecutorService taskExecutor;
    private final AtomicBoolean started = new AtomicBoolean(false);
    private final AtomicBoolean stopped = new AtomicBoolean(false);

    public HashedWheelTimer(long tickDurationMs, int wheelSize, ExecutorService taskExecutor) {
        this.tickDuration = tickDurationMs;
        this.wheelSize = wheelSize;
        this.totalDuration = tickDurationMs * wheelSize;
        this.wheel = new HashedWheelBucket[wheelSize];
        for (int i = 0; i < wheelSize; i++) {
            wheel[i] = new HashedWheelBucket();
        }
        this.taskExecutor = taskExecutor;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "time-wheel-tick");
            t.setDaemon(true);
            return t;
        });
    }

    public void start() {
        if (started.compareAndSet(false, true)) {
            scheduler.scheduleAtFixedRate(this::tick, tickDuration, tickDuration, TimeUnit.MILLISECONDS);
            log.info("时间轮启动: tick={}ms, slots={}, 总覆盖={}ms", tickDuration, wheelSize, totalDuration);
        }
    }

    public void stop() {
        if (stopped.compareAndSet(false, true)) {
            scheduler.shutdown();
            taskExecutor.shutdown();
            log.info("时间轮停止");
        }
    }

    /**
     * 提交延时任务，O(1)
     *
     * @param task     任务
     * @param delayMs  延时（毫秒）
     * @return Timeout 句柄（可用于取消）
     */
    public Timeout schedule(TimerTask task, long delayMs) {
        if (delayMs < 0) delayMs = 0;
        long currentTick = tickCount.get();
        // 计算需要经历多少个 tick
        long totalTicks = Math.max(1, (long) Math.ceil((double) delayMs / tickDuration));
        // 计算剩余圈数
        long rounds = Math.max(0, (totalTicks - 1) / wheelSize);
        // 计算目标 slot：tick 第 m 次处理 bucket (m-1)%wheelSize；
        // 任务应于第 (currentTick + totalTicks) 次 tick 执行 → bucket (currentTick + totalTicks - 1) % wheelSize
        int slotIndex = (int) ((currentTick + totalTicks - 1) % wheelSize);

        HashedWheelTimeout timeout = new HashedWheelTimeout(task, rounds, slotIndex);
        wheel[slotIndex].add(timeout);
        return timeout;
    }

    private void tick() {
        try {
            long currentTick = tickCount.incrementAndGet();
            int idx = (int) ((currentTick - 1) % wheelSize);
            HashedWheelBucket bucket = wheel[idx];

            // 处理当前 slot：圈数为 0 的任务到期执行
            bucket.expireTimeouts(taskExecutor);

            // 级联：如果当前 tick 恰好推进一圈，检查上层是否有任务降级
            // （在 HierarchicalWheelTimer 中处理）
        } catch (Exception e) {
            log.error("时间轮 tick 异常: {}", e.getMessage(), e);
        }
    }

    public long getTotalDuration() {
        return totalDuration;
    }

    public int getWheelSize() {
        return wheelSize;
    }

    public long getTickDuration() {
        return tickDuration;
    }

    /**
     * 时间轮 bucket：双向链表
     */
    static class HashedWheelBucket {
        private HashedWheelTimeout head;
        private HashedWheelTimeout tail;

        synchronized void add(HashedWheelTimeout timeout) {
            if (head == null) {
                head = tail = timeout;
            } else {
                tail.next = timeout;
                timeout.prev = tail;
                tail = timeout;
            }
        }

        synchronized void remove(HashedWheelTimeout timeout) {
            if (timeout.prev != null) timeout.prev.next = timeout.next;
            if (timeout.next != null) timeout.next.prev = timeout.prev;
            if (head == timeout) head = timeout.next;
            if (tail == timeout) tail = timeout.prev;
            timeout.prev = timeout.next = null;
        }

        /**
         * 遍历链表，圈数为 0 的任务提交执行
         */
        synchronized void expireTimeouts(ExecutorService executor) {
            HashedWheelTimeout current = head;
            while (current != null) {
                HashedWheelTimeout next = current.next;
                if (current.cancelled.get()) {
                    remove(current);
                } else if (current.remainingRounds <= 0) {
                    remove(current);
                    final HashedWheelTimeout expiredTimeout = current;
                    executor.execute(() -> {
                        try {
                            expiredTimeout.task.run();
                        } catch (Exception e) {
                            log.error("时间轮任务执行异常: {}", e.getMessage(), e);
                        }
                    });
                    expiredTimeout.expired.set(true);
                } else {
                    current.remainingRounds--;
                }
                current = next;
            }
        }
    }

    /**
     * 时间轮超时节点
     */
    static class HashedWheelTimeout implements Timeout {
        final TimerTask task;
        long remainingRounds;
        final int slotIndex;
        final AtomicBoolean cancelled = new AtomicBoolean(false);
        final AtomicBoolean expired = new AtomicBoolean(false);
        HashedWheelTimeout next;
        HashedWheelTimeout prev;

        HashedWheelTimeout(TimerTask task, long remainingRounds, int slotIndex) {
            this.task = task;
            this.remainingRounds = remainingRounds;
            this.slotIndex = slotIndex;
        }

        @Override
        public boolean isExpired() {
            return expired.get();
        }

        @Override
        public boolean isCancelled() {
            return cancelled.get();
        }

        @Override
        public boolean cancel() {
            return cancelled.compareAndSet(false, true);
        }
    }
}
