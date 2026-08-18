package com.scheduler.core.timewheel;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 时间轮超时句柄，用于取消任务
 */
public interface Timeout {
    /** 是否已过期或已执行 */
    boolean isExpired();
    /** 是否已取消 */
    boolean isCancelled();
    /** 取消任务，O(1) */
    boolean cancel();
}
