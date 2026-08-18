package com.scheduler.core.timewheel;

/**
 * 时间轮任务接口
 */
public interface TimerTask {
    void run();

    /** 附带的任务元数据 */
    default long taskId() { return -1; }
    default long execLogId() { return -1; }
}
