package com.scheduler.common.enums;

/**
 * 执行状态枚举
 * Phase 1：WAITING/RUNNING/SUCCESS/FAILED/TIMEOUT
 * Phase 3 扩充：DEAD/RETRY_WAITING
 */
public enum ExecStatus {
    WAITING,
    RUNNING,
    SUCCESS,
    FAILED,
    TIMEOUT
}
