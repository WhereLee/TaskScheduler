package com.scheduler.common.model;

import lombok.Getter;

/**
 * 业务错误码枚举
 */
@Getter
public enum ErrorCode {
    PARAM_ERROR(400, "参数错误"),
    TASK_NOT_FOUND(404, "任务不存在"),
    TASK_DUPLICATE(409, "任务名称重复"),
    HANDLER_NOT_FOUND(500, "处理器未注册"),
    INTERNAL_ERROR(500, "系统内部错误");

    private final int code;
    private final String msg;

    ErrorCode(int code, String msg) {
        this.code = code;
        this.msg = msg;
    }
}
