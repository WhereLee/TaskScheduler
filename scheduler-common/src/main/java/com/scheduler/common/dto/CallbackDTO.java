package com.scheduler.common.dto;

import lombok.Data;

import java.time.LocalDateTime;

/**
 * 回调上报体（Worker SDK 和 Server 共用）
 */
@Data
public class CallbackDTO {
    private long execLogId;
    private boolean success;
    private LocalDateTime startTime;
    private LocalDateTime endTime;
    private String errorMsg;
    private String execLog;
}
