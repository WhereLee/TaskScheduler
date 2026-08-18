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
    /** Fencing Token：触发请求中携带，回调时原样回传，用于服务端防脑裂校验 */
    private long fencingToken;
}
