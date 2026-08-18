package com.scheduler.common.dto;

import lombok.Data;

/**
 * 调度中心触发请求体（Worker SDK 和 Server 共用）
 */
@Data
public class TriggerRequest {
    private long taskId;
    private long execLogId;
    private String jobHandler;
    private String taskParams;
    private int shardIndex;
    private int shardTotal;
    private int timeoutSeconds;
    private long fencingToken;
}
