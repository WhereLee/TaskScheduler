package com.scheduler.common.model;

import java.time.LocalDateTime;

/**
 * 任务执行上下文
 * 透传任务参数与分片信息给 JobHandler
 * Phase 2 从 scheduler-core 迁移到 scheduler-common（Worker SDK 也需要用）
 *
 * @param taskId      任务 ID
 * @param execLogId   执行日志 ID
 * @param taskParams  任务参数（JSON 字符串）
 * @param shardIndex  当前分片索引（单机模式为 0）
 * @param shardTotal  总分片数（单机模式为 1）
 * @param triggerTime 触发时间
 */
public record JobContext(
        long taskId,
        long execLogId,
        String taskParams,
        int shardIndex,
        int shardTotal,
        LocalDateTime triggerTime
) {
}
