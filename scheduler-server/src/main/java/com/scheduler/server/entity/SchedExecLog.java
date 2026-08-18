package com.scheduler.server.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 执行日志实体
 */
@Data
@TableName("sched_exec_log")
public class SchedExecLog {

    @TableId(type = IdType.AUTO)
    private Long id;

    private Long taskId;

    /** 触发时间 */
    private LocalDateTime triggerTime;

    /** 分发时间 */
    private LocalDateTime dispatchTime;

    /** 开始执行时间 */
    private LocalDateTime startTime;

    /** 结束时间 */
    private LocalDateTime endTime;

    /** 执行的 Worker 节点 ID */
    private String workerId;

    /** 分片索引 */
    private Integer shardIndex;

    /** 总分片数 */
    private Integer shardTotal;

    /** 状态：WAITING/RUNNING/SUCCESS/FAILED/TIMEOUT */
    private String status;

    /** 第几轮重试 */
    private Integer retryRound;

    /** Fencing Token 防脑裂（Phase 4） */
    private Long fencingToken;

    /** 错误信息 */
    private String errorMsg;

    /** 执行日志（worker 上报） */
    private String execLog;
}
