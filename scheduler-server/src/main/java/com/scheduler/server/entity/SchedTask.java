package com.scheduler.server.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 任务定义实体
 */
@Data
@TableName("sched_task")
public class SchedTask {

    @TableId(type = IdType.AUTO)
    private Long id;

    /** 任务名称 */
    private String taskName;

    /** 任务分组 */
    private String taskGroup;

    /** Worker 端处理器名（@SchedulerTask 值） */
    private String jobHandler;

    /** 触发类型：CRON/FIXED_RATE/DELAYED/MANUAL/API */
    private String triggerType;

    /** CRON 表达式 */
    private String cronExpr;

    /** FIXED_RATE 间隔秒数 */
    private Integer fixedInterval;

    /** 任务参数（JSON，透传给 handler） */
    private String taskParams;

    /** 路由策略 */
    private String routeStrategy;

    /** 分片数 */
    private Integer shardCount;

    /** 失败重试次数 */
    private Integer retryCount;

    /** 首次重试间隔秒数 */
    private Integer retryInterval;

    /** 执行超时（秒） */
    private Integer timeoutSeconds;

    /** 阻塞策略 */
    private String blockStrategy;

    /** 状态：1=启用 0=禁用 */
    private Integer status;

    /** 下次触发时间（预计算） */
    private LocalDateTime nextTriggerTime;

    /** 备注 */
    private String remark;

    private LocalDateTime createTime;
    private LocalDateTime updateTime;
}
