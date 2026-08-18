package com.scheduler.server.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 死信任务实体
 */
@Data
@TableName("sched_dead_task")
public class SchedDeadTask {

    @TableId(type = IdType.AUTO)
    private Long id;

    private Long taskId;
    private Long execLogId;
    private String errorMsg;
    /** 0=待处理 1=已人工处理 */
    private Integer handled;
    private LocalDateTime createTime;
    private LocalDateTime handleTime;
}
