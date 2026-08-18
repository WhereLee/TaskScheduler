package com.scheduler.server.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 告警记录实体
 */
@Data
@TableName("sched_alert_log")
public class SchedAlertLog {
    @TableId(type = IdType.AUTO)
    private Long id;
    private String alertType;
    private String content;
    private LocalDateTime createTime;
}
