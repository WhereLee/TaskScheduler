-- 任务调度平台数据库 schema
-- Phase 1 创建

CREATE DATABASE IF NOT EXISTS task_scheduler DEFAULT CHARACTER SET utf8mb4;
USE task_scheduler;

CREATE TABLE sched_task (
    id              BIGINT PRIMARY KEY AUTO_INCREMENT,
    task_name       VARCHAR(128) NOT NULL COMMENT '任务名称',
    task_group      VARCHAR(64)  NOT NULL DEFAULT 'DEFAULT' COMMENT '任务分组',
    job_handler     VARCHAR(128) NOT NULL COMMENT '处理器名',
    trigger_type    VARCHAR(16)  NOT NULL COMMENT 'CRON/FIXED_RATE/DELAYED/MANUAL/API',
    cron_expr       VARCHAR(64)  NULL,
    fixed_interval  INT          NULL COMMENT 'FIXED_RATE 间隔秒数',
    task_params     VARCHAR(1024) NULL COMMENT '任务参数 JSON',
    route_strategy  VARCHAR(32)  NOT NULL DEFAULT 'ROUND_ROBIN',
    shard_count     INT          NOT NULL DEFAULT 1,
    retry_count     INT          NOT NULL DEFAULT 0,
    retry_interval  INT          NOT NULL DEFAULT 5,
    timeout_seconds INT          NOT NULL DEFAULT 300,
    block_strategy  VARCHAR(16)  NOT NULL DEFAULT 'SERIAL',
    status          TINYINT      NOT NULL DEFAULT 1 COMMENT '1=启用 0=禁用',
    next_trigger_time DATETIME   NULL,
    remark          VARCHAR(256) NULL,
    create_time     DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    update_time     DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    UNIQUE KEY uk_name_group (task_name, task_group),
    KEY idx_status_next_trigger (status, next_trigger_time)
) COMMENT='任务定义表';

CREATE TABLE sched_exec_log (
    id              BIGINT PRIMARY KEY AUTO_INCREMENT,
    task_id         BIGINT      NOT NULL,
    trigger_time    DATETIME    NOT NULL,
    dispatch_time   DATETIME    NULL,
    start_time      DATETIME    NULL,
    end_time        DATETIME    NULL,
    worker_id       VARCHAR(64) NULL,
    shard_index     INT         NOT NULL DEFAULT 0,
    shard_total     INT         NOT NULL DEFAULT 1,
    status          VARCHAR(16) NOT NULL COMMENT 'WAITING/DISPATCHED/RUNNING/SUCCESS/FAILED/RETRY_WAITING/DEAD',
    retry_round     INT         NOT NULL DEFAULT 0,
    fencing_token   BIGINT      NULL COMMENT 'Fencing Token 防脑裂（Phase 4）',
    error_msg       VARCHAR(2048) NULL,
    exec_log        TEXT        NULL,
    KEY idx_task_time (task_id, trigger_time),
    KEY idx_status (status)
) COMMENT='执行日志表';

-- Phase 3 新增：死信任务表
CREATE TABLE sched_dead_task (
    id              BIGINT PRIMARY KEY AUTO_INCREMENT,
    task_id         BIGINT      NOT NULL,
    exec_log_id     BIGINT      NOT NULL,
    error_msg       VARCHAR(2048) NULL,
    handled         TINYINT     NOT NULL DEFAULT 0 COMMENT '0=待处理 1=已人工处理',
    create_time     DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    handle_time     DATETIME    NULL,
    UNIQUE KEY uk_exec_log (exec_log_id),
    KEY idx_handled (handled)
) COMMENT='死信任务表';

-- Phase 6 新增：告警记录表
CREATE TABLE sched_alert_log (
    id              BIGINT PRIMARY KEY AUTO_INCREMENT,
    alert_type      VARCHAR(32)  NOT NULL COMMENT 'TASK_FAIL/WORKER_OFFLINE/LEADER_SWITCH/DEAD_LETTER/QUEUE_BACKLOG',
    content         VARCHAR(2048) NOT NULL,
    create_time     DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    KEY idx_type_time (alert_type, create_time)
) COMMENT='告警记录表';

-- 存量库升级（已建库的环境执行）：
--   ALTER TABLE sched_exec_log ADD COLUMN fencing_token BIGINT NULL COMMENT 'Fencing Token 防脑裂（Phase 4）' AFTER retry_round;
--   CREATE TABLE sched_dead_task ...（同上）
--   CREATE TABLE sched_alert_log ...（同上）
