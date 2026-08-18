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
    UNIQUE KEY uk_name_group (task_name, task_group)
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
    status          VARCHAR(16) NOT NULL COMMENT 'WAITING/RUNNING/SUCCESS/FAILED/TIMEOUT',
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
    KEY idx_handled (handled)
) COMMENT='死信任务表';
