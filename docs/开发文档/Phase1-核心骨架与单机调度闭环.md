# Phase 1：核心骨架与单机调度闭环

> 本文档为编码指令文档，供开发 Agent 独立执行。请严格按照本文档实施，遇到歧义时以最保守、最可测试的方式实现。
> 本阶段目标：搭建 Maven 多模块骨架，实现任务 CRUD + Cron 调度 + **进程内执行** + 执行日志，形成单机最小闭环。
> ⚠️ 本阶段不引入 Redis，不引入 Worker 独立进程，任务在调度中心进程内直接执行（Phase 2 才改造为 HTTP 分发）。

---

## 1. 前置环境

- JDK 17、Maven 3.9+
- MySQL 8.0 本机运行，root/root（可通过环境变量覆盖）
- 项目根目录：`task-scheduler/`（与本文档同级目录的上一级）

## 2. 初始化数据库

创建数据库 `task_scheduler`，执行以下 schema（同时保存到 `docs/sql/schema.sql`）：

```sql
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
    error_msg       VARCHAR(2048) NULL,
    exec_log        TEXT        NULL,
    KEY idx_task_time (task_id, trigger_time),
    KEY idx_status (status)
) COMMENT='执行日志表';
```

## 3. Maven 多模块骨架

父 POM `task-scheduler/pom.xml`：

- groupId: `com.scheduler`，artifactId: `task-scheduler`，version: `1.0.0-SNAPSHOT`，packaging: pom
- parent: `spring-boot-starter-parent:3.5.x`（取最新 3.5 稳定版）
- Java 17，UTF-8
- dependencyManagement 锁定：mybatis-plus-spring-boot3-starter 3.5.17、内部模块版本
- 全局依赖：lombok（provided）
- modules：`scheduler-common`、`scheduler-core`、`scheduler-server`（Phase 1 只建这三个，worker/demo 在 Phase 2 创建）

### 模块职责与依赖

```
scheduler-common   （无依赖）实体、枚举、常量、Result 响应体
scheduler-core     （依赖 common）调度引擎：Cron 扫描、执行器接口、日志记录
scheduler-server   （依赖 core）Spring Boot 启动类、REST API、配置文件
```

### 各模块关键类清单

**scheduler-common**：

```java
com.scheduler.common.model.Result<T>          // 统一响应 {code, msg, data}，含 ok()/fail() 静态方法
com.scheduler.common.model.ErrorCode          // 枚举：PARAM_ERROR/TASK_NOT_FOUND/TASK_DUPLICATE/HANDLER_NOT_FOUND
com.scheduler.common.exception.BizException   // 业务异常（携带 ErrorCode）
com.scheduler.common.enums.TriggerType        // CRON, FIXED_RATE, DELAYED, MANUAL, API
com.scheduler.common.enums.ExecStatus         // WAITING, RUNNING, SUCCESS, FAILED, TIMEOUT
com.scheduler.common.util.CronUtils           // isValid(expr)：用 Spring CronExpression.parse 校验
```

**scheduler-core**（调度引擎，本阶段核心）：

```java
com.scheduler.core.spi.JobHandler
// 接口：String execute(JobContext ctx) throws Exception;
// 返回执行日志文本（可 null）

com.scheduler.core.spi.JobContext
// record：taskId, execLogId, taskParams, shardIndex, shardTotal, triggerTime

com.scheduler.core.trigger.TriggerScanner
// 调度核心线程，每秒执行一次扫描（详见 §4）

com.scheduler.core.executor.LocalExecutor
// 本阶段执行器：用线程池在本进程内调用 JobHandler（详见 §5）

com.scheduler.core.registry.HandlerRegistry
// Map<String, JobHandler> 注册表（Phase 1 手动注册 demo handler，Phase 2 改注解扫描）
```

**scheduler-server**：

```java
com.scheduler.server.SchedulerApplication     // @SpringBootApplication 启动类
com.scheduler.server.controller.TaskController // 任务 CRUD REST
com.scheduler.server.controller.LogController  // 执行日志查询 REST
com.scheduler.server.mapper.SchedTaskMapper    // extends BaseMapper<SchedTask>
com.scheduler.server.mapper.SchedExecLogMapper
com.scheduler.server.entity.SchedTask / SchedExecLog  // MyBatis-Plus 实体
com.scheduler.server.service.TaskService       // CRUD + 校验逻辑
com.scheduler.server.demo.DemoJobHandlers      // @Configuration：注册 3 个 demo handler（见 §6）
com.scheduler.server.config.SchedulerConfig    // 装配 TriggerScanner/LocalExecutor/HandlerRegistry Bean
```

## 4. TriggerScanner（调度扫描线程）详细设计

**职责**：每秒扫描一次启用状态的任务，触发到期任务。

```java
@Component
public class TriggerScanner {
    // 由 @Scheduled(fixedDelay = 1000) 或 ScheduledExecutorService 驱动
    // 必须单线程执行扫描（避免并发重复触发）

    public void tick() {
        LocalDateTime now = LocalDateTime.now().withNano(0);
        // 1. 查询到期任务：status=1 AND next_trigger_time <= now
        List<SchedTask> dueTasks = taskMapper.selectDueTasks(now);

        for (SchedTask task : dueTasks) {
            // 2. 乐观锁抢占：UPDATE sched_task SET next_trigger_time=<下次>
            //    WHERE id=? AND next_trigger_time=<本次值>
            //    更新失败说明被其他实例抢走（Phase 4 用），本阶段单实例不会失败但必须实现
            boolean won = taskMapper.casUpdateNextTrigger(task.getId(), task.getNextTriggerTime(), calcNext(task));
            if (!won) continue;

            // 3. 写执行日志（WAITING）
            SchedExecLog log = new SchedExecLog(task, now, ExecStatus.WAITING);
            logMapper.insert(log);

            // 4. 提交执行
            localExecutor.submit(task, log);
        }
    }

    private LocalDateTime calcNext(SchedTask task) {
        // CRON：CronExpression.parse(expr).next(now)，null 表示无下次（停用任务）
        // FIXED_RATE：now.plusSeconds(fixedInterval)
        // MANUAL/API/DELAYED：null（一次性，本阶段 DELAYED 暂不调度）
    }
}
```

**新建任务的 next_trigger_time 计算**：TaskService.create() 中按上述规则计算并写入。

**防漏触发**：若服务重启后某任务 `next_trigger_time` 远早于 now，仍应触发一次（到期即触发），触发后更新为正常序列。不做"补偿所有错过的轮次"（防风暴）。

## 5. LocalExecutor（进程内执行器）详细设计

```java
public class LocalExecutor {
    // 线程池：core=4, max=8, queue=100, 命名 sched-exec-
    // 拒绝策略：CallerRunsPolicy（背压到扫描线程，Phase 3 会改造阻塞策略）

    public void submit(SchedTask task, SchedExecLog log) {
        executor.execute(() -> {
            JobHandler handler = handlerRegistry.get(task.getJobHandler());
            if (handler == null) {
                fail(log, "handler 未注册: " + task.getJobHandler());
                return;
            }
            // 状态 → RUNNING
            updateStatus(log.getId(), ExecStatus.RUNNING, LocalDateTime.now(), null);
            try {
                String execLogText = handler.execute(new JobContext(
                    task.getId(), log.getId(), task.getTaskParams(), 0, 1, log.getTriggerTime()));
                // 状态 → SUCCESS
                updateResult(log.getId(), ExecStatus.SUCCESS, execLogText, null);
            } catch (Exception e) {
                // 状态 → FAILED（重试在 Phase 3，本阶段直接终态）
                updateResult(log.getId(), ExecStatus.FAILED, null, truncate(e.getMessage(), 2000));
            }
        });
    }
}
```

**日志截断**：error_msg 截断 2048，exec_log 截断 65536。

## 6. Demo Handlers（用于验收）

`DemoJobHandlers` 配置类中注册 3 个 handler 到 HandlerRegistry：

```java
"helloJob"     → 打印参数，返回 "hello executed at " + now，耗时约 10ms
"slowJob"      → Thread.sleep(参数中的秒数，默认 2)，返回执行耗时
"failJob"      → 直接 throw new RuntimeException("模拟失败")
```

## 7. REST API（Phase 1 范围）

```
POST   /api/tasks              创建任务（body 见下）
GET    /api/tasks              列表（支持 group/status 过滤，分页）
GET    /api/tasks/{id}         详情
PUT    /api/tasks/{id}         更新（禁止修改 task_name，可改 cron/status/params 等）
PUT    /api/tasks/{id}/status  启用/禁用（body: {"status": 1|0}）
DELETE /api/tasks/{id}         删除（物理删除，同时不删日志）
POST   /api/tasks/{id}/trigger 手动触发一次（写日志 + 提交执行）

GET    /api/logs               执行日志分页查询（taskId/status/时间范围过滤）
GET    /api/logs/{id}          日志详情（含 exec_log 全文）
```

**创建任务校验规则**（TaskService）：
1. task_name 非空、1-128 字符
2. job_handler 非空；trigger_type 必须是枚举值
3. CRON 类型：cron_expr 必须通过 CronUtils.isValid，且必须是 6 位（Spring 格式，秒级）
4. FIXED_RATE 类型：fixed_interval ∈ [1, 86400]
5. (task_name, task_group) 唯一，重复抛 TASK_DUPLICATE
6. 创建成功后计算 next_trigger_time 写入

## 8. 配置文件

`scheduler-server/src/main/resources/application.yml`：

```yaml
server:
  port: 9000
spring:
  application:
    name: scheduler-server
  datasource:
    url: jdbc:mysql://localhost:3306/task_scheduler?useUnicode=true&characterEncoding=utf8&serverTimezone=Asia/Shanghai
    username: ${DB_USERNAME:root}
    password: ${DB_PASSWORD:root}
    hikari:
      maximum-pool-size: 10
mybatis-plus:
  configuration:
    map-underscore-to-camel-case: true
scheduler:
  core:
    pool-size: 4
    max-pool-size: 8
    queue-capacity: 100
logging:
  level:
    com.scheduler: INFO
```

## 9. 单元测试要求

在 `scheduler-core/src/test` 编写：

1. **CronUtilsTest**：合法/非法表达式校验、`next()` 计算正确性（如 `*/5 * * * * ?` 从 10:00:00 起下一个是 10:00:05）
2. **HandlerRegistryTest**：注册/查找/重复注册
3. 在 `scheduler-server/src/test` 编写 **TaskServiceTest**（mock Mapper）：创建校验各分支、唯一性冲突、next_trigger_time 计算

## 10. 验收标准（必须全部通过）

1. `mvn clean package` 编译通过，单测通过
2. 启动 scheduler-server（9000 端口）
3. `POST /api/tasks` 创建任务：`{"taskName":"test-cron","jobHandler":"helloJob","triggerType":"CRON","cronExpr":"*/5 * * * * ?"}` → 返回任务 ID
4. 等待 15 秒，`GET /api/logs?taskId={id}` 应有 3 条左右 SUCCESS 记录，每条 start_time/end_time 完整
5. 创建 `failJob` 任务 → 日志中出现 FAILED + error_msg 含"模拟失败"
6. 禁用任务后（`PUT /status`）不再产生新日志
7. 手动触发接口立即产生一条执行记录
8. 重启服务后，任务从 next_trigger_time 继续正常调度（不漏不重）

## 11. 注意事项

- `TriggerScanner.tick()` 必须保证单线程执行；tick 内部异常必须 catch，不能中断调度线程
- `casUpdateNextTrigger` 用自定义 SQL（@Update），条件必须带旧的 next_trigger_time
- 时间统一使用 `LocalDateTime`，时区 Asia/Shanghai，禁止使用 `Date`/`Timestamp`
- 所有 REST 异常经全局 `@RestControllerAdvice` 转换为 Result 结构
- 本阶段**不要**实现 Redis 相关、HTTP 分发、重试——这些属于后续 Phase，提前实现会造成返工
