# Phase 3：可靠性保障——重试与死信

> 本文档为编码指令文档，供开发 Agent 独立执行。
> 前置条件：Phase 2 已完成（Worker 注册发现、路由分发、HTTP 触发与回调链路可用）。
> 本阶段目标：让系统具备生产级可靠性——失败重试（指数退避）、执行超时强制中断、队列阻塞策略、死信流转、回调幂等。

---

## 1. 数据库变更

新增死信表（追加到 `docs/sql/schema.sql` 并执行）：

```sql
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
```

`sched_exec_log.status` 枚举扩充：增加 `DEAD`（重试耗尽）、`RETRY_WAITING`（等待重试）。

---

## 2. 失败重试编排器（调度中心新增）

```java
com.scheduler.server.retry.RetryOrchestrator
```

### 2.1 触发入口

回调接口收到 `success=false` 时，不再直接终态 FAILED，改为调用 `RetryOrchestrator.onFailure(execLog)`：

```
onFailure(execLog):
  task = 查 sched_task
  if execLog.retryRound >= task.retryCount:
      → 终态：日志 status=DEAD + 写 sched_dead_task + 记录告警日志（Phase 6 接通知）
  else:
      delaySeconds = task.retryInterval * 2^retryRound   // 指数退避：5s→10s→20s→...
      → 日志 status=RETRY_WAITING
      → 投递延时重试任务（实现见 §2.2）
```

### 2.2 延时重试的实现（本阶段用 Redis ZSet 延时队列）

```
Key: sched:retry_delay_queue（ZSet）
  score = 应执行的时间戳（毫秒）
  member = {execLogId}:{retryRound}（如 "12345:1"）

RetryDelayPoller（调度中心内 @Scheduled(fixedDelay=1000)）：
  ZRANGEBYSCORE sched:retry_delay_queue 0 {now_ms} LIMIT 0 100
  对每条：ZREM（成功抢占才处理）→ 重新走 TriggerDispatcher.dispatch（retryRound+1）
```

**为什么不用 DB 轮询**：延时重试高频且量大，ZSet 天然按时间有序，O(logN) 取出到期项。

**调度中心重启恢复**：ZSet 持久在 Redis，重启后 RetryDelayPoller 继续消费，无丢失。

### 2.3 分发失败也纳入重试

Phase 2 中 `TriggerDispatcher.dispatch` HTTP 失败直接置 FAILED。本阶段改造：HTTP 失败（worker 不可达/超时/队列满 503）同样走 `RetryOrchestrator.onDispatchFailure`，逻辑与执行失败一致（retryRound 累加、指数退避、耗尽进死信）。

### 2.4 调度中心启动时的兜底扫描

```java
com.scheduler.server.retry.LostLogRecovery
@PostConstruct 或启动后 10 秒执行一次：
  扫描 sched_exec_log 中 status='DISPATCHED' 且 dispatch_time 早于 (now - 10分钟) 的记录
  （worker 回调丢失/调度中心重启期间错过回调）
  → 对每条主动调 RetryOrchestrator.onFailure 重新编排
```

---

## 3. 执行超时控制（Worker 侧改造）

`WorkerExecutor` 改造：

```java
Future<String> future = executor.submit(() -> invokeHandler(task));
try {
    String result = future.get(task.timeoutSeconds, TimeUnit.SECONDS);
    // SUCCESS 回调
} catch (TimeoutException e) {
    future.cancel(true);   // 中断执行线程
    // FAILED 回调，errorMsg = "执行超时（>{timeoutSeconds}s），已强制中断"
}
```

**注意事项**：
- handler 必须响应中断（`Thread.sleep`/循环检查 `Thread.interrupted()`）；在 SDK 文档注释中写明该约定
- 超时时间取自触发请求中的 `timeoutSeconds`（调度中心从 sched_task.timeout_seconds 下发）
- 超时算失败 → 调度中心同样走重试编排

---

## 4. 阻塞策略（Worker 侧完善）

`TriggerController` 入队时队列已满的处理（由 `scheduler.worker.block-strategy` 配置，默认 SERIAL）：

| 策略 | 行为 |
|---|---|
| SERIAL | 使用无界等待队列（LinkedBlockingQueue 容量设为配置值的 10 倍），入队成功返回 200 |
| DISCARD | 直接丢弃，返回 200 但响应体 `{"accepted": false, "reason": "discarded"}`，调度中心收到后走重试编排 |
| COVER_EARLY | 从队列头部 poll 出一个未开始的任务丢弃（记录 WARN 日志），新任务入队，返回 200 |

实现要点：用 `ThreadPoolExecutor` 自定义队列 + `RejectedExecutionHandler`，根据策略分发。

---

## 5. 回调幂等强化（调度中心）

```sql
-- 回调更新必须带状态前置条件
UPDATE sched_exec_log
SET status=?, end_time=?, error_msg=?, exec_log=?
WHERE id=? AND status IN ('DISPATCHED','RUNNING')
```

- 影响行数 = 0 → 说明已处理过（重复回调）→ 直接返回成功，不重复处理
- 重试场景下同一 execLogId 只有一条日志记录，retry_round 字段记录当前轮次

**重试是否新建日志记录**：否。同一轮触发只有一条 exec_log，重试只更新其 retry_round 与状态流转：
`DISPATCHED → FAILED → RETRY_WAITING → DISPATCHED（第 2 轮）→ ... → DEAD`

---

## 6. 死信管理 API（新增）

```
GET    /api/dead-letters                分页查询（handled 过滤）
POST   /api/dead-letters/{id}/handle    标记已人工处理（body: {"note": "..."}）
POST   /api/dead-letters/{id}/retry     手动重试：重置 retry_round=0，重新分发
```

---

## 7. 单元测试要求

1. **RetryOrchestratorTest**（mock）：
   - 失败且 retryRound < retryCount → 投递 ZSet，delay 符合 2^n 指数
   - 失败且 retryRound >= retryCount → 写死信表，不再投递
   - retryInterval=5、retryCount=3 时三轮延时分别为 5/10/20 秒
2. **RetryDelayPollerTest**：到期项取出 + ZREM 原子抢占（模拟并发只有一个处理成功）
3. **WorkerExecutorTimeoutTest**（scheduler-worker 模块）：任务 sleep 超过 timeout → TimeoutException 路径、Future.cancel 被调用
4. **阻塞策略测试**：DISCARD/SERIAL/COVER_EARLY 三种策略在队列满时的行为

---

## 8. 验收标准（必须全部通过）

1. 编译 + 单测通过
2. 创建任务：jobHandler=failJob，retry_count=3，retry_interval=5 → 触发后日志经历 FAILED → RETRY_WAITING → FAILED → ... → 最终 DEAD，时间间隔约 5s/10s/20s
3. `GET /api/dead-letters` 可见该记录；POST handle 后 handled=1
4. 创建任务：jobHandler=slowJob（参数 sleep 10s），timeout_seconds=3 → 日志终态 FAILED，error_msg 含"执行超时"
5. Worker 队列打满场景（创建大量 slowJob 任务并发触发）：DISCARD 策略下触发请求返回 accepted=false
6. 模拟回调丢失：任务执行中 kill 调度中心 → 重启后 10 分钟内 LostLogRecovery 兜底处理该日志（不悬挂在 DISPATCHED）
7. 手动 `POST /api/dead-letters/{id}/retry` → 死信记录被重新执行

## 9. 注意事项

- 指数退避上限：delay 不超过 3600 秒（防配置错误）
- ZSet member 必须带 retryRound，防止同一日志被重复投递后重复消费
- ZREM 抢占失败（返回 0）说明其他实例已处理，直接跳过（Phase 4 多实例时真正发挥作用）
- 死信重试接口要重新校验任务状态（任务已禁用/删除则拒绝）
- 不要在 Worker 侧做重试——重试决策权统一在调度中心，Worker 只负责执行和上报
- 本阶段**不要**实现 Leader 选举、时间轮、分片、告警通知（邮件/钉钉）
