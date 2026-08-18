# Phase 2：Worker 注册发现与路由分发

> 本文档为编码指令文档，供开发 Agent 独立执行。
> 前置条件：Phase 1 已完成（任务 CRUD、Cron 调度、进程内执行、执行日志均已可用）。
> 本阶段目标：把 Phase 1 的"进程内执行"改造为"HTTP 分发到独立 Worker 进程"，实现 Worker 心跳注册/发现、6 种路由策略、触发与回调链路。

---

## 1. 本阶段新增模块

```
task-scheduler/
├── scheduler-worker/     # Worker SDK（新增）
├── scheduler-demo/       # 演示用 Worker 应用（新增）
└── ...（已有模块）
```

依赖关系更新：`scheduler-demo → scheduler-worker → scheduler-common`

**前置操作**：确保本机 Redis 运行（localhost:6379）。scheduler-server 与 scheduler-worker 均引入 `spring-boot-starter-data-redis`（Lettuce）。

---

## 2. Redis Key 设计（本阶段实现）

| Key | 类型 | TTL | 说明 |
|---|---|---|---|
| `sched:worker:{workerId}` | Hash | 30s（每次心跳 EXPIRE 续期） | 字段：ip、port、appName、startAt、runningCount |
| `sched:workers` | Set | — | 所有 workerId 集合（心跳时 SADD，调度中心定期清理已离线的） |

`workerId` 生成规则：`{appName}-{ip}-{port}`（如 `demo-worker-127.0.0.1-9101`），启动时确定，生命周期内不变。

---

## 3. scheduler-worker SDK 设计

### 3.1 包结构

```java
com.scheduler.worker.annotation.SchedulerTask
// @Target(METHOD) @Retention(RUNTIME)，value 为 handler 名
// 示例：@SchedulerTask("helloJob") public String hello(JobContext ctx)

com.scheduler.worker.core.JobContext
// record：taskId, execLogId, taskParams, shardIndex, shardTotal, triggerTime（与 Phase 1 core 中的定义一致，迁移到 common 模块）

com.scheduler.worker.core.WorkerExecutor
// 线程池执行 + 阻塞策略占位（Phase 3 完善）

com.scheduler.worker.core.HandlerScanner
// 启动时扫描所有 Spring Bean 中带 @SchedulerTask 的方法，注册到 Map<String, MethodInvoker>
// 方法签名要求：参数必须是单个 JobContext，返回值 String 或 void

com.scheduler.worker.heartbeat.HeartbeatService
// 每 10 秒：HSET sched:worker:{id} ... + EXPIRE 30 + SADD sched:workers {id}
// 应用关闭时（@PreDestroy）：DEL sched:worker:{id} + SREM sched:workers {id}

com.scheduler.worker.controller.TriggerController
// POST /sched/trigger：接收调度请求 → 入队 → WorkerExecutor 异步执行
// 响应：200 {"accepted": true, "execLogId": ...}；handler 不存在 → 404

com.scheduler.worker.callback.CallbackClient
// 执行结束后 POST 调度中心 /api/internal/callback（RestTemplate，超时 5s，失败重试 3 次）

com.scheduler.worker.config.SchedulerWorkerAutoConfig
// @Configuration：装配以上组件；读取 scheduler.worker.* 配置
```

### 3.2 Worker 配置项（application.yml 前缀 `scheduler.worker`）

```yaml
scheduler:
  worker:
    app-name: demo-worker          # 应用名（workerId 组成）
    port: 9101                     # 本 Worker HTTP 端口（用于注册，告知调度中心回调地址）
    scheduler-address: http://localhost:9000   # 调度中心地址（回调用）
    internal-key: sched-internal-2026          # 内部鉴权 key
    pool-core: 4
    pool-max: 8
    queue-capacity: 100
    heartbeat-interval: 10         # 秒
```

### 3.3 TriggerController 处理流程

```
POST /sched/trigger
body: {taskId, execLogId, jobHandler, taskParams, shardIndex, shardTotal, timeoutSeconds}
  ↓
校验 X-Internal-Key 请求头 == 配置 internal-key（不等 → 401）
  ↓
handler 不存在 → 404 {"accepted": false, "reason": "handler not found"}
  ↓
构造 ExecTask 入队 WorkerExecutor（同步入队，队列满时本阶段先返回 503，Phase 3 实现阻塞策略）
  ↓
200 {"accepted": true}
```

### 3.4 WorkerExecutor 执行流程

```
线程池消费 ExecTask：
  1. HINCRBY sched:worker:{id} runningCount 1（执行中计数+1）
  2. 反射调用 handler 方法（超时控制在 Phase 3，本阶段不限时）
  3. 组装 CallbackDTO {execLogId, success, startTime, endTime, errorMsg(截断2048), execLog(截断64KB)}
  4. CallbackClient 回调调度中心（重试 3 次，每次间隔 1s）
  5. HINCRBY runningCount -1
```

---

## 4. scheduler-server 改造

### 4.1 Worker 注册中心服务（新增）

```java
com.scheduler.server.worker.WorkerRegistryService
  List<WorkerInfo> listOnlineWorkers()
  // 1. SMEMBERS sched:workers 拿全部 workerId
  // 2. 逐个 EXISTS sched:worker:{id}：存在 → HGETALL 转 WorkerInfo；不存在 → SREM 清理
  // 3. 返回在线列表（缓存 5 秒，避免高频调度时重复查 Redis）
```

`WorkerInfo`：record（workerId, ip, port, appName, runningCount）

### 4.2 路由策略引擎（新增）

```java
com.scheduler.core.route.RouteStrategy        // 接口：WorkerInfo route(SchedTask task, List<WorkerInfo> workers)
com.scheduler.core.route.RoundRobinRoute      // 每任务一个游标：Redis INCR sched:rr:{taskId} % workers.size()
com.scheduler.core.route.RandomRoute
com.scheduler.core.route.ConsistentHashRoute  // 160 个虚拟节点的哈希环，key=taskId
com.scheduler.core.route.FailoverRoute        // 按 workerId 字典序遍历，选第一个 runningCount 低于阈值的
com.scheduler.core.route.LeastActiveRoute     // runningCount 最小者（相同取字典序最小）
com.scheduler.core.route.RouteStrategyFactory // 按 route_strategy 字段分发（策略模式）
```

**无在线 Worker 时**：路由失败 → 执行日志置 FAILED，error_msg="无可用 Worker"（重试在 Phase 3 接管）。

### 4.3 TriggerDispatcher（替换 LocalExecutor）

```java
com.scheduler.server.dispatch.TriggerDispatcher
  void dispatch(SchedTask task, SchedExecLog log) {
    // 1. WorkerRegistryService.listOnlineWorkers()
    // 2. RouteStrategyFactory.get(task.getRouteStrategy()).route(...)
    // 3. HTTP POST http://{worker.ip}:{worker.port}/sched/trigger（RestTemplate，超时 3s）
    //    Header: X-Internal-Key
    // 4. 200 且 accepted=true → 日志状态 DISPATCHED（记录 dispatch_time 与 worker_id）
    //    失败/异常 → 日志 FAILED + error_msg（Phase 3 改为进入重试）
  }
```

**TriggerScanner 改造**：把 Phase 1 的 `localExecutor.submit(task, log)` 替换为 `triggerDispatcher.dispatch(task, log)`。LocalExecutor 类删除。

### 4.4 回调接口（新增）

```java
com.scheduler.server.controller.InternalCallbackController
POST /api/internal/callback
  body: CallbackDTO {execLogId, success, startTime, endTime, errorMsg, execLog}
  校验 X-Internal-Key
  ↓
  UPDATE sched_exec_log SET status=SUCCESS/FAILED, end_time=?, error_msg=?, exec_log=?
  WHERE id=? AND status='DISPATCHED'
  // 状态条件防重复回调（幂等占位，Phase 3 强化）
```

---

## 5. scheduler-demo（演示应用）

独立 Spring Boot 应用（端口由 `server.port` 决定），引入 scheduler-worker 依赖：

```java
com.scheduler.demo.DemoApplication
com.scheduler.demo.jobs.DemoJobs
  @SchedulerTask("helloJob")  → 返回 "hello from {appName} at {time}"
  @SchedulerTask("slowJob")   → sleep 参数秒数（默认 2）
  @SchedulerTask("failJob")   → 抛异常
  @SchedulerTask("ipJob")     → 返回本机 IP + 端口（验证路由到不同节点）
```

**启动两个实例验证**：

```powershell
# 实例 A
java -jar scheduler-demo.jar --server.port=9101 --scheduler.worker.port=9101
# 实例 B
java -jar scheduler-demo.jar --server.port=9102 --scheduler.worker.port=9102
```

---

## 6. 数据变更

`sched_task` 表无变更。`sched_exec_log.worker_id` 从本阶段开始写入真实 workerId。

---

## 7. 单元测试要求

`scheduler-core/src/test`：

1. **RoundRobinRouteTest**：3 个 worker 循环分配正确性；worker 列表变化后游标取模不越界
2. **ConsistentHashRouteTest**：相同 taskId 始终路由同一节点；增删节点后仅部分 key 迁移
3. **LeastActiveRouteTest**：runningCount 最小优先；平局取字典序
4. **FailoverRouteTest**：跳过超阈值节点

`scheduler-server/src/test`：

5. **WorkerRegistryServiceTest**（mock StringRedisTemplate）：在线/离线判定、过期清理

---

## 8. 验收标准（必须全部通过）

1. `mvn clean package` 通过，单测通过
2. 启动 scheduler-server(9000) + 两个 demo worker(9101/9102)
3. `redis-cli SMEMBERS sched:workers` 显示两个 workerId；`HGETALL sched:worker:{id}` 字段完整
4. 创建 CRON 任务（route_strategy=ROUND_ROBIN，`*/5 * * * * ?`），15 秒内日志中 worker_id 在两个节点间交替
5. `kill` 掉 9102 进程 → 最多 30 秒后新日志不再出现 9102（心跳过期被摘除）
6. kill 全部 worker → 新触发的日志 status=FAILED，error_msg="无可用 Worker"
7. 手动 POST `/sched/trigger`（不带 X-Internal-Key）→ 401
8. 分别测试 RANDOM / CONSISTENT_HASH / LEAST_ACTIVE / FAILOVER 策略任务能正常分发（CONSISTENT_HASH 同任务应稳定落同一节点）

## 9. 注意事项

- Worker SDK 中的 `JobContext` 从 scheduler-core 迁移到 **scheduler-common**（两边都要用），原 core 中的定义删除
- TriggerScanner 的扫描逻辑（CAS、next_trigger_time 计算）不动，只替换执行出口
- 路由游标用 Redis INCR（不用本地内存），为 Phase 4 多调度中心做准备
- WorkerRegistryService 的 5 秒缓存要用 volatile + 时间戳判断，避免每次调度都打 Redis
- 回调接口必须幂等：WHERE status='DISPATCHED' 条件防止重复回调覆盖结果
- 本阶段**不要**实现重试、超时控制、Leader 选举
