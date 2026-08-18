# Phase 5：进阶——时间轮延时任务与任务分片

> 本文档为编码指令文档，供开发 Agent 独立执行。
> 前置条件：Phase 4 已完成（Leader 选举、故障转移可用）。
> 本阶段目标：实现两大进阶能力——(1) 三层时间轮支撑 DELAYED 延时任务；(2) 分片广播支撑大数据量并行处理。

---

## Part A：多层时间轮（Delayed Tasks）

### 1. 为什么需要时间轮

| 方案 | 插入 | 取消 | 大量任务时的表现 |
|---|---|---|---|
| `DelayQueue`（JDK） | O(log N) | O(N) | 10 万任务时堆调整开销大 |
| `ScheduledExecutorService` | O(log N) | — | 同上，且取消困难 |
| **时间轮** | **O(1)** | **O(1)** | 百万级任务线性扫描，Netty/Kafka 同款 |

调度中心需要支撑"订单 30 分钟未支付取消"这类一次性延时任务，任务量可能上万，选时间轮。

### 2. 三层时间轮设计（scheduler-core 新增）

```java
com.scheduler.core.timewheel.TimerTask        // 接口：void run(); 附 taskId/execLogId
com.scheduler.core.timewheel.HashedWheelTimer // 单层轮
com.scheduler.core.timewheel.HierarchicalWheelTimer  // 三层组装
com.scheduler.core.timewheel.WheelTickThread  // 驱动线程
```

#### 2.1 参数设计

```
第 1 层（秒轮）：tick=100ms，slot 数 256   → 覆盖 25.6 秒
第 2 层（分轮）：tick=25.6s，slot 数 64    → 覆盖约 27 分钟
第 3 层（时轮）：tick=27.3min，slot 数 64  → 覆盖约 29 小时
```

> 设计说明：上层 slot 的时间跨度 = 下层一整圈。任务先放入能覆盖其延时的最高层；上层 tick 推进时把到期任务"降级"到下层，最终由秒轮执行。这是 Kafka SystemTimer 的级联思路。

#### 2.2 核心 API

```java
public class HierarchicalWheelTimer {
    public Timeout schedule(TimerTask task, long delayMs);   // O(1) 入轮
    public boolean cancel(Timeout timeout);                  // O(1) 取消
    public void start();                                     // 启动驱动线程
    public void stop();                                      // 优雅停止（Phase 3 思路：等待当前 tick 完成）
}
```

#### 2.3 驱动线程实现要点

```java
// WheelTickThread：
// 1. 用 ScheduledExecutorService 以 100ms 固定频率触发 tick（不用裸 sleep，避免漂移）
// 2. 每次 tick 计算与上次 tick 的真实时间差，如果 > 100ms（发生过停顿）则连续追平多个 tick
// 3. tick 内只做两件事：推进秒轮指针 + 执行到期任务（任务提交到独立执行线程池，不阻塞指针推进）
```

**任务执行不能阻塞指针**：到期任务的 `run()` 提交到独立线程池（`sched-wheel-exec`，core=4），时间轮线程只做调度。

#### 2.4 与调度系统集成

```java
com.scheduler.server.delay.DelayedTaskService
  // 提交延时任务（对应 trigger_type=DELAYED）：
  void submitDelayed(SchedTask task, long delaySeconds) {
      // 1. 写 sched_exec_log（WAITING）
      // 2. wheelTimer.schedule(() -> triggerDispatcher.dispatch(task, log), delayMs)
      // 3. 同时把 {execLogId → timeout} 关系存入内存 Map + Redis Hash（重启恢复用）
  }
```

**REST API 新增**：

```
POST /api/tasks/{id}/delayed    body: {"delaySeconds": 30}
// 对 DELAYED 类型任务提交一次延时执行
```

**调度中心重启恢复**：
- 内存时间轮重启即丢失 → 启动时扫描 `sched_exec_log` 中 `status='WAITING' AND trigger_type='DELAYED'` 且未到执行时间的记录，重新入轮
- `sched_exec_log` 增加列 `expected_run_time DATETIME NULL`（延时任务的预计执行时间，用于重启恢复判断）

**API 触发入口**（业务系统投递异步任务）：

```
POST /api/internal/submit
  Header: X-Internal-Key
  body: {"jobHandler": "xxx", "taskParams": "...", "delaySeconds": 0}
  → delaySeconds=0 走即时分发；>0 走时间轮
```

### 3. 时间轮单元测试

1. **HashedWheelTimerTest**：
   - 100ms 延时任务在 100-300ms 内执行（允许误差带）
   - cancel 后任务不执行
   - 1 万个任务的插入耗时 < 100ms（验证 O(1)）
2. **HierarchicalWheelTimerTest**：
   - 30 秒延时任务正确穿越分轮 → 秒轮执行
   - 级联降级：第 2 层 tick 时任务正确落到第 1 层
3. **恢复测试**：模拟重启 → WAITING 延时任务重新入轮并按期执行

---

## Part B：任务分片（Sharding Broadcast）

### 4. 分片设计

```
任务配置 shard_count = N（N>1）：
  调度中心触发时：
    1. 为每个在线 Worker 计算其负责的分片集合（分片数可能 > Worker 数）
    2. 向每个 Worker 发送其分片任务（一次 HTTP 请求可带多个 shardIndex？
       → 简化：每个 (worker, shardIndex) 组合发一次触发请求）
    3. 每个分片对应一条 sched_exec_log（shard_index/shard_total 字段，Phase 1 已预留）
  4. 全部分片完成 → 该轮触发视为完成（全部成功=SUCCESS；任一分片失败按任务级重试策略走）
```

**分片分配算法**：

```java
// shardCount=4，在线 worker=[A, B]：
//   A → shard 0, 2
//   B → shard 1, 3
// 规则：shard i 分配给 workers.get(i % workers.size())
```

### 5. Worker 侧分片处理约定

JobHandler 通过 `JobContext` 获取分片信息：

```java
@SchedulerTask("dataSyncJob")
public String sync(JobContext ctx) {
    int index = ctx.shardIndex();
    int total = ctx.shardTotal();
    // 业务代码按分片处理数据：
    // SELECT * FROM xxx WHERE id % #{total} = #{index}
    ...
}
```

### 6. 调度中心改造点

1. `TriggerScanner` 触发时检查 `task.shardCount > 1`：
   - 是 → 走 `ShardingDispatcher`（新增）：枚举分片 × Worker 分配 → 逐一分发
   - 否 → 走原有 `TriggerDispatcher`
2. `ShardingDispatcher` 为每个分片创建独立的 `sched_exec_log`（同一次触发的日志用 `trigger_time` 相同区分）
3. 分片任务的重试粒度：**分片级**——单个分片失败只重试该分片，不影响其他分片
4. 回调逻辑不变（每个分片独立回调）

### 7. Demo 分片任务

`scheduler-demo` 新增：

```java
@SchedulerTask("shardingDemoJob")
public String sharding(JobContext ctx) {
    // 模拟处理 100 条数据中属于自己分片的部分
    int count = 0;
    for (int i = 0; i < 100; i++) {
        if (i % ctx.shardTotal() == ctx.shardIndex()) count++;
    }
    return String.format("worker=%s shard=%d/%d 处理了 %d 条", workerId, ctx.shardIndex(), ctx.shardTotal(), count);
}
```

### 8. 单元测试要求

1. **ShardAllocatorTest**：
   - 4 分片 2 Worker → 分配均衡（2/2）
   - 5 分片 2 Worker → 3/2
   - 分片数 < Worker 数（2 分片 3 Worker）→ 第 3 个 Worker 无分片
   - Worker 列表变化时分配确定性
2. **ShardingDispatcherTest**（mock）：4 分片产生 4 条日志、分发到正确 Worker
3. **分片级重试测试**：分片 2 失败 → 只有分片 2 进入重试队列

---

## 9. 验收标准（必须全部通过）

**时间轮**：

1. 单测全部通过（含性能：1 万任务插入 < 100ms）
2. `POST /api/tasks/{id}/delayed {"delaySeconds": 30}` → 30 秒后（±2 秒）任务执行，日志完整
3. 提交延时任务后重启调度中心 → 重启后任务仍然按期执行（恢复逻辑生效）
4. `POST /api/internal/submit` 即时/延时两种模式都工作

**分片**：

5. 创建任务 shard_count=4，启动 2 个 Worker → 一次触发产生 4 条日志，每个 Worker 2 条，shard_index 覆盖 0-3
6. 分片日志的 exec_log 显示各分片处理了正确的数据量（100 条数据 4 分片 → 25/25/25/25）
7. 手动让分片 2 失败（参数控制）→ 仅分片 2 重试，其他分片不重复执行

## 10. 注意事项

- 时间轮精度目标：100ms tick，实际触发误差控制在 ±300ms 内（测试时测量并记录到 README）
- **禁止**在时间轮驱动线程中执行任务或阻塞操作（DB/HTTP 都不行）
- 分片任务禁止与 DELAYED 类型组合（trigger_type=DELAYED 且 shard_count>1 时创建接口报错，避免复杂度爆炸）
- `HierarchicalWheelTimer` 的实现参考 Netty HashedWheelTimer 的 bucket 链表结构，但自己写（面试要能手推原理）
- 时间轮内存占用控制：每个 slot 一个双向链表，10 万任务的内存开销应在 50MB 以内
- 完成后更新 README 的架构图，标注时间轮与分片能力
