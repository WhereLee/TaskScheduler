# Phase 4：分布式协调——Leader 选举与故障转移

> 本文档为编码指令文档，供开发 Agent 独立执行。
> 前置条件：Phase 3 已完成（重试、死信、超时、阻塞策略可用）。
> 本阶段目标：调度中心支持多实例部署——Leader 选举（SETNX + Fencing Token）、自动续期、故障自动晋升、脑裂防护。
> 开发方式：单机起两个调度中心进程（9000/9001）验证；测试阶段在内网两台电脑上验证。

---

## 1. 核心概念

```
多个调度中心实例同时运行时，同一时刻只有一个实例执行调度动作（tick 扫描、重试消费），
称为 Leader；其余实例为 Follower（热备，随时可晋升）。

三个必须解决的问题：
1. 互斥：同一时刻只有一个 Leader（SETNX）
2. 故障检测：Leader 挂了别人能及时发现（锁 TTL + 续期）
3. 脑裂：旧 Leader 假死恢复后不能再发号施令（Fencing Token）
```

## 2. Redis Key 设计

| Key | 类型 | TTL | 说明 |
|---|---|---|---|
| `sched:fencing_token` | String（INCR 计数器） | 永久 | 全局单调递增令牌 |
| `sched:leader` | String，value = `{nodeId}:{token}` | 10s | Leader 锁 |

`nodeId` 生成规则：`{ip}-{port}-{启动随机后缀}`（如 `127.0.0.1-9000-a3f2`），启动时确定。

## 3. LeaderElector 详细设计（scheduler-server 新增）

```java
com.scheduler.server.cluster.LeaderElector
```

### 3.1 抢锁逻辑（每 1 秒执行一次）

```java
@Scheduled(fixedDelay = 1000)
public void tryAcquireOrRenew() {
    if (isLeader) {
        renew();   // 已是 Leader → 续期
    } else {
        attemptTakeover();   // Follower → 尝试抢锁
    }
}

private void attemptTakeover() {
    // 1. 获取新的 fencing token（原子递增）
    long token = redis.opsForValue().increment("sched:fencing_token");
    // 2. SET NX EX 10（原子：不存在才设置 + 过期时间）
    Boolean won = redis.opsForValue().setIfAbsent(
        "sched:leader", nodeId + ":" + token, Duration.ofSeconds(10));
    if (Boolean.TRUE.equals(won)) {
        this.currentToken = token;
        this.isLeader = true;
        log.warn("⚡ 本节点晋升为 Leader: nodeId={}, token={}", nodeId, token);
        // 写入告警日志表（LEADER_SWITCH）
        onChangeListeners.forEach(l -> l.onBecomeLeader(token));
    }
}

private void renew() {
    // 续期必须校验 value 仍是自己（Lua 脚本保证原子）：
    // if GET sched:leader == 自己的 value then EXPIRE 10 return 1 else return 0
    boolean ok = renewScript();
    if (!ok) {
        // 锁被抢走或过期 → 降级为 Follower
        this.isLeader = false;
        log.error("🔻 Leader 身份丢失，降级为 Follower");
        onChangeListeners.forEach(l -> l.onLoseLeadership());
    }
}
```

### 3.2 状态查询 API

```java
public interface LeadershipAware {
    boolean isLeader();
    long currentToken();      // 当前 fencing token（非 Leader 时返回 -1）
}
```

### 3.3 调度动作的 Leader 门禁

**改造 TriggerScanner**：

```java
public void tick() {
    if (!leaderElector.isLeader()) {
        return;   // Follower 空转，不扫描
    }
    // ... 原有扫描逻辑
}
```

**同样加门禁的组件**：
- `RetryDelayPoller`（Phase 3 的重试消费）
- `LostLogRecovery`（兜底扫描）
- `WorkerRegistryService` 的离线清理逻辑

### 3.4 脑裂防护（Fencing Token 校验）

所有对外的调度动作携带 token：

1. **触发 Worker 时**：请求体增加 `fencingToken` 字段（Phase 2 的 TriggerRequest 已有该字段占位，本阶段填真实值）
2. **调度日志记录**：`sched_exec_log` 增加列 `fencing_token BIGINT NULL`（ALTER TABLE）
3. **回调校验（调度中心侧）**：Worker 回调时带回下发的 token；调度中心处理回调时校验 `token >= 自己当前 token 的最近有效值`
4. **DB 写入防护**：更新日志状态前校验——如果当前节点已不是 Leader 且日志已被更高 token 的节点更新过，则放弃更新：

```sql
UPDATE sched_exec_log SET status=?, ...
WHERE id=? AND status IN ('DISPATCHED','RUNNING')
  AND (fencing_token IS NULL OR fencing_token <= #{newToken})
```

**场景还原**（必须在注释中写清楚）：
```
T1: A 是 Leader（token=5），分发任务 X 给 Worker，随后 A 发生长时间 GC 停顿
T2: A 的锁过期，B 抢到锁晋升 Leader（token=6），重新分发任务 X
T3: A 从 GC 恢复，仍以为自己是 Leader，收到 Worker 对任务 X 的回调
T4: A 尝试更新日志 → SQL 条件 fencing_token <= 5 不满足（B 已写入 6）→ 更新 0 行 → A 的脏写被挡下
T5: A 下一次 renew() 发现锁丢失 → 降级为 Follower
```

## 4. 实例间状态一致性检查清单

Leader 切换后，新 Leader 必须能无缝接管以下状态（全部存储在 Redis/DB，内存无状态）：

| 状态 | 存储位置 | 新 Leader 如何接管 |
|---|---|---|
| 任务下次触发时间 | DB sched_task.next_trigger_time | tick 扫描自然接管 |
| 等待重试的任务 | Redis ZSet sched:retry_delay_queue | RetryDelayPoller 自然接管 |
| 路由游标 | Redis sched:rr:{taskId} | 继续 INCR |
| 在线 Worker 列表 | Redis sched:worker:* | WorkerRegistryService 重新读取 |

**原则**：调度中心进程必须设计为无状态（所有协调状态在 Redis/DB），这是本阶段必须保证的架构约束。

## 5. 配置变更

`scheduler-server` application.yml 增加：

```yaml
scheduler:
  cluster:
    node-id: ${HOSTNAME:local}-${random.value}   # 可被环境变量覆盖
    leader-lock-ttl: 10      # 秒
    election-interval: 1000  # 毫秒
```

## 6. 单元测试要求

1. **LeaderElectorTest**（mock StringRedisTemplate）：
   - 抢锁成功 → isLeader=true，token 正确
   - 抢锁失败 → 保持 Follower
   - 续期失败（锁被抢）→ 降级为 Follower，监听器回调触发
2. **FencingTokenTest**：
   - token=5 的更新遇到已存在 token=6 的记录 → 影响行数 0
   - token=6 的更新遇到 token=5 的记录 → 成功
3. **TriggerScannerGateTest**：Follower 状态下 tick 直接返回，不查 DB

## 7. 验收标准（必须全部通过）

**单机双进程验证**：

1. 启动 scheduler-server 实例 A（9000）→ 日志输出"晋升为 Leader"，任务正常调度
2. 启动实例 B（9001）→ 日志显示 Follower 状态，**不产生任何调度日志**
3. `redis-cli GET sched:leader` 显示 A 的 nodeId:token
4. **kill A 进程** → 10 秒内 B 日志输出"晋升为 Leader"（token 递增），任务调度恢复，无重复触发
5. 重新启动 A → A 成为 Follower，B 保持 Leader
6. **模拟锁过期**：`redis-cli DEL sched:leader`（手动删锁模拟 A 卡顿）→ B 立即晋升；再启动 A → A 为 Follower
7. 故障转移期间（10 秒窗口）到期的任务，在 B 晋升后的下一个 tick 内被触发（不丢失）

**双电脑验证（可选，测试期执行）**：

8. 电脑 A 跑 scheduler-server，电脑 B 跑 scheduler-server + worker → 选举正常
9. 关闭电脑 A 的调度中心 → 电脑 B 晋升，worker 任务不中断

## 8. 注意事项

- **禁止使用 Redlock**：单 Redis 实例场景 SETNX 足够，Redlock 引入不必要的复杂度（面试时要能讲清为什么不用）
- 续期频率（1s）必须远小于 TTL（10s），保证正常 GC 停顿（<3s）不丢 Leader
- `attemptTakeover` 中 INCR 和 SETNX 是两步非原子操作，失败时 token 浪费无害（单调递增不受影响）
- Leader 切换事件必须写入 `sched_alert_log`（alert_type=LEADER_SWITCH），Phase 6 大盘展示
- tick 的 Leader 门禁判断要在方法**最前面**，避免 Follower 做无用 DB 查询
- 本阶段**不要**实现时间轮、分片、前端——专注选举与故障转移的正确性
- 完成后打 git tag `v0.4`
