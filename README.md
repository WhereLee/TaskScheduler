# task-scheduler — 分布式任务调度平台

自研精简版 XXL-Job：**调度与执行分离**。调度中心负责"什么时候触发、交给谁执行"，Worker 负责"具体执行 + 上报结果"。业务系统引入 Worker SDK（`@SchedulerTask` 注解）即可成为执行节点，替代散落各处的 `@Scheduled`。

## 技术栈

Java 17 · Spring Boot 3.5 · MySQL 8 + MyBatis-Plus · Redis (Lettuce) · Vue 3 + Element Plus + ECharts · Micrometer/Prometheus

**明确不用的**：Quartz（重且耦合 DB 锁）、Zookeeper（Redis 已覆盖选举/注册/队列）、Netty（HTTP 通信足够）。

## 架构总览

```
                ┌────────────────────────────────┐
                │      管理后台（Vue 3 SPA）        │
                └───────────────┬────────────────┘
                                │ REST API（JWT）
                ┌───────────────▼────────────────┐
                │      调度中心（可多实例）           │
                │ Cron 扫描 │ 三层时间轮 │ 6 种路由  │
                │ 重试编排（ZSet 延时队列）│ 死信      │
                │ Leader 选举（SETNX + Fencing）   │
                └───────────────┬────────────────┘
                                │ HTTP 触发（X-Internal-Key）
              ┌─────────────────┼─────────────────┐
              ▼                 ▼                 ▼
        ┌──────────┐      ┌──────────┐      ┌──────────┐
        │ Worker A │      │ Worker B │      │ Worker C │
        │ 双线程池   │      │ 心跳注册   │      │ 结果回调   │
        └──────────┘      └──────────┘      └──────────┘
              └──────── Redis（注册表/Leader 锁/重试队列）────────┘
              └──────── MySQL（任务/执行日志/死信/告警）───────────┘
```

### 核心机制

| 机制 | 实现 |
|---|---|
| **触发** | TriggerScanner 每秒扫描 `status=1 AND next_trigger_time<=now`，CAS 抢占推进下次触发时间，非法配置自动清空停用 |
| **路由** | ROUND_ROBIN / RANDOM / CONSISTENT_HASH（160 虚拟节点）/ FAILOVER / LEAST_ACTIVE / SHARDING_BROADCAST |
| **执行** | Worker 双线程池（submit 池 + fork 池，隔离避免 Future.get 自锁）；SERIAL/DISCARD/COVER_EARLY 三种阻塞策略，拒绝必回调 |
| **重试** | 失败 → 指数退避（interval×2^round，上限 3600s）→ Redis ZSet 延时队列 → ZREM 原子抢占重发；重试耗尽进死信 |
| **背压** | Worker 队列满（503）属瞬态拥堵：保底重试一次（5s），不受 task.retryCount 约束 |
| **选举** | SETNX + Fencing Token（INCR 单调递增）+ Lua 原子续期；renew 异常保守降级，杜绝锁过期后双主 |
| **防脑裂** | 分发携带 fencingToken 写入日志；回调比对日志自身 token；Worker 侧轻量 token 校验（纵深防御）；条件 UPDATE 防终态覆盖 |
| **兜底** | LostLogRecovery 每 10 分钟扫描 DISPATCHED 悬挂 + RETRY_WAITING 丢失窗口（ZSCORE 查重），仅 Leader 执行 |
| **延时任务** | 三层时间轮（秒轮 100ms×256 → 分轮×64 → 时轮×64，覆盖 ~29h），O(1) 插入/取消；Leader 晋升时自动接管恢复 |
| **告警** | 5 种规则：连续失败 / Worker 离线 / Leader 切换 / 死信产生 / 队列积压；类型+内容去重防吞并、防刷屏 |

### 状态机

```
WAITING → DISPATCHED → RUNNING → SUCCESS
                     ↘ FAILED → RETRY_WAITING →（重新分发）DISPATCHED
                              ↘（重试耗尽）DEAD →（人工重试）DISPATCHED
终态保护：SUCCESS/DEAD 之后任何路径不得覆盖（全部条件 UPDATE）
```

## 实测数据（本机单实例集群：双调度中心 + 双 Worker，2026-08-18）

| 项 | 结果 |
|---|---|
| API 投递吞吐 | **233 任务/秒**（10 并发，500/500 成功，单线程同步分发） |
| 端到端成功率 | **500/500 SUCCESS**，0 死信 0 悬挂（含 Worker 队列满背压场景） |
| 故障转移 | kill Leader 后 **14 秒内** Follower 晋升（锁 TTL 10s + 选举周期 1s），晋升后立即恢复调度并产生 LEADER_SWITCH 告警 |
| 重试链路 | failJob retryCount=2 / interval=2s：2s→4s 指数退避逐轮验证，耗尽进死信 + DEAD_LETTER 告警落库 |
| 分片 | 2 分片广播 → 两个 Worker 各领一片，回调独立落库 |
| 延时任务 | delaySeconds=8 准时触发（时间轮） |
| 单测 | 56 个（core 29 + server 27），BUILD SUCCESS |

## 快速开始

```bash
# 1. 建库建表
mysql -u root -proot < docs/sql/schema.sql

# 2. 打包
mvn clean install -DskipTests

# 3. 启动调度中心（双实例演示选举/故障转移）
java -jar scheduler-server/target/scheduler-server-1.0.0-SNAPSHOT.jar --server.port=9000
java -jar scheduler-server/target/scheduler-server-1.0.0-SNAPSHOT.jar --server.port=9001

# 4. 启动 Worker（双节点）
java -jar scheduler-demo/target/scheduler-demo-1.0.0-SNAPSHOT.jar --server.port=9101 --scheduler.worker.port=9101
java -jar scheduler-demo/target/scheduler-demo-1.0.0-SNAPSHOT.jar --server.port=9102 --scheduler.worker.port=9102

# 5. 前端
cd scheduler-web && npm install && npm run dev   # http://localhost:9080，admin/admin123
```

### 常用验证命令

```bash
redis-cli GET sched:leader                # 当前 Leader（nodeId:token）
redis-cli SMEMBERS sched:workers          # 在线 Worker
curl -X POST localhost:9000/api/auth/login -H 'Content-Type: application/json' \
     -d '{"username":"admin","password":"admin123"}'   # 拿 JWT
```

## 设计决策与踩坑记录

> 完整修复过程见 `docs/修复报告.md`（三轮审查，16+3+3 项问题）。这里只保留最有面试价值的坑。

### 1. 时间轮级联取模截断（P0）

**坑**：多层时间轮降级时对剩余时间 `% 秒轮一圈时长`，把超过一圈的延迟截断——60s 任务 34.4s 触发，320s 边界任务 80ms 就触发。
**解**：去掉所有取模，直接传剩余毫秒，底层单轮靠 rounds（圈数）字段精确调度。
**附带发现**：单轮 slot 计算 off-by-one（`(currentTick+totalTicks)%size` 应减 1），导致所有任务系统性晚 1 个 tick——被 500ms 级联用例实测 923ms 暴露。
**教训**：时间类组件必须有"断言实际触发时间不得早于理论时间"的回归测试。

### 2. 终态保护只覆盖一半路径（P0）

**坑**：回调接口做了条件 UPDATE 幂等，但重试/死信/分发失败路径仍是无条件 `updateById`。典型事故链：HTTP 响应超时但 Worker 实际执行成功 → SUCCESS 回调先落库 → 分发失败路径把 SUCCESS 覆盖为 FAILED 并触发重试 → **任务重复执行 + 假死信**。
**解**：所有状态流转收口到两个条件 SQL——`updateStatusIfNotTerminal`（非终态才可写）与 `updateStatusIfMatch`（精确匹配流转），影响行数 0 即放弃后续编排。
**教训**：幂等防护必须覆盖**全部写路径**，只防回调不防编排等于没防。

### 3. Fencing Token 该和谁比对（P0）

**坑**：初版让回调 token 与"当前 Leader token"比对。Leader 切换后，旧 Leader 分发的任务正常执行完回调给新 Leader 是**合法场景**，却会被误拒 → 结果丢失 + 兜底扫描误判失败重复执行。
**解**：回调 token 与**日志自身记录的分发 token** 比对——真正要拦的是"日志已被更高 token 重新分发"（旧执行结果迟到），而非 Leader 身份变化。
**教训**：防脑裂的比对锚点必须是"这次执行的分发凭证"，不是"当前掌权者"。

### 4. 背压与失败必须分开处理（压测暴露）

**坑**：500 并发投递压测，Worker 队列满返回 503，retryCount=0 的任务 276 条直接进死信——队列满是瞬态拥堵，不是真实失败。
**解**：背压场景保底重试一次（5s 短延时），不受 retryCount 约束；重试后仍背压才回退普通编排。
**教训**：重试策略要区分失败性质——资源瞬态拥堵 vs 真实执行失败。

### 5. 回调地址单点（压测暴露）

**坑**：Worker 回调地址固定指向单一调度中心，kill Leader 后回调 3 次全失败，224 条日志悬挂，只能等 10 分钟兜底扫描拉起（且被误判为失败）。
**解**：`scheduler-address` 支持逗号分隔多地址，失败轮换 + 记忆成功地址。
**教训**：客户端配置里写死的单地址都是潜在单点。

### 6. 其他已修复清单（摘要）

- WorkerExecutor 单线程池 `Future.get` 自锁 → 拆 submit/fork 双池
- DISCARD/COVER_EARLY 拒绝策略静默丢任务 → 拒绝必异步回调失败
- 重试 ZREM 抢占后进程崩溃丢任务 → 异常归还队列 + 兜底扫描 ZSCORE 查重
- 告警去重按类型吞掉跨任务告警 → 改类型+内容维度；DEAD_LETTER 告警补齐
- RestTemplate 无超时挂死调度线程 → 全链路 2s/5s 超时
- MyBatis-Plus 无分页插件 selectPage 失效 → PaginationInnerInterceptor
- 触发死循环（非法 cron 每秒重复触发）→ 清空 next_trigger_time 停用

## 已知限制

| 项 | 说明 |
|---|---|
| 内部密钥硬编码 | `sched-internal-2026` 仅支持配置覆盖，生产建议 HMAC 签名 |
| 分发单线程同步 | 吞吐受 Worker 响应时间限制（实测 233/s），任务量再涨需异步分发线程池或 MQ |
| RoundRobinRoute 本地计数器 | 多调度中心实例各自轮询，无正确性问题但负载分布不均，可改 Redis INCR |
| actuator 无认证 | 生产环境只放行 `/actuator/health` |
| 兜底扫描延迟 | 回调彻底丢失时最长 10 分钟恢复窗口 |

## 模块结构

```
scheduler-common   实体/枚举/DTO/工具（无依赖）
scheduler-core     调度引擎：Cron 扫描、路由策略、三层时间轮、SPI（→ common）
scheduler-server   调度中心：REST API、注册发现、分发、重试编排、选举、告警、JWT（→ core）
scheduler-worker   Worker SDK：注解扫描、双线程池执行、心跳、多地址回调（→ common）
scheduler-demo     演示 Worker：hello/slow/fail/ip/sharding 五个 handler（→ worker）
scheduler-web      Vue 3 管理后台：登录/任务/日志/死信/告警/监控大盘
docs               方案、开发计划、分阶段开发文档、schema、修复报告
loadtest           压测脚本（PowerShell）
```

依赖方向单向无环：`server/worker/demo → core → common`。
