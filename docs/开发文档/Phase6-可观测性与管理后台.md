# Phase 6：可观测性与管理后台

> 本文档为编码指令文档，供开发 Agent 独立执行。
> 前置条件：Phase 5 已完成（全部后端能力就绪）。
> 本阶段目标：指标体系（Micrometer + Prometheus 格式）、告警引擎、Vue 3 管理后台（登录/任务管理/日志查询/监控大盘/死信管理）。

---

## Part A：指标体系（调度中心）

### 1. 依赖与暴露

`scheduler-server` 引入 `spring-boot-starter-actuator` + `micrometer-registry-prometheus`：

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,metrics,prometheus
  metrics:
    tags:
      application: scheduler-server
```

### 2. 自定义指标（SchedulerMetrics 组件）

```java
com.scheduler.server.metrics.SchedulerMetrics
```

| 指标名 | 类型 | 说明 |
|---|---|---|
| `sched_online_workers` | Gauge | 在线 Worker 数（绑定 WorkerRegistryService::onlineCount） |
| `sched_trigger_total` | Counter（tag: result=success/fail） | 分发总次数 |
| `sched_exec_total` | Counter（tag: status=SUCCESS/FAILED/TIMEOUT/DEAD） | 执行结果计数 |
| `sched_exec_duration` | Timer | 执行耗时分布（p50/p95/p99） |
| `sched_retry_waiting` | Gauge | 等待重试的任务数（ZCARD sched:retry_delay_queue） |
| `sched_dead_total` | Counter | 进入死信的累计次数 |
| `sched_leader` | Gauge（0/1） | 本节点是否 Leader（切换可观测） |
| `sched_tick_duration` | Timer | 每次 tick 扫描耗时 |
| `sched_wheel_pending` | Gauge | 时间轮中待执行任务数 |

**埋点位置**：TriggerDispatcher（分发成功/失败）、回调处理（执行结果与耗时）、RetryOrchestrator（进死信）、LeaderElector（leader 状态）。

### 3. Worker 侧指标

`scheduler-worker` 同样暴露 actuator：

| 指标名 | 类型 | 说明 |
|---|---|---|
| `sched_worker_running` | Gauge | 执行中任务数 |
| `sched_worker_queue_size` | Gauge | 队列积压 |
| `sched_worker_exec_total` | Counter（tag: result） | 执行计数 |

---

## Part B：告警引擎

### 4. 告警规则（AlertEngine）

```java
com.scheduler.server.alert.AlertEngine
// @Scheduled(fixedDelay = 60000)：每分钟检查一次规则
```

| 规则 | 条件 | 告警类型 |
|---|---|---|
| 任务连续失败 | 同一任务连续 N 次（默认 3）执行失败 | TASK_FAIL |
| Worker 离线 | 在线数从 >0 变为减少 | WORKER_OFFLINE |
| Leader 切换 | Phase 4 已有埋点 | LEADER_SWITCH |
| 死信产生 | 新死信记录 | DEAD_LETTER |
| 队列积压 | retry_waiting > 阈值（默认 100） | QUEUE_BACKLOG |

**连续失败判定**：查询 `sched_exec_log` 最近 3 条同任务记录是否全为 FAILED/DEAD。

**告警动作**：
1. 写 `sched_alert_log` 表（Phase 1 schema 已有）
2. 控制台/日志 WARN
3. Webhook（可选）：配置 `scheduler.alert.webhook-url` 后 POST JSON（钉钉/企微机器人格式兼容）

```yaml
scheduler:
  alert:
    consecutive-fail-threshold: 3
    queue-backlog-threshold: 100
    webhook-url: ""     # 空则不发
```

### 5. 告警 REST API

```
GET /api/alerts                分页查询告警记录
GET /api/metrics/summary       大盘聚合数据（见 §8）
```

---

## Part C：管理后台鉴权

### 6. 简单 JWT 登录

```
POST /api/auth/login    body: {username, password}
→ 校验硬编码管理员（用户名/密码走环境变量，默认 admin/admin123）
→ 签发 JWT（HS256，secret 走环境变量，TTL 8 小时）

其余 /api/** 接口（除 /api/auth/login、/api/internal/**、actuator）
由 JwtAuthFilter 校验 Authorization: Bearer xxx
```

实现参考短链项目 ApiKeyFilter 的过滤器写法（OncePerRequestFilter + 豁免路径列表）。

---

## Part D：Vue 3 管理后台

### 7. 工程搭建

```
scheduler-web/
├── package.json        # vue3 + vue-router + pinia + element-plus + axios + echarts
├── vite.config.js      # dev server :9080，/api 代理到 localhost:9000
├── index.html
└── src/
    ├── main.js         # Element Plus + 图标注册
    ├── App.vue
    ├── router/index.js # 路由守卫（未登录跳 /login）
    ├── stores/auth.js  # pinia：token/user + localStorage 持久化
    ├── api/client.js   # axios 实例：请求拦截注入 JWT，响应 401 跳登录
    └── views/
        ├── Login.vue       # 登录卡片
        ├── Layout.vue      # 侧边栏布局（任务管理/执行日志/死信/告警/监控大盘）
        ├── Tasks.vue       # 任务管理
        ├── Logs.vue        # 执行日志
        ├── DeadLetters.vue # 死信管理
        ├── Alerts.vue      # 告警记录
        └── Dashboard.vue   # 监控大盘
```

### 8. 页面功能清单

**Tasks.vue（任务管理）**：
- 表格：名称/分组/handler/触发类型/cron/路由策略/状态/下次触发时间/操作
- 操作：新建（对话框表单，含 cron 合法性前端提示）、编辑、启用/禁用、删除（确认弹窗）、立即触发、延时执行（输入秒数）
- 状态 Tag：启用=success，禁用=info

**Logs.vue（执行日志）**：
- 过滤条件：任务、状态、时间范围
- 表格：任务名/触发时间/Worker/分片/状态/耗时/重试轮次
- 状态 Tag 着色：SUCCESS=success、FAILED=danger、RUNNING=warning、TIMEOUT=danger、DEAD=danger、DISPATCHED=info
- 行点击弹窗：查看 error_msg 与 exec_log 全文

**DeadLetters.vue**：
- 待处理/已处理切换
- 操作：标记已处理、手动重试（确认弹窗）

**Alerts.vue**：告警记录表格（类型 Tag + 内容 + 时间）

**Dashboard.vue（监控大盘，ECharts）**：
- 顶部统计卡片：在线 Worker 数、今日执行总数、成功率、死信数
- 折线图：最近 1 小时执行量（按分钟聚合，后端 `/api/metrics/summary` 提供）
- 饼图：执行状态分布
- Leader 状态指示（当前节点 nodeId + 是否 Leader）
- 在线 Worker 列表（workerId / ip / runningCount）
- 自动刷新：30 秒轮询

**`GET /api/metrics/summary` 返回结构**（后端实现）：

```json
{
  "onlineWorkers": 2,
  "leaderNodeId": "127.0.0.1-9000-a3f2",
  "isLeader": true,
  "todayTotal": 342,
  "todaySuccessRate": 0.97,
  "deadCount": 2,
  "retryWaiting": 1,
  "recentHour": [{"minute": "14:01", "success": 5, "failed": 0}, ...],
  "statusDistribution": {"SUCCESS": 330, "FAILED": 10, "DEAD": 2},
  "workers": [{"workerId": "...", "ip": "127.0.0.1", "port": 9101, "runningCount": 1}]
}
```

### 9. 前端工程约束

- 组件用 `<script setup>` 语法
- axios baseURL 走 Vite proxy，前端代码禁止硬编码 localhost:9000
- 登录 token 存 localStorage（key: `sched_token`）
- 所有表格用 Element Plus 的 `el-table` + 分页（每页 20）
- 删除/重试等危险操作必须 `ElMessageBox.confirm`

---

## 10. 验收标准（必须全部通过）

**指标与告警**：

1. `GET /actuator/prometheus` 包含所有 §2 自定义指标
2. 让某任务连续失败 3 次 → `sched_alert_log` 出现 TASK_FAIL 记录，前端 Alerts 页可见
3. kill 一个 Worker → 60 秒内 WORKER_OFFLINE 告警产生
4. 配置 webhook-url（可用本地起一个 HTTP 服务接收验证）→ 告警时收到 POST

**管理后台**：

5. `npm run dev` 启动 9080，登录 admin/admin123 → 进入布局页
6. 任务页完成全生命周期操作：新建 → 启用 → 触发 → 查看日志 → 禁用 → 删除
7. 日志页能按状态过滤，点击行弹窗显示 exec_log
8. 死信页手动重试成功
9. 大盘页：统计卡片数值与后端一致，折线图渲染，30 秒自动刷新
10. 未登录直接访问 /tasks → 跳转 /login；token 过期（手动改 localStorage 为非法值）→ API 401 自动跳登录

## 11. 注意事项

- `/api/internal/**`（回调/submit）不走 JWT，用 X-Internal-Key（Worker 不会登录）
- actuator 端点生产环境应收紧（application-prod.yml 只暴露 health/prometheus）
- 大盘聚合查询注意性能：`recentHour` 用 `GROUP BY DATE_FORMAT(trigger_time, '%H:%i')`，加好索引（Phase 1 的 idx_task_time 之外，确认 status 单列索引可用）
- 前端构建产物（dist）部署时用 Nginx 托管并反代 /api（README 写清部署方式）
- 至此项目全部功能完成 → 更新 README.md（架构图/启动步骤/双机部署指南/面试叙事要点）→ git tag `v1.0`
