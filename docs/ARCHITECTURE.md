# 系统架构与分层设计

本文档描述 `Agent2API-sched-v3` 经架构收束与模块化整理后的四层依赖模型、所有权边界以及单次请求的完整执行生命周期。

## 1. Crate 与目录组织

Cargo 工作区根位于 `desktop-tauri/src-tauri/Cargo.toml`，包含两个核心运行时组件与第三方协议契约：

- `crates/llm-pool-scheduler`（`llm-pool-scheduler`）：独立零 IO 调度与健康状态机库。不依赖网络、SQLite 或 HTTP 框架，专注毫秒级账号选择、并发租约与健康状态收敛。
- `server`（`agent2api-server`）：提供 `agent2api_server` 核心库以及 headless 可执行文件 `agent2api-server`。
- `Agent2Providers/crates/provider-protocol`：定义宿主机与内置/外部提供商适配器之间的共享消息、错误分类与代理契约。

## 2. 四层依赖架构

系统代码严格遵循「上层编排依赖下层能力、状态由 `ServerState` 统一拥有、底层存储通过回调解耦」的单向依赖拓扑：

```mermaid
flowchart TB
    L1["1. Ingress & Protocol Layer<br/>api/* · core/protocol/* · access/*"]
    L2["2. Scheduling & Routing Plane<br/>llm-pool-scheduler · core/routing.rs · upstream/scheduler_bridge.rs · upstream/rotate.rs · upstream/route_state.rs"]
    L3["3. Governance Engine<br/>core/governance/* · core/beijing.rs · db/schema.rs (RESERVED_KV_KEYS)"]
    L4["4. Upstream Execution & Telemetry<br/>upstream/provider_loop/* · upstream/usage/* · upstream/error_policy* · core/providers/*"]
    L5["5. Persistence & Observation<br/>db/* · core/account_store/* · core/usage_records* · request_stats/*"]

    L1 --> L2
    L1 --> L3
    L1 --> L4
    L2 --> L3
    L4 --> L2
    L4 --> L3
    L4 --> L5
    L3 --> L5
    L5 -. "SettledUsageObserver / RefreshObserver" .-> L3
```

### 各层职责边界

1. **接入与协议层（Ingress & Protocol）**
   - `server/src/server/api/`：Axum HTTP 路由、鉴权中间件（`access`）、模型 Key 作用域解析（`core/key_scope.rs`）、队列预览与分组路由接口（`api/routing_api.rs`、`api/routing_groups.rs`）。
   - `server/src/server/core/protocol/`：OpenAI Chat / Responses / Anthropic / 图片请求与响应格式的双向标准化与协议转换。

2. **调度与池控制面（Scheduling & Routing Plane）**
   - `crates/llm-pool-scheduler`：维护 `GatewayScheduler` 内存投影、并发租约（`ConcurrencyLease`）、WaveGuard 群体故障保护、5 态健康 FSM 与分片粘性表（`ShardedStickyTable`）。
   - `core/routing.rs`：纯函数化的候选排序与决策理由生成（`plan_route`）及模型名到上游真名映射键解析（`CooldownKeys`）。
   - `core/upstream/scheduler_bridge.rs`：桥接 `AccountStore` / `UsageRecord` 与 `llm-pool-scheduler` 的快速路径选择、失败上报与结算更新。
   - `core/upstream/rotate.rs` & `route_state.rs`：串联治理层过滤、路由策略快照（退避 / 沉底 / 熔断）、兜底恢复选择与限额事件记账。

3. **统一治理引擎（Governance Engine）**
   - `core/governance/mod.rs`：由 `GovernanceEngine` 统一持有并协调 7 个控制器（`daily_cap`、`share_regulator`、`sleep_shift`、`usage_rhythm`、`account_health`、`model_gate`、`restriction_guard`）。
   - 所有控制器均**不维护模块级静态全局单例**；全局兼容回退仅在 `core/governance/mod.rs` 中保留单个 `GLOBAL` 句柄，由 `ServerState::new_with_port` 统一初始化并通过 `install_global` 注入。
   - `core/governance/kv_cache.rs` 提供共享短 TTL（5 秒）热加载配置缓存 `KvHotConfig<T>` 与确定性 FNV-1a 哈希；`core/beijing.rs` 提供全仓共享的 UTC+8 自然日历算术助手。

4. **上游转发与遥测执行流水线（Upstream Execution Pipeline）**
   - `core/upstream/provider_loop.rs` 作为总协调者，持有单请求跨轮次状态 `QueueState`，将真实执行拆入 4 个子模块：
     - `provider_loop/custom.rs`：自定义 OpenAI 兼容端点转发与轮询出网换出口重试。
     - `provider_loop/stateful.rs`：会话式/有状态适配器的单轮转发及流式生命周期凭证 `attach_slot` / `SlotHoldingStream`。
     - `provider_loop/stateless.rs`：无状态适配器的凭证准备与刷新重试、发送体缓存、本地前置失败顺延、401 刷新重试与故障切换。
     - `provider_loop/response.rs`：成功后的冷却清除 `cap_cleared`、流内拒绝门控（`refusal`）、多协议流翻译及 SSE/非流式聚合出口。
   - `core/upstream/usage.rs` 与子模块（`attempt`、`catpaw_output`、`governance`、`model_key`、`prompt`、`vision`）负责零阻塞旁路统计、逐次尝试明细追记、模型偷换门控判定与 FRT 健康采样。

5. **持久化与依赖倒置边界（Persistence & Observers）**
   - `ServerState`（`server/mod.rs`）显式拥有 `Arc<GovernanceEngine>` 并构造 `UpstreamService::with_governance`。
   - `request_stats`、`core/usage_records`、`core/routing`、`core/account_order`、`core/account_lifecycle`、`core/checkin_schedules` 与 `api/routing_*` 等下层/平级模块**零引入 `core::upstream::*`**：
     - `request_stats` 在结算写盘后通过 `SettledUsageObserver` 通知 `GovernanceEngine::record_settled_usage`（按终端 `request_id` 幂等去重）。
     - `core/usage_records` 在余额查询落库后通过 `RefreshObserver` 通知治理引擎失效/刷新相关保护缓存。

## 3. 单次请求生命周期

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API Handler
    participant S as SchedulerBridge & Rotate
    participant G as GovernanceEngine
    participant L as provider_loop/*
    participant U as Upstream Adapter
    participant DB as RequestStats & Observers

    C->>A: HTTP Request (/v1/*)
    A->>L: forward(ForwardRequest)
    L->>G: drain pending quarantines & cooldowns
    loop Up to MAX_ROUTE_ATTEMPTS
        L->>S: account_admission / try_select_fast / select_target_account_sync
        S->>G: share filter -> daily_cap -> sleep_shift -> usage_rhythm -> rate/urgency
        G-->>S: allowed candidates & route reasons
        S-->>L: RouteTarget
        L->>U: dispatch (custom / stateful / stateless)
        alt TokenExpired / Transient / Quota / Refusal
            L->>S: report_attempt_failure & cooldowns
            L->>G: observe failure health & restriction guard
        else Success response / stream
            L-->>A: ForwardOutcome (Stream / Completion / Native)
        end
    end
    A-->>C: HTTP Response / SSE Stream
    L->>S: SchedulerSettleContext::settle
    A->>DB: record settled request
    DB->>G: SettledUsageObserver callback
```

## 4. 工程健壮性约束

- **Zero-Panic 生产纪律**：workspace 在 release 配置中启用了 `panic = "abort"`。核心转发链（`core/upstream/*`、`core/governance/*`）生产代码中禁止使用 `.unwrap()`、`.expect()` 与 `panic!()`；互斥锁中毒统一采用 `.unwrap_or_else(|e| e.into_inner())` 安全恢复。
- **SQLite WAL 读写分离**：写事务串行通过 `Db::with_mut` 提交；热查询路由（`RequestStats` / 面板查询）通过 `db/read_pool` 只读连接池并发读取，避免统计读操作阻塞写事务与调度核心。
- **确定性重试与尝试链闭环**：每次 `note_attempt_started` 与出口处的 `finish_last_attempt` 严格配对，手动取消与回放阻断优先级高于所有重试和顺延逻辑。
