# 治理引擎配置与旧键兼容迁移指南

`GovernanceEngine`（位于 `desktop-tauri/src-tauri/server/src/server/core/governance/`）统一管理网关的配额、节律、健康与风控策略。配置存储在 SQLite `kv` 表中，支持多实例隔离与短周期热更新。

## 1. 控制器一览

| 模块 | 控制器 | 职责概述 | 数据源 / 触发方式 |
| --- | --- | --- | --- |
| `channel_routing.rs` | `ChannelRoutingController` | 规则化多渠道路由（`exact`/`prefix`/`glob`/`default` 模型匹配 + Priority Tier 严格主备 + 同 Tier Smooth WRR 加权两级选路 + 可选 `upstreamModel` 重写与 `LowCache` 豁免） | KV 热配置 (`channelRouting`) + `GET/PUT /api/routing/channels` |
| `daily_cap.rs` | `DailyCapController` | 按 UTC+8 自然日（北京时间零点）限制单账号请求次数、总 Token 及净有效 Token，支持软排水与硬刹车 | KV 热配置 + 启动对账 + `SettledUsageObserver` |
| `share_regulator.rs` | `ShareRegulatorController` | 限制目标提供商在滚动时间窗内的全局转发占比（支持多提供商并行窗口与 Sticky 粘性保留） | KV 热配置 + 调度派发窗口计数 |
| `sleep_shift.rs` | `SleepShiftController` | 按 UTC+8 自然日为账号分配确定性夜间/跨时段轮休及日内周期休眠窗口（保证最少在线保留数） | KV 热配置 + 确定性 `fnv1a_64` 哈希排班 |
| `usage_rhythm.rs` | `UsageRhythmController` | 控制全渠道账号级小时软/硬上限、突发-休息周期与最小请求间隔/确定性抖动 | KV 热配置 + 实时派发样本 |
| `pool_tiers.rs` | `AccountPoolTiersController` | 同渠道高积分/优质出口子池隔离（`PremiumActive` → `PremiumDraining` 软退池 → `Standard` 三态迟滞）、Key 级 `accountPool` 路由与同渠道不粘连溢出 | KV 热配置 (`accountPoolTiers`) + 运行态快照 (`accountPoolTiersState`) + 余额/代理快照 |
| `account_health.rs` | `AccountHealthController` | 追踪首响时长（p95 FRT）与无首响比例，支持指数升级冷却、分钟级速率封顶（若 `accountUsageRhythm` 已配置该提供商则自动让权避免双重限速）与账号到期紧迫度排序 | `RequestTelemetry` 样本 + `UsageRecord` |
| `model_gate.rs` | `ModelGateController` | 比对上游实际返回 `model` 与请求 `wire_model`，拦截模型偷换并按滚动窗口自动停用隔离 | `RequestTelemetry::check_response_model` |
| `restriction_guard.rs` | `RestrictionGuardController` | 针对受限签名的多维保护（受限错误休息、探针、余额新鲜度与多模型广度）；当 `accountUsageRhythm` / `providerShareTarget` 已覆盖目标提供商时自动让权常规节律与常态份额门控，仅保留受限隔离与异常缩窄保护 | `RequestTelemetry` + 调度准入检查 |

## 2. KV 热更新机制与旧键兼容性

动态治理策略由共享泛型组件 `KvHotConfig<T>`（`core/governance/kv_cache.rs`）加载：

1. **热刷新周期**：默认 `DEFAULT_KV_REFRESH_INTERVAL_MS = 5_000`（5 秒），超时后按 FNV-1a 哈希比较内容是否变更，无变更时不重解析。
2. **保留键保护**：`RESERVED_KV_KEYS`（`db/schema.rs`）注册了所有系统治理键（包括主配置键与旧兼容键），防止普通系统配置读写误删/覆写治理策略。
3. **主配置键优先 + 旧键自动回退**：
   - 当**主键**与**旧键**在 `kv` 表中**均未配置**或为空：对应治理功能保持关闭（零开销短路）。
   - 当仅存在**旧键**时：自动读取旧键并生效，保证历史生产库零配置升级。
   - 当**主键**（非空 JSON 文本）与**旧键**同时存在时：始终以**主键**为准。

### KV 键名与 HTTP 拒绝错误码对照表

| 治理策略 | 推荐主键（Primary Key） | 兼容旧键（Legacy Alias） | 触发全拦截时的 HTTP 状态 / 错误码 |
| --- | --- | --- | --- |
| 规则化多渠道路由 | `channelRouting` | 无 | `503` / `channel_route_empty`（仅当命中规则内无任何可用提供商时） |
| 自然日配额上限 | `accountDailyCap` | `officeaceDailyCap` | `503` / `daily_cap_reached` |
| 滚动窗口份额调控 | `providerShareTarget` | `officeaceShareTarget` | `503` / `"officeace"` 返回 `officeace_share_capped`；其他提供商返回 `provider_share_capped` |
| 账号队列作息轮班 | `accountSleepShift` | 无 | `503` / `sleep_shift_active` |
| 账号使用节律调控 | `accountUsageRhythm` | 无 | `503` / `account_rhythm_paced` |
| 同渠道账号子池分层 | `accountPoolTiers` | 无 | `503` / `account_pool_empty`（或溢出开启且标准池也满时 `account_busy`） |

> 说明：针对 `"officeace"` 提供商的份额拦截仍保持历史错误码 `"officeace_share_capped"`，以兼容既有的前端与监控告警规则；新增其他提供商时则统一返回 `"provider_share_capped"`。

## 3. 配置格式参考

以下 JSON 字段名均与对应控制器解析器保持严格一致。

### 3.1 自然日上限：`accountDailyCap`（兼容 `officeaceDailyCap`）

支持按提供商分别配置请求数、总 Token 与净有效 Token（`max(0, prompt_tokens - cache_read_tokens) + completion_tokens`），并支持区分未订阅队列（`unsubscribed*`）及双阶段软排水（`softDrain` + `*Hard`）：

```json
{
  "officeace": {
    "default": 200,
    "unsubscribed": 60,
    "maxDailyTokens": 5000000,
    "maxDailyEffectiveTokens": 1600000,
    "softDrain": true,
    "defaultHard": 260,
    "unsubscribedHard": 90,
    "hardMaxDailyEffectiveTokens": 2000000
  }
}
```

- 为兼容历史极简写法，向 `kv.value` 直接写入整数或数字字符串（例如 `"100"`）等价于配置 `"officeace": { "default": 100 }`。
- 常用别名字段：`requests`（等价 `default`）、`tokens`（等价 `maxDailyTokens`）、`effectiveTokens`（等价 `maxDailyEffectiveTokens`）。

### 3.2 滚动份额调控：`providerShareTarget`（兼容 `officeaceShareTarget`）

支持在顶层或 `providers` 下为多个提供商独立设置滚动时间窗及模型级最大占比百分比（`0` 表示包括冷启动在内彻底封顶，`< 100` 表示限制占比，`>= 100` 表示不限制）：

```json
{
  "enabled": true,
  "windowMinutes": 15,
  "preserveSticky": true,
  "providers": {
    "officeace": {
      "windowMinutes": 15,
      "preserveSticky": true,
      "default": 90,
      "models": {
        "glm-5.3": 85,
        "kimi-k3": 100
      }
    }
  }
}
```

- 时间窗口支持 `windowMinutes` 或 `windowSeconds`（各自截断约束在内部最小/最大范围之内）。
- `preserveSticky`（兼容别名 `softDrain`）开启后，当触发封顶时仅拦截新会话冷启动，已存在 Sticky 粘性的老会话继续放行直至过期或切换。
- `allowFallbackWhenStarved`（兼容别名 `failOpenOnStarvation`，默认 `false`）：支持顶层默认值与单提供商覆盖；设为 `true` 时，正常情况下仍严格执行滚动占比拦截，但当所有未被份额拦截的备选渠道均不可用（如日上限耗尽、冷却、熔断、并发槽占满或粘性目标失效）时，自动临时放行被份额拦截且满足请求体体积限制的渠道以保生产流量（每 30 秒节流打印一条 `[ShareRegulator]` 放行日志）；默认 `false` 保持零静默回退契约。
- 支持可选的按北京时间（UTC+8）分时段份额覆盖数组 `schedule`（别名 `bjHourWindows`），每项含 `startBjHour`（`0..=23`）、`endBjHour`（`0..=24`，支持跨零点如 `22..6`）以及 `default` / `models`；匹配时优先覆盖基础份额（`>= 100` 表示该时段临时不封顶），典型用途为凌晨压低主力渠道占比留存日上限、白天/晚高峰放开承接主力。
- 旧键 `officeaceShareTarget` 默认映射至单提供商 `"officeace"` 的扁平结构。

### 3.3 睡眠轮班：`accountSleepShift`

```json
{
  "enabled": true,
  "providers": {
    "officeace": {
      "enabled": true,
      "sleepHours": 8,
      "sleepDurationJitterMinutes": 90,
      "windowStartBjHour": 0,
      "windowSpanHours": 11,
      "minActiveAccounts": 120,
      "dutyCycleMinutes": 240,
      "restMinutes": 75,
      "offDaysPerWeek": 1,
      "weekendOffBias": true,
      "hardCut": false,
      "softDrainGraceMinutes": 15,
      "alignBackgroundTasks": true,
      "skipOffDayCheckin": false
    }
  }
}
```

- **防固定失眠群**：触发 `minActiveAccounts` 保底唤醒时，按「整日休假 > 夜间睡眠 > 日内小憩」分级，并在同级内按 `hash(account_id, shift_day)` 逐日轮换夜班保底池（不再固定唤醒最早入睡的那一批账号）。
- **有界软排水**：`hardCut: false` 时，账号进入休眠后的前 `softDrainGraceMinutes`（默认 `15` 分钟，设为 `0` 表示兼容旧版无限软排水）允许已有 Sticky 会话收尾（且不顺延滑动 TTL），超时自动升格为硬切迁移。
- **后台静默对齐**：`alignBackgroundTasks` 默认 `true`，休眠期间自动跳过周期余额查询，并将落在夜间睡眠窗口内的自动签到推迟至账号各自醒来后的自然时段；开启 `skipOffDayCheckin: true` 后，整日休假号当天也跳过自动签到。

### 3.4 拟人化使用节律：`accountUsageRhythm`

```json
{
  "enabled": true,
  "providers": {
    "officeace": {
      "enabled": true,
      "maxPerHour": 40,
      "unsubscribedMaxPerHour": 35,
      "hardMaxPerHour": 70,
      "unsubscribedHardMaxPerHour": 60,
      "burstMinutes": 25,
      "restMinutes": 15,
      "maxActiveSpanMinutes": 180,
      "fatigueRestMinutes": 120,
      "minIntervalMs": 1500,
      "jitterMaxMs": 3000,
      "minActiveAccounts": 40,
      "hardCut": false,
      "softDrainGraceMinutes": 5
    }
  }
}
```

- **疲劳长休眠**：配置 `maxActiveSpanMinutes` 与 `fatigueRestMinutes` 后，单号连续活跃跨度达标即进入长休眠（±20% 抖动），并在 `kv.accountUsageRhythmState`（保留键）中每 60 秒节流持久化，发版重启不丢失休息/疲劳态。
- **有界休息窗**：`hardCut: false` 时，`Resting` / `FatigueResting` 在 `softDrainGraceMinutes`（默认 `5` 分钟，上限不超过本轮休息时长的一半；设为 `0` 回退旧版）之后自动升格为硬切，防止长 Sticky 击穿休息窗。
- **实时可观测性**：`GET /api/routing/scheduler` 返回体新增 `governance` 字段，展示各提供商当前真实可转发母池 `eligible`（已剔除被限制器拦截、凭证失效与账号级冷却的空壳号，另在 `ineligibleExcluded` 单独展示剔除数）及 `awakeActive / dailyCap* / sleepHard / sleepSoft / sleepBreakdown / rhythmHard / rhythmSoft / rhythmBreakdown` 实时人数。

### 3.5 规则化多渠道路由：`channelRouting`（与管理 API）

支持按请求模型进行 `exact` > `prefix` > `glob`（`*`/`?`）> `default` 优先级匹配（同级按字面长度降序 → `priority` 升序 → 声明顺序决胜），并在 `llm-pool-scheduler` 内原生执行 **Tier 间严格主备 + 同 Tier 内两级 Smooth WRR 加权选路**（比例严格按配置 `weight` 分配，与各渠道账号数量解耦，且保留粘性会话直通）：

```json
{
  "enabled": true,
  "rules": [
    {
      "id": "glm-5-family",
      "name": "GLM-5 系列优先 AutoClaw 与 CodeArts 7:3，OfficeAce 兜底",
      "enabled": true,
      "matchType": "prefix",
      "pattern": "glm-5",
      "priority": 10,
      "ignoreLowCache": false,
      "channels": [
        { "provider": "autoclaw", "priority": 0, "weight": 70, "enabled": true },
        { "provider": "codearts", "priority": 0, "weight": 30, "enabled": true },
        { "provider": "officeace", "priority": 1, "weight": 100, "enabled": true }
      ]
    },
    {
      "id": "glm-5.4-exact",
      "name": "GLM-5.4 优先 AutoClaw，兜底映射至 CodeArts glm-5.3",
      "enabled": true,
      "matchType": "exact",
      "pattern": "glm-5.4",
      "priority": 0,
      "channels": [
        { "provider": "autoclaw", "priority": 0, "weight": 100, "enabled": true },
        { "provider": "codearts", "priority": 1, "weight": 100, "enabled": true, "upstreamModel": "glm-5.3" }
      ]
    }
  ]
}
```

- **未显式设置 `upstreamModel` 的渠道**会自动与目录可用集求交（例如前缀规则 `glm-5` 命中 `glm-5.4` 时会自动剔除不提供 `glm-5.4` 的 `codearts`，不会打空）。
- **同 Tier 动态有效权重与饱和快溢（一期）**：当同一 `priority` Tier 内有多个可用渠道时，配置 `weight` 作为基准意向权重（$w_{\text{base}}$），调度器实时按 $w_{\text{eff}} = w_{\text{base}} \times f_{\text{cap}} \times f_{\text{health}}$ 连续平滑调权（含时间无关非对称 EWMA、四波段并发利用率迟滞、自相对可用槽位缩容让权、上升斜率限幅、零空闲槽瞬时旁路清零信用，以及同 Tier 存在健康兄弟渠道时对 `SlowTail`/`LowCache`/`WaveDegraded` 连续衰减而非 0/1 骤切；`GET /api/routing/scheduler` 的 `channel_weights` 与 `GET /api/routing/channels/resolve` 的 `dynamicWeight` 实时透出）。当物理池真正饱和且排队积压或近期持续超时时，`account_admission` 自动将排队上限从配置值（默认 10s）平滑收窄至 `3s / 1.5s / 1.0s`（`pinned` 管理员测试免收窄），加速外层网关向备选通道溢出。
- **显式设置 `upstreamModel` 的渠道**允许跨目录改写模型名，且冷却键（`CooldownKeys`）与出站发送体（`SendBody::wire_model`）保持同源。
- **管理与排障 API**：
  - `GET /api/routing/channels`：查看当前生效配置、`revision` 与可用提供商清单。
  - `PUT /api/routing/channels`：强校验并落盘 `kv.channelRouting`，立即刷新热缓存、重置 Smooth WRR 游标并默认清理受影响模型的旧粘性（可传 `"clearSticky": false` 保留）。
  - `GET /api/routing/channels/resolve?model=glm-5.3`：无副作用预演某模型的命中来源（`channelRouting` / `routingProfile` / `global`）、生效 Tier/Weight、可用账号数与 `ChannelHealth` 状态。
- **内置运维界面与管理 API**：
  - 侧边栏统一入口「转发链路 → 路由」（原生模块 `desktop-tauri/ui/channel-routing.js` + `css/page-channel-routing.css`，零修改压缩包 `islands/ui.js`）按「配什么 → 靠谁扛 → 出了什么事」整合为三个互不重叠的视图：**路由编排**（一键按模型自动建规、主力/备用/兜底档位胶囊与权重滑块、每条承接渠道就地内嵌实时账号/IP/熔断态并可直达该供应商治理、以及「全局策略与默认兜底」直连 `GET/PUT /api/routing`，低频的错误处理/视觉/标题/压缩/虚拟组收敛在左下角按需链接）、**供给与 IP 池**（共享出口代理池批量粘贴导入/测速/Clash 同步与全局分摊 `POST /api/proxies/pool/distribute`，以及按供应商聚合的单页治理视图：该渠道 `providers[].proxy_groups` 出口分布 + 锁定该渠道的一键分摊 + 折叠四件套防封治理 `GET /api/governance` / `PUT /api/governance/{key}` 0ms 热生效）、**排障 & 回放**（实时 Dry-Run 试算、`Provider × Model` 熔断与缓存遥测探针、以及无缝内嵌的历史请求回放）。
- **未命中规则时的回退**：自动按模型独立配置 `routingProfiles.models[model].providers` 的顺序在调度器内赋值 `priority_tier`（不再退回账号表全局优先级）；仅继承全局路由时沿用账号表全局顺序。

### 3.6 同渠道账号子池分层：`accountPoolTiers`

用于将单个提供商（例如 `raccoon`）拆分为高积分/高缓存专属子池（如 `premium` 承接高价位分组）与标准池（既有 Key 缺省走 `standard`，零存量迁移成本）：

```json
{
  "enabled": true,
  "providers": {
    "raccoon": {
      "enabled": true,
      "poolId": "premium",
      "exitCredits": 2000,
      "reentryCredits": 7500,
      "drainGraceMinutes": 20,
      "maxPremiumAccounts": 40,
      "allowOverflow": true,
      "overflowMinCredits": 500,
      "standardStarvationFallback": false,
      "excludeProxyGroups": ["linode-singapore", "linode-tokyo"]
    }
  }
}
```

- **三态平滑退池**：余额 `>= reentryCredits` 且不在 `excludeProxyGroups` 的健康号晋升为 `PremiumActive`（受 `maxPremiumAccounts` 上限约束，按余量降序补位）；余额跌破 `exitCredits` 时进入 `PremiumDraining`（对 `premium` Key 进入 `soft_drain_ids`“止新不断老”，既有粘性会话继续命中缓存最长 `drainGraceMinutes` 分钟；对 `standard` Key 仍硬隔离）；宽限期满或余量归零后释放回 `Standard`，须重新达到 `reentryCredits` 才可再次晋升（防边界抖动）。
- **Key 绑定与溢出防粘连**：网关 Key 通过 `accountPool: "premium"` 绑定子池（`""` / `"standard"` 默认标准池，`"all"` 旁路分池）；粘性键按 `pool:{pool}\0{conv_key}` 命名空间隔离；当 `premium` 主池饱和或暂空且 `allowOverflow: true` 时，自动溢出到标准池（优先余量 `>= overflowMinCredits`）并强制抑制粘性写回，下一轮主池有空槽时自动回归高优子池。
- **热生效与状态持久化**：支持 `GET /api/governance`、`PUT /api/governance/accountPoolTiers` 0ms 热生效；成员与退池时间戳每 60 秒节流持久化至 `kv.accountPoolTiersState`，并在 `GET /api/routing/scheduler` 的 `governance.providers.<provider>.poolTier` 透出实时计数与溢出次数。

## 4. 生产库零停机迁移步骤

如果既有生产库仍在使用 `officeaceDailyCap` 或 `officeaceShareTarget`，无需停服即可平滑迁移至新键名：

1. **写入新主键**（示例以 SQLite `kv` 表为目标）：
   ```sql
   INSERT INTO kv (key, value)
   SELECT 'accountDailyCap', value FROM kv WHERE key = 'officeaceDailyCap'
   ON CONFLICT(key) DO UPDATE SET value = excluded.value;

   INSERT INTO kv (key, value)
   SELECT 'providerShareTarget', value FROM kv WHERE key = 'officeaceShareTarget'
   ON CONFLICT(key) DO UPDATE SET value = excluded.value;
   ```
2. **等待热加载生效**：最多 5 秒后，`KvHotConfig` 自动切换为优先读取 `accountDailyCap` / `providerShareTarget`。
3. **验证与收尾**：确认运行日志及 `/api/routing/queue` 输出行为符合预期后，再决定保留兼容旧键或执行删除：
   ```sql
   DELETE FROM kv WHERE key IN ('officeaceDailyCap', 'officeaceShareTarget');
   ```

## 5. New API 对外发布与分层同步（`kv.newApiSync`）

- **定位**：零魔改 New API 官方镜像，通过标准管理 API（`/api/channel/`、`/api/option/`、`/api/status`）把 Agent2API 内部的号池/中转渠道按 Sub2API 风格的「品牌 × 分组」对外上架到 New API。
- **凭据安全**：配置持久化在保留键 `kv.newApiSync`（不参与普通配置全量覆写、不进入云同步快照），`adminToken` 落库采用 `crypto::seal(..., SecretScope::Accounts)`（AES-256-GCM）加密，管理接口永不回传明文。
- **同模型多定价分组隔离**：
  - 每个发布档位自动绑定或创建一把仅放行该档位 `providers` 的专属受限网关 Key（`allowed_providers`），因此 New API 侧的 `claude-official` 与 `claude-budget` 均可暴露标准模型名而无需模型前缀改写，且受限 Key 天然无法访问 Agent2API 管理接口。
  - `provider_loop.rs` 已修正 `KeyScope` 与全局 `channelRouting` 的交集语义：有交集时保留 `channelRouting` 的 Tier/SWRR 权重；无交集时回退至 `available ∩ KeyScope` 而不误报 404。
- **非破坏式同步与旧渠道收敛**：
  - 管理端点：`GET/PUT /api/new-api/config`、`POST /api/new-api/test`、`POST /api/new-api/diff`、`POST /api/new-api/apply`、`POST /api/new-api/channels/toggle`。
  - `GroupRatio` 与 `UserUsableGroups` 仅对托管分组键做增量合并，自动保留 New API 既有外部渠道分组（例如视频/绘图专线）。
  - 侧边栏入口「转发链路 → 对外发布」（`desktop-tauri/ui/new-api-sync.js` + `css/page-new-api-sync.css`）提供「品牌与分组 / 差异预览 & 同步 / 连接与旧渠道」三视图，支持对指向同一 Agent2API 的未托管旧渠道一键停用/恢复（不删除）。

## 6. 零中断蓝绿发布与同库防抢写机制

共享单文件 SQLite（WAL 模式）下，如果直接做传统蓝绿双活会同时触发两个风险：① 旧槽 `docker stop` 直接截断在途 SSE 流；② 新旧容器同时运行后台凭证刷新/签到/余额查询导致单次 `refresh_token` 抢写（2026-11-16 事故根因）。本仓提供三件套实现**零丢包、零抢写、可秒级回滚**的蓝绿切换：

1. **新槽延迟后台写者（`AGENT2API_BG_DELAY_SECS`）**：
   - 与 `AGENT2API_STANDBY=1`（完全不启插件宿主、不能承接 `/v1/*`）不同，配置 `AGENT2API_BG_DELAY_SECS=240` 时新槽**立即启动 HTTP 路由与 WASM/脚本插件宿主**（数秒内即可正常响应 `/health`、`/api/plugins/startup`、`/v1/models` 与 `/v1/*` 流量），但将全部后台写者（`auto_checkin`、`scheduled_tasks`、`upstream_versions`、`growth_scheduler`、`usage_query`、`plugin_host::wasm::tasks`、`plugin_host::catalog`、`update::refresh_policy`、`cloud_sync::auto_sync`、`new_api_sync::spawn_peak_scheduler`、历史统计整理与僵尸行清扫）统一推迟至延迟期满或显式放行后再启动。
2. **双向排空控制面（`POST /api/routing/drain` + `GET /api/routing/scheduler` `lifecycle` 字段）**：
   - 切流前向旧槽发送 `{"draining": true}`：旧槽立刻暂停新启任何后台写者并停止 `auto_checkin`，但所有在途 `/v1/*` 流式请求继续自然完成；
   - 旧槽 `total_inflight` 归零并执行 `docker stop -t 60` 确认完全退出后，向新槽发送 `{"releaseBgDelay": true}` 提前解除后台延迟（即使脚本中途中断，只要满足 `drain_timeout + stop_timeout < AGENT2API_BG_DELAY_SECS`，定时器本身也能兜底保证新旧后台零重叠）。
3. **标准自动化脚本（`scripts/blue-green-deploy.sh`）**：
   - 配合本机 Nginx 统一入口（`127.0.0.1:3140` 与管理面板共同 `proxy_pass http://a2a_active;`，动态 `include /etc/nginx/conf.d/a2a-active-upstream.inc` 在 `3142` Blue / `3143` Green 间原子切换）；
   - 执行流程：拉起空闲槽 → 四层就绪校验（容器存活 + `/health` + `/api/plugins/startup` 全部插件 `booting=false` 且就绪包数不回退 + `/v1/models`）→ 旧槽进入 `draining` → 原子改写 upstream + `nginx -t && nginx -s reload` → 轮询旧槽 `total_inflight == 0` → `docker stop -t 60` 保留旧槽用于 `--rollback` → 放行新槽后台写者。
