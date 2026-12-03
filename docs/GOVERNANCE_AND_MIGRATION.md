# 治理引擎配置与旧键兼容迁移指南

`GovernanceEngine`（位于 `desktop-tauri/src-tauri/server/src/server/core/governance/`）统一管理网关的配额、节律、健康与风控策略。配置存储在 SQLite `kv` 表中，支持多实例隔离与短周期热更新。

## 1. 控制器一览

| 模块 | 控制器 | 职责概述 | 数据源 / 触发方式 |
| --- | --- | --- | --- |
| `daily_cap.rs` | `DailyCapController` | 按 UTC+8 自然日（北京时间零点）限制单账号请求次数、总 Token 及净有效 Token，支持软排水与硬刹车 | KV 热配置 + 启动对账 + `SettledUsageObserver` |
| `share_regulator.rs` | `ShareRegulatorController` | 限制目标提供商在滚动时间窗内的全局转发占比（支持多提供商并行窗口与 Sticky 粘性保留） | KV 热配置 + 调度派发窗口计数 |
| `sleep_shift.rs` | `SleepShiftController` | 按 UTC+8 自然日为账号分配确定性夜间/跨时段轮休及日内周期休眠窗口（保证最少在线保留数） | KV 热配置 + 确定性 `fnv1a_64` 哈希排班 |
| `usage_rhythm.rs` | `UsageRhythmController` | 控制全渠道账号级小时软/硬上限、突发-休息周期与最小请求间隔/确定性抖动 | KV 热配置 + 实时派发样本 |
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
| 自然日配额上限 | `accountDailyCap` | `officeaceDailyCap` | `503` / `daily_cap_reached` |
| 滚动窗口份额调控 | `providerShareTarget` | `officeaceShareTarget` | `503` / `"officeace"` 返回 `officeace_share_capped`；其他提供商返回 `provider_share_capped` |
| 账号队列作息轮班 | `accountSleepShift` | 无 | `503` / `sleep_shift_active` |
| 账号使用节律调控 | `accountUsageRhythm` | 无 | `503` / `account_rhythm_paced` |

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
- **实时可观测性**：`GET /api/routing/scheduler` 返回体新增 `governance` 字段，展示各提供商当前 `eligible / awakeActive / dailyCap* / sleepHard / sleepSoft / sleepBreakdown / rhythmHard / rhythmSoft / rhythmBreakdown` 实时人数。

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
