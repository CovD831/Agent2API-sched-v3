//! 全渠道单号拟人化使用节律控制器（Account Usage Rhythm，`kv` 门控、默认关闭）。
//!
//! ── 解决什么问题 ─────────────────────────────────────────────
//! 仅靠并发上限 `maxConcurrent` 和夜间长睡眠仍会让单个活跃账号在白天连续数小时
//! 保持高频调用（实测 `officeace`、`loomy`、`autoclaw` 单号小时峰值 140~200 次）。
//! 本模块把原本仅针对小浣熊的节律整形泛化为全渠道可热配的 `kv.accountUsageRhythm`：
//!   1. **滑动 60 分钟请求天花板**（`maxPerHour` + 可选无余额读数群体 `unsubscribedMaxPerHour`）：
//!      把单日配额摊平到全天多时段，杜绝一两小时烧光一天额度。
//!   2. **爆发-休息工作节律**（`burstMinutes` / `restMinutes` + 按号按轮次确定性 ±20% 抖动）：
//!      单号连续活跃约 `burstMinutes` 后自动休息 `restMinutes`，防止整齐划一的脉冲。
//!   3. **最小请求间隔 + 确定性抖动**（`minIntervalMs` + `jitterMaxMs`）：
//!      抹平同一账号毫秒级背靠背连击，与 `llm-pool-scheduler` IP 维度分散形成互补。
//!   4. **`minActiveAccounts` 安全底线**：
//!      薄池接近底线时优先唤醒“仅差几毫秒间距/刚快休完”的账号，保住小时天花板、绝不误饿死薄池。
//!
//! ── 运行时纪律 ───────────────────────────────────────────────
//! - 默认关闭（`kv.accountUsageRhythm` 缺失或 `enabled != true` 时为零分配/零锁短路）。
//! - 通过 `5s` 短 TTL 缓存热读 `kv` 表，运维修改阈值无需重启；键已登记 `RESERVED_KV_KEYS`。
//! - 预排除只发生在选路前（`scheduler_bridge` 并入 `route_excluded_ids` & `rotate` 候选过滤），
//!   不向 `llm-pool-scheduler` 伪造 `RateLimited` feedback，避免双重处罚。

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Mutex, OnceLock};

use serde_json::Value;

use crate::server::core::account_store::RoutingSnapshot;
use crate::server::core::{routing, routing_groups};
use crate::server::db::Db;
use crate::server::errors::GatewayError;
use crate::server::logging;

/// `kv` 表键名（已登记进 `db::schema::RESERVED_KV_KEYS`，防配置写回误删）。
pub const KEY_ACCOUNT_USAGE_RHYTHM: &str = "accountUsageRhythm";

const KV_REFRESH_INTERVAL_MS: i64 = 5_000;
const LOG_THROTTLE_MS: i64 = 60_000;
const HOUR_MS: i64 = 3_600_000;
const STATE_IDLE_PRUNE_MS: i64 = 2 * HOUR_MS;
const STATE_PRUNE_TRIGGER_LEN: usize = 4_096;
const MAX_INTERVAL_MS: i64 = 600_000;
const MAX_CYCLE_MINUTES: u32 = 240;

/// 单个提供商的使用节律规则。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProviderRhythmRule {
    pub enabled: bool,
    /// 滚动 60 分钟单号派发软上限（`0` = 不限；软排水止新不断老）。
    pub max_per_hour: u32,
    /// 无余额读数群体（如果办 bug/unsubscribed 号）的小时软上限（`0` = 回落 `max_per_hour`）。
    pub unsubscribed_max_per_hour: u32,
    /// 滚动 60 分钟单号失控硬上限（连 Sticky 也强制迁移；`0` 且软上限 > 0 时默认软上限 × 2）。
    pub hard_max_per_hour: u32,
    /// 无余额读数群体失控硬上限（`0` 且软上限 > 0 时默认 `unsubscribed_max_per_hour × 2`）。
    pub unsubscribed_hard_max_per_hour: u32,
    /// 爆发窗基准分钟数（需与 `rest_minutes` 同时 > 0 生效）。
    pub burst_minutes: u32,
    /// 爆发窗结束后的强制休息基准分钟数（实际按号按轮次 ±20% 抖动）。
    pub rest_minutes: u32,
    /// 同账号连续两次派发的最小间隔基数（毫秒，`0` = 不限）。
    pub min_interval_ms: i64,
    /// 同账号派发间隔的确定性抖动上限（毫秒，`[0, jitter_max_ms)`）。
    pub jitter_max_ms: i64,
    /// 至少保留这么多同池清醒可用账号（安全底线，`0` = 严格执行）。
    pub min_active_accounts: usize,
    /// true = 硬切断模式（连休息窗/间距/软上限也强迁 Sticky）；false（默认）= 仅失控硬上限强迁。
    pub hard_cut: bool,
}

impl ProviderRhythmRule {
    pub fn is_effective(&self) -> bool {
        self.enabled
            && (self.max_per_hour > 0
                || self.unsubscribed_max_per_hour > 0
                || self.hard_max_per_hour > 0
                || self.unsubscribed_hard_max_per_hour > 0
                || (self.burst_minutes > 0 && self.rest_minutes > 0)
                || self.min_interval_ms > 0
                || self.jitter_max_ms > 0)
    }

    pub fn uses_unsubscribed(&self) -> bool {
        self.unsubscribed_max_per_hour > 0 || self.unsubscribed_hard_max_per_hour > 0
    }

    pub fn effective_hourly_limit(&self, is_unsubscribed: bool) -> u32 {
        if is_unsubscribed && self.unsubscribed_max_per_hour > 0 {
            self.unsubscribed_max_per_hour
        } else {
            self.max_per_hour
        }
    }

    pub fn effective_hard_hourly_limit(&self, is_unsubscribed: bool) -> u32 {
        let soft = self.effective_hourly_limit(is_unsubscribed);
        let explicit = if is_unsubscribed
            && (self.unsubscribed_max_per_hour > 0 || self.unsubscribed_hard_max_per_hour > 0)
        {
            self.unsubscribed_hard_max_per_hour
        } else {
            self.hard_max_per_hour
        };
        if explicit > 0 {
            explicit.max(soft)
        } else if soft > 0 {
            soft.saturating_mul(2)
        } else {
            0
        }
    }

    pub fn cycle_enabled(&self) -> bool {
        self.burst_minutes > 0 && self.rest_minutes > 0
    }
}

/// 解析后的全量节律配置（默认 `enabled: false` = 零行为变更）。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RhythmConfig {
    pub enabled: bool,
    pub providers: HashMap<String, ProviderRhythmRule>,
}

impl RhythmConfig {
    pub fn parse_kv_value(raw: Option<&str>) -> Self {
        let Some(text) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Self::default();
        };
        let Ok(value) = serde_json::from_str::<Value>(text) else {
            return Self::default();
        };
        Self::from_json(&value)
    }

    pub fn from_json(value: &Value) -> Self {
        let Some(root) = value.as_object() else {
            return Self::default();
        };
        if root.get("enabled").and_then(Value::as_bool) != Some(true) {
            return Self::default();
        }
        let Some(raw_providers) = root.get("providers").and_then(Value::as_object) else {
            return Self::default();
        };
        let mut providers = HashMap::new();
        for (provider, raw_rule) in raw_providers {
            let key = provider.trim().to_ascii_lowercase();
            if key.is_empty() {
                continue;
            }
            let Some(obj) = raw_rule.as_object() else {
                continue;
            };
            let enabled = obj
                .get("enabled")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            if !enabled {
                continue;
            }
            let max_per_hour = parse_u64(obj.get("maxPerHour"))
                .unwrap_or(0)
                .min(100_000) as u32;
            let unsubscribed_max_per_hour = parse_u64(
                obj.get("unsubscribedMaxPerHour")
                    .or_else(|| obj.get("unsubscribed")),
            )
            .unwrap_or(0)
            .min(100_000) as u32;
            let hard_max_per_hour = parse_u64(obj.get("hardMaxPerHour"))
                .unwrap_or(0)
                .min(200_000) as u32;
            let unsubscribed_hard_max_per_hour = parse_u64(obj.get("unsubscribedHardMaxPerHour"))
                .unwrap_or(0)
                .min(200_000) as u32;
            let raw_burst = parse_u64(obj.get("burstMinutes"))
                .unwrap_or(0)
                .min(u64::from(MAX_CYCLE_MINUTES)) as u32;
            let raw_rest = parse_u64(obj.get("restMinutes"))
                .unwrap_or(0)
                .min(u64::from(MAX_CYCLE_MINUTES)) as u32;
            let (burst_minutes, rest_minutes) = if raw_burst > 0 && raw_rest > 0 {
                (raw_burst, raw_rest)
            } else {
                (0, 0)
            };
            let min_interval_ms = parse_u64(obj.get("minIntervalMs"))
                .unwrap_or(0)
                .min(MAX_INTERVAL_MS as u64) as i64;
            let jitter_max_ms = parse_u64(obj.get("jitterMaxMs"))
                .unwrap_or(0)
                .min(MAX_INTERVAL_MS as u64) as i64;
            let min_active_accounts = parse_u64(obj.get("minActiveAccounts")).unwrap_or(0) as usize;
            let hard_cut = obj
                .get("hardCut")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let rule = ProviderRhythmRule {
                enabled,
                max_per_hour,
                unsubscribed_max_per_hour,
                hard_max_per_hour,
                unsubscribed_hard_max_per_hour,
                burst_minutes,
                rest_minutes,
                min_interval_ms,
                jitter_max_ms,
                min_active_accounts,
                hard_cut,
            };
            if rule.is_effective() {
                providers.insert(key, rule);
            }
        }
        Self {
            enabled: !providers.is_empty(),
            providers,
        }
    }

    pub fn is_active(&self) -> bool {
        self.enabled && !self.providers.is_empty()
    }

    pub fn rule_for(&self, provider: &str) -> Option<&ProviderRhythmRule> {
        if !self.is_active() {
            return None;
        }
        let key = provider.trim().to_ascii_lowercase();
        self.providers.get(&key).filter(|r| r.is_effective())
    }
}

fn parse_u64(value: Option<&Value>) -> Option<u64> {
    let v = value?;
    match v {
        Value::Number(n) => n.as_u64(),
        Value::String(s) => s.trim().parse::<u64>().ok(),
        _ => None,
    }
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

/// 按 `(account_id, cycle_index)` 生成确定性 `±20%` 周期抖动时长（毫秒）。
fn jittered_duration_ms(base_minutes: u32, account_id: &str, cycle_index: u64, salt: u64) -> i64 {
    let base_ms = i64::from(base_minutes).saturating_mul(60_000);
    if base_ms <= 0 {
        return 0;
    }
    let mut hash = fnv1a_64(account_id.as_bytes()) ^ salt;
    hash ^= cycle_index.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    hash = hash.wrapping_mul(0x2545_f491_4f6c_dd1d);
    let permille = 800i64 + (hash % 401) as i64;
    (base_ms.saturating_mul(permille)) / 1000
}

fn dispatch_jitter_ms(account_id: &str, dispatch_seq: u64, jitter_max_ms: i64) -> i64 {
    if jitter_max_ms <= 0 {
        return 0;
    }
    let mut hash = fnv1a_64(account_id.as_bytes());
    hash ^= dispatch_seq.wrapping_mul(0x2545_f491_4f6c_dd1d);
    hash = hash.wrapping_mul(0x0100_0000_01b3);
    (hash % (jitter_max_ms as u64)) as i64
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Burst,
    Rest,
}

#[derive(Clone, Debug)]
struct AccountRhythmState {
    phase: Phase,
    burst_started_ms: i64,
    burst_duration_ms: i64,
    rest_until_ms: i64,
    dispatches_in_burst: u32,
    cycle_index: u64,
    hour_log: VecDeque<i64>,
    last_dispatch_ms: i64,
    dispatch_seq: u64,
}

impl Default for AccountRhythmState {
    fn default() -> Self {
        Self {
            phase: Phase::Burst,
            burst_started_ms: 0,
            burst_duration_ms: 0,
            rest_until_ms: 0,
            dispatches_in_burst: 0,
            cycle_index: 0,
            hour_log: VecDeque::new(),
            last_dispatch_ms: 0,
            dispatch_seq: 0,
        }
    }
}

/// 节律拦截原因（同时决定薄池触发 `minActiveAccounts` 底线时的释放先后顺序）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RhythmBlock {
    HardCeilingReached { in_hour: u32, limit: u32 },
    CeilingReached { in_hour: u32, limit: u32 },
    Resting { remaining_ms: i64 },
    TooSoon { wait_ms: i64 },
}

impl RhythmBlock {
    /// 数值越大越优先继续拦截；触发底线时从尾端依次唤醒。
    fn severity_key(self) -> (u8, i64, i64) {
        match self {
            RhythmBlock::HardCeilingReached { in_hour, limit } => (
                3,
                i64::from(in_hour.saturating_sub(limit)),
                i64::from(in_hour),
            ),
            RhythmBlock::CeilingReached { in_hour, limit } => (
                2,
                i64::from(in_hour.saturating_sub(limit)),
                i64::from(in_hour),
            ),
            RhythmBlock::Resting { remaining_ms } => (1, remaining_ms, 0),
            RhythmBlock::TooSoon { wait_ms } => (0, wait_ms, 0),
        }
    }

    fn is_hard(self, rule: &ProviderRhythmRule) -> bool {
        rule.hard_cut || matches!(self, RhythmBlock::HardCeilingReached { .. })
    }
}

impl AccountRhythmState {
    fn prune_hour(&mut self, now_ms: i64) {
        let cutoff = now_ms.saturating_sub(HOUR_MS);
        while self.hour_log.front().is_some_and(|&ts| ts <= cutoff) {
            self.hour_log.pop_front();
        }
    }

    fn effective_rest_remaining_ms(
        &self,
        rule: &ProviderRhythmRule,
        account_id: &str,
        now_ms: i64,
    ) -> i64 {
        if !rule.cycle_enabled() {
            return 0;
        }
        match self.phase {
            Phase::Rest => self.rest_until_ms.saturating_sub(now_ms).max(0),
            Phase::Burst => {
                if self.dispatches_in_burst == 0 || self.burst_started_ms <= 0 {
                    return 0;
                }
                let burst_dur = if self.burst_duration_ms > 0 {
                    self.burst_duration_ms
                } else {
                    i64::from(rule.burst_minutes).saturating_mul(60_000)
                };
                let burst_end = self.burst_started_ms.saturating_add(burst_dur);
                if now_ms < burst_end {
                    return 0;
                }
                let rest_dur = jittered_duration_ms(
                    rule.rest_minutes,
                    account_id,
                    self.cycle_index,
                    0x5245_5354,
                );
                let rest_end = burst_end.saturating_add(rest_dur);
                if now_ms < rest_end {
                    rest_end.saturating_sub(now_ms)
                } else {
                    0
                }
            }
        }
    }

    /// 只读零副作用评估当前账号是否应被节律避让。
    fn evaluate_block(
        &self,
        rule: &ProviderRhythmRule,
        account_id: &str,
        is_unsubscribed: bool,
        now_ms: i64,
    ) -> Option<RhythmBlock> {
        let limit = rule.effective_hourly_limit(is_unsubscribed);
        let hard_limit = rule.effective_hard_hourly_limit(is_unsubscribed);
        if limit > 0 || hard_limit > 0 {
            let cutoff = now_ms.saturating_sub(HOUR_MS);
            let in_hour = self.hour_log.iter().filter(|&&ts| ts > cutoff).count() as u32;
            if hard_limit > 0 && in_hour >= hard_limit {
                return Some(RhythmBlock::HardCeilingReached {
                    in_hour,
                    limit: hard_limit,
                });
            }
            if limit > 0 && in_hour >= limit {
                return Some(RhythmBlock::CeilingReached { in_hour, limit });
            }
        }

        let rest_rem = self.effective_rest_remaining_ms(rule, account_id, now_ms);
        if rest_rem > 0 {
            return Some(RhythmBlock::Resting {
                remaining_ms: rest_rem,
            });
        }

        if (rule.min_interval_ms > 0 || rule.jitter_max_ms > 0) && self.last_dispatch_ms > 0 {
            let jitter = dispatch_jitter_ms(account_id, self.dispatch_seq, rule.jitter_max_ms);
            let gap = rule.min_interval_ms.saturating_add(jitter);
            let earliest = self.last_dispatch_ms.saturating_add(gap);
            if now_ms < earliest {
                return Some(RhythmBlock::TooSoon {
                    wait_ms: earliest.saturating_sub(now_ms),
                });
            }
        }

        None
    }

    /// 真正向该账号发起一次请求时记账，并按需要推进爆发/休息相位。
    fn record_dispatch(&mut self, rule: &ProviderRhythmRule, account_id: &str, now_ms: i64) {
        self.prune_hour(now_ms);
        self.hour_log.push_back(now_ms);
        self.last_dispatch_ms = now_ms;
        self.dispatch_seq = self.dispatch_seq.saturating_add(1);

        if !rule.cycle_enabled() {
            return;
        }
        match self.phase {
            Phase::Rest => {
                if now_ms >= self.rest_until_ms {
                    self.cycle_index = self.cycle_index.saturating_add(1);
                    self.phase = Phase::Burst;
                    self.burst_started_ms = now_ms;
                    self.burst_duration_ms = jittered_duration_ms(
                        rule.burst_minutes,
                        account_id,
                        self.cycle_index,
                        0x4255_5253,
                    );
                    self.dispatches_in_burst = 1;
                    self.rest_until_ms = 0;
                }
            }
            Phase::Burst => {
                if self.dispatches_in_burst == 0 || self.burst_started_ms <= 0 {
                    self.burst_started_ms = now_ms;
                    self.burst_duration_ms = jittered_duration_ms(
                        rule.burst_minutes,
                        account_id,
                        self.cycle_index,
                        0x4255_5253,
                    );
                    self.dispatches_in_burst = 1;
                    return;
                }
                let burst_dur = if self.burst_duration_ms > 0 {
                    self.burst_duration_ms
                } else {
                    i64::from(rule.burst_minutes).saturating_mul(60_000)
                };
                let burst_end = self.burst_started_ms.saturating_add(burst_dur);
                if now_ms < burst_end {
                    self.dispatches_in_burst = self.dispatches_in_burst.saturating_add(1);
                    return;
                }
                let rest_dur = jittered_duration_ms(
                    rule.rest_minutes,
                    account_id,
                    self.cycle_index,
                    0x5245_5354,
                );
                let rest_end = burst_end.saturating_add(rest_dur);
                if now_ms >= rest_end {
                    // 期间已无流量自然休完一整轮 → 无缝进入新爆发窗
                    self.cycle_index = self.cycle_index.saturating_add(1);
                    self.burst_started_ms = now_ms;
                    self.burst_duration_ms = jittered_duration_ms(
                        rule.burst_minutes,
                        account_id,
                        self.cycle_index,
                        0x4255_5253,
                    );
                    self.dispatches_in_burst = 1;
                    self.rest_until_ms = 0;
                } else {
                    // 爆发窗已满且被安全底线唤醒 → 显式记住休息终点，防止延长
                    self.phase = Phase::Rest;
                    self.rest_until_ms = rest_end;
                    self.dispatches_in_burst = 0;
                }
            }
        }
    }
}

/// 纯逻辑节律追踪器（进程内状态 + 确定性计算，便于单测隔离驱动）。
#[derive(Debug, Default)]
pub struct RhythmTracker {
    accounts: HashMap<String, AccountRhythmState>,
    last_log_ms: HashMap<String, i64>,
}

impl RhythmTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn note_dispatch(
        &mut self,
        rule: &ProviderRhythmRule,
        account_id: &str,
        now_ms: i64,
    ) {
        if account_id.is_empty() || !rule.is_effective() {
            return;
        }
        if self.accounts.len() >= STATE_PRUNE_TRIGGER_LEN {
            let cutoff = now_ms.saturating_sub(STATE_IDLE_PRUNE_MS);
            self.accounts
                .retain(|_, st| st.last_dispatch_ms >= cutoff);
        }
        let state = self.accounts.entry(account_id.to_string()).or_default();
        state.record_dispatch(rule, account_id, now_ms);
    }

    /// 结合 `minActiveAccounts` 安全底线，从候选 `(account_id, out_key, is_unsubscribed)` 中
    /// 返回 `(hard_keys, soft_keys, total_unique, ceiling_cnt, rest_cnt, interval_cnt)`。
    pub fn partition_keys_for_provider<'a>(
        &self,
        items: &[(&'a str, String, bool)],
        rule: &ProviderRhythmRule,
        now_ms: i64,
    ) -> (HashSet<String>, HashSet<String>, usize, usize, usize, usize) {
        if items.is_empty() || !rule.is_effective() {
            return (HashSet::new(), HashSet::new(), 0, 0, 0, 0);
        }
        // 按 account_id 去重判定（虚拟路由组中同一账号可能出现多个 model/attempt_key 条目）
        let mut by_account: HashMap<&str, (bool, Option<RhythmBlock>, Vec<usize>)> =
            HashMap::with_capacity(items.len());
        for (idx, (id, _out_key, is_unsub)) in items.iter().enumerate() {
            if id.is_empty() {
                continue;
            }
            by_account
                .entry(*id)
                .and_modify(|e| {
                    e.0 |= *is_unsub;
                    e.2.push(idx);
                })
                .or_insert_with(|| (*is_unsub, None, vec![idx]));
        }
        let total_unique = by_account.len();
        let max_paceable = total_unique.saturating_sub(rule.min_active_accounts);
        if max_paceable == 0 {
            return (HashSet::new(), HashSet::new(), total_unique, 0, 0, 0);
        }

        let mut raw_blocked: Vec<(&str, RhythmBlock)> = Vec::new();
        for (&id, (is_unsub, block_slot, _)) in &mut by_account {
            let Some(st) = self.accounts.get(id) else {
                continue;
            };
            if let Some(block) = st.evaluate_block(rule, id, *is_unsub, now_ms) {
                *block_slot = Some(block);
                raw_blocked.push((id, block));
            }
        }
        if raw_blocked.is_empty() {
            return (HashSet::new(), HashSet::new(), total_unique, 0, 0, 0);
        }

        if raw_blocked.len() > max_paceable {
            raw_blocked.sort_by(|a, b| {
                b.1.severity_key()
                    .cmp(&a.1.severity_key())
                    .then_with(|| a.0.cmp(b.0))
            });
            raw_blocked.truncate(max_paceable);
        }

        let mut ceiling_cnt = 0usize;
        let mut rest_cnt = 0usize;
        let mut interval_cnt = 0usize;
        let mut hard_ids: HashSet<&str> = HashSet::with_capacity(raw_blocked.len());
        let mut soft_ids: HashSet<&str> = HashSet::with_capacity(raw_blocked.len());
        for (id, blk) in &raw_blocked {
            if blk.is_hard(rule) {
                hard_ids.insert(*id);
            } else {
                soft_ids.insert(*id);
            }
            match blk {
                RhythmBlock::HardCeilingReached { .. } | RhythmBlock::CeilingReached { .. } => {
                    ceiling_cnt += 1
                }
                RhythmBlock::Resting { .. } => rest_cnt += 1,
                RhythmBlock::TooSoon { .. } => interval_cnt += 1,
            }
        }

        let mut hard_out = HashSet::new();
        let mut soft_out = HashSet::new();
        for (id, (_, _, indices)) in by_account {
            let target = if hard_ids.contains(id) {
                &mut hard_out
            } else if soft_ids.contains(id) {
                &mut soft_out
            } else {
                continue;
            };
            for idx in indices {
                target.insert(items[idx].1.clone());
            }
        }
        (hard_out, soft_out, total_unique, ceiling_cnt, rest_cnt, interval_cnt)
    }

    /// 结合 `minActiveAccounts` 安全底线，从候选 `(account_id, out_key, is_unsubscribed)` 中
    /// 返回应排除的 `out_key` 集合（硬 ∪ 软）与 `(total_unique, ceiling_cnt, rest_cnt, interval_cnt)`。
    pub fn blocked_keys_for_provider<'a>(
        &self,
        items: &[(&'a str, String, bool)],
        rule: &ProviderRhythmRule,
        now_ms: i64,
    ) -> (HashSet<String>, usize, usize, usize, usize) {
        let (mut hard, soft, total, ceiling, rest, interval) =
            self.partition_keys_for_provider(items, rule, now_ms);
        hard.extend(soft);
        (hard, total, ceiling, rest, interval)
    }

    fn maybe_format_summary(
        &mut self,
        provider: &str,
        total: usize,
        ceiling: usize,
        rest: usize,
        interval: usize,
        now_ms: i64,
    ) -> Option<String> {
        let blocked = ceiling + rest + interval;
        if blocked == 0 {
            return None;
        }
        let allow = self
            .last_log_ms
            .get(provider)
            .copied()
            .is_none_or(|last| now_ms.abs_diff(last) >= LOG_THROTTLE_MS as u64);
        if !allow {
            return None;
        }
        self.last_log_ms.insert(provider.to_string(), now_ms);
        Some(format!(
            "provider={provider} 拟人节律整形中：避让 {blocked}/{total} 个可用账号（小时上限={ceiling}, 休息窗={rest}, 间距抖动={interval}, 保留活跃={}）",
            total.saturating_sub(blocked)
        ))
    }
}

#[derive(Debug)]
struct KvCache {
    loaded_at_ms: i64,
    cfg: RhythmConfig,
}

impl Default for KvCache {
    fn default() -> Self {
        Self {
            loaded_at_ms: i64::MIN,
            cfg: RhythmConfig::default(),
        }
    }
}

static DB_SLOT: OnceLock<Mutex<Option<Db>>> = OnceLock::new();
static KV_CACHE: OnceLock<Mutex<KvCache>> = OnceLock::new();
static TRACKER: OnceLock<Mutex<RhythmTracker>> = OnceLock::new();

#[cfg(test)]
static TEST_OVERRIDE: OnceLock<Mutex<Option<RhythmConfig>>> = OnceLock::new();

fn db_slot() -> &'static Mutex<Option<Db>> {
    DB_SLOT.get_or_init(|| Mutex::new(None))
}

fn kv_cache() -> &'static Mutex<KvCache> {
    KV_CACHE.get_or_init(|| Mutex::new(KvCache::default()))
}

fn tracker() -> &'static Mutex<RhythmTracker> {
    TRACKER.get_or_init(|| Mutex::new(RhythmTracker::new()))
}

fn current_db() -> Option<Db> {
    db_slot()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
}

/// 绑定数据库句柄（在 `ServerState::bootstrap` 调用）。
pub fn install(db: Option<Db>) {
    *db_slot().lock().unwrap_or_else(|e| e.into_inner()) = db;
    *kv_cache().lock().unwrap_or_else(|e| e.into_inner()) = KvCache::default();
    *tracker().lock().unwrap_or_else(|e| e.into_inner()) = RhythmTracker::new();
}

/// 全部启用中账号均处于使用节律冷却/上限时返回的显式 503。
pub fn rhythm_paced_error(blocked_count: usize) -> GatewayError {
    GatewayError::with_status(
        503,
        format!(
            "当前路由内所有可用账号均处于拟人使用节律休息/小时上限保护（已避让 {blocked_count} 个账号），请稍后重试"
        ),
    )
    .with_code("account_rhythm_paced")
}

fn query_kv_config_from_db(db: &Db) -> Option<RhythmConfig> {
    db.with_read(|conn| -> rusqlite::Result<Option<String>> {
        use rusqlite::OptionalExtension;
        conn.query_row(
            "SELECT value FROM kv WHERE key = ?1 LIMIT 1",
            rusqlite::params![KEY_ACCOUNT_USAGE_RHYTHM],
            |row| row.get(0),
        )
        .optional()
    })
    .and_then(Result::ok)
    .map(|raw| RhythmConfig::parse_kv_value(raw.as_deref()))
}

/// 读取当前生效节律配置（5 秒短 TTL 热读 `kv` 表，默认关闭）。
pub fn current_config(now_ms: i64) -> RhythmConfig {
    #[cfg(test)]
    if let Some(ov) = TEST_OVERRIDE
        .get_or_init(|| Mutex::new(None))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
    {
        return ov;
    }

    {
        let cache = kv_cache().lock().unwrap_or_else(|e| e.into_inner());
        if cache.loaded_at_ms != i64::MIN
            && now_ms >= cache.loaded_at_ms
            && now_ms.saturating_sub(cache.loaded_at_ms) < KV_REFRESH_INTERVAL_MS
        {
            return cache.cfg.clone();
        }
    }
    let Some(db) = current_db() else {
        return RhythmConfig::default();
    };
    let fetched = query_kv_config_from_db(&db).unwrap_or_default();
    let mut cache = kv_cache().lock().unwrap_or_else(|e| e.into_inner());
    cache.loaded_at_ms = now_ms;
    cache.cfg = fetched.clone();
    fetched
}

fn account_eligible_for_rhythm_pool(account: &Value) -> bool {
    !matches!(account.get("enabled"), Some(Value::Bool(false)))
        && !matches!(account.get("hasCredentials"), Some(Value::Bool(false)))
        && !matches!(account.get("needsRelogin"), Some(Value::Bool(true)))
}

/// 在成功选中账号准备转发时记一次真实派发（供 `scheduler_bridge` / `rotate` 终选出口调用）。
pub fn note_dispatch(provider: &str, account_id: &str, now_ms: i64) {
    if account_id.is_empty() || provider.trim().is_empty() {
        return;
    }
    let cfg = current_config(now_ms);
    let Some(rule) = cfg.rule_for(provider) else {
        return;
    };
    let mut guard = tracker().lock().unwrap_or_else(|e| e.into_inner());
    guard.note_dispatch(rule, account_id, now_ms);
}

fn collect_partitioned_by_provider(
    cfg: &RhythmConfig,
    grouped: HashMap<&str, Vec<(&str, String)>>,
    now_ms: i64,
) -> (HashSet<String>, HashSet<String>) {
    if grouped.is_empty() {
        return (HashSet::new(), HashSet::new());
    }
    let needs_unsub = grouped
        .keys()
        .any(|p| cfg.rule_for(p).is_some_and(ProviderRhythmRule::uses_unsubscribed));
    let resolved: HashMap<&str, Vec<(&str, String, bool)>> = if needs_unsub {
        // 先在 TRACKER 锁外、单次读锁内批量判定无余额读数群体（避免嵌套锁）
        crate::server::core::usage_records::with_balance_facts(|facts| {
            grouped
                .into_iter()
                .map(|(provider, items)| {
                    let check_unsub = cfg
                        .rule_for(provider)
                        .is_some_and(ProviderRhythmRule::uses_unsubscribed);
                    let tagged = items
                        .into_iter()
                        .map(|(id, out_key)| {
                            let is_unsub = check_unsub
                                && facts
                                    .get(id)
                                    .is_some_and(|f| f.remaining.is_none() && !f.unlimited);
                            (id, out_key, is_unsub)
                        })
                        .collect();
                    (provider, tagged)
                })
                .collect()
        })
    } else {
        grouped
            .into_iter()
            .map(|(provider, items)| {
                let tagged = items
                    .into_iter()
                    .map(|(id, out_key)| (id, out_key, false))
                    .collect();
                (provider, tagged)
            })
            .collect()
    };

    let mut hard_out = HashSet::new();
    let mut soft_out = HashSet::new();
    let mut logs: Vec<String> = Vec::new();
    {
        let mut guard = tracker().lock().unwrap_or_else(|e| e.into_inner());
        for (provider, items) in resolved {
            let Some(rule) = cfg.rule_for(provider) else {
                continue;
            };
            let (hard_keys, soft_keys, total, ceiling, rest, interval) =
                guard.partition_keys_for_provider(&items, rule, now_ms);
            if !hard_keys.is_empty() || !soft_keys.is_empty() {
                hard_out.extend(hard_keys);
                soft_out.extend(soft_keys);
                if let Some(msg) =
                    guard.maybe_format_summary(provider, total, ceiling, rest, interval, now_ms)
                {
                    logs.push(msg);
                }
            }
        }
    }
    for line in logs {
        logging::log("[AccountRhythm]", &line);
    }
    (hard_out, soft_out)
}

/// 分离计算指定 providers 下因使用节律需硬切断与软排水（止新不断老）的 `account_id` 集合。
pub fn partition_account_ids_for_providers(
    snapshot: &RoutingSnapshot,
    providers: &[&str],
    excluded_already: &HashSet<String>,
    now_ms: i64,
) -> (HashSet<String>, HashSet<String>) {
    let cfg = current_config(now_ms);
    if !cfg.is_active() {
        return (HashSet::new(), HashSet::new());
    }
    let mut grouped: HashMap<&str, Vec<(&str, String)>> = HashMap::new();
    for &provider in providers {
        if cfg.rule_for(provider).is_none() {
            continue;
        }
        let Some(list) = snapshot.by_provider.get(provider) else {
            continue;
        };
        let items: Vec<(&str, String)> = list
            .iter()
            .filter(|acc| account_eligible_for_rhythm_pool(acc))
            .filter_map(|acc| routing::account_id(acc))
            .filter(|id| !excluded_already.contains(*id))
            .map(|id| (id, id.to_string()))
            .collect();
        if !items.is_empty() {
            grouped.insert(provider, items);
        }
    }
    collect_partitioned_by_provider(&cfg, grouped, now_ms)
}

/// 计算指定 providers 下因使用节律需避让的 `account_id` 集合（硬 ∪ 软）。
pub fn blocked_account_ids_for_providers(
    snapshot: &RoutingSnapshot,
    providers: &[&str],
    excluded_already: &HashSet<String>,
    now_ms: i64,
) -> HashSet<String> {
    let (mut hard, soft) =
        partition_account_ids_for_providers(snapshot, providers, excluded_already, now_ms);
    hard.extend(soft);
    hard
}

/// 按给定账号切片分离因使用节律需硬切断与软排水的 `attempt_key` 集合。
pub fn partition_attempt_keys(
    accounts: &[Value],
    excluded_attempt_keys: &HashSet<String>,
    now_ms: i64,
) -> (HashSet<String>, HashSet<String>) {
    let cfg = current_config(now_ms);
    if !cfg.is_active() {
        return (HashSet::new(), HashSet::new());
    }
    let mut grouped: HashMap<&str, Vec<(&str, String)>> = HashMap::new();
    for account in accounts {
        let provider = routing::provider_of(account);
        if cfg.rule_for(provider).is_none() || !account_eligible_for_rhythm_pool(account) {
            continue;
        }
        let Some(id) = routing::account_id(account) else {
            continue;
        };
        let key = routing_groups::attempt_key(account);
        if excluded_attempt_keys.contains(&key) {
            continue;
        }
        grouped.entry(provider).or_default().push((id, key));
    }
    collect_partitioned_by_provider(&cfg, grouped, now_ms)
}

/// 按给定账号切片计算因使用节律需避让的 `attempt_key` 集合（硬 ∪ 软）。
pub fn blocked_attempt_keys(
    accounts: &[Value],
    excluded_attempt_keys: &HashSet<String>,
    now_ms: i64,
) -> HashSet<String> {
    let (mut hard, soft) = partition_attempt_keys(accounts, excluded_attempt_keys, now_ms);
    hard.extend(soft);
    hard
}

#[cfg(test)]
pub(crate) fn test_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
pub(crate) struct TestRhythmGuard {
    _lock: std::sync::MutexGuard<'static, ()>,
}

#[cfg(test)]
impl TestRhythmGuard {
    pub(crate) fn with_db(db: Option<Db>) -> Self {
        let lock = test_lock();
        *TEST_OVERRIDE
            .get_or_init(|| Mutex::new(None))
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
        install(db);
        Self { _lock: lock }
    }
}

#[cfg(test)]
impl Drop for TestRhythmGuard {
    fn drop(&mut self) {
        *TEST_OVERRIDE
            .get_or_init(|| Mutex::new(None))
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
        *db_slot().lock().unwrap_or_else(|e| e.into_inner()) = None;
        *kv_cache().lock().unwrap_or_else(|e| e.into_inner()) = KvCache::default();
        *tracker().lock().unwrap_or_else(|e| e.into_inner()) = RhythmTracker::new();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::core::account_store::store_view::TestVisibleProvidersGuard;
    use crate::server::core::account_store::AccountStore;
    use crate::server::core::auth::AuthService;
    use crate::server::core::upstream::route_context::RequestRouting;
    use crate::server::core::upstream::{rotate, scheduler_bridge, UpstreamService};
    use crate::server::db::schema;
    use serde_json::json;

    #[test]
    fn parse_kv_defaults_off_and_clamps_fields() {
        assert!(!RhythmConfig::parse_kv_value(None).is_active());
        assert!(!RhythmConfig::parse_kv_value(Some(r#"{"enabled":false}"#)).is_active());
        assert!(!RhythmConfig::parse_kv_value(Some("not-json")).is_active());

        let cfg = RhythmConfig::parse_kv_value(Some(
            r#"{
                "enabled": true,
                "providers": {
                    "OfficeAce": {
                        "enabled": true,
                        "maxPerHour": 30,
                        "unsubscribedMaxPerHour": 15,
                        "burstMinutes": 20,
                        "restMinutes": 10,
                        "minIntervalMs": 1500,
                        "jitterMaxMs": 3500,
                        "minActiveAccounts": 40
                    },
                    "loomy": { "enabled": false, "maxPerHour": 10 },
                    "empty_rule": { "enabled": true, "burstMinutes": 10, "restMinutes": 0 }
                }
            }"#,
        ));
        assert!(cfg.is_active());
        assert!(cfg.rule_for("loomy").is_none());
        assert!(cfg.rule_for("empty_rule").is_none());
        let oa = cfg.rule_for("officeace").unwrap();
        assert_eq!(oa.max_per_hour, 30);
        assert_eq!(oa.unsubscribed_max_per_hour, 15);
        assert_eq!(oa.burst_minutes, 20);
        assert_eq!(oa.rest_minutes, 10);
        assert_eq!(oa.min_interval_ms, 1_500);
        assert_eq!(oa.jitter_max_ms, 3_500);
        assert_eq!(oa.min_active_accounts, 40);
    }

    #[test]
    fn hourly_ceiling_and_unsubscribed_cohort_block_and_expire() {
        let mut tracker = RhythmTracker::new();
        let rule = ProviderRhythmRule {
            enabled: true,
            max_per_hour: 10,
            unsubscribed_max_per_hour: 3,
            min_active_accounts: 0,
            ..Default::default()
        };
        let t0 = 1_700_000_000_000i64;
        for i in 0..3 {
            tracker.note_dispatch(&rule, "oa-bug", t0 + i * 10_000);
            tracker.note_dispatch(&rule, "oa-sub", t0 + i * 10_000);
        }
        let items = vec![
            ("oa-bug", "oa-bug".to_string(), true),
            ("oa-sub", "oa-sub".to_string(), false),
        ];
        let (blocked, _, ceil, _, _) = tracker.blocked_keys_for_provider(&items, &rule, t0 + 30_000);
        assert_eq!(ceil, 1);
        assert!(blocked.contains("oa-bug"));
        assert!(!blocked.contains("oa-sub"));

        // 1 小时后最老样本滑出窗口，自动解封
        let (after_hour, _, ceil_after, _, _) =
            tracker.blocked_keys_for_provider(&items, &rule, t0 + HOUR_MS + 1);
        assert_eq!(ceil_after, 0);
        assert!(after_hour.is_empty());
    }

    #[test]
    fn burst_then_rest_cycle_with_jitter_and_recovery() {
        let mut tracker = RhythmTracker::new();
        let rule = ProviderRhythmRule {
            enabled: true,
            burst_minutes: 10,
            rest_minutes: 10,
            min_active_accounts: 0,
            ..Default::default()
        };
        let t0 = 1_700_000_000_000i64;
        tracker.note_dispatch(&rule, "acc-1", t0);
        tracker.note_dispatch(&rule, "acc-1", t0 + 60_000);

        let items = vec![("acc-1", "acc-1".to_string(), false)];
        // 7 分钟以内处于爆发期（抖动下限 8 分钟）
        let (early, _, _, _, _) = tracker.blocked_keys_for_provider(&items, &rule, t0 + 7 * 60_000);
        assert!(early.is_empty());

        // 12 分钟以上必过爆发抖动上限（12 分钟），进入休息期
        let (resting, _, _, rest_cnt, _) =
            tracker.blocked_keys_for_provider(&items, &rule, t0 + 12 * 60_000 + 1);
        assert_eq!(rest_cnt, 1);
        assert!(resting.contains("acc-1"));

        // 25 分钟后必定已过最大 burst(12m)+rest(12m)=24m，自动恢复
        let (recovered, _, _, rest_after, _) =
            tracker.blocked_keys_for_provider(&items, &rule, t0 + 25 * 60_000);
        assert_eq!(rest_after, 0);
        assert!(recovered.is_empty());
    }

    #[test]
    fn min_interval_and_jitter_pace_dispatches() {
        let mut tracker = RhythmTracker::new();
        let rule = ProviderRhythmRule {
            enabled: true,
            min_interval_ms: 1_500,
            jitter_max_ms: 3_000,
            min_active_accounts: 0,
            ..Default::default()
        };
        let t0 = 1_700_000_000_000i64;
        tracker.note_dispatch(&rule, "acc-j", t0);
        let items = vec![("acc-j", "acc-j".to_string(), false)];

        // < 1500ms 必然被间距拦住
        let (too_soon, _, _, _, iv) = tracker.blocked_keys_for_provider(&items, &rule, t0 + 1_000);
        assert_eq!(iv, 1);
        assert!(too_soon.contains("acc-j"));

        // >= min_interval + jitter_max 后必定放行
        let (ready, _, _, _, iv_after) =
            tracker.blocked_keys_for_provider(&items, &rule, t0 + 4_501);
        assert_eq!(iv_after, 0);
        assert!(ready.is_empty());
    }

    #[test]
    fn min_active_accounts_floor_releases_least_blocked_first() {
        let mut tracker = RhythmTracker::new();
        let rule = ProviderRhythmRule {
            enabled: true,
            max_per_hour: 3,
            min_interval_ms: 2_000,
            jitter_max_ms: 0,
            min_active_accounts: 2,
            ..Default::default()
        };
        let t0 = 1_700_000_000_000i64;
        // a1: 达小时上限 3 次（最严重）
        for i in 0..3 {
            tracker.note_dispatch(&rule, "a1", t0 + i * 10_000);
        }
        // a2: 仅触发 2000ms 间距，且刚在 t0+39_500 派发（剩 1500ms）
        tracker.note_dispatch(&rule, "a2", t0 + 39_500);
        // a3: 仅触发 2000ms 间距，但在 t0+38_500 派发（仅剩 500ms，最轻）
        tracker.note_dispatch(&rule, "a3", t0 + 38_500);

        let now = t0 + 40_000;
        let items = vec![
            ("a1", "a1".to_string(), false),
            ("a2", "a2".to_string(), false),
            ("a3", "a3".to_string(), false),
        ];
        // total=3, minActive=2 -> max_paceable=1 -> 只能保留最严重的 a1 被拦，a2/a3 释放！
        let (blocked, _, ceil, _, iv) = tracker.blocked_keys_for_provider(&items, &rule, now);
        assert_eq!(blocked.len(), 1);
        assert!(blocked.contains("a1"));
        assert_eq!(ceil, 1);
        assert_eq!(iv, 0);

        // 若降为 minActive=1 -> max_paceable=2 -> 保留 a1 与等待更久的 a2，释放最近将就绪的 a3！
        let rule2 = ProviderRhythmRule {
            min_active_accounts: 1,
            ..rule
        };
        let (blocked2, _, _, _, _) = tracker.blocked_keys_for_provider(&items, &rule2, now);
        assert_eq!(blocked2.len(), 2);
        assert!(blocked2.contains("a1"));
        assert!(blocked2.contains("a2"));
        assert!(!blocked2.contains("a3"));
    }

    #[test]
    fn kv_hot_reload_reserved_key_and_scheduler_bridge_integration() {
        crate::test_support::isolated(
            concat!(
                module_path!(),
                "::kv_hot_reload_reserved_key_and_scheduler_bridge_integration"
            ),
            || {
                let _vis = TestVisibleProvidersGuard::allow(&["officeace"]);
                let dir = tempfile::tempdir().unwrap();
                let db = Db::open(&dir.path().join("rhythm-bridge.db")).unwrap();
                let store = AccountStore::with_db(Some(db.clone()));
                let mut real_ids = Vec::new();
                for hint in ["oa-r1", "oa-r2"] {
                    let added = store
                        .plugin_upsert_account(
                            hint,
                            "officeace",
                            hint,
                            &json!({ "uid": hint, "accessToken": format!("at-{hint}") }),
                            &json!({ "nickname": hint }),
                            false,
                        )
                        .unwrap();
                    let id = added["id"].as_str().unwrap().to_string();
                    store
                        .update_account(&id, &json!({ "enabled": true }))
                        .unwrap();
                    real_ids.push(id);
                }

                let _guard = TestRhythmGuard::with_db(Some(db.clone()));
                assert!(schema::is_reserved(KEY_ACCOUNT_USAGE_RHYTHM));
                assert!(!current_config(logging::now_ms()).is_active());

                // 写入 kv（每号小时上限=1，minActiveAccounts=0）并验证 config::sql::write_conn 不误删保留键
                db.with(|conn| {
                    let val = r#"{"enabled":true,"providers":{"officeace":{"enabled":true,"maxPerHour":1,"minActiveAccounts":0}}}"#;
                    conn.execute(
                        "INSERT INTO kv(key, value) VALUES (?1, ?2)",
                        rusqlite::params![KEY_ACCOUNT_USAGE_RHYTHM, val],
                    )
                    .unwrap();
                    let raw = json!({"someOtherConfig": 1}).as_object().unwrap().clone();
                    crate::server::config::sql::write_conn(conn, &raw).unwrap();
                });
                *kv_cache().lock().unwrap_or_else(|e| e.into_inner()) = KvCache::default();

                let service = UpstreamService::new(store.clone(), AuthService::for_store(store));
                let keys = routing::CooldownKeys::new("glm-5.3");
                let routing_cfg =
                    RequestRouting::capture_request("glm-5.3", &service.store, &json!({}), None, true)
                        .unwrap();

                // 第 1 次：选中其中 1 个号，note_dispatch 将其计满 maxPerHour=1
                let (t1, l1) = scheduler_bridge::try_select_fast(
                    &service,
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "",
                    &routing_cfg,
                )
                .expect("fast path handles")
                .expect("first pick succeeds");
                let id1 = t1.account_id.unwrap();
                drop(l1);

                // try_peek_next_fast 只读：选出另一个号 id2，但绝不消费 id2 的配额
                let peek = scheduler_bridge::try_peek_next_fast(
                    &service,
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    &routing_cfg,
                )
                .expect("peek handled")
                .expect("id2 available");
                let peek_id = peek["id"].as_str().unwrap().to_string();
                assert_ne!(peek_id, id1);

                // 第 2 次正式选择：因 peek 无副作用，id2 仍正常命中并消耗其配额
                let (t2, l2) = scheduler_bridge::try_select_fast(
                    &service,
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "",
                    &routing_cfg,
                )
                .expect("fast path handles")
                .expect("second pick succeeds");
                let id2 = t2.account_id.unwrap();
                assert_ne!(id2, id1);
                drop(l2);

                // 第 3 次：两号均已满 maxPerHour=1 且 minActiveAccounts=0 → 显式返回 503 account_rhythm_paced
                let err = match crate::server::core::upstream::rotate::select_target_account_sync(
                    &service,
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "",
                    &routing_cfg,
                ) {
                    Err(e) => e,
                    Ok(_) => panic!("expected 503 account_rhythm_paced when all accounts exhausted"),
                };
                assert_eq!(err.status_code, 503);
                assert_eq!(err.code.as_deref(), Some("account_rhythm_paced"));

                // config write 后 kv 键依然存在
                let survived = query_kv_config_from_db(&db).unwrap();
                assert!(survived.is_active());
            },
        );
    }

    #[test]
    fn rhythm_soft_drain_preserves_sticky_under_rest_interval_and_soft_ceiling_until_hard_brake() {
        crate::test_support::isolated(
            concat!(
                module_path!(),
                "::rhythm_soft_drain_preserves_sticky_under_rest_interval_and_soft_ceiling_until_hard_brake"
            ),
            || {
                let _vis = TestVisibleProvidersGuard::allow(&["officeace"]);
                let dir = tempfile::tempdir().unwrap();
                let db = Db::open(&dir.path().join("rhythm-soft.db")).unwrap();
                let store = AccountStore::with_db(Some(db.clone()));
                let mut real_ids = Vec::new();
                for hint in ["oa-rs1", "oa-rs2"] {
                    let added = store
                        .plugin_upsert_account(
                            hint,
                            "officeace",
                            hint,
                            &json!({ "uid": hint, "accessToken": format!("at-{hint}") }),
                            &json!({ "nickname": hint }),
                            false,
                        )
                        .unwrap();
                    let id = added["id"].as_str().unwrap().to_string();
                    store
                        .update_account(&id, &json!({ "enabled": true }))
                        .unwrap();
                    real_ids.push(id);
                }
                let oa1 = real_ids[0].clone();
                let oa2 = real_ids[1].clone();

                let _guard = TestRhythmGuard::with_db(Some(db.clone()));
                // maxPerHour=2 (软上限), hardMaxPerHour=4 (硬刹车), minIntervalMs=60_000
                db.with(|conn| {
                    let val = r#"{"enabled":true,"providers":{"officeace":{"enabled":true,"maxPerHour":2,"hardMaxPerHour":4,"minIntervalMs":60000,"jitterMaxMs":0,"minActiveAccounts":0}}}"#;
                    conn.execute(
                        "INSERT INTO kv(key, value) VALUES (?1, ?2)",
                        rusqlite::params![KEY_ACCOUNT_USAGE_RHYTHM, val],
                    )
                    .unwrap();
                });
                *kv_cache().lock().unwrap_or_else(|e| e.into_inner()) = KvCache::default();

                let service = UpstreamService::new(store.clone(), AuthService::for_store(store));
                let keys = routing::CooldownKeys::new("glm-5.3");
                let mut routing_cfg =
                    RequestRouting::capture_request("glm-5.3", &service.store, &json!({}), None, true)
                        .unwrap();
                routing_cfg.settings.sticky = crate::server::config::StickyMode::Session;
                let now = logging::now_ms();

                service.scheduler.ensure_synced(&service.store, now);
                service.scheduler.inner.record_feedback(llm_pool_scheduler::AttemptFeedback {
                    node_id: oa1.clone(),
                    model: "glm-5.3".into(),
                    sticky_key: "sess-rhythm".into(),
                    sticky_ttl_ms: 3_600_000,
                    kind: llm_pool_scheduler::AttemptFeedbackKind::Success {
                        ttft_ms: Some(100),
                        total_ms: 200,
                        prompt_tokens: 1,
                        completion_tokens: 1,
                        cached_tokens: 0,
                        credit_used: None,
                    },
                    now_ms: now,
                });
                service.route.sticky_bind(
                    "sess-rhythm",
                    "glm-5.3",
                    &oa1,
                    "header",
                    now,
                    3_600_000,
                    service.route.sticky_generation(),
                );

                // 1) oa1 记 1 次 dispatch（命中 minIntervalMs 60s）→ 进 soft，不进 hard；Sticky 保留 oa1，新会话去 oa2
                note_dispatch("officeace", &oa1, now);
                let snapshot = service.store.routing_snapshot();
                let (h1, s1) =
                    partition_account_ids_for_providers(&snapshot, &["officeace"], &HashSet::new(), now);
                assert!(!h1.contains(&oa1));
                assert!(s1.contains(&oa1));

                let (fast_iv, l_iv) = scheduler_bridge::try_select_fast(
                    &service,
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-rhythm",
                    &routing_cfg,
                )
                .unwrap()
                .expect("sticky keeps oa1 during TooSoon");
                assert_eq!(fast_iv.account_id.as_deref(), Some(oa1.as_str()));
                drop(l_iv);

                let legacy_iv = rotate::select_target_account_sync(
                    &service,
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-rhythm",
                    &routing_cfg,
                )
                .expect("legacy sticky keeps oa1 during TooSoon");
                assert_eq!(legacy_iv.account_id.as_deref(), Some(oa1.as_str()));

                let (fast_new, l_n) = scheduler_bridge::try_select_fast(
                    &service,
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-new-r",
                    &routing_cfg,
                )
                .unwrap()
                .expect("new flow skips soft-drained oa1 to oa2");
                assert_eq!(fast_new.account_id.as_deref(), Some(oa2.as_str()));
                drop(l_n);

                // 2) 让 oa2 的 minInterval 清空，同时 oa1 累计已达 3 次（>= soft maxPerHour=2, < hard=4）：仍在 soft，Sticky 依然保留 oa1！
                {
                    let mut tr = tracker().lock().unwrap_or_else(|e| e.into_inner());
                    tr.accounts.remove(&oa2);
                }
                let after_iv = now + 61_000;
                let (h2, s2) = partition_account_ids_for_providers(
                    &snapshot,
                    &["officeace"],
                    &HashSet::new(),
                    after_iv,
                );
                assert!(!h2.contains(&oa1));
                assert!(s2.contains(&oa1));

                let (fast_ceil, l_c) = scheduler_bridge::try_select_fast(
                    &service,
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-rhythm",
                    &routing_cfg,
                )
                .unwrap()
                .expect("sticky keeps oa1 under soft hourly ceiling");
                assert_eq!(fast_ceil.account_id.as_deref(), Some(oa1.as_str()));
                drop(l_c);

                // 3) 此时 oa1 刚吃下第 4 次派发（>= hardMaxPerHour=4 失控硬刹车）-> 进 hard -> Sticky 必须干净迁移到 oa2！
                let (h3, s3) = partition_account_ids_for_providers(
                    &snapshot,
                    &["officeace"],
                    &HashSet::new(),
                    after_iv,
                );
                assert!(h3.contains(&oa1));
                assert!(!s3.contains(&oa1));

                let (fast_mig, l_m) = scheduler_bridge::try_select_fast(
                    &service,
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-rhythm",
                    &routing_cfg,
                )
                .unwrap()
                .expect("hard ceiling migrates sticky to oa2");
                assert_eq!(fast_mig.account_id.as_deref(), Some(oa2.as_str()));
                drop(l_m);
            },
        );
    }
}
