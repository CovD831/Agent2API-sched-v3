//! Cross-provider human-paced usage rhythm controller (`kv.accountUsageRhythm`, disabled by default).
//!
//! Combines a rolling 60-minute dispatch ceiling, burst/rest duty cycles with per-account jitter,
//! minimum inter-dispatch spacing, and a `minActiveAccounts` safety floor.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Mutex;

use serde_json::Value;

use super::kv_cache::{fnv1a_64, KvHotConfig};
use crate::server::core::account_store::RoutingSnapshot;
use crate::server::core::{routing, routing_groups, usage_records};
use crate::server::db::Db;
use crate::server::errors::GatewayError;
use crate::server::logging;

/// Primary KV key for usage rhythm configuration (registered in `db::schema::RESERVED_KV_KEYS`).
pub const KEY_ACCOUNT_USAGE_RHYTHM: &str = "accountUsageRhythm";
const LEGACY_KEYS_USAGE_RHYTHM: &[&str] = &[];

const LOG_THROTTLE_MS: i64 = 60_000;
const HOUR_MS: i64 = 3_600_000;
const STATE_IDLE_PRUNE_MS: i64 = 2 * HOUR_MS;
const STATE_PRUNE_TRIGGER_LEN: usize = 4_096;
const MAX_INTERVAL_MS: i64 = 600_000;
const MAX_CYCLE_MINUTES: u32 = 240;

/// Per-provider pacing rule.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProviderRhythmRule {
    pub enabled: bool,
    /// Soft rolling 60-minute dispatch limit (`0` = disabled).
    pub max_per_hour: u32,
    /// Soft rolling 60-minute limit for untracked/unsubscribed cohorts (`0` = fallback to `max_per_hour`).
    pub unsubscribed_max_per_hour: u32,
    /// Hard runaway rolling 60-minute limit (`0` with soft > 0 defaults to `2 * soft`).
    pub hard_max_per_hour: u32,
    /// Hard runaway limit for unsubscribed cohorts (`0` with soft > 0 defaults to `2 * soft`).
    pub unsubscribed_hard_max_per_hour: u32,
    /// Nominal burst window in minutes (requires `rest_minutes > 0`).
    pub burst_minutes: u32,
    /// Nominal rest duration after burst in minutes (deterministic +/-20% per account & cycle).
    pub rest_minutes: u32,
    /// Minimum spacing between dispatches on the same account (ms).
    pub min_interval_ms: i64,
    /// Deterministic jitter added atop `min_interval_ms` (`[0, jitter_max_ms)`).
    pub jitter_max_ms: i64,
    /// Minimum awake/active accounts retained in the pool before pacing stops evicting more.
    pub min_active_accounts: usize,
    /// `true` = hard eviction (migrates sticky sessions too); `false` = soft drain until hard ceiling.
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

/// Parsed usage rhythm configuration (`enabled == false` = no-op).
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

    fn parse_from_kv(raw: Option<&str>, _from_legacy: bool) -> Self {
        Self::parse_kv_value(raw)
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

/// Reason an account is paused under pacing (also defines severity order for floor release).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RhythmBlock {
    HardCeilingReached { in_hour: u32, limit: u32 },
    CeilingReached { in_hour: u32, limit: u32 },
    Resting { remaining_ms: i64 },
    TooSoon { wait_ms: i64 },
}

impl RhythmBlock {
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
                    // Explicit rest end prevents extending rest if woken by floor protection.
                    self.phase = Phase::Rest;
                    self.rest_until_ms = rest_end;
                    self.dispatches_in_burst = 0;
                }
            }
        }
    }
}

/// Pure in-memory rhythm tracker.
#[derive(Debug, Default)]
pub struct RhythmTracker {
    accounts: HashMap<String, AccountRhythmState>,
    last_log_ms: HashMap<String, i64>,
}

impl RhythmTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn note_dispatch(&mut self, rule: &ProviderRhythmRule, account_id: &str, now_ms: i64) {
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

    pub fn partition_keys_for_provider<'a>(
        &self,
        items: &[(&'a str, String, bool)],
        rule: &ProviderRhythmRule,
        now_ms: i64,
    ) -> (HashSet<String>, HashSet<String>, usize, usize, usize, usize) {
        if items.is_empty() || !rule.is_effective() {
            return (HashSet::new(), HashSet::new(), 0, 0, 0, 0);
        }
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
        (
            hard_out,
            soft_out,
            total_unique,
            ceiling_cnt,
            rest_cnt,
            interval_cnt,
        )
    }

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

/// Explicit 503 returned when all enabled candidates are paused by usage rhythm protection.
pub fn rhythm_paced_error(blocked_count: usize) -> GatewayError {
    GatewayError::with_status(
        503,
        format!(
            "当前路由内所有可用账号均处于拟人使用节律休息/小时上限保护（已避让 {blocked_count} 个账号），请稍后重试"
        ),
    )
    .with_code("account_rhythm_paced")
}

fn account_eligible_for_rhythm_pool(account: &Value) -> bool {
    !matches!(account.get("enabled"), Some(Value::Bool(false)))
        && !matches!(account.get("hasCredentials"), Some(Value::Bool(false)))
        && !matches!(account.get("needsRelogin"), Some(Value::Bool(true)))
}

/// Owned per-server usage rhythm controller (zero process-global singletons).
#[derive(Debug)]
pub struct UsageRhythmController {
    kv: KvHotConfig<RhythmConfig>,
    tracker: Mutex<RhythmTracker>,
}

impl UsageRhythmController {
    pub fn new(db: Option<Db>) -> Self {
        Self {
            kv: KvHotConfig::new(
                db,
                KEY_ACCOUNT_USAGE_RHYTHM,
                LEGACY_KEYS_USAGE_RHYTHM,
                RhythmConfig::parse_from_kv,
            ),
            tracker: Mutex::new(RhythmTracker::new()),
        }
    }

    pub fn current_config(&self, now_ms: i64) -> RhythmConfig {
        self.kv.get(now_ms)
    }

    pub fn note_dispatch(&self, provider: &str, account_id: &str, now_ms: i64) {
        if account_id.is_empty() || provider.trim().is_empty() {
            return;
        }
        let cfg = self.current_config(now_ms);
        let Some(rule) = cfg.rule_for(provider) else {
            return;
        };
        let mut guard = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
        guard.note_dispatch(rule, account_id, now_ms);
    }

    fn collect_partitioned_by_provider(
        &self,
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
            usage_records::with_balance_facts(|facts| {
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
            let mut guard = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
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
            logging::log("[UsageRhythm]", &line);
        }
        (hard_out, soft_out)
    }

    pub(crate) fn partition_account_ids_for_providers(
        &self,
        snapshot: &RoutingSnapshot,
        providers: &[&str],
        excluded_already: &HashSet<String>,
        now_ms: i64,
    ) -> (HashSet<String>, HashSet<String>) {
        let cfg = self.current_config(now_ms);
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
        self.collect_partitioned_by_provider(&cfg, grouped, now_ms)
    }

    pub fn partition_attempt_keys(
        &self,
        accounts: &[Value],
        excluded_attempt_keys: &HashSet<String>,
        now_ms: i64,
    ) -> (HashSet<String>, HashSet<String>) {
        let cfg = self.current_config(now_ms);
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
        self.collect_partitioned_by_provider(&cfg, grouped, now_ms)
    }

    pub fn blocked_attempt_keys(
        &self,
        accounts: &[Value],
        excluded_attempt_keys: &HashSet<String>,
        now_ms: i64,
    ) -> HashSet<String> {
        let (mut hard, soft) =
            self.partition_attempt_keys(accounts, excluded_attempt_keys, now_ms);
        hard.extend(soft);
        hard
    }

    #[cfg(test)]
    pub(crate) fn clear_account_for_test(&self, account_id: &str) {
        self.tracker
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .accounts
            .remove(account_id);
    }
}

#[cfg(test)]
mod tests {
    use super::super::kv_cache::DEFAULT_KV_REFRESH_INTERVAL_MS;
    use super::*;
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
        let (early, _, _, _, _) = tracker.blocked_keys_for_provider(&items, &rule, t0 + 7 * 60_000);
        assert!(early.is_empty());

        let (resting, _, _, rest_cnt, _) =
            tracker.blocked_keys_for_provider(&items, &rule, t0 + 12 * 60_000 + 1);
        assert_eq!(rest_cnt, 1);
        assert!(resting.contains("acc-1"));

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

        let (too_soon, _, _, _, iv) = tracker.blocked_keys_for_provider(&items, &rule, t0 + 1_000);
        assert_eq!(iv, 1);
        assert!(too_soon.contains("acc-j"));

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
        for i in 0..3 {
            tracker.note_dispatch(&rule, "a1", t0 + i * 10_000);
        }
        tracker.note_dispatch(&rule, "a2", t0 + 39_500);
        tracker.note_dispatch(&rule, "a3", t0 + 38_500);

        let now = t0 + 40_000;
        let items = vec![
            ("a1", "a1".to_string(), false),
            ("a2", "a2".to_string(), false),
            ("a3", "a3".to_string(), false),
        ];
        let (blocked, _, ceil, _, iv) = tracker.blocked_keys_for_provider(&items, &rule, now);
        assert_eq!(blocked.len(), 1);
        assert!(blocked.contains("a1"));
        assert_eq!(ceil, 1);
        assert_eq!(iv, 0);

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
    fn kv_hot_reload_and_reserved_key_work_on_isolated_controller() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("rhythm-kv.db")).unwrap();
        let ctrl = UsageRhythmController::new(Some(db.clone()));
        let t0 = 1_700_000_000_000i64;

        assert!(schema::is_reserved(KEY_ACCOUNT_USAGE_RHYTHM));
        assert!(!ctrl.current_config(t0).is_active());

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

        let t_check = t0 + DEFAULT_KV_REFRESH_INTERVAL_MS + 100;
        assert!(ctrl.current_config(t_check).is_active());
    }
}
