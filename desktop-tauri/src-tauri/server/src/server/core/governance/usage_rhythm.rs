//! Cross-provider human-paced usage rhythm controller (`kv.accountUsageRhythm`, disabled by default).
//!
//! Combines:
//! - Rolling 60-minute soft/hard dispatch ceilings,
//! - Burst/rest micro-cycles with bounded soft-drain grace (`softDrainGraceMinutes`),
//! - Fatigue-driven long dormancy (`maxActiveSpanMinutes` -> `fatigueRestMinutes`),
//! - Minimum inter-dispatch spacing with deterministic jitter,
//! - Throttled SQLite state persistence (`kv.accountUsageRhythmState`) across restarts,
//! - `minActiveAccounts` safety floor.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Mutex;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::kv_cache::{fnv1a_64, KvHotConfig};
use crate::server::core::account_store::RoutingSnapshot;
use crate::server::core::{routing, routing_groups, usage_records};
use crate::server::db::Db;
use crate::server::errors::GatewayError;
use crate::server::logging;

/// Primary KV key for usage rhythm configuration (registered in `db::schema::RESERVED_KV_KEYS`).
pub const KEY_ACCOUNT_USAGE_RHYTHM: &str = "accountUsageRhythm";
/// Reserved KV key storing compact runtime rhythm/fatigue state across restarts.
pub const KEY_ACCOUNT_USAGE_RHYTHM_STATE: &str = "accountUsageRhythmState";
const LEGACY_KEYS_USAGE_RHYTHM: &[&str] = &[];

const LOG_THROTTLE_MS: i64 = 60_000;
const PERSIST_FLUSH_INTERVAL_MS: i64 = 60_000;
const HOUR_MS: i64 = 3_600_000;
const STATE_IDLE_PRUNE_MS: i64 = 12 * HOUR_MS;
const STATE_PRUNE_TRIGGER_LEN: usize = 4_096;
const MAX_INTERVAL_MS: i64 = 600_000;
const MAX_CYCLE_MINUTES: u32 = 240;
const MAX_FATIGUE_MINUTES: u32 = 720;
const DEFAULT_SOFT_DRAIN_GRACE_MINUTES: u32 = 5;
const MAX_SOFT_DRAIN_GRACE_MINUTES: u32 = 60;

/// Per-provider live rhythm probe summary.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProviderRhythmSummary {
    pub eligible: usize,
    pub hard_blocked: usize,
    pub soft_draining: usize,
    pub hard_ceiling: usize,
    pub fatigue_resting: usize,
    pub ceiling: usize,
    pub resting: usize,
    pub too_soon: usize,
}

/// Per-provider pacing rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
    /// Optional continuous active work-span limit in minutes before triggering long fatigue dormancy (`0` = disabled).
    pub max_active_span_minutes: u32,
    /// Optional long dormancy rest duration after reaching `max_active_span_minutes` (+/-20% jitter).
    pub fatigue_rest_minutes: u32,
    /// Minimum spacing between dispatches on the same account (ms).
    pub min_interval_ms: i64,
    /// Deterministic jitter added atop `min_interval_ms` (`[0, jitter_max_ms)`).
    pub jitter_max_ms: i64,
    /// Minimum awake/active accounts retained in the pool before pacing stops evicting more.
    pub min_active_accounts: usize,
    /// `true` = immediate hard eviction (migrates sticky sessions too);
    /// `false` = bounded soft drain for `soft_drain_grace_minutes` on rest windows, then hard eviction.
    pub hard_cut: bool,
    /// Bounded soft-drain grace minutes for `Resting` / `FatigueResting` when `hard_cut == false`
    /// (default `5`; `0` = legacy unbounded soft drain).
    pub soft_drain_grace_minutes: u32,
}

impl Default for ProviderRhythmRule {
    fn default() -> Self {
        Self {
            enabled: false,
            max_per_hour: 0,
            unsubscribed_max_per_hour: 0,
            hard_max_per_hour: 0,
            unsubscribed_hard_max_per_hour: 0,
            burst_minutes: 0,
            rest_minutes: 0,
            max_active_span_minutes: 0,
            fatigue_rest_minutes: 0,
            min_interval_ms: 0,
            jitter_max_ms: 0,
            min_active_accounts: 0,
            hard_cut: false,
            soft_drain_grace_minutes: DEFAULT_SOFT_DRAIN_GRACE_MINUTES,
        }
    }
}

impl ProviderRhythmRule {
    pub fn is_effective(&self) -> bool {
        self.enabled
            && (self.max_per_hour > 0
                || self.unsubscribed_max_per_hour > 0
                || self.hard_max_per_hour > 0
                || self.unsubscribed_hard_max_per_hour > 0
                || self.cycle_enabled()
                || self.fatigue_enabled()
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

    pub fn fatigue_enabled(&self) -> bool {
        self.max_active_span_minutes > 0 && self.fatigue_rest_minutes > 0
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
            let raw_active_span = parse_u64(obj.get("maxActiveSpanMinutes"))
                .unwrap_or(0)
                .min(u64::from(MAX_FATIGUE_MINUTES)) as u32;
            let raw_fatigue_rest = parse_u64(obj.get("fatigueRestMinutes"))
                .unwrap_or(0)
                .min(u64::from(MAX_FATIGUE_MINUTES)) as u32;
            let (max_active_span_minutes, fatigue_rest_minutes) =
                if raw_active_span > 0 && raw_fatigue_rest > 0 {
                    (raw_active_span, raw_fatigue_rest)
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
            let soft_drain_grace_minutes = parse_u64(
                obj.get("softDrainGraceMinutes")
                    .or_else(|| obj.get("drainGraceMinutes")),
            )
            .map(|v| v.min(u64::from(MAX_SOFT_DRAIN_GRACE_MINUTES)) as u32)
            .unwrap_or(DEFAULT_SOFT_DRAIN_GRACE_MINUTES);
            let rule = ProviderRhythmRule {
                enabled,
                max_per_hour,
                unsubscribed_max_per_hour,
                hard_max_per_hour,
                unsubscribed_hard_max_per_hour,
                burst_minutes,
                rest_minutes,
                max_active_span_minutes,
                fatigue_rest_minutes,
                min_interval_ms,
                jitter_max_ms,
                min_active_accounts,
                hard_cut,
                soft_drain_grace_minutes,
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Phase {
    Burst,
    Rest,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
struct AccountRhythmState {
    phase: Phase,
    burst_started_ms: i64,
    burst_duration_ms: i64,
    rest_started_ms: i64,
    rest_until_ms: i64,
    dispatches_in_burst: u32,
    cycle_index: u64,
    work_span_started_ms: i64,
    work_span_duration_ms: i64,
    fatigue_started_ms: i64,
    fatigue_until_ms: i64,
    fatigue_cycle_index: u64,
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
            rest_started_ms: 0,
            rest_until_ms: 0,
            dispatches_in_burst: 0,
            cycle_index: 0,
            work_span_started_ms: 0,
            work_span_duration_ms: 0,
            fatigue_started_ms: 0,
            fatigue_until_ms: 0,
            fatigue_cycle_index: 0,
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
    FatigueResting { elapsed_ms: i64, remaining_ms: i64 },
    CeilingReached { in_hour: u32, limit: u32 },
    Resting { elapsed_ms: i64, remaining_ms: i64 },
    TooSoon { wait_ms: i64 },
}

impl RhythmBlock {
    fn severity_key(self) -> (u8, i64, i64) {
        match self {
            RhythmBlock::HardCeilingReached { in_hour, limit } => (
                4,
                i64::from(in_hour.saturating_sub(limit)),
                i64::from(in_hour),
            ),
            RhythmBlock::FatigueResting { remaining_ms, .. } => (3, remaining_ms, 0),
            RhythmBlock::CeilingReached { in_hour, limit } => (
                2,
                i64::from(in_hour.saturating_sub(limit)),
                i64::from(in_hour),
            ),
            RhythmBlock::Resting { remaining_ms, .. } => (1, remaining_ms, 0),
            RhythmBlock::TooSoon { wait_ms } => (0, wait_ms, 0),
        }
    }

    fn is_hard(self, rule: &ProviderRhythmRule) -> bool {
        if rule.hard_cut {
            return true;
        }
        match self {
            RhythmBlock::HardCeilingReached { .. } => true,
            RhythmBlock::FatigueResting {
                elapsed_ms,
                remaining_ms,
            }
            | RhythmBlock::Resting {
                elapsed_ms,
                remaining_ms,
            } => {
                if rule.soft_drain_grace_minutes == 0 {
                    return false;
                }
                let grace_ms = i64::from(rule.soft_drain_grace_minutes).saturating_mul(60_000);
                let total_ms = elapsed_ms.saturating_add(remaining_ms).max(1);
                let effective_grace_ms = grace_ms.min((total_ms / 2).max(1));
                elapsed_ms >= effective_grace_ms
            }
            RhythmBlock::CeilingReached { .. } | RhythmBlock::TooSoon { .. } => false,
        }
    }
}

impl AccountRhythmState {
    fn prune_hour(&mut self, now_ms: i64) {
        let cutoff = now_ms.saturating_sub(HOUR_MS);
        while self.hour_log.front().is_some_and(|&ts| ts <= cutoff) {
            self.hour_log.pop_front();
        }
    }

    fn effective_fatigue_window(
        &self,
        rule: &ProviderRhythmRule,
        account_id: &str,
        now_ms: i64,
    ) -> Option<(i64, i64)> {
        if !rule.fatigue_enabled() {
            return None;
        }
        if self.fatigue_until_ms > now_ms {
            let start = if self.fatigue_started_ms > 0 {
                self.fatigue_started_ms
            } else {
                now_ms
            };
            return Some((
                now_ms.saturating_sub(start).max(0),
                self.fatigue_until_ms.saturating_sub(now_ms),
            ));
        }
        if self.work_span_started_ms <= 0 {
            return None;
        }
        let span_dur = if self.work_span_duration_ms > 0 {
            self.work_span_duration_ms
        } else {
            i64::from(rule.max_active_span_minutes).saturating_mul(60_000)
        };
        let span_end = self.work_span_started_ms.saturating_add(span_dur);
        if now_ms < span_end {
            return None;
        }
        let fatigue_dur = jittered_duration_ms(
            rule.fatigue_rest_minutes,
            account_id,
            self.fatigue_cycle_index,
            0x4641_5449,
        );
        let fatigue_end = span_end.saturating_add(fatigue_dur);
        if now_ms < fatigue_end {
            Some((
                now_ms.saturating_sub(span_end).max(0),
                fatigue_end.saturating_sub(now_ms),
            ))
        } else {
            None
        }
    }

    fn effective_rest_window(
        &self,
        rule: &ProviderRhythmRule,
        account_id: &str,
        now_ms: i64,
    ) -> Option<(i64, i64)> {
        if !rule.cycle_enabled() {
            return None;
        }
        match self.phase {
            Phase::Rest => {
                let rem = self.rest_until_ms.saturating_sub(now_ms);
                if rem > 0 {
                    let start = if self.rest_started_ms > 0 {
                        self.rest_started_ms
                    } else {
                        now_ms
                    };
                    Some((now_ms.saturating_sub(start).max(0), rem))
                } else {
                    None
                }
            }
            Phase::Burst => {
                if self.dispatches_in_burst == 0 || self.burst_started_ms <= 0 {
                    return None;
                }
                let burst_dur = if self.burst_duration_ms > 0 {
                    self.burst_duration_ms
                } else {
                    i64::from(rule.burst_minutes).saturating_mul(60_000)
                };
                let burst_end = self.burst_started_ms.saturating_add(burst_dur);
                if now_ms < burst_end {
                    return None;
                }
                let rest_dur = jittered_duration_ms(
                    rule.rest_minutes,
                    account_id,
                    self.cycle_index,
                    0x5245_5354,
                );
                let rest_end = burst_end.saturating_add(rest_dur);
                if now_ms < rest_end {
                    Some((
                        now_ms.saturating_sub(burst_end).max(0),
                        rest_end.saturating_sub(now_ms),
                    ))
                } else {
                    None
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
        let in_hour = if limit > 0 || hard_limit > 0 {
            let cutoff = now_ms.saturating_sub(HOUR_MS);
            self.hour_log.iter().filter(|&&ts| ts > cutoff).count() as u32
        } else {
            0
        };
        if hard_limit > 0 && in_hour >= hard_limit {
            return Some(RhythmBlock::HardCeilingReached {
                in_hour,
                limit: hard_limit,
            });
        }

        if let Some((elapsed_ms, remaining_ms)) =
            self.effective_fatigue_window(rule, account_id, now_ms)
        {
            return Some(RhythmBlock::FatigueResting {
                elapsed_ms,
                remaining_ms,
            });
        }

        if limit > 0 && in_hour >= limit {
            return Some(RhythmBlock::CeilingReached { in_hour, limit });
        }

        if let Some((elapsed_ms, remaining_ms)) =
            self.effective_rest_window(rule, account_id, now_ms)
        {
            return Some(RhythmBlock::Resting {
                elapsed_ms,
                remaining_ms,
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
        let prev_dispatch_ms = self.last_dispatch_ms;
        self.prune_hour(now_ms);
        self.hour_log.push_back(now_ms);
        self.last_dispatch_ms = now_ms;
        self.dispatch_seq = self.dispatch_seq.saturating_add(1);

        if rule.fatigue_enabled() {
            let natural_reset_gap =
                i64::from(rule.fatigue_rest_minutes).saturating_mul(30_000).max(60_000);
            if self.fatigue_until_ms > 0 {
                if now_ms >= self.fatigue_until_ms {
                    self.fatigue_cycle_index = self.fatigue_cycle_index.saturating_add(1);
                    self.work_span_started_ms = now_ms;
                    self.work_span_duration_ms = jittered_duration_ms(
                        rule.max_active_span_minutes,
                        account_id,
                        self.fatigue_cycle_index,
                        0x5350_414E,
                    );
                    self.fatigue_started_ms = 0;
                    self.fatigue_until_ms = 0;
                }
            } else if self.work_span_started_ms <= 0
                || (prev_dispatch_ms > 0
                    && now_ms.saturating_sub(prev_dispatch_ms) >= natural_reset_gap)
            {
                self.work_span_started_ms = now_ms;
                self.work_span_duration_ms = jittered_duration_ms(
                    rule.max_active_span_minutes,
                    account_id,
                    self.fatigue_cycle_index,
                    0x5350_414E,
                );
            } else {
                let span_dur = if self.work_span_duration_ms > 0 {
                    self.work_span_duration_ms
                } else {
                    i64::from(rule.max_active_span_minutes).saturating_mul(60_000)
                };
                let span_end = self.work_span_started_ms.saturating_add(span_dur);
                if now_ms >= span_end {
                    let fat_dur = jittered_duration_ms(
                        rule.fatigue_rest_minutes,
                        account_id,
                        self.fatigue_cycle_index,
                        0x4641_5449,
                    );
                    let fat_end = span_end.saturating_add(fat_dur);
                    if now_ms >= fat_end {
                        self.fatigue_cycle_index = self.fatigue_cycle_index.saturating_add(1);
                        self.work_span_started_ms = now_ms;
                        self.work_span_duration_ms = jittered_duration_ms(
                            rule.max_active_span_minutes,
                            account_id,
                            self.fatigue_cycle_index,
                            0x5350_414E,
                        );
                        self.fatigue_started_ms = 0;
                        self.fatigue_until_ms = 0;
                    } else {
                        self.fatigue_started_ms = span_end;
                        self.fatigue_until_ms = fat_end;
                    }
                }
            }
        }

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
                    self.rest_started_ms = 0;
                    self.rest_until_ms = 0;
                } else if self.rest_started_ms > 0 {
                    // Sticky traffic hit during initial soft-drain grace: shift rest end modestly
                    // (bounded at +50% of rest_dur) so the account still gets genuine quiet time
                    // after grace hard-cut without creating infinite rest loops under floor wakes.
                    let rest_dur = jittered_duration_ms(
                        rule.rest_minutes,
                        account_id,
                        self.cycle_index,
                        0x5245_5354,
                    );
                    let max_end = self
                        .rest_started_ms
                        .saturating_add(rest_dur)
                        .saturating_add(rest_dur / 2);
                    let shifted = now_ms.saturating_add(rest_dur / 2).min(max_end);
                    if shifted > self.rest_until_ms {
                        self.rest_until_ms = shifted;
                    }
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
                    self.rest_started_ms = 0;
                    self.rest_until_ms = 0;
                } else {
                    self.phase = Phase::Rest;
                    self.rest_started_ms = burst_end;
                    self.rest_until_ms = rest_end;
                    self.dispatches_in_burst = 0;
                }
            }
        }
    }

    fn is_fresh(&self, now_ms: i64) -> bool {
        let cutoff = now_ms.saturating_sub(STATE_IDLE_PRUNE_MS);
        self.last_dispatch_ms >= cutoff
            || self.rest_until_ms > now_ms
            || self.fatigue_until_ms > now_ms
    }
}

#[derive(Serialize, Deserialize)]
struct PersistedRhythmSnapshot {
    saved_at_ms: i64,
    accounts: HashMap<String, AccountRhythmState>,
}

/// Pure in-memory rhythm tracker (backed by optional throttled SQLite snapshots in [`UsageRhythmController`]).
#[derive(Debug, Default)]
pub struct RhythmTracker {
    accounts: HashMap<String, AccountRhythmState>,
    last_log_ms: HashMap<String, i64>,
}

impl RhythmTracker {
    pub fn new() -> Self {
        Self::default()
    }

    fn load_from_json(&mut self, raw: &str, now_ms: i64) {
        let Ok(snap) = serde_json::from_str::<PersistedRhythmSnapshot>(raw) else {
            return;
        };
        if now_ms.saturating_sub(snap.saved_at_ms) > STATE_IDLE_PRUNE_MS {
            return;
        }
        for (id, mut st) in snap.accounts {
            st.prune_hour(now_ms);
            if st.is_fresh(now_ms) {
                self.accounts.insert(id, st);
            }
        }
    }

    fn export_snapshot(&mut self, now_ms: i64) -> PersistedRhythmSnapshot {
        self.accounts.retain(|_, st| {
            st.prune_hour(now_ms);
            st.is_fresh(now_ms)
        });
        PersistedRhythmSnapshot {
            saved_at_ms: now_ms,
            accounts: self.accounts.clone(),
        }
    }

    fn export_json(&mut self, now_ms: i64) -> Option<String> {
        let snap = self.export_snapshot(now_ms);
        serde_json::to_string(&snap).ok()
    }

    pub fn note_dispatch(&mut self, rule: &ProviderRhythmRule, account_id: &str, now_ms: i64) {
        if account_id.is_empty() || !rule.is_effective() {
            return;
        }
        if self.accounts.len() >= STATE_PRUNE_TRIGGER_LEN {
            self.accounts.retain(|_, st| st.is_fresh(now_ms));
        }
        let state = self.accounts.entry(account_id.to_string()).or_default();
        state.record_dispatch(rule, account_id, now_ms);
    }

    /// 当本次派发被上游内容审核直接拒绝（如 403 ModelArts.81011，未进入真实推理/限速路径）时，
    /// 退回最近 120 秒内的那条小时计数与突发计数，防止高拒答客户端把健康账号的节律配额抽干。
    pub fn refund_dispatch(&mut self, account_id: &str, now_ms: i64) -> bool {
        let Some(state) = self.accounts.get_mut(account_id) else {
            return false;
        };
        let Some(&last_ts) = state.hour_log.back() else {
            return false;
        };
        if now_ms.saturating_sub(last_ts) > 120_000 {
            return false;
        }
        state.hour_log.pop_back();
        state.dispatches_in_burst = state.dispatches_in_burst.saturating_sub(1);
        true
    }

    pub fn partition_keys_with_summary<'a>(
        &self,
        items: &[(&'a str, String, bool)],
        rule: &ProviderRhythmRule,
        now_ms: i64,
    ) -> (HashSet<String>, HashSet<String>, ProviderRhythmSummary) {
        if items.is_empty() || !rule.is_effective() {
            return (
                HashSet::new(),
                HashSet::new(),
                ProviderRhythmSummary::default(),
            );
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
        let mut summary = ProviderRhythmSummary {
            eligible: total_unique,
            ..ProviderRhythmSummary::default()
        };
        let max_paceable = total_unique.saturating_sub(rule.min_active_accounts);
        if max_paceable == 0 {
            return (HashSet::new(), HashSet::new(), summary);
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
            return (HashSet::new(), HashSet::new(), summary);
        }

        if raw_blocked.len() > max_paceable {
            raw_blocked.sort_by(|a, b| {
                b.1.severity_key()
                    .cmp(&a.1.severity_key())
                    .then_with(|| a.0.cmp(b.0))
            });
            raw_blocked.truncate(max_paceable);
        }

        let mut hard_ids: HashSet<&str> = HashSet::with_capacity(raw_blocked.len());
        let mut soft_ids: HashSet<&str> = HashSet::with_capacity(raw_blocked.len());
        for (id, blk) in &raw_blocked {
            if blk.is_hard(rule) {
                hard_ids.insert(*id);
            } else {
                soft_ids.insert(*id);
            }
            match blk {
                RhythmBlock::HardCeilingReached { .. } => summary.hard_ceiling += 1,
                RhythmBlock::FatigueResting { .. } => summary.fatigue_resting += 1,
                RhythmBlock::CeilingReached { .. } => summary.ceiling += 1,
                RhythmBlock::Resting { .. } => summary.resting += 1,
                RhythmBlock::TooSoon { .. } => summary.too_soon += 1,
            }
        }
        summary.hard_blocked = hard_ids.len();
        summary.soft_draining = soft_ids.len();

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
        (hard_out, soft_out, summary)
    }

    pub fn partition_keys_for_provider<'a>(
        &self,
        items: &[(&'a str, String, bool)],
        rule: &ProviderRhythmRule,
        now_ms: i64,
    ) -> (HashSet<String>, HashSet<String>, usize, usize, usize, usize) {
        let (hard, soft, s) = self.partition_keys_with_summary(items, rule, now_ms);
        (
            hard,
            soft,
            s.eligible,
            s.hard_ceiling + s.ceiling,
            s.resting + s.fatigue_resting,
            s.too_soon,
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
        summary: ProviderRhythmSummary,
        now_ms: i64,
    ) -> Option<String> {
        let blocked = summary.hard_blocked + summary.soft_draining;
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
            "provider={provider} 拟人节律整形中：避让 {blocked}/{} 个可用账号（硬拦={}, 软排水={}；小时上限={}, 疲劳休眠={}, 休息窗={}, 间距抖动={}, 保留活跃={}）",
            summary.eligible,
            summary.hard_blocked,
            summary.soft_draining,
            summary.hard_ceiling + summary.ceiling,
            summary.fatigue_resting,
            summary.resting,
            summary.too_soon,
            summary.eligible.saturating_sub(blocked)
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
        && !matches!(account.get("banned"), Some(Value::Bool(true)))
}

/// Owned per-server usage rhythm controller (zero process-global singletons).
pub struct UsageRhythmController {
    db: Option<Db>,
    kv: KvHotConfig<RhythmConfig>,
    tracker: Mutex<RhythmTracker>,
    dirty: AtomicBool,
    last_flush_ms: AtomicI64,
}

impl std::fmt::Debug for UsageRhythmController {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UsageRhythmController")
            .field("has_db", &self.db.is_some())
            .field("kv", &self.kv)
            .field("dirty", &self.dirty.load(Ordering::Relaxed))
            .field("last_flush_ms", &self.last_flush_ms.load(Ordering::Relaxed))
            .finish()
    }
}

impl UsageRhythmController {
    pub fn new(db: Option<Db>) -> Self {
        Self::new_at(db, logging::now_ms())
    }

    pub fn new_at(db: Option<Db>, now_ms: i64) -> Self {
        let mut tracker = RhythmTracker::new();
        if let Some(ref handle) = db {
            let raw: Option<String> = handle
                .with(|conn| {
                    conn.query_row(
                        "SELECT value FROM kv WHERE key = ?1",
                        rusqlite::params![KEY_ACCOUNT_USAGE_RHYTHM_STATE],
                        |row| row.get::<_, String>(0),
                    )
                    .ok()
                })
                .flatten();
            if let Some(text) = raw.as_deref() {
                tracker.load_from_json(text, now_ms);
            }
        }
        Self {
            db: db.clone(),
            kv: KvHotConfig::new(
                db,
                KEY_ACCOUNT_USAGE_RHYTHM,
                LEGACY_KEYS_USAGE_RHYTHM,
                RhythmConfig::parse_from_kv,
            ),
            tracker: Mutex::new(tracker),
            dirty: AtomicBool::new(false),
            last_flush_ms: AtomicI64::new(now_ms),
        }
    }

    pub fn current_config(&self, now_ms: i64) -> RhythmConfig {
        self.kv.get(now_ms)
    }

    pub fn invalidate(&self) {
        self.kv.invalidate();
    }

    pub fn note_dispatch(&self, provider: &str, account_id: &str, now_ms: i64) {
        if account_id.is_empty() || provider.trim().is_empty() {
            return;
        }
        let cfg = self.current_config(now_ms);
        let Some(rule) = cfg.rule_for(provider) else {
            return;
        };
        {
            let mut guard = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
            guard.note_dispatch(rule, account_id, now_ms);
        }
        self.dirty.store(true, Ordering::Release);
        self.maybe_schedule_persist(now_ms);
    }

    pub fn refund_dispatch(&self, provider: &str, account_id: &str, now_ms: i64) {
        if account_id.is_empty() || provider.trim().is_empty() {
            return;
        }
        let cfg = self.current_config(now_ms);
        if cfg.rule_for(provider).is_none() {
            return;
        }
        let refunded = {
            let mut guard = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
            guard.refund_dispatch(account_id, now_ms)
        };
        if refunded {
            self.dirty.store(true, Ordering::Release);
        }
    }

    fn maybe_schedule_persist(&self, now_ms: i64) {
        let Some(ref db) = self.db else {
            return;
        };
        if !self.dirty.load(Ordering::Acquire) {
            return;
        }
        let prev = self.last_flush_ms.load(Ordering::Acquire);
        if now_ms.saturating_sub(prev) < PERSIST_FLUSH_INTERVAL_MS {
            return;
        }
        if self
            .last_flush_ms
            .compare_exchange(prev, now_ms, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        self.dirty.store(false, Ordering::Release);
        let snap = {
            let mut guard = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
            guard.export_snapshot(now_ms)
        };
        let db_owned = db.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn_blocking(move || {
                if let Ok(json_text) = serde_json::to_string(&snap) {
                    persist_state_payload(&db_owned, &json_text);
                }
            });
        }
    }

    /// Synchronously persist current rhythm state to SQLite (used by graceful shutdown and tests).
    pub fn flush_state_sync(&self, now_ms: i64) {
        let Some(ref db) = self.db else {
            return;
        };
        let payload = {
            let mut guard = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
            guard.export_json(now_ms)
        };
        if let Some(json_text) = payload {
            persist_state_payload(db, &json_text);
            self.dirty.store(false, Ordering::Release);
            self.last_flush_ms.store(now_ms, Ordering::Release);
        }
    }

    fn tag_items<'a>(
        cfg: &RhythmConfig,
        grouped: HashMap<&'a str, Vec<(&'a str, String)>>,
    ) -> HashMap<&'a str, Vec<(&'a str, String, bool)>> {
        let needs_unsub = grouped
            .keys()
            .any(|p| cfg.rule_for(p).is_some_and(ProviderRhythmRule::uses_unsubscribed));
        if needs_unsub {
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
        }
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
        let resolved = Self::tag_items(cfg, grouped);

        let mut hard_out = HashSet::new();
        let mut soft_out = HashSet::new();
        let mut logs: Vec<String> = Vec::new();
        {
            let mut guard = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
            for (provider, items) in resolved {
                let Some(rule) = cfg.rule_for(provider) else {
                    continue;
                };
                let (hard_keys, soft_keys, summary) =
                    guard.partition_keys_with_summary(&items, rule, now_ms);
                if !hard_keys.is_empty() || !soft_keys.is_empty() {
                    hard_out.extend(hard_keys);
                    soft_out.extend(soft_keys);
                    if let Some(msg) = guard.maybe_format_summary(provider, summary, now_ms) {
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

    pub(crate) fn probe_provider(
        &self,
        snapshot: &RoutingSnapshot,
        provider: &str,
        excluded_already: &HashSet<String>,
        now_ms: i64,
    ) -> Option<(HashSet<String>, HashSet<String>, ProviderRhythmSummary)> {
        let cfg = self.current_config(now_ms);
        let rule = cfg.rule_for(provider)?;
        let list = snapshot.by_provider.get(provider)?;
        let items: Vec<(&str, String)> = list
            .iter()
            .filter(|acc| account_eligible_for_rhythm_pool(acc))
            .filter_map(|acc| routing::account_id(acc))
            .filter(|id| !excluded_already.contains(*id))
            .map(|id| (id, id.to_string()))
            .collect();
        let mut grouped = HashMap::new();
        grouped.insert(provider, items);
        let resolved = Self::tag_items(&cfg, grouped);
        let tagged = resolved.get(provider)?;
        let guard = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
        Some(guard.partition_keys_with_summary(tagged, rule, now_ms))
    }

    pub fn config_probe_json(&self, now_ms: i64) -> Value {
        let cfg = self.current_config(now_ms);
        let mut map = serde_json::Map::new();
        for (prov, rule) in &cfg.providers {
            map.insert(
                prov.clone(),
                json!({
                    "maxPerHour": rule.max_per_hour,
                    "hardMaxPerHour": rule.hard_max_per_hour,
                    "unsubscribedMaxPerHour": rule.unsubscribed_max_per_hour,
                    "unsubscribedHardMaxPerHour": rule.unsubscribed_hard_max_per_hour,
                    "burstMinutes": rule.burst_minutes,
                    "restMinutes": rule.rest_minutes,
                    "maxActiveSpanMinutes": rule.max_active_span_minutes,
                    "fatigueRestMinutes": rule.fatigue_rest_minutes,
                    "minIntervalMs": rule.min_interval_ms,
                    "jitterMaxMs": rule.jitter_max_ms,
                    "minActiveAccounts": rule.min_active_accounts,
                    "hardCut": rule.hard_cut,
                    "softDrainGraceMinutes": rule.soft_drain_grace_minutes,
                }),
            );
        }
        json!({ "enabled": cfg.is_active(), "providers": map })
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

fn persist_state_payload(db: &Db, json_text: &str) {
    let _ = db.with_mut(|conn| {
        conn.execute(
            "INSERT INTO kv(key, value) VALUES (?1, ?2) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            rusqlite::params![KEY_ACCOUNT_USAGE_RHYTHM_STATE, json_text],
        )
    });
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
                        "maxActiveSpanMinutes": 180,
                        "fatigueRestMinutes": 120,
                        "minIntervalMs": 1500,
                        "jitterMaxMs": 3500,
                        "minActiveAccounts": 40,
                        "softDrainGraceMinutes": 8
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
        assert_eq!(oa.max_active_span_minutes, 180);
        assert_eq!(oa.fatigue_rest_minutes, 120);
        assert_eq!(oa.min_interval_ms, 1_500);
        assert_eq!(oa.jitter_max_ms, 3_500);
        assert_eq!(oa.min_active_accounts, 40);
        assert_eq!(oa.soft_drain_grace_minutes, 8);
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
    fn burst_then_rest_escalates_from_soft_to_hard_after_bounded_grace() {
        let mut tracker = RhythmTracker::new();
        let rule = ProviderRhythmRule {
            enabled: true,
            burst_minutes: 10,
            rest_minutes: 10,
            min_active_accounts: 0,
            hard_cut: false,
            soft_drain_grace_minutes: 3,
            ..Default::default()
        };
        let t0 = 1_700_000_000_000i64;
        tracker.note_dispatch(&rule, "acc-1", t0);
        tracker.note_dispatch(&rule, "acc-1", t0 + 60_000);

        let burst_dur = tracker.accounts.get("acc-1").unwrap().burst_duration_ms;
        let burst_end = t0 + burst_dur;
        let items = vec![("acc-1", "acc-1".to_string(), false)];

        // Before burst ends -> awake
        let (h0, s0, _) = tracker.partition_keys_with_summary(&items, &rule, burst_end - 1_000);
        assert!(h0.is_empty() && s0.is_empty());

        // 1m into rest (< 3m grace) -> soft drain
        let (h1, s1, sum1) =
            tracker.partition_keys_with_summary(&items, &rule, burst_end + 60_000);
        assert!(h1.is_empty());
        assert!(s1.contains("acc-1"));
        assert_eq!(sum1.resting, 1);

        // 4m into rest (>= 3m grace) -> escalated to hard cut
        let (h2, s2, sum2) =
            tracker.partition_keys_with_summary(&items, &rule, burst_end + 4 * 60_000);
        assert!(h2.contains("acc-1"));
        assert!(s2.is_empty());
        assert_eq!(sum2.resting, 1);

        // After rest ends -> recovered
        let (h3, s3, _) =
            tracker.partition_keys_with_summary(&items, &rule, burst_end + 15 * 60_000);
        assert!(h3.is_empty() && s3.is_empty());
    }

    #[test]
    fn fatigue_dormancy_triggers_long_rest_and_survives_restart_via_sqlite() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("rhythm-fatigue.db")).unwrap();
        assert!(schema::is_reserved(KEY_ACCOUNT_USAGE_RHYTHM_STATE));
        let t0 = 1_700_000_000_000i64;
        db.with(|conn| {
            let val = r#"{"enabled":true,"providers":{"officeace":{"enabled":true,"maxActiveSpanMinutes":60,"fatigueRestMinutes":120,"softDrainGraceMinutes":5,"minActiveAccounts":0}}}"#;
            conn.execute(
                "INSERT INTO kv(key, value) VALUES (?1, ?2)",
                rusqlite::params![KEY_ACCOUNT_USAGE_RHYTHM, val],
            )
            .unwrap();
        });

        let ctrl1 = UsageRhythmController::new_at(Some(db.clone()), t0);
        ctrl1.note_dispatch("officeace", "oa-fat-1", t0);
        ctrl1.note_dispatch("officeace", "oa-fat-1", t0 + 30 * 60_000);
        ctrl1.flush_state_sync(t0 + 30 * 60_000);

        // Simulate process restart by constructing a brand new controller from the same DB.
        let ctrl2 = UsageRhythmController::new_at(Some(db), t0 + 80 * 60_000);
        let cfg = ctrl2.current_config(t0 + 80 * 60_000);
        let rule = cfg.rule_for("officeace").unwrap();
        let items = vec![("oa-fat-1", "oa-fat-1".to_string(), false)];
        let guard = ctrl2.tracker.lock().unwrap();
        let (hard, soft, summary) =
            guard.partition_keys_with_summary(&items, rule, t0 + 80 * 60_000);
        assert_eq!(summary.fatigue_resting, 1);
        assert!(hard.contains("oa-fat-1"), "past 5m grace should be hard-dormant after restart");
        assert!(soft.is_empty());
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

    #[test]
    fn refund_dispatch_reverts_recent_content_reject_and_ignores_stale_entries() {
        let mut tracker = RhythmTracker::new();
        let rule = ProviderRhythmRule {
            enabled: true,
            max_per_hour: 2,
            burst_minutes: 30,
            rest_minutes: 10,
            min_active_accounts: 0,
            ..Default::default()
        };
        let t0 = 1_700_000_000_000i64;
        tracker.note_dispatch(&rule, "oa-1", t0);
        tracker.note_dispatch(&rule, "oa-1", t0 + 1_000);
        assert_eq!(tracker.accounts["oa-1"].hour_log.len(), 2);
        assert_eq!(tracker.accounts["oa-1"].dispatches_in_burst, 2);

        // 2s later 403 ModelArts.81011 returns -> refund removes last dispatch
        assert!(tracker.refund_dispatch("oa-1", t0 + 3_000));
        assert_eq!(tracker.accounts["oa-1"].hour_log.len(), 1);
        assert_eq!(tracker.accounts["oa-1"].dispatches_in_burst, 1);

        // Stale refund (>120s after dispatch) must NOT pop unrelated older dispatches
        assert!(!tracker.refund_dispatch("oa-1", t0 + 200_000));
        assert_eq!(tracker.accounts["oa-1"].hour_log.len(), 1);
    }
}
