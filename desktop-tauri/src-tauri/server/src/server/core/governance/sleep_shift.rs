//! Deterministic cohort sleep shift controller (`kv.accountSleepShift`, disabled by default).
//!
//! Deterministically assigns each account:
//! - Optional weekly full-day dormancy (`offDaysPerWeek`, with weekend bias),
//! - Continuous daily sleep window (`sleepHours` + optional `sleepDurationJitterMinutes`),
//! - Optional daily-jittered intraday break cycles (`dutyCycleMinutes` / `restMinutes`),
//! while preserving a `minActiveAccounts` safety floor with daily-rotated night-shift priority
//! (eliminating permanent insomniac cohorts) and bounded soft-drain grace (`softDrainGraceMinutes`).

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use serde_json::{json, Value};

use super::kv_cache::{fnv1a_64, KvHotConfig};
use crate::server::core::account_store::RoutingSnapshot;
use crate::server::core::{beijing, routing, routing_groups};
use crate::server::db::Db;
use crate::server::errors::GatewayError;
use crate::server::logging;

/// Primary KV key for sleep shift configuration (registered in `db::schema::RESERVED_KV_KEYS`).
pub const KEY_ACCOUNT_SLEEP_SHIFT: &str = "accountSleepShift";
const LEGACY_KEYS_SLEEP_SHIFT: &[&str] = &[];

const LOG_THROTTLE_MS: i64 = 60_000;
const DEFAULT_SOFT_DRAIN_GRACE_MINUTES: u32 = 15;
const MAX_SOFT_DRAIN_GRACE_MINUTES: u32 = 180;
const MAX_SLEEP_DURATION_JITTER_MINUTES: u32 = 180;

/// Classification of why an account is currently in a sleep/rest window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SleepKind {
    OffDay,
    NightSleep,
    IntradayBreak,
}

impl SleepKind {
    /// Protection priority when `minActiveAccounts` must force-wake accounts:
    /// preserve full-day off-days first, then continuous night sleep, sacrificing intraday breaks first.
    fn keep_priority(self) -> u8 {
        match self {
            SleepKind::OffDay => 3,
            SleepKind::NightSleep => 2,
            SleepKind::IntradayBreak => 1,
        }
    }
}

/// Active sleep/rest match returned by [`raw_sleep_match`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SleepWindowMatch {
    pub kind: SleepKind,
    pub elapsed_mins: u32,
    pub remaining_mins: u32,
    pub shift_day: i64,
}

impl SleepWindowMatch {
    /// Whether this sleep match should hard-evict existing sticky sessions (instead of soft-draining).
    pub fn is_hard(self, rule: &ProviderSleepRule) -> bool {
        if rule.hard_cut {
            return true;
        }
        if rule.soft_drain_grace_minutes == 0 {
            return false;
        }
        let grace = match self.kind {
            SleepKind::IntradayBreak => {
                let total = self.elapsed_mins.saturating_add(self.remaining_mins);
                let half = (total / 2).max(1);
                rule.soft_drain_grace_minutes.min(half)
            }
            SleepKind::NightSleep | SleepKind::OffDay => rule.soft_drain_grace_minutes,
        };
        self.elapsed_mins >= grace
    }
}

/// Background auto-checkin window adjustment for sleep-aware alignment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckinWindowAdjustment {
    Keep,
    SkipOffDay,
    DeferWindow(i64, i64),
}

/// Per-provider sleep shift live probe summary.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProviderSleepSummary {
    pub eligible: usize,
    pub hard_sleeping: usize,
    pub soft_draining: usize,
    pub off_day: usize,
    pub night_sleep: usize,
    pub intraday_break: usize,
}

/// Per-provider deterministic sleep shift rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProviderSleepRule {
    pub enabled: bool,
    /// Continuous sleep window duration in hours (`0` = disabled, `1..=20`).
    pub sleep_hours: u32,
    /// Optional per-account/day sleep duration jitter span in minutes (`0` = fixed `sleep_hours`, `1..=180`).
    pub sleep_duration_jitter_minutes: u32,
    /// Window start in Beijing hour (`0..=23`).
    pub window_start_bj_hour: u32,
    /// Total stagger span across cohorts (`sleep_hours..=24`).
    pub window_span_hours: u32,
    /// Safety floor of awake active accounts retained per provider.
    pub min_active_accounts: usize,
    /// Optional intraday cycle length in minutes (`< 10` or `rest_minutes == 0` disables).
    pub duty_cycle_minutes: u32,
    /// Optional rest minutes per cycle (`< duty_cycle_minutes`).
    pub rest_minutes: u32,
    /// Optional whole-day dormancy days per week (`0..=6`, `0` = disabled).
    pub off_days_per_week: u32,
    /// When `true` (default), weekly off-days bias ~2x toward Saturday/Sunday while still spreading across weekdays.
    pub weekend_off_bias: bool,
    /// `true` = immediate hard eviction (migrates sticky sessions at minute 0);
    /// `false` = bounded soft-drain for `soft_drain_grace_minutes`, then hard eviction.
    pub hard_cut: bool,
    /// Bounded soft-drain grace minutes when `hard_cut == false` (default `15`; `0` = legacy unbounded soft-drain).
    pub soft_drain_grace_minutes: u32,
    /// When `true` (default), background balance queries skip sleeping accounts and nighttime auto-checkin shifts to awake hours.
    pub align_background_tasks: bool,
    /// When `true` (default `false`), accounts on a weekly `OffDay` skip auto-checkin for full 24h zero-API silence.
    pub skip_off_day_checkin: bool,
}

impl Default for ProviderSleepRule {
    fn default() -> Self {
        Self {
            enabled: false,
            sleep_hours: 0,
            sleep_duration_jitter_minutes: 0,
            window_start_bj_hour: 0,
            window_span_hours: 0,
            min_active_accounts: 0,
            duty_cycle_minutes: 0,
            rest_minutes: 0,
            off_days_per_week: 0,
            weekend_off_bias: true,
            hard_cut: false,
            soft_drain_grace_minutes: DEFAULT_SOFT_DRAIN_GRACE_MINUTES,
            align_background_tasks: true,
            skip_off_day_checkin: false,
        }
    }
}

impl ProviderSleepRule {
    pub fn is_effective(&self) -> bool {
        self.enabled
            && (self.sleep_hours > 0
                || self.off_days_per_week > 0
                || (self.duty_cycle_minutes >= 10
                    && self.rest_minutes > 0
                    && self.rest_minutes < self.duty_cycle_minutes))
    }
}

/// Parsed sleep shift configuration across providers (`enabled == false` = no-op).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SleepShiftConfig {
    pub enabled: bool,
    pub providers: HashMap<String, ProviderSleepRule>,
}

impl SleepShiftConfig {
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
            let raw_sleep = parse_u64(obj.get("sleepHours")).unwrap_or(0);
            let sleep_hours = if raw_sleep == 0 {
                0
            } else {
                raw_sleep.clamp(1, 20) as u32
            };
            let sleep_duration_jitter_minutes = parse_u64(
                obj.get("sleepDurationJitterMinutes")
                    .or_else(|| obj.get("sleepJitterMinutes")),
            )
            .unwrap_or(0)
            .min(u64::from(MAX_SLEEP_DURATION_JITTER_MINUTES))
                as u32;
            let window_start_bj_hour =
                parse_u64(obj.get("windowStartBjHour")).unwrap_or(0).min(23) as u32;
            let raw_span = parse_u64(obj.get("windowSpanHours")).unwrap_or(sleep_hours as u64);
            let window_span_hours = if sleep_hours > 0 {
                (raw_span as u32).clamp(sleep_hours, 24)
            } else {
                (raw_span as u32).min(24)
            };
            let min_active_accounts =
                parse_u64(obj.get("minActiveAccounts")).unwrap_or(0) as usize;
            let raw_duty = parse_u64(obj.get("dutyCycleMinutes")).unwrap_or(0) as u32;
            let raw_rest = parse_u64(obj.get("restMinutes")).unwrap_or(0) as u32;
            let (duty_cycle_minutes, rest_minutes) =
                if raw_duty >= 10 && raw_rest > 0 && raw_rest < raw_duty {
                    (raw_duty, raw_rest)
                } else {
                    (0, 0)
                };
            let off_days_per_week = parse_u64(obj.get("offDaysPerWeek"))
                .unwrap_or(0)
                .min(6) as u32;
            let weekend_off_bias = obj
                .get("weekendOffBias")
                .and_then(Value::as_bool)
                .unwrap_or(true);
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
            let align_background_tasks = obj
                .get("alignBackgroundTasks")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let skip_off_day_checkin = obj
                .get("skipOffDayCheckin")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let rule = ProviderSleepRule {
                enabled,
                sleep_hours,
                sleep_duration_jitter_minutes,
                window_start_bj_hour,
                window_span_hours,
                min_active_accounts,
                duty_cycle_minutes,
                rest_minutes,
                off_days_per_week,
                weekend_off_bias,
                hard_cut,
                soft_drain_grace_minutes,
                align_background_tasks,
                skip_off_day_checkin,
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

    pub fn rule_for(&self, provider: &str) -> Option<&ProviderSleepRule> {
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

fn fnv1a_64_day(account_id: &str, bj_day: i64) -> u64 {
    let mut hash = fnv1a_64(account_id.as_bytes());
    hash ^= 0xff;
    hash = hash.wrapping_mul(0x0100_0000_01b3);
    for byte in bj_day.to_le_bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

fn jittered_mins(base: u32, account_id: &str, bj_day: i64, salt: i64, min_permille: u64, span_permille: u64) -> u32 {
    if base == 0 || span_permille == 0 {
        return base;
    }
    let hash = fnv1a_64_day(account_id, bj_day ^ salt);
    let permille = min_permille.saturating_add(hash % span_permille);
    ((u64::from(base).saturating_mul(permille)) / 1000).max(1) as u32
}

/// Deterministic weekly off-day check (`1970-01-01` was Thursday = weekday 3 in 0=Mon..6=Sun).
pub fn is_off_day(account_id: &str, rule: &ProviderSleepRule, bj_day: i64) -> bool {
    if account_id.is_empty() || rule.off_days_per_week == 0 {
        return false;
    }
    let off_count = rule.off_days_per_week.min(6) as usize;
    let shifted = bj_day.saturating_add(3);
    let bj_week = shifted.div_euclid(7);
    let weekday = shifted.rem_euclid(7) as u8;

    let mut ranked: [(u64, u8); 7] = [(0, 0); 7];
    for d in 0u8..7 {
        let raw = fnv1a_64_day(account_id, bj_week.wrapping_mul(16).wrapping_add(i64::from(d))) % 10_000;
        let key = if rule.weekend_off_bias && d >= 5 {
            raw / 2
        } else {
            raw
        };
        ranked[d as usize] = (key, d);
    }
    ranked.sort_unstable();
    ranked.iter().take(off_count).any(|&(_, d)| d == weekday)
}

fn night_window_bounds(
    account_id: &str,
    rule: &ProviderSleepRule,
    shift_day: i64,
) -> Option<(u32, u32)> {
    if account_id.is_empty() || !rule.enabled || rule.sleep_hours == 0 {
        return None;
    }
    let hash_id = fnv1a_64(account_id.as_bytes());
    let base_sleep_mins = rule.sleep_hours * 60;
    let sleep_mins = if rule.sleep_duration_jitter_minutes > 0 {
        let span = u64::from(rule.sleep_duration_jitter_minutes);
        let half = (span / 2) as i64;
        let delta = (fnv1a_64_day(account_id, shift_day ^ 0x4455_5241) % (span + 1)) as i64 - half;
        (i64::from(base_sleep_mins).saturating_add(delta)).clamp(60, 20 * 60) as u32
    } else {
        base_sleep_mins
    };
    let span_mins = rule.window_span_hours.max(rule.sleep_hours).min(24) * 60;
    let stagger_range = span_mins.saturating_sub(base_sleep_mins);
    let base_off = if stagger_range > 0 {
        (hash_id % u64::from(stagger_range + 1)) as u32
    } else {
        0
    };
    let jitter_min = (fnv1a_64_day(account_id, shift_day) % 30) as u32;
    let start_min = (rule.window_start_bj_hour * 60 + base_off + jitter_min) % 1440;
    Some((start_min, sleep_mins))
}

fn night_sleep_match(
    account_id: &str,
    rule: &ProviderSleepRule,
    now_ms: i64,
) -> Option<SleepWindowMatch> {
    if account_id.is_empty() || !rule.enabled || rule.sleep_hours == 0 {
        return None;
    }
    let bj_ms = now_ms.saturating_add(beijing::OFFSET_MS);
    let shift_day = bj_ms
        .saturating_sub(i64::from(rule.window_start_bj_hour) * 3_600_000)
        .div_euclid(beijing::DAY_MS);
    let minute_of_day = (bj_ms.rem_euclid(beijing::DAY_MS) / 60_000) as u32;
    let (start_min, sleep_mins) = night_window_bounds(account_id, rule, shift_day)?;
    let elapsed = (minute_of_day + 1440 - start_min) % 1440;
    if elapsed < sleep_mins {
        return Some(SleepWindowMatch {
            kind: SleepKind::NightSleep,
            elapsed_mins: elapsed,
            remaining_mins: sleep_mins - elapsed,
            shift_day,
        });
    }
    None
}

fn is_in_provider_night_cohort_span(rule: &ProviderSleepRule, ts_ms: i64) -> bool {
    if !rule.enabled || rule.sleep_hours == 0 {
        return false;
    }
    let bj_ms = ts_ms.saturating_add(beijing::OFFSET_MS);
    let minute_of_day = (bj_ms.rem_euclid(beijing::DAY_MS) / 60_000) as u32;
    let win_start = rule.window_start_bj_hour * 60;
    let span_mins = rule.window_span_hours.max(rule.sleep_hours).min(24) * 60;
    let elapsed = (minute_of_day + 1440 - win_start) % 1440;
    elapsed < span_mins
}

/// Pure function evaluating the active sleep/rest window (kind, elapsed, remaining) for `account_id`.
pub fn raw_sleep_match(
    account_id: &str,
    rule: &ProviderSleepRule,
    now_ms: i64,
) -> Option<SleepWindowMatch> {
    if account_id.is_empty() || !rule.is_effective() {
        return None;
    }
    let bj_ms = now_ms.saturating_add(beijing::OFFSET_MS);
    let bj_day = bj_ms.div_euclid(beijing::DAY_MS);
    let minute_of_day = (bj_ms.rem_euclid(beijing::DAY_MS) / 60_000) as u32;

    if rule.off_days_per_week > 0 && is_off_day(account_id, rule, bj_day) {
        return Some(SleepWindowMatch {
            kind: SleepKind::OffDay,
            elapsed_mins: minute_of_day,
            remaining_mins: 1440u32.saturating_sub(minute_of_day).max(1),
            shift_day: bj_day,
        });
    }

    if let Some(night) = night_sleep_match(account_id, rule, now_ms) {
        return Some(night);
    }

    if rule.duty_cycle_minutes >= 10
        && rule.rest_minutes > 0
        && rule.rest_minutes < rule.duty_cycle_minutes
    {
        let duty = jittered_mins(rule.duty_cycle_minutes, account_id, bj_day, 0x4455_5459, 850, 301).max(10);
        let rest = jittered_mins(rule.rest_minutes, account_id, bj_day, 0x4252_454B, 800, 401)
            .clamp(1, duty.saturating_sub(1));
        let phase_offset = (fnv1a_64_day(account_id, bj_day ^ 0x5048_4153) % u64::from(duty)) as u32;
        let phase = (minute_of_day + phase_offset) % duty;
        let active_mins = duty - rest;
        if phase >= active_mins {
            return Some(SleepWindowMatch {
                kind: SleepKind::IntradayBreak,
                elapsed_mins: phase - active_mins,
                remaining_mins: duty - phase,
                shift_day: bj_day,
            });
        }
    }

    None
}

/// Pure function evaluating remaining sleep/rest minutes for `account_id` at `now_ms`.
pub fn raw_sleep_remaining_mins(
    account_id: &str,
    rule: &ProviderSleepRule,
    now_ms: i64,
) -> Option<u32> {
    raw_sleep_match(account_id, rule, now_ms).map(|m| m.remaining_mins)
}

/// Partition sleeping accounts into `(hard_ids, soft_ids, summary)` while respecting `min_active_accounts`.
///
/// When `raw_sleeping.len() > max_sleepable`, retains accounts by `(SleepKind::keep_priority,
/// daily_rotated_keep_rank)` so off-days and night-sleep are protected over intraday breaks, and
/// night-shift floor duty rotates cleanly across days instead of starving the earliest-sleeping cohort.
pub fn partition_sleeping_ids_for_provider(
    account_ids: &[&str],
    rule: &ProviderSleepRule,
    now_ms: i64,
) -> (HashSet<String>, HashSet<String>, ProviderSleepSummary) {
    if account_ids.is_empty() || !rule.is_effective() {
        return (HashSet::new(), HashSet::new(), ProviderSleepSummary::default());
    }
    let mut unique_ids: Vec<&str> = Vec::with_capacity(account_ids.len());
    let mut seen: HashSet<&str> = HashSet::with_capacity(account_ids.len());
    for &id in account_ids {
        if !id.is_empty() && seen.insert(id) {
            unique_ids.push(id);
        }
    }
    let eligible = unique_ids.len();
    let max_sleepable = eligible.saturating_sub(rule.min_active_accounts);
    if max_sleepable == 0 {
        return (
            HashSet::new(),
            HashSet::new(),
            ProviderSleepSummary {
                eligible,
                ..ProviderSleepSummary::default()
            },
        );
    }

    let mut raw_sleeping: Vec<(&str, SleepWindowMatch)> = unique_ids
        .iter()
        .filter_map(|&id| raw_sleep_match(id, rule, now_ms).map(|m| (id, m)))
        .collect();

    if raw_sleeping.len() > max_sleepable {
        raw_sleeping.sort_by(|a, b| {
            let key_a = (
                a.1.kind.keep_priority(),
                fnv1a_64_day(a.0, a.1.shift_day ^ 0x5741_4B45),
            );
            let key_b = (
                b.1.kind.keep_priority(),
                fnv1a_64_day(b.0, b.1.shift_day ^ 0x5741_4B45),
            );
            key_b.cmp(&key_a).then_with(|| a.0.cmp(b.0))
        });
        raw_sleeping.truncate(max_sleepable);
    }

    let mut hard = HashSet::new();
    let mut soft = HashSet::new();
    let mut summary = ProviderSleepSummary {
        eligible,
        ..ProviderSleepSummary::default()
    };
    for (id, m) in raw_sleeping {
        match m.kind {
            SleepKind::OffDay => summary.off_day += 1,
            SleepKind::NightSleep => summary.night_sleep += 1,
            SleepKind::IntradayBreak => summary.intraday_break += 1,
        }
        if m.is_hard(rule) {
            hard.insert(id.to_string());
        } else {
            soft.insert(id.to_string());
        }
    }
    summary.hard_sleeping = hard.len();
    summary.soft_draining = soft.len();
    (hard, soft, summary)
}

/// Select accounts to put into sleep shift while respecting `min_active_accounts`.
pub fn sleeping_ids_for_provider(
    account_ids: &[&str],
    rule: &ProviderSleepRule,
    now_ms: i64,
) -> HashSet<String> {
    let (mut hard, soft, _) = partition_sleeping_ids_for_provider(account_ids, rule, now_ms);
    hard.extend(soft);
    hard
}

/// Explicit 503 returned when all enabled candidates are in sleep shift.
pub fn sleep_shift_error(sleeping_count: usize) -> GatewayError {
    GatewayError::with_status(
        503,
        format!(
            "当前路由内所有可用账号均处于作息睡眠窗口（已避让 {sleeping_count} 个账号），等待作息轮换唤醒"
        ),
    )
    .with_code("sleep_shift_active")
}

fn account_eligible_for_sleep_pool(account: &Value) -> bool {
    !matches!(account.get("enabled"), Some(Value::Bool(false)))
        && !matches!(account.get("hasCredentials"), Some(Value::Bool(false)))
        && !matches!(account.get("needsRelogin"), Some(Value::Bool(true)))
        && !matches!(account.get("banned"), Some(Value::Bool(true)))
}

fn should_emit_throttled_log(last_ts: Option<i64>, now_ms: i64) -> bool {
    last_ts.is_none_or(|last| now_ms.abs_diff(last) >= LOG_THROTTLE_MS as u64)
}

/// Owned per-server sleep shift controller (zero process-global singletons).
#[derive(Debug)]
pub struct SleepShiftController {
    kv: KvHotConfig<SleepShiftConfig>,
    last_log_ms: Mutex<HashMap<String, i64>>,
}

impl SleepShiftController {
    pub fn new(db: Option<Db>) -> Self {
        Self {
            kv: KvHotConfig::new(
                db,
                KEY_ACCOUNT_SLEEP_SHIFT,
                LEGACY_KEYS_SLEEP_SHIFT,
                SleepShiftConfig::parse_from_kv,
            ),
            last_log_ms: Mutex::new(HashMap::new()),
        }
    }

    pub fn current_config(&self, now_ms: i64) -> SleepShiftConfig {
        self.kv.get(now_ms)
    }

    pub fn invalidate(&self) {
        self.kv.invalidate();
    }

    fn maybe_log_sleep_summary(&self, provider: &str, summary: ProviderSleepSummary, now_ms: i64) {
        let sleeping = summary.hard_sleeping + summary.soft_draining;
        if sleeping == 0 {
            return;
        }
        let line = {
            let mut map = self.last_log_ms.lock().unwrap_or_else(|e| e.into_inner());
            let allow = should_emit_throttled_log(map.get(provider).copied(), now_ms);
            if allow {
                map.insert(provider.to_string(), now_ms);
                Some(format!(
                    "provider={provider} 作息轮班中：避让 {sleeping}/{} 个可用账号（硬休眠={}, 软排水={}；休假日={}, 夜间睡眠={}, 日内小憩={}；保留清醒 {} 个）",
                    summary.eligible,
                    summary.hard_sleeping,
                    summary.soft_draining,
                    summary.off_day,
                    summary.night_sleep,
                    summary.intraday_break,
                    summary.eligible.saturating_sub(sleeping)
                ))
            } else {
                None
            }
        };
        if let Some(msg) = line {
            logging::log("[SleepShift]", &msg);
        }
    }

    /// Partition sleeping accounts into `(hard_ids, soft_ids)` for `providers`.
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
        let mut hard = HashSet::new();
        let mut soft = HashSet::new();
        let mut logs: Vec<(&str, ProviderSleepSummary)> = Vec::new();
        for &provider in providers {
            let Some(rule) = cfg.rule_for(provider) else {
                continue;
            };
            let Some(list) = snapshot.by_provider.get(provider) else {
                continue;
            };
            let eligible_ids: Vec<&str> = list
                .iter()
                .filter(|account| account_eligible_for_sleep_pool(account))
                .filter_map(|account| routing::account_id(account))
                .filter(|id| !excluded_already.contains(*id))
                .collect();
            if eligible_ids.is_empty() {
                continue;
            }
            let (p_hard, p_soft, summary) =
                partition_sleeping_ids_for_provider(&eligible_ids, rule, now_ms);
            if !p_hard.is_empty() || !p_soft.is_empty() {
                logs.push((provider, summary));
                hard.extend(p_hard);
                soft.extend(p_soft);
            }
        }
        for (provider, summary) in logs {
            self.maybe_log_sleep_summary(provider, summary, now_ms);
        }
        (hard, soft)
    }

    /// Read-only probe breakdown for `GET /api/routing/scheduler`.
    pub(crate) fn probe_provider(
        &self,
        snapshot: &RoutingSnapshot,
        provider: &str,
        excluded_already: &HashSet<String>,
        now_ms: i64,
    ) -> Option<(HashSet<String>, HashSet<String>, ProviderSleepSummary)> {
        let cfg = self.current_config(now_ms);
        let rule = cfg.rule_for(provider)?;
        let list = snapshot.by_provider.get(provider)?;
        let eligible_ids: Vec<&str> = list
            .iter()
            .filter(|account| account_eligible_for_sleep_pool(account))
            .filter_map(|account| routing::account_id(account))
            .filter(|id| !excluded_already.contains(*id))
            .collect();
        Some(partition_sleeping_ids_for_provider(&eligible_ids, rule, now_ms))
    }

    #[cfg(test)]
    pub(crate) fn sleeping_account_ids_for_providers(
        &self,
        snapshot: &RoutingSnapshot,
        providers: &[&str],
        excluded_already: &HashSet<String>,
        now_ms: i64,
    ) -> HashSet<String> {
        let (mut hard, soft) =
            self.partition_account_ids_for_providers(snapshot, providers, excluded_already, now_ms);
        hard.extend(soft);
        hard
    }

    /// Partition sleeping accounts into `(hard_attempt_keys, soft_attempt_keys)`.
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
        let mut by_provider: HashMap<&str, Vec<(&Value, &str, String)>> = HashMap::new();
        for account in accounts {
            let provider = routing::provider_of(account);
            if cfg.rule_for(provider).is_none() || !account_eligible_for_sleep_pool(account) {
                continue;
            }
            let Some(id) = routing::account_id(account) else {
                continue;
            };
            let key = routing_groups::attempt_key(account);
            if excluded_attempt_keys.contains(&key) {
                continue;
            }
            by_provider
                .entry(provider)
                .or_default()
                .push((account, id, key));
        }
        let mut hard = HashSet::new();
        let mut soft = HashSet::new();
        for (provider, items) in by_provider {
            let Some(rule) = cfg.rule_for(provider) else {
                continue;
            };
            let ids: Vec<&str> = items.iter().map(|(_, id, _)| *id).collect();
            let (hard_ids, soft_ids, summary) =
                partition_sleeping_ids_for_provider(&ids, rule, now_ms);
            if !hard_ids.is_empty() || !soft_ids.is_empty() {
                self.maybe_log_sleep_summary(provider, summary, now_ms);
                for (_, id, key) in items {
                    if hard_ids.contains(id) {
                        hard.insert(key);
                    } else if soft_ids.contains(id) {
                        soft.insert(key);
                    }
                }
            }
        }
        (hard, soft)
    }

    pub fn sleeping_attempt_keys(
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

    pub fn sleeping_account_ids_for_accounts(
        &self,
        accounts: &[Value],
        now_ms: i64,
    ) -> HashSet<String> {
        self.sleeping_account_ids_filtered(accounts, now_ms, false)
    }

    /// Sleeping account IDs eligible for background-task silence (`usage_query` / `auto_checkin` makeup).
    /// Respects `alignBackgroundTasks` (default `true`).
    pub fn sleeping_account_ids_for_background<V: std::borrow::Borrow<Value>>(
        &self,
        accounts: &[V],
        now_ms: i64,
    ) -> HashSet<String> {
        self.sleeping_account_ids_filtered(accounts, now_ms, true)
    }

    fn sleeping_account_ids_filtered<V: std::borrow::Borrow<Value>>(
        &self,
        accounts: &[V],
        now_ms: i64,
        require_background_align: bool,
    ) -> HashSet<String> {
        let cfg = self.current_config(now_ms);
        if !cfg.is_active() {
            return HashSet::new();
        }
        let mut by_provider: HashMap<&str, Vec<&str>> = HashMap::new();
        for account in accounts {
            let account = account.borrow();
            let provider = routing::provider_of(account);
            let Some(rule) = cfg.rule_for(provider) else {
                continue;
            };
            if (require_background_align && !rule.align_background_tasks)
                || !account_eligible_for_sleep_pool(account)
            {
                continue;
            }
            if let Some(id) = routing::account_id(account) {
                by_provider.entry(provider).or_default().push(id);
            }
        }
        let mut sleeping = HashSet::new();
        for (provider, ids) in by_provider {
            if let Some(rule) = cfg.rule_for(provider) {
                sleeping.extend(sleeping_ids_for_provider(&ids, rule, now_ms));
            }
        }
        sleeping
    }

    /// Adjusts an account's daily auto-checkin window so nighttime schedules (e.g. `00:01–00:10`)
    /// do not wake sleeping accounts in the middle of their continuous night sleep window.
    pub fn checkin_window_override(
        &self,
        provider: &str,
        account_id: &str,
        start_ms: i64,
        end_ms: i64,
        now_ms: i64,
    ) -> CheckinWindowAdjustment {
        if account_id.is_empty() || provider.trim().is_empty() {
            return CheckinWindowAdjustment::Keep;
        }
        let cfg = self.current_config(now_ms);
        let Some(rule) = cfg.rule_for(provider) else {
            return CheckinWindowAdjustment::Keep;
        };
        if !rule.align_background_tasks {
            return CheckinWindowAdjustment::Keep;
        }
        let bj_day = beijing::day_index(start_ms);
        if rule.skip_off_day_checkin && rule.off_days_per_week > 0 && is_off_day(account_id, rule, bj_day) {
            return CheckinWindowAdjustment::SkipOffDay;
        }
        let (_, day_end_ms) = beijing::day_bounds_ms(bj_day);
        let max_checkin_ms = day_end_ms.saturating_sub(15 * 60_000);
        let wake_ms = if let Some(sleep_m) = night_sleep_match(account_id, rule, start_ms) {
            Some(start_ms.saturating_add(i64::from(sleep_m.remaining_mins).saturating_mul(60_000)))
        } else if let Some(sleep_m) = night_sleep_match(account_id, rule, end_ms) {
            Some(end_ms.saturating_add(i64::from(sleep_m.remaining_mins).saturating_mul(60_000)))
        } else if is_in_provider_night_cohort_span(rule, start_ms) {
            let bj_ms = start_ms.saturating_add(beijing::OFFSET_MS);
            let shift_day = bj_ms
                .saturating_sub(i64::from(rule.window_start_bj_hour) * 3_600_000)
                .div_euclid(beijing::DAY_MS);
            let minute_of_day = (bj_ms.rem_euclid(beijing::DAY_MS) / 60_000) as u32;
            night_window_bounds(account_id, rule, shift_day).map(|(start_min, sleep_mins)| {
                let mins_until_start = (start_min + 1440 - minute_of_day) % 1440;
                let total_wait = mins_until_start.saturating_add(sleep_mins);
                start_ms.saturating_add(i64::from(total_wait).saturating_mul(60_000))
            })
        } else {
            None
        };
        let Some(wake_ms) = wake_ms else {
            return CheckinWindowAdjustment::Keep;
        };
        let new_start = wake_ms.saturating_add(5 * 60_000);
        if new_start > max_checkin_ms {
            return CheckinWindowAdjustment::Keep;
        }
        let spread = (end_ms.saturating_sub(start_ms)).max(120 * 60_000);
        let new_end = new_start.saturating_add(spread).min(max_checkin_ms);
        CheckinWindowAdjustment::DeferWindow(new_start, new_end.max(new_start))
    }

    pub fn config_probe_json(&self, now_ms: i64) -> Value {
        let cfg = self.current_config(now_ms);
        let mut map = serde_json::Map::new();
        for (prov, rule) in &cfg.providers {
            map.insert(
                prov.clone(),
                json!({
                    "sleepHours": rule.sleep_hours,
                    "sleepDurationJitterMinutes": rule.sleep_duration_jitter_minutes,
                    "windowStartBjHour": rule.window_start_bj_hour,
                    "windowSpanHours": rule.window_span_hours,
                    "minActiveAccounts": rule.min_active_accounts,
                    "dutyCycleMinutes": rule.duty_cycle_minutes,
                    "restMinutes": rule.rest_minutes,
                    "offDaysPerWeek": rule.off_days_per_week,
                    "weekendOffBias": rule.weekend_off_bias,
                    "hardCut": rule.hard_cut,
                    "softDrainGraceMinutes": rule.soft_drain_grace_minutes,
                    "alignBackgroundTasks": rule.align_background_tasks,
                    "skipOffDayCheckin": rule.skip_off_day_checkin,
                }),
            );
        }
        json!({ "enabled": cfg.is_active(), "providers": map })
    }

    #[cfg(test)]
    pub(crate) fn invalidate_kv_for_test(&self) {
        self.kv.invalidate();
    }
}

#[cfg(test)]
mod tests {
    use super::super::kv_cache::DEFAULT_KV_REFRESH_INTERVAL_MS;
    use super::*;
    use crate::server::db::schema;
    use chrono::{FixedOffset, TimeZone};
    use serde_json::json;

    fn bj_ms(y: i32, m: u32, d: u32, hh: u32, mm: u32) -> i64 {
        let tz = FixedOffset::east_opt(8 * 3600).unwrap();
        tz.with_ymd_and_hms(y, m, d, hh, mm, 0)
            .single()
            .unwrap()
            .timestamp_millis()
    }

    #[test]
    fn parse_kv_defaults_off_and_clamps_fields() {
        assert!(!SleepShiftConfig::parse_kv_value(None).is_active());
        assert!(!SleepShiftConfig::parse_kv_value(Some("{\"enabled\":false}")).is_active());
        assert!(!SleepShiftConfig::parse_kv_value(Some("bad-json")).is_active());

        let cfg = SleepShiftConfig::parse_kv_value(Some(
            r#"{
                "enabled": true,
                "providers": {
                    "OfficeAce": {
                        "enabled": true,
                        "sleepHours": 8,
                        "sleepDurationJitterMinutes": 60,
                        "windowStartBjHour": 0,
                        "windowSpanHours": 11,
                        "minActiveAccounts": 150,
                        "dutyCycleMinutes": 90,
                        "restMinutes": 15,
                        "offDaysPerWeek": 2,
                        "weekendOffBias": true,
                        "softDrainGraceMinutes": 12,
                        "alignBackgroundTasks": true,
                        "skipOffDayCheckin": true
                    },
                    "loomy": { "enabled": false, "sleepHours": 8 }
                }
            }"#,
        ));
        assert!(cfg.is_active());
        assert!(cfg.rule_for("loomy").is_none());
        let oa = cfg.rule_for("officeace").unwrap();
        assert_eq!(oa.sleep_hours, 8);
        assert_eq!(oa.sleep_duration_jitter_minutes, 60);
        assert_eq!(oa.window_start_bj_hour, 0);
        assert_eq!(oa.window_span_hours, 11);
        assert_eq!(oa.min_active_accounts, 150);
        assert_eq!(oa.duty_cycle_minutes, 90);
        assert_eq!(oa.rest_minutes, 15);
        assert_eq!(oa.off_days_per_week, 2);
        assert!(oa.weekend_off_bias);
        assert_eq!(oa.soft_drain_grace_minutes, 12);
        assert!(oa.align_background_tasks);
        assert!(oa.skip_off_day_checkin);
    }

    #[test]
    fn cohort_sleep_staggers_at_night_and_is_100_pct_awake_at_daytime() {
        let rule = ProviderSleepRule {
            enabled: true,
            sleep_hours: 8,
            window_start_bj_hour: 0,
            window_span_hours: 11,
            min_active_accounts: 0,
            ..Default::default()
        };
        let ids: Vec<String> = (0..200).map(|i| format!("officeace-acc-{i:03}")).collect();
        let id_refs: Vec<&str> = ids.iter().map(String::as_str).collect();

        let t_night = bj_ms(2026, 12, 2, 4, 0);
        assert_eq!(sleeping_ids_for_provider(&id_refs, &rule, t_night).len(), 200);

        let t_morning = bj_ms(2026, 12, 2, 9, 30);
        let morning_sleep = sleeping_ids_for_provider(&id_refs, &rule, t_morning);
        assert!(
            morning_sleep.len() > 20 && morning_sleep.len() < 180,
            "expected staggered morning wake-up cohort, got sleeping={}",
            morning_sleep.len()
        );

        let t_day = bj_ms(2026, 12, 2, 14, 0);
        assert!(sleeping_ids_for_provider(&id_refs, &rule, t_day).is_empty());
    }

    #[test]
    fn midnight_wrap_around_and_min_active_floor_work_deterministically() {
        let rule = ProviderSleepRule {
            enabled: true,
            sleep_hours: 8,
            window_start_bj_hour: 22,
            window_span_hours: 8,
            min_active_accounts: 3,
            ..Default::default()
        };
        let t_0200 = bj_ms(2026, 12, 2, 2, 0);
        let t_1200 = bj_ms(2026, 12, 2, 12, 0);
        let pool = ["oa-1", "oa-2", "oa-3", "oa-4", "oa-5"];

        let sleeping_0200 = sleeping_ids_for_provider(&pool, &rule, t_0200);
        assert_eq!(sleeping_0200.len(), 2);
        assert_eq!(sleeping_0200, sleeping_ids_for_provider(&pool, &rule, t_0200));

        assert!(sleeping_ids_for_provider(&pool, &rule, t_1200).is_empty());

        let remaining_after_cap = ["oa-3", "oa-4", "oa-5"];
        assert!(sleeping_ids_for_provider(&remaining_after_cap, &rule, t_0200).is_empty());
    }

    #[test]
    fn min_active_floor_rotates_across_days_eliminating_permanent_insomniac_cohort() {
        let rule = ProviderSleepRule {
            enabled: true,
            sleep_hours: 8,
            window_start_bj_hour: 0,
            window_span_hours: 11,
            min_active_accounts: 50,
            ..Default::default()
        };
        let ids: Vec<String> = (0..200).map(|i| format!("officeace-rot-{i:03}")).collect();
        let id_refs: Vec<&str> = ids.iter().map(String::as_str).collect();

        // Within the same night, the same 50 accounts hold night-shift duty (no per-minute flapping).
        let slp_0400 = sleeping_ids_for_provider(&id_refs, &rule, bj_ms(2026, 12, 2, 4, 0));
        let slp_0500 = sleeping_ids_for_provider(&id_refs, &rule, bj_ms(2026, 12, 2, 5, 0));
        assert_eq!(slp_0400.len(), 150);
        assert_eq!(slp_0400, slp_0500);

        // Across 7 consecutive nights, no account is forced awake every single night.
        let mut awake_nights: HashMap<&str, u32> = HashMap::new();
        for day in 2..=8 {
            let slp = sleeping_ids_for_provider(&id_refs, &rule, bj_ms(2026, 12, day, 4, 0));
            assert_eq!(slp.len(), 150);
            for &id in &id_refs {
                if !slp.contains(id) {
                    *awake_nights.entry(id).or_insert(0) += 1;
                }
            }
        }
        let max_awake_nights = awake_nights.values().copied().max().unwrap_or(0);
        assert!(
            max_awake_nights < 7,
            "permanent insomniac cohort detected: max_awake_nights={max_awake_nights}"
        );
    }

    #[test]
    fn bounded_soft_drain_grace_escalates_to_hard_after_grace_minutes() {
        let rule = ProviderSleepRule {
            enabled: true,
            sleep_hours: 8,
            window_start_bj_hour: 0,
            window_span_hours: 8,
            min_active_accounts: 0,
            hard_cut: false,
            soft_drain_grace_minutes: 15,
            ..Default::default()
        };
        let id = "oa-grace-1";
        let t_start = bj_ms(2026, 12, 2, 0, 0);
        // Find exact sleep start minute for this account on 2026-12-02.
        let mut first_sleep_ms = None;
        for m in 0..60 {
            let ts = t_start + m * 60_000;
            if raw_sleep_match(id, &rule, ts).is_some() {
                first_sleep_ms = Some(ts);
                break;
            }
        }
        let sleep_start = first_sleep_ms.expect("account should enter sleep within first hour");

        let (h_early, s_early, _) =
            partition_sleeping_ids_for_provider(&[id], &rule, sleep_start + 5 * 60_000);
        assert!(h_early.is_empty(), "should still be soft-draining at +5m");
        assert!(s_early.contains(id));

        let (h_late, s_late, _) =
            partition_sleeping_ids_for_provider(&[id], &rule, sleep_start + 15 * 60_000);
        assert!(h_late.contains(id), "should escalate to hard at +15m");
        assert!(s_late.is_empty());
    }

    #[test]
    fn off_days_per_week_assigns_exact_weekly_days_with_weekend_bias() {
        let rule = ProviderSleepRule {
            enabled: true,
            off_days_per_week: 2,
            weekend_off_bias: true,
            ..Default::default()
        };
        let ids: Vec<String> = (0..300).map(|i| format!("oa-off-{i:03}")).collect();
        // 2026-11-30 is Monday .. 2026-12-06 is Sunday (7 full days of one week).
        let monday_day = beijing::day_index(bj_ms(2026, 11, 30, 12, 0));
        let mut per_weekday_counts = [0usize; 7];
        for id in &ids {
            let mut off_in_week = 0usize;
            for d in 0..7 {
                if is_off_day(id, &rule, monday_day + d as i64) {
                    off_in_week += 1;
                    per_weekday_counts[d] += 1;
                }
            }
            assert_eq!(off_in_week, 2, "each account must get exact offDaysPerWeek");
        }
        let weekday_avg = per_weekday_counts[0..5].iter().sum::<usize>() as f64 / 5.0;
        let weekend_avg = per_weekday_counts[5..7].iter().sum::<usize>() as f64 / 2.0;
        assert!(
            weekend_avg > weekday_avg * 1.2,
            "expected weekend bias (weekend_avg={weekend_avg:.1} vs weekday_avg={weekday_avg:.1})"
        );
    }

    #[test]
    fn intraday_duty_cycle_sleeps_deterministically_for_fraction_of_cycle() {
        let rule = ProviderSleepRule {
            enabled: true,
            duty_cycle_minutes: 60,
            rest_minutes: 15,
            ..Default::default()
        };
        let ids: Vec<String> = (0..120).map(|i| format!("oa-duty-{i:03}")).collect();
        let id_refs: Vec<&str> = ids.iter().map(String::as_str).collect();
        let t = bj_ms(2026, 12, 2, 15, 10);
        let resting = sleeping_ids_for_provider(&id_refs, &rule, t);
        assert!(
            resting.len() >= 10 && resting.len() <= 55,
            "expected ~25% intraday resting, got {}",
            resting.len()
        );
    }

    #[test]
    fn checkin_window_override_defers_midnight_checkin_until_after_wakeup() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("sleep-checkin.db")).unwrap();
        db.with(|conn| {
            let val = r#"{"enabled":true,"providers":{"officeace":{"enabled":true,"sleepHours":8,"windowStartBjHour":0,"windowSpanHours":11,"minActiveAccounts":10,"alignBackgroundTasks":true}}}"#;
            conn.execute(
                "INSERT INTO kv(key, value) VALUES (?1, ?2)",
                rusqlite::params![KEY_ACCOUNT_SLEEP_SHIFT, val],
            )
            .unwrap();
        });
        let ctrl = SleepShiftController::new(Some(db));
        let start = bj_ms(2026, 12, 3, 0, 1);
        let end = bj_ms(2026, 12, 3, 0, 10);
        let mut deferred = 0usize;
        for i in 0..50 {
            let id = format!("oa-chk-{i:03}");
            if let CheckinWindowAdjustment::DeferWindow(ns, ne) =
                ctrl.checkin_window_override("officeace", &id, start, end, start)
            {
                deferred += 1;
                assert!(ns >= bj_ms(2026, 12, 3, 8, 0), "deferred start must be after morning wake");
                assert!(ne > ns);
                assert!(raw_sleep_match(&id, ctrl.current_config(start).rule_for("officeace").unwrap(), ns).is_none());
            }
        }
        assert!(deferred > 0, "expected nighttime sleeping accounts to defer checkin");
    }

    #[test]
    fn log_throttle_ignores_small_backward_clock_skew() {
        let t0 = 1_764_600_000_000_i64;
        assert!(should_emit_throttled_log(None, t0));
        assert!(!should_emit_throttled_log(Some(t0), t0 - 50));
        assert!(!should_emit_throttled_log(Some(t0), t0 + 50));
        assert!(should_emit_throttled_log(Some(t0), t0 + LOG_THROTTLE_MS));
        assert!(should_emit_throttled_log(Some(t0), t0 - LOG_THROTTLE_MS));
    }

    #[test]
    fn kv_hot_reload_and_reserved_key_work_on_isolated_controller() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("sleep-kv.db")).unwrap();
        let ctrl = SleepShiftController::new(Some(db.clone()));
        let t0 = bj_ms(2026, 12, 2, 4, 0);

        assert!(!ctrl.current_config(t0).is_active());
        assert!(schema::is_reserved(KEY_ACCOUNT_SLEEP_SHIFT));

        db.with(|conn| {
            let val = r#"{"enabled":true,"providers":{"officeace":{"enabled":true,"sleepHours":8,"windowStartBjHour":0,"windowSpanHours":8,"minActiveAccounts":1}}}"#;
            conn.execute(
                "INSERT INTO kv(key, value) VALUES (?1, ?2)",
                rusqlite::params![KEY_ACCOUNT_SLEEP_SHIFT, val],
            )
            .unwrap();
            let raw = json!({"someConfig": 1}).as_object().unwrap().clone();
            crate::server::config::sql::write_conn(conn, &raw).unwrap();
        });

        let t_check = t0 + DEFAULT_KV_REFRESH_INTERVAL_MS + 100;
        let cfg = ctrl.current_config(t_check);
        assert!(cfg.is_active());
        assert!(cfg.rule_for("officeace").is_some());
    }
}
