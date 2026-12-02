//! Deterministic cohort sleep shift controller (`kv.accountSleepShift`, disabled by default).
//!
//! Deterministically assigns each account a continuous rest window (plus optional intraday duty
//! cycle) from `hash(account_id)` while preserving a `minActiveAccounts` safety floor.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use serde_json::Value;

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

/// Per-provider deterministic sleep shift rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProviderSleepRule {
    pub enabled: bool,
    /// Continuous sleep window duration in hours (`0` = disabled, `1..=20`).
    pub sleep_hours: u32,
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
    /// `true` = hard eviction (migrates sticky sessions too); `false` = soft drain (blocks new sessions only).
    pub hard_cut: bool,
}

impl ProviderSleepRule {
    pub fn is_effective(&self) -> bool {
        self.enabled
            && (self.sleep_hours > 0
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
            let hard_cut = obj
                .get("hardCut")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let rule = ProviderSleepRule {
                enabled,
                sleep_hours,
                window_start_bj_hour,
                window_span_hours,
                min_active_accounts,
                duty_cycle_minutes,
                rest_minutes,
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

/// Pure function evaluating remaining sleep/rest minutes for `account_id` at `now_ms`.
pub fn raw_sleep_remaining_mins(
    account_id: &str,
    rule: &ProviderSleepRule,
    now_ms: i64,
) -> Option<u32> {
    if account_id.is_empty() || !rule.is_effective() {
        return None;
    }
    let bj_ms = now_ms.saturating_add(beijing::OFFSET_MS);
    let shift_day = bj_ms
        .saturating_sub(i64::from(rule.window_start_bj_hour) * 3_600_000)
        .div_euclid(beijing::DAY_MS);
    let minute_of_day = (bj_ms.rem_euclid(beijing::DAY_MS) / 60_000) as u32;
    let hash_id = fnv1a_64(account_id.as_bytes());

    if rule.sleep_hours > 0 {
        let sleep_mins = rule.sleep_hours * 60;
        let span_mins = rule.window_span_hours.max(rule.sleep_hours).min(24) * 60;
        let stagger_range = span_mins.saturating_sub(sleep_mins);
        let base_off = if stagger_range > 0 {
            (hash_id % u64::from(stagger_range + 1)) as u32
        } else {
            0
        };
        let jitter_min = (fnv1a_64_day(account_id, shift_day) % 30) as u32;
        let start_min = (rule.window_start_bj_hour * 60 + base_off + jitter_min) % 1440;
        let elapsed = (minute_of_day + 1440 - start_min) % 1440;
        if elapsed < sleep_mins {
            return Some(sleep_mins - elapsed);
        }
    }

    if rule.duty_cycle_minutes >= 10
        && rule.rest_minutes > 0
        && rule.rest_minutes < rule.duty_cycle_minutes
    {
        let duty = u64::from(rule.duty_cycle_minutes);
        let phase = ((u64::from(minute_of_day) + (hash_id % duty)) % duty) as u32;
        let active_mins = rule.duty_cycle_minutes - rule.rest_minutes;
        if phase >= active_mins {
            return Some(rule.duty_cycle_minutes - phase);
        }
    }

    None
}

/// Select accounts to put into sleep shift while respecting `min_active_accounts`.
pub fn sleeping_ids_for_provider(
    account_ids: &[&str],
    rule: &ProviderSleepRule,
    now_ms: i64,
) -> HashSet<String> {
    if account_ids.is_empty() || !rule.is_effective() {
        return HashSet::new();
    }
    let mut unique_ids: Vec<&str> = Vec::with_capacity(account_ids.len());
    let mut seen: HashSet<&str> = HashSet::with_capacity(account_ids.len());
    for &id in account_ids {
        if !id.is_empty() && seen.insert(id) {
            unique_ids.push(id);
        }
    }
    let max_sleepable = unique_ids.len().saturating_sub(rule.min_active_accounts);
    if max_sleepable == 0 {
        return HashSet::new();
    }

    let mut raw_sleeping: Vec<(&str, u32)> = unique_ids
        .iter()
        .filter_map(|&id| raw_sleep_remaining_mins(id, rule, now_ms).map(|rem| (id, rem)))
        .collect();

    if raw_sleeping.len() > max_sleepable {
        // Wake accounts closest to the end of their sleep window first.
        raw_sleeping.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
        raw_sleeping.truncate(max_sleepable);
    }
    raw_sleeping
        .into_iter()
        .map(|(id, _)| id.to_string())
        .collect()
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

    fn maybe_log_sleep_summary(&self, provider: &str, total: usize, sleeping: usize, now_ms: i64) {
        if sleeping == 0 {
            return;
        }
        let line = {
            let mut map = self.last_log_ms.lock().unwrap_or_else(|e| e.into_inner());
            let allow = should_emit_throttled_log(map.get(provider).copied(), now_ms);
            if allow {
                map.insert(provider.to_string(), now_ms);
                Some(format!(
                    "provider={provider} 作息轮班中：避让 {sleeping}/{total} 个可用账号（保留清醒 {} 个）",
                    total.saturating_sub(sleeping)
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
        let mut logs: Vec<(&str, usize, usize)> = Vec::new();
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
            let chosen = sleeping_ids_for_provider(&eligible_ids, rule, now_ms);
            if !chosen.is_empty() {
                logs.push((provider, eligible_ids.len(), chosen.len()));
                if rule.hard_cut {
                    hard.extend(chosen);
                } else {
                    soft.extend(chosen);
                }
            }
        }
        for (provider, total, slp) in logs {
            self.maybe_log_sleep_summary(provider, total, slp, now_ms);
        }
        (hard, soft)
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
            let chosen_ids = sleeping_ids_for_provider(&ids, rule, now_ms);
            if !chosen_ids.is_empty() {
                let unique_total = ids.iter().collect::<HashSet<_>>().len();
                self.maybe_log_sleep_summary(provider, unique_total, chosen_ids.len(), now_ms);
                let target = if rule.hard_cut { &mut hard } else { &mut soft };
                for (_, id, key) in items {
                    if chosen_ids.contains(id) {
                        target.insert(key);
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
        let cfg = self.current_config(now_ms);
        if !cfg.is_active() {
            return HashSet::new();
        }
        let mut by_provider: HashMap<&str, Vec<&str>> = HashMap::new();
        for account in accounts {
            let provider = routing::provider_of(account);
            if cfg.rule_for(provider).is_none() || !account_eligible_for_sleep_pool(account) {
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
                        "windowStartBjHour": 0,
                        "windowSpanHours": 11,
                        "minActiveAccounts": 150,
                        "dutyCycleMinutes": 90,
                        "restMinutes": 15
                    },
                    "loomy": { "enabled": false, "sleepHours": 8 }
                }
            }"#,
        ));
        assert!(cfg.is_active());
        assert!(cfg.rule_for("loomy").is_none());
        let oa = cfg.rule_for("officeace").unwrap();
        assert_eq!(oa.sleep_hours, 8);
        assert_eq!(oa.window_start_bj_hour, 0);
        assert_eq!(oa.window_span_hours, 11);
        assert_eq!(oa.min_active_accounts, 150);
        assert_eq!(oa.duty_cycle_minutes, 90);
        assert_eq!(oa.rest_minutes, 15);
    }

    #[test]
    fn cohort_sleep_staggers_at_night_and_is_100_pct_awake_at_daytime() {
        let rule = ProviderSleepRule {
            enabled: true,
            sleep_hours: 8,
            window_start_bj_hour: 0,
            window_span_hours: 11,
            min_active_accounts: 0,
            duty_cycle_minutes: 0,
            rest_minutes: 0,
            hard_cut: false,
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
            duty_cycle_minutes: 0,
            rest_minutes: 0,
            hard_cut: false,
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
    fn intraday_duty_cycle_sleeps_deterministically_for_fraction_of_cycle() {
        let rule = ProviderSleepRule {
            enabled: true,
            sleep_hours: 0,
            window_start_bj_hour: 0,
            window_span_hours: 0,
            min_active_accounts: 0,
            duty_cycle_minutes: 60,
            rest_minutes: 15,
            hard_cut: false,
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
