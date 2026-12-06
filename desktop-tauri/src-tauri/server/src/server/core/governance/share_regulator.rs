//! Per-provider rolling-window traffic share regulator (U2).
//!
//! - Tracks primary route selections per `(model, provider)` over a rolling window (default 15m).
//! - Unconditionally strips any provider whose rolling share >= configured target for that model
//!   (unless `preserveSticky` keeps an active sticky session alive).
//! - Zero fallback: returns explicit 503 (`officeace_share_capped` for `officeace`,
//!   `provider_share_capped` for other providers) when no alternative remains.
//! - Controlled via `kv` keys `providerShareTarget` (primary) and `officeaceShareTarget` (legacy alias)
//!   with 5s TTL hot reload; disabled by default.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use serde_json::Value;

use super::kv_cache::KvHotConfig;
use crate::server::db::Db;
use crate::server::errors::GatewayError;
use crate::server::logging;

/// Primary multi-provider KV key for share targets.
pub const KEY_SHARE_TARGET: &str = "providerShareTarget";
/// Legacy single-provider (`officeace`) KV key kept as automatic fallback.
pub const LEGACY_KEY_SHARE_TARGET: &str = "officeaceShareTarget";
const LEGACY_KEYS_SHARE_TARGET: &[&str] = &[LEGACY_KEY_SHARE_TARGET];
/// Default provider assumed by legacy flat `officeaceShareTarget` payloads.
pub const DEFAULT_PROVIDER: &str = "officeace";

const DEFAULT_WINDOW_MS: i64 = 15 * 60_000;
const MIN_WINDOW_MS: i64 = 10_000;
const MAX_WINDOW_MS: i64 = 24 * 3_600_000;
const BLOCK_LOG_THROTTLE_MS: i64 = 10_000;
const DECISION_LOG_THROTTLE_MS: i64 = 30_000;

/// Optional Beijing-hour (`UTC+8`) override window `[start_bj_hour, end_bj_hour)`.
/// Supports overnight wrap when `start_bj_hour > end_bj_hour` (e.g. `22..6`).
#[derive(Clone, Debug, PartialEq)]
pub struct ShareHourWindow {
    start_bj_hour: u32,
    end_bj_hour: u32,
    default_target: Option<f64>,
    models: HashMap<String, f64>,
}

impl ShareHourWindow {
    fn from_json(value: &Value) -> Option<Self> {
        let map = value.as_object()?;
        let start = map
            .get("startBjHour")
            .or_else(|| map.get("startHour"))
            .and_then(parse_hour_u32)?;
        let end = map
            .get("endBjHour")
            .or_else(|| map.get("endHour"))
            .and_then(parse_hour_u32)?;
        if start > 23 || end > 24 || start == end {
            return None;
        }
        let mut default_target: Option<f64> = None;
        let mut models: HashMap<String, f64> = HashMap::new();
        for (raw_key, raw_val) in map {
            match raw_key.as_str() {
                "startBjHour" | "startHour" | "endBjHour" | "endHour" | "models" => continue,
                "default" | "*" => {
                    if let Some(pct) = parse_target_pct(raw_val) {
                        default_target = Some(pct);
                    }
                }
                _ => {
                    let key = raw_key.trim().to_ascii_lowercase();
                    if !key.is_empty() {
                        if let Some(pct) = parse_target_pct(raw_val) {
                            models.insert(key, pct);
                        }
                    }
                }
            }
        }
        if let Some(models_map) = map.get("models").and_then(Value::as_object) {
            for (raw_key, raw_val) in models_map {
                let key = raw_key.trim().to_ascii_lowercase();
                if key.is_empty() {
                    continue;
                }
                if key == "default" || key == "*" {
                    if let Some(pct) = parse_target_pct(raw_val) {
                        default_target = Some(pct);
                    }
                } else if let Some(pct) = parse_target_pct(raw_val) {
                    models.insert(key, pct);
                }
            }
        }
        if default_target.is_none() && models.is_empty() {
            return None;
        }
        Some(Self {
            start_bj_hour: start,
            end_bj_hour: end,
            default_target,
            models,
        })
    }

    fn matches_hour(&self, bj_hour: u32) -> bool {
        if self.start_bj_hour < self.end_bj_hour {
            bj_hour >= self.start_bj_hour && bj_hour < self.end_bj_hour
        } else {
            bj_hour >= self.start_bj_hour || bj_hour < self.end_bj_hour
        }
    }

    fn has_restrictive_target(&self) -> bool {
        self.default_target.is_some_and(|t| t < 100.0)
            || self.models.values().any(|&t| t < 100.0)
    }
}

/// Rolling share policy for a single upstream provider.
#[derive(Clone, Debug, PartialEq)]
pub struct ProviderShareConfig {
    enabled: bool,
    window_ms: i64,
    default_target: Option<f64>,
    models: HashMap<String, f64>,
    /// Optional Beijing-hour schedule overriding base `default`/`models` targets by time of day.
    schedule: Vec<ShareHourWindow>,
    /// Keep existing sticky sessions on this provider while blocking new sessions once capped.
    preserve_sticky: bool,
    /// When `true`, allow fail-open fallback to this provider if all non-capped alternatives are
    /// unavailable/starved, preserving production traffic instead of returning 503. Defaults to `false`.
    allow_fallback_when_starved: bool,
}

impl Default for ProviderShareConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            window_ms: DEFAULT_WINDOW_MS,
            default_target: None,
            models: HashMap::new(),
            schedule: Vec::new(),
            preserve_sticky: false,
            allow_fallback_when_starved: false,
        }
    }
}

impl ProviderShareConfig {
    fn from_map(
        map: &serde_json::Map<String, Value>,
        inherited_window_ms: Option<i64>,
        inherited_sticky: Option<bool>,
        inherited_starve_fallback: Option<bool>,
    ) -> Self {
        let explicit_enabled = map.get("enabled").and_then(Value::as_bool);
        let preserve_sticky = map
            .get("preserveSticky")
            .or_else(|| map.get("softDrain"))
            .and_then(Value::as_bool)
            .or(inherited_sticky)
            .unwrap_or(false);
        let allow_fallback_when_starved = map
            .get("allowFallbackWhenStarved")
            .or_else(|| map.get("failOpenOnStarvation"))
            .and_then(Value::as_bool)
            .or(inherited_starve_fallback)
            .unwrap_or(false);
        let window_ms = parse_window_ms(map).or(inherited_window_ms).unwrap_or(DEFAULT_WINDOW_MS);
        let mut default_target: Option<f64> = None;
        let mut models: HashMap<String, f64> = HashMap::new();
        let mut schedule: Vec<ShareHourWindow> = Vec::new();

        for (raw_key, raw_val) in map {
            match raw_key.as_str() {
                "enabled"
                | "windowMinutes"
                | "windowSeconds"
                | "models"
                | "preserveSticky"
                | "softDrain"
                | "allowFallbackWhenStarved"
                | "failOpenOnStarvation"
                | "schedule"
                | "bjHourWindows" => continue,
                "default" | "*" => {
                    if let Some(pct) = parse_target_pct(raw_val) {
                        default_target = Some(pct);
                    }
                }
                _ => {
                    let key = raw_key.trim().to_ascii_lowercase();
                    if !key.is_empty() {
                        if let Some(pct) = parse_target_pct(raw_val) {
                            models.insert(key, pct);
                        }
                    }
                }
            }
        }

        if let Some(models_map) = map.get("models").and_then(Value::as_object) {
            for (raw_key, raw_val) in models_map {
                let key = raw_key.trim().to_ascii_lowercase();
                if key.is_empty() {
                    continue;
                }
                if key == "default" || key == "*" {
                    if let Some(pct) = parse_target_pct(raw_val) {
                        default_target = Some(pct);
                    }
                } else if let Some(pct) = parse_target_pct(raw_val) {
                    models.insert(key, pct);
                }
            }
        }

        if let Some(raw_schedule) = map
            .get("schedule")
            .or_else(|| map.get("bjHourWindows"))
            .and_then(Value::as_array)
        {
            for item in raw_schedule {
                if let Some(win) = ShareHourWindow::from_json(item) {
                    schedule.push(win);
                }
            }
        }

        let enabled = explicit_enabled
            .unwrap_or(default_target.is_some() || !models.is_empty() || !schedule.is_empty());
        Self {
            enabled,
            window_ms,
            default_target,
            models,
            schedule,
            preserve_sticky,
            allow_fallback_when_starved,
        }
    }

    pub fn preserves_sticky(&self) -> bool {
        self.preserve_sticky
    }

    pub fn allows_fallback_when_starved(&self) -> bool {
        self.allow_fallback_when_starved
    }

    /// Static base target percentage ceiling (`0.0..100.0`) for `model`; `None` means unrestricted or disabled.
    pub fn target_for(&self, model: &str) -> Option<f64> {
        if !self.enabled {
            return None;
        }
        let key = model.trim().to_ascii_lowercase();
        if key.is_empty() {
            return None;
        }
        self.models
            .get(&key)
            .copied()
            .or(self.default_target)
            .filter(|&pct| pct < 100.0)
    }

    /// Time-aware target percentage ceiling (`0.0..100.0`) for `model` at `now_ms` (UTC+8 Beijing hour).
    ///
    /// First matching `schedule` window overrides base `models`/`default` (including `>= 100.0` to uncap).
    pub fn target_for_at(&self, model: &str, now_ms: i64) -> Option<f64> {
        if !self.enabled {
            return None;
        }
        let key = model.trim().to_ascii_lowercase();
        if key.is_empty() {
            return None;
        }
        if !self.schedule.is_empty() {
            let bj_hour = crate::server::core::beijing::hour_of_day(now_ms);
            for win in &self.schedule {
                if win.matches_hour(bj_hour) {
                    if let Some(pct) = win.models.get(&key).copied().or(win.default_target) {
                        return (pct < 100.0).then_some(pct);
                    }
                }
            }
        }
        self.models
            .get(&key)
            .copied()
            .or(self.default_target)
            .filter(|&pct| pct < 100.0)
    }

    pub fn is_active(&self) -> bool {
        self.enabled
            && (self.default_target.is_some_and(|t| t < 100.0)
                || self.models.values().any(|&t| t < 100.0)
                || self
                    .schedule
                    .iter()
                    .any(ShareHourWindow::has_restrictive_target))
    }

    pub fn window_ms(&self) -> i64 {
        self.window_ms
    }

    fn probe_json(&self, now_ms: i64) -> Value {
        let bj_hour = crate::server::core::beijing::hour_of_day(now_ms);
        let active_window = self
            .schedule
            .iter()
            .find(|win| win.matches_hour(bj_hour))
            .map(|win| {
                serde_json::json!({
                    "startBjHour": win.start_bj_hour,
                    "endBjHour": win.end_bj_hour,
                    "default": win.default_target,
                    "models": win.models,
                })
            });
        serde_json::json!({
            "windowMinutes": (self.window_ms as f64) / 60_000.0,
            "preserveSticky": self.preserve_sticky,
            "allowFallbackWhenStarved": self.allow_fallback_when_starved,
            "default": self.default_target,
            "models": self.models,
            "scheduleCount": self.schedule.len(),
            "activeBjHour": bj_hour,
            "activeWindow": active_window,
        })
    }
}

/// Parsed multi-provider share target configuration.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ShareTargetConfig {
    providers: BTreeMap<String, ProviderShareConfig>,
}

impl ShareTargetConfig {
    /// Parse `kv.value` JSON text.
    ///
    /// Accepts either multi-provider objects (`{"enabled":true,"providers":{"officeace":{...}}}`)
    /// or legacy single-provider (`officeace`) objects (`{"enabled":true,"default":90,"models":{...}}`).
    pub fn parse_kv_value(raw: Option<&str>) -> Self {
        Self::parse_from_kv(raw, true)
    }

    pub(crate) fn parse_from_kv(raw: Option<&str>, from_legacy: bool) -> Self {
        let Some(text) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Self::default();
        };
        let Ok(value) = serde_json::from_str::<Value>(text) else {
            return Self::default();
        };
        Self::from_json_with_mode(&value, from_legacy)
    }

    pub fn from_json(value: &Value) -> Self {
        Self::from_json_with_mode(value, true)
    }

    fn from_json_with_mode(value: &Value, from_legacy: bool) -> Self {
        let Some(map) = value.as_object() else {
            return Self::default();
        };
        if map.get("enabled").and_then(Value::as_bool) == Some(false) {
            return Self::default();
        }

        let inherited_window = parse_window_ms(map);
        let inherited_sticky = map
            .get("preserveSticky")
            .or_else(|| map.get("softDrain"))
            .and_then(Value::as_bool);
        let inherited_starve_fallback = map
            .get("allowFallbackWhenStarved")
            .or_else(|| map.get("failOpenOnStarvation"))
            .and_then(Value::as_bool);

        let mut providers = BTreeMap::new();

        if let Some(provs_map) = map.get("providers").and_then(Value::as_object) {
            for (raw_prov, raw_cfg) in provs_map {
                let prov = raw_prov.trim().to_ascii_lowercase();
                let Some(sub_map) = raw_cfg.as_object() else {
                    continue;
                };
                if prov.is_empty() {
                    continue;
                }
                let parsed = ProviderShareConfig::from_map(
                    sub_map,
                    inherited_window,
                    inherited_sticky,
                    inherited_starve_fallback,
                );
                if parsed.is_active() {
                    providers.insert(prov, parsed);
                }
            }
            return Self { providers };
        }

        if !from_legacy {
            let has_provider_subobjects = map
                .iter()
                .any(|(k, v)| k != "models" && v.is_object());
            if has_provider_subobjects {
                for (raw_prov, raw_cfg) in map {
                    let prov = raw_prov.trim().to_ascii_lowercase();
                    let Some(sub_map) = raw_cfg.as_object() else {
                        continue;
                    };
                    if prov.is_empty() {
                        continue;
                    }
                    let parsed = ProviderShareConfig::from_map(
                        sub_map,
                        inherited_window,
                        inherited_sticky,
                        inherited_starve_fallback,
                    );
                    if parsed.is_active() {
                        providers.insert(prov, parsed);
                    }
                }
                return Self { providers };
            }
        }

        let single = ProviderShareConfig::from_map(map, None, None, None);
        if single.is_active() {
            providers.insert(DEFAULT_PROVIDER.to_string(), single);
        }
        Self { providers }
    }

    pub fn provider_config(&self, provider: &str) -> Option<&ProviderShareConfig> {
        let key = provider.trim().to_ascii_lowercase();
        self.providers.get(&key)
    }

    pub fn preserves_sticky(&self) -> bool {
        self.providers.values().any(ProviderShareConfig::preserves_sticky)
    }

    pub fn preserves_sticky_for(&self, provider: &str) -> bool {
        self.provider_config(provider)
            .is_some_and(ProviderShareConfig::preserves_sticky)
    }

    pub fn allows_fallback_when_starved_for(&self, provider: &str) -> bool {
        self.provider_config(provider)
            .is_some_and(ProviderShareConfig::allows_fallback_when_starved)
    }

    pub fn target_for_provider(&self, provider: &str, model: &str) -> Option<f64> {
        self.provider_config(provider)?.target_for(model)
    }

    pub fn target_for(&self, model: &str) -> Option<f64> {
        self.target_for_provider(DEFAULT_PROVIDER, model)
    }

    pub fn window_ms(&self) -> i64 {
        self.providers
            .get(DEFAULT_PROVIDER)
            .map(ProviderShareConfig::window_ms)
            .or_else(|| self.providers.values().next().map(ProviderShareConfig::window_ms))
            .unwrap_or(DEFAULT_WINDOW_MS)
    }

    pub fn max_window_ms(&self) -> i64 {
        self.providers
            .values()
            .map(ProviderShareConfig::window_ms)
            .max()
            .unwrap_or(DEFAULT_WINDOW_MS)
    }

    pub fn is_active(&self) -> bool {
        self.providers.values().any(ProviderShareConfig::is_active)
    }
}

fn parse_window_ms(map: &serde_json::Map<String, Value>) -> Option<i64> {
    if let Some(secs) = map.get("windowSeconds").and_then(parse_positive_f64) {
        let ms = (secs * 1000.0).round() as i64;
        return Some(ms.clamp(MIN_WINDOW_MS, MAX_WINDOW_MS));
    }
    if let Some(mins) = map.get("windowMinutes").and_then(parse_positive_f64) {
        let ms = (mins * 60_000.0).round() as i64;
        return Some(ms.clamp(MIN_WINDOW_MS, MAX_WINDOW_MS));
    }
    None
}

fn parse_positive_f64(value: &Value) -> Option<f64> {
    let parsed = match value {
        Value::Number(num) => num.as_f64(),
        Value::String(text) => text.trim().parse::<f64>().ok(),
        _ => None,
    };
    parsed.filter(|v| v.is_finite() && *v > 0.0)
}

fn parse_target_pct(value: &Value) -> Option<f64> {
    let parsed = match value {
        Value::Number(num) => num.as_f64(),
        Value::String(text) => text.trim().parse::<f64>().ok(),
        _ => None,
    };
    parsed.filter(|v| v.is_finite() && *v >= 0.0)
}

fn parse_hour_u32(value: &Value) -> Option<u32> {
    match value {
        Value::Number(num) => num.as_u64().and_then(|v| u32::try_from(v).ok()),
        Value::String(text) => text.trim().parse::<u32>().ok(),
        _ => None,
    }
}

/// Consistent rolling window snapshot evaluated under lock alongside the decision and log line.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShareSnapshot {
    pub provider: String,
    pub total: usize,
    pub count: usize,
    pub by_provider: BTreeMap<String, usize>,
    pub window_ms: i64,
}

impl ShareSnapshot {
    pub fn share_pct(&self) -> f64 {
        if self.total == 0 {
            0.0
        } else {
            (self.count as f64) * 100.0 / (self.total as f64)
        }
    }

    /// Evaluate `count / total >= target_pct%` with exact cross-multiplication to avoid float drift.
    pub fn exceeds_target(&self, target_pct: f64) -> bool {
        if target_pct <= 0.0 {
            return true;
        }
        if self.total == 0 {
            return false;
        }
        (self.count as f64) * 100.0 >= target_pct * (self.total as f64)
    }

    pub fn count_for(&self, provider: &str) -> usize {
        let key = provider.trim().to_ascii_lowercase();
        self.by_provider.get(&key).copied().unwrap_or(0)
    }
}

#[derive(Debug, Default)]
struct ModelWindow {
    events: VecDeque<(i64, Arc<str>)>,
    counts: HashMap<Arc<str>, usize>,
    last_block_log: HashMap<String, (i64, u64)>,
    last_decision_log: HashMap<String, (i64, u64)>,
}

impl ModelWindow {
    fn evict_before(&mut self, now_ms: i64, window_ms: i64) {
        let keep_ms = window_ms.clamp(MIN_WINDOW_MS, MAX_WINDOW_MS);
        while let Some(&(ts, _)) = self.events.front() {
            if now_ms >= ts && now_ms.saturating_sub(ts) >= keep_ms {
                if let Some((_, prov)) = self.events.pop_front() {
                    if let Some(cnt) = self.counts.get_mut(&prov) {
                        if *cnt > 1 {
                            *cnt -= 1;
                        } else {
                            self.counts.remove(&prov);
                        }
                    }
                }
            } else {
                break;
            }
        }
    }

    fn push(&mut self, prov: Arc<str>, now_ms: i64, retention_ms: i64) {
        self.evict_before(now_ms, retention_ms);
        self.events.push_back((now_ms, Arc::clone(&prov)));
        *self.counts.entry(prov).or_insert(0) += 1;
    }

    fn snapshot(
        &mut self,
        target_provider: &str,
        now_ms: i64,
        window_ms: i64,
        retention_ms: i64,
    ) -> ShareSnapshot {
        let effective_retention = retention_ms.max(window_ms);
        self.evict_before(now_ms, effective_retention);
        let prov_lower = target_provider.trim().to_ascii_lowercase();
        let mut by_provider = BTreeMap::new();
        let mut total = 0usize;
        let mut count = 0usize;

        if window_ms >= effective_retention {
            for (prov, &cnt) in &self.counts {
                if cnt == 0 {
                    continue;
                }
                total = total.saturating_add(cnt);
                if prov.as_ref() == prov_lower {
                    count = count.saturating_add(cnt);
                }
                by_provider.insert(prov.as_ref().to_string(), cnt);
            }
        } else {
            let keep_ms = window_ms.clamp(MIN_WINDOW_MS, MAX_WINDOW_MS);
            for (ts, prov) in self.events.iter().rev() {
                if now_ms >= *ts && now_ms.saturating_sub(*ts) >= keep_ms {
                    break;
                }
                total = total.saturating_add(1);
                if prov.as_ref() == prov_lower {
                    count = count.saturating_add(1);
                }
                *by_provider.entry(prov.as_ref().to_string()).or_insert(0) += 1;
            }
        }

        ShareSnapshot {
            provider: prov_lower,
            total,
            count,
            by_provider,
            window_ms,
        }
    }
}

/// Logging mode for evaluation calls.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogMode {
    All,
    BlockOnly,
}

/// Pure rolling-window share state machine.
#[derive(Debug, Default)]
pub struct ShareRegulator {
    models: HashMap<String, ModelWindow>,
    providers: HashMap<String, Arc<str>>,
}

impl ShareRegulator {
    pub fn new() -> Self {
        Self::default()
    }

    fn intern_provider(&mut self, provider_lower: &str) -> Arc<str> {
        if let Some(existing) = self.providers.get(provider_lower) {
            return Arc::clone(existing);
        }
        let arc: Arc<str> = Arc::from(provider_lower);
        self.providers
            .insert(provider_lower.to_string(), Arc::clone(&arc));
        arc
    }

    pub fn record_primary_pick(
        &mut self,
        model: &str,
        provider: &str,
        now_ms: i64,
        retention_ms: i64,
    ) {
        let model_key = model.trim().to_ascii_lowercase();
        let prov_lower = provider.trim().to_ascii_lowercase();
        if model_key.is_empty() || prov_lower.is_empty() {
            return;
        }
        let prov_arc = self.intern_provider(&prov_lower);
        let window = self.models.entry(model_key).or_default();
        window.push(prov_arc, now_ms, retention_ms);
    }

    #[cfg(test)]
    pub fn snapshot(
        &mut self,
        model: &str,
        target_provider: &str,
        now_ms: i64,
        window_ms: i64,
    ) -> ShareSnapshot {
        let model_key = model.trim().to_ascii_lowercase();
        let prov_lower = target_provider.trim().to_ascii_lowercase();
        if model_key.is_empty() {
            return ShareSnapshot {
                provider: prov_lower,
                window_ms,
                ..ShareSnapshot::default()
            };
        }
        let Some(window) = self.models.get_mut(&model_key) else {
            return ShareSnapshot {
                provider: prov_lower,
                window_ms,
                ..ShareSnapshot::default()
            };
        };
        window.snapshot(&prov_lower, now_ms, window_ms, window_ms)
    }

    pub fn evaluate_provider_and_prepare_log(
        &mut self,
        cfg: &ShareTargetConfig,
        target_provider: &str,
        model: &str,
        candidates: &[&str],
        log_mode: LogMode,
        now_ms: i64,
    ) -> (bool, ShareSnapshot, Option<String>) {
        let prov_lower = target_provider.trim().to_ascii_lowercase();
        let Some(prov_cfg) = cfg.provider_config(&prov_lower) else {
            return (false, ShareSnapshot::default(), None);
        };
        let Some(target_pct) = prov_cfg.target_for_at(model, now_ms) else {
            return (false, ShareSnapshot::default(), None);
        };
        let model_key = model.trim().to_ascii_lowercase();
        let retention_ms = cfg.max_window_ms();
        let window = self.models.entry(model_key.clone()).or_default();
        let snapshot = window.snapshot(&prov_lower, now_ms, prov_cfg.window_ms(), retention_ms);
        let should_block = snapshot.exceeds_target(target_pct);

        let should_emit = match log_mode {
            LogMode::All => true,
            LogMode::BlockOnly => should_block,
        };
        if !should_emit {
            return (should_block, snapshot, None);
        }

        let remaining_storage: Vec<&str>;
        let (slot_map, throttle_ms, action, rem_list): (
            &mut HashMap<String, (i64, u64)>,
            i64,
            String,
            &[&str],
        ) = if should_block {
            remaining_storage = candidates
                .iter()
                .copied()
                .filter(|p| !p.eq_ignore_ascii_case(&prov_lower))
                .collect();
            (
                &mut window.last_block_log,
                BLOCK_LOG_THROTTLE_MS,
                format!("block_{prov_lower}"),
                &remaining_storage,
            )
        } else {
            (
                &mut window.last_decision_log,
                DECISION_LOG_THROTTLE_MS,
                format!("allow_{prov_lower}"),
                candidates,
            )
        };

        let log_line = match slot_map.get_mut(&prov_lower) {
            Some((last_ts, suppressed))
                if now_ms >= *last_ts && now_ms.saturating_sub(*last_ts) < throttle_ms =>
            {
                *suppressed = suppressed.saturating_add(1);
                None
            }
            entry => {
                let suppressed = entry.as_ref().map(|(_, s)| *s).unwrap_or(0);
                slot_map.insert(prov_lower.clone(), (now_ms, 0));
                Some(format_share_log(
                    &model_key,
                    &prov_lower,
                    &snapshot,
                    target_pct,
                    rem_list,
                    &action,
                    suppressed,
                ))
            }
        };

        (should_block, snapshot, log_line)
    }

    pub fn evaluate_and_prepare_log(
        &mut self,
        cfg: &ShareTargetConfig,
        model: &str,
        candidates: &[&str],
        log_mode: LogMode,
        now_ms: i64,
    ) -> (bool, ShareSnapshot, Option<String>) {
        self.evaluate_provider_and_prepare_log(
            cfg,
            DEFAULT_PROVIDER,
            model,
            candidates,
            log_mode,
            now_ms,
        )
    }
}

fn format_share_log(
    model_key: &str,
    provider: &str,
    snapshot: &ShareSnapshot,
    target_pct: f64,
    remaining_after_block: &[&str],
    action: &str,
    suppressed: u64,
) -> String {
    let mut providers: Vec<(&String, &usize)> = snapshot.by_provider.iter().collect();
    providers.sort_by(|a, b| b.1.cmp(a.1).then_with(|| a.0.cmp(b.0)));
    let breakdown = if providers.is_empty() {
        "none".to_string()
    } else {
        providers
            .into_iter()
            .take(5)
            .map(|(p, c)| format!("{p}:{c}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let remaining = if remaining_after_block.is_empty() {
        "none".to_string()
    } else {
        remaining_after_block.join(", ")
    };
    let window_min = (snapshot.window_ms as f64) / 60_000.0;
    let share_pct = snapshot.share_pct();
    format!(
        "model={model_key} windowMin={window_min:.1} {provider}={} total={} sharePct={share_pct:.2}% targetPct={target_pct:.1}% breakdown=[{breakdown}] remaining=[{remaining}] action={action} suppressed={suppressed}",
        snapshot.count, snapshot.total
    )
}

/// Explicit 503 returned when rolling share gating leaves zero candidate providers (no fallback).
pub fn share_capped_error(model: &str, provider: &str) -> GatewayError {
    let code = if provider.eq_ignore_ascii_case(DEFAULT_PROVIDER) {
        "officeace_share_capped"
    } else {
        "provider_share_capped"
    };
    GatewayError::with_status(
        503,
        format!(
            "模型 {model} 当前提供商（{provider}）滚动占比已达设定上限且无可用备选渠道；已强制阻断，未回退放行"
        ),
    )
    .with_code(code)
}

/// Owned per-server rolling share regulator (zero process-global singletons).
#[derive(Debug)]
pub struct ShareRegulatorController {
    kv: KvHotConfig<ShareTargetConfig>,
    regulator: Mutex<ShareRegulator>,
    starvation_log_ms: Mutex<HashMap<String, (i64, u64)>>,
}

impl ShareRegulatorController {
    pub fn new(db: Option<Db>) -> Self {
        Self {
            kv: KvHotConfig::new(
                db,
                KEY_SHARE_TARGET,
                LEGACY_KEYS_SHARE_TARGET,
                ShareTargetConfig::parse_from_kv,
            ),
            regulator: Mutex::new(ShareRegulator::new()),
            starvation_log_ms: Mutex::new(HashMap::new()),
        }
    }

    pub fn current_config(&self, now_ms: i64) -> ShareTargetConfig {
        self.kv.get(now_ms)
    }

    pub fn invalidate(&self) {
        self.kv.invalidate();
    }

    pub fn config_probe_json(&self, now_ms: i64) -> Value {
        let cfg = self.current_config(now_ms);
        let mut map = serde_json::Map::new();
        for (prov, prov_cfg) in &cfg.providers {
            map.insert(prov.clone(), prov_cfg.probe_json(now_ms));
        }
        serde_json::json!({
            "enabled": cfg.is_active(),
            "providers": map,
        })
    }

    /// Whether `provider` currently has an active KV share target rule (`providerShareTarget`).
    pub fn has_active_provider_rule(&self, provider: &str, now_ms: i64) -> bool {
        let cfg = self.current_config(now_ms);
        cfg.provider_config(provider)
            .is_some_and(ProviderShareConfig::is_active)
    }

    /// Record a primary bound route selection (callers must omit failed/fallback attempts).
    pub fn record_primary_pick(&self, model: &str, provider: &str, now_ms: i64) {
        if model.trim().is_empty() || provider.trim().is_empty() {
            return;
        }
        let cfg = self.current_config(now_ms);
        let retention_ms = if cfg.is_active() {
            cfg.max_window_ms()
        } else {
            DEFAULT_WINDOW_MS
        };
        let mut guard = self.regulator.lock().unwrap_or_else(|e| e.into_inner());
        guard.record_primary_pick(model, provider, now_ms, retention_ms);
    }

    /// Filter active candidate providers according to configured share ceilings and sticky bypass rules.
    ///
    /// Returns `(remaining, blocked_provider_name, sticky_only_providers)`.
    pub fn filter_active_providers_with_sticky<'a>(
        &self,
        model: &str,
        mut providers: Vec<&'a str>,
        sticky_provider: Option<&str>,
        now_ms: i64,
        log_mode: LogMode,
    ) -> (Vec<&'a str>, Option<String>, Vec<String>) {
        if providers.is_empty() {
            return (providers, None, Vec::new());
        }
        let cfg = self.current_config(now_ms);
        if !cfg.is_active() {
            return (providers, None, Vec::new());
        }

        let mut logs = Vec::new();
        let mut blocked_provider: Option<String> = None;
        let mut sticky_only_providers: Vec<String> = Vec::new();
        let mut strip_providers: Vec<String> = Vec::new();

        {
            let all_strs: Vec<&str> = providers.to_vec();
            let mut guard = self.regulator.lock().unwrap_or_else(|e| e.into_inner());
            for (prov_name, prov_cfg) in &cfg.providers {
                let present = providers
                    .iter()
                    .any(|p| p.eq_ignore_ascii_case(prov_name));
                if !present || prov_cfg.target_for_at(model, now_ms).is_none() {
                    continue;
                }
                let (should_block, _snap, line) = guard.evaluate_provider_and_prepare_log(
                    &cfg,
                    prov_name,
                    model,
                    &all_strs,
                    log_mode,
                    now_ms,
                );
                if let Some(line) = line {
                    logs.push(line);
                }
                if should_block {
                    if blocked_provider.is_none() {
                        blocked_provider = Some(prov_name.clone());
                    }
                    if prov_cfg.preserves_sticky()
                        && sticky_provider.is_some_and(|p| p.eq_ignore_ascii_case(prov_name))
                    {
                        sticky_only_providers.push(prov_name.clone());
                    } else {
                        strip_providers.push(prov_name.clone());
                    }
                }
            }
        }

        for line in logs {
            logging::log("[ShareRegulator]", &line);
        }

        if !strip_providers.is_empty() {
            providers.retain(|p| {
                !strip_providers
                    .iter()
                    .any(|blocked| p.eq_ignore_ascii_case(blocked))
            });
        }
        (providers, blocked_provider, sticky_only_providers)
    }

    pub fn filter_providers_with_sticky(
        &self,
        model: &str,
        candidates: Vec<String>,
        sticky_provider: Option<&str>,
        now_ms: i64,
    ) -> Result<Vec<String>, GatewayError> {
        let refs: Vec<&str> = candidates.iter().map(String::as_str).collect();
        let (remaining, blocked_provider, _sticky_only) = self.filter_active_providers_with_sticky(
            model,
            refs,
            sticky_provider,
            now_ms,
            LogMode::All,
        );
        if remaining.is_empty() {
            if let Some(blocked) = blocked_provider {
                return Err(share_capped_error(model, &blocked));
            }
        }
        Ok(remaining.into_iter().map(str::to_string).collect())
    }

    /// Returns providers from `original` that were share-stripped (absent from `remaining`) or
    /// narrowed to `sticky_only`, AND explicitly opted into `allowFallbackWhenStarved`.
    ///
    /// Preserves original provider ordering so fail-open recovery only activates when every
    /// non-capped alternative fails to produce a routable account.
    pub fn starvation_fallback_providers<'a>(
        &self,
        model: &str,
        original: &[&'a str],
        remaining: &[&str],
        sticky_only: &[String],
        now_ms: i64,
    ) -> Vec<&'a str> {
        if original.is_empty() {
            return Vec::new();
        }
        let cfg = self.current_config(now_ms);
        if !cfg.is_active() {
            return Vec::new();
        }
        original
            .iter()
            .copied()
            .filter(|&prov| {
                let was_stripped = !remaining.iter().any(|p| p.eq_ignore_ascii_case(prov));
                let was_sticky_only = sticky_only.iter().any(|p| p.eq_ignore_ascii_case(prov));
                (was_stripped || was_sticky_only)
                    && cfg.provider_config(prov).is_some_and(|pc| {
                        pc.allows_fallback_when_starved() && pc.target_for_at(model, now_ms).is_some()
                    })
            })
            .collect()
    }

    /// Emits a 30s-throttled notice when starvation fallback temporarily exempts capped providers.
    pub fn log_starvation_fallback(
        &self,
        model: &str,
        providers: &[&str],
        trigger: &str,
        now_ms: i64,
    ) {
        if providers.is_empty() {
            return;
        }
        let key = format!("{}:{}", model.trim().to_ascii_lowercase(), providers.join(","));
        let emit = {
            let mut map = self
                .starvation_log_ms
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            match map.get_mut(&key) {
                Some((last_ts, suppressed))
                    if now_ms >= *last_ts && now_ms.saturating_sub(*last_ts) < DECISION_LOG_THROTTLE_MS =>
                {
                    *suppressed = suppressed.saturating_add(1);
                    None
                }
                entry => {
                    let suppressed = entry.as_ref().map(|(_, s)| *s).unwrap_or(0);
                    map.insert(key, (now_ms, 0));
                    Some(suppressed)
                }
            }
        };
        if let Some(suppressed) = emit {
            logging::log(
                "[ShareRegulator]",
                &format!(
                    "model={} 备选渠道已不可用（{}），按 allowFallbackWhenStarved 临时放行受限渠道 [{}] 保生产流量（suppressed={}）",
                    model.trim().to_ascii_lowercase(),
                    trigger,
                    providers.join(", "),
                    suppressed
                ),
            );
        }
    }

    #[cfg(test)]
    pub(crate) fn set_config_override_for_test(&self, cfg: Option<ShareTargetConfig>) {
        self.kv.set_override(cfg);
    }

    #[cfg(test)]
    pub(crate) fn snapshot_for_test(
        &self,
        model: &str,
        provider: &str,
        now_ms: i64,
        window_ms: i64,
    ) -> ShareSnapshot {
        self.regulator
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .snapshot(model, provider, now_ms, window_ms)
    }
}

#[cfg(test)]
mod tests {
    use super::super::kv_cache::DEFAULT_KV_REFRESH_INTERVAL_MS;
    use super::*;
    use crate::server::db::schema;
    use serde_json::json;

    #[test]
    fn parse_kv_supports_structured_flat_zero_100_disabled_and_multi_provider() {
        assert!(!ShareTargetConfig::parse_kv_value(None).is_active());
        assert!(!ShareTargetConfig::parse_kv_value(Some("null")).is_active());
        assert!(!ShareTargetConfig::parse_kv_value(Some("")).is_active());
        assert!(!ShareTargetConfig::parse_kv_value(Some("not-json")).is_active());

        let disabled = ShareTargetConfig::parse_kv_value(Some(
            r#"{"enabled":false,"windowMinutes":15,"default":90,"models":{"glm-5.3":80}}"#,
        ));
        assert!(!disabled.is_active());
        assert_eq!(disabled.target_for("glm-5.3"), None);

        let structured = ShareTargetConfig::parse_kv_value(Some(
            r#"{"enabled":true,"windowMinutes":15,"default":90,"models":{"DeepSeek-V4.1-Flash":90,"glm-5.3":85,"kimi-k3":100,"free-only":0}}"#,
        ));
        assert!(structured.is_active());
        assert_eq!(structured.window_ms(), 15 * 60_000);
        assert_eq!(structured.target_for("deepseek-v4.1-flash"), Some(90.0));
        assert_eq!(structured.target_for("glm-5.3"), Some(85.0));
        assert_eq!(structured.target_for("kimi-k3"), None);
        assert_eq!(structured.target_for("free-only"), Some(0.0));
        assert_eq!(structured.target_for("glm-5.3-flash"), Some(90.0));

        let flat = ShareTargetConfig::parse_kv_value(Some(
            r#"{"windowSeconds":60,"*":"80","glm-5.3":"75"}"#,
        ));
        assert!(flat.is_active());
        assert_eq!(flat.window_ms(), 60_000);
        assert_eq!(flat.target_for("other-model"), Some(80.0));
        assert_eq!(flat.target_for("glm-5.3"), Some(75.0));

        let multi = ShareTargetConfig::parse_from_kv(
            Some(
                r#"{"enabled":true,"providers":{"officeace":{"default":80},"loomy":{"models":{"glm-5.3":30}}}}"#,
            ),
            false,
        );
        assert_eq!(multi.target_for_provider("officeace", "glm-5.3"), Some(80.0));
        assert_eq!(multi.target_for_provider("loomy", "glm-5.3"), Some(30.0));
        assert_eq!(multi.target_for_provider("loomy", "other"), None);

        let empty = ShareSnapshot::default();
        assert!(empty.exceeds_target(0.0));
        assert!(!empty.exceeds_target(90.0));
    }

    #[test]
    fn u2_log_snapshot_consistency_and_rate_limiting() {
        let cfg = ShareTargetConfig::parse_kv_value(Some(
            r#"{"enabled":true,"windowMinutes":15,"models":{"glm-5.3-flash":75}}"#,
        ));
        let mut reg = ShareRegulator::new();
        let t0 = 1_700_000_000_000i64;
        for _ in 0..17 {
            reg.record_primary_pick("glm-5.3-flash", "officeace", t0, cfg.window_ms());
        }
        for _ in 0..3 {
            reg.record_primary_pick("glm-5.3-flash", "loomy", t0, cfg.window_ms());
        }

        let (blocked0, snap0, log0) = reg.evaluate_and_prepare_log(
            &cfg,
            "glm-5.3-flash",
            &["officeace", "loomy"],
            LogMode::All,
            t0 + 1000,
        );
        assert!(blocked0);
        assert_eq!((snap0.count, snap0.total), (17, 20));
        let line0 = log0.expect("first block must emit log");
        assert!(
            line0.contains("officeace=17 total=20 sharePct=85.00% targetPct=75.0%"),
            "{line0}"
        );
        assert!(line0.contains("breakdown=[officeace:17, loomy:3]"), "{line0}");
        assert!(
            line0.contains("remaining=[loomy] action=block_officeace suppressed=0"),
            "{line0}"
        );

        for step in 1..=5 {
            let (b, s, l) = reg.evaluate_and_prepare_log(
                &cfg,
                "glm-5.3-flash",
                &["officeace", "loomy"],
                LogMode::All,
                t0 + 1000 + step * 1000,
            );
            assert!(b);
            assert_eq!((s.count, s.total), (17, 20));
            assert!(l.is_none());
        }

        let (blocked1, snap1, log1) = reg.evaluate_and_prepare_log(
            &cfg,
            "glm-5.3-flash",
            &["officeace", "loomy"],
            LogMode::All,
            t0 + 12_000,
        );
        assert!(blocked1);
        assert_eq!((snap1.count, snap1.total), (17, 20));
        let line1 = log1.expect("after 10s must emit summary log");
        assert!(
            line1.contains("officeace=17 total=20 sharePct=85.00% targetPct=75.0%"),
            "{line1}"
        );
        assert!(line1.contains("suppressed=5"), "{line1}");
    }

    #[test]
    fn u2_kv_hot_reload_and_reserved_kv_protection_with_legacy_and_primary_keys() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("u2-kv.db")).unwrap();
        let t0 = 1_700_000_000_000i64;
        let ctrl = ShareRegulatorController::new(Some(db.clone()));

        assert!(!ctrl.current_config(t0).is_active());
        assert!(schema::is_reserved(KEY_SHARE_TARGET));
        assert!(schema::is_reserved(LEGACY_KEY_SHARE_TARGET));

        // Legacy key works when primary is absent
        db.with(|conn| {
            conn.execute(
                "INSERT INTO kv(key, value) VALUES (?1, ?2)",
                rusqlite::params![
                    LEGACY_KEY_SHARE_TARGET,
                    r#"{"enabled":true,"windowMinutes":15,"default":90,"models":{"glm-5.3":85}}"#
                ],
            )
            .unwrap();
            let raw = json!({"unrelated": 123}).as_object().unwrap().clone();
            crate::server::config::sql::write_conn(conn, &raw).unwrap();
        });

        let t_reload = t0 + DEFAULT_KV_REFRESH_INTERVAL_MS + 10;
        let cfg = ctrl.current_config(t_reload);
        assert!(cfg.is_active());
        assert_eq!(cfg.target_for("glm-5.3"), Some(85.0));
        assert_eq!(cfg.target_for("deepseek-v4.1-flash"), Some(90.0));

        // Primary key overrides legacy key and supports non-officeace providers
        db.with(|conn| {
            conn.execute(
                "INSERT INTO kv(key, value) VALUES (?1, ?2)",
                rusqlite::params![
                    KEY_SHARE_TARGET,
                    r#"{"enabled":true,"providers":{"loomy":{"default":40},"officeace":{"default":70}}}"#
                ],
            )
            .unwrap();
        });
        let t_reload2 = t_reload + DEFAULT_KV_REFRESH_INTERVAL_MS + 10;
        let cfg2 = ctrl.current_config(t_reload2);
        assert_eq!(cfg2.target_for_provider("loomy", "glm-5.3"), Some(40.0));
        assert_eq!(cfg2.target_for_provider("officeace", "glm-5.3"), Some(70.0));

        for _ in 0..5 {
            ctrl.record_primary_pick("glm-5.3", "loomy", t_reload2);
        }
        let err = ctrl
            .filter_providers_with_sticky("glm-5.3", vec!["loomy".into()], None, t_reload2 + 1)
            .unwrap_err();
        assert_eq!(err.status_code, 503);
        assert_eq!(err.code.as_deref(), Some("provider_share_capped"));
    }

    #[test]
    fn heterogeneous_multi_provider_windows_do_not_evict_longer_retention() {
        // loomy has a 1-minute window (50%), officeace has a 15-minute window (80%).
        let cfg = ShareTargetConfig::parse_from_kv(
            Some(
                r#"{
                    "enabled": true,
                    "providers": {
                        "loomy": { "windowMinutes": 1, "default": 50 },
                        "officeace": { "windowMinutes": 15, "default": 80 }
                    }
                }"#,
            ),
            false,
        );
        let max_ret = cfg.max_window_ms();
        assert_eq!(max_ret, 15 * 60_000);

        let mut reg = ShareRegulator::new();
        let t0 = 1_700_000_000_000i64;
        // At t0: 9 officeace + 1 loomy (10 events inside 15m window; 90% officeace).
        for _ in 0..9 {
            reg.record_primary_pick("glm-5.3", "officeace", t0, max_ret);
        }
        reg.record_primary_pick("glm-5.3", "loomy", t0, max_ret);

        // At t0 + 2m: add 1 fresh officeace event (so 1m window = [1 officeace, 0 loomy];
        // 15m window MUST still retain the 9 officeace + 1 loomy from t0!).
        let t_check = t0 + 2 * 60_000;
        reg.record_primary_pick("glm-5.3", "officeace", t_check, max_ret);

        // Evaluate short-window provider ("loomy") first.
        let (block_loomy, snap_loomy, _) = reg.evaluate_provider_and_prepare_log(
            &cfg,
            "loomy",
            "glm-5.3",
            &["loomy", "officeace"],
            LogMode::BlockOnly,
            t_check + 1,
        );
        assert!(!block_loomy, "in 1m window loomy share is 0/1 = 0% < 50%");
        assert_eq!((snap_loomy.count, snap_loomy.total), (0, 1));

        // Now evaluate longer-window provider ("officeace"); 1m evaluation must NOT have evicted t0!
        let (block_oa, snap_oa, _) = reg.evaluate_provider_and_prepare_log(
            &cfg,
            "officeace",
            "glm-5.3",
            &["loomy", "officeace"],
            LogMode::BlockOnly,
            t_check + 1,
        );
        assert!(block_oa, "in 15m window officeace share is 10/11 = 90.9% >= 80%");
        assert_eq!((snap_oa.count, snap_oa.total), (10, 11));
    }

    #[test]
    fn beijing_hour_schedule_overrides_share_targets_by_time_of_day() {
        use chrono::{FixedOffset, TimeZone};
        let bj = |hh: u32, mm: u32| -> i64 {
            FixedOffset::east_opt(8 * 3600)
                .unwrap()
                .with_ymd_and_hms(2026, 12, 5, hh, mm, 0)
                .single()
                .unwrap()
                .timestamp_millis()
        };

        let cfg = ShareTargetConfig::parse_kv_value(Some(
            r#"{
                "enabled": true,
                "preserveSticky": true,
                "windowMinutes": 15,
                "default": 80,
                "models": { "deepseek-v4.1-flash": 75 },
                "schedule": [
                    { "startBjHour": 0, "endBjHour": 2, "default": 40, "models": { "deepseek-v4.1-flash": 35 } },
                    { "startBjHour": 2, "endBjHour": 8, "default": 25, "models": { "deepseek-v4.1-flash": 20 } },
                    { "startBjHour": 18, "endBjHour": 24, "models": { "deepseek-v4.1-flash": 85 } }
                ]
            }"#,
        ));
        let prov = cfg.provider_config("officeace").expect("officeace rule");

        // 00:30 BJ -> [0, 2) window
        assert_eq!(prov.target_for_at("deepseek-v4.1-flash", bj(0, 30)), Some(35.0));
        assert_eq!(prov.target_for_at("glm-5.3", bj(0, 30)), Some(40.0));
        // 04:15 BJ -> [2, 8) deep-night window
        assert_eq!(prov.target_for_at("deepseek-v4.1-flash", bj(4, 15)), Some(20.0));
        assert_eq!(prov.target_for_at("glm-5.3", bj(4, 15)), Some(25.0));
        // 10:00 BJ -> base daytime targets
        assert_eq!(prov.target_for_at("deepseek-v4.1-flash", bj(10, 0)), Some(75.0));
        assert_eq!(prov.target_for_at("glm-5.3", bj(10, 0)), Some(80.0));
        // 20:00 BJ -> [18, 24) evening peak override (model overrides to 85; unspecified model falls back to base 80)
        assert_eq!(prov.target_for_at("deepseek-v4.1-flash", bj(20, 0)), Some(85.0));
        assert_eq!(prov.target_for_at("glm-5.3", bj(20, 0)), Some(80.0));

        // Verify live regulator blocks at 30% during 04:00 (cap=20%) yet allows at 10:00 (cap=75%).
        let mut reg = ShareRegulator::new();
        let t_night = bj(4, 30);
        for _ in 0..3 {
            reg.record_primary_pick("deepseek-v4.1-flash", "officeace", t_night, cfg.max_window_ms());
        }
        for _ in 0..7 {
            reg.record_primary_pick("deepseek-v4.1-flash", "loomy", t_night, cfg.max_window_ms());
        }
        let (blk_night, _, _) = reg.evaluate_and_prepare_log(
            &cfg,
            "deepseek-v4.1-flash",
            &["officeace", "loomy"],
            LogMode::BlockOnly,
            t_night + 1_000,
        );
        assert!(blk_night, "30% share must be blocked under 02:00-08:00 20% cap");

        let t_day = bj(10, 30);
        for _ in 0..3 {
            reg.record_primary_pick("deepseek-v4.1-flash", "officeace", t_day, cfg.max_window_ms());
        }
        for _ in 0..7 {
            reg.record_primary_pick("deepseek-v4.1-flash", "codearts", t_day, cfg.max_window_ms());
        }
        let (blk_day, _, _) = reg.evaluate_and_prepare_log(
            &cfg,
            "deepseek-v4.1-flash",
            &["officeace", "codearts"],
            LogMode::BlockOnly,
            t_day + 1_000,
        );
        assert!(!blk_day, "30% share must be allowed under 08:00-18:00 75% cap");

        // Overnight wrap window + explicit 100% uncap override.
        let wrap_cfg = ShareTargetConfig::parse_kv_value(Some(
            r#"{
                "enabled": true,
                "default": 50,
                "schedule": [
                    { "startBjHour": 22, "endBjHour": 6, "default": 20 },
                    { "startBjHour": 19, "endBjHour": 22, "default": 100 }
                ]
            }"#,
        ));
        let wp = wrap_cfg.provider_config("officeace").unwrap();
        assert_eq!(wp.target_for_at("deepseek-v4.1-flash", bj(23, 0)), Some(20.0));
        assert_eq!(wp.target_for_at("deepseek-v4.1-flash", bj(5, 59)), Some(20.0));
        assert_eq!(wp.target_for_at("deepseek-v4.1-flash", bj(6, 0)), Some(50.0));
        assert_eq!(wp.target_for_at("deepseek-v4.1-flash", bj(20, 0)), None);
    }

    #[test]
    fn allow_fallback_when_starved_parses_inherits_and_identifies_candidates() {
        let cfg = ShareTargetConfig::parse_from_kv(
            Some(
                r#"{
                    "enabled": true,
                    "allowFallbackWhenStarved": true,
                    "providers": {
                        "codearts": { "models": { "deepseek-v4.1-flash": 55 } },
                        "officeace": { "allowFallbackWhenStarved": false, "models": { "deepseek-v4.1-flash": 25 } }
                    }
                }"#,
            ),
            false,
        );
        assert!(cfg.allows_fallback_when_starved_for("codearts"));
        assert!(!cfg.allows_fallback_when_starved_for("officeace"));

        let ctrl = ShareRegulatorController::new(None);
        ctrl.set_config_override_for_test(Some(cfg));
        let t0 = 1_700_000_000_000i64;
        let orig = ["officeace", "codearts", "loomy"];
        let rem = ["loomy"];
        let fallbacks = ctrl.starvation_fallback_providers("deepseek-v4.1-flash", &orig, &rem, &[], t0);
        assert_eq!(fallbacks, vec!["codearts"]);

        // Sticky-only provider with allowFallbackWhenStarved=true is also eligible for starvation fallback.
        let sticky_rem = ["codearts", "loomy"];
        let sticky_only = vec!["codearts".to_string()];
        let fallbacks_sticky = ctrl.starvation_fallback_providers(
            "deepseek-v4.1-flash",
            &orig,
            &sticky_rem,
            &sticky_only,
            t0,
        );
        assert_eq!(fallbacks_sticky, vec!["codearts"]);
    }
}
