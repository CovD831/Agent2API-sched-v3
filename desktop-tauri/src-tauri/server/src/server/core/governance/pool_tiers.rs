//! Per-provider account sub-pool tiering & soft-drain controller (`kv.accountPoolTiers`, disabled by default).
//!
//! Enables a single provider (e.g. `raccoon`) to be cleanly partitioned into a high-credit
//! dedicated sub-pool (e.g. `premium` for a higher-tier pricing group) and a standard pool:
//! - Accounts with remaining credits `>= reentryCredits` (and not on excluded exit proxies)
//!   promote into `PremiumActive` (optionally capped by `maxPremiumAccounts`).
//! - When a `PremiumActive` account's remaining credits drop `< exitCredits` (or its exit proxy
//!   becomes excluded, or `maxPremiumAccounts` is lowered), it enters `PremiumDraining`:
//!   - For `premium` requests: placed in `soft_drain_ids` ("止新不断老", existing sticky sessions
//!     keep hitting prompt cache for up to `drainGraceMinutes`, while new flows stop entering).
//!   - For `standard` requests: still hard-excluded until draining completes so standard traffic
//!     never fights in-flight premium sessions.
//! - Once `drainGraceMinutes` elapses (or the account becomes permanently unroutable / depleted),
//!   it transitions to `Standard` and will not flap back to `PremiumActive` until its credits reach
//!   `reentryCredits` again (hysteresis anti-flap).
//! - When a `premium` request finds the primary pool saturated/unavailable and `allowOverflow` is
//!   enabled, the scheduler bridge performs a secondary pass on `Standard` accounts (preferring
//!   accounts with remaining `>= overflowMinCredits`) with sticky binding suppressed so the next
//!   turn returns to `premium` as soon as capacity frees up.
//! - Runtime tier states persist with 60s throttling to `kv.accountPoolTiersState` so restarts
//!   preserve active/draining membership without spurious pool churn.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::kv_cache::KvHotConfig;
use crate::server::core::account_store::RoutingSnapshot;
use crate::server::core::{limiter, routing, usage_records};
use crate::server::db::Db;
use crate::server::logging;

/// Primary KV key for account sub-pool tiering configuration (registered in `RESERVED_KV_KEYS`).
pub const KEY_ACCOUNT_POOL_TIERS: &str = "accountPoolTiers";
/// Reserved KV key storing compact runtime tier membership & draining timestamps across restarts.
pub const KEY_ACCOUNT_POOL_TIERS_STATE: &str = "accountPoolTiersState";
const LEGACY_KEYS_POOL_TIERS: &[&str] = &[];

const RECONCILE_BUCKET_MS: i64 = 5_000;
const PERSIST_FLUSH_INTERVAL_MS: i64 = 60_000;
const LOG_THROTTLE_MS: i64 = 60_000;
const DEFAULT_POOL_ID: &str = "premium";
const DEFAULT_DRAIN_GRACE_MINUTES: u32 = 20;
const MAX_DRAIN_GRACE_MINUTES: u32 = 240;
const MAX_PERSISTED_ACCOUNTS: usize = 8_192;

/// Normalized pool selector parsed from `ApiKeyEntry.account_pool` / `KeyScope.account_pool`.
pub const POOL_STANDARD: &str = "standard";
pub const POOL_ALL: &str = "all";

/// Normalizes an `accountPool` identifier (`""` = default standard pool).
pub fn normalize_pool_id(raw: &str) -> String {
    raw.trim().to_ascii_lowercase()
}

/// Extracts the normalized proxy group label for an account JSON object (preferring `public_by_id`).
pub(crate) fn extract_proxy_group(acc: &Value) -> String {
    let source = acc
        .pointer("/proxy/source")
        .or_else(|| acc.pointer("/proxy/config/source"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    if source == "direct" {
        return "direct".to_string();
    }
    let has_error = acc
        .pointer("/proxy/error")
        .and_then(Value::as_str)
        .is_some_and(|e| !e.trim().is_empty());
    if !has_error {
        if let Some(label) = acc
            .pointer("/proxy/label")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty() && *s != "直连" && *s != "解析失败")
        {
            return label.to_string();
        }
    }
    if let Some(proxy_id) = acc
        .pointer("/proxy/config/proxyId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return proxy_id.to_string();
    }
    if !has_error {
        if let Some(host) = acc
            .pointer("/proxy/host")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return host.to_string();
        }
    }
    "direct".to_string()
}

/// Per-provider sub-pool tiering rule.
#[derive(Clone, Debug, PartialEq)]
pub struct ProviderPoolTierRule {
    pub enabled: bool,
    /// Logical name of the isolated premium sub-pool (lowercased, default `"premium"`).
    pub pool_id: String,
    /// Remaining credit threshold below which a `PremiumActive` account enters `PremiumDraining`.
    pub exit_credits: f64,
    /// Remaining credit threshold at or above which a `Standard` account promotes to `PremiumActive`
    /// (`>= exit_credits`, hysteresis against boundary chattering).
    pub reentry_credits: f64,
    /// Soft-drain grace duration in minutes ("止新不断老") before releasing to `Standard` (`0` = immediate).
    pub drain_grace_minutes: u32,
    /// Optional cap on `PremiumActive` accounts (`0` = unlimited).
    pub max_premium_accounts: usize,
    /// Whether `pool_id` requests overflow to `Standard` when primary pool is saturated/empty.
    pub allow_overflow: bool,
    /// Preferred minimum remaining credits for overflow targets in `Standard` (`0.0` = any standard account).
    pub overflow_min_credits: f64,
    /// Whether `standard` requests may fall back into `PremiumActive` when standard is starved (default `false`).
    pub standard_starvation_fallback: bool,
    /// Proxy group labels (lowercased) excluded from `PremiumActive` membership.
    pub exclude_proxy_groups: Vec<String>,
}

impl Default for ProviderPoolTierRule {
    fn default() -> Self {
        Self {
            enabled: false,
            pool_id: DEFAULT_POOL_ID.to_string(),
            exit_credits: 0.0,
            reentry_credits: 0.0,
            drain_grace_minutes: DEFAULT_DRAIN_GRACE_MINUTES,
            max_premium_accounts: 0,
            allow_overflow: true,
            overflow_min_credits: 0.0,
            standard_starvation_fallback: false,
            exclude_proxy_groups: Vec::new(),
        }
    }
}

impl ProviderPoolTierRule {
    pub fn is_effective(&self) -> bool {
        self.enabled
            && !self.pool_id.is_empty()
            && self.pool_id != POOL_STANDARD
            && self.pool_id != POOL_ALL
            && (self.reentry_credits > 0.0 || self.exit_credits > 0.0 || self.max_premium_accounts > 0)
    }

    pub fn is_proxy_excluded(&self, proxy_group: &str) -> bool {
        if self.exclude_proxy_groups.is_empty() {
            return false;
        }
        let norm = proxy_group.trim().to_ascii_lowercase();
        self.exclude_proxy_groups.iter().any(|g| g == &norm)
    }

    pub fn drain_grace_ms(&self) -> i64 {
        i64::from(self.drain_grace_minutes).saturating_mul(60_000)
    }
}

/// Parsed `accountPoolTiers` configuration (`enabled == false` = no-op).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PoolTiersConfig {
    pub enabled: bool,
    pub providers: HashMap<String, ProviderPoolTierRule>,
}

impl PoolTiersConfig {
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
            let pool_id = obj
                .get("poolId")
                .and_then(Value::as_str)
                .map(normalize_pool_id)
                .filter(|s| !s.is_empty() && s != POOL_STANDARD && s != POOL_ALL)
                .unwrap_or_else(|| DEFAULT_POOL_ID.to_string());
            let exit_credits = parse_f64(obj.get("exitCredits")).unwrap_or(0.0).max(0.0);
            let raw_reentry = parse_f64(obj.get("reentryCredits"))
                .unwrap_or(exit_credits)
                .max(0.0);
            let reentry_credits = raw_reentry.max(exit_credits);
            let drain_grace_minutes = parse_u64(obj.get("drainGraceMinutes"))
                .unwrap_or(u64::from(DEFAULT_DRAIN_GRACE_MINUTES))
                .min(u64::from(MAX_DRAIN_GRACE_MINUTES)) as u32;
            let max_premium_accounts = parse_u64(obj.get("maxPremiumAccounts"))
                .unwrap_or(0)
                .min(100_000) as usize;
            let allow_overflow = obj
                .get("allowOverflow")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let overflow_min_credits = parse_f64(obj.get("overflowMinCredits"))
                .unwrap_or(0.0)
                .max(0.0);
            let standard_starvation_fallback = obj
                .get("standardStarvationFallback")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let mut exclude_proxy_groups: Vec<String> = Vec::new();
            if let Some(Value::Array(items)) = obj.get("excludeProxyGroups") {
                for item in items {
                    if let Some(s) = item.as_str() {
                        let norm = s.trim().to_ascii_lowercase();
                        if !norm.is_empty() && !exclude_proxy_groups.contains(&norm) {
                            exclude_proxy_groups.push(norm);
                        }
                    }
                }
            }
            let rule = ProviderPoolTierRule {
                enabled: true,
                pool_id,
                exit_credits,
                reentry_credits,
                drain_grace_minutes,
                max_premium_accounts,
                allow_overflow,
                overflow_min_credits,
                standard_starvation_fallback,
                exclude_proxy_groups,
            };
            if rule.is_effective() {
                providers.insert(key, rule);
            }
        }
        let enabled = !providers.is_empty();
        Self { enabled, providers }
    }

    pub fn is_active(&self) -> bool {
        self.enabled && !self.providers.is_empty()
    }

    pub fn rule_for(&self, provider: &str) -> Option<&ProviderPoolTierRule> {
        if !self.enabled {
            return None;
        }
        let key = provider.trim().to_ascii_lowercase();
        self.providers.get(&key).filter(|r| r.is_effective())
    }
}

fn parse_f64(value: Option<&Value>) -> Option<f64> {
    match value {
        Some(Value::Number(n)) => n.as_f64().filter(|v| v.is_finite()),
        Some(Value::String(s)) => s.trim().parse::<f64>().ok().filter(|v| v.is_finite()),
        _ => None,
    }
}

fn parse_u64(value: Option<&Value>) -> Option<u64> {
    match value {
        Some(Value::Number(n)) => n
            .as_u64()
            .or_else(|| n.as_f64().filter(|v| v.is_finite() && *v >= 0.0).map(|v| v as u64)),
        Some(Value::String(s)) => s.trim().parse::<u64>().ok(),
        _ => None,
    }
}

/// 3-state membership lifecycle for a single account under an active `ProviderPoolTierRule`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum AccountTierState {
    PremiumActive,
    PremiumDraining { started_at_ms: i64 },
    Standard,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PersistedPoolTiersState {
    version: u32,
    saved_at_ms: i64,
    #[serde(default)]
    accounts: HashMap<String, AccountTierState>,
}

/// Reconciled per-provider partition snapshot cached across requests.
#[derive(Clone, Debug, Default)]
pub struct ProviderPoolPartition {
    pub pool_id: String,
    pub premium_active: HashSet<String>,
    pub premium_draining: HashSet<String>,
    pub standard_eligible: HashSet<String>,
    pub standard_overflow_preferred: HashSet<String>,
    pub excluded_proxy_count: usize,
    pub all_provider_ids: HashSet<String>,
}

/// Read-only probe counters per provider for `/api/routing/scheduler` and `/api/governance`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProviderPoolTierSummary {
    pub pool_id: String,
    pub premium_active: usize,
    pub premium_draining: usize,
    pub standard_eligible: usize,
    pub standard_overflow_preferred: usize,
    pub excluded_proxy: usize,
    pub overflow_count: u64,
}

/// Per-request filtering plan resolved from `AccountPoolTiersController`.
#[derive(Clone, Debug, Default)]
pub struct PoolFilterPlan {
    /// Whether at least one provider in scope had an active `accountPoolTiers` rule applied.
    pub active: bool,
    /// Normalized pool name requested by this call (`"standard"`, `"all"`, or rule `pool_id`).
    pub requested_pool: String,
    /// Account IDs hard-excluded from the primary scheduling pass.
    pub primary_excluded: HashSet<String>,
    /// Account IDs soft-drained ("止新不断老") in the primary scheduling pass.
    pub primary_soft_drain: HashSet<String>,
    /// Whether overflow is permitted if the primary pass cannot schedule an account.
    pub overflow_enabled: bool,
    /// Preferred overflow pass `route_excluded_ids` (e.g. Standard accounts with `remaining >= overflowMinCredits`).
    pub overflow_preferred_excluded: Option<HashSet<String>>,
    /// Fallback overflow pass `route_excluded_ids` (any Standard account if preferred pass also fails).
    pub overflow_fallback_excluded: Option<HashSet<String>>,
}

#[derive(Debug)]
struct CachedPartitions {
    snapshot_id: u64,
    sources_gen: u64,
    usage_gen: u64,
    config_gen: u64,
    time_bucket: i64,
    by_provider: HashMap<String, Arc<ProviderPoolPartition>>,
}

#[derive(Debug, Default)]
struct PoolTiersState {
    accounts: HashMap<String, AccountTierState>,
    overflow_counts: HashMap<String, u64>,
    last_overflow_log_ms: HashMap<String, i64>,
    last_transition_log_ms: HashMap<String, i64>,
    cached: Option<CachedPartitions>,
}

/// Owned per-server account sub-pool tiering controller.
pub struct AccountPoolTiersController {
    db: Option<Db>,
    kv: KvHotConfig<PoolTiersConfig>,
    state: Mutex<PoolTiersState>,
    config_gen: std::sync::atomic::AtomicU64,
    dirty: AtomicBool,
    last_flush_ms: AtomicI64,
}

impl std::fmt::Debug for AccountPoolTiersController {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AccountPoolTiersController")
            .field("has_db", &self.db.is_some())
            .field("kv", &self.kv)
            .field("dirty", &self.dirty.load(Ordering::Relaxed))
            .finish()
    }
}

impl AccountPoolTiersController {
    pub fn new(db: Option<Db>) -> Self {
        Self::new_at(db, logging::now_ms())
    }

    pub fn new_at(db: Option<Db>, now_ms: i64) -> Self {
        let mut inner = PoolTiersState::default();
        if let Some(ref handle) = db {
            let raw: Option<String> = handle
                .with_read(|conn| {
                    conn.query_row(
                        "SELECT value FROM kv WHERE key = ?1",
                        rusqlite::params![KEY_ACCOUNT_POOL_TIERS_STATE],
                        |row| row.get::<_, String>(0),
                    )
                    .ok()
                })
                .flatten();
            if let Some(text) = raw.as_deref() {
                if let Ok(parsed) = serde_json::from_str::<PersistedPoolTiersState>(text) {
                    for (id, st) in parsed.accounts.into_iter().take(MAX_PERSISTED_ACCOUNTS) {
                        if !id.is_empty() && st != AccountTierState::Standard {
                            inner.accounts.insert(id, st);
                        }
                    }
                }
            }
        }
        Self {
            db: db.clone(),
            kv: KvHotConfig::new(
                db,
                KEY_ACCOUNT_POOL_TIERS,
                LEGACY_KEYS_POOL_TIERS,
                PoolTiersConfig::parse_from_kv,
            ),
            state: Mutex::new(inner),
            config_gen: std::sync::atomic::AtomicU64::new(1),
            dirty: AtomicBool::new(false),
            last_flush_ms: AtomicI64::new(now_ms),
        }
    }

    pub fn current_config(&self, now_ms: i64) -> PoolTiersConfig {
        self.kv.get(now_ms)
    }

    pub fn is_active(&self, now_ms: i64) -> bool {
        self.kv.get(now_ms).is_active()
    }

    pub fn invalidate(&self) {
        self.kv.invalidate();
        self.config_gen.fetch_add(1, Ordering::AcqRel);
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.cached = None;
    }

    #[cfg(test)]
    pub fn set_test_override(&self, cfg: Option<PoolTiersConfig>) {
        self.kv.set_override(cfg);
        self.config_gen.fetch_add(1, Ordering::AcqRel);
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.cached = None;
    }

    /// Reconciles (with 5s cache) and returns the per-provider partition map for all configured providers.
    fn reconciled_partitions(
        &self,
        snapshot: &RoutingSnapshot,
        cfg: &PoolTiersConfig,
        now_ms: i64,
    ) -> HashMap<String, Arc<ProviderPoolPartition>> {
        if !cfg.is_active() {
            return HashMap::new();
        }
        let sources_gen = limiter::sources::generation();
        let usage_gen = usage_records::cache_generation();
        let config_gen = self.config_gen.load(Ordering::Acquire);
        let time_bucket = now_ms.div_euclid(RECONCILE_BUCKET_MS);
        {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(cached) = guard.cached.as_ref() {
                if cached.snapshot_id == snapshot.snapshot_id
                    && cached.sources_gen == sources_gen
                    && cached.usage_gen == usage_gen
                    && cached.config_gen == config_gen
                    && cached.time_bucket == time_bucket
                {
                    return cached.by_provider.clone();
                }
            }
        }

        let balance_facts = limiter::sources::snapshot_arcs();
        let usage_records_map = usage_records::cached_snapshot();
        let empty_counts = limiter::counter::Facts::new();
        let mut lazy_counts: Option<limiter::counter::Facts> = None;

        let mut state_changed = false;
        let mut by_provider: HashMap<String, Arc<ProviderPoolPartition>> = HashMap::new();
        let mut transition_logs: Vec<String> = Vec::new();

        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());

            for (provider_key, rule) in &cfg.providers {
                if !rule.is_effective() {
                    continue;
                }
                let mut partition = ProviderPoolPartition {
                    pool_id: rule.pool_id.clone(),
                    ..ProviderPoolPartition::default()
                };
                let Some(list) = snapshot.by_provider.get(provider_key.as_str()) else {
                    by_provider.insert(provider_key.clone(), Arc::new(partition));
                    continue;
                };

                struct CandidateInfo {
                    id: String,
                    remaining: Option<f64>,
                    unlimited: bool,
                    priority: i64,
                    eligible: bool,
                    limiter_blocked: bool,
                    proxy_excluded: bool,
                }

                let mut infos: Vec<CandidateInfo> = Vec::with_capacity(list.len());
                for acc in list {
                    let Some(id) = routing::account_id(acc) else {
                        continue;
                    };
                    let id_str = id.to_string();
                    partition.all_provider_ids.insert(id_str.clone());

                    let usage_dead = usage_records_map
                        .get(id)
                        .is_some_and(|rec| usage_records::record_is_dead(rec));
                    let eligible = !matches!(acc.get("enabled"), Some(Value::Bool(false)))
                        && !matches!(acc.get("hasCredentials"), Some(Value::Bool(false)))
                        && !matches!(acc.get("needsRelogin"), Some(Value::Bool(true)))
                        && !matches!(acc.get("banned"), Some(Value::Bool(true)))
                        && !usage_dead;
                    let limiter_blocked = eligible
                        && limiter::evaluate::blocked_with_lazy_counts(
                            acc,
                            "",
                            &balance_facts,
                            &empty_counts,
                            &mut lazy_counts,
                            now_ms,
                        );
                    let proxy_acc = snapshot
                        .public_by_id
                        .get(id)
                        .map(Arc::as_ref)
                        .unwrap_or(acc);
                    let proxy_group = extract_proxy_group(proxy_acc);
                    let proxy_excluded = rule.is_proxy_excluded(&proxy_group);
                    if eligible && proxy_excluded {
                        partition.excluded_proxy_count += 1;
                    }

                    let (remaining, unlimited) = balance_facts
                        .get(id)
                        .map(Arc::as_ref)
                        .filter(|f| limiter::sources::current_for(acc, f))
                        .map(|f| (f.remaining.filter(|v| v.is_finite()), f.unlimited))
                        .unwrap_or((None, false));
                    let priority = acc.get("priority").and_then(Value::as_i64).unwrap_or(i64::MAX);

                    infos.push(CandidateInfo {
                        id: id_str,
                        remaining,
                        unlimited,
                        priority,
                        eligible,
                        limiter_blocked,
                        proxy_excluded,
                    });
                }

                let grace_ms = rule.drain_grace_ms();
                let mut promoted_count = 0usize;
                let mut draining_entered = 0usize;
                let mut released_count = 0usize;

                // Pass 1: Evaluate existing PremiumActive & PremiumDraining transitions.
                let mut kept_active: Vec<(String, f64, i64)> = Vec::new();
                let mut promotion_pool: Vec<(String, f64, i64)> = Vec::new();

                for info in &infos {
                    let prev = guard
                        .accounts
                        .get(&info.id)
                        .copied()
                        .unwrap_or(AccountTierState::Standard);
                    let effective_rem = if info.unlimited {
                        Some(f64::INFINITY)
                    } else if info.limiter_blocked {
                        Some(0.0)
                    } else {
                        info.remaining
                    };
                    let meets_reentry = info.eligible
                        && !info.limiter_blocked
                        && !info.proxy_excluded
                        && effective_rem.is_some_and(|r| r >= rule.reentry_credits);
                    let below_exit = info.limiter_blocked
                        || effective_rem.is_some_and(|r| r < rule.exit_credits);
                    let depleted_or_dead = !info.eligible
                        || info.limiter_blocked
                        || effective_rem.is_some_and(|r| r <= 0.0);

                    match prev {
                        AccountTierState::PremiumActive => {
                            if depleted_or_dead {
                                guard.accounts.remove(&info.id);
                                state_changed = true;
                                released_count += 1;
                            } else if below_exit || info.proxy_excluded {
                                if grace_ms == 0 {
                                    guard.accounts.remove(&info.id);
                                    released_count += 1;
                                } else {
                                    guard.accounts.insert(
                                        info.id.clone(),
                                        AccountTierState::PremiumDraining {
                                            started_at_ms: now_ms,
                                        },
                                    );
                                    draining_entered += 1;
                                }
                                state_changed = true;
                            } else {
                                // Still healthy (or balance temporarily unknown after restart): keep sticky in PremiumActive.
                                let sort_rem = effective_rem.unwrap_or(rule.reentry_credits);
                                kept_active.push((info.id.clone(), sort_rem, info.priority));
                            }
                        }
                        AccountTierState::PremiumDraining { started_at_ms } => {
                            if depleted_or_dead {
                                guard.accounts.remove(&info.id);
                                state_changed = true;
                                released_count += 1;
                            } else if meets_reentry {
                                // Topped up / moved off excluded proxy: candidate for re-promotion (respects cap below).
                                let sort_rem = effective_rem.unwrap_or(rule.reentry_credits);
                                promotion_pool.push((info.id.clone(), sort_rem, info.priority));
                            } else if grace_ms == 0 || now_ms.saturating_sub(started_at_ms) >= grace_ms {
                                guard.accounts.remove(&info.id);
                                state_changed = true;
                                released_count += 1;
                            }
                            // Else remain in PremiumDraining until grace elapses.
                        }
                        AccountTierState::Standard => {
                            if meets_reentry {
                                let sort_rem = effective_rem.unwrap_or(rule.reentry_credits);
                                promotion_pool.push((info.id.clone(), sort_rem, info.priority));
                            }
                        }
                    }
                }

                // Pass 2: Enforce `max_premium_accounts` cap (trim excess active via soft-drain, or promote top candidates).
                if rule.max_premium_accounts > 0 && kept_active.len() > rule.max_premium_accounts {
                    // Keep highest remaining credits (tie-break by lower priority, then id).
                    kept_active.sort_by(|a, b| {
                        b.1.total_cmp(&a.1)
                            .then_with(|| a.2.cmp(&b.2))
                            .then_with(|| a.0.cmp(&b.0))
                    });
                    for (excess_id, _, _) in kept_active.drain(rule.max_premium_accounts..) {
                        if grace_ms == 0 {
                            guard.accounts.remove(&excess_id);
                            released_count += 1;
                        } else {
                            guard.accounts.insert(
                                excess_id,
                                AccountTierState::PremiumDraining {
                                    started_at_ms: now_ms,
                                },
                            );
                            draining_entered += 1;
                        }
                        state_changed = true;
                    }
                }

                let slots_available = if rule.max_premium_accounts == 0 {
                    usize::MAX
                } else {
                    rule.max_premium_accounts.saturating_sub(kept_active.len())
                };
                if slots_available > 0 && !promotion_pool.is_empty() {
                    promotion_pool.sort_by(|a, b| {
                        b.1.total_cmp(&a.1)
                            .then_with(|| a.2.cmp(&b.2))
                            .then_with(|| a.0.cmp(&b.0))
                    });
                    for (cand_id, _, _) in promotion_pool.into_iter().take(slots_available) {
                        let prev = guard.accounts.insert(cand_id, AccountTierState::PremiumActive);
                        if prev != Some(AccountTierState::PremiumActive) {
                            state_changed = true;
                            promoted_count += 1;
                        }
                    }
                }

                // Pass 3: Build final partition sets from converged state.
                for info in &infos {
                    let st = guard
                        .accounts
                        .get(&info.id)
                        .copied()
                        .unwrap_or(AccountTierState::Standard);
                    match st {
                        AccountTierState::PremiumActive => {
                            partition.premium_active.insert(info.id.clone());
                        }
                        AccountTierState::PremiumDraining { .. } => {
                            partition.premium_draining.insert(info.id.clone());
                        }
                        AccountTierState::Standard => {
                            if info.eligible && !info.limiter_blocked {
                                partition.standard_eligible.insert(info.id.clone());
                                let rem_ok = rule.overflow_min_credits <= 0.0
                                    || info.unlimited
                                    || info
                                        .remaining
                                        .is_some_and(|r| r >= rule.overflow_min_credits);
                                if rem_ok {
                                    partition.standard_overflow_preferred.insert(info.id.clone());
                                }
                            }
                        }
                    }
                }

                if promoted_count > 0 || draining_entered > 0 || released_count > 0 {
                    let allow_log = guard
                        .last_transition_log_ms
                        .get(provider_key)
                        .copied()
                        .is_none_or(|last| now_ms.abs_diff(last) >= LOG_THROTTLE_MS as u64);
                    if allow_log {
                        guard
                            .last_transition_log_ms
                            .insert(provider_key.clone(), now_ms);
                        transition_logs.push(format!(
                            "provider={provider_key} pool={} 分池更新：新晋={}, 软退池={}, 释放回标准池={}（当前 active={}, draining={}, standard={}, 代理排除={}）",
                            rule.pool_id,
                            promoted_count,
                            draining_entered,
                            released_count,
                            partition.premium_active.len(),
                            partition.premium_draining.len(),
                            partition.standard_eligible.len(),
                            partition.excluded_proxy_count,
                        ));
                    }
                }

                by_provider.insert(provider_key.clone(), Arc::new(partition));
            }

            // Prune persisted entries for deleted accounts no longer in the live snapshot.
            let before_len = guard.accounts.len();
            guard.accounts.retain(|id, _| snapshot.by_id.contains_key(id));
            if guard.accounts.len() != before_len {
                state_changed = true;
            }

            guard.cached = Some(CachedPartitions {
                snapshot_id: snapshot.snapshot_id,
                sources_gen,
                usage_gen,
                config_gen,
                time_bucket,
                by_provider: by_provider.clone(),
            });
        }

        for msg in transition_logs {
            logging::log_with_level("[PoolTiers]", &msg, "info");
        }

        if state_changed {
            self.dirty.store(true, Ordering::Release);
            self.maybe_flush_state(now_ms, false);
        } else if self.dirty.load(Ordering::Acquire) {
            self.maybe_flush_state(now_ms, false);
        }

        by_provider
    }

    /// Resolves the per-request primary & overflow pool filtering plan across `providers`.
    pub(crate) fn resolve_plan(
        &self,
        snapshot: &RoutingSnapshot,
        providers: &[&str],
        requested_pool: Option<&str>,
        now_ms: i64,
    ) -> PoolFilterPlan {
        let req_pool = requested_pool
            .map(normalize_pool_id)
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| POOL_STANDARD.to_string());

        let cfg = self.kv.get(now_ms);
        if !cfg.is_active() || req_pool == POOL_ALL {
            return PoolFilterPlan {
                active: false,
                requested_pool: req_pool,
                ..PoolFilterPlan::default()
            };
        }

        let partitions = self.reconciled_partitions(snapshot, &cfg, now_ms);
        let mut plan = PoolFilterPlan {
            active: false,
            requested_pool: req_pool.clone(),
            ..PoolFilterPlan::default()
        };

        let mut overflow_pref_excl = HashSet::new();
        let mut overflow_fb_excl = HashSet::new();
        let mut has_preferred_distinction = false;

        for &provider in providers {
            let key = provider.trim().to_ascii_lowercase();
            let Some(rule) = cfg.providers.get(&key).filter(|r| r.is_effective()) else {
                continue;
            };
            let Some(part) = partitions.get(&key) else {
                continue;
            };
            plan.active = true;

            if req_pool == rule.pool_id {
                // Premium pool consumer: primary sees only `premium_active ∪ premium_draining`.
                for id in &part.all_provider_ids {
                    if !part.premium_active.contains(id) && !part.premium_draining.contains(id) {
                        plan.primary_excluded.insert(id.clone());
                    }
                }
                plan.primary_soft_drain
                    .extend(part.premium_draining.iter().cloned());

                if rule.allow_overflow {
                    plan.overflow_enabled = true;
                    // Fallback overflow allows all standard accounts (excludes premium + draining).
                    for id in part
                        .premium_active
                        .iter()
                        .chain(part.premium_draining.iter())
                    {
                        overflow_fb_excl.insert(id.clone());
                        overflow_pref_excl.insert(id.clone());
                    }
                    // Preferred overflow additionally excludes low-credit standard accounts when any high-credit standard exists.
                    if rule.overflow_min_credits > 0.0
                        && !part.standard_overflow_preferred.is_empty()
                        && part.standard_overflow_preferred.len() < part.standard_eligible.len()
                    {
                        has_preferred_distinction = true;
                        for id in &part.all_provider_ids {
                            if !part.standard_overflow_preferred.contains(id) {
                                overflow_pref_excl.insert(id.clone());
                            }
                        }
                    }
                }
            } else {
                // Standard (or unrecognized non-matching) consumer: hard-exclude `premium_active ∪ premium_draining`.
                plan.primary_excluded
                    .extend(part.premium_active.iter().cloned());
                plan.primary_excluded
                    .extend(part.premium_draining.iter().cloned());

                if req_pool == POOL_STANDARD && rule.standard_starvation_fallback {
                    plan.overflow_enabled = true;
                    // Starvation fallback permits spilling into `premium_active` (still avoids draining).
                    for id in &part.premium_draining {
                        overflow_fb_excl.insert(id.clone());
                        overflow_pref_excl.insert(id.clone());
                    }
                } else {
                    // Keep strict isolation even if another provider in the same request enabled overflow.
                    for id in part
                        .premium_active
                        .iter()
                        .chain(part.premium_draining.iter())
                    {
                        overflow_fb_excl.insert(id.clone());
                        overflow_pref_excl.insert(id.clone());
                    }
                }
            }
        }

        if plan.overflow_enabled {
            if has_preferred_distinction {
                plan.overflow_preferred_excluded = Some(overflow_pref_excl);
                plan.overflow_fallback_excluded = Some(overflow_fb_excl);
            } else {
                plan.overflow_preferred_excluded = Some(overflow_fb_excl);
                plan.overflow_fallback_excluded = None;
            }
        }

        plan
    }

    /// Records a pool overflow event for metrics & throttled operator visibility.
    pub fn note_overflow(&self, provider: &str, requested_pool: &str, reason: &str, now_ms: i64) {
        let key = provider.trim().to_ascii_lowercase();
        let log_msg = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let total = guard.overflow_counts.entry(key.clone()).or_insert(0);
            *total = total.saturating_add(1);
            let total_now = *total;
            let allow = guard
                .last_overflow_log_ms
                .get(&key)
                .copied()
                .is_none_or(|last| now_ms.abs_diff(last) >= LOG_THROTTLE_MS as u64);
            if allow {
                guard.last_overflow_log_ms.insert(key.clone(), now_ms);
                Some(format!(
                    "provider={key} pool={requested_pool} 触发同渠道标准池溢出（原因={reason}，累计溢出 {total_now} 次；本次不写粘性绑定，下轮自动回归主池）"
                ))
            } else {
                None
            }
        };
        if let Some(msg) = log_msg {
            logging::log_with_level("[PoolTiers]", &msg, "info");
        }
    }

    /// Per-provider live probe summary for `/api/routing/scheduler` and `/api/governance`.
    pub(crate) fn probe_provider(
        &self,
        snapshot: &RoutingSnapshot,
        provider: &str,
        now_ms: i64,
    ) -> Option<ProviderPoolTierSummary> {
        let cfg = self.kv.get(now_ms);
        let key = provider.trim().to_ascii_lowercase();
        cfg.rule_for(&key)?;
        let partitions = self.reconciled_partitions(snapshot, &cfg, now_ms);
        let part = partitions.get(&key)?;
        let overflow_count = self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .overflow_counts
            .get(&key)
            .copied()
            .unwrap_or(0);
        Some(ProviderPoolTierSummary {
            pool_id: part.pool_id.clone(),
            premium_active: part.premium_active.len(),
            premium_draining: part.premium_draining.len(),
            standard_eligible: part.standard_eligible.len(),
            standard_overflow_preferred: part.standard_overflow_preferred.len(),
            excluded_proxy: part.excluded_proxy_count,
            overflow_count,
        })
    }

    /// Effective configuration probe JSON for `/api/governance` and `/api/routing/scheduler`.
    pub fn config_probe_json(&self, now_ms: i64) -> Value {
        let cfg = self.kv.get(now_ms);
        let mut providers = serde_json::Map::new();
        for (prov, rule) in &cfg.providers {
            providers.insert(
                prov.clone(),
                json!({
                    "enabled": rule.enabled,
                    "poolId": rule.pool_id,
                    "exitCredits": rule.exit_credits,
                    "reentryCredits": rule.reentry_credits,
                    "drainGraceMinutes": rule.drain_grace_minutes,
                    "maxPremiumAccounts": rule.max_premium_accounts,
                    "allowOverflow": rule.allow_overflow,
                    "overflowMinCredits": rule.overflow_min_credits,
                    "standardStarvationFallback": rule.standard_starvation_fallback,
                    "excludeProxyGroups": rule.exclude_proxy_groups,
                }),
            );
        }
        json!({
            "enabled": cfg.is_active(),
            "providers": providers,
        })
    }

    /// Force or throttled persistence of active/draining membership to `kv.accountPoolTiersState`.
    pub fn flush_state_now(&self, now_ms: i64) {
        self.maybe_flush_state(now_ms, true);
    }

    fn maybe_flush_state(&self, now_ms: i64, force: bool) {
        let Some(ref db) = self.db else {
            return;
        };
        if !force {
            let last = self.last_flush_ms.load(Ordering::Acquire);
            if now_ms.saturating_sub(last) < PERSIST_FLUSH_INTERVAL_MS {
                return;
            }
            if self
                .last_flush_ms
                .compare_exchange(last, now_ms, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return;
            }
        } else {
            self.last_flush_ms.store(now_ms, Ordering::Release);
        }
        let snapshot_accounts: HashMap<String, AccountTierState> = {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard
                .accounts
                .iter()
                .filter(|(_, st)| **st != AccountTierState::Standard)
                .take(MAX_PERSISTED_ACCOUNTS)
                .map(|(k, v)| (k.clone(), *v))
                .collect()
        };
        let payload = PersistedPoolTiersState {
            version: 1,
            saved_at_ms: now_ms,
            accounts: snapshot_accounts,
        };
        let Ok(encoded) = serde_json::to_string(&payload) else {
            return;
        };
        let wrote = db
            .with(|conn| {
                conn.execute(
                    "INSERT INTO kv (key, value) VALUES (?1, ?2)
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    rusqlite::params![KEY_ACCOUNT_POOL_TIERS_STATE, encoded],
                )
                .is_ok()
            })
            .unwrap_or(false);
        if wrote {
            self.dirty.store(false, Ordering::Release);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::core::account_store::AccountStore;

    fn make_store_with_accounts(
        specs: &[(&str, i64, Option<&str>, Option<f64>)],
    ) -> (tempfile::TempDir, Db, AccountStore, Vec<String>) {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("pool-tiers-unit.db")).unwrap();
        let store = AccountStore::with_db(Some(db.clone()));
        let mut ids = Vec::with_capacity(specs.len());
        for &(id, prio, proxy_label, rem) in specs {
            let added = store
                .plugin_upsert_account(
                    id,
                    "raccoon",
                    id,
                    &json!({ "uid": id, "accessToken": format!("tok-{id}") }),
                    &json!({ "nickname": id }),
                    false,
                )
                .unwrap();
            let real_id = added["id"].as_str().unwrap().to_string();
            let mut patch = json!({ "priority": prio, "enabled": true });
            if let Some(label) = proxy_label {
                patch["proxy"] = json!({
                    "source": "custom",
                    "protocol": "http",
                    "host": "127.0.0.1",
                    "port": 18080,
                    "label": label
                });
            }
            store.update_account(&real_id, &patch).unwrap();
            if let Some(r) = rem {
                limiter::sources::note(&real_id, &json!({ "totalLeft": r, "unit": "积分" }), "");
            }
            ids.push(real_id);
        }
        (dir, db, store, ids)
    }

    fn raccoon_rule_json() -> Value {
        json!({
            "enabled": true,
            "providers": {
                "raccoon": {
                    "enabled": true,
                    "poolId": "premium",
                    "exitCredits": 2000,
                    "reentryCredits": 7500,
                    "drainGraceMinutes": 20,
                    "maxPremiumAccounts": 2,
                    "allowOverflow": true,
                    "overflowMinCredits": 500,
                    "standardStarvationFallback": false,
                    "excludeProxyGroups": ["linode-singapore", "linode-tokyo"]
                }
            }
        })
    }

    #[test]
    fn config_parsing_enforces_hysteresis_and_normalization() {
        let cfg = PoolTiersConfig::from_json(&json!({
            "enabled": true,
            "providers": {
                "Raccoon": {
                    "enabled": true,
                    "poolId": "PREMIUM",
                    "exitCredits": 3000,
                    "reentryCredits": 1000,
                    "drainGraceMinutes": 999,
                    "excludeProxyGroups": ["Linode-Singapore", "linode-singapore", ""]
                }
            }
        }));
        assert!(cfg.is_active());
        let rule = cfg.rule_for("raccoon").unwrap();
        assert_eq!(rule.pool_id, "premium");
        assert_eq!(rule.exit_credits, 3000.0);
        assert_eq!(rule.reentry_credits, 3000.0, "reentry must clamp >= exit");
        assert_eq!(rule.drain_grace_minutes, MAX_DRAIN_GRACE_MINUTES);
        assert_eq!(rule.exclude_proxy_groups, vec!["linode-singapore"]);
    }

    #[test]
    fn three_state_lifecycle_promotion_cap_soft_drain_hysteresis_and_persistence() {
        crate::test_support::isolated(
            concat!(module_path!(), "::three_state_lifecycle_promotion_cap_soft_drain_hysteresis_and_persistence"),
            || {
                let (_dir, db, store, ids) = make_store_with_accounts(&[
                    ("acc-high-1", 1, Some("codearts-us04"), Some(8800.0)),
                    ("acc-high-2", 2, Some("hknew-direct-94"), Some(8400.0)),
                    ("acc-high-3", 3, Some("hknew-direct-97"), Some(8000.0)),
                    ("acc-bad-proxy", 4, Some("linode-singapore"), Some(8900.0)),
                    ("acc-mid-std", 5, Some("codearts-us04"), Some(1500.0)),
                    ("acc-low-std", 6, Some("codearts-us04"), Some(200.0)),
                ]);
                let high_1 = &ids[0];
                let high_2 = &ids[1];
                let high_3 = &ids[2];
                let bad_proxy = &ids[3];
                let mid_std = &ids[4];
                let low_std = &ids[5];

                let raw_cfg = serde_json::to_string(&raccoon_rule_json()).unwrap();
                db.with(|conn| {
                    conn.execute(
                        "INSERT INTO kv(key, value) VALUES (?1, ?2)",
                        rusqlite::params![KEY_ACCOUNT_POOL_TIERS, raw_cfg],
                    )
                    .unwrap();
                });

                let t0 = 1_700_000_000_000i64;
                let ctrl = AccountPoolTiersController::new_at(Some(db.clone()), t0);
                let snap = store.routing_snapshot();

                // 1. Initial promotion: cap=2 picks high_1 (8800) & high_2 (8400); bad_proxy excluded despite 8900!
                let prem_plan = ctrl.resolve_plan(&snap, &["raccoon"], Some("premium"), t0);
                assert!(prem_plan.active);
                assert!(!prem_plan.primary_excluded.contains(high_1));
                assert!(!prem_plan.primary_excluded.contains(high_2));
                assert!(prem_plan.primary_excluded.contains(high_3), "capped at 2");
                assert!(prem_plan.primary_excluded.contains(bad_proxy), "excluded proxy blocked from premium");
                assert!(prem_plan.primary_excluded.contains(mid_std));
                assert!(prem_plan.primary_excluded.contains(low_std));
                assert!(prem_plan.primary_soft_drain.is_empty());
                assert!(prem_plan.overflow_enabled);

                // Preferred overflow keeps high-credit standard (>=500), excludes premium & low_std (200)
                let pref = prem_plan.overflow_preferred_excluded.as_ref().unwrap();
                assert!(pref.contains(high_1));
                assert!(pref.contains(high_2));
                assert!(!pref.contains(high_3));
                assert!(!pref.contains(mid_std));
                assert!(pref.contains(low_std));
                // Fallback overflow allows low_std too
                let fb = prem_plan.overflow_fallback_excluded.as_ref().unwrap();
                assert!(!fb.contains(low_std));

                // Standard key hard-excludes premium accounts and has no overflow
                let std_plan = ctrl.resolve_plan(&snap, &["raccoon"], None, t0);
                assert!(std_plan.active);
                assert!(std_plan.primary_excluded.contains(high_1));
                assert!(std_plan.primary_excluded.contains(high_2));
                assert!(!std_plan.primary_excluded.contains(high_3));
                assert!(!std_plan.primary_excluded.contains(mid_std));
                assert!(!std_plan.overflow_enabled);

                // Admin "all" bypasses partitioning
                let all_plan = ctrl.resolve_plan(&snap, &["raccoon"], Some("all"), t0);
                assert!(!all_plan.active);
                assert!(all_plan.primary_excluded.is_empty());

                // 2. high_1 drops to 1800 (< exitCredits 2000) -> enters PremiumDraining; high_3 auto-refills!
                limiter::sources::note(high_1, &json!({ "totalLeft": 1800.0, "unit": "积分" }), "");
                let t1 = t0 + 10_000;
                let prem_plan_t1 = ctrl.resolve_plan(&snap, &["raccoon"], Some("premium"), t1);
                assert!(!prem_plan_t1.primary_excluded.contains(high_1), "draining still reachable for sticky");
                assert!(prem_plan_t1.primary_soft_drain.contains(high_1), "draining must be in soft_drain_ids");
                assert!(!prem_plan_t1.primary_excluded.contains(high_2));
                assert!(!prem_plan_t1.primary_excluded.contains(high_3), "high_3 must auto-promote to refill cap=2");

                // Standard pool STILL hard-excludes high_1 during drain grace!
                let std_plan_t1 = ctrl.resolve_plan(&snap, &["raccoon"], Some("standard"), t1);
                assert!(std_plan_t1.primary_excluded.contains(high_1));
                assert!(std_plan_t1.primary_excluded.contains(high_3));

                // 3. Hysteresis: high_1 bounces to 2500 (>= exit 2000, < reentry 7500) -> stays draining, does NOT flap back!
                limiter::sources::note(high_1, &json!({ "totalLeft": 2500.0, "unit": "积分" }), "");
                let t2 = t1 + 5 * 60_000;
                let prem_plan_t2 = ctrl.resolve_plan(&snap, &["raccoon"], Some("premium"), t2);
                assert!(prem_plan_t2.primary_soft_drain.contains(high_1));

                // 4. Persist state & reload into a fresh controller -> draining state survives restart!
                ctrl.flush_state_now(t2);
                let ctrl_reloaded = AccountPoolTiersController::new_at(Some(db.clone()), t2 + 10_000);
                let prem_reloaded = ctrl_reloaded.resolve_plan(&snap, &["raccoon"], Some("premium"), t2 + 10_000);
                assert!(prem_reloaded.primary_soft_drain.contains(high_1));

                // 5. After 20m grace elapses -> high_1 releases to Standard!
                let t3 = t1 + 21 * 60_000;
                let prem_plan_t3 = ctrl_reloaded.resolve_plan(&snap, &["raccoon"], Some("premium"), t3);
                assert!(prem_plan_t3.primary_excluded.contains(high_1));
                assert!(!prem_plan_t3.primary_soft_drain.contains(high_1));
                let std_plan_t3 = ctrl_reloaded.resolve_plan(&snap, &["raccoon"], Some("standard"), t3);
                assert!(!std_plan_t3.primary_excluded.contains(high_1), "released to standard after grace");
            },
        );
    }
}
