//! Account health pacing (module 3): rolling FRT / no-response cooldown,
//! per-account rate ceiling, and expiry-urgency ranking.
//!
//! - Decouples detection (`record_attempt`) from persistence (`drain_ready_cooldowns`),
//!   allowing in-flight requests to drain before transitioning lifecycle state.
//! - Rate ceilings temporarily skip hot accounts during selection without polluting
//!   scheduler feedback loops.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use serde_json::Value;

use crate::server::core::account_lifecycle::{self, LifecycleState, REASON_SLOW_RESPONSE};
use crate::server::core::account_store::RoutingSnapshot;
use crate::server::core::routing::{self, UrgencyRank};

/// Initial provider scope for FRT cooldown and per-minute rate ceiling enforcement.
pub const HEALTH_PROVIDERS: &[&str] = &["loomy"];

/// Rolling FRT window duration (10 minutes).
pub const FRT_WINDOW_MS: i64 = 10 * 60_000;
/// Maximum rolling samples retained per account.
pub const FRT_WINDOW_MAX_SAMPLES: usize = 50;
/// Minimum total samples required before evaluating p95 / no-response breaches.
pub const FRT_MIN_SAMPLES: usize = 20;
/// Minimum responded samples required before evaluating p95 latency.
pub const FRT_MIN_RESPONDED: usize = 20;
/// p95 first-response latency threshold (ms).
pub const FRT_P95_LIMIT_MS: i64 = 60_000;
/// Maximum tolerable ratio of no-response attempts in window.
pub const NO_RESPONSE_RATIO: f64 = 0.30;
/// Minimum ratio (%) of eligible model-cohort accounts kept online by slow-response cooldowns.
pub const POOL_SURVIVAL_FLOOR_PCT: usize = 60;

/// Base cooldown duration on first offense (30 minutes).
pub const COOLDOWN_BASE_MS: i64 = 30 * 60_000;
/// Maximum escalated cooldown duration (120 minutes).
pub const COOLDOWN_MAX_MS: i64 = 120 * 60_000;
/// Window within which repeated offenses escalate cooldown duration (24 hours).
pub const OFFENSE_WINDOW_MS: i64 = 24 * 60 * 60_000;

/// Rolling rate-ceiling window duration (60 seconds).
pub const RATE_WINDOW_MS: i64 = 60_000;
/// Maximum attempts per account allowed inside `RATE_WINDOW_MS`.
pub const RATE_MAX_ATTEMPTS: usize = 30;

const DAY_MS: f64 = 86_400_000.0;

/// Nearest-rank p95 over slice; returns 0 when empty.
pub fn percentile95(values: &[i64]) -> i64 {
    if values.is_empty() {
        return 0;
    }
    let mut sorted: Vec<i64> = values.to_vec();
    sorted.sort_unstable();
    let rank = (0.95 * sorted.len() as f64).ceil() as usize;
    sorted[rank.saturating_sub(1).min(sorted.len() - 1)]
}

/// Default provider scope check against `HEALTH_PROVIDERS`.
pub fn provider_in_scope(provider: &str) -> bool {
    HEALTH_PROVIDERS
        .iter()
        .any(|p| p.eq_ignore_ascii_case(provider))
}

/// Window evidence recorded when a health cooldown is triggered.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CooldownDecision {
    pub samples: usize,
    pub responded: usize,
    pub p95_ms: i64,
    pub no_response: usize,
    pub duration_ms: i64,
    pub offense: usize,
}

impl CooldownDecision {
    /// Human-readable reason written into account lifecycle metadata.
    pub fn reason_text(&self) -> String {
        format!(
            "滚动窗 {} 次尝试：首字 p95 {}ms（上限 {}ms）、无首响 {} 次（占比 {:.0}%），判定长尾/慢首字超标，自动冷却 {} 分钟（24 小时内第 {} 次触发）",
            self.samples,
            self.p95_ms,
            FRT_P95_LIMIT_MS,
            self.no_response,
            if self.samples == 0 {
                0.0
            } else {
                self.no_response as f64 / self.samples as f64 * 100.0
            },
            self.duration_ms / 60_000,
            self.offense,
        )
    }
}

#[derive(Debug, Default)]
struct AccountWindow {
    samples: VecDeque<(i64, Option<i64>, bool)>,
    rate_stamps: VecDeque<i64>,
    offenses: Vec<i64>,
}

/// Pure in-memory per-account FRT + rate-ceiling tracker.
#[derive(Debug, Default)]
pub struct HealthTracker {
    windows: Mutex<HashMap<String, AccountWindow>>,
}

impl HealthTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_attempt(
        &self,
        account_id: &str,
        now_ms: i64,
        frt_ms: Option<i64>,
        no_response: bool,
    ) -> Option<CooldownDecision> {
        let mut guard = self
            .windows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let window = guard.entry(account_id.to_string()).or_default();

        window.rate_stamps.push_back(now_ms);
        while let Some(ts) = window.rate_stamps.front() {
            if now_ms.saturating_sub(*ts) > RATE_WINDOW_MS {
                window.rate_stamps.pop_front();
            } else {
                break;
            }
        }

        // Fast non-5xx rejections (e.g. HTTP 429/403) have neither FRT nor no-response;
        // keep them in rate_stamps only so they do not shrink responded_frts into
        // single-outlier p95 territory or evict genuine response samples.
        if frt_ms.is_none() && !no_response {
            return None;
        }

        window.samples.push_back((now_ms, frt_ms, no_response));
        while let Some((ts, _, _)) = window.samples.front() {
            if now_ms.saturating_sub(*ts) > FRT_WINDOW_MS {
                window.samples.pop_front();
            } else {
                break;
            }
        }
        while window.samples.len() > FRT_WINDOW_MAX_SAMPLES {
            window.samples.pop_front();
        }

        let total = window.samples.len();
        if total < FRT_MIN_SAMPLES {
            return None;
        }
        let responded_frts: Vec<i64> = window
            .samples
            .iter()
            .filter_map(|(_, frt, _)| *frt)
            .collect();
        let no_response_count = window.samples.iter().filter(|(_, _, flag)| *flag).count();
        let p95 = percentile95(&responded_frts);
        let p95_breach = responded_frts.len() >= FRT_MIN_RESPONDED && p95 > FRT_P95_LIMIT_MS;
        let ratio_breach =
            total > 0 && (no_response_count as f64 / total as f64) >= NO_RESPONSE_RATIO;
        if !p95_breach && !ratio_breach {
            return None;
        }

        window
            .offenses
            .retain(|ts| now_ms.saturating_sub(*ts) <= OFFENSE_WINDOW_MS);
        let offense = window.offenses.len() + 1;
        let duration_ms = COOLDOWN_BASE_MS
            .saturating_mul(1i64 << (offense - 1).min(10))
            .min(COOLDOWN_MAX_MS);
        window.offenses.push(now_ms);
        let decision = CooldownDecision {
            samples: total,
            responded: responded_frts.len(),
            p95_ms: p95,
            no_response: no_response_count,
            duration_ms,
            offense,
        };
        window.samples.clear();
        Some(decision)
    }

    pub fn attempts_in_rate_window(&self, account_id: &str, now_ms: i64) -> usize {
        let mut guard = self
            .windows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(window) = guard.get_mut(account_id) else {
            return 0;
        };
        while let Some(ts) = window.rate_stamps.front() {
            if now_ms.saturating_sub(*ts) > RATE_WINDOW_MS {
                window.rate_stamps.pop_front();
            } else {
                break;
            }
        }
        window.rate_stamps.len()
    }

    /// Clear samples and rate stamps after cooldown persistence while retaining offense escalation history.
    pub fn forget(&self, account_id: &str) {
        let mut guard = self
            .windows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(window) = guard.get_mut(account_id) {
            window.samples.clear();
            window.rate_stamps.clear();
        }
    }

    /// Clear samples/rate stamps and roll back the latest offense when a cooldown is vetoed.
    pub fn cancel_last_offense(&self, account_id: &str) {
        let mut guard = self
            .windows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(window) = guard.get_mut(account_id) {
            window.samples.clear();
            window.rate_stamps.clear();
            window.offenses.pop();
        }
    }
}

/// Owned per-server account health controller (zero process-global singletons).
#[derive(Debug)]
pub struct AccountHealthController {
    tracker: HealthTracker,
    pending: Mutex<HashMap<String, CooldownDecision>>,
    scoped_providers: Vec<String>,
}

impl Default for AccountHealthController {
    fn default() -> Self {
        Self::new()
    }
}

impl AccountHealthController {
    pub fn new() -> Self {
        Self::with_providers(
            HEALTH_PROVIDERS
                .iter()
                .map(|p| p.to_string())
                .collect(),
        )
    }

    pub fn with_providers(scoped_providers: Vec<String>) -> Self {
        Self {
            tracker: HealthTracker::new(),
            pending: Mutex::new(HashMap::new()),
            scoped_providers,
        }
    }

    pub fn provider_in_scope(&self, provider: &str) -> bool {
        self.scoped_providers
            .iter()
            .any(|p| p.eq_ignore_ascii_case(provider))
    }

    pub fn record_attempt(
        &self,
        account_id: &str,
        now_ms: i64,
        frt_ms: Option<i64>,
        no_response: bool,
    ) -> Option<CooldownDecision> {
        self.tracker
            .record_attempt(account_id, now_ms, frt_ms, no_response)
    }

    pub fn stash_cooldown(&self, account_id: &str, decision: CooldownDecision) {
        let mut guard = self
            .pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.insert(account_id.to_string(), decision);
    }

    pub fn observe_attempt_and_stash(
        &self,
        provider: &str,
        account_id: &str,
        now_ms: i64,
        frt_ms: Option<i64>,
        no_response: bool,
    ) -> Option<CooldownDecision> {
        if account_id.is_empty() || !self.provider_in_scope(provider) {
            return None;
        }
        let decision = self.record_attempt(account_id, now_ms, frt_ms, no_response)?;
        self.stash_cooldown(account_id, decision);
        Some(decision)
    }

    pub fn is_pending_cooldown(&self, account_id: &str) -> bool {
        self.pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains_key(account_id)
    }

    pub fn drain_ready_cooldowns(
        &self,
        is_idle: impl Fn(&str) -> bool,
    ) -> Vec<(String, CooldownDecision)> {
        let candidate_ids: Vec<String> = {
            let guard = self
                .pending
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if guard.is_empty() {
                return Vec::new();
            }
            guard.keys().cloned().collect()
        };
        let ready_ids: Vec<String> = candidate_ids
            .into_iter()
            .filter(|id| is_idle(id))
            .collect();
        if ready_ids.is_empty() {
            return Vec::new();
        }
        let mut guard = self
            .pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut ready = Vec::with_capacity(ready_ids.len());
        for id in ready_ids {
            if let Some(decision) = guard.remove(&id) {
                ready.push((id, decision));
            }
        }
        ready
    }

    pub fn drain_cooldowns(&self) -> Vec<(String, CooldownDecision)> {
        self.drain_ready_cooldowns(|_| true)
    }

    pub fn forget(&self, account_id: &str) {
        self.tracker.forget(account_id);
    }

    pub fn cancel_cooldown(&self, account_id: &str) {
        self.tracker.cancel_last_offense(account_id);
    }

    pub fn is_rate_capped(&self, account: &Value, now_ms: i64) -> bool {
        self.is_rate_capped_with_override(account, false, now_ms)
    }

    /// Evaluates per-account health gate: always blocks pending FRT/no-response cooldowns,
    /// while skipping the legacy 60s `RATE_MAX_ATTEMPTS` ceiling when `skip_legacy_rate_ceiling`
    /// is true (single-authority delegation to `UsageRhythmController`).
    pub fn is_rate_capped_with_override(
        &self,
        account: &Value,
        skip_legacy_rate_ceiling: bool,
        now_ms: i64,
    ) -> bool {
        if !self.provider_in_scope(routing::provider_of(account)) {
            return false;
        }
        let Some(id) = routing::account_id(account) else {
            return false;
        };
        if self.is_pending_cooldown(id) {
            return true;
        }
        !skip_legacy_rate_ceiling
            && self.tracker.attempts_in_rate_window(id, now_ms) >= RATE_MAX_ATTEMPTS
    }

    pub fn rate_capped_ids(&self, accounts: &[Value], now_ms: i64) -> HashSet<String> {
        self.rate_capped_ids_with_override(accounts, |_| false, now_ms)
    }

    pub fn rate_capped_ids_with_override(
        &self,
        accounts: &[Value],
        skip_legacy_for_provider: impl Fn(&str) -> bool,
        now_ms: i64,
    ) -> HashSet<String> {
        accounts
            .iter()
            .filter(|account| {
                let prov = routing::provider_of(account);
                self.is_rate_capped_with_override(account, skip_legacy_for_provider(prov), now_ms)
            })
            .map(crate::server::core::routing_groups::attempt_key)
            .collect()
    }

    pub(crate) fn rate_capped_account_ids_for_providers(
        &self,
        snapshot: &RoutingSnapshot,
        providers: &[&str],
        now_ms: i64,
    ) -> HashSet<String> {
        self.rate_capped_account_ids_for_providers_with_override(
            snapshot,
            providers,
            |_| false,
            now_ms,
        )
    }

    pub(crate) fn rate_capped_account_ids_for_providers_with_override(
        &self,
        snapshot: &RoutingSnapshot,
        providers: &[&str],
        skip_legacy_for_provider: impl Fn(&str) -> bool,
        now_ms: i64,
    ) -> HashSet<String> {
        if !providers.iter().any(|p| self.provider_in_scope(p)) {
            return HashSet::new();
        }
        let mut blocked = HashSet::new();
        for &provider in providers {
            if !self.provider_in_scope(provider) {
                continue;
            }
            let Some(list) = snapshot.by_provider.get(provider) else {
                continue;
            };
            let skip_legacy = skip_legacy_for_provider(provider);
            for acc in list {
                if matches!(acc.get("enabled"), Some(Value::Bool(false))) {
                    continue;
                }
                if self.is_rate_capped_with_override(acc, skip_legacy, now_ms) {
                    if let Some(id) = routing::account_id(acc) {
                        blocked.insert(id.to_string());
                    }
                }
            }
        }
        blocked
    }
}

fn is_eligible_for_health_pool(acc: &Value) -> bool {
    if acc.get("hasCredentials").and_then(Value::as_bool) == Some(false)
        || acc.get("needsRelogin").and_then(Value::as_bool) == Some(true)
        || acc.get("banned").and_then(Value::as_bool) == Some(true)
    {
        return false;
    }
    let enabled = acc.get("enabled").and_then(Value::as_bool).unwrap_or(true);
    let (state, reason) = account_lifecycle::state_of(acc);
    (matches!(state, LifecycleState::Active | LifecycleState::Reverify) && enabled)
        || (state == LifecycleState::Cooled && reason.as_deref() == Some(REASON_SLOW_RESPONSE))
}

fn is_active_in_health_pool(acc: &Value) -> bool {
    is_eligible_for_health_pool(acc)
        && acc.get("enabled").and_then(Value::as_bool).unwrap_or(true)
}

fn model_permissions(acc: &Value) -> Vec<&str> {
    acc.pointer("/pluginModelPermissions/models")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .filter(|model| !model.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

fn cohort_allows(
    target_id: Option<&str>,
    target_active: bool,
    members: &[&Value],
    min_active_ratio_pct: usize,
) -> bool {
    let mut eligible = 0usize;
    let mut active_now = 0usize;
    let mut target_seen = false;
    for &acc in members {
        if target_id.is_some_and(|tid| routing::account_id(acc) == Some(tid)) {
            target_seen = true;
        }
        if is_eligible_for_health_pool(acc) {
            eligible += 1;
            if is_active_in_health_pool(acc) {
                active_now += 1;
            }
        }
    }
    if !target_seen {
        eligible += 1;
        if target_active {
            active_now += 1;
        }
    }
    if eligible == 0 {
        return true;
    }
    if eligible == 1 {
        return false;
    }
    let active_after = active_now.saturating_sub(usize::from(target_active));
    active_after.saturating_mul(100) >= eligible.saturating_mul(min_active_ratio_pct)
}

/// Checks whether cooling `target` for slow responses keeps at least `min_active_ratio_pct`%
/// of eligible accounts online for every model cohort `target` serves.
pub fn allows_health_cooldown_for_cohort(
    target: &Value,
    provider_accounts: &[Arc<Value>],
    min_active_ratio_pct: usize,
) -> bool {
    let target_id = routing::account_id(target);
    let target_active = is_active_in_health_pool(target);
    let target_models = model_permissions(target);
    let all_refs: Vec<&Value> = provider_accounts.iter().map(Arc::as_ref).collect();
    if target_models.is_empty() {
        return cohort_allows(target_id, target_active, &all_refs, min_active_ratio_pct);
    }
    for model in target_models {
        let members: Vec<&Value> = all_refs
            .iter()
            .copied()
            .filter(|acc| model_permissions(acc).contains(&model))
            .collect();
        if !cohort_allows(target_id, target_active, &members, min_active_ratio_pct) {
            return false;
        }
    }
    true
}

/// Pure expiry urgency calculation (`remaining / remaining_days` -> tier + score).
///
/// Tiers: `<= 1 day` -> 2, `<= 3 days` -> 1; non-expiring / expired / empty accounts return `None`.
pub fn urgency_rank(remaining: f64, earliest_expiry_ms: i64, now_ms: i64) -> Option<UrgencyRank> {
    if !(remaining > 0.0) || earliest_expiry_ms <= now_ms {
        return None;
    }
    let days = (earliest_expiry_ms - now_ms) as f64 / DAY_MS;
    let tier = if days <= 1.0 {
        2
    } else if days <= 3.0 {
        1
    } else {
        return None;
    };
    Some(UrgencyRank {
        tier,
        score: remaining / days.max(0.25),
    })
}

/// Build per-account urgency map for `routing::plan_route`.
pub fn urgency_map(accounts: &[Value], now_ms: i64) -> HashMap<String, UrgencyRank> {
    let mut map = HashMap::new();
    for account in accounts {
        let Some(id) = routing::account_id(account) else {
            continue;
        };
        let config_key = account.get("usageConfigKey").and_then(Value::as_str);
        let Some((remaining, expiry)) =
            crate::server::core::account_order::urgency_facts(id, config_key, now_ms)
        else {
            continue;
        };
        if let Some(rank) = urgency_rank(remaining, expiry, now_ms) {
            map.insert(id.to_string(), rank);
        }
    }
    map
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const T0: i64 = 1_700_000_000_000;

    #[test]
    fn percentile95_edges() {
        assert_eq!(percentile95(&[]), 0);
        assert_eq!(percentile95(&[42]), 42);
        let values: Vec<i64> = (1..=20).map(|n| n * 1000).collect();
        assert_eq!(percentile95(&values), 19_000);
        let mut shuffled = values.clone();
        shuffled.reverse();
        assert_eq!(percentile95(&shuffled), 19_000);
    }

    #[test]
    fn slow_p95_triggers_after_min_samples() {
        let tracker = HealthTracker::new();
        for i in 0..19 {
            assert!(tracker
                .record_attempt("a", T0 + i * 1000, Some(70_000), false)
                .is_none());
        }
        let decision = tracker
            .record_attempt("a", T0 + 19_000, Some(70_000), false)
            .expect("20th slow sample must trigger cooldown");
        assert_eq!(decision.samples, 20);
        assert_eq!(decision.responded, 20);
        assert_eq!(decision.p95_ms, 70_000);
        assert_eq!(decision.duration_ms, COOLDOWN_BASE_MS);
        assert_eq!(decision.offense, 1);
        assert!(tracker
            .record_attempt("a", T0 + 20_000, Some(70_000), false)
            .is_none());
    }

    #[test]
    fn fast_attempts_never_trigger() {
        let tracker = HealthTracker::new();
        for i in 0..20 {
            assert!(tracker
                .record_attempt("a", T0 + i * 1000, Some(2_000), false)
                .is_none());
        }
    }

    #[test]
    fn p95_below_limit_does_not_trigger_even_with_some_slow() {
        let tracker = HealthTracker::new();
        for i in 0..19 {
            assert!(tracker
                .record_attempt("a", T0 + i * 1000, Some(2_000), false)
                .is_none());
        }
        assert!(tracker
            .record_attempt("a", T0 + 19_000, Some(70_000), false)
            .is_none());
        let decision = tracker
            .record_attempt("a", T0 + 20_000, Some(70_000), false)
            .expect("crossing 5% slow ratio must trigger");
        assert_eq!(decision.p95_ms, 70_000);
    }

    #[test]
    fn no_response_ratio_triggers() {
        let tracker = HealthTracker::new();
        let mut decision = None;
        for i in 0..20 {
            let no_response = i < 6;
            decision = tracker.record_attempt(
                "a",
                T0 + i * 1000,
                if no_response { None } else { Some(1_500) },
                no_response,
            );
        }
        let decision = decision.expect("30% no-response ratio must trigger");
        assert_eq!(decision.no_response, 6);
        assert_eq!(decision.responded, 14);
    }

    #[test]
    fn no_response_below_ratio_does_not_trigger() {
        let tracker = HealthTracker::new();
        for i in 0..20 {
            let no_response = i < 2;
            assert!(tracker
                .record_attempt(
                    "a",
                    T0 + i * 1000,
                    if no_response { None } else { Some(1_500) },
                    no_response,
                )
                .is_none());
        }
    }

    #[test]
    fn stale_samples_expire_out_of_window() {
        let tracker = HealthTracker::new();
        for i in 0..19 {
            tracker.record_attempt("a", T0 + i * 1000, Some(70_000), false);
        }
        let later = T0 + FRT_WINDOW_MS + 60_000;
        assert!(tracker
            .record_attempt("a", later, Some(70_000), false)
            .is_none());
    }

    #[test]
    fn repeat_offenses_escalate_duration_and_cap() {
        let tracker = HealthTracker::new();
        let mut durations = Vec::new();
        let mut now = T0;
        for _ in 0..4 {
            for i in 0..20 {
                if let Some(decision) =
                    tracker.record_attempt("a", now + i * 1000, Some(70_000), false)
                {
                    durations.push(decision.duration_ms);
                }
            }
            now += 60 * 60_000;
        }
        assert_eq!(
            durations,
            vec![
                30 * 60_000,
                60 * 60_000,
                120 * 60_000,
                120 * 60_000
            ]
        );
    }

    #[test]
    fn offense_memory_expires_after_24h() {
        let tracker = HealthTracker::new();
        for i in 0..20 {
            tracker.record_attempt("a", T0 + i * 1000, Some(70_000), false);
        }
        let later = T0 + OFFENSE_WINDOW_MS + 60 * 60_000;
        let mut decision = None;
        for i in 0..20 {
            decision = tracker.record_attempt("a", later + i * 1000, Some(70_000), false);
        }
        let decision = decision.expect("must trigger again after 24h");
        assert_eq!(decision.offense, 1);
        assert_eq!(decision.duration_ms, COOLDOWN_BASE_MS);
    }

    #[test]
    fn accounts_are_independent() {
        let tracker = HealthTracker::new();
        for i in 0..20 {
            tracker.record_attempt("a", T0 + i * 1000, Some(70_000), false);
        }
        assert_eq!(tracker.attempts_in_rate_window("b", T0), 0);
        assert!(tracker
            .record_attempt("b", T0, Some(70_000), false)
            .is_none());
    }

    #[test]
    fn rate_window_counts_and_expires() {
        let tracker = HealthTracker::new();
        for i in 0..3 {
            tracker.record_attempt("a", T0 + i * 1000, Some(100), false);
        }
        assert_eq!(tracker.attempts_in_rate_window("a", T0 + 3000), 3);
        assert_eq!(
            tracker.attempts_in_rate_window("a", T0 + RATE_WINDOW_MS + 2001),
            0
        );
    }

    #[test]
    fn rate_cap_predicate_respects_scope_and_threshold() {
        let ctrl = AccountHealthController::new();
        let loomy = json!({ "id": "acct-rate-loomy", "provider": "loomy", "enabled": true });
        let other = json!({ "id": "acct-rate-other", "provider": "codearts", "enabled": true });
        for i in 0..RATE_MAX_ATTEMPTS {
            ctrl.record_attempt("acct-rate-loomy", T0 + i as i64 * 100, Some(100), false);
            ctrl.record_attempt("acct-rate-other", T0 + i as i64 * 100, Some(100), false);
        }
        let now = T0 + RATE_MAX_ATTEMPTS as i64 * 100;
        assert!(ctrl.is_rate_capped(&loomy, now));
        assert!(!ctrl.is_rate_capped(&other, now));
        let ids = ctrl.rate_capped_ids(&[loomy, other], now);
        assert!(ids.contains("acct-rate-loomy"));
        assert!(!ids.contains("acct-rate-other"));
    }

    #[test]
    fn provider_scope_is_loomy_only_initially() {
        assert!(provider_in_scope("loomy"));
        assert!(!provider_in_scope("codearts"));
        assert!(!provider_in_scope("raccoon"));
    }

    #[test]
    fn urgency_rank_tiers_and_score() {
        let rank = urgency_rank(900.0, T0 + 12 * 60 * 60_000, T0).expect("12h expiry has rank");
        assert_eq!(rank.tier, 2);
        assert!((rank.score - 1800.0).abs() < 0.01);
        let rank = urgency_rank(900.0, T0 + 2 * 86_400_000, T0).expect("2d expiry has rank");
        assert_eq!(rank.tier, 1);
        assert_eq!(urgency_rank(10.0, T0 + 86_400_000, T0).unwrap().tier, 2);
        assert_eq!(
            urgency_rank(10.0, T0 + 3 * 86_400_000, T0).unwrap().tier,
            1
        );
    }

    #[test]
    fn urgency_rank_rejects_non_urgent() {
        assert!(urgency_rank(900.0, T0 + 4 * 86_400_000, T0).is_none());
        assert!(urgency_rank(0.0, T0 + 60 * 60_000, T0).is_none());
        assert!(urgency_rank(900.0, T0 - 1, T0).is_none());
    }

    #[test]
    fn cooldown_stash_and_drain() {
        let ctrl = AccountHealthController::new();
        let decision = CooldownDecision {
            samples: 8,
            responded: 8,
            p95_ms: 40_000,
            no_response: 0,
            duration_ms: COOLDOWN_BASE_MS,
            offense: 1,
        };
        ctrl.stash_cooldown("acct-health-stash", decision);
        let drained = ctrl.drain_cooldowns();
        assert_eq!(drained.len(), 1);
        assert_eq!(drained[0].0, "acct-health-stash");
        assert_eq!(drained[0].1.samples, 8);
        assert!(ctrl.drain_cooldowns().is_empty());
    }

    #[test]
    fn pending_cooldown_waits_for_idle_and_blocks_new_routes() {
        let ctrl = AccountHealthController::new();
        let busy_id = "acct-health-pending-busy";
        let idle_id = "acct-health-pending-idle";
        let decision = CooldownDecision {
            samples: 20,
            responded: 20,
            p95_ms: 40_000,
            no_response: 0,
            duration_ms: COOLDOWN_BASE_MS,
            offense: 1,
        };
        ctrl.stash_cooldown(busy_id, decision);
        ctrl.stash_cooldown(idle_id, decision);

        let busy_acc = json!({ "id": busy_id, "provider": "loomy", "enabled": true });
        let idle_acc = json!({ "id": idle_id, "provider": "loomy", "enabled": true });
        assert!(ctrl.is_pending_cooldown(busy_id));
        assert!(ctrl.is_rate_capped(&busy_acc, T0));
        let capped = ctrl.rate_capped_ids(&[busy_acc.clone(), idle_acc], T0);
        assert!(capped.contains(busy_id));
        assert!(capped.contains(idle_id));

        let ready = ctrl.drain_ready_cooldowns(|id| id == idle_id);
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].0, idle_id);
        assert!(!ctrl.is_pending_cooldown(idle_id));
        assert!(ctrl.is_pending_cooldown(busy_id));
        assert!(ctrl.is_rate_capped(&busy_acc, T0));

        let finished = ctrl.drain_ready_cooldowns(|id| id == busy_id);
        assert_eq!(finished.len(), 1);
        assert_eq!(finished[0].0, busy_id);
        assert!(!ctrl.is_pending_cooldown(busy_id));
    }

    #[test]
    fn fast_429_does_not_pollute_frt_window_or_trigger_single_outlier_p95() {
        let tracker = HealthTracker::new();
        for i in 0..15 {
            assert!(tracker
                .record_attempt("a", T0 + i * 100, Some(4_000), false)
                .is_none());
        }
        assert!(tracker
            .record_attempt("a", T0 + 2_000, Some(80_000), false)
            .is_none());
        for i in 0..15 {
            assert!(tracker
                .record_attempt("a", T0 + 3_000 + i * 100, None, false)
                .is_none());
        }
        assert_eq!(tracker.attempts_in_rate_window("a", T0 + 5_000), 31);
    }

    #[test]
    fn p95_below_60s_limit_does_not_trigger() {
        let tracker = HealthTracker::new();
        for i in 0..20 {
            assert!(tracker
                .record_attempt("a", T0 + i * 1000, Some(45_000), false)
                .is_none());
        }
    }

    #[test]
    fn cohort_survival_floor_protects_model_subpool_from_spark_masking() {
        let spark_only = |id: &str| {
            Arc::new(json!({
                "id": id,
                "provider": "loomy",
                "enabled": true,
                "hasCredentials": true,
                "lifecycleState": "active",
                "pluginModelPermissions": { "models": ["spark-x2.6"] }
            }))
        };
        let ds_active = |id: &str| {
            Arc::new(json!({
                "id": id,
                "provider": "loomy",
                "enabled": true,
                "hasCredentials": true,
                "lifecycleState": "active",
                "pluginModelPermissions": { "models": ["deepseek-v4.1-flash-1214", "spark-x2.6"] }
            }))
        };
        let ds_cooled = |id: &str| {
            Arc::new(json!({
                "id": id,
                "provider": "loomy",
                "enabled": false,
                "hasCredentials": true,
                "lifecycleState": "cooled",
                "lifecycleReasonCode": REASON_SLOW_RESPONSE,
                "pluginModelPermissions": { "models": ["deepseek-v4.1-flash-1214", "spark-x2.6"] }
            }))
        };

        let mut pool_allow = vec![spark_only("s1"), spark_only("s2"), spark_only("s3"), spark_only("s4"), spark_only("s5")];
        let target_allow = ds_active("d1");
        pool_allow.extend([target_allow.clone(), ds_active("d2"), ds_active("d3"), ds_active("d4"), ds_cooled("d5")]);
        assert!(allows_health_cooldown_for_cohort(&target_allow, &pool_allow, 60));

        let mut pool_veto = vec![spark_only("s1"), spark_only("s2"), spark_only("s3"), spark_only("s4"), spark_only("s5")];
        let target_veto = ds_active("d1");
        pool_veto.extend([target_veto.clone(), ds_active("d2"), ds_active("d3"), ds_cooled("d4"), ds_cooled("d5")]);
        assert!(!allows_health_cooldown_for_cohort(&target_veto, &pool_veto, 60));
    }

    #[test]
    fn cohort_survival_floor_ignores_quarantined_relogin_and_manual_disabled() {
        let mk = |id: &str, enabled: bool, lc: &str, rsn: Option<&str>, relogin: bool| {
            Arc::new(json!({
                "id": id,
                "provider": "loomy",
                "enabled": enabled,
                "hasCredentials": true,
                "needsRelogin": relogin,
                "lifecycleState": lc,
                "lifecycleReasonCode": rsn,
                "pluginModelPermissions": { "models": ["deepseek-v4.1-flash-1214"] }
            }))
        };
        let target = mk("d1", true, "active", None, false);
        let pool = vec![
            target.clone(),
            mk("d2", true, "active", None, false),
            mk("d3-quarantined", false, "quarantined", Some("spark_substitution"), false),
            mk("d4-relogin", false, "disabled", Some("verify_failed"), true),
            mk("d5-manual", false, "disabled", Some("legacy_unmanaged"), false),
        ];
        // Eligible cohort has only {d1, d2}; cooling d1 would leave 1/2 = 50% < 60%.
        assert!(!allows_health_cooldown_for_cohort(&target, &pool, 60));
    }

    #[test]
    fn cancel_cooldown_rolls_back_offense_escalation() {
        let ctrl = AccountHealthController::new();
        for i in 0..20 {
            let _ = ctrl.observe_attempt_and_stash("loomy", "a-rollback", T0 + i * 1000, Some(70_000), false);
        }
        let drained = ctrl.drain_cooldowns();
        assert_eq!(drained.len(), 1);
        assert_eq!(drained[0].1.offense, 1);
        assert_eq!(drained[0].1.duration_ms, COOLDOWN_BASE_MS);

        ctrl.cancel_cooldown("a-rollback");

        let mut next = None;
        for i in 0..20 {
            next = ctrl.observe_attempt_and_stash("loomy", "a-rollback", T0 + 60_000 + i * 1000, Some(70_000), false);
        }
        let next = next.expect("must trigger again after rollback");
        assert_eq!(next.offense, 1);
        assert_eq!(next.duration_ms, COOLDOWN_BASE_MS);
    }
}
