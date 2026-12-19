//! Unified routing governance engine.
//!
//! Owns all traffic pacing, daily quotas, share regulation, sleep shifts, health cooldowns,
//! model substitution quarantine, and restriction guards inside one cohesive struct held by
//! `ServerState` (with a single `GLOBAL` slot fallback for stateless helper calls).

pub mod account_health;
pub mod channel_routing;
pub mod daily_cap;
pub mod kv_cache;
pub mod model_gate;
pub mod pool_tiers;
pub mod restriction_guard;
pub mod share_regulator;
pub mod sleep_shift;
pub mod usage_rhythm;

#[cfg(test)]
mod integration_tests;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use serde_json::Value;

use crate::server::core::account_store::RoutingSnapshot;
use crate::server::core::routing::UrgencyRank;
use crate::server::core::{limiter, routing, usage_records};
use crate::server::db::Db;
use crate::server::errors::GatewayError;
use crate::server::logging;

use account_health::{AccountHealthController, CooldownDecision};
use channel_routing::{ChannelRoutingConfig, ChannelRoutingController, MatchedChannelRule};
use daily_cap::DailyCapController;
use model_gate::{ModelGateController, QuarantineDecision};
use pool_tiers::{AccountPoolTiersController, PoolFilterPlan};
use restriction_guard::{Cohort, RestrictionEvent, RestrictionGuardController};
use share_regulator::{LogMode, ShareRegulatorController};
use sleep_shift::SleepShiftController;
use usage_rhythm::UsageRhythmController;

const UNROUTABLE_CACHE_BUCKET_MS: i64 = 5_000;

#[derive(Debug)]
struct CachedUnroutablePool {
    snapshot_id: u64,
    sources_gen: u64,
    usage_gen: u64,
    time_bucket: i64,
    ids: Arc<HashSet<String>>,
}

/// Unified per-server governance engine coordinating all traffic-shaping and safety controllers.
#[derive(Debug)]
pub struct GovernanceEngine {
    pub channel_routing: ChannelRoutingController,
    pub daily_cap: DailyCapController,
    pub share_regulator: ShareRegulatorController,
    pub sleep_shift: SleepShiftController,
    pub usage_rhythm: UsageRhythmController,
    pub pool_tiers: AccountPoolTiersController,
    pub account_health: AccountHealthController,
    pub model_gate: ModelGateController,
    pub restriction_guard: RestrictionGuardController,
    unroutable_cache: Mutex<Option<CachedUnroutablePool>>,
}

impl GovernanceEngine {
    pub fn new(db: Option<Db>) -> Self {
        Self::new_at(db, logging::now_ms())
    }

    pub fn new_at(db: Option<Db>, now_ms: i64) -> Self {
        Self {
            channel_routing: ChannelRoutingController::new(db.clone()),
            daily_cap: DailyCapController::new(db.clone(), now_ms),
            share_regulator: ShareRegulatorController::new(db.clone()),
            sleep_shift: SleepShiftController::new(db.clone()),
            usage_rhythm: UsageRhythmController::new_at(db.clone(), now_ms),
            pool_tiers: AccountPoolTiersController::new_at(db, now_ms),
            account_health: AccountHealthController::new(),
            model_gate: ModelGateController::new(),
            restriction_guard: RestrictionGuardController::new(),
            unroutable_cache: Mutex::new(None),
        }
    }

    /// Cached set of enabled/credentialed account IDs that are currently NOT routable due to:
    /// - active account-level `upstreamCooldownUntil > now_ms`,
    /// - dead credentials recorded in `account_usage_records` (`usage_records::record_is_dead`), or
    /// - active account-wide `limiter` skip rules (e.g. `remaining < threshold`).
    ///
    /// Excluding these from the `eligible` denominator of `SleepShift` and `UsageRhythm` prevents
    /// zero-balance / dead accounts from diluting `minActiveAccounts` safety floors.
    pub(crate) fn unroutable_account_ids(
        &self,
        snapshot: &RoutingSnapshot,
        now_ms: i64,
    ) -> Arc<HashSet<String>> {
        if snapshot.accounts.is_empty() {
            return Arc::new(HashSet::new());
        }
        let sources_gen = limiter::sources::generation();
        let usage_gen = usage_records::cache_generation();
        let time_bucket = now_ms.div_euclid(UNROUTABLE_CACHE_BUCKET_MS);
        {
            let guard = self
                .unroutable_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(cached) = guard.as_ref() {
                if cached.snapshot_id == snapshot.snapshot_id
                    && cached.sources_gen == sources_gen
                    && cached.usage_gen == usage_gen
                    && cached.time_bucket == time_bucket
                {
                    return Arc::clone(&cached.ids);
                }
            }
        }

        let balance_facts = limiter::sources::snapshot_arcs();
        let usage_records_map = usage_records::cached_snapshot();
        let empty_counts = limiter::counter::Facts::new();
        let mut lazy_counts: Option<limiter::counter::Facts> = None;
        let mut unroutable = HashSet::new();

        for acc in &snapshot.accounts {
            if matches!(acc.get("enabled"), Some(Value::Bool(false)))
                || matches!(acc.get("hasCredentials"), Some(Value::Bool(false)))
                || matches!(acc.get("needsRelogin"), Some(Value::Bool(true)))
                || matches!(acc.get("banned"), Some(Value::Bool(true)))
            {
                continue;
            }
            let Some(id) = routing::account_id(acc) else {
                continue;
            };
            let in_account_cooldown = acc
                .get("upstreamCooldownUntil")
                .and_then(Value::as_i64)
                .is_some_and(|until| until > now_ms);
            if in_account_cooldown {
                unroutable.insert(id.to_string());
                continue;
            }
            if usage_records_map
                .get(id)
                .is_some_and(|rec| usage_records::record_is_dead(rec))
            {
                unroutable.insert(id.to_string());
                continue;
            }
            if limiter::evaluate::blocked_with_lazy_counts(
                acc,
                "",
                &balance_facts,
                &empty_counts,
                &mut lazy_counts,
                now_ms,
            ) {
                unroutable.insert(id.to_string());
            }
        }

        let ids = Arc::new(unroutable);
        let mut guard = self
            .unroutable_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *guard = Some(CachedUnroutablePool {
            snapshot_id: snapshot.snapshot_id,
            sources_gen,
            usage_gen,
            time_bucket,
            ids: Arc::clone(&ids),
        });
        ids
    }

    // ── Provider-level share gating & Wave 3.1 restriction gate ──────────────────────────────

    pub fn filter_share_providers<'a>(
        &self,
        model: &str,
        providers: Vec<&'a str>,
        sticky_provider: Option<&str>,
        now_ms: i64,
        log_mode: LogMode,
    ) -> (Vec<&'a str>, Option<String>, Vec<String>) {
        self.share_regulator.filter_active_providers_with_sticky(
            model,
            providers,
            sticky_provider,
            now_ms,
            log_mode,
        )
    }

    pub fn filter_share_provider_names(
        &self,
        model: &str,
        candidates: Vec<String>,
        sticky_provider: Option<&str>,
        now_ms: i64,
    ) -> Result<Vec<String>, GatewayError> {
        self.share_regulator.filter_providers_with_sticky(
            model,
            candidates,
            sticky_provider,
            now_ms,
        )
    }

    /// Apply target-provider share gating (Wave 3.1 invariant).
    ///
    /// Keeps the guarded provider whenever no healthy (Closed-circuit) alternative remains
    /// so backups are still reachable during upstream incidents on primary providers.
    /// Returns `(remaining_providers, optional_sticky_only_provider)`.
    pub fn apply_restriction_provider_gate<'a>(
        &self,
        providers: Vec<&'a str>,
        sticky_provider: Option<&str>,
        is_channel_open_or_half_open: impl Fn(&str) -> bool,
        now_ms: i64,
    ) -> (Vec<&'a str>, Option<String>) {
        let target = self.restriction_guard.target_provider();
        let has_target = providers.iter().any(|p| p.eq_ignore_ascii_case(target));
        if providers.len() <= 1 || !has_target {
            return (providers, None);
        }
        // Single-authority share delegation: when `providerShareTarget` already actively governs
        // `target`, defer normal-state share capping to `ShareRegulatorController` and only let
        // `RestrictionGuard::ShareGate` step in during an active 200109 narrowing incident.
        if self.share_regulator.has_active_provider_rule(target, now_ms)
            && !self.restriction_guard.is_share_narrowed(now_ms)
        {
            return (providers, None);
        }
        let has_healthy_alternative = providers
            .iter()
            .any(|p| !p.eq_ignore_ascii_case(target) && !is_channel_open_or_half_open(p));
        if !has_healthy_alternative || self.restriction_guard.share_allows_group(now_ms) {
            return (providers, None);
        }
        if sticky_provider.is_some_and(|p| p.eq_ignore_ascii_case(target)) {
            return (providers, Some(target.to_string()));
        }
        let remaining = providers
            .into_iter()
            .filter(|p| !p.eq_ignore_ascii_case(target))
            .collect();
        (remaining, None)
    }

    // ── Daily cap ────────────────────────────────────────────────────────────────────────────

    pub fn note_settled_usage_with_effective(
        &self,
        provider: &str,
        account_id: &str,
        record_ts_ms: i64,
        total_tokens: u64,
        effective_tokens: u64,
        now_ms: i64,
    ) {
        self.daily_cap.note_settled_usage_with_effective(
            provider,
            account_id,
            record_ts_ms,
            total_tokens,
            effective_tokens,
            now_ms,
        );
    }

    pub fn is_account_daily_capped(&self, account: &Value, now_ms: i64) -> bool {
        self.daily_cap.is_account_capped(account, now_ms)
    }

    pub(crate) fn partition_daily_cap_for_providers(
        &self,
        snapshot: &RoutingSnapshot,
        providers: &[&str],
        now_ms: i64,
    ) -> (HashSet<String>, HashSet<String>) {
        self.daily_cap
            .partition_account_ids_for_providers(snapshot, providers, now_ms)
    }

    pub fn partition_daily_cap_attempt_keys(
        &self,
        accounts: &[Value],
        now_ms: i64,
    ) -> (HashSet<String>, HashSet<String>) {
        self.daily_cap.partition_attempt_keys(accounts, now_ms)
    }

    pub fn capped_attempt_keys(&self, accounts: &[Value], now_ms: i64) -> HashSet<String> {
        self.daily_cap.capped_attempt_keys(accounts, now_ms)
    }

    // ── Channel routing ──────────────────────────────────────────────────────────────────────

    pub fn channel_routing_config(&self, now_ms: i64) -> ChannelRoutingConfig {
        self.channel_routing.current_config(now_ms)
    }

    pub fn match_channel_route(&self, model: &str, now_ms: i64) -> Option<MatchedChannelRule> {
        self.channel_routing.match_model(model, now_ms)
    }

    pub fn has_explicit_channel_alias(&self, model: &str, now_ms: i64) -> bool {
        self.channel_routing.has_explicit_alias_route(model, now_ms)
    }

    pub fn save_channel_routing(&self, cfg: &ChannelRoutingConfig) -> Result<(), String> {
        self.channel_routing.save(cfg)
    }

    // ── Share regulator ──────────────────────────────────────────────────────────────────────

    pub fn record_primary_pick(&self, model: &str, provider: &str, now_ms: i64) {
        self.share_regulator
            .record_primary_pick(model, provider, now_ms);
    }

    // ── Sleep shift ──────────────────────────────────────────────────────────────────────────

    pub(crate) fn partition_sleep_for_providers(
        &self,
        snapshot: &RoutingSnapshot,
        providers: &[&str],
        excluded_already: &HashSet<String>,
        now_ms: i64,
    ) -> (HashSet<String>, HashSet<String>) {
        let unroutable = self.unroutable_account_ids(snapshot, now_ms);
        if unroutable.is_empty() {
            return self.sleep_shift.partition_account_ids_for_providers(
                snapshot,
                providers,
                excluded_already,
                now_ms,
            );
        }
        let mut merged = excluded_already.clone();
        merged.extend(unroutable.iter().cloned());
        self.sleep_shift.partition_account_ids_for_providers(
            snapshot,
            providers,
            &merged,
            now_ms,
        )
    }

    pub fn partition_sleep_attempt_keys(
        &self,
        accounts: &[Value],
        excluded_attempt_keys: &HashSet<String>,
        now_ms: i64,
    ) -> (HashSet<String>, HashSet<String>) {
        self.sleep_shift
            .partition_attempt_keys(accounts, excluded_attempt_keys, now_ms)
    }

    pub fn sleeping_attempt_keys(
        &self,
        accounts: &[Value],
        excluded_attempt_keys: &HashSet<String>,
        now_ms: i64,
    ) -> HashSet<String> {
        self.sleep_shift
            .sleeping_attempt_keys(accounts, excluded_attempt_keys, now_ms)
    }

    pub fn sleeping_account_ids_for_accounts(
        &self,
        accounts: &[Value],
        now_ms: i64,
    ) -> HashSet<String> {
        self.sleep_shift
            .sleeping_account_ids_for_accounts(accounts, now_ms)
    }

    pub fn sleeping_account_ids_for_background<V: std::borrow::Borrow<Value>>(
        &self,
        accounts: &[V],
        now_ms: i64,
    ) -> HashSet<String> {
        self.sleep_shift
            .sleeping_account_ids_for_background(accounts, now_ms)
    }

    pub fn checkin_window_override(
        &self,
        provider: &str,
        account_id: &str,
        start_ms: i64,
        end_ms: i64,
        now_ms: i64,
    ) -> sleep_shift::CheckinWindowAdjustment {
        self.sleep_shift
            .checkin_window_override(provider, account_id, start_ms, end_ms, now_ms)
    }

    /// Real-time read-only governance breakdown across providers (embedded in `GET /api/routing/scheduler`).
    pub fn probe_summary(&self, snapshot: &RoutingSnapshot, now_ms: i64) -> Value {
        let mut provider_names: Vec<&str> = snapshot
            .by_provider
            .keys()
            .map(String::as_str)
            .collect();
        provider_names.sort_unstable();

        let unroutable = self.unroutable_account_ids(snapshot, now_ms);

        let mut providers_out = serde_json::Map::new();
        for provider in provider_names {
            let Some(list) = snapshot.by_provider.get(provider) else {
                continue;
            };
            let mut raw_enabled = 0usize;
            let mut eligible_ids: HashSet<&str> = HashSet::new();
            for acc in list {
                if matches!(acc.get("enabled"), Some(Value::Bool(false)))
                    || matches!(acc.get("hasCredentials"), Some(Value::Bool(false)))
                    || matches!(acc.get("needsRelogin"), Some(Value::Bool(true)))
                    || matches!(acc.get("banned"), Some(Value::Bool(true)))
                {
                    continue;
                }
                raw_enabled += 1;
                if let Some(id) = routing::account_id(acc) {
                    if !unroutable.contains(id) {
                        eligible_ids.insert(id);
                    }
                }
            }
            let eligible_total = eligible_ids.len();
            let ineligible_excluded = raw_enabled.saturating_sub(eligible_total);

            let (daily_hard, daily_soft) =
                self.partition_daily_cap_for_providers(snapshot, &[provider], now_ms);
            let (restriction_hard_raw, restriction_soft_raw) =
                self.partition_restriction_account_ids(snapshot, &[provider], now_ms);
            let restriction_hard: HashSet<String> = restriction_hard_raw
                .into_iter()
                .filter(|id| eligible_ids.contains(id.as_str()))
                .collect();
            let restriction_soft: HashSet<String> = restriction_soft_raw
                .into_iter()
                .filter(|id| eligible_ids.contains(id.as_str()))
                .collect();
            let restriction_sum =
                self.restriction_guard
                    .probe_provider(provider, &eligible_ids, now_ms);

            let mut base_excluded = daily_hard.clone();
            base_excluded.extend(daily_soft.iter().cloned());
            base_excluded.extend(restriction_hard.iter().cloned());
            base_excluded.extend(unroutable.iter().cloned());

            let (sleep_hard, sleep_soft, sleep_sum) = self
                .sleep_shift
                .probe_provider(snapshot, provider, &base_excluded, now_ms)
                .unwrap_or_default();

            let mut rhythm_base = base_excluded.clone();
            rhythm_base.extend(sleep_hard.iter().cloned());
            rhythm_base.extend(sleep_soft.iter().cloned());

            let (rhythm_hard, rhythm_soft, rhythm_sum) = self
                .usage_rhythm
                .probe_provider(snapshot, provider, &rhythm_base, now_ms)
                .unwrap_or_default();

            let mut all_paused = daily_hard.clone();
            all_paused.extend(daily_soft.iter().cloned());
            all_paused.extend(restriction_hard.iter().cloned());
            all_paused.extend(restriction_soft.iter().cloned());
            all_paused.extend(sleep_hard.iter().cloned());
            all_paused.extend(sleep_soft.iter().cloned());
            all_paused.extend(rhythm_hard.iter().cloned());
            all_paused.extend(rhythm_soft.iter().cloned());
            let awake_active = eligible_ids
                .iter()
                .filter(|id| !all_paused.contains(**id))
                .count();

            let pool_tier_probe = self.pool_tiers.probe_provider(snapshot, provider, now_ms);

            let mut entry_json = serde_json::json!({
                "eligible": eligible_total,
                "ineligibleExcluded": ineligible_excluded,
                "awakeActive": awake_active,
                "dailyCapHard": daily_hard.len(),
                "dailyCapSoft": daily_soft.len(),
                "restrictionHard": restriction_hard.len(),
                "restrictionSoft": restriction_soft.len(),
                "restrictionBreakdown": {
                    "blocked": restriction_sum.blocked,
                    "probing": restriction_sum.probing,
                    "probeExhausted": restriction_sum.probe_exhausted,
                },
                "sleepHard": sleep_hard.len(),
                "sleepSoft": sleep_soft.len(),
                "sleepBreakdown": {
                    "offDay": sleep_sum.off_day,
                    "nightSleep": sleep_sum.night_sleep,
                    "intradayBreak": sleep_sum.intraday_break,
                },
                "rhythmHard": rhythm_hard.len(),
                "rhythmSoft": rhythm_soft.len(),
                "rhythmBreakdown": {
                    "hardCeiling": rhythm_sum.hard_ceiling,
                    "fatigueResting": rhythm_sum.fatigue_resting,
                    "ceiling": rhythm_sum.ceiling,
                    "resting": rhythm_sum.resting,
                    "tooSoon": rhythm_sum.too_soon,
                },
            });
            if let (Some(pt), Some(obj)) = (pool_tier_probe, entry_json.as_object_mut()) {
                obj.insert(
                    "poolTier".to_string(),
                    serde_json::json!({
                        "poolId": pt.pool_id,
                        "premiumActive": pt.premium_active,
                        "premiumDraining": pt.premium_draining,
                        "standardEligible": pt.standard_eligible,
                        "standardOverflowPreferred": pt.standard_overflow_preferred,
                        "excludedProxy": pt.excluded_proxy,
                        "overflowCount": pt.overflow_count,
                    }),
                );
            }
            providers_out.insert(provider.to_string(), entry_json);
        }

        serde_json::json!({
            "channelRouting": self.channel_routing.probe_json(now_ms),
            "dailyCap": self.daily_cap.config_probe_json(now_ms),
            "shareTarget": self.share_regulator.config_probe_json(now_ms),
            "sleepShift": self.sleep_shift.config_probe_json(now_ms),
            "usageRhythm": self.usage_rhythm.config_probe_json(now_ms),
            "poolTiers": self.pool_tiers.config_probe_json(now_ms),
            "providers": providers_out,
        })
    }

    // ── Account pool tiers ──────────────────────────────────────────────────────────────────

    pub fn is_pool_tiers_active(&self, now_ms: i64) -> bool {
        self.pool_tiers.is_active(now_ms)
    }

    pub(crate) fn resolve_pool_plan(
        &self,
        snapshot: &RoutingSnapshot,
        providers: &[&str],
        requested_pool: Option<&str>,
        now_ms: i64,
    ) -> PoolFilterPlan {
        self.pool_tiers
            .resolve_plan(snapshot, providers, requested_pool, now_ms)
    }

    pub fn note_pool_overflow(
        &self,
        provider: &str,
        requested_pool: &str,
        reason: &str,
        now_ms: i64,
    ) {
        self.pool_tiers
            .note_overflow(provider, requested_pool, reason, now_ms);
    }

    // ── Usage rhythm ─────────────────────────────────────────────────────────────────────────

    pub fn is_rhythm_active(&self, now_ms: i64) -> bool {
        self.usage_rhythm.current_config(now_ms).is_active()
    }

    pub fn note_dispatch(&self, provider: &str, account_id: &str, now_ms: i64) {
        self.usage_rhythm.note_dispatch(provider, account_id, now_ms);
    }

    pub fn refund_rhythm_dispatch(&self, provider: &str, account_id: &str, now_ms: i64) {
        self.usage_rhythm.refund_dispatch(provider, account_id, now_ms);
    }

    pub(crate) fn partition_rhythm_for_providers(
        &self,
        snapshot: &RoutingSnapshot,
        providers: &[&str],
        excluded_already: &HashSet<String>,
        now_ms: i64,
    ) -> (HashSet<String>, HashSet<String>) {
        let unroutable = self.unroutable_account_ids(snapshot, now_ms);
        if unroutable.is_empty() {
            return self.usage_rhythm.partition_account_ids_for_providers(
                snapshot,
                providers,
                excluded_already,
                now_ms,
            );
        }
        let mut merged = excluded_already.clone();
        merged.extend(unroutable.iter().cloned());
        self.usage_rhythm.partition_account_ids_for_providers(
            snapshot,
            providers,
            &merged,
            now_ms,
        )
    }

    pub fn partition_rhythm_attempt_keys(
        &self,
        accounts: &[Value],
        excluded_attempt_keys: &HashSet<String>,
        now_ms: i64,
    ) -> (HashSet<String>, HashSet<String>) {
        self.usage_rhythm
            .partition_attempt_keys(accounts, excluded_attempt_keys, now_ms)
    }

    pub fn blocked_rhythm_attempt_keys(
        &self,
        accounts: &[Value],
        excluded_attempt_keys: &HashSet<String>,
        now_ms: i64,
    ) -> HashSet<String> {
        self.usage_rhythm
            .blocked_attempt_keys(accounts, excluded_attempt_keys, now_ms)
    }

    // ── Account health ───────────────────────────────────────────────────────────────────────

    pub fn observe_health_attempt(
        &self,
        provider: &str,
        account_id: &str,
        now_ms: i64,
        frt_ms: Option<i64>,
        no_response: bool,
    ) -> Option<CooldownDecision> {
        self.account_health
            .observe_attempt_and_stash(provider, account_id, now_ms, frt_ms, no_response)
    }

    pub fn drain_ready_cooldowns(
        &self,
        is_idle: impl Fn(&str) -> bool,
    ) -> Vec<(String, CooldownDecision)> {
        self.account_health.drain_ready_cooldowns(is_idle)
    }

    pub fn forget_health(&self, account_id: &str) {
        self.account_health.forget(account_id);
    }

    pub fn cancel_health_cooldown(&self, account_id: &str) {
        self.account_health.cancel_cooldown(account_id);
    }

    pub fn is_rate_capped(&self, account: &Value, now_ms: i64) -> bool {
        let provider = crate::server::core::routing::provider_of(account);
        let delegated_to_rhythm = self
            .usage_rhythm
            .current_config(now_ms)
            .rule_for(provider)
            .is_some();
        self.account_health
            .is_rate_capped_with_override(account, delegated_to_rhythm, now_ms)
    }

    pub fn rate_capped_ids(&self, accounts: &[Value], now_ms: i64) -> HashSet<String> {
        let rhythm_cfg = self.usage_rhythm.current_config(now_ms);
        self.account_health.rate_capped_ids_with_override(
            accounts,
            |provider| rhythm_cfg.rule_for(provider).is_some(),
            now_ms,
        )
    }

    pub(crate) fn rate_capped_account_ids_for_providers(
        &self,
        snapshot: &RoutingSnapshot,
        providers: &[&str],
        now_ms: i64,
    ) -> HashSet<String> {
        let rhythm_cfg = self.usage_rhythm.current_config(now_ms);
        self.account_health
            .rate_capped_account_ids_for_providers_with_override(
                snapshot,
                providers,
                |provider| rhythm_cfg.rule_for(provider).is_some(),
                now_ms,
            )
    }

    pub fn urgency_map(&self, accounts: &[Value], now_ms: i64) -> HashMap<String, UrgencyRank> {
        account_health::urgency_map(accounts, now_ms)
    }

    // ── Model substitution gate ──────────────────────────────────────────────────────────────

    pub fn observe_response_model(
        &self,
        wire_model: &str,
        actual: &str,
        account_id: &str,
        now_ms: i64,
    ) -> Option<String> {
        self.model_gate
            .check_and_record(wire_model, actual, account_id, now_ms)
            .map(|(text, _decision)| text)
    }

    pub fn drain_quarantine(&self) -> Vec<(String, QuarantineDecision)> {
        self.model_gate.drain_quarantine()
    }

    pub fn forget_model_gate(&self, account_id: &str) {
        self.model_gate.forget(account_id);
    }

    // ── Restriction guard ────────────────────────────────────────────────────────────────────

    pub fn observe_restriction_attempt(
        &self,
        account_id: &str,
        provider: &str,
        cohort: Cohort,
        model: &str,
        error_text: Option<&str>,
        now_ms: i64,
    ) -> Option<RestrictionEvent> {
        self.restriction_guard
            .note_attempt(account_id, provider, cohort, model, error_text, now_ms)
    }

    fn restriction_includes_rhythm(&self, now_ms: i64) -> bool {
        let target = self.restriction_guard.target_provider();
        self.usage_rhythm
            .current_config(now_ms)
            .rule_for(target)
            .is_none()
    }

    pub fn admission_for_sticky(&self, account: &Value, is_sticky_hit: bool, now_ms: i64) -> bool {
        self.restriction_guard.admission_for_sticky_with_rhythm(
            account,
            is_sticky_hit,
            self.restriction_includes_rhythm(now_ms),
            now_ms,
        )
    }

    pub fn admission_peek_for_sticky(
        &self,
        account: &Value,
        is_sticky_hit: bool,
        now_ms: i64,
    ) -> bool {
        self.restriction_guard
            .admission_peek_for_sticky_with_rhythm(
                account,
                is_sticky_hit,
                self.restriction_includes_rhythm(now_ms),
                now_ms,
            )
    }

    pub(crate) fn partition_restriction_account_ids(
        &self,
        snapshot: &RoutingSnapshot,
        providers: &[&str],
        now_ms: i64,
    ) -> (HashSet<String>, HashSet<String>) {
        self.restriction_guard
            .partition_account_ids_for_providers_with_rhythm(
                snapshot,
                providers,
                self.restriction_includes_rhythm(now_ms),
                now_ms,
            )
    }

    pub fn note_balance_refresh(&self, account_id: &str, ok: bool, now_ms: i64) {
        self.restriction_guard
            .note_refresh_result(account_id, ok, now_ms);
    }

    pub fn candidate_key_for(&self, account_id: &str, now_ms: i64) -> (u8, u32) {
        self.restriction_guard
            .candidate_key_for(account_id, now_ms)
    }
}

static GLOBAL: OnceLock<RwLock<Arc<GovernanceEngine>>> = OnceLock::new();

fn global_slot() -> &'static RwLock<Arc<GovernanceEngine>> {
    GLOBAL.get_or_init(|| RwLock::new(Arc::new(GovernanceEngine::new(None))))
}

/// Bind the active server `GovernanceEngine` for legacy helpers without an injected `ServerState`.
pub fn install_global(engine: Arc<GovernanceEngine>) {
    *global_slot().write().unwrap_or_else(|e| e.into_inner()) = engine;
}

/// Access the currently installed global `GovernanceEngine` fallback.
pub fn global() -> Arc<GovernanceEngine> {
    global_slot()
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
}
