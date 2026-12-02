//! Unified routing governance engine.
//!
//! Owns all traffic pacing, daily quotas, share regulation, sleep shifts, health cooldowns,
//! model substitution quarantine, and restriction guards inside one cohesive struct held by
//! `ServerState` (with a single `GLOBAL` slot fallback for stateless helper calls).

pub mod account_health;
pub mod daily_cap;
pub mod kv_cache;
pub mod model_gate;
pub mod restriction_guard;
pub mod share_regulator;
pub mod sleep_shift;
pub mod usage_rhythm;

#[cfg(test)]
mod integration_tests;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock, RwLock};

use serde_json::Value;

use crate::server::core::account_store::RoutingSnapshot;
use crate::server::core::routing::UrgencyRank;
use crate::server::db::Db;
use crate::server::errors::GatewayError;
use crate::server::logging;

use account_health::{AccountHealthController, CooldownDecision};
use daily_cap::DailyCapController;
use model_gate::{ModelGateController, QuarantineDecision};
use restriction_guard::{Cohort, RestrictionEvent, RestrictionGuardController};
use share_regulator::{LogMode, ShareRegulatorController};
use sleep_shift::SleepShiftController;
use usage_rhythm::UsageRhythmController;

/// Unified per-server governance engine coordinating all traffic-shaping and safety controllers.
#[derive(Debug)]
pub struct GovernanceEngine {
    pub daily_cap: DailyCapController,
    pub share_regulator: ShareRegulatorController,
    pub sleep_shift: SleepShiftController,
    pub usage_rhythm: UsageRhythmController,
    pub account_health: AccountHealthController,
    pub model_gate: ModelGateController,
    pub restriction_guard: RestrictionGuardController,
}

impl GovernanceEngine {
    pub fn new(db: Option<Db>) -> Self {
        Self::new_at(db, logging::now_ms())
    }

    pub fn new_at(db: Option<Db>, now_ms: i64) -> Self {
        Self {
            daily_cap: DailyCapController::new(db.clone(), now_ms),
            share_regulator: ShareRegulatorController::new(db.clone()),
            sleep_shift: SleepShiftController::new(db.clone()),
            usage_rhythm: UsageRhythmController::new(db),
            account_health: AccountHealthController::new(),
            model_gate: ModelGateController::new(),
            restriction_guard: RestrictionGuardController::new(),
        }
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
        self.sleep_shift.partition_account_ids_for_providers(
            snapshot,
            providers,
            excluded_already,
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

    // ── Usage rhythm ─────────────────────────────────────────────────────────────────────────

    pub fn is_rhythm_active(&self, now_ms: i64) -> bool {
        self.usage_rhythm.current_config(now_ms).is_active()
    }

    pub fn note_dispatch(&self, provider: &str, account_id: &str, now_ms: i64) {
        self.usage_rhythm.note_dispatch(provider, account_id, now_ms);
    }

    pub(crate) fn partition_rhythm_for_providers(
        &self,
        snapshot: &RoutingSnapshot,
        providers: &[&str],
        excluded_already: &HashSet<String>,
        now_ms: i64,
    ) -> (HashSet<String>, HashSet<String>) {
        self.usage_rhythm.partition_account_ids_for_providers(
            snapshot,
            providers,
            excluded_already,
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

    pub fn is_rate_capped(&self, account: &Value, now_ms: i64) -> bool {
        self.account_health.is_rate_capped(account, now_ms)
    }

    pub fn rate_capped_ids(&self, accounts: &[Value], now_ms: i64) -> HashSet<String> {
        self.account_health.rate_capped_ids(accounts, now_ms)
    }

    pub(crate) fn rate_capped_account_ids_for_providers(
        &self,
        snapshot: &RoutingSnapshot,
        providers: &[&str],
        now_ms: i64,
    ) -> HashSet<String> {
        self.account_health
            .rate_capped_account_ids_for_providers(snapshot, providers, now_ms)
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

    pub fn admission_for_sticky(&self, account: &Value, is_sticky_hit: bool, now_ms: i64) -> bool {
        self.restriction_guard
            .admission_for_sticky(account, is_sticky_hit, now_ms)
    }

    pub fn admission_peek_for_sticky(
        &self,
        account: &Value,
        is_sticky_hit: bool,
        now_ms: i64,
    ) -> bool {
        self.restriction_guard
            .admission_peek_for_sticky(account, is_sticky_hit, now_ms)
    }

    pub(crate) fn partition_restriction_account_ids(
        &self,
        snapshot: &RoutingSnapshot,
        providers: &[&str],
        now_ms: i64,
    ) -> (HashSet<String>, HashSet<String>) {
        self.restriction_guard
            .partition_account_ids_for_providers(snapshot, providers, now_ms)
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
