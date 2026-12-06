use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::time::Instant;

use super::{
    cancellation, connections::ConnectionGuard, rotate, route_context::RequestRouting,
    usage::RequestTelemetry, RouteTarget, UpstreamService,
};
use crate::server::errors::GatewayError;

const CAPACITY_HINT_TTL_MS: i64 = 15_000;
const TIMEOUT_MEMORY_TTL_MS: i64 = 15_000;
const IDLE_MODEL_PRUNE_MS: i64 = 5 * 60 * 1_000;
const MAX_TRACKED_MODELS: usize = 256;

const FAST_OVERFLOW_EXTREME_MS: u64 = 1_000;
const FAST_OVERFLOW_SATURATED_MS: u64 = 1_500;
const FAST_OVERFLOW_RECENT_MS: u64 = 2_000;
const FAST_OVERFLOW_BUILDING_MS: u64 = 3_000;
const FAST_OVERFLOW_RETRY_MS: u64 = 2_000;

#[derive(Clone, Debug, Default)]
struct ModelAdmissionState {
    active_waiters: usize,
    avail_slots_hint: Option<u32>,
    avail_slots_at_ms: i64,
    recent_timeout_streak: u32,
    last_busy_timeout_ms: i64,
    last_activity_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct AdaptiveWaitBudget {
    pub budget_ms: u64,
    pub configured_ms: u64,
    pub active_waiters: usize,
    pub avail_slots_hint: Option<u32>,
    pub recent_timeout_streak: u32,
    pub fast_overflow_reason: Option<&'static str>,
}

/// Per-`UpstreamService` tracker monitoring live per-model busy-queue depth and sustained
/// physical saturation so `account_admission::select` can smoothly tighten wait budgets
/// (10s -> 3s -> 1.5s / 1.0s) and let outer gateways (e.g. New API `RetryTimes=2`) spill
/// rapidly onto backup channels instead of stalling for 10 full seconds.
#[derive(Debug, Default)]
pub(super) struct AdmissionPressureTracker {
    models: Mutex<HashMap<String, ModelAdmissionState>>,
    has_pressure: AtomicBool,
}

pub(super) struct WaiterGuard {
    tracker: Arc<AdmissionPressureTracker>,
    model_key: String,
}

impl Drop for WaiterGuard {
    fn drop(&mut self) {
        let mut map = self
            .tracker
            .models
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = map.get_mut(&self.model_key) {
            entry.active_waiters = entry.active_waiters.saturating_sub(1);
        }
        refresh_pressure_flag(&map, &self.tracker.has_pressure);
    }
}

fn normalize_model_key(model: &str) -> String {
    let norm = model.trim().to_ascii_lowercase();
    if norm.is_empty() {
        "__default__".to_string()
    } else {
        norm
    }
}

fn refresh_pressure_flag(map: &HashMap<String, ModelAdmissionState>, flag: &AtomicBool) {
    let active = map
        .values()
        .any(|s| s.active_waiters > 0 || s.recent_timeout_streak > 0);
    flag.store(active, Ordering::Release);
}

fn prune_if_full(map: &mut HashMap<String, ModelAdmissionState>, now_ms: i64) {
    if map.len() < MAX_TRACKED_MODELS {
        return;
    }
    map.retain(|_, v| {
        v.active_waiters > 0 || now_ms.saturating_sub(v.last_activity_ms) <= IDLE_MODEL_PRUNE_MS
    });
    if map.len() >= MAX_TRACKED_MODELS {
        if let Some(oldest) = map
            .iter()
            .filter(|(_, v)| v.active_waiters == 0)
            .min_by_key(|(_, v)| v.last_activity_ms)
            .map(|(k, _)| k.clone())
        {
            map.remove(&oldest);
        }
    }
}

impl AdmissionPressureTracker {
    pub(super) fn new() -> Self {
        Self::default()
    }

    /// Lock-free fast check: true only when at least one model has active waiters or recent timeouts.
    #[inline]
    pub(super) fn has_pressure(&self) -> bool {
        self.has_pressure.load(Ordering::Acquire)
    }

    /// Records the live governance-aware routable slot count observed when `AllBusy` occurs.
    pub(super) fn note_busy_capacity(&self, model: &str, avail_slots: u32, now_ms: i64) {
        let key = normalize_model_key(model);
        let mut map = self.models.lock().unwrap_or_else(|e| e.into_inner());
        if !map.contains_key(&key) {
            prune_if_full(&mut map, now_ms);
        }
        let entry = map.entry(key).or_default();
        entry.avail_slots_hint = Some(avail_slots);
        entry.avail_slots_at_ms = now_ms;
        entry.last_activity_ms = entry.last_activity_ms.max(now_ms);
    }

    /// Enters the busy wait queue for `model`, returning an RAII guard that decrements on exit.
    pub(super) fn enter_waiter(self: &Arc<Self>, model: &str, now_ms: i64) -> WaiterGuard {
        let key = normalize_model_key(model);
        {
            let mut map = self.models.lock().unwrap_or_else(|e| e.into_inner());
            if !map.contains_key(&key) {
                prune_if_full(&mut map, now_ms);
            }
            let entry = map.entry(key.clone()).or_default();
            entry.active_waiters = entry.active_waiters.saturating_add(1);
            entry.last_activity_ms = entry.last_activity_ms.max(now_ms);
            self.has_pressure.store(true, Ordering::Release);
        }
        WaiterGuard {
            tracker: Arc::clone(self),
            model_key: key,
        }
    }

    /// Records a busy timeout so subsequent requests during sustained physical saturation
    /// continue fast-overflowing without waiting the full ceiling again.
    pub(super) fn note_timeout(&self, model: &str, now_ms: i64) {
        let key = normalize_model_key(model);
        let mut map = self.models.lock().unwrap_or_else(|e| e.into_inner());
        if !map.contains_key(&key) {
            prune_if_full(&mut map, now_ms);
        }
        let entry = map.entry(key).or_default();
        if now_ms.saturating_sub(entry.last_busy_timeout_ms) > TIMEOUT_MEMORY_TTL_MS {
            entry.recent_timeout_streak = 1;
        } else {
            entry.recent_timeout_streak = entry.recent_timeout_streak.saturating_add(1).min(10);
        }
        entry.last_busy_timeout_ms = now_ms;
        entry.last_activity_ms = entry.last_activity_ms.max(now_ms);
        self.has_pressure.store(true, Ordering::Release);
    }

    /// Relaxes recent saturation memory when requests succeed again.
    pub(super) fn note_admitted(&self, model: &str, had_waited: bool, now_ms: i64) {
        if !had_waited && !self.has_pressure() {
            return;
        }
        let key = normalize_model_key(model);
        let mut map = self.models.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = map.get_mut(&key) {
            if entry.recent_timeout_streak > 0 {
                if !had_waited && entry.active_waiters == 0 {
                    entry.recent_timeout_streak = 0;
                } else {
                    entry.recent_timeout_streak = entry.recent_timeout_streak.saturating_sub(1);
                }
            }
            entry.last_activity_ms = entry.last_activity_ms.max(now_ms);
            refresh_pressure_flag(&map, &self.has_pressure);
        }
    }

    /// Computes the current adaptive queue wait budget (ms) for `model`.
    pub(super) fn effective_wait_budget(
        &self,
        model: &str,
        configured_wait_secs: u64,
        pinned: bool,
        has_tried: bool,
        now_ms: i64,
    ) -> AdaptiveWaitBudget {
        let key = normalize_model_key(model);
        let (active_waiters, avail_slots_hint, fresh_streak) = {
            let map = self.models.lock().unwrap_or_else(|e| e.into_inner());
            match map.get(&key) {
                Some(entry) => {
                    let hint = entry
                        .avail_slots_hint
                        .filter(|_| now_ms.saturating_sub(entry.avail_slots_at_ms) <= CAPACITY_HINT_TTL_MS);
                    let streak = if now_ms.saturating_sub(entry.last_busy_timeout_ms) <= TIMEOUT_MEMORY_TTL_MS {
                        entry.recent_timeout_streak
                    } else {
                        0
                    };
                    (entry.active_waiters, hint, streak)
                }
                None => (0, None, 0),
            }
        };
        compute_adaptive_wait_budget(
            configured_wait_secs,
            pinned,
            has_tried,
            active_waiters,
            avail_slots_hint,
            fresh_streak,
        )
    }

    /// Read-only JSON snapshot of models currently experiencing queue backpressure (for `/api/routing/scheduler`).
    pub(super) fn probe_json(&self, now_ms: i64) -> Vec<Value> {
        let map = self.models.lock().unwrap_or_else(|e| e.into_inner());
        let configured_wait = crate::server::core::runtime_capacity::limits().queue_wait_seconds;
        let mut rows: Vec<(String, Value)> = Vec::new();
        for (model, entry) in map.iter() {
            let fresh_streak = if now_ms.saturating_sub(entry.last_busy_timeout_ms) <= TIMEOUT_MEMORY_TTL_MS {
                entry.recent_timeout_streak
            } else {
                0
            };
            if entry.active_waiters == 0 && fresh_streak == 0 {
                continue;
            }
            let hint = entry
                .avail_slots_hint
                .filter(|_| now_ms.saturating_sub(entry.avail_slots_at_ms) <= CAPACITY_HINT_TTL_MS);
            let budget = compute_adaptive_wait_budget(
                configured_wait,
                false,
                false,
                entry.active_waiters,
                hint,
                fresh_streak,
            );
            rows.push((
                model.clone(),
                json!({
                    "model": model,
                    "activeWaiters": entry.active_waiters,
                    "availSlots": hint,
                    "recentTimeoutStreak": fresh_streak,
                    "configuredWaitMs": budget.configured_ms,
                    "effectiveWaitMs": budget.budget_ms,
                    "fastOverflowReason": budget.fast_overflow_reason,
                }),
            ));
        }
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        rows.into_iter().map(|(_, v)| v).collect()
    }
}

/// Pure adaptive wait-budget calculator for saturation fast-overflow.
///
/// Guarantees:
/// - Never exceeds `configured_wait_secs * 1000`.
/// - Never shrinks pinned admin tests (`pinned == true`).
/// - Preserves full wait budget on healthy low-depth micro-bursts (`active_waiters < soft_q`
///   and no sustained timeout streak), avoiding premature spillover to paid external backups.
/// - Smoothly tightens to `3s -> 1.5s -> 1.0s` under physical saturation backlog so outer
///   gateways (`newapi` `RetryTimes=2`) spill quickly instead of hanging for 10s.
pub(super) fn compute_adaptive_wait_budget(
    configured_wait_secs: u64,
    pinned: bool,
    has_tried: bool,
    active_waiters: usize,
    avail_slots_hint: Option<u32>,
    recent_timeout_streak: u32,
) -> AdaptiveWaitBudget {
    let configured_ms = configured_wait_secs.saturating_mul(1_000).max(1_000);
    if pinned {
        return AdaptiveWaitBudget {
            budget_ms: configured_ms,
            configured_ms,
            active_waiters,
            avail_slots_hint,
            recent_timeout_streak,
            fast_overflow_reason: None,
        };
    }

    let mut budget_ms = configured_ms;
    let mut reason: Option<&'static str> = None;

    let mut tighten = |target_ms: u64, tag: &'static str| {
        if target_ms < budget_ms {
            budget_ms = target_ms;
            reason = Some(tag);
        }
    };

    if avail_slots_hint == Some(0) {
        tighten(FAST_OVERFLOW_SATURATED_MS, "zero_avail_slots");
    } else {
        let cap = avail_slots_hint.unwrap_or(24) as usize;
        let (soft_q, hard_q, extreme_q) = if cap <= 8 {
            (3usize, 5usize, 8usize)
        } else {
            (
                (cap / 8).clamp(3, 10),
                (cap / 4).clamp(6, 20),
                (cap / 2).clamp(12, 40),
            )
        };

        if active_waiters >= extreme_q {
            tighten(FAST_OVERFLOW_EXTREME_MS, "queue_extreme_backlog");
        } else if active_waiters >= hard_q {
            tighten(FAST_OVERFLOW_SATURATED_MS, "queue_saturated");
        } else if active_waiters >= soft_q {
            tighten(FAST_OVERFLOW_BUILDING_MS, "queue_building");
        }

        if recent_timeout_streak >= 2 && active_waiters >= 2 {
            tighten(FAST_OVERFLOW_SATURATED_MS, "sustained_saturation");
        } else if recent_timeout_streak >= 1 && active_waiters >= 2 {
            tighten(FAST_OVERFLOW_RECENT_MS, "recent_saturation");
        }
    }

    if has_tried {
        tighten(FAST_OVERFLOW_RETRY_MS, "retry_attempt");
    }

    AdaptiveWaitBudget {
        budget_ms: budget_ms.min(configured_ms),
        configured_ms,
        active_waiters,
        avail_slots_hint,
        recent_timeout_streak,
        fast_overflow_reason: reason,
    }
}

pub(super) async fn select(
    service: &UpstreamService,
    providers: &[&str],
    keys: &rotate::CooldownKeys<'_>,
    tried: &[String],
    pinned: Option<&str>,
    conversation: &str,
    routing: &RequestRouting,
    connection: &mut ConnectionGuard,
    telemetry: &Arc<RequestTelemetry>,
) -> Result<RouteTarget, GatewayError> {
    let wait_seconds = crate::server::core::runtime_capacity::limits().queue_wait_seconds;
    let wait_started = Instant::now();
    let hard_deadline = wait_started + Duration::from_secs(wait_seconds);
    let mut excluded = tried.to_vec();
    let mut last_busy_detail: Option<String> = None;
    let mut waiter_guard: Option<WaiterGuard> = None;
    let notify = service.connections().changed_notify();
    loop {
        let wake = notify.notified();
        tokio::pin!(wake);
        wake.as_mut().enable();
        if telemetry.is_cancelled() {
            return Err(cancellation::cancelled_error());
        }
        let selected = rotate::select_target_account_with_lease(
            service,
            providers,
            keys,
            &excluded,
            pinned,
            conversation,
            routing,
        )
        .await;
        match selected {
            Ok((target, _lease)) if target.account_id.is_none() && excluded.len() > tried.len() => {}
            Ok((target, lease)) => {
                let admitted = if lease.is_some() {
                    // `llm-pool-scheduler` 已原子完成 `maxConcurrent` 租约扣占；直接镜像登记，不再二次门控。
                    connection.rebind_with_lease(target.account_id.clone(), lease);
                    true
                } else {
                    let limit = target
                        .account
                        .as_ref()
                        .map(crate::server::core::routing::max_concurrent_of)
                        .unwrap_or(0);
                    connection.try_rebind(target.account_id.clone(), limit)
                };
                if admitted {
                    let had_waited = waiter_guard.is_some();
                    drop(waiter_guard);
                    if had_waited || service.admission.has_pressure() {
                        service.admission.note_admitted(
                            keys.request_model(),
                            had_waited,
                            crate::server::logging::now_ms(),
                        );
                    }
                    if pinned.is_none() && tried.is_empty() && target.account_id.is_some() {
                        service.governance.record_primary_pick(
                            keys.request_model(),
                            &target.provider,
                            crate::server::logging::now_ms(),
                        );
                    }
                    return Ok(target);
                }
                if pinned.is_none() {
                    if let Some(key) = target.attempt_key() {
                        excluded.push(key);
                    }
                    if excluded.len().saturating_sub(tried.len()) < 32 {
                        continue;
                    }
                }
            }
            Err(error)
                if matches!(
                    error.code.as_deref(),
                    Some(
                        "daily_cap_reached"
                            | "officeace_share_capped"
                            | "provider_share_capped"
                            | "sleep_shift_active"
                            | "account_rhythm_paced"
                    )
                ) =>
            {
                return Err(error);
            }
            Err(error)
                if error.code.as_deref() == Some("account_busy") || excluded.len() > tried.len() =>
            {
                if error.code.as_deref() == Some("account_busy") && !error.message.is_empty() {
                    last_busy_detail = Some(error.message);
                }
            }
            Err(error) => return Err(error),
        }
        connection.rebind(None);

        let now_ms = crate::server::logging::now_ms();
        if waiter_guard.is_none() {
            waiter_guard = Some(service.admission.enter_waiter(keys.request_model(), now_ms));
        }
        let budget = service.admission.effective_wait_budget(
            keys.request_model(),
            wait_seconds,
            pinned.is_some(),
            !tried.is_empty(),
            now_ms,
        );
        let effective_deadline =
            (wait_started + Duration::from_millis(budget.budget_ms)).min(hard_deadline);

        if Instant::now() >= effective_deadline {
            service.admission.note_timeout(keys.request_model(), now_ms);
            return Err(busy_timeout(
                providers,
                tried.len(),
                wait_started.elapsed(),
                wait_seconds,
                &budget,
                last_busy_detail.as_deref(),
            ));
        }
        let token = telemetry.cancel_token();
        tokio::select! {
            biased;
            _ = async { match token { Some(token) => token.cancelled().await, None => std::future::pending().await } } => {
                return Err(cancellation::cancelled_error());
            }
            _ = tokio::time::sleep_until(effective_deadline) => {
                let timeout_now = crate::server::logging::now_ms();
                service.admission.note_timeout(keys.request_model(), timeout_now);
                return Err(busy_timeout(
                    providers,
                    tried.len(),
                    wait_started.elapsed(),
                    wait_seconds,
                    &budget,
                    last_busy_detail.as_deref(),
                ));
            }
            _ = &mut wake => {},
            _ = tokio::time::sleep(Duration::from_millis(100)) => {},
        }
        excluded.clear();
        excluded.extend_from_slice(tried);
    }
}

fn busy_timeout(
    providers: &[&str],
    tried_count: usize,
    waited: Duration,
    wait_seconds: u64,
    budget: &AdaptiveWaitBudget,
    detail: Option<&str>,
) -> GatewayError {
    let detail_suffix = detail
        .filter(|d| !d.is_empty())
        .map(|d| format!(" 诊断={d}"))
        .unwrap_or_default();
    let adaptive_suffix = match budget.fast_overflow_reason {
        Some(reason) => format!(
            " 自适应快溢={}ms(原因={reason},排队深度={},可用槽位={})",
            budget.budget_ms,
            budget.active_waiters,
            budget
                .avail_slots_hint
                .map(|s| s.to_string())
                .unwrap_or_else(|| "未知".to_string()),
        ),
        None => String::new(),
    };
    crate::server::logging::log_with_level(
        "[Upstream]",
        &format!(
            "⚠️ 路由内可用账号均忙，排队超时 (503 account_busy): 提供商=[{}] 已尝试排除={} 等待={}ms 上限={}s{}{}",
            providers.join(","),
            tried_count,
            waited.as_millis(),
            wait_seconds,
            adaptive_suffix,
            detail_suffix,
        ),
        "warn",
    );
    busy()
}

fn busy() -> GatewayError {
    GatewayError::with_status(503, "当前路由内的账号均忙，排队等待超时，请稍后重试")
        .with_code("account_busy")
        .with_reason("account_busy")
        .with_retry_after_seconds(1)
}

pub(super) fn all_busy(
    accounts: &[Value],
    counts: &std::collections::HashMap<String, usize>,
    tried: &[String],
) -> bool {
    let mut found = false;
    for account in accounts {
        let Some(id) = crate::server::core::routing::account_id(account) else {
            continue;
        };
        if account["enabled"] == false
            || account["hasCredentials"] == false
            || tried.contains(&crate::server::core::routing_groups::attempt_key(account))
        {
            continue;
        }
        let limit = crate::server::core::routing::max_concurrent_of(account);
        if limit == 0 || counts.get(id).copied().unwrap_or(0) < limit as usize {
            return false;
        }
        found = true;
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adaptive_wait_keeps_full_budget_on_low_depth_micro_burst_and_tightens_under_saturation() {
        // 54-slot pool (e.g. kimi-k3.1-pro raccoon): soft_q = 6, hard_q = 13, extreme_q = 27.
        let micro = compute_adaptive_wait_budget(10, false, false, 2, Some(54), 0);
        assert_eq!(micro.budget_ms, 10_000);
        assert_eq!(micro.fast_overflow_reason, None);

        let building = compute_adaptive_wait_budget(10, false, false, 7, Some(54), 0);
        assert_eq!(building.budget_ms, FAST_OVERFLOW_BUILDING_MS);
        assert_eq!(building.fast_overflow_reason, Some("queue_building"));

        let saturated = compute_adaptive_wait_budget(10, false, false, 14, Some(54), 0);
        assert_eq!(saturated.budget_ms, FAST_OVERFLOW_SATURATED_MS);
        assert_eq!(saturated.fast_overflow_reason, Some("queue_saturated"));

        let extreme = compute_adaptive_wait_budget(10, false, false, 28, Some(54), 0);
        assert_eq!(extreme.budget_ms, FAST_OVERFLOW_EXTREME_MS);
        assert_eq!(extreme.fast_overflow_reason, Some("queue_extreme_backlog"));

        // Sustained recent saturation tightens even low-depth waves (active_waiters = 2).
        let sustained = compute_adaptive_wait_budget(10, false, false, 2, Some(54), 2);
        assert_eq!(sustained.budget_ms, FAST_OVERFLOW_SATURATED_MS);
        assert_eq!(sustained.fast_overflow_reason, Some("sustained_saturation"));

        // Pinned admin single-account test never fast-shrinks.
        let pinned = compute_adaptive_wait_budget(10, true, false, 30, Some(54), 5);
        assert_eq!(pinned.budget_ms, 10_000);
        assert_eq!(pinned.fast_overflow_reason, None);

        // Retry attempt caps at 2s even when queue is shallow.
        let retry = compute_adaptive_wait_budget(10, false, true, 1, Some(54), 0);
        assert_eq!(retry.budget_ms, FAST_OVERFLOW_RETRY_MS);
        assert_eq!(retry.fast_overflow_reason, Some("retry_attempt"));

        // Never exceeds a small configured ceiling (e.g. 1s).
        let small_cfg = compute_adaptive_wait_budget(1, false, false, 10, Some(54), 0);
        assert_eq!(small_cfg.budget_ms, 1_000);
    }

    #[test]
    fn admission_tracker_raii_guard_and_recovery_relax_cleanly() {
        let tracker = Arc::new(AdmissionPressureTracker::new());
        assert!(!tracker.has_pressure());

        tracker.note_busy_capacity("kimi-k3.1-pro", 54, 1_000);
        let g1 = tracker.enter_waiter("kimi-k3.1-pro", 1_000);
        let g2 = tracker.enter_waiter("KIMI-K3.1-PRO", 1_000);
        assert!(tracker.has_pressure());

        tracker.note_timeout("kimi-k3.1-pro", 2_000);
        tracker.note_timeout("kimi-k3.1-pro", 2_100);
        let b = tracker.effective_wait_budget("kimi-k3.1-pro", 10, false, false, 3_000);
        assert_eq!(b.active_waiters, 2);
        assert_eq!(b.budget_ms, FAST_OVERFLOW_SATURATED_MS);
        assert_eq!(b.fast_overflow_reason, Some("sustained_saturation"));

        // Dropping waiters and admitting requests clears pressure cleanly.
        drop(g1);
        drop(g2);
        tracker.note_admitted("kimi-k3.1-pro", false, 4_000);
        assert!(!tracker.has_pressure());
        let b_after = tracker.effective_wait_budget("kimi-k3.1-pro", 10, false, false, 4_000);
        assert_eq!(b_after.budget_ms, 10_000);
        assert_eq!(b_after.fast_overflow_reason, None);
    }

    #[test]
    fn saturated_pool_fast_overflows_under_backlog_instead_of_stalling_full_10s() {
        crate::test_support::isolated(
            concat!(
                module_path!(),
                "::saturated_pool_fast_overflows_under_backlog_instead_of_stalling_full_10s"
            ),
            || {
                use crate::server::core::account_store::store_view::TestVisibleProvidersGuard;
                use crate::server::core::account_store::AccountStore;
                use crate::server::core::auth::AuthService;
                use crate::server::core::routing;
                use crate::server::core::upstream::route_context::RequestRouting;
                use crate::server::core::upstream::UpstreamService;
                use crate::server::db::Db;

                let _vis = TestVisibleProvidersGuard::allow(&["raccoon"]);
                let dir = tempfile::tempdir().unwrap();
                let db = Db::open(&dir.path().join("admission-fast-overflow.db")).unwrap();
                let store = AccountStore::with_db(Some(db));
                let rc_id = store
                    .plugin_upsert_account(
                        "rc-only",
                        "raccoon",
                        "rc-only",
                        &json!({ "uid": "rc-only", "accessToken": "at-rc" }),
                        &json!({}),
                        false,
                    )
                    .unwrap()["id"]
                    .as_str()
                    .unwrap()
                    .to_string();
                store
                    .update_account(&rc_id, &json!({ "enabled": true, "maxConcurrent": 1 }))
                    .unwrap();

                let service =
                    UpstreamService::new(store.clone(), AuthService::for_store(store.clone()));
                let model = "kimi-k3.1-pro";
                let routing_cfg =
                    RequestRouting::capture_request(model, &service.store, &json!({}), None, true)
                        .unwrap();
                let keys = routing::CooldownKeys::new(model);

                // Occupy the sole concurrency slot on rc-only so every subsequent request hits AllBusy.
                let (_picked, _held_lease) = super::super::scheduler_bridge::try_select_fast(
                    &service,
                    &["raccoon"],
                    &keys,
                    &[],
                    None,
                    "holder",
                    &routing_cfg,
                )
                .unwrap()
                .unwrap();

                let rt = crate::test_support::runtime();
                let elapsed = rt.block_on(async {
                    let started = Instant::now();
                    // Launch 6 concurrent waiters (cap=1 -> hard_q=5 -> 1.5s fast-overflow vs 10s default).
                    let mut handles = Vec::new();
                    for idx in 0..6 {
                        let svc = service.clone();
                        let rcfg = routing_cfg.clone();
                        handles.push(tokio::spawn(async move {
                            let k = routing::CooldownKeys::new(model);
                            svc.admission_select_for_test(
                                &["raccoon"],
                                &k,
                                &[],
                                None,
                                &format!("waiter-{idx}"),
                                &rcfg,
                            )
                            .await
                        }));
                    }
                    for h in handles {
                        let err = h
                            .await
                            .unwrap()
                            .err()
                            .expect("saturated pool must reject waiters with 503 account_busy");
                        assert_eq!(err.status_code, 503);
                        assert_eq!(err.code.as_deref(), Some("account_busy"));
                        assert_eq!(err.retry_after_secs, Some(1));
                    }
                    started.elapsed()
                });

                assert!(
                    elapsed < Duration::from_millis(4_000),
                    "backlog fast-overflow must return in ~1.5s instead of 10s, took {}ms",
                    elapsed.as_millis()
                );

                // Verify all RAII WaiterGuards cleaned up (activeWaiters == 0) while timeout streak recorded.
                let pressure = service
                    .admission
                    .probe_json(crate::server::logging::now_ms());
                let row = pressure
                    .iter()
                    .find(|v| v["model"].as_str() == Some(model))
                    .expect("probe must surface recent saturation streak");
                assert_eq!(row["activeWaiters"].as_u64(), Some(0));
                assert!(row["recentTimeoutStreak"].as_u64().unwrap_or(0) >= 1);
            },
        );
    }
}
