//! Bridge connecting `agent2api-server` (`UpstreamService` / `AccountStore` / `RequestTelemetry`)
//! to the standalone `llm-pool-scheduler` crate, plus single-flight per-account token refresh locks.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use llm_pool_scheduler::{
    AttemptFeedback, AttemptFeedbackKind, ChannelHealthConfig, ConcurrencyLease, HostAction,
    HysteresisLoadBalancePolicy, NodeDescriptor, ProviderRouteSpec, QuotaBand,
    QuotaHysteresisConfig, RejectReason, ScheduleRequest, Scheduler, SchedulerConfig,
};
use serde_json::{json, Value};

use crate::server::core::account_store::AccountStore;
use crate::server::core::limiter;
use crate::server::core::providers::readiness;
use crate::server::core::routing;
use crate::server::errors::{self, GatewayError};
use crate::server::logging;

use super::route_context::RequestRouting;
use super::{rotate, RouteTarget, UpstreamService};

const BALANCE_RESYNC_INTERVAL_MS: i64 = 10_000;

/// Global registry of active `GatewayScheduler` instances (typically 1 in production) so
/// background balance updates (`limiter::sources::note`) immediately advance 4-band quota hysteresis.
fn active_schedulers() -> &'static Mutex<Vec<Weak<GatewayScheduler>>> {
    static LIST: OnceLock<Mutex<Vec<Weak<GatewayScheduler>>>> = OnceLock::new();
    LIST.get_or_init(Mutex::default)
}

pub(crate) fn notify_global_quota_update(account_id: &str, remaining: Option<f64>, unlimited: bool) {
    let Some(rem) = (if unlimited { Some(1_000_000.0) } else { remaining }) else {
        return;
    };
    let live: Vec<Arc<GatewayScheduler>> = {
        let Ok(mut list) = active_schedulers().lock() else {
            return;
        };
        let mut out = Vec::with_capacity(list.len());
        list.retain(|weak| {
            let Some(sched) = weak.upgrade() else {
                return false;
            };
            out.push(sched);
            true
        });
        out
    };
    let now_ms = logging::now_ms();
    for sched in live {
        let acc = sched
            .latest_snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .and_then(|snap| snap.by_id.get(account_id).cloned());
        let effective_rem = if acc
            .as_deref()
            .is_some_and(|a| limiter::evaluate::blocked_single_detail(a, "", now_ms).is_some())
        {
            0.0
        } else {
            rem
        };
        sched.inner.update_quota(account_id, effective_rem, None);
    }
}

pub(crate) fn notify_global_cooldown_cleared(account_id: &str, model: Option<&str>) {
    if account_id.is_empty() {
        return;
    }
    let Ok(mut list) = active_schedulers().lock() else {
        return;
    };
    list.retain(|weak| {
        let Some(sched) = weak.upgrade() else {
            return false;
        };
        sched.inner.clear_cooldown(account_id, model);
        true
    });
}

pub(crate) fn notify_global_provider_cooldown_cleared(provider: &str) {
    if provider.is_empty() {
        return;
    }
    let Ok(mut list) = active_schedulers().lock() else {
        return;
    };
    list.retain(|weak| {
        let Some(sched) = weak.upgrade() else {
            return false;
        };
        sched.inner.clear_provider_cooldowns(provider);
        true
    });
}

/// Per-account single-flight async mutex preventing concurrent token refreshes from burning single-use refresh tokens.
pub(crate) async fn acquire_refresh_guard(account_id: &str) -> Option<tokio::sync::OwnedMutexGuard<()>> {
    if account_id.is_empty() {
        return None;
    }
    static LOCKS: OnceLock<Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>> = OnceLock::new();
    let arc_mutex = {
        let mut map = LOCKS
            .get_or_init(Mutex::default)
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = map.get(account_id).and_then(Weak::upgrade) {
            existing
        } else {
            if map.len() >= 2048 {
                map.retain(|_, v| v.strong_count() > 0);
            }
            let created = Arc::new(tokio::sync::Mutex::new(()));
            map.insert(account_id.to_string(), Arc::downgrade(&created));
            created
        }
    };
    tokio::time::timeout(Duration::from_secs(15), arc_mutex.lock_owned())
        .await
        .ok()
}

/// Host wrapper around [`llm_pool_scheduler::Scheduler`] maintaining incremental sync watermarks.
pub(crate) struct GatewayScheduler {
    pub(crate) inner: Scheduler<HysteresisLoadBalancePolicy>,
    synced_account_rev: AtomicU64,
    synced_catalog_gen: AtomicU64,
    last_sync_ms: AtomicI64,
    sync_lock: Mutex<()>,
    latest_snapshot: Mutex<Option<Arc<crate::server::core::account_store::RoutingSnapshot>>>,
}

/// Channel-health config with env overrides for the relaxed rescue-leg
/// half-open probe (defaults: loomy/deepseek-v4.1-flash, 90s backoff cap,
/// 1 success closes regardless of TTFT). Setting
/// AGENT2API_CHANNEL_PROBE_RELAXED_PROVIDER="" disables the relaxation.
fn channel_health_config_from_env() -> ChannelHealthConfig {
    let mut cfg = ChannelHealthConfig::default();
    if let Ok(v) = std::env::var("AGENT2API_CHANNEL_PROBE_RELAXED_PROVIDER") {
        cfg.relaxed_probe_provider = v.trim().to_string();
    }
    if let Ok(v) = std::env::var("AGENT2API_CHANNEL_PROBE_RELAXED_MODEL") {
        cfg.relaxed_probe_model = v.trim().to_string();
    }
    if let Ok(v) = std::env::var("AGENT2API_CHANNEL_PROBE_RELAXED_OPEN_MAX_MS") {
        if let Ok(n) = v.trim().parse::<i64>() {
            cfg.relaxed_probe_open_max_ms = n;
        }
    }
    if let Ok(v) = std::env::var("AGENT2API_CHANNEL_PROBE_RELAXED_CLOSE_SUCCESSES") {
        if let Ok(n) = v.trim().parse::<u32>() {
            cfg.relaxed_probe_close_successes = n;
        }
    }
    if let Ok(v) = std::env::var("AGENT2API_CHANNEL_PROBE_RELAXED_FAST_TTFT_MS") {
        if let Ok(n) = v.trim().parse::<u64>() {
            cfg.relaxed_probe_fast_ttft_ms = n;
        }
    }
    cfg
}

impl GatewayScheduler {
    pub(crate) fn new_registered() -> Arc<Self> {
        let inst = Arc::new(Self {
            inner: Scheduler::new(
                HysteresisLoadBalancePolicy::default(),
                SchedulerConfig {
                    channel_health: channel_health_config_from_env(),
                    ..SchedulerConfig::default()
                },
            ),
            synced_account_rev: AtomicU64::new(u64::MAX),
            synced_catalog_gen: AtomicU64::new(u64::MAX),
            last_sync_ms: AtomicI64::new(0),
            sync_lock: Mutex::new(()),
            latest_snapshot: Mutex::new(None),
        });
        if let Ok(mut list) = active_schedulers().lock() {
            list.retain(|w| w.strong_count() > 0);
            list.push(Arc::downgrade(&inst));
        }
        inst
    }

    /// Ensures the compact slot arena reflects the latest `AccountStore` revision without per-request scanning.
    pub(crate) fn ensure_synced(&self, store: &AccountStore, now_ms: i64) {
        let rev = store.account_revision_hint();
        let gen = crate::server::core::providers::catalog::generation();
        let last_ms = self.last_sync_ms.load(Ordering::Acquire);
        if self.synced_account_rev.load(Ordering::Acquire) == rev
            && self.synced_catalog_gen.load(Ordering::Acquire) == gen
            && now_ms.saturating_sub(last_ms) < BALANCE_RESYNC_INTERVAL_MS
        {
            return;
        }
        let Ok(_guard) = self.sync_lock.try_lock() else {
            // Another worker is syncing right now; serve immediately from the live arena if already populated.
            if self.last_sync_ms.load(Ordering::Acquire) > 0 {
                return;
            }
            let _blocking_guard = self.sync_lock.lock().unwrap_or_else(|e| e.into_inner());
            self.rebuild_descriptors(store, rev, gen, now_ms);
            return;
        };
        self.rebuild_descriptors(store, rev, gen, now_ms);
    }

    fn rebuild_descriptors(&self, store: &AccountStore, rev: u64, gen: u64, now_ms: i64) {
        let snapshot = store.routing_snapshot();
        *self
            .latest_snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(Arc::clone(&snapshot));
        let balance_facts = limiter::sources::snapshot_arcs();
        let usage_records_map = crate::server::core::usage_records::cached_snapshot();
        let empty_counts = limiter::counter::Facts::new();
        let mut lazy_counts: Option<limiter::counter::Facts> = None;

        // Derive provider priority tiers in O(N) without cloning JSON Values, matching `account_order::manual_groups`:
        // each provider's queue position is determined by the minimum `(priority, addedAt)` among its accounts.
        let mut visible_cache: HashMap<&str, bool> = HashMap::new();
        let mut provider_min_key: HashMap<&str, (i64, i64)> = HashMap::new();
        for acc in &snapshot.accounts {
            let provider = routing::provider_of(acc);
            let visible = *visible_cache
                .entry(provider)
                .or_insert_with(|| crate::server::core::account_store::store_view::account_visible(provider));
            if !visible {
                continue;
            }
            let prio = acc.get("priority").and_then(Value::as_i64).unwrap_or(i64::MAX);
            let added = acc.get("addedAt").and_then(Value::as_i64).unwrap_or(0);
            let key = (prio, added);
            provider_min_key
                .entry(provider)
                .and_modify(|cur| {
                    if key < *cur {
                        *cur = key;
                    }
                })
                .or_insert(key);
        }
        let mut ordered_providers: Vec<(&str, (i64, i64))> = provider_min_key.into_iter().collect();
        ordered_providers.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(b.0)));
        let provider_rank: HashMap<&str, i32> = ordered_providers
            .into_iter()
            .enumerate()
            .map(|(idx, (prov, _))| (prov, idx as i32))
            .collect();

        let mut descriptors = Vec::with_capacity(snapshot.accounts.len());
        let mut restore_apig_ids: Vec<String> = Vec::new();
        let mut model_cooldowns_seed: Vec<(String, String, i64)> = Vec::new();
        for acc in &snapshot.accounts {
            let Some(id) = routing::account_id(acc) else {
                continue;
            };
            let provider = routing::provider_of(acc);
            if !visible_cache.get(provider).copied().unwrap_or(false) {
                continue;
            }
            let enabled = acc.get("enabled").and_then(Value::as_bool) != Some(false);
            let usage_dead = usage_records_map
                .get(id)
                .is_some_and(|record| usage_record_is_dead(record));
            let raw_needs_relogin = acc.get("needsRelogin").and_then(Value::as_bool) == Some(true);
            let is_wrong_apig = raw_needs_relogin
                && acc
                    .get("needsReloginReason")
                    .and_then(Value::as_str)
                    .is_some_and(|r| {
                        r.contains("自动摘除坏号")
                            && (r.contains("APIG.1009")
                                || r.contains("\"code\":1009")
                                || r.contains("\"credentialScope\":\"model\""))
                    });
            if is_wrong_apig {
                restore_apig_ids.push(id.to_string());
            }
            let has_creds = acc.get("hasCredentials").and_then(Value::as_bool) != Some(false)
                && (!raw_needs_relogin || is_wrong_apig)
                && !usage_dead;
            let max_concurrent = routing::max_concurrent_of(acc).min(u32::MAX as u64) as u32;
            let upstream_cooldown = acc
                .get("upstreamCooldownUntil")
                .and_then(json_reset_at_ms)
                .unwrap_or(0);
            let account_policy_cooldown = acc
                .pointer("/routingCooldowns/@account/resetAt")
                .and_then(json_reset_at_ms)
                .unwrap_or(0);
            let cooldown_until_ms = upstream_cooldown.max(account_policy_cooldown);
            if enabled && has_creds {
                if let Some(rate_limits) = acc.get("rateLimits").and_then(Value::as_object) {
                    for (model_key, entry) in rate_limits {
                        if let Some(reset_at) = entry.get("resetAt").and_then(json_reset_at_ms) {
                            if reset_at > now_ms {
                                model_cooldowns_seed.push((id.to_string(), model_key.clone(), reset_at));
                            }
                        }
                    }
                }
                if let Some(routing_cds) = acc.get("routingCooldowns").and_then(Value::as_object) {
                    for (key, entry) in routing_cds {
                        if key == "@account" {
                            continue;
                        }
                        if let Some(reset_at) = entry.get("resetAt").and_then(json_reset_at_ms) {
                            if reset_at > now_ms {
                                model_cooldowns_seed.push((id.to_string(), key.clone(), reset_at));
                            }
                        }
                    }
                }
            }
            let proxy_acc = snapshot
                .public_by_id
                .get(id)
                .map(Arc::as_ref)
                .unwrap_or(acc);
            let proxy_group = extract_proxy_group(proxy_acc);
            let priority_tier = provider_rank.get(provider).copied().unwrap_or(0);

            let (mut rem_quota, total_quota, quota_cfg) = extract_quota_params(provider, id, acc, &balance_facts);
            if enabled
                && has_creds
                && limiter::evaluate::blocked_with_lazy_counts(
                    acc,
                    "",
                    &balance_facts,
                    &empty_counts,
                    &mut lazy_counts,
                    now_ms,
                )
            {
                rem_quota = Some(0.0);
            }

            descriptors.push(NodeDescriptor {
                id: id.to_string(),
                provider: provider.to_string(),
                proxy_group,
                priority_tier,
                max_concurrent,
                enabled,
                has_credentials: has_creds,
                cooldown_until_ms,
                quota_config: quota_cfg,
                initial_remaining_quota: rem_quota,
                initial_total_quota: total_quota,
            });
        }

        self.inner.sync_nodes(&descriptors, now_ms);
        if !model_cooldowns_seed.is_empty() {
            self.inner.seed_model_cooldowns(&model_cooldowns_seed, now_ms);
        }
        if !restore_apig_ids.is_empty() {
            let mut restored = 0usize;
            for aid in &restore_apig_ids {
                if store.set_needs_relogin(aid, None) {
                    restored += 1;
                }
            }
            if restored > 0 {
                logging::log_with_level(
                    "[Scheduler]",
                    &format!("✅ 已自动恢复 {restored} 个被 APIG.1009 模型级错误误隔离的账号"),
                    "info",
                );
            }
        }
        self.synced_account_rev.store(rev, Ordering::Release);
        self.synced_catalog_gen.store(gen, Ordering::Release);
        self.last_sync_ms.store(now_ms, Ordering::Release);
    }
}

fn json_reset_at_ms(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_f64().filter(|v| v.is_finite()).map(|v| v as i64))
}

fn extract_proxy_group(acc: &Value) -> String {
    crate::server::core::governance::pool_tiers::extract_proxy_group(acc)
}

fn extract_quota_params(
    provider: &str,
    id: &str,
    account: &Value,
    facts: &limiter::sources::ArcFacts,
) -> (Option<f64>, Option<f64>, Option<QuotaHysteresisConfig>) {
    let ref_full = match provider {
        "loomy" => Some(200.0),
        "workbuddy" | "workbuddy-intl" => Some(500.0),
        "codearts" => Some(100.0),
        "officeace" => Some(30.0),
        "raccoon" => Some(200.0),
        "trae" => Some(600.0),
        "minimax-code" | "minimax-code-global" => Some(400.0),
        "autoclaw" | "autoclaw-intl" => Some(500.0),
        _ => None,
    };
    let cfg = ref_full.map(|reference_full_credits| QuotaHysteresisConfig {
        reference_full_credits: Some(reference_full_credits),
        ..QuotaHysteresisConfig::default()
    });
    let Some(sf) = facts
        .get(id)
        .map(Arc::as_ref)
        .filter(|f| limiter::sources::current_for(account, f))
    else {
        return (None, None, cfg);
    };
    if sf.unlimited {
        return (Some(1.0), Some(1.0), cfg);
    }
    if let Some(rem) = sf.remaining.filter(|r| r.is_finite() && *r > 0.0) {
        let matched_total = sf.sources.iter().find_map(|s| {
            s.total
                .filter(|t| t.is_finite() && *t > 0.0 && s.remaining.is_some_and(|sr| (sr - rem).abs() < 1e-6))
        });
        let capped_total = matched_total.map(|t| ref_full.map_or(t, |rf| t.min(rf)));
        return (Some(rem), capped_total, cfg);
    }
    if let Some(primary) = sf.sources.first() {
        if let Some(pct) = primary.remaining_percent.filter(|p| p.is_finite()) {
            return (Some((pct / 100.0).clamp(0.0, 1.0)), Some(1.0), cfg);
        }
        if let (Some(rem), Some(limit)) = (primary.remaining, primary.total) {
            if limit > 0.0 {
                return (Some(rem), Some(limit), cfg);
            }
        }
    }
    (sf.remaining, None, cfg)
}

/// Fast-path $O(1)$ / $O(k)$ account selection backed by `llm-pool-scheduler`.
///
/// Returns `Some(Result<(RouteTarget, Option<ConcurrencyLease>), GatewayError>)` when handled,
/// or `None` to delegate complex virtual routing-group / special test cases to legacy `select_target_account_sync`.
pub(super) fn try_select_fast(
    service: &UpstreamService,
    providers: &[&str],
    keys: &routing::CooldownKeys<'_>,
    tried_ids: &[String],
    pinned: Option<&str>,
    conv_key: &str,
    request_routing: &RequestRouting,
) -> Option<Result<(RouteTarget, Option<ConcurrencyLease>), GatewayError>> {
    try_select_fast_inner(
        service,
        providers,
        keys,
        tried_ids,
        pinned,
        conv_key,
        request_routing,
        true,
    )
}

/// Failover peek on the fast scheduler path without mutating sticky bindings, probe quotas, or proxy cursors.
///
/// Returns:
/// - `Some(Some(account))` when another routable candidate exists;
/// - `Some(None)` when the scheduler explicitly confirms no candidate can serve now;
/// - `None` to delegate virtual routing-group / special cases to legacy `pick_next_account`.
pub(super) fn try_peek_next_fast(
    service: &UpstreamService,
    providers: &[&str],
    keys: &routing::CooldownKeys<'_>,
    tried_ids: &[String],
    pinned: Option<&str>,
    request_routing: &RequestRouting,
) -> Option<Option<Value>> {
    match try_select_fast_inner(
        service,
        providers,
        keys,
        tried_ids,
        pinned,
        "",
        request_routing,
        false,
    )? {
        Ok((target, lease)) => {
            drop(lease);
            Some(target.account)
        }
        Err(_) => Some(None),
    }
}

fn try_select_fast_inner(
    service: &UpstreamService,
    providers: &[&str],
    keys: &routing::CooldownKeys<'_>,
    tried_ids: &[String],
    pinned: Option<&str>,
    conv_key: &str,
    request_routing: &RequestRouting,
    commit_probe: bool,
) -> Option<Result<(RouteTarget, Option<ConcurrencyLease>), GatewayError>> {
    // Virtual routing groups or pinned admin tests keep exact legacy projection/diagnostic behavior.
    if request_routing.group.is_some()
        || pinned.is_some()
        || request_routing.strict_vision
        || request_routing.requires_account()
    {
        return None;
    }

    let now = logging::now_ms();
    service.scheduler.ensure_synced(&service.store, now);
    let snapshot = service.store.routing_snapshot();

    // Filter providers by profile scope + local readiness gate (unless all providers are gated).
    // When a `channelRouting` rule matched, the rule's enabled channels already define the
    // authoritative provider scope (do not let a stale `RoutingProfile` silently strip them).
    let profile = request_routing.profile.as_deref();
    let has_channel_rule = request_routing.channel_rule.is_some();
    let scoped_providers: Vec<&str> = providers
        .iter()
        .copied()
        .filter(|p| snapshot.by_provider.get(*p).is_some_and(|list| !list.is_empty()))
        .filter(|p| has_channel_rule || profile.is_none_or(|prof| prof.includes_provider(p)))
        .collect();

    if scoped_providers.is_empty() {
        // Delegate empty-provider edge case (e.g. anonymous env-var token fallback or 503 message) to legacy handler
        return None;
    }

    let settings = request_routing.settings;
    let sticky_ttl_ms = routing::sticky_ttl_ms(settings.sticky);
    let sticky_provider = if !conv_key.is_empty() && sticky_ttl_ms > 0 && tried_ids.is_empty() {
        service
            .scheduler
            .inner
            .sticky_provider_for(conv_key, keys.request_model(), now)
    } else {
        None
    };

    let (body_capable, _) = super::payload::body_capable_providers(
        scoped_providers.clone(),
        request_routing.request_body_bytes,
    );

    // Body-size pre-filter + per-provider rolling share gate + sticky preservation.
    let (scoped_providers, share_blocked_provider, share_sticky_only_providers) =
        super::payload::filter_providers_with_body_and_share(
            service,
            keys.request_model(),
            scoped_providers,
            sticky_provider.as_deref(),
            request_routing.request_body_bytes,
            request_routing.payload_size_fallback,
            !tried_ids.is_empty(),
            now,
        );
    let starvation_fallbacks = service.governance.share_regulator.starvation_fallback_providers(
        keys.request_model(),
        &body_capable,
        &scoped_providers,
        &share_sticky_only_providers,
        now,
    );

    if scoped_providers.is_empty() {
        if !starvation_fallbacks.is_empty() {
            let fallback_result = try_select_fast_from_scoped(
                service,
                &snapshot,
                keys,
                tried_ids,
                conv_key,
                request_routing,
                commit_probe,
                now,
                sticky_ttl_ms,
                sticky_provider.as_deref(),
                starvation_fallbacks.clone(),
                None,
                Vec::new(),
            );
            if matches!(fallback_result, Some(Ok(_))) && commit_probe {
                service.governance.share_regulator.log_starvation_fallback(
                    keys.request_model(),
                    &starvation_fallbacks,
                    "no_alternative",
                    now,
                );
            }
            return fallback_result;
        }
        if let Some(blocked) = share_blocked_provider.as_deref() {
            return Some(Err(
                crate::server::core::governance::share_regulator::share_capped_error(
                    keys.request_model(),
                    blocked,
                ),
            ));
        }
        return None;
    }

    let first_result = try_select_fast_from_scoped(
        service,
        &snapshot,
        keys,
        tried_ids,
        conv_key,
        request_routing,
        commit_probe,
        now,
        sticky_ttl_ms,
        sticky_provider.as_deref(),
        scoped_providers,
        share_blocked_provider.as_deref(),
        share_sticky_only_providers,
    );
    if matches!(first_result, Some(Ok(_))) || starvation_fallbacks.is_empty() {
        return first_result;
    }

    // All non-capped alternatives failed to produce a routable account (e.g. daily cap,
    // cooldown, exhaustion, or concurrency saturation); fail-open to providers that
    // explicitly opted into `allowFallbackWhenStarved` so production traffic stays alive.
    let fallback_result = try_select_fast_from_scoped(
        service,
        &snapshot,
        keys,
        tried_ids,
        conv_key,
        request_routing,
        commit_probe,
        now,
        sticky_ttl_ms,
        sticky_provider.as_deref(),
        starvation_fallbacks.clone(),
        None,
        Vec::new(),
    );
    if matches!(fallback_result, Some(Ok(_))) {
        if commit_probe {
            let trigger = match &first_result {
                Some(Err(err)) => err.code.as_deref().unwrap_or("selection_error"),
                None => "no_candidate",
                Some(Ok(_)) => "ok",
            };
            service.governance.share_regulator.log_starvation_fallback(
                keys.request_model(),
                &starvation_fallbacks,
                trigger,
                now,
            );
        }
        return fallback_result;
    }
    if matches!(&fallback_result, Some(Err(err)) if err.code.as_deref() == Some("account_busy")) {
        return fallback_result;
    }
    first_result
}

#[allow(clippy::too_many_arguments)]
fn try_select_fast_from_scoped(
    service: &UpstreamService,
    snapshot: &crate::server::core::account_store::RoutingSnapshot,
    keys: &routing::CooldownKeys<'_>,
    tried_ids: &[String],
    conv_key: &str,
    request_routing: &RequestRouting,
    commit_probe: bool,
    now: i64,
    sticky_ttl_ms: i64,
    sticky_provider: Option<&str>,
    scoped_providers: Vec<&str>,
    share_blocked_provider: Option<&str>,
    share_sticky_only_providers: Vec<String>,
) -> Option<Result<(RouteTarget, Option<ConcurrencyLease>), GatewayError>> {
    let ungated: Vec<&str> = scoped_providers
        .iter()
        .copied()
        .filter(|p| !readiness::gated(p))
        .collect();
    let active_providers = if ungated.is_empty() {
        scoped_providers
    } else {
        ungated
    };

    let (active_providers, restriction_sticky_only) =
        service.governance.apply_restriction_provider_gate(
            active_providers,
            sticky_provider,
            |p| {
                service
                    .scheduler
                    .inner
                    .channel_health()
                    .is_open_or_half_open(p, keys.request_model(), now)
            },
            now,
        );

    let (daily_hard, daily_soft) = service
        .governance
        .partition_daily_cap_for_providers(snapshot, &active_providers, now);
    let mut daily_all = daily_hard.clone();
    daily_all.extend(daily_soft.iter().cloned());

    let (raccoon_hard, raccoon_soft) = service
        .governance
        .partition_restriction_account_ids(snapshot, &active_providers, now);

    // Match legacy `rotate.rs` scoping: exclude daily-capped, hard-restricted, and per-model
    // excluded accounts from `SleepShift` / `UsageRhythm` eligible denominators (alongside the
    // globally unroutable limiter/dead/cooldown set merged inside `GovernanceEngine`).
    let mut gov_base_excluded = daily_all.clone();
    gov_base_excluded.extend(raccoon_hard.iter().cloned());
    if let Some(model_excluded) = request_routing.excluded_set.as_deref() {
        gov_base_excluded.extend(model_excluded.iter().cloned());
    }

    let (sleep_hard, sleep_soft) = service.governance.partition_sleep_for_providers(
        snapshot,
        &active_providers,
        &gov_base_excluded,
        now,
    );
    let (rhythm_hard, rhythm_soft) = if service.governance.is_rhythm_active(now) {
        let mut rhythm_base = gov_base_excluded;
        rhythm_base.extend(sleep_hard.iter().cloned());
        rhythm_base.extend(sleep_soft.iter().cloned());
        service.governance.partition_rhythm_for_providers(
            snapshot,
            &active_providers,
            &rhythm_base,
            now,
        )
    } else {
        (
            std::collections::HashSet::new(),
            std::collections::HashSet::new(),
        )
    };
    let rate_capped = service
        .governance
        .rate_capped_account_ids_for_providers(snapshot, &active_providers, now);
    let pool_plan = service.governance.resolve_pool_plan(
        snapshot,
        &active_providers,
        request_routing.account_pool.as_deref(),
        now,
    );

    let merged_base_excluded: Option<HashSet<String>> = if daily_hard.is_empty()
        && sleep_hard.is_empty()
        && rhythm_hard.is_empty()
        && raccoon_hard.is_empty()
        && rate_capped.is_empty()
    {
        None
    } else {
        let mut merged = request_routing
            .excluded_set
            .as_deref()
            .cloned()
            .unwrap_or_default();
        merged.extend(daily_hard.iter().cloned());
        merged.extend(sleep_hard.iter().cloned());
        merged.extend(rhythm_hard.iter().cloned());
        merged.extend(raccoon_hard.iter().cloned());
        merged.extend(rate_capped.iter().cloned());
        Some(merged)
    };
    let base_route_excluded = merged_base_excluded
        .as_ref()
        .or(request_routing.excluded_set.as_deref());

    let mut sticky_only_providers = share_sticky_only_providers;
    if let Some(prov) = restriction_sticky_only {
        sticky_only_providers.push(prov);
    }
    let base_soft_drain: Option<HashSet<String>> = if daily_soft.is_empty()
        && sleep_soft.is_empty()
        && rhythm_soft.is_empty()
        && raccoon_soft.is_empty()
        && sticky_only_providers.is_empty()
    {
        None
    } else {
        let mut soft = HashSet::new();
        soft.extend(daily_soft.iter().cloned());
        soft.extend(sleep_soft.iter().cloned());
        soft.extend(rhythm_soft.iter().cloned());
        soft.extend(raccoon_soft.iter().cloned());
        for provider in &sticky_only_providers {
            if let Some(list) = snapshot.by_provider.get(provider.as_str()) {
                for acc in list {
                    if let Some(id) = routing::account_id(acc) {
                        soft.insert(id.to_string());
                    }
                }
            }
        }
        Some(soft)
    };

    let primary_excluded_owned = union_optional_sets(
        base_route_excluded,
        (!pool_plan.primary_excluded.is_empty()).then_some(&pool_plan.primary_excluded),
    );
    let primary_route_excluded = primary_excluded_owned.as_ref().or(base_route_excluded);

    let primary_soft_owned = union_optional_sets(
        base_soft_drain.as_ref(),
        (!pool_plan.primary_soft_drain.is_empty()).then_some(&pool_plan.primary_soft_drain),
    );
    let primary_soft_drain = primary_soft_owned.as_ref().or(base_soft_drain.as_ref());

    // Build per-request `(provider, priority_tier, weight)` directives so `llm-pool-scheduler`
    // honors either:
    //   1) matched `channelRouting` rule (priority tier waterfall + intra-tier Smooth WRR), or
    //   2) per-model `RoutingProfile.providers` ordering (fixes per-model priority being ignored
    //      by static global `NodeDescriptor.priority_tier`).
    // Global inherited routes (`channel_rule.is_none() && scope.is_empty()`) pass `None` and keep
    // exact global `provider_rank` ordering.
    let route_specs: Option<Vec<ProviderRouteSpec<'_>>> =
        if let Some(rule) = request_routing.channel_rule.as_deref() {
            let specs: Vec<ProviderRouteSpec<'_>> = active_providers
                .iter()
                .filter_map(|&prov| {
                    let ch = rule.channel_for(prov)?;
                    Some(ProviderRouteSpec {
                        provider: prov,
                        priority_tier: ch.priority,
                        weight: ch.weight,
                        ignore_low_cache: ch.ignore_low_cache,
                    })
                })
                .collect();
            (!specs.is_empty()).then_some(specs)
        } else if !request_routing.scope.is_empty() {
            Some(
                active_providers
                    .iter()
                    .enumerate()
                    .map(|(idx, &prov)| ProviderRouteSpec {
                        provider: prov,
                        priority_tier: idx as i32,
                        weight: 100,
                        ignore_low_cache: false,
                    })
                    .collect(),
            )
        } else {
            None
        };

    let primary_outcome = run_schedule_pass(
        service,
        snapshot,
        &active_providers,
        keys,
        tried_ids,
        conv_key,
        sticky_ttl_ms,
        request_routing,
        route_specs.as_deref(),
        primary_route_excluded,
        primary_soft_drain,
        commit_probe,
        now,
        pool_plan.active.then_some(pool_plan.requested_pool.as_str()),
        false,
        None,
    );

    if let SchedulePassOutcome::Selected(target, lease) = primary_outcome {
        return Some(Ok((target, lease)));
    }

    // Primary pass failed: if sub-pool overflow is permitted (e.g. `premium` saturated/empty -> `standard`),
    // run overflow pass with sticky lookup/binding disabled so the next turn returns to the primary pool.
    let mut final_outcome = primary_outcome;
    if pool_plan.active && pool_plan.overflow_enabled {
        let trigger = match &final_outcome {
            SchedulePassOutcome::Rejected(RejectReason::AllBusy, _) => Some("all_busy"),
            SchedulePassOutcome::Rejected(RejectReason::AllSoftDrained, _) => {
                Some("all_soft_drained")
            }
            SchedulePassOutcome::Rejected(RejectReason::AllCoolingDown { .. }, _) => {
                Some("all_cooling_down")
            }
            SchedulePassOutcome::Rejected(RejectReason::AllQuotaExhausted, _) => {
                Some("quota_exhausted")
            }
            SchedulePassOutcome::Rejected(
                RejectReason::EmptyScope | RejectReason::AllDisabledOrQuarantined,
                _,
            ) => Some("empty_scope"),
            SchedulePassOutcome::ExhaustedLoop => Some("candidates_exhausted"),
            SchedulePassOutcome::Rejected(RejectReason::PinnedMismatch, _)
            | SchedulePassOutcome::Selected(_, _) => None,
        };
        if let Some(overflow_reason) = trigger {
            let overflow_passes = [
                pool_plan.overflow_preferred_excluded.as_ref(),
                pool_plan.overflow_fallback_excluded.as_ref(),
            ];
            let mut overflow_busy: Option<SchedulePassOutcome> = None;
            for extra_excl in overflow_passes.into_iter().flatten() {
                let ov_excl_owned = union_optional_sets(base_route_excluded, Some(extra_excl));
                let ov_excl = ov_excl_owned.as_ref().or(base_route_excluded);
                let ov_outcome = run_schedule_pass(
                    service,
                    snapshot,
                    &active_providers,
                    keys,
                    tried_ids,
                    "",
                    0,
                    request_routing,
                    route_specs.as_deref(),
                    ov_excl,
                    base_soft_drain.as_ref(),
                    commit_probe,
                    now,
                    Some(pool_plan.requested_pool.as_str()),
                    true,
                    Some(overflow_reason),
                );
                match ov_outcome {
                    SchedulePassOutcome::Selected(mut target, lease) => {
                        target.pool_overflow = true;
                        if commit_probe {
                            service.governance.note_pool_overflow(
                                &target.provider,
                                &pool_plan.requested_pool,
                                overflow_reason,
                                now,
                            );
                        }
                        return Some(Ok((target, lease)));
                    }
                    SchedulePassOutcome::Rejected(RejectReason::AllBusy, n) => {
                        overflow_busy = Some(SchedulePassOutcome::Rejected(RejectReason::AllBusy, n));
                    }
                    _ => {}
                }
            }
            if let Some(busy) = overflow_busy {
                final_outcome = busy;
            }
        }
    }

    match final_outcome {
        SchedulePassOutcome::Selected(target, lease) => Some(Ok((target, lease))),
        SchedulePassOutcome::ExhaustedLoop => None,
        SchedulePassOutcome::Rejected(RejectReason::AllBusy, _) => {
            let (avail_slots, _) = service.scheduler.inner.active_capacity_summary(
                &active_providers,
                keys.request_model(),
                primary_route_excluded,
                primary_soft_drain,
                now,
            );
            service
                .admission
                .note_busy_capacity(keys.request_model(), avail_slots, now);
            let mut gov_parts: Vec<String> = Vec::new();
            if pool_plan.active {
                gov_parts.push(format!("子池={}", pool_plan.requested_pool));
            }
            if let Some(blocked) = share_blocked_provider {
                gov_parts.push(format!("份额阻断={blocked}"));
            }
            if !sticky_only_providers.is_empty() {
                gov_parts.push(format!("份额仅保粘性={}", sticky_only_providers.join("/")));
            }
            if !daily_all.is_empty() {
                gov_parts.push(format!("日上限={}", daily_all.len()));
            }
            let sleep_cnt = sleep_hard.len().saturating_add(sleep_soft.len());
            if sleep_cnt > 0 {
                gov_parts.push(format!("睡眠={sleep_cnt}"));
            }
            let rhythm_cnt = rhythm_hard.len().saturating_add(rhythm_soft.len());
            if rhythm_cnt > 0 {
                gov_parts.push(format!("节律={rhythm_cnt}"));
            }
            if !rate_capped.is_empty() {
                gov_parts.push(format!("速率上限={}", rate_capped.len()));
            }
            let raccoon_cnt = raccoon_hard.len().saturating_add(raccoon_soft.len());
            if raccoon_cnt > 0 {
                gov_parts.push(format!("防封={raccoon_cnt}"));
            }
            let msg = if gov_parts.is_empty() {
                format!(
                    "当前路由内的账号均已达到并发上限（活性渠道=[{}]；可用槽位={avail_slots}）",
                    active_providers.join(",")
                )
            } else {
                format!(
                    "当前路由内的账号均已达到并发上限（活性渠道=[{}]；可用槽位={avail_slots}；治理过滤：{}）",
                    active_providers.join(","),
                    gov_parts.join("、")
                )
            };
            Some(Err(
                GatewayError::with_status(503, msg).with_code("account_busy"),
            ))
        }
        SchedulePassOutcome::Rejected(RejectReason::AllCoolingDown { earliest_reset_ms }, local_excluded_len) => {
            if local_excluded_len > tried_ids.len() {
                return None;
            }
            let secs = earliest_reset_ms.saturating_sub(now).max(0) as u64 / 1000 + 1;
            Some(Err(GatewayError::with_status(
                429,
                format!(
                    "当前路由对象处于冷却期，最早 {} 恢复；未提前重发",
                    errors::format_reset_at_text(earliest_reset_ms)
                ),
            )
            .with_code("routing_cooldown")
            .with_retry_after_seconds(secs)))
        }
        SchedulePassOutcome::Rejected(RejectReason::AllQuotaExhausted, _) => Some(Err(
            GatewayError::with_status(
                503,
                "所有启用中的账号均处于低额度保护波段（DrainOnly/Exhausted），暂无可承接新会话的账号",
            )
            .with_code("quota_band_exhausted"),
        )),
        SchedulePassOutcome::Rejected(RejectReason::AllSoftDrained, _) => {
            if !commit_probe {
                return Some(Err(GatewayError::with_status(503, "当前路由没有其他可用对象")));
            }
            if let Some(blocked) = share_blocked_provider {
                if active_providers
                    .iter()
                    .all(|p| p.eq_ignore_ascii_case(blocked))
                {
                    return Some(Err(
                        crate::server::core::governance::share_regulator::share_capped_error(
                            keys.request_model(),
                            blocked,
                        ),
                    ));
                }
            }
            if all_enabled_accounts_daily_capped(
                snapshot,
                &active_providers,
                &daily_all,
                request_routing.excluded_set.as_deref(),
            ) {
                return Some(Err(
                    crate::server::core::governance::daily_cap::daily_cap_error(
                        daily_all.len(),
                    ),
                ));
            }
            let mut reasons: Vec<String> = Vec::new();
            if !pool_plan.primary_soft_drain.is_empty() {
                reasons.push(format!(
                    "子池退池软排空 {}",
                    pool_plan.primary_soft_drain.len()
                ));
            }
            if !rhythm_soft.is_empty() {
                reasons.push(format!("使用节律软排空 {}", rhythm_soft.len()));
            }
            if !daily_soft.is_empty() {
                reasons.push(format!("每日上限软排空 {}", daily_soft.len()));
            }
            if !sleep_soft.is_empty() {
                reasons.push(format!("作息睡眠软排空 {}", sleep_soft.len()));
            }
            if !raccoon_soft.is_empty() {
                reasons.push(format!("防封限流软排空 {}", raccoon_soft.len()));
            }
            if !sticky_only_providers.is_empty() {
                reasons.push(format!("份额管制仅保粘性 {}", sticky_only_providers.join("/")));
            }
            let detail = if reasons.is_empty() {
                "治理软排空".to_string()
            } else {
                reasons.join("、")
            };
            Some(Err(GatewayError::with_status(
                503,
                format!("当前路由可用账号均处于治理软排空（{detail}），仅承接已有粘性会话，暂无可承接新会话的账号"),
            )
            .with_code("governance_soft_drained")))
        }
        SchedulePassOutcome::Rejected(
            RejectReason::EmptyScope | RejectReason::AllDisabledOrQuarantined | RejectReason::PinnedMismatch,
            _,
        ) => {
            if !commit_probe {
                return Some(Err(GatewayError::with_status(503, "当前路由没有其他可用对象")));
            }
            if let Some(blocked) = share_blocked_provider {
                if active_providers
                    .iter()
                    .all(|p| p.eq_ignore_ascii_case(blocked))
                {
                    return Some(Err(
                        crate::server::core::governance::share_regulator::share_capped_error(
                            keys.request_model(),
                            blocked,
                        ),
                    ));
                }
            }
            if all_enabled_accounts_daily_capped(
                snapshot,
                &active_providers,
                &daily_all,
                request_routing.excluded_set.as_deref(),
            ) {
                return Some(Err(
                    crate::server::core::governance::daily_cap::daily_cap_error(
                        daily_all.len(),
                    ),
                ));
            }
            if pool_plan.active && !pool_plan.primary_excluded.is_empty() {
                return Some(Err(GatewayError::with_status(
                    503,
                    format!(
                        "当前账号子池「{}」暂无可用账号（子池隔离已过滤 {} 个非本池账号）",
                        pool_plan.requested_pool,
                        pool_plan.primary_excluded.len()
                    ),
                )
                .with_code("account_pool_empty")));
            }
            // Fall back to legacy diagnostic formatter so exact 503 reason text (disabled vs limiter vs empty) is preserved
            None
        }
    }
}

enum SchedulePassOutcome {
    Selected(RouteTarget, Option<ConcurrencyLease>),
    Rejected(RejectReason, usize),
    ExhaustedLoop,
}

fn union_optional_sets(
    base: Option<&HashSet<String>>,
    extra: Option<&HashSet<String>>,
) -> Option<HashSet<String>> {
    match (base, extra) {
        (_, None) => None,
        (None, Some(ex)) => Some(ex.clone()),
        (Some(b), Some(ex)) => {
            let mut merged = HashSet::with_capacity(b.len() + ex.len());
            merged.extend(b.iter().cloned());
            merged.extend(ex.iter().cloned());
            Some(merged)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn run_schedule_pass(
    service: &UpstreamService,
    snapshot: &crate::server::core::account_store::RoutingSnapshot,
    active_providers: &[&str],
    keys: &routing::CooldownKeys<'_>,
    tried_ids: &[String],
    conv_key: &str,
    sticky_ttl_ms: i64,
    request_routing: &RequestRouting,
    route_specs: Option<&[ProviderRouteSpec<'_>]>,
    route_excluded: Option<&HashSet<String>>,
    soft_drain_set: Option<&HashSet<String>>,
    commit_probe: bool,
    now: i64,
    account_pool: Option<&str>,
    pool_overflow: bool,
    pool_overflow_reason: Option<&str>,
) -> SchedulePassOutcome {
    let settings = request_routing.settings;
    let mut local_excluded: Vec<String> = tried_ids.to_vec();

    // Up to 32 microsecond re-picks if a sampled candidate hits a custom user limiter rule or persistent rateLimits JSON
    for _ in 0..32 {
        let req = ScheduleRequest {
            model: keys.request_model(),
            allowed_providers: active_providers,
            sticky_key: conv_key,
            sticky_ttl_ms,
            excluded_node_ids: &local_excluded,
            route_excluded_ids: route_excluded,
            route_allowed_ids: None,
            soft_drain_ids: soft_drain_set,
            pinned_node_id: None,
            attempt_index: (tried_ids.len().min(u8::MAX as usize)) as u8,
            request_body_bytes: request_routing.request_body_bytes,
            now_ms: now,
        };

        // Pass `commit_rr = false` inside the validation loop so rejected accounts or read-only
        // failover peeks never skew Smooth-WRR weights; commit once below after all checks pass.
        match service
            .scheduler
            .inner
            .schedule_with_routes(&req, route_specs, false)
        {
            Ok((decision, mut lease)) => {
                let Some(pub_acc) = snapshot.by_id.get(&decision.node_id) else {
                    lease.release();
                    local_excluded.push(decision.node_id);
                    continue;
                };
                // Check persisted model-level cooldowns & user custom limiter rules ONLY on the 1 chosen candidate!
                let wire_model = keys.for_account(pub_acc);
                let persisted_reset = routing::rate_limit_reset_at(pub_acc, keys, now);
                let policy_cd = service
                    .store
                    .policy_cooldown_for(&decision.provider, &wire_model)
                    .and_then(|v| v.get("resetAt").and_then(Value::as_i64))
                    .unwrap_or(0);
                let effective_reset = persisted_reset.max(policy_cd);
                if effective_reset > now {
                    lease.release();
                    service.scheduler.inner.mark_model_skip_until(
                        &decision.node_id,
                        keys.request_model(),
                        effective_reset,
                        now,
                    );
                    local_excluded.push(decision.node_id);
                    continue;
                }
                if super::super::plugin_host::wasm::catalog::route_allowed(pub_acc, &wire_model)
                    == Some(false)
                {
                    lease.release();
                    service.scheduler.inner.mark_model_skip_until(
                        &decision.node_id,
                        keys.request_model(),
                        now + 60_000,
                        now,
                    );
                    local_excluded.push(decision.node_id);
                    continue;
                }
                if let Some(reset_at_ms) =
                    single_account_limiter_cooldown_until(pub_acc, &wire_model, now)
                {
                    lease.release();
                    service.scheduler.inner.mark_model_skip_until(
                        &decision.node_id,
                        keys.request_model(),
                        reset_at_ms,
                        now,
                    );
                    local_excluded.push(decision.node_id);
                    continue;
                }
                // 速率天花板（调度加固模块 3）：这一分钟敲得太密的号本轮跳过，仅本地排除重选。
                if service.governance.is_rate_capped(pub_acc, now) {
                    lease.release();
                    local_excluded.push(decision.node_id);
                    continue;
                }
                let raccoon_ok = if commit_probe {
                    service.governance.admission_for_sticky(
                        pub_acc,
                        decision.sticky_hit,
                        now,
                    )
                } else {
                    service.governance.admission_peek_for_sticky(
                        pub_acc,
                        decision.sticky_hit,
                        now,
                    )
                };
                if !raccoon_ok {
                    lease.release();
                    local_excluded.push(decision.node_id);
                    continue;
                }

                if !commit_probe {
                    let target = RouteTarget {
                        provider: decision.provider,
                        account_id: Some(decision.node_id),
                        account: Some(pub_acc.as_ref().clone()),
                        proxy: None,
                        priority: super::priority_of(pub_acc),
                        proxy_notice: None,
                        decision: None,
                        attempt_deadline_ms: Some(decision.attempt_ttft_deadline_ms),
                        pool_overflow,
                    };
                    return SchedulePassOutcome::Selected(target, Some(lease));
                }

                let Some(picked_session) = service.store.get_session_by_id(&decision.node_id) else {
                    lease.release();
                    local_excluded.push(decision.node_id);
                    continue;
                };

                lease.commit_dispatch(now);
                if let Some(swrr_commit) = decision.swrr_commit.as_ref() {
                    service.scheduler.inner.commit_swrr(swrr_commit);
                }
                service
                    .governance
                    .note_dispatch(&decision.provider, &decision.node_id, now);

                let mut dec_json = json!({
                    "strategy": settings.strategy.as_str(),
                    "sticky": settings.sticky.as_str(),
                    "stickyHit": decision.sticky_hit,
                    "picked": decision.node_id,
                    "orderedTotal": decision.telemetry.pool_candidates,
                    "blockedTotal": local_excluded.len(),
                    "scope": request_routing.scope,
                    "configSnapshot": request_routing.json(),
                    "scheduler": {
                        "engine": "llm-pool-scheduler",
                        "slot": decision.telemetry.picked_slot,
                        "priorityTier": decision.telemetry.priority_tier,
                        "channelWeight": decision.telemetry.channel_weight,
                        "effectiveChannelWeight": decision.telemetry.effective_channel_weight,
                        "channelWeightFactor": decision.telemetry.channel_weight_factor,
                        "channelRuleId": request_routing.channel_rule.as_deref().map(|r| r.rule_id.as_str()),
                        "channelRuleName": request_routing.channel_rule.as_deref().map(|r| r.rule_name.as_str()),
                        "stickyRequested": decision.telemetry.sticky_requested,
                        "stickyHit": decision.telemetry.sticky_hit,
                        "stickyMigrated": decision.telemetry.sticky_migrated,
                        "quotaBand": decision.telemetry.quota_band.as_str(),
                        "quotaRatio": decision.telemetry.quota_ratio,
                        "quotaWeight": decision.telemetry.quota_weight,
                        "healthState": decision.telemetry.health_state.as_str(),
                        "inflightAtPick": decision.telemetry.inflight_at_pick,
                        "maxConcurrent": decision.telemetry.max_concurrent,
                        "ewmaTtftMs": decision.telemetry.ewma_ttft_ms,
                        "attemptDeadlineMs": decision.telemetry.attempt_deadline_ms,
                        "costScore": decision.telemetry.cost_score,
                        "poolCandidates": decision.telemetry.pool_candidates,
                        "sampledK": decision.telemetry.sampled_k,
                        "dualShadowPrice": decision.telemetry.dual_shadow_price,
                    }
                });
                if let Some(pool_name) = account_pool {
                    dec_json["scheduler"]["accountPool"] = Value::String(pool_name.to_string());
                    dec_json["scheduler"]["poolOverflow"] = Value::Bool(pool_overflow);
                    if let Some(reason) = pool_overflow_reason {
                        dec_json["scheduler"]["poolOverflowReason"] =
                            Value::String(reason.to_string());
                    }
                }
                if !conv_key.is_empty() {
                    let sid = super::route_sticky::entry_id(conv_key, keys.request_model());
                    dec_json["sessionId"] = Value::String(sid.clone());
                    if sticky_ttl_ms > 0 {
                        dec_json["stickyId"] = Value::String(sid);
                    }
                }

                let mut target = rotate::with_proxy_notice(
                    pub_acc.as_ref().clone(),
                    picked_session.proxy,
                    picked_session.proxy_error,
                    decision.node_id,
                    Some(dec_json),
                );
                target.attempt_deadline_ms = Some(decision.attempt_ttft_deadline_ms);
                target.pool_overflow = pool_overflow;
                return SchedulePassOutcome::Selected(target, Some(lease));
            }
            Err(reason) => return SchedulePassOutcome::Rejected(reason, local_excluded.len()),
        }
    }
    SchedulePassOutcome::ExhaustedLoop
}

fn all_enabled_accounts_daily_capped(
    snapshot: &crate::server::core::account_store::RoutingSnapshot,
    active_providers: &[&str],
    daily_capped: &std::collections::HashSet<String>,
    base_excluded: Option<&std::collections::HashSet<String>>,
) -> bool {
    if daily_capped.is_empty() {
        return false;
    }
    let mut enabled_count = 0usize;
    for &provider in active_providers {
        let Some(list) = snapshot.by_provider.get(provider) else {
            continue;
        };
        for acc in list {
            if matches!(acc.get("enabled"), Some(Value::Bool(false))) {
                continue;
            }
            let Some(id) = routing::account_id(acc) else {
                continue;
            };
            if base_excluded.is_some_and(|set| set.contains(id)) {
                continue;
            }
            enabled_count += 1;
            if !daily_capped.contains(id) {
                return false;
            }
        }
    }
    enabled_count > 0
}

fn single_account_limiter_cooldown_until(
    account: &Value,
    wire_model: &str,
    now_ms: i64,
) -> Option<i64> {
    let info = limiter::evaluate::blocked_single_detail(account, wire_model, now_ms)?;
    let default_ms = if info.is_local { 30_000 } else { 300_000 };
    let until = info
        .reset_at_ms
        .filter(|&at| at > now_ms)
        .map(|at| at.clamp(now_ms + 30_000, now_ms + 300_000))
        .unwrap_or(now_ms + default_ms);
    Some(until)
}

/// Classifies upstream failure into `llm-pool-scheduler` feedback and enforces `WaveGuard` anti-mass-quarantine.
pub(super) fn report_attempt_failure(
    service: &UpstreamService,
    account_id: Option<&str>,
    request_model: &str,
    wire_model: &str,
    conv_key: &str,
    sticky_ttl_ms: i64,
    attempt_deadline_ms: Option<u64>,
    error: &GatewayError,
) -> HostAction {
    let Some(node_id) = account_id.filter(|id| !id.is_empty()) else {
        return HostAction::None;
    };
    let now_ms = logging::now_ms();
    let msg = error.message.as_str();
    if is_client_content_policy_rejection(error.status_code, msg) {
        if let Some(provider) = service.store.account_provider_of(node_id) {
            service
                .governance
                .refund_rhythm_dispatch(&provider, node_id, now_ms);
        }
    }
    let kind = if error.code.as_deref() == Some("ttft_deadline_exceeded") {
        AttemptFeedbackKind::TtftTimeout {
            elapsed_ms: attempt_deadline_ms.unwrap_or(20_000),
        }
    } else if is_dead_account_error(error.status_code, msg) {
        AttemptFeedbackKind::CredentialDead {
            reason: msg.chars().take(160).collect(),
        }
    } else if let Some(scope) = quota_error_scope(error.status_code, msg) {
        match scope {
            QuotaScope::Model => {
                // 模型级额度耗尽（如「GLM-5.4 免费额度已用完」）：不得调用 update_quota 清零账号，
                // 否则整号 band=Exhausted 会拦掉该账号的其他模型。改为按模型记退避——
                // `RateLimited { reset_at_ms: Some(..) }` 在 llm-pool-scheduler 中只写
                // `model_cooldowns[model]`，账号 health 保持 Active，其他模型照常可调度。
                // reset：优先用文案里解析出的重置时刻；若为免费额度耗尽（通常次日零点或付费升级恢复），
                // 冷却至下一个北京时间 00:00（下限 30 分钟），避免全天每 30 分钟反复醒来撞 429；
                // 其他模型级额度耗尽默认 30 分钟有界探活间隔。
                let parsed = errors::parse_quota_reset_at(msg);
                let reset = if parsed > now_ms {
                    parsed
                } else if msg.contains("免费额度已用完")
                    || msg.contains("升级基础套餐")
                    || msg.contains("开通连续包月")
                {
                    let (_, next_bj_midnight) = crate::server::core::beijing::day_bounds_ms(
                        crate::server::core::beijing::day_index(now_ms),
                    );
                    next_bj_midnight.max(now_ms.saturating_add(1_800_000))
                } else {
                    now_ms + 1_800_000
                };
                AttemptFeedbackKind::RateLimited {
                    reset_at_ms: Some(reset),
                }
            }
            QuotaScope::Account => {
                service.scheduler.inner.update_quota(node_id, 0.0, None);
                let reset = errors::parse_quota_reset_at(msg);
                AttemptFeedbackKind::QuotaExhausted {
                    reset_at_ms: (reset > now_ms).then_some(reset),
                }
            }
        }
    } else if error.status_code == 401
        && (msg.contains("APIG.1009") || msg.contains("credentialScope"))
    {
        let reset_at = now_ms + 1_800_000;
        let persist_model = if !wire_model.is_empty() {
            wire_model
        } else {
            request_model
        };
        if !persist_model.is_empty()
            && rotate::account_limit_reset_at(service, node_id, persist_model) < now_ms + 60_000
        {
            let store = service.store.clone();
            let id_owned = node_id.to_string();
            let model_owned = persist_model.to_string();
            let msg_owned = msg.to_string();
            let upstream_code = error.upstream_code.or_else(|| {
                (msg.contains("APIG.1009") || msg.contains("\"code\":1009")).then_some(1009)
            });
            crate::server::core::blocking::in_place(|| {
                let _ = store.mark_rate_limited(
                    &id_owned,
                    &model_owned,
                    401,
                    upstream_code,
                    Some(reset_at as f64),
                    &msg_owned,
                );
            });
        }
        service.scheduler.inner.update_quota(node_id, 0.0, None);
        AttemptFeedbackKind::QuotaExhausted {
            reset_at_ms: Some(reset_at),
        }
    } else if error.status_code == 409
        || msg.contains("TM.00001041")
        || msg.contains("Concurrent chats have reached")
    {
        AttemptFeedbackKind::RateLimited {
            reset_at_ms: None,
        }
    } else if error.status_code == 429 {
        let reset = error
            .retry_after_secs
            .map(|s| now_ms + (s as i64) * 1000)
            .or_else(|| {
                let parsed = errors::parse_quota_reset_at(msg);
                (parsed > now_ms).then_some(parsed)
            });
        AttemptFeedbackKind::RateLimited { reset_at_ms: reset }
    } else if error.status_code == 418
        || msg.contains("CloudWAF")
        || msg.contains("cloudwaf")
        || msg.contains("HTTP 418")
    {
        AttemptFeedbackKind::TransientFailure {
            is_network_or_proxy: true,
        }
    } else if error.code.as_deref() == Some("account_model_permissions_unknown")
        || msg.contains("当前账号的模型权限尚未取得")
    {
        // 缺少账号级目录会影响该账号上的全部模型：传 reset_at_ms = None 触发整号指数 TempBackoff，
        // 避免仅冷却单一模型导致 20s 后又被其他模型命中死循环。
        AttemptFeedbackKind::RateLimited { reset_at_ms: None }
    } else if error.code.as_deref() == Some("account_model_unavailable")
        || msg.contains("当前账号没有该模型的使用权限")
    {
        AttemptFeedbackKind::RateLimited {
            reset_at_ms: Some(now_ms + 300_000),
        }
    } else if error.status_code == 403
        && (msg.contains("当前使用人数较多") || msg.contains("系统繁忙"))
    {
        AttemptFeedbackKind::RateLimited {
            reset_at_ms: Some(now_ms + 60_000),
        }
    } else if matches!(
        error.code.as_deref(),
        Some(
            "plugin_protocol_error"
                | "plugin_resource_limit"
                | "plugin_request_too_large"
                | "plugin_busy"
                | "gateway_busy"
                | "account_busy"
                | "plugin_unavailable"
        )
    ) || msg.contains("Wasm 插件超过资源限制")
        || msg.contains("超过插件单次调用上限")
    {
        // 本地插件沙箱 / 超大包 / 账号锁繁忙与单号上游健康无关，禁止误伤打进 Probation。
        AttemptFeedbackKind::NeutralAbort
    } else if error.status_code >= 500 || error.status_code == 408 {
        AttemptFeedbackKind::TransientFailure {
            is_network_or_proxy: is_upstream_outage_transient(
                error.status_code,
                error.code.as_deref(),
                msg,
            ),
        }
    } else {
        AttemptFeedbackKind::NeutralAbort
    };

    let unbinds_sticky = matches!(
        kind,
        AttemptFeedbackKind::TtftTimeout { .. }
            | AttemptFeedbackKind::QuotaExhausted { .. }
            | AttemptFeedbackKind::CredentialDead { .. }
    ) || error.code.as_deref() == Some("account_model_permissions_unknown");
    let action = service.scheduler.inner.record_feedback(AttemptFeedback {
        node_id: node_id.to_string(),
        model: request_model.to_string(),
        sticky_key: conv_key.to_string(),
        sticky_ttl_ms,
        kind,
        now_ms,
    });
    if unbinds_sticky && !conv_key.is_empty() {
        let sid = super::route_sticky::entry_id(conv_key, request_model);
        service.route.sticky_clear(Some(&sid), Some(request_model));
    }

    match &action {
        HostAction::QuarantineAccount {
            node_id,
            provider,
            reason,
        } => {
            // Persist quarantine via needsRelogin only for verified isolated dead accounts (WaveGuard passed!)
            let store = service.store.clone();
            let id_owned = node_id.clone();
            let reason_owned = format!("自动摘除坏号：{reason}");
            crate::server::core::blocking::in_place(|| {
                if !store.needs_relogin(&id_owned) {
                    store.set_needs_relogin(&id_owned, Some(&reason_owned));
                }
            });
            logging::log_with_level(
                "[Scheduler]",
                &format!("⛔ 账号 {node_id} ({provider}) 命中坏号特征且未触发浪涌，已自动隔离：{reason}"),
                "warn",
            );
        }
        HostAction::WaveAlert {
            provider,
            proxy_group,
            recent_failures,
        } => {
            logging::log_with_level(
                "[WaveGuard]",
                &format!(
                    "⚠️ 检测到渠道 {provider} (出口={}) 30s 内 {recent_failures} 个不同账号集中报错，已触发浪涌保护（仅临时退避，禁止批量停用账号）",
                    if proxy_group.is_empty() { "直连/默认" } else { proxy_group }
                ),
                "warn",
            );
        }
        HostAction::ChannelStateChanged { .. } => {
            log_channel_state_change(&action);
        }
        HostAction::None => {}
    }
    action
}

pub(crate) fn is_upstream_outage_transient(
    status_code: i32,
    code: Option<&str>,
    msg: &str,
) -> bool {
    if matches!(
        code,
        Some(
            "account_model_permissions_unknown"
                | "account_model_unavailable"
                | "account_busy"
                | "routing_cooldown"
                | "quota_band_exhausted"
                | "governance_soft_drained"
                | "route_empty"
                | "officeace_share_capped"
                | "provider_share_capped"
        )
    ) {
        return false;
    }
    let lower = msg.to_ascii_lowercase();
    if msg.contains("Wasm 插件")
        || msg.contains("超过插件单次调用上限")
        || lower.contains("wasm plugin")
        || msg.contains("当前账号的模型权限尚未取得")
        || msg.contains("当前账号没有该模型的使用权限")
        || msg.contains("提供商插件当前不可用")
        || msg.contains("提供商插件不可用")
        || msg.contains("插件正在安装")
        || msg.contains("执行体")
        || msg.contains("账号存储尚未就绪")
        || msg.contains("账号库尚未就绪")
        || msg.contains("当前模型路由没有参与转发")
        || msg.contains("当前路由")
        || msg.contains("此路由组没有参与成员")
        || msg.contains("路由组自动续写")
        || msg.contains("无法保存上游会话标识")
    {
        return false;
    }
    matches!(status_code, 418 | 502 | 503 | 504 | 520..=530)
        || lower.contains("cloudwaf")
        || msg.contains("HTTP 418")
        || msg.contains("代理")
        || msg.contains("连接")
        || msg.contains("超时")
        || msg.contains("暂时不可用")
        || msg.contains("服务不可用")
        || msg.contains("上游流式传输中断")
        || lower.contains("connection")
        || lower.contains("timeout")
        || lower.contains("temporarily unavailable")
        || lower.contains("service unavailable")
        || lower.contains("bad gateway")
        || lower.contains("gateway timeout")
        || lower.contains("upstream connect")
        || lower.contains("reset by peer")
}

fn log_channel_state_change(action: &HostAction) {
    if let HostAction::ChannelStateChanged {
        provider,
        model,
        from_state,
        to_state,
        reason,
    } = action
    {
        let level = if matches!(to_state.as_str(), "closed" | "healthy") {
            "info"
        } else {
            "warn"
        };
        logging::log_with_level(
            "[ChannelHealth]",
            &format!("渠道 {provider}/{model} 状态迁移：{from_state} -> {to_state} ({reason})"),
            level,
        );
    }
}

/// Scope of a quota/credit exhaustion signature parsed from an upstream error.
///
/// `Model` means only the specific model's free allowance is used up (the account itself still
/// has credit for other models); `Account` means the whole account is out of balance.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum QuotaScope {
    Account,
    Model,
}

/// Account-wide exhaustion signatures (whole-account balance / credit exhaustion).
/// `402` is handled separately below and conservatively treated as account scope.
fn has_account_quota_signature(msg: &str) -> bool {
    msg.contains("余额不足")
        || msg.contains("积分不足")
        || msg.contains("配额耗尽")
        || msg.contains("quota exceeded")
        || msg.contains("TM.00001050")
        || msg.contains("credits have been exhausted")
}

/// Classifies a quota/credit exhaustion error as model-scoped or account-scoped.
///
/// Returns `None` when the error carries no exhaustion signature at all (falls through to the
/// other branches in [`report_attempt_failure`]).
///
/// Ordering rules (see the isolation task):
/// - A model-level signature ("免费额度已用完") wins **only** when no account signature is present.
/// - A bare `402` with no recognizable text is conservatively `Account` (we cannot tell account
///   from model without wording, so we must not let a true account exhaustion through).
pub(crate) fn quota_error_scope(status: i32, msg: &str) -> Option<QuotaScope> {
    let account_sig = has_account_quota_signature(msg);
    if account_sig {
        return Some(QuotaScope::Account);
    }
    if msg.contains("免费额度已用完") {
        return Some(QuotaScope::Model);
    }
    if status == 402 {
        return Some(QuotaScope::Account);
    }
    None
}

pub(super) fn is_dead_account_error(status: i32, msg: &str) -> bool {
    crate::server::core::usage_records::is_dead_account_error(status, msg)
}

pub(super) fn is_client_content_policy_rejection(status: i32, msg: &str) -> bool {
    matches!(status, 400 | 403)
        && (msg.contains("ModelArts.81011")
            || msg.contains("Input text may contain sensitive information")
            || msg.contains("内容审核拒绝了请求"))
}

fn usage_record_is_dead(rec: &crate::server::core::usage_records::UsageRecord) -> bool {
    crate::server::core::usage_records::record_is_dead(rec)
}

/// Callback invoked from `record_persist::persist` when an entire request (including SSE stream) finishes.
pub struct SchedulerSettleContext {
    pub scheduler: Arc<GatewayScheduler>,
    pub request_model: String,
    pub sticky_key: String,
    pub sticky_ttl_ms: i64,
    pub request_body_bytes: usize,
    pub skip_sticky_bind: AtomicBool,
}

impl SchedulerSettleContext {
    #[allow(clippy::too_many_arguments)]
    pub fn settle(
        &self,
        account_id: &str,
        status: i64,
        ttft_ms: Option<i64>,
        duration_ms: i64,
        prompt_tokens: i64,
        completion_tokens: i64,
        cached_tokens: i64,
        credit: Option<f64>,
        error: Option<&str>,
        now_ms: i64,
    ) {
        if account_id.is_empty() {
            return;
        }
        const LARGE_BODY_SLOW_GUARD_BYTES: usize = 256 * 1024;
        const LARGE_PROMPT_SLOW_GUARD_TOKENS: i64 = 64_000;
        const STREAM_STALL_ABORT_MIN_MS: i64 = 25_000;

        let has_error = error.is_some_and(|e| !e.trim().is_empty());
        let is_hung = error.is_some_and(super::stall::is_hung_verdict);
        let is_large_request = self.request_body_bytes >= LARGE_BODY_SLOW_GUARD_BYTES
            || prompt_tokens >= LARGE_PROMPT_SLOW_GUARD_TOKENS;
        // 只有未在阈值前吐出首包（ttft_ms 缺失或 >= 25s）才算首包前卡死；
        // 流式渠道（如 autoclaw）仅在末包携带 usage，正常秒回首包后中途断流时 completion_tokens==0
        // 但 ttft_ms 远小于 25s，绝不可误判为 StreamStallAbort 毒化 EWMA 或误破粘性。
        let no_fast_ttft = ttft_ms.map_or(true, |ms| ms >= STREAM_STALL_ABORT_MIN_MS);

        let skip_sticky = self.skip_sticky_bind.load(Ordering::Acquire);
        let effective_sticky_key = if skip_sticky {
            String::new()
        } else {
            self.sticky_key.clone()
        };
        let effective_sticky_ttl_ms = if skip_sticky { 0 } else { self.sticky_ttl_ms };

        // NOTE: a bare 402 must NOT zero the account quota in this settle callback.
        // 每次失败 attempt 都已先经 `report_attempt_failure`（带完整上游文案）分级，settle 只是
        // 整请求收尾回调；账号耗尽的判定以那里的文案分级为准（账号级才清零，模型级只记模型退避）。
        // 仅凭状态码、无文案的清零会绕过该分级，让模型级 402 在收尾时毒化整个账号。
        if (200..300).contains(&status) && !has_error {
            let effective_ttft = ttft_ms
                .filter(|&v| v >= 0)
                .map(|v| v as u64)
                .filter(|&ms| !(is_large_request && ms >= STREAM_STALL_ABORT_MIN_MS as u64));
            let action = self.scheduler.inner.record_feedback(AttemptFeedback {
                node_id: account_id.to_string(),
                model: self.request_model.clone(),
                sticky_key: effective_sticky_key,
                sticky_ttl_ms: effective_sticky_ttl_ms,
                kind: AttemptFeedbackKind::Success {
                    ttft_ms: effective_ttft,
                    total_ms: duration_ms.max(0) as u64,
                    prompt_tokens: prompt_tokens.max(0) as u64,
                    completion_tokens: completion_tokens.max(0) as u64,
                    cached_tokens: cached_tokens.max(0) as u64,
                    credit_used: credit,
                },
                now_ms,
            });
            log_channel_state_change(&action);
        } else if (200..300).contains(&status) && has_error {
            // 响应头已发 2xx 但流未完整下发（如 STREAM_ABORTED）：绝不得记为 Success（否则会清零
            // slow_streak、误把 Probation 洗白或继续粘性绑定）。仅当未快速首响且 0 输出、卡死 >=25s
            // 的中小请求才记 StreamStallAbort（破粘性 + 推进模型级慢冷却），其余（客户端中途取消 /
            // 快速首响后断流 / 大上下文 / 已有输出）记 NeutralAbort。
            let kind = if completion_tokens == 0
                && no_fast_ttft
                && duration_ms >= STREAM_STALL_ABORT_MIN_MS
                && !is_large_request
            {
                AttemptFeedbackKind::StreamStallAbort {
                    elapsed_ms: duration_ms.max(0) as u64,
                }
            } else {
                AttemptFeedbackKind::NeutralAbort
            };
            let _ = self.scheduler.inner.record_feedback(AttemptFeedback {
                node_id: account_id.to_string(),
                model: self.request_model.clone(),
                sticky_key: effective_sticky_key,
                sticky_ttl_ms: 0,
                kind,
                now_ms,
            });
        } else if status == 408 && is_hung && !is_large_request && duration_ms >= STREAM_STALL_ABORT_MIN_MS {
            // 真实挂死流（streamIdle / maxLifetime）：始终破粘性并累计模型慢冷却；
            // 但若已快速吐出首包（no_fast_ttft == false），传 elapsed_ms=0 避免把整段流时长写入 ewma_ttft_ms。
            let _ = self.scheduler.inner.record_feedback(AttemptFeedback {
                node_id: account_id.to_string(),
                model: self.request_model.clone(),
                sticky_key: effective_sticky_key,
                sticky_ttl_ms: 0,
                kind: AttemptFeedbackKind::StreamStallAbort {
                    elapsed_ms: if no_fast_ttft { duration_ms.max(0) as u64 } else { 0 },
                },
                now_ms,
            });
        } else if status == 408 && ttft_ms.is_none() && duration_ms >= 15_000 {
            let _ = self.scheduler.inner.record_feedback(AttemptFeedback {
                node_id: account_id.to_string(),
                model: self.request_model.clone(),
                sticky_key: String::new(),
                sticky_ttl_ms: 0,
                kind: AttemptFeedbackKind::NeutralAbort,
                now_ms,
            });
        }
        let _ = QuotaBand::Full;
    }
}

#[cfg(test)]
mod tests {
    use super::{is_dead_account_error, quota_error_scope, QuotaScope};

    #[test]
    fn model_level_free_quota_exhausted_is_model_scoped() {
        assert_eq!(
            quota_error_scope(429, "GLM-5.4 免费额度已用完,开通连续包月会员继续使用"),
            Some(QuotaScope::Model)
        );
    }

    #[test]
    fn account_level_signatures_are_account_scoped() {
        assert_eq!(quota_error_scope(402, "余额不足"), Some(QuotaScope::Account));
        assert_eq!(quota_error_scope(0, "积分不足"), Some(QuotaScope::Account));
        assert_eq!(quota_error_scope(429, "TM.00001050"), Some(QuotaScope::Account));
        assert_eq!(
            quota_error_scope(429, "credits have been exhausted"),
            Some(QuotaScope::Account)
        );
    }

    #[test]
    fn bare_402_without_text_is_conservatively_account_scoped() {
        assert_eq!(quota_error_scope(402, ""), Some(QuotaScope::Account));
        assert_eq!(quota_error_scope(402, "upstream error"), Some(QuotaScope::Account));
    }

    #[test]
    fn account_signature_takes_precedence_over_model_level_text() {
        assert_eq!(
            quota_error_scope(429, "GLM-5.4 免费额度已用完；账户余额不足"),
            Some(QuotaScope::Account)
        );
    }

    #[test]
    fn unrelated_errors_have_no_quota_scope() {
        assert_eq!(quota_error_scope(500, "connection timeout"), None);
        assert_eq!(quota_error_scope(429, "rate limited"), None);
    }

    #[test]
    fn tm_00001005_account_banned_is_classified_as_dead_account() {
        assert!(is_dead_account_error(
            403,
            r#"CodeArts 上游返回 HTTP 403：{"text":"[DONE]","error_code":"TM.00001005","error_msg":"Account banned"}"#
        ));
    }

    #[test]
    fn apig_1009_persists_model_cooldown_and_try_peek_next_fast_leaks_zero_leases() {
        crate::test_support::isolated(
            concat!(
                module_path!(),
                "::apig_1009_persists_model_cooldown_and_try_peek_next_fast_leaks_zero_leases"
            ),
            || {
                use crate::server::core::account_store::store_view::TestVisibleProvidersGuard;
                use crate::server::core::account_store::AccountStore;
                use crate::server::core::auth::AuthService;
                use crate::server::core::routing;
                use crate::server::core::upstream::route_context::RequestRouting;
                use crate::server::core::upstream::{rotate, UpstreamService};
                use crate::server::db::Db;
                use crate::server::errors::GatewayError;
                use serde_json::json;

                let _vis = TestVisibleProvidersGuard::allow(&["officeace"]);
                let dir = tempfile::tempdir().unwrap();
                let db = Db::open(&dir.path().join("sched-apig-peek.db")).unwrap();
                let store = AccountStore::with_db(Some(db));
                let mut ids = Vec::new();
                for hint in ["oa-1", "oa-2"] {
                    let added = store
                        .plugin_upsert_account(
                            hint,
                            "officeace",
                            hint,
                            &json!({ "uid": hint, "accessToken": format!("at-{hint}") }),
                            &json!({}),
                            false,
                        )
                        .unwrap();
                    ids.push(added["id"].as_str().unwrap().to_string());
                }
                let oa1 = ids[0].clone();
                let oa2 = ids[1].clone();
                let service = UpstreamService::new(store.clone(), AuthService::for_store(store));

                let mut routing_cfg =
                    RequestRouting::capture_request("deepseek-v4.1-flash", &service.store, &json!({}), None, true)
                        .unwrap();
                routing_cfg.settings.strategy = crate::server::config::RouteStrategy::Order;
                let keys = routing::CooldownKeys::new("deepseek-v4.1-flash");

                // 1. try_peek_next_fast: 排除 oa1 后应返回 oa2，且零并发租约泄漏
                let peek1 = super::try_peek_next_fast(
                    &service,
                    &["officeace"],
                    &keys,
                    std::slice::from_ref(&oa1),
                    None,
                    &routing_cfg,
                );
                assert_eq!(
                    peek1.as_ref().and_then(|opt| opt.as_ref()).and_then(|v| v["id"].as_str()),
                    Some(oa2.as_str())
                );
                assert_eq!(
                    service.scheduler.inner.probe_summary(crate::server::logging::now_ms()).total_inflight,
                    0,
                    "try_peek_next_fast must release its lease immediately"
                );
                let peek_empty = super::try_peek_next_fast(
                    &service,
                    &["officeace"],
                    &keys,
                    &[oa1.clone(), oa2.clone()],
                    None,
                    &routing_cfg,
                );
                assert!(matches!(peek_empty, Some(None)));

                // 2. report_attempt_failure 对 401 APIG.1009 持久化 30 分钟模型级冷却
                let apig_err = GatewayError::with_status(
                    401,
                    r#"上游返回 401：{"code":1009,"credentialScope":"model","message":"APIG.1009: AppKey or AppSecret is invalid"}"#,
                );
                let now_before = crate::server::logging::now_ms();
                let _ = super::report_attempt_failure(
                    &service,
                    Some(&oa1),
                    "deepseek-v4.1-flash",
                    "deepseek-v4.1-flash",
                    "",
                    0,
                    None,
                    &apig_err,
                );
                let persisted_reset = rotate::account_limit_reset_at(&service, &oa1, "deepseek-v4.1-flash");
                assert!(
                    persisted_reset >= now_before + 1_700_000,
                    "401 APIG.1009 must persist 30-min model cooldown, got {persisted_reset}"
                );
                assert_eq!(
                    rotate::account_limit_reset_at(&service, &oa1, "glm-5.3"),
                    0,
                    "model-level APIG.1009 cooldown must not poison other models in store"
                );
                let picked = rotate::select_target_account_sync(
                    &service,
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "",
                    &routing_cfg,
                )
                .expect("legacy fallback should skip cooled oa1 and pick oa2");
                assert_eq!(picked.account_id.as_deref(), Some(oa2.as_str()));
            },
        );
    }

    #[test]
    fn extract_proxy_group_reads_public_snapshot_even_when_route_snapshot_strips_label() {
        use super::extract_proxy_group;
        use crate::server::core::account_store::store_view::TestVisibleProvidersGuard;
        use crate::server::core::account_store::AccountStore;
        use crate::server::core::auth::AuthService;
        use crate::server::core::upstream::UpstreamService;
        use crate::server::db::Db;
        use serde_json::json;

        assert_eq!(
            extract_proxy_group(&json!({
                "proxy": {
                    "source": "pool",
                    "label": "codearts-jp",
                    "host": "10.0.0.2",
                    "error": null,
                    "config": { "source": "pool", "proxyId": "px_123" }
                }
            })),
            "codearts-jp"
        );
        assert_eq!(
            extract_proxy_group(&json!({
                "proxy": {
                    "source": "pool",
                    "label": "解析失败",
                    "error": "missing",
                    "config": { "source": "pool", "proxyId": "px_fallback" }
                }
            })),
            "px_fallback"
        );
        assert_eq!(
            extract_proxy_group(&json!({ "proxy": { "source": "direct", "label": "直连" } })),
            "direct"
        );
        assert_eq!(extract_proxy_group(&json!({})), "direct");

        crate::test_support::isolated(
            concat!(
                module_path!(),
                "::extract_proxy_group_reads_public_snapshot_even_when_route_snapshot_strips_label"
            ),
            || {
                let _vis = TestVisibleProvidersGuard::allow(&["officeace"]);
                let dir = tempfile::tempdir().unwrap();
                let db = Db::open(&dir.path().join("sched-proxy-extract.db")).unwrap();
                let store = AccountStore::with_db(Some(db));

                let a1 = store
                    .plugin_upsert_account(
                        "oa-px1",
                        "officeace",
                        "oa-px1",
                        &json!({ "uid": "oa-px1", "accessToken": "at-1" }),
                        &json!({}),
                        false,
                    )
                    .unwrap()["id"]
                    .as_str()
                    .unwrap()
                    .to_string();
                let a2 = store
                    .plugin_upsert_account(
                        "oa-px2",
                        "officeace",
                        "oa-px2",
                        &json!({ "uid": "oa-px2", "accessToken": "at-2" }),
                        &json!({}),
                        false,
                    )
                    .unwrap()["id"]
                    .as_str()
                    .unwrap()
                    .to_string();

                store
                    .update_account(
                        &a1,
                        &json!({
                            "proxy": {
                                "source": "custom",
                                "protocol": "http",
                                "host": "127.0.0.1",
                                "port": 18080,
                                "label": "px-edge-a"
                            }
                        }),
                    )
                    .unwrap();
                store
                    .update_account(&a2, &json!({ "proxy": { "source": "direct" } }))
                    .unwrap();

                let service = UpstreamService::new(store.clone(), AuthService::for_store(store));
                let probe = service.scheduler_probe(crate::server::logging::now_ms());
                let oa = probe["providers"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|p| p["provider"].as_str() == Some("officeace"))
                    .unwrap();
                let groups: Vec<&str> = oa["proxy_groups"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter_map(|g| g["proxy_group"].as_str())
                    .collect();
                assert_eq!(groups, vec!["direct", "px-edge-a"]);
            },
        );
    }

    #[test]
    fn upstream_outage_transient_classifies_503_530_and_excludes_wasm_502() {
        use super::is_upstream_outage_transient;

        assert!(is_upstream_outage_transient(
            503,
            None,
            "上游返回 503: 该模型服务暂时不可用"
        ));
        assert!(is_upstream_outage_transient(
            530,
            None,
            "上游返回 530: 模型服务暂时不可用，请稍后重试"
        ));
        assert!(is_upstream_outage_transient(504, None, ""));
        assert!(is_upstream_outage_transient(502, None, "bad gateway"));
        assert!(is_upstream_outage_transient(500, None, "Service Unavailable"));
        assert!(!is_upstream_outage_transient(502, None, "Wasm 插件超过资源限制"));
        assert!(!is_upstream_outage_transient(502, None, "超过插件单次调用上限"));
        assert!(!is_upstream_outage_transient(
            503,
            Some("account_model_permissions_unknown"),
            "当前账号的模型权限尚未取得，未使用其他账号的目录代替"
        ));
        assert!(!is_upstream_outage_transient(503, None, "Wasm 插件已关闭"));
        assert!(!is_upstream_outage_transient(
            503,
            None,
            "提供商插件当前不可用，请检查插件状态"
        ));
        assert!(!is_upstream_outage_transient(500, None, "internal prompt error"));
        assert!(is_upstream_outage_transient(
            418,
            None,
            "CodeArts 续期失败（HTTP 418）：CloudWAF"
        ));
    }

    #[test]
    fn dead_account_error_excludes_cloudwaf_and_detects_wrapped_sts5_1806() {
        use super::is_dead_account_error;

        assert!(is_dead_account_error(
            400,
            "CodeArts 续期失败（HTTP 400 / STS5.1806）：invalid refresh token: 'the refresh token has been used'"
        ));
        assert!(is_dead_account_error(
            503,
            "当前账号的模型权限尚未取得，未使用其他账号的目录代替（CodeArts 续期失败（HTTP 400 / STS5.1806）：invalid refresh token: 'the refresh token has been used'）"
        ));
        assert!(!is_dead_account_error(
            418,
            "CodeArts 续期失败（HTTP 418）：<html>CloudWAF</html>"
        ));
        assert!(!is_dead_account_error(
            401,
            "CodeArts 续期失败（HTTP 418）：<html>CloudWAF</html>"
        ));
        assert!(is_dead_account_error(
            401,
            "上游返回 401：[redacted]；自动续期也失败：小浣熊 IAM 登录方式"
        ));
        assert!(is_dead_account_error(
            401,
            "小浣熊 IAM 登录态无效或已过期，请重新网页登录；不能使用旧刷新接口续期"
        ));
        assert!(!is_dead_account_error(
            401,
            "{\"code\":1009,\"credentialScope\":\"model\",\"message\":\"APIG.1009\"}"
        ));
        assert!(is_dead_account_error(
            401,
            "Trae 登录凭据已被拒绝，需要续期或重新登录"
        ));
        assert!(is_dead_account_error(
            406,
            "上游返回 406: 已不在该团队，请重新选择团队或切回个人"
        ));
        assert!(super::is_client_content_policy_rejection(
            403,
            r#"上游返回 403：{"code":81011,"message":"ModelArts.81011: Input text may contain sensitive information."}"#
        ));
        assert!(!super::is_client_content_policy_rejection(
            403,
            "当前使用人数较多，请稍后再试"
        ));
    }

    #[test]
    fn report_attempt_failure_handles_permissions_unknown_sts5_1806_and_cloudwaf() {
        use super::report_attempt_failure;
        use crate::server::core::account_store::store_view::TestVisibleProvidersGuard;
        use crate::server::core::account_store::AccountStore;
        use crate::server::core::auth::AuthService;
        use crate::server::core::upstream::UpstreamService;
        use crate::server::db::Db;
        use crate::server::errors::GatewayError;
        use llm_pool_scheduler::HostAction;
        use serde_json::json;

        crate::test_support::isolated(
            concat!(
                module_path!(),
                "::report_attempt_failure_handles_permissions_unknown_sts5_1806_and_cloudwaf"
            ),
            || {
                let _vis = TestVisibleProvidersGuard::allow(&["codearts"]);
                let dir = tempfile::tempdir().unwrap();
                let db = Db::open(&dir.path().join("sched-codearts-feedback.db")).unwrap();
                let store = AccountStore::with_db(Some(db));

                let mut ids = Vec::new();
                for name in ["ca-unknown", "ca-dead", "ca-waf"] {
                    let id = store
                        .plugin_upsert_account(
                            name,
                            "codearts",
                            name,
                            &json!({
                                "uid": name,
                                "accessToken": format!("at-{name}"),
                                "refreshToken": format!("rt-{name}")
                            }),
                            &json!({}),
                            false,
                        )
                        .unwrap()["id"]
                        .as_str()
                        .unwrap()
                        .to_string();
                    ids.push(id);
                }
                assert_ne!(ids[0], ids[1]);
                assert_ne!(ids[1], ids[2]);
                assert_ne!(ids[0], ids[2]);
                let (id_unknown, id_dead, id_waf) = (&ids[0], &ids[1], &ids[2]);
                let service = UpstreamService::new(store.clone(), AuthService::for_store(store.clone()));
                // Ensure scheduler arena has synced all 3 codearts nodes.
                let _ = service.scheduler_probe(crate::server::logging::now_ms());
                let codearts_counts = || {
                    let sum = service
                        .scheduler
                        .inner
                        .probe_summary(crate::server::logging::now_ms());
                    let prov = sum
                        .providers
                        .iter()
                        .find(|p| p.provider == "codearts")
                        .unwrap();
                    (
                        prov.health_active,
                        prov.health_temp_backoff,
                        prov.health_quarantined,
                    )
                };
                assert_eq!(codearts_counts(), (3, 0, 0));

                // 1. Plain account_model_permissions_unknown cools down the WHOLE account (TempBackoff) without quarantine.
                let err_unknown = GatewayError::with_status(
                    503,
                    "当前账号的模型权限尚未取得，未使用其他账号的目录代替（upstream timeout）",
                )
                .with_code("account_model_permissions_unknown");
                let act_unknown = report_attempt_failure(
                    &service,
                    Some(id_unknown),
                    "deepseek-v4.1-flash",
                    "deepseek-v4.1-flash",
                    "conv-u",
                    60_000,
                    None,
                    &err_unknown,
                );
                assert!(!matches!(act_unknown, HostAction::QuarantineAccount { .. }));
                assert!(!store.needs_relogin(id_unknown));
                assert_eq!(codearts_counts(), (2, 1, 0));

                // 2. Wrapped STS5.1806 inside account_model_permissions_unknown triggers QuarantineAccount (WaveGuard clean).
                let err_dead = GatewayError::with_status(
                    503,
                    "当前账号的模型权限尚未取得，未使用其他账号的目录代替（CodeArts 续期失败（HTTP 400 / STS5.1806）：invalid refresh token: 'the refresh token has been used'）",
                )
                .with_code("account_model_permissions_unknown");
                let act_dead = report_attempt_failure(
                    &service,
                    Some(id_dead),
                    "deepseek-v4.1-flash",
                    "deepseek-v4.1-flash",
                    "conv-d",
                    60_000,
                    None,
                    &err_dead,
                );
                assert!(matches!(act_dead, HostAction::QuarantineAccount { .. }));
                assert!(store.needs_relogin(id_dead));
                assert_eq!(codearts_counts(), (1, 1, 1));

                // 3. HTTP 418 CloudWAF must NOT quarantine healthy accounts; puts node in TempBackoff.
                let err_waf = GatewayError::with_status(
                    418,
                    "CodeArts 续期失败（HTTP 418）：<html>CloudWAF</html>",
                );
                let act_waf = report_attempt_failure(
                    &service,
                    Some(id_waf),
                    "deepseek-v4.1-flash",
                    "deepseek-v4.1-flash",
                    "conv-w",
                    60_000,
                    None,
                    &err_waf,
                );
                assert!(!matches!(act_waf, HostAction::QuarantineAccount { .. }));
                assert!(!store.needs_relogin(id_waf));
                assert_eq!(codearts_counts(), (0, 2, 1));
            },
        );
    }

    #[test]
    fn limiter_blocked_accounts_sync_to_exhausted_and_recover_on_balance_refresh() {
        use crate::server::core::account_store::store_view::TestVisibleProvidersGuard;
        use crate::server::core::account_store::AccountStore;
        use crate::server::core::auth::AuthService;
        use crate::server::core::limiter;
        use crate::server::core::upstream::UpstreamService;
        use crate::server::db::Db;
        use serde_json::json;

        crate::test_support::isolated(
            concat!(
                module_path!(),
                "::limiter_blocked_accounts_sync_to_exhausted_and_recover_on_balance_refresh"
            ),
            || {
                let _vis = TestVisibleProvidersGuard::allow(&["raccoon"]);
                let dir = tempfile::tempdir().unwrap();
                let db = Db::open(&dir.path().join("sched-limiter-exhausted.db")).unwrap();
                let store = AccountStore::with_db(Some(db));

                let mut ids = Vec::new();
                for name in ["rc-low", "rc-high"] {
                    let id = store
                        .plugin_upsert_account(
                            name,
                            "raccoon",
                            name,
                            &json!({ "uid": name, "accessToken": format!("at-{name}") }),
                            &json!({}),
                            false,
                        )
                        .unwrap()["id"]
                        .as_str()
                        .unwrap()
                        .to_string();
                    store
                        .update_account(
                            &id,
                            &json!({
                                "limiterGroups": [{
                                    "enabled": true,
                                    "action": "skip",
                                    "target": "account",
                                    "conditions": [{
                                        "join": "or",
                                        "sourceId": "account",
                                        "source": null,
                                        "models": [],
                                        "metric": "remaining",
                                        "comparison": "lt",
                                        "threshold": 150.0
                                    }]
                                }]
                            }),
                        )
                        .unwrap();
                    ids.push(id);
                }
                let (id_low, id_high) = (&ids[0], &ids[1]);
                limiter::sources::note(id_low, &json!({ "totalLeft": 99.0 }), "");
                limiter::sources::note(id_high, &json!({ "totalLeft": 500.0 }), "");

                let service =
                    UpstreamService::new(store.clone(), AuthService::for_store(store.clone()));
                let bands = || {
                    let sum = service
                        .scheduler
                        .inner
                        .probe_summary(crate::server::logging::now_ms());
                    let prov = sum
                        .providers
                        .iter()
                        .find(|p| p.provider == "raccoon")
                        .unwrap();
                    (prov.band_full, prov.band_exhausted)
                };

                // Initial sync: 99 < 150 limiter threshold must land in Exhausted, 500 in Full.
                let _ = service.scheduler_probe(crate::server::logging::now_ms());
                assert_eq!(bands(), (1, 1));

                // Subsequent balance refresh still below threshold (95 < 150) must NOT bounce out of Exhausted.
                limiter::sources::note(id_low, &json!({ "totalLeft": 95.0 }), "");
                assert_eq!(bands(), (1, 1));

                // Once balance recovers above threshold (250 >= 150), node recovers immediately without waiting for resync.
                limiter::sources::note(id_low, &json!({ "totalLeft": 250.0 }), "");
                assert_eq!(bands(), (2, 0));
            },
        );
    }

    #[test]
    fn persisted_policy_cooldowns_prewarm_scheduler_and_peek_does_not_inflate_dispatched() {
        crate::test_support::isolated(
            concat!(
                module_path!(),
                "::persisted_policy_cooldowns_prewarm_scheduler_and_peek_does_not_inflate_dispatched"
            ),
            || {
                use crate::server::config::error_policy::{
                    CooldownMode, CooldownScope, ErrorAction, ErrorKind, ErrorRule,
                };
                use crate::server::core::account_store::store_view::TestVisibleProvidersGuard;
                use crate::server::core::account_store::AccountStore;
                use crate::server::core::auth::AuthService;
                use crate::server::core::routing;
                use crate::server::core::upstream::route_context::RequestRouting;
                use crate::server::core::upstream::UpstreamService;
                use crate::server::db::Db;
                use serde_json::json;

                let _vis = TestVisibleProvidersGuard::allow(&["autoclaw"]);
                let dir = tempfile::tempdir().unwrap();
                let db = Db::open(&dir.path().join("sched-prewarm.db")).unwrap();
                let store = AccountStore::with_db(Some(db));
                let mut ids = Vec::new();
                for hint in ["ac-1", "ac-2", "ac-3"] {
                    let added = store
                        .plugin_upsert_account(
                            hint,
                            "autoclaw",
                            hint,
                            &json!({ "uid": hint, "accessToken": format!("at-{hint}") }),
                            &json!({}),
                            false,
                        )
                        .unwrap();
                    ids.push(added["id"].as_str().unwrap().to_string());
                }
                let (ac1, ac2, ac3) = (&ids[0], &ids[1], &ids[2]);

                // Persist an account-level cooldown on ac1 and a model-level cooldown on ac2 BEFORE scheduler initializes
                let acc_rule = ErrorRule {
                    id: "bal-acc".into(),
                    name: "Balance".into(),
                    kind: ErrorKind::Balance,
                    statuses: vec![429],
                    code: String::new(),
                    provider: "*".into(),
                    model: String::new(),
                    enabled: true,
                    action: ErrorAction::SwitchAccount,
                    cooldown: CooldownMode::Fixed,
                    fallback_seconds: 600,
                    exponential: false,
                    fallback_cap_seconds: 600,
                    scope: CooldownScope::Account,
                };
                store
                    .mark_policy_cooldown(ac1, "glm-5.3", CooldownScope::Account, 429, None, None, "out", &acc_rule, 0)
                    .unwrap();
                let model_rule = ErrorRule {
                    scope: CooldownScope::Model,
                    ..acc_rule
                };
                store
                    .mark_policy_cooldown(ac2, "glm-5.3", CooldownScope::Model, 429, None, None, "free quota", &model_rule, 0)
                    .unwrap();

                // Fresh UpstreamService simulates cold restart loading persisted cooldowns from DB
                let service =
                    UpstreamService::new(store.clone(), AuthService::for_store(store.clone()));
                let routing_cfg =
                    RequestRouting::capture_request("glm-5.3", &service.store, &json!({}), None, true)
                        .unwrap();
                let keys = routing::CooldownKeys::new("glm-5.3");

                // Read-only peek must pick ac3 and leave total_dispatched == 0
                let peek = super::try_peek_next_fast(&service, &["autoclaw"], &keys, &[], None, &routing_cfg);
                assert_eq!(
                    peek.as_ref().and_then(|o| o.as_ref()).and_then(|v| v["id"].as_str()),
                    Some(ac3.as_str())
                );
                assert_eq!(
                    service.scheduler.inner.probe_summary(crate::server::logging::now_ms()).total_dispatched,
                    0,
                    "try_peek_next_fast must not inflate total_dispatched"
                );

                // Confirmed pick selects ac3 cleanly with total_dispatched == 1 (no rejected-pick inflation!)
                let (picked, lease) = super::try_select_fast(&service, &["autoclaw"], &keys, &[], None, "", &routing_cfg)
                    .unwrap()
                    .unwrap();
                assert_eq!(picked.account_id.as_deref(), Some(ac3.as_str()));
                drop(lease);
                assert_eq!(
                    service.scheduler.inner.probe_summary(crate::server::logging::now_ms()).total_dispatched,
                    1,
                    "confirmed pick must increment total_dispatched by exactly 1"
                );
            },
        );
    }

    #[test]
    fn all_busy_exposes_governance_diagnostics_and_starvation_fallback_rescues_busy_pool() {
        crate::test_support::isolated(
            concat!(
                module_path!(),
                "::all_busy_exposes_governance_diagnostics_and_starvation_fallback_rescues_busy_pool"
            ),
            || {
                use crate::server::core::account_store::store_view::TestVisibleProvidersGuard;
                use crate::server::core::account_store::AccountStore;
                use crate::server::core::auth::AuthService;
                use crate::server::core::routing;
                use crate::server::core::upstream::route_context::RequestRouting;
                use crate::server::core::upstream::UpstreamService;
                use crate::server::db::Db;
                use serde_json::json;

                let _vis = TestVisibleProvidersGuard::allow(&["codearts", "loomy"]);
                let dir = tempfile::tempdir().unwrap();
                let db = Db::open(&dir.path().join("busy-diag.db")).unwrap();
                let store = AccountStore::with_db(Some(db));
                let ca = store
                    .plugin_upsert_account(
                        "ca-idle",
                        "codearts",
                        "ca-idle",
                        &json!({ "uid": "ca-idle", "accessToken": "at-ca" }),
                        &json!({ "nickname": "ca-idle" }),
                        false,
                    )
                    .unwrap()["id"]
                    .as_str()
                    .unwrap()
                    .to_string();
                let lm = store
                    .plugin_upsert_account(
                        "lm-busy",
                        "loomy",
                        "lm-busy",
                        &json!({ "uid": "lm-busy", "accessToken": "at-lm" }),
                        &json!({ "nickname": "lm-busy" }),
                        false,
                    )
                    .unwrap()["id"]
                    .as_str()
                    .unwrap()
                    .to_string();
                store
                    .update_account(&ca, &json!({ "priority": 10, "enabled": true, "maxConcurrent": 2 }))
                    .unwrap();
                store
                    .update_account(&lm, &json!({ "priority": 20, "enabled": true, "maxConcurrent": 1 }))
                    .unwrap();

                let now = crate::server::logging::now_ms();
                let gov = std::sync::Arc::new(
                    crate::server::core::governance::GovernanceEngine::new_at(None, now),
                );
                let model = "deepseek-v4.1-flash";
                for i in 0..8 {
                    gov.record_primary_pick(model, "codearts", now - 5_000 + i * 100);
                }
                for i in 0..2 {
                    gov.record_primary_pick(model, "loomy", now - 5_000 + i * 100);
                }
                gov.share_regulator.set_config_override_for_test(Some(
                    crate::server::core::governance::share_regulator::ShareTargetConfig::parse_kv_value(
                        Some(r#"{"enabled":true,"providers":{"codearts":{"default":50}}}"#),
                    ),
                ));

                let service = UpstreamService::with_governance(
                    store.clone(),
                    AuthService::for_store(store),
                    gov.clone(),
                );
                let routing_cfg =
                    RequestRouting::capture_request(model, &service.store, &json!({}), None, true)
                        .unwrap();
                let keys = routing::CooldownKeys::new(model);

                // First concurrent request occupies loomy's sole concurrency slot.
                let (picked1, lease1) = super::try_select_fast(
                    &service,
                    &["codearts", "loomy"],
                    &keys,
                    &[],
                    None,
                    "c1",
                    &routing_cfg,
                )
                .unwrap()
                .unwrap();
                assert_eq!(picked1.provider, "loomy");

                // Second concurrent request while codearts has allowFallbackWhenStarved=false ->
                // 503 account_busy with governance diagnostic citing share-blocked codearts.
                let busy_err = super::try_select_fast(
                    &service,
                    &["codearts", "loomy"],
                    &keys,
                    &[],
                    None,
                    "c2",
                    &routing_cfg,
                )
                .unwrap()
                .err()
                .expect("strict share cap must return account_busy when loomy is full");
                assert_eq!(busy_err.status_code, 503);
                assert_eq!(busy_err.code.as_deref(), Some("account_busy"));
                assert!(
                    busy_err.message.contains("份额阻断=codearts"),
                    "diagnostic must surface share-blocked provider, got: {}",
                    busy_err.message
                );

                // Flip allowFallbackWhenStarved=true -> second concurrent request immediately
                // fails open onto idle codearts instead of 503 account_busy.
                gov.share_regulator.set_config_override_for_test(Some(
                    crate::server::core::governance::share_regulator::ShareTargetConfig::parse_kv_value(
                        Some(r#"{"enabled":true,"providers":{"codearts":{"default":50,"allowFallbackWhenStarved":true}}}"#),
                    ),
                ));
                let (picked2, lease2) = super::try_select_fast(
                    &service,
                    &["codearts", "loomy"],
                    &keys,
                    &[],
                    None,
                    "c2",
                    &routing_cfg,
                )
                .unwrap()
                .expect("starvation fallback must rescue concurrent request on idle codearts");
                assert_eq!(picked2.provider, "codearts");
                assert_eq!(picked2.account_id.as_deref(), Some(ca.as_str()));

                drop(lease2);
                drop(lease1);
            },
        );
    }

    #[test]
    fn settle_guards_stream_aborted_and_large_payload_without_false_success_or_punishment() {
        use super::{GatewayScheduler, SchedulerSettleContext};
        use crate::server::api::pipeline::STREAM_ABORTED;
        use llm_pool_scheduler::NodeDescriptor;

        let sched = GatewayScheduler::new_registered();
        sched.inner.sync_nodes(
            &[
                NodeDescriptor::new("mm-0", "minimax-code"),
                NodeDescriptor::new("mm-1", "minimax-code"),
            ],
            1_000,
        );

        let small_ctx = SchedulerSettleContext {
            scheduler: sched.clone(),
            request_model: "minimax-m3.1-flash".into(),
            sticky_key: "sess-1688".into(),
            sticky_ttl_ms: 60_000,
            request_body_bytes: 2_048,
            skip_sticky_bind: std::sync::atomic::AtomicBool::new(false),
        };
        // Seed sticky + clean fast baseline
        small_ctx.settle("mm-0", 200, Some(2_000), 3_000, 206, 14, 0, None, None, 10_000);
        assert_eq!(
            sched.inner.sticky_snapshot(Some("minimax-m3.1-flash"), 10_500).len(),
            1
        );

        // 1) Quick client cancel (< 25s) with STREAM_ABORTED -> NeutralAbort (no slow cooldown)
        small_ctx.settle(
            "mm-0",
            200,
            Some(2_000),
            2_500,
            0,
            0,
            0,
            None,
            Some(STREAM_ABORTED),
            12_000,
        );
        assert_eq!(
            sched
                .inner
                .probe_summary(12_500)
                .providers
                .iter()
                .find(|p| p.provider == "minimax-code")
                .unwrap()
                .health_slow_cooldown,
            0
        );

        // 2) Large-body (>= 256 KiB) abort at 58s -> NeutralAbort (never punishes healthy account)
        let large_ctx = SchedulerSettleContext {
            scheduler: sched.clone(),
            request_model: "minimax-m3.1-flash".into(),
            sticky_key: "sess-huge".into(),
            sticky_ttl_ms: 60_000,
            request_body_bytes: 1_500_000,
            skip_sticky_bind: std::sync::atomic::AtomicBool::new(false),
        };
        for i in 0..3 {
            large_ctx.settle(
                "mm-0",
                200,
                Some(58_000),
                58_000,
                0,
                0,
                0,
                None,
                Some(STREAM_ABORTED),
                15_000 + i * 1_000,
            );
        }
        assert_eq!(
            sched
                .inner
                .probe_summary(18_500)
                .providers
                .iter()
                .find(|p| p.provider == "minimax-code")
                .unwrap()
                .health_slow_cooldown,
            0
        );

        // 3) Two consecutive small-body zero-token 30s STREAM_ABORTED stalls ->
        //    1st breaks sticky, 2nd puts (mm-0, minimax-m3.1-flash) into model slow cooldown,
        //    and a subsequent quick client cancel MUST NOT wipe the cooldown via fake Success!
        small_ctx.settle(
            "mm-0",
            200,
            Some(30_200),
            30_200,
            0,
            0,
            0,
            None,
            Some(STREAM_ABORTED),
            20_000,
        );
        assert!(
            sched
                .inner
                .sticky_snapshot(Some("minimax-m3.1-flash"), 20_500)
                .is_empty(),
            "first 30s zero-token STREAM_ABORTED must break sticky"
        );
        small_ctx.settle(
            "mm-0",
            200,
            Some(31_500),
            31_500,
            0,
            0,
            0,
            None,
            Some(STREAM_ABORTED),
            25_000,
        );
        assert_eq!(
            sched
                .inner
                .probe_summary(26_000)
                .providers
                .iter()
                .find(|p| p.provider == "minimax-code")
                .unwrap()
                .health_slow_cooldown,
            1
        );
        // Quick abort with low TTFT must NOT wipe the slow cooldown via fake Success
        small_ctx.settle(
            "mm-0",
            200,
            Some(1_500),
            2_000,
            0,
            0,
            0,
            None,
            Some(STREAM_ABORTED),
            27_000,
        );
        assert_eq!(
            sched
                .inner
                .probe_summary(27_500)
                .providers
                .iter()
                .find(|p| p.provider == "minimax-code")
                .unwrap()
                .health_slow_cooldown,
            1,
            "STREAM_ABORTED must never be settled as fast Success"
        );
    }

    #[test]
    fn settle_fast_ttft_midstream_abort_does_not_poison_ewma_or_break_sticky() {
        use super::{GatewayScheduler, SchedulerSettleContext};
        use crate::server::api::pipeline::STREAM_ABORTED;
        use crate::server::core::upstream::stall::IDLE_TIMEOUT_PREFIX;
        use llm_pool_scheduler::NodeDescriptor;

        let sched = GatewayScheduler::new_registered();
        sched.inner.sync_nodes(&[NodeDescriptor::new("ac-0", "autoclaw")], 1_000);

        let ctx = SchedulerSettleContext {
            scheduler: sched.clone(),
            request_model: "glm-5.3".into(),
            sticky_key: "sess-autoclaw".into(),
            sticky_ttl_ms: 120_000,
            request_body_bytes: 8_192,
            skip_sticky_bind: std::sync::atomic::AtomicBool::new(false),
        };
        // Seed fast baseline (~900ms TTFT) + sticky session
        ctx.settle("ac-0", 200, Some(900), 4_000, 1_000, 200, 800, None, None, 10_000);
        assert_eq!(sched.inner.sticky_snapshot(Some("glm-5.3"), 10_500).len(), 1);

        // 5 consecutive mid-stream aborts where TTFT was fast (950ms) and final usage chunk
        // never arrived (completion_tokens == 0, duration == 35s): MUST settle as NeutralAbort!
        for i in 0..5 {
            ctx.settle(
                "ac-0",
                200,
                Some(950),
                35_000,
                0,
                0,
                0,
                None,
                Some(STREAM_ABORTED),
                15_000 + i * 2_000,
            );
        }
        assert_eq!(
            sched.inner.sticky_snapshot(Some("glm-5.3"), 26_000).len(),
            1,
            "fast-TTFT mid-stream STREAM_ABORTED must preserve sticky binding"
        );
        let summary_mid = sched.inner.probe_summary(26_000);
        let ac_mid = summary_mid.providers.iter().find(|p| p.provider == "autoclaw").unwrap();
        assert_eq!(ac_mid.health_slow_cooldown, 0, "must not slow-cool healthy fast-TTFT node");
        assert!(
            ac_mid.mean_ewma_ttft_ms < 2_000.0,
            "ewma_ttft_ms must stay near 900ms, got {}",
            ac_mid.mean_ewma_ttft_ms
        );

        // True server-detected mid-stream hang (408 IDLE_TIMEOUT after fast 950ms TTFT):
        // MUST break sticky binding, MUST NOT poison ewma_ttft_ms with 95_000ms total duration!
        let hung_err = format!("{IDLE_TIMEOUT_PREFIX}(90秒)");
        ctx.settle(
            "ac-0",
            408,
            Some(950),
            95_000,
            0,
            0,
            0,
            None,
            Some(&hung_err),
            30_000,
        );
        assert!(
            sched.inner.sticky_snapshot(Some("glm-5.3"), 30_500).is_empty(),
            "408 hung stream must break sticky binding"
        );
        let summary_hung = sched.inner.probe_summary(30_500);
        let ac_hung = summary_hung.providers.iter().find(|p| p.provider == "autoclaw").unwrap();
        assert!(
            ac_hung.mean_ewma_ttft_ms < 2_000.0,
            "408 mid-stream hang after fast TTFT must not pollute ewma_ttft_ms, got {}",
            ac_hung.mean_ewma_ttft_ms
        );
    }

    #[test]
    fn wasm_plugin_protocol_error_maps_to_neutral_abort_without_probation() {
        crate::test_support::isolated(
            concat!(
                module_path!(),
                "::wasm_plugin_protocol_error_maps_to_neutral_abort_without_probation"
            ),
            || {
                use crate::server::core::account_store::store_view::TestVisibleProvidersGuard;
                use crate::server::core::account_store::AccountStore;
                use crate::server::core::auth::AuthService;
                use crate::server::core::upstream::UpstreamService;
                use crate::server::db::Db;
                use crate::server::errors::GatewayError;
                use serde_json::json;

                let _vis = TestVisibleProvidersGuard::allow(&["trae"]);
                let dir = tempfile::tempdir().unwrap();
                let db = Db::open(&dir.path().join("wasm-neutral.db")).unwrap();
                let store = AccountStore::with_db(Some(db));
                let trae_id = store
                    .plugin_upsert_account(
                        "trae-1",
                        "trae",
                        "trae-1",
                        &json!({ "uid": "trae-1", "accessToken": "at-trae" }),
                        &json!({ "nickname": "trae-1" }),
                        false,
                    )
                    .unwrap()["id"]
                    .as_str()
                    .unwrap()
                    .to_string();
                store
                    .update_account(&trae_id, &json!({ "priority": 10, "enabled": true, "maxConcurrent": 2 }))
                    .unwrap();
                let service = UpstreamService::new(store.clone(), AuthService::for_store(store));
                let now = crate::server::logging::now_ms();
                service.scheduler.rebuild_descriptors(&service.store, 1, 1, now);

                let err = GatewayError::with_status(502, "Wasm 插件超过资源限制或返回了无效消息")
                    .with_code("plugin_protocol_error");
                for _ in 0..5 {
                    super::report_attempt_failure(
                        &service,
                        Some(&trae_id),
                        "deepseek-v4.1-flash",
                        "deepseek-v4.1-flash-max",
                        "sess-1",
                        300_000,
                        None,
                        &err,
                    );
                }
                let snap = service.scheduler.inner.probe_summary(now + 6_000);
                let trae = snap.providers.iter().find(|p| p.provider == "trae").unwrap();
                assert_eq!(trae.health_active, 1, "local WASM protocol error must keep account Active");
                assert_eq!(trae.health_probation, 0, "local WASM protocol error must not demote to Probation");
                assert_eq!(trae.health_temp_backoff, 0);
            },
        );
    }
}
