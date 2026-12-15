//! `llm-pool-scheduler` — Standalone, zero-IO multi-provider account pool scheduler.
//!
//! Designed for high-concurrency LLM aggregation gateways (thousands of heterogeneous accounts)
//! and two-phase mathematical optimization research:
//! - **O(1) Sticky Fast-Path & O(k) Sampled Load Balancing**: Eliminates per-request $O(N)$ full-pool scans,
//!   JSON cloning, and global lock contention.
//! - **Atomic Global Concurrency Leases**: Guarantees per-account in-flight count strictly respects
//!   `max_concurrent` across all protocol streams and routing groups.
//! - **4-Band Quota Hysteresis**: Smoothly transitions accounts across `Full -> Throttle -> DrainOnly -> Exhausted`
//!   with asymmetric recovery thresholds ($B^\uparrow > B^\downarrow$) to preserve prompt cache stickiness
//!   while preventing boundary oscillation.
//! - **5-State Health FSM + Per-Attempt TTFT Rescue + Channel WaveGuard**: Isolates slow or dead accounts
//!   without mass-disabling pools during upstream or proxy outages.

pub mod channel_health;
pub mod dynamic_weight;
pub mod health;
pub mod hysteresis;
pub mod policy;
pub mod replay;
pub mod sticky;
mod swrr;
pub mod types;

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

pub use channel_health::{
    ChannelDisposition, ChannelHealthConfig, ChannelHealthController, ChannelTransition,
    DemoteReason,
};
pub use dynamic_weight::{DynamicWeightConfig, UtilBand};
pub use health::{HealthConfig, HealthState, WaveGuard};
pub use hysteresis::{QuotaBand, QuotaHysteresisConfig};
pub use policy::{
    HysteresisLoadBalancePolicy, HysteresisPolicyConfig, PrimalDualCongestionPolicy,
    SchedulingPolicy,
};
pub use sticky::{build_isolated_sticky_key, ShardedStickyTable, StickyEntrySnapshot};
pub use types::{
    AttemptFeedback, AttemptFeedbackKind, ChannelHealthProbeSummary, ChannelWeightProbeSummary,
    DecisionTelemetry, HostAction, NodeDescriptor, NodeRuntimeView, PoolProbeSummary,
    ProviderProbeSummary, ProviderRouteSpec, ProviderRuntimeView, ProxyGroupProbeSummary,
    RejectReason, ScheduleDecision, ScheduleRequest, SlotId, SwrrCommit,
};

#[derive(Debug)]
struct QuotaRuntime {
    config: QuotaHysteresisConfig,
    band: QuotaBand,
    ratio: f64,
    remaining: Option<f64>,
    total: Option<f64>,
    dual_shadow_price: f64,
}

impl QuotaRuntime {
    fn from_descriptor(desc: &NodeDescriptor, default_cfg: &QuotaHysteresisConfig) -> Self {
        let cfg = desc
            .quota_config
            .as_ref()
            .unwrap_or(default_cfg)
            .sanitized();
        let ratio = desc
            .initial_remaining_quota
            .and_then(|rem| cfg.normalize_quota(rem, desc.initial_total_quota))
            .unwrap_or(1.0);
        let band = if desc.initial_remaining_quota.is_some() {
            cfg.transition(QuotaBand::Full, ratio)
        } else {
            QuotaBand::Full
        };
        Self {
            config: cfg,
            band,
            ratio,
            remaining: desc.initial_remaining_quota,
            total: desc.initial_total_quota,
            dual_shadow_price: 0.0,
        }
    }
}

struct NodeSlot {
    slot_id: SlotId,
    /// Immutable ID for lifetime of slot.
    id: String,
    meta: RwLock<NodeDescriptor>,
    /// Strictly atomic global per-account in-flight lease counter (0028 invariant).
    inflight: AtomicU32,
    dispatched: AtomicU64,
    health: Mutex<health::NodeHealthRuntime>,
    quota: Mutex<QuotaRuntime>,
}

impl NodeSlot {
    fn new(slot_id: SlotId, desc: NodeDescriptor, default_quota: &QuotaHysteresisConfig) -> Self {
        let id = desc.id.clone();
        let quota = QuotaRuntime::from_descriptor(&desc, default_quota);
        Self {
            slot_id,
            id,
            meta: RwLock::new(desc),
            inflight: AtomicU32::new(0),
            dispatched: AtomicU64::new(0),
            health: Mutex::new(health::NodeHealthRuntime::default()),
            quota: Mutex::new(quota),
        }
    }

    /// Atomically reserves 1 in-flight slot iff `inflight < effective_cap` (`0` = unlimited).
    fn try_acquire_slot(
        &self,
        max_concurrent: u32,
        is_probation: bool,
        commit_dispatch: bool,
    ) -> Option<u32> {
        let effective_cap = if is_probation {
            1
        } else {
            max_concurrent
        };
        loop {
            let cur = self.inflight.load(Ordering::Acquire);
            if effective_cap > 0 && cur >= effective_cap {
                return None;
            }
            if self
                .inflight
                .compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                if commit_dispatch {
                    self.dispatched.fetch_add(1, Ordering::Relaxed);
                }
                return Some(cur + 1);
            }
        }
    }

    #[inline]
    fn record_dispatch(&self) {
        self.dispatched.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    fn release_slot(&self) {
        let mut cur = self.inflight.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_sub(1);
            match self.inflight.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }
}

#[derive(Default)]
struct ArenaIndex {
    slots: Vec<Arc<NodeSlot>>,
    by_id: HashMap<String, SlotId>,
    /// Provider -> PriorityTier (ascending) -> dense list of SlotIds.
    by_provider_tiers: HashMap<String, BTreeMap<i32, Vec<SlotId>>>,
    /// Provider -> ProxyGroup -> count of enabled+credentialed routable nodes.
    provider_proxy_capacities: HashMap<String, HashMap<String, usize>>,
    /// Provider -> total routable nodes carrying a non-empty `proxy_group`.
    provider_grouped_total: HashMap<String, usize>,
}

/// Two-bucket 60-second sliding-window dispatch estimator (30s buckets).
#[derive(Debug, Default)]
struct ProxyWindow {
    bucket_id: i64,
    cur_count: u64,
    prev_count: u64,
}

impl ProxyWindow {
    fn advance(&mut self, now_ms: i64) -> i64 {
        const BUCKET_MS: i64 = 30_000;
        let cur_bucket = now_ms.div_euclid(BUCKET_MS);
        let elapsed = now_ms.rem_euclid(BUCKET_MS);
        if self.bucket_id == 0 && self.cur_count == 0 && self.prev_count == 0 {
            self.bucket_id = cur_bucket;
        } else if cur_bucket > self.bucket_id {
            let diff = cur_bucket - self.bucket_id;
            self.prev_count = if diff == 1 { self.cur_count } else { 0 };
            self.cur_count = 0;
            self.bucket_id = cur_bucket;
        }
        elapsed
    }

    fn record(&mut self, now_ms: i64) {
        self.advance(now_ms);
        self.cur_count = self.cur_count.saturating_add(1);
    }

    fn estimate(&mut self, now_ms: i64) -> f64 {
        const BUCKET_MS: f64 = 30_000.0;
        let elapsed = self.advance(now_ms);
        let prev_weight = (1.0 - (elapsed as f64 / BUCKET_MS)).clamp(0.0, 1.0);
        (self.cur_count as f64) + (self.prev_count as f64) * prev_weight
    }
}

/// Shared live counter for a `(provider, proxy_group)` egress endpoint.
struct ProxyGroupCounter {
    inflight: AtomicU32,
    dispatched: AtomicU64,
    window: Mutex<ProxyWindow>,
}

impl ProxyGroupCounter {
    fn new() -> Self {
        Self {
            inflight: AtomicU32::new(0),
            dispatched: AtomicU64::new(0),
            window: Mutex::new(ProxyWindow::default()),
        }
    }

    fn acquire(&self, now_ms: i64, commit_dispatch: bool) {
        self.inflight.fetch_add(1, Ordering::AcqRel);
        if commit_dispatch {
            self.record_dispatch(now_ms);
        }
    }

    fn record_dispatch(&self, now_ms: i64) {
        self.dispatched.fetch_add(1, Ordering::Relaxed);
        self.window
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .record(now_ms);
    }

    fn release(&self) {
        let mut cur = self.inflight.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_sub(1);
            match self.inflight.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }

    fn inflight(&self) -> u32 {
        self.inflight.load(Ordering::Acquire)
    }

    fn dispatched(&self) -> u64 {
        self.dispatched.load(Ordering::Relaxed)
    }

    fn recent_60s(&self, now_ms: i64) -> f64 {
        self.window
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .estimate(now_ms)
    }
}

#[derive(Clone, Default)]
struct ProxyGroupLive {
    inflight: u32,
    recent_60s: f64,
    capacity_share: f64,
    counter: Option<Arc<ProxyGroupCounter>>,
}

#[derive(Clone, Default)]
struct ProviderProxySnapshot {
    group_count: u32,
    total_inflight: u32,
    total_recent_60s: f64,
    groups: HashMap<String, ProxyGroupLive>,
}

/// RAII concurrency lease guard guaranteeing every scheduled request decrements `inflight` on drop.
pub struct ConcurrencyLease {
    slot: Option<Arc<NodeSlot>>,
    proxy_counter: Option<Arc<ProxyGroupCounter>>,
    dispatch_committed: bool,
}

impl std::fmt::Debug for ConcurrencyLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConcurrencyLease")
            .field("node_id", &self.node_id())
            .finish()
    }
}

impl ConcurrencyLease {
    pub fn empty() -> Self {
        Self {
            slot: None,
            proxy_counter: None,
            dispatch_committed: false,
        }
    }

    pub fn node_id(&self) -> Option<&str> {
        self.slot.as_ref().map(|s| s.id.as_str())
    }

    /// Commits deferred dispatch counters (`slot.dispatched`, `proxy_group.dispatched`, 60s window)
    /// once caller-side validation confirms this lease will actually dispatch an upstream request.
    /// Idempotent and no-op if already committed or released.
    pub fn commit_dispatch(&mut self, now_ms: i64) {
        if self.dispatch_committed {
            return;
        }
        if let Some(slot) = &self.slot {
            slot.record_dispatch();
            if let Some(pc) = &self.proxy_counter {
                pc.record_dispatch(now_ms);
            }
            self.dispatch_committed = true;
        }
    }

    /// Releases the current slot early (idempotent).
    pub fn release(&mut self) {
        if let Some(slot) = self.slot.take() {
            slot.release_slot();
        }
        if let Some(pc) = self.proxy_counter.take() {
            pc.release();
        }
    }
}

impl Drop for ConcurrencyLease {
    fn drop(&mut self) {
        if let Some(slot) = self.slot.take() {
            slot.release_slot();
        }
        if let Some(pc) = self.proxy_counter.take() {
            pc.release();
        }
    }
}

/// Configuration bundle for [`Scheduler`].
#[derive(Clone, Debug, Default)]
pub struct SchedulerConfig {
    pub quota: QuotaHysteresisConfig,
    pub health: HealthConfig,
    pub channel_health: ChannelHealthConfig,
    pub dynamic_weight: DynamicWeightConfig,
    pub sticky_capacity: usize,
    /// Step size $\eta \ge 0$ for online dual shadow price pacing (`0.01` default).
    pub dual_step_size: f64,
}

/// Standalone, thread-safe account pool scheduler parameterized by [`SchedulingPolicy`].
pub struct Scheduler<P: SchedulingPolicy = HysteresisLoadBalancePolicy> {
    arena: RwLock<ArenaIndex>,
    sticky: ShardedStickyTable,
    wave_guard: WaveGuard,
    channel_health: ChannelHealthController,
    proxy_counters: RwLock<HashMap<(String, String), Arc<ProxyGroupCounter>>>,
    provider_ttft: RwLock<HashMap<String, f64>>,
    policy: RwLock<P>,
    config: RwLock<SchedulerConfig>,
    rr_cursor: AtomicU64,
    swrr: Mutex<swrr::SwrrTable>,
    dynamic_weights: Mutex<dynamic_weight::DynamicWeightTable>,
}

impl Default for Scheduler<HysteresisLoadBalancePolicy> {
    fn default() -> Self {
        Self::new(
            HysteresisLoadBalancePolicy::default(),
            SchedulerConfig {
                quota: QuotaHysteresisConfig::default(),
                health: HealthConfig::default(),
                channel_health: ChannelHealthConfig::default(),
                dynamic_weight: DynamicWeightConfig::default(),
                sticky_capacity: 131_072,
                dual_step_size: 0.01,
            },
        )
    }
}

impl<P: SchedulingPolicy> Scheduler<P> {
    pub fn new(policy: P, mut config: SchedulerConfig) -> Self {
        if config.sticky_capacity == 0 {
            config.sticky_capacity = 131_072;
        }
        config.quota = config.quota.sanitized();
        let sticky = ShardedStickyTable::with_capacity(config.sticky_capacity);
        let channel_health = ChannelHealthController::new(config.channel_health.clone());
        Self {
            arena: RwLock::new(ArenaIndex::default()),
            sticky,
            wave_guard: WaveGuard::new(),
            channel_health,
            proxy_counters: RwLock::new(HashMap::new()),
            provider_ttft: RwLock::new(HashMap::new()),
            policy: RwLock::new(policy),
            config: RwLock::new(config),
            rr_cursor: AtomicU64::new(0),
            swrr: Mutex::new(swrr::SwrrTable::default()),
            dynamic_weights: Mutex::new(dynamic_weight::DynamicWeightTable::default()),
        }
    }

    pub fn channel_health(&self) -> &ChannelHealthController {
        &self.channel_health
    }

    /// Commits a deferred Smooth-WRR pick returned in [`ScheduleDecision::swrr_commit`]
    /// after caller-side post-checks succeed.
    pub fn commit_swrr(&self, commit: &SwrrCommit) {
        self.swrr
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .commit(commit);
    }

    /// Resets Smooth-WRR and dynamic effective-weight state globally (`None`) or for a single model (`Some(model)`).
    pub fn clear_swrr(&self, model: Option<&str>) {
        self.swrr
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear(model);
        self.dynamic_weights
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear(model);
    }

    /// Returns aggregate currently routable concurrency slots and active in-flight count
    /// `(avail_slots, avail_inflight)` across `providers` for `model`, excluding governance-blocked,
    /// soft-drained, cooling, quarantined, and `DrainOnly`/`Exhausted` accounts.
    pub fn active_capacity_summary(
        &self,
        providers: &[&str],
        model: &str,
        route_excluded_ids: Option<&std::collections::HashSet<String>>,
        soft_drain_ids: Option<&std::collections::HashSet<String>>,
        now_ms: i64,
    ) -> (u32, u32) {
        let arena = self.arena.read().unwrap_or_else(|e| e.into_inner());
        let mut avail_slots = 0u32;
        let mut avail_inflight = 0u32;
        for &prov in providers {
            let sample = measure_provider_capacity(
                &arena,
                prov,
                model,
                &[],
                route_excluded_ids,
                None,
                soft_drain_ids,
                now_ms,
            );
            avail_slots = avail_slots.saturating_add(sample.avail_slots);
            avail_inflight = avail_inflight.saturating_add(sample.avail_inflight);
        }
        (avail_slots, avail_inflight)
    }

    /// Incrementally synchronizes the node registry while preserving live in-flight counts,
    /// EWMA TTFT statistics, health states, and 4-band quota hysteresis states for existing nodes!
    pub fn sync_nodes(&self, descriptors: &[NodeDescriptor], _now_ms: i64) {
        // Pre-populate per-(provider, proxy_group) counters BEFORE acquiring arena.write(),
        // keeping proxy_counters and arena locks strictly non-nested during sync.
        {
            let mut missing: Vec<(String, String)> = Vec::new();
            {
                let existing = self.proxy_counters.read().unwrap_or_else(|e| e.into_inner());
                for desc in descriptors {
                    if !desc.proxy_group.is_empty() && !desc.provider.is_empty() {
                        let has = existing
                            .get(&(desc.provider.clone(), desc.proxy_group.clone()))
                            .is_some();
                        if !has {
                            missing.push((desc.provider.clone(), desc.proxy_group.clone()));
                        }
                    }
                }
            }
            if !missing.is_empty() {
                let mut counters = self.proxy_counters.write().unwrap_or_else(|e| e.into_inner());
                for (provider, proxy_group) in missing {
                    counters
                        .entry((provider, proxy_group))
                        .or_insert_with(|| Arc::new(ProxyGroupCounter::new()));
                }
            }
        }

        let default_quota = self
            .config
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .quota
            .clone();
        let mut arena = self.arena.write().unwrap_or_else(|e| e.into_inner());
        let mut by_provider_tiers: HashMap<String, BTreeMap<i32, Vec<SlotId>>> = HashMap::new();
        let mut provider_proxy_capacities: HashMap<String, HashMap<String, usize>> = HashMap::new();
        let mut provider_grouped_total: HashMap<String, usize> = HashMap::new();

        for desc in descriptors {
            let slot_id = if let Some(&existing_id) = arena.by_id.get(&desc.id) {
                let slot = &arena.slots[existing_id.0 as usize];
                let was_re_enabled = {
                    let mut meta = slot.meta.write().unwrap_or_else(|e| e.into_inner());
                    let became_valid = (!meta.enabled || !meta.has_credentials)
                        && desc.enabled
                        && desc.has_credentials;
                    *meta = desc.clone();
                    became_valid
                };
                if was_re_enabled {
                    let mut h = slot.health.lock().unwrap_or_else(|e| e.into_inner());
                    if matches!(h.state, HealthState::Quarantined) {
                        h.state = HealthState::Probation;
                        h.quarantine_reason = None;
                        h.failure_streak = 0;
                    }
                }
                if let Some(rem) = desc.initial_remaining_quota {
                    let mut q = slot.quota.lock().unwrap_or_else(|e| e.into_inner());
                    let prev_band = q.band;
                    if let Some(custom) = &desc.quota_config {
                        q.config = custom.sanitized();
                    }
                    q.remaining = Some(rem);
                    if desc.initial_total_quota.is_some() {
                        q.total = desc.initial_total_quota;
                    }
                    if let Some(ratio) = q.config.normalize_quota(rem, q.total) {
                        q.ratio = ratio;
                        q.band = q.config.transition(q.band, ratio);
                    } else if matches!(q.band, QuotaBand::Exhausted) && rem.is_finite() && rem > 0.0
                    {
                        // Positive refreshed balance without a total denominator must not stay permanently
                        // trapped in `Exhausted`: recover conservatively to `Throttle` + `Probation`.
                        q.band = QuotaBand::Throttle;
                        q.ratio = q.config.b2_up.clamp(0.10, 0.50);
                    }
                    if matches!(prev_band, QuotaBand::Exhausted)
                        && !matches!(q.band, QuotaBand::Exhausted)
                    {
                        let mut h = slot.health.lock().unwrap_or_else(|e| e.into_inner());
                        if matches!(h.state, HealthState::Active) {
                            h.state = HealthState::Probation;
                        }
                    }
                }
                existing_id
            } else {
                let next_id = SlotId(arena.slots.len() as u32);
                let slot = Arc::new(NodeSlot::new(next_id, desc.clone(), &default_quota));
                arena.slots.push(slot);
                arena.by_id.insert(desc.id.clone(), next_id);
                next_id
            };

            if desc.enabled && desc.has_credentials {
                by_provider_tiers
                    .entry(desc.provider.clone())
                    .or_default()
                    .entry(desc.priority_tier)
                    .or_default()
                    .push(slot_id);
                if !desc.proxy_group.is_empty() {
                    *provider_proxy_capacities
                        .entry(desc.provider.clone())
                        .or_default()
                        .entry(desc.proxy_group.clone())
                        .or_insert(0) += 1;
                    *provider_grouped_total
                        .entry(desc.provider.clone())
                        .or_insert(0) += 1;
                }
            }
        }
        arena.by_provider_tiers = by_provider_tiers;
        arena.provider_proxy_capacities = provider_proxy_capacities;
        arena.provider_grouped_total = provider_grouped_total;
    }

    /// Updates an account's real-time quota reading (e.g. from background usage query, checkin, or response header),
    /// advancing the 4-band hysteresis state machine (`Full <-> Throttle <-> DrainOnly <-> Exhausted`).
    pub fn update_quota(&self, node_id: &str, remaining: f64, total: Option<f64>) -> Option<QuotaBand> {
        let arena = self.arena.read().unwrap_or_else(|e| e.into_inner());
        let &slot_id = arena.by_id.get(node_id)?;
        let slot = &arena.slots[slot_id.0 as usize];
        let mut q = slot.quota.lock().unwrap_or_else(|e| e.into_inner());
        let previous_band = q.band;
        q.remaining = Some(remaining);
        if total.is_some() {
            q.total = total;
        }
        if let Some(ratio) = q.config.normalize_quota(remaining, q.total) {
            q.ratio = ratio;
            q.band = q.config.transition(q.band, ratio);
            if matches!(previous_band, QuotaBand::Exhausted) && !matches!(q.band, QuotaBand::Exhausted) {
                // Recovered across upward hysteresis threshold B2_up / B1_up -> enter half-open Probation!
                let mut h = slot.health.lock().unwrap_or_else(|e| e.into_inner());
                if matches!(h.state, HealthState::Active) {
                    h.state = HealthState::Probation;
                }
            }
        }
        Some(q.band)
    }

    /// Immediately clears in-memory rate-limit / temporary backoff cooldowns for `node_id`
    /// when the host store explicitly clears a rate limit (`clear_rate_limit` / `clear_all_rate_limits`).
    pub fn clear_cooldown(&self, node_id: &str, model: Option<&str>) -> bool {
        let arena = self.arena.read().unwrap_or_else(|e| e.into_inner());
        let Some(&slot_id) = arena.by_id.get(node_id) else {
            return false;
        };
        let slot = &arena.slots[slot_id.0 as usize];
        let mut h = slot.health.lock().unwrap_or_else(|e| e.into_inner());
        match model.filter(|m| !m.is_empty()) {
            Some(m) => {
                // Remove exact model key; if absent (e.g. request used a model alias while store cleared wire_model),
                // clear cached model cooldowns so host store remains authoritative on subsequent picks.
                let removed_rate = h.model_cooldowns.remove(m).is_some();
                let removed_slow = h.model_slow_cooldowns.remove(m).is_some();
                h.model_slow_streaks.remove(m);
                if !removed_rate && !removed_slow {
                    h.model_cooldowns.clear();
                    h.model_slow_cooldowns.clear();
                    h.model_slow_streaks.clear();
                }
                h.slow_streak = h.model_slow_streaks.values().copied().max().unwrap_or(0);
            }
            None => {
                h.model_cooldowns.clear();
                h.model_slow_cooldowns.clear();
                h.model_slow_streaks.clear();
                h.slow_streak = 0;
            }
        }
        if h.model_cooldowns.is_empty()
            && h.model_slow_cooldowns.is_empty()
            && matches!(h.state, HealthState::TempBackoff | HealthState::SlowCooldown)
        {
            h.state = HealthState::Active;
            h.state_until_ms = 0;
            h.failure_streak = 0;
            h.slow_streak = 0;
        }
        true
    }

    /// Immediately clears in-memory temporary cooldowns across all nodes belonging to `provider`.
    pub fn clear_provider_cooldowns(&self, provider: &str) {
        let arena = self.arena.read().unwrap_or_else(|e| e.into_inner());
        let Some(tiers) = arena.by_provider_tiers.get(provider) else {
            return;
        };
        for slot_ids in tiers.values() {
            for &slot_id in slot_ids {
                let slot = &arena.slots[slot_id.0 as usize];
                let mut h = slot.health.lock().unwrap_or_else(|e| e.into_inner());
                h.model_cooldowns.clear();
                h.model_slow_cooldowns.clear();
                h.model_slow_streaks.clear();
                h.slow_streak = 0;
                if matches!(h.state, HealthState::TempBackoff | HealthState::SlowCooldown) {
                    h.state = HealthState::Active;
                    h.state_until_ms = 0;
                    h.failure_streak = 0;
                }
            }
        }
    }

    /// Read-only lookup of the provider currently bound to `(sticky_key, model)` if alive and statically routable.
    /// Does NOT refresh sticky TTL or mutate state.
    pub fn sticky_provider_for(
        &self,
        sticky_key: &str,
        model: &str,
        now_ms: i64,
    ) -> Option<String> {
        let (slot_id, node_id) = self.sticky.peek_slot(sticky_key, model, now_ms)?;
        let arena = self.arena.read().unwrap_or_else(|e| e.into_inner());
        let slot = arena
            .slots
            .get(slot_id.0 as usize)
            .filter(|s| s.id == node_id)
            .or_else(|| {
                arena
                    .by_id
                    .get(&node_id)
                    .and_then(|sid| arena.slots.get(sid.0 as usize))
            })?;
        let meta = slot.meta.read().unwrap_or_else(|e| e.into_inner());
        if !meta.is_routable_static(now_ms) {
            return None;
        }
        if self
            .channel_health
            .is_open_or_half_open(&meta.provider, model, now_ms)
        {
            return None;
        }
        Some(meta.provider.clone())
    }

    /// Primary $O(1)$ sticky / $O(k)$ sampled scheduling entry point with atomic concurrency lease reservation.
    pub fn schedule(
        &self,
        req: &ScheduleRequest<'_>,
    ) -> Result<(ScheduleDecision, ConcurrencyLease), RejectReason> {
        self.schedule_with_routes(req, None, true)
    }

    /// Scheduling entry point with optional per-request channel routing specs `(provider, tier, weight)`.
    ///
    /// When `routes` is `Some(specs)`:
    /// - Request-scoped `spec.priority_tier` overrides static `NodeDescriptor.priority_tier` across tiers.
    /// - Multiple healthy providers sharing the same tier are dispatched in two stages:
    ///   Stage 1 selects the provider via Smooth WRR proportional to `spec.weight` (independent of
    ///   each provider's account count); Stage 2 selects the best account inside that provider using
    ///   the configured [`SchedulingPolicy`].
    /// - When `commit_rr == false`, SWRR state is NOT mutated immediately; instead, a deferred
    ///   [`SwrrCommit`] token is returned on [`ScheduleDecision::swrr_commit`] so callers with
    ///   post-selection filters can commit only accepted picks.
    pub fn schedule_with_routes(
        &self,
        req: &ScheduleRequest<'_>,
        routes: Option<&[ProviderRouteSpec<'_>]>,
        commit_rr: bool,
    ) -> Result<(ScheduleDecision, ConcurrencyLease), RejectReason> {
        let arena = self.arena.read().unwrap_or_else(|e| e.into_inner());
        let policy = self.policy.read().unwrap_or_else(|e| e.into_inner());
        let cfg = self.config.read().unwrap_or_else(|e| e.into_inner());

        // 0. Pinned account fast path (model test mode)
        if let Some(pinned_id) = req.pinned_node_id {
            let Some(&slot_id) = arena.by_id.get(pinned_id) else {
                return Err(RejectReason::PinnedMismatch);
            };
            let slot = &arena.slots[slot_id.0 as usize];
            let meta = slot.meta.read().unwrap_or_else(|e| e.into_inner());
            if !req.allowed_providers.is_empty()
                && !req.allowed_providers.contains(&meta.provider.as_str())
            {
                return Err(RejectReason::PinnedMismatch);
            }
            let (view, prov_view, proxy_counter) =
                self.snapshot_slot_views(&arena, slot, &meta, req.model, req.now_ms, &cfg.health);
            let deadline = policy.attempt_ttft_deadline_ms(&view, &prov_view, req);
            let Some((inflight_after, lease)) = try_acquire_with_proxy(
                slot,
                meta.max_concurrent,
                false,
                proxy_counter,
                req.now_ms,
                commit_rr,
            ) else {
                return Err(RejectReason::AllBusy);
            };
            let mut dec = build_decision(slot, &view, deadline, false, false, 0.0, 1, 1, 0);
            dec.telemetry.inflight_at_pick = inflight_after.saturating_sub(1);
            return Ok((dec, lease));
        }

        let mut route_specs: Vec<ProviderRouteSpec<'_>> = Vec::new();
        let mut route_map: HashMap<&str, ProviderRouteSpec<'_>> = HashMap::new();
        if let Some(specs) = routes {
            for &spec in specs {
                if spec.provider.is_empty() {
                    continue;
                }
                if !req.allowed_providers.is_empty()
                    && !req.allowed_providers.contains(&spec.provider)
                {
                    continue;
                }
                if route_map.contains_key(spec.provider) {
                    continue;
                }
                let normalized = ProviderRouteSpec {
                    weight: spec.weight.max(1),
                    ..spec
                };
                route_map.insert(spec.provider, normalized);
                route_specs.push(normalized);
            }
        }
        let use_channel_routes = routes.is_some() && !route_specs.is_empty();

        // Precompute per-(provider, model) channel circuit & soft-demote dispositions.
        let all_prov_refs: Vec<&str>;
        let effective_providers: &[&str] = if use_channel_routes {
            all_prov_refs = route_specs.iter().map(|s| s.provider).collect();
            &all_prov_refs
        } else if req.allowed_providers.is_empty() {
            all_prov_refs = arena
                .by_provider_tiers
                .keys()
                .map(|s| s.as_str())
                .collect();
            &all_prov_refs
        } else {
            req.allowed_providers
        };
        let mut channel_evals =
            self.channel_health
                .evaluate_providers(effective_providers, req.model, req.now_ms);
        if use_channel_routes {
            for spec in &route_specs {
                if spec.ignore_low_cache {
                    if let Some(disp) = channel_evals.get_mut(spec.provider) {
                        if *disp == ChannelDisposition::SoftDemoted(DemoteReason::LowCache) {
                            *disp = ChannelDisposition::Healthy;
                        }
                    }
                }
            }
        }
        let has_non_open_backup = effective_providers.iter().any(|p| {
            arena
                .by_provider_tiers
                .get(*p)
                .is_some_and(|m| !m.is_empty())
                && !matches!(
                    channel_evals.get(*p),
                    Some(ChannelDisposition::Open | ChannelDisposition::HalfOpenProbeCandidate)
                )
        });
        let has_non_severe_backup = effective_providers.iter().any(|p| {
            arena
                .by_provider_tiers
                .get(*p)
                .is_some_and(|m| !m.is_empty())
                && !matches!(
                    channel_evals.get(*p),
                    Some(
                        ChannelDisposition::Open
                            | ChannelDisposition::HalfOpenProbeCandidate
                            | ChannelDisposition::SevereSlow
                    )
                )
        });

        // 1. O(1) Sticky fast path (preserves prompt cache on Healthy / DrainOnly / SoftDemoted!)
        // When the bound node is currently in `soft_drain_ids`, allow the session to wind down
        // during the bounded grace period WITHOUT extending its sliding TTL.
        let mut sticky_migrated = false;
        if !req.sticky_key.is_empty() && req.sticky_ttl_ms > 0 && req.excluded_node_ids.is_empty() {
            let sticky_entry = self
                .sticky
                .peek_slot(req.sticky_key, req.model, req.now_ms)
                .and_then(|(slot_id, node_id)| {
                    if req.soft_drain_ids.is_some_and(|set| set.contains(&node_id)) {
                        Some((slot_id, node_id))
                    } else {
                        self.sticky.lookup_and_touch(
                            req.sticky_key,
                            req.model,
                            req.now_ms,
                            req.sticky_ttl_ms,
                        )
                    }
                });
            if let Some((sticky_slot_id, _)) = sticky_entry {
                if let Some(slot) = arena.slots.get(sticky_slot_id.0 as usize) {
                    if self.slot_in_scope(slot, req) {
                        let meta = slot.meta.read().unwrap_or_else(|e| e.into_inner());
                        let provider_in_routes = !use_channel_routes
                            || route_map.contains_key(meta.provider.as_str());
                        if provider_in_routes && meta.is_routable_static(req.now_ms) {
                            let model_cooling = slot
                                .health
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .model_cooling_until(req.model, req.now_ms)
                                .is_some();
                            let slow_degraded = self.wave_guard.is_provider_slow_degraded(
                                &meta.provider,
                                req.now_ms,
                                &cfg.health,
                            );
                            let ch_disp = channel_evals
                                .get(meta.provider.as_str())
                                .copied()
                                .unwrap_or(ChannelDisposition::Healthy);
                            let channel_blocks_sticky = match ch_disp {
                                ChannelDisposition::Open => has_non_open_backup,
                                ChannelDisposition::HalfOpenProbeCandidate => has_non_open_backup,
                                ChannelDisposition::SevereSlow => has_non_severe_backup,
                                ChannelDisposition::SoftDemoted(_) | ChannelDisposition::Healthy => {
                                    false
                                }
                            };
                            if !model_cooling && !slow_degraded && !channel_blocks_sticky {
                                let (mut view, prov_view, proxy_counter) = self.snapshot_slot_views(
                                    &arena,
                                    slot,
                                    &meta,
                                    req.model,
                                    req.now_ms,
                                    &cfg.health,
                                );
                                let channel_weight = if let Some(spec) =
                                    route_map.get(meta.provider.as_str())
                                {
                                    view.priority_tier = spec.priority_tier;
                                    spec.weight
                                } else {
                                    0
                                };
                                if let Some(score) =
                                    policy.evaluate_cost(&view, &prov_view, req, true)
                                {
                                    let is_prob = matches!(view.health, HealthState::Probation);
                                    if let Some((inflight_after, lease)) = try_acquire_with_proxy(
                                        slot,
                                        meta.max_concurrent,
                                        is_prob,
                                        proxy_counter,
                                        req.now_ms,
                                        commit_rr,
                                    ) {
                                        let deadline = policy.attempt_ttft_deadline_ms(
                                            &view,
                                            &prov_view,
                                            req,
                                        );
                                        let mut dec = build_decision(
                                            slot,
                                            &view,
                                            deadline,
                                            true,
                                            false,
                                            score,
                                            1,
                                            1,
                                            channel_weight,
                                        );
                                        dec.telemetry.inflight_at_pick =
                                            inflight_after.saturating_sub(1);
                                        return Ok((dec, lease));
                                    }
                                }
                            }
                        }
                    }
                    // Bound sticky account is busy, cooling, quarantined, Open, or quota-exhausted -> migrate cleanly
                    sticky_migrated = true;
                }
            }
        }

        // 2. O(k) Generalized Power-of-k Choices across priority tiers
        let sample_k = policy.sample_size();
        let mut signals = RejectSignals::default();

        // Precompute lightweight provider & per-proxy-group views once for the allowed providers
        let mut prov_proxy_snaps: HashMap<&str, ProviderProxySnapshot> =
            HashMap::with_capacity(effective_providers.len());
        let mut prov_views: HashMap<&str, ProviderRuntimeView> =
            HashMap::with_capacity(effective_providers.len());
        let mut slow_degraded_map: HashMap<&str, bool> =
            HashMap::with_capacity(effective_providers.len());
        for &prov in effective_providers {
            let is_slow = self
                .wave_guard
                .is_provider_slow_degraded(prov, req.now_ms, &cfg.health);
            slow_degraded_map.insert(prov, is_slow);
            let p_snap = self.provider_proxy_snapshot(&arena, prov, req.now_ms);
            prov_views.insert(
                prov,
                ProviderRuntimeView {
                    provider: prov.to_string(),
                    wave_degraded: self
                        .wave_guard
                        .is_provider_degraded(prov, req.now_ms, &cfg.health)
                        || is_slow,
                    provider_ewma_ttft_ms: self
                        .channel_health
                        .model_ewma_ttft(prov, req.model)
                        .unwrap_or_else(|| self.get_provider_ttft(prov)),
                    proxy_group_count: p_snap.group_count,
                    proxy_total_inflight: p_snap.total_inflight,
                    proxy_total_recent_dispatches: p_snap.total_recent_60s,
                    ..Default::default()
                },
            );
            prov_proxy_snaps.insert(prov, p_snap);
        }

        let mut fallbacks = FallbackBuckets::default();

        if use_channel_routes {
            let mut tiers: Vec<i32> = Vec::with_capacity(4);
            for spec in &route_specs {
                if arena
                    .by_provider_tiers
                    .get(spec.provider)
                    .is_some_and(|m| !m.is_empty())
                    && !tiers.contains(&spec.priority_tier)
                {
                    tiers.push(spec.priority_tier);
                }
            }
            tiers.sort_unstable();

            for tier in tiers {
                let mut healthy_specs: Vec<ProviderRouteSpec<'_>> = Vec::new();
                let mut soft_demoted_specs: Vec<ProviderRouteSpec<'_>> = Vec::new();
                let mut half_open_specs: Vec<ProviderRouteSpec<'_>> = Vec::new();
                let mut hard_fallback_specs: Vec<ProviderRouteSpec<'_>> = Vec::new();

                for &spec in &route_specs {
                    if spec.priority_tier != tier {
                        continue;
                    }
                    let has_slots = arena
                        .by_provider_tiers
                        .get(spec.provider)
                        .is_some_and(|m| m.values().any(|v| !v.is_empty()));
                    if !has_slots {
                        continue;
                    }
                    let disp = channel_evals
                        .get(spec.provider)
                        .copied()
                        .unwrap_or(ChannelDisposition::Healthy);
                    let is_slow = slow_degraded_map
                        .get(spec.provider)
                        .copied()
                        .unwrap_or(false);
                    match disp {
                        ChannelDisposition::Healthy if !is_slow => healthy_specs.push(spec),
                        ChannelDisposition::SoftDemoted(_) if !is_slow => {
                            soft_demoted_specs.push(spec)
                        }
                        ChannelDisposition::HalfOpenProbeCandidate => half_open_specs.push(spec),
                        _ => hard_fallback_specs.push(spec),
                    }
                }

                // When this tier has at least one Healthy anchor, keep intra-tier SoftDemoted
                // siblings in the SWRR pool with attenuated f_health (smooth band instead of a
                // 100%->0% cliff). When NO provider in this tier is Healthy (including single-
                // provider tiers), move SoftDemoted to fallback_specs so healthy lower tiers take over.
                let mut primary_specs: Vec<(ProviderRouteSpec<'_>, ChannelDisposition)> = Vec::new();
                let mut fallback_specs: Vec<ProviderRouteSpec<'_>> = hard_fallback_specs;
                if !healthy_specs.is_empty() {
                    for &spec in &route_specs {
                        if spec.priority_tier != tier {
                            continue;
                        }
                        if healthy_specs.iter().any(|s| s.provider == spec.provider) {
                            primary_specs.push((spec, ChannelDisposition::Healthy));
                        } else if soft_demoted_specs.iter().any(|s| s.provider == spec.provider) {
                            let disp = channel_evals
                                .get(spec.provider)
                                .copied()
                                .unwrap_or(ChannelDisposition::Healthy);
                            primary_specs.push((spec, disp));
                        }
                    }
                } else {
                    fallback_specs.extend(soft_demoted_specs);
                }

                // 2.1 Single-flight half-open recovery probes for recovering channels in this tier.
                if !half_open_specs.is_empty() && req.attempt_index == 0 {
                    let mut half_open_candidates: HashMap<String, (usize, PickCandidate)> =
                        HashMap::new();
                    for spec in &half_open_specs {
                        let slices = provider_all_slices(&arena, spec.provider);
                        let _ = self.sample_slices(
                            &arena,
                            &*policy,
                            &cfg,
                            req,
                            &slices,
                            Some(RouteWeightOverride::static_weight(tier, spec.weight)),
                            &channel_evals,
                            has_non_open_backup,
                            &prov_views,
                            &prov_proxy_snaps,
                            &slow_degraded_map,
                            sample_k,
                            sticky_migrated,
                            false,
                            false,
                            &mut half_open_candidates,
                            &mut fallbacks,
                            &mut signals,
                        );
                    }
                    if let Some(ok) = self.try_claim_half_open_candidates(
                        half_open_candidates,
                        req,
                        commit_rr,
                        &mut fallbacks,
                        &mut signals,
                    ) {
                        return Ok(ok);
                    }
                }

                // 2.2 Stage 1 (Dynamic Effective-Weight SWRR: w_base * f_cap * f_health)
                //     -> Stage 2 (Power-of-k within chosen provider).
                if !primary_specs.is_empty() {
                    let (order, effective_results, eligible_weights) = if primary_specs.len() >= 2 {
                        let mut results = Vec::with_capacity(primary_specs.len());
                        let mut weights = Vec::with_capacity(primary_specs.len());
                        {
                            let mut dw = self
                                .dynamic_weights
                                .lock()
                                .unwrap_or_else(|e| e.into_inner());
                            for &(spec, disp) in &primary_specs {
                                let sample = measure_provider_capacity(
                                    &arena,
                                    spec.provider,
                                    req.model,
                                    req.excluded_node_ids,
                                    req.route_excluded_ids,
                                    req.route_allowed_ids,
                                    req.soft_drain_ids,
                                    req.now_ms,
                                );
                                let wave_deg = prov_views
                                    .get(spec.provider)
                                    .is_some_and(|v| v.wave_degraded);
                                let f_health = cfg.dynamic_weight.health_factor(disp, wave_deg);
                                let res = dw.evaluate_and_update(
                                    req.model,
                                    spec.provider,
                                    spec.weight,
                                    sample,
                                    f_health,
                                    req.now_ms,
                                    &cfg.dynamic_weight,
                                );
                                weights.push((spec.provider.to_string(), res.scaled_weight));
                                results.push(res);
                            }
                        }
                        let ranked = self
                            .swrr
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .rank_providers(req.model, tier, &weights);
                        (ranked, results, weights)
                    } else {
                        let (spec, _) = primary_specs[0];
                        let single = dynamic_weight::EffectiveWeightResult {
                            scaled_weight: spec
                                .weight
                                .saturating_mul(dynamic_weight::SWRR_WEIGHT_SCALE),
                            effective_weight: spec.weight,
                            factor: 1.0,
                            util_band: UtilBand::Normal,
                        };
                        (vec![0], vec![single], Vec::new())
                    };
                    let mut dummy_half_open = HashMap::new();
                    for idx in order {
                        let (spec, disp) = primary_specs[idx];
                        let w_res = effective_results[idx];
                        let slices = provider_all_slices(&arena, spec.provider);
                        let mut best_candidates = self.sample_slices(
                            &arena,
                            &*policy,
                            &cfg,
                            req,
                            &slices,
                            Some(RouteWeightOverride {
                                tier,
                                base_weight: spec.weight,
                                effective_weight: w_res.effective_weight,
                                factor: w_res.factor,
                                allow_soft_demoted_primary: matches!(
                                    disp,
                                    ChannelDisposition::SoftDemoted(_)
                                ),
                            }),
                            &channel_evals,
                            has_non_open_backup,
                            &prov_views,
                            &prov_proxy_snaps,
                            &slow_degraded_map,
                            sample_k,
                            sticky_migrated,
                            false,
                            false,
                            &mut dummy_half_open,
                            &mut fallbacks,
                            &mut signals,
                        );
                        if !best_candidates.is_empty() {
                            best_candidates.sort_by(|a, b| {
                                a.cost
                                    .partial_cmp(&b.cost)
                                    .unwrap_or(std::cmp::Ordering::Equal)
                            });
                            let sampled_count = best_candidates.len();
                            for mut cand in best_candidates {
                                cand.tel.sampled_k = sampled_count;
                                if let Some((mut decision, lease)) =
                                    try_commit_candidate(cand, req.now_ms, commit_rr)
                                {
                                    if primary_specs.len() >= 2 {
                                        let commit = SwrrCommit {
                                            model: req.model.to_string(),
                                            tier,
                                            picked_provider: spec.provider.to_string(),
                                            eligible_weights,
                                        };
                                        if commit_rr {
                                            self.swrr
                                                .lock()
                                                .unwrap_or_else(|e| e.into_inner())
                                                .commit(&commit);
                                        } else {
                                            decision.swrr_commit = Some(commit);
                                        }
                                    }
                                    return Ok((decision, lease));
                                } else {
                                    signals.saw_busy = true;
                                }
                            }
                        }
                    }
                }

                // 2.3 Collect degraded/open fallback candidates for this tier (consumed only if all tiers fail).
                if !fallback_specs.is_empty() {
                    let mut dummy_half_open = HashMap::new();
                    for spec in &fallback_specs {
                        let disp = channel_evals
                            .get(spec.provider)
                            .copied()
                            .unwrap_or(ChannelDisposition::Healthy);
                        let all_open = disp == ChannelDisposition::Open;
                        let all_soft_or_open = matches!(
                            disp,
                            ChannelDisposition::Open
                                | ChannelDisposition::SoftDemoted(_)
                                | ChannelDisposition::SevereSlow
                        );
                        if all_open && req.attempt_index > 0 {
                            signals.saw_any_in_scope = true;
                            update_min(
                                &mut signals.earliest_cooldown,
                                req.now_ms.saturating_add(30_000),
                            );
                            continue;
                        }
                        let slices = provider_all_slices(&arena, spec.provider);
                        let _ = self.sample_slices(
                            &arena,
                            &*policy,
                            &cfg,
                            req,
                            &slices,
                            Some(RouteWeightOverride::static_weight(tier, spec.weight)),
                            &channel_evals,
                            has_non_open_backup,
                            &prov_views,
                            &prov_proxy_snaps,
                            &slow_degraded_map,
                            sample_k,
                            sticky_migrated,
                            all_open,
                            all_soft_or_open,
                            &mut dummy_half_open,
                            &mut fallbacks,
                            &mut signals,
                        );
                    }
                }
            }
        } else {
            // Legacy static-tier path (`routes.is_none()`): exact backward-compatible behavior.
            let mut tiers: Vec<i32> = Vec::with_capacity(4);
            for &prov in effective_providers {
                if let Some(tier_map) = arena.by_provider_tiers.get(prov) {
                    for &tier in tier_map.keys() {
                        if !tiers.contains(&tier) {
                            tiers.push(tier);
                        }
                    }
                }
            }
            tiers.sort_unstable();

            for tier in tiers {
                let mut tier_slices: Vec<&[SlotId]> = Vec::with_capacity(effective_providers.len());
                let mut tier_all_open = true;
                let mut tier_all_soft_or_open = true;
                let mut total_in_tier = 0usize;
                for &prov in effective_providers {
                    if let Some(list) = arena.by_provider_tiers.get(prov).and_then(|m| m.get(&tier))
                    {
                        if !list.is_empty() {
                            total_in_tier += list.len();
                            tier_slices.push(list.as_slice());
                            let disp = channel_evals
                                .get(prov)
                                .copied()
                                .unwrap_or(ChannelDisposition::Healthy);
                            if disp != ChannelDisposition::Open {
                                tier_all_open = false;
                            }
                            if !matches!(
                                disp,
                                ChannelDisposition::Open
                                    | ChannelDisposition::SoftDemoted(_)
                                    | ChannelDisposition::SevereSlow
                            ) {
                                tier_all_soft_or_open = false;
                            }
                        }
                    }
                }
                if total_in_tier == 0 {
                    continue;
                }
                if tier_all_open && req.attempt_index > 0 {
                    signals.saw_any_in_scope = true;
                    update_min(
                        &mut signals.earliest_cooldown,
                        req.now_ms.saturating_add(30_000),
                    );
                    continue;
                }

                let mut half_open_candidates: HashMap<String, (usize, PickCandidate)> =
                    HashMap::new();
                let mut best_candidates = self.sample_slices(
                    &arena,
                    &*policy,
                    &cfg,
                    req,
                    &tier_slices,
                    None,
                    &channel_evals,
                    has_non_open_backup,
                    &prov_views,
                    &prov_proxy_snaps,
                    &slow_degraded_map,
                    sample_k,
                    sticky_migrated,
                    tier_all_open,
                    tier_all_soft_or_open,
                    &mut half_open_candidates,
                    &mut fallbacks,
                    &mut signals,
                );

                if !half_open_candidates.is_empty() && req.attempt_index == 0 {
                    if let Some(ok) = self.try_claim_half_open_candidates(
                        half_open_candidates,
                        req,
                        commit_rr,
                        &mut fallbacks,
                        &mut signals,
                    ) {
                        return Ok(ok);
                    }
                }

                if !best_candidates.is_empty() {
                    best_candidates.sort_by(|a, b| {
                        a.cost
                            .partial_cmp(&b.cost)
                            .unwrap_or(std::cmp::Ordering::Equal)
                    });
                    let sampled_count = best_candidates.len();
                    for mut cand in best_candidates {
                        cand.tel.sampled_k = sampled_count;
                        if let Some((decision, lease)) =
                            try_commit_candidate(cand, req.now_ms, commit_rr)
                        {
                            return Ok((decision, lease));
                        } else {
                            signals.saw_busy = true;
                        }
                    }
                }
            }
        }

        // 2b. Ordered safe fallbacks before returning an error when no primary healthy slot exists:
        // (1) Soft-demoted channel (SlowTail / LowCache / SevereSlow) when all healthy backups are unavailable
        if let Some((_, cand)) = fallbacks.soft_demoted {
            if let Some(ok) = try_commit_candidate(cand, req.now_ms, commit_rr) {
                return Ok(ok);
            } else {
                signals.saw_busy = true;
            }
        }
        // (2) DrainOnly fallback (never touches Exhausted), preserving service continuity on thin pools.
        if let Some((_, cand)) = fallbacks.drain {
            if let Some(ok) = try_commit_candidate(cand, req.now_ms, commit_rr) {
                return Ok(ok);
            } else {
                signals.saw_busy = true;
            }
        }
        // (3) Slow-wave single probe fallback when NO non-slow-degraded provider is available (attempt 0 only).
        if let Some((_, cand)) = fallbacks.slow_wave {
            if let Some(ok) = try_commit_candidate(cand, req.now_ms, commit_rr) {
                return Ok(ok);
            } else {
                signals.saw_busy = true;
            }
        }
        // (4) Last-resort Open-breaker floor on Active slots ("永不自杀"): tried before failed cooling slots.
        if let Some((_, cand)) = fallbacks.open_channel {
            if let Some(ok) = try_commit_candidate(cand, req.now_ms, commit_rr) {
                return Ok(ok);
            } else {
                signals.saw_busy = true;
            }
        }
        // (5) Earliest soft-cooldown single-flight probe fallback when pool isn't capacity-busy.
        if !signals.saw_busy {
            if let Some((_, mut cand)) = fallbacks.soft_cooldown {
                cand.is_prob = true;
                if let Some(ok) = try_commit_candidate(cand, req.now_ms, commit_rr) {
                    return Ok(ok);
                } else {
                    signals.saw_busy = true;
                }
            }
        }

        // 3. Classify rejection reason accurately for gateway HTTP status mapping
        if !signals.saw_any_in_scope {
            let any_registered = effective_providers
                .iter()
                .any(|p| arena.by_provider_tiers.get(*p).is_some_and(|m| !m.is_empty()));
            if any_registered {
                Err(RejectReason::AllDisabledOrQuarantined)
            } else {
                Err(RejectReason::EmptyScope)
            }
        } else if signals.saw_busy {
            Err(RejectReason::AllBusy)
        } else if let Some(reset) = signals.earliest_cooldown {
            Err(RejectReason::AllCoolingDown {
                earliest_reset_ms: reset,
            })
        } else if signals.saw_soft_drained {
            Err(RejectReason::AllSoftDrained)
        } else if signals.saw_quota_exhausted {
            Err(RejectReason::AllQuotaExhausted)
        } else {
            Err(RejectReason::AllDisabledOrQuarantined)
        }
    }

    fn try_claim_half_open_candidates(
        &self,
        half_open_candidates: HashMap<String, (usize, PickCandidate)>,
        req: &ScheduleRequest<'_>,
        commit_dispatch: bool,
        fallbacks: &mut FallbackBuckets,
        signals: &mut RejectSignals,
    ) -> Option<(ScheduleDecision, ConcurrencyLease)> {
        let mut probe_list: Vec<(String, PickCandidate)> = half_open_candidates
            .into_iter()
            .map(|(prov, (_, cand))| (prov, cand))
            .collect();
        probe_list.sort_by(|a, b| {
            a.1.cost
                .partial_cmp(&b.1.cost)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        for (prov, cand) in probe_list {
            if self
                .channel_health
                .try_claim_half_open_probe(&prov, req.model, req.now_ms)
            {
                if let Some((decision, lease)) =
                    try_commit_candidate(cand, req.now_ms, commit_dispatch)
                {
                    return Some((decision, lease));
                } else {
                    self.channel_health
                        .release_half_open_probe(&prov, req.model);
                    signals.saw_busy = true;
                }
            } else {
                let (streak, fail_pct_60s) =
                    self.channel_health
                        .outage_severity(&prov, req.model, req.now_ms);
                let fallback_cost =
                    (streak as f64) * 1_000.0 + fail_pct_60s * 10.0 + cand.cost;
                update_ranked_fallback(&mut fallbacks.open_channel, fallback_cost, cand);
            }
        }
        None
    }

    #[allow(clippy::too_many_arguments)]
    fn sample_slices(
        &self,
        arena: &ArenaIndex,
        policy: &P,
        cfg: &SchedulerConfig,
        req: &ScheduleRequest<'_>,
        tier_slices: &[&[SlotId]],
        route_override: Option<RouteWeightOverride>,
        channel_evals: &HashMap<String, ChannelDisposition>,
        has_non_open_backup: bool,
        prov_views: &HashMap<&str, ProviderRuntimeView>,
        prov_proxy_snaps: &HashMap<&str, ProviderProxySnapshot>,
        slow_degraded_map: &HashMap<&str, bool>,
        sample_k: usize,
        sticky_migrated: bool,
        tier_all_open: bool,
        tier_all_soft_or_open: bool,
        half_open_candidates: &mut HashMap<String, (usize, PickCandidate)>,
        fallbacks: &mut FallbackBuckets,
        signals: &mut RejectSignals,
    ) -> Vec<PickCandidate> {
        let total_in_tier: usize = tier_slices.iter().map(|s| s.len()).sum();
        if total_in_tier == 0 {
            return Vec::new();
        }
        let seed = self.rr_cursor.fetch_add(1, Ordering::Relaxed);
        let stride = coprime_stride(total_in_tier);
        let start = (seed as usize) % total_in_tier;

        let mut best_candidates: Vec<PickCandidate> = Vec::with_capacity(sample_k);
        let mut evaluated = 0usize;
        let mut open_sampled = 0usize;
        let mut soft_demoted_sampled = 0usize;

        for step in 0..total_in_tier {
            let flat_idx = (start + step.wrapping_mul(stride)) % total_in_tier;
            let slot_id = index_across_slices(tier_slices, flat_idx);
            let slot = &arena.slots[slot_id.0 as usize];
            if !self.slot_in_scope(slot, req) {
                continue;
            }
            if req.soft_drain_ids.is_some_and(|set| set.contains(&slot.id)) {
                let meta = slot.meta.read().unwrap_or_else(|e| e.into_inner());
                if meta.enabled && meta.has_credentials {
                    let h_quarantined = matches!(
                        slot.health.lock().unwrap_or_else(|e| e.into_inner()).state,
                        HealthState::Quarantined
                    );
                    let q_exhausted = matches!(
                        slot.quota.lock().unwrap_or_else(|e| e.into_inner()).band,
                        QuotaBand::Exhausted
                    );
                    if !h_quarantined && !q_exhausted {
                        signals.saw_any_in_scope = true;
                        signals.saw_soft_drained = true;
                    }
                }
                continue;
            }
            let meta = slot.meta.read().unwrap_or_else(|e| e.into_inner());
            if !meta.enabled || !meta.has_credentials {
                continue;
            }
            signals.saw_any_in_scope = true;
            if meta.cooldown_until_ms > req.now_ms {
                update_min(&mut signals.earliest_cooldown, meta.cooldown_until_ms);
                continue;
            }

            let (effective_tier, channel_weight, eff_channel_weight, weight_factor, allow_soft_demoted_primary) =
                route_override
                    .map(|ov| {
                        (
                            ov.tier,
                            ov.base_weight,
                            ov.effective_weight,
                            ov.factor,
                            ov.allow_soft_demoted_primary,
                        )
                    })
                    .unwrap_or((meta.priority_tier, 0, 0, 1.0, false));

            let ch_disp = channel_evals
                .get(meta.provider.as_str())
                .copied()
                .unwrap_or(ChannelDisposition::Healthy);
            if ch_disp == ChannelDisposition::Open {
                if req.attempt_index > 0 {
                    update_min(
                        &mut signals.earliest_cooldown,
                        req.now_ms.saturating_add(30_000),
                    );
                    continue;
                }
                if open_sampled >= sample_k {
                    if tier_all_open && evaluated == 0 {
                        break;
                    }
                    continue;
                }
            } else if ch_disp == ChannelDisposition::HalfOpenProbeCandidate {
                if req.attempt_index > 0 {
                    update_min(
                        &mut signals.earliest_cooldown,
                        req.now_ms.saturating_add(30_000),
                    );
                    continue;
                }
                if half_open_candidates
                    .get(meta.provider.as_str())
                    .is_some_and(|(cnt, _)| *cnt >= sample_k)
                {
                    continue;
                }
            }

            let (health_state, state_until, ewma_ttft, slow_streak, model_until, model_slow_cooling) = {
                let mut h = slot.health.lock().unwrap_or_else(|e| e.into_inner());
                let st = h.refresh_clock(req.now_ms);
                let m_until = h.model_cooling_until(req.model, req.now_ms);
                let m_slow = h.is_model_slow_cooling(req.model, req.now_ms);
                (
                    st,
                    h.state_until_ms,
                    h.ewma_ttft_ms,
                    h.slow_streak_for(req.model),
                    m_until,
                    m_slow,
                )
            };
            if matches!(health_state, HealthState::Quarantined) {
                continue;
            }
            let is_slow_degraded = slow_degraded_map
                .get(meta.provider.as_str())
                .copied()
                .unwrap_or(false);

            let inflight_now = slot.inflight.load(Ordering::Acquire);
            let is_soft_cooling = model_until.is_some()
                || matches!(
                    health_state,
                    HealthState::SlowCooldown | HealthState::TempBackoff
                );
            if is_soft_cooling {
                let soft_until = match (
                    model_until,
                    matches!(
                        health_state,
                        HealthState::SlowCooldown | HealthState::TempBackoff
                    ),
                ) {
                    (Some(m), true) if state_until > req.now_ms => m.max(state_until),
                    (Some(m), _) => m,
                    (None, _) => state_until,
                };
                if soft_until > req.now_ms {
                    update_min(&mut signals.earliest_cooldown, soft_until);
                }
                let channel_blocks_soft_probe = matches!(
                    ch_disp,
                    ChannelDisposition::Open | ChannelDisposition::HalfOpenProbeCandidate
                ) && (req.attempt_index > 0 || has_non_open_backup);
                let allow_soft_probe = !channel_blocks_soft_probe
                    && !(is_slow_degraded
                        && (req.attempt_index > 0
                            || matches!(health_state, HealthState::SlowCooldown)
                            || model_slow_cooling));
                if allow_soft_probe
                    && inflight_now == 0
                    && (meta.max_concurrent == 0 || inflight_now < meta.max_concurrent)
                    && soft_until > req.now_ms
                    && soft_until.saturating_sub(req.now_ms) <= 180_000
                {
                    let (band, ratio, weight, shadow) = {
                        let q = slot.quota.lock().unwrap_or_else(|e| e.into_inner());
                        (
                            q.band,
                            q.ratio,
                            q.config.new_flow_weight(q.band, q.ratio),
                            q.dual_shadow_price,
                        )
                    };
                    if !matches!(band, QuotaBand::Exhausted)
                        && fallbacks
                            .soft_cooldown
                            .as_ref()
                            .is_none_or(|(best_until, _)| soft_until < *best_until)
                    {
                        let prov_view = prov_views
                            .get(meta.provider.as_str())
                            .cloned()
                            .unwrap_or_default();
                        let (pg_inf, pg_rec, pg_share, pg_counter) = proxy_stats_for(
                            prov_proxy_snaps,
                            &meta.provider,
                            &meta.proxy_group,
                        );
                        let view = NodeRuntimeView {
                            slot_id: slot.slot_id,
                            id: &slot.id,
                            provider: &meta.provider,
                            proxy_group: &meta.proxy_group,
                            priority_tier: effective_tier,
                            max_concurrent: meta.max_concurrent,
                            inflight: inflight_now,
                            health: health_state,
                            quota_band: band,
                            quota_ratio: ratio,
                            quota_new_flow_weight: weight,
                            ewma_ttft_ms: ewma_ttft,
                            slow_streak,
                            dual_shadow_price: shadow,
                            total_dispatched: slot.dispatched.load(Ordering::Relaxed),
                            proxy_wave_degraded: self.wave_guard.is_proxy_group_degraded(
                                &meta.provider,
                                &meta.proxy_group,
                                req.now_ms,
                                &cfg.health,
                            ),
                            proxy_group_inflight: pg_inf,
                            proxy_group_recent_dispatches: pg_rec,
                            proxy_group_capacity_share: pg_share,
                        };
                        let deadline = policy.attempt_ttft_deadline_ms(&view, &prov_view, req);
                        let tel = DecisionTelemetry {
                            picked_slot: slot.slot_id.0,
                            picked_provider: meta.provider.clone(),
                            priority_tier: effective_tier,
                            channel_weight,
                            effective_channel_weight: eff_channel_weight,
                            channel_weight_factor: weight_factor,
                            sticky_requested: !req.sticky_key.is_empty(),
                            sticky_hit: false,
                            sticky_migrated,
                            quota_band: band,
                            quota_ratio: ratio,
                            quota_weight: weight,
                            health_state,
                            inflight_at_pick: inflight_now,
                            max_concurrent: meta.max_concurrent,
                            ewma_ttft_ms: ewma_ttft,
                            attempt_deadline_ms: deadline,
                            cost_score: (effective_tier as f64) * 10.0 + 5.0,
                            pool_candidates: total_in_tier,
                            sampled_k: 1,
                            dual_shadow_price: shadow,
                        };
                        fallbacks.soft_cooldown = Some((
                            soft_until,
                            PickCandidate {
                                cost: tel.cost_score,
                                slot: slot.clone(),
                                max_conc: meta.max_concurrent,
                                is_prob: true,
                                pg_counter,
                                tel,
                            },
                        ));
                    }
                }
                continue;
            }

            let effective_cap = if matches!(health_state, HealthState::Probation) {
                1
            } else {
                meta.max_concurrent
            };
            let is_at_capacity = effective_cap > 0 && inflight_now >= effective_cap;

            let (band, ratio, weight, shadow) = {
                let q = slot.quota.lock().unwrap_or_else(|e| e.into_inner());
                let w = q.config.new_flow_weight(q.band, q.ratio);
                (q.band, q.ratio, w, q.dual_shadow_price)
            };
            if !band.allows_new_flow() {
                signals.saw_quota_exhausted = true;
                let allow_drain = matches!(band, QuotaBand::DrainOnly)
                    && !is_at_capacity
                    && !matches!(
                        ch_disp,
                        ChannelDisposition::Open | ChannelDisposition::HalfOpenProbeCandidate
                    )
                    && !(is_slow_degraded && req.attempt_index > 0);
                if allow_drain {
                    let cap = meta.max_concurrent.max(4) as f64;
                    let util = (inflight_now as f64 + 1.0) / cap;
                    let drain_cost = (effective_tier as f64) * 10.0
                        + if is_slow_degraded { 10_000.0 } else { 0.0 }
                        + if matches!(
                            ch_disp,
                            ChannelDisposition::SoftDemoted(_) | ChannelDisposition::SevereSlow
                        ) {
                            5_000.0
                        } else {
                            0.0
                        }
                        + (1.0 - ratio)
                        + util
                        + if matches!(health_state, HealthState::Probation) {
                            0.35
                        } else {
                            0.0
                        };
                    if fallbacks
                        .drain
                        .as_ref()
                        .is_none_or(|(best_cost, _)| drain_cost < *best_cost)
                    {
                        let prov_view = prov_views
                            .get(meta.provider.as_str())
                            .cloned()
                            .unwrap_or_default();
                        let (pg_inf, pg_rec, pg_share, pg_counter) = proxy_stats_for(
                            prov_proxy_snaps,
                            &meta.provider,
                            &meta.proxy_group,
                        );
                        let view = NodeRuntimeView {
                            slot_id: slot.slot_id,
                            id: &slot.id,
                            provider: &meta.provider,
                            proxy_group: &meta.proxy_group,
                            priority_tier: effective_tier,
                            max_concurrent: meta.max_concurrent,
                            inflight: inflight_now,
                            health: health_state,
                            quota_band: band,
                            quota_ratio: ratio,
                            quota_new_flow_weight: weight,
                            ewma_ttft_ms: ewma_ttft,
                            slow_streak,
                            dual_shadow_price: shadow,
                            total_dispatched: slot.dispatched.load(Ordering::Relaxed),
                            proxy_wave_degraded: self.wave_guard.is_proxy_group_degraded(
                                &meta.provider,
                                &meta.proxy_group,
                                req.now_ms,
                                &cfg.health,
                            ),
                            proxy_group_inflight: pg_inf,
                            proxy_group_recent_dispatches: pg_rec,
                            proxy_group_capacity_share: pg_share,
                        };
                        let deadline = policy.attempt_ttft_deadline_ms(&view, &prov_view, req);
                        let tel = DecisionTelemetry {
                            picked_slot: slot.slot_id.0,
                            picked_provider: meta.provider.clone(),
                            priority_tier: effective_tier,
                            channel_weight,
                            effective_channel_weight: eff_channel_weight,
                            channel_weight_factor: weight_factor,
                            sticky_requested: !req.sticky_key.is_empty(),
                            sticky_hit: false,
                            sticky_migrated,
                            quota_band: band,
                            quota_ratio: ratio,
                            quota_weight: weight,
                            health_state,
                            inflight_at_pick: inflight_now,
                            max_concurrent: meta.max_concurrent,
                            ewma_ttft_ms: ewma_ttft,
                            attempt_deadline_ms: deadline,
                            cost_score: drain_cost,
                            pool_candidates: total_in_tier,
                            sampled_k: 1,
                            dual_shadow_price: shadow,
                        };
                        fallbacks.drain = Some((
                            drain_cost,
                            PickCandidate {
                                cost: drain_cost,
                                slot: slot.clone(),
                                max_conc: meta.max_concurrent,
                                is_prob: matches!(health_state, HealthState::Probation),
                                pg_counter,
                                tel,
                            },
                        ));
                    }
                }
                continue;
            }

            if is_at_capacity {
                // Do not let an already circuit-Open channel mask healthy-tier exhaustion/soft-drain/cooldown
                // as `AllBusy` (which would force callers to sit through the full queue_wait timeout).
                if !(ch_disp == ChannelDisposition::Open && has_non_open_backup) {
                    signals.saw_busy = true;
                }
                continue;
            }

            let (pg_inf, pg_rec, pg_share, pg_counter) =
                proxy_stats_for(prov_proxy_snaps, &meta.provider, &meta.proxy_group);
            let view = NodeRuntimeView {
                slot_id: slot.slot_id,
                id: &slot.id,
                provider: &meta.provider,
                proxy_group: &meta.proxy_group,
                priority_tier: effective_tier,
                max_concurrent: meta.max_concurrent,
                inflight: inflight_now,
                health: health_state,
                quota_band: band,
                quota_ratio: ratio,
                quota_new_flow_weight: weight,
                ewma_ttft_ms: ewma_ttft,
                slow_streak,
                dual_shadow_price: shadow,
                total_dispatched: slot.dispatched.load(Ordering::Relaxed),
                proxy_wave_degraded: self.wave_guard.is_proxy_group_degraded(
                    &meta.provider,
                    &meta.proxy_group,
                    req.now_ms,
                    &cfg.health,
                ),
                proxy_group_inflight: pg_inf,
                proxy_group_recent_dispatches: pg_rec,
                proxy_group_capacity_share: pg_share,
            };
            let prov_view = prov_views
                .get(meta.provider.as_str())
                .cloned()
                .unwrap_or_default();

            if ch_disp == ChannelDisposition::Open {
                if let Some(cost) = policy.evaluate_cost(&view, &prov_view, req, false) {
                    let deadline = policy.attempt_ttft_deadline_ms(&view, &prov_view, req);
                    let cand = build_pick_candidate(
                        slot,
                        &meta,
                        &view,
                        deadline,
                        cost,
                        sticky_migrated,
                        !req.sticky_key.is_empty(),
                        total_in_tier,
                        1,
                        channel_weight,
                        eff_channel_weight,
                        weight_factor,
                        pg_counter,
                    );
                    let (streak, fail_pct_60s) = self.channel_health.outage_severity(
                        &meta.provider,
                        req.model,
                        req.now_ms,
                    );
                    let rank_cost = (streak as f64) * 1_000.0 + fail_pct_60s * 10.0 + cost;
                    update_ranked_fallback(&mut fallbacks.open_channel, rank_cost, cand);
                    open_sampled += 1;
                    if tier_all_open && evaluated == 0 && open_sampled >= sample_k {
                        break;
                    }
                }
                continue;
            }

            if ch_disp == ChannelDisposition::HalfOpenProbeCandidate {
                if let Some(cost) = policy.evaluate_cost(&view, &prov_view, req, false) {
                    let deadline = policy.attempt_ttft_deadline_ms(&view, &prov_view, req);
                    let cand = build_pick_candidate(
                        slot,
                        &meta,
                        &view,
                        deadline,
                        cost,
                        sticky_migrated,
                        !req.sticky_key.is_empty(),
                        total_in_tier,
                        1,
                        channel_weight,
                        eff_channel_weight,
                        weight_factor,
                        pg_counter,
                    );
                    half_open_candidates
                        .entry(meta.provider.clone())
                        .and_modify(|(cnt, best)| {
                            *cnt += 1;
                            if cost < best.cost {
                                *best = cand.clone();
                            }
                        })
                        .or_insert((1, cand));
                }
                continue;
            }

            if is_slow_degraded {
                if req.attempt_index > 0 {
                    update_min(
                        &mut signals.earliest_cooldown,
                        req.now_ms.saturating_add(30_000),
                    );
                    continue;
                }
                if let Some(cost) = policy.evaluate_cost(&view, &prov_view, req, false) {
                    let deadline = policy.attempt_ttft_deadline_ms(&view, &prov_view, req);
                    let cand = build_pick_candidate(
                        slot,
                        &meta,
                        &view,
                        deadline,
                        cost,
                        sticky_migrated,
                        !req.sticky_key.is_empty(),
                        total_in_tier,
                        1,
                        channel_weight,
                        eff_channel_weight,
                        weight_factor,
                        pg_counter,
                    );
                    update_ranked_fallback(&mut fallbacks.slow_wave, cost, cand);
                }
                continue;
            }

            let soft_demoted_as_fallback = match ch_disp {
                ChannelDisposition::SevereSlow => true,
                ChannelDisposition::SoftDemoted(_) => !allow_soft_demoted_primary,
                _ => false,
            };
            if soft_demoted_as_fallback {
                if let Some(cost) = policy.evaluate_cost(&view, &prov_view, req, false) {
                    let deadline = policy.attempt_ttft_deadline_ms(&view, &prov_view, req);
                    let cand = build_pick_candidate(
                        slot,
                        &meta,
                        &view,
                        deadline,
                        cost,
                        sticky_migrated,
                        !req.sticky_key.is_empty(),
                        total_in_tier,
                        1,
                        channel_weight,
                        eff_channel_weight,
                        weight_factor,
                        pg_counter,
                    );
                    let rank_cost = cost
                        + if ch_disp == ChannelDisposition::SevereSlow {
                            500.0
                        } else {
                            0.0
                        };
                    update_ranked_fallback(&mut fallbacks.soft_demoted, rank_cost, cand);
                    soft_demoted_sampled += 1;
                    if tier_all_soft_or_open
                        && evaluated == 0
                        && soft_demoted_sampled >= sample_k * 2
                    {
                        break;
                    }
                }
                continue;
            }

            if let Some(cost) = policy.evaluate_cost(&view, &prov_view, req, false) {
                evaluated += 1;
                let deadline = policy.attempt_ttft_deadline_ms(&view, &prov_view, req);
                best_candidates.push(build_pick_candidate(
                    slot,
                    &meta,
                    &view,
                    deadline,
                    cost,
                    sticky_migrated,
                    !req.sticky_key.is_empty(),
                    total_in_tier,
                    evaluated,
                    channel_weight,
                    eff_channel_weight,
                    weight_factor,
                    pg_counter,
                ));
                if evaluated >= sample_k || (evaluated > 0 && step + 1 >= (sample_k * 8).max(64)) {
                    break;
                }
            }
        }
        best_candidates
    }

    /// Processes attempt outcome feedback: updates EWMA TTFT, slow cooldown, 4-band quota hysteresis,
    /// online dual shadow price, sticky bindings, and WaveGuard dead-account quarantine.
    pub fn record_feedback(&self, feedback: AttemptFeedback) -> HostAction {
        let arena = self.arena.read().unwrap_or_else(|e| e.into_inner());
        let Some(&slot_id) = arena.by_id.get(&feedback.node_id) else {
            return HostAction::None;
        };
        let slot = &arena.slots[slot_id.0 as usize];
        let cfg = self.config.read().unwrap_or_else(|e| e.into_inner());
        let (provider, proxy_group) = {
            let meta = slot.meta.read().unwrap_or_else(|e| e.into_inner());
            (meta.provider.clone(), meta.proxy_group.clone())
        };

        match feedback.kind {
            AttemptFeedbackKind::Success {
                ttft_ms,
                prompt_tokens,
                cached_tokens,
                credit_used,
                ..
            } => {
                // Large prompts (>= 64k tokens by default) naturally incur long prefill TTFT;
                // never penalize a healthy account or poison EWMA/channel slow-tail for physics.
                let is_large_prompt = prompt_tokens >= cfg.health.large_prompt_slow_guard_tokens;
                let slow_ttft = ttft_ms.filter(|&ms| ms >= cfg.health.slow_ttft_threshold_ms);
                let ttft_for_health = if is_large_prompt && slow_ttft.is_some() {
                    None
                } else {
                    ttft_ms
                };
                if let Some(ms) = ttft_for_health.filter(|&ms| ms > 0) {
                    self.update_provider_ttft(&provider, ms as f64, cfg.health.ttft_ewma_alpha);
                }
                let was_sticky_hit = !feedback.sticky_key.is_empty()
                    && self
                        .sticky
                        .peek_slot(&feedback.sticky_key, &feedback.model, feedback.now_ms)
                        .is_some_and(|(_, nid)| nid == feedback.node_id);
                let ch_transition = self.channel_health.record_success(
                    &provider,
                    &feedback.model,
                    &slot.id,
                    ttft_for_health,
                    prompt_tokens,
                    cached_tokens,
                    was_sticky_hit,
                    feedback.now_ms,
                );
                {
                    let mut h = slot.health.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(ms) = slow_ttft.filter(|_| !is_large_prompt) {
                        // Succeeded on a non-large prompt, but TTFT exceeded slow threshold -> track per-model streak
                        h.record_slow_event(
                            &feedback.model,
                            ms,
                            false,
                            None,
                            feedback.now_ms,
                            &cfg.health,
                        );
                    } else {
                        h.record_fast_success(ttft_for_health, &feedback.model, &cfg.health);
                        self.wave_guard.clear_slow_wave(&provider);
                    }
                }
                let band_allows_sticky = {
                    let mut q = slot.quota.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(used) = credit_used.filter(|c| c.is_finite() && *c > 0.0) {
                        if let Some(rem) = q.remaining {
                            let next_rem = (rem - used).max(0.0);
                            q.remaining = Some(next_rem);
                            if let Some(ratio) = q.config.normalize_quota(next_rem, q.total) {
                                q.ratio = ratio;
                                q.band = q.config.transition(q.band, ratio);
                            }
                        }
                        // Online primal-dual shadow price subgradient step
                        let denom = q
                            .total
                            .or(q.config.reference_full_credits)
                            .unwrap_or(100.0)
                            .max(1.0);
                        q.dual_shadow_price =
                            (q.dual_shadow_price + cfg.dual_step_size * (used / denom)).min(10.0);
                    } else {
                        q.dual_shadow_price = (q.dual_shadow_price * 0.995).max(0.0);
                    }
                    q.band.allows_sticky()
                };
                if band_allows_sticky && !feedback.sticky_key.is_empty() && feedback.sticky_ttl_ms > 0 {
                    self.sticky.bind(
                        &feedback.sticky_key,
                        &feedback.model,
                        slot.slot_id,
                        &slot.id,
                        feedback.now_ms,
                        feedback.sticky_ttl_ms,
                    );
                }
                if let Some(t) = ch_transition {
                    return HostAction::ChannelStateChanged {
                        provider: t.provider,
                        model: t.model,
                        from_state: t.from_state,
                        to_state: t.to_state,
                        reason: t.reason,
                    };
                }
                HostAction::None
            }

            AttemptFeedbackKind::TtftTimeout { elapsed_ms } => {
                if elapsed_ms > 0 {
                    self.update_provider_ttft(
                        &provider,
                        elapsed_ms as f64,
                        cfg.health.ttft_ewma_alpha,
                    );
                }
                let ch_transition = self.channel_health.record_outage_failure(
                    &provider,
                    &feedback.model,
                    &slot.id,
                    feedback.now_ms,
                );
                let wave = self.wave_guard.observe_slow_timeout(
                    &provider,
                    &slot.id,
                    feedback.now_ms,
                    &cfg.health,
                );
                {
                    let mut h = slot.health.lock().unwrap_or_else(|e| e.into_inner());
                    h.record_slow_event(
                        &feedback.model,
                        elapsed_ms,
                        true,
                        None,
                        feedback.now_ms,
                        &cfg.health,
                    );
                }
                self.sticky.remove(&feedback.sticky_key, &feedback.model);
                if let Some(recent_failures) = wave {
                    return HostAction::WaveAlert {
                        provider,
                        proxy_group,
                        recent_failures,
                    };
                }
                if let Some(t) = ch_transition {
                    return HostAction::ChannelStateChanged {
                        provider: t.provider,
                        model: t.model,
                        from_state: t.from_state,
                        to_state: t.to_state,
                        reason: t.reason,
                    };
                }
                HostAction::None
            }

            AttemptFeedbackKind::StreamStallAbort { elapsed_ms } => {
                // Zero-token stream stall abort on a non-large prompt: break sticky binding so
                // retries immediately move off a stuck account, and advance per-(account, model)
                // slow streak (cooling on 2 consecutive stalls) without tripping provider-wide
                // WaveGuard or ChannelHealth outage breakers.
                self.sticky.remove(&feedback.sticky_key, &feedback.model);
                let mut h = slot.health.lock().unwrap_or_else(|e| e.into_inner());
                let trigger = cfg.health.slow_streak_trigger.min(2).max(1);
                h.record_slow_event(
                    &feedback.model,
                    elapsed_ms,
                    false,
                    Some(trigger),
                    feedback.now_ms,
                    &cfg.health,
                );
                HostAction::None
            }

            AttemptFeedbackKind::RateLimited { reset_at_ms } => {
                let mut h = slot.health.lock().unwrap_or_else(|e| e.into_inner());
                h.record_backoff(reset_at_ms, &feedback.model, feedback.now_ms, &cfg.health);
                self.sticky.remove(&feedback.sticky_key, &feedback.model);
                HostAction::None
            }

            AttemptFeedbackKind::QuotaExhausted { reset_at_ms } => {
                {
                    let mut q = slot.quota.lock().unwrap_or_else(|e| e.into_inner());
                    q.band = QuotaBand::Exhausted;
                    q.ratio = 0.0;
                    q.remaining = Some(0.0);
                }
                if reset_at_ms.is_some() {
                    let mut h = slot.health.lock().unwrap_or_else(|e| e.into_inner());
                    // Band 仍是账号级 `Exhausted`（真耗尽应有之义），但 reset 退避按出事模型记录，
                    // 避免把 reset 时间写成无差别账号级 backoff。
                    h.record_backoff(reset_at_ms, &feedback.model, feedback.now_ms, &cfg.health);
                }
                self.sticky.remove(&feedback.sticky_key, &feedback.model);
                HostAction::None
            }

            AttemptFeedbackKind::TransientFailure { is_network_or_proxy } => {
                let ch_transition = if is_network_or_proxy {
                    self.channel_health.record_outage_failure(
                        &provider,
                        &feedback.model,
                        &slot.id,
                        feedback.now_ms,
                    )
                } else {
                    None
                };
                let wave = if is_network_or_proxy {
                    self.wave_guard.observe_failure(
                        &provider,
                        &proxy_group,
                        &slot.id,
                        feedback.now_ms,
                        &cfg.health,
                    )
                } else {
                    None
                };
                let mut h = slot.health.lock().unwrap_or_else(|e| e.into_inner());
                h.record_backoff(None, "", feedback.now_ms, &cfg.health);
                if let Some(recent_failures) = wave {
                    return HostAction::WaveAlert {
                        provider,
                        proxy_group,
                        recent_failures,
                    };
                }
                if let Some(t) = ch_transition {
                    return HostAction::ChannelStateChanged {
                        provider: t.provider,
                        model: t.model,
                        from_state: t.from_state,
                        to_state: t.to_state,
                        reason: t.reason,
                    };
                }
                HostAction::None
            }

            AttemptFeedbackKind::CredentialDead { reason } => {
                self.sticky.remove(&feedback.sticky_key, &feedback.model);
                // Critical WaveGuard check: if >= K accounts in this provider/proxy failed in the last 30s,
                // DO NOT quarantine/disable the account — treat as protective backoff!
                if let Some(recent_failures) = self.wave_guard.observe_failure(
                    &provider,
                    &proxy_group,
                    &slot.id,
                    feedback.now_ms,
                    &cfg.health,
                ) {
                    let mut h = slot.health.lock().unwrap_or_else(|e| e.into_inner());
                    h.state = HealthState::TempBackoff;
                    h.state_until_ms = feedback
                        .now_ms
                        .saturating_add(cfg.health.wave_protective_backoff_ms);
                    return HostAction::WaveAlert {
                        provider,
                        proxy_group,
                        recent_failures,
                    };
                }
                let mut h = slot.health.lock().unwrap_or_else(|e| e.into_inner());
                h.state = HealthState::Quarantined;
                h.quarantine_reason = Some(reason.clone());
                HostAction::QuarantineAccount {
                    node_id: slot.id.clone(),
                    provider,
                    reason,
                }
            }

            AttemptFeedbackKind::NeutralAbort => HostAction::None,
        }
    }

    /// Snapshot of current non-zero in-flight counts (`node_id -> inflight`).
    pub fn inflight_snapshot(&self) -> Vec<(String, usize)> {
        let arena = self.arena.read().unwrap_or_else(|e| e.into_inner());
        let mut out = Vec::new();
        for slot in &arena.slots {
            let count = slot.inflight.load(Ordering::Relaxed) as usize;
            if count > 0 {
                out.push((slot.id.clone(), count));
            }
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    /// Snapshot of EWMA TTFT (`node_id -> ms`) for observability panels.
    pub fn ttft_snapshot(&self) -> HashMap<String, i64> {
        let arena = self.arena.read().unwrap_or_else(|e| e.into_inner());
        let mut out = HashMap::new();
        for slot in &arena.slots {
            let ms = slot
                .health
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .ewma_ttft_ms;
            if ms > 0.0 {
                out.insert(slot.id.clone(), ms.round() as i64);
            }
        }
        out
    }

    /// Total dispatched counts per registered slot (used by replay / Gini fairness tests).
    pub fn dispatched_counts(&self) -> Vec<u64> {
        let arena = self.arena.read().unwrap_or_else(|e| e.into_inner());
        arena
            .slots
            .iter()
            .map(|s| s.dispatched.load(Ordering::Relaxed))
            .collect()
    }

    pub fn clear_sticky(&self) {
        self.sticky.clear_all();
    }

    /// Removes sticky bindings matching `predicate(sticky_key, model)` from the live sharded table.
    pub fn clear_sticky_matching(&self, predicate: impl Fn(&str, &str) -> bool) -> usize {
        self.sticky.remove_matching(predicate)
    }

    /// Returns a read-only snapshot of live sticky bindings from the authoritative sharded table.
    pub fn sticky_snapshot(&self, model: Option<&str>, now_ms: i64) -> Vec<StickyEntrySnapshot> {
        self.sticky.snapshot_entries(model, now_ms)
    }

    /// Records a model-level local skip window (e.g. user limiter rule or persisted cooldown mirror)
    /// WITHOUT mutating `failure_streak`, `HealthState`, `WaveGuard`, or `ChannelHealth`.
    pub fn mark_model_skip_until(
        &self,
        node_id: &str,
        model: &str,
        until_ms: i64,
        now_ms: i64,
    ) {
        if node_id.is_empty() || model.is_empty() || until_ms <= now_ms {
            return;
        }
        let arena = self.arena.read().unwrap_or_else(|e| e.into_inner());
        let Some(&slot_id) = arena.by_id.get(node_id) else {
            return;
        };
        let slot = &arena.slots[slot_id.0 as usize];
        let mut h = slot.health.lock().unwrap_or_else(|e| e.into_inner());
        let entry = h.model_cooldowns.entry(model.to_string()).or_insert(0);
        if until_ms > *entry {
            *entry = until_ms;
        }
    }

    /// Bulk pre-warms unexpired persisted per-model cooldowns (`node_id`, `model`, `until_ms`)
    /// into slot `model_cooldowns` under a single arena read lock (used on startup / snapshot sync)
    /// WITHOUT mutating `failure_streak`, `HealthState`, `WaveGuard`, or `ChannelHealth`.
    pub fn seed_model_cooldowns(&self, entries: &[(String, String, i64)], now_ms: i64) {
        if entries.is_empty() {
            return;
        }
        let arena = self.arena.read().unwrap_or_else(|e| e.into_inner());
        for (node_id, model, until_ms) in entries {
            if node_id.is_empty() || model.is_empty() || *until_ms <= now_ms {
                continue;
            }
            let Some(&slot_id) = arena.by_id.get(node_id) else {
                continue;
            };
            let slot = &arena.slots[slot_id.0 as usize];
            let mut h = slot.health.lock().unwrap_or_else(|e| e.into_inner());
            let entry = h.model_cooldowns.entry(model.clone()).or_insert(0);
            if *until_ms > *entry {
                *entry = *until_ms;
            }
        }
    }

    /// Read-only view of live per-node cooldown (`SlowCooldown`/`TempBackoff`) and `Quarantined` sets
    /// for reconciliation with admin queue previews (`/api/routing/queue`).
    pub fn health_queue_facts(
        &self,
        now_ms: i64,
    ) -> (HashMap<String, i64>, std::collections::HashSet<String>) {
        let arena = self.arena.read().unwrap_or_else(|e| e.into_inner());
        let mut resting = HashMap::new();
        let mut quarantined = std::collections::HashSet::new();
        for slot in &arena.slots {
            let h = slot.health.lock().unwrap_or_else(|e| e.into_inner());
            match h.state {
                HealthState::Quarantined => {
                    quarantined.insert(slot.id.clone());
                }
                HealthState::SlowCooldown | HealthState::TempBackoff
                    if h.state_until_ms > now_ms =>
                {
                    resting.insert(slot.id.clone(), h.state_until_ms);
                }
                _ => {}
            }
        }
        (resting, quarantined)
    }

    /// Captures a lock-light macro telemetry summary across all registered accounts & channels.
    pub fn probe_summary(&self, now_ms: i64) -> PoolProbeSummary {
        let arena = self.arena.read().unwrap_or_else(|e| e.into_inner());
        let cfg = self.config.read().unwrap_or_else(|e| e.into_inner());
        let mut by_prov: BTreeMap<String, (ProviderProbeSummary, Vec<u64>, f64, usize)> =
            BTreeMap::new();
        let mut total_inflight = 0u32;
        let mut total_dispatched = 0u64;
        let mut enabled_routable_slots = 0usize;

        for slot in &arena.slots {
            let meta = slot.meta.read().unwrap_or_else(|e| e.into_inner()).clone();
            let inflight = slot.inflight.load(Ordering::Relaxed);
            let disp = slot.dispatched.load(Ordering::Relaxed);
            total_inflight = total_inflight.saturating_add(inflight);
            total_dispatched = total_dispatched.saturating_add(disp);

            let entry = by_prov.entry(meta.provider.clone()).or_insert_with(|| {
                (
                    ProviderProbeSummary {
                        provider: meta.provider.clone(),
                        priority_tier: meta.priority_tier,
                        wave_degraded: self.wave_guard.is_provider_degraded(
                            &meta.provider,
                            now_ms,
                            &cfg.health,
                        ) || self.wave_guard.is_provider_slow_degraded(
                            &meta.provider,
                            now_ms,
                            &cfg.health,
                        ),
                        ..Default::default()
                    },
                    Vec::new(),
                    0.0,
                    0,
                )
            });
            if meta.priority_tier < entry.0.priority_tier {
                entry.0.priority_tier = meta.priority_tier;
            }
            entry.0.total_nodes += 1;
            entry.0.inflight = entry.0.inflight.saturating_add(inflight);
            entry.0.total_dispatched = entry.0.total_dispatched.saturating_add(disp);

            if !meta.enabled || !meta.has_credentials {
                continue;
            }
            enabled_routable_slots += 1;
            entry.0.enabled_routable += 1;
            entry.1.push(disp);

            let (h_state, ewma, has_model_slow) = {
                let mut h = slot.health.lock().unwrap_or_else(|e| e.into_inner());
                let st = h.refresh_clock(now_ms);
                (st, h.ewma_ttft_ms, h.has_active_model_slow_cooldown(now_ms))
            };
            if ewma > 0.0 {
                entry.2 += ewma;
                entry.3 += 1;
            }
            match h_state {
                HealthState::Active if has_model_slow => entry.0.health_slow_cooldown += 1,
                HealthState::Active => entry.0.health_active += 1,
                HealthState::SlowCooldown => entry.0.health_slow_cooldown += 1,
                HealthState::TempBackoff => entry.0.health_temp_backoff += 1,
                HealthState::Probation => entry.0.health_probation += 1,
                HealthState::Quarantined => entry.0.health_quarantined += 1,
            }

            let band = slot.quota.lock().unwrap_or_else(|e| e.into_inner()).band;
            match band {
                QuotaBand::Full => entry.0.band_full += 1,
                QuotaBand::Throttle => entry.0.band_throttle += 1,
                QuotaBand::DrainOnly => entry.0.band_drain_only += 1,
                QuotaBand::Exhausted => entry.0.band_exhausted += 1,
            }
        }

        let proxy_counters_guard = self.proxy_counters.read().unwrap_or_else(|e| e.into_inner());
        let mut providers: Vec<ProviderProbeSummary> = by_prov
            .into_values()
            .map(|(mut sum, disp_vec, ttft_sum, ttft_n)| {
                sum.load_gini = replay::gini_coefficient(&disp_vec);
                sum.mean_ewma_ttft_ms = if ttft_n > 0 {
                    (ttft_sum / ttft_n as f64 * 10.0).round() / 10.0
                } else {
                    0.0
                };
                if let Some(cap_map) = arena.provider_proxy_capacities.get(&sum.provider) {
                    let mut pg_list: Vec<ProxyGroupProbeSummary> = cap_map
                        .iter()
                        .map(|(pg, &routable_nodes)| {
                            let counter = proxy_counters_guard
                                .get(&(sum.provider.clone(), pg.clone()))
                                .or_else(|| {
                                    // HashMap<(String, String), _> lookup fallback is exact via clone above
                                    None
                                });
                            let (inflight, recent_dispatches_60s, total_dispatched) = match counter {
                                Some(c) => (
                                    c.inflight(),
                                    (c.recent_60s(now_ms) * 10.0).round() / 10.0,
                                    c.dispatched(),
                                ),
                                None => (0, 0.0, 0),
                            };
                            ProxyGroupProbeSummary {
                                proxy_group: pg.clone(),
                                routable_nodes,
                                inflight,
                                recent_dispatches_60s,
                                total_dispatched,
                                wave_degraded: self.wave_guard.is_proxy_group_degraded(
                                    &sum.provider,
                                    pg,
                                    now_ms,
                                    &cfg.health,
                                ),
                            }
                        })
                        .collect();
                    pg_list.sort_by(|a, b| a.proxy_group.cmp(&b.proxy_group));
                    sum.proxy_groups = pg_list;
                }
                sum
            })
            .collect();
        providers.sort_by(|a, b| {
            a.priority_tier
                .cmp(&b.priority_tier)
                .then_with(|| a.provider.cmp(&b.provider))
        });

        PoolProbeSummary {
            sampled_at_ms: now_ms,
            total_slots: arena.slots.len(),
            enabled_routable_slots,
            total_inflight,
            total_dispatched,
            active_sticky_sessions: self.sticky.active_count(now_ms),
            providers,
            channels: self.channel_health.probe_summaries(now_ms),
            channel_weights: self
                .dynamic_weights
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .probe_summaries(now_ms),
        }
    }

    fn slot_in_scope(&self, slot: &NodeSlot, req: &ScheduleRequest<'_>) -> bool {
        if req.excluded_node_ids.iter().any(|id| id == &slot.id) {
            return false;
        }
        if let Some(ex) = req.route_excluded_ids {
            if ex.contains(&slot.id) {
                return false;
            }
        }
        if let Some(allow) = req.route_allowed_ids {
            if !allow.contains(&slot.id) {
                return false;
            }
        }
        let meta = slot.meta.read().unwrap_or_else(|e| e.into_inner());
        req.allowed_providers.is_empty()
            || req.allowed_providers.contains(&meta.provider.as_str())
    }

    fn update_provider_ttft(&self, provider: &str, sample_ms: f64, alpha: f64) {
        if provider.is_empty() || sample_ms <= 0.0 || !sample_ms.is_finite() {
            return;
        }
        let alpha = alpha.clamp(0.01, 1.0);
        let mut map = self.provider_ttft.write().unwrap_or_else(|e| e.into_inner());
        let entry = map.entry(provider.to_string()).or_insert(sample_ms);
        *entry = (1.0 - alpha) * *entry + alpha * sample_ms;
    }

    fn get_provider_ttft(&self, provider: &str) -> f64 {
        self.provider_ttft
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(provider)
            .copied()
            .unwrap_or(0.0)
    }

    fn provider_proxy_snapshot(
        &self,
        arena: &ArenaIndex,
        provider: &str,
        now_ms: i64,
    ) -> ProviderProxySnapshot {
        let Some(cap_map) = arena.provider_proxy_capacities.get(provider) else {
            return ProviderProxySnapshot::default();
        };
        let total_grouped = arena.provider_grouped_total.get(provider).copied().unwrap_or(0);
        if cap_map.is_empty() || total_grouped == 0 {
            return ProviderProxySnapshot::default();
        }
        let counters = self.proxy_counters.read().unwrap_or_else(|e| e.into_inner());
        let mut groups = HashMap::with_capacity(cap_map.len());
        let mut total_inflight = 0u32;
        let mut total_recent_60s = 0.0f64;
        for (pg, &count) in cap_map {
            let share = count as f64 / total_grouped as f64;
            let counter = counters
                .iter()
                .find(|((p, g), _)| p == provider && g == pg)
                .map(|(_, c)| c.clone());
            let (inf, rec) = match &counter {
                Some(c) => (c.inflight(), c.recent_60s(now_ms)),
                None => (0, 0.0),
            };
            total_inflight = total_inflight.saturating_add(inf);
            total_recent_60s += rec;
            groups.insert(
                pg.clone(),
                ProxyGroupLive {
                    inflight: inf,
                    recent_60s: rec,
                    capacity_share: share,
                    counter,
                },
            );
        }
        ProviderProxySnapshot {
            group_count: cap_map.len() as u32,
            total_inflight,
            total_recent_60s,
            groups,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn snapshot_slot_views<'a>(
        &self,
        arena: &ArenaIndex,
        slot: &'a NodeSlot,
        meta: &'a NodeDescriptor,
        model: &str,
        now_ms: i64,
        health_cfg: &HealthConfig,
    ) -> (NodeRuntimeView<'a>, ProviderRuntimeView, Option<Arc<ProxyGroupCounter>>) {
        let (health_state, ewma_ttft, slow_streak) = {
            let mut h = slot.health.lock().unwrap_or_else(|e| e.into_inner());
            let st = h.refresh_clock(now_ms);
            (st, h.ewma_ttft_ms, h.slow_streak_for(model))
        };
        let (band, ratio, weight, shadow) = {
            let q = slot.quota.lock().unwrap_or_else(|e| e.into_inner());
            let w = q.config.new_flow_weight(q.band, q.ratio);
            (q.band, q.ratio, w, q.dual_shadow_price)
        };
        let p_snap = self.provider_proxy_snapshot(arena, &meta.provider, now_ms);
        let live_pg = p_snap.groups.get(&meta.proxy_group);
        let fallback_counter = if live_pg.is_none() && !meta.proxy_group.is_empty() {
            self.proxy_counters
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .find(|((p, g), _)| p == &meta.provider && g == &meta.proxy_group)
                .map(|(_, c)| c.clone())
        } else {
            None
        };
        let proxy_counter = live_pg.and_then(|g| g.counter.clone()).or(fallback_counter);
        let view = NodeRuntimeView {
            slot_id: slot.slot_id,
            id: &slot.id,
            provider: &meta.provider,
            proxy_group: &meta.proxy_group,
            priority_tier: meta.priority_tier,
            max_concurrent: meta.max_concurrent,
            inflight: slot.inflight.load(Ordering::Acquire),
            health: health_state,
            quota_band: band,
            quota_ratio: ratio,
            quota_new_flow_weight: weight,
            ewma_ttft_ms: ewma_ttft,
            slow_streak,
            dual_shadow_price: shadow,
            total_dispatched: slot.dispatched.load(Ordering::Relaxed),
            proxy_wave_degraded: self.wave_guard.is_proxy_group_degraded(
                &meta.provider,
                &meta.proxy_group,
                now_ms,
                health_cfg,
            ),
            proxy_group_inflight: live_pg.map_or(0, |g| g.inflight),
            proxy_group_recent_dispatches: live_pg.map_or(0.0, |g| g.recent_60s),
            proxy_group_capacity_share: live_pg.map_or(0.0, |g| g.capacity_share),
        };
        let prov_view = ProviderRuntimeView {
            provider: meta.provider.clone(),
            wave_degraded: self
                .wave_guard
                .is_provider_degraded(&meta.provider, now_ms, health_cfg)
                || self
                    .wave_guard
                    .is_provider_slow_degraded(&meta.provider, now_ms, health_cfg),
            provider_ewma_ttft_ms: self
                .channel_health
                .model_ewma_ttft(&meta.provider, model)
                .unwrap_or_else(|| self.get_provider_ttft(&meta.provider)),
            proxy_group_count: p_snap.group_count,
            proxy_total_inflight: p_snap.total_inflight,
            proxy_total_recent_dispatches: p_snap.total_recent_60s,
            ..Default::default()
        };
        (view, prov_view, proxy_counter)
    }
}

#[derive(Default)]
struct RejectSignals {
    saw_any_in_scope: bool,
    saw_busy: bool,
    saw_soft_drained: bool,
    saw_quota_exhausted: bool,
    earliest_cooldown: Option<i64>,
}

#[derive(Default)]
struct FallbackBuckets {
    soft_demoted: Option<(f64, PickCandidate)>,
    drain: Option<(f64, PickCandidate)>,
    slow_wave: Option<(f64, PickCandidate)>,
    soft_cooldown: Option<(i64, PickCandidate)>,
    open_channel: Option<(f64, PickCandidate)>,
}

fn provider_all_slices<'a>(arena: &'a ArenaIndex, provider: &str) -> Vec<&'a [SlotId]> {
    let Some(tier_map) = arena.by_provider_tiers.get(provider) else {
        return Vec::new();
    };
    tier_map
        .values()
        .filter(|list| !list.is_empty())
        .map(Vec::as_slice)
        .collect()
}

#[derive(Clone, Copy)]
struct RouteWeightOverride {
    tier: i32,
    base_weight: u32,
    effective_weight: u32,
    factor: f64,
    allow_soft_demoted_primary: bool,
}

impl RouteWeightOverride {
    fn static_weight(tier: i32, weight: u32) -> Self {
        Self {
            tier,
            base_weight: weight,
            effective_weight: weight,
            factor: 1.0,
            allow_soft_demoted_primary: false,
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn measure_provider_capacity(
    arena: &ArenaIndex,
    provider: &str,
    model: &str,
    excluded_node_ids: &[String],
    route_excluded_ids: Option<&std::collections::HashSet<String>>,
    route_allowed_ids: Option<&std::collections::HashSet<String>>,
    soft_drain_ids: Option<&std::collections::HashSet<String>>,
    now_ms: i64,
) -> dynamic_weight::ProviderCapacitySample {
    let mut sample = dynamic_weight::ProviderCapacitySample::default();
    let Some(tier_map) = arena.by_provider_tiers.get(provider) else {
        return sample;
    };
    for slot_ids in tier_map.values() {
        for &slot_id in slot_ids {
            let slot = &arena.slots[slot_id.0 as usize];
            if let Some(allow) = route_allowed_ids {
                if !allow.contains(&slot.id) {
                    continue;
                }
            }
            let (enabled, has_creds, cooldown_until, max_concurrent) = {
                let meta = slot.meta.read().unwrap_or_else(|e| e.into_inner());
                (
                    meta.enabled,
                    meta.has_credentials,
                    meta.cooldown_until_ms,
                    meta.max_concurrent,
                )
            };
            if !enabled || !has_creds {
                continue;
            }
            let conf_cap = if max_concurrent > 0 {
                max_concurrent
            } else {
                dynamic_weight::UNCAPPED_REF_SLOTS
            };
            sample.configured_slots = sample.configured_slots.saturating_add(conf_cap);

            if route_excluded_ids.is_some_and(|set| set.contains(&slot.id))
                || soft_drain_ids.is_some_and(|set| set.contains(&slot.id))
                || cooldown_until > now_ms
            {
                continue;
            }
            let (effective_health, model_cooling) = {
                let h = slot.health.lock().unwrap_or_else(|e| e.into_inner());
                let st = if matches!(h.state, HealthState::SlowCooldown | HealthState::TempBackoff)
                    && now_ms >= h.state_until_ms
                {
                    HealthState::Probation
                } else {
                    h.state
                };
                (st, h.model_cooling_until(model, now_ms).is_some())
            };
            if model_cooling
                || matches!(
                    effective_health,
                    HealthState::Quarantined | HealthState::SlowCooldown | HealthState::TempBackoff
                )
            {
                continue;
            }
            let allows_new = {
                let q = slot.quota.lock().unwrap_or_else(|e| e.into_inner());
                q.band.allows_new_flow()
            };
            if !allows_new {
                continue;
            }

            let is_prob = matches!(effective_health, HealthState::Probation);
            let inflight = slot.inflight.load(Ordering::Relaxed);
            let req_excluded = !excluded_node_ids.is_empty()
                && excluded_node_ids.iter().any(|id| id == &slot.id);

            if !is_prob && max_concurrent == 0 {
                let ref_cap = dynamic_weight::UNCAPPED_REF_SLOTS;
                sample.avail_slots = sample.avail_slots.saturating_add(ref_cap);
                sample.avail_inflight = sample.avail_inflight.saturating_add(inflight.min(ref_cap));
                let free = ref_cap.saturating_sub(inflight).max(1);
                sample.free_slots_pool = sample.free_slots_pool.saturating_add(free);
                sample.has_uncapped_avail_pool = true;
                if !req_excluded {
                    sample.free_slots_req = sample.free_slots_req.saturating_add(free);
                    sample.has_uncapped_avail_req = true;
                }
            } else {
                let cap = if is_prob { 1 } else { max_concurrent };
                let clamped_inf = inflight.min(cap);
                let free = cap.saturating_sub(clamped_inf);
                sample.avail_slots = sample.avail_slots.saturating_add(cap);
                sample.avail_inflight = sample.avail_inflight.saturating_add(clamped_inf);
                sample.free_slots_pool = sample.free_slots_pool.saturating_add(free);
                if !req_excluded {
                    sample.free_slots_req = sample.free_slots_req.saturating_add(free);
                }
            }
        }
    }
    sample
}

#[derive(Clone)]
struct PickCandidate {
    cost: f64,
    slot: Arc<NodeSlot>,
    max_conc: u32,
    is_prob: bool,
    pg_counter: Option<Arc<ProxyGroupCounter>>,
    tel: DecisionTelemetry,
}

#[allow(clippy::too_many_arguments)]
fn build_pick_candidate(
    slot: &Arc<NodeSlot>,
    meta: &NodeDescriptor,
    view: &NodeRuntimeView<'_>,
    deadline_ms: u64,
    cost: f64,
    sticky_migrated: bool,
    sticky_requested: bool,
    pool_candidates: usize,
    sampled_k: usize,
    channel_weight: u32,
    effective_channel_weight: u32,
    channel_weight_factor: f64,
    pg_counter: Option<Arc<ProxyGroupCounter>>,
) -> PickCandidate {
    let tel = DecisionTelemetry {
        picked_slot: slot.slot_id.0,
        picked_provider: meta.provider.clone(),
        priority_tier: view.priority_tier,
        channel_weight,
        effective_channel_weight,
        channel_weight_factor,
        sticky_requested,
        sticky_hit: false,
        sticky_migrated,
        quota_band: view.quota_band,
        quota_ratio: view.quota_ratio,
        quota_weight: view.quota_new_flow_weight,
        health_state: view.health,
        inflight_at_pick: view.inflight,
        max_concurrent: meta.max_concurrent,
        ewma_ttft_ms: view.ewma_ttft_ms,
        attempt_deadline_ms: deadline_ms,
        cost_score: cost,
        pool_candidates,
        sampled_k,
        dual_shadow_price: view.dual_shadow_price,
    };
    PickCandidate {
        cost,
        slot: slot.clone(),
        max_conc: meta.max_concurrent,
        is_prob: matches!(view.health, HealthState::Probation),
        pg_counter,
        tel,
    }
}

fn update_ranked_fallback(
    target: &mut Option<(f64, PickCandidate)>,
    rank_cost: f64,
    cand: PickCandidate,
) {
    if target
        .as_ref()
        .is_none_or(|(best_cost, _)| rank_cost < *best_cost)
    {
        *target = Some((rank_cost, cand));
    }
}

fn try_commit_candidate(
    mut cand: PickCandidate,
    now_ms: i64,
    commit_dispatch: bool,
) -> Option<(ScheduleDecision, ConcurrencyLease)> {
    let (inflight_after, lease) = try_acquire_with_proxy(
        &cand.slot,
        cand.max_conc,
        cand.is_prob,
        cand.pg_counter,
        now_ms,
        commit_dispatch,
    )?;
    cand.tel.inflight_at_pick = inflight_after.saturating_sub(1);
    let decision = ScheduleDecision {
        slot_id: cand.slot.slot_id,
        node_id: cand.slot.id.clone(),
        provider: cand.tel.picked_provider.clone(),
        attempt_ttft_deadline_ms: cand.tel.attempt_deadline_ms,
        sticky_hit: false,
        telemetry: cand.tel,
        swrr_commit: None,
    };
    Some((decision, lease))
}

fn proxy_stats_for(
    snaps: &HashMap<&str, ProviderProxySnapshot>,
    provider: &str,
    proxy_group: &str,
) -> (u32, f64, f64, Option<Arc<ProxyGroupCounter>>) {
    if proxy_group.is_empty() {
        return (0, 0.0, 0.0, None);
    }
    let Some(snap) = snaps.get(provider) else {
        return (0, 0.0, 0.0, None);
    };
    match snap.groups.get(proxy_group) {
        Some(live) => (
            live.inflight,
            live.recent_60s,
            live.capacity_share,
            live.counter.clone(),
        ),
        None => (0, 0.0, 0.0, None),
    }
}

fn try_acquire_with_proxy(
    slot: &Arc<NodeSlot>,
    max_concurrent: u32,
    is_prob: bool,
    proxy_counter: Option<Arc<ProxyGroupCounter>>,
    now_ms: i64,
    commit_dispatch: bool,
) -> Option<(u32, ConcurrencyLease)> {
    let inflight_after = slot.try_acquire_slot(max_concurrent, is_prob, commit_dispatch)?;
    if let Some(pc) = &proxy_counter {
        pc.acquire(now_ms, commit_dispatch);
    }
    Some((
        inflight_after,
        ConcurrencyLease {
            slot: Some(slot.clone()),
            proxy_counter,
            dispatch_committed: commit_dispatch,
        },
    ))
}

#[allow(clippy::too_many_arguments)]
fn build_decision(
    slot: &NodeSlot,
    view: &NodeRuntimeView<'_>,
    deadline_ms: u64,
    sticky_hit: bool,
    sticky_migrated: bool,
    score: f64,
    pool_candidates: usize,
    sampled_k: usize,
    channel_weight: u32,
) -> ScheduleDecision {
    ScheduleDecision {
        slot_id: slot.slot_id,
        node_id: slot.id.clone(),
        provider: view.provider.to_string(),
        attempt_ttft_deadline_ms: deadline_ms,
        sticky_hit,
        telemetry: DecisionTelemetry {
            picked_slot: slot.slot_id.0,
            picked_provider: view.provider.to_string(),
            priority_tier: view.priority_tier,
            channel_weight,
            effective_channel_weight: channel_weight,
            channel_weight_factor: 1.0,
            sticky_requested: sticky_hit || sticky_migrated,
            sticky_hit,
            sticky_migrated,
            quota_band: view.quota_band,
            quota_ratio: view.quota_ratio,
            quota_weight: view.quota_new_flow_weight,
            health_state: view.health,
            inflight_at_pick: view.inflight,
            max_concurrent: view.max_concurrent,
            ewma_ttft_ms: view.ewma_ttft_ms,
            attempt_deadline_ms: deadline_ms,
            cost_score: score,
            pool_candidates,
            sampled_k,
            dual_shadow_price: view.dual_shadow_price,
        },
        swrr_commit: None,
    }
}

fn index_across_slices(slices: &[&[SlotId]], mut idx: usize) -> SlotId {
    for slice in slices {
        if idx < slice.len() {
            return slice[idx];
        }
        idx -= slice.len();
    }
    slices[0][0]
}

fn gcd(mut a: usize, mut b: usize) -> usize {
    while b != 0 {
        let r = a % b;
        a = b;
        b = r;
    }
    a
}

fn coprime_stride(n: usize) -> usize {
    if n <= 1 {
        return 1;
    }
    let mut s = ((n as f64) * 0.618_033_988_75).round() as usize;
    s = s.clamp(1, n - 1);
    for _ in 0..n {
        if gcd(s, n) == 1 {
            return s;
        }
        s += 1;
        if s >= n {
            s = 1;
        }
    }
    1
}

fn update_min(slot: &mut Option<i64>, candidate: i64) {
    if candidate > 0 && slot.is_none_or(|cur| candidate < cur) {
        *slot = Some(candidate);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replay::{run_trace_replay, TraceItem};

    #[test]
    fn four_band_quota_hysteresis_prevents_boundary_oscillation() {
        let scheduler = Scheduler::default();
        let mut node = NodeDescriptor::new("acc-1", "codearts");
        node.initial_remaining_quota = Some(100.0);
        node.initial_total_quota = Some(100.0);
        let mut full_backup = NodeDescriptor::new("acc-full", "codearts");
        full_backup.initial_remaining_quota = Some(90.0);
        full_backup.initial_total_quota = Some(100.0);
        scheduler.sync_nodes(&[node, full_backup], 1_000);

        // 100% -> Full
        assert_eq!(scheduler.update_quota("acc-1", 25.0, Some(100.0)), Some(QuotaBand::Full));
        // Drop to 15% (<= B1_down 20%) -> Throttle
        assert_eq!(scheduler.update_quota("acc-1", 15.0, Some(100.0)), Some(QuotaBand::Throttle));
        // Slight bounce to 25% (< B1_up 30%) -> stays in Throttle (no chattering!)
        assert_eq!(scheduler.update_quota("acc-1", 25.0, Some(100.0)), Some(QuotaBand::Throttle));
        // Drop to 4% (<= B2_down 5%) -> DrainOnly (sticky allowed, new flow prefers Full backup!)
        assert_eq!(scheduler.update_quota("acc-1", 4.0, Some(100.0)), Some(QuotaBand::DrainOnly));

        let providers = ["codearts"];
        let new_req = ScheduleRequest {
            model: "glm-5",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 2_000,
        };
        // With acc-full healthy, new flow strictly avoids DrainOnly acc-1
        let (dec_full, lease_full) = scheduler.schedule(&new_req).expect("picks full backup");
        assert_eq!(dec_full.node_id, "acc-full");
        drop(lease_full);

        // When only acc-1 (DrainOnly) remains, drain_fallback still serves instead of 503
        assert_eq!(scheduler.update_quota("acc-full", 0.0, Some(100.0)), Some(QuotaBand::Exhausted));
        let (dec_drain, lease_drain) = scheduler.schedule(&new_req).expect("drain_fallback serves");
        assert_eq!(dec_drain.node_id, "acc-1");
        assert_eq!(dec_drain.telemetry.quota_band, QuotaBand::DrainOnly);
        drop(lease_drain);

        // Drop acc-1 to 0.2% (<= B3_down 0.5%) -> Exhausted -> strictly rejects!
        assert_eq!(scheduler.update_quota("acc-1", 0.2, Some(100.0)), Some(QuotaBand::Exhausted));
        assert_eq!(scheduler.schedule(&new_req).unwrap_err(), RejectReason::AllQuotaExhausted);
        // Small refund to 6% (< B2_up 10%) -> MUST remain Exhausted (enablement hysteresis!)
        assert_eq!(scheduler.update_quota("acc-1", 6.0, Some(100.0)), Some(QuotaBand::Exhausted));
        // Replenish to 12% (>= B2_up 10%) -> recovers to Throttle (in Probation single-flight mode!)
        assert_eq!(scheduler.update_quota("acc-1", 12.0, Some(100.0)), Some(QuotaBand::Throttle));
        let (dec, _lease) = scheduler.schedule(&new_req).expect("recovered node accepts probe");
        assert_eq!(dec.telemetry.health_state, HealthState::Probation);
    }

    #[test]
    fn drain_only_preserves_existing_sticky_session_while_blocking_new_sessions() {
        let scheduler = Scheduler::default();
        let mut n1 = NodeDescriptor::new("acc-sticky", "loomy");
        n1.initial_remaining_quota = Some(80.0);
        n1.initial_total_quota = Some(100.0);
        let mut n2 = NodeDescriptor::new("acc-fresh", "loomy");
        n2.initial_remaining_quota = Some(90.0);
        n2.initial_total_quota = Some(100.0);
        scheduler.sync_nodes(&[n1, n2], 1_000);

        let providers = ["loomy"];
        let req1 = ScheduleRequest {
            model: "claude-4",
            allowed_providers: &providers,
            sticky_key: "ctx:userA",
            sticky_ttl_ms: 300_000,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 1_000,
        };
        let (dec1, lease1) = scheduler.schedule(&req1).unwrap();
        let sticky_node = dec1.node_id.clone();
        let other_node = if sticky_node == "acc-sticky" {
            "acc-fresh"
        } else {
            "acc-sticky"
        };
        drop(lease1);
        scheduler.record_feedback(AttemptFeedback {
            node_id: sticky_node.clone(),
            model: "claude-4".into(),
            sticky_key: "ctx:userA".into(),
            sticky_ttl_ms: 300_000,
            kind: AttemptFeedbackKind::Success {
                ttft_ms: Some(1_200),
                total_ms: 3_000,
                prompt_tokens: 2_000,
                completion_tokens: 300,
                cached_tokens: 0,
                credit_used: None,
            },
            now_ms: 4_000,
        });

        // Push sticky_node into DrainOnly (3% remaining <= B2_down 5%)
        assert_eq!(scheduler.update_quota(&sticky_node, 3.0, Some(100.0)), Some(QuotaBand::DrainOnly));

        // Existing sticky userA STILL hits sticky_node to preserve prompt cache!
        let (dec_sticky, _lease_s) = scheduler.schedule(&req1).expect("sticky preserved in DrainOnly");
        assert!(dec_sticky.sticky_hit);
        assert_eq!(dec_sticky.node_id, sticky_node);
        assert_eq!(dec_sticky.telemetry.quota_band, QuotaBand::DrainOnly);
        drop(_lease_s);

        // Brand-new userB is routed to Full other_node instead of DrainOnly sticky_node!
        let req_new = ScheduleRequest {
            sticky_key: "ctx:userB",
            ..req1
        };
        for _ in 0..10 {
            let (dec_b, lease_b) = scheduler.schedule(&req_new).expect("new session avoids DrainOnly");
            assert_eq!(dec_b.node_id, other_node);
            drop(lease_b);
        }

        // If other_node also becomes Exhausted, DrainOnly fallback still keeps userB alive
        assert_eq!(scheduler.update_quota(other_node, 0.0, Some(100.0)), Some(QuotaBand::Exhausted));
        let (dec_fallback, lease_fb) = scheduler.schedule(&req_new).expect("drain_fallback keeps serving");
        assert_eq!(dec_fallback.node_id, sticky_node);
        drop(lease_fb);

        // Once sticky_node drops to Exhausted (0.2%), new session is rejected
        assert_eq!(scheduler.update_quota(&sticky_node, 0.2, Some(100.0)), Some(QuotaBand::Exhausted));
        assert_eq!(scheduler.schedule(&req_new).unwrap_err(), RejectReason::AllQuotaExhausted);
    }

    #[test]
    fn global_atomic_max_concurrent_never_exceeded_under_contention() {
        let scheduler = Arc::new(Scheduler::default());
        let mut node = NodeDescriptor::new("acc-cap2", "codearts");
        node.max_concurrent = 2;
        scheduler.sync_nodes(&[node], 1_000);

        let providers = ["codearts"];
        let req = ScheduleRequest {
            model: "glm-5",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 1_000,
        };
        let (_d1, l1) = scheduler.schedule(&req).expect("slot 1");
        let (_d2, l2) = scheduler.schedule(&req).expect("slot 2");
        assert_eq!(scheduler.schedule(&req).unwrap_err(), RejectReason::AllBusy);
        drop(l1);
        let (_d3, _l3) = scheduler.schedule(&req).expect("slot freed after drop");
        drop(l2);
    }

    #[test]
    fn wave_guard_prevents_mass_quarantine_on_upstream_outage() {
        let scheduler = Scheduler::default();
        let nodes: Vec<_> = (0..10)
            .map(|i| NodeDescriptor::new(format!("loomy-{i}"), "loomy"))
            .collect();
        scheduler.sync_nodes(&nodes, 10_000);

        // First 4 isolated dead-credential errors quarantine individual accounts
        for i in 0..4 {
            let action = scheduler.record_feedback(AttemptFeedback {
                node_id: format!("loomy-{i}"),
                model: "m".into(),
                sticky_key: String::new(),
                sticky_ttl_ms: 0,
                kind: AttemptFeedbackKind::CredentialDead {
                    reason: "登录已失效".into(),
                },
                now_ms: 10_100 + i * 50,
            });
            assert!(matches!(action, HostAction::QuarantineAccount { .. }));
        }

        // 5th distinct account within 30s trips WaveGuard -> protects 5..10 with TempBackoff instead of Quarantine!
        for i in 4..8 {
            let action = scheduler.record_feedback(AttemptFeedback {
                node_id: format!("loomy-{i}"),
                model: "m".into(),
                sticky_key: String::new(),
                sticky_ttl_ms: 0,
                kind: AttemptFeedbackKind::CredentialDead {
                    reason: "登录已失效".into(),
                },
                now_ms: 10_500 + i * 50,
            });
            assert!(matches!(action, HostAction::WaveAlert { .. }));
        }
    }

    #[test]
    fn power_of_k_spreads_load_evenly_across_thousand_account_pool() {
        let scheduler = Scheduler::default();
        let nodes: Vec<_> = (0..1_000)
            .map(|i| NodeDescriptor::new(format!("ca-{i:04}"), "codearts"))
            .collect();
        let trace: Vec<_> = (0..5_000)
            .map(|t| TraceItem {
                arrival_ms: 1_000 + t * 10,
                model: "glm-5.1".into(),
                providers: vec!["codearts".into()],
                sticky_key: String::new(),
                simulated_ttft_ms: 800,
                simulated_duration_ms: 2_000,
                credit_cost: 0.1,
            })
            .collect();

        let summary = run_trace_replay(&scheduler, &nodes, &trace);
        assert_eq!(summary.scheduled_ok, 5_000);
        assert!(
            summary.load_gini < 0.15,
            "expected uniform load spread across 1000 accounts, got Gini={:.4}",
            summary.load_gini
        );
    }

    #[test]
    fn priority_tier_failover_and_clear_cooldown_restores_primary() {
        let scheduler = Scheduler::default();
        let mut first = NodeDescriptor::new("acct-first", "prov-first");
        first.priority_tier = 0;
        let mut second = NodeDescriptor::new("acct-second", "prov-second");
        second.priority_tier = 1;
        scheduler.sync_nodes(&[first, second], 1_000);

        let providers = ["prov-first", "prov-second"];
        let req = ScheduleRequest {
            model: "fallback-model",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 1_000,
        };

        let (d1, _l1) = scheduler.schedule(&req).expect("tier 0 selected");
        assert_eq!(d1.node_id, "acct-first");

        // Rate-limit primary -> fails over to tier 1
        scheduler.record_feedback(AttemptFeedback {
            node_id: "acct-first".into(),
            model: "fallback-model".into(),
            sticky_key: String::new(),
            sticky_ttl_ms: 0,
            kind: AttemptFeedbackKind::RateLimited {
                reset_at_ms: Some(31_000),
            },
            now_ms: 1_000,
        });
        let (d2, _l2) = scheduler.schedule(&req).expect("tier 1 fallback selected");
        assert_eq!(d2.node_id, "acct-second");

        // Explicit admin clear_cooldown immediately restores tier 0 before 31_000ms
        assert!(scheduler.clear_cooldown("acct-first", Some("fallback-model")));
        let (d3, _l3) = scheduler.schedule(&req).expect("tier 0 restored");
        assert_eq!(d3.node_id, "acct-first");
    }

    #[test]
    fn odd_pool_size_visits_all_slots_and_reroutes_around_cooldown_and_exhausted() {
        for pool_n in [65usize, 93usize] {
            let scheduler = Scheduler::default();
            let nodes: Vec<_> = (0..pool_n)
                .map(|i| NodeDescriptor::new(format!("odd-{i}"), "raccoon"))
                .collect();
            scheduler.sync_nodes(&nodes, 1_000);

            // Put first pool_n - 1 nodes into cooldown or exhausted, leaving only the last one healthy.
            for i in 0..(pool_n - 1) {
                if i % 2 == 0 {
                    scheduler.record_feedback(AttemptFeedback {
                        node_id: format!("odd-{i}"),
                        model: "deepseek-v4.1-flash".into(),
                        sticky_key: String::new(),
                        sticky_ttl_ms: 0,
                        kind: AttemptFeedbackKind::RateLimited {
                            reset_at_ms: Some(60_000),
                        },
                        now_ms: 1_000,
                    });
                } else {
                    scheduler.update_quota(&format!("odd-{i}"), 0.0, Some(100.0));
                }
            }

            let providers = ["raccoon"];
            let req = ScheduleRequest {
                model: "deepseek-v4.1-flash",
                allowed_providers: &providers,
                sticky_key: "",
                sticky_ttl_ms: 0,
                excluded_node_ids: &[],
                route_excluded_ids: None,
                route_allowed_ids: None,
                soft_drain_ids: None,
                pinned_node_id: None,
                attempt_index: 0,
                request_body_bytes: 0,
                now_ms: 2_000,
            };
            let expected = format!("odd-{}", pool_n - 1);
            for _ in 0..100 {
                let (dec, lease) = scheduler
                    .schedule(&req)
                    .expect("coprime stride must find the sole healthy slot");
                assert_eq!(dec.node_id, expected);
                drop(lease);
            }
        }
    }

    #[test]
    fn even_pool_size_finds_healthy_slots_past_contiguous_exhausted_run() {
        let scheduler = Scheduler::default();
        let nodes: Vec<_> = (0..42)
            .map(|i| {
                let mut d = NodeDescriptor::new(format!("ca-{i:02}"), "codearts");
                d.initial_remaining_quota = Some(if i < 30 { 0.0 } else { 80.0 });
                d.initial_total_quota = Some(100.0);
                d
            })
            .collect();
        scheduler.sync_nodes(&nodes, 1_000);

        let providers = ["codearts"];
        let req = ScheduleRequest {
            model: "glm-5.3",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 2_000,
        };
        let mut counts = vec![0u64; 12];
        for _ in 0..240 {
            let (dec, lease) = scheduler
                .schedule(&req)
                .expect("must skip past 30 contiguous exhausted slots");
            let idx: usize = dec.node_id.strip_prefix("ca-").unwrap().parse().unwrap();
            assert!(idx >= 30);
            counts[idx - 30] += 1;
            drop(lease);
        }
        let gini = replay::gini_coefficient(&counts);
        assert!(gini < 0.15, "expected uniform spread across 12 healthy slots, got gini={gini:.4}");
    }

    #[test]
    fn soft_cooldown_fallback_picks_earliest_recovery_when_all_cooling() {
        let scheduler = Scheduler::default();
        let nodes: Vec<_> = (0..3)
            .map(|i| NodeDescriptor::new(format!("cool-{i}"), "codearts"))
            .collect();
        scheduler.sync_nodes(&nodes, 1_000);

        for (i, reset) in [(0, 90_000), (1, 15_000), (2, 45_000)] {
            scheduler.record_feedback(AttemptFeedback {
                node_id: format!("cool-{i}"),
                model: "glm-5.3".into(),
                sticky_key: String::new(),
                sticky_ttl_ms: 0,
                kind: AttemptFeedbackKind::RateLimited {
                    reset_at_ms: Some(reset),
                },
                now_ms: 1_000,
            });
        }

        let providers = ["codearts"];
        let req = ScheduleRequest {
            model: "glm-5.3",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 2_000,
        };
        let (dec1, lease1) = scheduler
            .schedule(&req)
            .expect("soft_cooldown_fallback should pick earliest recovery");
        assert_eq!(dec1.node_id, "cool-1");
        let (dec2, lease2) = scheduler
            .schedule(&req)
            .expect("second concurrent request probes next earliest recovery");
        assert_eq!(dec2.node_id, "cool-2");
        let (dec3, lease3) = scheduler
            .schedule(&req)
            .expect("third concurrent request probes remaining cooling node");
        assert_eq!(dec3.node_id, "cool-0");
        // Once every cooling node already has an in-flight probe, further requests get AllCoolingDown.
        assert!(matches!(
            scheduler.schedule(&req).unwrap_err(),
            RejectReason::AllCoolingDown { .. }
        ));
        drop(lease1);
        let (dec_reprobe, lease_reprobe) = scheduler
            .schedule(&req)
            .expect("freed earliest node accepts next probe");
        assert_eq!(dec_reprobe.node_id, "cool-1");
        drop((lease2, lease3, lease_reprobe));
    }

    #[test]
    fn slow_wave_spills_over_to_backup_provider_and_recovers_on_fast_success() {
        let scheduler = Scheduler::default();
        let nodes = (0..3)
            .map(|i| {
                let mut d = NodeDescriptor::new(format!("loomy-{i}"), "loomy");
                d.priority_tier = 0;
                d
            })
            .chain((0..2).map(|i| {
                let mut d = NodeDescriptor::new(format!("backup-{i}"), "codearts");
                d.priority_tier = 1;
                d
            }))
            .collect::<Vec<_>>();
        scheduler.sync_nodes(&nodes, 1_000);

        let providers = ["loomy", "codearts"];
        // Two distinct loomy accounts time out -> trips provider slow-wave guard.
        let a1 = scheduler.record_feedback(AttemptFeedback {
            node_id: "loomy-0".into(),
            model: "glm-5.3-flash".into(),
            sticky_key: "s1".into(),
            sticky_ttl_ms: 60_000,
            kind: AttemptFeedbackKind::TtftTimeout { elapsed_ms: 35_000 },
            now_ms: 10_000,
        });
        assert_eq!(a1, HostAction::None);

        let a2 = scheduler.record_feedback(AttemptFeedback {
            node_id: "loomy-1".into(),
            model: "glm-5.3-flash".into(),
            sticky_key: "s2".into(),
            sticky_ttl_ms: 60_000,
            kind: AttemptFeedbackKind::TtftTimeout { elapsed_ms: 35_000 },
            now_ms: 11_000,
        });
        assert!(matches!(
            a2,
            HostAction::WaveAlert {
                ref provider,
                recent_failures: 2,
                ..
            } if provider == "loomy"
        ));

        // Even though loomy-2 is Active and tier 0, slow-wave spills immediately over to tier 1 codearts!
        let req = ScheduleRequest {
            model: "glm-5.3-flash",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 12_000,
        };
        let (dec, lease) = scheduler.schedule(&req).expect("spills to healthy tier 1 backup");
        assert_eq!(dec.provider, "codearts");
        drop(lease);

        // Once a loomy probe succeeds fast, slow wave clears and tier 0 resumes.
        scheduler.record_feedback(AttemptFeedback {
            node_id: "loomy-2".into(),
            model: "glm-5.3-flash".into(),
            sticky_key: String::new(),
            sticky_ttl_ms: 0,
            kind: AttemptFeedbackKind::Success {
                ttft_ms: Some(1_500),
                total_ms: 3_000,
                prompt_tokens: 100,
                completion_tokens: 20,
                cached_tokens: 0,
                credit_used: None,
            },
            now_ms: 15_000,
        });
        let (dec_rec, _lease_rec) = scheduler.schedule(&req).expect("tier 0 loomy restored");
        assert_eq!(dec_rec.provider, "loomy");
    }

    #[test]
    fn slow_wave_without_backup_probes_once_and_fails_fast_on_retry() {
        let scheduler = Scheduler::default();
        let nodes: Vec<_> = (0..4)
            .map(|i| NodeDescriptor::new(format!("loomy-{i}"), "loomy"))
            .collect();
        scheduler.sync_nodes(&nodes, 1_000);

        for i in 0..2 {
            scheduler.record_feedback(AttemptFeedback {
                node_id: format!("loomy-{i}"),
                model: "qwen3.8-flash".into(),
                sticky_key: String::new(),
                sticky_ttl_ms: 0,
                kind: AttemptFeedbackKind::TtftTimeout { elapsed_ms: 35_000 },
                now_ms: 10_000 + i * 500,
            });
        }

        let providers = ["loomy"];
        let req_probe = ScheduleRequest {
            model: "qwen3.8-flash",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 12_000,
        };
        let (probe_dec, probe_lease) = scheduler
            .schedule(&req_probe)
            .expect("attempt 0 allows one probe when no backup provider exists");
        assert_eq!(probe_dec.provider, "loomy");
        drop(probe_lease);

        let excluded = [probe_dec.node_id];
        let req_retry = ScheduleRequest {
            excluded_node_ids: &excluded,
            attempt_index: 1,
            ..req_probe
        };
        assert!(matches!(
            scheduler.schedule(&req_retry).unwrap_err(),
            RejectReason::AllCoolingDown { .. }
        ));
    }

    #[test]
    fn cold_account_on_slow_provider_does_not_beat_warm_fast_provider() {
        let scheduler = Scheduler::default();
        let mut fast = NodeDescriptor::new("fast-0", "autoclaw");
        fast.priority_tier = 0;
        let mut slow_warm = NodeDescriptor::new("slow-0", "loomy");
        slow_warm.priority_tier = 0;
        let mut slow_cold = NodeDescriptor::new("slow-1", "loomy");
        slow_cold.priority_tier = 0;
        scheduler.sync_nodes(&[fast, slow_warm, slow_cold], 1_000);

        scheduler.record_feedback(AttemptFeedback {
            node_id: "fast-0".into(),
            model: "m".into(),
            sticky_key: String::new(),
            sticky_ttl_ms: 0,
            kind: AttemptFeedbackKind::Success {
                ttft_ms: Some(12_000),
                total_ms: 14_000,
                prompt_tokens: 10,
                completion_tokens: 10,
                cached_tokens: 0,
                credit_used: None,
            },
            now_ms: 2_000,
        });
        scheduler.record_feedback(AttemptFeedback {
            node_id: "slow-0".into(),
            model: "m".into(),
            sticky_key: String::new(),
            sticky_ttl_ms: 0,
            kind: AttemptFeedbackKind::Success {
                ttft_ms: Some(24_000),
                total_ms: 26_000,
                prompt_tokens: 10,
                completion_tokens: 10,
                cached_tokens: 0,
                credit_used: None,
            },
            now_ms: 2_500,
        });

        let providers = ["loomy", "autoclaw"];
        let req = ScheduleRequest {
            model: "m",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 3_000,
        };
        for _ in 0..8 {
            let (dec, lease) = scheduler
                .schedule(&req)
                .expect("should pick verified faster provider over cold/slow provider");
            assert_eq!(dec.provider, "autoclaw");
            assert_eq!(dec.node_id, "fast-0");
            drop(lease);
        }
    }

    #[test]
    fn adaptive_ttft_deadline_tightens_for_fast_provider_without_shrinking_below_floor() {
        let scheduler = Scheduler::default();
        scheduler.sync_nodes(&[NodeDescriptor::new("l0", "loomy")], 1_000);

        let providers = ["loomy"];
        let req = ScheduleRequest {
            model: "m",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 2_000,
        };
        let (d_cold, l_cold) = scheduler.schedule(&req).unwrap();
        assert_eq!(d_cold.attempt_ttft_deadline_ms, 35_000);
        drop(l_cold);

        // Ultra-fast TTFT (2_000ms) -> 2_000 * 2.5 + 8_000 = 13_000 -> clamped to 15_000 floor.
        scheduler.record_feedback(AttemptFeedback {
            node_id: "l0".into(),
            model: "m".into(),
            sticky_key: String::new(),
            sticky_ttl_ms: 0,
            kind: AttemptFeedbackKind::Success {
                ttft_ms: Some(2_000),
                total_ms: 3_000,
                prompt_tokens: 10,
                completion_tokens: 10,
                cached_tokens: 0,
                credit_used: None,
            },
            now_ms: 3_000,
        });
        let (d_floor, l_floor) = scheduler.schedule(&req).unwrap();
        assert_eq!(d_floor.attempt_ttft_deadline_ms, 15_000);
        drop(l_floor);

        // Fresh scheduler with 6_000ms EWMA -> 6_000 * 2.5 + 8_000 = 23_000 (tighter than 35_000 base).
        let scheduler2 = Scheduler::default();
        scheduler2.sync_nodes(&[NodeDescriptor::new("l1", "loomy")], 1_000);
        scheduler2.record_feedback(AttemptFeedback {
            node_id: "l1".into(),
            model: "m".into(),
            sticky_key: String::new(),
            sticky_ttl_ms: 0,
            kind: AttemptFeedbackKind::Success {
                ttft_ms: Some(6_000),
                total_ms: 9_000,
                prompt_tokens: 10,
                completion_tokens: 10,
                cached_tokens: 0,
                credit_used: None,
            },
            now_ms: 2_000,
        });
        let (d_mid, _l_mid) = scheduler2.schedule(&req).unwrap();
        assert_eq!(d_mid.attempt_ttft_deadline_ms, 23_000);
    }

    #[test]
    fn large_request_body_relaxes_ttft_deadline_and_skips_fast_ewma_tightening() {
        let scheduler = Scheduler::default();
        scheduler.sync_nodes(&[NodeDescriptor::new("oa0", "officeace")], 1_000);
        // Fast small-request EWMA (5_000ms): small requests tighten to 5_000 * 2.5 + 8_000 = 20_500ms.
        scheduler.record_feedback(AttemptFeedback {
            node_id: "oa0".into(),
            model: "deepseek-v4.1-flash".into(),
            sticky_key: String::new(),
            sticky_ttl_ms: 0,
            kind: AttemptFeedbackKind::Success {
                ttft_ms: Some(5_000),
                total_ms: 8_000,
                prompt_tokens: 1_000,
                completion_tokens: 200,
                cached_tokens: 0,
                credit_used: None,
            },
            now_ms: 2_000,
        });

        let providers = ["officeace"];
        let base_req = ScheduleRequest {
            model: "deepseek-v4.1-flash",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 3_000,
        };
        let (d_zero, l_zero) = scheduler.schedule(&base_req).unwrap();
        assert_eq!(d_zero.attempt_ttft_deadline_ms, 20_500);
        drop(l_zero);

        let small_req = ScheduleRequest {
            request_body_bytes: 200 * 1024,
            ..base_req
        };
        let (d_small, l_small) = scheduler.schedule(&small_req).unwrap();
        assert_eq!(d_small.attempt_ttft_deadline_ms, 20_500);
        drop(l_small);

        let one_mib_req = ScheduleRequest {
            request_body_bytes: 1024 * 1024,
            ..base_req
        };
        let (d_1m, l_1m) = scheduler.schedule(&one_mib_req).unwrap();
        // >= 1 MiB skips fast-EWMA tightening below base (30_000) and adds 5_000ms grace.
        assert_eq!(d_1m.attempt_ttft_deadline_ms, 35_000);
        drop(l_1m);

        let ten_mib_req = ScheduleRequest {
            request_body_bytes: 10 * 1024 * 1024,
            ..base_req
        };
        let (d_10m, l_10m) = scheduler.schedule(&ten_mib_req).unwrap();
        // base 30_000 + grace 41_000 = 71_000ms.
        assert_eq!(d_10m.attempt_ttft_deadline_ms, 71_000);
        drop(l_10m);

        let huge_retry_req = ScheduleRequest {
            attempt_index: 3,
            request_body_bytes: 20 * 1024 * 1024,
            ..base_req
        };
        let (d_cap, _l_cap) = scheduler.schedule(&huge_retry_req).unwrap();
        assert_eq!(d_cap.attempt_ttft_deadline_ms, 90_000);
    }

    #[test]
    fn proxy_group_wave_penalizes_healthy_nodes_sharing_degraded_egress() {
        let scheduler = Scheduler::default();
        let mut nodes = Vec::new();
        for i in 0..6 {
            let mut d = NodeDescriptor::new(format!("bad-{i}"), "codearts");
            d.proxy_group = "bad-egress".into();
            d.max_concurrent = 4;
            nodes.push(d);
        }
        for i in 0..4 {
            let mut d = NodeDescriptor::new(format!("good-{i}"), "codearts");
            d.proxy_group = "good-egress".into();
            d.max_concurrent = 4;
            nodes.push(d);
        }
        scheduler.sync_nodes(&nodes, 1_000);

        // 5 distinct accounts failing on bad-egress trip WaveGuard on x:codearts:bad-egress;
        // bad-5 remains Active, but inherits the proxy_wave_degraded routing penalty.
        for i in 0..5 {
            scheduler.record_feedback(AttemptFeedback {
                node_id: format!("bad-{i}"),
                model: "glm-5.3".into(),
                sticky_key: String::new(),
                sticky_ttl_ms: 0,
                kind: AttemptFeedbackKind::TransientFailure {
                    is_network_or_proxy: true,
                },
                now_ms: 10_000 + i * 100,
            });
        }

        let providers = ["codearts"];
        let req = ScheduleRequest {
            model: "glm-5.3",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 11_000,
        };
        for _ in 0..40 {
            let (dec, lease) = scheduler.schedule(&req).expect("selects healthy egress node");
            assert!(
                dec.node_id.starts_with("good-"),
                "expected proxy_wave_degraded bad-5 to lose to good-egress nodes, got {}",
                dec.node_id
            );
            drop(lease);
        }
    }

    #[test]
    fn model_scoped_rate_limit_keeps_account_schedulable_for_other_models() {
        let scheduler = Scheduler::default();
        let mut node = NodeDescriptor::new("acct-autoclaw", "autoclaw");
        node.initial_remaining_quota = Some(90.0);
        node.initial_total_quota = Some(100.0);
        scheduler.sync_nodes(&[node], 1_000);

        let now = 1_000i64;
        let reset = now + 1_800_000;
        scheduler.record_feedback(AttemptFeedback {
            node_id: "acct-autoclaw".into(),
            model: "glm-5.4".into(),
            sticky_key: String::new(),
            sticky_ttl_ms: 0,
            kind: AttemptFeedbackKind::RateLimited {
                reset_at_ms: Some(reset),
            },
            now_ms: now,
        });

        let providers = ["autoclaw"];
        // (a) A different model on the same account is still schedulable, and the account
        //     quota band is untouched (still Full) — the account was NOT exhausted.
        let req_other = ScheduleRequest {
            model: "glm-5.3",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: now,
        };
        let (dec_other, lease_other) =
            scheduler.schedule(&req_other).expect("other model still schedulable");
        assert_eq!(dec_other.node_id, "acct-autoclaw");
        assert_eq!(dec_other.telemetry.quota_band, QuotaBand::Full);
        drop(lease_other);

        // (b) The failing model is rejected while inside its backoff window.
        let req_same = ScheduleRequest {
            model: "glm-5.4",
            ..req_other
        };
        assert!(
            matches!(
                scheduler.schedule(&req_same).unwrap_err(),
                RejectReason::AllCoolingDown { earliest_reset_ms } if earliest_reset_ms == reset
            ),
            "glm-5.4 should be cooled down until its reset"
        );

        // (c) After the reset window the same model becomes schedulable again.
        let req_same_after = ScheduleRequest {
            now_ms: reset + 1,
            ..req_same
        };
        let (dec_after, lease_after) =
            scheduler.schedule(&req_same_after).expect("model recovers after reset");
        assert_eq!(dec_after.node_id, "acct-autoclaw");
        drop(lease_after);
    }

    #[test]
    fn quota_exhausted_still_exhausts_account_for_all_models() {
        let scheduler = Scheduler::default();
        let mut node = NodeDescriptor::new("acct-autoclaw", "autoclaw");
        node.initial_remaining_quota = Some(90.0);
        node.initial_total_quota = Some(100.0);
        scheduler.sync_nodes(&[node], 1_000);

        let now = 1_000i64;
        scheduler.record_feedback(AttemptFeedback {
            node_id: "acct-autoclaw".into(),
            model: "glm-5.4".into(),
            sticky_key: String::new(),
            sticky_ttl_ms: 0,
            kind: AttemptFeedbackKind::QuotaExhausted {
                reset_at_ms: Some(now + 1_800_000),
            },
            now_ms: now,
        });

        let providers = ["autoclaw"];
        let req_other = ScheduleRequest {
            model: "glm-5.3",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: now + 1,
        };
        assert_eq!(
            scheduler.schedule(&req_other).unwrap_err(),
            RejectReason::AllQuotaExhausted,
            "account-level exhaustion must block every model on the account"
        );
    }

    #[test]
    fn proxy_dispersion_spreads_traffic_proportionally_across_proxy_groups() {
        let scheduler = Scheduler::default();
        let mut nodes = Vec::new();
        for (pg_idx, pg) in ["px-a", "px-b", "px-c"].iter().enumerate() {
            for i in 0..20 {
                let mut d = NodeDescriptor::new(format!("oa-{pg_idx}-{i:02}"), "officeace");
                d.proxy_group = (*pg).to_string();
                d.max_concurrent = 4;
                nodes.push(d);
            }
        }
        scheduler.sync_nodes(&nodes, 1_000);

        let providers = ["officeace"];
        let mut req = ScheduleRequest {
            model: "deepseek-v4.1-flash",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 2_000,
        };

        // Hold 18 concurrent leases simultaneously -> must distribute evenly across all 3 proxies
        let mut held = Vec::with_capacity(18);
        for step in 0..18 {
            req.now_ms = 2_000 + step * 10;
            let (_dec, lease) = scheduler.schedule(&req).expect("concurrent pick");
            held.push(lease);
        }
        let mid = scheduler.probe_summary(2_500);
        let oa_mid = mid.providers.iter().find(|p| p.provider == "officeace").unwrap();
        assert_eq!(oa_mid.proxy_groups.len(), 3);
        for pg in &oa_mid.proxy_groups {
            assert!(
                pg.inflight >= 4 && pg.inflight <= 8,
                "expected balanced inflight around 6 on {}, got {}",
                pg.proxy_group,
                pg.inflight
            );
        }
        drop(held);

        // Sequential traffic over 120 requests keeps 60s window balanced across all 3 equal proxies
        for step in 0..102 {
            req.now_ms = 3_000 + step * 100;
            let (_dec, lease) = scheduler.schedule(&req).expect("sequential pick");
            drop(lease);
        }
        let end = scheduler.probe_summary(15_000);
        let oa_end = end.providers.iter().find(|p| p.provider == "officeace").unwrap();
        assert_eq!(oa_end.inflight, 0);
        for pg in &oa_end.proxy_groups {
            assert_eq!(pg.inflight, 0);
            assert!(
                pg.total_dispatched >= 25 && pg.total_dispatched <= 55,
                "expected proportional dispatches (~40) on {}, got {}",
                pg.proxy_group,
                pg.total_dispatched
            );
        }
    }

    #[test]
    fn proxy_dispersion_respects_asymmetric_proxy_capacity() {
        let scheduler = Scheduler::default();
        let mut nodes = Vec::new();
        for i in 0..10 {
            let mut d = NodeDescriptor::new(format!("sm-{i:02}"), "officeace");
            d.proxy_group = "px-small".into();
            d.max_concurrent = 4;
            nodes.push(d);
        }
        for i in 0..50 {
            let mut d = NodeDescriptor::new(format!("lg-{i:02}"), "officeace");
            d.proxy_group = "px-large".into();
            d.max_concurrent = 4;
            nodes.push(d);
        }
        scheduler.sync_nodes(&nodes, 1_000);

        let providers = ["officeace"];
        let mut req = ScheduleRequest {
            model: "glm-5.3",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 2_000,
        };
        for step in 0..120 {
            req.now_ms = 2_000 + step * 100;
            let (_dec, lease) = scheduler.schedule(&req).expect("asymmetric pick");
            drop(lease);
        }
        let sum = scheduler.probe_summary(15_000);
        let oa = sum.providers.iter().find(|p| p.provider == "officeace").unwrap();
        let small = oa.proxy_groups.iter().find(|g| g.proxy_group == "px-small").unwrap();
        let large = oa.proxy_groups.iter().find(|g| g.proxy_group == "px-large").unwrap();
        assert_eq!(small.routable_nodes, 10);
        assert_eq!(large.routable_nodes, 50);
        // 10 vs 50 accounts (~16.7% share for small proxy, NOT forced to 50/50!)
        assert!(
            small.total_dispatched >= 8 && small.total_dispatched <= 36,
            "expected px-small (~16.7% share -> ~20/120) to stay proportional, got small={} large={}",
            small.total_dispatched,
            large.total_dispatched
        );
        assert!(large.total_dispatched > small.total_dispatched * 2);
    }

    #[test]
    fn proxy_dispersion_preserves_sticky_and_is_neutral_for_single_proxy() {
        let scheduler = Scheduler::default();
        let mut nodes = Vec::new();
        for i in 0..6 {
            let mut d = NodeDescriptor::new(format!("hot-{i}"), "officeace");
            d.proxy_group = "px-hot".into();
            d.max_concurrent = 4;
            nodes.push(d);
        }
        for i in 0..6 {
            let mut d = NodeDescriptor::new(format!("cold-{i}"), "officeace");
            d.proxy_group = "px-cold".into();
            d.max_concurrent = 4;
            nodes.push(d);
        }
        for i in 0..4 {
            let mut d = NodeDescriptor::new(format!("lm-{i}"), "loomy");
            d.proxy_group = "direct".into();
            d.max_concurrent = 4;
            nodes.push(d);
        }
        scheduler.sync_nodes(&nodes, 1_000);

        scheduler.record_feedback(AttemptFeedback {
            node_id: "hot-0".into(),
            model: "deepseek-v4.1-flash".into(),
            sticky_key: "ctx:sticky-px".into(),
            sticky_ttl_ms: 300_000,
            kind: AttemptFeedbackKind::Success {
                ttft_ms: Some(1_000),
                total_ms: 2_000,
                prompt_tokens: 100,
                completion_tokens: 50,
                cached_tokens: 0,
                credit_used: None,
            },
            now_ms: 2_000,
        });

        // Heat up px-hot with non-sticky requests from other slots
        let oa_providers = ["officeace"];
        let mut leases = Vec::new();
        for i in 1..6 {
            let req_pinned = ScheduleRequest {
                model: "deepseek-v4.1-flash",
                allowed_providers: &oa_providers,
                sticky_key: "",
                sticky_ttl_ms: 0,
                excluded_node_ids: &[],
                route_excluded_ids: None,
                route_allowed_ids: None,
                soft_drain_ids: None,
                pinned_node_id: Some(&format!("hot-{i}")),
                attempt_index: 0,
                request_body_bytes: 0,
                now_ms: 3_000 + i * 10,
            };
            let (_d, l) = scheduler.schedule(&req_pinned).unwrap();
            leases.push(l);
        }

        // Sticky session MUST still land on hot-0 even while px-hot has high inflight & recent load
        let req_sticky = ScheduleRequest {
            model: "deepseek-v4.1-flash",
            allowed_providers: &oa_providers,
            sticky_key: "ctx:sticky-px",
            sticky_ttl_ms: 300_000,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 3_500,
        };
        let (dec_sticky, lease_sticky) = scheduler.schedule(&req_sticky).unwrap();
        assert!(dec_sticky.sticky_hit);
        assert_eq!(dec_sticky.node_id, "hot-0");
        drop(lease_sticky);
        drop(leases);

        // Single-proxy provider loomy still spreads normally and reports its proxy group accurately
        let lm_providers = ["loomy"];
        let req_lm = ScheduleRequest {
            model: "deepseek-v4.1-flash",
            allowed_providers: &lm_providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 4_000,
        };
        for _ in 0..8 {
            let (_d, l) = scheduler.schedule(&req_lm).unwrap();
            drop(l);
        }

        let summary = scheduler.probe_summary(4_500);
        assert_eq!(summary.total_inflight, 0);
        let oa = summary.providers.iter().find(|p| p.provider == "officeace").unwrap();
        assert!(oa.proxy_groups.iter().all(|g| g.inflight == 0));
        let lm = summary.providers.iter().find(|p| p.provider == "loomy").unwrap();
        assert_eq!(lm.proxy_groups.len(), 1);
        assert_eq!(lm.proxy_groups[0].proxy_group, "direct");
        assert_eq!(lm.proxy_groups[0].routable_nodes, 4);
        assert_eq!(lm.proxy_groups[0].total_dispatched, 8);
    }

    #[test]
    fn soft_drain_ids_preserves_sticky_sessions_while_blocking_new_flows() {
        let scheduler = Scheduler::default();
        let n1 = NodeDescriptor::new("oa-1", "officeace");
        let n2 = NodeDescriptor::new("oa-2", "officeace");
        scheduler.sync_nodes(&[n1, n2], 1_000);

        scheduler.record_feedback(AttemptFeedback {
            node_id: "oa-1".into(),
            model: "glm-5.3".into(),
            sticky_key: "sess-sticky".into(),
            sticky_ttl_ms: 60_000,
            kind: AttemptFeedbackKind::Success {
                ttft_ms: Some(900),
                total_ms: 1_500,
                prompt_tokens: 1_000,
                completion_tokens: 100,
                cached_tokens: 0,
                credit_used: None,
            },
            now_ms: 2_000,
        });

        // sticky_provider_for reads without extending expiry (2_000 + 60_000 = 62_000)
        assert_eq!(
            scheduler.sticky_provider_for("sess-sticky", "glm-5.3", 50_000).as_deref(),
            Some("officeace")
        );
        assert_eq!(
            scheduler.sticky_provider_for("sess-sticky", "glm-5.3", 62_000),
            None
        );

        let providers = ["officeace"];
        let mut soft_drain = std::collections::HashSet::new();
        soft_drain.insert("oa-1".to_string());

        // Existing sticky session still hits soft-drained oa-1 with sticky_hit=true!
        let req_sticky = ScheduleRequest {
            model: "glm-5.3",
            allowed_providers: &providers,
            sticky_key: "sess-sticky",
            sticky_ttl_ms: 60_000,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: Some(&soft_drain),
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 10_000,
        };
        let (dec_sticky, lease_sticky) = scheduler.schedule(&req_sticky).expect("sticky keeps oa-1");
        assert!(dec_sticky.sticky_hit);
        assert_eq!(dec_sticky.node_id, "oa-1");
        drop(lease_sticky);

        // New flows (empty or fresh sticky_key) strictly avoid soft-drained oa-1 and pick oa-2
        for fresh_key in ["", "sess-new-1", "sess-new-2", "sess-new-3"] {
            let req_new = ScheduleRequest {
                sticky_key: fresh_key,
                ..req_sticky
            };
            let (dec_new, lease_new) = scheduler.schedule(&req_new).expect("new flow picks oa-2");
            assert_eq!(dec_new.node_id, "oa-2");
            assert!(!dec_new.sticky_hit);
            drop(lease_new);
        }

        // If oa-1 is ALSO hard-excluded via route_excluded_ids or retry excluded_node_ids, sticky migrates cleanly to oa-2
        let mut hard_excluded = std::collections::HashSet::new();
        hard_excluded.insert("oa-1".to_string());
        let req_hard = ScheduleRequest {
            route_excluded_ids: Some(&hard_excluded),
            ..req_sticky
        };
        let (dec_hard, lease_hard) = scheduler.schedule(&req_hard).expect("hard exclusion migrates sticky");
        assert_eq!(dec_hard.node_id, "oa-2");
        assert!(!dec_hard.sticky_hit);
        drop(lease_hard);

        let retry_excluded = vec!["oa-1".to_string()];
        let req_retry = ScheduleRequest {
            excluded_node_ids: &retry_excluded,
            attempt_index: 1,
            ..req_sticky
        };
        let (dec_retry, lease_retry) = scheduler.schedule(&req_retry).expect("retry migrates sticky");
        assert_eq!(dec_retry.node_id, "oa-2");
        drop(lease_retry);

        // When ALL slots are soft-drained: existing sticky STILL succeeds, while a brand-new flow is rejected
        let mut soft_drain_all = soft_drain.clone();
        soft_drain_all.insert("oa-2".to_string());
        let req_all_soft_sticky = ScheduleRequest {
            soft_drain_ids: Some(&soft_drain_all),
            ..req_sticky
        };
        let (dec_all_soft_sticky, lease_all_soft) = scheduler
            .schedule(&req_all_soft_sticky)
            .expect("existing sticky survives full-pool soft drain");
        assert!(dec_all_soft_sticky.sticky_hit);
        assert_eq!(dec_all_soft_sticky.node_id, "oa-1");
        drop(lease_all_soft);

        let req_brand_new = ScheduleRequest {
            sticky_key: "sess-never-seen",
            soft_drain_ids: Some(&soft_drain_all),
            ..req_sticky
        };
        assert_eq!(
            scheduler.schedule(&req_brand_new).unwrap_err(),
            RejectReason::AllSoftDrained
        );
    }

    #[test]
    fn channel_breaker_opens_on_503_outage_spills_across_tiers_and_recovers_via_single_half_open_probe() {
        let scheduler = Scheduler::default();
        let nodes = (0..6)
            .map(|i| {
                let mut d = NodeDescriptor::new(format!("lm-{i}"), "loomy");
                d.priority_tier = 0;
                d
            })
            .chain((0..2).map(|i| {
                let mut d = NodeDescriptor::new(format!("oa-{i}"), "officeace");
                d.priority_tier = 1;
                d
            }))
            .collect::<Vec<_>>();
        scheduler.sync_nodes(&nodes, 1_000);

        // Bind a sticky session to lm-0 on deepseek-v4.1-flash before outage
        scheduler.record_feedback(AttemptFeedback {
            node_id: "lm-0".into(),
            model: "deepseek-v4.1-flash".into(),
            sticky_key: "sess-lm".into(),
            sticky_ttl_ms: 600_000,
            kind: AttemptFeedbackKind::Success {
                ttft_ms: Some(1_200),
                total_ms: 2_000,
                prompt_tokens: 1_000,
                completion_tokens: 100,
                cached_tokens: 0,
                credit_used: None,
            },
            now_ms: 2_000,
        });

        // 4 distinct loomy accounts fail with transient outage within 30s (>= 50% fail rate) on deepseek-v4.1-flash
        for i in 0..3 {
            let act = scheduler.record_feedback(AttemptFeedback {
                node_id: format!("lm-{i}"),
                model: "deepseek-v4.1-flash".into(),
                sticky_key: String::new(),
                sticky_ttl_ms: 0,
                kind: AttemptFeedbackKind::TransientFailure {
                    is_network_or_proxy: true,
                },
                now_ms: 10_000 + i * 500,
            });
            assert_eq!(act, HostAction::None);
        }
        let trip = scheduler.record_feedback(AttemptFeedback {
            node_id: "lm-3".into(),
            model: "deepseek-v4.1-flash".into(),
            sticky_key: String::new(),
            sticky_ttl_ms: 0,
            kind: AttemptFeedbackKind::TransientFailure {
                is_network_or_proxy: true,
            },
            now_ms: 11_500,
        });
        assert!(matches!(
            trip,
            HostAction::ChannelStateChanged {
                ref provider,
                ref model,
                ref to_state,
                ..
            } if provider == "loomy" && model == "deepseek-v4.1-flash" && to_state == "open"
        ));

        let providers = ["loomy", "officeace"];
        // Both new flows AND previously sticky deepseek-v4.1-flash traffic spill across tiers to officeace!
        for sk in ["", "sess-lm"] {
            let req = ScheduleRequest {
                model: "deepseek-v4.1-flash",
                allowed_providers: &providers,
                sticky_key: sk,
                sticky_ttl_ms: 300_000,
                excluded_node_ids: &[],
                route_excluded_ids: None,
                route_allowed_ids: None,
                soft_drain_ids: None,
                pinned_node_id: None,
                attempt_index: 0,
                request_body_bytes: 0,
                now_ms: 12_000,
            };
            let (dec, lease) = scheduler.schedule(&req).expect("spills to officeace");
            assert_eq!(dec.provider, "officeace");
            drop(lease);
        }

        // Unrelated model kimi-k3 on loomy MUST stay healthy on tier 0!
        let req_other = ScheduleRequest {
            model: "kimi-k3",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 12_500,
        };
        let (dec_other, lease_other) = scheduler.schedule(&req_other).unwrap();
        assert_eq!(dec_other.provider, "loomy");
        drop(lease_other);

        // Wait past 60s open backoff (11_500 + 60_000 = 71_500) -> only 1 single HalfOpen probe hits loomy; concurrent 2nd spills to officeace
        let req_half_open = ScheduleRequest {
            model: "deepseek-v4.1-flash",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 71_500,
        };
        let (probe1, lease_p1) = scheduler.schedule(&req_half_open).expect("first gets HalfOpen probe");
        assert_eq!(probe1.provider, "loomy");
        let (concurrent2, lease_c2) = scheduler.schedule(&req_half_open).expect("concurrent spills to backup");
        assert_eq!(concurrent2.provider, "officeace");
        drop((lease_p1, lease_c2));

        // Rescue leg (loomy/deepseek-v4.1-flash): probe failure backoff caps
        // at 90s instead of doubling to 120s/600s (relaxed probe config).
        let reopen = scheduler.record_feedback(AttemptFeedback {
            node_id: probe1.node_id.clone(),
            model: "deepseek-v4.1-flash".into(),
            sticky_key: String::new(),
            sticky_ttl_ms: 0,
            kind: AttemptFeedbackKind::TransientFailure {
                is_network_or_proxy: true,
            },
            now_ms: 72_000,
        });
        assert!(matches!(
            reopen,
            HostAction::ChannelStateChanged {
                ref to_state,
                ref reason,
                ..
            } if to_state == "open" && reason.contains("90s")
        ));

        // Still Open at +80s (72_000 + 80_000 = 152_000 < 162_000) -> spills cleanly
        let req_still_open = ScheduleRequest {
            now_ms: 152_000,
            ..req_half_open
        };
        let (dec_open2, l_open2) = scheduler.schedule(&req_still_open).unwrap();
        assert_eq!(dec_open2.provider, "officeace");
        drop(l_open2);

        // After 90s cap (at 162_500), a single probe success closes the
        // rescue-leg breaker (relaxed: 1 success, TTFT gate waived).
        let req_rec = ScheduleRequest {
            now_ms: 162_500,
            ..req_half_open
        };
        let (p_ok1, l_ok1) = scheduler.schedule(&req_rec).unwrap();
        assert_eq!(p_ok1.provider, "loomy");
        drop(l_ok1);
        let a_p1 = scheduler.record_feedback(AttemptFeedback {
            node_id: p_ok1.node_id.clone(),
            model: "deepseek-v4.1-flash".into(),
            sticky_key: String::new(),
            sticky_ttl_ms: 0,
            kind: AttemptFeedbackKind::Success {
                ttft_ms: Some(1_000),
                total_ms: 2_000,
                prompt_tokens: 100,
                completion_tokens: 20,
                cached_tokens: 0,
                credit_used: None,
            },
            now_ms: 163_000,
        });
        assert!(matches!(
            a_p1,
            HostAction::ChannelStateChanged {
                ref to_state,
                ..
            } if to_state == "closed"
        ));

        // Breaker closed: normal traffic returns to loomy tier 0.
        let req_rec2 = ScheduleRequest {
            now_ms: 163_100,
            ..req_half_open
        };
        let (p_ok2, l_ok2) = scheduler.schedule(&req_rec2).unwrap();
        assert_eq!(p_ok2.provider, "loomy");
        drop(l_ok2);
        let a_close = scheduler.record_feedback(AttemptFeedback {
            node_id: p_ok2.node_id.clone(),
            model: "deepseek-v4.1-flash".into(),
            sticky_key: String::new(),
            sticky_ttl_ms: 0,
            kind: AttemptFeedbackKind::Success {
                ttft_ms: Some(1_100),
                total_ms: 2_100,
                prompt_tokens: 100,
                completion_tokens: 20,
                cached_tokens: 0,
                credit_used: None,
            },
            now_ms: 164_000,
        });
        assert_eq!(a_close, HostAction::None);
    }

    #[test]
    fn channel_soft_demote_on_slow_tail_preserves_sticky_while_diverting_new_flows_with_dwell_hysteresis() {
        let scheduler = Scheduler::default();
        let nodes = (0..3)
            .map(|i| {
                let mut d = NodeDescriptor::new(format!("slow-{i}"), "raccoon");
                d.priority_tier = 0;
                d
            })
            .chain((0..2).map(|i| {
                let mut d = NodeDescriptor::new(format!("fast-{i}"), "officeace");
                d.priority_tier = 1;
                d
            }))
            .collect::<Vec<_>>();
        scheduler.sync_nodes(&nodes, 1_000);

        // Establish a sticky session on slow-0
        scheduler.record_feedback(AttemptFeedback {
            node_id: "slow-0".into(),
            model: "deepseek-v4.1-flash".into(),
            sticky_key: "sess-sticky-slow".into(),
            sticky_ttl_ms: 900_000,
            kind: AttemptFeedbackKind::Success {
                ttft_ms: Some(2_000),
                total_ms: 3_000,
                prompt_tokens: 1_000,
                completion_tokens: 50,
                cached_tokens: 0,
                credit_used: None,
            },
            now_ms: 2_000,
        });

        // 8 samples push p90 >= 20_000ms (24_000ms) across slow-0..2 -> SlowTail soft demote
        for i in 0..8 {
            scheduler.record_feedback(AttemptFeedback {
                node_id: format!("slow-{}", i % 3),
                model: "deepseek-v4.1-flash".into(),
                sticky_key: String::new(),
                sticky_ttl_ms: 0,
                kind: AttemptFeedbackKind::Success {
                    ttft_ms: Some(if i < 2 { 24_000 } else { 21_000 }),
                    total_ms: 26_000,
                    prompt_tokens: 500,
                    completion_tokens: 50,
                    cached_tokens: 0,
                    credit_used: None,
                },
                now_ms: 10_000 + (i as i64) * 1_000,
            });
        }

        let providers = ["raccoon", "officeace"];
        // New flows divert across tier 0 -> tier 1 officeace!
        let req_new = ScheduleRequest {
            model: "deepseek-v4.1-flash",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 20_000,
        };
        let (dec_new, l_new) = scheduler.schedule(&req_new).unwrap();
        assert_eq!(dec_new.provider, "officeace");
        drop(l_new);

        // Existing sticky session MUST stay on slow-0 ("止新不断老")!
        let req_sticky = ScheduleRequest {
            sticky_key: "sess-sticky-slow",
            sticky_ttl_ms: 900_000,
            ..req_new
        };
        let (dec_stk, l_stk) = scheduler.schedule(&req_sticky).unwrap();
        assert!(dec_stk.sticky_hit);
        assert_eq!(dec_stk.node_id, "slow-0");
        drop(l_stk);

        // Even after several fast hits within 5m dwell (at t = 120_000), hysteresis holds SlowTail!
        for k in 0..4 {
            scheduler.record_feedback(AttemptFeedback {
                node_id: "slow-0".into(),
                model: "deepseek-v4.1-flash".into(),
                sticky_key: String::new(),
                sticky_ttl_ms: 0,
                kind: AttemptFeedbackKind::Success {
                    ttft_ms: Some(2_000),
                    total_ms: 3_000,
                    prompt_tokens: 500,
                    completion_tokens: 50,
                    cached_tokens: 0,
                    credit_used: None,
                },
                now_ms: 120_000 + k * 500,
            });
        }
        let req_mid = ScheduleRequest {
            now_ms: 125_000,
            ..req_new
        };
        let (dec_mid, l_mid) = scheduler.schedule(&req_mid).unwrap();
        assert_eq!(dec_mid.provider, "officeace");
        drop(l_mid);

        // After 5m dwell expires (t = 330_000) and window aged out (<4 samples), recovers cleanly!
        let req_after_dwell = ScheduleRequest {
            now_ms: 330_000,
            ..req_new
        };
        let (dec_rec, l_rec) = scheduler.schedule(&req_after_dwell).unwrap();
        assert_eq!(dec_rec.provider, "raccoon");
        drop(l_rec);

        // Escalate to SevereSlow (p90 >= 35_000ms && slow_15s >= 35%) -> even sticky migrates!
        for i in 0..8 {
            scheduler.record_feedback(AttemptFeedback {
                node_id: format!("slow-{}", i % 3),
                model: "deepseek-v4.1-flash".into(),
                sticky_key: String::new(),
                sticky_ttl_ms: 0,
                kind: AttemptFeedbackKind::Success {
                    ttft_ms: Some(if i < 4 { 38_000 } else { 18_000 }),
                    total_ms: 40_000,
                    prompt_tokens: 500,
                    completion_tokens: 50,
                    cached_tokens: 0,
                    credit_used: None,
                },
                now_ms: 340_000 + (i as i64) * 1_000,
            });
        }
        let req_severe_stk = ScheduleRequest {
            now_ms: 350_000,
            ..req_sticky
        };
        let (dec_sev, l_sev) = scheduler.schedule(&req_severe_stk).unwrap();
        assert_eq!(dec_sev.provider, "officeace");
        drop(l_sev);
    }

    #[test]
    fn channel_low_sticky_cache_diverts_new_flows_without_breaking_existing_sticky() {
        let scheduler = Scheduler::default();
        let mut p_bad = NodeDescriptor::new("bad-cache-0", "raccoon");
        p_bad.priority_tier = 0;
        let mut p_good = NodeDescriptor::new("good-cache-0", "officeace");
        p_good.priority_tier = 1;
        scheduler.sync_nodes(&[p_bad, p_good], 1_000);

        // Bind a sticky session on bad-cache-0
        scheduler.record_feedback(AttemptFeedback {
            node_id: "bad-cache-0".into(),
            model: "deepseek-v4.1-flash".into(),
            sticky_key: "sess-bad".into(),
            sticky_ttl_ms: 900_000,
            kind: AttemptFeedbackKind::Success {
                ttft_ms: Some(1_500),
                total_ms: 2_500,
                prompt_tokens: 2_000,
                completion_tokens: 100,
                cached_tokens: 0,
                credit_used: None,
            },
            now_ms: 2_000,
        });
        // Non-sticky (cold) low cache attempts MUST NOT trigger LowCache!
        for i in 0..20 {
            let act = scheduler.record_feedback(AttemptFeedback {
                node_id: "bad-cache-0".into(),
                model: "deepseek-v4.1-flash".into(),
                sticky_key: String::new(),
                sticky_ttl_ms: 0,
                kind: AttemptFeedbackKind::Success {
                    ttft_ms: Some(1_500),
                    total_ms: 2_500,
                    prompt_tokens: 10_000,
                    completion_tokens: 100,
                    cached_tokens: 0,
                    credit_used: None,
                },
                now_ms: 3_000 + i * 100,
            });
            assert_eq!(act, HostAction::None);
        }

        // Now send 15 sticky-hit samples with prompt=10_000, cached=4_000 (40% < 70%) on bad-cache-0
        let mut saw_cache_demote = false;
        for i in 0..15 {
            let act = scheduler.record_feedback(AttemptFeedback {
                node_id: "bad-cache-0".into(),
                model: "deepseek-v4.1-flash".into(),
                sticky_key: "sess-bad".into(),
                sticky_ttl_ms: 900_000,
                kind: AttemptFeedbackKind::Success {
                    ttft_ms: Some(1_500),
                    total_ms: 2_500,
                    prompt_tokens: 10_000,
                    completion_tokens: 100,
                    cached_tokens: 4_000,
                    credit_used: None,
                },
                now_ms: 10_000 + i * 200,
            });
            if matches!(
                act,
                HostAction::ChannelStateChanged {
                    ref to_state,
                    ..
                } if to_state == "soft_demoted_cache"
            ) {
                saw_cache_demote = true;
            }
        }
        assert!(saw_cache_demote, "sticky cache 40% should soft-demote channel");

        let providers = ["raccoon", "officeace"];
        // Existing sticky sess-bad STILL stays on bad-cache-0!
        let req_stk = ScheduleRequest {
            model: "deepseek-v4.1-flash",
            allowed_providers: &providers,
            sticky_key: "sess-bad",
            sticky_ttl_ms: 900_000,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 15_000,
        };
        let (dec_stk, l_stk) = scheduler.schedule(&req_stk).unwrap();
        assert!(dec_stk.sticky_hit);
        assert_eq!(dec_stk.provider, "raccoon");
        drop(l_stk);

        // Brand-new session diverts across tiers from raccoon -> officeace!
        let req_new = ScheduleRequest {
            sticky_key: "sess-fresh",
            ..req_stk
        };
        let (dec_new, l_new) = scheduler.schedule(&req_new).unwrap();
        assert_eq!(dec_new.provider, "officeace");
        drop(l_new);

        let summary = scheduler.probe_summary(15_500);
        assert!(summary
            .channels
            .iter()
            .any(|c| c.provider == "raccoon" && c.state == "soft_demoted_cache"));
    }

    #[test]
    fn channel_breaker_never_all_dead_falls_back_when_every_provider_is_open() {
        let scheduler = Scheduler::default();
        let nodes = (0..4)
            .map(|i| NodeDescriptor::new(format!("sole-{i}"), "loomy"))
            .collect::<Vec<_>>();
        scheduler.sync_nodes(&nodes, 1_000);

        for i in 0..4 {
            scheduler.record_feedback(AttemptFeedback {
                node_id: format!("sole-{i}"),
                model: "glm-5.3".into(),
                sticky_key: String::new(),
                sticky_ttl_ms: 0,
                kind: AttemptFeedbackKind::TransientFailure {
                    is_network_or_proxy: true,
                },
                now_ms: 5_000 + i * 200,
            });
        }

        let providers = ["loomy"];
        let req0 = ScheduleRequest {
            model: "glm-5.3",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 6_000,
        };
        let (dec, lease) = scheduler
            .schedule(&req0)
            .expect("attempt 0 never all-dead when all channels Open");
        assert_eq!(dec.provider, "loomy");
        drop(lease);

        let excluded = [dec.node_id];
        let req1 = ScheduleRequest {
            excluded_node_ids: &excluded,
            attempt_index: 1,
            ..req0
        };
        assert!(matches!(
            scheduler.schedule(&req1).unwrap_err(),
            RejectReason::AllCoolingDown { .. }
        ));
    }

    #[test]
    fn channel_breaker_ignores_low_rate_errors_on_high_qps_healthy_channel() {
        let scheduler = Scheduler::default();
        let nodes = (0..10)
            .map(|i| NodeDescriptor::new(format!("ca-{i}"), "codearts"))
            .collect::<Vec<_>>();
        scheduler.sync_nodes(&nodes, 1_000);

        // 20 fast successes + 4 distinct-account failures in 30s -> 4/24 = 16.7% < 50% -> MUST NOT trip!
        for i in 0..20 {
            scheduler.record_feedback(AttemptFeedback {
                node_id: format!("ca-{}", i % 10),
                model: "deepseek-v4.1-flash".into(),
                sticky_key: String::new(),
                sticky_ttl_ms: 0,
                kind: AttemptFeedbackKind::Success {
                    ttft_ms: Some(2_000),
                    total_ms: 4_000,
                    prompt_tokens: 500,
                    completion_tokens: 50,
                    cached_tokens: 0,
                    credit_used: None,
                },
                now_ms: 10_000 + i * 200,
            });
        }
        for i in 0..4 {
            let act = scheduler.record_feedback(AttemptFeedback {
                node_id: format!("ca-{i}"),
                model: "deepseek-v4.1-flash".into(),
                sticky_key: String::new(),
                sticky_ttl_ms: 0,
                kind: AttemptFeedbackKind::TransientFailure {
                    is_network_or_proxy: true,
                },
                now_ms: 15_000 + i * 200,
            });
            assert_eq!(act, HostAction::None);
        }
        let evals = scheduler.channel_health().evaluate_providers(
            &["codearts"],
            "deepseek-v4.1-flash",
            16_000,
        );
        assert_eq!(
            evals.get("codearts").copied(),
            Some(ChannelDisposition::Healthy)
        );
    }

    #[test]
    fn model_skip_preserves_health_and_exhausted_recovers_on_positive_refresh_without_total() {
        let scheduler = Scheduler::default();
        let mut node = NodeDescriptor::new("mm-1", "minimax-code");
        node.initial_remaining_quota = Some(100.0);
        scheduler.sync_nodes(&[node.clone()], 1_000);

        // 1) Local model skip must NOT increment failure_streak or flip HealthState.
        scheduler.mark_model_skip_until("mm-1", "minimax-m3", 61_000, 1_000);
        {
            let arena = scheduler.arena.read().unwrap();
            let slot = &arena.slots[arena.by_id["mm-1"].0 as usize];
            let h = slot.health.lock().unwrap();
            assert_eq!(h.state, HealthState::Active);
            assert_eq!(h.failure_streak, 0);
            assert_eq!(h.model_cooling_until("minimax-m3", 10_000), Some(61_000));
        }

        // 2) Exhaust node via 0.0 quota, then refresh positive balance without total/ref_full -> must recover!
        assert_eq!(
            scheduler.update_quota("mm-1", 0.0, None),
            Some(QuotaBand::Exhausted)
        );
        let mut refreshed = node;
        refreshed.initial_remaining_quota = Some(399.4);
        refreshed.initial_total_quota = None;
        refreshed.quota_config = None;
        scheduler.sync_nodes(&[refreshed], 2_000);
        {
            let arena = scheduler.arena.read().unwrap();
            let slot = &arena.slots[arena.by_id["mm-1"].0 as usize];
            let q = slot.quota.lock().unwrap();
            assert_eq!(q.band, QuotaBand::Throttle);
        }

        // 3) health_queue_facts exposes TempBackoff and Quarantined nodes cleanly.
        scheduler.record_feedback(AttemptFeedback {
            node_id: "mm-1".into(),
            model: "minimax-m3".into(),
            sticky_key: "sess-x".into(),
            sticky_ttl_ms: 60_000,
            kind: AttemptFeedbackKind::TransientFailure {
                is_network_or_proxy: false,
            },
            now_ms: 3_000,
        });
        let (resting, quarantined) = scheduler.health_queue_facts(3_500);
        assert!(resting.contains_key("mm-1"));
        assert!(quarantined.is_empty());
    }

    #[test]
    fn provider_routes_override_global_priority_tier_and_split_weights_independently_of_account_count() {
        let scheduler = Scheduler::default();
        let mut nodes = Vec::new();
        // Global priority gives codearts Tier 0 (20 accounts), officeace Tier 1 (2 accounts),
        // and autoclaw Tier 5 (only 2 accounts).
        for i in 0..20 {
            let mut d = NodeDescriptor::new(format!("ca-{i}"), "codearts");
            d.priority_tier = 0;
            d.max_concurrent = 4;
            nodes.push(d);
        }
        for i in 0..2 {
            let mut d = NodeDescriptor::new(format!("oa-{i}"), "officeace");
            d.priority_tier = 1;
            d.max_concurrent = 4;
            nodes.push(d);
        }
        for i in 0..2 {
            let mut d = NodeDescriptor::new(format!("ac-{i}"), "autoclaw");
            d.priority_tier = 5;
            d.max_concurrent = 4;
            nodes.push(d);
        }
        scheduler.sync_nodes(&nodes, 1_000);

        let providers = ["autoclaw", "codearts", "officeace"];
        let base_req = ScheduleRequest {
            model: "glm-5.3",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 2_000,
        };

        // 1) Strict per-model override: autoclaw Tier 0, codearts Tier 1 -> 100% autoclaw despite global Tier 5!
        let strict_routes = [
            ProviderRouteSpec {
                provider: "autoclaw",
                priority_tier: 0,
                weight: 100,
                ignore_low_cache: false,
            },
            ProviderRouteSpec {
                provider: "codearts",
                priority_tier: 1,
                weight: 100,
                ignore_low_cache: false,
            },
        ];
        for _ in 0..20 {
            let (dec, lease) = scheduler
                .schedule_with_routes(&base_req, Some(&strict_routes), true)
                .unwrap();
            assert_eq!(dec.provider, "autoclaw");
            assert_eq!(dec.telemetry.priority_tier, 0);
            drop(lease);
        }

        // 2) Same-tier weighted split: autoclaw 70 vs codearts 30 (officeace Tier 1 failover).
        // Even though codearts has 10x more accounts (20 vs 2), 20 picks must split strictly 14:6!
        let weighted_routes = [
            ProviderRouteSpec {
                provider: "autoclaw",
                priority_tier: 0,
                weight: 70,
                ignore_low_cache: false,
            },
            ProviderRouteSpec {
                provider: "codearts",
                priority_tier: 0,
                weight: 30,
                ignore_low_cache: false,
            },
            ProviderRouteSpec {
                provider: "officeace",
                priority_tier: 1,
                weight: 100,
                ignore_low_cache: false,
            },
        ];
        let mut counts: HashMap<String, usize> = HashMap::new();
        for _ in 0..20 {
            let (dec, lease) = scheduler
                .schedule_with_routes(&base_req, Some(&weighted_routes), true)
                .unwrap();
            *counts.entry(dec.provider.clone()).or_insert(0) += 1;
            drop(lease);
        }
        assert_eq!(counts.get("autoclaw").copied().unwrap_or(0), 14, "counts={counts:?}");
        assert_eq!(counts.get("codearts").copied().unwrap_or(0), 6, "counts={counts:?}");
        assert_eq!(counts.get("officeace").copied().unwrap_or(0), 0, "counts={counts:?}");

        // 3) Exhaust all autoclaw & codearts accounts -> seamlessly spills to Tier 1 officeace (no error!).
        for i in 0..2 {
            scheduler.update_quota(&format!("ac-{i}"), 0.0, Some(100.0));
        }
        for i in 0..20 {
            scheduler.update_quota(&format!("ca-{i}"), 0.0, Some(100.0));
        }
        let (overflow_dec, overflow_lease) = scheduler
            .schedule_with_routes(&base_req, Some(&weighted_routes), true)
            .unwrap();
        assert_eq!(overflow_dec.provider, "officeace");
        assert_eq!(overflow_dec.telemetry.priority_tier, 1);
        drop(overflow_lease);
    }

    #[test]
    fn low_cache_ignores_non_reporting_providers_and_honors_ignore_low_cache_override() {
        let scheduler = Scheduler::default();
        let mut ac = NodeDescriptor::new("ac-0", "autoclaw");
        ac.priority_tier = 0;
        let mut ca = NodeDescriptor::new("ca-0", "codearts");
        ca.priority_tier = 1;
        scheduler.sync_nodes(&[ac, ca], 1_000);

        // Bind sticky sessions on both providers.
        for (nid, skey) in [("ac-0", "sess-ac"), ("ca-0", "sess-ca")] {
            scheduler.record_feedback(AttemptFeedback {
                node_id: nid.into(),
                model: "glm-5.3".into(),
                sticky_key: skey.into(),
                sticky_ttl_ms: 900_000,
                kind: AttemptFeedbackKind::Success {
                    ttft_ms: Some(1_000),
                    total_ms: 2_000,
                    prompt_tokens: 2_000,
                    completion_tokens: 100,
                    cached_tokens: 0,
                    credit_used: None,
                },
                now_ms: 2_000,
            });
        }

        // CodeArts reports 90% cache; AutoClaw NEVER reports cached_tokens (always 0).
        for i in 0..20 {
            scheduler.record_feedback(AttemptFeedback {
                node_id: "ca-0".into(),
                model: "glm-5.3".into(),
                sticky_key: "sess-ca".into(),
                sticky_ttl_ms: 900_000,
                kind: AttemptFeedbackKind::Success {
                    ttft_ms: Some(1_000),
                    total_ms: 2_000,
                    prompt_tokens: 10_000,
                    completion_tokens: 100,
                    cached_tokens: 9_000,
                    credit_used: None,
                },
                now_ms: 5_000 + i * 200,
            });
            let act = scheduler.record_feedback(AttemptFeedback {
                node_id: "ac-0".into(),
                model: "glm-5.3".into(),
                sticky_key: "sess-ac".into(),
                sticky_ttl_ms: 900_000,
                kind: AttemptFeedbackKind::Success {
                    ttft_ms: Some(1_000),
                    total_ms: 2_000,
                    prompt_tokens: 10_000,
                    completion_tokens: 100,
                    cached_tokens: 0,
                    credit_used: None,
                },
                now_ms: 5_050 + i * 200,
            });
            assert_eq!(act, HostAction::None, "non-reporting provider must NOT trigger LowCache");
        }

        let evals = scheduler
            .channel_health()
            .evaluate_providers(&["autoclaw", "codearts"], "glm-5.3", 12_000);
        assert_eq!(evals.get("autoclaw").copied(), Some(ChannelDisposition::Healthy));

        // Now once AutoClaw reports real non-zero cache telemetry at degraded 40%, LowCache arms & fires.
        for i in 0..16 {
            scheduler.record_feedback(AttemptFeedback {
                node_id: "ac-0".into(),
                model: "glm-5.3".into(),
                sticky_key: "sess-ac".into(),
                sticky_ttl_ms: 900_000,
                kind: AttemptFeedbackKind::Success {
                    ttft_ms: Some(1_000),
                    total_ms: 2_000,
                    prompt_tokens: 10_000,
                    completion_tokens: 100,
                    cached_tokens: 4_000,
                    credit_used: None,
                },
                now_ms: 20_000 + i * 200,
            });
        }
        let evals2 = scheduler
            .channel_health()
            .evaluate_providers(&["autoclaw", "codearts"], "glm-5.3", 25_000);
        assert_eq!(
            evals2.get("autoclaw").copied(),
            Some(ChannelDisposition::SoftDemoted(DemoteReason::LowCache))
        );

        let providers = ["autoclaw", "codearts"];
        let req_new = ScheduleRequest {
            model: "glm-5.3",
            allowed_providers: &providers,
            sticky_key: "sess-brand-new",
            sticky_ttl_ms: 900_000,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 25_000,
        };
        // Without ignore_low_cache, new flow diverts to codearts.
        let routes_default = [
            ProviderRouteSpec {
                provider: "autoclaw",
                priority_tier: 0,
                weight: 100,
                ignore_low_cache: false,
            },
            ProviderRouteSpec {
                provider: "codearts",
                priority_tier: 1,
                weight: 100,
                ignore_low_cache: false,
            },
        ];
        let (dec_divert, l1) = scheduler
            .schedule_with_routes(&req_new, Some(&routes_default), true)
            .unwrap();
        assert_eq!(dec_divert.provider, "codearts");
        drop(l1);

        // With ignore_low_cache=true on autoclaw, new flow stays on Tier 0 autoclaw.
        let routes_ignore = [
            ProviderRouteSpec {
                provider: "autoclaw",
                priority_tier: 0,
                weight: 100,
                ignore_low_cache: true,
            },
            ProviderRouteSpec {
                provider: "codearts",
                priority_tier: 1,
                weight: 100,
                ignore_low_cache: false,
            },
        ];
        let (dec_keep, l2) = scheduler
            .schedule_with_routes(&req_new, Some(&routes_ignore), true)
            .unwrap();
        assert_eq!(dec_keep.provider, "autoclaw");
        drop(l2);
    }

    #[test]
    fn deferred_dispatch_does_not_inflate_dispatched_counts_on_rejected_picks() {
        let scheduler = Scheduler::default();
        let mut n1 = NodeDescriptor::new("rc-1", "raccoon");
        n1.proxy_group = "hk-1".into();
        let mut n2 = NodeDescriptor::new("rc-2", "raccoon");
        n2.proxy_group = "hk-1".into();
        scheduler.sync_nodes(&[n1, n2], 1_000);

        let providers = ["raccoon"];
        let req = ScheduleRequest {
            model: "kimi-k3.1-pro",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 2_000,
        };

        // 5 rejected probes with commit_rr=false must leave total_dispatched at 0
        for _ in 0..5 {
            let (_dec, mut lease) = scheduler
                .schedule_with_routes(&req, None, false)
                .unwrap();
            lease.release();
        }
        let probe_before = scheduler.probe_summary(2_000);
        assert_eq!(probe_before.total_dispatched, 0);
        assert_eq!(probe_before.providers[0].proxy_groups[0].total_dispatched, 0);
        assert_eq!(probe_before.providers[0].proxy_groups[0].recent_dispatches_60s, 0.0);

        // 1 accepted pick with commit_dispatch (called twice to verify idempotency) counts exactly 1
        let (_dec, mut lease) = scheduler
            .schedule_with_routes(&req, None, false)
            .unwrap();
        lease.commit_dispatch(2_000);
        lease.commit_dispatch(2_000);
        drop(lease);

        let probe_after = scheduler.probe_summary(2_000);
        assert_eq!(probe_after.total_dispatched, 1);
        assert_eq!(probe_after.providers[0].proxy_groups[0].total_dispatched, 1);
        assert!(probe_after.providers[0].proxy_groups[0].recent_dispatches_60s >= 1.0);
    }

    #[test]
    fn soft_drain_rejection_distinguished_from_all_quota_exhausted() {
        let scheduler = Scheduler::default();
        let mut n_healthy = NodeDescriptor::new("rc-ok", "raccoon");
        n_healthy.initial_remaining_quota = Some(150.0);
        n_healthy.initial_total_quota = Some(200.0);
        let mut n_empty = NodeDescriptor::new("rc-empty", "raccoon");
        n_empty.initial_remaining_quota = Some(0.0);
        n_empty.initial_total_quota = Some(200.0);
        scheduler.sync_nodes(&[n_healthy, n_empty], 1_000);

        let providers = ["raccoon"];
        let mut soft = std::collections::HashSet::new();
        soft.insert("rc-ok".to_string());
        let req = ScheduleRequest {
            model: "kimi-k3.1-pro",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: Some(&soft),
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 2_000,
        };
        assert_eq!(
            scheduler.schedule(&req).unwrap_err(),
            RejectReason::AllSoftDrained,
            "healthy soft-drained accounts must report AllSoftDrained, not AllQuotaExhausted"
        );

        // If the soft-drained account is itself Exhausted, report AllQuotaExhausted
        scheduler.update_quota("rc-ok", 0.0, Some(200.0));
        assert_eq!(
            scheduler.schedule(&req).unwrap_err(),
            RejectReason::AllQuotaExhausted
        );
    }

    #[test]
    fn seed_model_cooldowns_prewarms_skips_without_mutating_health_state() {
        let scheduler = Scheduler::default();
        scheduler.sync_nodes(
            &[
                NodeDescriptor::new("ac-1", "autoclaw"),
                NodeDescriptor::new("ac-2", "autoclaw"),
            ],
            1_000,
        );
        scheduler.seed_model_cooldowns(
            &[("ac-1".into(), "glm-5.3".into(), 600_000)],
            2_000,
        );
        let providers = ["autoclaw"];
        let req_cooled = ScheduleRequest {
            model: "glm-5.3",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 2_000,
        };
        for _ in 0..4 {
            let (dec, lease) = scheduler.schedule(&req_cooled).unwrap();
            assert_eq!(dec.node_id, "ac-2");
            drop(lease);
        }
        // Unrelated model on ac-1 stays Active and routable
        let req_other = ScheduleRequest {
            model: "glm-5.3-flash",
            excluded_node_ids: &["ac-2".to_string()],
            ..req_cooled
        };
        let (dec_other, lease_other) = scheduler.schedule(&req_other).unwrap();
        assert_eq!(dec_other.node_id, "ac-1");
        assert_eq!(dec_other.telemetry.health_state, HealthState::Active);
        drop(lease_other);
    }

    #[test]
    fn exhausted_node_with_inflight_does_not_mask_quota_exhausted_as_all_busy() {
        let scheduler = Scheduler::default();
        let mut n_full = NodeDescriptor::new("oa-1", "officeace");
        n_full.max_concurrent = 1;
        n_full.initial_remaining_quota = Some(100.0);
        n_full.initial_total_quota = Some(100.0);
        scheduler.sync_nodes(&[n_full], 1_000);

        let providers = ["officeace"];
        let req = ScheduleRequest {
            model: "deepseek-v4.1-flash",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 2_000,
        };
        let (_dec, lease) = scheduler.schedule(&req).unwrap();
        // While the in-flight request is still open, balance drops to Exhausted.
        scheduler.update_quota("oa-1", 0.0, Some(100.0));

        assert_eq!(
            scheduler.schedule(&req).unwrap_err(),
            RejectReason::AllQuotaExhausted,
            "an Exhausted slot with an active in-flight stream must report AllQuotaExhausted, not AllBusy"
        );
        drop(lease);
    }

    #[test]
    fn open_channel_busy_probe_does_not_mask_soft_drained_healthy_tier_as_all_busy() {
        let mut cfg = SchedulerConfig::default();
        cfg.channel_health.outage_min_samples = 3;
        cfg.channel_health.outage_fail_pct = 50.0;
        cfg.channel_health.outage_min_distinct_accounts = 3;
        let scheduler = Scheduler::new(HysteresisLoadBalancePolicy::default(), cfg);

        let mut oa = NodeDescriptor::new("oa-1", "officeace");
        oa.priority_tier = 0;
        oa.max_concurrent = 2;
        let mut lm = NodeDescriptor::new("lm-1", "loomy");
        lm.priority_tier = 1;
        lm.max_concurrent = 1;
        scheduler.sync_nodes(&[oa, lm], 1_000);

        // Hold lm-1 at capacity and trip loomy's channel breaker to Open.
        let lm_only = ["loomy"];
        let req_lm = ScheduleRequest {
            model: "deepseek-v4.1-flash",
            allowed_providers: &lm_only,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 2_000,
        };
        let (_dec_lm, lease_lm) = scheduler.schedule(&req_lm).unwrap();
        for step in 0..3 {
            scheduler.channel_health().record_outage_failure(
                "loomy",
                "deepseek-v4.1-flash",
                &format!("lm-fail-{step}"),
                2_100 + step * 10,
            );
        }
        assert!(scheduler
            .channel_health()
            .is_open_or_half_open("loomy", "deepseek-v4.1-flash", 2_500));

        // Now officeace (healthy non-open channel) is soft-drained (e.g., dailyCapSoft).
        let providers = ["officeace", "loomy"];
        let mut soft = std::collections::HashSet::new();
        soft.insert("oa-1".to_string());
        let req_both = ScheduleRequest {
            model: "deepseek-v4.1-flash",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: Some(&soft),
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 2_500,
        };
        assert_eq!(
            scheduler.schedule(&req_both).unwrap_err(),
            RejectReason::AllSoftDrained,
            "busy slot inside circuit-Open loomy must not mask soft-drained healthy officeace as AllBusy"
        );
        drop(lease_lm);
    }

    #[test]
    fn dynamic_swrr_yields_weight_on_pool_shrink_and_saturation_without_catchup_burst() {
        let scheduler = Scheduler::default();
        let mut nodes = Vec::new();
        for i in 0..10 {
            let mut oa = NodeDescriptor::new(format!("oa-{i}"), "officeace");
            oa.max_concurrent = 1;
            nodes.push(oa);
            let mut ca = NodeDescriptor::new(format!("ca-{i}"), "codearts");
            ca.max_concurrent = 1;
            nodes.push(ca);
        }
        scheduler.sync_nodes(&nodes, 1_000);

        let providers = ["officeace", "codearts"];
        let routes = [
            ProviderRouteSpec {
                provider: "officeace",
                priority_tier: 0,
                weight: 80,
                ignore_low_cache: false,
            },
            ProviderRouteSpec {
                provider: "codearts",
                priority_tier: 0,
                weight: 20,
                ignore_low_cache: false,
            },
        ];

        // 1) Both pools 100% available and idle -> exact 80:20 (16:4 over 20 picks).
        let base_req = ScheduleRequest {
            model: "deepseek-v4.1-flash",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 2_000,
        };
        let mut idle_oa = 0usize;
        let mut idle_ca = 0usize;
        for _ in 0..20 {
            let (dec, lease) = scheduler
                .schedule_with_routes(&base_req, Some(&routes), true)
                .unwrap();
            assert!((dec.telemetry.channel_weight_factor - 1.0).abs() < 1e-6);
            if dec.provider == "officeace" {
                idle_oa += 1;
            } else {
                idle_ca += 1;
            }
            drop(lease);
        }
        assert_eq!((idle_oa, idle_ca), (16, 4));

        // 2) Afternoon daily cap removes 8/10 officeace accounts (20% availability vs codearts 100%).
        let mut daily_capped: std::collections::HashSet<String> = std::collections::HashSet::new();
        for i in 0..8 {
            daily_capped.insert(format!("oa-{i}"));
        }
        scheduler.clear_swrr(Some("deepseek-v4.1-flash"));
        let shrunk_req = ScheduleRequest {
            route_excluded_ids: Some(&daily_capped),
            now_ms: 10_000,
            ..base_req
        };
        let mut shrunk_oa = 0usize;
        let mut shrunk_ca = 0usize;
        for step in 0..20 {
            let req_t = ScheduleRequest {
                now_ms: 10_000 + step * 500,
                ..shrunk_req
            };
            let (dec, lease) = scheduler
                .schedule_with_routes(&req_t, Some(&routes), true)
                .unwrap();
            if dec.provider == "officeace" {
                shrunk_oa += 1;
                assert!(dec.telemetry.effective_channel_weight < 35);
            } else {
                shrunk_ca += 1;
            }
            drop(lease);
        }
        assert!(
            shrunk_ca >= 8 && shrunk_oa < 13,
            "shrunk officeace (20% avail) must yield weight to idle codearts: oa={shrunk_oa}, ca={shrunk_ca}"
        );

        let probe = scheduler.probe_summary(20_000);
        let oa_w = probe
            .channel_weights
            .iter()
            .find(|w| w.provider == "officeace" && w.model == "deepseek-v4.1-flash")
            .expect("probe must include officeace dynamic weight");
        assert!(oa_w.f_avail < 0.35, "expected low f_avail, got {}", oa_w.f_avail);
        assert_eq!(oa_w.avail_slots, 2);
        assert_eq!(oa_w.configured_slots, 10);

        // 3) Saturate both remaining officeace slots (oa-8, oa-9) -> 100% instant spill to codearts!
        let oa_only = ["officeace"];
        let oa_fill_req = ScheduleRequest {
            allowed_providers: &oa_only,
            route_excluded_ids: Some(&daily_capped),
            now_ms: 25_000,
            ..base_req
        };
        let (_d1, l_oa1) = scheduler.schedule(&oa_fill_req).unwrap();
        let (_d2, l_oa2) = scheduler.schedule(&oa_fill_req).unwrap();

        let mut held_ca = Vec::new();
        for i in 0..5 {
            let req_sat = ScheduleRequest {
                route_excluded_ids: Some(&daily_capped),
                now_ms: 25_100 + i * 50,
                ..base_req
            };
            let (dec, lease) = scheduler
                .schedule_with_routes(&req_sat, Some(&routes), true)
                .unwrap();
            assert_eq!(dec.provider, "codearts", "saturated officeace must bypass straight to codearts");
            held_ca.push(lease);
        }
        drop(held_ca);
        drop(l_oa1);
        drop(l_oa2);

        // 4) Immediately after release (26_000ms), officeace is still in slow recovery (no catch-up burst).
        let mut post_ca = 0usize;
        for i in 0..6 {
            let req_rec = ScheduleRequest {
                route_excluded_ids: Some(&daily_capped),
                now_ms: 26_000 + i * 100,
                ..base_req
            };
            let (dec, lease) = scheduler
                .schedule_with_routes(&req_rec, Some(&routes), true)
                .unwrap();
            if dec.provider == "codearts" {
                post_ca += 1;
            }
            drop(lease);
        }
        assert!(
            post_ca >= 4,
            "recovering officeace must ramp smoothly without catch-up burst: post_ca={post_ca}/6"
        );
    }

    #[test]
    fn intra_tier_soft_demoted_attenuates_smoothly_while_all_demoted_tier_diverts_cross_tier() {
        let scheduler = Scheduler::default();
        let mut nodes = Vec::new();
        for i in 0..3 {
            nodes.push(NodeDescriptor::new(format!("oa-{i}"), "officeace"));
            nodes.push(NodeDescriptor::new(format!("ca-{i}"), "codearts"));
            nodes.push(NodeDescriptor::new(format!("lm-{i}"), "loomy"));
        }
        scheduler.sync_nodes(&nodes, 1_000);

        // Trigger SlowTail soft-demote on officeace for deepseek-v4.1-flash.
        for i in 0..8 {
            scheduler.record_feedback(AttemptFeedback {
                node_id: format!("oa-{}", i % 3),
                model: "deepseek-v4.1-flash".into(),
                sticky_key: String::new(),
                sticky_ttl_ms: 0,
                kind: AttemptFeedbackKind::Success {
                    ttft_ms: Some(23_000),
                    total_ms: 25_000,
                    prompt_tokens: 500,
                    completion_tokens: 50,
                    cached_tokens: 0,
                    credit_used: None,
                },
                now_ms: 10_000 + i * 500,
            });
        }

        let providers = ["officeace", "codearts", "loomy"];
        let routes = [
            ProviderRouteSpec {
                provider: "officeace",
                priority_tier: 0,
                weight: 80,
                ignore_low_cache: false,
            },
            ProviderRouteSpec {
                provider: "codearts",
                priority_tier: 0,
                weight: 20,
                ignore_low_cache: false,
            },
            ProviderRouteSpec {
                provider: "loomy",
                priority_tier: 1,
                weight: 100,
                ignore_low_cache: false,
            },
        ];
        let req = ScheduleRequest {
            model: "deepseek-v4.1-flash",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 20_000,
        };

        // 1) Healthy sibling codearts exists in Tier 0 -> officeace stays in Tier 0 with f_health=0.20
        //    (80*0.2=16 vs 20 -> ~44% oa / ~56% ca, 0% Tier-1 loomy; smooth attenuation instead of 0% cliff).
        let mut oa_cnt = 0usize;
        let mut ca_cnt = 0usize;
        let mut lm_cnt = 0usize;
        for _ in 0..20 {
            let (dec, lease) = scheduler
                .schedule_with_routes(&req, Some(&routes), true)
                .unwrap();
            match dec.provider.as_str() {
                "officeace" => oa_cnt += 1,
                "codearts" => ca_cnt += 1,
                "loomy" => lm_cnt += 1,
                _ => {}
            }
            drop(lease);
        }
        assert_eq!(lm_cnt, 0, "healthy Tier-0 sibling must serve before Tier-1 loomy");
        assert!(
            ca_cnt >= 10 && oa_cnt >= 4 && oa_cnt <= 10,
            "expected smooth intra-tier attenuation (~44% oa / ~56% ca), got oa={oa_cnt}, ca={ca_cnt}"
        );

        // 2) Now codearts ALSO becomes SlowTail -> Tier 0 has NO healthy anchor -> diverts cleanly to Tier-1 loomy!
        for i in 0..8 {
            scheduler.record_feedback(AttemptFeedback {
                node_id: format!("ca-{}", i % 3),
                model: "deepseek-v4.1-flash".into(),
                sticky_key: String::new(),
                sticky_ttl_ms: 0,
                kind: AttemptFeedbackKind::Success {
                    ttft_ms: Some(23_000),
                    total_ms: 25_000,
                    prompt_tokens: 500,
                    completion_tokens: 50,
                    cached_tokens: 0,
                    credit_used: None,
                },
                now_ms: 25_000 + i * 500,
            });
        }
        let req_both_slow = ScheduleRequest {
            now_ms: 30_000,
            ..req
        };
        let (dec_tier1, lease_tier1) = scheduler
            .schedule_with_routes(&req_both_slow, Some(&routes), true)
            .unwrap();
        assert_eq!(
            dec_tier1.provider, "loomy",
            "when all Tier-0 channels are SoftDemoted, traffic must divert to healthy Tier-1 backup"
        );
        drop(lease_tier1);
    }

    #[test]
    fn model_scoped_slow_cooldown_isolates_slow_model_without_blocking_siblings() {
        let scheduler = Scheduler::default();
        scheduler.sync_nodes(
            &[
                NodeDescriptor::new("mm-0", "minimax-code"),
                NodeDescriptor::new("mm-1", "minimax-code"),
            ],
            1_000,
        );

        // 3 consecutive slow TTFT responses (>= 25s) on small prompts for minimax-m3.1-flash
        for i in 0..3 {
            scheduler.record_feedback(AttemptFeedback {
                node_id: "mm-0".into(),
                model: "minimax-m3.1-flash".into(),
                sticky_key: String::new(),
                sticky_ttl_ms: 0,
                kind: AttemptFeedbackKind::Success {
                    ttft_ms: Some(27_000),
                    total_ms: 30_000,
                    prompt_tokens: 400,
                    completion_tokens: 50,
                    cached_tokens: 0,
                    credit_used: None,
                },
                now_ms: 10_000 + i * 1_000,
            });
        }

        // mm-0 is now in model-level slow cooldown ONLY for minimax-m3.1-flash
        let providers = ["minimax-code"];
        let req_flash = ScheduleRequest {
            model: "minimax-m3.1-flash",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 15_000,
        };
        let (dec_flash, lease_flash) = scheduler.schedule(&req_flash).unwrap();
        assert_eq!(
            dec_flash.node_id, "mm-1",
            "minimax-m3.1-flash must route away from slow-cooled mm-0"
        );
        drop(lease_flash);

        // Telemetry reflects 1 slow-cooling account while keeping total == enabled_routable
        let probe = scheduler.probe_summary(15_000);
        let mm_probe = probe
            .providers
            .iter()
            .find(|p| p.provider == "minimax-code")
            .unwrap();
        assert_eq!(mm_probe.health_slow_cooldown, 1);
        assert_eq!(mm_probe.health_active, 1);

        // Sibling model minimax-m3 can still pick mm-0 immediately (account-wide state stayed Active)
        let excluded_mm1 = ["mm-1".to_string()];
        let req_m3 = ScheduleRequest {
            model: "minimax-m3",
            excluded_node_ids: &excluded_mm1,
            ..req_flash
        };
        let (dec_m3, lease_m3) = scheduler.schedule(&req_m3).unwrap();
        assert_eq!(
            dec_m3.node_id, "mm-0",
            "model-scoped slow cooldown must not block unrelated models on mm-0"
        );
        drop(lease_m3);

        // After cooldown expires (model-level probation), a single slow event immediately re-cools
        // with exponential backoff; then a fast success clears it completely.
        // At 12_000 with streak=3, dur = 20_000 << 2 = 80_000 -> until = 92_000.
        scheduler.record_feedback(AttemptFeedback {
            node_id: "mm-0".into(),
            model: "minimax-m3.1-flash".into(),
            sticky_key: String::new(),
            sticky_ttl_ms: 0,
            kind: AttemptFeedbackKind::Success {
                ttft_ms: Some(26_000),
                total_ms: 28_000,
                prompt_tokens: 400,
                completion_tokens: 50,
                cached_tokens: 0,
                credit_used: None,
            },
            now_ms: 95_000,
        });
        // Re-cooled immediately (streak=4 -> 160_000ms -> until = 255_000)
        let req_flash_recool = ScheduleRequest {
            now_ms: 100_000,
            ..req_flash
        };
        let (dec_recool, lease_recool) = scheduler.schedule(&req_flash_recool).unwrap();
        assert_eq!(dec_recool.node_id, "mm-1");
        drop(lease_recool);

        // Fast success clears model-level slow cooldown & streak
        scheduler.record_feedback(AttemptFeedback {
            node_id: "mm-0".into(),
            model: "minimax-m3.1-flash".into(),
            sticky_key: String::new(),
            sticky_ttl_ms: 0,
            kind: AttemptFeedbackKind::Success {
                ttft_ms: Some(2_000),
                total_ms: 4_000,
                prompt_tokens: 400,
                completion_tokens: 50,
                cached_tokens: 0,
                credit_used: None,
            },
            now_ms: 260_000,
        });
        let probe_after = scheduler.probe_summary(260_500);
        let mm_after = probe_after
            .providers
            .iter()
            .find(|p| p.provider == "minimax-code")
            .unwrap();
        assert_eq!(mm_after.health_slow_cooldown, 0);
        assert_eq!(mm_after.health_active, 2);
    }

    #[test]
    fn large_prompt_slow_ttft_does_not_penalize_healthy_account_or_channel() {
        let scheduler = Scheduler::default();
        scheduler.sync_nodes(
            &[
                NodeDescriptor::new("mm-0", "minimax-code"),
                NodeDescriptor::new("mm-1", "minimax-code"),
            ],
            1_000,
        );

        // 10 consecutive 29s TTFT responses from a 484k-token prompt session
        for i in 0..10 {
            scheduler.record_feedback(AttemptFeedback {
                node_id: "mm-0".into(),
                model: "minimax-m3.1-flash".into(),
                sticky_key: "huge-ctx".into(),
                sticky_ttl_ms: 60_000,
                kind: AttemptFeedbackKind::Success {
                    ttft_ms: Some(29_000),
                    total_ms: 32_000,
                    prompt_tokens: 484_000,
                    completion_tokens: 120,
                    cached_tokens: 0,
                    credit_used: None,
                },
                now_ms: 10_000 + i * 2_000,
            });
        }

        let probe = scheduler.probe_summary(35_000);
        let mm = probe
            .providers
            .iter()
            .find(|p| p.provider == "minimax-code")
            .unwrap();
        assert_eq!(
            mm.health_slow_cooldown, 0,
            "large-prompt prefill latency must never put healthy account into slow cooldown"
        );
        assert_eq!(
            mm.mean_ewma_ttft_ms, 0.0,
            "large-prompt slow TTFT must not poison account EWMA"
        );
        let ch_disp = scheduler.channel_health().evaluate_providers(
            &["minimax-code"],
            "minimax-m3.1-flash",
            35_000,
        );
        assert_eq!(
            ch_disp.get("minimax-code"),
            Some(&ChannelDisposition::Healthy),
            "large-prompt prefill latency must not soft-demote channel"
        );
    }

    #[test]
    fn stream_stall_abort_breaks_sticky_and_cools_model_on_second_stall() {
        let scheduler = Scheduler::default();
        scheduler.sync_nodes(
            &[
                NodeDescriptor::new("mm-0", "minimax-code"),
                NodeDescriptor::new("mm-1", "minimax-code"),
            ],
            1_000,
        );

        // Bind sticky session to mm-0
        scheduler.record_feedback(AttemptFeedback {
            node_id: "mm-0".into(),
            model: "minimax-m3.1-flash".into(),
            sticky_key: "sess-1688".into(),
            sticky_ttl_ms: 60_000,
            kind: AttemptFeedbackKind::Success {
                ttft_ms: Some(2_000),
                total_ms: 4_000,
                prompt_tokens: 206,
                completion_tokens: 14,
                cached_tokens: 0,
                credit_used: None,
            },
            now_ms: 10_000,
        });
        assert!(scheduler
            .sticky_snapshot(Some("minimax-m3.1-flash"), 11_000)
            .iter()
            .any(|s| s.node_id == "mm-0"));

        // 1st zero-token stall abort breaks sticky immediately, without cooling on a single blip
        let act1 = scheduler.record_feedback(AttemptFeedback {
            node_id: "mm-0".into(),
            model: "minimax-m3.1-flash".into(),
            sticky_key: "sess-1688".into(),
            sticky_ttl_ms: 0,
            kind: AttemptFeedbackKind::StreamStallAbort { elapsed_ms: 30_200 },
            now_ms: 15_000,
        });
        assert_eq!(act1, HostAction::None);
        assert!(
            scheduler
                .sticky_snapshot(Some("minimax-m3.1-flash"), 15_500)
                .is_empty(),
            "first StreamStallAbort must break sticky binding"
        );
        let p1 = scheduler.probe_summary(15_500);
        let mm1 = p1
            .providers
            .iter()
            .find(|p| p.provider == "minimax-code")
            .unwrap();
        assert_eq!(mm1.health_slow_cooldown, 0);
        assert!(!mm1.wave_degraded);

        // 2nd consecutive stall abort puts (mm-0, minimax-m3.1-flash) into model slow cooldown
        // without tripping provider WaveGuard or poisoning minimax-m3.
        let act2 = scheduler.record_feedback(AttemptFeedback {
            node_id: "mm-0".into(),
            model: "minimax-m3.1-flash".into(),
            sticky_key: "sess-1688".into(),
            sticky_ttl_ms: 0,
            kind: AttemptFeedbackKind::StreamStallAbort { elapsed_ms: 32_100 },
            now_ms: 20_000,
        });
        assert_eq!(act2, HostAction::None);
        let p2 = scheduler.probe_summary(21_000);
        let mm2 = p2
            .providers
            .iter()
            .find(|p| p.provider == "minimax-code")
            .unwrap();
        assert_eq!(mm2.health_slow_cooldown, 1);
        assert!(!mm2.wave_degraded);

        let providers = ["minimax-code"];
        let req_flash = ScheduleRequest {
            model: "minimax-m3.1-flash",
            allowed_providers: &providers,
            sticky_key: "",
            sticky_ttl_ms: 0,
            excluded_node_ids: &[],
            route_excluded_ids: None,
            route_allowed_ids: None,
            soft_drain_ids: None,
            pinned_node_id: None,
            attempt_index: 0,
            request_body_bytes: 0,
            now_ms: 21_000,
        };
        let (dec_flash, lease_flash) = scheduler.schedule(&req_flash).unwrap();
        assert_eq!(dec_flash.node_id, "mm-1");
        drop(lease_flash);

        // Sibling model minimax-m3 still routes to mm-0 cleanly
        let ex = ["mm-1".to_string()];
        let req_m3 = ScheduleRequest {
            model: "minimax-m3",
            excluded_node_ids: &ex,
            ..req_flash
        };
        let (dec_m3, lease_m3) = scheduler.schedule(&req_m3).unwrap();
        assert_eq!(dec_m3.node_id, "mm-0");
        drop(lease_m3);
    }
}
