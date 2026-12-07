//! Five-state account health FSM (`Active`, `SlowCooldown`, `TempBackoff`, `Probation`, `Quarantined`)
//! paired with `WaveGuard` channel/proxy surge circuit breaking to prevent mass false quarantines.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

/// Operational health state of a node (orthogonal to [`crate::hysteresis::QuotaBand`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HealthState {
    /// Healthy and eligible for full `max_concurrent` traffic.
    #[default]
    Active,
    /// Cooling down due to repeated slow TTFT or per-attempt TTFT rescue timeout.
    SlowCooldown,
    /// Cooling down due to 429 rate-limit, transient 5xx, or wave-protected failure.
    TempBackoff,
    /// Half-open recovery probe state: allows at most `1` concurrent request until a clean fast success confirms health.
    Probation,
    /// Removed from routing due to verified account-specific credential death / ban.
    Quarantined,
}

impl HealthState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::SlowCooldown => "slow_cooldown",
            Self::TempBackoff => "temp_backoff",
            Self::Probation => "probation",
            Self::Quarantined => "quarantined",
        }
    }
}

/// Parameters governing TTFT slow-cooldown, backoff, probation, and wave guard.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct HealthConfig {
    /// EWMA smoothing factor $\alpha \in (0, 1]$ for TTFT updates (default `0.25`).
    pub ttft_ewma_alpha: f64,
    /// Soft TTFT threshold (ms) above which a non-large attempt increments slow streak (default `25_000`).
    pub slow_ttft_threshold_ms: u64,
    /// Consecutive slow responses before entering slow cooldown (default `3`).
    pub slow_streak_trigger: u32,
    /// Base cooldown duration (ms) on slow cooldown entry (default `20_000`, exponential up to `max_cooldown_ms`).
    pub base_slow_cooldown_ms: i64,
    /// Base backoff duration (ms) on transient/429 without explicit `reset_at` (default `15_000`).
    pub base_transient_backoff_ms: i64,
    /// Maximum automatic cooldown duration (ms) (default `180_000` = 3 min).
    pub max_cooldown_ms: i64,
    /// Sliding window (ms) for `WaveGuard` mass-failure detection (default `30_000`).
    pub wave_window_ms: i64,
    /// Minimum distinct accounts failing in the same provider/proxy within `wave_window_ms` to trip WaveGuard (default `5`).
    pub wave_distinct_accounts_trigger: usize,
    /// Backoff applied to an account instead of quarantine when WaveGuard is active (default `45_000`).
    pub wave_protective_backoff_ms: i64,
    /// Sliding window (ms) for provider-wide TTFT slow-wave detection (default `180_000` = 3 min).
    pub slow_wave_window_ms: i64,
    /// Distinct accounts triggering `ttft_deadline_exceeded` within `slow_wave_window_ms` to trip slow-wave mode (default `2`).
    pub slow_wave_distinct_accounts_trigger: usize,
    /// Prompt token threshold at or above which slow TTFT is treated as normal prefill physics
    /// rather than a degraded account/model (default `64_000`).
    pub large_prompt_slow_guard_tokens: u64,
}

impl Default for HealthConfig {
    fn default() -> Self {
        Self {
            ttft_ewma_alpha: 0.25,
            slow_ttft_threshold_ms: 25_000,
            slow_streak_trigger: 3,
            base_slow_cooldown_ms: 20_000,
            base_transient_backoff_ms: 15_000,
            max_cooldown_ms: 180_000,
            wave_window_ms: 30_000,
            wave_distinct_accounts_trigger: 5,
            wave_protective_backoff_ms: 45_000,
            slow_wave_window_ms: 180_000,
            slow_wave_distinct_accounts_trigger: 2,
            large_prompt_slow_guard_tokens: 64_000,
        }
    }
}

/// Mutable per-node health runtime state protected by a lightweight per-slot or shard lock.
#[derive(Clone, Debug, Default)]
pub struct NodeHealthRuntime {
    pub state: HealthState,
    pub state_until_ms: i64,
    pub ewma_ttft_ms: f64,
    pub slow_streak: u32,
    pub failure_streak: u32,
    pub quarantine_reason: Option<String>,
    /// Per-model rate-limit / quota-reset timestamps (`model -> reset_at_ms`).
    pub model_cooldowns: HashMap<String, i64>,
    /// Per-model consecutive slow-response streaks (`model -> streak`).
    pub model_slow_streaks: HashMap<String, u32>,
    /// Per-model slow-cooldown expiration timestamps (`model -> until_ms`).
    /// Expired entries (`<= now_ms`) remain until a fast success clears them, acting as
    /// model-scoped half-open probation so repeated slowness immediately re-cools with backoff.
    pub model_slow_cooldowns: HashMap<String, i64>,
}

impl NodeHealthRuntime {
    /// Advances time-based transitions (`SlowCooldown` / `TempBackoff` -> `Probation` once timer expires).
    pub fn refresh_clock(&mut self, now_ms: i64) -> HealthState {
        if matches!(self.state, HealthState::SlowCooldown | HealthState::TempBackoff)
            && now_ms >= self.state_until_ms
        {
            self.state = HealthState::Probation;
            self.state_until_ms = 0;
        }
        self.state
    }

    pub fn model_cooling_until(&self, model: &str, now_ms: i64) -> Option<i64> {
        if model.is_empty() {
            return None;
        }
        let rate_until = self
            .model_cooldowns
            .get(model)
            .copied()
            .filter(|until| *until > now_ms);
        let slow_until = self
            .model_slow_cooldowns
            .get(model)
            .copied()
            .filter(|until| *until > now_ms);
        match (rate_until, slow_until) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    }

    pub fn is_model_slow_cooling(&self, model: &str, now_ms: i64) -> bool {
        !model.is_empty()
            && self
                .model_slow_cooldowns
                .get(model)
                .copied()
                .is_some_and(|until| until > now_ms)
    }

    pub fn has_active_model_slow_cooldown(&self, now_ms: i64) -> bool {
        self.model_slow_cooldowns.values().any(|&until| until > now_ms)
    }

    pub fn slow_streak_for(&self, model: &str) -> u32 {
        if model.is_empty() {
            self.slow_streak
        } else {
            self.model_slow_streaks.get(model).copied().unwrap_or(0)
        }
    }

    pub fn record_fast_success(&mut self, ttft_ms: Option<u64>, model: &str, cfg: &HealthConfig) {
        if let Some(ms) = ttft_ms {
            let sample = ms as f64;
            if self.ewma_ttft_ms <= 0.0 {
                self.ewma_ttft_ms = sample;
            } else {
                self.ewma_ttft_ms =
                    (1.0 - cfg.ttft_ewma_alpha) * self.ewma_ttft_ms + cfg.ttft_ewma_alpha * sample;
            }
        }
        self.failure_streak = 0;
        if !model.is_empty() {
            self.model_cooldowns.remove(model);
            self.model_slow_cooldowns.remove(model);
            self.model_slow_streaks.remove(model);
            self.slow_streak = self.model_slow_streaks.values().copied().max().unwrap_or(0);
        } else {
            self.slow_streak = 0;
            self.model_slow_streaks.clear();
            self.model_slow_cooldowns.clear();
        }
        if !matches!(self.state, HealthState::Quarantined) {
            self.state = HealthState::Active;
            self.state_until_ms = 0;
        }
    }

    pub fn record_slow_event(
        &mut self,
        model: &str,
        elapsed_ms: u64,
        is_timeout: bool,
        trigger_override: Option<u32>,
        now_ms: i64,
        cfg: &HealthConfig,
    ) {
        if elapsed_ms > 0 {
            let sample = elapsed_ms as f64;
            if self.ewma_ttft_ms <= 0.0 {
                self.ewma_ttft_ms = sample;
            } else {
                self.ewma_ttft_ms =
                    (1.0 - cfg.ttft_ewma_alpha) * self.ewma_ttft_ms + cfg.ttft_ewma_alpha * sample;
            }
        }
        let trigger = trigger_override.unwrap_or(cfg.slow_streak_trigger).max(1);
        if !model.is_empty() {
            let streak = {
                let entry = self.model_slow_streaks.entry(model.to_string()).or_insert(0);
                *entry = entry.saturating_add(1);
                *entry
            };
            self.slow_streak = self.model_slow_streaks.values().copied().max().unwrap_or(streak);
            let in_model_probation = self.model_slow_cooldowns.contains_key(model);
            if is_timeout
                || streak >= trigger
                || in_model_probation
                || matches!(self.state, HealthState::Probation)
            {
                let shift = streak.saturating_sub(1).min(5);
                let dur = (cfg.base_slow_cooldown_ms.saturating_mul(1i64 << shift))
                    .min(cfg.max_cooldown_ms);
                let until = now_ms.saturating_add(dur);
                self.model_slow_cooldowns.insert(model.to_string(), until);
                if self.model_slow_cooldowns.len() > 32 {
                    let stale_cutoff = now_ms.saturating_sub(3_600_000);
                    self.model_slow_cooldowns.retain(|_, u| *u > stale_cutoff);
                    self.model_slow_streaks.retain(|k, _| {
                        k == model || self.model_slow_cooldowns.contains_key(k)
                    });
                }
                if matches!(self.state, HealthState::Probation) {
                    self.state = HealthState::SlowCooldown;
                    self.state_until_ms = until;
                }
            }
        } else {
            self.slow_streak = self.slow_streak.saturating_add(1);
            if is_timeout
                || self.slow_streak >= trigger
                || matches!(self.state, HealthState::Probation)
            {
                let shift = self.slow_streak.saturating_sub(1).min(5);
                let dur = (cfg.base_slow_cooldown_ms.saturating_mul(1i64 << shift))
                    .min(cfg.max_cooldown_ms);
                self.state = HealthState::SlowCooldown;
                self.state_until_ms = now_ms.saturating_add(dur);
            }
        }
    }

    pub fn record_backoff(&mut self, reset_at_ms: Option<i64>, model: &str, now_ms: i64, cfg: &HealthConfig) {
        self.failure_streak = self.failure_streak.saturating_add(1);
        let shift = self.failure_streak.saturating_sub(1).min(5);
        let default_dur = (cfg.base_transient_backoff_ms.saturating_mul(1i64 << shift)).min(cfg.max_cooldown_ms);
        let until = reset_at_ms
            .filter(|at| *at > now_ms)
            .unwrap_or_else(|| now_ms.saturating_add(default_dur));
        if !model.is_empty() && reset_at_ms.is_some_and(|at| at > now_ms) {
            // Model-scoped rate limit: keep account open for other models unless already in Probation.
            self.model_cooldowns.insert(model.to_string(), until);
            if matches!(self.state, HealthState::Probation) {
                self.state = HealthState::TempBackoff;
                self.state_until_ms = until.min(now_ms.saturating_add(cfg.max_cooldown_ms));
            }
        } else {
            self.state = HealthState::TempBackoff;
            self.state_until_ms = until;
        }
    }
}

#[derive(Clone, Debug)]
struct FailureSample {
    at_ms: i64,
    node_hash: u64,
}

/// Sliding-window surge detector preventing upstream/proxy outages from mass-disabling accounts.
#[derive(Default)]
pub struct WaveGuard {
    by_scope: Mutex<HashMap<String, VecDeque<FailureSample>>>,
    slow_by_provider: Mutex<HashMap<String, VecDeque<FailureSample>>>,
}

impl WaveGuard {
    pub fn new() -> Self {
        Self::default()
    }

    /// Records a TTFT rescue timeout on `(provider, node_id)` and returns `Some(distinct_accounts)`
    /// if a provider-wide slow wave is currently active.
    pub fn observe_slow_timeout(
        &self,
        provider: &str,
        node_id: &str,
        now_ms: i64,
        cfg: &HealthConfig,
    ) -> Option<usize> {
        let node_hash = fnv1a_64(node_id.as_bytes());
        let mut map = self.slow_by_provider.lock().unwrap_or_else(|e| e.into_inner());
        let cutoff = now_ms.saturating_sub(cfg.slow_wave_window_ms);
        let distinct = record_in_window(
            map.entry(provider.to_string()).or_default(),
            cutoff,
            now_ms,
            node_hash,
        );
        (distinct >= cfg.slow_wave_distinct_accounts_trigger).then_some(distinct)
    }

    pub fn clear_slow_wave(&self, provider: &str) {
        let mut map = self.slow_by_provider.lock().unwrap_or_else(|e| e.into_inner());
        map.remove(provider);
    }

    pub fn is_provider_slow_degraded(&self, provider: &str, now_ms: i64, cfg: &HealthConfig) -> bool {
        let map = self.slow_by_provider.lock().unwrap_or_else(|e| e.into_inner());
        let Some(queue) = map.get(provider) else {
            return false;
        };
        let cutoff = now_ms.saturating_sub(cfg.slow_wave_window_ms);
        let mut seen = Vec::with_capacity(cfg.slow_wave_distinct_accounts_trigger);
        for item in queue.iter().rev() {
            if item.at_ms < cutoff {
                break;
            }
            if !seen.contains(&item.node_hash) {
                seen.push(item.node_hash);
                if seen.len() >= cfg.slow_wave_distinct_accounts_trigger {
                    return true;
                }
            }
        }
        false
    }

    /// Records an error on `(provider, proxy_group, node_id)` and returns `Some(distinct_accounts)`
    /// if a failure wave is currently active.
    pub fn observe_failure(
        &self,
        provider: &str,
        proxy_group: &str,
        node_id: &str,
        now_ms: i64,
        cfg: &HealthConfig,
    ) -> Option<usize> {
        let node_hash = fnv1a_64(node_id.as_bytes());
        let mut map = self.by_scope.lock().unwrap_or_else(|e| e.into_inner());
        let cutoff = now_ms.saturating_sub(cfg.wave_window_ms);

        let provider_key = format!("p:{provider}");
        let distinct_provider = record_in_window(
            map.entry(provider_key).or_default(),
            cutoff,
            now_ms,
            node_hash,
        );
        let distinct_proxy = if !proxy_group.is_empty() {
            let proxy_key = format!("x:{provider}:{proxy_group}");
            record_in_window(map.entry(proxy_key).or_default(), cutoff, now_ms, node_hash)
        } else {
            0
        };
        let peak = distinct_provider.max(distinct_proxy);
        (peak >= cfg.wave_distinct_accounts_trigger).then_some(peak)
    }

    pub fn is_provider_degraded(&self, provider: &str, now_ms: i64, cfg: &HealthConfig) -> bool {
        let map = self.by_scope.lock().unwrap_or_else(|e| e.into_inner());
        if map.is_empty() {
            return false;
        }
        let key = format!("p:{provider}");
        is_scope_degraded(&map, &key, now_ms, cfg)
    }

    pub fn is_proxy_group_degraded(
        &self,
        provider: &str,
        proxy_group: &str,
        now_ms: i64,
        cfg: &HealthConfig,
    ) -> bool {
        if proxy_group.is_empty() {
            return false;
        }
        let map = self.by_scope.lock().unwrap_or_else(|e| e.into_inner());
        if map.is_empty() {
            return false;
        }
        let key = format!("x:{provider}:{proxy_group}");
        is_scope_degraded(&map, &key, now_ms, cfg)
    }
}

fn is_scope_degraded(
    map: &HashMap<String, VecDeque<FailureSample>>,
    key: &str,
    now_ms: i64,
    cfg: &HealthConfig,
) -> bool {
    let Some(queue) = map.get(key) else {
        return false;
    };
    let cutoff = now_ms.saturating_sub(cfg.wave_window_ms);
    let mut seen = Vec::with_capacity(cfg.wave_distinct_accounts_trigger);
    for item in queue.iter().rev() {
        if item.at_ms < cutoff {
            break;
        }
        if !seen.contains(&item.node_hash) {
            seen.push(item.node_hash);
            if seen.len() >= cfg.wave_distinct_accounts_trigger {
                return true;
            }
        }
    }
    false
}

fn record_in_window(
    queue: &mut VecDeque<FailureSample>,
    cutoff: i64,
    now_ms: i64,
    node_hash: u64,
) -> usize {
    while queue.front().is_some_and(|front| front.at_ms < cutoff) {
        queue.pop_front();
    }
    if queue.len() >= 512 {
        queue.pop_front();
    }
    queue.push_back(FailureSample {
        at_ms: now_ms,
        node_hash,
    });
    let mut distinct = Vec::with_capacity(16);
    for sample in queue.iter() {
        if !distinct.contains(&sample.node_hash) {
            distinct.push(sample.node_hash);
        }
    }
    distinct.len()
}

#[inline]
pub(crate) fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}
