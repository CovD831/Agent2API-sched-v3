//! Per-`(provider, model)` channel circuit breaker & soft-demote controller.
//!
//! Operates orthogonally to per-account [`crate::health::NodeHealthRuntime`] and
//! [`crate::health::WaveGuard`]:
//! - **Hard Outage Breaker (`Closed -> Open -> HalfOpen`)**: Trips on multi-account
//!   `5xx`/timeout surges for a specific `(provider, model)` without poisoning unrelated
//!   models on the same provider, uses exponential backoff (`60s -> 120s -> 240s -> 600s`),
//!   and enforces a strict single-flight `HalfOpen` probe lease so stalled channels never
//!   trigger thundering-herd retries on timer expiry.
//! - **Tail-Latency Soft-Demote (`SlowTail` / `SevereSlow`)**: Diverts new sessions across
//!   priority tiers when a `(provider, model)` channel develops high `p90` TTFT or a slow-tail
//!   surge, while preserving existing sticky bindings (`SlowTail`) until dwell + hysteresis
//!   recovery (`p90 <= 12s && slow_15s <= 10%`). Only `SevereSlow` (`p90 >= 35s && slow_15s >= 35%`)
//!   migrates existing sticky sessions when a healthy backup exists.
//! - **Sticky Cache Soft-Demote (`LowCache`)**: Tracks sticky-hit prompt cache ratio for
//!   substantial prompts (`>= 4,000` input tokens) and softly diverts new flows away from a
//!   cache-degraded channel ("止新不断老") without disturbing cold-start statistics.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

use crate::types::ChannelHealthProbeSummary;

const MAX_WINDOW_SAMPLES: usize = 256;
const MAX_CHANNEL_ENTRIES: usize = 512;
const IDLE_PRUNE_MS: i64 = 2 * 60 * 60 * 1_000;

/// Tuning parameters for [`ChannelHealthController`].
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ChannelHealthConfig {
    // ---- Hard outage circuit breaker ----
    pub outage_window_ms: i64,
    pub rapid_outage_window_ms: i64,
    pub outage_min_samples: usize,
    pub outage_fail_pct: f64,
    pub outage_min_distinct_accounts: usize,
    pub rapid_outage_distinct_accounts: usize,
    pub open_base_ms: i64,
    pub open_max_ms: i64,
    pub half_open_probe_lease_ms: i64,
    pub half_open_close_successes: u32,
    pub half_open_fast_ttft_ms: u64,

    // ---- Relaxed probe for the bounded content-block rescue leg ----
    // Scoped to exactly one `(provider, model)` channel (default loomy /
    // deepseek-v4.1-flash, the 81011 rescue leg). That upstream degrades by
    // latency (TTFT ~60s) rather than hard failure, so the generic
    // "2 fast (<25s TTFT) successes" half-open gate can never close and the
    // rescue leg stays open in 600s backoff rounds while probes succeed.
    // For this channel only: any probe success closes the breaker and the
    // open backoff is capped far lower. Every other channel keeps the
    // generic semantics above. Empty provider/model disables the relaxation.
    // Host overrides via AGENT2API_CHANNEL_PROBE_RELAXED_* env (see
    // scheduler_bridge), so retuning needs no code change.
    pub relaxed_probe_provider: String,
    pub relaxed_probe_model: String,
    pub relaxed_probe_open_max_ms: i64,
    pub relaxed_probe_close_successes: u32,
    pub relaxed_probe_fast_ttft_ms: u64,

    // ---- Tail-latency soft-demote ----
    pub ttft_window_ms: i64,
    pub ttft_min_samples: usize,
    pub ttft_slow_threshold_ms: u64,
    pub ttft_p90_demote_ms: u64,
    pub ttft_slow_pct_demote: f64,
    pub ttft_p90_severe_ms: u64,
    pub ttft_slow_pct_severe: f64,
    pub ttft_p90_recover_ms: u64,
    pub ttft_slow_pct_recover: f64,
    pub ttft_demote_dwell_ms: i64,
    pub ttft_ewma_alpha: f64,

    // ---- Sticky cache soft-demote ----
    pub cache_window_ms: i64,
    pub cache_min_prompt_tokens: u64,
    pub cache_min_samples: usize,
    pub cache_min_prompt_sum: u64,
    pub cache_demote_pct: f64,
    pub cache_recover_pct: f64,
    pub cache_sibling_healthy_pct: f64,
    pub cache_sibling_gap_demote_pct: f64,
    pub cache_sibling_gap_recover_pct: f64,
    pub cache_demote_dwell_ms: i64,
}

impl Default for ChannelHealthConfig {
    fn default() -> Self {
        Self {
            outage_window_ms: 60_000,
            rapid_outage_window_ms: 30_000,
            outage_min_samples: 6,
            outage_fail_pct: 60.0,
            outage_min_distinct_accounts: 3,
            rapid_outage_distinct_accounts: 4,
            open_base_ms: 60_000,
            open_max_ms: 600_000,
            half_open_probe_lease_ms: 45_000,
            half_open_close_successes: 2,
            half_open_fast_ttft_ms: 25_000,

            relaxed_probe_provider: "loomy".to_string(),
            relaxed_probe_model: "deepseek-v4.1-flash".to_string(),
            // 90s: base backoff stays 60s, then caps at 90s instead of
            // doubling to 600s. Single-flight probing means at most one
            // probe per ~90s against a degraded upstream (no hammering),
            // while recovery is detected within ~2-3 minutes.
            relaxed_probe_open_max_ms: 90_000,
            relaxed_probe_close_successes: 1,
            // u64::MAX = probe success closes regardless of TTFT.
            relaxed_probe_fast_ttft_ms: u64::MAX,

            ttft_window_ms: 180_000,
            ttft_min_samples: 8,
            ttft_slow_threshold_ms: 15_000,
            ttft_p90_demote_ms: 20_000,
            ttft_slow_pct_demote: 25.0,
            ttft_p90_severe_ms: 35_000,
            ttft_slow_pct_severe: 35.0,
            ttft_p90_recover_ms: 12_000,
            ttft_slow_pct_recover: 10.0,
            ttft_demote_dwell_ms: 300_000,
            ttft_ewma_alpha: 0.25,

            cache_window_ms: 600_000,
            cache_min_prompt_tokens: 4_000,
            cache_min_samples: 15,
            cache_min_prompt_sum: 100_000,
            cache_demote_pct: 70.0,
            cache_recover_pct: 80.0,
            cache_sibling_healthy_pct: 85.0,
            cache_sibling_gap_demote_pct: 15.0,
            cache_sibling_gap_recover_pct: 5.0,
            cache_demote_dwell_ms: 600_000,
        }
    }
}

/// Reason a `(provider, model)` channel was softly demoted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DemoteReason {
    SlowTail,
    LowCache,
}

/// Routing disposition of a `(provider, model)` channel during scheduling.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChannelDisposition {
    /// Normal tier-based routing and sticky affinity apply.
    Healthy,
    /// Softly demoted for new flows across tiers; existing sticky sessions are preserved ("止新不断老").
    SoftDemoted(DemoteReason),
    /// Severe tail latency (`p90 >= 35s && slow_15s >= 35%`); diverts new flows and permits sticky migration
    /// if a non-open, non-severe backup provider exists.
    SevereSlow,
    /// `Open` cooldown expired and no HalfOpen probe is currently in-flight; caller may claim 1 single probe.
    HalfOpenProbeCandidate,
    /// Breaker is open or a single HalfOpen probe is already in-flight.
    Open,
}

/// Advisory event emitted when a channel changes state (used for structured logging).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChannelTransition {
    pub provider: String,
    pub model: String,
    pub from_state: String,
    pub to_state: String,
    pub reason: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CircuitState {
    Closed,
    Open {
        until_ms: i64,
    },
    HalfOpen {
        probe_inflight_until_ms: i64,
        consecutive_fast_successes: u32,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SlowDemoteLevel {
    None,
    SlowTail,
    SevereSlow,
}

#[derive(Clone, Debug)]
struct OutcomeSample {
    ts_ms: i64,
    ok: bool,
    node_id: String,
}

#[derive(Clone, Copy, Debug)]
struct TtftSample {
    ts_ms: i64,
    ttft_ms: u64,
}

#[derive(Clone, Copy, Debug)]
struct CacheSample {
    ts_ms: i64,
    prompt_tokens: u64,
    cached_tokens: u64,
}

#[derive(Debug)]
struct ChannelEntry {
    circuit: CircuitState,
    trip_streak: u32,
    last_reason: String,
    last_activity_ms: i64,

    outcomes: VecDeque<OutcomeSample>,
    ttft_samples: VecDeque<TtftSample>,
    ewma_ttft_ms: f64,
    slow_level: SlowDemoteLevel,
    slow_demote_until_ms: i64,

    cache_samples: VecDeque<CacheSample>,
    ever_observed_cached: bool,
    cache_abs_demoted: bool,
    cache_abs_demote_until_ms: i64,
    cache_rel_demoted: bool,
    cache_rel_demote_until_ms: i64,
}

impl Default for ChannelEntry {
    fn default() -> Self {
        Self {
            circuit: CircuitState::Closed,
            trip_streak: 0,
            last_reason: String::new(),
            last_activity_ms: 0,
            outcomes: VecDeque::new(),
            ttft_samples: VecDeque::new(),
            ewma_ttft_ms: 0.0,
            slow_level: SlowDemoteLevel::None,
            slow_demote_until_ms: 0,
            cache_samples: VecDeque::new(),
            ever_observed_cached: false,
            cache_abs_demoted: false,
            cache_abs_demote_until_ms: 0,
            cache_rel_demoted: false,
            cache_rel_demote_until_ms: 0,
        }
    }
}

impl ChannelEntry {
    fn prune(&mut self, now_ms: i64, cfg: &ChannelHealthConfig) {
        prune_deque(&mut self.outcomes, |s| {
            now_ms.saturating_sub(s.ts_ms) > cfg.outage_window_ms
        });
        prune_deque(&mut self.ttft_samples, |s| {
            now_ms.saturating_sub(s.ts_ms) > cfg.ttft_window_ms
        });
        prune_deque(&mut self.cache_samples, |s| {
            now_ms.saturating_sub(s.ts_ms) > cfg.cache_window_ms
        });
    }

    fn push_outcome(&mut self, ts_ms: i64, ok: bool, node_id: &str, cfg: &ChannelHealthConfig) {
        self.prune(ts_ms, cfg);
        if self.outcomes.len() >= MAX_WINDOW_SAMPLES {
            self.outcomes.pop_front();
        }
        self.outcomes.push_back(OutcomeSample {
            ts_ms,
            ok,
            node_id: node_id.to_string(),
        });
        self.last_activity_ms = self.last_activity_ms.max(ts_ms);
    }

    fn push_ttft(&mut self, ts_ms: i64, ttft_ms: u64, cfg: &ChannelHealthConfig) {
        if ttft_ms == 0 {
            return;
        }
        let alpha = cfg.ttft_ewma_alpha.clamp(0.01, 1.0);
        let sample = ttft_ms as f64;
        self.ewma_ttft_ms = if self.ewma_ttft_ms <= 0.0 {
            sample
        } else {
            (1.0 - alpha) * self.ewma_ttft_ms + alpha * sample
        };
        if self.ttft_samples.len() >= MAX_WINDOW_SAMPLES {
            self.ttft_samples.pop_front();
        }
        self.ttft_samples.push_back(TtftSample { ts_ms, ttft_ms });
        self.last_activity_ms = self.last_activity_ms.max(ts_ms);
    }

    fn push_cache(
        &mut self,
        ts_ms: i64,
        prompt_tokens: u64,
        cached_tokens: u64,
        cfg: &ChannelHealthConfig,
    ) {
        if prompt_tokens < cfg.cache_min_prompt_tokens {
            return;
        }
        if self.cache_samples.len() >= MAX_WINDOW_SAMPLES {
            self.cache_samples.pop_front();
        }
        self.cache_samples.push_back(CacheSample {
            ts_ms,
            prompt_tokens,
            cached_tokens: cached_tokens.min(prompt_tokens),
        });
        self.last_activity_ms = self.last_activity_ms.max(ts_ms);
    }

    fn outage_stats(
        &self,
        now_ms: i64,
        cfg: &ChannelHealthConfig,
    ) -> (usize, f64, usize, usize, f64, usize) {
        let mut total_60s = 0usize;
        let mut failed_60s = 0usize;
        let mut total_30s = 0usize;
        let mut failed_30s = 0usize;
        let mut distinct_60s: HashSet<&str> = HashSet::new();
        let mut distinct_30s: HashSet<&str> = HashSet::new();
        for s in &self.outcomes {
            let age = now_ms.saturating_sub(s.ts_ms);
            if age <= cfg.outage_window_ms {
                total_60s += 1;
                if !s.ok {
                    failed_60s += 1;
                    distinct_60s.insert(s.node_id.as_str());
                }
                if age <= cfg.rapid_outage_window_ms {
                    total_30s += 1;
                    if !s.ok {
                        failed_30s += 1;
                        distinct_30s.insert(s.node_id.as_str());
                    }
                }
            }
        }
        let fail_pct_60s = if total_60s > 0 {
            (failed_60s as f64) * 100.0 / (total_60s as f64)
        } else {
            0.0
        };
        let fail_pct_30s = if total_30s > 0 {
            (failed_30s as f64) * 100.0 / (total_30s as f64)
        } else {
            0.0
        };
        (
            total_60s,
            fail_pct_60s,
            distinct_60s.len(),
            total_30s,
            fail_pct_30s,
            distinct_30s.len(),
        )
    }

    fn ttft_stats(&self, cfg: &ChannelHealthConfig) -> (usize, u64, f64) {
        let n = self.ttft_samples.len();
        if n == 0 {
            return (0, 0, 0.0);
        }
        let mut vals: Vec<u64> = Vec::with_capacity(n);
        let mut slow_cnt = 0usize;
        for s in &self.ttft_samples {
            vals.push(s.ttft_ms);
            if s.ttft_ms >= cfg.ttft_slow_threshold_ms {
                slow_cnt += 1;
            }
        }
        vals.sort_unstable();
        let idx = ((n * 90 + 99) / 100).saturating_sub(1).min(n - 1);
        let p90 = vals[idx];
        let slow_pct = (slow_cnt as f64) * 100.0 / (n as f64);
        (n, p90, slow_pct)
    }

    fn cache_stats(&self) -> (usize, u64, f64) {
        let n = self.cache_samples.len();
        if n == 0 {
            return (0, 0, 0.0);
        }
        let mut sum_prompt = 0u64;
        let mut sum_cached = 0u64;
        for s in &self.cache_samples {
            sum_prompt = sum_prompt.saturating_add(s.prompt_tokens);
            sum_cached = sum_cached.saturating_add(s.cached_tokens);
        }
        let pct = if sum_prompt > 0 {
            (sum_cached as f64) * 100.0 / (sum_prompt as f64)
        } else {
            0.0
        };
        (n, sum_prompt, pct)
    }

    fn current_state_label(&self, now_ms: i64) -> (&'static str, i64, i64) {
        match self.circuit {
            CircuitState::Open { until_ms } => {
                if now_ms < until_ms {
                    ("open", until_ms, 0)
                } else {
                    ("half_open", until_ms, 0)
                }
            }
            CircuitState::HalfOpen {
                probe_inflight_until_ms,
                ..
            } => ("half_open", probe_inflight_until_ms, 0),
            CircuitState::Closed => match self.slow_level {
                SlowDemoteLevel::SevereSlow => ("severe_slow", 0, self.slow_demote_until_ms),
                SlowDemoteLevel::SlowTail => ("soft_demoted_slow", 0, self.slow_demote_until_ms),
                SlowDemoteLevel::None => {
                    if self.cache_abs_demoted || self.cache_rel_demoted {
                        let demote_until =
                            self.cache_abs_demote_until_ms.max(self.cache_rel_demote_until_ms);
                        ("soft_demoted_cache", 0, demote_until)
                    } else {
                        ("healthy", 0, 0)
                    }
                }
            },
        }
    }

    fn refresh_idle_slow_and_cache(&mut self, now_ms: i64) {
        if !matches!(self.slow_level, SlowDemoteLevel::None)
            && now_ms >= self.slow_demote_until_ms
            && self.ttft_samples.len() < 4
        {
            self.slow_level = SlowDemoteLevel::None;
            self.slow_demote_until_ms = 0;
        }
        if self.cache_abs_demoted
            && now_ms >= self.cache_abs_demote_until_ms
            && self.cache_samples.len() < 8
        {
            self.cache_abs_demoted = false;
            self.cache_abs_demote_until_ms = 0;
        }
        if self.cache_rel_demoted
            && now_ms >= self.cache_rel_demote_until_ms
            && self.cache_samples.len() < 8
        {
            self.cache_rel_demoted = false;
            self.cache_rel_demote_until_ms = 0;
        }
    }

    fn open_backoff_ms(&self, streak: u32, cfg: &ChannelHealthConfig, relaxed: bool) -> i64 {
        let shift = streak.saturating_sub(1).min(10);
        let base = cfg.open_base_ms.max(1_000);
        let cap = if relaxed {
            cfg.relaxed_probe_open_max_ms
        } else {
            cfg.open_max_ms
        };
        let max_ms = cap.max(base);
        base.saturating_mul(1_i64 << shift).min(max_ms)
    }
}

fn prune_deque<T, F>(deque: &mut VecDeque<T>, mut is_expired: F)
where
    F: FnMut(&T) -> bool,
{
    while deque.front().is_some_and(&mut is_expired) {
        deque.pop_front();
    }
}

/// True only for the single configured rescue-leg channel. `provider`/`model`
/// here are the normalized map key (model already lowercased).
fn is_relaxed_probe_channel(cfg: &ChannelHealthConfig, provider: &str, model: &str) -> bool {
    let p = cfg.relaxed_probe_provider.trim();
    let m = cfg.relaxed_probe_model.trim();
    !p.is_empty()
        && !m.is_empty()
        && provider.eq_ignore_ascii_case(p)
        && model.eq_ignore_ascii_case(m)
}

fn normalize_key(provider: &str, model: &str) -> Option<(String, String)> {
    let p = provider.trim();
    let m = model.trim().to_ascii_lowercase();
    if p.is_empty() || m.is_empty() {
        return None;
    }
    Some((p.to_string(), m))
}

fn evict_if_full(map: &mut HashMap<(String, String), ChannelEntry>, now_ms: i64) {
    if map.len() < MAX_CHANNEL_ENTRIES {
        return;
    }
    map.retain(|_, v| now_ms.saturating_sub(v.last_activity_ms) <= IDLE_PRUNE_MS);
    if map.len() >= MAX_CHANNEL_ENTRIES {
        if let Some(oldest_key) = map
            .iter()
            .min_by_key(|(_, v)| v.last_activity_ms)
            .map(|(k, _)| k.clone())
        {
            map.remove(&oldest_key);
        }
    }
}

#[derive(Default)]
struct ChannelHealthState {
    channels: HashMap<(String, String), ChannelEntry>,
    /// Providers that have reported `cached_tokens > 0` at least once on any model.
    /// Prevents permanent false-positive `LowCache` demotion on providers that never emit
    /// cache-read telemetry in their upstream usage payload.
    cache_telemetry_providers: HashSet<String>,
}

/// Thread-safe controller maintaining per-`(provider, model)` health, tail latency, and sticky cache.
pub struct ChannelHealthController {
    config: Mutex<ChannelHealthConfig>,
    state: Mutex<ChannelHealthState>,
}

impl Default for ChannelHealthController {
    fn default() -> Self {
        Self::new(ChannelHealthConfig::default())
    }
}

impl ChannelHealthController {
    pub fn new(config: ChannelHealthConfig) -> Self {
        Self {
            config: Mutex::new(config),
            state: Mutex::new(ChannelHealthState::default()),
        }
    }

    pub fn update_config(&self, config: ChannelHealthConfig) {
        *self.config.lock().unwrap_or_else(|e| e.into_inner()) = config;
    }

    /// Evaluates routing dispositions across `allowed_providers` for `model` at `now_ms`.
    pub fn evaluate_providers(
        &self,
        allowed_providers: &[&str],
        model: &str,
        now_ms: i64,
    ) -> HashMap<String, ChannelDisposition> {
        let mut out = HashMap::with_capacity(allowed_providers.len());
        let model_norm = model.trim().to_ascii_lowercase();
        if model_norm.is_empty() {
            for &p in allowed_providers {
                out.insert(p.to_string(), ChannelDisposition::Healthy);
            }
            return out;
        }
        let cfg = self.config.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let ChannelHealthState {
            channels: ref mut map,
            cache_telemetry_providers: ref telemetry_provs,
        } = *state;

        #[derive(Clone, Copy)]
        struct CacheEval {
            eligible: bool,
            cache_capable: bool,
            samples: usize,
            sum_prompt: u64,
            pct: f64,
            is_healthy_for_sibling: bool,
        }

        let mut cache_evals: HashMap<&str, CacheEval> =
            HashMap::with_capacity(allowed_providers.len());
        let mut base_disps: HashMap<&str, Option<ChannelDisposition>> =
            HashMap::with_capacity(allowed_providers.len());
        let mut best_sibling_pct = 0.0f64;

        for &prov in allowed_providers {
            if prov.is_empty() {
                continue;
            }
            let key = (prov.to_string(), model_norm.clone());
            let Some(entry) = map.get_mut(&key) else {
                base_disps.insert(prov, Some(ChannelDisposition::Healthy));
                cache_evals.insert(
                    prov,
                    CacheEval {
                        eligible: false,
                        cache_capable: false,
                        samples: 0,
                        sum_prompt: 0,
                        pct: 0.0,
                        is_healthy_for_sibling: false,
                    },
                );
                continue;
            };
            entry.prune(now_ms, &cfg);
            entry.refresh_idle_slow_and_cache(now_ms);

            let (samples, sum_prompt, pct) = entry.cache_stats();
            let cache_capable =
                entry.ever_observed_cached || telemetry_provs.contains(prov);
            let breaker_closed = matches!(entry.circuit, CircuitState::Closed);
            let is_healthy_sibling = breaker_closed
                && cache_capable
                && !matches!(entry.slow_level, SlowDemoteLevel::SevereSlow)
                && samples >= cfg.cache_min_samples
                && sum_prompt >= cfg.cache_min_prompt_sum
                && pct >= cfg.cache_sibling_healthy_pct;
            if is_healthy_sibling && pct > best_sibling_pct {
                best_sibling_pct = pct;
            }
            cache_evals.insert(
                prov,
                CacheEval {
                    eligible: breaker_closed,
                    cache_capable,
                    samples,
                    sum_prompt,
                    pct,
                    is_healthy_for_sibling: is_healthy_sibling,
                },
            );

            let fixed = match entry.circuit {
                CircuitState::Open { until_ms } => {
                    if now_ms < until_ms {
                        Some(ChannelDisposition::Open)
                    } else {
                        Some(ChannelDisposition::HalfOpenProbeCandidate)
                    }
                }
                CircuitState::HalfOpen {
                    probe_inflight_until_ms,
                    ..
                } => {
                    if now_ms < probe_inflight_until_ms {
                        Some(ChannelDisposition::Open)
                    } else {
                        Some(ChannelDisposition::HalfOpenProbeCandidate)
                    }
                }
                CircuitState::Closed => match entry.slow_level {
                    SlowDemoteLevel::SevereSlow => Some(ChannelDisposition::SevereSlow),
                    SlowDemoteLevel::SlowTail => {
                        Some(ChannelDisposition::SoftDemoted(DemoteReason::SlowTail))
                    }
                    SlowDemoteLevel::None => None,
                },
            };
            base_disps.insert(prov, fixed);
        }

        for &prov in allowed_providers {
            if let Some(Some(disp)) = base_disps.get(prov) {
                out.insert(prov.to_string(), *disp);
                continue;
            }
            let Some(ce) = cache_evals.get(prov) else {
                out.insert(prov.to_string(), ChannelDisposition::Healthy);
                continue;
            };
            if !ce.eligible || !ce.cache_capable {
                out.insert(prov.to_string(), ChannelDisposition::Healthy);
                continue;
            }

            let key = (prov.to_string(), model_norm.clone());
            let mut disp = ChannelDisposition::Healthy;
            if let Some(entry) = map.get_mut(&key) {
                let enough_data =
                    ce.samples >= cfg.cache_min_samples && ce.sum_prompt >= cfg.cache_min_prompt_sum;
                let has_qualifying_sibling =
                    best_sibling_pct >= cfg.cache_sibling_healthy_pct && !ce.is_healthy_for_sibling;
                let rel_trigger = has_qualifying_sibling
                    && enough_data
                    && (best_sibling_pct - ce.pct) >= cfg.cache_sibling_gap_demote_pct;
                if rel_trigger {
                    entry.cache_rel_demoted = true;
                    entry.cache_rel_demote_until_ms = entry
                        .cache_rel_demote_until_ms
                        .max(now_ms.saturating_add(cfg.cache_demote_dwell_ms));
                    if entry.last_reason.is_empty() {
                        entry.last_reason = format!(
                            "sticky_cache_lag={:.1}%_vs_{:.1}%",
                            ce.pct, best_sibling_pct
                        );
                    }
                } else if entry.cache_rel_demoted && now_ms >= entry.cache_rel_demote_until_ms {
                    let recovered = ce.samples < 8
                        || !has_qualifying_sibling
                        || (best_sibling_pct - ce.pct) <= cfg.cache_sibling_gap_recover_pct;
                    if recovered {
                        entry.cache_rel_demoted = false;
                        entry.cache_rel_demote_until_ms = 0;
                    }
                }

                if entry.cache_abs_demoted || entry.cache_rel_demoted {
                    disp = ChannelDisposition::SoftDemoted(DemoteReason::LowCache);
                }
            }
            out.insert(prov.to_string(), disp);
        }

        out
    }

    /// Atomically claims the single in-flight probe slot when transitioning from expired `Open` or idle `HalfOpen`.
    pub fn try_claim_half_open_probe(&self, provider: &str, model: &str, now_ms: i64) -> bool {
        let Some(key) = normalize_key(provider, model) else {
            return false;
        };
        let cfg = self.config.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = state.channels.get_mut(&key) else {
            return false;
        };
        let lease_until = now_ms.saturating_add(cfg.half_open_probe_lease_ms.max(5_000));
        match entry.circuit {
            CircuitState::Open { until_ms } if now_ms >= until_ms => {
                entry.circuit = CircuitState::HalfOpen {
                    probe_inflight_until_ms: lease_until,
                    consecutive_fast_successes: 0,
                };
                entry.last_activity_ms = entry.last_activity_ms.max(now_ms);
                true
            }
            CircuitState::HalfOpen {
                ref mut probe_inflight_until_ms,
                ..
            } if now_ms >= *probe_inflight_until_ms => {
                *probe_inflight_until_ms = lease_until;
                entry.last_activity_ms = entry.last_activity_ms.max(now_ms);
                true
            }
            _ => false,
        }
    }

    /// Releases a claimed HalfOpen probe if slot concurrency acquisition failed before dispatch.
    pub fn release_half_open_probe(&self, provider: &str, model: &str) {
        let Some(key) = normalize_key(provider, model) else {
            return;
        };
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = state.channels.get_mut(&key) {
            if let CircuitState::HalfOpen {
                ref mut probe_inflight_until_ms,
                ..
            } = entry.circuit
            {
                *probe_inflight_until_ms = 0;
            }
        }
    }

    /// Returns true if `(provider, model)` currently has an `Open` or `HalfOpen` outage breaker active.
    pub fn is_open_or_half_open(&self, provider: &str, model: &str, now_ms: i64) -> bool {
        let Some(key) = normalize_key(provider, model) else {
            return false;
        };
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = state.channels.get(&key) else {
            return false;
        };
        match entry.circuit {
            CircuitState::Closed => false,
            CircuitState::Open { .. } | CircuitState::HalfOpen { .. } => {
                let _ = now_ms;
                true
            }
        }
    }

    /// Returns per-`(provider, model)` EWMA TTFT in ms, if any samples were observed.
    pub fn model_ewma_ttft(&self, provider: &str, model: &str) -> Option<f64> {
        let key = normalize_key(provider, model)?;
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state
            .channels
            .get(&key)
            .map(|e| e.ewma_ttft_ms)
            .filter(|&ms| ms > 0.0 && ms.is_finite())
    }

    /// Returns `(trip_streak, fail_pct_60s)` for `(provider, model)` so last-resort fallback prefers
    /// lightly-tripped channels over persistently dead Tier-0 channels.
    pub fn outage_severity(&self, provider: &str, model: &str, now_ms: i64) -> (u32, f64) {
        let Some(key) = normalize_key(provider, model) else {
            return (0, 0.0);
        };
        let cfg = self.config.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = state.channels.get(&key) else {
            return (0, 0.0);
        };
        let (_, fail_pct_60s, _, _, _, _) = entry.outage_stats(now_ms, &cfg);
        (entry.trip_streak, fail_pct_60s)
    }

    /// Records an upstream outage failure (TTFT timeout, 502/503/504/52x-530, or network/proxy failure)
    /// for `(provider, model)` and trips/re-opens the circuit breaker if thresholds are met.
    pub fn record_outage_failure(
        &self,
        provider: &str,
        model: &str,
        node_id: &str,
        now_ms: i64,
    ) -> Option<ChannelTransition> {
        let key = normalize_key(provider, model)?;
        let cfg = self.config.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !state.channels.contains_key(&key) {
            evict_if_full(&mut state.channels, now_ms);
        }
        let entry = state.channels.entry(key.clone()).or_default();
        entry.push_outcome(now_ms, false, node_id, &cfg);
        let relaxed = is_relaxed_probe_channel(&cfg, &key.0, &key.1);

        match entry.circuit {
            CircuitState::HalfOpen { .. } => {
                entry.trip_streak = entry.trip_streak.saturating_add(1).min(10);
                let backoff = entry.open_backoff_ms(entry.trip_streak, &cfg, relaxed);
                entry.circuit = CircuitState::Open {
                    until_ms: now_ms.saturating_add(backoff),
                };
                entry.last_reason = "half_open_probe_failed".to_string();
                Some(ChannelTransition {
                    provider: key.0,
                    model: key.1,
                    from_state: "half_open".to_string(),
                    to_state: "open".to_string(),
                    reason: format!("probe_failed_backoff_{}s", backoff / 1_000),
                })
            }
            CircuitState::Open { until_ms } if now_ms >= until_ms => {
                entry.trip_streak = entry.trip_streak.saturating_add(1).min(10);
                let backoff = entry.open_backoff_ms(entry.trip_streak, &cfg, relaxed);
                entry.circuit = CircuitState::Open {
                    until_ms: now_ms.saturating_add(backoff),
                };
                entry.last_reason = "half_open_probe_failed".to_string();
                Some(ChannelTransition {
                    provider: key.0,
                    model: key.1,
                    from_state: "half_open".to_string(),
                    to_state: "open".to_string(),
                    reason: format!("probe_failed_backoff_{}s", backoff / 1_000),
                })
            }
            CircuitState::Closed => {
                let (total_60s, fail_pct_60s, distinct_60s, total_30s, fail_pct_30s, distinct_30s) =
                    entry.outage_stats(now_ms, &cfg);
                let hit_pct = total_60s >= cfg.outage_min_samples
                    && fail_pct_60s >= cfg.outage_fail_pct
                    && distinct_60s >= cfg.outage_min_distinct_accounts;
                let hit_rapid = distinct_30s >= cfg.rapid_outage_distinct_accounts
                    && total_30s >= cfg.rapid_outage_distinct_accounts
                    && fail_pct_30s >= 50.0;
                if hit_pct || hit_rapid {
                    entry.trip_streak = entry.trip_streak.saturating_add(1).min(10);
                    let backoff = entry.open_backoff_ms(entry.trip_streak, &cfg, relaxed);
                    entry.circuit = CircuitState::Open {
                        until_ms: now_ms.saturating_add(backoff),
                    };
                    let reason = if hit_rapid && !hit_pct {
                        format!(
                            "rapid_outage_{fail_pct_30s:.0}%_n{total_30s}_{distinct_30s}accts_30s_backoff_{}s",
                            backoff / 1_000
                        )
                    } else {
                        format!(
                            "outage_{fail_pct_60s:.0}%_n{total_60s}_{distinct_60s}accts_backoff_{}s",
                            backoff / 1_000
                        )
                    };
                    entry.last_reason = reason.clone();
                    return Some(ChannelTransition {
                        provider: key.0,
                        model: key.1,
                        from_state: "closed".to_string(),
                        to_state: "open".to_string(),
                        reason,
                    });
                }
                None
            }
            CircuitState::Open { .. } => None,
        }
    }

    /// Records a completed attempt's TTFT and sticky-hit prompt cache ratio, advancing
    /// `HalfOpen -> Closed` recovery as well as `SlowTail` / `SevereSlow` / `LowCache` hysteresis.
    #[allow(clippy::too_many_arguments)]
    pub fn record_success(
        &self,
        provider: &str,
        model: &str,
        node_id: &str,
        ttft_ms: Option<u64>,
        prompt_tokens: u64,
        cached_tokens: u64,
        was_sticky_hit: bool,
        now_ms: i64,
    ) -> Option<ChannelTransition> {
        let key = normalize_key(provider, model)?;
        let cfg = self.config.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if cached_tokens > 0 {
            state.cache_telemetry_providers.insert(key.0.clone());
        }
        let provider_cache_capable = state.cache_telemetry_providers.contains(&key.0);
        if !state.channels.contains_key(&key) {
            evict_if_full(&mut state.channels, now_ms);
        }
        let entry = state.channels.entry(key.clone()).or_default();
        if cached_tokens > 0 {
            entry.ever_observed_cached = true;
        }
        let cache_capable = entry.ever_observed_cached || provider_cache_capable;
        entry.push_outcome(now_ms, true, node_id, &cfg);
        if let Some(ms) = ttft_ms.filter(|&v| v > 0) {
            entry.push_ttft(now_ms, ms, &cfg);
        }
        if was_sticky_hit && cache_capable {
            entry.push_cache(now_ms, prompt_tokens, cached_tokens, &cfg);
        }

        // 1. Promote expired Open -> HalfOpen, then advance HalfOpen probe state machine.
        if let CircuitState::Open { until_ms } = entry.circuit {
            if now_ms >= until_ms {
                entry.circuit = CircuitState::HalfOpen {
                    probe_inflight_until_ms: 0,
                    consecutive_fast_successes: 0,
                };
            }
        }
        let relaxed = is_relaxed_probe_channel(&cfg, &key.0, &key.1);
        let mut breaker_transition: Option<ChannelTransition> = None;
        match entry.circuit {
            CircuitState::HalfOpen {
                ref mut probe_inflight_until_ms,
                ref mut consecutive_fast_successes,
            } => {
                *probe_inflight_until_ms = 0;
                let fast_ttft_ms = if relaxed {
                    cfg.relaxed_probe_fast_ttft_ms
                } else {
                    cfg.half_open_fast_ttft_ms
                };
                let close_successes = if relaxed {
                    cfg.relaxed_probe_close_successes
                } else {
                    cfg.half_open_close_successes
                };
                let is_fast = ttft_ms.is_none_or(|ms| ms < fast_ttft_ms);
                if is_fast {
                    *consecutive_fast_successes = consecutive_fast_successes.saturating_add(1);
                    if *consecutive_fast_successes >= close_successes.max(1) {
                        entry.circuit = CircuitState::Closed;
                        entry.trip_streak = 0;
                        entry.outcomes.clear();
                        entry.last_reason = "half_open_recovered".to_string();
                        breaker_transition = Some(ChannelTransition {
                            provider: key.0.clone(),
                            model: key.1.clone(),
                            from_state: "half_open".to_string(),
                            to_state: "closed".to_string(),
                            reason: "half_open_recovered".to_string(),
                        });
                    }
                } else {
                    entry.trip_streak = entry.trip_streak.saturating_add(1).min(10);
                    let backoff = entry.open_backoff_ms(entry.trip_streak, &cfg, relaxed);
                    let slow_ms = ttft_ms.unwrap_or(0);
                    entry.circuit = CircuitState::Open {
                        until_ms: now_ms.saturating_add(backoff),
                    };
                    let reason = format!(
                        "half_open_probe_slow_{slow_ms}ms_backoff_{}s",
                        backoff / 1_000
                    );
                    entry.last_reason = reason.clone();
                    return Some(ChannelTransition {
                        provider: key.0,
                        model: key.1,
                        from_state: "half_open".to_string(),
                        to_state: "open".to_string(),
                        reason,
                    });
                }
            }
            CircuitState::Open { .. } | CircuitState::Closed => {}
        }

        // 2. Evaluate SlowTail / SevereSlow hysteresis.
        let prev_slow = entry.slow_level;
        let sample_is_slow = ttft_ms.is_some_and(|ms| ms >= cfg.ttft_slow_threshold_ms);
        let (ttft_n, p90_ms, slow_pct) = entry.ttft_stats(&cfg);
        if ttft_n >= cfg.ttft_min_samples {
            if p90_ms >= cfg.ttft_p90_severe_ms && slow_pct >= cfg.ttft_slow_pct_severe {
                entry.slow_level = SlowDemoteLevel::SevereSlow;
                if prev_slow != SlowDemoteLevel::SevereSlow || sample_is_slow {
                    entry.slow_demote_until_ms = entry
                        .slow_demote_until_ms
                        .max(now_ms.saturating_add(cfg.ttft_demote_dwell_ms));
                }
            } else if p90_ms >= cfg.ttft_p90_demote_ms || slow_pct >= cfg.ttft_slow_pct_demote {
                if !matches!(entry.slow_level, SlowDemoteLevel::SevereSlow)
                    || now_ms >= entry.slow_demote_until_ms
                {
                    entry.slow_level = SlowDemoteLevel::SlowTail;
                }
                if prev_slow == SlowDemoteLevel::None || sample_is_slow {
                    entry.slow_demote_until_ms = entry
                        .slow_demote_until_ms
                        .max(now_ms.saturating_add(cfg.ttft_demote_dwell_ms));
                }
            } else if !matches!(entry.slow_level, SlowDemoteLevel::None)
                && now_ms >= entry.slow_demote_until_ms
                && p90_ms <= cfg.ttft_p90_recover_ms
                && slow_pct <= cfg.ttft_slow_pct_recover
            {
                entry.slow_level = SlowDemoteLevel::None;
                entry.slow_demote_until_ms = 0;
            }
        } else if !matches!(entry.slow_level, SlowDemoteLevel::None)
            && now_ms >= entry.slow_demote_until_ms
            && ttft_n < 4
        {
            entry.slow_level = SlowDemoteLevel::None;
            entry.slow_demote_until_ms = 0;
        }

        let slow_transition = if entry.slow_level != prev_slow {
            let label = |lvl: SlowDemoteLevel| match lvl {
                SlowDemoteLevel::None => "healthy",
                SlowDemoteLevel::SlowTail => "soft_demoted_slow",
                SlowDemoteLevel::SevereSlow => "severe_slow",
            };
            let reason = if matches!(entry.slow_level, SlowDemoteLevel::None) {
                format!("ttft_recovered_p90_{p90_ms}ms_slow_{slow_pct:.1}%")
            } else {
                format!("ttft_p90_{p90_ms}ms_slow15s_{slow_pct:.1}%_n{ttft_n}")
            };
            entry.last_reason = reason.clone();
            Some(ChannelTransition {
                provider: key.0.clone(),
                model: key.1.clone(),
                from_state: label(prev_slow).to_string(),
                to_state: label(entry.slow_level).to_string(),
                reason,
            })
        } else {
            None
        };

        // 3. Evaluate absolute sticky-cache hysteresis (< 70% triggers LowCache, >= 80% recovers).
        // Only armed when the provider has actually reported `cached_tokens > 0` at least once.
        let prev_abs_cache = entry.cache_abs_demoted;
        let sample_is_low_cache = cache_capable
            && was_sticky_hit
            && prompt_tokens >= cfg.cache_min_prompt_tokens
            && ((cached_tokens.min(prompt_tokens) as f64) * 100.0 / (prompt_tokens as f64))
                < cfg.cache_demote_pct;
        let (cache_n, cache_prompt_sum, cache_pct) = entry.cache_stats();
        if cache_capable
            && cache_n >= cfg.cache_min_samples
            && cache_prompt_sum >= cfg.cache_min_prompt_sum
        {
            if cache_pct < cfg.cache_demote_pct {
                entry.cache_abs_demoted = true;
                if !prev_abs_cache || sample_is_low_cache {
                    entry.cache_abs_demote_until_ms = entry
                        .cache_abs_demote_until_ms
                        .max(now_ms.saturating_add(cfg.cache_demote_dwell_ms));
                }
            } else if entry.cache_abs_demoted
                && now_ms >= entry.cache_abs_demote_until_ms
                && cache_pct >= cfg.cache_recover_pct
            {
                entry.cache_abs_demoted = false;
                entry.cache_abs_demote_until_ms = 0;
            }
        } else if entry.cache_abs_demoted
            && now_ms >= entry.cache_abs_demote_until_ms
            && cache_n < 8
        {
            entry.cache_abs_demoted = false;
            entry.cache_abs_demote_until_ms = 0;
        }

        let cache_transition = if entry.cache_abs_demoted != prev_abs_cache {
            let reason = if entry.cache_abs_demoted {
                format!("sticky_cache_{cache_pct:.1}%_n{cache_n}")
            } else {
                format!("sticky_cache_recovered_{cache_pct:.1}%_n{cache_n}")
            };
            entry.last_reason = reason.clone();
            Some(ChannelTransition {
                provider: key.0,
                model: key.1,
                from_state: if prev_abs_cache {
                    "soft_demoted_cache"
                } else {
                    "healthy"
                }
                .to_string(),
                to_state: if entry.cache_abs_demoted {
                    "soft_demoted_cache"
                } else {
                    "healthy"
                }
                .to_string(),
                reason,
            })
        } else {
            None
        };

        breaker_transition.or(slow_transition).or(cache_transition)
    }

    /// Returns sorted live probe summaries across all tracked `(provider, model)` channels.
    pub fn probe_summaries(&self, now_ms: i64) -> Vec<ChannelHealthProbeSummary> {
        let cfg = self.config.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let ChannelHealthState {
            channels: ref mut map,
            cache_telemetry_providers: ref telemetry_provs,
        } = *state;
        let mut out = Vec::new();
        for ((provider, model), entry) in map.iter_mut() {
            entry.prune(now_ms, &cfg);
            entry.refresh_idle_slow_and_cache(now_ms);
            let (state_label, open_until_ms, demote_until_ms) = entry.current_state_label(now_ms);
            let (outage_n, outage_fail_pct, _, _, _, _) = entry.outage_stats(now_ms, &cfg);
            let (ttft_n, p90_ms, slow_15s_pct) = entry.ttft_stats(&cfg);
            let (cache_n, _, cache_pct) = entry.cache_stats();
            let cache_observed = entry.ever_observed_cached || telemetry_provs.contains(provider);
            if state_label == "healthy" && outage_n == 0 && ttft_n == 0 && cache_n == 0 {
                continue;
            }
            out.push(ChannelHealthProbeSummary {
                provider: provider.clone(),
                model: model.clone(),
                state: state_label.to_string(),
                reason: entry.last_reason.clone(),
                open_until_ms,
                demote_until_ms,
                trip_streak: entry.trip_streak,
                outage_samples_60s: outage_n,
                outage_fail_pct_60s: (outage_fail_pct * 10.0).round() / 10.0,
                ttft_samples_3m: ttft_n,
                p90_ttft_ms: p90_ms,
                ewma_ttft_ms: (entry.ewma_ttft_ms * 10.0).round() / 10.0,
                slow_15s_pct: (slow_15s_pct * 10.0).round() / 10.0,
                sticky_cache_samples_10m: cache_n,
                sticky_cache_pct_10m: (cache_pct * 10.0).round() / 10.0,
                cache_telemetry_observed: cache_observed,
            });
        }
        out.sort_by(|a, b| a.model.cmp(&b.model).then_with(|| a.provider.cmp(&b.provider)));
        out
    }
}

#[cfg(test)]
mod relaxed_probe_tests {
    use super::*;

    fn trip(c: &ChannelHealthController, provider: &str, model: &str, now_ms: i64) {
        let mut transition = None;
        for i in 0..6 {
            if transition.is_none() {
                transition = c.record_outage_failure(provider, model, &format!("node-{i}"), now_ms);
            } else {
                let _ = c.record_outage_failure(provider, model, &format!("node-{i}"), now_ms);
            }
        }
        let t = transition.expect("breaker must trip after 6 distinct outages");
        assert_eq!(t.to_state, "open");
        assert!(c.is_open_or_half_open(provider, model, now_ms));
    }

    #[test]
    fn rescue_leg_slow_probe_success_closes_in_one() {
        let c = ChannelHealthController::default();
        trip(&c, "loomy", "deepseek-v4.1-flash", 0);
        // Past the 60s base backoff; probe succeeds but with 60s TTFT
        // (the live degradation shape). Generic gate would re-open.
        let t = c
            .record_success(
                "loomy",
                "deepseek-v4.1-flash",
                "node-0",
                Some(60_049),
                1_000,
                0,
                false,
                61_000,
            )
            .expect("slow rescue probe success must close the breaker");
        assert_eq!(t.from_state, "half_open");
        assert_eq!(t.to_state, "closed");
        assert!(!c.is_open_or_half_open("loomy", "deepseek-v4.1-flash", 61_000));
    }

    #[test]
    fn non_rescue_channel_slow_probe_success_still_reopens() {
        let c = ChannelHealthController::default();
        trip(&c, "trae", "qwen3.8-flash", 0);
        let t = c
            .record_success("trae", "qwen3.8-flash", "node-0", Some(60_049), 1_000, 0, false, 61_000)
            .expect("slow non-rescue probe must re-open");
        assert_eq!(t.to_state, "open");
        assert!(t.reason.contains("backoff_120s"), "reason={}", t.reason);
        // Same provider, different model is also not relaxed.
        trip(&c, "loomy", "qwen3.8-flash", 0);
        let t = c
            .record_success("loomy", "qwen3.8-flash", "node-0", Some(60_049), 1_000, 0, false, 61_000)
            .expect("loomy non-DS slow probe must re-open");
        assert_eq!(t.to_state, "open");
    }

    #[test]
    fn rescue_leg_backoff_caps_at_90s() {
        let c = ChannelHealthController::default();
        trip(&c, "loomy", "deepseek-v4.1-flash", 0);
        // Probe failures keep doubling the streak; backoff must cap at 90s,
        // never reach the generic 240s/480s/600s rounds.
        let mut now = 61_000;
        for _ in 0..4 {
            let t = c
                .record_outage_failure("loomy", "deepseek-v4.1-flash", "node-x", now)
                .expect("half-open probe failure must re-open");
            assert!(t.reason.contains("backoff_90s"), "reason={}", t.reason);
            now += 91_000;
        }
    }
}
