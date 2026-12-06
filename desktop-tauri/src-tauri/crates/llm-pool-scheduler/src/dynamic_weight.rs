//! Continuous-band dynamic effective-weight controller for intra-tier Smooth WRR.
//!
//! Translates static configured `weight` ($w_{\text{base}}$) into a smooth effective weight:
//!
//! $$w_{\text{eff}}(p) = w_{\text{base}}(p) \times f_{\text{cap}}(p) \times f_{\text{health}}(p)$$
//!
//! Anti-flapping guarantees (Control-Theory Red Line #1):
//! 1. **Time-invariant asymmetric EWMA**: continuous-time $\alpha(\Delta t) = 1 - e^{-\Delta t / \tau}$
//!    with fast attack on rising utilization / shrinking pool availability and slow release on
//!    recovery, so behavior is invariant to QPS.
//! 2. **Idempotent bursts & read-only peeks**: within the same millisecond ($\Delta t = 0$),
//!    EWMA only advances on strictly worsening raw measurements (preventing retries or peeks from
//!    inflating decay).
//! 3. **4-Band Utilization Hysteresis**: `Normal <-> Elevated <-> Congested <-> Saturated` with
//!    asymmetric recovery deadbands (`0.60/0.50`, `0.80/0.72`, `0.95/0.88`).
//! 4. **Asymmetric Slew-Rate Limiting**: fast overload shedding (with instant bypass to `0` when
//!    zero free slots remain), strictly rate-limited upward recovery (`<= +0.10 / sec`).
//! 5. **Self-relative availability scaling**: compares a provider's currently routable slots against
//!    its *own* enabled pool (plateau `1.0` above `75%` availability), preserving operator-configured
//!    ratios across unequal pool sizes while automatically yielding weight when daily caps or
//!    cooldowns shrink one channel's active pool.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::channel_health::{ChannelDisposition, DemoteReason};
use crate::types::ChannelWeightProbeSummary;

/// Fixed precision multiplier applied to `base_weight` before passing to `SwrrTable`,
/// ensuring small configured weights (e.g. `1:1` or `4:1`) retain smooth attenuation fidelity.
pub const SWRR_WEIGHT_SCALE: u32 = 100;

/// Soft reference concurrency capacity assigned per uncapped (`max_concurrent == 0`) node
/// solely for utilization estimation (uncapped nodes never hard-zero `f_cap`).
pub(crate) const UNCAPPED_REF_SLOTS: u32 = 8;

const MAX_WEIGHT_ENTRIES: usize = 512;
const IDLE_PRUNE_MS: i64 = 2 * 60 * 60 * 1_000;

/// Discrete utilization operating band with hysteresis.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UtilBand {
    #[default]
    Normal,
    Elevated,
    Congested,
    Saturated,
}

impl UtilBand {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Elevated => "elevated",
            Self::Congested => "congested",
            Self::Saturated => "saturated",
        }
    }
}

/// Tuning parameters for [`DynamicWeightTable`].
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct DynamicWeightConfig {
    /// Time constant (ms) for rising utilization EWMA attack (fast response to surges).
    pub util_ewma_up_ms: f64,
    /// Time constant (ms) for falling utilization EWMA release (slow recovery against flapping).
    pub util_ewma_down_ms: f64,
    /// Minimum burst EWMA step when instantaneous utilization strictly rises at `dt == 0`.
    pub util_burst_alpha: f64,
    /// Time constant (ms) for falling pool availability EWMA attack.
    pub avail_ewma_down_ms: f64,
    /// Time constant (ms) for rising pool availability EWMA release.
    pub avail_ewma_up_ms: f64,
    /// Minimum burst EWMA step when pool availability strictly drops at `dt == 0`.
    pub avail_burst_alpha: f64,

    // ---- 4-band utilization hysteresis thresholds ----
    pub util_elevated_enter: f64,
    pub util_elevated_exit: f64,
    pub util_congested_enter: f64,
    pub util_congested_exit: f64,
    pub util_saturated_enter: f64,
    pub util_saturated_exit: f64,

    // ---- Self-relative availability band ----
    /// Fraction of a provider's own enabled capacity at/above which `f_avail = 1.0`.
    pub avail_full_threshold: f64,
    /// Minimum `f_avail` while at least one routable slot remains.
    pub avail_floor: f64,

    // ---- Recovery slew-rate limiter ----
    /// Maximum upward multiplier increase per second (e.g. `0.10` => ~10s ramp from 0 to 1).
    pub slew_up_per_sec: f64,

    // ---- Continuous health multipliers (intra-tier with healthy sibling) ----
    pub health_slow_tail_factor: f64,
    pub health_low_cache_factor: f64,
    pub health_wave_degraded_factor: f64,

    /// Floor factor when a channel still has usable slots and is not circuit-open.
    pub min_nonzero_factor: f64,
}

impl Default for DynamicWeightConfig {
    fn default() -> Self {
        Self {
            util_ewma_up_ms: 3_000.0,
            util_ewma_down_ms: 15_000.0,
            util_burst_alpha: 0.35,
            avail_ewma_down_ms: 5_000.0,
            avail_ewma_up_ms: 20_000.0,
            avail_burst_alpha: 0.35,

            util_elevated_enter: 0.60,
            util_elevated_exit: 0.50,
            util_congested_enter: 0.80,
            util_congested_exit: 0.72,
            util_saturated_enter: 0.95,
            util_saturated_exit: 0.88,

            avail_full_threshold: 0.75,
            avail_floor: 0.10,

            slew_up_per_sec: 0.10,

            health_slow_tail_factor: 0.20,
            health_low_cache_factor: 0.25,
            health_wave_degraded_factor: 0.25,

            min_nonzero_factor: 0.05,
        }
    }
}

impl DynamicWeightConfig {
    /// Computes the continuous health multiplier $f_{\text{health}}(p) \in [0.0, 1.0]$
    /// for a provider participating in a multi-provider tier that has at least one healthy sibling.
    pub fn health_factor(&self, disp: ChannelDisposition, wave_degraded: bool) -> f64 {
        let base = match disp {
            ChannelDisposition::Healthy => 1.0,
            ChannelDisposition::SoftDemoted(DemoteReason::SlowTail) => {
                self.health_slow_tail_factor.clamp(0.05, 1.0)
            }
            ChannelDisposition::SoftDemoted(DemoteReason::LowCache) => {
                self.health_low_cache_factor.clamp(0.05, 1.0)
            }
            ChannelDisposition::SevereSlow
            | ChannelDisposition::Open
            | ChannelDisposition::HalfOpenProbeCandidate => 0.0,
        };
        if base <= 0.0 {
            return 0.0;
        }
        if wave_degraded {
            (base * self.health_wave_degraded_factor.clamp(0.05, 1.0))
                .clamp(self.min_nonzero_factor.clamp(0.01, 0.5), 1.0)
        } else {
            base
        }
    }
}

/// Instantaneous capacity observation for one `(model, provider)` pool.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ProviderCapacitySample {
    /// Total concurrency slots across enabled, credentialed nodes in this provider.
    pub configured_slots: u32,
    /// Currently routable new-flow concurrency slots (excluding daily-cap, sleep, rhythm,
    /// soft-drain, cooldown, quarantined, DrainOnly/Exhausted).
    pub avail_slots: u32,
    /// Current in-flight leases among the `avail_slots` routable nodes.
    pub avail_inflight: u32,
    /// Free slots across the pool ignoring per-request `excluded_node_ids`.
    pub free_slots_pool: u32,
    /// Free slots usable by the current request (respecting `excluded_node_ids`).
    pub free_slots_req: u32,
    /// Whether at least one pool-routable node has unlimited concurrency (`max_concurrent == 0`).
    pub has_uncapped_avail_pool: bool,
    /// Whether at least one request-usable node has unlimited concurrency (`max_concurrent == 0`).
    pub has_uncapped_avail_req: bool,
}

impl ProviderCapacitySample {
    fn raw_util(&self) -> f64 {
        if self.avail_slots == 0 {
            1.0
        } else {
            (self.avail_inflight as f64 / self.avail_slots as f64).clamp(0.0, 1.0)
        }
    }

    fn raw_avail(&self) -> f64 {
        if self.configured_slots == 0 {
            1.0
        } else {
            (self.avail_slots as f64 / self.configured_slots as f64).clamp(0.0, 1.0)
        }
    }

    fn is_req_saturated(&self) -> bool {
        self.avail_slots == 0 || (self.free_slots_req == 0 && !self.has_uncapped_avail_req)
    }
}

/// Evaluated dynamic effective weight for a single provider in a tier.
#[derive(Clone, Copy, Debug)]
pub(crate) struct EffectiveWeightResult {
    /// Weight passed to `SwrrTable` (`0` = instantaneously bypassed/saturated; else `>= 1`,
    /// scaled by [`SWRR_WEIGHT_SCALE`]).
    pub scaled_weight: u32,
    /// Human-readable effective weight in `base_weight` units (for telemetry).
    pub effective_weight: u32,
    /// Final effective multiplier `w_eff / w_base` in `[0.0, 1.0]`.
    pub factor: f64,
    #[cfg_attr(not(test), allow(dead_code))]
    pub util_band: UtilBand,
}

#[derive(Clone, Debug)]
struct ChannelWeightEntry {
    initialized: bool,
    last_update_ms: i64,
    last_raw_util: f64,
    last_raw_avail: f64,
    ewma_util: f64,
    ewma_avail: f64,
    util_band: UtilBand,
    smoothed_factor: f64,

    // Latest snapshot fields for read-only probe summaries
    base_weight: u32,
    effective_weight: u32,
    f_cap: f64,
    f_util: f64,
    f_avail: f64,
    f_health: f64,
    avail_slots: u32,
    configured_slots: u32,
    inflight: u32,
}

impl Default for ChannelWeightEntry {
    fn default() -> Self {
        Self {
            initialized: false,
            last_update_ms: 0,
            last_raw_util: 0.0,
            last_raw_avail: 1.0,
            ewma_util: 0.0,
            ewma_avail: 1.0,
            util_band: UtilBand::Normal,
            smoothed_factor: 1.0,
            base_weight: 100,
            effective_weight: 100,
            f_cap: 1.0,
            f_util: 1.0,
            f_avail: 1.0,
            f_health: 1.0,
            avail_slots: 0,
            configured_slots: 0,
            inflight: 0,
        }
    }
}

/// Stateful per-`(model, provider)` smooth weight controller.
#[derive(Debug, Default)]
pub(crate) struct DynamicWeightTable {
    entries: HashMap<(String, String), ChannelWeightEntry>,
}

impl DynamicWeightTable {
    fn normalize_key(model: &str, provider: &str) -> (String, String) {
        (
            model.trim().to_ascii_lowercase(),
            provider.trim().to_string(),
        )
    }

    fn evict_if_full(&mut self, now_ms: i64) {
        if self.entries.len() < MAX_WEIGHT_ENTRIES {
            return;
        }
        self.entries
            .retain(|_, v| now_ms.saturating_sub(v.last_update_ms) <= IDLE_PRUNE_MS);
        if self.entries.len() >= MAX_WEIGHT_ENTRIES {
            if let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, v)| v.last_update_ms)
                .map(|(k, _)| k.clone())
            {
                self.entries.remove(&oldest);
            }
        }
    }

    /// Updates smoothed EWMA/hysteresis state for `(model, provider)` and computes its
    /// effective SWRR weight for the current request.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn evaluate_and_update(
        &mut self,
        model: &str,
        provider: &str,
        base_weight: u32,
        sample: ProviderCapacitySample,
        f_health: f64,
        now_ms: i64,
        cfg: &DynamicWeightConfig,
    ) -> EffectiveWeightResult {
        let base_w = base_weight.max(1);
        let f_health = if f_health.is_finite() {
            f_health.clamp(0.0, 1.0)
        } else {
            1.0
        };
        let raw_util = sample.raw_util();
        let raw_avail = sample.raw_avail();
        let min_floor = cfg.min_nonzero_factor.clamp(0.01, 0.50);

        let key = Self::normalize_key(model, provider);
        if !self.entries.contains_key(&key) {
            self.evict_if_full(now_ms);
        }
        let entry = self.entries.entry(key).or_default();

        let is_first = !entry.initialized;
        let dt_ms = if is_first {
            0.0
        } else {
            now_ms.saturating_sub(entry.last_update_ms).max(0) as f64
        };

        if is_first {
            entry.initialized = true;
            entry.last_update_ms = now_ms;
            entry.last_raw_util = raw_util;
            entry.last_raw_avail = raw_avail;
            entry.ewma_util = raw_util;
            entry.ewma_avail = raw_avail;
            entry.util_band = initial_util_band(raw_util, cfg);
        } else {
            // 1. Continuous-time asymmetric EWMA for concurrency utilization
            if raw_util > entry.ewma_util {
                let alpha_t = exp_alpha(dt_ms, cfg.util_ewma_up_ms);
                let alpha = if raw_util > entry.last_raw_util + 1e-6 {
                    alpha_t.max(cfg.util_burst_alpha.clamp(0.0, 1.0))
                } else {
                    alpha_t
                };
                if alpha > 0.0 {
                    entry.ewma_util =
                        (entry.ewma_util + alpha * (raw_util - entry.ewma_util)).clamp(0.0, 1.0);
                }
            } else if raw_util < entry.ewma_util && dt_ms > 0.0 {
                let alpha = exp_alpha(dt_ms, cfg.util_ewma_down_ms);
                entry.ewma_util =
                    (entry.ewma_util + alpha * (raw_util - entry.ewma_util)).clamp(0.0, 1.0);
            }

            // 2. Continuous-time asymmetric EWMA for self-relative pool availability
            if raw_avail < entry.ewma_avail {
                let alpha_t = exp_alpha(dt_ms, cfg.avail_ewma_down_ms);
                let alpha = if raw_avail + 1e-6 < entry.last_raw_avail {
                    alpha_t.max(cfg.avail_burst_alpha.clamp(0.0, 1.0))
                } else {
                    alpha_t
                };
                if alpha > 0.0 {
                    entry.ewma_avail =
                        (entry.ewma_avail + alpha * (raw_avail - entry.ewma_avail)).clamp(0.0, 1.0);
                }
            } else if raw_avail > entry.ewma_avail && dt_ms > 0.0 {
                let alpha = exp_alpha(dt_ms, cfg.avail_ewma_up_ms);
                entry.ewma_avail =
                    (entry.ewma_avail + alpha * (raw_avail - entry.ewma_avail)).clamp(0.0, 1.0);
            }

            entry.last_raw_util = raw_util;
            entry.last_raw_avail = raw_avail;
            entry.last_update_ms = entry.last_update_ms.max(now_ms);
            entry.util_band = transition_util_band(entry.util_band, entry.ewma_util, cfg);
        }

        // 3. Evaluate continuous capacity bands
        let mut f_util = util_band_factor(entry.util_band, entry.ewma_util, cfg);
        if sample.has_uncapped_avail_pool {
            f_util = f_util.max(0.15);
        }
        let f_avail = if sample.avail_slots == 0 {
            0.0
        } else {
            let full_thresh = cfg.avail_full_threshold.clamp(0.10, 1.0);
            let floor = cfg.avail_floor.clamp(min_floor, 1.0);
            (entry.ewma_avail / full_thresh).clamp(floor, 1.0)
        };
        let f_cap = if sample.avail_slots == 0 {
            0.0
        } else {
            (f_util * f_avail).clamp(min_floor, 1.0)
        };

        let target_factor = if f_cap <= 0.0 || f_health <= 0.0 {
            0.0
        } else {
            (f_cap * f_health).clamp(min_floor, 1.0)
        };

        // 4. Asymmetric slew-rate limiter: fast drop on overload, strictly bounded upward ramp.
        if is_first {
            // Freshly initialized entry: adopt actual live target immediately.
            entry.smoothed_factor = if target_factor <= 0.0 {
                min_floor
            } else {
                target_factor
            };
        } else if target_factor <= entry.smoothed_factor {
            entry.smoothed_factor = if target_factor <= 0.0 {
                // Keep stored floor at min_floor so subsequent recovery ramps up smoothly.
                min_floor
            } else {
                target_factor
            };
        } else if dt_ms > 0.0 {
            let max_up = cfg.slew_up_per_sec.max(0.01) * (dt_ms / 1_000.0);
            entry.smoothed_factor = (entry.smoothed_factor + max_up).min(target_factor);
        }

        // 5. Instantaneous saturation bypass for this request (does not grant phantom SWRR credit).
        let instant_bypass = f_health <= 0.0 || sample.is_req_saturated();
        let (factor, scaled_weight, effective_weight) = if instant_bypass {
            (0.0, 0, 0)
        } else {
            let eff_factor = entry.smoothed_factor.clamp(min_floor, 1.0);
            let scaled = ((base_w as f64) * (SWRR_WEIGHT_SCALE as f64) * eff_factor)
                .round()
                .max(1.0) as u32;
            let eff_w = ((base_w as f64) * eff_factor).round().max(1.0) as u32;
            (eff_factor, scaled, eff_w)
        };

        // Record latest telemetry snapshot (reflecting pool-level saturation if pool is full)
        let pool_saturated =
            f_health <= 0.0 || sample.avail_slots == 0 || (sample.free_slots_pool == 0 && !sample.has_uncapped_avail_pool);
        entry.base_weight = base_w;
        entry.effective_weight = if pool_saturated { 0 } else { effective_weight };
        entry.f_cap = if pool_saturated { 0.0 } else { f_cap };
        entry.f_util = f_util;
        entry.f_avail = f_avail;
        entry.f_health = f_health;
        entry.avail_slots = sample.avail_slots;
        entry.configured_slots = sample.configured_slots;
        entry.inflight = sample.avail_inflight;

        EffectiveWeightResult {
            scaled_weight,
            effective_weight,
            factor,
            util_band: entry.util_band,
        }
    }

    pub(crate) fn clear(&mut self, model: Option<&str>) {
        match model.map(|m| m.trim().to_ascii_lowercase()).filter(|m| !m.is_empty()) {
            Some(target) => {
                self.entries.retain(|(m, _), _| m != &target);
            }
            None => {
                self.entries.clear();
            }
        }
    }

    pub(crate) fn probe_summaries(&self, now_ms: i64) -> Vec<ChannelWeightProbeSummary> {
        let mut out = Vec::new();
        for ((model, provider), entry) in &self.entries {
            if !entry.initialized || now_ms.saturating_sub(entry.last_update_ms) > IDLE_PRUNE_MS {
                continue;
            }
            out.push(ChannelWeightProbeSummary {
                model: model.clone(),
                provider: provider.clone(),
                base_weight: entry.base_weight,
                effective_weight: entry.effective_weight,
                factor: round3(if entry.effective_weight == 0 {
                    0.0
                } else {
                    entry.smoothed_factor
                }),
                f_cap: round3(entry.f_cap),
                f_util: round3(entry.f_util),
                f_avail: round3(entry.f_avail),
                f_health: round3(entry.f_health),
                util_band: entry.util_band.as_str().to_string(),
                ewma_util: round3(entry.ewma_util),
                ewma_avail: round3(entry.ewma_avail),
                avail_slots: entry.avail_slots,
                configured_slots: entry.configured_slots,
                inflight: entry.inflight,
                updated_at_ms: entry.last_update_ms,
            });
        }
        out.sort_by(|a, b| a.model.cmp(&b.model).then_with(|| a.provider.cmp(&b.provider)));
        out
    }
}

fn exp_alpha(dt_ms: f64, tau_ms: f64) -> f64 {
    if dt_ms <= 0.0 || !dt_ms.is_finite() {
        return 0.0;
    }
    let tau = tau_ms.max(100.0);
    (1.0 - (-dt_ms / tau).exp()).clamp(0.0, 1.0)
}

fn initial_util_band(u: f64, cfg: &DynamicWeightConfig) -> UtilBand {
    if u >= cfg.util_saturated_enter {
        UtilBand::Saturated
    } else if u >= cfg.util_congested_enter {
        UtilBand::Congested
    } else if u >= cfg.util_elevated_enter {
        UtilBand::Elevated
    } else {
        UtilBand::Normal
    }
}

fn transition_util_band(current: UtilBand, u: f64, cfg: &DynamicWeightConfig) -> UtilBand {
    let u = u.clamp(0.0, 1.0);
    match current {
        UtilBand::Normal => {
            if u >= cfg.util_saturated_enter {
                UtilBand::Saturated
            } else if u >= cfg.util_congested_enter {
                UtilBand::Congested
            } else if u >= cfg.util_elevated_enter {
                UtilBand::Elevated
            } else {
                UtilBand::Normal
            }
        }
        UtilBand::Elevated => {
            if u >= cfg.util_saturated_enter {
                UtilBand::Saturated
            } else if u >= cfg.util_congested_enter {
                UtilBand::Congested
            } else if u <= cfg.util_elevated_exit {
                UtilBand::Normal
            } else {
                UtilBand::Elevated
            }
        }
        UtilBand::Congested => {
            if u >= cfg.util_saturated_enter {
                UtilBand::Saturated
            } else if u <= cfg.util_elevated_exit {
                UtilBand::Normal
            } else if u <= cfg.util_congested_exit {
                UtilBand::Elevated
            } else {
                UtilBand::Congested
            }
        }
        UtilBand::Saturated => {
            if u <= cfg.util_elevated_exit {
                UtilBand::Normal
            } else if u <= cfg.util_congested_exit {
                UtilBand::Elevated
            } else if u <= cfg.util_saturated_exit {
                UtilBand::Congested
            } else {
                UtilBand::Saturated
            }
        }
    }
}

fn util_band_factor(band: UtilBand, u: f64, cfg: &DynamicWeightConfig) -> f64 {
    match band {
        UtilBand::Normal => 1.0,
        UtilBand::Elevated => {
            let lo = cfg.util_elevated_exit;
            let hi = cfg.util_congested_enter.max(lo + 0.05);
            let pos = ((u - lo) / (hi - lo)).clamp(0.0, 1.0);
            // Smooth linear decay from 0.90 down to 0.40 across the Elevated band.
            0.90 - 0.50 * pos
        }
        UtilBand::Congested => {
            let lo = cfg.util_congested_exit;
            let hi = cfg.util_saturated_enter.max(lo + 0.05);
            let pos = ((u - lo) / (hi - lo)).clamp(0.0, 1.0);
            // Smooth linear decay from 0.40 down to 0.10 across the Congested band.
            0.40 - 0.30 * pos
        }
        UtilBand::Saturated => cfg.min_nonzero_factor.clamp(0.01, 0.20),
    }
}

fn round3(v: f64) -> f64 {
    if v.is_finite() {
        (v * 1_000.0).round() / 1_000.0
    } else {
        0.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(configured: u32, avail: u32, inflight: u32) -> ProviderCapacitySample {
        let free = avail.saturating_sub(inflight);
        ProviderCapacitySample {
            configured_slots: configured,
            avail_slots: avail,
            avail_inflight: inflight.min(avail),
            free_slots_pool: free,
            free_slots_req: free,
            has_uncapped_avail_pool: false,
            has_uncapped_avail_req: false,
        }
    }

    #[test]
    fn healthy_uncongested_channels_keep_exact_base_weight_regardless_of_pool_size() {
        let mut table = DynamicWeightTable::default();
        let cfg = DynamicWeightConfig::default();

        // Small pool (8 slots) vs large pool (80 slots), both 100% available and 0% busy.
        let r_small = table.evaluate_and_update("glm-5.3", "autoclaw", 70, sample(8, 8, 0), 1.0, 1_000, &cfg);
        let r_large = table.evaluate_and_update("glm-5.3", "codearts", 30, sample(80, 80, 0), 1.0, 1_000, &cfg);

        assert_eq!(r_small.scaled_weight, 70 * SWRR_WEIGHT_SCALE);
        assert_eq!(r_large.scaled_weight, 30 * SWRR_WEIGHT_SCALE);
        assert_eq!(r_small.util_band, UtilBand::Normal);
        assert_eq!(r_large.util_band, UtilBand::Normal);
    }

    #[test]
    fn shrinking_pool_availability_and_high_util_smoothly_yield_weight_and_bypass_at_100pct() {
        let mut table = DynamicWeightTable::default();
        let cfg = DynamicWeightConfig::default();

        // OfficeAce starts with 300 slots, 270 hit daily cap -> only 30 avail (10% of own pool)
        // and 27 of those 30 are busy (90% utilization).
        let r_oa = table.evaluate_and_update(
            "deepseek-v4.1-flash",
            "officeace",
            80,
            sample(300, 30, 27),
            1.0,
            10_000,
            &cfg,
        );
        let r_ca = table.evaluate_and_update(
            "deepseek-v4.1-flash",
            "codearts",
            20,
            sample(200, 200, 10),
            1.0,
            10_000,
            &cfg,
        );

        assert_eq!(r_oa.util_band, UtilBand::Congested);
        assert!(
            r_oa.scaled_weight < r_ca.scaled_weight,
            "congested 10%-avail officeace ({}) must yield below idle codearts ({})",
            r_oa.scaled_weight,
            r_ca.scaled_weight
        );

        // At 100% saturation (30/30 busy), instant bypass gives scaled_weight = 0.
        let r_full = table.evaluate_and_update(
            "deepseek-v4.1-flash",
            "officeace",
            80,
            sample(300, 30, 30),
            1.0,
            10_100,
            &cfg,
        );
        assert_eq!(r_full.scaled_weight, 0);
        assert_eq!(r_full.factor, 0.0);
    }

    #[test]
    fn hysteresis_and_upward_slew_limit_prevent_flapping_on_recovery() {
        let mut table = DynamicWeightTable::default();
        let cfg = DynamicWeightConfig::default();

        // Start congested at 85% utilization.
        let r0 = table.evaluate_and_update("m", "oa", 80, sample(100, 100, 85), 1.0, 10_000, &cfg);
        assert_eq!(r0.util_band, UtilBand::Congested);
        let f0 = r0.factor;
        assert!(f0 < 0.30, "expected strong attenuation at 85%, got {f0}");

        // Instantaneous drop to 0% at same timestamp (dt=0) must NOT snap weight back up!
        let r_same_ms = table.evaluate_and_update("m", "oa", 80, sample(100, 100, 0), 1.0, 10_000, &cfg);
        assert!((r_same_ms.factor - f0).abs() < 1e-6);
        assert_eq!(r_same_ms.util_band, UtilBand::Congested);

        // 2 seconds later at 0% util: EWMA decays slowly (tau=15s), still in Congested/Elevated,
        // and upward slew is strictly bounded by <= +0.20 (+0.10/s * 2s).
        let r_2s = table.evaluate_and_update("m", "oa", 80, sample(100, 100, 0), 1.0, 12_000, &cfg);
        assert!(r_2s.factor <= f0 + 0.21, "upward ramp must be slew-limited: {f0} -> {}", r_2s.factor);
        assert!(r_2s.factor < 0.60, "must not snap back to 1.0 after 2s, got {}", r_2s.factor);

        // Repeated same-timestamp calls are strictly idempotent.
        let r_2s_dup = table.evaluate_and_update("m", "oa", 80, sample(100, 100, 0), 1.0, 12_000, &cfg);
        assert!((r_2s_dup.factor - r_2s.factor).abs() < 1e-9);

        // After 40 seconds of idle time (in 2s ticks), fully recovers to Normal (1.0).
        let mut t = 12_000;
        let mut last = r_2s;
        for _ in 0..20 {
            t += 2_000;
            last = table.evaluate_and_update("m", "oa", 80, sample(100, 100, 0), 1.0, t, &cfg);
        }
        assert_eq!(last.util_band, UtilBand::Normal);
        assert!((last.factor - 1.0).abs() < 1e-6, "expected full recovery, got {}", last.factor);
    }

    #[test]
    fn small_configured_weights_preserve_attenuation_resolution() {
        let mut table = DynamicWeightTable::default();
        let cfg = DynamicWeightConfig::default();

        // Even with 1:1 base weights, scaling by 100 preserves exact attenuation.
        let r_busy = table.evaluate_and_update("m", "a", 1, sample(10, 10, 8), 1.0, 1_000, &cfg);
        let r_idle = table.evaluate_and_update("m", "b", 1, sample(10, 10, 0), 1.0, 1_000, &cfg);
        assert_eq!(r_idle.scaled_weight, 100);
        assert!(r_busy.scaled_weight >= 1 && r_busy.scaled_weight <= 40, "got {}", r_busy.scaled_weight);
    }
}
