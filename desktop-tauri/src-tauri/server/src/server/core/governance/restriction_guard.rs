//! Target-provider restriction hardening, cohort rhythm shaping, share gating, and balance freshness.
//!
//! Consolidates pure pacing/restriction state transitions with per-instance runtime tracking
//! (defaults to `"raccoon"`). Replaces the former `raccoon_guard*` triad with zero global singletons.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Mutex;

use serde_json::Value;

use super::kv_cache::fnv1a_64;
use crate::server::core::account_store::RoutingSnapshot;
use crate::server::core::{beijing, routing};
use crate::server::logging;

/// Event log cap retained in memory for diagnostics and calibration.
const EVENT_LOG_LIMIT: usize = 500;
/// Attempt sample cap retained in memory for cohort reporting.
const SAMPLE_LOG_LIMIT: usize = 10_000;
/// Rolling refresh success rate window (15 minutes).
const REFRESH_WINDOW_MS: i64 = 15 * 60_000;
/// Rolling provider share window (1 hour).
const SHARE_WINDOW_MS: i64 = 3_600_000;

/// Calibration cohort for per-account hourly ceilings.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Cohort {
    LowCeiling,
    HighCeiling,
    Untagged,
}

impl Cohort {
    pub fn parse(raw: &str) -> Cohort {
        match raw {
            "low-ceiling" => Cohort::LowCeiling,
            "high-ceiling" => Cohort::HighCeiling,
            _ => Cohort::Untagged,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Cohort::LowCeiling => "low-ceiling",
            Cohort::HighCeiling => "high-ceiling",
            Cohort::Untagged => "untagged",
        }
    }
}

/// Configurable thresholds for restriction guard & pacing.
#[derive(Clone, Debug)]
pub struct RestrictionGuardConfig {
    pub burst_window_ms: i64,
    pub rest_window_ms: i64,
    pub ceiling_low_per_hour: u32,
    pub ceiling_high_per_hour: u32,
    pub ceiling_default_per_hour: u32,
    pub min_interval_ms: i64,
    pub jitter_max_ms: i64,
    pub phase_spread_ms: i64,
    /// Must remain `< stale_after_ms / 2` so normal refresh jitter stays fresh.
    pub periodic_jitter_max_ms: i64,
    pub restricted_default_ms: i64,
    pub probe_quota: u32,
    pub probe_window_ms: i64,
    /// Number of successful probe attempts (after `until_ms`) required to exit `RestrictedState`.
    pub probe_recover_successes: u32,
    pub health_threshold_per_hour: u32,
    pub health_narrowed_share_pct: u32,
    pub health_recover_ms: i64,
    pub share_cap_pct: u32,
    pub stale_after_ms: i64,
    pub refresh_alert_below_pct: u32,
    pub refresh_alert_min_samples: u32,
}

pub type RaccoonGuardConfig = RestrictionGuardConfig;

impl Default for RestrictionGuardConfig {
    fn default() -> Self {
        Self {
            burst_window_ms: 10 * 60_000,
            rest_window_ms: 20 * 60_000,
            ceiling_low_per_hour: 30,
            ceiling_high_per_hour: 60,
            ceiling_default_per_hour: 45,
            min_interval_ms: 1_500,
            jitter_max_ms: 4_000,
            phase_spread_ms: 2 * 3_600_000,
            periodic_jitter_max_ms: 10 * 60_000,
            restricted_default_ms: 4 * 3_600_000,
            probe_quota: 3,
            probe_window_ms: 30 * 60_000,
            probe_recover_successes: 2,
            health_threshold_per_hour: 5,
            health_narrowed_share_pct: 30,
            health_recover_ms: 2 * 3_600_000,
            share_cap_pct: 70,
            stale_after_ms: 30 * 60_000,
            refresh_alert_below_pct: 50,
            refresh_alert_min_samples: 10,
        }
    }
}

impl RestrictionGuardConfig {
    pub fn ceiling_for(&self, cohort: Cohort) -> u32 {
        match cohort {
            Cohort::LowCeiling => self.ceiling_low_per_hour,
            Cohort::HighCeiling => self.ceiling_high_per_hour,
            Cohort::Untagged => self.ceiling_default_per_hour,
        }
    }
}

/// Deterministic 64-bit account hash seed (FNV-1a).
pub fn account_seed(account_id: &str) -> u64 {
    fnv1a_64(account_id.as_bytes())
}

pub fn phase_offset_ms(cfg: &RestrictionGuardConfig, account_id: &str) -> i64 {
    if cfg.phase_spread_ms <= 0 {
        return 0;
    }
    (account_seed(account_id) % (cfg.phase_spread_ms as u64)) as i64
}

pub fn periodic_jitter_ms(cfg: &RestrictionGuardConfig, account_id: &str, slot: i64) -> i64 {
    if cfg.periodic_jitter_max_ms <= 0 {
        return 0;
    }
    let mixed = account_seed(account_id) ^ (slot as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    (mixed % (cfg.periodic_jitter_max_ms as u64)) as i64
}

pub fn periodic_jitter_ms_default(account_id: &str, slot: i64) -> i64 {
    periodic_jitter_ms(&RestrictionGuardConfig::default(), account_id, slot)
}

fn interval_jitter_ms(cfg: &RestrictionGuardConfig, account_id: &str, attempt_index: u64) -> i64 {
    if cfg.jitter_max_ms <= 0 {
        return 0;
    }
    let mixed = account_seed(account_id) ^ attempt_index.wrapping_mul(0x2545_F491_4F6C_DD1D);
    (mixed % (cfg.jitter_max_ms as u64)) as i64
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RhythmPhase {
    Burst,
    Rest,
}

#[derive(Clone, Debug)]
pub struct RhythmState {
    pub phase: RhythmPhase,
    pub burst_started_ms: i64,
    pub rest_until_ms: i64,
    pub attempts_in_burst: u32,
    pub attempt_log: Vec<i64>,
    pub last_attempt_ms: i64,
    pub attempt_index: u64,
}

impl RhythmState {
    pub fn new() -> Self {
        Self {
            phase: RhythmPhase::Burst,
            burst_started_ms: 0,
            rest_until_ms: 0,
            attempts_in_burst: 0,
            attempt_log: Vec::new(),
            last_attempt_ms: 0,
            attempt_index: 0,
        }
    }
}

impl Default for RhythmState {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RhythmDecision {
    Allowed,
    Resting { until_ms: i64 },
    CeilingReached,
    TooSoon { wait_ms: i64 },
}

pub fn rhythm_decide(
    cfg: &RestrictionGuardConfig,
    cohort: Cohort,
    state: &RhythmState,
    account_id: &str,
    now_ms: i64,
) -> RhythmDecision {
    if state.phase == RhythmPhase::Rest && now_ms < state.rest_until_ms {
        return RhythmDecision::Resting {
            until_ms: state.rest_until_ms,
        };
    }
    let hour_start = now_ms - 3_600_000;
    let in_hour = state
        .attempt_log
        .iter()
        .filter(|t| **t > hour_start)
        .count() as u32;
    if in_hour >= cfg.ceiling_for(cohort) {
        return RhythmDecision::CeilingReached;
    }
    if state.last_attempt_ms > 0 {
        let gap = cfg.min_interval_ms + interval_jitter_ms(cfg, account_id, state.attempt_index);
        let earliest = state.last_attempt_ms + gap;
        if now_ms < earliest {
            return RhythmDecision::TooSoon {
                wait_ms: earliest - now_ms,
            };
        }
    }
    RhythmDecision::Allowed
}

pub fn rhythm_advance(cfg: &RestrictionGuardConfig, state: &mut RhythmState, now_ms: i64) {
    match state.phase {
        RhythmPhase::Rest => {
            if now_ms >= state.rest_until_ms {
                state.phase = RhythmPhase::Burst;
                state.burst_started_ms = now_ms;
                state.attempts_in_burst = 0;
                state.rest_until_ms = 0;
            }
        }
        RhythmPhase::Burst => {
            if state.attempts_in_burst > 0
                && state.burst_started_ms > 0
                && now_ms - state.burst_started_ms >= cfg.burst_window_ms
            {
                state.phase = RhythmPhase::Rest;
                state.rest_until_ms = now_ms + cfg.rest_window_ms;
                state.attempts_in_burst = 0;
            }
        }
    }
    let hour_start = now_ms - 3_600_000;
    state.attempt_log.retain(|t| *t > hour_start);
}

pub fn rhythm_record_attempt(state: &mut RhythmState, now_ms: i64) {
    if state.phase == RhythmPhase::Burst {
        if state.attempts_in_burst == 0 {
            state.burst_started_ms = now_ms;
        }
        state.attempts_in_burst += 1;
    }
    state.attempt_log.push(now_ms);
    state.last_attempt_ms = now_ms;
    state.attempt_index += 1;
}

/// Detect upstream restriction signatures (`200109` or restriction message).
pub fn detect_restriction(body_text: &str) -> bool {
    body_text.contains("200109") || body_text.contains("模型调用功能已暂时受限")
}

#[derive(Clone, Debug, PartialEq)]
pub struct RestrictionEvent {
    pub account_id: String,
    pub at_ms: i64,
    pub model: String,
    pub attempts_prev_hour: u32,
    pub models_prev_day: u32,
}

#[derive(Clone, Debug)]
pub struct RestrictedState {
    pub until_ms: i64,
    pub probe_window_started_ms: i64,
    pub probe_used: u32,
    pub probe_successes: u32,
}

impl RestrictedState {
    pub fn new(cfg: &RestrictionGuardConfig, now_ms: i64) -> Self {
        Self {
            until_ms: now_ms + cfg.restricted_default_ms,
            probe_window_started_ms: 0,
            probe_used: 0,
            probe_successes: 0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RestrictedDecision {
    Clear,
    Blocked { until_ms: i64 },
    Probe,
    ProbeExhausted { next_probe_ms: i64 },
}

pub fn restricted_decide(
    cfg: &RestrictionGuardConfig,
    state: Option<&RestrictedState>,
    now_ms: i64,
) -> RestrictedDecision {
    let Some(st) = state else {
        return RestrictedDecision::Clear;
    };
    if now_ms < st.until_ms {
        return RestrictedDecision::Blocked {
            until_ms: st.until_ms,
        };
    }
    if st.probe_window_started_ms == 0 || now_ms - st.probe_window_started_ms >= cfg.probe_window_ms
    {
        return RestrictedDecision::Probe;
    }
    if st.probe_used < cfg.probe_quota {
        return RestrictedDecision::Probe;
    }
    RestrictedDecision::ProbeExhausted {
        next_probe_ms: st.probe_window_started_ms + cfg.probe_window_ms,
    }
}

pub fn restricted_record_probe(
    cfg: &RestrictionGuardConfig,
    state: &mut RestrictedState,
    now_ms: i64,
) {
    if state.probe_window_started_ms == 0
        || now_ms - state.probe_window_started_ms >= cfg.probe_window_ms
    {
        state.probe_window_started_ms = now_ms;
        state.probe_used = 0;
    }
    state.probe_used += 1;
}

/// Record a clean (non-error) attempt result during the post-cooldown probe phase.
///
/// Ignores successes observed while `now_ms < st.until_ms` so in-flight requests started before a
/// restriction event cannot prematurely wipe out the cooldown window. Once `probe_successes`
/// reaches `cfg.probe_recover_successes.max(1)`, clears `*state = None` and returns `Some(count)`.
pub fn restricted_record_probe_success(
    cfg: &RestrictionGuardConfig,
    state: &mut Option<RestrictedState>,
    now_ms: i64,
) -> Option<u32> {
    let st = state.as_mut()?;
    if now_ms < st.until_ms {
        return None;
    }
    st.probe_successes = st.probe_successes.saturating_add(1);
    let threshold = cfg.probe_recover_successes.max(1);
    if st.probe_successes >= threshold {
        let recovered = st.probe_successes;
        *state = None;
        return Some(recovered);
    }
    None
}

#[derive(Clone, Debug)]
pub struct ShareGate {
    pub event_log: Vec<i64>,
    pub narrowed: bool,
    pub below_since_ms: i64,
}

impl ShareGate {
    pub fn new() -> Self {
        Self {
            event_log: Vec::new(),
            narrowed: false,
            below_since_ms: 0,
        }
    }

    pub fn record_event(&mut self, now_ms: i64) {
        self.event_log.push(now_ms);
    }

    pub fn effective_cap_pct(&mut self, cfg: &RestrictionGuardConfig, now_ms: i64) -> u32 {
        let hour_start = now_ms - 3_600_000;
        self.event_log.retain(|t| *t > hour_start);
        let count = self.event_log.len() as u32;
        if count >= cfg.health_threshold_per_hour {
            self.narrowed = true;
            self.below_since_ms = 0;
        } else if self.narrowed {
            if self.below_since_ms == 0 {
                self.below_since_ms = now_ms;
            } else if now_ms - self.below_since_ms >= cfg.health_recover_ms {
                self.narrowed = false;
                self.below_since_ms = 0;
            }
        }
        if self.narrowed {
            cfg.share_cap_pct.min(cfg.health_narrowed_share_pct)
        } else {
            cfg.share_cap_pct
        }
    }
}

impl Default for ShareGate {
    fn default() -> Self {
        Self::new()
    }
}

pub fn share_allows(cap_pct: u32, provider_attempts: u64, total_attempts: u64) -> bool {
    if total_attempts == 0 {
        return true;
    }
    provider_attempts * 100 < total_attempts * u64::from(cap_pct)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BalanceFreshness {
    Fresh,
    Stale,
    Unknown,
}

pub fn balance_freshness(
    cfg: &RestrictionGuardConfig,
    last_refresh_ms: Option<i64>,
    now_ms: i64,
) -> BalanceFreshness {
    match last_refresh_ms {
        None => BalanceFreshness::Unknown,
        Some(t) if now_ms - t <= cfg.stale_after_ms => BalanceFreshness::Fresh,
        Some(_) => BalanceFreshness::Stale,
    }
}

pub fn freshness_rank(f: BalanceFreshness) -> u8 {
    match f {
        BalanceFreshness::Fresh => 0,
        BalanceFreshness::Stale | BalanceFreshness::Unknown => 1,
    }
}

pub fn refresh_health_alert(cfg: &RestrictionGuardConfig, successes: u32, total: u32) -> bool {
    if total < cfg.refresh_alert_min_samples {
        return false;
    }
    let pct = u64::from(successes) * 100 / u64::from(total.max(1));
    pct < u64::from(cfg.refresh_alert_below_pct)
}

pub fn variety_order(models_today_a: u32, models_today_b: u32) -> Ordering {
    models_today_a.cmp(&models_today_b)
}

pub fn candidate_key(freshness: BalanceFreshness, models_today: u32) -> (u8, u32) {
    (freshness_rank(freshness), models_today)
}

#[derive(Clone, Debug)]
pub struct AttemptSample {
    pub cohort: Cohort,
    pub restricted_hit: bool,
    pub attempts_prev_hour: u32,
    pub models_prev_day: u32,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct CohortReport {
    pub attempts: u64,
    pub restrictions: u64,
    pub restriction_profiles: Vec<(u32, u32)>,
}

pub fn cohort_report(samples: &[AttemptSample]) -> HashMap<Cohort, CohortReport> {
    let mut out: HashMap<Cohort, CohortReport> = HashMap::new();
    for s in samples {
        let entry = out.entry(s.cohort).or_default();
        entry.attempts += 1;
        if s.restricted_hit {
            entry.restrictions += 1;
            entry
                .restriction_profiles
                .push((s.attempts_prev_hour, s.models_prev_day));
        }
    }
    out
}

#[derive(Clone, Debug)]
struct AccountGuard {
    rhythm: RhythmState,
    restricted: Option<RestrictedState>,
    cohort: Cohort,
    models_day: i64,
    models: HashSet<String>,
}

impl AccountGuard {
    fn new(cohort: Cohort, now_ms: i64) -> Self {
        Self {
            rhythm: RhythmState::new(),
            restricted: None,
            cohort,
            models_day: beijing::day_index(now_ms),
            models: HashSet::new(),
        }
    }

    fn models_today(&mut self, now_ms: i64) -> u32 {
        let today = beijing::day_index(now_ms);
        if self.models_day != today {
            self.models_day = today;
            self.models.clear();
        }
        self.models.len() as u32
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeekState {
    Clear,
    SoftDrain,
    HardBlock,
}

pub type RaccoonPeekState = PeekState;

#[derive(Debug)]
pub struct GuardState {
    target_provider: String,
    cfg: RestrictionGuardConfig,
    accounts: HashMap<String, AccountGuard>,
    share: ShareGate,
    share_window: VecDeque<(i64, bool)>,
    events: VecDeque<RestrictionEvent>,
    samples: VecDeque<AttemptSample>,
    refresh_ok_at: HashMap<String, i64>,
    refresh_log: VecDeque<(i64, bool)>,
    refresh_alert_active: bool,
}

impl GuardState {
    pub fn new(cfg: RestrictionGuardConfig) -> Self {
        Self::with_provider("raccoon", cfg)
    }

    pub fn with_provider(target_provider: impl Into<String>, cfg: RestrictionGuardConfig) -> Self {
        Self {
            target_provider: target_provider.into().trim().to_ascii_lowercase(),
            cfg,
            accounts: HashMap::new(),
            share: ShareGate::new(),
            share_window: VecDeque::new(),
            events: VecDeque::new(),
            samples: VecDeque::new(),
            refresh_ok_at: HashMap::new(),
            refresh_log: VecDeque::new(),
            refresh_alert_active: false,
        }
    }

    fn account_mut(&mut self, account_id: &str, cohort: Cohort, now_ms: i64) -> &mut AccountGuard {
        let entry = self
            .accounts
            .entry(account_id.to_string())
            .or_insert_with(|| AccountGuard::new(cohort, now_ms));
        if cohort != Cohort::Untagged {
            entry.cohort = cohort;
        }
        entry
    }

    pub fn classify_peek_with_rhythm(
        &self,
        account_id: &str,
        cohort: Cohort,
        include_rhythm: bool,
        now_ms: i64,
    ) -> PeekState {
        let Some(entry) = self.accounts.get(account_id) else {
            return PeekState::Clear;
        };
        match restricted_decide(&self.cfg, entry.restricted.as_ref(), now_ms) {
            RestrictedDecision::Blocked { .. } | RestrictedDecision::ProbeExhausted { .. } => {
                return PeekState::HardBlock;
            }
            RestrictedDecision::Probe => {
                return PeekState::Clear;
            }
            RestrictedDecision::Clear => {}
        }
        if !include_rhythm {
            return PeekState::Clear;
        }
        let hard_ceiling = self.cfg.ceiling_for(cohort).saturating_mul(2);
        if hard_ceiling > 0 {
            let hour_start = now_ms - 3_600_000;
            let in_hour = entry
                .rhythm
                .attempt_log
                .iter()
                .filter(|t| **t > hour_start)
                .count() as u32;
            if in_hour >= hard_ceiling {
                return PeekState::HardBlock;
            }
        }
        if entry.rhythm.phase == RhythmPhase::Rest && now_ms < entry.rhythm.rest_until_ms {
            return PeekState::SoftDrain;
        }
        if entry.rhythm.phase == RhythmPhase::Burst
            && entry.rhythm.attempts_in_burst > 0
            && entry.rhythm.burst_started_ms > 0
            && now_ms - entry.rhythm.burst_started_ms >= self.cfg.burst_window_ms
            && self.cfg.rest_window_ms > 0
        {
            return PeekState::SoftDrain;
        }
        if matches!(
            rhythm_decide(&self.cfg, cohort, &entry.rhythm, account_id, now_ms),
            RhythmDecision::Allowed
        ) {
            PeekState::Clear
        } else {
            PeekState::SoftDrain
        }
    }

    pub fn classify_peek(&self, account_id: &str, cohort: Cohort, now_ms: i64) -> PeekState {
        self.classify_peek_with_rhythm(account_id, cohort, true, now_ms)
    }

    pub fn is_admissible_peek(&self, account_id: &str, cohort: Cohort, now_ms: i64) -> bool {
        matches!(
            self.classify_peek(account_id, cohort, now_ms),
            PeekState::Clear
        )
    }

    pub fn is_admissible_peek_sticky_with_rhythm(
        &self,
        account_id: &str,
        cohort: Cohort,
        is_sticky_hit: bool,
        include_rhythm: bool,
        now_ms: i64,
    ) -> bool {
        let state = self.classify_peek_with_rhythm(account_id, cohort, include_rhythm, now_ms);
        if !is_sticky_hit {
            matches!(state, PeekState::Clear)
        } else {
            !matches!(state, PeekState::HardBlock)
        }
    }

    pub fn is_admissible_peek_sticky(
        &self,
        account_id: &str,
        cohort: Cohort,
        is_sticky_hit: bool,
        now_ms: i64,
    ) -> bool {
        self.is_admissible_peek_sticky_with_rhythm(account_id, cohort, is_sticky_hit, true, now_ms)
    }

    pub fn admission_sticky_with_rhythm(
        &mut self,
        account_id: &str,
        cohort: Cohort,
        is_sticky_hit: bool,
        include_rhythm: bool,
        now_ms: i64,
    ) -> bool {
        if !include_rhythm {
            let cfg = self.cfg.clone();
            let entry = self.account_mut(account_id, cohort, now_ms);
            return match restricted_decide(&cfg, entry.restricted.as_ref(), now_ms) {
                RestrictedDecision::Blocked { .. } | RestrictedDecision::ProbeExhausted { .. } => {
                    false
                }
                RestrictedDecision::Probe => {
                    if let Some(state) = entry.restricted.as_mut() {
                        restricted_record_probe(&cfg, state, now_ms);
                    }
                    true
                }
                RestrictedDecision::Clear => true,
            };
        }
        self.admission_sticky(account_id, cohort, is_sticky_hit, now_ms)
    }

    pub fn admission_sticky(
        &mut self,
        account_id: &str,
        cohort: Cohort,
        is_sticky_hit: bool,
        now_ms: i64,
    ) -> bool {
        if !is_sticky_hit {
            return self.admission(account_id, cohort, now_ms);
        }
        let cfg = self.cfg.clone();
        let entry = self.account_mut(account_id, cohort, now_ms);
        rhythm_advance(&cfg, &mut entry.rhythm, now_ms);
        match restricted_decide(&cfg, entry.restricted.as_ref(), now_ms) {
            RestrictedDecision::Blocked { .. } | RestrictedDecision::ProbeExhausted { .. } => {
                return false;
            }
            RestrictedDecision::Probe => {
                if let Some(state) = entry.restricted.as_mut() {
                    restricted_record_probe(&cfg, state, now_ms);
                }
                return true;
            }
            RestrictedDecision::Clear => {}
        }
        let hard_ceiling = cfg.ceiling_for(cohort).saturating_mul(2);
        if hard_ceiling == 0 {
            return true;
        }
        let hour_start = now_ms - 3_600_000;
        let in_hour = entry
            .rhythm
            .attempt_log
            .iter()
            .filter(|t| **t > hour_start)
            .count() as u32;
        in_hour < hard_ceiling
    }

    pub fn admission(&mut self, account_id: &str, cohort: Cohort, now_ms: i64) -> bool {
        let cfg = self.cfg.clone();
        let entry = self.account_mut(account_id, cohort, now_ms);
        rhythm_advance(&cfg, &mut entry.rhythm, now_ms);
        match restricted_decide(&cfg, entry.restricted.as_ref(), now_ms) {
            RestrictedDecision::Blocked { .. } | RestrictedDecision::ProbeExhausted { .. } => {
                return false;
            }
            RestrictedDecision::Probe => {
                if let Some(state) = entry.restricted.as_mut() {
                    restricted_record_probe(&cfg, state, now_ms);
                }
                return true;
            }
            RestrictedDecision::Clear => {}
        }
        matches!(
            rhythm_decide(&cfg, cohort, &entry.rhythm, account_id, now_ms),
            RhythmDecision::Allowed
        )
    }

    pub fn record_attempt(
        &mut self,
        account_id: &str,
        provider: &str,
        cohort: Cohort,
        model: &str,
        restricted_hit: bool,
        now_ms: i64,
    ) -> Option<RestrictionEvent> {
        self.record_attempt_outcome(
            account_id,
            provider,
            cohort,
            model,
            restricted_hit,
            !restricted_hit,
            now_ms,
        )
    }

    pub fn record_attempt_outcome(
        &mut self,
        account_id: &str,
        provider: &str,
        cohort: Cohort,
        model: &str,
        restricted_hit: bool,
        attempt_succeeded: bool,
        now_ms: i64,
    ) -> Option<RestrictionEvent> {
        let is_target = provider.eq_ignore_ascii_case(&self.target_provider);
        self.share_window.push_back((now_ms, is_target));
        let window_start = now_ms - SHARE_WINDOW_MS;
        while self
            .share_window
            .front()
            .is_some_and(|(at, _)| *at <= window_start)
        {
            self.share_window.pop_front();
        }
        if !is_target || account_id.is_empty() {
            return None;
        }
        let cfg = self.cfg.clone();
        let mut event = None;
        let mut recovered_probes: Option<u32> = None;
        let entry_cohort;
        {
            let entry = self.account_mut(account_id, cohort, now_ms);
            entry_cohort = entry.cohort;
            rhythm_advance(&cfg, &mut entry.rhythm, now_ms);
            rhythm_record_attempt(&mut entry.rhythm, now_ms);
            let today = beijing::day_index(now_ms);
            let models_today = {
                if entry.models_day != today {
                    entry.models_day = today;
                    entry.models.clear();
                }
                if !model.is_empty() {
                    entry.models.insert(model.to_string());
                }
                entry.models.len() as u32
            };
            if restricted_hit {
                let attempts_prev_hour = entry.rhythm.attempt_log.len() as u32;
                entry.restricted = Some(RestrictedState::new(&cfg, now_ms));
                event = Some(RestrictionEvent {
                    account_id: account_id.to_string(),
                    at_ms: now_ms,
                    model: model.to_string(),
                    attempts_prev_hour,
                    models_prev_day: models_today,
                });
            } else if attempt_succeeded {
                recovered_probes =
                    restricted_record_probe_success(&cfg, &mut entry.restricted, now_ms);
                if recovered_probes.is_some() {
                    // The account just finished a full restriction cooldown (default 4h) and
                    // passed probes; start a fresh burst window instead of carrying a stale
                    // pre-restriction `burst_started_ms` into an immediate phantom rest.
                    entry.rhythm.phase = RhythmPhase::Burst;
                    entry.rhythm.burst_started_ms = now_ms;
                    entry.rhythm.rest_until_ms = 0;
                    entry.rhythm.attempts_in_burst = 0;
                }
            }
        }
        if let Some(count) = recovered_probes {
            logging::log(
                "[RestrictionGuard]",
                &format!(
                    "账号 {account_id} 探测恢复成功（{count} 次正常响应，模型 {model}），解除 restricted 休息态"
                ),
            );
        }
        let sample = AttemptSample {
            cohort: entry_cohort,
            restricted_hit,
            attempts_prev_hour: event.as_ref().map(|e| e.attempts_prev_hour).unwrap_or(0),
            models_prev_day: event.as_ref().map(|e| e.models_prev_day).unwrap_or(0),
        };
        self.samples.push_back(sample);
        if self.samples.len() > SAMPLE_LOG_LIMIT {
            self.samples.pop_front();
        }
        if let Some(event) = &event {
            self.share.record_event(now_ms);
            self.events.push_back(event.clone());
            if self.events.len() > EVENT_LOG_LIMIT {
                self.events.pop_front();
            }
        }
        event
    }

    pub fn share_allows(&mut self, now_ms: i64) -> bool {
        let cap = self.share.effective_cap_pct(&self.cfg, now_ms);
        let window_start = now_ms - SHARE_WINDOW_MS;
        let (mut target_count, mut total) = (0u64, 0u64);
        for (at, is_target) in self.share_window.iter() {
            if *at > window_start {
                total += 1;
                if *is_target {
                    target_count += 1;
                }
            }
        }
        share_allows(cap, target_count, total)
    }

    pub fn note_refresh(&mut self, account_id: &str, ok: bool, now_ms: i64) -> bool {
        if ok && !account_id.is_empty() {
            self.refresh_ok_at.insert(account_id.to_string(), now_ms);
        }
        self.refresh_log.push_back((now_ms, ok));
        let window_start = now_ms - REFRESH_WINDOW_MS;
        while self
            .refresh_log
            .front()
            .is_some_and(|(at, _)| *at <= window_start)
        {
            self.refresh_log.pop_front();
        }
        let total = self.refresh_log.len() as u32;
        let successes = self.refresh_log.iter().filter(|(_, ok)| *ok).count() as u32;
        let alert = refresh_health_alert(&self.cfg, successes, total);
        let rising = alert && !self.refresh_alert_active;
        self.refresh_alert_active = alert;
        rising
    }

    pub fn candidate_key(&mut self, account_id: &str, now_ms: i64) -> (u8, u32) {
        let freshness = balance_freshness(
            &self.cfg,
            self.refresh_ok_at.get(account_id).copied(),
            now_ms,
        );
        let models = self
            .accounts
            .get_mut(account_id)
            .map(|entry| entry.models_today(now_ms))
            .unwrap_or(0);
        candidate_key(freshness, models)
    }

    pub fn events(&self) -> Vec<RestrictionEvent> {
        self.events.iter().cloned().collect()
    }

    pub fn cohort_report(&self) -> HashMap<Cohort, CohortReport> {
        let samples: Vec<AttemptSample> = self.samples.iter().cloned().collect();
        cohort_report(&samples)
    }
}

/// Extract optional calibration cohort label (`raccoonCohort`) from an account record.
pub fn cohort_of(account: &Value) -> Cohort {
    account
        .get("raccoonCohort")
        .and_then(Value::as_str)
        .map(Cohort::parse)
        .unwrap_or(Cohort::Untagged)
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RestrictionProbeSummary {
    pub blocked: usize,
    pub probing: usize,
    pub probe_exhausted: usize,
}

/// Owned per-server restriction & rhythm guard controller (zero process-global singletons).
#[derive(Debug)]
pub struct RestrictionGuardController {
    target_provider: String,
    state: Mutex<GuardState>,
}

impl Default for RestrictionGuardController {
    fn default() -> Self {
        Self::new()
    }
}

impl RestrictionGuardController {
    pub fn new() -> Self {
        Self::with_provider("raccoon", RestrictionGuardConfig::default())
    }

    pub fn with_provider(
        target_provider: impl Into<String>,
        config: RestrictionGuardConfig,
    ) -> Self {
        let target = target_provider.into().trim().to_ascii_lowercase();
        Self {
            target_provider: target.clone(),
            state: Mutex::new(GuardState::with_provider(target, config)),
        }
    }

    pub fn target_provider(&self) -> &str {
        &self.target_provider
    }

    fn with_state<R>(&self, work: impl FnOnce(&mut GuardState) -> R) -> R {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        work(&mut guard)
    }

    pub fn admission_for_sticky_with_rhythm(
        &self,
        account: &Value,
        is_sticky_hit: bool,
        include_rhythm: bool,
        now_ms: i64,
    ) -> bool {
        if !routing::provider_of(account).eq_ignore_ascii_case(&self.target_provider) {
            return true;
        }
        let Some(id) = routing::account_id(account) else {
            return true;
        };
        let cohort = cohort_of(account);
        self.with_state(|state| {
            state.admission_sticky_with_rhythm(id, cohort, is_sticky_hit, include_rhythm, now_ms)
        })
    }

    pub fn admission_for_sticky(&self, account: &Value, is_sticky_hit: bool, now_ms: i64) -> bool {
        self.admission_for_sticky_with_rhythm(account, is_sticky_hit, true, now_ms)
    }

    pub fn admission_for(&self, account: &Value, now_ms: i64) -> bool {
        self.admission_for_sticky(account, false, now_ms)
    }

    pub fn admission_peek_for_sticky_with_rhythm(
        &self,
        account: &Value,
        is_sticky_hit: bool,
        include_rhythm: bool,
        now_ms: i64,
    ) -> bool {
        if !routing::provider_of(account).eq_ignore_ascii_case(&self.target_provider) {
            return true;
        }
        let Some(id) = routing::account_id(account) else {
            return true;
        };
        let cohort = cohort_of(account);
        self.with_state(|state| {
            state.is_admissible_peek_sticky_with_rhythm(
                id,
                cohort,
                is_sticky_hit,
                include_rhythm,
                now_ms,
            )
        })
    }

    pub fn admission_peek_for_sticky(
        &self,
        account: &Value,
        is_sticky_hit: bool,
        now_ms: i64,
    ) -> bool {
        self.admission_peek_for_sticky_with_rhythm(account, is_sticky_hit, true, now_ms)
    }

    pub fn admission_peek_for(&self, account: &Value, now_ms: i64) -> bool {
        self.admission_peek_for_sticky(account, false, now_ms)
    }

    pub(crate) fn partition_account_ids_for_providers_with_rhythm(
        &self,
        snapshot: &RoutingSnapshot,
        providers: &[&str],
        include_rhythm: bool,
        now_ms: i64,
    ) -> (HashSet<String>, HashSet<String>) {
        if !providers
            .iter()
            .any(|p| p.eq_ignore_ascii_case(&self.target_provider))
        {
            return (HashSet::new(), HashSet::new());
        }
        let Some(list) = snapshot.by_provider.get(&self.target_provider) else {
            return (HashSet::new(), HashSet::new());
        };
        self.with_state(|state| {
            let mut hard = HashSet::new();
            let mut soft = HashSet::new();
            for acc in list {
                if matches!(acc.get("enabled"), Some(Value::Bool(false))) {
                    continue;
                }
                let Some(id) = routing::account_id(acc) else {
                    continue;
                };
                match state.classify_peek_with_rhythm(id, cohort_of(acc), include_rhythm, now_ms) {
                    PeekState::Clear => {}
                    PeekState::SoftDrain => {
                        soft.insert(id.to_string());
                    }
                    PeekState::HardBlock => {
                        hard.insert(id.to_string());
                    }
                }
            }
            (hard, soft)
        })
    }

    pub(crate) fn partition_account_ids_for_providers(
        &self,
        snapshot: &RoutingSnapshot,
        providers: &[&str],
        now_ms: i64,
    ) -> (HashSet<String>, HashSet<String>) {
        self.partition_account_ids_for_providers_with_rhythm(snapshot, providers, true, now_ms)
    }

    pub fn is_share_narrowed(&self, now_ms: i64) -> bool {
        self.with_state(|state| {
            let _ = state.share.effective_cap_pct(&state.cfg, now_ms);
            state.share.narrowed
        })
    }

    #[cfg(test)]
    pub(crate) fn blocked_account_ids_for_providers(
        &self,
        snapshot: &RoutingSnapshot,
        providers: &[&str],
        now_ms: i64,
    ) -> HashSet<String> {
        let (mut hard, soft) = self.partition_account_ids_for_providers(snapshot, providers, now_ms);
        hard.extend(soft);
        hard
    }

    pub fn note_attempt(
        &self,
        account_id: &str,
        provider: &str,
        cohort: Cohort,
        model: &str,
        error_text: Option<&str>,
        now_ms: i64,
    ) -> Option<RestrictionEvent> {
        let restricted_hit = provider.eq_ignore_ascii_case(&self.target_provider)
            && error_text.is_some_and(detect_restriction);
        let attempt_succeeded = !restricted_hit && error_text.is_none();
        self.with_state(|state| {
            state.record_attempt_outcome(
                account_id,
                provider,
                cohort,
                model,
                restricted_hit,
                attempt_succeeded,
                now_ms,
            )
        })
    }

    pub(crate) fn probe_provider(
        &self,
        provider: &str,
        eligible_ids: &HashSet<&str>,
        now_ms: i64,
    ) -> RestrictionProbeSummary {
        if !provider.eq_ignore_ascii_case(&self.target_provider) || eligible_ids.is_empty() {
            return RestrictionProbeSummary::default();
        }
        self.with_state(|state| {
            let mut summary = RestrictionProbeSummary::default();
            for &id in eligible_ids {
                let Some(entry) = state.accounts.get(id) else {
                    continue;
                };
                match restricted_decide(&state.cfg, entry.restricted.as_ref(), now_ms) {
                    RestrictedDecision::Clear => {}
                    RestrictedDecision::Blocked { .. } => summary.blocked += 1,
                    RestrictedDecision::Probe => summary.probing += 1,
                    RestrictedDecision::ProbeExhausted { .. } => summary.probe_exhausted += 1,
                }
            }
            summary
        })
    }

    pub fn share_allows_group(&self, now_ms: i64) -> bool {
        self.with_state(|state| state.share_allows(now_ms))
    }

    pub fn note_refresh_result(&self, account_id: &str, ok: bool, now_ms: i64) {
        let rising = self.with_state(|state| state.note_refresh(account_id, ok, now_ms));
        if rising {
            logging::log(
                "[RestrictionGuard]",
                "全池余额刷新成功率（滚动 15 分钟）跌破告警线，疑似余额链冻结——只告警，未动路由",
            );
        }
    }

    pub fn candidate_key_for(&self, account_id: &str, now_ms: i64) -> (u8, u32) {
        self.with_state(|state| state.candidate_key(account_id, now_ms))
    }

    #[cfg(test)]
    pub(crate) fn probe_used_for_test(&self, account_id: &str) -> Option<u32> {
        self.with_state(|state| {
            state
                .accounts
                .get(account_id)
                .and_then(|entry| entry.restricted.as_ref().map(|r| r.probe_used))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> RestrictionGuardConfig {
        RestrictionGuardConfig::default()
    }

    #[test]
    fn jitter_is_deterministic_and_bounded() {
        let c = cfg();
        let a = periodic_jitter_ms(&c, "raccoon-account-aaa", 7);
        let b = periodic_jitter_ms(&c, "raccoon-account-aaa", 7);
        assert_eq!(a, b);
        assert!(a >= 0 && a < c.periodic_jitter_max_ms);
        assert!(c.periodic_jitter_max_ms < c.stale_after_ms / 2);
        let p1 = phase_offset_ms(&c, "raccoon-account-aaa");
        let p2 = phase_offset_ms(&c, "raccoon-account-bbb");
        assert!(p1 >= 0 && p1 < c.phase_spread_ms);
        assert!(p2 >= 0 && p2 < c.phase_spread_ms);
    }

    #[test]
    fn rhythm_burst_then_rest() {
        let c = cfg();
        let mut st = RhythmState::new();
        let acct = "raccoon-account-aaa";
        rhythm_advance(&c, &mut st, 1_000);
        assert_eq!(
            rhythm_decide(&c, Cohort::Untagged, &st, acct, 1_000),
            RhythmDecision::Allowed
        );
        rhythm_record_attempt(&mut st, 1_000);
        match rhythm_decide(&c, Cohort::Untagged, &st, acct, 1_500) {
            RhythmDecision::TooSoon { wait_ms } => assert!(wait_ms > 0),
            other => panic!("expected TooSoon, got {other:?}"),
        }
        let after_burst = 1_000 + c.burst_window_ms + 1;
        rhythm_advance(&c, &mut st, after_burst);
        assert_eq!(st.phase, RhythmPhase::Rest);
        match rhythm_decide(&c, Cohort::Untagged, &st, acct, after_burst) {
            RhythmDecision::Resting { until_ms } => {
                assert_eq!(until_ms, after_burst + c.rest_window_ms)
            }
            other => panic!("expected Resting, got {other:?}"),
        }
        let after_rest = after_burst + c.rest_window_ms;
        rhythm_advance(&c, &mut st, after_rest);
        assert_eq!(st.phase, RhythmPhase::Burst);
        assert_eq!(
            rhythm_decide(&c, Cohort::Untagged, &st, acct, after_rest + 10_000),
            RhythmDecision::Allowed
        );
    }

    #[test]
    fn rhythm_ceiling_by_cohort() {
        let c = cfg();
        let acct = "raccoon-account-ccc";
        let mut st = RhythmState::new();
        for i in 0..30i64 {
            st.attempt_log.push(10_000 + i);
        }
        assert_eq!(
            rhythm_decide(&c, Cohort::LowCeiling, &st, acct, 20_000),
            RhythmDecision::CeilingReached
        );
        assert_eq!(
            rhythm_decide(&c, Cohort::HighCeiling, &st, acct, 20_000),
            RhythmDecision::Allowed
        );
    }

    #[test]
    fn restriction_signature_detection() {
        assert!(detect_restriction(
            r#"{"code":200109,"msg":"账号已临时限制使用"}"#
        ));
        assert!(detect_restriction("模型调用功能已暂时受限，请稍后再试"));
        assert!(!detect_restriction(r#"{"code":0,"data":{}}"#));
        assert!(!detect_restriction("积分余额不足"));
    }

    #[test]
    fn restricted_blocks_then_probes() {
        let c = cfg();
        let t0 = 1_000_000i64;
        let mut st = RestrictedState::new(&c, t0);
        assert_eq!(
            restricted_decide(&c, Some(&st), t0 + 60_000),
            RestrictedDecision::Blocked {
                until_ms: t0 + c.restricted_default_ms
            }
        );
        let t1 = t0 + c.restricted_default_ms;
        assert_eq!(restricted_decide(&c, Some(&st), t1), RestrictedDecision::Probe);
        for i in 0..c.probe_quota {
            restricted_record_probe(&c, &mut st, t1 + i64::from(i) * 1_000);
        }
        match restricted_decide(&c, Some(&st), t1 + 5_000) {
            RestrictedDecision::ProbeExhausted { .. } => {}
            other => panic!("expected ProbeExhausted, got {other:?}"),
        }
        assert_eq!(
            restricted_decide(&c, Some(&st), t1 + c.probe_window_ms + 1),
            RestrictedDecision::Probe
        );
        assert_eq!(restricted_decide(&c, None, t1), RestrictedDecision::Clear);
    }

    #[test]
    fn share_gate_narrows_and_recovers() {
        let c = cfg();
        let mut gate = ShareGate::new();
        let t0 = 10_000_000i64;
        assert_eq!(gate.effective_cap_pct(&c, t0), 70);
        for i in 0..5i64 {
            gate.record_event(t0 + i * 1_000);
        }
        assert_eq!(gate.effective_cap_pct(&c, t0 + 10_000), 30);
        assert!(gate.narrowed);
        let t1 = t0 + 3_600_000 + 60_000;
        assert_eq!(gate.effective_cap_pct(&c, t1), 30);
        assert_eq!(gate.effective_cap_pct(&c, t1 + c.health_recover_ms + 1), 70);
        assert!(!gate.narrowed);
        assert!(share_allows(70, 69, 100));
        assert!(!share_allows(70, 70, 100));
        assert!(share_allows(70, 5, 0));
    }

    #[test]
    fn stale_balance_rules() {
        let c = cfg();
        let now = 10_000_000i64;
        assert_eq!(
            balance_freshness(&c, Some(now - 60_000), now),
            BalanceFreshness::Fresh
        );
        assert_eq!(
            balance_freshness(&c, Some(now - c.stale_after_ms - 1), now),
            BalanceFreshness::Stale
        );
        assert_eq!(balance_freshness(&c, None, now), BalanceFreshness::Unknown);
        assert!(freshness_rank(BalanceFreshness::Fresh) < freshness_rank(BalanceFreshness::Stale));
        assert!(candidate_key(BalanceFreshness::Fresh, 9) < candidate_key(BalanceFreshness::Stale, 0));
        assert!(candidate_key(BalanceFreshness::Fresh, 1) < candidate_key(BalanceFreshness::Fresh, 3));
        assert!(!refresh_health_alert(&c, 0, 5));
        assert!(refresh_health_alert(&c, 4, 20));
        assert!(!refresh_health_alert(&c, 18, 20));
    }

    #[test]
    fn variety_prefers_fewer_models() {
        assert_eq!(variety_order(1, 3), Ordering::Less);
        assert_eq!(variety_order(3, 1), Ordering::Greater);
        assert_eq!(variety_order(2, 2), Ordering::Equal);
    }

    #[test]
    fn cohort_reporting() {
        let samples = vec![
            AttemptSample {
                cohort: Cohort::LowCeiling,
                restricted_hit: false,
                attempts_prev_hour: 0,
                models_prev_day: 0,
            },
            AttemptSample {
                cohort: Cohort::LowCeiling,
                restricted_hit: true,
                attempts_prev_hour: 28,
                models_prev_day: 1,
            },
            AttemptSample {
                cohort: Cohort::HighCeiling,
                restricted_hit: false,
                attempts_prev_hour: 0,
                models_prev_day: 0,
            },
            AttemptSample {
                cohort: Cohort::HighCeiling,
                restricted_hit: true,
                attempts_prev_hour: 57,
                models_prev_day: 2,
            },
        ];
        let report = cohort_report(&samples);
        let low = &report[&Cohort::LowCeiling];
        assert_eq!(low.attempts, 2);
        assert_eq!(low.restrictions, 1);
        assert_eq!(low.restriction_profiles, vec![(28, 1)]);
        let high = &report[&Cohort::HighCeiling];
        assert_eq!(high.attempts, 2);
        assert_eq!(high.restriction_profiles, vec![(57, 2)]);
        assert_eq!(Cohort::parse("low-ceiling"), Cohort::LowCeiling);
        assert_eq!(Cohort::parse("whatever"), Cohort::Untagged);
    }

    #[test]
    fn admission_blocks_during_rest_and_ceiling() {
        let mut state = GuardState::new(cfg());
        let t0 = 1_000_000_000_000;
        for i in 0..30 {
            assert!(state.admission("acc-1", Cohort::LowCeiling, t0 + i * 6_000));
            state.record_attempt("acc-1", "raccoon", Cohort::LowCeiling, "m", false, t0 + i * 6_000);
        }
        assert!(!state.admission("acc-1", Cohort::LowCeiling, t0 + 200_000));
        assert!(state.admission("acc-1", Cohort::HighCeiling, t0 + 200_000));
    }

    #[test]
    fn restriction_sets_state_and_blocks_until_probe() {
        let mut state = GuardState::new(cfg());
        let t0 = 1_000_000_000_000;
        let event = state
            .record_attempt("acc-2", "raccoon", Cohort::Untagged, "deepseek-v4", true, t0)
            .expect("restriction signature must emit event");
        assert_eq!(event.account_id, "acc-2");
        assert_eq!(event.attempts_prev_hour, 1);
        assert!(!state.admission("acc-2", Cohort::Untagged, t0 + 60_000));
        assert!(state.admission("acc-2", Cohort::Untagged, t0 + 4 * 3_600_000 + 1));
        assert_eq!(state.events().len(), 1);
    }

    #[test]
    fn share_gate_blocks_after_cap_and_narrows_on_health_events() {
        let mut state = GuardState::new(cfg());
        let t0 = 1_000_000_000_000;
        for i in 0..7 {
            state.record_attempt("r", "raccoon", Cohort::Untagged, "deepseek", false, t0 + i);
        }
        for i in 0..3 {
            state.record_attempt("l", "loomy", Cohort::Untagged, "deepseek", false, t0 + 100 + i);
        }
        assert!(!state.share_allows(t0 + 200));

        let mut state2 = GuardState::new(cfg());
        for i in 0..5 {
            state2.record_attempt("r", "raccoon", Cohort::Untagged, "deepseek", true, t0 + i * 1_000);
        }
        for i in 0..10 {
            state2.record_attempt("l", "loomy", Cohort::Untagged, "deepseek", false, t0 + 100_000 + i);
        }
        assert!(!state2.share_allows(t0 + 200_000));
    }

    #[test]
    fn refresh_alert_rising_edge_only_and_freshness_key() {
        let mut state = GuardState::new(cfg());
        let t0 = 1_000_000_000_000;
        for _ in 0..5 {
            assert!(!state.note_refresh("a", false, t0));
        }
        let mut rose = false;
        for _ in 0..5 {
            rose |= state.note_refresh("a", false, t0);
        }
        assert!(rose);
        assert!(!state.note_refresh("a", false, t0));

        state.note_refresh("fresh-acc", true, t0);
        assert_eq!(state.candidate_key("fresh-acc", t0).0, 0);
        assert_eq!(state.candidate_key("never-acc", t0).0, 1);
        assert_eq!(state.candidate_key("fresh-acc", t0 + 31 * 60_000).0, 1);
    }

    #[test]
    fn models_today_counts_distinct_and_resets_next_day() {
        let mut state = GuardState::new(cfg());
        let t0 = 1_000_000_000_000;
        state.record_attempt("acc-3", "raccoon", Cohort::Untagged, "deepseek", false, t0);
        state.record_attempt("acc-3", "raccoon", Cohort::Untagged, "deepseek", false, t0 + 1_000);
        state.record_attempt("acc-3", "raccoon", Cohort::Untagged, "kimi", false, t0 + 2_000);
        assert_eq!(state.candidate_key("acc-3", t0 + 3_000).1, 2);
        let next_day = t0 + 86_400_000;
        assert_eq!(state.candidate_key("acc-3", next_day).1, 0);
    }

    #[test]
    fn peek_does_not_consume_probe_quota_and_respects_rest_burst_ceiling() {
        let c = cfg();
        let ctrl = RestrictionGuardController::new();
        let t0 = 1_000_000_000_000i64;
        let acc_probe = serde_json::json!({ "id": "acc-probe", "provider": "raccoon" });

        ctrl.note_attempt("acc-probe", "raccoon", Cohort::Untagged, "m", Some("200109"), t0);
        assert!(!ctrl.admission_peek_for(&acc_probe, t0 + 60_000));
        let probe_at = t0 + c.restricted_default_ms + 1;
        for _ in 0..10 {
            assert!(ctrl.admission_peek_for(&acc_probe, probe_at));
        }
        assert_eq!(ctrl.probe_used_for_test("acc-probe"), Some(0));
        for _ in 0..c.probe_quota {
            assert!(ctrl.admission_for(&acc_probe, probe_at));
        }
        assert!(!ctrl.admission_peek_for(&acc_probe, probe_at + 1));

        let acc_burst = serde_json::json!({ "id": "acc-burst", "provider": "raccoon" });
        ctrl.note_attempt("acc-burst", "raccoon", Cohort::Untagged, "m", None, t0);
        assert!(!ctrl.admission_peek_for(&acc_burst, t0 + c.burst_window_ms + 1));
    }

    #[test]
    fn sticky_survives_rest_interval_and_soft_ceiling_until_restricted_or_runaway() {
        let c = cfg();
        let mut state = GuardState::new(c.clone());
        let t0 = 1_000_000_000_000i64;

        state.record_attempt("rc-rest", "raccoon", Cohort::Untagged, "m", false, t0);
        let at_rest = t0 + c.burst_window_ms + 1;
        assert_eq!(
            state.classify_peek("rc-rest", Cohort::Untagged, at_rest),
            PeekState::SoftDrain
        );
        assert!(!state.admission("rc-rest", Cohort::Untagged, at_rest));
        assert!(state.is_admissible_peek_sticky("rc-rest", Cohort::Untagged, true, at_rest));
        assert!(state.admission_sticky("rc-rest", Cohort::Untagged, true, at_rest));

        for i in 0..c.ceiling_default_per_hour {
            state.record_attempt(
                "rc-ceil",
                "raccoon",
                Cohort::Untagged,
                "m",
                false,
                t0 + i64::from(i) * 1_000,
            );
        }
        let at_soft = t0 + i64::from(c.ceiling_default_per_hour) * 1_000 + 1;
        assert_eq!(
            state.classify_peek("rc-ceil", Cohort::Untagged, at_soft),
            PeekState::SoftDrain
        );
        assert!(!state.is_admissible_peek("rc-ceil", Cohort::Untagged, at_soft));
        assert!(state.is_admissible_peek_sticky("rc-ceil", Cohort::Untagged, true, at_soft));
        assert!(state.admission_sticky("rc-ceil", Cohort::Untagged, true, at_soft));

        for i in c.ceiling_default_per_hour..(c.ceiling_default_per_hour * 2) {
            state.record_attempt(
                "rc-ceil",
                "raccoon",
                Cohort::Untagged,
                "m",
                false,
                t0 + i64::from(i) * 1_000,
            );
        }
        let at_hard = t0 + i64::from(c.ceiling_default_per_hour * 2) * 1_000 + 1;
        assert_eq!(
            state.classify_peek("rc-ceil", Cohort::Untagged, at_hard),
            PeekState::HardBlock
        );
        assert!(!state.is_admissible_peek_sticky("rc-ceil", Cohort::Untagged, true, at_hard));
        assert!(!state.admission_sticky("rc-ceil", Cohort::Untagged, true, at_hard));

        state.record_attempt("rc-200109", "raccoon", Cohort::Untagged, "m", true, t0);
        assert_eq!(
            state.classify_peek("rc-200109", Cohort::Untagged, t0 + 1_000),
            PeekState::HardBlock
        );
        assert!(!state.admission_sticky("rc-200109", Cohort::Untagged, true, t0 + 1_000));
    }

    #[test]
    fn restricted_recovers_after_probe_successes_and_exits_probe_limbo() {
        let c = cfg();
        let ctrl = RestrictionGuardController::new();
        let acc = serde_json::json!({ "id": "acc-recover", "provider": "raccoon" });
        let t0 = 1_000_000_000_000i64;

        // 1) Trigger 200109 -> blocked for 4 hours.
        ctrl.note_attempt("acc-recover", "raccoon", Cohort::Untagged, "m", Some("200109"), t0);
        assert!(!ctrl.admission_for_sticky_with_rhythm(&acc, false, false, t0 + 60_000));

        // 2) After 4h cooldown, enter probe phase and admit probe 1 & 2.
        let t_probe = t0 + c.restricted_default_ms + 1_000;
        assert!(ctrl.admission_for_sticky_with_rhythm(&acc, false, false, t_probe));
        ctrl.note_attempt("acc-recover", "raccoon", Cohort::Untagged, "m", None, t_probe + 500);
        // After 1st success (below probe_recover_successes=2), still in restricted probe state.
        assert_eq!(ctrl.probe_used_for_test("acc-recover"), Some(1));

        // 3) 2nd probe succeeds -> restricted state must be cleared back to None!
        assert!(ctrl.admission_for_sticky_with_rhythm(&acc, false, false, t_probe + 2_000));
        ctrl.note_attempt("acc-recover", "raccoon", Cohort::Untagged, "m", None, t_probe + 2_500);
        assert_eq!(ctrl.probe_used_for_test("acc-recover"), None);

        // 4) Subsequent admissions well beyond probe_quota (3) must keep succeeding without 30m lock!
        for i in 0..10 {
            assert!(
                ctrl.admission_for_sticky_with_rhythm(&acc, false, false, t_probe + 5_000 + i * 1_000),
                "account should stay unlocked after probe recovery (iter {i})"
            );
        }
    }

    #[test]
    fn inflight_success_during_block_window_does_not_clear_restriction() {
        let ctrl = RestrictionGuardController::new();
        let acc = serde_json::json!({ "id": "acc-inflight", "provider": "raccoon" });
        let t0 = 1_000_000_000_000i64;

        ctrl.note_attempt("acc-inflight", "raccoon", Cohort::Untagged, "m", Some("200109"), t0);
        // Simulate concurrent requests started before t0 finishing cleanly during the 4h block.
        for i in 1..=5 {
            ctrl.note_attempt("acc-inflight", "raccoon", Cohort::Untagged, "m", None, t0 + i * 1_000);
        }
        assert!(
            !ctrl.admission_peek_for_sticky_with_rhythm(&acc, false, false, t0 + 60_000),
            "in-flight completions before until_ms must not clear 4h restriction"
        );
        assert_eq!(ctrl.probe_used_for_test("acc-inflight"), Some(0));
    }

    #[test]
    fn non_restriction_error_during_probe_does_not_recover_or_reset_block() {
        let c = cfg();
        let ctrl = RestrictionGuardController::new();
        let acc = serde_json::json!({ "id": "acc-err-probe", "provider": "raccoon" });
        let t0 = 1_000_000_000_000i64;

        ctrl.note_attempt("acc-err-probe", "raccoon", Cohort::Untagged, "m", Some("200109"), t0);
        let t_probe = t0 + c.restricted_default_ms + 1_000;

        // Probe 1 hits transient 502 (not 200109, not success) -> neither recovers nor resets 4h block.
        assert!(ctrl.admission_for_sticky_with_rhythm(&acc, false, false, t_probe));
        ctrl.note_attempt(
            "acc-err-probe",
            "raccoon",
            Cohort::Untagged,
            "m",
            Some("upstream 502 bad gateway"),
            t_probe + 500,
        );
        assert_eq!(ctrl.probe_used_for_test("acc-err-probe"), Some(1));
        assert!(
            ctrl.admission_peek_for_sticky_with_rhythm(&acc, false, false, t_probe + 1_000),
            "transient error must not re-enter 4h block"
        );

        // Probes 2 & 3 succeed -> clears restriction cleanly.
        assert!(ctrl.admission_for_sticky_with_rhythm(&acc, false, false, t_probe + 2_000));
        ctrl.note_attempt("acc-err-probe", "raccoon", Cohort::Untagged, "m", None, t_probe + 2_500);
        assert_eq!(ctrl.probe_used_for_test("acc-err-probe"), Some(2));

        assert!(ctrl.admission_for_sticky_with_rhythm(&acc, false, false, t_probe + 3_000));
        ctrl.note_attempt("acc-err-probe", "raccoon", Cohort::Untagged, "m", None, t_probe + 3_500);
        assert_eq!(ctrl.probe_used_for_test("acc-err-probe"), None);
    }

    #[test]
    fn repeated_200109_during_probe_restarts_block_and_resets_probe_successes() {
        let c = cfg();
        let ctrl = RestrictionGuardController::new();
        let acc = serde_json::json!({ "id": "acc-relapse", "provider": "raccoon" });
        let t0 = 1_000_000_000_000i64;

        ctrl.note_attempt("acc-relapse", "raccoon", Cohort::Untagged, "m", Some("200109"), t0);
        let t_probe = t0 + c.restricted_default_ms + 1_000;

        // 1st probe succeeds (probe_successes = 1), 2nd probe hits 200109 again!
        assert!(ctrl.admission_for_sticky_with_rhythm(&acc, false, false, t_probe));
        ctrl.note_attempt("acc-relapse", "raccoon", Cohort::Untagged, "m", None, t_probe + 500);
        assert!(ctrl.admission_for_sticky_with_rhythm(&acc, false, false, t_probe + 1_000));
        ctrl.note_attempt(
            "acc-relapse",
            "raccoon",
            Cohort::Untagged,
            "m",
            Some("200109"),
            t_probe + 1_500,
        );
        // Must be hard-blocked for a fresh 4 hours.
        assert!(!ctrl.admission_peek_for_sticky_with_rhythm(&acc, false, false, t_probe + 60_000));

        // After the second 4h cooldown, needs full probe_recover_successes (2) again, not 1.
        let t_probe2 = t_probe + 1_500 + c.restricted_default_ms + 1_000;
        assert!(ctrl.admission_for_sticky_with_rhythm(&acc, false, false, t_probe2));
        ctrl.note_attempt("acc-relapse", "raccoon", Cohort::Untagged, "m", None, t_probe2 + 500);
        assert_eq!(ctrl.probe_used_for_test("acc-relapse"), Some(1));
        assert!(ctrl.admission_for_sticky_with_rhythm(&acc, false, false, t_probe2 + 1_000));
        ctrl.note_attempt("acc-relapse", "raccoon", Cohort::Untagged, "m", None, t_probe2 + 1_500);
        assert_eq!(ctrl.probe_used_for_test("acc-relapse"), None);
    }
}
