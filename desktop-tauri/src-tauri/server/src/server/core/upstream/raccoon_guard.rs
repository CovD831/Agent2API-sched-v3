//! 小浣熊（raccoon）调度加固一期 R1–R5 的**纯逻辑层**。
//!
//! 本模块只做无副作用的判定与状态转移：不读库、不发请求、不碰其他
//! provider。接线层（rotate / scheduler_bridge / error_policy 调用方）
//! 负责把真实 attempt 流喂进来、把判定结果落到选号与落账上。
//! 规格：hk-monitor/raccoon-scheduling-hardening-spec-20261201.md 一期。
//!
//! 硬约束（同 upstream/mod.rs）：release 是 panic=abort，本模块
//! 非测试代码绝不 unwrap/expect/panic；抖动用账号 id 哈希做种子，
//! 不用系统随机源，保证行为可复现、可测。

use std::cmp::Ordering;
use std::collections::HashMap;

// ── 参数 ─────────────────────────────────────────────────────────────

/// 200109 标定 cohort（R5）。天花板按 cohort 取值，一次只变一个变量。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Cohort {
    /// 低天花板组（标定基线）。
    LowCeiling,
    /// 高天花板组（对照组）。
    HighCeiling,
    /// 未打标（用缺省天花板）。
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

/// 全部可配参数，初始值保守（试点期按 R5 cohort 标定再定版）。
#[derive(Clone, Debug)]
pub struct RaccoonGuardConfig {
    // R1 节律整形
    /// 爆发窗长度：窗内允许 maxConcurrent 打满。
    pub burst_window_ms: i64,
    /// 休息窗长度：爆发窗用满后必须休息的时长。
    pub rest_window_ms: i64,
    /// 速率天花板（次/小时）：低天花板 cohort。
    pub ceiling_low_per_hour: u32,
    /// 速率天花板（次/小时）：高天花板 cohort。
    pub ceiling_high_per_hour: u32,
    /// 速率天花板（次/小时）：未打标缺省。
    pub ceiling_default_per_hour: u32,
    /// 同号相邻 attempt 最小间隔（毫秒），另加抖动。
    pub min_interval_ms: i64,
    /// 请求间隔随机抖动上限（毫秒），按号哈希确定性生成。
    pub jitter_max_ms: i64,
    /// 逐号作息相位偏移的散布范围（毫秒）：相位 = hash(号) % 本值。
    pub phase_spread_ms: i64,
    /// 周期动作（轮询/签到）逐号抖动上限（毫秒）。
    /// 约束：必须 < stale_after_ms / 2，保证正常数据龄不被抖出阈值（R4）。
    pub periodic_jitter_max_ms: i64,
    // R3 受限隔离＋份额闸门
    /// restricted 休息态缺省时长（上游只说「几小时」时用）。
    pub restricted_default_ms: i64,
    /// restricted 到期后的试探配额（窗内最多放行的 attempt 数）。
    pub probe_quota: u32,
    /// 试探窗长度。
    pub probe_window_ms: i64,
    /// 全池 1h 200109 计数达此值 → 份额收窄。
    pub health_threshold_per_hour: u32,
    /// 收窄后份额上限（百分比）。
    pub health_narrowed_share_pct: u32,
    /// 恢复条件：计数连续低于阈值的时长。
    pub health_recover_ms: i64,
    /// raccoon 在档内 attempt 份额软上限（百分比），保第二条腿温热。
    pub share_cap_pct: u32,
    // R4 陈旧余额
    /// usage 数据龄阈值，超过视为余额未知。
    pub stale_after_ms: i64,
    /// 全池刷新成功率告警阈值（百分比），低于只告警不动路由。
    pub refresh_alert_below_pct: u32,
    /// 刷新成功率统计的最小样本数（不足不判，避免小样本误报）。
    pub refresh_alert_min_samples: u32,
}

impl Default for RaccoonGuardConfig {
    fn default() -> Self {
        RaccoonGuardConfig {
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

impl RaccoonGuardConfig {
    pub fn ceiling_for(&self, cohort: Cohort) -> u32 {
        match cohort {
            Cohort::LowCeiling => self.ceiling_low_per_hour,
            Cohort::HighCeiling => self.ceiling_high_per_hour,
            Cohort::Untagged => self.ceiling_default_per_hour,
        }
    }
}

// ── 确定性哈希与抖动 ─────────────────────────────────────────────────

/// FNV-1a 64 位：只用于逐号相位/抖动种子，不作安全用途。
pub fn account_seed(account_id: &str) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in account_id.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

/// 逐号作息相位偏移（毫秒，落在 [0, phase_spread_ms)）。
pub fn phase_offset_ms(cfg: &RaccoonGuardConfig, account_id: &str) -> i64 {
    if cfg.phase_spread_ms <= 0 {
        return 0;
    }
    (account_seed(account_id) % (cfg.phase_spread_ms as u64)) as i64
}

/// 周期动作逐号抖动（毫秒）。与 R4 的约束关系见 config 注释。
pub fn periodic_jitter_ms(cfg: &RaccoonGuardConfig, account_id: &str, slot: i64) -> i64 {
    if cfg.periodic_jitter_max_ms <= 0 {
        return 0;
    }
    let mixed = account_seed(account_id) ^ (slot as u64).wrapping_mul(0x9e3779b97f4a7c15);
    (mixed % (cfg.periodic_jitter_max_ms as u64)) as i64
}

/// 第 n 次 attempt 的间隔抖动（毫秒，确定性伪随机）。
fn interval_jitter_ms(cfg: &RaccoonGuardConfig, account_id: &str, attempt_index: u64) -> i64 {
    if cfg.jitter_max_ms <= 0 {
        return 0;
    }
    let mixed = account_seed(account_id) ^ attempt_index.wrapping_mul(0x2545F4914F6CDD1D);
    (mixed % (cfg.jitter_max_ms as u64)) as i64
}

// ── R1 节律状态机 ────────────────────────────────────────────────────

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RhythmPhase {
    Burst,
    Rest,
}

/// 单号节律状态（接线层按号持有，attempt 前后各调一次）。
#[derive(Clone, Debug)]
pub struct RhythmState {
    pub phase: RhythmPhase,
    /// 当前爆发窗起始时刻；Rest 时无意义。
    pub burst_started_ms: i64,
    /// 当前休息窗结束时刻；Burst 时为 0。
    pub rest_until_ms: i64,
    /// 本爆发窗内 attempt 数。
    pub attempts_in_burst: u32,
    /// 滚动 1 小时 attempt 时刻（升序），用于天花板判定。
    pub attempt_log: Vec<i64>,
    /// 上次 attempt 时刻；0 = 从未。
    pub last_attempt_ms: i64,
    /// 累计 attempt 数（抖动种子用）。
    pub attempt_index: u64,
}

impl RhythmState {
    pub fn new() -> RhythmState {
        RhythmState {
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
        RhythmState::new()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RhythmDecision {
    /// 可立即发起。
    Allowed,
    /// 在休息窗内，rest_until_ms 之前零 attempt。
    Resting { until_ms: i64 },
    /// 滚动 1 小时 attempt 已达 cohort 天花板。
    CeilingReached,
    /// 距上次 attempt 太近，还需等待 wait_ms。
    TooSoon { wait_ms: i64 },
}

/// attempt 准入判定（纯函数式：只读状态，转移由 record_attempt 与
/// advance_phase 完成，接线层在每次判定前先调 advance_phase）。
pub fn rhythm_decide(
    cfg: &RaccoonGuardConfig,
    cohort: Cohort,
    state: &RhythmState,
    account_id: &str,
    now_ms: i64,
) -> RhythmDecision {
    if state.phase == RhythmPhase::Rest && now_ms < state.rest_until_ms {
        return RhythmDecision::Resting { until_ms: state.rest_until_ms };
    }
    let hour_start = now_ms - 3_600_000;
    let in_hour = state.attempt_log.iter().filter(|t| **t > hour_start).count() as u32;
    if in_hour >= cfg.ceiling_for(cohort) {
        return RhythmDecision::CeilingReached;
    }
    if state.last_attempt_ms > 0 {
        let gap = cfg.min_interval_ms + interval_jitter_ms(cfg, account_id, state.attempt_index);
        let earliest = state.last_attempt_ms + gap;
        if now_ms < earliest {
            return RhythmDecision::TooSoon { wait_ms: earliest - now_ms };
        }
    }
    RhythmDecision::Allowed
}

/// 推进相位：休息到期回爆发；爆发窗满且窗内有 attempt → 进休息窗。
pub fn rhythm_advance(cfg: &RaccoonGuardConfig, state: &mut RhythmState, now_ms: i64) {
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

/// 记一次真实 attempt（接线层在准入通过、请求发出时调用）。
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

// ── R3 签名识别 / restricted / 份额闸门 ─────────────────────────────

/// 200109 与「模型调用功能已暂时受限」两类签名识别。
/// 入参为响应/错误体的文本形态（接线层负责把 body 序列化成字符串）。
pub fn detect_restriction(body_text: &str) -> bool {
    body_text.contains("200109") || body_text.contains("模型调用功能已暂时受限")
}

/// 受限事件落账记录（R3 落账＋R5 标定共用）。
#[derive(Clone, Debug, PartialEq)]
pub struct RestrictionEvent {
    pub account_id: String,
    pub at_ms: i64,
    pub model: String,
    /// 事发前 1 小时该号 attempt 数。
    pub attempts_prev_hour: u32,
    /// 事发前滚动日窗该号已承接模型种数（R5 画像用）。
    pub models_prev_day: u32,
}

/// 单号 restricted 状态：到期前零 attempt，到期后试探配额内放行。
#[derive(Clone, Debug)]
pub struct RestrictedState {
    pub until_ms: i64,
    pub probe_window_started_ms: i64,
    pub probe_used: u32,
}

impl RestrictedState {
    pub fn new(cfg: &RaccoonGuardConfig, now_ms: i64) -> RestrictedState {
        RestrictedState {
            until_ms: now_ms + cfg.restricted_default_ms,
            probe_window_started_ms: 0,
            probe_used: 0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RestrictedDecision {
    /// 未受限或试探成功已完全复出。
    Clear,
    /// 受限期内，零 attempt。
    Blocked { until_ms: i64 },
    /// 到期试探中，本次放行（计入试探配额）。
    Probe,
    /// 试探配额用尽，等下一试探窗。
    ProbeExhausted { next_probe_ms: i64 },
}

/// restricted 准入判定。试探放行时接线层须调 restricted_record_probe。
pub fn restricted_decide(
    cfg: &RaccoonGuardConfig,
    state: Option<&RestrictedState>,
    now_ms: i64,
) -> RestrictedDecision {
    let Some(st) = state else {
        return RestrictedDecision::Clear;
    };
    if now_ms < st.until_ms {
        return RestrictedDecision::Blocked { until_ms: st.until_ms };
    }
    if st.probe_window_started_ms == 0 || now_ms - st.probe_window_started_ms >= cfg.probe_window_ms {
        return RestrictedDecision::Probe;
    }
    if st.probe_used < cfg.probe_quota {
        return RestrictedDecision::Probe;
    }
    RestrictedDecision::ProbeExhausted {
        next_probe_ms: st.probe_window_started_ms + cfg.probe_window_ms,
    }
}

/// 记一次试探放行（新窗重置计数）。
pub fn restricted_record_probe(cfg: &RaccoonGuardConfig, state: &mut RestrictedState, now_ms: i64) {
    if state.probe_window_started_ms == 0
        || now_ms - state.probe_window_started_ms >= cfg.probe_window_ms
    {
        state.probe_window_started_ms = now_ms;
        state.probe_used = 0;
    }
    state.probe_used += 1;
}

/// 全池健康闸门＋份额软上限的统一执行点（R3 与份额上限合并实现）。
#[derive(Clone, Debug)]
pub struct ShareGate {
    /// 滚动 1 小时 200109 事件时刻（升序）。
    pub event_log: Vec<i64>,
    /// 是否处于健康收窄态。
    pub narrowed: bool,
    /// 收窄态下计数最近一次跌破阈值的时刻；0 = 尚未跌破。
    pub below_since_ms: i64,
}

impl ShareGate {
    pub fn new() -> ShareGate {
        ShareGate { event_log: Vec::new(), narrowed: false, below_since_ms: 0 }
    }

    pub fn record_event(&mut self, now_ms: i64) {
        self.event_log.push(now_ms);
    }

    /// 当前生效的 raccoon 份额上限（百分比）：
    /// 未收窄＝配置软上限；收窄＝min(软上限, 收窄值)。
    /// 同时推进恢复状态机：收窄态下计数连续低于阈值满 health_recover_ms 才恢复。
    pub fn effective_cap_pct(&mut self, cfg: &RaccoonGuardConfig, now_ms: i64) -> u32 {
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
        ShareGate::new()
    }
}

/// 份额判定：当前档内 raccoon attempt 占比是否已达上限。
/// total_attempts 为 0 时不拦（冷启动先放行）。
pub fn share_allows(cap_pct: u32, raccoon_attempts: u64, total_attempts: u64) -> bool {
    if total_attempts == 0 {
        return true;
    }
    raccoon_attempts * 100 < total_attempts * u64::from(cap_pct)
}

// ── R4 陈旧余额 ──────────────────────────────────────────────────────

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BalanceFreshness {
    Fresh,
    /// 数据龄超阈值：余额视为未知。
    Stale,
    /// 从无数据：同 Stale 处理。
    Unknown,
}

pub fn balance_freshness(
    cfg: &RaccoonGuardConfig,
    last_refresh_ms: Option<i64>,
    now_ms: i64,
) -> BalanceFreshness {
    match last_refresh_ms {
        None => BalanceFreshness::Unknown,
        Some(t) if now_ms - t <= cfg.stale_after_ms => BalanceFreshness::Fresh,
        Some(_) => BalanceFreshness::Stale,
    }
}

/// 选号排序用的新鲜度键：新鲜号在前，陈旧/未知在后（数值小者优先）。
pub fn freshness_rank(f: BalanceFreshness) -> u8 {
    match f {
        BalanceFreshness::Fresh => 0,
        BalanceFreshness::Stale | BalanceFreshness::Unknown => 1,
    }
}

/// 全池刷新成功率告警判定：只产出布尔告警，不动路由。
pub fn refresh_health_alert(
    cfg: &RaccoonGuardConfig,
    successes: u32,
    total: u32,
) -> bool {
    if total < cfg.refresh_alert_min_samples {
        return false;
    }
    let pct = u64::from(successes) * 100 / u64::from(total.max(1));
    pct < u64::from(cfg.refresh_alert_below_pct)
}

// ── R2 模型配餐 ──────────────────────────────────────────────────────

/// 配餐软约束比较：同等条件下，当日模型种数少者优先。
/// 接线层把它串在既有排序键之后（不改档内 provider 顺序与排除名单）。
pub fn variety_order(models_today_a: u32, models_today_b: u32) -> Ordering {
    models_today_a.cmp(&models_today_b)
}

/// raccoon 候选的组合排序键（数值小者优先，逐项比较）：
/// ① 新鲜度（R4）② 当日模型种数（R2）。既有键（紧迫度等）由接线层
/// 串在本键之前或之后，保持其原有相对顺序不变。
pub fn candidate_key(freshness: BalanceFreshness, models_today: u32) -> (u8, u32) {
    (freshness_rank(freshness), models_today)
}

// ── R5 cohort 出数 ───────────────────────────────────────────────────

/// 一次 attempt 的埋点记录（接线层从请求/事件流组装）。
#[derive(Clone, Debug)]
pub struct AttemptSample {
    pub cohort: Cohort,
    pub restricted_hit: bool,
    /// 仅 restricted_hit 时有意义：事发前 1h 该号 attempt 数。
    pub attempts_prev_hour: u32,
    /// 仅 restricted_hit 时有意义：事发前日窗该号模型种数。
    pub models_prev_day: u32,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct CohortReport {
    pub attempts: u64,
    pub restrictions: u64,
    /// 每次受限事件的事发画像（速率, 模型种数），供标定分布出数。
    pub restriction_profiles: Vec<(u32, u32)>,
}

/// 按 cohort 汇总 attempt 量、200109 次数与事发画像分布。
pub fn cohort_report(samples: &[AttemptSample]) -> HashMap<Cohort, CohortReport> {
    let mut out: HashMap<Cohort, CohortReport> = HashMap::new();
    for s in samples {
        let entry = out.entry(s.cohort).or_default();
        entry.attempts += 1;
        if s.restricted_hit {
            entry.restrictions += 1;
            entry.restriction_profiles.push((s.attempts_prev_hour, s.models_prev_day));
        }
    }
    out
}

#[cfg(test)]
#[path = "raccoon_guard_tests.rs"]
mod tests;
