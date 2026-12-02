//! 小浣熊调度加固一期（R1–R5）的**进程内状态表**：`raccoon_guard`
//! 纯逻辑层的接线侧持有者。按号持有节律（RhythmState）与受限
//! （RestrictedState）状态，另持份额闸门（ShareGate）、全档 attempt
//! 计数窗、当日模型集合、余额新鲜度时刻、受限事件账与 cohort 样本。
//!
//! ── 持久化选型（接线时定版，主管裁决）────────────────────────
//! **进程内状态，重启即清**——取最小可用方案，理由：
//! 1. 与既有同类机制同形态：M3 的 `account_health` 追踪器、M1+2 的
//!    `model_gate` 计数窗都是进程内，重启后靠真实流量在数分钟内
//!    重新积累，本模块不另起落盘一套；
//! 2. 代价明确且可接受：重启会清掉 restricted 的剩余休息时长与
//!    节律窗——被上游限制的号在重启后可能被提前放行试探，但
//!    200109 再命中会立刻重新置位（错误钩子常开），暴露面是
//!    「重启后到下一次命中之间」的少量 attempt；份额计数同理，
//!    冷启动 `share_allows` 对空窗放行、随 attempt 流自然收紧。
//! 若日后要跨重启保留 restricted，应把 RestrictedState 落到账号
//! 记录的独立字段（**不要**写 `lifecycleState`——那是 M4 状态机
//! 的字段面，restricted 与它的关系见 rollout 回执的口径说明）。
//!
//! ── 与 M4 lifecycle 的关系 ───────────────────────────────────
//! restricted 是小时级的进程内休息态，**不写** `lifecycleState`、
//! 不进 M4 状态机：M4 的六态是天级的凭据/存量生命周期，restricted
//! 是分钟-小时级的上游临时限制，两者正交。号可以同时处于
//! lifecycle 的某个状态又被 restricted 挡住本轮 attempt；选路的
//! 生效开关仍只有 `enabled` 与既有路径，本模块只在候选准入处
//! 做「本轮跳过」。
//!
//! 硬约束（同 upstream）：非测试代码不 unwrap/expect（release 是
//! panic=abort），锁中毒按既有口径取回内部值继续。

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Mutex, OnceLock};

use serde_json::Value;

use super::raccoon_guard::{
    balance_freshness, candidate_key, detect_restriction, refresh_health_alert,
    restricted_decide, restricted_record_probe, rhythm_advance, rhythm_decide,
    rhythm_record_attempt, AttemptSample, BalanceFreshness, Cohort, RaccoonGuardConfig,
    RestrictedDecision, RestrictedState, RestrictionEvent, RhythmDecision, RhythmPhase,
    RhythmState, ShareGate,
};
use crate::server::core::routing;
use crate::server::logging;

/// 受限事件账保留上限（R3 落账＋R5 标定的进程内留存；重启清零）。
const EVENT_LOG_LIMIT: usize = 500;
/// cohort 样本保留上限（R5 出数原料）。
const SAMPLE_LOG_LIMIT: usize = 10_000;
/// R4 刷新成功率的统计窗：全池滚动 15 分钟（规格口径）。
const REFRESH_WINDOW_MS: i64 = 15 * 60_000;
/// 份额计数窗：滚动 1 小时（与 ShareGate 的健康计数窗同长）。
const SHARE_WINDOW_MS: i64 = 3_600_000;

/// 北京日序号（models_today 的日界；UTC+8 整除日长，足够软排序用）。
fn beijing_day(now_ms: i64) -> i64 {
    (now_ms + 8 * 3_600_000).div_euclid(86_400_000)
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
        AccountGuard {
            rhythm: RhythmState::new(),
            restricted: None,
            cohort,
            models_day: beijing_day(now_ms),
            models: HashSet::new(),
        }
    }

    fn models_today(&mut self, now_ms: i64) -> u32 {
        if self.models_day != beijing_day(now_ms) {
            self.models_day = beijing_day(now_ms);
            self.models.clear();
        }
        self.models.len() as u32
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RaccoonPeekState {
    Clear,
    SoftDrain,
    HardBlock,
}

#[derive(Debug)]
pub struct GuardState {
    cfg: RaccoonGuardConfig,
    accounts: HashMap<String, AccountGuard>,
    share: ShareGate,
    /// 全池滚动 attempt 窗：（时刻, 是否 raccoon）。份额按全池计
    /// 而非分档——遥测不带请求模型名、各家 wire 名又不一致，分档
    /// 键对不齐；且健康收窄本身就是全池口径（ShareGate 的事件
    /// 计数不分档），软上限随之取全池近似（见 rollout 回执）。
    share_window: VecDeque<(i64, bool)>,
    events: VecDeque<RestrictionEvent>,
    samples: VecDeque<AttemptSample>,
    /// 账号最近一次余额刷新成功时刻（R4 新鲜度；全 provider 记，
    /// 只有 raccoon 的排序键消费它）。
    refresh_ok_at: HashMap<String, i64>,
    /// 全池刷新结果滚动窗（R4 告警原料）：（时刻, 是否成功）。
    refresh_log: VecDeque<(i64, bool)>,
    refresh_alert_active: bool,
}

impl GuardState {
    pub fn new(cfg: RaccoonGuardConfig) -> Self {
        GuardState {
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
        // 打标只许「未打标 → 有标」的方向覆盖：遥测喂入点拿不到账号
        // 记录、恒传 Untagged，不能把准入时从账号记录读到的真实
        // 打标冲掉（R5 出数靠它分 cohort）。
        if cohort != Cohort::Untagged {
            entry.cohort = cohort;
        }
        entry
    }

    /// 只读零副作用分类判定：`Clear` = 全放行；`SoftDrain` = 休息窗/软天花板/间距（止新不断老）；
    /// `HardBlock` = `200109` 受限或 1 小时 attempt 数达失控硬上限（连 Sticky 也切走）。
    pub fn classify_peek(&self, account_id: &str, cohort: Cohort, now_ms: i64) -> RaccoonPeekState {
        let Some(entry) = self.accounts.get(account_id) else {
            return RaccoonPeekState::Clear;
        };
        match restricted_decide(&self.cfg, entry.restricted.as_ref(), now_ms) {
            RestrictedDecision::Blocked { .. } | RestrictedDecision::ProbeExhausted { .. } => {
                return RaccoonPeekState::HardBlock;
            }
            RestrictedDecision::Probe => {
                return RaccoonPeekState::Clear;
            }
            RestrictedDecision::Clear => {}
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
                return RaccoonPeekState::HardBlock;
            }
        }
        if entry.rhythm.phase == RhythmPhase::Rest && now_ms < entry.rhythm.rest_until_ms {
            return RaccoonPeekState::SoftDrain;
        }
        if entry.rhythm.phase == RhythmPhase::Burst
            && entry.rhythm.attempts_in_burst > 0
            && entry.rhythm.burst_started_ms > 0
            && now_ms - entry.rhythm.burst_started_ms >= self.cfg.burst_window_ms
            && self.cfg.rest_window_ms > 0
        {
            return RaccoonPeekState::SoftDrain;
        }
        if matches!(
            rhythm_decide(&self.cfg, cohort, &entry.rhythm, account_id, now_ms),
            RhythmDecision::Allowed
        ) {
            RaccoonPeekState::Clear
        } else {
            RaccoonPeekState::SoftDrain
        }
    }

    /// 只读零副作用准入判定（供非 sticky 预筛选使用）：
    /// 与 `admission` 同口径，但不创建状态条目，也不消耗 `RestrictedDecision::Probe` 配额。
    pub fn is_admissible_peek(&self, account_id: &str, cohort: Cohort, now_ms: i64) -> bool {
        matches!(
            self.classify_peek(account_id, cohort, now_ms),
            RaccoonPeekState::Clear
        )
    }

    /// Sticky 感知的只读准入判定：已建链 Sticky 会话仅因 200109 受限或失控 2x 硬上限被拦。
    pub fn is_admissible_peek_sticky(
        &self,
        account_id: &str,
        cohort: Cohort,
        is_sticky_hit: bool,
        now_ms: i64,
    ) -> bool {
        if !is_sticky_hit {
            return self.is_admissible_peek(account_id, cohort, now_ms);
        }
        !matches!(
            self.classify_peek(account_id, cohort, now_ms),
            RaccoonPeekState::HardBlock
        )
    }

    /// Sticky 感知的准入判定：非 Sticky 按完整节律/休息窗过滤；已有 Sticky 会话只对 200109 受限
    /// 与失控 2x 小时天花板强切，绝不因 10m 休息窗/间隔抖动/软天花板拆散上下文缓存。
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

    /// 准入判定（选号层在候选定版前问）：restricted 优先（期内零
    /// attempt、到期试探放行并记配额），其次节律（休息窗/天花板/
    /// 最小间隔未到 → 本轮跳过）。只读+相位推进，不记 attempt。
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

    /// 记一次真实 attempt（遥测定局点喂入，全 provider 都喂）：
    /// 全池份额窗计数；raccoon 号另记节律、当日模型（wire 名）
    /// 集合与 cohort 样本。`restricted_hit` 为真（错误文本命中 R3
    /// 签名）时同点完成置位＋份额闸门记事件＋事件落账，返回事件。
    pub fn record_attempt(
        &mut self,
        account_id: &str,
        provider: &str,
        cohort: Cohort,
        model: &str,
        restricted_hit: bool,
        now_ms: i64,
    ) -> Option<RestrictionEvent> {
        self.share_window.push_back((now_ms, provider == "raccoon"));
        let window_start = now_ms - SHARE_WINDOW_MS;
        while self.share_window.front().is_some_and(|(at, _)| *at <= window_start) {
            self.share_window.pop_front();
        }
        if provider != "raccoon" || account_id.is_empty() {
            return None;
        }
        let cfg = self.cfg.clone();
        let mut event = None;
        let mut entry_cohort = cohort;
        {
            let entry = self.account_mut(account_id, cohort, now_ms);
            entry_cohort = entry.cohort;
            rhythm_advance(&cfg, &mut entry.rhythm, now_ms);
            rhythm_record_attempt(&mut entry.rhythm, now_ms);
            let models_today = {
                if entry.models_day != beijing_day(now_ms) {
                    entry.models_day = beijing_day(now_ms);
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
            }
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

    /// 份额闸门（全池）：当前 raccoon 占比是否已达生效上限
    /// （软上限与健康收窄的同一执行点，见 ShareGate）。
    pub fn share_allows(&mut self, now_ms: i64) -> bool {
        let cap = self.share.effective_cap_pct(&self.cfg, now_ms);
        let window_start = now_ms - SHARE_WINDOW_MS;
        let (mut raccoon, mut total) = (0u64, 0u64);
        for (at, is_raccoon) in self.share_window.iter() {
            if *at > window_start {
                total += 1;
                if *is_raccoon {
                    raccoon += 1;
                }
            }
        }
        super::raccoon_guard::share_allows(cap, raccoon, total)
    }

    /// 记一次余额刷新结果（usage_records 落库点喂入，全 provider）：
    /// 成功刷新该号新鲜度时刻；全池滚动 15 分钟成功率跌破告警线
    /// 时**只**在告警的上升沿返回 true（调用方记日志），不动路由。
    pub fn note_refresh(&mut self, account_id: &str, ok: bool, now_ms: i64) -> bool {
        if ok && !account_id.is_empty() {
            self.refresh_ok_at.insert(account_id.to_string(), now_ms);
        }
        self.refresh_log.push_back((now_ms, ok));
        let window_start = now_ms - REFRESH_WINDOW_MS;
        while self.refresh_log.front().is_some_and(|(at, _)| *at <= window_start) {
            self.refresh_log.pop_front();
        }
        let total = self.refresh_log.len() as u32;
        let successes = self.refresh_log.iter().filter(|(_, ok)| *ok).count() as u32;
        let alert = refresh_health_alert(&self.cfg, successes, total);
        let rising = alert && !self.refresh_alert_active;
        self.refresh_alert_active = alert;
        rising
    }

    /// raccoon 候选的组合排序键（R4 新鲜度＋R2 当日模型种数）。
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

    /// 受限事件账的只读快照（面板/巡检后续接出数时用）。
    pub fn events(&self) -> Vec<RestrictionEvent> {
        self.events.iter().cloned().collect()
    }

    /// cohort 出数（R5 口径）：按当前样本窗汇总。
    pub fn cohort_report(&self) -> std::collections::HashMap<Cohort, super::raccoon_guard::CohortReport> {
        let samples: Vec<AttemptSample> = self.samples.iter().cloned().collect();
        super::raccoon_guard::cohort_report(&samples)
    }
}

fn shared() -> &'static Mutex<GuardState> {
    static STATE: OnceLock<Mutex<GuardState>> = OnceLock::new();
    STATE.get_or_init(|| Mutex::new(GuardState::new(RaccoonGuardConfig::default())))
}

fn with_state<R>(work: impl FnOnce(&mut GuardState) -> R) -> R {
    let mut guard = shared().lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    work(&mut guard)
}

/// 账号记录上的 cohort 打标字段（R5）：运维给号写
/// `raccoonCohort: "low-ceiling" | "high-ceiling"`，缺失＝未打标。
pub fn cohort_of(account: &Value) -> Cohort {
    account
        .get("raccoonCohort")
        .and_then(Value::as_str)
        .map(Cohort::parse)
        .unwrap_or(Cohort::Untagged)
}

/// 选号层 Sticky 感知准入：已有 Sticky 仅因 200109 受限或 2x 失控天花板切换；非 Sticky 执行完整节律整形。
pub fn admission_for_sticky(account: &Value, is_sticky_hit: bool, now_ms: i64) -> bool {
    if routing::provider_of(account) != "raccoon" {
        return true;
    }
    let Some(id) = routing::account_id(account) else {
        return true;
    };
    let cohort = cohort_of(account);
    with_state(|state| state.admission_sticky(id, cohort, is_sticky_hit, now_ms))
}

/// 选号层准入（快路径候选定版前问）：非 raccoon 一律放行；
/// raccoon 走状态表判定（restricted/节律）。**不回写调度器
/// feedback**——与 M3 速率天花板同一纪律：这是我方整形，不是
/// 上游状态，伪造 RateLimited 会让调度器再冷却一遍。
pub fn admission_for(account: &Value, now_ms: i64) -> bool {
    admission_for_sticky(account, false, now_ms)
}

/// Sticky 感知只读零副作用准入判定。
pub fn admission_peek_for_sticky(account: &Value, is_sticky_hit: bool, now_ms: i64) -> bool {
    if routing::provider_of(account) != "raccoon" {
        return true;
    }
    let Some(id) = routing::account_id(account) else {
        return true;
    };
    let cohort = cohort_of(account);
    with_state(|state| state.is_admissible_peek_sticky(id, cohort, is_sticky_hit, now_ms))
}

/// 只读零副作用准入判定（供 `try_peek_next_fast` 等试探链路使用）。
pub fn admission_peek_for(account: &Value, now_ms: i64) -> bool {
    admission_peek_for_sticky(account, false, now_ms)
}

/// 分离筛出当前处于 `raccoon_guard` 的 `(hard_blocked, soft_drained)` 账号 id（一次加锁、零 probe 副作用）。
pub fn partition_account_ids_for_providers(
    snapshot: &crate::server::core::account_store::RoutingSnapshot,
    providers: &[&str],
    now_ms: i64,
) -> (HashSet<String>, HashSet<String>) {
    if !providers.contains(&"raccoon") {
        return (HashSet::new(), HashSet::new());
    }
    let Some(list) = snapshot.by_provider.get("raccoon") else {
        return (HashSet::new(), HashSet::new());
    };
    with_state(|state| {
        let mut hard = HashSet::new();
        let mut soft = HashSet::new();
        for acc in list {
            if matches!(acc.get("enabled"), Some(Value::Bool(false))) {
                continue;
            }
            let Some(id) = routing::account_id(acc) else {
                continue;
            };
            match state.classify_peek(id, cohort_of(acc), now_ms) {
                RaccoonPeekState::Clear => {}
                RaccoonPeekState::SoftDrain => {
                    soft.insert(id.to_string());
                }
                RaccoonPeekState::HardBlock => {
                    hard.insert(id.to_string());
                }
            }
        }
        (hard, soft)
    })
}

/// 批量筛出当前处于 `raccoon_guard` 拦截期的 raccoon 账号 id（硬 ∪ 软）。
pub fn blocked_account_ids_for_providers(
    snapshot: &crate::server::core::account_store::RoutingSnapshot,
    providers: &[&str],
    now_ms: i64,
) -> HashSet<String> {
    let (mut hard, soft) = partition_account_ids_for_providers(snapshot, providers, now_ms);
    hard.extend(soft);
    hard
}

/// 遥测喂入（attempt 定局点）：全 provider 记份额窗；raccoon 号
/// 命中 R3 签名时返回受限事件供调用方落日志/明细。
pub fn note_attempt(
    account_id: &str,
    provider: &str,
    cohort: Cohort,
    model: &str,
    error_text: Option<&str>,
    now_ms: i64,
) -> Option<RestrictionEvent> {
    let restricted_hit =
        provider == "raccoon" && error_text.is_some_and(detect_restriction);
    with_state(|state| {
        state.record_attempt(account_id, provider, cohort, model, restricted_hit, now_ms)
    })
}

/// 份额闸门查询（转发候选链构建处问）：全池 raccoon 占比是否
/// 还允许再进。空窗/无样本放行（冷启动先行、自然收紧）。
pub fn share_allows_group(now_ms: i64) -> bool {
    with_state(|state| state.share_allows(now_ms))
}

/// 余额刷新结果喂入（usage_records::write_result 落点）：全池
/// 成功率跌破告警线的上升沿在此记一条日志——只告警，不动路由。
pub fn note_refresh_result(account_id: &str, ok: bool) {
    let now = logging::now_ms();
    let rising = with_state(|state| state.note_refresh(account_id, ok, now));
    if rising {
        logging::log(
            "[RaccoonGuard]",
            "全池余额刷新成功率（滚动 15 分钟）跌破告警线，疑似余额链冻结——只告警，未动路由",
        );
    }
}

/// raccoon 候选排序键（account_order 排序钩子消费）。
pub fn candidate_key_for(account_id: &str, now_ms: i64) -> (u8, u32) {
    with_state(|state| state.candidate_key(account_id, now_ms))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> RaccoonGuardConfig {
        RaccoonGuardConfig::default()
    }

    #[test]
    fn admission_blocks_during_rest_and_ceiling() {
        let mut state = GuardState::new(cfg());
        let t0 = 1_000_000_000_000;
        // 打满低天花板 cohort 的小时天花板（30 次）后准入关闭。
        for i in 0..30 {
            assert!(state.admission("acc-1", Cohort::LowCeiling, t0 + i * 6_000));
            state.record_attempt("acc-1", "raccoon", Cohort::LowCeiling, "m", false, t0 + i * 6_000);
        }
        assert!(!state.admission("acc-1", Cohort::LowCeiling, t0 + 200_000));
        // 高天花板 cohort 同号是独立记账（cohort 只是天花板取值，
        // 状态按号一份）：换 cohort 读数变高，但 attempt_log 同一份，
        // 30 次已记，60 上限未到 → 放行。
        assert!(state.admission("acc-1", Cohort::HighCeiling, t0 + 200_000));
    }

    #[test]
    fn restriction_sets_state_and_blocks_until_probe() {
        let mut state = GuardState::new(cfg());
        let t0 = 1_000_000_000_000;
        let event = state
            .record_attempt("acc-2", "raccoon", Cohort::Untagged, "deepseek-v4", true, t0)
            .expect("命中签名应产生事件");
        assert_eq!(event.account_id, "acc-2");
        assert_eq!(event.attempts_prev_hour, 1);
        // 受限期内零 attempt。
        assert!(!state.admission("acc-2", Cohort::Untagged, t0 + 60_000));
        // 4h 到期后试探放行。
        assert!(state.admission("acc-2", Cohort::Untagged, t0 + 4 * 3_600_000 + 1));
        assert_eq!(state.events().len(), 1);
    }

    #[test]
    fn share_gate_blocks_after_cap_and_narrows_on_health_events() {
        let mut state = GuardState::new(cfg());
        let t0 = 1_000_000_000_000;
        // 70% 软上限：7 raccoon / 3 其他后再问 → 不允许。
        for i in 0..7 {
            state.record_attempt("r", "raccoon", Cohort::Untagged, "deepseek", false, t0 + i);
        }
        for i in 0..3 {
            state.record_attempt("l", "loomy", Cohort::Untagged, "deepseek", false, t0 + 100 + i);
        }
        assert!(!state.share_allows(t0 + 200));
        // 5 次受限事件 → 健康收窄到 30%：1/3 占比也超线。
        let mut state2 = GuardState::new(cfg());
        for i in 0..5 {
            state2.record_attempt("r", "raccoon", Cohort::Untagged, "deepseek", true, t0 + i * 1_000);
        }
        for i in 0..10 {
            state2.record_attempt("l", "loomy", Cohort::Untagged, "deepseek", false, t0 + 100_000 + i);
        }
        // raccoon 5 / total 15 = 33% > 30% 收窄线 → 不允许。
        assert!(!state2.share_allows(t0 + 200_000));
    }

    #[test]
    fn refresh_alert_rising_edge_only_and_freshness_key() {
        let mut state = GuardState::new(cfg());
        let t0 = 1_000_000_000_000;
        // 样本不足不告警。
        for _ in 0..5 {
            assert!(!state.note_refresh("a", false, t0));
        }
        // 满 10 个样本且成功率 0% → 上升沿告警一次。
        let mut rose = false;
        for _ in 0..5 {
            rose |= state.note_refresh("a", false, t0);
        }
        assert!(rose);
        // 持续低成功率不再重复上升沿。
        assert!(!state.note_refresh("a", false, t0));
        // 新鲜度键：刚刷新成功的号是 Fresh(0)，没刷过的号在后(1)。
        state.note_refresh("fresh-acc", true, t0);
        assert_eq!(state.candidate_key("fresh-acc", t0).0, 0);
        assert_eq!(state.candidate_key("never-acc", t0).0, 1);
        // 31 分钟后变陈旧。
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
        let mut state = GuardState::new(c.clone());
        let t0 = 1_000_000_000_000i64;

        // 1. Restricted + Probe: 多次 peek 绝不消耗 probe_used
        state.record_attempt("acc-probe", "raccoon", Cohort::Untagged, "m", true, t0);
        assert!(!state.is_admissible_peek("acc-probe", Cohort::Untagged, t0 + 60_000));
        let probe_at = t0 + c.restricted_default_ms + 1;
        for _ in 0..10 {
            assert!(state.is_admissible_peek("acc-probe", Cohort::Untagged, probe_at));
        }
        assert_eq!(state.accounts.get("acc-probe").unwrap().restricted.as_ref().unwrap().probe_used, 0);
        for _ in 0..c.probe_quota {
            assert!(state.admission("acc-probe", Cohort::Untagged, probe_at));
        }
        assert!(!state.is_admissible_peek("acc-probe", Cohort::Untagged, probe_at + 1));

        // 2. Burst 窗到期后（尚在 Burst 相位但下一次会切入 Rest）peek 立即判为不可用
        state.record_attempt("acc-burst", "raccoon", Cohort::Untagged, "m", false, t0);
        assert!(!state.is_admissible_peek("acc-burst", Cohort::Untagged, t0 + c.burst_window_ms + 1));

        // 3. blocked_account_ids_for_providers 批量预排除与非 raccoon 短路
        crate::test_support::isolated(
            concat!(
                module_path!(),
                "::peek_does_not_consume_probe_quota_and_respects_rest_burst_ceiling"
            ),
            || {
                use crate::server::core::account_store::store_view::TestVisibleProvidersGuard;
                use crate::server::core::account_store::AccountStore;
                use crate::server::db::Db;
                use serde_json::json;

                let _vis = TestVisibleProvidersGuard::allow(&["raccoon", "loomy"]);
                let dir = tempfile::tempdir().unwrap();
                let db = Db::open(&dir.path().join("raccoon-peek.db")).unwrap();
                let store = AccountStore::with_db(Some(db));
                let r_rest = store
                    .plugin_upsert_account(
                        "rc-rest",
                        "raccoon",
                        "rc-rest",
                        &json!({ "uid": "rc-rest", "accessToken": "at-1" }),
                        &json!({}),
                        false,
                    )
                    .unwrap()["id"]
                    .as_str()
                    .unwrap()
                    .to_string();
                let r_open = store
                    .plugin_upsert_account(
                        "rc-open",
                        "raccoon",
                        "rc-open",
                        &json!({ "uid": "rc-open", "accessToken": "at-2" }),
                        &json!({}),
                        false,
                    )
                    .unwrap()["id"]
                    .as_str()
                    .unwrap()
                    .to_string();
                let _lm = store
                    .plugin_upsert_account(
                        "lm-1",
                        "loomy",
                        "lm-1",
                        &json!({ "uid": "lm-1", "accessToken": "at-3" }),
                        &json!({}),
                        false,
                    )
                    .unwrap();

                let t_now = 1_700_000_000_000i64;
                note_attempt(&r_rest, "raccoon", Cohort::Untagged, "m", Some("200109"), t_now);
                let snapshot = store.routing_snapshot();

                assert!(blocked_account_ids_for_providers(&snapshot, &["loomy"], t_now + 10_000).is_empty());
                let excluded = blocked_account_ids_for_providers(&snapshot, &["loomy", "raccoon"], t_now + 10_000);
                assert!(excluded.contains(&r_rest));
                assert!(!excluded.contains(&r_open));
                assert_eq!(excluded.len(), 1);
            },
        );
    }

    #[test]
    fn sticky_survives_rest_interval_and_soft_ceiling_until_restricted_or_runaway() {
        let c = cfg();
        let mut state = GuardState::new(c.clone());
        let t0 = 1_000_000_000_000i64;

        // 1. 触发 10m 爆发窗转休息窗：非 sticky 被拦，已有 sticky 仍放行！
        state.record_attempt("rc-rest", "raccoon", Cohort::Untagged, "m", false, t0);
        let at_rest = t0 + c.burst_window_ms + 1;
        assert_eq!(
            state.classify_peek("rc-rest", Cohort::Untagged, at_rest),
            RaccoonPeekState::SoftDrain
        );
        assert!(!state.admission("rc-rest", Cohort::Untagged, at_rest));
        assert!(state.is_admissible_peek_sticky("rc-rest", Cohort::Untagged, true, at_rest));
        assert!(state.admission_sticky("rc-rest", Cohort::Untagged, true, at_rest));

        // 2. 达到默认软天花板 45/hr（< 90/hr 硬上限）：非 sticky 被拦，已有 sticky 继续放行！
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
            RaccoonPeekState::SoftDrain
        );
        assert!(!state.is_admissible_peek("rc-ceil", Cohort::Untagged, at_soft));
        assert!(state.is_admissible_peek_sticky("rc-ceil", Cohort::Untagged, true, at_soft));
        assert!(state.admission_sticky("rc-ceil", Cohort::Untagged, true, at_soft));

        // 3. 达到 2x 失控硬上限 90/hr：进 HardBlock，连 sticky 也强切！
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
            RaccoonPeekState::HardBlock
        );
        assert!(!state.is_admissible_peek_sticky("rc-ceil", Cohort::Untagged, true, at_hard));
        assert!(!state.admission_sticky("rc-ceil", Cohort::Untagged, true, at_hard));

        // 4. 命中 200109 Restricted：立即进 HardBlock，连 sticky 也立即强切！
        state.record_attempt("rc-200109", "raccoon", Cohort::Untagged, "m", true, t0);
        assert_eq!(
            state.classify_peek("rc-200109", Cohort::Untagged, t0 + 1_000),
            RaccoonPeekState::HardBlock
        );
        assert!(!state.admission_sticky("rc-200109", Cohort::Untagged, true, t0 + 1_000));
    }
}
