//! 账号健康节律（调度加固模块 3）：首字长尾/无首响滚动窗统计 →
//! 自动冷却触发、单号速率天花板、选号紧迫度排序的事实来源。
//!
//! ── 它解决什么 ───────────────────────────────────────────────
//! 病历里的 loomy 长期病灶是「承接慢」：单个号被连轴打热后整体
//! 变慢（deepseek 档平均首响曾 37.6s），而现行机制缺三件东西——
//! 按号的首字延迟（FRT）统计与自动冷却、单号单位时间请求上限
//! （只有 maxConcurrent 并发上限，管不了「一直高峰」）、以及按
//! 「烧完紧迫度＝余额÷剩余天数」而非纯余额/位次的选号排序。
//! 本模块补这三件，全部做成「纯逻辑＋进程内滚动窗＋决定暂存」，
//! 判定点与落盘点解耦（与模块 1+2 的 model_gate 同一形态）：
//!
//!   - 统计喂入：`RequestTelemetry::finish_last_attempt`（每个
//!     attempt 定局的单点）把 FRT 样本喂给 [`HealthTracker`]；
//!   - 冷却落盘：达阈值的决定先暂存，转发主循环排空后经模块 4
//!     状态机（`account_lifecycle`）转入 Cooled 态——本模块不直接
//!     写账号状态，复出走状态机的 reverify 试探，不另建第二套；
//!   - 速率天花板：只在选号层「暂时跳过」，不落任何账号状态
//!     （`is_rate_capped` / `rate_capped_ids` 是谓词，无副作用）；
//!   - 紧迫度：只产出排序事实（`urgency_map`），合成方式在
//!     `routing::plan_route` 里（最弱修饰层，见那里的说明）。
//!
//! ── 生效范围 ─────────────────────────────────────────────────
//! 机制本身与 provider 无关，但首期只对 [`HEALTH_PROVIDERS`] 内的
//! 家生效：其余家的正常速率基线未量过，盲目全开会把健康家拖进
//! 冷却/跳过。老板 2026-11-30 定版「速率天花板全员适用」是原则，
//! 落地按家逐个放开——放开只改这张表，不改机制。
//!
//! ── FRT 的口径 ───────────────────────────────────────────────
//! FRT = attempt 明细的 `response_at − started_at`（响应头/首个
//! 接收结果到达时刻）。它不是流式首帧时刻（那是请求级读数、无
//! 法按 attempt 拆），但对「这个号接单后多久开始回话」是同向的
//! 代理量，且是引擎里唯一按账号按 attempt 现成可得的延迟事实。
//! 无 response_at 且以失败收场（或 408）的 attempt 记「无首响」
//! 样本——长尾的最坏形态就是不回话，它必须进判据而不是被丢掉。
//!
//! ── 状态放内存 ───────────────────────────────────────────────
//! 滚动窗与速率计数是运行期信号（与 model_gate 同哲学）：重启
//! 清零可接受——真慢的号重启后很快重新攒满窗口。冷却动作本身
//! 落账号记录（生命周期字段），不随重启丢失；触发历史（用于
//! 冷却时长升级）只在内存里记 24 小时，重启后升级链从头算，
//! 这是有意的保守（宁可少罚，不可凭旧账重罚）。

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Mutex, OnceLock};

use serde_json::Value;

use crate::server::core::routing::{self, UrgencyRank};

/// 首期生效范围（见模块头）：冷却触发与速率天花板只对这些家生效。
pub const HEALTH_PROVIDERS: &[&str] = &["loomy"];

/// FRT 滚动窗时长：最近 10 分钟。
pub const FRT_WINDOW_MS: i64 = 10 * 60_000;
/// FRT 滚动窗样本上限：最近 50 次 attempt（与时间窗先到为准）。
pub const FRT_WINDOW_MAX_SAMPLES: usize = 50;
/// 触发判定所需的窗口样本下限。取 20 而不是更小：nearest-rank
/// 口径下 p95 在样本 <20 时退化为最大值附近（n=8 时就是最大值），
/// 一次偶发慢响应就会把整个窗判死；20 个样本起 p95 才有统计意
/// 义（≤5% 的慢样本不进 p95）。检测延迟的代价可接受：打得越密
/// 的号攒满 20 个样本越快，而低频号本就不构成生产威胁。
pub const FRT_MIN_SAMPLES: usize = 20;
/// p95 分支所需的「有首响」样本下限。
pub const FRT_MIN_RESPONDED: usize = 10;
/// p95 首字上限：超过即判长尾超标。loomy 健康号首响在数秒量级，
/// 30s 已是把整段生成都算进去的宽口径——保守取值，只抓真病号。
pub const FRT_P95_LIMIT_MS: i64 = 30_000;
/// 无首响占比上限：窗口内 ≥30% 的 attempt 等不到首响即判超标。
pub const NO_RESPONSE_RATIO: f64 = 0.30;

/// 冷却时长基数：首次触发 30 分钟（规格的 30–120 分钟量级下限）。
pub const COOLDOWN_BASE_MS: i64 = 30 * 60_000;
/// 冷却时长上限：重复触发升级封顶 120 分钟。
pub const COOLDOWN_MAX_MS: i64 = 120 * 60_000;
/// 触发历史记忆窗：24 小时内的重复触发才升级时长。
pub const OFFENSE_WINDOW_MS: i64 = 24 * 60 * 60_000;

/// 速率天花板窗口：滚动 60 秒。
pub const RATE_WINDOW_MS: i64 = 60_000;
/// 速率天花板：窗口内单号 attempt 上限。maxConcurrent 3/号之下，
/// 健康号稳态吞吐在个位数/分钟量级；30/min 只抓得住连轴打热的
/// 病态节律，正常高峰（含重试顺延）够不着这条线。
pub const RATE_MAX_ATTEMPTS: usize = 30;

/// 一天的毫秒数（紧迫度「剩余天数」的换算）。
const DAY_MS: f64 = 86_400_000.0;

/// p95（最近秩法）：排序后取 ceil(0.95·n) 位（1 起），空切片回 0。
pub fn percentile95(values: &[i64]) -> i64 {
    if values.is_empty() {
        return 0;
    }
    let mut sorted: Vec<i64> = values.to_vec();
    sorted.sort_unstable();
    let rank = (0.95 * sorted.len() as f64).ceil() as usize;
    sorted[rank.saturating_sub(1).min(sorted.len() - 1)]
}

/// 一次冷却触发的窗口证据（供落账文案与日志）。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CooldownDecision {
    /// 窗口内 attempt 总数。
    pub samples: usize,
    /// 窗口内有首响的 attempt 数。
    pub responded: usize,
    /// 有首响样本的 FRT p95（毫秒；无有首响样本时 0）。
    pub p95_ms: i64,
    /// 窗口内无首响 attempt 数。
    pub no_response: usize,
    /// 本次冷却时长（毫秒，已按 24h 内触发次数升级）。
    pub duration_ms: i64,
    /// 本次是 24 小时内的第几次触发（1 起）。
    pub offense: usize,
}

impl CooldownDecision {
    /// 落进生命周期 reason 的证据文案（数字全带，事后可复核）。
    pub fn reason_text(&self) -> String {
        format!(
            "滚动窗 {} 次尝试：首字 p95 {}ms（上限 {}ms）、无首响 {} 次（占比 {:.0}%），判定长尾/慢首字超标，自动冷却 {} 分钟（24 小时内第 {} 次触发）",
            self.samples,
            self.p95_ms,
            FRT_P95_LIMIT_MS,
            self.no_response,
            if self.samples == 0 {
                0.0
            } else {
                self.no_response as f64 / self.samples as f64 * 100.0
            },
            self.duration_ms / 60_000,
            self.offense,
        )
    }
}

/// 单个账号的运行期健康窗（样本＋速率时间戳＋触发历史）。
#[derive(Default)]
struct AccountWindow {
    /// (时刻, FRT, 是否无首响)
    samples: VecDeque<(i64, Option<i64>, bool)>,
    /// attempt 时刻列（速率天花板计数）
    rate_stamps: VecDeque<i64>,
    /// 24 小时内的冷却触发时刻列（时长升级用）
    offenses: Vec<i64>,
}

/// 按账号的健康追踪器（进程内，见模块头状态哲学）。
#[derive(Default)]
pub struct HealthTracker {
    windows: Mutex<HashMap<String, AccountWindow>>,
}

impl HealthTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// 记一次 attempt 定局；达到冷却阈值时返回触发决定。
    ///
    /// `frt_ms` 为 None 表示这次 attempt 没有首响读数（与
    /// `no_response` 配合：真「等不到回话」才传 true；本地未发出
    /// 的 attempt 不该调用本函数）。触发后样本窗清空——号随即被
    /// 冷却摘走，旧样本没有留着再判一次的意义；速率窗不清（它
    /// 量的是节律，冷却回来后仍要接着算）。
    pub fn record_attempt(
        &self,
        account_id: &str,
        now_ms: i64,
        frt_ms: Option<i64>,
        no_response: bool,
    ) -> Option<CooldownDecision> {
        let mut guard = self
            .windows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let window = guard.entry(account_id.to_string()).or_default();

        window.rate_stamps.push_back(now_ms);
        while let Some(ts) = window.rate_stamps.front() {
            if now_ms.saturating_sub(*ts) > RATE_WINDOW_MS {
                window.rate_stamps.pop_front();
            } else {
                break;
            }
        }

        window.samples.push_back((now_ms, frt_ms, no_response));
        while let Some((ts, _, _)) = window.samples.front() {
            if now_ms.saturating_sub(*ts) > FRT_WINDOW_MS {
                window.samples.pop_front();
            } else {
                break;
            }
        }
        while window.samples.len() > FRT_WINDOW_MAX_SAMPLES {
            window.samples.pop_front();
        }

        let total = window.samples.len();
        if total < FRT_MIN_SAMPLES {
            return None;
        }
        let responded_frts: Vec<i64> = window
            .samples
            .iter()
            .filter_map(|(_, frt, _)| *frt)
            .collect();
        let no_response_count = window
            .samples
            .iter()
            .filter(|(_, _, flag)| *flag)
            .count();
        let p95 = percentile95(&responded_frts);
        let p95_breach =
            responded_frts.len() >= FRT_MIN_RESPONDED && p95 > FRT_P95_LIMIT_MS;
        let ratio_breach = total > 0
            && (no_response_count as f64 / total as f64) >= NO_RESPONSE_RATIO;
        if !p95_breach && !ratio_breach {
            return None;
        }

        window
            .offenses
            .retain(|ts| now_ms.saturating_sub(*ts) <= OFFENSE_WINDOW_MS);
        let offense = window.offenses.len() + 1;
        let duration_ms = COOLDOWN_BASE_MS
            .saturating_mul(1i64 << (offense - 1).min(10))
            .min(COOLDOWN_MAX_MS);
        window.offenses.push(now_ms);
        let decision = CooldownDecision {
            samples: total,
            responded: responded_frts.len(),
            p95_ms: p95,
            no_response: no_response_count,
            duration_ms,
            offense,
        };
        window.samples.clear();
        Some(decision)
    }

    /// 该账号在速率窗口内的 attempt 数（选号层天花板谓词的数据）。
    pub fn attempts_in_rate_window(&self, account_id: &str, now_ms: i64) -> usize {
        let mut guard = self
            .windows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(window) = guard.get_mut(account_id) else {
            return 0;
        };
        while let Some(ts) = window.rate_stamps.front() {
            if now_ms.saturating_sub(*ts) > RATE_WINDOW_MS {
                window.rate_stamps.pop_front();
            } else {
                break;
            }
        }
        window.rate_stamps.len()
    }

    /// 清掉该账号的样本与速率窗（冷却落盘后调用：状态从此由账号
    /// 记录说了算）。触发历史保留——升级链要跨冷却周期记得住。
    pub fn forget(&self, account_id: &str) {
        let mut guard = self
            .windows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(window) = guard.get_mut(account_id) {
            window.samples.clear();
            window.rate_stamps.clear();
        }
    }
}

/// 全局追踪器（接线侧用）：进程内单例，与 model_gate 同级。
pub fn shared() -> &'static HealthTracker {
    static TRACKER: OnceLock<HealthTracker> = OnceLock::new();
    TRACKER.get_or_init(HealthTracker::new)
}

/// 待落盘的冷却决定（进程内暂存；判定点没有 store 句柄，落盘由
/// 转发主循环统一消费，与 model_gate 的隔离暂存同一形态）。
fn pending_cooldowns() -> &'static Mutex<HashMap<String, CooldownDecision>> {
    static PENDING: OnceLock<Mutex<HashMap<String, CooldownDecision>>> = OnceLock::new();
    PENDING.get_or_init(|| Mutex::new(HashMap::new()))
}

/// 暂存一条冷却决定（同账号重复暂存以最后一次为准）。
pub fn stash_cooldown(account_id: &str, decision: CooldownDecision) {
    let mut guard = pending_cooldowns()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    guard.insert(account_id.to_string(), decision);
}

/// 该账号是否有待落盘的冷却决定（等待在途连接结束后再写入 `enabled=false`）。
pub fn is_pending_cooldown(account_id: &str) -> bool {
    pending_cooldowns()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .contains_key(account_id)
}

/// 仅取走已满足 `is_idle` 条件（如无在途活跃连接）的待落盘冷却决定；
/// 仍在运行请求的账号保留在暂存区并由 `is_rate_capped` 立即避让新请求。
pub fn drain_ready_cooldowns(
    is_idle: impl Fn(&str) -> bool,
) -> Vec<(String, CooldownDecision)> {
    let candidate_ids: Vec<String> = {
        let guard = pending_cooldowns()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if guard.is_empty() {
            return Vec::new();
        }
        guard.keys().cloned().collect()
    };
    let ready_ids: Vec<String> = candidate_ids
        .into_iter()
        .filter(|id| is_idle(id))
        .collect();
    if ready_ids.is_empty() {
        return Vec::new();
    }
    let mut guard = pending_cooldowns()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut ready = Vec::with_capacity(ready_ids.len());
    for id in ready_ids {
        if let Some(decision) = guard.remove(&id) {
            ready.push((id, decision));
        }
    }
    ready
}

/// 取走全部待落盘的冷却决定（取后暂存区清空）。
pub fn drain_cooldowns() -> Vec<(String, CooldownDecision)> {
    drain_ready_cooldowns(|_| true)
}

/// 该 provider 是否在模块 3 首期生效范围内。
pub fn provider_in_scope(provider: &str) -> bool {
    HEALTH_PROVIDERS.contains(&provider)
}

/// 速率天花板谓词：该账号此刻是否应被选号层暂时跳过。
///
/// 只读内存计数与待冷却队列、不改任何状态——跳过是一次性的，下个窗口
/// 自动回来（若为待冷却账号，则会随在途连接排空后由状态机落盘摘除）。
pub fn is_rate_capped(account: &Value, now_ms: i64) -> bool {
    if !provider_in_scope(routing::provider_of(account)) {
        return false;
    }
    let Some(id) = routing::account_id(account) else {
        return false;
    };
    is_pending_cooldown(id) || shared().attempts_in_rate_window(id, now_ms) >= RATE_MAX_ATTEMPTS
}

/// 一批候选里被速率天花板挡住的账号（以 attempt_key 为键，与
/// `plan_route` 的 limiter_blocked 同一键口径）。
pub fn rate_capped_ids(accounts: &[Value], now_ms: i64) -> HashSet<String> {
    accounts
        .iter()
        .filter(|account| is_rate_capped(account, now_ms))
        .map(crate::server::core::routing_groups::attempt_key)
        .collect()
}

/// 批量筛出当前被速率天花板/待冷却队列拦住的账号 id（供 `try_select_fast` 预并入排除集）。
pub fn rate_capped_account_ids_for_providers(
    snapshot: &crate::server::core::account_store::RoutingSnapshot,
    providers: &[&str],
    now_ms: i64,
) -> HashSet<String> {
    if !providers.iter().any(|p| provider_in_scope(p)) {
        return HashSet::new();
    }
    let mut blocked = HashSet::new();
    for &provider in providers {
        if !provider_in_scope(provider) {
            continue;
        }
        let Some(list) = snapshot.by_provider.get(provider) else {
            continue;
        };
        for acc in list {
            if matches!(acc.get("enabled"), Some(Value::Bool(false))) {
                continue;
            }
            if is_rate_capped(acc, now_ms) {
                if let Some(id) = routing::account_id(acc) {
                    blocked.insert(id.to_string());
                }
            }
        }
    }
    blocked
}

/// 紧迫度（纯函数）：余额 ÷ 剩余天数 → 档位＋分数。
///
/// 「剩余天数」取最早到期积分包（见 `account_order::urgency_facts`）
/// ——loomy 账号记录没有 token 到期时刻（上游不给），积分包到期
/// 是这笔余额真正蒸发的时刻，就是老板定版里「到期钟」在本引擎
/// 里可观测的形态。档位：≤1 天＝2（临期，必须先烧）、≤3 天＝1、
/// 其余不进表（平常号保持原有位次，不参与重排——紧迫度只把
/// 临期号往前提，不打乱全场）。分数只在同档内分先后。
pub fn urgency_rank(remaining: f64, earliest_expiry_ms: i64, now_ms: i64) -> Option<UrgencyRank> {
    if !(remaining > 0.0) || earliest_expiry_ms <= now_ms {
        return None;
    }
    let days = (earliest_expiry_ms - now_ms) as f64 / DAY_MS;
    let tier = if days <= 1.0 {
        2
    } else if days <= 3.0 {
        1
    } else {
        return None;
    };
    Some(UrgencyRank {
        tier,
        score: remaining / days.max(0.25),
    })
}

/// 一批账号的紧迫度表（键＝账号 id，供 `plan_route` 查）。
/// 没有临期事实（无余额读数 / 无到期包）的账号不进表。
pub fn urgency_map(accounts: &[Value], now_ms: i64) -> HashMap<String, UrgencyRank> {
    let mut map = HashMap::new();
    for account in accounts {
        let Some(id) = routing::account_id(account) else {
            continue;
        };
        let config_key = account.get("usageConfigKey").and_then(Value::as_str);
        let Some((remaining, expiry)) =
            crate::server::core::account_order::urgency_facts(id, config_key, now_ms)
        else {
            continue;
        };
        if let Some(rank) = urgency_rank(remaining, expiry, now_ms) {
            map.insert(id.to_string(), rank);
        }
    }
    map
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const T0: i64 = 1_700_000_000_000;

    // ── percentile95 ────────────────────────────────────────────

    #[test]
    fn percentile95_edges() {
        assert_eq!(percentile95(&[]), 0);
        assert_eq!(percentile95(&[42]), 42);
        // 20 个样本：p95 取第 19 位（ceil(0.95*20)=19，1 起）
        let values: Vec<i64> = (1..=20).map(|n| n * 1000).collect();
        assert_eq!(percentile95(&values), 19_000);
        // 乱序输入结果一致
        let mut shuffled = values.clone();
        shuffled.reverse();
        assert_eq!(percentile95(&shuffled), 19_000);
    }

    // ── 冷却触发 ────────────────────────────────────────────────

    #[test]
    fn slow_p95_triggers_after_min_samples() {
        let tracker = HealthTracker::new();
        // 前 19 次慢 attempt：样本不足，不触发
        for i in 0..19 {
            assert!(
                tracker.record_attempt("a", T0 + i * 1000, Some(40_000), false).is_none(),
                "第 {} 次不应触发（样本不足）",
                i + 1
            );
        }
        // 第 20 次：p95=40s > 30s 触发，首次时长 30 分钟
        let decision = tracker
            .record_attempt("a", T0 + 19_000, Some(40_000), false)
            .expect("第 20 次慢样本应触发冷却");
        assert_eq!(decision.samples, 20);
        assert_eq!(decision.responded, 20);
        assert_eq!(decision.p95_ms, 40_000);
        assert_eq!(decision.duration_ms, COOLDOWN_BASE_MS);
        assert_eq!(decision.offense, 1);
        // 触发后样本窗已清：再来一次慢样本不重复触发
        assert!(tracker.record_attempt("a", T0 + 20_000, Some(40_000), false).is_none());
    }

    #[test]
    fn fast_attempts_never_trigger() {
        let tracker = HealthTracker::new();
        for i in 0..20 {
            assert!(tracker
                .record_attempt("a", T0 + i * 1000, Some(2_000), false)
                .is_none());
        }
    }

    #[test]
    fn p95_below_limit_does_not_trigger_even_with_some_slow() {
        // 20 个样本里 1 个 60s、19 个 2s（慢样本占 5%）：nearest-rank
        // p95 落在 2s 档，不触发——偶发一次慢不是病号，不能把号摘了
        let tracker = HealthTracker::new();
        for i in 0..19 {
            assert!(tracker
                .record_attempt("a", T0 + i * 1000, Some(2_000), false)
                .is_none());
        }
        assert!(tracker
            .record_attempt("a", T0 + 19_000, Some(60_000), false)
            .is_none());
        // 再来一个慢样本（2/21 ≈ 9.5%）：p95 被顶进慢档，触发
        let decision = tracker
            .record_attempt("a", T0 + 20_000, Some(60_000), false)
            .expect("慢样本占比越过 5% 后 p95 应超标触发");
        assert_eq!(decision.p95_ms, 60_000);
    }

    #[test]
    fn no_response_ratio_triggers() {
        // 20 次里 6 次无首响（30% ≥ 30%）：有首响的虽快，照样触发
        let tracker = HealthTracker::new();
        let mut decision = None;
        for i in 0..20 {
            let no_response = i < 6;
            decision = tracker.record_attempt(
                "a",
                T0 + i * 1000,
                if no_response { None } else { Some(1_500) },
                no_response,
            );
        }
        let decision = decision.expect("无首响占比 30% 应触发冷却");
        assert_eq!(decision.no_response, 6);
        assert_eq!(decision.responded, 14);
    }

    #[test]
    fn no_response_below_ratio_does_not_trigger() {
        // 20 次里 2 次无首响（10% < 30%），其余都快：不触发
        let tracker = HealthTracker::new();
        for i in 0..20 {
            let no_response = i < 2;
            assert!(tracker
                .record_attempt(
                    "a",
                    T0 + i * 1000,
                    if no_response { None } else { Some(1_500) },
                    no_response,
                )
                .is_none());
        }
    }

    #[test]
    fn stale_samples_expire_out_of_window() {
        // 11 分钟前的 19 次慢样本已过期：若不计过期它们加上现在这
        // 1 次正好凑满下限 20 并触发——不触发即证明旧样本已滑出
        let tracker = HealthTracker::new();
        for i in 0..19 {
            tracker.record_attempt("a", T0 + i * 1000, Some(40_000), false);
        }
        let later = T0 + FRT_WINDOW_MS + 60_000;
        assert!(tracker.record_attempt("a", later, Some(40_000), false).is_none());
    }

    #[test]
    fn repeat_offenses_escalate_duration_and_cap() {
        let tracker = HealthTracker::new();
        let mut durations = Vec::new();
        let mut now = T0;
        for _ in 0..4 {
            for i in 0..20 {
                let decision = tracker.record_attempt("a", now + i * 1000, Some(40_000), false);
                if let Some(decision) = decision {
                    durations.push(decision.duration_ms);
                }
            }
            now += 60 * 60_000; // 一小时后再犯（仍在 24h 升级窗内）
        }
        assert_eq!(
            durations,
            vec![
                30 * 60_000,
                60 * 60_000,
                120 * 60_000,
                120 * 60_000 // 第 4 次封顶
            ]
        );
    }

    #[test]
    fn offense_memory_expires_after_24h() {
        let tracker = HealthTracker::new();
        for i in 0..20 {
            tracker.record_attempt("a", T0 + i * 1000, Some(40_000), false);
        }
        // 25 小时后再犯：升级链已过期，回到 30 分钟基数
        let later = T0 + OFFENSE_WINDOW_MS + 60 * 60_000;
        let mut decision = None;
        for i in 0..20 {
            decision = tracker.record_attempt("a", later + i * 1000, Some(40_000), false);
        }
        let decision = decision.expect("应再次触发");
        assert_eq!(decision.offense, 1);
        assert_eq!(decision.duration_ms, COOLDOWN_BASE_MS);
    }

    #[test]
    fn accounts_are_independent() {
        let tracker = HealthTracker::new();
        for i in 0..20 {
            tracker.record_attempt("a", T0 + i * 1000, Some(40_000), false);
        }
        // b 一条没记过：速率窗为 0、慢样本不触发
        assert_eq!(tracker.attempts_in_rate_window("b", T0), 0);
        assert!(tracker.record_attempt("b", T0, Some(40_000), false).is_none());
    }

    // ── 速率天花板 ──────────────────────────────────────────────

    #[test]
    fn rate_window_counts_and_expires() {
        let tracker = HealthTracker::new();
        for i in 0..3 {
            tracker.record_attempt("a", T0 + i * 1000, Some(100), false);
        }
        assert_eq!(tracker.attempts_in_rate_window("a", T0 + 3000), 3);
        // 三个样本的龄期都越过 60 秒窗后全部滑出（边界口径：龄期
        // 恰好等于窗口长时仍计入，超过才过期，与记账侧修剪一致）
        assert_eq!(tracker.attempts_in_rate_window("a", T0 + RATE_WINDOW_MS + 2001), 0);
    }

    #[test]
    fn rate_cap_predicate_respects_scope_and_threshold() {
        let loomy = json!({ "id": "acct-rate-loomy", "provider": "loomy", "enabled": true });
        let other = json!({ "id": "acct-rate-other", "provider": "codearts", "enabled": true });
        for i in 0..RATE_MAX_ATTEMPTS {
            shared().record_attempt("acct-rate-loomy", T0 + i as i64 * 100, Some(100), false);
            shared().record_attempt("acct-rate-other", T0 + i as i64 * 100, Some(100), false);
        }
        let now = T0 + RATE_MAX_ATTEMPTS as i64 * 100;
        assert!(is_rate_capped(&loomy, now), "loomy 达上限应被封顶");
        assert!(!is_rate_capped(&other, now), "范围外的家不生效");
        let ids = rate_capped_ids(&[loomy.clone(), other], now);
        assert!(ids.contains("acct-rate-loomy"));
        assert!(!ids.contains("acct-rate-other"));
        shared().forget("acct-rate-loomy");
        shared().forget("acct-rate-other");
    }

    #[test]
    fn provider_scope_is_loomy_only_initially() {
        assert!(provider_in_scope("loomy"));
        assert!(!provider_in_scope("codearts"));
        assert!(!provider_in_scope("raccoon"));
    }

    // ── 紧迫度 ──────────────────────────────────────────────────

    #[test]
    fn urgency_rank_tiers_and_score() {
        // 12 小时后到期、余额 900：tier 2，score=900/0.5（天数下限 0.25 不咬）
        let rank = urgency_rank(900.0, T0 + 12 * 60 * 60_000, T0).expect("临期应有 rank");
        assert_eq!(rank.tier, 2);
        assert!((rank.score - 1800.0).abs() < 0.01);
        // 2 天后到期：tier 1
        let rank = urgency_rank(900.0, T0 + 2 * 86_400_000, T0).expect("2 天应有 rank");
        assert_eq!(rank.tier, 1);
        // 恰好 1 天边界：tier 2
        assert_eq!(urgency_rank(10.0, T0 + 86_400_000, T0).unwrap().tier, 2);
        // 恰好 3 天边界：tier 1
        assert_eq!(urgency_rank(10.0, T0 + 3 * 86_400_000, T0).unwrap().tier, 1);
    }

    #[test]
    fn urgency_rank_rejects_non_urgent() {
        // 4 天后到期：平常号，不进表
        assert!(urgency_rank(900.0, T0 + 4 * 86_400_000, T0).is_none());
        // 余额为 0：没什么可抢救的
        assert!(urgency_rank(0.0, T0 + 60 * 60_000, T0).is_none());
        // 已过期
        assert!(urgency_rank(900.0, T0 - 1, T0).is_none());
    }

    // ── 暂存区 ──────────────────────────────────────────────────

    #[test]
    fn cooldown_stash_and_drain() {
        let decision = CooldownDecision {
            samples: 8,
            responded: 8,
            p95_ms: 40_000,
            no_response: 0,
            duration_ms: COOLDOWN_BASE_MS,
            offense: 1,
        };
        stash_cooldown("acct-health-stash", decision);
        let drained = drain_cooldowns();
        let mine: Vec<_> = drained.iter().filter(|(id, _)| id == "acct-health-stash").collect();
        assert_eq!(mine.len(), 1);
        assert_eq!(mine[0].1.samples, 8);
        let again = drain_cooldowns();
        assert!(again.iter().all(|(id, _)| id != "acct-health-stash"));
    }

    #[test]
    fn pending_cooldown_waits_for_idle_and_blocks_new_routes() {
        let busy_id = "acct-health-pending-busy";
        let idle_id = "acct-health-pending-idle";
        let decision = CooldownDecision {
            samples: 20,
            responded: 20,
            p95_ms: 40_000,
            no_response: 0,
            duration_ms: COOLDOWN_BASE_MS,
            offense: 1,
        };
        stash_cooldown(busy_id, decision);
        stash_cooldown(idle_id, decision);

        let busy_acc = json!({ "id": busy_id, "provider": "loomy", "enabled": true });
        let idle_acc = json!({ "id": idle_id, "provider": "loomy", "enabled": true });
        assert!(is_pending_cooldown(busy_id));
        assert!(is_rate_capped(&busy_acc, T0));
        let capped = rate_capped_ids(&[busy_acc.clone(), idle_acc.clone()], T0);
        assert!(capped.contains(busy_id));
        assert!(capped.contains(idle_id));

        let ready = drain_ready_cooldowns(|id| id == idle_id);
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].0, idle_id);
        assert!(!is_pending_cooldown(idle_id));
        assert!(is_pending_cooldown(busy_id), "在途连接未结束的账号应留在暂存区");
        assert!(is_rate_capped(&busy_acc, T0), "留存期间选路必须继续避让");

        let finished = drain_ready_cooldowns(|id| id == busy_id);
        assert_eq!(finished.len(), 1);
        assert_eq!(finished[0].0, busy_id);
        assert!(!is_pending_cooldown(busy_id));
    }
}
