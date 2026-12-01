//! Spark 偷换门控（model-gate 重建）＋ spark-only 账号滚动窗隔离判定。
//!
//! ── 它解决什么 ───────────────────────────────────────────────
//! 上游（典型是 loomy）在过载时会**静默回落**：请求的是 deepseek/glm，
//! 实际返回 `spark-x2.6-low` 之类的低档模型，HTTP 仍是 200。2026-11-17
//! 一个事件窗内有 1,025 次 attempt 被这样顶包，成功量逐小时塌方。
//! 旧生产线 2026-11-14 上线过 model-gate v2，在 attempt 级以
//! 「上游返回模型不符」拒收（单日曾拦 25,537 次）；rebase 到本仓时
//! 该门控丢失（2026-11-28 的 v3.5.0 镜像里已无拦截记录）。本模块是
//! 重建：判定逻辑做成纯函数＋进程内滚动窗计数，判定点接线在
//! `provider_loop` 的 attempt 结果处理处。
//!
//! ── 判定口径 ───────────────────────────────────────────────
//! 只比「名字是否一致」，**不写死 spark 名单**：任何「返回 model 与
//! 本次 wire model 不一致」都算偷换——上游换什么牌子来顶包都拦得住，
//! 也不会因为名单过期而漏拦。两侧都做最小规范化（trim＋小写）：
//! 上游回的大小写/空白差异不是偷换，误杀正常流量比漏拦更伤。
//! 上游**不报** model（空）时不拦截：有些上游全程不给 model 字段，
//! 拿「没报」当「不符」会把整家误杀；这种情况只计观测、不进窗口。
//!
//! ── 隔离（模块 2）──────────────────────────────────────────
//! 单次偷换可能只是上游一过性抽风，**不因一次偷换停号**；但一个号
//! 在滚动窗内偷换占了大半，说明它的目录/额度已被上游打成 spark-only
//! （2026-11-16 普查：523/723 个 loomy 号只剩 spark 目录、264 万分
//! 承接不了正经流量），留池只会污染路由与统计。窗口＝最近 30 分钟
//! 或最近 20 次 attempt 先到为准；偷换 ≥5 次且占比 ≥50% 触发隔离：
//! 接线侧据 `quarantine_patch` 写 `enabled=false`＋生命周期字段。
//! 隔离不是删除、不是终局——`lifecycleState` 等字段是模块 4
//! （`core::account_lifecycle` 状态机＋周期复验）的读取面，本模块
//! 不负责复出；状态写 `quarantined`＋reasonCode=`spark_substitution`，
//! 模块 4 落地前的旧值 `quarantined_spark` 由状态机读侧兼容。
//!
//! ── 状态放内存 ─────────────────────────────────────────────
//! 滚动窗计数是运行期信号（与 `degrade` 同哲学）：重启清零可接受——
//! 真 spark-only 的号重启后很快会重新攒满窗口再被隔离，不需要为它
//! 引入落盘与清理的第二套判据。隔离动作本身落账号记录（持久），
//! 不随重启丢失。

use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, OnceLock};

use serde_json::{json, Map, Value};

/// 触发隔离所需的窗口内偷换次数下限。
pub const SUBSTITUTION_MIN_COUNT: usize = 5;
/// 触发隔离所需的窗口内偷换占比下限。
pub const SUBSTITUTION_RATIO: f64 = 0.5;
/// 滚动窗口的时间长度（毫秒）：最近 30 分钟。
pub const WINDOW_MS: i64 = 30 * 60 * 1000;
/// 滚动窗口的 attempt 数上限：最近 20 次（与时间窗先到为准）。
pub const WINDOW_MAX_ATTEMPTS: usize = 20;

/// 一次 attempt 的门控判定结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateVerdict {
    /// 返回 model 与请求一致（或规范化后一致）。
    Match,
    /// 返回 model 与请求不一致：偷换。`actual` 是上游实际返回的模型名。
    Substituted { actual: String },
    /// 上游没有报告 model：不拦截、只观测，不计入隔离窗口。
    Unreported,
}

/// 模型名最小规范化：去首尾空白＋转小写。
///
/// 只做这一层：上游在大小写/空白上的不讲究不是偷换；而更激进的
/// 归一化（去版本后缀、别名映射）会把「真换了一个相近模型」洗成
/// 一致，漏拦比误拦更危险，所以刻意不做。
pub fn normalize_model(name: &str) -> String {
    name.trim().to_lowercase()
}

/// 比对本次请求的 wire model 与上游实际返回 model。
///
/// `response_model` 为 `None` 或空白 ⇒ `Unreported`（见模块头口径）。
/// wire 基线为空白同理 ⇒ `Unreported`：没有请求基线就无从判偷换
/// （模型测试等不经选路的路径不记 wire，拿空基线硬判会把一切响应
/// 都判成偷换——聚合/捕获的既有测试正是这样被误伤的，2026-12-01）。
pub fn classify(wire_model: &str, response_model: Option<&str>) -> GateVerdict {
    if wire_model.trim().is_empty() {
        return GateVerdict::Unreported;
    }
    let actual = match response_model {
        Some(raw) if !raw.trim().is_empty() => raw.trim(),
        _ => return GateVerdict::Unreported,
    };
    if normalize_model(wire_model) == normalize_model(actual) {
        GateVerdict::Match
    } else {
        GateVerdict::Substituted { actual: actual.to_string() }
    }
}

/// 偷换 attempt 的落账文案（attempt 记录 error 字段）。
///
/// 与旧门控同一形态——巡检与病历统计都按「上游返回模型不符」在
/// attempt 级 error 字段里计数（行级 upstream_model 记的是最终成功
/// attempt 的模型，拿它判偷换会全漏），改文案等于改统计口径。
pub fn substituted_error_text(wire_model: &str, actual: &str) -> String {
    format!("上游返回模型不符：请求 {wire_model}、实际返回 {actual}")
}

/// 隔离触发时的窗口证据（次数与占比，供落账与日志）。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct QuarantineDecision {
    /// 窗口内偷换次数。
    pub substitutions: usize,
    /// 窗口内 attempt 总数。
    pub total: usize,
}

impl QuarantineDecision {
    /// 窗口内偷换占比。
    pub fn ratio(&self) -> f64 {
        if self.total == 0 { 0.0 } else { self.substitutions as f64 / self.total as f64 }
    }
}

/// 按账号的偷换滚动窗计数器（进程内，见模块头的状态哲学）。
#[derive(Default)]
pub struct SubstitutionTracker {
    windows: Mutex<HashMap<String, VecDeque<(i64, bool)>>>,
}

impl SubstitutionTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// 记一次 attempt 结果；达到隔离阈值时返回窗口证据。
    ///
    /// `now_ms` 由调用方传入（与全仓 `logging::now_ms()` 同口径），
    /// 便于测试用合成时间驱动窗口过期。`substituted` 只应由
    /// `classify` 判出的 `Substituted` 驱动；`Unreported` 不调用本
    /// 函数（不进窗口，见模块头口径）。
    pub fn record(&self, account_id: &str, now_ms: i64, substituted: bool) -> Option<QuarantineDecision> {
        let mut guard = self.windows.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let window = guard.entry(account_id.to_string()).or_default();
        window.push_back((now_ms, substituted));
        // 先按时间剪：窗口外的旧记录不参与判定（spark 事件窗来去都
        // 快，拿一小时前的偷换停今天的号是误伤）。
        while let Some((ts, _)) = window.front() {
            if now_ms.saturating_sub(*ts) > WINDOW_MS { window.pop_front(); } else { break; }
        }
        // 再按条数剪：高流量账号 30 分钟内远超 20 次，只看最近 20 次
        // 才反映「现在这个号是什么状态」。
        while window.len() > WINDOW_MAX_ATTEMPTS { window.pop_front(); }
        let total = window.len();
        let substitutions = window.iter().filter(|(_, flag)| *flag).count();
        if substitutions >= SUBSTITUTION_MIN_COUNT && total > 0 && (substitutions as f64 / total as f64) >= SUBSTITUTION_RATIO {
            Some(QuarantineDecision { substitutions, total })
        } else {
            None
        }
    }

    /// 隔离落盘后清掉该账号的窗口：隔离只触发一次，之后这个号的
    /// 状态由账号记录上的生命周期字段说了算，不再靠内存计数。
    pub fn forget(&self, account_id: &str) {
        let mut guard = self.windows.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.remove(account_id);
    }
}

/// 全局计数器（接线侧用）：进程内单例，与 `degrade` 的静态状态同级。
pub fn shared_tracker() -> &'static SubstitutionTracker {
    static TRACKER: OnceLock<SubstitutionTracker> = OnceLock::new();
    TRACKER.get_or_init(SubstitutionTracker::new)
}

/// 隔离动作要写进账号记录的字段（接线侧经 account_store 的
/// `update_account` 落盘）。
///
/// `enabled=false` 负责「立即摘除路由＋停用」；lifecycle 字段族是
/// 模块 4（`core::account_lifecycle` 状态机）的读取面：状态统一写
/// `quarantined`，spark 偷换是它的一个 reason 子类
/// （`lifecycleReasonCode="spark_substitution"`），证据在
/// `lifecycleReason` 里，并按状态机口径排好下次复验时间——不靠
/// 日志考古。模块 4 落地前写过的 `quarantined_spark` 旧值由状态机
/// 读侧兼容解析，本函数自模块 4 起只写新形态。
pub fn quarantine_patch(decision: &QuarantineDecision, now_ms: i64) -> Map<String, Value> {
    let mut patch = Map::new();
    patch.insert("enabled".to_string(), json!(false));
    patch.insert("lifecycleState".to_string(), json!("quarantined"));
    patch.insert(
        "lifecycleReasonCode".to_string(),
        json!(crate::server::core::account_lifecycle::REASON_SPARK_SUBSTITUTION),
    );
    patch.insert(
        "lifecycleReason".to_string(),
        json!(format!(
            "滚动窗内上游返回模型不符 {}/{} 次（占比 {:.0}%），判定 spark-only 自动隔离",
            decision.substitutions,
            decision.total,
            decision.ratio() * 100.0
        )),
    );
    patch.insert("lifecycleAt".to_string(), json!(now_ms));
    patch.insert(
        "lifecycleNextVerifyAt".to_string(),
        json!(now_ms.saturating_add(crate::server::core::account_lifecycle::VERIFY_INTERVAL_MS)),
    );
    patch
}

/// 待落盘的隔离决定（进程内暂存）。
///
/// ── 为什么要这一层 ──────────────────────────────────────────
/// 达阈值的判定发生在响应处理路径（telemetry / SSE / 聚合），那些位置
/// 手上没有账号存储；真正落盘（停用 + 标记）由转发主循环在请求入口与
/// 成功出口统一消费。判定与落盘因此解耦：判定点只管把决定暂存进来，
/// 主循环每轮把暂存区排空落盘 —— 流式响应在转发返回**之后**才判出的
/// 决定，也会被下一条请求的入口消费掉，不会丢。
fn pending_quarantine() -> &'static Mutex<std::collections::HashMap<String, QuarantineDecision>> {
    static PENDING: OnceLock<Mutex<std::collections::HashMap<String, QuarantineDecision>>> = OnceLock::new();
    PENDING.get_or_init(|| Mutex::new(std::collections::HashMap::new()))
}

/// 暂存一条隔离决定（同账号重复暂存以最后一次为准）。
pub fn stash_quarantine(account_id: &str, decision: QuarantineDecision) {
    let mut guard = pending_quarantine().lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    guard.insert(account_id.to_string(), decision);
}

/// 取走全部待落盘的隔离决定（取后暂存区清空）。
pub fn drain_quarantine() -> Vec<(String, QuarantineDecision)> {
    let mut guard = pending_quarantine().lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    guard.drain().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── classify ────────────────────────────────────────────────

    #[test]
    fn classify_match_exact() {
        assert_eq!(classify("deepseek-v4.1-flash", Some("deepseek-v4.1-flash")), GateVerdict::Match);
    }

    #[test]
    fn classify_match_after_normalize() {
        // 大小写与首尾空白差异不算偷换
        assert_eq!(classify("DeepSeek-V4.1-Flash", Some(" deepseek-v4.1-flash ")), GateVerdict::Match);
    }

    #[test]
    fn classify_substituted_spark() {
        assert_eq!(
            classify("deepseek-v4.1-flash", Some("spark-x2.6-low")),
            GateVerdict::Substituted { actual: "spark-x2.6-low".to_string() }
        );
    }

    #[test]
    fn classify_substituted_any_model_not_just_spark() {
        // 不写死 spark 名单：换成任何别的模型顶包都算偷换
        assert_eq!(
            classify("glm-5.3", Some("qwen3-max")),
            GateVerdict::Substituted { actual: "qwen3-max".to_string() }
        );
    }

    #[test]
    fn classify_unreported_when_missing_or_blank() {
        assert_eq!(classify("deepseek-v4.1-flash", None), GateVerdict::Unreported);
        assert_eq!(classify("deepseek-v4.1-flash", Some("")), GateVerdict::Unreported);
        assert_eq!(classify("deepseek-v4.1-flash", Some("   ")), GateVerdict::Unreported);
        // wire 基线为空同样不判：没有基线，任何响应都不该被判成偷换
        assert_eq!(classify("", Some("spark-x2.6-low")), GateVerdict::Unreported);
        assert_eq!(classify("   ", Some("spark-x2.6-low")), GateVerdict::Unreported);
    }

    #[test]
    fn error_text_keeps_legacy_shape() {
        // 巡检按此文案在 attempt error 字段计数，形态不许漂
        assert_eq!(
            substituted_error_text("deepseek-v4.1-flash", "spark-x2.6-low"),
            "上游返回模型不符：请求 deepseek-v4.1-flash、实际返回 spark-x2.6-low"
        );
    }

    // ── 滚动窗与隔离阈值 ────────────────────────────────────────

    const T0: i64 = 1_700_000_000_000;

    #[test]
    fn four_substitutions_do_not_trigger() {
        let tracker = SubstitutionTracker::new();
        for i in 0..4 {
            assert!(tracker.record("acct-a", T0 + i * 1000, true).is_none());
        }
    }

    #[test]
    fn fifth_substitution_at_full_ratio_triggers() {
        let tracker = SubstitutionTracker::new();
        let mut decision = None;
        for i in 0..5 {
            decision = tracker.record("acct-a", T0 + i * 1000, true);
        }
        let decision = decision.expect("第 5 次偷换且占比 100% 应触发隔离");
        assert_eq!(decision.substitutions, 5);
        assert_eq!(decision.total, 5);
    }

    #[test]
    fn five_substitutions_below_ratio_do_not_trigger() {
        // 5 次偷换但只占 5/20＝25%：是上游抽风、不是 spark-only
        let tracker = SubstitutionTracker::new();
        for i in 0..15 {
            assert!(tracker.record("acct-a", T0 + i * 1000, false).is_none());
        }
        for i in 15..20 {
            assert!(tracker.record("acct-a", T0 + i * 1000, true).is_none());
        }
    }

    #[test]
    fn ratio_boundary_exactly_half_triggers() {
        // 5/10＝50% 恰达阈值
        let tracker = SubstitutionTracker::new();
        let mut decision = None;
        for i in 0..5 {
            tracker.record("acct-a", T0 + i * 1000, false);
        }
        for i in 5..10 {
            decision = tracker.record("acct-a", T0 + i * 1000, true);
        }
        assert!(decision.is_some());
    }

    #[test]
    fn stale_records_expire_out_of_window() {
        // 31 分钟前的 4 次偷换已过期，不能和现在的 1 次拼成阈值
        let tracker = SubstitutionTracker::new();
        for i in 0..4 {
            tracker.record("acct-a", T0 + i * 1000, true);
        }
        let later = T0 + WINDOW_MS + 60_000;
        assert!(tracker.record("acct-a", later, true).is_none());
        // 窗口内此时只有 1 条；再补 4 条同窗偷换才触发
        let mut decision = None;
        for i in 1..5 {
            decision = tracker.record("acct-a", later + i * 1000, true);
        }
        assert!(decision.is_some());
    }

    #[test]
    fn accounts_are_independent() {
        let tracker = SubstitutionTracker::new();
        for i in 0..5 {
            tracker.record("acct-a", T0 + i * 1000, true);
        }
        // acct-b 一条没记过，不能被 acct-a 的窗口牵连
        assert!(tracker.record("acct-b", T0, false).is_none());
    }

    #[test]
    fn forget_clears_window() {
        let tracker = SubstitutionTracker::new();
        for i in 0..4 {
            tracker.record("acct-a", T0 + i * 1000, true);
        }
        tracker.forget("acct-a");
        // 清窗后从零计数：1 次偷换不触发
        assert!(tracker.record("acct-a", T0 + 5000, true).is_none());
    }

    // ── 隔离落盘字段 ────────────────────────────────────────────

    #[test]
    fn quarantine_patch_shape() {
        let decision = QuarantineDecision { substitutions: 6, total: 10 };
        let patch = quarantine_patch(&decision, T0);
        assert_eq!(patch.get("enabled"), Some(&json!(false)));
        // 模块 4 状态机形态：状态 quarantined＋reason 子类 spark_substitution
        assert_eq!(patch.get("lifecycleState"), Some(&json!("quarantined")));
        assert_eq!(
            patch.get("lifecycleReasonCode"),
            Some(&json!("spark_substitution"))
        );
        assert_eq!(
            patch.get("lifecycleNextVerifyAt"),
            Some(&json!(
                T0 + crate::server::core::account_lifecycle::VERIFY_INTERVAL_MS
            ))
        );
        assert_eq!(patch.get("lifecycleAt"), Some(&json!(T0)));
        let reason = patch.get("lifecycleReason").and_then(Value::as_str).unwrap_or("");
        assert!(reason.contains("6/10"), "reason 应带窗口证据数字，实际：{reason}");
    }

    // ── 待落盘暂存区 ────────────────────────────────────────────

    #[test]
    fn quarantine_stash_and_drain() {
        stash_quarantine("acct-stash", QuarantineDecision { substitutions: 5, total: 8 });
        stash_quarantine("acct-stash", QuarantineDecision { substitutions: 6, total: 9 });
        let drained = drain_quarantine();
        let mine: Vec<_> = drained.iter().filter(|(id, _)| id == "acct-stash").collect();
        assert_eq!(mine.len(), 1, "同账号重复暂存应只剩一条（最后一次为准）");
        assert_eq!(mine[0].1.substitutions, 6);
        // 排空后同账号不再出现
        let again = drain_quarantine();
        assert!(again.iter().all(|(id, _)| id != "acct-stash"));
    }
}
