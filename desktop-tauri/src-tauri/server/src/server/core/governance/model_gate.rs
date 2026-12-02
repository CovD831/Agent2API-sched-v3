//! Model substitution gate & rolling-window quarantine classifier.
//!
//! Detects silent upstream model substitution by comparing normalized wire model vs
//! reported response model, and stages account quarantine patches when substitution
//! breaches the rolling threshold.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use serde_json::{json, Map, Value};

/// Minimum substitution count in the rolling window before triggering quarantine.
pub const SUBSTITUTION_MIN_COUNT: usize = 5;
/// Minimum substitution ratio in the rolling window before triggering quarantine.
pub const SUBSTITUTION_RATIO: f64 = 0.5;
/// Rolling window duration (30 minutes).
pub const WINDOW_MS: i64 = 30 * 60 * 1000;
/// Maximum rolling window samples retained per account.
pub const WINDOW_MAX_ATTEMPTS: usize = 20;

/// Per-attempt model-gate verdict.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateVerdict {
    Match,
    Substituted { actual: String },
    Unreported,
}

/// Minimal model normalization (trim + lowercase).
pub fn normalize_model(name: &str) -> String {
    name.trim().to_lowercase()
}

/// Compare requested wire model against actual reported response model.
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
        GateVerdict::Substituted {
            actual: actual.to_string(),
        }
    }
}

/// Attempt error text recorded when upstream returns a mismatched model.
pub fn substituted_error_text(wire_model: &str, actual: &str) -> String {
    format!("上游返回模型不符：请求 {wire_model}、实际返回 {actual}")
}

/// Rolling-window evidence attached when quarantine is triggered.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct QuarantineDecision {
    pub substitutions: usize,
    pub total: usize,
}

impl QuarantineDecision {
    pub fn ratio(&self) -> f64 {
        if self.total == 0 {
            0.0
        } else {
            self.substitutions as f64 / self.total as f64
        }
    }
}

/// Pure in-memory per-account substitution rolling-window counter.
#[derive(Debug, Default)]
pub struct SubstitutionTracker {
    windows: Mutex<HashMap<String, VecDeque<(i64, bool)>>>,
}

impl SubstitutionTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record(
        &self,
        account_id: &str,
        now_ms: i64,
        substituted: bool,
    ) -> Option<QuarantineDecision> {
        let mut guard = self
            .windows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let window = guard.entry(account_id.to_string()).or_default();
        window.push_back((now_ms, substituted));
        while let Some((ts, _)) = window.front() {
            if now_ms.saturating_sub(*ts) > WINDOW_MS {
                window.pop_front();
            } else {
                break;
            }
        }
        while window.len() > WINDOW_MAX_ATTEMPTS {
            window.pop_front();
        }
        let total = window.len();
        let substitutions = window.iter().filter(|(_, flag)| *flag).count();
        if substitutions >= SUBSTITUTION_MIN_COUNT
            && total > 0
            && (substitutions as f64 / total as f64) >= SUBSTITUTION_RATIO
        {
            Some(QuarantineDecision {
                substitutions,
                total,
            })
        } else {
            None
        }
    }

    pub fn forget(&self, account_id: &str) {
        let mut guard = self
            .windows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.remove(account_id);
    }
}

/// Build the account update patch persisted on quarantine.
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

/// Owned per-server model-gate controller (zero process-global singletons).
#[derive(Debug, Default)]
pub struct ModelGateController {
    tracker: SubstitutionTracker,
    pending: Mutex<HashMap<String, QuarantineDecision>>,
}

impl ModelGateController {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn check_and_record(
        &self,
        wire_model: &str,
        actual: &str,
        account_id: &str,
        now_ms: i64,
    ) -> Option<(String, Option<QuarantineDecision>)> {
        match classify(wire_model, Some(actual)) {
            GateVerdict::Match => {
                if !account_id.is_empty() {
                    self.tracker.record(account_id, now_ms, false);
                }
                None
            }
            GateVerdict::Substituted {
                actual: actual_model,
            } => {
                let text = substituted_error_text(wire_model, &actual_model);
                let decision = if !account_id.is_empty() {
                    let triggered = self.tracker.record(account_id, now_ms, true);
                    if let Some(d) = triggered {
                        self.stash_quarantine(account_id, d);
                    }
                    triggered
                } else {
                    None
                };
                Some((text, decision))
            }
            GateVerdict::Unreported => None,
        }
    }

    pub fn stash_quarantine(&self, account_id: &str, decision: QuarantineDecision) {
        let mut guard = self
            .pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.insert(account_id.to_string(), decision);
    }

    pub fn drain_quarantine(&self) -> Vec<(String, QuarantineDecision)> {
        let mut guard = self
            .pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.drain().collect()
    }

    pub fn forget(&self, account_id: &str) {
        self.tracker.forget(account_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T0: i64 = 1_700_000_000_000;

    #[test]
    fn classify_match_exact() {
        assert_eq!(
            classify("deepseek-v4.1-flash", Some("deepseek-v4.1-flash")),
            GateVerdict::Match
        );
    }

    #[test]
    fn classify_match_after_normalize() {
        assert_eq!(
            classify("DeepSeek-V4.1-Flash", Some(" deepseek-v4.1-flash ")),
            GateVerdict::Match
        );
    }

    #[test]
    fn classify_substituted_spark() {
        assert_eq!(
            classify("deepseek-v4.1-flash", Some("spark-x2.6-low")),
            GateVerdict::Substituted {
                actual: "spark-x2.6-low".to_string()
            }
        );
    }

    #[test]
    fn classify_substituted_any_model_not_just_spark() {
        assert_eq!(
            classify("glm-5.3", Some("qwen3-max")),
            GateVerdict::Substituted {
                actual: "qwen3-max".to_string()
            }
        );
    }

    #[test]
    fn classify_unreported_when_missing_or_blank() {
        assert_eq!(
            classify("deepseek-v4.1-flash", None),
            GateVerdict::Unreported
        );
        assert_eq!(
            classify("deepseek-v4.1-flash", Some("")),
            GateVerdict::Unreported
        );
        assert_eq!(
            classify("deepseek-v4.1-flash", Some("   ")),
            GateVerdict::Unreported
        );
        assert_eq!(classify("", Some("spark-x2.6-low")), GateVerdict::Unreported);
        assert_eq!(
            classify("   ", Some("spark-x2.6-low")),
            GateVerdict::Unreported
        );
    }

    #[test]
    fn error_text_keeps_legacy_shape() {
        assert_eq!(
            substituted_error_text("deepseek-v4.1-flash", "spark-x2.6-low"),
            "上游返回模型不符：请求 deepseek-v4.1-flash、实际返回 spark-x2.6-low"
        );
    }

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
        let decision = decision.expect("5th substitution at 100% must trigger quarantine");
        assert_eq!(decision.substitutions, 5);
        assert_eq!(decision.total, 5);
    }

    #[test]
    fn five_substitutions_below_ratio_do_not_trigger() {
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
        let tracker = SubstitutionTracker::new();
        for i in 0..4 {
            tracker.record("acct-a", T0 + i * 1000, true);
        }
        let later = T0 + WINDOW_MS + 60_000;
        assert!(tracker.record("acct-a", later, true).is_none());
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
        assert!(tracker.record("acct-b", T0, false).is_none());
    }

    #[test]
    fn forget_clears_window() {
        let tracker = SubstitutionTracker::new();
        for i in 0..4 {
            tracker.record("acct-a", T0 + i * 1000, true);
        }
        tracker.forget("acct-a");
        assert!(tracker.record("acct-a", T0 + 5000, true).is_none());
    }

    #[test]
    fn quarantine_patch_shape() {
        let decision = QuarantineDecision {
            substitutions: 6,
            total: 10,
        };
        let patch = quarantine_patch(&decision, T0);
        assert_eq!(patch.get("enabled"), Some(&json!(false)));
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
        let reason = patch
            .get("lifecycleReason")
            .and_then(Value::as_str)
            .unwrap_or("");
        assert!(reason.contains("6/10"));
    }

    #[test]
    fn quarantine_stash_and_drain() {
        let ctrl = ModelGateController::new();
        ctrl.stash_quarantine(
            "acct-stash",
            QuarantineDecision {
                substitutions: 5,
                total: 8,
            },
        );
        ctrl.stash_quarantine(
            "acct-stash",
            QuarantineDecision {
                substitutions: 6,
                total: 9,
            },
        );
        let drained = ctrl.drain_quarantine();
        assert_eq!(drained.len(), 1);
        assert_eq!(drained[0].0, "acct-stash");
        assert_eq!(drained[0].1.substitutions, 6);
        assert!(ctrl.drain_quarantine().is_empty());
    }
}
