use std::sync::Arc;

use crate::server::logging;

use super::super::scheduler_bridge::SchedulerSettleContext;
use super::RequestTelemetry;

impl RequestTelemetry {
    pub(crate) fn set_scheduler_settle(&self, ctx: Arc<SchedulerSettleContext>) {
        if let Ok(mut guard) = self.scheduler_settle.lock() {
            *guard = Some(ctx);
        }
    }

    pub(crate) fn set_governance(&self, governance: Arc<crate::server::core::governance::GovernanceEngine>) {
        let mut guard = self
            .governance
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(governance);
    }

    fn governance(&self) -> Arc<crate::server::core::governance::GovernanceEngine> {
        self.governance
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
            .unwrap_or_else(crate::server::core::governance::global)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn settle_scheduler(
        &self,
        account_id: &str,
        status: i64,
        ttft_ms: Option<i64>,
        duration_ms: i64,
        prompt_tokens: i64,
        completion_tokens: i64,
        cached_tokens: i64,
        credit: Option<f64>,
        error: Option<&str>,
        now_ms: i64,
    ) {
        let ctx = self
            .scheduler_settle
            .lock()
            .ok()
            .and_then(|mut g| g.take());
        if let Some(ctx) = ctx {
            ctx.settle(
                account_id,
                status,
                ttft_ms,
                duration_ms,
                prompt_tokens,
                completion_tokens,
                cached_tokens,
                credit,
                error,
                now_ms,
            );
        }
    }

    /// 模型门控判定（调度加固模块 1+2 的接线点）：响应处理路径拿到上游
    /// 实际返回的 model 时调用 —— 流式在首个带 model 的帧、聚合在首帧。
    ///
    /// 一次尝试只判一次（以 `attempts` 计数为键去重）：同一尝试后续帧的
    /// model 是同一个值，重复判定只会把窗口计数灌水。
    pub fn check_response_model(&self, actual: &str) -> Option<String> {
        let (wire, account, attempts) = {
            let guard = self.lock();
            (guard.upstream_model.clone(), guard.account_id.clone(), guard.attempts)
        };
        {
            let mut checked = self
                .model_gate_checked_attempt
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if *checked == attempts {
                return None;
            }
            *checked = attempts;
        }
        let now = logging::now_ms();
        if let Some(text) = self.governance().observe_response_model(&wire, actual, &account, now) {
            logging::log("[ModelGate]", &format!("{text}（账号 {account}）"));
            self.note_attempt_notice(&text);
            Some(text)
        } else {
            None
        }
    }

    /// 受限签名喂入（R1/R2/R3/R5 的数据面）：把一轮 attempt 喂给进程内状态表。
    pub(super) fn note_attempt_raccoon(
        &self,
        attempts: i64,
        account_id: &str,
        provider: &str,
        wire_model: &str,
        error_text: Option<&str>,
    ) {
        {
            let mut checked = self
                .raccoon_checked_attempt
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if *checked == attempts {
                return;
            }
            *checked = attempts;
        }
        let now = logging::now_ms();
        if let Some(event) = self.governance().observe_restriction_attempt(
            account_id,
            provider,
            crate::server::core::governance::restriction_guard::Cohort::Untagged,
            wire_model,
            error_text,
            now,
        ) {
            logging::log(
                "[RestrictionGuard]",
                &format!(
                    "账号 {} 命中上游受限签名（模型 {}），进入 restricted 休息态（缺省 4 小时）；事发前 1 小时该号 attempt {} 次、当日已承接模型 {} 种",
                    event.account_id, event.model, event.attempts_prev_hour, event.models_prev_day
                ),
            );
            self.note_attempt_notice("命中上游受限签名（200109/模型受限），账号已进入 restricted 休息态");
        }
    }

    pub(super) fn note_attempt_health(
        &self,
        attempts: i64,
        account_id: &str,
        provider: &str,
        started_at: Option<i64>,
        response_at: Option<i64>,
        status: Option<i64>,
        has_error: bool,
    ) {
        let gov = self.governance();
        if account_id.is_empty() || !gov.account_health.provider_in_scope(provider) {
            return;
        }
        {
            let mut checked = self
                .health_checked_attempt
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if *checked == attempts {
                return;
            }
            *checked = attempts;
        }
        let frt_ms = match (started_at, response_at) {
            (Some(started), Some(response)) => Some(response.saturating_sub(started).max(0)),
            _ => None,
        };
        let no_response = response_at.is_none()
            && match status {
                None => has_error,
                Some(408) => true,
                Some(code) if code >= 500 => has_error,
                Some(_) => false,
            };
        let now = logging::now_ms();
        if let Some(decision) =
            gov.observe_health_attempt(provider, account_id, now, frt_ms, no_response)
        {
            logging::log(
                "[AccountHealth]",
                &format!("账号 {account_id} {}", decision.reason_text()),
            );
            self.note_attempt_notice(&format!(
                "首字长尾/无首响超标，账号将进入冷却（{} 分钟）",
                decision.duration_ms / 60_000
            ));
        }
    }
}
