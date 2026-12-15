use serde_json::Value;

use crate::server::core::providers::custom::forward as custom_forward;
use crate::server::errors::GatewayError;
use crate::server::logging;

use super::super::payload::{send_body, ProviderContext};
use super::super::{
    account_label, cancellation, connections::ConnectionGuard, describe_proxy, rotate,
    ForwardOutcome, InFlightGuard, RouteTarget, UpstreamService,
};
use super::{cap_cleared, limit_model_label, model_of, QueueState};

/// 轮询出网档（`core::proxy_rotate`）在 429 时**原地换出口**的次数上限。
///
/// 为什么是 3：OpenCode Zen 免费档的 429 按 IP 判（这个出口的额度用完），换出口
/// 就有机会过；但一次请求也不该无限换下去 —— 池里几十个出口全试一遍意味着
/// 几十次往返，客户端白等。换满 3 个仍 429，按「这台账号此刻确实被上游拒了」
/// 收尾（走既有的按模型冷却 + 顺延下一个账号），与没有轮询时的行为一致。
const MAX_ROTATE_EXIT_RETRIES: usize = 3;

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_custom_attempt<'a>(
    service: &UpstreamService,
    ctx: &ProviderContext<'a>,
    state: &mut QueueState<'a>,
    provider_ids: &[&str],
    cooldown_keys: &rotate::CooldownKeys<'_>,
    target: RouteTarget,
    attempt_key: &str,
    slot: &mut Option<InFlightGuard>,
    connections: &mut ConnectionGuard,
) -> Result<Option<ForwardOutcome>, GatewayError> {
    let failed_target = target.clone();
    let custom_account_id = target.account_id.clone();
    match attempt_custom(service, ctx, target, slot, connections, state.degraded, &mut state.budget).await {
        Ok(outcome) => {
            if let Some(account_id) = custom_account_id.as_deref() {
                if !failed_target.pool_overflow {
                    service.route.sticky_bind(
                        &state.conv_key,
                        &state.model,
                        attempt_key,
                        state.sticky_source,
                        logging::now_ms(),
                        ctx.routing.settings.sticky.ttl_ms().unwrap_or(0),
                        state.sticky_generation,
                    );
                }
                service.route.backoff_clear(account_id);
                service.route.sink_clear(account_id);
            }
            Ok(Some(outcome))
        }
        Err(mut error) => {
            if ctx.telemetry.replay_guard().blocked() {
                return Err(error);
            }
            if super::super::vision_compat::handles_error(ctx, &error) {
                return Err(error);
            }
            // 手动终止优先（与无状态路径同一判定与理由）：不把已受理的
            // 终止当成「这一轮失败」去顺延下一个账号
            if ctx.telemetry.is_cancelled() {
                ctx.telemetry.finish_last_attempt(
                    Some(cancellation::MANUAL_TERMINATED_STATUS),
                    Some(cancellation::MANUAL_TERMINATED),
                );
                return Err(cancellation::cancelled_error());
            }
            if super::super::error_policy_finish::finish_failure(
                service,
                ctx,
                provider_ids,
                cooldown_keys,
                &failed_target,
                &mut error,
                &mut state.tried_ids,
                &mut state.switches_left,
                state.switch_total,
            ) {
                state.last_error = Some(error);
                return Ok(None);
            }
            Err(error)
        }
    }
}

/// **自定义提供商**的一次转发（第二阶段；与 `attempt_stateful` 同形状）。
async fn attempt_custom(
    service: &UpstreamService,
    ctx: &ProviderContext<'_>,
    target: RouteTarget,
    slot: &mut Option<InFlightGuard>,
    connections: &mut ConnectionGuard,
    degraded: bool,
    budget: &mut super::RetryBudget,
) -> Result<ForwardOutcome, GatewayError> {
    if ctx.telemetry.replay_guard().blocked() {
        return Err(super::super::replay_guard::blocked_error());
    }
    let provider_id = target.provider.clone();
    // 旁路记账：本 provider + 本账号是这一轮的实际承载者（attempts +1）。
    let attempt_account = account_label(
        target.account.as_ref(),
        target.account_id.as_deref().unwrap_or(""),
        &Value::Null,
    );
    ctx.telemetry.note_quota_channel(target.account.as_ref());
    ctx.telemetry
        .note_attempt(target.account_id.as_deref(), &attempt_account, &provider_id);
    ctx.telemetry
        .note_attempt_started(&provider_id, &attempt_account);
    if let Some(notice) = target.proxy_notice.as_deref() {
        ctx.telemetry.note_attempt_notice(notice);
    }
    let started_at = logging::now_ms();
    let native = if super::super::native_payload::eligible(ctx, &provider_id)? {
        ctx.native
    } else {
        None
    };
    let send = match native {
        Some(native) => {
            super::super::native_payload::prepare(ctx, native, &provider_id, target.account.as_ref(), degraded)
        }
        None => send_body(ctx, &provider_id, target.account.as_ref(), degraded).await,
    };
    let wire_model = if ctx.routing.group.is_some()
        || ctx.direct_model.is_some()
        || ctx.routing.channel_upstream_model(&provider_id).is_some()
    {
        send.wire_model.clone()
    } else {
        custom_forward::cooldown_model(&provider_id, &model_of(ctx.body))
    };
    ctx.telemetry.note_upstream_model(&wire_model);
    logging::verbose(
        "[Upstream]",
        &format!(
            "自定义转发 model={} stream={} account={} priority={} 出口={} provider={provider_id}",
            limit_model_label(&model_of(ctx.body), &custom_forward::cooldown_model(&provider_id, &model_of(ctx.body))),
            ctx.stream,
            target.account_id.as_deref().unwrap_or("-"),
            target
                .priority
                .map(|value| value.to_string())
                .unwrap_or_else(|| "-".to_string()),
            describe_proxy(target.proxy.as_ref()),
        ),
    );
    let mut proxy = target.proxy.clone();
    let mut rotate_left = if custom_forward::is_rotate_account(target.account.as_ref()) {
        MAX_ROTATE_EXIT_RETRIES
    } else {
        0
    };
    let mut last_error = None;
    loop {
        if ctx.telemetry.replay_guard().blocked() {
            let error = last_error.unwrap_or_else(super::super::replay_guard::blocked_error);
            ctx.telemetry
                .finish_last_attempt(Some(i64::from(error.status_code)), Some(&error.message));
            return Err(error);
        }
        match custom_forward::forward(
            &service.store,
            &provider_id,
            target.account_id.as_deref().unwrap_or(""),
            &send.body,
            native.map(|native| native.protocol),
            ctx.client_headers,
            ctx.direct_model
                .as_ref()
                .map(|_| model_of(ctx.body))
                .as_deref()
                .or_else(|| ctx.routing.group.as_ref().map(|group| group.model.as_str())),
            proxy.clone(),
            ctx.stream,
            ctx.telemetry,
            slot,
            connections,
        )
        .await
        {
            Ok(outcome) => {
                let status = match &outcome {
                    ForwardOutcome::Stream { status, .. } => i64::from(*status),
                    ForwardOutcome::Completion { .. } => 200,
                    ForwardOutcome::Native(response) => i64::from(response.status),
                };
                cap_cleared(
                    service,
                    &target,
                    &custom_forward::cooldown_model(&provider_id, &model_of(ctx.body)),
                    &limit_model_label(
                        &model_of(ctx.body),
                        &custom_forward::cooldown_model(&provider_id, &model_of(ctx.body)),
                    ),
                    &Value::Null,
                    &provider_id,
                )
                .await;
                logging::verbose(
                    "[Upstream]",
                    &format!("自定义转发完成: HTTP {status}（{}ms）", logging::now_ms() - started_at),
                );
                ctx.telemetry.finish_last_attempt(Some(status), None);
                return Ok(outcome);
            }
            Err(mut error) => {
                if ctx.telemetry.replay_guard().blocked() || ctx.telemetry.response_started() {
                    ctx.telemetry
                        .finish_last_attempt(Some(i64::from(error.status_code)), Some(&error.message));
                    return Err(error);
                }
                let decision =
                    super::super::error_policy::for_error_with(&budget.policy, &provider_id, &wire_model, &error, false);
                super::super::error_policy::attach(&mut error, &decision);
                super::super::error_policy::note(ctx.telemetry, &decision, None);
                if decision.hard_stop {
                    ctx.telemetry
                        .finish_last_attempt(Some(i64::from(error.status_code)), Some(&error.message));
                    return Err(error);
                }
                if rotate_left > 0
                    && error.is_quota_limit()
                    && decision.retries()
                    && budget.can_wait(decision.retry_delay(0))
                {
                    if let Some(account_id) = target.account_id.as_deref() {
                        let store = service.store.clone();
                        let account_id = account_id.to_string();
                        let next =
                            crate::server::core::blocking::run(move || store.next_rotate_proxy(&account_id)).await;
                        if ctx.telemetry.replay_guard().blocked() {
                            ctx.telemetry
                                .finish_last_attempt(Some(i64::from(error.status_code)), Some(&error.message));
                            return Err(error);
                        }
                        match next? {
                            Ok(Some(next)) => {
                                let delay = decision.retry_delay(0);
                                if !budget.take_retry(delay) {
                                    return Err(error);
                                }
                                rotate_left -= 1;
                                let reason = format!(
                                    "轮询换出口重试（下一个 {label}）：上游 {status} 表示该出口已用完额度",
                                    label = describe_proxy(Some(&next)),
                                    status = error.status_code,
                                );
                                logging::verbose("[Upstream]", &format!("🔁 {reason}"));
                                ctx.telemetry.note_attempt_retry(
                                    &reason,
                                    Some(i64::from(error.status_code)),
                                    delay,
                                );
                                super::super::error_policy_send::sleep_or_cancel(ctx.telemetry, delay).await;
                                proxy = Some(next);
                                last_error = Some(error);
                                continue;
                            }
                            Ok(None) => {}
                            Err(reason) => {
                                ctx.telemetry.note_attempt_retry(&reason, None, 0);
                            }
                        }
                    }
                }
                if decision.retries() {
                    let delay = decision.retry_delay(0);
                    if budget.take_retry(delay) {
                        ctx.telemetry.note_attempt_retry(
                            "按统一错误规则在原账号重发",
                            Some(i64::from(error.status_code)),
                            delay,
                        );
                        super::super::error_policy_send::sleep_or_cancel(ctx.telemetry, delay).await;
                        last_error = Some(error);
                        continue;
                    }
                    super::super::error_policy::note(
                        ctx.telemetry,
                        &decision,
                        Some("重发次数或累计等待已用尽，不缩短上游恢复时间"),
                    );
                }
                logging::console_line("[CustomProvider]", &format!("❌ {}", error.message));
                ctx.telemetry
                    .finish_last_attempt(Some(i64::from(error.status_code)), Some(&error.message));
                return Err(error);
            }
        }
    }
}
