use std::sync::Arc;

use serde_json::Value;

use crate::server::core::protocol::strip_internal_fields;
use crate::server::core::providers::adapter::ProviderAdapter;
use crate::server::errors::GatewayError;
use crate::server::logging;

use super::super::payload::{send_body, ProviderContext};
use super::super::{
    account_label, cancellation, connections::ConnectionGuard, describe_proxy, rotate,
    ForwardOutcome, InFlightGuard, RouteTarget, UpstreamService,
};
use super::{cap_cleared, limit_model_label, model_of, take_switch, try_skip_unavailable_provider, QueueState};

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_stateful_attempt<'a>(
    service: &UpstreamService,
    ctx: &ProviderContext<'a>,
    state: &mut QueueState<'a>,
    provider_ids: &[&str],
    cooldown_keys: &rotate::CooldownKeys<'_>,
    adapter_handle: Arc<dyn ProviderAdapter>,
    provider_id: &'static str,
    target: RouteTarget,
    attempt_key: &str,
    slot: &mut Option<InFlightGuard>,
    connections: &mut ConnectionGuard,
) -> Result<Option<ForwardOutcome>, GatewayError> {
    let stateful_account_id = target.account_id.clone();
    let failed_target = target.clone();
    match attempt_stateful(
        service,
        ctx,
        provider_id,
        adapter_handle.as_ref(),
        target,
        slot,
        connections,
        state.degraded,
        &mut state.budget,
    )
    .await
    {
        Ok(outcome) => {
            if let Some(account_id) = stateful_account_id.as_deref() {
                service.route.sticky_bind(
                    &state.conv_key,
                    &state.model,
                    attempt_key,
                    state.sticky_source,
                    logging::now_ms(),
                    ctx.routing.settings.sticky.ttl_ms().unwrap_or(0),
                    state.sticky_generation,
                );
                service.route.backoff_clear(account_id);
                service.route.sink_clear(account_id);
            }
            Ok(Some(crate::server::core::plugin_host::hold_adapter(outcome, adapter_handle)))
        }
        Err(mut error) => {
            if ctx.telemetry.replay_guard().blocked() {
                return Err(error);
            }
            if super::super::vision_compat::handles_error(ctx, &error) {
                return Err(error);
            }
            let failed_wire_model = failed_target
                .account
                .as_ref()
                .map(|a| cooldown_keys.for_account(a))
                .unwrap_or_else(|| cooldown_keys.for_provider(&failed_target.provider));
            let _ = super::super::scheduler_bridge::report_attempt_failure(
                service,
                stateful_account_id.as_deref(),
                &state.model,
                &failed_wire_model,
                &state.conv_key,
                state.sticky_ttl_ms,
                failed_target.attempt_deadline_ms,
                &error,
            );
            if error.code.as_deref() == Some("ttft_deadline_exceeded")
                && !ctx.telemetry.response_started()
                && ctx.pinned_account.is_none()
            {
                if !state.tried_ids.iter().any(|id| id == attempt_key) {
                    state.tried_ids.push(attempt_key.to_string());
                }
                if take_switch(&mut state.switches_left, state.switch_total) {
                    ctx.telemetry
                        .note_attempt_notice("首包超时触发救援，已冷却慢账号并切换备选号");
                    state.last_error = Some(error);
                    return Ok(None);
                }
            }
            if try_skip_unavailable_provider(
                service,
                ctx,
                provider_ids,
                cooldown_keys,
                &failed_target.provider,
                &error,
                &mut state.tried_ids,
                &mut state.switches_left,
                state.switch_total,
            ) {
                state.last_error = Some(error);
                return Ok(None);
            }
            if matches!(
                error.code.as_deref(),
                Some(
                    "plugin_busy"
                        | "gateway_busy"
                        | "account_busy"
                        | "plugin_resource_limit"
                        | "plugin_protocol_error"
                        | "plugin_trap"
                        | "plugin_response_started"
                        | "web_tools_invalid_request"
                )
            ) {
                return Err(error);
            }
            let account_unavailable = matches!(
                error.code.as_deref(),
                Some("account_model_unavailable" | "account_model_permissions_unknown")
            );
            if ctx.images.is_some() && !account_unavailable {
                return Err(error);
            }
            if ctx.telemetry.is_cancelled() {
                ctx.telemetry.finish_last_attempt(
                    Some(cancellation::MANUAL_TERMINATED_STATUS),
                    Some(cancellation::MANUAL_TERMINATED),
                );
                return Err(cancellation::cancelled_error());
            }
            if stateful_account_id.is_some() && !state.tried_ids.iter().any(|id| id == attempt_key) {
                state.tried_ids.push(attempt_key.to_string());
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

/// **有状态 provider** 的一次转发（架构文档 §4.2.1；`is_stateful` 为 true 的家走这条）。
#[allow(clippy::too_many_arguments)]
async fn attempt_stateful(
    service: &UpstreamService,
    ctx: &ProviderContext<'_>,
    provider_id: &str,
    adapter: &dyn ProviderAdapter,
    target: RouteTarget,
    slot: &mut Option<InFlightGuard>,
    connections: &mut ConnectionGuard,
    degraded: bool,
    budget: &mut super::RetryBudget,
) -> Result<ForwardOutcome, GatewayError> {
    if ctx.telemetry.replay_guard().blocked() {
        return Err(super::super::replay_guard::blocked_error());
    }
    let model = model_of(ctx.body);
    if target.account_id.is_none() && !adapter.allows_anonymous_default_session() {
        return Err(GatewayError::with_status(
            503,
            format!(
                "{} 没有可用账号，无账号可转发：请在账号页添加并启用账号",
                adapter.label()
            ),
        ));
    }
    if let Some(account_id) = target.account_id.clone() {
        let token_result = {
            let _refresh_guard =
                super::super::scheduler_bridge::acquire_refresh_guard(&account_id).await;
            adapter.ensure_access_token(&service.store, &account_id).await
        };
        if let Err(error) = token_result {
            if ctx.telemetry.replay_guard().blocked() {
                return Err(error);
            }
            if crate::server::core::providers::is_scoped_runtime_provider(provider_id)
                || adapter.forwards_response() && !adapter.is_stateful()
                || super::super::scheduler_bridge::is_dead_account_error(
                    error.status_code,
                    &error.message,
                )
                || crate::server::core::plugin_host::wasm::catalog::needs_permission_refresh(
                    provider_id,
                    &account_id,
                )
            {
                let name = account_label(target.account.as_ref(), &account_id, &Value::Null);
                ctx.telemetry.note_attempt(Some(&account_id), &name, provider_id);
                ctx.telemetry.note_attempt_started(provider_id, &name);
                ctx.telemetry
                    .finish_last_attempt(Some(i64::from(error.status_code)), Some(&error.message));
                return Err(error); // FULL CAS/来源/出口/明确坏号/缺目录账号的凭证准备失败不能吞错再发。
            }
            logging::verbose(
                "[Upstream]",
                &format!(
                    "账号 {account_id} 的凭证准备失败（继续尝试转发）: {}",
                    error.message
                ),
            );
        }
    }
    let send = send_body(ctx, provider_id, target.account.as_ref(), degraded).await;
    let web_tools = crate::server::config::web_tools::enabled()
        && adapter
            .list_models()
            .iter()
            .any(|model| super::super::web_tools::Profile::from_model(model).is_some());
    let stripped = if provider_id == crate::server::core::providers::claude_subscription::ID || web_tools {
        std::borrow::Cow::Borrowed(send.body.as_ref())
    } else {
        strip_internal_fields(&send.body)
    };
    let body: &serde_json::Value = &stripped;
    let wire_model = &send.wire_model;
    if ctx.telemetry.replay_guard().blocked() {
        return Err(super::super::replay_guard::blocked_error());
    }
    let attempt_account = account_label(
        target.account.as_ref(),
        target.account_id.as_deref().unwrap_or(""),
        &Value::Null,
    );
    ctx.telemetry.note_quota_channel(target.account.as_ref());
    ctx.telemetry
        .note_attempt(target.account_id.as_deref(), &attempt_account, provider_id);
    ctx.telemetry.note_attempt_started(provider_id, &attempt_account);
    ctx.telemetry.note_upstream_model(wire_model);
    ctx.telemetry.note_upstream_reasoning(send.wire_reasoning.clone());
    if let Some(notice) = target.proxy_notice.as_deref() {
        ctx.telemetry.note_attempt_notice(notice);
    }
    let started_at = logging::now_ms();
    logging::verbose(
        "[Upstream]",
        &format!(
            "会话式转发 model={} stream={} account={} priority={} 出口={} provider={provider_id}",
            limit_model_label(&model, wire_model),
            ctx.stream,
            target.account_id.as_deref().unwrap_or("-"),
            target
                .priority
                .map(|value| value.to_string())
                .unwrap_or_else(|| "-".to_string()),
            describe_proxy(target.proxy.as_ref()),
        ),
    );
    let forwarded = if let Some(operation) = ctx.images {
        adapter
            .forward_images(
                target.account_id.as_deref().unwrap_or(""),
                body,
                ctx.client_headers,
                target.proxy.clone(),
                operation,
                ctx.telemetry,
            )
            .await
    } else if let Some(native) = ctx.native.filter(|native| {
        crate::server::core::plugin_host::script::native::protocol(provider_id, wire_model) == Some(native.protocol)
            && native.protocol != crate::server::core::protocol::native::WireProtocol::Chat
    }) {
        let prepared =
            super::super::native_payload::prepare(ctx, native, provider_id, target.account.as_ref(), degraded);
        Box::pin(super::super::plugin_forward::with_ttft_rescue(
            adapter.allows_ttft_rescue(),
            ctx.telemetry,
            Box::pin(crate::server::core::plugin_host::script::native::forward(
                provider_id,
                target.account_id.as_deref().unwrap_or(""),
                prepared.body.into_owned(),
                ctx.client_headers,
                target.proxy.clone(),
                native.protocol,
                &model,
                ctx.stream,
                ctx.telemetry,
            )),
        ))
        .await
    } else if ctx.native.is_some_and(|native| native.requires_native()) {
        Err(
            GatewayError::bad_request("当前账号所选模型无法承接此原生协议请求")
                .with_code("account_model_unavailable"),
        )
    } else {
        super::super::plugin_forward::forward(
            adapter,
            &service.store,
            target.account_id.as_deref().unwrap_or(""),
            body,
            ctx.client_headers,
            target.proxy.clone(),
            ctx.stream,
            ctx.telemetry,
            budget,
        )
        .await
    };
    match forwarded {
        Ok(outcome) => {
            let awaiting_workbuddy_stream = provider_id == "workbuddy"
                && crate::server::core::plugin_host::wasm::owns(provider_id)
                && matches!(&outcome, ForwardOutcome::Stream { .. });
            if !awaiting_workbuddy_stream {
                cap_cleared(
                    service,
                    &target,
                    wire_model,
                    &limit_model_label(&model, wire_model),
                    &Value::Null,
                    provider_id,
                )
                .await;
            }
            logging::verbose(
                "[Upstream]",
                &format!("会话式转发完成（{}ms）", logging::now_ms() - started_at),
            );
            ctx.telemetry.finish_last_attempt(None, None);
            let outcome = match outcome {
                ForwardOutcome::Stream { status, stream }
                    if adapter.sse_model_rewrite() || ctx.routing.group.is_some() =>
                {
                    return Ok(ForwardOutcome::Stream {
                        status,
                        stream: Box::new(super::super::ForwardStream::from_translated(
                            super::super::stall::lifetime_guard(
                                Box::pin(stream),
                                std::time::Duration::from_millis(
                                    crate::server::config::stream_max_lifetime_ms(),
                                ),
                            ),
                            slot.take(),
                            connections.handoff(),
                            ctx.telemetry.clone(),
                            super::super::sse::FramePolicy::with_rewrite(Some(
                                super::super::sse::ModelRewrite { requested: model },
                            )),
                        )),
                    });
                }
                ForwardOutcome::Completion { mut body }
                    if adapter.sse_model_rewrite() || ctx.routing.group.is_some() =>
                {
                    if let Some(current) = body
                        .get_mut("model")
                        .filter(|value| value.as_str() != Some(model.as_str()))
                    {
                        *current = Value::String(model);
                    }
                    ForwardOutcome::Completion { body }
                }
                other => other,
            };
            Ok(attach_slot(outcome, slot, connections))
        }
        Err(error) => {
            logging::console_line("[Upstream]", &format!("❌ {}", error.message));
            ctx.telemetry
                .finish_last_attempt(Some(i64::from(error.status_code)), Some(&error.message));
            Err(error)
        }
    }
}

/// 有状态路径的槽位处理：**流式挂到流上、非流式当即释放**。
pub(in crate::server::core::upstream) fn attach_slot(
    outcome: ForwardOutcome,
    slot: &mut Option<InFlightGuard>,
    connections: &mut ConnectionGuard,
) -> ForwardOutcome {
    let lifetime = std::time::Duration::from_millis(crate::server::config::stream_max_lifetime_ms());
    match outcome {
        ForwardOutcome::Stream { status, stream } => ForwardOutcome::Stream {
            status,
            stream: Box::new(SlotHoldingStream {
                inner: Box::new(super::super::stall::lifetime_guard(Box::pin(stream), lifetime)),
                _slot: slot.take(),
                _connection: connections.handoff(),
            }),
        },
        ForwardOutcome::Native(mut response) => {
            if let super::super::native::NativeBody::Stream(stream) = response.body {
                response.body = super::super::native::NativeBody::Stream(Box::new(SlotHoldingStream {
                    inner: Box::new(super::super::stall::lifetime_guard(Box::pin(stream), lifetime)),
                    _slot: slot.take(),
                    _connection: connections.handoff(),
                }));
            } else {
                drop(slot.take());
            }
            ForwardOutcome::Native(response)
        }
        other => {
            drop(slot.take());
            other
        }
    }
}

/// 只为一个目的存在的流包装：**持有在途槽位与连接计数两份凭证**。
struct SlotHoldingStream {
    inner: Box<dyn futures::Stream<Item = Result<bytes::Bytes, std::io::Error>> + Send + Unpin>,
    _slot: Option<InFlightGuard>,
    _connection: ConnectionGuard,
}

impl futures::Stream for SlotHoldingStream {
    type Item = Result<bytes::Bytes, std::io::Error>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        use futures::StreamExt;
        self.get_mut().inner.poll_next_unpin(cx)
    }
}
