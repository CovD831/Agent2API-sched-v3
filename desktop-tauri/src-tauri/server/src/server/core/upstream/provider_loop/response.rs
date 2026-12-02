use serde_json::{json, Value};

use crate::server::core::providers::adapter::{ProviderAdapter, UpstreamErrorClass, UpstreamResponse};
use crate::server::errors::{parse_quota_reset_at, GatewayError};
use crate::server::logging;

use super::super::payload::ProviderContext;
use super::super::{connections::ConnectionGuard, refusal, rotate, ForwardOutcome, InFlightGuard, UpstreamService};
use super::stateless::StatelessReady;
use super::{cap_cleared, limit_model_label, QueueState};

/// 门控后的 Chat 响应形态：`Live` = 未消费的 `Response`（原样直通）；
/// `Held` = 预读产物（用预读字节 + 剩余流重建，见 `upstream::refusal`）。
enum Gate {
    Live(reqwest::Response),
    Held(refusal::HeldHead),
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn deliver_response<'a>(
    service: &UpstreamService,
    ctx: &ProviderContext<'a>,
    state: &mut QueueState<'a>,
    cooldown_keys: &rotate::CooldownKeys<'_>,
    provider_ids: &[&str],
    ready: StatelessReady<'a>,
    slot: &mut Option<InFlightGuard>,
    connections: &mut ConnectionGuard,
) -> Result<Option<ForwardOutcome>, GatewayError> {
    let StatelessReady {
        response,
        wire_model,
        response_protocol,
        antigravity_session,
        native_tools,
        target,
        adapter_handle,
        provider_id,
        subscription_native,
        session,
        started_at,
    } = ready;
    let adapter = adapter_handle.as_ref();

    cap_cleared(
        service,
        &target,
        &wire_model,
        &limit_model_label(&state.model, &wire_model),
        &session,
        provider_id,
    )
    .await;
    logging::verbose(
        "[Upstream]",
        &format!(
            "上游响应 HTTP {}（{}ms）",
            response.status().as_u16(),
            logging::now_ms() - started_at
        ),
    );

    let response = match response {
        super::super::images::ImageResponse::Complete(body) => {
            return Ok(Some(ForwardOutcome::Completion { body }));
        }
        super::super::images::ImageResponse::Live(response) => response,
    };

    if let Some(capture) = ctx.telemetry.capture() {
        capture.attach_response(response.status().as_u16(), response.headers());
    }

    let refusal_finishes = adapter.stream_refusal_finishes();
    let refusal_markers = adapter.stream_refusal_markers();
    let gate = if (!refusal_finishes.is_empty() || !refusal_markers.is_empty())
        && response_protocol == UpstreamResponse::Chat
        && response.status().is_success()
    {
        let head = refusal::hold_head(response).await;
        let refusal_hit = match refusal::matched_refusal_marker(&head.buffered, refusal_markers) {
            Some(marker) => Some((
                format!("上游以正文拒绝本次答复（命中标记「{marker}」）：本次答复不采纳"),
                true,
                "命中正文配额标记".to_string(),
            )),
            None => head
                .finish_reason
                .as_deref()
                .filter(|finish| refusal::is_refusal(refusal_finishes, finish))
                .map(|finish| {
                    (
                        format!("上游拒答（finish_reason={finish}，疑似内容策略拦截）：本次答复不采纳"),
                        false,
                        format!("finish_reason={finish}"),
                    )
                }),
        };
        if let Some((message, is_quota, _refusal_label)) = refusal_hit {
            let reset = if is_quota {
                parse_quota_reset_at(&String::from_utf8_lossy(&head.buffered))
            } else {
                0
            };
            let class = if is_quota {
                UpstreamErrorClass::QuotaLimited {
                    status: 429,
                    message: message.clone(),
                    upstream_code: None,
                    reset_at: (reset > 0).then_some(reset),
                }
            } else {
                UpstreamErrorClass::ContentBlocked {
                    status: 502,
                    message: message.clone(),
                    upstream_code: None,
                }
            };
            let body = json!({
                "code": if is_quota { "quota_exhausted" } else { "content_blocked" },
                "message": message
            });
            let decision = super::super::error_policy::decide_with(
                &state.budget.policy,
                provider_id,
                &wire_model,
                &class,
                if is_quota { 429 } else { 502 },
                &body,
                false,
                false,
            );
            let mut error = super::super::error_policy::classified_error(&class, &body);
            super::super::error_policy::attach(&mut error, &decision);
            ctx.telemetry
                .finish_last_attempt(Some(i64::from(error.status_code)), Some(&error.message));
            if super::super::error_policy_finish::finish_failure(
                service,
                ctx,
                provider_ids,
                cooldown_keys,
                &target,
                &mut error,
                &mut state.tried_ids,
                &mut state.switches_left,
                state.switch_total,
            ) {
                state.last_error = Some(error);
                return Ok(None);
            }
            return Err(error);
        }
        Gate::Held(head)
    } else {
        Gate::Live(response)
    };

    let mut response_policy = frame_policy_of(adapter, &state.model);
    if ctx.routing.group.is_some() {
        response_policy.rewrite = Some(super::super::sse::ModelRewrite {
            requested: state.model.clone(),
        });
    }
    response_policy.native_tools = native_tools;

    if subscription_native.is_some() && response_protocol == UpstreamResponse::Responses {
        let Gate::Live(response) = gate else {
            return Err(GatewayError::with_status(500, "原生 Responses 响应进入了错误的处理通道"));
        };
        return super::super::native::receive(
            response,
            crate::server::core::protocol::native::WireProtocol::Responses,
            &state.model,
            ctx.stream,
            ctx.telemetry.clone(),
            slot,
            connections,
        )
        .await
        .map(ForwardOutcome::Native)
        .map(Some);
    }

    if response_protocol != UpstreamResponse::Chat {
        let Gate::Live(response) = gate else {
            return Err(GatewayError::with_status(
                500,
                "内部错误：非 Chat 通道不应进入拒绝门控",
            ));
        };
        let status = response.status().as_u16();
        let translated: futures::stream::BoxStream<'static, Result<bytes::Bytes, std::io::Error>> =
            match response_protocol {
                UpstreamResponse::Responses => Box::pin(
                    super::super::responses_translate::ResponsesToChatStream::new(
                        response,
                        &wire_model,
                        ctx.telemetry,
                    ),
                ),
                UpstreamResponse::Anthropic => Box::pin(
                    super::super::translate::AnthropicToChatStream::new(response, &wire_model, ctx.telemetry),
                ),
                UpstreamResponse::AiSdkNdjson => Box::pin(
                    super::super::translate::AiSdkNdjsonToChatStream::new(response, &wire_model, ctx.telemetry),
                ),
                UpstreamResponse::AntigravityGemini => Box::pin(
                    super::super::translate::AntigravityToChatStream::new(
                        response,
                        &wire_model,
                        &antigravity_session,
                        ctx.telemetry,
                    ),
                ),
                UpstreamResponse::ChatglmSnapshot => Box::pin(
                    super::super::translate::ChatglmToChatStream::new(response, &wire_model, ctx.telemetry),
                ),
                UpstreamResponse::Chat | UpstreamResponse::Images(_) => {
                    return Err(GatewayError::with_status(
                        500,
                        "内部错误：Chat 协议不该进入上游响应翻译分派",
                    ))
                }
            };
        if ctx.stream {
            return Ok(Some(crate::server::core::plugin_host::hold_adapter(
                ForwardOutcome::Stream {
                    status,
                    stream: Box::new(super::super::ForwardStream::from_translated(
                        translated,
                        slot.take(),
                        connections.handoff(),
                        ctx.telemetry.clone(),
                        response_policy.clone(),
                    )),
                },
                adapter_handle,
            )));
        }
        let aggregated = super::super::aggregate::aggregate_frame_stream(
            translated,
            ctx.telemetry.clone(),
            response_policy.clone(),
        )
        .await?;
        return Ok(Some(ForwardOutcome::Completion {
            body: aggregated.body,
        }));
    }

    match gate {
        Gate::Live(response) => {
            if ctx.stream {
                return Ok(Some(crate::server::core::plugin_host::hold_adapter(
                    ForwardOutcome::Stream {
                        status: response.status().as_u16(),
                        stream: Box::new(super::super::ForwardStream::new(
                            response,
                            slot.take(),
                            connections.handoff(),
                            ctx.telemetry.clone(),
                            response_policy.clone(),
                        )),
                    },
                    adapter_handle,
                )));
            }
            let aggregated = super::super::aggregate::aggregate_sse_completion(
                response,
                ctx.telemetry.clone(),
                response_policy.clone(),
            )
            .await?;
            log_aggregated(&aggregated);
            Ok(Some(ForwardOutcome::Completion {
                body: aggregated.body,
            }))
        }
        Gate::Held(head) => {
            let status = head.status;
            let capture = ctx.telemetry.capture();
            let source = head.into_stream(capture);
            if ctx.stream {
                return Ok(Some(crate::server::core::plugin_host::hold_adapter(
                    ForwardOutcome::Stream {
                        status,
                        stream: Box::new(super::super::ForwardStream::from_translated(
                            source,
                            slot.take(),
                            connections.handoff(),
                            ctx.telemetry.clone(),
                            response_policy.clone(),
                        )),
                    },
                    adapter_handle,
                )));
            }
            let aggregated = super::super::aggregate::aggregate_frame_stream(
                source,
                ctx.telemetry.clone(),
                response_policy.clone(),
            )
            .await?;
            log_aggregated(&aggregated);
            Ok(Some(ForwardOutcome::Completion {
                body: aggregated.body,
            }))
        }
    }
}

/// 聚合完成的日志（门控两分支共用，措辞只有一处）。
fn log_aggregated(aggregated: &super::super::aggregate::AggregatedCompletion) {
    let choice = aggregated.body.get("choices").and_then(|value| value.get(0));
    let content_chars = choice
        .and_then(|choice| choice.pointer("/message/content"))
        .and_then(Value::as_str)
        .map(|text| text.chars().count())
        .unwrap_or(0);
    let finish = choice
        .and_then(|choice| choice.get("finish_reason"))
        .and_then(Value::as_str)
        .unwrap_or("");
    logging::verbose(
        "[Upstream]",
        &format!(
            "聚合完成: chunks={} content={content_chars} 字符 finish={finish}",
            aggregated.chunk_count
        ),
    );
}

/// 下发帧的改写策略：能力位由适配器回答，全局开关由配置回答，通用层不出现
/// provider 分支。
fn frame_policy_of(adapter: &dyn ProviderAdapter, model: &str) -> super::super::sse::FramePolicy {
    super::super::sse::FramePolicy::assembled(
        adapter
            .sse_model_rewrite()
            .then(|| super::super::sse::ModelRewrite { requested: model.to_string() }),
        adapter.sse_strip_newline_chunks(),
        crate::server::config::strip_newline_keepalive(),
    )
}
