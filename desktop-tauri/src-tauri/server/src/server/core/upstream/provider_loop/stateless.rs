use std::sync::Arc;

use serde_json::{json, Value};

use crate::server::core::protocol::strip_internal_fields;
use crate::server::core::providers::adapter::{ProviderAdapter, UpstreamErrorClass, UpstreamResponse};
use crate::server::core::providers::readiness;
use crate::server::errors::GatewayError;
use crate::server::logging;

use super::super::payload::{send_body, ProviderContext};
use super::super::request::TransportRequest;
use super::super::{account_label, cancellation, describe_proxy, rotate, RouteTarget, UpstreamService};
use super::{
    apply_account_health_cooldowns, apply_model_gate_quarantines, model_of, take_switch,
    try_skip_unavailable_provider, QueueState,
};

pub(super) struct StatelessReady<'a> {
    pub(super) response: super::super::images::ImageResponse,
    pub(super) wire_model: String,
    pub(super) response_protocol: UpstreamResponse,
    pub(super) antigravity_session: String,
    pub(super) native_tools: Vec<String>,
    pub(super) target: RouteTarget,
    pub(super) adapter_handle: Arc<dyn ProviderAdapter>,
    pub(super) provider_id: &'static str,
    pub(super) subscription_native: Option<&'a crate::server::core::protocol::native::NativeRequest>,
    pub(super) session: Value,
    pub(super) started_at: i64,
}

pub(super) enum StatelessOutcome<'a> {
    Ready(StatelessReady<'a>),
    SwitchAccount,
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_stateless_attempt<'c, 'a>(
    service: &UpstreamService,
    ctx: &'c ProviderContext<'a>,
    state: &mut QueueState<'c>,
    provider_ids: &[&str],
    cooldown_keys: &rotate::CooldownKeys<'_>,
    adapter_handle: Arc<dyn ProviderAdapter>,
    provider_id: &'static str,
    subscription_native: Option<&'a crate::server::core::protocol::native::NativeRequest>,
    target: RouteTarget,
    attempt_key: &str,
    selected_model: &str,
) -> Result<StatelessOutcome<'a>, GatewayError> {
    let adapter = adapter_handle.as_ref();
    if target.account_id.is_none() && !adapter.allows_anonymous_default_session() {
        return Err(GatewayError::with_status(
            503,
            "没有可用账号，无账号可转发：请在账号页添加并启用账号",
        ));
    }
    let mut session = match rotate::session_for(service, provider_id, target.account_id.as_deref()).await {
        Ok(session) => session,
        Err(error) => {
            if ctx.telemetry.replay_guard().blocked() {
                return Err(error);
            }
            if target.account_id.is_none() && adapter.allows_anonymous_default_session() {
                match adapter.ensure_access_token(&service.store, "").await {
                    Ok(token) if !token.is_empty() => json!({
                        "auth": {
                            "accessToken": token,
                            "tokenType": "Bearer",
                        },
                    }),
                    _ => return Err(error),
                }
            } else {
                return Err(error);
            }
        }
    };
    if ctx.telemetry.replay_guard().blocked() {
        return Err(state
            .last_error
            .take()
            .unwrap_or_else(super::super::replay_guard::blocked_error));
    }
    if let Some(account_id) = target.account_id.clone() {
        let _refresh_guard = super::super::scheduler_bridge::acquire_refresh_guard(&account_id).await;
        match adapter.ensure_access_token(&service.store, &account_id).await {
            Ok(_) => {
                if let Ok(fresh) = rotate::session_for(service, provider_id, Some(&account_id)).await {
                    session = fresh;
                }
            }
            Err(error) if ctx.telemetry.replay_guard().blocked() => return Err(error),
            Err(error) if crate::server::core::providers::subscriptions::contains(provider_id) => {
                let name = account_label(target.account.as_ref(), &account_id, &session);
                ctx.telemetry.note_attempt(Some(&account_id), &name, provider_id);
                ctx.telemetry.note_attempt_started(provider_id, &name);
                ctx.telemetry
                    .finish_last_attempt(Some(i64::from(error.status_code)), Some(&error.message));
                return Err(error);
            }
            Err(error) => logging::verbose(
                "[Upstream]",
                &format!(
                    "账号 {account_id} 的凭证准备失败（沿用现有 token）: {}",
                    error.message
                ),
            ),
        }
    }
    if ctx.telemetry.replay_guard().blocked() {
        return Err(state
            .last_error
            .take()
            .unwrap_or_else(super::super::replay_guard::blocked_error));
    }
    let attempt_account = account_label(
        target.account.as_ref(),
        target.account_id.as_deref().unwrap_or(""),
        &session,
    );
    ctx.telemetry.note_quota_channel(target.account.as_ref());
    ctx.telemetry
        .note_attempt(target.account_id.as_deref(), &attempt_account, provider_id);
    ctx.telemetry.note_attempt_started(provider_id, &attempt_account);
    if let Some(notice) = target.proxy_notice.as_deref() {
        ctx.telemetry.note_attempt_notice(notice);
    }

    let account_pool = target
        .account
        .as_ref()
        .and_then(|account| account.get("pool"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();

    let started_at = logging::now_ms();
    let mut refreshed = false;
    let mut native_tools;
    let (response, wire_model, response_protocol, antigravity_session) = loop {
        if ctx.telemetry.replay_guard().blocked() {
            let error = state
                .last_error
                .take()
                .unwrap_or_else(super::super::replay_guard::blocked_error);
            ctx.telemetry
                .finish_last_attempt(Some(i64::from(error.status_code)), Some(&error.message));
            return Err(error);
        }
        let cache_key = (
            provider_id,
            account_pool.clone(),
            selected_model.to_string(),
            state.degraded,
        );
        if !state.send_cache.contains_key(&cache_key) {
            let built = if let Some(native) = subscription_native {
                let mut prepared = super::super::native_payload::prepare(
                    ctx,
                    native,
                    provider_id,
                    target.account.as_ref(),
                    state.degraded,
                );
                let requested = model_of(ctx.body);
                let wire = crate::server::core::providers::catalog::wire_target_for_provider(
                    &requested,
                    provider_id,
                    target.account.as_ref(),
                );
                if ctx.direct_model.is_none()
                    && target
                        .account
                        .as_ref()
                        .and_then(crate::server::core::routing_groups::candidate_model)
                        .is_none()
                    && ctx.routing.channel_upstream_model(provider_id).is_none()
                {
                    prepared.wire_model = wire.model;
                    prepared.body.to_mut()["model"] = json!(prepared.wire_model);
                    prepared.wire_reasoning = super::super::payload::apply_reasoning(
                        &mut prepared.body,
                        provider_id,
                        &requested,
                        &prepared.wire_model,
                        wire.reasoning.as_deref(),
                    )
                    .await;
                }
                prepared
            } else {
                send_body(ctx, provider_id, target.account.as_ref(), state.degraded).await
            };
            state.send_cache.insert(cache_key.clone(), built);
        }
        let send = match state.send_cache.get(&cache_key) {
            Some(send) => send,
            None => {
                return Err(GatewayError::with_status(
                    500,
                    "发送体缓存异常：插入后立刻读不到",
                ));
            }
        };
        let stripped = if crate::server::core::providers::subscriptions::native_protocol(provider_id).is_some() {
            std::borrow::Cow::Borrowed(send.body.as_ref())
        } else {
            strip_internal_fields(&send.body)
        };
        let body: &Value = &stripped;
        let wire_model = send.wire_model.clone();
        let send_wire_reasoning = send.wire_reasoning.clone();
        ctx.telemetry.note_upstream_model(&wire_model);
        ctx.telemetry.note_upstream_reasoning(send_wire_reasoning.clone());
        if ctx.images.is_none() {
            if let Some(override_proxy) = ctx.proxy_override {
                session["proxy"] = override_proxy
                    .as_ref()
                    .map(|proxy| {
                        json!({
                            "protocol": proxy.protocol,
                            "host": proxy.host,
                            "port": proxy.port,
                            "username": proxy.username,
                            "password": proxy.password,
                            "nonDirect": proxy.non_direct,
                        })
                    })
                    .unwrap_or_else(|| json!({ "source": "direct" }));
                session["proxyError"] = Value::Null;
            }
        }
        let planned = if let Some(operation) = ctx.images {
            adapter
                .build_image_request_async(&session, body, ctx.client_headers, operation)
                .await
        } else if subscription_native.is_some() {
            crate::server::core::providers::subscriptions::build_native_request(
                provider_id,
                &session,
                body,
                ctx.client_headers,
            )
        } else {
            adapter
                .build_chat_request_async(&session, body, ctx.client_headers)
                .await
        };
        let mut plan = match planned {
            Ok(plan) => plan,
            Err(mut error) => {
                ctx.telemetry
                    .finish_last_attempt(Some(i64::from(error.status_code)), Some(&error.message));
                let account_unavailable = error.code.as_deref().is_some_and(|code| {
                    matches!(code, "account_model_unavailable" | "account_model_permissions_unknown")
                });
                if i32::from(readiness::LOCAL_PRECONDITION_STATUS) != error.status_code {
                    if (account_unavailable || error.status_code == 501)
                        && super::super::error_policy_finish::finish_failure(
                            service,
                            ctx,
                            provider_ids,
                            cooldown_keys,
                            &target,
                            &mut error,
                            &mut state.tried_ids,
                            &mut state.switches_left,
                            state.switch_total,
                        )
                    {
                        state.last_error = Some(error);
                        return Ok(StatelessOutcome::SwitchAccount);
                    }
                    return Err(error);
                }
                if ctx.telemetry.replay_guard().blocked() {
                    return Err(error);
                }
                if super::defer_to_next_account(
                    service,
                    provider_ids,
                    cooldown_keys,
                    &mut state.tried_ids,
                    &target,
                    &session,
                    provider_id,
                    &state.model,
                    "在本机就发不出去",
                    error.status_code,
                    &mut state.switches_left,
                    state.switch_total,
                    ctx.pinned_account,
                    &ctx.routing,
                ) {
                    state.last_error = Some(error);
                    return Ok(StatelessOutcome::SwitchAccount);
                }
                return Err(error);
            }
        };
        if crate::server::core::providers::subscriptions::native_protocol(provider_id).is_some() {
            plan.body = strip_internal_fields(&plan.body).into_owned();
        }
        if plan.policy.respect_model_cooldown {
            let reset = target
                .account_id
                .as_deref()
                .map(|account_id| rotate::account_limit_reset_at(service, account_id, &wire_model))
                .unwrap_or(0);
            if reset > logging::now_ms() {
                let error = super::super::retry_after::with_reset(
                    GatewayError::with_status(
                        429,
                        format!(
                            "上游要求等待，当前账号对模型 {wire_model} 仍在冷却期，{} 后可重试；未向上游重复发送",
                            crate::server::errors::format_reset_at_text(reset),
                        ),
                    )
                    .with_code("model_cooling_down"),
                    Some(reset),
                );
                ctx.telemetry.finish_last_attempt(Some(429), Some(&error.message));
                if !state.tried_ids.iter().any(|id| id == attempt_key) {
                    state.tried_ids.push(attempt_key.to_string());
                }
                if ctx.telemetry.replay_guard().blocked() {
                    return Err(error);
                }
                if target
                    .account_id
                    .as_deref()
                    .is_some_and(|id| rotate::allows_route_skip(service, id))
                    && rotate::pick_next_account(
                        service,
                        provider_ids,
                        cooldown_keys,
                        &state.tried_ids,
                        ctx.pinned_account,
                        &ctx.routing,
                    )
                    .is_some()
                    && take_switch(&mut state.switches_left, state.switch_total)
                {
                    state.last_error = Some(error);
                    return Ok(StatelessOutcome::SwitchAccount);
                }
                return Err(error);
            }
        }
        if plan.policy.stable_conversation {
            if state.conversation_ids.is_none() {
                state.conversation_ids = Some(
                    match super::super::conversation_ids::resolve(ctx.client_headers, ctx.body) {
                        Ok(ids) => ids,
                        Err(error) => {
                            ctx.telemetry
                                .finish_last_attempt(Some(i64::from(error.status_code)), Some(&error.message));
                            return Err(error);
                        }
                    },
                );
            }
            if let Some(ids) = &state.conversation_ids {
                ids.apply(&mut plan.headers);
            }
        }
        let user_agent = crate::server::core::user_agent::override_value(
            provider_id,
            session.get("userAgent").and_then(Value::as_str).unwrap_or(""),
        );
        crate::server::core::user_agent::apply(&mut plan.headers, user_agent);
        native_tools = if plan.policy.repair_native_tools {
            super::super::native_tools::declared_tools(&plan.body)
        } else {
            Vec::new()
        };
        if ctx.images.is_none() {
            let reasoning = plan.reasoning.clone().unwrap_or_else(|| {
                super::super::payload::outbound_reasoning_of(provider_id, &plan.body).or(send_wire_reasoning)
            });
            ctx.telemetry.note_upstream_reasoning(reasoning);
        }
        let payload = match serde_json::to_string(&plan.body) {
            Ok(payload) => payload,
            Err(error) => {
                let gateway = GatewayError::new(format!("请求体序列化失败: {error}"));
                ctx.telemetry
                    .finish_last_attempt(Some(i64::from(gateway.status_code)), Some(&gateway.message));
                return Err(gateway);
            }
        };
        logging::verbose(
            "[Upstream]",
            &format!(
                "POST {} model={} stream={} uid={} priority={} 出口={} msgs={} provider={provider_id}",
                plan.url,
                state.model_label,
                ctx.stream,
                session
                    .get("account")
                    .and_then(|account| account.get("uid"))
                    .and_then(Value::as_str)
                    .unwrap_or("-"),
                target
                    .priority
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| "-".to_string()),
                describe_proxy(target.proxy.as_ref()),
                ctx.body
                    .get("messages")
                    .and_then(Value::as_array)
                    .map(|items| items.len().to_string())
                    .unwrap_or_else(|| "?".to_string()),
            ),
        );
        let transport = TransportRequest {
            url: plan.url,
            headers: plan.headers,
            payload,
            proxy: target.proxy.clone(),
            system_proxy_when_unset: ctx.proxy_override.is_none() && adapter.system_proxy_when_unset(),
        };
        let capture = ctx.telemetry.capture();
        if let Some(capture) = capture.as_deref() {
            capture.reset_request(&transport.url, provider_id, &transport.headers, &plan.body);
        }
        if ctx.telemetry.replay_guard().blocked() {
            let error = state
                .last_error
                .take()
                .unwrap_or_else(super::super::replay_guard::blocked_error);
            ctx.telemetry
                .finish_last_attempt(Some(i64::from(error.status_code)), Some(&error.message));
            return Err(error);
        }
        state.budget.model = wire_model.clone();
        match super::super::error_policy_send::send_with_retry(
            adapter,
            &transport,
            &mut state.budget,
            capture.as_deref(),
            ctx.telemetry,
            match plan.response {
                UpstreamResponse::Images(kind) => Some(kind),
                _ => None,
            },
            plan.policy.network.as_ref(),
        )
        .await
        {
            Ok(response) => {
                ctx.telemetry
                    .finish_last_attempt(Some(i64::from(response.status().as_u16())), None);
                apply_model_gate_quarantines(service);
                apply_account_health_cooldowns(service);
                let route_settings = ctx.routing.settings;
                if let Some(account_id) = target.account_id.as_deref() {
                    if route_settings.breaker_enabled {
                        service
                            .route
                            .breaker_success(account_id, route_settings.breaker_success_threshold);
                    }
                    service.route.backoff_clear(account_id);
                    service.route.sink_clear(account_id);
                    if adapter.provider_id() != "codearts"
                        && !crate::server::core::providers::subscriptions::contains(provider_id)
                        && target
                            .account
                            .as_ref()
                            .is_some_and(|account| account.get("needsRelogin").and_then(Value::as_bool) == Some(true))
                    {
                        crate::server::core::blocking::in_place(|| {
                            service.store.set_needs_relogin(account_id, None)
                        });
                        logging::log(
                            "[Upstream]",
                            &format!("账号 {account_id} 转发成功，已清除「需要重新登录」标记"),
                        );
                    }
                }
                if let (Some(_ttl), true, Some(_)) = (
                    route_settings.sticky.ttl_ms(),
                    !state.conv_key.is_empty() && !target.pool_overflow,
                    target.account_id.as_deref(),
                ) {
                    service.route.sticky_bind(
                        &state.conv_key,
                        &state.model,
                        attempt_key,
                        state.sticky_source,
                        logging::now_ms(),
                        route_settings.sticky.ttl_ms().unwrap_or(0),
                        state.sticky_generation,
                    );
                }
                let antigravity_session = if plan.response == UpstreamResponse::AntigravityGemini {
                    plan.body
                        .pointer("/request/sessionId")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string()
                } else {
                    String::new()
                };
                break (response, wire_model, plan.response, antigravity_session);
            }
            Err(failure) => {
                if ctx.telemetry.replay_guard().blocked() {
                    ctx.telemetry.finish_last_attempt(
                        Some(i64::from(failure.error.status_code)),
                        Some(&failure.error.message),
                    );
                    return Err(failure.error);
                }
                if ctx.telemetry.is_cancelled() {
                    ctx.telemetry.finish_last_attempt(
                        Some(cancellation::MANUAL_TERMINATED_STATUS),
                        Some(cancellation::MANUAL_TERMINATED),
                    );
                    return Err(cancellation::cancelled_error());
                }
                if super::super::vision_compat::handles_error(ctx, &failure.error) {
                    ctx.telemetry.finish_last_attempt(
                        Some(i64::from(failure.error.status_code)),
                        Some(&failure.error.message),
                    );
                    return Err(failure.error);
                }
                if let Some(account_id) = target.account_id.as_deref() {
                    if failure.policy.suspend_account {
                        let _ = crate::server::core::blocking::in_place(|| {
                            service
                                .store
                                .suspend_upstream_account(account_id, &failure.policy.reason)
                        });
                    } else if failure.stop {
                        if let Some(until) = failure.policy.account_cooldown_until {
                            let _ = crate::server::core::blocking::in_place(|| {
                                service
                                    .store
                                    .cooldown_upstream_account(account_id, until, &failure.policy.reason)
                            });
                        }
                    }
                }
                let failure_conv_key = if target.pool_overflow {
                    ""
                } else {
                    &state.conv_key
                };
                let failure_sticky_ttl_ms = if target.pool_overflow {
                    0
                } else {
                    state.sticky_ttl_ms
                };
                let report_failure_and_relogin = |err: &GatewayError, class: &UpstreamErrorClass| {
                    let sched_action = super::super::scheduler_bridge::report_attempt_failure(
                        service,
                        target.account_id.as_deref(),
                        &state.model,
                        &wire_model,
                        failure_conv_key,
                        failure_sticky_ttl_ms,
                        target.attempt_deadline_ms,
                        err,
                    );
                    if matches!(class, UpstreamErrorClass::TokenExpired { .. })
                        && !adapter.supports_refresh()
                        && !matches!(sched_action, llm_pool_scheduler::HostAction::WaveAlert { .. })
                    {
                        if let Some(account_id) = target.account_id.clone() {
                            if !crate::server::core::blocking::in_place(|| {
                                service.store.needs_relogin(&account_id)
                            }) {
                                crate::server::core::blocking::in_place(|| {
                                    service.store.set_needs_relogin(
                                        &account_id,
                                        Some("上游拒绝了这个登录态（会话已失效）"),
                                    )
                                });
                                logging::log(
                                    "[Upstream]",
                                    &format!(
                                        "账号 {account_id} 的登录态已被上游注销（该家无续期手段），\
                                         已标记为「需要重新登录」"
                                    ),
                                );
                            }
                        }
                    }
                };

                if ctx.telemetry.replay_guard().blocked() || failure.stop {
                    // 即便命中 hard_stop（如 account banned / 凭据吊销 / 402 耗尽），也必须先向
                    // 调度器汇报失败以隔离坏号并清除粘性绑定，绝不可跳过隔离直接返回导致死号反复命中。
                    report_failure_and_relogin(&failure.error, &failure.class);
                    ctx.telemetry.finish_last_attempt(
                        Some(i64::from(failure.error.status_code)),
                        Some(&failure.error.message),
                    );
                    let dead_account_switchable = !ctx.telemetry.replay_guard().blocked()
                        && !ctx.telemetry.response_started()
                        && !failure.policy.stop_switching
                        && (failure.policy.suspend_account
                            || super::super::scheduler_bridge::is_dead_account_error(
                                failure.error.status_code,
                                &failure.error.message,
                            ));
                    if dead_account_switchable {
                        let error = failure.error;
                        if !state.tried_ids.iter().any(|id| id == attempt_key) {
                            state.tried_ids.push(attempt_key.to_string());
                        }
                        if ctx.pinned_account.is_none()
                            && take_switch(&mut state.switches_left, state.switch_total)
                        {
                            ctx.telemetry.note_attempt_notice("命中封禁/失效账号，已隔离并切换健康账号");
                            state.last_error = Some(error);
                            return Ok(StatelessOutcome::SwitchAccount);
                        }
                        return Err(error);
                    }
                    return Err(failure.error);
                }
                let host_rule = failure.error.routing_error.clone().unwrap_or_else(|| {
                    super::super::error_policy::for_error_with(
                        &state.budget.policy,
                        provider_id,
                        &wire_model,
                        &failure.error,
                        failure.stop,
                    )
                });
                if host_rule.refreshes()
                    && adapter.supports_refresh()
                    && state.budget.can_wait(host_rule.retry_delay(0))
                    && !refreshed
                    && !ctx.telemetry.replay_guard().blocked()
                {
                    refreshed = true;
                    let account_id = target.account_id.clone().unwrap_or_default();
                    logging::console_line(
                        "[Upstream]",
                        &format!("token 被上游拒绝（401），尝试刷新后重试一次（账号 {account_id}）"),
                    );
                    let _refresh_guard = super::super::scheduler_bridge::acquire_refresh_guard(&account_id).await;
                    let refresh = adapter.refresh_access_token(&service.store, &account_id);
                    let refresh_result = if let Some(cancel) = ctx.telemetry.cancel_token() {
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => return Err(cancellation::cancelled_error()),
                            result = refresh => result,
                        }
                    } else {
                        refresh.await
                    };
                    if refresh_result.is_ok() {
                        if ctx.telemetry.replay_guard().blocked() {
                            ctx.telemetry.finish_last_attempt(
                                Some(i64::from(failure.error.status_code)),
                                Some(&failure.error.message),
                            );
                            return Err(failure.error);
                        }
                        if let Ok(fresh) =
                            rotate::session_for(service, provider_id, target.account_id.as_deref()).await
                        {
                            let delay = host_rule.retry_delay(0);
                            if !state.budget.take_retry(delay) {
                                report_failure_and_relogin(&failure.error, &failure.class);
                                ctx.telemetry.finish_last_attempt(
                                    Some(i64::from(failure.error.status_code)),
                                    Some(&failure.error.message),
                                );
                                return Err(failure.error);
                            }
                            ctx.telemetry.note_attempt_retry(
                                "登录凭证已刷新，在原账号重试一次",
                                Some(401),
                                delay,
                            );
                            super::super::error_policy_send::sleep_or_cancel(ctx.telemetry, delay).await;
                            session = fresh;
                            state.last_error = Some(failure.error);
                            continue;
                        }
                    } else {
                        logging::log(
                            "[Upstream]",
                            &format!(
                                "账号 {account_id} 的凭证续期失败，本次 401 无法通过重试恢复\
                                 （请检查该账号的 refreshToken 是否仍有效）"
                            ),
                        );
                    }
                }
                report_failure_and_relogin(&failure.error, &failure.class);
                ctx.telemetry.finish_last_attempt(
                    Some(i64::from(failure.error.status_code)),
                    Some(&failure.error.message),
                );
                if ctx.telemetry.replay_guard().blocked() {
                    return Err(failure.error);
                }
                let mut error = failure.error;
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
                        return Ok(StatelessOutcome::SwitchAccount);
                    }
                }
                if try_skip_unavailable_provider(
                    service,
                    ctx,
                    provider_ids,
                    cooldown_keys,
                    &target.provider,
                    &error,
                    &mut state.tried_ids,
                    &mut state.switches_left,
                    state.switch_total,
                ) {
                    state.last_error = Some(error);
                    return Ok(StatelessOutcome::SwitchAccount);
                }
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
                    return Ok(StatelessOutcome::SwitchAccount);
                }
                return Err(error);
            }
        }
    };

    Ok(StatelessOutcome::Ready(StatelessReady {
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
    }))
}
