use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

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

/// 账号凭证经 `ensure_access_token` 确认有效后的短 TTL 缓存（避免对旧 `expiresAt`/静态凭据的账号每请求重复进 WASM）。
const STATEFUL_TOKEN_OK_TTL_MS: i64 = 120_000;
const STATEFUL_TOKEN_FASTPATH_MIN_LEAD_MS: i64 = 300_000;
const STATEFUL_TOKEN_OK_CACHE_MAX: usize = 8_192;

#[derive(Clone, Copy)]
enum TokenCacheEntry {
    Ok { updated_at: i64, valid_until: i64 },
    ForceEnsure { updated_at: i64 },
}

fn stateful_token_ok_cache() -> &'static Mutex<HashMap<String, TokenCacheEntry>> {
    static CACHE: OnceLock<Mutex<HashMap<String, TokenCacheEntry>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn json_i64(value: Option<&Value>) -> i64 {
    let Some(value) = value else { return 0 };
    value
        .as_i64()
        .or_else(|| value.as_u64().map(|v| v.min(i64::MAX as u64) as i64))
        .or_else(|| value.as_f64().filter(|v| v.is_finite()).map(|v| v as i64))
        .unwrap_or(0)
}

fn account_best_expiry_ms(account: &Value) -> i64 {
    [
        "accessTokenExpiresAt",
        "tokenExpiresAt",
        "expiresAt",
        "expiresAtMs",
        "tokenExpireAt",
    ]
    .into_iter()
    .map(|key| json_i64(account.get(key)))
    .max()
    .unwrap_or(0)
}

fn stateful_token_cache_lookup(account_id: &str) -> Option<TokenCacheEntry> {
    let cache = stateful_token_ok_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    cache.get(account_id).copied()
}

fn note_stateful_token_ok(account_id: &str, updated_at: i64, now_ms: i64) {
    let mut cache = stateful_token_ok_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if cache.len() >= STATEFUL_TOKEN_OK_CACHE_MAX {
        cache.retain(|_, entry| match *entry {
            TokenCacheEntry::Ok { valid_until, .. } => now_ms < valid_until,
            TokenCacheEntry::ForceEnsure { .. } => true,
        });
        if cache.len() >= STATEFUL_TOKEN_OK_CACHE_MAX {
            cache.clear();
        }
    }
    cache.insert(
        account_id.to_string(),
        TokenCacheEntry::Ok {
            updated_at,
            valid_until: now_ms.saturating_add(STATEFUL_TOKEN_OK_TTL_MS),
        },
    );
}

pub(crate) fn invalidate_stateful_token_ok(account_id: &str, updated_at: Option<i64>) {
    if account_id.is_empty() {
        return;
    }
    let mut cache = stateful_token_ok_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if let Some(stamp) = updated_at {
        if cache.len() >= STATEFUL_TOKEN_OK_CACHE_MAX {
            cache.clear();
        }
        cache.insert(
            account_id.to_string(),
            TokenCacheEntry::ForceEnsure { updated_at: stamp },
        );
    } else {
        cache.remove(account_id);
    }
}

/// 当有状态（WASM/脚本）账号在内存快照中已明确具备未临期凭据、或无刷新能力、或近期已通过
/// `token.ensure` 校验且账号未变更时，跳过热路径上冗余的 `token.ensure`（该调用在有状态路径
/// 中只用于临期懒刷新且丢弃返回值，但每条请求都会消耗一次完整 WASM 实例化和 `Class::Interactive` 槽位）。
fn can_skip_stateful_token_ensure_flags(
    provider_id: &str,
    account_id: &str,
    account: Option<&Value>,
    is_stateful: bool,
    supports_refresh: bool,
    now_ms: i64,
) -> bool {
    if !is_stateful || account_id.is_empty() {
        return false;
    }
    let Some(acc) = account else {
        return false;
    };
    if acc.get("enabled").and_then(Value::as_bool) == Some(false)
        || acc.get("needsRelogin").and_then(Value::as_bool) == Some(true)
        || acc.get("hasCredentials").and_then(Value::as_bool) != Some(true)
        || acc.get("refreshDue").and_then(Value::as_bool) == Some(true)
    {
        return false;
    }
    if crate::server::core::plugin_host::wasm::catalog::needs_permission_refresh(
        provider_id,
        account_id,
    ) {
        return false;
    }
    let updated_at = json_i64(acc.get("updatedAt"));
    let cached = stateful_token_cache_lookup(account_id);
    // 若该账号在当前凭据版本下刚触发过 401/认证失败，强制执行一次 token.ensure，不信任本地 expiresAt。
    if matches!(cached, Some(TokenCacheEntry::ForceEnsure { updated_at: stamp }) if stamp == updated_at) {
        return false;
    }
    let scoped = crate::server::core::providers::is_scoped_runtime_provider(provider_id);
    if !scoped && (!supports_refresh || acc.get("canRefresh").and_then(Value::as_bool) == Some(false)) {
        return true;
    }
    let lead_ms = json_i64(acc.get("refreshLeadMs")).max(STATEFUL_TOKEN_FASTPATH_MIN_LEAD_MS);
    let best_exp = account_best_expiry_ms(acc);
    if best_exp > now_ms.saturating_add(lead_ms) {
        return true;
    }
    matches!(
        cached,
        Some(TokenCacheEntry::Ok { updated_at: stamp, valid_until })
            if stamp == updated_at && now_ms < valid_until
    )
}

fn can_skip_stateful_token_ensure(
    provider_id: &str,
    account_id: &str,
    account: Option<&Value>,
    adapter: &dyn ProviderAdapter,
    now_ms: i64,
) -> bool {
    can_skip_stateful_token_ensure_flags(
        provider_id,
        account_id,
        account,
        adapter.is_stateful(),
        adapter.supports_refresh(),
        now_ms,
    )
}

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
            if state.content_fallback_provider.is_some() || failed_target.pool_overflow {
                // 跨源内容审核兜底或同渠道子池溢出成功：绝不写粘性绑定，避免后续正常对话轮次长期锁死在兜底/标准池。
                if state.content_fallback_provider.take().is_some() {
                    if ctx.telemetry.gate_preroute() {
                        super::super::content_block_cache::record_preroute_succeeded();
                    } else {
                        super::super::content_block_cache::record_fallback_succeeded();
                    }
                }
                if let Some(account_id) = stateful_account_id.as_deref() {
                    service.route.backoff_clear(account_id);
                    service.route.sink_clear(account_id);
                }
            } else if let Some(account_id) = stateful_account_id.as_deref() {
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
            if let Some(account_id) = stateful_account_id.as_deref() {
                if error.status_code == 401
                    || super::super::scheduler_bridge::is_dead_account_error(
                        error.status_code,
                        &error.message,
                    )
                {
                    let updated_at = failed_target
                        .account
                        .as_ref()
                        .map(|acc| json_i64(acc.get("updatedAt")));
                    invalidate_stateful_token_ok(account_id, updated_at);
                }
            }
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
            let failure_conv_key = if failed_target.pool_overflow {
                ""
            } else {
                &state.conv_key
            };
            let failure_sticky_ttl_ms = if failed_target.pool_overflow {
                0
            } else {
                state.sticky_ttl_ms
            };
            let _ = super::super::scheduler_bridge::report_attempt_failure(
                service,
                stateful_account_id.as_deref(),
                &state.model,
                &failed_wire_model,
                failure_conv_key,
                failure_sticky_ttl_ms,
                failed_target.attempt_deadline_ms,
                &error,
            );
            if let Some(failed_prov) = state.content_fallback_provider.take() {
                if ctx.telemetry.gate_preroute() {
                    super::super::content_block_cache::record_preroute_failed();
                    if super::can_fail_open_preroute_error(
                        provider_ids,
                        &failed_prov,
                        ctx.telemetry.response_started(),
                        error.status_code,
                        &error.message,
                    ) {
                        if stateful_account_id.is_some()
                            && !state.tried_ids.iter().any(|id| id == attempt_key)
                        {
                            state.tried_ids.push(attempt_key.to_string());
                        }
                        state.preroute_excluded_provider = Some(failed_prov);
                        ctx.telemetry
                            .note_attempt_notice("内容门灰区预路由兜底渠道失败，已自动回落常规路由");
                        return Ok(None);
                    }
                    return Err(error);
                } else {
                    super::super::content_block_cache::record_fallback_failed();
                    if !ctx.telemetry.response_started() {
                        if let Some(orig) = state.last_error.take() {
                            return Err(orig);
                        }
                    }
                    return Err(error);
                }
            }
            if !ctx.telemetry.response_started()
                && ctx.pinned_account.is_none()
                && ctx.images.is_none()
                && !state.content_fallback_used
                && super::super::content_block_cache::is_modelarts_input_moderation(
                    error.status_code,
                    &error.message,
                )
            {
                if let Some(fallback_prov) =
                    super::super::content_block_cache::select_fallback_provider(
                        provider_id,
                        provider_ids,
                        error.status_code,
                        &error.message,
                    )
                {
                    if stateful_account_id.is_some()
                        && !state.tried_ids.iter().any(|id| id == attempt_key)
                    {
                        state.tried_ids.push(attempt_key.to_string());
                    }
                    state.content_fallback_used = true;
                    state.content_fallback_provider = Some(fallback_prov.to_string());
                    state.last_error = Some(error);
                    // 清除本请求在 llm-pool-scheduler 内的粘性写回，防止兜底成功后把会话长期粘死在兜底池。
                    ctx.telemetry.set_scheduler_settle(std::sync::Arc::new(
                        super::super::scheduler_bridge::SchedulerSettleContext {
                            scheduler: service.scheduler.clone(),
                            request_model: state.model.clone(),
                            sticky_key: String::new(),
                            sticky_ttl_ms: 0,
                            request_body_bytes: ctx.routing.request_body_bytes,
                            skip_sticky_bind: std::sync::atomic::AtomicBool::new(true),
                        },
                    ));
                    ctx.telemetry.note_attempt_notice(&format!(
                        "触发 ModelArts 内容审核拦截，转入有界空闲兜底渠道 {fallback_prov} 重试一次"
                    ));
                    return Ok(None);
                }
            }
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
        let now_ms = logging::now_ms();
        if !can_skip_stateful_token_ensure(
            provider_id,
            &account_id,
            target.account.as_ref(),
            adapter,
            now_ms,
        ) {
            let token_result = {
                let _refresh_guard =
                    super::super::scheduler_bridge::acquire_refresh_guard(&account_id).await;
                adapter.ensure_access_token(&service.store, &account_id).await
            };
            match token_result {
                Ok(_) => {
                    let latest = service.store.plugin_account(&account_id);
                    let updated_at = latest
                        .as_ref()
                        .or(target.account.as_ref())
                        .map(|acc| json_i64(acc.get("updatedAt")))
                        .unwrap_or(0);
                    note_stateful_token_ok(&account_id, updated_at, logging::now_ms());
                }
                Err(error) => {
                    invalidate_stateful_token_ok(&account_id, None);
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
    let uses_native_script = ctx.images.is_none()
        && ctx.native.is_some_and(|native| {
            crate::server::core::plugin_host::script::native::protocol(provider_id, wire_model)
                == Some(native.protocol)
                && native.protocol != crate::server::core::protocol::native::WireProtocol::Chat
        });
    let cache_eligible = ctx.images.is_none() && !uses_native_script;
    let now_for_cache = logging::now_ms();
    let content_block_key = if cache_eligible
        && super::super::content_block_cache::has_active_provider(provider_id, now_for_cache)
    {
        super::super::content_block_cache::compute_key(provider_id, wire_model, body)
    } else {
        None
    };
    if let Some(key) = content_block_key.as_ref() {
        if let Some(cached) = super::super::content_block_cache::lookup(key, now_for_cache) {
            let mut err = GatewayError::with_status(cached.status_code, cached.message.as_ref());
            err.upstream_code = cached.upstream_code;
            let status_u16 = u16::try_from(err.status_code).unwrap_or(403);
            let class = crate::server::core::providers::adapter::UpstreamErrorClass::ContentBlocked {
                status: status_u16,
                message: err.message.clone(),
                upstream_code: err.upstream_code,
            };
            let detail = super::super::error_policy::detail(&err);
            let decision = super::super::error_policy::decide_with(
                &budget.policy,
                provider_id,
                wire_model,
                &class,
                status_u16,
                &detail,
                true,
                false,
            );
            super::super::error_policy::attach(&mut err, &decision);
            super::super::error_policy::note(ctx.telemetry, &decision, None);
            ctx.telemetry.mark_gate_negcache_hit();
            ctx.telemetry
                .note_attempt_notice("命中重复内容审核负缓存，已零开销快速拒绝（跳过上游与 WASM）");
            ctx.telemetry
                .finish_last_attempt(Some(i64::from(err.status_code)), Some(&err.message));
            logging::verbose(
                "[Upstream]",
                &format!(
                    "命中内容审核负缓存 provider={provider_id} model={} status={}",
                    limit_model_label(&model, wire_model),
                    err.status_code
                ),
            );
            return Err(err);
        }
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
            if !ctx.telemetry.response_started()
                && super::super::content_block_cache::is_cacheable_input_moderation(
                    error.status_code,
                    &error.message,
                )
            {
                ctx.telemetry.mark_gate_any_moderation();
                if matches!(provider_id, "officeace" | "codearts")
                    && super::super::content_block_cache::is_modelarts_input_moderation(
                        error.status_code,
                        &error.message,
                    )
                {
                    ctx.telemetry.mark_gate_real_81011();
                } else if provider_id.eq_ignore_ascii_case("loomy") {
                    ctx.telemetry.mark_gate_loomy_81011();
                }
                if cache_eligible {
                    if let Some(key) = content_block_key.or_else(|| {
                        super::super::content_block_cache::compute_key(provider_id, wire_model, body)
                    }) {
                        super::super::content_block_cache::insert(
                            provider_id,
                            key,
                            error.status_code,
                            &error.message,
                            error.upstream_code.or(Some(81011)),
                            logging::now_ms(),
                        );
                    }
                }
            }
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

#[cfg(test)]
mod token_fastpath_tests {
    use serde_json::json;
    use super::*;

    #[test]
    fn skips_token_ensure_when_fresh_or_unrefreshable_or_cached() {
        let now = 1_797_138_000_000i64;

        let fresh = json!({
            "enabled": true,
            "needsRelogin": false,
            "hasCredentials": true,
            "canRefresh": true,
            "expiresAt": now + 3_600_000,
            "updatedAt": now - 10_000
        });
        assert!(can_skip_stateful_token_ensure_flags(
            "officeace", "oa-fresh-test", Some(&fresh), true, true, now
        ));

        // 401 early revocation forces one token.ensure even while expiresAt looks fresh
        invalidate_stateful_token_ok("oa-fresh-test", Some(now - 10_000));
        assert!(!can_skip_stateful_token_ensure_flags(
            "officeace", "oa-fresh-test", Some(&fresh), true, true, now
        ));
        note_stateful_token_ok("oa-fresh-test", now - 10_000, now);
        assert!(can_skip_stateful_token_ensure_flags(
            "officeace", "oa-fresh-test", Some(&fresh), true, true, now + 1_000
        ));

        // Within refreshLeadMs (15m for codearts) -> must NOT skip
        let codearts_expiring = json!({
            "enabled": true,
            "needsRelogin": false,
            "hasCredentials": true,
            "canRefresh": true,
            "refreshLeadMs": 900_000,
            "expiresAt": now + 600_000,
            "updatedAt": now - 10_000
        });
        assert!(!can_skip_stateful_token_ensure_flags(
            "codearts", "ca-exp-test", Some(&codearts_expiring), true, true, now
        ));

        // Unrefreshable provider (loomy / raccoon) -> skip when credentials present
        let loomy = json!({
            "enabled": true,
            "needsRelogin": false,
            "hasCredentials": true,
            "canRefresh": false
        });
        assert!(can_skip_stateful_token_ensure_flags(
            "loomy", "lm-1-test", Some(&loomy), true, false, now
        ));

        // Stale expiresAt -> first time misses, after note_stateful_token_ok hits, after invalidate misses
        let stale = json!({
            "enabled": true,
            "needsRelogin": false,
            "hasCredentials": true,
            "canRefresh": true,
            "expiresAt": now - 86_400_000,
            "updatedAt": now - 5_000
        });
        assert!(!can_skip_stateful_token_ensure_flags(
            "officeace", "oa-stale-test", Some(&stale), true, true, now
        ));
        note_stateful_token_ok("oa-stale-test", now - 5_000, now);
        assert!(can_skip_stateful_token_ensure_flags(
            "officeace", "oa-stale-test", Some(&stale), true, true, now + 10_000
        ));
        invalidate_stateful_token_ok("oa-stale-test", Some(now - 5_000));
        assert!(!can_skip_stateful_token_ensure_flags(
            "officeace", "oa-stale-test", Some(&stale), true, true, now + 10_000
        ));
    }
}
