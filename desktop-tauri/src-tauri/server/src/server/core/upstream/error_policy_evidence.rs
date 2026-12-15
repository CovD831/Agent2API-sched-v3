use serde_json::Value;

use crate::server::config::error_policy::{CooldownScope, ErrorKind};
use crate::server::core::providers::adapter::UpstreamErrorClass;
use crate::server::errors::GatewayError;

pub(super) fn machine_code(body: &Value) -> String {
    for key in ["providerCode", "provider_code", "code", "upstreamCode", "upstream_code", "type"] {
        for value in [body, &body["error"], &body["detail"]] {
            if let Some(text) = value.get(key).and_then(Value::as_str).filter(|text| !text.is_empty() && text.len() <= 256 && !text.chars().any(char::is_control)) { return text.to_string(); }
            if let Some(number) = value.get(key).and_then(Value::as_i64) { return number.to_string(); }
        }
    }
    String::new()
}

fn message_texts(body: &Value) -> impl Iterator<Item = &str> {
    [
        body.get("message").and_then(Value::as_str),
        body["error"].get("message").and_then(Value::as_str),
        body["detail"].get("message").and_then(Value::as_str),
    ]
    .into_iter()
    .flatten()
}

pub(super) fn is_codearts_concurrent_limit(provider: &str, status: u16, body: &Value) -> bool {
    provider == "codearts"
        && matches!(status, 400 | 409)
        && message_texts(body).any(|text| {
            text.contains("TM.00001041") || text.contains("Concurrent chats have reached")
        })
}

pub(super) fn is_autoclaw_free_tier_busy(provider: &str, status: u16, body: &Value) -> bool {
    matches!(provider, "autoclaw" | "autoclaw-intl")
        && status == 403
        && message_texts(body).any(|text| {
            text.contains("当前使用人数较多") || text.contains("系统繁忙")
        })
}

pub(super) fn is_model_auth_unrefreshable(status: u16, code: &str, body: &Value) -> bool {
    status == 401
        && (matches!(code, "APIG.1009" | "1009")
            || message_texts(body).any(|text| {
                text.contains("APIG.1009") || text.contains("AppKey or AppSecret is invalid")
            }))
}

pub(super) fn is_model_scoped_balance(body: &Value) -> bool {
    let mut has_model_free_quota = false;
    let mut has_account_balance = false;
    for text in message_texts(body) {
        let lower = text.to_ascii_lowercase();
        if text.contains("免费额度已用完") || text.contains("其他模型可能仍可使用") {
            has_model_free_quota = true;
        }
        if text.contains("TM.00001050")
            || text.contains("积分余额不足")
            || text.contains("余额不足")
            || text.contains("积分不足")
            || lower.contains("credits have been exhausted")
            || lower.contains("credit balance is too low")
            || lower.contains("insufficient balance")
            || lower.contains("insufficient credit")
            || lower.contains("out of credits")
        {
            has_account_balance = true;
        }
    }
    has_model_free_quota && !has_account_balance
}

pub(crate) fn is_provider_payload_too_large(provider: &str, status: u16, code: &str, body: &Value) -> bool {
    if status == 413
        || matches!(code, "payload_too_large" | "request_too_large" | "plugin_request_too_large")
    {
        return true;
    }
    provider == "codearts"
        && status == 400
        && message_texts(body).any(|text| {
            text.contains("超过上游 10 MiB 上限")
                || (text.contains("CodeArts 请求约") && text.contains("超过上游"))
        })
}

pub(crate) fn is_gateway_payload_too_large(provider: &str, error: &GatewayError) -> bool {
    let status = u16::try_from(error.status_code).unwrap_or(0);
    let code = error.code.as_deref().unwrap_or("");
    is_provider_payload_too_large(provider, status, code, &detail(error))
}

pub(super) fn is_cloudwaf_or_challenge_transient(status: u16, body: &Value) -> bool {
    status == 418
        || message_texts(body).any(|text| {
            text.contains("CloudWAF")
                || text.contains("cloudwaf")
                || text.contains("HTTP 418")
        })
}

pub(super) fn is_account_auth_refresh_failure(status: u16, code: &str, body: &Value) -> bool {
    if status == 403 || is_cloudwaf_or_challenge_transient(status, body) {
        return false;
    }
    if body
        .get("credentialScope")
        .or_else(|| body.get("credential_scope"))
        .or_else(|| body.get("scope"))
        .and_then(Value::as_str)
        == Some("model")
    {
        return false;
    }
    if matches!(
        code,
        "STS5.1806" | "invalid_grant" | "codearts_access_expired" | "authorization_verify_error"
    ) {
        return true;
    }
    message_texts(body).any(|text| {
        text.contains("STS5.1806")
            || text.contains("refresh token has been used")
            || text.contains("refresh token is invalid")
            || text.contains("invalid_grant")
            || text.contains("codearts_access_expired")
            || text.contains("authorization_verify_error")
            || text.contains("已不在该团队")
    })
}

pub(super) fn kind(provider: &str, class: &UpstreamErrorClass, status: u16, code: &str, body: &Value) -> ErrorKind {
    if matches!(class, UpstreamErrorClass::ContentBlocked { .. }) { return ErrorKind::Content; }
    if matches!(class, UpstreamErrorClass::TokenExpired { .. }) { return ErrorKind::Auth; }
    let upstream = match class {
        UpstreamErrorClass::QuotaLimited { upstream_code, .. } | UpstreamErrorClass::Fatal { upstream_code, .. } => *upstream_code,
        _ => None,
    }.or_else(|| code.parse::<i64>().ok());
    if matches!(provider, "workbuddy" | "workbuddy-intl") {
        if matches!(upstream, Some(14003 | 6001 | 6002 | 6005 | 6006)) { return ErrorKind::Transient; }
        if matches!(upstream, Some(14001 | 14012 | 14013 | 14014 | 14018 | 14019)) { return ErrorKind::Quota; }
        if matches!(upstream, Some(6003 | 6004)) { return ErrorKind::RateLimit; }
    }
    if matches!(provider, "zcode" | "zcode-intl") {
        if matches!(upstream, Some(1005 | 1308 | 1310)) { return ErrorKind::Quota; }
        if upstream == Some(1113) { return ErrorKind::Balance; }
    }
    if status == 402 || matches!(code, "insufficient_balance" | "balance_insufficient" | "billing_hard_limit_reached"
        | "payment_required" | "credit_balance_exhausted" | "credit_balance_too_low") { return ErrorKind::Balance; }
    if matches!(code, "quota_exhausted" | "quota_exceeded" | "insufficient_quota" | "usage_limit_reached" | "monthly_request_count"
        | "quota_limit_reached" | "organization_spend_limit_exceeded" | "project_spend_limit_exceeded"
        | "organization_usage_limit_exceeded" | "subscription_sharing_usage_limit_exceeded") { return ErrorKind::Quota; }
    if is_cloudwaf_or_challenge_transient(status, body) {
        return ErrorKind::Transient;
    }
    if is_account_auth_refresh_failure(status, code, body)
        || is_model_auth_unrefreshable(status, code, body)
    {
        return ErrorKind::Auth;
    }
    if matches!(code, "account_model_unavailable" | "account_model_permissions_unknown" | "model_not_available_for_account"
        | "model_not_available" | "model_not_found" | "unsupported" | "no_method" | "not_implemented" | "route_not_supported"
        | "subscription_sharing_route_not_supported" | "subscription_sharing_unsupported_capability") || status == 501 { return ErrorKind::Unsupported; }
    if matches!(code, "content_policy_violation" | "content_filter" | "content_blocked" | "content_policy_rejected"
        | "workbuddy_content_blocked" | "prohibited_content" | "refusal" | "safety" | "runtime_sdk_content") { return ErrorKind::Content; }
    if message_texts(body).any(|text| {
        let lower = text.to_ascii_lowercase();
        text.contains("TM.00001050")
            || text.contains("免费额度已用完")
            || text.contains("积分余额不足")
            || text.contains("余额不足")
            || text.contains("积分不足")
            || lower.contains("credits have been exhausted")
            || lower.contains("credit balance is too low")
            || lower.contains("insufficient balance")
            || lower.contains("insufficient credit")
            || lower.contains("out of credits")
    }) {
        return ErrorKind::Balance;
    }
    if is_codearts_concurrent_limit(provider, status, body)
        || is_autoclaw_free_tier_busy(provider, status, body)
    {
        return ErrorKind::RateLimit;
    }
    if is_provider_payload_too_large(provider, status, code, body) {
        return ErrorKind::Unsupported;
    }
    if matches!(status, 400 | 413 | 422) || matches!(code, "context_length_exceeded" | "payload_too_large" | "invalid_request_error"
        | "invalid_request" | "context_window_exceeded" | "model_context_window_exceeded") { return ErrorKind::BadRequest; }
    if status == 429 || matches!(class, UpstreamErrorClass::QuotaLimited { .. }) { return ErrorKind::RateLimit; }
    if matches!(status, 408 | 500 | 502 | 503 | 504) { return ErrorKind::Transient; }
    if status == 401 { return ErrorKind::Auth; }
    ErrorKind::Unknown
}

/// 上游正文声称的作用域。`provider` 也只按账号级采纳：一次上游错误不该让同家全部账号下线，
/// 提供商级冷却只来自管理员规则或插件声明的分类。
pub(super) fn scope(body: &Value) -> CooldownScope {
    match body.get("credentialScope").or_else(|| body.get("credential_scope")).or_else(|| body.get("scope")).and_then(Value::as_str) {
        Some("provider" | "account" | "credential" | "subscription" | "oauth" | "token") => CooldownScope::Account,
        _ => CooldownScope::Model,
    }
}

pub(super) fn reset(body: &Value, now: i64) -> Option<i64> {
    let mut latest = None;
    for value in [body, &body["error"], &body["detail"]] {
        for key in ["resetAt", "reset_at", "resetsAt", "resets_at"] {
            let at = value.get(key).and_then(|raw| raw.as_i64().or_else(|| raw.as_str()?.parse().ok())
                .or_else(|| chrono::DateTime::parse_from_rfc3339(raw.as_str()?).ok().map(|time| time.timestamp_millis()))).and_then(|at| {
                if (1..100_000_000_000).contains(&at) { at.checked_mul(1000) } else { Some(at) }
            });
            if let Some(at) = at.filter(|at| valid_reset(*at, now)) { latest = Some(latest.unwrap_or(at).max(at)); }
        }
        for key in ["retryAfterSecs", "retry_after_secs", "resets_in_seconds", "retryAfter"] {
            if let Some(at) = value.get(key).and_then(Value::as_u64).and_then(|seconds| i64::try_from(seconds).ok())
                .and_then(|seconds| seconds.checked_mul(1000)).and_then(|ms| now.checked_add(ms)).filter(|at| valid_reset(*at, now)) {
                latest = Some(latest.unwrap_or(at).max(at));
            }
        }
    }
    latest
}

fn valid_reset(at: i64, now: i64) -> bool {
    at > now && at <= (1_i64 << 53) - 1 && chrono::DateTime::from_timestamp_millis(at).is_some()
}

pub(in crate::server::core::upstream) fn detail(error: &GatewayError) -> Value {
    let mut body = serde_json::json!({ "code": error.code, "message": error.message, "upstreamCode": error.upstream_code });
    if let Some(metadata) = &error.plugin_metadata {
        if let Some(reset) = metadata.reset_at { body["resetAt"] = reset.into(); }
        if let Some(scope) = &metadata.credential_scope { body["credentialScope"] = scope.clone().into(); }
        if let Some(code) = &metadata.provider_code { body["providerCode"] = code.clone().into(); }
    }
    if let Some(seconds) = error.retry_after_secs { body["retryAfterSecs"] = seconds.into(); }
    body
}

pub(in crate::server::core::upstream) fn gateway_class(error: &GatewayError) -> UpstreamErrorClass {
    error.conversation_class.clone().unwrap_or_else(|| {
        if error.is_quota_limit() {
            UpstreamErrorClass::QuotaLimited { status: error.status_code as u16, message: error.message.clone(),
                upstream_code: error.upstream_code, reset_at: reset(&detail(error), crate::server::logging::now_ms()) }
        } else { UpstreamErrorClass::Fatal { status: error.status_code as u16, message: error.message.clone(), upstream_code: error.upstream_code } }
    })
}

pub(super) fn hard_stop(status: u16, code: &str) -> bool {
    matches!(status, 403 | 409 | 428 | 499)
        || code.ends_with("cleanup_unconfirmed") || code.starts_with("claude_session_")
        || matches!(code, "permission_denied" | "access_denied" | "permission_error" | "validation_required"
            | "tabbit_submission_unconfirmed" | "tabbit_account_changed" | "tabbit_state_conflict"
            | "claude_response_started" | "account_origin_authorization_required"
            | "plugin_busy" | "gateway_busy" | "account_busy" | "plugin_response_started" | "plugin_resource_limit"
            | "plugin_protocol_error" | "plugin_trap" | "forbidden" | "native_helper_not_authorized" | "native_helper_unavailable"
            | "request_replay_blocked" | "web_tools_invalid_request" | "gateway_capability_missing" | "aborted" | "cancelled"
            | "upstream_submission_unconfirmed" | "runtime_invalid_error_metadata" | "runtime_protocol_error" | "runtime_stream_interrupted"
            | "runtime_classification_unavailable" | "runtime_transport_unavailable" | "network_cleanup_unconfirmed"
            | "runtime_upstream_error" | "builtin_runtime_error" | "runtime_sdk_content")
}
