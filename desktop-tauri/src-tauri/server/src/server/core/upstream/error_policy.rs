use serde_json::{json, Value};

use crate::server::config::error_policy::{self as config, CooldownMode, CooldownScope, ErrorAction, ErrorKind, ErrorRule};
use crate::server::core::providers::adapter::UpstreamErrorClass;
use crate::server::errors::GatewayError;
use crate::server::logging;

#[path = "error_policy_evidence.rs"]
mod evidence;
pub(super) use evidence::{detail, gateway_class, is_gateway_payload_too_large};

#[derive(Clone, Debug)]
pub(crate) struct ErrorDecision {
    pub rule: ErrorRule,
    pub kind: ErrorKind,
    pub action: ErrorAction,
    pub scope: CooldownScope,
    pub reset_at: Option<i64>,
    pub hard_stop: bool,
    pub exception: bool,
    pub interval_ms: u64,
    pub floor_ms: u64,
    pub model: String,
}

impl ErrorDecision {
    pub fn retries(&self) -> bool { !self.hard_stop && self.action == ErrorAction::RetryThenSwitch }
    pub fn refreshes(&self) -> bool { !self.hard_stop && self.action == ErrorAction::RefreshThenSwitch }
    pub fn switches(&self) -> bool { !self.hard_stop && self.action != ErrorAction::ReturnError }
    pub fn skips_provider(&self) -> bool { self.scope == CooldownScope::Provider || self.action == ErrorAction::SwitchProvider }
    pub fn cooldown(&self) -> bool { self.rule.cooldown != CooldownMode::None && !self.hard_stop }
    pub(crate) fn cooldown_rule(&self, settings: &config::ErrorSettings) -> Option<ErrorRule> {
        if !self.cooldown() { return None; }
        let mut rule = self.rule.clone();
        if rule.cooldown == CooldownMode::Protection {
            if !settings.backoff { return None; }
            rule.fallback_seconds = settings.backoff_seconds;
            rule.fallback_cap_seconds = settings.backoff_cap_seconds;
            rule.exponential = true;
        }
        Some(rule)
    }
    pub fn retry_delay(&self, suggested: u64) -> u64 {
        let required = self.reset_at.map(|at| at.saturating_sub(logging::now_ms()).max(0) as u64).unwrap_or(0);
        self.interval_ms.max(suggested).max(required)
    }
}

pub(crate) fn decide(provider: &str, model: &str, class: &UpstreamErrorClass, status: u16, body: &Value,
    local: bool, explicit_stop: bool) -> ErrorDecision {
    decide_with(&config::snapshot(), provider, model, class, status, body, local, explicit_stop)
}

pub(crate) fn decide_with(snapshot: &config::ErrorPolicySnapshot, provider: &str, model: &str, class: &UpstreamErrorClass,
    status: u16, body: &Value, local: bool, explicit_stop: bool) -> ErrorDecision {
    let settings = &snapshot.settings;
    let code = evidence::machine_code(body);
    let kind = evidence::kind(provider, class, status, &code, body);
    let mut rule = settings.resolve(kind, status, &code, provider, model).clone();
    let upstream_scope = evidence::scope(body);
    let mut scope = match (rule.scope, upstream_scope) {
        // 上游正文最多把影响扩大到账号（见 evidence::scope）；提供商级只由规则自己指定
        (CooldownScope::Auto | CooldownScope::Model, CooldownScope::Account) => CooldownScope::Account,
        (CooldownScope::Auto, _) => upstream_scope,
        (scope, _) => scope,
    };
    let account_model = matches!(code.as_str(), "account_model_unavailable" | "model_not_available_for_account");
    let account_permissions_unknown = code == "account_model_permissions_unknown";
    let account_auth_refresh_dead = evidence::is_account_auth_refresh_failure(status, &code, body);
    let model_auth_unrefreshable = evidence::is_model_auth_unrefreshable(status, &code, body);
    let concurrent_limit = evidence::is_codearts_concurrent_limit(provider, status, body);
    let autoclaw_busy = evidence::is_autoclaw_free_tier_busy(provider, status, body);
    let model_scoped_balance = kind == ErrorKind::Balance && evidence::is_model_scoped_balance(body);
    let payload_too_large = evidence::is_provider_payload_too_large(provider, status, &code, body);
    let hard_stop = explicit_stop
        || (!concurrent_limit && !payload_too_large && !autoclaw_busy && evidence::hard_stop(status, &code))
        || matches!(kind, ErrorKind::BadRequest | ErrorKind::Content)
        || local && status == 501 && !account_model && !account_permissions_unknown && !matches!(code.as_str(), "unsupported" | "no_method" | "not_implemented"
            | "route_not_supported" | "subscription_sharing_route_not_supported" | "subscription_sharing_unsupported_capability");
    let exception = settings.overrides.iter().any(|item| item.id == rule.id);
    let mut action = if hard_stop { ErrorAction::ReturnError } else { rule.action };
    if concurrent_limit {
        scope = CooldownScope::Account;
    } else if account_permissions_unknown {
        scope = CooldownScope::Account;
        if action == ErrorAction::SwitchProvider { action = ErrorAction::SwitchAccount; }
    } else if account_model {
        scope = CooldownScope::Model;
        if action == ErrorAction::SwitchProvider { action = ErrorAction::SwitchAccount; }
    } else if payload_too_large && !hard_stop && !exception {
        scope = CooldownScope::Provider;
        action = ErrorAction::SwitchProvider;
        rule.cooldown = CooldownMode::None;
    } else if kind == ErrorKind::Unsupported && rule.scope == CooldownScope::Auto { scope = CooldownScope::Provider; }
    if model_scoped_balance || model_auth_unrefreshable {
        if scope != CooldownScope::Provider {
            scope = CooldownScope::Model;
        }
    } else if matches!(kind, ErrorKind::Auth | ErrorKind::Balance) && rule.scope == CooldownScope::Auto && scope != CooldownScope::Provider {
        scope = CooldownScope::Account;
    }
    if (account_auth_refresh_dead || model_auth_unrefreshable) && action == ErrorAction::RefreshThenSwitch {
        action = ErrorAction::SwitchAccount;
    }
    if kind != ErrorKind::Auth && action == ErrorAction::RefreshThenSwitch { action = ErrorAction::ReturnError; }
    let now = logging::now_ms();
    let mut reset_at = evidence::reset(body, now);
    if let UpstreamErrorClass::QuotaLimited { reset_at: Some(at), .. } = class {
        if *at > now && *at <= (1_i64 << 53) - 1 && chrono::DateTime::from_timestamp_millis(*at).is_some() {
            reset_at = Some(reset_at.unwrap_or(*at).max(*at));
        }
    }
    if concurrent_limit && reset_at.is_none() {
        reset_at = now.checked_add(60_000);
    }
    ErrorDecision { rule, kind, action, scope, reset_at, hard_stop, exception, model: model.to_string(),
        interval_ms: settings.interval_seconds.saturating_mul(1000), floor_ms: if matches!(kind, ErrorKind::RateLimit | ErrorKind::Quota) {
            settings.cooldown_floor_seconds.saturating_mul(1000)
        } else { 0 } }
}

pub(super) fn for_error_with(snapshot: &config::ErrorPolicySnapshot, provider: &str, model: &str,
    error: &GatewayError, explicit_stop: bool) -> ErrorDecision {
    let local = error.native_response.is_none() && error.conversation_class.is_none();
    decide_with(snapshot, provider, model, &evidence::gateway_class(error), error.status_code as u16, &evidence::detail(error), local, explicit_stop)
}

pub(super) fn classified_error(class: &UpstreamErrorClass, body: &Value) -> GatewayError {
    let (status, message, code) = match class {
        UpstreamErrorClass::QuotaLimited { status, message, upstream_code, .. }
        | UpstreamErrorClass::ContentBlocked { status, message, upstream_code }
        | UpstreamErrorClass::Fatal { status, message, upstream_code } => (*status, message, *upstream_code),
        UpstreamErrorClass::TokenExpired { message } => (401, message, body["code"].as_i64()),
    };
    let mut error = GatewayError::with_status(i32::from(status), if message.is_empty() {
        body["message"].as_str().unwrap_or("上游请求失败").to_string()
    } else { message.clone() }).with_optional_code(code);
    let machine = evidence::machine_code(body);
    if !machine.is_empty() { error.code = Some(machine); }
    error.conversation_class = Some(class.clone());
    error
}

pub(super) fn plugin_stops(provider: &str, policy: &crate::server::core::providers::policy::ErrorPolicy,
    class: &UpstreamErrorClass, status: u16, body: &Value) -> bool {
    if !policy.stop { return false; }
    let code = evidence::machine_code(body);
    let kind = evidence::kind(provider, class, status, &code, body);
    if kind == ErrorKind::Balance { return false; }
    if evidence::is_codearts_concurrent_limit(provider, status, body) && !policy.suspend_account {
        return false;
    }
    if evidence::is_provider_payload_too_large(provider, status, &code, body) && !policy.suspend_account {
        return false;
    }
    if (evidence::is_account_auth_refresh_failure(status, &code, body)
        || evidence::is_model_auth_unrefreshable(status, &code, body)
        || evidence::is_autoclaw_free_tier_busy(provider, status, body)
        || evidence::is_cloudwaf_or_challenge_transient(status, body))
        && !policy.suspend_account
    {
        return false;
    }
    let unsupported = kind == ErrorKind::Unsupported;
    policy.suspend_account || policy.stop_switching
        || evidence::hard_stop(status, &code) || !unsupported
}

pub(super) fn attach(error: &mut GatewayError, decision: &ErrorDecision) {
    error.routing_error = Some(decision.clone());
    if let Some(at) = decision.reset_at {
        let left = at.saturating_sub(logging::now_ms()).max(0) as u64;
        if left > 0 { error.retry_after_secs = Some(left.div_ceil(1000)); }
    }
}

pub(crate) fn note(telemetry: &super::usage::RequestTelemetry, decision: &ErrorDecision, reason: Option<&str>) {
    let action = match decision.action {
        ErrorAction::SwitchAccount => "直接换账号", ErrorAction::RetryThenSwitch => "先重发，再换账号",
        ErrorAction::RefreshThenSwitch => "续期一次，失败再换号", ErrorAction::SwitchProvider => "跳过提供商",
        ErrorAction::ReturnError => "直接返回错误",
    };
    telemetry.note_error_policy(json!({ "ruleId": decision.rule.id, "ruleName": decision.rule.name,
        "kind": decision.kind, "action": decision.action, "scope": decision.scope,
        "resetAt": decision.reset_at, "timeSource": if !decision.cooldown() { "none" } else if decision.reset_at.is_some() { "upstream" } else { "fallback" },
        "exception": decision.exception, "reason": reason.unwrap_or(action) }));
}

pub(super) fn remember_cooldown(service: &super::UpstreamService, settings: &config::ErrorSettings, account_id: &str, model: &str,
    error: &GatewayError, decision: &ErrorDecision) -> Option<Value> {
    if account_id.is_empty() { return None; }
    let rule = decision.cooldown_rule(settings)?;
    crate::server::core::blocking::in_place(|| service.store.mark_policy_cooldown(account_id, model, decision.scope,
        error.status_code, error.upstream_code, decision.reset_at, &error.message, &rule, decision.floor_ms))
}

pub(super) fn exclude_provider(service: &super::UpstreamService, providers: &[&str], model: &str, provider: &str,
    tried: &mut Vec<String>, pinned: Option<&str>, routing: &super::route_context::RequestRouting) {
    for account in super::rotate::scoped_accounts(service, providers, model, pinned, Some(routing)) {
        if crate::server::core::routing::provider_of(&account) == provider {
            let id = crate::server::core::routing_groups::attempt_key(&account);
            if !tried.contains(&id) { tried.push(id); }
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{decide_with, plugin_stops};
    use crate::server::config::error_policy::{CooldownMode, CooldownScope, ErrorAction, ErrorKind, ErrorPolicySnapshot};
    use crate::server::core::providers::adapter::UpstreamErrorClass;
    use crate::server::core::providers::policy::ErrorPolicy;
    use crate::server::logging;

    #[test]
    fn codearts_tm00001041_409_triggers_account_cooldown_and_switch() {
        let snapshot = ErrorPolicySnapshot::default();
        let msg = "上游返回 400（TM.00001041）：Concurrent chats have reached the upper limit (3). Close some chats and try again.";
        let class = UpstreamErrorClass::Fatal {
            status: 409,
            message: msg.to_string(),
            upstream_code: None,
        };
        let body = json!({ "message": msg });
        let before = logging::now_ms();
        let decision = decide_with(
            &snapshot,
            "codearts",
            "deepseek-v4.1-flash",
            &class,
            409,
            &body,
            false,
            false,
        );
        let after = logging::now_ms();

        assert_eq!(decision.kind, ErrorKind::RateLimit);
        assert!(!decision.hard_stop);
        assert_eq!(decision.action, ErrorAction::SwitchAccount);
        assert_eq!(decision.scope, CooldownScope::Account);
        assert!(decision.switches());
        assert!(decision.cooldown());
        let reset = decision.reset_at.expect("expected 60s reset_at for CodeArts 409");
        assert!(reset >= before + 59_000 && reset <= after + 61_000);
    }

    #[test]
    fn plugin_stops_allows_codearts_concurrent_limit_unless_suspended() {
        let msg = "Concurrent chats have reached the upper limit (3).";
        let class = UpstreamErrorClass::Fatal {
            status: 409,
            message: msg.to_string(),
            upstream_code: None,
        };
        let body = json!({ "message": msg });
        let policy = ErrorPolicy {
            stop: true,
            stop_switching: true,
            suspend_account: false,
            ..Default::default()
        };
        assert!(!plugin_stops("codearts", &policy, &class, 409, &body));

        let suspended = ErrorPolicy {
            suspend_account: true,
            ..policy
        };
        assert!(plugin_stops("codearts", &suspended, &class, 409, &body));
    }

    #[test]
    fn generic_409_remains_hard_stop() {
        let snapshot = ErrorPolicySnapshot::default();
        let class = UpstreamErrorClass::Fatal {
            status: 409,
            message: "conflict".to_string(),
            upstream_code: None,
        };
        let ca_generic = decide_with(
            &snapshot,
            "codearts",
            "deepseek-v4.1-flash",
            &class,
            409,
            &json!({ "message": "conflict" }),
            false,
            false,
        );
        assert!(ca_generic.hard_stop);
        assert!(!ca_generic.switches());
        assert_eq!(ca_generic.action, ErrorAction::ReturnError);

        let wb_same_msg = decide_with(
            &snapshot,
            "workbuddy",
            "glm-5",
            &class,
            409,
            &json!({ "message": "TM.00001041" }),
            false,
            false,
        );
        assert!(wb_same_msg.hard_stop);
        assert!(!wb_same_msg.switches());
        assert_eq!(wb_same_msg.action, ErrorAction::ReturnError);
    }

    #[test]
    fn codearts_10mib_400_triggers_provider_switch_without_cooldown() {
        let snapshot = ErrorPolicySnapshot::default();
        let msg = "CodeArts 请求约 10.2 MiB，超过上游 10 MiB 上限；请压缩上下文或新建会话后重试";
        let class = UpstreamErrorClass::Fatal {
            status: 400,
            message: msg.to_string(),
            upstream_code: None,
        };
        let body = json!({
            "error": {
                "code": "invalid_request_error",
                "message": msg,
                "type": "invalid_request_error"
            }
        });
        let decision = decide_with(
            &snapshot,
            "codearts",
            "deepseek-v4.1-flash",
            &class,
            400,
            &body,
            false,
            false,
        );

        assert_eq!(decision.kind, ErrorKind::Unsupported);
        assert!(!decision.hard_stop);
        assert_eq!(decision.action, ErrorAction::SwitchProvider);
        assert_eq!(decision.scope, CooldownScope::Provider);
        assert_eq!(decision.rule.cooldown, CooldownMode::None);
        assert!(!decision.cooldown());
        assert!(decision.switches());
        assert!(decision.skips_provider());

        let policy = ErrorPolicy {
            stop: true,
            stop_switching: true,
            suspend_account: false,
            ..Default::default()
        };
        assert!(!plugin_stops("codearts", &policy, &class, 400, &body));
    }

    #[test]
    fn http_413_triggers_provider_switch_without_cooldown() {
        let snapshot = ErrorPolicySnapshot::default();
        let class_413 = UpstreamErrorClass::Fatal {
            status: 413,
            message: "request entity too large".to_string(),
            upstream_code: None,
        };
        let body_413 = json!({ "message": "request entity too large" });
        let d_413 = decide_with(
            &snapshot,
            "codearts",
            "deepseek-v4.1-flash",
            &class_413,
            413,
            &body_413,
            false,
            false,
        );
        assert_eq!(d_413.kind, ErrorKind::Unsupported);
        assert!(!d_413.hard_stop);
        assert_eq!(d_413.action, ErrorAction::SwitchProvider);
        assert_eq!(d_413.scope, CooldownScope::Provider);
        assert!(!d_413.cooldown());

        let class_plugin = UpstreamErrorClass::Fatal {
            status: 413,
            message: "请求超过大小上限".to_string(),
            upstream_code: None,
        };
        let body_plugin = json!({ "code": "plugin_request_too_large", "message": "请求超过大小上限" });
        let d_plugin = decide_with(
            &snapshot,
            "officeace",
            "deepseek-v4.1-flash",
            &class_plugin,
            413,
            &body_plugin,
            false,
            false,
        );
        assert_eq!(d_plugin.kind, ErrorKind::Unsupported);
        assert!(!d_plugin.hard_stop);
        assert_eq!(d_plugin.action, ErrorAction::SwitchProvider);
        assert_eq!(d_plugin.scope, CooldownScope::Provider);
        assert!(!d_plugin.cooldown());

        // Explicit override in routingErrorPolicy.overrides must be respected even for 413 payload_too_large.
        let mut custom = ErrorPolicySnapshot::default();
        custom.settings.overrides.push(crate::server::config::error_policy::ErrorRule {
            id: "officeace-413-return-error".to_string(),
            name: "果办 413 直接返回不甩给 Wasm".to_string(),
            enabled: true,
            kind: ErrorKind::Unsupported,
            provider: "officeace".to_string(),
            model: String::new(),
            statuses: vec![413],
            code: String::new(),
            action: ErrorAction::ReturnError,
            cooldown: CooldownMode::None,
            scope: CooldownScope::Provider,
            fallback_seconds: 60,
            exponential: false,
            fallback_cap_seconds: 300,
        });
        let d_override = decide_with(
            &custom,
            "officeace",
            "deepseek-v4.1-flash",
            &class_413,
            413,
            &body_413,
            false,
            false,
        );
        assert!(d_override.exception);
        assert_eq!(d_override.action, ErrorAction::ReturnError);
    }

    #[test]
    fn generic_400_and_context_length_exceeded_remain_hard_stop() {
        let snapshot = ErrorPolicySnapshot::default();
        for (code, message) in [
            ("invalid_request_error", "the content of image_url.url field is unsafe"),
            ("context_length_exceeded", "This model's maximum context length exceeded"),
            ("", "malformed json parameter"),
        ] {
            let class = UpstreamErrorClass::Fatal {
                status: 400,
                message: message.to_string(),
                upstream_code: None,
            };
            let body = if code.is_empty() {
                json!({ "message": message })
            } else {
                json!({ "code": code, "message": message })
            };
            let decision = decide_with(
                &snapshot,
                "codearts",
                "deepseek-v4.1-flash",
                &class,
                400,
                &body,
                false,
                false,
            );
            assert_eq!(decision.kind, ErrorKind::BadRequest, "code={code}");
            assert!(decision.hard_stop, "code={code}");
            assert!(!decision.switches(), "code={code}");
            assert_eq!(decision.action, ErrorAction::ReturnError, "code={code}");
        }
    }

    #[test]
    fn codearts_sts5_1806_400_classifies_as_auth_and_switches_account() {
        let snapshot = ErrorPolicySnapshot::default();
        let msg = "CodeArts 续期失败（HTTP 400 / STS5.1806）：invalid refresh token: 'the refresh token has been used'";
        let class = UpstreamErrorClass::Fatal {
            status: 400,
            message: msg.to_string(),
            upstream_code: None,
        };
        let body = json!({ "message": msg });
        let decision = decide_with(
            &snapshot,
            "codearts",
            "deepseek-v4.1-flash",
            &class,
            400,
            &body,
            false,
            false,
        );
        assert_eq!(decision.kind, ErrorKind::Auth);
        assert!(!decision.hard_stop);
        assert_eq!(decision.action, ErrorAction::SwitchAccount);
        assert_eq!(decision.scope, CooldownScope::Account);
        assert!(decision.switches());

        let policy = ErrorPolicy {
            stop: true,
            stop_switching: true,
            suspend_account: false,
            ..Default::default()
        };
        assert!(!plugin_stops("codearts", &policy, &class, 400, &body));
    }

    #[test]
    fn http_418_cloudwaf_classifies_as_transient_and_switches_account() {
        let snapshot = ErrorPolicySnapshot::default();
        for status in [418u16, 401u16, 502u16] {
            let msg = "CodeArts 续期失败（HTTP 418）：<html>CloudWAF</html>";
            let class = UpstreamErrorClass::Fatal {
                status,
                message: msg.to_string(),
                upstream_code: None,
            };
            let body = json!({ "message": msg });
            let decision = decide_with(
                &snapshot,
                "codearts",
                "deepseek-v4.1-flash",
                &class,
                status,
                &body,
                false,
                false,
            );
            assert_eq!(decision.kind, ErrorKind::Transient, "status={status}");
            assert!(!decision.hard_stop, "status={status}");
            assert!(decision.switches(), "status={status}");

            let policy = ErrorPolicy {
                stop: true,
                stop_switching: true,
                suspend_account: false,
                ..Default::default()
            };
            assert!(!plugin_stops("codearts", &policy, &class, status, &body));
        }
    }

    #[test]
    fn account_model_permissions_unknown_uses_account_scope_while_unavailable_stays_model_scope() {
        let snapshot = ErrorPolicySnapshot::default();
        let unknown_class = UpstreamErrorClass::Fatal {
            status: 503,
            message: "当前账号的模型权限尚未取得，未使用其他账号的目录代替".to_string(),
            upstream_code: None,
        };
        let unknown_body = json!({
            "code": "account_model_permissions_unknown",
            "message": "当前账号的模型权限尚未取得，未使用其他账号的目录代替"
        });
        let d_unknown = decide_with(
            &snapshot,
            "codearts",
            "deepseek-v4.1-flash",
            &unknown_class,
            503,
            &unknown_body,
            true,
            false,
        );
        assert_eq!(d_unknown.kind, ErrorKind::Unsupported);
        assert!(!d_unknown.hard_stop);
        assert_eq!(d_unknown.scope, CooldownScope::Account);
        assert_eq!(d_unknown.action, ErrorAction::SwitchAccount);

        let wrapped_dead_body = json!({
            "code": "account_model_permissions_unknown",
            "message": "当前账号的模型权限尚未取得，未使用其他账号的目录代替（CodeArts 续期失败（HTTP 400 / STS5.1806）：invalid refresh token: 'the refresh token has been used'）"
        });
        let d_wrapped_dead = decide_with(
            &snapshot,
            "codearts",
            "deepseek-v4.1-flash",
            &unknown_class,
            503,
            &wrapped_dead_body,
            true,
            false,
        );
        assert_eq!(d_wrapped_dead.kind, ErrorKind::Auth);
        assert!(!d_wrapped_dead.hard_stop);
        assert_eq!(d_wrapped_dead.scope, CooldownScope::Account);
        assert_eq!(d_wrapped_dead.action, ErrorAction::SwitchAccount);

        let unavail_class = UpstreamErrorClass::Fatal {
            status: 403,
            message: "当前账号没有该模型的使用权限".to_string(),
            upstream_code: None,
        };
        let unavail_body = json!({
            "code": "account_model_unavailable",
            "message": "当前账号没有该模型的使用权限"
        });
        let d_unavail = decide_with(
            &snapshot,
            "codearts",
            "deepseek-v4.1-flash",
            &unavail_class,
            403,
            &unavail_body,
            true,
            false,
        );
        assert_eq!(d_unavail.scope, CooldownScope::Model);
    }

    #[test]
    fn raccoon_429_wrapped_balance_exhausted_classifies_as_account_balance() {
        let snapshot = ErrorPolicySnapshot::default();
        let msg = "上游返回 429：上游返回 400：积分余额不足，请充值后重试";
        let class = UpstreamErrorClass::QuotaLimited {
            status: 429,
            message: msg.to_string(),
            upstream_code: None,
            reset_at: None,
        };
        let body = json!({ "message": msg });
        let decision = decide_with(
            &snapshot,
            "raccoon",
            "kimi-k3.1-pro",
            &class,
            429,
            &body,
            false,
            false,
        );
        assert_eq!(decision.kind, ErrorKind::Balance);
        assert!(!decision.hard_stop);
        assert_eq!(decision.action, ErrorAction::SwitchAccount);
        assert_eq!(decision.scope, CooldownScope::Account);
        assert!(decision.switches());
        assert!(decision.cooldown());

        let policy = ErrorPolicy {
            stop: true,
            stop_switching: true,
            suspend_account: false,
            ..Default::default()
        };
        assert!(!plugin_stops("raccoon", &policy, &class, 429, &body));

        // 真正限流 / 200109 风控仍保持 RateLimit，避免误归类为余额耗尽
        let rate_msg = "上游返回 429：上游返回 429：检测到异常调用或非官方客户端访问，账号已临时限制使用 [200109]";
        let rate_class = UpstreamErrorClass::QuotaLimited {
            status: 429,
            message: rate_msg.to_string(),
            upstream_code: Some(200109),
            reset_at: None,
        };
        let rate_decision = decide_with(
            &snapshot,
            "raccoon",
            "kimi-k3.1-pro",
            &rate_class,
            429,
            &json!({ "message": rate_msg, "upstreamCode": 200109 }),
            false,
            false,
        );
        assert_eq!(rate_decision.kind, ErrorKind::RateLimit);
    }

    #[test]
    fn autoclaw_model_free_quota_stays_model_scoped_without_poisoning_account() {
        let snapshot = ErrorPolicySnapshot::default();
        let msg = "上游返回 429：当前模型的免费额度已用完；其他模型可能仍可使用，或升级为连续包月会员继续使用";
        let class = UpstreamErrorClass::QuotaLimited {
            status: 429,
            message: msg.to_string(),
            upstream_code: None,
            reset_at: None,
        };
        let body = json!({ "message": msg });
        let decision = decide_with(
            &snapshot,
            "autoclaw",
            "glm-5.3",
            &class,
            429,
            &body,
            false,
            false,
        );
        assert_eq!(decision.kind, ErrorKind::Balance);
        assert!(!decision.hard_stop);
        assert_eq!(decision.action, ErrorAction::SwitchAccount);
        assert_eq!(decision.scope, CooldownScope::Model);
        assert!(decision.switches());

        // 若同时出现账号级余额不足特征，仍按账号级冷却处理
        let mixed_msg = "当前模型的免费额度已用完，账户余额不足";
        let mixed = decide_with(
            &snapshot,
            "autoclaw",
            "glm-5.3",
            &class,
            429,
            &json!({ "message": mixed_msg }),
            false,
            false,
        );
        assert_eq!(mixed.kind, ErrorKind::Balance);
        assert_eq!(mixed.scope, CooldownScope::Account);
    }

    #[test]
    fn autoclaw_403_free_tier_busy_switches_account_while_generic_403_hard_stops() {
        let snapshot = ErrorPolicySnapshot::default();
        let msg = "上游返回 403：当前使用人数较多，系统繁忙，请稍后再试或升级为连续包月会员";
        let class = UpstreamErrorClass::Fatal {
            status: 403,
            message: msg.to_string(),
            upstream_code: None,
        };
        let body = json!({ "message": msg });
        let decision = decide_with(
            &snapshot,
            "autoclaw",
            "glm-5.3-flash",
            &class,
            403,
            &body,
            false,
            false,
        );
        assert_eq!(decision.kind, ErrorKind::RateLimit);
        assert!(!decision.hard_stop);
        assert_eq!(decision.action, ErrorAction::SwitchAccount);
        assert!(decision.switches());

        let policy = ErrorPolicy {
            stop: true,
            stop_switching: true,
            suspend_account: false,
            ..Default::default()
        };
        assert!(!plugin_stops("autoclaw", &policy, &class, 403, &body));

        // 通用 403 或其他渠道（如 ModelArts.81011 内容拦截）必须维持 hard_stop
        let other_403 = decide_with(
            &snapshot,
            "officeace",
            "deepseek-v4.1-flash",
            &UpstreamErrorClass::Fatal {
                status: 403,
                message: "ModelArts.81011: input content violates safety policy".into(),
                upstream_code: None,
            },
            403,
            &json!({ "message": "ModelArts.81011: input content violates safety policy" }),
            false,
            false,
        );
        assert!(other_403.hard_stop);
        assert!(!other_403.switches());
    }

    #[test]
    fn officeace_401_apig_1009_skips_refresh_and_stays_model_scoped() {
        let snapshot = ErrorPolicySnapshot::default();
        let msg = r#"上游返回 401：{"code":1009,"credentialScope":"model","message":"APIG.1009: AppKey or AppSecret is invalid"}"#;
        let class = UpstreamErrorClass::Fatal {
            status: 401,
            message: msg.to_string(),
            upstream_code: Some(1009),
        };
        let body = json!({
            "code": 1009,
            "credentialScope": "model",
            "message": msg,
        });
        let decision = decide_with(
            &snapshot,
            "officeace",
            "deepseek-v4.1-flash",
            &class,
            401,
            &body,
            false,
            false,
        );
        assert_eq!(decision.kind, ErrorKind::Auth);
        assert!(!decision.hard_stop);
        assert_eq!(decision.action, ErrorAction::SwitchAccount);
        assert_eq!(decision.scope, CooldownScope::Model);
        assert!(!decision.refreshes());
        assert!(decision.switches());

        let policy = ErrorPolicy {
            stop: true,
            stop_switching: true,
            suspend_account: false,
            ..Default::default()
        };
        assert!(!plugin_stops("officeace", &policy, &class, 401, &body));
    }

    #[test]
    fn loomy_406_not_in_team_switches_account_without_hard_stop() {
        let snapshot = ErrorPolicySnapshot::default();
        let msg = "上游返回 406: 已不在该团队，请重新选择团队或切回个人";
        let class = UpstreamErrorClass::Fatal {
            status: 406,
            message: msg.to_string(),
            upstream_code: None,
        };
        let body = json!({ "message": msg });
        let decision = decide_with(
            &snapshot,
            "loomy",
            "glm-5.3-flash",
            &class,
            406,
            &body,
            false,
            false,
        );
        assert_eq!(decision.kind, ErrorKind::Auth);
        assert!(!decision.hard_stop);
        assert_eq!(decision.action, ErrorAction::SwitchAccount);
        assert_eq!(decision.scope, CooldownScope::Account);
        assert!(decision.switches());

        let policy = ErrorPolicy {
            stop: true,
            stop_switching: true,
            suspend_account: false,
            ..Default::default()
        };
        assert!(!plugin_stops("loomy", &policy, &class, 406, &body));
    }

    fn rate_limited() -> UpstreamErrorClass {
        UpstreamErrorClass::QuotaLimited {
            status: 429,
            message: "上游返回 429: too many requests".into(),
            upstream_code: None,
            reset_at: None,
        }
    }

    #[test]
    fn cooldown_cap_upstream_scope_provider_stays_within_account() {
        // 内置家的上游正文裸 scope: provider；默认「请求限流」规则的作用域是 Auto
        let snapshot = ErrorPolicySnapshot::default();
        let body = json!({ "code": "rate_limit", "scope": "provider" });
        let decision = decide_with(&snapshot, "loomy", "gpt-5", &rate_limited(), 429, &body, false, false);
        assert_eq!(decision.scope, CooldownScope::Account);
    }

    #[test]
    fn cooldown_cap_custom_credential_scope_provider_stays_within_account() {
        // 自定义端点把上游正文的 credential_scope 放进插件元数据，经 for_error_with 进入同一条判定
        let snapshot = ErrorPolicySnapshot::default();
        let mut error = crate::server::errors::GatewayError::with_status(429, "上游返回 429: too many requests");
        error.conversation_class = Some(rate_limited());
        error.plugin_metadata = Some(crate::server::errors::PluginErrorMetadata {
            reset_at: None,
            credential_scope: Some("provider".into()),
            provider_code: None,
        });
        let decision = super::for_error_with(&snapshot, "custom-demo", "gpt-4o", &error, false);
        assert_eq!(decision.scope, CooldownScope::Account);
    }

    #[test]
    fn cooldown_cap_upstream_scope_account_is_still_honored() {
        let snapshot = ErrorPolicySnapshot::default();
        let body = json!({ "code": "rate_limit", "scope": "account" });
        let decision = decide_with(&snapshot, "loomy", "gpt-5", &rate_limited(), 429, &body, false, false);
        assert_eq!(decision.scope, CooldownScope::Account);
    }

    #[test]
    fn cooldown_cap_rule_provider_scope_is_still_honored() {
        let mut snapshot = ErrorPolicySnapshot::default();
        snapshot
            .settings
            .rules
            .iter_mut()
            .find(|rule| rule.kind == ErrorKind::RateLimit)
            .expect("默认规则含请求限流")
            .scope = CooldownScope::Provider;
        let body = json!({ "code": "rate_limit" });
        let decision = decide_with(&snapshot, "loomy", "gpt-5", &rate_limited(), 429, &body, false, false);
        assert_eq!(decision.scope, CooldownScope::Provider);
    }
}
