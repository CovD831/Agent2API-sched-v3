//! 全局账号队列的转发循环（协调入口，具体执行分支按形态拆入子模块）。
//!
//! - [`custom`]：自定义 OpenAI 兼容提供商（支持轮询出网换出口重试）；
//! - [`stateful`]：有状态 / 会话式提供商（CatPaw / 插件原生等）及槽位持有流 [`attach_slot`]；
//! - [`stateless`]：无状态适配器（构造请求 → 重试 / 401 刷新重试 → 失败分类与救援）；
//! - [`response`]：成功响应交付（拒绝门控、协议翻译、SSE 透传或聚合）。

use std::collections::HashMap;

use serde_json::{json, Value};

use crate::server::config;
use crate::server::core::account_store::policy_cooldowns::ClearedCooldown;
use crate::server::core::custom_providers;
use crate::server::core::providers::adapter::UpstreamErrorClass;
use crate::server::core::providers::{kind_from_id, meta};
use crate::server::errors::GatewayError;
use crate::server::logging;

use super::payload::{ProviderContext, SendBody};
use super::{
    account_display, account_label, cancellation, connections::ConnectionGuard, rotate,
    ForwardOutcome, InFlightGuard, RouteTarget, UpstreamService, MAX_ROUTE_ATTEMPTS,
};

mod custom;
mod response;
mod stateful;
mod stateless;

#[cfg(test)]
mod retry_tests;
#[cfg(test)]
mod tests;

pub(super) use stateful::attach_slot;

/// 单条请求的账号队列跨轮次共享状态。
struct QueueState<'a> {
    model: String,
    model_label: String,
    conv_key: String,
    sticky_generation: u64,
    sticky_source: &'static str,
    sticky_ttl_ms: i64,
    degraded: bool,
    conversation_ids: Option<super::conversation_ids::ConversationIds>,
    tried_ids: Vec<String>,
    budget: RetryBudget,
    switches_left: usize,
    switch_total: usize,
    send_cache: HashMap<(&'static str, String, String, bool), SendBody<'a>>,
    last_error: Option<GatewayError>,
    content_fallback_provider: Option<String>,
    content_fallback_used: bool,
    preroute_excluded_provider: Option<String>,
}

pub(super) fn select_attempt_providers<'a>(
    effective_providers: &[&'a str],
    fallback_provider: Option<&str>,
) -> Vec<&'a str> {
    match fallback_provider {
        Some(fallback_prov) => effective_providers
            .iter()
            .copied()
            .filter(|p| p.eq_ignore_ascii_case(fallback_prov))
            .collect(),
        None => effective_providers.to_vec(),
    }
}

pub(super) fn fail_open_preroute_providers(
    effective_providers: &mut Vec<&str>,
    failed_prov: &str,
    response_started: bool,
) -> bool {
    effective_providers.retain(|p| !p.eq_ignore_ascii_case(failed_prov));
    !effective_providers.is_empty() && !response_started
}

pub(super) fn can_fail_open_preroute_error(
    provider_ids: &[&str],
    failed_prov: &str,
    response_started: bool,
    status_code: i32,
    message: &str,
) -> bool {
    !response_started
        && !super::content_block_cache::is_cacheable_input_moderation(status_code, message)
        && provider_ids.iter().any(|p| !p.eq_ignore_ascii_case(failed_prov))
}

/// 上游一次请求的失败（已分类 + 已构好给客户端的错误）。
pub(super) struct OutboundFailure {
    /// 适配器给出的分类（决定编排动作）
    pub(super) class: UpstreamErrorClass,
    /// 给客户端的网关错误（状态码 / 文案 / 上游码）。
    pub(super) error: GatewayError,
    /// 插件明确终止本次请求；不再刷新凭证、降级提示词或换账号。
    pub(super) stop: bool,
    pub(super) policy: crate::server::core::providers::policy::ErrorPolicy,
}

/// **原地重发**的退避预算（整份请求共用，与换账号预算独立）。
#[derive(Clone, Debug)]
pub(super) struct RetryBudget {
    /// 总共几次（日志用）
    pub(super) total: usize,
    /// 还剩几次
    pub(super) remaining: usize,
    wait_remaining_ms: u64,
    pub(super) policy: std::sync::Arc<config::error_policy::ErrorPolicySnapshot>,
    pub(super) model: String,
}

impl RetryBudget {
    #[cfg(test)]
    fn new(total: usize) -> Self {
        let policy = config::error_policy::snapshot();
        Self {
            total,
            remaining: total,
            wait_remaining_ms: policy.settings.wait_budget_seconds.saturating_mul(1000),
            policy,
            model: String::new(),
        }
    }

    fn from_snapshot(policy: std::sync::Arc<config::error_policy::ErrorPolicySnapshot>) -> Self {
        let total = policy.settings.resends as usize;
        Self {
            total,
            remaining: total,
            wait_remaining_ms: policy.settings.wait_budget_seconds.saturating_mul(1000),
            policy,
            model: String::new(),
        }
    }

    pub(super) fn take_retry(&mut self, delay_ms: u64) -> bool {
        if self.remaining == 0 || delay_ms > self.wait_remaining_ms {
            return false;
        }
        self.remaining -= 1;
        self.wait_remaining_ms -= delay_ms;
        true
    }

    /// 已经用掉几次（适配器要这个来写文案）
    pub(super) fn used(&self) -> usize {
        self.total.saturating_sub(self.remaining)
    }

    pub(super) fn can_wait(&self, delay_ms: u64) -> bool {
        self.remaining > 0 && delay_ms <= self.wait_remaining_ms
    }
}

/// 换账号前扣一次预算：还能换返回 true，已经换满返回 false。
pub(super) fn take_switch(switches_left: &mut usize, total: usize) -> bool {
    if *switches_left == 0 {
        logging::console_line(
            "[Upstream]",
            &format!("⚠️ 换账号次数已用尽（最多 {total} 个），不再顺延，返回本次错误"),
        );
        return false;
    }
    *switches_left -= 1;
    true
}

/// 失败之后往队列的下一个账号**顺延**：本地前置失败共用。
#[allow(clippy::too_many_arguments)]
fn defer_to_next_account(
    service: &UpstreamService,
    provider_ids: &[&str],
    cooldown_keys: &rotate::CooldownKeys<'_>,
    tried_ids: &mut Vec<String>,
    target: &RouteTarget,
    session: &Value,
    provider_id: &str,
    model: &str,
    stage: &str,
    status_code: i32,
    switches_left: &mut usize,
    switch_total: usize,
    pinned: Option<&str>,
    request_routing: &super::route_context::RequestRouting,
) -> bool {
    if let Some(account_id) = target.attempt_key() {
        if !tried_ids.contains(&account_id) {
            tried_ids.push(account_id);
        }
    }
    let Some(next) = rotate::pick_next_account(
        service,
        provider_ids,
        cooldown_keys,
        tried_ids,
        pinned,
        request_routing,
    ) else {
        return false;
    };
    if !take_switch(switches_left, switch_total) {
        return false;
    }
    let next_home = {
        let next_provider = rotate::provider_of(&next);
        if next_provider == provider_id {
            String::new()
        } else {
            format!(
                "，切换提供商 → {}",
                kind_from_id(next_provider)
                    .map(|kind| meta(kind).label)
                    .unwrap_or(next_provider)
            )
        }
    };
    logging::console_line(
        "[Upstream]",
        &format!(
            "⚠️ 账号 {} 对模型 {model} {stage}（HTTP {status_code}），\
             按队列顺延 → {}（优先级 {}{next_home}）",
            account_label(
                target.account.as_ref(),
                &target.account_id.clone().unwrap_or_default(),
                session
            ),
            account_display(&next),
            next.get("priority")
                .and_then(Value::as_i64)
                .map(|value| value.to_string())
                .unwrap_or_else(|| "-".to_string()),
        ),
    );
    true
}

/// 模型门控隔离决定的统一落盘点。
fn apply_model_gate_quarantines(service: &UpstreamService) {
    for (account_id, decision) in service.governance.drain_quarantine() {
        let patch = Value::Object(crate::server::core::governance::model_gate::quarantine_patch(
            &decision,
            logging::now_ms(),
        ));
        let applied = crate::server::core::blocking::in_place(|| {
            service.store.update_account(&account_id, &patch)
        });
        match applied {
            Ok(_) => {
                service.governance.forget_model_gate(&account_id);
                logging::log(
                    "[ModelGate]",
                    &format!(
                        "账号 {account_id} 偷换率达阈值（窗口内 {} 次偷换 / {} 次尝试），已自动停用并标记 quarantined_spark",
                        decision.substitutions, decision.total
                    ),
                );
            }
            Err(error) => {
                logging::log(
                    "[ModelGate]",
                    &format!("账号 {account_id} 隔离落盘失败：{error:?}（决定已丢弃，窗口计数保留，后续偷换会重新触发）"),
                );
            }
        }
    }
}

/// 健康冷却决定的统一落盘点。
enum HealthCooldownApply {
    Applied,
    SkippedLifecycle,
    VetoedFloor,
}

fn apply_account_health_cooldowns(service: &UpstreamService) {
    for (account_id, decision) in service
        .governance
        .drain_ready_cooldowns(|id| service.connections.count_of(id) == 0)
    {
        let now = logging::now_ms();
        let applied = crate::server::core::blocking::in_place(|| {
            let snapshot = service.store.routing_snapshot();
            let Some(account) = snapshot.by_id.get(&account_id).cloned() else {
                return Err(format!("账号不存在: {account_id}"));
            };
            if crate::server::core::account_lifecycle::state_of(&account).0
                != crate::server::core::account_lifecycle::LifecycleState::Active
            {
                return Ok(HealthCooldownApply::SkippedLifecycle);
            }
            let provider = crate::server::core::routing::provider_of(&account);
            let provider_accounts = snapshot
                .by_provider
                .get(provider)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            if !crate::server::core::governance::account_health::allows_health_cooldown_for_cohort(
                &account,
                provider_accounts,
                crate::server::core::governance::account_health::POOL_SURVIVAL_FLOOR_PCT,
            ) {
                return Ok(HealthCooldownApply::VetoedFloor);
            }
            let mut extra = serde_json::Map::new();
            extra.insert("enabled".to_string(), json!(false));
            extra.insert(
                "lifecycleNextVerifyAt".to_string(),
                json!(now.saturating_add(decision.duration_ms)),
            );
            crate::server::core::account_lifecycle::apply_transition_ex(
                &service.store,
                &account_id,
                crate::server::core::account_lifecycle::LifecycleState::Cooled,
                crate::server::core::account_lifecycle::REASON_SLOW_RESPONSE,
                &decision.reason_text(),
                now,
                extra,
            )
            .map(|_| HealthCooldownApply::Applied)
        });
        match applied {
            Ok(HealthCooldownApply::Applied) => {
                service.governance.forget_health(&account_id);
                logging::log(
                    "[AccountHealth]",
                    &format!(
                        "账号 {account_id} 已进入冷却（{} 分钟）：{}",
                        decision.duration_ms / 60_000,
                        decision.reason_text()
                    ),
                );
            }
            Ok(HealthCooldownApply::SkippedLifecycle) => {
                logging::log(
                    "[AccountHealth]",
                    &format!("账号 {account_id} 的冷却决定已丢弃：账号状态已由生命周期接管，不重复摘除"),
                );
            }
            Ok(HealthCooldownApply::VetoedFloor) => {
                service.governance.cancel_health_cooldown(&account_id);
                logging::log(
                    "[AccountHealth]",
                    &format!(
                        "账号 {account_id} 的冷却决定被号池保底拦截（保持在线，至少保留 {}% 同模型可用号）：{}",
                        crate::server::core::governance::account_health::POOL_SURVIVAL_FLOOR_PCT,
                        decision.reason_text()
                    ),
                );
            }
            Err(error) => {
                logging::log(
                    "[AccountHealth]",
                    &format!("账号 {account_id} 冷却落盘失败：{error}（决定已丢弃，窗口计数保留，后续超标会重新触发）"),
                );
            }
        }
    }
}

pub(super) async fn forward_with_providers(
    service: &UpstreamService,
    mut ctx: ProviderContext<'_>,
    slot: &mut Option<InFlightGuard>,
    connections: &mut ConnectionGuard,
) -> Result<ForwardOutcome, GatewayError> {
    ctx.telemetry.set_governance(service.governance.clone());
    apply_model_gate_quarantines(service);
    apply_account_health_cooldowns(service);
    let model = model_of(ctx.body);
    if ctx.routing.group.is_some() {
        ctx.telemetry.set_route_decision(json!({
            "scope": ctx.routing.scope,
            "configSnapshot": ctx.routing.json(),
            "strategy": ctx.routing.settings.strategy.as_str(),
            "sticky": ctx.routing.settings.sticky.as_str(),
            "ordered": [],
            "blocked": ctx.routing.group_projection.blocked.iter().take(12).collect::<Vec<_>>(),
            "orderedTotal": ctx.routing.group_projection.accounts.len(),
            "blockedTotal": ctx.routing.group_projection.blocked.len(),
        }));
    }
    let candidates = if let Some(provider) = &ctx.direct_provider {
        vec![provider.clone()]
    } else if ctx.routing.group.is_some() {
        if ctx.images.is_some() {
            return Err(GatewayError::bad_request("对话路由组不能用于图片生成"));
        }
        ctx.routing.providers(Vec::new())
    } else if ctx.ignore_model_gate {
        ctx.key_scope
            .map(crate::server::core::key_scope::KeyScope::allowed_provider_ids)
            .unwrap_or_default()
    } else if let Some(operation) = ctx.images {
        ctx.routing
            .providers(crate::server::core::providers::images::operation_providers(&model, operation))
    } else if ctx.routing.channel_rule.is_some() {
        let available = crate::server::core::providers::catalog::forwarding_providers(&model);
        let rule_candidates = ctx.routing.channel_providers(&available);
        let (resolved, bypassed_rule) = resolve_channel_rule_with_key_scope(
            rule_candidates,
            available,
            ctx.key_scope,
            |scoped| ctx.routing.providers(scoped),
        );
        if bypassed_rule {
            ctx.routing.channel_rule = None;
        }
        resolved
    } else {
        let available = crate::server::core::providers::catalog::forwarding_providers(&model);
        let available = if !ctx.compact_routed
            && available.is_empty()
            && crate::server::core::providers::catalog::providers_for_model(&model).is_empty()
        {
            vec![crate::server::core::providers::DEFAULT_PROVIDER_ID.to_string()]
        } else {
            available
        };
        ctx.routing.providers(available)
    };
    let candidates: Vec<_> = if ctx.images.is_some() || ctx.routing.group.is_some() {
        candidates
    } else {
        candidates
            .into_iter()
            .filter(|provider| !crate::server::core::providers::images::provider_model_is_image(provider, &model))
            .collect()
    };
    if !ctx.compact_routed
        && ctx.routing.group.is_none()
        && crate::server::core::providers::catalog::providers_for_model(&model).is_empty()
    {
        logging::verbose(
            "[Upstream]",
            &format!(
                "模型 {} 不在聚合目录中，按默认提供商转发",
                if model.is_empty() { "(未指定)" } else { &model },
            ),
        );
    }
    if candidates.is_empty() {
        if ctx.routing.group.is_some() {
            return Err(GatewayError::with_status(
                503,
                "此路由组没有参与成员，请在路由页加入模型；未回退全局或默认提供商",
            )
            .with_code("route_empty"));
        }
        if let Some(rule) = ctx.routing.channel_rule.as_deref() {
            return Err(GatewayError::with_status(
                503,
                format!(
                    "模型 {model} 命中渠道路由规则「{}」，但规则内没有当前可承载该模型的提供商；请检查规则配置或模型映射",
                    if rule.rule_name.is_empty() { &rule.rule_id } else { &rule.rule_name }
                ),
            )
            .with_code("channel_route_empty"));
        }
        if crate::server::core::providers::catalog::model_blocked_everywhere(&model) {
            return Err(GatewayError::with_status(
                404,
                format!("模型已在网关中关闭: {model}。完整列表见 GET /v1/models"),
            )
            .with_code("model_not_found"));
        }
        if let Some(profile) = &ctx.routing.profile {
            let hint = if !ctx.routing.scope.is_empty() {
                "请在路由页该模型的独立配置中添加或启用提供商"
            } else if profile.scope() == config::RoutingProviderScope::Selected {
                "请在路由页「全局配置 → 参与范围」中改为自动参与，或将提供商加入指定名单"
            } else {
                "请在路由页「全局配置」中恢复已停用的提供商"
            };
            return Err(GatewayError::with_status(
                503,
                format!("模型 {model} 没有可参与转发的提供商：当前路由的参与范围将候选全部排除。{hint}"),
            ));
        }
        if ctx.compact_routed {
            return Err(GatewayError::with_status(
                404,
                format!("压缩目标模型 {model} 已不可用，未回退默认提供商或原模型"),
            )
            .with_code("model_not_found"));
        }
        return Err(GatewayError::new("没有可用的提供商，无法转发"));
    }
    let candidates = filter_by_key_scope(candidates, ctx.key_scope, &model)?;
    let candidates = super::native_payload::filter_candidates(&ctx, candidates)?;
    let provider_ids: Vec<&str> = candidates.iter().map(String::as_str).collect();
    let with_mapping = crate::server::core::model_rules::shared().mappings_of(&model).len() > 0;
    logging::verbose(
        "[Upstream]",
        &format!(
            "候选提供商 {}（按账号全局优先级选路{}）",
            provider_ids.join(" / "),
            if with_mapping { "，含映射" } else { "" },
        ),
    );
    crate::server::core::plugin_host::account_egress::scope(
        ctx.telemetry,
        attempt_queue(service, &ctx, &provider_ids, slot, connections),
    )
    .await
}

/// 当网关 Key 显式限定了 `allowed_providers`（例如 New API 不同定价分组各自绑定专属 Key）时：
/// - 若命中的全局 `channelRouting` 规则与 Key 的白名单有交集，返回交集并保留规则的 Tier/SWRR 权重；
/// - 若全局 `channelRouting` 规则完全不包含该 Key 指定的提供商，但这些提供商本身能承载当前模型，
///   则绕过不重叠的全局规则并回退到 `available ∩ KeyScope`（同时返回 `bypassed_rule = true`
///   让调用方清除 `channel_rule`），避免同一模型在不同定价分组下误报 404。
fn resolve_channel_rule_with_key_scope<F>(
    rule_candidates: Vec<String>,
    available: Vec<String>,
    scope: Option<&crate::server::core::key_scope::KeyScope>,
    fallback_order: F,
) -> (Vec<String>, bool)
where
    F: FnOnce(Vec<String>) -> Vec<String>,
{
    let Some(scope) = scope.filter(|scope| scope.restricts_providers()) else {
        return (rule_candidates, false);
    };
    let overlap: Vec<String> = rule_candidates
        .iter()
        .filter(|id| scope.allows_provider(id))
        .cloned()
        .collect();
    if !overlap.is_empty() {
        return (overlap, false);
    }
    let scoped_available: Vec<String> = available
        .into_iter()
        .filter(|id| scope.allows_provider(id))
        .collect();
    if !scoped_available.is_empty() {
        return (fallback_order(scoped_available), true);
    }
    (rule_candidates, false)
}

/// 按网关 Key 的**可用提供商**白名单过滤候选链。
fn filter_by_key_scope(
    candidates: Vec<String>,
    scope: Option<&crate::server::core::key_scope::KeyScope>,
    model: &str,
) -> Result<Vec<String>, GatewayError> {
    let Some(scope) = scope.filter(|scope| scope.restricts_providers()) else {
        return Ok(candidates);
    };
    let kept: Vec<String> = candidates
        .iter()
        .filter(|id| scope.allows_provider(id))
        .cloned()
        .collect();
    if !kept.is_empty() {
        return Ok(kept);
    }
    logging::console_line(
        "[Security]",
        &format!("🚫 请求被网关 Key 的可用提供商拒绝: 模型 {model}（{}）", scope.describe()),
    );
    Err(GatewayError::with_status(
        404,
        format!(
            "模型 '{model}' 不可用：提供它的提供商都不在这把网关 Key 的可用提供商列表里（{}）",
            scope.describe()
        ),
    )
    .with_code("model_not_found"))
}

fn is_plugin_unavailable_error(error: &GatewayError) -> bool {
    error.code.as_deref() == Some("plugin_unavailable")
        || (error.status_code == 503 && error.message.contains("提供商插件当前不可用"))
}

#[allow(clippy::too_many_arguments)]
fn try_skip_unavailable_provider(
    service: &UpstreamService,
    ctx: &ProviderContext<'_>,
    provider_ids: &[&str],
    cooldown_keys: &rotate::CooldownKeys<'_>,
    failed_provider: &str,
    error: &GatewayError,
    tried_ids: &mut Vec<String>,
    switches_left: &mut usize,
    switch_total: usize,
) -> bool {
    if !is_plugin_unavailable_error(error)
        || ctx.telemetry.response_started()
        || ctx.pinned_account.is_some()
    {
        return false;
    }
    super::error_policy::exclude_provider(
        service,
        provider_ids,
        cooldown_keys.request_model(),
        failed_provider,
        tried_ids,
        ctx.pinned_account,
        &ctx.routing,
    );
    if !take_switch(switches_left, switch_total) {
        return false;
    }
    ctx.telemetry
        .note_attempt_notice("提供商插件当前不可用，已跳过该提供商切换备选渠道");
    true
}

/// 内容门终局统一收口（2026-12-17）：
/// - 账本回写只认真实华为腿判定（灰区预路由/负缓存合成不回写，防自证污染）；
/// - 全站终局分层带标采样（Tier-1）与零原文结构化遥测（Tier-2）复用仍在作用域内的
///   `ctx.body`，97%+ 普通正常请求零额外内存驻留与零文本扫描开销。
fn gate_settle(ctx: &ProviderContext<'_>, result: &Result<ForwardOutcome, GatewayError>) {
    let Some(gate_ctx) = ctx.telemetry.gate_ctx() else {
        return;
    };
    let final_provider = ctx.telemetry.provider();
    let (final_ok, final_status, final_error_code, final_upstream_code) = match result {
        Ok(_) => (true, 200, None, None),
        Err(err) => (
            false,
            err.status_code,
            err.code.as_deref(),
            err.upstream_code,
        ),
    };
    let outcome = crate::server::core::content_gate::GateSettleOutcome {
        payload: ctx.body,
        final_ok,
        final_status,
        final_provider: final_provider.as_deref(),
        final_error_code,
        final_upstream_code,
        huawei_attempt: ctx.telemetry.gate_huawei_attempt(),
        oa_real_81011: ctx.telemetry.gate_real_81011(),
        loomy_attempt: ctx.telemetry.gate_loomy_attempt(),
        loomy_real_81011: ctx.telemetry.gate_loomy_81011(),
        any_real_moderation: ctx.telemetry.gate_any_moderation(),
        negcache_hit: ctx.telemetry.gate_negcache_hit(),
        preroute: ctx.telemetry.gate_preroute(),
    };
    crate::server::core::content_gate::settle(&gate_ctx, &outcome);
}

/// 账号队列循环入口：
/// 1. 拿到实际解析后的 `provider_ids` 后，执行 Gate3 Hard 档判定（默认仅对主池为华为系的模型生效，避免跨模型误拦）；
/// 2. 终局统一做三档账本回写与分层采样收口后透传结果。
async fn attempt_queue<'a>(
    service: &UpstreamService,
    ctx: &ProviderContext<'a>,
    provider_ids: &[&str],
    slot: &mut Option<InFlightGuard>,
    connections: &mut ConnectionGuard,
) -> Result<ForwardOutcome, GatewayError> {
    if let Some(mut gate_ctx) = ctx.telemetry.gate_ctx() {
        match crate::server::core::content_gate::evaluate_route_hard_block(
            &mut gate_ctx,
            ctx.body,
            provider_ids,
        ) {
            crate::server::core::content_gate::RouteHardAction::Block(err) => {
                return Err(err);
            }
            crate::server::core::content_gate::RouteHardAction::Canary => {
                ctx.telemetry.set_gate_ctx(gate_ctx);
            }
            crate::server::core::content_gate::RouteHardAction::Pass => {}
        }
    }
    let result = attempt_queue_inner(service, ctx, provider_ids, slot, connections).await;
    gate_settle(ctx, &result);
    result
}

/// 账号队列循环：选定账号并分发到自定义 / 有状态 / 无状态执行路径。
async fn attempt_queue_inner<'a>(
    service: &UpstreamService,
    ctx: &ProviderContext<'a>,
    provider_ids: &[&str],
    slot: &mut Option<InFlightGuard>,
    connections: &mut ConnectionGuard,
) -> Result<ForwardOutcome, GatewayError> {
    let model = model_of(ctx.body);
    let model_label = if model.is_empty() {
        "(默认)".to_string()
    } else {
        model.clone()
    };
    let cooldown_model = model.clone();
    let cooldown_keys = rotate::CooldownKeys::with_overrides(
        &cooldown_model,
        ctx.routing.channel_upstream_overrides(),
    );
    let raw_conv_key = super::route_state::RouteState::conversation_key(ctx.client_headers, ctx.body);
    let conv_key = if raw_conv_key.is_empty() {
        raw_conv_key
    } else if let Some(pool) = ctx.routing.account_pool.as_deref() {
        format!("pool:{pool}\0{raw_conv_key}")
    } else {
        raw_conv_key
    };
    let sticky_generation = service.route.sticky_generation();
    let sticky_source = super::route_state::RouteState::conversation_source(ctx.client_headers, ctx.body);
    let sticky_ttl_ms = ctx.routing.settings.sticky.ttl_ms().unwrap_or(0);
    let settle_ctx = std::sync::Arc::new(super::scheduler_bridge::SchedulerSettleContext {
        scheduler: service.scheduler.clone(),
        request_model: model.clone(),
        sticky_key: conv_key.clone(),
        sticky_ttl_ms,
        request_body_bytes: ctx.routing.request_body_bytes,
        skip_sticky_bind: std::sync::atomic::AtomicBool::new(false),
    });
    ctx.telemetry.set_scheduler_settle(settle_ctx.clone());
    if !conv_key.is_empty() {
        let mut decision = json!({
            "sessionId": super::route_sticky::entry_id(&conv_key, &model),
            "sessionSource": sticky_source,
            "strategy": ctx.routing.settings.strategy.as_str(),
            "sticky": ctx.routing.settings.sticky.as_str(),
            "scope": ctx.routing.scope,
            "configSnapshot": ctx.routing.json(),
        });
        if ctx.routing.settings.sticky.ttl_ms().is_some() {
            decision["stickyId"] = decision["sessionId"].clone();
        }
        if let Some(group) = &ctx.routing.group {
            decision["blocked"] = json!(ctx.routing.group_projection.blocked.iter().take(12).collect::<Vec<_>>());
            decision["blockedTotal"] = ctx.routing.group_projection.blocked.len().into();
            decision["groupId"] = group.id.clone().into();
        }
        ctx.telemetry.set_route_decision(decision);
    }

    let budget = RetryBudget::from_snapshot(ctx.error_policy.clone());
    let switch_total = ctx.error_policy.settings.switches as usize;
    let mut decision = ctx.telemetry.route_decision().unwrap_or_else(|| json!({}));
    decision["errorPolicyConfig"] = json!({
        "revision": config::error_policy::revision(&ctx.error_policy),
        "resends": budget.total,
        "switches": switch_total,
        "waitBudgetSeconds": ctx.error_policy.settings.wait_budget_seconds,
    });
    ctx.telemetry.set_route_decision(decision);

    let mut state = QueueState {
        model,
        model_label,
        conv_key,
        sticky_generation,
        sticky_source,
        sticky_ttl_ms,
        degraded: crate::server::core::degrade::active(),
        conversation_ids: None,
        tried_ids: Vec::new(),
        budget,
        switches_left: switch_total,
        switch_total,
        send_cache: HashMap::new(),
        last_error: None,
        content_fallback_provider: None,
        content_fallback_used: false,
        preroute_excluded_provider: None,
    };

    // 内容门灰区预路由（2026-12-15 三档）：判定灰区且开关开启时，
    // 跳过华为腿直送救援（救援成功不写粘性；救援不可用/失败时不伪造 81011，
    // 除救援腿自身明确返回内容审核外，一律 fail-open 回落常规路由）。
    if let Some(gate_ctx) = ctx.telemetry.gate_ctx() {
        if gate_ctx.grey_route
            && ctx.pinned_account.is_none()
            && ctx.images.is_none()
            && !ctx.telemetry.response_started()
        {
            if let Some(rescue_prov) =
                super::content_block_cache::select_preroute_provider(provider_ids)
            {
                state.content_fallback_used = true;
                state.content_fallback_provider = Some(rescue_prov.to_string());
                ctx.telemetry.mark_gate_preroute();
                ctx.telemetry.note_attempt_notice(&format!(
                    "内容门灰区预路由，跳过华为腿直送兜底渠道 {rescue_prov}"
                ));
            }
        }
    }

    let mut effective_providers: Vec<&str> = provider_ids.to_vec();
    let mut effective_routing = ctx.routing.clone();
    let mut last_provider: Option<String> = None;

    'accounts: for _ in 0..=MAX_ROUTE_ATTEMPTS {
        if ctx.telemetry.replay_guard().blocked() {
            return Err(state
                .last_error
                .unwrap_or_else(super::replay_guard::blocked_error));
        }
        if ctx.telemetry.is_cancelled() {
            return Err(cancellation::cancelled_error());
        }
        if let Some(excl) = state.preroute_excluded_provider.take() {
            effective_providers.retain(|p| !p.eq_ignore_ascii_case(&excl));
        }
        if !state.tried_ids.is_empty()
            && (ctx.telemetry.payload_size_fallback()
                || state.last_error.as_ref().is_some_and(|err| {
                    super::error_policy::is_gateway_payload_too_large(
                        last_provider.as_deref().unwrap_or(""),
                        err,
                    )
                }))
        {
            effective_routing.payload_size_fallback = true;
            if let Some(failed_prov) = last_provider.as_deref().filter(|_| {
                state.last_error.as_ref().is_some_and(|err| {
                    super::error_policy::is_gateway_payload_too_large(
                        last_provider.as_deref().unwrap_or(""),
                        err,
                    )
                })
            }) {
                effective_providers.retain(|p| !p.eq_ignore_ascii_case(failed_prov));
            }
            if effective_providers.is_empty() {
                if let Some(prev) = state.last_error.take() {
                    return Err(prev);
                }
            }
        }
        let select_providers = select_attempt_providers(
            &effective_providers,
            state.content_fallback_provider.as_deref(),
        );
        if select_providers.is_empty() {
            if let Some(failed_prov) = state.content_fallback_provider.take() {
                if ctx.telemetry.gate_preroute() {
                    super::content_block_cache::record_preroute_failed();
                    if fail_open_preroute_providers(
                        &mut effective_providers,
                        &failed_prov,
                        ctx.telemetry.response_started(),
                    ) {
                        ctx.telemetry.note_attempt_notice(
                            "内容门灰区预路由兜底渠道不可用，已自动回落常规路由",
                        );
                        continue 'accounts;
                    }
                } else {
                    super::content_block_cache::record_fallback_failed();
                }
            }
            if let Some(prev) = state.last_error.take() {
                return Err(prev);
            }
            return Err(GatewayError::with_status(503, "当前没有可用的上游账号"));
        }
        let mut target = match super::account_admission::select(
            service,
            &select_providers,
            &cooldown_keys,
            &state.tried_ids,
            ctx.pinned_account,
            &state.conv_key,
            &effective_routing,
            connections,
            ctx.telemetry,
        )
        .await
        {
            Ok(target) => target,
            Err(err) => {
                if let Some(failed_prov) = state.content_fallback_provider.take() {
                    if ctx.telemetry.gate_preroute() {
                        super::content_block_cache::record_preroute_failed();
                        if fail_open_preroute_providers(
                            &mut effective_providers,
                            &failed_prov,
                            ctx.telemetry.response_started(),
                        ) {
                            ctx.telemetry.note_attempt_notice(
                                "内容门灰区预路由兜底渠道暂忙，已自动回落常规路由",
                            );
                            continue 'accounts;
                        }
                        return Err(err);
                    } else {
                        super::content_block_cache::record_fallback_failed();
                        if let Some(prev) = state.last_error.take() {
                            return Err(prev);
                        }
                    }
                }
                if let Some(prev) = state.last_error.take() {
                    if prev.code.as_deref() == Some("ttft_deadline_exceeded")
                        || is_plugin_unavailable_error(&prev)
                        || prev.status_code == 413
                        || matches!(
                            prev.code.as_deref(),
                            Some("payload_too_large" | "request_too_large" | "plugin_request_too_large")
                        )
                    {
                        return Err(prev);
                    }
                }
                return Err(err);
            }
        };
        last_provider = Some(target.provider.clone());
        if matches!(target.provider.as_str(), "officeace" | "codearts") {
            ctx.telemetry.mark_gate_huawei_attempt();
        } else if target.provider.eq_ignore_ascii_case("loomy") {
            ctx.telemetry.mark_gate_loomy_attempt();
        }
        settle_ctx.skip_sticky_bind.store(
            target.pool_overflow || state.content_fallback_provider.is_some(),
            std::sync::atomic::Ordering::Release,
        );
        if target.pool_overflow {
            ctx.telemetry.note_attempt_notice(
                "高优子池暂满或无空闲账号，本次溢出至标准池承接（不写粘性绑定，下轮自动回归主池）",
            );
        }
        ctx.telemetry.set_attempt_deadline_ms(target.attempt_deadline_ms);
        if let Some(override_proxy) = ctx.proxy_override {
            target.proxy = override_proxy.clone();
            target.proxy_notice = None;
        } else if target.proxy_notice.is_some() {
            return Err(GatewayError::with_status(
                400,
                "指定账号的代理不可用；未回退直连、系统代理或其他账号",
            )
            .with_code("account_proxy_unavailable"));
        }
        let direct = match ctx.proxy_override {
            Some(proxy) => proxy.is_none(),
            None => target
                .account
                .as_ref()
                .and_then(|account| account.pointer("/proxy/source"))
                .and_then(Value::as_str)
                == Some("direct"),
        };
        crate::server::core::plugin_host::account_egress::select(
            &target.provider,
            target.account_id.as_deref().unwrap_or(""),
            target.proxy.as_ref(),
            direct,
        );
        if let Some(mut decision) = target.decision.clone() {
            decision["sessionSource"] = Value::String(state.sticky_source.to_string());
            ctx.telemetry.set_route_decision(decision);
        }
        if let Some(model) = &ctx.direct_model {
            if let Some(account) = target.account.as_mut() {
                account["routingModel"] = model.clone().into();
            }
        }
        if let Some(outcome) =
            super::vision_compat::before_target(service, ctx, &target, slot, connections).await?
        {
            return Ok(outcome);
        }
        if ctx.telemetry.replay_guard().blocked() {
            return Err(state
                .last_error
                .unwrap_or_else(super::replay_guard::blocked_error));
        }
        let attempt_key = target.attempt_key().unwrap_or_default();
        let selected_model = target
            .account
            .as_ref()
            .and_then(crate::server::core::routing_groups::candidate_model)
            .map(str::to_string)
            .unwrap_or_else(|| state.model.clone());
        state.budget.model = selected_model.clone();

        if custom_providers::is_custom_provider_id(&target.provider) {
            match custom::run_custom_attempt(
                service,
                ctx,
                &mut state,
                &effective_providers,
                &cooldown_keys,
                target,
                &attempt_key,
                slot,
                connections,
            )
            .await?
            {
                Some(outcome) => return Ok(outcome),
                None => continue 'accounts,
            }
        }

        let ready = crate::server::core::providers::adapter::adapter_by_id_ready(&target.provider);
        let adapter_handle = if let Some(token) = ctx.telemetry.cancel_token() {
            tokio::select! {
                biased;
                _ = token.cancelled() => return Err(cancellation::cancelled_error()),
                result = ready => result?,
            }
        } else {
            ready.await?
        }
        .ok_or_else(|| {
            GatewayError::with_status(
                503,
                format!("账号所属提供商「{}」未知，无法转发", target.provider),
            )
        })?;
        if ctx.telemetry.replay_guard().blocked() {
            return Err(state
                .last_error
                .unwrap_or_else(super::replay_guard::blocked_error));
        }
        let provider_id = adapter_handle.provider_id();
        if target.proxy.is_none() && !direct && !adapter_handle.system_proxy_when_unset() {
            crate::server::core::plugin_host::account_egress::select(
                provider_id,
                target.account_id.as_deref().unwrap_or(""),
                None,
                true,
            );
        }
        let subscription_native = ctx.native.filter(|native| {
            ctx.images.is_none()
                && crate::server::core::providers::subscriptions::native_protocol(provider_id)
                    == Some(native.protocol)
        });

        if adapter_handle.forwards_response() && ctx.images.is_none()
            || adapter_handle.forwards_images() && ctx.images.is_some()
        {
            match stateful::run_stateful_attempt(
                service,
                ctx,
                &mut state,
                &effective_providers,
                &cooldown_keys,
                adapter_handle,
                provider_id,
                target,
                &attempt_key,
                slot,
                connections,
            )
            .await?
            {
                Some(outcome) => return Ok(outcome),
                None => continue 'accounts,
            }
        }

        match stateless::run_stateless_attempt(
            service,
            ctx,
            &mut state,
            &effective_providers,
            &cooldown_keys,
            adapter_handle,
            provider_id,
            subscription_native,
            target,
            &attempt_key,
            &selected_model,
        )
        .await?
        {
            stateless::StatelessOutcome::SwitchAccount => continue 'accounts,
            stateless::StatelessOutcome::Ready(ready) => {
                match response::deliver_response(
                    service,
                    ctx,
                    &mut state,
                    &cooldown_keys,
                    &effective_providers,
                    ready,
                    slot,
                    connections,
                )
                .await?
                {
                    Some(outcome) => return Ok(outcome),
                    None => continue 'accounts,
                }
            }
        }
    }
    Err(GatewayError::with_status(500, "上游转发重试次数超限"))
}

/// 请求成功后的限额标记清理（含「已恢复可用」事件）。
pub(super) async fn cap_cleared(
    service: &UpstreamService,
    target: &RouteTarget,
    model: &str,
    model_label: &str,
    session: &Value,
    provider_id: &str,
) {
    let Some(account_id) = target.account_id.as_deref() else {
        return;
    };
    if !service
        .store
        .needs_cooldown_clear_on_success(account_id, provider_id, model)
    {
        return;
    }
    let store = service.store.clone();
    let id = account_id.to_string();
    let wire_model = model.to_string();
    let cleared = crate::server::core::blocking::run(move || {
        let cooldown = store.clear_policy_cooldown(&id, &wire_model);
        let model_limit = store.clear_rate_limit(&id, &wire_model);
        (cooldown, model_limit)
    })
    .await;
    let Ok((cooldown, model_limit)) = cleared else {
        return;
    };
    let label = account_label(target.account.as_ref(), account_id, session);
    for message in recovered_event_messages(cooldown, model_limit, &label, model_label, provider_id) {
        rotate::report_limit_event(
            "info",
            &message,
            None,
            Some(&label),
            model,
            None,
            0,
            0,
            None,
            provider_id,
        );
    }
}

/// 请求成功后要上报的恢复事件文案：清掉几样就报几条。
///
/// 共享冷却挡的是这一家的全部账号，解除它不是「这个账号恢复了」；整家的条目
/// （`@provider`）说的是「对全部模型的那一条」——按模型的共享条目或账号级冷却
/// 可能还在，不说全部模型都可用。
pub(super) fn recovered_event_messages(
    cleared: ClearedCooldown,
    model_limit: bool,
    label: &str,
    model_label: &str,
    provider: &str,
) -> Vec<String> {
    let mut messages = Vec::new();
    if cleared.account || model_limit {
        messages.push(format!("账号「{label}」对模型 {model_label} 已恢复可用"));
    }
    let provider = crate::server::core::providers::label_of(provider);
    if cleared.provider {
        messages.push(format!(
            "提供商「{provider}」对全部模型的共享冷却已解除（账号「{label}」请求成功）"
        ));
    }
    if cleared.model {
        messages.push(format!(
            "提供商「{provider}」对模型 {model_label} 的共享冷却已解除（账号「{label}」请求成功）"
        ));
    }
    messages
}

/// 上游请求体里的模型名（缺失/非字符串给空串，与改造前一致）
pub(super) fn model_of(body: &Value) -> String {
    body.get("model")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()
}

/// 限额事件的模型文案：以**上游真名**为主读数。
pub(super) fn limit_model_label(requested: &str, wire: &str) -> String {
    let requested = requested.trim();
    let wire = wire.trim();
    if wire.is_empty() {
        return if requested.is_empty() {
            "(默认)".to_string()
        } else {
            requested.to_string()
        };
    }
    if requested.is_empty() || requested.eq_ignore_ascii_case(wire) {
        return wire.to_string();
    }
    format!("{requested} → {wire}")
}

#[cfg(test)]
mod key_scope_channel_rule_tests {
    use super::resolve_channel_rule_with_key_scope;
    use crate::server::core::key_scope::KeyScope;

    #[test]
    fn scoped_key_keeps_channel_rule_overlap() {
        let scope = KeyScope::provider_only("custom-budget");
        let (resolved, bypassed) = resolve_channel_rule_with_key_scope(
            vec!["custom-official".into(), "custom-budget".into()],
            vec!["custom-official".into(), "custom-budget".into()],
            Some(&scope),
            |v| v,
        );
        assert!(!bypassed);
        assert_eq!(resolved, vec!["custom-budget"]);
    }

    #[test]
    fn scoped_key_bypasses_disjoint_channel_rule_when_provider_supports_model() {
        let scope = KeyScope::provider_only("custom-budget");
        let (resolved, bypassed) = resolve_channel_rule_with_key_scope(
            vec!["custom-official".into()],
            vec!["custom-official".into(), "custom-budget".into()],
            Some(&scope),
            |v| v,
        );
        assert!(bypassed);
        assert_eq!(resolved, vec!["custom-budget"]);
    }

    #[test]
    fn unscoped_key_preserves_channel_rule_candidates() {
        let (resolved, bypassed) = resolve_channel_rule_with_key_scope(
            vec!["custom-official".into()],
            vec!["custom-official".into(), "custom-budget".into()],
            None,
            |v| v,
        );
        assert!(!bypassed);
        assert_eq!(resolved, vec!["custom-official"]);
    }
}
