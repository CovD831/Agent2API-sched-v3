//! GET/PUT /api/routing + GET /api/routing/queue —— 账号路由的设置与**队列可见化**。
//!
//! ── /api/routing（与 /api/timeouts 同一模式）─────────────────
//! 独立端点、允许部分字段、返回生效后的全量值、无副作用（不重启进程）。
//! 保存后对下一个请求立即生效（转发层逐请求读 `config::routing_settings()`
//! 内存快照，不读盘）。
//!
//! ── /api/routing/queue（队列可见化，账号页面板的数据源）────────
//! 回答「按当前策略，这个模型的候选账号会怎么排、谁被跳过、为什么」。
//! **排序实现与转发选路是同一个函数**（`routing::plan_route`）—— 转发那次
//! 怎么排，这里就怎么画；两处若各写一份，界面标的顺序迟早和实际转发分叉
//! （这正是「候选队列可见化」要消灭的那类问题）。
//!
//! 与 `/api/session` 的 `routedAccountId` 的关系：那个字段只回答「队首是谁」
//! （★ 的数据源，保持不变），本端点给的是**整张清单 + 原因句** —— 面板要
//! 展示每一位，顺带把被跳过者也摆出来（禁用 / 冷却 / 并发满 / 限制器 /
//! 无凭证各有各的原因，用户不用再猜）。
//!
//! `model` 查询参数可省：省略（或空）时按「不限模型」的全局队列展开
//! （不收窄到「提供该模型的家」）—— 面板在没有模型上下文时也有得画。

use std::collections::{HashMap, HashSet};

use axum::body::Bytes;
use axum::extract::{Query, State};
use axum::response::Response;
use serde_json::{json, Value};

use crate::server::config::{self, RoutingPatch, RoutingSettings};
use crate::server::core::providers::router;
use crate::server::core::routing;
use crate::server::errors;
use crate::server::http::{ok_json, parse_body};
use crate::server::ServerState;

/// GET /api/routing
pub async fn get_routing(State(_state): State<ServerState>) -> Response {
    ok_json(routing_json(config::routing_settings()))
}

/// GET /api/routing/scheduler —— 独立调度池宏观波段、健康态、浪涌与 Gini 负载均衡实时探针
pub async fn get_scheduler_probe(State(state): State<ServerState>) -> Response {
    let now = crate::server::logging::now_ms();
    let mut probe = state.upstream().scheduler_probe(now);
    if let Some(obj) = probe.as_object_mut() {
        obj.insert(
            "lifecycle".to_string(),
            json!({
                "draining": crate::server::standby::is_draining(),
                "bgDelayActive": crate::server::standby::bg_delay_active(),
                "bgDelayRemainingSecs": crate::server::standby::bg_delay_remaining_secs(),
            }),
        );
    }
    ok_json(probe)
}

/// POST /api/routing/drain —— 蓝绿平滑切换控制面（排空旧槽后台写者 / 放行新槽后台延迟）
pub async fn post_routing_drain(State(state): State<ServerState>, body: Bytes) -> Response {
    let payload = if body.is_empty() {
        json!({})
    } else {
        match parse_body(&body) {
            Ok(value) => value,
            Err(error) => return errors::management_error(400, error.message),
        }
    };
    let Some(object) = payload.as_object() else {
        return errors::management_error(400, "请求体必须是 JSON 对象");
    };
    if let Some(draining_val) = object.get("draining") {
        let Some(draining) = draining_val.as_bool() else {
            return errors::management_error(400, "draining 必须是布尔值");
        };
        let prev = crate::server::standby::set_draining(draining);
        if draining {
            crate::server::core::auto_checkin::stop_global();
            if !prev {
                crate::server::logging::console_line(
                    "[BlueGreen]",
                    "🚰 实例进入排空模式：已暂停新启后台写者，在途 /v1 请求继续自然完成",
                );
            }
        } else if prev {
            if state
                .auto_checkin()
                .state()
                .get("enabled")
                .and_then(Value::as_bool)
                .unwrap_or(false)
                && !crate::server::standby::enabled()
                && !crate::server::standby::bg_delay_active()
            {
                state.auto_checkin().start();
            }
            crate::server::logging::console_line(
                "[BlueGreen]",
                "🔄 实例退出排空模式：后台循环恢复正常轮询",
            );
        }
    }
    if let Some(release_val) = object.get("releaseBgDelay") {
        let Some(release) = release_val.as_bool() else {
            return errors::management_error(400, "releaseBgDelay 必须是布尔值");
        };
        if release && crate::server::standby::release_bg_delay() {
            crate::server::logging::console_line(
                "[BlueGreen]",
                "🚀 收到后台延迟放行信号：立即唤醒延迟的后台写者",
            );
        }
    }
    let now = crate::server::logging::now_ms();
    let total_inflight = state
        .upstream()
        .scheduler_probe(now)
        .get("total_inflight")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    ok_json(json!({
        "draining": crate::server::standby::is_draining(),
        "bgDelayActive": crate::server::standby::bg_delay_active(),
        "bgDelayRemainingSecs": crate::server::standby::bg_delay_remaining_secs(),
        "totalInflight": total_inflight,
    }))
}

/// PUT /api/routing —— body 各键全部可选（不给 = 不动）
pub async fn put_routing(State(_state): State<ServerState>, body: Bytes) -> Response {
    let payload = match parse_body(&body) {
        Ok(value) => value,
        Err(error) => return errors::management_error(400, error.message),
    };
    let Some(object) = payload.as_object() else {
        return errors::management_error(400, "请求体必须是 JSON 对象");
    };
    let mut patch = RoutingPatch::default();
    if let Some(value) = object.get(config::KEY_ROUTING_STRATEGY) {
        let Some(text) = value.as_str() else {
            return errors::management_error(400, "strategy 必须是字符串");
        };
        let known = [
            config::ROUTING_STRATEGY_ORDER,
            config::ROUTING_STRATEGY_ROTATE,
            config::ROUTING_STRATEGY_PROVIDER,
        ];
        if !known.contains(&text) {
            return errors::management_error(
                400,
                format!("未知的路由策略「{text}」（只支持 {}）", known.join(" / ")),
            );
        }
        patch.strategy = Some(config::RouteStrategy::from_id(text));
    }
    if let Some(value) = object.get(config::KEY_ROUTING_STICKY) {
        let Some(text) = value.as_str() else {
            return errors::management_error(400, "sticky 必须是字符串");
        };
        let known = [
            config::STICKY_AUTO,
            config::STICKY_SESSION,
            config::STICKY_TURN,
            config::STICKY_OFF,
        ];
        if !known.contains(&text) {
            return errors::management_error(
                400,
                format!("未知的会话粘性档位「{text}」（只支持 {}）", known.join(" / ")),
            );
        }
        patch.sticky = Some(config::StickyMode::from_id(text));
    }
    let bool_field = |key: &str| -> Result<Option<bool>, Response> {
        match object.get(key) {
            None => Ok(None),
            Some(Value::Bool(value)) => Ok(Some(*value)),
            Some(_) => Err(errors::management_error(400, format!("{key} 必须是布尔值"))),
        }
    };
    let failover_backoff = match bool_field(config::KEY_ROUTING_FAILOVER_BACKOFF) {
        Ok(value) => value,
        Err(response) => return response,
    };
    let sink = match bool_field(config::KEY_ROUTING_SINK) {
        Ok(value) => value,
        Err(response) => return response,
    };
    let breaker_enabled = match bool_field(config::KEY_ROUTING_BREAKER_ENABLED) {
        Ok(value) => value,
        Err(response) => return response,
    };
    patch.failover_backoff = failover_backoff;
    patch.sink = sink;
    patch.breaker_enabled = breaker_enabled;
    let int_field = |key: &str, min: i64, max: i64| -> Result<Option<i64>, Response> {
        match object.get(key) {
            None => Ok(None),
            Some(value) => match value.as_i64() {
                Some(count) if (min..=max).contains(&count) => Ok(Some(count)),
                _ => Err(errors::management_error(
                    400,
                    format!("{key} 必须是 {min}~{max} 的整数"),
                )),
            },
        }
    };
    patch.breaker_threshold = match int_field(
        config::KEY_ROUTING_BREAKER_THRESHOLD,
        config::ROUTING_BREAKER_MIN_THRESHOLD,
        config::ROUTING_BREAKER_MAX_THRESHOLD,
    ) {
        Ok(value) => value,
        Err(response) => return response,
    };
    patch.breaker_timeout_seconds = match int_field(
        config::KEY_ROUTING_BREAKER_TIMEOUT,
        config::ROUTING_BREAKER_MIN_TIMEOUT,
        config::ROUTING_BREAKER_MAX_TIMEOUT,
    ) {
        Ok(value) => value,
        Err(response) => return response,
    };
    patch.breaker_success_threshold = match int_field(
        config::KEY_ROUTING_BREAKER_SUCCESS,
        config::ROUTING_BREAKER_MIN_SUCCESS,
        config::ROUTING_BREAKER_MAX_SUCCESS,
    ) {
        Ok(value) => value,
        Err(response) => return response,
    };
    let previous_sticky = config::routing_settings().sticky;
    if !config::set_routing(patch) {
        return errors::management_error(500, "路由设置落盘失败");
    }
    if previous_sticky != config::routing_settings().sticky {
        _state.upstream().clear_route_sticky(None, None);
    }
    ok_json(routing_json(config::routing_settings()))
}

pub(crate) fn routing_json(settings: RoutingSettings) -> Value {
    json!({
        config::KEY_ROUTING_STRATEGY: settings.strategy.as_str(),
        config::KEY_ROUTING_STICKY: settings.sticky.as_str(),
        config::KEY_ROUTING_FAILOVER_BACKOFF: settings.failover_backoff,
        config::KEY_ROUTING_SINK: settings.sink,
        config::KEY_ROUTING_BREAKER_ENABLED: settings.breaker_enabled,
        config::KEY_ROUTING_BREAKER_THRESHOLD: settings.breaker_threshold,
        config::KEY_ROUTING_BREAKER_TIMEOUT: settings.breaker_timeout_seconds,
        config::KEY_ROUTING_BREAKER_SUCCESS: settings.breaker_success_threshold,
    })
}

/// GET /api/routing/queue?model=
pub async fn get_routing_queue(
    State(state): State<ServerState>,
    Query(params): Query<std::collections::HashMap<String, String>>,
) -> Response {
    let model = params
        .get("model")
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    ok_json(queue_json(&state, model))
}

pub(crate) fn queue_json(state: &ServerState, model: Option<String>) -> Value {
    let accounts = routing::accounts_of(&state.store().list_visible_accounts());
    queue_for_accounts(state, model, &accounts)
}

pub(crate) fn queue_for_accounts(state: &ServerState, model: Option<String>, accounts: &[Value]) -> Value {
    if let Some(group) = model.as_deref().and_then(|model| config::routing_profiles().group_for_model(model).cloned()) {
        return super::routing_groups::group_queue(state, group);
    }
    let now = crate::server::logging::now_ms();
    let matched_channel_rule = model
        .as_deref()
        .and_then(|m| state.governance().match_channel_route(m, now));
    // 候选收窄：点名了模型 → 若命中渠道路由规则则按规则展开（允许显式 upstreamModel 跨目录），
    // 否则只留「清单里有它的家」（与转发同一张家清单，`route_for_forward`）；没点名 → 全部账号。
    let catalog_providers: Vec<String> = match &model {
        Some(model) => router::route_for_forward(model),
        None => Vec::new(),
    };
    let providers: Vec<String> = if let Some(rule) = matched_channel_rule.as_ref() {
        let mut out = Vec::with_capacity(rule.channels.len());
        for ch in &rule.channels {
            let eligible = if ch.upstream_model.is_some() {
                crate::server::core::account_store::store_view::account_visible(&ch.provider)
                    && crate::server::core::custom_providers::get(&ch.provider).map_or_else(
                        || crate::server::core::providers::adapter::adapter_by_id(&ch.provider).is_some(),
                        |owner| owner.get("enabled") != Some(&Value::Bool(false)),
                    )
            } else {
                catalog_providers
                    .iter()
                    .any(|p| p.eq_ignore_ascii_case(&ch.provider))
            };
            if eligible && !out.iter().any(|p: &String| p.eq_ignore_ascii_case(&ch.provider)) {
                out.push(ch.provider.clone());
            }
        }
        out
    } else {
        catalog_providers
    };
    let scoped: Vec<Value> = if let Some(rule) = matched_channel_rule.as_ref() {
        let channel_rank: HashMap<&str, (i32, usize)> = rule
            .channels
            .iter()
            .enumerate()
            .map(|(idx, ch)| (ch.provider.as_str(), (ch.priority, idx)))
            .collect();
        let mut filtered: Vec<Value> = accounts
            .iter()
            .filter(|account| {
                providers
                    .iter()
                    .any(|p| p.eq_ignore_ascii_case(routing::provider_of(account)))
            })
            .cloned()
            .collect();
        filtered.sort_by_key(|account| {
            let prov = routing::provider_of(account);
            let (tier, ch_idx) = channel_rank
                .get(prov)
                .copied()
                .unwrap_or((i32::MAX, usize::MAX));
            let prio = account
                .get("priority")
                .and_then(Value::as_i64)
                .unwrap_or(i64::MAX);
            let added = account
                .get("addedAt")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            (tier, ch_idx, prio, added)
        });
        for (index, account) in filtered.iter_mut().enumerate() {
            if let Some(object) = account.as_object_mut() {
                object.insert("routingPriority".to_string(), Value::from(index));
            }
        }
        filtered
    } else {
        let base: Vec<Value> = match model.as_deref() {
            Some(_) => accounts
                .iter()
                .filter(|account| providers.contains(&routing::provider_of(account).to_string()))
                .cloned()
                .collect(),
            None => accounts.to_vec(),
        };
        crate::server::core::routing_scope::apply_accounts(&base, model.as_deref().unwrap_or(""))
    };
    let routable: Vec<Value> = scoped.iter()
        .filter(|account| !crate::server::core::providers::readiness::gated(routing::provider_of(account)))
        .cloned().collect();
    let scoped = if routable.is_empty() { scoped } else { routable };
    let counts: HashMap<String, usize> = state
        .upstream()
        .connections()
        .snapshot()
        .into_iter()
        .collect();
    let keys = routing::CooldownKeys::with_overrides(
        model.as_deref().unwrap_or(""),
        matched_channel_rule
            .as_ref()
            .map(crate::server::core::governance::channel_routing::MatchedChannelRule::upstream_models_map)
            .unwrap_or_default(),
    );
    // 限制器软跳过与转发的选路同一判据（被拦的账号在面板上也是「跳过」，
    // 原因写明是限制器而不是限流 —— 两回事）
    let facts = crate::server::core::limiter::sources::facts();
    let limiter_counts = crate::server::core::limiter::counter::facts();
    let limiter_blocked: HashSet<String> = scoped
        .iter()
        .filter(|account| crate::server::core::limiter::evaluate::blocked(
            account, &keys.for_account(account), &facts, &limiter_counts, now,
        ))
        .filter_map(|account| routing::account_id(account).map(str::to_string))
        .collect();
    let settings = config::routing_settings_for_model(model.as_deref().unwrap_or(""));
    // 面板只**看**当前状态，不做粘性查找、不前进轮转游标 —— 预演不该刷新
    // 任何会话的计时，也不该消耗下一次轮转。家内轮询的各家游标同理，所以
    // 两种轮转策略都传 `None`：面板看到的是「各家都从第 0 位起」的静态序。
    let (sunk, resting, open) = state.upstream().route_queue_facts(now);
    // 模块 3 的两份事实与转发选路同一口径现算：面板画的顺序必须
    // 与转发实际走的顺序一致（plan_route 是两条路共用的唯一实现）
    let gov = state.governance();
    let rate_capped = gov.rate_capped_ids(&scoped, now);
    let daily_capped = gov.capped_attempt_keys(&scoped, now);
    let urgency = gov.urgency_map(&scoped, now);
    let meta = routing::PlanMeta {
        strategy: settings.strategy,
        sunk: &sunk,
        resting: &resting,
        open: &open,
        limiter_blocked: &limiter_blocked,
        rate_capped: &rate_capped,
        daily_capped: &daily_capped,
        urgency: &urgency,
        cursor: None,
        provider_cursors: None,
        sticky_account: None,
    };
    let plan = routing::plan_route(&scoped, &keys, &counts, &[], now, &meta);
    let entry_json = |entry: &routing::PlanEntry| {
        json!({
            "id": entry.id,
            "name": entry.name,
            "provider": entry.provider,
            "providerLabel": crate::server::core::providers::label_of(&entry.provider),
            "state": entry.state,
            "reason": entry.reason,
            "resetAt": if entry.reset_at > 0 { Value::from(entry.reset_at) } else { Value::Null },
            "priority": entry.account.get("priority").cloned().unwrap_or(Value::Null),
        })
    };
    json!({
        "strategy": settings.strategy.as_str(),
        "sticky": settings.sticky.as_str(),
        "model": model.clone().map(Value::String).unwrap_or(Value::Null),
        "modelKnown": model.as_ref().map(|_| !providers.is_empty()),
        "lastRequestModel": config::last_request_model_live(),
        "channelRouting": matched_channel_rule,
        "pickedId": plan.ordered.first().map(|entry| entry.id.clone()).unwrap_or_default(),
        "ordered": plan.ordered.iter().map(entry_json).collect::<Vec<_>>(),
        "blocked": plan.blocked.iter().map(entry_json).collect::<Vec<_>>(),
    })
}
