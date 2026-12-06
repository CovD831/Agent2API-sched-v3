//! GET/PUT /api/routing/channels + GET /api/routing/channels/resolve
//!
//! Management API for rule-based multi-channel routing (`kv.channelRouting`):
//! - `GET /api/routing/channels`: reads normalized config, revision, and available providers.
//! - `PUT /api/routing/channels`: validates, persists to SQLite `kv`, immediately refreshes hot
//!   cache, resets Smooth-WRR cursors, and clears stale sticky bindings for affected models.
//! - `GET /api/routing/channels/resolve?model=<m>`: read-only dry-run explaining which rule (or
//!   model profile / global fallback) handles `<m>`, effective provider tiers/weights, upstream
//!   model overrides, and live `ChannelHealth` status.

use std::collections::{HashMap, HashSet};

use axum::body::Bytes;
use axum::extract::{Query, State};
use axum::response::Response;
use serde_json::{json, Value};

use crate::server::core::governance::channel_routing::{
    self, ChannelRoutingConfig, MatchType, MatchedChannelRule,
};
use crate::server::core::{providers, routing, routing_scope};
use crate::server::http::{ok_json, parse_body};
use crate::server::{config, errors, logging, ServerState};

fn available_provider_rows(state: &ServerState) -> Vec<Value> {
    let snapshot = state.store().routing_snapshot();
    let accounts: Vec<Value> = snapshot
        .accounts
        .iter()
        .filter(|acc| {
            crate::server::core::account_store::store_view::account_visible(routing::provider_of(
                acc,
            ))
        })
        .map(|acc| acc.as_ref().clone())
        .collect();
    routing_scope::available_providers(&accounts)
        .into_iter()
        .map(|id| {
            let count = snapshot.by_provider.get(&id).map_or(0, Vec::len);
            json!({
                "id": id,
                "label": providers::label_of(&id),
                "accountCount": count,
                "custom": crate::server::core::custom_providers::is_custom_provider_id(&id),
            })
        })
        .collect()
}

fn provider_is_active(provider: &str) -> bool {
    crate::server::core::account_store::store_view::account_visible(provider)
        && crate::server::core::custom_providers::get(provider).map_or_else(
            || providers::adapter::adapter_by_id(provider).is_some(),
            |owner| owner.get("enabled") != Some(&Value::Bool(false)),
        )
}

/// GET /api/routing/channels
pub async fn get_channels(State(state): State<ServerState>) -> Response {
    let state_copy = state.clone();
    match tokio::task::spawn_blocking(move || {
        let now = logging::now_ms();
        let mut body = state_copy.governance().channel_routing.probe_json(now);
        if let Some(obj) = body.as_object_mut() {
            obj.insert(
                "availableProviders".to_string(),
                Value::Array(available_provider_rows(&state_copy)),
            );
        }
        body
    })
    .await
    {
        Ok(value) => ok_json(value),
        Err(error) => errors::management_error(500, format!("读取渠道路由配置失败: {error}")),
    }
}

/// PUT /api/routing/channels
pub async fn put_channels(State(state): State<ServerState>, body: Bytes) -> Response {
    let payload = match parse_body(&body) {
        Ok(value) => value,
        Err(error) => return errors::management_error(400, error.message),
    };
    match tokio::task::spawn_blocking(move || put_channels_blocking(state, payload)).await {
        Ok(resp) => resp,
        Err(error) => errors::management_error(500, format!("保存渠道路由配置失败: {error}")),
    }
}

fn put_channels_blocking(state: ServerState, payload: Value) -> Response {
    let Some(obj) = payload.as_object() else {
        return errors::management_error(400, "请求体必须是 JSON 对象");
    };
    let clear_sticky = match obj.get("clearSticky") {
        None => true,
        Some(Value::Bool(flag)) => *flag,
        Some(_) => return errors::management_error(400, "clearSticky 必须是布尔值"),
    };
    let expected_revision = match obj.get("revision") {
        None | Some(Value::Null) => None,
        Some(Value::String(rev)) if !rev.trim().is_empty() => Some(rev.trim().to_string()),
        Some(_) => return errors::management_error(400, "revision 必须是字符串"),
    };

    let mut cfg_obj = obj.clone();
    cfg_obj.remove("clearSticky");
    cfg_obj.remove("revision");
    let raw_cfg: ChannelRoutingConfig = match serde_json::from_value(Value::Object(cfg_obj)) {
        Ok(cfg) => cfg,
        Err(error) => return errors::management_error(400, format!("渠道路由配置格式错误: {error}")),
    };
    let validated = match channel_routing::validate_for_save(raw_cfg) {
        Ok(cfg) => cfg,
        Err(error) => return errors::management_error(400, error),
    };

    let now = logging::now_ms();
    let previous = state.governance().channel_routing_config(now);
    if let Some(expected) = expected_revision.as_deref() {
        if previous.revision() != expected {
            return errors::management_error(
                409,
                "渠道路由配置已在其他位置修改，请刷新当前配置后重试",
            );
        }
    }

    if let Err(error) = state.governance().save_channel_routing(&validated) {
        return errors::management_error(500, error);
    }

    let changed = previous != validated;
    let mut cleared_sticky = 0usize;
    if changed {
        state.upstream().clear_channel_swrr(None);
        if clear_sticky {
            cleared_sticky = clear_affected_sticky(&state, &previous, &validated);
        }
    }

    let mut out = state.governance().channel_routing.probe_json(logging::now_ms());
    if let Some(map) = out.as_object_mut() {
        map.insert("changed".to_string(), Value::Bool(changed));
        map.insert("clearedSticky".to_string(), Value::from(cleared_sticky));
        map.insert(
            "availableProviders".to_string(),
            Value::Array(available_provider_rows(&state)),
        );
    }
    ok_json(out)
}

fn clear_affected_sticky(
    state: &ServerState,
    previous: &ChannelRoutingConfig,
    next: &ChannelRoutingConfig,
) -> usize {
    if previous.enabled != next.enabled {
        return state.upstream().clear_route_sticky(None, None);
    }
    let prev_by_id: HashMap<&str, &channel_routing::ChannelRule> = previous
        .rules
        .iter()
        .map(|r| (r.id.as_str(), r))
        .collect();
    let next_by_id: HashMap<&str, &channel_routing::ChannelRule> =
        next.rules.iter().map(|r| (r.id.as_str(), r)).collect();

    let mut clear_all = false;
    let mut exact_models: HashSet<String> = HashSet::new();

    for (id, prev_rule) in &prev_by_id {
        if next_by_id.get(id) != Some(prev_rule) {
            if prev_rule.effective_match_type() == MatchType::Exact {
                exact_models.insert(prev_rule.pattern.trim().to_ascii_lowercase());
            } else {
                clear_all = true;
            }
        }
    }
    for (id, next_rule) in &next_by_id {
        if prev_by_id.get(id) != Some(next_rule) {
            if next_rule.effective_match_type() == MatchType::Exact {
                exact_models.insert(next_rule.pattern.trim().to_ascii_lowercase());
            } else {
                clear_all = true;
            }
        }
    }

    if clear_all {
        state.upstream().clear_route_sticky(None, None)
    } else {
        let mut total = 0usize;
        for model in exact_models {
            if !model.is_empty() {
                total += state.upstream().clear_route_sticky(None, Some(&model));
            }
        }
        total
    }
}

/// GET /api/routing/channels/resolve?model=<model>
pub async fn resolve_channel(
    State(state): State<ServerState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let model = params
        .get("model")
        .map(|v| v.trim().to_string())
        .unwrap_or_default();
    if model.is_empty() {
        return errors::management_error(400, "缺少 model 查询参数");
    }
    let state_copy = state.clone();
    match tokio::task::spawn_blocking(move || resolve_channel_json(&state_copy, &model)).await {
        Ok(value) => ok_json(value),
        Err(error) => errors::management_error(500, format!("解析渠道路由失败: {error}")),
    }
}

pub(crate) fn resolve_channel_json(state: &ServerState, model: &str) -> Value {
    let now = logging::now_ms();
    let catalog_providers = providers::catalog::forwarding_providers(model);
    let matched: Option<MatchedChannelRule> = state.governance().match_channel_route(model, now);
    let snapshot = state.store().routing_snapshot();
    let probe = state.upstream().scheduler_probe(now);
    let probe_channels = probe
        .get("channels")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let probe_weights = probe
        .get("channel_weights")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let probe_providers = probe
        .get("providers")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    let weight_for = |provider: &str| -> Value {
        probe_weights
            .iter()
            .find(|w| {
                w.get("provider")
                    .and_then(Value::as_str)
                    .is_some_and(|p| p.eq_ignore_ascii_case(provider))
                    && w.get("model")
                        .and_then(Value::as_str)
                        .is_some_and(|m| m.eq_ignore_ascii_case(model))
            })
            .cloned()
            .unwrap_or(Value::Null)
    };

    let health_for = |provider: &str| -> Value {
        probe_channels
            .iter()
            .find(|c| {
                c.get("provider")
                    .and_then(Value::as_str)
                    .is_some_and(|p| p.eq_ignore_ascii_case(provider))
                    && c.get("model")
                        .and_then(Value::as_str)
                        .is_some_and(|m| m.eq_ignore_ascii_case(model))
            })
            .cloned()
            .unwrap_or_else(|| json!({ "state": "healthy" }))
    };
    let routable_for = |provider: &str| -> (usize, usize) {
        let total = snapshot.by_provider.get(provider).map_or(0, Vec::len);
        let routable = probe_providers
            .iter()
            .find(|p| {
                p.get("provider")
                    .and_then(Value::as_str)
                    .is_some_and(|id| id.eq_ignore_ascii_case(provider))
            })
            .and_then(|p| p.get("enabled_routable").and_then(Value::as_u64))
            .unwrap_or(0) as usize;
        (total, routable)
    };

    if let Some(rule) = matched {
        let channels: Vec<Value> = rule
            .channels
            .iter()
            .map(|ch| {
                let (account_count, routable_accounts) = routable_for(&ch.provider);
                let in_catalog = catalog_providers
                    .iter()
                    .any(|p| p.eq_ignore_ascii_case(&ch.provider));
                let active = provider_is_active(&ch.provider);
                let (eligible, reason) = if ch.upstream_model.is_some() {
                    if !active {
                        (false, Some("提供商未安装或已停用"))
                    } else if account_count == 0 {
                        (false, Some("该提供商当前没有账号"))
                    } else {
                        (true, None)
                    }
                } else if !in_catalog {
                    (false, Some("该提供商目录未提供此模型（且未设置 upstreamModel）"))
                } else if account_count == 0 {
                    (false, Some("该提供商当前没有账号"))
                } else {
                    (true, None)
                };
                json!({
                    "provider": ch.provider,
                    "providerLabel": providers::label_of(&ch.provider),
                    "priorityTier": ch.priority,
                    "weight": ch.weight,
                    "upstreamModel": ch.upstream_model,
                    "ignoreLowCache": ch.ignore_low_cache,
                    "eligible": eligible,
                    "reason": reason,
                    "accountCount": account_count,
                    "routableAccounts": routable_accounts,
                    "channelHealth": health_for(&ch.provider),
                    "dynamicWeight": weight_for(&ch.provider),
                })
            })
            .collect();
        return json!({
            "model": model,
            "source": "channelRouting",
            "matchedRule": rule,
            "catalogProviders": catalog_providers,
            "effectiveChannels": channels,
        });
    }

    let profiles = config::routing_profiles();
    let is_model_profile = profiles.model_profile(model).is_some();
    let ordered_providers = routing_scope::providers_for(model, &catalog_providers);

    // Derive global tier map from scheduler probe for transparent fallback visibility.
    let global_tiers: HashMap<String, i64> = probe_providers
        .iter()
        .filter_map(|p| {
            Some((
                p.get("provider")?.as_str()?.to_string(),
                p.get("priority_tier")?.as_i64()?,
            ))
        })
        .collect();

    let mut channels: Vec<(i64, usize, Value)> = ordered_providers
        .iter()
        .enumerate()
        .map(|(idx, prov)| {
            let tier = if is_model_profile {
                idx as i64
            } else {
                global_tiers.get(prov).copied().unwrap_or(idx as i64)
            };
            let (account_count, routable_accounts) = routable_for(prov);
            (
                tier,
                idx,
                json!({
                    "provider": prov,
                    "providerLabel": providers::label_of(prov),
                    "priorityTier": tier,
                    "weight": 100,
                    "upstreamModel": Value::Null,
                    "ignoreLowCache": false,
                    "eligible": account_count > 0,
                    "reason": if account_count == 0 { Some("该提供商当前没有账号") } else { None },
                    "accountCount": account_count,
                    "routableAccounts": routable_accounts,
                    "channelHealth": health_for(prov),
                }),
            )
        })
        .collect();
    channels.sort_by_key(|(tier, idx, _)| (*tier, *idx));

    json!({
        "model": model,
        "source": if is_model_profile { "routingProfile" } else { "global" },
        "matchedRule": Value::Null,
        "catalogProviders": catalog_providers,
        "effectiveChannels": channels.into_iter().map(|(_, _, v)| v).collect::<Vec<_>>(),
    })
}
