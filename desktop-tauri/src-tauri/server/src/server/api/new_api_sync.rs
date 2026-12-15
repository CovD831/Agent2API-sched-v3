//! Agent2API → New API 对外发布与分层同步管理接口。
//!
//! 端点一览（均挂 protected 管理组）：
//! - `GET  /api/new-api/config`          读取安全配置、各档位实时解析模型预览、可用提供商与网关 Key
//! - `PUT  /api/new-api/config`          校验并持久化 `kv.newApiSync`（保留未传入的既有管理令牌）
//! - `POST /api/new-api/test`            测试与 New API 连通性并读取现网渠道与分组选项
//! - `POST /api/new-api/diff`            只读 Dry-Run 对比（计算模型增删、渠道启停、选项合并与旧渠道提示）
//! - `POST /api/new-api/apply`           自动校准隔离 Key、推送渠道与非破坏式合并分组选项
//! - `POST /api/new-api/channels/toggle` 安全切换远端 New API 渠道启停（平滑停用旧渠道，不删除）

use std::collections::HashSet;

use axum::body::Bytes;
use axum::extract::State;
use axum::response::Response;
use serde_json::{json, Value};

use crate::server::core::new_api_sync::{
    self, NewApiClient, NewApiSyncConfig, RemoteStatus,
};
use crate::server::core::{api_keys, custom_providers, providers, routing, routing_scope};
use crate::server::http::{ok_json, parse_body};
use crate::server::{errors, ServerState};

fn default_gateway_url(state: &ServerState) -> String {
    format!("http://127.0.0.1:{}", state.port)
}

fn build_provider_choices(state: &ServerState) -> Vec<Value> {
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

    let mut provider_ids = routing_scope::available_providers(&accounts);
    // 也纳入已启用但暂未有启用账号的自定义中转站，方便先规划档位
    let mut seen: HashSet<String> = provider_ids
        .iter()
        .map(|s| s.to_ascii_lowercase())
        .collect();
    for custom in custom_providers::list() {
        if let Some(id) = custom.get("id").and_then(Value::as_str) {
            if seen.insert(id.to_ascii_lowercase()) {
                provider_ids.push(id.to_string());
            }
        }
    }

    provider_ids
        .into_iter()
        .map(|id| {
            let mut total = 0usize;
            let mut routable = 0usize;
            for acc in &snapshot.accounts {
                if routing::provider_of(acc).eq_ignore_ascii_case(&id) {
                    total += 1;
                    let enabled = acc.get("enabled").and_then(Value::as_bool).unwrap_or(true);
                    let limited = acc
                        .get("disabledByLimit")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    if enabled && !limited {
                        routable += 1;
                    }
                }
            }
            let sample_tier = new_api_sync::PublishTier {
                id: String::new(),
                brand: String::new(),
                group: String::new(),
                label: String::new(),
                ratio: 1.0,
                user_selectable: true,
                source_mode: "agent2api".to_string(),
                channel_name: String::new(),
                channel_type: 1,
                new_api_channel_id: None,
                gateway_key_id: None,
                providers: vec![id.clone()],
                account_pool: String::new(),
                model_includes: Vec::new(),
                model_excludes: Vec::new(),
                pinned_models: Vec::new(),
                external_channels: Vec::new(),
                vip_ratios: std::collections::BTreeMap::new(),
                peak_schedule: None,
                badge: String::new(),
                description: String::new(),
                sort_order: 0,
                enabled: true,
                priority: 0,
                weight: 0,
            };
            let models = new_api_sync::resolve_tier_models(state.store(), &sample_tier);
            let protocol = custom_providers::get(&id)
                .and_then(|v| {
                    v.get("protocol")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                })
                .unwrap_or_default();
            json!({
                "id": id,
                "label": providers::label_of(&id),
                "custom": custom_providers::is_custom_provider_id(&id),
                "protocol": protocol,
                "accountCount": total,
                "routableAccounts": routable,
                "modelCount": models.len(),
                "modelsSample": models.iter().take(6).cloned().collect::<Vec<_>>(),
            })
        })
        .collect()
}

fn build_gateway_key_choices() -> Vec<Value> {
    api_keys::list()
        .into_iter()
        .filter(api_keys::ApiKeyEntry::is_usable)
        .map(|entry| {
            json!({
                "id": entry.id,
                "name": entry.name,
                "masked": api_keys::mask(&entry.key),
                "enabled": entry.enabled,
                "allowedProviders": entry.allowed_providers,
                "allowedModels": entry.allowed_models,
            })
        })
        .collect()
}

fn build_config_payload(state: &ServerState, cfg: &NewApiSyncConfig) -> Value {
    let keys = api_keys::list();
    let previews = new_api_sync::build_live_previews(state.store(), &cfg.tiers, &keys);
    let suggested_gw = default_gateway_url(state);
    json!({
        "config": new_api_sync::config_public_json(cfg, &suggested_gw),
        "previews": previews,
        "providers": build_provider_choices(state),
        "gatewayKeys": build_gateway_key_choices(),
    })
}

/// GET /api/new-api/config
pub async fn get_config(State(state): State<ServerState>) -> Response {
    let state_copy = state.clone();
    match tokio::task::spawn_blocking(move || {
        let cfg = new_api_sync::load_config(state_copy.db());
        build_config_payload(&state_copy, &cfg)
    })
    .await
    {
        Ok(payload) => ok_json(payload),
        Err(err) => errors::management_error(500, format!("读取 New API 同步配置失败: {err}")),
    }
}

/// PUT /api/new-api/config
pub async fn put_config(State(state): State<ServerState>, body: Bytes) -> Response {
    let payload = match parse_body(&body) {
        Ok(value) => value,
        Err(err) => return errors::management_error(400, err.message),
    };
    let state_copy = state.clone();
    match tokio::task::spawn_blocking(move || -> Result<Value, (i32, String)> {
        let Some(db) = state_copy.db() else {
            return Err((500, "配置数据库不可用".to_string()));
        };
        let clear_token = payload
            .get("clearAdminToken")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let incoming: NewApiSyncConfig = serde_json::from_value(payload)
            .map_err(|e| (400, format!("New API 同步配置格式错误: {e}")))?;
        let existing = new_api_sync::load_config(Some(db));
        let merged = new_api_sync::validate_and_merge_config(incoming, &existing, clear_token)
            .map_err(|msg| (400, msg))?;
        new_api_sync::save_config(db, &merged).map_err(|msg| (500, msg))?;
        Ok(build_config_payload(&state_copy, &merged))
    })
    .await
    {
        Ok(Ok(data)) => ok_json(data),
        Ok(Err((status, msg))) => errors::management_error(status, msg),
        Err(err) => errors::management_error(500, format!("保存 New API 同步配置失败: {err}")),
    }
}

/// POST /api/new-api/test
pub async fn test_connection(State(state): State<ServerState>, body: Bytes) -> Response {
    let override_val = if body.is_empty() {
        Value::Null
    } else {
        match parse_body(&body) {
            Ok(v) => v,
            Err(err) => return errors::management_error(400, err.message),
        }
    };

    let saved = {
        let state_copy = state.clone();
        match tokio::task::spawn_blocking(move || new_api_sync::load_config(state_copy.db())).await
        {
            Ok(cfg) => cfg,
            Err(err) => {
                return errors::management_error(500, format!("读取 New API 同步配置失败: {err}"))
            }
        }
    };

    let base_url = override_val
        .get("baseUrl")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&saved.base_url)
        .to_string();
    let admin_token = override_val
        .get("adminToken")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&saved.admin_token)
        .to_string();
    let admin_user_id = override_val
        .get("adminUserId")
        .and_then(Value::as_str)
        .map(str::trim)
        .map(str::to_string)
        .unwrap_or(saved.admin_user_id.clone());

    let client = match NewApiClient::new(&base_url, &admin_token, &admin_user_id) {
        Ok(c) => c,
        Err(msg) => return errors::management_error(400, msg),
    };

    let (version, system_name) = client.fetch_status().await;
    let channels = match client.list_channels().await {
        Ok(list) => list,
        Err(err) => return errors::management_error(502, err),
    };
    let options = client.list_options().await.unwrap_or_default();

    let group_ratio = options
        .get("GroupRatio")
        .and_then(|s| serde_json::from_str::<Value>(s).ok())
        .unwrap_or_else(|| json!({}));
    let usable_groups = options
        .get("UserUsableGroups")
        .and_then(|s| serde_json::from_str::<Value>(s).ok())
        .unwrap_or_else(|| json!({}));
    let group_group_ratio = options
        .get("GroupGroupRatio")
        .and_then(|s| serde_json::from_str::<Value>(s).ok())
        .unwrap_or_else(|| json!({}));

    let mut group_names: HashSet<String> = HashSet::new();
    for ch in &channels {
        for part in ch.group.split(',') {
            let trimmed = part.trim();
            if !trimmed.is_empty() {
                group_names.insert(trimmed.to_string());
            }
        }
    }
    if let Some(obj) = group_ratio.as_object() {
        for k in obj.keys() {
            group_names.insert(k.clone());
        }
    }
    let mut remote_groups: Vec<String> = group_names.into_iter().collect();
    remote_groups.sort();

    let status = RemoteStatus {
        version,
        system_name,
        channel_count: channels.len(),
        remote_groups,
    };

    ok_json(json!({
        "status": status,
        "groupRatio": group_ratio,
        "userUsableGroups": usable_groups,
        "groupGroupRatio": group_group_ratio,
        "channels": channels,
    }))
}

/// POST /api/new-api/diff
pub async fn diff_sync(State(state): State<ServerState>, body: Bytes) -> Response {
    let maybe_draft: Option<NewApiSyncConfig> = if body.is_empty() {
        None
    } else {
        match parse_body(&body) {
            Ok(v) if v.get("tiers").is_some() => serde_json::from_value(v).ok(),
            Ok(_) => None,
            Err(err) => return errors::management_error(400, err.message),
        }
    };

    let cfg = {
        let state_copy = state.clone();
        match tokio::task::spawn_blocking(move || -> Result<NewApiSyncConfig, String> {
            let saved = new_api_sync::load_config(state_copy.db());
            match maybe_draft {
                Some(draft) => new_api_sync::validate_and_merge_config(draft, &saved, false),
                None => Ok(saved),
            }
        })
        .await
        {
            Ok(Ok(cfg)) => cfg,
            Ok(Err(msg)) => return errors::management_error(400, msg),
            Err(err) => {
                return errors::management_error(500, format!("读取 New API 同步配置失败: {err}"))
            }
        }
    };

    let (connected, remote_error, remote_version, remote_channels, remote_options) =
        if cfg.base_url.trim().is_empty() || cfg.admin_token.trim().is_empty() {
            (
                false,
                Some("尚未配置 New API 地址或管理员令牌，当前展示本地离线预览".to_string()),
                String::new(),
                Vec::new(),
                std::collections::HashMap::new(),
            )
        } else {
            match NewApiClient::new(&cfg.base_url, &cfg.admin_token, &cfg.admin_user_id) {
                Ok(client) => {
                    let (ver, _) = client.fetch_status().await;
                    match client.list_channels().await {
                        Ok(channels) => {
                            let options = client.list_options().await.unwrap_or_default();
                            (true, None, ver, channels, options)
                        }
                        Err(err) => (false, Some(err), ver, Vec::new(), std::collections::HashMap::new()),
                    }
                }
                Err(err) => (
                    false,
                    Some(err),
                    String::new(),
                    Vec::new(),
                    std::collections::HashMap::new(),
                ),
            }
        };

    let state_copy = state.clone();
    let suggested_gw = default_gateway_url(&state);
    match tokio::task::spawn_blocking(move || {
        let keys = api_keys::list();
        new_api_sync::build_diff_report(
            state_copy.store(),
            &cfg,
            &keys,
            &suggested_gw,
            connected,
            remote_error,
            remote_version,
            &remote_channels,
            &remote_options,
        )
    })
    .await
    {
        Ok(report) => ok_json(json!(report)),
        Err(err) => errors::management_error(500, format!("计算同步 Diff 失败: {err}")),
    }
}

/// POST /api/new-api/apply
pub async fn apply_sync(State(state): State<ServerState>, body: Bytes) -> Response {
    let payload = if body.is_empty() {
        json!({})
    } else {
        match parse_body(&body) {
            Ok(v) => v,
            Err(err) => return errors::management_error(400, err.message),
        }
    };

    let tier_ids: Option<Vec<String>> = payload
        .get("tierIds")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        });
    let sync_options_override = payload.get("syncGroupOptions").and_then(Value::as_bool);
    let force_sync_key = payload
        .get("forceSyncKey")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let mut cfg = {
        let state_copy = state.clone();
        match tokio::task::spawn_blocking(move || new_api_sync::load_config(state_copy.db())).await
        {
            Ok(cfg) => cfg,
            Err(err) => {
                return errors::management_error(500, format!("读取 New API 同步配置失败: {err}"))
            }
        }
    };

    let was_zero_keys = crate::server::config::current().active_api_keys().is_empty();
    // 若网关此前一把 API Key 都没有，先补一把无范围限制的管理主 Key，避免创建第一把
    // 仅限单供应商的 `[NewAPI]` 受限 Key 后把本机免鉴权 WebUI 锁在管理接口门外。
    let bootstrap_web_key = if was_zero_keys {
        let master = api_keys::generate();
        match api_keys::add("管理主 Key（自动初始化）", Some(master.as_str()), Vec::new(), Vec::new(), None) {
            Ok(entry) => Some(entry.key),
            Err(err) => {
                return errors::management_error(500, format!("初始化管理主 Key 失败: {err}"));
            }
        }
    } else {
        None
    };

    let suggested_gw = default_gateway_url(&state);
    let report = match new_api_sync::apply_sync(
        state.db(),
        state.store(),
        &mut cfg,
        &suggested_gw,
        tier_ids.as_deref(),
        sync_options_override,
        force_sync_key,
    )
    .await
    {
        Ok(report) => report,
        Err(msg) => return errors::management_error(400, msg),
    };

    let state_copy = state.clone();
    let cfg_clone = cfg.clone();
    let refreshed = tokio::task::spawn_blocking(move || build_config_payload(&state_copy, &cfg_clone))
        .await
        .ok();

    let mut out = json!({
        "apply": report,
    });
    if let Some(key) = bootstrap_web_key {
        if let Some(obj) = out.as_object_mut() {
            obj.insert("bootstrapWebKey".to_string(), Value::String(key));
        }
    }
    if let (Some(obj), Some(refreshed_obj)) = (out.as_object_mut(), refreshed.and_then(|v| v.as_object().cloned())) {
        for (k, v) in refreshed_obj {
            obj.insert(k, v);
        }
    }
    ok_json(out)
}

/// POST /api/new-api/channels/toggle
pub async fn toggle_remote_channel(State(state): State<ServerState>, body: Bytes) -> Response {
    let payload = match parse_body(&body) {
        Ok(v) => v,
        Err(err) => return errors::management_error(400, err.message),
    };
    let Some(channel_id) = payload.get("channelId").and_then(Value::as_i64) else {
        return errors::management_error(400, "缺少有效的 channelId");
    };
    let Some(enabled) = payload.get("enabled").and_then(Value::as_bool) else {
        return errors::management_error(400, "缺少布尔值 enabled");
    };

    let cfg = {
        let state_copy = state.clone();
        match tokio::task::spawn_blocking(move || new_api_sync::load_config(state_copy.db())).await
        {
            Ok(cfg) => cfg,
            Err(err) => {
                return errors::management_error(500, format!("读取 New API 同步配置失败: {err}"))
            }
        }
    };

    match new_api_sync::toggle_remote_channel(&cfg, channel_id, enabled).await {
        Ok(status) => ok_json(json!({
            "channelId": channel_id,
            "enabled": enabled,
            "status": status,
        })),
        Err(msg) => errors::management_error(502, msg),
    }
}

/// POST /api/new-api/peak/reconcile — 手动触发分组峰谷定时倍率立即校准
pub async fn reconcile_peak(State(state): State<ServerState>) -> Response {
    let cfg = {
        let state_copy = state.clone();
        match tokio::task::spawn_blocking(move || new_api_sync::load_config(state_copy.db())).await
        {
            Ok(cfg) => cfg,
            Err(err) => {
                return errors::management_error(500, format!("读取 New API 同步配置失败: {err}"))
            }
        }
    };
    match new_api_sync::reconcile_peak_ratios_once(&cfg, new_api_sync::now_utc_secs(), true).await {
        Ok(report) => ok_json(json!(report)),
        Err(msg) => errors::management_error(502, msg),
    }
}

/// GET /api/new-api/catalog-export — 单源导出供前端 Sub2API 覆盖层使用的 `sub2-catalog.json`
pub async fn export_catalog(State(state): State<ServerState>) -> Response {
    let state_copy = state.clone();
    match tokio::task::spawn_blocking(move || {
        let cfg = new_api_sync::load_config(state_copy.db());
        new_api_sync::export_sub2_catalog(&cfg)
    })
    .await
    {
        Ok(catalog) => ok_json(json!({ "catalog": catalog })),
        Err(err) => errors::management_error(500, format!("导出 sub2-catalog 失败: {err}")),
    }
}
