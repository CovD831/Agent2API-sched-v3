//! 代理管理：手动地址 CRUD、Clash Verge 端点同步、启停与连通性测试。
//! 写操作返回最新代理列表，测试失败以 `success:false` 返回 200。

use axum::body::Bytes;
use axum::response::Response;
use serde_json::{json, Value};

use crate::server::core::egress;
use crate::server::core::proxies::normalize_account_proxy;
use crate::server::core::{proxy_pool, proxy_settings};
use crate::server::errors::management_error;
use crate::server::http::{ok_json, parse_body};
use crate::server::logging;
use crate::server::ServerState;

use super::accounts::proxy_error;

pub async fn list_proxies(state: &ServerState) -> Response {
    let snapshot = state.store().list_accounts();
    let accounts: Vec<Value> = snapshot.get("accounts").and_then(Value::as_array)
        .map(|items| items.iter().map(|account| json!({
            "id": account.get("id"),
            "name": account.get("displayName").filter(|value| value.as_str().is_some_and(|text| !text.is_empty()))
                .or_else(|| account.get("name")),
            "priority": account.get("priority"),
            "enabled": account.get("enabled"),
            "proxy": account.get("proxy"),
        })).collect()).unwrap_or_default();
    ok_json(json!({
        "accounts": accounts,
        "clash": crate::server::core::proxies::clash_proxy_options(),
        "note": "支持手动 HTTP / SOCKS5 地址与 Clash Verge 端点；未配置代理时直连",
    }))
}

pub async fn system_proxy() -> Response {
    let mut response = match tokio::task::spawn_blocking(crate::server::core::proxies::system::snapshot).await {
        Ok(Ok(value)) => ok_json(value),
        Ok(Err(message)) => management_error(400, message),
        Err(_) => management_error(500, "读取系统代理失败"),
    };
    response.headers_mut().insert("cache-control", axum::http::HeaderValue::from_static("no-store"));
    response
}

pub async fn test_proxy(state: &ServerState, body: &Bytes) -> Response {
    let payload = match parse_body(body) {
        Ok(value) => value,
        Err(_) => return management_error(400, "请求内容不是有效 JSON"),
    };
    let mut proxy = None;
    if let Some(id) = payload.get("id").and_then(Value::as_str).filter(|value| !value.is_empty()) {
        let Some(creds) = state.store().get_credentials_by_id(id) else {
            return management_error(404, "账号不存在");
        };
        if let Some(error) = creds.proxy_error {
            return management_error(400, error);
        }
        match crate::server::core::proxies::ResolvedProxy::from_json(&creds.proxy) {
            Ok(resolved) => proxy = resolved,
            Err(reason) => return management_error(400, reason),
        }
    } else if let Some(config_value) = payload.get("proxy") {
        let config = match normalize_account_proxy(config_value) {
            Ok(value) => value,
            Err(error) => return proxy_error(error),
        };
        if let Some(config) = config {
            if let Some(resolution) = crate::server::core::proxies::resolve_account_proxy(Some(&config)) {
                if let Some(error) = resolution.error() {
                    return management_error(400, error);
                }
                proxy = resolution.resolved().cloned();
            }
        }
    }
    let result = egress::test_proxy(proxy.as_ref()).await;
    logging::log("[Accounts]", &format!("代理测试{}: {}",
        proxy.as_ref().map(|proxy| format!("（{}）", proxy.label)).unwrap_or_else(|| "（直连）".to_string()),
        if result.success { format!("✅ 出口 IP {}", result.ip) } else { format!("❌ {}", result.error.clone().unwrap_or_default()) },
    ));
    let mut data = result.to_json();
    data["proxy"] = egress::describe_public(proxy.as_ref());
    ok_json(data)
}

fn pool_references(state: &ServerState) -> std::collections::HashMap<String, Vec<Value>> {
    let mut references: std::collections::HashMap<String, Vec<Value>> = std::collections::HashMap::new();
    let snapshot = state.store().list_accounts();
    let Some(accounts) = snapshot.get("accounts").and_then(Value::as_array) else {
        return references;
    };
    for account in accounts {
        let Some(config) = account.get("proxy").and_then(|proxy| proxy.get("config")) else { continue };
        let ids: Vec<String> = if crate::server::core::proxies::is_rotate_config(config) {
            crate::server::core::proxy_rotate::candidate_ids(config)
        } else {
            proxy_pool::usage::pool_reference_id(config).map(|id| vec![id.to_string()]).unwrap_or_default()
        };
        let entry = json!({
            "id": account.get("id"),
            "name": account.get("displayName").filter(|value| value.as_str().is_some_and(|text| !text.is_empty()))
                .or_else(|| account.get("name")),
            "enabled": account.get("enabled").cloned().unwrap_or(Value::Bool(true)),
        });
        for id in ids {
            references.entry(id).or_default().push(entry.clone());
        }
    }
    references
}

fn pool_payload(state: &ServerState) -> Value {
    let references = pool_references(state);
    let service_references = proxy_pool::usage::service_references();
    let items: Vec<Value> = proxy_pool::list().into_iter().map(|mut item| {
        let id = item.get("id").and_then(Value::as_str).unwrap_or("");
        let used = references.get(id).cloned().unwrap_or_default();
        let services: Vec<Value> = service_references.iter().filter(|(_, proxy_id)| id == proxy_id)
            .map(|(service, _)| Value::String((*service).to_string())).collect();
        item["usedBy"] = json!(used);
        item["usedByServices"] = json!(services);
        item
    }).collect();
    json!({ "items": items, "clash": crate::server::core::proxies::clash_proxy_options() })
}

pub async fn pool_list(state: &ServerState) -> Response {
    let _ = proxy_pool::sync_clash(false);
    ok_json(pool_payload(state))
}

pub async fn pool_sync_clash(state: &ServerState) -> Response {
    let report = proxy_pool::sync_clash(true);
    let mut data = pool_payload(state);
    data["changes"] = json!(report.changes);
    data["syncError"] = json!(report.error);
    ok_json(data)
}

pub async fn pool_create(state: &ServerState, body: &Bytes) -> Response {
    let payload = match parse_body(body) {
        Ok(value) => value,
        Err(_) => return management_error(400, "请求内容不是有效 JSON"),
    };
    if payload.get("items").is_some() {
        return match proxy_pool::create_batch(&payload) {
            Ok(report) => {
                let mut data = pool_payload(state);
                data["imported"] = report;
                ok_json(data)
            }
            Err(message) => management_error(400, message),
        };
    }
    match proxy_pool::create(&payload) {
        Ok(_) => ok_json(pool_payload(state)),
        Err(message) => management_error(400, message),
    }
}

pub async fn pool_update(state: &ServerState, body: &Bytes) -> Response {
    let payload = match parse_body(body) {
        Ok(value) => value,
        Err(_) => return management_error(400, "请求内容不是有效 JSON"),
    };
    match proxy_pool::update(&payload) {
        Ok(_) => ok_json(pool_payload(state)),
        Err(message) => management_error(400, message),
    }
}

pub async fn pool_remove(state: &ServerState, body: &Bytes) -> Response {
    let payload = match parse_body(body) {
        Ok(value) => value,
        Err(_) => return management_error(400, "请求内容不是有效 JSON"),
    };
    let id = payload.get("id").and_then(Value::as_str).unwrap_or("");
    if id.trim().is_empty() {
        return management_error(400, "缺少代理 id");
    }
    let exists = proxy_pool::list().iter().any(|item| item.get("id").and_then(Value::as_str) == Some(id));
    match proxy_pool::remove(id) {
        Ok(name) => {
            let mut data = pool_payload(state);
            data["removed"] = json!(name);
            ok_json(data)
        }
        Err(message) => management_error(if exists { 400 } else { 404 }, message),
    }
}

pub async fn pool_enable(state: &ServerState, body: &Bytes) -> Response {
    let payload = match parse_body(body) {
        Ok(value) => value,
        Err(_) => return management_error(400, "请求内容不是有效 JSON"),
    };
    let id = payload.get("id").and_then(Value::as_str).unwrap_or("");
    if id.trim().is_empty() {
        return management_error(400, "缺少代理 id");
    }
    let Some(enabled) = payload.get("enabled").and_then(Value::as_bool) else {
        return management_error(400, "缺少 enabled（true / false）");
    };
    match proxy_pool::set_enabled(id, enabled) {
        Ok(change) => {
            let mut data = pool_payload(state);
            data["name"] = json!(change.name);
            data["enabled"] = json!(change.enabled);
            ok_json(data)
        }
        Err(message) => management_error(400, message),
    }
}

pub async fn pool_test(state: &ServerState, body: &Bytes) -> Response {
    let payload = match parse_body(body) {
        Ok(value) => value,
        Err(_) => return management_error(400, "请求内容不是有效 JSON"),
    };
    let id = payload.get("id").and_then(Value::as_str).unwrap_or("");
    let proxy = match proxy_pool::resolve_for_test(id) {
        Ok(proxy) => proxy,
        Err(message) => return management_error(400, message),
    };
    let result = egress::test_proxy(Some(&proxy)).await;
    let write_error = proxy_pool::record_test(id, &proxy_pool::TestOutcome {
        success: result.success,
        ip: result.ip.clone(),
        duration_ms: result.duration_ms,
        error: result.error.clone(),
    }).err();
    logging::log("[Proxies]", &format!("代理测试（{}）: {}", proxy.label,
        if result.success { format!("✅ 出口 IP {}", result.ip) } else { format!("❌ {}", result.error.clone().unwrap_or_default()) },
    ));
    let mut data = result.to_json();
    data["proxy"] = egress::describe_public(Some(&proxy));
    if let Some(error) = write_error { data["saveError"] = json!(error); }
    data["items"] = pool_payload(state)["items"].clone();
    ok_json(data)
}

pub async fn settings_get() -> Response {
    ok_json(proxy_settings::get())
}

pub async fn settings_save(body: &Bytes) -> Response {
    let payload = match parse_body(body) {
        Ok(value) => value,
        Err(_) => return management_error(400, "请求内容不是有效 JSON"),
    };
    match proxy_settings::save(&payload) {
        Ok(value) => ok_json(value),
        Err(message) => management_error(400, message),
    }
}

/// POST /api/proxies/pool/distribute
///
/// 一键将指定提供商（或全部可见提供商）的账号均匀绑定到代理池 / 仅修复直连或失效代理账号 / 切轮询 / 恢复直连。
/// 支持 `dryRun: true` 先预演各 IP 分配前后负载，再确认落盘。
pub async fn pool_distribute(state: &ServerState, body: &Bytes) -> Response {
    let payload = match parse_body(body) {
        Ok(value) => value,
        Err(_) => return management_error(400, "请求内容不是有效 JSON"),
    };
    let Some(obj) = payload.as_object() else {
        return management_error(400, "请求体必须是 JSON 对象");
    };
    let mode = obj
        .get("mode")
        .and_then(Value::as_str)
        .unwrap_or("even")
        .trim()
        .to_ascii_lowercase();
    if !matches!(mode.as_str(), "even" | "fill_unassigned" | "rotate" | "direct") {
        return management_error(
            400,
            "mode 仅支持 even（固定均摊）/ fill_unassigned（仅补齐直连与失效号）/ rotate（池轮询）/ direct（恢复直连）",
        );
    }
    let provider_filter = obj
        .get("provider")
        .and_then(Value::as_str)
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty() && s != "all");
    let only_enabled_accounts = obj
        .get("onlyEnabledAccounts")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let dry_run = obj
        .get("dryRun")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let requested_proxy_ids: Vec<String> = obj
        .get("proxyIds")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default();

    let all_pool_items = proxy_pool::raw_items();
    let enabled_proxies: Vec<(String, String)> = all_pool_items
        .iter()
        .filter(|item| proxy_pool::is_enabled(item))
        .filter_map(|item| {
            let id = item.get("id").and_then(Value::as_str)?.trim().to_string();
            if id.is_empty() {
                return None;
            }
            if !requested_proxy_ids.is_empty()
                && !requested_proxy_ids.iter().any(|req| req == &id)
            {
                return None;
            }
            let label = item
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&id)
                .to_string();
            Some((id, label))
        })
        .collect();

    if matches!(mode.as_str(), "even" | "fill_unassigned" | "rotate") && enabled_proxies.is_empty() {
        return management_error(
            400,
            "代理池中没有可用的已启用代理，请先添加并启用至少一条代理",
        );
    }

    let enabled_proxy_set: std::collections::HashSet<&str> =
        enabled_proxies.iter().map(|(id, _)| id.as_str()).collect();

    let snapshot = state.store().list_accounts();
    let mut target_accounts: Vec<(String, Option<String>, bool, bool)> = Vec::new();
    if let Some(items) = snapshot.get("accounts").and_then(Value::as_array) {
        for acc in items {
            let prov = crate::server::core::routing::provider_of(acc);
            if !crate::server::core::account_store::store_view::account_visible(prov) {
                continue;
            }
            if let Some(filter) = provider_filter.as_deref() {
                if !prov.eq_ignore_ascii_case(filter) {
                    continue;
                }
            }
            let acc_enabled = acc.get("enabled") != Some(&Value::Bool(false));
            if only_enabled_accounts && !acc_enabled {
                continue;
            }
            let Some(acc_id) = acc.get("id").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()) else {
                continue;
            };
            let cfg = acc.get("proxy").and_then(|p| p.get("config"));
            let source = cfg
                .and_then(|c| c.get("source"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            let current_pool_id = cfg
                .and_then(proxy_pool::usage::pool_reference_id)
                .map(str::to_string);
            let has_proxy_error = acc
                .get("proxy")
                .and_then(|p| p.get("error"))
                .and_then(Value::as_str)
                .is_some_and(|e| !e.trim().is_empty());
            let is_direct_or_broken = cfg.is_none()
                || source == "direct"
                || has_proxy_error
                || (source == "pool"
                    && current_pool_id
                        .as_deref()
                        .is_none_or(|pid| !enabled_proxy_set.contains(pid)));
            let is_valid_selected_pool = source == "pool"
                && !has_proxy_error
                && current_pool_id
                    .as_deref()
                    .is_some_and(|pid| enabled_proxy_set.contains(pid));
            target_accounts.push((
                acc_id.to_string(),
                current_pool_id,
                is_direct_or_broken,
                is_valid_selected_pool,
            ));
        }
    }
    target_accounts.sort_by(|a, b| a.0.cmp(&b.0));

    let mut before_counts: std::collections::HashMap<String, usize> =
        std::collections::HashMap::new();
    for (_, current_pool_id, _, is_valid) in &target_accounts {
        if *is_valid {
            if let Some(pid) = current_pool_id {
                *before_counts.entry(pid.clone()).or_insert(0) += 1;
            }
        }
    }

    let mut after_counts: std::collections::HashMap<String, usize> =
        std::collections::HashMap::new();
    let mut added_counts: std::collections::HashMap<String, usize> =
        std::collections::HashMap::new();
    let mut assignments: std::collections::HashMap<String, Vec<String>> =
        std::collections::HashMap::new();
    let mut updated_accounts = 0usize;
    let mut skipped_accounts = 0usize;

    match mode.as_str() {
        "even" => {
            let n = enabled_proxies.len();
            for (idx, (acc_id, current_pool_id, _, is_valid)) in target_accounts.iter().enumerate() {
                let (pid, _) = &enabled_proxies[idx % n];
                *after_counts.entry(pid.clone()).or_insert(0) += 1;
                if *is_valid && current_pool_id.as_deref() == Some(pid.as_str()) {
                    skipped_accounts += 1;
                    continue;
                }
                *added_counts.entry(pid.clone()).or_insert(0) += 1;
                assignments.entry(pid.clone()).or_default().push(acc_id.clone());
                updated_accounts += 1;
            }
        }
        "fill_unassigned" => {
            after_counts = before_counts.clone();
            for (acc_id, _, is_direct_or_broken, _) in &target_accounts {
                if !*is_direct_or_broken {
                    skipped_accounts += 1;
                    continue;
                }
                let best_pid = enabled_proxies
                    .iter()
                    .min_by_key(|(pid, _)| after_counts.get(pid).copied().unwrap_or(0))
                    .map(|(pid, _)| pid.clone());
                if let Some(pid) = best_pid {
                    *after_counts.entry(pid.clone()).or_insert(0) += 1;
                    *added_counts.entry(pid.clone()).or_insert(0) += 1;
                    assignments.entry(pid).or_default().push(acc_id.clone());
                    updated_accounts += 1;
                }
            }
        }
        "rotate" | "direct" => {
            let ids: Vec<String> = target_accounts.iter().map(|(id, _, _, _)| id.clone()).collect();
            updated_accounts = ids.len();
            if !ids.is_empty() {
                assignments.insert(mode.clone(), ids);
            }
        }
        _ => {}
    }

    if !dry_run && updated_accounts > 0 {
        match mode.as_str() {
            "even" | "fill_unassigned" => {
                for (pid, ids) in &assignments {
                    if ids.is_empty() {
                        continue;
                    }
                    let target = json!({ "source": "pool", "proxyId": pid });
                    if let Err(err) = state.store().batch_update(ids, &json!({ "proxy": target })) {
                        return super::accounts::store_error(err);
                    }
                }
            }
            "rotate" => {
                if let Some(ids) = assignments.get("rotate") {
                    let target = if requested_proxy_ids.is_empty() {
                        json!({ "source": "rotate", "all": true })
                    } else {
                        let pids: Vec<&str> = enabled_proxies.iter().map(|(id, _)| id.as_str()).collect();
                        json!({ "source": "rotate", "all": false, "proxyIds": pids })
                    };
                    if let Err(err) = state.store().batch_update(ids, &json!({ "proxy": target })) {
                        return super::accounts::store_error(err);
                    }
                }
            }
            "direct" => {
                if let Some(ids) = assignments.get("direct") {
                    if let Err(err) = state.store().batch_update(ids, &json!({ "proxy": Value::Null })) {
                        return super::accounts::store_error(err);
                    }
                }
            }
            _ => {}
        }
        logging::log(
            "[Proxies]",
            &format!(
                "🔀 代理池一键分配（mode={mode}, provider={}）: 已更新 {updated_accounts} 个账号，保留 {skipped_accounts} 个账号",
                provider_filter.as_deref().unwrap_or("all")
            ),
        );
    }

    let distribution: Vec<Value> = enabled_proxies
        .iter()
        .map(|(pid, label)| {
            json!({
                "proxyId": pid,
                "label": label,
                "beforeCount": before_counts.get(pid).copied().unwrap_or(0),
                "afterCount": after_counts.get(pid).copied().unwrap_or(0),
                "addedCount": added_counts.get(pid).copied().unwrap_or(0),
            })
        })
        .collect();

    let mut out = json!({
        "dryRun": dry_run,
        "mode": mode,
        "provider": provider_filter.unwrap_or_else(|| "all".to_string()),
        "matchedAccounts": target_accounts.len(),
        "updatedAccounts": updated_accounts,
        "skippedAccounts": skipped_accounts,
        "proxyPoolEnabledCount": enabled_proxies.len(),
        "distribution": distribution,
    });
    if !dry_run {
        out["items"] = pool_payload(state)["items"].clone();
    }
    ok_json(out)
}
