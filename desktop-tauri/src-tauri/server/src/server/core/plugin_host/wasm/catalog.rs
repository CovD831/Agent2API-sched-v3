use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{self, Write};
use std::sync::{Arc, Mutex, OnceLock};
use agent2api_provider_protocol as proto;
use futures::stream::{self, StreamExt};
use serde::Deserialize;
use serde_json::Value;

use crate::server::core::account_store::{plugin_accounts, AccountCatalog};
use crate::server::core::providers::adapter::ProviderAdapter;

const KEY: &str = "host.catalog.v1";
const MAX_ACCOUNT_CATALOG_BYTES: usize = 256 * 1024;
const CATALOG_REFRESH_CONCURRENCY: usize = 6;
const MAX_FAILURE_REASONS: usize = 10;
static GATE: Mutex<()> = Mutex::new(());
static BULK_REBUILDING: OnceLock<Mutex<HashMap<String, usize>>> = OnceLock::new();

fn bulk_rebuilding() -> &'static Mutex<HashMap<String, usize>> {
    BULK_REBUILDING.get_or_init(|| Mutex::new(HashMap::new()))
}

pub(crate) fn is_bulk_rebuilding(provider: &str) -> bool {
    bulk_rebuilding()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .get(provider)
        .is_some_and(|count| *count > 0)
}

struct BulkRebuildGuard {
    provider: String,
    finished: bool,
}

impl BulkRebuildGuard {
    fn enter(provider: &str) -> Self {
        let mut active = bulk_rebuilding()
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        *active.entry(provider.to_string()).or_insert(0) += 1;
        Self {
            provider: provider.to_string(),
            finished: false,
        }
    }

    fn finish(mut self) {
        self.release_and_rebuild();
        self.finished = true;
    }

    fn release_and_rebuild(&self) {
        let should_rebuild = {
            let mut active = bulk_rebuilding()
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            match active.get_mut(&self.provider) {
                Some(count) if *count > 1 => {
                    *count -= 1;
                    false
                }
                Some(_) => {
                    active.remove(&self.provider);
                    true
                }
                None => true,
            }
        };
        if should_rebuild {
            rebuild(&self.provider);
        }
    }
}

impl Drop for BulkRebuildGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.release_and_rebuild();
        }
    }
}

pub(crate) fn enabled(provider: &str) -> bool { super::has_capability(provider, "catalog.accounts.v1") }

// OfficeAce、ChatGLM、LobsterAI、Loomy 与 Tabbit 两站的官方目录控制展示，旧合法点名请求仍由上游判断；
// Tabbit 插件在本账号快照中解析 slug/display_name，宿主的 id-only 门不能拒绝合法展示名。
// Accio 两站由各自插件按当前账号目录严格解析 id/name/upstreamKey，宿主的 id-only 门不能拒绝合法别名。
// MonkeyCode 两站分别在当前账号快照中严格映射唯一 UUID，分页展示清单不授予任务来源。
// 千问两站分别展示完整 qwork 目录，由插件在原账号快照按 id/name/upstreamKey 解析并核对权益。
// ZCode 两站的客户端目录与赠送套餐模型只供各自账号展示，合法点名请求仍由原上游判断。
// 账号快照只负责聚合与隔离，其它提供商仍执行原有使用资格门。
fn enforces_permissions(provider: &str) -> bool { !matches!(provider, "officeace" | "chatglm" | "lobsterai" | "loomy" | "tabbit" | "tabbit-intl" | "accio" | "accio-cn" | "monkeycode" | "monkeycode-intl" | "qwenwork" | "qwenwork-intl" | "zcode" | "zcode-intl") && enabled(provider) }

pub(super) fn cached(provider: &str, account: &str) -> Result<Value, proto::WireError> {
    let store = plugin_accounts::shared().ok_or_else(|| super::error("账号存储尚未就绪"))?;
    let state = store.plugin_state(provider, account, KEY).map_err(super::error)?;
    Ok(state["value"].clone())
}

fn within_catalog_limit(value: &Value) -> bool {
    struct Budget {
        used: usize,
        limit: usize,
    }
    impl Write for Budget {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.used = self
                .used
                .checked_add(bytes.len())
                .filter(|used| *used <= self.limit)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "catalog limit"))?;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    serde_json::to_writer(Budget { used: 0, limit: MAX_ACCOUNT_CATALOG_BYTES }, value).is_ok()
}

fn validate_model_list(list: proto::ModelList) -> Result<proto::ModelList, proto::WireError> {
    if !list.meta.remote || list.meta.refreshed_at < 0 || list.models.len() > 4096
        || list.models.iter().any(|model| model["id"].as_str().is_none_or(|id| id.trim().is_empty() || id.len() > 512)) {
        return Err(super::errors::protocol());
    }
    Ok(list)
}

fn list(value: Value) -> Result<proto::ModelList, proto::WireError> {
    if !within_catalog_limit(&value) { return Err(super::error("账号目录超过大小限制")); }
    let list: proto::ModelList = serde_json::from_value(value).map_err(|_| super::errors::protocol())?;
    validate_model_list(list)
}

fn list_ref(value: &Value) -> Result<proto::ModelList, proto::WireError> {
    if !within_catalog_limit(value) { return Err(super::error("账号目录超过大小限制")); }
    let list = proto::ModelList::deserialize(value).map_err(|_| super::errors::protocol())?;
    validate_model_list(list)
}

/// 校验并解析单条账号的 `host.catalog.v1` 值（供 `AccountStore::catalog_cache` 增量缓存复用）。
pub(crate) fn parse_account_catalog(value: &Value) -> Option<proto::ModelList> {
    list_ref(value).ok()
}

pub(crate) fn save(provider: &str, account: &str, value: Value) -> Result<usize, proto::WireError> {
    let list = list(value)?;
    let count = {
        let _gate = GATE.lock().map_err(|_| super::error("目录写入不可用"))?;
        let store = plugin_accounts::shared().ok_or_else(|| super::error("账号存储尚未就绪"))?;
        let count = list.models.len();
        let old = store.plugin_state(provider, account, KEY).map_err(super::error)?;
        if old["value"]["meta"]["refreshed_at"].as_i64().is_some_and(|at| at > list.meta.refreshed_at) {
            return Ok(old["value"]["models"].as_array().map(Vec::len).unwrap_or(0));
        }
        let next = serde_json::to_value(&list).map_err(|_| super::errors::protocol())?;
        let result = store.plugin_state_compare_exchange(provider, account, KEY,
            old["revision"].as_u64().unwrap_or(0), 1, next).map_err(super::error)?;
        if result["updated"] != true { return Err(super::error("账号目录已被另一轮刷新，请重试")); }
        count
    };
    if !is_bulk_rebuilding(provider) {
        rebuild(provider);
    }
    Ok(count)
}

fn merge(target: &mut Value, source: &Value) {
    for key in ["supportsToolCall", "supportsImages", "supportsVideo", "supportsReasoning"] {
        if source[key] == true { target[key] = Value::Bool(true); }
    }
    for key in ["maxInputTokens", "maxOutputTokens"] {
        if let Some(value) = source[key].as_u64() {
            if value > target[key].as_u64().unwrap_or(0) { target[key] = Value::from(value); }
        }
    }
    if let Some(levels) = source["reasoningEffortLevels"].as_array() {
        let mut combined = target["reasoningEffortLevels"].as_array().cloned().unwrap_or_default();
        for level in levels { if !combined.contains(level) { combined.push(level.clone()); } }
        target["reasoningEffortLevels"] = Value::Array(combined);
    }
}

pub(crate) fn aggregate_account_catalogs(
    accounts: &BTreeMap<String, AccountCatalog>,
) -> proto::ModelList {
    let mut models = BTreeMap::new();
    let mut seen_lists = HashSet::new();
    let mut at = 0;
    for catalog in accounts.values() {
        at = at.max(catalog.refreshed_at);
        // 相同内容的模型列表已在 CatalogCache 中驻留为同一个 Arc<Vec<Value>>，跳过重复归并。
        if !seen_lists.insert(Arc::as_ptr(&catalog.models) as usize) {
            continue;
        }
        for model in catalog.models.iter() {
            if let Some(id) = model["id"].as_str() {
                let entry = models.entry(id.to_ascii_lowercase()).or_insert_with(|| model.clone());
                merge(entry, model);
            }
        }
    }
    proto::ModelList {
        models: models.into_values().collect(),
        meta: proto::CatalogMeta { remote: true, refreshed_at: at },
    }
}

pub(crate) fn aggregate_arc(provider: &str) -> Option<Arc<proto::ModelList>> {
    let store = plugin_accounts::shared()?;
    Some(store.provider_catalog(provider)?.aggregated.clone())
}

pub(crate) fn aggregate(provider: &str) -> Option<proto::ModelList> {
    aggregate_arc(provider).map(|list| (*list).clone())
}

pub(crate) fn rebuild(provider: &str) {
    if let Some(list) = aggregate(provider) { super::super::rpc_cache::set_remote(provider, list); }
}

pub(crate) fn route_allowed(account: &Value, model: &str) -> Option<bool> {
    let provider = account["provider"].as_str()?;
    if !enforces_permissions(provider) || model.is_empty() { return None; }
    let permissions = &account["pluginModelPermissions"];
    if permissions["known"] != true { return None; }
    Some(permissions["models"].as_array()?.iter().any(|id| id.as_str().is_some_and(|id| id.eq_ignore_ascii_case(model))))
}

pub(crate) fn allowed(provider: &str, account: &str, model: &str) -> Option<bool> {
    if !enforces_permissions(provider) || model.is_empty() { return None; }
    let store = plugin_accounts::shared()?;
    let snapshot = store.provider_catalog(provider)?;
    let list = snapshot.accounts.get(account)?;
    Some(list.models.iter().any(|entry| entry["id"].as_str().is_some_and(|id| id.eq_ignore_ascii_case(model))))
}

pub(crate) fn needs_permission_refresh(provider: &str, account: &str) -> bool {
    if !enforces_permissions(provider) || account.is_empty() {
        return false;
    }
    let Some(store) = plugin_accounts::shared() else {
        return false;
    };
    store
        .provider_catalog(provider)
        .is_none_or(|snapshot| !snapshot.accounts.contains_key(account))
}

pub(crate) async fn ensure(adapter: &super::super::RpcAdapter, account: &str, model: &str) -> Result<(), crate::server::errors::GatewayError> {
    if !enforces_permissions(adapter.provider_id()) { return Ok(()) }
    let store = plugin_accounts::shared().ok_or_else(|| crate::server::errors::GatewayError::with_status(503, "账号存储尚未就绪"))?;
    let refresh_detail = if allowed(adapter.provider_id(), account, model).is_none() {
        adapter.refresh_models(&store, account, false).await.message
    } else {
        None
    };
    match allowed(adapter.provider_id(), account, model) {
        Some(true) => Ok(()),
        Some(false) => Err(crate::server::errors::GatewayError::with_status(403, "当前账号没有该模型的使用权限")
            .with_code("account_model_unavailable")),
        None => {
            let detail = refresh_detail
                .as_deref()
                .map(str::trim)
                .filter(|text| !text.is_empty())
                .map(|text| {
                    let cleaned: String = text
                        .chars()
                        .map(|ch| if ch.is_control() { ' ' } else { ch })
                        .take(240)
                        .collect();
                    format!(
                        "当前账号的模型权限尚未取得，未使用其他账号的目录代替（{}）",
                        cleaned.trim()
                    )
                })
                .unwrap_or_else(|| {
                    "当前账号的模型权限尚未取得，未使用其他账号的目录代替".to_string()
                });
            Err(crate::server::errors::GatewayError::with_status(503, detail)
                .with_code("account_model_permissions_unknown"))
        }
    }
}

fn account_eligible_for_bulk_refresh(account: &Value) -> bool {
    account["enabled"].as_bool() != Some(false)
        && account["needsRelogin"].as_bool() != Some(true)
}

fn summarize_refresh_failures(failures: &[String]) -> Option<String> {
    if failures.is_empty() {
        return None;
    }
    let mut counts: HashMap<String, usize> = HashMap::new();
    for raw in failures {
        let trimmed = raw.trim();
        let reason = if trimmed.is_empty() { "未知错误" } else { trimmed };
        *counts.entry(reason.to_string()).or_insert(0) += 1;
    }
    let mut entries: Vec<(String, usize)> = counts.into_iter().collect();
    entries.sort_by(|a, b| Reverse(a.1).cmp(&Reverse(b.1)).then_with(|| a.0.cmp(&b.0)));

    let mut parts = Vec::with_capacity(entries.len().min(MAX_FAILURE_REASONS + 1));
    for (reason, count) in entries.iter().take(MAX_FAILURE_REASONS) {
        if *count > 1 {
            parts.push(format!("{reason} (×{count})"));
        } else {
            parts.push(reason.clone());
        }
    }
    if entries.len() > MAX_FAILURE_REASONS {
        let extra_kinds = entries.len() - MAX_FAILURE_REASONS;
        let extra_total: usize = entries[MAX_FAILURE_REASONS..].iter().map(|(_, c)| *c).sum();
        parts.push(format!("其余 {extra_kinds} 类共 {extra_total} 次失败"));
    }
    Some(format!(
        "部分账号目录未刷新（共 {} 次失败）：{}",
        failures.len(),
        parts.join("；")
    ))
}

pub(crate) async fn refresh_all(adapter: &super::super::RpcAdapter, force: bool) -> crate::server::core::providers::adapter::ModelRefreshOutcome {
    use crate::server::core::providers::adapter::ModelRefreshOutcome;
    let Some(store) = plugin_accounts::shared() else { return ModelRefreshOutcome::failed("账号存储尚未就绪") };
    let provider = adapter.provider_id();
    let eligible_ids: Vec<String> = store
        .maintenance_accounts_for_provider(provider)
        .into_iter()
        .filter(account_eligible_for_bulk_refresh)
        .filter_map(|account| {
            account["id"]
                .as_str()
                .filter(|id| !id.is_empty())
                .map(str::to_string)
        })
        .collect();
    if eligible_ids.is_empty() {
        let count = super::super::rpc_cache::models_for(provider)
            .map(|models| models.len())
            .unwrap_or(0);
        return ModelRefreshOutcome {
            refreshed: false,
            count,
            message: None,
        };
    }
    let bulk_guard = BulkRebuildGuard::enter(provider);
    let outcomes: Vec<ModelRefreshOutcome> = stream::iter(eligible_ids)
        .map(|id| {
            let store = store.clone();
            async move { adapter.refresh_models(&store, &id, force).await }
        })
        .buffer_unordered(CATALOG_REFRESH_CONCURRENCY)
        .collect()
        .await;
    let mut refreshed = false;
    let mut failures = Vec::new();
    for result in outcomes {
        refreshed |= result.refreshed;
        if let Some(message) = result.message {
            failures.push(message);
        }
    }
    bulk_guard.finish();
    if refreshed {
        crate::server::core::providers::adapter::seed_hidden_visibility_defaults();
    }
    let count = super::super::rpc_cache::models_for(provider).map(|models| models.len()).unwrap_or(0);
    ModelRefreshOutcome {
        refreshed,
        count,
        message: summarize_refresh_failures(&failures),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn bulk_refresh_skips_disabled_and_needs_relogin_accounts() {
        assert!(account_eligible_for_bulk_refresh(&json!({
            "id": "a1",
            "enabled": true,
            "needsRelogin": false,
        })));
        assert!(account_eligible_for_bulk_refresh(&json!({ "id": "a2" })));
        assert!(!account_eligible_for_bulk_refresh(&json!({
            "id": "a3",
            "enabled": false,
            "needsRelogin": false,
        })));
        assert!(!account_eligible_for_bulk_refresh(&json!({
            "id": "a4",
            "enabled": true,
            "needsRelogin": true,
        })));
    }

    #[test]
    fn bulk_rebuild_guard_suppresses_nested_rebuilds_until_last_drop() {
        let provider = "test-bulk-rebuild-guard-provider";
        assert!(!is_bulk_rebuilding(provider));
        let outer = BulkRebuildGuard::enter(provider);
        assert!(is_bulk_rebuilding(provider));
        {
            let inner = BulkRebuildGuard::enter(provider);
            assert!(is_bulk_rebuilding(provider));
            drop(inner);
        }
        assert!(is_bulk_rebuilding(provider));
        outer.finish();
        assert!(!is_bulk_rebuilding(provider));
    }

    #[test]
    fn summarize_refresh_failures_deduplicates_sorts_and_caps() {
        assert_eq!(summarize_refresh_failures(&[]), None);

        let repeated = vec![
            "HTTP 418 CloudWAF".to_string(),
            "STS5.1806".to_string(),
            "HTTP 418 CloudWAF".to_string(),
            "  HTTP 418 CloudWAF  ".to_string(),
            "timeout".to_string(),
        ];
        let summary = summarize_refresh_failures(&repeated).unwrap();
        assert_eq!(
            summary,
            "部分账号目录未刷新（共 5 次失败）：HTTP 418 CloudWAF (×3)；STS5.1806；timeout"
        );

        let mut many = Vec::new();
        for idx in 0..13 {
            many.push(format!("err-{idx:02}"));
        }
        let capped = summarize_refresh_failures(&many).unwrap();
        assert!(capped.contains("共 13 次失败"));
        assert!(capped.contains("其余 3 类共 3 次失败"));
    }
}
