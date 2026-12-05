use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, RwLock};

use serde_json::{json, Value};

use super::types::{json_of, QuotaSource};

#[derive(Clone, Debug, Default)]
pub struct SourceFacts {
    pub sources: Vec<QuotaSource>,
    pub remaining: Option<f64>,
    pub unlimited: bool,
    pub unit: String,
    pub query_config: String,
}

pub type Facts = HashMap<String, SourceFacts>;
pub type ArcFacts = HashMap<String, Arc<SourceFacts>>;

static SOURCES_GEN: AtomicU64 = AtomicU64::new(1);

fn slot() -> &'static RwLock<ArcFacts> {
    static FACTS: OnceLock<RwLock<ArcFacts>> = OnceLock::new();
    FACTS.get_or_init(|| RwLock::new(HashMap::new()))
}

pub fn generation() -> u64 {
    SOURCES_GEN.load(Ordering::Acquire)
}

pub fn facts() -> Facts {
    let guard = slot().read().unwrap_or_else(|e| e.into_inner());
    guard.iter().map(|(k, v)| (k.clone(), (**v).clone())).collect()
}

/// 单账号 O(1) 只读额度事实查询（并发读锁 + 仅增减引用计数，零全表深拷贝）。
pub fn fact_for_account(id: &str) -> Option<Arc<SourceFacts>> {
    if id.is_empty() {
        return None;
    }
    let guard = slot().read().unwrap_or_else(|e| e.into_inner());
    guard.get(id).cloned()
}

/// 批量只读快照（共享 `Arc<SourceFacts>`，避免克隆 `Vec<QuotaSource>`）。
pub fn snapshot_arcs() -> ArcFacts {
    slot().read().unwrap_or_else(|e| e.into_inner()).clone()
}

pub fn parse(usage: &Value) -> SourceFacts {
    let sources = usage.get("quotaSources").and_then(Value::as_array).map(|rows| {
        rows.iter().filter_map(|row| serde_json::from_value::<QuotaSource>(row.clone()).ok())
            .filter(|source| !source.id.is_empty() && source.id.len() <= 512).collect()
    }).unwrap_or_default();
    let (remaining, unlimited) = crate::server::core::usage_records::extract_remaining(usage);
    let unit = usage.get("unit").and_then(Value::as_str).unwrap_or_else(|| {
        if usage.get("totalLeft").is_some() { "积分" } else { "" }
    }).trim().to_string();
    SourceFacts { sources, remaining, unlimited, unit, query_config: String::new() }
}

pub fn note(id: &str, usage: &Value, query_config: &str) {
    let mut value = parse(usage);
    let rem = value.remaining;
    let unlimited = value.unlimited;
    value.query_config = query_config.to_string();
    {
        let mut facts = slot().write().unwrap_or_else(|e| e.into_inner());
        facts.insert(id.to_string(), Arc::new(value));
    }
    SOURCES_GEN.fetch_add(1, Ordering::Release);
    crate::server::core::upstream::scheduler_bridge::notify_global_quota_update(id, rem, unlimited);
}

pub fn current_for(account: &Value, facts: &SourceFacts) -> bool {
    facts.query_config.is_empty() || account.get("usageConfigKey").and_then(Value::as_str)
        .is_none_or(|key| key == facts.query_config)
}

pub fn reload() {
    let snapshot = crate::server::core::usage_records::cached_snapshot();
    let fresh: ArcFacts = snapshot
        .iter()
        .filter_map(|(id, row)| {
            row.usage.as_ref().map(|usage| {
                let mut facts = parse(usage);
                facts.query_config = row.query_config.clone();
                (id.clone(), Arc::new(facts))
            })
        })
        .collect();
    let mut facts = slot().write().unwrap_or_else(|e| e.into_inner());
    *facts = fresh;
    SOURCES_GEN.fetch_add(1, Ordering::Release);
}

pub fn rows_for(account: &Value, facts: &Facts) -> Value {
    let id = account.get("id").and_then(Value::as_str).unwrap_or("");
    let provider = crate::server::core::routing::provider_of(account);
    let record = facts.get(id).filter(|facts| current_for(account, facts));
    let sources = record.map(|facts| facts.sources.as_slice()).unwrap_or_default();
    let mut rows = json_of(&sources).as_array().cloned().unwrap_or_default();
    let has_balance = crate::server::core::usage_query::supports_usage_provider(provider);
    if has_balance {
        let unit = record.map(|facts| facts.unit.as_str()).filter(|unit| !unit.is_empty())
            .or_else(|| sources.iter().find(|source| source.id == "account").map(|source| source.unit.as_str()))
            .unwrap_or("");
        let credit = unit == "积分" || unit.eq_ignore_ascii_case("credits");
        let label = if credit { "总积分" } else { "账号主额度" };
        if let Some(account) = rows.iter_mut().find(|source| source.get("id").and_then(Value::as_str) == Some("account")) {
            if credit { account["label"] = json!(label); }
            account["unit"] = json!(unit);
        } else {
            rows.insert(0, json!({ "id": "account", "label": label, "provider": provider,
                "unit": unit, "remaining": record.and_then(|facts| facts.remaining),
                "unlimited": record.is_some_and(|facts| facts.unlimited) }));
        }
    }
    if provider == crate::server::core::account_store::codearts_accounts::CODEARTS_PROVIDER_ID {
        rows.retain(|source| source.get("id").and_then(Value::as_str) == Some("account")
            || source.get("unit").and_then(Value::as_str) == Some("积分"));
    } else {
        rows.push(json!({ "id": "local", "label": "本地用量保护", "provider": provider,
            "localOnly": true, "localEstimate": true }));
    }
    Value::Array(rows)
}

pub fn account_models(provider: &str) -> Vec<Value> {
    let models = if crate::server::core::custom_providers::is_custom_provider_id(provider) {
        crate::server::core::custom_providers::models_of(provider)
    } else {
        crate::server::core::providers::catalog::manifest_for_provider(provider)
    };
    models.iter().filter_map(|model| {
        let id = model.get("id").and_then(Value::as_str)?;
        Some(json!({ "id": id, "name": model.get("name").and_then(Value::as_str).unwrap_or(id) }))
    }).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fact_for_account_and_snapshot_arcs_share_single_entry() {
        assert!(fact_for_account("").is_none());
        let missing_id = "test-sources-missing-never-inserted";
        assert!(fact_for_account(missing_id).is_none());

        let id = "test-sources-rwlock-shared-1";
        note(id, &json!({ "totalLeft": 42.5 }), "cfg-a");
        let arc1 = fact_for_account(id).expect("inserted fact should be readable via O(1) lookup");
        assert_eq!(arc1.remaining, Some(42.5));
        assert_eq!(arc1.query_config, "cfg-a");

        let snap = snapshot_arcs();
        let arc_snap = snap.get(id).expect("snapshot_arcs should contain inserted fact");
        assert!(Arc::ptr_eq(&arc1, arc_snap), "snapshot_arcs must share Arc without deep-cloning");

        note(id, &json!({ "available": 7.0 }), "cfg-b");
        let arc2 = fact_for_account(id).expect("updated fact should overwrite previous entry");
        assert_eq!(arc2.remaining, Some(7.0));
        assert!(!arc2.unlimited);
        assert_eq!(arc2.query_config, "cfg-b");
        assert_eq!(facts().get(id).and_then(|f| f.remaining), Some(7.0));

        note(id, &json!({ "unlimited": true }), "cfg-c");
        let arc3 = fact_for_account(id).expect("unlimited update should succeed");
        assert_eq!(arc3.remaining, None);
        assert!(arc3.unlimited);
    }
}
