//! GET /api/governance + PUT /api/governance/{key}
//!
//! Management API for runtime hot-reloading SQLite `kv` governance policies:
//! - `accountDailyCap` (legacy fallback: `officeaceDailyCap`)
//! - `providerShareTarget` (legacy fallback: `officeaceShareTarget`)
//! - `accountSleepShift`
//! - `accountUsageRhythm`
//! - `accountPoolTiers`
//!
//! Writes persist directly to SQLite `kv` and immediately invalidate the owning controller's
//! 5s `KvHotConfig` cache so changes take effect on the very next scheduled request.

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::response::Response;
use rusqlite::OptionalExtension;
use serde_json::{json, Value};

use crate::server::core::governance::daily_cap::{KEY_DAILY_CAP, LEGACY_KEY_DAILY_CAP};
use crate::server::core::governance::pool_tiers::KEY_ACCOUNT_POOL_TIERS;
use crate::server::core::governance::share_regulator::{KEY_SHARE_TARGET, LEGACY_KEY_SHARE_TARGET};
use crate::server::core::governance::sleep_shift::KEY_ACCOUNT_SLEEP_SHIFT;
use crate::server::core::governance::usage_rhythm::KEY_ACCOUNT_USAGE_RHYTHM;
use crate::server::db::Db;
use crate::server::errors::management_error;
use crate::server::http::{ok_json, parse_body};
use crate::server::logging;
use crate::server::ServerState;

struct GovernanceSpec {
    primary: &'static str,
    legacy: &'static [&'static str],
    allow_scalar: bool,
}

const SPECS: &[GovernanceSpec] = &[
    GovernanceSpec {
        primary: KEY_DAILY_CAP,
        legacy: &[LEGACY_KEY_DAILY_CAP],
        allow_scalar: true,
    },
    GovernanceSpec {
        primary: KEY_SHARE_TARGET,
        legacy: &[LEGACY_KEY_SHARE_TARGET],
        allow_scalar: false,
    },
    GovernanceSpec {
        primary: KEY_ACCOUNT_SLEEP_SHIFT,
        legacy: &[],
        allow_scalar: false,
    },
    GovernanceSpec {
        primary: KEY_ACCOUNT_USAGE_RHYTHM,
        legacy: &[],
        allow_scalar: false,
    },
    GovernanceSpec {
        primary: KEY_ACCOUNT_POOL_TIERS,
        legacy: &[],
        allow_scalar: false,
    },
];

fn find_spec(key: &str) -> Option<&'static GovernanceSpec> {
    SPECS.iter().find(|spec| spec.primary == key)
}

fn read_kv_text(db: &Db, key: &str) -> Option<String> {
    db.with_read(|conn| {
        conn.query_row("SELECT value FROM kv WHERE key = ?1", [key], |row| {
            row.get::<_, String>(0)
        })
        .optional()
        .ok()
        .flatten()
    })
    .flatten()
    .map(|raw| raw.trim().to_string())
    .filter(|trimmed| !trimmed.is_empty())
}

fn read_spec_raw(db: Option<&Db>, spec: &GovernanceSpec) -> (Value, Option<&'static str>) {
    let Some(db) = db else {
        return (Value::Null, None);
    };
    if let Some(text) = read_kv_text(db, spec.primary) {
        let parsed = serde_json::from_str::<Value>(&text).unwrap_or(Value::String(text));
        return (parsed, Some(spec.primary));
    }
    for &legacy in spec.legacy {
        if let Some(text) = read_kv_text(db, legacy) {
            let parsed = serde_json::from_str::<Value>(&text).unwrap_or(Value::String(text));
            return (parsed, Some(legacy));
        }
    }
    (Value::Null, None)
}

fn write_kv_spec(db: &Db, spec: &GovernanceSpec, value: &Value) -> Result<(), String> {
    if value.is_null() {
        db.with(|conn| -> Result<(), String> {
            conn.execute("DELETE FROM kv WHERE key = ?1", [spec.primary])
                .map_err(|e| format!("清理 {} 失败: {e}", spec.primary))?;
            for &legacy in spec.legacy {
                conn.execute("DELETE FROM kv WHERE key = ?1", [legacy])
                    .map_err(|e| format!("清理旧键 {legacy} 失败: {e}"))?;
            }
            Ok(())
        })
        .ok_or_else(|| "治理配置数据库不可用".to_string())??;
        return Ok(());
    }
    let encoded = serde_json::to_string(value)
        .map_err(|e| format!("编码治理配置 {} 失败: {e}", spec.primary))?;
    if encoded.len() > 256 * 1024 {
        return Err("治理配置内容过大（上限 256 KiB）".to_string());
    }
    db.with(|conn| -> Result<(), String> {
        conn.execute(
            "INSERT INTO kv (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            rusqlite::params![spec.primary, encoded],
        )
        .map(|_| ())
        .map_err(|e| format!("保存 {} 失败: {e}", spec.primary))
    })
    .ok_or_else(|| "治理配置数据库不可用".to_string())??;
    Ok(())
}

fn invalidate_controller(state: &ServerState, primary_key: &str) {
    let gov = state.governance();
    match primary_key {
        KEY_DAILY_CAP => gov.daily_cap.invalidate(),
        KEY_SHARE_TARGET => gov.share_regulator.invalidate(),
        KEY_ACCOUNT_SLEEP_SHIFT => gov.sleep_shift.invalidate(),
        KEY_ACCOUNT_USAGE_RHYTHM => gov.usage_rhythm.invalidate(),
        KEY_ACCOUNT_POOL_TIERS => gov.pool_tiers.invalidate(),
        _ => {}
    }
}

fn governance_payload(state: &ServerState) -> Value {
    let now = logging::now_ms();
    let gov = state.governance();
    let db = gov.daily_cap.db();
    let snapshot = state.store().routing_snapshot();
    let probe = gov.probe_summary(&snapshot, now);

    let mut configs = serde_json::Map::new();
    for spec in SPECS {
        let (raw_val, source_key) = read_spec_raw(db, spec);
        let effective = match spec.primary {
            KEY_DAILY_CAP => gov.daily_cap.config_probe_json(now),
            KEY_SHARE_TARGET => gov.share_regulator.config_probe_json(now),
            KEY_ACCOUNT_SLEEP_SHIFT => gov.sleep_shift.config_probe_json(now),
            KEY_ACCOUNT_USAGE_RHYTHM => gov.usage_rhythm.config_probe_json(now),
            KEY_ACCOUNT_POOL_TIERS => gov.pool_tiers.config_probe_json(now),
            _ => Value::Null,
        };
        let active = effective
            .get("enabled")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        configs.insert(
            spec.primary.to_string(),
            json!({
                "key": spec.primary,
                "sourceKey": source_key,
                "isLegacy": source_key.is_some_and(|k| k != spec.primary),
                "active": active,
                "value": raw_val,
                "effective": effective,
            }),
        );
    }

    json!({
        "configs": configs,
        "providers": probe.get("providers").cloned().unwrap_or_else(|| json!({})),
    })
}

/// GET /api/governance
pub async fn get_governance(State(state): State<ServerState>) -> Response {
    match tokio::task::spawn_blocking(move || governance_payload(&state)).await {
        Ok(value) => ok_json(value),
        Err(error) => management_error(500, format!("读取治理配置失败: {error}")),
    }
}

/// PUT /api/governance/{key}
pub async fn put_governance(
    State(state): State<ServerState>,
    Path(key): Path<String>,
    body: Bytes,
) -> Response {
    let key = key.trim().to_string();
    let Some(spec) = find_spec(&key) else {
        return management_error(
            400,
            format!(
                "不支持的治理配置键「{key}」（仅支持 accountDailyCap / providerShareTarget / accountSleepShift / accountUsageRhythm / accountPoolTiers）"
            ),
        );
    };
    let payload = match parse_body(&body) {
        Ok(value) => value,
        Err(error) => return management_error(400, error.message),
    };
    let Some(obj) = payload.as_object() else {
        return management_error(400, "请求体必须是 JSON 对象（格式：{\"value\": {...} | null}）");
    };
    let Some(value) = obj.get("value").cloned() else {
        return management_error(400, "缺少 value 字段");
    };
    let valid_shape = match &value {
        Value::Null | Value::Object(_) => true,
        Value::Number(_) if spec.allow_scalar => true,
        _ => false,
    };
    if !valid_shape {
        return management_error(
            400,
            format!("治理配置 {} 的 value 必须是 JSON 对象或 null", spec.primary),
        );
    }

    match tokio::task::spawn_blocking(move || -> Result<Value, (i32, String)> {
        let Some(db) = state.governance().daily_cap.db() else {
            return Err((500, "治理配置数据库未就绪".to_string()));
        };
        write_kv_spec(db, spec, &value).map_err(|msg| (500, msg))?;
        invalidate_controller(&state, spec.primary);
        logging::log(
            "[Governance]",
            &format!(
                "✅ 治理配置 {} 已{}",
                spec.primary,
                if value.is_null() { "清空关闭" } else { "更新并立即热生效" }
            ),
        );
        Ok(governance_payload(&state))
    })
    .await
    {
        Ok(Ok(data)) => ok_json(data),
        Ok(Err((status, msg))) => management_error(status, msg),
        Err(error) => management_error(500, format!("保存治理配置失败: {error}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn find_spec_only_allows_known_governance_keys() {
        assert!(find_spec(KEY_DAILY_CAP).is_some());
        assert!(find_spec(KEY_SHARE_TARGET).is_some());
        assert!(find_spec(KEY_ACCOUNT_SLEEP_SHIFT).is_some());
        assert!(find_spec(KEY_ACCOUNT_USAGE_RHYTHM).is_some());
        assert!(find_spec(KEY_ACCOUNT_POOL_TIERS).is_some());
        assert!(find_spec("apiKeys").is_none());
        assert!(find_spec("proxyPool").is_none());
        assert!(find_spec("").is_none());
    }
}
