use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, OnceLock};

use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::{json, Value};

use super::{database, TaskState};
use crate::server::db::Db;
use crate::server::logging;

const KV_KEY: &str = "backgroundTaskState";
// 本机诊断快照不参与配置或云同步；只保留最近一次，避免无限增长。
const RECOVERY_KEY: &str = "backgroundTaskStateRecovery";

type States = HashMap<String, TaskState>;

struct CachedStates {
    db_ptr: usize,
    states: States,
    dirty_keys: HashSet<String>,
    last_flushed_ms: i64,
}

static CACHE: OnceLock<Mutex<Option<CachedStates>>> = OnceLock::new();
static FLUSH_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

fn cache_slot() -> &'static Mutex<Option<CachedStates>> {
    CACHE.get_or_init(|| Mutex::new(None))
}

fn flush_lock() -> &'static Mutex<()> {
    FLUSH_LOCK.get_or_init(|| Mutex::new(()))
}

#[derive(Default)]
struct StoredStates {
    states: States,
    damaged: Option<Damage>,
    legacy_kv_present: bool,
    migrated_keys: HashSet<String>,
}

struct Damage {
    raw: String,
    error: String,
}

fn read_states(conn: &Connection) -> Result<StoredStates, String> {
    let mut states = States::new();
    {
        let mut stmt = conn
            .prepare("SELECT key, value FROM background_task_states")
            .map_err(|error| format!("读取任务状态表失败: {error}"))?;
        let rows = stmt
            .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
            .map_err(|error| format!("查询任务状态表失败: {error}"))?;
        for row in rows {
            let (key, raw) = row.map_err(|error| format!("读取任务状态行失败: {error}"))?;
            if let Ok(state) = serde_json::from_str::<TaskState>(&raw) {
                states.insert(key, state);
            }
        }
    }

    let legacy_text: Option<String> = conn
        .query_row("SELECT value FROM kv WHERE key = ?1", [KV_KEY], |row| row.get(0))
        .optional()
        .map_err(|error| format!("读取旧任务状态失败: {error}"))?;

    let mut legacy_kv_present = false;
    let mut damaged = None;
    let mut migrated_keys = HashSet::new();

    if let Some(text) = legacy_text {
        legacy_kv_present = true;
        let legacy_states = match serde_json::from_str::<States>(&text) {
            Ok(parsed) => parsed,
            Err(error) => {
                let recovered = match serde_json::from_str::<serde_json::Map<String, Value>>(&text) {
                    Ok(entries) => entries
                        .into_iter()
                        .filter_map(|(key, value)| {
                            serde_json::from_value::<TaskState>(value)
                                .ok()
                                .map(|state| (key, state))
                        })
                        .collect(),
                    Err(_) => States::new(),
                };
                damaged = Some(Damage {
                    raw: text,
                    error: error.to_string(),
                });
                recovered
            }
        };
        for (key, state) in legacy_states {
            if !states.contains_key(&key) {
                migrated_keys.insert(key.clone());
                states.insert(key, state);
            }
        }
    }

    for (key, state) in &mut states {
        if source_managed(key) && state.use_source_backoff() {
            migrated_keys.insert(key.clone());
        }
    }

    Ok(StoredStates {
        states,
        damaged,
        legacy_kv_present,
        migrated_keys,
    })
}

fn source_managed(key: &str) -> bool {
    ["updateCheck:", "pluginCatalog:", "pluginRequirement:", "pluginGithub:"]
        .iter()
        .any(|prefix| key.starts_with(prefix))
}

fn write_dirty_entries(
    conn: &Connection,
    entries: &[(&str, &TaskState)],
    now: i64,
) -> Result<(), String> {
    if entries.is_empty() {
        return Ok(());
    }
    let mut stmt = conn
        .prepare_cached(
            "INSERT INTO background_task_states (key, value, updated_at) VALUES (?1, ?2, ?3)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
        )
        .map_err(|error| format!("准备任务状态写入失败: {error}"))?;
    for (key, state) in entries {
        let text =
            serde_json::to_string(state).map_err(|error| format!("编码任务状态失败: {error}"))?;
        stmt.execute(params![key, text, now])
            .map_err(|error| format!("保存任务状态失败: {error}"))?;
    }
    Ok(())
}

fn preserve_damage(tx: &Transaction<'_>, stored: &StoredStates) -> Result<Option<String>, String> {
    let Some(damage) = &stored.damaged else {
        return Ok(None);
    };
    let snapshot = serde_json::to_string(&json!({
        "recoveredAt": logging::now_ms(),
        "error": damage.error,
        "raw": damage.raw,
        "retainedTasks": stored.states.len(),
    }))
    .map_err(|error| format!("编码损坏任务状态备份失败: {error}"))?;
    tx.execute(
        "INSERT INTO kv (key, value) VALUES (?1, ?2)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        params![RECOVERY_KEY, snapshot],
    )
    .map_err(|error| format!("备份损坏任务状态失败，未重置原数据: {error}"))?;
    Ok(Some(format!(
        "后台任务状态格式异常，已自动恢复，保留 {} 条有效任务；原文已备份至 kv.{RECOVERY_KEY}",
        stored.states.len(),
    )))
}

fn log_recovery(message: Option<String>) {
    if let Some(message) = message {
        logging::log_with_level("[Tasks]", &message, "warn");
    }
}

fn load_from_db(db: &Db) -> Result<(States, Option<String>), String> {
    let stored = db
        .with(read_states)
        .ok_or_else(|| "任务状态数据库不可用".to_string())??;
    if stored.damaged.is_none() && !stored.legacy_kv_present && stored.migrated_keys.is_empty() {
        return Ok((stored.states, None));
    }
    let now = logging::now_ms();
    db.with_mut(|conn| {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| format!("锁定任务状态失败: {error}"))?;
        // 读锁交还后其他实例可能已修复或更新，必须在写事务内重新读取。
        let stored = read_states(&tx)?;
        let recovered = preserve_damage(&tx, &stored)?;
        if !stored.migrated_keys.is_empty() {
            let entries: Vec<(&str, &TaskState)> = stored
                .migrated_keys
                .iter()
                .filter_map(|key| stored.states.get(key).map(|state| (key.as_str(), state)))
                .collect();
            write_dirty_entries(&tx, &entries, now)?;
        }
        if stored.legacy_kv_present {
            tx.execute("DELETE FROM kv WHERE key = ?1", [KV_KEY])
                .map_err(|error| format!("清理旧任务状态大键失败: {error}"))?;
        }
        tx.commit().map_err(|error| format!("提交任务状态失败: {error}"))?;
        Ok::<_, String>((stored.states, recovered))
    })
    .ok_or_else(|| "任务状态数据库不可用".to_string())?
}

fn ensure_cache_loaded(db: &Db) -> Result<(), String> {
    let db_ptr = db as *const Db as usize;
    {
        let guard = cache_slot().lock().unwrap_or_else(|e| e.into_inner());
        if guard.as_ref().is_some_and(|c| c.db_ptr == db_ptr) {
            return Ok(());
        }
    }
    let (states, recovered) = load_from_db(db)?;
    {
        let mut guard = cache_slot().lock().unwrap_or_else(|e| e.into_inner());
        if !guard.as_ref().is_some_and(|c| c.db_ptr == db_ptr) {
            *guard = Some(CachedStates {
                db_ptr,
                states,
                dirty_keys: HashSet::new(),
                last_flushed_ms: logging::now_ms(),
            });
        }
    }
    log_recovery(recovered);
    Ok(())
}

pub(super) fn read_all() -> Result<States, String> {
    let db = database()?;
    ensure_cache_loaded(db)?;
    let db_ptr = db as *const Db as usize;
    let guard = cache_slot().lock().unwrap_or_else(|e| e.into_inner());
    Ok(guard
        .as_ref()
        .filter(|c| c.db_ptr == db_ptr)
        .map(|c| c.states.clone())
        .unwrap_or_default())
}

pub(super) fn read_one(key: &str) -> Result<TaskState, String> {
    let db = database()?;
    ensure_cache_loaded(db)?;
    let db_ptr = db as *const Db as usize;
    let guard = cache_slot().lock().unwrap_or_else(|e| e.into_inner());
    Ok(guard
        .as_ref()
        .filter(|c| c.db_ptr == db_ptr)
        .and_then(|c| c.states.get(key))
        .cloned()
        .unwrap_or_default())
}

pub(super) fn change(
    key: &str,
    mutate: impl FnOnce(&mut TaskState),
) -> Result<TaskState, String> {
    let db = database()?;
    ensure_cache_loaded(db)?;
    let db_ptr = db as *const Db as usize;
    let now = logging::now_ms();
    let high_freq_account_task = key.starts_with("pluginTask:");
    let critical_key = !high_freq_account_task
        && (key.starts_with("pluginTaskBatch:")
            || key.starts_with("updateCheck:")
            || key == "credentialMaintenance"
            || key.starts_with("modelRefresh:")
            || key.starts_with("pluginCatalog:"));
    let flush_interval_ms = if high_freq_account_task { 30_000 } else { 2_000 };

    let (result, should_flush) = {
        let mut guard = cache_slot().lock().unwrap_or_else(|e| e.into_inner());
        let cached = guard
            .as_mut()
            .filter(|c| c.db_ptr == db_ptr)
            .ok_or_else(|| "任务状态缓存未就绪".to_string())?;
        let state = cached.states.entry(key.to_string()).or_default();
        if source_managed(key) {
            state.use_source_backoff();
        }
        mutate(state);
        let result = state.clone();
        cached.dirty_keys.insert(key.to_string());
        let flush = critical_key || now.saturating_sub(cached.last_flushed_ms) >= flush_interval_ms;
        (result, flush)
    };

    if should_flush {
        let _flush_guard = flush_lock().lock().unwrap_or_else(|e| e.into_inner());
        let batch: Vec<(String, TaskState)> = {
            let mut guard = cache_slot().lock().unwrap_or_else(|e| e.into_inner());
            if let Some(cached) = guard
                .as_mut()
                .filter(|c| c.db_ptr == db_ptr && !c.dirty_keys.is_empty())
            {
                let keys: Vec<String> = cached.dirty_keys.drain().collect();
                cached.last_flushed_ms = logging::now_ms();
                keys.into_iter()
                    .filter_map(|k| cached.states.get(&k).cloned().map(|s| (k, s)))
                    .collect()
            } else {
                Vec::new()
            }
        };
        if !batch.is_empty() {
            let flush_now = logging::now_ms();
            let write_result = db
                .with_mut(|conn| {
                    let tx = conn
                        .transaction_with_behavior(TransactionBehavior::Immediate)
                        .map_err(|error| format!("锁定任务状态失败: {error}"))?;
                    let refs: Vec<(&str, &TaskState)> = batch
                        .iter()
                        .map(|(k, s)| (k.as_str(), s))
                        .collect();
                    write_dirty_entries(&tx, &refs, flush_now)?;
                    tx.commit().map_err(|error| format!("提交任务状态失败: {error}"))?;
                    Ok::<_, String>(())
                })
                .ok_or_else(|| "任务状态数据库不可用".to_string())
                .and_then(|inner| inner);
            if let Err(err) = write_result {
                let mut guard = cache_slot().lock().unwrap_or_else(|e| e.into_inner());
                if let Some(cached) = guard.as_mut().filter(|c| c.db_ptr == db_ptr) {
                    for (k, _) in batch {
                        cached.dirty_keys.insert(k);
                    }
                }
                return Err(err);
            }
        }
    }

    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migrates_legacy_kv_blob_into_per_key_table_and_deletes_kv_key() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("task-state-migrate.db")).unwrap();
        let mut legacy = HashMap::new();
        legacy.insert(
            "pluginCatalog:official:stable".to_string(),
            TaskState {
                last_run_at: 1000,
                value: Some(json!({ "plugins": ["a", "b"] })),
                ..TaskState::default()
            },
        );
        legacy.insert(
            "pluginTask:codearts:usage:acc1".to_string(),
            TaskState {
                last_run_at: 2000,
                ..TaskState::default()
            },
        );
        db.with_mut(|conn| {
            conn.execute(
                "INSERT INTO kv (key, value) VALUES (?1, ?2)",
                params![KV_KEY, serde_json::to_string(&legacy).unwrap()],
            )
            .unwrap();
        })
        .unwrap();

        let (states, recovered) = load_from_db(&db).unwrap();
        assert!(recovered.is_none());
        assert_eq!(states.len(), 2);
        assert_eq!(states["pluginTask:codearts:usage:acc1"].last_run_at, 2000);

        let (kv_left, table_rows): (i64, i64) = db
            .with(|conn| {
                let kv_left: i64 = conn
                    .query_row("SELECT COUNT(*) FROM kv WHERE key = ?1", [KV_KEY], |r| r.get(0))
                    .unwrap();
                let table_rows: i64 = conn
                    .query_row("SELECT COUNT(*) FROM background_task_states", [], |r| r.get(0))
                    .unwrap();
                (kv_left, table_rows)
            })
            .unwrap();
        assert_eq!(kv_left, 0, "legacy kv.backgroundTaskState blob must be removed after migration");
        assert_eq!(table_rows, 2, "each task key must occupy its own row");
    }

    #[test]
    fn dirty_key_write_only_touches_modified_rows() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("task-state-dirty.db")).unwrap();
        let s1 = TaskState {
            last_run_at: 10,
            ..TaskState::default()
        };
        let s2 = TaskState {
            last_run_at: 20,
            ..TaskState::default()
        };
        db.with_mut(|conn| {
            write_dirty_entries(conn, &[("k1", &s1), ("k2", &s2)], 1_000).unwrap();
            let s2_updated = TaskState {
                last_run_at: 30,
                ..TaskState::default()
            };
            write_dirty_entries(conn, &[("k2", &s2_updated)], 5_000).unwrap();
        })
        .unwrap();

        let (t1, t2): (i64, i64) = db
            .with(|conn| {
                let t1: i64 = conn
                    .query_row(
                        "SELECT updated_at FROM background_task_states WHERE key = 'k1'",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap();
                let t2: i64 = conn
                    .query_row(
                        "SELECT updated_at FROM background_task_states WHERE key = 'k2'",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap();
                (t1, t2)
            })
            .unwrap();
        assert_eq!(t1, 1_000, "untouched row must not be rewritten");
        assert_eq!(t2, 5_000, "dirty row must be updated");
    }
}
