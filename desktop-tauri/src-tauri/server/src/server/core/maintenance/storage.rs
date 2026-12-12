use std::sync::OnceLock;
use std::time::{Duration, Instant};

use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

use crate::server::db::Db;
use crate::server::logging;

use super::types::{self, Detail, Item, Query, Run};

pub const RETENTION_DAYS: i64 = 30;
pub const MAX_RECORDS: i64 = 2000;
const PRUNE_SKIPPED_ITEM_THRESHOLD: usize = 200;
const RETENTION_DELETE_BATCH_LIMIT: i64 = 16;
static DB: OnceLock<Option<Db>> = OnceLock::new();
const COLUMNS: &str = "id, task_id, source, retry_of, started_at, finished_at, status, refreshed, skipped, failed, total, error, metadata, duration_ms";

pub fn install(db: Option<Db>) {
    let _ = DB.set(db);
}

fn database() -> Result<&'static Db, String> {
    DB.get()
        .and_then(Option::as_ref)
        .ok_or_else(|| "维护记录数据库不可用".to_string())
}

fn sql<T>(result: rusqlite::Result<T>) -> Result<T, String> {
    result.map_err(|error| format!("维护记录读写失败：{error}"))
}

fn should_omit_skipped_items(task_id: &str, source: &str, total_items: usize) -> bool {
    task_id == super::CREDENTIAL
        && source == "automatic"
        && total_items > PRUNE_SKIPPED_ITEM_THRESHOLD
}

pub struct Recorder {
    pub run: Run,
    db: Db,
    clock: Instant,
    heartbeat: tokio::task::JoinHandle<()>,
    failure: Option<String>,
    finished: bool,
}

impl Recorder {
    pub fn start(task_id: &str, source: &str, retry_of: Option<&str>) -> Result<Self, String> {
        let db = database()?.clone();
        Self::start_with_db(db, task_id, source, retry_of)
    }

    fn start_with_db(
        db: Db,
        task_id: &str,
        source: &str,
        retry_of: Option<&str>,
    ) -> Result<Self, String> {
        let now = logging::now_ms();
        let mut random = [0_u8; 12];
        getrandom::getrandom(&mut random).map_err(|error| format!("无法创建维护记录：{error}"))?;
        let id = format!(
            "{now}-{}",
            random
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        );
        let run = Run {
            id,
            task_id: task_id.to_string(),
            source: source.to_string(),
            retry_of: retry_of.map(str::to_string),
            started_at: now,
            finished_at: None,
            duration_ms: None,
            status: "running".to_string(),
            refreshed: 0,
            skipped: 0,
            failed: 0,
            total: 0,
            error: None,
            metadata: None,
        };
        db.with(|conn| sql(conn.execute(
            "INSERT INTO maintenance_runs (id, task_id, source, retry_of, started_at, heartbeat_at, status) VALUES (?1, ?2, ?3, ?4, ?5, ?5, 'running')",
            params![run.id, run.task_id, run.source, run.retry_of, now],
        ))).ok_or_else(|| "维护记录数据库繁忙".to_string())??;
        let run_id = run.id.clone();
        let heartbeat_db = db.clone();
        let heartbeat = crate::spawn_task(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(30)).await;
                let db_for_update = heartbeat_db.clone();
                let run_id_for_update = run_id.clone();
                let result = tokio::task::spawn_blocking(move || {
                    db_for_update.with(|conn| {
                        conn.execute(
                            "UPDATE maintenance_runs SET heartbeat_at=?2 WHERE id=?1 AND status='running'",
                            params![run_id_for_update, logging::now_ms()],
                        )
                    })
                })
                .await;
                if matches!(result, Ok(Some(Ok(0)))) {
                    break;
                }
            }
        });
        Ok(Self {
            run,
            db,
            clock: Instant::now(),
            heartbeat,
            failure: None,
            finished: false,
        })
    }

    pub async fn finish_async(
        self,
        results: Vec<Item>,
        metadata: Option<Item>,
    ) -> Result<Detail, String> {
        tokio::task::spawn_blocking(move || self.finish(results, metadata))
            .await
            .map_err(|error| {
                types::safe_message(&format!(
                    "维护已执行，但结果保存任务异常终止：{error}；请勿因记录失败反复执行"
                ))
            })?
    }

    pub fn finish(mut self, results: Vec<Item>, metadata: Option<Item>) -> Result<Detail, String> {
        self.failure =
            Some("维护已执行，但完整结果未能保存；请先核对账号状态，不要反复执行".to_string());
        let (refreshed, skipped, failed) = types::summary(&results);
        self.run.finished_at = Some(logging::now_ms());
        self.run.duration_ms = Some(self.clock.elapsed().as_millis().min(i64::MAX as u128) as i64);
        self.run.status = types::status(refreshed, failed, metadata.as_ref()).to_string();
        self.run.refreshed = refreshed;
        self.run.skipped = skipped;
        self.run.failed = failed;
        self.run.total = results.len();
        self.run.metadata = metadata;
        let encoded_metadata = self
            .run
            .metadata
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|error| error.to_string())?;
        let omit_skipped =
            should_omit_skipped_items(&self.run.task_id, &self.run.source, results.len());
        let persisted_items = results
            .iter()
            .enumerate()
            .filter(|(_, item)| !omit_skipped || item.status != "skipped")
            .map(|(position, item)| {
                serde_json::to_string(item)
                    .map(|data| (position, item, data))
                    .map_err(|error| error.to_string())
            })
            .collect::<Result<Vec<_>, _>>()?;
        let result = self.db.with_mut(|conn| -> Result<(), String> {
            let tx = sql(conn.transaction())?;
            if !persisted_items.is_empty() {
                let mut insert_item = sql(tx.prepare(
                    "INSERT INTO maintenance_items (run_id, position, provider, account_id, account_name, status, data) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                ))?;
                for (position, item, data) in &persisted_items {
                    sql(insert_item.execute(params![
                        self.run.id,
                        *position as i64,
                        item.provider,
                        item.account_id,
                        item.account_name,
                        item.status,
                        data
                    ]))?;
                }
            }
            sql(tx.execute(
                "UPDATE maintenance_runs SET finished_at=?2, status=?3, refreshed=?4, skipped=?5, failed=?6, total=?7, metadata=?8, duration_ms=?9, error=NULL WHERE id=?1",
                params![self.run.id, self.run.finished_at, self.run.status, refreshed as i64, skipped as i64, failed as i64, results.len() as i64, encoded_metadata, self.run.duration_ms],
            ))?;
            recover_interrupted(&tx)?;
            let cutoff = logging::now_ms().saturating_sub(RETENTION_DAYS * 86_400_000);
            let expired_run_ids = {
                let mut stmt = sql(tx.prepare(
                    "SELECT id FROM maintenance_runs WHERE status != 'running' AND (started_at < ?1 OR id IN (SELECT id FROM maintenance_runs WHERE status != 'running' ORDER BY started_at DESC, id DESC LIMIT -1 OFFSET ?2)) ORDER BY started_at ASC, id ASC LIMIT ?3",
                ))?;
                let rows = sql(stmt.query_map(
                    params![cutoff, MAX_RECORDS, RETENTION_DELETE_BATCH_LIMIT],
                    |row| row.get::<_, String>(0),
                ))?;
                sql(rows.collect::<rusqlite::Result<Vec<_>>>())?
            };
            if !expired_run_ids.is_empty() {
                let mut del_items = sql(tx.prepare("DELETE FROM maintenance_items WHERE run_id = ?1"))?;
                let mut del_run = sql(tx.prepare("DELETE FROM maintenance_runs WHERE id = ?1"))?;
                for run_id in &expired_run_ids {
                    sql(del_items.execute(params![run_id]))?;
                    sql(del_run.execute(params![run_id]))?;
                }
            }
            sql(tx.commit())
        }).ok_or_else(|| "维护记录数据库繁忙".to_string()).and_then(|result| result);
        if let Err(error) = result {
            let message = types::safe_message(&format!(
                "维护已执行，但结果保存失败：{error}；请勿因记录失败反复执行"
            ));
            self.failure = Some(message.clone());
            return Err(message);
        }
        self.heartbeat.abort();
        self.finished = true;
        Ok(Detail {
            run: self.run.clone(),
            results,
        })
    }
}

impl Drop for Recorder {
    fn drop(&mut self) {
        self.heartbeat.abort();
        if self.finished {
            return;
        }
        let message = self
            .failure
            .as_deref()
            .unwrap_or("执行中断，结果可能已部分生效，请先核对账号状态");
        let _ = self.db.with(|conn| conn.execute(
            "UPDATE maintenance_runs SET status='interrupted', finished_at=?2, error=?3 WHERE id=?1 AND status='running'",
            params![self.run.id, logging::now_ms(), message],
        ));
    }
}

fn read_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Run> {
    let started_at: i64 = row.get(4)?;
    let finished_at: Option<i64> = row.get(5)?;
    let metadata: Option<String> = row.get(12)?;
    let metadata = metadata
        .map(|text| {
            serde_json::from_str::<Item>(&text).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    12,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            })
        })
        .transpose()?;
    Ok(Run {
        id: row.get(0)?,
        task_id: row.get(1)?,
        source: row.get(2)?,
        retry_of: row.get(3)?,
        started_at,
        finished_at,
        duration_ms: row.get(13)?,
        status: row.get(6)?,
        refreshed: row.get::<_, i64>(7)?.max(0) as usize,
        skipped: row.get::<_, i64>(8)?.max(0) as usize,
        failed: row.get::<_, i64>(9)?.max(0) as usize,
        total: row.get::<_, i64>(10)?.max(0) as usize,
        error: row.get(11)?,
        metadata,
    })
}

fn recover_interrupted(conn: &Connection) -> Result<(), String> {
    // 按轮次心跳恢复，不能用同类任务的新租约掩盖旧轮次中断。
    let cutoff = logging::now_ms().saturating_sub(180_000);
    sql(conn.execute(
        "UPDATE maintenance_runs SET status='interrupted', finished_at=heartbeat_at, error='上次执行中断，没有完整结果；请核对账号状态' WHERE status='running' AND heartbeat_at < ?1",
        [cutoff],
    ))?;
    Ok(())
}

fn recover_interrupted_if_needed(db: &Db) -> Result<(), String> {
    let cutoff = logging::now_ms().saturating_sub(180_000);
    let has_stale = db
        .with_read(|conn| -> Result<bool, String> {
            Ok(sql(conn
                .query_row(
                    "SELECT 1 FROM maintenance_runs WHERE status='running' AND heartbeat_at < ?1 LIMIT 1",
                    [cutoff],
                    |_| Ok(()),
                )
                .optional())?
            .is_some())
        })
        .ok_or_else(|| "维护记录数据库繁忙".to_string())??;
    if has_stale {
        db.with(|conn| recover_interrupted(conn))
            .ok_or_else(|| "维护记录数据库繁忙".to_string())??;
    }
    Ok(())
}

pub fn list(query: &Query) -> Result<Value, String> {
    list_with_db(database()?, query)
}

fn list_with_db(db: &Db, query: &Query) -> Result<Value, String> {
    let limit = if query.limit == 0 {
        20
    } else {
        query.limit.min(100)
    } as i64;
    let offset = query.offset.min(i64::MAX as usize) as i64;
    let keyword = query
        .keyword
        .trim()
        .to_lowercase()
        .chars()
        .take(200)
        .collect::<String>();
    recover_interrupted_if_needed(db)?;
    db.with_read(|conn| -> Result<Value, String> {
        let clause = "(?1='' OR r.task_id=?1) AND (?2='' OR (?2='automatic' AND r.source IN ('automatic','passive')) OR (?2='manual' AND r.source='manual')) AND (?3='' OR (?3='failed' AND r.status IN ('partial','failed','interrupted')) OR (?3='success' AND r.status IN ('completed','skipped'))) AND (?4='' OR EXISTS (SELECT 1 FROM maintenance_items i WHERE i.run_id=r.id AND (instr(lower(i.provider),?4)>0 OR instr(lower(coalesce(i.account_name,'')),?4)>0 OR instr(lower(coalesce(i.account_id,'')),?4)>0 OR instr(lower(i.data),?4)>0)))";
        let total: i64 = sql(conn.query_row(&format!("SELECT count(*) FROM maintenance_runs r WHERE {clause}"), params![query.task_id, query.source, query.status, keyword], |row| row.get(0)))?;
        let fields = COLUMNS.split(", ").map(|column| format!("r.{column}")).collect::<Vec<_>>().join(", ");
        let mut statement = sql(conn.prepare(&format!("SELECT {fields} FROM maintenance_runs r WHERE {clause} ORDER BY r.started_at DESC, r.id DESC LIMIT ?5 OFFSET ?6")))?;
        let rows = sql(statement.query_map(params![query.task_id, query.source, query.status, keyword, limit, offset], read_row))?;
        let items = sql(rows.collect::<rusqlite::Result<Vec<_>>>())?;
        Ok(json!({ "items": items, "total": total, "offset": offset, "limit": limit }))
    }).ok_or_else(|| "维护记录数据库繁忙".to_string())?
}

pub fn latest() -> Result<Value, String> {
    latest_with_db(database()?)
}

fn latest_with_db(db: &Db) -> Result<Value, String> {
    db.with_read(|conn| -> Result<Value, String> {
        let mut latest = serde_json::Map::new();
        for task_id in super::ALL_TASKS {
            let run = sql(conn.query_row(&format!("SELECT {COLUMNS} FROM maintenance_runs WHERE task_id=?1 ORDER BY started_at DESC, id DESC LIMIT 1"), [task_id], read_row).optional())?;
            if let Some(run) = run { latest.insert(task_id.to_string(), json!(run)); }
        }
        Ok(Value::Object(latest))
    }).ok_or_else(|| "维护记录数据库繁忙".to_string())?
}

pub fn detail(id: &str) -> Result<Detail, String> {
    detail_with_db(database()?, id)
}

pub async fn detail_async(id: String) -> Result<Detail, String> {
    let db = database()?.clone();
    tokio::task::spawn_blocking(move || detail_with_db(&db, &id))
        .await
        .map_err(|error| format!("维护记录读取任务异常终止：{error}"))?
}

fn detail_with_db(db: &Db, id: &str) -> Result<Detail, String> {
    recover_interrupted_if_needed(db)?;
    db.with_read(|conn| -> Result<Detail, String> {
        let run = sql(conn
            .query_row(
                &format!("SELECT {COLUMNS} FROM maintenance_runs WHERE id=?1"),
                [id],
                read_row,
            )
            .optional())?
        .ok_or_else(|| "维护记录不存在或已清理".to_string())?;
        let mut statement = sql(conn
            .prepare("SELECT data FROM maintenance_items WHERE run_id=?1 ORDER BY position"))?;
        let rows = sql(statement.query_map([id], |row| row.get::<_, String>(0)))?;
        let results = sql(rows.collect::<rusqlite::Result<Vec<_>>>())?
            .into_iter()
            .map(|text| {
                serde_json::from_str::<Item>(&text)
                    .map_err(|error| format!("维护明细读取失败：{error}"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Detail { run, results })
    })
    .ok_or_else(|| "维护记录数据库繁忙".to_string())?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::db::test_temp::TempDb;
    use std::collections::HashMap;

    fn sample_item(index: usize, status: &str) -> Item {
        let raw = json!({
            "id": format!("acc-{index}"),
            "provider": "codearts",
            "status": status,
            "message": if status == "skipped" { "凭证未过期或临期" } else { "test" },
        });
        types::item(&raw, index, &HashMap::new())
    }

    #[tokio::test]
    async fn automatic_large_credential_run_omits_skipped_items_from_db_but_preserves_counts() {
        let (db, _tmp) = TempDb::open("maint-prune-skipped");
        let recorder =
            Recorder::start_with_db(db.clone(), super::super::CREDENTIAL, "automatic", None)
                .unwrap();
        let run_id = recorder.run.id.clone();

        let mut items = Vec::with_capacity(205);
        items.push(sample_item(0, "refreshed"));
        for idx in 1..203 {
            items.push(sample_item(idx, "skipped"));
        }
        items.push(sample_item(203, "failed"));
        items.push(sample_item(204, "failed"));

        let finished = recorder.finish_async(items, None).await.unwrap();
        assert_eq!(finished.run.total, 205);
        assert_eq!(finished.run.refreshed, 1);
        assert_eq!(finished.run.skipped, 202);
        assert_eq!(finished.run.failed, 2);
        // 内存返回值保留完整列表
        assert_eq!(finished.results.len(), 205);

        // 落库明细仅保留 refreshed 与 failed，计数保持完整真相
        let loaded = detail_with_db(&db, &run_id).unwrap();
        assert_eq!(loaded.run.total, 205);
        assert_eq!(loaded.run.refreshed, 1);
        assert_eq!(loaded.run.skipped, 202);
        assert_eq!(loaded.run.failed, 2);
        assert_eq!(loaded.results.len(), 3);
        assert!(loaded.results.iter().all(|item| item.status != "skipped"));
        assert_eq!(
            loaded
                .results
                .iter()
                .filter(|item| item.status == "failed")
                .count(),
            2
        );
    }

    #[tokio::test]
    async fn manual_large_credential_run_persists_all_items() {
        let (db, _tmp) = TempDb::open("maint-manual-keep-all");
        let recorder =
            Recorder::start_with_db(db.clone(), super::super::CREDENTIAL, "manual", None).unwrap();
        let run_id = recorder.run.id.clone();

        let items = (0..205)
            .map(|idx| sample_item(idx, if idx == 0 { "refreshed" } else { "skipped" }))
            .collect::<Vec<_>>();
        recorder.finish_async(items, None).await.unwrap();

        let loaded = detail_with_db(&db, &run_id).unwrap();
        assert_eq!(loaded.run.total, 205);
        assert_eq!(loaded.results.len(), 205);
    }

    #[tokio::test]
    async fn retention_cleanup_is_bounded_per_finish_call() {
        let (db, _tmp) = TempDb::open("maint-retention-batch");
        let old_ts = logging::now_ms().saturating_sub((RETENTION_DAYS + 5) * 86_400_000);
        db.with_mut(|conn| {
            let tx = conn.transaction().unwrap();
            for i in 0..25 {
                let id = format!("expired-{i:02}");
                tx.execute(
                    "INSERT INTO maintenance_runs (id, task_id, source, started_at, heartbeat_at, finished_at, status) VALUES (?1, 'credentialMaintenance', 'automatic', ?2, ?2, ?2, 'completed')",
                    params![id, old_ts + i],
                )
                .unwrap();
                tx.execute(
                    "INSERT INTO maintenance_items (run_id, position, provider, status, data) VALUES (?1, 0, 'codearts', 'refreshed', '{}')",
                    params![id],
                )
                .unwrap();
            }
            tx.commit().unwrap();
        })
        .unwrap();

        let recorder =
            Recorder::start_with_db(db.clone(), super::super::CREDENTIAL, "automatic", None)
                .unwrap();
        recorder
            .finish_async(vec![sample_item(0, "refreshed")], None)
            .await
            .unwrap();

        let remaining_expired: i64 = db
            .with_read(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM maintenance_runs WHERE id LIKE 'expired-%'",
                    [],
                    |row| row.get(0),
                )
                .unwrap()
            })
            .unwrap();
        assert_eq!(remaining_expired, 25 - RETENTION_DELETE_BATCH_LIMIT);

        let remaining_items: i64 = db
            .with_read(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM maintenance_items WHERE run_id LIKE 'expired-%'",
                    [],
                    |row| row.get(0),
                )
                .unwrap()
            })
            .unwrap();
        assert_eq!(remaining_items, 25 - RETENTION_DELETE_BATCH_LIMIT);
    }

    #[tokio::test]
    async fn list_latest_detail_use_read_pool_without_blocking_on_writer_lock() {
        let (db, _tmp) = TempDb::open("maint-read-pool");
        let recorder =
            Recorder::start_with_db(db.clone(), super::super::CREDENTIAL, "automatic", None)
                .unwrap();
        let run_id = recorder.run.id.clone();
        recorder
            .finish_async(vec![sample_item(0, "refreshed")], None)
            .await
            .unwrap();

        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let writer_db = db.clone();
        let writer = std::thread::spawn(move || {
            writer_db.with_mut(|_conn| {
                locked_tx.send(()).unwrap();
                let _ = release_rx.recv_timeout(Duration::from_secs(5));
            });
        });
        locked_rx.recv_timeout(Duration::from_secs(2)).unwrap();

        let reader_db = db.clone();
        let run_id_clone = run_id.clone();
        let read_result = tokio::time::timeout(
            Duration::from_secs(2),
            tokio::task::spawn_blocking(move || {
                let list = list_with_db(&reader_db, &Query::default())?;
                let latest = latest_with_db(&reader_db)?;
                let detail = detail_with_db(&reader_db, &run_id_clone)?;
                Ok::<_, String>((list, latest, detail))
            }),
        )
        .await
        .expect("maintenance reads must not block on writer lock")
        .unwrap()
        .unwrap();

        assert_eq!(read_result.0["total"], 1);
        assert!(read_result.1.get(super::super::CREDENTIAL).is_some());
        assert_eq!(read_result.2.run.id, run_id);

        let _ = release_tx.send(());
        writer.join().unwrap();
    }
}
