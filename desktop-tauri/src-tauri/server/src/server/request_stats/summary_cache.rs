//! 报表聚合双层缓存：
//! 1. 历史自然日（`date < today`）已解码 `DailyEntry` 缓存：避免千号池下每次切回报表页都整表重解数十天 `account_stats` 等大 JSON 列；
//! 2. 报表汇总响应缓存：按 `(request_rev, daily_mutations, daily_epoch, database_gen, today, range, custom, api_key)` 精确命中，短 TTL 且有界封顶，零陈旧且防高并发切页重复扫表。

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::NaiveDate;
use rusqlite::Connection;
use serde_json::Value;

use super::daily;
use super::record::DailyEntry;

const HISTORICAL_TTL: Duration = Duration::from_secs(60);
const RESPONSE_TTL: Duration = Duration::from_secs(15);
const MAX_RESPONSE_ENTRIES: usize = 16;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct SummaryKey {
    pub range: String,
    pub custom: Option<(NaiveDate, NaiveDate)>,
    pub api_key: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct SummaryVersion {
    pub requests: u64,
    pub daily_mutations: u64,
    pub daily_epoch: u64,
    pub database: u64,
}

struct HistoricalCache {
    database: u64,
    daily_epoch: u64,
    today: String,
    cached_at: Instant,
    rows: Arc<BTreeMap<String, DailyEntry>>,
}

struct ResponseEntry {
    key: SummaryKey,
    version: SummaryVersion,
    today: String,
    cached_at: Instant,
    payload: Value,
}

#[derive(Default)]
struct State {
    historical: Option<HistoricalCache>,
    responses: VecDeque<ResponseEntry>,
}

#[derive(Default)]
pub(super) struct SummaryCache(Mutex<State>);

impl SummaryCache {
    pub(super) fn get_response(
        &self,
        key: &SummaryKey,
        version: SummaryVersion,
        today: &str,
    ) -> Option<Value> {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.responses.iter().find_map(|entry| {
            (entry.key == *key
                && entry.version == version
                && entry.today == today
                && entry.cached_at.elapsed() < RESPONSE_TTL)
                .then(|| entry.payload.clone())
        })
    }

    pub(super) fn put_response(
        &self,
        key: SummaryKey,
        version: SummaryVersion,
        today: String,
        payload: Value,
    ) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.responses.retain(|entry| entry.key != key);
        while state.responses.len() >= MAX_RESPONSE_ENTRIES {
            state.responses.pop_front();
        }
        state.responses.push_back(ResponseEntry {
            key,
            version,
            today,
            cached_at: Instant::now(),
            payload,
        });
    }

    /// 读取全量 `DailyEntry` 映射：历史自然日（`date < today`）优先复用内存已解码快照，
    /// 仅从 SQLite 增量读取 `date >= today`（至多 1 行）。
    pub(super) fn load_daily_map(
        &self,
        conn: &Connection,
        database: u64,
        daily_epoch: u64,
        today: &str,
    ) -> rusqlite::Result<BTreeMap<String, DailyEntry>> {
        let cached_historical = {
            let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
            state.historical.as_ref().and_then(|cache| {
                (cache.database == database
                    && cache.daily_epoch == daily_epoch
                    && cache.today == today
                    && cache.cached_at.elapsed() < HISTORICAL_TTL)
                    .then(|| cache.rows.clone())
            })
        };

        let historical = match cached_historical {
            Some(rows) => rows,
            None => {
                let loaded = Arc::new(daily::select_daily_before(conn, today)?);
                let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
                state.historical = Some(HistoricalCache {
                    database,
                    daily_epoch,
                    today: today.to_string(),
                    cached_at: Instant::now(),
                    rows: loaded.clone(),
                });
                loaded
            }
        };

        let mut out = (*historical).clone();
        for (date, entry) in daily::select_daily_since(conn, today)? {
            out.insert(date, entry);
        }
        Ok(out)
    }

    pub(super) fn invalidate(&self) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.historical = None;
        state.responses.clear();
    }
}
