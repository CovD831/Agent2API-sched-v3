//! `request_daily` 表（按天聚合）的**行级 SQL** —— 从 `sql.rs` 拆出的一支。
//!
//! ── 为什么独立成文件 ────────────────────────────────────────
//! `sql.rs` 同时装明细（`requests`）与聚合（`request_daily`）两张表的语句，
//! 「进行中行」与「原始正文」两轮改造后行数越过 800。聚合那一支天然自洽：
//! 一套列顺序常量、一对编解码、一组读-改-写语句，与明细侧唯一的耦合是
//! 「都在 `Db` 那把锁里跑」。拆开后 `sql.rs` 专注明细，本文件专注聚合 ——
//! 「聚合行的每个字段只由 `fold_into_daily` 累加而来」这条不变式的语句侧
//! 全部落点就在这一个文件（可见性同为 `pub(super)`，调用方与拆分前相同）。
//!
//! ── 三个 JSON 列为什么整体读写 ──────────────────────────────
//! `model_tokens` / `provider_stats` / `account_stats` 是 JSON 数组文本，
//! 累计必须**先读出整行、在 Rust 里累加、再整行写回**（见 `sql.rs` 模块头的
//! 「聚合行的读-改-写」）：总量列与三个维度列是同一批字段，增量 UPDATE 只
//! 推进总量会让「各维之和 = 当天总量」变成两处维护。一天只有一行、数组通常
//! 几十条，一个事务里读-改-写的代价可以接受。

use std::collections::BTreeMap;

use rusqlite::{params, Connection};

use super::record::{AccountAccum, DailyEntry, ModelAccum, ProviderAccum};
use super::source::{ApiKeyAccum, ClientAccum};

/// `request_daily` 的列顺序（所有 SELECT 都按这个顺序取，`decode_daily`
/// 依赖它；不写 `SELECT *` 的理由同 `sql::REQUEST_COLUMNS`）
const DAILY_COLUMNS: &str = "date, requests, successful, tokens, cache_hit_tokens, \
     cache_input_tokens, model_tokens, provider_stats, account_stats, client_stats, api_key_stats, \
     source_stats_version";

/// JSON 数组列 → `Vec<T>`。解析失败或内容不是数组时退化成空表。
///
/// 与旧实现读文件时的取向一致（坏行跳过、坏字段回落）：这三个列是**整体读写**
/// 的补充维度，一个坏值不该让整天的报表读不出来 —— 退化成空表只是那一维少一段，
/// 而总量列还在。
fn decode_accum<T: serde::de::DeserializeOwned>(text: &str) -> Vec<T> {
    serde_json::from_str(text).unwrap_or_default()
}

/// JSON 数组列 ← `Vec<T>`。序列化失败给 `'[]'`（与 DDL 的默认值同一形态，
/// 于是「这一列没有数据」在库里只有一种表示）。
fn encode_accum<T: serde::Serialize>(items: &[T]) -> String {
    serde_json::to_string(items).unwrap_or_else(|_| "[]".to_string())
}

/// 行 → `DailyEntry`
fn decode_daily(row: &rusqlite::Row<'_>) -> rusqlite::Result<DailyEntry> {
    let model_tokens: String = row.get(6)?;
    let provider_stats: String = row.get(7)?;
    let account_stats: String = row.get(8)?;
    Ok(DailyEntry {
        date: row.get(0)?,
        requests: row.get(1)?,
        successful: row.get(2)?,
        tokens: row.get(3)?,
        cache_hit_tokens: row.get(4)?,
        cache_input_tokens: row.get(5)?,
        model_tokens: decode_accum::<ModelAccum>(&model_tokens),
        provider_stats: decode_accum::<ProviderAccum>(&provider_stats),
        account_stats: decode_accum::<AccountAccum>(&account_stats),
        client_stats: decode_accum::<ClientAccum>(&row.get::<_, String>(9)?),
        api_key_stats: decode_accum::<ApiKeyAccum>(&row.get::<_, String>(10)?),
        source_stats_version: row.get(11)?,
    })
}

/// 全部聚合行 → `BTreeMap`（报表的纯函数要的就是这个形状）。
///
/// 「聚合寿命独立于明细」这条契约在这里成立：报表的区间统计只读这张表，
/// 明细被手动清理之后历史曲线不会出现空洞。
pub(super) fn select_daily_map(conn: &Connection) -> rusqlite::Result<BTreeMap<String, DailyEntry>> {
    let sql = format!("SELECT {DAILY_COLUMNS} FROM request_daily ORDER BY date ASC");
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query([])?;
    let mut out = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let day = decode_daily(row)?;
        out.insert(day.date.clone(), day);
    }
    Ok(out)
}

/// 仅读取早于 `before_date` 的历史自然日聚合行（供历史日报内存缓存使用）。
pub(super) fn select_daily_before(
    conn: &Connection,
    before_date: &str,
) -> rusqlite::Result<BTreeMap<String, DailyEntry>> {
    let sql = format!("SELECT {DAILY_COLUMNS} FROM request_daily WHERE date < ?1 ORDER BY date ASC");
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query(params![before_date])?;
    let mut out = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let day = decode_daily(row)?;
        out.insert(day.date.clone(), day);
    }
    Ok(out)
}

/// 仅读取 `date >= since_date` 的近期聚合行（通常仅今日 1 行，命中主键索引）。
pub(super) fn select_daily_since(
    conn: &Connection,
    since_date: &str,
) -> rusqlite::Result<BTreeMap<String, DailyEntry>> {
    let sql = format!("SELECT {DAILY_COLUMNS} FROM request_daily WHERE date >= ?1 ORDER BY date ASC");
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query(params![since_date])?;
    let mut out = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let day = decode_daily(row)?;
        out.insert(day.date.clone(), day);
    }
    Ok(out)
}

/// 取某一天的聚合行（`record` 的读-改-写的「读」）
pub(super) fn select_daily_row(
    conn: &Connection,
    date: &str,
) -> rusqlite::Result<Option<DailyEntry>> {
    let sql = format!("SELECT {DAILY_COLUMNS} FROM request_daily WHERE date = ?1");
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query(params![date])?;
    match rows.next()? {
        Some(row) => Ok(Some(decode_daily(row)?)),
        None => Ok(None),
    }
}

pub(super) fn request_count(conn: &Connection, date: &str) -> rusqlite::Result<i64> {
    use rusqlite::OptionalExtension;
    conn.query_row("SELECT requests FROM request_daily WHERE date = ?1", [date], |row| row.get(0))
        .optional().map(|count| count.unwrap_or(0))
}

pub(super) fn has_daily_date(conn: &Connection, date: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM request_daily WHERE date = ?1)",
        [date],
        |row| row.get(0),
    )
}

/// 整行写入（存在即覆盖）。
///
/// `date` 是主键，所以「同一天重复记账」天然是覆盖而不是插入两行 ——
/// 这正是选它当主键的理由（见 `schema.rs`）。三个 JSON 列由
/// [`encode_accum`] 编码，总量列直接取 `DailyEntry` 的字段值。
pub(super) fn upsert_daily(conn: &Connection, day: &DailyEntry) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO request_daily (date, requests, successful, tokens, cache_hit_tokens, \
         cache_input_tokens, model_tokens, provider_stats, account_stats, client_stats, api_key_stats, \
         source_stats_version) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12) \
         ON CONFLICT(date) DO UPDATE SET requests = excluded.requests, \
         successful = excluded.successful, tokens = excluded.tokens, \
         cache_hit_tokens = excluded.cache_hit_tokens, \
         cache_input_tokens = excluded.cache_input_tokens, \
         model_tokens = excluded.model_tokens, provider_stats = excluded.provider_stats, \
         account_stats = excluded.account_stats, client_stats = excluded.client_stats, \
         api_key_stats = excluded.api_key_stats, source_stats_version = excluded.source_stats_version",
        params![
            day.date,
            day.requests,
            day.successful,
            day.tokens,
            day.cache_hit_tokens,
            day.cache_input_tokens,
            encode_accum(&day.model_tokens),
            encode_accum(&day.provider_stats),
            encode_accum(&day.account_stats),
            encode_accum(&day.client_stats),
            encode_accum(&day.api_key_stats),
            day.source_stats_version,
        ],
    )?;
    Ok(())
}

/// 删掉某一天的聚合行（重算后发现那天一条明细都不剩）
pub(super) fn delete_daily(conn: &Connection, date: &str) -> rusqlite::Result<usize> {
    conn.execute("DELETE FROM request_daily WHERE date = ?1", params![date])
}

/// 删掉 `date < cutoff_key` 的聚合行（时间维度保留；定长日期串字典序即时间序）。
/// 保留期裁剪用：`record` 每次记账与 `prune` 都走它（边界由调用方算好传入）。
pub(super) fn delete_daily_before(conn: &Connection, cutoff_key: &str) -> rusqlite::Result<usize> {
    conn.execute("DELETE FROM request_daily WHERE date < ?1", params![cutoff_key])
}

/// 聚合行数（存储概况的 `dailyDays` 读数）
pub(super) fn count_daily(conn: &Connection) -> rusqlite::Result<usize> {
    let count: i64 = conn.query_row("SELECT COUNT(*) FROM request_daily", [], |row| row.get(0))?;
    Ok(count.max(0) as usize)
}

/// 清空全部聚合行（`clear()` 用）
pub(super) fn delete_all_daily(conn: &Connection) -> rusqlite::Result<usize> {
    conn.execute("DELETE FROM request_daily", [])
}

const DAILY_FLUSH_EVERY_OPS: usize = 64;
const DAILY_FLUSH_INTERVAL_MS: i64 = 5_000;

#[derive(Default)]
pub(super) struct DailyBuffer {
    pub days: BTreeMap<String, DailyEntry>,
    pub dirty_dates: std::collections::BTreeSet<String>,
    pub dirty_ops: usize,
    pub last_flush_ms: i64,
    pub epoch: u64,
    pub mutations: u64,
}

impl super::RequestStats {
    /// 内存增量折叠日报，满 64 笔或距上次落盘满 5 秒才批量 UPSERT，将数千账号 JSON 写放大降低约 98%。
    pub(super) fn add_to_daily_buffered(
        &self,
        conn: &Connection,
        entry: &super::record::RequestEntry,
        now: i64,
    ) -> rusqlite::Result<()> {
        if entry.is_test || entry.status == 0 {
            return Ok(());
        }
        let date = super::clock::date_key(super::clock::day_of(entry.ts));
        let today_date = super::clock::date_key(super::clock::today());
        let should_flush = {
            let mut buf = self.daily_buffer.lock().unwrap_or_else(|e| e.into_inner());
            if !buf.days.contains_key(&date) {
                let loaded = select_daily_row(conn, &date)?.unwrap_or_else(|| DailyEntry::new(date.clone()));
                buf.days.insert(date.clone(), loaded);
            }
            if let Some(day) = buf.days.get_mut(&date) {
                super::fold_into_daily(day, entry);
            }
            if date.as_str() < today_date.as_str() {
                buf.epoch = buf.epoch.wrapping_add(1);
            }
            buf.dirty_dates.insert(date);
            buf.dirty_ops += 1;
            buf.mutations = buf.mutations.wrapping_add(1);
            if buf.last_flush_ms == 0 {
                buf.last_flush_ms = now;
            }
            buf.dirty_ops >= DAILY_FLUSH_EVERY_OPS
                || now.saturating_sub(buf.last_flush_ms) >= DAILY_FLUSH_INTERVAL_MS
        };
        if should_flush {
            self.flush_daily_in_conn(conn)?;
        }
        Ok(())
    }

    pub(super) fn flush_daily_in_conn(&self, conn: &Connection) -> rusqlite::Result<()> {
        let pending: Vec<DailyEntry> = {
            let buf = self.daily_buffer.lock().unwrap_or_else(|e| e.into_inner());
            if buf.dirty_dates.is_empty() {
                return Ok(());
            }
            let dates: Vec<String> = buf.dirty_dates.iter().cloned().collect();
            dates
                .into_iter()
                .filter_map(|d| buf.days.get(&d).cloned())
                .collect()
        };
        for day in &pending {
            upsert_daily(conn, day)?;
        }
        let mut buf = self.daily_buffer.lock().unwrap_or_else(|e| e.into_inner());
        buf.dirty_dates.clear();
        buf.dirty_ops = 0;
        buf.last_flush_ms = super::clock::now_ms();
        // 仅保留最近 3 天的热行在内存，历史天落盘后释放内存
        while buf.days.len() > 3 {
            let Some(oldest) = buf.days.keys().next().cloned() else { break };
            if buf.dirty_dates.contains(&oldest) {
                break;
            }
            buf.days.remove(&oldest);
        }
        Ok(())
    }

    pub(super) fn daily_buffer_epoch(&self) -> u64 {
        self.daily_buffer.lock().unwrap_or_else(|e| e.into_inner()).epoch
    }

    pub(super) fn daily_buffer_mutations(&self) -> u64 {
        self.daily_buffer.lock().unwrap_or_else(|e| e.into_inner()).mutations
    }

    pub(super) fn snapshot_dirty_daily(&self) -> (u64, Vec<DailyEntry>) {
        let buf = self.daily_buffer.lock().unwrap_or_else(|e| e.into_inner());
        let dirty = buf
            .dirty_dates
            .iter()
            .filter_map(|date| buf.days.get(date).cloned())
            .collect();
        (buf.epoch, dirty)
    }

    pub(super) fn clear_daily_buffer(&self) {
        let mut buf = self.daily_buffer.lock().unwrap_or_else(|e| e.into_inner());
        buf.days.clear();
        buf.dirty_dates.clear();
        buf.dirty_ops = 0;
        buf.epoch = buf.epoch.wrapping_add(1);
        buf.mutations = buf.mutations.wrapping_add(1);
    }

    pub(super) fn evict_daily_buffer_before(&self, cutoff_key: &str) {
        let mut buf = self.daily_buffer.lock().unwrap_or_else(|e| e.into_inner());
        buf.days.retain(|k, _| k.as_str() >= cutoff_key);
        buf.dirty_dates.retain(|k| k.as_str() >= cutoff_key);
        buf.epoch = buf.epoch.wrapping_add(1);
        buf.mutations = buf.mutations.wrapping_add(1);
    }
}
