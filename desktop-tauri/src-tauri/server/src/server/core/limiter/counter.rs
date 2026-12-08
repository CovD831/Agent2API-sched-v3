use std::borrow::Borrow;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Mutex, OnceLock, RwLock};

use chrono::{Datelike, Duration, Local, TimeZone};
use rusqlite::{params, params_from_iter};

use crate::server::{db::Db, logging};

use super::types::*;

#[cfg(test)]
#[path = "counter_tests.rs"]
mod tests;

static DB: OnceLock<Option<Db>> = OnceLock::new();

#[derive(Clone, Debug, Default)]
pub struct ModelCount {
    pub tokens: i64,
    pub requests: i64,
}

#[derive(Clone, Debug)]
struct Event {
    ts: i64,
    model: String,
    tokens: i64,
    requests: i64,
}

#[derive(Debug, Default)]
pub struct Count {
    pub tokens: i64,
    pub requests: i64,
    pub start: i64,
    pub end: i64,
    pub watermark: i64,
    pub window: Window,
    pub models: Vec<String>,
    pub channel: String,
    pub by_model: HashMap<String, ModelCount>,
    events: VecDeque<Event>,
}

impl Clone for Count {
    fn clone(&self) -> Self {
        Self {
            tokens: self.tokens,
            requests: self.requests,
            start: self.start,
            end: self.end,
            watermark: self.watermark,
            window: self.window.clone(),
            models: self.models.clone(),
            channel: self.channel.clone(),
            by_model: self.by_model.clone(),
            events: VecDeque::new(),
        }
    }
}

impl Count {
    fn add(&mut self, event: Event) {
        self.tokens = self.tokens.saturating_add(event.tokens);
        self.requests = self.requests.saturating_add(event.requests);
        let model = self.by_model.entry(event.model.to_ascii_lowercase()).or_default();
        model.tokens = model.tokens.saturating_add(event.tokens);
        model.requests = model.requests.saturating_add(event.requests);
        if self.window.reset == Reset::Rolling {
            let index = self.events.iter().position(|existing| existing.ts > event.ts)
                .unwrap_or(self.events.len());
            self.events.insert(index, event);
        }
    }

    fn advance(&mut self, now: i64) {
        let (start, end) = window_bounds(&self.window, now);
        if self.window.reset == Reset::Rolling {
            while self.events.front().is_some_and(|event| event.ts < start) {
                let Some(event) = self.events.pop_front() else { break };
                self.tokens = self.tokens.saturating_sub(event.tokens).max(0);
                self.requests = self.requests.saturating_sub(event.requests).max(0);
                if let Some(model) = self.by_model.get_mut(&event.model.to_ascii_lowercase()) {
                    model.tokens = model.tokens.saturating_sub(event.tokens).max(0);
                    model.requests = model.requests.saturating_sub(event.requests).max(0);
                }
            }
        } else if self.start != start {
            self.tokens = 0;
            self.requests = 0;
            self.by_model.clear();
        }
        self.start = start;
        self.end = end;
    }
}

pub type Facts = HashMap<(String, String), Count>;

fn slot() -> &'static Mutex<Facts> {
    static FACTS: OnceLock<Mutex<Facts>> = OnceLock::new();
    FACTS.get_or_init(|| Mutex::new(HashMap::new()))
}

enum TrackedWindowed {
    Uninitialized,
    Initialized(HashSet<String>),
}

fn tracked_slot() -> &'static RwLock<TrackedWindowed> {
    static TRACKED: OnceLock<RwLock<TrackedWindowed>> = OnceLock::new();
    TRACKED.get_or_init(|| RwLock::new(TrackedWindowed::Uninitialized))
}

/// 仅当账号配置了本地周期计数规则（`Metric::Tokens` / `Metric::Requests`）或尚未完成首轮刷新时，
/// 才向 `account_limiter_events` 落库，避免纯余额规则场景每请求无意义写表。
pub fn should_record_event(account_id: &str) -> bool {
    if account_id.is_empty() {
        return false;
    }
    let Ok(guard) = tracked_slot().read() else {
        return true;
    };
    match &*guard {
        TrackedWindowed::Uninitialized => true,
        TrackedWindowed::Initialized(set) => set.contains(account_id),
    }
}

pub fn install(db: Option<Db>) {
    let _ = DB.set(db);
    if let Ok(mut tracked) = tracked_slot().write() {
        *tracked = TrackedWindowed::Uninitialized;
    }
}

pub fn facts() -> Facts {
    let Ok(mut facts) = slot().lock() else { return Facts::new() };
    let now = logging::now_ms();
    for count in facts.values_mut() { count.advance(now); }
    facts.clone()
}

/// 单账号轻量计数读取：供 O(k) 采样调度器按需校验单个候选，消除每请求全表克隆。
pub fn facts_for_account(account_id: &str) -> Facts {
    if account_id.is_empty() {
        return Facts::new();
    }
    let Ok(mut facts) = slot().lock() else { return Facts::new() };
    let now = logging::now_ms();
    let mut subset = Facts::new();
    for (key, count) in facts.iter_mut() {
        if key.0 == account_id {
            count.advance(now);
            subset.insert(key.clone(), count.clone());
        }
    }
    subset
}

pub(crate) fn next_change(now: i64) -> Option<i64> {
    let facts = slot().lock().ok()?;
    facts.values().flat_map(|count| {
        if count.window.reset == Reset::Rolling {
            count.events.iter().map(|event| event.ts.saturating_add(count.window.seconds.saturating_mul(1000)).saturating_add(1))
                .filter(|at| *at > now).min()
        } else {
            (count.end > now).then_some(count.end)
        }
    }).min()
}

pub fn invalidate() {
    if let Ok(mut facts) = slot().lock() { facts.clear(); }
    if let Ok(mut tracked) = tracked_slot().write() { *tracked = TrackedWindowed::Uninitialized; }
}

pub fn channel_of(account: &serde_json::Value) -> String {
    account.get("quotaChannel").or_else(|| account.get("zcodePlan"))
        .and_then(serde_json::Value::as_str).unwrap_or("").to_string()
}

pub fn key(condition: &Condition) -> String {
    let channel = condition.source.as_ref().map(|source| source.channel.as_str()).unwrap_or("");
    serde_json::to_string(&(condition.source_id.as_str(), channel, models_for(condition), window_for(condition))).unwrap_or_default()
}

pub fn window_bounds(window: &Window, now: i64) -> (i64, i64) {
    match window.reset {
        Reset::Total => (window.starts_at, window.ends_at),
        Reset::Rolling => (now.saturating_sub(window.seconds.saturating_mul(1000)), now.saturating_add(1)),
        Reset::Fixed => {
            let width = window.seconds.max(1).saturating_mul(1000);
            let start = now.saturating_sub(now.saturating_sub(window.starts_at).rem_euclid(width));
            (start, start.saturating_add(width))
        }
        _ => {
            let offset = match window.utc_offset_minutes {
                Some(offset) => i64::from(offset) * 60_000,
                None => Local.timestamp_millis_opt(now).single()
                    .map(|time| i64::from(time.offset().local_minus_utc()) * 1000).unwrap_or(0),
            };
            let Some(local) = chrono::Utc.timestamp_millis_opt(now.saturating_add(offset)).single() else {
                return (0, 0);
            };
            let date = local.date_naive();
            let start_date = match window.reset {
                Reset::Weekly => date - Duration::days(i64::from(date.weekday().num_days_from_monday())),
                Reset::Monthly => date.with_day(1).unwrap_or(date),
                _ => date,
            };
            let end_date = match window.reset {
                Reset::Weekly => start_date + Duration::days(7),
                Reset::Monthly => (start_date + Duration::days(32)).with_day(1).unwrap_or(start_date),
                _ => start_date + Duration::days(1),
            };
            let stamp = |date: chrono::NaiveDate| {
                date.and_hms_opt(0, 0, 0).map(|time| {
                    if window.utc_offset_minutes.is_none() {
                        Local.from_local_datetime(&time).earliest().map(|time| time.timestamp_millis())
                            .unwrap_or_else(|| time.and_utc().timestamp_millis() - offset)
                    } else {
                        time.and_utc().timestamp_millis() - offset
                    }
                }).unwrap_or(0)
            };
            (stamp(start_date), stamp(end_date))
        }
    }
}

pub fn models_for(condition: &Condition) -> &[String] {
    if !condition.models.is_empty() { &condition.models }
    else { condition.source.as_ref().map(|source| source.models.as_slice()).unwrap_or_default() }
}

pub fn window_for(condition: &Condition) -> Option<Window> {
    condition.window.clone().or_else(|| condition.source.as_ref()?.window.clone())
}

pub fn refresh<V: Borrow<serde_json::Value>>(accounts: &[V]) {
    refresh_inner(accounts, true);
}

pub fn refresh_account(account: &serde_json::Value) {
    refresh_inner(std::slice::from_ref(account), false);
}

fn refresh_inner<V: Borrow<serde_json::Value>>(accounts: &[V], replace: bool) {
    let now = logging::now_ms();
    let mut queries = HashMap::new();
    let mut tracked_ids = HashSet::new();
    let ids: Vec<&str> = accounts
        .iter()
        .filter_map(|account| account.borrow().get("id").and_then(serde_json::Value::as_str))
        .collect();
    for account in accounts {
        let account = account.borrow();
        let Some(id) = account.get("id").and_then(serde_json::Value::as_str) else { continue };
        for group in super::groups::effective_groups(account) {
            for condition in group.conditions {
                if matches!(condition.metric, Metric::Tokens | Metric::Requests) {
                    tracked_ids.insert(id.to_string());
                    queries.insert((id.to_string(), key(&condition)), condition);
                }
            }
        }
    }
    if let Ok(mut tracked) = tracked_slot().write() {
        if replace {
            *tracked = TrackedWindowed::Initialized(tracked_ids);
        } else if let TrackedWindowed::Initialized(set) = &mut *tracked {
            for id in &ids {
                set.remove(*id);
            }
            set.extend(tracked_ids);
        }
    }
    let Some(db) = DB.get().and_then(Option::as_ref) else { return };
    {
        let mut slot = match slot().lock() { Ok(slot) => slot, Err(_) => return };
        if queries.is_empty() {
            if replace {
                slot.clear();
            } else {
                slot.retain(|(id, _), _| !ids.contains(&id.as_str()));
            }
        } else {
            let fresh = db.with_read(|conn| -> rusqlite::Result<Facts> {
                let watermark: i64 = conn.query_row("SELECT COALESCE(MAX(row_id), 0) FROM account_limiter_events", [], |row| row.get(0))?;
                let mut facts = Facts::new();
                let mut statement = conn.prepare(
                    "SELECT ts, model, tokens, requests FROM account_limiter_events \
                     WHERE account_id = ?1 AND ts >= ?2 AND (?3 = 0 OR ts < ?3) \
                     AND (?4 = '' OR channel = ?4) ORDER BY ts")?;
                for ((id, key), condition) in queries {
                    let Some(window) = window_for(&condition) else { continue };
                    let (start, end) = window_bounds(&window, now);
                    let channel = condition.source.as_ref().map(|source| source.channel.as_str()).unwrap_or("");
                    let rows = statement.query_map(params![id, start, end, channel], |row| {
                        Ok(Event { ts: row.get(0)?, model: row.get(1)?, tokens: row.get(2)?, requests: row.get(3)? })
                    })?;
                    let mut count = Count { start, end, watermark, window,
                        models: models_for(&condition).to_vec(), channel: channel.to_string(), ..Count::default() };
                    for row in rows {
                        let event = row?;
                        if count.models.is_empty() || count.models.iter().any(|wanted| wanted.eq_ignore_ascii_case(&event.model)) {
                            count.add(event);
                        }
                    }
                    facts.insert((id, key), count);
                }
                Ok(facts)
            }).and_then(Result::ok);
            if let Some(fresh) = fresh {
                if replace { *slot = fresh; }
                else {
                    slot.retain(|(id, _), _| !ids.contains(&id.as_str()));
                    slot.extend(fresh);
                }
            }
        }
    }
    if replace {
        maybe_prune_expired(db, accounts, now);
    }
}

pub const KEY_LIMITER_EVENT_RETENTION_DAYS: &str = "limiterEventRetentionDays";
const DEFAULT_PRUNE_RETENTION_DAYS: i64 = 14;
const MIN_PRUNE_RETENTION_DAYS: i64 = 1;
const MAX_PRUNE_RETENTION_DAYS: i64 = 365;
/// 5 分钟小步快跑：单次持锁仅删 500 行、批次间让出 250ms 给线上请求写入，
/// 每轮上限 5,000 行（60,000 行/小时），彻底消除整点连续删 20 万行导致的写锁饿死。
const PRUNE_INTERVAL_MS: i64 = 300_000;
const PRUNE_BATCH_SIZE: usize = 500;
const PRUNE_MAX_BATCHES: usize = 10;
const PRUNE_BATCH_PAUSE: std::time::Duration = std::time::Duration::from_millis(250);

static LAST_PRUNE_MS: AtomicI64 = AtomicI64::new(0);
static PRUNE_RUNNING: AtomicBool = AtomicBool::new(false);

struct PruneRunningGuard;
impl Drop for PruneRunningGuard {
    fn drop(&mut self) {
        PRUNE_RUNNING.store(false, Ordering::Release);
    }
}

/// 仅提取后台清理所需的最小元数据，避免把数千账号 JSON 克隆进后台线程。
#[derive(Debug, Clone)]
pub(crate) struct PruneSnapshot {
    min_window_ms: i64,
    total_windows: Vec<(String, i64, i64)>,
}

impl PruneSnapshot {
    fn from_accounts<V: Borrow<serde_json::Value>>(accounts: &[V]) -> Self {
        let mut min_window_ms = 0i64;
        let mut total_windows = Vec::new();
        for account in accounts {
            let account = account.borrow();
            let id = account.get("id").and_then(serde_json::Value::as_str);
            for group in super::groups::effective_groups(account) {
                for condition in group.conditions {
                    if !matches!(condition.metric, Metric::Tokens | Metric::Requests) {
                        continue;
                    }
                    let Some(window) = window_for(&condition) else {
                        continue;
                    };
                    let span_ms = match window.reset {
                        Reset::Monthly => 35 * 86_400_000,
                        Reset::Weekly => 10 * 86_400_000,
                        Reset::Daily => 3 * 86_400_000,
                        Reset::Rolling | Reset::Fixed => {
                            window.seconds.max(0).saturating_mul(1000).saturating_add(86_400_000)
                        }
                        Reset::Total => {
                            if let Some(account_id) = id {
                                total_windows.push((
                                    account_id.to_string(),
                                    window.starts_at,
                                    window.ends_at,
                                ));
                            }
                            0
                        }
                    };
                    if span_ms > min_window_ms {
                        min_window_ms = span_ms;
                    }
                }
            }
        }
        Self {
            min_window_ms,
            total_windows,
        }
    }

    fn protected_total_accounts(&self, cutoff: i64, now: i64) -> HashSet<String> {
        let mut protected = HashSet::new();
        for (id, starts_at, ends_at) in &self.total_windows {
            if *starts_at < cutoff && (*ends_at == 0 || *ends_at > now) {
                protected.insert(id.clone());
            }
        }
        protected
    }
}

fn configured_retention_days(conn: &rusqlite::Connection) -> i64 {
    let raw: Option<String> = conn
        .query_row(
            "SELECT value FROM kv WHERE key = ?1 LIMIT 1",
            [KEY_LIMITER_EVENT_RETENTION_DAYS],
            |row| row.get(0),
        )
        .ok();
    let Some(text) = raw else {
        return DEFAULT_PRUNE_RETENTION_DAYS;
    };
    let Ok(val) = serde_json::from_str::<serde_json::Value>(text.trim()) else {
        return DEFAULT_PRUNE_RETENTION_DAYS;
    };
    let days = match &val {
        serde_json::Value::Number(num) => num.as_i64(),
        serde_json::Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    };
    match days {
        Some(d) if d > 0 => d.clamp(MIN_PRUNE_RETENTION_DAYS, MAX_PRUNE_RETENTION_DAYS),
        _ => DEFAULT_PRUNE_RETENTION_DAYS,
    }
}

pub(crate) fn prune_expired_in_conn(
    conn: &rusqlite::Connection,
    accounts: &[serde_json::Value],
    now: i64,
    batch_limit: usize,
) -> rusqlite::Result<usize> {
    let snapshot = PruneSnapshot::from_accounts(accounts);
    prune_expired_with_snapshot(conn, &snapshot, now, batch_limit)
}

pub(crate) fn prune_expired_with_snapshot(
    conn: &rusqlite::Connection,
    snapshot: &PruneSnapshot,
    now: i64,
    batch_limit: usize,
) -> rusqlite::Result<usize> {
    let retention_ms = configured_retention_days(conn)
        .saturating_mul(86_400_000)
        .max(snapshot.min_window_ms);
    let cutoff = now.saturating_sub(retention_ms);
    let protected = snapshot.protected_total_accounts(cutoff, now);
    let limit = i64::try_from(batch_limit.max(1)).unwrap_or(i64::MAX);
    if protected.is_empty() {
        return conn.execute(
            "DELETE FROM account_limiter_events \
             WHERE row_id IN (SELECT row_id FROM account_limiter_events WHERE ts < ?1 ORDER BY ts ASC LIMIT ?2)",
            params![cutoff, limit],
        );
    }
    if protected.len() <= 200 {
        let mut protected_list: Vec<String> = protected.into_iter().collect();
        protected_list.sort();
        let placeholders = (0..protected_list.len())
            .map(|i| format!("?{}", i + 2))
            .collect::<Vec<_>>()
            .join(",");
        let limit_slot = protected_list.len() + 2;
        let sql = format!(
            "DELETE FROM account_limiter_events WHERE row_id IN ( \
               SELECT row_id FROM account_limiter_events \
               WHERE ts < ?1 AND account_id NOT IN ({placeholders}) \
               ORDER BY ts ASC LIMIT ?{limit_slot} \
             )"
        );
        let mut binds: Vec<rusqlite::types::Value> = Vec::with_capacity(protected_list.len() + 2);
        binds.push(rusqlite::types::Value::Integer(cutoff));
        for id in protected_list {
            binds.push(rusqlite::types::Value::Text(id));
        }
        binds.push(rusqlite::types::Value::Integer(limit));
        return conn.execute(&sql, params_from_iter(binds.iter()));
    }
    let mut stmt = conn.prepare(
        "SELECT row_id, account_id FROM account_limiter_events WHERE ts < ?1 ORDER BY ts ASC LIMIT ?2",
    )?;
    let rows = stmt
        .query_map(params![cutoff, limit], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(stmt);
    let deletable: Vec<i64> = rows
        .into_iter()
        .filter(|(_, account_id)| !protected.contains(account_id))
        .map(|(row_id, _)| row_id)
        .collect();
    if deletable.is_empty() {
        return Ok(0);
    }
    let mut total_deleted = 0usize;
    for chunk in deletable.chunks(500) {
        let placeholders = std::iter::repeat("?").take(chunk.len()).collect::<Vec<_>>().join(",");
        let sql = format!("DELETE FROM account_limiter_events WHERE row_id IN ({placeholders})");
        total_deleted += conn.execute(&sql, params_from_iter(chunk.iter()))?;
    }
    Ok(total_deleted)
}

fn run_paced_prune_batches(
    db: &Db,
    snapshot: &PruneSnapshot,
    now: i64,
    batch_size: usize,
    max_batches: usize,
    pause: std::time::Duration,
    should_stop: impl Fn() -> bool,
) -> usize {
    let mut total_deleted = 0usize;
    for batch in 0..max_batches {
        if should_stop() {
            break;
        }
        let deleted = db
            .with_mut(|conn| -> rusqlite::Result<usize> {
                let tx = conn.transaction()?;
                let removed = prune_expired_with_snapshot(&tx, snapshot, now, batch_size)?;
                tx.commit()?;
                Ok(removed)
            })
            .and_then(Result::ok)
            .unwrap_or(0);
        total_deleted += deleted;
        if deleted < batch_size {
            break;
        }
        if batch + 1 < max_batches && !pause.is_zero() {
            std::thread::sleep(pause);
        }
    }
    total_deleted
}

fn maybe_prune_expired<V: Borrow<serde_json::Value>>(db: &Db, accounts: &[V], now: i64) {
    if crate::server::standby::is_draining() || crate::server::standby::bg_delay_active() {
        return;
    }
    let last = LAST_PRUNE_MS.load(Ordering::Acquire);
    if last != 0 && now.saturating_sub(last) < PRUNE_INTERVAL_MS {
        return;
    }
    if PRUNE_RUNNING
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return;
    }
    let rechecked = LAST_PRUNE_MS.load(Ordering::Acquire);
    if rechecked != 0 && now.saturating_sub(rechecked) < PRUNE_INTERVAL_MS {
        PRUNE_RUNNING.store(false, Ordering::Release);
        return;
    }
    LAST_PRUNE_MS.store(now, Ordering::Release);
    let snapshot = PruneSnapshot::from_accounts(accounts);
    let db = db.clone();
    let spawned = std::thread::Builder::new()
        .name("limiter-prune".to_string())
        .spawn(move || {
            let _guard = PruneRunningGuard;
            run_paced_prune_batches(
                &db,
                &snapshot,
                now,
                PRUNE_BATCH_SIZE,
                PRUNE_MAX_BATCHES,
                PRUNE_BATCH_PAUSE,
                crate::server::standby::is_draining,
            );
        });
    if spawned.is_err() {
        PRUNE_RUNNING.store(false, Ordering::Release);
    }
}

pub fn note(id: &str, request_id: &str, model: &str, channel: &str, tokens: i64, ts: i64) -> bool {
    if !should_record_event(id) { return false; }
    let Some(db) = DB.get().and_then(Option::as_ref) else { return false };
    let inserted = db.with_mut(|conn| {
        insert_event(conn, id, request_id, model, channel, tokens, ts)
    }).and_then(Result::ok).flatten();
    let Some(row_id) = inserted else { return false };
    update_facts(id, model, channel, tokens, ts, row_id);
    true
}

pub(crate) fn insert_event(
    conn: &rusqlite::Connection,
    id: &str,
    request_id: &str,
    model: &str,
    channel: &str,
    tokens: i64,
    ts: i64,
) -> rusqlite::Result<Option<i64>> {
    if id.is_empty() { return Ok(None); }
    // 额度台账独立于请求日志；关联 id 用于收尾幂等，清理日志不回退消耗。
    let changed = conn.execute(
        "INSERT OR IGNORE INTO account_limiter_events \
         (id, account_id, model, channel, ts, tokens, requests) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1)",
        params![if request_id.is_empty() { format!("{id}:{ts}:{model}") } else { request_id.to_string() },
            id, model, channel, ts, tokens.max(0)]
    )?;
    Ok((changed == 1).then(|| conn.last_insert_rowid()))
}

/// 只能在事务提交且数据库连接锁释放后更新，刷新路径按事实锁、数据库锁的顺序取锁。
pub(crate) fn update_facts(
    id: &str,
    model: &str,
    channel: &str,
    tokens: i64,
    ts: i64,
    row_id: i64,
) {
    if let Ok(mut facts) = slot().lock() {
        let now = logging::now_ms();
        for ((account, _), count) in facts.iter_mut() {
            if account != id || row_id <= count.watermark { continue; }
            count.advance(now);
            if ts < count.start || (count.end > 0 && ts >= count.end) { continue; }
            if !count.channel.is_empty() && count.channel != channel { continue; }
            if !count.models.is_empty() && !count.models.iter().any(|wanted| wanted.eq_ignore_ascii_case(model)) { continue; }
            count.add(Event { ts, model: model.to_string(), tokens: tokens.max(0), requests: 1 });
        }
    }
    crate::server::core::panel_events::notify(crate::server::core::panel_events::Change::Usage);
}
