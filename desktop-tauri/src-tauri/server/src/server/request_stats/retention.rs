use chrono::Duration as ChronoDuration;
use rusqlite::{params, Connection};

use crate::server::config::{
    DEFAULT_DAILY_RETENTION_DAYS, DEFAULT_REQUEST_RETENTION_COUNT, DEFAULT_REQUEST_RETENTION_DAYS,
    RETENTION_MAX_COUNT, RETENTION_MAX_DAYS, RETENTION_MIN_COUNT, RETENTION_MIN_DAYS,
};

use super::clock::{date_key, local_midnight_ms, today};
use super::sql;

pub const KEY_REQUEST_DETAIL_RETENTION_HOURS: &str = "requestDetailRetentionHours";
const MIN_DETAIL_RETENTION_HOURS: i64 = 1;
const MAX_DETAIL_RETENTION_HOURS: i64 = 720;

pub(super) fn detail_cutoff_ms(conn: &Connection, now_ms: i64) -> Option<i64> {
    let raw: Option<String> = conn
        .query_row(
            "SELECT value FROM kv WHERE key = ?1 LIMIT 1",
            [KEY_REQUEST_DETAIL_RETENTION_HOURS],
            |row| row.get(0),
        )
        .ok()?;
    let raw = raw?;
    let value: serde_json::Value = serde_json::from_str(raw.trim()).ok()?;
    let hours = match &value {
        serde_json::Value::Number(num) => num.as_i64(),
        serde_json::Value::String(text) => text.trim().parse::<i64>().ok(),
        _ => None,
    }?;
    (hours > 0).then(|| {
        let clamped = hours.clamp(MIN_DETAIL_RETENTION_HOURS, MAX_DETAIL_RETENTION_HOURS);
        now_ms.saturating_sub(clamped.saturating_mul(3_600_000))
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Retention {
    pub request_days: i64,
    pub request_count: i64,
    pub daily_days: i64,
}

impl Default for Retention {
    fn default() -> Self {
        Self {
            request_days: DEFAULT_REQUEST_RETENTION_DAYS,
            request_count: DEFAULT_REQUEST_RETENTION_COUNT,
            daily_days: DEFAULT_DAILY_RETENTION_DAYS,
        }
    }
}

impl Retention {
    pub(super) fn normalized(self) -> Self {
        Self {
            request_days: self.request_days.clamp(RETENTION_MIN_DAYS, RETENTION_MAX_DAYS),
            request_count: self.request_count.clamp(RETENTION_MIN_COUNT, RETENTION_MAX_COUNT),
            daily_days: self.daily_days.clamp(RETENTION_MIN_DAYS, RETENTION_MAX_DAYS),
        }
    }
}

pub(super) struct RetentionBounds {
    pub(super) requests_ms: i64,
    pub(super) request_count: i64,
    pub(super) daily_key: String,
}

impl RetentionBounds {
    pub(super) fn of(retention: Retention) -> Self {
        let now_day = today();
        Self {
            requests_ms: local_midnight_ms(now_day - ChronoDuration::days(retention.request_days - 1)),
            request_count: retention.request_count,
            daily_key: date_key(now_day - ChronoDuration::days(retention.daily_days - 1)),
        }
    }
}

/// 单次事务裁剪 `requests` / `request_raw` 的最大行数上限。
/// 实测百万行库单次删 5,000 行约占写锁 1.8s；分批限制在 2,000 行以内，
/// 避免在线下调 `requestLogRetentionCount` / `requestLogRetentionDays` 时长时间阻塞整个网关。
pub(super) const MAX_RETENTION_DELETE_BATCH: i64 = 2_000;

// 调用方持有事务；正文先于明细删除，按天聚合不受数量裁剪影响。
pub(super) fn trim_requests(conn: &Connection, max: i64) -> rusqlite::Result<usize> {
    let overflow = (sql::count_all(conn)? as i64 - max).max(0);
    if overflow == 0 {
        return Ok(0);
    }
    let batch = overflow.min(MAX_RETENTION_DELETE_BATCH);
    conn.execute(
        "DELETE FROM request_raw WHERE id IN \
         (SELECT id FROM requests ORDER BY ts ASC, row_id ASC LIMIT ?1)",
        params![batch],
    )?;
    conn.execute(
        "DELETE FROM requests WHERE row_id IN \
         (SELECT row_id FROM requests ORDER BY ts ASC, row_id ASC LIMIT ?1)",
        params![batch],
    )
}
