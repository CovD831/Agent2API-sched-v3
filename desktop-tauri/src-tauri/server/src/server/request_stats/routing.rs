//! 路由页的轻量指标与历史回放；按请求模型隔离，不把映射目标的其它请求混进来。

use rusqlite::{params_from_iter, types::Value as SqlValue};
use serde_json::{json, Value};

use super::{entry_json, sql, RequestStats};

impl RequestStats {
    pub fn routing_metrics(&self, model: Option<&str>) -> Value {
        let start = chrono::Local::now().date_naive().and_hms_opt(0, 0, 0)
            .and_then(|time| time.and_local_timezone(chrono::Local).earliest())
            .map(|time| time.timestamp_millis()).unwrap_or(0);
        let model = model.unwrap_or("").trim();
        let started_at = crate::server::logging::process_started_at();
        let loaded = self.with_read_conn(|conn| {
            // 进程今日启动时在途行时间必然 >= 今日零点，直接单走 idx_requests_ts；
            // 跨天运行再补 status=0 分支命中 idx_requests_running，避免扫历史行。
            let time_clause = if started_at >= start {
                "ts >= ?1"
            } else {
                "(ts >= ?1 OR (status = 0 AND error IS NULL AND ts >= ?2))"
            };
            let (metrics_sql, metrics_params): (String, Vec<SqlValue>) = if model.is_empty() {
                (
                    format!(
                        "SELECT COALESCE(SUM(status = 0 AND error IS NULL AND ts >= ?2), 0),
                         COALESCE(SUM(ts >= ?1 AND (status <> 0 OR error IS NOT NULL) AND is_test = 0), 0),
                         COALESCE(SUM(ts >= ?1 AND status >= 200 AND status < 300 AND error IS NULL AND is_test = 0), 0),
                         COALESCE(SUM(CASE WHEN ts >= ?1 AND status >= 200 AND status < 300 AND error IS NULL AND is_test = 0 THEN duration_ms ELSE 0 END), 0)
                         FROM requests WHERE {time_clause}"
                    ),
                    vec![SqlValue::Integer(start), SqlValue::Integer(started_at)],
                )
            } else {
                (
                    format!(
                        "SELECT COALESCE(SUM(status = 0 AND error IS NULL AND ts >= ?2), 0),
                         COALESCE(SUM(ts >= ?1 AND (status <> 0 OR error IS NOT NULL) AND is_test = 0), 0),
                         COALESCE(SUM(ts >= ?1 AND status >= 200 AND status < 300 AND error IS NULL AND is_test = 0), 0),
                         COALESCE(SUM(CASE WHEN ts >= ?1 AND status >= 200 AND status < 300 AND error IS NULL AND is_test = 0 THEN duration_ms ELSE 0 END), 0)
                         FROM requests WHERE {time_clause} AND COALESCE(NULLIF(client_model, ''), model) = ?3 COLLATE NOCASE"
                    ),
                    vec![
                        SqlValue::Integer(start),
                        SqlValue::Integer(started_at),
                        SqlValue::Text(model.to_string()),
                    ],
                )
            };
            let (running, requests, successful, duration): (i64, i64, i64, i64) = conn.query_row(
                &metrics_sql,
                params_from_iter(metrics_params.iter()),
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )?;
            let mut counts = serde_json::Map::new();
            if running > 0 {
                let (running_sql, running_params): (&str, Vec<SqlValue>) = if model.is_empty() {
                    (
                        "SELECT account_id, COUNT(*) FROM requests
                         WHERE status = 0 AND error IS NULL AND ts >= ?1 AND account_id <> ''
                         GROUP BY account_id",
                        vec![SqlValue::Integer(started_at)],
                    )
                } else {
                    (
                        "SELECT account_id, COUNT(*) FROM requests
                         WHERE status = 0 AND error IS NULL AND ts >= ?1
                           AND COALESCE(NULLIF(client_model, ''), model) = ?2 COLLATE NOCASE
                           AND account_id <> ''
                         GROUP BY account_id",
                        vec![SqlValue::Integer(started_at), SqlValue::Text(model.to_string())],
                    )
                };
                let mut stmt = conn.prepare(running_sql)?;
                let mut rows = stmt.query(params_from_iter(running_params.iter()))?;
                while let Some(row) = rows.next()? {
                    counts.insert(row.get::<_, String>(0)?, Value::from(row.get::<_, i64>(1)?));
                }
            }
            Ok(json!({
                "running": running,
                "todayRequests": requests,
                "todaySuccessRate": if requests > 0 { Some(successful as f64 * 100.0 / requests as f64) } else { None },
                "averageDurationMs": if successful > 0 { Some(duration / successful) } else { None },
                "accountRunning": counts,
            }))
        });
        loaded.unwrap_or_else(|| json!({ "available": false }))
    }

    pub fn routing_replays(&self, model: Option<&str>, offset: usize, limit: usize, status: &str) -> Value {
        let model = model.unwrap_or("").trim();
        let limit = limit.clamp(1, 100);
        let has_route = "(((r.detail_flags & 32) <> 0 AND (r.detail_flags & 1) <> 0) OR ((r.detail_flags & 32) = 0 AND r.route IS NOT NULL))";
        let status_clause = match status {
            "error" => " AND r.status <> 0 AND NOT (r.status >= 200 AND r.status < 300 AND r.error IS NULL)",
            "sticky" => " AND CASE WHEN (r.detail_flags & 32) <> 0 THEN ((r.detail_flags & 16) <> 0) WHEN json_valid(r.route) THEN json_extract(r.route, '$.stickyHit') = 1 ELSE 0 END = 1",
            _ => "",
        };
        let mut base_params: Vec<SqlValue> = Vec::new();
        let model_clause = if model.is_empty() {
            ""
        } else {
            base_params.push(SqlValue::Text(model.to_string()));
            " AND r.model = ?1 COLLATE NOCASE"
        };
        let limit_idx = base_params.len() + 1;
        let offset_idx = base_params.len() + 2;
        let loaded = self.with_read_conn(|conn| {
            let query = format!(
                "SELECT {} FROM {} WHERE {has_route}{model_clause}{status_clause}
                 ORDER BY r.ts DESC, r.row_id DESC LIMIT ?{limit_idx} OFFSET ?{offset_idx}",
                sql::REQUEST_JOIN_COLUMNS,
                sql::REQUEST_DETAILS_JOIN,
            );
            let mut page_params = base_params.clone();
            page_params.push(SqlValue::Integer(limit as i64));
            page_params.push(SqlValue::Integer(offset as i64));
            let mut stmt = conn.prepare(&query)?;
            let mut rows = stmt.query(params_from_iter(page_params.iter()))?;
            let mut entries = Vec::new();
            while let Some(row) = rows.next()? {
                entries.push(entry_json(&sql::decode_request(row)?));
            }
            let matched: i64 = if offset == 0 && entries.len() < limit {
                entries.len() as i64
            } else {
                conn.query_row(
                    &format!("SELECT COUNT(*) FROM requests r WHERE {has_route}{model_clause}{status_clause}"),
                    params_from_iter(base_params.iter()),
                    |row| row.get(0),
                )?
            };
            Ok(json!({ "entries": entries, "matched": matched, "offset": offset, "limit": limit }))
        });
        loaded.unwrap_or_else(|| json!({ "entries": [], "matched": 0, "available": false }))
    }
}
