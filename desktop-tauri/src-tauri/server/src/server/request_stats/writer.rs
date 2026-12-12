use crate::server::core::limiter;

use super::record::{clamp_model_cow, MAX_MODEL_CHARS};
use super::{daily, lifecycle, now_ms, retention, sql, stale_cutoff, NewRequestEntry, RequestSource, RequestStats, RunningProgress, MAX_RAW_ROWS};

pub(crate) struct LimiterEvent<'a> {
    pub account: &'a str,
    pub request: &'a str,
    pub model: &'a str,
    pub channel: &'a str,
    pub tokens: i64,
    pub started_at: i64,
    pub finished_at: i64,
}

#[derive(Clone, Debug)]
pub(crate) struct OwnedLimiterEvent {
    pub account: String,
    pub request: String,
    pub model: String,
    pub channel: String,
    pub tokens: i64,
    pub started_at: i64,
    pub finished_at: i64,
}

impl OwnedLimiterEvent {
    fn as_ref(&self) -> LimiterEvent<'_> {
        LimiterEvent {
            account: &self.account,
            request: &self.request,
            model: &self.model,
            channel: &self.channel,
            tokens: self.tokens,
            started_at: self.started_at,
            finished_at: self.finished_at,
        }
    }
}

const BATCH_FLUSH_DELAY_MS: u64 = 150;
const BATCH_IMMEDIATE_SETTLED: usize = 64;
const BATCH_IMMEDIATE_TOTAL: usize = 128;

impl LimiterEvent<'_> {
    fn insert(&self, conn: &rusqlite::Connection) -> rusqlite::Result<Option<i64>> {
        if !limiter::counter::should_record_event(self.account) {
            return Ok(None);
        }
        limiter::counter::insert_event(conn, self.account, self.request, self.model,
            self.channel, self.tokens, self.started_at)
    }

    fn committed(&self, row_id: i64) {
        limiter::counter::update_facts(self.account, self.model, self.channel,
            self.tokens, self.started_at, row_id);
        limiter::note_request_tokens(self.account, self.tokens, self.finished_at);
    }

    fn persist_without_stats(&self) {
        if limiter::counter::note(self.account, self.request, self.model, self.channel,
            self.tokens, self.started_at)
        {
            limiter::note_request_tokens(self.account, self.tokens, self.finished_at);
        }
    }
}

impl RequestStats {
    pub fn record(&self, entry: NewRequestEntry) {
        self.record_with_limiter(entry, None);
    }

    pub(crate) fn record_with_limiter(&self, entry: NewRequestEntry, limiter_event: Option<LimiterEvent<'_>>) {
        let record = entry.normalize();
        let bounds = self.retention_bounds();
        let maintain = self.should_maintain();
        let outcome = {
            let guard = self.guard();
            let _ = self.take_pending_started(&guard, &record.id);
            self.with_conn_mut(&guard, |conn| {
                let tx = conn.transaction()?;
                let terminal_exists = !record.id.is_empty() && sql::terminal_record_exists(&tx, &record.id)?;
                if !terminal_exists {
                    let updated = sql::update_running_request(&tx, &record)?;
                    if updated == 0 {
                        sql::insert_request(&tx, &record)?;
                    }
                    if maintain {
                        let exp_deleted = sql::delete_expired_requests(
                            &tx,
                            bounds.requests_ms,
                            retention::MAX_RETENTION_DELETE_BATCH,
                        )?;
                        self.prune_request_details_in_tx(&tx, now_ms(), false)?;
                        let trim_deleted = retention::trim_requests(&tx, bounds.request_count)?;
                        if exp_deleted as i64 >= retention::MAX_RETENTION_DELETE_BATCH
                            || trim_deleted as i64 >= retention::MAX_RETENTION_DELETE_BATCH
                        {
                            self.schedule_fast_maintenance(now_ms());
                        }
                    }
                    if !record.is_test {
                        self.add_to_daily_buffered(&tx, &record, now_ms())?;
                    }
                    if maintain {
                        daily::delete_daily_before(&tx, &bounds.daily_key)?;
                        self.evict_daily_buffer_before(&bounds.daily_key);
                    }
                    // 正文仅用于排障，其裁剪失败不能撤销请求记账。
                    if maintain {
                        if let Ok(raw_rows) = sql::count_raw(&tx) {
                            if raw_rows > MAX_RAW_ROWS {
                                let _ = sql::trim_raw_rows(&tx, raw_rows - MAX_RAW_ROWS);
                            }
                        }
                    }
                }
                // 僵尸收尾可能先于真实用量到达；终态不覆盖，额度仍按请求 ID 幂等补记。
                let row_id = limiter_event.as_ref().map(|event| event.insert(&tx)).transpose()?.flatten();
                tx.commit()?;
                Ok((!terminal_exists, row_id))
            })
        };
        if let Some((newly_persisted_terminal, _)) = outcome {
            if newly_persisted_terminal
                && !record.is_test
                && record.is_success()
                && !record.account_id.is_empty()
                && !record.provider.is_empty()
            {
                let used_tokens = record
                    .total_tokens
                    .max(record.prompt_tokens.saturating_add(record.completion_tokens))
                    .max(0) as u64;
                let effective_tokens = if record.prompt_tokens > 0 || record.completion_tokens > 0 {
                    record
                        .prompt_tokens
                        .saturating_sub(record.cache_read_tokens.max(0))
                        .max(0)
                        .saturating_add(record.completion_tokens.max(0)) as u64
                } else {
                    record
                        .total_tokens
                        .saturating_sub(record.cache_read_tokens.max(0))
                        .max(0) as u64
                };
                self.notify_settled_usage(
                    &record.provider,
                    &record.account_id,
                    record.ts,
                    used_tokens,
                    effective_tokens,
                );
            }
            self.filters_cache.note_written(
                &record.model,
                &record.upstream_model,
                &record.provider,
                &record.source.client,
                &record.source.api_key.filter_value(),
            );
            crate::server::core::panel_events::notify_requests();
        }
        if let Some(event) = limiter_event {
            match outcome {
                Some((_, Some(row_id))) => event.committed(row_id),
                // 日报等统计失败时保留独立额度台账的降级路径，不能因此漏计真实消耗。
                None => event.persist_without_stats(),
                Some((_, None)) => {}
            }
        }
    }

    pub fn record_started(
        &self,
        id: &str,
        ts: i64,
        model: &str,
        client_model: &str,
        client_reasoning: &str,
        source: &RequestSource,
        is_test: bool,
    ) {
        if id.is_empty() {
            return;
        }
        let model = clamp_model_cow(model);
        let client_model = clamp_model_cow(client_model);
        let bounds = self.retention_bounds();
        let maintain = self.should_maintain();
        let guard = self.guard();
        let ok = self.with_conn_mut(&guard, |conn| {
            let tx = conn.transaction()?;
            sql::insert_started_request(&tx, id, ts, &model, &client_model, client_reasoning, source, is_test)?;
            if !super::orphan_sweep_disabled() {
                lifecycle::finish_stale(&tx, stale_cutoff(), now_ms())?;
            }
            if maintain {
                let exp_deleted = sql::delete_expired_requests(
                    &tx,
                    bounds.requests_ms,
                    retention::MAX_RETENTION_DELETE_BATCH,
                )?;
                let trim_deleted = retention::trim_requests(&tx, bounds.request_count)?;
                if exp_deleted as i64 >= retention::MAX_RETENTION_DELETE_BATCH
                    || trim_deleted as i64 >= retention::MAX_RETENTION_DELETE_BATCH
                {
                    self.schedule_fast_maintenance(now_ms());
                }
            }
            tx.commit()
        }).is_some();
        if ok {
            self.filters_cache.note_written(
                &model,
                "",
                "",
                &source.client,
                &source.api_key.filter_value(),
            );
            crate::server::core::panel_events::notify_requests();
        }
    }

    fn schedule_write_flush(self: &std::sync::Arc<Self>, immediate: bool) {
        if self
            .write_flush_scheduled
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            )
            .is_ok()
        {
            if tokio::runtime::Handle::try_current().is_ok() {
                let stats = std::sync::Arc::clone(self);
                crate::spawn_task(async move {
                    if !immediate {
                        tokio::time::sleep(std::time::Duration::from_millis(BATCH_FLUSH_DELAY_MS)).await;
                    }
                    let _ = tokio::task::spawn_blocking(move || stats.flush_pending_writes()).await;
                });
            } else {
                self.flush_pending_writes();
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn enqueue_started(
        self: &std::sync::Arc<Self>,
        id: &str,
        ts: i64,
        model: &str,
        client_model: &str,
        client_reasoning: &str,
        source: &RequestSource,
        is_test: bool,
    ) {
        if id.is_empty() {
            return;
        }
        let model = clamp_model_cow(model);
        let client_model = clamp_model_cow(client_model);
        self.filters_cache.note_written(
            &model,
            "",
            "",
            &source.client,
            &source.api_key.filter_value(),
        );
        let total_len = self.push_pending_started(super::PendingStarted {
            id: id.to_string(),
            ts,
            model: model.into_owned(),
            client_model: client_model.into_owned(),
            client_reasoning: client_reasoning.to_string(),
            source: source.clone(),
            is_test,
        });
        self.schedule_write_flush(total_len >= BATCH_IMMEDIATE_TOTAL);
    }

    pub fn enqueue_running_progress(
        self: &std::sync::Arc<Self>,
        id: &str,
        mut progress: RunningProgress,
    ) {
        if id.is_empty() {
            return;
        }
        if progress.upstream_model.chars().nth(MAX_MODEL_CHARS).is_some() {
            progress.upstream_model = clamp_model_cow(&progress.upstream_model).into_owned();
        }
        self.filters_cache
            .note_written("", &progress.upstream_model, &progress.provider, "", "");
        let total_len = self.push_pending_progress(id.to_string(), progress);
        self.schedule_write_flush(total_len >= BATCH_IMMEDIATE_TOTAL);
    }

    pub(crate) fn enqueue_settled(
        self: &std::sync::Arc<Self>,
        entry: NewRequestEntry,
        limiter_event: Option<OwnedLimiterEvent>,
    ) {
        let record = entry.normalize();
        self.filters_cache.note_written(
            &record.model,
            &record.upstream_model,
            &record.provider,
            &record.source.client,
            &record.source.api_key.filter_value(),
        );
        let (settled_len, total_len) = self.push_pending_settled(record, limiter_event);
        self.schedule_write_flush(
            settled_len >= BATCH_IMMEDIATE_SETTLED || total_len >= BATCH_IMMEDIATE_TOTAL,
        );
    }

    pub fn flush_pending_started(&self) {
        self.flush_pending_writes();
    }

    pub fn flush_pending_writes(&self) {
        let guard = self.guard();
        let batch = self.drain_pending_writes(&guard);
        if batch.is_empty() {
            return;
        }
        let bounds = self.retention_bounds();
        let maintain = !batch.settled.is_empty() && self.should_maintain();
        let settled_count = batch.settled.len();
        let outcome = self.with_conn_mut(&guard, |conn| {
            let tx = conn.transaction()?;
            let mut any_changed = false;
            for item in batch.started.values() {
                any_changed |= sql::insert_started_request(
                    &tx,
                    &item.id,
                    item.ts,
                    &item.model,
                    &item.client_model,
                    &item.client_reasoning,
                    &item.source,
                    item.is_test,
                )?;
            }
            for (id, progress) in &batch.progress {
                let updated = sql::update_running_progress(&tx, id, progress)?;
                any_changed |= updated > 0;
            }
            let mut settled_results: Vec<(bool, Option<i64>)> = Vec::with_capacity(settled_count);
            let now = now_ms();
            for item in &batch.settled {
                let record = &item.record;
                let terminal_exists =
                    !record.id.is_empty() && sql::terminal_record_exists(&tx, &record.id)?;
                if !terminal_exists {
                    let updated = if item.folded_started {
                        0
                    } else {
                        sql::update_running_request(&tx, record)?
                    };
                    if updated == 0 {
                        sql::insert_request(&tx, record)?;
                    }
                    if !record.is_test {
                        self.add_to_daily_buffered(&tx, record, now)?;
                    }
                    any_changed = true;
                }
                let row_id = item
                    .limiter_event
                    .as_ref()
                    .map(|event| event.as_ref().insert(&tx))
                    .transpose()?
                    .flatten();
                settled_results.push((!terminal_exists, row_id));
            }
            if maintain {
                let exp_deleted = sql::delete_expired_requests(
                    &tx,
                    bounds.requests_ms,
                    retention::MAX_RETENTION_DELETE_BATCH,
                )?;
                self.prune_request_details_in_tx(&tx, now, false)?;
                let trim_deleted = retention::trim_requests(&tx, bounds.request_count)?;
                if exp_deleted as i64 >= retention::MAX_RETENTION_DELETE_BATCH
                    || trim_deleted as i64 >= retention::MAX_RETENTION_DELETE_BATCH
                {
                    self.schedule_fast_maintenance(now);
                }
                daily::delete_daily_before(&tx, &bounds.daily_key)?;
                self.evict_daily_buffer_before(&bounds.daily_key);
                if let Ok(raw_rows) = sql::count_raw(&tx) {
                    if raw_rows > MAX_RAW_ROWS {
                        let _ = sql::trim_raw_rows(&tx, raw_rows - MAX_RAW_ROWS);
                    }
                }
            }
            tx.commit()?;
            Ok((any_changed, settled_results))
        });
        drop(guard);

        match outcome {
            Some((any_changed, settled_results)) => {
                for (item, (newly_persisted_terminal, row_id)) in
                    batch.settled.iter().zip(settled_results.into_iter())
                {
                    let record = &item.record;
                    if newly_persisted_terminal
                        && !record.is_test
                        && record.is_success()
                        && !record.account_id.is_empty()
                        && !record.provider.is_empty()
                    {
                        let used_tokens = record
                            .total_tokens
                            .max(record.prompt_tokens.saturating_add(record.completion_tokens))
                            .max(0) as u64;
                        let effective_tokens = if record.prompt_tokens > 0 || record.completion_tokens > 0 {
                            record
                                .prompt_tokens
                                .saturating_sub(record.cache_read_tokens.max(0))
                                .max(0)
                                .saturating_add(record.completion_tokens.max(0)) as u64
                        } else {
                            record
                                .total_tokens
                                .saturating_sub(record.cache_read_tokens.max(0))
                                .max(0) as u64
                        };
                        self.notify_settled_usage(
                            &record.provider,
                            &record.account_id,
                            record.ts,
                            used_tokens,
                            effective_tokens,
                        );
                    }
                    if let (Some(event), Some(row_id)) = (item.limiter_event.as_ref(), row_id) {
                        event.as_ref().committed(row_id);
                    }
                }
                if any_changed {
                    crate::server::core::panel_events::notify_requests();
                }
            }
            None => {
                // 数据库异常降级路径：仍通过独立限额台账补记真实消耗。
                for item in &batch.settled {
                    if let Some(event) = item.limiter_event.as_ref() {
                        event.as_ref().persist_without_stats();
                    }
                }
            }
        }
    }

    pub fn sweep_stale_running(&self) {
        let bounds = self.retention_bounds();
        let guard = self.guard();
        let ok = self.with_conn_mut(&guard, |conn| {
            let tx = conn.transaction()?;
            self.flush_daily_in_conn(&tx)?;
            if !super::orphan_sweep_disabled() {
                lifecycle::finish_stale(&tx, stale_cutoff(), now_ms())?;
                self.clear_daily_buffer();
            }
            daily::delete_daily_before(&tx, &bounds.daily_key)?;
            self.evict_daily_buffer_before(&bounds.daily_key);
            tx.commit()
        }).is_some();
        if ok {
            crate::server::core::panel_events::notify_requests();
        }
    }

    pub fn update_running(&self, id: &str, progress: &RunningProgress) {
        if id.is_empty() {
            return;
        }
        let clamped_progress = (progress.upstream_model.chars().nth(MAX_MODEL_CHARS).is_some()).then(|| {
            let mut copy = progress.clone();
            copy.upstream_model = clamp_model_cow(&progress.upstream_model).into_owned();
            copy
        });
        let progress = clamped_progress.as_ref().unwrap_or(progress);
        let guard = self.guard();
        let pending = self.take_pending_started(&guard, id);
        let outcome = self.with_conn_mut(&guard, |conn| {
            let tx = conn.transaction()?;
            let mut changed = false;
            if let Some(item) = pending.as_ref() {
                changed |= sql::insert_started_request(
                    &tx,
                    &item.id,
                    item.ts,
                    &item.model,
                    &item.client_model,
                    &item.client_reasoning,
                    &item.source,
                    item.is_test,
                )?;
            }
            let updated = sql::update_running_progress(&tx, id, progress)?;
            changed |= updated > 0;
            tx.commit()?;
            Ok(changed)
        });
        if outcome == Some(true) {
            self.filters_cache.note_written("", &progress.upstream_model, &progress.provider, "", "");
            crate::server::core::panel_events::notify_requests();
        }
    }
}
