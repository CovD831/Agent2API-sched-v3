use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use tokio::time::Instant;

use super::{cancellation, connections::ConnectionGuard, rotate, route_context::RequestRouting,
    usage::RequestTelemetry, RouteTarget, UpstreamService};
use crate::server::errors::GatewayError;

pub(super) async fn select(service: &UpstreamService, providers: &[&str], keys: &rotate::CooldownKeys<'_>,
    tried: &[String], pinned: Option<&str>, conversation: &str, routing: &RequestRouting,
    connection: &mut ConnectionGuard, telemetry: &Arc<RequestTelemetry>,
) -> Result<RouteTarget, GatewayError> {
    let wait_seconds = crate::server::core::runtime_capacity::limits().queue_wait_seconds;
    let wait_started = Instant::now();
    let deadline = wait_started + Duration::from_secs(wait_seconds);
    let mut excluded = tried.to_vec();
    let mut last_busy_detail: Option<String> = None;
    let notify = service.connections().changed_notify();
    loop {
        let wake = notify.notified();
        tokio::pin!(wake);
        wake.as_mut().enable();
        if telemetry.is_cancelled() { return Err(cancellation::cancelled_error()); }
        let selected = rotate::select_target_account_with_lease(service, providers, keys, &excluded, pinned, conversation, routing).await;
        match selected {
            Ok((target, _lease)) if target.account_id.is_none() && excluded.len() > tried.len() => {},
            Ok((target, lease)) => {
                let admitted = if lease.is_some() {
                    // `llm-pool-scheduler` 已原子完成 `maxConcurrent` 租约扣占；直接镜像登记，不再二次门控。
                    connection.rebind_with_lease(target.account_id.clone(), lease);
                    true
                } else {
                    let limit = target
                        .account
                        .as_ref()
                        .map(crate::server::core::routing::max_concurrent_of)
                        .unwrap_or(0);
                    connection.try_rebind(target.account_id.clone(), limit)
                };
                if admitted {
                    if pinned.is_none() && tried.is_empty() && target.account_id.is_some() {
                        service.governance.record_primary_pick(
                            keys.request_model(),
                            &target.provider,
                            crate::server::logging::now_ms(),
                        );
                    }
                    return Ok(target);
                }
                if pinned.is_none() {
                    if let Some(key) = target.attempt_key() { excluded.push(key); }
                    if excluded.len().saturating_sub(tried.len()) < 32 { continue; }
                }
            }
            Err(error)
                if matches!(
                    error.code.as_deref(),
                    Some(
                        "daily_cap_reached"
                            | "officeace_share_capped"
                            | "provider_share_capped"
                            | "sleep_shift_active"
                            | "account_rhythm_paced"
                    )
                ) =>
            {
                return Err(error);
            }
            Err(error) if error.code.as_deref() == Some("account_busy") || excluded.len() > tried.len() => {
                if error.code.as_deref() == Some("account_busy") && !error.message.is_empty() {
                    last_busy_detail = Some(error.message);
                }
            },
            Err(error) => return Err(error),
        }
        connection.rebind(None);
        if Instant::now() >= deadline {
            return Err(busy_timeout(
                providers,
                tried.len(),
                wait_started.elapsed(),
                wait_seconds,
                last_busy_detail.as_deref(),
            ));
        }
        let token = telemetry.cancel_token();
        tokio::select! {
            biased;
            _ = async { match token { Some(token) => token.cancelled().await, None => std::future::pending().await } } => {
                return Err(cancellation::cancelled_error());
            }
            _ = tokio::time::sleep_until(deadline) => {
                return Err(busy_timeout(
                    providers,
                    tried.len(),
                    wait_started.elapsed(),
                    wait_seconds,
                    last_busy_detail.as_deref(),
                ));
            }
            _ = &mut wake => {},
            _ = tokio::time::sleep(Duration::from_millis(100)) => {},
        }
        excluded.clear();
        excluded.extend_from_slice(tried);
    }
}

fn busy_timeout(
    providers: &[&str],
    tried_count: usize,
    waited: Duration,
    wait_seconds: u64,
    detail: Option<&str>,
) -> GatewayError {
    let detail_suffix = detail
        .filter(|d| !d.is_empty())
        .map(|d| format!(" 诊断={d}"))
        .unwrap_or_default();
    crate::server::logging::log_with_level(
        "[Upstream]",
        &format!(
            "⚠️ 路由内可用账号均忙，排队超时 (503 account_busy): 提供商=[{}] 已尝试排除={} 等待={}ms 上限={}s{}",
            providers.join(","),
            tried_count,
            waited.as_millis(),
            wait_seconds,
            detail_suffix,
        ),
        "warn",
    );
    busy()
}

fn busy() -> GatewayError {
    GatewayError::with_status(503, "当前路由内的账号均忙，排队等待超时，请稍后重试")
        .with_code("account_busy").with_reason("account_busy").with_retry_after_seconds(1)
}

pub(super) fn all_busy(accounts: &[Value], counts: &std::collections::HashMap<String, usize>, tried: &[String]) -> bool {
    let mut found = false;
    for account in accounts {
        let Some(id) = crate::server::core::routing::account_id(account) else { continue; };
        if account["enabled"] == false || account["hasCredentials"] == false
            || tried.contains(&crate::server::core::routing_groups::attempt_key(account)) { continue; }
        let limit = crate::server::core::routing::max_concurrent_of(account);
        if limit == 0 || counts.get(id).copied().unwrap_or(0) < limit as usize { return false; }
        found = true;
    }
    found
}
