//! 凭证自动维护：把「已过期 / 临期」的账号凭证批量刷一遍。
//!
//! ── 这个模块解决什么问题 ─────────────────────────────────────
//! 转发链路本来就有懒刷新（各家适配器的 `ensure_access_token` 在临期时自己续期），
//! 所以**转发不受影响**。缺的是「没人请求的时候」这一面：账号页上的「有效期」
//! 一直显示已过期，用户以为凭证坏了 —— 而它只是没被碰过。
//! 本模块就是那个「定期碰一下」的动作：遍历账号 → 问适配器要不要刷 → 刷。
//!
//! ── 为什么判定逻辑在适配器而不是这里 ─────────────────────────
//! 「过期时间在哪个字段、什么算临期」是**各家的知识**：workbuddy 的过期时间在
//! 会话的 `auth.expiresAt`、小浣熊在 JWT 的 `exp`（公开形态里叫 `tokenExpiresAt`）、
//! AutoClaw 在凭证的 `expiresAt`，三家的临期窗口还各不相同（5 分钟 / 5 分钟 /
//! 5 分钟）。壳侧曾按「顶层 `expiresAt`」这一个字段名做判断，于是小浣熊账号
//! （字段名不同）**永远被判成无需刷新** —— 全部过期也不刷，且界面上看不出原因。
//! 现在这条判断收进 `ProviderAdapter::credentials_expiring`，加一家 provider
//! 不必再改本模块，也不会再出现「字段名对不上」的静默失效。
//!
//! ── 为什么先过滤再刷新（重要）────────────────────────────────
//! 先过 `supports_refresh()` 与 `credentials_expiring()` 两道闸，再动手调
//! `refresh_access_token`。理由：那个方法对「没有续期手段」的家会返回 Err
//! （这是它的契约，见 `api::accounts::refresh_account` 的用法）——
//! 拿全部账号直接调，会把 CatPaw（没有刷新接口）、没有 refreshToken 的账号
//! 全部变成失败记录，每轮刷屏一次日志，真正需要关注的失败反而被淹掉。
//!
//! ── 为什么失败不上抛（HTTP 层永远 2xx）──────────────────────
//! 这是一个**批量**动作，「整体跑完了，其中两个账号没刷上」是最常见的结局。
//! 把单个账号的失败变成整体非 2xx，会让调用方（后台维护、将来的手动入口）
//! 必须去解析错误响应才能知道「到底刷成了几个」，而它真正要的就是那份逐条
//! 结果。因此失败全部落在 `results[i].status = "failed"` 里，由界面决定怎么
//! 展示。真正会抛错的只有「整个请求都发不出去」那一层（由 HTTP 客户端负责）。
//!
//! ── 锁与 panic 的两条硬约束 ─────────────────────────────────
//!   1. **不持锁跨 await**：账号快照取完即释放锁，临期判定与网络刷新
//!      都在锁外逐个 await；
//!   2. **不 unwrap/expect**：本模块在后台任务与 HTTP handler 两条路径上跑，
//!      而 release 是 `panic = "abort"`，任何一处 panic 都会带走整个应用。
//!
//! 与 `auto_checkin.rs` 同构：外层只负责「何时做」，做事的逻辑在这里，
//! 调用点（启动 + 周期循环）在 `ServerState::bootstrap`。

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, OnceLock};

use futures::future::join_all;
use serde_json::{json, Value};

use crate::server::core::account_store::AccountStore;
use crate::server::core::providers::adapter::ProviderAdapter;
use crate::server::errors::GatewayError;
use crate::server::logging;

/// 逐条结果的状态取值（**字符串本身就是给前端与日志看的契约**）
pub const STATUS_REFRESHED: &str = "refreshed";
/// 不需要刷新，或该家不支持主动刷新
pub const STATUS_SKIPPED: &str = "skipped";
/// 尝试刷新但失败（结果里带可读的 `message`）
pub const STATUS_FAILED: &str = "failed";

/// 不可恢复错误（需重新网页登录、令牌已消费、封禁等）的退避冷却：6 小时。
const PERMANENT_BACKOFF_MS: i64 = 6 * 3_600_000;
/// 临时性/风控错误（如 HTTP 418 CloudWAF、429、5xx、超时）的初始退避：30 分钟，指数递增至 4 小时。
const TRANSIENT_BASE_BACKOFF_MS: i64 = 30 * 60_000;
const TRANSIENT_MAX_BACKOFF_MS: i64 = 4 * 3_600_000;
const BACKOFF_STALE_TTL_MS: i64 = 24 * 3_600_000;

#[derive(Clone, Debug)]
struct RefreshBackoff {
    stamp: (i64, i64),
    failures: u32,
    next_retry_at: i64,
    last_reason: String,
}

#[derive(Default)]
struct BackoffTable {
    entries: HashMap<String, RefreshBackoff>,
}

static BACKOFF: OnceLock<Mutex<BackoffTable>> = OnceLock::new();

fn backoff_table() -> &'static Mutex<BackoffTable> {
    BACKOFF.get_or_init(|| Mutex::new(BackoffTable::default()))
}

fn json_i64(value: Option<&Value>) -> i64 {
    let Some(value) = value else { return 0 };
    value
        .as_i64()
        .or_else(|| value.as_u64().map(|v| v.min(i64::MAX as u64) as i64))
        .or_else(|| {
            value
                .as_f64()
                .filter(|v| v.is_finite())
                .map(|v| v as i64)
        })
        .unwrap_or(0)
}

fn public_credential_stamp(account: &Value) -> (i64, i64) {
    let expires_at = [
        "accessTokenExpiresAt",
        "tokenExpiresAt",
        "expiresAt",
        "tokenExpireAt",
    ]
    .into_iter()
    .map(|key| json_i64(account.get(key)))
    .find(|value| *value > 0)
    .unwrap_or(0);
    let updated_at = json_i64(account.get("updatedAt"));
    (expires_at, updated_at)
}

fn is_non_recoverable_refresh_error(message: &str) -> bool {
    const CN_MARKERS: &[&str] = &[
        "请重新网页登录",
        "请重新登录",
        "重新登录",
        "一次性续期结果未确认",
        "账号已被停用",
        "账号已被封禁",
        "已被停用或封禁",
        "登录凭据已被拒绝",
        "刷新令牌已过期",
        "未产生变化",
    ];
    if CN_MARKERS.iter().any(|marker| message.contains(marker)) {
        return true;
    }
    let lower = message.to_ascii_lowercase();
    const ASCII_MARKERS: &[&str] = &[
        "sts5.1806",
        "sts5.1807",
        "refresh token has been used",
        "user cannot be found",
        "410004",
        "refresh_token_expired",
        "invalid_grant",
        "public_key_jwk",
    ];
    ASCII_MARKERS.iter().any(|marker| lower.contains(marker))
}

fn compute_backoff_ms(message: &str, failures: u32) -> i64 {
    if is_non_recoverable_refresh_error(message) {
        return PERMANENT_BACKOFF_MS;
    }
    let shift = failures.saturating_sub(1).min(4);
    TRANSIENT_BASE_BACKOFF_MS
        .saturating_mul(1_i64 << shift)
        .min(TRANSIENT_MAX_BACKOFF_MS)
}

fn compact_backoff_reason(message: &str) -> String {
    let safe = crate::server::core::maintenance::types::safe_message(message);
    let cleaned: String = safe
        .chars()
        .map(|ch| if ch.is_control() { ' ' } else { ch })
        .take(120)
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        "上次刷新失败".to_string()
    } else {
        trimmed.to_string()
    }
}

impl BackoffTable {
    fn check_active(&mut self, id: &str, current_stamp: (i64, i64), now_ms: i64) -> Option<String> {
        let Some(entry) = self.entries.get(id) else {
            return None;
        };
        if entry.stamp != current_stamp {
            self.entries.remove(id);
            return None;
        }
        if now_ms < entry.next_retry_at {
            let remaining_ms = entry.next_retry_at.saturating_sub(now_ms);
            let remaining_mins = (remaining_ms.saturating_add(59_999) / 60_000).max(1);
            return Some(format!(
                "上次刷新失败，退避冷却中（约 {} 分钟后重试：{}）",
                remaining_mins, entry.last_reason
            ));
        }
        None
    }

    fn record_failure(&mut self, id: &str, current_stamp: (i64, i64), message: &str, now_ms: i64) {
        let failures = match self.entries.get(id) {
            Some(prev) if prev.stamp == current_stamp => prev.failures.saturating_add(1),
            _ => 1,
        };
        let delay = compute_backoff_ms(message, failures);
        self.entries.insert(
            id.to_string(),
            RefreshBackoff {
                stamp: current_stamp,
                failures,
                next_retry_at: now_ms.saturating_add(delay),
                last_reason: compact_backoff_reason(message),
            },
        );
    }

    fn clear(&mut self, id: &str) {
        self.entries.remove(id);
    }

    fn prune_missing(&mut self, existing_ids: &HashMap<String, Arc<Value>>, now_ms: i64) {
        self.entries.retain(|id, entry| {
            existing_ids.contains_key(id)
                && now_ms.saturating_sub(entry.next_retry_at) < BACKOFF_STALE_TTL_MS
        });
    }
}

fn check_refresh_backoff(id: &str, current_stamp: (i64, i64), now_ms: i64) -> Option<String> {
    backoff_table()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .check_active(id, current_stamp, now_ms)
}

fn record_refresh_failure(id: &str, current_stamp: (i64, i64), message: &str, now_ms: i64) {
    backoff_table()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .record_failure(id, current_stamp, message, now_ms);
}

fn clear_refresh_backoff(id: &str) {
    backoff_table()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clear(id);
}

fn prune_refresh_backoff(existing_ids: &HashMap<String, Arc<Value>>, now_ms: i64) {
    backoff_table()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .prune_missing(existing_ids, now_ms);
}

/// 周期维护的**默认**间隔说明：10 分钟（可在定时任务页配置 1–1440 分钟）。
///
/// ── 临期窗口如何与维护间隔配合 ─────────────────────────────────
/// 多家提供商自带的临期窗口只有 3～5 分钟，若只按自带窗口判定，在默认 10 分钟
/// 间隔下经常上一轮因还剩 6～10 分钟跳过、下一轮到点时已跌到 0 分（已过期）。
/// 因此本模块每次检查都会把「当前维护间隔 + 5 分钟缓冲」作为最小提前量传给
/// 适配器/插件，与各家原有提前量取较大值；正常对话的按需续期仍走各家原窗口，
/// 不受维护间隔影响。
pub const MAINTENANCE_BUFFER_MS: i64 = 5 * 60_000;

/// 本轮凭证维护要求的最小临期提前量（毫秒）：维护间隔 + 5 分钟缓冲。
pub fn maintenance_lead_ms() -> i64 {
    let minutes = crate::server::config::scheduled_settings()
        .credential_maintenance
        .interval
        .max(1);
    minutes
        .saturating_mul(60_000)
        .saturating_add(MAINTENANCE_BUFFER_MS)
}

/// 遍历全部账号，把「该家支持刷新 且 凭证已过期 / 临期」的那些刷新一遍。
///
/// 返回**逐账号**结果：`[{ id, provider, status, message? }, ...]`，顺序与账号
/// 文件一致（快照顺序）。`status` 取本模块顶部的三个常量之一；`message` 只在
/// `skipped`（说明为什么跳过）与 `failed`（上游/本地的失败原因）时出现。
///
/// ── 结果里的账号范围 ─────────────────────────────────────────
/// **每个账号都有一条**（含禁用账号与不支持刷新的家），这样汇总里的
/// 成功 / 跳过 / 失败三个数能对上账号总数，界面不必自己补算。
/// 代价是每轮返回十几到二十条记录 —— 这是 127.0.0.1 上的一次本地调用，
/// 相比「要刷新谁」这个信息本身，传输开销可以忽略。
///
/// ── 失败隔离 ────────────────────────────────────────────────
/// 单个账号刷新失败只记一条失败结果与一行日志，**不影响其余账号**：
/// 一个 refreshToken 被吊销的账号不该让整批维护停摆。
///
/// ── 返回值不泄露凭证 ────────────────────────────────────────
/// 只回 `id` / `provider` / 状态 / 文案，绝不回 token 内容。`GatewayError` 的
/// 文案本来也由我们构造（不含凭证），与 `/api/accounts/refresh` 报给前端的是
/// 同一份口径。
/// 调一次刷新并**核对凭证是否真的推进**（issue #407）。
///
/// 适配器返回 Ok 只代表「这次调用没报错」：它可能什么都没刷到（上游原样回了
/// 旧值、插件自己吞了失败），而账号记录一个字节没动。这里在刷新前后各取一次
/// 指纹（`expiresAt` / `updatedAt`），两者都没推进就转成错误 —— 于是自动维护
/// 记 ❌、手动刷新回非 2xx，静默失效第一次发生就会暴露。
///
/// `expiresAt` 或 `updatedAt` **任一**推进都算成功：有些家刷新后只换 token
/// 不延长有效期（反过来也有），单看一个字段会误判。账号读不到时放行 ——
/// 那是「记录不存在」的问题，由刷新本身报错，不该在这里编一个。
pub async fn refresh_checked(
    store: &AccountStore,
    adapter: &dyn ProviderAdapter,
    id: &str,
) -> Result<String, GatewayError> {
    let before = store.credential_stamp(id);
    let token = adapter.refresh_access_token(store, id).await?;
    let after = store.credential_stamp(id);
    if let (Some((expires_before, updated_before)), Some((expires_after, updated_after))) =
        (before, after)
    {
        if expires_after <= expires_before && updated_after <= updated_before {
            return Err(GatewayError::with_status(
                502,
                format!(
                    "账号 {id} 的凭证刷新未产生变化（适配器报成功但凭据未更新），请重新登录该账号"
                ),
            ));
        }
    }
    clear_refresh_backoff(id);
    Ok(token)
}

pub async fn refresh_expiring_accounts(store: &AccountStore) -> Vec<Value> {
    refresh_selected_accounts(store, None).await
}

pub async fn refresh_selected_accounts(store: &AccountStore, selected: Option<&[String]>) -> Vec<Value> {
    refresh_accounts(store, selected, &[]).await
}

pub async fn refresh_accounts(store: &AccountStore, selected: Option<&[String]>, forced: &[String]) -> Vec<Value> {
    let before = crate::server::core::maintenance::types::accounts(store);
    let snapshot = store.routing_snapshot_fresh();
    let accounts: Vec<std::sync::Arc<Value>> = snapshot
        .public_accounts
        .iter()
        .filter(|account| selected.is_none_or(|ids| account.get("id").and_then(Value::as_str).is_some_and(|id| ids.iter().any(|allowed| allowed == id))))
        .cloned()
        .collect();

    // 第一遍：分拣出「待刷新」的清单，其余当场落 skipped 结果。
    // 插件临期判定通过异步 RPC 取回，下面那一遍只做网络刷新。
    //
    // 结果按**账号下标**占位（`slots[i]`），刷新那一遍写回各自的位置 ——
    // 于是返回顺序与账号列表一致，而不是「先一堆跳过、后面才是刷新的」。
    // 界面上逐条对照时，顺序一致省掉一次按 id 重排。
    let min_lead_ms = maintenance_lead_ms();
    let now_ms = logging::now_ms();
    let mut slots: Vec<Option<Value>> = vec![None; accounts.len()];
    // 待刷新项带着适配器本身（而不是 `ProviderKind`）：插件家没有枚举值，
    // 而这里已经查过一次表，再查一次是白费
    let mut pending: Vec<(
        usize,
        String,
        String,
        Arc<dyn ProviderAdapter>,
        (i64, i64),
    )> = Vec::new();
    for (index, account) in accounts.iter().enumerate() {
        let id = account
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if id.is_empty() {
            continue;
        }
        let provider = account
            .get("provider")
            .and_then(Value::as_str)
            .unwrap_or("");
        if account.get("needsRelogin").and_then(Value::as_bool) == Some(true) {
            clear_refresh_backoff(&id);
            slots[index] = Some(skipped(&id, provider, "登录授权已失效，需要重新登录该账号"));
            continue;
        }
        // 判据只有两条：该家支持刷新 + 这个账号的凭证确实临期。
        // **不按 enabled 过滤**：禁用是「转发别用它」，不是「别维护它」——
        // 账号页对禁用账号同样显示有效期，漏刷会让它一直挂着「已过期」，
        // 正是本次要修的那类问题；而刷新本身不改启用状态，没有副作用。
        // 未注册的 provider id（手改文件塞进来的）没有适配器可问，如实跳过
        // ── 用 `adapter_by_id` 而不是 `kind_from_id` ────────────────
        // 插件家的 id 不在枚举里，但它们**有续期能力**（`supports_refresh`
        // 由握手带回）。只认枚举会让插件家的凭证永远不自动续期 —— 症状是
        // 用户看到账号「已过期」而网关什么都不做。
        let Some(adapter) = crate::server::core::providers::adapter::adapter_by_id(provider) else {
            slots[index] = Some(skipped(&id, provider, "未注册的提供商"));
            continue;
        };
        if !adapter.supports_refresh() {
            slots[index] = Some(skipped(
                &id,
                provider,
                "该提供商不支持主动刷新凭证（没有续期手段）",
            ));
            continue;
        }
        let is_forced = forced.iter().any(|account_id| account_id == &id);
        let bypass_backoff = selected.is_some() || is_forced;
        let pre_stamp = public_credential_stamp(account.as_ref());
        if !bypass_backoff {
            if let Some(reason) = check_refresh_backoff(&id, pre_stamp, now_ms) {
                slots[index] = Some(skipped(&id, provider, &reason));
                continue;
            }
        }
        if !is_forced {
            match adapter
                .check_credentials_expiring_within(store, &id, min_lead_ms)
                .await
            {
                Ok(true) => {}
                Ok(false) => {
                    slots[index] = Some(skipped(&id, provider, "凭证未过期或临期"));
                    continue;
                }
                Err(error) => {
                    record_refresh_failure(&id, pre_stamp, &error.message, logging::now_ms());
                    slots[index] = Some(json!({
                        "id": id,
                        "provider": provider,
                        "status": STATUS_FAILED,
                        "message": crate::server::core::maintenance::types::safe_message(&error.message),
                        "code": error.code,
                    }));
                    continue;
                }
            }
        }
        pending.push((index, id, provider.to_string(), adapter, pre_stamp));
    }

    let pending_was_empty = pending.is_empty();
    if pending_was_empty {
        logging::verbose(
            "[Accounts]",
            &format!("凭证自动维护：本轮没有可续期的账号（共 {} 个）", accounts.len()),
        );
    } else {
        logging::verbose(
            "[Accounts]",
            &format!("检测到 {} 个临期账号，开始自动刷新凭证…", pending.len()),
        );
    }

    // 按提供商分组：跨提供商并发推进，同提供商内保持串行以避开风控。
    let mut by_provider: BTreeMap<
        String,
        Vec<(usize, String, Arc<dyn ProviderAdapter>, (i64, i64))>,
    > = BTreeMap::new();
    for (index, id, provider, adapter, pre_stamp) in pending {
        by_provider
            .entry(provider)
            .or_default()
            .push((index, id, adapter, pre_stamp));
    }

    let before_ref = &before;
    let group_results = join_all(by_provider.into_iter().map(|(provider, group)| async move {
        let mut out = Vec::with_capacity(group.len());
        for (index, id, adapter, pre_stamp) in group {
            if store.needs_relogin(&id) {
                clear_refresh_backoff(&id);
                out.push((
                    index,
                    skipped(&id, &provider, "登录授权已失效，需要重新登录该账号"),
                ));
                continue;
            }
            let started = std::time::Instant::now();
            let credential_stamp = store.credential_stamp(&id);
            let _refresh_guard =
                crate::server::core::upstream::scheduler_bridge::acquire_refresh_guard(&id).await;
            let result = refresh_checked(store, adapter.as_ref(), &id).await.map(|_| ());
            let mut row = match &result {
                Ok(_) => json!({
                    "id": id,
                    "provider": provider,
                    "status": STATUS_REFRESHED,
                }),
                Err(error) => {
                    let post_stamp = store
                        .public_account_snapshot(&id)
                        .as_ref()
                        .map(public_credential_stamp)
                        .unwrap_or(pre_stamp);
                    record_refresh_failure(&id, post_stamp, &error.message, logging::now_ms());
                    json!({
                        "id": id,
                        "provider": provider,
                        "status": STATUS_FAILED,
                        "message": crate::server::core::maintenance::types::safe_message(&error.message),
                    })
                }
            };
            row["durationMs"] = json!(started.elapsed().as_millis().min(i64::MAX as u128) as i64);
            let message = if result.is_ok() {
                format!("✅ 已自动刷新账号 {id} 的凭证")
            } else {
                format!(
                    "❌ 账号 {id} 凭证自动刷新失败: {}",
                    row["message"].as_str().unwrap_or_default()
                )
            };
            logging::console_line("[Accounts]", &message);
            logging::log_event(
                if result.is_ok() { "info" } else { "error" },
                "account",
                &format!("[Accounts] {message}"),
                Some(json!({
                    "action": "credential.refresh",
                    "accountId": id,
                    "accountName": before_ref.get(&id).filter(|account| account.name != id)
                        .map(|account| crate::server::core::maintenance::types::safe_message(&account.name)),
                    "provider": provider,
                    "providerLabel": crate::server::core::providers::label_of(&provider),
                    "outcome": row["status"],
                    "code": result.as_ref().err().and_then(|error| error.code.as_deref()),
                    "credentialStamp": credential_stamp,
                    "durationMs": row["durationMs"],
                })),
            );
            out.push((index, row));
        }
        out
    }))
    .await;

    for group in group_results {
        for (index, row) in group {
            slots[index] = Some(row);
        }
    }

    if selected.is_none() {
        prune_refresh_backoff(&snapshot.public_by_id, logging::now_ms());
    }

    let mut results: Vec<Value> = slots.into_iter().flatten().collect();
    let after = if pending_was_empty {
        None
    } else {
        Some(crate::server::core::maintenance::types::accounts(store))
    };
    let after_ref = after.as_ref().unwrap_or(&before);
    for row in &mut results {
        let id = row.get("id").and_then(Value::as_str).unwrap_or_default().to_string();
        row["expiresBefore"] = json!(before.get(&id).and_then(|account| account.expires_at));
        row["expiresAfter"] = json!(after_ref.get(&id).and_then(|account| account.expires_at));
        row["forced"] = json!(forced.iter().any(|account_id| account_id == &id));
        if row["status"] == STATUS_REFRESHED { row["credentialChanged"] = json!(true); }
    }
    results
}

/// 维护任务的**响应体**：`{ results, refreshed, skipped, failed }`。
///
/// 汇总与逐条一起给出，界面既能一句提示（「已自动刷新 N 个账号」）也能展开看
/// 每个账号为什么被跳过 / 失败。形状由本模块定，路由层原样透出 ——
/// handler 薄到只剩一行，`api/accounts.rs` 不必再拼一次 JSON。
pub async fn refresh_expiring_report(store: &AccountStore) -> Value {
    let results = refresh_expiring_accounts(store).await;
    let (refreshed, skipped_count, failed) = summarize(&results);
    json!({
        "results": results,
        "refreshed": refreshed,
        "skipped": skipped_count,
        "failed": failed,
    })
}

/// 统计逐条结果里的三档状态：`(refreshed, skipped, failed)`。
///
/// 供路由层拼汇总用；统计口径只写一份，
/// 免得响应与维护记录的成功数量对不上。
pub fn summarize(results: &[Value]) -> (usize, usize, usize) {
    let count = |status: &str| {
        results
            .iter()
            .filter(|item| item.get("status").and_then(Value::as_str) == Some(status))
            .count()
    };
    (
        count(STATUS_REFRESHED),
        count(STATUS_SKIPPED),
        count(STATUS_FAILED),
    )
}

/// 一条 `skipped` 结果（`reason` 给用户看，说明为什么没刷）
fn skipped(id: &str, provider: &str, reason: &str) -> Value {
    json!({
        "id": id,
        "provider": provider,
        "status": STATUS_SKIPPED,
        "message": reason,
    })
}

/// 手动维护跑完后的排期顺延（`POST /api/accounts/refresh-expiring` 调用）。
///
/// 与余额查询同一口径：手动动作已经真打了一轮上游，把定时那轮往后推一个间隔，
/// 免得「刚点完、到点或重启后又立刻再刷一遍」。顺延失败只影响节奏，不影响结果
/// —— 调用方因此不处理它的错误（`task_state` 内部已把它降级成日志）。
pub fn note_manual_run() {
    let interval = crate::server::config::scheduled_settings()
        .credential_maintenance
        .interval
        * 60_000;
    if let Err(error) = crate::server::core::task_state::note_external_run(
        crate::server::config::KEY_CREDENTIAL_MAINTENANCE,
        interval,
    ) {
        logging::verbose("[Accounts]", &format!("凭证维护排期顺延失败：{error}"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn permanent_errors_get_six_hour_backoff_and_auto_clear_on_stamp_change() {
        let mut table = BackoffTable::default();
        let t0 = 1_700_000_000_000_i64;
        let stamp_v1 = (1000, 2000);
        let stamp_v2 = (1000, 3000);

        for msg in [
            "OfficeAce 上一轮一次性续期结果未确认，未重复消费令牌；请重新网页登录，模型 Basic 凭据仍保留",
            "HTTP 400 STS5.1806 refresh token has been used",
            "STS5.1807 user cannot be found",
            "错误码 410004：账号已被封禁",
            "Trae 登录凭据已被拒绝，需要续期或重新登录",
        ] {
            assert!(
                is_non_recoverable_refresh_error(msg),
                "expected permanent classification for: {msg}"
            );
            assert_eq!(compute_backoff_ms(msg, 1), PERMANENT_BACKOFF_MS);
        }

        table.record_failure(
            "acc-officeace",
            stamp_v1,
            "OfficeAce 上一轮一次性续期结果未确认；请重新网页登录",
            t0,
        );
        // 5 小时 59 分仍在冷却期
        let reason = table
            .check_active("acc-officeace", stamp_v1, t0 + PERMANENT_BACKOFF_MS - 60_000)
            .expect("should still be in backoff");
        assert!(reason.contains("退避冷却中"));
        assert!(reason.contains("约 1 分钟后重试"));

        // 满 6 小时解除跳过
        assert!(table
            .check_active("acc-officeace", stamp_v1, t0 + PERMANENT_BACKOFF_MS)
            .is_none());

        // 凭证 stamp 变更（重新登录）立即清退避
        table.record_failure("acc-officeace", stamp_v1, "请重新网页登录", t0);
        assert!(table
            .check_active("acc-officeace", stamp_v2, t0 + 1_000)
            .is_none());
        assert!(!table.entries.contains_key("acc-officeace"));
    }

    #[test]
    fn transient_errors_use_exponential_backoff_and_clear_on_success() {
        let mut table = BackoffTable::default();
        let t0 = 1_700_000_000_000_i64;
        let stamp = (1000, 2000);

        assert!(!is_non_recoverable_refresh_error("HTTP 418 CloudWAF"));
        assert_eq!(compute_backoff_ms("HTTP 418 CloudWAF", 1), 30 * 60_000);
        assert_eq!(compute_backoff_ms("HTTP 418 CloudWAF", 2), 60 * 60_000);
        assert_eq!(compute_backoff_ms("HTTP 418 CloudWAF", 3), 120 * 60_000);
        assert_eq!(compute_backoff_ms("HTTP 418 CloudWAF", 4), 240 * 60_000);
        assert_eq!(compute_backoff_ms("HTTP 418 CloudWAF", 5), 240 * 60_000);

        // 第 1 次失败：30 分钟
        table.record_failure("acc-waf", stamp, "HTTP 418 CloudWAF", t0);
        assert!(table
            .check_active("acc-waf", stamp, t0 + 29 * 60_000)
            .is_some());
        assert!(table
            .check_active("acc-waf", stamp, t0 + 30 * 60_000)
            .is_none());

        // 第 2 次失败：60 分钟
        let t1 = t0 + 30 * 60_000;
        table.record_failure("acc-waf", stamp, "HTTP 418 CloudWAF", t1);
        assert_eq!(table.entries["acc-waf"].failures, 2);
        assert!(table
            .check_active("acc-waf", stamp, t1 + 59 * 60_000)
            .is_some());
        assert!(table
            .check_active("acc-waf", stamp, t1 + 60 * 60_000)
            .is_none());

        // 成功后清空
        table.clear("acc-waf");
        assert!(!table.entries.contains_key("acc-waf"));
    }

    #[test]
    fn prune_missing_removes_deleted_and_stale_entries() {
        let mut table = BackoffTable::default();
        let t0 = 1_700_000_000_000_i64;
        table.record_failure("keep-me", (1, 1), "HTTP 418 CloudWAF", t0);
        table.record_failure("deleted", (1, 1), "HTTP 418 CloudWAF", t0);
        table.record_failure(
            "stale",
            (1, 1),
            "HTTP 418 CloudWAF",
            t0 - BACKOFF_STALE_TTL_MS - 3_600_000,
        );

        let mut existing = HashMap::new();
        existing.insert("keep-me".to_string(), Arc::new(json!({ "id": "keep-me" })));
        existing.insert("stale".to_string(), Arc::new(json!({ "id": "stale" })));

        table.prune_missing(&existing, t0);
        assert!(table.entries.contains_key("keep-me"));
        assert!(!table.entries.contains_key("deleted"));
        assert!(!table.entries.contains_key("stale"));
    }

    #[test]
    fn public_credential_stamp_prefers_known_expiry_and_updated_at() {
        assert_eq!(
            public_credential_stamp(&json!({
                "accessTokenExpiresAt": 1700001000000_i64,
                "updatedAt": 1700000000000_i64,
            })),
            (1700001000000, 1700000000000)
        );
        assert_eq!(
            public_credential_stamp(&json!({
                "tokenExpiresAt": 1700002000000_i64,
                "updatedAt": 1700000500000_i64,
            })),
            (1700002000000, 1700000500000)
        );
    }
}
