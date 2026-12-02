//! 账号全生命周期状态机＋周期复验复出（Loomy 调度加固 模块 4）。
//!
//! ── 这个模块解决什么 ─────────────────────────────────────────
//! 此前账号只有 `enabled` 一个开关：停用/隔离之后没人管，存量号放任
//! 到凭据过期全灭（病历 B 类定案：210 个停用 loomy 号、约 117.8 万
//! 纸面分蒸发）。本模块给账号补上完整生命周期：任何非启用态都必须
//! 带「为什么进入、何时进入、下次何时复验」，并由周期任务
//! （`scheduled_tasks` 的 `lifecycleReverify`）按期把停用/隔离号拉
//! 出来验活——活的经试探档复出，死的按退避拉长间隔，连续验死或
//! 上游明示封禁才退役留档。每次迁移都落账（`lifecycleHistory`），
//! 杜绝「号消失了没人知道为什么」。
//!
//! ── 状态机 ───────────────────────────────────────────────────
//!   active → cooled → quarantined → disabled → reverify → active / retired
//!   合法迁移全表见 `can_transition`；retired 是终局，无出边。
//!   - active      正常承接流量；
//!   - cooled      冷却休息（触发逻辑属模块 3，本模块只预留状态与迁移）；
//!   - quarantined 隔离待复验（spark 污染/异常集中，细分原因见 reasonCode）；
//!   - disabled    停用待复验（凭据失效/余额尽/历史停用存量）；
//!   - reverify    已验活、正在试探观察（enabled=true，带试探截止时刻）；
//!   - retired     终局留档，不再自动复验、不再自动启用。
//!
//! ── 字段族（账号 JSON 记录上，lifecycle 前缀）─────────────────
//!   lifecycleState / lifecycleReasonCode / lifecycleReason / lifecycleAt
//!   lifecycleNextVerifyAt / lifecycleVerifyFailures
//!   lifecycleProbationUntil / lifecycleProbationExtended / lifecyclePrevState
//!   lifecycleHistory（迁移账本：{from,to,reasonCode,reason,at}，上限 50 条）
//! 模块 1+2 落地时写的是 `lifecycleState="quarantined_spark"`——那是
//! 本状态机成型前的旧值：**读侧**把 `quarantined_spark` 解析为
//! Quarantined + reasonCode=`spark_substitution`（见 `state_of`），
//! **写侧**自本模块起统一写 `quarantined`＋`lifecycleReasonCode`。
//!
//! ── 验活路径 ─────────────────────────────────────────────────
//! 与一次性脚本 stock-verify-release.py 已验通的路径等价：停用态下
//! 调 `credential_maintenance::refresh_checked` 直连刷新验链（验活
//! 全程账号保持 enabled=false），成功才进 reverify 试探启用；试探
//! 期满再按 usage 记录（余额/死亡错误）判定转正、退回或退役。
//! **安全边界（硬性）**：未验活的号绝不直接承接生产流量；retired
//! 与带 `banned=true` 标记的号绝不被本任务验活或启用。
//!
//! ── 复验范围（一期定版，老板 2026-12-01 裁决）──────────────────
//! B 段验活只覆盖有**真 refresh 续期路**的 provider（见
//! `REVERIFY_PROVIDERS`，一期＝loomy＋codearts）。raccoon 无 IAM
//! 续期（refresh 恒回「不支持 Token 续期」），其停用号的续命路是
//! 密码重登（raccoon 二期 R6 专管），**明确排除在外**：不在准入
//! 名单的 provider 一律不进 B 段——不调 refresh、不记验死、不动
//! 状态，避免无续期路的号被误记失败、5 次后误退役。名单外
//! provider 若日后补上真 refresh 路，往名单加一行即纳入。
//!
//! ── 试探档的流量整形边界 ─────────────────────────────────────
//! 试探期的「小流量/受限并发」强制整形需要选号层配合（与模块 3 的
//! 冷却探针、小浣熊 R1 的单号节律整形是同一个选号面），本模块只落
//! 状态与判定：`is_probation` 是留给选号层的谓词，限流接线待模块 3。
//! 试探期内若账号被其他机制改判（needsRelogin 置位、模型门控再隔离
//! 等），评估按失败退回处理，不与之对抗。
//!
//! ── 纪律 ─────────────────────────────────────────────────────
//! 不持锁跨 await（账号快照取完即释放，刷新在锁外逐个 await）；
//! 非测试代码不 unwrap/expect（release 是 panic=abort）；单号失败
//! 只记一条结果，不影响整轮（与 credential_maintenance 同一口径）。

use serde_json::{json, Map, Value};

use crate::server::core::account_store::AccountStore;
use crate::server::core::credential_maintenance;
use crate::server::core::usage_records;
use crate::server::logging;

// ─── 参数（集中在此，改值只动这里）────────────────────────────

/// 停用/隔离号的常规复验间隔：24 小时（规格口径「如每日」）。
pub const VERIFY_INTERVAL_MS: i64 = 24 * 60 * 60_000;
/// 验死退避上限：7 天。
pub const MAX_BACKOFF_MS: i64 = 7 * VERIFY_INTERVAL_MS;
/// 连续验死达此次数 → retired。
pub const MAX_CONSECUTIVE_FAILURES: i64 = 5;
/// 试探观察窗：30 分钟（enabled=true 小流量观察，无异常才转正）。
pub const PROBATION_WINDOW_MS: i64 = 30 * 60_000;
/// 试探期内拿不到 usage 结论时的一次性延长：15 分钟（只延一次）。
pub const PROBATION_EXTEND_MS: i64 = 15 * 60_000;
/// 结论未定（无续期手段/刷新未推进等非账号之过）的重试间隔：6 小时。
pub const INCONCLUSIVE_RETRY_MS: i64 = 6 * 60 * 60_000;
/// 单轮验活上限（防存量首轮把上游打热；试探评估不受此限）。
pub const MAX_VERIFY_PER_RUN: usize = 50;

/// 复验准入名单（一期定版，老板 2026-12-01 裁决）：B 段到期验活只
/// 对名单内的 provider 执行——名单＝有真 refresh 续期路的 provider。
/// raccoon 明确排除（无 IAM 续期，续命走密码重登、归其二期 R6）；
/// 任何无真 refresh 路的 provider 以同样口径处理：不验活、不记
/// 失败、不动状态（见 `run_due_reverify` 的 B 段跳过点）。
pub const REVERIFY_PROVIDERS: &[&str] = &["loomy", "codearts"];

/// 该 provider 的停用/隔离号是否纳入周期复验（B 段准入判定）。
pub fn reverify_admitted(provider: &str) -> bool {
    REVERIFY_PROVIDERS.contains(&provider)
}
/// 迁移账本保留条数（超限丢最旧）。
pub const HISTORY_LIMIT: usize = 50;

// ─── 原因码（lifecycleReasonCode 的取值）─────────────────────

/// spark 偷换隔离（模块 2）。
pub const REASON_SPARK_SUBSTITUTION: &str = "spark_substitution";
/// 无 lifecycle 字段的历史停用存量（读侧推断，不落盘）。
pub const REASON_LEGACY_UNMANAGED: &str = "legacy_unmanaged";
/// 上游明示封禁/注销，或账号带 banned 标记。
pub const REASON_UPSTREAM_BANNED: &str = "upstream_banned";
/// 连续验死达阈值。
pub const REASON_CONSECUTIVE_FAILURES: &str = "consecutive_verify_failures";
/// 验活通过、进入试探观察。
pub const REASON_VERIFY_PASSED_PENDING: &str = "verify_passed_pending_probation";
/// 试探通过、转入正常启用。
pub const REASON_VERIFY_PASSED: &str = "verify_passed";
/// 试探期内复发死亡信号，退回原状态。
pub const REASON_PROBATION_FAILED: &str = "probation_failed";
/// 试探确认余额为零，关回停用。
pub const REASON_BALANCE_EMPTY: &str = "balance_empty";
/// 一次验活/试探未得出结论（非账号之过）。
pub const REASON_VERIFY_INCONCLUSIVE: &str = "verify_inconclusive";
/// 一次验死（停留在原状态、退避后重试）。
pub const REASON_VERIFY_FAILED: &str = "verify_failed";
/// 长尾/慢首字滚动窗超标自动冷却（模块 3 触发）。
pub const REASON_SLOW_RESPONSE: &str = "slow_response_cooldown";
/// 冷却到期、未经 refresh 验活直接进试探（模块 3 接线：cooled 的
/// 凭据从未被质疑，到期只需小流量观察，不必先走停用态验活）。
pub const REASON_COOLDOWN_EXPIRED: &str = "cooldown_expired_pending_probation";

/// 上游封禁类签名（命中即 retired，不走退避）。与
/// `upstream::scheduler_bridge::is_dead_account_error` 的封禁子集同款，
/// 那边是私有函数，这里镜像一份并注明出处——两边改口径时要同步。
pub const BAN_MARKERS: &[&str] = &[
    "Account banned",
    "TM.00001005",
    "账户已被封禁",
    "账号已被停用",
    "账号已注销",
];

/// 凭据死亡类签名（试探期 usage 错误命中＝账号又死了，退回处理；
/// 验活失败时命中与否不改变退避路径，只影响文案）。同上，镜像自
/// scheduler_bridge 的 dead 标记（去掉封禁子集，那些走 BAN_MARKERS）。
pub const DEAD_MARKERS: &[&str] = &[
    "登录已失效",
    "登录态已失效",
    "临时凭据已到期",
    "需重新登录",
    "请重新登录",
    "codearts_access_expired",
    "缺少原授权材料",
    "缺少 public_key_jwk",
    "refresh token has been used",
    "STS5.1806",
    "refresh token is invalid",
    "invalid_grant",
    "authorization_verify_error",
    "未接入 Token 续期",
];

/// 文案是否命中封禁类签名。
pub fn is_ban_text(message: &str) -> bool {
    BAN_MARKERS.iter().any(|marker| message.contains(marker))
}

/// 文案是否命中凭据死亡类签名。
pub fn is_dead_text(message: &str) -> bool {
    DEAD_MARKERS.iter().any(|marker| message.contains(marker))
}

// ─── 状态 ─────────────────────────────────────────────────────

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum LifecycleState {
    Active,
    Cooled,
    Quarantined,
    Disabled,
    Reverify,
    Retired,
}

impl LifecycleState {
    pub fn as_str(&self) -> &'static str {
        match self {
            LifecycleState::Active => "active",
            LifecycleState::Cooled => "cooled",
            LifecycleState::Quarantined => "quarantined",
            LifecycleState::Disabled => "disabled",
            LifecycleState::Reverify => "reverify",
            LifecycleState::Retired => "retired",
        }
    }

    /// 解析落盘字符串。`quarantined_spark` 是模块 1+2 的旧值，解析为
    /// Quarantined 并带出其固有 reasonCode。认不出的值返回 None，
    /// 由 `state_of` 回落到 enabled 推断。
    fn parse(raw: &str) -> Option<(LifecycleState, Option<&'static str>)> {
        match raw {
            "active" => Some((LifecycleState::Active, None)),
            "cooled" => Some((LifecycleState::Cooled, None)),
            "quarantined" => Some((LifecycleState::Quarantined, None)),
            "quarantined_spark" => {
                Some((LifecycleState::Quarantined, Some(REASON_SPARK_SUBSTITUTION)))
            }
            "disabled" => Some((LifecycleState::Disabled, None)),
            "reverify" => Some((LifecycleState::Reverify, None)),
            "retired" => Some((LifecycleState::Retired, None)),
            _ => None,
        }
    }
}

/// 读一个账号的当前生命周期状态与原因码。
///
/// 优先级：显式 `lifecycleReasonCode` 字段 ＞ 旧值自带原因
/// （`quarantined_spark`）＞ 无字段时的推断（停用存量记
/// `legacy_unmanaged`）。没有 lifecycleState 字段（或值认不出）时
/// 按 `enabled` 推断：启用中＝Active、停用＝Disabled——这样历史
/// 存量号从第一轮复验起就被状态机接管，不需要一次性迁移脚本。
pub fn state_of(account: &Value) -> (LifecycleState, Option<String>) {
    let enabled = account.get("enabled").and_then(Value::as_bool).unwrap_or(false);
    let parsed = account
        .get("lifecycleState")
        .and_then(Value::as_str)
        .and_then(LifecycleState::parse);
    let (state, implied_code) = match parsed {
        Some((state, implied)) => (state, implied),
        None => (
            if enabled {
                LifecycleState::Active
            } else {
                LifecycleState::Disabled
            },
            if enabled { None } else { Some(REASON_LEGACY_UNMANAGED) },
        ),
    };
    let explicit = account
        .get("lifecycleReasonCode")
        .and_then(Value::as_str)
        .filter(|code| !code.trim().is_empty());
    let code = explicit
        .map(str::to_string)
        .or_else(|| implied_code.map(str::to_string));
    (state, code)
}

/// 该账号是否正处在试探观察期（留给选号层做限流整形的谓词）。
pub fn is_probation(account: &Value) -> bool {
    state_of(account).0 == LifecycleState::Reverify
}

/// 合法迁移表。模块 3 的冷却经 Active→Cooled 进入；到期复出走
/// Cooled→Reverify 进试探（模块 3 接线，见 `run_due_reverify` 的
/// C 段）——cooled 与 quarantined/disabled 不同，它的凭据从未被
/// 质疑、只是慢，所以不经 refresh 验活、直接小流量观察；试探
/// 失败的退回仍走既有口径（`prev_state_of` 对 cooled 来源回落
/// Disabled，进验活周期）。reverify 不许从 Active 直达；Retired
/// 无出边（终局）。
pub fn can_transition(from: LifecycleState, to: LifecycleState) -> bool {
    use LifecycleState::*;
    if from == to {
        return false;
    }
    matches!(
        (from, to),
        (Active, Cooled)
            | (Active, Quarantined)
            | (Active, Disabled)
            | (Active, Retired)
            | (Cooled, Active)
            | (Cooled, Quarantined)
            | (Cooled, Disabled)
            | (Cooled, Retired)
            | (Cooled, Reverify)
            | (Quarantined, Reverify)
            | (Quarantined, Retired)
            | (Disabled, Reverify)
            | (Disabled, Retired)
            | (Reverify, Active)
            | (Reverify, Quarantined)
            | (Reverify, Disabled)
            | (Reverify, Retired)
    )
}

/// 冷却是否到期（模块 3 的复出接线判据，纯函数）：状态为
/// Cooled 且排定了到期时刻（`lifecycleNextVerifyAt`，进冷却时
/// 由模块 3 经 extra 写入）且时刻已到。无排期的 cooled 不自动
/// 复出——那不是模块 3 摘的号，宁可留着等人工，也不要凭空捞。
pub fn cooled_due(account: &Value, now: i64) -> bool {
    if state_of(account).0 != LifecycleState::Cooled {
        return false;
    }
    let until = i64_field(account, "lifecycleNextVerifyAt");
    until > 0 && until <= now
}

/// 验死退避：第 n 次连续失败后等 `VERIFY_INTERVAL_MS * 2^(n-1)`，
/// 封顶 `MAX_BACKOFF_MS`。
pub fn backoff_ms(failures: i64) -> i64 {
    let shift = (failures.max(1) - 1).min(20);
    VERIFY_INTERVAL_MS
        .saturating_mul(1i64 << shift)
        .min(MAX_BACKOFF_MS)
}

fn i64_field(account: &Value, key: &str) -> i64 {
    account.get(key).and_then(Value::as_i64).unwrap_or(0)
}

/// 在账号既有账本后追加一条迁移记录并截断到上限。
fn appended_history(
    account: &Value,
    from: LifecycleState,
    to: LifecycleState,
    reason_code: &str,
    reason: &str,
    now: i64,
) -> Vec<Value> {
    let mut entries: Vec<Value> = account
        .get("lifecycleHistory")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    entries.push(json!({
        "from": from.as_str(),
        "to": to.as_str(),
        "reasonCode": reason_code,
        "reason": reason,
        "at": now,
    }));
    if entries.len() > HISTORY_LIMIT {
        let overflow = entries.len() - HISTORY_LIMIT;
        entries.drain(..overflow);
    }
    entries
}

/// 生成一次状态迁移要落盘的完整字段 patch（纯函数，可单测）。
///
/// enabled 副作用与复验排期都在这里定死，调用方不许各行其是：
/// - Quarantined/Disabled：停用，下次复验 = now + 24h（调用方可经
///   `apply_transition_ex` 的 extra 覆盖为退避值）；
/// - Retired：停用，清复验/试探排期（终局，不再被周期任务捞起）；
/// - Reverify：启用进试探，试探截止 = now + 30 分钟，失败计数清零；
/// - Active：启用，清全部复验/试探字段；
/// - Cooled：不动 enabled 与复验字段——冷却的摘除手段（enabled=
///   false）与到期排期（lifecycleNextVerifyAt）由模块 3 经
///   `apply_transition_ex` 的 extra 写入，状态机本体不替它定。
pub fn transition_patch(
    account: &Value,
    to: LifecycleState,
    reason_code: &str,
    reason: &str,
    now: i64,
) -> Map<String, Value> {
    let (from, _) = state_of(account);
    let mut patch = Map::new();
    patch.insert("lifecycleState".to_string(), json!(to.as_str()));
    patch.insert("lifecycleReasonCode".to_string(), json!(reason_code));
    patch.insert("lifecycleReason".to_string(), json!(reason));
    patch.insert("lifecycleAt".to_string(), json!(now));
    patch.insert(
        "lifecycleHistory".to_string(),
        Value::Array(appended_history(account, from, to, reason_code, reason, now)),
    );
    match to {
        LifecycleState::Quarantined | LifecycleState::Disabled => {
            patch.insert("enabled".to_string(), json!(false));
            patch.insert(
                "lifecycleNextVerifyAt".to_string(),
                json!(now.saturating_add(VERIFY_INTERVAL_MS)),
            );
            patch.insert("lifecycleProbationUntil".to_string(), json!(0));
        }
        LifecycleState::Retired => {
            patch.insert("enabled".to_string(), json!(false));
            patch.insert("lifecycleNextVerifyAt".to_string(), json!(0));
            patch.insert("lifecycleProbationUntil".to_string(), json!(0));
        }
        LifecycleState::Reverify => {
            patch.insert("enabled".to_string(), json!(true));
            patch.insert(
                "lifecycleProbationUntil".to_string(),
                json!(now.saturating_add(PROBATION_WINDOW_MS)),
            );
            patch.insert("lifecycleVerifyFailures".to_string(), json!(0));
            patch.insert("lifecycleProbationExtended".to_string(), json!(false));
        }
        LifecycleState::Active => {
            patch.insert("enabled".to_string(), json!(true));
            patch.insert("lifecycleNextVerifyAt".to_string(), json!(0));
            patch.insert("lifecycleProbationUntil".to_string(), json!(0));
            patch.insert("lifecycleVerifyFailures".to_string(), json!(0));
            patch.insert("lifecycleProbationExtended".to_string(), json!(false));
        }
        LifecycleState::Cooled => {}
    }
    patch
}

fn find_account(store: &AccountStore, id: &str) -> Option<Value> {
    store.lifecycle_account_by_id(id)
}

/// 执行一次状态迁移：校验合法性 → 落盘 → 记日志。非法迁移返回 Err
/// 且不落盘。`extra` 里的字段最后合并（覆盖 patch 默认值），供调用
/// 方写退避后的 nextVerifyAt、lifecyclePrevState 等场景值。
pub fn apply_transition_ex(
    store: &AccountStore,
    id: &str,
    to: LifecycleState,
    reason_code: &str,
    reason: &str,
    now: i64,
    extra: Map<String, Value>,
) -> Result<Value, String> {
    let account = find_account(store, id).ok_or_else(|| format!("账号不存在: {id}"))?;
    let (from, _) = state_of(&account);
    if !can_transition(from, to) {
        return Err(format!(
            "非法状态迁移: {} -> {}",
            from.as_str(),
            to.as_str()
        ));
    }
    let mut patch = transition_patch(&account, to, reason_code, reason, now);
    for (key, value) in extra {
        patch.insert(key, value);
    }
    let (updated, _) = store
        .update_account(id, &Value::Object(patch))
        .map_err(|error| error.message)?;
    logging::log(
        "[Lifecycle]",
        &format!(
            "账号 {id} 状态 {} -> {}（{reason_code}）：{reason}",
            from.as_str(),
            to.as_str()
        ),
    );
    Ok(updated)
}

/// `apply_transition_ex` 的无附加字段版。
pub fn apply_transition(
    store: &AccountStore,
    id: &str,
    to: LifecycleState,
    reason_code: &str,
    reason: &str,
    now: i64,
) -> Result<Value, String> {
    apply_transition_ex(store, id, to, reason_code, reason, now, Map::new())
}

/// 不迁移状态、只更新字段并留一条同态账本记录（验死退避、结论未定
/// 改期、试探延长等场景）。原进入原因（reasonCode/Reason）不覆盖，
/// 事件原因只进账本——否则一次验死会把「为什么被隔离」冲掉。
pub fn record_event(
    store: &AccountStore,
    id: &str,
    reason_code: &str,
    reason: &str,
    now: i64,
    updates: Map<String, Value>,
) -> Result<Value, String> {
    let account = find_account(store, id).ok_or_else(|| format!("账号不存在: {id}"))?;
    let (state, _) = state_of(&account);
    let mut patch = updates;
    patch.insert(
        "lifecycleHistory".to_string(),
        Value::Array(appended_history(&account, state, state, reason_code, reason, now)),
    );
    let (updated, _) = store
        .update_account(id, &Value::Object(patch))
        .map_err(|error| error.message)?;
    logging::log(
        "[Lifecycle]",
        &format!("账号 {id} 状态 {} 不变（{reason_code}）：{reason}", state.as_str()),
    );
    Ok(updated)
}

// ─── 验活规划（纯逻辑）────────────────────────────────────────

/// 一次停用态直连验活的结果分类。
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum VerifyOutcome {
    /// refresh 成功且凭据确实推进。
    Refreshed,
    /// 上游明示封禁/注销 → 直接退役。
    Banned(String),
    /// 结论未定：无续期手段、未注册提供商、或适配器报成功但凭据
    /// 未产生变化——不是账号的错，不计失败次数。
    Inconclusive(String),
    /// 验死：凭据确实死了，计失败次数并退避。
    Failed(String),
}

/// 把 refresh 的错误文案分到 Banned / Inconclusive / Failed。
pub fn classify_refresh_error(message: &str) -> VerifyOutcome {
    if is_ban_text(message) {
        VerifyOutcome::Banned(message.to_string())
    } else if message.contains("未产生变化") {
        // refresh_checked 的「适配器报成功但凭据未更新」——可能是
        // 上游原样回旧值，不拿它给账号记一次验死。
        VerifyOutcome::Inconclusive(message.to_string())
    } else {
        VerifyOutcome::Failed(message.to_string())
    }
}

/// 验活结果 → 下一步动作（纯函数）。
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum VerifyPlan {
    /// 进 reverify 试探档。
    EnterProbation,
    /// 退役留档。
    Retire { reason_code: &'static str },
    /// 留在原状态，失败计数更新为 failures，下次复验在 next_verify_at。
    StayBackoff { failures: i64, next_verify_at: i64 },
    /// 留在原状态、不计失败，下次复验在 next_verify_at。
    Reschedule { next_verify_at: i64 },
}

pub fn plan_verify(outcome: &VerifyOutcome, failures_now: i64, now: i64) -> VerifyPlan {
    match outcome {
        VerifyOutcome::Refreshed => VerifyPlan::EnterProbation,
        VerifyOutcome::Banned(_) => VerifyPlan::Retire {
            reason_code: REASON_UPSTREAM_BANNED,
        },
        VerifyOutcome::Inconclusive(_) => VerifyPlan::Reschedule {
            next_verify_at: now.saturating_add(INCONCLUSIVE_RETRY_MS),
        },
        VerifyOutcome::Failed(_) => {
            let failures = failures_now.saturating_add(1);
            if failures >= MAX_CONSECUTIVE_FAILURES {
                VerifyPlan::Retire {
                    reason_code: REASON_CONSECUTIVE_FAILURES,
                }
            } else {
                VerifyPlan::StayBackoff {
                    failures,
                    next_verify_at: now.saturating_add(backoff_ms(failures)),
                }
            }
        }
    }
}

// ─── 试探评估规划（纯逻辑）────────────────────────────────────

/// 试探期满时评估一个号要看的事实（调用方从 store / usage 记录拼）。
#[derive(Clone, PartialEq, Debug)]
pub struct ProbationFacts {
    /// 网关已把登录态判死（provider_loop 落的 needsRelogin）。
    pub needs_relogin: bool,
    /// usage 记录里的数值余额（None = 从未查到/判不出）。
    pub remaining: Option<f64>,
    /// 余额不限量（有记录且 unlimited）。
    pub unlimited: bool,
    /// usage 记录里的最近失败文案。
    pub error: Option<String>,
    /// 本轮试探是否已经延长过一次。
    pub already_extended: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ProbationPlan {
    /// 转正：回 active。
    Promote,
    /// 上游封禁实锤：退役。
    RetireBanned,
    /// 试探期内复发死亡信号：退回进入试探前的状态，记一次失败。
    FailBackDead,
    /// 余额为零：关回 disabled（不记失败，次日再验）。
    FailBackEmpty,
    /// 还拿不到结论且未延长过：延长试探窗一次。
    Extend,
    /// 延长后仍无结论：退回原状态，不记失败，6 小时后再验。
    FailBackInconclusive,
}

pub fn plan_probation(facts: &ProbationFacts) -> ProbationPlan {
    if let Some(error) = facts.error.as_deref() {
        if is_ban_text(error) {
            return ProbationPlan::RetireBanned;
        }
        if is_dead_text(error) {
            return ProbationPlan::FailBackDead;
        }
    }
    if facts.needs_relogin {
        return ProbationPlan::FailBackDead;
    }
    if facts.unlimited {
        return ProbationPlan::Promote;
    }
    match facts.remaining {
        Some(remaining) if remaining > 0.0 => ProbationPlan::Promote,
        Some(_) => ProbationPlan::FailBackEmpty,
        None => {
            if facts.already_extended {
                ProbationPlan::FailBackInconclusive
            } else {
                ProbationPlan::Extend
            }
        }
    }
}

// ─── 周期复验任务 ─────────────────────────────────────────────

/// 逐号结果的 status 取值（字符串本身是给日志/汇总看的契约）。
pub const STATUS_PROMOTED: &str = "promoted";
pub const STATUS_PROBATION: &str = "probation";
pub const STATUS_RETIRED: &str = "retired";
pub const STATUS_FAILED: &str = "failed";
pub const STATUS_INCONCLUSIVE: &str = "inconclusive";
pub const STATUS_EXTENDED: &str = "extended";

fn result(id: &str, provider: &str, status: &str, message: Option<String>) -> Value {
    let mut item = json!({ "id": id, "provider": provider, "status": status });
    if let Some(message) = message {
        item["message"] = json!(message);
    }
    item
}

fn provider_of(account: &Value) -> String {
    account
        .get("provider")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()
}

fn id_of(account: &Value) -> String {
    account
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()
}

/// 进入试探前的状态（试探失败时退回处）；缺失/认不出回落 Disabled。
fn prev_state_of(account: &Value) -> LifecycleState {
    match account.get("lifecyclePrevState").and_then(Value::as_str) {
        Some("quarantined") => LifecycleState::Quarantined,
        _ => LifecycleState::Disabled,
    }
}

/// 试探评估一号：读 usage 记录拼事实 → 规划 → 落盘。返回逐号结果。
fn evaluate_probation(store: &AccountStore, account: &Value, now: i64) -> Value {
    let id = id_of(account);
    let provider = provider_of(account);
    let record = usage_records::load(&id);
    let facts = ProbationFacts {
        needs_relogin: store.needs_relogin(&id),
        remaining: record.remaining,
        unlimited: record.unlimited,
        error: record.error.clone(),
        already_extended: account
            .get("lifecycleProbationExtended")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    };
    let prev = prev_state_of(account);
    let applied = match plan_probation(&facts) {
        ProbationPlan::Promote => apply_transition(
            store,
            &id,
            LifecycleState::Active,
            REASON_VERIFY_PASSED,
            "试探期无异常且余额可用，复验通过转入正常启用",
            now,
        )
        .map(|_| result(&id, &provider, STATUS_PROMOTED, None)),
        ProbationPlan::RetireBanned => apply_transition(
            store,
            &id,
            LifecycleState::Retired,
            REASON_UPSTREAM_BANNED,
            "试探期 usage 记录命中上游封禁签名，退役留档",
            now,
        )
        .map(|_| result(&id, &provider, STATUS_RETIRED, facts.error.clone())),
        ProbationPlan::FailBackDead => {
            let mut extra = Map::new();
            extra.insert("lifecycleVerifyFailures".to_string(), json!(1));
            extra.insert(
                "lifecycleNextVerifyAt".to_string(),
                json!(now.saturating_add(backoff_ms(1))),
            );
            apply_transition_ex(
                store,
                &id,
                prev,
                REASON_PROBATION_FAILED,
                "试探期内复发凭据死亡信号，退回待复验",
                now,
                extra,
            )
            .map(|_| result(&id, &provider, STATUS_FAILED, facts.error.clone()))
        }
        ProbationPlan::FailBackEmpty => {
            let mut extra = Map::new();
            extra.insert("lifecycleVerifyFailures".to_string(), json!(0));
            extra.insert(
                "lifecycleNextVerifyAt".to_string(),
                json!(now.saturating_add(VERIFY_INTERVAL_MS)),
            );
            apply_transition_ex(
                store,
                &id,
                LifecycleState::Disabled,
                REASON_BALANCE_EMPTY,
                "试探确认余额为零，关回停用待下轮复验",
                now,
                extra,
            )
            .map(|_| result(&id, &provider, STATUS_FAILED, Some("余额为零".to_string())))
        }
        ProbationPlan::Extend => {
            let mut updates = Map::new();
            updates.insert(
                "lifecycleProbationUntil".to_string(),
                json!(now.saturating_add(PROBATION_EXTEND_MS)),
            );
            updates.insert("lifecycleProbationExtended".to_string(), json!(true));
            record_event(
                store,
                &id,
                REASON_VERIFY_INCONCLUSIVE,
                "试探期内暂无 usage 结论，延长试探窗一次",
                now,
                updates,
            )
            .map(|_| result(&id, &provider, STATUS_EXTENDED, None))
        }
        ProbationPlan::FailBackInconclusive => {
            let mut extra = Map::new();
            extra.insert(
                "lifecycleNextVerifyAt".to_string(),
                json!(now.saturating_add(INCONCLUSIVE_RETRY_MS)),
            );
            apply_transition_ex(
                store,
                &id,
                prev,
                REASON_VERIFY_INCONCLUSIVE,
                "试探延长后仍无 usage 结论，退回待复验（不计失败）",
                now,
                extra,
            )
            .map(|_| result(&id, &provider, STATUS_INCONCLUSIVE, None))
        }
    };
    applied.unwrap_or_else(|error| result(&id, &provider, STATUS_FAILED, Some(error)))
}

/// 对一号做停用态直连验活并落盘结果。调用前账号必为
/// Quarantined/Disabled 且已到期；验活全程不改 enabled，只有
/// refresh 成功那一刻才经 Reverify 试探启用。
async fn verify_one(store: &AccountStore, account: &Value, now: i64) -> Value {
    let id = id_of(account);
    let provider = provider_of(account);
    let (state, _) = state_of(account);
    let failures_now = i64_field(account, "lifecycleVerifyFailures");

    // 封禁标记是硬边界：不验活、不启用，直接退役留档。
    if account.get("banned").and_then(Value::as_bool) == Some(true) {
        let applied = apply_transition(
            store,
            &id,
            LifecycleState::Retired,
            REASON_UPSTREAM_BANNED,
            "账号带 banned 标记，跳过验活直接退役",
            now,
        );
        return match applied {
            Ok(_) => result(&id, &provider, STATUS_RETIRED, Some("banned 标记".to_string())),
            Err(error) => result(&id, &provider, STATUS_FAILED, Some(error)),
        };
    }

    let outcome = if store.needs_relogin(&id) {
        VerifyOutcome::Failed("登录授权已失效，需要重新登录该账号".to_string())
    } else {
        match crate::server::core::providers::adapter::adapter_by_id(&provider) {
            None => VerifyOutcome::Inconclusive("未注册的提供商".to_string()),
            Some(adapter) if !adapter.supports_refresh() => {
                VerifyOutcome::Inconclusive("该提供商不支持主动刷新凭证（没有续期手段）".to_string())
            }
            Some(adapter) => {
                match credential_maintenance::refresh_checked(store, adapter.as_ref(), &id).await {
                    Ok(_) => VerifyOutcome::Refreshed,
                    Err(error) => classify_refresh_error(&error.message),
                }
            }
        }
    };

    let message = match &outcome {
        VerifyOutcome::Refreshed => None,
        VerifyOutcome::Banned(text)
        | VerifyOutcome::Inconclusive(text)
        | VerifyOutcome::Failed(text) => Some(text.clone()),
    };
    let applied = match plan_verify(&outcome, failures_now, now) {
        VerifyPlan::EnterProbation => {
            let mut extra = Map::new();
            extra.insert(
                "lifecyclePrevState".to_string(),
                json!(state.as_str()),
            );
            apply_transition_ex(
                store,
                &id,
                LifecycleState::Reverify,
                REASON_VERIFY_PASSED_PENDING,
                "停用态直连验活通过，进入试探档观察",
                now,
                extra,
            )
            .map(|_| result(&id, &provider, STATUS_PROBATION, None))
        }
        VerifyPlan::Retire { reason_code } => {
            let reason = if reason_code == REASON_UPSTREAM_BANNED {
                "复验命中上游封禁签名，退役留档"
            } else {
                "连续复验失败达阈值，退役留档"
            };
            apply_transition(store, &id, LifecycleState::Retired, reason_code, reason, now)
                .map(|_| result(&id, &provider, STATUS_RETIRED, message.clone()))
        }
        VerifyPlan::StayBackoff {
            failures,
            next_verify_at,
        } => {
            let mut updates = Map::new();
            updates.insert("lifecycleVerifyFailures".to_string(), json!(failures));
            updates.insert("lifecycleNextVerifyAt".to_string(), json!(next_verify_at));
            record_event(
                store,
                &id,
                REASON_VERIFY_FAILED,
                message.as_deref().unwrap_or("复验失败"),
                now,
                updates,
            )
            .map(|_| result(&id, &provider, STATUS_FAILED, message.clone()))
        }
        VerifyPlan::Reschedule { next_verify_at } => {
            let mut updates = Map::new();
            updates.insert("lifecycleNextVerifyAt".to_string(), json!(next_verify_at));
            record_event(
                store,
                &id,
                REASON_VERIFY_INCONCLUSIVE,
                message.as_deref().unwrap_or("复验未得出结论"),
                now,
                updates,
            )
            .map(|_| result(&id, &provider, STATUS_INCONCLUSIVE, message.clone()))
        }
    };
    applied.unwrap_or_else(|error| result(&id, &provider, STATUS_FAILED, Some(error)))
}

/// 周期复验主入口（`scheduled_tasks` 的 `lifecycleReverify` 调用）：
/// 先评估到期试探，再处理到期冷却（纯本地快速恢复，不被慢刷新阻塞），
/// 最后对到期的停用/隔离号逐个验活（模块 4）。返回逐号结果。
pub async fn run_due_reverify(store: &AccountStore) -> Vec<Value> {
    let now = logging::now_ms();
    let mut results: Vec<Value> = Vec::new();

    // A. 试探评估：state=Reverify 且试探窗已满。
    let snapshot = store.list_accounts();
    let accounts: Vec<Value> = snapshot
        .get("accounts")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for account in &accounts {
        if state_of(account).0 != LifecycleState::Reverify {
            continue;
        }
        let until = i64_field(account, "lifecycleProbationUntil");
        if until <= 0 || until > now {
            continue;
        }
        results.push(evaluate_probation(store, account, now));
    }

    // B. 冷却到期（模块 3）：纯本地迁移，不依赖外部网络。排在验活循环之前，
    // 确保慢首字冷却到期的账号即使存量验活很慢也能准时进试探观察。
    // cooled 的凭据没有问题、只是慢——到期直接转 Reverify 进试探
    // 档小流量观察（transition_patch 会置 enabled=true 并开试探
    // 窗），之后的转正/退回由 A 段的既有试探评估接管，本段不另
    // 建第二套复出逻辑。无排期的 cooled 不处理（见 cooled_due）。
    // 本段独立计数、不占验活上限：它不打上游 refresh，
    // 没有「把上游打热」的风险。
    let snapshot = store.list_accounts();
    let accounts: Vec<Value> = snapshot
        .get("accounts")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for account in &accounts {
        if !cooled_due(account, now) {
            continue;
        }
        let id = id_of(account);
        let provider = provider_of(account);
        let mut extra = Map::new();
        extra.insert("lifecyclePrevState".to_string(), json!("cooled"));
        let applied = apply_transition_ex(
            store,
            &id,
            LifecycleState::Reverify,
            REASON_COOLDOWN_EXPIRED,
            "冷却到期，进入试探档小流量观察",
            now,
            extra,
        );
        results.push(match applied {
            Ok(_) => result(&id, &provider, STATUS_PROBATION, None),
            Err(error) => result(&id, &provider, STATUS_FAILED, Some(error)),
        });
    }

    // C. 到期验活：重新取快照（A/B 已改动部分账号状态），逐号在锁外
    // await refresh；本轮上限 MAX_VERIFY_PER_RUN，超出的留下轮。
    let snapshot = store.list_accounts();
    let accounts: Vec<Value> = snapshot
        .get("accounts")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut verified = 0usize;
    for account in &accounts {
        if verified >= MAX_VERIFY_PER_RUN {
            break;
        }
        let (state, _) = state_of(account);
        if !matches!(state, LifecycleState::Quarantined | LifecycleState::Disabled) {
            continue;
        }
        // 准入（一期定版）：无真 refresh 续期路的 provider 不进验活
        // ——不调 refresh、不记验死、不动状态，也不占本轮上限。
        // raccoon 在此被排除（名单见 REVERIFY_PROVIDERS）。
        if !reverify_admitted(&provider_of(account)) {
            continue;
        }
        // 无 nextVerifyAt（=0）视为到期：历史存量第一轮即被接管。
        if i64_field(account, "lifecycleNextVerifyAt") > now {
            continue;
        }
        verified += 1;
        results.push(verify_one(store, account, now).await);
    }

    if !results.is_empty() {
        logging::log(
            "[Lifecycle]",
            &format!("本轮复验处理 {} 个账号：{}", results.len(), summarize_reverify(&results)),
        );
    }
    results
}

/// 把逐号结果汇成一行摘要（scheduled_tasks 的任务结果文案）。
pub fn summarize_reverify(results: &[Value]) -> String {
    let count = |status: &str| {
        results
            .iter()
            .filter(|item| item.get("status").and_then(Value::as_str) == Some(status))
            .count()
    };
    format!(
        "转正 {}，进入试探 {}，退役 {}，验死 {}，未定 {}，延长试探 {}",
        count(STATUS_PROMOTED),
        count(STATUS_PROBATION),
        count(STATUS_RETIRED),
        count(STATUS_FAILED),
        count(STATUS_INCONCLUSIVE),
        count(STATUS_EXTENDED),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn account(value: Value) -> Value {
        value
    }

    // ── 复验准入（一期定版）────────────────────────────────────

    #[test]
    fn reverify_admission_only_covers_real_refresh_providers() {
        // 一期名单：有真 refresh 续期路的两家。
        assert!(reverify_admitted("loomy"));
        assert!(reverify_admitted("codearts"));
        // raccoon 明确排除（无 IAM 续期，续命走密码重登）。
        assert!(!reverify_admitted("raccoon"));
        // 其余无真 refresh 路的 provider 同口径排除。
        assert!(!reverify_admitted("autoclaw"));
        assert!(!reverify_admitted("officeace"));
        assert!(!reverify_admitted(""));
    }

    // ── 状态解析 ──────────────────────────────────────────────

    #[test]
    fn legacy_quarantined_spark_parses_as_quarantined_with_spark_reason() {
        let acc = account(json!({ "enabled": false, "lifecycleState": "quarantined_spark" }));
        let (state, code) = state_of(&acc);
        assert_eq!(state, LifecycleState::Quarantined);
        assert_eq!(code.as_deref(), Some(REASON_SPARK_SUBSTITUTION));
    }

    #[test]
    fn explicit_reason_code_wins_over_implied() {
        let acc = account(json!({
            "enabled": false,
            "lifecycleState": "quarantined_spark",
            "lifecycleReasonCode": "manual_review"
        }));
        assert_eq!(state_of(&acc).1.as_deref(), Some("manual_review"));
    }

    #[test]
    fn no_lifecycle_fields_fall_back_to_enabled() {
        let disabled = account(json!({ "enabled": false }));
        let (state, code) = state_of(&disabled);
        assert_eq!(state, LifecycleState::Disabled);
        assert_eq!(code.as_deref(), Some(REASON_LEGACY_UNMANAGED));

        let enabled = account(json!({ "enabled": true }));
        assert_eq!(state_of(&enabled).0, LifecycleState::Active);
        assert_eq!(state_of(&enabled).1, None);
    }

    #[test]
    fn canonical_states_parse() {
        for (raw, want) in [
            ("active", LifecycleState::Active),
            ("cooled", LifecycleState::Cooled),
            ("quarantined", LifecycleState::Quarantined),
            ("disabled", LifecycleState::Disabled),
            ("reverify", LifecycleState::Reverify),
            ("retired", LifecycleState::Retired),
        ] {
            let acc = account(json!({ "enabled": true, "lifecycleState": raw }));
            assert_eq!(state_of(&acc).0, want, "raw={raw}");
        }
    }

    // ── 迁移合法性 ────────────────────────────────────────────

    #[test]
    fn transition_matrix_allows_spec_edges() {
        use LifecycleState::*;
        for (from, to) in [
            (Active, Cooled),
            (Active, Quarantined),
            (Active, Disabled),
            (Active, Retired),
            (Cooled, Active),
            (Cooled, Quarantined),
            (Cooled, Disabled),
            (Cooled, Retired),
            (Cooled, Reverify), // 模块 3：冷却到期直进试探
            (Quarantined, Reverify),
            (Quarantined, Retired),
            (Disabled, Reverify),
            (Disabled, Retired),
            (Reverify, Active),
            (Reverify, Quarantined),
            (Reverify, Disabled),
            (Reverify, Retired),
        ] {
            assert!(can_transition(from, to), "{from:?} -> {to:?} 应合法");
        }
    }

    #[test]
    fn transition_matrix_rejects_illegal_edges() {
        use LifecycleState::*;
        for (from, to) in [
            (Retired, Active),     // 终局无出边
            (Retired, Reverify),
            (Active, Reverify),    // 必须先落到停用/隔离态再验活
            (Reverify, Cooled),    // 试探不直达冷却
            (Quarantined, Active), // 隔离必须经试探
            (Disabled, Active),
            (Quarantined, Cooled),
            (Active, Active), // 同态不是迁移
            (Retired, Retired),
        ] {
            assert!(!can_transition(from, to), "{from:?} -> {to:?} 应非法");
        }
    }

    // ── 冷却到期判据（模块 3 接线）──────────────────────────────

    #[test]
    fn cooled_due_needs_state_schedule_and_time() {
        let now = 1_700_000_000_000i64;
        let due = account(json!({
            "enabled": false, "lifecycleState": "cooled",
            "lifecycleNextVerifyAt": now - 1,
        }));
        assert!(cooled_due(&due, now), "已到期应判 due");
        let not_yet = account(json!({
            "enabled": false, "lifecycleState": "cooled",
            "lifecycleNextVerifyAt": now + 60_000,
        }));
        assert!(!cooled_due(&not_yet, now), "未到期不判 due");
        let unscheduled = account(json!({ "enabled": false, "lifecycleState": "cooled" }));
        assert!(!cooled_due(&unscheduled, now), "无排期的 cooled 不自动复出");
        let wrong_state = account(json!({
            "enabled": false, "lifecycleState": "disabled",
            "lifecycleNextVerifyAt": now - 1,
        }));
        assert!(!cooled_due(&wrong_state, now), "非 cooled 不归本判据管");
    }

    // ── 退避 ──────────────────────────────────────────────────

    #[test]
    fn backoff_doubles_and_caps() {
        assert_eq!(backoff_ms(1), VERIFY_INTERVAL_MS);
        assert_eq!(backoff_ms(2), VERIFY_INTERVAL_MS * 2);
        assert_eq!(backoff_ms(3), VERIFY_INTERVAL_MS * 4);
        assert_eq!(backoff_ms(4), MAX_BACKOFF_MS); // 96h*… 第 4 次起封顶 7d 内
        assert_eq!(backoff_ms(30), MAX_BACKOFF_MS);
        assert_eq!(backoff_ms(0), VERIFY_INTERVAL_MS);
    }

    // ── transition_patch 形态 ─────────────────────────────────

    #[test]
    fn patch_into_quarantine_disables_and_schedules_verify() {
        let acc = account(json!({ "enabled": true }));
        let now = 1_000_000;
        let patch = transition_patch(&acc, LifecycleState::Quarantined, "x", "证据", now);
        assert_eq!(patch.get("enabled"), Some(&json!(false)));
        assert_eq!(patch.get("lifecycleState"), Some(&json!("quarantined")));
        assert_eq!(
            patch.get("lifecycleNextVerifyAt"),
            Some(&json!(now + VERIFY_INTERVAL_MS))
        );
        assert_eq!(patch.get("lifecycleAt"), Some(&json!(now)));
        let history = patch
            .get("lifecycleHistory")
            .and_then(Value::as_array)
            .expect("history");
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].get("from"), Some(&json!("active")));
        assert_eq!(history[0].get("to"), Some(&json!("quarantined")));
    }

    #[test]
    fn patch_into_retired_clears_schedules() {
        let acc = account(json!({
            "enabled": false,
            "lifecycleState": "disabled",
            "lifecycleNextVerifyAt": 123,
            "lifecycleProbationUntil": 456
        }));
        let patch = transition_patch(&acc, LifecycleState::Retired, "x", "r", 999);
        assert_eq!(patch.get("lifecycleNextVerifyAt"), Some(&json!(0)));
        assert_eq!(patch.get("lifecycleProbationUntil"), Some(&json!(0)));
        assert_eq!(patch.get("enabled"), Some(&json!(false)));
    }

    #[test]
    fn patch_into_reverify_enables_probation_window() {
        let acc = account(json!({ "enabled": false, "lifecycleState": "disabled" }));
        let now = 5_000;
        let patch = transition_patch(&acc, LifecycleState::Reverify, "x", "r", now);
        assert_eq!(patch.get("enabled"), Some(&json!(true)));
        assert_eq!(
            patch.get("lifecycleProbationUntil"),
            Some(&json!(now + PROBATION_WINDOW_MS))
        );
        assert_eq!(patch.get("lifecycleVerifyFailures"), Some(&json!(0)));
    }

    #[test]
    fn patch_into_active_clears_verify_fields() {
        let acc = account(json!({
            "enabled": true,
            "lifecycleState": "reverify",
            "lifecycleVerifyFailures": 3,
            "lifecycleNextVerifyAt": 42
        }));
        let patch = transition_patch(&acc, LifecycleState::Active, "x", "r", 7);
        assert_eq!(patch.get("lifecycleVerifyFailures"), Some(&json!(0)));
        assert_eq!(patch.get("lifecycleNextVerifyAt"), Some(&json!(0)));
        assert_eq!(patch.get("enabled"), Some(&json!(true)));
    }

    #[test]
    fn history_is_capped_at_limit() {
        let mut history = Vec::new();
        for index in 0..HISTORY_LIMIT {
            history.push(json!({ "from": "a", "to": "b", "reasonCode": "old", "reason": index, "at": index }));
        }
        let acc = account(json!({
            "enabled": true,
            "lifecycleHistory": history
        }));
        let patch = transition_patch(&acc, LifecycleState::Disabled, "new", "r", 1);
        let entries = patch
            .get("lifecycleHistory")
            .and_then(Value::as_array)
            .expect("history");
        assert_eq!(entries.len(), HISTORY_LIMIT);
        assert_eq!(entries.last().and_then(|e| e.get("reasonCode")), Some(&json!("new")));
    }

    // ── 验活规划 ──────────────────────────────────────────────

    #[test]
    fn classify_refresh_error_routes_ban_nochange_and_plain() {
        assert!(matches!(
            classify_refresh_error("上游返回 HTTP 403：Account banned"),
            VerifyOutcome::Banned(_)
        ));
        assert!(matches!(
            classify_refresh_error("TM.00001005 账号异常"),
            VerifyOutcome::Banned(_)
        ));
        assert!(matches!(
            classify_refresh_error("账号 x 的凭证刷新未产生变化（适配器报成功但凭据未更新）"),
            VerifyOutcome::Inconclusive(_)
        ));
        assert!(matches!(
            classify_refresh_error("refresh token is invalid"),
            VerifyOutcome::Failed(_)
        ));
    }

    #[test]
    fn plan_verify_refreshed_enters_probation() {
        assert_eq!(
            plan_verify(&VerifyOutcome::Refreshed, 0, 100),
            VerifyPlan::EnterProbation
        );
    }

    #[test]
    fn plan_verify_banned_retires_immediately() {
        assert_eq!(
            plan_verify(&VerifyOutcome::Banned("Account banned".into()), 0, 100),
            VerifyPlan::Retire {
                reason_code: REASON_UPSTREAM_BANNED
            }
        );
    }

    #[test]
    fn plan_verify_inconclusive_reschedules_without_failure() {
        assert_eq!(
            plan_verify(&VerifyOutcome::Inconclusive("x".into()), 3, 100),
            VerifyPlan::Reschedule {
                next_verify_at: 100 + INCONCLUSIVE_RETRY_MS
            }
        );
    }

    #[test]
    fn plan_verify_failures_backoff_then_retire_at_threshold() {
        let now = 10_000;
        assert_eq!(
            plan_verify(&VerifyOutcome::Failed("x".into()), 0, now),
            VerifyPlan::StayBackoff {
                failures: 1,
                next_verify_at: now + VERIFY_INTERVAL_MS
            }
        );
        assert_eq!(
            plan_verify(&VerifyOutcome::Failed("x".into()), 1, now),
            VerifyPlan::StayBackoff {
                failures: 2,
                next_verify_at: now + VERIFY_INTERVAL_MS * 2
            }
        );
        // 第 5 次连续失败（failures_now=4）→ retired
        assert_eq!(
            plan_verify(&VerifyOutcome::Failed("x".into()), MAX_CONSECUTIVE_FAILURES - 1, now),
            VerifyPlan::Retire {
                reason_code: REASON_CONSECUTIVE_FAILURES
            }
        );
    }

    // ── 试探评估规划 ──────────────────────────────────────────

    fn facts() -> ProbationFacts {
        ProbationFacts {
            needs_relogin: false,
            remaining: None,
            unlimited: false,
            error: None,
            already_extended: false,
        }
    }

    #[test]
    fn probation_positive_balance_promotes() {
        let mut f = facts();
        f.remaining = Some(12.5);
        assert_eq!(plan_probation(&f), ProbationPlan::Promote);
        let mut f = facts();
        f.unlimited = true;
        assert_eq!(plan_probation(&f), ProbationPlan::Promote);
    }

    #[test]
    fn probation_zero_balance_goes_back_disabled() {
        let mut f = facts();
        f.remaining = Some(0.0);
        assert_eq!(plan_probation(&f), ProbationPlan::FailBackEmpty);
    }

    #[test]
    fn probation_ban_error_retires_and_dead_error_fails_back() {
        let mut f = facts();
        f.error = Some("HTTP 403 Account banned".to_string());
        f.remaining = Some(100.0); // 有余额也不能压过封禁实锤
        assert_eq!(plan_probation(&f), ProbationPlan::RetireBanned);

        let mut f = facts();
        f.error = Some("登录态已失效".to_string());
        assert_eq!(plan_probation(&f), ProbationPlan::FailBackDead);

        let mut f = facts();
        f.needs_relogin = true;
        f.remaining = Some(100.0);
        assert_eq!(plan_probation(&f), ProbationPlan::FailBackDead);
    }

    #[test]
    fn probation_unknown_extends_once_then_fails_back_without_failure() {
        let f = facts();
        assert_eq!(plan_probation(&f), ProbationPlan::Extend);
        let mut f = facts();
        f.already_extended = true;
        assert_eq!(plan_probation(&f), ProbationPlan::FailBackInconclusive);
    }

    #[test]
    fn probation_transient_error_with_balance_still_promotes() {
        let mut f = facts();
        f.error = Some("网络超时".to_string());
        f.remaining = Some(3.0);
        assert_eq!(plan_probation(&f), ProbationPlan::Promote);
    }

    // ── 汇总 ──────────────────────────────────────────────────

    #[test]
    fn summarize_counts_statuses() {
        let results = vec![
            result("a", "loomy", STATUS_PROMOTED, None),
            result("b", "loomy", STATUS_PROBATION, None),
            result("c", "loomy", STATUS_RETIRED, None),
            result("d", "loomy", STATUS_FAILED, None),
        ];
        let text = summarize_reverify(&results);
        assert!(text.contains("转正 1"), "{text}");
        assert!(text.contains("退役 1"), "{text}");
    }

    // ── SQLite 持久化往返（AccountStore + 选路视图）──────────────

    #[test]
    fn lifecycle_cooldown_and_quarantine_persist_and_recover_through_sqlite() {
        crate::test_support::isolated(
            concat!(
                module_path!(),
                "::lifecycle_cooldown_and_quarantine_persist_and_recover_through_sqlite"
            ),
            || {
                let dir = tempfile::tempdir().unwrap();
                let db = crate::server::db::Db::open(&dir.path().join("lifecycle.db")).unwrap();
                crate::server::config::init(Some(db.clone()));
                crate::server::core::task_state::install(Some(db.clone()));
                let store = AccountStore::with_db(Some(db));

                let added_cooled = store
                    .add_loomy_account(&json!({ "userId": "u-cool", "session": "sess-cool" }), Some("LoomyCool"))
                    .unwrap();
                let cooled_id = added_cooled["id"].as_str().unwrap().to_string();

                let added_event = store
                    .add_loomy_account(&json!({ "userId": "u-evt", "session": "sess-evt" }), Some("LoomyEvt"))
                    .unwrap();
                let evt_id = added_event["id"].as_str().unwrap().to_string();

                let added_quar = store
                    .add_custom_account("custom-p1", &json!({"apiKey": "sk-quar"}), Some("CustomQuar"))
                    .unwrap();
                let quar_id = added_quar.account["id"].as_str().unwrap().to_string();

                let now = logging::now_ms();

                // 1) Active -> Cooled 写库并从 list_accounts / route_account / lifecycle_account_by_id 完整读出
                let mut extra = Map::new();
                extra.insert("enabled".to_string(), json!(false));
                extra.insert("lifecycleNextVerifyAt".to_string(), json!(now - 10_000));
                apply_transition_ex(
                    &store,
                    &cooled_id,
                    LifecycleState::Cooled,
                    REASON_SLOW_RESPONSE,
                    "测试慢首字冷却",
                    now - 60_000,
                    extra,
                )
                .unwrap();

                let via_lookup = store.lifecycle_account_by_id(&cooled_id).unwrap();
                assert_eq!(via_lookup["enabled"], json!(false));
                assert_eq!(via_lookup["lifecycleState"], json!("cooled"));
                assert_eq!(via_lookup["lifecycleNextVerifyAt"], json!(now - 10_000));
                assert!(cooled_due(&via_lookup, now));

                let via_route = store.route_account(&cooled_id).unwrap();
                assert_eq!(via_route["lifecycleState"], json!("cooled"));
                assert_eq!(via_route["lifecycleNextVerifyAt"], json!(now - 10_000));

                let list = store.list_accounts();
                let via_list = list["accounts"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|a| a["id"] == cooled_id)
                    .unwrap();
                assert_eq!(via_list["lifecycleState"], json!("cooled"));

                // 2) record_event 仅写生命周期字段（不改 enabled）：必须真正落库且顺延下次复验，防止下轮立刻复验
                apply_transition_ex(
                    &store,
                    &evt_id,
                    LifecycleState::Disabled,
                    REASON_VERIFY_FAILED,
                    "初始停用",
                    now - 10_000,
                    Map::new(),
                )
                .unwrap();
                let future_verify_at = now + 24 * 60 * 60_000;
                let mut updates = Map::new();
                updates.insert("lifecycleVerifyFailures".to_string(), json!(2));
                updates.insert("lifecycleNextVerifyAt".to_string(), json!(future_verify_at));
                record_event(
                    &store,
                    &evt_id,
                    REASON_VERIFY_FAILED,
                    "复验失败退避",
                    now,
                    updates,
                )
                .unwrap();
                let evt_acc = store.lifecycle_account_by_id(&evt_id).unwrap();
                assert_eq!(evt_acc["enabled"], json!(false));
                assert_eq!(evt_acc["lifecycleState"], json!("disabled"));
                assert_eq!(evt_acc["lifecycleVerifyFailures"], json!(2));
                assert_eq!(evt_acc["lifecycleNextVerifyAt"], json!(future_verify_at));

                // 3) model_gate::quarantine_patch 落库保留 quarantined + spark_substitution
                let quar_patch = Value::Object(
                    crate::server::core::governance::model_gate::quarantine_patch(
                        &crate::server::core::governance::model_gate::QuarantineDecision {
                            substitutions: 5,
                            total: 8,
                        },
                        now,
                    ),
                );
                store.update_account(&quar_id, &quar_patch).unwrap();
                let quar_acc = store.lifecycle_account_by_id(&quar_id).unwrap();
                assert_eq!(quar_acc["enabled"], json!(false));
                assert_eq!(quar_acc["lifecycleState"], json!("quarantined"));
                assert_eq!(quar_acc["lifecycleReasonCode"], json!(REASON_SPARK_SUBSTITUTION));

                // 4) run_due_reverify 将到期的 Cooled 自动转成 Reverify (enabled=true)，并跳过 future_verify_at 的 evt_id
                let results = tokio::runtime::Runtime::new()
                    .unwrap()
                    .block_on(run_due_reverify(&store));
                assert!(
                    results.iter().any(|r| r["id"] == cooled_id && r["status"] == STATUS_PROBATION),
                    "到期 cooled 应进入 reverify 试探: {results:?}"
                );
                assert!(
                    !results.iter().any(|r| r["id"] == evt_id),
                    "未来 nextVerifyAt 的 disabled 账号不应在本轮触发验活: {results:?}"
                );
                let recovered = store.lifecycle_account_by_id(&cooled_id).unwrap();
                assert_eq!(recovered["enabled"], json!(true));
                assert_eq!(recovered["lifecycleState"], json!("reverify"));
                assert_eq!(recovered["lifecyclePrevState"], json!("cooled"));

                // 5) 人工仅传 {"enabled": false/true} 必须同步更新 lifecycleState，避免 Reverify 复出或 Cooled 残留继续拦路
                store.update_account(&cooled_id, &json!({ "enabled": false })).unwrap();
                let manually_disabled = store.lifecycle_account_by_id(&cooled_id).unwrap();
                assert_eq!(manually_disabled["enabled"], json!(false));
                assert_eq!(manually_disabled["lifecycleState"], json!("disabled"));
                assert_eq!(manually_disabled["lifecycleProbationUntil"], json!(0));

                store.update_account(&evt_id, &json!({ "enabled": true })).unwrap();
                let activated = store.lifecycle_account_by_id(&evt_id).unwrap();
                assert_eq!(activated["lifecycleState"], json!("active"));
                assert_eq!(activated["lifecycleNextVerifyAt"], json!(0));

                let mut cool_again = Map::new();
                cool_again.insert("enabled".to_string(), json!(false));
                cool_again.insert("lifecycleNextVerifyAt".to_string(), json!(now + 3600_000));
                apply_transition_ex(
                    &store,
                    &evt_id,
                    LifecycleState::Cooled,
                    REASON_SLOW_RESPONSE,
                    "再次冷却",
                    now,
                    cool_again,
                )
                .unwrap();
                store.update_account(&evt_id, &json!({ "enabled": true })).unwrap();
                let manually_enabled = store.lifecycle_account_by_id(&evt_id).unwrap();
                assert_eq!(manually_enabled["enabled"], json!(true));
                assert_eq!(manually_enabled["lifecycleState"], json!("active"));
                assert_eq!(manually_enabled["lifecycleNextVerifyAt"], json!(0));
                assert_eq!(state_of(&manually_enabled).0, LifecycleState::Active);
            },
        );
    }
}
