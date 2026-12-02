//! 确定性队列作息轮班（Deterministic Cohort Sleep Shift，`kv` 门控、默认关闭）。
//!
//! ── 解决什么问题 ─────────────────────────────────────────────
//! 多账号池若全天 24 小时均保持在线均匀/热点调用，账号的活跃曲线完全不符合
//! 真实人类作息（连续 24 小时高频出勤、零连续睡眠时段），易触发上游风控。
//! 本模块按 `hash(account_id)` 确定性地把每个账号分配到一个连续的「夜间/低谷
//! 睡眠窗口」（可选叠加日内工作-休息节律），在选号前暂时剔除处于睡眠班次的账号：
//!   1. **确定性 & 零状态落盘**：只依赖 `account_id`、当前时刻与 `kv.accountSleepShift`，
//!      不增加 DB 表或定时器，支持 5 秒 TTL 热更新，默认完全关闭（`enabled: false`）。
//!   2. **`minActiveAccounts` 安全底线**：当某提供商在当前池中可用未封顶账号总数
//!      接近底线时，优先唤醒剩余睡眠时间最短的账号，绝不会把正常/薄池误清空。
//!   3. **对 Sticky 友好**：在 `scheduler_bridge` 并入 `route_excluded_ids`；醒着
//!      的账号照常保持会话粘性，入睡账号的粘性会话平滑迁移到清醒同池账号。

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, OnceLock};

use serde_json::Value;

use crate::server::core::account_store::RoutingSnapshot;
use crate::server::core::{routing, routing_groups};
use crate::server::db::Db;
use crate::server::errors::GatewayError;
use crate::server::logging;

/// `kv` 表键名（已登记进 `db::schema::RESERVED_KV_KEYS`，防配置写回误删）。
pub const KEY_ACCOUNT_SLEEP_SHIFT: &str = "accountSleepShift";

const BEIJING_OFFSET_MS: i64 = 8 * 3_600_000;
const DAY_MS: i64 = 86_400_000;
const KV_REFRESH_INTERVAL_MS: i64 = 5_000;
const LOG_THROTTLE_MS: i64 = 60_000;

/// 单个提供商的确定性作息规则。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProviderSleepRule {
    pub enabled: bool,
    /// 连续睡眠时长（小时；`0` = 不启用连续睡眠，`1..=20`）。
    pub sleep_hours: u32,
    /// 错峰睡眠窗起点（北京时间小时 `0..=23`）。
    pub window_start_bj_hour: u32,
    /// 错峰覆盖总跨度（小时，`sleep_hours..=24`）。
    pub window_span_hours: u32,
    /// 强制保留至少这么多可用账号清醒（安全底线）。
    pub min_active_accounts: usize,
    /// 可选：日内节律周期（分钟；`< 10` 或 `rest_minutes == 0` 时关闭）。
    pub duty_cycle_minutes: u32,
    /// 可选：每个周期内的休息分钟数（必须严格小于 `duty_cycle_minutes`）。
    pub rest_minutes: u32,
    /// true = 硬切断（连 Sticky 会话也强制迁移）；false（默认）= 止新不断老（软排水）。
    pub hard_cut: bool,
}

impl ProviderSleepRule {
    pub fn is_effective(&self) -> bool {
        self.enabled
            && (self.sleep_hours > 0
                || (self.duty_cycle_minutes >= 10
                    && self.rest_minutes > 0
                    && self.rest_minutes < self.duty_cycle_minutes))
    }
}

/// 解析后的全量作息配置（`enabled == false` 或空表 = 完全关闭，零行为变更）。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SleepShiftConfig {
    pub enabled: bool,
    pub providers: HashMap<String, ProviderSleepRule>,
}

impl SleepShiftConfig {
    pub fn parse_kv_value(raw: Option<&str>) -> Self {
        let Some(text) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Self::default();
        };
        let Ok(value) = serde_json::from_str::<Value>(text) else {
            return Self::default();
        };
        Self::from_json(&value)
    }

    pub fn from_json(value: &Value) -> Self {
        let Some(root) = value.as_object() else {
            return Self::default();
        };
        if root.get("enabled").and_then(Value::as_bool) != Some(true) {
            return Self::default();
        }
        let Some(raw_providers) = root.get("providers").and_then(Value::as_object) else {
            return Self::default();
        };
        let mut providers = HashMap::new();
        for (provider, raw_rule) in raw_providers {
            let key = provider.trim().to_ascii_lowercase();
            if key.is_empty() {
                continue;
            }
            let Some(obj) = raw_rule.as_object() else {
                continue;
            };
            let enabled = obj
                .get("enabled")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            if !enabled {
                continue;
            }
            let raw_sleep = parse_u64(obj.get("sleepHours")).unwrap_or(0);
            let sleep_hours = if raw_sleep == 0 {
                0
            } else {
                raw_sleep.clamp(1, 20) as u32
            };
            let window_start_bj_hour =
                parse_u64(obj.get("windowStartBjHour")).unwrap_or(0).min(23) as u32;
            let raw_span = parse_u64(obj.get("windowSpanHours")).unwrap_or(sleep_hours as u64);
            let window_span_hours = if sleep_hours > 0 {
                (raw_span as u32).clamp(sleep_hours, 24)
            } else {
                (raw_span as u32).min(24)
            };
            let min_active_accounts =
                parse_u64(obj.get("minActiveAccounts")).unwrap_or(0) as usize;
            let raw_duty = parse_u64(obj.get("dutyCycleMinutes")).unwrap_or(0) as u32;
            let raw_rest = parse_u64(obj.get("restMinutes")).unwrap_or(0) as u32;
            let (duty_cycle_minutes, rest_minutes) =
                if raw_duty >= 10 && raw_rest > 0 && raw_rest < raw_duty {
                    (raw_duty, raw_rest)
                } else {
                    (0, 0)
                };
            let hard_cut = obj
                .get("hardCut")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let rule = ProviderSleepRule {
                enabled,
                sleep_hours,
                window_start_bj_hour,
                window_span_hours,
                min_active_accounts,
                duty_cycle_minutes,
                rest_minutes,
                hard_cut,
            };
            if rule.is_effective() {
                providers.insert(key, rule);
            }
        }
        Self {
            enabled: !providers.is_empty(),
            providers,
        }
    }

    pub fn is_active(&self) -> bool {
        self.enabled && !self.providers.is_empty()
    }

    pub fn rule_for(&self, provider: &str) -> Option<&ProviderSleepRule> {
        if !self.is_active() {
            return None;
        }
        let key = provider.trim().to_ascii_lowercase();
        self.providers.get(&key).filter(|r| r.is_effective())
    }
}

fn parse_u64(value: Option<&Value>) -> Option<u64> {
    let v = value?;
    match v {
        Value::Number(n) => n.as_u64(),
        Value::String(s) => s.trim().parse::<u64>().ok(),
        _ => None,
    }
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

fn fnv1a_64_day(account_id: &str, bj_day: i64) -> u64 {
    let mut hash = fnv1a_64(account_id.as_bytes());
    hash ^= 0xff;
    hash = hash.wrapping_mul(0x0100_0000_01b3);
    for byte in bj_day.to_le_bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

/// 纯函数判定单个账号在 `now_ms` 是否处于睡眠/休息时段，并返回预计距离清醒的剩余分钟数。
pub fn raw_sleep_remaining_mins(
    account_id: &str,
    rule: &ProviderSleepRule,
    now_ms: i64,
) -> Option<u32> {
    if account_id.is_empty() || !rule.is_effective() {
        return None;
    }
    let bj_ms = now_ms.saturating_add(BEIJING_OFFSET_MS);
    let shift_day = bj_ms
        .saturating_sub(i64::from(rule.window_start_bj_hour) * 3_600_000)
        .div_euclid(DAY_MS);
    let minute_of_day = (bj_ms.rem_euclid(DAY_MS) / 60_000) as u32;
    let hash_id = fnv1a_64(account_id.as_bytes());

    if rule.sleep_hours > 0 {
        let sleep_mins = rule.sleep_hours * 60;
        let span_mins = rule.window_span_hours.max(rule.sleep_hours).min(24) * 60;
        let stagger_range = span_mins.saturating_sub(sleep_mins);
        let base_off = if stagger_range > 0 {
            (hash_id % u64::from(stagger_range + 1)) as u32
        } else {
            0
        };
        let jitter_min = (fnv1a_64_day(account_id, shift_day) % 30) as u32;
        let start_min = (rule.window_start_bj_hour * 60 + base_off + jitter_min) % 1440;
        let elapsed = (minute_of_day + 1440 - start_min) % 1440;
        if elapsed < sleep_mins {
            return Some(sleep_mins - elapsed);
        }
    }

    if rule.duty_cycle_minutes >= 10
        && rule.rest_minutes > 0
        && rule.rest_minutes < rule.duty_cycle_minutes
    {
        let duty = u64::from(rule.duty_cycle_minutes);
        let phase = ((u64::from(minute_of_day) + (hash_id % duty)) % duty) as u32;
        let active_mins = rule.duty_cycle_minutes - rule.rest_minutes;
        if phase >= active_mins {
            return Some(rule.duty_cycle_minutes - phase);
        }
    }

    None
}

/// 结合 `minActiveAccounts` 安全底线，从候选账号 ID 中筛出实际需要进入睡眠的账号集合。
pub fn sleeping_ids_for_provider(
    account_ids: &[&str],
    rule: &ProviderSleepRule,
    now_ms: i64,
) -> HashSet<String> {
    if account_ids.is_empty() || !rule.is_effective() {
        return HashSet::new();
    }
    let mut unique_ids: Vec<&str> = Vec::with_capacity(account_ids.len());
    let mut seen: HashSet<&str> = HashSet::with_capacity(account_ids.len());
    for &id in account_ids {
        if !id.is_empty() && seen.insert(id) {
            unique_ids.push(id);
        }
    }
    let max_sleepable = unique_ids.len().saturating_sub(rule.min_active_accounts);
    if max_sleepable == 0 {
        return HashSet::new();
    }

    let mut raw_sleeping: Vec<(&str, u32)> = unique_ids
        .iter()
        .filter_map(|&id| raw_sleep_remaining_mins(id, rule, now_ms).map(|rem| (id, rem)))
        .collect();

    if raw_sleeping.len() > max_sleepable {
        // 优先让剩余睡眠时间最短的账号提前醒来，保持交接平顺且确定。
        raw_sleeping.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
        raw_sleeping.truncate(max_sleepable);
    }
    raw_sleeping
        .into_iter()
        .map(|(id, _)| id.to_string())
        .collect()
}

#[derive(Debug)]
struct KvCache {
    loaded_at_ms: i64,
    cfg: SleepShiftConfig,
}

impl Default for KvCache {
    fn default() -> Self {
        Self {
            loaded_at_ms: i64::MIN,
            cfg: SleepShiftConfig::default(),
        }
    }
}

static DB_SLOT: OnceLock<Mutex<Option<Db>>> = OnceLock::new();
static KV_CACHE: OnceLock<Mutex<KvCache>> = OnceLock::new();
static LAST_LOG_MS: OnceLock<Mutex<HashMap<String, i64>>> = OnceLock::new();

#[cfg(test)]
static TEST_OVERRIDE: OnceLock<Mutex<Option<SleepShiftConfig>>> = OnceLock::new();

fn db_slot() -> &'static Mutex<Option<Db>> {
    DB_SLOT.get_or_init(|| Mutex::new(None))
}

fn kv_cache() -> &'static Mutex<KvCache> {
    KV_CACHE.get_or_init(|| Mutex::new(KvCache::default()))
}

fn last_log_slot() -> &'static Mutex<HashMap<String, i64>> {
    LAST_LOG_MS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn current_db() -> Option<Db> {
    db_slot()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
}

/// 绑定数据库句柄（在 `ServerState::bootstrap` 调用）。
pub fn install(db: Option<Db>) {
    *db_slot().lock().unwrap_or_else(|e| e.into_inner()) = db;
    *kv_cache().lock().unwrap_or_else(|e| e.into_inner()) = KvCache::default();
}

/// 全部启用中账号均处于作息睡眠班次且被过滤时返回的显式 503。
pub fn sleep_shift_error(sleeping_count: usize) -> GatewayError {
    GatewayError::with_status(
        503,
        format!(
            "当前路由内所有可用账号均处于作息睡眠窗口（已避让 {sleeping_count} 个账号），等待作息轮换唤醒"
        ),
    )
    .with_code("sleep_shift_active")
}

fn query_kv_config_from_db(db: &Db) -> Option<SleepShiftConfig> {
    db.with_read(|conn| -> rusqlite::Result<Option<String>> {
        use rusqlite::OptionalExtension;
        conn.query_row(
            "SELECT value FROM kv WHERE key = ?1 LIMIT 1",
            rusqlite::params![KEY_ACCOUNT_SLEEP_SHIFT],
            |row| row.get(0),
        )
        .optional()
    })
    .and_then(Result::ok)
    .map(|raw| SleepShiftConfig::parse_kv_value(raw.as_deref()))
}

/// 读取当前生效作息配置（5 秒短 TTL 热读 `kv` 表，默认关闭）。
pub fn current_config(now_ms: i64) -> SleepShiftConfig {
    #[cfg(test)]
    if let Some(ov) = TEST_OVERRIDE
        .get_or_init(|| Mutex::new(None))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
    {
        return ov;
    }

    {
        let cache = kv_cache().lock().unwrap_or_else(|e| e.into_inner());
        if cache.loaded_at_ms != i64::MIN
            && now_ms >= cache.loaded_at_ms
            && now_ms.saturating_sub(cache.loaded_at_ms) < KV_REFRESH_INTERVAL_MS
        {
            return cache.cfg.clone();
        }
    }
    let Some(db) = current_db() else {
        return SleepShiftConfig::default();
    };
    let fetched = query_kv_config_from_db(&db).unwrap_or_default();
    let mut cache = kv_cache().lock().unwrap_or_else(|e| e.into_inner());
    cache.loaded_at_ms = now_ms;
    cache.cfg = fetched.clone();
    fetched
}

fn account_eligible_for_sleep_pool(account: &Value) -> bool {
    !matches!(account.get("enabled"), Some(Value::Bool(false)))
        && !matches!(account.get("hasCredentials"), Some(Value::Bool(false)))
        && !matches!(account.get("needsRelogin"), Some(Value::Bool(true)))
}

fn should_emit_throttled_log(last_ts: Option<i64>, now_ms: i64) -> bool {
    last_ts.is_none_or(|last| now_ms.abs_diff(last) >= LOG_THROTTLE_MS as u64)
}

fn maybe_log_sleep_summary(provider: &str, total: usize, sleeping: usize, now_ms: i64) {
    if sleeping == 0 {
        return;
    }
    let line = {
        let mut map = last_log_slot().lock().unwrap_or_else(|e| e.into_inner());
        let allow = should_emit_throttled_log(map.get(provider).copied(), now_ms);
        if allow {
            map.insert(provider.to_string(), now_ms);
            Some(format!(
                "provider={provider} 作息轮班中：避让 {sleeping}/{total} 个可用账号（保留清醒 {} 个）",
                total.saturating_sub(sleeping)
            ))
        } else {
            None
        }
    };
    if let Some(msg) = line {
        logging::log("[SleepShift]", &msg);
    }
}

/// 分离计算指定 providers 下处于睡眠班次的 `(hard_ids, soft_ids)`：默认软排水（止新不断老），仅 `hardCut: true` 才进 hard。
pub fn partition_account_ids_for_providers(
    snapshot: &RoutingSnapshot,
    providers: &[&str],
    excluded_already: &HashSet<String>,
    now_ms: i64,
) -> (HashSet<String>, HashSet<String>) {
    let cfg = current_config(now_ms);
    if !cfg.is_active() {
        return (HashSet::new(), HashSet::new());
    }
    let mut hard = HashSet::new();
    let mut soft = HashSet::new();
    let mut logs: Vec<(&str, usize, usize)> = Vec::new();
    for &provider in providers {
        let Some(rule) = cfg.rule_for(provider) else {
            continue;
        };
        let Some(list) = snapshot.by_provider.get(provider) else {
            continue;
        };
        let eligible_ids: Vec<&str> = list
            .iter()
            .filter(|account| account_eligible_for_sleep_pool(account))
            .filter_map(|account| routing::account_id(account))
            .filter(|id| !excluded_already.contains(*id))
            .collect();
        if eligible_ids.is_empty() {
            continue;
        }
        let chosen = sleeping_ids_for_provider(&eligible_ids, rule, now_ms);
        if !chosen.is_empty() {
            logs.push((provider, eligible_ids.len(), chosen.len()));
            if rule.hard_cut {
                hard.extend(chosen);
            } else {
                soft.extend(chosen);
            }
        }
    }
    for (provider, total, slp) in logs {
        maybe_log_sleep_summary(provider, total, slp, now_ms);
    }
    (hard, soft)
}

/// 计算指定 providers 下处于睡眠班次的 `account_id` 集合（硬切 ∪ 软排水）。
pub fn sleeping_account_ids_for_providers(
    snapshot: &RoutingSnapshot,
    providers: &[&str],
    excluded_already: &HashSet<String>,
    now_ms: i64,
) -> HashSet<String> {
    let (mut hard, soft) = partition_account_ids_for_providers(snapshot, providers, excluded_already, now_ms);
    hard.extend(soft);
    hard
}

/// 按给定账号切片分离处于睡眠班次的 `(hard_attempt_keys, soft_attempt_keys)`。
pub fn partition_attempt_keys(
    accounts: &[Value],
    excluded_attempt_keys: &HashSet<String>,
    now_ms: i64,
) -> (HashSet<String>, HashSet<String>) {
    let cfg = current_config(now_ms);
    if !cfg.is_active() {
        return (HashSet::new(), HashSet::new());
    }
    let mut by_provider: HashMap<&str, Vec<(&Value, &str, String)>> = HashMap::new();
    for account in accounts {
        let provider = routing::provider_of(account);
        if cfg.rule_for(provider).is_none() || !account_eligible_for_sleep_pool(account) {
            continue;
        }
        let Some(id) = routing::account_id(account) else {
            continue;
        };
        let key = routing_groups::attempt_key(account);
        if excluded_attempt_keys.contains(&key) {
            continue;
        }
        by_provider.entry(provider).or_default().push((account, id, key));
    }
    let mut hard = HashSet::new();
    let mut soft = HashSet::new();
    for (provider, items) in by_provider {
        let Some(rule) = cfg.rule_for(provider) else {
            continue;
        };
        let ids: Vec<&str> = items.iter().map(|(_, id, _)| *id).collect();
        let chosen_ids = sleeping_ids_for_provider(&ids, rule, now_ms);
        if !chosen_ids.is_empty() {
            let unique_total = ids.iter().collect::<HashSet<_>>().len();
            maybe_log_sleep_summary(provider, unique_total, chosen_ids.len(), now_ms);
            let target = if rule.hard_cut { &mut hard } else { &mut soft };
            for (_, id, key) in items {
                if chosen_ids.contains(id) {
                    target.insert(key);
                }
            }
        }
    }
    (hard, soft)
}

/// 按给定账号切片计算处于睡眠班次的 `attempt_key` 集合（供 `routing::plan_route` / 预览使用）。
pub fn sleeping_attempt_keys(
    accounts: &[Value],
    excluded_attempt_keys: &HashSet<String>,
    now_ms: i64,
) -> HashSet<String> {
    let (mut hard, soft) = partition_attempt_keys(accounts, excluded_attempt_keys, now_ms);
    hard.extend(soft);
    hard
}

/// 按给定账号切片计算处于睡眠班次的 `account_id` 集合（供 `routing::pick_account_by_priority` 使用）。
pub fn sleeping_account_ids_for_accounts(accounts: &[Value], now_ms: i64) -> HashSet<String> {
    let cfg = current_config(now_ms);
    if !cfg.is_active() {
        return HashSet::new();
    }
    let mut by_provider: HashMap<&str, Vec<&str>> = HashMap::new();
    for account in accounts {
        let provider = routing::provider_of(account);
        if cfg.rule_for(provider).is_none() || !account_eligible_for_sleep_pool(account) {
            continue;
        }
        if let Some(id) = routing::account_id(account) {
            by_provider.entry(provider).or_default().push(id);
        }
    }
    let mut sleeping = HashSet::new();
    for (provider, ids) in by_provider {
        if let Some(rule) = cfg.rule_for(provider) {
            sleeping.extend(sleeping_ids_for_provider(&ids, rule, now_ms));
        }
    }
    sleeping
}

#[cfg(test)]
pub(crate) fn test_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
pub(crate) struct TestSleepGuard {
    _lock: std::sync::MutexGuard<'static, ()>,
}

#[cfg(test)]
impl TestSleepGuard {
    pub(crate) fn new(cfg: Option<SleepShiftConfig>) -> Self {
        let lock = test_lock();
        *db_slot().lock().unwrap_or_else(|e| e.into_inner()) = None;
        *TEST_OVERRIDE
            .get_or_init(|| Mutex::new(None))
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = cfg;
        *kv_cache().lock().unwrap_or_else(|e| e.into_inner()) = KvCache::default();
        Self { _lock: lock }
    }

    pub(crate) fn with_db(db: Option<Db>) -> Self {
        let lock = test_lock();
        *TEST_OVERRIDE
            .get_or_init(|| Mutex::new(None))
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
        install(db);
        Self { _lock: lock }
    }
}

#[cfg(test)]
impl Drop for TestSleepGuard {
    fn drop(&mut self) {
        *TEST_OVERRIDE
            .get_or_init(|| Mutex::new(None))
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
        *db_slot().lock().unwrap_or_else(|e| e.into_inner()) = None;
        *kv_cache().lock().unwrap_or_else(|e| e.into_inner()) = KvCache::default();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::core::account_store::AccountStore;
    use crate::server::core::auth::AuthService;
    use crate::server::core::upstream::route_context::RequestRouting;
    use crate::server::core::upstream::{rotate, scheduler_bridge, UpstreamService};
    use crate::server::db::schema;
    use chrono::{FixedOffset, TimeZone};
    use serde_json::json;

    fn bj_ms(y: i32, m: u32, d: u32, hh: u32, mm: u32) -> i64 {
        let tz = FixedOffset::east_opt(8 * 3600).unwrap();
        tz.with_ymd_and_hms(y, m, d, hh, mm, 0)
            .single()
            .unwrap()
            .timestamp_millis()
    }

    #[test]
    fn parse_kv_defaults_off_and_clamps_fields() {
        assert!(!SleepShiftConfig::parse_kv_value(None).is_active());
        assert!(!SleepShiftConfig::parse_kv_value(Some("{\"enabled\":false}")).is_active());
        assert!(!SleepShiftConfig::parse_kv_value(Some("bad-json")).is_active());

        let cfg = SleepShiftConfig::parse_kv_value(Some(
            r#"{
                "enabled": true,
                "providers": {
                    "OfficeAce": {
                        "enabled": true,
                        "sleepHours": 8,
                        "windowStartBjHour": 0,
                        "windowSpanHours": 11,
                        "minActiveAccounts": 150,
                        "dutyCycleMinutes": 90,
                        "restMinutes": 15
                    },
                    "loomy": { "enabled": false, "sleepHours": 8 }
                }
            }"#,
        ));
        assert!(cfg.is_active());
        assert!(cfg.rule_for("loomy").is_none());
        let oa = cfg.rule_for("officeace").unwrap();
        assert_eq!(oa.sleep_hours, 8);
        assert_eq!(oa.window_start_bj_hour, 0);
        assert_eq!(oa.window_span_hours, 11);
        assert_eq!(oa.min_active_accounts, 150);
        assert_eq!(oa.duty_cycle_minutes, 90);
        assert_eq!(oa.rest_minutes, 15);
    }

    #[test]
    fn cohort_sleep_staggers_at_night_and_is_100_pct_awake_at_daytime() {
        let rule = ProviderSleepRule {
            enabled: true,
            sleep_hours: 8,
            window_start_bj_hour: 0,
            window_span_hours: 11,
            min_active_accounts: 0,
            duty_cycle_minutes: 0,
            rest_minutes: 0,
            hard_cut: false,
        };
        let ids: Vec<String> = (0..200).map(|i| format!("officeace-acc-{i:03}")).collect();
        let id_refs: Vec<&str> = ids.iter().map(String::as_str).collect();

        // 北京 04:00：所有 00:00..03:29 入睡的账号都在睡（8 小时窗口覆盖到 08:00..11:29）
        let t_night = bj_ms(2026, 12, 2, 4, 0);
        let night_sleep = sleeping_ids_for_provider(&id_refs, &rule, t_night);
        assert_eq!(night_sleep.len(), 200);

        // 北京 09:30：部分早睡号已醒，晚睡号还在睡 → 错峰共存
        let t_morning = bj_ms(2026, 12, 2, 9, 30);
        let morning_sleep = sleeping_ids_for_provider(&id_refs, &rule, t_morning);
        assert!(
            morning_sleep.len() > 20 && morning_sleep.len() < 180,
            "expected staggered morning wake-up cohort, got sleeping={}",
            morning_sleep.len()
        );

        // 北京 14:00：全部窗口已过，100% 清醒
        let t_day = bj_ms(2026, 12, 2, 14, 0);
        let day_sleep = sleeping_ids_for_provider(&id_refs, &rule, t_day);
        assert!(day_sleep.is_empty(), "expected 0 sleeping at 14:00 BJ");
    }

    #[test]
    fn midnight_wrap_around_and_min_active_floor_work_deterministically() {
        // 测试跨午夜睡眠窗：22:00 起睡 8 小时（到次日 06:00），且 span=8（无错峰基差，只有日内抖动）
        let rule = ProviderSleepRule {
            enabled: true,
            sleep_hours: 8,
            window_start_bj_hour: 22,
            window_span_hours: 8,
            min_active_accounts: 3,
            duty_cycle_minutes: 0,
            rest_minutes: 0,
            hard_cut: false,
        };
        let t_0200 = bj_ms(2026, 12, 2, 2, 0);
        let t_1200 = bj_ms(2026, 12, 2, 12, 0);
        let pool = ["oa-1", "oa-2", "oa-3", "oa-4", "oa-5"];

        // 02:00 跨午夜时段全员原始判睡，但 minActiveAccounts=3 保证最多只睡 2 个、至少留 3 个清醒
        let sleeping_0200 = sleeping_ids_for_provider(&pool, &rule, t_0200);
        assert_eq!(sleeping_0200.len(), 2);
        // 同一时刻确定性可重现
        assert_eq!(sleeping_0200, sleeping_ids_for_provider(&pool, &rule, t_0200));

        // 12:00 无人睡眠
        assert!(sleeping_ids_for_provider(&pool, &rule, t_1200).is_empty());

        // 若 2 个账号已经被其他原因（如 daily_capped）排除，剩余 3 个触发 minActiveAccounts=3 → 0 个再入睡
        let remaining_after_cap = ["oa-3", "oa-4", "oa-5"];
        assert!(sleeping_ids_for_provider(&remaining_after_cap, &rule, t_0200).is_empty());
    }

    #[test]
    fn intraday_duty_cycle_sleeps_deterministically_for_fraction_of_cycle() {
        let rule = ProviderSleepRule {
            enabled: true,
            sleep_hours: 0,
            window_start_bj_hour: 0,
            window_span_hours: 0,
            min_active_accounts: 0,
            duty_cycle_minutes: 60,
            rest_minutes: 15,
            hard_cut: false,
        };
        let ids: Vec<String> = (0..120).map(|i| format!("oa-duty-{i:03}")).collect();
        let id_refs: Vec<&str> = ids.iter().map(String::as_str).collect();
        let t = bj_ms(2026, 12, 2, 15, 10);
        let resting = sleeping_ids_for_provider(&id_refs, &rule, t);
        // 理论占比约 15/60 = 25%（30 个左右）
        assert!(
            resting.len() >= 10 && resting.len() <= 55,
            "expected ~25% intraday resting, got {}",
            resting.len()
        );
    }

    #[test]
    fn kv_hot_reload_and_scheduler_rotate_respect_sleep_shift_with_reserved_key() {
        let _vis = crate::server::core::account_store::store_view::TestVisibleProvidersGuard::allow(&[
            "officeace",
        ]);
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("sleep-shift.db")).unwrap();
        let store = AccountStore::with_db(Some(db.clone()));
        let mut real_ids = Vec::new();
        for (hint, prio) in [("oa-s1", 10), ("oa-s2", 20)] {
            let added = store
                .plugin_upsert_account(
                    hint,
                    "officeace",
                    hint,
                    &json!({ "uid": hint, "accessToken": format!("at-{hint}") }),
                    &json!({ "nickname": hint }),
                    false,
                )
                .unwrap();
            let id = added["id"].as_str().unwrap().to_string();
            store
                .update_account(&id, &json!({ "priority": prio, "enabled": true }))
                .unwrap();
            real_ids.push(id);
        }

        let t_night = bj_ms(2026, 12, 2, 4, 0);
        let _guard = TestSleepGuard::with_db(Some(db.clone()));
        assert!(!current_config(t_night).is_active());
        assert!(schema::is_reserved(KEY_ACCOUNT_SLEEP_SHIFT));

        // 写入 kv（minActiveAccounts=1，2 个里睡 1 个、留 1 个清醒），并验证配置写回不误删保留键
        db.with(|conn| {
            let val = r#"{"enabled":true,"providers":{"officeace":{"enabled":true,"sleepHours":8,"windowStartBjHour":0,"windowSpanHours":8,"minActiveAccounts":1}}}"#;
            conn.execute(
                "INSERT INTO kv(key, value) VALUES (?1, ?2)",
                rusqlite::params![KEY_ACCOUNT_SLEEP_SHIFT, val],
            )
            .unwrap();
            let raw = json!({"someConfig": 1}).as_object().unwrap().clone();
            crate::server::config::sql::write_conn(conn, &raw).unwrap();
        });

        let service = UpstreamService::new(store.clone(), AuthService::for_store(store));
        let keys = routing::CooldownKeys::new("glm-5.3");
        let mut routing_cfg =
            RequestRouting::capture_request("glm-5.3", &service.store, &json!({}), None, true)
                .unwrap();
        routing_cfg.settings.sticky = crate::server::config::StickyMode::Session;
        routing_cfg.settings.strategy = crate::server::config::RouteStrategy::Order;

        let t_check = t_night + KV_REFRESH_INTERVAL_MS + 100;
        let snapshot = service.store.routing_snapshot();
        let sleeping = sleeping_account_ids_for_providers(
            &snapshot,
            &["officeace"],
            &HashSet::new(),
            t_check,
        );
        assert_eq!(sleeping.len(), 1);
        let awake_id = real_ids
            .iter()
            .find(|id| !sleeping.contains(id.as_str()))
            .unwrap()
            .clone();

        // 使用当前北京时刻构造跨当前小时的确定性睡眠窗，直接打通 try_select_fast & rotate 两条完整热路径
        let now_real = logging::now_ms();
        let cur_bj_hour =
            ((now_real.saturating_add(BEIJING_OFFSET_MS)).rem_euclid(DAY_MS) / 3_600_000) as u32;
        let active_win_start = (cur_bj_hour + 23) % 24;
        db.with(|conn| {
            let val = format!(
                r#"{{"enabled":true,"providers":{{"officeace":{{"enabled":true,"sleepHours":8,"windowStartBjHour":{active_win_start},"windowSpanHours":8,"minActiveAccounts":1}}}}}}"#
            );
            conn.execute(
                "INSERT OR REPLACE INTO kv(key, value) VALUES (?1, ?2)",
                rusqlite::params![KEY_ACCOUNT_SLEEP_SHIFT, val],
            )
            .unwrap();
        });
        *kv_cache().lock().unwrap_or_else(|e| e.into_inner()) = KvCache::default();

        let sleeping_now = sleeping_account_ids_for_providers(
            &snapshot,
            &["officeace"],
            &HashSet::new(),
            now_real,
        );
        assert_eq!(sleeping_now.len(), 1);
        let awake_now = real_ids
            .iter()
            .find(|id| !sleeping_now.contains(id.as_str()))
            .unwrap()
            .clone();

        for idx in 0..4 {
            let sess = format!("sess-sleep-{idx}");
            let (fast, lease) = scheduler_bridge::try_select_fast(
                &service,
                &["officeace"],
                &keys,
                &[],
                None,
                &sess,
                &routing_cfg,
            )
            .unwrap()
            .expect("fast path should pick awake account");
            assert_eq!(fast.account_id.as_deref(), Some(awake_now.as_str()));
            drop(lease);

            let legacy = rotate::select_target_account_sync(
                &service,
                &["officeace"],
                &keys,
                &[],
                None,
                &sess,
                &routing_cfg,
            )
            .expect("rotate path should pick awake account");
            assert_eq!(legacy.account_id.as_deref(), Some(awake_now.as_str()));
        }

        // 同时验证 pick_account_by_priority 也会避开睡眠账号
        let accts: Vec<Value> = real_ids
            .iter()
            .filter_map(|id| snapshot.by_id.get(id).map(|arc| (**arc).clone()))
            .collect();
        let slp_keys = sleeping_attempt_keys(&accts, &HashSet::new(), now_real);
        assert_eq!(slp_keys.len(), 1);
        assert!(!slp_keys.contains(&awake_now));
        let picked = routing::pick_account_by_priority(&accts, &keys, &HashMap::new(), &[], now_real)
            .expect("should pick awake account");
        assert_eq!(picked["id"].as_str(), Some(awake_now.as_str()));
    }

    #[test]
    fn log_throttle_ignores_small_backward_clock_skew() {
        let t0 = 1_764_600_000_000_i64;
        assert!(should_emit_throttled_log(None, t0));
        assert!(!should_emit_throttled_log(Some(t0), t0 - 50));
        assert!(!should_emit_throttled_log(Some(t0), t0 + 50));
        assert!(should_emit_throttled_log(Some(t0), t0 + LOG_THROTTLE_MS));
        assert!(should_emit_throttled_log(Some(t0), t0 - LOG_THROTTLE_MS));
    }

    #[test]
    fn sleep_shift_defaults_to_soft_drain_for_sticky_and_respects_hard_cut() {
        let _vis = crate::server::core::account_store::store_view::TestVisibleProvidersGuard::allow(&[
            "officeace",
        ]);
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("sleep-soft.db")).unwrap();
        let store = AccountStore::with_db(Some(db.clone()));
        let mut real_ids = Vec::new();
        for (hint, prio) in [("oa-slp-1", 10), ("oa-slp-2", 20)] {
            let added = store
                .plugin_upsert_account(
                    hint,
                    "officeace",
                    hint,
                    &json!({ "uid": hint, "accessToken": format!("at-{hint}") }),
                    &json!({ "nickname": hint }),
                    false,
                )
                .unwrap();
            let id = added["id"].as_str().unwrap().to_string();
            store
                .update_account(&id, &json!({ "priority": prio, "enabled": true }))
                .unwrap();
            real_ids.push(id);
        }

        let _guard = TestSleepGuard::with_db(Some(db.clone()));
        let now_real = logging::now_ms();
        let cur_bj_hour =
            ((now_real.saturating_add(BEIJING_OFFSET_MS)).rem_euclid(DAY_MS) / 3_600_000) as u32;
        let active_win_start = (cur_bj_hour + 23) % 24;

        db.with(|conn| {
            let val = format!(
                r#"{{"enabled":true,"providers":{{"officeace":{{"enabled":true,"sleepHours":8,"windowStartBjHour":{active_win_start},"windowSpanHours":8,"minActiveAccounts":1}}}}}}"#
            );
            conn.execute(
                "INSERT OR REPLACE INTO kv(key, value) VALUES (?1, ?2)",
                rusqlite::params![KEY_ACCOUNT_SLEEP_SHIFT, val],
            )
            .unwrap();
        });
        *kv_cache().lock().unwrap_or_else(|e| e.into_inner()) = KvCache::default();

        let service = UpstreamService::new(store.clone(), AuthService::for_store(store));
        let keys = routing::CooldownKeys::new("glm-5.3");
        let mut routing_cfg =
            RequestRouting::capture_request("glm-5.3", &service.store, &json!({}), None, true)
                .unwrap();
        routing_cfg.settings.sticky = crate::server::config::StickyMode::Session;
        routing_cfg.settings.strategy = crate::server::config::RouteStrategy::Order;

        let snapshot = service.store.routing_snapshot();
        let (hard_slp, soft_slp) =
            partition_account_ids_for_providers(&snapshot, &["officeace"], &HashSet::new(), now_real);
        assert!(hard_slp.is_empty(), "default hardCut=false must not put sleeping accounts in hard set");
        assert_eq!(soft_slp.len(), 1);
        let sleeping_id = soft_slp.iter().next().unwrap().clone();
        let awake_id = real_ids
            .iter()
            .find(|id| *id != &sleeping_id)
            .unwrap()
            .clone();

        // Bind sess-slp onto the sleeping account BEFORE it drifts into sleep
        service.scheduler.ensure_synced(&service.store, now_real);
        service.scheduler.inner.record_feedback(llm_pool_scheduler::AttemptFeedback {
            node_id: sleeping_id.clone(),
            model: "glm-5.3".into(),
            sticky_key: "sess-slp".into(),
            sticky_ttl_ms: 3_600_000,
            kind: llm_pool_scheduler::AttemptFeedbackKind::Success {
                ttft_ms: Some(100),
                total_ms: 200,
                prompt_tokens: 1,
                completion_tokens: 1,
                cached_tokens: 0,
                credit_used: None,
            },
            now_ms: now_real,
        });
        service.route.sticky_bind(
            "sess-slp",
            "glm-5.3",
            &sleeping_id,
            "header",
            now_real,
            3_600_000,
            service.route.sticky_generation(),
        );

        // Existing sticky keeps sleeping_id; new session picks awake_id (fast + legacy)
        let (fast_sticky, l_s) = scheduler_bridge::try_select_fast(
            &service,
            &["officeace"],
            &keys,
            &[],
            None,
            "sess-slp",
            &routing_cfg,
        )
        .unwrap()
        .expect("sticky keeps sleeping account");
        assert_eq!(fast_sticky.account_id.as_deref(), Some(sleeping_id.as_str()));
        drop(l_s);

        let legacy_sticky = rotate::select_target_account_sync(
            &service,
            &["officeace"],
            &keys,
            &[],
            None,
            "sess-slp",
            &routing_cfg,
        )
        .expect("legacy sticky keeps sleeping account");
        assert_eq!(legacy_sticky.account_id.as_deref(), Some(sleeping_id.as_str()));

        let (fast_new, l_n) = scheduler_bridge::try_select_fast(
            &service,
            &["officeace"],
            &keys,
            &[],
            None,
            "sess-brand-new",
            &routing_cfg,
        )
        .unwrap()
        .expect("new session picks awake");
        assert_eq!(fast_new.account_id.as_deref(), Some(awake_id.as_str()));
        drop(l_n);

        // Enable hardCut: true -> moves sleeping account to hard set -> sticky cleanly migrates to awake_id
        db.with(|conn| {
            let val = format!(
                r#"{{"enabled":true,"providers":{{"officeace":{{"enabled":true,"hardCut":true,"sleepHours":8,"windowStartBjHour":{active_win_start},"windowSpanHours":8,"minActiveAccounts":1}}}}}}"#
            );
            conn.execute(
                "INSERT OR REPLACE INTO kv(key, value) VALUES (?1, ?2)",
                rusqlite::params![KEY_ACCOUNT_SLEEP_SHIFT, val],
            )
            .unwrap();
        });
        *kv_cache().lock().unwrap_or_else(|e| e.into_inner()) = KvCache::default();

        let (hard2, soft2) =
            partition_account_ids_for_providers(&snapshot, &["officeace"], &HashSet::new(), now_real);
        assert!(hard2.contains(&sleeping_id));
        assert!(soft2.is_empty());

        let (fast_hard, l_h) = scheduler_bridge::try_select_fast(
            &service,
            &["officeace"],
            &keys,
            &[],
            None,
            "sess-slp",
            &routing_cfg,
        )
        .unwrap()
        .expect("hardCut migrates sticky");
        assert_eq!(fast_hard.account_id.as_deref(), Some(awake_id.as_str()));
        drop(l_h);
    }
}
