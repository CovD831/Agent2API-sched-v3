//! 果办（`officeace`）滚动窗口占比调节器（U2）。
//!
//! ── 职责与硬约束 ─────────────────────────────────────────────
//! 1. 按请求模型维护最近 W 分钟（默认 15 分钟，可配）内**真实发出请求的首选选路
//!    provider 份额**（仅在 `account_admission::select` 确定首选且成功绑定账号后记入；
//!    被拒 503、未拿到账号的失败请求以及 429 顺延重试永不污染分母）。
//! 2. 当 `officeace` 在该模型的滚动窗口占比 `>= target` 时，**无条件**在选路前把
//!    `officeace` 从候选提供商移除，直到窗口推进使其占比重新低于 `target`。
//! 3. **绝不回退 / 无安全阀**：即便去掉 `officeace` 后没有备选或备选全不可用，也不放行
//!    `officeace`，显式返回 503（`officeace_share_capped`）。
//! 4. 完全受 `kv` 表键 `officeaceShareTarget`（5 秒短 TTL 热读，已登记保留键）门控，
//!    **默认关闭**；未配置 / `enabled: false` / 目标 `>= 100` 时与现行选路逐字节一致。

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex, OnceLock};

use serde_json::Value;

use crate::server::db::Db;
use crate::server::errors::GatewayError;
use crate::server::logging;

/// `kv` 表键名（已登记进 `db::schema::RESERVED_KV_KEYS`，防配置写回误删）。
pub const KEY_OFFICEACE_SHARE_TARGET: &str = "officeaceShareTarget";
/// 受控目标提供商。
pub const OFFICEACE_PROVIDER: &str = "officeace";

const DEFAULT_WINDOW_MS: i64 = 15 * 60_000;
const MIN_WINDOW_MS: i64 = 10_000;
const MAX_WINDOW_MS: i64 = 24 * 3_600_000;
const KV_REFRESH_INTERVAL_MS: i64 = 5_000;
const BLOCK_LOG_THROTTLE_MS: i64 = 10_000;
const DECISION_LOG_THROTTLE_MS: i64 = 30_000;

/// 解析后的果办滚动占比目标配置。
#[derive(Clone, Debug, PartialEq)]
pub struct ShareTargetConfig {
    enabled: bool,
    window_ms: i64,
    default_target: Option<f64>,
    models: HashMap<String, f64>,
    /// true = 占比达标后“止新不断老”：已有 `officeace` Sticky 会话仍继续完成以保住 Prompt Cache，新会话严格剥离 `officeace`。
    preserve_sticky: bool,
}

impl Default for ShareTargetConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            window_ms: DEFAULT_WINDOW_MS,
            default_target: None,
            models: HashMap::new(),
            preserve_sticky: false,
        }
    }
}

impl ShareTargetConfig {
    /// 从 `kv.value` 原始 JSON 文本解析配置。
    ///
    /// 支持结构化配置：
    /// `{"enabled":true,"windowMinutes":15,"default":90,"models":{"deepseek-v4.1-flash":90,"glm-5.3":85}}`
    /// 以及扁平简写：
    /// `{"default":90,"deepseek-v4.1-flash":90,"*":85}`
    /// 缺失 / `null` / 非法文本 / `enabled:false` 一律安全关闭。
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
        let Some(map) = value.as_object() else {
            return Self::default();
        };
        let explicit_enabled = map.get("enabled").and_then(Value::as_bool);
        let preserve_sticky = map
            .get("preserveSticky")
            .or_else(|| map.get("softDrain"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let window_ms = parse_window_ms(map);
        let mut default_target: Option<f64> = None;
        let mut models: HashMap<String, f64> = HashMap::new();

        for (raw_key, raw_val) in map {
            match raw_key.as_str() {
                "enabled" | "windowMinutes" | "windowSeconds" | "models" | "preserveSticky"
                | "softDrain" => continue,
                "default" | "*" => {
                    if let Some(pct) = parse_target_pct(raw_val) {
                        default_target = Some(pct);
                    }
                }
                _ => {
                    let key = raw_key.trim().to_ascii_lowercase();
                    if !key.is_empty() {
                        if let Some(pct) = parse_target_pct(raw_val) {
                            models.insert(key, pct);
                        }
                    }
                }
            }
        }

        if let Some(models_map) = map.get("models").and_then(Value::as_object) {
            for (raw_key, raw_val) in models_map {
                let key = raw_key.trim().to_ascii_lowercase();
                if key.is_empty() {
                    continue;
                }
                if key == "default" || key == "*" {
                    if let Some(pct) = parse_target_pct(raw_val) {
                        default_target = Some(pct);
                    }
                } else if let Some(pct) = parse_target_pct(raw_val) {
                    models.insert(key, pct);
                }
            }
        }

        let enabled = explicit_enabled.unwrap_or(default_target.is_some() || !models.is_empty());
        Self {
            enabled,
            window_ms,
            default_target,
            models,
            preserve_sticky,
        }
    }

    pub fn preserves_sticky(&self) -> bool {
        self.preserve_sticky
    }

    /// 返回指定模型当前的 `officeace` 占比上限（`0.0..100.0`）；`None` 表示该模型不受限或未启用。
    ///
    /// - `0.0`：硬阻断 `0%`；
    /// - `>= 100.0`：等同放开（返回 `None`），支持在 `default: 90` 下为个别模型覆写 `100` 解限。
    pub fn target_for(&self, model: &str) -> Option<f64> {
        if !self.enabled {
            return None;
        }
        let key = model.trim().to_ascii_lowercase();
        if key.is_empty() {
            return None;
        }
        self.models
            .get(&key)
            .copied()
            .or(self.default_target)
            .filter(|&pct| pct < 100.0)
    }

    #[allow(dead_code)]
    pub fn is_active(&self) -> bool {
        self.enabled
            && (self.default_target.is_some_and(|t| t < 100.0)
                || self.models.values().any(|&t| t < 100.0))
    }

    pub fn window_ms(&self) -> i64 {
        self.window_ms
    }
}

fn parse_window_ms(map: &serde_json::Map<String, Value>) -> i64 {
    if let Some(secs) = map.get("windowSeconds").and_then(parse_positive_f64) {
        let ms = (secs * 1000.0).round() as i64;
        return ms.clamp(MIN_WINDOW_MS, MAX_WINDOW_MS);
    }
    if let Some(mins) = map.get("windowMinutes").and_then(parse_positive_f64) {
        let ms = (mins * 60_000.0).round() as i64;
        return ms.clamp(MIN_WINDOW_MS, MAX_WINDOW_MS);
    }
    DEFAULT_WINDOW_MS
}

fn parse_positive_f64(value: &Value) -> Option<f64> {
    let parsed = match value {
        Value::Number(num) => num.as_f64(),
        Value::String(text) => text.trim().parse::<f64>().ok(),
        _ => None,
    };
    parsed.filter(|v| v.is_finite() && *v > 0.0)
}

fn parse_target_pct(value: &Value) -> Option<f64> {
    let parsed = match value {
        Value::Number(num) => num.as_f64(),
        Value::String(text) => text.trim().parse::<f64>().ok(),
        _ => None,
    };
    parsed.filter(|v| v.is_finite() && *v >= 0.0)
}

/// 某一时刻滚动窗口内的严格一致快照（用于判决与日志同一口径渲染）。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShareSnapshot {
    pub total: usize,
    pub officeace: usize,
    pub by_provider: BTreeMap<String, usize>,
    pub window_ms: i64,
}

impl ShareSnapshot {
    pub fn officeace_share_pct(&self) -> f64 {
        if self.total == 0 {
            0.0
        } else {
            (self.officeace as f64) * 100.0 / (self.total as f64)
        }
    }

    /// 判断当前 `officeace` 占比是否达到或超过目标百分比。
    ///
    /// - `target <= 0`：`0%` 硬封顶，连冷启动（`total == 0`）也阻断；
    /// - `total == 0` 且 `target > 0`：冷启动放行；
    /// - 用 `officeace * 100 >= target * total` 消除浮点除法边界误差（如 `9/10 >= 90%`、`3/4 >= 75%`）。
    pub fn exceeds_target(&self, target_pct: f64) -> bool {
        if target_pct <= 0.0 {
            return true;
        }
        if self.total == 0 {
            return false;
        }
        (self.officeace as f64) * 100.0 >= target_pct * (self.total as f64)
    }
}

#[derive(Debug, Default)]
struct ModelWindow {
    events: VecDeque<(i64, Arc<str>)>,
    counts: HashMap<Arc<str>, usize>,
    last_block_log: Option<(i64, u64)>,
    last_decision_log: Option<(i64, u64)>,
}

impl ModelWindow {
    fn evict_before(&mut self, now_ms: i64, window_ms: i64) {
        let keep_ms = window_ms.clamp(MIN_WINDOW_MS, MAX_WINDOW_MS);
        while let Some(&(ts, _)) = self.events.front() {
            if now_ms >= ts && now_ms.saturating_sub(ts) >= keep_ms {
                if let Some((_, prov)) = self.events.pop_front() {
                    if let Some(cnt) = self.counts.get_mut(&prov) {
                        if *cnt > 1 {
                            *cnt -= 1;
                        } else {
                            self.counts.remove(&prov);
                        }
                    }
                }
            } else {
                break;
            }
        }
    }

    fn push(&mut self, prov: Arc<str>, now_ms: i64, retention_ms: i64) {
        self.evict_before(now_ms, retention_ms);
        self.events.push_back((now_ms, Arc::clone(&prov)));
        *self.counts.entry(prov).or_insert(0) += 1;
    }

    fn snapshot(&mut self, now_ms: i64, window_ms: i64) -> ShareSnapshot {
        self.evict_before(now_ms, window_ms);
        let mut by_provider = BTreeMap::new();
        let mut total = 0usize;
        let mut officeace = 0usize;
        for (prov, &count) in &self.counts {
            if count == 0 {
                continue;
            }
            total = total.saturating_add(count);
            if prov.as_ref() == OFFICEACE_PROVIDER {
                officeace = officeace.saturating_add(count);
            }
            by_provider.insert(prov.as_ref().to_string(), count);
        }
        ShareSnapshot {
            total,
            officeace,
            by_provider,
            window_ms,
        }
    }
}

/// 日志记录粒度：`All` = 放行/阻断都按限频记；`BlockOnly` = 仅阻断时按限频记。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogMode {
    All,
    BlockOnly,
}

/// 纯逻辑滚动占比调节状态机（O(1) 均摊滑窗）。
#[derive(Debug, Default)]
pub struct ShareRegulator {
    models: HashMap<String, ModelWindow>,
    providers: HashMap<String, Arc<str>>,
}

impl ShareRegulator {
    pub fn new() -> Self {
        Self::default()
    }

    fn intern_provider(&mut self, provider_lower: &str) -> Arc<str> {
        if let Some(existing) = self.providers.get(provider_lower) {
            return Arc::clone(existing);
        }
        let arc: Arc<str> = Arc::from(provider_lower);
        self.providers
            .insert(provider_lower.to_string(), Arc::clone(&arc));
        arc
    }

    pub fn record_primary_pick(
        &mut self,
        model: &str,
        provider: &str,
        now_ms: i64,
        retention_ms: i64,
    ) {
        let model_key = model.trim().to_ascii_lowercase();
        let prov_lower = provider.trim().to_ascii_lowercase();
        if model_key.is_empty() || prov_lower.is_empty() {
            return;
        }
        let prov_arc = self.intern_provider(&prov_lower);
        let window = self.models.entry(model_key).or_default();
        window.push(prov_arc, now_ms, retention_ms);
    }

    #[cfg(test)]
    pub fn snapshot(&mut self, model: &str, now_ms: i64, window_ms: i64) -> ShareSnapshot {
        let model_key = model.trim().to_ascii_lowercase();
        if model_key.is_empty() {
            return ShareSnapshot {
                window_ms,
                ..ShareSnapshot::default()
            };
        }
        let Some(window) = self.models.get_mut(&model_key) else {
            return ShareSnapshot {
                window_ms,
                ..ShareSnapshot::default()
            };
        };
        window.snapshot(now_ms, window_ms)
    }

    /// 同锁下完成窗口推进、超限判决与限频日志格式化，保证日志数字与真实窗口严格一致。
    pub fn evaluate_and_prepare_log(
        &mut self,
        cfg: &ShareTargetConfig,
        model: &str,
        candidates: &[&str],
        log_mode: LogMode,
        now_ms: i64,
    ) -> (bool, ShareSnapshot, Option<String>) {
        let Some(target_pct) = cfg.target_for(model) else {
            return (false, ShareSnapshot::default(), None);
        };
        let model_key = model.trim().to_ascii_lowercase();
        let window = self.models.entry(model_key.clone()).or_default();
        let snapshot = window.snapshot(now_ms, cfg.window_ms());
        let should_block = snapshot.exceeds_target(target_pct);

        let should_emit = match log_mode {
            LogMode::All => true,
            LogMode::BlockOnly => should_block,
        };
        if !should_emit {
            return (should_block, snapshot, None);
        }

        let remaining_storage: Vec<&str>;
        let (slot, throttle_ms, action, rem_list): (&mut Option<(i64, u64)>, i64, &str, &[&str]) =
            if should_block {
                remaining_storage = candidates
                    .iter()
                    .copied()
                    .filter(|p| !p.eq_ignore_ascii_case(OFFICEACE_PROVIDER))
                    .collect();
                (
                    &mut window.last_block_log,
                    BLOCK_LOG_THROTTLE_MS,
                    "block_officeace",
                    &remaining_storage,
                )
            } else {
                (
                    &mut window.last_decision_log,
                    DECISION_LOG_THROTTLE_MS,
                    "allow_officeace",
                    candidates,
                )
            };

        let log_line = match slot {
            Some((last_ts, suppressed))
                if now_ms >= *last_ts && now_ms.saturating_sub(*last_ts) < throttle_ms =>
            {
                *suppressed = suppressed.saturating_add(1);
                None
            }
            entry => {
                let suppressed = entry.as_ref().map(|(_, s)| *s).unwrap_or(0);
                *entry = Some((now_ms, 0));
                Some(format_share_log(
                    &model_key,
                    &snapshot,
                    target_pct,
                    rem_list,
                    action,
                    suppressed,
                ))
            }
        };

        (should_block, snapshot, log_line)
    }
}

fn format_share_log(
    model_key: &str,
    snapshot: &ShareSnapshot,
    target_pct: f64,
    remaining_after_block: &[&str],
    action: &str,
    suppressed: u64,
) -> String {
    let mut providers: Vec<(&String, &usize)> = snapshot.by_provider.iter().collect();
    providers.sort_by(|a, b| b.1.cmp(a.1).then_with(|| a.0.cmp(b.0)));
    let breakdown = if providers.is_empty() {
        "none".to_string()
    } else {
        providers
            .into_iter()
            .take(5)
            .map(|(p, c)| format!("{p}:{c}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let remaining = if remaining_after_block.is_empty() {
        "none".to_string()
    } else {
        remaining_after_block.join(", ")
    };
    let window_min = (snapshot.window_ms as f64) / 60_000.0;
    let share_pct = snapshot.officeace_share_pct();
    format!(
        "model={model_key} windowMin={window_min:.1} officeace={} total={} sharePct={share_pct:.2}% targetPct={target_pct:.1}% breakdown=[{breakdown}] remaining=[{remaining}] action={action} suppressed={suppressed}",
        snapshot.officeace, snapshot.total
    )
}

#[derive(Debug)]
struct KvCache {
    loaded_at_ms: i64,
    cfg: ShareTargetConfig,
}

impl Default for KvCache {
    fn default() -> Self {
        Self {
            loaded_at_ms: i64::MIN,
            cfg: ShareTargetConfig::default(),
        }
    }
}

static DB_SLOT: OnceLock<Mutex<Option<Db>>> = OnceLock::new();
static KV_CACHE: OnceLock<Mutex<KvCache>> = OnceLock::new();
static REGULATOR: OnceLock<Mutex<ShareRegulator>> = OnceLock::new();

#[cfg(test)]
static TEST_OVERRIDE: OnceLock<Mutex<Option<ShareTargetConfig>>> = OnceLock::new();

fn db_slot() -> &'static Mutex<Option<Db>> {
    DB_SLOT.get_or_init(|| Mutex::new(None))
}

fn kv_cache() -> &'static Mutex<KvCache> {
    KV_CACHE.get_or_init(|| Mutex::new(KvCache::default()))
}

fn regulator() -> &'static Mutex<ShareRegulator> {
    REGULATOR.get_or_init(|| Mutex::new(ShareRegulator::new()))
}

fn current_db() -> Option<Db> {
    db_slot()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
}

/// 绑定数据库句柄（在 `ServerState::bootstrap` 调用），并清空缓存以便立即生效。
pub fn install(db: Option<Db>) {
    *db_slot().lock().unwrap_or_else(|e| e.into_inner()) = db;
    *kv_cache().lock().unwrap_or_else(|e| e.into_inner()) = KvCache::default();
    *regulator().lock().unwrap_or_else(|e| e.into_inner()) = ShareRegulator::new();
}

fn query_kv_config_from_db(db: &Db) -> Option<ShareTargetConfig> {
    db.with_read(|conn| -> rusqlite::Result<Option<String>> {
        use rusqlite::OptionalExtension;
        conn.query_row(
            "SELECT value FROM kv WHERE key = ?1 LIMIT 1",
            rusqlite::params![KEY_OFFICEACE_SHARE_TARGET],
            |row| row.get(0),
        )
        .optional()
    })
    .and_then(Result::ok)
    .map(|raw| ShareTargetConfig::parse_kv_value(raw.as_deref()))
}

/// 读取当前生效配置（5 秒短 TTL 热读 `kv` 表，默认关闭）。
pub fn current_config(now_ms: i64) -> ShareTargetConfig {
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
        return ShareTargetConfig::default();
    };
    let fetched = query_kv_config_from_db(&db).unwrap_or_default();
    let mut cache = kv_cache().lock().unwrap_or_else(|e| e.into_inner());
    cache.loaded_at_ms = now_ms;
    cache.cfg = fetched.clone();
    fetched
}

/// 在 `account_admission::select` 成功拿到真实首发选路账号时记账（失败/503/429 顺延绝不调用）。
pub fn record_primary_pick(model: &str, provider: &str, now_ms: i64) {
    if model.trim().is_empty() || provider.trim().is_empty() {
        return;
    }
    let cfg = current_config(now_ms);
    let retention_ms = if cfg.enabled {
        cfg.window_ms()
    } else {
        DEFAULT_WINDOW_MS
    };
    let mut guard = regulator().lock().unwrap_or_else(|e| e.into_inner());
    guard.record_primary_pick(model, provider, now_ms, retention_ms);
}

/// `officeace` 占比超限且无可用备选渠道时返回的显式 503（零回退）。
pub fn share_capped_error(model: &str) -> GatewayError {
    GatewayError::with_status(
        503,
        format!(
            "模型 {model} 当前果办（officeace）滚动占比已达设定上限且无可用备选渠道；已强制阻断果办，未回退放行"
        ),
    )
    .with_code("officeace_share_capped")
}

/// 在 `provider_loop::forward_with_providers` 对提供商候选链执行果办占比闸门（支持 Sticky 止新不断老）。
pub fn filter_providers_with_sticky(
    model: &str,
    candidates: Vec<String>,
    sticky_provider: Option<&str>,
    now_ms: i64,
) -> Result<Vec<String>, GatewayError> {
    let has_officeace = candidates
        .iter()
        .any(|p| p.eq_ignore_ascii_case(OFFICEACE_PROVIDER));
    if !has_officeace {
        return Ok(candidates);
    }
    let cfg = current_config(now_ms);
    if cfg.target_for(model).is_none() {
        return Ok(candidates);
    }

    let all_strs: Vec<&str> = candidates.iter().map(String::as_str).collect();
    let (should_block, log_line) = {
        let mut guard = regulator().lock().unwrap_or_else(|e| e.into_inner());
        let (blocked, _snap, line) =
            guard.evaluate_and_prepare_log(&cfg, model, &all_strs, LogMode::All, now_ms);
        (blocked, line)
    };

    if let Some(line) = log_line {
        logging::log("[OfficeAceShare]", &line);
    }

    if !should_block {
        return Ok(candidates);
    }

    if cfg.preserves_sticky()
        && sticky_provider.is_some_and(|p| p.eq_ignore_ascii_case(OFFICEACE_PROVIDER))
    {
        return Ok(candidates);
    }

    let filtered: Vec<String> = candidates
        .into_iter()
        .filter(|p| !p.eq_ignore_ascii_case(OFFICEACE_PROVIDER))
        .collect();
    if filtered.is_empty() {
        return Err(share_capped_error(model));
    }
    Ok(filtered)
}

/// 在 `provider_loop::forward_with_providers` 对提供商候选链无条件执行果办占比闸门。
///
/// 当果办达到目标且被移除后若无任何剩余提供商，直接返回 `503 officeace_share_capped`（绝不放行）。
pub fn filter_providers(
    model: &str,
    candidates: Vec<String>,
    now_ms: i64,
) -> Result<Vec<String>, GatewayError> {
    filter_providers_with_sticky(model, candidates, None, now_ms)
}

/// 选路内层（`scheduler_bridge` / `rotate`）纵深防御过滤（支持 `preserveSticky` 止新不断老）：
/// 返回 `(剩余提供商列表, share_blocked_officeace, officeace_sticky_only)`。
pub fn filter_active_providers_with_sticky<'a>(
    model: &str,
    providers: Vec<&'a str>,
    sticky_provider: Option<&str>,
    now_ms: i64,
) -> (Vec<&'a str>, bool, bool) {
    let has_officeace = providers
        .iter()
        .any(|p| p.eq_ignore_ascii_case(OFFICEACE_PROVIDER));
    if !has_officeace {
        return (providers, false, false);
    }
    let cfg = current_config(now_ms);
    if cfg.target_for(model).is_none() {
        return (providers, false, false);
    }

    let (should_block, log_line) = {
        let mut guard = regulator().lock().unwrap_or_else(|e| e.into_inner());
        let (blocked, _snap, line) =
            guard.evaluate_and_prepare_log(&cfg, model, &providers, LogMode::BlockOnly, now_ms);
        (blocked, line)
    };

    if let Some(line) = log_line {
        logging::log("[OfficeAceShare]", &line);
    }

    if !should_block {
        return (providers, false, false);
    }

    if cfg.preserves_sticky()
        && sticky_provider.is_some_and(|p| p.eq_ignore_ascii_case(OFFICEACE_PROVIDER))
    {
        return (providers, true, true);
    }

    let remaining: Vec<&'a str> = providers
        .into_iter()
        .filter(|p| !p.eq_ignore_ascii_case(OFFICEACE_PROVIDER))
        .collect();
    (remaining, true, false)
}

/// 选路内层（`scheduler_bridge` / `rotate`）纵深防御过滤：仅在 `officeace` 仍在列表中且超限时剔除。
pub fn filter_active_providers<'a>(
    model: &str,
    providers: Vec<&'a str>,
    now_ms: i64,
) -> (Vec<&'a str>, bool) {
    let (remaining, blocked, _) = filter_active_providers_with_sticky(model, providers, None, now_ms);
    (remaining, blocked)
}

#[cfg(test)]
pub(crate) fn test_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
pub(crate) struct TestShareGuard {
    _lock: std::sync::MutexGuard<'static, ()>,
}

#[cfg(test)]
impl TestShareGuard {
    pub(crate) fn new(cfg: Option<ShareTargetConfig>) -> Self {
        let lock = test_lock();
        *db_slot().lock().unwrap_or_else(|e| e.into_inner()) = None;
        *TEST_OVERRIDE
            .get_or_init(|| Mutex::new(None))
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = cfg;
        *kv_cache().lock().unwrap_or_else(|e| e.into_inner()) = KvCache::default();
        *regulator().lock().unwrap_or_else(|e| e.into_inner()) = ShareRegulator::new();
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

    pub(crate) fn set_override(&self, cfg: Option<ShareTargetConfig>) {
        *TEST_OVERRIDE
            .get_or_init(|| Mutex::new(None))
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = cfg;
    }

    pub(crate) fn snapshot(&self, model: &str, now_ms: i64, window_ms: i64) -> ShareSnapshot {
        regulator()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .snapshot(model, now_ms, window_ms)
    }
}

#[cfg(test)]
impl Drop for TestShareGuard {
    fn drop(&mut self) {
        *TEST_OVERRIDE
            .get_or_init(|| Mutex::new(None))
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
        *db_slot().lock().unwrap_or_else(|e| e.into_inner()) = None;
        *kv_cache().lock().unwrap_or_else(|e| e.into_inner()) = KvCache::default();
        *regulator().lock().unwrap_or_else(|e| e.into_inner()) = ShareRegulator::new();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::core::account_store::store_view::TestVisibleProvidersGuard;
    use crate::server::core::account_store::AccountStore;
    use crate::server::core::auth::AuthService;
    use crate::server::core::routing;
    use crate::server::core::upstream::connections::ConnectionGuard;
    use crate::server::core::upstream::route_context::RequestRouting;
    use crate::server::core::upstream::usage::RequestTelemetry;
    use crate::server::core::upstream::{account_admission, rotate, scheduler_bridge, UpstreamService};
    use crate::server::db::schema;
    use serde_json::json;

    #[test]
    fn parse_kv_supports_structured_flat_zero_100_disabled_and_overrides() {
        assert!(!ShareTargetConfig::parse_kv_value(None).is_active());
        assert!(!ShareTargetConfig::parse_kv_value(Some("null")).is_active());
        assert!(!ShareTargetConfig::parse_kv_value(Some("")).is_active());
        assert!(!ShareTargetConfig::parse_kv_value(Some("not-json")).is_active());

        let disabled = ShareTargetConfig::parse_kv_value(Some(
            r#"{"enabled":false,"windowMinutes":15,"default":90,"models":{"glm-5.3":80}}"#,
        ));
        assert!(!disabled.is_active());
        assert_eq!(disabled.target_for("glm-5.3"), None);

        let structured = ShareTargetConfig::parse_kv_value(Some(
            r#"{"enabled":true,"windowMinutes":15,"default":90,"models":{"DeepSeek-V4.1-Flash":90,"glm-5.3":85,"kimi-k3":100,"free-only":0}}"#,
        ));
        assert!(structured.is_active());
        assert_eq!(structured.window_ms(), 15 * 60_000);
        assert_eq!(structured.target_for("deepseek-v4.1-flash"), Some(90.0));
        assert_eq!(structured.target_for("glm-5.3"), Some(85.0));
        assert_eq!(structured.target_for("kimi-k3"), None, "100 must override default:90 to unrestricted");
        assert_eq!(structured.target_for("free-only"), Some(0.0), "0 must enforce 0% hard block");
        assert_eq!(structured.target_for("glm-5.3-flash"), Some(90.0));

        let flat = ShareTargetConfig::parse_kv_value(Some(
            r#"{"windowSeconds":60,"*":"80","glm-5.3":"75"}"#,
        ));
        assert!(flat.is_active());
        assert_eq!(flat.window_ms(), 60_000);
        assert_eq!(flat.target_for("other-model"), Some(80.0));
        assert_eq!(flat.target_for("glm-5.3"), Some(75.0));

        // 0% 阻断连冷启动也挡，100+ 不阻断
        let empty = ShareSnapshot::default();
        assert!(empty.exceeds_target(0.0));
        assert!(!empty.exceeds_target(90.0));
    }

    fn setup_store(accounts: &[(&str, &str, i64, bool)]) -> (tempfile::TempDir, UpstreamService) {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("u2.db")).unwrap();
        let store = AccountStore::with_db(Some(db));
        for &(id_hint, provider, priority, enabled) in accounts {
            let added = store
                .plugin_upsert_account(
                    id_hint,
                    provider,
                    id_hint,
                    &json!({ "uid": id_hint, "accessToken": format!("at-{id_hint}") }),
                    &json!({ "nickname": id_hint }),
                    false,
                )
                .unwrap();
            let real_id = added["id"].as_str().unwrap().to_string();
            store
                .update_account(&real_id, &json!({ "priority": priority, "enabled": enabled }))
                .unwrap();
        }
        let service = UpstreamService::new(store.clone(), AuthService::for_store(store));
        (dir, service)
    }

    fn test_routing(service: &UpstreamService, model: &str) -> RequestRouting {
        let mut cfg = RequestRouting::capture_request(model, &service.store, &json!({}), None, true).unwrap();
        cfg.settings.sticky = crate::server::config::StickyMode::Session;
        cfg.settings.strategy = crate::server::config::RouteStrategy::Order;
        cfg
    }

    #[test]
    fn u2_share_converges_across_90_to_75_stepdown_and_recovers_on_window_expiry() {
        crate::test_support::isolated(
            concat!(
                module_path!(),
                "::u2_share_converges_across_90_to_75_stepdown_and_recovers_on_window_expiry"
            ),
            || {
                let _vis = TestVisibleProvidersGuard::allow(&["officeace", "loomy"]);
                let model = "deepseek-v4.1-flash";
                let (_dir, service) = setup_store(&[
                    ("oa-1", "officeace", 10, true),
                    ("lm-1", "loomy", 20, true),
                ]);
                let keys = routing::CooldownKeys::new(model);
                let routing_cfg = test_routing(&service, model);

                // 阶段一：target=90%，连续 200 次经 account_admission::select 首选选路
                let rt = crate::test_support::runtime();
                let cfg_90 = ShareTargetConfig::parse_kv_value(Some(
                    r#"{"enabled":true,"windowMinutes":15,"models":{"deepseek-v4.1-flash":90}}"#,
                ));
                let guard = TestShareGuard::new(Some(cfg_90));
                let tel = Arc::new(RequestTelemetry::new());
                let mut oa_picks_90 = 0usize;

                rt.block_on(async {
                    for idx in 0..200 {
                        let raw = filter_providers(
                            model,
                            vec!["officeace".into(), "loomy".into()],
                            logging::now_ms(),
                        )
                        .expect("loomy available");
                        let refs: Vec<&str> = raw.iter().map(String::as_str).collect();
                        let mut conn = ConnectionGuard::new(service.connections().clone());
                        let target = account_admission::select(
                            &service,
                            &refs,
                            &keys,
                            &[],
                            None,
                            &format!("sess-90-{idx}"),
                            &routing_cfg,
                            &mut conn,
                            &tel,
                        )
                        .await
                        .expect("should pick officeace or loomy");
                        assert!(target.account_id.is_some(), "must pick a real decrypted account");
                        if target.provider == "officeace" {
                            oa_picks_90 += 1;
                        }
                    }
                });
                assert!(
                    oa_picks_90 <= 180 && oa_picks_90 >= 170,
                    "expected ~90% officeace share over 200 requests, got {oa_picks_90}/200"
                );
                let snap90 = guard.snapshot(model, logging::now_ms() + 1000, 15 * 60_000);
                assert_eq!(snap90.total, 200);
                assert_eq!(snap90.officeace, oa_picks_90);

                // 阶段二：热降档到 75%，再发 200 次，窗口收敛到 <=75%
                let cfg_75 = ShareTargetConfig::parse_kv_value(Some(
                    r#"{"enabled":true,"windowMinutes":15,"models":{"deepseek-v4.1-flash":75}}"#,
                ));
                guard.set_override(Some(cfg_75));
                let mut oa_picks_75 = 0usize;
                rt.block_on(async {
                    for idx in 0..200 {
                        let raw = filter_providers(
                            model,
                            vec!["officeace".into(), "loomy".into()],
                            logging::now_ms(),
                        )
                        .expect("loomy available");
                        let refs: Vec<&str> = raw.iter().map(String::as_str).collect();
                        let mut conn = ConnectionGuard::new(service.connections().clone());
                        let target = account_admission::select(
                            &service,
                            &refs,
                            &keys,
                            &[],
                            None,
                            &format!("sess-75-{idx}"),
                            &routing_cfg,
                            &mut conn,
                            &tel,
                        )
                        .await
                        .unwrap();
                        assert!(target.account_id.is_some(), "must pick a real decrypted account");
                        if target.provider == "officeace" {
                            oa_picks_75 += 1;
                        }
                    }
                });
                let snap75 = guard.snapshot(model, logging::now_ms() + 1000, 15 * 60_000);
                assert_eq!(snap75.total, 400);
                assert!(
                    snap75.officeace <= 300,
                    "step-down to 75% must pull rolling share down to <=300/400, got {}",
                    snap75.officeace
                );
                assert!(
                    oa_picks_75 < oa_picks_90,
                    "step-down must send fewer officeace picks ({oa_picks_75} vs {oa_picks_90})"
                );

                // 阶段三：推进时钟超过 15 分钟窗口，旧计数滑出，officeace 自动重新放行
                let future = logging::now_ms() + 15 * 60_000 + 5_000;
                let filtered_after = filter_providers(
                    model,
                    vec!["officeace".into(), "loomy".into()],
                    future,
                )
                .unwrap();
                assert_eq!(
                    filtered_after,
                    vec!["officeace".to_string(), "loomy".to_string()]
                );
            },
        );
    }

    #[test]
    fn u2_all_alternatives_unavailable_zero_officeace_picks_and_no_denominator_inflation() {
        crate::test_support::isolated(
            concat!(
                module_path!(),
                "::u2_all_alternatives_unavailable_zero_officeace_picks_and_no_denominator_inflation"
            ),
            || {
                let _vis = TestVisibleProvidersGuard::allow(&["officeace", "loomy"]);
                let model = "glm-5.3";
                let (_dir, service) = setup_store(&[
                    ("oa-1", "officeace", 10, true),
                    ("lm-1", "loomy", 20, false),
                ]);
                let keys = routing::CooldownKeys::new(model);
                let routing_cfg = test_routing(&service, model);
                let cfg = ShareTargetConfig::parse_kv_value(Some(
                    r#"{"enabled":true,"windowMinutes":15,"models":{"glm-5.3":90}}"#,
                ));
                let guard = TestShareGuard::new(Some(cfg));

                // 预热真实首发：9 次 officeace + 1 次 loomy（正好 90.0%，触发阻断）
                let t0 = logging::now_ms();
                for _ in 0..9 {
                    record_primary_pick(model, "officeace", t0);
                }
                record_primary_pick(model, "loomy", t0);

                // Case A: 候选链仅剩 officeace → 直接 503，绝不回退，窗口分母保持 10
                let err_only = filter_providers(model, vec!["officeace".into()], t0 + 10)
                    .expect_err("must block single remaining officeace with zero fallback");
                assert_eq!(err_only.status_code, 503);
                assert_eq!(err_only.code.as_deref(), Some("officeace_share_capped"));

                // Case B: 备选 loomy 全禁用 → 连续 20 次经过 fast / legacy / admission 全部失败，officeace 出现 0 次，分母仍为 10
                let rt = crate::test_support::runtime();
                let tel = Arc::new(RequestTelemetry::new());
                let mut oa_picked = 0usize;
                rt.block_on(async {
                    for idx in 0..20 {
                        let mut conn = ConnectionGuard::new(service.connections().clone());
                        match account_admission::select(
                            &service,
                            &["officeace", "loomy"],
                            &keys,
                            &[],
                            None,
                            &format!("sess-zero-fb-{idx}"),
                            &routing_cfg,
                            &mut conn,
                            &tel,
                        )
                        .await
                        {
                            Ok(target) => {
                                if target.provider == "officeace" {
                                    oa_picked += 1;
                                }
                                panic!(
                                    "must not succeed when only disabled loomy remains, got {:?}",
                                    target.provider
                                );
                            }
                            Err(e) => {
                                assert_eq!(e.status_code, 503);
                            }
                        }

                        let legacy = rotate::select_target_account_sync(
                            &service,
                            &["officeace", "loomy"],
                            &keys,
                            &[],
                            None,
                            &format!("sess-leg-{idx}"),
                            &routing_cfg,
                        );
                        assert_eq!(legacy.err().unwrap().status_code, 503);
                    }
                });
                assert_eq!(
                    oa_picked, 0,
                    "officeace must appear 0 times across 20 attempts"
                );
                let after = guard.snapshot(model, t0 + 100, 15 * 60_000);
                assert_eq!(
                    after.total, 10,
                    "failed/blocked attempts must NEVER dilute denominator"
                );
                assert_eq!(after.officeace, 9);

                // 也验证仅 officeace 时 fast_path 绝不把空 allowed_providers 传给 llm-pool-scheduler（后者空数组=放行全部！）
                let fast_only = scheduler_bridge::try_select_fast(
                    &service,
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-empty-allowed",
                    &routing_cfg,
                )
                .expect("must return explicit 503 rather than falling back or calling empty allowed_providers")
                .err()
                .unwrap();
                assert_eq!(fast_only.status_code, 503);
                assert_eq!(fast_only.code.as_deref(), Some("officeace_share_capped"));
            },
        );
    }

    #[test]
    fn u2_disabled_keeps_exact_baseline_behavior() {
        let _vis = TestVisibleProvidersGuard::allow(&["officeace", "loomy"]);
        let model = "kimi-k3";
        let (_dir, service) = setup_store(&[
            ("oa-1", "officeace", 10, true),
            ("lm-1", "loomy", 20, true),
        ]);
        let keys = routing::CooldownKeys::new(model);
        let routing_cfg = test_routing(&service, model);
        let _guard = TestShareGuard::new(Some(ShareTargetConfig::parse_kv_value(Some(
            r#"{"enabled":false,"default":10}"#,
        ))));

        let now = logging::now_ms();
        for _ in 0..20 {
            record_primary_pick(model, "officeace", now);
        }
        let raw = filter_providers(model, vec!["officeace".into(), "loomy".into()], now).unwrap();
        assert_eq!(raw, vec!["officeace".to_string(), "loomy".to_string()]);

        let (fast, lease) = scheduler_bridge::try_select_fast(
            &service,
            &["officeace", "loomy"],
            &keys,
            &[],
            None,
            "sess-disabled",
            &routing_cfg,
        )
        .unwrap()
        .unwrap();
        assert_eq!(fast.provider, "officeace");
        drop(lease);
    }

    #[test]
    fn u2_log_snapshot_consistency_and_rate_limiting() {
        let cfg = ShareTargetConfig::parse_kv_value(Some(
            r#"{"enabled":true,"windowMinutes":15,"models":{"glm-5.3-flash":75}}"#,
        ));
        let mut reg = ShareRegulator::new();
        let t0 = 1_700_000_000_000i64;
        for _ in 0..17 {
            reg.record_primary_pick("glm-5.3-flash", "officeace", t0, cfg.window_ms());
        }
        for _ in 0..3 {
            reg.record_primary_pick("glm-5.3-flash", "loomy", t0, cfg.window_ms());
        }

        // 第 1 次阻断出一条精确口径日志（suppressed=0）
        let (blocked0, snap0, log0) = reg.evaluate_and_prepare_log(
            &cfg,
            "glm-5.3-flash",
            &["officeace", "loomy"],
            LogMode::All,
            t0 + 1000,
        );
        assert!(blocked0);
        assert_eq!((snap0.officeace, snap0.total), (17, 20));
        let line0 = log0.expect("first block must emit log");
        assert!(line0.contains("officeace=17 total=20 sharePct=85.00% targetPct=75.0%"), "{line0}");
        assert!(line0.contains("breakdown=[officeace:17, loomy:3]"), "{line0}");
        assert!(line0.contains("remaining=[loomy] action=block_officeace suppressed=0"), "{line0}");

        // 10s 节流窗内连打 5 次均被折叠，且 window 计数仍精确为 17/20
        for step in 1..=5 {
            let (b, s, l) = reg.evaluate_and_prepare_log(
                &cfg,
                "glm-5.3-flash",
                &["officeace", "loomy"],
                LogMode::All,
                t0 + 1000 + step * 1000,
            );
            assert!(b);
            assert_eq!((s.officeace, s.total), (17, 20));
            assert!(l.is_none(), "must rate-limit within 10s window");
        }

        // 超过 10s 后放出下一条日志，精确汇总 suppressed=5
        let (blocked1, snap1, log1) = reg.evaluate_and_prepare_log(
            &cfg,
            "glm-5.3-flash",
            &["officeace", "loomy"],
            LogMode::All,
            t0 + 12_000,
        );
        assert!(blocked1);
        assert_eq!((snap1.officeace, snap1.total), (17, 20));
        let line1 = log1.expect("after 10s must emit summary log");
        assert!(line1.contains("officeace=17 total=20 sharePct=85.00% targetPct=75.0%"), "{line1}");
        assert!(line1.contains("suppressed=5"), "{line1}");
    }

    #[test]
    fn u2_sticky_migrates_when_officeace_blocked_and_failover_cannot_bypass() {
        let _vis = TestVisibleProvidersGuard::allow(&["officeace", "loomy"]);
        let model = "glm-5.3";
        let (_dir, service) = setup_store(&[
            ("oa-1", "officeace", 10, true),
            ("lm-1", "loomy", 20, true),
        ]);
        let snapshot = service.store.routing_snapshot();
        let oa1 = snapshot.by_provider.get("officeace").unwrap()[0]["id"]
            .as_str()
            .unwrap()
            .to_string();
        let lm1 = snapshot.by_provider.get("loomy").unwrap()[0]["id"]
            .as_str()
            .unwrap()
            .to_string();
        let keys = routing::CooldownKeys::new(model);
        let routing_cfg = test_routing(&service, model);

        let now = logging::now_ms();
        let _guard = TestShareGuard::new(Some(ShareTargetConfig::parse_kv_value(Some(
            r#"{"enabled":true,"windowMinutes":15,"models":{"glm-5.3":90}}"#,
        ))));

        // sess-sticky 先粘滞 oa-1
        service.scheduler.ensure_synced(&service.store, now);
        service.scheduler.inner.record_feedback(llm_pool_scheduler::AttemptFeedback {
            node_id: oa1.clone(),
            model: model.into(),
            sticky_key: "sess-sticky".into(),
            sticky_ttl_ms: 3_600_000,
            kind: llm_pool_scheduler::AttemptFeedbackKind::Success {
                ttft_ms: Some(100),
                total_ms: 200,
                prompt_tokens: 1,
                completion_tokens: 1,
                cached_tokens: 0,
                credit_used: None,
            },
            now_ms: now,
        });
        service.route.sticky_bind(
            "sess-sticky",
            model,
            &oa1,
            "header",
            now,
            3_600_000,
            service.route.sticky_generation(),
        );

        // 达到 90% 上限（9/10）
        for _ in 0..9 {
            record_primary_pick(model, "officeace", now);
        }
        record_primary_pick(model, "loomy", now);

        // 即便带 oa-1 粘滞会话，也必须干净迁移到 loomy，绝不选 oa-1
        let (fast, lease) = scheduler_bridge::try_select_fast(
            &service,
            &["officeace", "loomy"],
            &keys,
            &[],
            None,
            "sess-sticky",
            &routing_cfg,
        )
        .unwrap()
        .unwrap();
        assert_eq!(fast.provider, "loomy");
        assert_eq!(fast.account_id.as_deref(), Some(lm1.as_str()));
        drop(lease);

        // 429/500 顺延选下一个账号（tried=[lm1]）也绝不允许绕回 officeace
        let next = rotate::pick_next_account(
            &service,
            &["officeace", "loomy"],
            &keys,
            &[lm1],
            None,
            &routing_cfg,
        );
        assert!(next.is_none(), "failover retry must never bypass U2 back to officeace");
    }

    #[test]
    fn u2_kv_hot_reload_and_reserved_kv_protection() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("u2-kv.db")).unwrap();
        let t0 = 1_700_000_000_000i64;
        let _guard = TestShareGuard::with_db(Some(db.clone()));

        assert!(!current_config(t0).is_active());
        assert!(schema::is_reserved(KEY_OFFICEACE_SHARE_TARGET));

        // 写 kv 并运行 config::sql::write_conn 验证保留键不被清理
        db.with(|conn| {
            conn.execute(
                "INSERT INTO kv(key, value) VALUES (?1, ?2)",
                rusqlite::params![
                    KEY_OFFICEACE_SHARE_TARGET,
                    r#"{"enabled":true,"windowMinutes":15,"default":90,"models":{"glm-5.3":85}}"#
                ],
            )
            .unwrap();
            let raw = json!({"unrelated": 123}).as_object().unwrap().clone();
            crate::server::config::sql::write_conn(conn, &raw).unwrap();
        });

        let t_reload = t0 + KV_REFRESH_INTERVAL_MS + 10;
        let cfg = current_config(t_reload);
        assert!(cfg.is_active());
        assert_eq!(cfg.target_for("glm-5.3"), Some(85.0));
        assert_eq!(cfg.target_for("deepseek-v4.1-flash"), Some(90.0));
    }

    #[test]
    fn u2_preserve_sticky_keeps_existing_officeace_session_while_blocking_new_and_failover() {
        let _vis = TestVisibleProvidersGuard::allow(&["officeace", "loomy"]);
        let model = "glm-5.3";
        let (_dir, service) = setup_store(&[
            ("oa-1", "officeace", 10, true),
            ("lm-1", "loomy", 20, true),
        ]);
        let snapshot = service.store.routing_snapshot();
        let oa1 = snapshot.by_provider.get("officeace").unwrap()[0]["id"]
            .as_str()
            .unwrap()
            .to_string();
        let lm1 = snapshot.by_provider.get("loomy").unwrap()[0]["id"]
            .as_str()
            .unwrap()
            .to_string();
        let keys = routing::CooldownKeys::new(model);
        let routing_cfg = test_routing(&service, model);

        let now = logging::now_ms();
        let parsed = ShareTargetConfig::parse_kv_value(Some(
            r#"{"enabled":true,"preserveSticky":true,"windowMinutes":15,"models":{"glm-5.3":75}}"#,
        ));
        assert!(parsed.preserves_sticky());
        // preserveSticky 不能被误解析为模型名
        assert_eq!(parsed.target_for("preserveSticky"), None);
        let _guard = TestShareGuard::new(Some(parsed));

        service.scheduler.ensure_synced(&service.store, now);
        service.scheduler.inner.record_feedback(llm_pool_scheduler::AttemptFeedback {
            node_id: oa1.clone(),
            model: model.into(),
            sticky_key: "sess-sticky-keep".into(),
            sticky_ttl_ms: 3_600_000,
            kind: llm_pool_scheduler::AttemptFeedbackKind::Success {
                ttft_ms: Some(100),
                total_ms: 200,
                prompt_tokens: 1,
                completion_tokens: 1,
                cached_tokens: 0,
                credit_used: None,
            },
            now_ms: now,
        });
        service.route.sticky_bind(
            "sess-sticky-keep",
            model,
            &oa1,
            "header",
            now,
            3_600_000,
            service.route.sticky_generation(),
        );

        // 达到 80% >= 75% 目标
        for _ in 0..8 {
            record_primary_pick(model, "officeace", now);
        }
        for _ in 0..2 {
            record_primary_pick(model, "loomy", now);
        }

        // 1) filter_providers_with_sticky 对 sticky=officeace 放行，对新会话剔除 officeace
        assert_eq!(
            filter_providers_with_sticky(
                model,
                vec!["officeace".into(), "loomy".into()],
                Some("officeace"),
                now,
            )
            .unwrap(),
            vec!["officeace".to_string(), "loomy".to_string()]
        );
        assert_eq!(
            filter_providers_with_sticky(
                model,
                vec!["officeace".into(), "loomy".into()],
                None,
                now,
            )
            .unwrap(),
            vec!["loomy".to_string()]
        );

        // 2) sess-sticky-keep 仍命中 oa1 且 sticky_hit=true（fast + legacy 均成立）
        let (fast_sticky, lease_sticky) = scheduler_bridge::try_select_fast(
            &service,
            &["officeace", "loomy"],
            &keys,
            &[],
            None,
            "sess-sticky-keep",
            &routing_cfg,
        )
        .unwrap()
        .expect("sticky session preserves oa-1");
        assert_eq!(fast_sticky.provider, "officeace");
        assert_eq!(fast_sticky.account_id.as_deref(), Some(oa1.as_str()));
        assert_eq!(
            fast_sticky
                .decision
                .as_ref()
                .and_then(|d| d.get("stickyHit"))
                .and_then(Value::as_bool),
            Some(true)
        );
        drop(lease_sticky);

        let legacy_sticky = rotate::select_target_account_sync(
            &service,
            &["officeace", "loomy"],
            &keys,
            &[],
            None,
            "sess-sticky-keep",
            &routing_cfg,
        )
        .expect("legacy preserves sticky oa-1");
        assert_eq!(legacy_sticky.account_id.as_deref(), Some(oa1.as_str()));

        // 3) 全新会话严格剥离 officeace，只落到 loomy
        let (fast_new, lease_new) = scheduler_bridge::try_select_fast(
            &service,
            &["officeace", "loomy"],
            &keys,
            &[],
            None,
            "sess-new",
            &routing_cfg,
        )
        .unwrap()
        .expect("new session avoids officeace");
        assert_eq!(fast_new.provider, "loomy");
        assert_eq!(fast_new.account_id.as_deref(), Some(lm1.as_str()));
        drop(lease_new);

        // 4) 重试故障转移（tried=[oa1]）不得再回到 officeace，应直接转到 loomy！
        let (fast_retry, lease_retry) = scheduler_bridge::try_select_fast(
            &service,
            &["officeace", "loomy"],
            &keys,
            &[oa1.clone()],
            None,
            "sess-sticky-keep",
            &routing_cfg,
        )
        .unwrap()
        .expect("failover switches cleanly to loomy");
        assert_eq!(fast_retry.provider, "loomy");
        drop(lease_retry);

        // 5) tried=[oa1, lm1] / tried=[lm1] 无其他可用时绝不回到 officeace
        let next = rotate::pick_next_account(
            &service,
            &["officeace", "loomy"],
            &keys,
            &[lm1],
            None,
            &routing_cfg,
        );
        assert!(next.is_none(), "failover retry must not bypass share cap");
    }
}
