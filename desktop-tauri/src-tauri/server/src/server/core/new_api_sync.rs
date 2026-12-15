//! Agent2API → New API 对外发布与分层同步引擎（第二阶段）。
//!
//! 职责边界：
//! - 零魔改 New API 官方镜像，完全通过其标准管理 API（`/api/channel/`、`/api/option/`、`/api/status`）
//!   实现 Sub2API 风格的「品牌 × 分组」对外上架、模型清单 Diff 同步与旧渠道平滑收敛。
//! - 每个对外发布档位（`PublishTier`）绑定一把独立的 Agent2API 网关 Key（`allowed_providers` 隔离），
//!   让 New API 侧的多个定价分组（例如 `claude-official` 与 `claude-budget`）可以同时暴露标准模型名
//!   （如 `claude-sonnet-4-5`）而无需改模型前缀，同时在各自档位内部继续享受第一阶段的
//!   `channelRouting` 主备/权重、IP 池与防封治理。
//! - 非破坏式同步：`GroupRatio` 与 `UserUsableGroups` 仅按当前托管的档位键做增量合并，绝不覆盖
//!   或删除 New API 中既有的其他分组（如视频/绘图等外部渠道分组）。

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::OptionalExtension;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::server::core::account_store::AccountStore;
use crate::server::core::api_keys::{self, ApiKeyEntry};
use crate::server::core::crypto::{self, SecretScope};
use crate::server::core::key_scope::KeyScope;
use crate::server::core::providers::catalog;
use crate::server::db::Db;
use crate::server::logging;

pub const KEY_NEW_API_SYNC: &str = "newApiSync";

const MAX_CONFIG_BYTES: usize = 256 * 1024;
const MAX_CHANNEL_PAGES: usize = 20;
const CHANNEL_PAGE_SIZE: usize = 100;
const HTTP_TIMEOUT_SECS: u64 = 20;

fn default_true() -> bool {
    true
}

fn default_admin_user_id() -> String {
    "1".to_string()
}

fn default_brand() -> String {
    "通用".to_string()
}

fn default_ratio() -> f64 {
    1.0
}

fn default_channel_type() -> i32 {
    1
}

fn default_source_mode() -> String {
    "agent2api".to_string()
}

fn default_off_peak_start() -> String {
    "00:30".to_string()
}

fn default_off_peak_end() -> String {
    "08:30".to_string()
}

fn default_utc_offset() -> i32 {
    8
}

/// 分组级峰谷定时倍率（例如 DeepSeek 官转：谷时 00:30–08:30 切 0.175x，峰时自动切回 tier.ratio 0.35x）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PeakSchedule {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_off_peak_start")]
    pub off_peak_start: String,
    #[serde(default = "default_off_peak_end")]
    pub off_peak_end: String,
    #[serde(default = "default_ratio")]
    pub off_peak_ratio: f64,
    #[serde(default = "default_utc_offset")]
    pub utc_offset_hours: i32,
}

impl Default for PeakSchedule {
    fn default() -> Self {
        Self {
            enabled: false,
            off_peak_start: default_off_peak_start(),
            off_peak_end: default_off_peak_end(),
            off_peak_ratio: 0.175,
            utc_offset_hours: default_utc_offset(),
        }
    }
}

/// 挂载在某个 `PublishTier` 分组下的外站/独立上游渠道（支持 1 分组绑多条上游）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ExternalUpstreamChannel {
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default = "default_channel_type")]
    pub channel_type: i32,
    /// 若指向 New API 已有渠道 ID，则直接纳管（免导出外站 API Key）；留空则按 base_url + api_key 新建。
    #[serde(default)]
    pub new_api_channel_id: Option<i64>,
    #[serde(default)]
    pub base_url: String,
    /// 落库使用 `crypto::seal(..., SecretScope::Accounts)` 加密；对外安全 JSON 中永不输出明文。
    #[serde(default)]
    pub api_key: String,
    #[serde(default)]
    pub clear_api_key: bool,
    #[serde(default)]
    pub models: Vec<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub priority: i64,
    #[serde(default)]
    pub weight: u32,
    /// New API 原生渠道 `param_override` JSON 字符串（例如强制 Fast：`{"operations":[{"path":"service_tier","mode":"set","value":"priority"}]}`）。
    #[serde(default)]
    pub param_override: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PeakWindowState {
    pub enabled: bool,
    pub active_phase: String, // "disabled" | "peak" | "off_peak"
    pub effective_ratio: f64,
    pub peak_ratio: f64,
    pub off_peak_ratio: f64,
    pub window_label: String,
    pub next_switch_in_minutes: Option<u32>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PeakReconcileItem {
    pub tier_id: String,
    pub group: String,
    pub phase: String,
    pub before_ratio: Option<f64>,
    pub after_ratio: f64,
    pub changed: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PeakReconcileReport {
    pub checked_at_ms: i64,
    pub updated: bool,
    pub items: Vec<PeakReconcileItem>,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct NewApiSyncConfig {
    #[serde(default)]
    pub base_url: String,
    /// 落库使用 `crypto::seal(..., SecretScope::Accounts)` 加密；内存中保持明文以便发起同步请求。
    #[serde(default)]
    pub admin_token: String,
    #[serde(default = "default_admin_user_id")]
    pub admin_user_id: String,
    #[serde(default)]
    pub gateway_base_url: String,
    #[serde(default = "default_true")]
    pub sync_group_options: bool,
    #[serde(default = "default_true")]
    pub auto_disable_empty: bool,
    #[serde(default)]
    pub tiers: Vec<PublishTier>,
    #[serde(default)]
    pub last_sync: Option<LastSyncSummary>,
}

impl Default for NewApiSyncConfig {
    fn default() -> Self {
        Self {
            base_url: String::new(),
            admin_token: String::new(),
            admin_user_id: default_admin_user_id(),
            gateway_base_url: String::new(),
            sync_group_options: true,
            auto_disable_empty: true,
            tiers: Vec::new(),
            last_sync: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublishTier {
    pub id: String,
    #[serde(default = "default_brand")]
    pub brand: String,
    pub group: String,
    #[serde(default)]
    pub label: String,
    #[serde(default = "default_ratio")]
    pub ratio: f64,
    #[serde(default = "default_true")]
    pub user_selectable: bool,
    /// 供给来源模式："agent2api"（默认号池）| "external"（外站多上游）| "hybrid"（号池 + 外站混合）
    #[serde(default = "default_source_mode")]
    pub source_mode: String,
    #[serde(default)]
    pub channel_name: String,
    #[serde(default = "default_channel_type")]
    pub channel_type: i32,
    #[serde(default)]
    pub new_api_channel_id: Option<i64>,
    #[serde(default)]
    pub gateway_key_id: Option<String>,
    #[serde(default)]
    pub providers: Vec<String>,
    /// 可选账号子池标识（如 `"premium"` / `"standard"` / `"all"`；空 = 默认标准池）。
    #[serde(default)]
    pub account_pool: String,
    #[serde(default)]
    pub model_includes: Vec<String>,
    #[serde(default)]
    pub model_excludes: Vec<String>,
    #[serde(default)]
    pub pinned_models: Vec<String>,
    /// 外站上游绑定（支持 1 个分组挂多条上游，按 priority / weight 智能路由）。
    #[serde(default)]
    pub external_channels: Vec<ExternalUpstreamChannel>,
    /// VIP / 特殊用户组专属倍率，同步写入 New API 原生 `GroupGroupRatio[userGroup][tier.group] = ratio`。
    #[serde(default)]
    pub vip_ratios: BTreeMap<String, f64>,
    /// 分组级峰谷定时倍率配置。
    #[serde(default)]
    pub peak_schedule: Option<PeakSchedule>,
    /// 前台 Sub2API 模型广场展示元数据（单源联动导出 sub2-catalog.json）。
    #[serde(default)]
    pub badge: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub sort_order: i32,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub priority: i64,
    #[serde(default)]
    pub weight: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct LastSyncSummary {
    pub synced_at_ms: i64,
    pub created: usize,
    pub updated: usize,
    pub disabled: usize,
    pub unchanged: usize,
    pub failed: usize,
    pub options_updated: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteChannel {
    pub id: i64,
    pub name: String,
    pub r#type: i32,
    pub status: i32,
    pub group: String,
    pub models: Vec<String>,
    pub base_url: String,
    pub priority: i64,
    pub weight: u32,
    pub tag: String,
    #[serde(default)]
    pub param_override: String,
    #[serde(skip_serializing)]
    pub raw: Map<String, Value>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteStatus {
    pub version: String,
    pub system_name: String,
    pub channel_count: usize,
    pub remote_groups: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TierLivePreview {
    pub tier_id: String,
    pub source_mode: String,
    pub models: Vec<String>,
    pub model_count: usize,
    pub routable_accounts: usize,
    pub total_accounts: usize,
    pub external_channel_count: usize,
    pub gateway_key_status: String,
    pub gateway_key_masked: String,
    pub peak_state: PeakWindowState,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TierDiffItem {
    pub tier_id: String,
    pub upstream_kind: String, // "agent2api" | "external"
    pub upstream_id: String,
    pub brand: String,
    pub group: String,
    pub label: String,
    pub channel_name: String,
    pub channel_type: i32,
    pub enabled: bool,
    pub new_api_channel_id: Option<i64>,
    pub matched_by: String,
    pub action: String,
    pub status_before: Option<i32>,
    pub status_after: i32,
    pub models_before: Vec<String>,
    pub models_after: Vec<String>,
    pub models_added: Vec<String>,
    pub models_removed: Vec<String>,
    pub group_before: Option<String>,
    pub group_after: String,
    pub base_url_before: Option<String>,
    pub base_url_after: String,
    pub gateway_key_action: String,
    pub gateway_key_masked: String,
    pub routable_accounts: usize,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OptionKeyDiff {
    pub group: String,
    pub action: String,
    pub before: Value,
    pub after: Value,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OptionsDiff {
    pub sync_enabled: bool,
    pub group_ratio_changes: Vec<OptionKeyDiff>,
    pub usable_group_changes: Vec<OptionKeyDiff>,
    pub group_group_ratio_changes: Vec<OptionKeyDiff>,
    pub preserved_remote_groups: usize,
    pub merged_group_ratio: Value,
    pub merged_usable_groups: Value,
    pub merged_group_group_ratio: Value,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClassifiedRemoteChannel {
    pub id: i64,
    pub name: String,
    pub r#type: i32,
    pub status: i32,
    pub group: String,
    pub base_url: String,
    pub model_count: usize,
    pub models_sample: Vec<String>,
    pub classification: String,
    pub bound_tier_id: Option<String>,
    pub bound_tier_label: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncDiffReport {
    pub connected: bool,
    pub remote_error: Option<String>,
    pub remote_version: String,
    pub gateway_base_url: String,
    pub tiers: Vec<TierDiffItem>,
    pub options_diff: OptionsDiff,
    pub remote_channels: Vec<ClassifiedRemoteChannel>,
    pub legacy_candidate_count: usize,
    pub summary: DiffCounts,
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DiffCounts {
    pub create: usize,
    pub update: usize,
    pub enable: usize,
    pub disable: usize,
    pub unchanged: usize,
    pub models_added_total: usize,
    pub models_removed_total: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TierApplyResult {
    pub tier_id: String,
    pub group: String,
    pub channel_name: String,
    pub action: String,
    pub success: bool,
    pub channel_id: Option<i64>,
    pub gateway_key_id: Option<String>,
    pub model_count: usize,
    pub message: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncApplyReport {
    pub results: Vec<TierApplyResult>,
    pub options_updated: Vec<String>,
    pub summary: LastSyncSummary,
}

// ─── 存储与加解密 ─────────────────────────────────────────────────────────────

fn seal_token(plain: &str) -> Result<String, String> {
    let trimmed = plain.trim();
    if trimmed.is_empty() {
        return Ok(String::new());
    }
    if crypto::is_envelope(trimmed) {
        return Ok(trimmed.to_string());
    }
    crypto::seal(trimmed.as_bytes(), SecretScope::Accounts)
        .map_err(|err| format!("加密 New API 管理令牌失败: {err}"))
}

fn open_token(stored: &str) -> String {
    let trimmed = stored.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if !crypto::is_envelope(trimmed) {
        return trimmed.to_string();
    }
    match crypto::open(trimmed, SecretScope::Accounts) {
        Ok(bytes) => String::from_utf8(bytes).unwrap_or_default(),
        Err(err) => {
            logging::log_with_level(
                "[NewApiSync]",
                &format!("解密 New API 管理令牌失败，请重新保存一次令牌: {err}"),
                "error",
            );
            String::new()
        }
    }
}

pub fn load_config(db: Option<&Db>) -> NewApiSyncConfig {
    let Some(db) = db else {
        return NewApiSyncConfig::default();
    };
    let raw = db
        .with_read(|conn| {
            conn.query_row(
                "SELECT value FROM kv WHERE key = ?1",
                [KEY_NEW_API_SYNC],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .ok()
            .flatten()
        })
        .flatten();
    let Some(text) = raw.filter(|s| !s.trim().is_empty()) else {
        return NewApiSyncConfig::default();
    };
    match serde_json::from_str::<NewApiSyncConfig>(&text) {
        Ok(mut cfg) => {
            cfg.admin_token = open_token(&cfg.admin_token);
            for tier in &mut cfg.tiers {
                for ext in &mut tier.external_channels {
                    ext.api_key = open_token(&ext.api_key);
                    ext.clear_api_key = false;
                }
            }
            cfg
        }
        Err(err) => {
            logging::log_with_level(
                "[NewApiSync]",
                &format!("解析 kv.newApiSync 失败，已退回默认配置: {err}"),
                "error",
            );
            NewApiSyncConfig::default()
        }
    }
}

pub fn save_config(db: &Db, cfg: &NewApiSyncConfig) -> Result<(), String> {
    let mut stored = cfg.clone();
    stored.admin_token = seal_token(&cfg.admin_token)?;
    for tier in &mut stored.tiers {
        for ext in &mut tier.external_channels {
            ext.api_key = seal_token(&ext.api_key)?;
            ext.clear_api_key = false;
        }
    }
    let encoded =
        serde_json::to_string(&stored).map_err(|e| format!("编码 New API 同步配置失败: {e}"))?;
    if encoded.len() > MAX_CONFIG_BYTES {
        return Err("New API 同步配置内容过大（上限 256 KiB）".to_string());
    }
    db.with(|conn| -> Result<(), String> {
        conn.execute(
            "INSERT INTO kv (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            rusqlite::params![KEY_NEW_API_SYNC, encoded],
        )
        .map(|_| ())
        .map_err(|e| format!("保存 kv.newApiSync 失败: {e}"))
    })
    .ok_or_else(|| "配置数据库不可用".to_string())??;
    Ok(())
}

/// 生成供前端展示的安全视图（不含明文 `adminToken` 与任何外站渠道 `apiKey`）。
pub fn config_public_json(cfg: &NewApiSyncConfig, default_gateway_url: &str) -> Value {
    let has_token = !cfg.admin_token.trim().is_empty();
    let masked = if has_token {
        api_keys::mask(&cfg.admin_token)
    } else {
        String::new()
    };
    let safe_tiers: Vec<Value> = cfg
        .tiers
        .iter()
        .map(|tier| {
            let mut val = serde_json::to_value(tier).unwrap_or_else(|_| json!({}));
            if let Some(obj) = val.as_object_mut() {
                let safe_exts: Vec<Value> = tier
                    .external_channels
                    .iter()
                    .map(|ext| {
                        let has_key = !ext.api_key.trim().is_empty();
                        let masked_key = if has_key {
                            api_keys::mask(&ext.api_key)
                        } else {
                            String::new()
                        };
                        json!({
                            "id": ext.id,
                            "name": ext.name,
                            "channelType": ext.channel_type,
                            "newApiChannelId": ext.new_api_channel_id,
                            "baseUrl": ext.base_url,
                            "apiKey": "",
                            "hasApiKey": has_key,
                            "apiKeyMasked": masked_key,
                            "models": ext.models,
                            "enabled": ext.enabled,
                            "priority": ext.priority,
                            "weight": ext.weight,
                            "paramOverride": ext.param_override,
                        })
                    })
                    .collect();
                obj.insert("externalChannels".to_string(), Value::Array(safe_exts));
            }
            val
        })
        .collect();
    json!({
        "baseUrl": cfg.base_url,
        "hasAdminToken": has_token,
        "adminTokenMasked": masked,
        "adminUserId": cfg.admin_user_id,
        "gatewayBaseUrl": cfg.gateway_base_url,
        "suggestedGatewayBaseUrl": default_gateway_url,
        "syncGroupOptions": cfg.sync_group_options,
        "autoDisableEmpty": cfg.auto_disable_empty,
        "tiers": safe_tiers,
        "lastSync": cfg.last_sync,
    })
}

// ─── 规范化与强校验 ───────────────────────────────────────────────────────────

fn normalize_url(raw: &str, field_label: &str) -> Result<String, String> {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return Ok(String::new());
    }
    let parsed =
        url::Url::parse(trimmed).map_err(|_| format!("{field_label} 不是合法的 URL：{trimmed}"))?;
    match parsed.scheme() {
        "http" | "https" => Ok(trimmed.to_string()),
        scheme => Err(format!("{field_label} 必须使用 http 或 https 协议（当前为 {scheme}）")),
    }
}

fn dedupe_strings(items: Vec<String>) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for item in items {
        let trimmed = item.trim();
        if trimmed.is_empty() {
            continue;
        }
        let lower = trimmed.to_ascii_lowercase();
        if seen.insert(lower) {
            out.push(trimmed.to_string());
        }
    }
    out
}

pub fn validate_and_merge_config(
    mut incoming: NewApiSyncConfig,
    existing: &NewApiSyncConfig,
    clear_admin_token: bool,
) -> Result<NewApiSyncConfig, String> {
    incoming.base_url = normalize_url(&incoming.base_url, "New API 地址")?;
    incoming.gateway_base_url = normalize_url(&incoming.gateway_base_url, "Agent2API 回调地址")?;
    incoming.admin_user_id = incoming.admin_user_id.trim().to_string();

    if clear_admin_token {
        incoming.admin_token.clear();
    } else if incoming.admin_token.trim().is_empty() {
        incoming.admin_token = existing.admin_token.clone();
    } else {
        incoming.admin_token = incoming.admin_token.trim().to_string();
    }

    if incoming.last_sync.is_none() {
        incoming.last_sync = existing.last_sync.clone();
    }

    let mut seen_ids = HashSet::new();
    let mut seen_groups = HashSet::new();
    for (idx, tier) in incoming.tiers.iter_mut().enumerate() {
        tier.id = tier.id.trim().to_string();
        if tier.id.is_empty() {
            tier.id = format!("tier-{}", idx + 1);
        }
        if !tier
            .id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        {
            return Err(format!(
                "档位 ID「{}」只能包含 ASCII 字母、数字、-、_ 或 .",
                tier.id
            ));
        }
        if !seen_ids.insert(tier.id.to_ascii_lowercase()) {
            return Err(format!("存在重复的档位 ID：{}", tier.id));
        }

        tier.brand = tier.brand.trim().to_string();
        if tier.brand.is_empty() {
            tier.brand = default_brand();
        }

        tier.group = tier.group.trim().to_string();
        if tier.group.is_empty() {
            return Err(format!("档位「{}」的 New API 分组键不能为空", tier.id));
        }
        if tier.group.contains(',') || tier.group.chars().any(char::is_whitespace) {
            return Err(format!(
                "分组键「{}」不能包含空格或逗号",
                tier.group
            ));
        }
        if !seen_groups.insert(tier.group.to_ascii_lowercase()) {
            return Err(format!("存在重复的 New API 分组键：{}", tier.group));
        }

        tier.label = tier.label.trim().to_string();
        if tier.label.is_empty() {
            tier.label = format!("{} · {}", tier.brand, tier.group);
        }

        if !tier.ratio.is_finite() || tier.ratio < 0.0 || tier.ratio > 1000.0 {
            return Err(format!(
                "分组「{}」的倍率必须在 0 ~ 1000 之间",
                tier.group
            ));
        }
        tier.ratio = (tier.ratio * 10000.0).round() / 10000.0;

        tier.channel_name = tier.channel_name.trim().to_string();
        if tier.channel_name.is_empty() {
            tier.channel_name = format!("[A2A] {}", tier.label);
        }

        if tier.channel_type <= 0 {
            tier.channel_type = 1;
        }

        tier.gateway_key_id = tier
            .gateway_key_id
            .take()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        tier.source_mode = match tier.source_mode.trim().to_ascii_lowercase().as_str() {
            "external" => "external".to_string(),
            "hybrid" => "hybrid".to_string(),
            _ => "agent2api".to_string(),
        };

        tier.badge = tier.badge.trim().to_string();
        tier.description = tier.description.trim().to_string();

        tier.providers = dedupe_strings(std::mem::take(&mut tier.providers));
        tier.account_pool = tier.account_pool.trim().to_ascii_lowercase();
        tier.model_includes = dedupe_strings(std::mem::take(&mut tier.model_includes));
        tier.model_excludes = dedupe_strings(std::mem::take(&mut tier.model_excludes));
        tier.pinned_models = dedupe_strings(std::mem::take(&mut tier.pinned_models));

        // 校验并规范化 VIP 专属倍率（GroupGroupRatio）
        let mut clean_vips = BTreeMap::new();
        for (ug, val) in std::mem::take(&mut tier.vip_ratios) {
            let ug_trimmed = ug.trim().to_string();
            if ug_trimmed.is_empty() {
                continue;
            }
            if ug_trimmed.contains(',') || ug_trimmed.chars().any(char::is_whitespace) {
                return Err(format!("VIP 用户组名「{ug_trimmed}」不能包含空格或逗号"));
            }
            if !val.is_finite() || val < 0.0 || val > 1000.0 {
                return Err(format!(
                    "分组「{}」的 VIP 倍率（{}）必须在 0 ~ 1000 之间",
                    tier.group, ug_trimmed
                ));
            }
            let rounded = (val * 10000.0).round() / 10000.0;
            clean_vips.insert(ug_trimmed, rounded);
        }
        tier.vip_ratios = clean_vips;

        // 校验分组级峰谷定时倍率
        if let Some(ref mut ps) = tier.peak_schedule {
            ps.off_peak_start = ps.off_peak_start.trim().to_string();
            ps.off_peak_end = ps.off_peak_end.trim().to_string();
            if ps.enabled {
                if parse_hhmm(&ps.off_peak_start).is_none() {
                    return Err(format!(
                        "分组「{}」谷时开始时间格式错误（需 HH:MM）：{}",
                        tier.group, ps.off_peak_start
                    ));
                }
                if parse_hhmm(&ps.off_peak_end).is_none() {
                    return Err(format!(
                        "分组「{}」谷时结束时间格式错误（需 HH:MM）：{}",
                        tier.group, ps.off_peak_end
                    ));
                }
                if ps.off_peak_start == ps.off_peak_end {
                    return Err(format!(
                        "分组「{}」谷时起止时间不能相同",
                        tier.group
                    ));
                }
                if !ps.off_peak_ratio.is_finite()
                    || ps.off_peak_ratio < 0.0
                    || ps.off_peak_ratio > 1000.0
                {
                    return Err(format!(
                        "分组「{}」谷时倍率必须在 0 ~ 1000 之间",
                        tier.group
                    ));
                }
            }
            ps.off_peak_ratio = (ps.off_peak_ratio * 10000.0).round() / 10000.0;
            ps.utc_offset_hours = ps.utc_offset_hours.clamp(-12, 14);
        }

        // 校验外站上游列表，并沿用已保存的加密 API Key（留空时不抹掉）
        let prev_tier = existing
            .tiers
            .iter()
            .find(|t| t.id.eq_ignore_ascii_case(&tier.id));
        let mut seen_ext_ids = HashSet::new();
        for (eidx, ext) in tier.external_channels.iter_mut().enumerate() {
            ext.id = ext.id.trim().to_string();
            if ext.id.is_empty() {
                ext.id = format!("ext-{}", eidx + 1);
            }
            if !seen_ext_ids.insert(ext.id.to_ascii_lowercase()) {
                return Err(format!(
                    "分组「{}」存在重复的外站上游 ID：{}",
                    tier.group, ext.id
                ));
            }
            ext.name = ext.name.trim().to_string();
            if ext.name.is_empty() {
                ext.name = match ext.new_api_channel_id {
                    Some(cid) => format!("{} · 渠道 #{}", tier.label, cid),
                    None => format!("{} · 上游 #{}", tier.label, eidx + 1),
                };
            }
            if ext.channel_type <= 0 {
                ext.channel_type = tier.channel_type.max(1);
            }
            ext.base_url = normalize_url(&ext.base_url, &format!("外站渠道「{}」地址", ext.name))?;
            ext.models = dedupe_strings(std::mem::take(&mut ext.models));
            ext.param_override = ext.param_override.trim().to_string();
            if !ext.param_override.is_empty() {
                let parsed: Value = serde_json::from_str(&ext.param_override).map_err(|e| {
                    format!("外站渠道「{}」的 paramOverride 不是合法 JSON: {e}", ext.name)
                })?;
                if !parsed.is_object() {
                    return Err(format!(
                        "外站渠道「{}」的 paramOverride 必须是 JSON 对象",
                        ext.name
                    ));
                }
            }
            if ext.clear_api_key {
                ext.api_key.clear();
                ext.clear_api_key = false;
            } else if ext.api_key.trim().is_empty() {
                if let Some(prev_ext) = prev_tier.and_then(|pt| {
                    pt.external_channels
                        .iter()
                        .find(|pe| pe.id.eq_ignore_ascii_case(&ext.id))
                }) {
                    ext.api_key = prev_ext.api_key.clone();
                }
            } else {
                ext.api_key = ext.api_key.trim().to_string();
            }
        }
    }

    Ok(incoming)
}

// ─── 分组级峰谷定时倍率计算（纯函数）────────────────────────────────────────

pub fn parse_hhmm(raw: &str) -> Option<u32> {
    let mut parts = raw.trim().split(':');
    let h: u32 = parts.next()?.parse().ok()?;
    let m: u32 = parts.next()?.parse().ok()?;
    if parts.next().is_some() || h >= 24 || m >= 60 {
        return None;
    }
    Some(h * 60 + m)
}

pub fn is_in_window(minute_of_day: u32, start: u32, end: u32) -> bool {
    if start < end {
        minute_of_day >= start && minute_of_day < end
    } else if start > end {
        minute_of_day >= start || minute_of_day < end
    } else {
        false
    }
}

pub fn now_utc_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn minutes_until(cur: u32, target: u32) -> u32 {
    if target > cur {
        target - cur
    } else {
        1440 - cur + target
    }
}

/// 根据当前 UTC 时间戳计算某档位的「实际生效倍率」及峰谷状态。
pub fn effective_tier_ratio_at(tier: &PublishTier, utc_secs: i64) -> (f64, PeakWindowState) {
    let Some(ref ps) = tier.peak_schedule else {
        return (
            tier.ratio,
            PeakWindowState {
                enabled: false,
                active_phase: "disabled".to_string(),
                effective_ratio: tier.ratio,
                peak_ratio: tier.ratio,
                off_peak_ratio: tier.ratio,
                window_label: String::new(),
                next_switch_in_minutes: None,
            },
        );
    };
    if !ps.enabled {
        return (
            tier.ratio,
            PeakWindowState {
                enabled: false,
                active_phase: "disabled".to_string(),
                effective_ratio: tier.ratio,
                peak_ratio: tier.ratio,
                off_peak_ratio: ps.off_peak_ratio,
                window_label: format!("{}-{}", ps.off_peak_start, ps.off_peak_end),
                next_switch_in_minutes: None,
            },
        );
    }
    let (Some(start_min), Some(end_min)) =
        (parse_hhmm(&ps.off_peak_start), parse_hhmm(&ps.off_peak_end))
    else {
        return (
            tier.ratio,
            PeakWindowState {
                enabled: false,
                active_phase: "disabled".to_string(),
                effective_ratio: tier.ratio,
                peak_ratio: tier.ratio,
                off_peak_ratio: ps.off_peak_ratio,
                window_label: String::new(),
                next_switch_in_minutes: None,
            },
        );
    };

    let offset_secs = i64::from(ps.utc_offset_hours) * 3600;
    let local_day_secs = (utc_secs + offset_secs).rem_euclid(86_400);
    let cur_min = (local_day_secs / 60) as u32;
    let off_peak = is_in_window(cur_min, start_min, end_min);
    let effective = if off_peak { ps.off_peak_ratio } else { tier.ratio };
    let next_mins = if off_peak {
        minutes_until(cur_min, end_min)
    } else {
        minutes_until(cur_min, start_min)
    };
    let window_label = format!(
        "谷时 {}-{} · {}x",
        ps.off_peak_start, ps.off_peak_end, ps.off_peak_ratio
    );
    (
        effective,
        PeakWindowState {
            enabled: true,
            active_phase: if off_peak { "off_peak" } else { "peak" }.to_string(),
            effective_ratio: effective,
            peak_ratio: tier.ratio,
            off_peak_ratio: ps.off_peak_ratio,
            window_label,
            next_switch_in_minutes: Some(next_mins),
        },
    )
}

/// 计算某 VIP 用户组在当前峰/谷时段下的生效倍率：
/// 峰谷改变的是分组商品本身的价格；若当前处于谷时，VIP 在商品谷时价上继续保持与峰时相同的折扣比例
/// （`vip_eff = vip_peak * (off_peak_ratio / peak_ratio)`，保留 4 位小数）。
pub fn effective_vip_ratio_at(tier: &PublishTier, base_vip_ratio: f64, utc_secs: i64) -> f64 {
    let (eff_retail, st) = effective_tier_ratio_at(tier, utc_secs);
    let raw = if st.active_phase == "off_peak" && tier.ratio > 1e-9 {
        base_vip_ratio * (eff_retail / tier.ratio)
    } else {
        base_vip_ratio
    };
    (raw * 10000.0).round() / 10000.0
}

// ─── 本地模型解析与档位实时预览 ───────────────────────────────────────────────

/// 轻量模型匹配规则：
/// - 结尾带 `*`：按前缀匹配（忽略大小写），如 `claude-*` 匹配 `claude-sonnet-4-5`
/// - 结尾带 `-`：按前缀匹配（忽略大小写），如 `glm-5-` 或 `claude-`
/// - 其他：精确匹配（忽略大小写）
pub fn model_pattern_matches(pattern: &str, model: &str) -> bool {
    let pat = pattern.trim().to_ascii_lowercase();
    let target = model.trim().to_ascii_lowercase();
    if pat.is_empty() || target.is_empty() {
        return false;
    }
    if pat == "*" {
        return true;
    }
    if let Some(prefix) = pat.strip_suffix('*') {
        return target.starts_with(prefix);
    }
    if pat.ends_with('-') {
        return target.starts_with(&pat);
    }
    target == pat
}

/// 按档位规则过滤候选模型，并合并手动固定模型（按不区分大小写去重并排序）。
pub fn filter_tier_models(
    candidates: Vec<String>,
    includes: &[String],
    excludes: &[String],
    pinned: &[String],
) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();

    for model in candidates {
        let trimmed = model.trim();
        if trimmed.is_empty() {
            continue;
        }
        if !includes.is_empty() && !includes.iter().any(|p| model_pattern_matches(p, trimmed)) {
            continue;
        }
        if excludes.iter().any(|p| model_pattern_matches(p, trimmed)) {
            continue;
        }
        if seen.insert(trimmed.to_ascii_lowercase()) {
            out.push(trimmed.to_string());
        }
    }

    for model in pinned {
        let trimmed = model.trim();
        if trimmed.is_empty() {
            continue;
        }
        if seen.insert(trimmed.to_ascii_lowercase()) {
            out.push(trimmed.to_string());
        }
    }

    out.sort_by_key(|m| m.to_ascii_lowercase());
    out
}

fn synthetic_scope_for_providers(providers: &[String]) -> KeyScope {
    KeyScope::from_providers(providers)
}

/// 从 Agent2API 实时聚合目录解析该档位应上架的模型列表。
pub fn resolve_tier_models(store: &AccountStore, tier: &PublishTier) -> Vec<String> {
    if tier.providers.is_empty() {
        return filter_tier_models(
            Vec::new(),
            &tier.model_includes,
            &tier.model_excludes,
            &tier.pinned_models,
        );
    }
    let scope = synthetic_scope_for_providers(&tier.providers);
    let response = catalog::models_response(store, Some(&scope));
    let candidates: Vec<String> = response
        .get("data")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|item| item.get("id").and_then(Value::as_str))
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    filter_tier_models(
        candidates,
        &tier.model_includes,
        &tier.model_excludes,
        &tier.pinned_models,
    )
}

fn provider_account_counts(store: &AccountStore, providers: &[String]) -> (usize, usize) {
    if providers.is_empty() {
        return (0, 0);
    }
    let allowed: HashSet<String> = providers.iter().map(|p| p.to_ascii_lowercase()).collect();
    let snapshot = store.routing_snapshot();
    let mut total = 0usize;
    let mut routable = 0usize;
    for acc in &snapshot.accounts {
        let prov = crate::server::core::routing::provider_of(acc).to_ascii_lowercase();
        if !allowed.contains(&prov) {
            continue;
        }
        total += 1;
        let enabled = acc.get("enabled").and_then(Value::as_bool).unwrap_or(true);
        let limited = acc
            .get("disabledByLimit")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if enabled && !limited {
            routable += 1;
        }
    }
    (routable, total)
}

fn same_provider_set(a: &[String], b: &[String]) -> bool {
    let sa: HashSet<String> = a
        .iter()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    let sb: HashSet<String> = b
        .iter()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    sa == sb
}

fn inspect_gateway_key<'a>(
    tier: &PublishTier,
    keys: &'a [ApiKeyEntry],
) -> (&'static str, Option<&'a ApiKeyEntry>) {
    let found = tier
        .gateway_key_id
        .as_deref()
        .and_then(|id| keys.iter().find(|k| k.id == id && k.is_usable()));
    match found {
        None => ("create_key", None),
        Some(entry) => {
            if !entry.enabled || !same_provider_set(&entry.allowed_providers, &tier.providers) {
                ("update_scope", Some(entry))
            } else {
                ("unchanged", Some(entry))
            }
        }
    }
}

pub fn build_live_previews(
    store: &AccountStore,
    tiers: &[PublishTier],
    keys: &[ApiKeyEntry],
) -> Vec<TierLivePreview> {
    let now = now_utc_secs();
    tiers
        .iter()
        .map(|tier| {
            let uses_a2a = tier.source_mode != "external";
            let uses_ext = tier.source_mode != "agent2api";
            let mut models = if uses_a2a {
                resolve_tier_models(store, tier)
            } else {
                Vec::new()
            };
            if uses_ext {
                let mut seen: HashSet<String> =
                    models.iter().map(|m| m.to_ascii_lowercase()).collect();
                for ext in &tier.external_channels {
                    if !ext.enabled {
                        continue;
                    }
                    for m in &ext.models {
                        if seen.insert(m.to_ascii_lowercase()) {
                            models.push(m.clone());
                        }
                    }
                }
                models.sort_by_key(|m| m.to_ascii_lowercase());
            }
            let (routable_accounts, total_accounts) = if uses_a2a {
                provider_account_counts(store, &tier.providers)
            } else {
                (0, 0)
            };
            let (key_status, key_entry) = if uses_a2a {
                inspect_gateway_key(tier, keys)
            } else {
                ("not_needed", None)
            };
            let (_, peak_state) = effective_tier_ratio_at(tier, now);
            TierLivePreview {
                tier_id: tier.id.clone(),
                source_mode: tier.source_mode.clone(),
                model_count: models.len(),
                models,
                routable_accounts,
                total_accounts,
                external_channel_count: tier.external_channels.len(),
                gateway_key_status: key_status.to_string(),
                gateway_key_masked: key_entry
                    .map(|k| api_keys::mask(&k.key))
                    .unwrap_or_default(),
                peak_state,
            }
        })
        .collect()
}

// ─── New API 管理 API HTTP 客户端 ─────────────────────────────────────────────

pub struct NewApiClient {
    base_url: String,
    admin_token: String,
    admin_user_id: String,
    http: reqwest::Client,
}

impl NewApiClient {
    pub fn new(base_url: &str, admin_token: &str, admin_user_id: &str) -> Result<Self, String> {
        let normalized = normalize_url(base_url, "New API 地址")?;
        if normalized.is_empty() {
            return Err("请先配置 New API 地址".to_string());
        }
        let token = admin_token.trim().to_string();
        if token.is_empty() {
            return Err("请先配置 New API 管理员访问令牌（Access Token）".to_string());
        }
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(HTTP_TIMEOUT_SECS))
            .build()
            .map_err(|e| format!("初始化 HTTP 客户端失败: {e}"))?;
        Ok(Self {
            base_url: normalized,
            admin_token: token,
            admin_user_id: admin_user_id.trim().to_string(),
            http,
        })
    }

    fn apply_headers(&self, builder: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        let mut req = builder
            .header("Authorization", format!("Bearer {}", self.admin_token))
            .header("Accept", "application/json");
        if !self.admin_user_id.is_empty() {
            req = req.header("New-Api-User", &self.admin_user_id);
        }
        req
    }

    async fn decode_envelope(resp: reqwest::Response, label: &str) -> Result<Value, String> {
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| format!("{label} 读取响应失败: {e}"))?;
        if !status.is_success() {
            let preview: String = text.chars().take(240).collect();
            return Err(format!("{label} 返回 HTTP {}: {}", status.as_u16(), preview));
        }
        let json: Value = serde_json::from_str(&text).map_err(|e| {
            let preview: String = text.chars().take(180).collect();
            format!("{label} 响应不是合法 JSON ({e}): {preview}")
        })?;
        if let Some(false) = json.get("success").and_then(Value::as_bool) {
            let msg = json
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("New API 返回失败");
            return Err(format!("{label} 失败: {msg}"));
        }
        Ok(json)
    }

    pub async fn fetch_status(&self) -> (String, String) {
        let url = format!("{}/api/status", self.base_url);
        let Ok(resp) = self.http.get(&url).send().await else {
            return (String::new(), String::new());
        };
        let Ok(json) = Self::decode_envelope(resp, "读取 /api/status").await else {
            return (String::new(), String::new());
        };
        let data = json.get("data").unwrap_or(&json);
        let version = data
            .get("version")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let system_name = data
            .get("system_name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        (version, system_name)
    }

    async fn fetch_channel_page(&self, page: usize) -> Result<(Vec<RemoteChannel>, Option<usize>), String> {
        let url = format!(
            "{}/api/channel/?p={}&page_size={}&id_sort=true",
            self.base_url, page, CHANNEL_PAGE_SIZE
        );
        let resp = self
            .apply_headers(self.http.get(&url))
            .send()
            .await
            .map_err(|e| format!("连接 New API /api/channel/ 失败: {e}"))?;
        let body = Self::decode_envelope(resp, "读取 New API 渠道列表").await?;
        let data = body.get("data").unwrap_or(&Value::Null);
        let (items_val, total) = if let Some(arr) = data.as_array() {
            (arr.as_slice(), None)
        } else if let Some(obj) = data.as_object() {
            let arr = obj
                .get("items")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let total = obj.get("total").and_then(Value::as_u64).map(|n| n as usize);
            (arr, total)
        } else {
            (&[][..], None)
        };
        let mut parsed = Vec::with_capacity(items_val.len());
        for item in items_val {
            if let Some(ch) = parse_remote_channel(item) {
                parsed.push(ch);
            }
        }
        Ok((parsed, total))
    }

    /// 兼容 0-based（旧 One-API）与 1-based（新版 New API）分页，按渠道 `id` 去重拉全量。
    pub async fn list_channels(&self) -> Result<Vec<RemoteChannel>, String> {
        let mut seen = HashSet::new();
        let mut all = Vec::new();
        let mut page = 0usize;

        while page < MAX_CHANNEL_PAGES {
            let (batch, total) = self.fetch_channel_page(page).await?;
            let batch_len = batch.len();
            let mut added_this_page = 0usize;
            for ch in batch {
                if seen.insert(ch.id) {
                    all.push(ch);
                    added_this_page += 1;
                }
            }
            if let Some(total_count) = total {
                if all.len() >= total_count {
                    break;
                }
            }
            if batch_len == 0 {
                if page == 0 {
                    // 某些反代或严格 1-based 实现对 p=0 返回空，再尝试 p=1
                    page = 1;
                    continue;
                }
                break;
            }
            if added_this_page == 0 {
                // p=0 与 p=1 返回了相同第一页（典型 1-based：p<1 被夹成 1），若已满一页则继续 p=2
                if page == 1 && batch_len >= CHANNEL_PAGE_SIZE {
                    page = 2;
                    continue;
                }
                break;
            }
            if batch_len < CHANNEL_PAGE_SIZE {
                break;
            }
            page += 1;
        }
        all.sort_by_key(|c| c.id);
        Ok(all)
    }

    pub async fn list_options(&self) -> Result<HashMap<String, String>, String> {
        let url = format!("{}/api/option/", self.base_url);
        let resp = self
            .apply_headers(self.http.get(&url))
            .send()
            .await
            .map_err(|e| format!("连接 New API /api/option/ 失败: {e}"))?;
        let body = Self::decode_envelope(resp, "读取 New API 系统选项").await?;
        let mut map = HashMap::new();
        if let Some(arr) = body.get("data").and_then(Value::as_array) {
            for item in arr {
                if let (Some(k), Some(v)) = (
                    item.get("key").and_then(Value::as_str),
                    item.get("value").and_then(Value::as_str),
                ) {
                    map.insert(k.to_string(), v.to_string());
                }
            }
        }
        Ok(map)
    }

    pub async fn create_channel(&self, channel_payload: Value) -> Result<Option<i64>, String> {
        let url = format!("{}/api/channel/", self.base_url);
        let wrapped = json!({
            "mode": "single",
            "channel": channel_payload,
        });
        let resp = self
            .apply_headers(self.http.post(&url).json(&wrapped))
            .send()
            .await
            .map_err(|e| format!("调用 New API 创建渠道失败: {e}"))?;
        let body = Self::decode_envelope(resp, "创建 New API 渠道").await?;
        let created_id = body
            .get("data")
            .and_then(|d| {
                d.get("id")
                    .and_then(Value::as_i64)
                    .or_else(|| d.as_i64())
                    .or_else(|| {
                        d.as_array()
                            .and_then(|arr| arr.first())
                            .and_then(|first| first.get("id").and_then(Value::as_i64))
                    })
            });
        Ok(created_id)
    }

    pub async fn update_channel(&self, payload: Value) -> Result<(), String> {
        let url = format!("{}/api/channel/", self.base_url);
        let resp = self
            .apply_headers(self.http.put(&url).json(&payload))
            .send()
            .await
            .map_err(|e| format!("调用 New API 更新渠道失败: {e}"))?;
        let _ = Self::decode_envelope(resp, "更新 New API 渠道").await?;
        Ok(())
    }

    pub async fn update_option(&self, key: &str, value: &str) -> Result<(), String> {
        let url = format!("{}/api/option/", self.base_url);
        let payload = json!({ "key": key, "value": value });
        let resp = self
            .apply_headers(self.http.put(&url).json(&payload))
            .send()
            .await
            .map_err(|e| format!("更新 New API 选项 {key} 失败: {e}"))?;
        let _ = Self::decode_envelope(resp, &format!("更新 New API 选项 {key}")).await?;
        Ok(())
    }
}

fn parse_csv_models(raw: &str) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for part in raw.split(',') {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            continue;
        }
        if seen.insert(trimmed.to_ascii_lowercase()) {
            out.push(trimmed.to_string());
        }
    }
    out.sort_by_key(|m| m.to_ascii_lowercase());
    out
}

fn parse_remote_channel(value: &Value) -> Option<RemoteChannel> {
    let obj = value.as_object()?;
    let id = obj.get("id").and_then(Value::as_i64)?;
    let name = obj
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let ch_type = obj.get("type").and_then(Value::as_i64).unwrap_or(1) as i32;
    let status = obj.get("status").and_then(Value::as_i64).unwrap_or(1) as i32;
    let group = obj
        .get("group")
        .and_then(Value::as_str)
        .unwrap_or("default")
        .trim()
        .to_string();
    let models = match obj.get("models") {
        Some(Value::String(s)) => parse_csv_models(s),
        Some(Value::Array(arr)) => {
            let joined: Vec<&str> = arr.iter().filter_map(Value::as_str).collect();
            parse_csv_models(&joined.join(","))
        }
        _ => Vec::new(),
    };
    let base_url = obj
        .get("base_url")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .trim_end_matches('/')
        .to_string();
    let priority = obj.get("priority").and_then(Value::as_i64).unwrap_or(0);
    let weight = obj.get("weight").and_then(Value::as_u64).unwrap_or(0) as u32;
    let tag = obj
        .get("tag")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let param_override = match obj.get("param_override") {
        Some(Value::String(s)) => s.trim().to_string(),
        Some(Value::Object(map)) if !map.is_empty() => {
            serde_json::to_string(map).unwrap_or_default()
        }
        _ => String::new(),
    };
    Some(RemoteChannel {
        id,
        name,
        r#type: ch_type,
        status,
        group,
        models,
        base_url,
        priority,
        weight,
        tag,
        param_override,
        raw: obj.clone(),
    })
}

// ─── Diff 与非破坏式 Options 合并引擎 ─────────────────────────────────────────

fn parse_option_json_map(options: &HashMap<String, String>, key: &str) -> Map<String, Value> {
    options
        .get(key)
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default()
}

pub fn compute_options_diff(
    cfg: &NewApiSyncConfig,
    remote_options: &HashMap<String, String>,
) -> OptionsDiff {
    compute_options_diff_at(cfg, remote_options, now_utc_secs())
}

pub fn compute_options_diff_at(
    cfg: &NewApiSyncConfig,
    remote_options: &HashMap<String, String>,
    utc_secs: i64,
) -> OptionsDiff {
    let remote_ratios = parse_option_json_map(remote_options, "GroupRatio");
    let remote_usable = parse_option_json_map(remote_options, "UserUsableGroups");
    let remote_ggr = parse_option_json_map(remote_options, "GroupGroupRatio");

    let managed_groups: HashSet<String> = cfg
        .tiers
        .iter()
        .map(|t| t.group.to_ascii_lowercase())
        .collect();

    let mut preserved_keys = HashSet::new();
    for k in remote_ratios.keys().chain(remote_usable.keys()) {
        if !managed_groups.contains(&k.to_ascii_lowercase()) {
            preserved_keys.insert(k.to_ascii_lowercase());
        }
    }

    let mut merged_ratios: BTreeMap<String, Value> = remote_ratios
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let mut merged_usable: BTreeMap<String, Value> = remote_usable
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    // GroupGroupRatio: { userGroup: { targetGroup: ratio } }
    let mut merged_ggr: BTreeMap<String, BTreeMap<String, Value>> = BTreeMap::new();
    for (ug, val) in &remote_ggr {
        if let Some(inner) = val.as_object() {
            let sub: BTreeMap<String, Value> = inner
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            merged_ggr.insert(ug.clone(), sub);
        }
    }

    let mut ratio_changes = Vec::new();
    let mut usable_changes = Vec::new();
    let mut ggr_changes = Vec::new();

    for tier in &cfg.tiers {
        // 1. GroupRatio（若开启峰谷调度，写入当前时段生效倍率；保留所有其他分组）
        let (effective_ratio, _) = effective_tier_ratio_at(tier, utc_secs);
        let before_ratio = remote_ratios.get(&tier.group).cloned();
        let before_num = before_ratio.as_ref().and_then(Value::as_f64);
        let ratio_changed = match before_num {
            Some(prev) => (prev - effective_ratio).abs() > 1e-6,
            None => true,
        };
        let after_val = json!(effective_ratio);
        merged_ratios.insert(tier.group.clone(), after_val.clone());
        if ratio_changed {
            ratio_changes.push(OptionKeyDiff {
                group: tier.group.clone(),
                action: if before_ratio.is_some() {
                    "update".to_string()
                } else {
                    "add".to_string()
                },
                before: before_ratio.unwrap_or(Value::Null),
                after: after_val,
            });
        }

        // 2. UserUsableGroups（上架且允许前台选择 -> 写入说明；下架或隐藏 -> 仅移除本档位）
        let before_usable = remote_usable.get(&tier.group).cloned();
        let should_expose = tier.enabled && tier.user_selectable;
        if should_expose {
            let after_label = Value::String(tier.label.clone());
            merged_usable.insert(tier.group.clone(), after_label.clone());
            let changed = before_usable
                .as_ref()
                .and_then(Value::as_str)
                .map(|s| s != tier.label)
                .unwrap_or(true);
            if changed {
                usable_changes.push(OptionKeyDiff {
                    group: tier.group.clone(),
                    action: if before_usable.is_some() {
                        "update".to_string()
                    } else {
                        "add".to_string()
                    },
                    before: before_usable.unwrap_or(Value::Null),
                    after: after_label,
                });
            }
        } else {
            merged_usable.remove(&tier.group);
            if let Some(prev) = before_usable {
                usable_changes.push(OptionKeyDiff {
                    group: tier.group.clone(),
                    action: "remove".to_string(),
                    before: prev,
                    after: Value::Null,
                });
            }
        }

        // 3. GroupGroupRatio（VIP / 特殊用户组专属倍率，峰谷时段按同折扣比例联动，非破坏式仅合并本托管分组键）
        let desired_vips: BTreeMap<&str, f64> = if tier.enabled {
            tier.vip_ratios
                .iter()
                .map(|(ug, r)| (ug.as_str(), effective_vip_ratio_at(tier, *r, utc_secs)))
                .collect()
        } else {
            BTreeMap::new()
        };

        // 收集涉及本 tier.group 的全部用户组（远端已有的 + 本次期望的）
        let mut all_ugs: BTreeMap<String, ()> = BTreeMap::new();
        for (ug, inner) in &merged_ggr {
            if inner.contains_key(&tier.group) {
                all_ugs.insert(ug.clone(), ());
            }
        }
        for ug in desired_vips.keys() {
            all_ugs.insert((*ug).to_string(), ());
        }

        for ug in all_ugs.keys() {
            let before_val = remote_ggr
                .get(ug)
                .and_then(Value::as_object)
                .and_then(|o| o.get(&tier.group))
                .cloned();
            let diff_label = format!("{ug} → {}", tier.group);
            if let Some(&want_ratio) = desired_vips.get(ug.as_str()) {
                let entry = merged_ggr.entry(ug.clone()).or_default();
                entry.insert(tier.group.clone(), json!(want_ratio));
                let changed = before_val
                    .as_ref()
                    .and_then(Value::as_f64)
                    .map(|p| (p - want_ratio).abs() > 1e-6)
                    .unwrap_or(true);
                if changed {
                    ggr_changes.push(OptionKeyDiff {
                        group: diff_label,
                        action: if before_val.is_some() {
                            "update".to_string()
                        } else {
                            "add".to_string()
                        },
                        before: before_val.unwrap_or(Value::Null),
                        after: json!(want_ratio),
                    });
                }
            } else if let Some(inner) = merged_ggr.get_mut(ug) {
                inner.remove(&tier.group);
                if inner.is_empty() {
                    merged_ggr.remove(ug);
                }
                if let Some(prev) = before_val {
                    ggr_changes.push(OptionKeyDiff {
                        group: diff_label,
                        action: "remove".to_string(),
                        before: prev,
                        after: Value::Null,
                    });
                }
            }
        }
    }

    let merged_ggr_val = Value::Object(
        merged_ggr
            .into_iter()
            .map(|(ug, sub)| (ug, Value::Object(sub.into_iter().collect())))
            .collect(),
    );

    OptionsDiff {
        sync_enabled: cfg.sync_group_options,
        group_ratio_changes: ratio_changes,
        usable_group_changes: usable_changes,
        group_group_ratio_changes: ggr_changes,
        preserved_remote_groups: preserved_keys.len(),
        merged_group_ratio: Value::Object(merged_ratios.into_iter().collect()),
        merged_usable_groups: Value::Object(merged_usable.into_iter().collect()),
        merged_group_group_ratio: merged_ggr_val,
    }
}

fn urls_share_origin(a: &str, b: &str) -> bool {
    let (Ok(ua), Ok(ub)) = (url::Url::parse(a.trim()), url::Url::parse(b.trim())) else {
        return false;
    };
    ua.host_str()
        .zip(ub.host_str())
        .is_some_and(|(ha, hb)| ha.eq_ignore_ascii_case(hb))
        && ua.port_or_known_default() == ub.port_or_known_default()
}

fn find_external_remote_channel<'a>(
    ext: &ExternalUpstreamChannel,
    remotes: &'a [RemoteChannel],
) -> Option<(&'a RemoteChannel, &'static str)> {
    if let Some(bound_id) = ext.new_api_channel_id {
        if let Some(ch) = remotes.iter().find(|c| c.id == bound_id) {
            return Some((ch, "id"));
        }
    }
    if !ext.name.trim().is_empty() {
        if let Some(ch) = remotes
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(&ext.name))
        {
            return Some((ch, "name"));
        }
    }
    None
}

fn same_json_override(a: &str, b: &str) -> bool {
    let at = a.trim();
    let bt = b.trim();
    if at.is_empty() && bt.is_empty() {
        return true;
    }
    if at == bt {
        return true;
    }
    match (
        serde_json::from_str::<Value>(at),
        serde_json::from_str::<Value>(bt),
    ) {
        (Ok(va), Ok(vb)) => va == vb,
        _ => false,
    }
}

fn channel_has_group(group_csv: &str, target_group: &str) -> bool {
    group_csv
        .split(',')
        .any(|part| part.trim().eq_ignore_ascii_case(target_group))
}

fn find_remote_channel<'a>(
    tier: &PublishTier,
    remotes: &'a [RemoteChannel],
) -> Option<(&'a RemoteChannel, &'static str)> {
    if let Some(bound_id) = tier.new_api_channel_id {
        if let Some(ch) = remotes.iter().find(|c| c.id == bound_id) {
            return Some((ch, "id"));
        }
    }
    if let Some(ch) = remotes
        .iter()
        .find(|c| c.name.eq_ignore_ascii_case(&tier.channel_name))
    {
        return Some((ch, "name"));
    }
    None
}

fn diff_model_lists(before: &[String], after: &[String]) -> (Vec<String>, Vec<String>) {
    let before_set: HashSet<String> = before.iter().map(|s| s.to_ascii_lowercase()).collect();
    let after_set: HashSet<String> = after.iter().map(|s| s.to_ascii_lowercase()).collect();
    let added: Vec<String> = after
        .iter()
        .filter(|m| !before_set.contains(&m.to_ascii_lowercase()))
        .cloned()
        .collect();
    let removed: Vec<String> = before
        .iter()
        .filter(|m| !after_set.contains(&m.to_ascii_lowercase()))
        .cloned()
        .collect();
    (added, removed)
}

pub fn build_diff_report(
    store: &AccountStore,
    cfg: &NewApiSyncConfig,
    keys: &[ApiKeyEntry],
    default_gateway_url: &str,
    connected: bool,
    remote_error: Option<String>,
    remote_version: String,
    remote_channels: &[RemoteChannel],
    remote_options: &HashMap<String, String>,
) -> SyncDiffReport {
    let effective_gateway_url = if cfg.gateway_base_url.trim().is_empty() {
        default_gateway_url.trim_end_matches('/').to_string()
    } else {
        cfg.gateway_base_url.trim_end_matches('/').to_string()
    };

    let mut summary = DiffCounts::default();
    let mut tier_diffs = Vec::with_capacity(cfg.tiers.len());
    let mut bound_channel_map: HashMap<i64, (String, String)> = HashMap::new();

    for tier in &cfg.tiers {
        let uses_a2a = tier.source_mode != "external";
        let uses_ext = tier.source_mode != "agent2api";

        // ── 1) Agent2API 号池上游渠道 ──
        if uses_a2a {
            let models_after = resolve_tier_models(store, tier);
            let (routable_accounts, _) = provider_account_counts(store, &tier.providers);
            let (key_action, key_entry) = inspect_gateway_key(tier, keys);
            let key_masked = key_entry
                .map(|k| api_keys::mask(&k.key))
                .unwrap_or_default();

            let should_be_enabled =
                tier.enabled && (!cfg.auto_disable_empty || !models_after.is_empty());
            let status_after = if should_be_enabled { 1 } else { 2 };

            let mut warnings = Vec::new();
            if tier.providers.is_empty() {
                warnings.push("尚未绑定任何 Agent2API 提供商".to_string());
            } else if models_after.is_empty() {
                warnings.push(if cfg.auto_disable_empty {
                    "当前档位下无可用模型，同步时将自动停用对应 New API 渠道".to_string()
                } else {
                    "当前档位下无可用模型".to_string()
                });
            }
            if effective_gateway_url.contains("127.0.0.1")
                || effective_gateway_url.contains("localhost")
            {
                warnings.push(
                    "回调地址使用回环地址；若 New API 运行在 Docker 容器内，请改为内网/容器可达地址"
                        .to_string(),
                );
            }

            let matched = if connected {
                find_remote_channel(tier, remote_channels)
            } else {
                None
            };

            let (
                matched_by,
                status_before,
                models_before,
                group_before,
                base_url_before,
                remote_id,
                action,
            ) = match matched {
                Some((remote, by)) => {
                    bound_channel_map.insert(remote.id, (tier.id.clone(), tier.label.clone()));
                    let (added, removed) = diff_model_lists(&remote.models, &models_after);
                    let group_changed = !remote.group.eq_ignore_ascii_case(&tier.group);
                    let name_changed = remote.name != tier.channel_name;
                    let url_changed =
                        !remote.base_url.eq_ignore_ascii_case(&effective_gateway_url);
                    let type_changed = remote.r#type != tier.channel_type;
                    let status_changed = remote.status != status_after;
                    let models_changed = !added.is_empty() || !removed.is_empty();

                    let act = if !status_changed
                        && !models_changed
                        && !group_changed
                        && !name_changed
                        && !url_changed
                        && !type_changed
                        && key_action == "unchanged"
                    {
                        "unchanged"
                    } else if status_changed
                        && status_after == 2
                        && !models_changed
                        && !group_changed
                    {
                        "disable_channel"
                    } else if status_changed
                        && status_after == 1
                        && !models_changed
                        && !group_changed
                    {
                        "enable_channel"
                    } else {
                        "update_channel"
                    };

                    (
                        by.to_string(),
                        Some(remote.status),
                        remote.models.clone(),
                        Some(remote.group.clone()),
                        Some(remote.base_url.clone()),
                        Some(remote.id),
                        act.to_string(),
                    )
                }
                None => {
                    if let Some(old_id) = tier.new_api_channel_id {
                        if connected {
                            warnings.push(format!(
                                "原绑定渠道 #{old_id} 在 New API 中已不存在，应用同步将新建渠道"
                            ));
                        }
                    }
                    (
                        "none".to_string(),
                        None,
                        Vec::new(),
                        None,
                        None,
                        tier.new_api_channel_id,
                        "create_channel".to_string(),
                    )
                }
            };

            let (models_added, models_removed) = diff_model_lists(&models_before, &models_after);
            summary.models_added_total += models_added.len();
            summary.models_removed_total += models_removed.len();
            match action.as_str() {
                "create_channel" => summary.create += 1,
                "update_channel" => summary.update += 1,
                "enable_channel" => summary.enable += 1,
                "disable_channel" => summary.disable += 1,
                _ => summary.unchanged += 1,
            }

            tier_diffs.push(TierDiffItem {
                tier_id: tier.id.clone(),
                upstream_kind: "agent2api".to_string(),
                upstream_id: "a2a".to_string(),
                brand: tier.brand.clone(),
                group: tier.group.clone(),
                label: tier.label.clone(),
                channel_name: tier.channel_name.clone(),
                channel_type: tier.channel_type,
                enabled: tier.enabled,
                new_api_channel_id: remote_id,
                matched_by,
                action,
                status_before,
                status_after,
                models_before,
                models_after,
                models_added,
                models_removed,
                group_before,
                group_after: tier.group.clone(),
                base_url_before,
                base_url_after: effective_gateway_url.clone(),
                gateway_key_action: key_action.to_string(),
                gateway_key_masked: key_masked,
                routable_accounts,
                warnings,
            });
        }

        // ── 2) 外站多上游渠道绑定（Claude / GPT / 官转 / 自部署）──
        if uses_ext {
            for ext in &tier.external_channels {
                let matched = if connected {
                    find_external_remote_channel(ext, remote_channels)
                } else {
                    None
                };
                let status_after = if tier.enabled && ext.enabled { 1 } else { 2 };
                let mut warnings = Vec::new();
                if !ext.param_override.is_empty() {
                    warnings.push("含渠道参数改写（param_override，例如强制 Fast / service_tier）".to_string());
                }

                let (
                    matched_by,
                    status_before,
                    models_before,
                    models_after,
                    group_before,
                    base_url_before,
                    base_url_after,
                    remote_id,
                    action,
                ) = match matched {
                    Some((remote, by)) => {
                        bound_channel_map.insert(remote.id, (tier.id.clone(), tier.label.clone()));
                        // 纳管已有渠道时，若未手填 models/base_url，默认沿用远端原值
                        let eff_models = if ext.models.is_empty() {
                            remote.models.clone()
                        } else {
                            ext.models.clone()
                        };
                        let eff_base_url = if ext.base_url.is_empty() {
                            remote.base_url.clone()
                        } else {
                            ext.base_url.clone()
                        };
                        let (added, removed) = diff_model_lists(&remote.models, &eff_models);
                        let group_changed = !channel_has_group(&remote.group, &tier.group);
                        let name_changed = !ext.name.is_empty() && remote.name != ext.name;
                        let url_changed =
                            !eff_base_url.is_empty() && !remote.base_url.eq_ignore_ascii_case(&eff_base_url);
                        let type_changed = remote.r#type != ext.channel_type;
                        let status_changed = remote.status != status_after;
                        let models_changed = !added.is_empty() || !removed.is_empty();
                        let routing_changed =
                            remote.priority != ext.priority || remote.weight != ext.weight;
                        let override_changed = !ext.param_override.is_empty()
                            && !same_json_override(&remote.param_override, &ext.param_override);

                        let act = if !status_changed
                            && !models_changed
                            && !group_changed
                            && !name_changed
                            && !url_changed
                            && !type_changed
                            && !routing_changed
                            && !override_changed
                        {
                            "unchanged"
                        } else if status_changed
                            && status_after == 2
                            && !models_changed
                            && !group_changed
                        {
                            "disable_channel"
                        } else if status_changed
                            && status_after == 1
                            && !models_changed
                            && !group_changed
                        {
                            "enable_channel"
                        } else {
                            "update_channel"
                        };

                        (
                            by.to_string(),
                            Some(remote.status),
                            remote.models.clone(),
                            eff_models,
                            Some(remote.group.clone()),
                            Some(remote.base_url.clone()),
                            eff_base_url,
                            Some(remote.id),
                            act.to_string(),
                        )
                    }
                    None => {
                        if ext.base_url.is_empty() {
                            warnings.push("新建外站渠道缺少 Base URL".to_string());
                        }
                        if ext.api_key.trim().is_empty() {
                            warnings.push("新建外站渠道缺少 API Key".to_string());
                        }
                        if ext.models.is_empty() {
                            warnings.push("新建外站渠道尚未填写模型清单".to_string());
                        }
                        (
                            "none".to_string(),
                            None,
                            Vec::new(),
                            ext.models.clone(),
                            None,
                            None,
                            ext.base_url.clone(),
                            ext.new_api_channel_id,
                            "create_channel".to_string(),
                        )
                    }
                };

                let (models_added, models_removed) = diff_model_lists(&models_before, &models_after);
                summary.models_added_total += models_added.len();
                summary.models_removed_total += models_removed.len();
                match action.as_str() {
                    "create_channel" => summary.create += 1,
                    "update_channel" => summary.update += 1,
                    "enable_channel" => summary.enable += 1,
                    "disable_channel" => summary.disable += 1,
                    _ => summary.unchanged += 1,
                }

                tier_diffs.push(TierDiffItem {
                    tier_id: tier.id.clone(),
                    upstream_kind: "external".to_string(),
                    upstream_id: ext.id.clone(),
                    brand: tier.brand.clone(),
                    group: tier.group.clone(),
                    label: tier.label.clone(),
                    channel_name: ext.name.clone(),
                    channel_type: ext.channel_type,
                    enabled: tier.enabled && ext.enabled,
                    new_api_channel_id: remote_id,
                    matched_by,
                    action,
                    status_before,
                    status_after,
                    models_before,
                    models_after,
                    models_added,
                    models_removed,
                    group_before,
                    group_after: tier.group.clone(),
                    base_url_before,
                    base_url_after,
                    gateway_key_action: if ext.api_key.trim().is_empty() {
                        "remote_kept".to_string()
                    } else {
                        "ext_key_set".to_string()
                    },
                    gateway_key_masked: if ext.api_key.trim().is_empty() {
                        String::new()
                    } else {
                        api_keys::mask(&ext.api_key)
                    },
                    routable_accounts: 0,
                    warnings,
                });
            }
        }
    }

    let options_diff = compute_options_diff(cfg, remote_options);

    let mut legacy_candidate_count = 0usize;
    let classified_remotes: Vec<ClassifiedRemoteChannel> = remote_channels
        .iter()
        .map(|ch| {
            let (classification, bound_tier_id, bound_tier_label) =
                if let Some((tid, tlabel)) = bound_channel_map.get(&ch.id) {
                    ("managed".to_string(), Some(tid.clone()), Some(tlabel.clone()))
                } else if !effective_gateway_url.is_empty()
                    && urls_share_origin(&ch.base_url, &effective_gateway_url)
                {
                    if ch.status == 1 {
                        legacy_candidate_count += 1;
                    }
                    ("legacy_a2a".to_string(), None, None)
                } else {
                    ("external".to_string(), None, None)
                };
            ClassifiedRemoteChannel {
                id: ch.id,
                name: ch.name.clone(),
                r#type: ch.r#type,
                status: ch.status,
                group: ch.group.clone(),
                base_url: ch.base_url.clone(),
                model_count: ch.models.len(),
                models_sample: ch.models.iter().take(6).cloned().collect(),
                classification,
                bound_tier_id,
                bound_tier_label,
            }
        })
        .collect();

    SyncDiffReport {
        connected,
        remote_error,
        remote_version,
        gateway_base_url: effective_gateway_url,
        tiers: tier_diffs,
        options_diff,
        remote_channels: classified_remotes,
        legacy_candidate_count,
        summary,
    }
}

/// 为某个档位确保专属隔离网关 Key 存在且 `allowed_providers` 与档位对齐。
fn ensure_tier_gateway_key(tier: &mut PublishTier) -> Result<(ApiKeyEntry, bool), String> {
    let existing_keys = api_keys::list();
    let tier_pool = tier.account_pool.trim().to_ascii_lowercase();
    if let Some(id) = tier.gateway_key_id.as_deref() {
        if let Some(entry) = existing_keys.into_iter().find(|k| k.id == id && k.is_usable()) {
            let needs_update = !entry.enabled
                || !same_provider_set(&entry.allowed_providers, &tier.providers)
                || entry.account_pool != tier_pool;
            if needs_update {
                let updated = api_keys::update(
                    &entry.id,
                    None,
                    Some(true),
                    Some(tier.providers.clone()),
                    None,
                    Some(tier_pool),
                )?;
                return Ok((updated, false));
            }
            return Ok((entry, false));
        }
    }
    let key_name = format!("[NewAPI] {}", tier.group);
    let generated = api_keys::generate();
    let created = api_keys::add(
        &key_name,
        Some(generated.as_str()),
        tier.providers.clone(),
        Vec::new(),
        Some(tier_pool.as_str()),
    )?;
    tier.gateway_key_id = Some(created.id.clone());
    Ok((created, true))
}

fn build_update_channel_payload(
    remote: &RemoteChannel,
    tier: &PublishTier,
    gateway_base_url: &str,
    models_csv: &str,
    status_after: i32,
    new_key: Option<&str>,
) -> Value {
    let mut obj = remote.raw.clone();
    obj.insert("id".to_string(), json!(remote.id));
    obj.insert("name".to_string(), json!(tier.channel_name));
    obj.insert("type".to_string(), json!(tier.channel_type));
    obj.insert("base_url".to_string(), json!(gateway_base_url));
    obj.insert("models".to_string(), json!(models_csv));
    obj.insert("group".to_string(), json!(tier.group));
    obj.insert("groups".to_string(), json!([tier.group]));
    obj.insert("status".to_string(), json!(status_after));
    obj.insert("priority".to_string(), json!(tier.priority));
    obj.insert("weight".to_string(), json!(tier.weight));
    match new_key {
        Some(k) if !k.is_empty() => {
            obj.insert("key".to_string(), json!(k));
        }
        _ => {
            // 不覆盖 New API 已保存的渠道密钥
            obj.remove("key");
        }
    }
    Value::Object(obj)
}

/// 执行 Diff 并实际推送变更到 New API。
pub async fn apply_sync(
    db: Option<&Db>,
    store: &AccountStore,
    cfg: &mut NewApiSyncConfig,
    default_gateway_url: &str,
    only_tier_ids: Option<&[String]>,
    sync_options_override: Option<bool>,
    force_sync_key: bool,
) -> Result<SyncApplyReport, String> {
    let client = NewApiClient::new(&cfg.base_url, &cfg.admin_token, &cfg.admin_user_id)?;
    let mut remote_channels = client.list_channels().await?;
    let remote_options = client.list_options().await.unwrap_or_default();

    let effective_gateway_url = if cfg.gateway_base_url.trim().is_empty() {
        default_gateway_url.trim_end_matches('/').to_string()
    } else {
        cfg.gateway_base_url.trim_end_matches('/').to_string()
    };

    let selected_set: Option<HashSet<String>> = only_tier_ids.map(|ids| {
        ids.iter()
            .map(|id| id.trim().to_ascii_lowercase())
            .filter(|id| !id.is_empty())
            .collect()
    });

    let mut results = Vec::new();
    let mut created_cnt = 0usize;
    let mut updated_cnt = 0usize;
    let mut disabled_cnt = 0usize;
    let mut unchanged_cnt = 0usize;
    let mut failed_cnt = 0usize;

    for tier in &mut cfg.tiers {
        if let Some(ref set) = selected_set {
            if !set.contains(&tier.id.to_ascii_lowercase()) {
                continue;
            }
        }

        let uses_a2a = tier.source_mode != "external";
        let uses_ext = tier.source_mode != "agent2api";

        // ── 1) 应用 Agent2API 号池渠道 ──
        if uses_a2a {
            let models_after = resolve_tier_models(store, tier);
            let models_csv = models_after.join(",");
            let should_be_enabled =
                tier.enabled && (!cfg.auto_disable_empty || !models_after.is_empty());
            let status_after = if should_be_enabled { 1 } else { 2 };

            let (key_entry, key_created) = match ensure_tier_gateway_key(tier) {
                Ok(pair) => pair,
                Err(err) => {
                    failed_cnt += 1;
                    results.push(TierApplyResult {
                        tier_id: tier.id.clone(),
                        group: tier.group.clone(),
                        channel_name: tier.channel_name.clone(),
                        action: "key_error".to_string(),
                        success: false,
                        channel_id: tier.new_api_channel_id,
                        gateway_key_id: tier.gateway_key_id.clone(),
                        model_count: models_after.len(),
                        message: format!("准备隔离网关 Key 失败: {err}"),
                    });
                    continue;
                }
            };

            let existing = find_remote_channel(tier, &remote_channels).map(|(c, _)| c.clone());
            match existing {
                Some(remote) => {
                    let (added, removed) = diff_model_lists(&remote.models, &models_after);
                    let needs_update = force_sync_key
                        || key_created
                        || remote.status != status_after
                        || !added.is_empty()
                        || !removed.is_empty()
                        || !remote.group.eq_ignore_ascii_case(&tier.group)
                        || remote.name != tier.channel_name
                        || !remote.base_url.eq_ignore_ascii_case(&effective_gateway_url)
                        || remote.r#type != tier.channel_type
                        || remote.priority != tier.priority
                        || remote.weight != tier.weight;

                    tier.new_api_channel_id = Some(remote.id);

                    if !needs_update {
                        unchanged_cnt += 1;
                        results.push(TierApplyResult {
                            tier_id: tier.id.clone(),
                            group: tier.group.clone(),
                            channel_name: tier.channel_name.clone(),
                            action: "unchanged".to_string(),
                            success: true,
                            channel_id: Some(remote.id),
                            gateway_key_id: tier.gateway_key_id.clone(),
                            model_count: models_after.len(),
                            message: "已与现网一致，无需变更".to_string(),
                        });
                    } else {
                        let send_key = if force_sync_key || key_created {
                            Some(key_entry.key.as_str())
                        } else {
                            None
                        };
                        let payload = build_update_channel_payload(
                            &remote,
                            tier,
                            &effective_gateway_url,
                            &models_csv,
                            status_after,
                            send_key,
                        );
                        match client.update_channel(payload).await {
                            Ok(()) => {
                                let action = if remote.status != status_after && status_after == 2 {
                                    disabled_cnt += 1;
                                    "disable_channel"
                                } else {
                                    updated_cnt += 1;
                                    "update_channel"
                                };
                                results.push(TierApplyResult {
                                    tier_id: tier.id.clone(),
                                    group: tier.group.clone(),
                                    channel_name: tier.channel_name.clone(),
                                    action: action.to_string(),
                                    success: true,
                                    channel_id: Some(remote.id),
                                    gateway_key_id: tier.gateway_key_id.clone(),
                                    model_count: models_after.len(),
                                    message: format!(
                                        "已同步渠道 #{}（+{} / -{} 模型，共 {} 个）",
                                        remote.id,
                                        added.len(),
                                        removed.len(),
                                        models_after.len()
                                    ),
                                });
                            }
                            Err(err) => {
                                failed_cnt += 1;
                                results.push(TierApplyResult {
                                    tier_id: tier.id.clone(),
                                    group: tier.group.clone(),
                                    channel_name: tier.channel_name.clone(),
                                    action: "update_channel".to_string(),
                                    success: false,
                                    channel_id: Some(remote.id),
                                    gateway_key_id: tier.gateway_key_id.clone(),
                                    model_count: models_after.len(),
                                    message: err,
                                });
                            }
                        }
                    }
                }
                None => {
                    let create_payload = json!({
                        "name": tier.channel_name,
                        "type": tier.channel_type,
                        "key": key_entry.key,
                        "base_url": effective_gateway_url,
                        "models": models_csv,
                        "group": tier.group,
                        "groups": [tier.group],
                        "status": status_after,
                        "priority": tier.priority,
                        "weight": tier.weight,
                    });
                    match client.create_channel(create_payload).await {
                        Ok(mut new_id) => {
                            if new_id.is_none() {
                                if let Ok(refreshed) = client.list_channels().await {
                                    remote_channels = refreshed;
                                    new_id = remote_channels
                                        .iter()
                                        .rev()
                                        .find(|c| c.name.eq_ignore_ascii_case(&tier.channel_name))
                                        .map(|c| c.id);
                                }
                            }
                            if let Some(id) = new_id {
                                tier.new_api_channel_id = Some(id);
                            }
                            created_cnt += 1;
                            results.push(TierApplyResult {
                                tier_id: tier.id.clone(),
                                group: tier.group.clone(),
                                channel_name: tier.channel_name.clone(),
                                action: "create_channel".to_string(),
                                success: true,
                                channel_id: new_id,
                                gateway_key_id: tier.gateway_key_id.clone(),
                                model_count: models_after.len(),
                                message: match new_id {
                                    Some(id) => format!(
                                        "已创建 New API 渠道 #{id}（{} 个模型）",
                                        models_after.len()
                                    ),
                                    None => format!(
                                        "已创建 New API 渠道（{} 个模型）",
                                        models_after.len()
                                    ),
                                },
                            });
                        }
                        Err(err) => {
                            failed_cnt += 1;
                            results.push(TierApplyResult {
                                tier_id: tier.id.clone(),
                                group: tier.group.clone(),
                                channel_name: tier.channel_name.clone(),
                                action: "create_channel".to_string(),
                                success: false,
                                channel_id: None,
                                gateway_key_id: tier.gateway_key_id.clone(),
                                model_count: models_after.len(),
                                message: err,
                            });
                        }
                    }
                }
            }
        }

        // ── 2) 应用外站多上游渠道（支持纳管已有 ID 或新建外站渠道 + param_override）──
        if uses_ext {
            let tier_id_str = tier.id.clone();
            let tier_group_str = tier.group.clone();
            let tier_enabled = tier.enabled;
            for ext in &mut tier.external_channels {
                let status_after = if tier_enabled && ext.enabled { 1 } else { 2 };
                let existing =
                    find_external_remote_channel(ext, &remote_channels).map(|(c, _)| c.clone());
                match existing {
                    Some(remote) => {
                        let eff_models = if ext.models.is_empty() {
                            remote.models.clone()
                        } else {
                            ext.models.clone()
                        };
                        let eff_base_url = if ext.base_url.is_empty() {
                            remote.base_url.clone()
                        } else {
                            ext.base_url.clone()
                        };
                        let (added, removed) = diff_model_lists(&remote.models, &eff_models);
                        let group_changed = !channel_has_group(&remote.group, &tier_group_str);
                        let name_changed = !ext.name.is_empty() && remote.name != ext.name;
                        let url_changed = !eff_base_url.is_empty()
                            && !remote.base_url.eq_ignore_ascii_case(&eff_base_url);
                        let type_changed = remote.r#type != ext.channel_type;
                        let status_changed = remote.status != status_after;
                        let routing_changed =
                            remote.priority != ext.priority || remote.weight != ext.weight;
                        let override_changed = !ext.param_override.is_empty()
                            && !same_json_override(&remote.param_override, &ext.param_override);
                        let send_ext_key = !ext.api_key.trim().is_empty() && force_sync_key;
                        let needs_update = send_ext_key
                            || status_changed
                            || !added.is_empty()
                            || !removed.is_empty()
                            || group_changed
                            || name_changed
                            || url_changed
                            || type_changed
                            || routing_changed
                            || override_changed;

                        ext.new_api_channel_id = Some(remote.id);

                        if !needs_update {
                            unchanged_cnt += 1;
                            results.push(TierApplyResult {
                                tier_id: tier_id_str.clone(),
                                group: tier_group_str.clone(),
                                channel_name: ext.name.clone(),
                                action: "unchanged".to_string(),
                                success: true,
                                channel_id: Some(remote.id),
                                gateway_key_id: None,
                                model_count: eff_models.len(),
                                message: "外站渠道已与现网一致".to_string(),
                            });
                            continue;
                        }

                        // 若渠道原先同时挂了其他分组，保留其他分组并确保包含本档位分组，避免误断旧业务
                        let mut merged_groups: Vec<String> = remote
                            .group
                            .split(',')
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty())
                            .collect();
                        if !merged_groups
                            .iter()
                            .any(|g| g.eq_ignore_ascii_case(&tier_group_str))
                        {
                            merged_groups.push(tier_group_str.clone());
                        }
                        let merged_group_csv = merged_groups.join(",");

                        let mut obj = remote.raw.clone();
                        obj.insert("id".to_string(), json!(remote.id));
                        if !ext.name.is_empty() {
                            obj.insert("name".to_string(), json!(ext.name));
                        }
                        obj.insert("type".to_string(), json!(ext.channel_type));
                        if !eff_base_url.is_empty() {
                            obj.insert("base_url".to_string(), json!(eff_base_url));
                        }
                        obj.insert("models".to_string(), json!(eff_models.join(",")));
                        obj.insert("group".to_string(), json!(merged_group_csv));
                        obj.insert("groups".to_string(), json!(merged_groups));
                        obj.insert("status".to_string(), json!(status_after));
                        obj.insert("priority".to_string(), json!(ext.priority));
                        obj.insert("weight".to_string(), json!(ext.weight));
                        if !ext.param_override.is_empty() {
                            obj.insert("param_override".to_string(), json!(ext.param_override));
                        }
                        if send_ext_key {
                            obj.insert("key".to_string(), json!(ext.api_key));
                        } else {
                            obj.remove("key");
                        }

                        match client.update_channel(Value::Object(obj)).await {
                            Ok(()) => {
                                let act = if status_changed && status_after == 2 {
                                    disabled_cnt += 1;
                                    "disable_channel"
                                } else {
                                    updated_cnt += 1;
                                    "update_channel"
                                };
                                results.push(TierApplyResult {
                                    tier_id: tier_id_str.clone(),
                                    group: tier_group_str.clone(),
                                    channel_name: ext.name.clone(),
                                    action: act.to_string(),
                                    success: true,
                                    channel_id: Some(remote.id),
                                    gateway_key_id: None,
                                    model_count: eff_models.len(),
                                    message: format!(
                                        "已同步外站渠道 #{}（{} 个模型）",
                                        remote.id,
                                        eff_models.len()
                                    ),
                                });
                            }
                            Err(err) => {
                                failed_cnt += 1;
                                results.push(TierApplyResult {
                                    tier_id: tier_id_str.clone(),
                                    group: tier_group_str.clone(),
                                    channel_name: ext.name.clone(),
                                    action: "update_channel".to_string(),
                                    success: false,
                                    channel_id: Some(remote.id),
                                    gateway_key_id: None,
                                    model_count: eff_models.len(),
                                    message: err,
                                });
                            }
                        }
                    }
                    None => {
                        if ext.base_url.is_empty() || ext.api_key.trim().is_empty() {
                            failed_cnt += 1;
                            results.push(TierApplyResult {
                                tier_id: tier_id_str.clone(),
                                group: tier_group_str.clone(),
                                channel_name: ext.name.clone(),
                                action: "create_channel".to_string(),
                                success: false,
                                channel_id: None,
                                gateway_key_id: None,
                                model_count: ext.models.len(),
                                message: "新建外站渠道需同时填写 Base URL 与 API Key（或填写已有 New API 渠道 ID 进行纳管）".to_string(),
                            });
                            continue;
                        }
                        let mut create_obj = Map::new();
                        create_obj.insert("name".to_string(), json!(ext.name));
                        create_obj.insert("type".to_string(), json!(ext.channel_type));
                        create_obj.insert("key".to_string(), json!(ext.api_key));
                        create_obj.insert("base_url".to_string(), json!(ext.base_url));
                        create_obj.insert("models".to_string(), json!(ext.models.join(",")));
                        create_obj.insert("group".to_string(), json!(tier_group_str));
                        create_obj.insert("groups".to_string(), json!([tier_group_str]));
                        create_obj.insert("status".to_string(), json!(status_after));
                        create_obj.insert("priority".to_string(), json!(ext.priority));
                        create_obj.insert("weight".to_string(), json!(ext.weight));
                        if !ext.param_override.is_empty() {
                            create_obj
                                .insert("param_override".to_string(), json!(ext.param_override));
                        }
                        match client.create_channel(Value::Object(create_obj)).await {
                            Ok(mut new_id) => {
                                if new_id.is_none() {
                                    if let Ok(refreshed) = client.list_channels().await {
                                        remote_channels = refreshed;
                                        new_id = remote_channels
                                            .iter()
                                            .rev()
                                            .find(|c| c.name.eq_ignore_ascii_case(&ext.name))
                                            .map(|c| c.id);
                                    }
                                }
                                if let Some(id) = new_id {
                                    ext.new_api_channel_id = Some(id);
                                }
                                created_cnt += 1;
                                results.push(TierApplyResult {
                                    tier_id: tier_id_str.clone(),
                                    group: tier_group_str.clone(),
                                    channel_name: ext.name.clone(),
                                    action: "create_channel".to_string(),
                                    success: true,
                                    channel_id: new_id,
                                    gateway_key_id: None,
                                    model_count: ext.models.len(),
                                    message: match new_id {
                                        Some(id) => format!(
                                            "已创建外站渠道 #{id}（{} 个模型）",
                                            ext.models.len()
                                        ),
                                        None => format!(
                                            "已创建外站渠道（{} 个模型）",
                                            ext.models.len()
                                        ),
                                    },
                                });
                            }
                            Err(err) => {
                                failed_cnt += 1;
                                results.push(TierApplyResult {
                                    tier_id: tier_id_str.clone(),
                                    group: tier_group_str.clone(),
                                    channel_name: ext.name.clone(),
                                    action: "create_channel".to_string(),
                                    success: false,
                                    channel_id: None,
                                    gateway_key_id: None,
                                    model_count: ext.models.len(),
                                    message: err,
                                });
                            }
                        }
                    }
                }
            }
        }
    }

    // 非破坏式同步 GroupRatio、UserUsableGroups 与 VIP 专属 GroupGroupRatio
    let mut options_updated = Vec::new();
    let should_sync_options = sync_options_override.unwrap_or(cfg.sync_group_options);
    if should_sync_options && !cfg.tiers.is_empty() {
        let opt_diff = compute_options_diff(cfg, &remote_options);
        if !opt_diff.group_ratio_changes.is_empty() {
            if let Ok(encoded) = serde_json::to_string(&opt_diff.merged_group_ratio) {
                match client.update_option("GroupRatio", &encoded).await {
                    Ok(()) => options_updated.push("GroupRatio".to_string()),
                    Err(err) => {
                        failed_cnt += 1;
                        logging::log_with_level(
                            "[NewApiSync]",
                            &format!("更新 GroupRatio 失败: {err}"),
                            "error",
                        );
                    }
                }
            }
        }
        if !opt_diff.usable_group_changes.is_empty() {
            if let Ok(encoded) = serde_json::to_string(&opt_diff.merged_usable_groups) {
                match client.update_option("UserUsableGroups", &encoded).await {
                    Ok(()) => options_updated.push("UserUsableGroups".to_string()),
                    Err(err) => {
                        failed_cnt += 1;
                        logging::log_with_level(
                            "[NewApiSync]",
                            &format!("更新 UserUsableGroups 失败: {err}"),
                            "error",
                        );
                    }
                }
            }
        }
        if !opt_diff.group_group_ratio_changes.is_empty() {
            if let Ok(encoded) = serde_json::to_string(&opt_diff.merged_group_group_ratio) {
                match client.update_option("GroupGroupRatio", &encoded).await {
                    Ok(()) => options_updated.push("GroupGroupRatio".to_string()),
                    Err(err) => {
                        failed_cnt += 1;
                        logging::log_with_level(
                            "[NewApiSync]",
                            &format!("更新 GroupGroupRatio 失败: {err}"),
                            "error",
                        );
                    }
                }
            }
        }
    }

    let summary = LastSyncSummary {
        synced_at_ms: logging::now_ms(),
        created: created_cnt,
        updated: updated_cnt,
        disabled: disabled_cnt,
        unchanged: unchanged_cnt,
        failed: failed_cnt,
        options_updated: options_updated.clone(),
    };
    cfg.last_sync = Some(summary.clone());

    if let Some(db) = db {
        if let Err(err) = save_config(db, cfg) {
            logging::log_with_level(
                "[NewApiSync]",
                &format!("回写同步状态到 kv.newApiSync 失败: {err}"),
                "error",
            );
        }
    }

    logging::log_with_level(
        "[NewApiSync]",
        &format!(
            "New API 同步完成：新建 {}，更新 {}，停用 {}，无变化 {}，失败 {}，选项更新 [{}]",
            created_cnt,
            updated_cnt,
            disabled_cnt,
            unchanged_cnt,
            failed_cnt,
            options_updated.join(", ")
        ),
        if failed_cnt > 0 { "error" } else { "info" },
    );

    Ok(SyncApplyReport {
        results,
        options_updated,
        summary,
    })
}

/// 切换远端任意 New API 渠道的启停状态（用于平滑停用旧的扁平渠道，不做删除）。
pub async fn toggle_remote_channel(
    cfg: &NewApiSyncConfig,
    channel_id: i64,
    enabled: bool,
) -> Result<i32, String> {
    let client = NewApiClient::new(&cfg.base_url, &cfg.admin_token, &cfg.admin_user_id)?;
    let channels = client.list_channels().await?;
    let Some(remote) = channels.into_iter().find(|c| c.id == channel_id) else {
        return Err(format!("New API 中未找到渠道 #{channel_id}"));
    };
    let next_status = if enabled { 1 } else { 2 };
    let mut obj = remote.raw.clone();
    obj.insert("id".to_string(), json!(remote.id));
    obj.insert("status".to_string(), json!(next_status));
    obj.remove("key");
    client.update_channel(Value::Object(obj)).await?;
    Ok(next_status)
}

// ─── 分组级峰谷定时倍率巡检与校准 ────────────────────────────────────────────

static PEAK_SCHEDULER_STARTED: AtomicBool = AtomicBool::new(false);
static LAST_PEAK_APPLIED: OnceLock<Mutex<HashMap<String, f64>>> = OnceLock::new();

fn last_peak_map() -> &'static Mutex<HashMap<String, f64>> {
    LAST_PEAK_APPLIED.get_or_init(|| Mutex::new(HashMap::new()))
}

/// 检查所有开启 `peak_schedule` 的托管分组并在跨过峰/谷窗口时（或 `force = true`）
/// 非破坏式同步更新 New API `GroupRatio` 及同折扣比例联动的 `GroupGroupRatio`（VIP）。
/// 平时未跨窗口时不发起任何 HTTP 请求。
pub async fn reconcile_peak_ratios_once(
    cfg: &NewApiSyncConfig,
    utc_secs: i64,
    force: bool,
) -> Result<PeakReconcileReport, String> {
    let checked_at_ms = logging::now_ms();
    let scheduled: Vec<(&PublishTier, f64, PeakWindowState, Vec<(String, f64)>)> = cfg
        .tiers
        .iter()
        .filter(|t| t.enabled && t.peak_schedule.as_ref().is_some_and(|p| p.enabled))
        .map(|t| {
            let (eff, st) = effective_tier_ratio_at(t, utc_secs);
            let vip_effs: Vec<(String, f64)> = t
                .vip_ratios
                .iter()
                .map(|(ug, base_vip)| (ug.clone(), effective_vip_ratio_at(t, *base_vip, utc_secs)))
                .collect();
            (t, eff, st, vip_effs)
        })
        .collect();

    if scheduled.is_empty() {
        return Ok(PeakReconcileReport {
            checked_at_ms,
            updated: false,
            items: Vec::new(),
            message: "当前没有启用峰谷定时倍率的分组".to_string(),
        });
    }

    if cfg.base_url.trim().is_empty() || cfg.admin_token.trim().is_empty() {
        return Err("尚未配置 New API 地址或管理员令牌，无法执行峰谷倍率校准".to_string());
    }

    if !force {
        let all_matched_cache = last_peak_map()
            .lock()
            .map(|guard| {
                scheduled.iter().all(|(t, eff, _, vip_effs)| {
                    let retail_ok = guard
                        .get(&t.group)
                        .is_some_and(|prev| (prev - *eff).abs() <= 1e-6);
                    let vips_ok = vip_effs.iter().all(|(ug, v_eff)| {
                        let key = format!("ggr:{ug}:{}", t.group);
                        guard
                            .get(&key)
                            .is_some_and(|prev| (prev - *v_eff).abs() <= 1e-6)
                    });
                    retail_ok && vips_ok
                })
            })
            .unwrap_or(false);
        if all_matched_cache {
            let mut items = Vec::new();
            for (t, eff, st, vip_effs) in &scheduled {
                items.push(PeakReconcileItem {
                    tier_id: t.id.clone(),
                    group: t.group.clone(),
                    phase: st.active_phase.clone(),
                    before_ratio: Some(*eff),
                    after_ratio: *eff,
                    changed: false,
                });
                for (ug, v_eff) in vip_effs {
                    items.push(PeakReconcileItem {
                        tier_id: t.id.clone(),
                        group: format!("{ug} → {}", t.group),
                        phase: st.active_phase.clone(),
                        before_ratio: Some(*v_eff),
                        after_ratio: *v_eff,
                        changed: false,
                    });
                }
            }
            return Ok(PeakReconcileReport {
                checked_at_ms,
                updated: false,
                items,
                message: "所有峰谷分组（含 VIP 联动倍率）均处于当前时段目标值，无需调用 New API"
                    .to_string(),
            });
        }
    }

    let client = NewApiClient::new(&cfg.base_url, &cfg.admin_token, &cfg.admin_user_id)?;
    let remote_options = client.list_options().await?;
    let remote_ratios = parse_option_json_map(&remote_options, "GroupRatio");
    let mut merged: BTreeMap<String, Value> = remote_ratios
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();

    let remote_ggr = parse_option_json_map(&remote_options, "GroupGroupRatio");
    let mut merged_ggr: BTreeMap<String, BTreeMap<String, Value>> = BTreeMap::new();
    for (ug, val) in &remote_ggr {
        if let Some(inner) = val.as_object() {
            merged_ggr.insert(
                ug.clone(),
                inner.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
            );
        }
    }

    let mut items = Vec::with_capacity(scheduled.len());
    let mut any_ratio_changed = false;
    let mut any_ggr_changed = false;
    for (tier, eff, st, vip_effs) in &scheduled {
        let before = remote_ratios.get(&tier.group).and_then(Value::as_f64);
        let changed = before.map(|b| (b - *eff).abs() > 1e-6).unwrap_or(true);
        if changed {
            merged.insert(tier.group.clone(), json!(*eff));
            any_ratio_changed = true;
        }
        items.push(PeakReconcileItem {
            tier_id: tier.id.clone(),
            group: tier.group.clone(),
            phase: st.active_phase.clone(),
            before_ratio: before,
            after_ratio: *eff,
            changed,
        });

        for (ug, v_eff) in vip_effs {
            let before_vip = remote_ggr
                .get(ug)
                .and_then(Value::as_object)
                .and_then(|o| o.get(&tier.group))
                .and_then(Value::as_f64);
            let vip_changed = before_vip
                .map(|b| (b - *v_eff).abs() > 1e-6)
                .unwrap_or(true);
            if vip_changed {
                merged_ggr
                    .entry(ug.clone())
                    .or_default()
                    .insert(tier.group.clone(), json!(*v_eff));
                any_ggr_changed = true;
            }
            items.push(PeakReconcileItem {
                tier_id: tier.id.clone(),
                group: format!("{ug} → {}", tier.group),
                phase: st.active_phase.clone(),
                before_ratio: before_vip,
                after_ratio: *v_eff,
                changed: vip_changed,
            });
        }
    }

    if any_ratio_changed {
        let encoded = serde_json::to_string(&Value::Object(merged.into_iter().collect()))
            .map_err(|e| format!("编码 GroupRatio 失败: {e}"))?;
        client.update_option("GroupRatio", &encoded).await?;
    }
    if any_ggr_changed {
        let ggr_val = Value::Object(
            merged_ggr
                .into_iter()
                .map(|(ug, inner)| (ug, Value::Object(inner.into_iter().collect())))
                .collect(),
        );
        let encoded = serde_json::to_string(&ggr_val)
            .map_err(|e| format!("编码 GroupGroupRatio 失败: {e}"))?;
        client.update_option("GroupGroupRatio", &encoded).await?;
    }

    let any_changed = any_ratio_changed || any_ggr_changed;
    if any_changed {
        let summary_parts: Vec<String> = items
            .iter()
            .filter(|i| i.changed)
            .map(|i| {
                format!(
                    "{}: {:?} -> {} ({})",
                    i.group, i.before_ratio, i.after_ratio, i.phase
                )
            })
            .collect();
        logging::log_with_level(
            "[NewApiSync]",
            &format!("已自动校准分组峰谷倍率：{}", summary_parts.join("；")),
            "info",
        );
    }

    if let Ok(mut guard) = last_peak_map().lock() {
        for (tier, eff, _, vip_effs) in &scheduled {
            guard.insert(tier.group.clone(), *eff);
            for (ug, v_eff) in vip_effs {
                guard.insert(format!("ggr:{ug}:{}", tier.group), *v_eff);
            }
        }
    }

    Ok(PeakReconcileReport {
        checked_at_ms,
        updated: any_changed,
        items,
        message: if any_changed {
            if any_ggr_changed {
                "已按当前时段将峰谷倍率（含 VIP 同比例折扣）同步至 New API".to_string()
            } else {
                "已按当前时段将峰谷倍率同步至 New API".to_string()
            }
        } else {
            "远端 GroupRatio 与 GroupGroupRatio 已与当前峰谷时段一致".to_string()
        },
    })
}

/// 启动后台分组峰谷定时倍率巡检任务（每 60 秒内存判定，仅在跨过峰/谷边界时写 New API）。
pub fn spawn_peak_scheduler(db: Db) {
    if PEAK_SCHEDULER_STARTED.swap(true, Ordering::SeqCst) {
        return;
    }
    crate::spawn_task(async move {
        tokio::time::sleep(Duration::from_secs(8)).await;
        let mut interval = tokio::time::interval(Duration::from_secs(60));
        loop {
            interval.tick().await;
            if crate::server::standby::is_draining() {
                continue;
            }
            let db_clone = db.clone();
            let cfg = match tokio::task::spawn_blocking(move || load_config(Some(&db_clone))).await
            {
                Ok(c) => c,
                Err(_) => continue,
            };
            let has_active_peak = cfg
                .tiers
                .iter()
                .any(|t| t.enabled && t.peak_schedule.as_ref().is_some_and(|p| p.enabled));
            if !has_active_peak
                || cfg.base_url.trim().is_empty()
                || cfg.admin_token.trim().is_empty()
            {
                continue;
            }
            if let Err(err) = reconcile_peak_ratios_once(&cfg, now_utc_secs(), false).await {
                logging::log_with_level(
                    "[NewApiSync]",
                    &format!("分组峰谷定时倍率巡检失败: {err}"),
                    "error",
                );
            }
        }
    });
}

// ─── 单源导出前台 sub2-catalog.json ──────────────────────────────────────────

fn brand_id_for_catalog(brand: &str) -> &'static str {
    let b = brand.trim().to_ascii_lowercase();
    if b.contains("claude") || b.contains("anthropic") {
        "claude"
    } else if b.contains("openai") || b.contains("gpt") || b.contains("codex") {
        "openai"
    } else if b.contains("gemini") || b.contains("google") {
        "gemini"
    } else if b.contains("图") || b.contains("视频") || b.contains("media") || b.contains("muse") {
        "media"
    } else {
        "cn"
    }
}

/// 将编排台中的全站档位直接编译为前端 Sub2API 覆盖层使用的 `sub2-catalog.json`（单源真理）。
pub fn export_sub2_catalog(cfg: &NewApiSyncConfig) -> Value {
    let mut groups_map = Map::new();
    for (idx, tier) in cfg.tiers.iter().enumerate() {
        if !tier.enabled {
            continue;
        }
        let brand_id = brand_id_for_catalog(&tier.brand);
        let order = if tier.sort_order != 0 {
            tier.sort_order
        } else {
            ((idx + 1) * 10) as i32
        };
        let mut entry = Map::new();
        entry.insert("brand".to_string(), json!(brand_id));
        entry.insert("title".to_string(), json!(tier.label));
        if !tier.badge.is_empty() {
            entry.insert("badge".to_string(), json!(tier.badge));
        }
        if !tier.description.is_empty() {
            entry.insert("description".to_string(), json!(tier.description));
        }
        entry.insert("order".to_string(), json!(order));
        entry.insert("baseRatio".to_string(), json!(tier.ratio));
        if !tier.vip_ratios.is_empty() {
            entry.insert("vipRatios".to_string(), json!(tier.vip_ratios));
        }
        if let Some(ref ps) = tier.peak_schedule {
            if ps.enabled {
                entry.insert(
                    "peakSchedule".to_string(),
                    json!({
                        "enabled": true,
                        "offPeakStart": ps.off_peak_start,
                        "offPeakEnd": ps.off_peak_end,
                        "offPeakRatio": ps.off_peak_ratio,
                        "peakRatio": tier.ratio,
                        "utcOffsetHours": ps.utc_offset_hours,
                    }),
                );
            }
        }
        groups_map.insert(tier.group.clone(), Value::Object(entry));
    }

    json!({
        "siteName": "pinhaozhan",
        "pricingNotice": "本站采用 1:1 人民币余额实扣（所见即实付人民币 ¥ / 1M tokens，无美元汇率换算套路）",
        "hiddenGroups": ["default", "staff", "auto", "vip004us"],
        "brands": [
            { "id": "claude", "label": "Claude", "subtitle": "Anthropic 全系列 · 编程与推理主力", "accent": "#d97757", "tint": "rgba(217, 119, 87, 0.08)" },
            { "id": "openai", "label": "OpenAI (GPT)", "subtitle": "GPT / Codex 全系列 · 不降智与极速多档可选", "accent": "#10a37f", "tint": "rgba(16, 163, 127, 0.08)" },
            { "id": "cn", "label": "国产模型", "subtitle": "DeepSeek / GLM / Kimi / MiniMax / Qwen / 豆包", "accent": "#2563eb", "tint": "rgba(37, 99, 235, 0.08)" },
            { "id": "gemini", "label": "Gemini", "subtitle": "Google Gemini 多模态与超长上下文", "accent": "#4f46e5", "tint": "rgba(79, 70, 229, 0.08)" },
            { "id": "media", "label": "生图与视频", "subtitle": "图像生成、视频生成与 Muse 多模态", "accent": "#db2777", "tint": "rgba(219, 39, 119, 0.08)" }
        ],
        "groups": Value::Object(groups_map),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use axum::{
        extract::Query,
        routing::get,
        Json, Router,
    };

    #[test]
    fn pattern_matching_handles_exact_dash_and_star() {
        assert!(model_pattern_matches("claude-", "claude-sonnet-4-5"));
        assert!(model_pattern_matches("glm-5*", "glm-5.3"));
        assert!(model_pattern_matches("GLM-5", "glm-5"));
        assert!(!model_pattern_matches("glm-5", "glm-5.3"));
        assert!(model_pattern_matches("*", "anything"));
    }

    #[test]
    fn filter_models_applies_include_exclude_and_pin() {
        let out = filter_tier_models(
            vec![
                "claude-sonnet-4-5".into(),
                "claude-haiku-title".into(),
                "gpt-5".into(),
            ],
            &["claude-".into()],
            &["claude-haiku*".into()],
            &["claude-opus-4-6".into()],
        );
        assert_eq!(out, vec!["claude-opus-4-6", "claude-sonnet-4-5"]);
    }

    fn make_test_tier(id: &str, brand: &str, group: &str, label: &str, ratio: f64) -> PublishTier {
        PublishTier {
            id: id.into(),
            brand: brand.into(),
            group: group.into(),
            label: label.into(),
            ratio,
            user_selectable: true,
            source_mode: "agent2api".into(),
            channel_name: format!("[A2A] {label}"),
            channel_type: 1,
            new_api_channel_id: None,
            gateway_key_id: None,
            providers: vec!["custom-a".into()],
            account_pool: String::new(),
            model_includes: vec![],
            model_excludes: vec![],
            pinned_models: vec![],
            external_channels: vec![],
            vip_ratios: BTreeMap::new(),
            peak_schedule: None,
            badge: String::new(),
            description: String::new(),
            sort_order: 0,
            enabled: true,
            priority: 0,
            weight: 0,
        }
    }

    #[test]
    fn options_merge_is_non_destructive_for_unrelated_groups() {
        let mut cfg = NewApiSyncConfig::default();
        let mut t1 = make_test_tier(
            "t1",
            "Claude",
            "claude-official",
            "Claude · 官转稳定",
            1.0,
        );
        t1.channel_type = 14;
        t1.vip_ratios.insert("vip004".into(), 0.8);
        let mut t2 = make_test_tier("t2", "Claude", "claude-budget", "Claude · 特价", 0.5);
        t2.enabled = false;
        cfg.tiers = vec![t1, t2];

        let mut remote_opts = HashMap::new();
        remote_opts.insert(
            "GroupRatio".to_string(),
            r#"{"default":1,"video-pro":2.5,"claude-budget":0.5}"#.to_string(),
        );
        remote_opts.insert(
            "UserUsableGroups".to_string(),
            r#"{"default":"默认","video-pro":"视频生成专线","claude-budget":"旧特价"}"#.to_string(),
        );
        remote_opts.insert(
            "GroupGroupRatio".to_string(),
            r#"{"vip004":{"video-pro":1.8,"claude-budget":0.3},"svip":{"video-pro":1.5}}"#.to_string(),
        );

        let diff = compute_options_diff(&cfg, &remote_opts);
        assert_eq!(diff.preserved_remote_groups, 2);
        assert_eq!(diff.merged_group_ratio["video-pro"], json!(2.5));
        assert_eq!(diff.merged_group_ratio["claude-official"], json!(1.0));
        assert_eq!(diff.merged_usable_groups["video-pro"], json!("视频生成专线"));
        assert_eq!(
            diff.merged_usable_groups["claude-official"],
            json!("Claude · 官转稳定")
        );
        assert!(diff.merged_usable_groups.get("claude-budget").is_none());
        // GroupGroupRatio 非破坏式合并：保留 unrelated video-pro 和 svip，新增 vip004->claude-official，清理已下架 claude-budget
        assert_eq!(diff.merged_group_group_ratio["vip004"]["video-pro"], json!(1.8));
        assert_eq!(diff.merged_group_group_ratio["vip004"]["claude-official"], json!(0.8));
        assert!(diff.merged_group_group_ratio["vip004"].get("claude-budget").is_none());
        assert_eq!(diff.merged_group_group_ratio["svip"]["video-pro"], json!(1.5));
    }

    #[test]
    fn peak_window_handles_normal_and_overnight_windows() {
        let mut tier = make_test_tier("ds", "国产模型", "国模官转-ds", "DeepSeek 官转", 0.35);
        tier.peak_schedule = Some(PeakSchedule {
            enabled: true,
            off_peak_start: "00:30".into(),
            off_peak_end: "08:30".into(),
            off_peak_ratio: 0.175,
            utc_offset_hours: 8,
        });
        // 北京时间 02:00 = UTC 18:00 (2026-12-05T18:00:00Z = 1796493600) -> 谷时
        let utc_bj_0200 = 1_796_493_600i64;
        let (r_off, st_off) = effective_tier_ratio_at(&tier, utc_bj_0200);
        assert!((r_off - 0.175).abs() < 1e-6);
        assert_eq!(st_off.active_phase, "off_peak");
        assert_eq!(st_off.next_switch_in_minutes, Some(390));

        // 北京时间 10:00 = +8h -> 峰时
        let (r_peak, st_peak) = effective_tier_ratio_at(&tier, utc_bj_0200 + 8 * 3600);
        assert!((r_peak - 0.35).abs() < 1e-6);
        assert_eq!(st_peak.active_phase, "peak");

        // 跨午夜窗口：23:00 - 07:00
        assert!(is_in_window(23 * 60 + 30, 23 * 60, 7 * 60));
        assert!(is_in_window(3 * 60, 23 * 60, 7 * 60));
        assert!(!is_in_window(12 * 60, 23 * 60, 7 * 60));
    }

    #[test]
    fn export_sub2_catalog_includes_vip_and_peak_metadata() {
        let mut cfg = NewApiSyncConfig::default();
        let mut t1 = make_test_tier("ds", "国产模型", "国模官转-ds", "DeepSeek · 官转分时", 0.35);
        t1.badge = "峰谷计价".into();
        t1.description = "DeepSeek 官方直转".into();
        t1.vip_ratios.insert("vip004".into(), 0.28);
        t1.peak_schedule = Some(PeakSchedule {
            enabled: true,
            off_peak_start: "00:30".into(),
            off_peak_end: "08:30".into(),
            off_peak_ratio: 0.175,
            utc_offset_hours: 8,
        });
        cfg.tiers = vec![t1];
        let exported = export_sub2_catalog(&cfg);
        let g = &exported["groups"]["国模官转-ds"];
        assert_eq!(g["brand"], json!("cn"));
        assert_eq!(g["badge"], json!("峰谷计价"));
        assert_eq!(g["vipRatios"]["vip004"], json!(0.28));
        assert_eq!(g["peakSchedule"]["offPeakRatio"], json!(0.175));
        assert_eq!(g["peakSchedule"]["peakRatio"], json!(0.35));
    }

    #[derive(Default)]
    struct MockNewApiState {
        next_id: i64,
        channels: Vec<Value>,
        options: HashMap<String, String>,
    }

    #[tokio::test]
    async fn client_works_end_to_end_against_mock_new_api() {
        let state = Arc::new(Mutex::new(MockNewApiState {
            next_id: 10,
            channels: vec![json!({
                "id": 1,
                "name": "External Video",
                "type": 1,
                "status": 1,
                "group": "video-pro",
                "models": "veo-3",
                "base_url": "https://video.example.com",
                "priority": 0,
                "weight": 0
            })],
            options: HashMap::from([
                ("GroupRatio".into(), r#"{"video-pro":2.0}"#.into()),
                ("UserUsableGroups".into(), r#"{"video-pro":"视频专线"}"#.into()),
            ]),
        }));

        let s1 = state.clone();
        let s2 = state.clone();
        let s3 = state.clone();
        let s4 = state.clone();
        let s5 = state.clone();

        let app = Router::new()
            .route(
                "/api/status",
                get(|| async {
                    Json(json!({ "success": true, "data": { "version": "v0.9.0", "system_name": "New API Test" } }))
                }),
            )
            .route(
                "/api/channel/",
                get(move |Query(q): Query<HashMap<String, String>>| {
                    let s = s1.clone();
                    async move {
                        let p: usize = q.get("p").and_then(|v| v.parse().ok()).unwrap_or(1);
                        let st = s.lock().unwrap();
                        let items = if p <= 1 { st.channels.clone() } else { vec![] };
                        Json(json!({ "success": true, "data": { "items": items, "total": st.channels.len() } }))
                    }
                })
                .post(move |Json(body): Json<Value>| {
                    let s = s2.clone();
                    async move {
                        let mut st = s.lock().unwrap();
                        let mut ch = body.get("channel").cloned().unwrap_or(body);
                        let id = st.next_id;
                        st.next_id += 1;
                        if let Some(obj) = ch.as_object_mut() {
                            obj.insert("id".into(), json!(id));
                        }
                        st.channels.push(ch);
                        Json(json!({ "success": true, "data": { "id": id } }))
                    }
                })
                .put(move |Json(body): Json<Value>| {
                    let s = s3.clone();
                    async move {
                        let mut st = s.lock().unwrap();
                        let target_id = body.get("id").and_then(Value::as_i64).unwrap_or(-1);
                        if let Some(slot) = st
                            .channels
                            .iter_mut()
                            .find(|c| c.get("id").and_then(Value::as_i64) == Some(target_id))
                        {
                            *slot = body;
                        }
                        Json(json!({ "success": true }))
                    }
                }),
            )
            .route(
                "/api/option/",
                get(move || {
                    let s = s4.clone();
                    async move {
                        let st = s.lock().unwrap();
                        let items: Vec<Value> = st
                            .options
                            .iter()
                            .map(|(k, v)| json!({ "key": k, "value": v }))
                            .collect();
                        Json(json!({ "success": true, "data": items }))
                    }
                })
                .put(move |Json(body): Json<Value>| {
                    let s = s5.clone();
                    async move {
                        let mut st = s.lock().unwrap();
                        if let (Some(k), Some(v)) = (
                            body.get("key").and_then(Value::as_str),
                            body.get("value").and_then(Value::as_str),
                        ) {
                            st.options.insert(k.to_string(), v.to_string());
                        }
                        Json(json!({ "success": true }))
                    }
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let base = format!("http://{addr}");
        let client = NewApiClient::new(&base, "test-admin-token", "1").unwrap();
        let (ver, sys) = client.fetch_status().await;
        assert_eq!(ver, "v0.9.0");
        assert_eq!(sys, "New API Test");

        let chs = client.list_channels().await.unwrap();
        assert_eq!(chs.len(), 1);
        assert_eq!(chs[0].id, 1);

        let new_id = client
            .create_channel(json!({
                "name": "[A2A] Claude 官转",
                "type": 14,
                "key": "sk-a2a-demo",
                "base_url": "http://agent2api:3065",
                "models": "claude-sonnet-4-5",
                "group": "claude-official",
                "status": 1
            }))
            .await
            .unwrap();
        assert_eq!(new_id, Some(10));

        let chs2 = client.list_channels().await.unwrap();
        assert_eq!(chs2.len(), 2);

        client
            .update_option("GroupRatio", r#"{"video-pro":2.0,"claude-official":1.0}"#)
            .await
            .unwrap();
        let opts = client.list_options().await.unwrap();
        assert!(opts.get("GroupRatio").unwrap().contains("claude-official"));

        // 测试分组峰谷定时校准：全站统一按峰谷切换，VIP 在谷时价上继续保持同比例折扣，且绝不覆盖 video-pro
        client
            .update_option("GroupGroupRatio", r#"{"vip004":{"video-pro":1.6}}"#)
            .await
            .unwrap();
        let mut sync_cfg = NewApiSyncConfig {
            base_url: base.clone(),
            admin_token: "test-admin-token".into(),
            admin_user_id: "1".into(),
            ..NewApiSyncConfig::default()
        };
        let mut ds_tier = make_test_tier("ds", "国产模型", "国模官转-ds", "DS 官转", 0.35);
        ds_tier.source_mode = "external".into();
        // vip004 打 5 折（峰时 0.175 -> 谷时 0.0875）；svip 打 8 折（峰时 0.28 -> 谷时 0.14）
        ds_tier.vip_ratios.insert("vip004".into(), 0.175);
        ds_tier.vip_ratios.insert("svip".into(), 0.28);
        ds_tier.peak_schedule = Some(PeakSchedule {
            enabled: true,
            off_peak_start: "00:30".into(),
            off_peak_end: "08:30".into(),
            off_peak_ratio: 0.175,
            utc_offset_hours: 8,
        });
        sync_cfg.tiers = vec![ds_tier];

        // 北京时间 02:00 -> 谷时：散户 0.175，vip004 继续 5 折 = 0.0875，svip 继续 8 折 = 0.14
        let report_off = reconcile_peak_ratios_once(&sync_cfg, 1_796_493_600, true)
            .await
            .unwrap();
        assert!(report_off.updated);
        let opts_after = client.list_options().await.unwrap();
        let parsed_gr: Value =
            serde_json::from_str(opts_after.get("GroupRatio").unwrap()).unwrap();
        assert_eq!(parsed_gr["国模官转-ds"], json!(0.175));
        assert_eq!(parsed_gr["video-pro"], json!(2.0));
        let parsed_ggr: Value =
            serde_json::from_str(opts_after.get("GroupGroupRatio").unwrap()).unwrap();
        assert_eq!(parsed_ggr["vip004"]["国模官转-ds"], json!(0.0875));
        assert_eq!(parsed_ggr["svip"]["国模官转-ds"], json!(0.14));
        assert_eq!(parsed_ggr["vip004"]["video-pro"], json!(1.6));

        // 北京时间 10:00 -> 峰时：散户恢复 0.35，vip004 恢复 0.175，svip 恢复 0.28
        let report_peak = reconcile_peak_ratios_once(&sync_cfg, 1_796_493_600 + 8 * 3600, true)
            .await
            .unwrap();
        assert!(report_peak.updated);
        let opts_after2 = client.list_options().await.unwrap();
        let parsed_gr2: Value =
            serde_json::from_str(opts_after2.get("GroupRatio").unwrap()).unwrap();
        assert_eq!(parsed_gr2["国模官转-ds"], json!(0.35));
        assert_eq!(parsed_gr2["video-pro"], json!(2.0));
        let parsed_ggr2: Value =
            serde_json::from_str(opts_after2.get("GroupGroupRatio").unwrap()).unwrap();
        assert_eq!(parsed_ggr2["vip004"]["国模官转-ds"], json!(0.175));
        assert_eq!(parsed_ggr2["svip"]["国模官转-ds"], json!(0.28));
        assert_eq!(parsed_ggr2["vip004"]["video-pro"], json!(1.6));

        handle.abort();
    }
}
