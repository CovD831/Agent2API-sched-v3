//! 果办（`officeace`）单号自然日请求上限（U1）。
//!
//! ── 职责与硬约束 ─────────────────────────────────────────────
//! 1. 按**北京时间自然日（UTC+8 00:00 切日）**统计每个账号的**已结算成功请求数**
//!    （`requests` 表 `status in 200..300 AND error IS NULL AND is_test = 0`，与现行
//!    `RequestEntry::is_success()` 完全同口径）。
//! 2. 达到上限的账号在**选号阶段被过滤**，次日北京时间零点自动恢复；**绝不回退**
//!    （全部 `officeace` 账号达上限且无其他候选时直接返回 503，不兜底放行）。
//! 3. 完全受 `kv` 表键 `officeaceDailyCap` 门控，**默认 0（关闭）**；未配置/0/非法值
//!    时选号行为与现行逐字节一致，不硬编码生产阈值。
//! 4. **选号热路径零 DB 扫描**：启动或跨日时通过索引 `idx_requests_provider_ts`
//!    做一次性当日聚合播种，运行期由 `RequestStats::record_with_limiter` 终态落库后
//!    原子增量 `+1`，选号仅做内存 O(1) 查表；`kv` 键按 5 秒短 TTL 热读，运维改库无需重启。

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, OnceLock};

use serde_json::Value;

use crate::server::core::account_store::RoutingSnapshot;
use crate::server::core::{routing, routing_groups};
use crate::server::db::Db;
use crate::server::logging;

/// `kv` 表键名（已登记进 `db::schema::RESERVED_KV_KEYS`，防配置写回误删）。
pub const KEY_OFFICEACE_DAILY_CAP: &str = "officeaceDailyCap";
/// 默认受控提供商（单整数配置生效的目标 provider）。
pub const DEFAULT_PROVIDER: &str = "officeace";

const BEIJING_OFFSET_MS: i64 = 8 * 3_600_000;
const DAY_MS: i64 = 86_400_000;
const KV_REFRESH_INTERVAL_MS: i64 = 5_000;
const LOG_THROTTLE_MS: i64 = 3_600_000;

/// 毫秒时间戳对应的北京时间自然日序号（自 1970-01-01 +08:00 起算）。
pub fn beijing_day(now_ms: i64) -> i64 {
    now_ms.saturating_add(BEIJING_OFFSET_MS).div_euclid(DAY_MS)
}

/// 指定北京自然日序号对应的 `[start_ms, end_ms)` 闭开区间（Unix 毫秒）。
pub fn beijing_day_bounds_ms(day: i64) -> (i64, i64) {
    let start = day
        .saturating_mul(DAY_MS)
        .saturating_sub(BEIJING_OFFSET_MS);
    let end = start.saturating_add(DAY_MS);
    (start, end)
}

/// 单个提供商的单号自然日上限配置（0 = 该维度关闭）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProviderDailyCap {
    /// true = 双阶“止新不断老”（达到软阈值仅禁止新会话进入，已有 Sticky 会话继续完成，直到硬安全刹车）。
    pub soft_drain: bool,
    pub default_requests: u64,
    pub unsubscribed_requests: u64,
    pub default_tokens: u64,
    pub unsubscribed_tokens: u64,
    /// 净有效 Token 日限额（`max(0, prompt_tokens - cache_read_tokens) + completion_tokens`，0 = 关闭）。
    pub default_effective_tokens: u64,
    pub unsubscribed_effective_tokens: u64,
    /// 硬安全刹车上限（仅当 `soft_drain == true` 时高于软上限作为兜底防刷；未配则按软上限 1.4x/1.5x 自动派生）。
    pub default_hard_requests: u64,
    pub unsubscribed_hard_requests: u64,
    pub default_hard_tokens: u64,
    pub unsubscribed_hard_tokens: u64,
    pub default_hard_effective_tokens: u64,
    pub unsubscribed_hard_effective_tokens: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResolvedCaps {
    pub soft_drain: bool,
    pub soft_requests: u64,
    pub soft_tokens: u64,
    pub soft_effective_tokens: u64,
    pub hard_requests: u64,
    pub hard_tokens: u64,
    pub hard_effective_tokens: u64,
}

fn scale_ceil(val: u64, num: u64, den: u64) -> u64 {
    if val == 0 {
        0
    } else {
        (val.saturating_mul(num).saturating_add(den - 1)) / den
    }
}

impl ProviderDailyCap {
    pub fn is_empty(&self) -> bool {
        self.default_requests == 0
            && self.unsubscribed_requests == 0
            && self.default_tokens == 0
            && self.unsubscribed_tokens == 0
            && self.default_effective_tokens == 0
            && self.unsubscribed_effective_tokens == 0
            && self.default_hard_requests == 0
            && self.unsubscribed_hard_requests == 0
            && self.default_hard_tokens == 0
            && self.unsubscribed_hard_tokens == 0
            && self.default_hard_effective_tokens == 0
            && self.unsubscribed_hard_effective_tokens == 0
    }

    pub fn uses_unsubscribed(&self) -> bool {
        self.unsubscribed_requests > 0
            || self.unsubscribed_tokens > 0
            || self.unsubscribed_effective_tokens > 0
            || self.unsubscribed_hard_requests > 0
            || self.unsubscribed_hard_tokens > 0
            || self.unsubscribed_hard_effective_tokens > 0
    }

    pub fn effective(&self, is_unsubscribed: bool) -> (u64, u64) {
        let req_cap = if is_unsubscribed && self.unsubscribed_requests > 0 {
            self.unsubscribed_requests
        } else {
            self.default_requests
        };
        let tok_cap = if is_unsubscribed && self.unsubscribed_tokens > 0 {
            self.unsubscribed_tokens
        } else {
            self.default_tokens
        };
        (req_cap, tok_cap)
    }

    pub fn resolved_caps(&self, is_unsubscribed: bool) -> ResolvedCaps {
        let soft_requests = if is_unsubscribed && self.unsubscribed_requests > 0 {
            self.unsubscribed_requests
        } else {
            self.default_requests
        };
        let soft_tokens = if is_unsubscribed && self.unsubscribed_tokens > 0 {
            self.unsubscribed_tokens
        } else {
            self.default_tokens
        };
        let soft_effective_tokens = if is_unsubscribed && self.unsubscribed_effective_tokens > 0 {
            self.unsubscribed_effective_tokens
        } else {
            self.default_effective_tokens
        };

        let explicit_hard_req = if is_unsubscribed
            && (self.unsubscribed_requests > 0 || self.unsubscribed_hard_requests > 0)
        {
            self.unsubscribed_hard_requests
        } else {
            self.default_hard_requests
        };
        let explicit_hard_tok = if is_unsubscribed
            && (self.unsubscribed_tokens > 0 || self.unsubscribed_hard_tokens > 0)
        {
            self.unsubscribed_hard_tokens
        } else {
            self.default_hard_tokens
        };
        let explicit_hard_eff = if is_unsubscribed
            && (self.unsubscribed_effective_tokens > 0
                || self.unsubscribed_hard_effective_tokens > 0)
        {
            self.unsubscribed_hard_effective_tokens
        } else {
            self.default_hard_effective_tokens
        };

        let (hard_requests, hard_tokens, hard_effective_tokens) = if !self.soft_drain {
            (
                if explicit_hard_req > 0 {
                    explicit_hard_req.max(soft_requests)
                } else {
                    soft_requests
                },
                if explicit_hard_tok > 0 {
                    explicit_hard_tok.max(soft_tokens)
                } else {
                    soft_tokens
                },
                if explicit_hard_eff > 0 {
                    explicit_hard_eff.max(soft_effective_tokens)
                } else {
                    soft_effective_tokens
                },
            )
        } else {
            (
                if explicit_hard_req > 0 {
                    explicit_hard_req.max(soft_requests)
                } else {
                    scale_ceil(soft_requests, 14, 10)
                },
                if explicit_hard_tok > 0 {
                    explicit_hard_tok.max(soft_tokens)
                } else {
                    scale_ceil(soft_tokens, 15, 10)
                },
                if explicit_hard_eff > 0 {
                    explicit_hard_eff.max(soft_effective_tokens)
                } else {
                    scale_ceil(soft_effective_tokens, 15, 10)
                },
            )
        };

        ResolvedCaps {
            soft_drain: self.soft_drain,
            soft_requests,
            soft_tokens,
            soft_effective_tokens,
            hard_requests,
            hard_tokens,
            hard_effective_tokens,
        }
    }
}

/// 解析后的单号日上限配置（空表 = 关闭，全部放行）。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DailyCapConfig {
    providers: HashMap<String, ProviderDailyCap>,
}

impl DailyCapConfig {
    /// 从 `kv.value` 原始 JSON 文本解析配置。
    ///
    /// 支持三种写法（100% 向后兼容）：
    /// - 整数或数字字符串：`300` / `"300"` → `{ "officeace": { default: 300 } }`；
    /// - 扁平对象映射：`{ "officeace": 300, ... }`；
    /// - 嵌套对象：`{ "officeace": { "default": 300, "unsubscribed": 150, "maxDailyTokens": 20000000, "unsubscribedMaxDailyTokens": 8000000 } }`。
    /// 缺失 / `null` / 非法文本一律安全回落为关闭（空表）。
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
        let mut providers = HashMap::new();
        match value {
            Value::Number(_) | Value::String(_) => {
                if let Some(cap) = parse_positive_u64(value) {
                    providers.insert(
                        DEFAULT_PROVIDER.to_string(),
                        ProviderDailyCap {
                            default_requests: cap,
                            ..ProviderDailyCap::default()
                        },
                    );
                }
            }
            Value::Object(map) => {
                for (provider, raw_cap) in map {
                    let key = provider.trim().to_ascii_lowercase();
                    if key.is_empty() {
                        continue;
                    }
                    let parsed = match raw_cap {
                        Value::Number(_) | Value::String(_) => ProviderDailyCap {
                            default_requests: parse_positive_u64(raw_cap).unwrap_or(0),
                            ..ProviderDailyCap::default()
                        },
                        Value::Object(sub) => {
                            let default_requests = sub
                                .get("default")
                                .or_else(|| sub.get("requests"))
                                .and_then(parse_positive_u64)
                                .unwrap_or(0);
                            let unsubscribed_requests = sub
                                .get("unsubscribed")
                                .or_else(|| sub.get("unsubscribedRequests"))
                                .and_then(parse_positive_u64)
                                .unwrap_or(0);
                            let default_tokens = sub
                                .get("maxDailyTokens")
                                .or_else(|| sub.get("tokens"))
                                .and_then(parse_positive_u64)
                                .unwrap_or(0);
                            let unsubscribed_tokens = sub
                                .get("unsubscribedMaxDailyTokens")
                                .or_else(|| sub.get("unsubscribedTokens"))
                                .and_then(parse_positive_u64)
                                .unwrap_or(0);
                            let default_effective_tokens = sub
                                .get("maxDailyEffectiveTokens")
                                .or_else(|| sub.get("effectiveTokens"))
                                .and_then(parse_positive_u64)
                                .unwrap_or(0);
                            let unsubscribed_effective_tokens = sub
                                .get("unsubscribedMaxDailyEffectiveTokens")
                                .or_else(|| sub.get("unsubscribedEffectiveTokens"))
                                .and_then(parse_positive_u64)
                                .unwrap_or(0);
                            let default_hard_requests = sub
                                .get("defaultHard")
                                .or_else(|| sub.get("hardRequests"))
                                .and_then(parse_positive_u64)
                                .unwrap_or(0);
                            let unsubscribed_hard_requests = sub
                                .get("unsubscribedHard")
                                .or_else(|| sub.get("unsubscribedHardRequests"))
                                .and_then(parse_positive_u64)
                                .unwrap_or(0);
                            let default_hard_tokens = sub
                                .get("hardMaxDailyTokens")
                                .or_else(|| sub.get("hardTokens"))
                                .and_then(parse_positive_u64)
                                .unwrap_or(0);
                            let unsubscribed_hard_tokens = sub
                                .get("unsubscribedHardMaxDailyTokens")
                                .or_else(|| sub.get("unsubscribedHardTokens"))
                                .and_then(parse_positive_u64)
                                .unwrap_or(0);
                            let default_hard_effective_tokens = sub
                                .get("hardMaxDailyEffectiveTokens")
                                .or_else(|| sub.get("hardEffectiveTokens"))
                                .and_then(parse_positive_u64)
                                .unwrap_or(0);
                            let unsubscribed_hard_effective_tokens = sub
                                .get("unsubscribedHardMaxDailyEffectiveTokens")
                                .or_else(|| sub.get("unsubscribedHardEffectiveTokens"))
                                .and_then(parse_positive_u64)
                                .unwrap_or(0);
                            let has_explicit_hard = default_hard_requests > 0
                                || unsubscribed_hard_requests > 0
                                || default_hard_tokens > 0
                                || unsubscribed_hard_tokens > 0
                                || default_hard_effective_tokens > 0
                                || unsubscribed_hard_effective_tokens > 0;
                            let soft_drain = sub
                                .get("softDrain")
                                .and_then(Value::as_bool)
                                .unwrap_or(has_explicit_hard);
                            ProviderDailyCap {
                                soft_drain,
                                default_requests,
                                unsubscribed_requests,
                                default_tokens,
                                unsubscribed_tokens,
                                default_effective_tokens,
                                unsubscribed_effective_tokens,
                                default_hard_requests,
                                unsubscribed_hard_requests,
                                default_hard_tokens,
                                unsubscribed_hard_tokens,
                                default_hard_effective_tokens,
                                unsubscribed_hard_effective_tokens,
                            }
                        }
                        _ => ProviderDailyCap::default(),
                    };
                    if !parsed.is_empty() {
                        providers.insert(key, parsed);
                    }
                }
            }
            _ => {}
        }
        Self { providers }
    }

    pub fn cap_for(&self, provider: &str) -> u64 {
        let key = provider.trim().to_ascii_lowercase();
        self.providers
            .get(&key)
            .map(|p| p.default_requests)
            .unwrap_or(0)
    }

    pub fn has_provider_cap(&self, provider: &str) -> bool {
        let key = provider.trim().to_ascii_lowercase();
        self.providers.get(&key).is_some_and(|p| !p.is_empty())
    }

    pub fn uses_unsubscribed_cohort(&self, provider: &str) -> bool {
        let key = provider.trim().to_ascii_lowercase();
        self.providers
            .get(&key)
            .is_some_and(ProviderDailyCap::uses_unsubscribed)
    }

    pub fn effective_caps(&self, provider: &str, is_unsubscribed: bool) -> (u64, u64) {
        let key = provider.trim().to_ascii_lowercase();
        self.providers
            .get(&key)
            .map(|p| p.effective(is_unsubscribed))
            .unwrap_or((0, 0))
    }

    pub fn resolved_caps(&self, provider: &str, is_unsubscribed: bool) -> ResolvedCaps {
        let key = provider.trim().to_ascii_lowercase();
        self.providers
            .get(&key)
            .map(|p| p.resolved_caps(is_unsubscribed))
            .unwrap_or_default()
    }

    pub fn is_active(&self) -> bool {
        !self.providers.is_empty()
    }
}

/// 单个账号在当前北京自然日的累计用量（成功请求数 + 总 Token + 净有效 Token）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DailyUsage {
    pub requests: u64,
    pub tokens: u64,
    pub effective_tokens: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CapBlock {
    usage: DailyUsage,
    req_cap: u64,
    tok_cap: u64,
    eff_cap: u64,
    is_unsubscribed: bool,
    is_hard: bool,
    hit_requests: bool,
    hit_tokens: bool,
    hit_effective_tokens: bool,
}

fn parse_positive_u64(value: &Value) -> Option<u64> {
    let parsed = match value {
        Value::Number(num) => num.as_u64(),
        Value::String(text) => text.trim().parse::<u64>().ok(),
        _ => None,
    };
    parsed.filter(|&v| v > 0)
}

/// 纯逻辑日计数状态机（按北京自然日切日、支持 DB 播种防重启清零）。
#[derive(Debug)]
pub struct DailyCapTracker {
    day: i64,
    counts: HashMap<(String, String), DailyUsage>,
    seeded_providers: HashSet<String>,
    last_cap_log_ms: HashMap<String, (i64, u64)>,
}

impl DailyCapTracker {
    pub fn new(now_ms: i64) -> Self {
        Self {
            day: beijing_day(now_ms),
            counts: HashMap::new(),
            seeded_providers: HashSet::new(),
            last_cap_log_ms: HashMap::new(),
        }
    }

    /// 跨北京零点时自动清空前一日计数与播种标记。
    pub fn ensure_day(&mut self, now_ms: i64) {
        let today = beijing_day(now_ms);
        if today != self.day {
            self.day = today;
            self.counts.clear();
            self.seeded_providers.clear();
            self.last_cap_log_ms.clear();
        }
    }

    /// 判断某 provider 今日是否尚未从 DB 播种；需要时返回 `(today, provider_lower)`。
    pub fn needs_seed(&mut self, provider: &str, now_ms: i64) -> Option<(i64, String)> {
        self.ensure_day(now_ms);
        let prov = provider.trim().to_ascii_lowercase();
        if prov.is_empty() || self.seeded_providers.contains(&prov) {
            return None;
        }
        Some((self.day, prov))
    }

    /// 写入一次性 DB 播种结果（只合入当日结果，取 `max` 避免与并发增量重复或回退）。
    pub fn apply_seed(&mut self, day: i64, provider: &str, db_usage: HashMap<String, DailyUsage>) {
        if self.day != day {
            return;
        }
        let prov = provider.trim().to_ascii_lowercase();
        if prov.is_empty() {
            return;
        }
        for (account_id, db_val) in db_usage {
            if account_id.is_empty() {
                continue;
            }
            let entry = self.counts.entry((prov.clone(), account_id)).or_default();
            entry.requests = entry.requests.max(db_val.requests);
            entry.tokens = entry.tokens.max(db_val.tokens);
            entry.effective_tokens = entry.effective_tokens.max(db_val.effective_tokens);
        }
        self.seeded_providers.insert(prov);
    }

    /// 记一次已结算成功的请求及其总 Token 与净有效 Token 消耗。只计入发起时刻（`record_ts_ms`）落在当日的请求，
    /// 避免跨零点收尾的昨日请求污染今日配额。
    pub fn note_settled_usage_with_effective(
        &mut self,
        provider: &str,
        account_id: &str,
        record_ts_ms: i64,
        total_tokens: u64,
        effective_tokens: u64,
        now_ms: i64,
    ) {
        self.ensure_day(now_ms);
        let prov = provider.trim().to_ascii_lowercase();
        if prov.is_empty() || account_id.is_empty() {
            return;
        }
        if beijing_day(record_ts_ms) != self.day {
            return;
        }
        let entry = self
            .counts
            .entry((prov, account_id.to_string()))
            .or_default();
        entry.requests = entry.requests.saturating_add(1);
        entry.tokens = entry.tokens.saturating_add(total_tokens);
        entry.effective_tokens = entry.effective_tokens.saturating_add(effective_tokens);
    }

    /// 记一次已结算成功的请求及其总 Token 消耗（未传净有效 Token 时按 `total_tokens` 计）。
    pub fn note_settled_usage(
        &mut self,
        provider: &str,
        account_id: &str,
        record_ts_ms: i64,
        total_tokens: u64,
        now_ms: i64,
    ) {
        self.note_settled_usage_with_effective(
            provider,
            account_id,
            record_ts_ms,
            total_tokens,
            total_tokens,
            now_ms,
        );
    }

    pub fn note_settled_success(
        &mut self,
        provider: &str,
        account_id: &str,
        record_ts_ms: i64,
        now_ms: i64,
    ) {
        self.note_settled_usage(provider, account_id, record_ts_ms, 0, now_ms);
    }

    pub fn usage_of(&mut self, provider: &str, account_id: &str, now_ms: i64) -> DailyUsage {
        self.ensure_day(now_ms);
        let prov = provider.trim().to_ascii_lowercase();
        if prov.is_empty() || account_id.is_empty() {
            return DailyUsage::default();
        }
        self.counts
            .get(&(prov, account_id.to_string()))
            .copied()
            .unwrap_or_default()
    }

    pub fn count_of(&mut self, provider: &str, account_id: &str, now_ms: i64) -> u64 {
        self.usage_of(provider, account_id, now_ms).requests
    }

    pub fn tokens_of(&mut self, provider: &str, account_id: &str, now_ms: i64) -> u64 {
        self.usage_of(provider, account_id, now_ms).tokens
    }

    pub fn effective_tokens_of(&mut self, provider: &str, account_id: &str, now_ms: i64) -> u64 {
        self.usage_of(provider, account_id, now_ms).effective_tokens
    }

    fn evaluate_block(
        &mut self,
        cfg: &DailyCapConfig,
        provider: &str,
        account_id: &str,
        is_unsubscribed: bool,
        now_ms: i64,
    ) -> Option<CapBlock> {
        if account_id.is_empty() {
            return None;
        }
        let resolved = cfg.resolved_caps(provider, is_unsubscribed);
        if resolved.hard_requests == 0
            && resolved.hard_tokens == 0
            && resolved.hard_effective_tokens == 0
            && resolved.soft_requests == 0
            && resolved.soft_tokens == 0
            && resolved.soft_effective_tokens == 0
        {
            return None;
        }
        let usage = self.usage_of(provider, account_id, now_ms);
        let hit_hard_req = resolved.hard_requests > 0 && usage.requests >= resolved.hard_requests;
        let hit_hard_tok = resolved.hard_tokens > 0 && usage.tokens >= resolved.hard_tokens;
        let hit_hard_eff =
            resolved.hard_effective_tokens > 0 && usage.effective_tokens >= resolved.hard_effective_tokens;
        if hit_hard_req || hit_hard_tok || hit_hard_eff {
            return Some(CapBlock {
                usage,
                req_cap: resolved.hard_requests,
                tok_cap: resolved.hard_tokens,
                eff_cap: resolved.hard_effective_tokens,
                is_unsubscribed,
                is_hard: true,
                hit_requests: hit_hard_req,
                hit_tokens: hit_hard_tok,
                hit_effective_tokens: hit_hard_eff,
            });
        }
        if resolved.soft_drain {
            let hit_soft_req = resolved.soft_requests > 0 && usage.requests >= resolved.soft_requests;
            let hit_soft_tok = resolved.soft_tokens > 0 && usage.tokens >= resolved.soft_tokens;
            let hit_soft_eff = resolved.soft_effective_tokens > 0
                && usage.effective_tokens >= resolved.soft_effective_tokens;
            if hit_soft_req || hit_soft_tok || hit_soft_eff {
                return Some(CapBlock {
                    usage,
                    req_cap: resolved.soft_requests,
                    tok_cap: resolved.soft_tokens,
                    eff_cap: resolved.soft_effective_tokens,
                    is_unsubscribed,
                    is_hard: false,
                    hit_requests: hit_soft_req,
                    hit_tokens: hit_soft_tok,
                    hit_effective_tokens: hit_soft_eff,
                });
            }
        }
        None
    }

    pub fn is_capped_with_cohort(
        &mut self,
        cfg: &DailyCapConfig,
        provider: &str,
        account_id: &str,
        is_unsubscribed: bool,
        now_ms: i64,
    ) -> bool {
        self.evaluate_block(cfg, provider, account_id, is_unsubscribed, now_ms)
            .is_some()
    }

    pub fn is_capped(
        &mut self,
        cfg: &DailyCapConfig,
        provider: &str,
        account_id: &str,
        now_ms: i64,
    ) -> bool {
        self.is_capped_with_cohort(cfg, provider, account_id, false, now_ms)
    }

    fn maybe_format_block_log(
        &mut self,
        account_id: &str,
        provider: &str,
        block: CapBlock,
        now_ms: i64,
    ) -> Option<String> {
        self.ensure_day(now_ms);
        let log_key = if block.is_hard {
            format!("{account_id}:hard")
        } else {
            format!("{account_id}:soft")
        };
        match self.last_cap_log_ms.get_mut(&log_key) {
            Some((last_ts, suppressed))
                if now_ms.abs_diff(*last_ts) < LOG_THROTTLE_MS as u64 =>
            {
                *suppressed = suppressed.saturating_add(1);
                None
            }
            entry => {
                let suppressed = entry.as_ref().map(|(_, s)| *s).unwrap_or(0);
                self.last_cap_log_ms.insert(log_key, (now_ms, 0));
                let cohort = if block.is_unsubscribed { " [unsubscribed]" } else { "" };
                let mut parts = Vec::new();
                if block.hit_requests {
                    parts.push(format!("成功次数 {}/{}", block.usage.requests, block.req_cap));
                }
                if block.hit_tokens {
                    parts.push(format!("总Token {}/{}", block.usage.tokens, block.tok_cap));
                }
                if block.hit_effective_tokens {
                    parts.push(format!(
                        "净有效Token {}/{}",
                        block.usage.effective_tokens, block.eff_cap
                    ));
                }
                let reason = parts.join(" 且 ");
                let stage = if block.is_hard {
                    "今日已达单号硬上限，已硬切断"
                } else {
                    "今日已达单号软上限（止新不断老：新会话已避让，已有 Sticky 继续收尾）"
                };
                Some(format!(
                    "账号 {account_id} ({provider}{cohort}) {stage}（{reason}；次日 00:00 +08:00 恢复；期间已折叠同类提示 {suppressed} 次）"
                ))
            }
        }
    }
}

#[derive(Debug)]
struct KvCache {
    loaded_at_ms: i64,
    cfg: DailyCapConfig,
}

impl Default for KvCache {
    fn default() -> Self {
        Self {
            loaded_at_ms: i64::MIN,
            cfg: DailyCapConfig::default(),
        }
    }
}

static DB_SLOT: OnceLock<Mutex<Option<Db>>> = OnceLock::new();
static KV_CACHE: OnceLock<Mutex<KvCache>> = OnceLock::new();
static TRACKER: OnceLock<Mutex<DailyCapTracker>> = OnceLock::new();

#[cfg(test)]
static TEST_OVERRIDE: OnceLock<Mutex<Option<DailyCapConfig>>> = OnceLock::new();

fn db_slot() -> &'static Mutex<Option<Db>> {
    DB_SLOT.get_or_init(|| Mutex::new(None))
}

fn kv_cache() -> &'static Mutex<KvCache> {
    KV_CACHE.get_or_init(|| Mutex::new(KvCache::default()))
}

fn tracker() -> &'static Mutex<DailyCapTracker> {
    TRACKER.get_or_init(|| Mutex::new(DailyCapTracker::new(logging::now_ms())))
}

fn current_db() -> Option<Db> {
    db_slot()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
}

/// 全部候选均因达到单号自然日请求上限被过滤时返回的显式 503（零回退）。
pub fn daily_cap_error(capped_count: usize) -> crate::server::errors::GatewayError {
    crate::server::errors::GatewayError::with_status(
        503,
        format!(
            "所有启用中的账号均已达到单号自然日请求上限（已过滤 {capped_count} 个账号），无可用账号可转发；次日 00:00 (+08:00) 自动恢复"
        ),
    )
    .with_code("daily_cap_reached")
}

/// 绑定数据库句柄（在 `ServerState::bootstrap` 调用），并清空缓存以便立即可从库播种与读键。
pub fn install(db: Option<Db>) {
    *db_slot().lock().unwrap_or_else(|e| e.into_inner()) = db;
    *kv_cache().lock().unwrap_or_else(|e| e.into_inner()) = KvCache::default();
    *tracker().lock().unwrap_or_else(|e| e.into_inner()) =
        DailyCapTracker::new(logging::now_ms());
}

fn query_kv_config_from_db(db: &Db) -> Option<DailyCapConfig> {
    db.with_read(|conn| -> rusqlite::Result<Option<String>> {
        use rusqlite::OptionalExtension;
        conn.query_row(
            "SELECT value FROM kv WHERE key = ?1 LIMIT 1",
            rusqlite::params![KEY_OFFICEACE_DAILY_CAP],
            |row| row.get(0),
        )
        .optional()
    })
    .and_then(Result::ok)
    .map(|raw| DailyCapConfig::parse_kv_value(raw.as_deref()))
}

fn query_day_counts_from_db(db: &Db, provider: &str, day: i64) -> Option<HashMap<String, DailyUsage>> {
    let (start_ms, end_ms) = beijing_day_bounds_ms(day);
    db.with_read(|conn| -> rusqlite::Result<HashMap<String, DailyUsage>> {
        let mut stmt = conn.prepare(
            "SELECT account_id, \
                    COUNT(*), \
                    COALESCE(SUM(CASE \
                        WHEN total_tokens > 0 THEN total_tokens \
                        ELSE COALESCE(prompt_tokens, 0) + COALESCE(completion_tokens, 0) \
                    END), 0), \
                    COALESCE(SUM(CASE \
                        WHEN COALESCE(prompt_tokens, 0) > 0 OR COALESCE(completion_tokens, 0) > 0 \
                            THEN MAX(0, COALESCE(prompt_tokens, 0) - COALESCE(cache_read_tokens, 0)) + MAX(0, COALESCE(completion_tokens, 0)) \
                        ELSE MAX(0, COALESCE(total_tokens, 0) - COALESCE(cache_read_tokens, 0)) \
                    END), 0) \
             FROM requests \
             WHERE provider = ?1 \
               AND ts >= ?2 \
               AND ts < ?3 \
               AND status >= 200 AND status < 300 \
               AND error IS NULL \
               AND is_test = 0 \
               AND account_id != '' \
             GROUP BY account_id",
        )?;
        let rows = stmt.query_map(rusqlite::params![provider, start_ms, end_ms], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, i64>(3)?,
            ))
        })?;
        let mut out = HashMap::new();
        for row in rows {
            let (account_id, requests, tokens, effective_tokens) = row?;
            if requests > 0 || tokens > 0 || effective_tokens > 0 {
                out.insert(
                    account_id,
                    DailyUsage {
                        requests: requests.max(0) as u64,
                        tokens: tokens.max(0) as u64,
                        effective_tokens: effective_tokens.max(0) as u64,
                    },
                );
            }
        }
        Ok(out)
    })
    .and_then(Result::ok)
}

/// 读取当前生效配置（5 秒短 TTL 热读 `kv` 表，默认关闭）。
pub fn current_config(now_ms: i64) -> DailyCapConfig {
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
        return DailyCapConfig::default();
    };
    let fetched = query_kv_config_from_db(&db).unwrap_or_default();
    let mut cache = kv_cache().lock().unwrap_or_else(|e| e.into_inner());
    cache.loaded_at_ms = now_ms;
    cache.cfg = fetched.clone();
    fetched
}

fn ensure_seeded_for_providers<'a>(
    cfg: &DailyCapConfig,
    providers: impl IntoIterator<Item = &'a str>,
    now_ms: i64,
) {
    if !cfg.is_active() {
        return;
    }
    let mut to_seed: Vec<(i64, String)> = Vec::new();
    {
        let mut guard = tracker().lock().unwrap_or_else(|e| e.into_inner());
        for provider in providers {
            if !cfg.has_provider_cap(provider) {
                continue;
            }
            if let Some((day, prov)) = guard.needs_seed(provider, now_ms) {
                if !to_seed.iter().any(|(_, seen)| seen == &prov) {
                    to_seed.push((day, prov));
                }
            }
        }
    }
    if to_seed.is_empty() {
        return;
    }
    let Some(db) = current_db() else {
        return;
    };
    for (day, prov) in to_seed {
        if let Some(db_usage) = query_day_counts_from_db(&db, &prov, day) {
            let mut guard = tracker().lock().unwrap_or_else(|e| e.into_inner());
            guard.apply_seed(day, &prov, db_usage);
        }
    }
}

/// 终态请求落库成功后调用：原子增量记录今日成功请求数、总 Token 与净有效 Token 消耗。
pub fn note_settled_usage_with_effective(
    provider: &str,
    account_id: &str,
    record_ts_ms: i64,
    total_tokens: u64,
    effective_tokens: u64,
) {
    if provider.trim().is_empty() || account_id.is_empty() {
        return;
    }
    let now_ms = logging::now_ms();
    let prov_lower = provider.trim().to_ascii_lowercase();
    if prov_lower != DEFAULT_PROVIDER && !current_config(now_ms).has_provider_cap(&prov_lower) {
        return;
    }
    let mut guard = tracker().lock().unwrap_or_else(|e| e.into_inner());
    guard.note_settled_usage_with_effective(
        &prov_lower,
        account_id,
        record_ts_ms,
        total_tokens,
        effective_tokens,
        now_ms,
    );
}

/// 终态请求落库成功后调用：原子增量记录今日成功请求数与 Token 消耗。
pub fn note_settled_usage(
    provider: &str,
    account_id: &str,
    record_ts_ms: i64,
    total_tokens: u64,
) {
    note_settled_usage_with_effective(provider, account_id, record_ts_ms, total_tokens, total_tokens);
}

pub fn note_settled_success(provider: &str, account_id: &str, record_ts_ms: i64) {
    note_settled_usage(provider, account_id, record_ts_ms, 0);
}

fn is_unsubscribed_account(cfg: &DailyCapConfig, provider: &str, account_id: &str) -> bool {
    cfg.uses_unsubscribed_cohort(provider)
        && crate::server::core::usage_records::is_balance_untracked(account_id)
}

/// 单个账号当前是否达到日上限（供 `routing::pick_account_by_priority` 使用）。
pub fn is_account_capped(account: &Value, now_ms: i64) -> bool {
    let cfg = current_config(now_ms);
    if !cfg.is_active() {
        return false;
    }
    let provider = routing::provider_of(account);
    if !cfg.has_provider_cap(provider) {
        return false;
    }
    let Some(id) = routing::account_id(account) else {
        return false;
    };
    let is_unsub = is_unsubscribed_account(&cfg, provider, id);
    ensure_seeded_for_providers(&cfg, std::iter::once(provider), now_ms);
    let mut guard = tracker().lock().unwrap_or_else(|e| e.into_inner());
    guard.is_capped_with_cohort(&cfg, provider, id, is_unsub, now_ms)
}

fn partition_capped_from_items<'a, I>(
    cfg: &DailyCapConfig,
    items: I,
    now_ms: i64,
) -> (HashSet<String>, HashSet<String>)
where
    I: IntoIterator<Item = (&'a str, &'a str, String)>,
{
    // 先在 tracker 锁外、单次读锁内批量判定无余额读数群体（避免嵌套锁与逐号加锁），同时记录待检索条目。
    let candidates: Vec<(&'a str, &'a str, String)> = items
        .into_iter()
        .filter(|(provider, id, _)| cfg.has_provider_cap(provider) && !id.is_empty())
        .collect();
    if candidates.is_empty() {
        return (HashSet::new(), HashSet::new());
    }
    let resolved: Vec<(&'a str, &'a str, String, bool)> =
        crate::server::core::usage_records::with_balance_facts(|facts| {
            candidates
                .into_iter()
                .map(|(provider, id, out_key)| {
                    let is_unsub = cfg.uses_unsubscribed_cohort(provider)
                        && facts
                            .get(id)
                            .is_some_and(|fact| fact.remaining.is_none() && !fact.unlimited);
                    (provider, id, out_key, is_unsub)
                })
                .collect()
        });
    let mut hard = HashSet::new();
    let mut soft = HashSet::new();
    let mut logs: Vec<String> = Vec::new();
    {
        let mut guard = tracker().lock().unwrap_or_else(|e| e.into_inner());
        for (provider, id, out_key, is_unsub) in resolved {
            if let Some(block) = guard.evaluate_block(cfg, provider, id, is_unsub, now_ms) {
                if block.is_hard {
                    hard.insert(out_key);
                } else {
                    soft.insert(out_key);
                }
                if let Some(line) = guard.maybe_format_block_log(id, provider, block, now_ms) {
                    logs.push(line);
                }
            }
        }
    }
    for line in logs {
        logging::log("[OfficeAceCap]", &line);
    }
    (hard, soft)
}

/// 分离计算候选列表中达硬上限与达软上限（止新不断老）的 `attempt_key` 集合。
pub fn partition_attempt_keys(accounts: &[Value], now_ms: i64) -> (HashSet<String>, HashSet<String>) {
    let cfg = current_config(now_ms);
    if !cfg.is_active() {
        return (HashSet::new(), HashSet::new());
    }
    ensure_seeded_for_providers(
        &cfg,
        accounts.iter().map(routing::provider_of),
        now_ms,
    );
    partition_capped_from_items(
        &cfg,
        accounts.iter().filter_map(|account| {
            let provider = routing::provider_of(account);
            let id = routing::account_id(account)?;
            Some((provider, id, routing_groups::attempt_key(account)))
        }),
        now_ms,
    )
}

/// 计算候选列表中已达日上限的 `attempt_key` 集合（供 `plan_route` / 队列预览使用）。
pub fn capped_attempt_keys(accounts: &[Value], now_ms: i64) -> HashSet<String> {
    let (mut hard, soft) = partition_attempt_keys(accounts, now_ms);
    hard.extend(soft);
    hard
}

/// 分离计算指定 providers 下达硬上限与达软上限（止新不断老）的 `account_id` 集合。
pub fn partition_account_ids_for_providers(
    snapshot: &RoutingSnapshot,
    providers: &[&str],
    now_ms: i64,
) -> (HashSet<String>, HashSet<String>) {
    let cfg = current_config(now_ms);
    if !cfg.is_active() {
        return (HashSet::new(), HashSet::new());
    }
    ensure_seeded_for_providers(&cfg, providers.iter().copied(), now_ms);
    partition_capped_from_items(
        &cfg,
        providers.iter().flat_map(|&provider| {
            snapshot
                .by_provider
                .get(provider)
                .into_iter()
                .flat_map(move |list| {
                    list.iter().filter_map(move |account| {
                        let id = routing::account_id(account)?;
                        Some((provider, id, id.to_string()))
                    })
                })
        }),
        now_ms,
    )
}

/// 计算指定 providers 下已达日上限的 `account_id` 集合（硬上限 ∪ 软上限）。
pub fn capped_account_ids_for_providers(
    snapshot: &RoutingSnapshot,
    providers: &[&str],
    now_ms: i64,
) -> HashSet<String> {
    let (mut hard, soft) = partition_account_ids_for_providers(snapshot, providers, now_ms);
    hard.extend(soft);
    hard
}

#[cfg(test)]
pub(crate) fn test_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
pub(crate) struct TestCapGuard {
    _lock: std::sync::MutexGuard<'static, ()>,
}

#[cfg(test)]
impl TestCapGuard {
    pub(crate) fn new(cfg: Option<DailyCapConfig>, now_ms: i64) -> Self {
        let lock = test_lock();
        *db_slot().lock().unwrap_or_else(|e| e.into_inner()) = None;
        *TEST_OVERRIDE
            .get_or_init(|| Mutex::new(None))
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = cfg;
        *kv_cache().lock().unwrap_or_else(|e| e.into_inner()) = KvCache::default();
        *tracker().lock().unwrap_or_else(|e| e.into_inner()) = DailyCapTracker::new(now_ms);
        Self { _lock: lock }
    }

    pub(crate) fn with_db(db: Option<Db>, now_ms: i64) -> Self {
        let lock = test_lock();
        *TEST_OVERRIDE
            .get_or_init(|| Mutex::new(None))
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
        install(db);
        *tracker().lock().unwrap_or_else(|e| e.into_inner()) = DailyCapTracker::new(now_ms);
        Self { _lock: lock }
    }

    pub(crate) fn seed_count(&self, provider: &str, account_id: &str, count: u64, now_ms: i64) {
        self.seed_usage(provider, account_id, count, 0, now_ms);
    }

    pub(crate) fn seed_usage(
        &self,
        provider: &str,
        account_id: &str,
        requests: u64,
        tokens: u64,
        now_ms: i64,
    ) {
        self.seed_usage_with_effective(provider, account_id, requests, tokens, tokens, now_ms);
    }

    pub(crate) fn seed_usage_with_effective(
        &self,
        provider: &str,
        account_id: &str,
        requests: u64,
        tokens: u64,
        effective_tokens: u64,
        now_ms: i64,
    ) {
        let mut guard = tracker().lock().unwrap_or_else(|e| e.into_inner());
        guard.ensure_day(now_ms);
        let mut map = HashMap::new();
        map.insert(
            account_id.to_string(),
            DailyUsage {
                requests,
                tokens,
                effective_tokens,
            },
        );
        guard.apply_seed(beijing_day(now_ms), provider, map);
    }
}

#[cfg(test)]
impl Drop for TestCapGuard {
    fn drop(&mut self) {
        *TEST_OVERRIDE
            .get_or_init(|| Mutex::new(None))
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
        *db_slot().lock().unwrap_or_else(|e| e.into_inner()) = None;
        *kv_cache().lock().unwrap_or_else(|e| e.into_inner()) = KvCache::default();
        *tracker().lock().unwrap_or_else(|e| e.into_inner()) =
            DailyCapTracker::new(logging::now_ms());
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
    use crate::server::request_stats::{NewRequestEntry, RequestStats, Retention};
    use chrono::{FixedOffset, TimeZone};
    use serde_json::json;

    fn bj_ms(y: i32, m: u32, d: u32, hh: u32, mm: u32, ss: u32, millis: u32) -> i64 {
        let tz = FixedOffset::east_opt(8 * 3600).unwrap();
        let dt = tz
            .with_ymd_and_hms(y, m, d, hh, mm, ss)
            .single()
            .unwrap();
        dt.timestamp_millis() + i64::from(millis)
    }

    #[test]
    fn parse_kv_handles_default_zero_number_string_and_provider_map() {
        assert!(!DailyCapConfig::parse_kv_value(None).is_active());
        assert!(!DailyCapConfig::parse_kv_value(Some("null")).is_active());
        assert!(!DailyCapConfig::parse_kv_value(Some("0")).is_active());
        assert!(!DailyCapConfig::parse_kv_value(Some("-5")).is_active());
        assert!(!DailyCapConfig::parse_kv_value(Some("invalid-json")).is_active());

        let scalar = DailyCapConfig::parse_kv_value(Some("300"));
        assert_eq!(scalar.cap_for("officeace"), 300);
        assert_eq!(scalar.cap_for("loomy"), 0);

        let str_num = DailyCapConfig::parse_kv_value(Some("\"250\""));
        assert_eq!(str_num.cap_for("officeace"), 250);

        let obj = DailyCapConfig::parse_kv_value(Some(r#"{"OfficeAce":300,"loomy":0,"codearts":"120"}"#));
        assert_eq!(obj.cap_for("officeace"), 300);
        assert_eq!(obj.cap_for("loomy"), 0);
        assert_eq!(obj.cap_for("codearts"), 120);
    }

    #[test]
    fn u1_cap_blocks_at_threshold_and_recovers_at_beijing_midnight() {
        let before_midnight = bj_ms(2026, 12, 1, 23, 59, 59, 999);
        let at_midnight = bj_ms(2026, 12, 2, 0, 0, 0, 0);
        let cfg = DailyCapConfig::parse_kv_value(Some("3"));
        let mut t = DailyCapTracker::new(before_midnight);

        for i in 0..2 {
            t.note_settled_success("officeace", "oa-1", before_midnight - 1000 + i, before_midnight);
            assert!(!t.is_capped(&cfg, "officeace", "oa-1", before_midnight));
        }
        t.note_settled_success("officeace", "oa-1", before_midnight - 10, before_midnight);
        assert!(t.is_capped(&cfg, "officeace", "oa-1", before_midnight));

        // 昨日发起、零点后才结算的请求，不得污染新的一天
        t.note_settled_success("officeace", "oa-1", before_midnight, at_midnight);
        assert_eq!(t.count_of("officeace", "oa-1", at_midnight), 0);
        assert!(!t.is_capped(&cfg, "officeace", "oa-1", at_midnight));
    }

    #[test]
    fn u1_db_seed_counts_only_today_beijing_settled_successes_and_kv_hot_reloads() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("u1-seed.db")).unwrap();

        let t_today = bj_ms(2026, 12, 1, 14, 0, 0, 0);
        let t_yesterday = bj_ms(2026, 11, 30, 23, 59, 59, 999);
        let stats = RequestStats::with_db(Some(db.clone()), Retention::default);

        let make = |id: &str, ts: i64, acc: &str, status: i64, err: Option<&str>, is_test: bool| {
            let mut e = NewRequestEntry::new("glm-5.3", status);
            e.id = id.to_string();
            e.ts = Some(ts);
            e.provider = Some("officeace".to_string());
            e.account_id = acc.to_string();
            e.error = err.map(str::to_string);
            e.is_test = is_test;
            e
        };
        // 计入：今日 2 条真实 2xx 无 error
        stats.record(make("r1", t_today, "oa-a", 200, None, false));
        stats.record(make("r2", t_today + 1000, "oa-a", 200, None, false));
        // 不计入：昨日、流式中途报错、500、测试流量、非 officeace
        stats.record(make("r3", t_yesterday, "oa-a", 200, None, false));
        stats.record(make("r4", t_today + 2000, "oa-a", 200, Some("stream aborted"), false));
        stats.record(make("r5", t_today + 3000, "oa-a", 500, Some("upstream 500"), false));
        stats.record(make("r6", t_today + 4000, "oa-a", 200, None, true));

        let mut other = make("r7", t_today + 5000, "lm-1", 200, None, false);
        other.provider = Some("loomy".to_string());
        stats.record(other);

        // 先测 kv 未配置：关闭状态
        let _guard = TestCapGuard::with_db(Some(db.clone()), t_today);
        assert!(!current_config(t_today).is_active());

        // 写入 kv officeaceDailyCap=2（并验证配置 write_conn 不会误删它）
        db.with(|conn| {
            conn.execute(
                "INSERT INTO kv(key, value) VALUES (?1, '2')",
                rusqlite::params![KEY_OFFICEACE_DAILY_CAP],
            )
            .unwrap();
            let raw = json!({"someConfig": 1}).as_object().unwrap().clone();
            crate::server::config::sql::write_conn(conn, &raw).unwrap();
        });

        // 经过 5s TTL 热读生效，且种子聚合精确得出 oa-a=2
        let t_check = t_today + KV_REFRESH_INTERVAL_MS + 100;
        let oa_a = json!({"id": "oa-a", "provider": "officeace", "enabled": true});
        let oa_b = json!({"id": "oa-b", "provider": "officeace", "enabled": true});
        assert!(is_account_capped(&oa_a, t_check));
        assert!(!is_account_capped(&oa_b, t_check));
        assert!(schema::is_reserved(KEY_OFFICEACE_DAILY_CAP));
    }

    #[test]
    fn u1_record_with_limiter_increments_live_once_per_terminal_id() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("u1-live.db")).unwrap();
        let now = logging::now_ms();
        db.with(|conn| {
            conn.execute(
                "INSERT INTO kv(key, value) VALUES (?1, '2')",
                rusqlite::params![KEY_OFFICEACE_DAILY_CAP],
            )
            .unwrap();
        });
        let _guard = TestCapGuard::with_db(Some(db.clone()), now);
        let stats = RequestStats::with_db(Some(db), Retention::default);

        let make = |id: &str, status: i64, err: Option<&str>, is_test: bool| {
            let mut e = NewRequestEntry::new("glm-5.3", status);
            e.id = id.to_string();
            e.ts = Some(now);
            e.provider = Some("officeace".to_string());
            e.account_id = "oa-live".to_string();
            e.error = err.map(str::to_string);
            e.is_test = is_test;
            e
        };
        // 第 1 条真实成功 + 对同一请求 ID 的重复收尾调用 + 非成功请求 → 只计 1 次
        stats.record(make("live-1", 200, None, false));
        stats.record(make("live-1", 200, None, false));
        stats.record(make("live-err", 500, Some("upstream 500"), false));
        stats.record(make("live-stream-err", 200, Some("aborted"), false));
        stats.record(make("live-test", 200, None, true));

        let acc = json!({"id": "oa-live", "provider": "officeace", "enabled": true});
        assert!(!is_account_capped(&acc, now), "only 1 unique settled success should not hit cap 2");

        // 第 2 条真实成功 → 达到日上限 2，立即拦截
        stats.record(make("live-2", 200, None, false));
        assert!(is_account_capped(&acc, now), "2nd unique settled success must trigger cap 2");
    }

    fn setup_store_with_accounts(accounts: &[(&str, &str, i64, bool)]) -> (tempfile::TempDir, UpstreamService) {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("u1-route.db")).unwrap();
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
    fn u1_acceptance_zero_fallback_and_sticky_behavior_across_fast_and_legacy() {
        let _vis = crate::server::core::account_store::store_view::TestVisibleProvidersGuard::allow(&["officeace"]);
        let now = logging::now_ms();
        let (_dir, service) = setup_store_with_accounts(&[
            ("oa-1", "officeace", 10, true),
            ("oa-2", "officeace", 20, true),
        ]);
        let snapshot = service.store.routing_snapshot();
        let oa_ids: Vec<String> = snapshot
            .by_provider
            .get("officeace")
            .unwrap()
            .iter()
            .map(|a| a["id"].as_str().unwrap().to_string())
            .collect();
        let oa1 = oa_ids[0].clone();
        let oa2 = oa_ids[1].clone();

        let keys = routing::CooldownKeys::new("glm-5.3");
        let routing_cfg = test_routing(&service, "glm-5.3");

        // 1) 上限=0（关闭）：行为与现状一致，正常选中优先级最小的 oa-1
        {
            let _guard = TestCapGuard::new(Some(DailyCapConfig::parse_kv_value(Some("0"))), now);
            let fast = scheduler_bridge::try_select_fast(
                &service,
                &["officeace"],
                &keys,
                &[],
                None,
                "sess-1",
                &routing_cfg,
            )
            .expect("fast path should handle")
            .expect("cap=0 should pick oa");
            assert_eq!(fast.0.provider, "officeace");
            drop(fast.1);

            let legacy = rotate::select_target_account_sync(
                &service,
                &["officeace"],
                &keys,
                &[],
                None,
                "sess-1",
                &routing_cfg,
            )
            .expect("legacy cap=0 should pick oa");
            assert_eq!(legacy.provider, "officeace");
        }

        // 2) sticky 迁移 + 未受限会话照常粘滞 + 全部达上限 0 次出现 officeace（无回退）
        {
            let guard = TestCapGuard::new(Some(DailyCapConfig::parse_kv_value(Some("300"))), now);
            // 先让 sess-a 粘住 oa1、sess-b 粘住 oa2
            service.scheduler.ensure_synced(&service.store, now);
            service.scheduler.inner.record_feedback(llm_pool_scheduler::AttemptFeedback {
                node_id: oa1.clone(),
                model: "glm-5.3".into(),
                sticky_key: "sess-a".into(),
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
            service.scheduler.inner.record_feedback(llm_pool_scheduler::AttemptFeedback {
                node_id: oa2.clone(),
                model: "glm-5.3".into(),
                sticky_key: "sess-b".into(),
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
            service.route.sticky_bind("sess-a", "glm-5.3", &oa1, "header", now, 3_600_000, service.route.sticky_generation());
            service.route.sticky_bind("sess-b", "glm-5.3", &oa2, "header", now, 3_600_000, service.route.sticky_generation());

            // 仅 oa1 达上限 300
            guard.seed_count("officeace", &oa1, 300, now);

            // sess-a（原粘住 oa1）自动改钉到剩余候选 oa2
            let (target_a, lease_a) = scheduler_bridge::try_select_fast(
                &service,
                &["officeace"],
                &keys,
                &[],
                None,
                "sess-a",
                &routing_cfg,
            )
            .unwrap()
            .expect("should migrate to oa2");
            assert_eq!(target_a.account_id.as_deref(), Some(oa2.as_str()));
            drop(lease_a);

            // sess-b（原粘住 oa2）仍然 sticky 命中 oa2
            let (target_b, lease_b) = scheduler_bridge::try_select_fast(
                &service,
                &["officeace"],
                &keys,
                &[],
                None,
                "sess-b",
                &routing_cfg,
            )
            .unwrap()
            .expect("sess-b should keep sticky oa2");
            assert_eq!(target_b.account_id.as_deref(), Some(oa2.as_str()));
            assert_eq!(target_b.decision.as_ref().and_then(|d| d.get("stickyHit")).and_then(Value::as_bool), Some(true));
            drop(lease_b);

            // legacy 路径也同样把 sess-a 改钉到 oa2
            let legacy_a = rotate::select_target_account_sync(
                &service,
                &["officeace"],
                &keys,
                &[],
                None,
                "sess-a",
                &routing_cfg,
            )
            .expect("legacy should migrate to oa2");
            assert_eq!(legacy_a.account_id.as_deref(), Some(oa2.as_str()));

            // 全部 officeace 账号都达上限：选号结果中 officeace 出现次数 = 0（必须走失败路径，绝不回退）
            guard.seed_count("officeace", &oa2, 300, now);
            let fast_all_capped = scheduler_bridge::try_select_fast(
                &service,
                &["officeace"],
                &keys,
                &[],
                None,
                "sess-b",
                &routing_cfg,
            )
            .expect("fast path must return explicit 503 instead of falling back");
            let fast_err = fast_all_capped.err().expect("must fail when all officeace capped");
            assert_eq!(fast_err.status_code, 503);
            assert_eq!(fast_err.code.as_deref(), Some("daily_cap_reached"));

            let legacy_all_capped = rotate::select_target_account_sync(
                &service,
                &["officeace"],
                &keys,
                &[],
                None,
                "sess-b",
                &routing_cfg,
            );
            let legacy_err = legacy_all_capped.err().expect("legacy must fail with zero fallback");
            assert_eq!(legacy_err.status_code, 503);
            assert_eq!(legacy_err.code.as_deref(), Some("daily_cap_reached"));
        }
    }

    #[test]
    fn u1_all_officeace_capped_falls_over_to_loomy_and_zero_fallback_when_loomy_unavailable() {
        let _vis = crate::server::core::account_store::store_view::TestVisibleProvidersGuard::allow(&[
            "officeace",
            "loomy",
        ]);
        let now = logging::now_ms();
        let (_dir, service) = setup_store_with_accounts(&[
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

        let keys = routing::CooldownKeys::new("glm-5.3");
        let routing_cfg = test_routing(&service, "glm-5.3");
        let guard = TestCapGuard::new(Some(DailyCapConfig::parse_kv_value(Some("300"))), now);
        guard.seed_count("officeace", &oa1, 300, now);

        // oa-1 达上限，连续多次请求在 fast 与 legacy 两条路径上均只切到 loomy，officeace 出现 0 次
        for idx in 0..5 {
            let sess = format!("sess-mix-{idx}");
            let (fast, lease) = scheduler_bridge::try_select_fast(
                &service,
                &["officeace", "loomy"],
                &keys,
                &[],
                None,
                &sess,
                &routing_cfg,
            )
            .unwrap()
            .expect("should pick loomy");
            assert_eq!(fast.provider, "loomy");
            assert_eq!(fast.account_id.as_deref(), Some(lm1.as_str()));
            drop(lease);

            let legacy = rotate::select_target_account_sync(
                &service,
                &["officeace", "loomy"],
                &keys,
                &[],
                None,
                &sess,
                &routing_cfg,
            )
            .expect("legacy should pick loomy");
            assert_eq!(legacy.provider, "loomy");
            assert_eq!(legacy.account_id.as_deref(), Some(lm1.as_str()));
        }

        // 把 loomy 也禁用：绝不放行已达上限的 officeace，必须显式 503
        service.store.update_account(&lm1, &json!({ "enabled": false })).unwrap();
        let fast_err = scheduler_bridge::try_select_fast(
            &service,
            &["officeace", "loomy"],
            &keys,
            &[],
            None,
            "sess-none",
            &routing_cfg,
        )
        .expect("fast path must return explicit 503")
        .err()
        .expect("must fail when only capped officeace remains enabled");
        assert_eq!(fast_err.status_code, 503);
        assert_eq!(fast_err.code.as_deref(), Some("daily_cap_reached"));

        let legacy_err = rotate::select_target_account_sync(
            &service,
            &["officeace", "loomy"],
            &keys,
            &[],
            None,
            "sess-none",
            &routing_cfg,
        )
        .err()
        .expect("legacy must fail with zero fallback");
        assert_eq!(legacy_err.status_code, 503);
        assert_eq!(legacy_err.code.as_deref(), Some("daily_cap_reached"));
    }

    #[test]
    fn u1_v2_parses_nested_config_and_enforces_unsubscribed_and_token_caps() {
        let cfg = DailyCapConfig::parse_kv_value(Some(
            r#"{
                "officeace": {
                    "default": 300,
                    "unsubscribed": 150,
                    "maxDailyTokens": 20000000,
                    "unsubscribedMaxDailyTokens": 8000000
                },
                "codearts": {
                    "requests": 100
                }
            }"#,
        ));
        assert!(cfg.is_active());
        assert_eq!(cfg.cap_for("officeace"), 300);
        assert_eq!(cfg.effective_caps("officeace", false), (300, 20_000_000));
        assert_eq!(cfg.effective_caps("officeace", true), (150, 8_000_000));
        assert_eq!(cfg.effective_caps("codearts", false), (100, 0));
        assert_eq!(cfg.effective_caps("codearts", true), (100, 0));

        // 局部只限制 unsubscribed（subscribed 保持 0 = 不限）
        let unsub_only = DailyCapConfig::parse_kv_value(Some(
            r#"{"officeace": {"unsubscribed": 50, "unsubscribedMaxDailyTokens": 500000}}"#,
        ));
        assert!(unsub_only.has_provider_cap("officeace"));
        assert!(unsub_only.uses_unsubscribed_cohort("officeace"));
        assert_eq!(unsub_only.effective_caps("officeace", false), (0, 0));
        assert_eq!(
            unsub_only.effective_caps("officeace", true),
            (50, 500_000)
        );

        let before_midnight = bj_ms(2026, 12, 1, 23, 59, 0, 0);
        let at_midnight = bj_ms(2026, 12, 2, 0, 0, 0, 0);
        let mut t = DailyCapTracker::new(before_midnight);

        // 150 次即触发 unsubscribed 上限，但对 subscribed 账号仍未达 300
        for i in 0..150 {
            t.note_settled_usage(
                "officeace",
                "oa-unsub",
                before_midnight - 10_000 + i,
                1000,
                before_midnight,
            );
            t.note_settled_usage(
                "officeace",
                "oa-sub",
                before_midnight - 10_000 + i,
                1000,
                before_midnight,
            );
        }
        assert!(t.is_capped_with_cohort(&cfg, "officeace", "oa-unsub", true, before_midnight));
        assert!(!t.is_capped_with_cohort(&cfg, "officeace", "oa-sub", false, before_midnight));

        // 请求数很少但单日 Token 达到上限（20M）也触发拦截
        t.note_settled_usage(
            "officeace",
            "oa-tok",
            before_midnight - 1000,
            20_000_000,
            before_midnight,
        );
        assert_eq!(t.count_of("officeace", "oa-tok", before_midnight), 1);
        assert_eq!(
            t.tokens_of("officeace", "oa-tok", before_midnight),
            20_000_000
        );
        assert!(t.is_capped_with_cohort(&cfg, "officeace", "oa-tok", false, before_midnight));

        // 北京零点同时清零请求次数和 Token
        assert!(!t.is_capped_with_cohort(&cfg, "officeace", "oa-unsub", true, at_midnight));
        assert!(!t.is_capped_with_cohort(&cfg, "officeace", "oa-tok", false, at_midnight));
        assert_eq!(t.tokens_of("officeace", "oa-tok", at_midnight), 0);
    }

    #[test]
    fn u1_v2_unsubscribed_and_token_db_seed_work_in_scheduler_and_rotate() {
        let _vis = crate::server::core::account_store::store_view::TestVisibleProvidersGuard::allow(&[
            "officeace",
        ]);
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("u1-v2.db")).unwrap();
        let store = AccountStore::with_db(Some(db.clone()));
        let mut real_ids = Vec::new();
        for (hint, prio) in [("oa-sub", 10), ("oa-unsub", 20), ("oa-tok", 30)] {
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
        let oa_sub = real_ids[0].clone();
        let oa_unsub = real_ids[1].clone();
        let oa_tok = real_ids[2].clone();

        let now = bj_ms(2026, 12, 1, 15, 0, 0, 0);
        let stats = RequestStats::with_db(Some(db.clone()), Retention::default);
        // 预先落库：oa_sub 2 次（有余额 500）、oa_unsub 2 次（UNSUBSCRIBED/remaining=None）、oa_tok 1 次但消耗 10k tokens
        for (idx, acc, tok) in [
            ("r-sub-1", &oa_sub, 100),
            ("r-sub-2", &oa_sub, 100),
            ("r-uns-1", &oa_unsub, 100),
            ("r-uns-2", &oa_unsub, 100),
            ("r-tok-1", &oa_tok, 10_000),
        ] {
            let mut e = NewRequestEntry::new("glm-5.3", 200);
            e.id = idx.to_string();
            e.ts = Some(now);
            e.provider = Some("officeace".to_string());
            e.account_id = acc.clone();
            e.total_tokens = tok;
            stats.record(e);
        }

        let kv_val = r#"{"officeace":{"default":5,"unsubscribed":2,"maxDailyTokens":10000,"unsubscribedMaxDailyTokens":5000}}"#;
        db.with(|conn| {
            conn.execute(
                "INSERT INTO kv(key, value) VALUES (?1, ?2)",
                rusqlite::params![KEY_OFFICEACE_DAILY_CAP, kv_val],
            )
            .unwrap();
        });

        let service = UpstreamService::new(store.clone(), AuthService::for_store(store));
        let _guard = TestCapGuard::with_db(Some(db), now);
        crate::server::core::usage_records::set_balance_fact_for_test(
            &oa_sub,
            Some(crate::server::core::usage_records::BalanceFact {
                remaining: Some(500.0),
                unlimited: false,
            }),
        );
        crate::server::core::usage_records::set_balance_fact_for_test(
            &oa_unsub,
            Some(crate::server::core::usage_records::BalanceFact {
                remaining: None,
                unlimited: false,
            }),
        );
        crate::server::core::usage_records::set_balance_fact_for_test(
            &oa_tok,
            Some(crate::server::core::usage_records::BalanceFact {
                remaining: None,
                unlimited: true,
            }),
        );

        let keys = routing::CooldownKeys::new("glm-5.3");
        let routing_cfg = test_routing(&service, "glm-5.3");
        let snapshot = service.store.routing_snapshot();
        let capped = capped_account_ids_for_providers(&snapshot, &["officeace"], now);
        assert!(capped.contains(&oa_unsub), "unsubscribed cohort at 2/2 must be capped");
        assert!(capped.contains(&oa_tok), "unlimited token cap at 10k/10k must be capped");
        assert!(!capped.contains(&oa_sub), "subscribed cohort at 2/5 must remain active");

        let (fast, lease) = scheduler_bridge::try_select_fast(
            &service,
            &["officeace"],
            &keys,
            &[],
            None,
            "sess-v2",
            &routing_cfg,
        )
        .unwrap()
        .expect("should pick oa-sub");
        assert_eq!(fast.account_id.as_deref(), Some(oa_sub.as_str()));
        drop(lease);

        let legacy = rotate::select_target_account_sync(
            &service,
            &["officeace"],
            &keys,
            &[],
            None,
            "sess-v2",
            &routing_cfg,
        )
        .expect("legacy should pick oa-sub");
        assert_eq!(legacy.account_id.as_deref(), Some(oa_sub.as_str()));

        crate::server::core::usage_records::set_balance_fact_for_test(&oa_sub, None);
        crate::server::core::usage_records::set_balance_fact_for_test(&oa_unsub, None);
        crate::server::core::usage_records::set_balance_fact_for_test(&oa_tok, None);
    }

    #[test]
    fn log_throttle_ignores_small_backward_clock_skew_and_tracks_suppressed() {
        let now = 1_764_600_000_000_i64;
        let mut tracker = DailyCapTracker::new(now);
        let block = CapBlock {
            usage: DailyUsage {
                requests: 50,
                tokens: 1_000,
                effective_tokens: 200,
            },
            req_cap: 50,
            tok_cap: 0,
            eff_cap: 0,
            is_unsubscribed: true,
            is_hard: true,
            hit_requests: true,
            hit_tokens: false,
            hit_effective_tokens: false,
        };
        let first = tracker
            .maybe_format_block_log("oa-1", "officeace", block, now)
            .expect("首次日志必须输出");
        assert!(first.contains("折叠同类提示 0 次"));
        assert!(
            tracker
                .maybe_format_block_log("oa-1", "officeace", block, now - 50)
                .is_none(),
            "并发 50ms 逆序时间戳不得重复打印"
        );
        assert!(
            tracker
                .maybe_format_block_log("oa-1", "officeace", block, now + 500)
                .is_none(),
            "节流窗内正序不得重复打印"
        );
        let after = tracker
            .maybe_format_block_log("oa-1", "officeace", block, now + LOG_THROTTLE_MS)
            .expect("节流窗到期后应恢复输出并汇报折叠次数");
        assert!(after.contains("折叠同类提示 2 次"), "{after}");
    }

    #[test]
    fn wave2_effective_token_accounting_excludes_cache_reads_in_live_and_db_seed() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("u1-eff.db")).unwrap();
        let now = logging::now_ms();
        // 配置净有效 Token 软上限 1.6M（硬 2.5M）：10M 总 Token 里含 9M cache_read -> 净有效仅 1.1M，不得被误杀！
        let kv_val = r#"{"officeace":{"softDrain":true,"unsubscribedMaxDailyEffectiveTokens":1600000,"unsubscribedHardMaxDailyEffectiveTokens":2500000}}"#;
        db.with(|conn| {
            conn.execute(
                "INSERT INTO kv(key, value) VALUES (?1, ?2)",
                rusqlite::params![KEY_OFFICEACE_DAILY_CAP, kv_val],
            )
            .unwrap();
        });
        let _guard = TestCapGuard::with_db(Some(db.clone()), now);
        let stats = RequestStats::with_db(Some(db.clone()), Retention::default);

        crate::server::core::usage_records::set_balance_fact_for_test(
            "oa-cache",
            Some(crate::server::core::usage_records::BalanceFact {
                remaining: None,
                unlimited: false,
            }),
        );

        let mut e1 = NewRequestEntry::new("glm-5.3", 200);
        e1.id = "eff-live-1".to_string();
        e1.ts = Some(now);
        e1.provider = Some("officeace".to_string());
        e1.account_id = "oa-cache".to_string();
        e1.prompt_tokens = 10_000_000;
        e1.cache_read_tokens = 9_000_000;
        e1.completion_tokens = 100_000;
        e1.total_tokens = 10_100_000;
        stats.record(e1);

        let cfg = current_config(now);
        {
            let mut tr = tracker().lock().unwrap_or_else(|e| e.into_inner());
            let usage = tr.usage_of("officeace", "oa-cache", now);
            assert_eq!(usage.tokens, 10_100_000);
            assert_eq!(usage.effective_tokens, 1_100_000);
            assert!(
                tr.evaluate_block(&cfg, "officeace", "oa-cache", true, now)
                    .is_none(),
                "10.1M raw tokens with 9M cache_read is only 1.1M effective < 1.6M soft cap"
            );
        }

        // 再消耗 600k 非缓存净 Token -> 累计 1.7M effective -> 触发软限流（is_hard=false）
        let mut e2 = NewRequestEntry::new("glm-5.3", 200);
        e2.id = "eff-live-2".to_string();
        e2.ts = Some(now);
        e2.provider = Some("officeace".to_string());
        e2.account_id = "oa-cache".to_string();
        e2.prompt_tokens = 500_000;
        e2.cache_read_tokens = 0;
        e2.completion_tokens = 100_000;
        e2.total_tokens = 600_000;
        stats.record(e2);

        {
            let mut tr = tracker().lock().unwrap_or_else(|e| e.into_inner());
            let blk = tr
                .evaluate_block(&cfg, "officeace", "oa-cache", true, now)
                .expect("1.7M effective must hit 1.6M soft cap");
            assert!(!blk.is_hard);
            assert!(blk.hit_effective_tokens);
        }

        // 清空内存 tracker 验证重启从 SQLite 播种出的 effective_tokens 完全一致（1.7M）
        *tracker().lock().unwrap_or_else(|e| e.into_inner()) = DailyCapTracker::new(now);
        ensure_seeded_for_providers(&cfg, std::iter::once("officeace"), now);
        {
            let mut tr = tracker().lock().unwrap_or_else(|e| e.into_inner());
            assert_eq!(tr.effective_tokens_of("officeace", "oa-cache", now), 1_700_000);
            let blk = tr
                .evaluate_block(&cfg, "officeace", "oa-cache", true, now)
                .expect("DB re-seed must preserve 1.7M effective tokens");
            assert!(!blk.is_hard);
        }

        // 再加 900k 净 Token -> 2.6M >= 2.5M hard cap -> is_hard=true
        let mut e3 = NewRequestEntry::new("glm-5.3", 200);
        e3.id = "eff-live-3".to_string();
        e3.ts = Some(now);
        e3.provider = Some("officeace".to_string());
        e3.account_id = "oa-cache".to_string();
        e3.prompt_tokens = 800_000;
        e3.cache_read_tokens = 0;
        e3.completion_tokens = 100_000;
        e3.total_tokens = 900_000;
        stats.record(e3);
        {
            let mut tr = tracker().lock().unwrap_or_else(|e| e.into_inner());
            let blk = tr
                .evaluate_block(&cfg, "officeace", "oa-cache", true, now)
                .expect("2.6M effective must hit 2.5M hard cap");
            assert!(blk.is_hard);
        }

        crate::server::core::usage_records::set_balance_fact_for_test("oa-cache", None);
    }

    #[test]
    fn wave2_soft_drain_preserves_sticky_session_until_hard_brake() {
        let _vis = crate::server::core::account_store::store_view::TestVisibleProvidersGuard::allow(&[
            "officeace",
        ]);
        let now = logging::now_ms();
        let (_dir, service) = setup_store_with_accounts(&[
            ("oa-1", "officeace", 10, true),
            ("oa-2", "officeace", 20, true),
        ]);
        let snapshot = service.store.routing_snapshot();
        let oa_ids: Vec<String> = snapshot
            .by_provider
            .get("officeace")
            .unwrap()
            .iter()
            .map(|a| a["id"].as_str().unwrap().to_string())
            .collect();
        let oa1 = oa_ids[0].clone();
        let oa2 = oa_ids[1].clone();

        crate::server::core::usage_records::set_balance_fact_for_test(
            &oa1,
            Some(crate::server::core::usage_records::BalanceFact {
                remaining: None,
                unlimited: false,
            }),
        );
        crate::server::core::usage_records::set_balance_fact_for_test(
            &oa2,
            Some(crate::server::core::usage_records::BalanceFact {
                remaining: None,
                unlimited: false,
            }),
        );

        let cfg = DailyCapConfig::parse_kv_value(Some(
            r#"{"officeace":{"softDrain":true,"unsubscribed":110,"unsubscribedHard":160}}"#,
        ));
        let guard = TestCapGuard::new(Some(cfg), now);

        service.scheduler.ensure_synced(&service.store, now);
        service.scheduler.inner.record_feedback(llm_pool_scheduler::AttemptFeedback {
            node_id: oa1.clone(),
            model: "glm-5.3".into(),
            sticky_key: "sess-soft-keep".into(),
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
            "sess-soft-keep",
            "glm-5.3",
            &oa1,
            "header",
            now,
            3_600_000,
            service.route.sticky_generation(),
        );

        // oa1 到达软上限 120 (< 硬上限 160)：进入 soft_drain，而非 hard
        guard.seed_count("officeace", &oa1, 120, now);
        let (hard, soft) = partition_account_ids_for_providers(&snapshot, &["officeace"], now);
        assert!(!hard.contains(&oa1));
        assert!(soft.contains(&oa1));

        let keys = routing::CooldownKeys::new("glm-5.3");
        let routing_cfg = test_routing(&service, "glm-5.3");

        // 1) 已有 Sticky 会话在快路径和 legacy 路径都继续命中 oa1！
        let (fast_sticky, l_s) = scheduler_bridge::try_select_fast(
            &service,
            &["officeace"],
            &keys,
            &[],
            None,
            "sess-soft-keep",
            &routing_cfg,
        )
        .unwrap()
        .expect("sticky keeps soft-drained oa1");
        assert_eq!(fast_sticky.account_id.as_deref(), Some(oa1.as_str()));
        drop(l_s);

        let legacy_sticky = rotate::select_target_account_sync(
            &service,
            &["officeace"],
            &keys,
            &[],
            None,
            "sess-soft-keep",
            &routing_cfg,
        )
        .expect("legacy sticky keeps soft-drained oa1");
        assert_eq!(legacy_sticky.account_id.as_deref(), Some(oa1.as_str()));

        // 2) 全新会话严格避开软上限的 oa1，落到 oa2
        let (fast_new, l_n) = scheduler_bridge::try_select_fast(
            &service,
            &["officeace"],
            &keys,
            &[],
            None,
            "sess-fresh",
            &routing_cfg,
        )
        .unwrap()
        .expect("new session avoids soft-drained oa1");
        assert_eq!(fast_new.account_id.as_deref(), Some(oa2.as_str()));
        drop(l_n);

        // 3) oa1 继续消耗到硬安全刹车 160 -> 转入 hard -> Sticky 必须干净迁移到 oa2！
        guard.seed_count("officeace", &oa1, 160, now);
        let (hard2, soft2) = partition_account_ids_for_providers(&snapshot, &["officeace"], now);
        assert!(hard2.contains(&oa1));
        assert!(!soft2.contains(&oa1));

        let (fast_migrated, l_m) = scheduler_bridge::try_select_fast(
            &service,
            &["officeace"],
            &keys,
            &[],
            None,
            "sess-soft-keep",
            &routing_cfg,
        )
        .unwrap()
        .expect("hard brake migrates sticky to oa2");
        assert_eq!(fast_migrated.account_id.as_deref(), Some(oa2.as_str()));
        drop(l_m);

        crate::server::core::usage_records::set_balance_fact_for_test(&oa1, None);
        crate::server::core::usage_records::set_balance_fact_for_test(&oa2, None);
    }
}
