//! Per-account natural-day (UTC+8 midnight) request & token cap controller (U1).
//!
//! - Uses Beijing calendar day (`core::beijing`) so resets align with upstream daily quotas.
//! - Zero DB scans on hot selection paths: seeds once per day/provider from SQLite `requests`,
//!   then increments atomically in memory as settled requests complete.
//! - Controlled via `kv` keys `accountDailyCap` (primary) and `officeaceDailyCap` (legacy alias)
//!   with 5s TTL hot reload; disabled by default.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use serde_json::Value;

use super::kv_cache::KvHotConfig;
use crate::server::core::account_store::RoutingSnapshot;
use crate::server::core::{beijing, routing, routing_groups, usage_records};
use crate::server::db::Db;
use crate::server::logging;

/// Primary KV key for daily cap configuration.
pub const KEY_DAILY_CAP: &str = "accountDailyCap";
/// Legacy KV key kept as automatic fallback for existing production databases.
pub const LEGACY_KEY_DAILY_CAP: &str = "officeaceDailyCap";
const LEGACY_KEYS_DAILY_CAP: &[&str] = &[LEGACY_KEY_DAILY_CAP];
/// Default target provider when a scalar integer cap is configured.
pub const DEFAULT_PROVIDER: &str = "officeace";

const LOG_THROTTLE_MS: i64 = 3_600_000;

/// Per-provider daily cap limits (0 = dimension disabled).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProviderDailyCap {
    /// Two-stage drain mode: block new sessions at soft limits while letting sticky sessions finish until hard limits.
    pub soft_drain: bool,
    pub default_requests: u64,
    pub unsubscribed_requests: u64,
    pub default_tokens: u64,
    pub unsubscribed_tokens: u64,
    /// Net effective daily tokens (`max(0, prompt_tokens - cache_read_tokens) + completion_tokens`, 0 = disabled).
    pub default_effective_tokens: u64,
    pub unsubscribed_effective_tokens: u64,
    /// Hard safety brake when `soft_drain == true` (defaults to 1.4x/1.5x of soft limit if unset).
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

/// Parsed daily cap configuration across providers (empty map = disabled).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DailyCapConfig {
    providers: HashMap<String, ProviderDailyCap>,
}

impl DailyCapConfig {
    /// Parse `kv.value` JSON text (scalar number/string defaults to `officeace`, or per-provider map).
    pub fn parse_kv_value(raw: Option<&str>) -> Self {
        let Some(text) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Self::default();
        };
        let Ok(value) = serde_json::from_str::<Value>(text) else {
            return Self::default();
        };
        Self::from_json(&value)
    }

    fn parse_from_kv(raw: Option<&str>, _from_legacy: bool) -> Self {
        Self::parse_kv_value(raw)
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

/// Accumulated per-account usage within the current Beijing calendar day.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DailyUsage {
    pub requests: u64,
    pub tokens: u64,
    pub effective_tokens: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CapBlock {
    pub usage: DailyUsage,
    pub req_cap: u64,
    pub tok_cap: u64,
    pub eff_cap: u64,
    pub is_unsubscribed: bool,
    pub is_hard: bool,
    pub hit_requests: bool,
    pub hit_tokens: bool,
    pub hit_effective_tokens: bool,
}

fn parse_positive_u64(value: &Value) -> Option<u64> {
    let parsed = match value {
        Value::Number(num) => num.as_u64(),
        Value::String(text) => text.trim().parse::<u64>().ok(),
        _ => None,
    };
    parsed.filter(|&v| v > 0)
}

/// Stateful daily counter machine resetting at UTC+8 midnight.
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
            day: beijing::day_index(now_ms),
            counts: HashMap::new(),
            seeded_providers: HashSet::new(),
            last_cap_log_ms: HashMap::new(),
        }
    }

    pub fn ensure_day(&mut self, now_ms: i64) {
        let today = beijing::day_index(now_ms);
        if today != self.day {
            self.day = today;
            self.counts.clear();
            self.seeded_providers.clear();
            self.last_cap_log_ms.clear();
        }
    }

    pub fn needs_seed(&mut self, provider: &str, now_ms: i64) -> Option<(i64, String)> {
        self.ensure_day(now_ms);
        let prov = provider.trim().to_ascii_lowercase();
        if prov.is_empty() || self.seeded_providers.contains(&prov) {
            return None;
        }
        Some((self.day, prov))
    }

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

    /// Record one settled successful request; ignores requests originated before today's UTC+8 midnight.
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
        if beijing::day_index(record_ts_ms) != self.day {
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

    pub(crate) fn evaluate_block(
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
        let hit_hard_eff = resolved.hard_effective_tokens > 0
            && usage.effective_tokens >= resolved.hard_effective_tokens;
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
            let hit_soft_req =
                resolved.soft_requests > 0 && usage.requests >= resolved.soft_requests;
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
                let cohort = if block.is_unsubscribed {
                    " [unsubscribed]"
                } else {
                    ""
                };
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

/// Explicit 503 returned when all enabled candidates hit their daily cap (zero fallback).
pub fn daily_cap_error(capped_count: usize) -> crate::server::errors::GatewayError {
    crate::server::errors::GatewayError::with_status(
        503,
        format!(
            "所有启用中的账号均已达到单号自然日请求上限（已过滤 {capped_count} 个账号），无可用账号可转发；次日 00:00 (+08:00) 自动恢复"
        ),
    )
    .with_code("daily_cap_reached")
}

fn query_day_counts_from_db(
    db: &Db,
    provider: &str,
    day: i64,
) -> Option<HashMap<String, DailyUsage>> {
    let (start_ms, end_ms) = beijing::day_bounds_ms(day);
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

/// Owned per-server daily cap controller (zero process-global singletons).
#[derive(Debug)]
pub struct DailyCapController {
    kv: KvHotConfig<DailyCapConfig>,
    tracker: Mutex<DailyCapTracker>,
}

impl DailyCapController {
    pub fn new(db: Option<Db>, now_ms: i64) -> Self {
        Self {
            kv: KvHotConfig::new(
                db,
                KEY_DAILY_CAP,
                LEGACY_KEYS_DAILY_CAP,
                DailyCapConfig::parse_from_kv,
            ),
            tracker: Mutex::new(DailyCapTracker::new(now_ms)),
        }
    }

    pub fn new_now(db: Option<Db>) -> Self {
        Self::new(db, logging::now_ms())
    }

    pub fn current_config(&self, now_ms: i64) -> DailyCapConfig {
        self.kv.get(now_ms)
    }

    pub fn invalidate(&self) {
        self.kv.invalidate();
    }

    pub fn db(&self) -> Option<&Db> {
        self.kv.db()
    }

    pub fn config_probe_json(&self, now_ms: i64) -> Value {
        let cfg = self.current_config(now_ms);
        let mut map = serde_json::Map::new();
        for (prov, cap) in &cfg.providers {
            map.insert(
                prov.clone(),
                serde_json::json!({
                    "softDrain": cap.soft_drain,
                    "default": cap.default_requests,
                    "unsubscribed": cap.unsubscribed_requests,
                    "maxDailyTokens": cap.default_tokens,
                    "unsubscribedMaxDailyTokens": cap.unsubscribed_tokens,
                    "maxDailyEffectiveTokens": cap.default_effective_tokens,
                    "unsubscribedMaxDailyEffectiveTokens": cap.unsubscribed_effective_tokens,
                    "defaultHard": cap.default_hard_requests,
                    "unsubscribedHard": cap.unsubscribed_hard_requests,
                    "hardMaxDailyTokens": cap.default_hard_tokens,
                    "unsubscribedHardMaxDailyTokens": cap.unsubscribed_hard_tokens,
                    "hardMaxDailyEffectiveTokens": cap.default_hard_effective_tokens,
                    "unsubscribedHardMaxDailyEffectiveTokens": cap.unsubscribed_hard_effective_tokens,
                }),
            );
        }
        serde_json::json!({
            "enabled": cfg.is_active(),
            "providers": map,
        })
    }

    pub fn ensure_seeded_for_providers<'a>(
        &self,
        cfg: &DailyCapConfig,
        providers: impl IntoIterator<Item = &'a str>,
        now_ms: i64,
    ) {
        if !cfg.is_active() {
            return;
        }
        let mut to_seed: Vec<(i64, String)> = Vec::new();
        {
            let mut guard = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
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
        let Some(db) = self.kv.db() else {
            return;
        };
        for (day, prov) in to_seed {
            if let Some(db_usage) = query_day_counts_from_db(db, &prov, day) {
                let mut guard = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
                guard.apply_seed(day, &prov, db_usage);
            }
        }
    }

    pub fn note_settled_usage_with_effective(
        &self,
        provider: &str,
        account_id: &str,
        record_ts_ms: i64,
        total_tokens: u64,
        effective_tokens: u64,
        now_ms: i64,
    ) {
        if provider.trim().is_empty() || account_id.is_empty() {
            return;
        }
        let prov_lower = provider.trim().to_ascii_lowercase();
        if prov_lower != DEFAULT_PROVIDER && !self.current_config(now_ms).has_provider_cap(&prov_lower)
        {
            return;
        }
        let mut guard = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
        guard.note_settled_usage_with_effective(
            &prov_lower,
            account_id,
            record_ts_ms,
            total_tokens,
            effective_tokens,
            now_ms,
        );
    }

    pub fn note_settled_usage(
        &self,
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

    pub fn is_account_capped(&self, account: &Value, now_ms: i64) -> bool {
        let cfg = self.current_config(now_ms);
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
        let is_unsub =
            cfg.uses_unsubscribed_cohort(provider) && usage_records::is_balance_untracked(id);
        self.ensure_seeded_for_providers(&cfg, std::iter::once(provider), now_ms);
        let mut guard = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
        guard.is_capped_with_cohort(&cfg, provider, id, is_unsub, now_ms)
    }

    fn partition_capped_from_items<'a, I>(
        &self,
        cfg: &DailyCapConfig,
        items: I,
        now_ms: i64,
    ) -> (HashSet<String>, HashSet<String>)
    where
        I: IntoIterator<Item = (&'a str, &'a str, String)>,
    {
        let candidates: Vec<(&'a str, &'a str, String)> = items
            .into_iter()
            .filter(|(provider, id, _)| cfg.has_provider_cap(provider) && !id.is_empty())
            .collect();
        if candidates.is_empty() {
            return (HashSet::new(), HashSet::new());
        }
        let resolved: Vec<(&'a str, &'a str, String, bool)> =
            usage_records::with_balance_facts(|facts| {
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
            let mut guard = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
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
            logging::log("[DailyCap]", &line);
        }
        (hard, soft)
    }

    pub fn partition_attempt_keys(
        &self,
        accounts: &[Value],
        now_ms: i64,
    ) -> (HashSet<String>, HashSet<String>) {
        let cfg = self.current_config(now_ms);
        if !cfg.is_active() {
            return (HashSet::new(), HashSet::new());
        }
        self.ensure_seeded_for_providers(
            &cfg,
            accounts.iter().map(routing::provider_of),
            now_ms,
        );
        self.partition_capped_from_items(
            &cfg,
            accounts.iter().filter_map(|account| {
                let provider = routing::provider_of(account);
                let id = routing::account_id(account)?;
                Some((provider, id, routing_groups::attempt_key(account)))
            }),
            now_ms,
        )
    }

    pub fn capped_attempt_keys(&self, accounts: &[Value], now_ms: i64) -> HashSet<String> {
        let (mut hard, soft) = self.partition_attempt_keys(accounts, now_ms);
        hard.extend(soft);
        hard
    }

    pub(crate) fn partition_account_ids_for_providers(
        &self,
        snapshot: &RoutingSnapshot,
        providers: &[&str],
        now_ms: i64,
    ) -> (HashSet<String>, HashSet<String>) {
        let cfg = self.current_config(now_ms);
        if !cfg.is_active() {
            return (HashSet::new(), HashSet::new());
        }
        self.ensure_seeded_for_providers(&cfg, providers.iter().copied(), now_ms);
        self.partition_capped_from_items(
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

    #[cfg(test)]
    pub(crate) fn set_config_override_for_test(&self, cfg: Option<DailyCapConfig>) {
        self.kv.set_override(cfg);
    }

    #[cfg(test)]
    pub(crate) fn invalidate_kv_for_test(&self) {
        self.kv.invalidate();
    }

    #[cfg(test)]
    pub(crate) fn seed_usage_for_test(
        &self,
        provider: &str,
        account_id: &str,
        requests: u64,
        tokens: u64,
        effective_tokens: u64,
        now_ms: i64,
    ) {
        let mut guard = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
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
        guard.apply_seed(beijing::day_index(now_ms), provider, map);
    }

    #[cfg(test)]
    pub(crate) fn seed_count_for_test(
        &self,
        provider: &str,
        account_id: &str,
        count: u64,
        now_ms: i64,
    ) {
        self.seed_usage_for_test(provider, account_id, count, 0, 0, now_ms);
    }

    #[cfg(test)]
    pub(crate) fn reset_tracker_for_test(&self, now_ms: i64) {
        *self.tracker.lock().unwrap_or_else(|e| e.into_inner()) = DailyCapTracker::new(now_ms);
    }

    #[cfg(test)]
    pub(crate) fn tracker_usage_for_test(
        &self,
        provider: &str,
        account_id: &str,
        now_ms: i64,
    ) -> DailyUsage {
        self.tracker
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .usage_of(provider, account_id, now_ms)
    }

    #[cfg(test)]
    pub(crate) fn evaluate_block_for_test(
        &self,
        cfg: &DailyCapConfig,
        provider: &str,
        account_id: &str,
        is_unsubscribed: bool,
        now_ms: i64,
    ) -> Option<CapBlock> {
        self.tracker
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .evaluate_block(cfg, provider, account_id, is_unsubscribed, now_ms)
    }
}

#[cfg(test)]
mod tests {
    use super::super::kv_cache::DEFAULT_KV_REFRESH_INTERVAL_MS;
    use super::*;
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

        let obj =
            DailyCapConfig::parse_kv_value(Some(r#"{"OfficeAce":300,"loomy":0,"codearts":"120"}"#));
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

        // Requests started yesterday but settled after midnight must not consume today's quota.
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
        stats.record(make("r1", t_today, "oa-a", 200, None, false));
        stats.record(make("r2", t_today + 1000, "oa-a", 200, None, false));
        stats.record(make("r3", t_yesterday, "oa-a", 200, None, false));
        stats.record(make("r4", t_today + 2000, "oa-a", 200, Some("stream aborted"), false));
        stats.record(make("r5", t_today + 3000, "oa-a", 500, Some("upstream 500"), false));
        stats.record(make("r6", t_today + 4000, "oa-a", 200, None, true));

        let mut other = make("r7", t_today + 5000, "lm-1", 200, None, false);
        other.provider = Some("loomy".to_string());
        stats.record(other);

        let ctrl = DailyCapController::new(Some(db.clone()), t_today);
        assert!(!ctrl.current_config(t_today).is_active());

        db.with(|conn| {
            conn.execute(
                "INSERT INTO kv(key, value) VALUES (?1, '2')",
                rusqlite::params![LEGACY_KEY_DAILY_CAP],
            )
            .unwrap();
            let raw = json!({"someConfig": 1}).as_object().unwrap().clone();
            crate::server::config::sql::write_conn(conn, &raw).unwrap();
        });

        let t_check = t_today + DEFAULT_KV_REFRESH_INTERVAL_MS + 100;
        let oa_a = json!({"id": "oa-a", "provider": "officeace", "enabled": true});
        let oa_b = json!({"id": "oa-b", "provider": "officeace", "enabled": true});
        assert!(ctrl.is_account_capped(&oa_a, t_check));
        assert!(!ctrl.is_account_capped(&oa_b, t_check));
        assert!(schema::is_reserved(KEY_DAILY_CAP));
        assert!(schema::is_reserved(LEGACY_KEY_DAILY_CAP));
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

        let unsub_only = DailyCapConfig::parse_kv_value(Some(
            r#"{"officeace": {"unsubscribed": 50, "unsubscribedMaxDailyTokens": 500000}}"#,
        ));
        assert!(unsub_only.has_provider_cap("officeace"));
        assert!(unsub_only.uses_unsubscribed_cohort("officeace"));
        assert_eq!(unsub_only.effective_caps("officeace", false), (0, 0));
        assert_eq!(unsub_only.effective_caps("officeace", true), (50, 500_000));

        let before_midnight = bj_ms(2026, 12, 1, 23, 59, 0, 0);
        let at_midnight = bj_ms(2026, 12, 2, 0, 0, 0, 0);
        let mut t = DailyCapTracker::new(before_midnight);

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

        assert!(!t.is_capped_with_cohort(&cfg, "officeace", "oa-unsub", true, at_midnight));
        assert!(!t.is_capped_with_cohort(&cfg, "officeace", "oa-tok", false, at_midnight));
        assert_eq!(t.tokens_of("officeace", "oa-tok", at_midnight), 0);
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
            .expect("first log must be emitted");
        assert!(first.contains("折叠同类提示 0 次"));
        assert!(tracker
            .maybe_format_block_log("oa-1", "officeace", block, now - 50)
            .is_none());
        assert!(tracker
            .maybe_format_block_log("oa-1", "officeace", block, now + 500)
            .is_none());
        let after = tracker
            .maybe_format_block_log("oa-1", "officeace", block, now + LOG_THROTTLE_MS)
            .expect("after throttle window must emit log with suppressed count");
        assert!(after.contains("折叠同类提示 2 次"), "{after}");
    }

    #[test]
    fn wave2_effective_token_accounting_excludes_cache_reads_in_live_and_db_seed() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("u1-eff.db")).unwrap();
        let now = logging::now_ms();
        let kv_val = r#"{"officeace":{"softDrain":true,"unsubscribedMaxDailyEffectiveTokens":1600000,"unsubscribedHardMaxDailyEffectiveTokens":2500000}}"#;
        db.with(|conn| {
            conn.execute(
                "INSERT INTO kv(key, value) VALUES (?1, ?2)",
                rusqlite::params![KEY_DAILY_CAP, kv_val],
            )
            .unwrap();
        });
        let ctrl = DailyCapController::new(Some(db.clone()), now);
        let stats = RequestStats::with_db(Some(db.clone()), Retention::default);

        let record_and_notify = |id: &str, prompt: i64, cache_read: i64, comp: i64, total: i64| {
            let mut e = NewRequestEntry::new("glm-5.3", 200);
            e.id = id.to_string();
            e.ts = Some(now);
            e.provider = Some("officeace".to_string());
            e.account_id = "oa-cache-local".to_string();
            e.prompt_tokens = prompt;
            e.cache_read_tokens = cache_read;
            e.completion_tokens = comp;
            e.total_tokens = total;
            stats.record(e);
            let effective = prompt.saturating_sub(cache_read).max(0) + comp.max(0);
            ctrl.note_settled_usage_with_effective(
                "officeace",
                "oa-cache-local",
                now,
                total as u64,
                effective as u64,
                now,
            );
        };

        record_and_notify("eff-live-1", 10_000_000, 9_000_000, 100_000, 10_100_000);
        let cfg = ctrl.current_config(now);
        let usage = ctrl.tracker_usage_for_test("officeace", "oa-cache-local", now);
        assert_eq!(usage.tokens, 10_100_000);
        assert_eq!(usage.effective_tokens, 1_100_000);
        assert!(ctrl
            .evaluate_block_for_test(&cfg, "officeace", "oa-cache-local", true, now)
            .is_none());

        record_and_notify("eff-live-2", 500_000, 0, 100_000, 600_000);
        let blk = ctrl
            .evaluate_block_for_test(&cfg, "officeace", "oa-cache-local", true, now)
            .expect("1.7M effective must hit 1.6M soft cap");
        assert!(!blk.is_hard);
        assert!(blk.hit_effective_tokens);

        // Reset in-memory tracker and verify SQLite re-seed restores exact effective_tokens (1.7M).
        ctrl.reset_tracker_for_test(now);
        ctrl.ensure_seeded_for_providers(&cfg, std::iter::once("officeace"), now);
        assert_eq!(
            ctrl.tracker_usage_for_test("officeace", "oa-cache-local", now)
                .effective_tokens,
            1_700_000
        );
        let blk2 = ctrl
            .evaluate_block_for_test(&cfg, "officeace", "oa-cache-local", true, now)
            .expect("DB re-seed must preserve 1.7M effective tokens");
        assert!(!blk2.is_hard);

        record_and_notify("eff-live-3", 800_000, 0, 100_000, 900_000);
        let blk3 = ctrl
            .evaluate_block_for_test(&cfg, "officeace", "oa-cache-local", true, now)
            .expect("2.6M effective must hit 2.5M hard cap");
        assert!(blk3.is_hard);
    }
}
