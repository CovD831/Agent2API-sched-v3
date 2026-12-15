//! 确定性输入内容审核拒答（如华为 ModelArts.81011）的精确请求体哈希短时负缓存。
//!
//! ── 设计动机与零误伤契约 ───────────────────────────────────────
//! 中转站大客户单 Key 下复用大量下游终端用户：
//! - 不能按 Token/Key 限流（会连坐同一 Key 下正常付费下游）；
//! - 不能按 `session_id` 拉黑（线上实测 14.7% 触发 81011 的会话在用户改词后同小时内恢复 200）。
//!
//! 本模块仅按 `(provider_id, wire_model, 规范化后的输入内容树)` 计算 SHA-256：
//! 1. 仅缓存上游在首包前返回的确定性输入审核拦截（`ModelArts.81011` / `Input text|image may contain sensitive information`）；
//! 2. 命中时直接跳过 WASM 实例化、代理出口与上游调用，毫秒级返回原始错误语义；
//! 3. 用户只要改动任意一个字（或管理员新增清洗规则改变了发送体，或切换了提供商/模型），哈希立即变化，零误杀；
//! 4. 有界容量（16,384 条）+ 短 TTL（10 分钟）+ 2 MiB 哈希体积上限，内存 < 3 MiB、无 panic。

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::server::logging;

pub(crate) const DEFAULT_TTL_MS: i64 = 10 * 60 * 1_000;
pub(crate) const DEFAULT_MAX_ENTRIES: usize = 16_384;
pub(crate) const DEFAULT_FALLBACK_MAX_CONCURRENT: usize = 64;
const MAX_HASHABLE_BYTES: usize = 2 * 1024 * 1024;
const MAX_HASH_DEPTH: usize = 64;
const MAX_CACHED_MESSAGE_BYTES: usize = 1_024;
/// 救援近窗环容量与灰区守卫：样本≥30 且成功率<25% 时灰区 fail-open
/// 回正常路由（救援被打爆/熔断形态的代理判据，防灰区把救援压垮）。
const RESCUE_RING_CAP: usize = 256;
const PREROUTE_MIN_SAMPLES: usize = 30;
const PREROUTE_MIN_SUCCESS_RATE: f64 = 0.25;

/// 影响上游输入内容审核的全部文本/多模态内容字段（忽略 `stream`/`temperature`/`max_tokens` 等非内容参数）。
const CONTENT_FIELDS: [&str; 6] = [
    "messages",
    "system",
    "input",
    "prompt",
    "tools",
    "instructions",
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CachedBlock {
    pub status_code: i32,
    pub message: Arc<str>,
    pub upstream_code: Option<i64>,
}

struct CacheEntry {
    expires_at_ms: i64,
    block: CachedBlock,
}

struct ContentBlockCache {
    ttl_ms: i64,
    max_entries: usize,
    entries: Mutex<HashMap<[u8; 32], CacheEntry>>,
    active_providers: Mutex<HashMap<String, i64>>,
    hits: AtomicU64,
    inserts: AtomicU64,
    fallback_attempted: AtomicU64,
    fallback_succeeded: AtomicU64,
    fallback_failed: AtomicU64,
    fallback_skipped_busy: AtomicU64,
    // 灰区预路由（2026-12-15 三档）：与 81011 后救援分开计数对账。
    preroute_attempted: AtomicU64,
    preroute_succeeded: AtomicU64,
    preroute_failed: AtomicU64,
    preroute_skipped_busy: AtomicU64,
    preroute_skipped_degraded: AtomicU64,
    /// 救援近窗结果环（fallback+preroute 合并，成功率骤降守卫）。
    rescue_ring: Mutex<std::collections::VecDeque<bool>>,
}

impl ContentBlockCache {
    pub(crate) fn new(ttl_ms: i64, max_entries: usize) -> Self {
        Self {
            ttl_ms: ttl_ms.max(1_000),
            max_entries: max_entries.max(16),
            entries: Mutex::new(HashMap::new()),
            active_providers: Mutex::new(HashMap::new()),
            hits: AtomicU64::new(0),
            inserts: AtomicU64::new(0),
            fallback_attempted: AtomicU64::new(0),
            fallback_succeeded: AtomicU64::new(0),
            fallback_failed: AtomicU64::new(0),
            fallback_skipped_busy: AtomicU64::new(0),
            preroute_attempted: AtomicU64::new(0),
            preroute_succeeded: AtomicU64::new(0),
            preroute_failed: AtomicU64::new(0),
            preroute_skipped_busy: AtomicU64::new(0),
            preroute_skipped_degraded: AtomicU64::new(0),
            rescue_ring: Mutex::new(std::collections::VecDeque::new()),
        }
    }

    fn note_rescue_result(&self, succeeded: bool) {
        let mut ring = self.rescue_ring.lock().unwrap_or_else(|e| e.into_inner());
        if ring.len() >= RESCUE_RING_CAP {
            ring.pop_front();
        }
        ring.push_back(succeeded);
    }

    /// 救援近窗 (样本数, 成功率)；无样本成功率给 1.0（不拦）。
    fn rescue_recent(&self) -> (usize, f64) {
        let ring = self.rescue_ring.lock().unwrap_or_else(|e| e.into_inner());
        let n = ring.len();
        if n == 0 {
            return (0, 1.0);
        }
        let ok = ring.iter().filter(|&&v| v).count();
        (n, ok as f64 / n as f64)
    }

    pub(crate) fn has_active_provider(&self, provider_id: &str, now_ms: i64) -> bool {
        let providers = self
            .active_providers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        providers
            .get(provider_id)
            .is_some_and(|&max_exp| max_exp > now_ms)
    }

    pub(crate) fn lookup(&self, key: &[u8; 32], now_ms: i64) -> Option<CachedBlock> {
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let valid = map.get(key).is_some_and(|entry| entry.expires_at_ms > now_ms);
        if valid {
            if let Some(entry) = map.get(key) {
                self.hits.fetch_add(1, Ordering::Relaxed);
                return Some(entry.block.clone());
            }
        } else {
            map.remove(key);
        }
        None
    }

    pub(crate) fn insert(
        &self,
        provider_id: &str,
        key: [u8; 32],
        status_code: i32,
        message: &str,
        upstream_code: Option<i64>,
        now_ms: i64,
    ) {
        let trimmed = truncate_utf8(message, MAX_CACHED_MESSAGE_BYTES);
        let block = CachedBlock {
            status_code,
            message: Arc::from(trimmed),
            upstream_code,
        };
        let expires_at_ms = now_ms.saturating_add(self.ttl_ms);

        {
            let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            if map.len() >= self.max_entries && !map.contains_key(&key) {
                map.retain(|_, entry| entry.expires_at_ms > now_ms);
                if map.len() >= self.max_entries {
                    evict_oldest_half(&mut map);
                }
            }
            map.insert(key, CacheEntry { expires_at_ms, block });
        }
        {
            let mut providers = self
                .active_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let slot = providers.entry(provider_id.to_string()).or_insert(0);
            if expires_at_ms > *slot {
                *slot = expires_at_ms;
            }
        }
        self.inserts.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn snapshot_at(&self, now_ms: i64) -> Value {
        let active_entries = {
            let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            map.retain(|_, entry| entry.expires_at_ms > now_ms);
            map.len()
        };
        json!({
            "entries": active_entries,
            "hits": self.hits.load(Ordering::Relaxed),
            "inserts": self.inserts.load(Ordering::Relaxed),
            "maxEntries": self.max_entries,
            "ttlSeconds": self.ttl_ms / 1_000,
            "fallbackMaxConcurrent": fallback_max_concurrent(),
            "fallbackProviders": fallback_providers(),
            "fallbackAttempted": self.fallback_attempted.load(Ordering::Relaxed),
            "fallbackSucceeded": self.fallback_succeeded.load(Ordering::Relaxed),
            "fallbackFailed": self.fallback_failed.load(Ordering::Relaxed),
            "fallbackSkippedBusy": self.fallback_skipped_busy.load(Ordering::Relaxed),
            "prerouteAttempted": self.preroute_attempted.load(Ordering::Relaxed),
            "prerouteSucceeded": self.preroute_succeeded.load(Ordering::Relaxed),
            "prerouteFailed": self.preroute_failed.load(Ordering::Relaxed),
            "prerouteSkippedBusy": self.preroute_skipped_busy.load(Ordering::Relaxed),
            "prerouteSkippedDegraded": self.preroute_skipped_degraded.load(Ordering::Relaxed),
            "rescueRecentN": self.rescue_recent().0,
            "rescueRecentRate": self.rescue_recent().1,
        })
    }
}

/// 负缓存 TTL/容量启动读 env（2026-12-14 量数：TTL 600s→1h 增量命中
/// +1.8–3.4/min（流入 111/min 口径），6h 边际薄且逼容量不推荐；容量
/// 16384 保持，1h 峰值上界约 7.9k）。默认 600/16384 与旧硬编码一致；
/// 命中语义不变（合成 403 直送救援选择，非本地直拒）。
fn ttl_ms_from_env() -> i64 {
    std::env::var("AGENT2API_CONTENT_BLOCK_TTL_SECONDS")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .filter(|secs| *secs > 0)
        .map(|secs| secs.saturating_mul(1_000))
        .unwrap_or(DEFAULT_TTL_MS)
}

fn max_entries_from_env() -> usize {
    std::env::var("AGENT2API_CONTENT_BLOCK_MAX_ENTRIES")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|n| *n > 0)
        .unwrap_or(DEFAULT_MAX_ENTRIES)
}

fn shared() -> &'static ContentBlockCache {
    static CACHE: OnceLock<ContentBlockCache> = OnceLock::new();
    CACHE.get_or_init(|| ContentBlockCache::new(ttl_ms_from_env(), max_entries_from_env()))
}

fn fallback_max_concurrent() -> usize {
    static CAP: OnceLock<usize> = OnceLock::new();
    *CAP.get_or_init(|| {
        std::env::var("AGENT2API_CONTENT_FALLBACK_MAX_CONCURRENT")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(DEFAULT_FALLBACK_MAX_CONCURRENT)
    })
}

fn fallback_providers() -> &'static [String] {
    static ALLOW: OnceLock<Vec<String>> = OnceLock::new();
    ALLOW.get_or_init(|| {
        match std::env::var("AGENT2API_CONTENT_FALLBACK_PROVIDERS") {
            Ok(raw) => raw
                .split(',')
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
                .collect(),
            Err(_) => vec!["loomy".to_string()],
        }
    })
}

/// 仅匹配华为云 ModelArts 确定性输入内容审核拦截（用于触发负缓存 + 有界跨源无审兜底）。
pub(crate) fn is_modelarts_input_moderation(status_code: i32, message: &str) -> bool {
    matches!(status_code, 400 | 403)
        && (message.contains("ModelArts.81011")
            || message.contains("Input text may contain sensitive information")
            || message.contains("Input image may contain sensitive information"))
}

/// 可写入负缓存的确定性输入内容审核拦截（含华为 ModelArts.81011 及 Loomy 400 敏感内容拦截）。
/// 绝不缓存通用 400/403、406、或输出阶段拒答。
pub(crate) fn is_cacheable_input_moderation(status_code: i32, message: &str) -> bool {
    is_modelarts_input_moderation(status_code, message)
        || (status_code == 400 && message.contains("内容可能包含敏感信息"))
}

fn select_fallback_provider_with<'a, FActive, FLimit>(
    cache: &ContentBlockCache,
    preroute: bool,
    failed_provider: &str,
    candidates: &[&'a str],
    status_code: i32,
    message: &str,
    allowlist: &[String],
    max_concurrent: usize,
    mut active_fn: FActive,
    mut limit_fn: FLimit,
) -> Option<&'a str>
where
    FActive: FnMut(&str) -> usize,
    FLimit: FnMut(&str) -> Option<usize>,
{
    if max_concurrent == 0 || allowlist.is_empty() {
        return None;
    }
    if !is_modelarts_input_moderation(status_code, message) {
        return None;
    }
    let mut saw_busy = false;
    for &candidate in candidates {
        if candidate.eq_ignore_ascii_case(failed_provider) {
            continue;
        }
        if !allowlist.iter().any(|p| p.eq_ignore_ascii_case(candidate)) {
            continue;
        }
        let effective_cap = match limit_fn(candidate) {
            Some(limit) if limit > 0 => max_concurrent.min((limit.saturating_mul(2) / 3).max(1)),
            _ => max_concurrent,
        };
        if active_fn(candidate) < effective_cap {
            if preroute {
                cache.preroute_attempted.fetch_add(1, Ordering::Relaxed);
            } else {
                cache.fallback_attempted.fetch_add(1, Ordering::Relaxed);
            }
            return Some(candidate);
        }
        saw_busy = true;
    }
    if saw_busy {
        if preroute {
            cache.preroute_skipped_busy.fetch_add(1, Ordering::Relaxed);
        } else {
            cache.fallback_skipped_busy.fetch_add(1, Ordering::Relaxed);
        }
    }
    None
}

/// 当上游返回 ModelArts.81011 时，在候选链 `candidates` 中挑选一个处于允许列表且并发仍有安全余量的低成本无审兜底渠道（默认仅 `loomy`，并发上限 min(64, 2/3*provider_limit)）。
pub(crate) fn select_fallback_provider<'a>(
    failed_provider: &str,
    candidates: &[&'a str],
    status_code: i32,
    message: &str,
) -> Option<&'a str> {
    let configured = crate::server::config::runtime_capacity::current();
    let provider_limits = &configured.settings.provider_limits;
    select_fallback_provider_with(
        shared(),
        false,
        failed_provider,
        candidates,
        status_code,
        message,
        fallback_providers(),
        fallback_max_concurrent(),
        |prov| {
            crate::server::core::runtime_capacity::provider_active(
                crate::server::core::runtime_capacity::Class::Conversation,
                prov,
            )
        },
        |prov| provider_limits.get(prov).copied(),
    )
}

pub(crate) fn record_fallback_succeeded() {
    shared().fallback_succeeded.fetch_add(1, Ordering::Relaxed);
    shared().note_rescue_result(true);
}

pub(crate) fn record_fallback_failed() {
    shared().fallback_failed.fetch_add(1, Ordering::Relaxed);
    shared().note_rescue_result(false);
}

pub(crate) fn record_preroute_succeeded() {
    shared().preroute_succeeded.fetch_add(1, Ordering::Relaxed);
    shared().note_rescue_result(true);
}

pub(crate) fn record_preroute_failed() {
    shared().preroute_failed.fetch_add(1, Ordering::Relaxed);
    shared().note_rescue_result(false);
}

/// 灰区预路由救援选择（2026-12-15 三档）：复用负缓存直送语义
/// （allowlist 默认 loomy、并发上限 min(env cap, 2/3 provider_limit)），
/// 另加救援成功率守卫。任一守卫不过返回 None，调用方 fail-open
/// 回正常路由。候选链无救援腿同样 None。
pub(crate) fn select_preroute_provider<'a>(candidates: &[&'a str]) -> Option<&'a str> {
    let cache = shared();
    let (samples, rate) = cache.rescue_recent();
    if samples >= PREROUTE_MIN_SAMPLES && rate < PREROUTE_MIN_SUCCESS_RATE {
        cache.preroute_skipped_degraded.fetch_add(1, Ordering::Relaxed);
        return None;
    }
    let configured = crate::server::config::runtime_capacity::current();
    let provider_limits = &configured.settings.provider_limits;
    select_fallback_provider_with(
        cache,
        true,
        "",
        candidates,
        403,
        "ModelArts.81011",
        fallback_providers(),
        fallback_max_concurrent(),
        |prov| {
            crate::server::core::runtime_capacity::provider_active(
                crate::server::core::runtime_capacity::Class::Conversation,
                prov,
            )
        },
        |prov| provider_limits.get(prov).copied(),
    )
}

/// 计算 `(provider_id, wire_model, 规范化输入内容)` 的 SHA-256 键。
/// 无内容字段、超深度或内容超过 2 MiB 时返回 `None`（直接跳过负缓存，fail-open）。
pub(crate) fn compute_key(provider_id: &str, wire_model: &str, body: &Value) -> Option<[u8; 32]> {
    let obj = body.as_object()?;
    let mut hasher = Sha256::new();
    hash_str(&mut hasher, b"P", provider_id);
    hash_str(&mut hasher, b"M", wire_model);

    let mut remaining = MAX_HASHABLE_BYTES;
    let mut found_content = false;
    for field in CONTENT_FIELDS {
        if let Some(value) = obj.get(field) {
            if value.is_null() {
                continue;
            }
            found_content = true;
            hash_str(&mut hasher, b"K", field);
            if !hash_value(&mut hasher, value, &mut remaining, 0) {
                return None;
            }
        }
    }
    if !found_content {
        return None;
    }
    let digest = hasher.finalize();
    let mut key = [0u8; 32];
    key.copy_from_slice(&digest);
    Some(key)
}

pub(crate) fn has_active_provider(provider_id: &str, now_ms: i64) -> bool {
    shared().has_active_provider(provider_id, now_ms)
}

pub(crate) fn lookup(key: &[u8; 32], now_ms: i64) -> Option<CachedBlock> {
    shared().lookup(key, now_ms)
}

pub(crate) fn insert(
    provider_id: &str,
    key: [u8; 32],
    status_code: i32,
    message: &str,
    upstream_code: Option<i64>,
    now_ms: i64,
) {
    shared().insert(provider_id, key, status_code, message, upstream_code, now_ms);
}

pub(crate) fn snapshot() -> Value {
    shared().snapshot_at(logging::now_ms())
}

fn hash_str(hasher: &mut Sha256, tag: &[u8], text: &str) {
    hasher.update(tag);
    hasher.update((text.len() as u64).to_le_bytes());
    hasher.update(text.as_bytes());
}

fn hash_value(hasher: &mut Sha256, value: &Value, remaining: &mut usize, depth: usize) -> bool {
    if depth > MAX_HASH_DEPTH {
        return false;
    }
    match value {
        Value::Null => {
            hasher.update(b"N");
            true
        }
        Value::Bool(b) => {
            hasher.update(if *b { b"T" } else { b"F" });
            true
        }
        Value::Number(n) => {
            let s = n.to_string();
            if s.len() > *remaining {
                return false;
            }
            *remaining -= s.len();
            hash_str(hasher, b"D", &s);
            true
        }
        Value::String(s) => {
            if s.len() > *remaining {
                return false;
            }
            *remaining -= s.len();
            hash_str(hasher, b"S", s);
            true
        }
        Value::Array(items) => {
            hasher.update(b"A");
            hasher.update((items.len() as u64).to_le_bytes());
            for item in items {
                if !hash_value(hasher, item, remaining, depth + 1) {
                    return false;
                }
            }
            true
        }
        Value::Object(map) => {
            hasher.update(b"O");
            hasher.update((map.len() as u64).to_le_bytes());
            let mut keys: Vec<&str> = map.keys().map(String::as_str).collect();
            keys.sort_unstable();
            for key in keys {
                if key.len() > *remaining {
                    return false;
                }
                *remaining -= key.len();
                hash_str(hasher, b"k", key);
                if let Some(val) = map.get(key) {
                    if !hash_value(hasher, val, remaining, depth + 1) {
                        return false;
                    }
                }
            }
            true
        }
    }
}

fn evict_oldest_half(map: &mut HashMap<[u8; 32], CacheEntry>) {
    if map.is_empty() {
        return;
    }
    let mut expiries: Vec<i64> = map.values().map(|e| e.expires_at_ms).collect();
    let mid = expiries.len() / 2;
    let (_, median_ref, _) = expiries.select_nth_unstable(mid);
    let cutoff = *median_ref;
    let before = map.len();
    map.retain(|_, entry| entry.expires_at_ms > cutoff);
    if map.len() >= before {
        // 极端情况下所有条目过期时间戳完全相等，兜底清空防止溢出。
        map.clear();
    }
}

fn truncate_utf8(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compute_key_is_sensitive_to_content_provider_model_and_ignores_sampling_params() {
        let body_a = json!({
            "model": "deepseek-v4.1-flash",
            "stream": true,
            "temperature": 0.7,
            "max_tokens": 1024,
            "messages": [
                {"role": "system", "content": "sys"},
                {"role": "user", "content": "hello sensitive"}
            ]
        });
        let body_same_content_diff_params = json!({
            "model": "deepseek-v4.1-flash",
            "stream": false,
            "temperature": 1.2,
            "top_p": 0.9,
            "messages": [
                {"content": "sys", "role": "system"},
                {"content": "hello sensitive", "role": "user"}
            ]
        });
        let body_edited = json!({
            "model": "deepseek-v4.1-flash",
            "messages": [
                {"role": "system", "content": "sys"},
                {"role": "user", "content": "hello clean"}
            ]
        });

        let k1 = compute_key("officeace", "deepseek-v4.1-flash", &body_a).expect("key expected");
        let k2 = compute_key("officeace", "deepseek-v4.1-flash", &body_same_content_diff_params)
            .expect("key expected");
        let k_edited = compute_key("officeace", "deepseek-v4.1-flash", &body_edited)
            .expect("key expected");
        let k_other_provider = compute_key("codearts", "deepseek-v4.1-flash", &body_a)
            .expect("key expected");
        let k_other_model = compute_key("officeace", "kimi-k3", &body_a).expect("key expected");

        assert_eq!(k1, k2, "sampling param & key order differences must hash identically");
        assert_ne!(k1, k_edited, "editing even one word must invalidate cache key");
        assert_ne!(k1, k_other_provider, "different provider must never share negative cache");
        assert_ne!(k1, k_other_model, "different wire model must never share negative cache");
        assert!(compute_key("officeace", "deepseek-v4.1-flash", &json!({"stream": true})).is_none());
    }

    #[test]
    fn cache_ttl_eviction_and_predicate_work() {
        assert!(is_cacheable_input_moderation(
            403,
            r#"上游返回 403：{"error":{"code":"ModelArts.81011","message":"Input text may contain sensitive information."}}"#
        ));
        assert!(is_cacheable_input_moderation(
            403,
            r#"上游返回 403：{"error":{"code":"ModelArts.81011","message":"Input image may contain sensitive information."}}"#
        ));
        assert!(!is_cacheable_input_moderation(403, "当前使用人数较多，请稍后再试"));
        assert!(!is_cacheable_input_moderation(406, "AutoClaw 上游内容策略拒绝"));
        assert!(!is_cacheable_input_moderation(503, "ModelArts.81011"));

        let cache = ContentBlockCache::new(60_000, 16);
        let t0 = 1_797_140_000_000i64;
        let body = json!({"messages": [{"role": "user", "content": "bad"}]});
        let key = compute_key("officeace", "deepseek-v4.1-flash", &body).unwrap();

        assert!(!cache.has_active_provider("officeace", t0));
        assert!(cache.lookup(&key, t0).is_none());
        cache.insert("officeace", key, 403, "ModelArts.81011", Some(81011), t0);
        assert!(cache.has_active_provider("officeace", t0 + 1_000));
        assert!(!cache.has_active_provider("codearts", t0 + 1_000));

        let hit = cache.lookup(&key, t0 + 30_000).expect("must hit within TTL");
        assert_eq!(hit.status_code, 403);
        assert_eq!(hit.upstream_code, Some(81011));
        assert_eq!(hit.message.as_ref(), "ModelArts.81011");

        // Expired after TTL
        assert!(cache.lookup(&key, t0 + 60_001).is_none());
        assert!(!cache.has_active_provider("officeace", t0 + 60_001));

        // Bounded eviction drops oldest half when full
        for i in 0..20u64 {
            let b = json!({"messages": [{"role": "user", "content": format!("msg-{i}")}]});
            let k = compute_key("officeace", "deepseek-v4.1-flash", &b).unwrap();
            cache.insert("officeace", k, 403, "ModelArts.81011", Some(81011), t0 + (i as i64) * 100);
        }
        let snap = cache.snapshot_at(t0 + 2_500);
        assert!(snap["entries"].as_u64().unwrap() <= 16);
        assert_eq!(snap["hits"].as_u64().unwrap(), 1);
    }

    #[test]
    fn compute_key_skips_oversized_payloads() {
        let huge = "x".repeat(MAX_HASHABLE_BYTES + 10);
        let body = json!({"messages": [{"role": "user", "content": huge}]});
        assert!(compute_key("officeace", "deepseek-v4.1-flash", &body).is_none());
    }

    #[test]
    fn fallback_provider_enforces_allowlist_and_concurrency_headroom() {
        let cache = ContentBlockCache::new(60_000, 16);
        let allow = vec!["loomy".to_string()];
        let candidates = ["officeace", "codearts", "loomy"];
        let msg = r#"上游返回 403：{"error":{"code":"ModelArts.81011","message":"Input text may contain sensitive information."}}"#;

        // Idle loomy -> selected, skipping codearts (not in allowlist)
        let picked = select_fallback_provider_with(
            &cache, false, "officeace", &candidates, 403, msg, &allow, 64, |_| 10, |_| Some(120),
        );
        assert_eq!(picked, Some("loomy"));
        assert_eq!(cache.fallback_attempted.load(Ordering::Relaxed), 1);

        // Busy loomy (active=64 >= min(64, 80)) -> rejected cleanly and increments skipped_busy
        let busy = select_fallback_provider_with(
            &cache, false, "officeace", &candidates, 403, msg, &allow, 64, |_| 64, |_| Some(120),
        );
        assert_eq!(busy, None);
        assert_eq!(cache.fallback_skipped_busy.load(Ordering::Relaxed), 1);

        // Smaller provider_limit=30 -> 2/3 headroom cap=20 clamps max_concurrent=64
        let clamped = select_fallback_provider_with(
            &cache, false, "officeace", &candidates, 403, msg, &allow, 64, |_| 20, |_| Some(30),
        );
        assert_eq!(clamped, None);

        // Disabled via max_concurrent=0 -> never falls back
        let disabled = select_fallback_provider_with(
            &cache, false, "officeace", &candidates, 403, msg, &allow, 0, |_| 0, |_| Some(120),
        );
        assert_eq!(disabled, None);

        // Loomy's own 400 content error is cached but MUST NOT trigger another fallback
        assert!(is_cacheable_input_moderation(400, "上游返回 400: 内容可能包含敏感信息，无法处理"));
        assert!(!is_modelarts_input_moderation(400, "上游返回 400: 内容可能包含敏感信息，无法处理"));
        let no_bounce = select_fallback_provider_with(
            &cache, false, "loomy", &candidates, 400, "上游返回 400: 内容可能包含敏感信息，无法处理", &allow, 64, |_| 0, |_| Some(120),
        );
        assert_eq!(no_bounce, None);
    }

    #[test]
    fn preroute_selection_counts_separately_and_rescue_ring_guards() {
        let cache = ContentBlockCache::new(60_000, 16);
        let allow = vec!["loomy".to_string()];
        let candidates = ["officeace", "codearts", "loomy"];
        let picked = select_fallback_provider_with(
            &cache, true, "", &candidates, 403, "ModelArts.81011", &allow, 160, |_| 10,
            |_| Some(240),
        );
        assert_eq!(picked, Some("loomy"));
        assert_eq!(cache.preroute_attempted.load(Ordering::Relaxed), 1);
        assert_eq!(cache.fallback_attempted.load(Ordering::Relaxed), 0);
        // 救援近窗成功率守卫判据
        for _ in 0..40 {
            cache.note_rescue_result(false);
        }
        let (n, rate) = cache.rescue_recent();
        assert_eq!(n, 40);
        assert!(rate < PREROUTE_MIN_SUCCESS_RATE);
        for _ in 0..200 {
            cache.note_rescue_result(true);
        }
        let (n, rate) = cache.rescue_recent();
        assert_eq!(n, 240);
        assert!(rate > 0.8);
    }
}
