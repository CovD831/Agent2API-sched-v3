//! Rule-based multi-channel routing controller (Sub2API-style Route Registry + Tier/Weight).
//!
//! - Matches requested models with deterministic specificity:
//!   `Exact` > `Prefix` > `Glob` (`*` / `?`) > `Default`, breaking ties by longer literal
//!   pattern length, lower rule `priority`, and declaration order.
//! - Each rule defines ordered channel targets `{ provider, priority, weight, enabled, upstreamModel?, ignoreLowCache? }`.
//! - Stored in SQLite `kv` under reserved key `channelRouting` with 5s TTL hot reload
//!   (`KvHotConfig`), instant invalidation on API writes, and zero overhead when disabled/empty.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::kv_cache::KvHotConfig;
use crate::server::db::Db;

/// Reserved SQLite `kv` key for channel routing configuration.
pub const KEY_CHANNEL_ROUTING: &str = "channelRouting";
const NO_LEGACY_KEYS: &[&str] = &[];

pub const MAX_CHANNEL_RULES: usize = 256;
pub const MAX_CHANNELS_PER_RULE: usize = 64;
pub const MAX_CHANNEL_WEIGHT: u32 = 10_000;

fn default_true() -> bool {
    true
}

fn default_weight() -> u32 {
    100
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MatchType {
    Exact,
    Prefix,
    Glob,
    Default,
}

impl MatchType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Exact => "exact",
            Self::Prefix => "prefix",
            Self::Glob => "glob",
            Self::Default => "default",
        }
    }

    fn specificity_rank(self) -> u8 {
        match self {
            Self::Exact => 3,
            Self::Prefix => 2,
            Self::Glob => 1,
            Self::Default => 0,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelTarget {
    pub provider: String,
    #[serde(default)]
    pub priority: i32,
    #[serde(default = "default_weight")]
    pub weight: u32,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ignore_low_cache: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelRule {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub match_type: Option<MatchType>,
    #[serde(default)]
    pub pattern: String,
    #[serde(default)]
    pub priority: i32,
    #[serde(default)]
    pub ignore_low_cache: bool,
    #[serde(default)]
    pub channels: Vec<ChannelTarget>,
}

impl ChannelRule {
    pub fn effective_match_type(&self) -> MatchType {
        if let Some(mt) = self.match_type {
            return mt;
        }
        let pat = self.pattern.trim();
        if pat.is_empty() || pat == "*" || pat.eq_ignore_ascii_case("default") {
            MatchType::Default
        } else if pat.contains('*') || pat.contains('?') {
            MatchType::Glob
        } else {
            MatchType::Exact
        }
    }

    fn matches_model(&self, model_lower: &str) -> bool {
        if !self.enabled {
            return false;
        }
        let pat = self.pattern.trim().to_ascii_lowercase();
        match self.effective_match_type() {
            MatchType::Default => true,
            MatchType::Exact => !pat.is_empty() && model_lower == pat,
            MatchType::Prefix => !pat.is_empty() && model_lower.starts_with(&pat),
            MatchType::Glob => !pat.is_empty() && glob_match_lower(&pat, model_lower),
        }
    }

    fn literal_len(&self) -> usize {
        let pat = self.pattern.trim();
        match self.effective_match_type() {
            MatchType::Default => 0,
            MatchType::Exact | MatchType::Prefix => pat.len(),
            MatchType::Glob => pat.chars().filter(|&c| c != '*' && c != '?').count(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelRoutingConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub rules: Vec<ChannelRule>,
}

impl Default for ChannelRoutingConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            rules: Vec::new(),
        }
    }
}

/// Resolved enabled channel target after matching a model against [`ChannelRoutingConfig`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedChannelTarget {
    pub provider: String,
    pub priority: i32,
    pub weight: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream_model: Option<String>,
    pub ignore_low_cache: bool,
}

/// Immutable per-request match result captured once at request admission.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MatchedChannelRule {
    pub rule_id: String,
    pub rule_name: String,
    pub match_type: MatchType,
    pub pattern: String,
    pub channels: Vec<ResolvedChannelTarget>,
}

impl MatchedChannelRule {
    pub fn channel_for(&self, provider: &str) -> Option<&ResolvedChannelTarget> {
        self.channels
            .iter()
            .find(|c| c.provider.eq_ignore_ascii_case(provider))
    }

    pub fn upstream_model_for(&self, provider: &str) -> Option<&str> {
        self.channel_for(provider)
            .and_then(|c| c.upstream_model.as_deref())
    }

    pub fn upstream_models_map(&self) -> HashMap<String, String> {
        self.channels
            .iter()
            .filter_map(|c| {
                c.upstream_model
                    .as_ref()
                    .map(|m| (c.provider.clone(), m.clone()))
            })
            .collect()
    }

    pub fn has_explicit_upstream_override(&self) -> bool {
        self.channels.iter().any(|c| c.upstream_model.is_some())
    }
}

impl ChannelRoutingConfig {
    pub fn is_active(&self) -> bool {
        self.enabled && self.rules.iter().any(|r| r.enabled && r.channels.iter().any(|c| c.enabled))
    }

    /// Lenient parser for SQLite `kv` hot-reload (never panics; ignores malformed rows safely).
    pub fn parse_kv_value(raw: Option<&str>) -> Self {
        let Some(text) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Self::default();
        };
        let Ok(mut parsed) = serde_json::from_str::<ChannelRoutingConfig>(text) else {
            return Self::default();
        };
        normalize_lenient(&mut parsed);
        parsed
    }

    pub(crate) fn parse_from_kv(raw: Option<&str>, _from_legacy: bool) -> Self {
        Self::parse_kv_value(raw)
    }

    /// Resolves the highest-specificity matching rule for `model`.
    pub fn match_model(&self, model: &str) -> Option<MatchedChannelRule> {
        if !self.enabled {
            return None;
        }
        let model_lower = model.trim().to_ascii_lowercase();
        if model_lower.is_empty() {
            return None;
        }
        let mut best: Option<(usize, &ChannelRule)> = None;
        for (idx, rule) in self.rules.iter().enumerate() {
            if !rule.matches_model(&model_lower) {
                continue;
            }
            if !rule.channels.iter().any(|c| c.enabled && !c.provider.is_empty()) {
                continue;
            }
            let replace = match best {
                None => true,
                Some((best_idx, best_rule)) => compare_rule_precedence(
                    (idx, rule),
                    (best_idx, best_rule),
                ) == std::cmp::Ordering::Less,
            };
            if replace {
                best = Some((idx, rule));
            }
        }
        let (_, rule) = best?;
        let mut indexed: Vec<(usize, ResolvedChannelTarget)> = rule
            .channels
            .iter()
            .enumerate()
            .filter(|(_, ch)| ch.enabled && !ch.provider.is_empty())
            .map(|(i, ch)| {
                (
                    i,
                    ResolvedChannelTarget {
                        provider: ch.provider.clone(),
                        priority: ch.priority,
                        weight: ch.weight.max(1).min(MAX_CHANNEL_WEIGHT),
                        upstream_model: ch.upstream_model.clone(),
                        ignore_low_cache: ch.ignore_low_cache.unwrap_or(rule.ignore_low_cache),
                    },
                )
            })
            .collect();
        indexed.sort_by(|a, b| a.1.priority.cmp(&b.1.priority).then_with(|| a.0.cmp(&b.0)));
        let channels: Vec<ResolvedChannelTarget> = indexed.into_iter().map(|(_, c)| c).collect();
        if channels.is_empty() {
            return None;
        }
        Some(MatchedChannelRule {
            rule_id: rule.id.clone(),
            rule_name: rule.name.clone(),
            match_type: rule.effective_match_type(),
            pattern: rule.pattern.clone(),
            channels,
        })
    }

    pub fn revision(&self) -> String {
        let bytes = serde_json::to_vec(self).unwrap_or_default();
        format!("{:x}", Sha256::digest(&bytes))
    }

    pub fn probe_json(&self) -> Value {
        let rules: Vec<Value> = self
            .rules
            .iter()
            .map(|r| {
                json!({
                    "id": r.id,
                    "name": r.name,
                    "enabled": r.enabled,
                    "matchType": r.effective_match_type().as_str(),
                    "pattern": r.pattern,
                    "priority": r.priority,
                    "ignoreLowCache": r.ignore_low_cache,
                    "channels": r.channels.iter().map(|c| json!({
                        "provider": c.provider,
                        "priority": c.priority,
                        "weight": c.weight,
                        "enabled": c.enabled,
                        "upstreamModel": c.upstream_model,
                        "ignoreLowCache": c.ignore_low_cache,
                    })).collect::<Vec<_>>(),
                })
            })
            .collect();
        json!({
            "enabled": self.enabled,
            "active": self.is_active(),
            "ruleCount": self.rules.len(),
            "revision": self.revision(),
            "rules": rules,
        })
    }
}

/// Strictly validates and normalizes a config submitted via the management API.
pub fn validate_for_save(mut cfg: ChannelRoutingConfig) -> Result<ChannelRoutingConfig, String> {
    if cfg.rules.len() > MAX_CHANNEL_RULES {
        return Err(format!("渠道路由规则数量不能超过 {MAX_CHANNEL_RULES} 条"));
    }
    let mut seen_ids = HashSet::new();
    for (idx, rule) in cfg.rules.iter_mut().enumerate() {
        rule.id = rule.id.trim().to_string();
        if rule.id.is_empty() {
            rule.id = format!("rule-{}", idx + 1);
        }
        if rule.id.len() > 128
            || !rule
                .id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        {
            return Err(format!(
                "规则标识「{}」无效：仅允许 ASCII 字母、数字与 -_.，最长 128 字符",
                rule.id
            ));
        }
        if !seen_ids.insert(rule.id.to_ascii_lowercase()) {
            return Err(format!("规则标识「{}」重复", rule.id));
        }
        rule.name = rule.name.trim().to_string();
        if rule.name.chars().count() > 128 || rule.name.chars().any(char::is_control) {
            return Err(format!("规则「{}」名称无效或超过 128 字符", rule.id));
        }
        rule.pattern = rule.pattern.trim().to_string();
        let mt = rule.effective_match_type();
        rule.match_type = Some(mt);
        if mt == MatchType::Default {
            if rule.pattern.is_empty() {
                rule.pattern = "*".to_string();
            }
        } else if rule.pattern.is_empty()
            || rule.pattern.chars().count() > 256
            || rule.pattern.chars().any(char::is_control)
        {
            return Err(format!("规则「{}」的 pattern 不能为空或包含控制字符", rule.id));
        }
        if rule.channels.len() > MAX_CHANNELS_PER_RULE {
            return Err(format!(
                "规则「{}」渠道数不能超过 {MAX_CHANNELS_PER_RULE} 个",
                rule.id
            ));
        }
        let mut seen_provs = HashSet::new();
        let mut enabled_channels = 0usize;
        for ch in &mut rule.channels {
            ch.provider = ch.provider.trim().to_ascii_lowercase();
            if ch.provider.is_empty()
                || ch.provider.len() > 256
                || ch.provider.chars().any(char::is_control)
            {
                return Err(format!("规则「{}」存在非法的 provider 标识", rule.id));
            }
            if !seen_provs.insert(ch.provider.clone()) {
                return Err(format!(
                    "规则「{}」内提供商「{}」重复",
                    rule.id, ch.provider
                ));
            }
            if ch.enabled {
                if ch.weight == 0 || ch.weight > MAX_CHANNEL_WEIGHT {
                    return Err(format!(
                        "规则「{}」的提供商「{}」权重必须在 1~{MAX_CHANNEL_WEIGHT} 之间",
                        rule.id, ch.provider
                    ));
                }
                enabled_channels += 1;
            } else if ch.weight > MAX_CHANNEL_WEIGHT {
                return Err(format!(
                    "规则「{}」的提供商「{}」权重不能超过 {MAX_CHANNEL_WEIGHT}",
                    rule.id, ch.provider
                ));
            }
            if let Some(ref mut um) = ch.upstream_model {
                *um = um.trim().to_string();
                if um.is_empty() {
                    ch.upstream_model = None;
                } else if um.chars().count() > 256 || um.chars().any(char::is_control) {
                    return Err(format!(
                        "规则「{}」的提供商「{}」upstreamModel 无效",
                        rule.id, ch.provider
                    ));
                }
            }
        }
        if rule.enabled && enabled_channels == 0 {
            return Err(format!(
                "启用中的规则「{}」至少需要 1 个启用的渠道",
                rule.id
            ));
        }
    }
    Ok(cfg)
}

fn normalize_lenient(cfg: &mut ChannelRoutingConfig) {
    if cfg.rules.len() > MAX_CHANNEL_RULES {
        cfg.rules.truncate(MAX_CHANNEL_RULES);
    }
    for (idx, rule) in cfg.rules.iter_mut().enumerate() {
        rule.id = rule.id.trim().to_string();
        if rule.id.is_empty() {
            rule.id = format!("rule-{}", idx + 1);
        }
        rule.name = rule.name.trim().to_string();
        rule.pattern = rule.pattern.trim().to_string();
        let mt = rule.effective_match_type();
        rule.match_type = Some(mt);
        if mt == MatchType::Default && rule.pattern.is_empty() {
            rule.pattern = "*".to_string();
        }
        if rule.channels.len() > MAX_CHANNELS_PER_RULE {
            rule.channels.truncate(MAX_CHANNELS_PER_RULE);
        }
        let mut seen = HashSet::new();
        rule.channels.retain_mut(|ch| {
            ch.provider = ch.provider.trim().to_ascii_lowercase();
            if ch.provider.is_empty() || !seen.insert(ch.provider.clone()) {
                return false;
            }
            ch.weight = ch.weight.clamp(1, MAX_CHANNEL_WEIGHT);
            if let Some(um) = ch.upstream_model.as_deref().map(str::trim) {
                ch.upstream_model = (!um.is_empty()).then(|| um.to_string());
            }
            true
        });
    }
}

/// Precedence comparison: `Less` means `a` beats `b`.
fn compare_rule_precedence(a: (usize, &ChannelRule), b: (usize, &ChannelRule)) -> std::cmp::Ordering {
    let a_spec = a.1.effective_match_type().specificity_rank();
    let b_spec = b.1.effective_match_type().specificity_rank();
    // Higher specificity wins first.
    b_spec
        .cmp(&a_spec)
        // Longer literal pattern wins next (e.g. `glm-5.3` over `glm-5`).
        .then_with(|| b.1.literal_len().cmp(&a.1.literal_len()))
        // Lower numeric priority wins next (0 before 10).
        .then_with(|| a.1.priority.cmp(&b.1.priority))
        // Earlier declaration order breaks remaining ties deterministically.
        .then_with(|| a.0.cmp(&b.0))
}

/// Iterative $O(N \cdot M)$ wildcard matcher supporting `*` and `?` on already-lowercased strings.
fn glob_match_lower(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti: usize = 0;

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_pi = Some(pi);
            pi += 1;
            star_ti = ti;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

/// Per-server KV hot-reloading controller for rule-based channel routing.
#[derive(Debug)]
pub struct ChannelRoutingController {
    hot: KvHotConfig<ChannelRoutingConfig>,
}

impl ChannelRoutingController {
    pub fn new(db: Option<Db>) -> Self {
        Self {
            hot: KvHotConfig::new(
                db,
                KEY_CHANNEL_ROUTING,
                NO_LEGACY_KEYS,
                ChannelRoutingConfig::parse_from_kv,
            ),
        }
    }

    pub fn current_config(&self, now_ms: i64) -> ChannelRoutingConfig {
        self.hot.get(now_ms)
    }

    pub fn match_model(&self, model: &str, now_ms: i64) -> Option<MatchedChannelRule> {
        let cfg = self.hot.get(now_ms);
        cfg.match_model(model)
    }

    /// Returns `true` when `model` matches an enabled `Exact` rule that defines at least one
    /// explicit `upstreamModel` override (allowing virtual model aliases past catalog 404 checks).
    pub fn has_explicit_alias_route(&self, model: &str, now_ms: i64) -> bool {
        let cfg = self.hot.get(now_ms);
        let Some(matched) = cfg.match_model(model) else {
            return false;
        };
        matched.match_type == MatchType::Exact && matched.has_explicit_upstream_override()
    }

    /// Persists a validated [`ChannelRoutingConfig`] to SQLite `kv` and immediately invalidates cache.
    pub fn save(&self, cfg: &ChannelRoutingConfig) -> Result<(), String> {
        let Some(db) = self.hot.db() else {
            return Err("数据库未就绪，无法保存渠道路由配置".to_string());
        };
        let serialized = serde_json::to_string(cfg).map_err(|e| format!("序列化失败: {e}"))?;
        let written = db.with_mut(|conn| {
            conn.execute(
                "INSERT INTO kv(key, value) VALUES(?1, ?2) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                rusqlite::params![KEY_CHANNEL_ROUTING, serialized],
            )
            .map_err(|e| format!("写入 kv.channelRouting 失败: {e}"))
        });
        match written {
            Some(Ok(_)) => {
                self.hot.invalidate();
                Ok(())
            }
            Some(Err(e)) => Err(e),
            None => Err("数据库写锁不可用，保存渠道路由配置失败".to_string()),
        }
    }

    pub fn invalidate(&self) {
        self.hot.invalidate();
    }

    pub fn probe_json(&self, now_ms: i64) -> Value {
        self.hot.get(now_ms).probe_json()
    }

    #[cfg(test)]
    pub fn set_test_override(&self, cfg: Option<ChannelRoutingConfig>) {
        self.hot.set_override(cfg);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn specificity_prefers_exact_over_prefix_over_glob_over_default() {
        let cfg = ChannelRoutingConfig::parse_kv_value(Some(
            r#"{
              "enabled": true,
              "rules": [
                {
                  "id": "fallback",
                  "matchType": "default",
                  "pattern": "*",
                  "channels": [{ "provider": "officeace", "priority": 0, "weight": 100 }]
                },
                {
                  "id": "glm-glob",
                  "matchType": "glob",
                  "pattern": "glm-*",
                  "channels": [{ "provider": "loomy", "priority": 0, "weight": 100 }]
                },
                {
                  "id": "glm-5-prefix",
                  "matchType": "prefix",
                  "pattern": "glm-5",
                  "channels": [
                    { "provider": "autoclaw", "priority": 0, "weight": 70 },
                    { "provider": "codearts", "priority": 0, "weight": 30 }
                  ]
                },
                {
                  "id": "glm-5.3-prefix",
                  "matchType": "prefix",
                  "pattern": "glm-5.3",
                  "channels": [
                    { "provider": "autoclaw", "priority": 0, "weight": 80 },
                    { "provider": "codearts", "priority": 0, "weight": 20 }
                  ]
                },
                {
                  "id": "glm-5.4-exact",
                  "matchType": "exact",
                  "pattern": "glm-5.4",
                  "channels": [
                    { "provider": "autoclaw", "priority": 0, "weight": 100 },
                    { "provider": "codearts", "priority": 1, "weight": 100, "upstreamModel": "glm-5.3" }
                  ]
                }
              ]
            }"#,
        ));

        let m54 = cfg.match_model("GLM-5.4").unwrap();
        assert_eq!(m54.rule_id, "glm-5.4-exact");
        assert_eq!(m54.upstream_model_for("codearts"), Some("glm-5.3"));
        assert_eq!(m54.upstream_model_for("autoclaw"), None);

        let m53f = cfg.match_model("glm-5.3-flash").unwrap();
        assert_eq!(m53f.rule_id, "glm-5.3-prefix");
        assert_eq!(m53f.channels.len(), 2);
        assert_eq!(m53f.channels[0].provider, "autoclaw");
        assert_eq!(m53f.channels[0].weight, 80);

        let m51 = cfg.match_model("glm-5.1").unwrap();
        assert_eq!(m51.rule_id, "glm-5-prefix");

        let m4 = cfg.match_model("glm-4-air").unwrap();
        assert_eq!(m4.rule_id, "glm-glob");

        let other = cfg.match_model("deepseek-v4.1-flash").unwrap();
        assert_eq!(other.rule_id, "fallback");
    }

    #[test]
    fn glob_matches_multiple_wildcards_and_single_char_qmark() {
        assert!(glob_match_lower("glm-5.*-flash", "glm-5.3-flash"));
        assert!(!glob_match_lower("glm-5.*-flash", "glm-5.3"));
        assert!(glob_match_lower("glm-?.3*", "glm-5.3-flash"));
        assert!(!glob_match_lower("glm-?.3*", "glm-15.3-flash"));
        assert!(glob_match_lower("*flash*", "glm-5.3-flash"));
    }

    #[test]
    fn validate_for_save_rejects_duplicate_providers_and_zero_weight() {
        let dup = serde_json::from_value::<ChannelRoutingConfig>(json!({
            "enabled": true,
            "rules": [{
                "id": "r1",
                "pattern": "glm-5.3",
                "channels": [
                    { "provider": "autoclaw", "priority": 0, "weight": 70 },
                    { "provider": "AutoClaw", "priority": 1, "weight": 30 }
                ]
            }]
        }))
        .unwrap();
        assert!(validate_for_save(dup).is_err());

        let zero_w = serde_json::from_value::<ChannelRoutingConfig>(json!({
            "enabled": true,
            "rules": [{
                "id": "r1",
                "pattern": "glm-5.3",
                "channels": [{ "provider": "autoclaw", "priority": 0, "weight": 0, "enabled": true }]
            }]
        }))
        .unwrap();
        assert!(validate_for_save(zero_w).is_err());

        let valid = serde_json::from_value::<ChannelRoutingConfig>(json!({
            "enabled": true,
            "rules": [{
                "id": "glm5",
                "pattern": "glm-5*",
                "channels": [
                    { "provider": "AutoClaw ", "priority": 0, "weight": 70 },
                    { "provider": "codearts", "priority": 0, "weight": 30 }
                ]
            }]
        }))
        .unwrap();
        let norm = validate_for_save(valid).unwrap();
        assert_eq!(norm.rules[0].match_type, Some(MatchType::Glob));
        assert_eq!(norm.rules[0].channels[0].provider, "autoclaw");
    }
}
