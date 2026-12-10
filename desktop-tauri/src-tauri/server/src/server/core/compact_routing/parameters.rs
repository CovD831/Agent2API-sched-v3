//! 出站生成参数归一化：清除跨模型失效的思考档位，按上游目录声明收口超界思考档位，
//! 并按模型已声明/models.dev 已知的输出上限收口，同时移除上游会 400 拒绝的显式 `0` 值。

use std::borrow::Cow;
use serde_json::Value;

use crate::server::core::{custom_providers, model_meta, model_rules, providers, routing_groups};

const OUTPUT_TOKEN_KEYS: [&str; 3] = ["max_tokens", "max_completion_tokens", "max_output_tokens"];
const EFFORT_STRING_KEYS: [&str; 3] = ["reasoning_effort", "reasoningEffort", "effort"];
const CATALOG_LEVEL_KEYS: [&str; 5] = [
    "reasoningLevels",
    "reasoningEffortLevels",
    "reasoningEfforts",
    "reasoning_efforts",
    "efforts",
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReasoningClampOutcome {
    /// 变更前的首个原始档位（用于日志）。
    pub original: String,
    /// 收口后的生效档位（`None` 表示因目录不支持 `off`/`none`/`disabled` 而剔除）。
    pub clamped: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EffortAction<'a> {
    Keep,
    Replace(&'a str),
    Remove,
}

pub fn clear_source_reasoning(body: &mut Value) {
    let Some(object) = body.as_object_mut() else { return; };
    for key in ["reasoning_effort", "reasoningEffort", "effort", "reasoning", "thinking", "enable_thinking", "thinking_budget"] {
        object.remove(key);
    }
    // output_config 可能还承载结构化输出格式，只移除来源模型的档位。
    if let Some(output) = object.get_mut("output_config").and_then(Value::as_object_mut) {
        output.remove("effort");
        if output.is_empty() { object.remove("output_config"); }
    }
}

/// 仅返回由提供商目录明确声明的思考档位列表；models.dev 回退、未声明或关闭绑定时返回 `None`，
/// 避免拿外部通用数据库误裁某个渠道实际支持的档位。
pub(crate) fn declared_reasoning_levels(metadata: &Value) -> Option<Vec<String>> {
    if let Some(source) = metadata.get("reasoningSource").and_then(Value::as_str) {
        if matches!(source, "modelsdev" | "undeclared") {
            return None;
        }
    }
    if metadata.get("reasoningBindingSupported").and_then(Value::as_bool) == Some(false) {
        return None;
    }
    let raw = metadata
        .pointer("/reasoning/supportedEfforts")
        .and_then(Value::as_array)
        .or_else(|| {
            CATALOG_LEVEL_KEYS
                .iter()
                .find_map(|key| metadata.get(*key).and_then(Value::as_array))
        })?;
    let levels: Vec<String> = raw
        .iter()
        .filter_map(Value::as_str)
        .map(str::trim)
        .filter(|level| !level.is_empty())
        .map(str::to_string)
        .collect();
    (!levels.is_empty()).then_some(levels)
}

pub fn resolve_upstream_reasoning_levels(provider: &str, model: &str) -> Option<Vec<String>> {
    if custom_providers::is_custom_provider_id(provider)
        || providers::subscriptions::contains(provider)
    {
        return None;
    }
    let metadata = routing_groups::catalog_model(provider, model)?;
    declared_reasoning_levels(&metadata)
}

fn resolve_effort_action<'a>(raw: &str, allowed: &'a [String]) -> EffortAction<'a> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return EffortAction::Keep;
    }
    if let Some(matched) = allowed.iter().find(|level| level.eq_ignore_ascii_case(trimmed)) {
        return if matched.as_str() == raw {
            EffortAction::Keep
        } else {
            EffortAction::Replace(matched.as_str())
        };
    }
    if let Some(req_rank) = model_rules::reasoning_rank(trimmed) {
        let mut best_lower: Option<(usize, &str)> = None;
        let mut lowest: Option<(usize, &str)> = None;
        for candidate in allowed {
            let Some(rank) = model_rules::reasoning_rank(candidate) else {
                continue;
            };
            if rank <= req_rank && best_lower.is_none_or(|(best_rank, _)| rank > best_rank) {
                best_lower = Some((rank, candidate.as_str()));
            }
            if lowest.is_none_or(|(low_rank, _)| rank < low_rank) {
                lowest = Some((rank, candidate.as_str()));
            }
        }
        if let Some((_, chosen)) = best_lower.or(lowest) {
            return EffortAction::Replace(chosen);
        }
        return EffortAction::Keep;
    }
    if model_rules::reasoning_is_off(trimmed) || trimmed.eq_ignore_ascii_case("disabled") {
        return EffortAction::Remove;
    }
    EffortAction::Keep
}

fn any_effort_in_object(
    object: &serde_json::Map<String, Value>,
    predicate: &impl Fn(&str) -> bool,
) -> bool {
    for key in EFFORT_STRING_KEYS {
        if object.get(key).and_then(Value::as_str).is_some_and(predicate) {
            return true;
        }
    }
    match object.get("reasoning") {
        Some(Value::String(raw)) => predicate(raw),
        Some(Value::Object(inner)) => inner
            .get("effort")
            .and_then(Value::as_str)
            .is_some_and(predicate),
        _ => false,
    }
}

fn any_effort_value(body: &Value, predicate: impl Fn(&str) -> bool) -> bool {
    let Some(object) = body.as_object() else {
        return false;
    };
    if any_effort_in_object(object, &predicate) {
        return true;
    }
    if object
        .get("output_config")
        .and_then(Value::as_object)
        .and_then(|cfg| cfg.get("effort"))
        .and_then(Value::as_str)
        .is_some_and(&predicate)
    {
        return true;
    }
    object
        .get("extra_body")
        .and_then(Value::as_object)
        .is_some_and(|extra| any_effort_in_object(extra, &predicate))
}

fn record_outcome(
    first_original: &mut Option<String>,
    effective_clamped: &mut Option<String>,
    raw: &str,
    replacement: Option<&str>,
) {
    if first_original.is_none() {
        *first_original = Some(raw.trim().to_string());
    }
    if let Some(target) = replacement {
        if effective_clamped.is_none() {
            *effective_clamped = Some(target.to_string());
        }
    }
}

fn apply_effort_clamp_in_object(
    object: &mut serde_json::Map<String, Value>,
    allowed: &[String],
    first_original: &mut Option<String>,
    effective_clamped: &mut Option<String>,
) -> bool {
    let mut mutated = false;
    for key in EFFORT_STRING_KEYS {
        let action = match object.get(key).and_then(Value::as_str) {
            Some(raw) => match resolve_effort_action(raw, allowed) {
                EffortAction::Keep => None,
                EffortAction::Replace(target) => Some((raw.to_string(), Some(target.to_string()))),
                EffortAction::Remove => Some((raw.to_string(), None)),
            },
            None => None,
        };
        if let Some((raw, replacement)) = action {
            record_outcome(first_original, effective_clamped, &raw, replacement.as_deref());
            match replacement {
                Some(target) => {
                    object.insert(key.to_string(), Value::String(target));
                }
                None => {
                    object.remove(key);
                }
            }
            mutated = true;
        }
    }
    let reasoning_str_action = match object.get("reasoning") {
        Some(Value::String(raw)) => match resolve_effort_action(raw, allowed) {
            EffortAction::Keep => None,
            EffortAction::Replace(target) => Some((raw.to_string(), Some(target.to_string()))),
            EffortAction::Remove => Some((raw.to_string(), None)),
        },
        _ => None,
    };
    if let Some((raw, replacement)) = reasoning_str_action {
        record_outcome(first_original, effective_clamped, &raw, replacement.as_deref());
        match replacement {
            Some(target) => {
                object.insert("reasoning".to_string(), Value::String(target));
            }
            None => {
                object.remove("reasoning");
            }
        }
        mutated = true;
    } else if let Some(inner) = object.get_mut("reasoning").and_then(Value::as_object_mut) {
        let inner_action = match inner.get("effort").and_then(Value::as_str) {
            Some(raw) => match resolve_effort_action(raw, allowed) {
                EffortAction::Keep => None,
                EffortAction::Replace(target) => Some((raw.to_string(), Some(target.to_string()))),
                EffortAction::Remove => Some((raw.to_string(), None)),
            },
            None => None,
        };
        if let Some((raw, replacement)) = inner_action {
            record_outcome(first_original, effective_clamped, &raw, replacement.as_deref());
            let mut removed = false;
            match replacement {
                Some(target) => {
                    inner.insert("effort".to_string(), Value::String(target));
                }
                None => {
                    inner.remove("effort");
                    removed = true;
                }
            }
            if removed && inner.is_empty() {
                object.remove("reasoning");
            }
            mutated = true;
        }
    }
    mutated
}

fn clamp_reasoning_with_levels_mut(
    body: &mut Value,
    allowed: &[String],
) -> Option<ReasoningClampOutcome> {
    let object = body.as_object_mut()?;
    let mut first_original = None;
    let mut effective_clamped = None;
    let mut mutated =
        apply_effort_clamp_in_object(object, allowed, &mut first_original, &mut effective_clamped);
    if let Some(output_cfg) = object.get_mut("output_config").and_then(Value::as_object_mut) {
        let cfg_action = match output_cfg.get("effort").and_then(Value::as_str) {
            Some(raw) => match resolve_effort_action(raw, allowed) {
                EffortAction::Keep => None,
                EffortAction::Replace(target) => Some((raw.to_string(), Some(target.to_string()))),
                EffortAction::Remove => Some((raw.to_string(), None)),
            },
            None => None,
        };
        if let Some((raw, replacement)) = cfg_action {
            record_outcome(&mut first_original, &mut effective_clamped, &raw, replacement.as_deref());
            let mut removed = false;
            match replacement {
                Some(target) => {
                    output_cfg.insert("effort".to_string(), Value::String(target));
                }
                None => {
                    output_cfg.remove("effort");
                    removed = true;
                }
            }
            if removed && output_cfg.is_empty() {
                object.remove("output_config");
            }
            mutated = true;
        }
    }
    if let Some(extra) = object.get_mut("extra_body").and_then(Value::as_object_mut) {
        let extra_mutated = apply_effort_clamp_in_object(
            extra,
            allowed,
            &mut first_original,
            &mut effective_clamped,
        );
        if extra_mutated {
            mutated = true;
            if extra.is_empty() {
                object.remove("extra_body");
            }
        }
    }
    if !mutated {
        return None;
    }
    first_original.map(|original| ReasoningClampOutcome {
        original,
        clamped: effective_clamped,
    })
}

pub(crate) fn clamp_reasoning_with_levels(
    body: &mut Cow<'_, Value>,
    allowed: &[String],
) -> Option<ReasoningClampOutcome> {
    if allowed.is_empty()
        || !any_effort_value(body.as_ref(), |raw| {
            resolve_effort_action(raw, allowed) != EffortAction::Keep
        })
    {
        return None;
    }
    clamp_reasoning_with_levels_mut(body.to_mut(), allowed)
}

/// 按提供商上游目录声明的思考档位收口出站思考参数；无档位字段或档位已合法时保持零拷贝 `Cow::Borrowed`。
pub fn clamp_reasoning(
    body: &mut Cow<'_, Value>,
    provider: &str,
    model: &str,
) -> Option<ReasoningClampOutcome> {
    if !any_effort_value(body.as_ref(), |raw| !raw.trim().is_empty()) {
        return None;
    }
    let allowed = resolve_upstream_reasoning_levels(provider, model)?;
    clamp_reasoning_with_levels(body, &allowed)
}

pub fn clamp_reasoning_value(
    body: &mut Value,
    provider: &str,
    model: &str,
) -> Option<ReasoningClampOutcome> {
    if !any_effort_value(body, |raw| !raw.trim().is_empty()) {
        return None;
    }
    let allowed = resolve_upstream_reasoning_levels(provider, model)?;
    if !any_effort_value(body, |raw| resolve_effort_action(raw, &allowed) != EffortAction::Keep) {
        return None;
    }
    clamp_reasoning_with_levels_mut(body, &allowed)
}

pub fn resolve_max_output_tokens(provider: &str, model: &str) -> Option<u64> {
    routing_groups::catalog_model(provider, model)
        .and_then(|metadata| metadata.get("maxOutputTokens").and_then(Value::as_u64))
        .filter(|limit| *limit > 0)
        .or_else(|| {
            model_meta::snapshot::lookup(model)
                .and_then(|record| record.output)
                .filter(|limit| *limit > 0)
        })
}

fn needs_output_mutation(body: &Value, limit: Option<u64>) -> bool {
    OUTPUT_TOKEN_KEYS.iter().any(|key| {
        body.get(*key)
            .and_then(Value::as_u64)
            .is_some_and(|requested| {
                requested == 0 || limit.is_some_and(|max| requested > max)
            })
    })
}

fn apply_output_cap(body: &mut Value, limit: Option<u64>) {
    let Some(object) = body.as_object_mut() else {
        return;
    };
    for key in OUTPUT_TOKEN_KEYS {
        let Some(requested) = object.get(key).and_then(Value::as_u64) else {
            continue;
        };
        if requested == 0 {
            object.remove(key);
        } else if let Some(max) = limit {
            if requested > max {
                object.insert(key.to_string(), max.into());
            }
        }
    }
}

pub fn cap_output(body: &mut Cow<'_, Value>, provider: &str, model: &str) {
    let limit = resolve_max_output_tokens(provider, model);
    if !needs_output_mutation(body.as_ref(), limit) {
        return;
    }
    apply_output_cap(body.to_mut(), limit);
}

pub fn cap_output_value(body: &mut Value, provider: &str, model: &str) {
    let limit = resolve_max_output_tokens(provider, model);
    if !needs_output_mutation(body, limit) {
        return;
    }
    apply_output_cap(body, limit);
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn cap_output_clamps_via_model_meta_fallback_removes_zero_and_preserves_borrowed_when_valid() {
        // deepseek-v4.1-flash 在内嵌 modelsdev.json 里声明 output = 384000
        let raw_large = json!({
            "model": "deepseek-v4.1-flash",
            "max_completion_tokens": 500_000,
            "max_tokens": 0,
            "stream": true
        });
        let mut cow = Cow::Borrowed(&raw_large);
        cap_output(&mut cow, "officeace", "deepseek-v4.1-flash");
        assert!(matches!(cow, Cow::Owned(_)));
        assert_eq!(cow["max_completion_tokens"], json!(384_000));
        assert!(cow.get("max_tokens").is_none());

        // 合法范围内的请求保持零拷贝 Borrowed
        let raw_ok = json!({
            "model": "deepseek-v4.1-flash",
            "max_completion_tokens": 65_536,
        });
        let mut cow_ok = Cow::Borrowed(&raw_ok);
        cap_output(&mut cow_ok, "officeace", "deepseek-v4.1-flash");
        assert!(matches!(cow_ok, Cow::Borrowed(_)));

        // 原生 Value 路径同样裁剪并移除 0
        let mut native_val = json!({
            "model": "deepseek-v4.1-flash",
            "max_output_tokens": 999_999,
            "max_completion_tokens": 0,
        });
        cap_output_value(&mut native_val, "officeace", "deepseek-v4.1-flash");
        assert_eq!(native_val["max_output_tokens"], json!(384_000));
        assert!(native_val.get("max_completion_tokens").is_none());
    }

    #[test]
    fn declared_reasoning_levels_respects_upstream_source_and_ignores_modelsdev() {
        let loomy_raw = json!({
            "id": "deepseek-v4.1-flash-1017",
            "reasoningEffortLevels": ["low", "medium", "high"]
        });
        assert_eq!(
            declared_reasoning_levels(&loomy_raw),
            Some(vec!["low".to_string(), "medium".to_string(), "high".to_string()])
        );

        let mut loomy_norm = loomy_raw.clone();
        model_meta::apply(&mut loomy_norm);
        assert_eq!(
            declared_reasoning_levels(&loomy_norm),
            Some(vec!["low".to_string(), "medium".to_string(), "high".to_string()])
        );

        let mut modelsdev_only = json!({ "id": "glm-5.3-flash" });
        model_meta::apply(&mut modelsdev_only);
        assert_eq!(modelsdev_only["reasoningSource"], json!("modelsdev"));
        assert_eq!(declared_reasoning_levels(&modelsdev_only), None);

        let disabled_binding = json!({
            "id": "claude-haiku",
            "reasoningLevels": ["low", "high"],
            "reasoningBindingSupported": false,
            "reasoningSource": "upstream"
        });
        assert_eq!(declared_reasoning_levels(&disabled_binding), None);

        assert_eq!(resolve_upstream_reasoning_levels("custom-openai", "deepseek-v4.1-flash"), None);
        assert_eq!(resolve_upstream_reasoning_levels("codex_subscription", "gpt-5.4"), None);
    }

    #[test]
    fn clamp_reasoning_with_levels_clamps_out_of_range_and_preserves_zero_copy_when_valid() {
        let loomy_levels: Vec<String> = ["low", "medium", "high"]
            .into_iter()
            .map(str::to_string)
            .collect();

        // max -> high, xhigh -> high, minimal -> low, case normalization
        for (input, expected) in [
            ("max", "high"),
            ("xhigh", "high"),
            ("minimal", "low"),
            ("HIGH", "high"),
        ] {
            let raw = json!({ "model": "deepseek-v4.1-flash-1017", "reasoning_effort": input });
            let mut cow = Cow::Borrowed(&raw);
            let outcome = clamp_reasoning_with_levels(&mut cow, &loomy_levels);
            assert!(matches!(cow, Cow::Owned(_)));
            assert_eq!(cow["reasoning_effort"], json!(expected));
            assert_eq!(
                outcome,
                Some(ReasoningClampOutcome {
                    original: input.to_string(),
                    clamped: Some(expected.to_string()),
                })
            );
        }

        // Exact valid level stays zero-copy Borrowed
        let valid = json!({ "model": "deepseek-v4.1-flash-1017", "reasoning_effort": "high" });
        let mut cow_valid = Cow::Borrowed(&valid);
        assert_eq!(clamp_reasoning_with_levels(&mut cow_valid, &loomy_levels), None);
        assert!(matches!(cow_valid, Cow::Borrowed(_)));

        // Unknown custom literal stays untouched (Borrowed)
        let custom = json!({ "model": "deepseek-v4.1-flash-1017", "reasoning_effort": "ultra" });
        let mut cow_custom = Cow::Borrowed(&custom);
        assert_eq!(clamp_reasoning_with_levels(&mut cow_custom, &loomy_levels), None);
        assert!(matches!(cow_custom, Cow::Borrowed(_)));
    }

    #[test]
    fn clamp_reasoning_handles_nested_fields_and_undeclared_off_removal() {
        let loomy_levels: Vec<String> = ["low", "medium", "high"]
            .into_iter()
            .map(str::to_string)
            .collect();

        // Responses object + Anthropic output_config + extra_body + camelCase aliases
        let raw = json!({
            "model": "deepseek-v4.1-flash-1017",
            "reasoning": { "effort": "max", "summary": "auto" },
            "output_config": { "effort": "xhigh", "format": { "type": "json_object" } },
            "extra_body": { "reasoning_effort": "minimal", "keep": true },
            "thinking": { "type": "enabled", "budget_tokens": 2048 }
        });
        let mut cow = Cow::Borrowed(&raw);
        let outcome = clamp_reasoning_with_levels(&mut cow, &loomy_levels);
        assert_eq!(
            outcome,
            Some(ReasoningClampOutcome {
                original: "max".to_string(),
                clamped: Some("high".to_string()),
            })
        );
        assert_eq!(cow["reasoning"], json!({ "effort": "high", "summary": "auto" }));
        assert_eq!(
            cow["output_config"],
            json!({ "effort": "high", "format": { "type": "json_object" } })
        );
        assert_eq!(cow["extra_body"], json!({ "reasoning_effort": "low", "keep": true }));
        assert_eq!(cow["thinking"], json!({ "type": "enabled", "budget_tokens": 2048 }));

        // Undeclared off/none/disabled removed; empty wrapper objects pruned cleanly
        let off_body = json!({
            "model": "deepseek-v4.1-flash-1017",
            "reasoning_effort": "none",
            "reasoning": { "effort": "off" },
            "output_config": { "effort": "disabled" },
            "extra_body": { "reasoning_effort": "none" }
        });
        let mut cow_off = Cow::Borrowed(&off_body);
        let off_outcome = clamp_reasoning_with_levels(&mut cow_off, &loomy_levels);
        assert_eq!(
            off_outcome,
            Some(ReasoningClampOutcome {
                original: "none".to_string(),
                clamped: None,
            })
        );
        assert!(cow_off.get("reasoning_effort").is_none());
        assert!(cow_off.get("reasoning").is_none());
        assert!(cow_off.get("output_config").is_none());
        assert!(cow_off.get("extra_body").is_none());

        // When catalog explicitly lists "none", keep "none" untouched (Borrowed)
        let with_none: Vec<String> = ["none", "low", "high"]
            .into_iter()
            .map(str::to_string)
            .collect();
        let allow_none = json!({ "model": "deepseek-v4.1-flash", "reasoning_effort": "none" });
        let mut cow_none = Cow::Borrowed(&allow_none);
        assert_eq!(clamp_reasoning_with_levels(&mut cow_none, &with_none), None);
        assert!(matches!(cow_none, Cow::Borrowed(_)));
    }
}
