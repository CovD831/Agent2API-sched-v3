//! 出站生成参数归一化：清除跨模型失效的思考档位，并按模型已声明/models.dev 已知的输出上限收口，
//! 同时移除上游会 400 拒绝的显式 `0` 值。

use std::borrow::Cow;
use serde_json::Value;

use crate::server::core::{model_meta, routing_groups};

const OUTPUT_TOKEN_KEYS: [&str; 3] = ["max_tokens", "max_completion_tokens", "max_output_tokens"];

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
}
