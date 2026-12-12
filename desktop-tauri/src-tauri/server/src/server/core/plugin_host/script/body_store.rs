use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use bytes::Bytes;
use regex::Regex;
use serde_json::{Map, Value};

const MAX_SCOPES: usize = 1024;
const MAX_PREPARED: usize = 2048;

struct InputEntry {
    body: Arc<Value>,
    prepared_ids: Arc<Mutex<Vec<String>>>,
}

struct Registry {
    inputs: HashMap<String, InputEntry>,
    prepared: HashMap<String, Bytes>,
}

fn registry() -> &'static Mutex<Registry> {
    static REGISTRY: OnceLock<Mutex<Registry>> = OnceLock::new();
    REGISTRY.get_or_init(|| {
        Mutex::new(Registry {
            inputs: HashMap::new(),
            prepared: HashMap::new(),
        })
    })
}

/// 请求作用域内的脚本请求体托管凭证；随响应头到达、取消、超时或异常自动释放。
pub struct BodyScope {
    input_ref: String,
    prepared_ids: Arc<Mutex<Vec<String>>>,
}

impl BodyScope {
    pub fn id(&self) -> &str {
        &self.input_ref
    }
}

impl Drop for BodyScope {
    fn drop(&mut self) {
        let prepared = self
            .prepared_ids
            .lock()
            .map(|mut ids| std::mem::take(&mut *ids))
            .unwrap_or_default();
        if let Ok(mut reg) = registry().lock() {
            reg.inputs.remove(&self.input_ref);
            for id in prepared {
                reg.prepared.remove(&id);
            }
        }
    }
}

pub fn register(body: &Value) -> Option<BodyScope> {
    let mut reg = registry().lock().ok()?;
    if reg.inputs.len() >= MAX_SCOPES {
        return None;
    }
    let id = crate::server::core::protocol::random_id("script-body");
    let prepared_ids = Arc::new(Mutex::new(Vec::new()));
    reg.inputs.insert(
        id.clone(),
        InputEntry {
            body: Arc::new(body.clone()),
            prepared_ids: prepared_ids.clone(),
        },
    );
    Some(BodyScope {
        input_ref: id,
        prepared_ids,
    })
}

pub fn find_input(id: &str) -> Option<Arc<Value>> {
    registry().lock().ok()?.inputs.get(id).map(|entry| entry.body.clone())
}

pub fn store_prepared(input_ref: &str, bytes: Bytes) -> Option<String> {
    let mut reg = registry().lock().ok()?;
    if reg.prepared.len() >= MAX_PREPARED {
        return None;
    }
    let prepared_ids = reg.inputs.get(input_ref)?.prepared_ids.clone();
    let prepared_id = crate::server::core::protocol::random_id("script-prepared");
    reg.prepared.insert(prepared_id.clone(), bytes);
    if let Ok(mut ids) = prepared_ids.lock() {
        ids.push(prepared_id.clone());
    } else {
        reg.prepared.remove(&prepared_id);
        return None;
    }
    Some(prepared_id)
}

pub fn find_prepared(id: &str) -> Option<Bytes> {
    registry().lock().ok()?.prepared.get(id).cloned()
}

pub fn clear() {
    if let Ok(mut reg) = registry().lock() {
        reg.inputs.clear();
        reg.prepared.clear();
    }
}

/// 传给脚本宿主 `conversation` 的最小元数据，替代把数 MB 原文直接塞进 stdin。
pub fn slim_body(body: &Value) -> Value {
    let mut out = Map::new();
    if let Some(obj) = body.as_object() {
        for key in ["model", "reasoning_effort"] {
            if let Some(val) = obj.get(key) {
                out.insert(key.to_string(), val.clone());
            }
        }
    }
    Value::Object(out)
}

fn text_parts(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(text)) => text.clone(),
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| item.get("text").and_then(Value::as_str).unwrap_or(""))
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

/// 在 Rust 侧预提取 `request.mjs::pluginHeaders` 所需的 `work_dir` / `work_git` 提示，
/// 避免脚本宿主仅为跑这两条正则而需要整份请求体。
pub fn extract_hints(body: &Value) -> Value {
    static WORK_RE: OnceLock<Regex> = OnceLock::new();
    static GIT_RE: OnceLock<Regex> = OnceLock::new();

    let mut sections = Vec::new();
    sections.push(text_parts(body.get("system")));
    sections.push(text_parts(body.get("instructions")));
    if let Some(messages) = body.get("messages").and_then(Value::as_array) {
        for message in messages {
            if matches!(
                message.get("role").and_then(Value::as_str),
                Some("system" | "developer")
            ) {
                sections.push(text_parts(message.get("content")));
            }
        }
    }
    let contents = sections.join("\n");

    let work_re = WORK_RE.get_or_init(|| {
        Regex::new(r"(?i)(?:Working directory|Current working directory|cwd|工作目录):\s*([^\r\n<]+)")
            .expect("valid work_dir regex")
    });
    let git_re = GIT_RE.get_or_init(|| {
        Regex::new(r"(?i)(?:Is a git repository|Is directory a git repo):\s*(true|false|yes|no)")
            .expect("valid work_git regex")
    });

    let mut out = Map::new();
    if let Some(work) = work_re
        .captures(&contents)
        .and_then(|caps| caps.get(1))
        .map(|m| m.as_str().trim())
        .filter(|s| !s.is_empty() && s.encode_utf16().count() <= 4096)
    {
        out.insert("work_dir".to_string(), Value::String(work.to_string()));
    }
    if let Some(git) = git_re
        .captures(&contents)
        .and_then(|caps| caps.get(1))
        .map(|m| m.as_str())
    {
        let yes = git.eq_ignore_ascii_case("true") || git.eq_ignore_ascii_case("yes");
        out.insert(
            "work_git".to_string(),
            Value::String(if yes { "yes" } else { "no" }.to_string()),
        );
    }
    Value::Object(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn scope_drop_cleans_input_and_prepared_bodies() {
        let body = json!({ "model": "MiniMax-M3.1-Flash", "messages": [{"role": "user", "content": "hi"}] });
        let scope = register(&body).expect("scope registered");
        let input_id = scope.id().to_string();
        assert_eq!(find_input(&input_id).as_deref(), Some(&body));

        let prepared_id =
            store_prepared(&input_id, Bytes::from_static(b"{\"ok\":true}")).expect("prepared stored");
        // Multiple reads succeed (e.g. in-plugin 401 retry before head arrives).
        assert_eq!(find_prepared(&prepared_id), Some(Bytes::from_static(b"{\"ok\":true}")));
        assert_eq!(find_prepared(&prepared_id), Some(Bytes::from_static(b"{\"ok\":true}")));

        drop(scope);
        assert!(find_input(&input_id).is_none());
        assert!(find_prepared(&prepared_id).is_none());
        assert!(store_prepared(&input_id, Bytes::from_static(b"{}")).is_none());
    }

    #[test]
    fn extract_hints_matches_plugin_headers_rules() {
        let body = json!({
            "model": "m",
            "reasoning_effort": "high",
            "system": [{ "type": "text", "text": "Working directory: /workspace/demo\nIs a git repository: true" }],
            "messages": [{ "role": "user", "content": "Working directory: /should/ignore" }]
        });
        assert_eq!(slim_body(&body), json!({ "model": "m", "reasoning_effort": "high" }));
        assert_eq!(
            extract_hints(&body),
            json!({ "work_dir": "/workspace/demo", "work_git": "yes" })
        );
    }
}
