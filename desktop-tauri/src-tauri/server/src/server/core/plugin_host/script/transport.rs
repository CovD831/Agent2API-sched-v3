mod lifecycle;
mod pending;
mod frozen;
pub(in crate::server::core::plugin_host) use lifecycle::{HttpDeadline, HttpHandle};

use std::sync::Arc;
use std::time::Duration;

use agent2api_provider_protocol as proto;
use base64::Engine;
use serde_json::{json, Value};

use crate::server::core::{egress, proxies::{ResolvedProxy, ProxyResolution, resolve_account_proxy}};
use lifecycle::Download;
use crate::server::core::plugin_host::wasm::conversation::WorkBuddyExecution;

fn error(message: impl Into<String>) -> proto::WireError {
    proto::WireError::with_code(message, proto::WireError::INTERNAL)
}

fn cancellation() -> proto::WireError {
    proto::WireError::with_code("脚本上游请求已取消", proto::WireError::ABORTED)
}

pub fn resolve_proxy(params: &Value) -> Result<Value, proto::WireError> {
    let proxy = match resolve_account_proxy(params.get("config")) {
        Some(ProxyResolution::Resolved(proxy)) => Some(proxy),
        Some(ProxyResolution::Failed(message)) => return Err(error(message)),
        None => None,
    };
    Ok(match proxy {
        Some(proxy) => crate::server::core::proxies::chain::wire_json(&proxy).map_err(error)?,
        None => Value::Null,
    })
}

pub(super) fn is_loopback(url: &url::Url) -> bool {
    match url.host() {
        Some(url::Host::Domain(host)) => host.trim_end_matches('.').eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(address)) => address.is_loopback(),
        Some(url::Host::Ipv6(address)) => address.is_loopback()
            || address.to_ipv4_mapped().is_some_and(|address| address.is_loopback()),
        None => false,
    }
}

pub(super) fn proxy_for(url: &url::Url, params: &Value) -> Result<Option<ResolvedProxy>, proto::WireError> {
    // 插件的本机浏览器控制与回调不能发往账号的远程代理。
    if is_loopback(url) { return Ok(None); }
    ResolvedProxy::from_json(params.get("proxy").unwrap_or(&Value::Null)).map_err(error)
}

pub async fn open(params: &Value) -> Result<Value, proto::WireError> {
    // 脚本 JSON 不是可信期限入口；不能悄悄忽略字段后声称已执行总期限。
    if params.get("timeout_ms").is_some() {
        return Err(proto::WireError::with_code("此入口不接受单请求总期限参数", "bad_params"));
    }
    let (result, handle) = open_with_client(params, None, None, false, true, HttpDeadline::default()).await?;
    handle.detach();
    Ok(result)
}

pub(in crate::server::core::plugin_host) enum RequestBody {
    Bytes(bytes::Bytes),
    Multipart(reqwest::multipart::Form),
}

pub(in crate::server::core::plugin_host) async fn open_body_with_policy(params: &Value, body: Option<RequestBody>,
    system_proxy_when_unset: bool, deadline: HttpDeadline) -> Result<(Value, HttpHandle), proto::WireError> {
    open_with_client(params, body, None, system_proxy_when_unset, false, deadline).await
}

// 客户端和期限都是宿主构造的类型化值，不能从插件 JSON 注入 DNS/代理/重定向/期限策略。
pub(in crate::server::core::plugin_host) async fn open_pinned(params: &Value, client: reqwest::Client,
    deadline: HttpDeadline) -> Result<(Value, HttpHandle), proto::WireError> {
    open_with_client(params, None, Some(client), false, false, deadline).await
}

pub(in crate::server::core::plugin_host) async fn open_pinned_body(params: &Value, body: Option<RequestBody>,
    client: reqwest::Client, deadline: HttpDeadline) -> Result<(Value, HttpHandle), proto::WireError> {
    open_with_client(params, body, Some(client), false, false, deadline).await
}

// 仅宿主可传整个冻结包装、原强执行占用和非Clone发送票；JSON不能替换它们。
// 本分支同步登记唯一worker后独立发送；外层只等结果，取消/trap不丢已execute的future。
pub(in crate::server::core::plugin_host) async fn open_frozen_once<F>(params: &Value, body: bytes::Bytes,
    owner: egress::managed::FrozenHttpClient, execution: Arc<WorkBuddyExecution>, deadline: HttpDeadline,
    headers_deadline: HttpDeadline, permit: F,
) -> Result<(Value, HttpHandle), proto::WireError>
where F: FnOnce(&reqwest::Request) -> Result<(), proto::WireError> + Send + 'static {
    frozen::open(params, body, owner, execution, deadline, headers_deadline, permit).await
}

async fn open_with_client(params: &Value, body: Option<RequestBody>, pinned: Option<reqwest::Client>,
    system_proxy_when_unset: bool, allow_body_ref: bool, deadline: HttpDeadline) -> Result<(Value, HttpHandle), proto::WireError> {
    deadline.run(open_inner(params, body, pinned, system_proxy_when_unset, allow_body_ref, deadline)).await
}

async fn open_inner(params: &Value, body: Option<RequestBody>, pinned: Option<reqwest::Client>,
    system_proxy_when_unset: bool, allow_body_ref: bool, deadline: HttpDeadline) -> Result<(Value, HttpHandle), proto::WireError> {
    deadline.check()?;
    let sensitive = pinned.is_some();
    let url = params["url"]
        .as_str()
        .ok_or_else(|| error("脚本请求缺少地址"))?;
    let url = url::Url::parse(url).map_err(|_| error("脚本请求地址无效"))?;
    if !matches!(url.scheme(), "https" | "http")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(error("脚本请求只允许不含账号信息的 HTTP 地址"));
    }
    let client = match pinned {
        Some(client) => client,
        None => {
            let proxy = proxy_for(&url, params)?;
            egress::resolved_client(proxy.as_ref(), system_proxy_when_unset && !is_loopback(&url), "", &[]).map_err(error)?
        }
    };
    deadline.check()?;
    let method = reqwest::Method::from_bytes(params["method"].as_str().unwrap_or("GET").as_bytes())
        .map_err(|_| error("脚本请求方法无效"))?;
    let mut request = client.request(method, url.clone());
    let multipart = matches!(body, Some(RequestBody::Multipart(_)));
    let mut sent_headers = Vec::new();
    if let Some(headers) = params["headers"].as_object() {
        if headers.len() > 128 {
            return Err(error("脚本请求头过多"));
        }
        for (key, value) in headers {
            if multipart && key.eq_ignore_ascii_case("content-type") { continue; }
            if matches!(
                key.to_ascii_lowercase().as_str(),
                "host"
                    | "connection"
                    | "content-length"
                    | "transfer-encoding"
                    | "proxy-authorization"
            ) {
                continue;
            }
            if let Some(value) = value.as_str() {
                request = request.header(key, value);
                sent_headers.push((key.clone(), value.to_string()));
            }
        }
    }
    let capture = params["trace"].as_str().and_then(super::trace::find);
    let mut sent_body = Value::Null;
    if let Some(body) = body {
        request = match body {
            // 资源承载的正文在调试开启时同样留痕；未开启不解析，避免额外复制。
            RequestBody::Bytes(bytes) => {
                if capture.is_some() {
                    sent_body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
                }
                request.body(bytes)
            }
            RequestBody::Multipart(form) => request.multipart(form),
        };
    } else if allow_body_ref && params["body_ref"].as_str().is_some() {
        let body_ref = params["body_ref"].as_str().unwrap_or("");
        let bytes = super::body_store::find_prepared(body_ref)
            .ok_or_else(|| proto::WireError::with_code("脚本请求体引用无效或已过期", "bad_params"))?;
        deadline.check()?;
        if capture.is_some() {
            sent_body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        }
        request = request.body(bytes);
    } else if let Some(body) = params["body"].as_str() {
        if body.len() > 120 * 1024 * 1024 {
            return Err(error("脚本请求体过大"));
        }
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(body)
            .map_err(|_| error("脚本请求体编码无效"))?;
        deadline.check()?;
        if capture.is_some() {
            sent_body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        }
        request = request.body(bytes);
    }
    deadline.check()?;
    if let Some(capture) = &capture {
        capture.reset_request(
            url.as_str(),
            params["provider"].as_str().unwrap_or(""),
            &sent_headers,
            &sent_body,
        );
    }
    let handle = lifecycle::register(params, deadline, capture.clone(), sensitive, system_proxy_when_unset)?;
    let download = &handle.download;
    let mut guard = download.wait(download.response.lock()).await?;
    let timeout = crate::server::config::timeout_settings()
        .headers_ms()
        .clamp(1000, 600_000);
    let response = download.wait(tokio::time::timeout(Duration::from_millis(timeout), request.send())).await?
        .map_err(|_| {
            if let Some(trace) = &download.usage_trace {
                trace.failed(crate::server::core::usage_query::network::FailureKind::RequestTimeout,
                    "连接或等待响应头超时");
            }
            proto::WireError::with_code("脚本上游连接等待超时", "timeout")
        })?
        .map_err(|failure| {
            if let (Some(trace), Some(kind)) = (&download.usage_trace,
                crate::server::core::usage_query::network::classify(&failure, false)) {
                trace.failed(kind, &egress::describe_error_detail(&failure));
            }
            if sensitive { error("受控账号服务器连接失败") } else { error(egress::describe_error_detail(&failure)) }
        })?;
    if let Some(trace) = &download.usage_trace { trace.response(response.status().as_u16()); }
    if let Some(capture) = &capture {
        capture.attach_response(response.status().as_u16(), response.headers());
    }
    let headers: serde_json::Map<String, Value> = response
        .headers()
        .iter()
        .filter_map(|(name, value)| {
            value
                .to_str()
                .ok()
                .map(|value| (name.as_str().to_string(), Value::String(value.to_string())))
        })
        .collect();
    // 按原始条目保留同名头；Set-Cookie 不能合并或按逗号拆分。
    let headers_raw: Vec<(String, String)> = response.headers().iter().filter_map(|(name, value)| {
        value.to_str().ok().map(|value| (name.as_str().to_string(), value.to_string()))
    }).collect();
    let result = json!({ "id": handle.id(), "status": response.status().as_u16(), "headers": headers,
        "headers_raw": headers_raw, "url": response.url().as_str() });
    download.check()?;
    *guard = Some(response);
    download.check()?;
    drop(guard);
    Ok((result, handle))
}

pub async fn read(params: &Value) -> Result<Value, proto::WireError> {
    let id = params["id"].as_str().ok_or_else(|| error("缺少脚本网络会话"))?;
    let download = lifecycle::find(id)?;
    if download.holds_frozen() { return Err(error("封闭HTTP响应只允许原Context持有的具体对象读取")); }
    read_download(id, &download).await
}

async fn read_download(id: &str, download: &Arc<Download>) -> Result<Value, proto::WireError> {
    let result = read_inner(download).await;
    let done = result.as_ref().is_ok_and(|value| value["done"] == true);
    let result = if done { result } else { match download.check() { Ok(()) => result, Err(error) => Err(error) } };
    if result.is_err() || done {
        // 包括拿锁、pending、取消等早退错误，不能只删 Context 归属而留下全局下载。
        lifecycle::close_matching(id, download);
    }
    result
}

async fn read_inner(download: &Download) -> Result<Value, proto::WireError> {
    download.check()?;
    *download.wait(download.touched.lock()).await? = std::time::Instant::now();
    download.check()?;
    let mut guard = download.wait(download.response.lock()).await?;
    download.check()?;
    let cached = {
        let mut pending = download.wait(download.pending.lock()).await?;
        download.check()?;
        let encoded = pending.read_encoded(download.chunk_limit)?;
        download.check()?;
        encoded
    };
    download.check()?;
    if let Some(data) = cached {
        let result = json!({ "data": data, "done": false });
        download.check()?;
        return Ok(result);
    }
    let response = guard.as_mut().ok_or_else(|| error("脚本上游响应头尚未就绪"))?;
    let wait = crate::server::config::timeout_settings().stream_idle_ms().clamp(1000, 1_800_000);
    let result = download.wait(tokio::time::timeout(Duration::from_millis(wait), response.chunk())).await?;
    match result {
        Ok(Ok(Some(bytes))) => {
            if let Some(capture) = download.capture().await? { capture.push(&bytes); }
            download.check()?;
            if download.chunk_limit != usize::MAX && bytes.len() > pending::MAX_BYTES {
                return Err(error("上游单次网络分片过大"));
            }
            let size = bytes.len().min(download.chunk_limit);
            if size < bytes.len() {
                let mut pending = download.wait(download.pending.lock()).await?;
                download.check()?;
                pending.store(&bytes[size..])?;
                download.check()?;
            }
            download.check()?;
            let data = base64::engine::general_purpose::STANDARD.encode(&bytes[..size]);
            drop(bytes);
            download.check()?;
            let result = json!({ "data": data, "done": false });
            download.check()?;
            Ok(result)
        }
        Ok(Ok(None)) => {
            download.finish()?;
            if let Some(trace) = &download.usage_trace { trace.finish(); }
            Ok(json!({ "done": true }))
        }
        Ok(Err(failure)) => {
            if let (Some(trace), Some(kind)) = (&download.usage_trace,
                crate::server::core::usage_query::network::classify(&failure, true)) {
                trace.failed(kind, &egress::describe_error_detail(&failure));
            }
            Err(if download.sensitive { error("受控账号服务器响应中断") }
                else { error(egress::describe_error_detail(&failure)) })
        }
        Err(_) => {
            if let Some(trace) = &download.usage_trace {
                trace.failed(crate::server::core::usage_query::network::FailureKind::ResponseTimeout,
                    "读取上游响应超时");
            }
            Err(proto::WireError::with_code("脚本上游响应空闲超时", "timeout"))
        }
    }
}

pub fn close(params: &Value) {
    if let Some(id) = params["id"].as_str() { lifecycle::close_id(id); }
}

pub fn clear() {
    lifecycle::clear_scripts();
    super::body_store::clear();
    super::protocol::clear();
    super::websocket::clear();
}

pub fn read_body(params: &Value) -> Result<Value, proto::WireError> {
    let body_ref = params["body_ref"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| proto::WireError::with_code("缺少脚本请求体引用", "bad_params"))?;
    let body = super::body_store::find_input(body_ref)
        .ok_or_else(|| proto::WireError::with_code("脚本请求体引用无效或已过期", "bad_params"))?;
    Ok((*body).clone())
}

fn is_js_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().is_some_and(|v| v != 0.0 && !v.is_nan()),
        Value::String(s) => !s.is_empty(),
        Value::Array(_) | Value::Object(_) => true,
    }
}

fn merge_object_field(target: &mut serde_json::Map<String, Value>, field: &str, key: &str, val: Value) {
    let mut obj = match target.remove(field) {
        Some(Value::Object(map)) => map,
        _ => serde_json::Map::new(),
    };
    obj.insert(key.to_string(), val);
    target.insert(field.to_string(), Value::Object(obj));
}

fn apply_variant_options(protocol: &str, body: &mut Value, params: &Value) {
    let Some(map) = body.as_object_mut() else {
        return;
    };
    if let Some(options) = params.get("variant_options").and_then(Value::as_object) {
        match protocol {
            "anthropic" => {
                if let Some(thinking) = options.get("thinking").filter(|v| is_js_truthy(v)) {
                    map.insert("thinking".to_string(), thinking.clone());
                }
                if let Some(effort) = options.get("effort").filter(|v| is_js_truthy(v)) {
                    merge_object_field(map, "output_config", "effort", effort.clone());
                }
                for (src, dst) in [
                    ("topK", "top_k"),
                    ("topP", "top_p"),
                    ("temperature", "temperature"),
                ] {
                    if let Some(val) = options.get(src) {
                        map.insert(dst.to_string(), val.clone());
                    }
                }
                let thinking_enabled = map.get("thinking").is_some_and(|v| {
                    is_js_truthy(v) && v.get("type").and_then(Value::as_str) != Some("disabled")
                });
                if thinking_enabled {
                    map.remove("temperature");
                    map.remove("top_p");
                }
            }
            "responses" => {
                if let Some(effort) = options.get("reasoningEffort").filter(|v| is_js_truthy(v)) {
                    merge_object_field(map, "reasoning", "effort", effort.clone());
                }
                if let Some(summary) = options.get("reasoningSummary").filter(|v| is_js_truthy(v)) {
                    merge_object_field(map, "reasoning", "summary", summary.clone());
                }
            }
            _ => {
                if let Some(effort) = options.get("reasoningEffort").filter(|v| is_js_truthy(v)) {
                    map.insert("reasoning_effort".to_string(), effort.clone());
                }
                if let Some(kwargs) = options.get("chatTemplateKwargs").filter(|v| is_js_truthy(v)) {
                    map.insert("chat_template_kwargs".to_string(), kwargs.clone());
                }
            }
        }
    }
    if params.get("disable_temperature").and_then(Value::as_bool) == Some(true) {
        map.remove("temperature");
        map.remove("top_p");
    }
    if protocol == "chat" && params.get("include_usage").and_then(Value::as_bool) == Some(true) {
        merge_object_field(map, "stream_options", "include_usage", Value::Bool(true));
    }
}

pub fn convert(params: &Value) -> Result<Value, proto::WireError> {
    let body_ref = params.get("body_ref").and_then(Value::as_str).filter(|s| !s.is_empty());
    let owned_source: Option<Value> = if let Some(ref_id) = body_ref {
        let input = super::body_store::find_input(ref_id)
            .ok_or_else(|| proto::WireError::with_code("脚本请求体引用无效或已过期", "bad_params"))?;
        let mut source = (*input).clone();
        if !source.is_object() && !source.is_null() {
            return Err(proto::WireError::with_code(
                "协议转换请求体必须是对象",
                "bad_params",
            ));
        }
        if source.is_null() {
            source = Value::Object(serde_json::Map::new());
        }
        if let Some(obj) = source.as_object_mut() {
            if params.get("stream").and_then(Value::as_bool) == Some(true) {
                obj.insert("stream".to_string(), Value::Bool(true));
            }
            if params.get("strip_reasoning_effort").and_then(Value::as_bool) == Some(true) {
                obj.remove("reasoning_effort");
            }
        }
        Some(source)
    } else {
        None
    };

    let body = owned_source.as_ref().unwrap_or(&params["body"]);
    let model = params["model"].as_str().unwrap_or("");
    let protocol = params["protocol"].as_str().unwrap_or("chat");
    let native = params.get("native").and_then(Value::as_bool) == Some(true);

    let mut converted = if native {
        if !body.is_object() && !body.is_null() {
            return Err(proto::WireError::with_code(
                "协议转换请求体必须是对象",
                "bad_params",
            ));
        }
        let mut out = if body.is_null() {
            Value::Object(serde_json::Map::new())
        } else {
            body.clone()
        };
        if let Some(obj) = out.as_object_mut() {
            obj.insert("model".to_string(), json!(model));
        }
        out
    } else {
        match protocol {
            "anthropic" => {
                crate::server::core::protocol::anthropic_outbound::anthropic_request_from_chat(
                    body, model,
                )
                .map_err(error)?
            }
            "responses" => {
                crate::server::core::protocol::responses_outbound::responses_request_from_chat(
                    body, model,
                )
                .map_err(error)?
            }
            "chat" => {
                // 按 key 写入只对对象成立：serde_json 的可变索引遇到字符串、数组
                // 这类值会 panic，而 release 档 `panic = "abort"`，脚本插件一次 rpc
                // 就能带走整个进程 —— 形状不对回错误。缺省（null）照旧补成对象。
                if !body.is_object() && !body.is_null() {
                    return Err(proto::WireError::with_code(
                        "协议转换请求体必须是对象",
                        "bad_params",
                    ));
                }
                let mut out = if body.is_null() {
                    Value::Object(serde_json::Map::new())
                } else {
                    body.clone()
                };
                if let Some(obj) = out.as_object_mut() {
                    obj.insert("model".to_string(), json!(model));
                }
                out
            }
            _ => {
                return Err(proto::WireError::with_code(
                    "脚本插件使用了尚未支持的模型协议",
                    proto::WireError::UNSUPPORTED,
                ));
            }
        }
    };

    apply_variant_options(protocol, &mut converted, params);

    if params.get("prepare_body").and_then(Value::as_bool) == Some(true) {
        let ref_id = body_ref.ok_or_else(|| {
            proto::WireError::with_code("prepare_body 需要有效的 body_ref", "bad_params")
        })?;
        let include_text = params.get("include_body_text").and_then(Value::as_bool) == Some(true);
        let (bytes, body_text) = if include_text {
            let text = serde_json::to_string(&converted)
                .map_err(|e| error(format!("序列化协议请求体失败：{e}")))?;
            let bytes = bytes::Bytes::from(text.as_bytes().to_vec());
            (bytes, Some(text))
        } else {
            let raw = serde_json::to_vec(&converted)
                .map_err(|e| error(format!("序列化协议请求体失败：{e}")))?;
            (bytes::Bytes::from(raw), None)
        };
        let prepared_ref = super::body_store::store_prepared(ref_id, bytes)
            .ok_or_else(|| error("脚本请求体缓存容量已满或已过期"))?;
        let mut out = serde_json::Map::new();
        out.insert("prepared_body_ref".to_string(), Value::String(prepared_ref));
        if let Some(text) = body_text {
            out.insert("body_text".to_string(), Value::String(text));
        }
        return Ok(Value::Object(out));
    }

    Ok(converted)
}

#[cfg(test)]
mod tests {
    use super::convert;
    use serde_json::json;

    /// 回归：chat 协议的 `body` 不是对象时回 `bad_params`，而不是按 key 写入。
    ///
    /// 旧实现直接 `body["model"] = …`：serde_json 的可变索引遇到字符串、数组
    /// 这类值会 panic，而 release 档 `panic = "abort"`，脚本插件一次 rpc
    /// （`script.protocol.request`）就能带走整个进程。
    #[test]
    fn convert_rejects_non_object_chat_body_without_panicking() {
        for body in [json!("x"), json!(["x"])] {
            let error = convert(&json!({ "protocol": "chat", "model": "m", "body": body }))
                .expect_err("非对象请求体必须被拒绝");
            assert_eq!(error.code.as_deref(), Some("bad_params"));
        }
    }

    /// 对象请求体照常写入 model，不能被上面的修复误伤。
    #[test]
    fn convert_sets_model_on_object_chat_body_without_panicking() {
        let converted = convert(&json!({
            "protocol": "chat",
            "model": "m",
            "body": { "messages": [] },
        }))
        .expect("对象请求体必须转换成功");
        assert_eq!(converted, json!({ "model": "m", "messages": [] }));
    }

    #[test]
    fn convert_with_body_ref_prepares_anthropic_and_cleans_up_on_drop() {
        let scope = super::super::body_store::register(&json!({
            "model": "minimax-m3.1-flash",
            "temperature": 0.7,
            "top_p": 0.9,
            "reasoning_effort": "high",
            "messages": [{ "role": "user", "content": "hello" }],
        }))
        .expect("register body");

        let prepared = convert(&json!({
            "protocol": "anthropic",
            "model": "MiniMax-M3.1-Flash",
            "body_ref": scope.id(),
            "stream": true,
            "strip_reasoning_effort": true,
            "variant_options": {
                "thinking": { "type": "enabled", "budget_tokens": 4096 },
                "topK": 40
            },
            "prepare_body": true,
            "include_body_text": true,
        }))
        .expect("prepare anthropic body");

        let prepared_ref = prepared["prepared_body_ref"].as_str().expect("prepared_body_ref");
        let body_text = prepared["body_text"].as_str().expect("body_text");
        let stored = super::super::body_store::find_prepared(prepared_ref).expect("stored bytes");
        assert_eq!(stored.as_ref(), body_text.as_bytes());

        let parsed: serde_json::Value = serde_json::from_slice(&stored).expect("valid json");
        assert_eq!(parsed["model"], "MiniMax-M3.1-Flash");
        assert_eq!(parsed["stream"], true);
        assert_eq!(parsed["top_k"], 40);
        assert_eq!(parsed["thinking"], json!({ "type": "enabled", "budget_tokens": 4096 }));
        assert!(parsed.get("temperature").is_none(), "thinking enabled must drop temperature");
        assert!(parsed.get("top_p").is_none(), "thinking enabled must drop top_p");

        // include_body_text=false omits body_text while still storing prepared bytes.
        let prepared_no_text = convert(&json!({
            "protocol": "chat",
            "model": "m",
            "body_ref": scope.id(),
            "native": true,
            "stream": true,
            "include_usage": true,
            "disable_temperature": true,
            "prepare_body": true,
            "include_body_text": false,
        }))
        .expect("prepare native chat body");
        assert!(prepared_no_text.get("body_text").is_none());
        let ref2 = prepared_no_text["prepared_body_ref"].as_str().expect("prepared_body_ref 2");
        let parsed2: serde_json::Value = serde_json::from_slice(
            &super::super::body_store::find_prepared(ref2).expect("stored bytes 2"),
        )
        .expect("valid json 2");
        assert_eq!(parsed2["model"], "m");
        assert_eq!(parsed2["stream"], true);
        assert_eq!(parsed2["stream_options"]["include_usage"], true);
        assert!(parsed2.get("temperature").is_none());
        assert!(parsed2.get("top_p").is_none());

        // read_body fallback returns original input body.
        let raw = super::read_body(&json!({ "body_ref": scope.id() })).expect("read_body");
        assert_eq!(raw["model"], "minimax-m3.1-flash");

        drop(scope);
        assert!(super::super::body_store::find_prepared(prepared_ref).is_none());
        assert!(super::super::body_store::find_prepared(ref2).is_none());
        let err = convert(&json!({ "protocol": "chat", "model": "m", "body_ref": "expired-id" }))
            .expect_err("expired ref must fail");
        assert_eq!(err.code.as_deref(), Some("bad_params"));
    }
}
