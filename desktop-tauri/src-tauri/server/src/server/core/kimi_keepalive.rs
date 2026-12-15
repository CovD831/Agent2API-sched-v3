//! Kimi 稳定组会话保活（2026-12-14 老板批准备齐、usable 到 180 再开售）。
//!
//! ── 背景定版 ──────────────────────────────────────────────────
//! kimi-k3.1-pro 上游前缀缓存 TTL 约 5 分钟写死、内容全局共享、机制上限
//! 99.61%；全站缓存率 81.4%，保活可救回访重建约 +1.8 点至约 83.2%
//! （试点与可达量测量见 workspace kimi-cache-probe 两份报告）。普通池
//! 不开（缓存高＝少收钱，老板原则），只作稳定组规格差异。
//!
//! ── 为什么放引擎层 ────────────────────────────────────────────
//! 只有引擎同时握有请求前缀、session 标识与转发链；网关 sidecar 在
//! NewAPI 与引擎之间看不到分组（NewAPI 以 env key 进引擎，requests 表
//! kimi 流量 api_key_source 全为 env），在 NewAPI 之前又要进用户流量
//! 路径并自维护 token→分组映射。引擎层进程内直调 `upstream().forward`
//! 还天然跨号轮转（缓存全局共享，保活发不必同号）、走同一节奏帽与
//! 选路治理、不经 NewAPI 故不进用户账单。
//!
//! ── 分组识别契约 ──────────────────────────────────────────────
//! 引擎看不到终端分组，靠专用渠道注入头 `x-a2a-keepalive-group: <组名>`
//! （与 content_gate 的 `x-a2a-client-tag` 同一先例）：开售时稳定组绑
//! 一条克隆渠道，渠道 header override 注入该头；普通池渠道不注入，
//! 本模块对普通流量零行为。头可被直连引擎者伪造——后果仅是其自己的
//! session 被保活（烧池节奏帽、受 300 发/时硬顶约束），不构成越权。
//!
//! ── 开关与参数（kv `kimiKeepalive`，默认关）──────────────────
//! 缺失 / `enabledGroups` 为空 = 全关：登记入口在克隆请求体之前就
//! 返回，调度循环只做一次配置读。开售只改 kv（配置 API reload 后
//! 即时生效，同 contentGateMode 口径），关开关即清空登记表停保活。
//! ```json
//! {"enabledGroups":["kimi-stable"],"model":"kimi-k3.1-pro",
//!  "idleSecs":210,"maxIdleSecs":1800,"hourlyCap":300,
//!  "minPrefixTokens":20000,"maxSessions":512}
//! ```
//! 参数可缩短供隔离实例测试模式验证逻辑，生产只许用上面定版值。
//!
//! ── 行为 ──────────────────────────────────────────────────────
//! 登记：组头命中 enabledGroups + 模型匹配 + 估算前缀 ≥20k tok 才
//! 登记（估算 = messages 文本字符/3，登记后以保活发真实 prompt_tokens
//! 复核、显著不足则注销）。请求体与请求头只存进程内存，绝不落盘、
//! 不进日志（日志只打组名/计数/token 数）。session 空闲 ≥3.5 分钟
//! 补发一发全前缀极短输出（max_tokens=16、非流式），其后每 3.5 分钟
//! 一发；用户回访刷新空闲钟并更新登记体；空闲超 30 分钟注销停发。
//! 全池滚动 1 小时硬顶 300 发，超顶自动降级跳过并计数（防挤正常
//! 流量；实测稳定组 50% 份额峰值约 148 发/时，300 为约 2 倍余量）。
//! 登记表上限 512 session、单体 4MiB、总量 256MiB，超限淘汰最旧。
//!
//! ── 蓝绿 ──────────────────────────────────────────────────────
//! 调度循环只在正常模式启动：standby 不启动（待机档不承接 /v1），
//! BG_DELAY 期推迟到后台写者放行后（重叠期旧实例独家保活，新实例
//! 只登记不发，排空后接管；登记表是内存态，翻转后由新流量重建，
//! 最多丢一轮空闲钟，不丢正确性）。

use std::collections::{HashMap, VecDeque};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use axum::http::HeaderMap;
use serde_json::{json, Value};

use crate::server::config;
use crate::server::core::key_scope::KeyScope;
use crate::server::core::upstream::usage::RequestTelemetry;
use crate::server::core::upstream::{ForwardOutcome, ForwardRequest};
use crate::server::logging;
use crate::server::request_stats::{NewRequestEntry, RequestSource};
use crate::server::ServerState;

pub const GROUP_HEADER: &str = "x-a2a-keepalive-group";
const KV_KEY: &str = "kimiKeepalive";
const MAX_BODY_BYTES: usize = 4 * 1024 * 1024;
const MAX_TOTAL_BYTES: usize = 256 * 1024 * 1024;
const TICK_SECS: u64 = 5;
const FIRE_TIMEOUT_SECS: u64 = 120;

#[derive(Clone, Debug, PartialEq)]
pub struct KeepaliveConfig {
    pub enabled_groups: Vec<String>,
    pub model: String,
    pub idle_secs: i64,
    pub max_idle_secs: i64,
    pub hourly_cap: usize,
    pub min_prefix_tokens: u64,
    pub max_sessions: usize,
}

impl Default for KeepaliveConfig {
    fn default() -> Self {
        Self {
            enabled_groups: Vec::new(),
            model: "kimi-k3.1-pro".to_string(),
            idle_secs: 210,
            max_idle_secs: 1800,
            hourly_cap: 300,
            min_prefix_tokens: 20_000,
            max_sessions: 512,
        }
    }
}

impl KeepaliveConfig {
    pub fn enabled(&self) -> bool {
        !self.enabled_groups.is_empty()
    }
    fn group_enabled(&self, group: &str) -> bool {
        self.enabled_groups.iter().any(|g| g == group)
    }
}

/// 从 kv 原始值解析；缺失/非法一律回落默认（全关）。数值钳制到安全
/// 区间，下限放行隔离测试的缩短参数，上限防手改配置把保活变洪水。
pub fn parse_config(raw: Option<&Value>) -> KeepaliveConfig {
    let mut cfg = KeepaliveConfig::default();
    let Some(obj) = raw.and_then(Value::as_object) else {
        return cfg;
    };
    if let Some(groups) = obj.get("enabledGroups").and_then(Value::as_array) {
        cfg.enabled_groups = groups
            .iter()
            .filter_map(Value::as_str)
            .map(str::trim)
            .filter(|g| !g.is_empty() && g.len() <= 64)
            .map(str::to_string)
            .collect();
    }
    if let Some(model) = obj.get("model").and_then(Value::as_str) {
        let model = model.trim();
        if !model.is_empty() && model.len() <= 128 {
            cfg.model = model.to_string();
        }
    }
    let num = |key: &str| obj.get(key).and_then(Value::as_i64);
    if let Some(v) = num("idleSecs") {
        cfg.idle_secs = v.clamp(5, 3600);
    }
    if let Some(v) = num("maxIdleSecs") {
        cfg.max_idle_secs = v.clamp(30, 86_400);
    }
    if cfg.max_idle_secs < cfg.idle_secs {
        cfg.max_idle_secs = cfg.idle_secs;
    }
    if let Some(v) = num("hourlyCap") {
        cfg.hourly_cap = v.clamp(1, 10_000) as usize;
    }
    if let Some(v) = num("minPrefixTokens") {
        cfg.min_prefix_tokens = v.clamp(0, 10_000_000) as u64;
    }
    if let Some(v) = num("maxSessions") {
        cfg.max_sessions = v.clamp(1, 8192) as usize;
    }
    cfg
}

fn current_config() -> KeepaliveConfig {
    config::with_raw(|raw| parse_config(raw.get(KV_KEY)))
        .unwrap_or_default()
}

/// 前缀 token 粗估：messages 全部文本字符 /3（中英混合的保守中值；
/// 英文约 4 字符/tok、中文约 1 字符/tok）。只作登记门槛，真实值以
/// 保活发 usage 复核（见 fire 后注销判据）。
pub fn estimate_prefix_tokens(payload: &Value) -> u64 {
    fn text_chars(value: &Value) -> u64 {
        match value {
            Value::String(s) => s.chars().count() as u64,
            Value::Array(items) => items.iter().map(text_chars).sum(),
            Value::Object(map) => map
                .get("text")
                .map(text_chars)
                .unwrap_or(0),
            _ => 0,
        }
    }
    let chars: u64 = payload
        .get("messages")
        .and_then(Value::as_array)
        .map(|msgs| {
            msgs.iter()
                .map(|m| m.get("content").map(text_chars).unwrap_or(0))
                .sum()
        })
        .unwrap_or(0);
    chars / 3
}

/// session 键：显式标识优先（prompt_cache_key / 会话头，与选路粘性
/// 同源函数），否则 system+首条 user 内容哈希兜底（与 requests 表
/// content-hash 口径同族）。组名进键，防跨组同 id 串话。
pub fn session_key(group: &str, headers: &HeaderMap, payload: &Value) -> String {
    if let Some(explicit) =
        crate::server::core::upstream::explicit_conversation_id(
            headers, payload,
        )
        .filter(|v| v.chars().count() <= 256)
    {
        return format!("{group}\u{1f}id:{explicit}");
    }
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    group.hash(&mut hasher);
    if let Some(msgs) = payload.get("messages").and_then(Value::as_array) {
        for role in ["system", "developer", "user"] {
            if let Some(msg) = msgs
                .iter()
                .find(|m| m.get("role").and_then(Value::as_str) == Some(role))
            {
                if let Some(content) = msg.get("content") {
                    let text = match content {
                        Value::String(s) => s.chars().take(4096).collect::<String>(),
                        other => other.to_string().chars().take(4096).collect(),
                    };
                    text.hash(&mut hasher);
                }
                if role == "user" {
                    break;
                }
            }
        }
    }
    format!("{group}\u{1f}hash:{:016x}", hasher.finish())
}

struct Session {
    group: String,
    body: Value,
    headers: HeaderMap,
    scope: Option<KeyScope>,
    last_user_at: i64,
    last_fire_at: Option<i64>,
    fires: u32,
    body_bytes: usize,
}

#[derive(Default)]
struct Registry {
    sessions: HashMap<String, Session>,
    total_bytes: usize,
    /// 滚动 1 小时已发时刻（硬顶判据）
    fire_log: VecDeque<i64>,
}

static REGISTRY: OnceLock<Mutex<Registry>> = OnceLock::new();
fn registry() -> &'static Mutex<Registry> {
    REGISTRY.get_or_init(|| Mutex::new(Registry::default()))
}

#[derive(Default)]
struct Counters {
    registered: AtomicU64,
    refreshed: AtomicU64,
    fired: AtomicU64,
    fire_ok: AtomicU64,
    fire_err: AtomicU64,
    degraded_skips: AtomicU64,
    expired: AtomicU64,
    evicted: AtomicU64,
    prompt_tokens: AtomicI64,
    cache_read_tokens: AtomicI64,
    scheduler_running: AtomicBool,
}
static COUNTERS: Counters = Counters {
    registered: AtomicU64::new(0),
    refreshed: AtomicU64::new(0),
    fired: AtomicU64::new(0),
    fire_ok: AtomicU64::new(0),
    fire_err: AtomicU64::new(0),
    degraded_skips: AtomicU64::new(0),
    expired: AtomicU64::new(0),
    evicted: AtomicU64::new(0),
    prompt_tokens: AtomicI64::new(0),
    cache_read_tokens: AtomicI64::new(0),
    scheduler_running: AtomicBool::new(false),
};

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// 登记入口（chat handler 在模型解析后、转发前调用）。
/// 廉价门在前：无组头 / 组未启用 / 模型不匹配时不克隆任何东西，
/// 普通池流量零行为、零拷贝。
pub fn observe(
    headers: &HeaderMap,
    payload: &Value,
    requested_model: &str,
    scope: Option<&KeyScope>,
) {
    let Some(group) = headers
        .get(GROUP_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|g| !g.is_empty() && g.len() <= 64)
    else {
        return;
    };
    let cfg = current_config();
    if !cfg.group_enabled(group) {
        return;
    }
    if !requested_model.eq_ignore_ascii_case(&cfg.model) {
        return;
    }
    if estimate_prefix_tokens(payload) < cfg.min_prefix_tokens {
        return;
    }
    let body_bytes = serde_json::to_string(payload).map(|s| s.len()).unwrap_or(0);
    if body_bytes == 0 || body_bytes > MAX_BODY_BYTES {
        return;
    }
    let key = session_key(group, headers, payload);
    register(
        &cfg,
        key,
        Session {
            group: group.to_string(),
            body: payload.clone(),
            headers: headers.clone(),
            scope: scope.cloned(),
            last_user_at: now_secs(),
            last_fire_at: None,
            fires: 0,
            body_bytes,
        },
    );
}

fn register(cfg: &KeepaliveConfig, key: String, session: Session) {
    let mut reg = registry().lock().unwrap_or_else(|e| e.into_inner());
    if let Some(old) = reg.sessions.remove(&key) {
        reg.total_bytes = reg.total_bytes.saturating_sub(old.body_bytes);
        COUNTERS.refreshed.fetch_add(1, Ordering::Relaxed);
    } else {
        COUNTERS.registered.fetch_add(1, Ordering::Relaxed);
    }
    reg.total_bytes += session.body_bytes;
    reg.sessions.insert(key, session);
    // 超限淘汰最旧（last_user_at 最小），刚登记的这条不淘汰
    while reg.sessions.len() > cfg.max_sessions || reg.total_bytes > MAX_TOTAL_BYTES {
        let Some(oldest) = reg
            .sessions
            .iter()
            .min_by_key(|(_, s)| s.last_user_at)
            .map(|(k, _)| k.clone())
        else {
            break;
        };
        if let Some(evicted) = reg.sessions.remove(&oldest) {
            reg.total_bytes = reg.total_bytes.saturating_sub(evicted.body_bytes);
            COUNTERS.evicted.fetch_add(1, Ordering::Relaxed);
        } else {
            break;
        }
    }
}

struct FireJob {
    key: String,
    group: String,
    body: Value,
    headers: HeaderMap,
    scope: Option<KeyScope>,
}

/// 一轮调度判定（纯逻辑，now 注入供测试）：过期注销、空闲到点选发、
/// 硬顶降级。返回待发任务；发时刻在选中时即记入 fire_log 占顶。
fn tick(reg: &mut Registry, cfg: &KeepaliveConfig, now: i64) -> Vec<FireJob> {
    if !cfg.enabled() {
        if !reg.sessions.is_empty() {
            reg.sessions.clear();
            reg.total_bytes = 0;
        }
        return Vec::new();
    }
    // 过期：空闲超 max_idle 停发注销
    let expired: Vec<String> = reg
        .sessions
        .iter()
        .filter(|(_, s)| {
            !cfg.group_enabled(&s.group) || now - s.last_user_at > cfg.max_idle_secs
        })
        .map(|(k, _)| k.clone())
        .collect();
    for key in expired {
        if let Some(s) = reg.sessions.remove(&key) {
            reg.total_bytes = reg.total_bytes.saturating_sub(s.body_bytes);
            COUNTERS.expired.fetch_add(1, Ordering::Relaxed);
        }
    }
    // 硬顶滚动窗
    while let Some(&t) = reg.fire_log.front() {
        if now - t >= 3600 {
            reg.fire_log.pop_front();
        } else {
            break;
        }
    }
    let mut due: Vec<String> = reg
        .sessions
        .iter()
        .filter(|(_, s)| {
            now - s.last_user_at >= cfg.idle_secs
                && s.last_fire_at
                    .map(|t| now - t >= cfg.idle_secs)
                    .unwrap_or(true)
        })
        .map(|(k, _)| k.clone())
        .collect();
    // 空闲最久的优先（回访概率与重建损失都最高）
    due.sort_by_key(|k| {
        reg.sessions
            .get(k)
            .map(|s| s.last_user_at)
            .unwrap_or(i64::MAX)
    });
    let mut jobs = Vec::new();
    for key in due {
        if reg.fire_log.len() >= cfg.hourly_cap {
            COUNTERS.degraded_skips.fetch_add(1, Ordering::Relaxed);
            continue;
        }
        let Some(session) = reg.sessions.get_mut(&key) else {
            continue;
        };
        session.last_fire_at = Some(now);
        session.fires += 1;
        reg.fire_log.push_back(now);
        jobs.push(FireJob {
            key: key.clone(),
            group: session.group.clone(),
            body: session.body.clone(),
            headers: session.headers.clone(),
            scope: session.scope.clone(),
        });
    }
    jobs
}

/// 调度循环启动（bootstrap 正常模式 / BG_DELAY 放行后调用；
/// standby 不调用）。重复调用无副作用。
pub fn spawn_scheduler(state: ServerState) {
    if COUNTERS
        .scheduler_running
        .swap(true, Ordering::SeqCst)
    {
        return;
    }
    crate::spawn_task(async move {
        logging::log(
            "[KimiKeepalive]",
            "调度循环已启动（kv kimiKeepalive 默认关，enabledGroups 为空时零行为）",
        );
        loop {
            tokio::time::sleep(Duration::from_secs(TICK_SECS)).await;
            let cfg = current_config();
            let jobs = {
                let mut reg = registry().lock().unwrap_or_else(|e| e.into_inner());
                tick(&mut reg, &cfg, now_secs())
            };
            for job in jobs {
                let state = state.clone();
                let cfg = cfg.clone();
                crate::spawn_task(async move {
                    fire(state, cfg, job).await;
                });
            }
        }
    });
}

async fn fire(state: ServerState, cfg: KeepaliveConfig, job: FireJob) {
    COUNTERS.fired.fetch_add(1, Ordering::Relaxed);
    let mut body = job.body;
    if let Some(obj) = body.as_object_mut() {
        obj.insert("max_tokens".to_string(), json!(16));
        obj.insert("stream".to_string(), json!(false));
        obj.remove("stream_options");
    }
    let mut headers = job.headers;
    // 入站鉴权头不进转发层（适配器自带上游凭证）；组头保留供路由识别
    headers.remove(axum::http::header::AUTHORIZATION);
    headers.remove("x-api-key");
    headers.remove(axum::http::header::COOKIE);
    headers.insert(
        "x-a2a-keepalive",
        axum::http::HeaderValue::from_static("1"),
    );
    let telemetry = std::sync::Arc::new(RequestTelemetry::new());
    let started_at = logging::now_ms();
    let outcome = tokio::time::timeout(
        Duration::from_secs(FIRE_TIMEOUT_SECS),
        state.upstream().forward(ForwardRequest {
            body,
            stream: false,
            dedupe_key: String::new(),
            client_headers: headers,
            telemetry: telemetry.clone(),
            allowed_providers: job.scope,
            pinned_account: None,
            ignore_model_gate: false,
            proxy_override: None,
        }),
    )
    .await;
    let snap = telemetry.snapshot();
    let (status, error) = match &outcome {
        Ok(Ok(ForwardOutcome::Completion { .. })) => (200, None),
        Ok(Ok(ForwardOutcome::Stream { status, .. })) => (*status as i64, None),
        Ok(Ok(ForwardOutcome::Native(resp))) => (resp.status as i64, None),
        Ok(Err(e)) => (i64::from(e.status_code), Some(e.message.clone())),
        Err(_) => (504, Some("keepalive fire timeout".to_string())),
    };
    if status == 200 {
        COUNTERS.fire_ok.fetch_add(1, Ordering::Relaxed);
    } else {
        COUNTERS.fire_err.fetch_add(1, Ordering::Relaxed);
    }
    COUNTERS
        .prompt_tokens
        .fetch_add(snap.prompt_tokens, Ordering::Relaxed);
    COUNTERS
        .cache_read_tokens
        .fetch_add(snap.cache_read_tokens, Ordering::Relaxed);
    logging::log(
        "[KimiKeepalive]",
        &format!(
            "group={} status={} prompt={} cache_read={} account={}",
            job.group, status, snap.prompt_tokens, snap.cache_read_tokens, snap.account_name
        ),
    );
    // 记账：is_test=true + client=kimi_keepalive，与用户流量分开统计；
    // 不经 NewAPI，不进用户账单。请求体不落盘（raw 报文不采集）。
    let mut entry = NewRequestEntry::new(cfg.model.clone(), status);
    entry.id = snap.id.clone();
    entry.account_id = snap.account_id.clone();
    entry.account_name = snap.account_name.clone();
    entry.duration_ms = (logging::now_ms() - started_at).max(0);
    entry.attempts = snap.attempts.max(1);
    entry.error = error;
    entry.prompt_tokens = snap.prompt_tokens;
    entry.completion_tokens = snap.completion_tokens;
    entry.total_tokens = snap.total_tokens;
    entry.cache_read_tokens = snap.cache_read_tokens;
    entry.provider = snap.provider.clone();
    entry.client_model = cfg.model.clone();
    entry.upstream_model = snap.upstream_model.clone();
    entry.is_test = true;
    entry.source = RequestSource {
        client: "kimi_keepalive".to_string(),
        ..Default::default()
    };
    state.request_stats().record(entry);
    // 真实 prompt 显著低于门槛（估算误判）则注销，不再为它保活
    if status == 200
        && snap.prompt_tokens > 0
        && (snap.prompt_tokens as u64) < cfg.min_prefix_tokens / 2
    {
        let mut reg = registry().lock().unwrap_or_else(|e| e.into_inner());
        if let Some(s) = reg.sessions.remove(&job.key) {
            reg.total_bytes = reg.total_bytes.saturating_sub(s.body_bytes);
        }
    }
}

/// 状态快照（挂 /api/plugins 的 snapshot，与 contentGate 同位）：
/// 只暴露计数与开关，不暴露 session 键与任何请求内容。
pub fn snapshot() -> Value {
    let cfg = current_config();
    let (active, total_bytes, fires_last_hour) = {
        let reg = registry().lock().unwrap_or_else(|e| e.into_inner());
        (
            reg.sessions.len(),
            reg.total_bytes,
            reg.fire_log.len(),
        )
    };
    json!({
        "enabledGroups": cfg.enabled_groups,
        "model": cfg.model,
        "idleSecs": cfg.idle_secs,
        "maxIdleSecs": cfg.max_idle_secs,
        "hourlyCap": cfg.hourly_cap,
        "minPrefixTokens": cfg.min_prefix_tokens,
        "schedulerRunning": COUNTERS.scheduler_running.load(Ordering::Relaxed),
        "activeSessions": active,
        "registryBytes": total_bytes,
        "firesLastHour": fires_last_hour,
        "registered": COUNTERS.registered.load(Ordering::Relaxed),
        "refreshed": COUNTERS.refreshed.load(Ordering::Relaxed),
        "fired": COUNTERS.fired.load(Ordering::Relaxed),
        "fireOk": COUNTERS.fire_ok.load(Ordering::Relaxed),
        "fireErr": COUNTERS.fire_err.load(Ordering::Relaxed),
        "degradedSkips": COUNTERS.degraded_skips.load(Ordering::Relaxed),
        "expired": COUNTERS.expired.load(Ordering::Relaxed),
        "evicted": COUNTERS.evicted.load(Ordering::Relaxed),
        "promptTokens": COUNTERS.prompt_tokens.load(Ordering::Relaxed),
        "cacheReadTokens": COUNTERS.cache_read_tokens.load(Ordering::Relaxed),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg_on() -> KeepaliveConfig {
        parse_config(Some(&json!({
            "enabledGroups": ["kimi-stable"],
            "idleSecs": 210, "maxIdleSecs": 1800,
            "hourlyCap": 300, "minPrefixTokens": 20000
        })))
    }

    fn session(last_user_at: i64) -> Session {
        Session {
            group: "kimi-stable".to_string(),
            body: json!({"model": "kimi-k3.1-pro", "messages": []}),
            headers: HeaderMap::new(),
            scope: None,
            last_user_at,
            last_fire_at: None,
            fires: 0,
            body_bytes: 100,
        }
    }

    #[test]
    fn default_config_is_off() {
        assert!(!parse_config(None).enabled());
        assert!(!parse_config(Some(&json!({}))).enabled());
        assert!(!parse_config(Some(&json!({"enabledGroups": []}))).enabled());
        let d = KeepaliveConfig::default();
        assert_eq!(d.idle_secs, 210);
        assert_eq!(d.max_idle_secs, 1800);
        assert_eq!(d.hourly_cap, 300);
        assert_eq!(d.min_prefix_tokens, 20_000);
    }

    #[test]
    fn tick_off_clears_registry_and_fires_nothing() {
        let mut reg = Registry::default();
        reg.sessions.insert("k".into(), session(0));
        reg.total_bytes = 100;
        let jobs = tick(&mut reg, &KeepaliveConfig::default(), 10_000);
        assert!(jobs.is_empty());
        assert!(reg.sessions.is_empty());
        assert_eq!(reg.total_bytes, 0);
    }

    #[test]
    fn idle_fire_then_repeat_then_expire() {
        let cfg = cfg_on();
        let mut reg = Registry::default();
        reg.sessions.insert("k".into(), session(1_000));
        // 未到 3.5 分钟不发
        assert!(tick(&mut reg, &cfg, 1_000 + 209).is_empty());
        // 到点发一发
        assert_eq!(tick(&mut reg, &cfg, 1_000 + 210).len(), 1);
        // 间隔未满不重发
        assert!(tick(&mut reg, &cfg, 1_000 + 210 + 209).is_empty());
        // 每 3.5 分钟一发
        assert_eq!(tick(&mut reg, &cfg, 1_000 + 420).len(), 1);
        // 空闲超 30 分钟注销停发
        assert!(tick(&mut reg, &cfg, 1_000 + 1801).is_empty());
        assert!(reg.sessions.is_empty());
    }

    #[test]
    fn hourly_cap_degrades() {
        let mut cfg = cfg_on();
        cfg.hourly_cap = 2;
        let mut reg = Registry::default();
        for i in 0..5 {
            reg.sessions
                .insert(format!("k{i}"), session(1_000 - i));
        }
        let jobs = tick(&mut reg, &cfg, 1_000 + 210);
        assert_eq!(jobs.len(), 2);
        assert_eq!(reg.fire_log.len(), 2);
        // 一小时后滚动窗释放
        for s in reg.sessions.values_mut() {
            s.last_user_at = 1_000 + 3600;
            s.last_fire_at = None;
        }
        let jobs = tick(&mut reg, &cfg, 1_000 + 3600 + 210);
        assert_eq!(jobs.len(), 2);
    }

    #[test]
    fn group_removed_from_config_expires_sessions() {
        let mut reg = Registry::default();
        reg.sessions.insert("k".into(), session(1_000));
        let cfg = parse_config(Some(&json!({"enabledGroups": ["other"]})));
        assert!(tick(&mut reg, &cfg, 1_100).is_empty());
        assert!(reg.sessions.is_empty());
    }

    #[test]
    fn estimate_and_session_key() {
        let payload = json!({
            "model": "kimi-k3.1-pro",
            "prompt_cache_key": "sess-1",
            "messages": [
                {"role": "system", "content": "x".repeat(90_000)},
                {"role": "user", "content": "hi"}
            ]
        });
        assert!(estimate_prefix_tokens(&payload) >= 20_000);
        let small = json!({"messages": [{"role": "user", "content": "hi"}]});
        assert!(estimate_prefix_tokens(&small) < 20_000);
        let key = session_key("kimi-stable", &HeaderMap::new(), &payload);
        assert!(key.contains("id:sess-1"));
        let key2 = session_key("kimi-stable", &HeaderMap::new(), &small);
        assert!(key2.contains("hash:"));
    }
}
