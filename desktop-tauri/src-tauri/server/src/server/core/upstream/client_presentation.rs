//! 客户端错误归一化：转发出口的**呈现层**收敛。
//!
//! ── 要解决的问题 ─────────────────────────────────────────────────
//! 此前客户端拿到的错误只有「格式」归一化（统一成 OpenAI 风格的
//! `{error:{message,type,...}}`），内容没有归一化：上游的拒绝原文、
//! 上游业务码（如 81011）、甚至上游名（如 `loomy_upstream` 这类
//! provider 味的机器码）都原样漏给客户端。各家文案还互不一致
//! （华为 81011 的中文道歉、小浣熊的英文 Inappropriate input 等），
//! 下游平台按错误形态做分类时会被这些杂乱原文误导。
//!
//! ── 做法 ─────────────────────────────────────────────────────────
//! 在 `forward_request` 的最终出口（与凭据收敛
//! `converge_upstream_credential_error` 并列、在其后）给上游来源的
//! 错误判定一个固定档位，挂到 `GatewayError::client_presentation`：
//!   1. 内容策略拒绝   → 400 content_policy_violation
//!   2. 账号侧失败     → 503 upstream_unavailable
//!      （封号 / 模型权限未取得 / 凭据失效 / 余额配额不足，耗尽重试后）
//!   3. 上游限流 429   → 429 rate_limit_exceeded
//!   4. 上游 5xx / 超时 / 传输中断 → 502 upstream_error
//!   5. 其余未分类上游错误 → 按 4 兜底
//! 渲染层（`GatewayError::payload` / `http_status`）优先读这一份，
//! 客户端只会看到固定文案与固定机器码。
//!
//! ── 不动内部记录 ─────────────────────────────────────────────────
//! 本模块**只写 `client_presentation` 一个字段**。`message` /
//! `status_code` / `upstream_code` / `code` 等内部字段保持上游原文：
//! 请求日志（requests.error）、面板模型测试、账号排障读的都是它们。
//! 记账层记的状态码取自 `http_status()`（呈现后的值），所以「日志里
//! 的状态码与客户端看到的一致」这条既有不变量继续成立，被改写的
//! 只有状态码的取值来源，不是日志本身。
//!
//! ── 判定信号的优先级 ─────────────────────────────────────────────
//! 会话分类（适配器在异步边界定好的 `conversation_class`）最强；
//! 其次是上游 HTTP 429 的限流语义；再是转发链内部已判过的路由
//! `ErrorKind`；都没有时复用 `error_policy` 的证据表按 code /
//! upstream_code / message **重判一次**（不在这里另维护一份模式表，
//! 两份表必然漂移）；最后按状态码兜底。证据表覆盖不到的两个任务
//! 规格点名单独窄判：华为 81011（证据表只认会话分类里的它）与
//! 英文 Inappropriate 拒绝文案。
//!
//! ── 不归一化的 ───────────────────────────────────────────────────
//! - 网关自己的错误（参数校验、model_not_found、route_empty 等）：
//!   它们没有上游信号，`is_upstream_originated` 判否，原样保留 ——
//!   那些文案与机器码本来就是网关与客户端的约定。
//! - 状态 499（手动终止 / 取消）与 556（插件本地前置条件）：
//!   本地语义状态，与 `GatewayError::is_quota_limit` 的豁免口径一致。
//! - custom provider 的同协议原生透传（`native_response`）：运营者
//!   自配上游的透明代理，逐字节透传是回归矩阵钉死的既有契约。
//! - 内容拒绝的重试行为不变：仍是 attempts=1 直接返回，本模块只改
//!   对外呈现，不碰转发链内部的重试 / 换号 / 冷却决策。

use crate::server::config::error_policy::ErrorKind;
use crate::server::core::providers::adapter::UpstreamErrorClass;
use crate::server::errors::{ClientPresentation, GatewayError};

use super::error_policy as evidence;

/// 出口收敛入口：给上游来源的最终错误挂上归一化呈现。
///
/// 调用点只有 `forward_request` 的 Err 出口（凭据收敛之后）：
/// 转发链内部的每次 attempt 错误都已在循环里记进 telemetry，
/// 到这里的是候选耗尽后的最终错误，收敛不会丢排障信息。
pub(crate) fn normalize_client_presentation(mut error: GatewayError) -> GatewayError {
    if error.client_presentation.is_some() {
        return error;
    }
    // 本地语义状态不归一化（见模块头）。
    if matches!(error.status_code, 499 | 556) {
        return error;
    }
    // 原生协议透传不归一化：custom provider 同协议直透（native_response）
    // 是运营者自配上游的透明代理形态，状态码与正文逐字节透传是既有
    // 产品契约（native_gateway_tests 回归矩阵钉死：400 原样、body 原样、
    // retry-after 保留）。归一化它等于砸掉透明代理本身，列为未覆盖面。
    // 同一家 custom provider 走翻译路径（非 native）的错误没有透传体，
    // 不受此豁免，照常归一化。
    if error.native_response.is_some() {
        return error;
    }
    if !is_upstream_originated(&error) {
        return error;
    }
    error.client_presentation = Some(classify(&error));
    error
}

/// 这条错误是不是「上游来源」的：带任何一类上游信号才算。
///
/// 网关自产错误（参数、目录、路由为空等）没有任何上游信号 —— 它们
/// 的文案与机器码是网关与客户端的既有约定，不归一化。
fn is_upstream_originated(error: &GatewayError) -> bool {
    if error.conversation_class.is_some()
        || error.routing_error.is_some()
        || error.plugin_metadata.is_some()
    {
        return true;
    }
    if let Some(code) = error.code.as_deref() {
        // 凭据收敛的产物码，以及各 provider 适配器自报的 `*_upstream` 味机器码。
        if code == "upstream_credential_unavailable" || code.ends_with("_upstream") {
            return true;
        }
    }
    // 没有挂分类信号的原始构造点兜底：custom provider 的转发错误
    // （forward / errors 两处）与聚合流的中断错误，message 恒以这几个
    // 网关自拟前缀开头、正文才是上游原文。
    error.message.starts_with("上游返回 ")
        || error.message.starts_with("上游凭证被拒绝")
        || error.message.starts_with("上游流式传输中断")
}

/// 把一条上游来源错误判进四个固定档位之一。
fn classify(error: &GatewayError) -> ClientPresentation {
    // 凭据收敛后的最终形态：上游凭据失效，属账号侧失败。
    if error.code.as_deref() == Some("upstream_credential_unavailable") {
        return ClientPresentation::UNAVAILABLE;
    }
    // 华为内容拒绝码 81011：证据表只在会话分类里认它，这里对没有
    // 被适配器判成 ContentBlocked 的漏网形态补一刀。
    if error.upstream_code == Some(81011) {
        return ClientPresentation::CONTENT;
    }
    // 1) 会话分类（信号最强）。
    match &error.conversation_class {
        Some(UpstreamErrorClass::ContentBlocked { .. }) => return ClientPresentation::CONTENT,
        Some(UpstreamErrorClass::TokenExpired { .. }) => return ClientPresentation::UNAVAILABLE,
        Some(UpstreamErrorClass::QuotaLimited { status, .. }) => {
            // 429 形态的限额是限流；非 429 的配额 / 余额耗尽是账号侧失败。
            return if *status == 429 {
                ClientPresentation::RATE_LIMIT
            } else {
                ClientPresentation::UNAVAILABLE
            };
        }
        _ => {}
    }
    // 2) 上游 HTTP 429 一律限流档：优先于 kind 的 Quota 判定 —— 429 是
    //    明确的限流信号，配额 / 余额耗尽走的是非 429 状态。
    if error.status_code == 429 {
        return ClientPresentation::RATE_LIMIT;
    }
    // 3) 转发链内部已判过的路由 kind。
    if let Some(decision) = &error.routing_error {
        if let Some(presentation) = from_kind(decision.kind) {
            return presentation;
        }
    }
    // 4) 证据重判：复用 error_policy 的证据表（code / upstream_code /
    //    message），与内部重试决策同一套判据，不另维护模式表。
    let class = evidence::gateway_class(error);
    let body = evidence::detail(error);
    let code = evidence::machine_code(&body);
    let status = u16::try_from(error.status_code).unwrap_or(500);
    if let Some(presentation) = from_kind(evidence::kind("", &class, status, &code, &body)) {
        return presentation;
    }
    // 5) 内容文案窄判：证据表对英文 Inappropriate 拒绝、中文内容敏感
    //    文案没有文本规则，而这两类恰是任务规格点名的内容拒绝形态。
    //    只在前面的结构化信号都没判出档位时才看文案，避免压过强信号。
    if looks_like_content_refusal(&error.message) {
        return ClientPresentation::CONTENT;
    }
    // 6) 状态兜底：凭据 / 权限 / 配额类 4xx 归账号侧，其余（含 5xx 与
    //    一切未分类上游错误）归上游错误档（映射表第 5 条）。
    match error.status_code {
        401 | 402 | 403 => ClientPresentation::UNAVAILABLE,
        _ => ClientPresentation::UPSTREAM_ERROR,
    }
}

/// 路由 / 证据 kind 到客户端档位的映射。返回 None = 该 kind 在客户端
/// 档位里没有对应项，继续往下判（最终按未分类兜底）。
fn from_kind(kind: ErrorKind) -> Option<ClientPresentation> {
    Some(match kind {
        ErrorKind::Content => ClientPresentation::CONTENT,
        ErrorKind::RateLimit => ClientPresentation::RATE_LIMIT,
        // Balance / Auth / Unsupported（含「模型权限未取得」的
        // account_model_unavailable 一类）都是账号侧失败。
        ErrorKind::Balance | ErrorKind::Auth | ErrorKind::Unsupported => {
            ClientPresentation::UNAVAILABLE
        }
        // Quota 到这里时状态已不是 429（429 在 classify 前段已判限流），
        // 是配额 / 余额耗尽，归账号侧。
        ErrorKind::Quota => ClientPresentation::UNAVAILABLE,
        ErrorKind::Transient => ClientPresentation::UPSTREAM_ERROR,
        // BadRequest 多为上游判定的请求问题（如上下文超长）：客户端
        // 档位里没有「请求错误透传」这一档，按映射表第 5 条当未分类
        // 处理。不在这里自作主张另设档位。
        ErrorKind::BadRequest | ErrorKind::Unknown => return None,
    })
}

/// 内容拒绝的文案特征（小写匹配）。只收录任务规格点名、各家上游
/// 实际在用的拒绝文案形态；结构化信号（会话分类 / 机器码）永远优先
/// 于这里，这里只兜它们的漏网形态。
fn looks_like_content_refusal(message: &str) -> bool {
    let lower = message.to_lowercase();
    lower.contains("inappropriate")
        || lower.contains("content_filter")
        || lower.contains("content policy")
        || message.contains("内容可能包含敏感信息")
        || message.contains("内容敏感")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::core::providers::adapter::UpstreamErrorClass;
    use serde_json::Value;

    /// 归一化后 payload 的字符串形态，专供「不泄露」断言全文扫描。
    fn payload_text(error: &GatewayError) -> String {
        error.payload().to_string()
    }

    /// 断言客户端可见层不含任何上游信息：上游名、业务码、原文片段、
    /// 内部术语都不许出现。
    fn assert_no_leak(error: &GatewayError, forbidden: &[&str]) {
        let text = payload_text(error);
        for needle in forbidden {
            assert!(
                !text.contains(needle),
                "客户端 payload 泄露了 {needle:?}：{text}"
            );
        }
    }

    /// 断言呈现档位与固定四字段形态（message / type / code 之外无他）。
    fn assert_presentation(error: &GatewayError, expected: ClientPresentation) {
        let presentation = error
            .client_presentation
            .expect("上游来源错误必须挂上归一化呈现");
        assert_eq!(presentation, expected);
        assert_eq!(error.http_status().as_u16(), expected.status as u16);
        let payload = error.payload();
        let fields = payload["error"].as_object().expect("error 对象");
        assert_eq!(fields.len(), 3, "归一化 payload 只能有三字段：{payload}");
        assert_eq!(fields["message"], Value::String(expected.message.to_string()));
        assert_eq!(fields["type"], Value::String(expected.error_type.to_string()));
        assert_eq!(fields["code"], Value::String(expected.code.to_string()));
    }

    #[test]
    fn content_refusal_via_class_is_normalized_and_keeps_internal_original() {
        // 华为形态：适配器已判 ContentBlocked，message 是上游原文，带 81011。
        let mut error = GatewayError::with_status(
            400,
            "上游返回 400: 抱歉，我无法提供相关内容，请调整后重试",
        )
        .upstream_code(81011);
        error.conversation_class = Some(UpstreamErrorClass::ContentBlocked {
            status: 400,
            message: error.message.clone(),
            upstream_code: Some(81011),
        });
        let error = normalize_client_presentation(error);
        assert_presentation(&error, ClientPresentation::CONTENT);
        assert_no_leak(&error, &["81011", "抱歉", "上游", "华为", "huawei"]);
        // 内部字段原样保留：日志与排障读的仍是上游原文与原始状态。
        assert!(error.message.contains("抱歉，我无法提供"));
        assert_eq!(error.status_code, 400);
        assert_eq!(error.upstream_code, Some(81011));
    }

    #[test]
    fn content_refusal_via_upstream_code_81011_without_class() {
        // 漏网形态：没有会话分类，只有 81011 业务码。
        let error = GatewayError::with_status(400, "上游返回 400: request rejected")
            .upstream_code(81011);
        let error = normalize_client_presentation(error);
        assert_presentation(&error, ClientPresentation::CONTENT);
        assert_no_leak(&error, &["81011", "request rejected"]);
    }

    #[test]
    fn content_refusal_via_english_inappropriate_text() {
        // 小浣熊形态：英文 Inappropriate 拒绝文案、无分类无业务码，
        // 靠「上游返回」前缀确认来源、靠文案窄判进内容档。
        let error = GatewayError::with_status(
            400,
            "上游返回 400: Inappropriate input rejected by raccoon safety check",
        );
        let error = normalize_client_presentation(error);
        assert_presentation(&error, ClientPresentation::CONTENT);
        assert_no_leak(&error, &["Inappropriate", "raccoon", "上游"]);
    }

    #[test]
    fn banned_account_is_unavailable_not_leaking_tm_code() {
        // 封号形态：TM.00001005、无现成分类，403 状态兜底进账号侧档。
        let mut error = GatewayError::with_status(
            403,
            "上游返回 403: TM.00001005 account is banned",
        );
        error.conversation_class = Some(UpstreamErrorClass::Fatal {
            status: 403,
            message: error.message.clone(),
            upstream_code: None,
        });
        let error = normalize_client_presentation(error);
        assert_presentation(&error, ClientPresentation::UNAVAILABLE);
        assert_eq!(error.http_status().as_u16(), 503);
        assert_no_leak(&error, &["TM.00001005", "banned", "上游", "账号"]);
        // 内部状态仍是上游的 403，只有呈现状态变 503。
        assert_eq!(error.status_code, 403);
    }

    #[test]
    fn token_expired_class_is_unavailable() {
        let mut error = GatewayError::with_status(401, "上游返回 401: token expired");
        error.conversation_class = Some(UpstreamErrorClass::TokenExpired {
            message: error.message.clone(),
        });
        let error = normalize_client_presentation(error);
        assert_presentation(&error, ClientPresentation::UNAVAILABLE);
        assert_no_leak(&error, &["token expired", "上游"]);
    }

    #[test]
    fn model_permission_missing_is_unavailable_via_evidence() {
        // 「模型权限尚未取得」形态：机器码 account_model_unavailable
        // 经证据表判 Unsupported → 账号侧档。
        let mut error = GatewayError::with_status(403, "上游返回 403: 模型权限尚未取得")
            .with_code("account_model_unavailable");
        error.conversation_class = Some(UpstreamErrorClass::Fatal {
            status: 403,
            message: error.message.clone(),
            upstream_code: None,
        });
        let error = normalize_client_presentation(error);
        assert_presentation(&error, ClientPresentation::UNAVAILABLE);
        assert_no_leak(&error, &["account_model_unavailable", "模型权限", "上游"]);
    }

    #[test]
    fn credential_convergence_product_is_unavailable() {
        // converge_upstream_credential_error 的产物码：凭据失效。
        let error = GatewayError::with_status(502, "上游凭据不可用，已停止向该提供商发送请求")
            .with_code("upstream_credential_unavailable");
        let error = normalize_client_presentation(error);
        assert_presentation(&error, ClientPresentation::UNAVAILABLE);
        assert_no_leak(&error, &["upstream_credential_unavailable", "凭据", "提供商"]);
    }

    #[test]
    fn upstream_429_is_rate_limit() {
        let mut error = GatewayError::with_status(429, "上游返回 429: too many requests");
        error.conversation_class = Some(UpstreamErrorClass::QuotaLimited {
            status: 429,
            message: error.message.clone(),
            upstream_code: None,
            reset_at: None,
        });
        let error = normalize_client_presentation(error);
        assert_presentation(&error, ClientPresentation::RATE_LIMIT);
        assert_no_leak(&error, &["too many requests", "上游"]);
    }

    #[test]
    fn quota_exhausted_non_429_is_unavailable() {
        // 非 429 形态的配额耗尽（workbuddy 6004 挂在 200 状态上的形态）：
        // QuotaLimited 但状态不是 429 → 账号侧档，不是限流档。
        let mut error = GatewayError::with_status(200, "上游返回 200: 额度已用完")
            .upstream_code(6004);
        error.conversation_class = Some(UpstreamErrorClass::QuotaLimited {
            status: 200,
            message: error.message.clone(),
            upstream_code: Some(6004),
            reset_at: None,
        });
        let error = normalize_client_presentation(error);
        assert_presentation(&error, ClientPresentation::UNAVAILABLE);
        assert_no_leak(&error, &["6004", "额度已用完"]);
    }

    #[test]
    fn upstream_5xx_is_upstream_error() {
        let error = GatewayError::with_status(502, "上游返回 502: Bad Gateway from loomy");
        let error = normalize_client_presentation(error);
        assert_presentation(&error, ClientPresentation::UPSTREAM_ERROR);
        assert_no_leak(&error, &["loomy", "Bad Gateway", "上游"]);
    }

    #[test]
    fn provider_flavored_code_is_normalized_and_stripped() {
        // 生产实测样本的形态：code 带 provider 名（loomy_upstream），
        // message 是上游原文，upstream_code 是上游状态。
        let error = GatewayError::with_status(400, "上游返回 400: 内容可能包含敏感信息，无法处理，请调整后重试")
            .with_code("loomy_upstream")
            .upstream_code(400);
        let error = normalize_client_presentation(error);
        assert_presentation(&error, ClientPresentation::CONTENT);
        assert_no_leak(&error, &["loomy", "敏感信息", "upstream_code"]);
    }

    #[test]
    fn unclassified_upstream_error_falls_back_to_upstream_error() {
        // 未分类兜底：有上游信号（会话分类 Fatal）、状态与文案都不在
        // 任何已知形态里 → 按映射表第 5 条归 502 档。
        let mut error = GatewayError::with_status(418, "上游返回 418: mysterious teapot condition");
        error.conversation_class = Some(UpstreamErrorClass::Fatal {
            status: 418,
            message: error.message.clone(),
            upstream_code: None,
        });
        let error = normalize_client_presentation(error);
        assert_presentation(&error, ClientPresentation::UPSTREAM_ERROR);
        assert_no_leak(&error, &["teapot", "上游"]);
    }

    #[test]
    fn native_response_passthrough_is_preserved() {
        // custom provider 同协议直透是透明代理契约（回归矩阵钉死逐字节
        // 透传）：带 native_response 的错误整体豁免归一化，透传体与
        // 原始状态原样保留。
        let mut error = GatewayError::with_status(400, "上游返回 400: original detail");
        error.native_response = Some((
            crate::server::core::protocol::native::WireProtocol::Anthropic,
            serde_json::json!({ "type": "error", "error": { "type": "invalid_request_error", "message": "original detail" } }),
            axum::http::HeaderMap::new(),
        ));
        let error = normalize_client_presentation(error);
        assert!(error.client_presentation.is_none());
        assert!(error.native_response.is_some());
        assert_eq!(error.http_status().as_u16(), 400);
    }

    #[test]
    fn gateway_own_errors_are_not_normalized() {
        // 网关自产错误没有任何上游信号：原样保留（文案与机器码是约定）。
        let error = GatewayError::with_status(404, "模型不存在或未启用")
            .with_code("model_not_found");
        let error = normalize_client_presentation(error);
        assert!(error.client_presentation.is_none());
        assert_eq!(error.http_status().as_u16(), 404);
        assert!(payload_text(&error).contains("模型不存在或未启用"));

        let error = GatewayError::bad_request("请求参数缺失: model");
        let error = normalize_client_presentation(error);
        assert!(error.client_presentation.is_none());
        assert_eq!(error.http_status().as_u16(), 400);
    }

    #[test]
    fn local_semantic_statuses_are_not_normalized() {
        // 499 / 556 是本地语义状态：哪怕带着上游信号也不归一化。
        for status in [499, 556] {
            let mut error = GatewayError::with_status(status, "上游返回 500: boom");
            error.conversation_class = Some(UpstreamErrorClass::Fatal {
                status: 500,
                message: error.message.clone(),
                upstream_code: None,
            });
            let error = normalize_client_presentation(error);
            assert!(error.client_presentation.is_none(), "状态 {status} 不应被归一化");
            assert_eq!(error.http_status().as_u16(), status as u16);
        }
    }

    #[test]
    fn kind_mapping_covers_all_variants() {
        assert_eq!(from_kind(ErrorKind::Content), Some(ClientPresentation::CONTENT));
        assert_eq!(from_kind(ErrorKind::RateLimit), Some(ClientPresentation::RATE_LIMIT));
        assert_eq!(from_kind(ErrorKind::Balance), Some(ClientPresentation::UNAVAILABLE));
        assert_eq!(from_kind(ErrorKind::Auth), Some(ClientPresentation::UNAVAILABLE));
        assert_eq!(from_kind(ErrorKind::Unsupported), Some(ClientPresentation::UNAVAILABLE));
        assert_eq!(from_kind(ErrorKind::Quota), Some(ClientPresentation::UNAVAILABLE));
        assert_eq!(from_kind(ErrorKind::Transient), Some(ClientPresentation::UPSTREAM_ERROR));
        assert_eq!(from_kind(ErrorKind::BadRequest), None);
        assert_eq!(from_kind(ErrorKind::Unknown), None);
    }
}
