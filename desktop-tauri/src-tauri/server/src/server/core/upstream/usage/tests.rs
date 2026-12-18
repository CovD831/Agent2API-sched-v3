use super::*;

mod usage_extraction {
    //! usage 旁路提取的字段口径（别名表与「第一个正数」的缘由见模块头部）。

    use serde_json::json;

    use super::*;

    /// 废值必须让位给下一个别名 —— **旧实现在这条上会红**。
    ///
    /// 一手形态：嵌套的 `prompt_tokens_details.cached_tokens` 恒 0、真值在顶层的
    /// `cache_read_input_tokens` 上。旧写法是 `.and_then(嵌套).or_else(顶层)`，
    /// 一命中就短路，于是整条请求的缓存用量记成 0；而 0 不是「缺值」而是
    /// 「这家缓存没生效」的读数（报表的命中率列直接归零），比少记一项更难查。
    #[test]
    fn a_zero_nested_value_yields_to_the_real_top_level_alias() {
        let usage = json!({
            "prompt_tokens": 1200,
            "completion_tokens": 300,
            "total_tokens": 1500,
            "prompt_tokens_details": { "cached_tokens": 0 },
            "cache_read_input_tokens": 4800,
        });
        let tokens = extract_usage(&usage).expect("对象就该出值");
        assert_eq!(4800, tokens.cache_read, "嵌套那份是废值，不该当「命中 0」用掉");
        assert_eq!(1200, tokens.prompt, "其余三项照常");
    }

    /// 字符串与浮点形态都要认（`"34"`、`12.0`）。
    #[test]
    fn string_and_float_shapes_are_read() {
        let usage = json!({
            "prompt_tokens": "34",
            "completion_tokens": 12.0,
            "input_tokens_details": { "cached_tokens": "7" },
        });
        let tokens = extract_usage(&usage).expect("对象就该出值");
        assert_eq!(34, tokens.prompt, "字符串数字要落数");
        assert_eq!(12, tokens.completion, "12.0 这类浮点截断成 12");
        assert_eq!(46, tokens.total, "total 缺值时按 prompt + completion 补");
        assert_eq!(7, tokens.cache_read, "驼峰/浮点之外的容器键也走同一张别名表");
    }

    /// 非正值（0 与负数）都当废值：不写进聚合，也不占住别名表。
    #[test]
    fn non_positive_values_do_not_speak_and_do_not_mask() {
        let usage = json!({
            "prompt_tokens": 90,
            "completion_tokens": -5,
            "total_tokens": 0,
            "cache_read_tokens": -12,
        });
        let tokens = extract_usage(&usage).expect("对象就该出值");
        assert_eq!(0, tokens.completion, "负的输出去落 0，别把负数带进聚合");
        assert_eq!(90, tokens.total, "total 为 0 是废值，回落 prompt + completion");
        assert_eq!(0, tokens.cache_read, "负的命中同样是废值");

        let masked = json!({
            "prompt_tokens": 90,
            "completion_tokens": 10,
            "cache_read_tokens": -12,
            "cached_tokens": 33,
        });
        assert_eq!(33, extract_usage(&masked).unwrap().cache_read, "废值不许扮演「有值」");
    }

    /// 反空跑：两项**都是正数**时按别名表的顺序取第一项，不是求和也不是取末位。
    #[test]
    fn two_positive_aliases_do_not_add_up() {
        let usage = json!({
            "prompt_tokens": 100,
            "input_tokens": 999,
            "cache_read_tokens": 40,
            "cached_tokens": 77,
        });
        let tokens = extract_usage(&usage).expect("对象就该出值");
        assert_eq!(100, tokens.prompt, "标准写法在前，别把别名加上去");
        assert_eq!(77, tokens.cache_read, "按表序取第一项正的，不相加");
    }

    /// 驼峰形态与标准形态同一张表；真值不会被同容器里的废值挡掉。
    #[test]
    fn camel_case_aliases_and_container_precedence() {
        let usage = json!({
            "inputTokens": 500,
            "outputTokens": 20,
            "totalTokens": 610,
            "input_tokens_details": { "cached_tokens": 0 },
            "prompt_tokens_details": { "cacheReadTokens": 300 },
        });
        let tokens = extract_usage(&usage).expect("对象就该出值");
        assert_eq!(500, tokens.prompt, "驼峰的 inputTokens 就是 prompt");
        assert_eq!(20, tokens.completion);
        assert_eq!(610, tokens.total, "读的是 totalTokens，不是兜底加出来的 520");
        assert_eq!(300, tokens.cache_read, "容器内同样按「第一个正数」挑");
    }

    /// 非对象仍是一个都不记（None 由调用侧直接跳过上报）。
    #[test]
    fn a_non_object_usage_reports_nothing() {
        assert!(extract_usage(&json!(null)).is_none());
        assert!(extract_usage(&json!("34")).is_none());
        assert!(extract_usage(&json!([1, 2])).is_none());
        assert_eq!(
            Some(UsageTokens::default()),
            extract_usage(&json!({})),
            "空对象也要出值：None 与「全 0」在调用侧是两条不同分支"
        );
    }
}

mod body_bytes_observation {
    //! 发出量这条观测的采集侧（存储侧的透传见 `request_stats::record` 与 `api::pipeline`）。

    use super::*;

    #[test]
    fn the_body_bytes_observation_lands_on_the_latest_attempt() {
        let telemetry = RequestTelemetry::new();
        telemetry.note_attempt_body_bytes(123);
        assert!(
            telemetry.snapshot().attempts_detail.is_empty(),
            "没有起头时不该凭空多一条明细（本地就拒的请求根本没有发出量）"
        );
        telemetry.note_attempt_started("codearts", "GT-a");
        telemetry.note_attempt_body_bytes(6_372_244);
        telemetry.note_attempt_started("workbuddy", "wb-1");
        telemetry.note_attempt_body_bytes(1_024);
        let details = telemetry.snapshot().attempts_detail;
        assert_eq!(2, details.len());
        assert_eq!(
            Some(6_372_244),
            details[0].body_bytes,
            "第一轮记下的是第一轮真实发出去的字节（串行就等于假归因）"
        );
        assert_eq!(Some(1_024), details[1].body_bytes);
        telemetry.note_attempt_body_bytes(-5);
        assert_eq!(Some(0), telemetry.snapshot().attempts_detail[1].body_bytes);
    }
}

mod model_gate_wiring {
    use super::*;
    use crate::server::core::governance::GovernanceEngine;

    fn telemetry_for(wire: &str, account: &str, gov: &Arc<GovernanceEngine>) -> RequestTelemetry {
        let telemetry = RequestTelemetry::new();
        telemetry.set_governance(gov.clone());
        telemetry.note_attempt(Some(account), "测试账号", "loomy");
        telemetry.note_attempt_started("loomy", "测试账号");
        telemetry.note_upstream_model(wire);
        telemetry
    }

    #[test]
    fn substitution_is_reported_once_per_attempt_and_lands_in_detail() {
        let gov = Arc::new(GovernanceEngine::new(None));
        let telemetry = telemetry_for("glm-5.3", "acct-gate-usage-a", &gov);
        let text = telemetry.check_response_model("spark-x2.6-low").expect("偷换应返回错误文案");
        assert!(text.contains("上游返回模型不符"), "文案形态：{text}");
        assert!(telemetry.check_response_model("spark-x2.6-low").is_none());
        let snapshot = telemetry.snapshot();
        let notice = snapshot
            .attempts_detail
            .last()
            .and_then(|detail| detail.notice.clone())
            .unwrap_or_default();
        assert!(notice.contains("上游返回模型不符"), "明细提示应含门控文案，实际：{notice}");
    }

    #[test]
    fn matching_model_is_silent() {
        let gov = Arc::new(GovernanceEngine::new(None));
        let telemetry = telemetry_for("glm-5.3", "acct-gate-usage-b", &gov);
        assert!(telemetry.check_response_model("glm-5.3").is_none());
    }

    #[test]
    fn five_substitutions_stash_a_quarantine_decision() {
        let gov = Arc::new(GovernanceEngine::new(None));
        let account = "acct-gate-usage-c";
        for _ in 0..5 {
            let telemetry = telemetry_for("glm-5.3", account, &gov);
            assert!(telemetry.check_response_model("spark-x2.6-low").is_some());
        }
        let drained = gov.drain_quarantine();
        let mine: Vec<_> = drained.iter().filter(|(id, _)| id == account).collect();
        assert_eq!(mine.len(), 1, "5 次偷换后应暂存一条隔离决定");
        assert_eq!(mine[0].1.substitutions, 5);
    }
}

mod account_health_wiring {
    use super::*;
    use crate::server::core::governance::GovernanceEngine;

    fn telemetry_for(account: &str, provider: &str, gov: &Arc<GovernanceEngine>) -> RequestTelemetry {
        let telemetry = RequestTelemetry::new();
        telemetry.set_governance(gov.clone());
        telemetry.note_attempt(Some(account), "测试账号", provider);
        telemetry.note_attempt_started(provider, "测试账号");
        telemetry
    }

    #[test]
    fn a_finished_attempt_feeds_the_rate_window_once() {
        let gov = Arc::new(GovernanceEngine::new(None));
        let account = "acct-health-wire-a";
        let telemetry = telemetry_for(account, "loomy", &gov);
        telemetry.finish_last_attempt(Some(200), None);
        telemetry.finish_last_attempt(Some(200), None);
        let now = logging::now_ms();
        let acc_val = serde_json::json!({ "id": account, "provider": "loomy", "enabled": true });
        assert!(!gov.is_rate_capped(&acc_val, now));
        for _ in 0..29 {
            gov.account_health.record_attempt(account, now, Some(10), false);
        }
        assert!(gov.is_rate_capped(&acc_val, now), "1 telemetry attempt + 29 = 30 rate limit");
    }

    #[test]
    fn out_of_scope_provider_is_not_fed() {
        let gov = Arc::new(GovernanceEngine::new(None));
        let account = "acct-health-wire-b";
        let telemetry = telemetry_for(account, "codearts", &gov);
        telemetry.finish_last_attempt(Some(200), None);
        let acc_val = serde_json::json!({ "id": account, "provider": "loomy", "enabled": true });
        let now = logging::now_ms();
        for _ in 0..29 {
            gov.account_health.record_attempt(account, now, Some(10), false);
        }
        assert!(!gov.is_rate_capped(&acc_val, now), "out-of-scope attempt must not enter rate window");
    }

    #[test]
    fn crossing_the_threshold_via_telemetry_stashes_a_cooldown() {
        let gov = Arc::new(GovernanceEngine::new(None));
        let account = "acct-health-wire-c";
        let now = logging::now_ms();
        for i in 0..19 {
            gov.account_health.record_attempt(
                account,
                now - (19 - i) * 1000,
                Some(45_000),
                false,
            );
        }
        let telemetry = telemetry_for(account, "loomy", &gov);
        telemetry.finish_last_attempt(Some(200), None);
        let drained = gov.drain_ready_cooldowns(|_| true);
        let mine: Vec<_> = drained.iter().filter(|(id, _)| id == account).collect();
        assert_eq!(mine.len(), 1, "达阈值后应暂存一条冷却决定");
        assert_eq!(mine[0].1.samples, 20);
        let snapshot = telemetry.snapshot();
        let notice = snapshot
            .attempts_detail
            .last()
            .and_then(|detail| detail.notice.clone())
            .unwrap_or_default();
        assert!(notice.contains("将进入冷却"), "明细提示应含冷却文案，实际：{notice}");
    }

    #[test]
    fn note_first_frame_preserves_attempt_frt_through_completion() {
        let gov = Arc::new(GovernanceEngine::new(None));
        let account = "acct-health-frt-first-frame";
        let telemetry = telemetry_for(account, "loomy", &gov);
        std::thread::sleep(std::time::Duration::from_millis(15));
        telemetry.note_first_frame();
        let first_resp = telemetry
            .snapshot()
            .attempts_detail
            .last()
            .and_then(|d| d.response_at)
            .expect("note_first_frame 必须记录本轮 attempt.response_at");
        std::thread::sleep(std::time::Duration::from_millis(20));
        telemetry.finish_last_attempt(Some(200), None);
        let final_resp = telemetry
            .snapshot()
            .attempts_detail
            .last()
            .and_then(|d| d.response_at);
        assert_eq!(
            final_resp,
            Some(first_resp),
            "聚合结束时的 finish_last_attempt 不得覆盖首帧 response_at"
        );
    }

    #[test]
    fn note_first_frame_then_midstream_error_does_not_mark_no_response() {
        let gov = Arc::new(GovernanceEngine::new(None));
        let account = "acct-health-midstream-err";
        let now = logging::now_ms();
        for i in 0..14 {
            gov.account_health.record_attempt(account, now - (20 - i) * 1000, Some(500), false);
        }
        for i in 14..19 {
            gov.account_health.record_attempt(account, now - (20 - i) * 1000, None, true);
        }
        let telemetry = telemetry_for(account, "loomy", &gov);
        telemetry.note_first_frame();
        telemetry.finish_last_attempt(Some(200), Some("流式传输中断"));
        let resp = telemetry
            .snapshot()
            .attempts_detail
            .last()
            .and_then(|d| d.response_at);
        assert!(resp.is_some(), "已收到首帧后中途报错应保留 response_at");
        let drained = gov.drain_ready_cooldowns(|_| true);
        assert!(
            drained.iter().all(|(id, _)| id != account),
            "已收到首帧的中断 attempt 不应计作 no_response 触发无首响冷却"
        );
    }

    #[test]
    fn http_429_does_not_mark_no_response_or_trigger_slow_cooldown() {
        let gov = Arc::new(GovernanceEngine::new(None));
        let account = "acct-health-429-prompt";
        let now = logging::now_ms();
        for i in 0..10 {
            gov.account_health
                .record_attempt(account, now - (20 - i) * 1000, Some(500), false);
        }
        for _ in 0..10 {
            let telemetry = telemetry_for(account, "loomy", &gov);
            telemetry.finish_last_attempt(Some(429), Some("上游返回 429: 模型服务当前繁忙，请稍候"));
        }
        let drained = gov.drain_ready_cooldowns(|_| true);
        assert!(
            drained.iter().all(|(id, _)| id != account),
            "HTTP 429 是明确的即时业务限流响应，不应计作 no_response 触发长尾/无首响冷却"
        );
        let acc_val = serde_json::json!({ "id": account, "provider": "loomy", "enabled": true });
        assert!(
            !gov.is_rate_capped(&acc_val, now),
            "10 次 200 + 10 次 429 合计 20 次未满 30 次上限"
        );
        for _ in 0..10 {
            gov.account_health.record_attempt(account, now, Some(10), false);
        }
        assert!(
            gov.is_rate_capped(&acc_val, now),
            "429 尝试仍应计入每分钟 rate_stamps 速率窗（20 + 10 = 30 触发限频）"
        );
    }

    #[test]
    fn http_403_moderation_does_not_mark_no_response() {
        let gov = Arc::new(GovernanceEngine::new(None));
        let account = "acct-health-403-mod";
        let now = logging::now_ms();
        for i in 0..14 {
            gov.account_health
                .record_attempt(account, now - (20 - i) * 1000, Some(500), false);
        }
        for _ in 0..8 {
            let telemetry = telemetry_for(account, "loomy", &gov);
            telemetry.finish_last_attempt(Some(403), Some("Input text may contain sensitive information."));
        }
        let drained = gov.drain_ready_cooldowns(|_| true);
        assert!(
            drained.iter().all(|(id, _)| id != account),
            "HTTP 403 内容审核拒绝不应计作 no_response"
        );
    }

    #[test]
    fn http_504_and_network_error_still_mark_no_response() {
        let gov = Arc::new(GovernanceEngine::new(None));
        let account = "acct-health-504-net";
        let now = logging::now_ms();
        for i in 0..14 {
            gov.account_health
                .record_attempt(account, now - (20 - i) * 1000, Some(500), false);
        }
        for (status, err) in [
            (Some(504), Some("gateway timeout")),
            (Some(504), Some("ttft deadline exceeded")),
            (Some(408), Some("request timeout")),
            (Some(408), Some("request timeout")),
            (None, Some("connection reset by peer")),
            (None, Some("tls handshake eof")),
        ] {
            let telemetry = telemetry_for(account, "loomy", &gov);
            telemetry.finish_last_attempt(status, err);
        }
        let drained = gov.drain_ready_cooldowns(|_| true);
        let mine: Vec<_> = drained.iter().filter(|(id, _)| id == account).collect();
        assert_eq!(mine.len(), 1, "504/408/传输层无状态错误达 30% 时仍应触发 no_response 冷却");
        assert_eq!(mine[0].1.no_response, 6);
    }
}
