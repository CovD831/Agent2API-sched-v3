//! raccoon_guard 合成数据自测（不连库、不碰真实凭据）。
use super::*;

fn cfg() -> RaccoonGuardConfig {
    RaccoonGuardConfig::default()
}

#[test]
fn jitter_is_deterministic_and_bounded() {
    let c = cfg();
    let a = periodic_jitter_ms(&c, "raccoon-account-aaa", 7);
    let b = periodic_jitter_ms(&c, "raccoon-account-aaa", 7);
    assert_eq!(a, b);
    assert!(a >= 0 && a < c.periodic_jitter_max_ms);
    // 抖动上限必须小于陈旧阈值一半（R4 兼容约束）
    assert!(c.periodic_jitter_max_ms < c.stale_after_ms / 2);
    let p1 = phase_offset_ms(&c, "raccoon-account-aaa");
    let p2 = phase_offset_ms(&c, "raccoon-account-bbb");
    assert!(p1 >= 0 && p1 < c.phase_spread_ms);
    assert!(p2 >= 0 && p2 < c.phase_spread_ms);
}

#[test]
fn rhythm_burst_then_rest() {
    let c = cfg();
    let mut st = RhythmState::new();
    let acct = "raccoon-account-aaa";
    // 爆发窗内首发通过并推进爆发窗起点
    rhythm_advance(&c, &mut st, 1_000);
    assert_eq!(rhythm_decide(&c, Cohort::Untagged, &st, acct, 1_000), RhythmDecision::Allowed);
    rhythm_record_attempt(&mut st, 1_000);
    // 间隔太近 → TooSoon
    match rhythm_decide(&c, Cohort::Untagged, &st, acct, 1_500) {
        RhythmDecision::TooSoon { wait_ms } => assert!(wait_ms > 0),
        other => panic!("expected TooSoon, got {other:?}"),
    }
    // 爆发窗满 → 进休息窗 → 零 attempt
    let after_burst = 1_000 + c.burst_window_ms + 1;
    rhythm_advance(&c, &mut st, after_burst);
    assert_eq!(st.phase, RhythmPhase::Rest);
    match rhythm_decide(&c, Cohort::Untagged, &st, acct, after_burst) {
        RhythmDecision::Resting { until_ms } => assert_eq!(until_ms, after_burst + c.rest_window_ms),
        other => panic!("expected Resting, got {other:?}"),
    }
    // 休息到期 → 回爆发
    let after_rest = after_burst + c.rest_window_ms;
    rhythm_advance(&c, &mut st, after_rest);
    assert_eq!(st.phase, RhythmPhase::Burst);
    assert_eq!(
        rhythm_decide(&c, Cohort::Untagged, &st, acct, after_rest + 10_000),
        RhythmDecision::Allowed
    );
}

#[test]
fn rhythm_ceiling_by_cohort() {
    let c = cfg();
    let acct = "raccoon-account-ccc";
    let mut st = RhythmState::new();
    // 低天花板 30 次/小时：灌满后被拦
    for i in 0..30i64 {
        st.attempt_log.push(10_000 + i);
    }
    assert_eq!(
        rhythm_decide(&c, Cohort::LowCeiling, &st, acct, 20_000),
        RhythmDecision::CeilingReached
    );
    // 高天花板 60：同量放行（间隔另计，这里 last_attempt 为 0 不触发 TooSoon）
    assert_eq!(rhythm_decide(&c, Cohort::HighCeiling, &st, acct, 20_000), RhythmDecision::Allowed);
}

#[test]
fn restriction_signature_detection() {
    assert!(detect_restriction(r#"{"code":200109,"msg":"账号已临时限制使用"}"#));
    assert!(detect_restriction("模型调用功能已暂时受限，请稍后再试"));
    assert!(!detect_restriction(r#"{"code":0,"data":{}}"#));
    assert!(!detect_restriction("积分余额不足"));
}

#[test]
fn restricted_blocks_then_probes() {
    let c = cfg();
    let t0 = 1_000_000i64;
    let mut st = RestrictedState::new(&c, t0);
    // 受限期内零 attempt
    assert_eq!(
        restricted_decide(&c, Some(&st), t0 + 60_000),
        RestrictedDecision::Blocked { until_ms: t0 + c.restricted_default_ms }
    );
    // 到期进试探
    let t1 = t0 + c.restricted_default_ms;
    assert_eq!(restricted_decide(&c, Some(&st), t1), RestrictedDecision::Probe);
    for i in 0..c.probe_quota {
        restricted_record_probe(&c, &mut st, t1 + i64::from(i) * 1_000);
    }
    // 配额用尽 → 等下一试探窗
    match restricted_decide(&c, Some(&st), t1 + 5_000) {
        RestrictedDecision::ProbeExhausted { .. } => {}
        other => panic!("expected ProbeExhausted, got {other:?}"),
    }
    // 下一试探窗恢复放行
    assert_eq!(
        restricted_decide(&c, Some(&st), t1 + c.probe_window_ms + 1),
        RestrictedDecision::Probe
    );
    // 无状态恒 Clear
    assert_eq!(restricted_decide(&c, None, t1), RestrictedDecision::Clear);
}

#[test]
fn share_gate_narrows_and_recovers() {
    let c = cfg();
    let mut gate = ShareGate::new();
    let t0 = 10_000_000i64;
    assert_eq!(gate.effective_cap_pct(&c, t0), 70);
    // 1h 内 5 次 200109 → 收窄到 30
    for i in 0..5i64 {
        gate.record_event(t0 + i * 1_000);
    }
    assert_eq!(gate.effective_cap_pct(&c, t0 + 10_000), 30);
    assert!(gate.narrowed);
    // 事件滑出 1h 窗后开始计时，连续 2h 低于阈值才恢复
    let t1 = t0 + 3_600_000 + 60_000;
    assert_eq!(gate.effective_cap_pct(&c, t1), 30);
    assert_eq!(gate.effective_cap_pct(&c, t1 + c.health_recover_ms + 1), 70);
    assert!(!gate.narrowed);
    // 份额判定边界
    assert!(share_allows(70, 69, 100));
    assert!(!share_allows(70, 70, 100));
    assert!(share_allows(70, 5, 0));
}

#[test]
fn stale_balance_rules() {
    let c = cfg();
    let now = 10_000_000i64;
    assert_eq!(balance_freshness(&c, Some(now - 60_000), now), BalanceFreshness::Fresh);
    assert_eq!(
        balance_freshness(&c, Some(now - c.stale_after_ms - 1), now),
        BalanceFreshness::Stale
    );
    assert_eq!(balance_freshness(&c, None, now), BalanceFreshness::Unknown);
    assert!(freshness_rank(BalanceFreshness::Fresh) < freshness_rank(BalanceFreshness::Stale));
    // 组合排序键：陈旧号排在新鲜号之后（R4 优先于 R2 种数）
    assert!(candidate_key(BalanceFreshness::Fresh, 9) < candidate_key(BalanceFreshness::Stale, 0));
    assert!(candidate_key(BalanceFreshness::Fresh, 1) < candidate_key(BalanceFreshness::Fresh, 3));
    // 刷新成功率告警：样本不足不报；跌破阈值才报
    assert!(!refresh_health_alert(&c, 0, 5));
    assert!(refresh_health_alert(&c, 4, 20));
    assert!(!refresh_health_alert(&c, 18, 20));
}

#[test]
fn variety_prefers_fewer_models() {
    assert_eq!(variety_order(1, 3), Ordering::Less);
    assert_eq!(variety_order(3, 1), Ordering::Greater);
    assert_eq!(variety_order(2, 2), Ordering::Equal);
}

#[test]
fn cohort_reporting() {
    let samples = vec![
        AttemptSample { cohort: Cohort::LowCeiling, restricted_hit: false, attempts_prev_hour: 0, models_prev_day: 0 },
        AttemptSample { cohort: Cohort::LowCeiling, restricted_hit: true, attempts_prev_hour: 28, models_prev_day: 1 },
        AttemptSample { cohort: Cohort::HighCeiling, restricted_hit: false, attempts_prev_hour: 0, models_prev_day: 0 },
        AttemptSample { cohort: Cohort::HighCeiling, restricted_hit: true, attempts_prev_hour: 57, models_prev_day: 2 },
    ];
    let report = cohort_report(&samples);
    let low = &report[&Cohort::LowCeiling];
    assert_eq!(low.attempts, 2);
    assert_eq!(low.restrictions, 1);
    assert_eq!(low.restriction_profiles, vec![(28, 1)]);
    let high = &report[&Cohort::HighCeiling];
    assert_eq!(high.attempts, 2);
    assert_eq!(high.restriction_profiles, vec![(57, 2)]);
    assert_eq!(Cohort::parse("low-ceiling"), Cohort::LowCeiling);
    assert_eq!(Cohort::parse("whatever"), Cohort::Untagged);
}
