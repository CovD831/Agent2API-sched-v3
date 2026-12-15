//! Cross-module integration & M1 regression tests for `GovernanceEngine`.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use chrono::{FixedOffset, TimeZone};
use serde_json::{json, Value};

use super::daily_cap::{DailyCapConfig, KEY_DAILY_CAP, LEGACY_KEY_DAILY_CAP};
use super::model_gate::GateVerdict;
use super::restriction_guard::Cohort;
use super::share_regulator::{ShareTargetConfig, KEY_SHARE_TARGET, LEGACY_KEY_SHARE_TARGET};
use super::sleep_shift::KEY_ACCOUNT_SLEEP_SHIFT;
use super::usage_rhythm::KEY_ACCOUNT_USAGE_RHYTHM;
use super::GovernanceEngine;
use crate::server::core::account_store::store_view::TestVisibleProvidersGuard;
use crate::server::core::account_store::AccountStore;
use crate::server::core::auth::AuthService;
use crate::server::core::beijing;
use crate::server::core::routing;
use crate::server::core::upstream::route_context::RequestRouting;
use crate::server::core::upstream::UpstreamService;
use crate::server::core::usage_records::{self, BalanceFact};
use crate::server::db::{schema, Db};
use crate::server::logging;
use crate::server::request_stats::{NewRequestEntry, RequestStats, Retention};

fn bj_ms(y: i32, m: u32, d: u32, hh: u32, mm: u32, ss: u32, millis: u32) -> i64 {
    let tz = FixedOffset::east_opt(8 * 3600).unwrap();
    tz.with_ymd_and_hms(y, m, d, hh, mm, ss)
        .single()
        .unwrap()
        .timestamp_millis()
        + i64::from(millis)
}

fn setup_store_and_service(
    db: Option<Db>,
    gov: Arc<GovernanceEngine>,
    accounts: &[(&str, &str, i64, bool)],
) -> (Option<tempfile::TempDir>, UpstreamService, Vec<String>) {
    let (dir, db_ref) = match db {
        Some(existing) => (None, existing),
        None => {
            let d = tempfile::tempdir().unwrap();
            let opened = Db::open(&d.path().join("gov-integ.db")).unwrap();
            (Some(d), opened)
        }
    };
    let store = AccountStore::with_db(Some(db_ref));
    let mut ids = Vec::with_capacity(accounts.len());
    for &(id_hint, provider, priority, enabled) in accounts {
        let added = store
            .plugin_upsert_account(
                id_hint,
                provider,
                id_hint,
                &json!({ "uid": id_hint, "accessToken": format!("at-{id_hint}") }),
                &json!({ "nickname": id_hint }),
                false,
            )
            .unwrap();
        let real_id = added["id"].as_str().unwrap().to_string();
        store
            .update_account(&real_id, &json!({ "priority": priority, "enabled": enabled }))
            .unwrap();
        ids.push(real_id);
    }
    let service = UpstreamService::with_governance(store.clone(), AuthService::for_store(store), gov);
    (dir, service, ids)
}

fn attach_cap_observer(stats: &RequestStats, gov: Arc<GovernanceEngine>) {
    stats.set_settled_observer(Some(Arc::new(
        move |provider, account_id, record_ts_ms, total_tokens, effective_tokens| {
            gov.note_settled_usage_with_effective(
                provider,
                account_id,
                record_ts_ms,
                total_tokens,
                effective_tokens,
                logging::now_ms(),
            );
        },
    )));
}

fn test_routing(service: &UpstreamService, model: &str) -> RequestRouting {
    let mut cfg =
        RequestRouting::capture_request(model, service.store_for_test(), &json!({}), None, true)
            .unwrap();
    cfg.settings.sticky = crate::server::config::StickyMode::Session;
    cfg.settings.strategy = crate::server::config::RouteStrategy::Order;
    cfg
}

#[test]
fn request_stats_record_with_limiter_observer_increments_once_per_terminal_id() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(&dir.path().join("u1-live.db")).unwrap();
    let now = logging::now_ms();
    db.with(|conn| {
        conn.execute(
            "INSERT INTO kv(key, value) VALUES (?1, '2')",
            rusqlite::params![LEGACY_KEY_DAILY_CAP],
        )
        .unwrap();
    });
    let gov = Arc::new(GovernanceEngine::new_at(Some(db.clone()), now));
    let stats = RequestStats::with_db(Some(db), Retention::default);
    attach_cap_observer(&stats, gov.clone());

    let make = |id: &str, status: i64, err: Option<&str>, is_test: bool| {
        let mut e = NewRequestEntry::new("glm-5.3", status);
        e.id = id.to_string();
        e.ts = Some(now);
        e.provider = Some("officeace".to_string());
        e.account_id = "oa-live-observer".to_string();
        e.error = err.map(str::to_string);
        e.is_test = is_test;
        e
    };

    // First real success + duplicate record_with_limiter on same ID + error/test traffic -> counts 1
    stats.record_with_limiter(make("live-1", 200, None, false), None);
    stats.record_with_limiter(make("live-1", 200, None, false), None);
    stats.record_with_limiter(make("live-err", 500, Some("upstream 500"), false), None);
    stats.record_with_limiter(make("live-stream-err", 200, Some("aborted"), false), None);
    stats.record_with_limiter(make("live-test", 200, None, true), None);

    let acc = json!({"id": "oa-live-observer", "provider": "officeace", "enabled": true});
    assert!(
        !gov.is_account_daily_capped(&acc, now),
        "only 1 unique settled success must not hit cap 2"
    );

    // Second unique settled success reaches cap=2 immediately via observer
    stats.record_with_limiter(make("live-2", 200, None, false), None);
    assert!(
        gov.is_account_daily_capped(&acc, now),
        "2nd unique settled success must trigger cap 2"
    );
}

#[test]
fn u1_acceptance_zero_fallback_and_sticky_behavior_across_fast_and_legacy() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::u1_acceptance_zero_fallback_and_sticky_behavior_across_fast_and_legacy"
        ),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["officeace"]);
            let now = logging::now_ms();
            let gov = Arc::new(GovernanceEngine::new_at(None, now));
            let (_dir, service, ids) = setup_store_and_service(
                None,
                gov.clone(),
                &[
                    ("oa-1", "officeace", 10, true),
                    ("oa-2", "officeace", 20, true),
                ],
            );
            let oa1 = ids[0].clone();
            let oa2 = ids[1].clone();
            let keys = routing::CooldownKeys::new("glm-5.3");
            let routing_cfg = test_routing(&service, "glm-5.3");

            // 1) cap=0 (disabled)
            gov.daily_cap
                .set_config_override_for_test(Some(DailyCapConfig::parse_kv_value(Some("0"))));
            let fast = service
                .try_select_fast_for_test(&["officeace"], &keys, &[], None, "sess-1", &routing_cfg)
                .expect("fast path should handle")
                .expect("cap=0 should pick oa");
            assert_eq!(fast.provider, "officeace");

            let legacy = service
                .select_target_account_sync_for_test(
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-1",
                    &routing_cfg,
                )
                .expect("legacy cap=0 should pick oa");
            assert_eq!(legacy.provider, "officeace");

            // 2) sticky migration + zero fallback when all capped
            gov.daily_cap
                .set_config_override_for_test(Some(DailyCapConfig::parse_kv_value(Some("300"))));
            gov.daily_cap.reset_tracker_for_test(now);
            service.bind_sticky_for_test("sess-a", "glm-5.3", &oa1, now, 3_600_000);
            service.bind_sticky_for_test("sess-b", "glm-5.3", &oa2, now, 3_600_000);

            gov.daily_cap.seed_count_for_test("officeace", &oa1, 300, now);

            let target_a = service
                .try_select_fast_for_test(&["officeace"], &keys, &[], None, "sess-a", &routing_cfg)
                .unwrap()
                .expect("should migrate to oa2");
            assert_eq!(target_a.account_id.as_deref(), Some(oa2.as_str()));

            let target_b = service
                .try_select_fast_for_test(&["officeace"], &keys, &[], None, "sess-b", &routing_cfg)
                .unwrap()
                .expect("sess-b keeps sticky oa2");
            assert_eq!(target_b.account_id.as_deref(), Some(oa2.as_str()));
            assert_eq!(target_b.sticky_hit(), Some(true));

            let legacy_a = service
                .select_target_account_sync_for_test(
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-a",
                    &routing_cfg,
                )
                .expect("legacy should migrate to oa2");
            assert_eq!(legacy_a.account_id.as_deref(), Some(oa2.as_str()));

            gov.daily_cap.seed_count_for_test("officeace", &oa2, 300, now);
            let fast_err = service
                .try_select_fast_for_test(&["officeace"], &keys, &[], None, "sess-b", &routing_cfg)
                .expect("fast path returns explicit 503")
                .err()
                .expect("must fail when all officeace capped");
            assert_eq!(fast_err.status_code, 503);
            assert_eq!(fast_err.code.as_deref(), Some("daily_cap_reached"));

            let legacy_err = service
                .select_target_account_sync_for_test(
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-b",
                    &routing_cfg,
                )
                .err()
                .expect("legacy must fail with zero fallback");
            assert_eq!(legacy_err.status_code, 503);
            assert_eq!(legacy_err.code.as_deref(), Some("daily_cap_reached"));
        },
    );
}

#[test]
fn u1_all_officeace_capped_falls_over_to_loomy_and_zero_fallback_when_loomy_unavailable() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::u1_all_officeace_capped_falls_over_to_loomy_and_zero_fallback_when_loomy_unavailable"
        ),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["officeace", "loomy"]);
            let now = logging::now_ms();
            let gov = Arc::new(GovernanceEngine::new_at(None, now));
            gov.daily_cap
                .set_config_override_for_test(Some(DailyCapConfig::parse_kv_value(Some("300"))));
            let (_dir, service, ids) = setup_store_and_service(
                None,
                gov.clone(),
                &[
                    ("oa-1", "officeace", 10, true),
                    ("lm-1", "loomy", 20, true),
                ],
            );
            let oa1 = ids[0].clone();
            let lm1 = ids[1].clone();
            gov.daily_cap.seed_count_for_test("officeace", &oa1, 300, now);

            let keys = routing::CooldownKeys::new("glm-5.3");
            let routing_cfg = test_routing(&service, "glm-5.3");
            for idx in 0..5 {
                let sess = format!("sess-mix-{idx}");
                let fast = service
                    .try_select_fast_for_test(
                        &["officeace", "loomy"],
                        &keys,
                        &[],
                        None,
                        &sess,
                        &routing_cfg,
                    )
                    .unwrap()
                    .expect("should pick loomy");
                assert_eq!(fast.provider, "loomy");
                assert_eq!(fast.account_id.as_deref(), Some(lm1.as_str()));

                let legacy = service
                    .select_target_account_sync_for_test(
                        &["officeace", "loomy"],
                        &keys,
                        &[],
                        None,
                        &sess,
                        &routing_cfg,
                    )
                    .expect("legacy should pick loomy");
                assert_eq!(legacy.provider, "loomy");
                assert_eq!(legacy.account_id.as_deref(), Some(lm1.as_str()));
            }

            service
                .store_for_test()
                .update_account(&lm1, &json!({ "enabled": false }))
                .unwrap();
            let fast_err = service
                .try_select_fast_for_test(
                    &["officeace", "loomy"],
                    &keys,
                    &[],
                    None,
                    "sess-none",
                    &routing_cfg,
                )
                .expect("fast path returns explicit 503")
                .err()
                .expect("must fail when only capped officeace remains enabled");
            assert_eq!(fast_err.status_code, 503);
            assert_eq!(fast_err.code.as_deref(), Some("daily_cap_reached"));

            let legacy_err = service
                .select_target_account_sync_for_test(
                    &["officeace", "loomy"],
                    &keys,
                    &[],
                    None,
                    "sess-none",
                    &routing_cfg,
                )
                .err()
                .expect("legacy must fail with zero fallback");
            assert_eq!(legacy_err.status_code, 503);
            assert_eq!(legacy_err.code.as_deref(), Some("daily_cap_reached"));
        },
    );
}

#[test]
fn u1_v2_unsubscribed_and_token_db_seed_work_in_scheduler_and_rotate() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::u1_v2_unsubscribed_and_token_db_seed_work_in_scheduler_and_rotate"
        ),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["officeace"]);
            let dir = tempfile::tempdir().unwrap();
            let db = Db::open(&dir.path().join("u1-v2.db")).unwrap();
            let now = bj_ms(2026, 12, 1, 15, 0, 0, 0);
            let gov = Arc::new(GovernanceEngine::new_at(Some(db.clone()), now));
            let (_tmp, service, ids) = setup_store_and_service(
                Some(db.clone()),
                gov.clone(),
                &[
                    ("oa-sub", "officeace", 10, true),
                    ("oa-unsub", "officeace", 20, true),
                    ("oa-tok", "officeace", 30, true),
                ],
            );
            let oa_sub = ids[0].clone();
            let oa_unsub = ids[1].clone();
            let oa_tok = ids[2].clone();

            let stats = RequestStats::with_db(Some(db.clone()), Retention::default);
            for (idx, acc, tok) in [
                ("r-sub-1", &oa_sub, 100),
                ("r-sub-2", &oa_sub, 100),
                ("r-uns-1", &oa_unsub, 100),
                ("r-uns-2", &oa_unsub, 100),
                ("r-tok-1", &oa_tok, 10_000),
            ] {
                let mut e = NewRequestEntry::new("glm-5.3", 200);
                e.id = idx.to_string();
                e.ts = Some(now);
                e.provider = Some("officeace".to_string());
                e.account_id = acc.clone();
                e.total_tokens = tok;
                stats.record(e);
            }

            let kv_val = r#"{"officeace":{"default":5,"unsubscribed":2,"maxDailyTokens":10000,"unsubscribedMaxDailyTokens":5000}}"#;
            db.with(|conn| {
                conn.execute(
                    "INSERT INTO kv(key, value) VALUES (?1, ?2)",
                    rusqlite::params![KEY_DAILY_CAP, kv_val],
                )
                .unwrap();
            });
            gov.daily_cap.invalidate_kv_for_test();

            usage_records::set_balance_fact_for_test(
                &oa_sub,
                Some(BalanceFact {
                    remaining: Some(500.0),
                    unlimited: false,
                }),
            );
            usage_records::set_balance_fact_for_test(
                &oa_unsub,
                Some(BalanceFact {
                    remaining: None,
                    unlimited: false,
                }),
            );
            usage_records::set_balance_fact_for_test(
                &oa_tok,
                Some(BalanceFact {
                    remaining: None,
                    unlimited: true,
                }),
            );

            let keys = routing::CooldownKeys::new("glm-5.3");
            let routing_cfg = test_routing(&service, "glm-5.3");
            let snapshot = service.store_for_test().routing_snapshot();
            let (mut capped, soft) =
                gov.partition_daily_cap_for_providers(&snapshot, &["officeace"], now);
            capped.extend(soft);
            assert!(capped.contains(&oa_unsub));
            assert!(capped.contains(&oa_tok));
            assert!(!capped.contains(&oa_sub));

            let fast = service
                .try_select_fast_for_test(
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-v2",
                    &routing_cfg,
                )
                .unwrap()
                .expect("should pick oa-sub");
            assert_eq!(fast.account_id.as_deref(), Some(oa_sub.as_str()));

            let legacy = service
                .select_target_account_sync_for_test(
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-v2",
                    &routing_cfg,
                )
                .expect("legacy should pick oa-sub");
            assert_eq!(legacy.account_id.as_deref(), Some(oa_sub.as_str()));

            usage_records::set_balance_fact_for_test(&oa_sub, None);
            usage_records::set_balance_fact_for_test(&oa_unsub, None);
            usage_records::set_balance_fact_for_test(&oa_tok, None);
        },
    );
}

#[test]
fn wave2_soft_drain_preserves_sticky_session_until_hard_brake() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::wave2_soft_drain_preserves_sticky_session_until_hard_brake"
        ),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["officeace"]);
            let now = logging::now_ms();
            let gov = Arc::new(GovernanceEngine::new_at(None, now));
            let cfg = DailyCapConfig::parse_kv_value(Some(
                r#"{"officeace":{"softDrain":true,"unsubscribed":110,"unsubscribedHard":160}}"#,
            ));
            gov.daily_cap.set_config_override_for_test(Some(cfg));

            let (_dir, service, ids) = setup_store_and_service(
                None,
                gov.clone(),
                &[
                    ("oa-1", "officeace", 10, true),
                    ("oa-2", "officeace", 20, true),
                ],
            );
            let oa1 = ids[0].clone();
            let oa2 = ids[1].clone();

            usage_records::set_balance_fact_for_test(
                &oa1,
                Some(BalanceFact {
                    remaining: None,
                    unlimited: false,
                }),
            );
            usage_records::set_balance_fact_for_test(
                &oa2,
                Some(BalanceFact {
                    remaining: None,
                    unlimited: false,
                }),
            );

            service.bind_sticky_for_test("sess-soft-keep", "glm-5.3", &oa1, now, 3_600_000);
            gov.daily_cap.seed_count_for_test("officeace", &oa1, 120, now);

            let snapshot = service.store_for_test().routing_snapshot();
            let (hard, soft) = gov.partition_daily_cap_for_providers(&snapshot, &["officeace"], now);
            assert!(!hard.contains(&oa1));
            assert!(soft.contains(&oa1));

            let keys = routing::CooldownKeys::new("glm-5.3");
            let routing_cfg = test_routing(&service, "glm-5.3");

            let fast_sticky = service
                .try_select_fast_for_test(
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-soft-keep",
                    &routing_cfg,
                )
                .unwrap()
                .expect("sticky keeps soft-drained oa1");
            assert_eq!(fast_sticky.account_id.as_deref(), Some(oa1.as_str()));

            let legacy_sticky = service
                .select_target_account_sync_for_test(
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-soft-keep",
                    &routing_cfg,
                )
                .expect("legacy sticky keeps soft-drained oa1");
            assert_eq!(legacy_sticky.account_id.as_deref(), Some(oa1.as_str()));

            let fast_new = service
                .try_select_fast_for_test(
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-fresh",
                    &routing_cfg,
                )
                .unwrap()
                .expect("new session avoids soft-drained oa1");
            assert_eq!(fast_new.account_id.as_deref(), Some(oa2.as_str()));

            gov.daily_cap.seed_count_for_test("officeace", &oa1, 160, now);
            let (hard2, soft2) =
                gov.partition_daily_cap_for_providers(&snapshot, &["officeace"], now);
            assert!(hard2.contains(&oa1));
            assert!(!soft2.contains(&oa1));

            let fast_migrated = service
                .try_select_fast_for_test(
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-soft-keep",
                    &routing_cfg,
                )
                .unwrap()
                .expect("hard brake migrates sticky to oa2");
            assert_eq!(fast_migrated.account_id.as_deref(), Some(oa2.as_str()));

            usage_records::set_balance_fact_for_test(&oa1, None);
            usage_records::set_balance_fact_for_test(&oa2, None);
        },
    );
}

#[test]
fn u2_share_converges_across_90_to_75_stepdown_and_recovers_on_window_expiry() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::u2_share_converges_across_90_to_75_stepdown_and_recovers_on_window_expiry"
        ),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["officeace", "loomy"]);
            let model = "deepseek-v4.1-flash";
            let gov = Arc::new(GovernanceEngine::new(None));
            let cfg_90 = ShareTargetConfig::parse_kv_value(Some(
                r#"{"enabled":true,"windowMinutes":15,"models":{"deepseek-v4.1-flash":90}}"#,
            ));
            gov.share_regulator.set_config_override_for_test(Some(cfg_90));
            let (_dir, service, _) = setup_store_and_service(
                None,
                gov.clone(),
                &[
                    ("oa-1", "officeace", 10, true),
                    ("lm-1", "loomy", 20, true),
                ],
            );
            let keys = routing::CooldownKeys::new(model);
            let routing_cfg = test_routing(&service, model);
            let rt = crate::test_support::runtime();
            let mut oa_picks_90 = 0usize;

            rt.block_on(async {
                for idx in 0..200 {
                    let target = service
                        .admission_select_for_test(
                            &["officeace", "loomy"],
                            &keys,
                            &[],
                            None,
                            &format!("sess-90-{idx}"),
                            &routing_cfg,
                        )
                        .await
                        .expect("should pick officeace or loomy");
                    assert!(target.account_id.is_some());
                    if target.provider == "officeace" {
                        oa_picks_90 += 1;
                    }
                }
            });
            assert!(
                (170..=180).contains(&oa_picks_90),
                "expected ~90% officeace share over 200 requests, got {oa_picks_90}/200"
            );
            let snap90 = gov.share_regulator.snapshot_for_test(
                model,
                "officeace",
                logging::now_ms() + 1000,
                15 * 60_000,
            );
            assert_eq!(snap90.total, 200);
            assert_eq!(snap90.count, oa_picks_90);

            let cfg_75 = ShareTargetConfig::parse_kv_value(Some(
                r#"{"enabled":true,"windowMinutes":15,"models":{"deepseek-v4.1-flash":75}}"#,
            ));
            gov.share_regulator.set_config_override_for_test(Some(cfg_75));
            let mut oa_picks_75 = 0usize;
            rt.block_on(async {
                for idx in 0..200 {
                    let target = service
                        .admission_select_for_test(
                            &["officeace", "loomy"],
                            &keys,
                            &[],
                            None,
                            &format!("sess-75-{idx}"),
                            &routing_cfg,
                        )
                        .await
                        .unwrap();
                    assert!(target.account_id.is_some());
                    if target.provider == "officeace" {
                        oa_picks_75 += 1;
                    }
                }
            });
            let snap75 = gov.share_regulator.snapshot_for_test(
                model,
                "officeace",
                logging::now_ms() + 1000,
                15 * 60_000,
            );
            assert_eq!(snap75.total, 400);
            assert!(snap75.count <= 300);
            assert!(oa_picks_75 < oa_picks_90);

            let future = logging::now_ms() + 15 * 60_000 + 5_000;
            let filtered_after = gov
                .filter_share_provider_names(
                    model,
                    vec!["officeace".into(), "loomy".into()],
                    None,
                    future,
                )
                .unwrap();
            assert_eq!(
                filtered_after,
                vec!["officeace".to_string(), "loomy".to_string()]
            );
        },
    );
}

#[test]
fn u2_all_alternatives_unavailable_zero_officeace_picks_and_no_denominator_inflation() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::u2_all_alternatives_unavailable_zero_officeace_picks_and_no_denominator_inflation"
        ),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["officeace", "loomy"]);
            let model = "glm-5.3";
            let gov = Arc::new(GovernanceEngine::new(None));
            let cfg = ShareTargetConfig::parse_kv_value(Some(
                r#"{"enabled":true,"windowMinutes":15,"models":{"glm-5.3":90}}"#,
            ));
            gov.share_regulator.set_config_override_for_test(Some(cfg));
            let (_dir, service, _) = setup_store_and_service(
                None,
                gov.clone(),
                &[
                    ("oa-1", "officeace", 10, true),
                    ("lm-1", "loomy", 20, false),
                ],
            );
            let keys = routing::CooldownKeys::new(model);
            let routing_cfg = test_routing(&service, model);

            let t0 = logging::now_ms();
            for _ in 0..9 {
                gov.record_primary_pick(model, "officeace", t0);
            }
            gov.record_primary_pick(model, "loomy", t0);

            let err_only = gov
                .filter_share_provider_names(model, vec!["officeace".into()], None, t0 + 10)
                .expect_err("must block single remaining officeace");
            assert_eq!(err_only.status_code, 503);
            assert_eq!(err_only.code.as_deref(), Some("officeace_share_capped"));

            let rt = crate::test_support::runtime();
            let mut oa_picked = 0usize;
            rt.block_on(async {
                for idx in 0..20 {
                    match service
                        .admission_select_for_test(
                            &["officeace", "loomy"],
                            &keys,
                            &[],
                            None,
                            &format!("sess-zero-fb-{idx}"),
                            &routing_cfg,
                        )
                        .await
                    {
                        Ok(target) => {
                            if target.provider == "officeace" {
                                oa_picked += 1;
                            }
                            panic!(
                                "must not succeed when only disabled loomy remains, got {:?}",
                                target.provider
                            );
                        }
                        Err(e) => assert_eq!(e.status_code, 503),
                    }

                    let legacy = service.select_target_account_sync_for_test(
                        &["officeace", "loomy"],
                        &keys,
                        &[],
                        None,
                        &format!("sess-leg-{idx}"),
                        &routing_cfg,
                    );
                    assert_eq!(legacy.err().unwrap().status_code, 503);
                }
            });
            assert_eq!(oa_picked, 0);
            let after = gov
                .share_regulator
                .snapshot_for_test(model, "officeace", t0 + 100, 15 * 60_000);
            assert_eq!(after.total, 10);
            assert_eq!(after.count, 9);

            let fast_only = service
                .try_select_fast_for_test(
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-empty-allowed",
                    &routing_cfg,
                )
                .expect("fast path must return explicit 503")
                .err()
                .unwrap();
            assert_eq!(fast_only.status_code, 503);
            assert_eq!(fast_only.code.as_deref(), Some("officeace_share_capped"));
        },
    );
}

#[test]
fn u2_disabled_keeps_exact_baseline_behavior() {
    crate::test_support::isolated(
        concat!(module_path!(), "::u2_disabled_keeps_exact_baseline_behavior"),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["officeace", "loomy"]);
            let model = "kimi-k3";
            let gov = Arc::new(GovernanceEngine::new(None));
            gov.share_regulator.set_config_override_for_test(Some(
                ShareTargetConfig::parse_kv_value(Some(r#"{"enabled":false,"default":10}"#)),
            ));
            let (_dir, service, _) = setup_store_and_service(
                None,
                gov.clone(),
                &[
                    ("oa-1", "officeace", 10, true),
                    ("lm-1", "loomy", 20, true),
                ],
            );
            let keys = routing::CooldownKeys::new(model);
            let routing_cfg = test_routing(&service, model);

            let now = logging::now_ms();
            for _ in 0..20 {
                gov.record_primary_pick(model, "officeace", now);
            }
            let raw = gov
                .filter_share_provider_names(
                    model,
                    vec!["officeace".into(), "loomy".into()],
                    None,
                    now,
                )
                .unwrap();
            assert_eq!(raw, vec!["officeace".to_string(), "loomy".to_string()]);

            let fast = service
                .try_select_fast_for_test(
                    &["officeace", "loomy"],
                    &keys,
                    &[],
                    None,
                    "sess-disabled",
                    &routing_cfg,
                )
                .unwrap()
                .unwrap();
            assert_eq!(fast.provider, "officeace");
        },
    );
}

#[test]
fn u2_sticky_migrates_when_officeace_blocked_and_failover_cannot_bypass() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::u2_sticky_migrates_when_officeace_blocked_and_failover_cannot_bypass"
        ),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["officeace", "loomy"]);
            let model = "glm-5.3";
            let gov = Arc::new(GovernanceEngine::new(None));
            gov.share_regulator.set_config_override_for_test(Some(
                ShareTargetConfig::parse_kv_value(Some(
                    r#"{"enabled":true,"windowMinutes":15,"models":{"glm-5.3":90}}"#,
                )),
            ));
            let (_dir, service, ids) = setup_store_and_service(
                None,
                gov.clone(),
                &[
                    ("oa-1", "officeace", 10, true),
                    ("lm-1", "loomy", 20, true),
                ],
            );
            let oa1 = ids[0].clone();
            let lm1 = ids[1].clone();
            let keys = routing::CooldownKeys::new(model);
            let routing_cfg = test_routing(&service, model);
            let now = logging::now_ms();

            service.bind_sticky_for_test("sess-sticky", model, &oa1, now, 3_600_000);
            for _ in 0..9 {
                gov.record_primary_pick(model, "officeace", now);
            }
            gov.record_primary_pick(model, "loomy", now);

            let fast = service
                .try_select_fast_for_test(
                    &["officeace", "loomy"],
                    &keys,
                    &[],
                    None,
                    "sess-sticky",
                    &routing_cfg,
                )
                .unwrap()
                .unwrap();
            assert_eq!(fast.provider, "loomy");
            assert_eq!(fast.account_id.as_deref(), Some(lm1.as_str()));

            let next = service.pick_next_account_for_test(
                &["officeace", "loomy"],
                &keys,
                &[lm1],
                None,
                &routing_cfg,
            );
            assert!(
                next.is_none(),
                "failover retry must never bypass U2 back to officeace"
            );
        },
    );
}

#[test]
fn u2_preserve_sticky_keeps_existing_officeace_session_while_blocking_new_and_failover() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::u2_preserve_sticky_keeps_existing_officeace_session_while_blocking_new_and_failover"
        ),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["officeace", "loomy"]);
            let model = "glm-5.3";
            let gov = Arc::new(GovernanceEngine::new(None));
            let parsed = ShareTargetConfig::parse_kv_value(Some(
                r#"{"enabled":true,"preserveSticky":true,"windowMinutes":15,"models":{"glm-5.3":75}}"#,
            ));
            assert!(parsed.preserves_sticky());
            assert_eq!(parsed.target_for("preserveSticky"), None);
            gov.share_regulator.set_config_override_for_test(Some(parsed));

            let (_dir, service, ids) = setup_store_and_service(
                None,
                gov.clone(),
                &[
                    ("oa-1", "officeace", 10, true),
                    ("lm-1", "loomy", 20, true),
                ],
            );
            let oa1 = ids[0].clone();
            let lm1 = ids[1].clone();
            let keys = routing::CooldownKeys::new(model);
            let routing_cfg = test_routing(&service, model);
            let now = logging::now_ms();

            service.bind_sticky_for_test("sess-sticky-keep", model, &oa1, now, 3_600_000);
            for _ in 0..8 {
                gov.record_primary_pick(model, "officeace", now);
            }
            for _ in 0..2 {
                gov.record_primary_pick(model, "loomy", now);
            }

            assert_eq!(
                gov.filter_share_provider_names(
                    model,
                    vec!["officeace".into(), "loomy".into()],
                    Some("officeace"),
                    now,
                )
                .unwrap(),
                vec!["officeace".to_string(), "loomy".to_string()]
            );
            assert_eq!(
                gov.filter_share_provider_names(
                    model,
                    vec!["officeace".into(), "loomy".into()],
                    None,
                    now,
                )
                .unwrap(),
                vec!["loomy".to_string()]
            );

            let fast_sticky = service
                .try_select_fast_for_test(
                    &["officeace", "loomy"],
                    &keys,
                    &[],
                    None,
                    "sess-sticky-keep",
                    &routing_cfg,
                )
                .unwrap()
                .expect("sticky session preserves oa-1");
            assert_eq!(fast_sticky.provider, "officeace");
            assert_eq!(fast_sticky.account_id.as_deref(), Some(oa1.as_str()));
            assert_eq!(fast_sticky.sticky_hit(), Some(true));

            let legacy_sticky = service
                .select_target_account_sync_for_test(
                    &["officeace", "loomy"],
                    &keys,
                    &[],
                    None,
                    "sess-sticky-keep",
                    &routing_cfg,
                )
                .expect("legacy preserves sticky oa-1");
            assert_eq!(legacy_sticky.account_id.as_deref(), Some(oa1.as_str()));

            let fast_new = service
                .try_select_fast_for_test(
                    &["officeace", "loomy"],
                    &keys,
                    &[],
                    None,
                    "sess-new",
                    &routing_cfg,
                )
                .unwrap()
                .expect("new session avoids officeace");
            assert_eq!(fast_new.provider, "loomy");
            assert_eq!(fast_new.account_id.as_deref(), Some(lm1.as_str()));

            let fast_retry = service
                .try_select_fast_for_test(
                    &["officeace", "loomy"],
                    &keys,
                    &[oa1],
                    None,
                    "sess-sticky-keep",
                    &routing_cfg,
                )
                .unwrap()
                .expect("failover switches cleanly to loomy");
            assert_eq!(fast_retry.provider, "loomy");

            let next = service.pick_next_account_for_test(
                &["officeace", "loomy"],
                &keys,
                &[lm1],
                None,
                &routing_cfg,
            );
            assert!(next.is_none());
        },
    );
}

#[test]
fn kv_hot_reload_and_scheduler_rotate_respect_sleep_shift_with_reserved_key() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::kv_hot_reload_and_scheduler_rotate_respect_sleep_shift_with_reserved_key"
        ),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["officeace"]);
            let dir = tempfile::tempdir().unwrap();
            let db = Db::open(&dir.path().join("sleep-shift.db")).unwrap();
            let gov = Arc::new(GovernanceEngine::new(Some(db.clone())));
            let (_tmp, service, real_ids) = setup_store_and_service(
                Some(db.clone()),
                gov.clone(),
                &[("oa-s1", "officeace", 10, true), ("oa-s2", "officeace", 20, true)],
            );

            assert!(schema::is_reserved(KEY_ACCOUNT_SLEEP_SHIFT));
            let now_real = logging::now_ms();
            let cur_bj_hour = ((now_real.saturating_add(beijing::OFFSET_MS))
                .rem_euclid(beijing::DAY_MS)
                / 3_600_000) as u32;
            let active_win_start = (cur_bj_hour + 23) % 24;
            db.with(|conn| {
                let val = format!(
                    r#"{{"enabled":true,"providers":{{"officeace":{{"enabled":true,"sleepHours":8,"windowStartBjHour":{active_win_start},"windowSpanHours":8,"minActiveAccounts":1}}}}}}"#
                );
                conn.execute(
                    "INSERT OR REPLACE INTO kv(key, value) VALUES (?1, ?2)",
                    rusqlite::params![KEY_ACCOUNT_SLEEP_SHIFT, val],
                )
                .unwrap();
                let raw = json!({"someConfig": 1}).as_object().unwrap().clone();
                crate::server::config::sql::write_conn(conn, &raw).unwrap();
            });
            gov.sleep_shift.invalidate_kv_for_test();

            let keys = routing::CooldownKeys::new("glm-5.3");
            let routing_cfg = test_routing(&service, "glm-5.3");
            let snapshot = service.store_for_test().routing_snapshot();
            let sleeping_now = gov.sleep_shift.sleeping_account_ids_for_providers(
                &snapshot,
                &["officeace"],
                &HashSet::new(),
                now_real,
            );
            assert_eq!(sleeping_now.len(), 1);
            let awake_now = real_ids
                .iter()
                .find(|id| !sleeping_now.contains(id.as_str()))
                .unwrap()
                .clone();

            for idx in 0..4 {
                let sess = format!("sess-sleep-{idx}");
                let fast = service
                    .try_select_fast_for_test(
                        &["officeace"],
                        &keys,
                        &[],
                        None,
                        &sess,
                        &routing_cfg,
                    )
                    .unwrap()
                    .expect("fast path should pick awake account");
                assert_eq!(fast.account_id.as_deref(), Some(awake_now.as_str()));

                let legacy = service
                    .select_target_account_sync_for_test(
                        &["officeace"],
                        &keys,
                        &[],
                        None,
                        &sess,
                        &routing_cfg,
                    )
                    .expect("rotate path should pick awake account");
                assert_eq!(legacy.account_id.as_deref(), Some(awake_now.as_str()));
            }

            // Test routing::pick_account_by_priority via global install inside isolated process
            super::install_global(gov.clone());
            let accts: Vec<Value> = real_ids
                .iter()
                .filter_map(|id| snapshot.by_id.get(id).map(|arc| (**arc).clone()))
                .collect();
            let slp_keys = gov.sleeping_attempt_keys(&accts, &HashSet::new(), now_real);
            assert_eq!(slp_keys.len(), 1);
            assert!(!slp_keys.contains(&awake_now));
            let picked =
                routing::pick_account_by_priority(&accts, &keys, &HashMap::new(), &[], now_real)
                    .expect("should pick awake account");
            assert_eq!(picked["id"].as_str(), Some(awake_now.as_str()));
        },
    );
}

#[test]
fn sleep_shift_defaults_to_soft_drain_for_sticky_and_respects_hard_cut() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::sleep_shift_defaults_to_soft_drain_for_sticky_and_respects_hard_cut"
        ),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["officeace"]);
            let dir = tempfile::tempdir().unwrap();
            let db = Db::open(&dir.path().join("sleep-soft.db")).unwrap();
            let gov = Arc::new(GovernanceEngine::new(Some(db.clone())));
            let (_tmp, service, real_ids) = setup_store_and_service(
                Some(db.clone()),
                gov.clone(),
                &[
                    ("oa-slp-1", "officeace", 10, true),
                    ("oa-slp-2", "officeace", 20, true),
                ],
            );

            let now_real = logging::now_ms();
            let cur_bj_hour = ((now_real.saturating_add(beijing::OFFSET_MS))
                .rem_euclid(beijing::DAY_MS)
                / 3_600_000) as u32;
            let active_win_start = (cur_bj_hour + 23) % 24;
            // 1. Within softDrainGraceMinutes (180m > ~60m elapsed): soft-drain preserves sticky, blocks new sessions.
            db.with(|conn| {
                let val = format!(
                    r#"{{"enabled":true,"providers":{{"officeace":{{"enabled":true,"sleepHours":8,"windowStartBjHour":{active_win_start},"windowSpanHours":8,"minActiveAccounts":1,"softDrainGraceMinutes":180}}}}}}"#
                );
                conn.execute(
                    "INSERT OR REPLACE INTO kv(key, value) VALUES (?1, ?2)",
                    rusqlite::params![KEY_ACCOUNT_SLEEP_SHIFT, val],
                )
                .unwrap();
            });
            gov.sleep_shift.invalidate_kv_for_test();

            let snapshot = service.store_for_test().routing_snapshot();
            let (hard_slp, soft_slp) = gov.partition_sleep_for_providers(
                &snapshot,
                &["officeace"],
                &HashSet::new(),
                now_real,
            );
            assert!(hard_slp.is_empty());
            assert_eq!(soft_slp.len(), 1);
            let sleeping_id = soft_slp.iter().next().unwrap().clone();
            let awake_id = real_ids
                .iter()
                .find(|id| *id != &sleeping_id)
                .unwrap()
                .clone();

            service.bind_sticky_for_test("sess-slp", "glm-5.3", &sleeping_id, now_real, 3_600_000);
            let keys = routing::CooldownKeys::new("glm-5.3");
            let routing_cfg = test_routing(&service, "glm-5.3");

            let fast_sticky = service
                .try_select_fast_for_test(
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-slp",
                    &routing_cfg,
                )
                .unwrap()
                .expect("sticky keeps sleeping account during soft-drain grace");
            assert_eq!(fast_sticky.account_id.as_deref(), Some(sleeping_id.as_str()));

            let legacy_sticky = service
                .select_target_account_sync_for_test(
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-slp",
                    &routing_cfg,
                )
                .expect("legacy sticky keeps sleeping account during soft-drain grace");
            assert_eq!(
                legacy_sticky.account_id.as_deref(),
                Some(sleeping_id.as_str())
            );

            let fast_new = service
                .try_select_fast_for_test(
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-brand-new",
                    &routing_cfg,
                )
                .unwrap()
                .expect("new session picks awake");
            assert_eq!(fast_new.account_id.as_deref(), Some(awake_id.as_str()));

            // 2. Default bounded grace (15m, omitted in KV): ~60m into sleep automatically escalates to hard cut.
            db.with(|conn| {
                let val = format!(
                    r#"{{"enabled":true,"providers":{{"officeace":{{"enabled":true,"sleepHours":8,"windowStartBjHour":{active_win_start},"windowSpanHours":8,"minActiveAccounts":1}}}}}}"#
                );
                conn.execute(
                    "INSERT OR REPLACE INTO kv(key, value) VALUES (?1, ?2)",
                    rusqlite::params![KEY_ACCOUNT_SLEEP_SHIFT, val],
                )
                .unwrap();
            });
            gov.sleep_shift.invalidate_kv_for_test();

            let (hard_default, soft_default) = gov.partition_sleep_for_providers(
                &snapshot,
                &["officeace"],
                &HashSet::new(),
                now_real,
            );
            assert!(hard_default.contains(&sleeping_id));
            assert!(soft_default.is_empty());

            let fast_grace_expired = service
                .try_select_fast_for_test(
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-slp",
                    &routing_cfg,
                )
                .unwrap()
                .expect("expired soft-drain grace migrates sticky");
            assert_eq!(fast_grace_expired.account_id.as_deref(), Some(awake_id.as_str()));

            // 3. Explicit hardCut=true immediately evicts sticky regardless of grace.
            service.bind_sticky_for_test("sess-slp-hard", "glm-5.3", &sleeping_id, now_real, 3_600_000);
            db.with(|conn| {
                let val = format!(
                    r#"{{"enabled":true,"providers":{{"officeace":{{"enabled":true,"hardCut":true,"sleepHours":8,"windowStartBjHour":{active_win_start},"windowSpanHours":8,"minActiveAccounts":1}}}}}}"#
                );
                conn.execute(
                    "INSERT OR REPLACE INTO kv(key, value) VALUES (?1, ?2)",
                    rusqlite::params![KEY_ACCOUNT_SLEEP_SHIFT, val],
                )
                .unwrap();
            });
            gov.sleep_shift.invalidate_kv_for_test();

            let (hard2, soft2) = gov.partition_sleep_for_providers(
                &snapshot,
                &["officeace"],
                &HashSet::new(),
                now_real,
            );
            assert!(hard2.contains(&sleeping_id));
            assert!(soft2.is_empty());

            let fast_hard = service
                .try_select_fast_for_test(
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-slp-hard",
                    &routing_cfg,
                )
                .unwrap()
                .expect("hardCut migrates sticky");
            assert_eq!(fast_hard.account_id.as_deref(), Some(awake_id.as_str()));

            // 4. Governance probe exposes real-time per-provider sleep/rhythm/awake buckets.
            let probe = service.scheduler_probe(now_real);
            let oa_gov = &probe["governance"]["providers"]["officeace"];
            assert_eq!(oa_gov["eligible"].as_u64(), Some(2));
            assert_eq!(oa_gov["sleepHard"].as_u64(), Some(1));
            assert_eq!(oa_gov["awakeActive"].as_u64(), Some(1));
        },
    );
}

#[test]
fn kv_hot_reload_reserved_key_and_scheduler_bridge_integration() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::kv_hot_reload_reserved_key_and_scheduler_bridge_integration"
        ),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["officeace"]);
            let dir = tempfile::tempdir().unwrap();
            let db = Db::open(&dir.path().join("rhythm-bridge.db")).unwrap();
            let gov = Arc::new(GovernanceEngine::new(Some(db.clone())));
            assert!(schema::is_reserved(KEY_ACCOUNT_USAGE_RHYTHM));

            db.with(|conn| {
                let val = r#"{"enabled":true,"providers":{"officeace":{"enabled":true,"maxPerHour":1,"minActiveAccounts":0}}}"#;
                conn.execute(
                    "INSERT INTO kv(key, value) VALUES (?1, ?2)",
                    rusqlite::params![KEY_ACCOUNT_USAGE_RHYTHM, val],
                )
                .unwrap();
                let raw = json!({"someOtherConfig": 1}).as_object().unwrap().clone();
                crate::server::config::sql::write_conn(conn, &raw).unwrap();
            });

            let (_tmp, service, _) = setup_store_and_service(
                Some(db.clone()),
                gov.clone(),
                &[("oa-r1", "officeace", 10, true), ("oa-r2", "officeace", 20, true)],
            );
            let keys = routing::CooldownKeys::new("glm-5.3");
            let routing_cfg = test_routing(&service, "glm-5.3");

            let t1 = service
                .try_select_fast_for_test(&["officeace"], &keys, &[], None, "", &routing_cfg)
                .expect("fast path handles")
                .expect("first pick succeeds");
            let id1 = t1.account_id.unwrap();

            let peek = service
                .try_peek_next_fast_for_test(&["officeace"], &keys, &[], None, &routing_cfg)
                .expect("peek handled")
                .expect("id2 available");
            let peek_id = peek["id"].as_str().unwrap().to_string();
            assert_ne!(peek_id, id1);

            let t2 = service
                .try_select_fast_for_test(&["officeace"], &keys, &[], None, "", &routing_cfg)
                .expect("fast path handles")
                .expect("second pick succeeds");
            let id2 = t2.account_id.unwrap();
            assert_ne!(id2, id1);

            let err = service
                .select_target_account_sync_for_test(
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "",
                    &routing_cfg,
                )
                .err()
                .expect("expected 503 account_rhythm_paced");
            assert_eq!(err.status_code, 503);
            assert_eq!(err.code.as_deref(), Some("account_rhythm_paced"));
            assert!(gov.usage_rhythm.current_config(logging::now_ms()).is_active());
        },
    );
}

#[test]
fn rhythm_soft_drain_preserves_sticky_under_rest_interval_and_soft_ceiling_until_hard_brake() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::rhythm_soft_drain_preserves_sticky_under_rest_interval_and_soft_ceiling_until_hard_brake"
        ),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["officeace"]);
            let dir = tempfile::tempdir().unwrap();
            let db = Db::open(&dir.path().join("rhythm-soft.db")).unwrap();
            db.with(|conn| {
                let val = r#"{"enabled":true,"providers":{"officeace":{"enabled":true,"maxPerHour":2,"hardMaxPerHour":4,"minIntervalMs":60000,"jitterMaxMs":0,"minActiveAccounts":0}}}"#;
                conn.execute(
                    "INSERT INTO kv(key, value) VALUES (?1, ?2)",
                    rusqlite::params![KEY_ACCOUNT_USAGE_RHYTHM, val],
                )
                .unwrap();
            });
            let now = logging::now_ms();
            let gov = Arc::new(GovernanceEngine::new_at(Some(db.clone()), now));
            let (_tmp, service, real_ids) = setup_store_and_service(
                Some(db.clone()),
                gov.clone(),
                &[
                    ("oa-rs1", "officeace", 10, true),
                    ("oa-rs2", "officeace", 20, true),
                ],
            );
            let oa1 = real_ids[0].clone();
            let oa2 = real_ids[1].clone();

            service.bind_sticky_for_test("sess-rhythm", "glm-5.3", &oa1, now, 3_600_000);
            let keys = routing::CooldownKeys::new("glm-5.3");
            let routing_cfg = test_routing(&service, "glm-5.3");

            gov.note_dispatch("officeace", &oa1, now);
            let snapshot = service.store_for_test().routing_snapshot();
            let (h1, s1) = gov.partition_rhythm_for_providers(
                &snapshot,
                &["officeace"],
                &HashSet::new(),
                now,
            );
            assert!(!h1.contains(&oa1));
            assert!(s1.contains(&oa1));

            let fast_iv = service
                .try_select_fast_for_test(
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-rhythm",
                    &routing_cfg,
                )
                .unwrap()
                .expect("sticky keeps oa1 during TooSoon");
            assert_eq!(fast_iv.account_id.as_deref(), Some(oa1.as_str()));

            let legacy_iv = service
                .select_target_account_sync_for_test(
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-rhythm",
                    &routing_cfg,
                )
                .expect("legacy sticky keeps oa1 during TooSoon");
            assert_eq!(legacy_iv.account_id.as_deref(), Some(oa1.as_str()));

            let fast_new = service
                .try_select_fast_for_test(
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-new-r",
                    &routing_cfg,
                )
                .unwrap()
                .expect("new flow skips soft-drained oa1 to oa2");
            assert_eq!(fast_new.account_id.as_deref(), Some(oa2.as_str()));

            gov.usage_rhythm.clear_account_for_test(&oa2);
            let after_iv = now + 61_000;
            let (h2, s2) = gov.partition_rhythm_for_providers(
                &snapshot,
                &["officeace"],
                &HashSet::new(),
                after_iv,
            );
            assert!(!h2.contains(&oa1));
            assert!(s2.contains(&oa1));

            let fast_ceil = service
                .try_select_fast_for_test(
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-rhythm",
                    &routing_cfg,
                )
                .unwrap()
                .expect("sticky keeps oa1 under soft hourly ceiling");
            assert_eq!(fast_ceil.account_id.as_deref(), Some(oa1.as_str()));

            let (h3, s3) = gov.partition_rhythm_for_providers(
                &snapshot,
                &["officeace"],
                &HashSet::new(),
                after_iv,
            );
            assert!(h3.contains(&oa1));
            assert!(!s3.contains(&oa1));

            let fast_mig = service
                .try_select_fast_for_test(
                    &["officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-rhythm",
                    &routing_cfg,
                )
                .unwrap()
                .expect("hard ceiling migrates sticky to oa2");
            assert_eq!(fast_mig.account_id.as_deref(), Some(oa2.as_str()));
        },
    );
}

#[test]
fn restriction_blocked_account_ids_for_providers_excludes_only_target_provider() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::restriction_blocked_account_ids_for_providers_excludes_only_target_provider"
        ),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["raccoon", "loomy"]);
            let now = 1_700_000_000_000i64;
            let gov = Arc::new(GovernanceEngine::new_at(None, now));
            let (_dir, service, ids) = setup_store_and_service(
                None,
                gov.clone(),
                &[
                    ("rc-rest", "raccoon", 10, true),
                    ("rc-open", "raccoon", 20, true),
                    ("lm-1", "loomy", 30, true),
                ],
            );
            let r_rest = ids[0].clone();
            let r_open = ids[1].clone();

            gov.observe_restriction_attempt(
                &r_rest,
                "raccoon",
                Cohort::Untagged,
                "m",
                Some("200109"),
                now,
            );
            let snapshot = service.store_for_test().routing_snapshot();
            assert!(gov
                .restriction_guard
                .blocked_account_ids_for_providers(&snapshot, &["loomy"], now + 10_000)
                .is_empty());
            let excluded = gov.restriction_guard.blocked_account_ids_for_providers(
                &snapshot,
                &["loomy", "raccoon"],
                now + 10_000,
            );
            assert!(excluded.contains(&r_rest));
            assert!(!excluded.contains(&r_open));
            assert_eq!(excluded.len(), 1);
        },
    );
}

#[test]
fn wave3_1_live_path_preserves_raccoon_when_primary_channel_circuit_is_open() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::wave3_1_live_path_preserves_raccoon_when_primary_channel_circuit_is_open"
        ),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["loomy", "raccoon"]);
            let now = logging::now_ms();
            let gov = Arc::new(GovernanceEngine::new_at(None, now));
            let (_dir, service, _) = setup_store_and_service(
                None,
                gov.clone(),
                &[
                    ("lm-w3", "loomy", 10, true),
                    ("rc-w3", "raccoon", 20, true),
                ],
            );

            // Push raccoon share ratio to 80% (> 70% cap) so share gate is closed.
            for i in 0..8 {
                gov.observe_restriction_attempt(
                    "rc-seed",
                    "raccoon",
                    Cohort::Untagged,
                    "glm-5.3",
                    None,
                    now - 10_000 + i * 100,
                );
            }
            for i in 0..2 {
                gov.observe_restriction_attempt(
                    "lm-seed",
                    "loomy",
                    Cohort::Untagged,
                    "glm-5.3",
                    None,
                    now - 10_000 + i * 100,
                );
            }
            assert!(!gov.restriction_guard.share_allows_group(now));

            let keys = routing::CooldownKeys::new("glm-5.3");
            let routing_cfg = test_routing(&service, "glm-5.3");

            // 1) When loomy is Closed (healthy), gate strips raccoon -> selects loomy.
            let healthy_pick = service
                .try_select_fast_for_test(
                    &["loomy", "raccoon"],
                    &keys,
                    &[],
                    None,
                    "sess-w3-closed",
                    &routing_cfg,
                )
                .unwrap()
                .expect("should pick loomy while healthy");
            assert_eq!(healthy_pick.provider, "loomy");

            // 2) Trip loomy:glm-5.3 channel circuit to Open -> Wave 3.1 must preserve raccoon as backup!
            service.trip_channel_open_for_test("loomy", "glm-5.3", now);
            let failover_pick = service
                .try_select_fast_for_test(
                    &["loomy", "raccoon"],
                    &keys,
                    &[],
                    None,
                    "sess-w3-open",
                    &routing_cfg,
                )
                .unwrap()
                .expect("when non-raccoon provider is Open, raccoon backup must stay preserved");
            assert_eq!(failover_pick.provider, "raccoon");
        },
    );
}

#[test]
fn kv_legacy_alias_fallback_and_primary_override_end_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(&dir.path().join("kv-alias-e2e.db")).unwrap();
    let t0 = 1_764_600_000_000_i64;
    let gov = GovernanceEngine::new_at(Some(db.clone()), t0);

    // 1) Seed only legacy keys -> both DailyCap & ShareRegulator activate from legacy aliases.
    db.with(|conn| {
        conn.execute(
            "INSERT INTO kv(key, value) VALUES (?1, '50')",
            rusqlite::params![LEGACY_KEY_DAILY_CAP],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO kv(key, value) VALUES (?1, ?2)",
            rusqlite::params![
                LEGACY_KEY_SHARE_TARGET,
                r#"{"enabled":true,"default":80}"#
            ],
        )
        .unwrap();
    });
    let t1 = t0 + 6_000;
    assert_eq!(gov.daily_cap.current_config(t1).cap_for("officeace"), 50);
    assert_eq!(
        gov.share_regulator
            .current_config(t1)
            .target_for_provider("officeace", "glm-5.3"),
        Some(80.0)
    );

    // 2) Insert primary keys -> primary keys cleanly override legacy aliases after TTL.
    db.with(|conn| {
        conn.execute(
            "INSERT INTO kv(key, value) VALUES (?1, ?2)",
            rusqlite::params![KEY_DAILY_CAP, r#"{"officeace":120,"loomy":40}"#],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO kv(key, value) VALUES (?1, ?2)",
            rusqlite::params![
                KEY_SHARE_TARGET,
                r#"{"enabled":true,"providers":{"officeace":{"default":65},"loomy":{"default":35}}}"#
            ],
        )
        .unwrap();
    });
    let t2 = t1 + 6_000;
    let cap_cfg = gov.daily_cap.current_config(t2);
    assert_eq!(cap_cfg.cap_for("officeace"), 120);
    assert_eq!(cap_cfg.cap_for("loomy"), 40);

    let share_cfg = gov.share_regulator.current_config(t2);
    assert_eq!(share_cfg.target_for_provider("officeace", "glm-5.3"), Some(65.0));
    assert_eq!(share_cfg.target_for_provider("loomy", "glm-5.3"), Some(35.0));
}

#[test]
fn isolated_governance_engines_do_not_leak_state() {
    let g1 = GovernanceEngine::new(None);
    let g2 = GovernanceEngine::new(None);
    let now = logging::now_ms();

    // Mutate all state-bearing controllers on g1.
    g1.daily_cap
        .set_config_override_for_test(Some(DailyCapConfig::parse_kv_value(Some("1"))));
    g1.note_settled_usage_with_effective("officeace", "acc-iso", now, 100, 100, now);
    let oa_acc = json!({"id": "acc-iso", "provider": "officeace", "enabled": true});
    assert!(g1.is_account_daily_capped(&oa_acc, now));
    assert!(!g2.is_account_daily_capped(&oa_acc, now));

    for _ in 0..5 {
        g1.observe_response_model("glm-5.3", "spark-x2", "acc-iso-mg", now);
    }
    assert_eq!(g1.drain_quarantine().len(), 1);
    assert!(g2.drain_quarantine().is_empty());
    assert_eq!(
        super::model_gate::classify("glm-5.3", Some("glm-5.3")),
        GateVerdict::Match
    );

    for i in 0..20 {
        g1.observe_health_attempt("loomy", "acc-iso-hl", now + i * 100, Some(45_000), false);
    }
    let lm_acc = json!({"id": "acc-iso-hl", "provider": "loomy", "enabled": true});
    assert!(g1.is_rate_capped(&lm_acc, now + 2_000));
    assert!(!g2.is_rate_capped(&lm_acc, now + 2_000));
    assert_eq!(g1.drain_ready_cooldowns(|_| true).len(), 1);
    assert!(g2.drain_ready_cooldowns(|_| true).is_empty());

    g1.observe_restriction_attempt("acc-iso-rc", "raccoon", Cohort::Untagged, "m", Some("200109"), now);
    let rc_acc = json!({"id": "acc-iso-rc", "provider": "raccoon", "enabled": true});
    assert!(!g1.admission_peek_for_sticky(&rc_acc, false, now + 1000));
    assert!(g2.admission_peek_for_sticky(&rc_acc, false, now + 1000));
}

#[test]
fn large_body_skips_codearts_and_bypasses_officeace_share_cap_while_small_body_obeys_cap() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::large_body_skips_codearts_and_bypasses_officeace_share_cap_while_small_body_obeys_cap"
        ),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["officeace", "codearts"]);
            let model = "deepseek-v4.1-flash";
            let gov = Arc::new(GovernanceEngine::new(None));
            gov.share_regulator.set_config_override_for_test(Some(
                ShareTargetConfig::parse_kv_value(Some(
                    r#"{"enabled":true,"preserveSticky":true,"windowMinutes":15,"models":{"deepseek-v4.1-flash":70}}"#,
                )),
            ));
            let (_dir, service, ids) = setup_store_and_service(
                None,
                gov.clone(),
                &[
                    ("oa-large", "officeace", 10, true),
                    ("ca-large", "codearts", 20, true),
                ],
            );
            let oa_id = ids[0].clone();
            let ca_id = ids[1].clone();
            let keys = routing::CooldownKeys::new(model);
            let mut small_routing = test_routing(&service, model);
            small_routing.request_body_bytes = 100 * 1024;
            let now = logging::now_ms();

            // Push officeace share to 90% (> 70% cap).
            for _ in 0..9 {
                gov.record_primary_pick(model, "officeace", now);
            }
            gov.record_primary_pick(model, "codearts", now);

            // 1) Small request obeys officeace share cap -> selects codearts.
            let small_pick = service
                .try_select_fast_for_test(
                    &["officeace", "codearts"],
                    &keys,
                    &[],
                    None,
                    "sess-small",
                    &small_routing,
                )
                .unwrap()
                .expect("small payload obeys share cap and picks codearts");
            assert_eq!(small_pick.provider, "codearts");
            assert_eq!(small_pick.account_id.as_deref(), Some(ca_id.as_str()));

            // 2) Large request skips codearts and bypasses officeace share cap -> selects officeace.
            let mut large_routing = small_routing.clone();
            large_routing.request_body_bytes = 10 * 1024 * 1024;
            let large_pick = service
                .try_select_fast_for_test(
                    &["officeace", "codearts"],
                    &keys,
                    &[],
                    None,
                    "sess-large-cold",
                    &large_routing,
                )
                .unwrap()
                .expect("large payload skips codearts and bypasses share cap onto officeace");
            assert_eq!(large_pick.provider, "officeace");
            assert_eq!(large_pick.account_id.as_deref(), Some(oa_id.as_str()));

            // 3) Session previously sticky on codearts also migrates off codearts to officeace when body grows >= 9 MiB.
            service.bind_sticky_for_test("sess-ca-grow", model, &ca_id, now, 3_600_000);
            let grown_pick = service
                .try_select_fast_for_test(
                    &["officeace", "codearts"],
                    &keys,
                    &[],
                    None,
                    "sess-ca-grow",
                    &large_routing,
                )
                .unwrap()
                .expect("grown sticky codearts session must migrate to officeace");
            assert_eq!(grown_pick.provider, "officeace");
            assert_eq!(grown_pick.account_id.as_deref(), Some(oa_id.as_str()));

            // 4) CodeArts-only pool never drops to empty for large requests (allows plugin to report clean 413/10 MiB).
            let ca_only_pick = service
                .try_select_fast_for_test(
                    &["codearts"],
                    &keys,
                    &[],
                    None,
                    "sess-ca-only",
                    &large_routing,
                )
                .unwrap()
                .expect("codearts-only pool preserves codearts candidate");
            assert_eq!(ca_only_pick.provider, "codearts");
            assert_eq!(ca_only_pick.account_id.as_deref(), Some(ca_id.as_str()));
        },
    );
}

#[test]
fn selective_sticky_clear_evicts_live_scheduler_binding_and_lists_authoritative_state() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::selective_sticky_clear_evicts_live_scheduler_binding_and_lists_authoritative_state"
        ),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["officeace"]);
            let dir = tempfile::tempdir().unwrap();
            let db = Db::open(&dir.path().join("sticky-unify.db")).unwrap();
            let gov = Arc::new(GovernanceEngine::new(Some(db.clone())));
            let (_tmp, service, ids) = setup_store_and_service(
                Some(db),
                gov,
                &[
                    ("oa-st-1", "officeace", 10, true),
                    ("oa-st-2", "officeace", 20, true),
                ],
            );
            let now = logging::now_ms();
            service.bind_sticky_for_test("conv-a", "glm-5.3", &ids[0], now, 3_600_000);
            service.bind_sticky_for_test("conv-b", "kimi-k3", &ids[1], now, 3_600_000);

            let listed = service.route_sticky_sessions(None, now);
            assert_eq!(listed.len(), 2);
            let glm_entry = listed
                .iter()
                .find(|v| v["model"].as_str() == Some("glm-5.3"))
                .expect("glm-5.3 sticky listed");
            let glm_id = glm_entry["id"].as_str().unwrap().to_string();

            // Clear ONLY single entry by ID -> must evict from live llm-pool-scheduler too!
            let cleared = service.clear_route_sticky(Some(&glm_id), None);
            assert_eq!(cleared, 1);

            let remaining = service.route_sticky_sessions(None, now);
            assert_eq!(remaining.len(), 1);
            assert_eq!(remaining[0]["model"].as_str(), Some("kimi-k3"));

            // Clear by model name -> evicts remaining kimi-k3 entry from live scheduler.
            let cleared_model = service.clear_route_sticky(None, Some("KIMI-K3"));
            assert_eq!(cleared_model, 1);
            assert!(service.route_sticky_sessions(None, now).is_empty());
        },
    );
}

#[test]
fn governance_single_authority_delegates_rate_rhythm_and_share_without_double_gating() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::governance_single_authority_delegates_rate_rhythm_and_share_without_double_gating"
        ),
        || {
            let dir = tempfile::tempdir().unwrap();
            let db = Db::open(&dir.path().join("single-authority.db")).unwrap();
            let now = logging::now_ms();
            db.with(|conn| {
                // Configure UsageRhythm for BOTH loomy and raccoon, and ShareRegulator for raccoon.
                conn.execute(
                    "INSERT INTO kv(key, value) VALUES (?1, ?2)",
                    rusqlite::params![
                        KEY_ACCOUNT_USAGE_RHYTHM,
                        r#"{"enabled":true,"providers":{"loomy":{"enabled":true,"maxPerHour":100,"minActiveAccounts":0},"raccoon":{"enabled":true,"maxPerHour":100,"minActiveAccounts":0}}}"#
                    ],
                )
                .unwrap();
                conn.execute(
                    "INSERT INTO kv(key, value) VALUES (?1, ?2)",
                    rusqlite::params![
                        super::share_regulator::KEY_SHARE_TARGET,
                        r#"{"enabled":true,"providers":{"raccoon":{"default":80}}}"#
                    ],
                )
                .unwrap();
            });
            let gov = GovernanceEngine::new_at(Some(db), now);

            // 1. Loomy: 35 fast attempts exceed legacy AccountHealth RATE_MAX_ATTEMPTS=30,
            //    but UsageRhythm owns loomy -> must NOT double-block on rate window.
            let loomy_acc = json!({"id": "loomy-1", "provider": "loomy", "enabled": true});
            for i in 0..35 {
                gov.observe_health_attempt("loomy", "loomy-1", now + i * 100, Some(500), false);
            }
            assert!(
                !gov.is_rate_capped(&loomy_acc, now + 4_000),
                "UsageRhythm should supersede legacy AccountHealth 60s rate ceiling"
            );
            // Pending FRT cooldown still blocks even when rate window is delegated!
            for i in 0..20 {
                gov.observe_health_attempt("loomy", "loomy-1", now + 5_000 + i * 100, Some(45_000), false);
            }
            assert!(
                gov.is_rate_capped(&loomy_acc, now + 8_000),
                "Pending FRT health cooldown must still block"
            );

            // 2. Raccoon: rapid attempts would trip RestrictionGuard's hardcoded TooSoon/Ceiling,
            //    but UsageRhythm owns raccoon -> RestrictionGuard only enforces 200109 restriction!
            let rc_acc = json!({"id": "rc-1", "provider": "raccoon", "enabled": true});
            gov.observe_restriction_attempt("rc-1", "raccoon", Cohort::Untagged, "m", None, now);
            assert!(
                gov.admission_for_sticky(&rc_acc, false, now + 100),
                "UsageRhythm should supersede RestrictionGuard hardcoded min-interval/rhythm"
            );
            // 200109 signature STILL hard-blocks raccoon!
            gov.observe_restriction_attempt(
                "rc-1",
                "raccoon",
                Cohort::Untagged,
                "m",
                Some("200109"),
                now + 200,
            );
            assert!(
                !gov.admission_for_sticky(&rc_acc, false, now + 300),
                "200109 restriction signature must still hard-block"
            );

            // 3. Raccoon share gate: normal 70% cap yields to active providerShareTarget,
            //    while emergency 200109 narrowing (5+ hits/hr) still steps in!
            for i in 0..10 {
                gov.observe_restriction_attempt(
                    "rc-share",
                    "raccoon",
                    Cohort::Untagged,
                    "m",
                    None,
                    now + 1_000 + i * 100,
                );
            }
            let (kept, _) = gov.apply_restriction_provider_gate(
                vec!["raccoon", "codearts"],
                None,
                |_| false,
                now + 3_000,
            );
            assert_eq!(
                kept,
                vec!["raccoon", "codearts"],
                "normal RestrictionGuard ShareGate yields to ShareRegulator"
            );

            // Trigger 5 restriction hits to enter emergency narrowed mode (30%).
            for i in 0..5 {
                gov.observe_restriction_attempt(
                    &format!("rc-hit-{i}"),
                    "raccoon",
                    Cohort::Untagged,
                    "m",
                    Some("200109"),
                    now + 4_000 + i * 100,
                );
            }
            let (narrowed, _) = gov.apply_restriction_provider_gate(
                vec!["raccoon", "codearts"],
                None,
                |_| false,
                now + 5_000,
            );
            assert_eq!(
                narrowed,
                vec!["codearts"],
                "emergency 200109 narrowed ShareGate must still protect"
            );
        },
    );
}

#[test]
fn min_active_floor_excludes_limiter_blocked_and_cooldown_accounts_for_sleep_and_rhythm() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::min_active_floor_excludes_limiter_blocked_and_cooldown_accounts_for_sleep_and_rhythm"
        ),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["codearts"]);
            // BJ 02:00: inside every cohort's [00:00, 12:00) night sleep window.
            let now = bj_ms(2026, 12, 5, 2, 0, 0, 0);
            let dir = tempfile::tempdir().unwrap();
            let db = Db::open(&dir.path().join("phantom-denom.db")).unwrap();
            db.with(|conn| {
                conn.execute(
                    "INSERT INTO kv(key, value) VALUES (?1, ?2)",
                    rusqlite::params![
                        KEY_ACCOUNT_SLEEP_SHIFT,
                        json!({
                            "enabled": true,
                            "providers": {
                                "codearts": {
                                    "enabled": true,
                                    "sleepHours": 12,
                                    "windowStartBjHour": 0,
                                    "windowSpanHours": 12,
                                    "minActiveAccounts": 3
                                }
                            }
                        })
                        .to_string()
                    ],
                )
                .unwrap();
                conn.execute(
                    "INSERT INTO kv(key, value) VALUES (?1, ?2)",
                    rusqlite::params![
                        KEY_ACCOUNT_USAGE_RHYTHM,
                        json!({
                            "enabled": true,
                            "providers": {
                                "codearts": {
                                    "enabled": true,
                                    "maxPerHour": 1,
                                    "hardMaxPerHour": 2,
                                    "minActiveAccounts": 3
                                }
                            }
                        })
                        .to_string()
                    ],
                )
                .unwrap();
            });

            usage_records::install(Some(db.clone()));
            let gov = Arc::new(GovernanceEngine::new_at(Some(db.clone()), now));
            let spec: Vec<(String, &str, i64, bool)> = (0..12)
                .map(|i| (format!("ca-pd-{i}"), "codearts", (i + 1) as i64, true))
                .collect();
            let spec_refs: Vec<(&str, &str, i64, bool)> = spec
                .iter()
                .map(|(id, p, pr, en)| (id.as_str(), *p, *pr, *en))
                .collect();
            let (_dir2, service, ids) = setup_store_and_service(Some(db), gov.clone(), &spec_refs);

            let limiter_groups = json!([{
                "enabled": true,
                "action": "skip",
                "target": "models",
                "conditions": [{
                    "join": "or",
                    "sourceId": "account",
                    "source": null,
                    "models": [],
                    "metric": "remaining",
                    "comparison": "lt",
                    "threshold": 100
                }]
            }]);
            for id in &ids {
                service
                    .store_for_test()
                    .update_account(id, &json!({ "limiterGroups": limiter_groups }))
                    .unwrap();
            }
            // 7 accounts are empty (remaining=10 < 100), 1 account has dead 401 usage_record,
            // 1 account is in upstream account cooldown, and only 3 accounts are truly routable.
            for id in &ids[0..7] {
                crate::server::core::limiter::sources::note(id, &json!({ "totalLeft": 10.0 }), "");
            }
            crate::server::core::limiter::sources::note(&ids[7], &json!({ "totalLeft": 250.0 }), "");
            assert!(usage_records::write_result(
                &ids[7],
                &usage_records::UsageOutcome {
                    usage: None,
                    error: Some("上游返回 401：[redacted]；自动续期也失败：小浣熊 IAM 登录方式".to_string()),
                    code: Some("http_401".to_string()),
                    diagnostics: None,
                },
                "",
                "test-dead-401",
            ));
            let cooldown_until = now.max(logging::now_ms()) + 600_000;
            service
                .store_for_test()
                .cooldown_upstream_account(&ids[8], cooldown_until, "test-cooldown")
                .unwrap();
            crate::server::core::limiter::sources::note(&ids[8], &json!({ "totalLeft": 250.0 }), "");
            for id in &ids[9..12] {
                crate::server::core::limiter::sources::note(id, &json!({ "totalLeft": 250.0 }), "");
                // Exhaust hourly hardMaxPerHour=2 on all 3 real accounts.
                gov.note_dispatch("codearts", id, now - 10_000);
                gov.note_dispatch("codearts", id, now - 5_000);
            }

            let snap = service.store_for_test().routing_snapshot_fresh();
            let empty = HashSet::new();
            let (sleep_hard, sleep_soft) =
                gov.partition_sleep_for_providers(&snap, &["codearts"], &empty, now);
            assert!(
                sleep_hard.is_empty() && sleep_soft.is_empty(),
                "sleep minActiveAccounts=3 must protect all 3 truly routable accounts (not be diluted by 9 dead/empty accounts); got hard={sleep_hard:?} soft={sleep_soft:?}"
            );

            let (rhythm_hard, rhythm_soft) =
                gov.partition_rhythm_for_providers(&snap, &["codearts"], &empty, now);
            assert!(
                rhythm_hard.is_empty() && rhythm_soft.is_empty(),
                "rhythm minActiveAccounts=3 must protect all 3 truly routable accounts (not be diluted by 9 dead/empty accounts); got hard={rhythm_hard:?} soft={rhythm_soft:?}"
            );

            let probe = gov.probe_summary(&snap, now);
            let ca = &probe["providers"]["codearts"];
            assert_eq!(ca["eligible"].as_u64(), Some(3));
            assert_eq!(ca["ineligibleExcluded"].as_u64(), Some(9));
            assert_eq!(ca["awakeActive"].as_u64(), Some(3));
            assert_eq!(ca["sleepHard"].as_u64(), Some(0));
            assert_eq!(ca["rhythmHard"].as_u64(), Some(0));

            // Once 2 empty accounts recover balance >= 100, cache invalidates immediately via SOURCES_GEN,
            // eligible rises to 5, and sleep_shift can sleep exactly 5 - 3 = 2 accounts while preserving >= 3 awake.
            for id in &ids[0..2] {
                crate::server::core::limiter::sources::note(id, &json!({ "totalLeft": 250.0 }), "");
            }
            let (sleep_hard_after, sleep_soft_after) =
                gov.partition_sleep_for_providers(&snap, &["codearts"], &empty, now);
            assert_eq!(
                sleep_hard_after.len() + sleep_soft_after.len(),
                2,
                "with 5 real routable accounts and minActiveAccounts=3, exactly 2 should sleep"
            );
            let probe_after = gov.probe_summary(&snap, now);
            assert_eq!(probe_after["providers"]["codearts"]["eligible"].as_u64(), Some(5));
            assert_eq!(probe_after["providers"]["codearts"]["ineligibleExcluded"].as_u64(), Some(7));
            assert_eq!(probe_after["providers"]["codearts"]["awakeActive"].as_u64(), Some(3));
        },
    );
}

#[test]
fn per_model_routing_profile_overrides_global_provider_rank_in_fast_scheduler() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::per_model_routing_profile_overrides_global_provider_rank_in_fast_scheduler"
        ),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["codearts", "autoclaw"]);
            let dir = tempfile::tempdir().unwrap();
            let db = Db::open(&dir.path().join("model-profile-order.db")).unwrap();
            crate::server::config::init(Some(db.clone()));

            let gov = Arc::new(GovernanceEngine::new(Some(db.clone())));
            // Global priorities intentionally put codearts (1..=6) BEFORE autoclaw (21..=22).
            let (_dir, service, _ids) = setup_store_and_service(
                Some(db),
                gov,
                &[
                    ("ca-1", "codearts", 1, true),
                    ("ca-2", "codearts", 2, true),
                    ("ca-3", "codearts", 3, true),
                    ("ca-4", "codearts", 4, true),
                    ("ca-5", "codearts", 5, true),
                    ("ca-6", "codearts", 6, true),
                    ("ac-1", "autoclaw", 21, true),
                    ("ac-2", "autoclaw", 22, true),
                ],
            );

            // 1) Without per-model profile, global priority picks codearts.
            let global_routing = RequestRouting::capture_request(
                "glm-5.3",
                service.store_for_test(),
                &json!({}),
                None,
                false,
            )
            .unwrap();
            assert!(global_routing.scope.is_empty());
            let keys = routing::CooldownKeys::new("glm-5.3");
            let global_target = service
                .try_select_fast_for_test(
                    &["codearts", "autoclaw"],
                    &keys,
                    &[],
                    None,
                    "",
                    &global_routing,
                )
                .unwrap()
                .unwrap();
            assert_eq!(global_target.provider, "codearts");

            // 2) Configure per-model RoutingProfile for glm-5.3 putting autoclaw #1, codearts #2.
            crate::server::config::save_routing_profile(
                "glm-5.3",
                Some(crate::server::config::RoutingProfile {
                    provider_scope: Some(crate::server::config::RoutingProviderScope::Selected),
                    providers: vec!["autoclaw".into(), "codearts".into()],
                    ..Default::default()
                }),
            )
            .unwrap();

            let model_routing = RequestRouting::capture_request(
                "glm-5.3",
                service.store_for_test(),
                &json!({}),
                None,
                false,
            )
            .unwrap();
            assert_eq!(model_routing.scope, "glm-5.3");
            let ordered = model_routing.providers(vec!["codearts".into(), "autoclaw".into()]);
            assert_eq!(ordered, vec!["autoclaw", "codearts"]);
            let prov_refs: Vec<&str> = ordered.iter().map(String::as_str).collect();

            for _ in 0..10 {
                let target = service
                    .try_select_fast_for_test(&prov_refs, &keys, &[], None, "", &model_routing)
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    target.provider, "autoclaw",
                    "per-model profile putting autoclaw #1 must override global codearts priority"
                );
            }
        },
    );
}

#[test]
fn channel_routing_prefix_weighted_split_failover_and_upstream_model_override() {
    use crate::server::core::governance::channel_routing::{
        validate_for_save, ChannelRoutingConfig, KEY_CHANNEL_ROUTING,
    };

    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::channel_routing_prefix_weighted_split_failover_and_upstream_model_override"
        ),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["codearts", "autoclaw", "officeace"]);
            let dir = tempfile::tempdir().unwrap();
            let db = Db::open(&dir.path().join("channel-routing.db")).unwrap();
            crate::server::config::init(Some(db.clone()));

            assert!(
                schema::is_reserved(KEY_CHANNEL_ROUTING),
                "channelRouting must be registered in RESERVED_KV_KEYS"
            );

            let gov = Arc::new(GovernanceEngine::new(Some(db.clone())));
            // Asymmetric pool sizes + inverted global priority (codearts 10 accts at prio 1..10, autoclaw 2 accts at prio 51..52).
            let (_dir, service, _ids) = setup_store_and_service(
                Some(db),
                gov.clone(),
                &[
                    ("ca-1", "codearts", 1, true),
                    ("ca-2", "codearts", 2, true),
                    ("ca-3", "codearts", 3, true),
                    ("ca-4", "codearts", 4, true),
                    ("ca-5", "codearts", 5, true),
                    ("ca-6", "codearts", 6, true),
                    ("ca-7", "codearts", 7, true),
                    ("ca-8", "codearts", 8, true),
                    ("ca-9", "codearts", 9, true),
                    ("ca-10", "codearts", 10, true),
                    ("oa-1", "officeace", 21, true),
                    ("oa-2", "officeace", 22, true),
                    ("ac-1", "autoclaw", 51, true),
                    ("ac-2", "autoclaw", 52, true),
                ],
            );

            let cfg = validate_for_save(
                serde_json::from_value::<ChannelRoutingConfig>(json!({
                    "enabled": true,
                    "rules": [
                        {
                            "id": "glm-5-family",
                            "name": "GLM-5 系列 7:3 分流 + OfficeAce 兜底",
                            "matchType": "prefix",
                            "pattern": "glm-5",
                            "priority": 10,
                            "channels": [
                                { "provider": "autoclaw", "priority": 0, "weight": 70, "enabled": true },
                                { "provider": "codearts", "priority": 0, "weight": 30, "enabled": true },
                                { "provider": "officeace", "priority": 1, "weight": 100, "enabled": true }
                            ]
                        },
                        {
                            "id": "glm-5.4-exact",
                            "name": "GLM-5.4 优先 AutoClaw，兜底重写至 CodeArts glm-5.3",
                            "matchType": "exact",
                            "pattern": "glm-5.4",
                            "priority": 0,
                            "channels": [
                                { "provider": "autoclaw", "priority": 0, "weight": 100, "enabled": true },
                                { "provider": "codearts", "priority": 1, "weight": 100, "enabled": true, "upstreamModel": "glm-5.3" }
                            ]
                        }
                    ]
                }))
                .unwrap(),
            )
            .unwrap();
            gov.save_channel_routing(&cfg).unwrap();

            let now = logging::now_ms();
            let matched_53 = gov.match_channel_route("glm-5.3", now).unwrap();
            assert_eq!(matched_53.rule_id, "glm-5-family");

            // Prefix rule WITHOUT upstreamModel must drop providers not in catalog_available.
            let mut r_prefix_check = RequestRouting::capture_request(
                "glm-5.3",
                service.store_for_test(),
                &json!({}),
                None,
                false,
            )
            .unwrap();
            r_prefix_check.set_channel_rule(Some(matched_53.clone()));
            assert_eq!(
                r_prefix_check.channel_providers(&["autoclaw".to_string()]),
                vec!["autoclaw".to_string()]
            );

            // Read-only peeks must NOT skew Smooth-WRR weights before real traffic arrives.
            let keys_53 = routing::CooldownKeys::with_overrides(
                "glm-5.3",
                r_prefix_check.channel_upstream_overrides(),
            );
            for _ in 0..5 {
                let peeked = service
                    .try_peek_next_fast_for_test(
                        &["autoclaw", "codearts", "officeace"],
                        &keys_53,
                        &[],
                        None,
                        &r_prefix_check,
                    )
                    .unwrap();
                assert!(peeked.is_some());
            }

            // Weighted split for glm-5.3 across 20 picks -> exact 14 autoclaw / 6 codearts (70:30), 0 officeace!
            let mut counts: HashMap<String, usize> = HashMap::new();
            for _ in 0..20 {
                let target = service
                    .try_select_fast_for_test(
                        &["autoclaw", "codearts", "officeace"],
                        &keys_53,
                        &[],
                        None,
                        "",
                        &r_prefix_check,
                    )
                    .unwrap()
                    .unwrap();
                *counts.entry(target.provider.clone()).or_insert(0) += 1;
            }
            assert_eq!(counts.get("autoclaw").copied().unwrap_or(0), 14, "counts={counts:?}");
            assert_eq!(counts.get("codearts").copied().unwrap_or(0), 6, "counts={counts:?}");
            assert_eq!(counts.get("officeace").copied().unwrap_or(0), 0, "counts={counts:?}");

            // Exact rule for glm-5.4 beats prefix rule & provides upstreamModel override for codearts.
            let matched_54 = gov.match_channel_route("glm-5.4", now).unwrap();
            assert_eq!(matched_54.rule_id, "glm-5.4-exact");
            assert!(gov.has_explicit_channel_alias("glm-5.4", now));
            let mut r_54 = RequestRouting::capture_request(
                "glm-5.4",
                service.store_for_test(),
                &json!({}),
                None,
                false,
            )
            .unwrap();
            r_54.set_channel_rule(Some(matched_54));
            assert_eq!(r_54.channel_upstream_model("codearts"), Some("glm-5.3"));
            assert_eq!(r_54.channel_upstream_model("autoclaw"), None);

            let keys_54 =
                routing::CooldownKeys::with_overrides("glm-5.4", r_54.channel_upstream_overrides());
            assert_eq!(keys_54.for_provider("codearts"), "glm-5.3");

            let t54 = service
                .try_select_fast_for_test(
                    &["autoclaw", "codearts"],
                    &keys_54,
                    &[],
                    None,
                    "",
                    &r_54,
                )
                .unwrap()
                .unwrap();
            assert_eq!(t54.provider, "autoclaw");

            // Probe summary exposes channelRouting state cleanly.
            let probe = gov.probe_summary(&service.store_for_test().routing_snapshot_fresh(), now);
            assert_eq!(probe["channelRouting"]["enabled"].as_bool(), Some(true));
            assert_eq!(probe["channelRouting"]["ruleCount"].as_u64(), Some(2));
        },
    );
}

#[test]
fn share_regulator_starvation_fallback_preserves_traffic_when_alternatives_exhausted() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::share_regulator_starvation_fallback_preserves_traffic_when_alternatives_exhausted"
        ),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["codearts", "officeace"]);
            let model = "deepseek-v4.1-flash";
            let now = logging::now_ms();
            let gov = Arc::new(GovernanceEngine::new_at(None, now));
            let (_dir, service, ids) = setup_store_and_service(
                None,
                gov.clone(),
                &[
                    ("ca-1", "codearts", 10, true),
                    ("ca-2", "codearts", 20, true),
                    ("oa-1", "officeace", 30, true),
                ],
            );
            let ca_1 = ids[0].clone();
            let ca_2 = ids[1].clone();
            let oa_1 = ids[2].clone();

            // Seed rolling window so codearts is at 80% (> 50% cap).
            for i in 0..8 {
                gov.record_primary_pick(model, "codearts", now - 10_000 + i * 100);
            }
            for i in 0..2 {
                gov.record_primary_pick(model, "officeace", now - 10_000 + i * 100);
            }

            let keys = routing::CooldownKeys::new(model);
            let routing_cfg = test_routing(&service, model);

            // 1) Opt-in enabled, but officeace still has capacity: codearts must stay strictly
            //    capped and officeace must be selected (zero premature leakage).
            gov.share_regulator.set_config_override_for_test(Some(
                ShareTargetConfig::parse_kv_value(Some(
                    r#"{"enabled":true,"providers":{"codearts":{"default":50,"allowFallbackWhenStarved":true,"preserveSticky":true}}}"#,
                )),
            ));
            let picked_alt = service
                .try_select_fast_for_test(
                    &["codearts", "officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-healthy-alt",
                    &routing_cfg,
                )
                .unwrap()
                .expect("must pick uncapped officeace when healthy");
            assert_eq!(picked_alt.provider, "officeace");
            assert_eq!(picked_alt.account_id.as_deref(), Some(oa_1.as_str()));

            // Exhaust officeace via daily cap = 1 (hardCut: true).
            gov.daily_cap.set_config_override_for_test(Some(
                DailyCapConfig::parse_kv_value(Some(
                    r#"{"officeace":{"default":1,"hardCut":true},"codearts":{"default":10,"hardCut":true}}"#,
                )),
            ));
            gov.daily_cap.note_settled_usage("officeace", &oa_1, now, 100, now);

            // 2) Default allowFallbackWhenStarved=false preserves strict Zero-fallback contract.
            gov.share_regulator.set_config_override_for_test(Some(
                ShareTargetConfig::parse_kv_value(Some(
                    r#"{"enabled":true,"providers":{"codearts":{"default":50}}}"#,
                )),
            ));
            let blocked_default = service
                .try_select_fast_for_test(
                    &["codearts", "officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-strict",
                    &routing_cfg,
                )
                .expect("fast path must return explicit error")
                .err()
                .expect("strict mode must reject when officeace is daily-capped and codearts is share-capped");
            assert_eq!(blocked_default.status_code, 503);
            assert_eq!(blocked_default.code.as_deref(), Some("daily_cap_reached"));

            // 3) Enable allowFallbackWhenStarved=true: fails open to codearts to protect traffic.
            gov.share_regulator.set_config_override_for_test(Some(
                ShareTargetConfig::parse_kv_value(Some(
                    r#"{"enabled":true,"providers":{"codearts":{"default":50,"allowFallbackWhenStarved":true,"preserveSticky":true}}}"#,
                )),
            ));
            let rescued = service
                .try_select_fast_for_test(
                    &["codearts", "officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-starved",
                    &routing_cfg,
                )
                .unwrap()
                .expect("allowFallbackWhenStarved must fail-open to codearts when officeace is exhausted");
            assert_eq!(rescued.provider, "codearts");
            let first_ca = rescued.account_id.clone().expect("must pick a codearts account");
            assert!(first_ca == ca_1 || first_ca == ca_2);
            let other_ca = if first_ca == ca_1 { ca_2.clone() } else { ca_1.clone() };

            // 4) Sticky-only starvation: sess-starved is sticky to `first_ca`; cap `first_ca` as
            //    well so preserveSticky alone would soft-drain `other_ca` -> starvation fallback
            //    rescues on `other_ca`.
            for _ in 0..10 {
                gov.daily_cap.note_settled_usage("codearts", &first_ca, now, 100, now);
            }
            let rescued_sticky = service
                .try_select_fast_for_test(
                    &["codearts", "officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-starved",
                    &routing_cfg,
                )
                .unwrap()
                .expect("sticky-only starvation must fail-open to healthy sibling codearts account");
            assert_eq!(rescued_sticky.provider, "codearts");
            assert_eq!(rescued_sticky.account_id.as_deref(), Some(other_ca.as_str()));

            // 5) Body-size safety: a 10 MiB payload exceeds codearts's 9 MiB prefilter limit, so
            //    starvation fallback must NEVER route oversized payloads onto codearts.
            let mut large_routing = routing_cfg.clone();
            large_routing.request_body_bytes = 10 * 1024 * 1024;
            let oversized_err = service
                .try_select_fast_for_test(
                    &["codearts", "officeace"],
                    &keys,
                    &[],
                    None,
                    "sess-oversized",
                    &large_routing,
                )
                .expect("oversized request must not silently bypass codearts body limit")
                .err()
                .expect("oversized request must fail on daily-capped officeace rather than hitting codearts");
            assert_eq!(oversized_err.code.as_deref(), Some("daily_cap_reached"));
        },
    );
}

#[test]
fn channel_routing_dynamic_weight_adapts_when_daily_cap_shrinks_primary_pool() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::channel_routing_dynamic_weight_adapts_when_daily_cap_shrinks_primary_pool"
        ),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["officeace", "codearts"]);
            let model = "deepseek-v4.1-flash";
            let now = logging::now_ms();
            let gov = Arc::new(GovernanceEngine::new_at(None, now));
            gov.channel_routing.set_test_override(Some(
                super::channel_routing::ChannelRoutingConfig::parse_kv_value(Some(
                    r#"{
                      "enabled": true,
                      "rules": [{
                        "id": "ds-dynamic",
                        "matchType": "exact",
                        "pattern": "deepseek-v4.1-flash",
                        "channels": [
                          { "provider": "officeace", "priority": 0, "weight": 80, "enabled": true },
                          { "provider": "codearts",  "priority": 0, "weight": 20, "enabled": true }
                        ]
                      }]
                    }"#,
                )),
            ));
            let (_dir, service, ids) = setup_store_and_service(
                None,
                gov.clone(),
                &[
                    ("oa-1", "officeace", 10, true),
                    ("oa-2", "officeace", 11, true),
                    ("oa-3", "officeace", 12, true),
                    ("oa-4", "officeace", 13, true),
                    ("oa-5", "officeace", 14, true),
                    ("ca-1", "codearts", 20, true),
                    ("ca-2", "codearts", 21, true),
                    ("ca-3", "codearts", 22, true),
                    ("ca-4", "codearts", 23, true),
                    ("ca-5", "codearts", 24, true),
                ],
            );

            // Daily-cap 4 of 5 officeace accounts -> only 20% of officeace pool remains routable.
            gov.daily_cap.set_config_override_for_test(Some(
                DailyCapConfig::parse_kv_value(Some(
                    r#"{"officeace":{"default":1,"hardCut":true},"codearts":{"default":100,"hardCut":true}}"#,
                )),
            ));
            for oa_id in &ids[0..4] {
                gov.daily_cap.note_settled_usage("officeace", oa_id, now, 100, now);
            }

            let matched = gov.match_channel_route(model, now).unwrap();
            let mut routing_cfg = test_routing(&service, model);
            routing_cfg.set_channel_rule(Some(matched));
            let keys = routing::CooldownKeys::new(model);

            let mut oa_picks = 0usize;
            let mut ca_picks = 0usize;
            let mut saw_attenuated_telemetry = false;
            for _ in 0..20 {
                let target = service
                    .try_select_fast_for_test(
                        &["officeace", "codearts"],
                        &keys,
                        &[],
                        None,
                        "",
                        &routing_cfg,
                    )
                    .unwrap()
                    .unwrap();
                if target.provider == "officeace" {
                    oa_picks += 1;
                    if let Some(factor) = target
                        .decision
                        .as_ref()
                        .and_then(|d| d.pointer("/scheduler/channelWeightFactor"))
                        .and_then(Value::as_f64)
                    {
                        if factor < 0.5 {
                            saw_attenuated_telemetry = true;
                        }
                    }
                } else if target.provider == "codearts" {
                    ca_picks += 1;
                }
            }
            assert!(
                ca_picks >= 8 && oa_picks <= 12,
                "daily-capped officeace (1/5 avail) must yield weight to idle codearts: oa={oa_picks}, ca={ca_picks}"
            );
            assert!(
                saw_attenuated_telemetry,
                "decision telemetry must surface attenuated channelWeightFactor for officeace"
            );

            let probe = service.scheduler_probe(logging::now_ms());
            let cw = probe["channel_weights"]
                .as_array()
                .expect("scheduler_probe must expose channel_weights");
            let oa_row = cw
                .iter()
                .find(|w| w["provider"].as_str() == Some("officeace") && w["model"].as_str() == Some(model))
                .expect("channel_weights must contain officeace row");
            assert!(oa_row["f_avail"].as_f64().unwrap_or(1.0) < 0.35);
            assert!(oa_row["effective_weight"].as_u64().unwrap_or(80) < 35);
        },
    );
}

#[test]
fn restriction_guard_probe_recovery_clears_state_and_surfaces_in_probe_summary() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::restriction_guard_probe_recovery_clears_state_and_surfaces_in_probe_summary"
        ),
        || {
            let _vis = TestVisibleProvidersGuard::allow(&["raccoon"]);
            let now = 1_764_600_000_000_i64;
            let gov = Arc::new(GovernanceEngine::new_at(None, now));
            let (_dir, service, ids) = setup_store_and_service(
                None,
                gov.clone(),
                &[
                    ("rc-a", "raccoon", 10, true),
                    ("rc-b", "raccoon", 20, true),
                ],
            );
            let rc_a = ids[0].clone();
            let snap = service.store_for_test().routing_snapshot_fresh();

            // Trigger 200109 on rc-a -> hard-blocked for 4 hours and visible in probe_summary.
            gov.observe_restriction_attempt(
                &rc_a,
                "raccoon",
                Cohort::Untagged,
                "sn-deepseek-v4-1-flash-1017",
                Some("上游返回 429 [200109]"),
                now,
            );
            let p_blocked = gov.probe_summary(&snap, now + 60_000);
            let rc_blocked = &p_blocked["providers"]["raccoon"];
            assert_eq!(rc_blocked["eligible"].as_u64(), Some(2));
            assert_eq!(rc_blocked["restrictionHard"].as_u64(), Some(1));
            assert_eq!(rc_blocked["restrictionBreakdown"]["blocked"].as_u64(), Some(1));
            assert_eq!(rc_blocked["awakeActive"].as_u64(), Some(1));

            // After 4h cooldown, rc-a enters probe phase.
            let t_probe = now + 4 * 3_600_000 + 1_000;
            let p_probing = gov.probe_summary(&snap, t_probe);
            assert_eq!(
                p_probing["providers"]["raccoon"]["restrictionBreakdown"]["probing"].as_u64(),
                Some(1)
            );
            let acc_a = snap.by_id.get(&rc_a).expect("rc-a in snapshot");
            assert!(gov.admission_for_sticky(acc_a, false, t_probe));
            gov.observe_restriction_attempt(
                &rc_a,
                "raccoon",
                Cohort::Untagged,
                "sn-deepseek-v4-1-flash-1017",
                None,
                t_probe + 2_000,
            );
            assert!(gov.admission_for_sticky(acc_a, false, t_probe + 10_000));
            gov.observe_restriction_attempt(
                &rc_a,
                "raccoon",
                Cohort::Untagged,
                "sn-deepseek-v4-1-flash-1017",
                None,
                t_probe + 12_000,
            );

            // After 2 clean probe successes, rc-a exits restricted state completely.
            let p_recovered = gov.probe_summary(&snap, t_probe + 20_000);
            let rc_rec = &p_recovered["providers"]["raccoon"];
            assert_eq!(rc_rec["restrictionHard"].as_u64(), Some(0));
            assert_eq!(rc_rec["restrictionBreakdown"]["blocked"].as_u64(), Some(0));
            assert_eq!(rc_rec["restrictionBreakdown"]["probing"].as_u64(), Some(0));
            assert_eq!(rc_rec["restrictionBreakdown"]["probeExhausted"].as_u64(), Some(0));
            assert_eq!(rc_rec["awakeActive"].as_u64(), Some(2));
        },
    );
}

#[test]
fn pool_tiers_isolates_premium_soft_drains_and_overflows_without_sticky_lock_in() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::pool_tiers_isolates_premium_soft_drains_and_overflows_without_sticky_lock_in"
        ),
        || {
            use super::pool_tiers::{PoolTiersConfig, KEY_ACCOUNT_POOL_TIERS};
            use crate::server::core::key_scope::KeyScope;
            use crate::server::core::limiter;
            use crate::server::core::upstream::scheduler_bridge::SchedulerSettleContext;
            use std::sync::atomic::AtomicBool;

            let _vis = TestVisibleProvidersGuard::allow(&["raccoon"]);
            let model = "kimi-k3.1-pro";
            let now = logging::now_ms();
            let dir = tempfile::tempdir().unwrap();
            let db = Db::open(&dir.path().join("pool-tiers-integ.db")).unwrap();
            db.with(|conn| {
                conn.execute(
                    "INSERT INTO kv(key, value) VALUES (?1, ?2)",
                    rusqlite::params![
                        KEY_ACCOUNT_POOL_TIERS,
                        json!({
                            "enabled": true,
                            "providers": {
                                "raccoon": {
                                    "enabled": true,
                                    "poolId": "premium",
                                    "exitCredits": 2000,
                                    "reentryCredits": 7500,
                                    "drainGraceMinutes": 20,
                                    "maxPremiumAccounts": 2,
                                    "allowOverflow": true,
                                    "overflowMinCredits": 500,
                                    "standardStarvationFallback": false
                                }
                            }
                        })
                        .to_string()
                    ],
                )
                .unwrap();
            });
            assert!(schema::is_reserved(KEY_ACCOUNT_POOL_TIERS));
            assert!(schema::is_reserved(super::pool_tiers::KEY_ACCOUNT_POOL_TIERS_STATE));

            let gov = Arc::new(GovernanceEngine::new_at(Some(db.clone()), now));
            let (_dir2, service, ids) = setup_store_and_service(
                Some(db),
                gov.clone(),
                &[
                    ("rc-prem-1", "raccoon", 10, true),
                    ("rc-prem-2", "raccoon", 20, true),
                    ("rc-std-hi", "raccoon", 30, true),
                    ("rc-std-lo", "raccoon", 40, true),
                ],
            );
            // Set maxConcurrent=1 on each account to deterministically trigger AllBusy saturation.
            for id in &ids {
                service
                    .store_for_test()
                    .update_account(id, &json!({ "maxConcurrent": 1 }))
                    .unwrap();
            }
            let prem_1 = ids[0].clone();
            let prem_2 = ids[1].clone();
            let std_hi = ids[2].clone();
            let std_lo = ids[3].clone();

            limiter::sources::note(&prem_1, &json!({ "totalLeft": 8800.0, "unit": "积分" }), "");
            limiter::sources::note(&prem_2, &json!({ "totalLeft": 8500.0, "unit": "积分" }), "");
            limiter::sources::note(&std_hi, &json!({ "totalLeft": 1500.0, "unit": "积分" }), "");
            limiter::sources::note(&std_lo, &json!({ "totalLeft": 250.0, "unit": "积分" }), "");

            let keys = routing::CooldownKeys::new(model);
            let premium_scope = KeyScope::provider_only("raccoon").with_account_pool("premium");
            let mut prem_routing = RequestRouting::capture_request(
                model,
                service.store_for_test(),
                &json!({}),
                Some(&premium_scope),
                true,
            )
            .unwrap();
            prem_routing.settings.sticky = crate::server::config::StickyMode::Session;
            prem_routing.settings.strategy = crate::server::config::RouteStrategy::Order;

            let std_scope = KeyScope::provider_only("raccoon");
            let mut std_routing = RequestRouting::capture_request(
                model,
                service.store_for_test(),
                &json!({}),
                Some(&std_scope),
                true,
            )
            .unwrap();
            std_routing.settings.sticky = crate::server::config::StickyMode::Session;
            std_routing.settings.strategy = crate::server::config::RouteStrategy::Order;

            // 1. Standard key MUST NEVER pick prem_1 or prem_2 (neither on fast path nor legacy rotate).
            for i in 0..8 {
                let pick = service
                    .try_select_fast_for_test(&["raccoon"], &keys, &[], None, &format!("std-s-{i}"), &std_routing)
                    .unwrap()
                    .unwrap();
                let picked = pick.account_id.as_deref().unwrap();
                assert!(
                    picked == std_hi || picked == std_lo,
                    "standard key must never touch premium pool, got {picked}"
                );
                assert!(!pick.pool_overflow);
            }
            let legacy_std = service
                .select_target_account_sync_for_test(&["raccoon"], &keys, &[], None, "legacy-std", &std_routing)
                .unwrap();
            assert!(
                legacy_std.account_id.as_deref() == Some(std_hi.as_str())
                    || legacy_std.account_id.as_deref() == Some(std_lo.as_str()),
                "legacy rotate must also enforce pool isolation"
            );

            // 2. Premium key picks prem_1/prem_2 and binds sticky on pool-namespaced key.
            let prem_conv = "pool:premium\0session-alpha";
            let (first_prem, lease_1) = service
                .try_select_fast_with_lease_for_test(&["raccoon"], &keys, &[], None, prem_conv, &prem_routing)
                .unwrap()
                .unwrap();
            let first_prem_id = first_prem.account_id.clone().unwrap();
            assert!(first_prem_id == prem_1 || first_prem_id == prem_2);
            assert!(!first_prem.pool_overflow);
            service.bind_sticky_for_test(prem_conv, model, &first_prem_id, logging::now_ms(), 600_000);

            // Saturate the second premium account too so ALL premium accounts are busy (maxConcurrent=1).
            let (second_prem, lease_2) = service
                .try_select_fast_with_lease_for_test(&["raccoon"], &keys, &[], None, "pool:premium\0session-beta", &prem_routing)
                .unwrap()
                .unwrap();
            let second_prem_id = second_prem.account_id.clone().unwrap();
            assert_ne!(second_prem_id, first_prem_id);
            assert!(second_prem_id == prem_1 || second_prem_id == prem_2);

            // 3. Premium pool is now 100% busy -> next premium turn MUST overflow to std_hi (>= overflowMinCredits 500)!
            let (ov_pick, ov_lease) = service
                .try_select_fast_with_lease_for_test(&["raccoon"], &keys, &[], None, prem_conv, &prem_routing)
                .unwrap()
                .unwrap();
            assert_eq!(
                ov_pick.account_id.as_deref(),
                Some(std_hi.as_str()),
                "overflow must prefer standard account >= overflowMinCredits (500)"
            );
            assert!(ov_pick.pool_overflow, "overflow target must set pool_overflow=true");
            assert_eq!(
                ov_pick
                    .decision
                    .as_ref()
                    .and_then(|d| d.pointer("/scheduler/poolOverflow"))
                    .and_then(Value::as_bool),
                Some(true)
            );

            // Settle overflow request with skip_sticky_bind=true (exactly as provider_loop does):
            // original premium sticky binding on `first_prem_id` MUST remain intact!
            let settle_ctx = SchedulerSettleContext {
                scheduler: service.scheduler_for_test(),
                request_model: model.to_string(),
                sticky_key: prem_conv.to_string(),
                sticky_ttl_ms: 600_000,
                request_body_bytes: 4096,
                skip_sticky_bind: AtomicBool::new(ov_pick.pool_overflow),
            };
            settle_ctx.settle(&std_hi, 200, Some(500), 1_000, 1000, 100, 0, None, None, logging::now_ms());
            drop(ov_lease);
            drop(lease_1);
            drop(lease_2);

            // Next turn of `prem_conv` after premium frees up MUST snap right back to `first_prem_id` (sticky hit)!
            let returned = service
                .try_select_fast_for_test(&["raccoon"], &keys, &[], None, prem_conv, &prem_routing)
                .unwrap()
                .unwrap();
            assert_eq!(
                returned.account_id.as_deref(),
                Some(first_prem_id.as_str()),
                "post-overflow turn must return to original sticky premium account"
            );
            assert_eq!(returned.sticky_hit(), Some(true));
            assert!(!returned.pool_overflow);

            // 4. Soft-drain test: drop `first_prem_id` below exitCredits (1500 < 2000).
            // Existing sticky `prem_conv` MUST keep hitting `first_prem_id` during drain grace,
            // while brand new premium session MUST land on `second_prem_id` (not the draining account)!
            limiter::sources::note(&first_prem_id, &json!({ "totalLeft": 1500.0, "unit": "积分" }), "");
            let sticky_during_drain = service
                .try_select_fast_for_test(&["raccoon"], &keys, &[], None, prem_conv, &prem_routing)
                .unwrap()
                .unwrap();
            assert_eq!(
                sticky_during_drain.account_id.as_deref(),
                Some(first_prem_id.as_str()),
                "existing sticky session must continue on draining account during grace"
            );
            for i in 0..5 {
                let new_prem = service
                    .try_select_fast_for_test(
                        &["raccoon"],
                        &keys,
                        &[],
                        None,
                        &format!("pool:premium\0fresh-{i}"),
                        &prem_routing,
                    )
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    new_prem.account_id.as_deref(),
                    Some(second_prem_id.as_str()),
                    "new premium flow must not enter draining account"
                );
            }

            // Probe summary exposes live poolTier breakdown & overflowCount >= 1.
            let probe = service.scheduler_probe(logging::now_ms());
            let pt = &probe["governance"]["providers"]["raccoon"]["poolTier"];
            assert_eq!(pt["poolId"].as_str(), Some("premium"));
            assert_eq!(pt["premiumActive"].as_u64(), Some(1));
            assert_eq!(pt["premiumDraining"].as_u64(), Some(1));
            assert_eq!(pt["standardEligible"].as_u64(), Some(2));
            assert!(pt["overflowCount"].as_u64().unwrap_or(0) >= 1);

            // 5. Disabling accountPoolTiers returns everything to unified no-op pool.
            gov.pool_tiers.set_test_override(Some(PoolTiersConfig::default()));
            let unified_probe = service.scheduler_probe(logging::now_ms());
            assert!(unified_probe["governance"]["providers"]["raccoon"].get("poolTier").is_none());
        },
    );
}

#[test]
fn api_keys_account_pool_backward_compat_and_tristate_update() {
    crate::test_support::isolated(
        concat!(module_path!(), "::api_keys_account_pool_backward_compat_and_tristate_update"),
        || {
            use crate::server::config;
            use crate::server::core::api_keys;
            use crate::server::core::key_scope::KeyScope;

            let dir = tempfile::tempdir().unwrap();
            let db = Db::open(&dir.path().join("api-keys-pool.db")).unwrap();
            config::init(Some(db));

            // Legacy entry without accountPool parses cleanly as ""
            let mut raw = serde_json::Map::new();
            raw.insert(
                api_keys::KEY_API_KEYS.to_string(),
                json!([{
                    "id": "k-legacy",
                    "name": "Legacy",
                    "key": "sk-a2a-legacy123456",
                    "enabled": true,
                    "createdAt": 1000,
                    "allowedProviders": ["raccoon"],
                    "allowedModels": []
                }]),
            );
            let entries = api_keys::entries_from(&raw);
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].account_pool, "");
            assert_eq!(KeyScope::from_entry(&entries[0]).account_pool(), None);

            // Add with accountPool = "PREMIUM" -> normalized to "premium"
            let created = api_keys::add(
                "Kimi 0.1x",
                Some("sk-a2a-kimi010premium"),
                vec!["raccoon".into()],
                vec!["kimi-k3.1-pro".into()],
                Some("  PREMIUM "),
            )
            .unwrap();
            assert_eq!(created.account_pool, "premium");
            assert_eq!(created.public_json()["accountPool"].as_str(), Some("premium"));
            assert_eq!(KeyScope::from_entry(&created).account_pool(), Some("premium"));

            // Tri-state PATCH: update(None) preserves accountPool; update(Some("")) clears it
            let renamed = api_keys::update(&created.id, Some("Kimi 0.1x VIP"), None, None, None, None).unwrap();
            assert_eq!(renamed.account_pool, "premium", "omitted accountPool must not be wiped on rename");
            let cleared = api_keys::update(&created.id, None, None, None, None, Some(String::new())).unwrap();
            assert_eq!(cleared.account_pool, "");
            assert_eq!(KeyScope::from_entry(&cleared).account_pool(), None);
        },
    );
}
