use super::*;
use serde_json::json;

fn source(id: &str, remaining: f64, models: &[&str]) -> QuotaSource {
    serde_json::from_value(json!({
        "id": id, "label": id, "remaining": remaining, "total": 100,
        "used": 100.0 - remaining, "models": models,
    }))
    .unwrap()
}

fn condition(id: &str, models: &[&str]) -> Condition {
    Condition {
        join: Join::Or,
        source_id: id.into(),
        source: None,
        models: models.iter().map(|model| (*model).into()).collect(),
        metric: Metric::Remaining,
        comparison: Comparison::Lte,
        threshold: 10.0,
        window: None,
    }
}

fn facts(sources: Vec<QuotaSource>) -> sources::Facts {
    sources::Facts::from([(
        "account".into(),
        sources::SourceFacts {
            sources,
            ..Default::default()
        },
    )])
}

fn group(conditions: Vec<Condition>) -> Group {
    Group {
        enabled: true,
        action: Action::Skip,
        target: Target::Models,
        conditions,
    }
}

#[test]
fn comparisons_respect_exact_threshold_boundaries() {
    let mut c = condition("daily", &[]);
    for (comparison, expected) in [
        (Comparison::Lt, false),
        (Comparison::Lte, true),
        (Comparison::Gte, true),
    ] {
        c.comparison = comparison;
        assert_eq!(compare(10.0, &c), expected);
    }
}

#[test]
fn missing_nonfinite_expired_and_other_channel_quotas_do_not_block() {
    let account = json!({"id":"account","quotaChannel":"paid"});
    let c = condition("daily", &[]);
    assert!(
        !read(
            &account,
            &c,
            &sources::Facts::new(),
            &counter::Facts::new(),
            1000
        )
        .hit
    );
    for index in 0..4 {
        let mut quota = source("daily", 0.0, &[]);
        match index {
            0 => quota.remaining = Some(f64::NAN),
            1 => quota.ends_at = 1000,
            2 => quota.channel = "free".into(),
            3 => quota.starts_at = 1001,
            _ => unreachable!(),
        }
        let value = read(
            &account,
            &c,
            &facts(vec![quota]),
            &counter::Facts::new(),
            1000,
        );
        assert!(!value.hit, "case={index}");
    }
}

#[test]
fn only_matching_and_branches_contribute_blocked_models() {
    let account = json!({"id":"account"});
    let facts = facts(vec![
        source("a", 0.0, &[]),
        source("b", 90.0, &[]),
        source("c", 0.0, &[]),
    ]);
    let mut second = condition("b", &["model-b"]);
    second.join = Join::And;
    let group = group(vec![
        condition("a", &["model-a"]),
        second,
        condition("c", &["model-c"]),
    ]);
    let result = state(&account, &group, &facts, &counter::Facts::new(), 1000);
    assert!(result.hit);
    assert!(!result.account);
    assert_eq!(result.models, ["model-c"]);
}

#[test]
fn disabled_groups_do_not_block_and_account_targets_block_all_models() {
    let account = json!({"id":"account"});
    let facts = facts(vec![source("daily", 0.0, &[])]);
    let mut group = group(vec![condition("daily", &["model-a"])]);
    group.enabled = false;
    assert!(!state(&account, &group, &facts, &counter::Facts::new(), 1000).hit);
    group.enabled = true;
    group.target = Target::Account;
    assert!(state(&account, &group, &facts, &counter::Facts::new(), 1000).account);
}

#[test]
fn local_counts_from_the_previous_window_do_not_block_the_new_window() {
    let account = json!({"id":"account"});
    let mut c = condition("local", &[]);
    c.metric = Metric::Tokens;
    c.comparison = Comparison::Gte;
    c.window = Some(Window {
        reset: Reset::Fixed,
        seconds: 60,
        ..Default::default()
    });
    let mut count = counter::Count::default();
    count.tokens = 100;
    count.start = 0;
    let counts = counter::Facts::from([(("account".into(), counter::key(&c)), count)]);
    assert!(read(&account, &c, &sources::Facts::new(), &counts, 59_999).hit);
    assert!(!read(&account, &c, &sources::Facts::new(), &counts, 60_000).hit);
}

#[test]
fn invalid_limits_and_out_of_scope_models_are_rejected() {
    let base = json!([{"conditions":[{"sourceId":"local","metric":"tokens","comparison":"gte","threshold":10,"window":{"reset":"fixed","seconds":60}}]}]);
    assert!(groups::normalize_groups(&base).is_ok());
    for threshold in [
        json!(0),
        json!(-1),
        json!(0.5),
        json!(9_007_199_254_740_992u64),
    ] {
        let mut value = base.clone();
        value[0]["conditions"][0]["threshold"] = threshold;
        assert!(groups::normalize_groups(&value).is_err());
    }
    let mut value = base.clone();
    value[0]["conditions"][0]["window"]["seconds"] = json!(59);
    assert!(groups::normalize_groups(&value).is_err());
    value = base;
    value[0]["conditions"][0]["models"] = json!(["outside"]);
    value[0]["conditions"][0]["source"] =
        json!({"id":"local","label":"local","models":["allowed"]});
    assert!(groups::normalize_groups(&value).is_err());
}

#[test]
fn blocked_single_detail_and_disable_hit_single_handle_zero_groups_balance_and_local_counts() {
    crate::test_support::isolated(
        concat!(
            module_path!(),
            "::blocked_single_detail_and_disable_hit_single_handle_zero_groups_balance_and_local_counts"
        ),
        || {
            let now = crate::server::logging::now_ms();
            // 1. 无 Skip 规则快速返回 None
            let no_rules = json!({ "id": "eval-no-rules", "limiterGroups": [] });
            assert_eq!(blocked_single_detail(&no_rules, "m", now), None);
            assert!(!disable_hit_single(&no_rules, now));

            // 2. 余额不足 Skip 规则：is_local=false，透传 resetsAt；且 blocked_with_lazy_counts 不触发计数锁
            let reset_at = now + 180_000;
            let bal_id = "eval-single-bal-1";
            sources::note(
                bal_id,
                &json!({
                    "quotaSources": [{
                        "id": "daily",
                        "label": "daily",
                        "remaining": 2.0,
                        "total": 100.0,
                        "used": 98.0,
                        "resetsAt": reset_at
                    }]
                }),
                "",
            );
            let bal_acc = json!({
                "id": bal_id,
                "limiterGroups": [{
                    "enabled": true,
                    "action": "skip",
                    "target": "account",
                    "conditions": [{
                        "join": "or",
                        "sourceId": "daily",
                        "metric": "remaining",
                        "comparison": "lte",
                        "threshold": 10.0
                    }]
                }]
            });
            let info = blocked_single_detail(&bal_acc, "any-model", now)
                .expect("balance limiter should block");
            assert!(!info.is_local);
            assert_eq!(info.reset_at_ms, Some(reset_at));

            let empty_counts = counter::Facts::new();
            let mut lazy_counts: Option<counter::Facts> = None;
            assert!(blocked_with_lazy_counts(
                &bal_acc,
                "any-model",
                &sources::snapshot_arcs(),
                &empty_counts,
                &mut lazy_counts,
                now,
            ));
            assert!(
                lazy_counts.is_none(),
                "balance-only Skip rules must not touch global counter::facts()"
            );

            // 3. Disable 规则命中判定
            let dis_acc = json!({
                "id": bal_id,
                "limiterGroups": [{
                    "enabled": true,
                    "action": "disable",
                    "target": "account",
                    "conditions": [{
                        "join": "or",
                        "sourceId": "daily",
                        "metric": "remaining",
                        "comparison": "lt",
                        "threshold": 5.0
                    }]
                }]
            });
            assert!(disable_hit_single(&dis_acc, now));
            assert!(!disable_hit_single(&json!({ "id": "missing", "limiterGroups": dis_acc["limiterGroups"].clone() }), now));

            // 4. 本地计数器（Requests）Skip 规则：is_local=true
            let dir = tempfile::tempdir().unwrap();
            let db = crate::server::db::Db::open(&dir.path().join("limiter-local.db")).unwrap();
            counter::install(Some(db));
            let local_id = "eval-single-local-1";
            let local_acc = json!({
                "id": local_id,
                "limiterGroups": [{
                    "enabled": true,
                    "action": "skip",
                    "target": "account",
                    "conditions": [{
                        "join": "or",
                        "sourceId": "local",
                        "metric": "requests",
                        "comparison": "gte",
                        "threshold": 1.0,
                        "window": { "reset": "fixed", "seconds": 300 }
                    }]
                }]
            });
            counter::refresh(&[local_acc.clone()]);
            assert_eq!(blocked_single_detail(&local_acc, "m", now), None);
            assert!(counter::note(local_id, "req-local-1", "m", "", 100, now));
            let local_info = blocked_single_detail(&local_acc, "m", now)
                .expect("local counter limiter should block after threshold hit");
            assert!(local_info.is_local);
            assert!(local_info.reset_at_ms.is_some_and(|at| at > now));
        },
    );
}
