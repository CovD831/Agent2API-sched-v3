use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::server::config::error_policy::{CooldownMode, CooldownScope, ErrorRule};
use crate::server::logging;

use super::{sql, store::AccountStore, store_util::truncate_chars};

const PROVIDER_STATE: &str = "routingProviderCooldowns";
const POLICY_COOLDOWN_CACHE_TTL: Duration = Duration::from_secs(10);
/// 上游**明确给的**恢复时刻的宽松上限：与 `store_admin` 的 `RATE_LIMIT_GIVEN_MAX_MS`、
/// `sql::stream_limits` 同一口径（8 天）。它只约束上游值，规则自己的兜底另有更低的上限。
const UPSTREAM_RESET_MAX_MS: i64 = 8 * 86_400_000;

/// [`AccountStore::clear_policy_cooldown`] 清掉并落盘成功的冷却，按范围分开。
/// 三个字段对应它清的三个键：账号自己的 `@account`、本家对这个模型的共享条目、
/// 本家全部模型的 `@provider` —— 恢复事件要说清解除的是哪一层。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ClearedCooldown {
    pub account: bool,
    pub model: bool,
    pub provider: bool,
}

/// 一次加载整份提供商共享冷却映射，供批量列表装饰和限流判定复用，避免按账号逐条查库。
pub(crate) struct PolicyCooldownState {
    providers: Arc<Value>,
}

impl PolicyCooldownState {
    pub(crate) fn cooldown_for(&self, provider: &str, model: &str, now: i64) -> Option<Value> {
        pick_policy_cooldown(&self.providers, provider, model, now)
    }
}

fn pick_policy_cooldown(state: &Value, provider: &str, model: &str, now: i64) -> Option<Value> {
    let limits = state.get(provider)?;
    [limits.get(model), limits.get("@provider")]
        .into_iter()
        .flatten()
        .filter(|entry| entry["resetAt"].as_i64().is_some_and(|at| at > now))
        .max_by_key(|entry| entry["resetAt"].as_i64().unwrap_or(0))
        .cloned()
}

impl AccountStore {
    fn load_policy_cooldowns_cached(&self) -> Arc<Value> {
        if let Ok(guard) = self.policy_cooldown_cache().read() {
            if let Some((state, at)) = guard.as_ref() {
                if at.elapsed() < POLICY_COOLDOWN_CACHE_TTL {
                    return state.clone();
                }
            }
        }
        let _refresh = self
            .policy_cooldown_refresh()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let stale = if let Ok(guard) = self.policy_cooldown_cache().read() {
            if let Some((state, at)) = guard.as_ref() {
                if at.elapsed() < POLICY_COOLDOWN_CACHE_TTL {
                    return state.clone();
                }
                Some(state.clone())
            } else {
                None
            }
        } else {
            None
        };
        let loaded = self
            .database()
            .and_then(|db| db.with_read(|conn| load_providers(conn)))
            .and_then(Result::ok);
        match loaded {
            Some(value) => {
                let providers = Arc::new(value);
                if let Ok(mut guard) = self.policy_cooldown_cache().write() {
                    *guard = Some((providers.clone(), Instant::now()));
                }
                providers
            }
            None => stale.unwrap_or_else(|| Arc::new(json!({}))),
        }
    }

    pub(crate) fn update_policy_cooldown_cache(&self, state: Value) {
        let providers = Arc::new(state);
        if let Ok(mut guard) = self.policy_cooldown_cache().write() {
            *guard = Some((providers, Instant::now()));
        }
    }

    pub(crate) fn invalidate_policy_cooldown_cache(&self) {
        if let Ok(mut guard) = self.policy_cooldown_cache().write() {
            *guard = None;
        }
    }

    pub(crate) fn mark_policy_cooldown(&self, account_id: &str, model: &str, scope: CooldownScope,
        status: i32, code: Option<i64>, reset_at: Option<i64>, message: &str, rule: &ErrorRule, floor_ms: u64) -> Option<Value> {
        let guard = self.guard();
        let mut record = self.record_by_id(&guard, account_id)?;
        let now = logging::now_ms();
        let provider = record.provider().to_string();
        let (key, previous) = match scope {
            CooldownScope::Provider => ("@provider".to_string(), self.with_conn(&guard, |conn| load_providers(conn)).ok()
                .and_then(|state| state.get(&provider).and_then(|models| models.get("@provider")).cloned())),
            CooldownScope::Account => ("@account".into(), record.get("routingCooldowns").and_then(|limits| limits.get("@account")).cloned()),
            _ => (model.to_string(), record.get("rateLimits").and_then(|limits| limits.get(model)).cloned()),
        };
        let entry = cooldown_entry(previous.as_ref(), status, code, reset_at, message, rule, scope, floor_ms, now);
        let saved = match scope {
            CooldownScope::Provider => {
                let updated = self.with_conn(&guard, |conn| {
                    let mut state = load_providers(conn)?;
                    if let Some(providers) = state.as_object_mut() {
                        providers.retain(|_, limits| {
                            if let Some(models) = limits.as_object_mut() {
                                models.retain(|_, entry| entry["resetAt"].as_i64().is_some_and(|at| at.saturating_add(1_800_000) > now));
                                !models.is_empty()
                            } else { false }
                        });
                    }
                    if !state.is_object() { state = json!({}); }
                    if !state[&provider].is_object() { state[&provider] = json!({}); }
                    state[&provider][&key] = entry.clone();
                    save_providers(conn, &state)?;
                    Ok(state)
                });
                match updated {
                    Ok(state) => {
                        self.update_policy_cooldown_cache(state);
                        true
                    }
                    Err(_) => {
                        self.invalidate_policy_cooldown_cache();
                        false
                    }
                }
            }
            _ => {
                let field = if scope == CooldownScope::Account { "routingCooldowns" } else { "rateLimits" };
                let mut limits = record.get(field).filter(|value| value.is_object()).cloned().unwrap_or_else(|| json!({}));
                if let Some(object) = limits.as_object_mut() {
                    object.retain(|_, entry| entry["resetAt"].as_i64().or_else(|| entry["resetAt"].as_f64().filter(|value| value.is_finite()).map(|value| value as i64))
                        .is_some_and(|at| at.saturating_add(1_800_000) > now));
                    if object.len() >= 1024 && !object.contains_key(&key) { return None; }
                }
                limits[&key] = entry.clone(); record.set(field, limits); record.set_updated_at(now);
                self.with_conn(&guard, |conn| sql::update_in_place(conn, &record)).is_ok()
            }
        };
        saved.then_some(entry)
    }

    pub(crate) fn policy_cooldown_snapshot(&self) -> PolicyCooldownState {
        PolicyCooldownState {
            providers: self.load_policy_cooldowns_cached(),
        }
    }

    pub(crate) fn policy_cooldown_for(&self, provider: &str, model: &str) -> Option<Value> {
        let state = self.load_policy_cooldowns_cached();
        pick_policy_cooldown(&state, provider, model, logging::now_ms())
    }

    pub(crate) fn needs_cooldown_clear_on_success(&self, account_id: &str, provider: &str, model: &str) -> bool {
        if self.route_account(account_id).is_some_and(|account| {
            account.get("rateLimits").and_then(|limits| limits.get(model)).is_some()
                || account
                    .get("routingCooldowns")
                    .and_then(Value::as_object)
                    .is_some_and(|limits| !limits.is_empty())
        }) {
            return true;
        }
        let Ok(guard) = self.policy_cooldown_cache().read() else {
            return true;
        };
        match guard.as_ref() {
            Some((state, _)) => state
                .get(provider)
                .and_then(Value::as_object)
                .is_some_and(|limits| limits.contains_key(model) || limits.contains_key("@provider")),
            None => true,
        }
    }

    pub(crate) fn clear_provider_policy_cooldowns(&self, account_id: &str) -> Result<usize, String> {
        let guard = self.guard();
        let record = self.record_by_id(&guard, account_id).ok_or_else(|| "账号不存在".to_string())?;
        let provider = record.provider().to_string();
        let res = self.with_conn(&guard, |conn| {
            let mut state = load_providers(conn)?;
            let removed = state.as_object_mut().and_then(|object| object.remove(&provider));
            let count = removed.as_ref().and_then(Value::as_object).map_or(0, |entries| entries.len());
            if removed.is_some() {
                save_providers(conn, &state)?;
                Ok((count, Some(state)))
            } else {
                Ok((count, None))
            }
        });
        match res {
            Ok((count, next_state)) => {
                if let Some(state) = next_state {
                    self.update_policy_cooldown_cache(state);
                }
                if count > 0 {
                    crate::server::core::upstream::scheduler_bridge::notify_global_provider_cooldown_cleared(&provider);
                }
                Ok(count)
            }
            Err(_) => {
                self.invalidate_policy_cooldown_cache();
                Err("提供商共享冷却清除失败".to_string())
            }
        }
    }

    /// 清掉这个账号的账号级冷却，以及本家作用于该模型的共享冷却。
    ///
    /// 返回**落盘成功**的清除结果（按范围分开；写库失败的范围按未解除报）：
    /// 转发成功路径靠它发恢复事件，冷却还在就不能说已解除。共享条目只报仍在生效的；
    /// 账号级条目清掉了就报，与改动前一致。
    pub(crate) fn clear_policy_cooldown(&self, account_id: &str, model: &str) -> ClearedCooldown {
        let guard = self.guard();
        let Some(mut record) = self.record_by_id(&guard, account_id) else {
            return ClearedCooldown::default();
        };
        let now = logging::now_ms();
        let mut cleared_account = false;
        let mut changed_account = false;
        if let Some(mut limits) = record.get("routingCooldowns").filter(|value| value.is_object()).cloned() {
            if let Some(object) = limits.as_object_mut() {
                if object.remove("@account").is_some() {
                    cleared_account = true;
                }
                object.retain(|_, entry| entry["resetAt"].as_i64().is_some_and(|at| at > now));
            }
            if record.get("routingCooldowns") != Some(&limits) {
                if limits.as_object().is_some_and(|object| object.is_empty()) {
                    record.remove("routingCooldowns");
                } else {
                    record.set("routingCooldowns", limits);
                }
                record.set_updated_at(now);
                // 写库失败时条目还在：不算解除
                let saved = self.with_conn(&guard, |conn| sql::update_in_place(conn, &record)).is_ok();
                cleared_account &= saved;
                changed_account = saved;
            }
        }
        let provider = record.provider().to_string();
        let mut changed_provider = None;
        // 结果由写库这一步给出：任何一步出错都按未解除报
        let updated = self.with_conn(&guard, |conn| {
            let mut state = load_providers(conn)?;
            let before = state.clone();
            let mut cleared = ClearedCooldown::default();
            if let Some(object) = state.get_mut(&provider).and_then(Value::as_object_mut) {
                // 这家提供商的这个模型刚请求成功：作用于它的共享冷却已被证伪，未到期也一并解除
                let in_effect = |entry: &Value| entry["resetAt"].as_i64().is_some_and(|at| at > now);
                cleared.model = object.remove(model).is_some_and(|entry| in_effect(&entry));
                cleared.provider = object.remove("@provider").is_some_and(|entry| in_effect(&entry));
                if object.is_empty() {
                    if let Some(map) = state.as_object_mut() {
                        map.remove(&provider);
                    }
                }
            }
            if state != before {
                save_providers(conn, &state)?;
                changed_provider = Some(state);
            }
            Ok(cleared)
        });
        if changed_account {
            let notify_model = if cleared_account { None } else { Some(model) };
            crate::server::core::upstream::scheduler_bridge::notify_global_cooldown_cleared(
                account_id,
                notify_model,
            );
        }
        let cleared_shared = match updated {
            Ok(cleared) => {
                if let Some(state) = changed_provider {
                    self.update_policy_cooldown_cache(state);
                    crate::server::core::upstream::scheduler_bridge::notify_global_provider_cooldown_cleared(&provider);
                }
                cleared
            }
            Err(_) => {
                self.invalidate_policy_cooldown_cache();
                ClearedCooldown::default()
            }
        };
        ClearedCooldown {
            account: cleared_account,
            ..cleared_shared
        }
    }
}

pub(crate) fn cooldown_entry(previous: Option<&Value>, status: i32, code: Option<i64>, reset_at: Option<i64>,
    message: &str, rule: &ErrorRule, scope: CooldownScope, floor_ms: u64, now: i64) -> Value {
    // 上游给的恢复时刻最多只认到 8 天后；旧条目里超出上限的值在「只延不缩」合并时同样按上限计
    let cap = now.saturating_add(UPSTREAM_RESET_MAX_MS);
    let previous_at = previous.and_then(|entry| entry["resetAt"].as_i64()
        .or_else(|| entry["resetAt"].as_f64().filter(|value| value.is_finite()).map(|value| value as i64))).unwrap_or(0).min(cap);
    let guessed_before = previous.and_then(|entry| entry["guessed"].as_bool()).unwrap_or(false);
    let strikes = if now.saturating_sub(previous_at) <= 1_800_000 {
        previous.and_then(|entry| entry["strikes"].as_u64()).unwrap_or(0).saturating_add(1)
    } else { 1 };
    let given = reset_at.filter(|at| *at > now && *at <= (1_i64 << 53) - 1 && chrono::DateTime::from_timestamp_millis(*at).is_some())
        .map(|at| at.min(cap));
    let delay = if rule.exponential { rule.fallback_seconds.saturating_mul(1u64 << strikes.saturating_sub(1).min(30)).min(rule.fallback_cap_seconds) }
        else { rule.fallback_seconds };
    let floor = now.saturating_add(floor_ms.min(i64::MAX as u64) as i64);
    let fallback = now.saturating_add(delay.saturating_mul(1000).min(i64::MAX as u64) as i64).max(floor);
    let fresh = match given {
        Some(at) if rule.cooldown == CooldownMode::Fixed => at.max(fallback),
        Some(at) => at.max(floor),
        None => fallback,
    };
    let until = if given.is_some() && guessed_before { fresh } else { fresh.max(previous_at) };
    let previous_kept = !(given.is_some() && guessed_before) && previous_at > fresh;
    let guessed = if previous_kept { guessed_before } else { given.is_none() || given.is_some_and(|at| fresh > at) };
    json!({ "status": status, "code": code, "resetAt": until, "message": truncate_chars(message, 300),
        "at": now, "strikes": strikes, "guessed": guessed, "kind": rule.kind, "ruleId": rule.id,
        "scope": scope, "timeSource": if guessed { "fallback" } else { "upstream" } })
}

fn load_providers(conn: &rusqlite::Connection) -> rusqlite::Result<Value> {
    use rusqlite::OptionalExtension;
    let value: Option<String> = conn.query_row("SELECT value FROM kv WHERE key = ?1", [PROVIDER_STATE], |row| row.get(0)).optional()?;
    Ok(value.and_then(|value| serde_json::from_str(&value).ok()).filter(Value::is_object).unwrap_or_else(|| json!({})))
}

fn save_providers(conn: &rusqlite::Connection, value: &Value) -> rusqlite::Result<()> {
    conn.execute("INSERT INTO kv(key,value) VALUES (?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        rusqlite::params![PROVIDER_STATE, value.to_string()])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::server::{
        config::error_policy::{CooldownMode, CooldownScope, ErrorAction, ErrorKind, ErrorRule},
        core::account_store::AccountStore,
        db::Db,
    };

    #[test]
    fn provider_policy_cooldown_cache_updates_and_clears_immediately() {
        crate::test_support::isolated(
            concat!(module_path!(), "::provider_policy_cooldown_cache_updates_and_clears_immediately"),
            || {
                let dir = tempfile::tempdir().unwrap();
                let db = Db::open(&dir.path().join("policy-cd.db")).unwrap();
                let store = AccountStore::with_db(Some(db));
                let account = store
                    .add_custom_account("custom-p1", &json!({"apiKey": "sk-1"}), Some("A1"))
                    .unwrap()
                    .account;
                let id = account["id"].as_str().unwrap();

                assert!(store.policy_cooldown_for("custom-p1", "gpt-test").is_none());
                assert!(store.policy_cooldown_snapshot().cooldown_for("custom-p1", "gpt-test", 0).is_none());

                let rule = ErrorRule {
                    id: "rl-provider".into(),
                    name: "Provider RL".into(),
                    kind: ErrorKind::RateLimit,
                    statuses: vec![429],
                    code: String::new(),
                    provider: "*".into(),
                    model: String::new(),
                    enabled: true,
                    action: ErrorAction::SwitchProvider,
                    cooldown: CooldownMode::Fixed,
                    fallback_seconds: 60,
                    exponential: false,
                    fallback_cap_seconds: 60,
                    scope: CooldownScope::Provider,
                };
                let entry = store
                    .mark_policy_cooldown(id, "gpt-test", CooldownScope::Provider, 429, None, None, "rate limited", &rule, 0)
                    .expect("provider cooldown entry must be saved");

                let cached = store
                    .policy_cooldown_for("custom-p1", "gpt-test")
                    .expect("policy_cooldown_for must hit immediately after mark_policy_cooldown");
                assert_eq!(cached["resetAt"], entry["resetAt"]);
                assert!(store
                    .policy_cooldown_snapshot()
                    .cooldown_for("custom-p1", "gpt-test", 0)
                    .is_some());

                assert_eq!(store.clear_provider_policy_cooldowns(id).unwrap(), 1);
                assert!(store.policy_cooldown_for("custom-p1", "gpt-test").is_none());
                assert!(store.policy_cooldown_snapshot().cooldown_for("custom-p1", "gpt-test", 0).is_none());
            },
        );
    }

    #[test]
    fn needs_cooldown_clear_on_success_skips_clean_accounts_and_detects_active_marks() {
        crate::test_support::isolated(
            concat!(module_path!(), "::needs_cooldown_clear_on_success_skips_clean_accounts_and_detects_active_marks"),
            || {
                let dir = tempfile::tempdir().unwrap();
                let db = Db::open(&dir.path().join("fast-clear.db")).unwrap();
                let store = AccountStore::with_db(Some(db));
                let account = store
                    .add_custom_account("custom-p1", &json!({"apiKey": "sk-1"}), Some("A1"))
                    .unwrap()
                    .account;
                let id = account["id"].as_str().unwrap();

                // Warm policy cooldown cache with empty state first.
                let _ = store.policy_cooldown_snapshot();
                assert!(!store.needs_cooldown_clear_on_success(id, "custom-p1", "gpt-test"));

                let model_rule = ErrorRule {
                    id: "rl-model".into(),
                    name: "Model RL".into(),
                    kind: ErrorKind::RateLimit,
                    statuses: vec![429],
                    code: String::new(),
                    provider: "*".into(),
                    model: String::new(),
                    enabled: true,
                    action: ErrorAction::SwitchAccount,
                    cooldown: CooldownMode::Fixed,
                    fallback_seconds: 60,
                    exponential: false,
                    fallback_cap_seconds: 60,
                    scope: CooldownScope::Model,
                };
                store
                    .mark_policy_cooldown(id, "gpt-test", CooldownScope::Model, 429, None, None, "rl", &model_rule, 0)
                    .unwrap();
                assert!(store.needs_cooldown_clear_on_success(id, "custom-p1", "gpt-test"));
                assert!(store.clear_rate_limit(id, "gpt-test"));
                assert!(!store.needs_cooldown_clear_on_success(id, "custom-p1", "gpt-test"));

                let provider_rule = ErrorRule {
                    scope: CooldownScope::Provider,
                    ..model_rule
                };
                store
                    .mark_policy_cooldown(id, "gpt-test", CooldownScope::Provider, 429, None, None, "rl", &provider_rule, 0)
                    .unwrap();
                assert!(store.needs_cooldown_clear_on_success(id, "custom-p1", "gpt-test"));
            },
        );
    }

    fn rate_limit_rule() -> ErrorRule {
        crate::server::config::error_policy::default_rules()
            .into_iter()
            .find(|rule| rule.kind == ErrorKind::RateLimit)
            .expect("默认规则含请求限流")
    }

    /// 临时库 + 一条 workbuddy 账号：返回 (库守卫, 存储, 账号 id)。守卫要持有到用例结束。
    fn temp_store(uid: &str) -> (crate::server::db::test_temp::TempDb, AccountStore, String) {
        let (db, guard) = crate::server::db::test_temp::TempDb::open("policy-cooldowns");
        let store = AccountStore::with_db(Some(db));
        let id = store
            .add_account(&json!({ "auth": { "accessToken": "at" }, "account": { "uid": uid } }), None, None)
            .expect("临时账号应当能建起来")["id"]
            .as_str()
            .expect("公开形态应带 id")
            .to_string();
        (guard, store, id)
    }

    #[test]
    fn cooldown_cap_upstream_reset_beyond_eight_days_is_clamped() {
        let now = 1_700_000_000_000;
        let rule = rate_limit_rule();
        let entry = super::cooldown_entry(None, 429, None, Some(now + 9 * 86_400_000), "限流", &rule, CooldownScope::Model, 0, now);
        assert_eq!(entry["resetAt"].as_i64(), Some(now + 8 * 86_400_000));
    }

    #[test]
    fn cooldown_cap_upstream_reset_within_eight_days_is_kept() {
        let now = 1_700_000_000_000;
        let rule = rate_limit_rule();
        let entry = super::cooldown_entry(None, 429, None, Some(now + 8 * 86_400_000), "限流", &rule, CooldownScope::Model, 0, now);
        assert_eq!(entry["resetAt"].as_i64(), Some(now + 8 * 86_400_000));
        assert_eq!(entry["timeSource"], json!("upstream"));
    }

    #[test]
    fn cooldown_cap_previous_reset_beyond_eight_days_is_not_carried_forward() {
        let now = 1_700_000_000_000;
        let rule = rate_limit_rule();
        // 旧版本落库的超长条目：新一次失败合并时不得再按「只延不缩」沿用
        let previous = json!({ "resetAt": now + 400 * 86_400_000, "at": now - 60_000, "strikes": 1, "guessed": false });
        let entry = super::cooldown_entry(Some(&previous), 429, None, Some(now + 60_000), "限流", &rule, CooldownScope::Model, 0, now);
        let reset_at = entry["resetAt"].as_i64().expect("条目带 resetAt");
        assert!(reset_at <= now + 8 * 86_400_000, "合并后的冷却仍超过 8 天：{reset_at}");
    }

    #[test]
    fn cooldown_cap_success_clears_provider_cooldown_still_in_effect() {
        use crate::server::core::providers::DEFAULT_PROVIDER_ID;
        let (_guard, store, id) = temp_store("cap-clear");
        let rule = rate_limit_rule();
        store.mark_policy_cooldown(&id, "m-cap", CooldownScope::Provider, 429, None, Some(crate::server::logging::now_ms() + 3_600_000),
            "限流", &rule, 0).expect("提供商级冷却应当写入");
        assert!(store.policy_cooldown_for(DEFAULT_PROVIDER_ID, "m-cap").is_some());
        store.clear_policy_cooldown(&id, "m-cap");
        assert!(store.policy_cooldown_for(DEFAULT_PROVIDER_ID, "m-cap").is_none(), "请求成功后仍在生效的提供商级冷却应当解除");
    }

    #[test]
    fn cooldown_cap_success_keeps_other_providers_cooldown() {
        let (_guard, store, id) = temp_store("cap-own");
        let other = store
            .add_account(&json!({ "auth": { "accessToken": "at" }, "account": { "uid": "cap-other" } }), None, Some("workbuddy-intl"))
            .expect("临时账号应当能建起来")["id"]
            .as_str()
            .expect("公开形态应带 id")
            .to_string();
        let rule = rate_limit_rule();
        store.mark_policy_cooldown(&other, "m-cap", CooldownScope::Provider, 429, None, Some(crate::server::logging::now_ms() + 3_600_000),
            "限流", &rule, 0).expect("提供商级冷却应当写入");
        // 一家账号的成功清理只动自己那家的共享冷却
        store.clear_policy_cooldown(&id, "m-cap");
        assert!(store.policy_cooldown_for("workbuddy-intl", "m-cap").is_some(), "别家的提供商级冷却不应被解除");
    }

    /// 只解除了提供商级冷却（账号自己没有 `@account` 条目）时也要如实报告：
    /// 转发成功路径靠它发恢复事件，否则这次恢复是静默的。
    #[test]
    fn cooldown_cap_success_clearing_only_provider_cooldown_reports_recovery() {
        use crate::server::core::providers::DEFAULT_PROVIDER_ID;
        let (_guard, store, id) = temp_store("cap-report");
        let rule = rate_limit_rule();
        store.mark_policy_cooldown(&id, "m-cap", CooldownScope::Provider, 429, None, Some(crate::server::logging::now_ms() + 3_600_000),
            "限流", &rule, 0).expect("提供商级冷却应当写入");
        assert!(store.policy_cooldown_for(DEFAULT_PROVIDER_ID, "m-cap").is_some());
        assert_eq!(
            store.clear_policy_cooldown(&id, "m-cap"),
            super::ClearedCooldown { provider: true, ..super::ClearedCooldown::default() },
            "解除了仍在生效的提供商级冷却，应当按范围如实报告"
        );
        // 已经清干净了：再来一次没有东西可解除
        assert_eq!(
            store.clear_policy_cooldown(&id, "m-cap"),
            super::ClearedCooldown::default(),
            "没有解除任何生效中的冷却时不应报告"
        );
    }

    /// 清掉的三个键各报各的：恢复事件据此分条，不把「这一家共享的冷却被解除」
    /// 说成「这个账号恢复了」。
    #[test]
    fn cooldown_cap_success_reports_each_cleared_scope_separately() {
        use crate::server::core::providers::DEFAULT_PROVIDER_ID;
        let (_guard, store, id) = temp_store("cap-scopes");
        let rule = rate_limit_rule();
        let reset_at = crate::server::logging::now_ms() + 3_600_000;

        // 账号自己的账号级冷却
        store.mark_policy_cooldown(&id, "m-cap", CooldownScope::Account, 429, None, Some(reset_at), "限流", &rule, 0)
            .expect("账号级冷却应当写入");
        assert_eq!(
            store.clear_policy_cooldown(&id, "m-cap"),
            super::ClearedCooldown { account: true, ..super::ClearedCooldown::default() }
        );

        // 整家的共享冷却
        store.mark_policy_cooldown(&id, "m-cap", CooldownScope::Provider, 429, None, Some(reset_at), "限流", &rule, 0)
            .expect("提供商级冷却应当写入");
        assert_eq!(
            store.clear_policy_cooldown(&id, "m-cap"),
            super::ClearedCooldown { provider: true, ..super::ClearedCooldown::default() }
        );

        // 本家只对这个模型的共享条目（旧数据 / 导入才有的形状，现在没有写入路径）：直接落库
        {
            let guard = store.guard();
            store.with_conn(&guard, |conn| {
                let mut state = super::load_providers(conn)?;
                state[DEFAULT_PROVIDER_ID] = json!({ "m-cap": { "resetAt": reset_at } });
                super::save_providers(conn, &state)
            }).expect("共享条目应当写入");
            store.invalidate_policy_cooldown_cache();
        }
        assert!(store.policy_cooldown_for(DEFAULT_PROVIDER_ID, "m-cap").is_some());
        assert_eq!(
            store.clear_policy_cooldown(&id, "m-cap"),
            super::ClearedCooldown { model: true, ..super::ClearedCooldown::default() }
        );

        // 账号级与整家的同时生效：各报各的
        for scope in [CooldownScope::Account, CooldownScope::Provider] {
            store.mark_policy_cooldown(&id, "m-cap", scope, 429, None, Some(reset_at), "限流", &rule, 0)
                .expect("冷却应当写入");
        }
        assert_eq!(
            store.clear_policy_cooldown(&id, "m-cap"),
            super::ClearedCooldown { account: true, model: false, provider: true }
        );
    }

    /// 写库失败时冷却还在，不能报「已解除」：恢复事件的依据必须是落盘成功的结果。
    #[test]
    fn cooldown_cap_success_reports_nothing_when_the_write_fails() {
        use crate::server::core::providers::DEFAULT_PROVIDER_ID;
        let (db, _guard) = crate::server::db::test_temp::TempDb::open("policy-cooldowns");
        // 同一个底层连接的句柄：待会儿用它把连接切成只读
        let handle = db.clone();
        let store = AccountStore::with_db(Some(db));
        let id = store
            .add_account(&json!({ "auth": { "accessToken": "at" }, "account": { "uid": "cap-readonly" } }), None, None)
            .expect("临时账号应当能建起来")["id"]
            .as_str()
            .expect("公开形态应带 id")
            .to_string();
        let rule = rate_limit_rule();
        let reset_at = crate::server::logging::now_ms() + 3_600_000;
        for scope in [CooldownScope::Account, CooldownScope::Provider] {
            store.mark_policy_cooldown(&id, "m-cap", scope, 429, None, Some(reset_at), "限流", &rule, 0)
                .expect("冷却应当写入");
        }

        // 之后的写库一律失败，读不受影响
        handle.with(|conn| conn.execute_batch("PRAGMA query_only = 1;")).expect("应当拿得到连接").expect("应当能设 PRAGMA");
        assert_eq!(
            store.clear_policy_cooldown(&id, "m-cap"),
            super::ClearedCooldown::default(),
            "写库失败时冷却还在，不能报「已解除」"
        );
        assert!(store.policy_cooldown_for(DEFAULT_PROVIDER_ID, "m-cap").is_some(), "写库失败，冷却应当原样留着");

        handle.with(|conn| conn.execute_batch("PRAGMA query_only = 0;")).expect("应当拿得到连接").expect("应当能恢复 PRAGMA");
        assert_eq!(
            store.clear_policy_cooldown(&id, "m-cap"),
            super::ClearedCooldown { account: true, model: false, provider: true },
            "写库恢复后照常解除并如实报告"
        );
        assert!(store.policy_cooldown_for(DEFAULT_PROVIDER_ID, "m-cap").is_none());
    }
}
