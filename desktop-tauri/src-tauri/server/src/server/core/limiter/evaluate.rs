use std::sync::Arc;

use serde_json::Value;

use super::{counter, groups, sources, types::*};

#[cfg(test)]
#[path = "evaluate_tests.rs"]
mod tests;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SingleBlockInfo {
    pub is_local: bool,
    pub reset_at_ms: Option<i64>,
}

pub fn compare(value: f64, condition: &Condition) -> bool {
    match condition.comparison {
        Comparison::Lt => value < condition.threshold,
        Comparison::Lte => value <= condition.threshold,
        Comparison::Gte => value >= condition.threshold,
    }
}

fn read_record(
    account: &Value,
    condition: &Condition,
    record: Option<&sources::SourceFacts>,
    counts: &counter::Facts,
    now: i64,
) -> Reading {
    let id = account.get("id").and_then(Value::as_str).unwrap_or("");
    let record = record.filter(|facts| sources::current_for(account, facts));
    let source = record.and_then(|record| record.sources.iter().find(|source| source.id == condition.source_id));
    let metadata = source.or(condition.source.as_ref());
    let mut reading = Reading::default();
    if let Some(source) = metadata {
        if !source.channel.is_empty() && source.channel != counter::channel_of(account) {
            reading.reason = "此额度不属于账号当前使用的通道".to_string();
            return reading;
        }
        if source.starts_at > now || (source.ends_at > 0 && now >= source.ends_at) {
            reading.reason = "套餐尚未生效或已经到期".to_string();
            return reading;
        }
        if source.unlimited && !matches!(condition.metric, Metric::Tokens | Metric::Requests) {
            reading.reason = "上游额度无上限".to_string();
            return reading;
        }
    }
    let value = if matches!(condition.metric, Metric::Tokens | Metric::Requests) {
        reading.local = true;
        let Some(window) = counter::window_for(condition) else { return reading };
        if window.starts_at > now || (window.ends_at > 0 && now >= window.ends_at) {
            reading.reason = "统计周期尚未开始或已经结束".to_string();
            return reading;
        }
        let (start, end) = counter::window_bounds(&window, now);
        reading.window_start = start;
        reading.resets_at = if window.reset == Reset::Rolling { 0 } else { end };
        let count = counts.get(&(id.to_string(), counter::key(condition)))
            .filter(|count| window.reset == Reset::Rolling || count.start == start);
        if let Some(count) = count {
            let models = counter::models_for(condition);
            if !models.is_empty() {
                for model in models {
                    let value = count.by_model.get(&model.to_ascii_lowercase())
                        .map(|count| if condition.metric == Metric::Tokens { count.tokens as f64 } else { count.requests as f64 })
                        .unwrap_or(0.0);
                    reading.model_values.insert(model.clone(), value);
                    if compare(value, condition) { reading.models.push(model.clone()); }
                }
                reading.model_values.values().copied().reduce(f64::max)
            } else {
                Some(if condition.metric == Metric::Tokens { count.tokens as f64 } else { count.requests as f64 })
            }
        } else { None }
    } else if condition.source_id.is_empty() || condition.source_id == "account" {
        record.and_then(|record| record.remaining)
    } else {
        source.filter(|source| source.live_at(now)).and_then(|source| {
            reading.resets_at = source.resets_at;
            match condition.metric {
                Metric::Remaining => source.remaining,
                Metric::Used => source.used,
                Metric::RemainingPercent => source.remaining_percent.or_else(|| {
                    Some(source.remaining? / source.total.filter(|total| *total > 0.0)? * 100.0)
                }),
                Metric::UsedPercent => source.remaining_percent.map(|remaining| 100.0 - remaining).or_else(|| {
                    Some(source.used? / source.total.filter(|total| *total > 0.0)? * 100.0)
                }),
                _ => None,
            }
        })
    };
    reading.value = value.filter(|value| value.is_finite());
    reading.known = reading.value.is_some();
    reading.hit = if reading.local && !counter::models_for(condition).is_empty() {
        !reading.models.is_empty()
    } else {
        reading.value.is_some_and(|value| compare(value, condition))
    };
    if !reading.local && reading.hit { reading.models = counter::models_for(condition).to_vec(); }
    if !reading.known { reading.reason = "暂无可判定的额度读数".to_string(); }
    reading
}

pub fn read(account: &Value, condition: &Condition, facts: &sources::Facts, counts: &counter::Facts, now: i64) -> Reading {
    let id = account.get("id").and_then(Value::as_str).unwrap_or("");
    read_record(account, condition, facts.get(id), counts, now)
}

fn state_record(
    account: &Value,
    group: &Group,
    record: Option<&sources::SourceFacts>,
    counts: &counter::Facts,
    now: i64,
) -> GroupState {
    let readings: Vec<Reading> = group
        .conditions
        .iter()
        .map(|condition| read_record(account, condition, record, counts, now))
        .collect();
    // 与优先于或，只有成立的合取分支才能贡献拦截范围。
    let mut branches: Vec<Vec<usize>> = Vec::new();
    for (index, condition) in group.conditions.iter().enumerate() {
        if index == 0 || condition.join == Join::Or { branches.push(Vec::new()); }
        if let Some(branch) = branches.last_mut() { branch.push(index); }
    }
    let mut hit = false;
    let mut account_hit = false;
    let mut models = Vec::new();
    if group.enabled {
        for branch in branches {
            if !branch.iter().all(|index| readings[*index].hit) { continue; }
            hit = true;
            let mut branch_models = Vec::new();
            for index in branch {
                for model in &readings[index].models {
                    if !branch_models.iter().any(|existing: &String| existing.eq_ignore_ascii_case(model)) {
                        branch_models.push(model.clone());
                    }
                }
            }
            if branch_models.is_empty() { account_hit = true; }
            for model in branch_models {
                if !models.iter().any(|existing: &String| existing.eq_ignore_ascii_case(&model)) {
                    models.push(model);
                }
            }
        }
    }
    GroupState { hit, account: hit && (group.target == Target::Account || account_hit), models, conditions: readings }
}

pub fn state(account: &Value, group: &Group, facts: &sources::Facts, counts: &counter::Facts, now: i64) -> GroupState {
    let id = account.get("id").and_then(Value::as_str).unwrap_or("");
    state_record(account, group, facts.get(id), counts, now)
}

fn group_uses_local_counts(group: &Group) -> bool {
    group
        .conditions
        .iter()
        .any(|condition| matches!(condition.metric, Metric::Tokens | Metric::Requests))
}

fn matches_blocked_group(st: &GroupState, model: &str) -> bool {
    st.hit && (st.account || (!model.is_empty() && st.models.iter().any(|wanted| wanted.eq_ignore_ascii_case(model))))
}

pub fn blocked(account: &Value, model: &str, facts: &sources::Facts, counts: &counter::Facts, now: i64) -> bool {
    let id = account.get("id").and_then(Value::as_str).unwrap_or("");
    let record = facts.get(id);
    groups::effective_groups(account).iter().any(|group| {
        group.enabled
            && group.action == Action::Skip
            && matches_blocked_group(&state_record(account, group, record, counts, now), model)
    })
}

/// 批量 `Arc` 快照判定（支持惰性加载本地计数，消除全表深拷贝）。
pub fn blocked_with_arcs(
    account: &Value,
    model: &str,
    facts: &sources::ArcFacts,
    counts: &counter::Facts,
    now: i64,
) -> bool {
    let id = account.get("id").and_then(Value::as_str).unwrap_or("");
    let record = facts.get(id).map(Arc::as_ref);
    groups::effective_groups(account).iter().any(|group| {
        group.enabled
            && group.action == Action::Skip
            && matches_blocked_group(&state_record(account, group, record, counts, now), model)
    })
}

/// 批量 `Arc` 快照 + 惰性加载全局计数（无本地用量规则的批次完全零锁定计数表）。
pub fn blocked_with_lazy_counts<'a>(
    account: &Value,
    model: &str,
    facts: &sources::ArcFacts,
    empty_counts: &'a counter::Facts,
    lazy_counts: &'a mut Option<counter::Facts>,
    now: i64,
) -> bool {
    let groups = groups::effective_groups(account);
    let skip_groups: Vec<&Group> = groups
        .iter()
        .filter(|group| group.enabled && group.action == Action::Skip)
        .collect();
    if skip_groups.is_empty() {
        return false;
    }
    let needs_local = skip_groups.iter().any(|group| group_uses_local_counts(group));
    let counts = if needs_local {
        lazy_counts.get_or_insert_with(counter::facts)
    } else {
        empty_counts
    };
    let id = account.get("id").and_then(Value::as_str).unwrap_or("");
    let record = facts.get(id).map(Arc::as_ref);
    skip_groups
        .into_iter()
        .any(|group| matches_blocked_group(&state_record(account, group, record, counts, now), model))
}

/// 单账号 O(1) 限制器拦截详情：零全局锁深拷贝；无 Skip 规则时零锁直出。
pub fn blocked_single_detail(account: &Value, model: &str, now: i64) -> Option<SingleBlockInfo> {
    let groups = groups::effective_groups(account);
    let skip_groups: Vec<&Group> = groups
        .iter()
        .filter(|group| group.enabled && group.action == Action::Skip)
        .collect();
    if skip_groups.is_empty() {
        return None;
    }
    let id = account.get("id").and_then(Value::as_str).unwrap_or("");
    let source_fact = sources::fact_for_account(id);
    let empty_counts = counter::Facts::new();
    let needs_counts = skip_groups.iter().any(|group| group_uses_local_counts(group));
    let fetched_counts = if needs_counts {
        Some(counter::facts_for_account(id))
    } else {
        None
    };
    let counts = fetched_counts.as_ref().unwrap_or(&empty_counts);
    for group in skip_groups {
        let st = state_record(account, group, source_fact.as_deref(), counts, now);
        if matches_blocked_group(&st, model) {
            let is_local = st.conditions.iter().any(|r| r.hit && r.local);
            let reset_at_ms = st
                .conditions
                .iter()
                .filter(|r| r.hit && r.resets_at > now)
                .map(|r| r.resets_at)
                .min();
            return Some(SingleBlockInfo {
                is_local,
                reset_at_ms,
            });
        }
    }
    None
}

pub fn disable_hit(account: &Value, facts: &sources::Facts, counts: &counter::Facts, now: i64) -> bool {
    let id = account.get("id").and_then(Value::as_str).unwrap_or("");
    let record = facts.get(id);
    groups::effective_groups(account).iter().any(|group| {
        group.enabled && group.action == Action::Disable && state_record(account, group, record, counts, now).hit
    })
}

/// 单账号 O(1) 自动禁用检测：无 Disable 规则时零锁直出。
pub fn disable_hit_single(account: &Value, now: i64) -> bool {
    let groups = groups::effective_groups(account);
    let disable_groups: Vec<&Group> = groups
        .iter()
        .filter(|group| group.enabled && group.action == Action::Disable)
        .collect();
    if disable_groups.is_empty() {
        return false;
    }
    let id = account.get("id").and_then(Value::as_str).unwrap_or("");
    let source_fact = sources::fact_for_account(id);
    let empty_counts = counter::Facts::new();
    let needs_counts = disable_groups.iter().any(|group| group_uses_local_counts(group));
    let fetched_counts = if needs_counts {
        Some(counter::facts_for_account(id))
    } else {
        None
    };
    let counts = fetched_counts.as_ref().unwrap_or(&empty_counts);
    disable_groups
        .into_iter()
        .any(|group| state_record(account, group, source_fact.as_deref(), counts, now).hit)
}

pub fn states(account: &Value, facts: &sources::Facts, counts: &counter::Facts, now: i64) -> Vec<GroupState> {
    let id = account.get("id").and_then(Value::as_str).unwrap_or("");
    let record = facts.get(id);
    groups::effective_groups(account).iter().map(|group| state_record(account, group, record, counts, now)).collect()
}
