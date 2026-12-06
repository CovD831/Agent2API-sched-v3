//! Smooth Weighted Round-Robin (NGINX SWRR) state table for intra-tier provider routing.
//!
//! Guarantees exact weight-proportional distribution across sibling providers sharing the
//! same `priority_tier`, strictly independent of how many accounts each provider holds.
//! Stored weights are clamped to `[-total_weight, +total_weight]` on each step so a channel
//! recovering from temporary unavailability never unleashes a catch-up burst.

use std::collections::HashMap;

use crate::types::SwrrCommit;

const MAX_SWRR_KEYS: usize = 512;
const MAX_PROVIDERS_PER_BUCKET: usize = 64;

#[derive(Debug, Default)]
struct SwrrBucket {
    current_weights: HashMap<String, i64>,
    last_used_seq: u64,
}

#[derive(Debug, Default)]
pub(crate) struct SwrrTable {
    buckets: HashMap<(String, i32), SwrrBucket>,
    seq: u64,
}

impl SwrrTable {
    fn normalize_model(model: &str) -> String {
        model.trim().to_ascii_lowercase()
    }

    /// Returns indices into `eligible` sorted by descending effective SWRR score (`cw + w`).
    /// Entries with `w == 0` (instantaneously saturated / bypassed) are placed after all positive-
    /// weight providers in their original input order so callers can still collect fallback signals.
    /// Does NOT mutate state (safe for read-only peeks and rejected post-checks).
    pub(crate) fn rank_providers(
        &self,
        model: &str,
        tier: i32,
        eligible: &[(String, u32)],
    ) -> Vec<usize> {
        let n = eligible.len();
        if n <= 1 {
            return (0..n).collect();
        }
        let mut active: Vec<(usize, &str, u32)> = Vec::with_capacity(n);
        let mut zero_indices: Vec<usize> = Vec::new();
        let mut total_w: i64 = 0;
        for (idx, (prov, w)) in eligible.iter().enumerate() {
            if *w == 0 {
                zero_indices.push(idx);
            } else {
                total_w = total_w.saturating_add(i64::from(*w));
                active.push((idx, prov.as_str(), *w));
            }
        }
        if active.len() <= 1 {
            let mut order: Vec<usize> = active.into_iter().map(|(idx, _, _)| idx).collect();
            order.extend(zero_indices);
            return order;
        }
        let key = (Self::normalize_model(model), tier);
        let bucket = self.buckets.get(&key);

        let mut scored: Vec<(usize, i64, u32)> = active
            .into_iter()
            .map(|(idx, prov, eff_w)| {
                let prev = bucket
                    .and_then(|b| b.current_weights.get(prov))
                    .copied()
                    .unwrap_or(0)
                    .clamp(-total_w, total_w);
                (idx, prev.saturating_add(i64::from(eff_w)), eff_w)
            })
            .collect();

        // Highest effective weight first; tie-break by higher configured weight, then input order.
        scored.sort_by(|a, b| {
            b.1.cmp(&a.1)
                .then_with(|| b.2.cmp(&a.2))
                .then_with(|| a.0.cmp(&b.0))
        });
        let mut order: Vec<usize> = scored.into_iter().map(|(idx, _, _)| idx).collect();
        order.extend(zero_indices);
        order
    }

    /// Commits a successful weighted provider pick, advancing the bucket's smooth WRR state.
    /// Zero-weight (saturated/bypassed) entries have their stored weight cleared to `0` so
    /// recovering channels never accumulate or retain phantom catch-up credit.
    pub(crate) fn commit(&mut self, commit: &SwrrCommit) {
        if commit.eligible_weights.len() <= 1 {
            return;
        }
        let key = (Self::normalize_model(&commit.model), commit.tier);
        if !self.buckets.contains_key(&key) && self.buckets.len() >= MAX_SWRR_KEYS {
            if let Some(oldest_key) = self
                .buckets
                .iter()
                .min_by_key(|(_, b)| b.last_used_seq)
                .map(|(k, _)| k.clone())
            {
                self.buckets.remove(&oldest_key);
            }
        }
        self.seq = self.seq.wrapping_add(1);
        let seq = self.seq;
        let bucket = self.buckets.entry(key).or_default();
        bucket.last_used_seq = seq;

        let mut total_w: i64 = 0;
        let mut active_count: usize = 0;
        for (_, w) in &commit.eligible_weights {
            if *w > 0 {
                total_w = total_w.saturating_add(i64::from(*w));
                active_count += 1;
            }
        }
        if total_w <= 0 {
            return;
        }

        if active_count <= 1 {
            // Single active survivor while siblings are bypassed at weight 0: reset bucket weights
            // to 0 so subsequent recovery starts cleanly without a catch-up burst.
            for (prov, _) in &commit.eligible_weights {
                bucket.current_weights.insert(prov.clone(), 0);
            }
        } else {
            for (prov, w) in &commit.eligible_weights {
                if *w == 0 {
                    bucket.current_weights.insert(prov.clone(), 0);
                    continue;
                }
                let eff_w = i64::from(*w);
                let prev = bucket
                    .current_weights
                    .get(prov)
                    .copied()
                    .unwrap_or(0)
                    .clamp(-total_w, total_w);
                let mut next = prev.saturating_add(eff_w);
                if prov == &commit.picked_provider {
                    next = next.saturating_sub(total_w);
                }
                bucket
                    .current_weights
                    .insert(prov.clone(), next.clamp(-total_w, total_w));
            }
        }

        if bucket.current_weights.len() > MAX_PROVIDERS_PER_BUCKET {
            let active: std::collections::HashSet<&str> = commit
                .eligible_weights
                .iter()
                .map(|(p, _)| p.as_str())
                .collect();
            bucket
                .current_weights
                .retain(|k, _| active.contains(k.as_str()));
        }
    }

    /// Clears SWRR state globally or for a single model (called when routing rules change).
    pub(crate) fn clear(&mut self, model: Option<&str>) {
        match model.map(Self::normalize_model).filter(|m| !m.is_empty()) {
            Some(target) => {
                self.buckets.retain(|(m, _), _| m != &target);
            }
            None => {
                self.buckets.clear();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn smooth_wrr_hits_exact_70_30_ratio_without_bursts() {
        let mut table = SwrrTable::default();
        let eligible = vec![
            ("autoclaw".to_string(), 70),
            ("codearts".to_string(), 30),
        ];
        let mut picks = Vec::new();
        for _ in 0..10 {
            let order = table.rank_providers("glm-5.3", 0, &eligible);
            let picked = eligible[order[0]].0.clone();
            table.commit(&SwrrCommit {
                model: "glm-5.3".to_string(),
                tier: 0,
                picked_provider: picked.clone(),
                eligible_weights: eligible.clone(),
            });
            picks.push(picked);
        }
        let ac = picks.iter().filter(|p| p.as_str() == "autoclaw").count();
        let ca = picks.iter().filter(|p| p.as_str() == "codearts").count();
        assert_eq!((ac, ca), (7, 3), "picks={picks:?}");
        // Must interleave rather than dumping 7 autoclaw in a row then 3 codearts.
        assert_ne!(
            &picks[..7],
            vec!["autoclaw"; 7].as_slice(),
            "SWRR should interleave smoothly, got {picks:?}"
        );
    }

    #[test]
    fn deferred_concurrent_commits_self_correct() {
        let mut table = SwrrTable::default();
        let eligible = vec![
            ("autoclaw".to_string(), 50),
            ("codearts".to_string(), 50),
        ];
        // Simulate two concurrent peeks before either commits -> both pick autoclaw.
        for _ in 0..2 {
            table.commit(&SwrrCommit {
                model: "glm-5.3".to_string(),
                tier: 0,
                picked_provider: "autoclaw".to_string(),
                eligible_weights: eligible.clone(),
            });
        }
        // Next two picks must go to codearts to restore exact 50/50 balance.
        let mut next_two = Vec::new();
        for _ in 0..2 {
            let order = table.rank_providers("glm-5.3", 0, &eligible);
            let picked = eligible[order[0]].0.clone();
            table.commit(&SwrrCommit {
                model: "glm-5.3".to_string(),
                tier: 0,
                picked_provider: picked.clone(),
                eligible_weights: eligible.clone(),
            });
            next_two.push(picked);
        }
        assert_eq!(next_two, vec!["codearts", "codearts"]);
    }

    #[test]
    fn clear_resets_single_model_or_all() {
        let mut table = SwrrTable::default();
        let eligible = vec![("a".to_string(), 60), ("b".to_string(), 40)];
        for model in ["glm-5.3", "glm-5.3-flash"] {
            table.commit(&SwrrCommit {
                model: model.to_string(),
                tier: 0,
                picked_provider: "a".to_string(),
                eligible_weights: eligible.clone(),
            });
        }
        assert_eq!(table.buckets.len(), 2);
        table.clear(Some("GLM-5.3"));
        assert_eq!(table.buckets.len(), 1);
        table.clear(None);
        assert!(table.buckets.is_empty());
    }

    #[test]
    fn zero_weight_provider_is_ranked_last_and_accrues_no_catchup_credit() {
        let mut table = SwrrTable::default();
        // Start with 80:20 and let officeace accumulate negative/positive state.
        let normal = vec![
            ("officeace".to_string(), 8000),
            ("codearts".to_string(), 2000),
        ];
        table.commit(&SwrrCommit {
            model: "deepseek-v4.1-flash".to_string(),
            tier: 0,
            picked_provider: "codearts".to_string(),
            eligible_weights: normal.clone(),
        });

        // Now officeace saturates (weight = 0) while codearts absorbs 5 requests.
        let saturated = vec![
            ("officeace".to_string(), 0),
            ("codearts".to_string(), 2000),
        ];
        for _ in 0..5 {
            let order = table.rank_providers("deepseek-v4.1-flash", 0, &saturated);
            assert_eq!(order, vec![1, 0], "zero-weight provider must be ranked last");
            table.commit(&SwrrCommit {
                model: "deepseek-v4.1-flash".to_string(),
                tier: 0,
                picked_provider: "codearts".to_string(),
                eligible_weights: saturated.clone(),
            });
        }

        // When officeace recovers at low initial ramp weight (500 vs 2000 = 20%:80%),
        // codearts must win first (proving officeace did not hoard positive catch-up credit).
        let recovering = vec![
            ("officeace".to_string(), 500),
            ("codearts".to_string(), 2000),
        ];
        let order = table.rank_providers("deepseek-v4.1-flash", 0, &recovering);
        assert_eq!(order[0], 1, "recovering low-weight provider must not burst ahead of healthy sibling");
    }
}
