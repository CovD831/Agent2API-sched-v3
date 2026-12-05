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
        let total_w: i64 = eligible
            .iter()
            .map(|(_, w)| i64::from((*w).max(1)))
            .sum();
        let key = (Self::normalize_model(model), tier);
        let bucket = self.buckets.get(&key);

        let mut scored: Vec<(usize, i64, u32)> = eligible
            .iter()
            .enumerate()
            .map(|(idx, (prov, w))| {
                let eff_w = (*w).max(1);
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
        scored.into_iter().map(|(idx, _, _)| idx).collect()
    }

    /// Commits a successful weighted provider pick, advancing the bucket's smooth WRR state.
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

        let total_w: i64 = commit
            .eligible_weights
            .iter()
            .map(|(_, w)| i64::from((*w).max(1)))
            .sum();
        if total_w <= 0 {
            return;
        }

        for (prov, w) in &commit.eligible_weights {
            let eff_w = i64::from((*w).max(1));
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
}
