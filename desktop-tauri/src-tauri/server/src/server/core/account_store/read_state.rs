use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use super::{
    read_rows,
    state::{AccountState, StoredAccount},
    AccountStore,
};

pub(super) const MAX_RECORD_CACHE_ENTRIES: usize = 512;
const MAX_NEGATIVE_RECORD_CACHE_ENTRIES: usize = 64;

struct CachedRecord {
    value: Option<Arc<StoredAccount>>,
    rowid: Option<i64>,
    last_used: AtomicU64,
}

/// 按 `Db::account_revision()` 与行级变更日志同步的有界解密账号 LRU 缓存。
///
/// 解决千号池热路径上每次 `get_session_by_id` / `plugin_account` 都要抢 `AccountStore::lock` + `Db` 锁
/// 并重复做 `enc1:` AES-GCM 解密与 JSON 解析的性能瓶颈；同时将热缓存严格封顶在
/// [`MAX_RECORD_CACHE_ENTRIES`] 条并直接返回 `Arc<StoredAccount>`，避免全库数千账号完整 JSON 树长期常驻与每次命中的深拷贝。
#[derive(Default)]
pub(super) struct RecordCache {
    revision: u64,
    initialized: bool,
    clock: AtomicU64,
    by_id: HashMap<String, CachedRecord>,
    id_by_rowid: HashMap<i64, String>,
}

impl RecordCache {
    fn next_tick(&self) -> u64 {
        self.clock.fetch_add(1, Ordering::Relaxed).wrapping_add(1)
    }

    fn touch(&self, entry: &CachedRecord) {
        entry.last_used.store(self.next_tick(), Ordering::Relaxed);
    }

    fn remove_id(&mut self, id: &str) {
        if let Some(removed) = self.by_id.remove(id) {
            if let Some(rowid) = removed.rowid {
                if self.id_by_rowid.get(&rowid).map(String::as_str) == Some(id) {
                    self.id_by_rowid.remove(&rowid);
                }
            }
        }
    }

    fn insert_positive(&mut self, id: String, rowid: i64, value: Arc<StoredAccount>) {
        self.insert_positive_with_cap(id, rowid, value, MAX_RECORD_CACHE_ENTRIES);
    }

    fn insert_positive_with_cap(
        &mut self,
        id: String,
        rowid: i64,
        value: Arc<StoredAccount>,
        cap: usize,
    ) {
        if cap == 0 {
            return;
        }
        self.remove_id(&id);
        while self.by_id.len() >= cap {
            // 优先淘汰最旧的负缓存条目，其次淘汰最久未访问的正缓存账号。
            let victim = self
                .by_id
                .iter()
                .min_by_key(|(_, entry)| {
                    (entry.value.is_some(), entry.last_used.load(Ordering::Relaxed))
                })
                .map(|(key, _)| key.clone());
            let Some(victim_id) = victim else {
                break;
            };
            self.remove_id(&victim_id);
        }
        if let Some(prev_id) = self.id_by_rowid.insert(rowid, id.clone()) {
            if prev_id != id {
                self.by_id.remove(&prev_id);
            }
        }
        let tick = self.next_tick();
        self.by_id.insert(
            id,
            CachedRecord {
                value: Some(value),
                rowid: Some(rowid),
                last_used: AtomicU64::new(tick),
            },
        );
    }

    fn insert_negative(&mut self, id: String) {
        self.insert_negative_with_caps(
            id,
            MAX_RECORD_CACHE_ENTRIES,
            MAX_NEGATIVE_RECORD_CACHE_ENTRIES,
        );
    }

    fn insert_negative_with_caps(&mut self, id: String, cap: usize, negative_cap: usize) {
        if cap == 0 || negative_cap == 0 {
            return;
        }
        if let Some(existing) = self.by_id.get(&id) {
            self.touch(existing);
            return;
        }
        let mut neg_count = self.by_id.values().filter(|entry| entry.value.is_none()).count();
        while neg_count >= negative_cap {
            let victim = self
                .by_id
                .iter()
                .filter(|(_, entry)| entry.value.is_none())
                .min_by_key(|(_, entry)| entry.last_used.load(Ordering::Relaxed))
                .map(|(key, _)| key.clone());
            let Some(victim_id) = victim else {
                break;
            };
            self.remove_id(&victim_id);
            neg_count = neg_count.saturating_sub(1);
        }
        // 负缓存绝不挤出有效热账号：总容量已满时放弃缓存本次 miss。
        if self.by_id.len() >= cap {
            return;
        }
        let tick = self.next_tick();
        self.by_id.insert(
            id,
            CachedRecord {
                value: None,
                rowid: None,
                last_used: AtomicU64::new(tick),
            },
        );
    }
}

impl AccountStore {
    pub(super) fn read_record(&self, id: &str) -> Option<Arc<StoredAccount>> {
        if id.is_empty() {
            return None;
        }
        let db = self.database()?;
        let current_rev = db.account_revision();

        // ① 读锁快路径：revision 一致且已缓存时，零 SQLite 访问、零解密、零深拷贝直接返回 Arc
        if let Ok(cache) = self.record_cache().read() {
            if cache.initialized && cache.revision == current_rev {
                if let Some(hit) = cache.by_id.get(id) {
                    cache.touch(hit);
                    return hit.value.clone();
                }
            }
        }

        // ② Revision 推进时先按行级 journal 增量淘汰脏行，未变更的热账号继续保留缓存
        if let Ok(mut cache) = self.record_cache().write() {
            if !cache.initialized {
                cache.revision = current_rev;
                cache.initialized = true;
            } else if cache.revision != current_rev {
                let since = Some(cache.revision);
                let changes = db.account_changes(since);
                match changes.rows {
                    Some(changed_rowids) => {
                        for rowid in changed_rowids {
                            if let Some(old_id) = cache.id_by_rowid.remove(&rowid) {
                                cache.by_id.remove(&old_id);
                            }
                        }
                        // 若有按 id 新增（此前缓存过 None），清理负缓存以确保新插入立即可见
                        cache.by_id.retain(|_, entry| entry.value.is_some());
                        cache.revision = changes.revision;
                    }
                    None => {
                        cache.by_id.clear();
                        cache.id_by_rowid.clear();
                        cache.revision = changes.revision;
                    }
                }
            }
            if cache.revision == db.account_revision() {
                if let Some(hit) = cache.by_id.get(id) {
                    cache.touch(hit);
                    return hit.value.clone();
                }
            }
        }

        // ③ 缓存未命中：单行主键读取并在锁外完成解密回填
        let (rev_before, raw_opt) = db
            .with(|conn| {
                let rev = db.account_revision();
                let row = read_rows::by_id(conn, id)?;
                Ok::<_, rusqlite::Error>((rev, row))
            })
            .and_then(Result::ok)?;

        let decoded = match raw_opt {
            Some(raw) => match read_rows::decode(raw) {
                Ok((rowid, record)) => Some((rowid, Arc::new(record))),
                Err(error) => {
                    super::sql::warn_load_failure(
                        "按 id 读取账号",
                        &format!("账号 {id} 读不出来：{}", error.describe()),
                    );
                    return None;
                }
            },
            None => None,
        };

        if let Ok(mut cache) = self.record_cache().write() {
            if cache.initialized
                && cache.revision == rev_before
                && db.account_revision() == rev_before
            {
                match &decoded {
                    Some((rowid, arc)) => {
                        cache.insert_positive(id.to_string(), *rowid, arc.clone());
                    }
                    None => {
                        cache.insert_negative(id.to_string());
                    }
                }
            }
        }

        decoded.map(|(_, arc)| arc)
    }

    pub(super) fn read_provider(&self, provider: &str) -> Vec<StoredAccount> {
        let Some(db) = self.database() else { return Vec::new() };
        let rows = {
            let _guard = self.guard();
            db.with(|conn| read_rows::provider(conn, provider))
                .and_then(Result::ok)
                .unwrap_or_default()
        };
        read_rows::decode_many(rows, &format!("读取 {provider} 的账号"))
            .into_iter()
            .map(|(_, record)| record)
            .collect()
    }

    pub(super) fn read_state(&self) -> AccountState {
        let Some(db) = self.database() else {
            return AccountState::default();
        };
        let result = {
            let _guard = self.guard();
            db.with(|conn| {
                Ok::<_, rusqlite::Error>((
                    read_rows::all(conn)?,
                    super::sql::load_priority_scope(conn)?,
                ))
            })
            .and_then(Result::ok)
        };
        let Some((rows, priority_scope)) = result else {
            return AccountState::default();
        };
        let accounts = read_rows::decode_many(rows, "读取全部账号")
            .into_iter()
            .map(|(_, record)| record)
            .collect();
        AccountState {
            accounts,
            priority_scope,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::db::Db;
    use serde_json::json;

    fn dummy_account(id: &str) -> Arc<StoredAccount> {
        let value = json!({
            "id": id,
            "provider": "codearts",
            "enabled": true,
            "priority": 1
        });
        Arc::new(StoredAccount::from_value(value).unwrap())
    }

    #[test]
    fn record_cache_lru_caps_entries_and_protects_hot_records_from_negative_flood() {
        let mut cache = RecordCache::default();
        cache.initialized = true;
        cache.revision = 1;

        for idx in 1..=4 {
            let id = format!("acc-{idx}");
            cache.insert_positive_with_cap(id.clone(), idx, dummy_account(&id), 3);
        }
        // 容量为 3：最旧的 acc-1 应被淘汰，rowid 反向索引同步清理
        assert_eq!(cache.by_id.len(), 3);
        assert_eq!(cache.id_by_rowid.len(), 3);
        assert!(!cache.by_id.contains_key("acc-1"));
        assert!(!cache.id_by_rowid.contains_key(&1));

        // 读路径 touch acc-2 后再插入 acc-5：应淘汰最久未读的 acc-3，而不是刚读过的 acc-2
        cache.touch(cache.by_id.get("acc-2").unwrap());
        cache.insert_positive_with_cap("acc-5".into(), 5, dummy_account("acc-5"), 3);
        assert!(cache.by_id.contains_key("acc-2"));
        assert!(!cache.by_id.contains_key("acc-3"));
        assert!(cache.by_id.contains_key("acc-4"));
        assert!(cache.by_id.contains_key("acc-5"));
        assert_eq!(cache.id_by_rowid.len(), 3);

        // 满载时负缓存探测不得挤出任何有效正缓存账号
        for miss in 1..=10 {
            cache.insert_negative_with_caps(format!("missing-{miss}"), 3, 2);
        }
        assert_eq!(cache.by_id.len(), 3);
        assert!(cache.by_id.contains_key("acc-2"));
        assert!(cache.by_id.contains_key("acc-4"));
        assert!(cache.by_id.contains_key("acc-5"));

        // 未满载时负缓存受 negative_cap 限制，并在有新正缓存进入时优先被淘汰
        let mut mixed = RecordCache::default();
        mixed.insert_positive_with_cap("live-1".into(), 10, dummy_account("live-1"), 3);
        for miss in 1..=5 {
            mixed.insert_negative_with_caps(format!("miss-{miss}"), 3, 2);
        }
        assert_eq!(mixed.by_id.len(), 3);
        assert_eq!(
            mixed.by_id.values().filter(|entry| entry.value.is_none()).count(),
            2
        );
        mixed.insert_positive_with_cap("live-2".into(), 11, dummy_account("live-2"), 3);
        assert!(mixed.by_id.contains_key("live-1"));
        assert!(mixed.by_id.contains_key("live-2"));
        assert_eq!(
            mixed.by_id.values().filter(|entry| entry.value.is_none()).count(),
            1
        );
    }

    #[test]
    fn read_record_returns_shared_arc_on_hits_and_invalidates_updated_row() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("read-record-arc.db")).unwrap();
        let store = AccountStore::with_db(Some(db));

        let a1 = store
            .plugin_upsert_account(
                "codearts-arc-1",
                "codearts",
                "A1",
                &json!({ "uid": "u1", "accessToken": "tok-1" }),
                &json!({}),
                false,
            )
            .unwrap();
        let id1 = a1["id"].as_str().unwrap().to_string();

        let first = store.read_record(&id1).unwrap();
        let second = store.read_record(&id1).unwrap();
        // 连续命中返回同一个 Arc，避免深拷贝整棵 StoredAccount JSON 树
        assert!(Arc::ptr_eq(&first, &second));

        store
            .update_account(&id1, &json!({ "name": "A1-renamed" }))
            .unwrap();
        let updated = store.read_record(&id1).unwrap();
        assert!(!Arc::ptr_eq(&first, &updated));
        assert_eq!(updated.name(), "A1-renamed");
    }
}
