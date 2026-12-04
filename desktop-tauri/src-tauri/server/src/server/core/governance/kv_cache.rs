//! Shared hot-reloading KV config cache and deterministic hashing helpers for governance controllers.

use std::sync::Mutex;

use rusqlite::OptionalExtension;

use crate::server::db::Db;

/// Default TTL (ms) for KV-backed governance configs.
pub const DEFAULT_KV_REFRESH_INTERVAL_MS: i64 = 5_000;

#[derive(Debug)]
struct CacheSlot<T> {
    loaded_at_ms: i64,
    cfg: T,
}

impl<T: Default> Default for CacheSlot<T> {
    fn default() -> Self {
        Self {
            loaded_at_ms: i64::MIN,
            cfg: T::default(),
        }
    }
}

/// Thread-safe short-TTL cache over SQLite `kv` with primary + legacy key fallback.
///
/// Lookup order:
/// 1. Under `#[cfg(test)]`, `test_override` if set.
/// 2. Cached entry if `loaded_at_ms != i64::MIN`, `now_ms >= loaded_at_ms`, and within `ttl_ms`.
/// 3. `primary_key` in SQLite `kv`; if absent or blank, `legacy_keys` in order.
/// 4. `T::default()` when no DB is attached or no matching key exists.
pub struct KvHotConfig<T: Clone + Default> {
    db: Option<Db>,
    primary_key: &'static str,
    legacy_keys: &'static [&'static str],
    ttl_ms: i64,
    parse: fn(Option<&str>, bool) -> T,
    cache: Mutex<CacheSlot<T>>,
    refresh_lock: Mutex<()>,
    #[cfg(test)]
    test_override: Mutex<Option<T>>,
}

impl<T: Clone + Default + std::fmt::Debug> std::fmt::Debug for KvHotConfig<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KvHotConfig")
            .field("primary_key", &self.primary_key)
            .field("legacy_keys", &self.legacy_keys)
            .field("ttl_ms", &self.ttl_ms)
            .finish()
    }
}

impl<T: Clone + Default> KvHotConfig<T> {
    pub fn new(
        db: Option<Db>,
        primary_key: &'static str,
        legacy_keys: &'static [&'static str],
        parse: fn(Option<&str>, bool) -> T,
    ) -> Self {
        Self {
            db,
            primary_key,
            legacy_keys,
            ttl_ms: DEFAULT_KV_REFRESH_INTERVAL_MS,
            parse,
            cache: Mutex::new(CacheSlot::default()),
            refresh_lock: Mutex::new(()),
            #[cfg(test)]
            test_override: Mutex::new(None),
        }
    }

    pub fn db(&self) -> Option<&Db> {
        self.db.as_ref()
    }

    pub fn get(&self, now_ms: i64) -> T {
        #[cfg(test)]
        if let Some(ov) = self
            .test_override
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        {
            return ov;
        }

        {
            let cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            if cache.loaded_at_ms != i64::MIN
                && now_ms >= cache.loaded_at_ms
                && now_ms.saturating_sub(cache.loaded_at_ms) < self.ttl_ms
            {
                return cache.cfg.clone();
            }
        }

        let Some(db) = &self.db else {
            return T::default();
        };

        let _refresh = self.refresh_lock.lock().unwrap_or_else(|e| e.into_inner());
        let stale_cached = {
            let cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            if cache.loaded_at_ms != i64::MIN
                && now_ms >= cache.loaded_at_ms
                && now_ms.saturating_sub(cache.loaded_at_ms) < self.ttl_ms
            {
                return cache.cfg.clone();
            }
            (cache.loaded_at_ms != i64::MIN).then(|| cache.cfg.clone())
        };

        let Some(fetched) = self.query_from_db(db) else {
            return stale_cached.unwrap_or_else(|| (self.parse)(None, false));
        };
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        cache.loaded_at_ms = now_ms;
        cache.cfg = fetched.clone();
        fetched
    }

    pub fn invalidate(&self) {
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        *cache = CacheSlot::default();
    }

    #[cfg(test)]
    pub fn set_override(&self, value: Option<T>) {
        *self
            .test_override
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = value;
    }

    fn query_from_db(&self, db: &Db) -> Option<T> {
        let primary_key = self.primary_key;
        let legacy_keys = self.legacy_keys;
        let parse = self.parse;
        db.with_read(|conn| {
            if let Some(raw) = read_kv_value_on(conn, primary_key) {
                return parse(Some(&raw), false);
            }
            for &legacy in legacy_keys {
                if let Some(raw) = read_kv_value_on(conn, legacy) {
                    return parse(Some(&raw), true);
                }
            }
            parse(None, false)
        })
    }
}

fn read_kv_value_on(conn: &rusqlite::Connection, key: &str) -> Option<String> {
    conn.query_row(
        "SELECT value FROM kv WHERE key = ?1 LIMIT 1",
        rusqlite::params![key],
        |row| row.get(0),
    )
    .optional()
    .ok()
    .flatten()
    .filter(|raw: &String| !raw.trim().is_empty())
}

/// Deterministic 64-bit FNV-1a hash used for non-cryptographic per-account phasing & jitter.
pub(crate) fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Debug, Default, PartialEq, Eq)]
    struct DummyCfg {
        tag: String,
        legacy: bool,
    }

    fn parse_dummy(raw: Option<&str>, from_legacy: bool) -> DummyCfg {
        match raw {
            Some(s) => DummyCfg {
                tag: s.trim().to_string(),
                legacy: from_legacy,
            },
            None => DummyCfg::default(),
        }
    }

    #[test]
    fn primary_overrides_legacy_and_falls_back_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("kv-cache.db")).unwrap();
        let hot = KvHotConfig::new(
            Some(db.clone()),
            "primaryKey",
            &["legacyKey"],
            parse_dummy,
        );
        let t0 = 1_700_000_000_000i64;
        assert_eq!(hot.get(t0), DummyCfg::default());

        // Write legacy key only -> picked up after TTL
        db.with(|conn| {
            conn.execute(
                "INSERT INTO kv(key, value) VALUES ('legacyKey', 'from-legacy')",
                [],
            )
            .unwrap();
        });
        assert_eq!(
            hot.get(t0 + 1_000),
            DummyCfg::default(),
            "within 5s TTL should serve cached value"
        );
        let legacy_loaded = hot.get(t0 + DEFAULT_KV_REFRESH_INTERVAL_MS + 1);
        assert_eq!(
            legacy_loaded,
            DummyCfg {
                tag: "from-legacy".to_string(),
                legacy: true,
            }
        );

        // Write primary key -> overrides legacy after TTL
        db.with(|conn| {
            conn.execute(
                "INSERT INTO kv(key, value) VALUES ('primaryKey', 'from-primary')",
                [],
            )
            .unwrap();
        });
        let primary_loaded = hot.get(t0 + 2 * DEFAULT_KV_REFRESH_INTERVAL_MS + 10);
        assert_eq!(
            primary_loaded,
            DummyCfg {
                tag: "from-primary".to_string(),
                legacy: false,
            }
        );

        // Clock rollback before loaded_at_ms refreshes rather than getting stuck
        hot.invalidate();
        assert_eq!(
            hot.get(t0),
            DummyCfg {
                tag: "from-primary".to_string(),
                legacy: false,
            }
        );
        db.with(|conn| {
            conn.execute("UPDATE kv SET value = 'rolled-back' WHERE key = 'primaryKey'", [])
                .unwrap();
        });
        assert_eq!(
            hot.get(t0 - 1_000),
            DummyCfg {
                tag: "rolled-back".to_string(),
                legacy: false,
            }
        );
    }

    #[test]
    fn concurrent_ttl_expiry_singleflights_and_preserves_stale_on_saturation() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{mpsc, Arc, Barrier};
        use std::time::Duration;

        static PARSE_CALLS: AtomicUsize = AtomicUsize::new(0);
        fn counting_parse(raw: Option<&str>, from_legacy: bool) -> DummyCfg {
            PARSE_CALLS.fetch_add(1, Ordering::AcqRel);
            std::thread::sleep(Duration::from_millis(15));
            parse_dummy(raw, from_legacy)
        }

        PARSE_CALLS.store(0, Ordering::Release);
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open_with_read_pool_for_test(
            &dir.path().join("kv-singleflight.db"),
            1,
            Duration::from_millis(60),
        )
        .unwrap();
        db.with(|conn| {
            conn.execute(
                "INSERT INTO kv(key, value) VALUES ('primaryKey', 'steady-value')",
                [],
            )
            .unwrap();
        });

        let hot = Arc::new(KvHotConfig::new(
            Some(db.clone()),
            "primaryKey",
            &["legacyKey"],
            counting_parse,
        ));
        let t0 = 1_700_000_000_000i64;
        let barrier = Arc::new(Barrier::new(8));
        let mut handles = Vec::new();
        for _ in 0..8 {
            let hot = Arc::clone(&hot);
            let barrier = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                hot.get(t0)
            }));
        }
        for h in handles {
            assert_eq!(
                h.join().unwrap(),
                DummyCfg {
                    tag: "steady-value".to_string(),
                    legacy: false,
                }
            );
        }
        assert_eq!(
            PARSE_CALLS.load(Ordering::Acquire),
            1,
            "concurrent callers on expired TTL must share a single DB read"
        );

        // Hold the sole read-pool slot so TTL refresh saturates; stale cached config must be preserved.
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let db_holder = db.clone();
        let holder = std::thread::spawn(move || {
            db_holder.with_read(|_conn| {
                entered_tx.send(()).unwrap();
                let _ = release_rx.recv_timeout(Duration::from_secs(5));
            });
        });
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();

        let stale = hot.get(t0 + DEFAULT_KV_REFRESH_INTERVAL_MS + 100);
        assert_eq!(
            stale,
            DummyCfg {
                tag: "steady-value".to_string(),
                legacy: false,
            },
            "saturated read pool must serve stale cached config rather than clobbering with Default"
        );

        let _ = release_tx.send(());
        holder.join().unwrap();
    }
}
