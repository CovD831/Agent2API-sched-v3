//! 本地存储的**唯一真相**：单文件 SQLite 库 `{config_dir}/agent2api.db`。
//!
//! ── 这一层要解决什么问题 ────────────────────────────────────
//! 改造前所有数据都是「文件 + 全量内存快照」：config.json、accounts.json、
//! logs.jsonl、requests.jsonl、request-daily.jsonl、debug-traffic.jsonl、
//! desktop-settings.json。每个 store 自己实现「载入 / 裁剪 /
//! 整文件重写 / 崩溃后从半截文件恢复」，同一件事（比如保留期裁剪、未知字段
//! 兜底、并发写入的串行化）被抄了七八遍，口径各有细微差别。交给 SQLite 之后：
//! 事务、索引、原子落盘都由库负责，各 store 不再需要持有全量快照。
//!
//! ── 接线进度（各切片逐个接过来）─────────────────────────────
//! 本模块提供连接、schema 与旧文件迁移框架；**具体的 store 由后续切片逐个
//! 接过来**，所以短期内会出现「一部分数据在库里、另一部分还在旧文件里」的
//! 并存状态，那是迁移过程中的正常中间态，不是 bug。
//!   已接入：**账号**（`core::account_store` → `accounts` 表；旧
//!           `accounts.json` 由 `migrate::import_accounts` 一次性搬入）、
//!           **事件日志**（`logs_store` → `logs` 表；旧 `logs.jsonl`
//!           由 `migrate::import_logs` 一次性搬入）、
//!           **请求统计**（`request_stats` → `requests` / `request_daily`
//!           两张表；旧 `requests.jsonl` / `request-daily.jsonl` 由
//!           `migrate::import_requests` / `migrate::import_daily` 一次性搬入）、
//!           **调试报文**（`core::debug_traffic` → `debug_traffic` 表；
//!           旧 `debug-traffic.jsonl` 由 `migrate::import_debug` 一次性搬入）、
//!           **网关配置**（`config` → `kv` 表，**每个顶层键一行**；旧
//!           `config.json` 由 `migrate::import_config` 一次性搬入）、
//!           **桌面设置**（壳侧 `settings` → `kv` 表的 `desktopSettings` 键；
//!           旧 `desktop-settings.json` 由 `migrate::import_settings` 一次性搬入）
//!   未接入：无 —— 七个旧文件全部迁完（本切片是最后一个）。
//!
//! ── `kv` 的两类键（本切片起两类的写入方都齐了）───────────────
//! 配置的顶层键（原名直用）与「其它零散状态」的固定键（`desktopSettings` /
//! `priorityScope` / `logsNextId` / `configMigrated`，以及**遗留**的
//! `desensitize` —— 那个功能已删、数据留着）共用这一张
//! 表，而**配置的写侧要做「删除已不存在的键」**：它必须知道哪些键不归自己管，
//! 否则写一次配置就会把别人的状态删掉。这条边界的唯一事实来源是
//! [`schema::RESERVED_KV_KEYS`]，完整约束见 `schema` 模块头的
//! 「两类键名绝不能相撞」一节（新增固定键时**必须**回去核对）。
//!
//! ```text
//! server/db/
//!   mod.rs     连接与句柄（本文件）：Db::open / with / with_mut / file
//!   schema.rs  全部建表 DDL 与版本管理（PRAGMA user_version 逐版本升级）
//!   migrate/   旧文件 → 数据库的一次性迁移（框架 + 每个迁移项一个文件）
//! ```
//!
//! ── 为什么单连接而不是连接池 ────────────────────────────────
//! 本项目是单进程单文件，写入天然被 SQLite 串行化（同一时刻只允许一个写
//! 事务），池子只能并发出「读」——而我们的读集中在少数几条 API 上，量级远
//! 没到需要并发的程度。代价却实打实：每条连接一份页缓存、多写者互相
//! SQLITE_BUSY、以及「哪个连接看到哪个快照」这类只在多连接下才存在的 bug。
//! 单连接 + 一把 Mutex 与现在「内存快照 + 单锁」的形状最接近，迁移期两边
//! 行为好对照。真要并发读，先按 SQLite 官方建议上 WAL + 多连接，而不是
//! 先引入池化库。
//!
//! ── 为什么是 Mutex 而不是 RwLock ────────────────────────────
//! `rusqlite::Connection` 的方法大多取 `&self`（`prepare` / `execute` /
//! `query_row`），看上去 `RwLock<Connection>` 能让多个读并发。但：
//!   1. **写入是串行的**，读锁挡不住写，真正的并发收益只有「纯读同时发生」
//!      这一个场景；
//!   2. 事务需要 `&mut self`（写事务更是独占），一旦有写，RwLock 立刻退化成
//!      「全员排队」，还多出一条「锁升级会死锁」的约束要绕；
//!   3. 读写锁的公平性与写饿死问题在 `std` 的实现里不保证，排查成本高。
//! 结论：`Mutex` 语义简单、与「SQLite 单写者」这个事实一致，不用 `RwLock`。
//! （对比 `request_stats` / `logs_store` 的 `file_path` 用 RwLock：那是**读多写
//! 极少**的纯内存字段（只为保留旧访问器的形状而存在），与这里「每次访问都可能
//! 写盘」的形态不同，不是同一类取舍。）
//!
//! ── 硬约束：持锁期间绝不做网络请求 ──────────────────────────
//! 这条是本项目既有的、跨模块的一致要求（见 `core::account_store` 模块头）：
//! 这里只有一把锁，持锁期间做一次出网请求，等于把**所有**管理 API 与转发
//! 记账全部堵在那一秒上。访问器的闭包形态（`with` / `with_mut`）本身就是为
//! 这条约束服务的：闭包里只放「读/写数据库」的几行，需要出网的事先在闭包内
//! 取出快照、出了闭包再发请求、然后单独回写一次。
//!
//! ── 打开失败为什么不是致命错误 ──────────────────────────────
//! `Db::open` 返回 `Result<Db, String>`，而调用方（`ServerState::bootstrap`）
//! 把失败降级成 `Option<Db> = None`：release 构建是 panic=abort，磁盘满 /
//! 权限不足 / 库文件损坏都不该让整个桌面应用闪退。网关降级启动至少还能给出
//! 可读的错误页面与日志。各 store 的接线点要按「数据库可能不存在」写。

pub mod backup;
mod codearts_slot;
mod durable;
mod credential_epoch;
pub mod migrate;
mod revisions;
pub mod schema;
mod task_guard;

pub(crate) use codearts_slot::CodeArtsTransaction;
pub(crate) use durable::Durable;
pub(crate) use credential_epoch::{AccountChange, CredentialSource, CredentialSourceError};
pub(crate) use revisions::AccountChanges;
pub(crate) use task_guard::{TaskTransaction, TaskTransactionError};

use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering},
    Arc, Condvar, Mutex,
};
use std::time::{Duration, Instant};

use rusqlite::Connection;

const READ_POOL_MAX_CONNS: usize = 8;
const READ_POOL_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const READ_POOL_SATURATED_LOG_INTERVAL_MS: i64 = 30_000;

/// 数据库文件名。放配置目录（`~/.agent2api`）里，与 config.json / 日志并排 ——
/// 用户在设置页看到的「配置目录」就是这一个位置，备份与排障只需要它。
/// 路径由 `config::config_dir()` 派生，本模块不自己去查 home 目录。
/// （接入本库的五个 store —— 账号、事件日志、请求统计、调试报文、脱敏词表 ——
/// 改造后都不再有自己的文件名，它们的数据都在本库的各张表里。）
pub const FILE_NAME: &str = "agent2api.db";

static QUERY_CACHE_GENERATION: AtomicU64 = AtomicU64::new(0);

pub(crate) fn query_cache_generation() -> u64 {
    QUERY_CACHE_GENERATION.load(Ordering::Acquire)
}

pub(crate) fn invalidate_query_caches() {
    QUERY_CACHE_GENERATION.fetch_add(1, Ordering::AcqRel);
    crate::server::core::panel_events::notify(crate::server::core::panel_events::Change::Accounts);
    crate::server::core::panel_events::notify(crate::server::core::panel_events::Change::Balances);
    crate::server::core::panel_events::notify(crate::server::core::panel_events::Change::Usage);
    crate::server::core::panel_events::notify(crate::server::core::panel_events::Change::Proxies);
}

/// SQLite 连接句柄。`Clone` 共享**同一个**连接（内部 `Arc`）。
///
/// 与 `AccountStore` 的 `Arc<Inner>` 是同一个模式：`ServerState` 是 `Clone` 的
/// （axum handler 靠克隆拿状态），所以可变状态一律做成「轻量句柄 + 内部锁」，
/// 让 handler 拿到就能用，不必关心加锁。克隆 `Db` 不会打开第二条连接。
///
/// `Send + Sync + 'static` 由 `Arc<Mutex<Connection>>` 提供：
/// `rusqlite::Connection` 是 `Send` 但**不是** `Sync`（它内部有 SQLite 的连接
/// 状态），`Mutex<T>: Sync` 要求 `T: Send`，正好成立 —— 这也正是必须包一层
/// `Mutex` 而不能直接把 `Connection` 塞进 `Arc` 的原因（那会直接编译不过）。
#[derive(Clone)]
pub struct Db {
    /// 连接本体 + 库文件路径。路径与连接同放一份 `Arc` 里，`file()` 因此不必
    /// 再取一次锁 —— 路径从打开后就不再变（不搬家：换目录是「新建库 + 导入」，
    /// 不是改这个字段）。
    inner: Arc<DbInner>,
}

struct ReadPoolState {
    idle: Vec<Connection>,
    checked_out: usize,
    generation: u64,
}

enum AcquireOutcome {
    Acquired { conn: Connection, generation: u64 },
    Unsupported,
    Saturated,
}

struct ReadPool {
    file: PathBuf,
    state: Mutex<ReadPoolState>,
    available: Condvar,
    max_conns: usize,
    wait_timeout: Duration,
    last_saturated_log_ms: AtomicI64,
}

impl ReadPool {
    fn with_timeout(file: PathBuf, max_conns: usize, wait_timeout: Duration) -> Self {
        let max_conns = max_conns.max(1);
        Self {
            file,
            state: Mutex::new(ReadPoolState {
                idle: Vec::with_capacity(max_conns),
                checked_out: 0,
                generation: 0,
            }),
            available: Condvar::new(),
            max_conns,
            wait_timeout,
            last_saturated_log_ms: AtomicI64::new(0),
        }
    }

    fn acquire(&self) -> AcquireOutcome {
        if self.file.as_os_str().is_empty() || self.file == Path::new(":memory:") {
            return AcquireOutcome::Unsupported;
        }
        let deadline = Instant::now() + self.wait_timeout;
        let generation = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                if let Some(conn) = state.idle.pop() {
                    state.checked_out += 1;
                    return AcquireOutcome::Acquired {
                        conn,
                        generation: state.generation,
                    };
                }
                if state.checked_out < self.max_conns {
                    state.checked_out += 1;
                    break state.generation;
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return AcquireOutcome::Saturated;
                }
                let (next_state, wait_res) = self
                    .available
                    .wait_timeout(state, remaining)
                    .unwrap_or_else(|e| e.into_inner());
                state = next_state;
                if wait_res.timed_out()
                    && state.idle.is_empty()
                    && state.checked_out >= self.max_conns
                {
                    return AcquireOutcome::Saturated;
                }
            }
        };
        let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
            | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let opened = Connection::open_with_flags(&self.file, flags)
            .ok()
            .and_then(|conn| apply_read_pragmas(&conn).ok().map(|()| conn));
        match opened {
            Some(conn) => AcquireOutcome::Acquired { conn, generation },
            None => {
                self.release(None, generation);
                AcquireOutcome::Unsupported
            }
        }
    }

    fn release(&self, conn: Option<Connection>, acquired_generation: u64) {
        let mut discarded = None;
        {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.checked_out = state.checked_out.saturating_sub(1);
            if let Some(conn) = conn {
                if acquired_generation == state.generation
                    && conn.is_autocommit()
                    && state.idle.len() + state.checked_out < self.max_conns
                {
                    state.idle.push(conn);
                } else {
                    discarded = Some(conn);
                }
            }
            self.available.notify_one();
        }
        drop(discarded);
    }

    fn clear_idle(&self) {
        let drained = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.generation = state.generation.wrapping_add(1);
            std::mem::take(&mut state.idle)
        };
        drop(drained);
    }

    fn note_saturated(&self) {
        let now = crate::server::logging::now_ms();
        let prev = self.last_saturated_log_ms.load(Ordering::Relaxed);
        if now.saturating_sub(prev) >= READ_POOL_SATURATED_LOG_INTERVAL_MS
            && self
                .last_saturated_log_ms
                .compare_exchange(prev, now, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
        {
            crate::server::logging::console_line(
                "[Db]",
                "⚠️ SQLite 只读连接池饱和（等待超时），本次只读查询已放弃以避免挤占主写连接",
            );
        }
    }
}

struct PooledReader<'a> {
    pool: &'a ReadPool,
    conn: Option<Connection>,
    generation: u64,
}

impl Drop for PooledReader<'_> {
    fn drop(&mut self) {
        self.pool.release(self.conn.take(), self.generation);
    }
}

struct DbInner {
    /// 单连接。锁中毒时按「数据库不可用」处理，**不用** `into_inner()` 接管 ——
    /// 与 `core::egress` / `logs_store` 的取向不同，理由见 `with` 的注释。
    conn: Mutex<credential_epoch::ConnectionState>,
    /// WAL 模式下的只读连接池，供纯读查询并发使用而不阻塞于写锁。
    readers: ReadPool,
    /// 仅在短事务无法确认已结束或无法恢复连接设置时隔离；所有访问须在conn锁内检查。
    task_guard_unusable: AtomicBool,
    /// 库文件路径（打开时确定，之后不变）
    file: PathBuf,
    accounts: Arc<revisions::AccountRevisions>,
    requests: Arc<AtomicU64>,
    usage: Arc<AtomicU64>,
}

impl Db {
    /// 打开（必要时创建）数据库并完成初始化：建父目录 → 连接 → 设 PRAGMA →
    /// 跑 schema 迁移。
    ///
    /// **旧文件迁移不在这里**（`migrate::run_legacy_migrations` 由调用点在
    /// 打开成功后自己跑）：迁移要往表里写数据、还要给用户报「导入了多少条」，
    /// 而本函数的返回值只有一个 `Db` —— 把迁移塞进来就只能吞掉那个结果，
    /// 或者为它加一个专门的返回值（于是「打开数据库」这件事被迫知道迁移）。
    /// 分开之后各司其职，且调用点能按自己的日志通道汇报迁移结果。
    /// （现在那个调用点是 `POST /api/upgrade/run`，不是启动流程 ——
    /// 启动只探测「还有没有旧文件」，见 `migrate::has_pending`。）
    ///
    /// 返回 `String` 错误而不是自定义错误枚举：与 `AccountStoreError` 的字符串
    /// 承载一致 —— 这里唯一的消费者是启动日志，调用方只需要「一句能打给人看的
    /// 话」，不需要按错误分支处理。
    ///
    /// 父目录必须自己建：首次运行时 `{config_dir}` 可能还不存在（全新安装、
    /// 用户刚改过保存位置），而 SQLite 的 `open` 只创建**库文件**，不会
    /// 递归建目录 —— 缺目录时它会直接以「无法打开数据库文件」失败。
    pub fn open(path: &Path) -> Result<Db, String> {
        Self::open_with_read_pool(path, READ_POOL_MAX_CONNS, READ_POOL_WAIT_TIMEOUT)
    }

    fn open_with_read_pool(
        path: &Path,
        max_read_conns: usize,
        read_wait_timeout: Duration,
    ) -> Result<Db, String> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)
                    .map_err(|error| format!("创建数据库目录失败: {error}"))?;
            }
        }
        let conn = Connection::open(path).map_err(|error| format!("打开数据库失败: {error}"))?;
        apply_pragmas(&conn)?;
        schema::migrate(&conn).map_err(|error| format!("建表/升级 schema 失败: {error}"))?;
        let accounts = Arc::new(revisions::AccountRevisions::default());
        let requests = Arc::new(AtomicU64::new(0));
        let usage = Arc::new(AtomicU64::new(0));
        install_cloud_sync_hook(&conn, accounts.clone(), requests.clone(), usage.clone());
        let file = path.to_path_buf();
        Ok(Db {
            inner: Arc::new(DbInner {
                conn: Mutex::new(credential_epoch::ConnectionState::new(conn)),
                readers: ReadPool::with_timeout(file.clone(), max_read_conns, read_wait_timeout),
                task_guard_unusable: AtomicBool::new(false),
                file,
                accounts,
                requests,
                usage,
            }),
        })
    }

    #[cfg(test)]
    pub(crate) fn open_with_read_pool_for_test(
        path: &Path,
        max_read_conns: usize,
        read_wait_timeout: Duration,
    ) -> Result<Db, String> {
        Self::open_with_read_pool(path, max_read_conns, read_wait_timeout)
    }

    /// 取锁执行闭包（普通读写）。**锁中毒（某次持锁 panic）时返回 `None`**，
    /// 调用方据此保守回落（返回默认值 / 跳过这一步 / 走旧文件路径）。
    ///
    /// ── 为什么不学其它模块的 `poisoned.into_inner()` ──────────
    /// 那些模块（`request_stats` / `core::debug_traffic`）持的是自管理状态
    /// （前者是内存快照 + 落盘，现在只剩一个「调用序列」标记），panic 打断最多
    /// 丢一次未落盘的写，接管继续用是划算的 —— 它们的注释里写的是
    /// 「统计数据的完整性远不如服务不因统计而崩重要」。
    /// 这里不同：被 panic 打断的很可能是**一个未提交的 SQLite 事务**或一次
    /// 走到一半的多语句写。`into_inner()` 之后我们无从知道库停在哪个中间态，
    /// 继续读会把「半截数据」当成真相喂给上层 —— 那比「这一项功能暂时不可用」
    /// 严重得多。所以中毒即视为不可用：`None` 让调用方显式选择降级行为
    /// （比如日志明细这一项先不落库），故障面被限制在单个 store 上。
    /// 注意这与「打开失败降级」是同一取向：**数据库的问题不该让服务崩**，
    /// 但也绝不该悄悄给出错误答案。
    ///
    /// ── 与各 store 那把锁的取向不冲突 ──────────────────────────
    /// `AccountStore::guard` / `LogStore::guard` **仍然** `into_inner()` 接管 ——
    /// 它们保护的是「一次读改写周期」这个调度点，锁内没有需要保持一致的数据
    /// （真正的数据在库里）。两处判据不同正是因为**保护对象不同**：这里持的是
    /// 连接本身（状态可能停在事务中间），那里持的是空标记。
    pub fn with<T>(&self, f: impl FnOnce(&Connection) -> T) -> Option<T> {
        match self.inner.conn.lock() {
            Ok(conn) => {
                if self.inner.task_guard_unusable.load(Ordering::Acquire) {
                    return None;
                }
                Some(f(&conn))
            }
            Err(_) => None,
        }
    }

    /// 取锁执行闭包，但给的是 `&mut Connection` —— **需要事务的批量写用这个**。
    ///
    /// `Connection::transaction()` 的签名是 `&mut self`（写事务是独占的，
    /// 期间不允许在同一连接上再发语句，类型系统要求独占借用才安全）。
    /// `with` 只能给 `&Connection`，拿不到事务。两条路可以绕：
    ///   - `unchecked_transaction()`（取 `&self`）：能编过，但它把「事务期间
    ///     不得借用连接」这条规则变成运行期检查，用错就是 `SQLITE_MISUSE`；
    ///   - 提供 `with_mut`：把「我要写一批」这件事写进调用点的类型里。
    /// 取后者：调用方一眼能看出哪些操作是批量写，而 `with` / `with_mut` 的
    /// 选择就是一句「要不要事务」，不必记住哪个 API 是 unsafe 变体。
    ///
    /// 与 `with` 共用同一把锁，因此两者**不会**并发：一个 `with_mut` 里跑事务
    /// 期间，其它 `with` 调用会照常在锁上排队。这正是单连接想要的效果。
    ///
    /// 调用点：`AccountStore::with_conn_mut`（账号层的批量写与整份状态差异写 ——
    /// 批量改/删、`migrate_startup`、三家旧数据导入、导入合并）。
    pub fn with_mut<T>(&self, f: impl FnOnce(&mut Connection) -> T) -> Option<T> {
        match self.inner.conn.lock() {
            Ok(mut conn) => {
                if self.inner.task_guard_unusable.load(Ordering::Acquire) {
                    return None;
                }
                Some(f(&mut conn))
            }
            Err(_) => None,
        }
    }

    /// 使用有界 WAL 只读连接池执行纯读操作，不争抢主连接写锁。
    /// 若只读连接不支持或无法打开（如 `:memory:` 库），保守回落到 `with_mut`；
    /// 若只读池并发已达上限且等待超时，直接返回 `None` 以避免只读风暴拖垮主写连接。
    pub fn with_read<T>(&self, f: impl FnOnce(&mut Connection) -> T) -> Option<T> {
        if self.inner.task_guard_unusable.load(Ordering::Acquire) {
            return None;
        }
        match self.inner.readers.acquire() {
            AcquireOutcome::Acquired { conn, generation } => {
                let mut guard = PooledReader {
                    pool: &self.inner.readers,
                    conn: Some(conn),
                    generation,
                };
                if self.inner.task_guard_unusable.load(Ordering::Acquire) {
                    return None;
                }
                guard.conn.as_mut().map(f)
            }
            AcquireOutcome::Unsupported => self.with_mut(f),
            AcquireOutcome::Saturated => {
                self.inner.readers.note_saturated();
                None
            }
        }
    }

    pub(crate) fn clear_read_pool(&self) {
        self.inner.readers.clear_idle();
    }

    pub(crate) fn request_revision(&self) -> u64 {
        self.inner.requests.load(Ordering::Acquire)
    }

    pub(crate) fn usage_revision(&self) -> u64 {
        self.inner.usage.load(Ordering::Acquire)
    }

    pub(crate) fn account_revision(&self) -> u64 {
        self.inner.accounts.current()
    }

    pub(crate) fn account_changes(&self, since: Option<u64>) -> AccountChanges {
        self.inner.accounts.since(since)
    }

    pub(crate) fn invalidate_accounts(&self) {
        self.inner.accounts.invalidate();
    }

    /// 库文件路径（排障直读 / 启动日志展示）。
    ///
    /// 返回 `&Path` 而不是 `PathBuf`：路径在打开时定死（**不搬家** ——
    /// 换保存位置是「新建库 + 导入」，不是改这个字段），调用方只是拿去看看或
    /// 拼串，不需要所有权。
    /// 本方法**不取锁**：路径不在锁保护范围内，读它不该和正在跑的事务抢锁
    /// （启动日志那一行就是典型场景 —— 那时可能正有别的访问在跑）。
    pub fn file(&self) -> &Path {
        &self.inner.file
    }
}

/// 只读地取某个库文件的 `PRAGMA user_version`（读不到返回 `None`）。
///
/// ── 为什么需要一条「独立于 `Db`」的读法 ──────────────────────
/// 唯一调用点是 `ServerState::bootstrap` 里 `Db::open` **失败之后**那一步：那时
/// 没有可用的 `Db` 句柄（正因为 schema 版本不符才失败），但仍需要知道「库里写的
/// 版本号是多少」才能判断该不该让启动明确失败（库版本**高于**本程序 = 用户回退到
/// 旧版本，见 `schema::migrate` 的拒绝分支与 `SCHEMA_VERSION` 的 v14 段）。
/// 这里开一条**短命连接**只做「打开 → 读一个 PRAGMA → 关掉」。
///
/// 任何失败（文件不在、权限、库损坏、PRAGMA 读不出）一律返回 `None`：
/// **读不到版本号 ≠ 版本不符**，据此拒绝启动会把「库彻底坏了」这种本该降级继续
/// 的情形也变成启动失败。调用方只在拿到确切的 `Some(版本)` 且大于本程序时才拒绝。
pub fn stored_schema_version(path: &Path) -> Option<i64> {
    let conn = Connection::open(path).ok()?;
    conn.pragma_query_value(None, "user_version", |row| row.get(0))
        .ok()
}

/// 打开连接后必须设置的 PRAGMA。
///
/// 用 `execute_batch` 一次跑完而不是逐条 `pragma_update`：`journal_mode` 这个
/// PRAGMA **会返回一行结果**（新/旧的日志模式），走 `pragma_update` 会碰到
/// 「语句返回了行却没人取」的返回值处理问题；`execute_batch` 只要求语句跑完，
/// 不解析结果行，这几条一条串写最省事。
///
/// 四条各自的作用：
///   - `journal_mode=WAL`：写不再阻塞读（回滚日志模式下写期间读会被挡住）。
///     注意 WAL 是**写进库文件头的持久设置**，设一次以后一直有效；这里每次
///     打开都设一遍是为了幂等，且能从回滚日志模式库里自动切过来。
///     代价是多出 `-wal` / `-shm` 两个附属文件，备份时要么用 SQLite 的
///     在线备份，要么三件一起拷（后续「导出/清理」任务需要注意）。
///   - `synchronous=NORMAL`：WAL 下的推荐档位 —— 事务提交不再每次 fsync
///     WAL 文件，只在检查点落盘时 fsync。掉电**不会损坏库**（WAL 本身是
///     崩溃安全的），最多丢最近若干已提交事务；换来的是写入快一个量级。
///     普通日志/统计仍使用此档；CodeArts 封闭发送槽另在原锁内、BEGIN 前临时升到 FULL。
///     槽的 COMMIT 事实与设置恢复分别确认，不能用本默认值推定一次材料已经耐久消费。
///   - `foreign_keys=ON`：SQLite 默认**关闭**外键约束（为兼容旧版而留的坑），
///     必须逐连接开启。现在表之间还没有外键，但先开着 —— 后续切片加关联表时
///     不会因为「忘了开这个 PRAGMA」而静默失去约束。
///   - `busy_timeout=5000`：写锁被别人持着时最多等 5 秒，而不是立刻报
///     `SQLITE_BUSY`。这一条只在**跨进程**时起作用：本机可能同时跑两个实例
///     （桌面壳让开发版与正式版并存 —— 端口与 identifier 各自独立，数据目录
///     仍共用同一个库），而进程内那把连接锁管不到另一个进程。桌面壳读设置
///     的那条短命连接同样设了 5 秒，两处口径一致。连接级设置，不写进库文件，
///     每次打开都要设。
const ENV_SQLITE_CACHE_KIB: &str = "AGENT2API_SQLITE_CACHE_KIB";
const ENV_SQLITE_MMAP_BYTES: &str = "AGENT2API_SQLITE_MMAP_BYTES";
const ENV_SQLITE_WAL_AUTOCHECKPOINT: &str = "AGENT2API_SQLITE_WAL_AUTOCHECKPOINT";
const DEFAULT_WRITER_CACHE_KIB: u64 = 131_072; // 128 MiB
const DEFAULT_READER_CACHE_KIB: u64 = 32_768; // 32 MiB
const DEFAULT_WRITER_MMAP_BYTES: u64 = 536_870_912; // 512 MiB
const DEFAULT_READER_MMAP_BYTES: u64 = 268_435_456; // 256 MiB
const DEFAULT_WAL_AUTOCHECKPOINT_PAGES: u64 = 8_192; // ~32 MiB (well below 64 MiB journal_size_limit)

fn parse_env_u64(name: &str) -> Option<u64> {
    std::env::var(name)
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
}

fn writer_pragma_sql() -> String {
    let cache_kib = parse_env_u64(ENV_SQLITE_CACHE_KIB)
        .unwrap_or(DEFAULT_WRITER_CACHE_KIB)
        .clamp(4_096, 1_048_576);
    let mmap_bytes = parse_env_u64(ENV_SQLITE_MMAP_BYTES)
        .unwrap_or(DEFAULT_WRITER_MMAP_BYTES)
        .min(8 * 1024 * 1024 * 1024);
    let wal_ckpt = parse_env_u64(ENV_SQLITE_WAL_AUTOCHECKPOINT)
        .unwrap_or(DEFAULT_WAL_AUTOCHECKPOINT_PAGES)
        .clamp(1_000, 32_768);
    format!(
        "PRAGMA journal_mode=WAL;\n\
         PRAGMA synchronous=NORMAL;\n\
         PRAGMA foreign_keys=ON;\n\
         PRAGMA busy_timeout=5000;\n\
         PRAGMA cache_size=-{cache_kib};\n\
         PRAGMA temp_store=MEMORY;\n\
         PRAGMA mmap_size={mmap_bytes};\n\
         PRAGMA wal_autocheckpoint={wal_ckpt};\n\
         PRAGMA journal_size_limit=67108864;"
    )
}

fn reader_pragma_sql() -> String {
    let cache_kib = parse_env_u64(ENV_SQLITE_CACHE_KIB)
        .map(|writer| (writer / 4).clamp(8_192, 262_144))
        .unwrap_or(DEFAULT_READER_CACHE_KIB);
    let mmap_bytes = parse_env_u64(ENV_SQLITE_MMAP_BYTES)
        .map(|writer| (writer / 2).min(4 * 1024 * 1024 * 1024))
        .unwrap_or(DEFAULT_READER_MMAP_BYTES);
    format!(
        "PRAGMA query_only=ON;\n\
         PRAGMA busy_timeout=5000;\n\
         PRAGMA cache_size=-{cache_kib};\n\
         PRAGMA temp_store=MEMORY;\n\
         PRAGMA mmap_size={mmap_bytes};"
    )
}

fn apply_pragmas(conn: &Connection) -> Result<(), String> {
    conn.execute_batch(&writer_pragma_sql())
        .map_err(|error| format!("设置数据库 PRAGMA 失败: {error}"))
}

fn apply_read_pragmas(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(&reader_pragma_sql())
}

/// 给主连接装云同步的变更钩子（`core::cloud_sync::auto_sync`）。
///
/// ── 只监听三张业务表 ────────────────────────────────────────
/// `accounts` / `account_usage_records` / `checkin_records`。**不含 `kv`**：
/// `kv` 里混着 `logsNextId` 这种每秒都在变的本机状态，而 `update_hook` 的回调
/// 在语句执行期间被调用（连接锁已被持有），在回调里再查「改的是哪个键」属于
/// 重入 —— 那会让每一次日志写入都多一次查询。kv 的触发改在写入点显式通知
/// （见 `auto_sync` 模块头）。
///
/// ── 注册失败不阻断启动 ──────────────────────────────────────
/// 钩子只服务自动同步这一个可选功能。注册不上（旧版 SQLite 等）时最坏是
/// 「自动同步不触发」，手动上传照样可用 —— 不该让整个网关起不来。
/// 账号表同时记录行级失效信号；回调不读库，也不获取账号或快照的锁。
fn install_cloud_sync_hook(conn: &Connection, accounts: Arc<revisions::AccountRevisions>, requests: Arc<AtomicU64>, usage: Arc<AtomicU64>) {
    let result = conn.update_hook(Some(move |_action, _db: &str, table: &str, rowid: i64| {
        if table == "requests" {
            requests.fetch_add(1, Ordering::AcqRel);
        }
        if table == "accounts" {
            accounts.changed(rowid);
        }
        if table == "account_usage_records" {
            usage.fetch_add(1, Ordering::AcqRel);
            crate::server::core::panel_events::notify(crate::server::core::panel_events::Change::Balances);
        }
        crate::server::core::cloud_sync::auto_sync::on_table_change(table);
    }));
    if let Err(error) = result {
        // 此时日志库还没装（`Db::open` 早于 `logging::init_store`），只能走控制台
        crate::server::logging::console_line(
            "[CloudSync]",
            &format!("⚠️ 自动同步的数据库钩子注册失败（自动同步将不触发）: {error}"),
        );
    }
}

/// 测试专用临时库；守卫必须在所有数据库句柄释放之后销毁，Windows 才能清理文件。
#[cfg(test)]
pub(crate) mod test_temp {
    use std::path::{Path, PathBuf};

    use super::Db;

    pub struct TempDb {
        _directory: tempfile::TempDir,
        path: PathBuf,
    }

    impl TempDb {
        /// 建一个带标签的临时库。第二个返回值是删文件的守卫,**必须由调用方
        /// 持有到用例结束**(丢掉就等于回到"留一堆垃圾"的老行为)。
        pub fn open(label: &str) -> (Db, TempDb) {
            let safe: String = label
                .chars()
                .map(|c| if c.is_ascii_alphanumeric() || c == '-' { c.to_ascii_lowercase() } else { '-' })
                .collect();
            let directory = tempfile::Builder::new()
                .prefix(&format!("agent2api-test-{safe}-"))
                .tempdir()
                .expect("临时数据库目录应当可创建");
            let path = directory.path().join("agent2api.db");
            let db = Db::open(&path)
                .unwrap_or_else(|error| panic!("临时库打不开（{}）：{error}", path.display()));
            (db, TempDb { _directory: directory, path })
        }

        #[allow(dead_code)]
        pub fn path(&self) -> &Path {
            &self.path
        }
    }
}

#[cfg(test)]
mod read_pool_tests {
    use super::test_temp::TempDb;
    use std::sync::{mpsc, Arc};
    use std::time::Duration;

    #[test]
    fn with_read_runs_concurrently_while_write_lock_is_held() {
        let (db, _tmp) = TempDb::open("wal-read-pool");
        db.with_mut(|conn| {
            conn.execute(
                "INSERT INTO kv (key, value) VALUES ('wal_probe', 'ok')",
                [],
            )
            .unwrap();
        })
        .unwrap();

        let db_writer = Arc::new(db);
        let db_reader = Arc::clone(&db_writer);
        let (locked_tx, locked_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();

        let writer = std::thread::spawn(move || {
            db_writer.with_mut(|_conn| {
                locked_tx.send(()).unwrap();
                let _ = release_rx.recv_timeout(Duration::from_secs(5));
            });
        });

        locked_rx.recv_timeout(Duration::from_secs(2)).unwrap();

        let (read_tx, read_rx) = mpsc::channel();
        std::thread::spawn(move || {
            let value = db_reader
                .with_read(|conn| {
                    conn.query_row(
                        "SELECT value FROM kv WHERE key = 'wal_probe'",
                        [],
                        |row| row.get::<_, String>(0),
                    )
                })
                .unwrap()
                .unwrap();
            let _ = read_tx.send(value);
        });

        let value = read_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("with_read 不应阻塞于主写连接锁");
        assert_eq!(value, "ok");

        let _ = release_tx.send(());
        writer.join().unwrap();
    }

    #[test]
    fn with_read_bounds_concurrency_to_pool_limit() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Barrier;

        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(
            super::Db::open_with_read_pool_for_test(
                &dir.path().join("bounded-pool.db"),
                3,
                Duration::from_secs(3),
            )
            .unwrap(),
        );
        db.with_mut(|conn| {
            conn.execute("INSERT INTO kv (key, value) VALUES ('k', 'v')", [])
                .unwrap();
        })
        .unwrap();

        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(12));
        let mut handles = Vec::new();
        for _ in 0..12 {
            let db = Arc::clone(&db);
            let active = Arc::clone(&active);
            let peak = Arc::clone(&peak);
            let barrier = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                let v = db
                    .with_read(|conn| {
                        let cur = active.fetch_add(1, Ordering::AcqRel) + 1;
                        peak.fetch_max(cur, Ordering::AcqRel);
                        std::thread::sleep(Duration::from_millis(20));
                        let val: String = conn
                            .query_row("SELECT value FROM kv WHERE key = 'k'", [], |row| row.get(0))
                            .unwrap();
                        active.fetch_sub(1, Ordering::AcqRel);
                        val
                    })
                    .expect("bounded pool should serve all callers within timeout");
                assert_eq!(v, "v");
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert!(
            peak.load(Ordering::Acquire) <= 3,
            "peak concurrent readers exceeded max_conns=3: {}",
            peak.load(Ordering::Acquire)
        );
        let state = db.inner.readers.state.lock().unwrap();
        assert_eq!(state.checked_out, 0);
        assert!(state.idle.len() <= 3);
    }

    #[test]
    fn with_read_saturation_returns_none_without_blocking_writer() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(
            super::Db::open_with_read_pool_for_test(
                &dir.path().join("saturated-pool.db"),
                1,
                Duration::from_millis(80),
            )
            .unwrap(),
        );
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let db_holder = Arc::clone(&db);
        let holder = std::thread::spawn(move || {
            db_holder.with_read(|_conn| {
                entered_tx.send(()).unwrap();
                let _ = release_rx.recv_timeout(Duration::from_secs(5));
            });
        });

        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();

        // A second concurrent reader must time out and return None instead of opening extra FDs or blocking with_mut.
        let saturated = db.with_read(|conn| {
            conn.query_row("SELECT 1", [], |row| row.get::<_, i64>(0))
                .unwrap()
        });
        assert!(saturated.is_none(), "expected None when read pool is saturated");

        // Primary writer connection must remain unblocked even while the read pool is saturated.
        let written = db.with_mut(|conn| {
            conn.execute(
                "INSERT INTO kv (key, value) VALUES ('write_ok', 'yes')",
                [],
            )
            .unwrap()
        });
        assert_eq!(written, Some(1));

        let _ = release_tx.send(());
        holder.join().unwrap();
    }

    #[test]
    fn clear_read_pool_discards_stale_checked_out_connections_and_sets_pragmas() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(
            super::Db::open_with_read_pool_for_test(
                &dir.path().join("clear-pool.db"),
                2,
                Duration::from_secs(2),
            )
            .unwrap(),
        );
        let journal_limit: i64 = db
            .with(|conn| conn.pragma_query_value(None, "journal_size_limit", |row| row.get(0)))
            .unwrap()
            .unwrap();
        assert_eq!(journal_limit, 67_108_864);

        let read_cache: i64 = db
            .with_read(|conn| conn.pragma_query_value(None, "cache_size", |row| row.get(0)))
            .unwrap()
            .unwrap();
        assert_eq!(read_cache, -(super::DEFAULT_READER_CACHE_KIB as i64));

        let wal_ckpt: i64 = db
            .with(|conn| conn.pragma_query_value(None, "wal_autocheckpoint", |row| row.get(0)))
            .unwrap()
            .unwrap();
        assert_eq!(wal_ckpt, super::DEFAULT_WAL_AUTOCHECKPOINT_PAGES as i64);

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let db_holder = Arc::clone(&db);
        let holder = std::thread::spawn(move || {
            db_holder.with_read(|_conn| {
                entered_tx.send(()).unwrap();
                let _ = release_rx.recv_timeout(Duration::from_secs(5));
            });
        });
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        db.clear_read_pool();
        let _ = release_tx.send(());
        holder.join().unwrap();

        let state = db.inner.readers.state.lock().unwrap();
        assert_eq!(state.checked_out, 0);
        assert!(
            state.idle.is_empty(),
            "connection checked out before clear_read_pool must not be recycled into idle"
        );
    }
}
