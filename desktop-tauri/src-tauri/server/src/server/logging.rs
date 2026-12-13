//! 双通道日志：控制台 + 运行日志库（桌面端「日志」页）。
//!
//! 对照 Node 版 server.mjs 174-240 行的 emit/log/logEvent：
//!   - 控制台保持原格式 `[HH:mm:ss.SSS] TAG text`，时间用 **UTC**
//!     （对齐 Node 的 `new Date().toISOString().slice(11, 23)`，不是本地时间）
//!   - 同时追加到日志库，级别由标签/文案推断（inferLevel）
//!   - `verbose` 级别（debug）只有开了 --verbose 才入库，避免刷屏
//!
//! 为什么用 `eprintln!` 而不是 `println!`：本项目是 GUI 程序，Windows 下
//! 没有控制台时 `println!` 可能触发 panic（release 是 panic=abort，
//! 会直接带走整个桌面应用）。stderr 的写入失败只会被忽略，是安全通道。
//!
//! 全局实例：日志库在启动时初始化一次，之后所有模块共用（Node 版同样是
//! 一个模块级 logStore 常量）。用 `OnceLock` 而不是 `Mutex<Option<...>>`，
//! 读路径无锁；写入的串行化由 LogStore 内部的锁负责。

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use chrono::{TimeZone, Utc};
use serde_json::Value;

use crate::server::db::Db;
use crate::server::logs_store::{category_for_tag, LogEntry, LogStore, OwnedLogEntry};

/// 进程内唯一的日志库实例。启动时由 `init_store` 装入。
static STORE: OnceLock<LogStore> = OnceLock::new();

/// 异步日志批量写通道：请求/后台线程只做非阻塞 `try_send`，
/// 由独立 OS 线程（`logs-db-writer`）合并成单事务批量落库，绝不阻塞 Tokio 线程池。
static LOG_TX: OnceLock<SyncSender<WriterMsg>> = OnceLock::new();
static DROPPED_LOGS: AtomicU64 = AtomicU64::new(0);
static LAST_DROP_WARN_MS: AtomicI64 = AtomicI64::new(0);

const LOG_QUEUE_CAPACITY: usize = 2048;
const LOG_BATCH_SIZE: usize = 64;
const LOG_BATCH_WINDOW: Duration = Duration::from_millis(25);
const LOG_DROP_WARN_INTERVAL_MS: i64 = 30_000;

enum WriterMsg {
    Entry(OwnedLogEntry),
    Flush(SyncSender<()>),
}

/// 是否需要把 debug 级别也上报入库（对应 Node 版 `opts.verbose`）
static VERBOSE: OnceLock<bool> = OnceLock::new();
/// 允许通过环境变量 `AGENT2API_CONSOLE_VERBOSE=1` 单独打开控制台 verbose 输出，
/// 避免高并发生产环境每请求 6-10 行 `eprintln!` 拖垮 stderr 锁与 Docker 日志盘。
static CONSOLE_VERBOSE: OnceLock<bool> = OnceLock::new();

fn console_verbose_enabled() -> bool {
    *CONSOLE_VERBOSE.get_or_init(|| {
        std::env::var("AGENT2API_CONSOLE_VERBOSE")
            .ok()
            .is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
    })
}

/// 日志文件通道：`Some(...)` = 已启用（服务形态），`None` = 不启用（前台形态）。
///
/// ── 为什么需要它 ────────────────────────────────────────────
/// Windows 服务进程**没有控制台**：`eprintln!` 写到的是不存在的 stderr，
/// 内容直接丢弃。服务「起来了但什么都看不见」等于没法排障，所以服务形态
/// 在进 SCM 之前调用 [`init_file_sink`]，把控制台那份再抄一份到文件。
///
/// 用 `OnceLock<Option<Mutex<File>>>` 而不是 `OnceLock<Mutex<File>>`：
/// 打开失败（目录不可写、路径非法）时服务仍要能起来 —— 降级成「只有
/// stderr」，而不是让初始化 panic。
static FILE_SINK: OnceLock<Option<Mutex<File>>> = OnceLock::new();

/// 日志文件大小上限：超过就轮转成 `.1`（只留一代）。
/// 入库那份日志由保留天数管，但文件是另一条通道，需要自己的上限。
const LOG_FILE_MAX_BYTES: u64 = 8 * 1024 * 1024;

/// 打开日志文件通道。默认落 `{config_dir}/logs/server.log`，可用
/// `AGENT2API_LOG_FILE` 覆盖（相对路径按进程 CWD 解析）。
///
/// 重复调用只生效一次（OnceLock 语义）。打开失败不 panic：降级成
/// 「只有 stderr」——而 stderr 在服务形态下是空的，所以失败时会往 stderr
/// 补一行提示（前台调试时看得见）。
///
/// 为什么按**追加**打开：服务重启（SCM 恢复策略 / systemd Restart=）后
/// 上一次的运行记录不能丢 —— 排查「为什么反复重启」时那正是要找的东西。
pub fn init_file_sink() {
    let path = log_file_path();
    let sink = open_log_file(&path).map(Mutex::new);
    if sink.is_none() {
        eprintln!(
            "⚠️  日志文件打不开（{}）：服务形态下将没有运行日志",
            path.display()
        );
    }
    let _ = FILE_SINK.set(sink);
}

/// 初始化日志库。重复调用只生效一次（OnceLock 语义），返回是否本次装入成功。
///
/// 在 `ServerState::bootstrap` 里调用 —— 数据库就绪之后、其余模块之前，
/// 之后其它模块再写日志就能入库。
///
/// ── 参数为什么从 `directory` 改成 `Db` ─────────────────────
/// 日志数据现在在统一库的 `logs` 表里（本切片从 `logs.jsonl` 迁过来），
/// 不再有「日志自己的目录」。与 T2 的 `AccountStore::with_db(db)` 同一形态：
/// 路径由 `Db` 唯一持有，日志库只是它的一个使用者。
/// 接 `Option<Db>` 是因为 `ServerState::bootstrap` 手里就是 `Option<Db>`
/// （库打不开时仍要能启动）：`None` 时日志库照常装起来，但写入静默丢弃、
/// 读取返回空 —— 降级细节见 `LogStore` 各方法的说明。
///
/// 保留天数走**回调**（每次裁剪时动态取 `config::retention_settings()`）：
/// 于是设置页改完天数，下一次写日志 / 显式 prune 就生效，不需要重启进程
/// （与 `RequestStats` 的 `get_retention` 同一模式）。
/// 读的是配置的**内存快照**而不是每次读盘 —— 写日志是相对频繁的路径。
pub fn init_store(db: Option<Db>, verbose: bool) -> bool {
    let _ = VERBOSE.set(verbose);
    if STORE.get().is_some() {
        return false;
    }
    let has_db = db.is_some();
    let store = LogStore::with_db(db, || {
        crate::server::config::retention_settings().log_days
    });
    store.prune();
    if STORE.set(store).is_err() {
        return false;
    }
    if has_db {
        if let Some(store_ref) = STORE.get() {
            start_writer_thread(store_ref);
        }
    }
    true
}

fn start_writer_thread(store: &'static LogStore) {
    let (tx, rx) = mpsc::sync_channel::<WriterMsg>(LOG_QUEUE_CAPACITY);
    let spawned = std::thread::Builder::new()
        .name("logs-db-writer".to_string())
        .spawn(move || run_writer_loop(rx, |batch| {
            store.append_batch(batch);
        }));
    match spawned {
        Ok(_) => {
            let _ = LOG_TX.set(tx);
        }
        Err(error) => {
            console_line("[Logs]", &format!("⚠️ 异步日志写线程启动失败，将仅输出控制台: {error}"));
        }
    }
}

fn run_writer_loop(rx: mpsc::Receiver<WriterMsg>, mut write_batch: impl FnMut(&[OwnedLogEntry])) {
    let mut batch: Vec<OwnedLogEntry> = Vec::with_capacity(LOG_BATCH_SIZE);
    let mut flushes: Vec<SyncSender<()>> = Vec::new();
    while let Ok(msg) = rx.recv() {
        match msg {
            WriterMsg::Entry(entry) => {
                batch.push(entry);
                let deadline = Instant::now() + LOG_BATCH_WINDOW;
                while batch.len() < LOG_BATCH_SIZE {
                    let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                        break;
                    };
                    match rx.recv_timeout(remaining) {
                        Ok(WriterMsg::Entry(next)) => batch.push(next),
                        Ok(WriterMsg::Flush(ack)) => {
                            flushes.push(ack);
                            break;
                        }
                        Err(mpsc::RecvTimeoutError::Timeout) => break,
                        Err(mpsc::RecvTimeoutError::Disconnected) => break,
                    }
                }
            }
            WriterMsg::Flush(ack) => {
                flushes.push(ack);
            }
        }
        if !batch.is_empty() {
            write_batch(&batch);
            batch.clear();
        }
        for ack in flushes.drain(..) {
            let _ = ack.send(());
        }
    }
}

fn enqueue_entry(entry: OwnedLogEntry) {
    let Some(tx) = LOG_TX.get() else {
        return;
    };
    match tx.try_send(WriterMsg::Entry(entry)) {
        Ok(()) => {}
        Err(TrySendError::Full(_)) => {
            let dropped = DROPPED_LOGS.fetch_add(1, Ordering::Relaxed) + 1;
            let now = now_ms();
            let last = LAST_DROP_WARN_MS.load(Ordering::Acquire);
            if (last == 0 || now.saturating_sub(last) >= LOG_DROP_WARN_INTERVAL_MS)
                && LAST_DROP_WARN_MS
                    .compare_exchange(last, now, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
            {
                console_line(
                    "[Logs]",
                    &format!("⚠️ 运行日志异步队列已满，累计丢弃 {dropped} 条待入库日志（控制台输出不受影响）"),
                );
            }
        }
        Err(TrySendError::Disconnected(_)) => {}
    }
}

/// 排空异步日志队列，确保进程优雅退出或检查点前已入队日志落盘。
pub fn flush_store() {
    let Some(tx) = LOG_TX.get() else {
        return;
    };
    let (ack_tx, ack_rx) = mpsc::sync_channel::<()>(1);
    if tx.send(WriterMsg::Flush(ack_tx)).is_ok() {
        let _ = ack_rx.recv_timeout(Duration::from_secs(2));
    }
}

/// 取全局日志库；未初始化时返回 None（此时只有控制台通道）
fn store() -> Option<&'static LogStore> {
    STORE.get()
}

/// 是否开启 verbose（默认关闭，与 Node 版一致）
pub fn is_verbose() -> bool {
    *VERBOSE.get().unwrap_or(&false)
        || crate::server::config::debug_mode_enabled()
}

/// 当前毫秒 Unix 时间戳（对应 Node 版 `Date.now()`）。
/// 日志条目的 `ts` 字段用它；时间戳只用于展示与排序，不能用它做时间基准。
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

/// 本进程的启动时刻（毫秒 Unix 时间戳；首次取用时钉住）。
///
/// 请求日志用它区分「本进程正在跑的请求」与「上一次运行遗留的孤儿行」：
/// 早于本时刻的进行中行不可能再收到收尾通知（见 `request_stats` 的
/// `sweep_stale_running`）。
pub fn process_started_at() -> i64 {
    static STARTED: OnceLock<i64> = OnceLock::new();
    *STARTED.get_or_init(now_ms)
}

/// 控制台时间前缀：`[HH:mm:ss.SSS]`，**UTC**（对齐 Node 的 toISOString）。
fn timestamp_prefix() -> String {
    match Utc.timestamp_millis_opt(now_ms()).single() {
        Some(now) => now.format("[%H:%M:%S%.3f]").to_string(),
        None => "[--:--:--.---]".to_string(),
    }
}

/// 标签 → 分类；未登记的标签落到 server（对应 Node 版 `TAG_CATEGORY[tag] || 'server'`）
fn category_of(tag: &str) -> &'static str {
    category_for_tag(tag).unwrap_or("server")
}

/// 从标签与消息推断级别，照抄 Node 版 inferLevel 的正则语义，但不引入 regex 依赖：
///   - 消息以 ❌ 开头 / 含「失败」/ 标签以 ❌ 开头 → error
///   - 消息或标签以 ⚠️ 开头 → warn
///   - 其余 info
fn infer_level(tag: &str, text: &str) -> &'static str {
    // Node 的 /\b失败\b/ 在中文里等价于「含失败二字」（中文两侧都是非单词字符）
    if text.starts_with('❌') || text.contains("失败") || tag.starts_with('❌') {
        return "error";
    }
    if text.starts_with('⚠') || tag.starts_with('⚠') {
        return "warn";
    }
    "info"
}

/// 日志文件路径：`AGENT2API_LOG_FILE` 优先，默认 `{config_dir}/logs/server.log`
fn log_file_path() -> PathBuf {
    if let Ok(value) = std::env::var("AGENT2API_LOG_FILE") {
        let trimmed = value.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed);
        }
    }
    crate::paths::config_dir().join("logs").join("server.log")
}

/// 日志文件路径的对外只读形态（设置页「版本信息」展示用）。
///
/// 与 [`log_file_path`] 同一份口径：排障时用户要看的就是「日志到底落在哪」，
/// 而那个位置可能被 `AGENT2API_LOG_FILE` 改过 —— 页面显示约定路径会把人
/// 引到一个空文件上。
pub fn log_file_path_public() -> PathBuf {
    log_file_path()
}

/// 打开（并按需轮转）日志文件。
///
/// 轮转用 `.1` 后缀覆盖旧的那一代，不做多代滚动 —— 服务日志的主要用途是
/// 「这次为什么起不来」，一代足够；真要长期留存走数据库里的日志页。
fn open_log_file(path: &Path) -> Option<File> {
    if let Some(dir) = path.parent() {
        if !dir.as_os_str().is_empty() {
            std::fs::create_dir_all(dir).ok()?;
        }
    }
    let too_big = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0) > LOG_FILE_MAX_BYTES;
    if too_big {
        // 改名前先确认目标能被覆盖：Windows 上 rename 到已存在文件会失败
        let rotated = path.with_extension("log.1");
        let _ = std::fs::remove_file(&rotated);
        let _ = std::fs::rename(path, &rotated);
    }
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .ok()
}

/// 往文件写一行。未启用时是空操作；写入失败静默丢弃（不能反过来触发日志，
/// 那条路会回到 `console_line`，形成递归）。
fn write_file_line(line: &str) {
    let Some(Some(sink)) = FILE_SINK.get() else {
        return;
    };
    if let Ok(mut file) = sink.lock() {
        use std::io::Write;
        let _ = writeln!(file, "{line}");
    }
}

/// 只写控制台（不写日志库）。日志库自身出错时用它，
/// 否则「写日志失败」这件事会再触发一次写日志，形成递归。
///
/// 开了文件通道时同时抄一份到文件（服务形态没有控制台）。
pub fn console_line(tag: &str, text: &str) {
    let line = format!("{} {tag} {text}", timestamp_prefix());
    eprintln!("{line}");
    write_file_line(&line);
}

/// 双通道日志（对应 Node 版 log()）。
///
/// 入库前会做与 Node 版相同的处理：把各段参数用空格连接后 trim，
/// 空文案直接跳过（只打控制台）。级别由 infer_level 推断。
pub fn log(tag: &str, text: &str) {
    console_line(tag, text);
    let trimmed = text.trim();
    if trimmed.is_empty() || LOG_TX.get().is_none() {
        return;
    }
    // 与 Node 版一致：message 为「标签 + 文案」，前端列表里能直接看到来源
    enqueue_entry(OwnedLogEntry {
        level: infer_level(tag, trimmed).to_string(),
        category: category_of(tag).to_string(),
        message: format!("{tag} {trimmed}"),
        data: None,
        ts: now_ms(),
    });
}

/// 显式指定级别的日志，其余行为与 `log()` 完全一致。
///
/// 汇总类文案（「成功 X，跳过 Y，失败 Z」）的级别必须由**结果**决定而不是
/// 靠文案推断：失败数为 0 的正常轮次里也有「失败」二字，`infer_level`
/// 会把它误判成 error（导航徽标只统计 error，等于一跑定时任务就亮红标）。
/// 调用方手里就有失败数，按它选 `"info"` / `"error"` 即可。
pub fn log_with_level(tag: &str, text: &str, level: &str) {
    console_line(tag, text);
    if matches!(level, "debug" | "verbose" | "trace") && !is_verbose() {
        return;
    }
    let trimmed = text.trim();
    if trimmed.is_empty() || LOG_TX.get().is_none() {
        return;
    }
    enqueue_entry(OwnedLogEntry {
        level: level.to_string(),
        category: category_of(tag).to_string(),
        message: format!("{tag} {trimmed}"),
        data: None,
        ts: now_ms(),
    });
}

/// 调试日志：仅在开启 `--verbose` 或 `AGENT2API_CONSOLE_VERBOSE=1` 时输出控制台；
/// 仅在开启 `--verbose` 时入库，避免百万级生产流量下的无条件 `eprintln!` 锁争抢与磁盘日志风暴。
pub fn verbose(tag: &str, text: &str) {
    let verbose_on = is_verbose();
    if verbose_on || console_verbose_enabled() {
        console_line(tag, text);
    }
    if !verbose_on {
        return;
    }
    let trimmed = text.trim();
    if trimmed.is_empty() || LOG_TX.get().is_none() {
        return;
    }
    enqueue_entry(OwnedLogEntry {
        level: "debug".to_string(),
        category: category_of(tag).to_string(),
        message: format!("{tag} {trimmed}"),
        data: None,
        ts: now_ms(),
    });
}

/// 结构化事件上报（对应 Node 版 logEvent）。
///
/// 429 自动切换这类需要带字段的事件走这里，桌面端日志页能按 category/data
/// 精确展示与筛选（logs-panel.js 读 `data.from` / `data.to` / `data.resetAtText`）。
///
/// 异步批量入库，绝不阻塞调用线程；返回 `None`（所有调用方均不消费返回值）。
pub fn log_event(
    level: &str,
    category: &str,
    message: &str,
    data: Option<Value>,
) -> Option<LogEntry> {
    if matches!(level, "debug" | "verbose" | "trace") && !is_verbose() {
        return None;
    }
    if message.trim().is_empty() || LOG_TX.get().is_none() {
        return None;
    }
    enqueue_entry(OwnedLogEntry {
        level: level.to_string(),
        category: category.to_string(),
        message: message.to_string(),
        data,
        ts: now_ms(),
    });
    None
}

/// 供路由层读取日志库（查询/统计/清空）。未初始化时返回 None，
/// 路由层据此返回 503「日志模块未启用」，与 Node 版行为一致。
pub fn store_ref() -> Option<&'static LogStore> {
    store()
}

#[cfg(test)]
mod tests {
    use super::infer_level;

    /// 一条**完全成功**的账号导入汇总（`failed == 0`），取自生产库里的真实文案。
    /// 它照样含「失败」二字 —— 因为「失败 {failed} 条」是无条件拼接的。
    const IMPORT_SUMMARY_ALL_OK: &str =
        "📥 账号导入完成: 共 2 条，新增 2 个，更新 0 个，跳过 0 条，失败 0 条\
         （自定义提供商定义：新增 0 家、更新 0 家）";

    /// 这条测试断言的是「文案推断**会**出错」这个事实本身，用来把这个坑钉住。
    ///
    /// 要修的不是 `infer_level` —— 它按关键词判级别是对的，错的是拿它去判
    /// **汇总文案**。汇总类文案的级别必须由调用方按结果给（`log_with_level`），
    /// 见该函数的文档。`core/account_transfer.rs` 的导入汇总曾用 `log()`，
    /// 于是每成功导入一次账号就写一条 error，而面板导航徽标只统计 error
    /// （`ui/app.js` 的 `updateLogsBadge`：只有错误值得主动打断）——
    /// 等于正常操作也亮红标。
    #[test]
    fn infer_level_misreads_successful_import_summary_as_error() {
        assert_eq!(infer_level("[Accounts]", IMPORT_SUMMARY_ALL_OK), "error");
    }

    /// 真失败必须仍是 error —— 改成 `log_with_level` 后由调用方按 `failed` 给级别，
    /// 这两条钉住「按结果给」的两端。
    #[test]
    fn infer_level_keeps_real_failures_as_error() {
        assert_eq!(infer_level("[Accounts]", "❌ 账号导入失败"), "error");
        assert_eq!(
            infer_level("[Checkin]", "定时签到完成: 0/2 个账号成功领取，失败 1 个"),
            "error"
        );
    }

    /// 正常成功文案不得被判成 error，否则等于常挂红标。
    #[test]
    fn infer_level_treats_plain_success_as_info() {
        assert_eq!(infer_level("[Checkin]", "⏰ 定时签到开始（到点触发）"), "info");
        assert_eq!(
            infer_level("[Checkin]", "定时签到完成: 2/2 个账号成功领取"),
            "info"
        );
    }

    #[test]
    fn async_writer_loop_coalesces_entries_and_honors_flush() {
        use std::sync::{mpsc, Arc, Mutex};
        use super::{run_writer_loop, OwnedLogEntry, WriterMsg};

        let (tx, rx) = mpsc::sync_channel::<WriterMsg>(16);
        let batches: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
        let batches_clone = batches.clone();
        let worker = std::thread::spawn(move || {
            run_writer_loop(rx, |batch| {
                batches_clone
                    .lock()
                    .unwrap()
                    .push(batch.iter().map(|e| e.message.clone()).collect());
            });
        });

        for i in 0..5 {
            tx.send(WriterMsg::Entry(OwnedLogEntry {
                level: "info".into(),
                category: "server".into(),
                message: format!("msg-{i}"),
                data: None,
                ts: 1000 + i,
            }))
            .unwrap();
        }
        let (ack_tx, ack_rx) = mpsc::sync_channel::<()>(1);
        tx.send(WriterMsg::Flush(ack_tx)).unwrap();
        ack_rx.recv_timeout(std::time::Duration::from_secs(2)).unwrap();
        drop(tx);
        worker.join().unwrap();

        let recorded = batches.lock().unwrap();
        let flattened: Vec<String> = recorded.iter().flatten().cloned().collect();
        assert_eq!(flattened, vec!["msg-0", "msg-1", "msg-2", "msg-3", "msg-4"]);
    }
}

