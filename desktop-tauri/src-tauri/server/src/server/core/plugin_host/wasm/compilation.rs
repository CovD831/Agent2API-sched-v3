use std::io::Read;
use std::path::PathBuf;
use std::sync::{atomic::{AtomicU8, Ordering}, OnceLock};

use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use wasmtime::{Cache, CacheConfig, Config, Engine, InstanceAllocationStrategy, Module, PoolingAllocationConfig};

mod private;

static ALLOCATION: AtomicU8 = AtomicU8::new(0);
pub(super) const MAX_WASM_STACK_BYTES: usize = 512 * 1024;
const MAX_WASM_MEMORY_BYTES: usize = super::manifest::MAX_MEMORY_MIB * 1024 * 1024;
const ENV_WASM_POOL_SLOTS: &str = "AGENT2API_WASM_POOL_SLOTS";
const ENV_WASM_KEEP_RESIDENT_KIB: &str = "AGENT2API_WASM_KEEP_RESIDENT_KIB";
const ENV_WASM_WARM_SLOTS: &str = "AGENT2API_WASM_WARM_SLOTS";
const ENV_WASM_DECOMMIT_BATCH: &str = "AGENT2API_WASM_DECOMMIT_BATCH";
const MIN_WASM_POOL_SLOTS: usize = 64;
const MIN_DEFAULT_WASM_POOL_SLOTS: usize = 256;
const POOL_SLOT_HEADROOM: usize = 64;
const DEFAULT_LINEAR_KEEP_RESIDENT_KIB: usize = 2048;
const MAX_LINEAR_KEEP_RESIDENT_KIB: usize = 16 * 1024;
const DEFAULT_TABLE_KEEP_RESIDENT_BYTES: usize = 64 * 1024;
const DEFAULT_ASYNC_STACK_KEEP_RESIDENT_BYTES: usize = 64 * 1024;
const DEFAULT_WARM_SLOTS: usize = 64;
const DEFAULT_DECOMMIT_BATCH: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WasmPoolTuning {
    linear_keep_resident_bytes: usize,
    table_keep_resident_bytes: usize,
    async_stack_keep_resident_bytes: usize,
    max_unused_warm_slots: u32,
    decommit_batch_size: usize,
}

fn parse_env_usize(raw: Option<&str>) -> Option<usize> {
    raw.map(str::trim)
        .filter(|text| !text.is_empty())
        .and_then(|text| text.parse::<usize>().ok())
}

fn resolve_wasm_pool_tuning(
    slot_count: u32,
    keep_resident_kib: Option<&str>,
    warm_slots: Option<&str>,
    decommit_batch: Option<&str>,
) -> WasmPoolTuning {
    let keep_kib = parse_env_usize(keep_resident_kib)
        .unwrap_or(DEFAULT_LINEAR_KEEP_RESIDENT_KIB)
        .min(MAX_LINEAR_KEEP_RESIDENT_KIB);
    let keep_bytes = keep_kib.saturating_mul(1024).min(MAX_WASM_MEMORY_BYTES);
    let warm = parse_env_usize(warm_slots)
        .unwrap_or(DEFAULT_WARM_SLOTS)
        .clamp(1, slot_count.max(1) as usize) as u32;
    let batch = parse_env_usize(decommit_batch)
        .unwrap_or(DEFAULT_DECOMMIT_BATCH)
        .clamp(1, 128);
    WasmPoolTuning {
        linear_keep_resident_bytes: keep_bytes,
        table_keep_resident_bytes: if keep_bytes == 0 { 0 } else { DEFAULT_TABLE_KEEP_RESIDENT_BYTES },
        async_stack_keep_resident_bytes: if keep_bytes == 0 { 0 } else { DEFAULT_ASYNC_STACK_KEEP_RESIDENT_BYTES },
        max_unused_warm_slots: warm,
        decommit_batch_size: batch,
    }
}

fn wasm_pool_tuning(slot_count: u32) -> WasmPoolTuning {
    let keep = std::env::var(ENV_WASM_KEEP_RESIDENT_KIB).ok();
    let warm = std::env::var(ENV_WASM_WARM_SLOTS).ok();
    let batch = std::env::var(ENV_WASM_DECOMMIT_BATCH).ok();
    resolve_wasm_pool_tuning(slot_count, keep.as_deref(), warm.as_deref(), batch.as_deref())
}

fn resolve_wasm_pool_slots(
    env_override: Option<&str>,
    settings: &crate::server::config::runtime_capacity::CapacitySettings,
) -> u32 {
    let max_slots = crate::server::config::runtime_capacity::POOL_EXECUTIONS;
    if let Some(parsed) = env_override
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .and_then(|text| text.parse::<usize>().ok())
    {
        return parsed.clamp(MIN_WASM_POOL_SLOTS, max_slots) as u32;
    }
    let configured = settings
        .max_conversations
        .saturating_add(settings.max_interactive)
        .saturating_add(settings.max_background)
        .saturating_add(settings.max_images)
        .saturating_add(POOL_SLOT_HEADROOM);
    configured.clamp(MIN_DEFAULT_WASM_POOL_SLOTS, max_slots) as u32
}

fn wasm_pool_slots() -> u32 {
    let env_override = std::env::var(ENV_WASM_POOL_SLOTS).ok();
    let capacity = crate::server::config::runtime_capacity::current();
    resolve_wasm_pool_slots(env_override.as_deref(), &capacity.settings)
}

pub(super) fn allocation() -> &'static str {
    match ALLOCATION.load(Ordering::Acquire) {
        1 => "pooling",
        2 => "on_demand",
        _ => "not_initialized",
    }
}

fn engine() -> Result<Engine, String> {
    static ENGINE: OnceLock<Result<Engine, String>> = OnceLock::new();
    ENGINE.get_or_init(|| {
        let mut config = Config::new();
        config.async_support(true).consume_fuel(true).max_wasm_stack(MAX_WASM_STACK_BYTES).async_stack_zeroing(true)
            .memory_reservation(MAX_WASM_MEMORY_BYTES as u64).memory_guard_size(64 * 1024);
        let mut fallback = config.clone();
        let pooling = cfg!(all(target_pointer_width = "64", target_os = "linux"));
        // Windows 表池会提前提交全部表空间；仅 Linux 使用底层池。
        // 保留受控常驻工作集（默认 2 MiB 线性内存 + 64 KiB 表/异步栈 + 64 温槽 + batch=16）
        // 以避免高频并发下每次请求都触发 madvise(MADV_DONTNEED) 与数万次/秒缺页零填充；
        // 超出常驻上限的大体量临时页仍会在回收时立即归还内核，且桌面端可通过
        // AGENT2API_WASM_KEEP_RESIDENT_KIB=0 切回零常驻。
        if pooling {
            let count = wasm_pool_slots();
            let tuning = wasm_pool_tuning(count);
            let mut pool = PoolingAllocationConfig::default();
            pool.total_core_instances(count).total_memories(count).total_tables(count * 2).total_stacks(count)
                .max_memory_size(MAX_WASM_MEMORY_BYTES).max_tables_per_module(2).table_elements(100_000)
                .max_unused_warm_slots(tuning.max_unused_warm_slots)
                .linear_memory_keep_resident(tuning.linear_keep_resident_bytes)
                .table_keep_resident(tuning.table_keep_resident_bytes)
                .async_stack_keep_resident(tuning.async_stack_keep_resident_bytes)
                .decommit_batch_size(tuning.decommit_batch_size);
            config.memory_reservation(MAX_WASM_MEMORY_BYTES as u64).memory_guard_size(64 * 1024)
                .allocation_strategy(InstanceAllocationStrategy::Pooling(pool));
        }
        let directory = crate::server::config::config_dir().join("wasm-cache");
        let cache = private::directory(&directory).and_then(|()| {
            let mut cache = CacheConfig::new();
            cache.with_directory(directory).with_files_total_size_soft_limit(512 * 1024 * 1024);
            Cache::new(cache).map_err(|error| error.to_string())
        });
        match cache {
            Ok(cache) => { fallback.cache(Some(cache.clone())); config.cache(Some(cache)); }
            Err(error) => crate::server::logging::log("[Plugin]", &format!("Wasm 编译缓存不可用，本次重新编译：{error}")),
        }
        match Engine::new(&config) {
            Ok(engine) => {
                ALLOCATION.store(if pooling { 1 } else { 2 }, Ordering::Release);
                Ok(engine)
            }
            Err(error) if pooling => {
                crate::server::logging::log("[Plugin]", &format!("Wasm 资源池初始化失败，改为独立按需分配：{error}"));
                Engine::new(&fallback).map(|engine| {
                    ALLOCATION.store(2, Ordering::Release);
                    engine
                }).map_err(|error| format!("Wasm 运行环境初始化失败：{error}"))
            }
            Err(error) => Err(format!("Wasm 运行环境初始化失败：{error}")),
        }
    }).clone()
}

fn slots() -> &'static Semaphore {
    static SLOTS: OnceLock<Semaphore> = OnceLock::new();
    SLOTS.get_or_init(|| {
        let cores = std::thread::available_parallelism().map(usize::from).unwrap_or(2);
        Semaphore::new(cores.saturating_sub(1).clamp(1, 4))
    })
}

pub(super) async fn load(path: PathBuf, cancel: &CancellationToken) -> Result<(Module, String), String> {
    let permit = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err("Wasm 插件已关闭".into()),
        permit = slots().acquire() => permit.map_err(|_| "Wasm 编译队列已关闭")?,
    };
    let cancel = cancel.clone();
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        if cancel.is_cancelled() { return Err("Wasm 插件已关闭".into()); }
        let file = std::fs::File::open(&path).map_err(|_| "Wasm 文件不可读".to_string())?;
        let metadata = file.metadata().map_err(|_| "Wasm 文件不可读".to_string())?;
        const MAX_MODULE_BYTES: u64 = 16 * 1024 * 1024;
        if !metadata.is_file() { return Err("Wasm 入口必须是普通文件".into()); }
        if metadata.len() > MAX_MODULE_BYTES { return Err("Wasm 文件超过 16 MiB 上限".into()); }
        let mut bytes = Vec::with_capacity(metadata.len() as usize);
        file.take(MAX_MODULE_BYTES + 1).read_to_end(&mut bytes).map_err(|_| "Wasm 文件不可读".to_string())?;
        if bytes.len() as u64 > MAX_MODULE_BYTES { return Err("Wasm 文件超过 16 MiB 上限".into()); }
        if !bytes.starts_with(b"\0asm\x01\0\0\0") { return Err("插件入口不是 Wasm 模块".into()); }
        // 摘要与缓存键均来自本次读取的原始模块；缓存不保存实例、账号或宿主权限。
        let digest = format!("{:x}", Sha256::digest(&bytes));
        let engine = engine()?;
        if cancel.is_cancelled() { return Err("Wasm 插件已关闭".into()); }
        let module = Module::new(&engine, &bytes).map_err(|error| format!("Wasm 模块校验失败：{error}"))?;
        if cancel.is_cancelled() { return Err("Wasm 插件已关闭".into()); }
        Ok((module, digest))
    }).await.map_err(|_| "Wasm 编译任务中断".to_string())?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::config::runtime_capacity::{CapacitySettings, POOL_EXECUTIONS};

    #[test]
    fn wasm_pool_slots_tracks_capacity_settings_and_respects_env_override() {
        let default_settings = CapacitySettings::default();
        assert_eq!(
            resolve_wasm_pool_slots(None, &default_settings),
            (default_settings.max_conversations
                + default_settings.max_interactive
                + default_settings.max_background
                + default_settings.max_images
                + POOL_SLOT_HEADROOM) as u32
        );
        // 默认配置应明显小于上限 4736，减少无效 VMA/PTE 占用。
        assert!(resolve_wasm_pool_slots(None, &default_settings) < POOL_EXECUTIONS as u32);
        // 非法或空环境变量回退到容量配置推导。
        assert_eq!(
            resolve_wasm_pool_slots(Some("  "), &default_settings),
            resolve_wasm_pool_slots(None, &default_settings)
        );
        assert_eq!(
            resolve_wasm_pool_slots(Some("not-a-number"), &default_settings),
            resolve_wasm_pool_slots(None, &default_settings)
        );
        // 显式覆盖受上下限约束。
        assert_eq!(resolve_wasm_pool_slots(Some("512"), &default_settings), 512);
        assert_eq!(resolve_wasm_pool_slots(Some("8"), &default_settings), MIN_WASM_POOL_SLOTS as u32);
        assert_eq!(
            resolve_wasm_pool_slots(Some("999999"), &default_settings),
            POOL_EXECUTIONS as u32
        );
    }

    #[test]
    fn wasm_pool_tuning_defaults_keep_hot_working_set_and_respect_zero_override() {
        let default_tuning = resolve_wasm_pool_tuning(256, None, None, None);
        assert_eq!(default_tuning.linear_keep_resident_bytes, 2 * 1024 * 1024);
        assert_eq!(default_tuning.table_keep_resident_bytes, 64 * 1024);
        assert_eq!(default_tuning.async_stack_keep_resident_bytes, 64 * 1024);
        assert_eq!(default_tuning.max_unused_warm_slots, 64);
        assert_eq!(default_tuning.decommit_batch_size, 16);

        let zero_tuning = resolve_wasm_pool_tuning(256, Some("0"), Some("8"), Some("1"));
        assert_eq!(zero_tuning.linear_keep_resident_bytes, 0);
        assert_eq!(zero_tuning.table_keep_resident_bytes, 0);
        assert_eq!(zero_tuning.async_stack_keep_resident_bytes, 0);
        assert_eq!(zero_tuning.max_unused_warm_slots, 8);
        assert_eq!(zero_tuning.decommit_batch_size, 1);

        let clamped = resolve_wasm_pool_tuning(32, Some("999999"), Some("500"), Some("999"));
        assert_eq!(clamped.linear_keep_resident_bytes, MAX_LINEAR_KEEP_RESIDENT_KIB * 1024);
        assert_eq!(clamped.max_unused_warm_slots, 32);
        assert_eq!(clamped.decommit_batch_size, 128);
    }
}
