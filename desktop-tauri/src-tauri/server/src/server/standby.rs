//! 待机模式（`AGENT2API_STANDBY=1`）：给「同库热备」实例用的只读档。
//!
//! ── 为什么需要这一档 ───────────────────────────────────────────
//! 热备实例与生产实例共享同一个数据库（同一份账号 / 凭证 / 路由状态）。
//! 一个**不接流量**的实例在正常模式下仍会把全部后台活动跑满：定时签到、
//! 凭证自动维护（刷新 token / byPwd 主动重登）、每账号余额查询、模型目录
//! 刷新、云同步、插件宿主及其排程……这些活动有两宗罪：
//!   1. **白烧 CPU**：无流量实例实测仍占约 40% 单核，纯粹是后台循环在转；
//!   2. **与生产抢写**：待机实例的写路径与生产写同一份共享状态，前科明确——
//!      2026-11-16 蓝绿重叠期两个实例竞争消费 refresh token，23 个 codearts
//!      账号真死；旧版实例的配置整份保存（差集删除）会周期性擦掉新版写入的
//!      kv 状态键（`routingProviderCooldowns` 约 8 秒被擦一次）。
//!
//! ── 待机档的语义 ───────────────────────────────────────────────
//! 开启后本进程**只保留 HTTP 服务面与只读状态加载**，全部后台写者与定时器
//! 不启动：
//!   - 定时签到（`auto_checkin`）、成长排程（`growth_scheduler`）不启动；
//!   - 间隔型定时任务（`scheduled_tasks`：凭证自动维护 / 模型目录刷新 /
//!     软件版本检查）不启动；
//!   - 每账号余额查询心跳（`usage_query::spawn_sweeper`）不启动；
//!   - 云同步工作线程（`cloud_sync::auto_sync`）不启动（Db 的 update_hook
//!     仍在，但没有工作线程时 `notify_change` 是无操作）；
//!   - 插件宿主（`plugin_host::spawn_bootstrap`）不启动 —— 插件进程内的
//!     签到 / 刷新 / 主动重登随之全部不存在；
//!   - 请求统计的僵尸行清扫（启动一次 + 300 秒循环）与启动期历史统计整理
//!     （`start_background_maintenance`）不跑；
//!   - 启动期一次性写动作（签到清单补全、账号侧迁移）不跑；
//!   - **配置回写漏斗 `config::save_raw` 直接拒绝**：任何路径（定时任务、
//!     云同步状态记录、面板 API）触发的整份保存 / 差集删除在本进程内
//!     一律不落库，从漏斗处保证「配置保存回写路径不存活」，不依赖各
//!     调用点自觉。
//!
//! ── 接管方式 ───────────────────────────────────────────────────
//! 待机不是运行期可翻转的状态：要接管流量，把容器以**不带**
//! `AGENT2API_STANDBY` 的正常模式重启即可，全部后台活动随正常启动恢复。
//! 本开关只在启动时读一次（`OnceLock` 缓存），运行中改 env 不生效 ——
//! 这是有意的：半路翻转会让「哪些任务已经起、哪些没起」变成不可言说
//! 的中间态，重启是唯一干净的边界。
//!
//! ── 口径 ───────────────────────────────────────────────────────
//! 与本仓既有 env 开关同口径（见 `super::env_flag` 的说明）：只有值
//! 恰为 `"1"` 才算开启，其余（含 `"true"` / `"0"` / 空串 / 未设置）
//! 都按关闭处理 —— 默认关，生产实例不设此变量时行为零变化。

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use tokio::sync::Notify;

/// 开关的环境变量名。
pub const ENV_STANDBY: &str = "AGENT2API_STANDBY";

/// 蓝绿重叠期「延迟启动后台写者」的环境变量名（单位：秒，上限 3600）。
///
/// 与 `AGENT2API_STANDBY=1` 的本质区别：
///   - `AGENT2API_STANDBY=1` 不启动插件宿主、拒绝配置回写，**不能**承接 `/v1/*` 推理流量；
///   - `AGENT2API_BG_DELAY_SECS=240` 让绿容器**立即启动 HTTP 路由与 WASM/脚本插件宿主**
///     （数秒内就能正常服务 `/v1/*` 与 `/v1/models`），同时把所有会主动写共享 SQLite
///     或刷新 OAuth token 的后台循环（定时签到 / 凭证维护 / 余额查询 / 成长排程 / 插件定时任务 /
///     插件目录检查 / 更新策略 / 云同步 / New API 高峰同步 / 历史统计整理 / 僵尸行清扫）
///     统一推迟到延迟期满（或蓝容器确认退出后由 `POST /api/routing/drain` 放行）再启动。
///
/// 只要部署脚本满足 `蓝容器排空上限 + docker stop 超时 < AGENT2API_BG_DELAY_SECS`，
/// 两个容器在蓝绿切换重叠期内就绝不会同时跑后台写者（杜绝 2026-11-16 refresh_token 抢写事故）。
pub const ENV_BG_DELAY_SECS: &str = "AGENT2API_BG_DELAY_SECS";

/// 允许配置的最大后台延迟秒数（1 小时）。
pub const MAX_BG_DELAY_SECS: u64 = 3600;

/// 纯判定（供测试）：只有 `"1"`（容忍首尾空白）开启。
fn parse_standby_flag(value: Option<&str>) -> bool {
    value.is_some_and(|value| value.trim() == "1")
}

/// 纯解析（供测试）：解析非负整数秒数并封顶到 `MAX_BG_DELAY_SECS`；
/// 未设置 / 空串 / 非法字符串统一返回 0（默认立即启动，零行为变化）。
pub(crate) fn parse_bg_delay_secs(value: Option<&str>) -> u64 {
    value
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .map(|secs| secs.min(MAX_BG_DELAY_SECS))
        .unwrap_or(0)
}

/// 本进程是否处于待机模式（进程级缓存，只读一次 env）。
pub fn enabled() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| parse_standby_flag(std::env::var(ENV_STANDBY).ok().as_deref()))
}

/// 本进程配置的后台写者启动延迟秒数（进程级缓存，只读一次 env）。
pub fn bg_delay_secs() -> u64 {
    static SECS: OnceLock<u64> = OnceLock::new();
    *SECS.get_or_init(|| parse_bg_delay_secs(std::env::var(ENV_BG_DELAY_SECS).ok().as_deref()))
}

/// 可独立单测的蓝绿后台门控与排空状态机。
pub(crate) struct BgGate {
    delay: Duration,
    started_at: Instant,
    released: AtomicBool,
    draining: AtomicBool,
    notify: Notify,
}

impl BgGate {
    pub(crate) fn new(delay: Duration) -> Self {
        Self {
            delay,
            started_at: Instant::now(),
            released: AtomicBool::new(delay.is_zero()),
            draining: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    pub(crate) fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire)
    }

    pub(crate) fn set_draining(&self, on: bool) -> bool {
        let prev = self.draining.swap(on, Ordering::AcqRel);
        self.notify.notify_waiters();
        prev
    }

    pub(crate) fn release_bg_delay(&self) -> bool {
        let prev = self.released.swap(true, Ordering::AcqRel);
        self.notify.notify_waiters();
        !prev
    }

    pub(crate) fn bg_delay_remaining(&self) -> Duration {
        if self.delay.is_zero() || self.released.load(Ordering::Acquire) {
            return Duration::ZERO;
        }
        let deadline = self.started_at + self.delay;
        deadline.saturating_duration_since(Instant::now())
    }

    pub(crate) fn bg_delay_active(&self) -> bool {
        !self.bg_delay_remaining().is_zero()
    }

    /// 等待后台延迟期满或被显式放行。
    /// 返回 `true` 表示可以启动后台写者；返回 `false` 表示实例已进入排空/停机，应直接放弃启动。
    pub(crate) async fn wait_bg_ready(&self) -> bool {
        loop {
            if self.is_draining() {
                return false;
            }
            let remaining = self.bg_delay_remaining();
            if remaining.is_zero() {
                return true;
            }
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_draining() {
                return false;
            }
            if self.bg_delay_remaining().is_zero() {
                return true;
            }
            tokio::select! {
                _ = notified => {},
                _ = tokio::time::sleep(remaining) => {},
            }
        }
    }
}

fn gate() -> &'static BgGate {
    static GATE: OnceLock<BgGate> = OnceLock::new();
    GATE.get_or_init(|| BgGate::new(Duration::from_secs(bg_delay_secs())))
}

/// 在 `ServerState::bootstrap` 锚定延迟起算时刻，确保各后台模块共享同一截止点。
pub fn init_bg_gate() {
    let _ = gate();
}

/// 当前是否仍处于后台写者启动延迟窗口内。
pub fn bg_delay_active() -> bool {
    gate().bg_delay_active()
}

/// 剩余后台启动延迟秒数（向上取整，0 表示已就绪）。
pub fn bg_delay_remaining_secs() -> u64 {
    let rem = gate().bg_delay_remaining();
    if rem.is_zero() {
        0
    } else {
        rem.as_secs() + u64::from(rem.subsec_nanos() > 0)
    }
}

/// 当前实例是否处于蓝绿排空模式（停止新启后台写者，在途 `/v1/*` 流量继续自然完成）。
pub fn is_draining() -> bool {
    gate().is_draining()
}

/// 切换蓝绿排空状态（返回旧值）。
pub fn set_draining(on: bool) -> bool {
    gate().set_draining(on)
}

/// 提前结束后台写者启动延迟（仅在确认旧槽容器已完全退出后由部署脚本触发）。
pub fn release_bg_delay() -> bool {
    gate().release_bg_delay()
}

/// 异步等待本进程后台写者延迟窗口结束（若进入排空/停机则返回 `false`）。
pub async fn wait_bg_ready() -> bool {
    gate().wait_bg_ready().await
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use super::{
        parse_bg_delay_secs, parse_standby_flag, BgGate, ENV_BG_DELAY_SECS, ENV_STANDBY,
        MAX_BG_DELAY_SECS,
    };

    #[test]
    fn standby_env_name_is_stable() {
        assert_eq!(ENV_STANDBY, "AGENT2API_STANDBY");
        assert_eq!(ENV_BG_DELAY_SECS, "AGENT2API_BG_DELAY_SECS");
    }

    #[test]
    fn only_literal_1_enables_standby() {
        assert!(parse_standby_flag(Some("1")));
        assert!(parse_standby_flag(Some(" 1 ")));
        assert!(!parse_standby_flag(Some("0")));
        assert!(!parse_standby_flag(Some("true")));
        assert!(!parse_standby_flag(Some("")));
        assert!(!parse_standby_flag(None));
    }

    #[test]
    fn bg_delay_secs_parses_and_clamps_safely() {
        assert_eq!(parse_bg_delay_secs(None), 0);
        assert_eq!(parse_bg_delay_secs(Some("")), 0);
        assert_eq!(parse_bg_delay_secs(Some("0")), 0);
        assert_eq!(parse_bg_delay_secs(Some("-5")), 0);
        assert_eq!(parse_bg_delay_secs(Some("abc")), 0);
        assert_eq!(parse_bg_delay_secs(Some(" 240 ")), 240);
        assert_eq!(parse_bg_delay_secs(Some("999999")), MAX_BG_DELAY_SECS);
    }

    #[tokio::test]
    async fn bg_gate_zero_delay_returns_ready_unless_draining() {
        let gate = BgGate::new(Duration::ZERO);
        assert!(!gate.bg_delay_active());
        assert!(gate.wait_bg_ready().await);
        gate.set_draining(true);
        assert!(!gate.wait_bg_ready().await);
    }

    #[tokio::test]
    async fn bg_gate_release_wakes_waiter_immediately() {
        let gate = Arc::new(BgGate::new(Duration::from_secs(60)));
        assert!(gate.bg_delay_active());
        let g = gate.clone();
        let started = Instant::now();
        let handle = tokio::spawn(async move { g.wait_bg_ready().await });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(gate.release_bg_delay());
        assert!(!gate.release_bg_delay());
        assert!(handle.await.unwrap());
        assert!(started.elapsed() < Duration::from_secs(2));
        assert!(!gate.bg_delay_active());
    }

    #[tokio::test]
    async fn bg_gate_draining_aborts_deferred_waiter() {
        let gate = Arc::new(BgGate::new(Duration::from_secs(60)));
        let g = gate.clone();
        let started = Instant::now();
        let handle = tokio::spawn(async move { g.wait_bg_ready().await });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!gate.set_draining(true));
        assert!(!handle.await.unwrap());
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[tokio::test]
    async fn bg_gate_natural_expiry_returns_ready() {
        let gate = BgGate::new(Duration::from_millis(40));
        let started = Instant::now();
        assert!(gate.wait_bg_ready().await);
        assert!(started.elapsed() >= Duration::from_millis(35));
        assert!(!gate.bg_delay_active());
    }
}
