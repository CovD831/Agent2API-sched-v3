//! 同步取得全部端口后才启动监听；来源地址与原路由保持不变。
//! 正常serve返回才确认在途连接退出，异常析构不能冒充HTTP排空。

use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::{serve::ListenerExt, Router};

use crate::port_conflict::{ConflictKind, PortConflict};

use super::shutdown::{Role, Shared, TaskGuard};
use super::{http, logging, ServerState};

/// accept 因资源不足失败后，等多久再试一次。
const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);
/// 资源不足的日志最多多久一行：未认证连接就能把它触发出来，不限频等于开了个刷日志的口子。
const SHORTAGE_LOG_INTERVAL: Duration = Duration::from_secs(10);

pub(super) struct Bound {
    pub(super) role: Role,
    socket: TcpListener,
    router: Router,
}

pub(super) fn bind(state: &ServerState) -> Result<Vec<Bound>, PortConflict> {
    let panel_port = state.panel_port.filter(|port| *port != state.port);
    let main_router = if panel_port.is_some() {
        http::gateway_router(state.clone())
    } else {
        http::router(state.clone())
    };
    let panel_router = panel_port.map(|port| (port, http::panel_router(state.clone())));
    let main = bind_socket(SocketAddr::new(state.host, state.port))?;
    let mut listeners = vec![Bound {
        role: Role::Main,
        socket: main,
        router: main_router,
    }];
    if let Some((port, router)) = panel_router {
        // 第二端口失败时main随本地变量释放，尚未spawn任何serve或关闭任务。
        let socket = bind_socket(SocketAddr::new(state.host, port))?;
        listeners.push(Bound {
            role: Role::Panel,
            socket,
            router,
        });
    }
    Ok(listeners)
}

fn bind_socket(addr: SocketAddr) -> Result<TcpListener, PortConflict> {
    let socket = TcpListener::bind(addr)
        .map_err(|error| PortConflict::from_bind_error(addr.port(), &error, None))?;
    socket.set_nonblocking(true).map_err(|error| {
        PortConflict::new(
            ConflictKind::Other,
            addr.port(),
            None,
            &format!("设置监听为非阻塞失败: {error}"),
        )
    })?;
    Ok(socket)
}

/// accept 失败后的处置。
#[derive(Debug)]
enum AcceptFailure {
    /// 单条连接的抖动：让出一次调度后立刻重试。
    Retry,
    /// 进程资源暂时不够（fd、缓冲区、内存）：等一段时间再试，不算监听失败。
    Backoff(Duration),
    /// 监听本身已经不可用：登记错误并请求关停。
    Fatal,
}

fn is_resource_shortage(error: &std::io::Error) -> bool {
    if error.kind() == std::io::ErrorKind::OutOfMemory {
        return true;
    }
    #[cfg(unix)]
    {
        matches!(error.raw_os_error(), Some(libc::EMFILE | libc::ENFILE | libc::ENOBUFS))
    }
    #[cfg(windows)]
    {
        matches!(error.raw_os_error(), Some(10024 | 10055))
    }
    #[cfg(not(any(unix, windows)))]
    {
        false
    }
}

fn accept_failure(error: &std::io::Error) -> AcceptFailure {
    if matches!(error.kind(), std::io::ErrorKind::ConnectionRefused
        | std::io::ErrorKind::ConnectionAborted | std::io::ErrorKind::ConnectionReset
        | std::io::ErrorKind::Interrupted)
    {
        AcceptFailure::Retry
    } else if is_resource_shortage(error) {
        AcceptFailure::Backoff(ACCEPT_BACKOFF)
    } else {
        AcceptFailure::Fatal
    }
}

#[derive(Default)]
struct AcceptRecovery {
    logged_at: Option<Instant>,
}

impl AcceptRecovery {
    async fn absorb(&mut self, shared: &Shared, role: Role, error: &std::io::Error) -> bool {
        match accept_failure(error) {
            AcceptFailure::Retry => {
                tokio::task::yield_now().await;
            }
            AcceptFailure::Backoff(delay) => {
                if self.claim_shortage_log(Instant::now()) {
                    logging::log(
                        "[Server]",
                        &format!(
                            "⚠️  {}暂时无法接收新连接（{error}）：进程可用的 fd、缓冲区或内存不足，{} 毫秒后重试直到恢复；已建立的连接不受这段等待影响",
                            role.label(),
                            ACCEPT_BACKOFF.as_millis()
                        ),
                    );
                }
                tokio::select! {
                    biased;
                    _ = shared.requested() => return false,
                    _ = tokio::time::sleep(delay) => {}
                }
            }
            AcceptFailure::Fatal => {
                shared.listener_failed(role, format!("{}接收连接失败: {error}", role.label()));
                return false;
            }
        }
        true
    }

    fn claim_shortage_log(&mut self, now: Instant) -> bool {
        let due = self
            .logged_at
            .is_none_or(|at| now.duration_since(at) >= SHORTAGE_LOG_INTERVAL);
        if due {
            self.logged_at = Some(now);
        }
        due
    }
}

struct ObservedListener {
    socket: tokio::net::TcpListener,
    shared: Arc<Shared>,
    role: Role,
    recovery: AcceptRecovery,
}

impl axum::serve::Listener for ObservedListener {
    type Io = tokio::net::TcpStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            tokio::select! {
                biased;
                _ = self.shared.requested() => {
                    // Listener契约没有EOF；外层graceful信号会停止accept并等待已登记连接。
                    return std::future::pending().await;
                }
                result = self.socket.accept() => match result {
                    Ok((socket, address)) => {
                        if self.shared.stopping() {
                            drop(socket);
                            return std::future::pending().await;
                        }
                        let _ = socket.set_nodelay(true);
                        return (socket, address);
                    }
                    Err(error) => {
                        if !self.recovery.absorb(&self.shared, self.role, &error).await {
                            return std::future::pending().await;
                        }
                    }
                }
            }
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        self.socket.local_addr()
    }
}

pub(super) async fn serve(bound: Bound, shared: Arc<Shared>, guard: TaskGuard) {
    let Bound {
        role,
        socket,
        router,
    } = bound;
    if shared.stopping() {
        drop(socket);
        drop(router);
        // 从未交给HTTP框架，因此确定没有由本监听产生的在途请求。
        guard.complete(Ok(()), true);
        return;
    }
    let socket = match tokio::net::TcpListener::from_std(socket) {
        Ok(socket) => socket,
        Err(error) => {
            guard.complete(
                Err(format!("{}异步监听创建失败: {error}", role.label())),
                true,
            );
            return;
        }
    };
    if shared.stopping() {
        drop(socket);
        drop(router);
        guard.complete(Ok(()), true);
        return;
    }
    let stop = shared.clone();
    let socket = ObservedListener {
        socket,
        shared: shared.clone(),
        role,
        recovery: AcceptRecovery::default(),
    }
    // Axum为TapIo保留Addr的ConnectInfo实现；依旧向原handler提供SocketAddr。
    .tap_io(|_: &mut tokio::net::TcpStream| {});
    let result = axum::serve(
        socket,
        router.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        stop.requested().await;
    })
    .await;
    let confirmed = result.is_ok();
    let result = result.map_err(|error| format!("{}服务异常退出: {error}", role.label()));
    // axum 0.8.9正常返回前关闭accept并等连接任务退出；panic/drop由外层guard记未知。
    guard.complete(result, confirmed);
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;

    fn emfile_error() -> std::io::Error {
        #[cfg(unix)]
        let errno = libc::EMFILE;
        #[cfg(windows)]
        let errno = 10024;
        std::io::Error::from_raw_os_error(errno)
    }

    fn resource_shortage_errors() -> Vec<std::io::Error> {
        let mut errors = vec![
            emfile_error(),
            std::io::Error::from(std::io::ErrorKind::OutOfMemory),
        ];
        #[cfg(unix)]
        errors.extend(
            [libc::ENFILE, libc::ENOBUFS]
                .into_iter()
                .map(std::io::Error::from_raw_os_error),
        );
        #[cfg(windows)]
        errors.extend([10055i32].into_iter().map(std::io::Error::from_raw_os_error));
        errors
    }

    fn broken_listener_error() -> std::io::Error {
        #[cfg(unix)]
        let errno = libc::ENOTSOCK;
        #[cfg(windows)]
        let errno = 10038;
        std::io::Error::from_raw_os_error(errno)
    }

    #[test]
    fn resource_shortage_accept_error_retries_instead_of_shutdown() {
        for error in resource_shortage_errors() {
            let AcceptFailure::Backoff(delay) = accept_failure(&error) else {
                panic!("{error} 是进程资源暂时不足，应当等一等再试，不该让监听失败");
            };
            assert!(
                (Duration::from_millis(20)..=Duration::from_secs(1)).contains(&delay),
                "{error} 的等待时长 {delay:?} 过长或过短"
            );
        }
    }

    #[test]
    fn connection_jitter_accept_error_retries_without_shutdown() {
        for kind in [
            std::io::ErrorKind::ConnectionRefused,
            std::io::ErrorKind::ConnectionAborted,
            std::io::ErrorKind::ConnectionReset,
            std::io::ErrorKind::Interrupted,
        ] {
            let error = std::io::Error::from(kind);
            assert!(matches!(accept_failure(&error), AcceptFailure::Retry), "{kind:?}");
        }
    }

    #[test]
    fn broken_listener_accept_error_still_requests_shutdown() {
        for error in [broken_listener_error(), std::io::Error::other("监听已关闭")] {
            assert!(matches!(accept_failure(&error), AcceptFailure::Fatal), "{error}");
        }
    }

    #[tokio::test]
    async fn resource_shortage_accept_error_leaves_shutdown_unrequested() {
        let shared = Shared::isolated();
        let mut recovery = AcceptRecovery::default();
        assert!(recovery.absorb(&shared, Role::Main, &emfile_error()).await);
        assert!(!shared.stopping());
    }

    #[tokio::test]
    async fn broken_listener_accept_error_requests_shutdown() {
        let shared = Shared::isolated();
        let mut recovery = AcceptRecovery::default();
        assert!(!recovery.absorb(&shared, Role::Main, &broken_listener_error()).await);
        assert!(shared.stopping());
    }

    #[tokio::test]
    async fn backoff_for_resource_shortage_does_not_delay_shutdown() {
        let shared = Shared::isolated();
        let error = emfile_error();
        let mut recovery = AcceptRecovery::default();
        let wait = recovery.absorb(&shared, Role::Main, &error);
        tokio::pin!(wait);
        assert_eq!(wait.as_mut().now_or_never(), None);
        assert!(!shared.stopping());
        shared.request_shutdown();
        assert_eq!(wait.as_mut().now_or_never(), Some(false));
    }

    #[test]
    fn shortage_log_is_claimed_at_intervals() {
        let start = Instant::now();
        let mut recovery = AcceptRecovery::default();
        assert!(recovery.claim_shortage_log(start));
        assert!(!recovery.claim_shortage_log(start + Duration::from_millis(100)));
        assert!(!recovery.claim_shortage_log(start + SHORTAGE_LOG_INTERVAL - Duration::from_millis(1)));
        assert!(recovery.claim_shortage_log(start + SHORTAGE_LOG_INTERVAL));
        assert!(!recovery.claim_shortage_log(start + SHORTAGE_LOG_INTERVAL + Duration::from_millis(100)));
    }
}
