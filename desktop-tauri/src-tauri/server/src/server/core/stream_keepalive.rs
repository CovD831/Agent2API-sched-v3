//! 下游流式连接心跳保活：长时间没有数据时补一帧 SSE 注释行 `: keepalive\n\n`。
//!
//! SSE 注释行不是 `data:` 事件 —— 不会进入任何客户端的业务事件回调，只让链路上
//! 持续有字节流动，避免 Cloudflare / Nginx 一类反代在长思考静默期掐断空闲连接。
//!
//! 间隔与开关在每次构造时读一次配置：改设置后对**下一条**流生效，不需要重启。

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures::Stream;

const SSE_KEEPALIVE: &[u8] = b": keepalive\n\n";

/// 给**帧边界对齐**的 SSE 字节流套一层「静默超时补心跳」。
///
/// 调用方必须保证 `inner` 每次 `poll_next` 产出完整 SSE 帧（以 `\n\n` 结束）；
/// 不要直接包裹未按行切分的原始 TCP 字节块，以免 `: keepalive\n\n` 插进半截 `data:` 行里。
pub struct KeepaliveStream<S> {
    inner: S,
    interval: Option<Duration>,
    /// 延迟到首次进入 `Pending` 时在 Tokio reactor 内武装：
    /// 1) 避免在无运行时上下文中构造时 panic；
    /// 2) 禁用或即时结束的流零定时器分配。
    sleep: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl<S> KeepaliveStream<S> {
    pub fn new(inner: S) -> Self {
        Self::with_interval(inner, crate::server::config::stream_keepalive_interval())
    }

    fn with_interval(inner: S, interval: Option<Duration>) -> Self {
        Self {
            inner,
            interval,
            sleep: None,
        }
    }
}

impl<S> Stream for KeepaliveStream<S>
where
    S: Stream<Item = Result<Bytes, std::io::Error>> + Unpin,
{
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.inner).poll_next(cx) {
            Poll::Ready(item) => {
                if let (Some(interval), Some(sleep)) = (self.interval, self.sleep.as_mut()) {
                    sleep
                        .as_mut()
                        .reset(tokio::time::Instant::now() + interval);
                }
                Poll::Ready(item)
            }
            Poll::Pending => {
                let Some(interval) = self.interval else {
                    return Poll::Pending;
                };
                let sleep = self
                    .sleep
                    .get_or_insert_with(|| Box::pin(tokio::time::sleep(interval)));
                if sleep.as_mut().poll(cx).is_ready() {
                    sleep
                        .as_mut()
                        .reset(tokio::time::Instant::now() + interval);
                    Poll::Ready(Some(Ok(Bytes::from_static(SSE_KEEPALIVE))))
                } else {
                    Poll::Pending
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use std::time::Duration;

    #[test]
    fn constructs_safely_outside_tokio_runtime() {
        let _stream = KeepaliveStream::with_interval(
            futures::stream::empty::<Result<Bytes, std::io::Error>>(),
            Some(Duration::from_secs(15)),
        );
    }

    #[tokio::test]
    async fn emits_keepalive_when_inner_is_pending() {
        let mut stream = KeepaliveStream::with_interval(
            futures::stream::pending::<Result<Bytes, std::io::Error>>(),
            Some(Duration::from_millis(10)),
        );
        let item = tokio::time::timeout(Duration::from_secs(1), stream.next())
            .await
            .expect("心跳应在超时前产出")
            .expect("流不应结束")
            .expect("心跳帧不应报错");
        assert_eq!(item, Bytes::from_static(SSE_KEEPALIVE));
    }

    #[tokio::test]
    async fn disabled_stream_never_emits() {
        let mut stream = KeepaliveStream::with_interval(
            futures::stream::pending::<Result<Bytes, std::io::Error>>(),
            None,
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(60), stream.next())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn passes_inner_data_through_and_resets_idle_window() {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<Result<Bytes, std::io::Error>>();
        let inner = Box::pin(futures::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        }));
        let mut stream = KeepaliveStream::with_interval(inner, Some(Duration::from_millis(40)));
        let _ = tx.send(Ok(Bytes::from_static(b"data: hello\n\n")));
        let first = tokio::time::timeout(Duration::from_millis(200), stream.next())
            .await
            .expect("数据帧应立即透传")
            .expect("流不应结束")
            .expect("不应出错");
        assert_eq!(first, Bytes::from_static(b"data: hello\n\n"));

        let second = tokio::time::timeout(Duration::from_millis(200), stream.next())
            .await
            .expect("静默超过间隔后应产出心跳")
            .expect("流不应结束")
            .expect("不应出错");
        assert_eq!(second, Bytes::from_static(SSE_KEEPALIVE));
        drop(tx);
    }
}
