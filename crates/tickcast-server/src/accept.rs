//! Accept loop: takes connections from the listening socket, applies the
//! connection limit and serves HTTP/1 on each of them.
//!
//! `axum::serve` is not used because it cannot set a header read timeout,
//! and without one a client that connects and sends nothing is never closed.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::Router;
use hyper::server::conn::http1;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::service::TowerToHyperService;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, OwnedSemaphorePermit, Semaphore};

use crate::state::AppState;

/// Pause after an accept error that is not about one connection, such as
/// running out of file descriptors, so the loop does not spin on it.
const ACCEPT_ERROR_PAUSE: Duration = Duration::from_secs(1);

/// Accepts connections until `stop` resolves, then lets requests in flight
/// finish and returns. `stop` is expected to signal `AppState::shutdown`,
/// which is what open connections watch.
pub(crate) async fn run(
    listener: TcpListener,
    router: Router,
    state: Arc<AppState>,
    stop: impl Future<Output = ()>,
) {
    let mut http = http1::Builder::new();
    http.timer(TokioTimer::new())
        .header_read_timeout(Duration::from_secs(state.config.http_header_timeout_secs));
    let slots = match state.config.max_connections {
        0 => None,
        limit => Some(Arc::new(Semaphore::new(limit))),
    };
    // Every connection task holds a receiver; the sender sees them all gone.
    let (all_done, done) = watch::channel(());

    tokio::pin!(stop);
    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            () = &mut stop => break,
        };
        let tcp = match accepted {
            Ok((tcp, _)) => tcp,
            Err(error) => {
                accept_failed(error).await;
                continue;
            }
        };
        let slot = match &slots {
            None => None,
            Some(slots) => match slots.clone().try_acquire_owned() {
                Ok(slot) => Some(slot),
                Err(_) => {
                    // Dropping the socket closes it. Refusing at once tells a
                    // load balancer more than a connection left waiting.
                    state.rejected.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
            },
        };
        // Small realtime frames should not wait for Nagle's algorithm.
        let _ = tcp.set_nodelay(true);

        let io = TokioIo::new(Counted { tcp, _slot: slot });
        let connection = http
            .serve_connection(io, TowerToHyperService::new(router.clone()))
            .with_upgrades();
        let mut shutdown = state.shutdown.clone();
        let done = done.clone();
        tokio::spawn(async move {
            tokio::pin!(connection);
            let mut draining = false;
            loop {
                tokio::select! {
                    // An error here is one client's broken connection.
                    _ = connection.as_mut() => break,
                    _ = shutdown.changed(), if !draining => {
                        draining = true;
                        connection.as_mut().graceful_shutdown();
                    }
                }
            }
            drop(done);
        });
    }

    drop(done);
    all_done.closed().await;
}

async fn accept_failed(error: io::Error) {
    let about_one_connection = matches!(
        error.kind(),
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
    );
    if !about_one_connection {
        tracing::error!(%error, "cannot accept connections");
        tokio::time::sleep(ACCEPT_ERROR_PAUSE).await;
    }
}

/// A client socket that keeps its place under `--max-connections` until it
/// is dropped. After a WebSocket upgrade the socket lives on in the
/// connection task, so the place is held for as long as the WebSocket is.
struct Counted {
    tcp: TcpStream,
    _slot: Option<OwnedSemaphorePermit>,
}

impl AsyncRead for Counted {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().tcp).poll_read(cx, buf)
    }
}

impl AsyncWrite for Counted {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().tcp).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().tcp).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().tcp).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().tcp).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.tcp.is_write_vectored()
    }
}
