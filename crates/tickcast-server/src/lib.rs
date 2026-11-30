//! Tickcast server: a self-hosted realtime WebSocket fan-out gateway.
//!
//! The binary in `main.rs` is a thin wrapper around [`Server`]; the library
//! form exists so the server can be embedded and tested in-process.

mod auth;
pub mod config;
mod http;
#[cfg(feature = "redis")]
mod redis_ingest;
mod retention;
mod state;
mod ws;

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::serve::ListenerExt;
use tokio::net::TcpListener;
use tokio::sync::watch;

pub use config::Config;
pub use state::AppState;

/// A bound, not yet serving, Tickcast server.
pub struct Server {
    listener: TcpListener,
    state: Arc<AppState>,
    shutdown: watch::Sender<bool>,
}

impl Server {
    /// Validates the configuration and binds the listening socket.
    pub async fn bind(config: Config) -> anyhow::Result<Self> {
        config.validate()?;
        let listener = TcpListener::bind(config.listen).await?;
        let (shutdown, shutdown_rx) = watch::channel(false);
        let state = Arc::new(AppState::new(config, shutdown_rx));
        Ok(Self {
            listener,
            state,
            shutdown,
        })
    }

    /// The address the server is actually bound to.
    pub fn local_addr(&self) -> anyhow::Result<SocketAddr> {
        Ok(self.listener.local_addr()?)
    }

    /// Shared state, for publishing from inside the process.
    pub fn state(&self) -> Arc<AppState> {
        self.state.clone()
    }

    /// Serves until `shutdown` resolves, then closes every connection.
    pub async fn serve(
        self,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> anyhow::Result<()> {
        let Self {
            listener,
            state,
            shutdown: shutdown_tx,
        } = self;
        let config = &state.config;

        if config.jwt_secret.is_none() {
            tracing::warn!("no JWT secret: clients connect without authentication");
        }
        if config.api_key.is_none() {
            tracing::warn!("no API key: the publish API is open");
        }
        match &config.redis_url {
            #[cfg(feature = "redis")]
            Some(url) => {
                tokio::spawn(redis_ingest::run(state.clone(), url.clone()));
            }
            #[cfg(not(feature = "redis"))]
            Some(_) => anyhow::bail!("this build has no Redis support (feature `redis` is off)"),
            None => {}
        }

        if let Some(ttl) = config.retain_ttl() {
            tokio::spawn(retention::sweep(state.clone(), ttl));
        }

        tracing::info!(addr = %listener.local_addr()?, "tickcast listening");
        let listener = listener.tap_io(|tcp| {
            // Small realtime frames should not wait for Nagle's algorithm.
            let _ = tcp.set_nodelay(true);
        });
        axum::serve(listener, http::router(state))
            .with_graceful_shutdown(async move {
                shutdown.await;
                tracing::info!("shutting down");
                // Wakes every connection task so the server can drain.
                let _ = shutdown_tx.send(true);
            })
            .await?;
        Ok(())
    }
}
