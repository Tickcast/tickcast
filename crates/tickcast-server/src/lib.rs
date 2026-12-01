//! Tickcast server: a self-hosted realtime WebSocket fan-out gateway.
//!
//! The binary in `main.rs` is a thin wrapper around [`Server`]; the library
//! form exists so the server can be embedded and tested in-process.

mod accept;
mod auth;
#[cfg(feature = "redis")]
mod cluster;
pub mod config;
mod http;
mod native;
mod pusher;
#[cfg(feature = "redis")]
mod redis_ingest;
mod retention;
mod state;
mod ws;

use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use tokio::net::TcpListener;
use tokio::sync::watch;

/// How long shutdown waits for Pusher webhooks still to be sent.
const WEBHOOK_GRACE: std::time::Duration = std::time::Duration::from_secs(5);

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

        // Watched from the start, so that a server still loading its
        // cluster's channels stops when asked.
        tokio::spawn(async move {
            shutdown.await;
            tracing::info!("shutting down");
            // Wakes every connection task so the server can drain.
            let _ = shutdown_tx.send(true);
        });
        let mut stopping = state.shutdown.clone();

        match &config.cluster_redis_url {
            #[cfg(feature = "redis")]
            Some(url) => {
                let cluster = std::sync::Arc::new(cluster::Cluster::connect(config, url).await?);
                let _ = state.cluster.set(cluster.clone());
                let (ready, caught_up) = tokio::sync::oneshot::channel();
                tokio::spawn(cluster::follow(state.clone(), cluster, ready));
                // Connections are taken only once every channel's last value
                // is here, so that no client is told a channel is empty.
                tracing::info!("loading the cluster's channels");
                tokio::select! {
                    caught_up = caught_up => match caught_up {
                        Ok(Ok(())) => {}
                        Ok(Err(error)) => anyhow::bail!("cannot follow the cluster: {error}"),
                        Err(_) => return Ok(()),
                    },
                    _ = stopping.wait_for(|stop| *stop) => return Ok(()),
                }
            }
            #[cfg(not(feature = "redis"))]
            Some(_) => anyhow::bail!("this build has no Redis support (feature `redis` is off)"),
            None => {}
        }

        tokio::spawn(retention::sweep(state.clone(), config.sweep_period()));
        tokio::spawn(pusher::webhook::run(state.clone()));

        tracing::info!(addr = %listener.local_addr()?, "tickcast listening");
        let router = http::router(state.clone());
        let stop = async move {
            let _ = stopping.wait_for(|stop| *stop).await;
        };
        accept::run(listener, router, state.clone(), stop).await;
        // Every connection is gone; the channels they leave empty and the
        // members who left with them are reported now, not after the delay.
        if let Some(hooks) = state.pusher.as_ref().and_then(|app| app.webhooks.as_ref()) {
            let flushed = async {
                // WebSocket connections run in tasks of their own, and leave
                // their channels before they stop being counted.
                while state.connections.load(Ordering::Relaxed) > 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
                // In a cluster, the channels it was the last server on.
                #[cfg(feature = "redis")]
                if let Some(cluster) = state.cluster.get() {
                    cluster::presence::release_occupancy(&state, cluster).await;
                }
                hooks.finish().await;
            };
            if tokio::time::timeout(WEBHOOK_GRACE, flushed).await.is_err() {
                tracing::warn!("gave up on Pusher webhooks still waiting at shutdown");
            }
        }
        Ok(())
    }
}
