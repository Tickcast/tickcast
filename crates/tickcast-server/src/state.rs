//! State shared by every connection and HTTP handler.

use std::sync::atomic::AtomicU64;
#[cfg(feature = "redis")]
use std::sync::{Arc, OnceLock};

use axum::extract::ws::Utf8Bytes;
use serde_json::value::RawValue;
use tickcast_core::{Hub, PublishOutcome};
use tickcast_protocol::{validate_channel, ChannelError, ServerMsg};
use tokio::sync::watch;

use crate::auth::Authorizer;
use crate::config::Config;
use crate::pusher;

/// An encoded server frame. Cloning it only bumps a reference count, so one
/// encoded message is shared by all subscribers.
pub(crate) type Frame = Utf8Bytes;

/// What the hub holds for every published message.
#[derive(Clone)]
pub(crate) struct Published {
    pub(crate) text: Frame,
    /// Number of the one connection that must not receive the message.
    /// Pusher's API lets a publisher name its own connection this way.
    pub(crate) except: Option<u64>,
}

/// Encodes a server message into a frame.
pub(crate) fn encode(msg: &ServerMsg) -> Frame {
    // Serializing these plain structs cannot fail: every map key is a string
    // and `RawValue` is already valid JSON.
    serde_json::to_string(msg)
        .unwrap_or_else(|_| r#"{"op":"err","code":"bad_request","msg":"encoding failed"}"#.into())
        .into()
}

/// Shared server state.
pub struct AppState {
    pub(crate) hub: Hub<Published>,
    pub(crate) config: Config,
    pub(crate) auth: Authorizer,
    /// The Pusher application, when the `--pusher-app-*` settings are given.
    pub(crate) pusher: Option<pusher::App>,
    pub(crate) connections: AtomicU64,
    /// Connections closed because the peer stopped taking data.
    pub(crate) write_timeouts: AtomicU64,
    /// TCP connections closed on accept because of `--max-connections`.
    pub(crate) rejected: AtomicU64,
    /// Open WebSocket connections that speak the Pusher protocol.
    pub(crate) pusher_connections: AtomicU64,
    pub(crate) shutdown: watch::Receiver<bool>,
    /// The link to the other servers, with `--cluster-redis-url`. Set once,
    /// before the server accepts connections.
    #[cfg(feature = "redis")]
    pub(crate) cluster: OnceLock<Arc<crate::cluster::Cluster>>,
}

/// Why a message was not published.
#[derive(Debug, thiserror::Error)]
pub(crate) enum PublishError {
    #[error(transparent)]
    Channel(#[from] ChannelError),
    #[cfg(feature = "redis")]
    #[error(transparent)]
    Cluster(#[from] crate::cluster::Unavailable),
}

impl AppState {
    pub(crate) fn new(config: Config, shutdown: watch::Receiver<bool>) -> Self {
        Self {
            hub: Hub::new(config.hub()),
            auth: Authorizer::new(config.jwt_secret.as_deref()),
            pusher: pusher::App::from_config(&config),
            connections: AtomicU64::new(0),
            write_timeouts: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
            pusher_connections: AtomicU64::new(0),
            shutdown,
            #[cfg(feature = "redis")]
            cluster: OnceLock::new(),
            config,
        }
    }

    /// Whether the server delivers everything published: always on its own,
    /// and in a cluster while it follows the cluster's bus.
    pub(crate) fn is_ready(&self) -> bool {
        #[cfg(feature = "redis")]
        if let Some(cluster) = self.cluster.get() {
            return cluster.is_following();
        }
        true
    }

    /// Whether this server shares its channels with others.
    pub(crate) fn clustered(&self) -> bool {
        self.config.cluster_redis_url.is_some()
    }

    /// Publishes `data` to `channel` from the HTTP API: through the cluster
    /// when there is one, so that every server delivers it, and here
    /// otherwise. `subscribers` in the outcome counts this server's only.
    pub(crate) async fn publish_api(
        &self,
        channel: &str,
        data: Box<RawValue>,
    ) -> Result<PublishOutcome, PublishError> {
        #[cfg(feature = "redis")]
        if let Some(cluster) = self.cluster.get() {
            validate_channel(channel)?;
            let wire = crate::cluster::Wire {
                k: crate::cluster::Kind::Native,
                r: self.config.hub().retain_last,
                c: channel,
                d: &data,
                e: None,
                s: None,
                a: None,
            };
            let seq = cluster.publish(self, channel, &wire).await?;
            return Ok(PublishOutcome {
                seq,
                subscribers: self.hub.subscribers(channel),
            });
        }
        Ok(self.publish(channel, data)?)
    }

    /// Publishes `data` to `channel` on this server alone. Every ingest path
    /// ends here when there is no cluster.
    pub fn publish(
        &self,
        channel: &str,
        data: Box<RawValue>,
    ) -> Result<PublishOutcome, ChannelError> {
        validate_channel(channel)?;
        Ok(self.hub.publish(channel, |seq| Published {
            text: encode(&ServerMsg::Msg {
                ch: channel.to_owned(),
                seq,
                data,
            }),
            except: None,
        }))
    }
}
