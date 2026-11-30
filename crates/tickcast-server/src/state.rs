//! State shared by every connection and HTTP handler.

use std::sync::atomic::AtomicU64;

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
            config,
        }
    }

    /// Publishes `data` to `channel`. Every ingest path (HTTP, Redis) ends here.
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
