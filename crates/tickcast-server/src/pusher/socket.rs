//! The Pusher protocol over WebSocket: `GET /app/{key}` and the frames a
//! Pusher client and this server exchange on it.

use std::sync::Arc;

use axum::extract::ws::WebSocketUpgrade;
use axum::extract::{Path, State};
use axum::response::Response;
use serde::{Deserialize, Serialize};
use serde_json::json;

use std::sync::atomic::Ordering;

use tickcast_core::ConnId;

use super::{
    access, is_cache, validate_channel, Access, App, Client, CLOSE_OVER_CAPACITY, CLOSE_UNKNOWN_APP,
};
use crate::auth::constant_time_eq;
use crate::state::{AppState, Frame};
use crate::ws::{self, Dialect, JoinError, Refusal, Refused, Session};

/// `GET /app/{key}`: upgrades to a WebSocket that speaks the Pusher protocol.
///
/// A wrong key is not refused here. Pusher clients only stop reconnecting on
/// a close code sent over the WebSocket, so the connection is upgraded, told
/// and then closed.
pub(crate) async fn upgrade(
    State(state): State<Arc<AppState>>,
    Path(key): Path<String>,
    ws: WebSocketUpgrade,
) -> Response {
    let client = Client {
        known_app: state.pusher.as_ref().is_some_and(|app| app.key == key),
        // Both are settled in `admit`, once the connection has its number.
        over_capacity: false,
        socket: 0,
    };
    ws::upgrade(ws, state, Dialect::Pusher(client))
}

/// Counts a new Pusher connection and gives it its socket id.
pub(crate) fn admit(state: &AppState, conn: ConnId, client: &mut Client) {
    let open = state.pusher_connections.fetch_add(1, Ordering::Relaxed) + 1;
    let limit = state.config.pusher_max_connections;
    client.over_capacity = limit > 0 && open > limit;
    if let Some(app) = state.pusher.as_ref() {
        client.socket = app.socket_number(conn);
    }
}

/// A frame sent to a Pusher client. `data` is a string, which for most
/// events holds JSON; that is how the protocol carries it.
#[derive(Serialize)]
pub(super) struct Event<'a> {
    pub(super) event: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) channel: Option<&'a str>,
    pub(super) data: &'a str,
}

pub(super) fn encode<T: Serialize>(frame: &T) -> Frame {
    // Serializing these plain structs cannot fail.
    serde_json::to_string(frame).unwrap_or_default().into()
}

fn event(name: &str, channel: Option<&str>, data: &str) -> Frame {
    encode(&Event {
        event: name,
        channel,
        data,
    })
}

/// `pusher:error`, whose data is an object, unlike other events.
fn error(code: Option<u16>, message: &str) -> Frame {
    encode(&json!({
        "event": "pusher:error",
        "data": {"code": code, "message": message},
    }))
}

fn subscription_error(channel: &str, kind: &str, message: &str, status: u16) -> Frame {
    encode(&json!({
        "event": "pusher:subscription_error",
        "channel": channel,
        "data": {"type": kind, "error": message, "status": status},
    }))
}

/// The first frame on a connection, or the refusal for an unknown key.
pub(crate) fn greeting(session: &Session, client: &Client) -> Result<Frame, Refusal> {
    let unknown = || Refusal {
        frame: error(
            Some(CLOSE_UNKNOWN_APP),
            "this server has no application with that key",
        ),
        because: Refused::UnknownPusherApp,
    };
    let app = session.state.pusher.as_ref().ok_or_else(unknown)?;
    if !client.known_app {
        return Err(unknown());
    }
    if client.over_capacity {
        return Err(Refusal {
            frame: error(
                Some(CLOSE_OVER_CAPACITY),
                "too many connections at the moment",
            ),
            because: Refused::PusherOverCapacity,
        });
    }
    // A client that hears nothing for `activity_timeout` seconds pings.
    let data = json!({
        "socket_id": app.socket_id(client.socket),
        "activity_timeout": session.state.config.ping_interval_secs,
    });
    Ok(event(
        "pusher:connection_established",
        None,
        &data.to_string(),
    ))
}

/// The answer to a binary frame.
pub(crate) fn binary_refused() -> Frame {
    error(None, "binary frames are not supported")
}

#[derive(Deserialize)]
struct Incoming {
    event: String,
    #[serde(default)]
    data: serde_json::Value,
}

/// Handles one client text frame and returns the frames to send back.
pub(crate) fn handle(session: &mut Session, text: &str) -> Vec<Frame> {
    let Ok(incoming) = serde_json::from_str::<Incoming>(text) else {
        return vec![error(None, "unrecognised frame")];
    };
    let channel = incoming.data.get("channel").and_then(|name| name.as_str());
    match incoming.event.as_str() {
        "pusher:ping" => vec![event("pusher:pong", None, "{}")],
        "pusher:pong" => Vec::new(),
        "pusher:subscribe" => match channel {
            Some(channel) => {
                let auth = incoming.data.get("auth").and_then(|auth| auth.as_str());
                subscribe(session, channel, auth)
            }
            None => vec![error(None, "subscribe needs a channel")],
        },
        "pusher:unsubscribe" => {
            let state = session.state.clone();
            // A name that could not have been subscribed to is not looked up.
            let channel = channel.filter(|name| validate_channel(name).is_ok());
            if let (Some(app), Some(channel)) = (state.pusher.as_ref(), channel) {
                session.leave(&app.hub_key(channel));
            }
            Vec::new()
        }
        name if name.starts_with("client-") => {
            vec![error(None, "client events are not supported")]
        }
        _ => vec![error(None, "unsupported event")],
    }
}

fn subscribe(session: &mut Session, channel: &str, auth: Option<&str>) -> Vec<Frame> {
    let state = session.state.clone();
    let Some(app) = state.pusher.as_ref() else {
        return Vec::new();
    };
    if let Err(invalid) = validate_channel(channel) {
        return vec![subscription_error(channel, "InvalidChannel", invalid, 400)];
    }
    match access(channel) {
        Access::Public => {}
        Access::Private => {
            if !authorized(app, session, channel, auth) {
                let message = "the subscription's signature is missing or wrong";
                return vec![subscription_error(channel, "AuthError", message, 401)];
            }
        }
        Access::Unsupported(why) => {
            return vec![subscription_error(channel, "UnsupportedChannel", why, 501)];
        }
    }

    let budget = state.config.pusher_max_channels;
    let joined = match session.join(&app.hub_key(channel), budget, None) {
        Ok(joined) => joined,
        Err(refused) => {
            let message = match refused {
                JoinError::TooManySubscriptions => "too many subscriptions on this connection",
                JoinError::TooManyChannels => "server channel limit reached",
            };
            return vec![subscription_error(channel, "LimitError", message, 429)];
        }
    };
    let mut replies = vec![event(
        "pusher_internal:subscription_succeeded",
        Some(channel),
        "{}",
    )];
    // A cache channel replays its last event to every new subscriber, or
    // says that it has none. Other channels start silent.
    if is_cache(channel) && !joined.already {
        replies.push(match joined.last {
            Some(last) => last,
            None => encode(&json!({"event": "pusher:cache_miss", "channel": channel})),
        });
    }
    replies
}

/// Checks the signature a private channel needs: `key:signature`, where the
/// signature is the application secret's HMAC of `socket_id:channel`. Only
/// the application's backend can produce it, which is how it decides who
/// may listen.
fn authorized(app: &App, session: &Session, channel: &str, auth: Option<&str>) -> bool {
    let Some((key, signature)) = auth.and_then(|auth| auth.split_once(':')) else {
        return false;
    };
    let Dialect::Pusher(client) = &session.dialect else {
        return false;
    };
    let expected = app.sign(&format!("{}:{channel}", app.socket_id(client.socket)));
    key == app.key && constant_time_eq(expected.as_bytes(), signature.as_bytes())
}
