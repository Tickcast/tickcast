//! The Pusher protocol over WebSocket: `GET /app/{key}` and the frames a
//! Pusher client and this server exchange on it.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use axum::extract::ws::WebSocketUpgrade;
use axum::extract::{Path, State};
use axum::response::Response;
use serde::{Deserialize, Serialize};
use serde_json::json;
use serde_json::value::RawValue;
use tickcast_core::ConnId;

use super::presence::{Joining, Limits, Refused as NotJoined};
use super::{
    access, is_cache, validate_channel, Access, App, Client, Limited, CLOSE_OVER_CAPACITY,
    CLOSE_UNKNOWN_APP,
};
use crate::auth::constant_time_eq;
use crate::state::Published;
use crate::state::{AppState, Frame};
use crate::ws::{self, Dialect, Handled, JoinError, Refusal, Refused, Session};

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
    let client = Client::new(state.pusher.as_ref().is_some_and(|app| app.key == key));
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
pub(crate) struct Event<'a> {
    pub(crate) event: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) channel: Option<&'a str>,
    pub(crate) data: &'a str,
    /// The sender of a client event on a presence channel.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) user_id: Option<&'a str>,
}

pub(crate) fn encode<T: Serialize>(frame: &T) -> Frame {
    // Serializing these plain structs cannot fail.
    serde_json::to_string(frame).unwrap_or_default().into()
}

fn event(name: &str, channel: Option<&str>, data: &str) -> Frame {
    encode(&Event {
        event: name,
        channel,
        data,
        user_id: None,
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

/// Longest event name, as in the HTTP API.
const MAX_EVENT_NAME_LEN: usize = 200;
/// Room for the rest of a client event's frame around its data.
const CLIENT_EVENT_ENVELOPE_BYTES: usize = 1024;
/// Pusher's error code for a client event over the rate limit.
const CLIENT_EVENT_RATE_LIMITED: u16 = 4301;

#[derive(Deserialize)]
struct Incoming<'a> {
    event: String,
    /// Where a client event says which channel it is for.
    #[serde(default)]
    channel: Option<String>,
    #[serde(default, borrow)]
    data: Option<&'a RawValue>,
}

/// `data` of `pusher:subscribe` and `pusher:unsubscribe`.
#[derive(Deserialize)]
struct Subscription {
    channel: String,
    #[serde(default)]
    auth: Option<String>,
    /// Presence channels only: the user, as signed by the backend.
    #[serde(default)]
    channel_data: Option<String>,
}

/// Handles one client text frame: the frames to send back, or a presence
/// subscription that has to wait for the cluster first.
pub(crate) fn handle(session: &mut Session, text: &str) -> Handled {
    let Ok(incoming) = serde_json::from_str::<Incoming>(text) else {
        return Handled::Now(vec![error(None, "unrecognised frame")]);
    };
    let subscription = || {
        incoming
            .data
            .and_then(|data| serde_json::from_str::<Subscription>(data.get()).ok())
    };
    let replies = match incoming.event.as_str() {
        "pusher:ping" => vec![event("pusher:pong", None, "{}")],
        "pusher:pong" => Vec::new(),
        "pusher:subscribe" => match subscription() {
            Some(subscription) => return subscribe(session, &subscription),
            None => vec![error(None, "subscribe needs a channel")],
        },
        "pusher:unsubscribe" => {
            // A name that could not have been subscribed to is not looked up.
            if let Some(subscription) =
                subscription().filter(|sub| validate_channel(&sub.channel).is_ok())
            {
                unsubscribe(session, &subscription.channel);
            }
            Vec::new()
        }
        name if name.starts_with("client-") => {
            client_event(session, name, incoming.channel.as_deref(), incoming.data)
                .err()
                .into_iter()
                .collect()
        }
        _ => vec![error(None, "unsupported event")],
    };
    Handled::Now(replies)
}

fn subscribe(session: &mut Session, request: &Subscription) -> Handled {
    let state = session.state.clone();
    let Some(app) = state.pusher.as_ref() else {
        return Handled::Now(Vec::new());
    };
    let channel = request.channel.as_str();
    let refuse = |frame| Handled::Now(vec![frame]);
    if let Err(invalid) = validate_channel(channel) {
        return refuse(subscription_error(channel, "InvalidChannel", invalid, 400));
    }
    let auth = request.auth.as_deref();
    let mut member = None;
    match access(channel) {
        Access::Public => {}
        Access::Private => {
            if !authorized(app, session, channel, auth) {
                let message = "the subscription's signature is missing or wrong";
                return refuse(subscription_error(channel, "AuthError", message, 401));
            }
        }
        Access::Presence => {
            // Every join is announced to the members; joining and leaving in
            // a loop must not be a way to flood them.
            let rate = state.config.pusher_presence_join_rate;
            if !session.is_subscribed(&app.hub_key(channel))
                && !pusher_client(session)
                    .is_some_and(|client| client.take(Limited::PresenceJoin, rate))
            {
                let message = "presence channels joined too often; try again in a second";
                return refuse(subscription_error(channel, "LimitError", message, 429));
            }
            let Some(channel_data) = request.channel_data.as_deref() else {
                let message = "a presence subscription needs channel_data";
                return refuse(subscription_error(channel, "AuthError", message, 401));
            };
            // The signature covers the user, so a client cannot pose as another.
            let signed = format!("{channel}:{channel_data}");
            if !authorized(app, session, &signed, auth) {
                let message = "the subscription's signature is missing or wrong";
                return refuse(subscription_error(channel, "AuthError", message, 401));
            }
            match Joining::parse(channel_data) {
                Ok(joining) => member = Some(joining),
                Err(why) => {
                    return refuse(subscription_error(channel, "InvalidChannelData", why, 400))
                }
            }
        }
        Access::Unsupported(why) => {
            return refuse(subscription_error(channel, "UnsupportedChannel", why, 501));
        }
    }

    let budget = state.config.pusher_max_channels;
    let key = app.hub_key(channel);
    let refused = |refused: JoinError| {
        let message = match refused {
            JoinError::TooManySubscriptions => "too many subscriptions on this connection",
            JoinError::TooManyChannels => "server channel limit reached",
        };
        vec![subscription_error(channel, "LimitError", message, 429)]
    };
    if let Some(joining) = member {
        let Some(socket) = pusher_client(session).map(|client| client.socket) else {
            return Handled::Now(Vec::new());
        };
        let limits = Limits {
            members: state.config.pusher_max_presence_members,
            list_bytes: state.config.max_payload_bytes,
        };
        #[cfg(feature = "redis")]
        if state.cluster.get().is_some() {
            if session.is_subscribed(&key) {
                // Joined already, as whoever it joined as.
                return Handled::Now(Vec::new());
            }
            // Subscribed first, so that no member event after the list the
            // cluster gives can be missed.
            if let Err(error) = session.join(&key, budget, None) {
                return Handled::Now(refused(error));
            }
            session.require_every_frame(&key);
            return Handled::Later(Box::new(ClusterJoin {
                key,
                channel: channel.to_owned(),
                joining,
                limits,
            }));
        }
        let me = (session.conn, socket);
        let user_id: Box<str> = joining.user_id().into();
        let was_subscribed = session.is_subscribed(&key);
        // The hub subscription is made under the channel's member lock, so
        // the list and the member events that follow it fit together.
        let joined = app
            .presence
            .join(&state.hub, (&key, channel), me, joining, limits, || {
                session.join(&key, budget, None)?;
                session.require_every_frame(&key);
                Ok(())
            });
        return Handled::Now(match joined {
            Ok(entered) => {
                if let Some(hooks) = app.webhooks.as_ref() {
                    if !was_subscribed {
                        hooks.subscribed(&state, &key, channel);
                    }
                    if entered.new_user {
                        hooks.member_added(&key, channel, &user_id);
                    }
                }
                vec![entered.list]
            }
            Err(NotJoined::Subscribe(error)) => refused(error),
            Err(NotJoined::Full) => vec![presence_full(channel)],
            Err(NotJoined::ListTooLarge) => {
                session.leave(&key);
                vec![presence_list_too_large(channel)]
            }
        });
    }
    let joined = match session.join(&key, budget, None) {
        Ok(joined) => joined,
        Err(error) => return Handled::Now(refused(error)),
    };
    let hooks = app.webhooks.as_ref();
    if let Some(hooks) = hooks.filter(|_| !joined.already) {
        hooks.subscribed(&state, &key, channel);
    }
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
            None => {
                if let Some(hooks) = hooks {
                    hooks.cache_miss(&key, channel);
                }
                encode(&json!({"event": "pusher:cache_miss", "channel": channel}))
            }
        });
    }
    Handled::Now(replies)
}

fn presence_full(channel: &str) -> Frame {
    let message = "the presence channel has as many members as it may";
    subscription_error(channel, "LimitError", message, 429)
}

fn presence_list_too_large(channel: &str) -> Frame {
    let message = "the presence channel's member list would be larger than --max-payload-bytes";
    subscription_error(channel, "LimitError", message, 429)
}

/// A presence subscription in a cluster, waiting for Redis to add the
/// connection to the channel's members. The connection is subscribed to the
/// hub already.
#[cfg(feature = "redis")]
pub(crate) struct ClusterJoin {
    key: String,
    channel: String,
    joining: Joining,
    limits: Limits,
}

#[cfg(feature = "redis")]
impl ClusterJoin {
    /// Joins, and returns the frames to answer the subscription with.
    pub(crate) async fn finish(self, session: &mut Session) -> Vec<Frame> {
        use crate::cluster::presence::NotJoined as Refused;
        let Self {
            key,
            channel,
            joining,
            limits,
        } = self;
        let (Some(cluster), Some(socket)) = (
            session.state.cluster.get().cloned(),
            pusher_client(session).map(|client| client.socket),
        ) else {
            return Vec::new();
        };
        let me = (session.conn, socket);
        match cluster
            .presence
            .join((&key, &channel), me, joining, limits)
            .await
        {
            Ok(joined) => {
                // The list covers everything up to this position. Epoch 0:
                // Redis has no numbering for the channel, and nothing to skip.
                if joined.epoch != 0 {
                    session.skip_to(&key, joined.epoch, joined.seq);
                }
                // Counted only now: a refused join leaves without counting.
                let state = session.state.clone();
                if let Some(hooks) = state.pusher.as_ref().and_then(|app| app.webhooks.as_ref()) {
                    hooks.subscribed(&state, &key, &channel);
                }
                vec![joined.list]
            }
            Err(refused) => {
                session.leave(&key);
                vec![match refused {
                    Refused::Full => presence_full(&channel),
                    Refused::ListTooLarge => presence_list_too_large(&channel),
                    Refused::Unavailable => {
                        // Redis may have taken it after all.
                        cluster.presence.leave(&key, session.conn);
                        let message = "the cluster is not available; try again";
                        subscription_error(&channel, "Unavailable", message, 503)
                    }
                }]
            }
        }
    }
}

/// Ends the subscription to `channel`, and the connection's membership if
/// it is a presence channel.
fn unsubscribe(session: &mut Session, channel: &str) {
    let state = session.state.clone();
    let Some(app) = state.pusher.as_ref() else {
        return;
    };
    let key = app.hub_key(channel);
    if !session.is_subscribed(&key) {
        return;
    }
    session.leave(&key);
    if let Some(hooks) = app.webhooks.as_ref() {
        hooks.unsubscribed(&state, &key, channel);
    }
    if access(channel) == Access::Presence {
        leave_presence(&state, app, (&key, channel), session.conn);
    }
}

/// Takes connection `conn` off the presence channel `channel`, hub name
/// `key`: through the cluster when there is one.
fn leave_presence(state: &AppState, app: &App, (key, channel): (&str, &str), conn: ConnId) {
    #[cfg(feature = "redis")]
    if let Some(cluster) = state.cluster.get() {
        // The cluster sends member_removed when Redis says the user left.
        cluster.presence.leave(key, conn);
        return;
    }
    let left = app.presence.leave(&state.hub, (key, channel), conn);
    if let (Some(hooks), Some(user_id)) = (app.webhooks.as_ref(), left) {
        hooks.member_removed(key, channel, &user_id);
    }
}

/// Takes a connection that is going away off the hub channel `key`'s
/// members, if that is a presence channel.
pub(crate) fn release(state: &AppState, conn: ConnId, key: &str) {
    let Some(app) = state.pusher.as_ref() else {
        return;
    };
    if let Some(channel) = app.channel_of(key) {
        if let Some(hooks) = app.webhooks.as_ref() {
            hooks.unsubscribed(state, key, channel);
        }
        if access(channel) == Access::Presence {
            leave_presence(state, app, (key, channel), conn);
        }
    }
}

/// An event a client sends to the other subscribers of a channel. It is
/// sent on like an event from the API, but only on private and presence
/// channels the client is subscribed to, never back to the client, and on a
/// presence channel with the `user_id` of its sender. An `Err` is the
/// `pusher:error` to answer with; the event is then dropped.
fn client_event(
    session: &mut Session,
    name: &str,
    channel: Option<&str>,
    data: Option<&RawValue>,
) -> Result<(), Frame> {
    let state = session.state.clone();
    let Some(app) = state.pusher.as_ref() else {
        return Ok(());
    };
    if !state.config.pusher_client_events {
        return Err(error(None, "client events are not enabled on this server"));
    }
    if name.len() > MAX_EVENT_NAME_LEN {
        return Err(error(None, "an event name has at most 200 characters"));
    }
    let Some(channel) = channel.filter(|channel| validate_channel(channel).is_ok()) else {
        return Err(error(None, "a client event needs a channel"));
    };
    let access = access(channel);
    if !matches!(access, Access::Private | Access::Presence) {
        return Err(error(
            None,
            "client events can only be sent on private and presence channels",
        ));
    }
    // The hub keeps a cache channel's last event as its newest frame, which
    // a client event would replace.
    if is_cache(channel) {
        return Err(error(
            None,
            "client events are not supported on cache channels",
        ));
    }

    let key = app.hub_key(channel);
    if !session.is_subscribed(&key) {
        return Err(error(
            None,
            "a client event needs a subscription to its channel",
        ));
    }
    let user_id = match access {
        Access::Presence => user_of(&state, app, &key, session.conn),
        _ => None,
    };
    // A string is sent on as that string; anything else as its JSON text,
    // which is what Pusher's clients parse `data` back into.
    let text = match data {
        Some(raw) if raw.get().starts_with('"') => {
            serde_json::from_str::<String>(raw.get()).unwrap_or_default()
        }
        Some(raw) => raw.get().to_owned(),
        None => "null".to_owned(),
    };
    let frame = super::frame_from(name, channel, &text, user_id.as_deref());
    // The same limit as for events from the API, measured as it travels.
    if frame.len() > state.config.max_payload_bytes + CLIENT_EVENT_ENVELOPE_BYTES {
        return Err(error(
            None,
            "a client event's data may be at most --max-payload-bytes",
        ));
    }

    let rate = state.config.pusher_client_event_rate;
    let Some(client) = pusher_client(session) else {
        return Ok(());
    };
    if !client.take(Limited::ClientEvent, rate) {
        return Err(error(
            Some(CLIENT_EVENT_RATE_LIMITED),
            "client event rejected: more than --pusher-client-event-rate per second",
        ));
    }
    let socket = client.socket;
    if let Some(hooks) = app.webhooks.as_ref() {
        hooks.client_event(
            channel,
            name,
            &text,
            app.socket_id(socket),
            user_id.as_deref(),
        );
    }
    #[cfg(feature = "redis")]
    if let Some(cluster) = state.cluster.get() {
        // Numbered and delivered by every server, like an event from the
        // API; the sender's server keeps it from the sender.
        let data = serde_json::value::to_raw_value(&text)
            .map_err(|_| error(None, "the event's data cannot be sent"))?;
        let socket_id = app.socket_id(socket);
        cluster.presence.publish(
            &key,
            &crate::cluster::Wire {
                k: crate::cluster::Kind::Pusher,
                r: false,
                c: channel,
                d: &data,
                e: Some(name),
                s: Some(&socket_id),
                a: Some(app.id()),
                u: user_id.as_deref(),
            },
        );
        return Ok(());
    }
    state.hub.publish_transient(&key, |_| Published {
        text: frame,
        except: Some(socket),
    });
    Ok(())
}

/// The user connection `conn` joined the presence channel `key` as.
fn user_of(state: &AppState, app: &App, key: &str, conn: ConnId) -> Option<Box<str>> {
    #[cfg(feature = "redis")]
    if let Some(cluster) = state.cluster.get() {
        return cluster.presence.user_of(key, conn);
    }
    let _ = state;
    app.presence.user_of(key, conn)
}

/// The Pusher half of a connection's state.
fn pusher_client(session: &mut Session) -> Option<&mut Client> {
    match &mut session.dialect {
        Dialect::Pusher(client) => Some(client),
        Dialect::Native(_) => None,
    }
}

/// Checks the signature a private or presence channel needs:
/// `key:signature`, where the signature is the application secret's HMAC of
/// `socket_id:channel`, followed for a presence channel by `:channel_data`.
/// Only the application's backend can produce it, which is how it decides
/// who may listen.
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
