//! WebSocket endpoint: one task per connection, multiplexing client frames,
//! outbound fan-out, keepalive and shutdown.

use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use futures_util::SinkExt;
use serde::Deserialize;
use tickcast_core::{ConnId, HubError, Subscriber};
use tickcast_protocol::{validate_channel, ClientMsg, ErrorCode, ServerMsg};
use tokio::sync::{mpsc, Notify};
use tokio::time::{interval_at, Instant, MissedTickBehavior};

use crate::auth::Grant;
use crate::http::bearer;
use crate::state::{encode, AppState, Frame};

/// Protocol version announced in `hello`.
const PROTOCOL_VERSION: u32 = 1;
/// Client frames are tiny control messages; anything larger is abuse.
const MAX_CLIENT_FRAME_BYTES: usize = 4096;

const CLOSE_GOING_AWAY: u16 = 1001;
const CLOSE_POLICY_VIOLATION: u16 = 1008;

#[derive(Deserialize)]
pub(crate) struct WsQuery {
    token: Option<String>,
}

/// `GET /v1/ws`: authenticates the request and upgrades it to a WebSocket.
pub(crate) async fn upgrade(
    State(state): State<Arc<AppState>>,
    Query(query): Query<WsQuery>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let token = query.token.as_deref().or_else(|| bearer(&headers));
    let grant = match state.auth.authorize(token) {
        Ok(grant) => grant,
        Err(error) => return (StatusCode::UNAUTHORIZED, error.to_string()).into_response(),
    };
    // Clients only send small control frames, so a small read buffer keeps
    // memory per connection low.
    ws.read_buffer_size(MAX_CLIENT_FRAME_BYTES)
        .max_message_size(MAX_CLIENT_FRAME_BYTES)
        .max_frame_size(MAX_CLIENT_FRAME_BYTES)
        .on_upgrade(move |socket| serve(socket, state, grant))
}

/// Why the connection loop ended.
enum End {
    /// The peer closed, or the socket failed.
    PeerGone,
    /// The peer stopped answering pings.
    TimedOut,
    /// The hub evicted this connection as a slow consumer.
    SlowConsumer,
    /// The connection's token reached its expiry time.
    TokenExpired,
    /// The server is shutting down.
    Shutdown,
}

async fn serve(mut socket: WebSocket, state: Arc<AppState>, grant: Grant) {
    let mut session = Session::new(state.clone(), grant);
    state.connections.fetch_add(1, Ordering::Relaxed);
    tracing::debug!(sid = session.conn.get(), subject = ?session.grant.subject, "connected");

    let end = run(&mut socket, &mut session).await;

    let close = match end {
        End::SlowConsumer => Some((CLOSE_POLICY_VIOLATION, "slow consumer")),
        End::TokenExpired => Some((CLOSE_POLICY_VIOLATION, "token expired")),
        End::Shutdown => Some((CLOSE_GOING_AWAY, "server shutting down")),
        End::PeerGone | End::TimedOut => None,
    };
    if let Some((code, reason)) = close {
        let frame = CloseFrame {
            code,
            reason: reason.into(),
        };
        // The peer may already be gone; nothing useful to do on failure.
        let _ = socket.send(Message::Close(Some(frame))).await;
    }

    session.release();
    state.connections.fetch_sub(1, Ordering::Relaxed);
    tracing::debug!(sid = session.conn.get(), "disconnected");
}

async fn run(socket: &mut WebSocket, session: &mut Session) -> End {
    let state = session.state.clone();
    let period = Duration::from_secs(state.config.ping_interval_secs);
    let mut ping = interval_at(Instant::now() + period, period);
    ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut shutdown = state.shutdown.clone();
    let kick = session.kick.clone();
    let mut alive = true;

    // A connection must not outlive the token that authorized it.
    let token_ttl = session.grant.expires_in();
    let token_expired = async move {
        match token_ttl {
            Some(ttl) => tokio::time::sleep(ttl).await,
            None => std::future::pending().await,
        }
    };
    tokio::pin!(token_expired);

    let hello = encode(&ServerMsg::Hello {
        sid: session.conn.get(),
        v: PROTOCOL_VERSION,
        ping_interval_s: state.config.ping_interval_secs,
    });
    if socket.send(Message::Text(hello)).await.is_err() {
        return End::PeerGone;
    }

    loop {
        tokio::select! {
            incoming = socket.recv() => {
                alive = true;
                let replies = match incoming {
                    Some(Ok(Message::Text(text))) => session.handle(text.as_str()),
                    Some(Ok(Message::Binary(_))) => vec![error_frame(
                        ErrorCode::BadRequest,
                        "binary frames are not supported",
                        None,
                        None,
                    )],
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return End::PeerGone,
                };
                if send_all(socket, replies).await.is_err() {
                    return End::PeerGone;
                }
            }
            Some(frame) = session.rx.recv() => {
                // Drain whatever is already queued so a burst costs one flush.
                let mut batch = vec![frame];
                while let Ok(next) = session.rx.try_recv() {
                    batch.push(next);
                }
                if send_all(socket, batch).await.is_err() {
                    return End::PeerGone;
                }
            }
            _ = kick.notified() => return End::SlowConsumer,
            () = &mut token_expired => return End::TokenExpired,
            _ = ping.tick() => {
                if !alive {
                    return End::TimedOut;
                }
                alive = false;
                if socket.send(Message::Ping(Bytes::new())).await.is_err() {
                    return End::PeerGone;
                }
            }
            _ = shutdown.changed() => return End::Shutdown,
        }
    }
}

async fn send_all(socket: &mut WebSocket, frames: Vec<Frame>) -> Result<(), axum::Error> {
    for frame in frames {
        socket.feed(Message::Text(frame)).await?;
    }
    socket.flush().await
}

fn error_frame(code: ErrorCode, msg: &str, ch: Option<String>, id: Option<u64>) -> Frame {
    encode(&ServerMsg::Err {
        code,
        msg: msg.to_owned(),
        ch,
        id,
    })
}

/// Per-connection state: identity, permissions and current subscriptions.
struct Session {
    state: Arc<AppState>,
    conn: ConnId,
    grant: Grant,
    subscriptions: HashSet<String>,
    tx: mpsc::Sender<Frame>,
    rx: mpsc::Receiver<Frame>,
    kick: Arc<Notify>,
}

impl Session {
    fn new(state: Arc<AppState>, grant: Grant) -> Self {
        let (tx, rx) = mpsc::channel(state.config.send_queue);
        Self {
            conn: state.hub.next_conn_id(),
            grant,
            subscriptions: HashSet::new(),
            tx,
            rx,
            kick: Arc::new(Notify::new()),
            state,
        }
    }

    /// Handles one client text frame and returns the frames to send back.
    fn handle(&mut self, text: &str) -> Vec<Frame> {
        match serde_json::from_str::<ClientMsg>(text) {
            Ok(ClientMsg::Sub { ch, id }) => self.subscribe(ch, id),
            Ok(ClientMsg::Unsub { ch, id }) => self.unsubscribe(ch, id),
            Ok(ClientMsg::Ping) => vec![encode(&ServerMsg::Pong)],
            Err(_) => vec![error_frame(
                ErrorCode::BadRequest,
                "unrecognised frame",
                None,
                None,
            )],
        }
    }

    fn subscribe(&mut self, ch: String, id: Option<u64>) -> Vec<Frame> {
        if let Err(error) = validate_channel(&ch) {
            return vec![error_frame(
                ErrorCode::InvalidChannel,
                &error.to_string(),
                Some(ch),
                id,
            )];
        }
        if !self.grant.allows(&ch) {
            return vec![error_frame(
                ErrorCode::Forbidden,
                "token does not grant this channel",
                Some(ch),
                id,
            )];
        }
        let is_new = !self.subscriptions.contains(&ch);
        if is_new && self.subscriptions.len() >= self.state.config.max_subscriptions {
            return vec![error_frame(
                ErrorCode::LimitExceeded,
                "too many subscriptions on this connection",
                Some(ch),
                id,
            )];
        }

        let subscriber = Subscriber {
            tx: self.tx.clone(),
            kick: self.kick.clone(),
        };
        let subscribed = match self.state.hub.subscribe(&ch, self.conn, subscriber) {
            Ok(subscribed) => subscribed,
            Err(HubError::ChannelLimit) => {
                return vec![error_frame(
                    ErrorCode::LimitExceeded,
                    "server channel limit reached",
                    Some(ch),
                    id,
                )];
            }
        };
        self.subscriptions.insert(ch.clone());

        // `sub_ok` and the retained frame are written directly, ahead of
        // anything already queued, so the client sees them in seq order.
        let mut replies = vec![encode(&ServerMsg::SubOk {
            ch,
            seq: subscribed.seq,
            id,
        })];
        if !subscribed.already {
            replies.extend(subscribed.last);
        }
        replies
    }

    fn unsubscribe(&mut self, ch: String, id: Option<u64>) -> Vec<Frame> {
        if self.subscriptions.remove(&ch) {
            self.state.hub.unsubscribe(&ch, self.conn);
        }
        vec![encode(&ServerMsg::UnsubOk { ch, id })]
    }

    /// Drops every subscription held by this connection.
    fn release(&mut self) {
        for ch in self.subscriptions.drain() {
            self.state.hub.unsubscribe(&ch, self.conn);
        }
    }
}
