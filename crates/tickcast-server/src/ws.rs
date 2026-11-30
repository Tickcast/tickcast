//! WebSocket endpoint: one task per connection, multiplexing client frames,
//! outbound fan-out, keepalive and shutdown.

use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::task::Poll;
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
/// Read buffer allocated for every connection. It is enough for a `sub` or
/// `unsub` frame with a channel name of ordinary length; a larger frame
/// grows it, to a little over `MAX_CLIENT_FRAME_BYTES` at most. At 4 KB it
/// was close to half of an idle connection's memory.
const CLIENT_READ_BUFFER_BYTES: usize = 256;
/// Outbound bytes buffered for a connection before they are written to its
/// socket. A write that cannot empty the buffer is what the write timeout
/// measures, one buffer at a time.
const WRITE_BUFFER_BYTES: usize = 128 * 1024;
/// Room for the `msg` envelope and frame header around a payload.
const FRAME_OVERHEAD_BYTES: usize = 1024;
/// How long a closing connection waits for the peer to take the close frame.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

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
    // The library answers WebSocket pings by itself, into the write buffer.
    // Without a ceiling, a client that sends pings and reads nothing grows
    // that buffer without limit. A full buffer and one more frame is the most
    // an honest connection ever holds; at the ceiling further replies are
    // discarded and the next message closes the connection.
    let write_buffer_limit =
        WRITE_BUFFER_BYTES + state.config.max_payload_bytes + FRAME_OVERHEAD_BYTES;
    ws.read_buffer_size(CLIENT_READ_BUFFER_BYTES)
        .write_buffer_size(WRITE_BUFFER_BYTES)
        .max_write_buffer_size(write_buffer_limit)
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
    /// The peer did not take outbound data within the write timeout.
    Stalled,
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
        // Nothing more can be written to a peer that is gone or not reading.
        End::PeerGone | End::TimedOut | End::Stalled => None,
    };
    if let Some((code, reason)) = close {
        let frame = CloseFrame {
            code,
            reason: reason.into(),
        };
        // The peer may be gone or not reading, so this must not wait for it;
        // nothing useful to do on failure either.
        let _ = tokio::time::timeout(CLOSE_TIMEOUT, socket.send(Message::Close(Some(frame)))).await;
    }
    if matches!(end, End::Stalled) {
        state.write_timeouts.fetch_add(1, Ordering::Relaxed);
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
    let write_timeout = Duration::from_secs(state.config.write_timeout_secs);
    let mut alive = true;

    // Events that end the connection whatever it is doing. The loop below
    // waits for them, and so does every write: a peer that stops reading
    // must not be able to keep its connection by blocking the writer.
    let mut shutdown = state.shutdown.clone();
    let kick = session.kick.clone();
    // A connection must not outlive the token that authorized it.
    let token_ttl = session.grant.expires_in();
    let ended = async move {
        let token_expired = async {
            match token_ttl {
                Some(ttl) => tokio::time::sleep(ttl).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            () = kick.notified() => End::SlowConsumer,
            () = token_expired => End::TokenExpired,
            _ = shutdown.changed() => End::Shutdown,
        }
    };
    tokio::pin!(ended);

    let hello = encode(&ServerMsg::Hello {
        sid: session.conn.get(),
        v: PROTOCOL_VERSION,
        ping_interval_s: state.config.ping_interval_secs,
    });
    // One write call site for everything, the greeting included: each one
    // would add its own state to the memory every connection holds.
    let mut outbound = vec![Message::Text(hello)];
    loop {
        if !outbound.is_empty() {
            if let Err(end) = write(socket, outbound, ended.as_mut(), write_timeout).await {
                return end;
            }
        }
        outbound = tokio::select! {
            end = &mut ended => return end,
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
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => Vec::new(),
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return End::PeerGone,
                };
                replies.into_iter().map(Message::Text).collect()
            }
            Some(frame) = session.rx.recv() => {
                // Drain whatever is already queued so a burst costs one flush.
                let mut batch = vec![Message::Text(frame)];
                while let Ok(next) = session.rx.try_recv() {
                    batch.push(Message::Text(next));
                }
                batch
            }
            _ = ping.tick() => {
                if !alive {
                    return End::TimedOut;
                }
                alive = false;
                vec![Message::Ping(Bytes::new())]
            }
        };
    }
}

/// Sends `messages` in one flush.
///
/// Gives up as soon as the connection has to end for another reason, and
/// when the peer goes `limit` without taking a buffer of data. A peer that
/// is slow but keeps reading is not cut off, however much is queued for it.
/// After an error the socket is left mid-write and must only be closed.
async fn write(
    socket: &mut WebSocket,
    messages: Vec<Message>,
    mut ended: Pin<&mut impl Future<Output = End>>,
    limit: Duration,
) -> Result<(), End> {
    // Nothing is written once the connection has been told to end.
    let ended_now = std::future::poll_fn(|cx| Poll::Ready(ended.as_mut().poll(cx))).await;
    if let Poll::Ready(end) = ended_now {
        return Err(end);
    }
    for message in messages {
        // Buffers the frame. It waits only if the buffer is full and the
        // socket is not taking it.
        step(socket.feed(message), ended.as_mut(), limit).await?;
    }
    step(socket.flush(), ended.as_mut(), limit).await
}

/// Runs one part of a write that should finish at once on a healthy socket.
async fn step(
    part: impl Future<Output = Result<(), axum::Error>>,
    ended: Pin<&mut impl Future<Output = End>>,
    limit: Duration,
) -> Result<(), End> {
    tokio::select! {
        // In this order a part that does not block costs nothing more: the
        // other branches are reached only while the socket is not taking data.
        biased;
        // An error includes a write buffer over its ceiling.
        done = part => done.map_err(|_| End::PeerGone),
        end = ended => Err(end),
        // Boxed so that the timer costs a connection memory only while its
        // write is blocked, not for its whole life.
        () = async { Box::pin(tokio::time::sleep(limit)).await } => Err(End::Stalled),
    }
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
