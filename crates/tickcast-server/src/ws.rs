//! The connection loop: one task per WebSocket, multiplexing client frames,
//! outbound fan-out, keepalive and shutdown.
//!
//! The loop is the same whichever protocol the client speaks. What differs,
//! the frames, is in [`crate::native`] and [`crate::pusher`], chosen by the
//! connection's [`Dialect`].

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::response::Response;
use futures_util::SinkExt;
use tickcast_core::{ConnId, DrainError, HubError, Resume, Subscription};
use tokio::sync::Notify;
use tokio::time::{interval_at, Instant, MissedTickBehavior};

use crate::auth::Grant;
use crate::state::{AppState, Frame, Published};
use crate::{native, pusher};

/// Client frames are tiny control messages; anything larger is abuse.
const MAX_CLIENT_FRAME_BYTES: usize = 4096;
/// Pusher clients may send events to each other when the server lets them,
/// and Pusher takes messages of up to 10 KB.
const MAX_PUSHER_CLIENT_EVENT_FRAME_BYTES: usize = 10 * 1024;
/// Read buffer allocated for every connection. It is enough for a subscribe
/// frame with a channel name of ordinary length; a larger frame grows it, to
/// a little over the largest frame the connection may send at most:
/// `MAX_CLIENT_FRAME_BYTES`, or `MAX_PUSHER_CLIENT_EVENT_FRAME_BYTES` for a
/// Pusher connection with client events on. At 4 KB it was close to half of
/// an idle connection's memory.
const CLIENT_READ_BUFFER_BYTES: usize = 256;
/// Outbound bytes buffered for a connection before they are written to its
/// socket. A write that cannot empty the buffer is what the write timeout
/// measures, one buffer at a time.
const WRITE_BUFFER_BYTES: usize = 128 * 1024;
/// Room for the message envelope and frame header around a payload.
const FRAME_OVERHEAD_BYTES: usize = 1024;
/// Frames taken from one channel before the connection's other channels,
/// and then its socket, get their turn.
const FRAMES_PER_TURN: usize = 64;
/// How long a closing connection waits for the peer to take the close frame.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

const CLOSE_GOING_AWAY: u16 = 1001;
/// "Reconnect": what a client is asked to do when a channel's numbers start
/// over under it.
const CLOSE_SERVICE_RESTART: u16 = 1012;
const CLOSE_POLICY_VIOLATION: u16 = 1008;

/// The protocol a connection speaks, with what that protocol keeps for it.
pub(crate) enum Dialect {
    /// Tickcast's own protocol; the grant comes from the connection token.
    Native(Grant),
    /// The Pusher Channels protocol.
    Pusher(pusher::Client),
}

/// A connection that is refused right after the upgrade: it is told why in
/// `frame`, then closed.
pub(crate) struct Refusal {
    pub(crate) frame: Frame,
    pub(crate) because: Refused,
}

/// Why a connection was refused. One byte, because the reason travels inside
/// [`End`], which is part of every connection task's size.
#[derive(Clone, Copy)]
pub(crate) enum Refused {
    /// A Pusher client connected with a key this server does not have.
    UnknownPusherApp,
    /// `--pusher-max-connections` Pusher clients are connected already.
    PusherOverCapacity,
}

impl Refused {
    /// The WebSocket close code and reason for it.
    fn close(self) -> (u16, &'static str) {
        match self {
            Self::UnknownPusherApp => (pusher::CLOSE_UNKNOWN_APP, "unknown application key"),
            Self::PusherOverCapacity => (pusher::CLOSE_OVER_CAPACITY, "over capacity"),
        }
    }
}

/// Upgrades the request to a WebSocket served in `dialect`.
pub(crate) fn upgrade(ws: WebSocketUpgrade, state: Arc<AppState>, dialect: Dialect) -> Response {
    // The library answers WebSocket pings by itself, into the write buffer.
    // Without a ceiling, a client that sends pings and reads nothing grows
    // that buffer without limit. A full buffer and one more frame is the most
    // an honest connection ever holds; at the ceiling further replies are
    // discarded and the next message closes the connection.
    let write_buffer_limit =
        WRITE_BUFFER_BYTES + state.config.max_payload_bytes + FRAME_OVERHEAD_BYTES;
    let max_client_frame = match dialect {
        Dialect::Pusher(_) if state.config.pusher_client_events => {
            MAX_PUSHER_CLIENT_EVENT_FRAME_BYTES
        }
        _ => MAX_CLIENT_FRAME_BYTES,
    };
    ws.read_buffer_size(CLIENT_READ_BUFFER_BYTES)
        .write_buffer_size(WRITE_BUFFER_BYTES)
        .max_write_buffer_size(write_buffer_limit)
        .max_message_size(max_client_frame)
        .max_frame_size(max_client_frame)
        .on_upgrade(move |socket| serve(socket, state, dialect))
}

/// Why the connection loop ended.
enum End {
    /// The peer closed, or the socket failed.
    PeerGone,
    /// The peer stopped answering pings.
    TimedOut,
    /// The peer did not take outbound data within the write timeout.
    Stalled,
    /// The connection lost frames and the policy is to disconnect it.
    SlowConsumer,
    /// The connection's token reached its expiry time.
    TokenExpired,
    /// The server is shutting down.
    Shutdown,
    /// The connection was refused; the client has been told why.
    Refused(Refused),
    /// A channel's sequence numbers started over under one of the
    /// connection's subscriptions; it has to subscribe again.
    Renumbered,
}

/// Serves one connection until it ends.
///
/// Not an `async fn` on purpose. An `async fn` keeps every argument for the
/// whole life of its future and also the copy it moves into its body, so the
/// socket alone would be stored twice in every connection's task.
fn serve(
    mut socket: WebSocket,
    state: Arc<AppState>,
    dialect: Dialect,
) -> impl Future<Output = ()> + Send {
    let mut session = Session::new(state.clone(), dialect);
    async move {
        state.connections.fetch_add(1, Ordering::Relaxed);
        tracing::debug!(sid = session.conn.get(), subject = ?session.subject(), "connected");

        let end = run(&mut socket, &mut session).await;

        let close = match end {
            End::SlowConsumer => Some((CLOSE_POLICY_VIOLATION, "slow consumer")),
            End::TokenExpired => Some((CLOSE_POLICY_VIOLATION, "token expired")),
            End::Shutdown => Some((CLOSE_GOING_AWAY, "server shutting down")),
            End::Refused(because) => Some(because.close()),
            End::Renumbered => Some(match session.dialect {
                Dialect::Native(_) => (CLOSE_SERVICE_RESTART, "channel renumbered"),
                Dialect::Pusher(_) => (pusher::CLOSE_RECONNECT, "channel renumbered"),
            }),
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
            let _ =
                tokio::time::timeout(CLOSE_TIMEOUT, socket.send(Message::Close(Some(frame)))).await;
        }
        if matches!(end, End::Stalled) {
            state.write_timeouts.fetch_add(1, Ordering::Relaxed);
        }

        session.release();
        state.connections.fetch_sub(1, Ordering::Relaxed);
        tracing::debug!(sid = session.conn.get(), "disconnected");
    }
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
    // A connection must not outlive the token that authorized it.
    let token_ttl = session.token_ttl();
    let ended = async move {
        let token_expired = async {
            match token_ttl {
                Some(ttl) => tokio::time::sleep(ttl).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            () = token_expired => End::TokenExpired,
            _ = shutdown.changed() => End::Shutdown,
        }
    };
    tokio::pin!(ended);
    // Notified whenever one of this connection's channels has a new frame.
    let wake = session.wake.clone();

    let (greeting, mut refused) = match session.greeting() {
        Ok(frame) => (frame, None),
        Err(refusal) => (refusal.frame, Some(refusal.because)),
    };
    // One write call site for everything, the greeting included: each one
    // would add its own state to the memory every connection holds.
    let mut outbound = vec![Message::Text(greeting)];
    loop {
        if !outbound.is_empty() {
            let sent = write(socket, outbound.into_iter(), ended.as_mut(), write_timeout);
            if let Err(end) = sent.await {
                return end;
            }
        }
        if let Some(because) = refused.take() {
            return End::Refused(because);
        }
        outbound = tokio::select! {
            end = &mut ended => return end,
            incoming = socket.recv() => {
                alive = true;
                let replies = match incoming {
                    Some(Ok(Message::Text(text))) => match session.handle(text.as_str()) {
                        Handled::Now(replies) => replies,
                        // Boxed, so that a connection carries the wait's
                        // state only while it waits.
                        #[cfg(feature = "redis")]
                        Handled::Later(waiting) => Box::pin(waiting.finish(session)).await,
                    },
                    Some(Ok(Message::Binary(_))) => session.refuse_binary(),
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => Vec::new(),
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return End::PeerGone,
                };
                replies.into_iter().map(Message::Text).collect()
            }
            () = wake.notified() => match session.collect() {
                Ok(batch) => batch,
                Err(DrainError::Lagged) => return End::SlowConsumer,
                Err(DrainError::Renumbered) => return End::Renumbered,
            },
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
///
/// Like [`serve`], not an `async fn`, so that the arguments are stored once.
// The lint asks for exactly the `async fn` this is avoiding.
#[allow(clippy::manual_async_fn)]
fn write<'a, E>(
    socket: &'a mut WebSocket,
    mut messages: std::vec::IntoIter<Message>,
    mut ended: Pin<&'a mut E>,
    limit: Duration,
) -> impl Future<Output = Result<(), End>> + Send + 'a
where
    E: Future<Output = End> + Send,
{
    async move {
        /// Runs one part of the write, which finishes at once on a healthy
        /// socket. A macro and not a function taking the part as a future,
        /// for the same reason: the future would be stored twice.
        macro_rules! bounded {
            ($part:expr) => {
                tokio::select! {
                    // In this order a part that does not block costs nothing
                    // more: the other branches are reached only while the
                    // socket is not taking data.
                    biased;
                    // An error includes a write buffer over its ceiling.
                    done = $part => done.map_err(|_: axum::Error| End::PeerGone),
                    end = ended.as_mut() => Err(end),
                    // Boxed so that the timer costs a connection memory only
                    // while its write is blocked, not for its whole life.
                    () = async { Box::pin(tokio::time::sleep(limit)).await } => Err(End::Stalled),
                }
            };
        }

        // Nothing is written once the connection has been told to end.
        let ended_now = std::future::poll_fn(|cx| Poll::Ready(ended.as_mut().poll(cx))).await;
        if let Poll::Ready(end) = ended_now {
            return Err(end);
        }
        // `by_ref`, because a loop over the iterator itself would move it
        // into a second copy.
        for message in messages.by_ref() {
            // Buffers the frame. It waits only if the buffer is full and the
            // socket is not taking it.
            bounded!(socket.feed(message))?;
        }
        bounded!(socket.flush())
    }
}

/// What handling a client frame came to.
pub(crate) enum Handled {
    /// The frames to send back.
    Now(Vec<Frame>),
    /// A Pusher presence subscription that has to wait for the cluster.
    #[cfg(feature = "redis")]
    Later(Box<pusher::socket::ClusterJoin>),
}

/// Why a connection could not be subscribed to a channel.
pub(crate) enum JoinError {
    /// The connection already has `--max-subscriptions` subscriptions.
    TooManySubscriptions,
    /// The server already holds `--max-channels` channels.
    TooManyChannels,
}

/// A subscription that is now in place.
pub(crate) struct Joined {
    /// Sequence number of the channel's latest message.
    pub(crate) seq: u64,
    /// The epoch of the channel's sequence numbers.
    pub(crate) epoch: u64,
    /// The channel's retained last message. `None` if there is none, if the
    /// connection was subscribed already, or if it resumed.
    pub(crate) last: Option<Frame>,
    /// Whether the connection was subscribed already.
    pub(crate) already: bool,
    /// Whether the connection asked to resume and is being given exactly
    /// what it missed.
    pub(crate) recovered: bool,
}

/// Per-connection state: identity, protocol and current subscriptions.
pub(crate) struct Session {
    pub(crate) state: Arc<AppState>,
    pub(crate) conn: ConnId,
    pub(crate) dialect: Dialect,
    /// A list, not a map: a connection has few subscriptions, every one of
    /// them is visited whenever the connection is woken, and an empty list
    /// costs an idle connection nothing.
    subscriptions: Vec<Subscription<Published>>,
    /// Shared by all the subscriptions: the hub notifies it after a publish
    /// to any of their channels.
    wake: Arc<Notify>,
}

impl Session {
    fn new(state: Arc<AppState>, mut dialect: Dialect) -> Self {
        let conn = state.hub.next_conn_id();
        if let Dialect::Pusher(client) = &mut dialect {
            pusher::socket::admit(&state, conn, client);
        }
        Self {
            conn,
            dialect,
            subscriptions: Vec::new(),
            wake: Arc::new(Notify::new()),
            state,
        }
    }

    /// Who the connection's token says it is, for logs.
    fn subject(&self) -> Option<&str> {
        match &self.dialect {
            Dialect::Native(grant) => grant.subject.as_deref(),
            Dialect::Pusher(_) => None,
        }
    }

    /// Time until the connection's token expires, if it has one that does.
    fn token_ttl(&self) -> Option<Duration> {
        match &self.dialect {
            Dialect::Native(grant) => grant.expires_in(),
            Dialect::Pusher(_) => None,
        }
    }

    /// The first frame on the connection, or the refusal that ends it.
    fn greeting(&self) -> Result<Frame, Refusal> {
        match &self.dialect {
            Dialect::Native(_) => Ok(native::hello(self)),
            Dialect::Pusher(client) => pusher::socket::greeting(self, client),
        }
    }

    /// Handles one client text frame.
    fn handle(&mut self, text: &str) -> Handled {
        match self.dialect {
            Dialect::Native(_) => Handled::Now(native::handle(self, text)),
            Dialect::Pusher(_) => pusher::socket::handle(self, text),
        }
    }

    /// Answers a binary frame, which neither protocol uses.
    fn refuse_binary(&self) -> Vec<Frame> {
        match self.dialect {
            Dialect::Native(_) => vec![native::binary_refused()],
            Dialect::Pusher(_) => vec![pusher::socket::binary_refused()],
        }
    }

    /// Subscribes the connection to the hub channel called `key`. Doing so
    /// again changes nothing: frames still waiting for the connection arrive
    /// as usual. A channel that does not exist yet is only created while the
    /// server holds fewer than `max_channels`. With `resume`, the
    /// subscription picks up after the message named there, if the channel
    /// still has everything since.
    pub(crate) fn join(
        &mut self,
        key: &str,
        max_channels: usize,
        resume: Option<Resume>,
    ) -> Result<Joined, JoinError> {
        if let Some(existing) = self.position(key) {
            let subscription = &self.subscriptions[existing];
            return Ok(Joined {
                seq: subscription.head(),
                epoch: subscription.epoch(),
                last: None,
                already: true,
                recovered: false,
            });
        }
        if self.subscriptions.len() >= self.state.config.max_subscriptions {
            return Err(JoinError::TooManySubscriptions);
        }
        let subscribing =
            self.state
                .hub
                .subscribe_within(key, self.conn, &self.wake, max_channels, resume);
        let (subscription, subscribed) = match subscribing {
            Ok(subscribed) => subscribed,
            Err(HubError::ChannelLimit) => return Err(JoinError::TooManyChannels),
            // Ruled out by the check above; nothing to change if not.
            Err(HubError::AlreadySubscribed) => {
                return Ok(Joined {
                    seq: 0,
                    epoch: 0,
                    last: None,
                    already: true,
                    recovered: false,
                });
            }
        };
        self.subscriptions.push(subscription);
        // The subscription starts after `seq`, so the retained frame, which
        // is `seq` itself, is for the caller to send first; everything later
        // follows it through `collect`.
        Ok(Joined {
            seq: subscribed.seq,
            epoch: subscribed.epoch,
            recovered: subscribed.recovered,
            last: subscribed
                .last
                .filter(|published| !self.is_excluded_from(published))
                .map(|published| published.text),
            already: false,
        })
    }

    /// Ends the subscription to the hub channel called `key`, if there is one.
    pub(crate) fn leave(&mut self, key: &str) {
        if let Some(existing) = self.position(key) {
            let subscription = self.subscriptions.swap_remove(existing);
            self.state.hub.unsubscribe(subscription);
        }
    }

    /// Reads what the connection's channels hold for it since last time.
    ///
    /// Each channel gives up to [`FRAMES_PER_TURN`] frames, so a burst is
    /// written in one flush without one busy channel holding up the others.
    /// `Lagged` means the slow-consumer policy is to disconnect and this
    /// connection has lost frames.
    fn collect(&mut self) -> Result<Vec<Message>, DrainError> {
        let mut batch = Vec::new();
        let mut more = false;
        let me = self.excluded_as();
        // Pusher clients never see sequence numbers, so a channel whose
        // numbering started over is no reason to disconnect them.
        let numbers_matter = matches!(self.dialect, Dialect::Native(_));
        for subscription in &mut self.subscriptions {
            let mut push = |published: Published| {
                // A publisher may ask that one connection, its own, does not
                // get the message back.
                if published.except.is_none() || published.except != me {
                    batch.push(Message::Text(published.text));
                }
            };
            let hub = &self.state.hub;
            more |= match hub.drain(subscription, FRAMES_PER_TURN, &mut push) {
                // A presence channel's member list is not true across a
                // renumbering; the client reconnects for a fresh one.
                Err(DrainError::Renumbered)
                    if !numbers_matter && !subscription.requires_every_frame() =>
                {
                    hub.rebase(subscription);
                    hub.drain(subscription, FRAMES_PER_TURN, &mut push)?
                }
                drained => drained?,
            };
        }
        if more {
            // Come back for the rest after this batch has been written.
            self.wake.notify_one();
        }
        Ok(batch)
    }

    fn position(&self, key: &str) -> Option<usize> {
        self.subscriptions
            .iter()
            .position(|subscription| subscription.channel() == key)
    }

    /// Whether the publisher of `published` asked that this connection does
    /// not get it.
    fn is_excluded_from(&self, published: &Published) -> bool {
        published.except.is_some() && published.except == self.excluded_as()
    }

    /// The number a publisher uses to keep a message from this connection,
    /// if its protocol has such a thing.
    fn excluded_as(&self) -> Option<u64> {
        match &self.dialect {
            Dialect::Native(_) => None,
            Dialect::Pusher(client) => Some(client.socket),
        }
    }

    /// Whether the connection is subscribed to the hub channel called `key`.
    pub(crate) fn is_subscribed(&self, key: &str) -> bool {
        self.position(key).is_some()
    }

    /// Moves the subscription to the hub channel called `key` past message
    /// `seq` of `epoch`; see [`Subscription::skip_to`].
    #[cfg(feature = "redis")]
    pub(crate) fn skip_to(&mut self, key: &str, epoch: u64, seq: u64) {
        if let Some(existing) = self.position(key) {
            self.subscriptions[existing].skip_to(epoch, seq);
        }
    }

    /// Makes the hub channel called `key`, which the connection is subscribed
    /// to, deliver every frame or disconnect a subscriber that fell behind;
    /// see [`Subscription::require_every_frame`].
    pub(crate) fn require_every_frame(&self, key: &str) {
        if let Some(existing) = self.position(key) {
            self.subscriptions[existing].require_every_frame();
        }
    }

    /// Drops every subscription held by this connection.
    fn release(&mut self) {
        let pusher = matches!(self.dialect, Dialect::Pusher(_));
        for subscription in self.subscriptions.drain(..) {
            if pusher {
                pusher::socket::release(&self.state, self.conn, subscription.channel());
            }
            self.state.hub.unsubscribe(subscription);
        }
        if let Dialect::Pusher(_) = self.dialect {
            self.state
                .pusher_connections
                .fetch_sub(1, Ordering::Relaxed);
        }
    }
}
