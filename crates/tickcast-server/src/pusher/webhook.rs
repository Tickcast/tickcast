//! Pusher webhooks: POST requests to the application's backend saying that
//! a channel was occupied or vacated, a member was added or removed, a
//! client sent a client event, or a client met an empty cache channel.
//!
//! The body is `{"time_ms": ..., "events": [...]}`, signed like Pusher signs
//! it: `X-Pusher-Key` names the application key and `X-Pusher-Signature` is
//! the hex HMAC-SHA256 of the body under the application secret, so Pusher's
//! server libraries verify it unchanged.
//!
//! Connections only queue what happened. One task, [`run`], sends it: up to
//! [`IN_FLIGHT`] requests at a time, each retried with backoff for
//! [`RETRY_FOR`] while the receiver fails, as Pusher does.
//!
//! Anonymous clients can cause webhooks by subscribing, so everything
//! waiting is bounded. Events waiting are capped by
//! `--pusher-webhook-backlog` and [`MAX_WAITING_BYTES`]; the kinds any client
//! can cause (occupancy and cache misses) may take only half the backlog, so
//! they never crowd out member and client events. Delayed checks are capped
//! by the backlog as well, and a channel has at most one waiting; past the
//! cap an event is sent without its delay.
//!
//! `channel_vacated` and `member_removed` wait `--pusher-webhook-delay-ms`
//! first. A channel occupied again, or a user back on this server, within
//! that time cancels both events, so a page reload sends nothing. In a
//! cluster a user may come back on another server instead; Redis is then
//! asked whether the user is still away before `member_removed` is sent, and
//! the other server will have sent a second `member_added`.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use futures_util::stream::{FuturesUnordered, StreamExt};
use futures_util::FutureExt;
use serde::Serialize;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use crate::config::{Config, WebhookEvent as Kind};
use crate::state::AppState;

/// Requests to the receiver in flight at once.
pub(crate) const IN_FLIGHT: usize = 8;
/// Most events in one request with `--pusher-webhook-batch`.
const BATCH: usize = 100;
/// How long a request is retried while the receiver fails.
const RETRY_FOR: Duration = Duration::from_secs(300);
const FIRST_RETRY: Duration = Duration::from_secs(1);
const LONGEST_RETRY: Duration = Duration::from_secs(60);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// At most one `cache_miss` per channel in this time: a crowd subscribing
/// to an empty cache channel at once is one miss.
const CACHE_MISS_EVERY: Duration = Duration::from_secs(1);
/// Delayed checks due this close together run together, so that a
/// connection leaving many channels makes one batch.
const COALESCE: Duration = Duration::from_millis(10);
/// Most bytes of events waiting to be sent. A client event carries up to
/// 10 KB of data, so the count of events alone would allow a lot.
pub(crate) const MAX_WAITING_BYTES: usize = 32 << 20;
/// Room an event takes besides its strings.
const EVENT_OVERHEAD_BYTES: usize = 96;

/// One webhook event, as it appears in `events`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "name", rename_all = "snake_case")]
pub(crate) enum Hook {
    ChannelOccupied {
        channel: Box<str>,
    },
    ChannelVacated {
        channel: Box<str>,
    },
    MemberAdded {
        channel: Box<str>,
        user_id: Box<str>,
    },
    MemberRemoved {
        channel: Box<str>,
        user_id: Box<str>,
    },
    ClientEvent {
        channel: Box<str>,
        event: Box<str>,
        /// The event's data as the client sent it: a string, or JSON text.
        data: String,
        socket_id: String,
        /// The sender, on a presence channel.
        #[serde(skip_serializing_if = "Option::is_none")]
        user_id: Option<Box<str>>,
    },
    CacheMiss {
        channel: Box<str>,
    },
}

impl Hook {
    fn kind(&self) -> Kind {
        match self {
            Self::ChannelOccupied { .. } => Kind::ChannelOccupied,
            Self::ChannelVacated { .. } => Kind::ChannelVacated,
            Self::MemberAdded { .. } => Kind::MemberAdded,
            Self::MemberRemoved { .. } => Kind::MemberRemoved,
            Self::ClientEvent { .. } => Kind::ClientEvent,
            Self::CacheMiss { .. } => Kind::CacheMiss,
        }
    }

    /// Whether any client can cause it, without a signature from the
    /// application's backend.
    fn is_anonymous(&self) -> bool {
        matches!(
            self,
            Self::ChannelOccupied { .. } | Self::ChannelVacated { .. } | Self::CacheMiss { .. }
        )
    }

    /// Roughly the memory it takes while it waits.
    fn bytes(&self) -> usize {
        EVENT_OVERHEAD_BYTES
            + match self {
                Self::ChannelOccupied { channel }
                | Self::ChannelVacated { channel }
                | Self::CacheMiss { channel } => channel.len(),
                Self::MemberAdded { channel, user_id }
                | Self::MemberRemoved { channel, user_id } => channel.len() + user_id.len(),
                Self::ClientEvent {
                    channel,
                    event,
                    data,
                    socket_id,
                    user_id,
                } => {
                    channel.len()
                        + event.len()
                        + data.len()
                        + socket_id.len()
                        + user_id.as_ref().map_or(0, |user| user.len())
                }
            }
    }
}

#[derive(Serialize)]
struct Payload<'a> {
    time_ms: u64,
    events: &'a [Hook],
}

/// Something to look at again once its time has come.
enum Check {
    /// Sends `channel_vacated` if the channel has stayed empty.
    Vacated { key: Box<str>, channel: Box<str> },
    /// Sends `member_removed` if the user is still away.
    Removed {
        key: Box<str>,
        channel: Box<str>,
        user_id: Box<str>,
        generation: u64,
    },
    /// Lets the channel `key` send `cache_miss` again.
    CacheMissOver { key: Box<str> },
}

/// What a check found.
enum Found {
    Nothing,
    Send(Hook),
    /// Not yet: look again then.
    Again(Instant, Check),
}

enum Msg {
    Send(Hook),
    Later(Instant, Check),
    /// Sends everything waiting now, delays included, then answers.
    Finish(oneshot::Sender<()>),
}

/// This server's subscribers of one channel, for occupancy events.
struct Occupancy {
    subscribers: usize,
    /// When `channel_vacated` is due, while the channel is empty.
    vacate_at: Option<Instant>,
    /// Whether a check of this channel is waiting; there is at most one.
    check_waiting: bool,
}

/// The webhooks of the Pusher application, with `--pusher-webhook-url`.
pub(crate) struct Webhooks {
    url: String,
    wanted: Vec<Kind>,
    batch: bool,
    backlog: usize,
    delay: Duration,
    queue: mpsc::UnboundedSender<Msg>,
    /// Taken by [`run`].
    receiver: Mutex<Option<mpsc::UnboundedReceiver<Msg>>>,
    /// Events, of every kind and of the anonymous kinds, and their bytes,
    /// queued and not yet in a request.
    waiting: AtomicUsize,
    waiting_anonymous: AtomicUsize,
    waiting_bytes: AtomicUsize,
    /// Delayed checks not yet done.
    checks: AtomicUsize,
    /// Set by [`Webhooks::finish`]: nothing waits for its delay any more.
    finishing: AtomicBool,
    /// Numbers the removals, so that one cancelled and made again is told
    /// apart from the first.
    generation: AtomicU64,
    occupancy: DashMap<Box<str>, Occupancy>,
    /// Users whose `member_removed` waits, by hub channel and user id.
    removals: DashMap<(Box<str>, Box<str>), u64>,
    /// Channels that sent `cache_miss` in the last [`CACHE_MISS_EVERY`].
    cache_missed: DashMap<Box<str>, ()>,
    sent: AtomicU64,
    failed: AtomicU64,
    dropped: AtomicU64,
}

impl Webhooks {
    /// The webhooks `config` asks for, if it names a URL.
    pub(crate) fn from_config(config: &Config) -> Option<Self> {
        let url = config.pusher_webhook_url.clone()?;
        let (queue, receiver) = mpsc::unbounded_channel();
        Some(Self {
            url,
            wanted: config.webhook_events(),
            batch: config.pusher_webhook_batch,
            backlog: config.pusher_webhook_backlog,
            delay: Duration::from_millis(config.pusher_webhook_delay_ms),
            queue,
            receiver: Mutex::new(Some(receiver)),
            waiting: AtomicUsize::new(0),
            waiting_anonymous: AtomicUsize::new(0),
            waiting_bytes: AtomicUsize::new(0),
            checks: AtomicUsize::new(0),
            finishing: AtomicBool::new(false),
            generation: AtomicU64::new(0),
            occupancy: DashMap::new(),
            removals: DashMap::new(),
            cache_missed: DashMap::new(),
            sent: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
        })
    }

    fn wants(&self, kind: Kind) -> bool {
        self.wanted.contains(&kind)
    }

    /// Whether there is anything to track: the sending task may have
    /// stopped, and then nothing must pile up.
    fn tracks(&self, kinds: &[Kind]) -> bool {
        kinds.iter().any(|kind| self.wants(*kind)) && !self.queue.is_closed()
    }

    /// Counts `event` as waiting if it is wanted and there is room for it.
    fn admit(&self, event: &Hook) -> bool {
        if !self.wants(event.kind()) {
            return false;
        }
        let bytes = event.bytes();
        let anonymous = event.is_anonymous();
        let mut room = self.waiting.fetch_add(1, Ordering::Relaxed) < self.backlog;
        let counted_anonymous = room && anonymous;
        if counted_anonymous {
            room = self.waiting_anonymous.fetch_add(1, Ordering::Relaxed) < self.backlog / 2;
        }
        let counted_bytes = room;
        if counted_bytes {
            room =
                self.waiting_bytes.fetch_add(bytes, Ordering::Relaxed) + bytes <= MAX_WAITING_BYTES;
        }
        if !room {
            self.waiting.fetch_sub(1, Ordering::Relaxed);
            if counted_anonymous {
                self.waiting_anonymous.fetch_sub(1, Ordering::Relaxed);
            }
            if counted_bytes {
                self.waiting_bytes.fetch_sub(bytes, Ordering::Relaxed);
            }
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
        room
    }

    /// Stops counting an event [`Webhooks::admit`] let in as waiting.
    fn release(&self, event: &Hook) {
        self.waiting.fetch_sub(1, Ordering::Relaxed);
        if event.is_anonymous() {
            self.waiting_anonymous.fetch_sub(1, Ordering::Relaxed);
        }
        self.waiting_bytes
            .fetch_sub(event.bytes(), Ordering::Relaxed);
    }

    /// Queues `event` if it is wanted and the backlog has room.
    fn send(&self, event: Hook) {
        if !self.admit(&event) {
            return;
        }
        if let Err(mpsc::error::SendError(Msg::Send(event))) = self.queue.send(Msg::Send(event)) {
            self.release(&event);
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Schedules `check` after `after`; `false` if too many checks wait.
    fn later(&self, after: Duration, check: Check) -> bool {
        if self.checks.fetch_add(1, Ordering::Relaxed) >= self.backlog
            || self
                .queue
                .send(Msg::Later(Instant::now() + after, check))
                .is_err()
        {
            self.checks.fetch_sub(1, Ordering::Relaxed);
            return false;
        }
        true
    }

    /// Reports the channel `key` occupied: here, or on a cluster's first
    /// server with subscribers. Called under the channel's entry lock, so
    /// that the cluster hears of this server's changes in their order.
    fn occupied(&self, state: &AppState, key: &str, channel: &str) {
        #[cfg(feature = "redis")]
        if let Some(cluster) = state.cluster.get() {
            cluster.presence.occupy(key, channel);
            return;
        }
        let _ = (state, key);
        self.send(Hook::ChannelOccupied {
            channel: channel.into(),
        });
    }

    /// Reports the channel `key` vacated: the event to send, or nothing in
    /// a cluster, where the last server with subscribers sends it. Called
    /// under the channel's entry lock, like [`Webhooks::occupied`].
    fn vacated(&self, state: &AppState, key: &str, channel: &str) -> Option<Hook> {
        #[cfg(feature = "redis")]
        if let Some(cluster) = state.cluster.get() {
            cluster.presence.vacate(key, channel);
            return None;
        }
        let _ = (state, key);
        Some(Hook::ChannelVacated {
            channel: channel.into(),
        })
    }

    /// Sends `channel_occupied` or `channel_vacated` for a change the
    /// cluster found.
    #[cfg(feature = "redis")]
    pub(crate) fn report_occupancy(&self, channel: &str, occupied: bool) {
        let channel = channel.into();
        self.send(if occupied {
            Hook::ChannelOccupied { channel }
        } else {
            Hook::ChannelVacated { channel }
        });
    }

    /// The hub channels this server has subscribers on, or had within the
    /// delay.
    #[cfg(feature = "redis")]
    pub(crate) fn occupied_keys(&self) -> Vec<Box<str>> {
        self.occupancy
            .iter()
            .map(|entry| entry.key().clone())
            .collect()
    }

    /// Whether channel occupancy is reported.
    #[cfg(feature = "redis")]
    pub(crate) fn tracks_occupancy(&self) -> bool {
        self.tracks(&[Kind::ChannelOccupied, Kind::ChannelVacated])
    }

    /// A connection subscribed to the channel `channel`, hub name `key`.
    pub(crate) fn subscribed(&self, state: &AppState, key: &str, channel: &str) {
        if !self.tracks(&[Kind::ChannelOccupied, Kind::ChannelVacated]) {
            return;
        }
        let mut occupancy = self.occupancy.entry(key.into()).or_insert(Occupancy {
            subscribers: 0,
            vacate_at: None,
            check_waiting: false,
        });
        occupancy.subscribers += 1;
        // Back within the delay: the channel was never reported empty.
        if occupancy.subscribers == 1 && occupancy.vacate_at.take().is_none() {
            self.occupied(state, key, channel);
        }
    }

    /// A connection's subscription to the channel `key` ended.
    pub(crate) fn unsubscribed(&self, state: &AppState, key: &str, channel: &str) {
        if !self.tracks(&[Kind::ChannelOccupied, Kind::ChannelVacated]) {
            return;
        }
        let Some(mut occupancy) = self.occupancy.get_mut(key) else {
            return;
        };
        occupancy.subscribers = occupancy.subscribers.saturating_sub(1);
        if occupancy.subscribers > 0 {
            return;
        }
        occupancy.vacate_at = Some(Instant::now() + self.delay);
        // A check waiting already finds the new time when it runs.
        if occupancy.check_waiting {
            return;
        }
        let check = Check::Vacated {
            key: key.into(),
            channel: channel.into(),
        };
        if self.later(self.delay, check) {
            occupancy.check_waiting = true;
            return;
        }
        // Too many checks wait: reported now, without the delay.
        drop(occupancy);
        let mut vacated = None;
        if let Entry::Occupied(entry) = self.occupancy.entry(key.into()) {
            if entry.get().subscribers == 0 {
                vacated = self.vacated(state, key, channel);
                entry.remove();
            }
        }
        if let Some(event) = vacated {
            self.send(event);
        }
    }

    /// A user new to the presence channel `key` joined it.
    pub(crate) fn member_added(&self, key: &str, channel: &str, user_id: &str) {
        if !self.tracks(&[Kind::MemberAdded, Kind::MemberRemoved]) {
            return;
        }
        // Back within the delay: the user was never reported gone.
        if self
            .removals
            .remove(&(key.into(), user_id.into()))
            .is_some()
        {
            return;
        }
        self.send(Hook::MemberAdded {
            channel: channel.into(),
            user_id: user_id.into(),
        });
    }

    /// A user's last connection left the presence channel `key`.
    pub(crate) fn member_removed(&self, key: &str, channel: &str, user_id: &str) {
        if !self.tracks(&[Kind::MemberAdded, Kind::MemberRemoved]) {
            return;
        }
        let generation = self.generation.fetch_add(1, Ordering::Relaxed);
        let pending = (Box::<str>::from(key), Box::<str>::from(user_id));
        self.removals.insert(pending.clone(), generation);
        let check = Check::Removed {
            key: key.into(),
            channel: channel.into(),
            user_id: user_id.into(),
            generation,
        };
        if !self.later(self.delay, check) {
            // Too many checks wait: reported now, without the delay.
            self.removals
                .remove_if(&pending, |_, waiting| *waiting == generation);
            self.send(Hook::MemberRemoved {
                channel: channel.into(),
                user_id: user_id.into(),
            });
        }
    }

    /// A client event a client of this server sent.
    pub(crate) fn client_event(
        &self,
        channel: &str,
        event: &str,
        data: &str,
        socket_id: String,
        user_id: Option<&str>,
    ) {
        if !self.wants(Kind::ClientEvent) {
            return;
        }
        self.send(Hook::ClientEvent {
            channel: channel.into(),
            event: event.into(),
            data: data.to_owned(),
            socket_id,
            user_id: user_id.map(Into::into),
        });
    }

    /// A client subscribed to the cache channel `key`, which had no event.
    pub(crate) fn cache_miss(&self, key: &str, channel: &str) {
        if !self.tracks(&[Kind::CacheMiss]) || self.cache_missed.insert(key.into(), ()).is_some() {
            return;
        }
        self.send(Hook::CacheMiss {
            channel: channel.into(),
        });
        if !self.later(CACHE_MISS_EVERY, Check::CacheMissOver { key: key.into() }) {
            // Nothing would let the channel miss again.
            self.cache_missed.remove(key);
        }
    }

    /// Sends what is waiting, delayed events included, and returns once it
    /// is sent or given up on. For shutdown, after the last connection.
    pub(crate) async fn finish(&self) {
        self.finishing.store(true, Ordering::Relaxed);
        let (done, finished) = oneshot::channel();
        if self.queue.send(Msg::Finish(done)).is_ok() {
            let _ = finished.await;
        }
    }

    /// Events the receiver acknowledged.
    pub(crate) fn sent(&self) -> u64 {
        self.sent.load(Ordering::Relaxed)
    }

    /// Events given up on after [`RETRY_FOR`] of failures.
    pub(crate) fn failed(&self) -> u64 {
        self.failed.load(Ordering::Relaxed)
    }

    /// Events dropped because the backlog was full.
    pub(crate) fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

type Pending<'a> = Pin<Box<dyn Future<Output = Found> + Send + 'a>>;

/// Delayed checks in time order.
#[derive(Default)]
struct Timers {
    due: BinaryHeap<Reverse<(Instant, u64)>>,
    checks: HashMap<u64, Check>,
    next: u64,
}

impl Timers {
    fn push(&mut self, at: Instant, check: Check) {
        self.due.push(Reverse((at, self.next)));
        self.checks.insert(self.next, check);
        self.next += 1;
    }

    fn first(&self) -> Option<Instant> {
        self.due.peek().map(|Reverse((at, _))| *at)
    }

    /// The next check due by `now`.
    fn pop_due(&mut self, now: Instant) -> Option<Check> {
        let Reverse((at, id)) = *self.due.peek()?;
        if at > now {
            return None;
        }
        self.due.pop();
        self.checks.remove(&id)
    }
}

/// Sends the application's webhooks until [`Webhooks::finish`] is called.
pub(crate) async fn run(state: Arc<AppState>) {
    let Some(app) = state.pusher.as_ref() else {
        return;
    };
    let Some(hooks) = app.webhooks.as_ref() else {
        return;
    };
    let receiver = hooks
        .receiver
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    let Some(mut receiver) = receiver else {
        return;
    };
    let client = match reqwest::Client::builder()
        .timeout(REQUEST_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .build()
    {
        Ok(client) => client,
        Err(error) => {
            // Dropping the receiver closes the queue, so the hooks stop
            // tracking anything.
            tracing::error!(error = %error.without_url(), "cannot send Pusher webhooks");
            return;
        }
    };

    let mut ready: VecDeque<Hook> = VecDeque::new();
    let mut timers = Timers::default();
    let mut checking: FuturesUnordered<Pending<'_>> = FuturesUnordered::new();
    let mut in_flight = FuturesUnordered::new();
    let mut finishing: Option<oneshot::Sender<()>> = None;
    loop {
        while in_flight.len() < IN_FLIGHT && !ready.is_empty() {
            let take = if hooks.batch {
                ready.len().min(BATCH)
            } else {
                1
            };
            let events: Vec<Hook> = ready.drain(..take).collect();
            for event in &events {
                hooks.release(event);
            }
            in_flight.push(deliver(&client, app, hooks, events));
        }
        if finishing.is_some() {
            // Shutting down: nothing waits any longer.
            let far = Instant::now() + Duration::from_secs(86_400 * 365);
            while let Some(check) = timers.pop_due(far) {
                checking.push(look_again(&state, hooks, check));
            }
            if ready.is_empty() && in_flight.is_empty() && checking.is_empty() {
                if let Some(done) = finishing.take() {
                    let _ = done.send(());
                }
                return;
            }
        }
        let due = timers.first();
        tokio::select! {
            msg = receiver.recv(), if finishing.is_none() => {
                let Some(mut msg) = msg else { return };
                // Everything queued already, so that it can go in one batch.
                loop {
                    match msg {
                        Msg::Send(event) => ready.push_back(event),
                        Msg::Later(at, check) => timers.push(at, check),
                        Msg::Finish(done) => {
                            finishing = Some(done);
                            break;
                        }
                    }
                    match receiver.try_recv() {
                        Ok(next) => msg = next,
                        Err(_) => break,
                    }
                }
            }
            Some(()) = in_flight.next(), if !in_flight.is_empty() => {}
            Some(found) = checking.next(), if !checking.is_empty() => {
                // Every check that is done already, for one batch; straight
                // to the ready queue, as nothing more is read from the
                // channel while finishing.
                let mut found = Some(found);
                while let Some(outcome) = found {
                    match outcome {
                        Found::Again(at, check) => timers.push(at, check),
                        Found::Send(event) => {
                            hooks.checks.fetch_sub(1, Ordering::Relaxed);
                            if hooks.admit(&event) {
                                ready.push_back(event);
                            }
                        }
                        Found::Nothing => {
                            hooks.checks.fetch_sub(1, Ordering::Relaxed);
                        }
                    }
                    found = checking.next().now_or_never().flatten();
                }
            }
            () = sleep_until(due), if due.is_some() => {
                let now = Instant::now() + COALESCE;
                while let Some(check) = timers.pop_due(now) {
                    checking.push(look_again(&state, hooks, check));
                }
            }
        }
    }
}

async fn sleep_until(at: Option<Instant>) {
    if let Some(at) = at {
        tokio::time::sleep_until(at).await;
    }
}

/// Runs a delayed check.
fn look_again<'a>(state: &'a AppState, hooks: &'a Webhooks, check: Check) -> Pending<'a> {
    Box::pin(async move {
        match check {
            Check::Vacated { key, channel } => {
                let finishing = hooks.finishing.load(Ordering::Relaxed);
                let now = Instant::now() + COALESCE;
                // Decided, reported and removed under the entry's lock, so
                // that a subscription cannot slip in between.
                if let Entry::Occupied(entry) = hooks.occupancy.entry(key.clone()) {
                    let occupancy = entry.get();
                    if occupancy.subscribers == 0
                        && occupancy.vacate_at.is_some_and(|at| at <= now || finishing)
                    {
                        let vacated = hooks.vacated(state, &key, &channel);
                        entry.remove();
                        return vacated.map_or(Found::Nothing, Found::Send);
                    }
                }
                let Some(mut occupancy) = hooks.occupancy.get_mut(&key) else {
                    return Found::Nothing;
                };
                match occupancy.vacate_at {
                    // Emptied again since this check was made.
                    Some(at) if occupancy.subscribers == 0 => {
                        drop(occupancy);
                        Found::Again(at, Check::Vacated { key, channel })
                    }
                    // Occupied again: nothing to report.
                    _ => {
                        occupancy.check_waiting = false;
                        Found::Nothing
                    }
                }
            }
            Check::Removed {
                key,
                channel,
                user_id,
                generation,
            } => {
                let pending = (key, user_id);
                let still_away = |hooks: &Webhooks| {
                    hooks.removals.get(&pending).map(|waiting| *waiting) == Some(generation)
                };
                if !still_away(hooks) {
                    return Found::Nothing;
                }
                // The removal stays recorded while Redis is asked, so that a
                // join meanwhile still cancels it.
                if is_member(state, &pending.0, &pending.1).await {
                    hooks
                        .removals
                        .remove_if(&pending, |_, waiting| *waiting == generation);
                    return Found::Nothing;
                }
                if hooks
                    .removals
                    .remove_if(&pending, |_, waiting| *waiting == generation)
                    .is_none()
                {
                    return Found::Nothing;
                }
                let (_, user_id) = pending;
                Found::Send(Hook::MemberRemoved { channel, user_id })
            }
            Check::CacheMissOver { key } => {
                hooks.cache_missed.remove(&key);
                Found::Nothing
            }
        }
    })
}

/// Whether the user is on the presence channel `key` now, on any server.
async fn is_member(state: &AppState, key: &str, user_id: &str) -> bool {
    #[cfg(feature = "redis")]
    if let Some(cluster) = state.cluster.get() {
        // When Redis cannot say, the user is reported gone: a member_removed
        // too many is better than a member who never leaves.
        return crate::cluster::presence::is_member(cluster, key, user_id)
            .await
            .unwrap_or(false);
    }
    state
        .pusher
        .as_ref()
        .is_some_and(|app| app.presence.has_user(key, user_id))
}

/// Sends one request and retries it until the receiver takes it or
/// [`RETRY_FOR`] has passed.
async fn deliver(client: &reqwest::Client, app: &super::App, hooks: &Webhooks, events: Vec<Hook>) {
    let count = u64::try_from(events.len()).unwrap_or(u64::MAX);
    let time_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        });
    let body = match serde_json::to_string(&Payload {
        time_ms,
        events: &events,
    }) {
        Ok(body) => body,
        Err(_) => {
            hooks.failed.fetch_add(count, Ordering::Relaxed);
            return;
        }
    };
    drop(events);
    let signature = app.sign(&body);
    let started = Instant::now();
    let mut wait = FIRST_RETRY;
    loop {
        let sent = client
            .post(&hooks.url)
            .header("content-type", "application/json")
            .header("x-pusher-key", app.key())
            .header("x-pusher-signature", &signature)
            .body(body.clone())
            .send()
            .await;
        // Never the URL: it may carry a token.
        let why = match sent {
            Ok(answer) if answer.status().is_success() => {
                hooks.sent.fetch_add(count, Ordering::Relaxed);
                return;
            }
            Ok(answer) => format!("answered {}", answer.status()),
            Err(error) => error.without_url().to_string(),
        };
        if started.elapsed() + wait > RETRY_FOR {
            tracing::warn!(%why, events = count, "gave up on a Pusher webhook");
            hooks.failed.fetch_add(count, Ordering::Relaxed);
            return;
        }
        tracing::debug!(%why, "Pusher webhook failed; retrying");
        tokio::time::sleep(wait).await;
        wait = (wait * 2).min(LONGEST_RETRY);
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;
    use serde_json::json;

    use super::*;

    fn hooks(extra: &[&str]) -> Webhooks {
        Webhooks::from_config(&config(extra)).expect("a URL is set")
    }

    fn config(extra: &[&str]) -> Config {
        let mut argv = vec![
            "tickcast",
            "--pusher-app-id",
            "app",
            "--pusher-app-key",
            "key",
            "--pusher-app-secret",
            "secret",
            "--pusher-webhook-url",
            "http://receiver/",
        ];
        argv.extend_from_slice(extra);
        Config::parse_from(argv)
    }

    /// A server's state, whose webhooks are tested.
    fn state(extra: &[&str]) -> AppState {
        let (_, shutdown) = tokio::sync::watch::channel(false);
        AppState::new(config(extra), shutdown)
    }

    fn hooks_of(state: &AppState) -> &Webhooks {
        state
            .pusher
            .as_ref()
            .and_then(|app| app.webhooks.as_ref())
            .expect("webhooks are set")
    }

    #[test]
    fn events_are_written_as_pusher_writes_them() {
        let events = [
            Hook::ChannelOccupied {
                channel: "a".into(),
            },
            Hook::MemberRemoved {
                channel: "presence-a".into(),
                user_id: "7".into(),
            },
            Hook::ClientEvent {
                channel: "private-a".into(),
                event: "client-typing".into(),
                data: r#"{"x":1}"#.into(),
                socket_id: "1.2".into(),
                user_id: None,
            },
            Hook::CacheMiss {
                channel: "cache-a".into(),
            },
        ];
        let body = serde_json::to_value(Payload {
            time_ms: 5,
            events: &events,
        })
        .expect("serializes");
        assert_eq!(
            body,
            json!({
                "time_ms": 5,
                "events": [
                    {"name": "channel_occupied", "channel": "a"},
                    {"name": "member_removed", "channel": "presence-a", "user_id": "7"},
                    {"name": "client_event", "channel": "private-a", "event": "client-typing",
                     "data": "{\"x\":1}", "socket_id": "1.2"},
                    {"name": "cache_miss", "channel": "cache-a"},
                ]
            })
        );
    }

    #[test]
    fn events_any_client_can_cause_take_at_most_half_the_backlog() {
        let hooks = hooks(&["--pusher-webhook-backlog", "4"]);
        let occupied = |n: usize| Hook::ChannelOccupied {
            channel: format!("c{n}").into(),
        };
        let added = |n: usize| Hook::MemberAdded {
            channel: "presence-a".into(),
            user_id: n.to_string().into(),
        };
        assert!(hooks.admit(&occupied(1)));
        assert!(hooks.admit(&occupied(2)));
        assert!(!hooks.admit(&occupied(3)), "half of 4 is taken");
        assert!(hooks.admit(&added(1)));
        assert!(hooks.admit(&added(2)));
        assert!(!hooks.admit(&added(3)), "the whole backlog is taken");
        assert_eq!(hooks.dropped(), 2);

        hooks.release(&occupied(1));
        assert!(hooks.admit(&added(3)), "room again");
        assert!(!hooks.admit(&occupied(4)), "the backlog is full again");
        assert_eq!(hooks.waiting.load(Ordering::Relaxed), 4);
        assert_eq!(hooks.waiting_anonymous.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn waiting_events_are_bounded_in_bytes() {
        let hooks = hooks(&["--pusher-webhook-backlog", "1000000"]);
        let big = Hook::ClientEvent {
            channel: "private-a".into(),
            event: "client-big".into(),
            data: "x".repeat(MAX_WAITING_BYTES / 4),
            socket_id: "1.2".into(),
            user_id: None,
        };
        assert!(hooks.admit(&big));
        assert!(hooks.admit(&big));
        assert!(hooks.admit(&big));
        assert!(!hooks.admit(&big), "a fourth would pass the byte limit");
        assert!(hooks.waiting_bytes.load(Ordering::Relaxed) <= MAX_WAITING_BYTES);
    }

    #[tokio::test]
    async fn a_channel_emptied_over_and_over_has_one_check_waiting() {
        let state = state(&[]);
        let hooks = hooks_of(&state);
        for _ in 0..1000 {
            hooks.subscribed(&state, "#app#news", "news");
            hooks.unsubscribed(&state, "#app#news", "news");
        }
        assert_eq!(hooks.checks.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn past_the_cap_on_checks_a_channel_is_reported_vacated_at_once() {
        let state = state(&["--pusher-webhook-backlog", "2"]);
        let hooks = hooks_of(&state);
        for n in 0..3 {
            let (key, channel) = (format!("#app#c{n}"), format!("c{n}"));
            hooks.subscribed(&state, &key, &channel);
            hooks.unsubscribed(&state, &key, &channel);
        }
        assert_eq!(hooks.checks.load(Ordering::Relaxed), 2);
        assert_eq!(hooks.occupancy.len(), 2, "the third is reported, not kept");
    }
}
