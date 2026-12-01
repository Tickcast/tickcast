use std::collections::hash_map::RandomState;
use std::collections::{HashMap, VecDeque};
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::{Duration, Instant};

use dashmap::DashMap;
use tokio::sync::Notify;

use crate::stats::{Stats, StatsSnapshot};

/// Opaque identifier of one client connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ConnId(u64);

impl ConnId {
    /// Numeric value, useful for logs and the `hello` frame.
    pub fn get(self) -> u64 {
        self.0
    }
}

/// What happens to a subscriber that has not kept up with a channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SlowConsumerPolicy {
    /// It loses the frames the channel no longer keeps and carries on from
    /// the oldest one still there.
    #[default]
    Drop,
    /// [`Hub::drain`] reports [`DrainError::Lagged`] so the connection can
    /// be closed.
    Disconnect,
    /// Whenever more than one frame is waiting, it gets only the newest.
    Conflate,
}

/// Hub behaviour knobs.
#[derive(Debug, Clone)]
pub struct HubConfig {
    /// Policy applied to subscribers that fall behind.
    pub slow_consumer: SlowConsumerPolicy,
    /// Keep the last frame of every channel and hand it to new subscribers.
    pub retain_last: bool,
    /// How long a retained frame stays available after it was published.
    /// `None` keeps it until the next publish or a restart.
    pub retain_ttl: Option<Duration>,
    /// Upper bound on channels held in memory.
    pub max_channels: usize,
    /// Most frames a channel keeps for subscribers that have not read them.
    pub buffer_frames: usize,
    /// Longest a channel keeps a frame for subscribers that have not read it.
    pub buffer_age: Duration,
    /// Keep the buffer of a channel that has no subscribers. Off, such a
    /// channel keeps only its last frame, since nobody can be behind on it.
    /// On, a subscriber that comes back within the buffer's limits can
    /// [`Resume`] where it stopped, at the cost of memory for every channel
    /// that is published to.
    pub buffer_unwatched: bool,
    /// Sequence numbers and epochs come from outside, through
    /// [`Hub::publish_sequenced`], as when several servers share them. A
    /// channel this hub creates for a subscriber then has epoch 0, "not
    /// numbered yet", until its first message arrives.
    pub external_sequence: bool,
}

impl Default for HubConfig {
    fn default() -> Self {
        Self {
            slow_consumer: SlowConsumerPolicy::default(),
            retain_last: true,
            retain_ttl: None,
            max_channels: 1_000_000,
            buffer_frames: 256,
            buffer_age: Duration::from_secs(10),
            buffer_unwatched: false,
            external_sequence: false,
        }
    }
}

/// Errors returned by [`Hub::subscribe`].
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum HubError {
    /// The hub already holds `max_channels` channels.
    #[error("channel limit reached")]
    ChannelLimit,
    /// The connection already has a subscription to the channel.
    #[error("already subscribed")]
    AlreadySubscribed,
}

/// Why [`Hub::drain`] cannot carry on with a subscription.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum DrainError {
    /// The subscriber fell too far behind under
    /// [`SlowConsumerPolicy::Disconnect`].
    #[error("subscriber fell behind the channel's buffer")]
    Lagged,
    /// The channel's numbering started over while the subscriber was on it,
    /// so the sequence numbers it has seen mean nothing any more. It has to
    /// subscribe again. Only with [`HubConfig::external_sequence`].
    #[error("the channel's sequence numbers started over")]
    Renumbered,
}

/// Where a subscriber that was here before stopped reading.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Resume {
    /// The [`Subscribed::epoch`] it was given then. Sequence numbers only
    /// mean something within one epoch.
    pub epoch: u64,
    /// Sequence number of the last message it received.
    pub since: u64,
}

/// State of a channel at the moment of a successful [`Hub::subscribe`].
#[derive(Debug)]
pub struct Subscribed<F> {
    /// Sequence number of the latest message published to the channel.
    pub seq: u64,
    /// Identifies this run of the channel's sequence numbers. It changes
    /// when the channel is forgotten and created again, and with every
    /// restart, which are the times the numbers start over. 0 means the
    /// channel is not numbered yet (see [`HubConfig::external_sequence`]); a
    /// subscription under epoch 0 cannot be resumed.
    pub epoch: u64,
    /// The retained last frame, if retention is on and one exists. `None`
    /// when `recovered`: the subscriber is about to read it with the rest.
    pub last: Option<F>,
    /// The subscriber asked to [`Resume`] and the channel still holds every
    /// frame after the one it named, so [`Hub::drain`] hands it exactly what
    /// it missed.
    pub recovered: bool,
}

/// Result of a [`Hub::publish_sequenced`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sequenced {
    /// The message was appended.
    Published(PublishOutcome),
    /// The channel already has this sequence number, or a later one, in
    /// this epoch, and nothing was appended. That is expected for a copy of
    /// a message already received; for a new message it means the numbering
    /// went backwards.
    Held {
        /// The channel's newest sequence number.
        head: u64,
    },
}

/// Result of a [`Hub::publish`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublishOutcome {
    /// Per-channel sequence number assigned to the message. `0` means the
    /// channel had no subscribers and the message was not retained.
    pub seq: u64,
    /// Subscribers the channel had when the message was published.
    pub subscribers: u64,
}

struct Entry<F> {
    frame: F,
    at: Instant,
    /// Whether the frame is kept as the channel's last value once it is the
    /// newest and everyone has read it.
    retained: bool,
}

/// The recent history of a channel.
struct Log<F> {
    /// The run of numbers `head` belongs to.
    epoch: u64,
    /// The first sequence number of that run this hub received.
    start: u64,
    /// Sequence number of the newest frame ever published; 0 before the first.
    head: u64,
    /// The newest frames, oldest first. The last one has sequence `head`.
    frames: VecDeque<Entry<F>>,
    /// Set once the channel has left the registry. Whoever still holds it
    /// must look the name up again instead of using it.
    closed: bool,
}

impl<F> Log<F> {
    /// Sequence number of the oldest frame still kept, or `head + 1` if none.
    fn oldest(&self) -> u64 {
        self.head + 1 - self.frames.len() as u64
    }
}

struct Channel<F> {
    name: Arc<str>,
    /// Copy of `Log::epoch` that subscribers can read without the lock.
    epoch: AtomicU64,
    /// Copy of `Log::head` that subscribers can read without the lock.
    head: AtomicU64,
    log: RwLock<Log<F>>,
    /// Whom to wake after a publish. Lock order: `wakers` before `log`.
    wakers: Mutex<HashMap<ConnId, Arc<Notify>>>,
    /// Set by [`Subscription::require_every_frame`]: no subscriber of the
    /// channel skips a frame, whatever the slow-consumer policy.
    every_frame: AtomicBool,
    stats: Arc<Stats>,
}

// A panic while one of these locks is held cannot leave the data half
// updated in a way that matters more than the panic itself, so a poisoned
// lock is used as it is.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn read<T>(rwlock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    rwlock.read().unwrap_or_else(PoisonError::into_inner)
}

fn write<T>(rwlock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    rwlock.write().unwrap_or_else(PoisonError::into_inner)
}

/// One connection's place in one channel.
///
/// It holds no frames, only the sequence number it has read up to; the
/// frames stay in the channel, shared by every subscriber. Dropping it ends
/// the subscription; [`Hub::unsubscribe`] also frees a channel left unused.
pub struct Subscription<F> {
    channel: Arc<Channel<F>>,
    conn: ConnId,
    /// The epoch `cursor` belongs to.
    epoch: u64,
    /// Sequence number of the last frame handed to the subscriber.
    cursor: u64,
}

impl<F> Subscription<F> {
    /// Name of the channel.
    pub fn channel(&self) -> &str {
        &self.channel.name
    }

    /// Sequence number of the latest message published to the channel.
    pub fn head(&self) -> u64 {
        self.channel.head.load(Ordering::Acquire)
    }

    /// The channel's epoch; see [`Subscribed::epoch`].
    pub fn epoch(&self) -> u64 {
        self.channel.epoch.load(Ordering::Acquire)
    }

    /// Makes every subscriber of this channel, now and later, receive every
    /// frame or nothing: [`Hub::drain`] never conflates on the channel, and
    /// a subscriber that the channel no longer keeps frames for gets
    /// [`DrainError::Lagged`] instead of a gap. For channels whose frames
    /// only make sense together, such as a stream of changes to a list.
    pub fn require_every_frame(&self) {
        self.channel.every_frame.store(true, Ordering::Relaxed);
    }

    /// Whether [`Subscription::require_every_frame`] was set on the channel.
    pub fn requires_every_frame(&self) -> bool {
        self.channel.every_frame.load(Ordering::Relaxed)
    }

    /// Moves the subscription past message `seq` of `epoch`: it will not be
    /// handed that message or any before it, even ones this hub has not
    /// received yet. For a subscriber that was given the channel's state as
    /// of `seq` by other means. A position in another epoch replaces the
    /// subscription's, and a lower one in the same epoch changes nothing.
    pub fn skip_to(&mut self, epoch: u64, seq: u64) {
        if self.epoch == epoch {
            self.cursor = self.cursor.max(seq);
        } else {
            self.epoch = epoch;
            self.cursor = seq;
        }
    }
}

impl<F> Drop for Subscription<F> {
    fn drop(&mut self) {
        if lock(&self.channel.wakers).remove(&self.conn).is_some() {
            self.channel
                .stats
                .subscriptions
                .fetch_sub(1, Ordering::Relaxed);
        }
    }
}

impl<F> std::fmt::Debug for Subscription<F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Subscription")
            .field("channel", &self.channel())
            .field("cursor", &self.cursor)
            .finish()
    }
}

/// Number of independently locked parts of the channel map. A scan locks one
/// part at a time and looking a channel up in that part waits for it, so the
/// parts are kept small: with a million channels each holds about a thousand.
const CHANNEL_SHARDS: usize = 1024;

/// Epochs are sent to clients as JSON numbers, and JavaScript keeps integers
/// exact only up to 53 bits.
const EPOCH_MASK: u64 = (1 << 53) - 1;

/// Channel registry and fan-out engine.
///
/// A publish appends one frame to its channel's log and wakes the channel's
/// subscribers. Each subscriber then reads from the log what it has not seen
/// yet, with [`Hub::drain`]. Nothing is queued per subscriber, so a channel
/// costs the same to publish to whatever the state of its slowest reader,
/// and a subscriber that falls behind finds out when it next reads.
///
/// `F` is the encoded frame. It is cloned once per subscriber that reads it,
/// so it should be a reference-counted buffer.
pub struct Hub<F> {
    channels: DashMap<Arc<str>, Arc<Channel<F>>>,
    config: HubConfig,
    stats: Arc<Stats>,
    next_conn: AtomicU64,
    /// Keyed with random numbers at start, so that no epoch of this run
    /// repeats one of an earlier run.
    epochs: RandomState,
    created: AtomicU64,
}

impl<F: Clone> Hub<F> {
    /// Creates an empty hub.
    pub fn new(config: HubConfig) -> Self {
        Self {
            channels: DashMap::with_shard_amount(CHANNEL_SHARDS),
            config,
            stats: Arc::new(Stats::default()),
            next_conn: AtomicU64::new(1),
            epochs: RandomState::new(),
            created: AtomicU64::new(0),
        }
    }

    /// Allocates an identifier for a new connection.
    pub fn next_conn_id(&self) -> ConnId {
        ConnId(self.next_conn.fetch_add(1, Ordering::Relaxed))
    }

    /// Subscribes `conn` to `channel`, creating the channel if needed.
    ///
    /// `wake` is notified after every publish to the channel; one `Notify`
    /// can serve all the subscriptions of a connection. The subscription
    /// starts after the channel's latest message, which is returned
    /// separately if it is retained.
    pub fn subscribe(
        &self,
        channel: &str,
        conn: ConnId,
        wake: &Arc<Notify>,
    ) -> Result<(Subscription<F>, Subscribed<F>), HubError> {
        self.subscribe_within(channel, conn, wake, self.config.max_channels, None)
    }

    /// Like [`Hub::subscribe`], but a channel that does not exist yet is only
    /// created while the hub holds fewer than `max_channels` channels. A
    /// lower number than [`HubConfig::max_channels`] keeps one kind of
    /// subscriber from using up the room every other kind needs.
    ///
    /// With `resume`, the subscription starts after the message the
    /// subscriber says it last received, if the channel still holds
    /// everything since; [`Subscribed::recovered`] says whether it did.
    pub fn subscribe_within(
        &self,
        channel: &str,
        conn: ConnId,
        wake: &Arc<Notify>,
        max_channels: usize,
        resume: Option<Resume>,
    ) -> Result<(Subscription<F>, Subscribed<F>), HubError> {
        let max_channels = max_channels.min(self.config.max_channels);
        loop {
            let entry = match self.lookup(channel) {
                Some(entry) => entry,
                None if self.channel_count() >= max_channels => {
                    return Err(HubError::ChannelLimit);
                }
                None => self.create(channel),
            };
            let subscribed = {
                let mut wakers = lock(&entry.wakers);
                let log = read(&entry.log);
                if log.closed {
                    continue;
                }
                if wakers.contains_key(&conn) {
                    return Err(HubError::AlreadySubscribed);
                }
                wakers.insert(conn, wake.clone());
                // Recoverable if the numbers are the same run, the subscriber
                // is not ahead of the channel, and nothing after its place
                // has been dropped from the log.
                let cursor = resume
                    .filter(|resume| {
                        resume.epoch == log.epoch
                            && resume.epoch != 0
                            && resume.since <= log.head
                            && resume.since + 1 >= log.oldest()
                    })
                    .map(|resume| resume.since);
                let last = log
                    .frames
                    .back()
                    .filter(|newest| newest.retained && !self.is_expired(newest.at, Instant::now()))
                    .filter(|_| cursor.is_none())
                    .map(|newest| newest.frame.clone());
                let subscribed = Subscribed {
                    seq: log.head,
                    epoch: log.epoch,
                    last,
                    recovered: cursor.is_some(),
                };
                (cursor.unwrap_or(log.head), subscribed)
            };
            let (cursor, subscribed) = subscribed;
            self.stats.subscriptions.fetch_add(1, Ordering::Relaxed);
            if cursor < subscribed.seq {
                // What it missed is in the log; no publish may come to say so.
                wake.notify_one();
            }
            let subscription = Subscription {
                cursor,
                epoch: subscribed.epoch,
                channel: entry,
                conn,
            };
            return Ok((subscription, subscribed));
        }
    }

    /// Ends a subscription and forgets the channel if nothing else uses it.
    pub fn unsubscribe(&self, subscription: Subscription<F>) {
        let channel = subscription.channel.clone();
        drop(subscription);
        let removed = self.channels.remove_if(&*channel.name, |_, current| {
            Arc::ptr_eq(current, &channel) && self.close_if_unused(current)
        });
        if removed.is_some() {
            self.stats.channels.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// Publishes one message to `channel`.
    ///
    /// `encode` receives the sequence number assigned to the message and
    /// returns the frame. It runs once, whatever the number of subscribers.
    /// The message becomes the channel's last value if
    /// [`HubConfig::retain_last`] is on.
    pub fn publish(&self, channel: &str, encode: impl FnOnce(u64) -> F) -> PublishOutcome {
        self.publish_as(channel, self.config.retain_last, encode)
    }

    /// Like [`Hub::publish`], but the message is never kept as the channel's
    /// last value: it reaches whoever is subscribed now and nobody later.
    pub fn publish_transient(
        &self,
        channel: &str,
        encode: impl FnOnce(u64) -> F,
    ) -> PublishOutcome {
        self.publish_as(channel, false, encode)
    }

    fn publish_as(
        &self,
        channel: &str,
        retained: bool,
        encode: impl FnOnce(u64) -> F,
    ) -> PublishOutcome {
        self.append(
            channel,
            retained,
            Duration::ZERO,
            |log| Some(log.head + 1),
            encode,
        )
    }

    /// Publishes a message whose sequence number and epoch were assigned
    /// elsewhere, as when several servers share them; see
    /// [`HubConfig::external_sequence`]. `age` is how long ago it was
    /// published, which counts towards [`HubConfig::retain_ttl`].
    ///
    /// A message whose number the channel already has in this epoch is not
    /// appended; [`Sequenced::Held`] says so, and the caller knows whether
    /// that was a copy or a step backwards. One that skips numbers means
    /// messages were missed on the way here: the channel's log starts again
    /// at it, and subscribers that were behind find, when they read, that
    /// they lost messages. A new epoch starts the log again too; subscribers
    /// that were reading under the old one get [`DrainError::Renumbered`],
    /// except those that subscribed before the channel had any number, which
    /// simply continue under the new one.
    pub fn publish_sequenced(
        &self,
        channel: &str,
        epoch: u64,
        seq: u64,
        retained: bool,
        age: Duration,
        encode: impl FnOnce(u64) -> F,
    ) -> Sequenced {
        if epoch == 0 || seq == 0 {
            return Sequenced::Held { head: 0 };
        }
        let mut held = None;
        let outcome = self.append(
            channel,
            retained,
            age,
            |log| {
                if log.epoch == epoch && seq <= log.head {
                    held = Some(log.head);
                    return None;
                }
                if log.epoch != epoch || seq > log.head + 1 {
                    // The log holds one unbroken run of numbers, so it starts
                    // again at this message.
                    log.epoch = epoch;
                    log.frames.clear();
                    log.head = seq - 1;
                }
                Some(seq)
            },
            encode,
        );
        match held {
            Some(head) => Sequenced::Held { head },
            None => Sequenced::Published(outcome),
        }
    }

    /// Moves `channel`'s numbering forward to `seq` in `epoch` without a
    /// message, as when its newest messages were published while this hub
    /// was not listening and none of them is to be kept. Subscribers that
    /// were behind find that they lost messages; under another epoch, they
    /// get [`DrainError::Renumbered`]. Does nothing to a channel the hub does
    /// not hold, or that is already there.
    pub fn advance(&self, channel: &str, epoch: u64, seq: u64) {
        if epoch == 0 || seq == 0 {
            return;
        }
        let Some(entry) = self.lookup(channel) else {
            return;
        };
        {
            let mut log = write(&entry.log);
            if log.closed || (log.epoch == epoch && seq <= log.head) {
                return;
            }
            if log.epoch != epoch {
                log.epoch = epoch;
                log.start = seq + 1;
                entry.epoch.store(epoch, Ordering::Release);
            }
            log.frames.clear();
            log.head = seq;
            entry.head.store(seq, Ordering::Release);
        }
        for wake in lock(&entry.wakers).values() {
            wake.notify_one();
        }
    }

    /// Lets a subscription that got [`DrainError::Renumbered`] carry on
    /// under the channel's new numbering, from the first message of it the
    /// channel still has. For clients that never see sequence numbers, to
    /// whom a renumbering means nothing.
    pub fn rebase(&self, subscription: &mut Subscription<F>) {
        let log = read(&subscription.channel.log);
        subscription.epoch = log.epoch;
        subscription.cursor = log.start.max(log.oldest()) - 1;
    }

    /// Appends a frame to `channel`. `number` picks its sequence number, and
    /// may change the log to make room for it, or return `None` to append
    /// nothing.
    fn append(
        &self,
        channel: &str,
        retained: bool,
        age: Duration,
        number: impl FnOnce(&mut Log<F>) -> Option<u64>,
        encode: impl FnOnce(u64) -> F,
    ) -> PublishOutcome {
        const NOT_PUBLISHED: PublishOutcome = PublishOutcome {
            seq: 0,
            subscribers: 0,
        };
        self.stats.published.fetch_add(1, Ordering::Relaxed);

        let mut todo = Some((number, encode));
        loop {
            let entry = match self.lookup(channel) {
                Some(entry) => entry,
                None => {
                    // Nobody is subscribed. The message is only worth keeping
                    // as the channel's last value.
                    let can_retain = retained && self.channel_count() < self.config.max_channels;
                    if !can_retain {
                        return NOT_PUBLISHED;
                    }
                    self.create(channel)
                }
            };
            let seq = {
                let mut log = write(&entry.log);
                if log.closed {
                    continue;
                }
                // Only reached once: every earlier pass ended at `continue`.
                let Some((number, encode)) = todo.take() else {
                    return NOT_PUBLISHED;
                };
                // Before the log is touched: `encode` is the caller's code,
                // and if it panics the log must be as it was. `number` only
                // looks at the log here, on a copy of what it may change.
                let (epoch, head) = (log.epoch, log.head);
                let mut probe = Log {
                    epoch,
                    start: log.start,
                    head,
                    frames: VecDeque::new(),
                    closed: false,
                };
                let Some(seq) = number(&mut probe) else {
                    return NOT_PUBLISHED;
                };
                let frame = encode(seq);
                if probe.epoch != epoch {
                    log.start = seq;
                    entry.epoch.store(probe.epoch, Ordering::Release);
                }
                if (probe.epoch, probe.head) != (epoch, head) {
                    log.epoch = probe.epoch;
                    log.head = probe.head;
                    log.frames.clear();
                }
                let now = Instant::now();
                log.head = seq;
                log.frames.push_back(Entry {
                    frame,
                    at: now.checked_sub(age).unwrap_or(now),
                    retained,
                });
                self.trim(&mut log, now);
                entry.head.store(seq, Ordering::Release);
                seq
            };

            // The log is unlocked again, so the subscribers woken here can
            // read it while the rest are still being woken.
            let wakers = lock(&entry.wakers);
            if wakers.is_empty() && !self.config.buffer_unwatched {
                // Nobody can be waiting for the older frames: a subscriber
                // that arrives later starts after the newest one. Without
                // this, every channel nobody watches would hold a full log.
                // The newest stays only as the channel's last value.
                let mut log = write(&entry.log);
                let keep = usize::from(retained);
                let unreachable = log.frames.len().saturating_sub(keep);
                log.frames.drain(..unreachable);
            }
            for wake in wakers.values() {
                wake.notify_one();
            }
            return PublishOutcome {
                seq,
                subscribers: wakers.len() as u64,
            };
        }
    }

    /// Hands `subscription` the frames published since it last read, oldest
    /// first, at most `limit` of them. Returns `true` if more are waiting.
    ///
    /// This is where a slow subscriber meets the configured policy: frames
    /// the channel no longer keeps are skipped, or everything but the newest
    /// is skipped, or [`DrainError::Lagged`] is returned.
    pub fn drain(
        &self,
        subscription: &mut Subscription<F>,
        limit: usize,
        mut push: impl FnMut(F),
    ) -> Result<bool, DrainError> {
        let channel = &subscription.channel;
        if channel.head.load(Ordering::Acquire) == subscription.cursor
            && channel.epoch.load(Ordering::Acquire) == subscription.epoch
        {
            return Ok(false);
        }

        let (mut dropped, mut conflated, mut taken) = (0u64, 0u64, 0u64);
        let more = {
            let log = read(&channel.log);
            if log.epoch == 0 {
                // Never numbered here, so it holds nothing yet, whatever
                // position the subscription was given (`skip_to`).
                return Ok(false);
            }
            if log.epoch != subscription.epoch {
                if subscription.epoch != 0 {
                    return Err(DrainError::Renumbered);
                }
                // It subscribed before the channel had numbers, so it has
                // seen none: it starts with the first message of the run,
                // and if that is gone, it is behind like anyone else.
                subscription.epoch = log.epoch;
                subscription.cursor = log.start - 1;
            }
            let every_frame = channel.every_frame.load(Ordering::Relaxed);
            // `head + 1` when the channel keeps nothing at the moment.
            let oldest = log.oldest();
            let mut next = subscription.cursor + 1;
            if next > log.head {
                // Placed ahead of what this hub has (`skip_to`): nothing yet.
                return Ok(false);
            }
            if next < oldest {
                // The channel no longer keeps what comes next for this reader.
                let gone = oldest - next;
                match self.config.slow_consumer {
                    _ if every_frame => {
                        self.stats.kicked.fetch_add(1, Ordering::Relaxed);
                        return Err(DrainError::Lagged);
                    }
                    SlowConsumerPolicy::Disconnect => {
                        self.stats.kicked.fetch_add(1, Ordering::Relaxed);
                        return Err(DrainError::Lagged);
                    }
                    SlowConsumerPolicy::Drop => dropped = gone,
                    SlowConsumerPolicy::Conflate => conflated = gone,
                }
                next = oldest;
            }
            if self.config.slow_consumer == SlowConsumerPolicy::Conflate
                && !every_frame
                && next < log.head
            {
                conflated += log.head - next;
                next = log.head;
            }

            // From here `oldest <= next <= head + 1`.
            let start = (next - oldest) as usize;
            let end = log.frames.len().min(start.saturating_add(limit));
            for entry in log.frames.range(start..end) {
                push(entry.frame.clone());
                taken += 1;
            }
            subscription.cursor = next - 1 + taken;
            subscription.cursor < log.head
        };

        Stats::add(&self.stats.delivered, taken);
        Stats::add(&self.stats.dropped, dropped);
        Stats::add(&self.stats.conflated, conflated);
        Ok(more)
    }

    /// Frees what has outlived its use as of `now`: frames no subscriber can
    /// still be waiting for, retained frames older than
    /// [`HubConfig::retain_ttl`], and channels left with nothing. Returns the
    /// number of retained frames that expired.
    ///
    /// A retained frame is not handed to new subscribers once its TTL has
    /// passed, but it is only freed, and counted here, when it is also older
    /// than [`HubConfig::buffer_age`]: until then a subscriber that is behind
    /// may still be due it.
    ///
    /// Channels are only tidied on publish otherwise, so one that goes quiet
    /// would keep its last burst until the process exits. The scan locks one
    /// map shard at a time and the whole pass takes milliseconds with many
    /// channels, so call it from a blocking thread, not from a task that
    /// serves connections.
    pub fn sweep(&self, now: Instant) -> u64 {
        let (mut expired, mut removed) = (0u64, 0u64);
        self.channels.retain(|_, channel| {
            {
                let mut log = write(&channel.log);
                if self.trim(&mut log, now) {
                    expired += 1;
                }
                // A burst leaves the buffer much larger than a quiet channel needs.
                if log.frames.capacity() > 4 * log.frames.len().max(4) {
                    log.frames.shrink_to_fit();
                }
            }
            let keep = !self.close_if_unused(channel);
            if !keep {
                removed += 1;
            }
            keep
        });
        Stats::add(&self.stats.retained_expired, expired);
        if removed > 0 {
            self.stats.channels.fetch_sub(removed, Ordering::Relaxed);
        }
        expired
    }

    /// The epoch and sequence number of `channel`'s newest message, if this
    /// hub has numbered it.
    pub fn numbering(&self, channel: &str) -> Option<(u64, u64)> {
        let entry = self.lookup(channel)?;
        // Under the lock: the two must belong together.
        let log = read(&entry.log);
        (log.epoch != 0 && log.head != 0).then_some((log.epoch, log.head))
    }

    /// The epoch and newest sequence number of every channel this hub has
    /// numbered. Takes each channel's lock in turn; for a blocking thread.
    pub fn numbered(&self) -> Vec<(Arc<str>, u64, u64)> {
        let mut numbered = Vec::new();
        for entry in &self.channels {
            let log = read(&entry.log);
            if log.epoch != 0 && log.head != 0 && !log.closed {
                numbered.push((entry.name.clone(), log.epoch, log.head));
            }
        }
        numbered
    }

    /// How many subscribers `channel` has at the moment.
    pub fn subscribers(&self, channel: &str) -> u64 {
        self.lookup(channel)
            .map_or(0, |entry| lock(&entry.wakers).len() as u64)
    }

    /// Returns the current counters.
    pub fn stats(&self) -> StatsSnapshot {
        self.stats.snapshot()
    }

    fn lookup(&self, channel: &str) -> Option<Arc<Channel<F>>> {
        // The guard is released at once: nothing else is done under it.
        self.channels
            .get(channel)
            .map(|entry| entry.value().clone())
    }

    /// Returns the channel called `name`, adding it if it is not there yet.
    fn create(&self, name: &str) -> Arc<Channel<F>> {
        let name: Arc<str> = Arc::from(name);
        self.channels
            .entry(name.clone())
            .or_insert_with(|| {
                self.stats.channels.fetch_add(1, Ordering::Relaxed);
                let created = self.created.fetch_add(1, Ordering::Relaxed);
                let epoch = if self.config.external_sequence {
                    0
                } else {
                    // Never zero, which means "not numbered yet".
                    (self.epochs.hash_one(created) & EPOCH_MASK).max(1)
                };
                Arc::new(Channel {
                    name,
                    epoch: AtomicU64::new(epoch),
                    head: AtomicU64::new(0),
                    log: RwLock::new(Log {
                        epoch,
                        start: 1,
                        head: 0,
                        frames: VecDeque::new(),
                        closed: false,
                    }),
                    wakers: Mutex::new(HashMap::new()),
                    every_frame: AtomicBool::new(false),
                    stats: self.stats.clone(),
                })
            })
            .value()
            .clone()
    }

    /// Channels currently held. Counted separately because asking the map
    /// would lock every one of its shards.
    fn channel_count(&self) -> usize {
        self.stats.channels.load(Ordering::Relaxed) as usize
    }

    /// Marks `channel` closed if it has no subscribers and nothing worth
    /// keeping. The caller then removes it from the registry.
    fn close_if_unused(&self, channel: &Channel<F>) -> bool {
        let wakers = lock(&channel.wakers);
        if !wakers.is_empty() {
            return false;
        }
        let mut log = write(&channel.log);
        if log.frames.back().is_some_and(|newest| newest.retained) {
            return false;
        }
        log.closed = true;
        true
    }

    /// Drops the frames of `log` that are past the buffer's size or age. The
    /// newest frame stays for as long as it is retained as the channel's last
    /// value. Returns `true` if that retained frame was dropped.
    fn trim(&self, log: &mut Log<F>, now: Instant) -> bool {
        let too_old =
            |entry: &Entry<F>| now.saturating_duration_since(entry.at) > self.config.buffer_age;
        while log.frames.len() > self.config.buffer_frames.max(1) {
            log.frames.pop_front();
        }
        while log.frames.len() > 1 && log.frames.front().is_some_and(too_old) {
            log.frames.pop_front();
        }
        let last_is_stale = log.frames.len() == 1
            && log.frames.front().is_some_and(|entry| {
                too_old(entry) && (!entry.retained || self.is_expired(entry.at, now))
            });
        let was_retained = log.frames.front().is_some_and(|entry| entry.retained);
        if last_is_stale {
            log.frames.clear();
        }
        last_is_stale && was_retained
    }

    /// `true` once a frame retained at `at` is older than the configured TTL.
    fn is_expired(&self, at: Instant, now: Instant) -> bool {
        self.config
            .retain_ttl
            .is_some_and(|ttl| now.saturating_duration_since(at) >= ttl)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hub(config: HubConfig) -> Hub<u64> {
        Hub::new(config)
    }

    fn wake() -> Arc<Notify> {
        Arc::new(Notify::new())
    }

    /// Subscribes a new connection to `channel`.
    fn join(hub: &Hub<u64>, channel: &str) -> (Subscription<u64>, Subscribed<u64>) {
        hub.subscribe(channel, hub.next_conn_id(), &wake())
            .expect("subscribe")
    }

    /// Everything waiting for `subscription`, read in passes of `limit`.
    fn read_all(
        hub: &Hub<u64>,
        subscription: &mut Subscription<u64>,
        limit: usize,
    ) -> Result<Vec<u64>, DrainError> {
        let mut frames = Vec::new();
        while hub.drain(subscription, limit, |frame| frames.push(frame))? {}
        Ok(frames)
    }

    #[test]
    fn publish_reaches_every_subscriber_with_increasing_seq() {
        let hub = hub(HubConfig::default());
        let (mut a, _) = join(&hub, "odds");
        let (mut b, _) = join(&hub, "odds");

        let first = hub.publish("odds", |seq| seq * 10);
        let second = hub.publish("odds", |seq| seq * 10);

        assert_eq!((first.seq, first.subscribers), (1, 2));
        assert_eq!((second.seq, second.subscribers), (2, 2));
        assert_eq!(read_all(&hub, &mut a, 64), Ok(vec![10, 20]));
        assert_eq!(read_all(&hub, &mut b, 64), Ok(vec![10, 20]));
        assert_eq!(hub.stats().delivered, 4);
    }

    #[test]
    fn frames_are_read_once_and_in_passes_of_the_limit() {
        let hub = hub(HubConfig::default());
        let (mut subscription, _) = join(&hub, "odds");
        for _ in 0..5 {
            hub.publish("odds", |seq| seq);
        }

        let mut frames = Vec::new();
        let mut pass = |frames: &mut Vec<u64>| hub.drain(&mut subscription, 2, |f| frames.push(f));
        assert_eq!(pass(&mut frames), Ok(true));
        assert_eq!(frames, [1, 2]);
        assert_eq!(pass(&mut frames), Ok(true));
        assert_eq!(pass(&mut frames), Ok(false));
        assert_eq!(frames, [1, 2, 3, 4, 5]);
        assert_eq!(pass(&mut frames), Ok(false));
        assert_eq!(frames.len(), 5, "nothing is handed out twice");
    }

    #[tokio::test]
    async fn publish_wakes_the_channels_subscribers_only() {
        let hub = hub(HubConfig::default());
        let (odds, scores) = (wake(), wake());
        let _a = hub.subscribe("odds", hub.next_conn_id(), &odds);
        let _b = hub.subscribe("scores", hub.next_conn_id(), &scores);

        hub.publish("odds", |seq| seq);

        tokio::time::timeout(Duration::from_secs(1), odds.notified())
            .await
            .expect("the subscriber is woken");
        let other = tokio::time::timeout(Duration::from_millis(20), scores.notified()).await;
        assert!(other.is_err(), "another channel's subscriber is not woken");
    }

    #[test]
    fn publish_does_not_leak_into_other_channels() {
        let hub = hub(HubConfig::default());
        let (mut subscription, _) = join(&hub, "a");

        let outcome = hub.publish("b", |seq| seq);

        assert_eq!(outcome.subscribers, 0);
        assert_eq!(read_all(&hub, &mut subscription, 64), Ok(vec![]));
    }

    #[test]
    fn new_subscriber_gets_retained_last_frame_and_starts_after_it() {
        let hub = hub(HubConfig::default());
        hub.publish("odds", |_| 7);
        hub.publish("odds", |_| 9);

        let (mut subscription, subscribed) = join(&hub, "odds");

        assert_eq!((subscribed.seq, subscribed.last), (2, Some(9)));
        // What it was handed on subscribing is not handed out again.
        assert_eq!(read_all(&hub, &mut subscription, 64), Ok(vec![]));
        hub.publish("odds", |_| 11);
        assert_eq!(read_all(&hub, &mut subscription, 64), Ok(vec![11]));
    }

    #[test]
    fn retained_frame_is_handed_out_only_within_its_ttl() {
        let fresh = hub(HubConfig {
            retain_ttl: Some(Duration::from_secs(3600)),
            ..HubConfig::default()
        });
        fresh.publish("odds", |_| 7);
        assert_eq!(join(&fresh, "odds").1.last, Some(7));

        // A zero TTL makes every retained frame stale at once.
        let stale = hub(HubConfig {
            retain_ttl: Some(Duration::ZERO),
            ..HubConfig::default()
        });
        stale.publish("odds", |_| 7);
        let (_, subscribed) = join(&stale, "odds");
        assert_eq!((subscribed.seq, subscribed.last), (1, None));
    }

    #[test]
    fn retention_off_keeps_nothing_for_later_subscribers() {
        let hub = hub(HubConfig {
            retain_last: false,
            ..HubConfig::default()
        });
        let outcome = hub.publish("odds", |_| 7);
        assert_eq!(outcome.seq, 0);
        assert_eq!(hub.stats().channels, 0);

        // With a subscriber the message is delivered, but still not kept
        // for whoever subscribes afterwards.
        let (mut first, subscribed) = join(&hub, "odds");
        assert_eq!(subscribed.last, None);
        hub.publish("odds", |_| 8);
        assert_eq!(read_all(&hub, &mut first, 64), Ok(vec![8]));
        assert_eq!(join(&hub, "odds").1.last, None);
    }

    fn small_buffer(slow_consumer: SlowConsumerPolicy) -> HubConfig {
        HubConfig {
            slow_consumer,
            buffer_frames: 3,
            ..HubConfig::default()
        }
    }

    #[test]
    fn drop_policy_skips_what_the_channel_no_longer_keeps() {
        let hub = hub(small_buffer(SlowConsumerPolicy::Drop));
        let (mut slow, _) = join(&hub, "odds");
        let (mut fast, _) = join(&hub, "odds");
        for _ in 0..3 {
            hub.publish("odds", |seq| seq);
        }
        assert_eq!(read_all(&hub, &mut fast, 64), Ok(vec![1, 2, 3]));
        for _ in 0..2 {
            hub.publish("odds", |seq| seq);
        }

        // The slow one missed 1 and 2; the fast one missed nothing.
        assert_eq!(read_all(&hub, &mut slow, 64), Ok(vec![3, 4, 5]));
        assert_eq!(read_all(&hub, &mut fast, 64), Ok(vec![4, 5]));
        assert_eq!(hub.stats().dropped, 2);
        assert_eq!(hub.stats().subscriptions, 2);
    }

    #[test]
    fn disconnect_policy_reports_a_subscriber_that_lost_frames() {
        let hub = hub(small_buffer(SlowConsumerPolicy::Disconnect));
        let (mut slow, _) = join(&hub, "odds");
        for _ in 0..3 {
            hub.publish("odds", |seq| seq);
        }
        assert_eq!(read_all(&hub, &mut slow, 64), Ok(vec![1, 2, 3]));

        for _ in 0..4 {
            hub.publish("odds", |seq| seq);
        }
        assert_eq!(read_all(&hub, &mut slow, 64), Err(DrainError::Lagged));
        assert_eq!(hub.stats().kicked, 1);
    }

    #[test]
    fn conflate_policy_hands_out_only_the_newest_frame() {
        let hub = hub(small_buffer(SlowConsumerPolicy::Conflate));
        let (mut subscription, _) = join(&hub, "odds");

        // One frame waiting is delivered as it is.
        hub.publish("odds", |seq| seq);
        assert_eq!(read_all(&hub, &mut subscription, 64), Ok(vec![1]));

        // Several waiting, more than the buffer even: only the last one.
        for _ in 0..5 {
            hub.publish("odds", |seq| seq);
        }
        assert_eq!(read_all(&hub, &mut subscription, 64), Ok(vec![6]));
        assert_eq!(hub.stats().conflated, 4);
        assert_eq!(hub.stats().dropped, 0);
    }

    #[test]
    fn a_channel_that_needs_every_frame_is_never_skipped_under_any_policy() {
        for policy in [
            SlowConsumerPolicy::Drop,
            SlowConsumerPolicy::Conflate,
            SlowConsumerPolicy::Disconnect,
        ] {
            let hub = hub(small_buffer(policy));
            let (mut reader, _) = join(&hub, "members");
            let (mut late, _) = join(&hub, "members");
            reader.require_every_frame();

            // Several waiting, within the buffer: all of them, conflate or not.
            hub.publish("members", |seq| seq);
            hub.publish("members", |seq| seq);
            assert_eq!(
                read_all(&hub, &mut reader, 64),
                Ok(vec![1, 2]),
                "{policy:?}"
            );

            // Further behind than the buffer: no gap, the reader is told it lagged.
            for _ in 0..5 {
                hub.publish("members", |seq| seq);
            }
            assert_eq!(
                read_all(&hub, &mut late, 64),
                Err(DrainError::Lagged),
                "{policy:?}: the flag holds for every subscriber of the channel"
            );
            assert_eq!(hub.stats().conflated + hub.stats().dropped, 0, "{policy:?}");
        }

        // Other channels keep the policy.
        let hub = hub(small_buffer(SlowConsumerPolicy::Conflate));
        let (members, _) = join(&hub, "members");
        members.require_every_frame();
        let (mut odds, _) = join(&hub, "odds");
        hub.publish("odds", |seq| seq);
        hub.publish("odds", |seq| seq);
        assert_eq!(read_all(&hub, &mut odds, 64), Ok(vec![2]));
    }

    #[test]
    fn a_subscription_skipped_ahead_gets_only_what_comes_after_its_position() {
        let hub = hub(HubConfig {
            external_sequence: true,
            ..HubConfig::default()
        });
        // Placed at 3 of epoch 9 before this hub has seen the channel at all.
        let (mut ahead, _) = join(&hub, "room");
        ahead.skip_to(9, 3);
        assert_eq!(read_all(&hub, &mut ahead, 64), Ok(vec![]));

        let deliver =
            |seq: u64| hub.publish_sequenced("room", 9, seq, false, Duration::ZERO, |seq| seq);
        deliver(2);
        assert_eq!(
            read_all(&hub, &mut ahead, 64),
            Ok(vec![]),
            "at or before its position"
        );
        deliver(3);
        assert_eq!(read_all(&hub, &mut ahead, 64), Ok(vec![]));
        deliver(4);
        assert_eq!(read_all(&hub, &mut ahead, 64), Ok(vec![4]));

        // Behind what the hub holds: the frames up to the position are skipped.
        let (mut behind, _) = join(&hub, "room");
        behind.skip_to(9, 4);
        deliver(5);
        assert_eq!(read_all(&hub, &mut behind, 64), Ok(vec![5]));
        // A lower position in the same epoch does not go back.
        behind.skip_to(9, 1);
        assert_eq!(read_all(&hub, &mut behind, 64), Ok(vec![]));
    }

    #[test]
    fn frames_older_than_the_buffer_age_are_dropped_on_the_next_publish() {
        let hub = hub(HubConfig {
            // Every frame is too old as soon as a later one arrives.
            buffer_age: Duration::ZERO,
            ..HubConfig::default()
        });
        let (mut subscription, _) = join(&hub, "odds");
        hub.publish("odds", |seq| seq);
        // The clock must move for the first frame to count as older.
        std::thread::sleep(Duration::from_millis(2));
        hub.publish("odds", |seq| seq);

        assert_eq!(read_all(&hub, &mut subscription, 64), Ok(vec![2]));
        assert_eq!(hub.stats().dropped, 1);
    }

    /// Frames the channel called `name` is holding at the moment.
    fn kept(hub: &Hub<u64>, name: &str) -> usize {
        let channel = hub.lookup(name).expect("channel exists");
        let kept = read(&channel.log).frames.len();
        kept
    }

    #[test]
    fn channel_without_subscribers_keeps_only_its_last_frame() {
        let hub = hub(HubConfig::default());
        for _ in 0..50 {
            hub.publish("odds", |seq| seq);
        }
        assert_eq!(kept(&hub, "odds"), 1);

        // With a subscriber the frames are kept for it, and let go again
        // once it has left.
        let (mut subscription, subscribed) = join(&hub, "odds");
        assert_eq!((subscribed.seq, subscribed.last), (50, Some(50)));
        for _ in 0..10 {
            hub.publish("odds", |seq| seq);
        }
        assert_eq!(kept(&hub, "odds"), 11);
        assert_eq!(
            read_all(&hub, &mut subscription, 64),
            Ok((51..=60).collect())
        );
        hub.unsubscribe(subscription);
        hub.publish("odds", |seq| seq);
        assert_eq!(kept(&hub, "odds"), 1);
    }

    #[test]
    fn a_panic_while_encoding_leaves_the_channel_as_it_was() {
        let hub = hub(HubConfig::default());
        let (mut subscription, _) = join(&hub, "odds");
        hub.publish("odds", |seq| seq);
        assert_eq!(read_all(&hub, &mut subscription, 64), Ok(vec![1]));

        let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            hub.publish("odds", |_| panic!("encoder failed"));
        }));
        assert!(failed.is_err());

        // The failed message took no sequence number and nothing is repeated.
        assert_eq!(hub.publish("odds", |seq| seq).seq, 2);
        assert_eq!(read_all(&hub, &mut subscription, 64), Ok(vec![2]));
    }

    #[test]
    fn subscribers_see_every_frame_in_order_while_channels_come_and_go() {
        const PUBLISHED: u64 = 20_000;
        let hub = Arc::new(hub(HubConfig {
            // No frame may be dropped, so that every reader can be checked.
            buffer_frames: PUBLISHED as usize,
            buffer_age: Duration::from_secs(3600),
            retain_last: false,
            ..HubConfig::default()
        }));
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));

        // Readers that stay for the whole run and must see 1..=PUBLISHED.
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let (hub, done) = (hub.clone(), done.clone());
                let (mut subscription, _) = join(&hub, "odds");
                std::thread::spawn(move || {
                    let mut seen = Vec::new();
                    loop {
                        let finished = done.load(Ordering::Acquire);
                        seen.extend(read_all(&hub, &mut subscription, 64).expect("drop policy"));
                        if finished {
                            hub.unsubscribe(subscription);
                            return seen;
                        }
                        std::thread::yield_now();
                    }
                })
            })
            .collect();
        // Subscribers that come and go on another channel, so that it is
        // forgotten and created again all the time, while it is published to
        // and the hub is swept.
        let churn = {
            let (hub, done) = (hub.clone(), done.clone());
            std::thread::spawn(move || {
                while !done.load(Ordering::Acquire) {
                    let (mut subscription, _) = join(&hub, "flicker");
                    let frames = read_all(&hub, &mut subscription, 64).expect("drop policy");
                    assert!(
                        frames.windows(2).all(|pair| pair[0] < pair[1]),
                        "{frames:?}"
                    );
                    hub.unsubscribe(subscription);
                    hub.sweep(Instant::now());
                }
            })
        };

        for _ in 0..PUBLISHED {
            hub.publish("odds", |seq| seq);
            hub.publish("flicker", |seq| seq);
        }
        done.store(true, Ordering::Release);

        for reader in readers {
            let seen = reader.join().expect("reader thread");
            assert_eq!(seen.len() as u64, PUBLISHED);
            assert!(seen.iter().copied().eq(1..=PUBLISHED));
        }
        churn.join().expect("churn thread");
        hub.sweep(Instant::now());
        let stats = hub.stats();
        assert_eq!((stats.subscriptions, stats.channels), (0, 0));
        assert_eq!(stats.dropped, 0);
    }

    #[test]
    fn transient_messages_are_delivered_but_never_retained() {
        let hub = hub(HubConfig::default());
        // Nobody is subscribed: the message goes nowhere and leaves nothing.
        assert_eq!(hub.publish_transient("chat", |seq| seq).seq, 0);
        assert_eq!(hub.stats().channels, 0);

        let (mut first, _) = join(&hub, "chat");
        hub.publish_transient("chat", |seq| seq);
        assert_eq!(read_all(&hub, &mut first, 64), Ok(vec![1]));
        let (_, late) = join(&hub, "chat");
        assert_eq!((late.seq, late.last), (1, None));

        // A retained message after it is kept; a transient one after that
        // replaces it as the newest, so there is nothing to hand out again.
        hub.publish("chat", |seq| seq);
        assert_eq!(join(&hub, "chat").1.last, Some(2));
        hub.publish_transient("chat", |seq| seq);
        assert_eq!(join(&hub, "chat").1.last, None);

        // With nothing retained the channel goes when its last subscriber does.
        hub.unsubscribe(first);
        assert_eq!(hub.stats().channels, 0);
    }

    /// Subscribes a new connection to `channel`, asking to resume.
    fn rejoin(
        hub: &Hub<u64>,
        channel: &str,
        resume: Resume,
    ) -> (Subscription<u64>, Subscribed<u64>, Arc<Notify>) {
        let wake = wake();
        let (subscription, subscribed) = hub
            .subscribe_within(channel, hub.next_conn_id(), &wake, usize::MAX, Some(resume))
            .expect("subscribe");
        (subscription, subscribed, wake)
    }

    #[tokio::test]
    async fn a_returning_subscriber_resumes_where_it_stopped() {
        let hub = hub(HubConfig::default());
        let (_watcher, _) = join(&hub, "odds");
        let (mut first, subscribed) = join(&hub, "odds");
        hub.publish("odds", |seq| seq);
        assert_eq!(read_all(&hub, &mut first, 64), Ok(vec![1]));
        let resume = Resume {
            epoch: subscribed.epoch,
            since: 1,
        };
        hub.unsubscribe(first);
        hub.publish("odds", |seq| seq);
        hub.publish("odds", |seq| seq);

        let (mut back, subscribed, wake) = rejoin(&hub, "odds", resume);

        assert!(subscribed.recovered);
        assert_eq!((subscribed.seq, subscribed.last), (3, None));
        // It is told at once that there is something to read.
        tokio::time::timeout(Duration::from_secs(1), wake.notified())
            .await
            .expect("the subscriber is woken");
        assert_eq!(read_all(&hub, &mut back, 64), Ok(vec![2, 3]));
        hub.publish("odds", |seq| seq);
        assert_eq!(read_all(&hub, &mut back, 64), Ok(vec![4]));
    }

    #[test]
    fn resuming_with_nothing_missed_replays_nothing() {
        let hub = hub(HubConfig::default());
        let (_watcher, subscribed) = join(&hub, "odds");
        hub.publish("odds", |seq| seq);

        let resume = Resume {
            epoch: subscribed.epoch,
            since: 1,
        };
        let (mut back, subscribed, _) = rejoin(&hub, "odds", resume);

        assert!(subscribed.recovered);
        assert_eq!(subscribed.last, None);
        assert_eq!(read_all(&hub, &mut back, 64), Ok(vec![]));
    }

    #[test]
    fn resume_is_refused_when_the_channel_cannot_fill_the_gap() {
        let hub = hub(HubConfig {
            buffer_frames: 2,
            ..HubConfig::default()
        });
        let (_watcher, subscribed) = join(&hub, "odds");
        let epoch = subscribed.epoch;
        for _ in 0..5 {
            hub.publish("odds", |seq| seq);
        }
        let refused = |resume: Resume| {
            let (mut back, subscribed, _) = rejoin(&hub, "odds", resume);
            // Refused, it starts like any new subscriber: the last value
            // now, and what is published from here on.
            assert_eq!((subscribed.seq, subscribed.last), (5, Some(5)));
            assert_eq!(read_all(&hub, &mut back, 64), Ok(vec![]));
            !subscribed.recovered
        };

        // The log holds 4 and 5; whoever stopped at 2 has lost 3 for good.
        assert!(refused(Resume { epoch, since: 2 }));
        // Numbers from another run of the channel mean nothing here.
        assert!(refused(Resume {
            epoch: epoch + 1,
            since: 4
        }));
        // Nor does a place the channel has not reached.
        assert!(refused(Resume { epoch, since: 9 }));

        let (mut back, subscribed, _) = rejoin(&hub, "odds", Resume { epoch, since: 3 });
        assert!(subscribed.recovered);
        assert_eq!(read_all(&hub, &mut back, 64), Ok(vec![4, 5]));
    }

    #[test]
    fn a_lone_subscriber_can_resume_only_if_unwatched_channels_keep_their_buffer() {
        for (buffer_unwatched, expected) in [(false, None), (true, Some(vec![2, 3]))] {
            let hub = hub(HubConfig {
                buffer_unwatched,
                ..HubConfig::default()
            });
            let (mut only, subscribed) = join(&hub, "odds");
            hub.publish("odds", |seq| seq);
            assert_eq!(read_all(&hub, &mut only, 64), Ok(vec![1]));
            hub.unsubscribe(only);
            // Nobody is subscribed while these are published.
            hub.publish("odds", |seq| seq);
            hub.publish("odds", |seq| seq);

            let resume = Resume {
                epoch: subscribed.epoch,
                since: 1,
            };
            let (mut back, subscribed, _) = rejoin(&hub, "odds", resume);

            assert_eq!(
                subscribed.recovered,
                expected.is_some(),
                "{buffer_unwatched}"
            );
            if let Some(missed) = expected {
                assert_eq!(read_all(&hub, &mut back, 64), Ok(missed));
            }
        }
    }

    #[test]
    fn a_channel_created_again_has_another_epoch() {
        let hub = hub(HubConfig {
            retain_last: false,
            ..HubConfig::default()
        });
        let (first, before) = join(&hub, "odds");
        assert_eq!(first.epoch(), before.epoch);
        assert!(before.epoch > 0 && before.epoch <= EPOCH_MASK);
        hub.unsubscribe(first);

        let (_second, after) = join(&hub, "odds");
        assert_ne!(before.epoch, after.epoch);
        // Other channels and other hubs do not share it either.
        assert_ne!(join(&hub, "scores").1.epoch, after.epoch);
        assert_ne!(
            join(&super::Hub::new(HubConfig::default()), "odds").1.epoch,
            after.epoch
        );
    }

    fn sequenced() -> Hub<u64> {
        hub(HubConfig {
            external_sequence: true,
            ..HubConfig::default()
        })
    }

    const E: u64 = 4242;

    #[test]
    fn hubs_fed_the_same_numbers_let_a_subscriber_resume_on_either() {
        let (a, b) = (sequenced(), sequenced());
        let (_watcher_a, _) = join(&a, "odds");
        let (_watcher_b, _) = join(&b, "odds");
        let (mut on_a, _) = join(&a, "odds");
        for hub in [&a, &b] {
            hub.publish_sequenced("odds", E, 1, true, Duration::ZERO, |seq| seq);
        }
        assert_eq!(read_all(&a, &mut on_a, 64), Ok(vec![1]));
        a.unsubscribe(on_a);
        // Hub a goes away; hub b keeps receiving.
        for seq in [2, 3] {
            b.publish_sequenced("odds", E, seq, true, Duration::ZERO, |seq| seq);
        }

        let resume = Resume { epoch: E, since: 1 };
        let (mut on_b, subscribed, _) = rejoin(&b, "odds", resume);

        assert!(subscribed.recovered);
        assert_eq!((subscribed.epoch, subscribed.seq), (E, 3));
        assert_eq!(read_all(&b, &mut on_b, 64), Ok(vec![2, 3]));
    }

    #[test]
    fn a_message_received_twice_is_kept_once() {
        let hub = sequenced();
        let (mut subscription, _) = join(&hub, "odds");
        hub.publish_sequenced("odds", E, 1, true, Duration::ZERO, |seq| seq);
        let again = hub.publish_sequenced("odds", E, 1, true, Duration::ZERO, |_| 999);

        assert_eq!(again, Sequenced::Held { head: 1 });
        assert_eq!(read_all(&hub, &mut subscription, 64), Ok(vec![1]));
    }

    #[test]
    fn a_channel_moved_forward_without_a_message_shows_the_loss_at_the_next() {
        let hub = sequenced();
        let (mut subscription, _) = join(&hub, "odds");
        hub.publish_sequenced("odds", E, 1, false, Duration::ZERO, |seq| seq);
        assert_eq!(read_all(&hub, &mut subscription, 64), Ok(vec![1]));

        // 2 to 5 were published while this hub was not listening.
        hub.advance("odds", E, 5);
        assert_eq!(hub.numbering("odds"), Some((E, 5)));
        hub.publish_sequenced("odds", E, 6, false, Duration::ZERO, |seq| seq);

        assert_eq!(read_all(&hub, &mut subscription, 64), Ok(vec![6]));
        assert_eq!(hub.stats().dropped, 4);
        // A channel the hub does not hold is not created for it.
        hub.advance("scores", E, 9);
        assert_eq!(hub.numbering("scores"), None);
    }

    #[test]
    fn a_rebased_subscription_carries_on_under_the_new_numbering() {
        let hub = sequenced();
        let (mut subscription, _) = join(&hub, "odds");
        hub.publish_sequenced("odds", E, 1, true, Duration::ZERO, |seq| seq);
        assert_eq!(read_all(&hub, &mut subscription, 64), Ok(vec![1]));
        hub.publish_sequenced("odds", E + 1, 1, true, Duration::ZERO, |_| 100);
        hub.publish_sequenced("odds", E + 1, 2, true, Duration::ZERO, |_| 200);
        assert_eq!(
            read_all(&hub, &mut subscription, 64),
            Err(DrainError::Renumbered)
        );

        hub.rebase(&mut subscription);

        assert_eq!(read_all(&hub, &mut subscription, 64), Ok(vec![100, 200]));
    }

    #[test]
    fn a_retained_message_loaded_late_keeps_its_age() {
        let hub = hub(HubConfig {
            external_sequence: true,
            retain_ttl: Some(Duration::from_secs(60)),
            ..HubConfig::default()
        });
        // Published 59 seconds ago elsewhere: still the last value, for now.
        hub.publish_sequenced("young", E, 1, true, Duration::from_secs(59), |seq| seq);
        // Published 61 seconds ago: already too old to hand out.
        hub.publish_sequenced("old", E, 1, true, Duration::from_secs(61), |seq| seq);

        assert_eq!(join(&hub, "young").1.last, Some(1));
        assert_eq!(join(&hub, "old").1.last, None);
    }

    #[test]
    fn numbered_lists_what_this_hub_has_numbered() {
        let hub = sequenced();
        let (_watcher, _) = join(&hub, "unnumbered");
        hub.publish_sequenced("odds", E, 3, true, Duration::ZERO, |seq| seq);

        let numbered = hub.numbered();
        assert_eq!(numbered.len(), 1);
        assert_eq!(
            (&*numbered[0].0, numbered[0].1, numbered[0].2),
            ("odds", E, 3)
        );
    }

    #[test]
    fn a_skip_in_the_numbers_shows_up_as_lost_messages() {
        let hub = sequenced();
        let (_watcher, _) = join(&hub, "odds");
        let (mut reader, _) = join(&hub, "odds");
        let (mut slow, _) = join(&hub, "odds");
        hub.publish_sequenced("odds", E, 1, true, Duration::ZERO, |seq| seq);
        assert_eq!(read_all(&hub, &mut reader, 64), Ok(vec![1]));
        // 2 and 3 never reached this hub.
        hub.publish_sequenced("odds", E, 4, true, Duration::ZERO, |seq| seq);

        // Each subscriber is told about what it did not get: 2 and 3 for
        // the one that read 1, and 1 as well for the one that had not.
        assert_eq!(read_all(&hub, &mut reader, 64), Ok(vec![4]));
        assert_eq!(hub.stats().dropped, 2);
        assert_eq!(read_all(&hub, &mut slow, 64), Ok(vec![4]));
        assert_eq!(hub.stats().dropped, 5);
        // Nothing before the skip can be recovered: the log starts at 4.
        let (_, subscribed, _) = rejoin(&hub, "odds", Resume { epoch: E, since: 1 });
        assert!(!subscribed.recovered);
    }

    #[test]
    fn a_channel_known_only_by_name_takes_the_numbers_of_its_first_message() {
        let hub = sequenced();
        let (mut early, subscribed) = join(&hub, "odds");
        assert_eq!((subscribed.epoch, subscribed.seq), (0, 0));

        // Numbering began elsewhere, before this hub knew the channel.
        hub.publish_sequenced("odds", E, 7, true, Duration::ZERO, |seq| seq);
        hub.publish_sequenced("odds", E, 8, true, Duration::ZERO, |seq| seq);

        assert_eq!(read_all(&hub, &mut early, 64), Ok(vec![7, 8]));
        assert_eq!(early.epoch(), E);
        // Epoch 0 promises nothing, so it cannot be resumed from.
        let (_, refused, _) = rejoin(&hub, "odds", Resume { epoch: 0, since: 0 });
        assert!(!refused.recovered);
    }

    #[test]
    fn a_subscriber_whose_numbers_start_over_must_subscribe_again() {
        let hub = sequenced();
        let (mut subscription, _) = join(&hub, "odds");
        hub.publish_sequenced("odds", E, 1, true, Duration::ZERO, |seq| seq);
        assert_eq!(read_all(&hub, &mut subscription, 64), Ok(vec![1]));

        hub.publish_sequenced("odds", E + 1, 1, true, Duration::ZERO, |seq| seq * 100);

        assert_eq!(
            read_all(&hub, &mut subscription, 64),
            Err(DrainError::Renumbered)
        );
        let (_, subscribed) = join(&hub, "odds");
        assert_eq!(
            (subscribed.epoch, subscribed.seq, subscribed.last),
            (E + 1, 1, Some(100))
        );
    }

    #[test]
    fn sweep_frees_idle_channels_and_keeps_subscribed_ones() {
        let ttl = Duration::from_secs(60);
        let hub = hub(HubConfig {
            retain_ttl: Some(ttl),
            ..HubConfig::default()
        });
        let (_busy, _) = join(&hub, "busy");
        hub.publish("busy", |_| 1);
        hub.publish("idle", |_| 2);

        assert_eq!(hub.sweep(Instant::now()), 0);
        assert_eq!(hub.stats().channels, 2);

        assert_eq!(hub.sweep(Instant::now() + ttl), 2);
        assert_eq!(hub.stats().channels, 1);
        assert_eq!(hub.stats().retained_expired, 2);

        // The subscribed channel keeps counting where it was.
        let (_, subscribed) = join(&hub, "busy");
        assert_eq!((subscribed.seq, subscribed.last), (1, None));
        assert_eq!(hub.publish("busy", |seq| seq).seq, 2);
    }

    #[test]
    fn sweep_drops_a_quiet_channels_old_frames_but_keeps_its_last_value() {
        let hub = hub(HubConfig::default());
        for _ in 0..50 {
            hub.publish("odds", |seq| seq);
        }
        let later = Instant::now() + HubConfig::default().buffer_age + Duration::from_secs(1);

        assert_eq!(
            hub.sweep(later),
            0,
            "without a TTL nothing retained expires"
        );

        let (mut subscription, subscribed) = join(&hub, "odds");
        assert_eq!((subscribed.seq, subscribed.last), (50, Some(50)));
        hub.publish("odds", |seq| seq);
        assert_eq!(read_all(&hub, &mut subscription, 64), Ok(vec![51]));
    }

    #[test]
    fn retained_frames_never_expire_without_a_ttl() {
        let hub = hub(HubConfig::default());
        hub.publish("odds", |_| 7);

        let far_future = Instant::now() + Duration::from_secs(10 * 365 * 24 * 3600);
        assert_eq!(hub.sweep(far_future), 0);
        assert_eq!(hub.stats().channels, 1);
    }

    #[test]
    fn unsubscribe_removes_empty_channel_without_retained_value() {
        let hub = hub(HubConfig::default());
        let (subscription, _) = join(&hub, "odds");
        assert_eq!(hub.stats().subscriptions, 1);

        hub.unsubscribe(subscription);

        assert_eq!(hub.stats().channels, 0);
        assert_eq!(hub.stats().subscriptions, 0);
    }

    #[test]
    fn dropping_a_subscription_ends_it() {
        let hub = hub(HubConfig::default());
        let (subscription, _) = join(&hub, "odds");

        drop(subscription);

        assert_eq!(hub.stats().subscriptions, 0);
        assert_eq!(hub.publish("odds", |seq| seq).subscribers, 0);
    }

    #[test]
    fn a_channel_forgotten_and_used_again_starts_over() {
        let hub = hub(HubConfig {
            retain_last: false,
            ..HubConfig::default()
        });
        let (first, _) = join(&hub, "odds");
        hub.publish("odds", |seq| seq);
        hub.unsubscribe(first);

        let (mut second, subscribed) = join(&hub, "odds");
        assert_eq!(subscribed.seq, 0);
        assert_eq!(hub.publish("odds", |seq| seq).seq, 1);
        assert_eq!(read_all(&hub, &mut second, 64), Ok(vec![1]));
    }

    #[test]
    fn a_connection_subscribes_to_a_channel_only_once() {
        let hub = hub(HubConfig::default());
        let conn = hub.next_conn_id();
        let _first = hub.subscribe("odds", conn, &wake()).expect("subscribe");

        assert_eq!(
            hub.subscribe("odds", conn, &wake()).err(),
            Some(HubError::AlreadySubscribed)
        );
        assert_eq!(hub.stats().subscriptions, 1);
    }

    #[test]
    fn a_lower_channel_budget_leaves_room_for_other_subscribers() {
        let hub = hub(HubConfig {
            max_channels: 3,
            ..HubConfig::default()
        });
        let conn = hub.next_conn_id();
        let _a = hub
            .subscribe_within("a", conn, &wake(), 2, None)
            .expect("first");
        let _b = hub
            .subscribe_within("b", conn, &wake(), 2, None)
            .expect("second");

        assert_eq!(
            hub.subscribe_within("c", conn, &wake(), 2, None).err(),
            Some(HubError::ChannelLimit)
        );
        // An existing channel can still be joined, and the full budget is
        // there for whoever has it.
        assert!(hub
            .subscribe_within("a", hub.next_conn_id(), &wake(), 2, None)
            .is_ok());
        assert!(hub.subscribe("c", conn, &wake()).is_ok());
    }

    #[test]
    fn channel_limit_is_enforced_for_subscribe() {
        let hub = hub(HubConfig {
            max_channels: 1,
            ..HubConfig::default()
        });
        let conn = hub.next_conn_id();
        let _first = hub.subscribe("a", conn, &wake()).expect("subscribe");

        assert_eq!(
            hub.subscribe("b", conn, &wake()).err(),
            Some(HubError::ChannelLimit)
        );
    }
}
