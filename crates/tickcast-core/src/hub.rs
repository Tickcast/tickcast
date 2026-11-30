use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use dashmap::mapref::one::RefMut;
use dashmap::DashMap;
use tokio::sync::mpsc::{self, error::TrySendError};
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

/// What to do when a subscriber's queue is full at publish time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SlowConsumerPolicy {
    /// Skip this message for the slow subscriber and keep the connection.
    #[default]
    Drop,
    /// Remove the subscriber and signal its connection to close.
    Disconnect,
}

/// Hub behaviour knobs.
#[derive(Debug, Clone)]
pub struct HubConfig {
    /// Policy applied to subscribers whose queue is full.
    pub slow_consumer: SlowConsumerPolicy,
    /// Keep the last frame of every channel and hand it to new subscribers.
    pub retain_last: bool,
    /// How long a retained frame stays available after it was published.
    /// `None` keeps it until the next publish or a restart.
    pub retain_ttl: Option<Duration>,
    /// Upper bound on channels held in memory.
    pub max_channels: usize,
}

impl Default for HubConfig {
    fn default() -> Self {
        Self {
            slow_consumer: SlowConsumerPolicy::default(),
            retain_last: true,
            retain_ttl: None,
            max_channels: 1_000_000,
        }
    }
}

/// Errors returned by hub operations.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum HubError {
    /// The hub already holds `max_channels` channels.
    #[error("channel limit reached")]
    ChannelLimit,
}

/// The sending half the hub keeps for one subscription.
#[derive(Debug)]
pub struct Subscriber<F> {
    /// Bounded queue drained by the connection's writer.
    pub tx: mpsc::Sender<F>,
    /// Notified when the hub evicts the subscriber as a slow consumer.
    pub kick: Arc<Notify>,
}

/// Result of a successful [`Hub::subscribe`].
#[derive(Debug)]
pub struct Subscribed<F> {
    /// Sequence number of the latest message published to the channel.
    pub seq: u64,
    /// The retained last frame, if retention is on and one exists.
    pub last: Option<F>,
    /// `true` if the connection was already subscribed.
    pub already: bool,
}

/// Result of a [`Hub::publish`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublishOutcome {
    /// Per-channel sequence number assigned to the message. `0` means the
    /// channel had no subscribers and the message was not retained.
    pub seq: u64,
    /// Subscribers whose queue accepted the frame.
    pub delivered: u64,
    /// Subscribers that missed the frame because their queue was full.
    pub dropped: u64,
    /// Subscribers evicted under [`SlowConsumerPolicy::Disconnect`].
    pub kicked: u64,
}

/// The last frame of a channel and when it was published.
struct Retained<F> {
    frame: F,
    at: Instant,
}

struct Channel<F> {
    seq: u64,
    last: Option<Retained<F>>,
    subs: HashMap<ConnId, Subscriber<F>>,
}

impl<F> Channel<F> {
    fn new() -> Self {
        Self {
            seq: 0,
            last: None,
            subs: HashMap::new(),
        }
    }

    fn is_disposable(&self) -> bool {
        self.subs.is_empty() && self.last.is_none()
    }
}

/// Number of independently locked parts of the channel map. A scan for
/// expired retained frames locks one part at a time, and publishing to a
/// channel in that part waits for it, so the parts are kept small: with a
/// million channels each holds about a thousand.
const CHANNEL_SHARDS: usize = 1024;

/// Channel registry and fan-out engine.
///
/// `F` is the encoded frame handed to subscribers. It is cloned once per
/// subscriber, so it should be a reference-counted buffer.
pub struct Hub<F> {
    channels: DashMap<Arc<str>, Channel<F>>,
    config: HubConfig,
    stats: Stats,
    next_conn: AtomicU64,
}

impl<F: Clone> Hub<F> {
    /// Creates an empty hub.
    pub fn new(config: HubConfig) -> Self {
        Self {
            channels: DashMap::with_shard_amount(CHANNEL_SHARDS),
            config,
            stats: Stats::default(),
            next_conn: AtomicU64::new(1),
        }
    }

    /// Allocates an identifier for a new connection.
    pub fn next_conn_id(&self) -> ConnId {
        ConnId(self.next_conn.fetch_add(1, Ordering::Relaxed))
    }

    /// Subscribes `conn` to `channel`, creating the channel if needed.
    ///
    /// Subscribing twice is not an error; the newer [`Subscriber`] replaces
    /// the older one and [`Subscribed::already`] is set.
    pub fn subscribe(
        &self,
        channel: &str,
        conn: ConnId,
        subscriber: Subscriber<F>,
    ) -> Result<Subscribed<F>, HubError> {
        if let Some(mut existing) = self.channels.get_mut(channel) {
            return Ok(self.attach(&mut existing, conn, subscriber));
        }
        if self.channel_count() >= self.config.max_channels {
            return Err(HubError::ChannelLimit);
        }
        let mut created = self.create(channel);
        Ok(self.attach(&mut created, conn, subscriber))
    }

    /// Channels currently held. Counted separately because asking the map
    /// would lock every one of its shards.
    fn channel_count(&self) -> usize {
        self.stats.channels.load(Ordering::Relaxed) as usize
    }

    /// Returns the entry for `channel`, adding it if it is not there yet.
    fn create(&self, channel: &str) -> RefMut<'_, Arc<str>, Channel<F>> {
        self.channels.entry(Arc::from(channel)).or_insert_with(|| {
            self.stats.channels.fetch_add(1, Ordering::Relaxed);
            Channel::new()
        })
    }

    fn attach(
        &self,
        channel: &mut Channel<F>,
        conn: ConnId,
        subscriber: Subscriber<F>,
    ) -> Subscribed<F> {
        let already = channel.subs.insert(conn, subscriber).is_some();
        if !already {
            self.stats.subscriptions.fetch_add(1, Ordering::Relaxed);
        }
        let last = channel
            .last
            .as_ref()
            .filter(|retained| !self.is_expired(retained.at, Instant::now()))
            .map(|retained| retained.frame.clone());
        Subscribed {
            seq: channel.seq,
            last,
            already,
        }
    }

    /// `true` once a frame retained at `at` is older than the configured TTL.
    fn is_expired(&self, at: Instant, now: Instant) -> bool {
        self.config
            .retain_ttl
            .is_some_and(|ttl| now.saturating_duration_since(at) >= ttl)
    }

    /// Removes `conn` from `channel`. Returns `false` if it was not subscribed.
    pub fn unsubscribe(&self, channel: &str, conn: ConnId) -> bool {
        let (removed, disposable) = {
            let Some(mut entry) = self.channels.get_mut(channel) else {
                return false;
            };
            let removed = entry.subs.remove(&conn).is_some();
            (removed, entry.is_disposable())
        };
        if removed {
            self.stats.subscriptions.fetch_sub(1, Ordering::Relaxed);
        }
        if disposable {
            let disposed = self
                .channels
                .remove_if(channel, |_, entry| entry.is_disposable());
            if disposed.is_some() {
                self.stats.channels.fetch_sub(1, Ordering::Relaxed);
            }
        }
        removed
    }

    /// Publishes one message to `channel`.
    ///
    /// `encode` receives the sequence number assigned to the message and
    /// returns the frame. It runs once, whatever the number of subscribers.
    pub fn publish(&self, channel: &str, encode: impl FnOnce(u64) -> F) -> PublishOutcome {
        self.stats.published.fetch_add(1, Ordering::Relaxed);

        let mut entry = match self.channels.get_mut(channel) {
            Some(entry) => entry,
            None => {
                let can_retain =
                    self.config.retain_last && self.channel_count() < self.config.max_channels;
                if !can_retain {
                    return PublishOutcome {
                        seq: 0,
                        delivered: 0,
                        dropped: 0,
                        kicked: 0,
                    };
                }
                self.create(channel)
            }
        };

        let state = &mut *entry;
        state.seq += 1;
        let seq = state.seq;
        let frame = encode(seq);

        let policy = self.config.slow_consumer;
        let (mut delivered, mut dropped, mut kicked, mut gone) = (0u64, 0u64, 0u64, 0u64);
        state.subs.retain(
            |_, subscriber| match subscriber.tx.try_send(frame.clone()) {
                Ok(()) => {
                    delivered += 1;
                    true
                }
                Err(TrySendError::Full(_)) => match policy {
                    SlowConsumerPolicy::Drop => {
                        dropped += 1;
                        true
                    }
                    SlowConsumerPolicy::Disconnect => {
                        subscriber.kick.notify_one();
                        kicked += 1;
                        false
                    }
                },
                Err(TrySendError::Closed(_)) => {
                    gone += 1;
                    false
                }
            },
        );

        if self.config.retain_last {
            state.last = Some(Retained {
                frame,
                at: Instant::now(),
            });
        }
        drop(entry);

        Stats::add(&self.stats.delivered, delivered);
        Stats::add(&self.stats.dropped, dropped);
        Stats::add(&self.stats.kicked, kicked);
        if kicked + gone > 0 {
            self.stats
                .subscriptions
                .fetch_sub(kicked + gone, Ordering::Relaxed);
        }

        PublishOutcome {
            seq,
            delivered,
            dropped,
            kicked,
        }
    }

    /// Drops every retained frame that is older than [`HubConfig::retain_ttl`]
    /// as of `now`, and removes channels that are left with no subscribers.
    /// Returns the number of frames dropped.
    ///
    /// Without this, a channel that was published to once is held until the
    /// process exits. The scan write-locks one map shard at a time, and the
    /// whole pass takes milliseconds with many channels, so call it from a
    /// blocking thread, not from a task that serves connections.
    pub fn expire_retained(&self, now: Instant) -> u64 {
        if self.config.retain_ttl.is_none() {
            return 0;
        }
        let (mut expired, mut removed) = (0u64, 0u64);
        self.channels.retain(|_, channel| {
            let stale = channel
                .last
                .as_ref()
                .is_some_and(|retained| self.is_expired(retained.at, now));
            if stale {
                channel.last = None;
                expired += 1;
            }
            let keep = !channel.is_disposable();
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

    /// Returns the current counters.
    pub fn stats(&self) -> StatsSnapshot {
        self.stats.snapshot()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn subscriber(capacity: usize) -> (Subscriber<u64>, mpsc::Receiver<u64>, Arc<Notify>) {
        let (tx, rx) = mpsc::channel(capacity);
        let kick = Arc::new(Notify::new());
        (
            Subscriber {
                tx,
                kick: kick.clone(),
            },
            rx,
            kick,
        )
    }

    fn hub(config: HubConfig) -> Hub<u64> {
        Hub::new(config)
    }

    #[test]
    fn publish_reaches_every_subscriber_with_increasing_seq() {
        let hub = hub(HubConfig::default());
        let (a, b) = (hub.next_conn_id(), hub.next_conn_id());
        let (sub_a, mut rx_a, _) = subscriber(8);
        let (sub_b, mut rx_b, _) = subscriber(8);
        hub.subscribe("odds", a, sub_a).expect("subscribe a");
        hub.subscribe("odds", b, sub_b).expect("subscribe b");

        let first = hub.publish("odds", |seq| seq * 10);
        let second = hub.publish("odds", |seq| seq * 10);

        assert_eq!((first.seq, first.delivered), (1, 2));
        assert_eq!((second.seq, second.delivered), (2, 2));
        assert_eq!(rx_a.try_recv(), Ok(10));
        assert_eq!(rx_a.try_recv(), Ok(20));
        assert_eq!(rx_b.try_recv(), Ok(10));
        assert_eq!(rx_b.try_recv(), Ok(20));
    }

    #[test]
    fn publish_does_not_leak_into_other_channels() {
        let hub = hub(HubConfig::default());
        let conn = hub.next_conn_id();
        let (sub, mut rx, _) = subscriber(8);
        hub.subscribe("a", conn, sub).expect("subscribe");

        let outcome = hub.publish("b", |seq| seq);

        assert_eq!(outcome.delivered, 0);
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn new_subscriber_gets_retained_last_frame() {
        let hub = hub(HubConfig::default());
        hub.publish("odds", |_| 7);
        hub.publish("odds", |_| 9);

        let (sub, _rx, _) = subscriber(8);
        let subscribed = hub
            .subscribe("odds", hub.next_conn_id(), sub)
            .expect("subscribe");

        assert_eq!(subscribed.last, Some(9));
        assert_eq!(subscribed.seq, 2);
        assert!(!subscribed.already);
    }

    #[test]
    fn retained_frame_is_handed_out_only_within_its_ttl() {
        let fresh = hub(HubConfig {
            retain_ttl: Some(Duration::from_secs(3600)),
            ..HubConfig::default()
        });
        fresh.publish("odds", |_| 7);
        let (sub, _rx, _) = subscriber(8);
        let subscribed = fresh
            .subscribe("odds", fresh.next_conn_id(), sub)
            .expect("subscribe");
        assert_eq!(subscribed.last, Some(7));

        // A zero TTL makes every retained frame stale at once.
        let stale = hub(HubConfig {
            retain_ttl: Some(Duration::ZERO),
            ..HubConfig::default()
        });
        stale.publish("odds", |_| 7);
        let (sub, _rx, _) = subscriber(8);
        let subscribed = stale
            .subscribe("odds", stale.next_conn_id(), sub)
            .expect("subscribe");
        assert_eq!(subscribed.last, None);
        assert_eq!(subscribed.seq, 1);
    }

    #[test]
    fn expire_retained_frees_idle_channels_and_keeps_subscribed_ones() {
        let ttl = Duration::from_secs(60);
        let hub = hub(HubConfig {
            retain_ttl: Some(ttl),
            ..HubConfig::default()
        });
        let (sub, _rx, _) = subscriber(8);
        hub.subscribe("busy", hub.next_conn_id(), sub)
            .expect("subscribe");
        hub.publish("busy", |_| 1);
        hub.publish("idle", |_| 2);

        assert_eq!(hub.expire_retained(Instant::now()), 0);
        assert_eq!(hub.stats().channels, 2);

        assert_eq!(hub.expire_retained(Instant::now() + ttl), 2);
        assert_eq!(hub.stats().channels, 1);
        assert_eq!(hub.stats().retained_expired, 2);

        // The subscribed channel keeps counting where it was.
        let (late, _late_rx, _) = subscriber(8);
        let subscribed = hub
            .subscribe("busy", hub.next_conn_id(), late)
            .expect("subscribe");
        assert_eq!((subscribed.seq, subscribed.last), (1, None));
        assert_eq!(hub.publish("busy", |seq| seq).seq, 2);
    }

    #[test]
    fn retained_frames_never_expire_without_a_ttl() {
        let hub = hub(HubConfig::default());
        hub.publish("odds", |_| 7);

        let far_future = Instant::now() + Duration::from_secs(10 * 365 * 24 * 3600);
        assert_eq!(hub.expire_retained(far_future), 0);
        assert_eq!(hub.stats().channels, 1);
    }

    #[test]
    fn retention_off_keeps_nothing() {
        let hub = hub(HubConfig {
            retain_last: false,
            ..HubConfig::default()
        });
        let outcome = hub.publish("odds", |_| 7);
        assert_eq!(outcome.seq, 0);
        assert_eq!(hub.stats().channels, 0);

        let (sub, _rx, _) = subscriber(8);
        let subscribed = hub
            .subscribe("odds", hub.next_conn_id(), sub)
            .expect("subscribe");
        assert_eq!(subscribed.last, None);
    }

    #[test]
    fn drop_policy_skips_frame_for_full_queue() {
        let hub = hub(HubConfig::default());
        let conn = hub.next_conn_id();
        let (sub, mut rx, _) = subscriber(1);
        hub.subscribe("odds", conn, sub).expect("subscribe");

        hub.publish("odds", |seq| seq);
        let overflow = hub.publish("odds", |seq| seq);

        assert_eq!((overflow.delivered, overflow.dropped), (0, 1));
        assert_eq!(rx.try_recv(), Ok(1));
        assert_eq!(hub.stats().subscriptions, 1);
        assert_eq!(hub.stats().dropped, 1);
    }

    #[tokio::test]
    async fn disconnect_policy_evicts_and_notifies_slow_subscriber() {
        let hub = hub(HubConfig {
            slow_consumer: SlowConsumerPolicy::Disconnect,
            ..HubConfig::default()
        });
        let conn = hub.next_conn_id();
        let (sub, _rx, kick) = subscriber(1);
        hub.subscribe("odds", conn, sub).expect("subscribe");

        hub.publish("odds", |seq| seq);
        let overflow = hub.publish("odds", |seq| seq);

        assert_eq!(overflow.kicked, 1);
        assert_eq!(hub.stats().subscriptions, 0);
        tokio::time::timeout(Duration::from_secs(1), kick.notified())
            .await
            .expect("kick notification");
    }

    #[test]
    fn closed_receiver_is_pruned_on_publish() {
        let hub = hub(HubConfig::default());
        let (sub, rx, _) = subscriber(1);
        hub.subscribe("odds", hub.next_conn_id(), sub)
            .expect("subscribe");
        drop(rx);

        let outcome = hub.publish("odds", |seq| seq);

        assert_eq!(outcome.delivered, 0);
        assert_eq!(hub.stats().subscriptions, 0);
    }

    #[test]
    fn unsubscribe_removes_empty_channel_without_retained_value() {
        let hub = hub(HubConfig::default());
        let conn = hub.next_conn_id();
        let (sub, _rx, _) = subscriber(1);
        hub.subscribe("odds", conn, sub).expect("subscribe");

        assert!(hub.unsubscribe("odds", conn));
        assert!(!hub.unsubscribe("odds", conn));
        assert_eq!(hub.stats().channels, 0);
        assert_eq!(hub.stats().subscriptions, 0);
    }

    #[test]
    fn resubscribe_is_idempotent() {
        let hub = hub(HubConfig::default());
        let conn = hub.next_conn_id();
        let (first, _rx1, _) = subscriber(1);
        let (second, mut rx2, _) = subscriber(1);
        hub.subscribe("odds", conn, first).expect("subscribe");
        let again = hub.subscribe("odds", conn, second).expect("resubscribe");

        assert!(again.already);
        assert_eq!(hub.stats().subscriptions, 1);
        hub.publish("odds", |seq| seq);
        assert_eq!(rx2.try_recv(), Ok(1));
    }

    #[test]
    fn channel_limit_is_enforced_for_subscribe() {
        let hub = hub(HubConfig {
            max_channels: 1,
            ..HubConfig::default()
        });
        let conn = hub.next_conn_id();
        let (first, _rx1, _) = subscriber(1);
        let (second, _rx2, _) = subscriber(1);
        hub.subscribe("a", conn, first).expect("subscribe");

        assert_eq!(
            hub.subscribe("b", conn, second).err(),
            Some(HubError::ChannelLimit)
        );
    }
}
