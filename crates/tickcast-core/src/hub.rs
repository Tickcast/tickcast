use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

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
    /// Upper bound on channels held in memory.
    pub max_channels: usize,
}

impl Default for HubConfig {
    fn default() -> Self {
        Self {
            slow_consumer: SlowConsumerPolicy::default(),
            retain_last: true,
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

struct Channel<F> {
    seq: u64,
    last: Option<F>,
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
            channels: DashMap::new(),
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
        if self.channels.len() >= self.config.max_channels {
            return Err(HubError::ChannelLimit);
        }
        let mut created = self
            .channels
            .entry(Arc::from(channel))
            .or_insert_with(Channel::new);
        Ok(self.attach(&mut created, conn, subscriber))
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
        Subscribed {
            seq: channel.seq,
            last: channel.last.clone(),
            already,
        }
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
            self.channels
                .remove_if(channel, |_, entry| entry.is_disposable());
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
                    self.config.retain_last && self.channels.len() < self.config.max_channels;
                if !can_retain {
                    return PublishOutcome {
                        seq: 0,
                        delivered: 0,
                        dropped: 0,
                        kicked: 0,
                    };
                }
                self.channels
                    .entry(Arc::from(channel))
                    .or_insert_with(Channel::new)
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
            state.last = Some(frame);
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

    /// Returns the current counters.
    pub fn stats(&self) -> StatsSnapshot {
        self.stats.snapshot(self.channels.len())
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
