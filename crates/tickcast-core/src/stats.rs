use std::sync::atomic::{AtomicU64, Ordering};

/// Lock-free counters updated on the hot path.
#[derive(Debug, Default)]
pub(crate) struct Stats {
    pub(crate) channels: AtomicU64,
    pub(crate) subscriptions: AtomicU64,
    pub(crate) published: AtomicU64,
    pub(crate) delivered: AtomicU64,
    pub(crate) dropped: AtomicU64,
    pub(crate) kicked: AtomicU64,
    pub(crate) retained_expired: AtomicU64,
}

impl Stats {
    pub(crate) fn add(counter: &AtomicU64, n: u64) {
        if n > 0 {
            counter.fetch_add(n, Ordering::Relaxed);
        }
    }

    pub(crate) fn snapshot(&self) -> StatsSnapshot {
        StatsSnapshot {
            channels: self.channels.load(Ordering::Relaxed),
            subscriptions: self.subscriptions.load(Ordering::Relaxed),
            published: self.published.load(Ordering::Relaxed),
            delivered: self.delivered.load(Ordering::Relaxed),
            dropped: self.dropped.load(Ordering::Relaxed),
            kicked: self.kicked.load(Ordering::Relaxed),
            retained_expired: self.retained_expired.load(Ordering::Relaxed),
        }
    }
}

/// Point-in-time view of the hub counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatsSnapshot {
    /// Channels currently held in memory (with subscribers or a retained value).
    pub channels: u64,
    /// Active subscriptions across all channels.
    pub subscriptions: u64,
    /// Messages accepted by [`Hub::publish`](crate::Hub::publish) since start.
    pub published: u64,
    /// Frames placed into subscriber queues since start.
    pub delivered: u64,
    /// Frames dropped because a subscriber queue was full.
    pub dropped: u64,
    /// Subscribers disconnected for being too slow.
    pub kicked: u64,
    /// Retained frames dropped because they outlived the retention TTL.
    pub retained_expired: u64,
}
