//! Background task that frees retained messages once they outlive their TTL.
//!
//! The hub already refuses to hand an expired message to a new subscriber;
//! this task is what gives the memory back.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::time::MissedTickBehavior;

use crate::state::AppState;

/// Bounds on how often the hub is scanned, whatever the TTL.
const MIN_PERIOD: Duration = Duration::from_secs(1);
const MAX_PERIOD: Duration = Duration::from_secs(60);

/// Scans the hub for expired retained messages until the server shuts down.
pub(crate) async fn sweep(state: Arc<AppState>, ttl: Duration) {
    let mut tick = tokio::time::interval((ttl / 2).clamp(MIN_PERIOD, MAX_PERIOD));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut shutdown = state.shutdown.clone();
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = shutdown.changed() => return,
        }
        // The scan locks one hub shard at a time and can take milliseconds
        // with many channels, so it stays off the threads serving connections.
        let hub_owner = state.clone();
        let scan =
            tokio::task::spawn_blocking(move || hub_owner.hub.expire_retained(Instant::now()));
        match scan.await {
            Ok(0) => {}
            Ok(expired) => tracing::debug!(expired, "dropped expired retained messages"),
            Err(error) => tracing::warn!(%error, "retained message scan failed"),
        }
    }
}
