//! Background task that tidies the hub: it frees messages no subscriber can
//! still be waiting for, retained messages past their TTL, and channels left
//! with nothing.
//!
//! The hub tidies a channel whenever it is published to, and never hands an
//! expired message to a new subscriber. This task is what gives the memory
//! back for channels that have gone quiet.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::time::MissedTickBehavior;

use crate::state::AppState;

/// Scans the hub every `period` until the server shuts down.
pub(crate) async fn sweep(state: Arc<AppState>, period: Duration) {
    let mut tick = tokio::time::interval(period);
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
        let scan = tokio::task::spawn_blocking(move || hub_owner.hub.sweep(Instant::now()));
        match scan.await {
            Ok(0) => {}
            Ok(expired) => tracing::debug!(expired, "dropped expired retained messages"),
            Err(error) => tracing::warn!(%error, "hub scan failed"),
        }
    }
}
