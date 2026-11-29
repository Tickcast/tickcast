//! Transport-agnostic pub/sub hub behind the Tickcast realtime gateway.
//!
//! The hub knows nothing about WebSockets, JSON or authentication. It maps
//! channel names to subscribers and pushes an already-encoded frame of type
//! `F` into each subscriber's bounded queue. Encoding a message once and
//! cloning a cheap handle per subscriber is what keeps fan-out to very large
//! channels fast.

mod hub;
mod stats;

pub use hub::{
    ConnId, Hub, HubConfig, HubError, PublishOutcome, SlowConsumerPolicy, Subscribed, Subscriber,
};
pub use stats::StatsSnapshot;
