//! Transport-agnostic pub/sub hub behind the Tickcast realtime gateway.
//!
//! The hub knows nothing about WebSockets, JSON or authentication. It keeps
//! a short log of already-encoded frames of type `F` for every channel and
//! wakes the channel's subscribers when one is added. Subscribers read from
//! the log at their own pace and hold only their position in it. Encoding a
//! message once, storing it once and cloning a cheap handle per reader is
//! what keeps fan-out to very large channels fast.

mod hub;
mod stats;

pub use hub::{
    ConnId, DrainError, Hub, HubConfig, HubError, PublishOutcome, Resume, Sequenced,
    SlowConsumerPolicy, Subscribed, Subscription,
};
pub use stats::StatsSnapshot;
