//! Wire protocol of the Tickcast realtime gateway (version 1).
//!
//! Every WebSocket text frame is one JSON object with an `op` field. The
//! human-readable specification lives in `docs/protocol.md`; this crate is
//! its source of truth in code and is shared by the server and by clients.

mod channel;
mod message;

pub use channel::{validate_channel, ChannelError, MAX_CHANNEL_LEN};
pub use message::{ClientMsg, ErrorCode, ServerFrame, ServerMsg};
