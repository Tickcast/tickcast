//! Optional ingest path: forward Redis pub/sub messages to Tickcast channels.
//!
//! A backend that already publishes to Redis needs no code change: Tickcast
//! pattern-subscribes to `<prefix>*` and treats the rest of the Redis channel
//! name as the Tickcast channel.

use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use serde_json::value::RawValue;

use crate::state::AppState;

const RECONNECT_DELAY: Duration = Duration::from_secs(2);

/// Runs until the process exits, reconnecting whenever Redis goes away.
pub(crate) async fn run(state: Arc<AppState>, url: String) {
    let client = match redis::Client::open(url) {
        Ok(client) => client,
        Err(error) => {
            tracing::error!(%error, "invalid Redis URL; Redis ingest is disabled");
            return;
        }
    };
    loop {
        if let Err(error) = forward(&client, &state).await {
            tracing::warn!(%error, "Redis ingest failed");
        }
        tracing::info!(delay = ?RECONNECT_DELAY, "reconnecting to Redis");
        tokio::time::sleep(RECONNECT_DELAY).await;
    }
}

async fn forward(client: &redis::Client, state: &AppState) -> redis::RedisResult<()> {
    let prefix = state.config.redis_prefix.as_str();
    let mut pubsub = client.get_async_pubsub().await?;
    pubsub.psubscribe(format!("{prefix}*")).await?;
    tracing::info!(pattern = %format!("{prefix}*"), "Redis ingest subscribed");

    let mut messages = pubsub.on_message();
    while let Some(message) = messages.next().await {
        let Some(channel) = message.get_channel_name().strip_prefix(prefix) else {
            continue;
        };
        let payload: String = match message.get_payload() {
            Ok(payload) => payload,
            Err(error) => {
                tracing::warn!(channel, %error, "skipping non-UTF-8 Redis payload");
                continue;
            }
        };
        if payload.len() > state.config.max_payload_bytes {
            tracing::warn!(
                channel,
                bytes = payload.len(),
                "skipping oversized Redis payload"
            );
            continue;
        }
        if let Err(error) = state.publish(channel, to_json(payload)) {
            tracing::warn!(channel, %error, "skipping Redis message for invalid channel");
        }
    }
    // The stream only ends when the connection is lost.
    Ok(())
}

/// Passes JSON payloads through untouched and wraps anything else as a JSON string.
fn to_json(payload: String) -> Box<RawValue> {
    match serde_json::from_str::<&RawValue>(&payload) {
        Ok(_) => RawValue::from_string(payload),
        Err(_) => serde_json::value::to_raw_value(&payload),
    }
    .unwrap_or_else(|_| RawValue::NULL.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_payloads_pass_through() {
        assert_eq!(to_json(r#"{"a":1}"#.into()).get(), r#"{"a":1}"#);
        assert_eq!(to_json("42".into()).get(), "42");
    }

    #[test]
    fn plain_text_becomes_a_json_string() {
        assert_eq!(to_json("goal!".into()).get(), r#""goal!""#);
        assert_eq!(to_json(r#"say "hi""#.into()).get(), r#""say \"hi\"""#);
    }
}
