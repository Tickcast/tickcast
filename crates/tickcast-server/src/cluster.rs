//! Several Tickcast servers acting as one, through Redis.
//!
//! A server that accepts a message does not deliver it itself. It hands it
//! to a Lua script in Redis, which gives it the channel's next sequence
//! number, keeps it as the channel's last value, and broadcasts it on one
//! Redis channel, the bus, all in one atomic step. Every server, the one
//! that accepted it included, reads the bus and delivers the message with
//! that number. Every server therefore holds every channel with the same
//! numbers, epochs and last values, so a client can move from one server to
//! another and recover what it missed, as on a single server.
//!
//! A server that starts loads every channel's last value from Redis before
//! it accepts connections, and does so again whenever its connection to the
//! bus is restored.

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use tickcast_protocol::ServerMsg;
use tokio::sync::oneshot;

use crate::config::Config;
use crate::state::{encode, AppState, Published};

const RECONNECT_DELAY: Duration = Duration::from_secs(1);
/// Longest a request to Redis may take.
const REDIS_TIMEOUT: Duration = Duration::from_secs(2);
/// Keys whose state is read in one round trip while loading.
const LOAD_BATCH: usize = 500;
/// Epochs are sent to clients as JSON numbers, which JavaScript keeps exact
/// only up to 53 bits.
const EPOCH_MASK: u64 = (1 << 53) - 1;

/// Numbers a message, keeps it as the channel's last value or not, and
/// broadcasts it, atomically.
///
/// KEYS[1] is the channel's state: `e` its epoch, `s` the sequence number of
/// its newest message, `l` that message if it is retained.
/// ARGV: bus channel, epoch to use if the channel has none, the epoch and
/// sequence number the publishing server already has for it (to continue
/// from if Redis lost the key; `0` if it has none), `1` to retain, key TTL in
/// seconds (`0` for none), the message.
const PUBLISH_SCRIPT: &str = r"
local epoch = redis.call('HGET', KEYS[1], 'e')
if not epoch then
  if ARGV[3] ~= '0' then
    epoch = ARGV[3]
    redis.call('HSET', KEYS[1], 'e', epoch, 's', ARGV[4])
  else
    epoch = ARGV[2]
    redis.call('HSET', KEYS[1], 'e', epoch, 's', 0)
  end
end
local seq = redis.call('HINCRBY', KEYS[1], 's', 1)
if ARGV[5] == '1' then
  redis.call('HSET', KEYS[1], 'l', ARGV[7])
else
  redis.call('HDEL', KEYS[1], 'l')
end
if ARGV[6] ~= '0' then
  redis.call('EXPIRE', KEYS[1], ARGV[6])
end
redis.call('PUBLISH', ARGV[1], epoch .. ' ' .. seq .. ' ' .. ARGV[7])
return {tonumber(epoch), seq}
";

/// Which protocol a message on the bus is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Kind {
    /// Tickcast's own protocol.
    #[serde(rename = "n")]
    Native,
    /// The Pusher protocol.
    #[serde(rename = "p")]
    Pusher,
}

/// A message as it travels between servers: what each needs to encode it
/// for its own clients once it has its number. Short field names, because
/// it is on the bus and in Redis for every message.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Wire<'a> {
    pub(crate) k: Kind,
    /// Kept as the channel's last value.
    pub(crate) r: bool,
    /// Channel name as the client knows it.
    #[serde(borrow)]
    pub(crate) c: &'a str,
    /// Tickcast: the payload. Pusher: the event's data, a JSON string.
    #[serde(borrow)]
    pub(crate) d: &'a RawValue,
    /// Pusher: the event name.
    #[serde(borrow, default, skip_serializing_if = "Option::is_none")]
    pub(crate) e: Option<&'a str>,
    /// Pusher: the socket id of the connection that must not receive it.
    #[serde(borrow, default, skip_serializing_if = "Option::is_none")]
    pub(crate) s: Option<&'a str>,
}

/// Why a message could not be published to the cluster.
#[derive(Debug, thiserror::Error)]
#[error("cluster unavailable: {0}")]
pub(crate) struct Unavailable(#[from] redis::RedisError);

/// This server's link to the others.
pub(crate) struct Cluster {
    client: redis::Client,
    /// Reconnects by itself when Redis goes away and comes back.
    connection: ConnectionManager,
    script: redis::Script,
    bus: String,
    keys: String,
    key_ttl_secs: u64,
    epochs: RandomState,
    minted: AtomicU64,
}

impl Cluster {
    /// Connects to the cluster's Redis; fails if it cannot be reached.
    pub(crate) async fn connect(config: &Config, url: &str) -> anyhow::Result<Self> {
        let client = redis::Client::open(url)?;
        // A publish waits at most this long for Redis before it is refused,
        // and a lost connection is retried in the background, not by it.
        let manager = ConnectionManagerConfig::new()
            .set_connection_timeout(REDIS_TIMEOUT)
            .set_response_timeout(REDIS_TIMEOUT)
            .set_number_of_retries(1)
            .set_max_delay(1000);
        let connection = ConnectionManager::new_with_config(client.clone(), manager).await?;
        let prefix = &config.cluster_prefix;
        Ok(Self {
            client,
            connection,
            script: redis::Script::new(PUBLISH_SCRIPT),
            bus: format!("{prefix}bus"),
            keys: format!("{prefix}c:"),
            key_ttl_secs: config.retain_ttl_secs,
            epochs: RandomState::new(),
            minted: AtomicU64::new(0),
        })
    }

    /// Publishes `wire` to the hub channel `key` on every server. Returns
    /// the sequence number it was given; the message itself reaches this
    /// server's clients through the bus, like everyone else's.
    pub(crate) async fn publish(
        &self,
        state: &AppState,
        key: &str,
        wire: &Wire<'_>,
    ) -> Result<u64, Unavailable> {
        let body = serde_json::to_string(wire).map_err(|error| {
            redis::RedisError::from((
                redis::ErrorKind::TypeError,
                "cannot encode message",
                error.to_string(),
            ))
        })?;
        let minted = self.minted.fetch_add(1, Ordering::Relaxed);
        let candidate = (self.epochs.hash_one(minted) & EPOCH_MASK).max(1);
        // If Redis lost the channel's state, numbering carries on from what
        // this server holds instead of starting a new epoch.
        let (known_epoch, known_seq) = state.hub.numbering(key).unwrap_or((0, 0));
        let mut connection = self.connection.clone();
        let (_epoch, seq): (u64, u64) = self
            .script
            .key(format!("{}{key}", self.keys))
            .arg(&self.bus)
            .arg(candidate)
            .arg(known_epoch)
            .arg(known_seq)
            .arg(if wire.r { "1" } else { "0" })
            .arg(self.key_ttl_secs)
            .arg(body)
            .invoke_async(&mut connection)
            .await?;
        Ok(seq)
    }
}

/// Follows the bus until the server shuts down, reconnecting when Redis goes
/// away. `ready` is told once the first load of retained values is done,
/// which is when the server can take connections.
pub(crate) async fn follow(
    state: Arc<AppState>,
    cluster: Arc<Cluster>,
    ready: oneshot::Sender<()>,
) {
    let mut ready = Some(ready);
    let mut shutdown = state.shutdown.clone();
    loop {
        tokio::select! {
            ended = run(&state, &cluster, &mut ready) => {
                if let Err(error) = ended {
                    tracing::warn!(%error, "cluster bus failed");
                }
            }
            _ = shutdown.changed() => return,
        }
        tracing::info!(delay = ?RECONNECT_DELAY, "reconnecting to the cluster bus");
        tokio::select! {
            () = tokio::time::sleep(RECONNECT_DELAY) => {}
            _ = shutdown.changed() => return,
        }
    }
}

async fn run(
    state: &AppState,
    cluster: &Cluster,
    ready: &mut Option<oneshot::Sender<()>>,
) -> redis::RedisResult<()> {
    let mut pubsub = cluster.client.get_async_pubsub().await?;
    pubsub.subscribe(&cluster.bus).await?;
    // Subscribed first and loaded second: what is published meanwhile waits
    // on the subscription, and whatever the load already covered is
    // recognised by its number and skipped.
    let loaded = load(state, cluster).await?;
    tracing::info!(loaded, "cluster bus followed, retained messages loaded");
    if let Some(ready) = ready.take() {
        let _ = ready.send(());
    }
    let mut messages = pubsub.on_message();
    while let Some(message) = messages.next().await {
        if !apply_line(state, message.get_payload_bytes()) {
            tracing::warn!("skipping a cluster message that cannot be read");
        }
    }
    // The stream only ends when the connection is lost.
    Ok(())
}

/// Loads every channel's retained message from Redis. Returns how many.
async fn load(state: &AppState, cluster: &Cluster) -> redis::RedisResult<usize> {
    let mut connection = cluster.connection.clone();
    let pattern = format!("{}*", cluster.keys);
    let mut cursor: u64 = 0;
    let mut loaded = 0;
    loop {
        let (next, keys): (u64, Vec<String>) = redis::cmd("SCAN")
            .arg(cursor)
            .arg("MATCH")
            .arg(&pattern)
            .arg("COUNT")
            .arg(LOAD_BATCH)
            .query_async(&mut connection)
            .await?;
        if !keys.is_empty() {
            let mut pipe = redis::pipe();
            for key in &keys {
                pipe.cmd("HMGET").arg(key).arg("e").arg("s").arg("l");
            }
            type Row = (Option<u64>, Option<u64>, Option<Vec<u8>>);
            let rows: Vec<Row> = pipe.query_async(&mut connection).await?;
            for (key, row) in keys.iter().zip(rows) {
                let (Some(epoch), Some(seq), Some(last)) = row else {
                    continue;
                };
                let Some(channel) = key.strip_prefix(&cluster.keys) else {
                    continue;
                };
                if apply(state, channel, epoch, seq, &last) {
                    loaded += 1;
                }
            }
        }
        if next == 0 {
            return Ok(loaded);
        }
        cursor = next;
    }
}

/// Applies one message from the bus: `<epoch> <seq> <message>`.
fn apply_line(state: &AppState, line: &[u8]) -> bool {
    let mut parts = line.splitn(3, |byte| *byte == b' ');
    let number =
        |part: Option<&[u8]>| -> Option<u64> { std::str::from_utf8(part?).ok()?.parse().ok() };
    let (Some(epoch), Some(seq), Some(body)) =
        (number(parts.next()), number(parts.next()), parts.next())
    else {
        return false;
    };
    let Ok(wire) = serde_json::from_slice::<Wire>(body) else {
        return false;
    };
    let key = match wire.k {
        Kind::Native => wire.c.to_owned(),
        Kind::Pusher => match state.pusher.as_ref() {
            Some(app) => app.hub_key(wire.c),
            // This server does not speak Pusher; the message is not for it.
            None => return true,
        },
    };
    apply_wire(state, &key, epoch, seq, &wire)
}

/// Applies a retained message loaded from Redis.
fn apply(state: &AppState, key: &str, epoch: u64, seq: u64, body: &[u8]) -> bool {
    match serde_json::from_slice::<Wire>(body) {
        Ok(wire) => apply_wire(state, key, epoch, seq, &wire),
        Err(_) => false,
    }
}

fn apply_wire(state: &AppState, key: &str, epoch: u64, seq: u64, wire: &Wire) -> bool {
    let frame = match wire.k {
        Kind::Native => {
            let data = wire.d.to_owned();
            let channel = wire.c.to_owned();
            Box::new(move |seq| Published {
                text: encode(&ServerMsg::Msg {
                    ch: channel,
                    seq,
                    data,
                }),
                except: None,
            }) as Box<dyn FnOnce(u64) -> Published>
        }
        Kind::Pusher => {
            let (Some(app), Some(event)) = (state.pusher.as_ref(), wire.e) else {
                return state.pusher.is_none();
            };
            let Ok(data) = serde_json::from_str::<String>(wire.d.get()) else {
                return false;
            };
            // A socket id names the one connection, on the server that
            // issued it, that must not get the event.
            let except = wire.s.and_then(|socket_id| app.socket_of(socket_id));
            let text = crate::pusher::frame(event, wire.c, &data);
            Box::new(move |_seq| Published { text, except })
        }
    };
    state.hub.publish_sequenced(key, epoch, seq, wire.r, frame);
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_format_is_short_and_round_trips() {
        let data = RawValue::from_string(r#"{"home":1.85}"#.to_owned()).expect("json");
        let wire = Wire {
            k: Kind::Native,
            r: true,
            c: "match:1",
            d: &data,
            e: None,
            s: None,
        };
        let text = serde_json::to_string(&wire).expect("encodes");
        assert_eq!(
            text,
            r#"{"k":"n","r":true,"c":"match:1","d":{"home":1.85}}"#
        );

        let back: Wire = serde_json::from_str(&text).expect("decodes");
        assert_eq!(
            (back.k, back.r, back.c, back.d.get()),
            (Kind::Native, true, "match:1", r#"{"home":1.85}"#)
        );
    }
}
