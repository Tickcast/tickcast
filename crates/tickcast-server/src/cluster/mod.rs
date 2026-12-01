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
//! Following the bus, a server:
//!
//! 1. subscribes to it, buffering what arrives;
//! 2. loads every channel's state from Redis: last values, and the newest
//!    number of channels it holds without one;
//! 3. raises Redis's numbering wherever this server has delivered further,
//!    as after Redis was restored from a backup, so that no number is used
//!    twice;
//! 4. publishes a marker of its own and applies the buffered messages. A
//!    message the server already has is expected until the marker comes
//!    back, since the load covered it; after the marker it means the
//!    numbering went backwards, and the server skips a number in Redis so
//!    that clients see a gap rather than nothing;
//! 5. then applies the bus as it comes, and expects to hear from it: every
//!    server publishes a heartbeat, and a bus silent for three of them is
//!    taken as a dead connection and followed again from step 1.
//!
//! The server takes connections only once it has been through step 4 once,
//! and reports itself not ready (`/readyz`) whenever it is not at step 5.
//!
//! Pusher presence channels and client events are in [`presence`].

pub(crate) mod presence;

use std::collections::hash_map::RandomState;
use std::collections::HashMap;
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use tickcast_core::Sequenced;
use tickcast_protocol::ServerMsg;
use tokio::sync::{mpsc, oneshot};

use crate::config::Config;
use crate::state::{encode, AppState, Published};

const RECONNECT_DELAY: Duration = Duration::from_secs(1);
/// Longest a request on the publish path may wait for Redis.
const REDIS_TIMEOUT: Duration = Duration::from_secs(2);
/// Longest one batch of the load may take; a batch can carry many large
/// retained messages.
const LOAD_TIMEOUT: Duration = Duration::from_secs(30);
/// Channels read in one round trip.
const BATCH: usize = 200;
/// Bus messages that may wait to be applied. A server that falls this far
/// behind follows the bus again from the start, which reloads.
const BUS_BACKLOG: usize = 100_000;
/// Epochs are sent to clients as JSON numbers, which JavaScript keeps exact
/// only up to 53 bits.
const EPOCH_MASK: u64 = (1 << 53) - 1;

/// Numbers a message, keeps it as the channel's last value or not, and
/// broadcasts it, atomically.
///
/// KEYS[1] is the channel's state: `e` its epoch, `s` the sequence number of
/// its newest message, `l` that message if it is retained. KEYS[2] is the
/// channel's presence members: while it exists the state does not expire,
/// since members' lists depend on the numbering going on.
/// ARGV: bus channel; epoch to use if the channel has none; the epoch and
/// sequence number the publishing server holds for it (`0` if none), which
/// the numbering never goes below; `1` to retain; key TTL in seconds (`0`
/// for none); the message.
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
elseif epoch == ARGV[3] then
  local s = tonumber(redis.call('HGET', KEYS[1], 's') or '0')
  if s < tonumber(ARGV[4]) then
    redis.call('HSET', KEYS[1], 's', ARGV[4])
  end
end
local seq = redis.call('HINCRBY', KEYS[1], 's', 1)
if ARGV[5] == '1' then
  redis.call('HSET', KEYS[1], 'l', ARGV[7])
else
  redis.call('HDEL', KEYS[1], 'l')
end
if redis.call('EXISTS', KEYS[2]) == 1 then
  redis.call('PERSIST', KEYS[1])
elseif ARGV[6] ~= '0' then
  redis.call('EXPIRE', KEYS[1], ARGV[6])
end
redis.call('PUBLISH', ARGV[1], epoch .. ' ' .. seq .. ' ' .. ARGV[7])
return {tonumber(epoch), seq}
";

/// Makes sure a channel's numbering in Redis is at least `seq` in `epoch`:
/// sets it if the channel has no state, raises it if it is lower in the same
/// epoch, and leaves another epoch alone. ARGV: epoch, seq, key TTL (`0`
/// for none). Returns 1 if it changed anything.
const RAISE_SCRIPT: &str = r"
local epoch = redis.call('HGET', KEYS[1], 'e')
if not epoch then
  redis.call('HSET', KEYS[1], 'e', ARGV[1], 's', ARGV[2])
  if ARGV[3] ~= '0' then
    redis.call('EXPIRE', KEYS[1], ARGV[3])
  end
  return 1
end
if epoch == ARGV[1] and tonumber(redis.call('HGET', KEYS[1], 's') or '0') < tonumber(ARGV[2]) then
  redis.call('HSET', KEYS[1], 's', ARGV[2])
  return 1
end
return 0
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
    /// Pusher: the application, so that servers of another one that share
    /// the Redis ignore it.
    #[serde(borrow, default, skip_serializing_if = "Option::is_none")]
    pub(crate) a: Option<&'a str>,
    /// Pusher: the user who sent a client event on a presence channel.
    #[serde(borrow, default, skip_serializing_if = "Option::is_none")]
    pub(crate) u: Option<&'a str>,
}

/// Why a message could not be published to the cluster.
#[derive(Debug, thiserror::Error)]
#[error("cluster unavailable: {0}")]
pub(crate) struct Unavailable(#[from] redis::RedisError);

/// Why following the bus stopped.
#[derive(Debug, thiserror::Error)]
enum BusError {
    #[error(transparent)]
    Redis(#[from] redis::RedisError),
    #[error("the bus was silent for {0:?}; taking the connection for dead")]
    Silent(Duration),
    #[error("this server fell {BUS_BACKLOG} messages behind the bus")]
    Overflow,
}

impl BusError {
    /// Whether trying again may help. Anything else, such as a Redis user
    /// that may not subscribe, needs an operator.
    fn is_transient(&self) -> bool {
        match self {
            Self::Redis(error) => {
                error.is_io_error()
                    || error.is_timeout()
                    || error.is_connection_dropped()
                    || error.is_connection_refusal()
            }
            Self::Silent(_) | Self::Overflow => true,
        }
    }
}

/// This server's link to the others.
pub(crate) struct Cluster {
    client: redis::Client,
    /// For the publish path. Reconnects by itself when Redis goes away.
    connection: ConnectionManager,
    publish: redis::Script,
    raise: redis::Script,
    bus: String,
    keys: String,
    key_ttl_secs: u64,
    heartbeat: Duration,
    /// Tells this server's own markers and heartbeats from others'.
    id: u64,
    epochs: RandomState,
    minted: AtomicU64,
    /// Following the bus at the moment; see the module documentation.
    following: AtomicBool,
    /// New messages whose number the server already had.
    stale: AtomicU64,
    /// Pusher presence channels and client events.
    pub(crate) presence: presence::Presence,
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
        let epochs = RandomState::new();
        let prefix = &config.cluster_prefix;
        let id = epochs.hash_one("server id");
        Ok(Self {
            client,
            connection,
            publish: redis::Script::new(PUBLISH_SCRIPT),
            raise: redis::Script::new(RAISE_SCRIPT),
            bus: format!("{prefix}bus"),
            keys: format!("{prefix}c:"),
            key_ttl_secs: config.retain_ttl_secs,
            heartbeat: Duration::from_millis(config.cluster_heartbeat_ms),
            id,
            epochs,
            minted: AtomicU64::new(0),
            following: AtomicBool::new(false),
            stale: AtomicU64::new(0),
            presence: presence::Presence::new(prefix, id, config.cluster_client_event_backlog),
        })
    }

    /// Whether this server is following the bus, so delivering everything.
    pub(crate) fn is_following(&self) -> bool {
        self.following.load(Ordering::Relaxed)
    }

    /// New messages that arrived with a number the server already had.
    pub(crate) fn stale_messages(&self) -> u64 {
        self.stale.load(Ordering::Relaxed)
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
        self.publish_body(state, key, wire.r, body).await
    }

    /// An epoch for a channel that Redis has none for, should this publish
    /// be its first.
    fn candidate_epoch(&self) -> u64 {
        let minted = self.minted.fetch_add(1, Ordering::Relaxed);
        (self.epochs.hash_one(minted) & EPOCH_MASK).max(1)
    }

    /// [`Cluster::publish`] for a message already encoded.
    async fn publish_body(
        &self,
        state: &AppState,
        key: &str,
        retain: bool,
        body: String,
    ) -> Result<u64, Unavailable> {
        let (keys, args) = self.publish_arguments(state, key, retain, body);
        let mut invocation = self.publish.prepare_invoke();
        for key in keys {
            invocation.key(key);
        }
        for arg in args {
            invocation.arg(arg);
        }
        let mut connection = self.connection.clone();
        let (_epoch, seq): (u64, u64) = invocation.invoke_async(&mut connection).await?;
        Ok(seq)
    }

    /// The keys and arguments of `PUBLISH_SCRIPT` for publishing `body` to
    /// the hub channel `key`.
    fn publish_arguments(
        &self,
        state: &AppState,
        key: &str,
        retain: bool,
        body: String,
    ) -> ([String; 2], [String; 7]) {
        // What this server has delivered: the numbering never goes below it,
        // and carries on from it if Redis lost the channel's state.
        let (known_epoch, known_seq) = state.hub.numbering(key).unwrap_or((0, 0));
        (
            [self.key(key), self.presence.members_key(key)],
            [
                self.bus.clone(),
                self.candidate_epoch().to_string(),
                known_epoch.to_string(),
                known_seq.to_string(),
                if retain { "1" } else { "0" }.to_owned(),
                self.key_ttl_secs.to_string(),
                body,
            ],
        )
    }

    fn key(&self, channel: &str) -> String {
        format!("{}{channel}", self.keys)
    }

    /// Makes Redis's numbering of `channel` at least `seq` in `epoch`.
    async fn raise(&self, channel: &str, epoch: u64, seq: u64) -> redis::RedisResult<()> {
        let mut connection = self.connection.clone();
        let _: i64 = self
            .raise
            .key(self.key(channel))
            .arg(epoch)
            .arg(seq)
            .arg(self.key_ttl_secs)
            .invoke_async(&mut connection)
            .await?;
        Ok(())
    }
}

/// Follows the bus until the server shuts down, following it again whenever
/// it is lost. `ready` is told once the server has caught up for the first
/// time, which is when it can take connections, or why it never will.
pub(crate) async fn follow(
    state: Arc<AppState>,
    cluster: Arc<Cluster>,
    ready: oneshot::Sender<Result<(), String>>,
) {
    let mut ready = Some(ready);
    let mut shutdown = state.shutdown.clone();
    tokio::spawn(heartbeat(
        state.clone(),
        cluster.clone(),
        state.shutdown.clone(),
    ));
    tokio::spawn(presence::run(
        state.clone(),
        cluster.clone(),
        state.shutdown.clone(),
    ));
    for run in 1u64.. {
        let ended = tokio::select! {
            ended = follow_once(&state, &cluster, run, &mut ready) => ended,
            _ = shutdown.changed() => return,
        };
        cluster.following.store(false, Ordering::Relaxed);
        match ended {
            Ok(()) => tracing::warn!("cluster bus connection closed"),
            Err(error) if ready.is_some() && !error.is_transient() => {
                if let Some(ready) = ready.take() {
                    let _ = ready.send(Err(error.to_string()));
                }
                return;
            }
            Err(error) => tracing::warn!(%error, "cluster bus failed"),
        }
        tracing::info!(delay = ?RECONNECT_DELAY, "following the cluster bus again");
        tokio::select! {
            () = tokio::time::sleep(RECONNECT_DELAY) => {}
            _ = shutdown.changed() => return,
        }
    }
}

/// Publishes this server's heartbeat on the bus until shutdown. Every
/// server's follower hears it, which is how a silent bus is noticed. It is
/// also when presence connections of servers gone silent are cleaned up.
async fn heartbeat(
    state: Arc<AppState>,
    cluster: Arc<Cluster>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let mut tick = tokio::time::interval(cluster.heartbeat);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let line = format!("~ {}", cluster.id);
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = shutdown.changed() => return,
        }
        let mut connection = cluster.connection.clone();
        // A failure is noticed by the followers' silence; nothing to do here.
        let _: redis::RedisResult<i64> = redis::cmd("PUBLISH")
            .arg(&cluster.bus)
            .arg(&line)
            .query_async(&mut connection)
            .await;
        if state.pusher.is_some() {
            if let Err(error) = presence::heartbeat(&state, &cluster).await {
                tracing::debug!(%error, "cluster presence heartbeat failed");
            }
        }
    }
}

/// Stops a task when dropped.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn follow_once(
    state: &AppState,
    cluster: &Cluster,
    run: u64,
    ready: &mut Option<oneshot::Sender<Result<(), String>>>,
) -> Result<(), BusError> {
    // 1. Subscribe, and move what arrives into a bounded queue right away:
    //    the client library would otherwise buffer it without limit.
    let mut pubsub = cluster.client.get_async_pubsub().await?;
    pubsub.subscribe(&cluster.bus).await?;
    let mut stream = pubsub.into_on_message();
    let (sender, mut lines) = mpsc::channel::<Vec<u8>>(BUS_BACKLOG);
    let overflowed = Arc::new(AtomicBool::new(false));
    let overflow = overflowed.clone();
    let _forward = AbortOnDrop(tokio::spawn(async move {
        while let Some(message) = stream.next().await {
            if sender
                .try_send(message.get_payload_bytes().to_vec())
                .is_err()
            {
                overflow.store(true, Ordering::Relaxed);
                return;
            }
        }
    }));

    // 2. and 3.
    let loaded = load(state, cluster).await?;
    let raised = reconcile(state, cluster, &loaded).await?;
    tracing::info!(channels = loaded.len(), raised, "cluster channels loaded");
    // Redis may have lost presence connections while this server was not
    // following, or this server missed taking some off.
    if state.pusher.is_some() {
        cluster.presence.resync();
    }

    // 4. The marker: everything before it may repeat what the load covered.
    let marker = format!("! {} {run}", cluster.id).into_bytes();
    let mut connection = cluster.connection.clone();
    let _: i64 = redis::cmd("PUBLISH")
        .arg(&cluster.bus)
        .arg(&marker)
        .query_async(&mut connection)
        .await?;
    let mut caught_up = false;

    // 5.
    let silence = cluster.heartbeat * 3;
    loop {
        let line = match tokio::time::timeout(silence, lines.recv()).await {
            Err(_) => return Err(BusError::Silent(silence)),
            Ok(None) if overflowed.load(Ordering::Relaxed) => return Err(BusError::Overflow),
            // The subscription ended: the connection was lost.
            Ok(None) => return Ok(()),
            Ok(Some(line)) => line,
        };
        match line.first() {
            Some(b'~') => continue,
            Some(b'!') => {
                if !caught_up && line == marker {
                    caught_up = true;
                    cluster.following.store(true, Ordering::Relaxed);
                    if let Some(ready) = ready.take() {
                        let _ = ready.send(Ok(()));
                    }
                }
                continue;
            }
            _ => {}
        }
        match apply_line(state, &line) {
            Applied::Stale { key, epoch, head } if caught_up => {
                // The numbering went backwards: Redis was behind what this
                // server delivered. The message cannot be delivered under a
                // number clients already have; skipping one number makes the
                // loss show as a gap for them, and keeps it from recurring.
                cluster.stale.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(channel = %key, epoch, head, "cluster numbering went backwards");
                cluster.raise(&key, epoch, head + 1).await?;
            }
            Applied::Unreadable => {
                tracing::warn!("skipping a cluster message that cannot be read");
            }
            Applied::Stale { .. } | Applied::Done => {}
        }
    }
}

/// What applying a bus message did.
enum Applied {
    Done,
    /// The channel already had the message's number.
    Stale {
        key: String,
        epoch: u64,
        head: u64,
    },
    Unreadable,
}

/// Each channel's numbering as Redis has it.
type Loaded = HashMap<String, (u64, u64)>;

/// Loads every channel's state from Redis: retained messages, and the newest
/// number of channels this server holds without one.
async fn load(state: &AppState, cluster: &Cluster) -> redis::RedisResult<Loaded> {
    // A connection of its own: a batch of large messages may take longer
    // than a publish may wait.
    let settings = redis::AsyncConnectionConfig::new()
        .set_response_timeout(LOAD_TIMEOUT)
        .set_connection_timeout(REDIS_TIMEOUT);
    let mut connection = cluster
        .client
        .get_multiplexed_async_connection_with_config(&settings)
        .await?;
    let pattern = format!("{}*", cluster.keys);
    let ttl_ms = cluster.key_ttl_secs.saturating_mul(1000);
    let mut loaded = Loaded::new();
    let mut cursor: u64 = 0;
    loop {
        let (next, keys): (u64, Vec<String>) = redis::cmd("SCAN")
            .arg(cursor)
            .arg("MATCH")
            .arg(&pattern)
            .arg("COUNT")
            .arg(BATCH)
            .query_async(&mut connection)
            .await?;
        if !keys.is_empty() {
            let mut pipe = redis::pipe();
            for key in &keys {
                pipe.cmd("HMGET").arg(key).arg("e").arg("s").arg("l");
                pipe.cmd("PTTL").arg(key);
            }
            let replies: Vec<redis::Value> = pipe.query_async(&mut connection).await?;
            for (key, reply) in keys.iter().zip(replies.chunks(2)) {
                let [state_reply, ttl_reply] = reply else {
                    continue;
                };
                // A key of another shape under the prefix is skipped, not
                // allowed to stop the load.
                type Row = (Option<u64>, Option<u64>, Option<Vec<u8>>);
                let Ok((Some(epoch), Some(seq), last)) =
                    redis::from_redis_value::<Row>(state_reply)
                else {
                    continue;
                };
                let Some(channel) = key.strip_prefix(&cluster.keys) else {
                    continue;
                };
                loaded.insert(channel.to_owned(), (epoch, seq));
                match last {
                    Some(last) => {
                        // How long ago it was published, from what is left of
                        // the key's life, which each publish renews.
                        let left = redis::from_redis_value::<i64>(ttl_reply).unwrap_or(-1);
                        let age = match u64::try_from(left) {
                            Ok(left) if ttl_ms > 0 => {
                                Duration::from_millis(ttl_ms.saturating_sub(left))
                            }
                            _ => Duration::ZERO,
                        };
                        apply_loaded(state, channel, epoch, seq, age, &last);
                    }
                    None => state.hub.advance(channel, epoch, seq),
                }
            }
        }
        if next == 0 {
            return Ok(loaded);
        }
        cursor = next;
    }
}

/// Raises Redis's numbering of every channel this server has delivered
/// further than Redis knows, as after Redis lost data or came back from an
/// older copy. Without it, Redis would hand out numbers already used.
/// Returns how many channels it raised.
async fn reconcile(
    state: &AppState,
    cluster: &Cluster,
    loaded: &Loaded,
) -> redis::RedisResult<usize> {
    let behind: Vec<_> = state
        .hub
        .numbered()
        .into_iter()
        .filter(|(channel, epoch, head)| match loaded.get(&**channel) {
            Some((loaded_epoch, loaded_seq)) => loaded_epoch == epoch && loaded_seq < head,
            None => true,
        })
        .collect();
    for (channel, epoch, head) in &behind {
        cluster.raise(channel, *epoch, *head).await?;
    }
    Ok(behind.len())
}

/// Applies one message from the bus: `<epoch> <seq> <message>`.
fn apply_line(state: &AppState, line: &[u8]) -> Applied {
    let mut parts = line.splitn(3, |byte| *byte == b' ');
    let number =
        |part: Option<&[u8]>| -> Option<u64> { std::str::from_utf8(part?).ok()?.parse().ok() };
    let (Some(epoch), Some(seq), Some(body)) =
        (number(parts.next()), number(parts.next()), parts.next())
    else {
        return Applied::Unreadable;
    };
    let Ok(wire) = serde_json::from_slice::<Wire>(body) else {
        return Applied::Unreadable;
    };
    let key = match wire.k {
        Kind::Native => wire.c.to_owned(),
        Kind::Pusher => match state.pusher.as_ref() {
            Some(app) if wire.a.is_none_or(|id| app.id() == id) => app.hub_key(wire.c),
            // Not for this server's Pusher application, or it has none.
            _ => return Applied::Done,
        },
    };
    match apply_wire(state, &key, epoch, seq, Duration::ZERO, &wire) {
        Some(Sequenced::Held { head }) => Applied::Stale { key, epoch, head },
        Some(Sequenced::Published(_)) | None => Applied::Done,
    }
}

/// Applies a retained message loaded from Redis.
fn apply_loaded(state: &AppState, key: &str, epoch: u64, seq: u64, age: Duration, body: &[u8]) {
    if let Ok(wire) = serde_json::from_slice::<Wire>(body) {
        apply_wire(state, key, epoch, seq, age, &wire);
    }
}

/// Hands a message to the hub. `None` if it is not for this server.
fn apply_wire(
    state: &AppState,
    key: &str,
    epoch: u64,
    seq: u64,
    age: Duration,
    wire: &Wire,
) -> Option<Sequenced> {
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
            let app = state.pusher.as_ref()?;
            if wire.a.is_some_and(|id| app.id() != id) {
                return None;
            }
            let event = wire.e?;
            let data = serde_json::from_str::<String>(wire.d.get()).ok()?;
            // A socket id names the one connection, on the server that
            // issued it, that must not get the event.
            let except = wire.s.and_then(|socket_id| app.socket_of(socket_id));
            let text = crate::pusher::frame_from(event, wire.c, &data, wire.u);
            Box::new(move |_seq| Published { text, except })
        }
    };
    Some(
        state
            .hub
            .publish_sequenced(key, epoch, seq, wire.r, age, frame),
    )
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
            a: None,
            u: None,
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
