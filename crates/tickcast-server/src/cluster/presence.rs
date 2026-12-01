//! Presence channels and client events across the servers of a cluster.
//!
//! A presence channel's members are kept in Redis, in one hash per channel:
//! which user each connection, on whichever server, joined as; for each
//! user its connection count, `user_info` and the event that announces its
//! departure; and for each server its connection count. Lua scripts change
//! it atomically, and a change that adds or removes a user publishes the
//! member event on the channel like any other message: numbered by the
//! channel's sequence and delivered from the bus by every server. A joining
//! connection is given the member list together with the position it is
//! true at, and its subscription skips everything up to that position, so
//! it sees every later change exactly once. While a channel has members its
//! numbering does not expire, since their lists depend on it.
//!
//! Everything this server sends to Redis for presence and client events
//! goes through one ordered queue, the outbox, so that one connection's
//! joins, leaves and events reach Redis in the order it made them. Up to
//! [`WINDOW`] requests are in flight at a time, sent in queue order as plain
//! `EVALSHA`: a script Redis has lost is a failure, never a reload and retry
//! that would reach Redis after requests queued behind it. Client events
//! waiting in the queue are capped by `--cluster-client-event-backlog`;
//! joins and leaves are not, as every connection has at most one join
//! waiting and leaves each channel once.
//!
//! A server that stops is cleaned up by the others: every server records its
//! heartbeat with Redis's clock, and one that sees a server silent for
//! [`DEAD_AFTER_HEARTBEATS`] heartbeats takes that server's connections off
//! every channel, announcing the users who leave with them. A server that
//! finds it was taken for dead, or whose requests failed, resyncs: it puts
//! back the connections Redis lost and drops what Redis holds for it beyond
//! its own.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use dashmap::DashMap;
use futures_util::stream::{FuturesOrdered, FuturesUnordered, StreamExt};
use serde_json::value::RawValue;
use tickcast_core::ConnId;
use tokio::sync::{mpsc, oneshot, watch};

use super::{Cluster, Kind, Wire, PUBLISH_SCRIPT, REDIS_TIMEOUT};
use crate::pusher::presence::{list_frame, member_bytes, Joining, Limits};
use crate::state::{AppState, Frame};

/// Requests to Redis in flight at once from the outbox, and from a resync.
const WINDOW: usize = 64;
/// Heartbeats a server may miss before the others take it for dead.
pub(super) const DEAD_AFTER_HEARTBEATS: u32 = 5;

/// Lua shared by the scripts below. Their ARGV start the same way: the bus,
/// an epoch for a channel that has none, the epoch and sequence number this
/// server holds for the channel, the state's TTL in seconds, and the prefix
/// of the servers' sets of members hashes.
const COMMON: &str = r"
local function publish_on(state, members, body)
  local epoch = redis.call('HGET', state, 'e')
  if not epoch then
    if ARGV[3] ~= '0' then
      epoch = ARGV[3]
      redis.call('HSET', state, 'e', epoch, 's', ARGV[4])
    else
      epoch = ARGV[2]
      redis.call('HSET', state, 'e', epoch, 's', 0)
    end
  elseif epoch == ARGV[3] then
    local s = tonumber(redis.call('HGET', state, 's') or '0')
    if s < tonumber(ARGV[4]) then
      redis.call('HSET', state, 's', ARGV[4])
    end
  end
  local seq = redis.call('HINCRBY', state, 's', 1)
  redis.call('HDEL', state, 'l')
  if redis.call('EXISTS', members) == 1 then
    redis.call('PERSIST', state)
  elseif ARGV[5] ~= '0' then
    redis.call('EXPIRE', state, ARGV[5])
  end
  redis.call('PUBLISH', ARGV[1], epoch .. ' ' .. seq .. ' ' .. body)
end

local function drop_connection(state, members, field, user)
  redis.call('HDEL', members, field)
  local server = string.match(field, '^c:(%d+):')
  if server and redis.call('HINCRBY', members, 'k:' .. server, -1) <= 0 then
    redis.call('HDEL', members, 'k:' .. server)
    redis.call('SREM', ARGV[6] .. server, members)
  end
  if redis.call('HINCRBY', members, 'u:' .. user, -1) > 0 then
    return false
  end
  local body = redis.call('HGET', members, 'r:' .. user)
  local bytes = redis.call('HGET', members, 'w:' .. user) or '0'
  redis.call('HDEL', members, 'u:' .. user, 'i:' .. user, 'r:' .. user, 'w:' .. user)
  redis.call('HINCRBY', members, 'b', -tonumber(bytes))
  if redis.call('HINCRBY', members, 'n', -1) <= 0 then
    redis.call('DEL', members)
  end
  if body then
    publish_on(state, members, body)
  end
  return true
end
";

/// Adds a connection to a presence channel, and its user if new, then
/// returns the members and the position they are true at.
///
/// KEYS: channel state, members hash, this server's set of members hashes,
/// the servers' heartbeats. ARGV after the common ones: this server's id;
/// the connection's field; user id; user info (empty for none); the events
/// that announce the user's arrival and departure; most users; the user's
/// bytes in the member list, and the most the members may take.
/// Returns `{'ok', epoch, seq, {field, value, ...}, added, registered}`
/// with the `u:` and `i:` fields of the members hash, 1 if the user is new
/// to the channel and 1 if this server was missing from the heartbeats,
/// `{'full'}` or `{'large'}`.
const JOIN: &str = r"
local state, m = KEYS[1], KEYS[2]
local added, registered = 0, 0
if redis.call('HEXISTS', m, ARGV[8]) == 0 then
  local user = ARGV[9]
  if redis.call('HEXISTS', m, 'u:' .. user) == 1 then
    redis.call('HINCRBY', m, 'u:' .. user, 1)
  else
    if tonumber(redis.call('HGET', m, 'n') or '0') >= tonumber(ARGV[13]) then
      return {'full'}
    end
    if tonumber(redis.call('HGET', m, 'b') or '0') + tonumber(ARGV[14]) > tonumber(ARGV[15]) then
      return {'large'}
    end
    redis.call('HSET', m, 'u:' .. user, 1, 'i:' .. user, ARGV[10], 'r:' .. user, ARGV[12], 'w:' .. user, ARGV[14])
    redis.call('HINCRBY', m, 'n', 1)
    redis.call('HINCRBY', m, 'b', ARGV[14])
    publish_on(state, m, ARGV[11])
    added = 1
  end
  redis.call('HSET', m, ARGV[8], user)
  redis.call('HINCRBY', m, 'k:' .. ARGV[7], 1)
  redis.call('SADD', KEYS[3], m)
  -- A server that has connections can be taken for dead, and cleaned up
  -- after, even if its first heartbeat never arrives.
  local t = redis.call('TIME')
  local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
  registered = redis.call('ZADD', KEYS[4], 'NX', string.format('%d', now), ARGV[7])
end
if redis.call('EXISTS', state) == 1 then
  redis.call('PERSIST', state)
end
local list = {}
local fields = redis.call('HGETALL', m)
for i = 1, #fields, 2 do
  local kind = string.sub(fields[i], 1, 2)
  if kind == 'u:' or kind == 'i:' then
    list[#list + 1] = fields[i]
    list[#list + 1] = fields[i + 1]
  end
end
return {'ok', redis.call('HGET', state, 'e') or '0', redis.call('HGET', state, 's') or '0', list, added, registered}
";

/// Takes one connection off a presence channel. KEYS: channel state,
/// members hash. ARGV after the common ones: the connection's field.
/// Returns the user if it left the channel with it, and `''` otherwise.
const LEAVE: &str = r"
local user = redis.call('HGET', KEYS[2], ARGV[7])
if not user then
  return ''
end
if drop_connection(KEYS[1], KEYS[2], ARGV[7], user) then
  return user
end
return ''
";

/// Takes every connection of one server off a presence channel, except the
/// fields named. KEYS: channel state, members hash, that server's set of
/// members hashes. ARGV after the common ones: the prefix of that server's
/// fields; the fields to keep. Returns `{removed, {fields to keep that the
/// hash does not have}, {users who left the channel}}`.
const PRUNE: &str = r"
local keep = {}
for i = 8, #ARGV do
  keep[ARGV[i]] = false
end
local prefix = ARGV[7]
local fields = redis.call('HGETALL', KEYS[2])
local removed, gone = 0, {}
for i = 1, #fields, 2 do
  local field = fields[i]
  if string.sub(field, 1, #prefix) == prefix then
    if keep[field] ~= nil then
      keep[field] = true
    else
      if drop_connection(KEYS[1], KEYS[2], field, fields[i + 1]) then
        gone[#gone + 1] = fields[i + 1]
      end
      removed = removed + 1
    end
  end
end
local missing, kept = {}, 0
for field, seen in pairs(keep) do
  if seen then
    kept = kept + 1
  else
    missing[#missing + 1] = field
  end
end
if kept == 0 then
  redis.call('SREM', KEYS[3], KEYS[2])
end
return {removed, missing, gone}
";

/// Records this server's heartbeat with Redis's clock and returns whether it
/// was missing (new, or taken for dead) and the servers silent for longer
/// than ARGV[2] milliseconds. KEYS: the servers' heartbeats. ARGV: this
/// server's id, the silence that counts as dead.
const HEARTBEAT: &str = r"
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local added = redis.call('ZADD', KEYS[1], string.format('%d', now), ARGV[1])
local dead = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', string.format('%d', now - tonumber(ARGV[2])))
return {added, dead}
";

/// Records that this server has subscribers on a channel, for its
/// occupancy webhooks. KEYS: the channel's occupancy hash, this server's set
/// of occupancy hashes, the servers' heartbeats. ARGV: this server's id.
/// Returns `{first, registered}`: 1 if no server had subscribers on the
/// channel before, and 1 if this server was missing from the heartbeats.
const OCCUPY: &str = r"
local added = redis.call('HSET', KEYS[1], ARGV[1], 1)
redis.call('SADD', KEYS[2], KEYS[1])
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local registered = redis.call('ZADD', KEYS[3], 'NX', string.format('%d', now), ARGV[1])
local first = 0
if added == 1 and redis.call('HLEN', KEYS[1]) == 1 then
  first = 1
end
return {first, registered}
";

/// Records that a server has no subscribers on a channel any more. KEYS:
/// the channel's occupancy hash, that server's set of occupancy hashes.
/// ARGV: that server's id. Returns 1 if no server has subscribers now.
const VACATE: &str = r"
local removed = redis.call('HDEL', KEYS[1], ARGV[1])
redis.call('SREM', KEYS[2], KEYS[1])
if removed == 1 and redis.call('EXISTS', KEYS[1]) == 0 then
  return 1
end
return 0
";

/// A script with its source, which is loaded into Redis ahead of use.
struct Lua {
    script: redis::Script,
    code: String,
}

impl Lua {
    fn new(code: String) -> Self {
        Self {
            script: redis::Script::new(&code),
            code,
        }
    }

    /// The script called as plain `EVALSHA`.
    fn call(&self, keys: &[String], args: &[String]) -> redis::Cmd {
        evalsha(self.script.get_hash(), keys, args)
    }
}

fn evalsha(hash: &str, keys: &[String], args: &[String]) -> redis::Cmd {
    let mut cmd = redis::cmd("EVALSHA");
    cmd.arg(hash).arg(keys.len()).arg(keys).arg(args);
    cmd
}

/// A connection of this server on a presence channel.
struct Local {
    user_id: Box<str>,
    info: Option<Box<RawValue>>,
    socket: u64,
}

/// This server's connections on one presence channel.
struct LocalChannel {
    channel: Box<str>,
    connections: HashMap<ConnId, Local>,
}

/// A connection that joined a presence channel through the cluster.
pub(crate) struct Joined {
    /// The members, as the `subscription_succeeded` frame.
    pub(crate) list: Frame,
    /// The position the list is true at; the subscription skips up to it.
    /// Epoch 0 when the channel has no numbering in Redis.
    pub(crate) epoch: u64,
    pub(crate) seq: u64,
    /// Whether the connection's user is new to the channel.
    pub(crate) added: bool,
    /// Whether this server was missing from the cluster's heartbeats, as
    /// after being taken for dead: what Redis holds for it needs a resync.
    registered: bool,
}

/// Why a connection did not join a presence channel through the cluster.
#[derive(Debug)]
pub(crate) enum NotJoined {
    Full,
    ListTooLarge,
    /// Redis did not answer, or the server is shutting down.
    Unavailable,
}

/// A connection a resync makes sure Redis holds.
struct Rejoin {
    key: Box<str>,
    channel: Box<str>,
    conn: ConnId,
    joining: Joining,
    socket: u64,
}

enum Op {
    Join {
        key: Box<str>,
        channel: Box<str>,
        conn: ConnId,
        socket: u64,
        joining: Joining,
        limits: Limits,
        reply: oneshot::Sender<Result<Joined, NotJoined>>,
    },
    Leave {
        key: Box<str>,
        conn: ConnId,
    },
    /// A client event, as it travels on the bus.
    Publish {
        key: Box<str>,
        body: String,
    },
    /// This server's first subscriber of a channel, for occupancy webhooks.
    Occupy {
        key: Box<str>,
        channel: Box<str>,
    },
    /// This server's last subscriber of a channel left, the delay ago.
    Vacate {
        key: Box<str>,
        channel: Box<str>,
    },
    /// Makes Redis hold exactly this server's connections.
    Resync,
}

/// What a finished request does to this server's own state.
enum Done {
    Joined {
        key: Box<str>,
        channel: Box<str>,
        conn: ConnId,
        local: Local,
        reply: oneshot::Sender<Result<Joined, NotJoined>>,
        result: Result<Joined, NotJoined>,
    },
    Left {
        key: Box<str>,
        conn: ConnId,
        failed: bool,
    },
    Published {
        failed: bool,
    },
    /// An occupancy change; a failure leaves Redis out of step.
    Recorded {
        failed: bool,
    },
}

/// Presence and client events for this server's part of the cluster.
pub(crate) struct Presence {
    join: Lua,
    leave: Lua,
    prune: Lua,
    occupy: Lua,
    vacate: Lua,
    heartbeat: redis::Script,
    /// `{prefix}m:`, followed by a hub channel name.
    members: String,
    /// `{prefix}o:`, followed by a hub channel name: the servers with
    /// subscribers on the channel, for occupancy webhooks.
    occupancy: String,
    /// `{prefix}so:`, followed by a server id: that server's set of
    /// occupancy hashes, and this server's.
    occupancy_sets: String,
    occupancy_mine: String,
    /// `{prefix}sm:`, followed by a server id: that server's set of members
    /// hashes it has connections in.
    sets: String,
    mine: String,
    servers: String,
    ops: mpsc::UnboundedSender<Op>,
    /// Taken by [`run`].
    queue: Mutex<Option<mpsc::UnboundedReceiver<Op>>>,
    local: DashMap<Box<str>, LocalChannel>,
    /// Client events waiting in the queue, and how many may.
    events_waiting: AtomicUsize,
    backlog: usize,
    /// A request failed in a way that may leave Redis out of step with
    /// this server; the next heartbeat resyncs.
    out_of_step: AtomicBool,
    resync_queued: AtomicBool,
    reaping: AtomicBool,
    /// Client events that could not be sent to Redis.
    dropped: AtomicU64,
    /// Occupancy changes waiting in the queue, capped like client events.
    occupancy_waiting: AtomicUsize,
}

impl Presence {
    pub(super) fn new(prefix: &str, id: u64, backlog: usize) -> Self {
        let lua = |body: &str| Lua::new(format!("{COMMON}{body}"));
        let (ops, queue) = mpsc::unbounded_channel();
        let sets = format!("{prefix}sm:");
        Self {
            join: lua(JOIN),
            leave: lua(LEAVE),
            prune: lua(PRUNE),
            occupy: Lua::new(OCCUPY.to_owned()),
            vacate: Lua::new(VACATE.to_owned()),
            occupancy: format!("{prefix}o:"),
            occupancy_sets: format!("{prefix}so:"),
            occupancy_mine: format!("{prefix}so:{id}"),
            heartbeat: redis::Script::new(HEARTBEAT),
            members: format!("{prefix}m:"),
            mine: format!("{sets}{id}"),
            sets,
            servers: format!("{prefix}servers"),
            ops,
            queue: Mutex::new(Some(queue)),
            local: DashMap::new(),
            events_waiting: AtomicUsize::new(0),
            backlog,
            out_of_step: AtomicBool::new(false),
            resync_queued: AtomicBool::new(false),
            reaping: AtomicBool::new(false),
            dropped: AtomicU64::new(0),
            occupancy_waiting: AtomicUsize::new(0),
        }
    }

    /// Joins connection `conn` (socket number `socket`) to the presence
    /// channel `channel`, hub name `key`, as `joining`.
    pub(crate) async fn join(
        &self,
        (key, channel): (&str, &str),
        (conn, socket): (ConnId, u64),
        joining: Joining,
        limits: Limits,
    ) -> Result<Joined, NotJoined> {
        let (reply, answer) = oneshot::channel();
        let op = Op::Join {
            key: key.into(),
            channel: channel.into(),
            conn,
            socket,
            joining,
            limits,
            reply,
        };
        self.ops.send(op).map_err(|_| NotJoined::Unavailable)?;
        // The outbox gives up on Redis after REDIS_TIMEOUT; this is a backstop.
        match tokio::time::timeout(REDIS_TIMEOUT * 2, answer).await {
            Ok(Ok(joined)) => joined,
            _ => Err(NotJoined::Unavailable),
        }
    }

    /// Takes connection `conn` off the presence channel `key`. Does not wait.
    pub(crate) fn leave(&self, key: &str, conn: ConnId) {
        let _ = self.ops.send(Op::Leave {
            key: key.into(),
            conn,
        });
    }

    /// Sends a client event, `wire`, to the channel `key` on every server.
    /// Does not wait; an event that cannot be sent is dropped and counted.
    pub(crate) fn publish(&self, key: &str, wire: &Wire<'_>) {
        let waiting = self.events_waiting.fetch_add(1, Ordering::Relaxed);
        let sent = match serde_json::to_string(wire) {
            Ok(body) if waiting < self.backlog => self
                .ops
                .send(Op::Publish {
                    key: key.into(),
                    body,
                })
                .is_ok(),
            _ => false,
        };
        if !sent {
            self.events_waiting.fetch_sub(1, Ordering::Relaxed);
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// The user connection `conn` joined the channel `key` as.
    pub(crate) fn user_of(&self, key: &str, conn: ConnId) -> Option<Box<str>> {
        self.local
            .get(key)
            .and_then(|local| local.connections.get(&conn).map(|c| c.user_id.clone()))
    }

    /// Client events that could not be sent to Redis.
    pub(crate) fn dropped_events(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// Records that this server has its first subscriber of the channel
    /// `key`; the cluster's first such server sends `channel_occupied`.
    /// Does not wait.
    pub(crate) fn occupy(&self, key: &str, channel: &str) {
        self.queue_occupancy(Op::Occupy {
            key: key.into(),
            channel: channel.into(),
        });
    }

    /// Records that this server's subscribers of the channel `key` are gone;
    /// the cluster's last such server sends `channel_vacated`. Does not wait.
    pub(crate) fn vacate(&self, key: &str, channel: &str) {
        self.queue_occupancy(Op::Vacate {
            key: key.into(),
            channel: channel.into(),
        });
    }

    /// Queues an occupancy change. Past the backlog, which a client churning
    /// through channels while Redis is slow could reach, it is dropped and
    /// the next heartbeat resyncs: the resync writes Redis from this
    /// server's own record of its channels, and reports what that changes.
    fn queue_occupancy(&self, op: Op) {
        if self.occupancy_waiting.fetch_add(1, Ordering::Relaxed) >= self.backlog
            || self.ops.send(op).is_err()
        {
            self.occupancy_waiting.fetch_sub(1, Ordering::Relaxed);
            self.out_of_step.store(true, Ordering::Relaxed);
        }
    }

    fn occupancy_key(&self, key: &str) -> String {
        format!("{}{key}", self.occupancy)
    }

    /// Asks the outbox to make Redis hold exactly this server's connections.
    pub(super) fn resync(&self) {
        if !self.resync_queued.swap(true, Ordering::Relaxed) {
            let _ = self.ops.send(Op::Resync);
        }
    }

    pub(super) fn members_key(&self, key: &str) -> String {
        format!("{}{key}", self.members)
    }
}

fn field(server: u64, conn: ConnId) -> String {
    format!("c:{server}:{}", conn.get())
}

/// The ids of the users on the presence channel `key`, from Redis.
pub(crate) async fn users(cluster: &Cluster, key: &str) -> redis::RedisResult<Vec<String>> {
    let mut connection = cluster.connection.clone();
    let fields: Vec<String> = redis::cmd("HKEYS")
        .arg(cluster.presence.members_key(key))
        .query_async(&mut connection)
        .await?;
    Ok(fields
        .into_iter()
        .filter_map(|field| field.strip_prefix("u:").map(str::to_owned))
        .collect())
}

/// The ARGV every presence script starts with.
fn common(state: &AppState, cluster: &Cluster, key: &str) -> Vec<String> {
    let (epoch, seq) = state.hub.numbering(key).unwrap_or((0, 0));
    vec![
        cluster.bus.clone(),
        cluster.candidate_epoch().to_string(),
        epoch.to_string(),
        seq.to_string(),
        cluster.key_ttl_secs.to_string(),
        cluster.presence.sets.clone(),
    ]
}

/// Loads every script the outbox calls, so that `EVALSHA` finds them.
async fn load_scripts(cluster: &Cluster) -> redis::RedisResult<()> {
    let presence = &cluster.presence;
    let mut connection = cluster.connection.clone();
    for code in [
        presence.join.code.as_str(),
        presence.leave.code.as_str(),
        presence.prune.code.as_str(),
        presence.occupy.code.as_str(),
        presence.vacate.code.as_str(),
        PUBLISH_SCRIPT,
    ] {
        let _: String = redis::cmd("SCRIPT")
            .arg("LOAD")
            .arg(code)
            .query_async(&mut connection)
            .await?;
    }
    Ok(())
}

/// Runs the outbox until shutdown: sends queued requests to Redis in order,
/// and applies their results to this server's state in the same order.
pub(super) async fn run(
    state: Arc<AppState>,
    cluster: Arc<Cluster>,
    mut shutdown: watch::Receiver<bool>,
) {
    let queue = cluster
        .presence
        .queue
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    let Some(mut queue) = queue else {
        return;
    };
    if let Err(error) = load_scripts(&cluster).await {
        tracing::warn!(%error, "cannot load the cluster's presence scripts yet");
        cluster.presence.out_of_step.store(true, Ordering::Relaxed);
    }
    let mut in_flight = FuturesOrdered::new();
    loop {
        tokio::select! {
            biased;
            _ = shutdown.changed() => return,
            Some(done) = in_flight.next() => finish(&cluster, done),
            op = queue.recv(), if in_flight.len() < WINDOW => {
                let Some(op) = op else { return };
                match op {
                    Op::Resync => {
                        // It reads this server's connections, so everything
                        // before it must have finished.
                        while let Some(done) = in_flight.next().await {
                            finish(&cluster, done);
                        }
                        resync(&state, &cluster).await;
                    }
                    Op::Publish { .. } => {
                        cluster.presence.events_waiting.fetch_sub(1, Ordering::Relaxed);
                        in_flight.push_back(start(state.clone(), cluster.clone(), op));
                    }
                    Op::Occupy { .. } | Op::Vacate { .. } => {
                        cluster.presence.occupancy_waiting.fetch_sub(1, Ordering::Relaxed);
                        in_flight.push_back(start(state.clone(), cluster.clone(), op));
                    }
                    _ => in_flight.push_back(start(state.clone(), cluster.clone(), op)),
                }
            }
        }
    }
}

/// Sends one request. The returned future sends it when first polled, which
/// [`run`] does in queue order.
async fn start(state: Arc<AppState>, cluster: Arc<Cluster>, op: Op) -> Done {
    let presence = &cluster.presence;
    let mut connection = cluster.connection.clone();
    match op {
        Op::Join {
            key,
            channel,
            conn,
            socket,
            joining,
            limits,
            reply,
        } => {
            let me = (conn, socket);
            let result = send_join(
                &state,
                &cluster,
                (&key, &channel),
                me,
                &joining,
                limits,
                false,
            )
            .await;
            let (user_id, info) = joining.into_parts();
            Done::Joined {
                key,
                channel,
                conn,
                local: Local {
                    user_id,
                    info,
                    socket,
                },
                reply,
                result,
            }
        }
        Op::Leave { key, conn } => {
            let keys = [cluster.key(&key), presence.members_key(&key)];
            let mut args = common(&state, &cluster, &key);
            args.push(field(cluster.id, conn));
            let sent: redis::RedisResult<String> = presence
                .leave
                .call(&keys, &args)
                .query_async(&mut connection)
                .await;
            if let Ok(user_id) = sent.as_deref() {
                if !user_id.is_empty() {
                    member_removed(&state, &key, user_id);
                }
            }
            Done::Left {
                key,
                conn,
                failed: sent.is_err(),
            }
        }
        Op::Publish { key, body } => {
            let (keys, args) = cluster.publish_arguments(&state, &key, false, body);
            let sent: redis::RedisResult<(u64, u64)> =
                evalsha(cluster.publish.get_hash(), &keys, &args)
                    .query_async(&mut connection)
                    .await;
            Done::Published {
                failed: sent.is_err(),
            }
        }
        Op::Occupy { key, channel } => {
            let sent = occupy(&cluster, &key).await;
            if sent == Ok(true) {
                report_occupancy(&state, &channel, true);
            }
            Done::Recorded {
                failed: sent.is_err(),
            }
        }
        Op::Vacate { key, channel } => {
            let set = presence.occupancy_mine.clone();
            let sent = vacate(&cluster, &key, &set, cluster.id).await;
            if sent == Ok(true) {
                report_occupancy(&state, &channel, false);
            }
            Done::Recorded {
                failed: sent.is_err(),
            }
        }
        // Handled by `run` itself.
        Op::Resync => Done::Published { failed: false },
    }
}

/// Records this server's subscribers of the channel `key` in Redis: whether
/// it is the first server with any. Asks for a resync if Redis had lost
/// this server: whatever else it holds for it may be gone too.
async fn occupy(cluster: &Cluster, key: &str) -> redis::RedisResult<bool> {
    let presence = &cluster.presence;
    let keys = [
        presence.occupancy_key(key),
        presence.occupancy_mine.clone(),
        presence.servers.clone(),
    ];
    let mut connection = cluster.connection.clone();
    let (first, registered): (i64, i64) = presence
        .occupy
        .call(&keys, &[cluster.id.to_string()])
        .query_async(&mut connection)
        .await?;
    if registered == 1 {
        presence.resync();
    }
    Ok(first == 1)
}

/// Records in Redis that the server `server`, whose set of occupancy hashes
/// is `set`, has no subscribers of the channel `key`: whether no server has
/// any now.
async fn vacate(cluster: &Cluster, key: &str, set: &str, server: u64) -> redis::RedisResult<bool> {
    let presence = &cluster.presence;
    let keys = [presence.occupancy_key(key), set.to_owned()];
    let mut connection = cluster.connection.clone();
    let last: i64 = presence
        .vacate
        .call(&keys, &[server.to_string()])
        .query_async(&mut connection)
        .await?;
    Ok(last == 1)
}

/// Sends `channel_occupied` or `channel_vacated` for a change Redis found.
fn report_occupancy(state: &AppState, channel: &str, occupied: bool) {
    if let Some(hooks) = state.pusher.as_ref().and_then(|app| app.webhooks.as_ref()) {
        hooks.report_occupancy(channel, occupied);
    }
}

/// Joins a connection in Redis. `announce_to_self` sends the arrival to the
/// connection itself too, as a resync must: its user may have been
/// announced as gone while Redis did not hold it.
async fn send_join(
    state: &AppState,
    cluster: &Cluster,
    (key, channel): (&str, &str),
    (conn, socket): (ConnId, u64),
    joining: &Joining,
    limits: Limits,
    announce_to_self: bool,
) -> Result<Joined, NotJoined> {
    let presence = &cluster.presence;
    let app = state.pusher.as_ref().ok_or(NotJoined::Unavailable)?;
    let (user_id, info) = (joining.user_id(), joining.info());
    let event = |name: &str, data: String, except: Option<String>| {
        let data = serde_json::value::to_raw_value(&data).ok()?;
        serde_json::to_string(&Wire {
            k: Kind::Pusher,
            r: false,
            c: channel,
            d: &data,
            e: Some(name),
            s: except.as_deref(),
            a: Some(app.id()),
            u: None,
        })
        .ok()
    };
    let user_json = serde_json::to_string(user_id).unwrap_or_default();
    let info_json = info.map_or("null", RawValue::get);
    let added = event(
        "pusher_internal:member_added",
        format!(r#"{{"user_id":{user_json},"user_info":{info_json}}}"#),
        (!announce_to_self).then(|| app.socket_id(socket)),
    )
    .ok_or(NotJoined::Unavailable)?;
    let removed = event(
        "pusher_internal:member_removed",
        format!(r#"{{"user_id":{user_json}}}"#),
        None,
    )
    .ok_or(NotJoined::Unavailable)?;
    let (bytes, budget) = member_bytes(channel, user_id, info, limits);

    let keys = [
        cluster.key(key),
        presence.members_key(key),
        presence.mine.clone(),
        presence.servers.clone(),
    ];
    let mut args = common(state, cluster, key);
    args.extend([
        cluster.id.to_string(),
        field(cluster.id, conn),
        user_id.to_owned(),
        info.map_or("", RawValue::get).to_owned(),
        added,
        removed,
        limits.members.to_string(),
        bytes.to_string(),
        budget.to_string(),
    ]);
    let mut connection = cluster.connection.clone();
    let reply: redis::Value = presence
        .join
        .call(&keys, &args)
        .query_async(&mut connection)
        .await
        .map_err(|_| NotJoined::Unavailable)?;
    let joined = read_join(channel, reply)?;
    if joined.registered {
        presence.resync();
    }
    if joined.added {
        if let Some(hooks) = app.webhooks.as_ref() {
            hooks.member_added(key, channel, user_id);
        }
    }
    Ok(joined)
}

/// Reads JOIN's answer.
fn read_join(channel: &str, reply: redis::Value) -> Result<Joined, NotJoined> {
    let redis::Value::Array(parts) = reply else {
        return Err(NotJoined::Unavailable);
    };
    let text = |value: &redis::Value| redis::from_redis_value::<String>(value).ok();
    match parts.first().and_then(text).as_deref() {
        Some("full") => return Err(NotJoined::Full),
        Some("large") => return Err(NotJoined::ListTooLarge),
        Some("ok") => {}
        _ => return Err(NotJoined::Unavailable),
    }
    let number = |at: usize| {
        parts
            .get(at)
            .and_then(|value| redis::from_redis_value::<u64>(value).ok())
    };
    let (Some(epoch), Some(seq)) = (number(1), number(2)) else {
        return Err(NotJoined::Unavailable);
    };
    let fields: Vec<String> = parts
        .get(3)
        .and_then(|value| redis::from_redis_value(value).ok())
        .unwrap_or_default();
    let mut infos: HashMap<&str, &str> = HashMap::new();
    let mut ids: Vec<&str> = Vec::new();
    for pair in fields.chunks(2) {
        let [field, value] = pair else { continue };
        if let Some(id) = field.strip_prefix("u:") {
            ids.push(id);
        } else if let Some(id) = field.strip_prefix("i:") {
            infos.insert(id, value);
        }
    }
    let members: Vec<(&str, Option<Box<RawValue>>)> = ids
        .into_iter()
        .map(|id| {
            let info = infos
                .get(id)
                .filter(|info| !info.is_empty())
                .and_then(|info| RawValue::from_string((*info).to_owned()).ok());
            (id, info)
        })
        .collect();
    let list = list_frame(
        channel,
        members.iter().map(|(id, info)| (*id, info.as_deref())),
    );
    let added = number(4) == Some(1);
    let registered = number(5) == Some(1);
    Ok(Joined {
        list,
        epoch,
        seq,
        added,
        registered,
    })
}

/// Applies a finished request to this server's state.
fn finish(cluster: &Cluster, done: Done) {
    let presence = &cluster.presence;
    match done {
        Done::Joined {
            key,
            channel,
            conn,
            local,
            reply,
            result,
        } => {
            if matches!(result, Err(NotJoined::Unavailable)) {
                // Redis may have taken it without this server hearing so.
                presence.out_of_step.store(true, Ordering::Relaxed);
            }
            if result.is_ok() {
                presence
                    .local
                    .entry(key)
                    .or_insert_with(|| LocalChannel {
                        channel,
                        connections: HashMap::new(),
                    })
                    .connections
                    .insert(conn, local);
            }
            let _ = reply.send(result);
        }
        Done::Left { key, conn, failed } => {
            if failed {
                presence.out_of_step.store(true, Ordering::Relaxed);
            }
            presence.local.remove_if_mut(&key, |_, local| {
                local.connections.remove(&conn);
                local.connections.is_empty()
            });
        }
        Done::Published { failed } => {
            if failed {
                presence.dropped.fetch_add(1, Ordering::Relaxed);
            }
        }
        Done::Recorded { failed } => {
            if failed {
                presence.out_of_step.store(true, Ordering::Relaxed);
            }
        }
    }
}

/// Makes Redis hold exactly this server's connections: drops what it holds
/// for this server beyond them, on every channel, and puts back what it lost.
async fn resync(state: &AppState, cluster: &Cluster) {
    let presence = &cluster.presence;
    presence.resync_queued.store(false, Ordering::Relaxed);
    presence.out_of_step.store(false, Ordering::Relaxed);
    if let Err(error) = resync_once(state, cluster).await {
        tracing::warn!(%error, "cluster presence resync failed; trying again");
        presence.out_of_step.store(true, Ordering::Relaxed);
    }
}

async fn resync_once(state: &AppState, cluster: &Cluster) -> redis::RedisResult<()> {
    let presence = &cluster.presence;
    load_scripts(cluster).await?;
    let mut connection = cluster.connection.clone();
    let held: Vec<String> = redis::cmd("SMEMBERS")
        .arg(&presence.mine)
        .query_async(&mut connection)
        .await?;
    // Channels Redis has connections of this server on, and ones this
    // server has connections on, once each.
    let mut channels: Vec<Box<str>> = held
        .iter()
        .filter_map(|members| members.strip_prefix(&presence.members))
        .map(Box::from)
        .collect();
    for local in &presence.local {
        if !channels.contains(local.key()) {
            channels.push(local.key().clone());
        }
    }
    let prefix = format!("c:{}:", cluster.id);
    let mut rejoin = Vec::new();
    for key in &channels {
        let keep: Vec<String> = presence
            .local
            .get(key)
            .map(|local| {
                local
                    .connections
                    .keys()
                    .map(|conn| field(cluster.id, *conn))
                    .collect()
            })
            .unwrap_or_default();
        let missing = prune(state, cluster, key, &presence.mine, &prefix, &keep).await?;
        let Some(local) = presence.local.get(key) else {
            continue;
        };
        for (conn, member) in &local.connections {
            if missing.contains(&field(cluster.id, *conn)) {
                rejoin.push(Rejoin {
                    key: key.clone(),
                    channel: local.channel.clone(),
                    conn: *conn,
                    joining: Joining::from_parts(member.user_id.clone(), member.info.clone()),
                    socket: member.socket,
                });
            }
        }
    }
    let limits = Limits {
        members: state.config.pusher_max_presence_members,
        list_bytes: state.config.max_payload_bytes,
    };
    let mut waiting = rejoin.iter();
    let mut running = FuturesUnordered::new();
    loop {
        while running.len() < WINDOW {
            let Some(rejoin) = waiting.next() else { break };
            running.push(put_back(state, cluster, rejoin, limits));
        }
        let Some((rejoin, result)) = running.next().await else {
            break;
        };
        if let Err(refused) = result {
            tracing::warn!(?refused, channel = %rejoin.channel, "a presence connection could not be put back in the cluster");
            if matches!(refused, NotJoined::Unavailable) {
                presence.out_of_step.store(true, Ordering::Relaxed);
            }
        }
    }
    resync_occupancy(state, cluster).await
}

/// Makes Redis hold exactly the channels this server has subscribers on,
/// for occupancy webhooks, reporting the changes that makes.
async fn resync_occupancy(state: &AppState, cluster: &Cluster) -> redis::RedisResult<()> {
    let Some(app) = state.pusher.as_ref() else {
        return Ok(());
    };
    let Some(hooks) = app
        .webhooks
        .as_ref()
        .filter(|hooks| hooks.tracks_occupancy())
    else {
        return Ok(());
    };
    let presence = &cluster.presence;
    let mut connection = cluster.connection.clone();
    let held: Vec<String> = redis::cmd("SMEMBERS")
        .arg(&presence.occupancy_mine)
        .query_async(&mut connection)
        .await?;
    let local: HashSet<Box<str>> = hooks.occupied_keys().into_iter().collect();
    let gone = held
        .iter()
        .filter_map(|hash| hash.strip_prefix(&presence.occupancy))
        .filter(|key| !local.contains(*key))
        .map(|key| (key, false));
    let mut waiting = gone.chain(local.iter().map(|key| (&**key, true)));
    let mut running = FuturesUnordered::new();
    loop {
        while running.len() < WINDOW {
            let Some((key, occupied)) = waiting.next() else {
                break;
            };
            running.push(record(cluster, key, occupied));
        }
        let Some((key, occupied, changed)) = running.next().await else {
            break;
        };
        if let Some(channel) = app.channel_of(key).filter(|_| matches!(changed, Ok(true))) {
            report_occupancy(state, channel, occupied);
        }
        changed?;
    }
    Ok(())
}

/// Records in Redis whether this server has subscribers on the channel
/// `key`: whether that made the channel occupied, or left it empty.
async fn record<'a>(
    cluster: &'a Cluster,
    key: &'a str,
    occupied: bool,
) -> (&'a str, bool, redis::RedisResult<bool>) {
    let changed = if occupied {
        occupy(cluster, key).await
    } else {
        let set = &cluster.presence.occupancy_mine;
        vacate(cluster, key, set, cluster.id).await
    };
    (key, occupied, changed)
}

/// Takes every occupancy record of the server `server` off its channels,
/// reporting the channels it leaves empty. A record leaves the server's set
/// only once it is off, so a failure halfway leaves the rest for later.
async fn vacate_all(state: &AppState, cluster: &Cluster, server: u64) -> redis::RedisResult<()> {
    let presence = &cluster.presence;
    let mut connection = cluster.connection.clone();
    let set = format!("{}{server}", presence.occupancy_sets);
    loop {
        let next: Option<String> = redis::cmd("SRANDMEMBER")
            .arg(&set)
            .query_async(&mut connection)
            .await?;
        let Some(hash) = next else { break };
        match hash.strip_prefix(&presence.occupancy) {
            // Vacating it takes it out of the set.
            Some(key) => {
                if vacate(cluster, key, &set, server).await? {
                    let channel = state.pusher.as_ref().and_then(|app| app.channel_of(key));
                    if let Some(channel) = channel {
                        report_occupancy(state, channel, false);
                    }
                }
            }
            None => {
                let _: i64 = redis::cmd("SREM")
                    .arg(&set)
                    .arg(&hash)
                    .query_async(&mut connection)
                    .await?;
            }
        }
    }
    Ok(())
}

/// Takes this server's occupancy records off at shutdown, after its last
/// connection: its channels are empty of its subscribers, and the ones it
/// leaves empty are reported now rather than when another server reaps it.
pub(crate) async fn release_occupancy(state: &AppState, cluster: &Cluster) {
    let tracked = state
        .pusher
        .as_ref()
        .and_then(|app| app.webhooks.as_ref())
        .is_some_and(|hooks| hooks.tracks_occupancy());
    if tracked {
        if let Err(error) = vacate_all(state, cluster, cluster.id).await {
            tracing::warn!(%error, "could not take this server's channels off the cluster at shutdown");
        }
    }
}

/// Puts one of this server's connections back in Redis, during a resync.
async fn put_back<'a>(
    state: &'a AppState,
    cluster: &'a Cluster,
    rejoin: &'a Rejoin,
    limits: Limits,
) -> (&'a Rejoin, Result<Joined, NotJoined>) {
    let me = (rejoin.conn, rejoin.socket);
    let channel = (&*rejoin.key, &*rejoin.channel);
    let result = send_join(state, cluster, channel, me, &rejoin.joining, limits, true).await;
    (rejoin, result)
}

/// Takes the connections of the server whose set of members hashes is `set`
/// and whose fields start with `prefix` off the channel `key`, except
/// `keep`. Returns the fields of `keep` that Redis did not have.
async fn prune(
    state: &AppState,
    cluster: &Cluster,
    key: &str,
    set: &str,
    prefix: &str,
    keep: &[String],
) -> redis::RedisResult<Vec<String>> {
    let presence = &cluster.presence;
    let keys = [cluster.key(key), presence.members_key(key), set.to_owned()];
    let mut args = common(state, cluster, key);
    args.push(prefix.to_owned());
    args.extend_from_slice(keep);
    let mut connection = cluster.connection.clone();
    let (_removed, missing, gone): (i64, Vec<String>, Vec<String>) = presence
        .prune
        .call(&keys, &args)
        .query_async(&mut connection)
        .await?;
    for user_id in &gone {
        member_removed(state, key, user_id);
    }
    Ok(missing)
}

/// Sends the `member_removed` webhook for a user Redis says left the
/// presence channel `key`. The server that ran the script sends it, so
/// every departure is sent once.
fn member_removed(state: &AppState, key: &str, user_id: &str) {
    let Some(app) = state.pusher.as_ref() else {
        return;
    };
    if let (Some(hooks), Some(channel)) = (app.webhooks.as_ref(), app.channel_of(key)) {
        hooks.member_removed(key, channel, user_id);
    }
}

/// Whether the user is on the presence channel `key`, on any server.
pub(crate) async fn is_member(
    cluster: &Cluster,
    key: &str,
    user_id: &str,
) -> redis::RedisResult<bool> {
    let mut connection = cluster.connection.clone();
    redis::cmd("HEXISTS")
        .arg(cluster.presence.members_key(key))
        .arg(format!("u:{user_id}"))
        .query_async(&mut connection)
        .await
}

/// Records this server's heartbeat, resyncs if the cluster took it for dead
/// or a request failed, and starts taking dead servers' connections off
/// their channels, in a task of its own so that the heartbeat never waits
/// for it.
pub(super) async fn heartbeat(
    state: &Arc<AppState>,
    cluster: &Arc<Cluster>,
) -> redis::RedisResult<()> {
    let presence = &cluster.presence;
    let dead_after = cluster.heartbeat * DEAD_AFTER_HEARTBEATS;
    let mut connection = cluster.connection.clone();
    let (added, dead): (i64, Vec<u64>) = presence
        .heartbeat
        .key(&presence.servers)
        .arg(cluster.id)
        .arg(u64::try_from(dead_after.as_millis()).unwrap_or(u64::MAX))
        .invoke_async(&mut connection)
        .await?;
    if added == 1 || presence.out_of_step.load(Ordering::Relaxed) {
        presence.resync();
    }
    let dead: Vec<u64> = dead
        .into_iter()
        .filter(|server| *server != cluster.id)
        .collect();
    if !dead.is_empty() && !presence.reaping.swap(true, Ordering::Relaxed) {
        let (state, cluster) = (state.clone(), cluster.clone());
        tokio::spawn(async move {
            for server in dead {
                if let Err(error) = reap(&state, &cluster, server).await {
                    tracing::warn!(%error, server, "could not clean up after a silent cluster server");
                    break;
                }
            }
            cluster.presence.reaping.store(false, Ordering::Relaxed);
        });
    }
    Ok(())
}

/// Takes every connection of the dead server `server` off its channels. The
/// set of its channels is read, not emptied, as it goes: a channel leaves the
/// set only once its connections are off, so a failure halfway leaves the
/// rest for the next attempt.
async fn reap(state: &AppState, cluster: &Cluster, server: u64) -> redis::RedisResult<()> {
    let presence = &cluster.presence;
    let set = format!("{}{server}", presence.sets);
    let prefix = format!("c:{server}:");
    let mut connection = cluster.connection.clone();
    let mut channels = 0usize;
    loop {
        let next: Option<String> = redis::cmd("SRANDMEMBER")
            .arg(&set)
            .query_async(&mut connection)
            .await?;
        let Some(members) = next else { break };
        match members.strip_prefix(&presence.members) {
            // Taking its connections off takes it out of the set.
            Some(key) => {
                prune(state, cluster, key, &set, &prefix, &[]).await?;
            }
            None => {
                let _: i64 = redis::cmd("SREM")
                    .arg(&set)
                    .arg(&members)
                    .query_async(&mut connection)
                    .await?;
            }
        }
        channels += 1;
    }
    vacate_all(state, cluster, server).await?;
    let _: i64 = redis::cmd("ZREM")
        .arg(&presence.servers)
        .arg(server)
        .query_async(&mut connection)
        .await?;
    tracing::info!(
        server,
        channels,
        "took a silent cluster server's presence connections off"
    );
    Ok(())
}
