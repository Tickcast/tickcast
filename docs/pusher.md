# Pusher compatibility

Tickcast can speak the Pusher Channels protocol next to its own. An
application written for Pusher, with `pusher-js`, Laravel Echo or one of
Pusher's server libraries, keeps its code and changes the host it points at.

It is checked against Pusher's own libraries, not only against the protocol
description: `compat/pusher` runs `pusher-js` and the official `pusher`
Node.js server library against a real Tickcast in CI.

## Turn it on

Give the server the three values a Pusher application has. All three go
together; without them the Pusher endpoints do not exist.

```sh
tickcast --jwt-secret "$JWT_SECRET" --api-key "$API_KEY" \
  --pusher-app-id my-app --pusher-app-key my-key --pusher-app-secret "$PUSHER_SECRET"
```

| Flag | Environment | Meaning |
|---|---|---|
| `--pusher-app-id` | `TICKCAST_PUSHER_APP_ID` | Application id, used in the HTTP API's path |
| `--pusher-app-key` | `TICKCAST_PUSHER_APP_KEY` | Application key. Clients connect with it; it is public |
| `--pusher-app-secret` | `TICKCAST_PUSHER_APP_SECRET` | Secret that signs API requests and private channel subscriptions |
| `--pusher-max-connections` | `TICKCAST_PUSHER_MAX_CONNECTIONS` | Most Pusher clients connected at once; `0`, the default, is no limit of their own |
| `--pusher-max-channels` | `TICKCAST_PUSHER_MAX_CHANNELS` | A Pusher subscription creates no new channel once the server holds this many (default 500,000) |
| `--pusher-max-presence-members` | `TICKCAST_PUSHER_MAX_PRESENCE_MEMBERS` | Users on one presence channel (default 100, as on Pusher) |
| `--pusher-presence-join-rate` | `TICKCAST_PUSHER_PRESENCE_JOIN_RATE` | Presence channels one connection may join per second (default 10); `0` is no limit |
| `--pusher-client-events` | `TICKCAST_PUSHER_CLIENT_EVENTS` | Let clients send events to each other; see [Client events](#client-events). Off by default |
| `--pusher-client-event-rate` | `TICKCAST_PUSHER_CLIENT_EVENT_RATE` | Client events one connection may send per second (default 10, as on Pusher); `0` is no limit |
| `--pusher-webhook-url` | `TICKCAST_PUSHER_WEBHOOK_URL` | Where to send [webhooks](#webhooks), `http://` or `https://`. No webhooks without it |
| `--pusher-webhook-events` | `TICKCAST_PUSHER_WEBHOOK_EVENTS` | Webhook events to send, comma-separated; by default every kind the server can send |
| `--pusher-webhook-batch` | `TICKCAST_PUSHER_WEBHOOK_BATCH` | Up to 100 events per request, as Pusher's batch webhooks. Off: one per request |
| `--pusher-webhook-backlog` | `TICKCAST_PUSHER_WEBHOOK_BACKLOG` | Webhook events that may wait to be sent (default 10,000); further ones are dropped |
| `--pusher-webhook-delay-ms` | `TICKCAST_PUSHER_WEBHOOK_DELAY_MS` | How long before `channel_vacated` and `member_removed` (default 3,000, as on Pusher) |

One server answers for one application.

## Before you expose it

Turning this on opens a WebSocket endpoint that needs no token, as Pusher's
does. Anyone who knows the application key, which every browser client
carries, can connect.

- **Public and cache channels are readable by anyone.** Put what must be
  restricted on private channels.
- **Set `--pusher-max-connections`**, and `--max-connections` for the whole
  server. Without them the only limit on anonymous connections is the
  process's file descriptors. A client above the limit gets `pusher:error`
  with code 4100 and is closed, which tells `pusher-js` to try again later.
- **Channels are budgeted.** A subscription to a channel that does not exist
  yet creates it, so anonymous clients can create channels. They stop being
  able to at `--pusher-max-channels`, kept below `--max-channels` so that
  Tickcast's own channels always have room.
- **Use TLS between your backend and Tickcast.** A signed API request can be
  sent again by anyone who captured it for ten minutes after it was signed;
  that is how Pusher's signing works. The server does not remember requests
  it has seen.
- **A private subscription lasts as long as its connection.** There is no
  way to take it back short of the client disconnecting.

## Point a client at it

```js
import Pusher from "pusher-js";

const pusher = new Pusher("my-key", {
  cluster: "unused", // pusher-js insists on one; the host below is what counts
  wsHost: "rt.example.com",
  wsPort: 80,
  wssPort: 443,
  forceTLS: true,
  enabledTransports: ["ws", "wss"],
});

pusher.subscribe("scores").bind("goal", (data) => console.log(data));
```

Laravel Echo takes the same options under `broadcaster: "pusher"`. To move a running
application without dropping events, follow
[Migrate from Pusher](migrate-from-pusher.md).

## Point a server at it

```js
import Pusher from "pusher";

const pusher = new Pusher({
  appId: "my-app",
  key: "my-key",
  secret: process.env.PUSHER_SECRET,
  host: "rt.example.com",
  useTLS: true,
});

await pusher.trigger("scores", "goal", { home: 2, away: 1 });
```

In Laravel, set `PUSHER_HOST`, `PUSHER_PORT` and `PUSHER_SCHEME` next to the
application's id, key and secret.

## What is covered

| Feature | Status |
|---|---|
| Connecting, `pusher:ping` and `pusher:pong` | Yes |
| Public channels | Yes |
| Private channels (`private-`), with the signature check | Yes |
| Cache channels (`cache-`, `private-cache-`) | Yes, see below |
| `POST /apps/{id}/events`, one or many channels | Yes |
| `POST /apps/{id}/batch_events` | Yes, up to 10 events, all or none |
| Request signing (`auth_key`, `auth_timestamp`, `body_md5`, `auth_signature`) | Yes, timestamps within 10 minutes |
| `socket_id`, to keep an event from the connection that caused it | Yes |
| Presence channels (`presence-`) | Yes, also in a cluster; see below |
| `GET /apps/{id}/channels/{channel}/users` | Yes |
| Client events (`client-...`) | Yes, with `--pusher-client-events`, also in a cluster |
| Presence cache channels (`presence-cache-`) | No. The subscription is refused with `pusher:subscription_error` |
| Encrypted channels (`private-encrypted-`) | No |
| User sign-in (`pusher:signin`), watchlists | No |
| The API's other read endpoints (`GET /apps/{id}/channels` and `/channels/{channel}`) | No |
| Webhooks | Yes, also in a cluster; see below |
| More than one application per server | No |

## Presence channels

A presence channel is a private channel that also says who is on it. The
application's backend signs the user into the subscription, as on Pusher:
the signature covers `socket_id:channel:channel_data`, where `channel_data`
is `{"user_id": "...", "user_info": {...}}`. Pusher's server libraries make
it with `authorizeChannel(socketId, channel, {user_id, user_info})`, and
Laravel's broadcasting routes do it for you.

- A client that joins gets the channel's members with
  `pusher_internal:subscription_succeeded`, itself included. The others get
  `pusher_internal:member_added`, and `pusher_internal:member_removed` when
  the user's last connection leaves the channel. A user on several
  connections, several browser tabs say, is one member.
- `user_id` is a string of 1 to 128 characters, or an integer, which is sent
  back as text. `user_info` is optional and at most 1 KB of JSON.
- A channel takes `--pusher-max-presence-members` users (100 by default),
  and its member list must fit in `--max-payload-bytes` (64 KB by default),
  as it travels in one frame. A further user gets
  `pusher:subscription_error` of type `LimitError`; more connections of a
  user already on the channel are always let in.
- A connection may join `--pusher-presence-join-rate` presence channels per
  second (10 by default); further joins get `LimitError`. Every join is
  announced to the members, so this keeps a client that joins and leaves in
  a loop from flooding them.
- `GET /apps/{id}/channels/{channel}/users` lists the users, as
  `{"users": [{"id": "..."}]}`, signed like the other API requests.
- A member list is only right if no member event is missed, so presence
  channels never skip events, whatever `--slow-consumer` says: they are not
  conflated, and a client that falls further behind than the channel's
  buffer is disconnected instead of missing events. `pusher-js` then
  reconnects and gets a fresh list.

## Client events

With `--pusher-client-events`, a client can send an event straight to the
other subscribers of a channel, as with `channel.trigger("client-typing",
data)` in `pusher-js`. It is off by default, as on Pusher, where an
application turns it on in its settings.

- Only on private and presence channels, and only on one the client is
  subscribed to; the name must start with `client-`.
- The sender does not get its own event back. On a presence channel, the
  event carries the sender's `user_id`, which `pusher-js` hands to the
  callback as `metadata.user_id`.
- A connection may send `--pusher-client-event-rate` events per second
  (10 by default). Further ones are dropped and answered with
  `pusher:error` code 4301.
- A client event's data may be up to `--max-payload-bytes`, and the whole
  frame up to 10 KB, as on Pusher. With client events on, a Pusher
  connection's frames may be that large; without them, client frames are
  limited to 4 KB. Set `--pusher-max-connections` when you turn them on.
- Client events share the channel with the events your backend sends. A
  client that sends many can push those out of the channel's buffer for
  subscribers that are behind, and with `--slow-consumer conflate` take
  their place for a subscriber that has several waiting. Turn client events
  on where the subscribers of a private channel can be trusted that far.
- Not on cache channels. A cache channel's cached event is the newest
  event on the channel, and a client event would replace it.

A refused client event is answered with `pusher:error` saying why, and the
connection stays open.

## Webhooks

With `--pusher-webhook-url`, the server tells your backend what happens on
its channels, as Pusher's webhooks do. Each request is a `POST` with a JSON
body, `{"time_ms": ..., "events": [...]}`, and two headers: `X-Pusher-Key`,
the application key, and `X-Pusher-Signature`, the hex HMAC-SHA256 of the
body under the application secret. Pusher's server libraries check them
unchanged (`pusher.webhook(request)` in Node.js, `$pusher->webhook(...)` in
PHP), so the endpoint that receives Pusher's webhooks today receives these.

| Event | Sent when | Fields |
|---|---|---|
| `channel_occupied` | A channel gets its first subscriber | `channel` |
| `channel_vacated` | A channel has had no subscriber for the delay | `channel` |
| `member_added` | A user joins a presence channel | `channel`, `user_id` |
| `member_removed` | A user has been off a presence channel for the delay | `channel`, `user_id` |
| `client_event` | A client sends a client event | `channel`, `event`, `data`, `socket_id`, and `user_id` on a presence channel |
| `cache_miss` | A client subscribes to a cache channel with no cached event; at most once a second per channel | `channel` |

- **The delay.** `channel_vacated` and `member_removed` wait 3 seconds
  (`--pusher-webhook-delay-ms`). A channel subscribed to again, or a user
  back, within that time sends neither event nor a new `channel_occupied`
  or `member_added`, so a page reload sends nothing.
- **Choose the events** with `--pusher-webhook-events`, for example
  `member_added,member_removed`. Without it the server sends every kind.
- **Delivery.** A request the endpoint answers with anything but 2xx, or
  not within 10 seconds, is sent again with growing pauses for 5 minutes,
  then given up on. Up to 8 requests are in flight at a time. Webhooks may
  arrive out of order, as Pusher's may; `time_ms` is when the request was
  made, not when the change happened, so allow for that when you order by
  it. Each event is sent at most once: in a cluster, a change whose answer
  from Redis is lost is put right in Redis by the next resync, but not
  reported.
- **Limits.** Events waiting beyond `--pusher-webhook-backlog`, or beyond
  32 MB, are dropped. `channel_occupied`, `channel_vacated` and
  `cache_miss`, which any client can cause by subscribing, may fill only
  half the backlog, so they never push out member and client events. If an
  application's public channels are open to anyone and you do not need
  those three, leave them out with `--pusher-webhook-events`. Delayed
  events waiting for their delay are capped by the backlog too; past it,
  they are sent at once.
- **TLS.** `https://` endpoints need a certificate from a public
  authority: the server checks it against the Mozilla roots built into it,
  not the system's. `HTTPS_PROXY` and `HTTP_PROXY` are followed if set.
- **On shutdown** the server sends what is still waiting at once, delayed
  events included, for up to 5 seconds.
- **Metrics:** `tickcast_pusher_webhook_events_sent_total`,
  `_failed_total` (given up on) and `_dropped_total` (backlog full).

**In a cluster**, every member event is sent once, by the server that
changed the member list in Redis; a server that takes a stopped server's
connections off sends the `member_removed` events for them. A user who moves
to another server within the delay is not reported removed, but that
server sends a second `member_added` for it. Client events are reported by
the server of the client that sent them, and cache misses by each server
for its own clients.

A channel is occupied while any server has a subscriber on it. Each server
records in Redis whether it has subscribers on a channel, and the server
whose record makes the channel occupied, or leaves it empty, sends the
event, so each is sent once. A server keeps its record for the delay after
its last subscriber leaves, so a client moving to another server within it
sends nothing. A stopped server's records are taken off by the server that
takes its connections off, which sends `channel_vacated` for the channels
left empty; a server that finds Redis lost its records puts them back, and
sends `channel_occupied` for the channels that makes occupied again.

## How it differs from Pusher

- **Cache channels use Tickcast's retention.** A cache channel keeps its
  last event for `--retain-ttl-secs` (24 hours by default), where Pusher
  keeps it for 30 minutes. With `--no-retain` nothing is kept, and every
  subscriber of a cache channel gets `pusher:cache_miss`.
- **Limits are Tickcast's.** Event data may be up to `--max-payload-bytes`
  (64 KB by default; Pusher's default is 10 KB), measured as it travels:
  quoted and escaped inside the event. The whole request, with its channel
  list, may be 1 KB larger than that. A connection may hold
  `--max-subscriptions` subscriptions. An event name has up to 200
  characters, a channel name up to 164, and one event goes to at most 100
  different channels.
- **Event names starting with `pusher:` or `pusher_internal:` are refused,**
  since clients would take them for frames from the server.
- **Socket ids are not sequential.** They are two numbers joined by a dot,
  as on Pusher, but the second cannot be guessed from another client's.
- **Slow clients are handled by `--slow-consumer`,** as for Tickcast's own
  protocol: by default a client that falls far behind misses the oldest
  events; `conflate` gives it only the latest event of each channel.
- **Connection tokens do not apply.** `--jwt-secret` protects Tickcast's
  own endpoint. A Pusher client needs only the application key, as on
  Pusher, and private channels are what restrict access.
- **An unknown application key** gets `pusher:error` with code 4001 and a
  close with the same code, which tells `pusher-js` not to reconnect.

## In a cluster

Pusher channels are shared between servers like Tickcast's own: an event
triggered through any server's API reaches the clients of all of them, and
`socket_id` keeps it from the one connection it names, on whichever server
that connection is. Servers of different Pusher applications can share a
cluster's Redis; each delivers only its own application's events.

One difference: a request that sends an event to several channels, or a
batch, is checked in full before anything is sent, but if the cluster's Redis
goes away halfway through, the answer is 503 and the events already sent stay
sent. Retrying the request can then deliver those twice.

**Presence channels are shared too.** A channel's members are kept in
Redis, so every client sees the same list whichever server it is on, a user
connected to two servers is one member, and the users endpoint of any
server answers for all of them. Member events are numbered with the
channel's other events and delivered by every server.

- **A server that stops** without taking its connections off, because it
  crashed or was killed, is noticed by the others when it has missed five
  heartbeats (10 seconds by default). They take its connections off, and the
  members who leave with them are announced. A server restarted in a rolling
  deploy is the same case. Its clients reconnect to the other servers right
  away, so a user who is back before the 10 seconds are up is never shown as
  having left.
- **Redis losing data**, or a server taken for dead while it was only cut
  off, is repaired by each server on its next heartbeat: it puts back the
  connections it has and drops the ones Redis holds for it beyond them.
  Clients may then be told of a member they already have.
- **When the bus is lost and followed again**, or a channel's numbering
  starts over, presence clients are disconnected, since their member list
  may have missed a change. `pusher-js` reconnects and gets a fresh one.
- **Joining takes a round trip to Redis**, as publishing does. While Redis is
  unavailable, presence subscriptions are refused with
  `pusher:subscription_error` of type `Unavailable` and client events are
  dropped.

**Client events** go through Redis like events from the API, and reach the
channel's subscribers on every server except the sender. One server sends
the client events and member changes of its connections to Redis in order.
Client events waiting for Redis are capped at
`--cluster-client-event-backlog` (10,000) per server; further ones are
dropped while Redis is slow or away, and counted in
`tickcast_cluster_client_events_dropped_total`.

## Pusher and Tickcast channels are separate

A Pusher channel and a Tickcast channel with the same name are two channels.
An event triggered through Pusher's API reaches Pusher clients only, and a
message published through `/v1/publish` or Redis reaches Tickcast clients
only.

## Run the compatibility tests

```sh
cargo build -p tickcast-server
cd compat/pusher
npm install
TICKCAST_BIN=../../target/debug/tickcast npm test
```
