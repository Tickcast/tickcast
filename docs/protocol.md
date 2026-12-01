# Tickcast protocol, version 1

The code-level source of truth is the `tickcast-protocol` crate. This document
describes the same thing for people writing clients in other languages.
[clients/js](../clients/js) is a complete client to read alongside it.

## Transport

- Endpoint: `GET /v1/ws`, upgraded to a WebSocket.
- Every application frame is a WebSocket **text** frame holding one JSON
  object with an `op` field. Binary frames are rejected with an `err` frame.
- Client frames are limited to 4096 bytes.

## Authentication

When the server has a JWT secret, the connection must present an HS256 token,
either as `?token=<JWT>` or as an `Authorization: Bearer <JWT>` header. A
missing, malformed or expired token fails the upgrade with HTTP 401.

A connection never outlives its token: when `exp` passes, the server closes
the connection with code 1008 and reason `token expired`. Clients reconnect
with a fresh token. Keep the clocks of the token issuer and the gateway in
sync; there is no leeway.

Claims:

| Claim | Required | Meaning |
|---|---|---|
| `exp` | yes | Expiry, seconds since the Unix epoch |
| `sub` | no | Subject, used in server logs |
| `channels` | no | Allowed channels: exact names, or a prefix ending in `*`. Absent means all channels. |

## Channel names

1 to 128 bytes of ASCII letters, digits and `_ - : . = @ /`.

## Client to server

| Frame | Meaning |
|---|---|
| `{"op":"sub","ch":"<channel>","id":1}` | Subscribe. `id` is optional and echoed in the reply. |
| `{"op":"sub","ch":"<channel>","since":17,"epoch":9001}` | Subscribe and ask for the messages after `since`; see [Recovery](#recovery). |
| `{"op":"unsub","ch":"<channel>","id":2}` | Unsubscribe. |
| `{"op":"ping"}` | Keepalive; the server replies `{"op":"pong"}`. |

## Server to client

| Frame | Meaning |
|---|---|
| `{"op":"hello","sid":42,"v":1,"ping_interval_s":25}` | First frame on every connection. |
| `{"op":"sub_ok","ch":"...","seq":17,"epoch":9001,"id":1}` | Subscribed. `seq` is the channel's latest sequence number and `epoch` identifies the run of numbers it belongs to. `recovered` is present when the `sub` carried `since`. |
| `{"op":"unsub_ok","ch":"...","id":2}` | Unsubscribed. |
| `{"op":"msg","ch":"...","seq":18,"data":<json>}` | A published message. `data` is byte-for-byte what was published. |
| `{"op":"pong"}` | Reply to `ping`. |
| `{"op":"err","code":"...","msg":"...","ch":"...","id":1}` | A request failed. The connection stays open. |

Error codes: `bad_request`, `invalid_channel`, `forbidden`, `limit_exceeded`.

## Delivery semantics

- **Ordering.** Messages on one channel arrive in `seq` order. `seq` starts
  at 1 and increases by one per message for as long as the server keeps the
  channel in memory. It starts over when the server restarts or forgets a
  channel nobody was using, and the channel's `epoch` changes with it: two
  sequence numbers can only be compared under the same epoch. An epoch is a
  positive integer below 2^53.
- **Last value.** Unless the server runs with `--no-retain`, a new subscriber
  receives `sub_ok` followed by the channel's most recent `msg`, if there is
  one. The message is kept for `--retain-ttl-secs` (24 hours by default)
  after it was published; later subscribers get `sub_ok` alone. A channel
  with no subscribers and no kept message is forgotten, and its `seq` starts
  again at 1.
- **At most once.** A message is delivered at most once. Every channel
  keeps its most recent messages for subscribers that have not read them
  yet: up to `--channel-buffer` of them (256 by default), each for at most
  `--channel-buffer-secs` (10 by default). A subscriber further behind than
  that has missed messages, and `--slow-consumer` decides what happens. A
  channel nobody is subscribed to keeps only its last message.
  - `drop` (the default): the client sees a gap in `seq` and continues with
    the oldest message the channel still keeps.
  - `disconnect`: the server closes the connection with code 1008 and
    reason `slow consumer`.
  - `conflate`: the client gets only the newest message of the channel
    whenever more than one is waiting for it, not just when it is far
    behind. Gaps in `seq` are then normal. Use it when only the latest
    value matters, as with prices.
- **Clients must keep reading.** The server buffers up to 128 KB of frames
  for a connection before writing them to its socket. If the socket takes
  none of a full buffer for `--write-timeout-secs` (10 seconds by default),
  the server drops the connection without a close frame. A client that reads
  slowly but steadily is not dropped; it only falls behind, as described
  under "At most once". Token expiry, the slow-consumer policy and shutdown
  also close a connection that is not reading; the close frame is sent only
  if the client takes it within one second.
- **WebSocket pings.** The server answers client pings, but a client that
  sends them without reading the answers is disconnected.
- **Keepalive.** The server sends a WebSocket ping every `ping_interval_s`
  seconds and closes connections that stay silent for two intervals. Browsers
  answer pings automatically.
- **Shutdown.** On graceful shutdown the server closes with code 1001;
  clients should reconnect with backoff.
- **Renumbering.** In a cluster (several servers sharing channels), a
  channel's numbering can start over while a client is on it, if the
  cluster's Redis lost the channel's state. The server then closes the
  connection with code 1012 and reason `channel renumbered`; the client
  reconnects, subscribes again and gets the new epoch in `sub_ok`.
- **Epoch 0.** In a cluster, a `sub_ok` for a channel the server has never
  seen a message on carries epoch 0: "not numbered yet". The first message
  that arrives brings the real numbering. A subscription under epoch 0 cannot
  be resumed; a client that had messages under another epoch should treat
  epoch 0 as a gap of unknown size.

## Recovery

A client that was subscribed before can get what it missed, by saying where
it stopped:

```json
{"op": "sub", "ch": "match:123", "since": 17, "epoch": 9001}
```

`since` is the `seq` of the last message it received and `epoch` is from the
`sub_ok` of that subscription. Both are needed; `since` alone is ignored.

- If the epoch is still the channel's and the channel still holds every
  message after `since`, the answer is `sub_ok` with `"recovered": true`,
  followed by those messages in order. Nothing is repeated: not the last
  value either, which the client already has or is about to get in turn.
- Otherwise the answer is `sub_ok` with `"recovered": false`, followed by the
  channel's last value as for a new subscription. The client has missed
  messages and should treat it as a gap.

What a channel holds is what `--channel-buffer` and `--channel-buffer-secs`
keep, so recovery covers a reconnect of a few seconds, not an hour offline.
A channel with no subscribers keeps only its last message, so a client that
was a channel's only subscriber cannot recover unless the server runs with
`--buffer-idle-channels`, which keeps every channel's buffer at the cost of
memory. Nothing is recovered across a server restart.

With `--slow-consumer conflate` a recovering client gets the newest of the
messages it missed, like any client that is behind.

Recovery is not tied to having been connected: any client allowed to
subscribe to a channel can ask for the messages the channel still holds, so
a token grants the channel's last few seconds as well as what comes next.

## Connections

The server closes a TCP connection straight after accepting it when
`--max-connections` are already open. It closes an HTTP connection that has
not sent a complete request header within `--http-header-timeout-secs`
(30 seconds by default); that includes a kept-alive connection waiting
between two requests, so a publisher that reuses connections must be ready
to reconnect. WebSocket connections are not affected by this timeout.

## Publishing

`POST /v1/publish`, with `Authorization: Bearer <API key>` when a key is set.
The key is checked before the body is read.

```json
{"channel": "match:123", "data": {"home": 1.85}}
```

`data` is any JSON value up to `--max-payload-bytes`. Response:

```json
{"seq": 18, "subscribers": 1042}
```

`subscribers` is how many connections were subscribed to the channel when
the message was published, on the server that took the request: in a
cluster, the other servers' subscribers are not counted, though they receive
the message too. A request the cluster cannot take, because its Redis is
unreachable, gets 503. Whether each of them receives it depends on how
well it keeps up; the server's `tickcast_messages_dropped_total` and
`tickcast_messages_conflated_total` metrics count what was missed. A `seq`
of 0 means nobody was subscribed and retention is off.

| Status | Cause |
|---|---|
| 400 | Malformed body or invalid channel name |
| 401 | Missing or wrong API key |
| 413 | Payload too large |
| 503 | In a cluster: its Redis cannot be reached; publish again |
