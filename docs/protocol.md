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
| `{"op":"unsub","ch":"<channel>","id":2}` | Unsubscribe. |
| `{"op":"ping"}` | Keepalive; the server replies `{"op":"pong"}`. |

## Server to client

| Frame | Meaning |
|---|---|
| `{"op":"hello","sid":42,"v":1,"ping_interval_s":25}` | First frame on every connection. |
| `{"op":"sub_ok","ch":"...","seq":17,"id":1}` | Subscribed. `seq` is the channel's latest sequence number. |
| `{"op":"unsub_ok","ch":"...","id":2}` | Unsubscribed. |
| `{"op":"msg","ch":"...","seq":18,"data":<json>}` | A published message. `data` is byte-for-byte what was published. |
| `{"op":"pong"}` | Reply to `ping`. |
| `{"op":"err","code":"...","msg":"...","ch":"...","id":1}` | A request failed. The connection stays open. |

Error codes: `bad_request`, `invalid_channel`, `forbidden`, `limit_exceeded`.

## Delivery semantics

- **Ordering.** Messages on one channel arrive in `seq` order. `seq` starts
  at 1 and increases by one per message for as long as the server keeps the
  channel in memory. It resets when the server restarts.
- **Last value.** Unless the server runs with `--no-retain`, a new subscriber
  receives `sub_ok` followed by the channel's most recent `msg`, if there is
  one. The message is kept for `--retain-ttl-secs` (24 hours by default)
  after it was published; later subscribers get `sub_ok` alone. A channel
  with no subscribers and no kept message is forgotten, and its `seq` starts
  again at 1.
- **At most once.** A message is delivered at most once. A gap in `seq`
  means the client was too slow and messages were dropped; with
  `--slow-consumer disconnect` the server instead closes the connection with
  code 1008.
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
{"seq": 18, "delivered": 1042, "dropped": 0}
```

`delivered` counts subscribers whose queue accepted the frame; `dropped`
counts subscribers that were too slow. A `seq` of 0 means nobody was
subscribed and retention is off.

| Status | Cause |
|---|---|
| 400 | Malformed body or invalid channel name |
| 401 | Missing or wrong API key |
| 413 | Payload too large |
