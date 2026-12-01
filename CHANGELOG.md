# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.4.0] - 2026-12-01

Pusher webhooks, on one server and in a cluster, so an application that
uses Pusher's webhooks moves without changing its endpoint; and a guide to
moving a running application from Pusher.

### Added

- Pusher webhooks, with `--pusher-webhook-url`: `channel_occupied`,
  `channel_vacated`, `member_added`, `member_removed`, `client_event` and
  `cache_miss`, signed with the application secret as Pusher signs them, so
  an endpoint written for Pusher's webhooks takes them unchanged.
  `channel_vacated` and `member_removed` wait 3 seconds
  (`--pusher-webhook-delay-ms`), and a return within that time sends
  nothing. Failed requests are retried for 5 minutes; events beyond
  `--pusher-webhook-backlog` (10,000) or 32 MB are dropped, and the kinds
  any client can cause by subscribing take at most half of it.
  `--pusher-webhook-events` picks the events and `--pusher-webhook-batch`
  sends up to 100 per request.
  In a cluster each event is sent once, by the server whose record in
  Redis changed the member list or made a channel occupied or empty; a
  server that takes a stopped one's connections off reports what leaves
  with them. Metrics `tickcast_pusher_webhook_events_sent_total`,
  `_failed_total` and `_dropped_total`; Helm values `pusher.webhook.enabled`,
  `.url` (kept in the Secret), `.events` and `.batch`.
- `docs/migrate-from-pusher.md`: moving a running application from Pusher
  without dropping events, with settings for Laravel, Pusher's server
  libraries, `pusher-js` and the mobile clients.

### Changed

- The release binary is about 7 MB instead of 5 MB: webhooks need an HTTP
  client with TLS.

### Fixed

- In a cluster, a server wrongly taken for dead, and cleaned up after by
  another, could stay missing from Redis's presence members when its first
  write after coming back was a presence join: that write hid the loss from
  its next heartbeat, which would have put the members back. It now starts
  the resync itself.

## [0.3.0] - 2026-12-01

Pusher compatibility, clustering, recovery on reconnect, a container image
and a Helm chart. An idle connection now takes 2.8 KB instead of 5.2 KB.
Two changes break existing setups: `--send-queue` is replaced by
`--channel-buffer`, and the publish API's answer changed (see Changed).

### Added

- Pusher compatibility. With `--pusher-app-id`, `--pusher-app-key` and
  `--pusher-app-secret` the server speaks the Pusher Channels protocol at
  `/app/{key}` and accepts Pusher's HTTP API at `/apps/{id}/events` and
  `/apps/{id}/batch_events`, so `pusher-js`, Laravel Echo and Pusher's server
  libraries work unchanged. Public, private, presence and cache channels,
  client events, request signing and `socket_id` exclusion are covered;
  encrypted channels and webhooks are not. Pusher clients need no token, so
  they have their own limits, `--pusher-max-connections` and
  `--pusher-max-channels`. See `docs/pusher.md`.
- Pusher presence channels. A presence subscription is signed for a user
  (`channel_data`); the client gets the channel's members, and the others
  get `pusher_internal:member_added` and `pusher_internal:member_removed`.
  A user on several connections is one member. `--pusher-max-presence-members`
  (default 100) limits the users on a channel, whose member list must also
  fit in `--max-payload-bytes`; `--pusher-presence-join-rate` (default 10 per
  second) limits how often a connection joins one; and
  `GET /apps/{id}/channels/{channel}/users` lists them. Signed `GET`
  requests to the API are accepted for it. Presence channels never skip an
  event, whatever `--slow-consumer` says: a client too far behind is
  disconnected and gets a fresh list when it reconnects.
- Pusher client events, with `--pusher-client-events`: a client sends a
  `client-` event to the other subscribers of a private or presence channel
  it is on, with its `user_id` on a presence channel. Limited to
  `--pusher-client-event-rate` per connection per second (default 10;
  further events get error 4301) and to `--max-payload-bytes`; not on cache
  channels. With it on, Pusher connections may send frames of up to 10 KB.
- Recovery on reconnect. `sub` takes `since` and `epoch`; if the channel
  still holds every message after `since`, `sub_ok` says `"recovered": true`
  and those messages follow in order. `sub_ok` now always carries the
  channel's `epoch`, which changes whenever its sequence numbers start over.
  `--buffer-idle-channels` keeps the buffer of channels with no subscribers,
  which a channel's only subscriber needs in order to recover. The JavaScript
  client resumes by itself and reports `{ recovered }` in `onSubscribed`.
- Clustering. Servers given the same `--cluster-redis-url` share their
  channels through Redis: a message published to any of them is numbered
  once, in Redis, and delivered by all of them with the same sequence number
  and epoch, so a client that moves to another server recovers what it
  missed. Each channel's last value is kept in Redis and loaded by a server
  before it takes connections. A server keeps working through a Redis
  restart, refusing publishes (HTTP 503) only while Redis is away, and
  never reuses a sequence number when Redis comes back with older data. A
  server that stops hearing the cluster's heartbeats reconnects and
  reloads. A cluster needs Redis 7 or later.
- In a cluster, `sub_ok` carries epoch 0 for a channel the server has not
  seen a message on yet, and a client whose channel's numbering starts over
  is closed with code 1012 so that it subscribes again. The JavaScript client
  handles both.
- Presence channels and client events work in a cluster. A presence
  channel's members are kept in Redis and changed by Lua scripts; member
  events are numbered with the channel's other events, and a joining client
  gets the list with the position it is true at, so it sees every later
  change once. Servers record their heartbeat with Redis's clock and take
  the connections of a server silent for five heartbeats off their
  channels; a server that finds itself taken for dead, or Redis without its
  records, puts its connections back. A presence client is disconnected,
  and gets a fresh list when it reconnects, when the bus is lost or the
  channel's numbering starts over. Client events go through Redis like API
  events; `--cluster-client-event-backlog` (10,000) caps those waiting for
  Redis, and `tickcast_cluster_client_events_dropped_total` counts the ones
  dropped. While a presence channel has members its numbering in Redis does
  not expire. `presence-cache-` channels are refused.
- `/readyz`, which answers 503 while a clustered server is not following the
  cluster, and the metrics `tickcast_cluster_following` and
  `tickcast_cluster_stale_messages_total`.
- A container image for amd64 and arm64, published by every release to
  `ghcr.io/tickcast/tickcast`. It is distroless, runs as a non-root user and
  needs no writable filesystem.
- A Helm chart in `deploy/helm/tickcast`, which runs under the `restricted`
  Pod Security Standard and refuses settings that cannot work, such as
  several replicas without Redis, or Pusher on several replicas without
  `cluster.enabled`. `cluster.enabled` runs several replicas as a cluster,
  and the readiness probe uses `/readyz`. Values `pusher.maxPresenceMembers`,
  `pusher.presenceJoinRate`, `pusher.clientEvents` and
  `pusher.clientEventRate` set the presence and client-event flags. CI
  installs the chart in a kind cluster, as two replicas, and sends messages
  through it.
- `deploy/smoke.mjs`, an end-to-end check of a running server, and
  `docs/deploy.md`, the deployment guide.
- `--slow-consumer conflate`: a subscriber with several messages of a
  channel waiting gets only the newest. The metric
  `tickcast_messages_conflated_total` counts the ones skipped.
- A JavaScript and TypeScript client in `clients/js` (`@tickcast/client`,
  not yet on npm): automatic reconnect with backoff, resubscription, a fresh
  token for every connection, duplicate suppression for the replayed last
  value, and gap detection.
- `--write-timeout-secs` (default 10): a client that takes none of the data
  waiting for it in this time is disconnected. A slow client that keeps
  reading is not.
- `--max-connections`: a limit on open TCP connections. It is off by default.
- Metrics `tickcast_write_timeouts_total`, `tickcast_retained_expired_total`
  and `tickcast_connections_rejected_total`.
- `Subscription::require_every_frame` in `tickcast-core`: a channel whose
  subscribers must get every frame or be told they lagged.
  `Subscription::skip_to` places a subscription after a given message,
  even one the hub has not received yet.
- `bench/compare.sh tickcast-pusher` loads Tickcast through its Pusher
  endpoints.
- `tickcast-bench --subscriptions <n>` subscribes every connection to several
  channels, and `SUBSCRIPTIONS` does the same for test B of
  `bench/compare.sh`.
- `tickcast-bench --record <file>` appends the result as a line of JSON,
  `--tag name=value` labels it, and `--max-in-flight` bounds the publishes
  waiting for an answer. The report gains the 99.9th percentile, the publish
  API's answer time and how far the publisher fell behind its schedule.

### Changed

- **Breaking:** messages are no longer queued per connection. Each channel
  keeps its recent messages once and subscribers read them from there. With
  a smaller connection task as well, an idle connection takes 2.8 KB instead
  of 5.2 KB. `--send-queue` is replaced by
  `--channel-buffer` (messages kept per channel, default 256) and
  `--channel-buffer-secs` (how long, default 10).
- **Breaking:** `POST /v1/publish` answers `{"seq", "subscribers"}`. It can no
  longer say how many subscribers dropped the message, because that is now
  decided when each of them reads; `delivered` and `dropped` are gone.
- `--slow-consumer disconnect` closes a connection when it is found to have
  lost messages, which is when it next reads. A connection that reads
  nothing at all is closed by the write timeout, as before.
- `tickcast_messages_delivered_total` counts frames handed to connections
  for writing, not frames queued at publish time.
- A channel's retained last message now expires 24 hours after it was
  published. Before, it was kept until the server restarted, so every channel
  ever published to stayed in memory. `--retain-ttl-secs` changes the time;
  `0` restores the old behaviour.
- The read buffer of every connection is 256 bytes instead of 4 KB, which
  lowers memory per connection.
- An HTTP connection that sends no complete request header for 30 seconds is
  closed, including an idle kept-alive one. Before, it was kept for ever.
  `--http-header-timeout-secs` changes the time.
- The publish API checks the key before it reads the body, so a request with
  a wrong key and an oversized body now gets 401, not 413.
- The server refuses to start with an empty `--jwt-secret` or `--api-key`.
- Logs carry no terminal colour codes when the output is not a terminal,
  so container log collectors get plain text.
- `tickcast-bench` publishes open-loop: every publish is sent at its
  scheduled time whether or not earlier ones were answered, and latency is
  counted from that scheduled time. Before, it waited for each answer, so a
  server that was slow to accept a publish was simply offered less load. A
  run now publishes exactly rate x channels x duration messages, and failed
  publishes are counted instead of ending the run.
- `bench/compare.sh` pins the server and the generator to separate CPUs
  instead of applying a CPU quota, pins the exact image version of every
  server, runs each test at several rates and several times, and can run the
  server on a second machine. Results go to a JSON-lines file that the new
  `bench/report.py` turns into tables.

### Fixed

- A client that stopped reading kept its connection indefinitely: token
  expiry, `--slow-consumer disconnect` and shutdown were all ignored while
  the server was blocked writing to it, and nothing ended the blocked write.
- A client that sent WebSocket pings without reading the answers could grow
  the server's write buffer without limit. The buffer now has a ceiling and
  such a connection is closed.
- Publishing was briefly held up while the server looked through its
  channels: counting them locked the whole channel map. The map is now split
  into more parts and keeps its own count.

## [0.2.0] - 2026-11-29

### Changed

- **Breaking:** the project is renamed from Fanout to Tickcast. The binaries
  are now `tickcast` and `tickcast-bench`, environment variables start with
  `TICKCAST_`, metrics start with `tickcast_`, and the default Redis prefix
  is `tickcast:`. The wire protocol is unchanged.
- `tickcast-bench` uses `bench-<n>` channel names (`--channel-prefix`) and a
  4 KB read buffer per connection, which cuts its own memory use sharply.

### Added

- `tickcast-bench --protocol centrifugo|pusher` runs the same load against
  Centrifugo and Pusher-protocol servers for like-for-like comparisons.
- `tickcast-bench --ramp-timeout` stops a run whose connections never finish
  opening.
- `docs/benchmarks.md` and `bench/compare.sh`: a first comparison with
  Centrifugo, Sockudo and Soketi, and the script that reproduces it.

### Fixed

- `tickcast-bench` no longer counts a retained message replayed on subscribe
  as a slow delivery.

## [0.1.0] - 2026-11-29

First release, published under the name Fanout.

### Added

- WebSocket endpoint `/v1/ws` with protocol version 1: `sub`, `unsub`, `ping`.
- HTTP publish API `POST /v1/publish`.
- Redis pub/sub ingest (`--redis-url`, `--redis-prefix`).
- Last-value retention: new subscribers receive the channel's latest message.
- Bounded per-connection send queues with a `drop` or `disconnect` policy for
  slow consumers.
- HS256 JWT connection tokens with per-channel grants; API key for publishing.
  A connection is closed when its token expires.
- Prometheus metrics at `/metrics` and a health check at `/healthz`.
- Graceful shutdown on SIGINT and SIGTERM.
- `tickcast-bench` load generator.

[Unreleased]: https://github.com/Tickcast/tickcast/compare/v0.4.0...HEAD
[0.4.0]: https://github.com/Tickcast/tickcast/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/Tickcast/tickcast/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/Tickcast/tickcast/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/Tickcast/tickcast/releases/tag/v0.1.0
