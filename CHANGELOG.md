# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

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

### Added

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
- `tickcast-bench --record <file>` appends the result as a line of JSON,
  `--tag name=value` labels it, and `--max-in-flight` bounds the publishes
  waiting for an answer. The report gains the 99.9th percentile, the publish
  API's answer time and how far the publisher fell behind its schedule.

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

[Unreleased]: https://github.com/Tickcast/tickcast/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/Tickcast/tickcast/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/Tickcast/tickcast/releases/tag/v0.1.0
