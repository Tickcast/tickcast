# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
