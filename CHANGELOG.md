# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-11-29

First release.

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
- `fanout-bench` load generator.

[Unreleased]: https://github.com/ivankupach/fanout/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/ivankupach/fanout/releases/tag/v0.1.0
