# Tickcast

Self-hosted realtime WebSocket fan-out gateway in Rust. One binary; a backend
publishes once and Tickcast delivers to every subscriber. Open-core: this repo
is the Apache-2.0 core. Target users run live odds, sports data and market
feeds, so the things that matter are memory per connection, tail latency when
one channel has a huge audience, and predictable behaviour for slow clients.

## Layout

| Crate | Role |
|---|---|
| `crates/tickcast-core` | Pub/sub hub. No I/O, no JSON, generic over the frame type. |
| `crates/tickcast-protocol` | Wire protocol types and channel-name rules. Shared with clients. |
| `crates/tickcast-server` | The `tickcast` binary: axum WebSocket + HTTP API, JWT auth, Redis ingest. |
| `crates/tickcast-bench` | The `tickcast-bench` load generator. |

Dependency direction: `server → core`, `server → protocol`. `bench` is
standalone: it speaks several wire protocols so it can load other gateways too.
`core` and `protocol` never depend on each other or on a web framework.

## Commands

```sh
cargo fmt --all
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo run -p tickcast-server -- --dev          # local server, no auth
cargo run --release -p tickcast-bench -- -c 10000 --rate 20
```

If no Rust toolchain is installed locally, run the same commands in Docker:

```sh
docker run --rm -v "$PWD":/work -v tickcast-cargo:/usr/local/cargo/registry \
  -v tickcast-target:/target -e CARGO_TARGET_DIR=/target -w /work rust:1-bookworm \
  cargo test --workspace
```

## How a message flows

1. `POST /v1/publish` (`http.rs`) or Redis (`redis_ingest.rs`) calls `AppState::publish`.
2. `Hub::publish` assigns the channel `seq`, encodes the frame **once**, and
   `try_send`s a cheap clone into each subscriber's bounded queue.
3. Each connection is one task (`ws.rs`) selecting over client frames, its
   queue, keepalive and shutdown; it batches queued frames into one flush.

## Rules that are easy to break

- The publish path must stay non-blocking: no `.await` and no per-subscriber
  allocation while a channel entry is locked.
- Never hold a `DashMap` guard across another call into the same map.
- A change a client can observe is a protocol change: update
  `tickcast-protocol`, `docs/protocol.md`, `CHANGELOG.md` and an e2e test together.
- No `unsafe` (forbidden by lint), no `unwrap()` outside tests.
- Do not put a performance number in the README without the `tickcast-bench`
  command and hardware that produced it.

More detail lives in `.claude/rules/`. Releases follow `.claude/skills/release/`.
