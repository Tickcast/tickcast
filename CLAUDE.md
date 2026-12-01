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
| `crates/tickcast-server` | The `tickcast` binary: axum WebSocket + HTTP API, JWT auth, Redis ingest, Pusher compatibility. |
| `crates/tickcast-bench` | The `tickcast-bench` load generator. |

Dependency direction: `server → core`, `server → protocol`. `bench` is
standalone: it speaks several wire protocols so it can load other gateways too.
`core` and `protocol` never depend on each other or on a web framework.

Inside the server, `ws.rs` is the connection loop and knows no wire format.
The frames are in `native.rs` (Tickcast's protocol) and `pusher/` (the Pusher
protocol and HTTP API), chosen per connection by `ws::Dialect`. A Pusher
channel lives in the hub under a name no Tickcast channel can have
(`pusher::App::hub_key`), so the two protocols never share a channel.
`compat/pusher` runs Pusher's own JavaScript libraries against the binary.

`Dockerfile` builds the image from source; `Dockerfile.release` assembles the
release image from the binaries the release workflow built. Keep their final
stages the same. The Helm chart is in `deploy/helm/tickcast`; CI installs it in
a kind cluster and runs `deploy/smoke.mjs` through it.

`docs/` is also the website, built with VitePress (`cd docs && npm ci &&
npm run build`; config in `docs/.vitepress/config.mts`). Keep links in
`docs/` relative so they work on GitHub too: the build turns links to files
outside `docs/` into GitHub links and fails on any that do not exist. The
Configuration page includes the README's table through the `configuration`
region; keep its markers when editing the table.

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
2. `Hub::publish` assigns the channel `seq`, encodes the frame **once**,
   appends it to the channel's log (the last `--channel-buffer` frames) and
   notifies the channel's subscribers. Nothing is queued per subscriber.
3. Each connection is one task (`ws.rs`) selecting over client frames, its
   wake-up `Notify`, keepalive and shutdown. Woken, it calls `Hub::drain` for
   each of its subscriptions, which reads from the log whatever is past the
   subscription's cursor, and writes the batch in one flush. A subscriber
   that fell behind meets the slow-consumer policy there, not at publish.

In a cluster (`--cluster-redis-url`, `cluster/mod.rs`) step 2 moves: the API hands
the message to a Lua script in Redis that numbers it, stores it as the last
value and broadcasts it; every server, the publishing one included, applies
it from the bus with `Hub::publish_sequenced`. The hub then never numbers a
channel itself (`HubConfig::external_sequence`), and a channel it knows only
by name has epoch 0. Cluster tests need `TICKCAST_TEST_REDIS`.

Pusher presence members live in Redis in a cluster (`cluster/presence.rs`),
and on a single server in `pusher/presence.rs`. Either way a joining
connection subscribes to the hub before it takes the member list, presence
channels never skip frames (`Subscription::require_every_frame`), and in a
cluster the subscription skips to the position the list is true at
(`Subscription::skip_to`). Joins, leaves and client events of one server go
to Redis through one ordered queue.

## Rules that are easy to break

- The publish path must stay non-blocking: no `.await` and no per-subscriber
  allocation, and the channel's log is unlocked before subscribers are woken.
- Never hold a `DashMap` guard across another call into the same map. A
  channel's locks are taken in one order: `wakers`, then `log`.
- The connection task's size is memory per connection. `serve` and `write`
  in `ws.rs` are plain functions returning `async` blocks, not `async fn`,
  because an `async fn` stores each argument twice; check the task's size
  with `-Zprint-type-sizes` on nightly before adding state to them.
- A change a client can observe is a protocol change: update
  `tickcast-protocol`, `docs/protocol.md`, `CHANGELOG.md` and an e2e test together.
  For the Pusher side that is `docs/pusher.md`, `tests/pusher.rs` and, when
  Pusher's libraries would notice, `compat/pusher`.
- No `unsafe` (forbidden by lint), no `unwrap()` outside tests.
- Do not put a performance number in the README without the `tickcast-bench`
  command and hardware that produced it.

More detail lives in `.claude/rules/`. Releases follow `.claude/skills/release/`.
