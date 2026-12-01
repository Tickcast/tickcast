<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/logo-light.svg">
    <img src="assets/logo-light.svg" alt="Tickcast" width="340">
  </picture>
</p>

<p align="center">
  <strong>A self-hosted realtime WebSocket gateway in a single binary.</strong>
</p>

<p align="center">
  <a href="https://github.com/Tickcast/tickcast/actions/workflows/ci.yml"><img src="https://github.com/Tickcast/tickcast/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Tickcast/tickcast/releases/latest"><img src="https://img.shields.io/github/v/release/Tickcast/tickcast" alt="Latest release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="License: Apache-2.0"></a>
</p>

<p align="center">
  <a href="#quick-start">Quick start</a> ·
  <a href="https://tickcast.github.io/tickcast/">Docs</a> ·
  <a href="#benchmarks">Benchmarks</a> ·
  <a href="clients/js">JavaScript client</a> ·
  <a href="#roadmap">Roadmap</a> ·
  <a href="#support">Support</a>
</p>

---

Your backend publishes an event once; Tickcast delivers it to every
subscribed client.

It is built for feeds where one update goes to a very large audience: live
odds, sports scores, market data, dashboards. It is written in Rust, has no
garbage collector pauses and needs no other service to run on one node.

> **Status: early (v0.2).** The protocol may still change before 1.0.
> Until v0.1.0 the project was called Fanout.

## Why

Hosted realtime services bill per connection, so the invoice grows with your
audience. A Node.js fleet is cheap to start and expensive to keep alive under
load. Tickcast is the third option: run one small binary on your own machines
and keep the data inside your network.

## Quick start

```sh
cargo build --release

# Development mode: no authentication. Never use --dev in production.
./target/release/tickcast --dev
```

Or in a container, and on Kubernetes with the Helm chart in
[deploy/helm/tickcast](deploy/helm/tickcast); [docs/deploy.md](docs/deploy.md)
covers both:

```sh
docker build -t tickcast .
docker run --rm -p 8080:8080 tickcast --dev
```

Subscribe (any WebSocket client; this uses [websocat](https://github.com/vi/websocat)):

```sh
websocat ws://127.0.0.1:8080/v1/ws
{"op":"sub","ch":"match:123"}
```

Publish:

```sh
curl -X POST http://127.0.0.1:8080/v1/publish \
  -H 'content-type: application/json' \
  -d '{"channel":"match:123","data":{"home":1.85,"away":2.10}}'
```

The subscriber receives:

```json
{"op":"msg","ch":"match:123","seq":1,"data":{"home":1.85,"away":2.10}}
```

### Production

```sh
tickcast --jwt-secret "$JWT_SECRET" --api-key "$API_KEY"
```

- Clients connect with `ws://host/v1/ws?token=<JWT>` (or an
  `Authorization: Bearer` header). Tokens are HS256, must carry `exp`, and may
  carry `channels`, a list of allowed channel names or prefixes such as
  `"match:*"`. Without `channels`, the token grants every channel. A
  connection is closed when its token expires.
- Publishers send `Authorization: Bearer <API key>`.
- Terminate TLS in front of Tickcast (nginx, Caddy, a cloud load balancer).
- `/metrics` is unauthenticated; keep it on a private network.
- `/healthz` says the process is up; `/readyz` says it is delivering, which
  in a cluster means it follows the cluster's bus. Point load balancers at
  `/readyz`.
- Set `--max-connections` to what the machine can hold, and the process's
  open-file limit above it.

### Publishing through Redis

```sh
tickcast --jwt-secret ... --api-key ... --redis-url redis://127.0.0.1:6379
redis-cli PUBLISH tickcast:match:123 '{"home":1.85}'
```

Tickcast pattern-subscribes to `tickcast:*` (change it with `--redis-prefix`) and
strips the prefix to get the channel name.

## Features

- **Channels and subscriptions** over WebSocket with a small JSON protocol
  ([docs/protocol.md](docs/protocol.md)).
- **Runs as a cluster.** Several servers share their channels through Redis:
  publish to any of them, and clients that move from one to another recover
  what they missed ([docs/deploy.md](docs/deploy.md)).
- **Two ways to publish:** an HTTP API, or Redis pub/sub if your backend
  already publishes there.
- **Last value on subscribe.** A client that joins late immediately gets the
  channel's most recent message, so a price board does not start empty. The
  message is kept for 24 hours unless you change `--retain-ttl-secs`.
- **Slow consumers cannot hurt fast ones.** A message is stored once in its
  channel and every subscriber reads it from there at its own pace; nothing
  is queued per connection. A client that falls behind loses the oldest
  messages, is disconnected, or gets only the newest value, by your choice.
  A client that stops reading altogether is closed once the server has been
  unable to write to it for `--write-timeout-secs`.
- **Recovery on reconnect.** A client that comes back says where it
  stopped and gets exactly the messages it missed, as long as the channel
  still holds them ([docs/protocol.md](docs/protocol.md#recovery)).
- **Conflation.** With `--slow-consumer conflate`, a client that has several
  updates of a channel waiting gets the latest one only, which is what a
  price needs.
- **JWT connection tokens** with per-channel permissions, and an API key for
  publishing.
- **Prometheus metrics** at `/metrics`, health check at `/healthz`.
- **One static-ish binary, about 7 MB.** No runtime, no required database.
- **JavaScript and TypeScript client** for browsers and Node.js, with
  reconnect, resubscribe and gap detection ([clients/js](clients/js)).
- **Pusher compatible.** Applications written for Pusher, with `pusher-js`,
  Laravel Echo or Pusher's server libraries, work by changing the host they
  point at ([docs/pusher.md](docs/pusher.md); moving a live application:
  [docs/migrate-from-pusher.md](docs/migrate-from-pusher.md)).

## Benchmarks

Tickcast from `main` after 0.2.0, on one AMD Ryzen 7 7800X3D workstation:
each server pinned to one CPU, the generator on four other cores, loopback,
median of three runs. Method, full tables and caveats are in
[docs/benchmarks.md](docs/benchmarks.md).

| | Tickcast | Centrifugo 6.10.3 | Sockudo 5.2.0 | Soketi 1.6.1 |
|---|---|---|---|---|
| Memory per idle connection | 2.9 KB | 35 KB (27 KB tuned) | 236 KB (133 KB tuned) | 3.6 KB |
| 100 channels, 100,000 deliveries/s: p99 latency | 2.1 ms | 3.1 ms | 3.4 ms | 5.6 ms |
| One channel, 10,000 subscribers, 200,000 deliveries/s: p99 | 58 ms | 144 ms | 2.0 s | 3.3 s |
| The same at 800,000 deliveries/s: delivered, p99 | 100%, 71 ms | 100%, 1.1 s | 95%, 26 s | 91%, 38 s |

At lighter loads the four servers are within a millisecond or two of each
other. Through its Pusher-compatible endpoints, the protocol Sockudo and
Soketi speak, Tickcast measures the same as through its own: 2.9 KB per
connection and a p99 of 60 ms and 71 ms in the last two rows. This is a
workstation, not dedicated hardware; that run is on the roadmap.

`bench/compare.sh` runs the whole comparison in Docker and `bench/report.py`
prints its tables; the exact commands are under
[Reproduce](docs/benchmarks.md#reproduce).

### Run your own load

The repository ships its own load generator so anyone can reproduce numbers:

```sh
cargo build --release
./target/release/tickcast --dev &

# Memory per connection: hold 20,000 idle subscribed connections.
./target/release/tickcast-bench -c 20000 --rate 0 --duration 30

# Fan-out: 10,000 subscribers on one channel, 20 messages per second.
./target/release/tickcast-bench -c 10000 --channels 1 --rate 20 --duration 10
```

Raise the open-file limit first (`ulimit -n 200000`).

The generator works open-loop: every message is sent at its scheduled time
and latency is counted from that time, so a server that is slow to accept a
message cannot hide it. To point the same load at another gateway, use
`--protocol centrifugo` or `--protocol pusher`.

## Clients

**JavaScript and TypeScript** ([clients/js](clients/js)), for browsers and
Node.js 22 or later, with no dependencies. It reconnects with exponential
backoff and subscribes again, asks for a fresh token on every connection, and
tells you when messages were missed so you can refetch state. It is not
published to npm yet; build it from this repository.

```ts
import { Tickcast } from "@tickcast/client";

const realtime = new Tickcast({
  url: "wss://rt.example.com/v1/ws",
  // Called before every connection. Return a token from your backend.
  token: async () => (await fetch("/api/realtime-token")).text(),
});

realtime.subscribe("scores", (message) => console.log(message.data));
```

**Pusher's libraries.** Start the server with `--pusher-app-id`,
`--pusher-app-key` and `--pusher-app-secret`, and `pusher-js`, Laravel Echo
and Pusher's server libraries connect to it as they do to Pusher. Public,
private, presence and cache channels, client events, webhooks and the events
API are covered, on one server or a cluster. [docs/pusher.md](docs/pusher.md) has the
details, including what to set before exposing it, since Pusher clients
connect without a token. CI runs Pusher's own libraries against the server.

```js
const pusher = new Pusher("my-key", {
  cluster: "unused",
  wsHost: "rt.example.com",
  forceTLS: true,
  enabledTransports: ["ws", "wss"],
});
```

**Any other language.** Every frame is one JSON object in a WebSocket text
frame, so any WebSocket library can speak the protocol.
[docs/protocol.md](docs/protocol.md) is the specification. Client SDKs for
Swift and Kotlin are on the [roadmap](#roadmap).

## Configuration

<!-- The website's Configuration page includes this region. -->
<!-- #region configuration -->
Every flag has an environment variable. `tickcast --help` is the full reference.

| Flag | Environment | Default | Meaning |
|---|---|---|---|
| `--listen` | `TICKCAST_LISTEN` | `0.0.0.0:8080` | Listen address |
| `--jwt-secret` | `TICKCAST_JWT_SECRET` | none | HS256 secret for connection tokens |
| `--api-key` | `TICKCAST_API_KEY` | none | Key for the publish API |
| `--dev` | `TICKCAST_DEV` | off | Allow starting without the two secrets |
| `--redis-url` | `TICKCAST_REDIS_URL` | none | Enable Redis ingest |
| `--redis-prefix` | `TICKCAST_REDIS_PREFIX` | `tickcast:` | Redis channel prefix to forward |
| `--cluster-redis-url` | `TICKCAST_CLUSTER_REDIS_URL` | none | Share channels with every server given the same Redis and prefix |
| `--cluster-prefix` | `TICKCAST_CLUSTER_PREFIX` | `tickcast:cluster:` | Prefix of the cluster's Redis keys |
| `--cluster-client-event-backlog` | `TICKCAST_CLUSTER_CLIENT_EVENT_BACKLOG` | `10000` | Pusher client events a server holds for the cluster's Redis at once; more are dropped |
| `--pusher-app-id` | `TICKCAST_PUSHER_APP_ID` | none | With the next two, turns on Pusher compatibility |
| `--pusher-app-key` | `TICKCAST_PUSHER_APP_KEY` | none | Key Pusher clients connect with |
| `--pusher-app-secret` | `TICKCAST_PUSHER_APP_SECRET` | none | Secret that signs Pusher API requests and private channels |
| `--pusher-max-connections` | `TICKCAST_PUSHER_MAX_CONNECTIONS` | `0` | Pusher clients connected at once; `0` is no limit of their own |
| `--pusher-max-channels` | `TICKCAST_PUSHER_MAX_CHANNELS` | `500000` | A Pusher subscription creates no new channel once the server holds this many |
| `--pusher-max-presence-members` | `TICKCAST_PUSHER_MAX_PRESENCE_MEMBERS` | `100` | Users on one presence channel |
| `--pusher-presence-join-rate` | `TICKCAST_PUSHER_PRESENCE_JOIN_RATE` | `10` | Presence channels one connection may join per second; `0` is no limit |
| `--pusher-client-events` | `TICKCAST_PUSHER_CLIENT_EVENTS` | off | Let Pusher clients send `client-` events to each other on private and presence channels |
| `--pusher-client-event-rate` | `TICKCAST_PUSHER_CLIENT_EVENT_RATE` | `10` | Client events one connection may send per second; `0` is no limit |
| `--pusher-webhook-url` | `TICKCAST_PUSHER_WEBHOOK_URL` | none | Where to send Pusher webhooks, signed as Pusher signs them |
| `--pusher-webhook-events` | `TICKCAST_PUSHER_WEBHOOK_EVENTS` | all | Webhook events to send, comma-separated; in a cluster, all but `channel_occupied` and `channel_vacated` |
| `--pusher-webhook-batch` | `TICKCAST_PUSHER_WEBHOOK_BATCH` | off | Send up to 100 webhook events per request |
| `--pusher-webhook-backlog` | `TICKCAST_PUSHER_WEBHOOK_BACKLOG` | `10000` | Webhook events that may wait to be sent; further ones are dropped |
| `--pusher-webhook-delay-ms` | `TICKCAST_PUSHER_WEBHOOK_DELAY_MS` | `3000` | Wait before `channel_vacated` and `member_removed`; a return within it cancels both |
| `--channel-buffer` | `TICKCAST_CHANNEL_BUFFER` | `256` | Messages a channel keeps for subscribers that have not read them yet |
| `--channel-buffer-secs` | `TICKCAST_CHANNEL_BUFFER_SECS` | `10` | Longest a channel keeps a message for subscribers that have not read it |
| `--buffer-idle-channels` | `TICKCAST_BUFFER_IDLE_CHANNELS` | off | Keep the buffer of channels nobody is subscribed to, so a channel's only subscriber can recover after a reconnect; costs memory per channel |
| `--slow-consumer` | `TICKCAST_SLOW_CONSUMER` | `drop` | For a subscriber that falls behind: `drop` the messages the channel no longer keeps, `disconnect` it, or `conflate` to the newest message |
| `--write-timeout-secs` | `TICKCAST_WRITE_TIMEOUT_SECS` | `10` | Close a client that takes none of the data waiting for it in this time |
| `--no-retain` | `TICKCAST_NO_RETAIN` | off | Do not keep the last message per channel |
| `--retain-ttl-secs` | `TICKCAST_RETAIN_TTL_SECS` | `86400` | Hand a channel's last message to new subscribers for this long after it was published; `0` is forever |
| `--max-connections` | `TICKCAST_MAX_CONNECTIONS` | `0` | Open TCP connections, WebSocket and HTTP together; `0` is no limit |
| `--http-header-timeout-secs` | `TICKCAST_HTTP_HEADER_TIMEOUT_SECS` | `30` | Close an HTTP connection that sends no complete request header in this time, including an idle kept-alive one |
| `--max-subscriptions` | `TICKCAST_MAX_SUBSCRIPTIONS` | `100` | Per connection |
| `--max-channels` | `TICKCAST_MAX_CHANNELS` | `1000000` | Channels held in memory |
| `--max-payload-bytes` | `TICKCAST_MAX_PAYLOAD_BYTES` | `65536` | Largest published payload |
| `--ping-interval-secs` | `TICKCAST_PING_INTERVAL_SECS` | `25` | Keepalive period |

<!-- #endregion configuration -->

## Layout

```
crates/
  tickcast-core      Pub/sub hub. No I/O, no JSON; generic over the frame type.
  tickcast-protocol  Wire protocol types, shared by server and clients.
  tickcast-server    The `tickcast` binary: WebSocket, HTTP API, auth, Redis ingest.
  tickcast-bench     The `tickcast-bench` load generator.
clients/js         JavaScript and TypeScript client.
compat/pusher      Pusher's own libraries run against the server.
docs/protocol.md   Protocol specification.
docs/pusher.md     Pusher compatibility: what is covered and how to use it.
docs/migrate-from-pusher.md
                   Moving a running application from Pusher.
docs/benchmarks.md Comparison with other gateways, and how to reproduce it.
docs/deploy.md     Running it in containers and on Kubernetes.
bench/compare.sh   Script that runs the comparison.
deploy/helm        Helm chart.
deploy/smoke.mjs   End-to-end check of a running server.
```

## Roadmap

- Longer history: recovery beyond the channel buffer and across restarts.
- Delta compression for JSON payloads.
- Clustering on sharded Redis Cluster, and Redis pub/sub publishing in a cluster.
- Client SDKs for Swift and Kotlin.
- Pusher encrypted channels, and channel occupancy webhooks in a cluster.
- Benchmarks on dedicated hardware with the load generator on its own machine.

## Support

Running Tickcast for a live product, moving off Pusher, or weighing it
against a hosted service? Email
[ivankupach@gmail.com](mailto:ivankupach@gmail.com?subject=Tickcast) with
what you run and how many connections you expect. We help with migrations,
production setups and support. Bugs and feature requests go to
[GitHub issues](https://github.com/Tickcast/tickcast/issues).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Report security issues privately, as
described in [SECURITY.md](SECURITY.md).

## License

[Apache-2.0](LICENSE)
