# Getting started

Tickcast is one binary. Your backend publishes a message to a channel once,
over HTTP or Redis, and Tickcast delivers it to every client subscribed to
that channel over WebSocket.

## Run it

From a checkout of the [repository](https://github.com/Tickcast/tickcast),
with a Rust toolchain:

```sh
cargo build --release

# Development mode: no authentication. Never use --dev in production.
./target/release/tickcast --dev
```

Or in a container:

```sh
docker build -t tickcast .
docker run --rm -p 8080:8080 tickcast --dev
```

On Kubernetes, use the Helm chart; [Deploying](./deploy.md) covers the image,
the chart and running several servers as a cluster.

## Subscribe and publish

Subscribe with any WebSocket client. This uses
[websocat](https://github.com/vi/websocat):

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

A client that subscribes later gets the channel's last message straight
away, so a price board does not start empty.

In a browser or Node.js, use the [JavaScript client](./clients/js.md), which
reconnects, resubscribes and recovers missed messages for you. Applications
written for Pusher can keep their libraries: see
[Pusher compatibility](./pusher.md).

## Production

Outside development mode the server needs two secrets:

```sh
tickcast --jwt-secret "$JWT_SECRET" --api-key "$API_KEY"
```

- **Clients** connect with `wss://host/v1/ws?token=<JWT>`, or an
  `Authorization: Bearer` header. Tokens are HS256, must carry `exp`, and may
  carry `channels`, a list of allowed channel names or prefixes such as
  `"match:*"`. Without `channels`, the token grants every channel. A
  connection is closed when its token expires.
- **Publishers** send `Authorization: Bearer <API key>`.
- **TLS** is terminated in front of Tickcast: nginx, Caddy, a cloud load
  balancer or a Kubernetes ingress.
- **Health:** `/healthz` says the process is up; `/readyz` says it is
  delivering, which in a cluster means it follows the cluster's bus. Point
  load balancers at `/readyz`.
- **Metrics** for Prometheus are at `/metrics`, without authentication; keep
  it on a private network.
- **Limits:** set `--max-connections` to what the machine can hold, and the
  process's open-file limit above it.

[Deploying](./deploy.md#production-checklist) has the full checklist, and
[Configuration](./configuration.md) lists every setting.

## Publish through Redis

If your backend already publishes to Redis, Tickcast can take messages from
there instead of the HTTP API:

```sh
tickcast --jwt-secret ... --api-key ... --redis-url redis://127.0.0.1:6379
redis-cli PUBLISH tickcast:match:123 '{"home":1.85}'
```

Tickcast pattern-subscribes to `tickcast:*` (change it with
`--redis-prefix`) and strips the prefix to get the channel name. This cannot
be combined with a cluster; in a cluster, publish through any server's API.

## When a client falls behind

Each channel keeps its recent messages, up to 256 for up to 10 seconds by
default, and every subscriber reads them at its own pace. A subscriber that
falls further behind than that meets the policy set with `--slow-consumer`:

- `drop` (the default): it loses the messages the channel no longer holds,
  sees the gap in their sequence numbers, and carries on from the oldest
  message still held.
- `disconnect`: it is closed with code 1008, `slow consumer`.
- `conflate`: whenever more than one message is waiting for it, it gets the
  newest only, which is what a price or a score needs.

A client that stops reading altogether is closed once the server has been
unable to write to it for `--write-timeout-secs`. The
[protocol](./protocol.md#delivery-semantics) describes what a client sees in
each case.
