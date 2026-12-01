# Deploying Tickcast

Tickcast is one binary with no required dependencies. This page covers
running it as a container and on Kubernetes with the Helm chart, and what to
get right in production.

## Container image

Every release publishes an image for `linux/amd64` and `linux/arm64`:

```sh
VERSION=0.3.0   # a release from https://github.com/Tickcast/tickcast/releases
docker pull ghcr.io/tickcast/tickcast:$VERSION
```

A release `1.2.3` is tagged `1.2.3`, `1.2` (which moves to the newest patch
release) and `latest`. Pre-releases get only their own version. Pin a version
in production. Images exist from the first release after 0.2.0; until then,
build one from source:

```sh
docker build -t tickcast .
```

The image is distroless: no shell, no package manager, the binary and its C
library. It runs as user 65532 and writes nothing to disk, so it works with a
read-only root filesystem. The entrypoint is `tickcast`, so arguments go
straight to it:

```sh
docker run --rm ghcr.io/tickcast/tickcast:$VERSION --help

docker run -d --name tickcast -p 8080:8080 \
  --ulimit nofile=1048576:1048576 \
  -e TICKCAST_JWT_SECRET="$JWT_SECRET" \
  -e TICKCAST_API_KEY="$API_KEY" \
  ghcr.io/tickcast/tickcast:$VERSION
```

Every flag has an environment variable (`TICKCAST_...`); the README has the
full table. Without a JWT secret and an API key the server refuses to start;
`--dev` runs it without them, for development only.

`deploy/smoke.mjs` checks a running server end to end: it connects,
subscribes, publishes and waits for the message.

```sh
TICKCAST_JWT_SECRET="$JWT_SECRET" TICKCAST_API_KEY="$API_KEY" \
  node deploy/smoke.mjs http://127.0.0.1:8080
```

## Kubernetes with Helm

The chart is in `deploy/helm/tickcast`.

```sh
helm install realtime deploy/helm/tickcast -n realtime --create-namespace \
  --set auth.existingSecret=tickcast-secrets
```

`tickcast-secrets` is a Secret you create, with the keys `jwt-secret` and
`api-key`, and `redis-url` and `pusher-app-secret` if you use those. For a
quick start you can pass `auth.jwtSecret` and `auth.apiKey` as values instead,
and the chart creates the Secret; rotating them restarts the pod.

The chart runs Tickcast under the `restricted` Pod Security Standard: non-root,
read-only root filesystem, no capabilities, no service account token. It
refuses settings that cannot work, such as more than one replica without
Redis, or secrets that are missing outside development mode.

Settings without a value of their own in the chart go in `env`, by
environment variable:

```yaml
env:
  TICKCAST_MAX_CONNECTIONS: "200000"
  TICKCAST_SLOW_CONSUMER: conflate
```

[`deploy/helm/tickcast/README.md`](../deploy/helm/tickcast/README.md) lists the
chart's values.

### Several replicas: a cluster

With `cluster.enabled` the replicas share their channels through Redis:

```yaml
replicaCount: 2
cluster:
  enabled: true
auth:
  existingSecret: tickcast-secrets   # with cluster-redis-url
```

- **Publish to any replica.** A message accepted by one replica is delivered
  by all of them, to every client, with the same sequence number and epoch.
- **Clients can move.** When a replica goes away, its clients reconnect to
  another and recover what they missed, as they would on one server.
- **Last values survive restarts.** A replica that starts loads every
  channel's last value from Redis before it takes connections, so a client
  never finds a channel empty that is not. Kubernetes waits for that through
  the chart's startup probe.

How it works: a replica that accepts a message has a script in Redis give
it the channel's next sequence number, keep it as the channel's last value and
broadcast it to every replica, in one atomic step. Every replica, the one that
accepted it included, delivers it from that broadcast. See
`crates/tickcast-server/src/cluster/` for the details. Pusher presence
channels keep their members in Redis too; [docs/pusher.md](pusher.md#in-a-cluster)
says how replicas that stop are cleaned up after.

What it costs and needs:

- **Redis is in the publish path.** A publish takes one Redis round trip
  more, and is refused with HTTP 503 while Redis cannot be reached. Clients
  stay connected meanwhile, and the replicas reconnect by themselves when
  Redis is back.
- **Redis 7 or later.** The cluster's scripts read Redis's clock.
- **Use a Redis that keeps its data**, with persistence or a managed service.
  If Redis loses data anyway, or comes back from an older copy, the cluster
  protects the numbering:
  - Every replica raises Redis's numbering to what it has delivered when it
    reconnects, and a replica that publishes never numbers below what it
    holds, so numbers are not used twice.
  - A message that still arrives with a number a replica has already
    delivered is not delivered under it; the next number is skipped instead,
    so clients see a gap and refetch. `tickcast_cluster_stale_messages_total`
    counts these.
  - A channel that no replica holds a numbering for starts a new epoch.
    Tickcast clients still on it are asked to reconnect (WebSocket close
    code 1012) and told they may have missed messages; Pusher clients, who
    never see numbers, just carry on.
- **Each replica checks it can hear the cluster.** Replicas publish a
  heartbeat every 2 seconds, and a replica that hears nothing for 6 seconds
  takes its connection for dead and follows the cluster again, reloading
  every channel. Meanwhile `/readyz` answers 503 (the chart's readiness
  probe uses it) and `tickcast_cluster_following` is 0; `/healthz` stays
  up.
- **Recovery on another replica needs that replica to have kept the
  channel's recent messages.** A replica keeps them while some client of its
  own is on the channel. For channels a single client follows, run with
  `TICKCAST_BUFFER_IDLE_CHANNELS: "true"` in `env`, at the cost of memory for
  every channel.
- **Every replica handles every message,** so adding replicas adds room for
  connections, not for publishing.
- **Publish through the HTTP API** (or Pusher's). Messages a backend puts on
  Redis pub/sub itself (`redis.enabled`) cannot be numbered for the whole
  cluster, so the two cannot be combined.
- **One Redis, not Redis Cluster.** A Sentinel-managed or managed Redis with
  a single primary works; sharded Redis Cluster is not supported yet. The
  Redis user needs to run scripts, publish and subscribe on the bus, and
  read and write the keys under `cluster.prefix`, which it scans when a
  replica starts. A replica refuses to start if Redis says no, rather than
  waiting forever.

The older way to run several replicas, `redis.enabled` with every message
published through Redis, still works. There each replica numbers channels on
its own, so a client that moves to another replica cannot recover.

### Ingress

With `ingress.enabled`, the ingress routes only the client endpoints:
`/v1/ws`, and `/app` when Pusher compatibility is on. The publish API, the
Pusher HTTP API and `/metrics` stay inside the cluster, on the Service, which
is where backends and Prometheus should reach them.

The server pings every connection every 25 seconds, so a proxy with the usual
60 second idle timeout keeps WebSockets open. If your proxy's timeout is
shorter, raise it, or lower `TICKCAST_PING_INTERVAL_SECS`. Terminate TLS at
the ingress; Tickcast itself speaks plain HTTP.

### Metrics

`/metrics` is in Prometheus format. With the Prometheus Operator, set
`metrics.serviceMonitor.enabled`.

## Production checklist

- **Open files.** Every connection is a file descriptor. Docker's default
  limit is often 1,024; raise it (`--ulimit nofile=1048576:1048576`).
  Kubernetes nodes running containerd usually allow 1,048,576 already; check
  with `cat /proc/1/limits` in a node's shell if connections stop at a round
  number.
- **Connection limit.** Set `TICKCAST_MAX_CONNECTIONS` to what the machine
  can hold, below the open-files limit. Memory is about 3 KB per idle
  connection in Tickcast plus what the kernel keeps for each socket; see
  `docs/benchmarks.md`.
- **Memory limit.** Size it for connections plus messages: every channel keeps
  up to `--channel-buffer` messages for subscribers that are behind.
- **Shutdown.** On SIGTERM the server closes every connection with code 1001
  and exits; clients reconnect, to another pod if there is one. In a
  cluster they recover what they missed there.
- **Secrets.** Keep the JWT secret and API key in a Secret you manage, and
  rotate them by updating it and restarting the pods.
- **Pusher compatibility.** Pusher clients connect without a token; read
  "Before you expose it" in `docs/pusher.md` first.
