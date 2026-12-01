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

### One replica, or Redis

Tickcast keeps its channels in the memory of its process, so each replica is
a separate server. A message published to the HTTP API reaches the clients of
the one replica that received it. You can run more than one replica only if
every message is published through Redis, which every replica reads:

```yaml
replicaCount: 3
redis:
  enabled: true
auth:
  existingSecret: tickcast-secrets   # with redis-url
```

In that setup, recovery after a reconnect works only if the client reconnects
to the same replica, because each replica numbers its channels separately. A
client that lands on another replica is told it could not recover and gets the
latest value. Clustering, where replicas share channels, is on the roadmap.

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
  and exits; clients reconnect, to another pod if there is one.
- **Secrets.** Keep the JWT secret and API key in a Secret you manage, and
  rotate them by updating it and restarting the pods.
- **Pusher compatibility.** Pusher clients connect without a token; read
  "Before you expose it" in `docs/pusher.md` first.
