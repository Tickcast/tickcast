# Tickcast Helm chart

Runs [Tickcast](https://github.com/Tickcast/tickcast) on Kubernetes. The
deployment guide, [docs/deploy.md](../../../docs/deploy.md), explains the
choices below; read its section on replicas before setting `replicaCount`.

```sh
kubectl create secret generic tickcast-secrets -n realtime \
  --from-literal=jwt-secret="$JWT_SECRET" --from-literal=api-key="$API_KEY"
helm install realtime deploy/helm/tickcast -n realtime \
  --set auth.existingSecret=tickcast-secrets
```

## Values

| Value | Default | Meaning |
|---|---|---|
| `replicaCount` | `1` | More than 1 needs `cluster.enabled` |
| `image.repository` | `ghcr.io/tickcast/tickcast` | |
| `image.tag` | the chart's `appVersion` | |
| `auth.dev` | `false` | No token, open publish API. Development only |
| `auth.jwtSecret`, `auth.apiKey` | none | Put into a Secret the chart creates |
| `auth.existingSecret` | none | Your Secret, with `jwt-secret`, `api-key`, and `redis-url`, `cluster-redis-url`, `pusher-app-secret` when used |
| `cluster.enabled` | `false` | Replicas share their channels through Redis |
| `cluster.redisUrl` | none | Or `cluster-redis-url` in the Secret |
| `cluster.prefix` | `tickcast:cluster:` | Prefix of the cluster's Redis keys |
| `redis.enabled` | `false` | Read messages from Redis pub/sub; not with `cluster.enabled` |
| `redis.url` | none | Or `redis-url` in the Secret |
| `redis.prefix` | `tickcast:` | Redis channel prefix |
| `pusher.enabled` | `false` | Speak the Pusher protocol; see `docs/pusher.md` first |
| `pusher.appId`, `pusher.appKey` | none | The Pusher application |
| `pusher.appSecret` | none | Or `pusher-app-secret` in the Secret |
| `pusher.maxConnections` | `0` | Pusher clients at once; `0` is no limit of their own |
| `pusher.maxChannels` | `500000` | Pusher subscriptions create no channel past this |
| `pusher.maxPresenceMembers` | `100` | Users on one presence channel |
| `pusher.presenceJoinRate` | `10` | Presence channels one connection may join per second; `0` is no limit |
| `pusher.clientEvents` | `false` | Let clients send `client-` events to each other |
| `pusher.clientEventRate` | `10` | Client events per connection per second; `0` is no limit |
| `pusher.webhook.enabled` | `false` | Send Pusher webhooks |
| `pusher.webhook.url` | none | Where to send them; or `pusher-webhook-url` in the Secret |
| `pusher.webhook.events` | `[]` | Webhook events to send; empty is every kind the server can send |
| `pusher.webhook.batch` | `false` | Up to 100 events per request |
| `env` | `{}` | Any other setting, by its `TICKCAST_*` environment variable |
| `resources` | `{}` | |
| `terminationGracePeriodSeconds` | `30` | |
| `service.type`, `service.port` | `ClusterIP`, `8080` | |
| `ingress.enabled` | `false` | Routes `/v1/ws`, and `/app` with Pusher, only |
| `ingress.className`, `ingress.hosts`, `ingress.tls`, `ingress.annotations` | | |
| `metrics.serviceMonitor.enabled` | `false` | Needs the Prometheus Operator |
| `podDisruptionBudget.enabled` | `false` | |
| `podAnnotations`, `podLabels`, `nodeSelector`, `tolerations`, `affinity`, `topologySpreadConstraints`, `imagePullSecrets` | | Passed to the pod |

The files in `ci/` are the values CI installs and validates the chart with.
