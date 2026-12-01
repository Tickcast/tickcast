# Migrate from Pusher

Tickcast speaks the Pusher Channels protocol and accepts Pusher's HTTP API, so
an application built on Pusher moves to it without code changes. You change
the host that your backend and your clients connect to; channels, events,
private channel authorization and presence stay as they are.

This guide moves a running application with no downtime and no lost events.
It works for any stack; Laravel gets exact settings because it is the most
common one.

The steps: check what you use, run Tickcast, point your backend at it, point
your clients at it, switch over, and check it works.

## 1. Check what you use

Most applications use only what Tickcast covers: public, private, presence
and cache channels, client events, and the events API. Look for the
following before you start. They do not work on Tickcast yet.

| If your application uses | Where to look |
|---|---|
| Encrypted channels (`private-encrypted-`) | Channel names in your code |
| Channel occupied or vacated webhooks, with several Tickcast servers in a cluster | Pusher dashboard, App settings, Webhooks. Member, client event and cache miss webhooks do work |
| User sign-in (`pusher.signin()`) or watchlists | Client code; `userAuthentication` options |
| Channel information: `GET /apps/{id}/channels` or `/channels/{name}` (`getChannelInfo`, `get_channels_info` and the like) | Backend code. The users of a presence channel do work |
| HTTP fallback transports (`xhr_streaming`, `xhr_polling`, `sockjs`) | Clients behind proxies that block WebSockets. Tickcast speaks WebSocket only |
| Several Pusher apps on one server | Run one Tickcast per app |

Some limits differ from Pusher's, mostly in your favour. Event data may be
64 KB instead of 10 KB, and cache channels keep their last event for 24
hours instead of 30 minutes. Presence channels take 100 members, as on
Pusher. The full list is in
[How it differs from Pusher](pusher.md#how-it-differs-from-pusher).

## 2. Run Tickcast

**Use your Pusher app's id, key and secret.** Clients and backend then need
only a new host, and your auth endpoint signs subscriptions that both Pusher
and Tickcast accept, which the zero-downtime switch in step 5 relies on.

Tickcast's own endpoint also needs a JWT secret and an API key, even if you
use only the Pusher side. The server refuses to start without them, so
generate two random values.

With Docker Compose:

```yaml
services:
  tickcast:
    image: ghcr.io/tickcast/tickcast:0.3
    ports:
      - "8080:8080"
    ulimits:
      nofile: { soft: 1048576, hard: 1048576 }
    environment:
      TICKCAST_JWT_SECRET: ${TICKCAST_JWT_SECRET}   # openssl rand -hex 32
      TICKCAST_API_KEY: ${TICKCAST_API_KEY}         # openssl rand -hex 32
      TICKCAST_PUSHER_APP_ID: ${PUSHER_APP_ID}
      TICKCAST_PUSHER_APP_KEY: ${PUSHER_APP_KEY}
      TICKCAST_PUSHER_APP_SECRET: ${PUSHER_APP_SECRET}
      # Pusher clients connect without a token: cap them.
      TICKCAST_PUSHER_MAX_CONNECTIONS: "50000"
      TICKCAST_MAX_CONNECTIONS: "60000"
      # Only if you use client events (channel.trigger("client-...")):
      # TICKCAST_PUSHER_CLIENT_EVENTS: "true"
```

On Kubernetes, use the Helm chart with the same values:

```sh
helm install realtime deploy/helm/tickcast -n realtime --create-namespace \
  --set auth.existingSecret=tickcast-secrets \
  --set pusher.enabled=true \
  --set pusher.appId="$PUSHER_APP_ID" \
  --set pusher.appKey="$PUSHER_APP_KEY" \
  --set pusher.maxConnections=50000
```

There, `tickcast-secrets` holds `jwt-secret`, `api-key` and
`pusher-app-secret`. For more than one replica, which you want in
production, add `cluster.enabled` and a Redis 7 URL; see
[Deploying](deploy.md#several-replicas-a-cluster).

**Put TLS in front.** Tickcast speaks plain HTTP. Browsers connect to
`wss://rt.example.com/app/{key}` through nginx, Caddy, a cloud load balancer
or an ingress, which must pass WebSocket upgrades. Tickcast pings every 25
seconds, so the usual 60-second proxy idle timeout is enough.

Before you expose it, read
[Before you expose it](pusher.md#before-you-expose-it): what anonymous
clients can do and which limits to set.

## 3. Point your backend at it

Your backend sends events to `POST /apps/{id}/events` on Tickcast instead
of `api-{cluster}.pusher.com`. Keep that traffic on your private network
when you can. The Helm chart's ingress exposes only `/app` for clients; the
HTTP API stays on the Service, at
`http://realtime-tickcast.realtime.svc:8080` for the install above. Over a
public network, use HTTPS: a captured signed request can be replayed for ten
minutes.

### Laravel

Laravel's `pusher` connection already reads a host, port and scheme. In
`.env`:

```ini
BROADCAST_CONNECTION=pusher

PUSHER_APP_ID="your-pusher-app-id"
PUSHER_APP_KEY="your-pusher-key"
PUSHER_APP_SECRET="your-pusher-secret"
PUSHER_HOST=tickcast        # how the backend reaches Tickcast
PUSHER_PORT=8080
PUSHER_SCHEME=http
PUSHER_APP_CLUSTER=mt1      # ignored once a host is set
```

`config/broadcasting.php` needs no change if it has the stock `pusher`
connection, which builds `host`, `port`, `scheme` and `useTLS` from those
variables.

Laravel's `.env` usually passes the same values to the browser
(`VITE_PUSHER_HOST="${PUSHER_HOST}"`). The browser needs the public host
instead, so set the `VITE_` variables on their own; see
[step 4](#laravel-echo).

### Other server libraries

Every Pusher server library takes a host; with a host set, `cluster` is
ignored.

```js
// Node.js: pusher
const pusher = new Pusher({
  appId: process.env.PUSHER_APP_ID,
  key: process.env.PUSHER_APP_KEY,
  secret: process.env.PUSHER_APP_SECRET,
  host: "tickcast",
  port: "8080",
  useTLS: false,
});
```

```php
// PHP: pusher/pusher-php-server
$pusher = new Pusher\Pusher($key, $secret, $appId, [
    'host' => 'tickcast',
    'port' => 8080,
    'scheme' => 'http',
    'useTLS' => false,
]);
```

```python
# Python: pusher
pusher_client = pusher.Pusher(app_id=app_id, key=key, secret=secret,
                              host="tickcast", port=8080, ssl=False)
```

```ruby
# Ruby: pusher
pusher = Pusher::Client.new(app_id: app_id, key: key, secret: secret,
                            host: "tickcast", port: 8080, use_tls: false)
```

Over HTTPS, drop the port and set TLS on (`useTLS: true`, `'scheme' =>
'https'`, `ssl=True`, `use_tls: true`).

If your Pusher app sends webhooks, give Tickcast the same endpoint with
`--pusher-webhook-url` (Helm: `pusher.webhook.enabled` and
`pusher.webhook.url`). The requests are signed
with the same secret and look like Pusher's, so the endpoint's code stays as
it is; see [Webhooks](pusher.md#webhooks).

Your channel authorization endpoint (`/broadcasting/auth` in Laravel,
`/pusher/auth` elsewhere) needs no change: with the same key and secret its
signatures are valid on Tickcast.

## 4. Point your clients at it

Clients connect to the public host. The authorization endpoint, channels and
event bindings stay as they are.

### pusher-js

```js
const pusher = new Pusher("your-pusher-key", {
  cluster: "mt1", // pusher-js requires one; wsHost overrides it
  wsHost: "rt.example.com",
  wsPort: 80,
  wssPort: 443,
  forceTLS: true,
  enabledTransports: ["ws", "wss"],
});
```

`enabledTransports` stops `pusher-js` from trying HTTP fallbacks, which
Tickcast does not serve. With `forceTLS: true`, `ws` in that list still
connects over `wss`.

### Laravel Echo

```ini
VITE_PUSHER_APP_KEY="${PUSHER_APP_KEY}"
VITE_PUSHER_HOST=rt.example.com
VITE_PUSHER_PORT=443
VITE_PUSHER_SCHEME=https
VITE_PUSHER_APP_CLUSTER="${PUSHER_APP_CLUSTER}"
```

```js
import Echo from "laravel-echo";
import Pusher from "pusher-js";
window.Pusher = Pusher;

window.Echo = new Echo({
  broadcaster: "pusher",
  key: import.meta.env.VITE_PUSHER_APP_KEY,
  cluster: import.meta.env.VITE_PUSHER_APP_CLUSTER,
  wsHost: import.meta.env.VITE_PUSHER_HOST,
  wsPort: import.meta.env.VITE_PUSHER_PORT,
  wssPort: import.meta.env.VITE_PUSHER_PORT,
  forceTLS: import.meta.env.VITE_PUSHER_SCHEME === "https",
  enabledTransports: ["ws", "wss"],
});
```

With `@laravel/echo-react`, `@laravel/echo-vue` or `@laravel/echo-svelte`,
pass the same options to `configureEcho({ broadcaster: "pusher", ... })`.
Rebuild the front end (`npm run build`) after changing `VITE_` variables:
Vite writes them into the bundle.

### iOS and Android

```swift
// pusher-websocket-swift
let options = PusherClientOptions(
    authMethod: .endpoint(authEndpoint: "https://app.example.com/broadcasting/auth"),
    host: .host("rt.example.com"),
    port: 443,
    useTLS: true
)
let pusher = Pusher(key: "your-pusher-key", options: options)
```

```kotlin
// pusher-websocket-java
val options = PusherOptions()
    .setHost("rt.example.com")
    .setWssPort(443)
    .setUseTLS(true)
    .setChannelAuthorizer(HttpChannelAuthorizer("https://app.example.com/broadcasting/auth"))
val pusher = Pusher("your-pusher-key", options)
```

Do not call `setCluster` after `setHost`: it sets the host back to Pusher's.

Mobile apps update slowly. Ship the new host behind remote configuration if
you can, and plan for old versions that still connect to Pusher; step 5
handles that.

## 5. Switch over

Clients move as they reload or update, not all at once. Until the last one
has moved, events must reach both places. So switch in this order:

1. **Publish to both.** Your backend sends every event to Pusher and to
   Tickcast.
2. **Move the clients.** Deploy the new client settings. New page loads and
   app versions connect to Tickcast; open tabs and old app versions stay on
   Pusher and keep getting events.
3. **Stop publishing to Pusher** when its dashboard shows almost no
   connections. Keep the Pusher app for a few days in case you need to roll
   back, then cancel it.

### Publishing to both in Laravel

Add a second connection next to `pusher` in `config/broadcasting.php`:

```php
'tickcast' => [
    'driver' => 'pusher',
    'key' => env('PUSHER_APP_KEY'),
    'secret' => env('PUSHER_APP_SECRET'),
    'app_id' => env('PUSHER_APP_ID'),
    'options' => [
        'host' => env('TICKCAST_HOST', 'tickcast'),
        'port' => env('TICKCAST_PORT', 8080),
        'scheme' => env('TICKCAST_SCHEME', 'http'),
        'useTLS' => env('TICKCAST_SCHEME', 'http') === 'https',
    ],
],
```

Keep `BROADCAST_CONNECTION=pusher` and keep `PUSHER_HOST` empty during this
step, so the default connection still goes to Pusher. Then broadcast each
event through both connections. An event that uses the
`InteractsWithBroadcasting` trait takes a list:

```php
use Illuminate\Broadcasting\InteractsWithBroadcasting;

class OrderShipped implements ShouldBroadcast
{
    use InteractsWithBroadcasting;

    public function __construct(public Order $order)
    {
        $this->broadcastVia(['pusher', 'tickcast']);
    }
}
```

When the clients have moved, set `BROADCAST_CONNECTION=tickcast` and remove
the `broadcastVia` calls. Authorization keeps working through the switch:
both connections have the same key and secret.

### Publishing to both elsewhere

Make two clients, one per host, and trigger on both. Send to Tickcast
first if you can, since that is where your clients are going:

```js
await Promise.all([
  tickcast.trigger(channel, event, data, params),
  pusher.trigger(channel, event, data, params),
]);
```

### While both are live

- **Presence lists are split.** A user on Pusher does not appear in the
  member list of a user on Tickcast, and the reverse. If presence matters
  to your product, keep this window short.
- **Client events stay on their side.** A `client-` event reaches only the
  subscribers connected to the same service as its sender.
- **`socket_id` exclusion still works.** Laravel's `toOthers()` sends the
  sender's socket id to both services. The one the sender is on leaves it
  out, and the other matches nobody.

**Rolling back** is the same switch in reverse: point the clients and the
default connection back at Pusher. Nothing is stored on Tickcast that
Pusher needs.

If you can accept a moment of missed events, as with a small internal tool,
skip publishing to both: change backend and clients in one deploy, and
clients that were already open get events again once they reload.

## 6. Check it works

- **In the browser**, the developer tools' Network tab shows a WebSocket to
  `wss://rt.example.com/app/your-pusher-key?protocol=7...` with
  `pusher:connection_established` as its first message.
- **Send a test event** from the backend, for example from `php artisan
  tinker`:

  ```php
  broadcast(new App\Events\OrderShipped(App\Models\Order::first()));
  ```

- **Watch the metrics** at `http://tickcast:8080/metrics` (Prometheus
  format). `tickcast_connections` is the open connections,
  `tickcast_messages_published_total` the events your backend sent, and
  `tickcast_messages_delivered_total` the frames sent to clients. A
  publish count that grows while deliveries do not means the clients are
  not on Tickcast yet, or are subscribed to other channels.
- **The users of a presence channel**: `GET
  /apps/{id}/channels/presence-room.1/users`, signed like any API request;
  Pusher's server libraries have a call for it.

If something behaves differently from Pusher, please
[open an issue](https://github.com/Tickcast/tickcast/issues) with the
client library and version.
