# Pusher compatibility

Tickcast can speak the Pusher Channels protocol next to its own. An
application written for Pusher, with `pusher-js`, Laravel Echo or one of
Pusher's server libraries, keeps its code and changes the host it points at.

It is checked against Pusher's own libraries, not only against the protocol
description: `compat/pusher` runs `pusher-js` and the official `pusher`
Node.js server library against a real Tickcast in CI.

## Turn it on

Give the server the three values a Pusher application has. All three go
together; without them the Pusher endpoints do not exist.

```sh
tickcast --jwt-secret "$JWT_SECRET" --api-key "$API_KEY" \
  --pusher-app-id my-app --pusher-app-key my-key --pusher-app-secret "$PUSHER_SECRET"
```

| Flag | Environment | Meaning |
|---|---|---|
| `--pusher-app-id` | `TICKCAST_PUSHER_APP_ID` | Application id, used in the HTTP API's path |
| `--pusher-app-key` | `TICKCAST_PUSHER_APP_KEY` | Application key. Clients connect with it; it is public |
| `--pusher-app-secret` | `TICKCAST_PUSHER_APP_SECRET` | Secret that signs API requests and private channel subscriptions |
| `--pusher-max-connections` | `TICKCAST_PUSHER_MAX_CONNECTIONS` | Most Pusher clients connected at once; `0`, the default, is no limit of their own |
| `--pusher-max-channels` | `TICKCAST_PUSHER_MAX_CHANNELS` | A Pusher subscription creates no new channel once the server holds this many (default 500,000) |

One server answers for one application.

## Before you expose it

Turning this on opens a WebSocket endpoint that needs no token, as Pusher's
does. Anyone who knows the application key, which every browser client
carries, can connect.

- **Public and cache channels are readable by anyone.** Put what must be
  restricted on private channels.
- **Set `--pusher-max-connections`**, and `--max-connections` for the whole
  server. Without them the only limit on anonymous connections is the
  process's file descriptors. A client above the limit gets `pusher:error`
  with code 4100 and is closed, which tells `pusher-js` to try again later.
- **Channels are budgeted.** A subscription to a channel that does not exist
  yet creates it, so anonymous clients can create channels. They stop being
  able to at `--pusher-max-channels`, kept below `--max-channels` so that
  Tickcast's own channels always have room.
- **Use TLS between your backend and Tickcast.** A signed API request can be
  sent again by anyone who captured it for ten minutes after it was signed;
  that is how Pusher's signing works. The server does not remember requests
  it has seen.
- **A private subscription lasts as long as its connection.** There is no
  way to take it back short of the client disconnecting.

## Point a client at it

```js
import Pusher from "pusher-js";

const pusher = new Pusher("my-key", {
  cluster: "unused", // pusher-js insists on one; the host below is what counts
  wsHost: "rt.example.com",
  wsPort: 80,
  wssPort: 443,
  forceTLS: true,
  enabledTransports: ["ws", "wss"],
  disableStats: true,
});

pusher.subscribe("scores").bind("goal", (data) => console.log(data));
```

Laravel Echo takes the same options under `broadcaster: "pusher"`.

## Point a server at it

```js
import Pusher from "pusher";

const pusher = new Pusher({
  appId: "my-app",
  key: "my-key",
  secret: process.env.PUSHER_SECRET,
  host: "rt.example.com",
  useTLS: true,
});

await pusher.trigger("scores", "goal", { home: 2, away: 1 });
```

In Laravel, set `PUSHER_HOST`, `PUSHER_PORT` and `PUSHER_SCHEME` next to the
application's id, key and secret.

## What is covered

| Feature | Status |
|---|---|
| Connecting, `pusher:ping` and `pusher:pong` | Yes |
| Public channels | Yes |
| Private channels (`private-`), with the signature check | Yes |
| Cache channels (`cache-`, `private-cache-`) | Yes, see below |
| `POST /apps/{id}/events`, one or many channels | Yes |
| `POST /apps/{id}/batch_events` | Yes, up to 10 events, all or none |
| Request signing (`auth_key`, `auth_timestamp`, `body_md5`, `auth_signature`) | Yes, timestamps within 10 minutes |
| `socket_id`, to keep an event from the connection that caused it | Yes |
| Presence channels (`presence-`) | No. The subscription is refused with `pusher:subscription_error` |
| Client events (`client-...`) | No. Answered with `pusher:error` |
| Encrypted channels (`private-encrypted-`) | No |
| User sign-in (`pusher:signin`), watchlists | No |
| The API's read endpoints (`GET /apps/{id}/channels` and others) | No |
| Webhooks | No |
| More than one application per server | No |

Presence channels and client events are what chat applications most often
need beyond this list; they are planned.

## How it differs from Pusher

- **Cache channels use Tickcast's retention.** A cache channel keeps its
  last event for `--retain-ttl-secs` (24 hours by default), where Pusher
  keeps it for 30 minutes. With `--no-retain` nothing is kept, and every
  subscriber of a cache channel gets `pusher:cache_miss`.
- **Limits are Tickcast's.** Event data may be up to `--max-payload-bytes`
  (64 KB by default; Pusher's default is 10 KB), measured as it travels:
  quoted and escaped inside the event. The whole request, with its channel
  list, may be 1 KB larger than that. A connection may hold
  `--max-subscriptions` subscriptions. An event name has up to 200
  characters, a channel name up to 164, and one event goes to at most 100
  different channels.
- **Event names starting with `pusher:` or `pusher_internal:` are refused,**
  since clients would take them for frames from the server.
- **Socket ids are not sequential.** They are two numbers joined by a dot,
  as on Pusher, but the second cannot be guessed from another client's.
- **Slow clients are handled by `--slow-consumer`,** as for Tickcast's own
  protocol: by default a client that falls far behind misses the oldest
  events; `conflate` gives it only the latest event of each channel.
- **Connection tokens do not apply.** `--jwt-secret` protects Tickcast's
  own endpoint. A Pusher client needs only the application key, as on
  Pusher, and private channels are what restrict access.
- **An unknown application key** gets `pusher:error` with code 4001 and a
  close with the same code, which tells `pusher-js` not to reconnect.

## In a cluster

Pusher channels are shared between servers like Tickcast's own: an event
triggered through any server's API reaches the clients of all of them, and
`socket_id` keeps it from the one connection it names, on whichever server
that connection is. Servers of different Pusher applications can share a
cluster's Redis; each delivers only its own application's events.

One difference: a request that sends an event to several channels, or a
batch, is checked in full before anything is sent, but if the cluster's Redis
goes away halfway through, the answer is 503 and the events already sent stay
sent. Retrying the request can then deliver those twice.

## Pusher and Tickcast channels are separate

A Pusher channel and a Tickcast channel with the same name are two channels.
An event triggered through Pusher's API reaches Pusher clients only, and a
message published through `/v1/publish` or Redis reaches Tickcast clients
only.

## Run the compatibility tests

```sh
cargo build -p tickcast-server
cd compat/pusher
npm install
TICKCAST_BIN=../../target/debug/tickcast npm test
```
