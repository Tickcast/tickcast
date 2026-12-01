# @tickcast/client

Client for the [Tickcast](https://github.com/Tickcast/tickcast) realtime
gateway, for browsers and Node.js 22 or later. No dependencies.

It keeps the connection up for you:

- reconnects with exponential backoff and subscribes again, asking for the
  messages it missed;
- asks for a fresh token on every connection, because the gateway closes a
  connection when its token expires;
- does not deliver twice the last value the gateway replays on subscribe;
- tells you when messages could not be recovered, so you can refetch state.

> **Status: early.** Not published to npm yet; build it from this
> repository. The API may change before 1.0.

## Use

```ts
import { Tickcast } from "@tickcast/client";

const realtime = new Tickcast({
  url: "wss://rt.example.com/v1/ws",
  // Called before every connection. Return a token from your backend.
  token: async () => (await fetch("/api/realtime-token")).text(),
});

const subscription = realtime.subscribe<{ home: number; away: number }>("match:123", {
  onMessage: ({ data, seq }) => render(data),
  // Messages were lost for good: the client was away too long, or too slow.
  onGap: ({ missed }) => refetchOdds(),
  onError: ({ code }) => console.warn("subscription refused:", code),
});

realtime.on("state", (state) => showConnectionBadge(state));

// Later
subscription.unsubscribe();
realtime.close();
```

A plain function works when you only need the messages:

```ts
realtime.subscribe("scores", (message) => console.log(message.data));
```

## What you can rely on

- **Order.** Messages of one channel arrive in `seq` order, each at most once.
- **Last value.** A new subscription first receives the channel's most recent
  message, if the gateway still retains one.
- **Recovery.** After a reconnect the client tells the gateway the last
  message it saw on each channel, and the gateway sends what was published
  since, in order, if it still has it. `onSubscribed` then reports
  `{ recovered: true }` and `onGap` is not called. The gateway keeps a
  channel's messages for a few seconds; see "Recovery" in
  [docs/protocol.md](../../docs/protocol.md) for the limits.
- **Gaps.** When messages could not be recovered, `onGap` is called before
  the first message that follows them. `missed` is the number of messages,
  or `undefined` when it cannot be known because the channel's numbering
  started again (the gateway restarted, or forgot a channel nobody was
  using). Fetch current state from your backend.
- **Subscriptions survive reconnects.** A subscription made while
  disconnected is sent as soon as the connection is open.

## Options

| Option | Default | Meaning |
|---|---|---|
| `url` | required | WebSocket URL of the gateway, ending in `/v1/ws` |
| `token` | none | A token, or a function returning one (may be async) |
| `autoConnect` | `true` | Connect on construction; otherwise call `connect()` |
| `minReconnectDelay` | `500` | Shortest wait before reconnecting, in milliseconds |
| `maxReconnectDelay` | `30000` | Longest wait before reconnecting, in milliseconds |
| `WebSocket` | global | WebSocket implementation, for runtimes without a global one |

`realtime.state` is `connecting`, `open`, `waiting` (a reconnect is scheduled)
or `closed`. `realtime.on("error", ...)` reports problems that do not belong
to one subscription, such as a token that could not be fetched.

## Develop

```sh
npm install
npm run typecheck
npm run build
npm test

# Also run the test against a real server:
cargo build -p tickcast-server
TICKCAST_BIN=../../target/debug/tickcast npm test
```
