---
layout: home
title: Tickcast
titleTemplate: Realtime WebSocket gateway

hero:
  name: Tickcast
  text: Publish once. Deliver to every subscriber.
  tagline: A self-hosted realtime WebSocket gateway in a single binary, built for live odds, scores, prices and dashboards, where one update goes to a very large audience.
  image:
    src: /logo-mark.svg
    alt: Tickcast
  actions:
    - theme: brand
      text: Get started
      link: /getting-started
    - theme: alt
      text: Benchmarks
      link: /benchmarks
    - theme: alt
      text: GitHub
      link: https://github.com/Tickcast/tickcast
    - theme: alt
      text: Contact
      link: mailto:ivankupach@gmail.com?subject=Tickcast

features:
  - icon: 🪶
    title: About 3 KB per connection
    details: An idle subscribed connection costs the server about 2.9 KB, so one machine holds hundreds of thousands of them.
    link: /benchmarks
    linkText: How it was measured
  - icon: 📈
    title: Steady when one channel is huge
    details: A message is encoded once and stored once in its channel. Ten thousand subscribers on one channel read from the same copy, and nothing is queued per connection.
  - icon: 🐢
    title: Slow clients cannot hurt fast ones
    details: A client that falls behind loses its oldest messages, is disconnected, or gets only the newest value, by your choice. Everyone else carries on.
  - icon: 🔁
    title: Recovery on reconnect
    details: A client that comes back says where it stopped and receives exactly the messages it missed, or is told that it has to refetch.
    link: /protocol#recovery
    linkText: The protocol
  - icon: 🔌
    title: Pusher compatible
    details: Applications written with pusher-js, Laravel Echo or Pusher's server libraries change the host they point at and keep their code.
    link: /migrate-from-pusher
    linkText: Move from Pusher
  - icon: 🧩
    title: One binary, or a cluster
    details: Runs alone with no database. Several servers share their channels through Redis, and the Helm chart sets that up on Kubernetes.
    link: /deploy
    linkText: Deploying
---

## Benchmarks

Tickcast against three other self-hosted gateways, on one AMD Ryzen 7 7800X3D
workstation: each server pinned to one CPU, the load generator on four other
cores, loopback, median of three runs.

| | Tickcast | Centrifugo 6.10.3 | Sockudo 5.2.0 | Soketi 1.6.1 |
|---|---|---|---|---|
| Memory per idle connection | **2.9 KB** | 35 KB | 236 KB | 3.6 KB |
| 100 channels, 100,000 deliveries/s: p99 latency | **2.1 ms** | 3.1 ms | 3.4 ms | 5.6 ms |
| One channel, 10,000 subscribers, 200,000 deliveries/s: p99 | **58 ms** | 144 ms | 2.0 s | 3.3 s |
| The same at 800,000 deliveries/s: delivered, p99 | **100%, 71 ms** | 100%, 1.1 s | 95%, 26 s | 91%, 38 s |

The load generator ships in the repository and works open-loop, so a server
that is slow to accept a message cannot hide it. The
[method, full results and the commands to reproduce them](/benchmarks) are
public. This is a workstation, not dedicated hardware; a run on dedicated
machines is on the roadmap.

## A first message

Build the image from the repository and start it in development mode, which
needs no secrets:

```sh
docker build -t tickcast https://github.com/Tickcast/tickcast.git
docker run --rm -p 8080:8080 tickcast --dev
```

Subscribe with any WebSocket client:

```sh
websocat ws://127.0.0.1:8080/v1/ws
{"op":"sub","ch":"match:123"}
```

Publish from your backend:

```sh
curl -X POST http://127.0.0.1:8080/v1/publish \
  -H 'content-type: application/json' \
  -d '{"channel":"match:123","data":{"home":1.85,"away":2.10}}'
```

[Getting started](/getting-started) goes on to authentication and production
settings.

## Moving from Pusher

Start Tickcast with your application's id, key and secret, then point your
clients and servers at it:

```js
const pusher = new Pusher("my-key", {
  cluster: "unused",
  wsHost: "rt.example.com",
  forceTLS: true,
  enabledTransports: ["ws", "wss"],
});
```

Public, private, presence and cache channels, client events and the events
API work today; CI runs Pusher's own JavaScript libraries against the
server, on its own or in a cluster.
[What is covered](/pusher#what-is-covered), and
[how to move a running application](/migrate-from-pusher) without dropping
events.

## Open source

Tickcast is Apache-2.0 licensed and developed in the open on
[GitHub](https://github.com/Tickcast/tickcast). Bugs and feature requests go
to [GitHub issues](https://github.com/Tickcast/tickcast/issues).

## Talk to us

Running it for a live product, moving off Pusher, or weighing it against a
hosted service? Email
[ivankupach@gmail.com](mailto:ivankupach@gmail.com?subject=Tickcast) with
what you run and how many connections you expect. We help with migrations,
production setups and support.
