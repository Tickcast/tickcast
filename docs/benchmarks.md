# Benchmarks

One comparison run, made on 2026-11-29. Read the [caveats](#caveats) before
quoting any number: this is a small shared machine, each test ran once, and
every server used its default configuration.

## Setup

- **Machine:** a 4 vCPU, 16 GB cloud VPS running Ubuntu 24.04. It was also
  running unrelated workloads during the run.
- **Server under test:** one Docker container limited to **1 CPU and 1 GB**.
  The server was restarted before each test.
- **Load generator:** `tickcast-bench` in a second container (2 CPU, 3 GB)
  sharing the server's network namespace, so traffic goes over loopback.
- **Same generator for every server.** `tickcast-bench --protocol` speaks the
  Tickcast, Centrifugo and Pusher protocols, so each server gets the same
  connections, channels, payload (about 130 bytes of JSON) and publish rate.
- **Publishing** is one HTTP request at a time, as fast as the target rate
  allows. A server that answers a publish only after it has fanned the message
  out therefore slows the publisher down. "Rate sustained" below is what it
  actually accepted.

| Server | Version | Image |
|---|---|---|
| Tickcast | 0.2.0 | release binary in `debian:bookworm-slim` |
| Centrifugo | 6.10.3 | `centrifugo/centrifugo:v6` |
| Sockudo | 5.2.0 | `sockudo/sockudo:5.2.0` |
| Soketi | 1.6.1 | `quay.io/soketi/soketi:latest` |

## Memory per connection

Idle connections, each subscribed to one of 100 channels. The figure is
(resident memory while holding the connections − resident memory at start)
divided by the number of connections.

| Server | Connections | Memory at start | Memory holding | Per connection |
|---|---|---|---|---|
| Soketi | 30,000 | 91 MB | 200 MB | **3.6 KB** |
| Tickcast | 30,000 | 4 MB | 263 MB | **8.6 KB** |
| Centrifugo | 20,000 | 64 MB | 712 MB | **32 KB** |
| Sockudo | 10,000 | 57 MB | 1,585 MB | **153 KB** |

Centrifugo was killed by the 1 GB limit at 30,000 connections, so it was
measured at 20,000. Sockudo was killed by the 1 GB limit before 7,000
connections, so it was measured at 10,000 with a 4 GB limit.

Soketi, which is built on uWebSockets, uses less than half the memory per
connection that Tickcast does.

## Many channels: 10,000 subscribers over 100 channels

Target: 5 messages per second to each channel, for 15 seconds. That is 500
publishes and 50,000 deliveries per second.

| Server | Rate sustained | Latency p50 | Latency p99 | Lost |
|---|---|---|---|---|
| Tickcast | 99% of target | 2.8 ms | 7.0 ms | 0 |
| Centrifugo | 81% | 5.3 ms | 9.6 ms | 0 |
| Sockudo (4 GB limit) | 63% | 5.6 ms | 23.1 ms | 0 |
| Soketi | 44% | 2.6 ms | 13.9 ms | 0 |

## One hot channel: 10,000 subscribers on a single channel

Target: 20 messages per second for 15 seconds, which is 200,000 deliveries
per second. This is the "goal scored, everyone gets the new odds" case.

| Server | Deliveries per second | Share of target | Latency p50 | Latency p99 | Lost |
|---|---|---|---|---|---|
| Tickcast | 200,700 | 100% | 117 ms | 320 ms | 0 |
| Centrifugo | 52,000 | 26% | 192 ms | 429 ms | 0 |
| Soketi | 48,700 | 24% | 106 ms | 242 ms | 0 |
| Sockudo (4 GB limit) | 46,700 | 23% | 311 ms | 422 ms | 0 |

Pushed further, Tickcast delivered 11,570,000 of 11,570,000 messages in 15
seconds at 80 messages per second (about 771,000 deliveries per second on one
CPU), with a p50 of 269 ms and a p99 of 792 ms.

Latencies in this test are high for every server because one CPU is
saturated and the generator, on the same machine, is busy too. Compare them
only between servers that sustained the same rate.

## Caveats

- **One run per test.** No repeats, no confidence intervals.
- **Shared, small machine.** Other software was running on the same four
  cores, and the load generator competed with the server for them.
- **Loopback networking.** No real network, no TLS.
- **Default configurations.** Nothing was tuned for any server, Tickcast
  included. Centrifugo and Sockudo both have settings that affect memory per
  connection; Sockudo's default image in particular may be configured for
  throughput rather than footprint.
- **Sockudo had four times the memory limit** of the others in the
  throughput tests, because it could not hold 10,000 connections in 1 GB.
- **Different features.** Centrifugo and Sockudo implement much more than
  Tickcast does (history, presence, recovery, clustering). Those features
  were off or unused here, but they shape each server's design.
- **Sequential publisher.** See Setup. It measures how fast one publisher
  can push messages through, not the peak with many concurrent publishers.

## Reproduce

Build the Linux binaries, put `tickcast` and `tickcast-bench` in one
directory, and run the script once per server:

```sh
cargo build --release -p tickcast-server -p tickcast-bench
mkdir -p /tmp/tickcast-bench
cp target/release/tickcast target/release/tickcast-bench /tmp/tickcast-bench/

bench/compare.sh tickcast
IDLE_CONNS=20000 bench/compare.sh centrifugo
MEM=4g IDLE_CONNS=10000 bench/compare.sh sockudo
bench/compare.sh soketi
```

The script needs Docker on Linux. Results from other machines are welcome as
issues or pull requests.
