# Benchmarks

How Tickcast is compared with other gateways, the latest results, and how to
run the comparison yourself. Read the [caveats](#caveats) before quoting a
number.

## Method

- **One generator for every server.** `tickcast-bench --protocol` speaks the
  Tickcast, Centrifugo and Pusher protocols, so each server gets the same
  connections, channels, payload (about 130 bytes of JSON) and publish rate.
- **Open-loop publishing.** Every publish has a scheduled time and is sent
  at that time through the server's HTTP API, whether or not earlier
  publishes have been answered. A publisher that waits for each answer slows
  down with the server and never shows it overloaded.
- **Latency from the schedule.** Latency is the time from a message's
  scheduled publish time to the moment a subscriber has read it. It includes
  the publish request, the fan-out and any time the message waited to be
  sent. One process publishes and subscribes, so one clock measures both ends.
- **Pinned CPUs, not a quota.** The server container is pinned to its own
  CPU and the generator to others. A CPU quota throttles a multi-threaded
  runtime in bursts and adds delays that belong to the quota, not the server.
- **A fresh server for every run,** every test at several rates, every rate
  several times. Tables give the median and, where runs differ, the range.
- **Exact versions.** The script names the image tag of every server and
  records the image digest with the results.

Three tests:

| Test | Load | Answers |
|---|---|---|
| A | Idle connections, each subscribed to one of 100 channels | Memory per connection |
| B | 10,000 subscribers over 100 channels | Latency with many small audiences |
| C | 10,000 subscribers on one channel | Latency when everyone gets the same message |

Memory per connection is (resident memory holding the connections minus
resident memory at start) divided by the connections. The tables also give
everything charged to the server's container per connection, which adds the
memory the kernel keeps for each socket and is closer to what a machine has
to provide.

### How to read an overloaded run

A run shows capacity only while the "publisher behind" column stays at a few
milliseconds and everything is delivered. When that column grows, the
server's publish API (or the generator) could not take the scheduled rate:
latency then grows for as long as the run lasts, and the number says
"overloaded", not "this slow". Check the generator's CPU as well: if it is
at the limit of its CPUs, the generator was the bottleneck.

## Results

Measured on 2026-11-30. Tickcast is `main` after 0.2.0 (unreleased), with
the per-channel message log; its rows were measured again after that change,
a few hours after the other servers and in the same way.

- **Machine:** one AMD Ryzen 7 7800X3D (8 cores, 16 threads) with 64 GB,
  Linux 7.2, Docker 29.9. It is a developer workstation with a desktop
  session running, not a dedicated server.
- **Server:** pinned to one CPU (7), 4 GB memory limit.
- **Generator:** pinned to four other cores and their hyper-threads
  (3-6, 11-14), same machine, loopback.
- **Runs:** three per row, 10 seconds each for tests B and C.
- **Raw results:** `bench/results/2026-11-30-ryzen-7800x3d.jsonl`. The
  tables below are `bench/report.py` run on that file.

### What the numbers say

- **Memory.** Tickcast holds an idle connection in the least resident
  memory, 2.8 KB; Soketi needs 3.6 KB, Centrifugo 35 KB (27 KB tuned) and
  Sockudo 236 KB (133 KB tuned). Counting everything charged to the
  container at 20,000 connections, Tickcast is at 6.7 KB per connection and
  Soketi at 10.9 KB; most of what is left is the kernel's memory for the
  socket.
- **Many channels.** Up to 100,000 deliveries per second no server is
  saturated, every p99 is under 6 ms and the four are within a millisecond
  or two of each other; at 50,000 Sockudo's p99 is slightly lower than
  Tickcast's. At 200,000 one CPU is fully used by every server. Tickcast
  still delivers with a median of 1.4 ms and a p99 of 127 ms; Centrifugo's
  median is 140 ms; Sockudo and Soketi fall seconds behind. A saturated row
  moves a lot between sessions: in two earlier runs of the same Tickcast
  build that day this p99 was 200 to 380 ms.
- **One hot channel.** Tickcast delivers everything at all three rates, with
  a p99 of 60 ms at 200,000 deliveries per second and 69 ms at 800,000.
  Centrifugo also delivers everything, with a p99 of 144 ms and 1.1 s.
  Sockudo and Soketi are overloaded from 200,000 and lose messages at
  800,000.
- **The Pusher protocol.** `tickcast-pusher` is Tickcast spoken to through
  its Pusher-compatible endpoints, the same protocol and the same generator
  code as for Sockudo and Soketi. It measures like Tickcast's own protocol:
  2.9 KB per idle connection, a p99 of 2.2 ms at 100,000 deliveries per
  second over 100 channels, and 60 ms and 71 ms in the two heavier
  hot-channel rows, where Sockudo and Soketi take seconds.
- **The floor in test C.** Even at 50,000 deliveries per second, with the
  CPU a third used, the median is 33 to 47 ms for every server. One CPU
  takes that long to write the same message to 10,000 sockets, about 7
  microseconds each. All four servers are close here, so this cost is
  probably in the kernel's socket path more than in any server's own code;
  that reading is an inference, not a measurement. With Tickcast on two
  cores (`SERVER_CPUS=6,7,14,15 LOAD_CPUS=2-5,10-13`, two runs, in
  `bench/results/2026-11-30-ryzen-7800x3d-two-cores.jsonl`) the median in
  this test is about 9 ms up to 2,000,000 deliveries per second. The other
  servers were not measured on two cores.

### Setup

| Server | Image | Server CPUs | Generator CPUs | Memory limit | Machines |
|---|---|---|---|---|---|
| tickcast | `debian:bookworm-slim` | 7 | 3-6,11-14 | 4g | one |
| tickcast-pusher | `debian:bookworm-slim` | 7 | 3-6,11-14 | 4g | one |
| centrifugo | `centrifugo/centrifugo:v6.10.3` | 7 | 3-6,11-14 | 4g | one |
| centrifugo-tuned | `centrifugo/centrifugo:v6.10.3` with `-e CENTRIFUGO_WEBSOCKET_READ_BUFFER_SIZE=1024 -e CENTRIFUGO_WEBSOCKET_USE_WRITE_BUFFER_POOL=true` | 7 | 3-6,11-14 | 4g | one |
| sockudo | `sockudo/sockudo:5.2.0` | 7 | 3-6,11-14 | 4g | one |
| sockudo-tuned | `sockudo/sockudo:5.2.0` with `-e WEBSOCKET_MAX_MESSAGES=128` | 7 | 3-6,11-14 | 4g | one |
| soketi | `quay.io/soketi/soketi:1.6.1-16-debian` | 7 | 3-6,11-14 | 4g | one |

### A: memory per idle connection

| Server | Connections | Runs | Memory at start | Memory holding | Per connection | Container total per connection |
|---|---|---|---|---|---|---|
| tickcast | 20,000 | 3 | 5.0 MB (4.9 to 5.1) | 59.3 MB (59.2 to 59.5) | 2.78 KB | 6.67 KB (6.67 to 6.68) |
| tickcast-pusher | 20,000 | 3 | 5.1 MB | 61.2 MB (61.0 to 61.2) | 2.88 KB (2.86 to 2.88) | 6.76 KB (6.76 to 6.77) |
| centrifugo | 20,000 | 3 | 69.5 MB (69.1 to 69.7) | 753.1 MB (698.6 to 769.2) | 35.00 KB (32.20 to 35.85) | 40.66 KB (37.85 to 41.49) |
| centrifugo-tuned | 20,000 | 3 | 69.8 MB (67.3 to 69.8) | 590.7 MB (590.1 to 610.8) | 26.77 KB (26.67 to 27.70) | 32.30 KB (32.30 to 33.34) |
| sockudo | 10,000 | 3 | 59.4 MB (59.1 to 62.2) | 2,368.1 MB (2,362.9 to 2,375.9) | 236.12 KB (235.87 to 237.24) | 256.33 KB (256.27 to 256.45) |
| sockudo-tuned | 10,000 | 3 | 59.4 MB (59.0 to 60.5) | 1,358.3 MB (1,353.7 to 1,359.0) | 132.90 KB (132.58 to 133.08) | 141.43 KB (141.36 to 141.57) |
| soketi | 20,000 | 3 | 94.8 MB (94.4 to 94.8) | 165.5 MB (165.2 to 165.7) | 3.63 KB (3.60 to 3.64) | 10.90 KB (10.88 to 10.92) |

"Per connection" is the growth in the server's resident memory. "Container total" is everything charged to the container divided by the connections, which adds the kernel's memory for each socket.

### B: many channels, 10,000 subscribers over 100 channel(s), 10 s

| Server | Rate | Deliveries/s offered | Runs | Delivered | p50 ms | p99 ms | p99.9 ms | Publisher behind, ms | Server CPUs busy | Generator CPUs busy |
|---|---|---|---|---|---|---|---|---|---|---|
| tickcast | 5 | 50,000 | 3 | 100.0% | 1.78 (1.65 to 1.85) | 2.52 (2.40 to 2.59) | 2.69 (2.57 to 2.76) | 2 | 31% (31 to 32) | 6% (6 to 7) |
| tickcast | 10 | 100,000 | 3 | 100.0% | 1.49 (0.89 to 1.69) | 2.56 (1.91 to 2.74) | 2.99 (2.32 to 3.15) | 2 (1 to 2) | 45% (45 to 56) | 8% (8 to 13) |
| tickcast | 20 | 200,000 | 3 | 100.0% | 1.36 (1.35 to 1.59) | 126.80 (121.10 to 138.19) | 250.48 (246.60 to 304.46) | 2 | 95% (94 to 96) | 15% (14 to 16) |
| tickcast | 50 | 500,000 | 3 | 100.0% | 64.84 (55.29 to 93.75) | 377.65 (288.37 to 433.81) | 482.25 (410.22 to 514.61) | 9 (1 to 13) | 100% | 14% (12 to 18) |
| tickcast-pusher | 5 | 50,000 | 3 | 100.0% | 1.19 (1.00 to 1.60) | 1.94 (1.78 to 2.36) | 2.21 (1.95 to 2.79) | 2 (1 to 2) | 34% (34 to 36) | 13% (11 to 17) |
| tickcast-pusher | 10 | 100,000 | 3 | 100.0% | 1.26 (1.04 to 1.51) | 2.20 (2.00 to 2.47) | 2.60 (2.39 to 2.97) | 2 (1 to 2) | 55% (55 to 64) | 17% (17 to 19) |
| tickcast-pusher | 20 | 200,000 | 3 | 100.0% | 2.23 (1.72 to 2.37) | 220.36 (124.74 to 313.98) | 337.53 (250.21 to 546.73) | 3 (2 to 4) | 99% (98 to 100) | 17% (12 to 20) |
| tickcast-pusher | 50 | 500,000 | 3 | 100.0% | 107.84 (105.17 to 110.41) | 484.56 (484.36 to 510.51) | 610.75 (563.75 to 770.72) | 10 (9 to 38) | 100% | 15% (13 to 15) |
| centrifugo | 5 | 50,000 | 3 | 100.0% | 1.95 (1.22 to 2.00) | 2.79 (2.04 to 2.83) | 4.08 (3.03 to 4.54) | 2 (1 to 3) | 43% (42 to 44) | 13% (12 to 15) |
| centrifugo | 10 | 100,000 | 3 | 100.0% | 1.52 (1.11 to 1.79) | 3.14 (2.96 to 3.14) | 4.67 (4.60 to 47.08) | 3 (2 to 6) | 75% (75 to 76) | 11% (11 to 16) |
| centrifugo | 20 | 200,000 | 3 | 100.0% | 139.78 (134.94 to 142.75) | 1,614.88 (1,545.83 to 1,618.70) | 2,671.97 (2,603.53 to 2,995.77) | 86 (62 to 115) | 100% | 15% (12 to 16) |
| centrifugo | 50 | 500,000 | 3 | 100.0% | 1,233.32 (1,198.04 to 1,744.50) | 3,846.05 (3,775.31 to 3,973.51) | 6,055.61 (5,705.84 to 6,349.63) | 584 (419 to 1,476) | 100% | 15% (15 to 18) |
| sockudo | 5 | 50,000 | 3 | 100.0% | 1.43 (1.20 to 2.00) | 2.25 (2.03 to 2.81) | 3.44 (2.75 to 4.20) | 3 (1 to 4) | 46% (45 to 47) | 11% (9 to 11) |
| sockudo | 10 | 100,000 | 3 | 100.0% | 1.50 (1.46 to 1.54) | 3.36 (3.16 to 4.42) | 15.10 (12.17 to 15.34) | 2 (2 to 3) | 72% (70 to 81) | 15% (12 to 15) |
| sockudo | 20 | 200,000 | 3 | 100.0% | 2,238.97 (2,231.36 to 2,281.82) | 4,481.75 (4,461.16 to 4,487.26) | 4,540.59 (4,516.84 to 4,546.50) | 4,244 (4,199 to 4,249) | 100% | 13% (12 to 13) |
| sockudo | 50 | 500,000 | 3 | 100.0% | 13,371.50 (12,477.14 to 13,943.41) | 26,314.39 (24,584.87 to 27,015.78) | 26,546.48 (24,798.08 to 27,259.33) | 26,304 (24,534 to 27,001) | 100% | 14% (11 to 14) |
| soketi | 5 | 50,000 | 3 | 100.0% | 1.35 (1.29 to 1.42) | 3.69 (3.49 to 3.84) | 5.33 (5.28 to 5.91) | 2 (1 to 2) | 52% (50 to 53) | 9% (8 to 15) |
| soketi | 10 | 100,000 | 3 | 100.0% | 1.59 (1.39 to 1.74) | 5.55 (5.44 to 6.47) | 7.88 (7.84 to 8.66) | 2 (2 to 5) | 83% (82 to 83) | 11% (11 to 14) |
| soketi | 20 | 200,000 | 3 | 100.0% | 2,803.33 (2,666.10 to 2,818.73) | 5,153.17 (5,103.84 to 5,246.76) | 5,212.83 (5,151.84 to 5,304.16) | 5,014 (4,963 to 5,107) | 100% | 14% (13 to 14) |
| soketi | 50 | 500,000 | 3 | 100.0% | 14,660.61 (13,751.81 to 14,829.91) | 28,485.88 (26,808.75 to 29,040.32) | 28,738.46 (27,066.33 to 29,283.73) | 28,569 (26,895 to 29,120) | 100% | 19% (13 to 21) |

Rate is messages per second per channel. Latency runs from the time a message was scheduled to be published to the time a subscriber read it. "Publisher behind" is the worst delay between a publish's schedule and its sending: when it is large, the server's publish API or the generator was saturated and the run shows overload, not capacity. "CPUs busy" is how much of the time of the CPUs given to the server, or to the generator, was used during two seconds in the middle of the run, kernel network processing included.

### C: one hot channel, 10,000 subscribers over 1 channel(s), 10 s

| Server | Rate | Deliveries/s offered | Runs | Delivered | p50 ms | p99 ms | p99.9 ms | Publisher behind, ms | Server CPUs busy | Generator CPUs busy |
|---|---|---|---|---|---|---|---|---|---|---|
| tickcast | 5 | 50,000 | 3 | 100.0% | 33.67 (32.69 to 33.92) | 68.43 (67.35 to 69.53) | 71.73 (71.05 to 73.04) | 2 (1 to 2) | 33% (33 to 34) | 4% (4 to 5) |
| tickcast | 20 | 200,000 | 3 | 100.0% | 24.75 (24.45 to 24.94) | 60.07 (57.90 to 61.18) | 74.03 (69.15 to 74.38) | 1 (1 to 2) | 91% (91 to 92) | 14% (14 to 15) |
| tickcast | 80 | 800,000 | 3 | 100.0% | 29.49 (28.83 to 29.51) | 69.47 (68.70 to 70.84) | 87.78 (87.29 to 103.13) | 1 | 100% | 16% (16 to 18) |
| tickcast-pusher | 5 | 50,000 | 3 | 100.0% | 32.99 (32.92 to 33.21) | 66.98 (66.35 to 67.05) | 69.75 (69.25 to 85.39) | 1 (1 to 2) | 32% (31 to 33) | 7% (6 to 12) |
| tickcast-pusher | 20 | 200,000 | 3 | 100.0% | 26.49 (26.19 to 28.59) | 60.11 (59.41 to 65.57) | 69.26 (68.11 to 70.42) | 2 (1 to 2) | 97% (96 to 98) | 21% (18 to 21) |
| tickcast-pusher | 80 | 800,000 | 3 | 100.0% | 31.16 (30.97 to 31.43) | 70.73 (70.45 to 72.07) | 99.38 (93.82 to 100.17) | 1 (1 to 2) | 100% | 22% (21 to 24) |
| centrifugo | 5 | 50,000 | 3 | 100.0% | 46.59 (46.52 to 47.42) | 85.44 (84.47 to 86.64) | 93.03 (87.66 to 105.78) | 1 (1 to 2) | 43% (43 to 44) | 10% (9 to 12) |
| centrifugo | 20 | 200,000 | 3 | 100.0% | 77.83 (77.15 to 78.00) | 143.66 (143.32 to 147.03) | 162.68 (160.79 to 164.83) | 1 (1 to 2) | 100% | 16% (15 to 17) |
| centrifugo | 80 | 800,000 | 3 | 100.0% | 195.65 (189.06 to 226.43) | 1,119.59 (999.55 to 1,161.46) | 1,560.02 (1,552.16 to 1,675.20) | 2 | 100% | 14% (13 to 15) |
| sockudo | 5 | 50,000 | 3 | 100.0% | 46.26 (45.20 to 46.57) | 82.76 (82.37 to 83.90) | 100.22 (88.49 to 101.79) | 2 (1 to 2) | 40% (40 to 41) | 8% (7 to 8) |
| sockudo | 20 | 200,000 | 3 | 100.0% | 1,001.80 (989.41 to 1,017.79) | 2,045.53 (2,017.44 to 2,092.20) | 2,175.96 (2,126.33 to 2,195.81) | 1 (1 to 2) | 100% | 14% (12 to 17) |
| sockudo | 80 | 800,000 | 3 | 95.1% (94.5 to 95.3) | 13,281.53 (13,129.56 to 13,646.03) | 25,705.70 (25,239.66 to 25,869.65) | 25,904.37 (25,545.22 to 26,090.75) | 14,075 (13,705 to 15,313) | 100% | 15% (13 to 18) |
| soketi | 5 | 50,000 | 3 | 100.0% | 36.49 (36.23 to 36.52) | 75.86 (75.66 to 76.31) | 79.31 (79.26 to 79.89) | 2 | 35% | 9% (9 to 10) |
| soketi | 20 | 200,000 | 3 | 100.0% | 1,820.92 (1,670.72 to 1,836.57) | 3,326.21 (3,134.13 to 3,358.94) | 3,364.24 (3,172.87 to 3,398.58) | 1 (1 to 2) | 100% | 17% (16 to 17) |
| soketi | 80 | 800,000 | 3 | 91.2% (91.1 to 91.4) | 19,395.46 (19,206.76 to 19,775.74) | 37,970.72 (37,885.99 to 38,685.25) | 38,309.51 (38,222.50 to 39,025.77) | 25,489 (25,375 to 26,187) | 100% | 16% (14 to 18) |

Rate is messages per second per channel. Latency runs from the time a message was scheduled to be published to the time a subscriber read it. "Publisher behind" is the worst delay between a publish's schedule and its sending: when it is large, the server's publish API or the generator was saturated and the run shows overload, not capacity. "CPUs busy" is how much of the time of the CPUs given to the server, or to the generator, was used during two seconds in the middle of the run, kernel network processing included.

## Caveats

- **A workstation, not dedicated hardware.** Other software was running on
  the machine's remaining cores. A run on two dedicated machines is planned.
- **Loopback networking.** No real network, no TLS. On loopback the kernel's
  work of receiving each frame also runs on the server's CPU, so every
  server looks slower than it would with the subscribers on another machine.
- **Short runs.** Ten seconds shows saturation, not behaviour over hours.
- **Different features.** Centrifugo and Sockudo implement much more than
  Tickcast does (history, presence, recovery, clustering). Those features
  were off or unused here, but they shape each server's design.
- **One CPU for the server.** It shows cost per core, not how each server
  scales over many cores. Soketi is a single Node.js process either way.
- **HTTP publishing only.** Servers with other publish paths (Redis, gRPC,
  a client SDK) may accept messages faster through them.
- **Small audiences.** 10,000 subscribers and 20,000 idle connections are far
  below what one machine can hold; behaviour at 100,000 or more is not
  measured here.

## Reproduce

You need Docker on Linux and Python 3 for the report.

```sh
cargo build --release -p tickcast-server -p tickcast-bench
mkdir -p /tmp/tickcast-bench
cp target/release/tickcast target/release/tickcast-bench /tmp/tickcast-bench/

# Server on CPU 7, generator on CPUs 3-6 and their hyper-threads. Check
# `lscpu -e` and pick CPUs that do not share a core.
export SERVER_CPUS=7 LOAD_CPUS=3-6,11-14 RESULTS=$PWD/bench-results.jsonl
for server in tickcast tickcast-pusher centrifugo sockudo soketi; do
  bench/compare.sh $server
done
bench/report.py bench-results.jsonl
```

`bench/compare.sh` documents its settings at the top: `RUNS`, `B_RATES`,
`C_RATES`, `IDLE_CONNS`, `DURATION`, `TESTS` and the image of every server.

### Tuned competitors

`SERVER_OPTS` adds `docker run` options to the server, and `LABEL` names the
variant in the results:

```sh
# Centrifugo: the two memory settings its maintainers describe for many idle
# connections (https://centrifugal.dev/docs/transports/websocket).
TESTS=A LABEL=centrifugo-tuned \
  SERVER_OPTS="-e CENTRIFUGO_WEBSOCKET_READ_BUFFER_SIZE=1024 -e CENTRIFUGO_WEBSOCKET_USE_WRITE_BUFFER_POOL=true" \
  bench/compare.sh centrifugo

# Sockudo 5.2.0 allocates its outbound queue for every connection up front
# (https://github.com/sockudo/sockudo/pull/556). A shorter queue is the only
# setting in this version that lowers it.
TESTS=A IDLE_CONNS=10000 LABEL=sockudo-tuned \
  SERVER_OPTS="-e WEBSOCKET_MAX_MESSAGES=128" bench/compare.sh sockudo
```

The other tests ran every server with the settings of its image. For
Centrifugo that means presence, history and recovery off, which is its
default. Sockudo's image ships a configuration with its rate limiter off.
Soketi has no setting that affects these tests. Sockudo was measured with
10,000 idle connections because it does not hold 20,000 in the 4 GB limit.

### Two machines

Run the script on the generator machine and point it at the server machine,
which needs Docker and key-based ssh access:

```sh
SERVER_SSH=bench@10.0.0.5 SERVER_ADDR=10.0.0.5 SERVER_CPUS=0-3 LOAD_CPUS=0-15 \
  bench/compare.sh tickcast
```

Results from other machines are welcome as issues or pull requests.

## Earlier results

Version 0.2.0 was first compared on 2026-11-29 on a shared 4 vCPU VPS. That
run used a publisher that waited for each answer and a CPU quota of one core,
so its throughput figures ("rate sustained", "share of target") measured how
fast each server's publish API answered under a throttled CPU, not how much
it could deliver. They are superseded by the results above. Its memory
figures used the same method as test A and remain comparable:

| Server | Connections | Per connection |
|---|---|---|
| Soketi 1.6.1 | 30,000 | 3.6 KB |
| Tickcast 0.2.0 | 30,000 | 8.6 KB |
| Centrifugo 6.10.3 | 20,000 | 32 KB |
| Sockudo 5.2.0 | 10,000 | 153 KB |
