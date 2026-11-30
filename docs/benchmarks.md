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

Measured on 2026-11-30 with Tickcast built from `main` at `ed80b6e` (after
0.2.0, unreleased).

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

- **Memory.** Soketi holds an idle connection in the least resident memory,
  3.6 KB; Tickcast needs 5.2 KB, Centrifugo 35 KB (27 KB tuned) and Sockudo
  236 KB (133 KB tuned). Counting everything charged to the container at
  20,000 connections, Tickcast is lowest at 9.0 KB per connection against
  Soketi's 10.9 KB, because Soketi starts at 95 MB and Tickcast at 5 MB.
- **Many channels.** Up to 100,000 deliveries per second no server is
  saturated and every p99 is under 6 ms; Tickcast's is lowest (2.7 ms at
  100,000). At 200,000 one CPU is fully used by every server. Tickcast still
  delivers with a median of 2 ms but a p99 of 300 ms; Centrifugo's median is
  140 ms; Sockudo and Soketi fall seconds behind.
- **One hot channel.** Tickcast delivers everything at all three rates, with
  a p99 of 68 ms at 200,000 deliveries per second and 89 ms at 800,000.
  Centrifugo also delivers everything, with a p99 of 144 ms and 1.1 s.
  Sockudo and Soketi are overloaded from 200,000 and lose messages at
  800,000.
- **The floor in test C.** Even at 50,000 deliveries per second, with the
  CPU a third used, the median is 36 to 47 ms for every server. One CPU
  takes that long to write the same message to 10,000 sockets, about 7
  microseconds each. All four servers are close here, so this cost is
  probably in the kernel's socket path more than in any server's own code;
  that reading is an inference, not a measurement.

### Setup

| Server | Image | Server CPUs | Generator CPUs | Memory limit | Machines |
|---|---|---|---|---|---|
| tickcast | `debian:bookworm-slim` | 7 | 3-6,11-14 | 4g | one |
| centrifugo | `centrifugo/centrifugo:v6.10.3` | 7 | 3-6,11-14 | 4g | one |
| centrifugo-tuned | `centrifugo/centrifugo:v6.10.3` with `-e CENTRIFUGO_WEBSOCKET_READ_BUFFER_SIZE=1024 -e CENTRIFUGO_WEBSOCKET_USE_WRITE_BUFFER_POOL=true` | 7 | 3-6,11-14 | 4g | one |
| sockudo | `sockudo/sockudo:5.2.0` | 7 | 3-6,11-14 | 4g | one |
| sockudo-tuned | `sockudo/sockudo:5.2.0` with `-e WEBSOCKET_MAX_MESSAGES=128` | 7 | 3-6,11-14 | 4g | one |
| soketi | `quay.io/soketi/soketi:1.6.1-16-debian` | 7 | 3-6,11-14 | 4g | one |

### A: memory per idle connection

| Server | Connections | Runs | Memory at start | Memory holding | Per connection | Container total per connection |
|---|---|---|---|---|---|---|
| tickcast | 20,000 | 3 | 4.9 MB (4.9 to 5.0) | 105.7 MB (105.5 to 105.8) | 5.16 KB (5.15 to 5.16) | 9.04 KB (9.04 to 9.05) |
| centrifugo | 20,000 | 3 | 69.5 MB (69.1 to 69.7) | 753.1 MB (698.6 to 769.2) | 35.00 KB (32.20 to 35.85) | 40.66 KB (37.85 to 41.49) |
| centrifugo-tuned | 20,000 | 3 | 69.8 MB (67.3 to 69.8) | 590.7 MB (590.1 to 610.8) | 26.77 KB (26.67 to 27.70) | 32.30 KB (32.30 to 33.34) |
| sockudo | 10,000 | 3 | 59.4 MB (59.1 to 62.2) | 2,368.1 MB (2,362.9 to 2,375.9) | 236.12 KB (235.87 to 237.24) | 256.33 KB (256.27 to 256.45) |
| sockudo-tuned | 10,000 | 3 | 59.4 MB (59.0 to 60.5) | 1,358.3 MB (1,353.7 to 1,359.0) | 132.90 KB (132.58 to 133.08) | 141.43 KB (141.36 to 141.57) |
| soketi | 20,000 | 3 | 94.8 MB (94.4 to 94.8) | 165.5 MB (165.2 to 165.7) | 3.63 KB (3.60 to 3.64) | 10.90 KB (10.88 to 10.92) |

"Per connection" is the growth in the server's resident memory. "Container total" is everything charged to the container divided by the connections, which adds the kernel's memory for each socket.

### B: many channels, 10,000 subscribers over 100 channel(s), 10 s

| Server | Rate | Deliveries/s offered | Runs | Delivered | p50 ms | p99 ms | p99.9 ms | Publisher behind, ms | Server CPUs busy | Generator CPUs busy |
|---|---|---|---|---|---|---|---|---|---|---|
| tickcast | 5 | 50,000 | 3 | 100.0% | 1.12 (1.11 to 1.83) | 1.89 (1.87 to 2.60) | 2.07 (2.05 to 2.79) | 1 (1 to 2) | 35% (35 to 37) | 10% (9 to 10) |
| tickcast | 10 | 100,000 | 3 | 100.0% | 1.67 (1.29 to 1.69) | 2.71 (2.39 to 2.74) | 3.09 (2.86 to 3.28) | 2 | 59% (59 to 68) | 13% (12 to 14) |
| tickcast | 20 | 200,000 | 3 | 100.0% | 2.24 (2.14 to 2.49) | 300.55 (287.23 to 347.56) | 414.12 (385.60 to 416.06) | 1 (1 to 2) | 100% | 14% (14 to 26) |
| tickcast | 50 | 500,000 | 3 | 100.0% | 149.99 (148.49 to 151.39) | 664.04 (653.22 to 666.09) | 750.62 (728.03 to 765.00) | 86 (45 to 104) | 100% | 17% (13 to 38) |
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
| tickcast | 5 | 50,000 | 3 | 100.0% | 36.49 (35.89 to 36.78) | 74.40 (71.76 to 77.06) | 81.61 (79.01 to 90.20) | 2 | 35% (34 to 36) | 11% (8 to 13) |
| tickcast | 20 | 200,000 | 3 | 100.0% | 30.55 (30.39 to 30.97) | 68.05 (67.39 to 75.34) | 75.82 (75.39 to 86.22) | 1 | 100% | 18% (17 to 19) |
| tickcast | 80 | 800,000 | 3 | 100.0% | 36.94 (35.74 to 38.13) | 89.05 (86.14 to 97.17) | 126.53 (114.65 to 151.12) | 1 | 100% | 18% (17 to 20) |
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
for server in tickcast centrifugo sockudo soketi; do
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
