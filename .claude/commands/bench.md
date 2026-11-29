---
description: Run the standard local benchmark and report the numbers
argument-hint: "[connections]"
---

Run Tickcast's standard smoke benchmark. Connections: `$ARGUMENTS`, or 10000
if no number was given.

1. Build release binaries: `cargo build --release -p tickcast-server -p tickcast-bench`.
2. Start `tickcast --dev --listen 127.0.0.1:8080` in the background and note
   its resident memory when idle.
3. Memory test: `tickcast-bench -c <N> --rate 0 --duration 10`. While it holds,
   read the server's resident memory. Report (held − idle) / N as KB per connection.
4. Fan-out test: `tickcast-bench -c <N> --channels 1 --rate 20 --duration 10`.
   Report delivered/expected and p50/p99/max latency.
5. Stop the server and confirm it exits cleanly.

Always report the machine (CPU, cores, whether inside Docker) with the
numbers, and say that the load generator shared the machine. These are smoke
numbers; do not copy them into the README as benchmark claims.
