#!/bin/sh
# Usage: compare.sh <tickcast|tickcast-pusher|centrifugo|sockudo|soketi>
#
# `tickcast-pusher` is Tickcast spoken to through its Pusher-compatible
# endpoints, which is the like-for-like comparison with Sockudo and Soketi.
#
# Runs one server in a container pinned to SERVER_CPUS, loads it with
# tickcast-bench from a second container pinned to LOAD_CPUS, and appends
# every result to RESULTS as one JSON object per line. bench/report.py turns
# that file into tables. Run it once per server with the same RESULTS file.
#
# Tests (choose with TESTS, default "A B C"):
#   A  memory: IDLE_CONNS idle connections, each subscribed to one of 100 channels
#   B  many channels: CONNS subscribers over 100 channels, at each rate in B_RATES
#   C  one hot channel: CONNS subscribers on one channel, at each rate in C_RATES
# Rates are messages per second per channel. Every test and rate runs RUNS
# times, each time on a freshly started server.
#
# BENCH_DIR (default /tmp/tickcast-bench) must hold the Linux `tickcast` and
# `tickcast-bench` binaries.
#
# One machine (default): the generator shares the server's network namespace
# and talks to it over loopback. Give the two containers different physical
# cores: on a machine with hyper-threading, check `lscpu -e` so they do not
# share a core.
#
# Two machines: run this on the generator machine and set
#   SERVER_SSH   where the server runs, for example bench@10.0.0.5
#   SERVER_ADDR  the address the generator connects to, for example 10.0.0.5
# The server machine needs Docker and key-based ssh access. Both containers
# then use the host's network, so raise net.ipv4.ip_local_port_range on the
# generator machine for more than about 28,000 connections.
T=${1:?usage: compare.sh <tickcast|tickcast-pusher|centrifugo|sockudo|soketi>}
D=${BENCH_DIR:-/tmp/tickcast-bench}
RESULTS=${RESULTS:-$PWD/bench-results.jsonl}
RUNS=${RUNS:-3}
TESTS=${TESTS:-A B C}
SERVER_CPUS=${SERVER_CPUS:-0}
LOAD_CPUS=${LOAD_CPUS:-2-5}
MEM=${MEM:-4g}
IDLE_CONNS=${IDLE_CONNS:-20000}
CONNS=${CONNS:-10000}
# Channels every connection subscribes to in test B.
SUBSCRIPTIONS=${SUBSCRIPTIONS:-1}
DURATION=${DURATION:-15}
B_RATES=${B_RATES:-1 2 5 10 20}
C_RATES=${C_RATES:-5 10 20 40 80}
SERVER_SSH=${SERVER_SSH:-}
SERVER_ADDR=${SERVER_ADDR:-127.0.0.1}
# Extra `docker run` options for the server, for example "-e NAME=value",
# and the name this variant of the server gets in the results.
SERVER_OPTS=${SERVER_OPTS:-}
LABEL=${LABEL:-$T}
HERE=$(cd "$(dirname "$0")" && pwd)

# Exact versions, so a rerun compares the same software.
CENTRIFUGO_IMAGE=${CENTRIFUGO_IMAGE:-centrifugo/centrifugo:v6.10.3}
SOCKUDO_IMAGE=${SOCKUDO_IMAGE:-sockudo/sockudo:5.2.0}
SOKETI_IMAGE=${SOKETI_IMAGE:-quay.io/soketi/soketi:1.6.1-16-debian}
BASE_IMAGE=${BASE_IMAGE:-debian:bookworm-slim}

SRV=tcb-srv
LOAD=tcb-load

if [ -n "$SERVER_SSH" ]; then LISTEN=0.0.0.0; else LISTEN=127.0.0.1; fi
case "$T" in
  tickcast)
    IMAGE=$BASE_IMAGE PORT=8080
    RUN="-v $D:/b:ro $IMAGE /b/tickcast --dev --listen $LISTEN:$PORT"
    BARGS="--protocol tickcast" ;;
  tickcast-pusher)
    IMAGE=$BASE_IMAGE PORT=8080
    # The application the generator's Pusher defaults name.
    RUN="-v $D:/b:ro $IMAGE /b/tickcast --dev --listen $LISTEN:$PORT \
      --pusher-app-id app-id --pusher-app-key app-key --pusher-app-secret app-secret"
    BARGS="--protocol pusher" ;;
  centrifugo)
    IMAGE=$CENTRIFUGO_IMAGE PORT=8000
    RUN="-e CENTRIFUGO_CLIENT_ALLOW_ANONYMOUS_CONNECT_WITHOUT_TOKEN=true \
      -e CENTRIFUGO_CHANNEL_WITHOUT_NAMESPACE_ALLOW_SUBSCRIBE_FOR_CLIENT=true \
      -e CENTRIFUGO_CHANNEL_WITHOUT_NAMESPACE_ALLOW_SUBSCRIBE_FOR_ANONYMOUS=true \
      -e CENTRIFUGO_HTTP_API_KEY=benchkey $IMAGE centrifugo"
    BARGS="--protocol centrifugo --api-key benchkey" ;;
  sockudo)
    IMAGE=$SOCKUDO_IMAGE PORT=6001
    RUN="$IMAGE"
    BARGS="--protocol pusher" ;;
  soketi)
    IMAGE=$SOKETI_IMAGE PORT=6001
    RUN="$IMAGE"
    BARGS="--protocol pusher" ;;
  *) echo "unknown target $T" >&2; exit 1 ;;
esac
BARGS="$BARGS --server http://$SERVER_ADDR:$PORT"

for binary in tickcast tickcast-bench; do
  [ -x "$D/$binary" ] || { echo "$D/$binary is missing; see docs/benchmarks.md" >&2; exit 1; }
done
mkdir -p "$(dirname "$RESULTS")" && touch "$RESULTS" || exit 1
OUT=$(cd "$(dirname "$RESULTS")" && pwd)
FILE=$(basename "$RESULTS")

# Runs a shell command where the server container lives.
on_server() {
  if [ -n "$SERVER_SSH" ]; then ssh -o BatchMode=yes "$SERVER_SSH" "$1"; else sh -c "$1"; fi
}

if [ -n "$SERVER_SSH" ]; then
  SRVNET="--network host"
  LOADNET="--network host"
  on_server "mkdir -p $D" && scp -q "$D/tickcast" "$SERVER_SSH:$D/" || exit 1
else
  # The generator joins this namespace, so the port range applies to it.
  SRVNET="--sysctl net.ipv4.ip_local_port_range='1024 65535'"
  LOADNET="--network container:$SRV"
fi

cleanup() {
  docker rm -f $LOAD >/dev/null 2>&1
  on_server "docker rm -f $SRV >/dev/null 2>&1"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
cleanup

# Appends one JSON line: record <kind> <test> <run> '"name":value,...'
record() {
  printf '{"kind":"%s","tags":{"server":"%s","test":"%s","run":"%s"},%s}\n' \
    "$1" "$LABEL" "$2" "$3" "$4" >>"$RESULTS"
}

start() {
  on_server "docker rm -f $SRV >/dev/null 2>&1; docker run -d --name $SRV $SRVNET \
    --cpuset-cpus $SERVER_CPUS --memory $MEM --memory-swap $MEM \
    --ulimit nofile=1000000:1000000 $SERVER_OPTS $RUN >/dev/null" || exit 1
  i=0
  until docker run --rm $LOADNET "$BASE_IMAGE" \
    bash -c "exec 3<>/dev/tcp/$SERVER_ADDR/$PORT" 2>/dev/null; do
    i=$((i + 1))
    [ $i -lt 60 ] || { echo "$T did not start listening on port $PORT" >&2; exit 1; }
    sleep 0.5
  done
  sleep 1
}

# Resident memory of every process in the server container, in KB.
rss_kb() {
  on_server 'rss=0
    for p in $(docker top '$SRV' -o pid 2>/dev/null | tail -n +2); do
      r=$(awk "/VmRSS/ {print \$2}" /proc/$p/status 2>/dev/null)
      rss=$((rss + ${r:-0}))
    done
    echo $rss'
}

# Memory charged to the server container, in KB. Unlike resident memory it
# includes what the kernel holds for the container's sockets. 0 if unknown.
cgroup_kb() {
  on_server 'id=$(docker inspect -f "{{.Id}}" '$SRV' 2>/dev/null)
    for f in /sys/fs/cgroup/system.slice/docker-$id.scope/memory.current \
             /sys/fs/cgroup/docker/$id/memory.current; do
      [ -r "$f" ] && { echo $(($(cat "$f") / 1024)); exit; }
    done
    echo 0'
}

# How busy the server's CPUs are over the next two seconds, in percent.
server_busy() {
  if [ -n "$SERVER_SSH" ]; then
    ssh -o BatchMode=yes "$SERVER_SSH" sh -s -- "$SERVER_CPUS" <"$HERE/cpu-busy.sh"
  else
    sh "$HERE/cpu-busy.sh" "$SERVER_CPUS"
  fi
}

load() { # load <test> <run> <tickcast-bench arguments...>
  test=$1 run=$2
  shift 2
  docker run -d --name $LOAD $LOADNET --user "$(id -u):$(id -g)" --cpuset-cpus "$LOAD_CPUS" \
    --ulimit nofile=1000000:1000000 -v "$D":/b:ro -v "$OUT":/out "$BASE_IMAGE" \
    timeout 900 /b/tickcast-bench $BARGS --record "/out/$FILE" \
    --tag "server=$LABEL" --tag "test=$test" --tag "run=$run" "$@" >/dev/null || exit 1
}

# Waits until the generator has printed a line matching $1, or has stopped.
await_log() {
  i=0
  while [ $i -lt 600 ]; do
    docker logs $LOAD 2>&1 | grep -q "$1" && return 0
    [ "$(docker inspect -f '{{.State.Running}}' $LOAD 2>/dev/null)" = true ] || return 1
    sleep 0.5
    i=$((i + 1))
  done
  return 1
}

finish() {
  docker wait $LOAD >/dev/null
  docker logs $LOAD 2>&1 | grep -v "^$"
  docker inspect -f 'load: oom={{.State.OOMKilled}} exit={{.State.ExitCode}}' $LOAD
  docker rm -f $LOAD >/dev/null
  on_server "docker inspect -f 'server: oom={{.State.OOMKilled}} running={{.State.Running}}' $SRV"
}

fanout() { # fanout <test> <channels> <rates>
  for rate in $3; do
    run=1
    while [ "$run" -le "$RUNS" ]; do
      echo "=== $1: $CONNS subscribers, $2 channel(s), $rate msg/s each, run $run of $RUNS"
      start
      subscriptions=1
      [ "$1" = B ] && subscriptions=$SUBSCRIPTIONS
      load "$1" "$run" -c "$CONNS" --channels "$2" --subscriptions "$subscriptions" \
        --rate "$rate" --duration "$DURATION"
      if await_log "^publishing"; then
        sleep $((DURATION / 3))
        # Both samples cover the same two seconds in the middle of the run.
        sh "$HERE/cpu-busy.sh" "$LOAD_CPUS" >"$OUT/.load-busy.$$" &
        busy=$(server_busy)
        wait
        record cpu "$1" "$run" "\"rate\":$rate,\"server_busy_pct\":${busy:-0},\"load_busy_pct\":$(cat "$OUT/.load-busy.$$")"
        rm -f "$OUT/.load-busy.$$"
      fi
      finish
      run=$((run + 1))
    done
  done
}

echo "##### $LABEL ($IMAGE), server on CPU $SERVER_CPUS, generator on CPU $LOAD_CPUS"
digest=$(on_server "docker image inspect -f '{{index .RepoDigests 0}}' $IMAGE 2>/dev/null")
record meta - - "\"image\":\"$IMAGE\",\"digest\":\"$digest\",\"options\":\"$SERVER_OPTS\",\"server_cpus\":\"$SERVER_CPUS\",\"load_cpus\":\"$LOAD_CPUS\",\"memory_limit\":\"$MEM\",\"two_machines\":$([ -n "$SERVER_SSH" ] && echo true || echo false),\"date\":\"$(date -u +%Y-%m-%dT%H:%M:%SZ)\""

for t in $TESTS; do
  case "$t" in
    A)
      run=1
      while [ "$run" -le "$RUNS" ]; do
        echo "=== A: $IDLE_CONNS idle subscribed connections, run $run of $RUNS"
        start
        idle=$(rss_kb)
        load A "$run" -c "$IDLE_CONNS" --channels 100 --rate 0 --duration 20
        if await_log "holding"; then
          sleep 8
          record memory A "$run" "\"connections\":$IDLE_CONNS,\"idle_kb\":$idle,\"held_kb\":$(rss_kb),\"cgroup_held_kb\":$(cgroup_kb),\"alive\":$(on_server "docker inspect -f '{{.State.Running}}' $SRV")"
        fi
        finish
        run=$((run + 1))
      done ;;
    B) fanout B 100 "$B_RATES" ;;
    C) fanout C 1 "$C_RATES" ;;
    *) echo "unknown test $t" >&2; exit 1 ;;
  esac
done
echo "results appended to $RESULTS"
