#!/bin/sh
# Usage: compare.sh <tickcast|centrifugo|sockudo|soketi>
#
# BENCH_DIR (default /tmp/tickcast-bench) must hold the Linux `tickcast` and
# `tickcast-bench` binaries. MEM sets the server memory limit (default 1g),
# IDLE_CONNS the size of the idle-connection test (default 30000).
#
# Runs one server in a container limited to 1 CPU / 1 GB and loads it from a
# second container (2 CPU / 3 GB) that shares its network namespace.
T=$1
D=${BENCH_DIR:-/tmp/tickcast-bench}
SRV=tcb-srv
LOAD=tcb-load
IDLE_CONNS=${IDLE_CONNS:-30000}

case "$T" in
  tickcast)
    set -- -v "$D":/b:ro debian:bookworm-slim /b/tickcast --dev --listen 127.0.0.1:8080
    BARGS="--protocol tickcast --server http://127.0.0.1:8080" ;;
  centrifugo)
    set -- -e CENTRIFUGO_CLIENT_ALLOW_ANONYMOUS_CONNECT_WITHOUT_TOKEN=true \
      -e CENTRIFUGO_CHANNEL_WITHOUT_NAMESPACE_ALLOW_SUBSCRIBE_FOR_CLIENT=true \
      -e CENTRIFUGO_CHANNEL_WITHOUT_NAMESPACE_ALLOW_SUBSCRIBE_FOR_ANONYMOUS=true \
      -e CENTRIFUGO_HTTP_API_KEY=benchkey centrifugo/centrifugo:v6 centrifugo
    BARGS="--protocol centrifugo --server http://127.0.0.1:8000 --api-key benchkey" ;;
  sockudo)
    set -- sockudo/sockudo:5.2.0
    BARGS="--protocol pusher --server http://127.0.0.1:6001" ;;
  soketi)
    set -- quay.io/soketi/soketi:latest
    BARGS="--protocol pusher --server http://127.0.0.1:6001" ;;
  *) echo "unknown target $T"; exit 1 ;;
esac

cleanup() { docker rm -f $SRV $LOAD >/dev/null 2>&1; }
trap cleanup EXIT
cleanup

start() {
  docker rm -f $SRV >/dev/null 2>&1
  docker run -d --name $SRV --cpus 1 --memory ${MEM:-1g} --memory-swap ${MEM:-1g} \
    --ulimit nofile=200000:200000 --sysctl "net.ipv4.ip_local_port_range=1024 65535" \
    "$@" >/dev/null || exit 1
  sleep 5
}
start "$@"

mem() {
  rss=0
  for p in $(docker top $SRV -o pid 2>/dev/null | tail -n +2); do
    r=$(awk '/VmRSS/ {print $2}' /proc/$p/status 2>/dev/null)
    rss=$((rss + ${r:-0}))
  done
  echo "rss_kb=$rss cgroup=$(docker stats --no-stream --format '{{.MemUsage}}' $SRV | cut -d/ -f1)"
}
load() {
  docker run -d --name $LOAD --network container:$SRV --cpus 2 --memory 3g --memory-swap 3g \
    --ulimit nofile=200000:200000 -v "$D":/b:ro debian:bookworm-slim \
    timeout 240 /b/tickcast-bench $BARGS "$@" >/dev/null
}
finish() {
  docker wait $LOAD >/dev/null
  docker logs $LOAD 2>&1 | grep -v "^$"
  docker inspect -f 'load: oom={{.State.OOMKilled}} exit={{.State.ExitCode}}' $LOAD
  docker rm -f $LOAD >/dev/null
  docker inspect -f 'server: oom={{.State.OOMKilled}} running={{.State.Running}}' $SRV
}

echo "##### $T"
echo "idle: $(mem)"

echo "=== A: $IDLE_CONNS idle subscribed connections"
load -c "$IDLE_CONNS" --channels 100 --rate 0 --duration 20
i=0
while [ $i -lt 200 ]; do
  docker logs $LOAD 2>&1 | grep -q "holding" && break
  [ "$(docker inspect -f '{{.State.Running}}' $LOAD)" = "false" ] && break
  sleep 1; i=$((i + 1))
done
sleep 8
echo "held: $(mem)"
finish
sleep 3
echo "after close: $(mem)"

start "$@"
echo "=== B: 10000 subscribers, 100 channels, 5 msg/s each (50k deliveries/s)"
load -c 10000 --channels 100 --rate 5 --duration 15
sleep 14
echo "cpu mid-run: $(docker stats --no-stream --format '{{.Name}}={{.CPUPerc}}' $SRV $LOAD | tr '\n' ' ')"
finish

start "$@"
echo "=== C: 10000 subscribers, 1 channel, 20 msg/s (200k deliveries/s)"
load -c 10000 --channels 1 --rate 20 --duration 15
sleep 14
echo "cpu mid-run: $(docker stats --no-stream --format '{{.Name}}={{.CPUPerc}}' $SRV $LOAD | tr '\n' ' ')"
finish
echo "final: $(mem)"
