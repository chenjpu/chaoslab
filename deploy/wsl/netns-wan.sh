#!/usr/bin/env bash
# Local WAN-shaped NATS cluster using Linux network namespaces and veth/tc.
# Runs entirely inside an unprivileged user+mount+net namespace (no sudo).
# Usage: bash deploy/wsl/netns-wan.sh
set -euo pipefail

if [ "${1:-}" != "--inner" ]; then
  if [ ! -f go.mod ] || [ ! -d cmd/chaos ]; then
    echo "run from the chaoslab repository root" >&2
    exit 2
  fi
  exec unshare -rnm bash "$0" --inner
fi

ROOT=$(pwd)
NATS_BIN=${CHAOS_NATS_SERVER:-$(command -v nats-server || true)}
if [ -z "$NATS_BIN" ] || [ ! -x "$NATS_BIN" ]; then
  echo "nats-server binary not found; set CHAOS_NATS_SERVER" >&2
  exit 2
fi
WORK=$(mktemp -d /tmp/chaoslab-netns-wan.XXXXXX)
PIDS=()
cleanup() {
  for pid in "${PIDS[@]:-}"; do
    kill "$pid" 2>/dev/null || true
  done
  wait 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT

mount -t tmpfs tmpfs /run
mkdir -p /run/netns

# Four namespaces: three NATS cluster nodes and one client/harness node.
for ns in wan-s1 wan-s2 wan-s3 wan-c; do
  ip netns add "$ns"
  ip -n "$ns" link set lo up
done

# A bridge in the root namespace connects the four simulated hosts.
ip link add br-wan type bridge
ip link set br-wan up
ip addr add 10.10.0.1/24 dev br-wan

attach() {
  ns=$1
  host=$2
  ip=$3
  ip link add "veth-$host" type veth peer name eth0
  ip link set "veth-$host" master br-wan
  ip link set "veth-$host" up
  ip link set eth0 netns "$ns"
  ip -n "$ns" addr add "$ip/24" dev eth0
  ip -n "$ns" link set eth0 up
}

attach wan-s1 s1 10.10.0.11
attach wan-s2 s2 10.10.0.12
attach wan-s3 s3 10.10.0.13
attach wan-c  c  10.10.0.21

# WAN-ish egress shaping on every simulated host: 20ms +/- 5ms one-way delay
# (about 40ms RTT) plus small reorder; override with WAN_LOSS / WAN_RATE.
WAN_DELAY=${WAN_DELAY:-20ms}
WAN_JITTER=${WAN_JITTER:-5ms}
WAN_LOSS=${WAN_LOSS:-0%}
for ns in wan-s1 wan-s2 wan-s3 wan-c; do
  ip netns exec "$ns" tc qdisc add dev eth0 root netem \
    delay "$WAN_DELAY" "$WAN_JITTER" loss "$WAN_LOSS"
done

for i in 1 2 3; do
  case $i in
    1) ip=10.10.0.11; other="10.10.0.12:6222 10.10.0.13:6222" ;;
    2) ip=10.10.0.12; other="10.10.0.11:6222 10.10.0.13:6222" ;;
    3) ip=10.10.0.13; other="10.10.0.11:6222 10.10.0.12:6222" ;;
  esac
  route_lines=""
  for r in $other; do
    route_lines="${route_lines}    nats-route://${r}
"
  done
  cat > "$WORK/nats-$i.conf" <<EOF
server_name: wan-s$i
listen: 0.0.0.0:4222
cluster {
  name: wan
  listen: 0.0.0.0:6222
  routes: [
${route_lines}  ]
}
EOF
  ip netns exec "wan-s$i" "$NATS_BIN" -c "$WORK/nats-$i.conf" > "$WORK/nats-$i.log" 2>&1 &
  PIDS+=("$!")
done

# Wait for all three listeners (root namespace sees 10.10.0.11-13 directly).
for ip in 10.10.0.11 10.10.0.12 10.10.0.13; do
  ready=0
  for _ in $(seq 1 100); do
    if (echo >/dev/tcp/$ip/4222) >/dev/null 2>&1; then
      ready=1
      break
    fi
    sleep 0.05
  done
  if [ "$ready" -ne 1 ]; then
    echo "NATS node $ip did not become ready" >&2
    for i in 1 2 3; do
      echo "--- nats-$i.log ---" >&2
      cat "$WORK/nats-$i.log" >&2
    done
    exit 1
  fi
done

# Route convergence is quick on the bridge, but give the three routes a moment.
sleep 1

go build -o "$WORK/chaoslab" ./cmd/chaos
if [ -z "${OUT:-}" ]; then
  OUT="artifacts/cluster-smoke-netns-wan"
fi
rm -rf "$OUT"
ip netns exec wan-c "$WORK/chaoslab" run \
  --scenario cluster-smoke --seed 1 \
  --cluster-urls nats://10.10.0.11:4222,nats://10.10.0.12:4222,nats://10.10.0.13:4222 \
  --out "$OUT"
