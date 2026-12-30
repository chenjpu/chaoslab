#!/usr/bin/env bash
# Route-port-only selective isolation in a local netns lab (no root needed).
# Drops TCP source/destination port 6222 on wan-s2 only, leaving client port
# 4222 reachable, then verifies cross-node routing is blocked while a direct
# client request to wan-s2:4222 succeeds.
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
WORK=$(mktemp -d /tmp/chaoslab-route-port.XXXXXX)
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
for ns in wan-s1 wan-s2 wan-s3 wan-c; do
  ip netns add "$ns"
  ip -n "$ns" link set lo up
done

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
    exit 1
  fi
done
sleep 1

# Selective route-port filter on wan-s2 egress: drop only TCP packets whose
# source or destination port is 6222; port 4222 traffic is untouched.
ip netns exec wan-s2 bash -c '
set -e
# Map every default priority to band 1 (1:1) explicitly; the default priomap
# maps priority 0 to the second band, which would drop the 4222 replies too.
tc qdisc add dev eth0 root handle 1: prio bands 3 priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0
tc filter add dev eth0 parent 1: protocol ip prio 1 u32 match ip protocol 6 0xff match ip dport 6222 0xffff flowid 1:2
tc filter add dev eth0 parent 1: protocol ip prio 2 u32 match ip protocol 6 0xff match ip sport 6222 0xffff flowid 1:2
tc qdisc add dev eth0 parent 1:2 handle 20: netem loss 100%
'
sleep 1

go build -o "$WORK/routeprobe" ./cmd/routeprobe
if [ -z "${OUT:-}" ]; then
  OUT="artifacts/netns-route-port.json"
fi
mkdir -p "$(dirname "$OUT")"
if ! ip netns exec wan-c "$WORK/routeprobe" \
  --route-url nats://10.10.0.11:4222 \
  --direct-url nats://10.10.0.12:4222 \
  --out "$OUT"; then
  echo "route-port probe failed; tc stats:" >&2
  ip netns exec wan-s2 tc -s qdisc show dev eth0 >&2 || true
  ip netns exec wan-s2 tc -s filter show dev eth0 parent 1: >&2 || true
  echo "node logs:" >&2
  for i in 1 2 3; do
    echo "--- nats-$i.log ---" >&2
    cat "$WORK/nats-$i.log" >&2
  done
  exit 1
fi
