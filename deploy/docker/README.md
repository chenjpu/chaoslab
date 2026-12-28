# Local NATS cluster for chaoslab

This directory starts a disposable 3-node NATS cluster (`nats-server` v2.15.4)
on loopback ports `14222`, `14223`, and `14224` (node-1 monitoring on `18222`).
It is intended for local cluster-topology, routing, queue-group and micro
discovery tests without touching a shared development cluster.

Start and stop:

```sh
docker compose -f deploy/docker/docker-compose.yml up -d
docker compose -f deploy/docker/docker-compose.yml ps
docker compose -f deploy/docker/docker-compose.yml down -v
```

Run the external cluster smoke scenario:

```sh
go run ./cmd/chaos run --scenario cluster-smoke --seed 1 \
  --cluster-urls nats://127.0.0.1:14222,nats://127.0.0.1:14223,nats://127.0.0.1:14224
```

`cluster-smoke` connects the shared client and monitor to every URL, pins the
primary mount to the first URL and the replica mount to the second URL, and
checks cross-node RPC shapes, queue-group distribution, `$SRV.PING/INFO/STATS`
and final STATS/metrics reconciliation. It does not start a local
`nats-server`, does not use the loopback fault proxy, and does not accept
`--faults` or `--frame-faults`.

`cluster-faults` uses the disposable containers (stable names `chaoslab-nats-1/2/3`
from `container_name`) to exercise node kill, graceful stop and primary node
failover:

```sh
go run ./cmd/chaos run --scenario cluster-faults --seed 1 \
  --cluster-urls nats://127.0.0.1:14222,nats://127.0.0.1:14223,nats://127.0.0.1:14224 \
  --cluster-containers chaoslab-nats-1,chaoslab-nats-2,chaoslab-nats-3
```

It kills, gracefully stops, and lame-ducks (SIGUSR2; node-2 config uses a
500ms grace period and 30s duration) the replica container (primary keeps
serving, then replica rejoins the queue group after restart), then gracefully
stops the primary container (non-replicated calls become `unavailable`,
replicated calls fail over to the replica, restart restores routing and micro
discovery). Each down/restart period is recorded as an `nats-kill`/`nats-stop`
fault window.

The compose file also starts `chaoslab-net-1/2/3` (`nicolaka/netshoot:v0.13`)
sidecars that share each NATS node's network namespace and provide `tc` for
`cluster-network-faults`:

```sh
go run ./cmd/chaos run --scenario cluster-network-faults --seed 1 \
  --cluster-urls nats://127.0.0.1:14222,nats://127.0.0.1:14223,nats://127.0.0.1:14224 \
  --cluster-net-containers chaoslab-net-1,chaoslab-net-2,chaoslab-net-3
```

`cluster-network-faults` disconnects node-2 from the Docker network to
exercise route/client isolation (clean deadline/unavailable errors on stale
queue selection, zero replica traffic, non-replicated node-1 calls succeed),
reconnects and verifies queue-group recovery, then applies `tc netem delay
80ms 10ms loss 2%` on all three namespaces and verifies successful high-latency
calls plus low-latency recovery after qdisc removal.

`cluster-reload` edits the mounted host config (`--cluster-configs`), sends
SIGHUP and verifies lowered `max_payload` rejects a 96 KiB request, then
restores the original config and verifies the request succeeds:

```sh
go run ./cmd/chaos run --scenario cluster-reload --seed 1 \
  --cluster-urls nats://127.0.0.1:14222,nats://127.0.0.1:14223,nats://127.0.0.1:14224 \
  --cluster-containers chaoslab-nats-1,chaoslab-nats-2,chaoslab-nats-3 \
  --cluster-configs deploy/docker/nats-1.conf,deploy/docker/nats-2.conf,deploy/docker/nats-3.conf
```

`cluster-auth` uses the `limited` user in `nats-1.conf` (`no_auth_user:
harness` keeps harness clients unauthenticated) to verify publish permissions
and password rotation across SIGHUP reloads with the same `--cluster-configs`
flags as `cluster-reload`.

TLS cluster + leafnode profile (generates ignored dev certs in `certs/`):

```sh
pwsh -File deploy/docker/gen-certs.ps1
docker compose -f deploy/docker/docker-compose.tls-leaf.yml up -d
go run ./cmd/chaos run --scenario cluster-tls-leaf --seed 1 \
  --cluster-urls tls://127.0.0.1:24222,tls://127.0.0.1:24223,tls://127.0.0.1:24224,tls://127.0.0.1:24225 \
  --cluster-ca deploy/docker/certs/ca.crt
docker compose -f deploy/docker/docker-compose.tls-leaf.yml down -v
```

Still not wired into a cluster fault backend: route-port-only filtering,
per-link netem, gateway, and long soak.
Run destructive tests only against disposable local containers, never against a
shared context such as `sys.dev` or `veas.dev`.
