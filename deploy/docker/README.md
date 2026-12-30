# Local NATS cluster for chaoslab

This directory starts a disposable 3-node NATS cluster (`nats-server` v2.15.4)
on loopback ports `14222`, `14223`, and `14224` (node-1 monitoring on `18222`).
It is intended for local cluster-topology, routing, queue-group and micro
discovery tests without touching a shared development cluster.

All compose files accept `NATS_IMAGE` (default `nats:2.15.4`) so the same
scenarios can run against another locally available NATS server version. For
example, with PowerShell:

```powershell
$env:NATS_IMAGE = "nats:2.11.17-alpine"
docker compose -f deploy/docker/docker-compose.yml up -d
go run ./cmd/chaos run --scenario cluster-smoke --seed 1 `
  --cluster-urls nats://127.0.0.1:14222,nats://127.0.0.1:14223,nats://127.0.0.1:14224
docker compose -f deploy/docker/docker-compose.yml down -v
Remove-Item Env:NATS_IMAGE
```

Verified version matrix (ADR-CL-046/051):

- `nats:2.15.4` (default): all cluster/TLS/gateway/rotation/fault scenarios.
- `nats:2.11.17-alpine`: `cluster-smoke` (72 calls PASS) and `cluster-tls-leaf`
  (16 calls PASS).
- `nats:2.10.22`: `cluster-smoke` (72 PASS), `cluster-tls-leaf` (16 PASS),
  `cluster-gateway` (16 PASS), `cluster-tls-gateway` (16 PASS), and
  `cluster-cert-rotation` (16 PASS).
- `nats:2.12.15`: `cluster-smoke` (72 PASS), `cluster-tls-leaf` (16 PASS),
  `cluster-gateway` (16 PASS), `cluster-tls-gateway` (16 PASS), and
  `cluster-cert-rotation` (16 PASS).
- `nats:2.9.25`: `cluster-smoke` (72 PASS), `cluster-gateway` (16 PASS),
  `cluster-tls-gateway` (16 PASS), `cluster-cert-rotation` (16 PASS);
  `cluster-tls-leaf` FAILs because 2.9 detects a leafnode loop when one leaf
  connects to three remote hubs in the same cluster (version boundary).
- `nats:2.14.11`: all five scenarios pass (`cluster-smoke` 72, TLS leaf 16,
  gateway 16, TLS gateway 16, cert-rotation 16).
- `nats:2.8.4`: `cluster-tls-leaf` (16), `cluster-gateway` (16),
  `cluster-tls-gateway` (16), `cluster-cert-rotation` (16) PASS;
  `cluster-smoke` cannot start node-2 because 2.8 rejects duration suffixes in
  `nats-2.conf` (`lame_duck_grace_period: 500ms`), recorded as a version/config
  boundary.

Cross-version `headers` / `max_payload` probe (`cmd/versionprobe`, script
runs every listed image against the disposable 3-node compose cluster):

```powershell
pwsh -NoProfile -File deploy/docker/version-matrix.ps1
```

For all seven tested images (`2.8.4`, `2.9.25`, `2.10.22`, `2.11.17-alpine`,
`2.12.15`, `2.14.11`, `2.15.4`) the default server reports `max_payload =
1048576`, `headers = true`; header roundtrip, no-responders status mapping
(`nats: no responders available for request`), local oversize rejection
(`nats: maximum payload exceeded`) with the connection left alive, and raw
oversize rejection (`-ERR 'Maximum Payload Violation'` followed by connection
close) all behaved identically. No version difference was observed with the
default `max_payload`; custom `max_payload` reload behavior is covered by
`cluster-reload` only on `2.15.4`.

A resource-constrained override (`docker-compose.resources.yml`) applies
`mem_limit: 64m`, `cpus: 0.25`, `pids_limit: 64`, and `ulimit nofile 1024` to
the three NATS nodes:

```sh
docker compose -f deploy/docker/docker-compose.yml \
  -f deploy/docker/docker-compose.resources.yml up -d
go run ./cmd/chaos run --scenario cluster-smoke --seed 1 \
  --cluster-urls nats://127.0.0.1:14222,nats://127.0.0.1:14223,nats://127.0.0.1:14224
docker compose -f deploy/docker/docker-compose.yml \
  -f deploy/docker/docker-compose.resources.yml down -v
```

`docker-compose.strict.yml` parameterizes stricter failure limits via
`STRICT_MEM_LIMIT`, `STRICT_CPUS`, `STRICT_PIDS_LIMIT`, and `STRICT_NOFILE`
(defaults `32m`/`0.1`/`32`/`64`). Verified matrix (cluster-smoke, 72 calls):

| Case | Limits | Result |
| --- | --- | --- |
| strict combined | 32m / 0.1 CPU / 32 pids / 64 nofile | PASS |
| tight memory | 6m (Docker minimum) / 0.25 / 64 / 1024 | PASS |
| tight pids | 64m / 0.25 / 8 pids / 1024 | PASS |
| pids exhaustion | 64m / 0.25 / 4 pids / 1024 | FAIL startup: Go runtime cannot create thread, container exits (2) |
| tight nofile | 64m / 0.25 / 64 / 32 nofile | PASS |
| nofile exhaustion | 64m / 0.25 / 64 / 8 or 16 nofile | FAIL container init: `too many open files` (runc) |
| CPU starvation | 64m / 0.01 CPU / 64 / 1024 | PASS, wall 4.9s vs 3.6s baseline |

Docker rejects memory below 6MB, but a 6MB-limited node can be OOM-killed by
holding a stalled raw subscriber while publishing 64KiB messages:

```sh
$env:STRICT_MEM_LIMIT = "6m"
docker compose -f deploy/docker/docker-compose.yml \
  -f deploy/docker/docker-compose.strict.yml up -d
go run deploy/docker/oom_flood.go
docker inspect chaoslab-nats-1 --format '{{.State.OOMKilled}} {{.State.ExitCode}}'
# prints: true 137; then restart and smoke:
docker start chaoslab-nats-1
go run ./cmd/chaos run --scenario cluster-smoke --seed 1 \
  --cluster-urls nats://127.0.0.1:14222,nats://127.0.0.1:14223,nats://127.0.0.1:14224
docker compose -f deploy/docker/docker-compose.yml \
  -f deploy/docker/docker-compose.strict.yml down -v
```

The flood stopped after ~427 published 64KiB messages; `chaoslab-nats-1` was
`OOMKilled=true exit=137`, and after `docker start` the cluster-smoke check
passed 72 calls again. More extreme CPU-starvation failure semantics remain
unverified.

Process-level fd exhaustion (`docker-compose.process-limits.yml`, used with
`NATS_IMAGE=nats:2.15.4-alpine` because the default scratch image has no
`/bin/sh`) applies `ulimit -n` inside the container before `exec nats-server`:

```sh
$env:NATS_IMAGE = "nats:2.15.4-alpine"
$env:NATS_PROC_NOFILE = "16"
docker compose -f deploy/docker/docker-compose.yml \
  -f deploy/docker/docker-compose.process-limits.yml up -d
```

- `NATS_PROC_NOFILE=16`: all three containers start, but NATS logs
  `accept tcp [::]:6222: accept4: too many open files` and `cluster-smoke`
  fails to connect (`read: i/o timeout`); exit 2.
- `NATS_PROC_NOFILE=24`: `cluster-smoke` 72 calls PASS; 32 also starts cleanly.
- Scratch image entrypoint `/nats-server` cannot be wrapped with `/bin/sh`;
  use the alpine image for process-limit runs.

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

`cluster-link-faults` uses the same three sidecars and node-2-only `eth0`
faults:

```sh
go run ./cmd/chaos run --scenario cluster-link-faults --seed 1 \
  --cluster-urls nats://127.0.0.1:14222,nats://127.0.0.1:14223,nats://127.0.0.1:14224 \
  --cluster-net-containers chaoslab-net-1,chaoslab-net-2,chaoslab-net-3
```

Besides per-link `netem delay 60ms 10ms loss 2% reorder 10%` and
`tbf rate 128kbit`, it applies a route-port-only filter on node-2 egress:
`tc qdisc replace ... root handle 1: prio bands 3 priomap 0 ...` plus `u32`
filters matching TCP source/destination port `6222` to `netem loss 100%`.
The explicit all-zero priomap keeps unmatched traffic on band `1:1`; the
default prio map would send priority 0 to the second band and drop client
traffic too. While filtered, calls from the pinned node-1 client to the
node-2-only `/gw/GwEcho` service fail cleanly (4 `deadline_exceeded` observed)
while a separate client pinned directly to node-2 succeeds 4/4 on client port
`4222` (`direct_delta=4`); removing the qdisc restores cross-node calls.
The scenario records `route-partition` for this window and asserts both
`route-port-only-isolation` and `route-port-only-recovery` cluster checks.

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
flags as `cluster-reload`. It also checks that a wrong password is rejected
without echoing credentials and that the `nosub` user (no response-pool
subscribe permission) fails `NewTransport` with `permission_denied`.

TLS cluster + leafnode profile (generates ignored dev certs in `certs/`):

```sh
pwsh -File deploy/docker/gen-certs.ps1
docker compose -f deploy/docker/docker-compose.tls-leaf.yml up -d
go run ./cmd/chaos run --scenario cluster-tls-leaf --seed 1 \
  --cluster-urls tls://127.0.0.1:24222,tls://127.0.0.1:24223,tls://127.0.0.1:24224,tls://127.0.0.1:24225 \
  --cluster-ca deploy/docker/certs/ca.crt
docker compose -f deploy/docker/docker-compose.tls-leaf.yml down -v
```

TLS gateway + mTLS profile (reuses `certs/client.crt` and `certs/client.key`
generated by `gen-certs.ps1`; client listeners and gateway links require a
certificate):

```sh
pwsh -File deploy/docker/gen-certs.ps1
docker compose -f deploy/docker/docker-compose.tls-gateway.yml up -d
go run ./cmd/chaos run --scenario cluster-tls-gateway --seed 1 \
  --cluster-urls tls://127.0.0.1:44222,tls://127.0.0.1:44223,tls://127.0.0.1:44224,tls://127.0.0.1:44225 \
  --cluster-ca deploy/docker/certs/ca.crt \
  --cluster-cert deploy/docker/certs/client.crt \
  --cluster-key deploy/docker/certs/client.key
docker compose -f deploy/docker/docker-compose.tls-gateway.yml down -v
```

The scenario first verifies that a connection with the CA but no client
certificate is rejected and that a client without the cluster CA fails server
certificate verification, then mounts `/gw/GwEcho` on B1 and verifies mTLS
gateway calls in both directions plus `$SRV.PING` through the monitor.

Leaf certificate rotation reuses the same compose file and dev certificates
(`ca.key` must be next to `ca.crt`; the scenario backs up and restores the
server/client leaf files in `certs/`):

```sh
docker compose -f deploy/docker/docker-compose.tls-gateway.yml up -d
go run ./cmd/chaos run --scenario cluster-cert-rotation --seed 1 \
  --cluster-urls tls://127.0.0.1:44222,tls://127.0.0.1:44223,tls://127.0.0.1:44224,tls://127.0.0.1:44225 \
  --cluster-ca deploy/docker/certs/ca.crt \
  --cluster-cert deploy/docker/certs/client.crt \
  --cluster-key deploy/docker/certs/client.key \
  --cluster-containers chaoslab-tls-gw-a1,chaoslab-tls-gw-a2,chaoslab-tls-gw-b1,chaoslab-tls-gw-b2
docker compose -f deploy/docker/docker-compose.tls-gateway.yml down -v
```

The scenario first generates new server/client leaf certificates under the
same CA, sends SIGHUP to all four nodes, checks the presented server
certificate serial changed on both clusters, and verifies gateway calls in
both directions with the new leaf certificates. It then generates a brand new
CA plus server/client certificates signed by it, reloads all four nodes again,
checks the new server serial on both clusters, rejects a connection using the
old CA/client pair, verifies gateway calls and `$SRV.PING` with the new CA, and
restores all original certificate files afterwards.

Also available: `docker-compose.gateway.yml` with `cluster-gateway` /
`cluster-gateway-faults`, the `netshoot` sidecars in `docker-compose.yml` with
`cluster-link-faults`, and the TLS leafnode compose file with
`cluster-leaf-faults`. Still not wired into a generic Docker cluster fault
backend: physical cross-host WAN, extreme CPU-starvation failure semantics,
and 4h+ soak.

For a Linux netns + veth WAN-shaped cluster without root or Docker, run from
WSL2: `bash deploy/wsl/netns-wan.sh` (three NATS nodes and the chaoslab client
in separate network namespaces connected by a bridge, with `tc netem`
20ms +/- 5ms one-way delay per host; it writes
`artifacts/cluster-smoke-netns-wan`). This is a local network-namespace WAN
emulation, not a physical multi-host WAN.

Route-port-only selective isolation is also verified in the same netns lab:
`bash deploy/wsl/netns-route-port.sh` applies `tc prio` + `u32` filters on
`wan-s2` egress matching only TCP source/destination port `6222` (route) and
sends those packets to `netem loss 100%`, leaving port `4222` untouched. It
runs `cmd/routeprobe` from the client namespace: a direct request to
`wan-s2:4222` succeeds (`pong`) while a request through `wan-s1:4222` (which
would need the route to `wan-s2`) fails with `no responders available for
request`; output is `artifacts/netns-route-port.json`.
Run destructive tests only against disposable local containers, never against a
shared context such as `sys.dev` or `veas.dev`.
