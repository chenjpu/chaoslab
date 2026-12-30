# Local NATS cluster for chaoslab

This directory starts a disposable 3-node NATS cluster (`nats-server` v2.15.4)
on loopback ports `14222`, `14223`, and `14224` (node-1 monitoring on `18222`).
It is intended for local cluster-topology, routing, queue-group and micro
discovery tests without touching a shared development cluster.

All compose files accept `NATS_IMAGE` (default `nats:2.15.4`) so the same
scenarios can run against another locally available NATS server version. For
example, with PowerShell:

```powershell
$env:NATS_IMAGE = "nats:2.14.11"
docker compose -f deploy/docker/docker-compose.yml up -d
go run ./cmd/chaos run --scenario cluster-smoke --seed 1 `
  --cluster-urls nats://127.0.0.1:14222,nats://127.0.0.1:14223,nats://127.0.0.1:14224
docker compose -f deploy/docker/docker-compose.yml down -v
Remove-Item Env:NATS_IMAGE
```

Active support matrix is the recent N-2 lines (ADR-CL-064):

- `nats:2.15.4` (default, N): all cluster/TLS/gateway/rotation/fault scenarios.
- `nats:2.14.11` (N-1): all five core scenarios pass (`cluster-smoke` 72,
  TLS leaf 16, gateway 16, TLS gateway 16, cert-rotation 16).
- `nats:2.12.15` (N-2; NATS skipped release 2.13, so the previous line before
  2.14 is 2.12): all five core scenarios pass (same call counts).

Older `2.8.4`-`2.11.17` versions were part of earlier compatibility sweeps
(ADR-CL-046/051/057/058/060) and are not in the active matrix or default probe
script; 2.8.4 `cluster-smoke` duration parsing and 2.9.25 leafnode loop stay as
historical boundaries and are no longer maintenance targets.

Cross-version `headers` / `max_payload` probe (`cmd/versionprobe`, script
runs every listed image against the disposable 3-node compose cluster):

```powershell
pwsh -NoProfile -File deploy/docker/version-matrix.ps1
```

For the three active N-2 images (`2.12.15`, `2.14.11`, `2.15.4`) the default
server reports `max_payload = 1048576`, `headers = true`; header roundtrip,
no-responders status mapping (`nats: no responders available for request`),
local oversize rejection (`nats: maximum payload exceeded`) with the
connection left alive, and raw oversize rejection (`-ERR 'Maximum Payload
Violation'` followed by connection close) behaved identically. No version
difference was observed with the default `max_payload`. Pass `-Images`
explicitly to probe older or newer tags outside the default matrix.

Custom `max_payload` SIGHUP reload is verified on all three N-2 images with
`cluster-reload` (same compose file, `--seed 1` and `--seed 2`):

```powershell
foreach ($image in "nats:2.12.15", "nats:2.14.11", "nats:2.15.4") {
  $env:NATS_IMAGE = $image
  docker compose -f deploy/docker/docker-compose.yml up -d
  Start-Sleep -Seconds 2
  go run ./cmd/chaos run --scenario cluster-reload --seed 1 `
    --cluster-urls nats://127.0.0.1:14222,nats://127.0.0.1:14223,nats://127.0.0.1:14224 `
    --cluster-containers chaoslab-nats-1,chaoslab-nats-2,chaoslab-nats-3 `
    --cluster-configs deploy/docker/nats-1.conf,deploy/docker/nats-2.conf,deploy/docker/nats-3.conf
  docker compose -f deploy/docker/docker-compose.yml down -v
  Remove-Item Env:NATS_IMAGE
}
```

All six runs (3 versions x seed1/seed2) are 4 calls, 3 `cluster-check`s PASS,
strict/lenient PASS and known-boundaries=0: baseline 96 KiB succeeds, SIGHUP
with `max_payload: 65536` logs `max_payload = 65536`, small calls succeed,
96 KiB is rejected with `unavailable` (`NATS connection closed`), and after
restoring the config a fresh connection sends 96 KiB successfully. The
`max-payload` fault window is about 1s on every version.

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
| Below CPU floor via `cpus` | 64m / `cpus: 0.001` / 64 / 1024 | FAIL container init: cgroup `cpu.max` invalid argument (the `cpus` shorthand floor is 0.01 CPU) |
| 0.001 CPU hard quota | `docker-compose.cpu-quota.yml`: `cpu_period=1000000`, `cpu_quota=1000` (0.001 CPU) | Containers Up, but `cluster-smoke` setup fails exit 2 with 0 calls (`dial tcp ...:4222: i/o timeout` or handshake EOF); after `docker update --cpu-period=1000000 --cpu-quota=10000` (0.01 CPU) same containers recover 72 calls PASS, wall 4.7s |
| Extreme CPU starvation, 1 burner/node | 0.01 CPU + one in-cgroup shell busy loop per node (alpine image) | 72 calls PASS, wall 42.4s, avg 413.2ms / max 1299.6ms; recovery after killing burners 72 calls PASS, wall 5.3s |
| Extreme CPU starvation, 2 burners/node | 0.01 CPU + two in-cgroup shell busy loops per node (alpine image) | 61 ok + 11 `deadline_exceeded` (2s timeout), wall 94.5s, strict/lenient 13 findings expected (no fault window); kill burners -> 72 calls PASS, wall 5.9s |
| Host CFS scheduler starvation | `docker-compose.scheduler-starvation.yml`: NATS on CPU 0 with `cpu_shares=2`; stress container on CPU 0 with `cpu_shares=262144` | `cluster-smoke` setup fails exit 2 with 0 calls (`dial tcp ...:4222: i/o timeout`); `docker rm -f chaoslab-cpu-stress` -> same containers recover 72 calls PASS, wall 3.5s |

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
passed 72 calls again.

The Docker `cpus` shorthand rejects values below 0.01 CPU (`STRICT_CPUS=0.001`
fails container init with `cpu.max: invalid argument`). A lower hard quota is
still possible with explicit `cpu_period`/`cpu_quota` in
`docker-compose.cpu-quota.yml` (default period 1000000us, quota 1000us = 0.001
CPU; use it with the base compose file because strict.yml sets NanoCPUs, which
conflicts with CPU period). At 0.001 CPU the three containers stay Up but
cannot serve cluster setup: `cluster-smoke --call-timeout 1s` exits 2 with 0
calls on `dial tcp ...:4222: i/o timeout`, and a second run after an 8s wait
exits 2 on `connect chaos-mount-replica ...: EOF`. Raising the quota on the
same containers restores service:

```powershell
docker compose -f deploy/docker/docker-compose.yml `
  -f deploy/docker/docker-compose.cpu-quota.yml up -d
# ...run the failing cluster-smoke, then raise quota to 0.01 CPU:
docker update --cpu-period=1000000 --cpu-quota=10000 chaoslab-nats-1 chaoslab-nats-2 chaoslab-nats-3
# ...cluster-smoke --call-timeout 2s -> 72 calls PASS, wall 4.7s
docker compose -f deploy/docker/docker-compose.yml `
  -f deploy/docker/docker-compose.cpu-quota.yml down -v
```

To push beyond an idle 0.01-CPU container, run the alpine image
(`nats:2.15.4-alpine`, has `/bin/sh`) and start CPU busy loops inside the same
container cgroup so they share the 0.01-CPU quota with `nats-server`:

```powershell
$env:NATS_IMAGE = "nats:2.15.4-alpine"
$env:STRICT_MEM_LIMIT = "64m"; $env:STRICT_CPUS = "0.01"
$env:STRICT_PIDS_LIMIT = "64"; $env:STRICT_NOFILE = "1024"
docker compose -f deploy/docker/docker-compose.yml `
  -f deploy/docker/docker-compose.strict.yml up -d
# one burner per node (repeat with burn1/burn2 for two burners per node):
docker exec -d chaoslab-nats-1 sh -c 'echo $$ >/tmp/burn.pid; while :; do :; done'
# ...same for nats-2/nats-3, then run cluster-smoke --call-timeout 2s...
docker exec chaoslab-nats-1 sh -c 'kill $(cat /tmp/burn.pid)'
```

With one burner per node all 72 calls still pass (wall 42.4s vs 5.3s recovery,
average 413ms, max 1300ms). With two burners per node most calls hit the 2s
call timeout (`61 ok + 11 deadline_exceeded`, wall 94.5s); strict/lenient
report the expected `deadline_exceeded`/`micro-check` findings because the run
has no injected fault window, while NATS stays alive and killing the burners
restores 72/72 calls in 5.9s. The minimum hard quota reachable this way is
0.001 CPU (kernel quota floor 1ms with 1s period).

Host CFS scheduler starvation (no hard quota) uses
`docker-compose.scheduler-starvation.yml` to pin the three NATS nodes to CPU 0
with `cpu_shares=2`, then starts a maximum-weight CPU loop on CPU 0 after NATS
is ready:

```powershell
docker compose -f deploy/docker/docker-compose.yml `
  -f deploy/docker/docker-compose.scheduler-starvation.yml up -d
docker run -d --name chaoslab-cpu-stress --cpuset-cpus=0 `
  --cpu-shares=262144 --entrypoint sh nats:2.15.4-alpine `
  -c 'while :; do :; done'
# cluster-smoke --call-timeout 1s -> exit 2, 0 calls: dial tcp ...:4222: i/o timeout
docker rm -f chaoslab-cpu-stress
# cluster-smoke --call-timeout 2s -> 72 calls PASS, wall 3.5s
docker compose -f deploy/docker/docker-compose.yml `
  -f deploy/docker/docker-compose.scheduler-starvation.yml down -v
```

Quotas below 0.001 CPU and non-Docker host-kernel scheduler starvation remain
outside the testable Docker/cgroup surface.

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
backend: physical cross-host WAN and 4h+ soak.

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
