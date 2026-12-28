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

Destructive fault injection (container stop/start, route partition, netem,
reload, lame-duck) is intentionally not wired into `cluster-smoke` yet; those
need a separate cluster fault backend and should only run against disposable
local containers, never against a shared context such as `sys.dev` or
`veas.dev`.
