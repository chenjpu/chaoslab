// Copyright 2026 chenjpu
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package connectnats

import (
	"context"
	"fmt"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats"
	"github.com/nats-io/nats.go"

	"github.com/chenjpu/chaoslab/internal/model"
)

const (
	clusterSmokeWorkers  = 1
	clusterSmokeServices = 5
)

// setupCluster connects the harness directly to an existing NATS cluster.
// The client and monitor may use every URL; the primary mount pins the first
// URL and the replica mount pins the second (when present), so cross-node
// routing and queue-group distribution are exercised across real routes.
func (r *Runner) setupCluster(ctx context.Context) error {
	r.setPhase("setup")
	if err := ctx.Err(); err != nil {
		return err
	}
	r.targetCommit = targetCommit()
	r.natsVersion = "external-cluster"
	urls := append([]string(nil), r.cfg.ClusterURLs...)
	r.event("setup", "cluster-target", "external NATS cluster target selected", map[string]any{
		"urls": urls,
	})

	clientConn, err := r.connectNatsURLs("chaos-client", urls)
	if err != nil {
		return err
	}
	r.clientConn = clientConn
	if version := clientConn.ConnectedServerVersion(); version != "" {
		r.natsVersion = version
	}
	transport, err := connectnats.NewTransport(clientConn, connectnats.WithMetrics(r.metrics.MetricsForSide(sideClient)))
	if err != nil {
		return fmt.Errorf("NewTransport: %w", err)
	}
	r.transport = transport
	r.client = connect.NewClient(transport)

	primaryURLs := urls[:1]
	replicaURLs := urls
	if len(urls) > 1 {
		replicaURLs = urls[1:2]
	}
	mountURLs := map[string][]string{
		mountPrimary: primaryURLs,
		mountReplica: replicaURLs,
	}
	for _, name := range []string{mountPrimary, mountReplica} {
		conn, connErr := r.connectNatsURLs("chaos-mount-"+name, mountURLs[name])
		if connErr != nil {
			return connErr
		}
		r.mountConns[name] = conn
	}
	if _, err := r.mountOne(mountPrimary, allServiceIndexes(len(r.topo.Services)), true); err != nil {
		return err
	}
	if len(r.topo.Replica) > 0 {
		if _, err := r.mountOne(mountReplica, append([]int(nil), r.topo.Replica...), false); err != nil {
			return err
		}
	}
	monitor, err := r.connectNatsURLs("chaos-monitor", urls)
	if err != nil {
		return err
	}
	r.monitorConn = monitor
	r.event("setup", "cluster-nodes", "cluster connections established", map[string]any{
		"client_server":  clusterConnServerName(r.clientConn),
		"primary_server": clusterConnServerName(r.mountConns[mountPrimary]),
		"replica_server": clusterConnServerName(r.mountConns[mountReplica]),
		"monitor_server": clusterConnServerName(r.monitorConn),
	})
	return nil
}

func clusterConnServerName(conn *nats.Conn) string {
	if conn == nil {
		return ""
	}
	return conn.ConnectedServerName()
}

func (r *Runner) clusterCheck(round int, service, subject, message string, ok bool, detail string) {
	check := model.MicroCheck{
		Phase: "load", Service: service, Subject: subject,
		OK: ok, Error: detail, CheckedAt: time.Now().UTC(),
	}
	if ok {
		check.Error = ""
	}
	r.addCheck(check)
	r.event("load", "cluster-check", message, map[string]any{
		"round": round, "subject": subject, "ok": ok, "detail": detail,
	})
}

func (r *Runner) executeClusterSmoke(ctx context.Context) error {
	return r.executeFlowScenario(ctx, "cluster-smoke", []string{
		"cluster-roundtrip",
		"cross-node-queue-group",
		"cluster-micro-consistency",
	}, r.runClusterSmokeLoad)
}

func (r *Runner) runClusterSmokeLoad(ctx context.Context) error {
	expectations := r.microExpectations()
	for round := 0; round < 2; round++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		ok := true
		detail := ""
		for svcIdx := range r.topo.Services {
			shapes := []struct {
				methodIdx int
				payload   int
				streams   int
				max       int
			}{
				{methodIdx: 0, payload: 32, streams: 1},
				{methodIdx: 1, payload: 16, streams: 2, max: 16},
				{methodIdx: 2, payload: 0, streams: 4},
				{methodIdx: 3, payload: 16, streams: 2, max: 16},
			}
			for shapeIdx, shape := range shapes {
				plan := r.directPlan(
					"load",
					fmt.Sprintf("cluster-r%d-s%02d-shape%d", round, svcIdx, shapeIdx),
					svcIdx, shape.methodIdx, shape.payload, shape.streams, shape.max,
				)
				rec := r.executeCall(plan)
				if rec.Outcome != model.OutcomeOK {
					ok = false
					if detail == "" {
						detail = fmt.Sprintf("call=%s code=%s error=%s", rec.ID, rec.ErrorCode, rec.ErrorMessage)
					}
				}
			}
		}
		r.clusterCheck(round, "connectnats", "cluster-roundtrip", "all four RPC shapes round-trip across the cluster", ok, detail)
	}

	if len(r.topo.Replica) == 0 {
		return fmt.Errorf("topology has no replicated service")
	}
	replicatedIdx := r.topo.Replica[0]
	replicaProcedure := r.topo.Services[replicatedIdx].Methods[0].Spec.Procedure
	primary := r.currentMount(mountPrimary)
	replica := r.currentMount(mountReplica)
	if primary == nil || replica == nil {
		return fmt.Errorf("primary and replica mounts must both be running")
	}
	beforePrimary := r.replicaMetricEnded(primary.side, replicaProcedure)
	beforeReplica := r.replicaMetricEnded(replica.side, replicaProcedure)
	distOK := true
	distDetail := ""
	for i := 0; i < 32; i++ {
		rec := r.executeCall(r.directPlan("load", fmt.Sprintf("cluster-dist-%02d", i), replicatedIdx, 0, 32, 1, 0))
		if rec.Outcome != model.OutcomeOK {
			distOK = false
			distDetail = fmt.Sprintf("call=%s code=%s error=%s", rec.ID, rec.ErrorCode, rec.ErrorMessage)
			break
		}
	}
	primaryDelta := r.replicaMetricEnded(primary.side, replicaProcedure) - beforePrimary
	replicaDelta := r.replicaMetricEnded(replica.side, replicaProcedure) - beforeReplica
	distOK = distOK && primaryDelta > 0 && replicaDelta > 0
	if distDetail == "" {
		distDetail = fmt.Sprintf("primary_delta=%d replica_delta=%d primary_server=%s replica_server=%s",
			primaryDelta, replicaDelta,
			clusterConnServerName(r.mountConns[mountPrimary]), clusterConnServerName(r.mountConns[mountReplica]))
	}
	r.clusterCheck(0, r.topo.Services[replicatedIdx].Token, "cross-node-queue-group",
		"replicated queue group spans the cluster nodes", distOK, distDetail)

	nonName := expectations[0].name
	ping, pingErr := r.replicaMicroPing(nonName)
	pingOK := pingErr == nil && ping.ID != "" && ping.Name == expectations[0].name && ping.Version == expectations[0].version
	r.clusterCheck(0, r.topo.Services[0].Token, "$SRV.PING."+nonName,
		"micro PING answers on the cluster", pingOK,
		fmt.Sprintf("id=%s name=%s version=%s err=%v", ping.ID, ping.Name, ping.Version, pingErr))
	stats, statsErr := r.replicaMicroStats(nonName)
	statsOK := statsErr == nil && replicaStatsTotal(stats) > 0
	r.clusterCheck(0, r.topo.Services[0].Token, "$SRV.STATS."+nonName,
		"micro STATS reports data-plane requests on the cluster", statsOK,
		fmt.Sprintf("requests=%d err=%v", replicaStatsTotal(stats), statsErr))
	_, unknownErr := r.replicaMicroPing(nonName + "-missing")
	r.clusterCheck(0, r.topo.Services[0].Token, "$SRV.PING."+nonName+"-missing",
		"unknown discovery name on the cluster is rejected", unknownErr != nil, fmt.Sprintf("ping_error=%v", unknownErr))
	return nil
}
