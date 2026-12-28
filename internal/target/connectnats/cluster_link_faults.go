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

	"github.com/chenjpu/chaoslab/internal/model"
)

func (r *Runner) executeClusterLinkFaults(ctx context.Context) error {
	return r.executeFlowScenario(ctx, "cluster-link-faults", []string{
		"baseline-link",
		"per-link-netem-delay-loss-reorder",
		"per-link-bandwidth-cap",
	}, r.runClusterLinkFaultsLoad)
}

func (r *Runner) runClusterLinkFaultsLoad(ctx context.Context) error {
	if len(r.cfg.ClusterURLs) < 2 || len(r.cfg.ClusterNetContainers) < 2 {
		return fmt.Errorf("cluster-link-faults needs at least two URLs and net containers")
	}
	// Mount a unique service on node-2 (URL 1) and call it from a pinned node-1
	// client, so every request/response crosses the node-2 network namespace.
	linkConn, linkService, linkMethod, err := r.mountGatewayEcho("chaos-link-node2", r.cfg.ClusterURLs[1], "server:link#node2")
	if err != nil {
		return err
	}
	defer linkConn.Close()
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = linkService.Shutdown(shutdownCtx)
		cancel()
	}()
	aConn, err := r.connectNatsURLs("chaos-link-node1", []string{r.cfg.ClusterURLs[0]})
	if err != nil {
		return fmt.Errorf("connect node1 client: %w", err)
	}
	defer aConn.Close()
	clientMetrics, clientTracker := connectnats.NewStreamTracker(r.metrics.MetricsForSide("client:link"))
	linkTransport, err := connectnats.NewTransport(aConn, connectnats.WithMetrics(clientMetrics))
	if err != nil {
		return err
	}
	defer func() {
		_ = linkTransport.Close()
		deadline := time.Now().Add(2 * time.Second)
		for clientTracker.Live() != 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
	}()
	client := connect.NewClient(linkTransport)
	call := func(prefix string, n, payloadSize int, timeout time.Duration) (bool, float64, string) {
		total := 0.0
		for i := 0; i < n; i++ {
			plan := r.directPlan("load", fmt.Sprintf("%s-%02d", prefix, i), 0, 0, payloadSize, 1, 0)
			plan.MethodOverride = linkMethod
			plan.ServiceOverride = "link"
			plan.ClientOverride = client
			plan.Timeout = timeout
			rec := r.executeCall(plan)
			if rec.Outcome != model.OutcomeOK {
				return false, total, fmt.Sprintf("call=%s code=%s error=%s", rec.ID, rec.ErrorCode, rec.ErrorMessage)
			}
			total += rec.DurationMS
		}
		return true, total / float64(n), ""
	}

	baseOK, baseAvg, baseDetail := call("link-baseline", 4, 32, 3*time.Second)
	r.clusterCheck(0, "link", "baseline-link",
		"baseline calls across node-2 link are fast and successful",
		baseOK && baseAvg < 80, fmt.Sprintf("avg_ms=%.1f %s", baseAvg, baseDetail))

	netContainer := r.cfg.ClusterNetContainers[1]
	iface := r.netContainerInterface(netContainer)
	defer func() {
		_, _ = dockerExec(netContainer, "sh", "-c", "/sbin/tc qdisc del dev "+iface+" root 2>/dev/null || true")
	}()

	start := time.Now().UTC()
	if _, err := dockerExec(netContainer, "/sbin/tc", "qdisc", "replace", "dev", iface,
		"root", "netem", "delay", "60ms", "10ms", "loss", "2%", "reorder", "10%"); err != nil {
		return err
	}
	time.Sleep(100 * time.Millisecond)
	netemOK, netemAvg, netemDetail := call("link-netem", 8, 32, 5*time.Second)
	r.clusterCheck(1, "link", "per-link-netem-delay-loss-reorder",
		"per-link netem delay/loss/reorder stays successful and adds latency",
		netemOK && netemAvg >= 50, fmt.Sprintf("avg_ms=%.1f %s", netemAvg, netemDetail))
	_, _ = dockerExec(netContainer, "sh", "-c", "/sbin/tc qdisc del dev "+iface+" root 2>/dev/null || true")
	time.Sleep(100 * time.Millisecond)
	recoverOK, recoverAvg, recoverDetail := call("link-recover", 4, 32, 3*time.Second)
	r.clusterCheck(1, "link", "per-link-netem-recovery",
		"removing per-link netem restores low latency", recoverOK && recoverAvg < 80,
		fmt.Sprintf("avg_ms=%.1f %s", recoverAvg, recoverDetail))
	r.recordReconnectFault("fault-link-netem-"+netContainer, "proxy-delay", "link:"+netContainer, start, time.Now().UTC())

	bwStart := time.Now().UTC()
	if _, err := dockerExec(netContainer, "/sbin/tc", "qdisc", "replace", "dev", iface,
		"root", "tbf", "rate", "128kbit", "burst", "32kb", "latency", "200ms"); err != nil {
		return err
	}
	time.Sleep(100 * time.Millisecond)
	bwOK, bwAvg, bwDetail := call("link-bandwidth", 2, 16<<10, 6*time.Second)
	r.clusterCheck(2, "link", "per-link-bandwidth-cap",
		"per-link bandwidth cap keeps calls successful and slows large payloads",
		bwOK && bwAvg >= 200, fmt.Sprintf("avg_ms=%.1f %s", bwAvg, bwDetail))
	_, _ = dockerExec(netContainer, "sh", "-c", "/sbin/tc qdisc del dev "+iface+" root 2>/dev/null || true")
	r.recordReconnectFault("fault-link-bandwidth-"+netContainer, "proxy-bandwidth", "link:"+netContainer, bwStart, time.Now().UTC())
	return nil
}
