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
		"route-port-only-isolation",
		"route-port-only-recovery",
	}, r.runClusterLinkFaultsLoad)
}

// applyRoutePortFilter drops only TCP route-port (6222) traffic on the node-2
// egress path, leaving the NATS client port (4222) untouched. The explicit
// priomap maps unmatched traffic to band 1:1 because the default prio map
// sends priority 0 to the second band (where the loss netem is attached).
func (r *Runner) applyRoutePortFilter(container, iface string) error {
	args := []string{
		"/sbin/tc", "qdisc", "replace", "dev", iface,
		"root", "handle", "1:", "prio", "bands", "3", "priomap",
	}
	for i := 0; i < 16; i++ {
		args = append(args, "0")
	}
	if _, err := dockerExec(container, args...); err != nil {
		return err
	}
	for pref, key := range []string{"dport", "sport"} {
		if _, err := dockerExec(container, "/sbin/tc", "filter", "add", "dev", iface,
			"parent", "1:", "protocol", "ip", "prio", fmt.Sprintf("%d", pref+1),
			"u32", "match", "ip", "protocol", "6", "0xff",
			"match", "ip", key, "6222", "0xffff", "flowid", "1:2"); err != nil {
			r.clearNetem(container, iface)
			return err
		}
	}
	if _, err := dockerExec(container, "/sbin/tc", "qdisc", "add", "dev", iface,
		"parent", "1:2", "handle", "20:", "netem", "loss", "100%"); err != nil {
		r.clearNetem(container, iface)
		return err
	}
	return nil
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

	// A second client pinned directly to node-2 proves its client port stays
	// reachable while only route-port (6222) traffic is filtered.
	node2Conn, err := r.connectNatsURLs("chaos-link-node2-client", []string{r.cfg.ClusterURLs[1]})
	if err != nil {
		return fmt.Errorf("connect node2 client: %w", err)
	}
	defer node2Conn.Close()
	node2Metrics, node2Tracker := connectnats.NewStreamTracker(r.metrics.MetricsForSide("client:link-node2"))
	node2Transport, err := connectnats.NewTransport(node2Conn, connectnats.WithMetrics(node2Metrics))
	if err != nil {
		return err
	}
	defer func() {
		_ = node2Transport.Close()
		deadline := time.Now().Add(2 * time.Second)
		for node2Tracker.Live() != 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
	}()
	node2Client := connect.NewClient(node2Transport)

	callWith := func(target *connect.Client, prefix string, n, payloadSize int, timeout time.Duration) (bool, float64, string) {
		total := 0.0
		for i := 0; i < n; i++ {
			plan := r.directPlan("load", fmt.Sprintf("%s-%02d", prefix, i), 0, 0, payloadSize, 1, 0)
			plan.MethodOverride = linkMethod
			plan.ServiceOverride = "link"
			plan.ClientOverride = target
			plan.Timeout = timeout
			rec := r.executeCall(plan)
			if rec.Outcome != model.OutcomeOK {
				return false, total, fmt.Sprintf("call=%s code=%s error=%s", rec.ID, rec.ErrorCode, rec.ErrorMessage)
			}
			total += rec.DurationMS
		}
		return true, total / float64(n), ""
	}
	call := func(prefix string, n, payloadSize int, timeout time.Duration) (bool, float64, string) {
		return callWith(client, prefix, n, payloadSize, timeout)
	}
	routeCalls := func(prefix string, n int, timeout time.Duration) (bool, int, int, string) {
		successes, cleanFailures, unexpected := 0, 0, 0
		deadline, unavailable, dataLoss := 0, 0, 0
		detail := ""
		for i := 0; i < n; i++ {
			plan := r.directPlan("load", fmt.Sprintf("%s-%02d", prefix, i), 0, 0, 32, 1, 0)
			plan.MethodOverride = linkMethod
			plan.ServiceOverride = "link"
			plan.ClientOverride = client
			plan.Timeout = timeout
			rec := r.executeCall(plan)
			switch rec.Outcome {
			case model.OutcomeOK:
				successes++
			case model.OutcomeError:
				switch rec.ErrorCode {
				case "deadline_exceeded":
					deadline++
					cleanFailures++
				case "unavailable":
					unavailable++
					cleanFailures++
				case "data_loss":
					dataLoss++
					cleanFailures++
				default:
					unexpected++
					if detail == "" {
						detail = fmt.Sprintf("unexpected_call=%s code=%s", rec.ID, rec.ErrorCode)
					}
				}
			default:
				unexpected++
				if detail == "" {
					detail = fmt.Sprintf("unexpected_call=%s outcome=%s", rec.ID, rec.Outcome)
				}
			}
		}
		summary := fmt.Sprintf("successes=%d clean_failures=%d unexpected=%d deadline=%d unavailable=%d data_loss=%d %s",
			successes, cleanFailures, unexpected, deadline, unavailable, dataLoss, detail)
		return unexpected == 0, successes, cleanFailures, summary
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

	// 3. Route-port-only isolation: drop TCP 6222 on node-2 egress only. The
	//    node-1 cross-node call path must fail cleanly, while a client pinned
	//    directly to node-2 still reaches the service on client port 4222.
	routeStart := time.Now().UTC()
	if err := r.applyRoutePortFilter(netContainer, iface); err != nil {
		return err
	}
	defer r.clearNetem(netContainer, iface)
	time.Sleep(300 * time.Millisecond)
	cleanRoute, routeSuccesses, routeFailures, routeFailureDetail := routeCalls("link-route-isolated", 4, 800*time.Millisecond)
	routeDirectBefore := r.replicaMetricEnded("server:link#node2", "/gw/GwEcho")
	directOK, directAvg, directDetail := callWith(node2Client, "link-route-direct", 4, 32, 2*time.Second)
	directDelta := r.replicaMetricEnded("server:link#node2", "/gw/GwEcho") - routeDirectBefore
	isolationOK := cleanRoute && routeSuccesses == 0 && routeFailures == 4 && directOK && directDelta == 4
	r.clusterCheck(3, "link", "route-port-only-isolation",
		"dropping only TCP 6222 isolates cross-node calls while node-2 direct client calls on 4222 succeed",
		isolationOK,
		fmt.Sprintf("cross={%s} direct_ok=%t direct_delta=%d direct_avg_ms=%.1f direct_detail=%s",
			routeFailureDetail, directOK, directDelta, directAvg, directDetail))
	r.clearNetem(netContainer, iface)

	recoveryDeadline := time.Now().Add(10 * time.Second)
	recoveryAttempts := 0
	routeRecoverOK := false
	routeRecoverDetail := ""
	for time.Now().Before(recoveryDeadline) {
		recoveryAttempts++
		ok, avg, detail := call("link-route-recover", 4, 32, 2*time.Second)
		if ok {
			routeRecoverOK = true
			routeRecoverDetail = fmt.Sprintf("attempts=%d avg_ms=%.1f", recoveryAttempts, avg)
			break
		}
		routeRecoverDetail = fmt.Sprintf("attempts=%d last=%s", recoveryAttempts, detail)
		time.Sleep(250 * time.Millisecond)
	}
	r.clusterCheck(3, "link", "route-port-only-recovery",
		"removing the route-port filter restores cross-node calls",
		routeRecoverOK, routeRecoverDetail)
	r.recordReconnectFault("fault-link-route-port-"+netContainer, "route-partition", "link-route:"+netContainer, routeStart, time.Now().UTC())
	return nil
}
