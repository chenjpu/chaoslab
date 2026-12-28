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

func (r *Runner) executeClusterLeafFaults(ctx context.Context) error {
	return r.executeFlowScenario(ctx, "cluster-leaf-faults", []string{
		"leaf-baseline",
		"leaf-node-kill",
		"leaf-node-restart-recovery",
	}, r.runClusterLeafFaultsLoad)
}

func (r *Runner) runClusterLeafFaultsLoad(ctx context.Context) error {
	if len(r.cfg.ClusterURLs) < 4 || len(r.cfg.ClusterContainers) < 4 {
		return fmt.Errorf("cluster-leaf-faults needs four URLs and four containers")
	}
	leafURL := r.cfg.ClusterURLs[3]
	leafContainer := r.cfg.ClusterContainers[3]
	leafConn, leafService, leafMethod, err := r.mountGatewayEcho("chaos-leaf-fault-mount", leafURL, "server:leaf-fault#g1")
	if err != nil {
		return err
	}
	defer leafConn.Close()
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = leafService.Shutdown(shutdownCtx)
		cancel()
	}()
	hubConn, err := r.connectNatsURLs("chaos-leaf-fault-hub", []string{r.cfg.ClusterURLs[0]})
	if err != nil {
		return fmt.Errorf("connect hub pinned client: %w", err)
	}
	defer hubConn.Close()
	hubMetrics, hubTracker := connectnats.NewStreamTracker(r.metrics.MetricsForSide("client:leaf-fault"))
	hubTransport, err := connectnats.NewTransport(hubConn, connectnats.WithMetrics(hubMetrics))
	if err != nil {
		return err
	}
	defer func() { _ = hubTransport.Close() }()
	hubClient := connect.NewClient(hubTransport)

	callLeaf := func(prefix string, n int, expectedCode string) (bool, string) {
		for i := 0; i < n; i++ {
			plan := r.directPlan("load", fmt.Sprintf("%s-%02d", prefix, i), 0, 0, 32, 1, 0)
			plan.MethodOverride = leafMethod
			plan.ServiceOverride = "gw"
			plan.ClientOverride = hubClient
			plan.ExpectedCode = expectedCode
			plan.Timeout = 2 * time.Second
			rec := r.executeCall(plan)
			if expectedCode == "" {
				if rec.Outcome != model.OutcomeOK {
					return false, fmt.Sprintf("call=%s code=%s error=%s", rec.ID, rec.ErrorCode, rec.ErrorMessage)
				}
				continue
			}
			if rec.Outcome != model.OutcomeError || rec.ErrorCode != expectedCode {
				return false, fmt.Sprintf("call=%s outcome=%s code=%s want %s", rec.ID, rec.Outcome, rec.ErrorCode, expectedCode)
			}
		}
		return true, ""
	}

	baselineOK, baselineDetail := callLeaf("leaf-baseline", 8, "")
	leafDelta := r.replicaMetricEnded("server:leaf-fault#g1", "/gw/GwEcho")
	r.clusterCheck(0, "gw", "leaf-baseline",
		"hub client reaches the leaf-mounted service before fault",
		baselineOK && leafDelta == 8, fmt.Sprintf("leaf_delta=%d %s", leafDelta, baselineDetail))

	start := time.Now().UTC()
	if err := r.dockerContainerAction(leafContainer, "kill"); err != nil {
		return err
	}
	if err := r.waitContainerRunning(leafContainer, false, 5*time.Second); err != nil {
		return err
	}
	time.Sleep(300 * time.Millisecond)
	downLeafOK, downLeafDetail := callLeaf("leaf-down", 3, "unavailable")
	hubCall := r.executeCall(r.directPlan("load", "leaf-fault-hub-call", 0, 0, 32, 1, 0))
	r.clusterCheck(1, "gw", "leaf-node-kill",
		"killing the leaf node makes leaf-only calls unavailable while hub calls keep working",
		downLeafOK && hubCall.Outcome == model.OutcomeOK,
		fmt.Sprintf("%s hub_outcome=%s hub_code=%s", downLeafDetail, hubCall.Outcome, hubCall.ErrorCode))

	if err := r.dockerContainerAction(leafContainer, "start"); err != nil {
		return err
	}
	if err := r.waitContainerRunning(leafContainer, true, 10*time.Second); err != nil {
		return err
	}
	if err := r.waitExternalConn(leafConn, 10*time.Second); err != nil {
		return err
	}
	if err := r.waitConnected(10 * time.Second); err != nil {
		return err
	}
	time.Sleep(500 * time.Millisecond)
	before := r.replicaMetricEnded("server:leaf-fault#g1", "/gw/GwEcho")
	recoverOK, recoverDetail := callLeaf("leaf-recovered", 8, "")
	after := r.replicaMetricEnded("server:leaf-fault#g1", "/gw/GwEcho")
	r.clusterCheck(2, "gw", "leaf-node-restart-recovery",
		"restarting the leaf node restores hub-to-leaf routed calls",
		recoverOK && after-before == 8, fmt.Sprintf("leaf_delta=%d %s", after-before, recoverDetail))
	r.recordReconnectFault("fault-leaf-kill-"+leafContainer, "nats-kill", "leaf:"+leafContainer, start, time.Now().UTC())

	deadline := time.Now().Add(2 * time.Second)
	for hubTracker.Live() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	expectations := r.microExpectations()
	ping, pingErr := r.replicaMicroPing(expectations[0].name)
	r.clusterCheck(2, "svc01", "leaf-fault-micro-discovery",
		"micro discovery remains reachable after leaf restart",
		pingErr == nil && ping.ID != "", fmt.Sprintf("id=%s err=%v", ping.ID, pingErr))
	return nil
}
