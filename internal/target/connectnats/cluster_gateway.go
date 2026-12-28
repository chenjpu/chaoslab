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

func (r *Runner) executeClusterGateway(ctx context.Context) error {
	return r.executeFlowScenario(ctx, "cluster-gateway", []string{
		"gateway-a-to-b-service",
		"gateway-b-to-a-service",
		"gateway-micro-discovery",
	}, r.runClusterGatewayLoad)
}

func (r *Runner) runClusterGatewayLoad(ctx context.Context) error {
	urls := r.cfg.ClusterURLs
	if len(urls) < 4 || len(r.topo.Replica) == 0 {
		return fmt.Errorf("cluster-gateway needs two nodes per cluster and a replicated topology")
	}
	// URLs are [A1, A2, B1, B2, ...]; setupCluster pins primary on A1 and
	// replica on A2. Mount a unique service on B1 to prove gateway bridging.
	b1URL := urls[2]
	b1Conn, err := r.connectNatsURLs("chaos-gateway-mount-b1", []string{b1URL})
	if err != nil {
		return fmt.Errorf("connect gateway B1 mount: %w", err)
	}
	defer b1Conn.Close()
	gwSide := "server:gateway#g1"
	gwMethod := &MethodDef{
		Name: "GwEcho", Shape: model.ShapeUnary, Behavior: model.BehaviorNormal,
		Spec: connect.Spec{Procedure: "/gw/GwEcho", StreamType: connect.StreamTypeUnary},
	}
	server := connect.NewServer()
	server.Register(connect.Method{Spec: gwMethod.Spec, Handler: r.observeHandler(handlerFor(*gwMethod))})
	gwService, err := connectnats.Mount(b1Conn, server,
		connectnats.WithMetrics(r.metrics.MetricsForSide(gwSide)),
		connectnats.WithMaxConcurrentCalls(maxMountedCalls),
	)
	if err != nil {
		return fmt.Errorf("mount gateway B1 service: %w", err)
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = gwService.Shutdown(shutdownCtx)
		cancel()
	}()

	aPinnedConn, err := r.connectNatsURLs("chaos-gateway-pinned-a1", []string{urls[0]})
	if err != nil {
		return fmt.Errorf("connect gateway A1 client: %w", err)
	}
	defer aPinnedConn.Close()
	aMetrics, aTracker := connectnats.NewStreamTracker(r.metrics.MetricsForSide("client:gateway-a"))
	aTransport, err := connectnats.NewTransport(aPinnedConn, connectnats.WithMetrics(aMetrics))
	if err != nil {
		return err
	}
	aClient := connect.NewClient(aTransport)
	beforeGW := r.replicaMetricEnded(gwSide, "/gw/GwEcho")
	abOK := true
	abDetail := ""
	for i := 0; i < 8; i++ {
		plan := r.directPlan("load", fmt.Sprintf("gateway-a-to-b-%02d", i), 0, 0, 32, 1, 0)
		plan.MethodOverride = gwMethod
		plan.ServiceOverride = "gw"
		plan.ClientOverride = aClient
		rec := r.executeCall(plan)
		if rec.Outcome != model.OutcomeOK {
			abOK = false
			abDetail = fmt.Sprintf("call=%s code=%s error=%s", rec.ID, rec.ErrorCode, rec.ErrorMessage)
			break
		}
	}
	gwDelta := r.replicaMetricEnded(gwSide, "/gw/GwEcho") - beforeGW
	if err := aTransport.Close(); err != nil && abOK {
		abOK = false
		abDetail = err.Error()
	}
	deadlineA := time.Now().Add(2 * time.Second)
	for aTracker.Live() != 0 && time.Now().Before(deadlineA) {
		time.Sleep(time.Millisecond)
	}
	r.clusterCheck(0, "gw", "gateway-a-to-b-service",
		"client on cluster A reaches a service mounted on cluster B through the gateway",
		abOK && gwDelta == 8, fmt.Sprintf("gw_delta=%d %s", gwDelta, abDetail))

	bPinnedConn, err := r.connectNatsURLs("chaos-gateway-pinned-b1", []string{b1URL})
	if err != nil {
		return fmt.Errorf("connect gateway B1 client: %w", err)
	}
	defer bPinnedConn.Close()
	bMetrics, bTracker := connectnats.NewStreamTracker(r.metrics.MetricsForSide("client:gateway-b"))
	bTransport, err := connectnats.NewTransport(bPinnedConn, connectnats.WithMetrics(bMetrics))
	if err != nil {
		return err
	}
	bClient := connect.NewClient(bTransport)
	baOK := true
	baDetail := ""
	primary := r.currentMount(mountPrimary)
	if primary == nil {
		return fmt.Errorf("primary mount is not running")
	}
	proc := r.topo.Services[0].Methods[0].Spec.Procedure
	beforePrimary := r.replicaMetricEnded(primary.side, proc)
	for i := 0; i < 8; i++ {
		plan := r.directPlan("load", fmt.Sprintf("gateway-b-to-a-%02d", i), 0, 0, 32, 1, 0)
		plan.ClientOverride = bClient
		rec := r.executeCall(plan)
		if rec.Outcome != model.OutcomeOK {
			baOK = false
			baDetail = fmt.Sprintf("call=%s code=%s error=%s", rec.ID, rec.ErrorCode, rec.ErrorMessage)
			break
		}
	}
	primaryDelta := r.replicaMetricEnded(primary.side, proc) - beforePrimary
	if err := bTransport.Close(); err != nil && baOK {
		baOK = false
		baDetail = err.Error()
	}
	deadlineB := time.Now().Add(2 * time.Second)
	for bTracker.Live() != 0 && time.Now().Before(deadlineB) {
		time.Sleep(time.Millisecond)
	}
	r.clusterCheck(1, "svc01", "gateway-b-to-a-service",
		"client on cluster B reaches primary services on cluster A through the gateway",
		baOK && primaryDelta == 8, fmt.Sprintf("primary_delta=%d %s", primaryDelta, baDetail))

	expectations := r.microExpectations()
	ping, pingErr := r.replicaMicroPing(expectations[0].name)
	r.clusterCheck(2, "svc01", "gateway-micro-discovery",
		"micro discovery answers through the gateway-connected monitor",
		pingErr == nil && ping.ID != "",
		fmt.Sprintf("id=%s err=%v", ping.ID, pingErr))
	return nil
}
