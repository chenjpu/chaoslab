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

func (r *Runner) executeClusterTLSLeaf(ctx context.Context) error {
	return r.executeFlowScenario(ctx, "cluster-tls-leaf", []string{
		"tls-cluster-roundtrip",
		"leaf-mounted-queue-group",
		"leaf-client-to-hub",
	}, r.runClusterTLSLeafLoad)
}

func (r *Runner) runClusterTLSLeafLoad(ctx context.Context) error {
	if len(r.cfg.ClusterURLs) < 4 || len(r.topo.Replica) == 0 {
		return fmt.Errorf("cluster-tls-leaf needs three hub URLs, one leaf URL, and a replicated topology")
	}
	leafURL := r.cfg.ClusterURLs[len(r.cfg.ClusterURLs)-1]
	leafConn, err := r.connectNatsURLs("chaos-leaf-mount", []string{leafURL})
	if err != nil {
		return fmt.Errorf("connect leaf mount: %w", err)
	}
	defer leafConn.Close()
	leafSide := "server:leaf#g1"
	leafMethod := &MethodDef{
		Name: "LeafEcho", Shape: model.ShapeUnary, Behavior: model.BehaviorNormal,
		Spec: connect.Spec{Procedure: "/leaf/LeafEcho", StreamType: connect.StreamTypeUnary},
	}
	server := connect.NewServer()
	server.Register(connect.Method{Spec: leafMethod.Spec, Handler: r.observeHandler(handlerFor(*leafMethod))})
	leafService, err := connectnats.Mount(leafConn, server,
		connectnats.WithMetrics(r.metrics.MetricsForSide(leafSide)),
		connectnats.WithMaxConcurrentCalls(maxMountedCalls),
	)
	if err != nil {
		return fmt.Errorf("mount leaf service: %w", err)
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = leafService.Shutdown(shutdownCtx)
		cancel()
	}()
	r.event("load", "cluster-tls-leaf", "leaf mount ready on TLS leafnode", map[string]any{
		"leaf_url": leafURL,
		"side":     leafSide,
	})

	primary := r.currentMount(mountPrimary)
	if primary == nil {
		return fmt.Errorf("primary mount is not running")
	}
	hubConn, err := r.connectNatsURLs("chaos-tls-hub-pinned", []string{r.cfg.ClusterURLs[0]})
	if err != nil {
		return fmt.Errorf("connect hub pinned client: %w", err)
	}
	defer hubConn.Close()
	hubMetrics, hubTracker := connectnats.NewStreamTracker(r.metrics.MetricsForSide("client:hub"))
	hubTransport, err := connectnats.NewTransport(hubConn, connectnats.WithMetrics(hubMetrics))
	if err != nil {
		return err
	}
	hubClient := connect.NewClient(hubTransport)
	beforeLeaf := r.replicaMetricEnded(leafSide, "/leaf/LeafEcho")
	leafOK := true
	leafDetail := ""
	for i := 0; i < 8; i++ {
		plan := r.directPlan("load", fmt.Sprintf("tls-leaf-only-%02d", i), 0, 0, 32, 1, 0)
		plan.MethodOverride = leafMethod
		plan.ServiceOverride = "leaf"
		plan.ClientOverride = hubClient
		rec := r.executeCall(plan)
		if rec.Outcome != model.OutcomeOK {
			leafOK = false
			leafDetail = fmt.Sprintf("call=%s code=%s error=%s", rec.ID, rec.ErrorCode, rec.ErrorMessage)
			break
		}
	}
	leafDelta := r.replicaMetricEnded(leafSide, "/leaf/LeafEcho") - beforeLeaf
	if err := hubTransport.Close(); err != nil && leafOK {
		leafOK = false
		leafDetail = err.Error()
	}
	deadlineHub := time.Now().Add(2 * time.Second)
	for hubTracker.Live() != 0 && time.Now().Before(deadlineHub) {
		time.Sleep(time.Millisecond)
	}
	r.clusterCheck(0, "leaf", "tls-cluster-roundtrip",
		"TLS hub client reaches a service mounted on the TLS leafnode",
		leafOK && leafDelta == 8,
		fmt.Sprintf("leaf_delta=%d %s", leafDelta, leafDetail))
	_ = primary

	leafClientConn, err := r.connectNatsURLs("chaos-leaf-client", []string{leafURL})
	if err != nil {
		return fmt.Errorf("connect leaf client: %w", err)
	}
	defer leafClientConn.Close()
	clientMetrics, tracker := connectnats.NewStreamTracker(r.metrics.MetricsForSide("client:leaf"))
	leafTransport, err := connectnats.NewTransport(leafClientConn, connectnats.WithMetrics(clientMetrics))
	if err != nil {
		return err
	}
	leafClient := connect.NewClient(leafTransport)
	clientOK := true
	clientDetail := ""
	for i := 0; i < 8; i++ {
		plan := r.directPlan("load", fmt.Sprintf("tls-leaf-client-%02d", i), 0, 0, 32, 1, 0)
		plan.ClientOverride = leafClient
		rec := r.executeCall(plan)
		if rec.Outcome != model.OutcomeOK {
			clientOK = false
			clientDetail = fmt.Sprintf("call=%s code=%s error=%s", rec.ID, rec.ErrorCode, rec.ErrorMessage)
			break
		}
	}
	if err := leafTransport.Close(); err != nil && clientOK {
		clientOK = false
		clientDetail = err.Error()
	}
	deadline := time.Now().Add(2 * time.Second)
	for tracker.Live() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if tracker.Live() != 0 {
		clientOK = false
		clientDetail += fmt.Sprintf(" live=%d", tracker.Live())
	}
	r.clusterCheck(2, "svc01", "leaf-client-to-hub",
		"client connected only to the TLS leaf reaches hub service calls", clientOK, clientDetail)

	expectations := r.microExpectations()
	ping, pingErr := r.replicaMicroPing(expectations[0].name)
	r.clusterCheck(0, "svc01", "$SRV.PING."+expectations[0].name,
		"micro discovery answers through the TLS cluster monitor connection",
		pingErr == nil && ping.ID != "",
		fmt.Sprintf("id=%s err=%v", ping.ID, pingErr))
	return nil
}
