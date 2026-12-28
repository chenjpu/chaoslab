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

func (r *Runner) executeClusterGatewayFaults(ctx context.Context) error {
	return executeFlowScenarioRetry(ctx, r, "cluster-gateway-faults", []string{
		"gateway-baseline-distribution",
		"gateway-b1-kill-failover",
		"gateway-b1-kill-recovery",
	}, r.runClusterGatewayFaultsLoad)
}

func executeFlowScenarioRetry(ctx context.Context, r *Runner, name string, variants []string, load func(context.Context) error) error {
	return r.executeFlowScenario(ctx, name, variants, load)
}

func (r *Runner) waitExternalConn(conn *nats.Conn, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		if conn != nil && conn.IsConnected() {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("external connection did not reconnect within %v", timeout)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func (r *Runner) mountGatewayEcho(connName, url, side string) (*nats.Conn, *connectnats.Service, *MethodDef, error) {
	conn, err := r.connectNatsURLs(connName, []string{url})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("connect %s: %w", connName, err)
	}
	method := &MethodDef{
		Name: "GwEcho", Shape: model.ShapeUnary, Behavior: model.BehaviorNormal,
		Spec: connect.Spec{Procedure: "/gw/GwEcho", StreamType: connect.StreamTypeUnary},
	}
	server := connect.NewServer()
	server.Register(connect.Method{Spec: method.Spec, Handler: r.observeHandler(handlerFor(*method))})
	service, err := connectnats.Mount(conn, server,
		connectnats.WithMetrics(r.metrics.MetricsForSide(side)),
		connectnats.WithMaxConcurrentCalls(maxMountedCalls),
	)
	if err != nil {
		conn.Close()
		return nil, nil, nil, fmt.Errorf("mount %s: %w", connName, err)
	}
	return conn, service, method, nil
}

func (r *Runner) runClusterGatewayFaultsLoad(ctx context.Context) error {
	urls := r.cfg.ClusterURLs
	containers := r.cfg.ClusterContainers
	if len(urls) < 4 || len(containers) < 4 {
		return fmt.Errorf("cluster-gateway-faults needs four URLs and four containers")
	}
	b1Container := containers[2]
	b1Conn, b1Service, gwMethod, err := r.mountGatewayEcho("chaos-gw-fault-b1", urls[2], "server:gateway#b1")
	if err != nil {
		return err
	}
	defer b1Conn.Close()
	b2Conn, b2Service, _, err := r.mountGatewayEcho("chaos-gw-fault-b2", urls[3], "server:gateway#b2")
	if err != nil {
		return err
	}
	defer b2Conn.Close()
	defer func() {
		for _, svc := range []*connectnats.Service{b1Service, b2Service} {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = svc.Shutdown(shutdownCtx)
			cancel()
		}
	}()

	aConn, err := r.connectNatsURLs("chaos-gw-fault-a1", []string{urls[0]})
	if err != nil {
		return fmt.Errorf("connect gateway A1 client: %w", err)
	}
	defer aConn.Close()
	aMetrics, aTracker := connectnats.NewStreamTracker(r.metrics.MetricsForSide("client:gateway-faults"))
	aTransport, err := connectnats.NewTransport(aConn, connectnats.WithMetrics(aMetrics))
	if err != nil {
		return err
	}
	defer func() { _ = aTransport.Close() }()
	aClient := connect.NewClient(aTransport)
	callEcho := func(prefix string, n int) (bool, string) {
		for i := 0; i < n; i++ {
			plan := r.directPlan("load", fmt.Sprintf("%s-%02d", prefix, i), 0, 0, 32, 1, 0)
			plan.MethodOverride = gwMethod
			plan.ServiceOverride = "gw"
			plan.ClientOverride = aClient
			rec := r.executeCall(plan)
			if rec.Outcome != model.OutcomeOK {
				return false, fmt.Sprintf("call=%s code=%s error=%s", rec.ID, rec.ErrorCode, rec.ErrorMessage)
			}
		}
		return true, ""
	}
	checkDistribution := func(label string, round int) (bool, string) {
		beforeB1 := r.replicaMetricEnded("server:gateway#b1", "/gw/GwEcho")
		beforeB2 := r.replicaMetricEnded("server:gateway#b2", "/gw/GwEcho")
		ok, detail := callEcho(label, 16)
		d1 := r.replicaMetricEnded("server:gateway#b1", "/gw/GwEcho") - beforeB1
		d2 := r.replicaMetricEnded("server:gateway#b2", "/gw/GwEcho") - beforeB2
		distOK := ok && d1 > 0 && d2 > 0
		r.clusterCheck(round, "gw", label,
			"gateway B-cluster queue group distributes across B1/B2",
			distOK, fmt.Sprintf("b1_delta=%d b2_delta=%d %s", d1, d2, detail))
		return distOK, detail
	}

	baselineOK, _ := checkDistribution("gateway-baseline-distribution", 0)

	faultStart := time.Now().UTC()
	if err := r.dockerContainerAction(b1Container, "kill"); err != nil {
		return err
	}
	if err := r.waitContainerRunning(b1Container, false, 5*time.Second); err != nil {
		return err
	}
	beforeB1 := r.replicaMetricEnded("server:gateway#b1", "/gw/GwEcho")
	beforeB2 := r.replicaMetricEnded("server:gateway#b2", "/gw/GwEcho")
	okKill, detailKill := callEcho("gateway-b1-kill", 8)
	d1 := r.replicaMetricEnded("server:gateway#b1", "/gw/GwEcho") - beforeB1
	d2 := r.replicaMetricEnded("server:gateway#b2", "/gw/GwEcho") - beforeB2
	r.clusterCheck(1, "gw", "gateway-b1-kill-failover",
		"killing gateway node B1 fails over calls to B2",
		okKill && d1 == 0 && d2 == 8,
		fmt.Sprintf("b1_delta=%d b2_delta=%d %s", d1, d2, detailKill))

	if err := r.dockerContainerAction(b1Container, "start"); err != nil {
		return err
	}
	if err := r.waitContainerRunning(b1Container, true, 10*time.Second); err != nil {
		return err
	}
	if err := r.waitExternalConn(b1Conn, 10*time.Second); err != nil {
		return err
	}
	time.Sleep(200 * time.Millisecond)
	recoveryOK, _ := checkDistribution("gateway-b1-kill-recovery", 1)
	r.recordReconnectFault("fault-gateway-kill-"+b1Container, "nats-kill", "gateway:"+b1Container, faultStart, time.Now().UTC())
	_ = baselineOK
	_ = recoveryOK

	deadline := time.Now().Add(2 * time.Second)
	for aTracker.Live() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	expectations := r.microExpectations()
	ping, pingErr := r.replicaMicroPing(expectations[0].name)
	r.clusterCheck(1, "svc01", "gateway-faults-micro-discovery",
		"micro discovery remains reachable through the gateway after B1 restart",
		pingErr == nil && ping.ID != "", fmt.Sprintf("id=%s err=%v", ping.ID, pingErr))
	return nil
}
