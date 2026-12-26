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
)

func (r *Runner) flowProcedure(serviceIdx int, shape string) string {
	if serviceIdx >= len(r.topo.Services) {
		return ""
	}
	methodIdx := openingMethodIndex(&r.topo.Services[serviceIdx], shape)
	if methodIdx < 0 {
		return ""
	}
	return r.topo.Services[serviceIdx].Methods[methodIdx].Spec.Procedure
}

func (r *Runner) executeFlowScenario(ctx context.Context, name string, variants []string, load func(context.Context) error) error {
	r.setPhase("probe")
	r.event("probe", "phase-begin", "initial micro discovery probes", nil)
	r.runMicroChecks("initial", "")
	r.earlyMetrics = r.metrics.Snapshot("early", int(r.ledgerRows.Load()))
	if err := r.store.WriteJSON("metrics-early.json", r.earlyMetrics); err != nil {
		r.warn("artifact: metrics-early.json: " + err.Error())
	}
	r.setPhase("load")
	r.event("load", "phase-begin", name+" targeted load started", map[string]any{
		"workers":  r.cfg.Workers,
		"duration": r.cfg.Duration.String(),
		"variants": variants,
	})
	if err := load(ctx); err != nil {
		return err
	}
	r.waitQuiescent(r.drainWindow())
	r.event("load", "phase-end", name+" targeted load drained", map[string]any{
		"ledger_rows": r.ledgerRows.Load(),
	})
	r.setPhase("final")
	if err := r.waitConnected(3 * time.Second); err != nil {
		r.warn("final: " + err.Error())
	}
	finalSide := ""
	if state := r.currentMount(mountPrimary); state != nil {
		finalSide = state.side
	}
	r.runMicroChecks("final", finalSide)
	r.waitQuiescent(r.drainWindow())
	r.lateMetrics = r.metrics.Snapshot("late", int(r.ledgerRows.Load()))
	if err := r.store.WriteJSON("metrics-late.json", r.lateMetrics); err != nil {
		r.warn("artifact: metrics-late.json: " + err.Error())
	}
	return nil
}

func (r *Runner) scenarioKeepalive() (time.Duration, time.Duration, bool) {
	switch r.cfg.Scenario {
	case restartOpeningScenario:
		return restartKeepaliveInterval, restartKeepaliveTimeout, true
	case cancelLossScenario:
		return cancelKeepaliveInterval, cancelKeepaliveTimeout, true
	case protocolAdversarialScenario:
		return protocolKeepaliveInterval, protocolKeepaliveTimeout, true
	default:
		return 0, 0, false
	}
}

func (r *Runner) scenarioKeepaliveOptions() []connectnats.Option {
	interval, timeout, ok := r.scenarioKeepalive()
	if !ok {
		return nil
	}
	return []connectnats.Option{connectnats.WithKeepalive(interval, timeout)}
}

func (r *Runner) dedicatedNatsConn(name string) (*nats.Conn, error) {
	return nats.Connect(
		r.proxy.URL(),
		nats.Name(name),
		nats.NoReconnect(),
		nats.Timeout(2*time.Second),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			if err == nil {
				return
			}
			r.event("load", "nats-error", "dedicated client reported a NATS error", map[string]any{
				"error": err.Error(),
			})
		}),
	)
}

func (r *Runner) dedicatedTransport(conn *nats.Conn, options ...connectnats.Option) (*connectnats.Transport, error) {
	allOptions := []connectnats.Option{connectnats.WithMetrics(r.metrics.MetricsForSide(sideClient))}
	allOptions = append(allOptions, r.scenarioKeepaliveOptions()...)
	allOptions = append(allOptions, options...)
	return connectnats.NewTransport(conn, allOptions...)
}

func (r *Runner) newDedicatedClientSetup(name string) (*nats.Conn, *connectnats.Transport, *connect.Client, error) {
	conn, err := r.dedicatedNatsConn(name)
	if err != nil {
		return nil, nil, nil, err
	}
	transport, err := r.dedicatedTransport(conn)
	if err != nil {
		conn.Close()
		return nil, nil, nil, err
	}
	return conn, transport, connect.NewClient(transport), nil
}

func (r *Runner) withDedicatedClient(options []connectnats.Option, fn func(*connect.Client) invokeResult) invokeResult {
	var out invokeResult
	conn, err := r.dedicatedNatsConn("chaos-flow")
	if err != nil {
		out.err = err
		return out
	}
	defer conn.Close()
	transport, err := r.dedicatedTransport(conn, options...)
	if err != nil {
		out.err = err
		return out
	}
	defer func() { _ = transport.Close() }()
	return fn(connect.NewClient(transport))
}

func (r *Runner) invokeFlowVariant(ctx context.Context, method *MethodDef, plan callPlan) invokeResult {
	switch plan.FlowVariant {
	case "credit-ping-progress", "credit-delay-progress", "bidi-credit-batch":
		return r.invokeCreditFlowVariant(ctx, method, plan)
	case "slow-stream-overflow", "slow-pool-drop":
		return r.invokeSlowFlowVariant(ctx, method, plan)
	default:
		return invokeResult{err: fmt.Errorf("unknown flow variant %q", plan.FlowVariant)}
	}
}
