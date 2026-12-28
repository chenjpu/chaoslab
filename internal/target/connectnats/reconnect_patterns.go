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
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats"
	"github.com/nats-io/nats.go"

	"github.com/chenjpu/chaoslab/internal/fault"
	"github.com/chenjpu/chaoslab/internal/model"
	"github.com/chenjpu/chaoslab/internal/rng"
)

const (
	reconnectPatternsWorkers  = 1
	reconnectPatternsServices = 5
)

func (r *Runner) executeReconnectPatterns(ctx context.Context) error {
	return r.executeFlowScenario(ctx, "reconnect-patterns", []string{
		"long-outage-past-max-reconnects",
		"multi-endpoint-failover",
		"reconnect-storm-transport-churn",
	}, r.runReconnectPatternsLoad)
}

func (r *Runner) reconnectCheck(message string, ok bool, detail string) {
	check := model.MicroCheck{
		Phase:     "load",
		Service:   "connectnats",
		Subject:   "reconnect-patterns",
		OK:        ok,
		Error:     detail,
		CheckedAt: time.Now().UTC(),
	}
	if ok {
		check.Error = ""
	}
	r.addCheck(check)
	r.event("load", "reconnect-check", message, map[string]any{
		"ok":     ok,
		"detail": detail,
	})
}

func (r *Runner) recordReconnectFault(id, kind, target string, start, end time.Time) {
	win := model.FaultWindow{
		ID:            id,
		Kind:          kind,
		Target:        target,
		StartedAt:     start,
		EndedAt:       end,
		StartedUnixMS: start.UnixMilli(),
		EndedUnixMS:   end.UnixMilli(),
		DurationMS:    float64(end.Sub(start).Microseconds()) / 1000,
	}
	r.recordFault(win)
	r.event("load", "fault-window", id, map[string]any{
		"kind":        kind,
		"target":      target,
		"duration_ms": win.DurationMS,
	})
}

func (r *Runner) reconnectConnect(name string, urls []string, opts ...nats.Option) (*nats.Conn, error) {
	base := []nats.Option{
		nats.Name(name),
		nats.Timeout(2 * time.Second),
		nats.DisconnectErrHandler(func(conn *nats.Conn, err error) {
			r.event("load", "nats-disconnect", "dedicated reconnect client disconnected", map[string]any{
				"conn": name, "url": conn.ConnectedUrlRedacted(), "error": errorString(err),
			})
		}),
		nats.ReconnectHandler(func(conn *nats.Conn) {
			r.event("load", "nats-reconnect", "dedicated reconnect client re-established", map[string]any{
				"conn": name, "url": conn.ConnectedUrlRedacted(),
			})
		}),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			r.event("load", "nats-error", errorString(err), map[string]any{"conn": name})
		}),
	}
	base = append(base, opts...)
	conn, err := nats.Connect(strings.Join(urls, ","), base...)
	if err != nil {
		return nil, fmt.Errorf("connect %s: %w", name, err)
	}
	return conn, nil
}

type reconnectClient struct {
	conn      *nats.Conn
	transport *connectnats.Transport
	client    *connect.Client
	tracker   *connectnats.StreamTracker
	closed    bool
}

func (r *Runner) newReconnectClient(name string, urls []string, natsOpts []nats.Option, transportOpts ...connectnats.Option) (*reconnectClient, error) {
	conn, err := r.reconnectConnect(name, urls, natsOpts...)
	if err != nil {
		return nil, err
	}
	metrics, tracker := connectnats.NewStreamTracker(r.metrics.MetricsForSide("client:reconnect"))
	opts := []connectnats.Option{connectnats.WithMetrics(metrics)}
	opts = append(opts, transportOpts...)
	transport, err := connectnats.NewTransport(conn, opts...)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("new transport %s: %w", name, err)
	}
	return &reconnectClient{conn: conn, transport: transport, client: connect.NewClient(transport), tracker: tracker}, nil
}

func (rc *reconnectClient) close() error {
	if rc == nil || rc.closed {
		return nil
	}
	rc.closed = true
	closeErr := rc.transport.Close()
	deadline := time.Now().Add(2 * time.Second)
	for rc.tracker.Live() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if live := rc.tracker.Live(); live != 0 {
		return fmt.Errorf("reconnect client has %d live streams (started %d ended %d)", live, rc.tracker.Started(), rc.tracker.Ended())
	}
	if rc.conn != nil && !rc.conn.IsClosed() {
		rc.conn.Close()
	}
	return closeErr
}

func (r *Runner) reconnectMethodIndex(svcIdx int, behavior, shape string) int {
	for i := range r.topo.Services[svcIdx].Methods {
		method := &r.topo.Services[svcIdx].Methods[i]
		if behavior != "" {
			if method.Behavior == behavior {
				return i
			}
			continue
		}
		if method.Behavior == model.BehaviorNormal && method.Shape == shape {
			return i
		}
	}
	return -1
}

func (r *Runner) reconnectPlan(id string, svcIdx, methodIdx int, client *connect.Client, expectedCode string) callPlan {
	plan := r.directPlan("load", id, svcIdx, methodIdx, 32, 4, 32)
	plan.ClientOverride = client
	plan.ExpectedCode = expectedCode
	return plan
}

func (r *Runner) reconnectStartCall(plan callPlan) <-chan model.CallRecord {
	done := make(chan model.CallRecord, 1)
	go func() { done <- r.executeCall(plan) }()
	return done
}

func (r *Runner) reconnectWaitCall(done <-chan model.CallRecord, timeout time.Duration, label string) model.CallRecord {
	select {
	case rec := <-done:
		return rec
	case <-time.After(timeout):
		r.reconnectCheck(label+" returns", false, fmt.Sprintf("call did not return within %v", timeout))
		return model.CallRecord{}
	}
}

func reconnectAllowedErrorCode(code string) bool {
	switch code {
	case "unavailable", "deadline_exceeded", "data_loss", "canceled":
		return true
	default:
		return false
	}
}

func (r *Runner) runReconnectPatternsLoad(ctx context.Context) error {
	if err := r.runReconnectLongOutage(ctx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := r.runReconnectMultiEndpoint(ctx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return r.runReconnectStorm(ctx)
}

func (r *Runner) runReconnectLongOutage(ctx context.Context) error {
	limited, err := r.newReconnectClient(
		"chaos-reconnect-limited",
		[]string{r.proxy.URL()},
		[]nats.Option{
			nats.MaxReconnects(2),
			nats.ReconnectWait(40 * time.Millisecond),
			nats.ReconnectJitter(5*time.Millisecond, 10*time.Millisecond),
		},
	)
	if err != nil {
		return err
	}
	slowIdx := r.reconnectMethodIndex(0, model.BehaviorSlow, "")
	if slowIdx < 0 {
		_ = limited.close()
		return errors.New("service 0 has no Slow method")
	}
	plan := r.reconnectPlan("long-outage-pending", 0, slowIdx, limited.client, "")
	plan.Timeout = 3 * time.Second
	done := r.reconnectStartCall(plan)
	time.Sleep(30 * time.Millisecond)
	cutAt := time.Now().UTC()
	r.proxy.Cut()
	rec := r.reconnectWaitCall(done, 3*time.Second, "pending call during long outage")
	time.Sleep(time.Until(cutAt.Add(700 * time.Millisecond)))
	closed := limited.conn.IsClosed()
	restoreAt := time.Now().UTC()
	r.proxy.Restore()
	r.recordReconnectFault("fault-reconnect-limited-cut", "proxy-cut", "proxy:limited-reconnect", cutAt, restoreAt)
	r.reconnectCheck(
		"limited reconnect connection closes permanently past MaxReconnects",
		closed,
		fmt.Sprintf("closed=%t", closed),
	)
	r.reconnectCheck(
		"pending call during long outage ends with a transport error",
		rec.Outcome == model.OutcomeError && reconnectAllowedErrorCode(rec.ErrorCode),
		fmt.Sprintf("outcome=%s code=%s error=%s", rec.Outcome, rec.ErrorCode, rec.ErrorMessage),
	)
	closedRec := r.executeCall(r.reconnectPlan("long-outage-closed-transport", 0, 0, limited.client, "unavailable"))
	r.reconnectCheck(
		"closed transport rejects the next call as unavailable",
		closedRec.Outcome == model.OutcomeError && closedRec.ErrorCode == "unavailable",
		fmt.Sprintf("outcome=%s code=%s error=%s", closedRec.Outcome, closedRec.ErrorCode, closedRec.ErrorMessage),
	)
	if err := limited.close(); err != nil {
		r.reconnectCheck("limited reconnect client resources drain", false, err.Error())
	} else {
		r.reconnectCheck("limited reconnect client resources drain", true, "")
	}

	if err := r.waitConnected(5 * time.Second); err != nil {
		return err
	}
	time.Sleep(100 * time.Millisecond)
	fresh, err := r.newReconnectClient("chaos-reconnect-recovered", []string{r.proxy.URL()}, nil)
	if err != nil {
		return err
	}
	freshRec := r.executeCall(r.reconnectPlan("long-outage-recovered", 0, 0, fresh.client, ""))
	r.reconnectCheck(
		"fresh transport succeeds after the outage",
		freshRec.Outcome == model.OutcomeOK,
		fmt.Sprintf("outcome=%s code=%s error=%s", freshRec.Outcome, freshRec.ErrorCode, freshRec.ErrorMessage),
	)
	if err := fresh.close(); err != nil {
		r.reconnectCheck("fresh reconnect client resources drain", false, err.Error())
	} else {
		r.reconnectCheck("fresh reconnect client resources drain", true, "")
	}
	return nil
}

func (r *Runner) runReconnectMultiEndpoint(ctx context.Context) error {
	proxyA, err := fault.NewProxy("reconnect-endpoint-a", r.natsProc.URL(), rng.SeedFor(r.cfg.Seed, "reconnect-endpoint-a"))
	if err != nil {
		return fmt.Errorf("new endpoint proxy A: %w", err)
	}
	defer proxyA.Close()
	proxyB, err := fault.NewProxy("reconnect-endpoint-b", r.natsProc.URL(), rng.SeedFor(r.cfg.Seed, "reconnect-endpoint-b"))
	if err != nil {
		return fmt.Errorf("new endpoint proxy B: %w", err)
	}
	defer proxyB.Close()
	r.event("load", "reconnect-endpoints", "two loopback endpoints are ready", map[string]any{
		"a": proxyA.URL(),
		"b": proxyB.URL(),
	})

	rc, err := r.newReconnectClient(
		"chaos-reconnect-endpoints",
		[]string{proxyA.URL(), proxyB.URL()},
		[]nats.Option{
			nats.DontRandomize(),
			nats.MaxReconnects(-1),
			nats.ReconnectWait(30 * time.Millisecond),
			nats.ReconnectJitter(5*time.Millisecond, 10*time.Millisecond),
		},
	)
	if err != nil {
		return err
	}
	initial := r.executeCall(r.reconnectPlan("endpoint-initial", 0, 0, rc.client, ""))
	r.reconnectCheck(
		"first endpoint serves the initial call",
		initial.Outcome == model.OutcomeOK,
		fmt.Sprintf("outcome=%s code=%s error=%s", initial.Outcome, initial.ErrorCode, initial.ErrorMessage),
	)
	slowIdx := r.reconnectMethodIndex(0, model.BehaviorSlow, "")
	if slowIdx < 0 {
		_ = rc.close()
		return errors.New("service 0 has no Slow method")
	}
	pendingPlan := r.reconnectPlan("endpoint-failover-pending", 0, slowIdx, rc.client, "")
	pendingPlan.Timeout = 2 * time.Second
	pendingDone := r.reconnectStartCall(pendingPlan)
	time.Sleep(30 * time.Millisecond)
	cutAt := time.Now().UTC()
	proxyA.Cut()
	pendingRec := r.reconnectWaitCall(pendingDone, 4*time.Second, "pending call during endpoint failover")
	connected := false
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if rc.conn.IsConnected() {
			connected = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	failoverRec := r.executeCall(r.reconnectPlan("endpoint-failover-call", 0, 0, rc.client, ""))
	restoreAt := time.Now().UTC()
	proxyA.Restore()
	r.recordReconnectFault("fault-reconnect-endpoint-a", "proxy-cut", "proxy:endpoint-a", cutAt, restoreAt)
	r.reconnectCheck(
		"client reconnects to the second endpoint while the first is cut",
		connected,
		fmt.Sprintf("connected=%t", connected),
	)
	r.reconnectCheck(
		"call after endpoint failover succeeds through the second endpoint",
		failoverRec.Outcome == model.OutcomeOK,
		fmt.Sprintf("outcome=%s code=%s error=%s", failoverRec.Outcome, failoverRec.ErrorCode, failoverRec.ErrorMessage),
	)
	r.reconnectCheck(
		"pending call survives or fails cleanly during endpoint failover",
		pendingRec.ID != "" && (pendingRec.Outcome == model.OutcomeOK ||
			(pendingRec.Outcome == model.OutcomeError && reconnectAllowedErrorCode(pendingRec.ErrorCode))),
		fmt.Sprintf("outcome=%s code=%s error=%s", pendingRec.Outcome, pendingRec.ErrorCode, pendingRec.ErrorMessage),
	)
	if err := rc.close(); err != nil {
		r.reconnectCheck("endpoint failover client resources drain", false, err.Error())
	} else {
		r.reconnectCheck("endpoint failover client resources drain", true, "")
	}
	return nil
}

func (r *Runner) runReconnectStorm(ctx context.Context) error {
	if r.currentMount(mountReplica) == nil {
		return errors.New("replica mount is not running")
	}
	if err := r.shutdownMount(mountReplica); err != nil {
		return err
	}
	stormStart := time.Now().UTC()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			case <-ctx.Done():
				return
			default:
			}
			svcIdx := i % len(r.topo.Services)
			methodIdx := 0
			if i%2 == 1 {
				methodIdx = r.reconnectMethodIndex(svcIdx, "", model.ShapeServer)
				if methodIdx < 0 {
					methodIdx = 0
				}
			}
			plan := r.directPlan("load", fmt.Sprintf("storm-%03d", i), svcIdx, methodIdx, 32, 4, 32)
			plan.Timeout = 1500 * time.Millisecond
			r.executeCall(plan)
			time.Sleep(8 * time.Millisecond)
		}
	}()
	for cycle := 0; cycle < 6; cycle++ {
		r.proxy.Cut()
		time.Sleep(50 * time.Millisecond)
		r.proxy.Restore()
		time.Sleep(60 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	r.proxy.Restore()
	stormEnd := time.Now().UTC()
	r.recordReconnectFault("fault-reconnect-storm", "proxy-flap", "proxy:nats-link", stormStart, stormEnd)
	if err := r.waitConnected(5 * time.Second); err != nil {
		return err
	}
	time.Sleep(150 * time.Millisecond)
	replicaState, err := r.mountOne(mountReplica, append([]int(nil), r.topo.Replica...), false)
	if err != nil {
		return fmt.Errorf("remount replica after storm: %w", err)
	}
	countIdx := r.reconnectMethodIndex(0, "", model.ShapeServer)
	recovery := []model.CallRecord{
		r.executeCall(r.directPlan("load", "storm-recovery-unary", 0, 0, 32, 1, 0)),
		r.executeCall(r.directPlan("load", "storm-recovery-stream", 0, countIdx, 32, 4, 32)),
		r.executeCall(r.directPlan("load", "storm-recovery-replica", r.topo.Replica[0], 0, 32, 1, 0)),
	}
	recoveryOK := true
	detail := ""
	for _, rec := range recovery {
		if rec.Outcome != model.OutcomeOK {
			recoveryOK = false
			detail = fmt.Sprintf("call=%s code=%s error=%s", rec.ID, rec.ErrorCode, rec.ErrorMessage)
			break
		}
	}
	r.reconnectCheck("shared transport and mounts recover after the reconnect storm", recoveryOK, detail)

	repIdx := r.topo.Replica[0]
	repProc := r.topo.Services[repIdx].Methods[0].Spec.Procedure
	primary := r.currentMount(mountPrimary)
	beforePrimary := r.replicaMetricEnded(primary.side, repProc)
	beforeReplica := r.replicaMetricEnded(replicaState.side, repProc)
	for i := 0; i < 32; i++ {
		r.executeCall(r.directPlan("load", fmt.Sprintf("storm-dist-%02d", i), repIdx, 0, 32, 1, 0))
	}
	primaryDelta := r.replicaMetricEnded(primary.side, repProc) - beforePrimary
	replicaDelta := r.replicaMetricEnded(replicaState.side, repProc) - beforeReplica
	r.reconnectCheck(
		"remounted replica rejoins the queue group after the storm",
		primaryDelta > 0 && replicaDelta > 0,
		fmt.Sprintf("primary_delta=%d replica_delta=%d", primaryDelta, replicaDelta),
	)
	return r.runReconnectChurn(ctx)
}

func (r *Runner) runReconnectChurn(ctx context.Context) error {
	slowIdx := r.reconnectMethodIndex(0, model.BehaviorSlow, "")
	if slowIdx < 0 {
		return errors.New("service 0 has no Slow method")
	}
	// Transport.Close aborts a pending call and releases its stream.
	closeClient, err := r.newReconnectClient("chaos-reconnect-churn-close", []string{r.proxy.URL()}, nil)
	if err != nil {
		return err
	}
	closePlan := r.reconnectPlan("churn-close-pending", 0, slowIdx, closeClient.client, "")
	closePlan.Timeout = 2 * time.Second
	closeDone := r.reconnectStartCall(closePlan)
	time.Sleep(20 * time.Millisecond)
	closeAt := time.Now().UTC()
	_ = closeClient.transport.Close()
	closeRec := r.reconnectWaitCall(closeDone, 2*time.Second, "Transport.Close pending call")
	r.recordReconnectFault("fault-reconnect-churn-close", "client-restart", "client:transport", closeAt, time.Now().UTC())
	r.reconnectCheck(
		"Transport.Close aborts the pending call",
		closeRec.Outcome == model.OutcomeError,
		fmt.Sprintf("outcome=%s code=%s error=%s", closeRec.Outcome, closeRec.ErrorCode, closeRec.ErrorMessage),
	)
	if err := closeClient.close(); err != nil {
		r.reconnectCheck("Transport.Close churn resources drain", false, err.Error())
	} else {
		r.reconnectCheck("Transport.Close churn resources drain", true, "")
	}

	// Transport.Shutdown aborts a pending call and releases its stream.
	shutdownClient, err := r.newReconnectClient("chaos-reconnect-churn-shutdown", []string{r.proxy.URL()}, nil)
	if err != nil {
		return err
	}
	shutdownPlan := r.reconnectPlan("churn-shutdown-pending", 0, slowIdx, shutdownClient.client, "")
	shutdownPlan.Timeout = 2 * time.Second
	shutdownDone := r.reconnectStartCall(shutdownPlan)
	time.Sleep(20 * time.Millisecond)
	shutdownAt := time.Now().UTC()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	_ = shutdownClient.transport.Shutdown(shutdownCtx)
	shutdownCancel()
	shutdownRec := r.reconnectWaitCall(shutdownDone, 2*time.Second, "Transport.Shutdown pending call")
	r.recordReconnectFault("fault-reconnect-churn-shutdown", "client-shutdown", "client:transport", shutdownAt, time.Now().UTC())
	r.reconnectCheck(
		"Transport.Shutdown aborts the pending call",
		shutdownRec.Outcome == model.OutcomeError,
		fmt.Sprintf("outcome=%s code=%s error=%s", shutdownRec.Outcome, shutdownRec.ErrorCode, shutdownRec.ErrorMessage),
	)
	if err := shutdownClient.close(); err != nil {
		r.reconnectCheck("Transport.Shutdown churn resources drain", false, err.Error())
	} else {
		r.reconnectCheck("Transport.Shutdown churn resources drain", true, "")
	}

	fresh, err := r.newReconnectClient("chaos-reconnect-churn-fresh", []string{r.proxy.URL()}, nil)
	if err != nil {
		return err
	}
	freshRec := r.executeCall(r.reconnectPlan("churn-fresh-call", 0, 0, fresh.client, ""))
	r.reconnectCheck(
		"new transport succeeds after client churn",
		freshRec.Outcome == model.OutcomeOK,
		fmt.Sprintf("outcome=%s code=%s error=%s", freshRec.Outcome, freshRec.ErrorCode, freshRec.ErrorMessage),
	)
	if err := fresh.close(); err != nil {
		r.reconnectCheck("fresh churn client resources drain", false, err.Error())
	} else {
		r.reconnectCheck("fresh churn client resources drain", true, "")
	}
	return nil
}
