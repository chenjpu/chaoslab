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
	"runtime"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats"
	"github.com/nats-io/nats.go"

	"github.com/chenjpu/chaoslab/internal/fault"
	"github.com/chenjpu/chaoslab/internal/model"
	"github.com/chenjpu/chaoslab/internal/oracle"
	"github.com/chenjpu/chaoslab/internal/resource"
	"github.com/chenjpu/chaoslab/internal/rng"
)

const (
	faultProxyDelay      = "proxy-delay"
	faultProxyDelayC2S   = "proxy-delay-c2s"
	faultProxyDelayS2C   = "proxy-delay-s2c"
	faultProxyCut        = "proxy-cut"
	faultProxyBandwidth  = "proxy-bandwidth"
	faultProxyFlap       = "proxy-flap"
	faultNatsKill        = "nats-kill"
	faultNatsStop        = "nats-stop"
	faultMaxPayload      = "max-payload"
	faultServiceShutdown = "service-shutdown"
	faultClientCancel    = "client-cancel"
	faultClientRestart   = "client-restart"
	faultClientShutdown  = "client-shutdown"
)

type scheduledFault struct {
	kind   string
	offset time.Duration
	window time.Duration
}

type resourceReport struct {
	Baseline     model.ResourceSnapshot `json:"baseline"`
	Final        model.ResourceSnapshot `json:"final"`
	EarlyMetrics model.MetricsSnapshot  `json:"early_metrics"`
	LateMetrics  model.MetricsSnapshot  `json:"late_metrics"`
	Proxy        *fault.Stats           `json:"proxy,omitempty"`
}

// Run executes the complete scenario and returns the run summary. It tears
// down whatever was created even when a phase fails, so callers can always
// inspect the artifacts written before the failure.
func (r *Runner) Run(ctx context.Context) (model.Summary, error) {
	r.startedAt = time.Now().UTC()
	r.setPhase("baseline")
	baseline := resource.Snapshot("baseline")

	var runErr error
	if err := r.setup(ctx); err != nil {
		runErr = fmt.Errorf("setup: %w", err)
		r.warn(runErr.Error())
	} else if err := r.execute(ctx); err != nil {
		runErr = err
		r.warn(err.Error())
	}
	// Snapshot handler state before teardown's Shutdown can cancel handlers and
	// mask a call lifecycle leak.
	r.handlersEnd = r.handlers.snapshot()

	if err := r.teardown(); err != nil {
		if runErr == nil {
			runErr = fmt.Errorf("teardown: %w", err)
		}
		r.warn("teardown: " + err.Error())
	}
	r.waitGoroutines(baseline.Goroutines, 2*time.Second)
	r.setPhase("finished")
	var calls []model.CallRecord
	var outcomes map[string]int
	var callCount int
	var cancels []model.CancelCheck
	if r.cfg.StreamLedger {
		callCount = int(r.ledgerRows.Load())
		outcomes = r.snapshotOutcomes()
		cancels, runErr = r.cancelChecksStream()
		if runErr != nil {
			runErr = fmt.Errorf("cancel checks from calls.jsonl: %w", runErr)
		}
	} else {
		calls = r.snapshotCalls()
		outcomes = make(map[string]int)
		for _, call := range calls {
			outcomes[call.Outcome]++
		}
		callCount = len(calls)
		cancels = r.cancelChecks(calls)
	}
	faults := r.snapshotFaults()
	checks := r.snapshotChecks()
	if cancels == nil {
		cancels = make([]model.CancelCheck, 0)
	}
	if err := r.store.WriteJSON("cancel-checks.json", cancels); err != nil {
		r.warn("artifact: cancel-checks.json: " + err.Error())
	}
	input := oracle.Input{
		Calls:                 calls,
		Faults:                faults,
		MicroChecks:           checks,
		Early:                 r.earlyMetrics,
		Late:                  r.lateMetrics,
		DrainWindow:           r.cfg.DrainWindow,
		ConnectionDrainWindow: r.cfg.ConnectionDrainWindow,
		Handlers:              r.handlersEnd,
		Cancels:               cancels,
	}
	var report model.OracleReport
	if r.cfg.StreamLedger {
		var evalErr error
		report, evalErr = oracle.EvaluateObservedStream(input, r.streamStoredCalls)
		if evalErr != nil && runErr == nil {
			runErr = fmt.Errorf("evaluate streamed calls: %w", evalErr)
		}
	} else {
		report = oracle.EvaluateObserved(input)
	}
	if checks == nil {
		checks = make([]model.MicroCheck, 0)
	}
	if err := r.store.WriteJSON("micro-checks.json", checks); err != nil {
		r.warn("artifact: micro-checks.json: " + err.Error())
	}

	// Drop every reference the run kept to its ledger, including the local
	// slices, so the final resource snapshot measures what the framework and
	// runtime retained rather than this harness's own records.
	r.releaseRunState()
	calls, checks = nil, nil
	runtime.GC()

	final := resource.Snapshot("final")
	resourceVerdict := oracle.EvaluateResources(baseline, final)
	report.Strict = append(report.Strict, resourceVerdict.Strict...)
	report.Lenient = append(report.Lenient, resourceVerdict.Lenient...)
	summary := r.buildSummary(r.startedAt, report, callCount, outcomes, faults)

	resources := resourceReport{
		Baseline:     baseline,
		Final:        final,
		EarlyMetrics: r.earlyMetrics,
		LateMetrics:  r.lateMetrics,
	}
	if r.proxy != nil {
		stats := r.proxy.Stats()
		resources.Proxy = &stats
	}
	if err := r.store.WriteJSON("resources.json", resources); err != nil {
		r.warn("artifact: resources.json: " + err.Error())
	}
	if err := r.store.WriteGoroutines("goroutines.txt"); err != nil {
		r.warn("artifact: goroutines.txt: " + err.Error())
	}
	faults = nil
	runtime.GC()
	if err := r.store.WriteHeap("heap.pprof"); err != nil {
		r.warn("artifact: heap.pprof: " + err.Error())
	}

	return summary, runErr
}

func (r *Runner) execute(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.cfg.Scenario == openingCancelScenario {
		return r.executeOpeningCancel(ctx)
	}
	if r.cfg.Scenario == lateFrameScenario {
		return r.executeLateFrame(ctx)
	}
	if r.cfg.Scenario == creditStallScenario {
		return r.executeCreditStall(ctx)
	}
	if r.cfg.Scenario == slowConsumerScenario {
		return r.executeSlowConsumer(ctx)
	}
	if r.cfg.Scenario == restartOpeningScenario {
		return r.executeRestartOpening(ctx)
	}
	if r.cfg.Scenario == callbackPanicScenario {
		return r.executeCallbackPanic(ctx)
	}
	if r.cfg.Scenario == protocolAdversarialScenario {
		return r.executeProtocolAdversarial(ctx)
	}
	if r.cfg.Scenario == cancelLossScenario {
		return r.executeCancelLoss(ctx)
	}
	if r.cfg.Scenario == resourceLimitsScenario {
		return r.executeResourceLimits(ctx)
	}
	if r.cfg.Scenario == replicaFailoverScenario {
		return r.executeReplicaFailover(ctx)
	}
	if r.cfg.Scenario == reconnectPatternsScenario {
		return r.executeReconnectPatterns(ctx)
	}
	if r.cfg.Scenario == burstScenario {
		return r.executeBurst(ctx)
	}
	if r.cfg.Scenario == compoundFaultsScenario {
		return r.executeCompoundFaults(ctx)
	}
	if r.cfg.Scenario == clusterSmokeScenario {
		return r.executeClusterSmoke(ctx)
	}
	if r.cfg.Scenario == clusterFaultsScenario {
		return r.executeClusterFaults(ctx)
	}
	if r.cfg.Scenario == clusterNetworkFaultsScenario {
		return r.executeClusterNetworkFaults(ctx)
	}
	if r.cfg.Scenario == clusterReloadScenario {
		return r.executeClusterReload(ctx)
	}
	if r.cfg.Scenario == clusterAuthScenario {
		return r.executeClusterAuth(ctx)
	}
	if r.cfg.Scenario == clusterTLSLeafScenario {
		return r.executeClusterTLSLeaf(ctx)
	}
	if r.cfg.Scenario == clusterTLSGatewayScenario {
		return r.executeClusterTLSGateway(ctx)
	}
	if r.cfg.Scenario == clusterCertRotationScenario {
		return r.executeClusterCertRotation(ctx)
	}
	if r.cfg.Scenario == clusterGatewayScenario {
		return r.executeClusterGateway(ctx)
	}
	if r.cfg.Scenario == clusterGatewayFaultsScenario {
		return r.executeClusterGatewayFaults(ctx)
	}
	if r.cfg.Scenario == clusterLinkFaultsScenario {
		return r.executeClusterLinkFaults(ctx)
	}
	if r.cfg.Scenario == clusterLeafFaultsScenario {
		return r.executeClusterLeafFaults(ctx)
	}
	if r.cfg.Scenario == soakScenario {
		return r.executeSoak(ctx)
	}

	r.setPhase("probe")
	r.event("probe", "phase-begin", "initial functional probes", nil)
	if err := r.runProbeSet(ctx, "probe", "init", true, true); err != nil {
		return err
	}
	r.waitQuiescent(3 * time.Second)
	r.runMicroChecks("initial", "")
	r.event("probe", "phase-end", "initial functional probes complete", map[string]any{
		"ledger_rows": r.ledgerRows.Load(),
	})
	r.earlyMetrics = r.metrics.Snapshot("early", int(r.ledgerRows.Load()))
	if err := r.store.WriteJSON("metrics-early.json", r.earlyMetrics); err != nil {
		r.warn("artifact: metrics-early.json: " + err.Error())
	}

	r.setPhase("load")
	r.event("load", "phase-begin", "concurrent load started", map[string]any{
		"workers":      r.cfg.Workers,
		"duration":     r.cfg.Duration.String(),
		"faults":       append([]string(nil), r.cfg.FaultSet...),
		"services":     len(r.topo.Services),
		"stream_range": fmt.Sprintf("%d-%d", r.profile.streamMin, r.profile.streamMax),
	})
	if err := r.runLoad(ctx); err != nil {
		return err
	}
	r.waitQuiescent(r.drainWindow())
	r.event("load", "phase-end", "concurrent load drained", map[string]any{
		"ledger_rows": r.ledgerRows.Load(),
	})

	lastFaultEnd := model.FaultWindowsEnd(r.snapshotFaults())
	if !lastFaultEnd.IsZero() {
		wait := time.Until(lastFaultEnd.Add(r.cfg.Settle))
		if wait > 0 {
			r.event("recovery", "settle", "waiting for the recovery grace period", map[string]any{
				"settle": r.cfg.Settle.String(),
			})
			if err := sleepCtx(ctx, wait); err != nil {
				return err
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	r.setPhase("recovery")
	r.event("recovery", "phase-begin", "post-fault recovery probes", nil)
	if err := r.runProbeSet(ctx, "recovery", "", true, false); err != nil {
		return err
	}
	// A payload above the degraded max_payload must work again once the
	// baseline server configuration is restored.
	r.executeCall(r.directPlan("recovery", "large-payload", 0, 0, degradedMaxPayload+32<<10, 1, 0))
	r.waitQuiescent(3 * time.Second)
	r.event("recovery", "phase-end", "post-fault recovery probes complete", map[string]any{
		"ledger_rows": r.ledgerRows.Load(),
	})

	r.setPhase("post")
	r.event("post", "phase-begin", "post-fault failure-behavior probes", nil)
	if err := r.runProbeSet(ctx, "post", "", false, true); err != nil {
		return err
	}
	r.waitQuiescent(3 * time.Second)
	r.event("post", "phase-end", "post-fault failure-behavior probes complete", map[string]any{
		"ledger_rows": r.ledgerRows.Load(),
	})

	r.finishFinalPhase()
	return nil
}

// finishFinalPhase waits for residual streams to drain, captures the final
// micro discovery checks, and records the late metrics snapshot. Draining
// before the STATS snapshot keeps the oracle's STATS-versus-metrics
// reconciliation at one stable point in time: a server stream orphaned by a
// lost opening handshake can outlive the ordinary drain window until the
// client-declared call deadline.
func (r *Runner) finishFinalPhase() {
	r.setPhase("final")
	if err := r.waitConnected(3 * time.Second); err != nil {
		r.warn("final: " + err.Error())
	}
	r.waitQuiescent(r.drainWindow() + r.cfg.CallTimeout)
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
}

// runProbeSet runs deterministic, sequential calls over either the normal
// methods, the failure-behavior methods, or both.
func (r *Runner) runProbeSet(ctx context.Context, phase, prefix string, normal, extras bool) error {
	for si := range r.topo.Services {
		service := &r.topo.Services[si]
		for mi := range service.Methods {
			if err := ctx.Err(); err != nil {
				return err
			}
			method := &service.Methods[mi]
			if method.Behavior == model.BehaviorNormal {
				if !normal {
					continue
				}
			} else if !extras {
				continue
			}
			suffix := service.Token + "-" + method.Name
			if prefix != "" {
				suffix = prefix + "-" + suffix
			}
			payloadSize := 64 + (si*7+mi*13)%97
			streamCount := 1
			switch method.Shape {
			case model.ShapeServer:
				streamCount = 4 + (si+mi)%3
			case model.ShapeClient, model.ShapeBidi:
				streamCount = 3 + (si+mi)%3
			}
			plan := r.directPlan(phase, suffix, si, mi, payloadSize, streamCount, 64)
			r.executeCall(plan)
		}
	}
	return nil
}

// faultProbeLoop keeps a deterministic mix of calls arriving for the whole
// active fault window. Load workers can all be parked in a call whose reply was
// lost to an at-most-once disconnect; these probes guarantee every fault is
// still exercised while it is active.
func (r *Runner) faultProbeLoop(stop <-chan struct{}, seq int64, kind string) {
	timeout := 1 * time.Second
	if r.cfg.CallTimeout < timeout {
		timeout = r.cfg.CallTimeout
	}
	type step struct {
		name      string
		methodIdx int
		payload   int
		streams   int
	}
	steps := []step{
		{name: "unary", methodIdx: 0, payload: 64, streams: 1},
		{name: "client", methodIdx: 1, payload: 16, streams: 4},
		{name: "server", methodIdx: 2, payload: 0, streams: 8},
		{name: "bidi", methodIdx: 3, payload: 32, streams: 4},
	}
	if kind == faultMaxPayload {
		// A payload above degradedMaxPayload proves the lowered cap is seen
		// by the client transport. Other faults skip it so one large probe
		// does not monopolize a bandwidth-limited shared connection.
		large := step{name: "large", methodIdx: 0, payload: degradedMaxPayload + 32<<10, streams: 1}
		steps = append([]step{large}, steps...)
	}
	for cycle := 0; ; cycle++ {
		select {
		case <-stop:
			return
		default:
		}
		svcIdx := int((uint64(seq)*7 + uint64(cycle)) % uint64(len(r.topo.Services)))
		for _, st := range steps {
			select {
			case <-stop:
				return
			default:
			}
			suffix := fmt.Sprintf("fault-%02d-%s-c%03d-%s", seq, kind, cycle, st.name)
			plan := r.directPlan("load", suffix, svcIdx, st.methodIdx, st.payload, st.streams, 16)
			plan.Timeout = timeout
			r.executeCall(plan)
		}
		timer := time.NewTimer(15 * time.Millisecond)
		select {
		case <-stop:
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func sleepUntil(ctx context.Context, at time.Time) error {
	return sleepCtx(ctx, time.Until(at))
}

func (r *Runner) buildFaultSchedule() []scheduledFault {
	if len(r.cfg.FaultSet) == 0 {
		return nil
	}
	duration := r.cfg.Duration
	warm := duration * 10 / 100
	tail := duration * 12 / 100
	usable := duration - warm - tail
	slot := usable / time.Duration(len(r.cfg.FaultSet))
	window := slot * 55 / 100
	if window > 15*time.Second {
		window = 15 * time.Second
	}
	if window < 250*time.Millisecond {
		window = 250 * time.Millisecond
	}
	if window > slot {
		window = slot
	}
	schedule := make([]scheduledFault, 0, len(r.cfg.FaultSet))
	for i, kind := range r.cfg.FaultSet {
		offset := warm + time.Duration(i)*slot + (slot-window)/2
		schedule = append(schedule, scheduledFault{kind: kind, offset: offset, window: window})
	}
	return schedule
}

func (r *Runner) runLoad(ctx context.Context) error {
	schedule := r.buildFaultSchedule()
	loadStart := time.Now()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < r.cfg.Workers; i++ {
		worker := &loadWorker{
			id:       i,
			rng:      rng.New(rng.SeedFor(r.cfg.Seed, fmt.Sprintf("load:%s:%s:%d", r.cfg.Scenario, r.cfg.Level, i))),
			services: r.topo.Services,
		}
		wg.Add(1)
		go func(w *loadWorker) {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				default:
				}
				plan := w.next(r.profile)
				r.executeCall(plan)
			}
		}(worker)
	}

	faultDone := make(chan struct{})
	var faultErr error
	go func() {
		defer close(faultDone)
		for _, item := range schedule {
			if err := sleepUntil(ctx, loadStart.Add(item.offset)); err != nil {
				return
			}
			if err := r.runFault(ctx, item.kind, item.window); err != nil {
				faultErr = err
				return
			}
		}
	}()

	timer := time.NewTimer(time.Until(loadStart.Add(r.cfg.Duration)))
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
	timer.Stop()
	close(stop)
	wg.Wait()
	<-faultDone
	r.probeWG.Wait()

	if faultErr != nil && !errors.Is(faultErr, context.Canceled) {
		return fmt.Errorf("fault injection: %w", faultErr)
	}
	return ctx.Err()
}

func (r *Runner) runFault(ctx context.Context, kind string, active time.Duration) error {
	started := time.Now().UTC()
	seq := r.faultSeq.Add(1)
	win := model.FaultWindow{
		ID:            fmt.Sprintf("fault-%02d-%s", seq, kind),
		Kind:          kind,
		Target:        r.faultTarget(kind),
		StartedAt:     started,
		StartedUnixMS: started.UnixMilli(),
	}
	activeKinds := r.activeFaultKinds()
	r.beginFault(kind)
	r.event("load", "fault-begin", kind, map[string]any{
		"id":            win.ID,
		"target":        win.Target,
		"planned":       active.String(),
		"active_faults": activeKinds,
	})
	if len(activeKinds) > 0 {
		r.event("load", "fault-overlap", "fault starts while another is active", map[string]any{
			"id":            win.ID,
			"kind":          kind,
			"active_faults": activeKinds,
		})
	}
	probeStop := make(chan struct{})
	r.probeWG.Add(1)
	go func() {
		defer r.probeWG.Done()
		r.faultProbeLoop(probeStop, seq, kind)
	}()

	var err error
	func() {
		defer func() {
			if p := recover(); p != nil {
				err = fmt.Errorf("fault %s panicked: %v", kind, p)
			}
		}()
		err = r.applyFault(ctx, kind, active, seq)
	}()
	close(probeStop)

	ended := time.Now().UTC()
	win.EndedAt = ended
	win.EndedUnixMS = ended.UnixMilli()
	win.DurationMS = float64(ended.Sub(started).Microseconds()) / 1000
	if err != nil {
		win.Error = err.Error()
		if !errors.Is(err, context.Canceled) {
			r.warn("fault " + kind + ": " + err.Error())
		}
	}
	r.endFault(kind)
	r.recordFault(win)
	r.event("load", "fault-end", kind, map[string]any{
		"id":          win.ID,
		"duration_ms": win.DurationMS,
		"error":       win.Error,
	})
	return err
}

func (r *Runner) faultTarget(kind string) string {
	switch kind {
	case faultProxyDelay, faultProxyDelayC2S, faultProxyDelayS2C,
		faultProxyCut, faultProxyBandwidth, faultProxyFlap:
		return "proxy:nats-link"
	case faultNatsKill, faultNatsStop, faultMaxPayload:
		return "nats-server"
	case faultServiceShutdown:
		return "mount:" + mountPrimary
	case faultClientCancel, faultClientRestart, faultClientShutdown:
		return "client:transport"
	default:
		return "unknown"
	}
}

func (r *Runner) applyFault(ctx context.Context, kind string, active time.Duration, seq int64) error {
	switch kind {
	case faultProxyDelay:
		return r.delayProxy(ctx, active, proxyDelay, proxyDelay)
	case faultProxyDelayC2S:
		return r.delayProxy(ctx, active, proxyDelay, 0)
	case faultProxyDelayS2C:
		return r.delayProxy(ctx, active, 0, proxyDelay)
	case faultProxyCut:
		r.proxy.Cut()
		defer r.proxy.Restore()
		return sleepCtx(ctx, active)
	case faultProxyBandwidth:
		r.proxy.SetRateLimit(bandwidthCap)
		defer r.proxy.ResetLink()
		return sleepCtx(ctx, active)
	case faultProxyFlap:
		return r.flapProxy(ctx, active)
	case faultNatsKill:
		return r.restartNats(ctx, active, false)
	case faultNatsStop:
		return r.restartNats(ctx, active, true)
	case faultMaxPayload:
		return r.degradeMaxPayload(ctx, active, seq)
	case faultServiceShutdown:
		return r.remountAfterShutdown(ctx, active)
	case faultClientCancel:
		// executeCall consults activeFault[client-cancel] and installs a
		// short-lived cancel/deadline context for each call in this window.
		return sleepCtx(ctx, active)
	case faultClientRestart:
		return r.rebuildClient(ctx, active, false)
	case faultClientShutdown:
		return r.rebuildClient(ctx, active, true)
	default:
		return fmt.Errorf("unknown fault %q", kind)
	}
}

// delayProxy applies the base latency and seeded jitter for the active window,
// then clears the link. A zero direction stays undelayed.
func (r *Runner) delayProxy(ctx context.Context, active, clientToServer, serverToClient time.Duration) error {
	r.proxy.SetDirectionalLatency(clientToServer, serverToClient)
	r.proxy.SetJitter(proxyJitter)
	defer r.proxy.ResetLink()
	return sleepCtx(ctx, active)
}

// flapProxy cycles the link between cut and restored while the fault window is
// active, so peers see repeated disconnects and reconnect races.
func (r *Runner) flapProxy(ctx context.Context, active time.Duration) error {
	deadline := time.Now().Add(active)
	const downFor = 140 * time.Millisecond
	const upFor = 160 * time.Millisecond
	defer r.proxy.Restore()
	for {
		r.proxy.Cut()
		if err := sleepCtx(ctx, minDuration(downFor, time.Until(deadline))); err != nil {
			return err
		}
		r.proxy.Restore()
		if !time.Now().Before(deadline) {
			return nil
		}
		if err := sleepCtx(ctx, minDuration(upFor, time.Until(deadline))); err != nil {
			return err
		}
		if !time.Now().Before(deadline) {
			return nil
		}
	}
}

func minDuration(a, b time.Duration) time.Duration {
	if b < a {
		return b
	}
	return a
}

// degradeMaxPayload restarts nats-server with a lower max_payload for the
// planned window and always restores the baseline configuration afterwards.
func (r *Runner) degradeMaxPayload(ctx context.Context, active time.Duration, seq int64) error {
	if r.natsProc == nil {
		return errors.New("nats-server process is not running")
	}
	degradedConf, err := r.writeNatsConf("nats-degraded.conf", degradedMaxPayload)
	if err != nil {
		return err
	}
	started := time.Now()
	var errs []error
	addErr := func(e error) {
		if e != nil {
			errs = append(errs, e)
		}
	}
	down := func(reason string) {
		pid := r.natsProc.Pid()
		addErr(r.natsProc.Kill())
		r.event("load", "nats-down", "nats-server stopped for max_payload change", map[string]any{
			"pid":    pid,
			"reason": reason,
		})
	}
	up := func(conf string, maxPayload int) error {
		if err := r.natsProc.RestartWithConfig(conf, 10*time.Second); err != nil {
			return fmt.Errorf("restart nats-server (max_payload %d): %w", maxPayload, err)
		}
		r.event("load", "nats-up", "nats-server restarted", map[string]any{
			"pid":         r.natsProc.Pid(),
			"max_payload": maxPayload,
		})
		return nil
	}

	down("degrade")
	if err := up(degradedConf, degradedMaxPayload); err != nil {
		addErr(err)
	} else {
		// Let connections that survived the restart reconnect before the
		// oversized probe. A connection nats.go closed permanently after a
		// Maximum Payload Violation is rebuilt only once the baseline
		// max_payload is restored.
		r.waitConnectedOrClosed(500 * time.Millisecond)
		r.event("load", "max-payload-degraded", "nats-server max_payload lowered", map[string]any{
			"max_payload": degradedMaxPayload,
		})
		// Synchronously probe the degraded server so every short fault window
		// records at least one oversized request while the cap is lowered.
		remaining := time.Until(started.Add(active))
		probeTimeout := minDuration(time.Second, remaining)
		if probeTimeout < 200*time.Millisecond {
			probeTimeout = 200 * time.Millisecond
		}
		probePlan := r.directPlan("load", fmt.Sprintf("fault-%02d-max-payload-degraded", seq), 0, 0, degradedMaxPayload+32<<10, 1, 0)
		probePlan.Timeout = probeTimeout
		rec := r.executeCall(probePlan)
		r.event("load", "max-payload-probe", "oversized probe during degraded max_payload", map[string]any{
			"call":       rec.ID,
			"outcome":    rec.Outcome,
			"error_code": rec.ErrorCode,
			"payload":    rec.PayloadBytes,
		})
		if rec.Outcome == model.OutcomeOK {
			r.warn("max-payload: oversized probe unexpectedly succeeded while max_payload was degraded")
		}
		addErr(sleepUntil(ctx, started.Add(active)))
	}
	down("restore")
	if err := up(r.natsBaseConf, baselineMaxPayload); err != nil {
		addErr(err)
	} else {
		if err := r.repairClosedConnections(); err != nil {
			addErr(err)
		}
		addErr(r.waitConnected(5 * time.Second))
	}
	return errors.Join(errs...)
}

// waitConnectedOrClosed waits until every tracked connection is either
// reconnected or permanently closed. It gives up after timeout so a closed
// connection never blocks the degraded max_payload window.
func (r *Runner) waitConnectedOrClosed(timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		pending := false
		for _, entry := range r.connectedConns() {
			if !entry.conn.IsConnected() && !entry.conn.IsClosed() {
				pending = true
				break
			}
		}
		if !pending {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// repairClosedConnections rebuilds the client, mount, and monitor connections
// that nats.go closed permanently with a protocol error while max_payload was
// degraded. A maximum payload violation is fatal to a nats.go connection, so
// these connections never reconnect on their own after the baseline config is
// restored. Mount connections are remounted with a new generation so their
// metrics side and micro discovery identity match the new connection.
func (r *Runner) repairClosedConnections() error {
	var errs []error
	r.clientMu.RLock()
	clientConn := r.clientConn
	r.clientMu.RUnlock()
	if clientConn == nil || clientConn.IsClosed() {
		oldTransport, oldConn, err := r.swapClientTransport()
		if err != nil {
			errs = append(errs, fmt.Errorf("rebuild client connection: %w", err))
		} else {
			if oldTransport != nil {
				if closeErr := oldTransport.Close(); closeErr != nil {
					errs = append(errs, fmt.Errorf("close old client transport: %w", closeErr))
				}
			}
			if oldConn != nil && !oldConn.IsClosed() {
				oldConn.Close()
			}
			r.event("load", "connection-repair", "client connection rebuilt after max_payload protocol close", map[string]any{
				"target": "client",
			})
		}
	}
	mounts := []string{mountPrimary}
	if len(r.topo.Replica) > 0 {
		mounts = append(mounts, mountReplica)
	}
	for _, name := range mounts {
		conn := r.mountConns[name]
		if conn != nil && !conn.IsClosed() {
			continue
		}
		if err := r.rebuildMountConnection(name); err != nil {
			errs = append(errs, err)
		}
	}
	if r.monitorConn == nil || r.monitorConn.IsClosed() {
		monitor, err := r.connectNats("chaos-monitor-repair")
		if err != nil {
			errs = append(errs, fmt.Errorf("rebuild monitor connection: %w", err))
		} else {
			r.monitorConn = monitor
			r.event("load", "connection-repair", "monitor connection rebuilt after max_payload protocol close", map[string]any{
				"target": "monitor",
			})
		}
	}
	return errors.Join(errs...)
}

// rebuildMountConnection shuts down the service mounted on a permanently
// closed connection, dials a fresh connection, and mounts a new generation on
// the same mount name.
func (r *Runner) rebuildMountConnection(name string) error {
	services := allServiceIndexes(len(r.topo.Services))
	withMicro := true
	if name == mountReplica {
		services = append([]int(nil), r.topo.Replica...)
		withMicro = false
	}
	if old := r.currentMount(name); old != nil && old.service != nil {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := old.service.Shutdown(sctx)
		cancel()
		if err != nil {
			return fmt.Errorf("shutdown mount %s on closed connection: %w", name, err)
		}
		r.event("load", "mount-shutdown", "service mount shut down", map[string]any{
			"mount": name,
			"side":  old.side,
			"error": "",
		})
	}
	if oldConn := r.mountConns[name]; oldConn != nil && !oldConn.IsClosed() {
		oldConn.Close()
	}
	conn, err := r.connectNats("chaos-mount-" + name + "-repair")
	if err != nil {
		return fmt.Errorf("reconnect mount %s: %w", name, err)
	}
	r.mountConns[name] = conn
	started := time.Now()
	state, err := r.mountOne(name, services, withMicro)
	if err != nil {
		return fmt.Errorf("remount %s after connection repair: %w", name, err)
	}
	r.event("load", "connection-repair", "mount connection rebuilt after max_payload protocol close", map[string]any{
		"target":     "mount:" + name,
		"side":       state.side,
		"elapsed_ms": float64(time.Since(started).Microseconds()) / 1000,
	})
	return nil
}

// rebuildClient swaps in a fresh transport and client, then closes or shuts
// down the previous transport so calls in flight observe a deliberate stop.
func (r *Runner) rebuildClient(ctx context.Context, active time.Duration, graceful bool) error {
	started := time.Now()
	oldTransport, oldConn, err := r.swapClientTransport()
	if err != nil {
		return err
	}
	var stopErr error
	if graceful {
		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		stopErr = oldTransport.Shutdown(sctx)
		cancel()
	} else {
		stopErr = oldTransport.Close()
	}
	if oldConn != nil && !oldConn.IsClosed() {
		oldConn.Close()
	}
	r.event("load", "client-restart", "client transport rebuilt", map[string]any{
		"graceful":    graceful,
		"stop_error":  errorString(stopErr),
		"rebuild_ms":  float64(time.Since(started).Microseconds()) / 1000,
		"new_conn_ok": r.connectedClient(),
	})
	sleepErr := sleepUntil(ctx, started.Add(active))
	return errors.Join(stopErr, sleepErr)
}

// swapClientTransport creates a new NATS connection, transport, and client,
// installs them atomically, and returns the previous transport and connection.
func (r *Runner) swapClientTransport() (*connectnats.Transport, *nats.Conn, error) {
	conn, err := r.connectNats("chaos-client-rebuild")
	if err != nil {
		return nil, nil, err
	}
	transport, err := connectnats.NewTransport(conn, connectnats.WithMetrics(r.metrics.MetricsForSide(sideClient)))
	if err != nil {
		conn.Close()
		return nil, nil, fmt.Errorf("NewTransport (rebuild): %w", err)
	}
	client := connect.NewClient(transport)
	r.clientMu.Lock()
	oldTransport := r.transport
	oldConn := r.clientConn
	r.transport = transport
	r.client = client
	r.clientConn = conn
	r.clientMu.Unlock()
	if oldTransport == nil {
		_ = transport.Close()
		conn.Close()
		return nil, nil, errors.New("client transport was not initialized")
	}
	return oldTransport, oldConn, nil
}

func (r *Runner) connectedClient() bool {
	r.clientMu.RLock()
	conn := r.clientConn
	r.clientMu.RUnlock()
	return conn != nil && conn.IsConnected()
}

func faultDownDuration(active time.Duration) time.Duration {
	down := active * 60 / 100
	if down > 6*time.Second {
		down = 6 * time.Second
	}
	if down < 200*time.Millisecond {
		down = 200 * time.Millisecond
	}
	return down
}

func (r *Runner) restartNats(ctx context.Context, active time.Duration, graceful bool) error {
	if r.natsProc == nil {
		return errors.New("nats-server process is not running")
	}
	down := faultDownDuration(active)
	pid := r.natsProc.Pid()
	started := time.Now()
	if graceful {
		if err := r.natsProc.StopGraceful(2 * time.Second); err != nil {
			r.event("load", "nats-stop-fallback", err.Error(), map[string]any{"pid": pid})
			r.warn("nats-stop: " + err.Error())
		}
	} else if err := r.natsProc.Kill(); err != nil {
		return fmt.Errorf("kill nats-server pid %d: %w", pid, err)
	}
	r.event("load", "nats-down", "nats-server stopped", map[string]any{
		"pid":      pid,
		"graceful": graceful,
		"down":     down.String(),
	})
	if err := sleepCtx(ctx, down); err != nil {
		if restartErr := r.natsProc.Restart(10 * time.Second); restartErr != nil {
			return errors.Join(err, restartErr)
		}
		_ = r.waitConnected(5 * time.Second)
		return err
	}
	if err := r.natsProc.Restart(10 * time.Second); err != nil {
		return fmt.Errorf("restart nats-server: %w", err)
	}
	r.event("load", "nats-up", "nats-server restarted", map[string]any{
		"pid":       r.natsProc.Pid(),
		"restarted": time.Since(started).String(),
	})
	if err := r.waitConnected(5 * time.Second); err != nil {
		return err
	}
	return nil
}

func (r *Runner) remountAfterShutdown(ctx context.Context, active time.Duration) error {
	var errs []error
	if err := r.shutdownMount(mountPrimary); err != nil {
		errs = append(errs, err)
	}
	downErr := sleepCtx(ctx, active)
	started := time.Now()
	state, mountErr := r.mountOne(mountPrimary, allServiceIndexes(len(r.topo.Services)), true)
	if mountErr != nil {
		errs = append(errs, mountErr)
	} else {
		r.event("load", "remount", "primary mount restored", map[string]any{
			"side":       state.side,
			"elapsed_ms": float64(time.Since(started).Microseconds()) / 1000,
		})
	}
	if downErr != nil {
		errs = append(errs, downErr)
	}
	return errors.Join(errs...)
}

func (r *Runner) shutdownMount(name string) error {
	state := r.currentMount(name)
	if state == nil || state.service == nil {
		return fmt.Errorf("mount %s is not running", name)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := time.Now()
	err := state.service.Shutdown(ctx)
	r.event("load", "mount-shutdown", "service mount shut down", map[string]any{
		"mount":      name,
		"side":       state.side,
		"elapsed_ms": float64(time.Since(started).Microseconds()) / 1000,
		"error":      errorString(err),
	})
	if err != nil {
		return fmt.Errorf("shutdown mount %s: %w", name, err)
	}
	return nil
}

func errorString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
