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
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/chenjpu/chaoslab/internal/model"
	"github.com/chenjpu/chaoslab/internal/rng"
)

const (
	openingReadyDelay         = 50 * time.Millisecond
	openingActionDelay        = 5 * time.Millisecond
	openingServerStreamCount  = 100
	openingStreamSendCount    = 2
	openingResponseWait       = 3 * time.Second
	openingTransportStopLimit = 2 * time.Second
)

var openingCancelVariants = []string{
	"receive-ctx-cancel",
	"receive-close",
	"receive-deadline",
	"send-ctx-cancel",
	"send-close",
	"send-deadline",
	"transport-close",
	"transport-shutdown",
}

// executeOpeningCancel is the targeted opening-handshake scenario. Unlike the
// generic profiles it drives one deterministic termination variant per call:
// the proxy delays server->client ready so every call is terminated while its
// handshake is still in flight, then checks the client error, server cancel and
// final registry/metrics drain through the normal oracle.
func (r *Runner) executeOpeningCancel(ctx context.Context) error {
	r.setPhase("probe")
	r.event("probe", "phase-begin", "initial micro discovery probes", nil)
	r.runMicroChecks("initial", "")
	r.earlyMetrics = r.metrics.Snapshot("early", int(r.ledgerRows.Load()))
	if err := r.store.WriteJSON("metrics-early.json", r.earlyMetrics); err != nil {
		r.warn("artifact: metrics-early.json: " + err.Error())
	}

	r.setPhase("load")
	r.event("load", "phase-begin", "opening-cancel targeted load started", map[string]any{
		"workers":     r.cfg.Workers,
		"duration":    r.cfg.Duration.String(),
		"variants":    append([]string(nil), openingCancelVariants...),
		"ready_delay": openingReadyDelay.String(),
	})
	if err := r.runOpeningCancelLoad(ctx); err != nil {
		return err
	}
	r.waitQuiescent(r.drainWindow())
	r.event("load", "phase-end", "opening-cancel targeted load drained", map[string]any{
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

func (r *Runner) runOpeningCancelLoad(ctx context.Context) error {
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < r.cfg.Workers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			workerRNG := rng.New(rng.SeedFor(r.cfg.Seed, fmt.Sprintf("opening-cancel:%d", workerID)))
			for callIdx := 0; ; callIdx++ {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				default:
				}
				variant := openingCancelVariants[(workerID+callIdx+int(r.cfg.Seed))%len(openingCancelVariants)]
				svcIdx := (workerID*3 + callIdx + int(r.cfg.Seed)) % len(r.topo.Services)
				shape := model.ShapeServer
				streamCount := openingServerStreamCount
				if strings.HasPrefix(variant, "send-") {
					shape = model.ShapeClient
					streamCount = openingStreamSendCount
				}
				methodIdx := openingMethodIndex(&r.topo.Services[svcIdx], shape)
				if methodIdx < 0 {
					continue
				}
				expected := "canceled"
				if strings.HasSuffix(variant, "deadline") {
					expected = "deadline_exceeded"
				}
				plan := callPlan{
					ID:             fmt.Sprintf("opening-cancel-%s-w%02d-c%05d", variant, workerID, callIdx),
					Phase:          "load",
					ServiceIdx:     svcIdx,
					MethodIdx:      methodIdx,
					Shape:          shape,
					Behavior:       model.BehaviorNormal,
					PayloadSeed:    workerRNG.Uint64(),
					StreamCount:    streamCount,
					ExpectedCode:   expected,
					Timeout:        r.cfg.CallTimeout,
					OpeningVariant: variant,
					ExpectCancel:   true,
				}
				r.executeCall(plan)
				// A delayed ready frame is serialized on the shared client
				// connection. Pace each worker so grace routes are never
				// queued behind more ready frames than one grace window can
				// hold under high concurrency.
				if err := sleepCtx(ctx, 2*openingReadyDelay*time.Duration(r.cfg.Workers)); err != nil {
					return
				}
			}
		}(i)
	}
	timer := time.NewTimer(r.cfg.Duration)
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
	timer.Stop()
	close(stop)
	wg.Wait()
	return ctx.Err()
}

func openingMethodIndex(service *ServiceDef, shape string) int {
	for i := range service.Methods {
		if service.Methods[i].Shape == shape && service.Methods[i].Behavior == model.BehaviorNormal {
			return i
		}
	}
	return -1
}

func (r *Runner) invokeOpeningCancel(ctx context.Context, method *MethodDef, plan callPlan) invokeResult {
	if strings.HasPrefix(plan.OpeningVariant, "transport-") {
		return r.invokeOpeningTransportStop(ctx, method, plan)
	}
	client := r.currentClient()
	if strings.HasPrefix(plan.OpeningVariant, "send-") {
		return invokeOpeningSend(ctx, client, method, plan)
	}
	return invokeOpeningReceive(ctx, client, method, plan)
}

func openingCallContext(ctx context.Context, variant string) (context.Context, context.CancelFunc) {
	if strings.HasSuffix(variant, "deadline") {
		return context.WithTimeout(ctx, openingActionDelay)
	}
	return context.WithCancel(ctx)
}

func invokeOpeningReceive(ctx context.Context, client *connect.Client, method *MethodDef, plan callPlan) invokeResult {
	var out invokeResult
	callCtx, cancel := openingCallContext(ctx, plan.OpeningVariant)
	defer cancel()
	stream, err := client.CallServerStream(callCtx, method.Spec, &wrapperspb.UInt64Value{Value: uint64(plan.StreamCount)})
	if err != nil {
		out.err = err
		return out
	}
	out.sent = 1
	defer safeClose(stream)
	receive := func() error {
		for {
			var msg wrapperspb.UInt64Value
			err := stream.Receive(&msg)
			if err != nil || !plan.LoopReceive {
				return err
			}
		}
	}
	if strings.HasSuffix(plan.OpeningVariant, "deadline") {
		out.err = receive()
		return out
	}
	receiveErr := make(chan error, 1)
	go func() {
		receiveErr <- receive()
	}()
	timer := time.NewTimer(openingActionDelay)
	defer timer.Stop()
	select {
	case err := <-receiveErr:
		out.err = err
		return out
	case <-timer.C:
	}
	if plan.OpeningVariant == "receive-close" {
		_ = stream.Close()
	} else {
		cancel()
	}
	select {
	case out.err = <-receiveErr:
	case <-time.After(openingResponseWait):
		out.err = fmt.Errorf("Receive did not return after %s", plan.OpeningVariant)
	}
	return out
}

func invokeOpeningSend(ctx context.Context, client *connect.Client, method *MethodDef, plan callPlan) invokeResult {
	var out invokeResult
	callCtx, cancel := openingCallContext(ctx, plan.OpeningVariant)
	defer cancel()
	stream, err := client.CallClientStream(callCtx, method.Spec)
	if err != nil {
		out.err = err
		return out
	}
	defer safeClose(stream)
	if err := stream.Send(&wrapperspb.BytesValue{Value: []byte("opening-cancel-first")}); err != nil {
		out.err = err
		return out
	}
	out.sent = 1
	if strings.HasSuffix(plan.OpeningVariant, "deadline") {
		out.err = stream.Send(&wrapperspb.BytesValue{Value: []byte("opening-cancel-second")})
		return out
	}
	sendErr := make(chan error, 1)
	go func() {
		sendErr <- stream.Send(&wrapperspb.BytesValue{Value: []byte("opening-cancel-second")})
	}()
	timer := time.NewTimer(openingActionDelay)
	defer timer.Stop()
	select {
	case err := <-sendErr:
		out.err = err
		return out
	case <-timer.C:
	}
	if plan.OpeningVariant == "send-close" {
		_ = stream.Close()
	} else {
		cancel()
	}
	select {
	case out.err = <-sendErr:
	case <-time.After(openingResponseWait):
		out.err = fmt.Errorf("Send did not return after %s", plan.OpeningVariant)
	}
	return out
}

func (r *Runner) invokeOpeningTransportStop(ctx context.Context, method *MethodDef, plan callPlan) invokeResult {
	var out invokeResult
	conn, err := nats.Connect(
		r.proxy.URL(),
		nats.Name("chaos-opening-cancel"),
		nats.NoReconnect(),
		nats.Timeout(2*time.Second),
	)
	if err != nil {
		out.err = err
		return out
	}
	defer conn.Close()
	transport, err := connectnats.NewTransport(conn, connectnats.WithMetrics(r.metrics.MetricsForSide(sideClient)))
	if err != nil {
		out.err = err
		return out
	}
	defer func() { _ = transport.Close() }()
	stream, err := connect.NewClient(transport).CallServerStream(
		ctx,
		method.Spec,
		&wrapperspb.UInt64Value{Value: uint64(plan.StreamCount)},
	)
	if err != nil {
		out.err = err
		return out
	}
	out.sent = 1
	defer safeClose(stream)
	if plan.OpeningVariant == "transport-shutdown" {
		stopCtx, cancel := context.WithTimeout(ctx, openingTransportStopLimit)
		err = transport.Shutdown(stopCtx)
		cancel()
	} else {
		err = transport.Close()
	}
	if err != nil {
		out.err = err
		return out
	}
	var msg wrapperspb.UInt64Value
	out.err = stream.Receive(&msg)
	return out
}
