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
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/chenjpu/chaoslab/internal/model"
	"github.com/chenjpu/chaoslab/internal/rng"
)

const (
	restartOpeningWorkers    = 4
	restartReadyDelay        = 80 * time.Millisecond
	restartKeepaliveInterval = 200 * time.Millisecond
	restartKeepaliveTimeout  = 600 * time.Millisecond
	restartShutdownLimit     = 2 * time.Second
	restartShutdownExpire    = 25 * time.Millisecond
	restartStreamCount       = 100
	restartControlMessages   = 4
)

type restartOpeningVariant struct {
	name                  string
	serviceIdx            int
	expectedCode          string
	expectedErrorContains string
}

// restartOpeningVariants cover the opening-phase stop combinations:
// explicit Transport.Close/Shutdown (with §10.5 grace), an expired Shutdown
// budget, old/new Transport replacement, close-then-reset ordering, and a raw
// NATS connection reset that must abort immediately without grace.
var restartOpeningVariants = []restartOpeningVariant{
	{name: "transport-close-ready", serviceIdx: 0, expectedCode: "canceled", expectedErrorContains: "transport is closed"},
	{name: "transport-shutdown-ready", serviceIdx: 1, expectedCode: "canceled", expectedErrorContains: "transport is closed"},
	{name: "transport-shutdown-expired", serviceIdx: 2, expectedCode: "canceled", expectedErrorContains: "transport is closed"},
	{name: "replace-transport", serviceIdx: 3, expectedCode: "canceled", expectedErrorContains: "transport is closed"},
	{name: "close-flush-reset", serviceIdx: 4, expectedCode: "canceled", expectedErrorContains: "transport is closed"},
	{name: "conn-reset", serviceIdx: 0, expectedCode: "unavailable", expectedErrorContains: "NATS connection closed"},
}

// executeRestartOpening drives explicit Transport stops and real connection
// resets while a server-stream call is still in its opening handshake. Every
// call uses its own connection and Transport so one variant cannot disturb
// another, and the proxy delays ready just enough that the stop lands inside the
// handshake but before the §10.5 grace expires.
func (r *Runner) executeRestartOpening(ctx context.Context) error {
	return r.executeFlowScenario(ctx, "restart-opening", restartOpeningVariantNames(), r.runRestartOpeningLoad)
}

func restartOpeningVariantNames() []string {
	names := make([]string, 0, len(restartOpeningVariants))
	for _, variant := range restartOpeningVariants {
		names = append(names, variant.name)
	}
	return names
}

func (r *Runner) runRestartOpeningLoad(ctx context.Context) error {
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < r.cfg.Workers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			workerRNG := rng.New(rng.SeedFor(r.cfg.Seed, fmt.Sprintf("restart-opening:%d", workerID)))
			for callIdx := 0; ; callIdx++ {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				default:
				}
				variant := restartOpeningVariants[(workerID+callIdx+int(r.cfg.Seed))%len(restartOpeningVariants)]
				methodIdx := openingMethodIndex(&r.topo.Services[variant.serviceIdx], model.ShapeServer)
				if methodIdx < 0 {
					continue
				}
				plan := callPlan{
					ID:                    fmt.Sprintf("restart-opening-%s-w%02d-c%05d", variant.name, workerID, callIdx),
					Phase:                 "load",
					ServiceIdx:            variant.serviceIdx,
					MethodIdx:             methodIdx,
					Shape:                 model.ShapeServer,
					Behavior:              model.BehaviorNormal,
					PayloadSeed:           workerRNG.Uint64(),
					StreamCount:           restartStreamCount,
					ExpectedCode:          variant.expectedCode,
					ExpectedErrorContains: variant.expectedErrorContains,
					Timeout:               r.cfg.CallTimeout,
					RestartVariant:        variant.name,
					ExpectCancel:          variant.expectedCode == "canceled",
				}
				r.executeCall(plan)
				// Each call owns its connection, so delayed ready frames do not
				// serialize behind each other; pace only to keep connection
				// churn and the keepalive drain window bounded.
				if err := sleepCtx(ctx, restartReadyDelay*time.Duration(r.cfg.Workers)); err != nil {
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

func (r *Runner) invokeRestartOpening(ctx context.Context, method *MethodDef, plan callPlan) invokeResult {
	switch plan.RestartVariant {
	case "transport-close-ready", "transport-shutdown-ready", "transport-shutdown-expired":
		return r.invokeRestartTransportStop(ctx, method, plan)
	case "replace-transport":
		return r.invokeRestartReplace(ctx, method, plan)
	case "close-flush-reset":
		return r.invokeRestartCloseFlush(ctx, method, plan)
	case "conn-reset":
		return r.invokeRestartConnReset(ctx, method, plan)
	default:
		return invokeResult{err: fmt.Errorf("unknown restart-opening variant %q", plan.RestartVariant)}
	}
}

func (r *Runner) invokeRestartTransportStop(ctx context.Context, method *MethodDef, plan callPlan) invokeResult {
	var out invokeResult
	conn, transport, client, err := r.newDedicatedClientSetup("chaos-restart-opening")
	if err != nil {
		out.err = err
		return out
	}
	defer conn.Close()
	defer func() { _ = transport.Close() }()
	stream, err := client.CallServerStream(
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
	switch plan.RestartVariant {
	case "transport-close-ready":
		if err := transport.Close(); err != nil {
			out.err = err
			return out
		}
	case "transport-shutdown-ready":
		stopCtx, cancel := context.WithTimeout(ctx, restartShutdownLimit)
		err = transport.Shutdown(stopCtx)
		cancel()
		if err != nil {
			out.err = err
			return out
		}
	case "transport-shutdown-expired":
		stopCtx, cancel := context.WithTimeout(ctx, restartShutdownExpire)
		err = transport.Shutdown(stopCtx)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			r.event("load", "flow-check", "restart-opening bounded shutdown did not expire", map[string]any{
				"call":           plan.ID,
				"variant":        plan.RestartVariant,
				"shutdown_error": errorString(err),
			})
			out.err = fmt.Errorf("Shutdown with %s budget returned %v, want context.DeadlineExceeded", restartShutdownExpire, err)
			return out
		}
		r.event("load", "flow-check", "restart-opening bounded shutdown expired before opening grace finished", map[string]any{
			"call":    plan.ID,
			"variant": plan.RestartVariant,
		})
	}
	var msg wrapperspb.UInt64Value
	out.err = stream.Receive(&msg)
	return out
}

func (r *Runner) invokeRestartReplace(ctx context.Context, method *MethodDef, plan callPlan) invokeResult {
	var out invokeResult
	oldConn, oldTransport, oldClient, err := r.newDedicatedClientSetup("chaos-restart-opening-old")
	if err != nil {
		out.err = err
		return out
	}
	defer oldConn.Close()
	defer func() { _ = oldTransport.Close() }()
	stream, err := oldClient.CallServerStream(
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

	newConn, newTransport, newClient, err := r.newDedicatedClientSetup("chaos-restart-opening-new")
	if err != nil {
		out.err = err
		return out
	}
	defer newConn.Close()
	defer func() { _ = newTransport.Close() }()

	if err := oldTransport.Close(); err != nil {
		out.err = err
		return out
	}
	oldConn.Close()
	var msg wrapperspb.UInt64Value
	out.err = stream.Receive(&msg)

	controlIdx := openingMethodIndex(&r.topo.Services[0], model.ShapeServer)
	if controlIdx < 0 {
		out.err = fmt.Errorf("service 0 has no server-stream method")
		return out
	}
	controlMethod := &r.topo.Services[0].Methods[controlIdx]
	controlPlan := plan
	controlPlan.ServiceIdx = 0
	controlPlan.MethodIdx = controlIdx
	controlPlan.Shape = model.ShapeServer
	controlPlan.StreamCount = restartControlMessages
	controlPlan.RestartVariant = ""
	controlCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	controlCtx, _ = connect.NewClientContext(controlCtx)
	control := invokeServerStream(controlCtx, newClient, controlPlan, controlMethod)
	cancel()
	if control.err != nil {
		r.event("load", "flow-check", "replacement transport control call failed", map[string]any{
			"call":    plan.ID,
			"variant": plan.RestartVariant,
			"error":   control.err.Error(),
		})
		return invokeResult{err: fmt.Errorf("replacement transport control call after opening restart: %w", control.err)}
	}
	r.event("load", "flow-check", "replacement transport served a call after old transport stopped in opening", map[string]any{
		"call":    plan.ID,
		"variant": plan.RestartVariant,
	})
	return out
}

func (r *Runner) invokeRestartCloseFlush(ctx context.Context, method *MethodDef, plan callPlan) invokeResult {
	var out invokeResult
	conn, transport, client, err := r.newDedicatedClientSetup("chaos-restart-opening-flush")
	if err != nil {
		out.err = err
		return out
	}
	defer conn.Close()
	defer func() { _ = transport.Close() }()
	stream, err := client.CallServerStream(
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
	started := time.Now()
	if err := transport.Close(); err != nil {
		out.err = err
		return out
	}
	// Close must have flushed the cancel before returning, so a caller that
	// immediately closes the connection still lets the server cancel promptly.
	conn.Close()
	elapsed := time.Since(started)
	var msg wrapperspb.UInt64Value
	out.err = stream.Receive(&msg)
	r.event("load", "flow-check", "transport close flushed opening cancel before connection reset", map[string]any{
		"call":     plan.ID,
		"variant":  plan.RestartVariant,
		"close_ms": float64(elapsed.Microseconds()) / 1000,
	})
	return out
}

func (r *Runner) invokeRestartConnReset(ctx context.Context, method *MethodDef, plan callPlan) invokeResult {
	var out invokeResult
	conn, transport, client, err := r.newDedicatedClientSetup("chaos-restart-opening-reset")
	if err != nil {
		out.err = err
		return out
	}
	defer conn.Close()
	defer func() { _ = transport.Close() }()
	stream, err := client.CallServerStream(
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
	started := time.Now()
	conn.Close()
	var msg wrapperspb.UInt64Value
	out.err = stream.Receive(&msg)
	elapsed := time.Since(started)

	probeCtx, cancel := context.WithTimeout(ctx, time.Second)
	probeCtx, _ = connect.NewClientContext(probeCtx)
	probeStream, probeErr := client.CallServerStream(
		probeCtx,
		method.Spec,
		&wrapperspb.UInt64Value{Value: 1},
	)
	cancel()
	if probeErr == nil {
		_ = probeStream.Close()
		r.event("load", "flow-check", "call on a reset transport unexpectedly succeeded", map[string]any{
			"call":    plan.ID,
			"variant": plan.RestartVariant,
		})
		return invokeResult{err: fmt.Errorf("CallServerStream on reset transport succeeded, want unavailable")}
	}
	if connect.CodeOf(probeErr) != connect.CodeUnavailable {
		r.event("load", "flow-check", "call on a reset transport returned an unexpected code", map[string]any{
			"call":    plan.ID,
			"variant": plan.RestartVariant,
			"code":    connect.CodeOf(probeErr).String(),
			"error":   probeErr.Error(),
		})
		return invokeResult{err: fmt.Errorf(
			"CallServerStream on reset transport returned %v, want unavailable: %v",
			connect.CodeOf(probeErr),
			probeErr,
		)}
	}
	r.event("load", "flow-check", "connection reset aborted opening stream without grace and rejected new calls", map[string]any{
		"call":     plan.ID,
		"variant":  plan.RestartVariant,
		"abort_ms": float64(elapsed.Microseconds()) / 1000,
	})
	return out
}
