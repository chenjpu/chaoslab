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
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/chenjpu/chaoslab/internal/fault"
	"github.com/chenjpu/chaoslab/internal/model"
	"github.com/chenjpu/chaoslab/internal/rng"
)

const (
	cancelLossWorkers       = 4
	cancelKeepaliveInterval = 100 * time.Millisecond
	cancelKeepaliveTimeout  = 400 * time.Millisecond
	cancelDelay             = 800 * time.Millisecond
	cancelStreamCount       = 100
	cancelControlMessages   = 4
	cancelPacing            = 200 * time.Millisecond
)

type cancelLossVariant struct {
	name                  string
	serviceIdx            int
	shape                 string
	streamCount           int
	expectedCode          string
	expectedErrorContains string
}

// cancelLossVariants cover dropped and delayed cancel frames after ready:
// three variants lose the cancel and rely on the server keepalive boundary,
// while cancel-drop-release also verifies the client transport keeps serving
// new calls after its own stream was released locally.
var cancelLossVariants = []cancelLossVariant{
	{name: "cancel-drop-server", serviceIdx: 0, shape: model.ShapeServer, streamCount: cancelStreamCount, expectedCode: "canceled", expectedErrorContains: "context canceled"},
	{name: "cancel-delay-server", serviceIdx: 1, shape: model.ShapeServer, streamCount: cancelStreamCount, expectedCode: "canceled", expectedErrorContains: "context canceled"},
	{name: "cancel-drop-bidi", serviceIdx: 2, shape: model.ShapeBidi, streamCount: 1, expectedCode: "canceled", expectedErrorContains: "context canceled"},
	{name: "cancel-drop-release", serviceIdx: 3, shape: model.ShapeServer, streamCount: cancelStreamCount, expectedCode: "canceled", expectedErrorContains: "context canceled"},
}

func (r *Runner) cancelLossRules() []fault.FrameFault {
	return []fault.FrameFault{
		{
			Action:    fault.FrameDrop,
			Direction: fault.ClientToServer,
			Frames:    []string{"cancel"},
			Procedures: []string{
				r.flowProcedure(0, model.ShapeServer),
				r.flowProcedure(3, model.ShapeServer),
				r.flowProcedure(2, model.ShapeBidi),
			},
		},
		{
			Action:     fault.FrameDelay,
			Direction:  fault.ClientToServer,
			Frames:     []string{"cancel"},
			Procedures: []string{r.flowProcedure(1, model.ShapeServer)},
			Delay:      cancelDelay,
		},
	}
}

func (r *Runner) executeCancelLoss(ctx context.Context) error {
	return r.executeFlowScenario(ctx, "cancel-loss", cancelLossVariantNames(), r.runCancelLossLoad)
}

func cancelLossVariantNames() []string {
	names := make([]string, 0, len(cancelLossVariants))
	for _, variant := range cancelLossVariants {
		names = append(names, variant.name)
	}
	return names
}

func (r *Runner) runCancelLossLoad(ctx context.Context) error {
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < r.cfg.Workers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			workerRNG := rng.New(rng.SeedFor(r.cfg.Seed, fmt.Sprintf("cancel-loss:%d", workerID)))
			for callIdx := 0; ; callIdx++ {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				default:
				}
				variant := cancelLossVariants[(workerID+callIdx+int(r.cfg.Seed))%len(cancelLossVariants)]
				methodIdx := openingMethodIndex(&r.topo.Services[variant.serviceIdx], variant.shape)
				if methodIdx < 0 {
					continue
				}
				plan := callPlan{
					ID:                    fmt.Sprintf("cancel-loss-%s-w%02d-c%05d", variant.name, workerID, callIdx),
					Phase:                 "load",
					ServiceIdx:            variant.serviceIdx,
					MethodIdx:             methodIdx,
					Shape:                 variant.shape,
					Behavior:              model.BehaviorNormal,
					PayloadSeed:           workerRNG.Uint64(),
					StreamCount:           variant.streamCount,
					ExpectedCode:          variant.expectedCode,
					ExpectedErrorContains: variant.expectedErrorContains,
					Timeout:               r.cfg.CallTimeout,
					CancelVariant:         variant.name,
					ExpectCancel:          true,
				}
				r.executeCall(plan)
				if err := sleepCtx(ctx, cancelPacing); err != nil {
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

func (r *Runner) invokeCancelLoss(ctx context.Context, method *MethodDef, plan callPlan) invokeResult {
	if plan.CancelVariant == "cancel-delay-server" {
		// The delayed frame blocks the proxied client->server pipe for the
		// delay window; isolate it on a dedicated connection so the shared
		// client stays responsive for the other variants.
		return r.withDedicatedClient(nil, func(client *connect.Client) invokeResult {
			return invokeCancelLossServer(ctx, client, method, plan)
		})
	}
	client := r.currentClient()
	var out invokeResult
	if plan.Shape == model.ShapeBidi {
		out = invokeCancelLossBidi(ctx, client, method)
	} else {
		out = invokeCancelLossServer(ctx, client, method, plan)
	}
	if plan.CancelVariant == "cancel-drop-release" {
		if out.err == nil || connect.CodeOf(out.err) != connect.CodeCanceled {
			return out
		}
		controlIdx := openingMethodIndex(&r.topo.Services[4], model.ShapeServer)
		if controlIdx < 0 {
			return invokeResult{err: fmt.Errorf("service 4 has no server-stream method")}
		}
		controlMethod := &r.topo.Services[4].Methods[controlIdx]
		controlPlan := plan
		controlPlan.ServiceIdx = 4
		controlPlan.MethodIdx = controlIdx
		controlPlan.Shape = model.ShapeServer
		controlPlan.StreamCount = cancelControlMessages
		controlPlan.CancelVariant = ""
		controlCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		controlCtx, _ = connect.NewClientContext(controlCtx)
		control := invokeServerStream(controlCtx, client, controlPlan, controlMethod)
		cancel()
		if control.err != nil {
			r.event("load", "flow-check", "cancel-loss control call failed after dropped cancel", map[string]any{
				"call":    plan.ID,
				"variant": plan.CancelVariant,
				"error":   control.err.Error(),
			})
			return invokeResult{err: fmt.Errorf("control call on client transport after dropped cancel: %w", control.err)}
		}
		r.event("load", "flow-check", "client transport served a control call after cancel was dropped", map[string]any{
			"call":    plan.ID,
			"variant": plan.CancelVariant,
			"control": "ok",
		})
	}
	return out
}

func invokeCancelLossServer(ctx context.Context, client *connect.Client, method *MethodDef, plan callPlan) invokeResult {
	var out invokeResult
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
	// Receiving one message proves ready arrived, so Close publishes cancel
	// rather than entering the opening grace route.
	var first wrapperspb.UInt64Value
	if err := stream.Receive(&first); err != nil {
		out.err = err
		return out
	}
	out.received = 1
	if err := stream.Close(); err != nil {
		out.err = err
		return out
	}
	var next wrapperspb.UInt64Value
	out.err = stream.Receive(&next)
	return out
}

func invokeCancelLossBidi(ctx context.Context, client *connect.Client, method *MethodDef) invokeResult {
	var out invokeResult
	stream, err := client.CallClientStream(ctx, method.Spec)
	if err != nil {
		out.err = err
		return out
	}
	defer safeClose(stream)
	if err := stream.Send(&wrapperspb.BytesValue{Value: []byte("cancel-loss-bidi")}); err != nil {
		out.err = err
		return out
	}
	out.sent = 1
	var echo wrapperspb.BytesValue
	if err := stream.Receive(&echo); err != nil {
		out.err = err
		return out
	}
	out.received = 1
	if err := stream.Close(); err != nil {
		out.err = err
		return out
	}
	var extra wrapperspb.BytesValue
	out.err = stream.Receive(&extra)
	return out
}
