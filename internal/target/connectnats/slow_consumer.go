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
	"runtime"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/chenjpu/chaoslab/internal/fault"
	"github.com/chenjpu/chaoslab/internal/model"
	"github.com/chenjpu/chaoslab/internal/rng"
)

const (
	slowBurstDelay  = 100 * time.Millisecond
	slowStreamLimit = 64 << 20
	// slowQueueBurst stays below the response pool's minimum queue capacity
	// (256), so the per-stream queue is the only place a drop can happen.
	slowQueueBurst = 200
	// slowPoolBurst is well above that pool capacity, so the shared pool
	// channel can overflow before the demux drains it.
	slowPoolBurst       = 3000
	slowRecoverySettle  = 250 * time.Millisecond
	slowConsumerWorkers = 2
)

type slowConsumerVariant struct {
	name                  string
	serviceIdx            int
	streamCount           int
	expectedErrorContains string
	timeout               time.Duration
	flowVariant           string
	control               bool
}

var slowConsumerVariants = []slowConsumerVariant{
	{
		name:                  "stream-queue-overflow",
		serviceIdx:            3,
		streamCount:           slowQueueBurst,
		expectedErrorContains: "response queue overflowed",
		timeout:               3 * time.Second,
		flowVariant:           "slow-stream-overflow",
	},
	{
		name:                  "pool-drop-isolation",
		serviceIdx:            4,
		streamCount:           slowPoolBurst,
		expectedErrorContains: "response inbox pool dropped",
		timeout:               5 * time.Second,
		flowVariant:           "slow-pool-drop",
		control:               true,
	},
}

func (r *Runner) slowConsumerRules() []fault.FrameFault {
	return []fault.FrameFault{{
		Action:    fault.FrameDelay,
		Direction: fault.ServerToClient,
		Frames:    []string{"ready"},
		Delay:     slowBurstDelay,
		Procedures: []string{
			r.flowProcedure(3, model.ShapeServer),
			r.flowProcedure(4, model.ShapeServer),
		},
	}}
}

func (r *Runner) executeSlowConsumer(ctx context.Context) error {
	// With GOMAXPROCS=1 a burst of frames is delivered in scheduler slices:
	// the NATS read loop can fill the shared pool channel before the demux
	// runs, and the demux can fill a per-stream queue before the stream
	// reader runs. That is the same scheduling pressure a GC pause or busy
	// process creates against a slow consumer, made repeatable here.
	previous := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previous)
	r.event("setup", "scheduler", "slow-consumer serializes the scheduler to widen slow-consumer windows", map[string]any{
		"gomaxprocs": 1,
		"previous":   previous,
	})
	return r.executeFlowScenario(ctx, "slow-consumer", slowConsumerVariantNames(), r.runSlowConsumerLoad)
}

func slowConsumerVariantNames() []string {
	names := make([]string, 0, len(slowConsumerVariants))
	for _, variant := range slowConsumerVariants {
		names = append(names, variant.name)
	}
	return names
}

func (r *Runner) runSlowConsumerLoad(ctx context.Context) error {
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < r.cfg.Workers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			workerRNG := rng.New(rng.SeedFor(r.cfg.Seed, fmt.Sprintf("slow-consumer:%d", workerID)))
			for callIdx := 0; ; callIdx++ {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				default:
				}
				variant := slowConsumerVariants[(workerID+callIdx+int(r.cfg.Seed))%len(slowConsumerVariants)]
				methodIdx := openingMethodIndex(&r.topo.Services[variant.serviceIdx], model.ShapeServer)
				if methodIdx < 0 {
					continue
				}
				plan := callPlan{
					ID:                    fmt.Sprintf("slow-consumer-%s-w%02d-c%05d", variant.name, workerID, callIdx),
					Phase:                 "load",
					ServiceIdx:            variant.serviceIdx,
					MethodIdx:             methodIdx,
					Shape:                 model.ShapeServer,
					Behavior:              model.BehaviorNormal,
					PayloadSeed:           workerRNG.Uint64(),
					StreamCount:           variant.streamCount,
					ExpectedCode:          "data_loss",
					ExpectedErrorContains: variant.expectedErrorContains,
					Timeout:               variant.timeout,
					FlowVariant:           variant.flowVariant,
				}
				r.executeCall(plan)
				if variant.control {
					controlIdx := openingMethodIndex(&r.topo.Services[0], model.ShapeServer)
					if controlIdx >= 0 {
						control := r.directPlan(
							"load",
							fmt.Sprintf("slow-control-w%02d-c%05d", workerID, callIdx),
							0, controlIdx, 64, 4, 64,
						)
						control.ID = fmt.Sprintf("slow-consumer-control-w%02d-c%05d", workerID, callIdx)
						r.executeCall(control)
					}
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

func (r *Runner) invokeSlowFlowVariant(ctx context.Context, method *MethodDef, plan callPlan) invokeResult {
	switch plan.FlowVariant {
	case "slow-stream-overflow":
		return r.withDedicatedClient(
			[]connectnats.Option{
				connectnats.WithWindow(0),
				connectnats.WithStreamMaxBytes(slowStreamLimit),
				connectnats.WithReadBuffer(1),
			},
			func(client *connect.Client) invokeResult {
				return r.invokeSlowStreamOverflow(ctx, client, method, plan)
			},
		)
	case "slow-pool-drop":
		return r.withDedicatedClient(
			[]connectnats.Option{
				connectnats.WithWindow(0),
				connectnats.WithStreamMaxBytes(slowStreamLimit),
				connectnats.WithReadBuffer(1),
			},
			func(client *connect.Client) invokeResult {
				return r.invokeSlowPoolDrop(ctx, client, plan, method)
			},
		)
	default:
		return invokeResult{err: fmt.Errorf("unknown slow-consumer flow variant %q", plan.FlowVariant)}
	}
}

func (r *Runner) invokeSlowStreamOverflow(ctx context.Context, client *connect.Client, method *MethodDef, plan callPlan) invokeResult {
	controlIdx := openingMethodIndex(&r.topo.Services[0], model.ShapeServer)
	if controlIdx < 0 {
		return invokeResult{err: fmt.Errorf("service 0 has no server-stream method")}
	}
	controlMethod := &r.topo.Services[0].Methods[controlIdx]
	controlPlan := plan
	controlPlan.ServiceIdx = 0
	controlPlan.MethodIdx = controlIdx
	controlPlan.Shape = model.ShapeServer
	controlPlan.StreamCount = 4
	controlPlan.ID = ""

	type result struct {
		target bool
		out    invokeResult
	}
	results := make(chan result, 2)
	controlCtx, _ := connect.NewClientContext(ctx)
	go func() {
		results <- result{target: true, out: invokeServerStream(ctx, client, plan, method)}
	}()
	go func() {
		results <- result{out: invokeServerStream(controlCtx, client, controlPlan, controlMethod)}
	}()
	var target, control invokeResult
	for range 2 {
		item := <-results
		if item.target {
			target = item.out
		} else {
			control = item.out
		}
	}
	if control.err != nil {
		r.event("load", "flow-check", "stream overflow isolation failed", map[string]any{
			"call": plan.ID,
			"err":  control.err.Error(),
		})
		return control
	}
	r.event("load", "flow-check", "stream overflow isolation verified", map[string]any{
		"call":    plan.ID,
		"control": "ok",
	})
	return target
}

func (r *Runner) invokeSlowPoolDrop(ctx context.Context, client *connect.Client, plan callPlan, method *MethodDef) invokeResult {
	var out invokeResult
	svc := &r.topo.Services[plan.ServiceIdx]
	siblingIdx := openingMethodIndex(svc, model.ShapeBidi)
	if siblingIdx < 0 {
		out.err = fmt.Errorf("service %s has no bidi method", svc.Token)
		return out
	}
	siblingMethod := &svc.Methods[siblingIdx]
	siblingCtx, cancelSibling := context.WithTimeout(ctx, 2*time.Second)
	defer cancelSibling()
	siblingCtx, _ = connect.NewClientContext(siblingCtx)
	sibling, err := client.CallClientStream(siblingCtx, siblingMethod.Spec)
	if err != nil {
		out.err = err
		return out
	}
	defer safeClose(sibling)
	if err := sibling.Send(&wrapperspb.BytesValue{Value: []byte("pool-sibling")}); err != nil {
		out.err = err
		return out
	}
	var echo wrapperspb.BytesValue
	if err := sibling.Receive(&echo); err != nil {
		out.err = err
		return out
	}

	// The sibling is now open and idle on the same Transport. The flood must
	// abort it along with the victim, because a pool drop cannot attribute the
	// lost frames to one stream.
	out = invokeServerStream(ctx, client, plan, method)

	var extra wrapperspb.BytesValue
	siblingErr := sibling.Receive(&extra)

	// Residual frames from the burst may still be arriving; let the pool
	// settle before checking that new calls on the same Transport succeed.
	time.Sleep(slowRecoverySettle)
	recoveryCtx, cancelRecovery := context.WithTimeout(ctx, 2*time.Second)
	defer cancelRecovery()
	recoveryCtx, _ = connect.NewClientContext(recoveryCtx)
	recoveryIdx := openingMethodIndex(&r.topo.Services[0], model.ShapeServer)
	if recoveryIdx < 0 {
		out.err = fmt.Errorf("service 0 has no server-stream method")
		return out
	}
	recoveryMethod := &r.topo.Services[0].Methods[recoveryIdx]
	recoveryPlan := callPlan{
		StreamCount: 4,
		PayloadSeed: plan.PayloadSeed,
		Shape:       model.ShapeServer,
	}
	recovery := invokeServerStream(recoveryCtx, client, recoveryPlan, recoveryMethod)

	if connect.CodeOf(siblingErr) != connect.CodeDataLoss ||
		!strings.Contains(siblingErr.Error(), "response inbox pool dropped") {
		r.event("load", "flow-check", "pool drop sibling check failed", map[string]any{
			"call":    plan.ID,
			"sibling": fmt.Sprint(siblingErr),
		})
		out.err = fmt.Errorf("sibling stream did not observe the pool drop: %v", siblingErr)
		return out
	}
	if recovery.err != nil {
		r.event("load", "flow-check", "pool drop recovery call failed", map[string]any{
			"call": plan.ID,
			"err":  recovery.err.Error(),
		})
		out.err = fmt.Errorf("new call on the same transport after pool drop: %v", recovery.err)
		return out
	}
	r.event("load", "flow-check", "pool drop blast radius and recovery verified", map[string]any{
		"call":     plan.ID,
		"sibling":  "pool-drop",
		"recovery": "ok",
	})
	return out
}
