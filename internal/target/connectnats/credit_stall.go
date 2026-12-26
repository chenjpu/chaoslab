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
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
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
	creditDelay        = 100 * time.Millisecond
	creditPingInterval = 80 * time.Millisecond
	creditPingTimeout  = 2 * time.Second
	creditWorkers      = 4
)

type creditStallVariant struct {
	name         string
	serviceIdx   int
	shape        string
	streamCount  int
	expectedCode string
	timeout      time.Duration
	flowVariant  string
}

var creditStallVariants = []creditStallVariant{
	{name: "credit-drop-timeout", serviceIdx: 0, shape: model.ShapeServer, streamCount: 100, expectedCode: "deadline_exceeded", timeout: 600 * time.Millisecond},
	{name: "credit-ping-progress", serviceIdx: 1, shape: model.ShapeServer, streamCount: 32, timeout: 3 * time.Second, flowVariant: "credit-ping-progress"},
	{name: "credit-delay-progress", serviceIdx: 2, shape: model.ShapeServer, streamCount: 32, timeout: 4 * time.Second, flowVariant: "credit-delay-progress"},
	{name: "bidi-credit-drop", serviceIdx: 0, shape: model.ShapeBidi, streamCount: 32, expectedCode: "deadline_exceeded", timeout: 600 * time.Millisecond, flowVariant: "bidi-credit-batch"},
}

func (r *Runner) creditStallRules() []fault.FrameFault {
	dropProcedures := []string{
		r.flowProcedure(0, model.ShapeServer),
		r.flowProcedure(1, model.ShapeServer),
		r.flowProcedure(0, model.ShapeBidi),
	}
	delayProcedures := []string{r.flowProcedure(2, model.ShapeServer)}
	return []fault.FrameFault{
		{
			Action:     fault.FrameDrop,
			Direction:  fault.ClientToServer,
			Frames:     []string{"credit"},
			Procedures: dropProcedures,
		},
		{
			Action:     fault.FrameDelay,
			Direction:  fault.ClientToServer,
			Frames:     []string{"credit"},
			Procedures: delayProcedures,
			Delay:      creditDelay,
		},
	}
}

func (r *Runner) executeCreditStall(ctx context.Context) error {
	return r.executeFlowScenario(ctx, "credit-stall", creditStallVariantNames(), r.runCreditStallLoad)
}

func creditStallVariantNames() []string {
	names := make([]string, 0, len(creditStallVariants))
	for _, variant := range creditStallVariants {
		names = append(names, variant.name)
	}
	return names
}

func (r *Runner) runCreditStallLoad(ctx context.Context) error {
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < r.cfg.Workers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			workerRNG := rng.New(rng.SeedFor(r.cfg.Seed, fmt.Sprintf("credit-stall:%d", workerID)))
			for callIdx := 0; ; callIdx++ {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				default:
				}
				variant := creditStallVariants[(workerID+callIdx+int(r.cfg.Seed))%len(creditStallVariants)]
				methodIdx := openingMethodIndex(&r.topo.Services[variant.serviceIdx], variant.shape)
				if methodIdx < 0 {
					continue
				}
				plan := callPlan{
					ID:           fmt.Sprintf("credit-stall-%s-w%02d-c%05d", variant.name, workerID, callIdx),
					Phase:        "load",
					ServiceIdx:   variant.serviceIdx,
					MethodIdx:    methodIdx,
					Shape:        variant.shape,
					Behavior:     model.BehaviorNormal,
					PayloadSeed:  workerRNG.Uint64(),
					StreamCount:  variant.streamCount,
					ExpectedCode: variant.expectedCode,
					Timeout:      variant.timeout,
					FlowVariant:  variant.flowVariant,
				}
				r.executeCall(plan)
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

func (r *Runner) invokeCreditFlowVariant(ctx context.Context, method *MethodDef, plan callPlan) invokeResult {
	switch plan.FlowVariant {
	case "credit-ping-progress":
		return r.withDedicatedClient(
			[]connectnats.Option{connectnats.WithKeepalive(creditPingInterval, creditPingTimeout)},
			func(client *connect.Client) invokeResult {
				return invokeServerStream(ctx, client, plan, method)
			},
		)
	case "credit-delay-progress":
		return r.withDedicatedClient(nil, func(client *connect.Client) invokeResult {
			return invokeServerStream(ctx, client, plan, method)
		})
	case "bidi-credit-batch":
		return r.withDedicatedClient(
			[]connectnats.Option{connectnats.WithWindow(16)},
			func(client *connect.Client) invokeResult {
				return invokeBidiBatch(ctx, client, plan, method)
			},
		)
	default:
		return invokeResult{err: fmt.Errorf("unknown credit flow variant %q", plan.FlowVariant)}
	}
}

// invokeBidiBatch sends every request before reading any response. The
// response-direction credits that become due are therefore stand-alone credit
// frames, not piggybacked on later request frames; dropping those credit frames
// stalls the server's response window after the advertised window is full.
func invokeBidiBatch(ctx context.Context, client *connect.Client, plan callPlan, method *MethodDef) invokeResult {
	var out invokeResult
	stream, err := client.CallClientStream(ctx, method.Spec)
	if err != nil {
		out.err = err
		return out
	}
	defer safeClose(stream)

	expected := sha256.New()
	for i := 0; i < plan.StreamCount; i++ {
		payload := payloadBytes(plan.PayloadSeed, i, planSize(plan, i))
		if err := stream.Send(&wrapperspb.BytesValue{Value: payload}); err != nil {
			out.err = err
			return out
		}
		out.sent++
		notePayload(&out, payload)
		addDigestBytes(expected, payload)
	}
	out.expectedDigest = digestString(expected)

	received := sha256.New()
	for i := 0; i < plan.StreamCount; i++ {
		var res wrapperspb.BytesValue
		err := stream.Receive(&res)
		if errors.Is(err, io.EOF) {
			out.receivedDigest = digestString(received)
			return out
		}
		if err != nil {
			out.err = err
			return out
		}
		out.received++
		addDigestBytes(received, res.Value)
	}
	out.receivedDigest = digestString(received)
	return out
}
