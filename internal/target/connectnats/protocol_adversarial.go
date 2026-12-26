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
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/chenjpu/chaoslab/internal/fault"
	"github.com/chenjpu/chaoslab/internal/model"
	"github.com/chenjpu/chaoslab/internal/rng"
)

const (
	protocolAdversarialWorkers       = 2
	protocolAdversarialServices      = 8
	protocolAdversarialMaxPayload    = 4096
	protocolOversizedProcedureLength = 2500
	protocolAdversarialPacing        = 50 * time.Millisecond
	protocolKeepaliveInterval        = 100 * time.Millisecond
	protocolKeepaliveTimeout         = 400 * time.Millisecond
	protocolAdversarialPayloadBytes  = 64
	protocolScriptedStatusSubject    = "connect.rpc.scripted.Status"
	protocolModeHeaderless           = "headerless"
	protocolModeScriptedStatus       = "scripted-status"
)

// protocolOversizedProcedure replaces /svc07/Collect's open procedure on the
// wire. The mapping mismatch message embeds the procedure and mapping twice, so
// the reject end payload exceeds protocolAdversarialMaxPayload while its
// code-only retry fits.
var protocolOversizedProcedure = "/svc07/" + strings.Repeat("x", protocolOversizedProcedureLength)

type protocolAdversarialVariant struct {
	name               string
	serviceIdx         int
	shape              string
	streamCount        int
	expectedCode       string
	expectedContains   string
	expectedEmptyError bool
	mode               string
	batchBidi          bool
}

var protocolAdversarialVariants = []protocolAdversarialVariant{
	// Client-side protocol errors from malformed server frames.
	{name: "headers-before-ready", serviceIdx: 0, shape: model.ShapeServer, streamCount: 4, expectedCode: "internal", expectedContains: "frame headers before ready"},
	{name: "msg-before-ready", serviceIdx: 6, shape: model.ShapeBidi, streamCount: 1, expectedCode: "internal", expectedContains: "frame msg before ready", batchBidi: true},
	{name: "headers-after-first-msg", serviceIdx: 2, shape: model.ShapeServer, streamCount: 4, expectedCode: "internal", expectedContains: "headers frame after the first message"},
	{name: "response-metadata-after-first-msg", serviceIdx: 6, shape: model.ShapeServer, streamCount: 4, expectedCode: "internal", expectedContains: "response metadata after the first message"},
	{name: "bad-end-payload", serviceIdx: 3, shape: model.ShapeServer, streamCount: 4, expectedCode: "internal", expectedContains: "malformed end stream"},
	{name: "end-trailer-crlf", serviceIdx: 3, shape: model.ShapeBidi, streamCount: 1, expectedCode: "invalid_argument", expectedContains: "contains CR, LF, or NUL", batchBidi: true},
	{name: "end-trailer-nul", serviceIdx: 7, shape: model.ShapeServer, streamCount: 4, expectedCode: "invalid_argument", expectedContains: "contains CR, LF, or NUL"},
	{name: "sequence-gap", serviceIdx: 0, shape: model.ShapeBidi, streamCount: 4, expectedCode: "data_loss", expectedContains: "sequence gap", batchBidi: true},
	{name: "sequence-duplicate", serviceIdx: 1, shape: model.ShapeBidi, streamCount: 4, expectedCode: "data_loss", expectedContains: "sequence gap", batchBidi: true},
	{name: "sequence-reorder", serviceIdx: 2, shape: model.ShapeBidi, streamCount: 4, expectedCode: "data_loss", expectedContains: "sequence gap", batchBidi: true},
	{name: "sequence-regression", serviceIdx: 7, shape: model.ShapeBidi, streamCount: 4, expectedCode: "data_loss", expectedContains: "sequence gap", batchBidi: true},
	{name: "duplicate-ready", serviceIdx: 4, shape: model.ShapeBidi, streamCount: 2, expectedCode: "internal", expectedContains: "duplicate ready frame", batchBidi: true},
	{name: "client-missing-seq-header", serviceIdx: 1, shape: model.ShapeServer, streamCount: 2, expectedCode: "internal", expectedContains: "frame msg: missing Connect-Seq header"},
	{name: "invalid-credit-server-missing-header", serviceIdx: 4, shape: model.ShapeServer, streamCount: 32, expectedCode: "internal", expectedContains: "missing Connect-Consumed header"},
	{name: "server-missing-stream-header", serviceIdx: 5, shape: model.ShapeServer, streamCount: 2, expectedCode: "invalid_argument", expectedContains: "Connect-Stream is required on an open frame"},
	{name: "invalid-credit-to-client", serviceIdx: 0, shape: model.ShapeClient, streamCount: 24, expectedCode: "data_loss", expectedContains: "exceeds"},
	{name: "bad-ready-codec", serviceIdx: 1, shape: model.ShapeClient, streamCount: 2, expectedCode: "internal", expectedContains: "server selected codec"},
	{name: "ready-outside-inbox", serviceIdx: 2, shape: model.ShapeClient, streamCount: 2, expectedCode: "internal", expectedContains: "must start with"},
	{name: "server-unknown-codec", serviceIdx: 3, shape: model.ShapeClient, streamCount: 2, expectedCode: "unimplemented", expectedContains: `unknown codec "thrift"`},
	{name: "server-unknown-frame", serviceIdx: 4, shape: model.ShapeClient, streamCount: 2, expectedCode: "internal", expectedContains: `unknown frame "bogus"`},
	{name: "server-invalid-procedure", serviceIdx: 5, shape: model.ShapeClient, streamCount: 2, expectedCode: "invalid_argument", expectedContains: "maps to subject"},
	{name: "server-missing-version-header", serviceIdx: 7, shape: model.ShapeClient, streamCount: 2, expectedCode: "invalid_argument", expectedContains: "missing required header Connect-Protocol-Version"},
	{name: "server-reject-downgrade", serviceIdx: 6, shape: model.ShapeClient, streamCount: 2, expectedCode: "invalid_argument", expectedEmptyError: true},
	{name: "server-duplicate-scalar-header", serviceIdx: 5, shape: model.ShapeBidi, streamCount: 2, expectedCode: "internal", expectedContains: "must appear at most once", batchBidi: true},

	// Client-side NATS capability and status handling.
	{name: "no-header-support", serviceIdx: 0, shape: model.ShapeUnary, streamCount: 1, expectedCode: "unimplemented", expectedContains: "does not support headers", mode: protocolModeHeaderless},
	{name: "status-confusion", serviceIdx: 0, shape: model.ShapeUnary, streamCount: 1, expectedCode: "unavailable", expectedContains: "NATS status 503: No Responders", mode: protocolModeScriptedStatus},

	// NATS no-responders: custom procedure with no subscription.
	{name: "no-responders", serviceIdx: 0, shape: model.ShapeUnary, streamCount: 1, expectedCode: "unavailable", expectedContains: "NATS status 503"},
}

func protocolAdversarialVariantNames() []string {
	names := make([]string, 0, len(protocolAdversarialVariants))
	for _, variant := range protocolAdversarialVariants {
		names = append(names, variant.name)
	}
	return names
}

func protocolAdversarialVariantByName(name string) (protocolAdversarialVariant, bool) {
	for _, variant := range protocolAdversarialVariants {
		if variant.name == name {
			return variant, true
		}
	}
	return protocolAdversarialVariant{}, false
}

func (r *Runner) protocolAdversarialRules() []fault.FrameFault {
	var rules []fault.FrameFault
	add := func(serviceIdx int, shape string, rule fault.FrameFault) {
		procedure := r.flowProcedure(serviceIdx, shape)
		if procedure == "" {
			return
		}
		rule.Procedures = []string{procedure}
		rules = append(rules, rule)
	}
	// Client-side malformed server frames.
	add(0, model.ShapeServer, fault.FrameFault{Action: fault.FrameReorder, Direction: fault.ServerToClient, Frames: []string{"ready"}})
	add(6, model.ShapeBidi, fault.FrameFault{Action: fault.FrameReorder, Direction: fault.ServerToClient, Frames: []string{"ready"}})
	add(2, model.ShapeServer, fault.FrameFault{Action: fault.FrameReorder, Direction: fault.ServerToClient, Frames: []string{"headers"}})
	add(3, model.ShapeServer, fault.FrameFault{
		Action: fault.FrameMutate, Direction: fault.ServerToClient, Frames: []string{"end"},
		ReplacePayload: true, Payload: []byte("not-json"),
	})
	add(7, model.ShapeServer, fault.FrameFault{
		Action: fault.FrameMutate, Direction: fault.ServerToClient, Frames: []string{"end"},
		ReplacePayload: true, Payload: []byte(`{"metadata":{"X-Bad":["bad\u0000value"]}}`),
	})
	add(4, model.ShapeServer, fault.FrameFault{
		Action: fault.FrameMutate, Direction: fault.ClientToServer, Frames: []string{"credit"},
		RemoveHeaders: []string{"Connect-Consumed"},
	})
	add(5, model.ShapeServer, fault.FrameFault{
		Action: fault.FrameMutate, Direction: fault.ClientToServer, Frames: []string{"open"},
		RemoveHeaders: []string{"Connect-Stream"},
	})
	add(1, model.ShapeServer, fault.FrameFault{
		Action: fault.FrameMutate, Direction: fault.ServerToClient, Frames: []string{"msg"},
		RemoveHeaders: []string{"Connect-Seq"},
	})
	add(6, model.ShapeServer, fault.FrameFault{
		Action: fault.FrameMutate, Direction: fault.ServerToClient, Frames: []string{"msg"},
		AppendHeaders: map[string]string{"Connect-Res-Late": "1"},
	})
	add(0, model.ShapeBidi, fault.FrameFault{Action: fault.FrameDrop, Direction: fault.ServerToClient, Frames: []string{"msg"}, Count: 1, PerStreamCount: true})
	// Duplicate the second response message: the first piggybacks response
	// metadata, so duplicating it trips the metadata seal before the sequence
	// check; consuming the first match with a no-op delay tests the sequence
	// gate itself.
	add(1, model.ShapeBidi, fault.FrameFault{Action: fault.FrameDelay, Direction: fault.ServerToClient, Frames: []string{"msg"}, Count: 1, PerStreamCount: true})
	add(1, model.ShapeBidi, fault.FrameFault{Action: fault.FrameDuplicate, Direction: fault.ServerToClient, Frames: []string{"msg"}, Count: 1, PerStreamCount: true})
	add(2, model.ShapeBidi, fault.FrameFault{Action: fault.FrameReorder, Direction: fault.ServerToClient, Frames: []string{"msg"}, Count: 1, PerStreamCount: true})
	add(7, model.ShapeBidi, fault.FrameFault{Action: fault.FrameDelay, Direction: fault.ServerToClient, Frames: []string{"msg"}, Count: 1, PerStreamCount: true})
	add(7, model.ShapeBidi, fault.FrameFault{
		Action: fault.FrameMutate, Direction: fault.ServerToClient, Frames: []string{"msg"},
		SetHeaders: map[string][]string{"Connect-Seq": {"1"}}, Count: 1, PerStreamCount: true,
	})
	add(3, model.ShapeBidi, fault.FrameFault{
		Action: fault.FrameMutate, Direction: fault.ServerToClient, Frames: []string{"end"},
		ReplacePayload: true, Payload: []byte(`{"metadata":{"X-Bad":["bad\r\nvalue"]}}`),
	})
	add(4, model.ShapeBidi, fault.FrameFault{Action: fault.FrameDuplicate, Direction: fault.ServerToClient, Frames: []string{"ready"}})
	add(5, model.ShapeBidi, fault.FrameFault{
		Action: fault.FrameMutate, Direction: fault.ClientToServer, Frames: []string{"open"},
		AppendHeaders: map[string]string{"Connect-Timeout-Ms": "1000"},
	})
	add(0, model.ShapeClient, fault.FrameFault{
		Action: fault.FrameMutate, Direction: fault.ServerToClient, Frames: []string{"credit"},
		SetHeaders: map[string][]string{"Connect-Consumed": {"999"}},
	})
	add(1, model.ShapeClient, fault.FrameFault{
		Action: fault.FrameMutate, Direction: fault.ServerToClient, Frames: []string{"ready"},
		SetHeaders: map[string][]string{"Connect-Codec": {"json"}},
	})
	add(2, model.ShapeClient, fault.FrameFault{
		Action: fault.FrameMutate, Direction: fault.ServerToClient, Frames: []string{"ready"},
		SetHeaders: map[string][]string{"Connect-Request-Subject": {"$SYS.bad"}},
	})
	// Server-side malformed client frames.
	add(3, model.ShapeClient, fault.FrameFault{
		Action: fault.FrameMutate, Direction: fault.ClientToServer, Frames: []string{"open"},
		SetHeaders: map[string][]string{"Connect-Codec": {"thrift"}},
	})
	add(4, model.ShapeClient, fault.FrameFault{
		Action: fault.FrameMutate, Direction: fault.ClientToServer, Frames: []string{"msg"},
		SetHeaders: map[string][]string{"Connect-Frame": {"bogus"}},
	})
	add(5, model.ShapeClient, fault.FrameFault{
		Action: fault.FrameMutate, Direction: fault.ClientToServer, Frames: []string{"open"},
		SetHeaders: map[string][]string{"Connect-Procedure": {"/svc06/Other"}},
	})
	add(7, model.ShapeClient, fault.FrameFault{
		Action: fault.FrameMutate, Direction: fault.ClientToServer, Frames: []string{"open"},
		RemoveHeaders: []string{"Connect-Protocol-Version"},
	})
	add(6, model.ShapeClient, fault.FrameFault{
		Action: fault.FrameMutate, Direction: fault.ClientToServer, Frames: []string{"open"},
		SetHeaders: map[string][]string{"Connect-Procedure": {protocolOversizedProcedure}},
	})
	return rules
}

func (r *Runner) executeProtocolAdversarial(ctx context.Context) error {
	return r.executeFlowScenario(ctx, "protocol-adversarial", protocolAdversarialVariantNames(), r.runProtocolAdversarialLoad)
}

func (r *Runner) runProtocolAdversarialLoad(ctx context.Context) error {
	stop := make(chan struct{})
	var wg sync.WaitGroup
	// Reorder/held-frame rules are scoped to one proxied pipe. Serializing calls
	// keeps another stream's frame from flushing a held ready/headers/msg early
	// and makes every adversarial variant deterministic.
	var callMu sync.Mutex
	for i := 0; i < r.cfg.Workers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			workerRNG := rng.New(rng.SeedFor(r.cfg.Seed, fmt.Sprintf("protocol-adversarial:%d", workerID)))
			for callIdx := 0; ; callIdx++ {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				default:
				}
				variant := protocolAdversarialVariants[(workerID+callIdx+int(r.cfg.Seed))%len(protocolAdversarialVariants)]
				if variant.serviceIdx >= len(r.topo.Services) {
					continue
				}
				methodIdx := openingMethodIndex(&r.topo.Services[variant.serviceIdx], variant.shape)
				if methodIdx < 0 {
					continue
				}
				plan := callPlan{
					ID:                    fmt.Sprintf("protocol-adversarial-%s-w%02d-c%05d", variant.name, workerID, callIdx),
					Phase:                 "load",
					ServiceIdx:            variant.serviceIdx,
					MethodIdx:             methodIdx,
					Shape:                 variant.shape,
					Behavior:              model.BehaviorNormal,
					PayloadSeed:           workerRNG.Uint64(),
					StreamCount:           variant.streamCount,
					ExpectedCode:          variant.expectedCode,
					ExpectedErrorContains: variant.expectedContains,
					ExpectedErrorEmpty:    variant.expectedEmptyError,
					Timeout:               r.cfg.CallTimeout,
					ProtocolVariant:       variant.name,
				}
				switch variant.shape {
				case model.ShapeUnary:
					plan.PayloadSizes = []int{protocolAdversarialPayloadBytes}
				case model.ShapeClient, model.ShapeBidi:
					plan.PayloadSizes = make([]int, variant.streamCount)
					for j := range plan.PayloadSizes {
						plan.PayloadSizes[j] = protocolAdversarialPayloadBytes
					}
				}
				switch variant.name {
				case "no-responders":
					plan.ServiceOverride = "noresponder"
					plan.MethodOverride = &MethodDef{
						Name:     "Missing",
						Shape:    model.ShapeUnary,
						Behavior: model.BehaviorNormal,
						Spec: connect.Spec{
							Procedure:  "/noresponder/Missing",
							StreamType: connect.StreamTypeUnary,
						},
					}
				case "status-confusion":
					plan.ServiceOverride = "scripted"
					plan.MethodOverride = &MethodDef{
						Name:     "Status",
						Shape:    model.ShapeUnary,
						Behavior: model.BehaviorNormal,
						Spec: connect.Spec{
							Procedure:  "/scripted/Status",
							StreamType: connect.StreamTypeUnary,
						},
					}
				}
				callMu.Lock()
				r.executeCall(plan)
				callMu.Unlock()
				if err := sleepCtx(ctx, protocolAdversarialPacing); err != nil {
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

func (r *Runner) invokeProtocolAdversarial(ctx context.Context, method *MethodDef, plan callPlan) invokeResult {
	variant, ok := protocolAdversarialVariantByName(plan.ProtocolVariant)
	if !ok {
		return invokeResult{err: fmt.Errorf("unknown protocol-adversarial variant %q", plan.ProtocolVariant)}
	}
	switch variant.mode {
	case protocolModeHeaderless:
		return r.invokeProtocolHeaderless(ctx, plan, method)
	case protocolModeScriptedStatus:
		return r.invokeProtocolScriptedStatus(ctx, plan, method)
	}
	client := r.currentClient()
	if variant.batchBidi {
		return invokeProtocolBidiBatch(ctx, client, plan, method)
	}
	switch plan.Shape {
	case model.ShapeUnary:
		return invokeUnary(ctx, client, plan, method)
	case model.ShapeClient:
		return invokeClientStream(ctx, client, plan, method)
	case model.ShapeServer:
		return invokeServerStream(ctx, client, plan, method)
	default:
		return invokeBidi(ctx, client, plan, method)
	}
}

// invokeProtocolHeaderless creates one dedicated client while the proxy hides
// the broker's header capability. nats.go then rejects every HPUB/HMSG with
// ErrHeadersNotSupported, which connectnats must map to Unimplemented. The
// scenario serializes calls, so no other client connects during the override.
func (r *Runner) invokeProtocolHeaderless(ctx context.Context, plan callPlan, method *MethodDef) invokeResult {
	r.proxy.SetHeaderlessInfo(true)
	defer r.proxy.SetHeaderlessInfo(false)
	return r.withDedicatedClient(nil, func(client *connect.Client) invokeResult {
		return invokeUnary(ctx, client, plan, method)
	})
}

// invokeProtocolScriptedStatus answers a unary request with a forged message
// that carries both a NATS Status header and a Connect error header. NATS
// status handling must win, so the call is Unavailable with the status text.
func (r *Runner) invokeProtocolScriptedStatus(ctx context.Context, plan callPlan, method *MethodDef) invokeResult {
	peer, err := r.dedicatedNatsConn("protocol-scripted-status")
	if err != nil {
		return invokeResult{err: err}
	}
	defer peer.Close()
	sub, err := peer.SubscribeSync(protocolScriptedStatusSubject)
	if err != nil {
		return invokeResult{err: err}
	}
	if err := peer.Flush(); err != nil {
		return invokeResult{err: err}
	}
	replyDone := make(chan struct{})
	go func() {
		defer close(replyDone)
		request, nextErr := sub.NextMsg(2 * time.Second)
		if nextErr != nil || request.Reply == "" {
			return
		}
		reply := nats.NewMsg(request.Reply)
		reply.Header.Set("Status", "503")
		reply.Header.Set("Description", "No Responders")
		reply.Header.Set("Connect-Error-Code", "invalid_argument")
		reply.Header.Set("Connect-Error-Message", "must be ignored")
		_ = peer.PublishMsg(reply)
		_ = peer.Flush()
	}()
	out := invokeUnary(ctx, r.currentClient(), plan, method)
	select {
	case <-replyDone:
	case <-time.After(2 * time.Second):
	}
	return out
}

// invokeProtocolBidiBatch sends every request before reading any response so
// server-to-client msg mutations see the full response sequence even when the
// client would otherwise wait for an echo before sending the next request.
func invokeProtocolBidiBatch(ctx context.Context, client *connect.Client, plan callPlan, method *MethodDef) invokeResult {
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
			if errors.Is(err, io.EOF) {
				var tmp wrapperspb.BytesValue
				if recvErr := stream.Receive(&tmp); recvErr != nil {
					out.err = recvErr
				} else {
					out.err = err
				}
				return out
			}
			out.err = err
			return out
		}
		out.sent++
		notePayload(&out, payload)
		addDigestBytes(expected, payload)
	}
	out.expectedDigest = digestString(expected)
	if err := stream.CloseSend(); err != nil {
		if errors.Is(err, io.EOF) {
			var tmp wrapperspb.BytesValue
			if recvErr := stream.Receive(&tmp); recvErr != nil {
				out.err = recvErr
			} else {
				out.err = err
			}
			return out
		}
		out.err = err
		return out
	}
	received := sha256.New()
	for i := 0; i < plan.StreamCount; i++ {
		var response wrapperspb.BytesValue
		if err := stream.Receive(&response); err != nil {
			out.err = err
			return out
		}
		out.received++
		addDigestBytes(received, response.Value)
	}
	out.receivedDigest = digestString(received)
	var extra wrapperspb.BytesValue
	switch err := stream.Receive(&extra); {
	case err == nil:
		out.protocolNote = "protocol bidi batch returned an extra response"
	case !errors.Is(err, io.EOF):
		out.err = err
	}
	return out
}
