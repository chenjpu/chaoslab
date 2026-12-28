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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"runtime/debug"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"github.com/chenjpu/connectnats"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/chenjpu/chaoslab/internal/model"
	"github.com/chenjpu/chaoslab/internal/rng"
)

// callPlan is everything one call needs. Payload bytes are generated from
// PayloadSeed and PayloadSizes inside invoke so large streams do not keep whole
// request sets in memory.
type callPlan struct {
	ID                    string
	Phase                 string
	ServiceIdx            int
	MethodIdx             int
	Shape                 string
	Behavior              string
	PayloadSeed           uint64
	PayloadSizes          []int
	StreamCount           int
	ExpectedCode          string
	ExpectedErrorContains string
	ExpectedErrorEmpty    bool
	Recovery              bool
	Timeout               time.Duration
	OpeningVariant        string
	RestartVariant        string
	CancelVariant         string
	FlowVariant           string
	LoopReceive           bool
	ExpectNoHeader        bool
	ExpectNoTrailer       bool
	ExpectCancel          bool
	CallbackVariant       string
	ProtocolVariant       string
	LimitsVariant         string
	MethodOverride        *MethodDef
	ServiceOverride       string
	ClientOverride        *connect.Client
}

func (r *Runner) methodForPlan(plan callPlan) *MethodDef {
	if plan.MethodOverride != nil {
		return plan.MethodOverride
	}
	return &r.topo.Services[plan.ServiceIdx].Methods[plan.MethodIdx]
}

func (r *Runner) serviceTokenForPlan(plan callPlan) string {
	if plan.ServiceOverride != "" {
		return plan.ServiceOverride
	}
	return r.topo.Services[plan.ServiceIdx].Token
}

type invokeResult struct {
	sent            int
	received        int
	expectedDigest  string
	receivedDigest  string
	protocolNote    string
	err             error
	payloadBytes    int
	maxMessageBytes int
}

func expectedMessages(shape string, streamCount int) int {
	switch shape {
	case model.ShapeServer, model.ShapeBidi:
		return streamCount
	default:
		return 1
	}
}

func planSize(p callPlan, i int) int {
	if i < 0 || i >= len(p.PayloadSizes) {
		return 0
	}
	return p.PayloadSizes[i]
}

func payloadBytes(seed uint64, index, size int) []byte {
	b := make([]byte, size)
	state := seed ^ (uint64(index)+1)*0x9e3779b97f4a7c15
	for i := 0; i < size; {
		state += 0x9e3779b97f4a7c15
		z := state
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z ^= z >> 31
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], z)
		i += copy(b[i:], tmp[:])
	}
	return b
}

func addDigestBytes(h hash.Hash, b []byte) {
	var size [8]byte
	binary.BigEndian.PutUint64(size[:], uint64(len(b)))
	_, _ = h.Write(size[:])
	_, _ = h.Write(b)
}

func addDigestUint64(h hash.Hash, v uint64) {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	_, _ = h.Write(buf[:])
}

func digestString(h hash.Hash) string {
	return "sha256:" + hex.EncodeToString(h.Sum(nil))
}

func digestBytes(b []byte) string {
	h := sha256.New()
	addDigestBytes(h, b)
	return digestString(h)
}

func notePayload(out *invokeResult, payload []byte) {
	out.payloadBytes += len(payload)
	if len(payload) > out.maxMessageBytes {
		out.maxMessageBytes = len(payload)
	}
}

func safeClose(stream connect.ClientStream) {
	if stream != nil {
		_ = stream.Close()
	}
}

func (r *Runner) invoke(ctx context.Context, plan callPlan) invokeResult {
	method := r.methodForPlan(plan)
	if plan.CallbackVariant != "" {
		return r.invokeCallbackPanic(ctx, method, plan)
	}
	if plan.ProtocolVariant != "" {
		return r.invokeProtocolAdversarial(ctx, method, plan)
	}
	if plan.LimitsVariant != "" {
		return r.invokeResourceLimits(ctx, method, plan)
	}
	if plan.OpeningVariant != "" {
		return r.invokeOpeningCancel(ctx, method, plan)
	}
	if plan.RestartVariant != "" {
		return r.invokeRestartOpening(ctx, method, plan)
	}
	if plan.CancelVariant != "" {
		return r.invokeCancelLoss(ctx, method, plan)
	}
	if plan.FlowVariant != "" {
		return r.invokeFlowVariant(ctx, method, plan)
	}
	client := r.currentClient()
	if plan.ClientOverride != nil {
		client = plan.ClientOverride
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

func invokeUnary(ctx context.Context, client *connect.Client, plan callPlan, method *MethodDef) invokeResult {
	var out invokeResult
	payload := payloadBytes(plan.PayloadSeed, 0, planSize(plan, 0))
	expected := sha256.New()
	addDigestBytes(expected, payload)
	out.expectedDigest = digestString(expected)
	out.sent = 1
	notePayload(&out, payload)

	var res wrapperspb.BytesValue
	err := client.CallUnary(ctx, method.Spec, &wrapperspb.BytesValue{Value: payload}, &res)
	if err != nil {
		out.err = err
		return out
	}
	out.received = 1
	received := sha256.New()
	addDigestBytes(received, res.Value)
	out.receivedDigest = digestString(received)
	return out
}

func invokeClientStream(ctx context.Context, client *connect.Client, plan callPlan, method *MethodDef) invokeResult {
	var out invokeResult
	stream, err := client.CallClientStream(ctx, method.Spec)
	if err != nil {
		out.err = err
		return out
	}
	defer safeClose(stream)

	// The client-stream response is one message containing the concatenation
	// of every request payload, so the digest covers that single response.
	var expected bytes.Buffer
	for i := 0; i < plan.StreamCount; i++ {
		payload := payloadBytes(plan.PayloadSeed, i, planSize(plan, i))
		expected.Write(payload)
		if err := stream.Send(&wrapperspb.BytesValue{Value: payload}); err != nil {
			if errors.Is(err, io.EOF) {
				var first wrapperspb.BytesValue
				if receiveErr := stream.Receive(&first); receiveErr == nil {
					out.received = 1
					received := sha256.New()
					addDigestBytes(received, first.Value)
					out.receivedDigest = digestString(received)
					out.protocolNote = fmt.Sprintf("Send returned io.EOF at request %d but the server returned a response", i)
					return out
				} else {
					out.err = receiveErr
					return out
				}
			}
			out.err = err
			return out
		}
		out.sent++
		notePayload(&out, payload)
	}
	out.expectedDigest = digestBytes(expected.Bytes())
	if err := stream.CloseSend(); err != nil {
		out.err = err
		return out
	}
	var res wrapperspb.BytesValue
	if err := stream.Receive(&res); err != nil {
		out.err = err
		return out
	}
	out.received = 1
	received := sha256.New()
	addDigestBytes(received, res.Value)
	out.receivedDigest = digestString(received)

	var extra wrapperspb.BytesValue
	switch err := stream.Receive(&extra); {
	case err == nil:
		out.protocolNote = "client-stream returned more than one response message"
	case !errors.Is(err, io.EOF):
		out.err = err
	}
	return out
}

func invokeServerStream(ctx context.Context, client *connect.Client, plan callPlan, method *MethodDef) invokeResult {
	var out invokeResult
	expected := sha256.New()
	for i := 1; i <= plan.StreamCount; i++ {
		addDigestUint64(expected, uint64(i))
	}
	out.expectedDigest = digestString(expected)
	out.sent = 1

	stream, err := client.CallServerStream(ctx, method.Spec, &wrapperspb.UInt64Value{Value: uint64(plan.StreamCount)})
	if err != nil {
		out.err = err
		return out
	}
	defer safeClose(stream)
	received := sha256.New()
	for {
		var res wrapperspb.UInt64Value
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
		addDigestUint64(received, res.Value)
	}
}

func invokeBidi(ctx context.Context, client *connect.Client, plan callPlan, method *MethodDef) invokeResult {
	var out invokeResult
	stream, err := client.CallClientStream(ctx, method.Spec)
	if err != nil {
		out.err = err
		return out
	}
	defer safeClose(stream)

	expected := sha256.New()
	received := sha256.New()
	for i := 0; i < plan.StreamCount; i++ {
		payload := payloadBytes(plan.PayloadSeed, i, planSize(plan, i))
		if err := stream.Send(&wrapperspb.BytesValue{Value: payload}); err != nil {
			if errors.Is(err, io.EOF) {
				var tmp wrapperspb.BytesValue
				if receiveErr := stream.Receive(&tmp); receiveErr == nil {
					out.protocolNote = fmt.Sprintf("bidi Send returned io.EOF before expected responses (sent %d of %d)", out.sent, plan.StreamCount)
					return out
				} else {
					out.err = receiveErr
					return out
				}
			}
			out.err = err
			return out
		}
		out.sent++
		notePayload(&out, payload)
		addDigestBytes(expected, payload)

		var res wrapperspb.BytesValue
		if err := stream.Receive(&res); err != nil {
			out.err = err
			return out
		}
		out.received++
		addDigestBytes(received, res.Value)
	}
	out.expectedDigest = digestString(expected)
	out.receivedDigest = digestString(received)

	if err := stream.CloseSend(); err != nil {
		out.err = err
		return out
	}
	var extra wrapperspb.BytesValue
	switch err := stream.Receive(&extra); {
	case err == nil:
		out.protocolNote = "bidi returned an extra response after all requests were answered"
	case !errors.Is(err, io.EOF):
		out.err = err
	}
	return out
}

// executeCall runs one plan with a hard watchdog, classifies the observed
// outcome, and appends the row to the ledger. It never returns without writing
// a row, including for a hang or an escaped panic.
func (r *Runner) executeCall(plan callPlan) model.CallRecord {
	started := time.Now().UTC()
	method := r.methodForPlan(plan)
	rec := model.CallRecord{
		SchemaVersion:         model.SchemaVersion,
		ID:                    plan.ID,
		Seed:                  r.cfg.Seed,
		Phase:                 plan.Phase,
		Service:               r.serviceTokenForPlan(plan),
		Procedure:             method.Spec.Procedure,
		Method:                method.Name,
		Shape:                 plan.Shape,
		Behavior:              plan.Behavior,
		StartedAt:             started,
		StartedUnixMS:         started.UnixMilli(),
		ExpectedCode:          plan.ExpectedCode,
		ExpectedErrorContains: plan.ExpectedErrorContains,
		ExpectedErrorEmpty:    plan.ExpectedErrorEmpty,
		ExpectNoHeader:        plan.ExpectNoHeader,
		ExpectNoTrailer:       plan.ExpectNoTrailer,
		ExpectCancel:          plan.ExpectCancel,
		StreamCount:           plan.StreamCount,
		ExpectedMessage:       expectedMessages(plan.Shape, plan.StreamCount),
		Recovery:              plan.Recovery,
		FaultsAtStart:         r.activeFaultKinds(),
	}
	finish := func() {
		ended := time.Now().UTC()
		rec.EndedAt = ended
		rec.EndedUnixMS = ended.UnixMilli()
		rec.DurationMS = float64(ended.Sub(started).Microseconds()) / 1000
		rec.FaultsAtEnd = r.activeFaultKinds()
		if err := r.store.AppendCall(rec); err != nil {
			r.warn("artifact: append call: " + err.Error())
		}
		r.ledgerRows.Add(1)
		r.appendCall(rec)
	}

	callTimeout := plan.Timeout
	if callTimeout <= 0 {
		callTimeout = r.cfg.CallTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	if r.hasActiveFault(faultClientCancel) {
		// Alternate immediate cancellation with a 0-3ms deadline so calls hit
		// both the pre-publish and in-flight cancellation paths.
		delay := time.Duration((plan.PayloadSeed+r.cfg.Seed)%4) * time.Millisecond
		if plan.PayloadSeed&1 == 0 {
			cctx, ccancel := context.WithCancel(ctx)
			timer := time.AfterFunc(delay, ccancel)
			defer func() {
				timer.Stop()
				ccancel()
			}()
			ctx = cctx
		} else {
			cctx, ccancel := context.WithTimeout(ctx, delay)
			defer ccancel()
			ctx = cctx
		}
	}
	ctx, info := connect.NewClientContext(ctx)
	rec.Nonce = fmt.Sprintf("%016x", rng.SeedFor(plan.PayloadSeed^r.cfg.Seed, "nonce:"+plan.ID))
	info.RequestHeader().Set(headerCall, plan.ID)
	info.RequestHeader().Set(headerNonce, rec.Nonce)

	type outcome struct {
		res   invokeResult
		panic string
		stack string
	}
	done := make(chan outcome, 1)
	go func() {
		var out outcome
		defer func() {
			if p := recover(); p != nil {
				out.panic = fmt.Sprint(p)
				out.stack = string(debug.Stack())
			}
			done <- out
		}()
		out.res = r.invoke(ctx, plan)
	}()

	watchdog := time.NewTimer(callTimeout + 2*time.Second)
	defer watchdog.Stop()
	var out outcome
	select {
	case out = <-done:
	case <-watchdog.C:
		rec.Outcome = model.OutcomeHang
		rec.ErrorCode = "hang"
		rec.ErrorMessage = fmt.Sprintf("call did not return within %v (call timeout %v)", callTimeout+2*time.Second, callTimeout)
		finish()
		return rec
	}

	if out.panic != "" {
		rec.Outcome = model.OutcomePanic
		rec.ErrorCode = "panic"
		rec.ErrorMessage = out.panic
		if len(out.stack) > 4096 {
			out.stack = out.stack[:4096]
		}
		rec.EscapedPanic = out.stack
		finish()
		return rec
	}

	res := out.res
	rec.SentMessages = res.sent
	rec.ReceivedMessage = res.received
	rec.DigestExpected = res.expectedDigest
	rec.DigestReceived = res.receivedDigest
	rec.PayloadBytes = res.payloadBytes
	rec.MaxMessageBytes = res.maxMessageBytes
	rec.ProtocolNote = res.protocolNote
	rec.MetaHeaderGot = info.ResponseHeader().Get(headerEcho)
	rec.MetaTrailerGot = info.ResponseTrailer().Get(headerTrailer)
	if clientInfo, ok := info.TransportInfo.(*connectnats.ClientInfo); ok && clientInfo != nil {
		rec.StreamID = clientInfo.StreamID
	}

	if res.err == nil {
		rec.Outcome = model.OutcomeOK
	} else {
		rec.Outcome = model.OutcomeError
		rec.ErrorCode, rec.ErrorMessage, rec.ErrorDetail = classifyError(res.err)
	}
	finish()
	return rec
}

func classifyError(err error) (code, message, detail string) {
	message = truncate(err.Error(), 1024)
	var connectErr *connect.Error
	if errors.As(err, &connectErr) {
		code = connectErr.Code().String()
		message = truncate(connectErr.Message(), 1024)
		var details []string
		for _, d := range connectErr.Details() {
			decoded, decodeErr := connectproto.UnmarshalErrorDetail(d)
			if decodeErr != nil {
				details = append(details, "unmarshal:"+decodeErr.Error())
				continue
			}
			if str, ok := decoded.(*wrapperspb.StringValue); ok {
				details = append(details, str.Value)
			} else {
				details = append(details, fmt.Sprint(decoded))
			}
		}
		detail = truncate(strings.Join(details, ","), 1024)
		return code, message, detail
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		code = "deadline_exceeded"
	case errors.Is(err, context.Canceled):
		code = "canceled"
	case errors.Is(err, io.EOF):
		code = "eof"
	default:
		code = "unknown"
	}
	return code, message, ""
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "...(truncated)"
}

// loadWorker owns a deterministic per-worker RNG and call sequence.
type loadWorker struct {
	id       int
	rng      *rng.RNG
	services []ServiceDef
	seq      int
}

func (w *loadWorker) next(planProfile workloadProfile) callPlan {
	defer func() { w.seq++ }()
	svcIdx := w.rng.IntN(len(w.services))
	svc := w.services[svcIdx]
	plan := callPlan{
		Phase:      "load",
		ServiceIdx: svcIdx,
		Shape:      model.ShapeUnary,
		Behavior:   model.BehaviorNormal,
	}
	id := func() string {
		return fmt.Sprintf("load-w%03d-%06d", w.id, w.seq)
	}

	extras := make([]int, 0, 4)
	for i := range svc.Methods {
		if svc.Methods[i].Behavior != model.BehaviorNormal {
			extras = append(extras, i)
		}
	}
	if len(extras) > 0 && w.rng.IntN(1000) < planProfile.specialPermille {
		methodIdx := extras[w.rng.IntN(len(extras))]
		method := &svc.Methods[methodIdx]
		plan.ID = id()
		plan.MethodIdx = methodIdx
		plan.Shape = method.Shape
		plan.Behavior = method.Behavior
		plan.PayloadSeed = w.rng.Uint64()
		plan.PayloadSizes = []int{w.rng.IntN(65)}
		plan.StreamCount = 1
		plan.ExpectedCode = expectedCodeFor(method.Behavior)
		return plan
	}

	methodIdx := w.rng.IntN(4)
	method := &svc.Methods[methodIdx]
	plan.ID = id()
	plan.MethodIdx = methodIdx
	plan.Shape = method.Shape
	plan.Behavior = method.Behavior
	plan.PayloadSeed = w.rng.Uint64()
	switch plan.Shape {
	case model.ShapeUnary:
		plan.PayloadSizes = []int{planProfile.pickUnarySize(w.rng)}
		plan.StreamCount = 1
	case model.ShapeServer:
		plan.StreamCount = planProfile.pickStreamCount(w.rng)
	case model.ShapeClient, model.ShapeBidi:
		plan.StreamCount = planProfile.pickStreamCount(w.rng)
		plan.PayloadSizes = make([]int, plan.StreamCount)
		for i := range plan.PayloadSizes {
			plan.PayloadSizes[i] = w.rng.IntN(planProfile.streamPayloadMax + 1)
		}
	}
	return plan
}

func expectedCodeFor(behavior string) string {
	switch behavior {
	case model.BehaviorFail:
		return "invalid_argument"
	case model.BehaviorPanic:
		return "internal"
	default:
		return ""
	}
}

func phaseTag(phase string) string {
	switch phase {
	case "probe":
		return "probe"
	case "recovery":
		return "rec"
	default:
		return "load"
	}
}

// directPlan builds one deterministic non-worker plan for probes and recovery.
func (r *Runner) directPlan(phase, suffix string, svcIdx, methodIdx int, payloadSize, streamCount int, streamPayloadMax int) callPlan {
	svc := &r.topo.Services[svcIdx]
	method := &svc.Methods[methodIdx]
	seed := rng.SeedFor(r.cfg.Seed, "direct:"+phase+":"+suffix)
	plan := callPlan{
		ID:           phaseTag(phase) + "-" + suffix,
		Phase:        phase,
		ServiceIdx:   svcIdx,
		MethodIdx:    methodIdx,
		Shape:        method.Shape,
		Behavior:     method.Behavior,
		PayloadSeed:  seed,
		StreamCount:  streamCount,
		ExpectedCode: expectedCodeFor(method.Behavior),
		Recovery:     phase == "recovery",
	}
	switch method.Shape {
	case model.ShapeUnary:
		plan.StreamCount = 1
		plan.PayloadSizes = []int{payloadSize}
	case model.ShapeServer:
		plan.PayloadSizes = nil
	case model.ShapeClient, model.ShapeBidi:
		plan.PayloadSizes = make([]int, streamCount)
		for i := range plan.PayloadSizes {
			if streamPayloadMax <= 0 {
				plan.PayloadSizes[i] = 0
			} else {
				plan.PayloadSizes[i] = (payloadSize + i*37) % (streamPayloadMax + 1)
			}
		}
	}
	return plan
}
