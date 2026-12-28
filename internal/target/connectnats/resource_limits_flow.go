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
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/chenjpu/chaoslab/internal/model"
)

func limitsPlanParts(plan callPlan) [][]byte {
	parts := make([][]byte, plan.StreamCount)
	for i := range parts {
		parts[i] = payloadBytes(plan.PayloadSeed, i, planSize(plan, i))
	}
	return parts
}

func limitsConcat(parts [][]byte) []byte {
	total := 0
	for _, part := range parts {
		total += len(part)
	}
	out := make([]byte, 0, total)
	for _, part := range parts {
		out = append(out, part...)
	}
	return out
}

func limitsClientStreamResult(plan callPlan, sent int, want, got []byte) invokeResult {
	maxMessage := 0
	for i := 0; i < sent; i++ {
		if n := planSize(plan, i); n > maxMessage {
			maxMessage = n
		}
	}
	return invokeResult{
		sent:            sent,
		received:        1,
		expectedDigest:  digestBytes(want),
		receivedDigest:  digestBytes(got),
		payloadBytes:    len(want),
		maxMessageBytes: maxMessage,
	}
}

func limitsRecvClientStreamResponse(stream connect.ClientStream, want []byte) ([]byte, error) {
	var res wrapperspb.BytesValue
	if err := stream.Receive(&res); err != nil {
		return nil, err
	}
	if !bytes.Equal(res.Value, want) {
		return nil, fmt.Errorf("client-stream response mismatch: got %d bytes, want %d", len(res.Value), len(want))
	}
	var extra wrapperspb.BytesValue
	if err := stream.Receive(&extra); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("Receive after response = %v, want io.EOF", err)
	}
	return res.Value, nil
}

func limitsConcatHandler(wait <-chan struct{}) connect.ServerFunc {
	return func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
		select {
		case <-wait:
		case <-ctx.Done():
			return ctx.Err()
		}
		prepareMeta(ctx)
		var buf bytes.Buffer
		for {
			var req wrapperspb.BytesValue
			err := stream.Receive(&req)
			if errors.Is(err, io.EOF) {
				return stream.Send(&wrapperspb.BytesValue{Value: buf.Bytes()})
			}
			if err != nil {
				return err
			}
			buf.Write(req.Value)
		}
	}
}

func (r *Runner) limitsWindowOneCredit(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	allowReceive := make(chan struct{})
	allowOnce := limitsCloseOnce(allowReceive)
	defer allowOnce()
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: limitsConcatHandler(allowReceive)}},
		connectnats.WithWindow(1)); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(connectnats.WithWindow(1)); err != nil {
		return invokeResult{}, err
	}
	parts := limitsPlanParts(plan)
	stream, err := s.client.CallClientStream(ctx, method.Spec)
	if err != nil {
		return invokeResult{}, fmt.Errorf("CallClientStream: %w", err)
	}
	defer safeClose(stream)
	if err := stream.SendHeaders(); err != nil {
		return invokeResult{}, fmt.Errorf("SendHeaders: %w", err)
	}
	if err := stream.Send(&wrapperspb.BytesValue{Value: parts[0]}); err != nil {
		return invokeResult{}, fmt.Errorf("first Send: %w", err)
	}
	sendDone := make(chan error, 1)
	go func() {
		sendDone <- stream.Send(&wrapperspb.BytesValue{Value: parts[1]})
	}()
	select {
	case err := <-sendDone:
		return invokeResult{}, fmt.Errorf("second Send returned before credit: %v", err)
	case <-time.After(120 * time.Millisecond):
	}
	allowOnce()
	if err, ok := limitsWaitChannel(sendDone, 2*time.Second); !ok || err != nil {
		return invokeResult{}, fmt.Errorf("second Send after credit: ok=%t err=%v", ok, err)
	}
	if err := stream.CloseSend(); err != nil {
		return invokeResult{}, fmt.Errorf("CloseSend: %w", err)
	}
	want := limitsConcat(parts)
	got, err := limitsRecvClientStreamResponse(stream, want)
	if err != nil {
		return invokeResult{}, err
	}
	return limitsClientStreamResult(plan, len(parts), want, got), nil
}

func (r *Runner) limitsWindowZeroBurst(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: handlerFor(*method)}},
		connectnats.WithWindow(0),
		connectnats.WithStreamMaxBytes(1<<20)); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(
		connectnats.WithWindow(0),
		connectnats.WithStreamMaxBytes(1<<20),
	); err != nil {
		return invokeResult{}, err
	}
	out := invokeClientStream(ctx, s.client, plan, method)
	if out.err != nil {
		return invokeResult{}, fmt.Errorf("unlimited-window burst: %w", out.err)
	}
	return out, nil
}

func (r *Runner) limitsStreamMaxExact(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	release := make(chan struct{})
	releaseOnce := limitsCloseOnce(release)
	defer releaseOnce()
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: limitsConcatHandler(release)}},
		connectnats.WithWindow(0),
		connectnats.WithStreamMaxBytes(8)); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(); err != nil {
		return invokeResult{}, err
	}
	parts := limitsPlanParts(plan)
	stream, err := s.client.CallClientStream(ctx, method.Spec)
	if err != nil {
		return invokeResult{}, fmt.Errorf("CallClientStream: %w", err)
	}
	defer safeClose(stream)
	if err := stream.SendHeaders(); err != nil {
		return invokeResult{}, fmt.Errorf("SendHeaders: %w", err)
	}
	for i, part := range parts {
		if err := stream.Send(&wrapperspb.BytesValue{Value: part}); err != nil {
			return invokeResult{}, fmt.Errorf("Send %d: %w", i, err)
		}
	}
	if err := stream.CloseSend(); err != nil {
		return invokeResult{}, fmt.Errorf("CloseSend: %w", err)
	}
	releaseOnce()
	want := limitsConcat(parts)
	got, err := limitsRecvClientStreamResponse(stream, want)
	if err != nil {
		return invokeResult{}, err
	}
	return limitsClientStreamResult(plan, len(parts), want, got), nil
}

func (r *Runner) limitsOpenEmbeddedOverBudget(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: handlerFor(*method)}},
		connectnats.WithWindow(0),
		connectnats.WithStreamMaxBytes(8)); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(); err != nil {
		return invokeResult{}, err
	}
	stream, err := s.client.CallClientStream(ctx, method.Spec)
	if err != nil {
		return invokeResult{}, fmt.Errorf("CallClientStream: %w", err)
	}
	defer safeClose(stream)
	// Sending without SendHeaders embeds this message in the open frame.
	if err := stream.Send(&wrapperspb.BytesValue{Value: bytes.Repeat([]byte("o"), 100)}); err != nil {
		return invokeResult{}, fmt.Errorf("embedded first Send: %w", err)
	}
	var res wrapperspb.BytesValue
	recvErr := stream.Receive(&res)
	if connect.CodeOf(recvErr) != connect.CodeResourceExhausted || !strings.Contains(recvErr.Error(), "stream buffered") {
		return invokeResult{}, fmt.Errorf("open-embedded oversized message = %v, want resource_exhausted stream buffered", recvErr)
	}
	if s.invoked.Load() != 0 {
		return invokeResult{}, fmt.Errorf("handler ran for an open-embedded message over the stream budget")
	}
	return invokeResult{err: recvErr}, nil
}

func (r *Runner) limitsClientSendStall(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	allowReceive := make(chan struct{})
	allowOnce := limitsCloseOnce(allowReceive)
	defer allowOnce()
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: limitsConcatHandler(allowReceive)}},
		connectnats.WithWindow(1)); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(connectnats.WithSendStallTimeout(120 * time.Millisecond)); err != nil {
		return invokeResult{}, err
	}
	parts := limitsPlanParts(plan)
	stream, err := s.client.CallClientStream(ctx, method.Spec)
	if err != nil {
		return invokeResult{}, fmt.Errorf("CallClientStream: %w", err)
	}
	defer safeClose(stream)
	if err := stream.SendHeaders(); err != nil {
		return invokeResult{}, fmt.Errorf("SendHeaders: %w", err)
	}
	if err := stream.Send(&wrapperspb.BytesValue{Value: parts[0]}); err != nil {
		return invokeResult{}, fmt.Errorf("first Send: %w", err)
	}
	start := time.Now()
	stallErr := stream.Send(&wrapperspb.BytesValue{Value: parts[1]})
	elapsed := time.Since(start)
	if connect.CodeOf(stallErr) != connect.CodeResourceExhausted || !strings.Contains(stallErr.Error(), "send stalled") {
		return invokeResult{}, fmt.Errorf("stalled Send = %v, want resource_exhausted send stalled", stallErr)
	}
	if elapsed < 60*time.Millisecond || elapsed > 3*time.Second {
		return invokeResult{}, fmt.Errorf("stalled Send returned after %v, want about 120ms", elapsed)
	}
	allowOnce()
	if err := stream.Send(&wrapperspb.BytesValue{Value: parts[1]}); err != nil {
		return invokeResult{}, fmt.Errorf("retry Send after credit: %w", err)
	}
	if err := stream.CloseSend(); err != nil {
		return invokeResult{}, fmt.Errorf("CloseSend: %w", err)
	}
	want := limitsConcat(parts)
	if _, err := limitsRecvClientStreamResponse(stream, want); err != nil {
		return invokeResult{}, fmt.Errorf("stream recovery after stall: %w", err)
	}
	return invokeResult{err: stallErr}, nil
}

func (r *Runner) limitsServerSendStall(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	handlerErr := make(chan error, 1)
	handler := func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
		prepareMeta(ctx)
		var req wrapperspb.UInt64Value
		if err := stream.Receive(&req); err != nil {
			handlerErr <- err
			return err
		}
		if err := stream.Send(&wrapperspb.UInt64Value{Value: 1}); err != nil {
			handlerErr <- err
			return err
		}
		err := stream.Send(&wrapperspb.UInt64Value{Value: 2})
		handlerErr <- err
		return err
	}
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: handler}},
		connectnats.WithSendStallTimeout(100*time.Millisecond)); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(connectnats.WithWindow(1)); err != nil {
		return invokeResult{}, err
	}
	stream, err := s.client.CallServerStream(ctx, method.Spec, &wrapperspb.UInt64Value{Value: 2})
	if err != nil {
		return invokeResult{}, fmt.Errorf("CallServerStream: %w", err)
	}
	defer safeClose(stream)
	handlerStallErr, ok := limitsWaitChannel(handlerErr, 2*time.Second)
	if !ok {
		return invokeResult{}, errors.New("handler did not report the stall timeout")
	}
	if connect.CodeOf(handlerStallErr) != connect.CodeResourceExhausted || !strings.Contains(handlerStallErr.Error(), "send stalled") {
		return invokeResult{}, fmt.Errorf("handler Send = %v, want resource_exhausted send stalled", handlerStallErr)
	}
	var first wrapperspb.UInt64Value
	if err := stream.Receive(&first); err != nil {
		return invokeResult{}, fmt.Errorf("first response: %w", err)
	}
	if first.Value != 1 {
		return invokeResult{}, fmt.Errorf("first response = %d, want 1", first.Value)
	}
	var next wrapperspb.UInt64Value
	recvErr := stream.Receive(&next)
	if connect.CodeOf(recvErr) != connect.CodeResourceExhausted {
		return invokeResult{}, fmt.Errorf("Receive end error = %v, want resource_exhausted", recvErr)
	}
	return invokeResult{err: recvErr}, nil
}

func (r *Runner) limitsStreamIdleTimeout(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	handlerErr := make(chan error, 1)
	handler := func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
		prepareMeta(ctx)
		var req wrapperspb.UInt64Value
		if err := stream.Receive(&req); err != nil {
			handlerErr <- err
			return err
		}
		<-ctx.Done()
		err := ctx.Err()
		handlerErr <- err
		return err
	}
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: handler}},
		connectnats.WithKeepalive(40*time.Millisecond, 500*time.Millisecond),
		connectnats.WithStreamIdleTimeout(150*time.Millisecond)); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(connectnats.WithKeepalive(50*time.Millisecond, 500*time.Millisecond)); err != nil {
		return invokeResult{}, err
	}
	out := invokeServerStream(ctx, s.client, plan, method)
	if connect.CodeOf(out.err) != connect.CodeDeadlineExceeded || !strings.Contains(out.err.Error(), "no progress") {
		return invokeResult{}, fmt.Errorf("idle stream Receive = %v, want deadline_exceeded no progress", out.err)
	}
	err, ok := limitsWaitChannel(handlerErr, 2*time.Second)
	if !ok {
		return invokeResult{}, errors.New("handler was not released by the idle timeout")
	}
	if !errors.Is(err, context.Canceled) {
		return invokeResult{}, fmt.Errorf("handler ctx error = %v, want context.Canceled", err)
	}
	return out, nil
}

func (r *Runner) limitsKeepaliveSymmetric(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	const interval = 50 * time.Millisecond
	const timeout = 200 * time.Millisecond
	handler := func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
		prepareMeta(ctx)
		var req wrapperspb.UInt64Value
		if err := stream.Receive(&req); err != nil {
			return err
		}
		timer := time.NewTimer(600 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
		return stream.Send(&wrapperspb.UInt64Value{Value: 1})
	}
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: handler}},
		connectnats.WithKeepalive(interval, timeout)); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(connectnats.WithKeepalive(interval, timeout)); err != nil {
		return invokeResult{}, err
	}
	out := invokeServerStream(ctx, s.client, plan, method)
	if out.err != nil {
		return invokeResult{}, fmt.Errorf("idle stream with symmetric keepalive: %w", out.err)
	}
	return out, nil
}

func (r *Runner) limitsKeepaliveOneSided(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	release := make(chan struct{})
	releaseOnce := limitsCloseOnce(release)
	defer releaseOnce()
	handlerDone := make(chan error, 1)
	handler := func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
		prepareMeta(ctx)
		var req wrapperspb.UInt64Value
		if err := stream.Receive(&req); err != nil {
			handlerDone <- err
			return err
		}
		var err error
		select {
		case <-ctx.Done():
			err = ctx.Err()
		case <-release:
		}
		handlerDone <- err
		return err
	}
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: handler}},
		connectnats.WithKeepalive(0, 0)); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(connectnats.WithKeepalive(50*time.Millisecond, 250*time.Millisecond)); err != nil {
		return invokeResult{}, err
	}
	out := invokeServerStream(ctx, s.client, plan, method)
	if connect.CodeOf(out.err) != connect.CodeUnavailable || !strings.Contains(out.err.Error(), "no frame") {
		return invokeResult{}, fmt.Errorf("one-sided disabled keepalive Receive = %v, want unavailable no frame", out.err)
	}
	releaseOnce()
	if _, ok := limitsWaitChannel(handlerDone, 2*time.Second); !ok {
		return invokeResult{}, errors.New("server handler did not exit after disabled keepalive ended the call")
	}
	return out, nil
}

func (r *Runner) limitsMaxCallDuration(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	release := make(chan struct{})
	releaseOnce := limitsCloseOnce(release)
	defer releaseOnce()
	entered := make(chan struct{}, 1)
	handlerResult := make(chan error, 1)
	handlerDone := make(chan struct{}, 1)

	mainHandler := func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
		var req wrapperspb.UInt64Value
		if err := stream.Receive(&req); err != nil {
			handlerResult <- err
			handlerDone <- struct{}{}
			return err
		}
		select {
		case entered <- struct{}{}:
		default:
		}
		// Deliberately ignore ctx: WithMaxCallDuration must bound the call.
		<-release
		err := stream.Send(&wrapperspb.UInt64Value{Value: 2})
		handlerResult <- err
		handlerDone <- struct{}{}
		return err
	}
	sideSpec := s.sideSpec(model.ShapeUnary, "side")
	sideMethod := MethodDef{Name: "Side", Shape: model.ShapeUnary, Behavior: model.BehaviorNormal, Spec: sideSpec}
	if err := s.mount([]limitsMethod{
		{spec: method.Spec, handler: mainHandler},
		{spec: sideSpec, handler: handlerFor(sideMethod)},
	}, connectnats.WithMaxCallDuration(150*time.Millisecond),
		connectnats.WithMaxConcurrentCalls(1)); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(); err != nil {
		return invokeResult{}, err
	}
	stream, err := s.client.CallServerStream(ctx, method.Spec, &wrapperspb.UInt64Value{Value: 1})
	if err != nil {
		return invokeResult{}, fmt.Errorf("CallServerStream: %w", err)
	}
	defer safeClose(stream)
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		return invokeResult{}, errors.New("handler did not start")
	}
	start := time.Now()
	var res wrapperspb.UInt64Value
	recvErr := stream.Receive(&res)
	if connect.CodeOf(recvErr) != connect.CodeDeadlineExceeded || !strings.Contains(recvErr.Error(), "call deadline expired") {
		return invokeResult{}, fmt.Errorf("max call duration Receive = %v, want deadline_exceeded call deadline expired", recvErr)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		return invokeResult{}, fmt.Errorf("max call duration fired after %v", elapsed)
	}
	heldCtx, heldCancel := limitsTimeout(2 * time.Second)
	if err := limitsCallUnary(heldCtx, s.client, sideSpec, []byte("held")); connect.CodeOf(err) != connect.CodeResourceExhausted {
		heldCancel()
		return invokeResult{}, fmt.Errorf("unary while handler ignores ctx = %v, want resource_exhausted", err)
	}
	heldCancel()
	releaseOnce()
	select {
	case <-handlerDone:
	case <-time.After(2 * time.Second):
		return invokeResult{}, errors.New("handler did not return after release")
	}
	select {
	case lateErr := <-handlerResult:
		if lateErr == nil {
			return invokeResult{}, errors.New("late Send after max call duration succeeded")
		}
	case <-time.After(time.Second):
		return invokeResult{}, errors.New("missing late Send result")
	}
	deadline := time.Now().Add(2 * time.Second)
	var lastErr error
	for {
		callCtx, cancel := limitsTimeout(500 * time.Millisecond)
		lastErr = limitsCallUnary(callCtx, s.client, sideSpec, []byte("after"))
		cancel()
		if lastErr == nil {
			break
		}
		if connect.CodeOf(lastErr) != connect.CodeResourceExhausted || time.Now().After(deadline) {
			return invokeResult{}, fmt.Errorf("unary after handler return: %w", lastErr)
		}
		time.Sleep(10 * time.Millisecond)
	}
	return invokeResult{err: recvErr}, nil
}
