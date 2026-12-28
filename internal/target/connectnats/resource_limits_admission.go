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
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/chenjpu/chaoslab/internal/model"
)

// limitsServerConcurrentSlot checks that unary and framed calls share one
// server concurrency slot, reject over-limit calls with ResourceExhausted
// before running a handler, and release the slot after the first call returns.
func (r *Runner) limitsServerConcurrentSlot(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	releaseOnce := limitsCloseOnce(release)
	defer releaseOnce()

	sideSpec := s.sideSpec(model.ShapeServer, "side")
	sideMethod := MethodDef{Name: "Side", Shape: model.ShapeServer, Behavior: model.BehaviorNormal, Spec: sideSpec}
	mainHandler := func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
		prepareMeta(ctx)
		var req wrapperspb.BytesValue
		if err := stream.Receive(&req); err != nil {
			return err
		}
		return stream.Send(&wrapperspb.BytesValue{Value: req.Value})
	}
	if err := s.mount([]limitsMethod{
		{spec: method.Spec, handler: mainHandler},
		{spec: sideSpec, handler: handlerFor(sideMethod)},
	}, connectnats.WithMaxConcurrentCalls(1)); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(); err != nil {
		return invokeResult{}, err
	}

	firstCtx, firstCancel := limitsTimeout(3 * time.Second)
	defer firstCancel()
	firstDone := make(chan error, 1)
	go func() {
		firstDone <- limitsCallUnary(firstCtx, s.client, method.Spec, []byte("first"))
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		return invokeResult{}, errors.New("first unary handler did not start")
	}
	heldCtx, heldCancel := limitsTimeout(2 * time.Second)
	defer heldCancel()
	errOver := limitsCallUnary(heldCtx, s.client, method.Spec, []byte("over"))
	if connect.CodeOf(errOver) != connect.CodeResourceExhausted {
		return invokeResult{}, fmt.Errorf("second unary while slot held = %v, want resource_exhausted", errOver)
	}
	framedCtx, framedCancel := limitsTimeout(2 * time.Second)
	defer framedCancel()
	if err := limitsCallServerStream(framedCtx, s.client, sideSpec, 1); connect.CodeOf(err) != connect.CodeResourceExhausted {
		return invokeResult{}, fmt.Errorf("framed call while unary holds slot = %v, want resource_exhausted", err)
	}
	releaseOnce()
	if err, ok := limitsWaitChannel(firstDone, 2*time.Second); !ok || err != nil {
		return invokeResult{}, fmt.Errorf("first unary after release: ok=%t err=%v", ok, err)
	}
	afterCtx, afterCancel := limitsTimeout(2 * time.Second)
	defer afterCancel()
	if err := limitsCallUnary(afterCtx, s.client, method.Spec, []byte("after")); err != nil {
		return invokeResult{}, fmt.Errorf("unary after slot released: %w", err)
	}
	framedAfterCtx, framedAfterCancel := limitsTimeout(2 * time.Second)
	defer framedAfterCancel()
	if err := limitsCallServerStream(framedAfterCtx, s.client, sideSpec, 1); err != nil {
		return invokeResult{}, fmt.Errorf("framed call after slot released: %w", err)
	}
	return invokeResult{err: errOver}, nil
}

// limitsClientConcurrentSlot checks that a held client stream owns the only
// client slot, a second unary call is rejected, and closing the stream releases
// the slot for the next call.
func (r *Runner) limitsClientConcurrentSlot(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	release := make(chan struct{})
	releaseOnce := limitsCloseOnce(release)
	defer releaseOnce()
	handlerDone := make(chan error, 1)

	mainHandler := func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
		prepareMeta(ctx)
		var req wrapperspb.UInt64Value
		if err := stream.Receive(&req); err != nil {
			handlerDone <- err
			return err
		}
		if err := stream.Send(&wrapperspb.UInt64Value{Value: 1}); err != nil {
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
	sideSpec := s.sideSpec(model.ShapeUnary, "side")
	sideMethod := MethodDef{Name: "Side", Shape: model.ShapeUnary, Behavior: model.BehaviorNormal, Spec: sideSpec}
	if err := s.mount([]limitsMethod{
		{spec: method.Spec, handler: mainHandler},
		{spec: sideSpec, handler: handlerFor(sideMethod)},
	}); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(connectnats.WithMaxConcurrentCalls(1)); err != nil {
		return invokeResult{}, err
	}

	streamCtx, streamCancel := limitsTimeout(3 * time.Second)
	defer streamCancel()
	stream, err := s.client.CallServerStream(streamCtx, method.Spec, &wrapperspb.UInt64Value{Value: 1})
	if err != nil {
		return invokeResult{}, fmt.Errorf("CallServerStream: %w", err)
	}
	defer safeClose(stream)
	var first wrapperspb.UInt64Value
	if err := stream.Receive(&first); err != nil {
		return invokeResult{}, fmt.Errorf("first frame Receive: %w", err)
	}
	heldCtx, heldCancel := limitsTimeout(2 * time.Second)
	defer heldCancel()
	errHeld := limitsCallUnary(heldCtx, s.client, sideSpec, []byte("held"))
	if connect.CodeOf(errHeld) != connect.CodeResourceExhausted {
		return invokeResult{}, fmt.Errorf("unary while client slot held = %v, want resource_exhausted", errHeld)
	}
	if err := stream.Close(); err != nil {
		return invokeResult{}, fmt.Errorf("close held stream: %w", err)
	}
	if _, ok := limitsWaitChannel(handlerDone, 2*time.Second); !ok {
		return invokeResult{}, errors.New("held stream handler did not exit after Close")
	}
	afterCtx, afterCancel := limitsTimeout(2 * time.Second)
	defer afterCancel()
	if err := limitsCallUnary(afterCtx, s.client, sideSpec, []byte("after")); err != nil {
		return invokeResult{}, fmt.Errorf("unary after closing held stream: %w", err)
	}
	return invokeResult{err: errHeld}, nil
}

// limitsUnaryDeadlineRequired checks that WithUnaryDeadlineRequired rejects
// only unary calls without a deadline and does not leak the concurrency slot.
func (r *Runner) limitsUnaryDeadlineRequired(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	sideSpec := s.sideSpec(model.ShapeServer, "side")
	sideMethod := MethodDef{Name: "Side", Shape: model.ShapeServer, Behavior: model.BehaviorNormal, Spec: sideSpec}
	if err := s.mount([]limitsMethod{
		{spec: method.Spec, handler: handlerFor(*method)},
		{spec: sideSpec, handler: handlerFor(sideMethod)},
	}); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(
		connectnats.WithUnaryDeadlineRequired(),
		connectnats.WithMaxConcurrentCalls(1),
	); err != nil {
		return invokeResult{}, err
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())
	defer bgCancel()
	result := make(chan error, 1)
	go func() {
		result <- limitsCallUnary(bgCtx, s.client, method.Spec, []byte("x"))
	}()
	var firstErr error
	select {
	case firstErr = <-result:
	case <-time.After(time.Second):
		bgCancel()
		return invokeResult{}, errors.New("unary without deadline did not return")
	}
	if connect.CodeOf(firstErr) != connect.CodeInvalidArgument {
		return invokeResult{}, fmt.Errorf("unary without deadline = %v, want invalid_argument", firstErr)
	}
	deadlineCtx, deadlineCancel := limitsTimeout(2 * time.Second)
	defer deadlineCancel()
	if err := limitsCallUnary(deadlineCtx, s.client, method.Spec, []byte("x")); err != nil {
		return invokeResult{}, fmt.Errorf("unary with deadline after rejected call: %w", err)
	}
	frameCtx, frameCancel := context.WithCancel(context.Background())
	defer frameCancel()
	frameDone := make(chan error, 1)
	go func() {
		frameDone <- limitsCallServerStream(frameCtx, s.client, sideSpec, 1)
	}()
	select {
	case err := <-frameDone:
		if err != nil {
			return invokeResult{}, fmt.Errorf("framed call without deadline: %w", err)
		}
	case <-time.After(2 * time.Second):
		frameCancel()
		return invokeResult{}, errors.New("framed call without deadline did not complete")
	}
	return invokeResult{err: firstErr}, nil
}
