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
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectgzip"
	"github.com/chenjpu/connectnats"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func (r *Runner) limitsServerReadMax(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: handlerFor(*method)}},
		connectnats.WithReadMaxBytes(limitsBudget)); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(); err != nil {
		return invokeResult{}, err
	}
	exactCtx, cancel := limitsTimeout(2 * time.Second)
	defer cancel()
	if err := limitsCallUnary(exactCtx, s.client, method.Spec, make([]byte, limitsAtBudgetValue)); err != nil {
		return invokeResult{}, fmt.Errorf("request at readMax (%d): %w", limitsBudget, err)
	}
	out := invokeUnary(ctx, s.client, plan, method)
	if connect.CodeOf(out.err) != connect.CodeResourceExhausted {
		return invokeResult{}, fmt.Errorf("request above readMax = %v, want resource_exhausted", out.err)
	}
	return out, nil
}

func (r *Runner) limitsServerStreamMax(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: handlerFor(*method)}},
		connectnats.WithStreamMaxBytes(limitsBudget)); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(); err != nil {
		return invokeResult{}, err
	}
	exactCtx, cancel := limitsTimeout(2 * time.Second)
	defer cancel()
	if err := limitsCallUnary(exactCtx, s.client, method.Spec, make([]byte, limitsAtBudgetValue)); err != nil {
		return invokeResult{}, fmt.Errorf("request at streamMax (%d): %w", limitsBudget, err)
	}
	before := s.invoked.Load()
	out := invokeUnary(ctx, s.client, plan, method)
	if s.invoked.Load() != before {
		return invokeResult{}, fmt.Errorf("handler ran for an oversized stream request")
	}
	if connect.CodeOf(out.err) != connect.CodeResourceExhausted {
		return invokeResult{}, fmt.Errorf("request above streamMax = %v, want resource_exhausted", out.err)
	}
	return out, nil
}

func (r *Runner) limitsClientReadOrStreamMax(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan, streamMax bool) (invokeResult, error) {
	atLimit, err := limitsProtoPayloadOfSize(limitsBudget)
	if err != nil {
		return invokeResult{}, err
	}
	overLimit, err := limitsProtoPayloadOfSize(limitsBudget + 1)
	if err != nil {
		return invokeResult{}, err
	}
	var mode atomic.Int32
	rawConn, err := limitsRawResponder(r, limitsSubject(method.Spec.Procedure), func(conn *nats.Conn, msg *nats.Msg) {
		data := atLimit
		if mode.Load() != 0 {
			data = overLimit
		}
		_ = conn.PublishMsg(&nats.Msg{Subject: msg.Reply, Data: data})
	})
	if err != nil {
		return invokeResult{}, err
	}
	defer rawConn.Close()
	opts := []connectnats.Option{connectnats.WithReadMaxBytes(1024), connectnats.WithStreamMaxBytes(limitsBudget)}
	if !streamMax {
		opts = []connectnats.Option{connectnats.WithReadMaxBytes(limitsBudget)}
	}
	if err := s.connect(opts...); err != nil {
		return invokeResult{}, err
	}
	mode.Store(0)
	exactCtx, cancel := limitsTimeout(2 * time.Second)
	defer cancel()
	if out := invokeUnary(exactCtx, s.client, plan, method); out.err != nil {
		return invokeResult{}, fmt.Errorf("response at client budget (%d): %w", limitsBudget, out.err)
	}
	mode.Store(1)
	out := invokeUnary(ctx, s.client, plan, method)
	if connect.CodeOf(out.err) != connect.CodeResourceExhausted {
		return invokeResult{}, fmt.Errorf("response above client budget = %v, want resource_exhausted", out.err)
	}
	return out, nil
}

func (r *Runner) limitsClientSendMax(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: handlerFor(*method)}}); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(connectnats.WithSendMaxBytes(limitsBudget)); err != nil {
		return invokeResult{}, err
	}
	exactCtx, cancel := limitsTimeout(2 * time.Second)
	defer cancel()
	if err := limitsCallUnary(exactCtx, s.client, method.Spec, make([]byte, limitsAtBudgetValue)); err != nil {
		return invokeResult{}, fmt.Errorf("request at sendMax (%d): %w", limitsBudget, err)
	}
	before := s.invoked.Load()
	out := invokeUnary(ctx, s.client, plan, method)
	if s.invoked.Load() != before {
		return invokeResult{}, fmt.Errorf("handler ran for a locally rejected oversized send")
	}
	if connect.CodeOf(out.err) != connect.CodeResourceExhausted {
		return invokeResult{}, fmt.Errorf("request above sendMax = %v, want resource_exhausted", out.err)
	}
	return out, nil
}

func (r *Runner) limitsServerSendMax(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	var replyLen atomic.Int32
	var sendErrMu sync.Mutex
	var sendErr error
	handler := func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
		prepareMeta(ctx)
		var req wrapperspb.BytesValue
		if err := stream.Receive(&req); err != nil {
			return err
		}
		err := stream.Send(&wrapperspb.BytesValue{Value: make([]byte, int(replyLen.Load()))})
		if err != nil {
			sendErrMu.Lock()
			sendErr = err
			sendErrMu.Unlock()
		}
		return err
	}
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: handler}},
		connectnats.WithSendMaxBytes(limitsBudget)); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(); err != nil {
		return invokeResult{}, err
	}
	replyLen.Store(limitsAtBudgetValue)
	exactCtx, cancel := limitsTimeout(2 * time.Second)
	defer cancel()
	if err := limitsCallUnary(exactCtx, s.client, method.Spec, []byte("x")); err != nil {
		return invokeResult{}, fmt.Errorf("server response at sendMax (%d): %w", limitsBudget, err)
	}
	replyLen.Store(limitsOverBudgetValue)
	out := invokeUnary(ctx, s.client, plan, method)
	if connect.CodeOf(out.err) != connect.CodeResourceExhausted {
		return invokeResult{}, fmt.Errorf("server response above sendMax = %v, want resource_exhausted", out.err)
	}
	sendErrMu.Lock()
	handlerSendErr := sendErr
	sendErrMu.Unlock()
	if connect.CodeOf(handlerSendErr) != connect.CodeResourceExhausted {
		return invokeResult{}, fmt.Errorf("handler Send error = %v, want resource_exhausted", handlerSendErr)
	}
	return out, nil
}

func limitsHeaderBytes(headers map[string][]string) int {
	total := 0
	for key, values := range headers {
		total += len(key)
		for _, value := range values {
			total += len(value)
		}
	}
	return total
}

func (r *Runner) limitsHeaderMaxRequest(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	baseHeaders := map[string][]string{
		"Connect-Protocol-Version": {"1"},
		"Connect-Procedure":        {method.Spec.Procedure},
		"Connect-Codec":            {"proto"},
	}
	baseSize := limitsHeaderBytes(baseHeaders)
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: handlerFor(*method)}},
		connectnats.WithHeaderMaxBytes(baseSize)); err != nil {
		return invokeResult{}, err
	}
	rawConn, err := r.dedicatedNatsConn("chaos-limits-raw")
	if err != nil {
		return invokeResult{}, err
	}
	defer rawConn.Close()
	subject := limitsSubject(method.Spec.Procedure)
	replySubject := limitsReplySubject(method.Spec.Procedure)
	payload := limitsProtoValue(4)
	exactReply, err := limitsRawRequest(rawConn, subject, replySubject, baseHeaders, payload)
	if err != nil {
		return invokeResult{}, fmt.Errorf("raw request at headerMax: %w", err)
	}
	if err := limitsRawReplyError(exactReply); err != nil {
		return invokeResult{}, fmt.Errorf("request at headerMax (%d): %w", baseSize, err)
	}
	if s.invoked.Load() != 1 {
		return invokeResult{}, fmt.Errorf("handler invocations at headerMax = %d, want 1", s.invoked.Load())
	}
	overHeaders := make(map[string][]string, len(baseHeaders)+1)
	for key, values := range baseHeaders {
		overHeaders[key] = values
	}
	overHeaders["X-Pad"] = []string{"a"}
	overReply, err := limitsRawRequest(rawConn, subject, replySubject, overHeaders, payload)
	if err != nil {
		return invokeResult{}, fmt.Errorf("raw request above headerMax: %w", err)
	}
	overErr := limitsRawReplyError(overReply)
	if connect.CodeOf(overErr) != connect.CodeResourceExhausted {
		return invokeResult{}, fmt.Errorf("request above headerMax (%d): %v, want resource_exhausted", baseSize+6, overErr)
	}
	if s.invoked.Load() != 1 {
		return invokeResult{}, fmt.Errorf("handler ran for a rejected oversized header")
	}
	return invokeResult{err: overErr}, nil
}

func (r *Runner) limitsHeaderMaxResponse(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	payload := limitsProtoValue(1)
	var mode atomic.Int32
	rawConn, err := limitsRawResponder(r, limitsSubject(method.Spec.Procedure), func(conn *nats.Conn, msg *nats.Msg) {
		size := 48 - 5
		if mode.Load() != 0 {
			size = 48 - 4
		}
		header := nats.Header{"X-Pad": {strings.Repeat("a", size)}}
		_ = conn.PublishMsg(&nats.Msg{Subject: msg.Reply, Header: header, Data: payload})
	})
	if err != nil {
		return invokeResult{}, err
	}
	defer rawConn.Close()
	if err := s.connect(connectnats.WithHeaderMaxBytes(48)); err != nil {
		return invokeResult{}, err
	}
	mode.Store(0)
	exactCtx, cancel := limitsTimeout(2 * time.Second)
	defer cancel()
	if out := invokeUnary(exactCtx, s.client, plan, method); out.err != nil {
		return invokeResult{}, fmt.Errorf("response at headerMax: %w", out.err)
	}
	mode.Store(1)
	out := invokeUnary(ctx, s.client, plan, method)
	if connect.CodeOf(out.err) != connect.CodeResourceExhausted {
		return invokeResult{}, fmt.Errorf("response above headerMax = %v, want resource_exhausted", out.err)
	}
	return out, nil
}

func (r *Runner) limitsCompressThreshold(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	payload := bytes.Repeat([]byte("z"), limitsLargePayload)
	raw, err := proto.Marshal(&wrapperspb.BytesValue{Value: payload})
	if err != nil {
		return invokeResult{}, err
	}
	compressed, err := limitsGzip(raw)
	if err != nil {
		return invokeResult{}, err
	}
	atThreshold := variant.name == "compress-at-threshold"
	threshold := len(raw)
	if !atThreshold {
		threshold = len(raw) + 1
	}
	handler := func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
		prepareMeta(ctx)
		var req wrapperspb.BytesValue
		if err := stream.Receive(&req); err != nil {
			return err
		}
		if info, ok := connect.CallInfoForServerContext(ctx); !ok || info == nil || info.RequestEncoding != "gzip" {
			return connect.NewError(connect.CodeInternal, "compress-at-threshold request was not gzip")
		}
		return stream.Send(&wrapperspb.BytesValue{Value: req.Value})
	}
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: handler}}); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(
		connectnats.WithSendMaxBytes(len(compressed)+8),
		connectnats.WithCompressMinBytes(threshold),
		connectnats.WithCompressors(connectgzip.New()),
		connectnats.WithSendCompression("gzip"),
	); err != nil {
		return invokeResult{}, err
	}
	var res wrapperspb.BytesValue
	callErr := s.client.CallUnary(ctx, method.Spec, &wrapperspb.BytesValue{Value: payload}, &res)
	if !atThreshold {
		if s.invoked.Load() != 0 {
			return invokeResult{}, fmt.Errorf("handler ran for an oversized uncompressed send")
		}
		if connect.CodeOf(callErr) != connect.CodeResourceExhausted {
			return invokeResult{}, fmt.Errorf("plain send above sendMax = %v, want resource_exhausted", callErr)
		}
		return invokeResult{err: callErr}, nil
	}
	if callErr != nil {
		return invokeResult{}, fmt.Errorf("compressed send at threshold: %w", callErr)
	}
	info, _ := connect.CallInfoForClientContext(ctx)
	if info == nil || info.SendStats.CompressedSize <= 0 {
		return invokeResult{}, fmt.Errorf("client request was not compressed: %+v", info)
	}
	return invokeResult{
		sent:            1,
		received:        1,
		expectedDigest:  digestBytes(payload),
		receivedDigest:  digestBytes(res.Value),
		payloadBytes:    len(payload),
		maxMessageBytes: len(payload),
	}, nil
}
