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

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectgzip"
	"connectrpc.com/connect/v2/connectproto"
	"github.com/chenjpu/connectnats"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func (r *Runner) limitsCodecJSON(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	jsonCodec := connectproto.NewJSONCodec()
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: handlerFor(*method)}},
		connectnats.WithCodecs(connectproto.NewBinaryCodec(), jsonCodec)); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(
		connectnats.WithCodecs(jsonCodec),
		connectnats.WithSendCodec("json"),
	); err != nil {
		return invokeResult{}, err
	}
	out := invokeUnary(ctx, s.client, plan, method)
	if out.err != nil {
		return invokeResult{}, fmt.Errorf("json codec call: %w", out.err)
	}
	return out, nil
}

func (r *Runner) limitsCompressionGzip(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	handler := func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
		prepareMeta(ctx)
		var req wrapperspb.BytesValue
		if err := stream.Receive(&req); err != nil {
			return err
		}
		if info, ok := connect.CallInfoForServerContext(ctx); !ok || info == nil || info.RequestEncoding != "gzip" {
			return connect.NewError(connect.CodeInternal, "server did not observe gzip request encoding")
		}
		return stream.Send(&wrapperspb.BytesValue{Value: req.Value})
	}
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: handler}},
		connectnats.WithCompressMinBytes(0)); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(
		connectnats.WithCompressors(connectgzip.New()),
		connectnats.WithSendCompression("gzip"),
		connectnats.WithCompressMinBytes(0),
	); err != nil {
		return invokeResult{}, err
	}
	out := invokeUnary(ctx, s.client, plan, method)
	if out.err != nil {
		return invokeResult{}, fmt.Errorf("gzip call: %w", out.err)
	}
	info, _ := connect.CallInfoForClientContext(ctx)
	if info == nil || info.ResponseEncoding != "gzip" ||
		info.SendStats.CompressedSize <= 0 || info.ReceiveStats.CompressedSize <= 0 {
		return invokeResult{}, fmt.Errorf("gzip negotiation stats = %+v response_encoding=%q", info, info.ResponseEncoding)
	}
	return out, nil
}

func (r *Runner) limitsUnknownRequestEncoding(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: handlerFor(*method)}}); err != nil {
		return invokeResult{}, err
	}
	rawConn, err := r.dedicatedNatsConn("chaos-limits-raw")
	if err != nil {
		return invokeResult{}, err
	}
	defer rawConn.Close()
	headers := map[string][]string{
		"Connect-Protocol-Version": {"1"},
		"Connect-Procedure":        {method.Spec.Procedure},
		"Connect-Codec":            {"proto"},
		"Connect-Content-Encoding": {"zstd"},
	}
	reply, err := limitsRawRequest(rawConn, limitsSubject(method.Spec.Procedure), limitsReplySubject(method.Spec.Procedure), headers, limitsProtoValue(4))
	if err != nil {
		return invokeResult{}, fmt.Errorf("raw unknown-encoding request: %w", err)
	}
	replyErr := limitsRawReplyError(reply)
	if connect.CodeOf(replyErr) != connect.CodeUnimplemented || !strings.Contains(replyErr.Error(), "unknown compression") {
		return invokeResult{}, fmt.Errorf("unknown request encoding reply = %v, want unimplemented unknown compression", replyErr)
	}
	if s.invoked.Load() != 0 {
		return invokeResult{}, fmt.Errorf("handler ran for an unsupported request encoding")
	}
	return invokeResult{err: replyErr}, nil
}

func (r *Runner) limitsBadGzipRequest(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: handlerFor(*method)}},
		connectnats.WithCompressors(connectgzip.New())); err != nil {
		return invokeResult{}, err
	}
	rawConn, err := r.dedicatedNatsConn("chaos-limits-raw")
	if err != nil {
		return invokeResult{}, err
	}
	defer rawConn.Close()
	headers := map[string][]string{
		"Connect-Protocol-Version": {"1"},
		"Connect-Procedure":        {method.Spec.Procedure},
		"Connect-Codec":            {"proto"},
		"Connect-Content-Encoding": {"gzip"},
		"Connect-Compressed":       {"1"},
	}
	reply, err := limitsRawRequest(rawConn, limitsSubject(method.Spec.Procedure), limitsReplySubject(method.Spec.Procedure), headers, []byte("not-gzip"))
	if err != nil {
		return invokeResult{}, fmt.Errorf("raw bad-gzip request: %w", err)
	}
	replyErr := limitsRawReplyError(reply)
	if connect.CodeOf(replyErr) != connect.CodeInternal || !strings.Contains(replyErr.Error(), "decompress") {
		return invokeResult{}, fmt.Errorf("bad gzip request reply = %v, want internal decompress", replyErr)
	}
	return invokeResult{err: replyErr}, nil
}

func (r *Runner) limitsMetadataPassthrough(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	handler := func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
		info, ok := connect.CallInfoForServerContext(ctx)
		if !ok || info == nil {
			return connect.NewError(connect.CodeInternal, "missing server CallInfo")
		}
		request := info.RequestHeader()
		multi := request.Values("X-Multi")
		if len(multi) != 2 || multi[0] != "a" || multi[1] != "b" {
			return connect.NewError(connect.CodeInternal, fmt.Sprintf("request X-Multi = %v, want [a b]", multi))
		}
		if got := request.Get("X-Blob-Bin"); got != "%%%not-base64%%%" {
			return connect.NewError(connect.CodeInternal, fmt.Sprintf("request X-Blob-Bin = %q, want raw invalid base64", got))
		}
		if got := request.Get("X-Mixed"); got != "v" {
			return connect.NewError(connect.CodeInternal, fmt.Sprintf("request X-Mixed = %q, want v", got))
		}
		prepareMeta(ctx)
		info.ResponseHeader().Add("X-Multi", "r1")
		info.ResponseHeader().Add("X-Multi", "r2")
		info.ResponseHeader().Set("X-Blob-Bin", "!!!not-base64!!!")
		info.ResponseHeader().Set("X-Canon", "v")
		var req wrapperspb.BytesValue
		if err := stream.Receive(&req); err != nil {
			return err
		}
		return stream.Send(&wrapperspb.BytesValue{Value: req.Value})
	}
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: handler}}); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(); err != nil {
		return invokeResult{}, err
	}
	info, ok := connect.CallInfoForClientContext(ctx)
	if !ok || info == nil {
		return invokeResult{}, fmt.Errorf("missing client CallInfo")
	}
	info.RequestHeader().Add("X-Multi", "a")
	info.RequestHeader().Add("X-Multi", "b")
	info.RequestHeader().Set("X-Blob-Bin", "%%%not-base64%%%")
	info.RequestHeader().Set("x-mixed", "v")
	out := invokeUnary(ctx, s.client, plan, method)
	if out.err != nil {
		return out, nil
	}
	response := info.ResponseHeader()
	if values := response.Values("X-Multi"); len(values) != 2 || values[0] != "r1" || values[1] != "r2" {
		return invokeResult{}, fmt.Errorf("response X-Multi = %v, want [r1 r2]", values)
	}
	if got := response.Get("X-Blob-Bin"); got != "!!!not-base64!!!" {
		return invokeResult{}, fmt.Errorf("response X-Blob-Bin = %q, want raw invalid base64", got)
	}
	if got := response.Get("X-Canon"); got != "v" {
		return invokeResult{}, fmt.Errorf("response X-Canon = %q, want v", got)
	}
	return out, nil
}

func (r *Runner) limitsDuplicateHeaderCanonicalization(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: handlerFor(*method)}}); err != nil {
		return invokeResult{}, err
	}
	rawConn, err := r.dedicatedNatsConn("chaos-limits-raw")
	if err != nil {
		return invokeResult{}, err
	}
	defer rawConn.Close()
	headers := map[string][]string{
		"Connect-Protocol-Version": {"1"},
		"Connect-Procedure":        {method.Spec.Procedure},
		"Connect-Codec":            {"proto"},
		"Connect-Req-X-Dup":        {"a"},
		"connect-req-x-dup":        {"b"},
	}
	reply, err := limitsRawRequest(rawConn, limitsSubject(method.Spec.Procedure), limitsReplySubject(method.Spec.Procedure), headers, limitsProtoValue(4))
	if err != nil {
		return invokeResult{}, fmt.Errorf("raw duplicate-header request: %w", err)
	}
	replyErr := limitsRawReplyError(reply)
	if connect.CodeOf(replyErr) != connect.CodeInternal || !strings.Contains(replyErr.Error(), "duplicate header") {
		return invokeResult{}, fmt.Errorf("duplicate-case metadata reply = %v, want internal duplicate header", replyErr)
	}
	if s.invoked.Load() != 0 {
		return invokeResult{}, fmt.Errorf("handler ran for duplicate-case metadata headers")
	}
	return invokeResult{err: replyErr}, nil
}

func (r *Runner) limitsFramedResponseHeaderBudget(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	handler := func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
		prepareMeta(ctx)
		var req wrapperspb.UInt64Value
		if err := stream.Receive(&req); err != nil {
			return err
		}
		if info, ok := connect.CallInfoForServerContext(ctx); ok && info != nil {
			info.ResponseHeader().Set("X-Pad", strings.Repeat("p", 2048))
		}
		return stream.Send(&wrapperspb.UInt64Value{Value: 1})
	}
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: handler}}); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(connectnats.WithHeaderMaxBytes(300)); err != nil {
		return invokeResult{}, err
	}
	out := invokeServerStream(ctx, s.client, plan, method)
	if connect.CodeOf(out.err) != connect.CodeResourceExhausted || !strings.Contains(out.err.Error(), "header") {
		return invokeResult{}, fmt.Errorf("oversized framed response metadata = %v, want resource_exhausted header error", out.err)
	}
	return out, nil
}

func (r *Runner) limitsFramedTrailerUnbounded(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	bigTrailer := strings.Repeat("t", 500)
	handler := func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
		prepareMeta(ctx)
		var req wrapperspb.UInt64Value
		if err := stream.Receive(&req); err != nil {
			return err
		}
		if info, ok := connect.CallInfoForServerContext(ctx); ok && info != nil {
			info.ResponseTrailer().Set("X-Big-Trailer", bigTrailer)
		}
		return nil
	}
	if err := s.mount([]limitsMethod{{spec: method.Spec, handler: handler}}); err != nil {
		return invokeResult{}, err
	}
	if err := s.connect(connectnats.WithHeaderMaxBytes(300)); err != nil {
		return invokeResult{}, err
	}
	out := invokeServerStream(ctx, s.client, plan, method)
	if out.err != nil {
		return invokeResult{}, fmt.Errorf("framed trailer under header budget: %w", out.err)
	}
	info, ok := connect.CallInfoForClientContext(ctx)
	if !ok || info == nil {
		return invokeResult{}, fmt.Errorf("missing client CallInfo")
	}
	if got := info.ResponseTrailer().Get("X-Big-Trailer"); got != bigTrailer {
		return invokeResult{}, fmt.Errorf("trailer length = %d, want %d", len(got), len(bigTrailer))
	}
	return out, nil
}

func (r *Runner) limitsFramedResponseMetadataBudget(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	requestInbox := limitsRequestInbox(method.Spec.Procedure)
	blob := strings.Repeat("v", 100)
	rawConn, err := limitsRawResponder(r, limitsSubject(method.Spec.Procedure), func(conn *nats.Conn, msg *nats.Msg) {
		limitsPublishRawFrame(conn, msg.Reply, limitsReadyHeaders(requestInbox, nil), nil)
		for range 3 {
			limitsPublishRawFrame(conn, msg.Reply, map[string][]string{
				"Connect-Frame":    {"headers"},
				"Connect-Res-Blob": {blob},
			}, nil)
		}
	})
	if err != nil {
		return invokeResult{}, err
	}
	defer rawConn.Close()
	if err := s.connect(connectnats.WithHeaderMaxBytes(300)); err != nil {
		return invokeResult{}, err
	}
	stream, err := s.client.CallClientStream(ctx, method.Spec)
	if err != nil {
		return invokeResult{}, fmt.Errorf("CallClientStream: %w", err)
	}
	defer safeClose(stream)
	if err := stream.SendHeaders(); err != nil {
		return invokeResult{}, fmt.Errorf("SendHeaders: %w", err)
	}
	var msg wrapperspb.BytesValue
	recvErr := stream.Receive(&msg)
	if connect.CodeOf(recvErr) != connect.CodeResourceExhausted || !strings.Contains(recvErr.Error(), "response metadata") {
		return invokeResult{}, fmt.Errorf("cumulative response metadata = %v, want resource_exhausted response metadata", recvErr)
	}
	return invokeResult{err: recvErr}, nil
}

func (r *Runner) limitsUnknownResponseEncoding(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	requestInbox := limitsRequestInbox(method.Spec.Procedure)
	rawConn, err := limitsRawResponder(r, limitsSubject(method.Spec.Procedure), func(conn *nats.Conn, msg *nats.Msg) {
		headers := limitsReadyHeaders(requestInbox, map[string][]string{"Connect-Content-Encoding": {"zstd"}})
		limitsPublishRawFrame(conn, msg.Reply, headers, nil)
	})
	if err != nil {
		return invokeResult{}, err
	}
	defer rawConn.Close()
	if err := s.connect(); err != nil {
		return invokeResult{}, err
	}
	stream, err := s.client.CallClientStream(ctx, method.Spec)
	if err != nil {
		return invokeResult{}, fmt.Errorf("CallClientStream: %w", err)
	}
	defer safeClose(stream)
	if err := stream.SendHeaders(); err != nil {
		return invokeResult{}, fmt.Errorf("SendHeaders: %w", err)
	}
	var msg wrapperspb.BytesValue
	recvErr := stream.Receive(&msg)
	if connect.CodeOf(recvErr) != connect.CodeUnimplemented || !strings.Contains(recvErr.Error(), "unknown response encoding") {
		return invokeResult{}, fmt.Errorf("unknown response encoding = %v, want unimplemented unknown response encoding", recvErr)
	}
	return invokeResult{err: recvErr}, nil
}

func (r *Runner) limitsCompressedIdentityFrame(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	requestInbox := limitsRequestInbox(method.Spec.Procedure)
	rawConn, err := limitsRawResponder(r, limitsSubject(method.Spec.Procedure), func(conn *nats.Conn, msg *nats.Msg) {
		limitsPublishRawFrame(conn, msg.Reply, limitsReadyHeaders(requestInbox, nil), nil)
		limitsPublishRawFrame(conn, msg.Reply, map[string][]string{
			"Connect-Frame":      {"msg"},
			"Connect-Seq":        {"1"},
			"Connect-Compressed": {"1"},
		}, limitsProtoValue(4))
	})
	if err != nil {
		return invokeResult{}, err
	}
	defer rawConn.Close()
	if err := s.connect(); err != nil {
		return invokeResult{}, err
	}
	stream, err := s.client.CallClientStream(ctx, method.Spec)
	if err != nil {
		return invokeResult{}, fmt.Errorf("CallClientStream: %w", err)
	}
	defer safeClose(stream)
	if err := stream.SendHeaders(); err != nil {
		return invokeResult{}, fmt.Errorf("SendHeaders: %w", err)
	}
	var msg wrapperspb.BytesValue
	recvErr := stream.Receive(&msg)
	if connect.CodeOf(recvErr) != connect.CodeInternal || !strings.Contains(recvErr.Error(), "Connect-Compressed") {
		return invokeResult{}, fmt.Errorf("compressed identity frame = %v, want internal Connect-Compressed", recvErr)
	}
	return invokeResult{err: recvErr}, nil
}
