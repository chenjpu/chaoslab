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
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/chenjpu/chaoslab/internal/model"
)

const (
	headerCall    = "X-Chaos-Call"
	headerNonce   = "X-Chaos-Nonce"
	headerEcho    = "X-Chaos-Echo"
	headerTrailer = "X-Chaos-Trailer"
)

// registerService installs every generated method on server. wrap, when
// non-nil, decorates every handler; the real runner uses it for handler
// start/exit tracking.
func registerService(server *connect.Server, svc *ServiceDef, wrap func(connect.ServerFunc) connect.ServerFunc) {
	for i := range svc.Methods {
		method := &svc.Methods[i]
		handler := handlerFor(*method)
		if wrap != nil {
			handler = wrap(handler)
		}
		server.Register(connect.Method{
			Spec:    method.Spec,
			Handler: handler,
		})
	}
}

func prepareMeta(ctx context.Context) {
	info, ok := connect.CallInfoForServerContext(ctx)
	if !ok || info == nil {
		return
	}
	nonce := info.RequestHeader().Get(headerNonce)
	callID := info.RequestHeader().Get(headerCall)
	info.ResponseHeader().Set(headerEcho, nonce)
	info.ResponseTrailer().Set(headerTrailer, "tr:"+callID)
}

func handlerFor(method MethodDef) connect.ServerFunc {
	switch method.Behavior {
	case model.BehaviorFail:
		return func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			prepareMeta(ctx)
			var req wrapperspb.BytesValue
			if err := stream.Receive(&req); err != nil && !errors.Is(err, io.EOF) {
				return err
			}
			info, _ := connect.CallInfoForServerContext(ctx)
			callID := ""
			if info != nil {
				callID = info.RequestHeader().Get(headerCall)
			}
			detail, err := connectproto.NewErrorDetail(&wrapperspb.StringValue{Value: "chaos-detail:" + callID})
			if err != nil {
				return err
			}
			return connect.NewError(connect.CodeInvalidArgument, "chaos invalid argument").WithDetail(detail)
		}
	case model.BehaviorPanic:
		return func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			prepareMeta(ctx)
			var req wrapperspb.BytesValue
			_ = stream.Receive(&req)
			panic("chaos handler panic")
		}
	case model.BehaviorSlow:
		return func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			prepareMeta(ctx)
			var req wrapperspb.BytesValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			timer := time.NewTimer(120 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				return ctx.Err()
			}
			return stream.Send(&wrapperspb.BytesValue{Value: append([]byte(nil), req.Value...)})
		}
	case model.BehaviorIgnoreCtx:
		return func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			prepareMeta(ctx)
			var req wrapperspb.BytesValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			// Deliberately ignore ctx: this is the application-level
			// misbehavior the framework must not let block other calls.
			time.Sleep(180 * time.Millisecond)
			return stream.Send(&wrapperspb.BytesValue{Value: append([]byte(nil), req.Value...)})
		}
	}

	switch method.Shape {
	case model.ShapeUnary:
		return func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			prepareMeta(ctx)
			var req wrapperspb.BytesValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.BytesValue{Value: append([]byte(nil), req.Value...)})
		}
	case model.ShapeClient:
		return func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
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
	case model.ShapeServer:
		return func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			prepareMeta(ctx)
			var req wrapperspb.UInt64Value
			if err := stream.Receive(&req); err != nil {
				return err
			}
			if req.Value > 10000 {
				return connect.NewError(connect.CodeInvalidArgument, fmt.Sprintf("count %d exceeds 10000", req.Value))
			}
			// Send headers as their own frame before any message, so frame-level
			// late-frame scenarios can delay response metadata independently.
			if err := stream.SendHeaders(); err != nil {
				return err
			}
			for i := uint64(1); i <= req.Value; i++ {
				if err := stream.Send(&wrapperspb.UInt64Value{Value: i}); err != nil {
					return err
				}
			}
			return nil
		}
	default: // model.ShapeBidi
		return func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			prepareMeta(ctx)
			for {
				var req wrapperspb.BytesValue
				err := stream.Receive(&req)
				if errors.Is(err, io.EOF) {
					return nil
				}
				if err != nil {
					return err
				}
				if err := stream.Send(&wrapperspb.BytesValue{Value: append([]byte(nil), req.Value...)}); err != nil {
					return err
				}
			}
		}
	}
}
