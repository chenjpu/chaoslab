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

// This file holds the exploratory probes for the resource-limits matrix. Each
// test is gated by CHAOSLAB_REPRO=1 like the regression reproductions.

package optionmatrix

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectgzip"
	"connectrpc.com/connect/v2/connectproto"
	"github.com/chenjpu/connectnats"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

var (
	probeUnarySpec = connect.Spec{Procedure: "/probe.Unary/Ping", StreamType: connect.StreamTypeUnary}
	probeRawSpec   = connect.Spec{Procedure: "/probe.Raw/Ping", StreamType: connect.StreamTypeUnary}
	probeFrameSpec = connect.Spec{Procedure: "/probe.Frame/List", StreamType: connect.StreamTypeServer}
)

const (
	probeUnarySubject = "connect.rpc.probe.Unary.Ping"
	probeRawSubject   = "connect.rpc.probe.Raw.Ping"
)

func callUnaryWithTimeout(t *testing.T, client *connect.Client, spec connect.Spec, value string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var res wrapperspb.StringValue
	return client.CallUnary(ctx, spec, &wrapperspb.StringValue{Value: value}, &res)
}

func callUnaryContext(ctx context.Context, t *testing.T, client *connect.Client, spec connect.Spec, value string) error {
	t.Helper()
	var res wrapperspb.StringValue
	return client.CallUnary(ctx, spec, &wrapperspb.StringValue{Value: value}, &res)
}

func callServerStreamWithTimeout(t *testing.T, client *connect.Client, spec connect.Spec, value string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	stream, err := client.CallServerStream(ctx, spec, &wrapperspb.StringValue{Value: value})
	if err != nil {
		return err
	}
	defer stream.Close()
	for {
		var res wrapperspb.StringValue
		err := stream.Receive(&res)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// protoPayloadOfSize returns a valid wrapperspb.StringValue encoding of size
// bytes. Sizes below 2 are not representable by proto3 message marshaling.
func protoPayloadOfSize(t *testing.T, size int) []byte {
	t.Helper()
	for l := 0; l <= size; l++ {
		encoded, err := proto.Marshal(&wrapperspb.StringValue{Value: strings.Repeat("a", l)})
		if err == nil && len(encoded) == size {
			return encoded
		}
	}
	t.Fatalf("no StringValue marshals to %d bytes", size)
	return nil
}

func gzipBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	writer := gzip.NewWriter(&out)
	if _, err := writer.Write(data); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return out.Bytes()
}

// rawUnaryResponder subscribes to subject and invokes reply for every request.
func rawUnaryResponder(t *testing.T, conn *nats.Conn, subject string, reply func(*nats.Msg)) {
	t.Helper()
	sub, err := conn.Subscribe(subject, func(msg *nats.Msg) { reply(msg) })
	if err != nil {
		t.Fatalf("raw responder subscribe: %v", err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	if err := conn.Flush(); err != nil {
		t.Fatalf("raw responder flush: %v", err)
	}
}

// rawUnaryRequest publishes one hand-built single-message request and waits for
// the status response on its reply inbox.
func rawUnaryRequest(t *testing.T, conn *nats.Conn, subject, replySubject string, header map[string][]string, data []byte) *nats.Msg {
	t.Helper()
	sub, err := conn.SubscribeSync(replySubject)
	if err != nil {
		t.Fatalf("raw reply subscribe: %v", err)
	}
	defer func() { _ = sub.Unsubscribe() }()
	if err := conn.Flush(); err != nil {
		t.Fatalf("raw reply flush: %v", err)
	}
	if err := conn.PublishMsg(&nats.Msg{
		Subject: subject,
		Reply:   replySubject,
		Header:  nats.Header(header),
		Data:    data,
	}); err != nil {
		t.Fatalf("raw request publish: %v", err)
	}
	if err := conn.Flush(); err != nil {
		t.Fatalf("raw request flush: %v", err)
	}
	msg, err := sub.NextMsg(2 * time.Second)
	if err != nil {
		t.Fatalf("raw request response: %v", err)
	}
	return msg
}

func headerMapBytes(headers map[string][]string) int {
	total := 0
	for key, values := range headers {
		total += len(key)
		for _, value := range values {
			total += len(value)
		}
	}
	return total
}

// TestProbeUnaryErrorBodyBudgets records how the unary error branch treats an
// end-stream body that is larger than WithReadMaxBytes/WithStreamMaxBytes and
// whether compression headers are consulted there.
func TestProbeUnaryErrorBodyBudgets(t *testing.T) {
	requireRepro(t)
	url := startNATS(t)
	clientConn := connectNATS(t, url)

	transport, err := connectnats.NewTransport(clientConn,
		connectnats.WithReadMaxBytes(32),
		connectnats.WithStreamMaxBytes(32),
		connectnats.WithHeaderMaxBytes(512),
		connectnats.WithCompressors(connectgzip.New()),
	)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	client := connect.NewClient(transport)

	big := strings.Repeat("x", 400)
	body, err := json.Marshal(map[string]any{
		"error": map[string]any{"code": "invalid_argument", "message": big},
	})
	if err != nil {
		t.Fatalf("marshal error body: %v", err)
	}
	gzBody := gzipBytes(t, body)

	var mode atomic.Int32
	rawUnaryResponder(t, clientConn, probeUnarySubject, func(msg *nats.Msg) {
		if mode.Load() == 0 {
			_ = clientConn.PublishMsg(&nats.Msg{
				Subject: msg.Reply,
				Header:  nats.Header{"Connect-Error-Code": {"internal"}},
				Data:    body,
			})
			return
		}
		_ = clientConn.PublishMsg(&nats.Msg{
			Subject: msg.Reply,
			Header: nats.Header{
				"Connect-Error-Code":       {"internal"},
				"Connect-Content-Encoding": {"gzip"},
				"Connect-Compressed":       {"1"},
			},
			Data: gzBody,
		})
	})

	var res wrapperspb.StringValue
	mode.Store(0)
	callErr := client.CallUnary(mustTimeout(t), probeUnarySpec, &wrapperspb.StringValue{Value: "x"}, &res)
	if connect.CodeOf(callErr) != connect.CodeInvalidArgument {
		t.Errorf("oversized error body: got %v, want invalid_argument from body", callErr)
	}
	var connectErr *connect.Error
	if callErr != nil && errors.As(callErr, &connectErr) && len(connectErr.Message()) != len(big) {
		t.Errorf("oversized error body message length = %d, want %d", len(connectErr.Message()), len(big))
	}
	t.Logf("oversized error body (%d bytes with 32-byte budgets): %v", len(body), callErr)

	mode.Store(1)
	callErr = client.CallUnary(mustTimeout(t), probeUnarySpec, &wrapperspb.StringValue{Value: "x"}, &res)
	t.Logf("gzip-marked error body: %v", callErr)
	if callErr == nil {
		t.Errorf("gzip-marked error body: got nil, want an error")
	}
}

// TestProbeUnaryDeadlineRequiredMatrix checks the documented scope of
// WithUnaryDeadlineRequired: unary calls need a deadline, framed calls do not,
// and a rejected call leaves no concurrency slot behind.
func TestProbeUnaryDeadlineRequiredMatrix(t *testing.T) {
	requireRepro(t)
	url := startNATS(t)
	serviceConn := connectNATS(t, url)
	clientConn := connectNATS(t, url)

	rpc := connect.NewServer()
	rpc.Register(connect.Method{
		Spec: probeUnarySpec,
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "pong"})
		},
	})
	rpc.Register(connect.Method{
		Spec: probeFrameSpec,
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "listed"})
		},
	})
	service, err := connectnats.Mount(serviceConn, rpc)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { shutdownService(t, service) })
	transport, err := connectnats.NewTransport(clientConn,
		connectnats.WithUnaryDeadlineRequired(),
		connectnats.WithMaxConcurrentCalls(1),
	)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	client := connect.NewClient(transport)

	// No deadline: rejected at the client entry, without publishing.
	result := make(chan error, 1)
	go func() {
		result <- callUnaryContext(context.Background(), t, client, probeUnarySpec, "x")
	}()
	select {
	case err := <-result:
		if connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("unary without deadline: got %v, want invalid_argument", err)
		}
	case <-time.After(time.Second):
		t.Fatal("unary without deadline did not return")
	}

	// The rejected call must not hold the only concurrency slot.
	if err := callUnaryWithTimeout(t, client, probeUnarySpec, "x"); err != nil {
		t.Errorf("unary with deadline after rejected call: %v", err)
	}
	// Framed calls are unaffected by the option even with no deadline.
	if err := callServerStreamWithTimeout(t, client, probeFrameSpec, "x"); err != nil {
		t.Errorf("framed call without deadline: %v", err)
	}
}

// TestProbeMaxConcurrentCallsMatrix checks that unary and framed calls share
// one server slot, that a released slot is reusable, and that the client-side
// slot is released as soon as an opening call is canceled.
func TestProbeMaxConcurrentCallsMatrix(t *testing.T) {
	requireRepro(t)

	t.Run("server shared slot", func(t *testing.T) {
		url := startNATS(t)
		serviceConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)

		release := make(chan struct{})
		entered := make(chan struct{}, 16)
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeUnarySpec,
			Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
				entered <- struct{}{}
				<-release
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
				return stream.Send(&wrapperspb.StringValue{Value: "pong"})
			},
		})
		rpc.Register(connect.Method{
			Spec: probeFrameSpec,
			Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
				return stream.Send(&wrapperspb.StringValue{Value: "listed"})
			},
		})
		service, err := connectnats.Mount(serviceConn, rpc, connectnats.WithMaxConcurrentCalls(1))
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		transport, err := connectnats.NewTransport(clientConn)
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		first := make(chan error, 1)
		go func() { first <- callUnaryWithTimeout(t, client, probeUnarySpec, "a") }()
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("first unary handler did not start")
		}
		if err := callUnaryWithTimeout(t, client, probeUnarySpec, "b"); connect.CodeOf(err) != connect.CodeResourceExhausted {
			t.Errorf("second unary while slot held: got %v, want resource_exhausted", err)
		}
		if err := callServerStreamWithTimeout(t, client, probeFrameSpec, "c"); connect.CodeOf(err) != connect.CodeResourceExhausted {
			t.Errorf("framed call while unary holds slot: got %v, want resource_exhausted", err)
		}
		close(release)
		if err := <-first; err != nil {
			t.Errorf("first unary: %v", err)
		}
		if err := callUnaryWithTimeout(t, client, probeUnarySpec, "d"); err != nil {
			t.Errorf("unary after slot released: %v", err)
		}
		if err := callServerStreamWithTimeout(t, client, probeFrameSpec, "e"); err != nil {
			t.Errorf("framed call after slot released: %v", err)
		}
	})

	t.Run("client slot and opening cancel release", func(t *testing.T) {
		url := startNATS(t)
		serviceConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)

		handlerRelease := make(chan struct{})
		t.Cleanup(func() { close(handlerRelease) })
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeUnarySpec,
			Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
				return stream.Send(&wrapperspb.StringValue{Value: "pong"})
			},
		})
		rpc.Register(connect.Method{
			Spec: probeFrameSpec,
			Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
				if err := stream.Send(&wrapperspb.StringValue{Value: "listed"}); err != nil {
					return err
				}
				select {
				case <-handlerRelease:
				case <-ctx.Done():
				}
				return nil
			},
		})
		service, err := connectnats.Mount(serviceConn, rpc)
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		transport, err := connectnats.NewTransport(clientConn,
			connectnats.WithMaxConcurrentCalls(1),
			connectnats.WithKeepalive(100*time.Millisecond, 200*time.Millisecond),
		)
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		bg := context.Background()
		stream, err := client.CallServerStream(bg, probeFrameSpec, &wrapperspb.StringValue{Value: "hold"})
		if err != nil {
			t.Fatalf("CallServerStream: %v", err)
		}
		var firstRes wrapperspb.StringValue
		if err := stream.Receive(&firstRes); err != nil {
			t.Fatalf("first frame Receive: %v", err)
		}
		if err := callUnaryWithTimeout(t, client, probeUnarySpec, "while-held"); connect.CodeOf(err) != connect.CodeResourceExhausted {
			t.Errorf("unary while client slot held: got %v, want resource_exhausted", err)
		}
		_ = stream.Close()
		if err := callUnaryWithTimeout(t, client, probeUnarySpec, "after-close"); err != nil {
			t.Errorf("unary after closing held stream: %v", err)
		}

		// A call canceled while still opening must release its slot at once,
		// even though the response route is kept for the opening grace period.
		sawOpen := make(chan struct{}, 1)
		rawUnaryResponder(t, clientConn, "connect.rpc.slow.Never", func(*nats.Msg) {
			select {
			case sawOpen <- struct{}{}:
			default:
			}
		})
		slowSpec := connect.Spec{Procedure: "/slow/Never", StreamType: connect.StreamTypeServer}
		openCtx, openCancel := context.WithCancel(context.Background())
		opening, err := client.CallServerStream(openCtx, slowSpec, &wrapperspb.StringValue{Value: "open"})
		if err != nil {
			openCancel()
			t.Fatalf("CallServerStream (slow): %v", err)
		}
		select {
		case <-sawOpen:
		case <-time.After(2 * time.Second):
			openCancel()
			_ = opening.Close()
			t.Fatal("slow open was not published")
		}
		openCancel()
		var slowRes wrapperspb.StringValue
		if err := opening.Receive(&slowRes); err == nil {
			t.Errorf("opening Receive after cancel: got nil, want error")
		}
		_ = opening.Close()
		if err := callUnaryWithTimeout(t, client, probeUnarySpec, "after-opening-cancel"); err != nil {
			t.Errorf("unary after canceling opening stream: %v", err)
		}
	})
}

// TestProbeUnaryBudgetBoundaries checks exact-limit and limit+1 outcomes for
// the unary size limits on both the server and the client side.
func TestProbeUnaryBudgetBoundaries(t *testing.T) {
	requireRepro(t)

	const limit = 12 // small enough to hit exactly with wrapperspb.StringValue

	t.Run("server read max boundary", func(t *testing.T) {
		url := startNATS(t)
		serviceConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeUnarySpec,
			Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
				return stream.Send(&wrapperspb.StringValue{Value: "pong"})
			},
		})
		service, err := connectnats.Mount(serviceConn, rpc, connectnats.WithReadMaxBytes(limit))
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		transport, err := connectnats.NewTransport(clientConn)
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		exactRes := new(wrapperspb.StringValue)
		if err := client.CallUnary(mustTimeout(t), probeUnarySpec, &wrapperspb.StringValue{Value: strings.Repeat("a", limit-2)}, exactRes); err != nil {
			t.Errorf("request at readMax (%d): %v", limit, err)
		}
		overReq := &wrapperspb.StringValue{Value: strings.Repeat("a", limit-1)}
		var overRes wrapperspb.StringValue
		err = client.CallUnary(mustTimeout(t), probeUnarySpec, overReq, &overRes)
		if connect.CodeOf(err) != connect.CodeResourceExhausted {
			t.Errorf("request above readMax (%d): got %v, want resource_exhausted", limit+1, err)
		}
	})

	t.Run("server stream max boundary", func(t *testing.T) {
		url := startNATS(t)
		serviceConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)
		var invoked atomic.Int32
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeUnarySpec,
			Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
				invoked.Add(1)
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
				return stream.Send(&wrapperspb.StringValue{Value: "pong"})
			},
		})
		service, err := connectnats.Mount(serviceConn, rpc, connectnats.WithStreamMaxBytes(limit))
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		transport, err := connectnats.NewTransport(clientConn)
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		var exactRes wrapperspb.StringValue
		if err := client.CallUnary(mustTimeout(t), probeUnarySpec, &wrapperspb.StringValue{Value: strings.Repeat("a", limit-2)}, &exactRes); err != nil {
			t.Errorf("request at streamMax (%d): %v", limit, err)
		}
		before := invoked.Load()
		var overRes wrapperspb.StringValue
		err = client.CallUnary(mustTimeout(t), probeUnarySpec, &wrapperspb.StringValue{Value: strings.Repeat("a", limit-1)}, &overRes)
		if connect.CodeOf(err) != connect.CodeResourceExhausted {
			t.Errorf("request above streamMax (%d): got %v, want resource_exhausted", limit+1, err)
		}
		if invoked.Load() != before {
			t.Errorf("handler ran for a rejected oversized request")
		}
	})

	t.Run("client read max and stream max boundaries", func(t *testing.T) {
		url := startNATS(t)
		clientConn := connectNATS(t, url)

		atLimit := protoPayloadOfSize(t, limit)
		aboveLimit := protoPayloadOfSize(t, limit+1)
		belowLimit := protoPayloadOfSize(t, limit-1)
		var mode atomic.Int32
		rawUnaryResponder(t, clientConn, probeUnarySubject, func(msg *nats.Msg) {
			var data []byte
			switch mode.Load() {
			case 0:
				data = atLimit
			case 1:
				data = aboveLimit
			case 2:
				data = belowLimit
			}
			_ = clientConn.PublishMsg(&nats.Msg{Subject: msg.Reply, Data: data})
		})

		transport, err := connectnats.NewTransport(clientConn,
			connectnats.WithReadMaxBytes(limit),
			connectnats.WithStreamMaxBytes(limit),
			connectnats.WithCompressors(connectgzip.New()),
		)
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		client := connect.NewClient(transport)

		var res wrapperspb.StringValue
		mode.Store(0)
		if err := client.CallUnary(mustTimeout(t), probeUnarySpec, &wrapperspb.StringValue{Value: "x"}, &res); err != nil {
			t.Errorf("response at readMax/streamMax (%d): %v", limit, err)
		}

		// ReadMax above the payload but StreamMax below.
		transportHighRead, err := connectnats.NewTransport(clientConn,
			connectnats.WithReadMaxBytes(1024),
			connectnats.WithStreamMaxBytes(limit),
		)
		if err != nil {
			t.Fatalf("NewTransport (high read): %v", err)
		}
		clientHighRead := connect.NewClient(transportHighRead)
		mode.Store(0)
		if err := clientHighRead.CallUnary(mustTimeout(t), probeUnarySpec, &wrapperspb.StringValue{Value: "x"}, &res); err != nil {
			t.Errorf("response at streamMax (%d): %v", limit, err)
		}
		mode.Store(1)
		err = clientHighRead.CallUnary(mustTimeout(t), probeUnarySpec, &wrapperspb.StringValue{Value: "x"}, &res)
		if connect.CodeOf(err) != connect.CodeResourceExhausted {
			t.Errorf("response above streamMax (%d): got %v, want resource_exhausted", limit+1, err)
		}
		_ = transportHighRead.Close()

		// ReadMax above the payload and StreamMax disabled: ReadMax decides.
		transportNoStream, err := connectnats.NewTransport(clientConn, connectnats.WithReadMaxBytes(limit))
		if err != nil {
			t.Fatalf("NewTransport (no stream max): %v", err)
		}
		clientNoStream := connect.NewClient(transportNoStream)
		mode.Store(0)
		if err := clientNoStream.CallUnary(mustTimeout(t), probeUnarySpec, &wrapperspb.StringValue{Value: "x"}, &res); err != nil {
			t.Errorf("response at readMax (%d): %v", limit, err)
		}
		mode.Store(1)
		err = clientNoStream.CallUnary(mustTimeout(t), probeUnarySpec, &wrapperspb.StringValue{Value: "x"}, &res)
		if connect.CodeOf(err) != connect.CodeResourceExhausted {
			t.Errorf("response above readMax (%d): got %v, want resource_exhausted", limit+1, err)
		}
		_ = transportNoStream.Close()
		_ = transport.Close()
	})

	t.Run("header max boundaries", func(t *testing.T) {
		url := startNATS(t)
		serviceConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)

		// Raw unary request headers at their exact total size.
		baseHeaders := map[string][]string{
			"Connect-Protocol-Version": {"1"},
			"Connect-Procedure":        {"/probe.Unary/Ping"},
			"Connect-Codec":            {"proto"},
		}
		baseSize := headerMapBytes(baseHeaders)
		var invoked atomic.Int32
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeUnarySpec,
			Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
				invoked.Add(1)
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
				return stream.Send(&wrapperspb.StringValue{Value: "pong"})
			},
		})
		service, err := connectnats.Mount(serviceConn, rpc, connectnats.WithHeaderMaxBytes(baseSize))
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })

		replySubject := "_INBOX.pool.stream.resp"
		okReply := rawUnaryRequest(t, clientConn, probeUnarySubject, replySubject, baseHeaders, nil)
		if code := okReply.Header.Get("Connect-Error-Code"); code != "" {
			t.Errorf("request at headerMax (%d): got error code %q, want success", baseSize, code)
		}
		if invoked.Load() != 1 {
			t.Errorf("handler invocations at headerMax = %d, want 1", invoked.Load())
		}
		overHeaders := map[string][]string{}
		for key, values := range baseHeaders {
			overHeaders[key] = values
		}
		overHeaders["X-Pad"] = []string{"a"} // +6 bytes
		overReply := rawUnaryRequest(t, clientConn, probeUnarySubject, replySubject, overHeaders, nil)
		if code := overReply.Header.Get("Connect-Error-Code"); code != "resource_exhausted" {
			t.Errorf("request above headerMax (%d): got error code %q, want resource_exhausted", baseSize+6, code)
		}
		if invoked.Load() != 1 {
			t.Errorf("handler ran for a rejected oversized header")
		}

		// Client response header budget: exact and +1 byte. A separate
		// procedure avoids racing the still-mounted service above.
		atLimit := protoPayloadOfSize(t, limit)
		var mode atomic.Int32
		exactHeaders := nats.Header{"X-Pad": {strings.Repeat("a", 48-5)}}
		overHeadersResp := nats.Header{"X-Pad": {strings.Repeat("a", 48-4)}}
		rawUnaryResponder(t, clientConn, probeRawSubject, func(msg *nats.Msg) {
			header := exactHeaders
			if mode.Load() != 0 {
				header = overHeadersResp
			}
			_ = clientConn.PublishMsg(&nats.Msg{
				Subject: msg.Reply,
				Header:  header,
				Data:    atLimit,
			})
		})
		transport, err := connectnats.NewTransport(clientConn, connectnats.WithHeaderMaxBytes(48))
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)
		var res wrapperspb.StringValue
		mode.Store(0)
		if err := client.CallUnary(mustTimeout(t), probeRawSpec, &wrapperspb.StringValue{Value: "x"}, &res); err != nil {
			t.Errorf("response at headerMax: %v", err)
		}
		mode.Store(1)
		err = client.CallUnary(mustTimeout(t), probeRawSpec, &wrapperspb.StringValue{Value: "x"}, &res)
		if connect.CodeOf(err) != connect.CodeResourceExhausted {
			t.Errorf("response above headerMax: got %v, want resource_exhausted", err)
		}
	})

	t.Run("send max boundaries and compression threshold", func(t *testing.T) {
		url := startNATS(t)
		serviceConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)
		var invoked atomic.Int32
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeUnarySpec,
			Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
				invoked.Add(1)
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
				return stream.Send(&wrapperspb.StringValue{Value: "pong"})
			},
		})
		service, err := connectnats.Mount(serviceConn, rpc)
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })

		transport, err := connectnats.NewTransport(clientConn,
			connectnats.WithSendMaxBytes(limit),
			connectnats.WithCompressors(connectgzip.New()),
			connectnats.WithSendCompression("gzip"),
		)
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		var res wrapperspb.StringValue
		// Default compressMinBytes is 1024, so these requests stay uncompressed.
		if err := client.CallUnary(mustTimeout(t), probeUnarySpec, &wrapperspb.StringValue{Value: strings.Repeat("a", limit-2)}, &res); err != nil {
			t.Errorf("request at sendMax (%d): %v", limit, err)
		}
		before := invoked.Load()
		err = client.CallUnary(mustTimeout(t), probeUnarySpec, &wrapperspb.StringValue{Value: strings.Repeat("a", limit-1)}, &res)
		if connect.CodeOf(err) != connect.CodeResourceExhausted {
			t.Errorf("request above sendMax (%d): got %v, want resource_exhausted", limit+1, err)
		}
		if invoked.Load() != before {
			t.Errorf("handler ran for a locally rejected oversized send")
		}

		// Compression threshold is size < compressMinBytes: at exactly the
		// threshold the message is compressed, and the limit then applies to
		// the compressed wire size.
		big := &wrapperspb.StringValue{Value: strings.Repeat("z", 200)}
		uncompressed, _ := proto.Marshal(big)
		compressed := gzipBytes(t, uncompressed)
		t.Logf("uncompressed=%d compressed=%d", len(uncompressed), len(compressed))
		transportGzip, err := connectnats.NewTransport(clientConn,
			connectnats.WithSendMaxBytes(len(compressed)+8),
			connectnats.WithCompressMinBytes(len(uncompressed)),
			connectnats.WithCompressors(connectgzip.New()),
			connectnats.WithSendCompression("gzip"),
		)
		if err != nil {
			t.Fatalf("NewTransport (gzip): %v", err)
		}
		t.Cleanup(func() { _ = transportGzip.Close() })
		clientGzip := connect.NewClient(transportGzip)
		if err := clientGzip.CallUnary(mustTimeout(t), probeUnarySpec, big, &res); err != nil {
			t.Errorf("compress at threshold: %v", err)
		}
		transportPlain, err := connectnats.NewTransport(clientConn,
			connectnats.WithSendMaxBytes(len(compressed)+8),
			connectnats.WithCompressMinBytes(len(uncompressed)+1),
			connectnats.WithCompressors(connectgzip.New()),
			connectnats.WithSendCompression("gzip"),
		)
		if err != nil {
			t.Fatalf("NewTransport (plain): %v", err)
		}
		t.Cleanup(func() { _ = transportPlain.Close() })
		clientPlain := connect.NewClient(transportPlain)
		err = clientPlain.CallUnary(mustTimeout(t), probeUnarySpec, big, &res)
		if connect.CodeOf(err) != connect.CodeResourceExhausted {
			t.Errorf("below compress threshold with oversized plain payload: got %v, want resource_exhausted", err)
		}
	})

	t.Run("server send max", func(t *testing.T) {
		url := startNATS(t)
		serviceConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)
		var sendErr atomic.Value
		var replySize atomic.Int32
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeUnarySpec,
			Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
				size := int(replySize.Load())
				err := stream.Send(&wrapperspb.StringValue{Value: strings.Repeat("b", size-2)})
				if err != nil {
					sendErr.Store(err)
				}
				return err
			},
		})
		service, err := connectnats.Mount(serviceConn, rpc, connectnats.WithSendMaxBytes(limit))
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		transport, err := connectnats.NewTransport(clientConn)
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		replySize.Store(limit)
		var res wrapperspb.StringValue
		if err := client.CallUnary(mustTimeout(t), probeUnarySpec, &wrapperspb.StringValue{Value: "x"}, &res); err != nil {
			t.Errorf("server response at sendMax (%d): %v", limit, err)
		}
		replySize.Store(limit + 1)
		err = client.CallUnary(mustTimeout(t), probeUnarySpec, &wrapperspb.StringValue{Value: "x"}, &res)
		if connect.CodeOf(err) != connect.CodeResourceExhausted {
			t.Errorf("server response above sendMax (%d): got %v, want resource_exhausted", limit+1, err)
		}
		if stored := sendErr.Load(); stored != nil {
			if connect.CodeOf(stored.(error)) != connect.CodeResourceExhausted {
				t.Errorf("handler Send error = %v, want resource_exhausted", stored)
			}
		} else {
			t.Errorf("handler Send did not report an error for oversized response")
		}
	})
}

func mustTimeout(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// TestProbeCodecAndCompressionMatrix checks custom codec registration and the
// unsupported-encoding outcome on the unary path.
func TestProbeCodecAndCompressionMatrix(t *testing.T) {
	requireRepro(t)
	url := startNATS(t)
	serviceConn := connectNATS(t, url)
	clientConn := connectNATS(t, url)

	jsonCodec := connectproto.NewJSONCodec()
	rpc := connect.NewServer()
	rpc.Register(connect.Method{
		Spec: probeUnarySpec,
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "pong:" + req.Value})
		},
	})
	// Server accepts both proto and json, plus gzip.
	service, err := connectnats.Mount(serviceConn, rpc,
		connectnats.WithCodecs(connectproto.NewBinaryCodec(), jsonCodec),
		connectnats.WithCompressors(connectgzip.New()),
	)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { shutdownService(t, service) })

	// Client sends JSON: server selects the codec from the wire.
	transportJSON, err := connectnats.NewTransport(clientConn,
		connectnats.WithCodecs(jsonCodec),
		connectnats.WithSendCodec("json"),
	)
	if err != nil {
		t.Fatalf("NewTransport (json): %v", err)
	}
	t.Cleanup(func() { _ = transportJSON.Close() })
	clientJSON := connect.NewClient(transportJSON)
	var res wrapperspb.StringValue
	if err := clientJSON.CallUnary(mustTimeout(t), probeUnarySpec, &wrapperspb.StringValue{Value: "j"}, &res); err != nil {
		t.Errorf("json codec call: %v", err)
	} else if res.Value != "pong:j" {
		t.Errorf("json codec response = %q, want pong:j", res.Value)
	}

	// Client compresses requests with gzip; the server negotiates the response.
	transportGzip, err := connectnats.NewTransport(clientConn,
		connectnats.WithCompressors(connectgzip.New()),
		connectnats.WithSendCompression("gzip"),
	)
	if err != nil {
		t.Fatalf("NewTransport (gzip client): %v", err)
	}
	t.Cleanup(func() { _ = transportGzip.Close() })
	clientGzip := connect.NewClient(transportGzip)
	var gzRes wrapperspb.StringValue
	if err := clientGzip.CallUnary(mustTimeout(t), probeUnarySpec, &wrapperspb.StringValue{Value: "g"}, &gzRes); err != nil {
		t.Errorf("gzip call: %v", err)
	} else if gzRes.Value != "pong:g" {
		t.Errorf("gzip response = %q, want pong:g", gzRes.Value)
	}

	// A hand-built request naming an unsupported content coding.
	headers := map[string][]string{
		"Connect-Protocol-Version": {"1"},
		"Connect-Procedure":        {"/probe.Unary/Ping"},
		"Connect-Codec":            {"proto"},
		"Connect-Content-Encoding": {"zstd"},
	}
	reply := rawUnaryRequest(t, clientConn, probeUnarySubject, "_INBOX.pool.stream.resp", headers, protoPayloadOfSize(t, 4))
	t.Logf("unknown request encoding status=%q message=%q",
		reply.Header.Get("Connect-Error-Code"), reply.Header.Get("Connect-Error-Message"))

	// A hand-built request claiming gzip compressed without a valid gzip body.
	badHeaders := map[string][]string{
		"Connect-Protocol-Version": {"1"},
		"Connect-Procedure":        {"/probe.Unary/Ping"},
		"Connect-Codec":            {"proto"},
		"Connect-Content-Encoding": {"gzip"},
		"Connect-Compressed":       {"1"},
	}
	badReply := rawUnaryRequest(t, clientConn, probeUnarySubject, "_INBOX.pool.stream.resp", badHeaders, []byte("not-gzip"))
	t.Logf("bad gzip body status=%q message=%q",
		badReply.Header.Get("Connect-Error-Code"), badReply.Header.Get("Connect-Error-Message"))
}
