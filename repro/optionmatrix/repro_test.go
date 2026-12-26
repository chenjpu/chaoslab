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

// Package optionmatrix holds minimal reproductions for findings F-003, F-004,
// and F-005 discovered while probing the #18 resource-limit/option matrix.
//
// The tests are opt-in so `go test ./...` stays independent of the repro. They
// also serve as post-fix regression checks; run them with CHAOSLAB_REPRO=1.
package optionmatrix

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectgzip"
	"connectrpc.com/connect/v2/connectproto"
	"github.com/chenjpu/connectnats"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func requireRepro(t *testing.T) {
	t.Helper()
	if os.Getenv("CHAOSLAB_REPRO") != "1" {
		t.Skip("set CHAOSLAB_REPRO=1 to run the option-matrix reproductions")
	}
}

func startNATS(t *testing.T) string {
	t.Helper()
	opts := &server.Options{Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true}
	srv, err := server.NewServer(opts)
	if err != nil {
		t.Fatalf("new nats: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		srv.Shutdown()
		t.Fatalf("nats not ready")
	}
	t.Cleanup(func() {
		srv.Shutdown()
		srv.WaitForShutdown()
	})
	return srv.ClientURL()
}

func connectNATS(t *testing.T, url string) *nats.Conn {
	t.Helper()
	conn, err := nats.Connect(url, nats.NoReconnect())
	if err != nil {
		t.Fatalf("connect nats: %v", err)
	}
	t.Cleanup(conn.Close)
	return conn
}

func shutdownService(t *testing.T, service *connectnats.Service) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := service.Shutdown(ctx); err != nil {
		t.Errorf("Shutdown: %v", err)
	}
}

// TestPrecanceledFrameCallDoesNotStartHandler covers F-003: watchContext is
// asynchronous, so the first Send can publish open for a context that already
// ended. The server handler must not run for any of these canceled calls.
func TestPrecanceledFrameCallDoesNotStartHandler(t *testing.T) {
	requireRepro(t)
	url := startNATS(t)
	serviceConn := connectNATS(t, url)
	clientConn := connectNATS(t, url)

	const iterations = 100
	var invoked atomic.Int32
	spec := connect.Spec{Procedure: "/svc/X/Count", StreamType: connect.StreamTypeServer}
	rpc := connect.NewServer()
	rpc.Register(connect.Method{
		Spec: spec,
		Handler: func(context.Context, connect.Spec, connect.ServerStream) error {
			invoked.Add(1)
			return nil
		},
	})
	service, err := connectnats.Mount(serviceConn, rpc)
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

	for i := 0; i < iterations; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		stream, err := client.CallServerStream(ctx, spec, &wrapperspb.StringValue{Value: "x"})
		if err == nil {
			var res wrapperspb.StringValue
			_ = stream.Receive(&res)
			_ = stream.Close()
		}
		if err := clientConn.Flush(); err != nil {
			t.Fatalf("iteration %d Flush: %v", i, err)
		}
		// Give the server subscription callback time to run the handler if the
		// canceled open reached the wire.
		time.Sleep(2 * time.Millisecond)
		if got := invoked.Load(); got != 0 {
			t.Fatalf("iteration %d: server handler ran %d time(s) for a pre-canceled call", i, got)
		}
	}
}

type identityCompressor struct{ connect.Compressor }

func (identityCompressor) Name() string { return "identity" }

// TestIdentityCompressorRejected covers F-004: a custom compressor named
// "identity" hijacks the reserved no-compression coding and makes framed calls
// fail with Internal, while unary silently succeeds.
func TestIdentityCompressorRejected(t *testing.T) {
	requireRepro(t)
	url := startNATS(t)
	serviceConn := connectNATS(t, url)
	clientConn := connectNATS(t, url)

	opts := []connectnats.Option{
		connectnats.WithCompressors(identityCompressor{Compressor: connectgzip.New()}),
		connectnats.WithCompressMinBytes(1),
	}
	if transport, err := connectnats.NewTransport(clientConn, opts...); err == nil {
		_ = transport.Close()
		t.Fatal("NewTransport accepted a compressor named identity")
	}
	rpc := connect.NewServer()
	rpc.Register(connect.Method{
		Spec: connect.Spec{Procedure: "/svc/X/Count", StreamType: connect.StreamTypeServer},
		Handler: func(context.Context, connect.Spec, connect.ServerStream) error {
			return nil
		},
	})
	if service, err := connectnats.Mount(serviceConn, rpc, opts...); err == nil {
		shutdownService(t, service)
		t.Fatal("Mount accepted a compressor named identity")
	}
}

type namedCodec struct {
	connect.Codec
	name string
}

func (c namedCodec) Name() string { return c.name }

// TestNonTokenCodecNameRejected covers F-005: a codec named with CR/LF passes
// construction, nats.go sanitizes the header to spaces, and every call fails
// with Unimplemented for an unknown codec.
// TestUnaryMaxCallDurationRejectsLateSend covers F-006: a unary handler that
// ignores its context past WithMaxCallDuration must not publish a late success.
// The caller must get DeadlineExceeded at the server cap while the handler is
// still blocked, and the later Send must return an error.
func TestUnaryMaxCallDurationRejectsLateSend(t *testing.T) {
	requireRepro(t)
	url := startNATS(t)
	serviceConn := connectNATS(t, url)
	clientConn := connectNATS(t, url)

	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	handlerSend := make(chan error, 1)
	spec := connect.Spec{Procedure: "/svc/X/Ping", StreamType: connect.StreamTypeUnary}
	rpc := connect.NewServer()
	rpc.Register(connect.Method{
		Spec: spec,
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			<-release
			err := stream.Send(&wrapperspb.StringValue{Value: "late"})
			handlerSend <- err
			return err
		},
	})
	service, err := connectnats.Mount(serviceConn, rpc, connectnats.WithMaxCallDuration(50*time.Millisecond))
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

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		var res wrapperspb.StringValue
		result <- client.CallUnary(ctx, spec, &wrapperspb.StringValue{Value: "x"}, &res)
	}()
	select {
	case err := <-result:
		if connect.CodeOf(err) != connect.CodeDeadlineExceeded {
			t.Fatalf("CallUnary at server cap = %v, want deadline_exceeded", err)
		}
	case <-time.After(500 * time.Millisecond):
		unblock()
		t.Fatal("unary call did not end at WithMaxCallDuration")
	}
	unblock()
	select {
	case err := <-handlerSend:
		if err == nil {
			t.Fatal("Send succeeded after WithMaxCallDuration expired")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not return after release")
	}
}

func TestNonTokenCodecNameRejected(t *testing.T) {
	requireRepro(t)
	url := startNATS(t)
	serviceConn := connectNATS(t, url)
	clientConn := connectNATS(t, url)

	opts := []connectnats.Option{
		connectnats.WithCodecs(namedCodec{Codec: connectproto.NewJSONCodec(), name: "bad\r\nname"}),
		connectnats.WithCompressMinBytes(1 << 30),
	}
	if transport, err := connectnats.NewTransport(clientConn, opts...); err == nil {
		_ = transport.Close()
		t.Fatal("NewTransport accepted a non-token codec name")
	}
	rpc := connect.NewServer()
	rpc.Register(connect.Method{
		Spec: connect.Spec{Procedure: "/svc/X/Ping", StreamType: connect.StreamTypeUnary},
		Handler: func(context.Context, connect.Spec, connect.ServerStream) error {
			return nil
		},
	})
	if service, err := connectnats.Mount(serviceConn, rpc, opts...); err == nil {
		shutdownService(t, service)
		t.Fatal("Mount accepted a non-token codec name")
	}
}
