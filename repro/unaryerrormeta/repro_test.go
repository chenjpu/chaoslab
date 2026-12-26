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

// Package unaryerrormeta holds the minimal reproduction for finding F-007:
// unary error responses carry handler response metadata on the wire, but the
// client never copies Connect-Res-* into CallInfo.ResponseHeader on the error
// path. The tests are opt-in so `go test ./...` stays independent; run them
// with CHAOSLAB_REPRO=1.
package unaryerrormeta

import (
	"context"
	"os"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func requireRepro(t *testing.T) {
	t.Helper()
	if os.Getenv("CHAOSLAB_REPRO") != "1" {
		t.Skip("set CHAOSLAB_REPRO=1 to run the unary error metadata reproduction")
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

// TestUnaryErrorResponseHeaderReachesClient covers F-007: a unary handler that
// sets CallInfo.ResponseHeader and returns an error must have that metadata
// visible in the caller's CallInfo after CallUnary fails, matching the success
// path, trailers on the same error response, and connect's other transports.
func TestUnaryErrorResponseHeaderReachesClient(t *testing.T) {
	requireRepro(t)
	url := startNATS(t)
	serviceConn := connectNATS(t, url)
	clientConn := connectNATS(t, url)

	spec := connect.Spec{Procedure: "/svc/X/Ping", StreamType: connect.StreamTypeUnary}
	rpc := connect.NewServer()
	rpc.Register(connect.Method{
		Spec: spec,
		Handler: func(ctx context.Context, _ connect.Spec, _ connect.ServerStream) error {
			info, _ := connect.CallInfoForServerContext(ctx)
			info.ResponseHeader().Set("X-RateLimit", "7")
			info.ResponseHeader().Set("X-Echo", info.RequestHeader().Get("X-Request"))
			info.ResponseTrailer().Set("X-Trailer", "done")
			return connect.NewError(connect.CodeResourceExhausted, "slow down")
		},
	})
	service, err := connectnats.Mount(serviceConn, rpc)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = service.Shutdown(ctx)
	})
	transport, err := connectnats.NewTransport(clientConn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	client := connect.NewClient(transport)

	ctx, callInfo := connect.NewClientContext(context.Background())
	callInfo.RequestHeader().Set("X-Request", "hello")
	var res wrapperspb.StringValue
	err = client.CallUnary(ctx, spec, &wrapperspb.StringValue{Value: "x"}, &res)
	t.Logf("call err=%v (code=%s) header=%q echo=%q trailer=%q",
		err, connect.CodeOf(err),
		callInfo.ResponseHeader().Get("X-RateLimit"),
		callInfo.ResponseHeader().Get("X-Echo"),
		callInfo.ResponseTrailer().Get("X-Trailer"))
	if connect.CodeOf(err) != connect.CodeResourceExhausted {
		t.Fatalf("call code = %s, want resource_exhausted", connect.CodeOf(err))
	}
	if got := callInfo.ResponseHeader().Get("X-RateLimit"); got != "7" {
		t.Fatalf("ResponseHeader X-RateLimit = %q, want %q", got, "7")
	}
	if got := callInfo.ResponseHeader().Get("X-Echo"); got != "hello" {
		t.Fatalf("ResponseHeader X-Echo = %q, want %q", got, "hello")
	}
	if got := callInfo.ResponseTrailer().Get("X-Trailer"); got != "done" {
		t.Fatalf("ResponseTrailer X-Trailer = %q, want %q", got, "done")
	}
}
