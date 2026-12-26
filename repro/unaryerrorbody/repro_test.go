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

// Package unaryerrorbody holds the minimal reproduction for finding F-009: a
// unary error response carries its status and trailer in the end-stream body,
// but the client ignores the body metadata and its validation errors. Opt-in;
// run with CHAOSLAB_REPRO=1.
package unaryerrorbody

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
		t.Skip("set CHAOSLAB_REPRO=1 to run the unary error body reproduction")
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

// TestUnaryErrorBodyMetadataReachesTrailer covers F-009: a wire-conforming
// unary error response puts trailer metadata in the end-stream JSON body
// (protocol §7.3). The client currently ignores it, so CallInfo.ResponseTrailer
// is empty after CallUnary returns the error; malformed body metadata is also
// ignored instead of returning InvalidArgument.
func TestUnaryErrorBodyMetadataReachesTrailer(t *testing.T) {
	requireRepro(t)
	url := startNATS(t)
	clientConn := connectNATS(t, url)
	rawConn := connectNATS(t, url)

	spec := connect.Spec{Procedure: "/svc/X/Ping", StreamType: connect.StreamTypeUnary}
	sub, err := rawConn.SubscribeSync("connect.rpc.svc.X.Ping")
	if err != nil {
		t.Fatalf("subscribe request: %v", err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	if err := rawConn.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	go func() {
		request, err := sub.NextMsg(5 * time.Second)
		if err != nil {
			return
		}
		_ = rawConn.PublishMsg(&nats.Msg{
			Subject: request.Reply,
			Header: nats.Header{
				"Connect-Error-Code":    {"internal"},
				"Connect-Error-Message": {"boom"},
			},
			Data: []byte(`{"error":{"code":"internal","message":"boom"},"metadata":{"X-Body":["v"]}}`),
		})
	}()

	transport, err := connectnats.NewTransport(clientConn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	client := connect.NewClient(transport)
	ctx, callInfo := connect.NewClientContext(context.Background())
	var res wrapperspb.StringValue
	err = client.CallUnary(ctx, spec, &wrapperspb.StringValue{Value: "hi"}, &res)
	t.Logf("call err=%v (code=%s) trailer=%q", err, connect.CodeOf(err), callInfo.ResponseTrailer().Get("X-Body"))
	if connect.CodeOf(err) != connect.CodeInternal {
		t.Fatalf("call code = %s, want internal", connect.CodeOf(err))
	}
	if got := callInfo.ResponseTrailer().Get("X-Body"); got != "v" {
		t.Fatalf("ResponseTrailer X-Body = %q, want %q", got, "v")
	}
}
