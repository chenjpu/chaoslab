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

// Package emptyjson holds the minimal reproduction for finding F-008: server
// request decoding skips the codec for a zero-length payload, so an empty JSON
// body reaches the handler as a zero-valued message instead of InvalidArgument
// (and the framed path does the same for an empty msg payload). The tests are
// opt-in so `go test ./...` stays independent; run them with CHAOSLAB_REPRO=1.
package emptyjson

import (
	"context"
	"fmt"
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
		t.Skip("set CHAOSLAB_REPRO=1 to run the empty JSON payload reproduction")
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

// TestEmptyJSONRequestIsRejected covers F-008: a raw unary request with
// Connect-Codec: json and a zero-length body must be rejected with
// InvalidArgument by the JSON codec. The server currently skips UnmarshalRead
// for empty payloads, invokes the handler with a zero-value message, and
// returns a successful response.
func TestEmptyJSONRequestIsRejected(t *testing.T) {
	requireRepro(t)
	url := startNATS(t)
	serviceConn := connectNATS(t, url)
	rawConn := connectNATS(t, url)

	spec := connect.Spec{Procedure: "/svc/X/Ping", StreamType: connect.StreamTypeUnary}
	invoked := make(chan struct{}, 1)
	rpc := connect.NewServer()
	rpc.Register(connect.Method{
		Spec: spec,
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			select {
			case invoked <- struct{}{}:
			default:
			}
			return stream.Send(&wrapperspb.StringValue{Value: "pong:" + req.Value})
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

	reply := fmt.Sprintf("_INBOX.repro.%d.resp", time.Now().UnixNano())
	sub, err := rawConn.SubscribeSync(reply)
	if err != nil {
		t.Fatalf("subscribe reply: %v", err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	if err := rawConn.Flush(); err != nil {
		t.Fatalf("flush reply subscription: %v", err)
	}
	header := nats.Header{
		"Connect-Protocol-Version": {"1"},
		"Connect-Procedure":        {spec.Procedure},
		"Connect-Codec":            {"json"},
		"Connect-Stream-Type":      {"unary"},
	}
	if err := rawConn.PublishMsg(&nats.Msg{
		Subject: "connect.rpc.svc.X.Ping",
		Reply:   reply,
		Header:  header,
		Data:    nil, // zero-length JSON payload
	}); err != nil {
		t.Fatalf("publish raw request: %v", err)
	}
	if err := rawConn.Flush(); err != nil {
		t.Fatalf("flush raw request: %v", err)
	}
	msg, err := sub.NextMsg(2 * time.Second)
	if err != nil {
		t.Fatalf("wait response: %v", err)
	}
	code := msg.Header.Get("Connect-Error-Code")
	select {
	case <-invoked:
		t.Logf("handler invoked with zero-length JSON payload; response code=%q data=%q", code, msg.Data)
	default:
		t.Logf("handler not invoked; response code=%q data=%q", code, msg.Data)
	}
	if code != connect.CodeInvalidArgument.String() {
		t.Fatalf("Connect-Error-Code = %q, want %q (response data %q)", code, connect.CodeInvalidArgument.String(), msg.Data)
	}
}
