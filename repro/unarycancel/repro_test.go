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

// Package unarycancel holds the minimal reproduction for finding F-002: a
// unary request and its service-scoped cancel broadcast are dispatched on
// separate subscription goroutines, so an immediate cancel can be handled
// before the request registers its cancel route and be dropped, leaving the
// server handler blocked on ctx forever when no deadline is set.
//
// The test is opt-in so `go test ./...` stays independent of the repro. It
// also serves as a post-fix regression check; run it with CHAOSLAB_REPRO=1.
package unarycancel

import (
	"context"
	"errors"
	"os"
	"sync/atomic"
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
		t.Skip("set CHAOSLAB_REPRO=1 to run the unary-cancel reproduction")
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

// TestUnaryCancelImmediatelyAfterSendIsNotLost sends a unary request and
// cancels right after Send returns. The client has already returned Canceled;
// the server handler must observe context.Canceled and StreamEnded must fire,
// even though the request and cancel arrive on different subscription
// goroutines and the request carries no deadline.
func TestUnaryCancelImmediatelyAfterSendIsNotLost(t *testing.T) {
	requireRepro(t)
	url := startNATS(t)

	serviceConn, err := nats.Connect(url, nats.NoReconnect())
	if err != nil {
		t.Fatalf("connect service: %v", err)
	}
	t.Cleanup(serviceConn.Close)
	clientConn, err := nats.Connect(url, nats.NoReconnect())
	if err != nil {
		t.Fatalf("connect client: %v", err)
	}
	t.Cleanup(clientConn.Close)

	const iterations = 100
	var serverStarted, serverEnded, serverCanceled atomic.Int32
	handlerErr := make(chan error, iterations)
	spec := connect.Spec{Procedure: "/svc/X/Ping", StreamType: connect.StreamTypeUnary}
	rpc := connect.NewServer()
	rpc.Register(connect.Method{
		Spec: spec,
		Handler: func(ctx context.Context, _ connect.Spec, _ connect.ServerStream) error {
			<-ctx.Done()
			err := ctx.Err()
			handlerErr <- err
			return err
		},
	})
	service, err := connectnats.Mount(serviceConn, rpc, connectnats.WithMetrics(connectnats.Metrics{
		StreamStarted: func(info connectnats.StreamMetrics) {
			if info.Server {
				serverStarted.Add(1)
			}
		},
		StreamEnded: func(info connectnats.StreamMetrics, err *connect.Error) {
			if !info.Server {
				return
			}
			serverEnded.Add(1)
			if err != nil && connect.CodeOf(err) == connect.CodeCanceled {
				serverCanceled.Add(1)
			}
		},
	}))
	if err != nil {
		t.Fatalf("mount: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := service.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	transport, err := connectnats.NewTransport(clientConn)
	if err != nil {
		t.Fatalf("new transport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })

	for i := 0; i < iterations; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		stream, err := transport.NewClientStream(ctx, spec)
		if err != nil {
			cancel()
			t.Fatalf("iteration %d NewClientStream: %v", i, err)
		}
		if err := stream.Send(wrapperspb.String("x")); err != nil {
			cancel()
			t.Fatalf("iteration %d Send: %v", i, err)
		}
		cancel()
		if err := clientConn.Flush(); err != nil {
			t.Fatalf("iteration %d Flush: %v", i, err)
		}
		var res wrapperspb.StringValue
		if err := stream.Receive(&res); connect.CodeOf(err) != connect.CodeCanceled {
			t.Fatalf("iteration %d Receive: %v, want canceled", i, err)
		}
		if err := stream.Close(); err != nil {
			t.Fatalf("iteration %d Close: %v", i, err)
		}
	}

	deadline := time.Now().Add(3 * time.Second)
	for (serverStarted.Load() < iterations || serverEnded.Load() < iterations) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if started, ended := serverStarted.Load(), serverEnded.Load(); started != iterations || ended != iterations {
		t.Fatalf(
			"unary cancel was dropped before registration: server started=%d ended=%d, want %d/%d; %d handler(s) still blocked without a deadline",
			started, ended, iterations, iterations, iterations-ended,
		)
	}
	if canceled := serverCanceled.Load(); canceled != iterations {
		t.Fatalf("server StreamEnded canceled=%d, want %d", canceled, iterations)
	}
	for i := 0; i < iterations; i++ {
		select {
		case err := <-handlerErr:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("handler %d context error = %v, want context.Canceled", i, err)
			}
		default:
			t.Fatalf("handler %d did not report cancellation (got %d results)", i, len(handlerErr))
		}
	}
}
