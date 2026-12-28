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

// Package reconnectpending holds a deterministic repro for a client reconnect
// while an in-flight queue-group request is being processed by a server handler.
// It is gated by CHAOSLAB_REPRO=1.
package reconnectpending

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

	"github.com/chenjpu/chaoslab/internal/fault"
)

const slowUnaryProcedure = "/reconnectpending/Slow/Slow"

var slowUnarySpec = connect.Spec{Procedure: slowUnaryProcedure, StreamType: connect.StreamTypeUnary}

func requireRepro(t *testing.T) {
	t.Helper()
	if os.Getenv("CHAOSLAB_REPRO") != "1" {
		t.Skip("set CHAOSLAB_REPRO=1 to run the reconnect-pending reproduction")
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

func connectNATS(t *testing.T, url string, opts ...nats.Option) *nats.Conn {
	t.Helper()
	conn, err := nats.Connect(url, opts...)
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

// TestPendingQueueRequestAcrossClientReconnect pins the core NATS semantics:
// a request already delivered to one queue-group member is never rebalanced to
// the other member when the requester reconnects. A quick reconnect before the
// handler responds lets the response arrive on the resubscribed response inbox;
// a response published while the requester is disconnected is lost and the
// pending call ends with its deadline, still without re-executing the handler.
func TestPendingQueueRequestAcrossClientReconnect(t *testing.T) {
	requireRepro(t)

	t.Run("response after reconnect succeeds once", func(t *testing.T) {
		natsURL := startNATS(t)
		proxy, err := fault.NewProxy("reconnect-pending", natsURL, 1)
		if err != nil {
			t.Fatalf("NewProxy: %v", err)
		}
		t.Cleanup(proxy.Close)

		var member1, member2 atomic.Int32
		started := make(chan struct{}, 4)
		release := make(chan struct{})
		mountMember := func(count *atomic.Int32) *connectnats.Service {
			conn := connectNATS(t, natsURL, nats.NoReconnect())
			serverRPC := connect.NewServer()
			serverRPC.Register(connect.Method{
				Spec: slowUnarySpec,
				Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
					count.Add(1)
					started <- struct{}{}
					<-release
					var req wrapperspb.StringValue
					if err := stream.Receive(&req); err != nil {
						return err
					}
					return stream.Send(&wrapperspb.StringValue{Value: req.Value})
				},
			})
			service, err := connectnats.Mount(conn, serverRPC)
			if err != nil {
				t.Fatalf("Mount: %v", err)
			}
			t.Cleanup(func() { shutdownService(t, service) })
			return service
		}
		mountMember(&member1)
		mountMember(&member2)

		clientConn := connectNATS(t, proxy.URL(),
			nats.MaxReconnects(-1),
			nats.ReconnectWait(20*time.Millisecond),
			nats.ReconnectJitter(0, 0),
		)
		transport, err := connectnats.NewTransport(clientConn)
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() {
			var res wrapperspb.StringValue
			done <- client.CallUnary(ctx, slowUnarySpec, &wrapperspb.StringValue{Value: "ping"}, &res)
		}()
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("handler did not start")
		}

		proxy.Cut()
		time.Sleep(120 * time.Millisecond)
		proxy.Restore()
		deadline := time.Now().Add(2 * time.Second)
		for !clientConn.IsConnected() && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if !clientConn.IsConnected() {
			t.Fatal("client did not reconnect")
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatalf("pending call after reconnect: %v", err)
		}
		if got := member1.Load() + member2.Load(); got != 1 {
			t.Fatalf("handler invocations = %d, want 1 (no rebalance or duplicate)", got)
		}
	})

	t.Run("response while disconnected is lost not rebalanced", func(t *testing.T) {
		natsURL := startNATS(t)
		proxy, err := fault.NewProxy("reconnect-lost", natsURL, 2)
		if err != nil {
			t.Fatalf("NewProxy: %v", err)
		}
		t.Cleanup(proxy.Close)

		var invoked atomic.Int32
		release := make(chan struct{})
		mountMember := func() *connectnats.Service {
			conn := connectNATS(t, natsURL, nats.NoReconnect())
			serverRPC := connect.NewServer()
			serverRPC.Register(connect.Method{
				Spec: slowUnarySpec,
				Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
					invoked.Add(1)
					<-release
					var req wrapperspb.StringValue
					if err := stream.Receive(&req); err != nil {
						return err
					}
					return stream.Send(&wrapperspb.StringValue{Value: req.Value})
				},
			})
			service, err := connectnats.Mount(conn, serverRPC)
			if err != nil {
				t.Fatalf("Mount: %v", err)
			}
			t.Cleanup(func() { shutdownService(t, service) })
			return service
		}
		mountMember()

		clientConn := connectNATS(t, proxy.URL(),
			nats.MaxReconnects(-1),
			nats.ReconnectWait(20*time.Millisecond),
			nats.ReconnectJitter(0, 0),
		)
		transport, err := connectnats.NewTransport(clientConn)
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		done := make(chan error, 1)
		go func() {
			var res wrapperspb.StringValue
			done <- client.CallUnary(ctx, slowUnarySpec, &wrapperspb.StringValue{Value: "lost"}, &res)
		}()
		deadline := time.Now().Add(2 * time.Second)
		for invoked.Load() == 0 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if invoked.Load() != 1 {
			t.Fatal("handler did not start")
		}
		proxy.Cut()
		time.Sleep(120 * time.Millisecond)
		close(release)
		err = <-done
		if err == nil {
			t.Fatal("call succeeded while response inbox was disconnected")
		}
		var connectErr *connect.Error
		if !errors.As(err, &connectErr) || connectErr.Code() != connect.CodeDeadlineExceeded {
			t.Fatalf("call error = %v, want deadline_exceeded (or transport error), not retry", err)
		}
		if got := invoked.Load(); got != 1 {
			t.Fatalf("handler invocations = %d, want 1 (request not rebalanced)", got)
		}
		proxy.Restore()
	})
}
