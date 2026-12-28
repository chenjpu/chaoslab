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

// Package resourceperception checks both directions of lifecycle perception:
// whether client reconnect/resource-close actions reach the server handler,
// and whether server error responses/cleanup reach the client with resources
// returned to zero on both sides. Gated by CHAOSLAB_REPRO=1.
package resourceperception

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/chenjpu/chaoslab/internal/fault"
)

var (
	serverStreamSpec = connect.Spec{Procedure: "/perception/Perception/Stream", StreamType: connect.StreamTypeServer}
	unarySpec        = connect.Spec{Procedure: "/perception/Perception/Unary", StreamType: connect.StreamTypeUnary}
)

func requireRepro(t *testing.T) {
	t.Helper()
	if os.Getenv("CHAOSLAB_REPRO") != "1" {
		t.Skip("set CHAOSLAB_REPRO=1 to run the resource-perception reproductions")
	}
}

func startNATS(t *testing.T) string {
	t.Helper()
	srv, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true})
	if err != nil {
		t.Fatalf("new nats: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		srv.Shutdown()
		t.Fatal("nats not ready")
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

func waitTrackerZero(t *testing.T, tracker *connectnats.StreamTracker, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for tracker.Live() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if tracker.Live() != 0 || tracker.Started() != tracker.Ended() {
		t.Fatalf("tracker not drained: started=%d ended=%d live=%d", tracker.Started(), tracker.Ended(), tracker.Live())
	}
}

func mountServer(t *testing.T, conn *nats.Conn, handler connect.ServerFunc, opts ...connectnats.Option) (*connectnats.Service, *connectnats.StreamTracker) {
	t.Helper()
	serverRPC := connect.NewServer()
	serverRPC.Register(connect.Method{Spec: serverStreamSpec, Handler: handler})
	serverRPC.Register(connect.Method{Spec: unarySpec, Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
		var req wrapperspb.StringValue
		if err := stream.Receive(&req); err != nil {
			return err
		}
		return stream.Send(&wrapperspb.StringValue{Value: "pong:" + req.Value})
	}})
	metrics, tracker := connectnats.NewStreamTracker(connectnats.Metrics{})
	all := append([]connectnats.Option{connectnats.WithMetrics(metrics)}, opts...)
	service, err := connectnats.Mount(conn, serverRPC, all...)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { shutdownService(t, service) })
	return service, tracker
}

func newClient(t *testing.T, conn *nats.Conn, opts ...connectnats.Option) (*connectnats.Transport, *connect.Client, *connectnats.StreamTracker) {
	t.Helper()
	metrics, tracker := connectnats.NewStreamTracker(connectnats.Metrics{})
	all := append([]connectnats.Option{connectnats.WithMetrics(metrics)}, opts...)
	transport, err := connectnats.NewTransport(conn, all...)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	return transport, connect.NewClient(transport), tracker
}

// TestClientTransportCloseCancelsServerHandler verifies that Transport.Close
// during an active server-stream sends cancel and the server handler observes
// context.Canceled and releases its stream resources; a later call succeeds.
func TestClientTransportCloseCancelsServerHandler(t *testing.T) {
	requireRepro(t)
	url := startNATS(t)
	serviceConn := connectNATS(t, url, nats.NoReconnect())
	handlerCtxErr := make(chan error, 1)
	firstSent := make(chan struct{}, 1)
	_, serverTracker := mountServer(t, serviceConn, func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
		var req wrapperspb.StringValue
		if err := stream.Receive(&req); err != nil {
			handlerCtxErr <- err
			return err
		}
		if err := stream.Send(&wrapperspb.StringValue{Value: "first"}); err != nil {
			handlerCtxErr <- err
			return err
		}
		firstSent <- struct{}{}
		<-ctx.Done()
		handlerCtxErr <- ctx.Err()
		return ctx.Err()
	})

	clientConn := connectNATS(t, url, nats.NoReconnect())
	transport, client, clientTracker := newClient(t, clientConn)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, err := client.CallServerStream(ctx, serverStreamSpec, &wrapperspb.StringValue{Value: "go"})
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	<-firstSent
	var first wrapperspb.StringValue
	if err := stream.Receive(&first); err != nil {
		t.Fatalf("first Receive: %v", err)
	}
	if err := transport.Close(); err != nil {
		t.Fatalf("transport Close: %v", err)
	}
	select {
	case err := <-handlerCtxErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("server handler ctx error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server did not observe client Transport.Close cancel")
	}
	waitTrackerZero(t, serverTracker, 2*time.Second)
	waitTrackerZero(t, clientTracker, 2*time.Second)

	// Server resources must be reusable by a fresh client after the close.
	nextConn := connectNATS(t, url, nats.NoReconnect())
	_, nextClient, nextTracker := newClient(t, nextConn)
	var res wrapperspb.StringValue
	if err := nextClient.CallUnary(ctx, unarySpec, &wrapperspb.StringValue{Value: "after"}, &res); err != nil {
		t.Fatalf("unary after close: %v", err)
	}
	if res.Value != "pong:after" {
		t.Fatalf("unary response = %q, want pong:after", res.Value)
	}
	waitTrackerZero(t, nextTracker, 2*time.Second)
}

// TestClientConnectionLossObservedByServerKeepalive verifies that closing the
// underlying client connection without a cancel frame is perceived by the
// server through keepalive expiry and releases the handler/stream resources.
func TestClientConnectionLossObservedByServerKeepalive(t *testing.T) {
	requireRepro(t)
	url := startNATS(t)
	serviceConn := connectNATS(t, url, nats.NoReconnect())
	handlerErr := make(chan error, 1)
	firstSent := make(chan struct{}, 1)
	_, serverTracker := mountServer(t, serviceConn, func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
		var req wrapperspb.StringValue
		if err := stream.Receive(&req); err != nil {
			handlerErr <- err
			return err
		}
		if err := stream.Send(&wrapperspb.StringValue{Value: "first"}); err != nil {
			handlerErr <- err
			return err
		}
		firstSent <- struct{}{}
		<-ctx.Done()
		handlerErr <- ctx.Err()
		return ctx.Err()
	}, connectnats.WithKeepalive(80*time.Millisecond, 240*time.Millisecond))

	clientConn, err := nats.Connect(url,
		nats.NoReconnect(),
		nats.Name("perception-loss-client"),
	)
	if err != nil {
		t.Fatalf("connect client: %v", err)
	}
	transport, client, clientTracker := newClient(t, clientConn, connectnats.WithKeepalive(80*time.Millisecond, 240*time.Millisecond))
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, err := client.CallServerStream(ctx, serverStreamSpec, &wrapperspb.StringValue{Value: "go"})
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	<-firstSent
	var first wrapperspb.StringValue
	if err := stream.Receive(&first); err != nil {
		t.Fatalf("first Receive: %v", err)
	}
	// Hard-close the connection so no cancel frame can reach the server.
	clientConn.Close()
	_ = transport.Close()
	select {
	case err := <-handlerErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("server handler ctx error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server did not release handler after client connection loss keepalive")
	}
	waitTrackerZero(t, serverTracker, 2*time.Second)
	waitTrackerZero(t, clientTracker, 2*time.Second)
}

// TestClientReconnectPreservesActiveServerStream verifies that a transient
// client reconnect with no lost response frames does not cancel the server
// handler; the active stream resumes and both sides drain.
func TestClientReconnectPreservesActiveServerStream(t *testing.T) {
	requireRepro(t)
	url := startNATS(t)
	serviceConn := connectNATS(t, url, nats.NoReconnect())
	handlerCtxErr := make(chan error, 1)
	firstSent := make(chan struct{}, 1)
	release := make(chan struct{})
	_, serverTracker := mountServer(t, serviceConn, func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
		var req wrapperspb.StringValue
		if err := stream.Receive(&req); err != nil {
			handlerCtxErr <- err
			return err
		}
		if err := stream.Send(&wrapperspb.StringValue{Value: "first"}); err != nil {
			handlerCtxErr <- err
			return err
		}
		firstSent <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
			handlerCtxErr <- ctx.Err()
			return ctx.Err()
		}
		if err := stream.Send(&wrapperspb.StringValue{Value: "second"}); err != nil {
			handlerCtxErr <- err
			return err
		}
		handlerCtxErr <- nil
		return nil
	})

	proxy, err := fault.NewProxy("perception-reconnect", url, 3)
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	t.Cleanup(proxy.Close)
	clientConn := connectNATS(t, proxy.URL(),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(20*time.Millisecond),
		nats.ReconnectJitter(0, 0),
	)
	transport, client, clientTracker := newClient(t, clientConn)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	stream, err := client.CallServerStream(ctx, serverStreamSpec, &wrapperspb.StringValue{Value: "go"})
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	<-firstSent
	var first wrapperspb.StringValue
	if err := stream.Receive(&first); err != nil {
		t.Fatalf("first Receive: %v", err)
	}
	if first.Value != "first" {
		t.Fatalf("first message = %q, want first", first.Value)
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
	time.Sleep(50 * time.Millisecond)
	select {
	case err := <-handlerCtxErr:
		t.Fatalf("server handler ended early during reconnect: %v", err)
	default:
	}
	close(release)
	var second wrapperspb.StringValue
	if err := stream.Receive(&second); err != nil {
		t.Fatalf("second Receive after reconnect: %v", err)
	}
	if second.Value != "second" {
		t.Fatalf("second message = %q, want second", second.Value)
	}
	var end wrapperspb.StringValue
	if err := stream.Receive(&end); !errors.Is(err, io.EOF) {
		t.Fatalf("stream end = %v, want io.EOF", err)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("stream Close: %v", err)
	}
	if err := <-handlerCtxErr; err != nil {
		t.Fatalf("server handler error = %v, want nil", err)
	}
	_ = transport.Close()
	waitTrackerZero(t, serverTracker, 2*time.Second)
	waitTrackerZero(t, clientTracker, 2*time.Second)
}

// TestServerErrorAndCleanupReachesClient verifies that a server handler error
// is delivered to the client with the exact code/message and that both sides
// release stream resources and remain reusable.
func TestServerErrorAndCleanupReachesClient(t *testing.T) {
	requireRepro(t)
	url := startNATS(t)
	serviceConn := connectNATS(t, url, nats.NoReconnect())
	_, serverTracker := mountServer(t, serviceConn, func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
		var req wrapperspb.StringValue
		if err := stream.Receive(&req); err != nil {
			return err
		}
		if err := stream.Send(&wrapperspb.StringValue{Value: "partial"}); err != nil {
			return err
		}
		return connect.NewError(connect.CodeInvalidArgument, "server rejected: "+req.Value)
	})
	clientConn := connectNATS(t, url, nats.NoReconnect())
	transport, client, clientTracker := newClient(t, clientConn)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	stream, err := client.CallServerStream(ctx, serverStreamSpec, &wrapperspb.StringValue{Value: "bad"})
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	var first wrapperspb.StringValue
	if err := stream.Receive(&first); err != nil {
		t.Fatalf("first Receive: %v", err)
	}
	var next wrapperspb.StringValue
	err = stream.Receive(&next)
	if connect.CodeOf(err) != connect.CodeInvalidArgument || err == nil || !strings.Contains(err.Error(), "server rejected: bad") {
		t.Fatalf("Receive error = %v, want invalid_argument server rejected: bad", err)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("stream Close: %v", err)
	}
	waitTrackerZero(t, serverTracker, 2*time.Second)
	waitTrackerZero(t, clientTracker, 2*time.Second)

	var res wrapperspb.StringValue
	if err := client.CallUnary(ctx, unarySpec, &wrapperspb.StringValue{Value: "ok"}, &res); err != nil {
		t.Fatalf("follow-up unary: %v", err)
	}
	if res.Value != "pong:ok" {
		t.Fatalf("follow-up response = %q, want pong:ok", res.Value)
	}
	if err := transport.Close(); err != nil {
		t.Fatalf("transport Close: %v", err)
	}
	waitTrackerZero(t, serverTracker, 2*time.Second)
	waitTrackerZero(t, clientTracker, 2*time.Second)
}
