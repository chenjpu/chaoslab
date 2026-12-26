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

// Package openingcancel holds the minimal reproduction for finding F-001:
// a context cancel during the opening handshake detaches the client route
// immediately when Receive is blocked, dropping the in-flight ready frame and
// leaving the server stream alive until its keepalive timeout.
//
// The test is opt-in so `go test ./...` stays independent of the repro. It
// also serves as a post-fix regression check; run it with CHAOSLAB_REPRO=1.
package openingcancel

import (
	"context"
	"fmt"
	"net"
	"os"
	"sort"
	"sync"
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
		t.Skip("set CHAOSLAB_REPRO=1 to run the opening-cancel reproduction")
	}
}

type sideTracker struct {
	mu      sync.Mutex
	started map[string]string
	ready   map[string]bool
	ended   map[string]bool
}

func newSideTracker() *sideTracker {
	return &sideTracker{
		started: make(map[string]string),
		ready:   make(map[string]bool),
		ended:   make(map[string]bool),
	}
}

func (t *sideTracker) metrics() connectnats.Metrics {
	return connectnats.Metrics{
		StreamStarted: func(info connectnats.StreamMetrics) {
			t.mu.Lock()
			t.started[info.StreamID] = info.Procedure
			t.mu.Unlock()
		},
		StreamReady: func(info connectnats.StreamMetrics, _ time.Duration) {
			t.mu.Lock()
			t.ready[info.StreamID] = true
			t.mu.Unlock()
		},
		StreamEnded: func(info connectnats.StreamMetrics, _ *connect.Error) {
			t.mu.Lock()
			t.ended[info.StreamID] = true
			t.mu.Unlock()
		},
	}
}

func (t *sideTracker) snapshot() (started, ready, ended, live int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	var liveIDs []string
	for id := range t.started {
		if !t.ended[id] {
			liveIDs = append(liveIDs, id)
		}
	}
	sort.Strings(liveIDs)
	return len(t.started), len(t.ready), len(t.ended), len(liveIDs)
}

// delayedProxy forwards one TCP connection and can hold server-to-client bytes
// for a fixed delay. Holding only that direction keeps the open frame fast
// while delaying ready, so a cancel lands deterministically in opening.
type delayedProxy struct {
	ln    net.Listener
	delay atomic.Int64
	wg    sync.WaitGroup
	mu    sync.Mutex
	conns []net.Conn
}

func newDelayedProxy(t *testing.T, target string) *delayedProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	p := &delayedProxy{ln: ln}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			upstream, err := net.Dial("tcp", target)
			if err != nil {
				_ = client.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, client, upstream)
			p.mu.Unlock()
			p.wg.Add(2)
			go p.pipe(upstream, client, false)
			go p.pipe(client, upstream, true)
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		p.mu.Lock()
		for _, c := range p.conns {
			_ = c.Close()
		}
		p.mu.Unlock()
		p.wg.Wait()
	})
	return p
}

func (p *delayedProxy) addr() string { return p.ln.Addr().String() }

func (p *delayedProxy) setDelay(d time.Duration) { p.delay.Store(int64(d)) }

func (p *delayedProxy) pipe(dst, src net.Conn, serverToClient bool) {
	defer p.wg.Done()
	defer dst.Close()
	defer src.Close()
	buf := make([]byte, 32*1024)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if serverToClient {
				if d := time.Duration(p.delay.Load()); d > 0 {
					time.Sleep(d)
				}
			}
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

type setup struct {
	client        *connect.Client
	proxy         *delayedProxy
	spec          connect.Spec
	clientTracker *sideTracker
	serverTracker *sideTracker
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
	t.Cleanup(srv.Shutdown)
	return srv.ClientURL()
}

func trimScheme(url string) string {
	const prefix = "nats://"
	if len(url) > len(prefix) && url[:len(prefix)] == prefix {
		return url[len(prefix):]
	}
	return url
}

func newSetup(t *testing.T) *setup {
	t.Helper()
	url := startNATS(t)
	proxy := newDelayedProxy(t, trimScheme(url))

	mountConn, err := nats.Connect(url)
	if err != nil {
		t.Fatalf("connect mount nats: %v", err)
	}
	t.Cleanup(mountConn.Close)

	clientConn, err := nats.Connect("nats://" + proxy.addr())
	if err != nil {
		t.Fatalf("connect client nats: %v", err)
	}
	t.Cleanup(clientConn.Close)

	clientTracker := newSideTracker()
	serverTracker := newSideTracker()
	transport, err := connectnats.NewTransport(clientConn, connectnats.WithMetrics(clientTracker.metrics()))
	if err != nil {
		t.Fatalf("new transport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })

	spec := connect.Spec{Procedure: "/svc/X/Count", StreamType: connect.StreamTypeServer}
	srv := connect.NewServer()
	srv.Register(connect.Method{
		Spec: spec,
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.UInt64Value
			if err := stream.Receive(&req); err != nil {
				return err
			}
			for i := uint64(1); i <= req.Value; i++ {
				if err := stream.Send(&wrapperspb.UInt64Value{Value: i}); err != nil {
					return err
				}
			}
			return nil
		},
	})
	if _, err := connectnats.Mount(mountConn, srv, connectnats.WithMetrics(serverTracker.metrics())); err != nil {
		t.Fatalf("mount: %v", err)
	}
	return &setup{
		client:        connect.NewClient(transport),
		proxy:         proxy,
		spec:          spec,
		clientTracker: clientTracker,
		serverTracker: serverTracker,
	}
}

func (s *setup) waitServerStarted(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		started, _, _, _ := s.serverTracker.snapshot()
		if started == 1 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("server never started the stream")
}

func (s *setup) waitDrained(t *testing.T) bool {
	t.Helper()
	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		_, clientReady, _, clientLive := s.clientTracker.snapshot()
		_, _, serverEnded, serverLive := s.serverTracker.snapshot()
		if clientReady == 1 && clientLive == 0 && serverEnded == 1 && serverLive == 0 {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

func (s *setup) describe(label string) string {
	cs, cr, ce, cl := s.clientTracker.snapshot()
	ss, sr, se, sl := s.serverTracker.snapshot()
	return fmt.Sprintf(
		"%s: client started=%d ready=%d ended=%d live=%d | server started=%d ready=%d ended=%d live=%d",
		label, cs, cr, ce, cl, ss, sr, se, sl,
	)
}

func TestOpeningCancelWhileReceiveBlockedKeepsRoute(t *testing.T) {
	requireRepro(t)

	t.Run("receive-blocked", func(t *testing.T) {
		s := newSetup(t)
		s.proxy.setDelay(300 * time.Millisecond)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		stream, err := s.client.CallServerStream(ctx, s.spec, &wrapperspb.UInt64Value{Value: 100})
		if err != nil {
			t.Fatalf("CallServerStream: %v", err)
		}
		receiveErr := make(chan error, 1)
		go func() {
			var msg wrapperspb.UInt64Value
			receiveErr <- stream.Receive(&msg)
		}()
		s.waitServerStarted(t)
		time.Sleep(20 * time.Millisecond)
		cancel()
		select {
		case err := <-receiveErr:
			if connect.CodeOf(err) != connect.CodeCanceled {
				t.Fatalf("Receive error = %v, want canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Receive did not return after cancel")
		}
		if !s.waitDrained(t) {
			t.Fatalf(
				"protocol.md §10.5 violation: the in-flight ready was dropped and the server stream was not canceled; %s",
				s.describe("after ready would have arrived"),
			)
		}
	})

	t.Run("close-control", func(t *testing.T) {
		s := newSetup(t)
		s.proxy.setDelay(300 * time.Millisecond)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		stream, err := s.client.CallServerStream(ctx, s.spec, &wrapperspb.UInt64Value{Value: 100})
		if err != nil {
			t.Fatalf("CallServerStream: %v", err)
		}
		s.waitServerStarted(t)
		time.Sleep(20 * time.Millisecond)
		if err := stream.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		cancel()
		if !s.waitDrained(t) {
			t.Fatalf("Close path did not keep the route through ready; %s", s.describe("after ready would have arrived"))
		}
	})
}
