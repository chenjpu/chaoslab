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

// Package clientstreamtail holds the deterministic regression for the
// connection-loss-client-stream-tail known boundary observed in soak runs.
// Core NATS is at-most-once and close-send carries no sequence number, so when
// trailing client-stream request `msg` frames are lost while open (which embeds
// the first request) and close-send still arrive, the server answers the
// received prefix and the client observes a successful response containing only
// that prefix. The proxy drop below reproduces the frame-loss mechanism
// deterministically without relying on a timing-sensitive connection cut.
//
// The test is opt-in so `go test ./...` stays independent of the repro. Run it
// with CHAOSLAB_REPRO=1.
package clientstreamtail

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/chaoslab/internal/fault"
	"github.com/chenjpu/connectnats"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func requireRepro(t *testing.T) {
	t.Helper()
	if os.Getenv("CHAOSLAB_REPRO") != "1" {
		t.Skip("set CHAOSLAB_REPRO=1 to run the client-stream tail-loss regression")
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
	t.Cleanup(srv.Shutdown)
	return srv.ClientURL()
}

type rig struct {
	client     *connect.Client
	proxy      *fault.Proxy
	spec       connect.Spec
	received   *atomic.Int32
	assembled  *lockedBytes
	milestones *milestoneLog
}

type lockedBytes struct {
	mu  sync.Mutex
	buf []byte
}

func (b *lockedBytes) append(v []byte) {
	b.mu.Lock()
	b.buf = append(b.buf, v...)
	b.mu.Unlock()
}

func (b *lockedBytes) value() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return string(b.buf)
}

type milestoneLog struct {
	mu   sync.Mutex
	seen map[fault.Milestone]int
}

func (m *milestoneLog) record(event fault.MilestoneEvent) {
	m.mu.Lock()
	if m.seen == nil {
		m.seen = make(map[fault.Milestone]int)
	}
	m.seen[event.Name]++
	m.mu.Unlock()
}

func (m *milestoneLog) count(name fault.Milestone) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.seen[name]
}

func newRig(t *testing.T, rules []fault.FrameFault) *rig {
	t.Helper()
	url := startNATS(t)
	proxy, err := fault.NewProxy("client-stream-tail", url, 1)
	if err != nil {
		t.Fatalf("new proxy: %v", err)
	}
	t.Cleanup(proxy.Close)
	proxy.SetFrameFaults(rules)
	milestones := &milestoneLog{}
	proxy.SetMilestoneHandler(milestones.record)

	mountConn, err := nats.Connect(url)
	if err != nil {
		t.Fatalf("connect mount nats: %v", err)
	}
	t.Cleanup(mountConn.Close)
	clientConn, err := nats.Connect(proxy.URL())
	if err != nil {
		t.Fatalf("connect client nats: %v", err)
	}
	t.Cleanup(clientConn.Close)

	transport, err := connectnats.NewTransport(clientConn)
	if err != nil {
		t.Fatalf("new transport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })

	spec := connect.Spec{Procedure: "/svc/X/Collect", StreamType: connect.StreamTypeClient}
	received := &atomic.Int32{}
	assembled := &lockedBytes{}
	srv := connect.NewServer()
	srv.Register(connect.Method{
		Spec: spec,
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			for {
				var req wrapperspb.BytesValue
				err := stream.Receive(&req)
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					return err
				}
				received.Add(1)
				assembled.append(req.Value)
			}
			return stream.Send(&wrapperspb.BytesValue{Value: append([]byte(nil), []byte(assembled.value())...)})
		},
	})
	if _, err := connectnats.Mount(mountConn, srv); err != nil {
		t.Fatalf("mount: %v", err)
	}
	return &rig{
		client:     connect.NewClient(transport),
		proxy:      proxy,
		spec:       spec,
		received:   received,
		assembled:  assembled,
		milestones: milestones,
	}
}

func (r *rig) run(t *testing.T, parts ...string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := r.client.CallClientStream(ctx, r.spec)
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	for _, part := range parts {
		if err := stream.Send(&wrapperspb.BytesValue{Value: []byte(part)}); err != nil {
			t.Fatalf("Send(%q): %v", part, err)
		}
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	var res wrapperspb.BytesValue
	if err := stream.Receive(&res); err != nil {
		t.Fatalf("Receive response: %v", err)
	}
	var extra wrapperspb.BytesValue
	if err := stream.Receive(&extra); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive after response = %v, want io.EOF", err)
	}
	return string(res.Value), nil
}

func TestClientStreamTailDropReturnsPrefixSuccess(t *testing.T) {
	requireRepro(t)

	t.Run("control", func(t *testing.T) {
		r := newRig(t, nil)
		got, err := r.run(t, "a", "b", "c", "d")
		if err != nil {
			t.Fatalf("run: %v", err)
		}
		if got != "abcd" {
			t.Fatalf("response = %q, want abcd", got)
		}
		if n := r.received.Load(); n != 4 {
			t.Fatalf("server received %d requests, want 4", n)
		}
	})

	t.Run("trailing-msg-dropped", func(t *testing.T) {
		r := newRig(t, []fault.FrameFault{{
			Action:     fault.FrameDrop,
			Direction:  fault.ClientToServer,
			Frames:     []string{"msg"},
			Procedures: []string{"/svc/X/Collect"},
			Count:      3,
		}})
		got, err := r.run(t, "a", "b", "c", "d")
		if err != nil {
			t.Fatalf("run: %v", err)
		}
		if got != "a" {
			t.Fatalf("response = %q, want prefix %q after trailing msg frames are dropped", got, "a")
		}
		if n := r.received.Load(); n != 1 {
			t.Fatalf("server received %d requests, want only the open-embedded prefix (1)", n)
		}
		if r.milestones.count(fault.MilestoneOpen) == 0 {
			t.Fatalf("proxy did not observe open: %+v", r.milestones)
		}
		if r.milestones.count(fault.MilestoneCloseSend) != 1 {
			t.Fatalf("proxy observed close-send %d times, want 1", r.milestones.count(fault.MilestoneCloseSend))
		}
		// The client cannot distinguish tail truncation from a genuine
		// successful prefix response because close-send carries no sequence
		// field; this is the at-most-once known boundary.
		if fmt.Sprintf("%s:%s", got, r.assembled.value()) != "a:a" {
			t.Fatalf("server/client prefix mismatch: client=%q server=%q", got, r.assembled.value())
		}
	})
}
