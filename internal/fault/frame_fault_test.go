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

package fault

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"
)

func startCaptureServer(t *testing.T) (string, <-chan net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen capture server: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		accepted <- conn
	}()
	return ln.Addr().String(), accepted
}

func newFrameFaultRig(t *testing.T) (*Proxy, net.Conn, net.Conn) {
	t.Helper()
	upstream, accepted := startCaptureServer(t)
	p, err := NewProxy("frame-fault-test", "nats://"+upstream, 13)
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	t.Cleanup(p.Close)
	client, err := net.DialTimeout("tcp", p.URL()[len("nats://"):], time.Second)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	var server net.Conn
	select {
	case server = <-accepted:
		t.Cleanup(func() { _ = server.Close() })
	case <-time.After(2 * time.Second):
		t.Fatal("upstream server did not accept proxied connection")
	}
	return p, client, server
}

func readExact(t *testing.T, conn net.Conn, n int) []byte {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	buf := make([]byte, n)
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("read %d bytes: %v", n, err)
	}
	return buf
}

func TestProxyFrameDropMatchesFrameAndDirection(t *testing.T) {
	p, client, server := newFrameFaultRig(t)
	ready := buildHPUBFrame("ready", "r")
	msg := buildHPUBFrame("msg", "m")
	p.SetFrameFaults([]FrameFault{{
		Action:    FrameDrop,
		Direction: ClientToServer,
		Frames:    []string{"ready"},
	}})

	if _, err := client.Write(append(ready, msg...)); err != nil {
		t.Fatalf("write client frames: %v", err)
	}
	if got := readExact(t, server, len(msg)); !bytes.Equal(got, msg) {
		t.Fatalf("server got %q, want only msg %q", got, msg)
	}
	// Same frame in the other direction is not matched by a C2S rule.
	if _, err := server.Write(ready); err != nil {
		t.Fatalf("write server ready: %v", err)
	}
	if got := readExact(t, client, len(ready)); !bytes.Equal(got, ready) {
		t.Fatalf("client got %q, want ready %q", got, ready)
	}
}

func TestProxyFrameDuplicateHonorsCount(t *testing.T) {
	p, client, server := newFrameFaultRig(t)
	first := buildHPUBFrame("ready", "one")
	second := buildHPUBFrame("ready", "two")
	p.SetFrameFaults([]FrameFault{{
		Action:    FrameDuplicate,
		Direction: ClientToServer,
		Frames:    []string{"ready"},
		Count:     1,
	}})

	if _, err := client.Write(append(first, second...)); err != nil {
		t.Fatalf("write frames: %v", err)
	}
	want := append(append(append([]byte(nil), first...), first...), second...)
	if got := readExact(t, server, len(want)); !bytes.Equal(got, want) {
		t.Fatalf("duplicated stream mismatch: got %q want %q", got, want)
	}
}

func TestProxyFrameDelay(t *testing.T) {
	p, client, server := newFrameFaultRig(t)
	ready := buildHPUBFrame("ready", "delayed")
	const delay = 150 * time.Millisecond
	p.SetFrameFaults([]FrameFault{{
		Action:    FrameDelay,
		Direction: ClientToServer,
		Frames:    []string{"ready"},
		Delay:     delay,
	}})

	start := time.Now()
	if _, err := client.Write(ready); err != nil {
		t.Fatalf("write ready: %v", err)
	}
	got := readExact(t, server, len(ready))
	elapsed := time.Since(start)
	if !bytes.Equal(got, ready) {
		t.Fatalf("server got %q, want %q", got, ready)
	}
	if elapsed < 100*time.Millisecond {
		t.Fatalf("delayed frame arrived after %v, want >= 100ms", elapsed)
	}
}

func TestProxyFramePartialChunks(t *testing.T) {
	p, client, server := newFrameFaultRig(t)
	ready := buildHPUBFrame("ready", "partial")
	const delay = 150 * time.Millisecond
	p.SetFrameFaults([]FrameFault{{
		Action:    FramePartial,
		Direction: ClientToServer,
		Frames:    []string{"ready"},
		Delay:     delay,
	}})

	start := time.Now()
	if _, err := client.Write(ready); err != nil {
		t.Fatalf("write ready: %v", err)
	}
	first := len(ready) / 2
	head := readExact(t, server, first)
	headElapsed := time.Since(start)
	tail := readExact(t, server, len(ready)-first)
	totalElapsed := time.Since(start)
	if !bytes.Equal(head, ready[:first]) || !bytes.Equal(tail, ready[first:]) {
		t.Fatalf("split bytes mismatch: head=%q tail=%q", head, tail)
	}
	if headElapsed >= 100*time.Millisecond {
		t.Fatalf("first chunk took %v, want immediate delivery", headElapsed)
	}
	if totalElapsed < 100*time.Millisecond {
		t.Fatalf("split frame completed after %v, want >= 100ms", totalElapsed)
	}
}

func TestProxyFrameMutateRewritesHeadersAndPayload(t *testing.T) {
	p, client, server := newFrameFaultRig(t)
	input := buildFrame("HPUB", "test.subject", "", []headerField{
		{key: "Connect-Frame", value: "msg"},
		{key: "Connect-Seq", value: "1"},
		{key: "X-Remove", value: "bye"},
	}, "old")
	want := buildFrame("HPUB", "test.subject", "", []headerField{
		{key: "Connect-Frame", value: "msg"},
		{key: "Connect-Seq", value: "7"},
		{key: "X-Added", value: "yes"},
	}, "new")
	p.SetFrameFaults([]FrameFault{{
		Action:         FrameMutate,
		Direction:      ClientToServer,
		Frames:         []string{"msg"},
		SetHeaders:     map[string][]string{"Connect-Seq": {"7"}},
		AppendHeaders:  map[string]string{"X-Added": "yes"},
		RemoveHeaders:  []string{"X-Remove"},
		ReplacePayload: true,
		Payload:        []byte("new"),
	}})
	if _, err := client.Write(input); err != nil {
		t.Fatalf("write input: %v", err)
	}
	if got := readExact(t, server, len(want)); !bytes.Equal(got, want) {
		t.Fatalf("mutated frame = %q, want %q", got, want)
	}
}

func TestProxyPerStreamCountResetsForEachStream(t *testing.T) {
	p, client, server := newFrameFaultRig(t)
	firstA := buildFrame("HPUB", "test.subject", "", []headerField{
		{key: "Connect-Frame", value: "msg"},
		{key: "Connect-Stream", value: "stream-a"},
	}, "a1")
	firstB := buildFrame("HPUB", "test.subject", "", []headerField{
		{key: "Connect-Frame", value: "msg"},
		{key: "Connect-Stream", value: "stream-b"},
	}, "b1")
	secondA := buildFrame("HPUB", "test.subject", "", []headerField{
		{key: "Connect-Frame", value: "msg"},
		{key: "Connect-Stream", value: "stream-a"},
	}, "a2")
	secondB := buildFrame("HPUB", "test.subject", "", []headerField{
		{key: "Connect-Frame", value: "msg"},
		{key: "Connect-Stream", value: "stream-b"},
	}, "b2")
	p.SetFrameFaults([]FrameFault{{
		Action:         FrameDrop,
		Direction:      ClientToServer,
		Frames:         []string{"msg"},
		Count:          1,
		PerStreamCount: true,
	}})
	wire := append(append(append(append([]byte(nil), firstA...), secondA...), firstB...), secondB...)
	if _, err := client.Write(wire); err != nil {
		t.Fatalf("write frames: %v", err)
	}
	want := append(append([]byte(nil), secondA...), secondB...)
	if got := readExact(t, server, len(want)); !bytes.Equal(got, want) {
		t.Fatalf("per-stream drop = %q, want %q", got, want)
	}
}

func TestProxyFrameReorderSwapsWithNextUnit(t *testing.T) {
	p, client, server := newFrameFaultRig(t)
	ready := buildHPUBFrame("ready", "r")
	msg := buildHPUBFrame("msg", "m")
	p.SetFrameFaults([]FrameFault{{
		Action:    FrameReorder,
		Direction: ClientToServer,
		Frames:    []string{"ready"},
	}})

	if _, err := client.Write(append(ready, msg...)); err != nil {
		t.Fatalf("write frames: %v", err)
	}
	want := append(append([]byte(nil), msg...), ready...)
	if got := readExact(t, server, len(want)); !bytes.Equal(got, want) {
		t.Fatalf("reordered stream mismatch: got %q want %q", got, want)
	}
}

func TestProxyClearFrameFaultsRestoresFrames(t *testing.T) {
	p, client, server := newFrameFaultRig(t)
	ready := buildHPUBFrame("ready", "clear")
	p.SetFrameFaults([]FrameFault{{
		Action:    FrameDrop,
		Direction: ClientToServer,
		Frames:    []string{"ready"},
	}})
	p.ClearFrameFaults()
	if _, err := client.Write(ready); err != nil {
		t.Fatalf("write ready: %v", err)
	}
	if got := readExact(t, server, len(ready)); !bytes.Equal(got, ready) {
		t.Fatalf("server got %q, want %q", got, ready)
	}
}
