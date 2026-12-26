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
	"io"
	"net"
	"testing"
	"time"
)

func startEcho(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen echo: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_, _ = io.Copy(c, c)
			}(conn)
		}
	}()
	return ln.Addr().String()
}

func echoThrough(t *testing.T, addr string) (string, time.Duration, error) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return "", 0, err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	start := time.Now()
	if _, err := conn.Write([]byte("ping")); err != nil {
		return "", 0, err
	}
	buf := make([]byte, 4)
	if _, err := io.ReadFull(conn, buf); err != nil {
		return "", 0, err
	}
	return string(buf), time.Since(start), nil
}

func TestProxyDelayAndRestoreLink(t *testing.T) {
	upstream := startEcho(t)
	p, err := NewProxy("delay-test", "nats://"+upstream, 7)
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	t.Cleanup(p.Close)

	if got, elapsed, err := echoThrough(t, p.URL()[len("nats://"):]); err != nil || got != "ping" {
		t.Fatalf("baseline echo = %q in %v, err=%v", got, elapsed, err)
	}

	p.SetLatency(50 * time.Millisecond)
	p.SetJitter(10 * time.Millisecond)
	got, delayed, err := echoThrough(t, p.URL()[len("nats://"):])
	if err != nil || got != "ping" {
		t.Fatalf("delayed echo = %q, err=%v", got, err)
	}
	// Delay applies one way per chunk, and the echo traverses both pipes.
	if delayed < 80*time.Millisecond {
		t.Fatalf("delayed echo took %v, want at least 80ms", delayed)
	}
	p.ResetLink()
	_, fast, err := echoThrough(t, p.URL()[len("nats://"):])
	if err != nil {
		t.Fatalf("reset echo: %v", err)
	}
	if fast >= 80*time.Millisecond {
		t.Fatalf("echo after ResetLink took %v, still delayed", fast)
	}
}

func TestProxyCutRejectsAndRestoreRecovers(t *testing.T) {
	upstream := startEcho(t)
	p, err := NewProxy("cut-test", "nats://"+upstream, 3)
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	t.Cleanup(p.Close)
	addr := p.URL()[len("nats://"):]

	live, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer live.Close()
	if _, err := live.Write([]byte("x")); err != nil {
		t.Fatalf("write before cut: %v", err)
	}
	one := make([]byte, 1)
	if _, err := io.ReadFull(live, one); err != nil {
		t.Fatalf("read before cut: %v", err)
	}

	p.Cut()
	_ = live.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := live.Read(one); err == nil {
		t.Fatal("existing connection still readable after Cut")
	}

	if _, _, err := echoThrough(t, addr); err == nil {
		t.Fatal("new connection succeeded while cut")
	}
	if stats := p.Stats(); stats.Cuts != 1 || stats.Rejected == 0 {
		t.Fatalf("stats after cut = %+v", stats)
	}

	p.Restore()
	if got, _, err := echoThrough(t, addr); err != nil || got != "ping" {
		t.Fatalf("echo after Restore = %q, err=%v", got, err)
	}
}
