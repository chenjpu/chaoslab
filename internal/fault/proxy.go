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

// Package fault contains the local fault injectors: a loopback TCP proxy for
// link faults and a managed nats-server process for lifecycle faults.
package fault

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/chenjpu/chaoslab/internal/rng"
)

// Proxy is a loopback TCP proxy in front of a NATS server. It can add latency,
// jitter, a bandwidth cap, and hard connection cuts. A cut closes every live
// connection and refuses new ones until Restore, which looks like a network
// partition to both nats.go peers while the NATS server itself keeps running.
type Proxy struct {
	name     string
	upstream string
	listener net.Listener
	done     chan struct{}
	wg       sync.WaitGroup

	mu        sync.Mutex
	delayC2S  time.Duration // client -> upstream server
	delayS2C  time.Duration // upstream server -> client
	jitter    time.Duration
	rate      int64 // bytes per second per direction; zero is unlimited
	cut       bool
	closed    bool
	conns     map[net.Conn]struct{}
	rand      *rng.RNG
	accepts   int64
	cuts      int64
	rejected  int64
	bytes     int64
	active    int64
	dialFails int64
}

// Direction identifies one half of a proxied TCP connection.
type Direction uint8

const (
	// ClientToServer is traffic from the proxied client to the NATS server.
	ClientToServer Direction = iota
	// ServerToClient is traffic from the NATS server back to the proxied client.
	ServerToClient
)

// NewProxy starts a proxy in front of targetURL and returns once it accepts.
func NewProxy(name, targetURL string, seed uint64) (*Proxy, error) {
	parsed, err := url.Parse(targetURL)
	if err != nil {
		return nil, fmt.Errorf("proxy %s: parse target %q: %w", name, targetURL, err)
	}
	if parsed.Host == "" {
		return nil, fmt.Errorf("proxy %s: target %q has no host", name, targetURL)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("proxy %s: listen: %w", name, err)
	}
	p := &Proxy{
		name:     name,
		upstream: parsed.Host,
		listener: listener,
		done:     make(chan struct{}),
		conns:    make(map[net.Conn]struct{}),
		rand:     rng.New(seed),
	}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		p.accept()
	}()
	return p, nil
}

// URL returns the nats:// URL that reaches this proxy.
func (p *Proxy) URL() string {
	return "nats://" + p.listener.Addr().String()
}

// SetLatency sets the base one-way delay applied to each forwarded chunk in
// both directions.
func (p *Proxy) SetLatency(delay time.Duration) {
	p.SetDirectionalLatency(delay, delay)
}

// SetDirectionalLatency sets the base one-way delay for client->server and
// server->client chunks independently. A zero value leaves that direction
// undelayed; jitter is only added to a direction with a non-zero base delay.
func (p *Proxy) SetDirectionalLatency(clientToServer, serverToClient time.Duration) {
	p.mu.Lock()
	p.delayC2S = clientToServer
	p.delayS2C = serverToClient
	p.mu.Unlock()
}

// SetJitter sets extra per-chunk delay in [0, jitter]. The proxy's seeded RNG
// chooses the value so one seed produces the same delay pattern. Jitter only
// applies to a direction whose base latency is non-zero.
func (p *Proxy) SetJitter(jitter time.Duration) {
	p.mu.Lock()
	p.jitter = jitter
	p.mu.Unlock()
}

// SetRateLimit caps each direction of every connection at bytesPerSecond.
// Zero disables the cap.
func (p *Proxy) SetRateLimit(bytesPerSecond int64) {
	p.mu.Lock()
	p.rate = bytesPerSecond
	p.mu.Unlock()
}

// ResetLink clears both directional latencies, jitter, and the bandwidth cap.
func (p *Proxy) ResetLink() {
	p.mu.Lock()
	p.delayC2S = 0
	p.delayS2C = 0
	p.jitter = 0
	p.rate = 0
	p.mu.Unlock()
}

// Cut closes every live connection and refuses new ones until Restore.
func (p *Proxy) Cut() {
	p.mu.Lock()
	p.cut = true
	p.cuts++
	live := make([]net.Conn, 0, len(p.conns))
	for conn := range p.conns {
		live = append(live, conn)
	}
	p.mu.Unlock()
	for _, conn := range live {
		_ = conn.Close()
	}
}

// Restore accepts connections again. Connections cut earlier are gone; nats.go
// reconnects on its own.
func (p *Proxy) Restore() {
	p.mu.Lock()
	p.cut = false
	p.mu.Unlock()
}

// Close stops the proxy, closes every live connection, and waits for all
// goroutines to return. It is idempotent.
func (p *Proxy) Close() {
	p.mu.Lock()
	first := !p.closed
	p.closed = true
	if first {
		close(p.done)
	}
	live := make([]net.Conn, 0, len(p.conns))
	for conn := range p.conns {
		live = append(live, conn)
	}
	p.mu.Unlock()
	_ = p.listener.Close()
	for _, conn := range live {
		_ = conn.Close()
	}
	p.wg.Wait()
}

// Stats reports proxy counters for the run report.
type Stats struct {
	Name      string `json:"name"`
	Accepts   int64  `json:"accepts"`
	Cuts      int64  `json:"cuts"`
	Rejected  int64  `json:"rejected"`
	Bytes     int64  `json:"bytes"`
	Active    int64  `json:"active"`
	DialFails int64  `json:"dial_fails"`
}

// Stats snapshots the counters.
func (p *Proxy) Stats() Stats {
	return Stats{
		Name:      p.name,
		Accepts:   atomic.LoadInt64(&p.accepts),
		Cuts:      atomic.LoadInt64(&p.cuts),
		Rejected:  atomic.LoadInt64(&p.rejected),
		Bytes:     atomic.LoadInt64(&p.bytes),
		Active:    atomic.LoadInt64(&p.active),
		DialFails: atomic.LoadInt64(&p.dialFails),
	}
}

func (p *Proxy) accept() {
	for {
		conn, err := p.listener.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		stop := p.cut || p.closed
		if !stop {
			p.conns[conn] = struct{}{}
		}
		p.mu.Unlock()
		if stop {
			atomic.AddInt64(&p.rejected, 1)
			_ = conn.Close()
			continue
		}
		atomic.AddInt64(&p.accepts, 1)
		p.wg.Add(1)
		go func(client net.Conn) {
			defer p.wg.Done()
			p.handle(client)
		}(conn)
	}
}

func (p *Proxy) handle(client net.Conn) {
	defer p.closeConn(client)
	upstream, err := (&net.Dialer{Timeout: 2 * time.Second}).DialContext(context.Background(), "tcp", p.upstream)
	if err != nil {
		atomic.AddInt64(&p.dialFails, 1)
		return
	}
	p.mu.Lock()
	stop := p.cut || p.closed
	if !stop {
		p.conns[upstream] = struct{}{}
	}
	p.mu.Unlock()
	if stop {
		atomic.AddInt64(&p.rejected, 1)
		_ = upstream.Close()
		return
	}
	atomic.AddInt64(&p.active, 1)
	defer func() {
		atomic.AddInt64(&p.active, -1)
		p.closeConn(upstream)
	}()
	done := make(chan struct{})
	go func() {
		p.pipe(upstream, client, ClientToServer)
		_ = client.Close()
		_ = upstream.Close()
		close(done)
	}()
	p.pipe(client, upstream, ServerToClient)
	_ = client.Close()
	_ = upstream.Close()
	<-done
}

func (p *Proxy) closeConn(conn net.Conn) {
	p.mu.Lock()
	delete(p.conns, conn)
	p.mu.Unlock()
	_ = conn.Close()
}

func (p *Proxy) wait(extra time.Duration) bool {
	if extra <= 0 {
		return true
	}
	timer := time.NewTimer(extra)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-p.done:
		return false
	}
}

func (p *Proxy) pipe(dst, src net.Conn, direction Direction) {
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			p.mu.Lock()
			delay, jitter, rate := p.delayC2S, p.jitter, p.rate
			if direction == ServerToClient {
				delay = p.delayS2C
			}
			var extra time.Duration
			if delay > 0 && jitter > 0 {
				extra = time.Duration(p.rand.Uint64() % uint64(jitter))
			}
			p.mu.Unlock()
			if !p.wait(delay + extra) {
				return
			}
			chunk := buf[:n]
			for len(chunk) > 0 {
				written, writeErr := dst.Write(chunk)
				if written > 0 {
					atomic.AddInt64(&p.bytes, int64(written))
					if rate > 0 {
						// One pause per chunk, not per byte: the chunk is
						// already in the kernel buffer, and the next read
						// waits for the link's share of time to pass.
						pause := time.Duration(int64(written) * int64(time.Second) / rate)
						if !p.wait(pause) {
							return
						}
					}
				}
				if writeErr != nil {
					return
				}
				chunk = chunk[written:]
			}
		}
		if err != nil {
			return
		}
	}
}
