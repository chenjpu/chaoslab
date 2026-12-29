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
	"bytes"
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

	mu               sync.Mutex
	delayC2S         time.Duration // client -> upstream server
	delayS2C         time.Duration // upstream server -> client
	jitter           time.Duration
	rate             int64 // bytes per second per direction; zero is unlimited
	frameRules       []frameRule
	headerlessInfo   bool
	milestoneHandler func(MilestoneEvent)
	milestones       map[string]map[Milestone]time.Time
	cut              bool
	closed           bool
	conns            map[net.Conn]struct{}
	rand             *rng.RNG
	accepts          int64
	cuts             int64
	rejected         int64
	bytes            int64
	active           int64
	dialFails        int64
	trackLifecycle   atomic.Bool
}

// Direction identifies one half of a proxied TCP connection.
type Direction uint8

const (
	// ClientToServer is traffic from the proxied client to the NATS server.
	ClientToServer Direction = iota
	// ServerToClient is traffic from the NATS server back to the proxied client.
	ServerToClient
	// DirectionBoth matches either direction in a FrameFault rule.
	DirectionBoth
)

// String returns the short direction name used in rules and events.
func (d Direction) String() string {
	switch d {
	case ClientToServer:
		return "c2s"
	case ServerToClient:
		return "s2c"
	case DirectionBoth:
		return "both"
	default:
		return fmt.Sprintf("direction(%d)", uint8(d))
	}
}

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
		name:       name,
		upstream:   parsed.Host,
		listener:   listener,
		done:       make(chan struct{}),
		conns:      make(map[net.Conn]struct{}),
		milestones: make(map[string]map[Milestone]time.Time),
		rand:       rng.New(seed),
	}
	p.trackLifecycle.Store(true)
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

// SetFrameFaults replaces the ordered frame-level fault rules. Rules are
// matched against Connect-Frame values in NATS messages; the first rule that
// matches a unit applies. Count limits matches; zero means unlimited.
func (p *Proxy) SetFrameFaults(rules []FrameFault) {
	p.mu.Lock()
	p.frameRules = make([]frameRule, 0, len(rules))
	for _, rule := range rules {
		rule.Frames = append([]string(nil), rule.Frames...)
		rule.Procedures = append([]string(nil), rule.Procedures...)
		rule.Methods = append([]string(nil), rule.Methods...)
		rule.Streams = append([]string(nil), rule.Streams...)
		rule.SetHeaders = copyHeaderValues(rule.SetHeaders)
		rule.AppendHeaders = copyHeaderSingles(rule.AppendHeaders)
		rule.RemoveHeaders = append([]string(nil), rule.RemoveHeaders...)
		rule.Payload = append([]byte(nil), rule.Payload...)
		remaining := int64(-1)
		if rule.Count > 0 {
			remaining = rule.Count
		}
		p.frameRules = append(p.frameRules, frameRule{fault: rule, remaining: remaining})
	}
	p.mu.Unlock()
}

// ClearFrameFaults removes all frame-level fault rules.
func (p *Proxy) ClearFrameFaults() {
	p.mu.Lock()
	p.frameRules = nil
	p.mu.Unlock()
}

// SetHeaderlessInfo makes new client connections receive an INFO line whose
// headers field is false. Existing connections keep the capability they
// negotiated, so a scenario can create one header-less client on demand.
func (p *Proxy) SetHeaderlessInfo(enabled bool) {
	p.mu.Lock()
	p.headerlessInfo = enabled
	p.mu.Unlock()
}

func (p *Proxy) infoHeaderless() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.headerlessInfo
}

// SetTrackLifecycle enables or disables per-stream lifecycle correlation in
// the proxy. Long runs without frame faults or cancel assertions can disable
// it so the proxy does not retain per-stream maps for the whole run.
func (p *Proxy) SetTrackLifecycle(enabled bool) {
	p.trackLifecycle.Store(enabled)
}

// SetMilestoneHandler installs an optional callback for lifecycle milestones
// observed on proxied connections. The callback runs on the proxy pipe
// goroutine and should return quickly; pass nil to clear it.
func (p *Proxy) SetMilestoneHandler(handler func(MilestoneEvent)) {
	p.mu.Lock()
	p.milestoneHandler = handler
	p.mu.Unlock()
}

func (p *Proxy) milestoneCallback() func(MilestoneEvent) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.milestoneHandler
}

// recordMilestone retains the first observation of a lifecycle milestone for
// streamToken so the oracle can check cancel publication after teardown.
func (p *Proxy) recordMilestone(event MilestoneEvent) {
	if event.Stream == "" || event.Name == "" {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	seen := p.milestones[event.Stream]
	if seen == nil {
		seen = make(map[Milestone]time.Time)
		p.milestones[event.Stream] = seen
	}
	if _, exists := seen[event.Name]; !exists {
		seen[event.Name] = event.At
	}
}

// Milestone reports when the proxy first observed milestone for streamToken.
func (p *Proxy) Milestone(streamToken string, milestone Milestone) (time.Time, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	seen := p.milestones[streamToken]
	if seen == nil {
		return time.Time{}, false
	}
	at, ok := seen[milestone]
	return at, ok
}

// HasMilestone reports whether the proxy observed milestone for streamToken.
func (p *Proxy) HasMilestone(streamToken string, milestone Milestone) bool {
	_, ok := p.Milestone(streamToken, milestone)
	return ok
}

// ClearMilestones releases the retained per-stream lifecycle table after the
// oracle has consumed it. Long runs create one entry per stream; keeping them
// until process exit would be charged to the harness's final heap snapshot.
func (p *Proxy) ClearMilestones() {
	p.mu.Lock()
	p.milestones = make(map[string]map[Milestone]time.Time)
	p.mu.Unlock()
}

// takeFrameFault consumes one match from the first applicable rule.
func (p *Proxy) takeFrameFault(unit wireUnit, direction Direction, state *connState) (FrameFault, bool) {
	if !unit.hasFrame {
		return FrameFault{}, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := range p.frameRules {
		rule := &p.frameRules[i]
		if !rule.fault.PerStreamCount && rule.remaining == 0 {
			continue
		}
		if rule.fault.Direction != DirectionBoth && rule.fault.Direction != direction {
			continue
		}
		if !frameMatches(rule.fault.Frames, unit.frame) {
			continue
		}
		if !filterMatches(rule.fault.Procedures, unit.procedure) ||
			!filterMatches(rule.fault.Methods, unit.method) ||
			!filterMatches(rule.fault.Streams, unit.stream) {
			continue
		}
		if rule.fault.ArmAt != "" && !state.hasMilestone(unit.stream, rule.fault.ArmAt) {
			continue
		}
		if rule.fault.PerStreamCount && rule.fault.Count > 0 {
			if rule.streamRemaining == nil {
				rule.streamRemaining = make(map[string]int64)
			}
			remaining, seen := rule.streamRemaining[unit.stream]
			if !seen {
				remaining = rule.fault.Count
			}
			if remaining <= 0 {
				continue
			}
			rule.streamRemaining[unit.stream] = remaining - 1
		} else if rule.remaining > 0 {
			rule.remaining--
		}
		return rule.fault, true
	}
	return FrameFault{}, false
}

func (p *Proxy) linkDelay(direction Direction) time.Duration {
	p.mu.Lock()
	delay, jitter := p.delayC2S, p.jitter
	if direction == ServerToClient {
		delay = p.delayS2C
	}
	var extra time.Duration
	if delay > 0 && jitter > 0 {
		extra = time.Duration(p.rand.Uint64() % uint64(jitter))
	}
	p.mu.Unlock()
	return delay + extra
}

func (p *Proxy) rateLimit() int64 {
	p.mu.Lock()
	rate := p.rate
	p.mu.Unlock()
	return rate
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
	state := newConnState()
	done := make(chan struct{})
	go func() {
		p.pipe(upstream, client, ClientToServer, state)
		_ = client.Close()
		_ = upstream.Close()
		close(done)
	}()
	p.pipe(client, upstream, ServerToClient, state)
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

// pipe forwards one direction of a proxied connection. It parses NATS units so
// frame-level rules can delay, drop, duplicate, reorder, or split matched
// Connect frames; non-NATS traffic passes through unchanged.
func (p *Proxy) pipe(dst, src net.Conn, direction Direction, state *connState) {
	readBuf := make([]byte, 32<<10)
	var pending []byte
	var held []byte

	flushHeld := func() error {
		if held == nil {
			return nil
		}
		err := p.writeUnit(dst, held, direction)
		held = nil
		return err
	}

	handleUnit := func(raw []byte, unit wireUnit) error {
		if direction == ServerToClient && bytes.HasPrefix(raw, []byte("INFO ")) && p.infoHeaderless() {
			if rewritten, err := rewriteInfoWithoutHeaders(raw); err == nil {
				raw = rewritten
			}
		}
		rule, matched := p.takeFrameFault(unit, direction, state)
		if !matched {
			if err := p.writeUnit(dst, raw, direction); err != nil {
				return err
			}
			return flushHeld()
		}
		switch rule.Action {
		case FrameDrop:
			return flushHeld()
		case FrameReorder:
			if err := flushHeld(); err != nil {
				return err
			}
			held = append([]byte(nil), raw...)
			return nil
		case FrameDuplicate:
			if err := p.writeUnit(dst, raw, direction); err != nil {
				return err
			}
			if err := p.writeUnit(dst, raw, direction); err != nil {
				return err
			}
		case FrameDelay:
			if !p.wait(p.linkDelay(direction) + rule.Delay) {
				return net.ErrClosed
			}
			if err := p.writeRaw(dst, raw); err != nil {
				return err
			}
		case FramePartial:
			if !p.wait(p.linkDelay(direction)) {
				return net.ErrClosed
			}
			if err := p.writePartial(dst, raw, rule); err != nil {
				return err
			}
		case FrameMutate:
			mutated, err := mutateWireUnit(raw, rule)
			if err != nil {
				return err
			}
			if !p.wait(p.linkDelay(direction)) {
				return net.ErrClosed
			}
			if err := p.writeRaw(dst, mutated); err != nil {
				return err
			}
		default:
			if err := p.writeUnit(dst, raw, direction); err != nil {
				return err
			}
		}
		return flushHeld()
	}

	for {
		n, err := src.Read(readBuf)
		if n > 0 {
			pending = append(pending, readBuf[:n]...)
			for len(pending) > 0 {
				unit, consumed, status := parseWireUnit(pending)
				switch status {
				case wireIncomplete:
					// Wait for the rest of the NATS unit.
				case wirePassthrough:
					if err := flushHeld(); err != nil {
						return
					}
					if !p.wait(p.linkDelay(direction)) {
						return
					}
					if err := p.writeRaw(dst, pending); err != nil {
						return
					}
					pending = pending[:0]
				case wireComplete:
					if p.trackLifecycle.Load() && (unit.hasFrame || unit.procedure != "") {
						if event, observed := state.enrich(&unit, direction); observed {
							p.recordMilestone(event)
							if handler := p.milestoneCallback(); handler != nil {
								handler(event)
							}
						}
					}
					raw := pending[:consumed]
					if err := handleUnit(raw, unit); err != nil {
						return
					}
					pending = pending[consumed:]
				}
				if status != wireComplete {
					break
				}
			}
		}
		if err != nil {
			if len(pending) > 0 {
				_ = p.writeRaw(dst, pending)
			}
			_ = flushHeld()
			return
		}
	}
}

// writeUnit applies the link latency and bandwidth cap to one raw unit.
func (p *Proxy) writeUnit(dst net.Conn, raw []byte, direction Direction) error {
	if !p.wait(p.linkDelay(direction)) {
		return net.ErrClosed
	}
	return p.writeRaw(dst, raw)
}

// writeRaw writes all bytes and accounts for the configured bandwidth cap.
func (p *Proxy) writeRaw(dst net.Conn, data []byte) error {
	rate := p.rateLimit()
	for len(data) > 0 {
		written, err := dst.Write(data)
		if written > 0 {
			atomic.AddInt64(&p.bytes, int64(written))
			if rate > 0 {
				pause := time.Duration(int64(written) * int64(time.Second) / rate)
				if !p.wait(pause) {
					return net.ErrClosed
				}
			}
		}
		if err != nil {
			return err
		}
		if written == 0 {
			return net.ErrClosed
		}
		data = data[written:]
	}
	return nil
}

// writePartial writes one matched unit in chunks, waiting Delay between chunks.
func (p *Proxy) writePartial(dst net.Conn, data []byte, rule FrameFault) error {
	chunkSize := rule.ChunkSize
	if chunkSize <= 0 {
		chunkSize = len(data) / 2
		if chunkSize < 1 {
			chunkSize = 1
		}
	}
	for len(data) > 0 {
		size := chunkSize
		if size > len(data) {
			size = len(data)
		}
		if err := p.writeRaw(dst, data[:size]); err != nil {
			return err
		}
		data = data[size:]
		if len(data) > 0 && rule.Delay > 0 && !p.wait(rule.Delay) {
			return net.ErrClosed
		}
	}
	return nil
}
