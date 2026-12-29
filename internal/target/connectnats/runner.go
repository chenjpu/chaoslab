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

package connectnats

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats"
	"github.com/nats-io/nats.go"

	"github.com/chenjpu/chaoslab/internal/artifact"
	"github.com/chenjpu/chaoslab/internal/fault"
	"github.com/chenjpu/chaoslab/internal/model"
	"github.com/chenjpu/chaoslab/internal/rng"
)

const (
	mountPrimary = "primary"
	mountReplica = "replica"
	sideClient   = "client"

	// maxMountedCalls is intentionally above the framework default so the
	// harness does not manufacture resource exhaustion during ordinary load.
	maxMountedCalls = 4096

	// baselineMaxPayload allows heavy 1 MiB payloads plus framing. A
	// max-payload fault restarts the server with degradedMaxPayload.
	baselineMaxPayload = 8 << 20
	degradedMaxPayload = 64 << 10
	bandwidthCap       = 64 << 10
	proxyDelay         = 75 * time.Millisecond
	proxyJitter        = 50 * time.Millisecond

	quiescentHold = 150 * time.Millisecond
)

type mountState struct {
	name      string
	side      string
	service   *connectnats.Service
	serviceID []int
}

// Runner owns one chaos run: the NATS server, the proxy, the client, the
// mounted services, the ledger, and the evidence files.
type Runner struct {
	cfg     model.Config
	profile workloadProfile
	topo    *Topology
	store   *artifact.Store

	bin          string
	natsVersion  string
	targetCommit string

	natsProc     *fault.NatsProcess
	natsBaseConf string
	proxy        *fault.Proxy
	clientConn   *nats.Conn
	mountConns   map[string]*nats.Conn
	monitorConn  *nats.Conn
	clientMu     sync.RWMutex
	transport    *connectnats.Transport
	client       *connect.Client
	metrics      *MetricsRecorder
	probeWG      sync.WaitGroup

	mountsMu    sync.Mutex
	mounts      map[string]*mountState
	generations map[string]int

	phase       atomic.Value
	closing     atomic.Bool
	ledgerRows  atomic.Int64
	callsMu     sync.Mutex
	calls       []model.CallRecord
	outcomes    map[string]int
	faultSeq    atomic.Int64
	faultsMu    sync.Mutex
	activeFault map[string]int
	faults      []model.FaultWindow
	warningMu   sync.Mutex
	warnings    []string
	warningSeen map[string]struct{}
	checksMu    sync.Mutex
	checks      []model.MicroCheck

	startedAt time.Time

	serviceCount int
	earlyMetrics model.MetricsSnapshot
	lateMetrics  model.MetricsSnapshot
	handlers     *handlerTracker
	handlersEnd  model.HandlerLifecycle
}

// NewRunner builds a runner for an already resolved configuration.
func NewRunner(cfg model.Config, store *artifact.Store) *Runner {
	topo := GenerateTopology(cfg.Seed, cfg.Services)
	r := &Runner{
		cfg:          cfg,
		profile:      profiles[cfg.Level],
		topo:         topo,
		store:        store,
		mountConns:   make(map[string]*nats.Conn),
		mounts:       make(map[string]*mountState),
		generations:  make(map[string]int),
		activeFault:  make(map[string]int),
		warningSeen:  make(map[string]struct{}),
		metrics:      NewMetricsRecorder(),
		outcomes:     make(map[string]int),
		handlers:     newHandlerTracker(),
		serviceCount: len(topo.Services),
	}
	if !scenarioNeedsServerEndedCodes(cfg.Scenario) {
		r.metrics.SetRetainServerEnded(false)
	}
	r.setPhase("init")
	return r
}

func scenarioNeedsServerEndedCodes(scenario string) bool {
	switch scenario {
	case openingCancelScenario, lateFrameScenario, cancelLossScenario, restartOpeningScenario:
		return true
	default:
		return false
	}
}

func scenarioNeedsLifecycleTracking(scenario string) bool {
	switch scenario {
	case openingCancelScenario, lateFrameScenario, creditStallScenario, slowConsumerScenario, restartOpeningScenario, cancelLossScenario, protocolAdversarialScenario:
		return true
	default:
		return false
	}
}

// SetPhase records the coarse phase used in timeline events.
func (r *Runner) setPhase(phase string) {
	r.phase.Store(phase)
}

func (r *Runner) currentPhase() string {
	if value := r.phase.Load(); value != nil {
		if s, ok := value.(string); ok {
			return s
		}
	}
	return "unknown"
}

// event appends one timeline entry. It is safe to call from NATS callbacks.
func (r *Runner) event(phase, kind, message string, fields map[string]any) {
	if r == nil || r.store == nil {
		return
	}
	if phase == "" {
		phase = r.currentPhase()
	}
	r.store.Event(phase, kind, message, fields)
}

func (r *Runner) warn(msg string) {
	if msg == "" {
		return
	}
	r.warningMu.Lock()
	if _, exists := r.warningSeen[msg]; !exists {
		r.warningSeen[msg] = struct{}{}
		r.warnings = append(r.warnings, msg)
	}
	r.warningMu.Unlock()
	r.event(r.currentPhase(), "warning", msg, nil)
}

func (r *Runner) snapshotWarnings() []string {
	r.warningMu.Lock()
	defer r.warningMu.Unlock()
	return append([]string(nil), r.warnings...)
}

func (r *Runner) beginFault(kind string) {
	r.faultsMu.Lock()
	r.activeFault[kind]++
	r.faultsMu.Unlock()
}

func (r *Runner) endFault(kind string) {
	r.faultsMu.Lock()
	if r.activeFault[kind] > 0 {
		r.activeFault[kind]--
		if r.activeFault[kind] == 0 {
			delete(r.activeFault, kind)
		}
	}
	r.faultsMu.Unlock()
}

func (r *Runner) activeFaultKinds() []string {
	r.faultsMu.Lock()
	defer r.faultsMu.Unlock()
	out := make([]string, 0, len(r.activeFault))
	for kind := range r.activeFault {
		out = append(out, kind)
	}
	sort.Strings(out)
	return out
}

func (r *Runner) recordFault(win model.FaultWindow) {
	r.faultsMu.Lock()
	for _, existing := range r.faults {
		if win.StartedAt.Before(existing.EndedAt) && existing.StartedAt.Before(win.EndedAt) {
			win.OverlapWith = append(win.OverlapWith, existing.ID)
		}
	}
	sort.Strings(win.OverlapWith)
	r.faults = append(r.faults, win)
	r.faultsMu.Unlock()
	if err := r.store.AppendFault(win); err != nil {
		r.warn("artifact: append fault: " + err.Error())
	}
	if len(win.OverlapWith) > 0 {
		r.event("load", "fault-overlap", "fault window completed with overlap", map[string]any{
			"id":           win.ID,
			"kind":         win.Kind,
			"overlap_with": win.OverlapWith,
		})
	}
}

func (r *Runner) snapshotFaults() []model.FaultWindow {
	r.faultsMu.Lock()
	defer r.faultsMu.Unlock()
	out := append([]model.FaultWindow(nil), r.faults...)
	sort.SliceStable(out, func(i, j int) bool { return out[i].StartedAt.Before(out[j].StartedAt) })
	return out
}

func (r *Runner) appendCall(rec model.CallRecord) {
	r.callsMu.Lock()
	if !r.cfg.StreamLedger {
		r.calls = append(r.calls, rec)
	}
	if r.outcomes == nil {
		r.outcomes = make(map[string]int)
	}
	r.outcomes[rec.Outcome]++
	r.callsMu.Unlock()
}

func (r *Runner) snapshotCalls() []model.CallRecord {
	r.callsMu.Lock()
	defer r.callsMu.Unlock()
	return append([]model.CallRecord(nil), r.calls...)
}

func (r *Runner) snapshotOutcomes() map[string]int {
	r.callsMu.Lock()
	defer r.callsMu.Unlock()
	out := make(map[string]int, len(r.outcomes))
	for outcome, count := range r.outcomes {
		out[outcome] = count
	}
	return out
}

// streamStoredCalls reads calls.jsonl row by row so the streaming oracle path
// does not retain the full call ledger in memory.
func (r *Runner) streamStoredCalls(yield func(model.CallRecord) error) error {
	path := filepath.Join(r.store.Dir(), "calls.jsonl")
	file, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open %s: %w", path, err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var rec model.CallRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			return fmt.Errorf("decode calls.jsonl line %d: %w", lineNo, err)
		}
		if err := yield(rec); err != nil {
			return err
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read calls.jsonl: %w", err)
	}
	return nil
}

func (r *Runner) addCheck(check model.MicroCheck) {
	r.checksMu.Lock()
	r.checks = append(r.checks, check)
	r.checksMu.Unlock()
	if !check.OK {
		r.event(check.Phase, "micro-check-failed", check.Error, map[string]any{
			"service":        check.Service,
			"published_name": check.PublishedName,
			"subject":        check.Subject,
		})
	}
}

func (r *Runner) snapshotChecks() []model.MicroCheck {
	r.checksMu.Lock()
	defer r.checksMu.Unlock()
	return append([]model.MicroCheck(nil), r.checks...)
}

func allServiceIndexes(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	return out
}

// setup starts the external nats-server, the link proxy, the shared client
// transport, and both mounts.
func (r *Runner) setup(ctx context.Context) error {
	r.setPhase("setup")
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(r.cfg.ClusterURLs) > 0 {
		return r.setupCluster(ctx)
	}
	bin, err := fault.NatsServerBinary()
	if err != nil {
		return err
	}
	r.bin = bin
	r.natsVersion = natsServerVersion(bin)
	r.targetCommit = targetCommit()

	logPath := filepath.Join(r.store.Dir(), "nats-server.log")
	// Payload profiles include ~1 MiB messages; the NATS default 1 MB limit is
	// below the framed on-wire size, so the baseline server allows 8 MiB. A
	// max_payload degradation fault restarts it with a lower cap.
	serverMaxPayload := baselineMaxPayload
	if r.cfg.Scenario == protocolAdversarialScenario {
		// A small cap lets one oversized reject message trip ErrMaxPayload and
		// exercise the server's code-only end-frame downgrade without restarting
		// the broker during the run.
		serverMaxPayload = protocolAdversarialMaxPayload
	}
	confPath, err := r.writeNatsConf("nats.conf", serverMaxPayload)
	if err != nil {
		return err
	}
	if serverMaxPayload != baselineMaxPayload {
		r.event("setup", "nats-max-payload", "reduced nats-server max_payload for protocol-adversarial", map[string]any{
			"max_payload": serverMaxPayload,
		})
	}
	r.natsBaseConf = confPath
	proc, err := fault.StartNats(bin, "127.0.0.1", 0, logPath, "-c", confPath)
	if err != nil {
		return err
	}
	r.natsProc = proc
	r.event("setup", "nats-started", "external nats-server is ready", map[string]any{
		"bin":    bin,
		"url":    proc.URL(),
		"pid":    proc.Pid(),
		"log":    logPath,
		"commit": r.targetCommit,
	})

	proxy, err := fault.NewProxy("nats-link", proc.URL(), rng.SeedFor(r.cfg.Seed, "proxy"))
	if err != nil {
		return err
	}
	r.proxy = proxy
	if !scenarioNeedsLifecycleTracking(r.cfg.Scenario) && len(r.cfg.FrameFaults) == 0 {
		proxy.SetTrackLifecycle(false)
	}
	if r.cfg.Scenario == openingCancelScenario {
		proxy.SetFrameFaults([]fault.FrameFault{{
			Action:    fault.FrameDelay,
			Direction: fault.ServerToClient,
			Frames:    []string{"ready"},
			Delay:     openingReadyDelay,
		}})
		r.event("setup", "frame-faults", "opening-cancel ready delay installed", map[string]any{
			"rules": []string{"action=delay,direction=s2c,frames=ready,delay=" + openingReadyDelay.String()},
		})
	}
	if r.cfg.Scenario == lateFrameScenario {
		rules := r.lateFrameRules()
		proxy.SetFrameFaults(rules)
		descriptions := make([]string, 0, len(rules))
		for _, rule := range rules {
			descriptions = append(descriptions, fmt.Sprintf(
				"action=delay,direction=s2c,frames=%s,procedures=%s,delay=%s",
				strings.Join(rule.Frames, "|"),
				strings.Join(rule.Procedures, "|"),
				rule.Delay,
			))
		}
		r.event("setup", "frame-faults", "late-frame rules installed", map[string]any{
			"rules": descriptions,
		})
	}
	if r.cfg.Scenario == creditStallScenario {
		rules := r.creditStallRules()
		proxy.SetFrameFaults(rules)
		r.event("setup", "frame-faults", "credit-stall rules installed", map[string]any{
			"rules": describeFlowRules(rules),
		})
	}
	if r.cfg.Scenario == slowConsumerScenario {
		rules := r.slowConsumerRules()
		proxy.SetFrameFaults(rules)
		r.event("setup", "frame-faults", "slow-consumer rules installed", map[string]any{
			"rules": describeFlowRules(rules),
		})
	}
	if r.cfg.Scenario == restartOpeningScenario {
		proxy.SetFrameFaults([]fault.FrameFault{{
			Action:    fault.FrameDelay,
			Direction: fault.ServerToClient,
			Frames:    []string{"ready"},
			Delay:     restartReadyDelay,
		}})
		r.event("setup", "frame-faults", "restart-opening ready delay installed", map[string]any{
			"rules": []string{"action=delay,direction=s2c,frames=ready,delay=" + restartReadyDelay.String()},
		})
	}
	if r.cfg.Scenario == cancelLossScenario {
		rules := r.cancelLossRules()
		proxy.SetFrameFaults(rules)
		r.event("setup", "frame-faults", "cancel-loss rules installed", map[string]any{
			"rules": describeFlowRules(rules),
		})
	}
	if r.cfg.Scenario == protocolAdversarialScenario {
		rules := r.protocolAdversarialRules()
		proxy.SetFrameFaults(rules)
		r.event("setup", "frame-faults", "protocol-adversarial rules installed", map[string]any{
			"rules": describeFlowRules(rules),
		})
	}
	if len(r.cfg.FrameFaults) > 0 {
		rules := make([]fault.FrameFault, 0, len(r.cfg.FrameFaults))
		for _, spec := range r.cfg.FrameFaults {
			rule, parseErr := fault.ParseFrameFault(spec)
			if parseErr != nil {
				return fmt.Errorf("frame fault rule %q: %w", spec, parseErr)
			}
			rules = append(rules, rule)
		}
		proxy.SetFrameFaults(rules)
		armed := false
		for _, rule := range rules {
			if rule.ArmAt != "" {
				armed = true
				break
			}
		}
		if armed {
			proxy.SetMilestoneHandler(func(event fault.MilestoneEvent) {
				relevant := false
				for _, rule := range rules {
					if rule.MatchesEvent(event) {
						relevant = true
						break
					}
				}
				if !relevant {
					return
				}
				r.event("load", "milestone", string(event.Name), map[string]any{
					"direction": event.Direction.String(),
					"procedure": event.Procedure,
					"method":    event.Method,
					"stream":    event.Stream,
					"frame":     event.Frame,
					"subject":   event.Subject,
				})
			})
		}
		r.event("setup", "frame-faults", "frame-level fault rules installed", map[string]any{
			"rules": append([]string(nil), r.cfg.FrameFaults...),
		})
	}
	r.event("setup", "proxy-started", "loopback fault proxy is listening", map[string]any{
		"url": proxy.URL(),
	})

	clientConn, err := r.connectNats("chaos-client")
	if err != nil {
		return err
	}
	r.clientConn = clientConn
	clientOptions := []connectnats.Option{connectnats.WithMetrics(r.metrics.MetricsForSide(sideClient))}
	clientOptions = append(clientOptions, r.scenarioKeepaliveOptions()...)
	if interval, timeout, ok := r.scenarioKeepalive(); ok {
		r.event("setup", "keepalive", "scenario keepalive configured", map[string]any{
			"interval": interval.String(),
			"timeout":  timeout.String(),
		})
	}
	transport, err := connectnats.NewTransport(clientConn, clientOptions...)
	if err != nil {
		return fmt.Errorf("NewTransport: %w", err)
	}
	r.transport = transport
	r.client = connect.NewClient(transport)

	for _, name := range []string{mountPrimary, mountReplica} {
		conn, connErr := r.connectNats("chaos-mount-" + name)
		if connErr != nil {
			return connErr
		}
		r.mountConns[name] = conn
	}

	if _, err := r.mountOne(mountPrimary, allServiceIndexes(len(r.topo.Services)), true); err != nil {
		return err
	}
	if len(r.topo.Replica) > 0 {
		if _, err := r.mountOne(mountReplica, append([]int(nil), r.topo.Replica...), false); err != nil {
			return err
		}
	}

	monitor, err := r.connectNats("chaos-monitor")
	if err != nil {
		return err
	}
	r.monitorConn = monitor
	return nil
}

func (r *Runner) connectNats(name string) (*nats.Conn, error) {
	return r.connectNatsURLs(name, []string{r.proxy.URL()})
}

func (r *Runner) connectNatsURLs(name string, urls []string) (*nats.Conn, error) {
	url := strings.Join(urls, ",")
	opts := []nats.Option{
		nats.Name(name),
		nats.Timeout(3 * time.Second),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(50 * time.Millisecond),
		nats.ReconnectJitter(10*time.Millisecond, 50*time.Millisecond),
		nats.DisconnectErrHandler(func(conn *nats.Conn, err error) {
			message := "disconnected"
			fields := map[string]any{"conn": name, "url": conn.ConnectedUrlRedacted()}
			if err != nil {
				message = err.Error()
				fields["error"] = err.Error()
			}
			r.event("", "nats-disconnect", message, fields)
		}),
		nats.ReconnectHandler(func(conn *nats.Conn) {
			r.event("", "nats-reconnect", "connection re-established", map[string]any{
				"conn": name,
				"url":  conn.ConnectedUrlRedacted(),
			})
		}),
		nats.ClosedHandler(func(_ *nats.Conn) {
			if !r.closing.Load() {
				r.event("", "nats-closed", "connection closed permanently", map[string]any{"conn": name})
			}
		}),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			r.event("", "nats-error", err.Error(), map[string]any{"conn": name})
		}),
	}
	if r.cfg.ClusterCA != "" {
		opts = append(opts, nats.RootCAs(r.cfg.ClusterCA))
	}
	if r.cfg.ClusterCert != "" || r.cfg.ClusterKey != "" {
		opts = append(opts, nats.ClientCert(r.cfg.ClusterCert, r.cfg.ClusterKey))
	}
	conn, err := nats.Connect(url, opts...)
	if err != nil {
		return nil, fmt.Errorf("connect %s to %s: %w", name, url, err)
	}
	r.event("setup", "nats-connect", "client connection established", map[string]any{
		"conn": name,
		"url":  url,
	})
	return conn, nil
}

func (r *Runner) hasActiveFault(kind string) bool {
	r.faultsMu.Lock()
	defer r.faultsMu.Unlock()
	return r.activeFault[kind] > 0
}

// currentClient returns the active client. Workers call it at the start of
// each call so a client-restart fault can swap transports safely.
func (r *Runner) currentClient() *connect.Client {
	r.clientMu.RLock()
	defer r.clientMu.RUnlock()
	return r.client
}

func describeFlowRules(rules []fault.FrameFault) []string {
	out := make([]string, 0, len(rules))
	for _, rule := range rules {
		action := "drop"
		switch rule.Action {
		case fault.FrameDelay:
			action = "delay"
		case fault.FrameDuplicate:
			action = "duplicate"
		case fault.FrameReorder:
			action = "reorder"
		case fault.FramePartial:
			action = "partial"
		case fault.FrameMutate:
			action = "mutate"
		}
		description := fmt.Sprintf(
			"action=%s,direction=%s,frames=%s,procedures=%s",
			action, rule.Direction, strings.Join(rule.Frames, "|"), strings.Join(rule.Procedures, "|"),
		)
		if rule.Delay > 0 {
			description += ",delay=" + rule.Delay.String()
		}
		if rule.Count > 0 {
			description += fmt.Sprintf(",count=%d", rule.Count)
		}
		out = append(out, description)
	}
	return out
}

func (r *Runner) writeNatsConf(name string, maxPayload int) (string, error) {
	path := filepath.Join(r.store.Dir(), name)
	content := fmt.Sprintf("max_payload: %d\n", maxPayload)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		return "", fmt.Errorf("write %s: %w", name, err)
	}
	return path, nil
}

func (r *Runner) buildServer(serviceIndexes []int) *connect.Server {
	server := connect.NewServer()
	for _, idx := range serviceIndexes {
		registerService(server, &r.topo.Services[idx], r.observeHandler)
	}
	return server
}

func (r *Runner) mountOne(name string, serviceIndexes []int, withMicro bool) (*mountState, error) {
	conn := r.mountConns[name]
	if conn == nil {
		return nil, fmt.Errorf("mount %s: no NATS connection", name)
	}
	r.mountsMu.Lock()
	gen := r.generations[name] + 1
	r.generations[name] = gen
	r.mountsMu.Unlock()

	side := fmt.Sprintf("server:%s#g%d", name, gen)
	options := []connectnats.Option{
		connectnats.WithMetrics(r.metrics.MetricsForSide(side)),
		connectnats.WithMaxConcurrentCalls(maxMountedCalls),
	}
	options = append(options, r.scenarioKeepaliveOptions()...)
	if withMicro {
		options = append(options, connectnats.WithMicroDiscovery(toFrameworkMicro(r.topo.MicroConfig())))
	}
	server := r.buildServer(serviceIndexes)
	started := time.Now()
	service, err := connectnats.Mount(conn, server, options...)
	if err != nil {
		return nil, fmt.Errorf("mount %s (%s): %w", name, side, err)
	}
	state := &mountState{
		name:      name,
		side:      side,
		service:   service,
		serviceID: append([]int(nil), serviceIndexes...),
	}
	r.mountsMu.Lock()
	r.mounts[name] = state
	r.mountsMu.Unlock()
	r.event(r.currentPhase(), "mount", "service mount is ready", map[string]any{
		"mount":         name,
		"side":          side,
		"services":      len(serviceIndexes),
		"micro":         withMicro,
		"subscriptions": service.SubscriptionCount(),
		"elapsed_ms":    float64(time.Since(started).Microseconds()) / 1000,
	})
	return state, nil
}

func (r *Runner) currentMount(name string) *mountState {
	r.mountsMu.Lock()
	defer r.mountsMu.Unlock()
	return r.mounts[name]
}

func toFrameworkMicro(c MicroConfig) connectnats.MicroConfig {
	out := connectnats.MicroConfig{
		Version:     c.Version,
		Description: c.Description,
		Metadata:    maps.Clone(c.Metadata),
		Services:    make(map[string]connectnats.MicroServiceInfo, len(c.Services)),
	}
	for token, info := range c.Services {
		out.Services[token] = connectnats.MicroServiceInfo{
			Name:        info.Name,
			Version:     info.Version,
			Description: info.Description,
			Metadata:    maps.Clone(info.Metadata),
		}
	}
	return out
}

func natsServerVersion(bin string) string {
	out, err := exec.Command(bin, "-v").CombinedOutput()
	if err != nil {
		return "unknown"
	}
	line := strings.TrimSpace(strings.SplitN(string(out), "\n", 2)[0])
	if idx := strings.LastIndex(line, ":"); idx >= 0 {
		line = strings.TrimSpace(line[idx+1:])
	}
	if line == "" {
		return "unknown"
	}
	return line
}

func targetCommit() string {
	var candidates []string
	if dir := os.Getenv("CHAOS_TARGET_DIR"); dir != "" {
		candidates = append(candidates, dir)
	}
	if _, file, _, ok := runtime.Caller(0); ok {
		candidates = append(candidates,
			filepath.Join(filepath.Dir(file), "..", "..", "..", "..", "connectnats-go"),
		)
	}
	if wd, err := os.Getwd(); err == nil {
		candidates = append(candidates,
			filepath.Join(wd, "..", "connectnats-go"),
			filepath.Join(wd, "connectnats-go"),
		)
	}
	for _, dir := range candidates {
		info, err := os.Stat(dir)
		if err != nil || !info.IsDir() {
			continue
		}
		out, err := exec.Command("git", "-C", dir, "rev-parse", "HEAD").Output()
		if err == nil {
			if commit := strings.TrimSpace(string(out)); commit != "" {
				return commit
			}
		}
	}
	return "unknown"
}

// teardown releases every resource in dependency order. It is safe after a
// partial setup and safe to call once.
func (r *Runner) teardown() error {
	r.setPhase("teardown")
	r.closing.Store(true)
	var first error
	note := func(err error) {
		if err != nil && first == nil {
			first = err
		}
	}
	if r.transport != nil {
		note(r.transport.Close())
	}
	for _, name := range []string{mountReplica, mountPrimary} {
		state := r.currentMount(name)
		if state == nil || state.service == nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := state.service.Shutdown(ctx); err != nil {
			note(fmt.Errorf("shutdown mount %s: %w", name, err))
		}
		cancel()
	}
	if r.monitorConn != nil && !r.monitorConn.IsClosed() {
		r.monitorConn.Close()
	}
	if r.clientConn != nil && !r.clientConn.IsClosed() {
		r.clientConn.Close()
	}
	for _, conn := range r.mountConns {
		if conn != nil && !conn.IsClosed() {
			conn.Close()
		}
	}
	if r.proxy != nil {
		r.proxy.Close()
	}
	if r.natsProc != nil {
		if err := r.natsProc.Kill(); err != nil {
			note(fmt.Errorf("kill nats-server: %w", err))
		}
	}
	r.event("teardown", "teardown-complete", "all run resources released", nil)
	return first
}

func (r *Runner) waitGoroutines(baseline int, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	target := baseline + 4
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= target {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (r *Runner) connectedConns() []struct {
	name string
	conn *nats.Conn
} {
	var out []struct {
		name string
		conn *nats.Conn
	}
	add := func(name string, conn *nats.Conn) {
		if conn != nil {
			out = append(out, struct {
				name string
				conn *nats.Conn
			}{name: name, conn: conn})
		}
	}
	add("client", r.clientConn)
	for name, conn := range r.mountConns {
		add("mount-"+name, conn)
	}
	add("monitor", r.monitorConn)
	return out
}

func (r *Runner) waitConnected(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var missing []string
	for {
		missing = missing[:0]
		for _, entry := range r.connectedConns() {
			if !entry.conn.IsConnected() {
				missing = append(missing, entry.name)
			}
		}
		if len(missing) == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			sort.Strings(missing)
			return fmt.Errorf("connections not reconnected within %v: %s", timeout, strings.Join(missing, ", "))
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func (r *Runner) cancelCheckForCall(call model.CallRecord) (model.CancelCheck, bool) {
	if !call.ExpectCancel {
		return model.CancelCheck{}, false
	}
	check := model.CancelCheck{
		CallID:    call.ID,
		StreamID:  call.StreamID,
		Procedure: call.Procedure,
	}
	if r.proxy != nil && call.StreamID != "" {
		check.Published = r.proxy.HasMilestone(call.StreamID, fault.MilestoneCancel)
	}
	if r.metrics != nil && call.StreamID != "" {
		check.ServerEndCode, check.ServerStreamOK = r.metrics.ServerEndedCode(call.StreamID)
	}
	return check, true
}

func (r *Runner) cancelChecks(calls []model.CallRecord) []model.CancelCheck {
	var out []model.CancelCheck
	for _, call := range calls {
		if check, ok := r.cancelCheckForCall(call); ok {
			out = append(out, check)
		}
	}
	return out
}

func (r *Runner) cancelChecksStream() ([]model.CancelCheck, error) {
	var out []model.CancelCheck
	err := r.streamStoredCalls(func(call model.CallRecord) error {
		if check, ok := r.cancelCheckForCall(call); ok {
			out = append(out, check)
		}
		return nil
	})
	return out, err
}

// drainWindow picks the observation window for the active run: connection-loss
// faults can leave server calls to keepalive expiry, so they use the wider
// ConnectionDrainWindow when configured.
func (r *Runner) drainWindow() time.Duration {
	for _, win := range r.snapshotFaults() {
		if model.ConnectionLossFaultKind(win.Kind) {
			return r.cfg.ConnectionDrainWindow
		}
	}
	return r.cfg.DrainWindow
}

func (r *Runner) waitQuiescent(timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	var quietSince time.Time
	for time.Now().Before(deadline) {
		if r.metrics.Live() == 0 {
			if quietSince.IsZero() {
				quietSince = time.Now()
			}
			if time.Since(quietSince) >= quiescentHold {
				return
			}
		} else {
			quietSince = time.Time{}
		}
		time.Sleep(10 * time.Millisecond)
	}
	snapshot := r.metrics.Snapshot("quiesce", int(r.ledgerRows.Load()))
	r.event(r.currentPhase(), "quiesce-timeout", "streams were still live after the quiescence window", map[string]any{
		"live":    len(snapshot.LiveStreams),
		"streams": snapshot.LiveStreams,
	})
}

// buildSummary folds the ledger, faults, checks, and oracle verdicts into the
// machine-readable run summary.
func (r *Runner) buildSummary(
	started time.Time,
	report model.OracleReport,
	callCount int,
	outcomes map[string]int,
	faults []model.FaultWindow,
) model.Summary {
	ended := time.Now().UTC()
	summary := model.Summary{
		SchemaVersion:      model.SchemaVersion,
		Scenario:           r.cfg.Scenario,
		Level:              r.cfg.Level,
		Seed:               r.cfg.Seed,
		Target:             "github.com/chenjpu/connectnats (local replace)",
		TargetCommit:       r.targetCommit,
		GoVersion:          runtime.Version(),
		NatsVersion:        r.natsVersion,
		StartedAt:          started,
		EndedAt:            ended,
		DurationMS:         float64(ended.Sub(started).Microseconds()) / 1000,
		Config:             r.cfg,
		Workers:            r.cfg.Workers,
		Calls:              callCount,
		Outcomes:           outcomes,
		StrictCount:        len(report.Strict),
		LenientCount:       len(report.Lenient),
		KnownBoundaryCount: len(report.KnownBoundaries),
		StrictPassed:       len(report.Strict) == 0,
		LenientPassed:      len(report.Lenient) == 0,
		Oracle:             report,
		Faults:             faults,
		Handlers:           r.handlersEnd,
		Warnings:           r.snapshotWarnings(),
	}
	summary.Services = r.serviceCount
	return summary
}

// releaseRunState drops references that only the run loop needed so the
// final resource snapshot does not count the harness's own retained ledger.
func (r *Runner) releaseRunState() {
	r.mountsMu.Lock()
	r.mounts = make(map[string]*mountState)
	r.mountsMu.Unlock()
	r.callsMu.Lock()
	r.calls = nil
	r.callsMu.Unlock()
	r.faultsMu.Lock()
	r.faults = nil
	r.faultsMu.Unlock()
	r.checksMu.Lock()
	r.checks = nil
	r.checksMu.Unlock()
	r.clientMu.Lock()
	r.transport = nil
	r.client = nil
	r.clientMu.Unlock()
	r.clientConn = nil
	r.mountConns = nil
	r.monitorConn = nil
	r.metrics = nil
	r.handlers = nil
	r.topo = nil
	r.outcomes = nil
	if r.proxy != nil {
		r.proxy.SetMilestoneHandler(nil)
		r.proxy.ClearMilestones()
	}
}
