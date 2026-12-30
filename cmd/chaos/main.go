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

// Command chaos runs fault-injection scenarios against connectnats-go.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/chenjpu/chaoslab/internal/engine"
	"github.com/chenjpu/chaoslab/internal/fault"
	"github.com/chenjpu/chaoslab/internal/model"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

const usageText = `chaoslab drives connectnats-go through load and infrastructure faults.

Usage:
  chaos list
  chaos run [flags]
  chaos recheck --artifacts <dir> [--out <dir>]

Run flags:
  --scenario       smoke | light | heavy | opening-cancel | late-frame | credit-stall | slow-consumer | restart-opening | cancel-loss | callback-panic | protocol-adversarial | resource-limits | replica-failover | reconnect-patterns | burst | compound-faults | cluster-smoke | cluster-faults | cluster-network-faults | cluster-reload | cluster-auth | cluster-tls-leaf | cluster-gateway | cluster-tls-gateway | cluster-cert-rotation | cluster-gateway-faults | cluster-link-faults | cluster-leaf-faults | soak (default "light")
  --seed           deterministic seed (default 1)
  --duration       load duration, for example 30s (default: profile)
  --workers        concurrent load workers (default: profile)
  --services       number of services, 5..10 (default: profile)
  --call-timeout   per-call hard timeout (default: profile)
  --settle         quiet time after the last fault before recovery probes (default: profile)
  --drain-window   per-stream drain observation window without connection-loss faults (default 5s)
  --connection-drain-window  wider drain window when connection-loss faults ran (default 10s)
  --faults         comma-separated fault list, "none", or omit for profile default
  --frame-faults   semicolon-separated frame-level rules (direction/action/frames/procedures/methods/streams/arm_at/delay/chunk/count)
  --cluster-urls   comma-separated external NATS cluster URLs for cluster-smoke/cluster-faults (skips local nats-server/proxy)
  --cluster-containers  comma-separated disposable Docker container names matching --cluster-urls for cluster-faults
  --cluster-net-containers  comma-separated network-namespace sidecar names matching --cluster-urls for cluster-network-faults/cluster-link-faults
  --cluster-configs  comma-separated host nats.conf paths matching --cluster-urls for cluster-reload/cluster-auth
  --cluster-ca  host CA bundle path for TLS cluster URLs (cluster-tls-leaf, cluster-leaf-faults, cluster-tls-gateway)
  --cluster-cert  host client certificate path for mTLS cluster URLs (cluster-tls-gateway)
  --cluster-key   host client private key path for mTLS cluster URLs (cluster-tls-gateway)
  --stream-ledger  evaluate calls.jsonl incrementally instead of retaining the full call ledger in memory (soak defaults on)
  --out            artifact directory (default "artifacts/<scenario>-seed<seed>-<UTC time>")

Faults:
  proxy-delay, proxy-delay-c2s, proxy-delay-s2c,
  proxy-bandwidth, proxy-cut, proxy-flap,
  nats-kill, nats-stop, max-payload, service-shutdown,
  client-cancel, client-restart, client-shutdown

Targeted scenarios opening-cancel, late-frame, credit-stall, slow-consumer,
restart-opening, cancel-loss, callback-panic, protocol-adversarial,
resource-limits, replica-failover, reconnect-patterns, burst, and
compound-faults manage their own faults and reject --faults / --frame-faults overrides.

A missing bin/nats-server(.exe) is an error; set CHAOS_NATS_SERVER to use another binary.
`

func run(args []string) int {
	if len(args) == 0 {
		fmt.Fprint(os.Stderr, usageText)
		return 2
	}
	switch args[0] {
	case "list":
		list()
		return 0
	case "run":
		return runScenario(args[1:])
	case "recheck":
		return recheckArtifacts(args[1:])
	case "help", "-h", "--help":
		fmt.Print(usageText)
		return 0
	default:
		fmt.Fprintf(os.Stderr, "chaoslab: unknown command %q\n\n%s", args[0], usageText)
		return 2
	}
}

func list() {
	fmt.Println("Scenarios:")
	fmt.Println("  smoke   quick validation; default 20s, 6 workers, 5 services, proxy-delay + service-shutdown")
	fmt.Println("  light   default 60s, 5-20 workers, 5-10 services, all default faults")
	fmt.Println("  heavy   default 5m, 64-256 workers, 5-10 services, larger payloads and streams, all faults")
	fmt.Println("  opening-cancel targeted opening-handshake cancellations; default 10s, 8 workers, 5 services")
	fmt.Println("  late-frame targeted late ready/headers/msg/end after terminal; default 10s, 5 workers, 5 services")
	fmt.Println("  credit-stall targeted dropped/delayed credit flow-control scenarios; default 8s, 4 workers, 5 services")
	fmt.Println("  slow-consumer targeted stream queue overflow and pool drop isolation; default 8s, 2 workers, 5 services")
	fmt.Println("  restart-opening targeted opening-phase transport/connection restart and close; default 10s, 4 workers, 5 services")
	fmt.Println("  cancel-loss targeted dropped/delayed cancel frames and keepalive boundary; default 8s, 4 workers, 5 services")
	fmt.Println("  callback-panic targeted user codec/compressor/metrics/logger/interceptor/handler panics; default 10s, 2 workers, 5 services")
	fmt.Println("  protocol-adversarial targeted malformed/forged frames, headerless NATS, status confusion, reject downgrade, and 503 no-responders; default 10s, 2 workers, 8 services")
	fmt.Println("  resource-limits targeted concurrency, byte-budget, flow-control/timing, codec/compression/metadata option matrix; default 10s, 2 workers, 5 services")
	fmt.Println("  replica-failover targeted multi-mount queue-group distribution, primary Shutdown replica takeover, remount generation routing, and micro PING/INFO/STATS consistency; default 10s, 1 worker, 5 services")
	fmt.Println("  reconnect-patterns targeted long outage past MaxReconnects, multi-endpoint failover, reconnect storm with transport churn and queue-group membership change; default 10s, 1 worker, 5 services")
	fmt.Println("  burst   targeted workload shape matrix: zero-message streams, payload 0/1/1MiB boundaries, long server/client/bidi streams, and mixed concurrent calls; default 10s, 2 workers, 5 services")
	fmt.Println("  compound-faults targeted overlapping fault profiles (delay+client-cancel, flap+service-shutdown, bandwidth+client-restart) with recorded overlap graph; default 10s, 2 workers, 5 services")
	fmt.Println("  cluster-smoke external NATS cluster connectivity, cross-node routing, queue-group distribution, and micro PING/INFO/STATS consistency; requires --cluster-urls")
	fmt.Println("  cluster-faults Docker cluster node kill/stop/restart and primary/replica failover validation; requires --cluster-urls and --cluster-containers")
	fmt.Println("  cluster-network-faults Docker cluster network partition and netem latency/loss via sidecar namespaces; requires --cluster-urls and --cluster-net-containers")
	fmt.Println("  cluster-reload Docker cluster SIGHUP config reload (max_payload) validation; requires --cluster-urls, --cluster-containers, and --cluster-configs")
	fmt.Println("  cluster-auth Docker cluster ACL/auth permissions and password reload validation; requires --cluster-urls, --cluster-containers, and --cluster-configs")
	fmt.Println("  cluster-tls-leaf TLS Docker cluster + leafnode bridge validation; requires four --cluster-urls (3 hub + leaf) and --cluster-ca")
	fmt.Println("  cluster-tls-gateway mTLS two-cluster gateway validation (client cert required, cross-gateway calls, micro discovery); requires four tls --cluster-urls, --cluster-ca, --cluster-cert, and --cluster-key")
	fmt.Println("  cluster-cert-rotation TLS gateway leaf certificate rotation via SIGHUP and post-rotation calls; requires four tls --cluster-urls, --cluster-ca, --cluster-cert, --cluster-key, and ca.key next to --cluster-ca")
	fmt.Println("  cluster-gateway two independent NATS clusters connected through gateways; requires at least four --cluster-urls (2 per cluster)")
	fmt.Println("  cluster-gateway-faults gateway cluster node kill/restart failover; requires four --cluster-urls and matching --cluster-containers")
	fmt.Println("  cluster-link-faults per-link netem delay/loss/reorder, bandwidth cap and route-port-only isolation via network sidecars; requires --cluster-urls and --cluster-net-containers")
	fmt.Println("  cluster-leaf-faults TLS leafnode node kill/restart failover; requires four tls --cluster-urls, --cluster-ca, and matching --cluster-containers")
	fmt.Println("  soak    periodic mixed load with rotating client/proxy/service fault cycles and resource-drift samples; default 30s, 4 workers, 5 services")
	fmt.Println()
	fmt.Println("Faults:")
	fmt.Println("  proxy-delay       75ms one-way delay plus up to 50ms seeded jitter in both directions")
	fmt.Println("  proxy-delay-c2s   75ms client->server delay plus jitter; server->client stays fast")
	fmt.Println("  proxy-delay-s2c   75ms server->client delay plus jitter; client->server stays fast")
	fmt.Println("  proxy-bandwidth   cap each proxied direction at 64 KiB/s")
	fmt.Println("  proxy-cut         close and reject proxy connections, then restore")
	fmt.Println("  proxy-flap        repeated cut/restore cycles on the proxy link")
	fmt.Println("  nats-kill         SIGKILL nats-server, hold it down, restart, wait for reconnect")
	fmt.Println("  nats-stop         graceful nats-server stop, hold it down, restart, wait for reconnect")
	fmt.Println("  max-payload       restart nats-server with 64 KiB max_payload, then restore 8 MiB")
	fmt.Println("  service-shutdown  Shutdown the primary mount under load, then remount it")
	fmt.Println("  client-cancel     cancel or expire the context of each call during the window")
	fmt.Println("  client-restart    rebuild the client transport and close the old one")
	fmt.Println("  client-shutdown   rebuild the client transport and Shutdown the old one")
}

func runScenario(args []string) int {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	scenario := fs.String("scenario", "light", "scenario name")
	seed := fs.Uint64("seed", 1, "deterministic seed")
	duration := fs.Duration("duration", 0, "load duration")
	workers := fs.Int("workers", 0, "load workers")
	services := fs.Int("services", 0, "number of services (5..10)")
	callTimeout := fs.Duration("call-timeout", 0, "per-call hard timeout")
	settle := fs.Duration("settle", 0, "quiet time after the last fault before recovery")
	drainWindow := fs.Duration("drain-window", 0, "per-stream drain observation window without connection-loss faults")
	connectionDrainWindow := fs.Duration("connection-drain-window", 0, "per-stream drain observation window when connection-loss faults ran")
	faultSpec := fs.String("faults", "", "comma-separated faults, or none")
	frameFaultSpec := fs.String("frame-faults", "", "semicolon-separated frame fault rules")
	clusterURLsSpec := fs.String("cluster-urls", "", "comma-separated external NATS cluster URLs for cluster-smoke/cluster-faults")
	clusterContainersSpec := fs.String("cluster-containers", "", "comma-separated disposable Docker container names for cluster-faults")
	clusterNetContainersSpec := fs.String("cluster-net-containers", "", "comma-separated network-namespace sidecar names for cluster-network-faults")
	clusterConfigsSpec := fs.String("cluster-configs", "", "comma-separated host nats.conf paths for cluster-reload")
	clusterCA := fs.String("cluster-ca", "", "host CA bundle path for TLS cluster URLs")
	clusterCert := fs.String("cluster-cert", "", "host client certificate path for mTLS cluster URLs")
	clusterKey := fs.String("cluster-key", "", "host client private key path for mTLS cluster URLs")
	streamLedger := fs.Bool("stream-ledger", false, "evaluate calls.jsonl incrementally instead of retaining the call ledger in memory")
	outDir := fs.String("out", "", "artifact directory")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(os.Stderr, "chaoslab: unexpected arguments: %s\n", strings.Join(fs.Args(), " "))
		return 2
	}

	faultSet, err := parseFaults(*faultSpec)
	if err != nil {
		fmt.Fprintf(os.Stderr, "chaoslab: %v\n", err)
		return 2
	}
	frameFaults, err := fault.ParseFrameFaultSpecs(*frameFaultSpec)
	if err != nil {
		fmt.Fprintf(os.Stderr, "chaoslab: %v\n", err)
		return 2
	}
	clusterURLs, err := parseClusterURLs(*clusterURLsSpec)
	if err != nil {
		fmt.Fprintf(os.Stderr, "chaoslab: %v\n", err)
		return 2
	}
	clusterContainers, err := parseClusterContainers(*clusterContainersSpec)
	if err != nil {
		fmt.Fprintf(os.Stderr, "chaoslab: %v\n", err)
		return 2
	}
	clusterNetContainers, err := parseClusterContainers(*clusterNetContainersSpec)
	if err != nil {
		fmt.Fprintf(os.Stderr, "chaoslab: %v\n", err)
		return 2
	}
	clusterConfigs, err := parseClusterContainers(*clusterConfigsSpec)
	if err != nil {
		fmt.Fprintf(os.Stderr, "chaoslab: %v\n", err)
		return 2
	}
	cfg := model.Config{
		Scenario:              *scenario,
		Seed:                  *seed,
		Duration:              *duration,
		Workers:               *workers,
		Services:              *services,
		CallTimeout:           *callTimeout,
		Settle:                *settle,
		DrainWindow:           *drainWindow,
		ConnectionDrainWindow: *connectionDrainWindow,
		FaultSet:              faultSet,
		FrameFaults:           frameFaults,
		ClusterURLs:           clusterURLs,
		ClusterContainers:     clusterContainers,
		ClusterNetContainers:  clusterNetContainers,
		ClusterConfigs:        clusterConfigs,
		ClusterCA:             *clusterCA,
		ClusterCert:           *clusterCert,
		ClusterKey:            *clusterKey,
		StreamLedger:          *streamLedger,
		OutDir:                *outDir,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	summary, runErr := engine.Run(ctx, cfg)
	if summary.Config.OutDir != "" {
		fmt.Printf("chaoslab: scenario=%s seed=%d workers=%d services=%d calls=%d wall=%.1fs\n",
			summary.Scenario, summary.Seed, summary.Workers, summary.Services, summary.Calls, summary.DurationMS/1000)
		fmt.Printf("oracle: strict=%s (%d) lenient=%s (%d) known-boundaries=%d\n",
			verdict(summary.StrictPassed), summary.StrictCount,
			verdict(summary.LenientPassed), summary.LenientCount,
			summary.KnownBoundaryCount)
		printFindings("lenient", summary.Oracle.Lenient, 15)
		printFindings("strict", summary.Oracle.Strict, 15)
		if len(summary.Warnings) > 0 {
			fmt.Printf("warnings: %d\n", len(summary.Warnings))
			for _, warning := range summary.Warnings {
				fmt.Printf("  - %s\n", oneLine(warning))
			}
		}
		fmt.Printf("artifacts: %s\n", summary.Config.OutDir)
		fmt.Printf("report: %s\n", summary.Config.OutDir+"/report.md")
	}
	if runErr != nil {
		fmt.Fprintf(os.Stderr, "chaoslab: run error: %v\n", runErr)
		return 2
	}
	if !summary.StrictPassed || !summary.LenientPassed {
		return 1
	}
	return 0
}

func recheckArtifacts(args []string) int {
	fs := flag.NewFlagSet("recheck", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	dir := fs.String("artifacts", "", "existing artifact directory to re-evaluate")
	outDir := fs.String("out", "", "output directory for the new summary.json and report.md (default <artifacts>/recheck)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(os.Stderr, "chaoslab: unexpected arguments: %s\n", strings.Join(fs.Args(), " "))
		return 2
	}
	if strings.TrimSpace(*dir) == "" {
		fmt.Fprintf(os.Stderr, "chaoslab: recheck requires --artifacts <dir>\n")
		return 2
	}
	resolvedOut := *outDir
	if resolvedOut == "" {
		resolvedOut = *dir + string(os.PathSeparator) + "recheck"
	}
	summary, err := engine.Recheck(*dir, resolvedOut)
	if err != nil {
		fmt.Fprintf(os.Stderr, "chaoslab: recheck error: %v\n", err)
		return 2
	}
	fmt.Printf("chaoslab: recheck scenario=%s seed=%d calls=%d\n", summary.Scenario, summary.Seed, summary.Calls)
	fmt.Printf("oracle: strict=%s (%d) lenient=%s (%d) known-boundaries=%d\n",
		verdict(summary.StrictPassed), summary.StrictCount,
		verdict(summary.LenientPassed), summary.LenientCount,
		summary.KnownBoundaryCount)
	printFindings("lenient", summary.Oracle.Lenient, 15)
	printFindings("strict", summary.Oracle.Strict, 15)
	if len(summary.Warnings) > 0 {
		fmt.Printf("warnings: %d\n", len(summary.Warnings))
		for _, warning := range summary.Warnings {
			fmt.Printf("  - %s\n", oneLine(warning))
		}
	}
	fmt.Printf("artifacts: %s\n", *dir)
	fmt.Printf("recheck: %s\n", resolvedOut)
	fmt.Printf("report: %s\n", resolvedOut+string(os.PathSeparator)+"report.md")
	if !summary.StrictPassed || !summary.LenientPassed {
		return 1
	}
	return 0
}

func parseFaults(spec string) ([]string, error) {
	if spec == "" {
		return nil, nil
	}
	if spec == "none" {
		return []string{}, nil
	}
	parts := strings.Split(spec, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("empty fault name in %q", spec)
		}
		out = append(out, part)
	}
	return out, nil
}

func parseClusterURLs(spec string) ([]string, error) {
	if strings.TrimSpace(spec) == "" {
		return nil, nil
	}
	parts := strings.Split(spec, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("empty cluster URL in %q", spec)
		}
		out = append(out, part)
	}
	return out, nil
}

func parseClusterContainers(spec string) ([]string, error) {
	if strings.TrimSpace(spec) == "" {
		return nil, nil
	}
	parts := strings.Split(spec, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("empty cluster container in %q", spec)
		}
		out = append(out, part)
	}
	return out, nil
}

func verdict(passed bool) string {
	if passed {
		return "PASS"
	}
	return "FAIL"
}

func printFindings(mode string, findings []model.Violation, limit int) {
	if len(findings) == 0 {
		return
	}
	fmt.Printf("%s findings: %d\n", mode, len(findings))
	for i, v := range findings {
		if i >= limit {
			fmt.Printf("  ... %d more (see report.md / summary.json)\n", len(findings)-limit)
			break
		}
		fmt.Printf("  [%s] call=%s procedure=%s: %s\n", v.Rule, v.CallID, v.Procedure, oneLine(v.Message))
	}
}

func oneLine(s string) string {
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	if len(s) > 300 {
		return s[:300] + "..."
	}
	return s
}
