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

// Package model holds the durable data model shared by the runner, the
// artifact writer, and the oracle.
package model

import "time"

// SchemaVersion is the artifact schema version written into summary.json and
// every calls.jsonl row so consumers can detect incompatible changes.
const SchemaVersion = "1.0"

// Levels name the load profiles.
const (
	LevelSmoke = "smoke"
	LevelLight = "light"
	LevelHeavy = "heavy"
	LevelBurst = "burst"
	// LevelOpeningCancel is the targeted opening-handshake cancellation profile.
	LevelOpeningCancel = "opening-cancel"
	// LevelLateFrame is the targeted late-frame-after-terminal profile.
	LevelLateFrame = "late-frame"
	// LevelCreditStall is the targeted credit-loss/delay profile.
	LevelCreditStall = "credit-stall"
	// LevelSlowConsumer is the targeted queue/pool overflow profile.
	LevelSlowConsumer = "slow-consumer"
	// LevelRestartOpening is the targeted opening-phase restart/close profile.
	LevelRestartOpening = "restart-opening"
	// LevelCancelLoss is the targeted dropped/delayed cancel frame profile.
	LevelCancelLoss = "cancel-loss"
	// LevelCallbackPanic is the targeted user hook panic boundary profile.
	LevelCallbackPanic = "callback-panic"
	// LevelProtocolAdversarial is the targeted malformed/forged frame profile.
	LevelProtocolAdversarial = "protocol-adversarial"
	// LevelResourceLimits is the targeted option/resource-limit matrix profile.
	LevelResourceLimits = "resource-limits"
	// LevelReplicaFailover is the targeted multi-mount, queue-group, replica
	// failover, and micro discovery consistency profile.
	LevelReplicaFailover = "replica-failover"
	// LevelReconnectPatterns is the targeted long-outage, endpoint-failover,
	// reconnect-storm, and transport-churn profile.
	LevelReconnectPatterns = "reconnect-patterns"
	// LevelCompoundFaults is the targeted overlapping/compound fault profile.
	LevelCompoundFaults = "compound-faults"
	// LevelClusterSmoke is the external NATS cluster connectivity, routing,
	// queue-group and micro discovery smoke profile.
	LevelClusterSmoke = "cluster-smoke"
	// LevelClusterFaults is the external Docker cluster node kill/stop/restart
	// and failover profile.
	LevelClusterFaults = "cluster-faults"
	// LevelClusterNetworkFaults is the external Docker cluster route-partition
	// and netem profile.
	LevelClusterNetworkFaults = "cluster-network-faults"
	// LevelClusterReload is the external Docker cluster config reload profile.
	LevelClusterReload = "cluster-reload"
	// LevelClusterAuth is the external Docker cluster ACL/auth reload profile.
	LevelClusterAuth = "cluster-auth"
	// LevelClusterTLSLeaf is the external Docker TLS cluster + leafnode profile.
	LevelClusterTLSLeaf = "cluster-tls-leaf"
	// LevelClusterTLSGateway is the external Docker mTLS two-cluster gateway profile.
	LevelClusterTLSGateway = "cluster-tls-gateway"
	// LevelClusterCertRotation is the external Docker TLS leaf-certificate rotation profile.
	LevelClusterCertRotation = "cluster-cert-rotation"
	// LevelClusterGateway is the external Docker two-cluster gateway profile.
	LevelClusterGateway = "cluster-gateway"
	// LevelClusterGatewayFaults is the external Docker gateway cluster failover profile.
	LevelClusterGatewayFaults = "cluster-gateway-faults"
	// LevelClusterLinkFaults is the external Docker per-link netem/bandwidth profile.
	LevelClusterLinkFaults = "cluster-link-faults"
	// LevelClusterLeafFaults is the external Docker TLS leafnode fault profile.
	LevelClusterLeafFaults = "cluster-leaf-faults"
	// LevelSoak is the periodic mixed-load, fault-cycle, and resource-drift profile.
	LevelSoak = "soak"
)

// Call outcomes recorded in the ledger.
const (
	OutcomeOK    = "ok"
	OutcomeError = "error"
	OutcomeHang  = "hang"
	OutcomePanic = "panic"
)

// RPC shapes.
const (
	ShapeUnary  = "unary"
	ShapeClient = "client"
	ShapeServer = "server"
	ShapeBidi   = "bidi"
)

// Call behaviors registered on the test services.
const (
	BehaviorNormal    = "normal"
	BehaviorFail      = "fail"
	BehaviorPanic     = "panic"
	BehaviorSlow      = "slow"
	BehaviorIgnoreCtx = "ignore_ctx"
)

// Config is one chaos run request. Zero values select profile defaults.
type Config struct {
	Scenario    string        `json:"scenario"`
	Seed        uint64        `json:"seed"`
	Level       string        `json:"level"`
	Duration    time.Duration `json:"duration"`
	Workers     int           `json:"workers"`
	Services    int           `json:"services"`
	CallTimeout time.Duration `json:"call_timeout"`
	Settle      time.Duration `json:"settle"`
	// DrainWindow is the per-stream observation window after load and before
	// the early/late metrics snapshots when no connection-loss fault ran.
	DrainWindow time.Duration `json:"drain_window,omitempty"`
	// ConnectionDrainWindow is the wider observation window used when a fault
	// window that can lose a client connection overlapped the run.
	ConnectionDrainWindow time.Duration `json:"connection_drain_window,omitempty"`
	FaultSet              []string      `json:"fault_set,omitempty"`
	FrameFaults           []string      `json:"frame_faults,omitempty"`
	// ClusterURLs selects the external cluster target mode; it is only valid
	// with cluster-smoke/cluster-faults and skips the local nats-server/proxy.
	ClusterURLs []string `json:"cluster_urls,omitempty"`
	// ClusterContainers maps each ClusterURLs entry to a disposable Docker
	// container name used by cluster-faults for node kill/stop/start.
	ClusterContainers []string `json:"cluster_containers,omitempty"`
	// ClusterNetContainers maps each ClusterURLs entry to a disposable
	// network-namespace sidecar used by cluster-network-faults for tc.
	ClusterNetContainers []string `json:"cluster_net_containers,omitempty"`
	// ClusterConfigs maps each ClusterURLs entry to its host-side nats.conf
	// path used by cluster-reload to edit and SIGHUP-reload a node.
	ClusterConfigs []string `json:"cluster_configs,omitempty"`
	// ClusterCA is a host CA bundle path used to verify TLS cluster URLs.
	ClusterCA string `json:"cluster_ca,omitempty"`
	// ClusterCert and ClusterKey are the host client certificate pair used
	// for mTLS cluster listeners in cluster-tls-gateway.
	ClusterCert string `json:"cluster_cert,omitempty"`
	ClusterKey  string `json:"cluster_key,omitempty"`
	// StreamLedger evaluates calls.jsonl incrementally instead of retaining
	// every call record in memory; soak enables it by default for long runs.
	StreamLedger bool   `json:"stream_ledger,omitempty"`
	OutDir       string `json:"out_dir"`
}

// CallRecord is one row of the call ledger. It deliberately records what the
// client observed rather than what the harness expected: the oracle compares
// the expectation fields against the observed fields later.
type CallRecord struct {
	SchemaVersion         string    `json:"schema_version,omitempty"`
	ID                    string    `json:"id"`
	Seed                  uint64    `json:"seed"`
	Phase                 string    `json:"phase"`
	Service               string    `json:"service"`
	Procedure             string    `json:"procedure"`
	Method                string    `json:"method"`
	Shape                 string    `json:"shape"`
	Behavior              string    `json:"behavior"`
	StartedAt             time.Time `json:"started_at"`
	EndedAt               time.Time `json:"ended_at"`
	StartedUnixMS         int64     `json:"started_unix_ms"`
	EndedUnixMS           int64     `json:"ended_unix_ms"`
	DurationMS            float64   `json:"duration_ms"`
	Outcome               string    `json:"outcome"`
	ExpectedCode          string    `json:"expected_code,omitempty"`
	ExpectedErrorContains string    `json:"expected_error_contains,omitempty"`
	ExpectedErrorEmpty    bool      `json:"expected_error_empty,omitempty"`
	ErrorCode             string    `json:"error_code,omitempty"`
	ErrorMessage          string    `json:"error_message,omitempty"`
	ErrorDetail           string    `json:"error_detail,omitempty"`
	EscapedPanic          string    `json:"escaped_panic,omitempty"`
	ProtocolNote          string    `json:"protocol_note,omitempty"`
	StreamCount           int       `json:"stream_count"`
	SentMessages          int       `json:"sent_messages"`
	ReceivedMessage       int       `json:"received_messages"`
	ExpectedMessage       int       `json:"expected_messages"`
	PayloadBytes          int       `json:"payload_bytes"`
	MaxMessageBytes       int       `json:"max_message_bytes"`
	DigestExpected        string    `json:"digest_expected,omitempty"`
	DigestReceived        string    `json:"digest_received,omitempty"`
	Nonce                 string    `json:"nonce"`
	MetaHeaderGot         string    `json:"meta_header_got,omitempty"`
	MetaTrailerGot        string    `json:"meta_trailer_got,omitempty"`
	ExpectNoHeader        bool      `json:"expect_no_header,omitempty"`
	ExpectNoTrailer       bool      `json:"expect_no_trailer,omitempty"`
	FaultsAtStart         []string  `json:"faults_at_start,omitempty"`
	FaultsAtEnd           []string  `json:"faults_at_end,omitempty"`
	Recovery              bool      `json:"recovery,omitempty"`
	// StreamID is the framework stream token observed through CallInfo. It is
	// empty when the call failed before the transport created a stream.
	StreamID string `json:"stream_id,omitempty"`
	// ExpectCancel asks the oracle to verify that a cancel frame was observed
	// on the proxy and that the server stream ended Canceled.
	ExpectCancel bool `json:"expect_cancel,omitempty"`
}

// FaultWindow records one injected fault, including the restore time so the
// oracle can tell which calls overlapped a fault.
type FaultWindow struct {
	ID            string    `json:"id"`
	Kind          string    `json:"kind"`
	Target        string    `json:"target"`
	Detail        string    `json:"detail,omitempty"`
	StartedAt     time.Time `json:"started_at"`
	EndedAt       time.Time `json:"ended_at"`
	StartedUnixMS int64     `json:"started_unix_ms"`
	EndedUnixMS   int64     `json:"ended_unix_ms"`
	DurationMS    float64   `json:"duration_ms"`
	// OverlapWith lists already completed fault windows whose time interval
	// intersects this window, so compound runs can expose their overlap graph.
	OverlapWith []string `json:"overlap_with,omitempty"`
	Error       string   `json:"error,omitempty"`
}

// Event is one entry in the run timeline.
type Event struct {
	Time     time.Time      `json:"time"`
	OffsetMS int64          `json:"offset_ms"`
	Phase    string         `json:"phase"`
	Kind     string         `json:"kind"`
	Message  string         `json:"message,omitempty"`
	Fields   map[string]any `json:"fields,omitempty"`
}

// MetricCount is the metric snapshot for one side and procedure. Side carries
// the mount generation, for example "server:primary#g1".
type MetricCount struct {
	Side          string           `json:"side"`
	Procedure     string           `json:"procedure"`
	Started       int64            `json:"started"`
	Ready         int64            `json:"ready"`
	Ended         int64            `json:"ended"`
	Live          int64            `json:"live"`
	CreditBlocked int64            `json:"credit_blocked"`
	ErrorCodes    map[string]int64 `json:"error_codes,omitempty"`
}

// LiveStream describes one stream that was still active when a metrics
// snapshot was taken. It lets the oracle name the side, procedure, and stream
// token of a drain violation instead of reporting only an aggregate count.
type LiveStream struct {
	Side      string    `json:"side"`
	Procedure string    `json:"procedure"`
	StreamID  string    `json:"stream_id"`
	Server    bool      `json:"server"`
	Ready     bool      `json:"ready,omitempty"`
	StartedAt time.Time `json:"started_at"`
	AgeMS     float64   `json:"age_ms"`
}

// StreamIssue is a structured StreamStarted/StreamEnded pairing violation.
type StreamIssue struct {
	Side      string `json:"side"`
	Procedure string `json:"procedure"`
	StreamID  string `json:"stream_id"`
	Kind      string `json:"kind"`
	Message   string `json:"message"`
}

// MetricsSnapshot is a consistent copy of every counter at one point in time.
type MetricsSnapshot struct {
	Name         string        `json:"name"`
	CapturedAt   time.Time     `json:"captured_at"`
	Counts       []MetricCount `json:"counts"`
	Anomalies    []string      `json:"anomalies,omitempty"`
	StreamIssues []StreamIssue `json:"stream_issues,omitempty"`
	LiveStreams  []LiveStream  `json:"live_streams,omitempty"`
	LedgerRows   int           `json:"ledger_rows"`
}

// HandlerObservation identifies one server handler that is still running when
// the execute phase ends.
type HandlerObservation struct {
	CallID    string    `json:"call_id,omitempty"`
	Procedure string    `json:"procedure"`
	StreamID  string    `json:"stream_id,omitempty"`
	StartedAt time.Time `json:"started_at"`
	AgeMS     float64   `json:"age_ms"`
}

// HandlerLifecycle summarizes server handler starts and exits and lists any
// handler that never returned before the final snapshot.
type HandlerLifecycle struct {
	Started int                  `json:"started"`
	Exited  int                  `json:"exited"`
	Active  []HandlerObservation `json:"active,omitempty"`
}

// CancelCheck records the cancel-frame and server-outcome observations for one
// call whose scenario expected a cancel to be delivered.
type CancelCheck struct {
	CallID         string `json:"call_id"`
	StreamID       string `json:"stream_id"`
	Procedure      string `json:"procedure"`
	Published      bool   `json:"published"`
	ServerEndCode  string `json:"server_end_code,omitempty"`
	ServerStreamOK bool   `json:"server_stream_found"`
}

// ConnectionLossFaultKind reports whether a fault kind can sever a client
// connection and leave server-side streams to keepalive expiry.
func ConnectionLossFaultKind(kind string) bool {
	switch kind {
	case "proxy-cut", "proxy-flap", "nats-kill", "nats-stop", "max-payload", "route-partition":
		return true
	default:
		return false
	}
}

// ResourceSnapshot is process resource usage at one point in time.
type ResourceSnapshot struct {
	Name        string    `json:"name"`
	At          time.Time `json:"at"`
	Goroutines  int       `json:"goroutines"`
	FDs         int       `json:"fds"`
	FDsKnown    bool      `json:"fds_known"`
	HeapAlloc   uint64    `json:"heap_alloc"`
	HeapObjects uint64    `json:"heap_objects"`
}

// MicroCheck is one discovery observation. Final checks for a service that
// belongs to the micro mount are compared against the metrics of MetricsSide.
type MicroCheck struct {
	Phase         string            `json:"phase"`
	Service       string            `json:"service"`
	PublishedName string            `json:"published_name"`
	MountSide     string            `json:"mount_side,omitempty"`
	Subject       string            `json:"subject"`
	OK            bool              `json:"ok"`
	Error         string            `json:"error,omitempty"`
	Type          string            `json:"type,omitempty"`
	Name          string            `json:"name,omitempty"`
	Version       string            `json:"version,omitempty"`
	Description   string            `json:"description,omitempty"`
	Metadata      map[string]string `json:"metadata,omitempty"`
	Endpoints     int               `json:"endpoints,omitempty"`
	NumRequests   int64             `json:"num_requests,omitempty"`
	NumErrors     int64             `json:"num_errors,omitempty"`
	CheckedAt     time.Time         `json:"checked_at"`
}

// FaultSetAll is the default local fault catalogue for load runs.
var FaultSetAll = []string{
	"proxy-delay",
	"proxy-delay-c2s",
	"proxy-delay-s2c",
	"proxy-cut",
	"proxy-bandwidth",
	"proxy-flap",
	"nats-kill",
	"service-shutdown",
	"nats-stop",
	"max-payload",
	"client-cancel",
	"client-restart",
	"client-shutdown",
}

// FaultWindowsEnd returns the latest end time among completed windows.
func FaultWindowsEnd(windows []FaultWindow) time.Time {
	var end time.Time
	for _, w := range windows {
		if w.EndedAt.After(end) {
			end = w.EndedAt
		}
	}
	return end
}

// Violation is one oracle finding.
type Violation struct {
	Mode      string         `json:"mode"`
	Rule      string         `json:"rule"`
	CallID    string         `json:"call_id,omitempty"`
	Procedure string         `json:"procedure,omitempty"`
	Message   string         `json:"message"`
	Fields    map[string]any `json:"fields,omitempty"`
}

// BoundaryRecord is a server-side stream or handler that remained live at a
// metrics snapshot and is attributable to a connection-loss fault window:
// the matching client call ended with a connection-loss code while the fault
// was active, so the server can only be released by keepalive expiry or a
// later Shutdown. Known boundaries are reported separately from violations.
type BoundaryRecord struct {
	Kind       string   `json:"kind"`
	Side       string   `json:"side"`
	Procedure  string   `json:"procedure"`
	StreamID   string   `json:"stream_id"`
	CallID     string   `json:"call_id,omitempty"`
	ClientCode string   `json:"client_code"`
	Faults     []string `json:"faults"`
	AgeMS      float64  `json:"age_ms,omitempty"`
	Reason     string   `json:"reason"`
}

// OracleReport is the dual verdict over one run.
type OracleReport struct {
	Strict          []Violation      `json:"strict"`
	Lenient         []Violation      `json:"lenient"`
	KnownBoundaries []BoundaryRecord `json:"known_boundaries,omitempty"`
}

// Summary is the machine-readable report written next to the raw artifacts.
type Summary struct {
	SchemaVersion      string           `json:"schema_version"`
	Scenario           string           `json:"scenario"`
	Level              string           `json:"level"`
	Seed               uint64           `json:"seed"`
	Target             string           `json:"target"`
	TargetCommit       string           `json:"target_commit"`
	GoVersion          string           `json:"go_version"`
	NatsVersion        string           `json:"nats_version"`
	StartedAt          time.Time        `json:"started_at"`
	EndedAt            time.Time        `json:"ended_at"`
	DurationMS         float64          `json:"duration_ms"`
	Config             Config           `json:"config"`
	Services           int              `json:"services"`
	Workers            int              `json:"workers"`
	Calls              int              `json:"calls"`
	Outcomes           map[string]int   `json:"outcomes"`
	StrictPassed       bool             `json:"strict_passed"`
	LenientPassed      bool             `json:"lenient_passed"`
	StrictCount        int              `json:"strict_violations"`
	LenientCount       int              `json:"lenient_violations"`
	KnownBoundaryCount int              `json:"known_boundary_count"`
	Oracle             OracleReport     `json:"oracle"`
	Faults             []FaultWindow    `json:"faults"`
	Handlers           HandlerLifecycle `json:"handlers"`
	Warnings           []string         `json:"warnings,omitempty"`
}
