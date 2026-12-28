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
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/chenjpu/chaoslab/internal/model"
	"github.com/chenjpu/chaoslab/internal/rng"
)

const (
	resourceLimitsWorkers  = 2
	resourceLimitsServices = 5
	resourceLimitsPacing   = 20 * time.Millisecond
	limitsBudget           = 12
	limitsAtBudgetValue    = 10 // BytesValue value length whose proto encoding is 12 bytes
	limitsOverBudgetValue  = 11 // BytesValue value length whose proto encoding is 13 bytes
	limitsLargePayload     = 200
)

// limitsVariant is one row of the #18 resource-limit and option matrix.
type limitsVariant struct {
	name             string
	shape            string
	expectedCode     string
	expectedContains string
	streamCount      int
	payloadSize      int
	requireHandler   bool
}

var resourceLimitsVariants = []limitsVariant{
	// Concurrency and admission.
	{name: "server-concurrent-slot", shape: model.ShapeUnary, expectedCode: "resource_exhausted", expectedContains: "concurrent calls", streamCount: 1, payloadSize: 32, requireHandler: true},
	{name: "client-concurrent-slot", shape: model.ShapeServer, expectedCode: "resource_exhausted", expectedContains: "concurrent calls", streamCount: 1, payloadSize: 0, requireHandler: true},
	{name: "unary-deadline-required", shape: model.ShapeUnary, expectedCode: "invalid_argument", expectedContains: "requires a deadline", streamCount: 1, payloadSize: 16, requireHandler: true},

	// Byte budgets.
	{name: "server-read-max", shape: model.ShapeUnary, expectedCode: "resource_exhausted", streamCount: 1, payloadSize: limitsOverBudgetValue, requireHandler: true},
	{name: "server-stream-max", shape: model.ShapeUnary, expectedCode: "resource_exhausted", streamCount: 1, payloadSize: limitsOverBudgetValue, requireHandler: true},
	{name: "client-read-max", shape: model.ShapeUnary, expectedCode: "resource_exhausted", streamCount: 1, payloadSize: 1},
	{name: "client-stream-max", shape: model.ShapeUnary, expectedCode: "resource_exhausted", streamCount: 1, payloadSize: 1},
	{name: "client-send-max", shape: model.ShapeUnary, expectedCode: "resource_exhausted", streamCount: 1, payloadSize: limitsOverBudgetValue, requireHandler: true},
	{name: "server-send-max", shape: model.ShapeUnary, expectedCode: "resource_exhausted", streamCount: 1, payloadSize: 1, requireHandler: true},
	{name: "header-max-request", shape: model.ShapeUnary, expectedCode: "resource_exhausted", expectedContains: "header", streamCount: 1, payloadSize: 4, requireHandler: true},
	{name: "header-max-response", shape: model.ShapeUnary, expectedCode: "resource_exhausted", expectedContains: "header", streamCount: 1, payloadSize: 4},
	{name: "compress-at-threshold", shape: model.ShapeUnary, streamCount: 1, payloadSize: limitsLargePayload, requireHandler: true},
	{name: "below-threshold-oversized", shape: model.ShapeUnary, expectedCode: "resource_exhausted", streamCount: 1, payloadSize: limitsLargePayload},

	// Flow control and timing.
	{name: "window-one-credit", shape: model.ShapeClient, streamCount: 2, payloadSize: 3, requireHandler: true},
	{name: "window-zero-burst", shape: model.ShapeClient, streamCount: 32, payloadSize: 4, requireHandler: true},
	{name: "stream-max-exact", shape: model.ShapeClient, streamCount: 2, payloadSize: 2, requireHandler: true},
	{name: "open-embedded-over-budget", shape: model.ShapeClient, expectedCode: "resource_exhausted", expectedContains: "stream buffered", streamCount: 1, payloadSize: 100},
	{name: "client-send-stall", shape: model.ShapeClient, expectedCode: "resource_exhausted", expectedContains: "send stalled", streamCount: 2, payloadSize: 3, requireHandler: true},
	{name: "server-send-stall", shape: model.ShapeServer, expectedCode: "resource_exhausted", expectedContains: "send stalled", streamCount: 2, payloadSize: 0, requireHandler: true},
	{name: "stream-idle-timeout", shape: model.ShapeServer, expectedCode: "deadline_exceeded", expectedContains: "no progress", streamCount: 1, payloadSize: 0, requireHandler: true},
	{name: "keepalive-symmetric-ok", shape: model.ShapeServer, streamCount: 1, payloadSize: 0, requireHandler: true},
	{name: "keepalive-one-sided", shape: model.ShapeServer, expectedCode: "unavailable", expectedContains: "no frame", streamCount: 1, payloadSize: 0, requireHandler: true},
	{name: "max-call-duration", shape: model.ShapeServer, expectedCode: "deadline_exceeded", expectedContains: "call deadline expired", streamCount: 1, payloadSize: 0, requireHandler: true},

	// Codec, compression, metadata, and framed protocol budgets.
	{name: "codec-json", shape: model.ShapeUnary, streamCount: 1, payloadSize: 16, requireHandler: true},
	{name: "compression-gzip", shape: model.ShapeUnary, streamCount: 1, payloadSize: 64, requireHandler: true},
	{name: "unknown-request-encoding", shape: model.ShapeUnary, expectedCode: "unimplemented", expectedContains: "unknown compression", streamCount: 1, payloadSize: 4},
	{name: "bad-gzip-request", shape: model.ShapeUnary, expectedCode: "internal", expectedContains: "decompress", streamCount: 1, payloadSize: 4},
	{name: "metadata-passthrough", shape: model.ShapeUnary, streamCount: 1, payloadSize: 16, requireHandler: true},
	{name: "duplicate-header-canonicalization", shape: model.ShapeUnary, expectedCode: "internal", expectedContains: "duplicate header", streamCount: 1, payloadSize: 4},
	{name: "framed-response-header-budget", shape: model.ShapeServer, expectedCode: "resource_exhausted", expectedContains: "header", streamCount: 1, payloadSize: 0, requireHandler: true},
	{name: "framed-trailer-unbounded", shape: model.ShapeServer, streamCount: 0, payloadSize: 0, requireHandler: true},
	{name: "framed-response-metadata-budget", shape: model.ShapeBidi, expectedCode: "resource_exhausted", expectedContains: "response metadata", streamCount: 1, payloadSize: 4},
	{name: "unknown-response-encoding", shape: model.ShapeBidi, expectedCode: "unimplemented", expectedContains: "unknown response encoding", streamCount: 1, payloadSize: 4},
	{name: "compressed-identity-frame", shape: model.ShapeBidi, expectedCode: "internal", expectedContains: "Connect-Compressed", streamCount: 1, payloadSize: 4},
}

func resourceLimitsVariantNames() []string {
	names := make([]string, 0, len(resourceLimitsVariants))
	for _, variant := range resourceLimitsVariants {
		names = append(names, variant.name)
	}
	return names
}

func limitsVariantByName(name string) (limitsVariant, bool) {
	for _, variant := range resourceLimitsVariants {
		if variant.name == name {
			return variant, true
		}
	}
	return limitsVariant{}, false
}

func (r *Runner) executeResourceLimits(ctx context.Context) error {
	return r.executeFlowScenario(ctx, "resource-limits", resourceLimitsVariantNames(), r.runResourceLimitsLoad)
}

func (r *Runner) runResourceLimitsLoad(ctx context.Context) error {
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < r.cfg.Workers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			workerRNG := rng.New(rng.SeedFor(r.cfg.Seed, fmt.Sprintf("resource-limits:%d", workerID)))
			for callIdx := 0; ; callIdx++ {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				default:
				}
				index := (workerID + callIdx + int(r.cfg.Seed)) % len(resourceLimitsVariants)
				variant := resourceLimitsVariants[index]
				methodName := fmt.Sprintf("v%02d", index+1)
				// Each call owns its service subtree so concurrent mounts can
				// never share a queue group or deliver a request to a mount with
				// different option limits.
				serviceName := fmt.Sprintf("limits.w%02dc%05d", workerID, callIdx)
				procedure := "/" + serviceName + "/" + methodName
				method := &MethodDef{
					Name:     methodName,
					Shape:    variant.shape,
					Behavior: model.BehaviorNormal,
					Spec: connect.Spec{
						Procedure:  procedure,
						StreamType: StreamType(variant.shape),
					},
				}
				plan := callPlan{
					ID:                    fmt.Sprintf("resource-limits-%s-w%02d-c%05d", variant.name, workerID, callIdx),
					Phase:                 "load",
					ServiceIdx:            0,
					MethodIdx:             0,
					Shape:                 variant.shape,
					Behavior:              model.BehaviorNormal,
					PayloadSeed:           workerRNG.Uint64(),
					StreamCount:           variant.streamCount,
					ExpectedCode:          variant.expectedCode,
					ExpectedErrorContains: variant.expectedContains,
					Timeout:               r.cfg.CallTimeout,
					LimitsVariant:         variant.name,
					MethodOverride:        method,
					ServiceOverride:       serviceName,
				}
				switch variant.shape {
				case model.ShapeUnary:
					plan.PayloadSizes = []int{variant.payloadSize}
				case model.ShapeClient, model.ShapeBidi:
					plan.PayloadSizes = make([]int, variant.streamCount)
					for j := range plan.PayloadSizes {
						plan.PayloadSizes[j] = variant.payloadSize
					}
				}
				r.executeCall(plan)
				if err := sleepCtx(ctx, resourceLimitsPacing); err != nil {
					return
				}
			}
		}(i)
	}
	timer := time.NewTimer(r.cfg.Duration)
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
	timer.Stop()
	close(stop)
	wg.Wait()
	return ctx.Err()
}

// limitsMethod pairs one isolated method spec with the handler that enforces
// the variant's server-side option.
type limitsMethod struct {
	spec    connect.Spec
	handler connect.ServerFunc
}

// limitsSession owns the isolated server/client connections, metrics trackers,
// and handler accounting for one variant invocation.
type limitsSession struct {
	r             *Runner
	method        *MethodDef
	serverConn    *nats.Conn
	clientConn    *nats.Conn
	serverMetrics connectnats.Metrics
	clientMetrics connectnats.Metrics
	serverTracker *connectnats.StreamTracker
	clientTracker *connectnats.StreamTracker
	active        atomic.Int64
	invoked       atomic.Int64
	service       *connectnats.Service
	transport     *connectnats.Transport
	client        *connect.Client
}

func (r *Runner) invokeResourceLimits(ctx context.Context, method *MethodDef, plan callPlan) invokeResult {
	variant, ok := limitsVariantByName(plan.LimitsVariant)
	if !ok {
		return invokeResult{err: fmt.Errorf("unknown resource-limits variant %q", plan.LimitsVariant)}
	}
	serverConn, err := r.dedicatedNatsConn("chaos-limits-server")
	if err != nil {
		return invokeResult{err: err}
	}
	defer serverConn.Close()
	clientConn, err := r.dedicatedNatsConn("chaos-limits-client")
	if err != nil {
		return invokeResult{err: err}
	}
	defer clientConn.Close()

	serverMetrics, serverTracker := connectnats.NewStreamTracker(r.metrics.MetricsForSide("server:limits"))
	clientMetrics, clientTracker := connectnats.NewStreamTracker(r.metrics.MetricsForSide("client:limits"))
	s := &limitsSession{
		r:             r,
		method:        method,
		serverConn:    serverConn,
		clientConn:    clientConn,
		serverMetrics: serverMetrics,
		clientMetrics: clientMetrics,
		serverTracker: serverTracker,
		clientTracker: clientTracker,
	}

	out, runErr := r.runLimitsVariant(ctx, s, variant, method, plan)
	if runErr == nil {
		runErr = s.waitDrained(2 * time.Second)
	}
	if runErr == nil && variant.requireHandler && s.invoked.Load() == 0 {
		runErr = errors.New("expected the server handler to run")
	}
	cleanupErr := s.cleanup()
	if runErr == nil && cleanupErr != nil {
		runErr = cleanupErr
	}
	if runErr != nil {
		out.err = connect.NewError(connect.CodeInternal, fmt.Sprintf("resource-limits %s: %v", variant.name, runErr))
	}
	code := ""
	if out.err != nil {
		code, _, _ = classifyError(out.err)
	}
	r.event("load", "limits-check", "resource-limits variant completed", map[string]any{
		"variant":             variant.name,
		"shape":               variant.shape,
		"expected_code":       variant.expectedCode,
		"error":               errorString(out.err),
		"error_code":          code,
		"handler_invocations": s.invoked.Load(),
		"handler_active":      s.active.Load(),
		"client_started":      clientTracker.Started(),
		"client_ended":        clientTracker.Ended(),
		"client_live":         clientTracker.Live(),
		"server_started":      serverTracker.Started(),
		"server_ended":        serverTracker.Ended(),
		"server_live":         serverTracker.Live(),
		"drain_error":         errorString(runErr),
	})
	return out
}

func (s *limitsSession) track(handler connect.ServerFunc) connect.ServerFunc {
	tracked := s.r.observeHandler(handler)
	return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
		s.invoked.Add(1)
		s.active.Add(1)
		defer s.active.Add(-1)
		return tracked(ctx, spec, stream)
	}
}

func (s *limitsSession) mount(methods []limitsMethod, opts ...connectnats.Option) error {
	server := connect.NewServer()
	for _, method := range methods {
		server.Register(connect.Method{Spec: method.spec, Handler: s.track(method.handler)})
	}
	all := []connectnats.Option{connectnats.WithMetrics(s.serverMetrics)}
	all = append(all, opts...)
	service, err := connectnats.Mount(s.serverConn, server, all...)
	if err != nil {
		return fmt.Errorf("mount isolated limits service: %w", err)
	}
	s.service = service
	return nil
}

func (s *limitsSession) connect(opts ...connectnats.Option) error {
	all := []connectnats.Option{connectnats.WithMetrics(s.clientMetrics)}
	all = append(all, opts...)
	transport, err := connectnats.NewTransport(s.clientConn, all...)
	if err != nil {
		return fmt.Errorf("new isolated limits transport: %w", err)
	}
	s.transport = transport
	s.client = connect.NewClient(transport)
	return nil
}

func (s *limitsSession) sideSpec(shape, suffix string) connect.Spec {
	procedure := s.method.Spec.Procedure
	slash := strings.LastIndex(procedure, "/")
	if slash < 0 {
		return connect.Spec{Procedure: procedure + suffix, StreamType: StreamType(shape)}
	}
	return connect.Spec{
		Procedure:  procedure[:slash+1] + suffix,
		StreamType: StreamType(shape),
	}
}

func (s *limitsSession) waitDrained(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		if s.active.Load() == 0 &&
			s.clientTracker.Live() == 0 && s.serverTracker.Live() == 0 &&
			s.clientTracker.Started() == s.clientTracker.Ended() &&
			s.serverTracker.Started() == s.serverTracker.Ended() {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf(
				"resources not drained: handlers_active=%d client_live=%d server_live=%d",
				s.active.Load(), s.clientTracker.Live(), s.serverTracker.Live(),
			)
		}
		time.Sleep(time.Millisecond)
	}
}

func (s *limitsSession) cleanup() error {
	var errs []error
	if s.transport != nil {
		if err := s.transport.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close isolated transport: %w", err))
		}
		s.transport = nil
	}
	if s.service != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := s.service.Shutdown(ctx)
		cancel()
		if err != nil {
			errs = append(errs, fmt.Errorf("shutdown isolated service: %w", err))
		}
		s.service = nil
	}
	return errors.Join(errs...)
}

func (r *Runner) runLimitsVariant(ctx context.Context, s *limitsSession, variant limitsVariant, method *MethodDef, plan callPlan) (invokeResult, error) {
	switch variant.name {
	// Concurrency and admission.
	case "server-concurrent-slot":
		return r.limitsServerConcurrentSlot(ctx, s, variant, method, plan)
	case "client-concurrent-slot":
		return r.limitsClientConcurrentSlot(ctx, s, variant, method, plan)
	case "unary-deadline-required":
		return r.limitsUnaryDeadlineRequired(ctx, s, variant, method, plan)
	// Byte budgets.
	case "server-read-max":
		return r.limitsServerReadMax(ctx, s, variant, method, plan)
	case "server-stream-max":
		return r.limitsServerStreamMax(ctx, s, variant, method, plan)
	case "client-read-max":
		return r.limitsClientReadOrStreamMax(ctx, s, variant, method, plan, false)
	case "client-stream-max":
		return r.limitsClientReadOrStreamMax(ctx, s, variant, method, plan, true)
	case "client-send-max":
		return r.limitsClientSendMax(ctx, s, variant, method, plan)
	case "server-send-max":
		return r.limitsServerSendMax(ctx, s, variant, method, plan)
	case "header-max-request":
		return r.limitsHeaderMaxRequest(ctx, s, variant, method, plan)
	case "header-max-response":
		return r.limitsHeaderMaxResponse(ctx, s, variant, method, plan)
	case "compress-at-threshold", "below-threshold-oversized":
		return r.limitsCompressThreshold(ctx, s, variant, method, plan)
	// Flow control and timing.
	case "window-one-credit":
		return r.limitsWindowOneCredit(ctx, s, variant, method, plan)
	case "window-zero-burst":
		return r.limitsWindowZeroBurst(ctx, s, variant, method, plan)
	case "stream-max-exact":
		return r.limitsStreamMaxExact(ctx, s, variant, method, plan)
	case "open-embedded-over-budget":
		return r.limitsOpenEmbeddedOverBudget(ctx, s, variant, method, plan)
	case "client-send-stall":
		return r.limitsClientSendStall(ctx, s, variant, method, plan)
	case "server-send-stall":
		return r.limitsServerSendStall(ctx, s, variant, method, plan)
	case "stream-idle-timeout":
		return r.limitsStreamIdleTimeout(ctx, s, variant, method, plan)
	case "keepalive-symmetric-ok":
		return r.limitsKeepaliveSymmetric(ctx, s, variant, method, plan)
	case "keepalive-one-sided":
		return r.limitsKeepaliveOneSided(ctx, s, variant, method, plan)
	case "max-call-duration":
		return r.limitsMaxCallDuration(ctx, s, variant, method, plan)
	// Codec, compression, metadata, and framed protocol budgets.
	case "codec-json":
		return r.limitsCodecJSON(ctx, s, variant, method, plan)
	case "compression-gzip":
		return r.limitsCompressionGzip(ctx, s, variant, method, plan)
	case "unknown-request-encoding":
		return r.limitsUnknownRequestEncoding(ctx, s, variant, method, plan)
	case "bad-gzip-request":
		return r.limitsBadGzipRequest(ctx, s, variant, method, plan)
	case "metadata-passthrough":
		return r.limitsMetadataPassthrough(ctx, s, variant, method, plan)
	case "duplicate-header-canonicalization":
		return r.limitsDuplicateHeaderCanonicalization(ctx, s, variant, method, plan)
	case "framed-response-header-budget":
		return r.limitsFramedResponseHeaderBudget(ctx, s, variant, method, plan)
	case "framed-trailer-unbounded":
		return r.limitsFramedTrailerUnbounded(ctx, s, variant, method, plan)
	case "framed-response-metadata-budget":
		return r.limitsFramedResponseMetadataBudget(ctx, s, variant, method, plan)
	case "unknown-response-encoding":
		return r.limitsUnknownResponseEncoding(ctx, s, variant, method, plan)
	case "compressed-identity-frame":
		return r.limitsCompressedIdentityFrame(ctx, s, variant, method, plan)
	default:
		return invokeResult{}, fmt.Errorf("unknown resource-limits variant %q", variant.name)
	}
}

func limitsSubject(procedure string) string {
	trimmed := strings.TrimPrefix(procedure, "/")
	service, method, ok := strings.Cut(trimmed, "/")
	if !ok {
		return "connect.rpc." + trimmed
	}
	return "connect.rpc." + service + "." + strings.ReplaceAll(method, "/", ".")
}

// limitsCallToken flattens a unique procedure into one NATS token. The raw
// inbox helpers need one transport token, one stream token, and the resp/req
// suffix; using the procedure keeps the stream token unique per call so the
// shared metrics side never sees two live streams with the same ID.
func limitsCallToken(procedure string) string {
	trimmed := strings.TrimPrefix(procedure, "/")
	return strings.NewReplacer("/", "_", ".", "_").Replace(trimmed)
}

func limitsReplySubject(procedure string) string {
	return "_INBOX.lim." + limitsCallToken(procedure) + ".resp"
}

func limitsRequestInbox(procedure string) string {
	return "_INBOX.lim." + limitsCallToken(procedure) + ".req"
}

func limitsRawResponder(r *Runner, subject string, reply func(*nats.Conn, *nats.Msg)) (*nats.Conn, error) {
	conn, err := r.dedicatedNatsConn("chaos-limits-raw")
	if err != nil {
		return nil, err
	}
	if _, err := conn.Subscribe(subject, func(msg *nats.Msg) {
		if msg.Reply == "" {
			return
		}
		reply(conn, msg)
	}); err != nil {
		conn.Close()
		return nil, err
	}
	if err := conn.Flush(); err != nil {
		conn.Close()
		return nil, err
	}
	return conn, nil
}

func limitsRawRequest(conn *nats.Conn, subject, replySubject string, headers map[string][]string, data []byte) (*nats.Msg, error) {
	sub, err := conn.SubscribeSync(replySubject)
	if err != nil {
		return nil, err
	}
	defer func() { _ = sub.Unsubscribe() }()
	if err := conn.Flush(); err != nil {
		return nil, err
	}
	if err := conn.PublishMsg(&nats.Msg{
		Subject: subject,
		Reply:   replySubject,
		Header:  nats.Header(headers),
		Data:    data,
	}); err != nil {
		return nil, err
	}
	if err := conn.Flush(); err != nil {
		return nil, err
	}
	return sub.NextMsg(2 * time.Second)
}

func limitsRawReplyError(msg *nats.Msg) error {
	if msg == nil {
		return nil
	}
	codeText := msg.Header.Get("Connect-Error-Code")
	if codeText == "" {
		return nil
	}
	var code connect.Code
	if err := code.UnmarshalText([]byte(codeText)); err != nil {
		code = connect.CodeUnknown
	}
	return connect.NewError(code, msg.Header.Get("Connect-Error-Message"))
}

func limitsProtoValue(valueLen int) []byte {
	data, err := proto.Marshal(&wrapperspb.BytesValue{Value: bytes.Repeat([]byte("a"), valueLen)})
	if err != nil {
		return nil
	}
	return data
}

func limitsProtoPayloadOfSize(size int) ([]byte, error) {
	for n := 0; n <= size; n++ {
		data, err := proto.Marshal(&wrapperspb.BytesValue{Value: bytes.Repeat([]byte("a"), n)})
		if err == nil && len(data) == size {
			return data, nil
		}
	}
	return nil, fmt.Errorf("no BytesValue marshals to %d bytes", size)
}

func limitsGzip(data []byte) ([]byte, error) {
	var buf bytes.Buffer
	writer := gzip.NewWriter(&buf)
	if _, err := writer.Write(data); err != nil {
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func limitsCallUnary(ctx context.Context, client *connect.Client, spec connect.Spec, payload []byte) error {
	var res wrapperspb.BytesValue
	return client.CallUnary(ctx, spec, &wrapperspb.BytesValue{Value: payload}, &res)
}

func limitsCallServerStream(ctx context.Context, client *connect.Client, spec connect.Spec, count uint64) error {
	stream, err := client.CallServerStream(ctx, spec, &wrapperspb.UInt64Value{Value: count})
	if err != nil {
		return err
	}
	defer safeClose(stream)
	for {
		var res wrapperspb.UInt64Value
		err := stream.Receive(&res)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func limitsTimeout(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}

func limitsReadyHeaders(requestInbox string, extra map[string][]string) map[string][]string {
	headers := map[string][]string{
		"Connect-Frame":            {"ready"},
		"Connect-Protocol-Version": {"1"},
		"Connect-Codec":            {"proto"},
		"Connect-Content-Encoding": {"identity"},
		"Connect-Window":           {"16"},
		"Connect-Request-Subject":  {requestInbox},
	}
	for key, values := range extra {
		headers[key] = values
	}
	return headers
}

func limitsPublishRawFrame(conn *nats.Conn, subject string, headers map[string][]string, data []byte) {
	_ = conn.PublishMsg(&nats.Msg{Subject: subject, Header: nats.Header(headers), Data: data})
}

func limitsCloseOnce(ch chan struct{}) func() {
	var once sync.Once
	return func() { once.Do(func() { close(ch) }) }
}

func limitsWaitChannel(ch <-chan error, timeout time.Duration) (error, bool) {
	select {
	case err := <-ch:
		return err, true
	case <-time.After(timeout):
		return nil, false
	}
}
