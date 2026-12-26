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
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectgzip"
	"connectrpc.com/connect/v2/connectproto"
	"github.com/chenjpu/connectnats"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/chenjpu/chaoslab/internal/model"
	"github.com/chenjpu/chaoslab/internal/rng"
)

const (
	callbackPanicWorkers = 2
	callbackPanicPacing  = 50 * time.Millisecond
	callbackSecretPrefix = "SECRET-PANIC-VALUE-"
)

type callbackVariant struct {
	name             string
	shape            string
	mode             string
	expectedCode     string
	expectedContains string
	streamCount      int
	payloadSize      int
	serverWindow     int
	clientWindow     int
}

var callbackVariants = []callbackVariant{
	{name: "handler-panic-unary", shape: model.ShapeUnary, mode: "server-handler-panic", expectedCode: "internal", expectedContains: "panic in server", streamCount: 1, payloadSize: 128},
	{name: "handler-panic-client", shape: model.ShapeClient, mode: "server-handler-panic", expectedCode: "internal", expectedContains: "panic in server", streamCount: 2, payloadSize: 128},
	{name: "handler-panic-server", shape: model.ShapeServer, mode: "server-handler-panic", expectedCode: "internal", expectedContains: "panic in server", streamCount: 4},
	{name: "handler-panic-bidi", shape: model.ShapeBidi, mode: "server-handler-panic", expectedCode: "internal", expectedContains: "panic in server", streamCount: 2, payloadSize: 128},

	{name: "server-codec-marshal-panic", shape: model.ShapeServer, mode: "server-codec-marshal", expectedCode: "internal", expectedContains: "panic in server", streamCount: 4},
	{name: "server-codec-unmarshal-panic", shape: model.ShapeClient, mode: "server-codec-unmarshal", expectedCode: "internal", expectedContains: "panic in server", streamCount: 2, payloadSize: 128},
	{name: "server-compressor-compress-panic", shape: model.ShapeServer, mode: "server-compressor-compress", expectedCode: "internal", expectedContains: "panic in server", streamCount: 4},
	{name: "server-compressor-decompress-panic", shape: model.ShapeClient, mode: "server-compressor-decompress", expectedCode: "internal", expectedContains: "panic in server", streamCount: 2, payloadSize: 2048},

	{name: "server-metrics-started-panic", shape: model.ShapeUnary, mode: "server-metrics-started", streamCount: 1, payloadSize: 128},
	{name: "server-metrics-ready-panic", shape: model.ShapeServer, mode: "server-metrics-ready", streamCount: 4},
	{name: "server-metrics-ended-panic", shape: model.ShapeClient, mode: "server-metrics-ended", streamCount: 2, payloadSize: 128},
	{name: "server-metrics-credit-panic", shape: model.ShapeServer, mode: "server-metrics-credit", streamCount: 8, clientWindow: 1},
	{name: "server-logger-panic", shape: model.ShapeBidi, mode: "server-logger-panic", expectedCode: "internal", expectedContains: "panic in server", streamCount: 2, payloadSize: 128},
	{name: "server-interceptor-panic", shape: model.ShapeUnary, mode: "server-interceptor-panic", expectedCode: "internal", expectedContains: "panic in server", streamCount: 1, payloadSize: 128},

	{name: "client-codec-marshal-panic", shape: model.ShapeClient, mode: "client-codec-marshal", expectedCode: "internal", expectedContains: "expected client hook panic", streamCount: 2, payloadSize: 128},
	{name: "client-codec-unmarshal-panic", shape: model.ShapeServer, mode: "client-codec-unmarshal", expectedCode: "internal", expectedContains: "expected client hook panic", streamCount: 4},
	{name: "client-compressor-compress-panic", shape: model.ShapeClient, mode: "client-compressor-compress", expectedCode: "internal", expectedContains: "expected client hook panic", streamCount: 2, payloadSize: 2048},
	{name: "client-compressor-decompress-panic", shape: model.ShapeBidi, mode: "client-compressor-decompress", expectedCode: "internal", expectedContains: "expected client hook panic", streamCount: 1, payloadSize: 2048},
	{name: "client-metrics-started-panic", shape: model.ShapeUnary, mode: "client-metrics-started", expectedCode: "internal", expectedContains: "expected client hook panic", streamCount: 1, payloadSize: 128},
	{name: "client-metrics-ready-panic", shape: model.ShapeServer, mode: "client-metrics-ready", streamCount: 4},
	{name: "client-metrics-ended-panic", shape: model.ShapeClient, mode: "client-metrics-ended", streamCount: 2, payloadSize: 128},
	{name: "client-metrics-credit-panic", shape: model.ShapeClient, mode: "client-metrics-credit", streamCount: 4, payloadSize: 128, serverWindow: 1},
	{name: "client-logger-panic", shape: model.ShapeBidi, mode: "client-logger-panic", streamCount: 2, payloadSize: 128},
	{name: "client-interceptor-panic", shape: model.ShapeServer, mode: "client-interceptor-panic", expectedCode: "internal", expectedContains: "expected client hook panic", streamCount: 2, payloadSize: 128},
}

func callbackVariantNames() []string {
	names := make([]string, 0, len(callbackVariants))
	for _, variant := range callbackVariants {
		names = append(names, variant.name)
	}
	return names
}

func callbackVariantByName(name string) (callbackVariant, bool) {
	for _, variant := range callbackVariants {
		if variant.name == name {
			return variant, true
		}
	}
	return callbackVariant{}, false
}

func (r *Runner) executeCallbackPanic(ctx context.Context) error {
	return r.executeFlowScenario(ctx, "callback-panic", callbackVariantNames(), r.runCallbackPanicLoad)
}

func (r *Runner) runCallbackPanicLoad(ctx context.Context) error {
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < r.cfg.Workers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			workerRNG := rng.New(rng.SeedFor(r.cfg.Seed, fmt.Sprintf("callback-panic:%d", workerID)))
			for callIdx := 0; ; callIdx++ {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				default:
				}
				index := (workerID + callIdx + int(r.cfg.Seed)) % len(callbackVariants)
				variant := callbackVariants[index]
				methodName := fmt.Sprintf("v%02d", index+1)
				// Each call uses its own service subtree so concurrent mounts
				// can never share a NATS queue group or deliver a request to a
				// mount that registered another variant's method.
				serviceName := fmt.Sprintf("callbackpanic.w%02dc%05d", workerID, callIdx)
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
					ID:                    fmt.Sprintf("callback-panic-%s-w%02d-c%05d", variant.name, workerID, callIdx),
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
					CallbackVariant:       variant.name,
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
				if err := sleepCtx(ctx, callbackPanicPacing); err != nil {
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

func callbackExpectedPanic(variant callbackVariant) bool {
	switch variant.mode {
	case "client-codec-marshal", "client-codec-unmarshal",
		"client-compressor-compress", "client-compressor-decompress",
		"client-metrics-started", "client-interceptor-panic":
		return true
	default:
		return false
	}
}

func (r *Runner) invokeCallbackPanic(ctx context.Context, method *MethodDef, plan callPlan) invokeResult {
	variant, ok := callbackVariantByName(plan.CallbackVariant)
	if !ok {
		return invokeResult{err: fmt.Errorf("unknown callback-panic variant %q", plan.CallbackVariant)}
	}
	secret := callbackSecretPrefix + variant.name
	var (
		hookEnabled atomic.Bool
		hookCalls   atomic.Int64
		hookOnce    sync.Once
	)
	hookEnabled.Store(true)
	var disableHook func(func())
	disableHook = func(fn func()) {
		hookOnce.Do(func() {
			hookEnabled.Store(false)
			if fn != nil {
				fn()
			}
		})
	}

	serverBase := r.metrics.MetricsForSide("server:callback")
	clientBase := r.metrics.MetricsForSide("client:callback")
	serverMode := ""
	clientMode := ""
	if strings.HasPrefix(variant.mode, "server-metrics-") {
		serverMode = strings.TrimPrefix(variant.mode, "server-metrics-")
	}
	if strings.HasPrefix(variant.mode, "client-metrics-") {
		clientMode = strings.TrimPrefix(variant.mode, "client-metrics-")
	}
	if variant.mode == "client-logger-panic" {
		clientMode = "ended"
	}
	if serverMode != "" {
		serverBase = panicMetrics(serverBase, serverMode, &hookEnabled, &hookCalls, secret)
	}
	if clientMode != "" {
		clientBase = panicMetrics(clientBase, clientMode, &hookEnabled, &hookCalls, secret)
	}
	serverTracked, serverTracker := connectnats.NewStreamTracker(serverBase)
	clientTracked, clientTracker := connectnats.NewStreamTracker(clientBase)

	serverConn, err := r.dedicatedNatsConn("chaos-callback-server")
	if err != nil {
		return invokeResult{err: err}
	}
	defer serverConn.Close()
	clientConn, err := r.dedicatedNatsConn("chaos-callback-client")
	if err != nil {
		return invokeResult{err: err}
	}
	defer clientConn.Close()

	handler := handlerFor(MethodDef{
		Name: method.Name, Shape: variant.shape, Behavior: model.BehaviorNormal, Spec: method.Spec,
	})
	switch {
	case variant.mode == "server-handler-panic" || variant.mode == "server-logger-panic":
		handler = func(context.Context, connect.Spec, connect.ServerStream) error {
			panic(secret)
		}
	case variant.mode == "client-metrics-credit":
		handler = callbackSlowReceiveHandler()
	}
	handler = r.observeHandler(handler)

	serverOpts := []connectnats.Option{connectnats.WithMetrics(serverTracked)}
	clientOpts := []connectnats.Option{connectnats.WithMetrics(clientTracked)}
	var (
		serverInterceptors []connect.ServerInterceptor
		clientInterceptors []connect.ClientInterceptor
		codec              *callbackPanicCodec
		compressor         *callbackPanicCompressor
	)
	switch variant.mode {
	case "server-codec-marshal", "server-codec-unmarshal":
		codec = &callbackPanicCodec{Codec: connectproto.NewBinaryCodec(), secret: secret}
		if variant.mode == "server-codec-marshal" {
			codec.panicMarshal.Store(true)
		} else {
			codec.panicUnmarshal.Store(true)
		}
		serverOpts = append(serverOpts, connectnats.WithCodecs(codec))
	case "client-codec-marshal", "client-codec-unmarshal":
		codec = &callbackPanicCodec{Codec: connectproto.NewBinaryCodec(), secret: secret}
		if variant.mode == "client-codec-marshal" {
			codec.panicMarshal.Store(true)
		} else {
			codec.panicUnmarshal.Store(true)
		}
		clientOpts = append(clientOpts, connectnats.WithCodecs(codec))
	case "server-compressor-compress", "server-compressor-decompress":
		compressor = &callbackPanicCompressor{Compressor: connectgzip.New(), secret: secret}
		if variant.mode == "server-compressor-compress" {
			compressor.panicCompress.Store(true)
			serverOpts = append(serverOpts, connectnats.WithCompressors(compressor), connectnats.WithCompressMinBytes(0))
		} else {
			compressor.panicDecompress.Store(true)
			serverOpts = append(serverOpts, connectnats.WithCompressors(compressor))
			clientOpts = append(clientOpts, connectnats.WithSendCompression("gzip"), connectnats.WithCompressMinBytes(0))
		}
	case "client-compressor-compress", "client-compressor-decompress":
		compressor = &callbackPanicCompressor{Compressor: connectgzip.New(), secret: secret}
		if variant.mode == "client-compressor-compress" {
			compressor.panicCompress.Store(true)
			clientOpts = append(clientOpts,
				connectnats.WithCompressors(compressor),
				connectnats.WithSendCompression("gzip"),
				connectnats.WithCompressMinBytes(0),
			)
		} else {
			compressor.panicDecompress.Store(true)
			clientOpts = append(clientOpts, connectnats.WithCompressors(compressor))
			serverOpts = append(serverOpts, connectnats.WithCompressMinBytes(0))
		}
	case "server-logger-panic":
		serverOpts = append(serverOpts, connectnats.WithLogger(slog.New(panickingLogHandler{})))
	case "client-logger-panic":
		clientOpts = append(clientOpts, connectnats.WithLogger(slog.New(panickingLogHandler{})))
	case "server-interceptor-panic":
		serverInterceptors = append(serverInterceptors, func(next connect.ServerFunc) connect.ServerFunc {
			return func(context.Context, connect.Spec, connect.ServerStream) error {
				panic(secret)
			}
		})
	case "client-interceptor-panic":
		clientInterceptors = append(clientInterceptors, func(next connect.ClientFunc) connect.ClientFunc {
			return func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
				if hookEnabled.Load() {
					panic(secret)
				}
				return next(ctx, spec)
			}
		})
	}
	if variant.serverWindow > 0 {
		serverOpts = append(serverOpts, connectnats.WithWindow(variant.serverWindow))
	}
	if variant.clientWindow > 0 {
		clientOpts = append(clientOpts, connectnats.WithWindow(variant.clientWindow))
	}

	server := connect.NewServer(serverInterceptors...)
	server.Register(connect.Method{Spec: method.Spec, Handler: handler})
	service, err := connectnats.Mount(serverConn, server, serverOpts...)
	if err != nil {
		return invokeResult{err: err}
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := service.Shutdown(shutdownCtx); err != nil {
			r.event("load", "callback-check", "callback-panic server shutdown failed", map[string]any{
				"variant": variant.name,
				"error":   err.Error(),
			})
		}
	}()
	transport, err := connectnats.NewTransport(clientConn, clientOpts...)
	if err != nil {
		return invokeResult{err: err}
	}
	defer func() { _ = transport.Close() }()
	client := connect.NewClient(transport, clientInterceptors...)

	invokeOnce := func(callCtx context.Context) invokeResult {
		switch variant.shape {
		case model.ShapeUnary:
			return invokeUnary(callCtx, client, plan, method)
		case model.ShapeClient:
			return invokeClientStream(callCtx, client, plan, method)
		case model.ShapeServer:
			return invokeServerStream(callCtx, client, plan, method)
		default:
			return invokeBidi(callCtx, client, plan, method)
		}
	}

	if callbackExpectedPanic(variant) {
		var (
			recovered any
			out       invokeResult
		)
		func() {
			defer func() { recovered = recover() }()
			out = invokeOnce(ctx)
		}()
		if recovered == nil {
			return invokeResult{err: fmt.Errorf("callback-panic %s: expected panic %q, call returned %v", variant.name, secret, out.err)}
		}
		if recovered != secret {
			return invokeResult{err: fmt.Errorf("callback-panic %s: panic value = %v, want %s", variant.name, recovered, secret)}
		}
		if !waitTrackerZero(clientTracker, 2*time.Second) || !waitTrackerZero(serverTracker, 2*time.Second) {
			return invokeResult{err: fmt.Errorf("callback-panic %s: tracker not drained after panic: client live=%d server live=%d",
				variant.name, clientTracker.Live(), serverTracker.Live())}
		}
		if variant.mode == "client-interceptor-panic" {
			if clientTracker.Started() != 0 || clientTracker.Ended() != 0 {
				return invokeResult{err: fmt.Errorf("callback-panic %s: interceptor panic created %d/%d streams",
					variant.name, clientTracker.Started(), clientTracker.Ended())}
			}
		} else if clientTracker.Started() == 0 || clientTracker.Ended() != clientTracker.Started() {
			return invokeResult{err: fmt.Errorf("callback-panic %s: stream callbacks = %d/%d, want paired non-zero",
				variant.name, clientTracker.Started(), clientTracker.Ended())}
		}
		disableHook(func() {
			if codec != nil {
				codec.panicMarshal.Store(false)
				codec.panicUnmarshal.Store(false)
			}
			if compressor != nil {
				compressor.panicCompress.Store(false)
				compressor.panicDecompress.Store(false)
			}
		})
		followCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		followCtx, _ = connect.NewClientContext(followCtx)
		follow := invokeOnce(followCtx)
		if follow.err != nil {
			return invokeResult{err: fmt.Errorf("callback-panic %s: follow-up call after hook panic failed: %w", variant.name, follow.err)}
		}
		if !waitTrackerZero(clientTracker, 2*time.Second) || !waitTrackerZero(serverTracker, 2*time.Second) {
			return invokeResult{err: fmt.Errorf("callback-panic %s: tracker not drained after follow-up: client live=%d server live=%d",
				variant.name, clientTracker.Live(), serverTracker.Live())}
		}
		r.event("load", "callback-check", "expected client hook panic recovered and transport reused", map[string]any{
			"variant":        variant.name,
			"client_started": clientTracker.Started(),
			"client_ended":   clientTracker.Ended(),
			"server_started": serverTracker.Started(),
			"server_ended":   serverTracker.Ended(),
			"handler_calls":  hookCalls.Load(),
			"follow_up":      "ok",
		})
		return invokeResult{err: connect.NewError(connect.CodeInternal, "expected client hook panic: "+variant.name+" recovered")}
	}

	out := invokeOnce(ctx)
	if !waitTrackerZero(clientTracker, 2*time.Second) || !waitTrackerZero(serverTracker, 2*time.Second) {
		return invokeResult{err: fmt.Errorf("callback-panic %s: tracker not drained: client live=%d server live=%d",
			variant.name, clientTracker.Live(), serverTracker.Live())}
	}
	if out.err != nil && strings.Contains(out.err.Error(), secret) {
		return invokeResult{err: fmt.Errorf("callback-panic %s: peer error leaked panic secret", variant.name)}
	}
	if serverMode != "" || clientMode != "" {
		if err := waitHookCalls(&hookCalls, 1, time.Second); err != nil {
			return invokeResult{err: fmt.Errorf("callback-panic %s: panicking %s metrics callback was never invoked: %w", variant.name, variant.mode, err)}
		}
	}
	if (variant.mode == "server-metrics-started" || variant.mode == "server-metrics-ready" ||
		variant.mode == "server-metrics-ended" || variant.mode == "server-metrics-credit") && serverTracker.Started() == 0 {
		return invokeResult{err: fmt.Errorf("callback-panic %s: server stream did not start", variant.name)}
	}
	if (variant.mode == "client-metrics-ready" || variant.mode == "client-metrics-ended" ||
		variant.mode == "client-metrics-credit" || variant.mode == "client-logger-panic") && clientTracker.Started() == 0 {
		return invokeResult{err: fmt.Errorf("callback-panic %s: client stream did not start", variant.name)}
	}
	r.event("load", "callback-check", "callback-panic variant completed", map[string]any{
		"variant":        variant.name,
		"error":          errorString(out.err),
		"client_started": clientTracker.Started(),
		"client_ended":   clientTracker.Ended(),
		"server_started": serverTracker.Started(),
		"server_ended":   serverTracker.Ended(),
		"hook_calls":     hookCalls.Load(),
	})
	return out
}

func waitTrackerZero(tracker *connectnats.StreamTracker, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for tracker.Live() != 0 {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
	return true
}

func waitHookCalls(calls *atomic.Int64, want int64, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for calls.Load() < want {
		if time.Now().After(deadline) {
			return fmt.Errorf("hook calls = %d, want at least %d", calls.Load(), want)
		}
		time.Sleep(time.Millisecond)
	}
	return nil
}

func panicMetrics(base connectnats.Metrics, which string, enabled *atomic.Bool, calls *atomic.Int64, secret string) connectnats.Metrics {
	fire := func() {
		if enabled.Load() {
			calls.Add(1)
			panic(secret)
		}
	}
	switch which {
	case "started":
		orig := base.StreamStarted
		base.StreamStarted = func(info connectnats.StreamMetrics) {
			if orig != nil {
				orig(info)
			}
			fire()
		}
	case "ready":
		orig := base.StreamReady
		base.StreamReady = func(info connectnats.StreamMetrics, latency time.Duration) {
			if orig != nil {
				orig(info, latency)
			}
			fire()
		}
	case "ended":
		orig := base.StreamEnded
		base.StreamEnded = func(info connectnats.StreamMetrics, err *connect.Error) {
			if orig != nil {
				orig(info, err)
			}
			fire()
		}
	case "credit":
		orig := base.CreditBlocked
		base.CreditBlocked = func(info connectnats.StreamMetrics) {
			if orig != nil {
				orig(info)
			}
			fire()
		}
	}
	return base
}

func callbackSlowReceiveHandler() connect.ServerFunc {
	return func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
		prepareMeta(ctx)
		time.Sleep(80 * time.Millisecond)
		var buf bytes.Buffer
		for {
			var req wrapperspb.BytesValue
			err := stream.Receive(&req)
			if errors.Is(err, io.EOF) {
				return stream.Send(&wrapperspb.BytesValue{Value: buf.Bytes()})
			}
			if err != nil {
				return err
			}
			buf.Write(req.Value)
		}
	}
}

type callbackPanicCodec struct {
	connect.Codec
	panicMarshal   atomic.Bool
	panicUnmarshal atomic.Bool
	secret         string
}

func (c *callbackPanicCodec) MarshalWrite(ctx context.Context, dst io.Writer, msg any) error {
	if c.panicMarshal.Load() {
		panic(c.secret)
	}
	return c.Codec.MarshalWrite(ctx, dst, msg)
}

func (c *callbackPanicCodec) UnmarshalRead(ctx context.Context, src io.Reader, msg any) error {
	if c.panicUnmarshal.Load() {
		panic(c.secret)
	}
	return c.Codec.UnmarshalRead(ctx, src, msg)
}

type callbackPanicCompressor struct {
	connect.Compressor
	panicCompress   atomic.Bool
	panicDecompress atomic.Bool
	secret          string
}

func (c *callbackPanicCompressor) Compress(dst io.Writer) (io.WriteCloser, error) {
	if c.panicCompress.Load() {
		panic(c.secret)
	}
	return c.Compressor.Compress(dst)
}

func (c *callbackPanicCompressor) Decompress(src io.Reader) (io.ReadCloser, error) {
	if c.panicDecompress.Load() {
		panic(c.secret)
	}
	return c.Compressor.Decompress(src)
}

type panickingLogHandler struct{}

func (panickingLogHandler) Enabled(context.Context, slog.Level) bool { return true }
func (panickingLogHandler) Handle(context.Context, slog.Record) error {
	panic("chaoslab callback-panic logger handler panic")
}
func (h panickingLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h panickingLogHandler) WithGroup(string) slog.Handler      { return h }
