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

// This file holds the second batch of resource-limits probes: windows, buffers,
// send stalls, idle deadlines, keepalive symmetry, metadata and compression
// boundaries. Every test is gated by CHAOSLAB_REPRO=1.

package optionmatrix

import (
	"context"
	"errors"
	"io"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectgzip"
	"github.com/chenjpu/connectnats"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

var probeBidiSpec = connect.Spec{Procedure: "/probe.Frame/Bidi", StreamType: connect.StreamTypeBidi}

const probeBidiSubject = "connect.rpc.probe.Frame.Bidi"

func TestProbeWindowAndReadBufferMatrix(t *testing.T) {
	requireRepro(t)

	t.Run("option validation", func(t *testing.T) {
		url := startNATS(t)
		conn := connectNATS(t, url)
		cases := []struct {
			name    string
			opts    []connectnats.Option
			wantErr bool
		}{
			{name: "negative window", opts: []connectnats.Option{connectnats.WithWindow(-1)}, wantErr: true},
			{name: "window zero without stream max", opts: []connectnats.Option{connectnats.WithWindow(0)}, wantErr: true},
			{name: "window zero with empty read buffer", opts: []connectnats.Option{connectnats.WithWindow(0), connectnats.WithStreamMaxBytes(1 << 20), connectnats.WithReadBuffer(0)}, wantErr: true},
			{name: "window zero with read buffer one", opts: []connectnats.Option{connectnats.WithWindow(0), connectnats.WithStreamMaxBytes(1 << 20), connectnats.WithReadBuffer(1)}},
			{name: "window above implementation max", opts: []connectnats.Option{connectnats.WithWindow(2147483647)}, wantErr: true},
			{name: "read buffer above implementation max", opts: []connectnats.Option{connectnats.WithReadBuffer(2147483647)}, wantErr: true},
			{name: "negative read max", opts: []connectnats.Option{connectnats.WithReadMaxBytes(-1)}, wantErr: true},
			{name: "negative send max", opts: []connectnats.Option{connectnats.WithSendMaxBytes(-1)}, wantErr: true},
			{name: "negative header max", opts: []connectnats.Option{connectnats.WithHeaderMaxBytes(-1)}, wantErr: true},
			{name: "negative stream max", opts: []connectnats.Option{connectnats.WithStreamMaxBytes(-1)}, wantErr: true},
			{name: "negative compress min", opts: []connectnats.Option{connectnats.WithCompressMinBytes(-1)}, wantErr: true},
			{name: "negative max concurrent", opts: []connectnats.Option{connectnats.WithMaxConcurrentCalls(-1)}, wantErr: true},
			{name: "negative send stall", opts: []connectnats.Option{connectnats.WithSendStallTimeout(-1)}, wantErr: true},
			{name: "negative max call duration", opts: []connectnats.Option{connectnats.WithMaxCallDuration(-1)}, wantErr: true},
			{name: "negative stream idle", opts: []connectnats.Option{connectnats.WithStreamIdleTimeout(-1)}, wantErr: true},
			{name: "half keepalive", opts: []connectnats.Option{connectnats.WithKeepalive(100*time.Millisecond, 0)}, wantErr: true},
			{name: "keepalive timeout below twice interval", opts: []connectnats.Option{connectnats.WithKeepalive(100*time.Millisecond, 150*time.Millisecond)}, wantErr: true},
			{name: "keepalive invalid pair", opts: []connectnats.Option{connectnats.WithKeepalive(100*time.Millisecond, 200*time.Millisecond)}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				transport, err := connectnats.NewTransport(conn, tc.opts...)
				if tc.wantErr {
					if err == nil {
						_ = transport.Close()
						t.Fatalf("NewTransport succeeded, want a validation error")
					}
					t.Logf("rejected: %v", err)
					return
				}
				if err != nil {
					t.Fatalf("NewTransport: %v", err)
				}
				_ = transport.Close()
			})
		}
	})

	t.Run("window one blocks send until credit", func(t *testing.T) {
		url := startNATS(t)
		serverConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)

		allowReceive := make(chan struct{})
		received := make(chan string, 2)
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeBidiSpec,
			Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
				select {
				case <-allowReceive:
				case <-ctx.Done():
					return ctx.Err()
				}
				for range 2 {
					var req wrapperspb.StringValue
					if err := stream.Receive(&req); err != nil {
						return err
					}
					received <- req.Value
				}
				var extra wrapperspb.StringValue
				if err := stream.Receive(&extra); !errors.Is(err, io.EOF) {
					return err
				}
				return nil
			},
		})
		service, err := connectnats.Mount(serverConn, rpc, connectnats.WithWindow(1))
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		transport, err := connectnats.NewTransport(clientConn, connectnats.WithWindow(1))
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		stream, err := client.CallClientStream(ctx, probeBidiSpec)
		if err != nil {
			t.Fatalf("CallClientStream: %v", err)
		}
		defer stream.Close()
		if err := stream.SendHeaders(); err != nil {
			t.Fatalf("SendHeaders: %v", err)
		}
		if err := stream.Send(&wrapperspb.StringValue{Value: "one"}); err != nil {
			t.Fatalf("first Send: %v", err)
		}
		sendDone := make(chan error, 1)
		go func() { sendDone <- stream.Send(&wrapperspb.StringValue{Value: "two"}) }()
		select {
		case err := <-sendDone:
			t.Fatalf("second Send returned before credit: %v", err)
		case <-time.After(150 * time.Millisecond):
		}
		close(allowReceive)
		select {
		case err := <-sendDone:
			if err != nil {
				t.Errorf("second Send after credit: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("second Send never received credit")
		}
		if err := stream.CloseSend(); err != nil {
			t.Errorf("CloseSend: %v", err)
		}
		for range 2 {
			select {
			case value := <-received:
				t.Logf("server received %q", value)
			case <-time.After(2 * time.Second):
				t.Fatal("server did not receive both messages")
			}
		}
		var res wrapperspb.StringValue
		if err := stream.Receive(&res); !errors.Is(err, io.EOF) {
			t.Errorf("Receive after end = %v, want io.EOF", err)
		}
	})

	t.Run("window zero burst and stream max boundary", func(t *testing.T) {
		t.Run("burst without credit", func(t *testing.T) {
			url := startNATS(t)
			serverConn := connectNATS(t, url)
			clientConn := connectNATS(t, url)
			var received atomic.Int32
			rpc := connect.NewServer()
			rpc.Register(connect.Method{
				Spec: probeBidiSpec,
				Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
					for {
						var req wrapperspb.StringValue
						err := stream.Receive(&req)
						if errors.Is(err, io.EOF) {
							return nil
						}
						if err != nil {
							return err
						}
						received.Add(1)
					}
				},
			})
			service, err := connectnats.Mount(serverConn, rpc,
				connectnats.WithWindow(0),
				connectnats.WithStreamMaxBytes(1<<20),
			)
			if err != nil {
				t.Fatalf("Mount: %v", err)
			}
			t.Cleanup(func() { shutdownService(t, service) })
			transport, err := connectnats.NewTransport(clientConn,
				connectnats.WithWindow(0),
				connectnats.WithStreamMaxBytes(1<<20),
			)
			if err != nil {
				t.Fatalf("NewTransport: %v", err)
			}
			t.Cleanup(func() { _ = transport.Close() })
			client := connect.NewClient(transport)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			stream, err := client.CallClientStream(ctx, probeBidiSpec)
			if err != nil {
				t.Fatalf("CallClientStream: %v", err)
			}
			defer stream.Close()
			if err := stream.SendHeaders(); err != nil {
				t.Fatalf("SendHeaders: %v", err)
			}
			const burst = 32
			for i := range burst {
				if err := stream.Send(&wrapperspb.StringValue{Value: strings.Repeat("m", i%4+1)}); err != nil {
					t.Fatalf("Send %d with unlimited window: %v", i, err)
				}
			}
			if err := stream.CloseSend(); err != nil {
				t.Fatalf("CloseSend: %v", err)
			}
			var res wrapperspb.StringValue
			if err := stream.Receive(&res); !errors.Is(err, io.EOF) {
				t.Errorf("Receive = %v, want io.EOF", err)
			}
			if got := received.Load(); got != burst {
				t.Errorf("server received %d messages, want %d", got, burst)
			}
		})

		t.Run("stream max exact and plus one", func(t *testing.T) {
			for _, tc := range []struct {
				name      string
				limit     int
				wantError bool
			}{
				{name: "exact", limit: 8},
				{name: "one byte over", limit: 7, wantError: true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					url := startNATS(t)
					serverConn := connectNATS(t, url)
					clientConn := connectNATS(t, url)
					release := make(chan struct{})
					var once sync.Once
					unblock := func() { once.Do(func() { close(release) }) }
					t.Cleanup(unblock)
					var received atomic.Int32
					rpc := connect.NewServer()
					rpc.Register(connect.Method{
						Spec: probeBidiSpec,
						Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
							select {
							case <-release:
							case <-ctx.Done():
								return ctx.Err()
							}
							for {
								var req wrapperspb.StringValue
								err := stream.Receive(&req)
								if errors.Is(err, io.EOF) {
									return nil
								}
								if err != nil {
									return err
								}
								received.Add(1)
							}
						},
					})
					service, err := connectnats.Mount(serverConn, rpc,
						connectnats.WithWindow(0),
						connectnats.WithStreamMaxBytes(tc.limit),
					)
					if err != nil {
						t.Fatalf("Mount: %v", err)
					}
					t.Cleanup(func() { shutdownService(t, service) })
					transport, err := connectnats.NewTransport(clientConn)
					if err != nil {
						t.Fatalf("NewTransport: %v", err)
					}
					t.Cleanup(func() { _ = transport.Close() })
					client := connect.NewClient(transport)

					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					stream, err := client.CallClientStream(ctx, probeBidiSpec)
					if err != nil {
						t.Fatalf("CallClientStream: %v", err)
					}
					defer stream.Close()
					if err := stream.SendHeaders(); err != nil {
						t.Fatalf("SendHeaders: %v", err)
					}
					for i := range 2 {
						if err := stream.Send(&wrapperspb.StringValue{Value: strings.Repeat("a", 2)}); err != nil {
							t.Logf("Send %d failed locally: %v", i, err)
						}
					}
					if tc.wantError {
						var res wrapperspb.StringValue
						err := stream.Receive(&res)
						if connect.CodeOf(err) != connect.CodeResourceExhausted {
							t.Errorf("Receive = %v, want resource_exhausted", err)
						}
					} else {
						if err := stream.CloseSend(); err != nil {
							t.Fatalf("CloseSend: %v", err)
						}
						unblock()
						var res wrapperspb.StringValue
						if err := stream.Receive(&res); !errors.Is(err, io.EOF) {
							t.Errorf("Receive = %v, want io.EOF", err)
						}
						if got := received.Load(); got != 2 {
							t.Errorf("server received %d messages, want 2", got)
						}
					}
				})
			}
		})
	})

	t.Run("open embedded first message respects stream budget", func(t *testing.T) {
		url := startNATS(t)
		serverConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)

		invoked := make(chan struct{}, 1)
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeBidiSpec,
			Handler: func(_ context.Context, _ connect.Spec, _ connect.ServerStream) error {
				invoked <- struct{}{}
				return nil
			},
		})
		service, err := connectnats.Mount(serverConn, rpc,
			connectnats.WithWindow(0),
			connectnats.WithStreamMaxBytes(8),
		)
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		transport, err := connectnats.NewTransport(clientConn)
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		stream, err := client.CallClientStream(ctx, probeBidiSpec)
		if err != nil {
			t.Fatalf("CallClientStream: %v", err)
		}
		defer stream.Close()
		// Sending without SendHeaders embeds this message in the open frame.
		if err := stream.Send(&wrapperspb.StringValue{Value: strings.Repeat("o", 100)}); err != nil {
			t.Fatalf("embedded first Send: %v", err)
		}
		var res wrapperspb.StringValue
		err = stream.Receive(&res)
		if connect.CodeOf(err) != connect.CodeResourceExhausted || !strings.Contains(err.Error(), "stream buffered") {
			t.Errorf("Receive = %v, want resource_exhausted stream buffered error", err)
		}
		select {
		case <-invoked:
			t.Error("handler ran for an open-embedded message over the stream budget")
		default:
		}
		t.Logf("oversized open-embedded first message: %v", err)
	})

	t.Run("read buffer one caps per-stream queue", func(t *testing.T) {
		run := func(t *testing.T, serverOpts []connectnats.Option, wantOverflow bool) {
			previous := runtime.GOMAXPROCS(1)
			defer runtime.GOMAXPROCS(previous)

			url := startNATS(t)
			serverConn := connectNATS(t, url)
			clientConn := connectNATS(t, url)
			release := make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			var received atomic.Int32
			handlerDone := make(chan error, 1)
			rpc := connect.NewServer()
			rpc.Register(connect.Method{
				Spec: probeBidiSpec,
				Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
					select {
					case <-release:
					case <-ctx.Done():
						handlerDone <- ctx.Err()
						return ctx.Err()
					}
					for {
						var req wrapperspb.StringValue
						err := stream.Receive(&req)
						if errors.Is(err, io.EOF) {
							handlerDone <- nil
							return nil
						}
						if err != nil {
							handlerDone <- err
							return err
						}
						received.Add(1)
					}
				},
			})
			mountOpts := append([]connectnats.Option{
				connectnats.WithWindow(0),
				connectnats.WithStreamMaxBytes(1 << 20),
			}, serverOpts...)
			service, err := connectnats.Mount(serverConn, rpc, mountOpts...)
			if err != nil {
				t.Fatalf("Mount: %v", err)
			}
			t.Cleanup(func() { shutdownService(t, service) })
			transport, err := connectnats.NewTransport(clientConn,
				connectnats.WithWindow(0),
				connectnats.WithStreamMaxBytes(1<<20),
			)
			if err != nil {
				t.Fatalf("NewTransport: %v", err)
			}
			t.Cleanup(func() { _ = transport.Close() })
			client := connect.NewClient(transport)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			stream, err := client.CallClientStream(ctx, probeBidiSpec)
			if err != nil {
				t.Fatalf("CallClientStream: %v", err)
			}
			defer stream.Close()
			if err := stream.SendHeaders(); err != nil {
				t.Fatalf("SendHeaders: %v", err)
			}
			const burst = 200
			var sendErr error
			for range burst {
				if err := stream.Send(&wrapperspb.StringValue{Value: "x"}); err != nil {
					sendErr = err
					break
				}
			}
			t.Logf("burst sends finished, sendErr=%v", sendErr)
			if wantOverflow {
				var res wrapperspb.StringValue
				err := stream.Receive(&res)
				if connect.CodeOf(err) != connect.CodeDataLoss || !strings.Contains(err.Error(), "request queue overflowed") {
					t.Errorf("Receive = %v, want data_loss request queue overflowed", err)
				}
				unblock()
				select {
				case err := <-handlerDone:
					t.Logf("handler exit after overflow: %v", err)
				case <-time.After(2 * time.Second):
					t.Errorf("handler did not exit after overflow")
				}
				return
			}
			if sendErr != nil {
				t.Fatalf("burst Send: %v", sendErr)
			}
			if err := stream.CloseSend(); err != nil {
				t.Fatalf("CloseSend: %v", err)
			}
			unblock()
			var res wrapperspb.StringValue
			if err := stream.Receive(&res); !errors.Is(err, io.EOF) {
				t.Errorf("Receive = %v, want io.EOF", err)
			}
			if got := received.Load(); got != burst {
				t.Errorf("server received %d frames, want %d", got, burst)
			}
			select {
			case err := <-handlerDone:
				if err != nil {
					t.Errorf("handler exit: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Errorf("handler did not exit")
			}
		}

		t.Run("read buffer one", func(t *testing.T) {
			run(t, []connectnats.Option{connectnats.WithReadBuffer(1)}, true)
		})
		t.Run("default read buffer keeps burst", func(t *testing.T) {
			run(t, nil, false)
		})
	})
}

func TestProbeSendStallTimeoutMatrix(t *testing.T) {
	requireRepro(t)

	t.Run("client stall timeout keeps stream usable", func(t *testing.T) {
		url := startNATS(t)
		serverConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)

		allowReceive := make(chan struct{})
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeBidiSpec,
			Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
				select {
				case <-allowReceive:
				case <-ctx.Done():
					return ctx.Err()
				}
				for range 2 {
					var req wrapperspb.StringValue
					if err := stream.Receive(&req); err != nil {
						return err
					}
				}
				var extra wrapperspb.StringValue
				if err := stream.Receive(&extra); !errors.Is(err, io.EOF) {
					return err
				}
				return nil
			},
		})
		service, err := connectnats.Mount(serverConn, rpc, connectnats.WithWindow(1))
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		transport, err := connectnats.NewTransport(clientConn, connectnats.WithSendStallTimeout(120*time.Millisecond))
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		stream, err := client.CallClientStream(ctx, probeBidiSpec)
		if err != nil {
			t.Fatalf("CallClientStream: %v", err)
		}
		defer stream.Close()
		if err := stream.SendHeaders(); err != nil {
			t.Fatalf("SendHeaders: %v", err)
		}
		if err := stream.Send(&wrapperspb.StringValue{Value: "one"}); err != nil {
			t.Fatalf("first Send: %v", err)
		}
		start := time.Now()
		err = stream.Send(&wrapperspb.StringValue{Value: "two"})
		elapsed := time.Since(start)
		if connect.CodeOf(err) != connect.CodeResourceExhausted {
			t.Errorf("stalled Send = %v, want resource_exhausted", err)
		}
		if elapsed < 60*time.Millisecond || elapsed > 2*time.Second {
			t.Errorf("stalled Send returned after %v, want about 120ms", elapsed)
		}
		t.Logf("client stall error after %v: %v", elapsed, err)

		close(allowReceive)
		if err := stream.Send(&wrapperspb.StringValue{Value: "two"}); err != nil {
			t.Errorf("retry after credit: %v", err)
		}
		if err := stream.CloseSend(); err != nil {
			t.Errorf("CloseSend: %v", err)
		}
		var res wrapperspb.StringValue
		if err := stream.Receive(&res); !errors.Is(err, io.EOF) {
			t.Errorf("Receive after recovery = %v, want io.EOF", err)
		}
	})

	t.Run("server stall timeout reports end error", func(t *testing.T) {
		url := startNATS(t)
		serverConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)

		handlerErr := make(chan error, 1)
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeBidiSpec,
			Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
				if err := stream.Send(&wrapperspb.StringValue{Value: "one"}); err != nil {
					handlerErr <- err
					return err
				}
				err := stream.Send(&wrapperspb.StringValue{Value: "two"})
				handlerErr <- err
				return err
			},
		})
		service, err := connectnats.Mount(serverConn, rpc, connectnats.WithSendStallTimeout(100*time.Millisecond))
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		transport, err := connectnats.NewTransport(clientConn, connectnats.WithWindow(1))
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		stream, err := client.CallClientStream(ctx, probeBidiSpec)
		if err != nil {
			t.Fatalf("CallClientStream: %v", err)
		}
		defer stream.Close()
		if err := stream.SendHeaders(); err != nil {
			t.Fatalf("SendHeaders: %v", err)
		}
		select {
		case err := <-handlerErr:
			if connect.CodeOf(err) != connect.CodeResourceExhausted {
				t.Errorf("handler Send = %v, want resource_exhausted", err)
			}
			t.Logf("server stall handler error: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatal("handler did not report the stall timeout")
		}
		var first wrapperspb.StringValue
		if err := stream.Receive(&first); err != nil {
			t.Errorf("first response: %v", err)
		} else if first.Value != "one" {
			t.Errorf("first response = %q, want one", first.Value)
		}
		var next wrapperspb.StringValue
		err = stream.Receive(&next)
		if connect.CodeOf(err) != connect.CodeResourceExhausted {
			t.Errorf("Receive end error = %v, want resource_exhausted", err)
		}
	})
}

func TestProbeStreamIdleTimeoutMatrix(t *testing.T) {
	requireRepro(t)

	t.Run("ping only stream is reaped with deadline exceeded", func(t *testing.T) {
		url := startNATS(t)
		serverConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)

		handlerErr := make(chan error, 1)
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeFrameSpec,
			Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					handlerErr <- err
					return err
				}
				<-ctx.Done()
				handlerErr <- ctx.Err()
				return ctx.Err()
			},
		})
		service, err := connectnats.Mount(serverConn, rpc,
			connectnats.WithKeepalive(40*time.Millisecond, 500*time.Millisecond),
			connectnats.WithStreamIdleTimeout(150*time.Millisecond),
		)
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		transport, err := connectnats.NewTransport(clientConn,
			connectnats.WithKeepalive(50*time.Millisecond, 500*time.Millisecond),
		)
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		stream, err := client.CallServerStream(ctx, probeFrameSpec, &wrapperspb.StringValue{Value: "idle"})
		if err != nil {
			t.Fatalf("CallServerStream: %v", err)
		}
		defer stream.Close()
		start := time.Now()
		var res wrapperspb.StringValue
		err = stream.Receive(&res)
		elapsed := time.Since(start)
		if connect.CodeOf(err) != connect.CodeDeadlineExceeded {
			t.Errorf("Receive = %v, want deadline_exceeded", err)
		}
		if elapsed > 1500*time.Millisecond {
			t.Errorf("idle timeout fired after %v, want about 150ms", elapsed)
		}
		select {
		case err := <-handlerErr:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("handler ctx error = %v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("handler was not released by the idle timeout")
		}
		t.Logf("idle reaped ping-only stream after %v: %v", elapsed, err)
	})

	t.Run("repeated zero credit does not refresh idle", func(t *testing.T) {
		url := startNATS(t)
		serverConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)

		handlerErr := make(chan error, 1)
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeFrameSpec,
			Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					handlerErr <- err
					return err
				}
				if err := stream.Send(&wrapperspb.StringValue{Value: "tick"}); err != nil {
					handlerErr <- err
					return err
				}
				<-ctx.Done()
				handlerErr <- ctx.Err()
				return ctx.Err()
			},
		})
		service, err := connectnats.Mount(serverConn, rpc,
			connectnats.WithWindow(1),
			connectnats.WithKeepalive(40*time.Millisecond, 500*time.Millisecond),
			connectnats.WithStreamIdleTimeout(150*time.Millisecond),
		)
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		transport, err := connectnats.NewTransport(clientConn,
			connectnats.WithWindow(1),
			connectnats.WithKeepalive(40*time.Millisecond, 500*time.Millisecond),
		)
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		stream, err := client.CallServerStream(ctx, probeFrameSpec, &wrapperspb.StringValue{Value: "hold"})
		if err != nil {
			t.Fatalf("CallServerStream: %v", err)
		}
		defer stream.Close()
		// Do not consume the queued message: the client keepalive pings carry
		// Connect-Consumed: 0 repeatedly, which must not count as progress.
		time.Sleep(400 * time.Millisecond)
		var first wrapperspb.StringValue
		if err := stream.Receive(&first); err != nil {
			t.Errorf("first Receive: %v", err)
		} else if first.Value != "tick" {
			t.Errorf("first Receive = %q, want tick", first.Value)
		}
		var next wrapperspb.StringValue
		err = stream.Receive(&next)
		if connect.CodeOf(err) != connect.CodeDeadlineExceeded {
			t.Errorf("Receive after repeated zero credit = %v, want deadline_exceeded", err)
		}
		select {
		case err := <-handlerErr:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("handler ctx error = %v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("handler was not reaped by the idle timeout")
		}
	})

	t.Run("credit advances idle progress", func(t *testing.T) {
		url := startNATS(t)
		serverConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)

		handlerErr := make(chan error, 1)
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeFrameSpec,
			Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					handlerErr <- err
					return err
				}
				if err := stream.Send(&wrapperspb.StringValue{Value: "a"}); err != nil {
					handlerErr <- err
					return err
				}
				select {
				case <-time.After(1600 * time.Millisecond):
				case <-ctx.Done():
					handlerErr <- ctx.Err()
					return ctx.Err()
				}
				err := stream.Send(&wrapperspb.StringValue{Value: "b"})
				handlerErr <- err
				return err
			},
		})
		service, err := connectnats.Mount(serverConn, rpc,
			connectnats.WithWindow(1),
			connectnats.WithStreamIdleTimeout(1200*time.Millisecond),
		)
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		transport, err := connectnats.NewTransport(clientConn, connectnats.WithWindow(1))
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer cancel()
		stream, err := client.CallServerStream(ctx, probeFrameSpec, &wrapperspb.StringValue{Value: "go"})
		if err != nil {
			t.Fatalf("CallServerStream: %v", err)
		}
		defer stream.Close()
		// Delay consumption so the credit lands well after the first send but
		// well before the idle bound; the second send comes after the idle
		// bound measured from the first send, but inside the bound measured
		// from the credit.
		time.Sleep(600 * time.Millisecond)
		var first wrapperspb.StringValue
		if err := stream.Receive(&first); err != nil {
			t.Fatalf("first Receive: %v", err)
		}
		if first.Value != "a" {
			t.Errorf("first message = %q, want a", first.Value)
		}
		var second wrapperspb.StringValue
		if err := stream.Receive(&second); err != nil {
			t.Fatalf("second Receive after credit-refreshed idle: %v", err)
		}
		if second.Value != "b" {
			t.Errorf("second message = %q, want b", second.Value)
		}
		var res wrapperspb.StringValue
		if err := stream.Receive(&res); !errors.Is(err, io.EOF) {
			t.Errorf("final Receive = %v, want io.EOF", err)
		}
		select {
		case err := <-handlerErr:
			if err != nil {
				t.Errorf("handler Send error: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("handler did not return")
		}
	})

	t.Run("server sends refresh idle with unlimited window", func(t *testing.T) {
		url := startNATS(t)
		serverConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)

		const messages = 4
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeFrameSpec,
			Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
				for i := range messages {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(120 * time.Millisecond):
					}
					if err := stream.Send(&wrapperspb.StringValue{Value: strings.Repeat("t", i+1)}); err != nil {
						return err
					}
				}
				return nil
			},
		})
		service, err := connectnats.Mount(serverConn, rpc,
			connectnats.WithWindow(0),
			connectnats.WithStreamMaxBytes(1<<20),
			connectnats.WithStreamIdleTimeout(250*time.Millisecond),
		)
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		transport, err := connectnats.NewTransport(clientConn,
			connectnats.WithWindow(0),
			connectnats.WithStreamMaxBytes(1<<20),
		)
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		stream, err := client.CallServerStream(ctx, probeFrameSpec, &wrapperspb.StringValue{Value: "go"})
		if err != nil {
			t.Fatalf("CallServerStream: %v", err)
		}
		defer stream.Close()
		received := 0
		for {
			var msg wrapperspb.StringValue
			err := stream.Receive(&msg)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("Receive after %d messages: %v", received, err)
			}
			received++
		}
		if received != messages {
			t.Errorf("received %d messages, want %d", received, messages)
		}
	})
}

func TestProbeKeepaliveSymmetry(t *testing.T) {
	requireRepro(t)

	t.Run("symmetric keepalive keeps idle stream alive", func(t *testing.T) {
		url := startNATS(t)
		serverConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)

		const interval = 50 * time.Millisecond
		const timeout = 200 * time.Millisecond
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeFrameSpec,
			Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
				select {
				case <-time.After(600 * time.Millisecond):
				case <-ctx.Done():
					return ctx.Err()
				}
				return stream.Send(&wrapperspb.StringValue{Value: "alive"})
			},
		})
		service, err := connectnats.Mount(serverConn, rpc, connectnats.WithKeepalive(interval, timeout))
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		transport, err := connectnats.NewTransport(clientConn, connectnats.WithKeepalive(interval, timeout))
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		start := time.Now()
		stream, err := client.CallServerStream(ctx, probeFrameSpec, &wrapperspb.StringValue{Value: "go"})
		if err != nil {
			t.Fatalf("CallServerStream: %v", err)
		}
		defer stream.Close()
		var msg wrapperspb.StringValue
		if err := stream.Receive(&msg); err != nil {
			t.Errorf("Receive after 600ms idle: %v", err)
		} else if msg.Value != "alive" {
			t.Errorf("message = %q, want alive", msg.Value)
		}
		elapsed := time.Since(start)
		var res wrapperspb.StringValue
		if err := stream.Receive(&res); !errors.Is(err, io.EOF) {
			t.Errorf("final Receive = %v, want io.EOF", err)
		}
		t.Logf("symmetric keepalive idle stream survived %v", elapsed)
	})

	t.Run("one sided disable kills the enabled side", func(t *testing.T) {
		url := startNATS(t)
		serverConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)

		handlerRelease := make(chan struct{})
		var once sync.Once
		unblock := func() { once.Do(func() { close(handlerRelease) }) }
		t.Cleanup(unblock)
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeFrameSpec,
			Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-handlerRelease:
					return nil
				}
			},
		})
		service, err := connectnats.Mount(serverConn, rpc, connectnats.WithKeepalive(0, 0))
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		const timeout = 250 * time.Millisecond
		transport, err := connectnats.NewTransport(clientConn,
			connectnats.WithKeepalive(50*time.Millisecond, timeout),
		)
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		stream, err := client.CallServerStream(ctx, probeFrameSpec, &wrapperspb.StringValue{Value: "silent"})
		if err != nil {
			t.Fatalf("CallServerStream: %v", err)
		}
		defer stream.Close()
		start := time.Now()
		var msg wrapperspb.StringValue
		err = stream.Receive(&msg)
		elapsed := time.Since(start)
		if connect.CodeOf(err) != connect.CodeUnavailable {
			t.Errorf("Receive = %v, want unavailable", err)
		}
		if elapsed < timeout/2 || elapsed > 3*timeout {
			t.Errorf("keepalive expiry after %v, want about %v", elapsed, timeout)
		}
		t.Logf("one-sided disabled keepalive ended client stream after %v: %v", elapsed, err)
	})
}

func TestProbeMaxCallDurationMatrix(t *testing.T) {
	requireRepro(t)

	t.Run("framed client deadline", func(t *testing.T) {
		url := startNATS(t)
		serverConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)

		handlerErr := make(chan error, 1)
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeFrameSpec,
			Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					handlerErr <- err
					return err
				}
				<-ctx.Done()
				handlerErr <- ctx.Err()
				return ctx.Err()
			},
		})
		service, err := connectnats.Mount(serverConn, rpc)
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		transport, err := connectnats.NewTransport(clientConn)
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		const deadline = 150 * time.Millisecond
		ctx, cancel := context.WithTimeout(context.Background(), deadline)
		defer cancel()
		stream, err := client.CallServerStream(ctx, probeFrameSpec, &wrapperspb.StringValue{Value: "wait"})
		if err != nil {
			t.Fatalf("CallServerStream: %v", err)
		}
		defer stream.Close()
		start := time.Now()
		var res wrapperspb.StringValue
		err = stream.Receive(&res)
		elapsed := time.Since(start)
		if connect.CodeOf(err) != connect.CodeDeadlineExceeded {
			t.Errorf("Receive = %v, want deadline_exceeded", err)
		}
		if elapsed > 2*time.Second {
			t.Errorf("client deadline fired after %v", elapsed)
		}
		select {
		case err := <-handlerErr:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("handler ctx error = %v, want context.DeadlineExceeded", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("handler was not released at the client deadline")
		}
	})

	t.Run("max call duration bounds ignoring handler and holds slot until return", func(t *testing.T) {
		url := startNATS(t)
		serverConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)

		release := make(chan struct{})
		entered := make(chan struct{}, 1)
		handlerResult := make(chan error, 1)
		handlerDone := make(chan struct{})
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeFrameSpec,
			Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
				defer close(handlerDone)
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					handlerResult <- err
					return err
				}
				entered <- struct{}{}
				<-release
				err := stream.Send(&wrapperspb.StringValue{Value: "late"})
				handlerResult <- err
				return err
			},
		})
		rpc.Register(connect.Method{
			Spec: probeUnarySpec,
			Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
				return stream.Send(&wrapperspb.StringValue{Value: "pong"})
			},
		})
		service, err := connectnats.Mount(serverConn, rpc,
			connectnats.WithMaxCallDuration(150*time.Millisecond),
			connectnats.WithMaxConcurrentCalls(1),
		)
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		transport, err := connectnats.NewTransport(clientConn)
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		stream, err := client.CallServerStream(ctx, probeFrameSpec, &wrapperspb.StringValue{Value: "hold"})
		if err != nil {
			t.Fatalf("CallServerStream: %v", err)
		}
		defer stream.Close()
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("handler did not start")
		}
		start := time.Now()
		var res wrapperspb.StringValue
		err = stream.Receive(&res)
		elapsed := time.Since(start)
		if connect.CodeOf(err) != connect.CodeDeadlineExceeded {
			t.Errorf("Receive = %v, want deadline_exceeded", err)
		}
		if elapsed > 2*time.Second {
			t.Errorf("max call duration fired after %v", elapsed)
		}
		t.Logf("max call duration ended call after %v: %v", elapsed, err)

		// The handler is still blocked, so the only server concurrency slot is
		// still held even though the call has a terminal error on the wire.
		if err := callUnaryWithTimeout(t, client, probeUnarySpec, "while-held"); connect.CodeOf(err) != connect.CodeResourceExhausted {
			t.Errorf("unary while handler ignores ctx: got %v, want resource_exhausted", err)
		}
		close(release)
		select {
		case <-handlerDone:
		case <-time.After(2 * time.Second):
			t.Fatal("handler did not return after release")
		}
		select {
		case err := <-handlerResult:
			if err == nil {
				t.Errorf("late Send after max call duration succeeded")
			} else {
				t.Logf("late Send after max call duration: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("missing late Send result")
		}
		deadline := time.Now().Add(2 * time.Second)
		var lastErr error
		for {
			lastErr = callUnaryWithTimeout(t, client, probeUnarySpec, "after-release")
			if lastErr == nil {
				break
			}
			if connect.CodeOf(lastErr) != connect.CodeResourceExhausted || time.Now().After(deadline) {
				t.Errorf("unary after handler return: %v", lastErr)
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	})
}

func TestProbeMetadataMatrix(t *testing.T) {
	requireRepro(t)

	t.Run("unary metadata passes through including invalid base64 binary values", func(t *testing.T) {
		url := startNATS(t)
		serverConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)

		type observed struct {
			multi []string
			blob  string
			mixed string
		}
		observedCh := make(chan observed, 1)
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeUnarySpec,
			Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
				info, _ := connect.CallInfoForServerContext(ctx)
				observedCh <- observed{
					multi: info.RequestHeader().Values("X-Multi"),
					blob:  info.RequestHeader().Get("X-Blob-Bin"),
					mixed: info.RequestHeader().Get("X-Mixed"),
				}
				info.ResponseHeader().Add("X-Multi", "r1")
				info.ResponseHeader().Add("X-Multi", "r2")
				info.ResponseHeader().Set("X-Blob-Bin", "!!!not-base64!!!")
				info.ResponseHeader().Set("X-Canon", "v")
				return stream.Send(&wrapperspb.StringValue{Value: "ok"})
			},
		})
		service, err := connectnats.Mount(serverConn, rpc)
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		transport, err := connectnats.NewTransport(clientConn)
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		ctx, info := connect.NewClientContext(mustTimeout(t))
		info.RequestHeader().Add("X-Multi", "a")
		info.RequestHeader().Add("X-Multi", "b")
		info.RequestHeader().Set("X-Blob-Bin", "%%%not-base64%%%")
		info.RequestHeader().Set("x-mixed", "v")
		var res wrapperspb.StringValue
		if err := client.CallUnary(ctx, probeUnarySpec, &wrapperspb.StringValue{Value: "x"}, &res); err != nil {
			t.Fatalf("CallUnary: %v", err)
		}
		got := <-observedCh
		if len(got.multi) != 2 || got.multi[0] != "a" || got.multi[1] != "b" {
			t.Errorf("server X-Multi = %v, want [a b]", got.multi)
		}
		if got.blob != "%%%not-base64%%%" {
			t.Errorf("server X-Blob-Bin = %q, want raw invalid base64", got.blob)
		}
		if got.mixed != "v" {
			t.Errorf("server X-Mixed = %q, want v", got.mixed)
		}
		if values := info.ResponseHeader().Values("X-Multi"); len(values) != 2 || values[0] != "r1" || values[1] != "r2" {
			t.Errorf("client response X-Multi = %v, want [r1 r2]", values)
		}
		if blob := info.ResponseHeader().Get("X-Blob-Bin"); blob != "!!!not-base64!!!" {
			t.Errorf("client response X-Blob-Bin = %q, want raw invalid base64", blob)
		}
		t.Logf("invalid base64 metadata passed through unchanged in both directions")
	})

	t.Run("duplicate header after canonicalization", func(t *testing.T) {
		url := startNATS(t)
		serverConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)
		var invoked atomic.Int32
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeUnarySpec,
			Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
				invoked.Add(1)
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
				return stream.Send(&wrapperspb.StringValue{Value: "pong"})
			},
		})
		service, err := connectnats.Mount(serverConn, rpc)
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		headers := map[string][]string{
			"Connect-Protocol-Version": {"1"},
			"Connect-Procedure":        {"/probe.Unary/Ping"},
			"Connect-Codec":            {"proto"},
			"Connect-Req-X-Dup":        {"a"},
			"connect-req-x-dup":        {"b"},
		}
		reply := rawUnaryRequest(t, clientConn, probeUnarySubject, "_INBOX.probe.dup.resp", headers, nil)
		t.Logf("duplicate-case headers: error-code=%q message=%q invoked=%d",
			reply.Header.Get("Connect-Error-Code"),
			reply.Header.Get("Connect-Error-Message"),
			invoked.Load())
	})

	t.Run("framed response metadata exceeds header budget", func(t *testing.T) {
		url := startNATS(t)
		serverConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeFrameSpec,
			Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
				info, _ := connect.CallInfoForServerContext(ctx)
				info.ResponseHeader().Set("X-Pad", strings.Repeat("p", 2048))
				return stream.Send(&wrapperspb.StringValue{Value: "one"})
			},
		})
		service, err := connectnats.Mount(serverConn, rpc)
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		// The ready frame alone is about 190 bytes, so 300 leaves room for the
		// handshake while the 2048-byte response header still trips the budget.
		transport, err := connectnats.NewTransport(clientConn, connectnats.WithHeaderMaxBytes(300))
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		stream, err := client.CallServerStream(ctx, probeFrameSpec, &wrapperspb.StringValue{Value: "go"})
		if err != nil {
			t.Fatalf("CallServerStream: %v", err)
		}
		defer stream.Close()
		var res wrapperspb.StringValue
		err = stream.Receive(&res)
		if connect.CodeOf(err) != connect.CodeResourceExhausted || !strings.Contains(err.Error(), "header") {
			t.Errorf("Receive = %v, want resource_exhausted header error", err)
		}
		t.Logf("oversized framed response metadata: %v", err)
	})

	t.Run("framed trailer is not bounded by header budget", func(t *testing.T) {
		url := startNATS(t)
		serverConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)
		bigTrailer := strings.Repeat("t", 500)
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeFrameSpec,
			Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
				info, _ := connect.CallInfoForServerContext(ctx)
				info.ResponseTrailer().Set("X-Big-Trailer", bigTrailer)
				return nil
			},
		})
		service, err := connectnats.Mount(serverConn, rpc)
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		// 300 bytes admits the handshake frames but is far below the trailer.
		transport, err := connectnats.NewTransport(clientConn, connectnats.WithHeaderMaxBytes(300))
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		ctx, info := connect.NewClientContext(mustTimeout(t))
		stream, err := client.CallServerStream(ctx, probeFrameSpec, &wrapperspb.StringValue{Value: "go"})
		if err != nil {
			t.Fatalf("CallServerStream: %v", err)
		}
		defer stream.Close()
		var res wrapperspb.StringValue
		if err := stream.Receive(&res); !errors.Is(err, io.EOF) {
			t.Errorf("Receive = %v, want io.EOF", err)
		}
		if got := info.ResponseTrailer().Get("X-Big-Trailer"); got != bigTrailer {
			t.Errorf("trailer length = %d, want %d", len(got), len(bigTrailer))
		}
		t.Logf("framed trailer of %d bytes decoded under 300-byte header budget", len(bigTrailer))
	})
}

func probeProtoString(t *testing.T, value string) []byte {
	t.Helper()
	data, err := proto.Marshal(&wrapperspb.StringValue{Value: value})
	if err != nil {
		t.Fatalf("marshal probe string: %v", err)
	}
	return data
}

func probeReadyHeaders(extra map[string][]string) map[string][]string {
	headers := map[string][]string{
		"Connect-Frame":            {"ready"},
		"Connect-Protocol-Version": {"1"},
		"Connect-Codec":            {"proto"},
		"Connect-Content-Encoding": {"identity"},
		"Connect-Window":           {"16"},
		"Connect-Request-Subject":  {"_INBOX.probe.stream.req"},
	}
	for key, values := range extra {
		headers[key] = values
	}
	return headers
}

func publishProbeRawFrame(conn *nats.Conn, subject string, headers map[string][]string, data []byte) {
	_ = conn.PublishMsg(&nats.Msg{
		Subject: subject,
		Header:  nats.Header(headers),
		Data:    data,
	})
}

type rawBidiClient struct {
	stream connect.ClientStream
	info   *connect.CallInfo
}

// startRawBidiClient opens a real client bidi stream against a hand-built
// responder. onOpen runs on a NATS callback goroutine and may publish frames to
// respInbox.
func startRawBidiClient(t *testing.T, url string, onOpen func(conn *nats.Conn, respInbox string), opts ...connectnats.Option) *rawBidiClient {
	t.Helper()
	conn := connectNATS(t, url)
	transport, err := connectnats.NewTransport(conn, opts...)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	sub, err := conn.Subscribe(probeBidiSubject, func(msg *nats.Msg) {
		if msg.Reply == "" {
			return
		}
		onOpen(conn, msg.Reply)
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	if err := conn.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	baseCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	ctx, info := connect.NewClientContext(baseCtx)
	stream, err := connect.NewClient(transport).CallClientStream(ctx, probeBidiSpec)
	if err != nil {
		cancel()
		t.Fatalf("CallClientStream: %v", err)
	}
	t.Cleanup(func() {
		_ = stream.Close()
		cancel()
	})
	if err := stream.SendHeaders(); err != nil {
		t.Fatalf("SendHeaders: %v", err)
	}
	return &rawBidiClient{stream: stream, info: info}
}

func TestProbeFramedProtocolMatrix(t *testing.T) {
	requireRepro(t)

	t.Run("response metadata accumulates across headers frames", func(t *testing.T) {
		url := startNATS(t)
		client := startRawBidiClient(t, url, func(conn *nats.Conn, respInbox string) {
			publishProbeRawFrame(conn, respInbox, probeReadyHeaders(nil), nil)
			// Each headers frame is under the 300-byte per-frame limit, but the
			// three response metadata values accumulate past the budget.
			blob := strings.Repeat("v", 100)
			for range 3 {
				publishProbeRawFrame(conn, respInbox, map[string][]string{
					"Connect-Frame":    {"headers"},
					"Connect-Res-Blob": {blob},
				}, nil)
			}
		}, connectnats.WithHeaderMaxBytes(300))
		var msg wrapperspb.StringValue
		err := client.stream.Receive(&msg)
		if connect.CodeOf(err) != connect.CodeResourceExhausted || !strings.Contains(err.Error(), "response metadata") {
			t.Errorf("Receive = %v, want resource_exhausted response metadata", err)
		}
		t.Logf("cumulative response metadata: %v", err)
	})

	t.Run("response metadata after first message is internal", func(t *testing.T) {
		url := startNATS(t)
		client := startRawBidiClient(t, url, func(conn *nats.Conn, respInbox string) {
			publishProbeRawFrame(conn, respInbox, probeReadyHeaders(nil), nil)
			publishProbeRawFrame(conn, respInbox, map[string][]string{
				"Connect-Frame": {"msg"},
				"Connect-Seq":   {"1"},
			}, probeProtoString(t, "first"))
			publishProbeRawFrame(conn, respInbox, map[string][]string{
				"Connect-Frame":    {"headers"},
				"Connect-Res-Late": {"x"},
			}, nil)
		})
		var err error
		got := ""
		for range 3 {
			var msg wrapperspb.StringValue
			err = client.stream.Receive(&msg)
			if err != nil {
				break
			}
			got = msg.Value
		}
		if connect.CodeOf(err) != connect.CodeInternal || !strings.Contains(err.Error(), "headers frame after the first message") {
			t.Errorf("Receive = %v (delivered %q), want internal late metadata", err, got)
		}
		t.Logf("late metadata: delivered=%q err=%v", got, err)
	})

	t.Run("unknown response encoding is unimplemented", func(t *testing.T) {
		url := startNATS(t)
		client := startRawBidiClient(t, url, func(conn *nats.Conn, respInbox string) {
			publishProbeRawFrame(conn, respInbox,
				probeReadyHeaders(map[string][]string{"Connect-Content-Encoding": {"zstd"}}), nil)
		})
		var msg wrapperspb.StringValue
		err := client.stream.Receive(&msg)
		if connect.CodeOf(err) != connect.CodeUnimplemented || !strings.Contains(err.Error(), "unknown response encoding") {
			t.Errorf("Receive = %v, want unimplemented unknown response encoding", err)
		}
	})

	t.Run("compressed msg with identity coding is internal", func(t *testing.T) {
		url := startNATS(t)
		client := startRawBidiClient(t, url, func(conn *nats.Conn, respInbox string) {
			publishProbeRawFrame(conn, respInbox, probeReadyHeaders(nil), nil)
			publishProbeRawFrame(conn, respInbox, map[string][]string{
				"Connect-Frame":      {"msg"},
				"Connect-Seq":        {"1"},
				"Connect-Compressed": {"1"},
			}, probeProtoString(t, "bad"))
		})
		var msg wrapperspb.StringValue
		err := client.stream.Receive(&msg)
		if connect.CodeOf(err) != connect.CodeInternal || !strings.Contains(err.Error(), "Connect-Compressed") {
			t.Errorf("Receive = %v, want internal compressed identity error", err)
		}
	})

	t.Run("ready and msg protocol header boundaries", func(t *testing.T) {
		cases := []struct {
			name   string
			onOpen func(conn *nats.Conn, respInbox string)
			want   string
		}{
			{
				name: "negative ready window",
				onOpen: func(conn *nats.Conn, respInbox string) {
					publishProbeRawFrame(conn, respInbox,
						probeReadyHeaders(map[string][]string{"Connect-Window": {"-1"}}), nil)
				},
				want: "Connect-Window",
			},
			{
				name: "ready window above implementation limit",
				onOpen: func(conn *nats.Conn, respInbox string) {
					publishProbeRawFrame(conn, respInbox,
						probeReadyHeaders(map[string][]string{"Connect-Window": {"2147483648"}}), nil)
				},
				want: "exceeds the implementation limit",
			},
			{
				name: "ready with wrong direction metadata",
				onOpen: func(conn *nats.Conn, respInbox string) {
					publishProbeRawFrame(conn, respInbox,
						probeReadyHeaders(map[string][]string{"Connect-Req-Wrong": {"x"}}), nil)
				},
				want: "wrong direction",
			},
			{
				name: "msg frame missing seq",
				onOpen: func(conn *nats.Conn, respInbox string) {
					publishProbeRawFrame(conn, respInbox, probeReadyHeaders(nil), nil)
					publishProbeRawFrame(conn, respInbox, map[string][]string{
						"Connect-Frame": {"msg"},
					}, probeProtoString(t, "noseq"))
				},
				want: "missing Connect-Seq",
			},
		}
		url := startNATS(t)
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				client := startRawBidiClient(t, url, tc.onOpen)
				var msg wrapperspb.StringValue
				err := client.stream.Receive(&msg)
				if connect.CodeOf(err) != connect.CodeInternal {
					t.Errorf("Receive = %v, want internal", err)
				}
				if err != nil && !strings.Contains(err.Error(), tc.want) {
					t.Errorf("Receive error = %v, want text containing %q", err, tc.want)
				}
				t.Logf("%s: %v", tc.name, err)
			})
		}
	})
}

func TestProbeCompressMinBytesZero(t *testing.T) {
	requireRepro(t)

	t.Run("client zero compresses tiny request", func(t *testing.T) {
		url := startNATS(t)
		serverConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)

		seenEncoding := make(chan string, 1)
		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeUnarySpec,
			Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
				info, _ := connect.CallInfoForServerContext(ctx)
				seenEncoding <- info.RequestEncoding
				return stream.Send(&wrapperspb.StringValue{Value: "pong"})
			},
		})
		service, err := connectnats.Mount(serverConn, rpc)
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		transport, err := connectnats.NewTransport(clientConn,
			connectnats.WithCompressors(connectgzip.New()),
			connectnats.WithSendCompression("gzip"),
			connectnats.WithCompressMinBytes(0),
		)
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		ctx, info := connect.NewClientContext(mustTimeout(t))
		var res wrapperspb.StringValue
		if err := client.CallUnary(ctx, probeUnarySpec, &wrapperspb.StringValue{Value: "x"}, &res); err != nil {
			t.Fatalf("CallUnary: %v", err)
		}
		if info.SendStats.CompressedSize <= 0 {
			t.Errorf("client SendStats = %+v, want a compressed tiny request", info.SendStats)
		}
		select {
		case encoding := <-seenEncoding:
			if encoding != "gzip" {
				t.Errorf("server RequestEncoding = %q, want gzip", encoding)
			}
		case <-time.After(time.Second):
			t.Fatal("server did not report request encoding")
		}
		if info.ReceiveStats.CompressedSize != 0 {
			t.Errorf("response unexpectedly compressed: %+v", info.ReceiveStats)
		}
	})

	t.Run("server zero compresses tiny response", func(t *testing.T) {
		url := startNATS(t)
		serverConn := connectNATS(t, url)
		clientConn := connectNATS(t, url)

		rpc := connect.NewServer()
		rpc.Register(connect.Method{
			Spec: probeUnarySpec,
			Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
				return stream.Send(&wrapperspb.StringValue{Value: "pong"})
			},
		})
		service, err := connectnats.Mount(serverConn, rpc,
			connectnats.WithCompressors(connectgzip.New()),
			connectnats.WithCompressMinBytes(0),
		)
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() { shutdownService(t, service) })
		transport, err := connectnats.NewTransport(clientConn,
			connectnats.WithCompressors(connectgzip.New()),
		)
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })
		client := connect.NewClient(transport)

		ctx, info := connect.NewClientContext(mustTimeout(t))
		var res wrapperspb.StringValue
		if err := client.CallUnary(ctx, probeUnarySpec, &wrapperspb.StringValue{Value: "x"}, &res); err != nil {
			t.Fatalf("CallUnary: %v", err)
		}
		if info.ResponseEncoding != "gzip" {
			t.Errorf("client ResponseEncoding = %q, want gzip", info.ResponseEncoding)
		}
		if info.ReceiveStats.CompressedSize <= 0 {
			t.Errorf("client ReceiveStats = %+v, want a compressed tiny response", info.ReceiveStats)
		}
		if res.Value != "pong" {
			t.Errorf("response = %q, want pong", res.Value)
		}
	})
}
