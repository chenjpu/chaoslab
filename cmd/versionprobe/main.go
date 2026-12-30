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

// Command versionprobe checks NATS headers, no-responders status and
// max_payload behavior against an already running NATS server.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
)

type probeResult struct {
	Label                  string `json:"label"`
	Version                string `json:"version"`
	MaxPayload             int64  `json:"max_payload"`
	HeadersSupported       bool   `json:"headers_supported"`
	HeaderRoundtrip        bool   `json:"header_roundtrip"`
	NoRespondersStatus     bool   `json:"no_responders_status"`
	NoRespondersError      string `json:"no_responders_error,omitempty"`
	LocalOversizeRejected  bool   `json:"local_oversize_rejected"`
	LocalOversizeError     string `json:"local_oversize_error,omitempty"`
	LocalConnAlive         bool   `json:"local_conn_alive"`
	RawOversizeRejected    bool   `json:"raw_oversize_rejected"`
	RawOversizeWriteError  string `json:"raw_oversize_write_error,omitempty"`
	RawOversizeServerError string `json:"raw_oversize_server_error,omitempty"`
	RawOversizeConnClosed  bool   `json:"raw_oversize_conn_closed"`
}

func main() {
	urls := flag.String("urls", "nats://127.0.0.1:14222,nats://127.0.0.1:14223,nats://127.0.0.1:14224", "comma-separated NATS URLs")
	label := flag.String("label", "", "optional image/version label")
	out := flag.String("out", "", "optional JSON result path")
	flag.Parse()

	result, err := probe(strings.Split(*urls, ","), *label)
	if err != nil {
		fmt.Fprintf(os.Stderr, "versionprobe: %v\n", err)
		os.Exit(1)
	}
	data, _ := json.MarshalIndent(result, "", "  ")
	if *out != "" {
		if err := os.WriteFile(*out, append(data, '\n'), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "versionprobe: write %s: %v\n", *out, err)
			os.Exit(1)
		}
	}
	fmt.Printf("label=%s version=%s max_payload=%d headers=%t header_roundtrip=%t no_responders=%t local_oversize_rejected=%t local_conn_alive=%t raw_oversize_rejected=%t raw_conn_closed=%t\n",
		result.Label, result.Version, result.MaxPayload, result.HeadersSupported, result.HeaderRoundtrip,
		result.NoRespondersStatus, result.LocalOversizeRejected, result.LocalConnAlive,
		result.RawOversizeRejected, result.RawOversizeConnClosed)
}

func probe(urls []string, label string) (probeResult, error) {
	result := probeResult{Label: label}
	conn, err := nats.Connect(strings.Join(urls, ","),
		nats.Name("chaoslab-version-probe"),
		nats.Timeout(3*time.Second),
		nats.NoReconnect(),
	)
	if err != nil {
		return result, fmt.Errorf("connect: %w", err)
	}
	defer conn.Close()
	result.Version = conn.ConnectedServerVersion()
	result.MaxPayload = conn.MaxPayload()
	result.HeadersSupported = conn.HeadersSupported()

	sub, err := conn.SubscribeSync("chaoslab.versionprobe.headers")
	if err != nil {
		return result, fmt.Errorf("subscribe: %w", err)
	}
	defer sub.Unsubscribe()
	if err := conn.Flush(); err != nil {
		return result, fmt.Errorf("flush subscribe: %w", err)
	}
	msg := nats.NewMsg("chaoslab.versionprobe.headers")
	msg.Header.Set("X-Chaos-Probe", "yes")
	msg.Data = []byte("header-body")
	if err := conn.PublishMsg(msg); err != nil {
		return result, fmt.Errorf("publish header: %w", err)
	}
	got, err := sub.NextMsg(2 * time.Second)
	result.HeaderRoundtrip = err == nil && got.Header.Get("X-Chaos-Probe") == "yes" && string(got.Data) == "header-body"

	_, err = conn.Request("chaoslab.versionprobe.no.such.subject", []byte("x"), 2*time.Second)
	if err != nil {
		result.NoRespondersError = err.Error()
		lower := strings.ToLower(err.Error())
		result.NoRespondersStatus = errors.Is(err, nats.ErrNoResponders) ||
			strings.Contains(lower, "no responders") || strings.Contains(lower, "503")
	}

	if result.MaxPayload > 0 {
		oversize := make([]byte, result.MaxPayload+1)
		err = conn.Publish("chaoslab.versionprobe.headers", oversize)
		result.LocalOversizeRejected = errors.Is(err, nats.ErrMaxPayload)
		if err != nil {
			result.LocalOversizeError = err.Error()
		}
		followUp := nats.NewMsg("chaoslab.versionprobe.headers")
		followUp.Header.Set("X-Chaos-Probe", "alive")
		followUp.Data = []byte("ok")
		result.LocalConnAlive = conn.PublishMsg(followUp) == nil && conn.FlushTimeout(2*time.Second) == nil
		rawErr, serverErr, closed, err := rawOversizeProbe(urls[0], result.MaxPayload+1)
		if err != nil {
			return result, fmt.Errorf("raw oversize probe: %w", err)
		}
		result.RawOversizeWriteError = rawErr
		result.RawOversizeServerError = serverErr
		result.RawOversizeConnClosed = closed
		result.RawOversizeRejected = strings.Contains(strings.ToLower(serverErr), "payload") || rawErr != "" || closed
	}
	return result, nil
}

func rawOversizeProbe(rawURL string, payloadSize int64) (writeErr, serverErr string, closed bool, err error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", "", false, err
	}
	addr := u.Host
	if !strings.Contains(addr, ":") {
		addr += ":4222"
	}
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		return "", "", false, err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	reader := bufio.NewReader(conn)
	info, err := reader.ReadString('\n')
	if err != nil || !strings.HasPrefix(info, "INFO ") {
		return "", "", false, fmt.Errorf("read INFO: %v (%q)", err, info)
	}
	_, _ = conn.Write([]byte("CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"no_responders\":true}\r\n"))
	// NATS rejects an oversized PUB from its header alone, before reading the
	// payload, so sending the header avoids socket-buffer-dependent writes.
	head := fmt.Sprintf("PUB chaoslab.versionprobe.raw %d\r\n", payloadSize)
	_ = conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write([]byte(head)); err != nil {
		writeErr = err.Error()
	}
	_ = conn.SetReadDeadline(time.Now().Add(1500 * time.Millisecond))
	line, readErr := reader.ReadString('\n')
	serverErr = strings.TrimSpace(line)
	if readErr != nil && !isTimeout(readErr) {
		serverErr = strings.TrimSpace(serverErr + " " + readErr.Error())
		closed = true
	}
	_ = conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	if _, followErr := reader.ReadString('\n'); followErr != nil && !isTimeout(followErr) {
		closed = true
	}
	return writeErr, serverErr, closed, nil
}

func isTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}
