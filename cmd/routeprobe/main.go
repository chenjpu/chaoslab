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

// Command routeprobe checks route-port-only isolation in the netns WAN lab:
// a service subscribed on node-2 must be unreachable from node-1 while direct
// client traffic to node-2 on port 4222 still succeeds.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/nats-io/nats.go"
)

type probeResult struct {
	RouteURL          string `json:"route_url"`
	DirectURL         string `json:"direct_url"`
	DirectCallOK      bool   `json:"direct_call_ok"`
	DirectReply       string `json:"direct_reply,omitempty"`
	RouteCallRejected bool   `json:"route_call_rejected"`
	RouteCallError    string `json:"route_call_error,omitempty"`
}

func main() {
	routeURL := flag.String("route-url", "nats://10.10.0.11:4222", "client URL on the node that must not reach node-2 via routes")
	directURL := flag.String("direct-url", "nats://10.10.0.12:4222", "client URL on node-2 whose client port remains open")
	subject := flag.String("subject", "chaoslab.routeprobe.echo", "probe subject")
	out := flag.String("out", "", "optional JSON output path")
	flag.Parse()

	result := probeResult{RouteURL: *routeURL, DirectURL: *directURL}
	serviceConn, err := nats.Connect(*directURL, nats.Name("routeprobe-service"), nats.Timeout(2*time.Second), nats.NoReconnect())
	if err != nil {
		fmt.Fprintf(os.Stderr, "routeprobe: connect service on %s: %v\n", *directURL, err)
		os.Exit(1)
	}
	defer serviceConn.Close()
	if _, err := serviceConn.Subscribe(*subject, func(m *nats.Msg) {
		_ = m.Respond([]byte("pong"))
	}); err != nil {
		fmt.Fprintf(os.Stderr, "routeprobe: subscribe: %v\n", err)
		os.Exit(1)
	}
	if err := serviceConn.FlushTimeout(2 * time.Second); err != nil {
		fmt.Fprintf(os.Stderr, "routeprobe: flush service: %v\n", err)
		os.Exit(1)
	}

	directConn, err := nats.Connect(*directURL, nats.Name("routeprobe-direct"), nats.Timeout(2*time.Second), nats.NoReconnect())
	if err != nil {
		fmt.Fprintf(os.Stderr, "routeprobe: connect direct: %v\n", err)
		os.Exit(1)
	}
	defer directConn.Close()
	reply, err := directConn.Request(*subject, []byte("ping"), time.Second)
	if err == nil {
		result.DirectCallOK = true
		result.DirectReply = string(reply.Data)
	}

	routeConn, err := nats.Connect(*routeURL, nats.Name("routeprobe-route"), nats.Timeout(2*time.Second), nats.NoReconnect())
	if err != nil {
		fmt.Fprintf(os.Stderr, "routeprobe: connect route node: %v\n", err)
		os.Exit(1)
	}
	defer routeConn.Close()
	if _, err := routeConn.Request(*subject, []byte("ping"), 800*time.Millisecond); err != nil {
		result.RouteCallRejected = true
		result.RouteCallError = err.Error()
	}

	data, _ := json.MarshalIndent(result, "", "  ")
	if *out != "" {
		if err := os.WriteFile(*out, append(data, '\n'), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "routeprobe: write %s: %v\n", *out, err)
			os.Exit(1)
		}
	}
	fmt.Printf("direct_call_ok=%t reply=%q route_call_rejected=%t route_error=%q\n",
		result.DirectCallOK, result.DirectReply, result.RouteCallRejected, result.RouteCallError)
	if !result.DirectCallOK || result.DirectReply != "pong" || !result.RouteCallRejected {
		os.Exit(1)
	}
}
