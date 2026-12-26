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
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats"

	"github.com/chenjpu/chaoslab/internal/model"
)

func TestMetricsRecorderPerStreamLifecycle(t *testing.T) {
	recorder := NewMetricsRecorder()
	client := recorder.MetricsForSide("client")
	server := recorder.MetricsForSide("server:primary#g1")
	startedAt := time.Now().Add(-time.Second).UTC()
	client.StreamStarted(connectnats.StreamMetrics{
		StreamID: "stream-1", Procedure: "/svc01/Count", StartedAt: startedAt,
	})
	client.StreamReady(connectnats.StreamMetrics{
		StreamID: "stream-1", Procedure: "/svc01/Count", StartedAt: startedAt,
	}, 0)
	server.StreamStarted(connectnats.StreamMetrics{
		StreamID: "stream-1", Procedure: "/svc01/Count", Server: true, StartedAt: startedAt,
	})
	early := recorder.Snapshot("early", 1)
	if len(early.LiveStreams) != 2 {
		t.Fatalf("early live streams = %d, want 2", len(early.LiveStreams))
	}
	if early.LiveStreams[0].StreamID != "stream-1" || early.LiveStreams[0].AgeMS < 900 {
		t.Fatalf("unexpected live stream detail: %+v", early.LiveStreams[0])
	}
	if len(early.StreamIssues) != 0 {
		t.Fatalf("unexpected issues: %+v", early.StreamIssues)
	}

	server.StreamEnded(
		connectnats.StreamMetrics{StreamID: "stream-1", Procedure: "/svc01/Count", Server: true},
		connect.NewError(connect.CodeCanceled, "canceled"),
	)
	client.StreamEnded(
		connectnats.StreamMetrics{StreamID: "stream-1", Procedure: "/svc01/Count"},
		nil,
	)
	late := recorder.Snapshot("late", 2)
	if len(late.LiveStreams) != 0 || recorder.Live() != 0 {
		t.Fatalf("streams not drained: live=%d liveStreams=%+v", recorder.Live(), late.LiveStreams)
	}
	if code, ok := recorder.ServerEndedCode("stream-1"); !ok || code != "canceled" {
		t.Fatalf("ServerEndedCode = %q, %t; want canceled, true", code, ok)
	}

	// Pairing anomalies carry side, procedure, and stream token.
	client.StreamStarted(connectnats.StreamMetrics{StreamID: "dup", Procedure: "/svc01/Count"})
	client.StreamStarted(connectnats.StreamMetrics{StreamID: "dup", Procedure: "/svc01/Count"})
	client.StreamEnded(connectnats.StreamMetrics{StreamID: "unknown", Procedure: "/svc01/Count"}, nil)
	snap := recorder.Snapshot("issues", 4)
	kinds := map[string]model.StreamIssue{}
	for _, issue := range snap.StreamIssues {
		kinds[issue.Kind] = issue
	}
	for _, want := range []string{"duplicate-start", "end-without-start"} {
		issue, ok := kinds[want]
		if !ok {
			t.Fatalf("missing issue kind %q: %+v", want, snap.StreamIssues)
		}
		if issue.Side != "client" || issue.Procedure != "/svc01/Count" || issue.StreamID == "" {
			t.Fatalf("issue %q lacks location fields: %+v", want, issue)
		}
	}
}

func TestHandlerTrackerReportsActiveHandlers(t *testing.T) {
	tracker := newHandlerTracker()
	first := tracker.start(model.HandlerObservation{CallID: "call-1", Procedure: "/svc01/Ping"})
	second := tracker.start(model.HandlerObservation{CallID: "call-2", Procedure: "/svc01/Count"})
	tracker.exit(first)
	snap := tracker.snapshot()
	if snap.Started != 2 || snap.Exited != 1 || len(snap.Active) != 1 {
		t.Fatalf("unexpected tracker snapshot: %+v", snap)
	}
	if snap.Active[0].CallID != "call-2" || snap.Active[0].Procedure != "/svc01/Count" {
		t.Fatalf("unexpected active handler: %+v", snap.Active[0])
	}
	tracker.exit(second)
	if snap = tracker.snapshot(); len(snap.Active) != 0 || snap.Exited != 2 {
		t.Fatalf("handler exit not recorded: %+v", snap)
	}
}
