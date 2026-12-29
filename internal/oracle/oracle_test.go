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

package oracle

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/chenjpu/chaoslab/internal/model"
)

func baseTime() time.Time {
	return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
}

func okCall(t time.Time) model.CallRecord {
	const id = "call-1"
	call := model.CallRecord{
		ID:              id,
		Phase:           "load",
		Procedure:       "/svc01/Echo",
		Shape:           model.ShapeUnary,
		Behavior:        model.BehaviorNormal,
		StartedAt:       t,
		EndedAt:         t.Add(10 * time.Millisecond),
		Outcome:         model.OutcomeOK,
		SentMessages:    1,
		ReceivedMessage: 1,
		ExpectedMessage: 1,
		DigestExpected:  "sha256:abc",
		DigestReceived:  "sha256:abc",
		Nonce:           "nonce-1",
		MetaHeaderGot:   "nonce-1",
		MetaTrailerGot:  "tr:call-1",
	}
	return call
}

func failingCall(t time.Time, code string) model.CallRecord {
	call := okCall(t)
	call.Outcome = model.OutcomeError
	call.ErrorCode = code
	call.ErrorMessage = "boom"
	return call
}

func countRule(vs []model.Violation, rule string) int {
	n := 0
	for _, v := range vs {
		if v.Rule == rule {
			n++
		}
	}
	return n
}

func TestCleanRunPassesBothModes(t *testing.T) {
	t0 := baseTime()
	report := Evaluate(Input{
		Calls:    []model.CallRecord{okCall(t0)},
		Baseline: model.ResourceSnapshot{Goroutines: 5, HeapAlloc: 100},
		Final:    model.ResourceSnapshot{Goroutines: 5, HeapAlloc: 100},
	})
	if len(report.Strict) != 0 || len(report.Lenient) != 0 {
		t.Fatalf("clean run reported violations: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
}

func TestSuccessContractViolationsAreShared(t *testing.T) {
	t0 := baseTime()
	call := okCall(t0)
	call.MetaTrailerGot = "wrong"
	call.DigestReceived = "sha256:def"
	report := Evaluate(Input{
		Calls:    []model.CallRecord{call},
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
	})
	if countRule(report.Strict, "success-metadata-trailer") != 1 || countRule(report.Strict, "success-content-digest") != 1 {
		t.Fatalf("strict missing success violations: %v", report.Strict)
	}
	if countRule(report.Lenient, "success-metadata-trailer") != 1 || countRule(report.Lenient, "success-content-digest") != 1 {
		t.Fatalf("lenient missing success violations: %v", report.Lenient)
	}
}

func TestUnexpectedErrorOutsideFaultsFailsBoth(t *testing.T) {
	t0 := baseTime()
	report := Evaluate(Input{
		Calls:    []model.CallRecord{failingCall(t0, "unavailable")},
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
	})
	if countRule(report.Strict, "error-code-not-allowed") != 1 || countRule(report.Lenient, "error-code-not-allowed") != 1 {
		t.Fatalf("expected shared error finding: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
}

func TestExpectedErrorMessageContains(t *testing.T) {
	t0 := baseTime()
	call := failingCall(t0, "data_loss")
	call.ExpectedCode = "data_loss"
	call.ExpectedErrorContains = "response queue overflowed"
	call.ErrorMessage = "something else"
	report := Evaluate(Input{
		Calls:    []model.CallRecord{call},
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
	})
	if countRule(report.Strict, "error-message-mismatch") != 1 ||
		countRule(report.Lenient, "error-message-mismatch") != 1 {
		t.Fatalf("missing error-message-mismatch: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
	call.ErrorMessage = "response queue overflowed: sent too fast"
	report = Evaluate(Input{
		Calls:    []model.CallRecord{call},
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
	})
	if len(report.Strict) != 0 || len(report.Lenient) != 0 {
		t.Fatalf("matching message still reported: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
}

func TestExpectedErrorMessageEmptyAfterDowngrade(t *testing.T) {
	t0 := baseTime()
	call := failingCall(t0, "invalid_argument")
	call.ExpectedCode = "invalid_argument"
	call.ExpectedErrorEmpty = true
	call.ErrorMessage = "procedure too long survived downgrade"
	report := Evaluate(Input{
		Calls:    []model.CallRecord{call},
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
	})
	if countRule(report.Strict, "error-message-not-empty") != 1 ||
		countRule(report.Lenient, "error-message-not-empty") != 1 {
		t.Fatalf("missing error-message-not-empty: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
	call.ErrorMessage = ""
	report = Evaluate(Input{
		Calls:    []model.CallRecord{call},
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
	})
	if len(report.Strict) != 0 || len(report.Lenient) != 0 {
		t.Fatalf("empty downgraded message still reported: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
}

// TestResourceLimitsExpectedErrorAndZeroLiveFixture pins the resource-limits
// oracle contract: expected matrix errors pass when their code and message
// match and every side drains to Live == 0; a wrong code or a live stream
// still fails.
func TestResourceLimitsExpectedErrorAndZeroLiveFixture(t *testing.T) {
	t0 := baseTime()
	cases := []struct{ code, contains string }{
		{"resource_exhausted", "send stalled"},
		{"invalid_argument", "requires a deadline"},
		{"deadline_exceeded", "stream made no progress"},
		{"unavailable", "server sent no frame"},
		{"unimplemented", "unknown response encoding"},
		{"internal", "duplicate header"},
	}
	calls := make([]model.CallRecord, 0, len(cases))
	late := model.MetricsSnapshot{Name: "late", CapturedAt: t0.Add(time.Second)}
	for i, tc := range cases {
		call := failingCall(t0, tc.code)
		call.ID = fmt.Sprintf("limits-%d", i)
		call.Procedure = fmt.Sprintf("/svc01/Limit%d", i)
		call.ExpectedCode = tc.code
		call.ExpectedErrorContains = tc.contains
		call.ErrorMessage = tc.contains + ": fixture"
		calls = append(calls, call)
		late.Counts = append(late.Counts, model.MetricCount{
			Side: "client:limits", Procedure: call.Procedure, Started: 1, Ready: 1, Ended: 1,
		})
	}
	evaluate := func(inputCalls []model.CallRecord, snapshot model.MetricsSnapshot) model.OracleReport {
		return Evaluate(Input{
			Calls:       inputCalls,
			Late:        snapshot,
			DrainWindow: 5 * time.Second,
			Baseline:    model.ResourceSnapshot{Goroutines: 5},
			Final:       model.ResourceSnapshot{Goroutines: 5},
		})
	}
	report := evaluate(calls, late)
	if len(report.Strict) != 0 || len(report.Lenient) != 0 {
		t.Fatalf("resource-limits fixture should pass: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
	bad := append([]model.CallRecord(nil), calls...)
	bad[0].ErrorCode = "internal"
	report = evaluate(bad, late)
	if countRule(report.Strict, "error-code-not-allowed") != 1 || countRule(report.Lenient, "error-code-not-allowed") != 1 {
		t.Fatalf("wrong resource-limits code must fail both: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
	leaked := late
	leaked.Counts = append([]model.MetricCount(nil), late.Counts...)
	leaked.Counts[0].Ended = 0
	leaked.Counts[0].Live = 1
	report = evaluate(calls, leaked)
	if countRule(report.Lenient, "streams-not-drained") != 1 {
		t.Fatalf("live resource-limits stream must fail lenient: %v", report.Lenient)
	}
}

func TestLateMetadataExpectationViolations(t *testing.T) {
	t0 := baseTime()
	call := failingCall(t0, "canceled")
	call.ExpectedCode = "canceled"
	call.ExpectNoHeader = true
	call.ExpectNoTrailer = true
	call.MetaHeaderGot = "late-header"
	call.MetaTrailerGot = "late-trailer"
	report := Evaluate(Input{
		Calls:    []model.CallRecord{call},
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
	})
	if countRule(report.Strict, "late-response-header-visible") != 1 ||
		countRule(report.Strict, "late-response-trailer-visible") != 1 {
		t.Fatalf("strict missing late metadata violations: %v", report.Strict)
	}
	if countRule(report.Lenient, "late-response-header-visible") != 1 ||
		countRule(report.Lenient, "late-response-trailer-visible") != 1 {
		t.Fatalf("lenient missing late metadata violations: %v", report.Lenient)
	}
}

func TestDirectionalDelayFaultCodesMatchProxyDelay(t *testing.T) {
	t0 := baseTime()
	for _, kind := range []string{"proxy-delay-c2s", "proxy-delay-s2c"} {
		faults := []model.FaultWindow{{
			ID:        "f1",
			Kind:      kind,
			StartedAt: t0.Add(-time.Second),
			EndedAt:   t0.Add(time.Minute),
		}}
		report := Evaluate(Input{
			Calls:    []model.CallRecord{failingCall(t0, "deadline_exceeded")},
			Faults:   faults,
			Baseline: model.ResourceSnapshot{Goroutines: 5},
			Final:    model.ResourceSnapshot{Goroutines: 5},
		})
		if len(report.Strict) != 0 || len(report.Lenient) != 0 {
			t.Fatalf("%s: deadline_exceeded should be allowed, got strict=%v lenient=%v", kind, report.Strict, report.Lenient)
		}
		report = Evaluate(Input{
			Calls:    []model.CallRecord{failingCall(t0, "resource_exhausted")},
			Faults:   faults,
			Baseline: model.ResourceSnapshot{Goroutines: 5},
			Final:    model.ResourceSnapshot{Goroutines: 5},
		})
		if countRule(report.Strict, "error-code-not-allowed") != 1 {
			t.Fatalf("%s: strict should reject resource_exhausted: %v", kind, report.Strict)
		}
	}
}

func TestStrictAndLenientErrorSetsDiffer(t *testing.T) {
	t0 := baseTime()
	faults := []model.FaultWindow{{
		ID:        "f1",
		Kind:      "proxy-delay",
		StartedAt: t0.Add(-time.Second),
		EndedAt:   t0.Add(time.Minute),
	}}
	// resource_exhausted is a transport-class code accepted by lenient mode
	// during any fault window, but not by the strict per-fault mapping.
	report := Evaluate(Input{
		Calls:    []model.CallRecord{failingCall(t0, "resource_exhausted")},
		Faults:   faults,
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
	})
	if countRule(report.Strict, "error-code-not-allowed") != 1 {
		t.Fatalf("strict should reject resource_exhausted under proxy-delay: %v", report.Strict)
	}
	if len(report.Lenient) != 0 {
		t.Fatalf("lenient should allow transport-class failure under a fault: %v", report.Lenient)
	}
}

func TestPostFaultGraceDiffers(t *testing.T) {
	t0 := baseTime()
	faults := []model.FaultWindow{{
		ID:        "f1",
		Kind:      "proxy-delay",
		StartedAt: t0.Add(-2 * time.Second),
		EndedAt:   t0,
	}}
	call := failingCall(t0.Add(2*time.Second), "unavailable")
	report := Evaluate(Input{
		Calls:    []model.CallRecord{call},
		Faults:   faults,
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
	})
	if countRule(report.Strict, "error-code-not-allowed") != 1 {
		t.Fatalf("strict should treat call 2s after fault as outside the 1s grace: %v", report.Strict)
	}
	if len(report.Lenient) != 0 {
		t.Fatalf("lenient 3s grace should allow call 2s after fault: %v", report.Lenient)
	}
}

func TestRecoveryFailureFailsBoth(t *testing.T) {
	t0 := baseTime()
	faults := []model.FaultWindow{{
		ID:        "f1",
		Kind:      "nats-kill",
		StartedAt: t0.Add(-time.Second),
		EndedAt:   t0.Add(10 * time.Second),
	}}
	call := failingCall(t0, "unavailable")
	call.Recovery = true
	report := Evaluate(Input{
		Calls:    []model.CallRecord{call},
		Faults:   faults,
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
	})
	if countRule(report.Strict, "recovery-failed") != 1 || countRule(report.Lenient, "recovery-failed") != 1 {
		t.Fatalf("recovery failure must fail both: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
}

func TestEscapedPanicFailsBoth(t *testing.T) {
	t0 := baseTime()
	call := okCall(t0)
	call.Outcome = model.OutcomePanic
	call.EscapedPanic = "handler panic"
	report := Evaluate(Input{
		Calls:    []model.CallRecord{call},
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
	})
	if countRule(report.Strict, "escaped-panic") != 1 || countRule(report.Lenient, "escaped-panic") != 1 {
		t.Fatalf("panic must fail both: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
}

func TestMetricsConservationStrictOnlyForEarlySnapshot(t *testing.T) {
	input := Input{
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
		Early: model.MetricsSnapshot{Counts: []model.MetricCount{{
			Side: "client", Procedure: "/svc01/Echo", Started: 2, Ended: 1, Live: 0,
		}}},
	}
	report := Evaluate(input)
	if countRule(report.Strict, "metrics-not-conserved") != 1 {
		t.Fatalf("strict should flag early conservation: %v", report.Strict)
	}
	if len(report.Lenient) != 0 {
		t.Fatalf("early snapshot should not add lenient finding: %v", report.Lenient)
	}
}

func TestMicroStatsMismatchFailsBoth(t *testing.T) {
	report := Evaluate(Input{
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
		Late: model.MetricsSnapshot{Counts: []model.MetricCount{{
			Side: "server:primary#g2", Procedure: "/svc01/Echo", Started: 4, Ready: 4, Ended: 4,
		}}},
		MicroChecks: []model.MicroCheck{{
			Phase: "final", Service: "svc01", OK: true, MountSide: "server:primary#g2",
			NumRequests: 5, NumErrors: 0,
		}},
	})
	if countRule(report.Strict, "micro-metrics-mismatch") != 1 || countRule(report.Lenient, "micro-metrics-mismatch") != 1 {
		t.Fatalf("micro mismatch must fail both: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
}

func TestResourceLeakThresholds(t *testing.T) {
	report := Evaluate(Input{
		Baseline: model.ResourceSnapshot{Goroutines: 10},
		Final:    model.ResourceSnapshot{Goroutines: 18}, // delta 8: strict slack allows, lenient slack allows
	})
	if len(report.Strict) != 0 || len(report.Lenient) != 0 {
		t.Fatalf("delta 8 should be within both slacks: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
	report = Evaluate(Input{
		Baseline: model.ResourceSnapshot{Goroutines: 10, FDs: 10, FDsKnown: true, HeapAlloc: 1 << 20},
		Final:    model.ResourceSnapshot{Goroutines: 45, FDs: 50, FDsKnown: true, HeapAlloc: 400 << 20},
	})
	if countRule(report.Strict, "goroutine-leak") != 1 || countRule(report.Lenient, "goroutine-leak") != 1 {
		t.Fatalf("goroutine leak must fail both: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
	if countRule(report.Strict, "fd-leak") != 1 || countRule(report.Strict, "heap-growth") != 1 {
		t.Fatalf("strict should flag fd and heap growth: %v", report.Strict)
	}
}

func TestPerStreamDrainViolationIdentifiesStream(t *testing.T) {
	t0 := baseTime()
	snapshot := func(ageMS float64) model.MetricsSnapshot {
		return model.MetricsSnapshot{
			Counts: []model.MetricCount{{
				Side: "client", Procedure: "/svc01/Count", Started: 1, Ready: 1, Live: 1,
			}},
			LiveStreams: []model.LiveStream{{
				Side: "client", Procedure: "/svc01/Count", StreamID: "stream-live",
				StartedAt: t0, AgeMS: ageMS,
			}},
		}
	}
	report := Evaluate(Input{
		Early:                 snapshot(6000),
		Late:                  snapshot(6000),
		DrainWindow:           5 * time.Second,
		ConnectionDrainWindow: 5 * time.Second,
		Baseline:              model.ResourceSnapshot{Goroutines: 5},
		Final:                 model.ResourceSnapshot{Goroutines: 5},
	})
	for _, mode := range []struct {
		name string
		list []model.Violation
	}{{"strict", report.Strict}, {"lenient", report.Lenient}} {
		var found *model.Violation
		for i := range mode.list {
			if mode.list[i].Rule == "streams-not-drained" {
				found = &mode.list[i]
				break
			}
		}
		if found == nil {
			t.Fatalf("%s: missing streams-not-drained: %v", mode.name, mode.list)
		}
		if found.Fields["side"] != "client" || found.Fields["procedure"] != "/svc01/Count" ||
			found.Fields["stream_id"] != "stream-live" {
			t.Fatalf("%s: violation fields = %v, want side/procedure/stream_id", mode.name, found.Fields)
		}
	}

	// A connection-loss fault widens the deadline: the same 6s-old stream is
	// still inside a 10s connection drain window.
	faults := []model.FaultWindow{{
		ID: "f1", Kind: "proxy-cut", StartedAt: t0, EndedAt: t0.Add(time.Second),
	}}
	report = Evaluate(Input{
		Faults:                faults,
		Late:                  snapshot(6000),
		DrainWindow:           time.Second,
		ConnectionDrainWindow: 10 * time.Second,
		Baseline:              model.ResourceSnapshot{Goroutines: 5},
		Final:                 model.ResourceSnapshot{Goroutines: 5},
	})
	if countRule(report.Lenient, "streams-not-drained") != 0 {
		t.Fatalf("stream inside connection drain window was flagged: %v", report.Lenient)
	}
	report = Evaluate(Input{
		Faults:                faults,
		Late:                  snapshot(12000),
		DrainWindow:           time.Second,
		ConnectionDrainWindow: 10 * time.Second,
		Baseline:              model.ResourceSnapshot{Goroutines: 5},
		Final:                 model.ResourceSnapshot{Goroutines: 5},
	})
	if countRule(report.Lenient, "streams-not-drained") != 1 {
		t.Fatalf("stream past connection drain window was not flagged: %v", report.Lenient)
	}
}

func TestStreamPairingHandlerAndCancelFixtures(t *testing.T) {
	t0 := baseTime()
	call := failingCall(t0, "canceled")
	call.ExpectedCode = "canceled"
	call.ExpectCancel = true
	call.StreamID = "stream-cancel"
	pairing := model.MetricsSnapshot{
		StreamIssues: []model.StreamIssue{{
			Side: "server:primary#g1", Procedure: call.Procedure, StreamID: "stream-bad",
			Kind: "duplicate-start", Message: "duplicate StreamStarted",
		}},
	}
	report := Evaluate(Input{
		Calls: []model.CallRecord{call},
		Cancels: []model.CancelCheck{{
			CallID: call.ID, StreamID: "stream-cancel", Procedure: call.Procedure,
		}},
		Early: pairing,
		Late:  pairing,
		Handlers: model.HandlerLifecycle{
			Started: 2, Exited: 1,
			Active: []model.HandlerObservation{{
				CallID: call.ID, Procedure: call.Procedure, StreamID: "stream-active",
				StartedAt: t0, AgeMS: 9000,
			}},
		},
		DrainWindow: 5 * time.Second,
		Baseline:    model.ResourceSnapshot{Goroutines: 5},
		Final:       model.ResourceSnapshot{Goroutines: 5},
	})
	if countRule(report.Strict, "cancel-not-published") != 1 || countRule(report.Lenient, "cancel-not-published") != 1 {
		t.Fatalf("missing cancel-not-published: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
	if countRule(report.Strict, "cancel-not-consumed") != 1 || countRule(report.Lenient, "cancel-not-consumed") != 1 {
		t.Fatalf("missing cancel-not-consumed: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
	if countRule(report.Strict, "handler-not-exited") != 1 || countRule(report.Lenient, "handler-not-exited") != 1 {
		t.Fatalf("missing handler-not-exited: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
	if countRule(report.Strict, "stream-pairing") != 1 || countRule(report.Lenient, "stream-pairing") != 1 {
		t.Fatalf("missing stream-pairing: strict=%v lenient=%v", report.Strict, report.Lenient)
	}

	report = Evaluate(Input{
		Calls: []model.CallRecord{call},
		Cancels: []model.CancelCheck{{
			CallID: call.ID, StreamID: "stream-cancel", Procedure: call.Procedure,
			Published: true, ServerEndCode: "canceled", ServerStreamOK: true,
		}},
		DrainWindow: 5 * time.Second,
		Baseline:    model.ResourceSnapshot{Goroutines: 5},
		Final:       model.ResourceSnapshot{Goroutines: 5},
	})
	if len(report.Strict) != 0 || len(report.Lenient) != 0 {
		t.Fatalf("delivered cancel still reported: strict=%v lenient=%v", report.Strict, report.Lenient)
	}

	deadlineCall := failingCall(t0, "deadline_exceeded")
	deadlineCall.ExpectedCode = "deadline_exceeded"
	deadlineCall.ExpectCancel = true
	deadlineCall.StreamID = "stream-deadline"
	report = Evaluate(Input{
		Calls: []model.CallRecord{deadlineCall},
		Cancels: []model.CancelCheck{{
			CallID: deadlineCall.ID, StreamID: "stream-deadline", Procedure: deadlineCall.Procedure,
			Published: true, ServerEndCode: "deadline_exceeded", ServerStreamOK: true,
		}},
		DrainWindow: 5 * time.Second,
		Baseline:    model.ResourceSnapshot{Goroutines: 5},
		Final:       model.ResourceSnapshot{Goroutines: 5},
	})
	if len(report.Strict) != 0 || len(report.Lenient) != 0 {
		t.Fatalf("deadline server outcome should satisfy cancel check: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
}

func TestConnectionLossBoundaryClassifiedSeparately(t *testing.T) {
	t0 := baseTime()
	call := failingCall(t0.Add(50*time.Millisecond), "unavailable")
	call.ID = "call-loss"
	call.StreamID = "stream-loss"
	call.Procedure = "/svc01/Count"
	call.EndedAt = t0.Add(150 * time.Millisecond)
	faults := []model.FaultWindow{{
		ID: "fault-01-proxy-cut", Kind: "proxy-cut",
		StartedAt: t0, EndedAt: t0.Add(time.Second),
	}}
	serverSnapshot := model.MetricsSnapshot{
		CapturedAt: t0.Add(12 * time.Second),
		Counts: []model.MetricCount{{
			Side: "server:primary#g1", Procedure: call.Procedure, Started: 1, Ready: 1, Live: 1,
		}},
		LiveStreams: []model.LiveStream{{
			Side: "server:primary#g1", Procedure: call.Procedure, StreamID: call.StreamID,
			Server: true, Ready: true, StartedAt: t0, AgeMS: 12000,
		}},
	}
	handlers := model.HandlerLifecycle{
		Started: 1,
		Active: []model.HandlerObservation{{
			CallID: call.ID, Procedure: call.Procedure, StreamID: call.StreamID,
			StartedAt: t0, AgeMS: 12000,
		}},
	}
	report := Evaluate(Input{
		Calls:                 []model.CallRecord{call},
		Faults:                faults,
		Early:                 serverSnapshot,
		Late:                  serverSnapshot,
		Handlers:              handlers,
		DrainWindow:           5 * time.Second,
		ConnectionDrainWindow: 10 * time.Second,
		Baseline:              model.ResourceSnapshot{Goroutines: 5},
		Final:                 model.ResourceSnapshot{Goroutines: 5},
	})
	if len(report.Strict) != 0 || len(report.Lenient) != 0 {
		t.Fatalf("connection-loss boundary reported as violation: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
	if len(report.KnownBoundaries) != 2 {
		t.Fatalf("known boundaries = %+v, want stream + handler", report.KnownBoundaries)
	}
	kinds := map[string]model.BoundaryRecord{}
	for _, boundary := range report.KnownBoundaries {
		kinds[boundary.Kind] = boundary
		if boundary.CallID != call.ID || boundary.StreamID != call.StreamID ||
			boundary.ClientCode != "unavailable" || len(boundary.Faults) != 1 || boundary.Faults[0] != "proxy-cut" {
			t.Fatalf("boundary lacks attribution fields: %+v", boundary)
		}
	}
	if _, ok := kinds["connection-loss-stream"]; !ok {
		t.Fatalf("missing stream boundary: %+v", report.KnownBoundaries)
	}
	if _, ok := kinds["connection-loss-handler"]; !ok {
		t.Fatalf("missing handler boundary: %+v", report.KnownBoundaries)
	}

	// An explicit transport stop (canceled, not a connection-loss code) stays a
	// real violation even when a connection-loss fault overlaps.
	explicitStop := call
	explicitStop.ErrorCode = "canceled"
	report = Evaluate(Input{
		Calls:                 []model.CallRecord{explicitStop},
		Faults:                faults,
		Late:                  serverSnapshot,
		Handlers:              handlers,
		DrainWindow:           5 * time.Second,
		ConnectionDrainWindow: 10 * time.Second,
		Baseline:              model.ResourceSnapshot{Goroutines: 5},
		Final:                 model.ResourceSnapshot{Goroutines: 5},
	})
	if len(report.KnownBoundaries) != 0 {
		t.Fatalf("explicit stop classified as connection-loss boundary: %+v", report.KnownBoundaries)
	}
	if countRule(report.Lenient, "streams-not-drained") != 1 || countRule(report.Lenient, "handler-not-exited") != 1 {
		t.Fatalf("explicit stop residue not reported: %v", report.Lenient)
	}

	// A client-side leak is never a server connection-loss boundary.
	clientSnapshot := serverSnapshot
	clientSnapshot.LiveStreams = []model.LiveStream{{
		Side: "client", Procedure: call.Procedure, StreamID: call.StreamID,
		Server: false, StartedAt: t0, AgeMS: 12000,
	}}
	clientSnapshot.Counts = []model.MetricCount{{
		Side: "client", Procedure: call.Procedure, Started: 1, Ready: 1, Live: 1,
	}}
	report = Evaluate(Input{
		Calls:                 []model.CallRecord{call},
		Faults:                faults,
		Late:                  clientSnapshot,
		DrainWindow:           5 * time.Second,
		ConnectionDrainWindow: 10 * time.Second,
		Baseline:              model.ResourceSnapshot{Goroutines: 5},
		Final:                 model.ResourceSnapshot{Goroutines: 5},
	})
	if len(report.KnownBoundaries) != 0 || countRule(report.Lenient, "streams-not-drained") != 1 {
		t.Fatalf("client-side leak misclassified: boundaries=%+v findings=%v", report.KnownBoundaries, report.Lenient)
	}

	// A call that starts beyond the post-fault grace with no overlapping
	// connection-loss window stays a real leak.
	lateCall := call
	lateCall.StartedAt = t0.Add(5 * time.Second)
	lateCall.EndedAt = t0.Add(5*time.Second + 100*time.Millisecond)
	report = Evaluate(Input{
		Calls:                 []model.CallRecord{lateCall},
		Faults:                faults,
		Late:                  serverSnapshot,
		DrainWindow:           5 * time.Second,
		ConnectionDrainWindow: 10 * time.Second,
		Baseline:              model.ResourceSnapshot{Goroutines: 5},
		Final:                 model.ResourceSnapshot{Goroutines: 5},
	})
	if len(report.KnownBoundaries) != 0 || countRule(report.Lenient, "streams-not-drained") != 1 {
		t.Fatalf("out-of-window leak misclassified: boundaries=%+v findings=%v", report.KnownBoundaries, report.Lenient)
	}
}

func TestConnectionLossHandshakeFrameClassifiedSeparately(t *testing.T) {
	t0 := baseTime()
	call := failingCall(t0.Add(50*time.Millisecond), "internal")
	call.ID = "call-handshake"
	call.StreamID = "stream-handshake"
	call.Procedure = "/svc09/Echo"
	call.ErrorMessage = "frame msg before ready"
	call.EndedAt = t0.Add(150 * time.Millisecond)
	faults := []model.FaultWindow{{
		ID: "fault-09-nats-stop", Kind: "nats-stop",
		StartedAt: t0, EndedAt: t0.Add(time.Second),
	}}
	report := Evaluate(Input{
		Calls:                 []model.CallRecord{call},
		Faults:                faults,
		DrainWindow:           5 * time.Second,
		ConnectionDrainWindow: 10 * time.Second,
		Baseline:              model.ResourceSnapshot{Goroutines: 5},
		Final:                 model.ResourceSnapshot{Goroutines: 5},
	})
	if len(report.Strict) != 0 || len(report.Lenient) != 0 {
		t.Fatalf("handshake boundary reported as violation: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
	if len(report.KnownBoundaries) != 1 {
		t.Fatalf("known boundaries = %+v, want handshake boundary", report.KnownBoundaries)
	}
	boundary := report.KnownBoundaries[0]
	if boundary.Kind != "connection-loss-handshake-frame" || boundary.CallID != call.ID ||
		boundary.StreamID != call.StreamID || boundary.ClientCode != "internal" ||
		len(boundary.Faults) != 1 || boundary.Faults[0] != "nats-stop" {
		t.Fatalf("handshake boundary lacks attribution: %+v", boundary)
	}

	// The same frame error outside any connection-loss window stays a real
	// protocol failure.
	outside := call
	outside.StartedAt = t0.Add(5 * time.Second)
	outside.EndedAt = t0.Add(5*time.Second + 100*time.Millisecond)
	report = Evaluate(Input{
		Calls:    []model.CallRecord{outside},
		Faults:   faults,
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
	})
	if len(report.KnownBoundaries) != 0 {
		t.Fatalf("out-of-window handshake error classified: %+v", report.KnownBoundaries)
	}
	if countRule(report.Strict, "error-code-not-allowed") != 1 || countRule(report.Lenient, "error-code-not-allowed") != 1 {
		t.Fatalf("out-of-window handshake error not reported: strict=%v lenient=%v", report.Strict, report.Lenient)
	}

	// A different internal error during a connection-loss window is not
	// absorbed by the handshake classifier.
	other := call
	other.ID = "call-other-internal"
	other.ErrorMessage = "unexpected server state"
	report = Evaluate(Input{
		Calls:    []model.CallRecord{other},
		Faults:   faults,
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
	})
	if len(report.KnownBoundaries) != 0 || countRule(report.Strict, "error-code-not-allowed") != 1 {
		t.Fatalf("unrelated internal error misclassified: boundaries=%+v strict=%v", report.KnownBoundaries, report.Strict)
	}
}

func TestConnectionLossResponseFrameClassifiedSeparately(t *testing.T) {
	t0 := baseTime()
	call := failingCall(t0.Add(50*time.Millisecond), "unimplemented")
	call.ID = "call-response-frame"
	call.StreamID = "stream-response-frame"
	call.Procedure = "/svc01/Collect"
	call.Shape = model.ShapeClient
	call.ErrorMessage = "unary stream has zero messages"
	call.EndedAt = t0.Add(150 * time.Millisecond)
	faults := []model.FaultWindow{{
		ID: "fault-04-proxy-flap", Kind: "proxy-flap",
		StartedAt: t0, EndedAt: t0.Add(time.Second),
	}}
	report := Evaluate(Input{
		Calls:                 []model.CallRecord{call},
		Faults:                faults,
		DrainWindow:           5 * time.Second,
		ConnectionDrainWindow: 10 * time.Second,
		Baseline:              model.ResourceSnapshot{Goroutines: 5},
		Final:                 model.ResourceSnapshot{Goroutines: 5},
	})
	if len(report.Strict) != 0 || len(report.Lenient) != 0 {
		t.Fatalf("response-frame boundary reported as violation: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
	if len(report.KnownBoundaries) != 1 || report.KnownBoundaries[0].Kind != "connection-loss-response-frame" {
		t.Fatalf("known boundaries = %+v, want response-frame boundary", report.KnownBoundaries)
	}

	// A bidi call with the same error message is not a client-stream response
	// loss and stays a real failure during the fault window.
	bidi := call
	bidi.ID = "call-bidi-zero"
	bidi.Shape = model.ShapeBidi
	report = Evaluate(Input{
		Calls:    []model.CallRecord{bidi},
		Faults:   faults,
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
	})
	if len(report.KnownBoundaries) != 0 || countRule(report.Strict, "error-code-not-allowed") != 1 {
		t.Fatalf("bidi zero-message error misclassified: boundaries=%+v strict=%v", report.KnownBoundaries, report.Strict)
	}
}

func TestExpectedErrorBehavior(t *testing.T) {
	t0 := baseTime()
	call := okCall(t0)
	call.Behavior = model.BehaviorFail
	call.Outcome = model.OutcomeError
	call.ExpectedCode = "invalid_argument"
	call.ErrorCode = "invalid_argument"
	call.ErrorDetail = "chaos-detail:call-1"
	report := Evaluate(Input{
		Calls:    []model.CallRecord{call},
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
	})
	if len(report.Strict) != 0 || len(report.Lenient) != 0 {
		t.Fatalf("expected fail behavior should pass: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
	call.ErrorDetail = "wrong"
	report = Evaluate(Input{
		Calls:    []model.CallRecord{call},
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
	})
	if countRule(report.Strict, "expected-error-detail") != 1 || countRule(report.Lenient, "expected-error-detail") != 1 {
		t.Fatalf("wrong expected-error detail must fail both: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
}

func TestEvaluateObservedStreamMatchesSlice(t *testing.T) {
	t0 := baseTime()
	faults := []model.FaultWindow{{
		ID: "fault-01-proxy-cut", Kind: "proxy-cut",
		StartedAt: t0, EndedAt: t0.Add(time.Second),
	}}
	ok := okCall(t0.Add(20 * time.Millisecond))
	ok.ID = "call-ok"
	cancelCall := failingCall(t0.Add(50*time.Millisecond), "canceled")
	cancelCall.ID = "call-cancel"
	cancelCall.StreamID = "stream-cancel"
	cancelCall.ExpectedCode = "canceled"
	cancelCall.ExpectCancel = true
	cancelCall.EndedAt = t0.Add(150 * time.Millisecond)
	liveCall := failingCall(t0.Add(60*time.Millisecond), "unavailable")
	liveCall.ID = "call-live"
	liveCall.StreamID = "stream-live"
	liveCall.Procedure = "/svc01/Count"
	liveCall.EndedAt = t0.Add(160 * time.Millisecond)
	handlerCall := failingCall(t0.Add(70*time.Millisecond), "unavailable")
	handlerCall.ID = "call-handler"
	handlerCall.StreamID = "stream-handler"
	handlerCall.Procedure = "/svc01/Collect"
	handlerCall.EndedAt = t0.Add(170 * time.Millisecond)
	handshake := failingCall(t0.Add(80*time.Millisecond), "internal")
	handshake.ID = "call-handshake"
	handshake.StreamID = "stream-handshake"
	handshake.ErrorMessage = "frame msg before ready"
	handshake.EndedAt = t0.Add(180 * time.Millisecond)

	late := model.MetricsSnapshot{
		CapturedAt: t0.Add(12 * time.Second),
		Counts: []model.MetricCount{{
			Side: "server:primary#g1", Procedure: liveCall.Procedure, Started: 1, Ready: 1, Live: 1,
		}},
		LiveStreams: []model.LiveStream{{
			Side: "server:primary#g1", Procedure: liveCall.Procedure, StreamID: liveCall.StreamID,
			Server: true, Ready: true, StartedAt: t0, AgeMS: 12000,
		}},
	}
	input := Input{
		Calls:  []model.CallRecord{ok, cancelCall, liveCall, handlerCall, handshake},
		Faults: faults,
		Cancels: []model.CancelCheck{{
			CallID: cancelCall.ID, StreamID: cancelCall.StreamID, Procedure: cancelCall.Procedure,
			Published: true, ServerEndCode: "canceled", ServerStreamOK: true,
		}},
		Late: late,
		Handlers: model.HandlerLifecycle{
			Started: 1,
			Active: []model.HandlerObservation{{
				CallID: handlerCall.ID, Procedure: handlerCall.Procedure,
				StreamID: handlerCall.StreamID, StartedAt: t0, AgeMS: 12000,
			}},
		},
		DrainWindow:           5 * time.Second,
		ConnectionDrainWindow: 10 * time.Second,
	}
	want := EvaluateObserved(input)
	got, err := EvaluateObservedStream(input, func(yield func(model.CallRecord) error) error {
		for _, call := range input.Calls {
			if err := yield(call); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("EvaluateObservedStream: %v", err)
	}
	if !reflect.DeepEqual(want, got) {
		t.Fatalf("stream report differs:\nwant=%+v\ngot =%+v", want, got)
	}
	if len(got.KnownBoundaries) != 3 {
		t.Fatalf("known boundaries = %+v, want live + handler + handshake", got.KnownBoundaries)
	}
}

func TestClientStreamConnectionLossTailTruncationBoundary(t *testing.T) {
	t0 := baseTime()
	call := okCall(t0.Add(50 * time.Millisecond))
	call.ID = "call-client-tail"
	call.Shape = model.ShapeClient
	call.Procedure = "/svc01/Collect"
	call.StreamID = "stream-client-tail"
	call.StreamCount = 4
	call.SentMessages = 4
	call.MetaTrailerGot = "tr:call-client-tail"
	call.DigestExpected = "sha256:expected"
	call.DigestReceived = "sha256:prefix-only"
	call.EndedAt = t0.Add(150 * time.Millisecond)
	faults := []model.FaultWindow{{
		ID: "fault-628-proxy-flap", Kind: "proxy-flap",
		StartedAt: t0, EndedAt: t0.Add(time.Second),
	}}
	report := Evaluate(Input{
		Calls:                 []model.CallRecord{call},
		Faults:                faults,
		DrainWindow:           5 * time.Second,
		ConnectionDrainWindow: 10 * time.Second,
		Baseline:              model.ResourceSnapshot{Goroutines: 5},
		Final:                 model.ResourceSnapshot{Goroutines: 5},
	})
	if len(report.Strict) != 0 || len(report.Lenient) != 0 {
		t.Fatalf("tail truncation reported as violation: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
	if len(report.KnownBoundaries) != 1 || report.KnownBoundaries[0].Kind != "connection-loss-client-stream-tail" {
		t.Fatalf("known boundaries = %+v, want client-stream tail boundary", report.KnownBoundaries)
	}

	// The same digest mismatch outside a connection-loss window remains a
	// real success-content violation.
	outside := call
	outside.StartedAt = t0.Add(5 * time.Second)
	outside.EndedAt = t0.Add(5*time.Second + 100*time.Millisecond)
	report = Evaluate(Input{
		Calls:    []model.CallRecord{outside},
		Faults:   faults,
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
	})
	if len(report.KnownBoundaries) != 0 || countRule(report.Strict, "success-content-digest") != 1 {
		t.Fatalf("out-of-window digest mismatch misclassified: boundaries=%+v strict=%v", report.KnownBoundaries, report.Strict)
	}

	// A unary digest mismatch during the fault window is still a real failure.
	unary := call
	unary.ID = "call-unary-digest"
	unary.Shape = model.ShapeUnary
	report = Evaluate(Input{
		Calls:    []model.CallRecord{unary},
		Faults:   faults,
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
	})
	if len(report.KnownBoundaries) != 0 || countRule(report.Strict, "success-content-digest") != 1 {
		t.Fatalf("unary digest mismatch misclassified: boundaries=%+v strict=%v", report.KnownBoundaries, report.Strict)
	}
}
