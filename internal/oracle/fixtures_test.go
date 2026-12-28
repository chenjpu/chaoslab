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
	"testing"
	"time"

	"github.com/chenjpu/chaoslab/internal/model"
)

// TestOverlappingFaultUnionFixture pins #17 compound-fault classification:
// overlapping windows contribute the union of their strict allowed codes.
func TestOverlappingFaultUnionFixture(t *testing.T) {
	t0 := baseTime()
	faults := []model.FaultWindow{
		{ID: "fault-flap", Kind: "proxy-flap", StartedAt: t0, EndedAt: t0.Add(time.Second)},
		{ID: "fault-shutdown", Kind: "service-shutdown", StartedAt: t0.Add(200 * time.Millisecond), EndedAt: t0.Add(time.Second)},
	}
	call := failingCall(t0.Add(100*time.Millisecond), "data_loss")
	call.ID = "compound-data-loss"
	call.StartedAt = t0.Add(100 * time.Millisecond)
	call.EndedAt = t0.Add(300 * time.Millisecond)
	report := Evaluate(Input{
		Calls:    []model.CallRecord{call},
		Faults:   faults,
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
	})
	if len(report.Strict) != 0 || len(report.Lenient) != 0 {
		t.Fatalf("data_loss allowed by proxy-flap union was reported: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
	canceled := failingCall(t0.Add(250*time.Millisecond), "canceled")
	canceled.ID = "compound-canceled"
	canceled.StartedAt = t0.Add(250 * time.Millisecond)
	canceled.EndedAt = t0.Add(350 * time.Millisecond)
	report = Evaluate(Input{
		Calls:    []model.CallRecord{canceled},
		Faults:   faults[:1],
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
	})
	if countRule(report.Strict, "error-code-not-allowed") != 1 {
		t.Fatalf("canceled outside proxy-flap strict set must fail strict: %v", report.Strict)
	}
	if countRule(report.Lenient, "error-code-not-allowed") != 0 {
		t.Fatalf("canceled inside lenient transport set must pass lenient: %v", report.Lenient)
	}
}

// TestOutcomeAndProtocolFixtures covers hang, escaped panic, and protocol
// violations produced by malformed-frame scenarios.
func TestOutcomeAndProtocolFixtures(t *testing.T) {
	t0 := baseTime()
	hang := okCall(t0)
	hang.ID = "fixture-hang"
	hang.Outcome = model.OutcomeHang
	hang.ErrorMessage = "call did not return"
	panicked := okCall(t0)
	panicked.ID = "fixture-panic"
	panicked.Outcome = model.OutcomePanic
	panicked.EscapedPanic = "boom"
	protocol := okCall(t0)
	protocol.ID = "fixture-protocol"
	protocol.ProtocolNote = "forged frame"
	report := Evaluate(Input{
		Calls:    []model.CallRecord{hang, panicked, protocol},
		Baseline: model.ResourceSnapshot{Goroutines: 5},
		Final:    model.ResourceSnapshot{Goroutines: 5},
	})
	for _, rule := range []string{"hang", "escaped-panic", "protocol-violation"} {
		if countRule(report.Strict, rule) != 1 || countRule(report.Lenient, rule) != 1 {
			t.Fatalf("rule %s not shared: strict=%v lenient=%v", rule, report.Strict, report.Lenient)
		}
	}
}

// TestResourceThresholdCalibration pins the strict and lenient resource
// slack boundaries (goroutine/fd 8/32, heap 64/256 MiB).
func TestResourceThresholdCalibration(t *testing.T) {
	base := model.ResourceSnapshot{Goroutines: 10, FDs: 10, FDsKnown: true, HeapAlloc: 1000}
	within := model.ResourceSnapshot{Goroutines: 18, FDs: 18, FDsKnown: true, HeapAlloc: 1000 + 64<<20}
	report := EvaluateResources(base, within)
	if len(report.Strict) != 0 || len(report.Lenient) != 0 {
		t.Fatalf("equal-slack deltas should pass: strict=%v lenient=%v", report.Strict, report.Lenient)
	}
	strictOnly := model.ResourceSnapshot{Goroutines: 19, FDs: 10, FDsKnown: true, HeapAlloc: 1000 + 64<<20 + 1}
	report = EvaluateResources(base, strictOnly)
	if countRule(report.Strict, "goroutine-leak") != 1 || countRule(report.Strict, "heap-growth") != 1 {
		t.Fatalf("strict-only resource findings missing: %v", report.Strict)
	}
	if len(report.Lenient) != 0 {
		t.Fatalf("strict-only resource findings leaked into lenient: %v", report.Lenient)
	}
	both := model.ResourceSnapshot{Goroutines: 43, FDs: 43, FDsKnown: true, HeapAlloc: 1000 + 256<<20 + 1}
	report = EvaluateResources(base, both)
	for _, rule := range []string{"goroutine-leak", "fd-leak", "heap-growth"} {
		if countRule(report.Strict, rule) != 1 || countRule(report.Lenient, rule) != 1 {
			t.Fatalf("resource rule %s not shared: strict=%v lenient=%v", rule, report.Strict, report.Lenient)
		}
	}
}
