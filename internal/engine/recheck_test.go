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

package engine

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/chenjpu/chaoslab/internal/model"
)

func writeRecheckArtifact(t *testing.T, dir string, summary model.Summary, calls []model.CallRecord, resources resourceArtifact) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	write := func(name string, value any) {
		data, err := json.MarshalIndent(value, "", "  ")
		if err != nil {
			t.Fatalf("marshal %s: %v", name, err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), append(data, '\n'), 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	write("summary.json", summary)
	write("resources.json", resources)
	write("micro-checks.json", []model.MicroCheck{})
	var callsBuf strings.Builder
	enc := json.NewEncoder(&callsBuf)
	for _, call := range calls {
		if err := enc.Encode(call); err != nil {
			t.Fatalf("encode call: %v", err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "calls.jsonl"), []byte(callsBuf.String()), 0o644); err != nil {
		t.Fatalf("write calls.jsonl: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "faults.jsonl"), nil, 0o644); err != nil {
		t.Fatalf("write faults.jsonl: %v", err)
	}
}

func TestRecheckReEvaluatesExistingArtifacts(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC()
	summary := model.Summary{
		Scenario:           "light",
		Seed:               7,
		Calls:              1,
		Outcomes:           map[string]int{"ok": 1},
		StrictPassed:       true, // stale verdict; the call below must be re-evaluated
		LenientPassed:      true,
		Config:             model.Config{Scenario: "light", Seed: 7, DrainWindow: 5 * time.Second},
		Handlers:           model.HandlerLifecycle{Started: 1, Exited: 1},
		StrictCount:        0,
		LenientCount:       0,
		KnownBoundaryCount: 0,
	}
	resources := resourceArtifact{
		Baseline: model.ResourceSnapshot{Name: "baseline", Goroutines: 2, FDs: 10, FDsKnown: true},
		Final:    model.ResourceSnapshot{Name: "final", Goroutines: 2, FDs: 10, FDsKnown: true},
	}
	calls := []model.CallRecord{{
		ID:            "call-bad",
		Procedure:     "/svc01/Ping",
		Shape:         model.ShapeUnary,
		Outcome:       model.OutcomeError,
		ErrorCode:     "internal",
		ErrorMessage:  "boom",
		StartedAt:     now,
		EndedAt:       now,
		StartedUnixMS: now.UnixMilli(),
		EndedUnixMS:   now.UnixMilli(),
	}}
	writeRecheckArtifact(t, dir, summary, calls, resources)

	got, err := Recheck(dir, "")
	if err != nil {
		t.Fatalf("Recheck: %v", err)
	}
	if got.StrictPassed || got.LenientPassed {
		t.Fatalf("recheck verdict strict=%t lenient=%t, want both fail", got.StrictPassed, got.LenientPassed)
	}
	if got.StrictCount == 0 || got.LenientCount == 0 {
		t.Fatalf("recheck counts strict=%d lenient=%d, want findings", got.StrictCount, got.LenientCount)
	}
	if got.Calls != 1 || got.Outcomes["error"] != 1 {
		t.Fatalf("recheck calls=%d outcomes=%v, want 1 error", got.Calls, got.Outcomes)
	}
	outDir := filepath.Join(dir, "recheck")
	data, err := os.ReadFile(filepath.Join(outDir, "summary.json"))
	if err != nil {
		t.Fatalf("read recheck summary: %v", err)
	}
	var written model.Summary
	if err := json.Unmarshal(data, &written); err != nil {
		t.Fatalf("decode recheck summary: %v", err)
	}
	if written.StrictPassed || written.StrictCount != got.StrictCount {
		t.Fatalf("written summary verdict mismatch: %+v", written)
	}
	report, err := os.ReadFile(filepath.Join(outDir, "report.md"))
	if err != nil {
		t.Fatalf("read recheck report: %v", err)
	}
	if !strings.Contains(string(report), "ChaosLab report: light (seed 7)") {
		t.Fatalf("report missing header:\n%s", report)
	}
	// The original summary.json must remain untouched.
	orig, err := os.ReadFile(filepath.Join(dir, "summary.json"))
	if err != nil {
		t.Fatalf("read original summary: %v", err)
	}
	var original model.Summary
	if err := json.Unmarshal(orig, &original); err != nil {
		t.Fatalf("decode original summary: %v", err)
	}
	if !original.StrictPassed {
		t.Fatalf("original summary.json was overwritten")
	}
}

func TestRecheckSkipsCancelChecksWhenArtifactLacksThem(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC()
	summary := model.Summary{
		Scenario: "cancel-loss",
		Seed:     1,
		Config:   model.Config{Scenario: "cancel-loss", Seed: 1, DrainWindow: 5 * time.Second},
	}
	resources := resourceArtifact{
		Baseline: model.ResourceSnapshot{Name: "baseline", Goroutines: 2, FDs: 10, FDsKnown: true},
		Final:    model.ResourceSnapshot{Name: "final", Goroutines: 2, FDs: 10, FDsKnown: true},
	}
	calls := []model.CallRecord{{
		ID:              "cancel-call",
		Procedure:       "/svc01/Ping",
		Shape:           model.ShapeUnary,
		Outcome:         model.OutcomeOK,
		StreamID:        "stream-1",
		ExpectCancel:    true,
		ExpectedMessage: 1,
		ReceivedMessage: 1,
		SentMessages:    1,
		DigestExpected:  "digest",
		DigestReceived:  "digest",
		Nonce:           "nonce",
		MetaHeaderGot:   "nonce",
		MetaTrailerGot:  "tr:cancel-call",
		StartedAt:       now,
		EndedAt:         now,
		StartedUnixMS:   now.UnixMilli(),
		EndedUnixMS:     now.UnixMilli(),
	}}
	writeRecheckArtifact(t, dir, summary, calls, resources)

	got, err := Recheck(dir, "")
	if err != nil {
		t.Fatalf("Recheck missing cancel checks: %v", err)
	}
	if !got.StrictPassed || !got.LenientPassed {
		t.Fatalf("missing cancel-checks produced false findings: strict=%d lenient=%d", got.StrictCount, got.LenientCount)
	}
	if len(got.Warnings) != 1 || !strings.Contains(got.Warnings[0], "cancel-checks.json missing") {
		t.Fatalf("warnings = %v, want cancel-checks missing warning", got.Warnings)
	}

	cancelChecks := []model.CancelCheck{{
		CallID:         "cancel-call",
		StreamID:       "stream-1",
		Procedure:      "/svc01/Ping",
		Published:      true,
		ServerEndCode:  "canceled",
		ServerStreamOK: true,
	}}
	data, _ := json.MarshalIndent(cancelChecks, "", "  ")
	if err := os.WriteFile(filepath.Join(dir, "cancel-checks.json"), data, 0o644); err != nil {
		t.Fatalf("write cancel-checks.json: %v", err)
	}
	got, err = Recheck(dir, filepath.Join(t.TempDir(), "out"))
	if err != nil {
		t.Fatalf("Recheck with cancel checks: %v", err)
	}
	if !got.StrictPassed || !got.LenientPassed {
		t.Fatalf("cancel-checks.json present still produced findings: strict=%d lenient=%d", got.StrictCount, got.LenientCount)
	}
	if len(got.Warnings) != 0 {
		t.Fatalf("warnings = %v, want none with cancel-checks.json", got.Warnings)
	}
}

func TestRecheckReportsMissingAndMalformedArtifacts(t *testing.T) {
	if _, err := Recheck(t.TempDir(), ""); err == nil || !strings.Contains(err.Error(), "summary.json") {
		t.Fatalf("Recheck on empty dir error = %v, want summary.json error", err)
	}
	dir := t.TempDir()
	summary := model.Summary{Scenario: "smoke", Seed: 1, Config: model.Config{Scenario: "smoke", Seed: 1, DrainWindow: 5 * time.Second}}
	resources := resourceArtifact{
		Baseline: model.ResourceSnapshot{Name: "baseline", Goroutines: 2, FDs: 10, FDsKnown: true},
		Final:    model.ResourceSnapshot{Name: "final", Goroutines: 2, FDs: 10, FDsKnown: true},
	}
	writeRecheckArtifact(t, dir, summary, nil, resources)
	if err := os.WriteFile(filepath.Join(dir, "calls.jsonl"), []byte("{not-json}\n"), 0o644); err != nil {
		t.Fatalf("write malformed calls.jsonl: %v", err)
	}
	if _, err := Recheck(dir, ""); err == nil || !strings.Contains(err.Error(), "calls.jsonl") {
		t.Fatalf("Recheck malformed calls error = %v, want calls.jsonl error", err)
	}
}
