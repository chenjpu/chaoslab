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
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/chenjpu/chaoslab/internal/model"
	"github.com/chenjpu/chaoslab/internal/oracle"
)

// resourceArtifact mirrors the resources.json layout written by the runner.
type resourceArtifact struct {
	Baseline     model.ResourceSnapshot `json:"baseline"`
	Final        model.ResourceSnapshot `json:"final"`
	EarlyMetrics model.MetricsSnapshot  `json:"early_metrics"`
	LateMetrics  model.MetricsSnapshot  `json:"late_metrics"`
}

// Recheck re-evaluates one existing artifact directory with the current oracle
// without re-running the scenario. It streams calls.jsonl instead of loading
// the whole ledger into memory and writes the new summary/report to outDir
// (defaults to <dir>/recheck) so the original evidence stays untouched.
func Recheck(dir, outDir string) (model.Summary, error) {
	if strings.TrimSpace(dir) == "" {
		return model.Summary{}, fmt.Errorf("recheck: empty artifact directory")
	}
	if outDir == "" {
		outDir = filepath.Join(dir, "recheck")
	}
	var summary model.Summary
	if err := readJSONFile(filepath.Join(dir, "summary.json"), &summary); err != nil {
		return model.Summary{}, err
	}
	var resources resourceArtifact
	if err := readJSONFile(filepath.Join(dir, "resources.json"), &resources); err != nil {
		return model.Summary{}, err
	}
	faults := summary.Faults
	if _, err := os.Stat(filepath.Join(dir, "faults.jsonl")); err == nil {
		loaded, err := readJSONLines[model.FaultWindow](filepath.Join(dir, "faults.jsonl"))
		if err != nil {
			return model.Summary{}, err
		}
		faults = loaded
	} else if !errors.Is(err, os.ErrNotExist) {
		return model.Summary{}, fmt.Errorf("recheck: stat faults.jsonl: %w", err)
	}
	var checks []model.MicroCheck
	if _, err := os.Stat(filepath.Join(dir, "micro-checks.json")); err == nil {
		if err := readJSONFile(filepath.Join(dir, "micro-checks.json"), &checks); err != nil {
			return model.Summary{}, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return model.Summary{}, fmt.Errorf("recheck: stat micro-checks.json: %w", err)
	}
	early := resources.EarlyMetrics
	if _, err := os.Stat(filepath.Join(dir, "metrics-early.json")); err == nil {
		if err := readJSONFile(filepath.Join(dir, "metrics-early.json"), &early); err != nil {
			return model.Summary{}, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return model.Summary{}, fmt.Errorf("recheck: stat metrics-early.json: %w", err)
	}
	late := resources.LateMetrics
	if _, err := os.Stat(filepath.Join(dir, "metrics-late.json")); err == nil {
		if err := readJSONFile(filepath.Join(dir, "metrics-late.json"), &late); err != nil {
			return model.Summary{}, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return model.Summary{}, fmt.Errorf("recheck: stat metrics-late.json: %w", err)
	}

	// cancel-checks.json was added after earlier runs. When it is absent and
	// the ledger contains expect_cancel calls, skip only the cancel checks and
	// report the gap instead of fabricating missing observations or emitting
	// false cancel-not-published/cancel-not-consumed findings.
	cancels, cancelChecksPresent := []model.CancelCheck(nil), false
	if _, err := os.Stat(filepath.Join(dir, "cancel-checks.json")); err == nil {
		if err := readJSONFile(filepath.Join(dir, "cancel-checks.json"), &cancels); err != nil {
			return model.Summary{}, err
		}
		cancelChecksPresent = true
	} else if !errors.Is(err, os.ErrNotExist) {
		return model.Summary{}, fmt.Errorf("recheck: stat cancel-checks.json: %w", err)
	}

	outcomes := make(map[string]int)
	callCount := 0
	skippedCancelCalls := 0
	stream := func(yield func(model.CallRecord) error) error {
		return streamJSONLines(filepath.Join(dir, "calls.jsonl"), func(call model.CallRecord) error {
			callCount++
			outcomes[call.Outcome]++
			if call.ExpectCancel && !cancelChecksPresent {
				skippedCancelCalls++
				call.ExpectCancel = false
			}
			return yield(call)
		})
	}
	input := oracle.Input{
		Faults:                faults,
		MicroChecks:           checks,
		Early:                 early,
		Late:                  late,
		DrainWindow:           summary.Config.DrainWindow,
		ConnectionDrainWindow: summary.Config.ConnectionDrainWindow,
		Handlers:              summary.Handlers,
		Cancels:               cancels,
		Baseline:              resources.Baseline,
		Final:                 resources.Final,
	}
	report, err := oracle.EvaluateObservedStream(input, stream)
	if err != nil {
		return model.Summary{}, fmt.Errorf("recheck: evaluate calls.jsonl: %w", err)
	}
	resourceVerdict := oracle.EvaluateResources(resources.Baseline, resources.Final)
	report.Strict = append(report.Strict, resourceVerdict.Strict...)
	report.Lenient = append(report.Lenient, resourceVerdict.Lenient...)

	warnings := summary.Warnings
	if skippedCancelCalls > 0 {
		warnings = append(warnings, fmt.Sprintf(
			"recheck: cancel-checks.json missing; skipped cancel verification for %d expect_cancel calls", skippedCancelCalls))
	}
	summary.Calls = callCount
	summary.Outcomes = outcomes
	summary.Faults = faults
	summary.Warnings = warnings
	summary.StrictCount = len(report.Strict)
	summary.LenientCount = len(report.Lenient)
	summary.KnownBoundaryCount = len(report.KnownBoundaries)
	summary.StrictPassed = summary.StrictCount == 0
	summary.LenientPassed = summary.LenientCount == 0
	summary.Oracle = report

	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return model.Summary{}, fmt.Errorf("recheck: mkdir %s: %w", outDir, err)
	}
	data, err := json.MarshalIndent(summary, "", "  ")
	if err != nil {
		return model.Summary{}, fmt.Errorf("recheck: marshal summary: %w", err)
	}
	if err := os.WriteFile(filepath.Join(outDir, "summary.json"), append(data, '\n'), 0o644); err != nil {
		return model.Summary{}, fmt.Errorf("recheck: write summary.json: %w", err)
	}
	if err := os.WriteFile(filepath.Join(outDir, "report.md"), []byte(RenderReport(summary)), 0o644); err != nil {
		return model.Summary{}, fmt.Errorf("recheck: write report.md: %w", err)
	}
	return summary, nil
}

func readJSONFile(path string, dst any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("recheck: read %s: %w", filepath.Base(path), err)
	}
	if err := json.Unmarshal(data, dst); err != nil {
		return fmt.Errorf("recheck: decode %s: %w", filepath.Base(path), err)
	}
	return nil
}

func readJSONLines[T any](path string) ([]T, error) {
	var out []T
	if err := streamJSONLines(path, func(v T) error {
		out = append(out, v)
		return nil
	}); err != nil {
		return nil, err
	}
	return out, nil
}

func streamJSONLines[T any](path string, fn func(T) error) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("recheck: open %s: %w", filepath.Base(path), err)
	}
	defer f.Close()
	dec := json.NewDecoder(bufio.NewReaderSize(f, 256*1024))
	line := 0
	for {
		var v T
		err := dec.Decode(&v)
		if errors.Is(err, io.EOF) {
			return nil
		}
		line++
		if err != nil {
			var zero T
			return fmt.Errorf("recheck: decode %s entry %d (%T): %w", filepath.Base(path), line, zero, err)
		}
		if err := fn(v); err != nil {
			return err
		}
	}
}
