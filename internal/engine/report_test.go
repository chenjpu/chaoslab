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
	"strings"
	"testing"
	"time"

	"github.com/chenjpu/chaoslab/internal/model"
)

func TestReportSeparatesKnownConnectionLossBoundaries(t *testing.T) {
	summary := model.Summary{
		Scenario:           "light",
		Seed:               1,
		StrictPassed:       true,
		LenientPassed:      true,
		KnownBoundaryCount: 1,
		Oracle: model.OracleReport{
			KnownBoundaries: []model.BoundaryRecord{{
				Kind:       "connection-loss-stream",
				Side:       "server:primary#g1",
				Procedure:  "/svc01/Count",
				StreamID:   "stream-loss",
				CallID:     "call-loss",
				ClientCode: "unavailable",
				Faults:     []string{"proxy-cut"},
				AgeMS:      12000,
				Reason:     "awaiting keepalive or Shutdown",
			}},
		},
		Config: model.Config{Scenario: "light", Seed: 1, Duration: 20 * time.Second},
	}
	report := RenderReport(summary)
	for _, want := range []string{
		"## Known connection-loss boundaries",
		"connection-loss-stream",
		"server:primary#g1",
		"/svc01/Count",
		"stream-loss",
		"call-loss",
		"unavailable",
		"proxy-cut",
	} {
		if !strings.Contains(report, want) {
			t.Fatalf("report missing %q:\n%s", want, report)
		}
	}
	summary.Oracle.KnownBoundaries = nil
	report = RenderReport(summary)
	if !strings.Contains(report, "## Known connection-loss boundaries\n\nNone.") {
		t.Fatalf("empty boundary report missing None section:\n%s", report)
	}
}
