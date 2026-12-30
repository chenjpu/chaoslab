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
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/chenjpu/chaoslab/internal/model"
)

const maxReportFindings = 200

// RenderReport renders the Markdown report for one run summary.
func RenderReport(s model.Summary) string {
	var b strings.Builder
	line := func(format string, args ...any) {
		fmt.Fprintf(&b, format, args...)
		b.WriteByte('\n')
	}

	line("# ChaosLab report: %s (seed %d)", s.Scenario, s.Seed)
	line("")
	line("## Verdict")
	line("")
	line("- **strict**: %s (%d violations)", passFail(s.StrictPassed), s.StrictCount)
	line("- **lenient**: %s (%d violations)", passFail(s.LenientPassed), s.LenientCount)
	line("")

	line("## Run")
	line("")
	line("- Scenario: `%s`", s.Scenario)
	line("- Level: `%s`", s.Level)
	line("- Seed: `%d`", s.Seed)
	line("- Target: %s", s.Target)
	line("- Target commit: `%s`", s.TargetCommit)
	line("- Go: `%s`", s.GoVersion)
	line("- nats-server: `%s`", s.NatsVersion)
	line("- Started: `%s`", s.StartedAt.Format(time.RFC3339Nano))
	line("- Ended: `%s`", s.EndedAt.Format(time.RFC3339Nano))
	line("- Wall duration: %.1f ms", s.DurationMS)
	line("- Services: %d", s.Services)
	line("- Workers: %d", s.Workers)
	line("- Calls: %d", s.Calls)
	line("- Outcomes: %s", formatOutcomes(s.Outcomes))
	line("- Call timeout: `%s`", s.Config.CallTimeout)
	line("- Settle: `%s`", s.Config.Settle)
	line("- Configured faults: `%s`", formatFaultSet(s.Config.FaultSet))
	if len(s.Config.FrameFaults) > 0 {
		line("- Configured frame faults: `%s`", strings.Join(s.Config.FrameFaults, " ; "))
	}
	line("")

	line("## Fault windows")
	line("")
	if len(s.Faults) == 0 {
		line("No faults were injected.")
	} else {
		line("| ID | Kind | Target | Started (UTC) | Duration (ms) | Error |")
		line("| --- | --- | --- | --- | ---: | --- |")
		for _, f := range s.Faults {
			line("| `%s` | `%s` | `%s` | %s | %.1f | %s |",
				f.ID, f.Kind, f.Target, f.StartedAt.Format("15:04:05.000"), f.DurationMS, mdCell(f.Error))
		}
	}
	line("")

	line("## Known connection-loss boundaries")
	line("")
	if len(s.Oracle.KnownBoundaries) == 0 {
		line("None.")
	} else {
		line("| Kind | Side | Procedure | Stream | Call | Client code | Faults | Age (ms) | Reason |")
		line("| --- | --- | --- | --- | --- | --- | --- | ---: | --- |")
		for _, boundary := range s.Oracle.KnownBoundaries {
			line("| `%s` | `%s` | `%s` | `%s` | `%s` | `%s` | `%s` | %.1f | %s |",
				boundary.Kind, boundary.Side, boundary.Procedure, boundary.StreamID,
				boundary.CallID, boundary.ClientCode, strings.Join(boundary.Faults, ","),
				boundary.AgeMS, mdCell(boundary.Reason))
		}
	}
	line("")

	line("## Oracle findings")
	line("")
	line("### Lenient")
	line("")
	writeFindings(&b, s.Oracle.Lenient)
	line("")
	line("### Strict")
	line("")
	writeFindings(&b, s.Oracle.Strict)
	line("")

	line("## Warnings")
	line("")
	if len(s.Warnings) == 0 {
		line("No warnings.")
	} else {
		for _, warning := range s.Warnings {
			line("- %s", oneLine(warning))
		}
	}
	line("")

	line("## Artifacts")
	line("")
	line("- `summary.json` — machine-readable summary and oracle verdicts")
	line("- `report.md` — this report")
	line("- `calls.jsonl` — every observed call attempt")
	line("- `faults.jsonl` — every completed fault window")
	line("- `events.jsonl` — timeline of phases, mounts, NATS reconnects, faults, and warnings")
	line("- `metrics-early.json`, `metrics-late.json` — metrics snapshots after probes and teardown of the load")
	line("- `micro-checks.json` — PING, INFO, and STATS discovery checks")
	line("- `cancel-checks.json` — cancel milestone and server stream end observations for expect_cancel calls")
	line("- `resources.json` — baseline/final goroutine, fd, and heap snapshots plus proxy counters")
	line("- `goroutines.txt`, `heap.pprof` — end-of-run dumps")
	line("- `nats-server.log` — external NATS server log")
	line("")

	line("## Reproduce")
	line("")
	line("```sh")
	line("%s", reproduceCommand(s))
	line("```")
	return b.String()
}

func passFail(ok bool) string {
	if ok {
		return "PASS"
	}
	return "FAIL"
}

func mdCell(s string) string {
	if s == "" {
		return ""
	}
	s = strings.ReplaceAll(oneLine(s), "|", "\\|")
	return s
}

func oneLine(s string) string {
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	if len(s) > 500 {
		return s[:500] + "...(truncated)"
	}
	return s
}

func formatOutcomes(outcomes map[string]int) string {
	if len(outcomes) == 0 {
		return "none"
	}
	keys := make([]string, 0, len(outcomes))
	for key := range outcomes {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", key, outcomes[key]))
	}
	return strings.Join(parts, ", ")
}

func formatFaultSet(faults []string) string {
	if len(faults) == 0 {
		return "none"
	}
	return strings.Join(faults, ",")
}

func reproduceCommand(s model.Summary) string {
	var b strings.Builder
	b.WriteString("go run ./cmd/chaos run")
	fmt.Fprintf(&b, " --scenario %s --seed %d", s.Config.Scenario, s.Config.Seed)
	if s.Config.Duration != 0 {
		fmt.Fprintf(&b, " --duration %s", s.Config.Duration)
	}
	if s.Config.Workers != 0 {
		fmt.Fprintf(&b, " --workers %d", s.Config.Workers)
	}
	if s.Config.Services != 0 {
		fmt.Fprintf(&b, " --services %d", s.Config.Services)
	}
	if s.Config.CallTimeout != 0 {
		fmt.Fprintf(&b, " --call-timeout %s", s.Config.CallTimeout)
	}
	if s.Config.Settle != 0 {
		fmt.Fprintf(&b, " --settle %s", s.Config.Settle)
	}
	fmt.Fprintf(&b, " --faults %s", formatFaultSet(s.Config.FaultSet))
	if len(s.Config.FrameFaults) > 0 {
		fmt.Fprintf(&b, " --frame-faults '%s'", strings.Join(s.Config.FrameFaults, ";"))
	}
	return b.String()
}

func writeFindings(b *strings.Builder, findings []model.Violation) {
	if len(findings) == 0 {
		b.WriteString("No violations.\n")
		return
	}
	limit := len(findings)
	if limit > maxReportFindings {
		limit = maxReportFindings
	}
	for _, v := range findings[:limit] {
		context := ""
		if v.CallID != "" {
			context += fmt.Sprintf(", call `%s`", v.CallID)
		}
		if v.Procedure != "" {
			context += fmt.Sprintf(", procedure `%s`", v.Procedure)
		}
		fmt.Fprintf(b, "- `%s`%s: %s\n", v.Rule, context, oneLine(v.Message))
	}
	if len(findings) > limit {
		fmt.Fprintf(b, "\n_%d further findings are recorded in `summary.json`._\n", len(findings)-limit)
	}
}
