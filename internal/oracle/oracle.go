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

// Package oracle evaluates one run under the strict and lenient contracts.
// The same trace is judged twice; strict-only findings point at contract
// precision or narrow failure modes, while lenient findings are high-confidence
// framework bug candidates.
package oracle

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/chenjpu/chaoslab/internal/model"
)

const (
	strictPostFaultGrace  = 1 * time.Second
	lenientPostFaultGrace = 3 * time.Second
	strictGoroutineSlack  = 8
	lenientGoroutineSlack = 32
	strictFDSlack         = 8
	lenientFDSlack        = 32
	strictHeapGrowth      = 64 << 20
	lenientHeapGrowth     = 256 << 20
)

var strictFaultCodes = map[string]map[string]bool{
	"proxy-delay":      {"deadline_exceeded": true, "unavailable": true},
	"proxy-delay-c2s":  {"deadline_exceeded": true, "unavailable": true},
	"proxy-delay-s2c":  {"deadline_exceeded": true, "unavailable": true},
	"proxy-cut":        {"unavailable": true, "deadline_exceeded": true, "data_loss": true},
	"proxy-bandwidth":  {"deadline_exceeded": true, "unavailable": true},
	"proxy-flap":       {"unavailable": true, "deadline_exceeded": true, "data_loss": true},
	"nats-kill":        {"unavailable": true, "deadline_exceeded": true, "data_loss": true},
	"nats-stop":        {"unavailable": true, "deadline_exceeded": true, "data_loss": true},
	"max-payload":      {"resource_exhausted": true, "unavailable": true, "deadline_exceeded": true, "data_loss": true},
	"service-shutdown": {"unavailable": true, "deadline_exceeded": true, "canceled": true},
	"client-cancel":    {"canceled": true, "deadline_exceeded": true},
	"client-restart":   {"canceled": true, "unavailable": true, "deadline_exceeded": true},
	"client-shutdown":  {"canceled": true, "unavailable": true, "deadline_exceeded": true},
}

var lenientTransportCodes = map[string]bool{
	"canceled":           true,
	"deadline_exceeded":  true,
	"unavailable":        true,
	"data_loss":          true,
	"resource_exhausted": true,
	"aborted":            true,
}

// Input is everything the oracle needs to judge one run.
type Input struct {
	Calls       []model.CallRecord
	Faults      []model.FaultWindow
	MicroChecks []model.MicroCheck
	Early       model.MetricsSnapshot
	Late        model.MetricsSnapshot
	Baseline    model.ResourceSnapshot
	Final       model.ResourceSnapshot
}

// Evaluate returns the strict and lenient findings for one run.
func Evaluate(in Input) model.OracleReport {
	report := EvaluateObserved(in)
	resources := EvaluateResources(in.Baseline, in.Final)
	report.Strict = append(report.Strict, resources.Strict...)
	report.Lenient = append(report.Lenient, resources.Lenient...)
	return report
}

// EvaluateObserved judges the call ledger, metrics, and discovery checks. The
// resource verdict is returned separately so a runner can release its ledger
// before sampling the final heap and goroutine counts.
func EvaluateObserved(in Input) model.OracleReport {
	var report model.OracleReport
	addStrict := func(v model.Violation) {
		v.Mode = "strict"
		report.Strict = append(report.Strict, v)
	}
	addLenient := func(v model.Violation) {
		v.Mode = "lenient"
		report.Lenient = append(report.Lenient, v)
	}
	addBoth := func(v model.Violation) {
		addStrict(v)
		addLenient(v)
	}

	for _, call := range in.Calls {
		evaluateCall(call, in.Faults, addStrict, addLenient, addBoth)
	}
	evaluateMetrics(in, addStrict, addLenient)
	evaluateMicro(in, addBoth)
	return report
}

// EvaluateResources compares the baseline and final resource snapshots.
func EvaluateResources(baseline, final model.ResourceSnapshot) model.OracleReport {
	var report model.OracleReport
	addStrict := func(v model.Violation) {
		v.Mode = "strict"
		report.Strict = append(report.Strict, v)
	}
	addLenient := func(v model.Violation) {
		v.Mode = "lenient"
		report.Lenient = append(report.Lenient, v)
	}
	evaluateResources(Input{Baseline: baseline, Final: final}, addStrict, addLenient)
	return report
}

func evaluateCall(
	call model.CallRecord,
	faults []model.FaultWindow,
	addStrict, addLenient, addBoth func(model.Violation),
) {
	base := model.Violation{CallID: call.ID, Procedure: call.Procedure}

	if call.Outcome == model.OutcomePanic {
		v := base
		v.Rule = "escaped-panic"
		v.Message = fmt.Sprintf("call panicked outside the framework's recovery: %s", call.EscapedPanic)
		addBoth(v)
		return
	}
	if call.Outcome == model.OutcomeHang {
		v := base
		v.Rule = "hang"
		v.Message = call.ErrorMessage
		addBoth(v)
		return
	}
	if call.ProtocolNote != "" {
		v := base
		v.Rule = "protocol-violation"
		v.Message = call.ProtocolNote
		addBoth(v)
	}
	if call.ExpectNoHeader && call.MetaHeaderGot != "" {
		v := base
		v.Rule = "late-response-header-visible"
		v.Message = fmt.Sprintf("late response header %q became visible after terminal", call.MetaHeaderGot)
		addBoth(v)
	}
	if call.ExpectNoTrailer && call.MetaTrailerGot != "" {
		v := base
		v.Rule = "late-response-trailer-visible"
		v.Message = fmt.Sprintf("late response trailer %q became visible after terminal", call.MetaTrailerGot)
		addBoth(v)
	}

	strictOverlap := overlappingFaults(call, faults, strictPostFaultGrace)
	lenientOverlap := overlappingFaults(call, faults, lenientPostFaultGrace)
	strictAllowed := allowedStrict(strictOverlap)
	lenientAllowed := allowedLenient(lenientOverlap)

	checkSuccess := func() {
		if call.ExpectedCode != "" {
			v := base
			v.Rule = "expected-error-but-succeeded"
			v.Message = fmt.Sprintf("method %s was expected to end with %q but succeeded", call.Behavior, call.ExpectedCode)
			addBoth(v)
			return
		}
		if call.ReceivedMessage != call.ExpectedMessage {
			v := base
			v.Rule = "success-message-count"
			v.Message = fmt.Sprintf("successful call returned %d messages, want %d", call.ReceivedMessage, call.ExpectedMessage)
			addBoth(v)
		}
		expectedSent := 1
		if call.Shape == model.ShapeClient || call.Shape == model.ShapeBidi {
			expectedSent = call.StreamCount
		}
		if call.SentMessages != expectedSent {
			v := base
			v.Rule = "success-request-count"
			v.Message = fmt.Sprintf("successful call sent %d request messages, want %d", call.SentMessages, expectedSent)
			addBoth(v)
		}
		if call.DigestReceived == "" || call.DigestReceived != call.DigestExpected {
			v := base
			v.Rule = "success-content-digest"
			v.Message = "successful call payload, count, or order did not match the expected digest"
			v.Fields = map[string]any{"expected": call.DigestExpected, "got": call.DigestReceived}
			addBoth(v)
		}
		if call.MetaHeaderGot != call.Nonce {
			v := base
			v.Rule = "success-metadata-header"
			v.Message = fmt.Sprintf("response header X-Chaos-Echo = %q, want %q", call.MetaHeaderGot, call.Nonce)
			addBoth(v)
		}
		if want := "tr:" + call.ID; call.MetaTrailerGot != want {
			v := base
			v.Rule = "success-metadata-trailer"
			v.Message = fmt.Sprintf("response trailer X-Chaos-Trailer = %q, want %q", call.MetaTrailerGot, want)
			addBoth(v)
		}
	}

	if call.Recovery {
		if call.Outcome != model.OutcomeOK {
			v := base
			v.Rule = "recovery-failed"
			v.Message = fmt.Sprintf("post-fault recovery call failed with %s: %s", call.ErrorCode, call.ErrorMessage)
			v.Fields = map[string]any{"error_code": call.ErrorCode}
			addBoth(v)
			return
		}
		checkSuccess()
		return
	}

	switch call.Outcome {
	case model.OutcomeOK:
		checkSuccess()
		return
	case model.OutcomeError:
		// handled below
	default:
		v := base
		v.Rule = "unknown-outcome"
		v.Message = fmt.Sprintf("unknown call outcome %q", call.Outcome)
		addBoth(v)
		return
	}

	if call.ExpectedCode != "" {
		if call.ErrorCode == call.ExpectedCode {
			if call.ExpectedErrorContains != "" && !strings.Contains(call.ErrorMessage, call.ExpectedErrorContains) {
				v := base
				v.Rule = "error-message-mismatch"
				v.Message = fmt.Sprintf("error %q message %q does not contain %q", call.ErrorCode, call.ErrorMessage, call.ExpectedErrorContains)
				addBoth(v)
			}
			if call.Behavior == model.BehaviorFail {
				wantDetail := "chaos-detail:" + call.ID
				if call.ErrorDetail != wantDetail {
					v := base
					v.Rule = "expected-error-detail"
					v.Message = fmt.Sprintf("error detail = %q, want %q", call.ErrorDetail, wantDetail)
					addBoth(v)
				}
			}
			return
		}
		if !strictAllowed[call.ErrorCode] {
			v := base
			v.Rule = "error-code-not-allowed"
			v.Message = fmt.Sprintf("expected error method %s ended with %q; allowed by faults %v: %s",
				call.Behavior, call.ErrorCode, faultKinds(strictOverlap), sortedKeys(strictAllowed))
			v.Fields = map[string]any{"error_code": call.ErrorCode, "faults": faultKinds(strictOverlap)}
			addStrict(v)
		}
		if !lenientAllowed[call.ErrorCode] {
			v := base
			v.Rule = "error-code-not-allowed"
			v.Message = fmt.Sprintf("expected error method %s ended with %q outside the lenient fault set: %s",
				call.Behavior, call.ErrorCode, sortedKeys(lenientAllowed))
			v.Fields = map[string]any{"error_code": call.ErrorCode, "faults": faultKinds(lenientOverlap)}
			addLenient(v)
		}
		return
	}

	if !strictAllowed[call.ErrorCode] {
		v := base
		v.Rule = "error-code-not-allowed"
		v.Message = fmt.Sprintf("call failed with %q (%s); allowed by overlapping strict faults %v: %s",
			call.ErrorCode, call.ErrorMessage, faultKinds(strictOverlap), sortedKeys(strictAllowed))
		v.Fields = map[string]any{"error_code": call.ErrorCode, "faults": faultKinds(strictOverlap)}
		addStrict(v)
	}
	if !lenientAllowed[call.ErrorCode] {
		v := base
		v.Rule = "error-code-not-allowed"
		v.Message = fmt.Sprintf("call failed with %q (%s); allowed by overlapping lenient faults %v: %s",
			call.ErrorCode, call.ErrorMessage, faultKinds(lenientOverlap), sortedKeys(lenientAllowed))
		v.Fields = map[string]any{"error_code": call.ErrorCode, "faults": faultKinds(lenientOverlap)}
		addLenient(v)
	}
}

func overlappingFaults(call model.CallRecord, faults []model.FaultWindow, grace time.Duration) []model.FaultWindow {
	var out []model.FaultWindow
	for _, w := range faults {
		if w.StartedAt.After(call.EndedAt) {
			continue
		}
		if w.EndedAt.Add(grace).Before(call.StartedAt) {
			continue
		}
		out = append(out, w)
	}
	return out
}

func allowedStrict(windows []model.FaultWindow) map[string]bool {
	out := make(map[string]bool)
	for _, w := range windows {
		for code := range strictFaultCodes[w.Kind] {
			out[code] = true
		}
	}
	return out
}

func allowedLenient(windows []model.FaultWindow) map[string]bool {
	out := make(map[string]bool)
	if len(windows) == 0 {
		return out
	}
	for code := range lenientTransportCodes {
		out[code] = true
	}
	return out
}

func faultKinds(windows []model.FaultWindow) []string {
	seen := make(map[string]bool)
	var out []string
	for _, w := range windows {
		if !seen[w.Kind] {
			seen[w.Kind] = true
			out = append(out, w.Kind)
		}
	}
	sort.Strings(out)
	return out
}

func sortedKeys(set map[string]bool) string {
	if len(set) == 0 {
		return "[]"
	}
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return "[" + strings.Join(keys, " ") + "]"
}

func evaluateMetrics(
	in Input,
	addStrict, addLenient func(model.Violation),
) {
	// Metrics has its own invariants (each side's lifecycle counters) and the
	// failed-attempt records in the ledger do not need to have opened a stream:
	// a call rejected before construction, for example resource_exhausted at
	// the concurrency limit, is a legitimate attempt with no metric callback.
	check := func(snapshot model.MetricsSnapshot, add func(model.Violation)) {
		for _, anomaly := range snapshot.Anomalies {
			add(model.Violation{Rule: "metrics-anomaly", Message: anomaly})
		}
		for _, c := range snapshot.Counts {
			base := model.Violation{Procedure: c.Procedure, Fields: map[string]any{"side": c.Side}}
			if c.Live != 0 {
				v := base
				v.Rule = "streams-not-drained"
				v.Message = fmt.Sprintf("side %s procedure %s still has %d live streams", c.Side, c.Procedure, c.Live)
				add(v)
			}
			if c.Started-c.Ended != c.Live {
				v := base
				v.Rule = "metrics-not-conserved"
				v.Message = fmt.Sprintf("side %s procedure %s has started=%d ended=%d live=%d", c.Side, c.Procedure, c.Started, c.Ended, c.Live)
				add(v)
			}
			if c.Ready > c.Started || c.Ready > c.Ended+c.Live {
				v := base
				v.Rule = "metrics-ready-impossible"
				v.Message = fmt.Sprintf("side %s procedure %s has ready=%d started=%d ended=%d live=%d", c.Side, c.Procedure, c.Ready, c.Started, c.Ended, c.Live)
				add(v)
			}
		}
	}
	check(in.Early, addStrict)
	check(in.Late, addLenient)
}

func evaluateMicro(in Input, addBoth func(model.Violation)) {
	// Build the late metrics table keyed by side and procedure.
	type key struct{ side, proc string }
	metrics := make(map[key]model.MetricCount)
	for _, c := range in.Late.Counts {
		metrics[key{c.Side, c.Procedure}] = c
	}
	for _, check := range in.MicroChecks {
		if !check.OK {
			addBoth(model.Violation{
				Rule:    "micro-check",
				Message: fmt.Sprintf("micro discovery check %s for %s (%s) failed: %s", check.Phase, check.Service, check.Subject, check.Error),
				Fields:  map[string]any{"phase": check.Phase, "published_name": check.PublishedName},
			})
			continue
		}
		if check.Phase != "final" || check.MountSide == "" {
			continue
		}
		prefix := "/" + check.Service + "/"
		var requests int64
		var errs int64
		for _, c := range in.Late.Counts {
			if c.Side != check.MountSide || !strings.HasPrefix(c.Procedure, prefix) {
				continue
			}
			requests += c.Ended
			for code, n := range c.ErrorCodes {
				if code == "ok" {
					continue
				}
				switch code {
				case "canceled", "deadline_exceeded", "unavailable", "data_loss":
				default:
					errs += n
				}
			}
		}
		if check.NumRequests != requests || check.NumErrors != errs {
			addBoth(model.Violation{
				Rule:    "micro-metrics-mismatch",
				Message: fmt.Sprintf("micro STATS for %s reports requests=%d errors=%d, metrics side %s has requests=%d errors=%d", check.Service, check.NumRequests, check.NumErrors, check.MountSide, requests, errs),
				Fields:  map[string]any{"published_name": check.PublishedName, "mount_side": check.MountSide},
			})
		}
	}
}

func evaluateResources(in Input, addStrict, addLenient func(model.Violation)) {
	goroutineDelta := in.Final.Goroutines - in.Baseline.Goroutines
	if goroutineDelta > strictGoroutineSlack {
		addStrict(model.Violation{
			Rule:    "goroutine-leak",
			Message: fmt.Sprintf("goroutines after teardown = %d, baseline = %d, delta = %d (strict slack %d)", in.Final.Goroutines, in.Baseline.Goroutines, goroutineDelta, strictGoroutineSlack),
		})
	}
	if goroutineDelta > lenientGoroutineSlack {
		addLenient(model.Violation{
			Rule:    "goroutine-leak",
			Message: fmt.Sprintf("goroutines after teardown = %d, baseline = %d, delta = %d (lenient slack %d)", in.Final.Goroutines, in.Baseline.Goroutines, goroutineDelta, lenientGoroutineSlack),
		})
	}
	if in.Baseline.FDsKnown && in.Final.FDsKnown {
		fdDelta := in.Final.FDs - in.Baseline.FDs
		if fdDelta > strictFDSlack {
			addStrict(model.Violation{
				Rule:    "fd-leak",
				Message: fmt.Sprintf("open file descriptors after teardown = %d, baseline = %d, delta = %d (strict slack %d)", in.Final.FDs, in.Baseline.FDs, fdDelta, strictFDSlack),
			})
		}
		if fdDelta > lenientFDSlack {
			addLenient(model.Violation{
				Rule:    "fd-leak",
				Message: fmt.Sprintf("open file descriptors after teardown = %d, baseline = %d, delta = %d (lenient slack %d)", in.Final.FDs, in.Baseline.FDs, fdDelta, lenientFDSlack),
			})
		}
	}
	if in.Final.HeapAlloc > in.Baseline.HeapAlloc {
		growth := int64(in.Final.HeapAlloc - in.Baseline.HeapAlloc)
		if growth > strictHeapGrowth {
			addStrict(model.Violation{
				Rule:    "heap-growth",
				Message: fmt.Sprintf("heap after teardown = %d bytes, baseline = %d bytes, growth = %d bytes (strict slack %d)", in.Final.HeapAlloc, in.Baseline.HeapAlloc, growth, strictHeapGrowth),
			})
		}
		if growth > lenientHeapGrowth {
			addLenient(model.Violation{
				Rule:    "heap-growth",
				Message: fmt.Sprintf("heap after teardown = %d bytes, baseline = %d bytes, growth = %d bytes (lenient slack %d)", in.Final.HeapAlloc, in.Baseline.HeapAlloc, growth, lenientHeapGrowth),
			})
		}
	}
}
