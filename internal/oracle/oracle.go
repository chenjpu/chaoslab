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
	"route-partition":  {"unavailable": true, "deadline_exceeded": true, "data_loss": true},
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
	Calls                 []model.CallRecord
	Faults                []model.FaultWindow
	MicroChecks           []model.MicroCheck
	Early                 model.MetricsSnapshot
	Late                  model.MetricsSnapshot
	DrainWindow           time.Duration
	ConnectionDrainWindow time.Duration
	Handlers              model.HandlerLifecycle
	Cancels               []model.CancelCheck
	Baseline              model.ResourceSnapshot
	Final                 model.ResourceSnapshot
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
	report, _ := evaluateObserved(in, func(yield func(model.CallRecord) error) error {
		for _, call := range in.Calls {
			if err := yield(call); err != nil {
				return err
			}
		}
		return nil
	})
	return report
}

// EvaluateObservedStream is EvaluateObserved over a call stream instead of an
// in-memory Call slice. It keeps only the call records needed to attribute
// live streams, active handlers, and cancel checks, so long runs can evaluate
// the on-disk ledger without loading every row into memory.
func EvaluateObservedStream(
	in Input,
	stream func(yield func(model.CallRecord) error) error,
) (model.OracleReport, error) {
	return evaluateObserved(in, stream)
}

func evaluateObserved(
	in Input,
	stream func(yield func(model.CallRecord) error) error,
) (model.OracleReport, error) {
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
	classifier := newBoundaryClassifier(in, func(rec model.BoundaryRecord) {
		report.KnownBoundaries = append(report.KnownBoundaries, rec)
	})
	neededCallIDs := make(map[string]bool)
	neededStreamIDs := make(map[string]bool)
	for _, active := range in.Handlers.Active {
		if active.CallID != "" {
			neededCallIDs[active.CallID] = true
		}
		if active.StreamID != "" {
			neededStreamIDs[active.StreamID] = true
		}
	}
	for _, snapshot := range []model.MetricsSnapshot{in.Early, in.Late} {
		for _, live := range snapshot.LiveStreams {
			if live.StreamID != "" {
				neededStreamIDs[live.StreamID] = true
			}
		}
	}
	var cancelCalls []model.CallRecord
	if err := stream(func(call model.CallRecord) error {
		evaluateCall(call, in.Faults, classifier, addStrict, addLenient, addBoth)
		if call.ExpectCancel {
			cancelCalls = append(cancelCalls, call)
		}
		if neededCallIDs[call.ID] {
			classifier.callByID[call.ID] = call
		}
		if neededStreamIDs[call.StreamID] {
			classifier.callByStream[call.StreamID] = call
		}
		return nil
	}); err != nil {
		return report, err
	}
	evaluateCancelCalls(in.Cancels, cancelCalls, addBoth)
	evaluateHandlers(in, classifier, addBoth)
	evaluateMetrics(in, classifier, addStrict, addLenient)
	evaluateMicro(in, addBoth)
	return report, nil
}

// boundaryClassifier separates known connection-loss residue from real stream
// and handler leaks. A record is classified only when a server-side stream or
// handler belongs to a call that ended with a connection-loss error code while
// a connection-loss fault window overlapped the call, or when connection loss
// produced a specific frame-loss verdict (later frame before ready, or a clean
// end without the client-stream response msg); explicit stops, other protocol
// failures, and calls without an overlapping connection-loss fault stay real
// violations.
type boundaryClassifier struct {
	callByStream map[string]model.CallRecord
	callByID     map[string]model.CallRecord
	faults       []model.FaultWindow
	seen         map[string]bool
	add          func(model.BoundaryRecord)
}

func newBoundaryClassifier(in Input, add func(model.BoundaryRecord)) *boundaryClassifier {
	return &boundaryClassifier{
		callByStream: make(map[string]model.CallRecord),
		callByID:     make(map[string]model.CallRecord),
		faults:       in.Faults,
		seen:         make(map[string]bool),
		add:          add,
	}
}

func (c *boundaryClassifier) clientConnectionLoss(call model.CallRecord) ([]string, bool) {
	if call.Outcome != model.OutcomeError {
		return nil, false
	}
	switch call.ErrorCode {
	case "unavailable", "deadline_exceeded", "data_loss":
	default:
		return nil, false
	}
	return c.connectionLossFaults(call)
}

func (c *boundaryClassifier) connectionLossFaults(call model.CallRecord) ([]string, bool) {
	windows := overlappingFaults(call, c.faults, lenientPostFaultGrace)
	seen := make(map[string]bool)
	var kinds []string
	for _, window := range windows {
		if !model.ConnectionLossFaultKind(window.Kind) || seen[window.Kind] {
			continue
		}
		seen[window.Kind] = true
		kinds = append(kinds, window.Kind)
	}
	if len(kinds) == 0 {
		return nil, false
	}
	sort.Strings(kinds)
	return kinds, true
}

// classifyFrameLoss recognizes two client-visible frame outcomes of core NATS
// at-most-once delivery across a connection loss:
//   - "frame msg/headers before ready": ready was lost while nats.go buffered
//     a later frame and flushed it after reconnect (protocol.md §12.1).
//   - "unary stream has zero messages": a client-streaming call's single
//     response msg was lost while its clean end frame arrived (protocol.md
//     §10.3).
//
// Both are connection-loss boundaries, not server ordering or handler defects,
// and are classified only when a connection-loss fault window overlapped the
// call.
func (c *boundaryClassifier) classifyFrameLoss(call model.CallRecord) bool {
	if c == nil || call.Outcome != model.OutcomeError {
		return false
	}
	kind := ""
	reason := ""
	switch {
	case call.ErrorCode == "internal" &&
		(call.ErrorMessage == "frame msg before ready" || call.ErrorMessage == "frame headers before ready"):
		kind = "connection-loss-handshake-frame"
		reason = "connection loss lost the ready frame while nats.go buffered a later response frame and flushed it after reconnect"
	case call.ErrorCode == "unimplemented" &&
		call.ErrorMessage == "unary stream has zero messages" &&
		call.Shape == model.ShapeClient:
		kind = "connection-loss-response-frame"
		reason = "connection loss lost the single client-stream response msg while the clean end frame arrived; protocol.md §10.3 defines zero response messages as Unimplemented"
	default:
		return false
	}
	faults, ok := c.connectionLossFaults(call)
	if !ok {
		return false
	}
	key := kind + "|" + call.ID
	if !c.seen[key] {
		c.seen[key] = true
		c.add(model.BoundaryRecord{
			Kind:       kind,
			Side:       "client",
			Procedure:  call.Procedure,
			StreamID:   call.StreamID,
			CallID:     call.ID,
			ClientCode: call.ErrorCode,
			Faults:     faults,
			Reason:     reason,
		})
	}
	return true
}

func (c *boundaryClassifier) classifyStream(live model.LiveStream) bool {
	if c == nil || !live.Server || live.StreamID == "" {
		return false
	}
	call, ok := c.callByStream[live.StreamID]
	if !ok {
		return false
	}
	faults, ok := c.clientConnectionLoss(call)
	if !ok {
		return false
	}
	key := "stream|" + live.Side + "|" + live.StreamID
	if !c.seen[key] {
		c.seen[key] = true
		c.add(model.BoundaryRecord{
			Kind:       "connection-loss-stream",
			Side:       live.Side,
			Procedure:  live.Procedure,
			StreamID:   live.StreamID,
			CallID:     call.ID,
			ClientCode: call.ErrorCode,
			Faults:     faults,
			AgeMS:      live.AgeMS,
			Reason:     "client call ended with a connection-loss code during a connection-loss fault; server stream awaits keepalive expiry or Shutdown",
		})
	}
	return true
}

func (c *boundaryClassifier) classifyHandler(active model.HandlerObservation) bool {
	if c == nil {
		return false
	}
	call, ok := c.callByID[active.CallID]
	if !ok && active.StreamID != "" {
		call, ok = c.callByStream[active.StreamID]
	}
	if !ok {
		return false
	}
	faults, ok := c.clientConnectionLoss(call)
	if !ok {
		return false
	}
	key := "handler|" + active.CallID + "|" + active.StreamID
	if !c.seen[key] {
		c.seen[key] = true
		c.add(model.BoundaryRecord{
			Kind:       "connection-loss-handler",
			Side:       "server",
			Procedure:  active.Procedure,
			StreamID:   active.StreamID,
			CallID:     active.CallID,
			ClientCode: call.ErrorCode,
			Faults:     faults,
			AgeMS:      active.AgeMS,
			Reason:     "server handler belongs to a call whose client ended with a connection-loss code during a connection-loss fault; handler awaits keepalive expiry or Shutdown",
		})
	}
	return true
}

// classifyClientStreamTailLoss recognizes a successful client-streaming call
// whose response digest differs under a connection-loss fault. Core NATS is
// at-most-once and close-send carries no sequence number, so trailing request
// frames can be lost while open (with an embedded first message) and close-send
// arrive; the server then answers the received prefix without any observable
// sequence gap. This is a transport boundary, not a framing/ordering defect.
func (c *boundaryClassifier) classifyClientStreamTailLoss(call model.CallRecord) bool {
	if c == nil || call.Outcome != model.OutcomeOK || call.Shape != model.ShapeClient {
		return false
	}
	if call.ReceivedMessage != call.ExpectedMessage {
		return false
	}
	faults, ok := c.connectionLossFaults(call)
	if !ok {
		return false
	}
	key := "client-tail|" + call.ID
	if !c.seen[key] {
		c.seen[key] = true
		c.add(model.BoundaryRecord{
			Kind:       "connection-loss-client-stream-tail",
			Side:       "client",
			Procedure:  call.Procedure,
			StreamID:   call.StreamID,
			CallID:     call.ID,
			ClientCode: "ok",
			Faults:     faults,
			Reason:     "connection loss dropped trailing client-stream request frames while close-send arrived; server answered the received prefix (at-most-once tail truncation)",
		})
	}
	return true
}

func evaluateCancelCalls(cancels []model.CancelCheck, calls []model.CallRecord, addBoth func(model.Violation)) {
	byCall := make(map[string]model.CancelCheck, len(cancels))
	for _, check := range cancels {
		byCall[check.CallID] = check
	}
	for _, call := range calls {
		base := model.Violation{
			CallID:    call.ID,
			Procedure: call.Procedure,
			Fields: map[string]any{
				"stream_id":       call.StreamID,
				"expected_cancel": true,
			},
		}
		check, ok := byCall[call.ID]
		if !ok || call.StreamID == "" || !check.Published {
			v := base
			v.Rule = "cancel-not-published"
			v.Message = fmt.Sprintf("call %s expected a cancel frame on the proxy, but no cancel milestone was observed for stream %q",
				call.ID, call.StreamID)
			addBoth(v)
		}
		acceptedEnd := check.ServerEndCode == "canceled" ||
			(call.ExpectedCode == "deadline_exceeded" && check.ServerEndCode == "deadline_exceeded")
		if !ok || call.StreamID == "" || !check.ServerStreamOK || !acceptedEnd {
			v := base
			v.Rule = "cancel-not-consumed"
			want := "canceled"
			if call.ExpectedCode == "deadline_exceeded" {
				want = "canceled or deadline_exceeded"
			}
			v.Message = fmt.Sprintf("call %s expected the server stream for %q to end %s, got code %q (end observed=%t)",
				call.ID, call.StreamID, want, check.ServerEndCode, check.ServerStreamOK)
			addBoth(v)
		}
	}
}

func evaluateHandlers(in Input, classifier *boundaryClassifier, addBoth func(model.Violation)) {
	window := drainWindowFor(in)
	for _, active := range in.Handlers.Active {
		if classifier.classifyHandler(active) {
			continue
		}
		v := model.Violation{
			Rule:      "handler-not-exited",
			CallID:    active.CallID,
			Procedure: active.Procedure,
			Message: fmt.Sprintf("server handler for %s (call %q, stream %q) was still active after %.1fms (drain window %s)",
				active.Procedure, active.CallID, active.StreamID, active.AgeMS, window),
			Fields: map[string]any{
				"side":      "server",
				"stream_id": active.StreamID,
				"call_id":   active.CallID,
				"age_ms":    active.AgeMS,
				"window_ms": float64(window.Microseconds()) / 1000,
			},
		}
		addBoth(v)
	}
}

func drainWindowFor(in Input) time.Duration {
	window := in.DrainWindow
	for _, w := range in.Faults {
		if model.ConnectionLossFaultKind(w.Kind) {
			if in.ConnectionDrainWindow > 0 {
				return in.ConnectionDrainWindow
			}
			break
		}
	}
	return window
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
	classifier *boundaryClassifier,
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
			if !classifier.classifyClientStreamTailLoss(call) {
				v := base
				v.Rule = "success-content-digest"
				v.Message = "successful call payload, count, or order did not match the expected digest"
				v.Fields = map[string]any{"expected": call.DigestExpected, "got": call.DigestReceived}
				addBoth(v)
			}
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
			if call.ExpectedErrorEmpty && call.ErrorMessage != "" {
				v := base
				v.Rule = "error-message-not-empty"
				v.Message = fmt.Sprintf("error %q message %q should be empty after control-frame downgrade", call.ErrorCode, call.ErrorMessage)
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

	if classifier.classifyFrameLoss(call) {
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
	classifier *boundaryClassifier,
	addStrict, addLenient func(model.Violation),
) {
	// Metrics has its own invariants (each side's lifecycle counters) and the
	// failed-attempt records in the ledger do not need to have opened a stream:
	// a call rejected before construction, for example resource_exhausted at
	// the concurrency limit, is a legitimate attempt with no metric callback.
	window := drainWindowFor(in)
	check := func(snapshot model.MetricsSnapshot, add func(model.Violation)) {
		for _, anomaly := range snapshot.Anomalies {
			add(model.Violation{Rule: "metrics-anomaly", Message: anomaly})
		}
		for _, issue := range snapshot.StreamIssues {
			add(model.Violation{
				Rule:      "stream-pairing",
				Procedure: issue.Procedure,
				Message:   fmt.Sprintf("side %s procedure %s stream %s: %s", issue.Side, issue.Procedure, issue.StreamID, issue.Message),
				Fields: map[string]any{
					"side":      issue.Side,
					"procedure": issue.Procedure,
					"stream_id": issue.StreamID,
					"kind":      issue.Kind,
				},
			})
		}
		type liveKey struct{ side, procedure string }
		liveByKey := make(map[liveKey][]model.LiveStream)
		for _, live := range snapshot.LiveStreams {
			key := liveKey{side: live.Side, procedure: live.Procedure}
			liveByKey[key] = append(liveByKey[key], live)
		}
		for _, c := range snapshot.Counts {
			base := model.Violation{Procedure: c.Procedure, Fields: map[string]any{"side": c.Side}}
			if c.Live != 0 {
				details := liveByKey[liveKey{side: c.Side, procedure: c.Procedure}]
				if len(details) == 0 {
					v := base
					v.Rule = "streams-not-drained"
					v.Message = fmt.Sprintf("side %s procedure %s still has %d live streams", c.Side, c.Procedure, c.Live)
					add(v)
				} else {
					for _, live := range details {
						age := time.Duration(live.AgeMS * float64(time.Millisecond))
						if window > 0 && age < window {
							continue
						}
						if classifier.classifyStream(live) {
							continue
						}
						v := base
						v.Rule = "streams-not-drained"
						v.Message = fmt.Sprintf(
							"side %s procedure %s stream %s still live after %.1fms (drain window %s, ready=%t, server=%t)",
							live.Side, live.Procedure, live.StreamID, live.AgeMS, window, live.Ready, live.Server,
						)
						v.Fields = map[string]any{
							"side":      live.Side,
							"procedure": live.Procedure,
							"stream_id": live.StreamID,
							"age_ms":    live.AgeMS,
							"window_ms": float64(window.Microseconds()) / 1000,
							"ready":     live.Ready,
							"server":    live.Server,
						}
						add(v)
					}
				}
			}
			if c.Started-c.Ended != c.Live {
				v := base
				v.Rule = "metrics-not-conserved"
				v.Message = fmt.Sprintf("side %s procedure %s has started=%d ended=%d live=%d", c.Side, c.Procedure, c.Started, c.Ended, c.Live)
				v.Fields = map[string]any{
					"side": c.Side, "procedure": c.Procedure,
					"started": c.Started, "ended": c.Ended, "live": c.Live,
				}
				add(v)
			}
			if c.Ready > c.Started || c.Ready > c.Ended+c.Live {
				v := base
				v.Rule = "metrics-ready-impossible"
				v.Message = fmt.Sprintf("side %s procedure %s has ready=%d started=%d ended=%d live=%d", c.Side, c.Procedure, c.Ready, c.Started, c.Ended, c.Live)
				v.Fields = map[string]any{
					"side": c.Side, "procedure": c.Procedure,
					"started": c.Started, "ended": c.Ended, "live": c.Live, "ready": c.Ready,
				}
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
