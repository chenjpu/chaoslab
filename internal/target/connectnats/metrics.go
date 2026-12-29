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
	"fmt"
	"sort"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats"

	"github.com/chenjpu/chaoslab/internal/model"
)

// MetricsRecorder adapts the framework's Metrics callbacks into per-side,
// per-procedure counters and tracks each active stream so duplicate or
// unmatched callbacks, late drains, and terminal codes can be located by side,
// procedure, and stream token.
type MetricsRecorder struct {
	mu                sync.Mutex
	states            map[metricKey]*metricState
	live              map[streamKey]*liveStreamState
	serverEnded       map[string]string
	retainServerEnded bool
	issues            []model.StreamIssue
}

type metricKey struct {
	side      string
	procedure string
}

type streamKey struct {
	side     string
	streamID string
}

type liveStreamState struct {
	side      string
	procedure string
	streamID  string
	server    bool
	startedAt time.Time
	ready     bool
}

type metricState struct {
	started       int64
	ready         int64
	ended         int64
	creditBlocked int64
	active        map[string]struct{}
	errorCodes    map[string]int64
}

// NewMetricsRecorder returns an empty recorder.
func NewMetricsRecorder() *MetricsRecorder {
	return &MetricsRecorder{
		states:            make(map[metricKey]*metricState),
		live:              make(map[streamKey]*liveStreamState),
		serverEnded:       make(map[string]string),
		retainServerEnded: true,
	}
}

// SetRetainServerEnded controls whether every server StreamEnded code is
// retained for post-run cancel checks. Only scenarios with ExpectCancel calls
// need this table; long soak runs disable it so memory stays bounded.
func (m *MetricsRecorder) SetRetainServerEnded(retain bool) {
	m.mu.Lock()
	m.retainServerEnded = retain
	if !retain {
		m.serverEnded = nil
	}
	m.mu.Unlock()
}

// MetricsForSide returns callbacks that tag every observation with side. A
// remount uses a new side including its generation.
func (m *MetricsRecorder) MetricsForSide(side string) connectnats.Metrics {
	return connectnats.Metrics{
		StreamStarted: func(info connectnats.StreamMetrics) {
			m.onStart(side, info)
		},
		StreamReady: func(info connectnats.StreamMetrics, _ time.Duration) {
			m.onReady(side, info)
		},
		StreamEnded: func(info connectnats.StreamMetrics, err *connect.Error) {
			m.onEnd(side, info, err)
		},
		CreditBlocked: func(info connectnats.StreamMetrics) {
			m.onCreditBlocked(side, info)
		},
	}
}

func (m *MetricsRecorder) stateLocked(side, procedure string) *metricState {
	key := metricKey{side: side, procedure: procedure}
	state := m.states[key]
	if state == nil {
		state = &metricState{
			active:     make(map[string]struct{}),
			errorCodes: make(map[string]int64),
		}
		m.states[key] = state
	}
	return state
}

func (m *MetricsRecorder) issueLocked(side, procedure, streamID, kind, message string) {
	m.issues = append(m.issues, model.StreamIssue{
		Side:      side,
		Procedure: procedure,
		StreamID:  streamID,
		Kind:      kind,
		Message:   message,
	})
}

func (m *MetricsRecorder) onStart(side string, info connectnats.StreamMetrics) {
	m.mu.Lock()
	defer m.mu.Unlock()
	state := m.stateLocked(side, info.Procedure)
	state.started++
	if info.StreamID == "" {
		m.issueLocked(side, info.Procedure, "", "empty-stream-id",
			fmt.Sprintf("%s %s: empty stream id in StreamStarted", side, info.Procedure))
		return
	}
	key := streamKey{side: side, streamID: info.StreamID}
	if _, exists := state.active[info.StreamID]; exists {
		m.issueLocked(side, info.Procedure, info.StreamID, "duplicate-start",
			fmt.Sprintf("%s %s: duplicate StreamStarted for stream %s", side, info.Procedure, info.StreamID))
	} else if _, exists := m.live[key]; exists {
		m.issueLocked(side, info.Procedure, info.StreamID, "duplicate-stream-id",
			fmt.Sprintf("%s %s: stream %s is already live on this side", side, info.Procedure, info.StreamID))
	}
	state.active[info.StreamID] = struct{}{}
	startedAt := info.StartedAt
	if startedAt.IsZero() {
		startedAt = time.Now().UTC()
	}
	m.live[key] = &liveStreamState{
		side:      side,
		procedure: info.Procedure,
		streamID:  info.StreamID,
		server:    info.Server,
		startedAt: startedAt,
	}
}

func (m *MetricsRecorder) onReady(side string, info connectnats.StreamMetrics) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stateLocked(side, info.Procedure).ready++
	if live := m.live[streamKey{side: side, streamID: info.StreamID}]; live != nil {
		live.ready = true
	}
}

func (m *MetricsRecorder) onCreditBlocked(side string, info connectnats.StreamMetrics) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stateLocked(side, info.Procedure).creditBlocked++
}

func (m *MetricsRecorder) onEnd(side string, info connectnats.StreamMetrics, err *connect.Error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	state := m.stateLocked(side, info.Procedure)
	state.ended++
	if _, ok := state.active[info.StreamID]; ok {
		delete(state.active, info.StreamID)
		delete(m.live, streamKey{side: side, streamID: info.StreamID})
	} else {
		m.issueLocked(side, info.Procedure, info.StreamID, "end-without-start",
			fmt.Sprintf("%s %s: StreamEnded without active StreamStarted for stream %s", side, info.Procedure, info.StreamID))
	}
	code := "ok"
	if err != nil {
		code = connect.CodeOf(err).String()
	}
	state.errorCodes[code]++
	if m.retainServerEnded && info.Server && info.StreamID != "" {
		m.serverEnded[info.StreamID] = code
	}
}

// ServerEndedCode returns the terminal code reported by the server side for
// streamID, when a server StreamEnded callback was observed.
func (m *MetricsRecorder) ServerEndedCode(streamID string) (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	code, ok := m.serverEnded[streamID]
	return code, ok
}

// Snapshot returns a consistent copy ordered by side and procedure. Active
// streams are listed with their age so drain violations can be attributed to
// a specific side, procedure, and stream token.
func (m *MetricsRecorder) Snapshot(name string, ledgerRows int) model.MetricsSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	capturedAt := time.Now().UTC()
	keys := make([]metricKey, 0, len(m.states))
	for key := range m.states {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].side != keys[j].side {
			return keys[i].side < keys[j].side
		}
		return keys[i].procedure < keys[j].procedure
	})
	counts := make([]model.MetricCount, 0, len(keys))
	for _, key := range keys {
		state := m.states[key]
		codes := make(map[string]int64, len(state.errorCodes))
		for code, n := range state.errorCodes {
			codes[code] = n
		}
		counts = append(counts, model.MetricCount{
			Side:          key.side,
			Procedure:     key.procedure,
			Started:       state.started,
			Ready:         state.ready,
			Ended:         state.ended,
			Live:          int64(len(state.active)),
			CreditBlocked: state.creditBlocked,
			ErrorCodes:    codes,
		})
	}
	liveKeys := make([]streamKey, 0, len(m.live))
	for key := range m.live {
		liveKeys = append(liveKeys, key)
	}
	sort.Slice(liveKeys, func(i, j int) bool {
		if liveKeys[i].side != liveKeys[j].side {
			return liveKeys[i].side < liveKeys[j].side
		}
		return liveKeys[i].streamID < liveKeys[j].streamID
	})
	liveStreams := make([]model.LiveStream, 0, len(liveKeys))
	for _, key := range liveKeys {
		live := m.live[key]
		age := capturedAt.Sub(live.startedAt)
		if age < 0 {
			age = 0
		}
		liveStreams = append(liveStreams, model.LiveStream{
			Side:      live.side,
			Procedure: live.procedure,
			StreamID:  live.streamID,
			Server:    live.server,
			Ready:     live.ready,
			StartedAt: live.startedAt,
			AgeMS:     float64(age.Microseconds()) / 1000,
		})
	}
	issues := append([]model.StreamIssue(nil), m.issues...)
	return model.MetricsSnapshot{
		Name:         name,
		CapturedAt:   capturedAt,
		Counts:       counts,
		StreamIssues: issues,
		LiveStreams:  liveStreams,
		LedgerRows:   ledgerRows,
	}
}

// Live reports the number of active streams on all sides.
func (m *MetricsRecorder) Live() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	var live int64
	for _, state := range m.states {
		live += int64(len(state.active))
	}
	return live
}

// LiveSpec reports active streams matching a side and procedure.
func (m *MetricsRecorder) LiveSpec(side, procedure string) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if state := m.states[metricKey{side: side, procedure: procedure}]; state != nil {
		return int64(len(state.active))
	}
	return 0
}
