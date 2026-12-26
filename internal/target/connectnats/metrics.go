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
// per-procedure counters and tracks the active stream set so duplicate or
// unmatched callbacks are visible in the snapshot.
type MetricsRecorder struct {
	mu        sync.Mutex
	states    map[metricKey]*metricState
	anomalies []string
}

type metricKey struct {
	side      string
	procedure string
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
	return &MetricsRecorder{states: make(map[metricKey]*metricState)}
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

func (m *MetricsRecorder) onStart(side string, info connectnats.StreamMetrics) {
	m.mu.Lock()
	defer m.mu.Unlock()
	state := m.stateLocked(side, info.Procedure)
	state.started++
	if info.StreamID == "" {
		m.anomalies = append(m.anomalies, fmt.Sprintf("%s %s: empty stream id in StreamStarted", side, info.Procedure))
		return
	}
	if _, exists := state.active[info.StreamID]; exists {
		m.anomalies = append(m.anomalies, fmt.Sprintf("%s %s: duplicate StreamStarted for %s", side, info.Procedure, info.StreamID))
	}
	state.active[info.StreamID] = struct{}{}
}

func (m *MetricsRecorder) onReady(side string, info connectnats.StreamMetrics) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stateLocked(side, info.Procedure).ready++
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
	} else {
		m.anomalies = append(m.anomalies, fmt.Sprintf("%s %s: StreamEnded without active StreamStarted for %s", side, info.Procedure, info.StreamID))
	}
	code := "ok"
	if err != nil {
		code = connect.CodeOf(err).String()
	}
	state.errorCodes[code]++
}

// Snapshot returns a consistent copy ordered by side and procedure.
func (m *MetricsRecorder) Snapshot(name string, ledgerRows int) model.MetricsSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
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
	anomalies := append([]string(nil), m.anomalies...)
	return model.MetricsSnapshot{
		Name:       name,
		CapturedAt: time.Now().UTC(),
		Counts:     counts,
		Anomalies:  anomalies,
		LedgerRows: ledgerRows,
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
