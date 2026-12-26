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

package fault

import (
	"strings"
	"sync"
	"time"
)

// Milestone names a lifecycle observation at the proxy. Milestones are tracked
// per stream token and also delivered to an optional handler.
type Milestone string

const (
	MilestoneOpen      Milestone = "open"
	MilestoneReady     Milestone = "ready"
	MilestoneFirstMsg  Milestone = "first-msg"
	MilestoneCloseSend Milestone = "close-send"
	MilestoneEnd       Milestone = "end"
	MilestoneCancel    Milestone = "cancel"
)

// MilestoneEvent describes one lifecycle milestone observed on a proxied
// connection. Procedure/Method/Stream may be empty for unary calls or before
// the stream mapping is known.
type MilestoneEvent struct {
	Name      Milestone `json:"name"`
	Direction Direction `json:"-"`
	Procedure string    `json:"procedure,omitempty"`
	Method    string    `json:"method,omitempty"`
	Stream    string    `json:"stream,omitempty"`
	Frame     string    `json:"frame,omitempty"`
	Subject   string    `json:"subject,omitempty"`
	At        time.Time `json:"at"`
}

// connState tracks stream correlation and lifecycle milestones for one proxied
// TCP connection. Both pipe directions share it.
type connState struct {
	mu         sync.Mutex
	procedures map[string]string             // stream token -> procedure
	reqStreams map[string]string             // reqInbox subject -> stream token
	seen       map[string]map[Milestone]bool // stream token -> observed milestones
}

func newConnState() *connState {
	return &connState{
		procedures: make(map[string]string),
		reqStreams: make(map[string]string),
		seen:       make(map[string]map[Milestone]bool),
	}
}

func streamFromRespInbox(subject string) string {
	const suffix = ".resp"
	if !strings.HasSuffix(subject, suffix) {
		return ""
	}
	rest := strings.TrimSuffix(subject, suffix)
	if i := strings.LastIndexByte(rest, '.'); i >= 0 && i+1 < len(rest) {
		return rest[i+1:]
	}
	return ""
}

func methodFromProcedure(procedure string) string {
	if i := strings.LastIndexByte(procedure, '/'); i >= 0 {
		return procedure[i+1:]
	}
	return procedure
}

// enrich fills the unit's stream/procedure/method metadata, records a
// milestone when the unit reaches one, and returns its event. Milestones are
// recorded before rule matching so a rule armed at a milestone can act on the
// milestone frame itself when its target matches.
func (s *connState) enrich(unit *wireUnit, direction Direction) (MilestoneEvent, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	stream := unit.streamHeader
	if stream == "" {
		stream = streamFromRespInbox(unit.reply)
	}
	if stream == "" {
		stream = streamFromRespInbox(unit.subject)
	}
	if stream == "" && strings.HasSuffix(unit.subject, ".req") {
		stream = s.reqStreams[unit.subject]
	}
	if stream != "" {
		if unit.procedure != "" {
			s.procedures[stream] = unit.procedure
		}
		if strings.HasSuffix(unit.requestSubject, ".req") {
			s.reqStreams[unit.requestSubject] = stream
		}
	}
	procedure := unit.procedure
	if procedure == "" && stream != "" {
		procedure = s.procedures[stream]
	}
	unit.stream = stream
	unit.procedure = procedure
	unit.method = methodFromProcedure(procedure)

	if !unit.hasFrame || stream == "" {
		return MilestoneEvent{}, false
	}
	var milestone Milestone
	switch unit.frame {
	case "open":
		if direction == ClientToServer {
			milestone = MilestoneOpen
		}
	case "ready":
		if direction == ServerToClient {
			milestone = MilestoneReady
		}
	case "msg":
		if !s.seen[stream][MilestoneFirstMsg] {
			milestone = MilestoneFirstMsg
		}
	case "close-send":
		if direction == ClientToServer {
			milestone = MilestoneCloseSend
		}
	case "end":
		if direction == ServerToClient {
			milestone = MilestoneEnd
		}
	case "cancel":
		if direction == ClientToServer {
			milestone = MilestoneCancel
		}
	}
	if milestone == "" {
		return MilestoneEvent{}, false
	}
	if s.seen[stream] == nil {
		s.seen[stream] = make(map[Milestone]bool)
	}
	if s.seen[stream][milestone] {
		return MilestoneEvent{}, false
	}
	s.seen[stream][milestone] = true
	return MilestoneEvent{
		Name:      milestone,
		Direction: direction,
		Procedure: procedure,
		Method:    unit.method,
		Stream:    stream,
		Frame:     unit.frame,
		Subject:   unit.subject,
		At:        time.Now().UTC(),
	}, true
}

func (s *connState) hasMilestone(stream string, milestone Milestone) bool {
	if stream == "" || milestone == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seen[stream][milestone]
}
