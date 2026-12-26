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
	"fmt"
	"strconv"
	"strings"
	"time"
)

// ParseFrameFaultSpecs splits a semicolon-separated CLI/config list of frame
// fault rules and validates each rule. Empty input returns nil.
func ParseFrameFaultSpecs(input string) ([]string, error) {
	if strings.TrimSpace(input) == "" {
		return nil, nil
	}
	parts := strings.Split(input, ";")
	out := make([]string, 0, len(parts))
	for i, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("frame fault rule %d is empty", i+1)
		}
		if _, err := ParseFrameFault(part); err != nil {
			return nil, fmt.Errorf("frame fault rule %d: %w", i+1, err)
		}
		out = append(out, part)
	}
	return out, nil
}

// ParseFrameFault parses one comma-separated key=value rule, for example:
//
//	action=delay,direction=s2c,frames=ready,procedures=/svc01/Count,delay=75ms,arm_at=open
//
// Supported keys: direction (c2s|s2c|both, default both), action
// (delay|drop|duplicate|reorder|partial|mutate), frames, procedures, methods,
// streams (each a |-separated list), delay (Go duration), chunk (int), count
// (int), arm_at/arm (open|ready|first-msg|close-send|end|cancel), and for
// mutate: set_header/append_header (Name:Value pairs separated by |),
// remove_header (a |-separated list), and payload (replacement literal).
func ParseFrameFault(spec string) (FrameFault, error) {
	rule := FrameFault{Direction: DirectionBoth}
	seen := make(map[string]bool)
	for _, field := range strings.Split(spec, ",") {
		field = strings.TrimSpace(field)
		if field == "" {
			return FrameFault{}, fmt.Errorf("empty field in %q", spec)
		}
		key, value, ok := strings.Cut(field, "=")
		if !ok {
			return FrameFault{}, fmt.Errorf("field %q is not key=value", field)
		}
		key = strings.ToLower(strings.TrimSpace(key))
		value = strings.TrimSpace(value)
		if seen[key] {
			return FrameFault{}, fmt.Errorf("duplicate key %q", key)
		}
		seen[key] = true
		switch key {
		case "direction":
			direction, err := parseDirection(value)
			if err != nil {
				return FrameFault{}, err
			}
			rule.Direction = direction
		case "action":
			action, err := parseFrameAction(value)
			if err != nil {
				return FrameFault{}, err
			}
			rule.Action = action
		case "frames", "frame":
			rule.Frames = splitList(value)
		case "procedures", "procedure":
			rule.Procedures = splitList(value)
		case "methods", "method":
			rule.Methods = splitList(value)
		case "streams", "stream":
			rule.Streams = splitList(value)
		case "delay":
			delay, err := time.ParseDuration(value)
			if err != nil || delay < 0 {
				return FrameFault{}, fmt.Errorf("invalid delay %q", value)
			}
			rule.Delay = delay
		case "chunk", "chunk_size":
			n, err := strconv.Atoi(value)
			if err != nil || n < 0 {
				return FrameFault{}, fmt.Errorf("invalid chunk size %q", value)
			}
			rule.ChunkSize = n
		case "count":
			n, err := strconv.ParseInt(value, 10, 64)
			if err != nil || n < 0 {
				return FrameFault{}, fmt.Errorf("invalid count %q", value)
			}
			rule.Count = n
		case "arm_at", "arm":
			milestone, err := parseMilestone(value)
			if err != nil {
				return FrameFault{}, err
			}
			rule.ArmAt = milestone
		case "set_header", "set_headers":
			headers, err := parseHeaderValues(value)
			if err != nil {
				return FrameFault{}, err
			}
			rule.SetHeaders = headers
		case "append_header", "append_headers":
			headers, err := parseHeaderValues(value)
			if err != nil {
				return FrameFault{}, err
			}
			rule.AppendHeaders = make(map[string]string, len(headers))
			for headerName, values := range headers {
				if len(values) != 1 {
					return FrameFault{}, fmt.Errorf("append_header %q needs exactly one value", headerName)
				}
				rule.AppendHeaders[headerName] = values[0]
			}
		case "remove_header", "remove_headers":
			rule.RemoveHeaders = splitList(value)
		case "payload":
			rule.ReplacePayload = true
			rule.Payload = []byte(value)
		default:
			return FrameFault{}, fmt.Errorf("unknown key %q", key)
		}
	}
	if !seen["action"] {
		return FrameFault{}, fmt.Errorf("missing action")
	}
	if rule.Action == FrameMutate && len(rule.SetHeaders) == 0 && len(rule.AppendHeaders) == 0 &&
		len(rule.RemoveHeaders) == 0 && !rule.ReplacePayload {
		return FrameFault{}, fmt.Errorf("action=mutate needs set_header, append_header, remove_header, or payload")
	}
	return rule, nil
}

func parseHeaderValues(value string) (map[string][]string, error) {
	headers := make(map[string][]string)
	for _, pair := range splitList(value) {
		name, headerValue, ok := strings.Cut(pair, ":")
		name = strings.TrimSpace(name)
		if !ok || name == "" {
			return nil, fmt.Errorf("invalid header pair %q (want Name:Value)", pair)
		}
		headers[name] = append(headers[name], strings.TrimSpace(headerValue))
	}
	if len(headers) == 0 {
		return nil, fmt.Errorf("header list is empty")
	}
	return headers, nil
}

// MatchesEvent reports whether event is the milestone that arms this rule and
// matches its procedure/method/stream filters.
func (f FrameFault) MatchesEvent(event MilestoneEvent) bool {
	if f.ArmAt == "" || f.ArmAt != event.Name {
		return false
	}
	return filterMatches(f.Procedures, event.Procedure) &&
		filterMatches(f.Methods, event.Method) &&
		filterMatches(f.Streams, event.Stream)
}

func splitList(value string) []string {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	parts := strings.Split(value, "|")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

func parseDirection(value string) (Direction, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "c2s", "client-to-server", "client_to_server":
		return ClientToServer, nil
	case "s2c", "server-to-client", "server_to_client":
		return ServerToClient, nil
	case "both", "any":
		return DirectionBoth, nil
	default:
		return 0, fmt.Errorf("unknown direction %q", value)
	}
}

func parseFrameAction(value string) (FrameAction, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "delay":
		return FrameDelay, nil
	case "drop":
		return FrameDrop, nil
	case "duplicate":
		return FrameDuplicate, nil
	case "reorder":
		return FrameReorder, nil
	case "partial", "partial-chunk", "partial_chunk":
		return FramePartial, nil
	case "mutate":
		return FrameMutate, nil
	default:
		return 0, fmt.Errorf("unknown action %q", value)
	}
}

func parseMilestone(value string) (Milestone, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "open":
		return MilestoneOpen, nil
	case "ready":
		return MilestoneReady, nil
	case "first-msg", "first_msg", "firstmsg", "msg":
		return MilestoneFirstMsg, nil
	case "close-send", "close_send", "closesend":
		return MilestoneCloseSend, nil
	case "end":
		return MilestoneEnd, nil
	case "cancel":
		return MilestoneCancel, nil
	default:
		return "", fmt.Errorf("unknown milestone %q", value)
	}
}
