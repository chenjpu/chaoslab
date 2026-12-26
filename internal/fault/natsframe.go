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
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// FrameAction is the fault applied to one matched Connect protocol frame.
type FrameAction uint8

const (
	// FrameDelay waits Delay before forwarding the matched NATS message.
	FrameDelay FrameAction = iota
	// FrameDrop discards the matched NATS message.
	FrameDrop
	// FrameDuplicate forwards the matched NATS message twice.
	FrameDuplicate
	// FrameReorder holds the matched NATS message until the next protocol unit
	// in the same direction arrives, then forwards that unit first.
	FrameReorder
	// FramePartial splits the matched NATS message into chunks separated by
	// Delay, using ChunkSize when positive or half the message otherwise.
	FramePartial
	// FrameMutate rewrites headers and/or the payload of the matched message.
	FrameMutate
)

// FrameFault describes one frame-level fault rule. Frames holds Connect-Frame
// values such as "ready", "headers", "msg", "credit", "end", or "cancel"; an
// empty list matches any message carrying Connect-Frame. Procedures, Methods,
// and Streams further narrow the match; empty lists match anything. ArmAt makes
// the rule eligible only after that lifecycle milestone was observed for the
// matched stream. Count limits how many matched messages are affected; zero
// means unlimited.
type FrameFault struct {
	Action     FrameAction
	Direction  Direction
	Frames     []string
	Procedures []string
	Methods    []string
	Streams    []string
	ArmAt      Milestone
	Delay      time.Duration
	ChunkSize  int
	Count      int64
	// PerStreamCount applies Count independently to each Connect-Stream token
	// instead of once for the whole run.
	PerStreamCount bool
	SetHeaders     map[string][]string
	AppendHeaders  map[string]string
	RemoveHeaders  []string
	ReplacePayload bool
	Payload        []byte
}

func copyHeaderValues(in map[string][]string) map[string][]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string][]string, len(in))
	for key, values := range in {
		out[key] = append([]string(nil), values...)
	}
	return out
}

func copyHeaderSingles(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

type frameRule struct {
	fault           FrameFault
	remaining       int64 // -1 unlimited; >0 remaining matches; 0 exhausted
	streamRemaining map[string]int64
}

// wireUnit is the metadata parseWireUnit exposes for one NATS protocol unit.
// The raw bytes stay in the caller's buffer. stream/procedure/method are
// filled by connState.enrich from headers, NATS subjects, and prior frames.
type wireUnit struct {
	frame          string
	hasFrame       bool
	subject        string
	reply          string
	procedure      string
	streamHeader   string
	requestSubject string
	stream         string
	method         string
}

type wireParseStatus uint8

const (
	wireIncomplete wireParseStatus = iota
	wireComplete
	wirePassthrough
)

const maxNATSControlLine = 64 << 10
const maxNATSPayloadSize = 64 << 20

// natsCommandPrefixes are the protocol commands this proxy understands. They
// are also used to decide whether a buffer without CRLF is a split NATS
// command or non-NATS traffic that must pass through untouched (the proxy is
// also used with plain echo servers in tests).
var natsCommandPrefixes = [][]byte{
	[]byte("CONNECT "), []byte("INFO "), []byte("SUB "), []byte("UNSUB "),
	[]byte("PUB "), []byte("HPUB "), []byte("MSG "), []byte("HMSG "),
	[]byte("PING\r\n"), []byte("PONG\r\n"), []byte("+OK\r\n"), []byte("-ERR "),
}

func couldBeNATSCommand(data []byte) bool {
	for _, prefix := range natsCommandPrefixes {
		if bytes.HasPrefix(prefix, data) || bytes.HasPrefix(data, prefix) {
			return true
		}
	}
	return false
}

// parseWireUnit parses one NATS protocol unit from data. It recognizes HPUB and
// HMSG headers, extracting Connect-Frame without interpreting or rewriting the
// payload. Unknown/non-NATS input is returned as wirePassthrough so generic TCP
// traffic behaves as before.
func parseWireUnit(data []byte) (wireUnit, int, wireParseStatus) {
	if len(data) == 0 {
		return wireUnit{}, 0, wireIncomplete
	}
	lineEnd := bytes.Index(data, []byte("\r\n"))
	if lineEnd < 0 {
		if len(data) > maxNATSControlLine || !couldBeNATSCommand(data) {
			return wireUnit{}, len(data), wirePassthrough
		}
		return wireUnit{}, 0, wireIncomplete
	}
	line := data[:lineEnd]
	fields := bytes.Fields(line)
	if len(fields) == 0 {
		return wireUnit{}, len(data), wirePassthrough
	}
	command := string(fields[0])
	switch command {
	case "CONNECT", "INFO", "SUB", "UNSUB", "PING", "PONG", "+OK", "-ERR":
		return wireUnit{}, lineEnd + 2, wireComplete
	case "PUB", "MSG", "HPUB", "HMSG":
	default:
		return wireUnit{}, len(data), wirePassthrough
	}

	headerLen, totalLen, ok := payloadLayout(command, fields)
	if !ok || headerLen < 0 || totalLen < headerLen || totalLen > maxNATSPayloadSize {
		return wireUnit{}, len(data), wirePassthrough
	}
	payloadStart := lineEnd + 2
	end := payloadStart + totalLen + 2
	if len(data) < end {
		return wireUnit{}, 0, wireIncomplete
	}
	if data[end-2] != '\r' || data[end-1] != '\n' {
		return wireUnit{}, len(data), wirePassthrough
	}
	var unit wireUnit
	unit.subject = string(fields[1])
	switch command {
	case "PUB":
		if len(fields) == 4 {
			unit.reply = string(fields[2])
		}
	case "HPUB":
		if len(fields) == 5 {
			unit.reply = string(fields[2])
		}
	case "MSG":
		if len(fields) == 5 {
			unit.reply = string(fields[3])
		}
	case "HMSG":
		if len(fields) == 6 {
			unit.reply = string(fields[3])
		}
	}
	if headerLen > 0 {
		block := data[payloadStart : payloadStart+headerLen]
		unit.frame, unit.hasFrame, unit.procedure, unit.streamHeader, unit.requestSubject = connectFieldsFromHeaders(block)
	}
	return unit, end, wireComplete
}

func payloadLayout(command string, fields [][]byte) (headerLen, totalLen int, ok bool) {
	parse := func(field []byte) (int, bool) {
		n, err := strconv.Atoi(string(field))
		if err != nil || n < 0 {
			return 0, false
		}
		return n, true
	}
	switch command {
	case "PUB":
		if len(fields) != 3 && len(fields) != 4 {
			return 0, 0, false
		}
		total, ok := parse(fields[len(fields)-1])
		return 0, total, ok
	case "HPUB":
		if len(fields) != 4 && len(fields) != 5 {
			return 0, 0, false
		}
		header, okHeader := parse(fields[len(fields)-2])
		total, okTotal := parse(fields[len(fields)-1])
		return header, total, okHeader && okTotal
	case "MSG":
		if len(fields) != 4 && len(fields) != 5 {
			return 0, 0, false
		}
		total, ok := parse(fields[len(fields)-1])
		return 0, total, ok
	case "HMSG":
		if len(fields) != 5 && len(fields) != 6 {
			return 0, 0, false
		}
		header, okHeader := parse(fields[len(fields)-2])
		total, okTotal := parse(fields[len(fields)-1])
		return header, total, okHeader && okTotal
	default:
		return 0, 0, false
	}
}

// connectFieldsFromHeaders extracts the Connect headers used by proxy
// filtering and lifecycle tracking from a NATS/1.0 header block.
func connectFieldsFromHeaders(block []byte) (frame string, hasFrame bool, procedure, stream, requestSubject string) {
	lines := bytes.Split(block, []byte("\r\n"))
	for i := 1; i < len(lines); i++ {
		line := lines[i]
		if len(line) == 0 {
			break
		}
		key, value, ok := bytes.Cut(line, []byte(":"))
		if !ok {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(string(key))) {
		case "connect-frame":
			frame = strings.TrimSpace(string(value))
			hasFrame = true
		case "connect-procedure":
			procedure = strings.TrimSpace(string(value))
		case "connect-stream":
			stream = strings.TrimSpace(string(value))
		case "connect-request-subject":
			requestSubject = strings.TrimSpace(string(value))
		}
	}
	return frame, hasFrame, procedure, stream, requestSubject
}

// mutateWireUnit rewrites one parsed NATS HPUB/HMSG unit according to the
// mutation fields of rule. Existing header order is preserved for untouched
// lines; SetHeaders replaces matching lines, AppendHeaders adds one value, and
// RemoveHeaders drops matching lines.
func mutateWireUnit(raw []byte, rule FrameFault) ([]byte, error) {
	lineEnd := bytes.Index(raw, []byte("\r\n"))
	if lineEnd < 0 {
		return nil, fmt.Errorf("mutate: missing NATS control line")
	}
	fields := bytes.Fields(raw[:lineEnd])
	if len(fields) < 4 {
		return nil, fmt.Errorf("mutate: short NATS control line")
	}
	command := string(fields[0])
	if command != "HPUB" && command != "HMSG" {
		return raw, nil
	}
	headerLen, totalLen, ok := payloadLayout(command, fields)
	if !ok || headerLen < 0 || totalLen < headerLen {
		return nil, fmt.Errorf("mutate: invalid lengths for %s", command)
	}
	payloadStart := lineEnd + 2
	if payloadStart+totalLen+2 > len(raw) {
		return nil, fmt.Errorf("mutate: truncated %s payload", command)
	}
	headerBlock := raw[payloadStart : payloadStart+headerLen]
	payload := raw[payloadStart+headerLen : payloadStart+totalLen]
	if rule.ReplacePayload {
		payload = append([]byte(nil), rule.Payload...)
	}

	type headerLine struct {
		key   string
		value string
	}
	var lines []headerLine
	rest := headerBlock
	if idx := bytes.Index(rest, []byte("\r\n")); idx >= 0 {
		rest = rest[idx+2:]
	}
	for len(rest) > 0 {
		lineEnd := bytes.Index(rest, []byte("\r\n"))
		if lineEnd < 0 {
			break
		}
		line := rest[:lineEnd]
		rest = rest[lineEnd+2:]
		if len(line) == 0 {
			continue
		}
		key, value, found := bytes.Cut(line, []byte(":"))
		if !found {
			continue
		}
		lines = append(lines, headerLine{key: string(bytes.TrimSpace(key)), value: string(bytes.TrimSpace(value))})
	}
	remove := make(map[string]bool, len(rule.RemoveHeaders))
	for _, key := range rule.RemoveHeaders {
		remove[strings.ToLower(strings.TrimSpace(key))] = true
	}
	if len(remove) > 0 {
		filtered := lines[:0]
		for _, line := range lines {
			if !remove[strings.ToLower(line.key)] {
				filtered = append(filtered, line)
			}
		}
		lines = filtered
	}
	if len(rule.SetHeaders) > 0 {
		keys := make([]string, 0, len(rule.SetHeaders))
		for key := range rule.SetHeaders {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			values := rule.SetHeaders[key]
			lower := strings.ToLower(strings.TrimSpace(key))
			replaced := false
			out := lines[:0]
			for _, line := range lines {
				if strings.ToLower(line.key) == lower {
					if !replaced {
						for _, value := range values {
							out = append(out, headerLine{key: key, value: value})
						}
						replaced = true
					}
					continue
				}
				out = append(out, line)
			}
			lines = out
			if !replaced {
				for _, value := range values {
					lines = append(lines, headerLine{key: key, value: value})
				}
			}
		}
	}
	if len(rule.AppendHeaders) > 0 {
		keys := make([]string, 0, len(rule.AppendHeaders))
		for key := range rule.AppendHeaders {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			lines = append(lines, headerLine{key: key, value: rule.AppendHeaders[key]})
		}
	}
	var header bytes.Buffer
	header.WriteString("NATS/1.0\r\n")
	for _, line := range lines {
		header.WriteString(line.key)
		header.WriteString(": ")
		header.WriteString(line.value)
		header.WriteString("\r\n")
	}
	header.WriteString("\r\n")

	newHeaderLen := header.Len()
	newTotalLen := newHeaderLen + len(payload)
	fields[len(fields)-2] = []byte(strconv.Itoa(newHeaderLen))
	fields[len(fields)-1] = []byte(strconv.Itoa(newTotalLen))
	var out bytes.Buffer
	out.Write(bytes.Join(fields, []byte(" ")))
	out.WriteString("\r\n")
	out.Write(header.Bytes())
	out.Write(payload)
	out.WriteString("\r\n")
	return out.Bytes(), nil
}

// rewriteInfoWithoutHeaders rewrites the server INFO line so a new nats.go
// client treats the broker as header-less. The scenario uses it to exercise
// ErrHeadersNotSupported without changing the real nats-server.
func rewriteInfoWithoutHeaders(raw []byte) ([]byte, error) {
	if !bytes.HasPrefix(raw, []byte("INFO ")) || !bytes.HasSuffix(raw, []byte("\r\n")) {
		return nil, fmt.Errorf("info rewrite: not an INFO line")
	}
	payload := raw[len("INFO ") : len(raw)-2]
	var info map[string]json.RawMessage
	if err := json.Unmarshal(payload, &info); err != nil {
		return nil, fmt.Errorf("info rewrite: %w", err)
	}
	info["headers"] = json.RawMessage("false")
	rewritten, err := json.Marshal(info)
	if err != nil {
		return nil, fmt.Errorf("info rewrite: %w", err)
	}
	out := make([]byte, 0, len("INFO ")+len(rewritten)+2)
	out = append(out, "INFO "...)
	out = append(out, rewritten...)
	out = append(out, '\r', '\n')
	return out, nil
}

func frameMatches(frames []string, want string) bool {
	if len(frames) == 0 {
		return true
	}
	for _, candidate := range frames {
		if strings.EqualFold(candidate, want) {
			return true
		}
	}
	return false
}

func filterMatches(values []string, want string) bool {
	if len(values) == 0 {
		return true
	}
	for _, candidate := range values {
		if candidate == want {
			return true
		}
	}
	return false
}
