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
}

type frameRule struct {
	fault     FrameFault
	remaining int64 // -1 unlimited; >0 remaining matches; 0 exhausted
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
