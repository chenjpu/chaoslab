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
	"testing"
)

func buildHPUBFrame(frame, body string) []byte {
	header := "NATS/1.0\r\nConnect-Frame: " + frame + "\r\n\r\n"
	return []byte(fmt.Sprintf("HPUB test.subject %d %d\r\n%s%s\r\n", len(header), len(header)+len(body), header, body))
}

func buildHMSGFrame(frame, body string) []byte {
	header := "NATS/1.0\r\nConnect-Frame: " + frame + "\r\n\r\n"
	return []byte(fmt.Sprintf("HMSG test.subject 1 %d %d\r\n%s%s\r\n", len(header), len(header)+len(body), header, body))
}

func TestParseWireUnitExtractsConnectFrame(t *testing.T) {
	cases := []struct {
		name        string
		raw         []byte
		want        string
		wantSubject string
		wantReply   string
	}{
		{name: "hpub open", raw: buildHPUBFrame("open", `{"x":1}`), want: "open", wantSubject: "test.subject"},
		{name: "hmsg ready", raw: buildHMSGFrame("ready", "hello"), want: "ready", wantSubject: "test.subject"},
		{name: "hpub cancel", raw: buildHPUBFrame("cancel", ""), want: "cancel", wantSubject: "test.subject"},
		{name: "hpub with reply", raw: buildFrame("HPUB", "subject.with.reply", "_INBOX.tok.resp", []headerField{
			{key: "Connect-Frame", value: "open"},
			{key: "Connect-Stream", value: "tok"},
			{key: "Connect-Procedure", value: "/svc01/Count"},
		}, "body"), want: "open", wantSubject: "subject.with.reply", wantReply: "_INBOX.tok.resp"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			unit, consumed, status := parseWireUnit(tc.raw)
			if status != wireComplete {
				t.Fatalf("status = %v, want complete", status)
			}
			if consumed != len(tc.raw) {
				t.Fatalf("consumed = %d, want %d", consumed, len(tc.raw))
			}
			if !unit.hasFrame || unit.frame != tc.want {
				t.Fatalf("unit = %+v, want frame %q", unit, tc.want)
			}
			if unit.subject != tc.wantSubject || unit.reply != tc.wantReply {
				t.Fatalf("subject/reply = %q/%q, want %q/%q", unit.subject, unit.reply, tc.wantSubject, tc.wantReply)
			}
		})
	}
}

func TestParseWireUnitPlainNATSTraffic(t *testing.T) {
	for _, raw := range [][]byte{
		[]byte("PING\r\n"),
		[]byte("INFO {}\r\n"),
		[]byte("MSG subj 1 5\r\nhello\r\n"),
		[]byte("PUB subj 5\r\nhello\r\n"),
	} {
		unit, consumed, status := parseWireUnit(raw)
		if status != wireComplete || consumed != len(raw) || unit.hasFrame {
			t.Fatalf("parse %q = unit=%+v consumed=%d status=%v", raw, unit, consumed, status)
		}
	}
}

func TestRewriteInfoWithoutHeaders(t *testing.T) {
	raw := []byte("INFO {\"server_id\":\"test\",\"proto\":1,\"headers\":true,\"max_payload\":4096}\r\n")
	got, err := rewriteInfoWithoutHeaders(raw)
	if err != nil {
		t.Fatalf("rewriteInfoWithoutHeaders: %v", err)
	}
	if !bytes.HasPrefix(got, []byte("INFO ")) || !bytes.HasSuffix(got, []byte("\r\n")) {
		t.Fatalf("rewritten INFO framing = %q", got)
	}
	var info struct {
		Headers    bool `json:"headers"`
		Proto      int  `json:"proto"`
		MaxPayload int  `json:"max_payload"`
	}
	if err := json.Unmarshal(got[len("INFO "):len(got)-2], &info); err != nil {
		t.Fatalf("unmarshal rewritten INFO: %v", err)
	}
	if info.Headers || info.Proto != 1 || info.MaxPayload != 4096 {
		t.Fatalf("rewritten INFO = %+v", info)
	}
	if _, err := rewriteInfoWithoutHeaders([]byte("PING\r\n")); err == nil {
		t.Fatal("rewriteInfoWithoutHeaders accepted a non-INFO line")
	}
}

func TestParseWireUnitIncompleteAndPassthrough(t *testing.T) {
	raw := buildHPUBFrame("ready", "payload")
	for _, n := range []int{1, len("HPUB test.subject "), len(raw) / 2, len(raw) - 1} {
		_, consumed, status := parseWireUnit(raw[:n])
		if status != wireIncomplete || consumed != 0 {
			t.Fatalf("prefix %d: consumed=%d status=%v, want incomplete", n, consumed, status)
		}
	}

	nonNATS := []byte("ping")
	_, consumed, status := parseWireUnit(nonNATS)
	if status != wirePassthrough || consumed != len(nonNATS) {
		t.Fatalf("non-NATS passthrough = consumed=%d status=%v", consumed, status)
	}
	// The parser must not mutate or retain the caller's buffer.
	unit, consumed, status := parseWireUnit(raw)
	if status != wireComplete || consumed != len(raw) || unit.frame != "ready" {
		t.Fatalf("full frame parse failed: unit=%+v consumed=%d status=%v", unit, consumed, status)
	}
	if !bytes.Equal(raw, buildHPUBFrame("ready", "payload")) {
		t.Fatal("parseWireUnit mutated input")
	}
}
