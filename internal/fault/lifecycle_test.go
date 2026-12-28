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
	"fmt"
	"net"
	"testing"
	"time"
)

type headerField struct {
	key   string
	value string
}

func buildFrame(command, subject, reply string, headers []headerField, body string) []byte {
	block := "NATS/1.0\r\n"
	for _, header := range headers {
		block += header.key + ": " + header.value + "\r\n"
	}
	block += "\r\n"
	if command == "HMSG" {
		return []byte(fmt.Sprintf("HMSG %s 1 %d %d\r\n%s%s\r\n",
			subject, len(block), len(block)+len(body), block, body))
	}
	fields := "HPUB " + subject
	if reply != "" {
		fields += " " + reply
	}
	return []byte(fmt.Sprintf("%s %d %d\r\n%s%s\r\n",
		fields, len(block), len(block)+len(body), block, body))
}

func openFrame(stream, procedure, respInbox string) []byte {
	return buildFrame("HPUB", "connect.rpc.test.method", respInbox, []headerField{
		{key: "Connect-Frame", value: "open"},
		{key: "Connect-Stream", value: stream},
		{key: "Connect-Procedure", value: procedure},
	}, "open-body")
}

func readyFrame(respInbox, reqInbox string) []byte {
	return buildFrame("HMSG", respInbox, "", []headerField{
		{key: "Connect-Frame", value: "ready"},
		{key: "Connect-Request-Subject", value: reqInbox},
	}, "")
}

func c2sFrame(reqInbox, frame, body string) []byte {
	return buildFrame("HPUB", reqInbox, "", []headerField{
		{key: "Connect-Frame", value: frame},
	}, body)
}

func s2cFrame(respInbox, frame, body string) []byte {
	return buildFrame("HMSG", respInbox, "", []headerField{
		{key: "Connect-Frame", value: frame},
	}, body)
}

func establishStream(t *testing.T, client, server net.Conn, open []byte, respInbox, reqInbox string, clientRead, serverRead func(int) []byte) {
	t.Helper()
	if _, err := client.Write(open); err != nil {
		t.Fatalf("write open: %v", err)
	}
	_ = serverRead(len(open))
	readyBytes := readyFrame(respInbox, reqInbox)
	if _, err := server.Write(readyBytes); err != nil {
		t.Fatalf("write ready: %v", err)
	}
	_ = clientRead(len(readyBytes))
}

func TestFrameFaultFiltersProcedureMethodAndStream(t *testing.T) {
	p, client, server := newFrameFaultRig(t)
	readClient := func(n int) []byte { return readExact(t, client, n) }
	readServer := func(n int) []byte { return readExact(t, server, n) }

	const (
		respA = "_INBOX.T1.streamA.resp"
		reqA  = "_INBOX.I1.routeA.req"
		respB = "_INBOX.T1.streamB.resp"
		reqB  = "_INBOX.I1.routeB.req"
	)
	openA := openFrame("streamA", "/svc01/Count", respA)
	openB := openFrame("streamB", "/svc02/Scan", respB)
	establishStream(t, client, server, openA, respA, reqA, readClient, readServer)
	establishStream(t, client, server, openB, respB, reqB, readClient, readServer)

	p.SetFrameFaults([]FrameFault{
		{Action: FrameDrop, Direction: ClientToServer, Frames: []string{"cancel"}, Procedures: []string{"/svc01/Count"}},
		{Action: FrameDuplicate, Direction: ClientToServer, Frames: []string{"msg"}, Methods: []string{"Scan"}},
		{Action: FrameDrop, Direction: ServerToClient, Frames: []string{"headers"}, Streams: []string{"streamB"}},
	})

	cancelA := c2sFrame(reqA, "cancel", "")
	cancelB := c2sFrame(reqB, "cancel", "")
	if _, err := client.Write(append(cancelA, cancelB...)); err != nil {
		t.Fatalf("write cancels: %v", err)
	}
	if got := readServer(len(cancelB)); !bytes.Equal(got, cancelB) {
		t.Fatalf("procedure filter leaked: got %q, want only cancelB %q", got, cancelB)
	}

	msgA := c2sFrame(reqA, "msg", "a")
	msgB := c2sFrame(reqB, "msg", "b")
	if _, err := client.Write(append(msgA, msgB...)); err != nil {
		t.Fatalf("write msgs: %v", err)
	}
	wantMsgs := append(append(append([]byte(nil), msgA...), msgB...), msgB...)
	if got := readServer(len(wantMsgs)); !bytes.Equal(got, wantMsgs) {
		t.Fatalf("method filter mismatch: got %q want %q", got, wantMsgs)
	}

	headersA := s2cFrame(respA, "headers", "ha")
	headersB := s2cFrame(respB, "headers", "hb")
	if _, err := server.Write(append(headersA, headersB...)); err != nil {
		t.Fatalf("write headers: %v", err)
	}
	if got := readClient(len(headersA)); !bytes.Equal(got, headersA) {
		t.Fatalf("stream filter leaked: got %q, want only headersA %q", got, headersA)
	}
}

func TestFrameFaultArmAtMilestone(t *testing.T) {
	t.Run("ready", func(t *testing.T) {
		p, client, server := newFrameFaultRig(t)
		readClient := func(n int) []byte { return readExact(t, client, n) }
		readServer := func(n int) []byte { return readExact(t, server, n) }
		const (
			resp = "_INBOX.T2.armReady.resp"
			req  = "_INBOX.I1.armReady.req"
		)
		open := openFrame("armReady", "/svc01/Count", resp)
		if _, err := client.Write(open); err != nil {
			t.Fatalf("write open: %v", err)
		}
		_ = readServer(len(open))
		p.SetFrameFaults([]FrameFault{{
			Action: FrameDrop, Direction: ClientToServer, Frames: []string{"cancel"},
			ArmAt: MilestoneReady,
		}})
		before := c2sFrame(req, "cancel", "before")
		if _, err := client.Write(before); err != nil {
			t.Fatalf("write cancel before ready: %v", err)
		}
		if got := readServer(len(before)); !bytes.Equal(got, before) {
			t.Fatalf("rule armed before ready: got %q", got)
		}
		ready := readyFrame(resp, req)
		if _, err := server.Write(ready); err != nil {
			t.Fatalf("write ready: %v", err)
		}
		_ = readClient(len(ready))
		after := c2sFrame(req, "cancel", "after")
		if _, err := client.Write(after); err != nil {
			t.Fatalf("write cancel after ready: %v", err)
		}
		// The dropped cancel never reaches the server. Send a follow-up marker
		// frame to prove the pipe is still alive and the cancel was dropped.
		marker := c2sFrame(req, "msg", "after-cancel")
		if _, err := client.Write(marker); err != nil {
			t.Fatalf("write marker: %v", err)
		}
		if got := readServer(len(marker)); !bytes.Equal(got, marker) {
			t.Fatalf("after ready got %q, want marker only (cancel should be dropped)", got)
		}
	})

	t.Run("first-msg", func(t *testing.T) {
		p, client, server := newFrameFaultRig(t)
		readClient := func(n int) []byte { return readExact(t, client, n) }
		readServer := func(n int) []byte { return readExact(t, server, n) }
		const (
			resp = "_INBOX.T2.armMsg.resp"
			req  = "_INBOX.I1.armMsg.req"
		)
		open := openFrame("armMsg", "/svc01/Echo", resp)
		establishStream(t, client, server, open, resp, req, readClient, readServer)
		p.SetFrameFaults([]FrameFault{{
			Action: FrameDrop, Direction: ClientToServer, Frames: []string{"cancel"},
			ArmAt: MilestoneFirstMsg,
		}})
		before := c2sFrame(req, "cancel", "before")
		if _, err := client.Write(before); err != nil {
			t.Fatalf("write cancel before msg: %v", err)
		}
		if got := readServer(len(before)); !bytes.Equal(got, before) {
			t.Fatalf("rule armed before first msg: got %q", got)
		}
		firstMsg := c2sFrame(req, "msg", "one")
		if _, err := client.Write(firstMsg); err != nil {
			t.Fatalf("write first msg: %v", err)
		}
		_ = readServer(len(firstMsg))
		after := c2sFrame(req, "cancel", "after")
		if _, err := client.Write(after); err != nil {
			t.Fatalf("write cancel after msg: %v", err)
		}
		marker := c2sFrame(req, "msg", "after-cancel")
		if _, err := client.Write(marker); err != nil {
			t.Fatalf("write marker: %v", err)
		}
		if got := readServer(len(marker)); !bytes.Equal(got, marker) {
			t.Fatalf("after first msg got %q, want marker only", got)
		}
	})
}

func TestProxyMilestoneHandlerAndFilters(t *testing.T) {
	p, client, server := newFrameFaultRig(t)
	readClient := func(n int) []byte { return readExact(t, client, n) }
	readServer := func(n int) []byte { return readExact(t, server, n) }
	events := make(chan MilestoneEvent, 16)
	p.SetMilestoneHandler(func(event MilestoneEvent) { events <- event })

	const (
		resp = "_INBOX.T3.obs.resp"
		req  = "_INBOX.I3.obs.req"
	)
	open := openFrame("obs", "/svc01/Echo", resp)
	expectEvent := func(want Milestone, direction Direction, frame string) MilestoneEvent {
		t.Helper()
		select {
		case event := <-events:
			if event.Name != want || event.Direction != direction || event.Frame != frame {
				t.Fatalf("event = %+v, want name=%s direction=%s frame=%s", event, want, direction, frame)
			}
			if event.Procedure != "/svc01/Echo" || event.Method != "Echo" || event.Stream != "obs" {
				t.Fatalf("event metadata = %+v", event)
			}
			return event
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for milestone %s", want)
			return MilestoneEvent{}
		}
	}

	if _, err := client.Write(open); err != nil {
		t.Fatalf("write open: %v", err)
	}
	_ = readServer(len(open))
	expectEvent(MilestoneOpen, ClientToServer, "open")

	ready := readyFrame(resp, req)
	if _, err := server.Write(ready); err != nil {
		t.Fatalf("write ready: %v", err)
	}
	_ = readClient(len(ready))
	expectEvent(MilestoneReady, ServerToClient, "ready")

	msg1 := s2cFrame(resp, "msg", "one")
	if _, err := server.Write(msg1); err != nil {
		t.Fatalf("write msg1: %v", err)
	}
	_ = readClient(len(msg1))
	expectEvent(MilestoneFirstMsg, ServerToClient, "msg")

	msg2 := s2cFrame(resp, "msg", "two")
	if _, err := server.Write(msg2); err != nil {
		t.Fatalf("write msg2: %v", err)
	}
	_ = readClient(len(msg2))

	closeSend := c2sFrame(req, "close-send", "")
	if _, err := client.Write(closeSend); err != nil {
		t.Fatalf("write close-send: %v", err)
	}
	_ = readServer(len(closeSend))
	expectEvent(MilestoneCloseSend, ClientToServer, "close-send")

	cancel := c2sFrame(req, "cancel", "")
	if _, err := client.Write(cancel); err != nil {
		t.Fatalf("write cancel: %v", err)
	}
	_ = readServer(len(cancel))
	expectEvent(MilestoneCancel, ClientToServer, "cancel")

	end := s2cFrame(resp, "end", "{}")
	if _, err := server.Write(end); err != nil {
		t.Fatalf("write end: %v", err)
	}
	_ = readClient(len(end))
	expectEvent(MilestoneEnd, ServerToClient, "end")

	select {
	case extra := <-events:
		t.Fatalf("unexpected extra milestone: %+v", extra)
	default:
	}
	if !p.HasMilestone("obs", MilestoneOpen) || !p.HasMilestone("obs", MilestoneEnd) {
		t.Fatalf("milestones were not retained before ClearMilestones")
	}
	p.ClearMilestones()
	if p.HasMilestone("obs", MilestoneOpen) || p.HasMilestone("obs", MilestoneEnd) {
		t.Fatalf("ClearMilestones retained stale milestones")
	}
}
