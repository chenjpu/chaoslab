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
	"reflect"
	"testing"
	"time"
)

func TestParseFrameFault(t *testing.T) {
	rule, err := ParseFrameFault("direction=s2c,action=delay,frames=ready|headers,procedures=/svc01/Count|/svc02/Echo,methods=Count,streams=tokA,delay=75ms,chunk=16,count=2,arm_at=ready")
	if err != nil {
		t.Fatalf("ParseFrameFault: %v", err)
	}
	want := FrameFault{
		Action:     FrameDelay,
		Direction:  ServerToClient,
		Frames:     []string{"ready", "headers"},
		Procedures: []string{"/svc01/Count", "/svc02/Echo"},
		Methods:    []string{"Count"},
		Streams:    []string{"tokA"},
		ArmAt:      MilestoneReady,
		Delay:      75 * time.Millisecond,
		ChunkSize:  16,
		Count:      2,
	}
	if !reflect.DeepEqual(rule, want) {
		t.Fatalf("rule = %+v, want %+v", rule, want)
	}

	defaults, err := ParseFrameFault("action=drop")
	if err != nil {
		t.Fatalf("defaults: %v", err)
	}
	if defaults.Direction != DirectionBoth || defaults.Action != FrameDrop || len(defaults.Frames) != 0 {
		t.Fatalf("defaults = %+v", defaults)
	}
}

func TestParseFrameFaultMutateFields(t *testing.T) {
	rule, err := ParseFrameFault("direction=s2c,action=mutate,frames=end,set_header=X-Bad:one|X-Other:two,append_header=X-Dup:again,remove_header=Connect-Seq|Connect-Consumed,payload=not-json")
	if err != nil {
		t.Fatalf("ParseFrameFault mutate: %v", err)
	}
	if rule.Action != FrameMutate || !rule.ReplacePayload || string(rule.Payload) != "not-json" {
		t.Fatalf("mutate rule = %+v", rule)
	}
	if !reflect.DeepEqual(rule.SetHeaders, map[string][]string{"X-Bad": {"one"}, "X-Other": {"two"}}) ||
		!reflect.DeepEqual(rule.AppendHeaders, map[string]string{"X-Dup": "again"}) ||
		!reflect.DeepEqual(rule.RemoveHeaders, []string{"Connect-Seq", "Connect-Consumed"}) {
		t.Fatalf("mutate fields = %+v", rule)
	}
	for _, spec := range []string{
		"action=mutate",
		"action=mutate,set_header=NoColon",
		"action=mutate,append_header=X-A:one|X-A:two",
		"action=mutate,remove_headers=",
	} {
		if _, err := ParseFrameFault(spec); err == nil {
			t.Errorf("ParseFrameFault(%q) succeeded, want error", spec)
		}
	}
}

func TestParseFrameFaultSpecs(t *testing.T) {
	if specs, err := ParseFrameFaultSpecs("  "); err != nil || specs != nil {
		t.Fatalf("empty specs = %v, %v", specs, err)
	}
	specs, err := ParseFrameFaultSpecs("action=drop,frames=ready ; direction=c2s,action=delay,frames=msg,delay=10ms")
	if err != nil {
		t.Fatalf("ParseFrameFaultSpecs: %v", err)
	}
	if len(specs) != 2 {
		t.Fatalf("specs = %v, want 2", specs)
	}
	if _, err := ParseFrameFaultSpecs("action=drop;;action=drop"); err == nil {
		t.Fatal("expected empty rule error")
	}
}

func TestParseFrameFaultRejectsInvalidRules(t *testing.T) {
	for _, spec := range []string{
		"",
		"direction=c2s",
		"action=meteor",
		"direction=sideways,action=drop",
		"action=delay,delay=-1s",
		"action=partial,chunk=-1",
		"action=drop,count=-1",
		"action=drop,arm_at=never",
		"action=drop,unknown=1",
		"action=drop,action=delay",
		"action=drop,,frames=ready",
		"frames=ready",
	} {
		if _, err := ParseFrameFault(spec); err == nil {
			t.Errorf("ParseFrameFault(%q) succeeded, want error", spec)
		}
	}
}
