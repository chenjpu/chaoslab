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

package artifact

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/chenjpu/chaoslab/internal/model"
)

func TestStoreWritesSchemaVersionedArtifacts(t *testing.T) {
	dir := t.TempDir()
	store, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	now := time.Now().UTC()
	call := model.CallRecord{
		SchemaVersion: model.SchemaVersion,
		ID:            "call-schema-1",
		Phase:         "load",
		Procedure:     "/svc01/Ping",
		Shape:         model.ShapeUnary,
		Outcome:       model.OutcomeOK,
		StartedAt:     now,
		EndedAt:       now,
	}
	if err := store.AppendCall(call); err != nil {
		t.Fatalf("AppendCall: %v", err)
	}
	if err := store.WriteJSON("summary.json", model.Summary{
		SchemaVersion: model.SchemaVersion,
		Scenario:      "smoke",
		Seed:          1,
	}); err != nil {
		t.Fatalf("WriteJSON: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	callsData, err := os.ReadFile(filepath.Join(dir, "calls.jsonl"))
	if err != nil {
		t.Fatalf("read calls.jsonl: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(callsData)), "\n")
	if len(lines) != 1 {
		t.Fatalf("calls.jsonl lines = %d, want 1", len(lines))
	}
	var callRow map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &callRow); err != nil {
		t.Fatalf("decode calls row: %v", err)
	}
	if callRow["schema_version"] != model.SchemaVersion {
		t.Fatalf("calls schema_version = %v, want %q", callRow["schema_version"], model.SchemaVersion)
	}
	if callRow["id"] != call.ID {
		t.Fatalf("calls id = %v, want %q", callRow["id"], call.ID)
	}

	summaryData, err := os.ReadFile(filepath.Join(dir, "summary.json"))
	if err != nil {
		t.Fatalf("read summary.json: %v", err)
	}
	var summary map[string]any
	if err := json.Unmarshal(summaryData, &summary); err != nil {
		t.Fatalf("decode summary.json: %v", err)
	}
	if summary["schema_version"] != model.SchemaVersion {
		t.Fatalf("summary schema_version = %v, want %q", summary["schema_version"], model.SchemaVersion)
	}
	if model.SchemaVersion == "" {
		t.Fatal("model.SchemaVersion must not be empty")
	}
}
