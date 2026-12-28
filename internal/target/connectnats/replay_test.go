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
	"bytes"
	"reflect"
	"testing"

	"github.com/chenjpu/chaoslab/internal/model"
	"github.com/chenjpu/chaoslab/internal/rng"
)

// TestSeedDeterministicReplay pins the deterministic seed contract used by
// replay: topology, worker plans, and payload bytes repeat for one seed and
// diverge across seeds.
func TestSeedDeterministicReplay(t *testing.T) {
	a := GenerateTopology(42, 5)
	b := GenerateTopology(42, 5)
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("topology for seed 42 differs between replays")
	}
	profile := profiles[model.LevelLight]
	workerA := &loadWorker{id: 0, rng: rng.New(rng.SeedFor(42, "load:smoke:light:0")), services: a.Services}
	workerB := &loadWorker{id: 0, rng: rng.New(rng.SeedFor(42, "load:smoke:light:0")), services: b.Services}
	for i := 0; i < 32; i++ {
		planA := workerA.next(profile)
		planB := workerB.next(profile)
		if !reflect.DeepEqual(planA, planB) {
			t.Fatalf("plan %d differs between same-seed replays:\n%+v\n%+v", i, planA, planB)
		}
	}
	payloadA := payloadBytes(42, 0, 64)
	payloadB := payloadBytes(42, 0, 64)
	if !bytes.Equal(payloadA, payloadB) {
		t.Fatalf("payload bytes differ between same-seed replays")
	}
	if bytes.Equal(payloadA, payloadBytes(43, 0, 64)) {
		t.Fatalf("different seeds produced identical payload bytes")
	}
	worker42 := &loadWorker{id: 0, rng: rng.New(rng.SeedFor(42, "load:smoke:light:0")), services: a.Services}
	worker43 := &loadWorker{id: 0, rng: rng.New(rng.SeedFor(43, "load:smoke:light:0")), services: a.Services}
	if reflect.DeepEqual(worker42.next(profile), worker43.next(profile)) {
		t.Fatalf("different seed workers produced identical first plan")
	}
}
