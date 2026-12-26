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

package rng

import "testing"

func TestDeterministicSequence(t *testing.T) {
	a := New(42)
	b := New(42)
	for i := 0; i < 100; i++ {
		if got, want := a.Uint64(), b.Uint64(); got != want {
			t.Fatalf("draw %d: got %d, want %d", i, got, want)
		}
	}
	if New(1).Uint64() == New(2).Uint64() {
		t.Fatal("different seeds produced the same first draw")
	}
}

func TestSeedForIsStable(t *testing.T) {
	a := SeedFor(1, "load:light:1:0")
	b := SeedFor(1, "load:light:1:0")
	if a != b {
		t.Fatalf("SeedFor not stable: %d != %d", a, b)
	}
	if a == SeedFor(1, "load:light:1:1") {
		t.Fatal("different labels produced the same seed")
	}
}

func TestRangeAndFill(t *testing.T) {
	r := New(99)
	for i := 0; i < 1000; i++ {
		if got := r.Range(5, 10); got < 5 || got > 10 {
			t.Fatalf("Range(5,10) = %d", got)
		}
	}
	buf := make([]byte, 13)
	r.Fill(buf)
	other := make([]byte, 13)
	New(0).Fill(other)
	if string(buf) == string(other) {
		t.Fatal("Fill ignored the seed")
	}
}

func TestIntNPanicsOnNonPositive(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("IntN(0) did not panic")
		}
	}()
	New(1).IntN(0)
}
