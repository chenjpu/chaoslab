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

// Package rng provides a small deterministic generator. It does not depend on
// the math/rand implementation, so a seed keeps producing the same topology,
// payload bytes, and timeline across Go releases.
package rng

import (
	"crypto/sha256"
	"encoding/binary"
	"math/bits"
)

// RNG is a splitmix64 generator. It is not safe for concurrent use.
type RNG struct {
	state uint64
}

// New returns a generator seeded with seed.
func New(seed uint64) *RNG {
	return &RNG{state: seed}
}

// Uint64 returns the next value.
func (r *RNG) Uint64() uint64 {
	r.state += 0x9e3779b97f4a7c15
	z := r.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// IntN returns a value in [0, n). It panics when n is not positive.
func (r *RNG) IntN(n int) int {
	if n <= 0 {
		panic("rng: IntN requires n > 0")
	}
	return int(r.Uint64() % uint64(n))
}

// Range returns a value in [lo, hi].
func (r *RNG) Range(lo, hi int) int {
	if hi < lo {
		lo, hi = hi, lo
	}
	return lo + r.IntN(hi-lo+1)
}

// Bool returns true with probability numerator/denominator.
func (r *RNG) Bool(numerator, denominator int) bool {
	return r.IntN(denominator) < numerator
}

// Shuffle permutes n elements in place via swap.
func (r *RNG) Shuffle(n int, swap func(i, j int)) {
	for i := n - 1; i > 0; i-- {
		j := r.IntN(i + 1)
		swap(i, j)
	}
}

// Fill fills b with deterministic pseudo-random bytes.
func (r *RNG) Fill(b []byte) {
	for len(b) >= 8 {
		binary.LittleEndian.PutUint64(b, r.Uint64())
		b = b[8:]
	}
	if len(b) > 0 {
		var tail [8]byte
		binary.LittleEndian.PutUint64(tail[:], r.Uint64())
		copy(b, tail[:len(b)])
	}
}

// Fork derives a generator from the current state and a label, for example the
// load workers. It does not advance the receiver.
func (r *RNG) Fork(label string) *RNG {
	sum := sha256.Sum256([]byte(label))
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[:8], r.state)
	binary.LittleEndian.PutUint64(buf[8:], binary.LittleEndian.Uint64(sum[:8]))
	return &RNG{state: bits.RotateLeft64(binary.LittleEndian.Uint64(buf[:8]), 17) ^ binary.LittleEndian.Uint64(buf[8:])}
}

// SeedFor hashes a seed and a label into a new seed.
func SeedFor(seed uint64, label string) uint64 {
	sum := sha256.Sum256([]byte(label))
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[:8], seed)
	binary.LittleEndian.PutUint64(buf[8:], binary.LittleEndian.Uint64(sum[:8]))
	return binary.LittleEndian.Uint64(buf[:8]) ^ bits.RotateLeft64(binary.LittleEndian.Uint64(buf[8:]), 23)
}
