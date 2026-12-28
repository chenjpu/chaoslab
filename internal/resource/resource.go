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

// Package resource snapshots process-level resource usage for leak checks.
package resource

import (
	"os"
	"runtime"
	"time"

	"github.com/chenjpu/chaoslab/internal/model"
)

// Snapshot records goroutines, open file descriptors where the OS exposes
// them, and heap usage.
func Snapshot(name string) model.ResourceSnapshot {
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	fds, known := fdCount()
	return model.ResourceSnapshot{
		Name:        name,
		At:          time.Now().UTC(),
		Goroutines:  runtime.NumGoroutine(),
		FDs:         fds,
		FDsKnown:    known,
		HeapAlloc:   stats.HeapAlloc,
		HeapObjects: stats.HeapObjects,
	}
}

// FileDescriptors reports the number of open file descriptors when the OS
// exposes /proc/self/fd.
func FileDescriptors() (int, bool) { return fdCount() }

func fdCount() (int, bool) {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return 0, false
	}
	return len(entries), true
}
