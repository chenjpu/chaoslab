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

// Package artifact writes the evidence of one run. Files are written as the run
// progresses so a crash or a hung cleanup still leaves the ledger, timeline,
// and goroutine dump behind.
package artifact

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"sync"
	"time"

	"github.com/chenjpu/chaoslab/internal/model"
)

// Store owns one run artifact directory.
type Store struct {
	dir     string
	started time.Time

	mu     sync.Mutex
	closed bool
	files  map[string]*os.File
}

// Open creates dir and prepares the three JSONL streams.
func Open(dir string) (*Store, error) {
	if dir == "" {
		return nil, fmt.Errorf("artifact: empty directory")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("artifact: mkdir %s: %w", dir, err)
	}
	s := &Store{dir: dir, started: time.Now(), files: make(map[string]*os.File)}
	for _, name := range []string{"calls.jsonl", "faults.jsonl", "events.jsonl"} {
		f, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			_ = s.Close()
			return nil, fmt.Errorf("artifact: create %s: %w", name, err)
		}
		s.files[name] = f
	}
	return s, nil
}

// Dir returns the artifact directory.
func (s *Store) Dir() string {
	return s.dir
}

// AppendCall writes one ledger row.
func (s *Store) AppendCall(rec model.CallRecord) error {
	return s.appendJSON("calls.jsonl", rec)
}

// AppendFault writes one completed fault window.
func (s *Store) AppendFault(win model.FaultWindow) error {
	return s.appendJSON("faults.jsonl", win)
}

// Event appends one timeline entry.
func (s *Store) Event(phase, kind, message string, fields map[string]any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	ev := model.Event{
		Time:     now,
		OffsetMS: now.Sub(s.started).Milliseconds(),
		Phase:    phase,
		Kind:     kind,
		Message:  message,
		Fields:   fields,
	}
	if f := s.files["events.jsonl"]; f != nil {
		line, err := json.Marshal(ev)
		if err == nil {
			_, _ = f.Write(append(line, '\n'))
		}
	}
}

func (s *Store) appendJSON(name string, value any) error {
	line, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("artifact: marshal %s: %w", name, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f := s.files[name]
	if f == nil {
		return fmt.Errorf("artifact: %s is closed", name)
	}
	if _, err := f.Write(append(line, '\n')); err != nil {
		return fmt.Errorf("artifact: write %s: %w", name, err)
	}
	return nil
}

// WriteJSON writes an indented JSON document.
func (s *Store) WriteJSON(name string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return fmt.Errorf("artifact: marshal %s: %w", name, err)
	}
	data = append(data, '\n')
	return os.WriteFile(filepath.Join(s.dir, name), data, 0o644)
}

// WriteText writes a text document.
func (s *Store) WriteText(name, text string) error {
	return os.WriteFile(filepath.Join(s.dir, name), []byte(text), 0o644)
}

// WriteGoroutines dumps every goroutine stack.
func (s *Store) WriteGoroutines(name string) error {
	f, err := os.Create(filepath.Join(s.dir, name))
	if err != nil {
		return err
	}
	defer f.Close()
	return pprof.Lookup("goroutine").WriteTo(f, 2)
}

// WriteHeap writes a heap profile.
func (s *Store) WriteHeap(name string) error {
	f, err := os.Create(filepath.Join(s.dir, name))
	if err != nil {
		return err
	}
	defer f.Close()
	runtime.GC()
	return pprof.WriteHeapProfile(f)
}

// Close closes every open stream and is idempotent.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	var first error
	for name, f := range s.files {
		if err := f.Close(); err != nil && first == nil {
			first = fmt.Errorf("artifact: close %s: %w", name, err)
		}
	}
	return first
}
