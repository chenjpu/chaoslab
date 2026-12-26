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
	"context"
	"sort"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/chaoslab/internal/model"
	"github.com/chenjpu/connectnats"
)

// handlerTracker records every server handler start and exit so a handler that
// never returns is reported with its call ID, procedure, and stream token.
type handlerTracker struct {
	mu      sync.Mutex
	started int
	exited  int
	nextID  uint64
	active  map[uint64]model.HandlerObservation
}

func newHandlerTracker() *handlerTracker {
	return &handlerTracker{active: make(map[uint64]model.HandlerObservation)}
}

func (t *handlerTracker) start(obs model.HandlerObservation) uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.nextID++
	id := t.nextID
	t.started++
	t.active[id] = obs
	return id
}

func (t *handlerTracker) exit(id uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.active[id]; ok {
		delete(t.active, id)
		t.exited++
	}
}

func (t *handlerTracker) snapshot() model.HandlerLifecycle {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now().UTC()
	active := make([]model.HandlerObservation, 0, len(t.active))
	for _, obs := range t.active {
		age := now.Sub(obs.StartedAt)
		if age < 0 {
			age = 0
		}
		obs.AgeMS = float64(age.Microseconds()) / 1000
		active = append(active, obs)
	}
	sort.Slice(active, func(i, j int) bool {
		if active[i].StartedAt.Equal(active[j].StartedAt) {
			return active[i].StreamID < active[j].StreamID
		}
		return active[i].StartedAt.Before(active[j].StartedAt)
	})
	return model.HandlerLifecycle{
		Started: t.started,
		Exited:  t.exited,
		Active:  active,
	}
}

// observeHandler wraps one registered ServerFunc with handler start/exit
// accounting. The wrapper preserves panics and return values unchanged.
func (r *Runner) observeHandler(next connect.ServerFunc) connect.ServerFunc {
	return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
		obs := model.HandlerObservation{
			Procedure: spec.Procedure,
			StartedAt: time.Now().UTC(),
		}
		if info, ok := connect.CallInfoForServerContext(ctx); ok && info != nil {
			obs.CallID = info.RequestHeader().Get(headerCall)
			if serverInfo, ok := info.TransportInfo.(*connectnats.ServerInfo); ok && serverInfo != nil {
				obs.StreamID = serverInfo.StreamID
			}
		}
		id := r.handlers.start(obs)
		defer r.handlers.exit(id)
		return next(ctx, spec, stream)
	}
}
