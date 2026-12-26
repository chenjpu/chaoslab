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
	"fmt"
	"sync"
	"time"

	"github.com/chenjpu/chaoslab/internal/fault"
	"github.com/chenjpu/chaoslab/internal/model"
	"github.com/chenjpu/chaoslab/internal/rng"
)

const lateFrameDelay = 50 * time.Millisecond

type lateFrameVariant struct {
	name            string
	serviceIdx      int
	streamCount     int
	openingVariant  string
	expectNoHeader  bool
	expectNoTrailer bool
}

var lateFrameVariants = []lateFrameVariant{
	{name: "late-ready-cancel", serviceIdx: 0, streamCount: 100, openingVariant: "receive-ctx-cancel", expectNoHeader: true, expectNoTrailer: true},
	{name: "late-ready-close", serviceIdx: 1, streamCount: 100, openingVariant: "receive-close", expectNoHeader: true, expectNoTrailer: true},
	{name: "late-headers-cancel", serviceIdx: 2, streamCount: 100, openingVariant: "receive-ctx-cancel", expectNoHeader: true, expectNoTrailer: true},
	{name: "late-msg-cancel", serviceIdx: 3, streamCount: 2, openingVariant: "receive-ctx-cancel", expectNoTrailer: true},
	{name: "late-end-cancel", serviceIdx: 4, streamCount: 2, openingVariant: "receive-ctx-cancel", expectNoTrailer: true},
}

// lateFrameRules delays one response frame kind per procedure so each call's
// terminal state is established before that frame reaches the client reader.
func (r *Runner) lateFrameRules() []fault.FrameFault {
	procedure := func(serviceIdx int) string {
		if serviceIdx >= len(r.topo.Services) {
			return ""
		}
		methodIdx := openingMethodIndex(&r.topo.Services[serviceIdx], model.ShapeServer)
		if methodIdx < 0 {
			return ""
		}
		return r.topo.Services[serviceIdx].Methods[methodIdx].Spec.Procedure
	}
	rule := func(frame string, services ...int) fault.FrameFault {
		procedures := make([]string, 0, len(services))
		for _, serviceIdx := range services {
			if name := procedure(serviceIdx); name != "" {
				procedures = append(procedures, name)
			}
		}
		return fault.FrameFault{
			Action:     fault.FrameDelay,
			Direction:  fault.ServerToClient,
			Frames:     []string{frame},
			Procedures: procedures,
			Delay:      lateFrameDelay,
		}
	}
	return []fault.FrameFault{
		rule("ready", 0, 1),
		rule("headers", 2),
		rule("msg", 3),
		rule("end", 4),
	}
}

func (r *Runner) executeLateFrame(ctx context.Context) error {
	r.setPhase("probe")
	r.event("probe", "phase-begin", "initial micro discovery probes", nil)
	r.runMicroChecks("initial", "")
	r.earlyMetrics = r.metrics.Snapshot("early", int(r.ledgerRows.Load()))
	if err := r.store.WriteJSON("metrics-early.json", r.earlyMetrics); err != nil {
		r.warn("artifact: metrics-early.json: " + err.Error())
	}

	r.setPhase("load")
	r.event("load", "phase-begin", "late-frame targeted load started", map[string]any{
		"workers":  r.cfg.Workers,
		"duration": r.cfg.Duration.String(),
		"variants": lateFrameVariantNames(),
		"delay":    lateFrameDelay.String(),
	})
	if err := r.runLateFrameLoad(ctx); err != nil {
		return err
	}
	r.waitQuiescent(r.drainWindow())
	r.event("load", "phase-end", "late-frame targeted load drained", map[string]any{
		"ledger_rows": r.ledgerRows.Load(),
	})

	r.setPhase("final")
	if err := r.waitConnected(3 * time.Second); err != nil {
		r.warn("final: " + err.Error())
	}
	finalSide := ""
	if state := r.currentMount(mountPrimary); state != nil {
		finalSide = state.side
	}
	r.runMicroChecks("final", finalSide)
	r.waitQuiescent(r.drainWindow())
	r.lateMetrics = r.metrics.Snapshot("late", int(r.ledgerRows.Load()))
	if err := r.store.WriteJSON("metrics-late.json", r.lateMetrics); err != nil {
		r.warn("artifact: metrics-late.json: " + err.Error())
	}
	return nil
}

func lateFrameVariantNames() []string {
	names := make([]string, 0, len(lateFrameVariants))
	for _, variant := range lateFrameVariants {
		names = append(names, variant.name)
	}
	return names
}

func (r *Runner) runLateFrameLoad(ctx context.Context) error {
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < r.cfg.Workers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			workerRNG := rng.New(rng.SeedFor(r.cfg.Seed, fmt.Sprintf("late-frame:%d", workerID)))
			for callIdx := 0; ; callIdx++ {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				default:
				}
				variant := lateFrameVariants[(workerID+callIdx+int(r.cfg.Seed))%len(lateFrameVariants)]
				methodIdx := openingMethodIndex(&r.topo.Services[variant.serviceIdx], model.ShapeServer)
				if methodIdx < 0 {
					continue
				}
				plan := callPlan{
					ID:              fmt.Sprintf("late-frame-%s-w%02d-c%05d", variant.name, workerID, callIdx),
					Phase:           "load",
					ServiceIdx:      variant.serviceIdx,
					MethodIdx:       methodIdx,
					Shape:           model.ShapeServer,
					Behavior:        model.BehaviorNormal,
					PayloadSeed:     workerRNG.Uint64(),
					StreamCount:     variant.streamCount,
					ExpectedCode:    "canceled",
					Timeout:         r.cfg.CallTimeout,
					OpeningVariant:  variant.openingVariant,
					LoopReceive:     true,
					ExpectNoHeader:  variant.expectNoHeader,
					ExpectNoTrailer: variant.expectNoTrailer,
					// The Count(2) variants can finish on the server before the
					// delayed frame reaches the client, so their terminal code is
					// legitimately "ok" rather than "canceled".
					ExpectCancel: variant.serviceIdx <= 2,
				}
				r.executeCall(plan)
				// Delayed frames are serialized per connection; pace workers so
				// late frames cannot queue behind more than one grace window.
				if err := sleepCtx(ctx, 2*lateFrameDelay*time.Duration(r.cfg.Workers)); err != nil {
					return
				}
			}
		}(i)
	}
	timer := time.NewTimer(r.cfg.Duration)
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
	timer.Stop()
	close(stop)
	wg.Wait()
	return ctx.Err()
}
