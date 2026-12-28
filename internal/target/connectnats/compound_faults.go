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
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/chenjpu/chaoslab/internal/model"
	"github.com/chenjpu/chaoslab/internal/rng"
)

const (
	compoundFaultsWorkers  = 2
	compoundFaultsServices = 5
	compoundCycles         = 2
)

type compoundItem struct {
	kind   string
	offset time.Duration
	window time.Duration
}

type compoundProfile struct {
	name  string
	items []compoundItem
}

var compoundProfiles = []compoundProfile{
	{
		name: "proxy-delay+client-cancel",
		items: []compoundItem{
			{kind: "proxy-delay", offset: 0, window: 700 * time.Millisecond},
			{kind: "client-cancel", offset: 150 * time.Millisecond, window: 700 * time.Millisecond},
		},
	},
	{
		name: "proxy-flap+service-shutdown",
		items: []compoundItem{
			{kind: "proxy-flap", offset: 0, window: 800 * time.Millisecond},
			{kind: "service-shutdown", offset: 150 * time.Millisecond, window: 800 * time.Millisecond},
		},
	},
	{
		name: "proxy-bandwidth+client-restart",
		items: []compoundItem{
			{kind: "proxy-bandwidth", offset: 0, window: 800 * time.Millisecond},
			{kind: "client-restart", offset: 200 * time.Millisecond, window: 800 * time.Millisecond},
		},
	},
}

func (r *Runner) executeCompoundFaults(ctx context.Context) error {
	names := make([]string, 0, len(compoundProfiles))
	for _, profile := range compoundProfiles {
		names = append(names, profile.name)
	}
	return r.executeFlowScenario(ctx, "compound-faults", names, r.runCompoundFaultsLoad)
}

func (r *Runner) compoundCheck(message string, ok bool, detail string) {
	check := model.MicroCheck{
		Phase: "load", Service: "connectnats", Subject: "compound-faults",
		OK: ok, Error: detail, CheckedAt: time.Now().UTC(),
	}
	if ok {
		check.Error = ""
	}
	r.addCheck(check)
	r.event("load", "compound-check", message, map[string]any{"ok": ok, "detail": detail})
}

func (r *Runner) startCompoundWorkers(ctx context.Context) func() {
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < r.cfg.Workers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			workerRNG := rng.New(rng.SeedFor(r.cfg.Seed, fmt.Sprintf("compound-faults:%d", workerID)))
			for seq := 0; ; seq++ {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				default:
				}
				plan := r.directPlan(
					"load",
					fmt.Sprintf("compound-w%02d-c%05d", workerID, seq),
					0, seq%4, 64, 4, 32,
				)
				plan.Timeout = 1200 * time.Millisecond
				plan.PayloadSeed = workerRNG.Uint64()
				r.executeCall(plan)
				if err := sleepCtx(ctx, 10*time.Millisecond); err != nil {
					return
				}
			}
		}(i)
	}
	return func() {
		close(stop)
		wg.Wait()
	}
}

func (r *Runner) runCompoundFaultsLoad(ctx context.Context) error {
	previousOverlaps := 0
	for cycle := 0; cycle < compoundCycles; cycle++ {
		for _, profile := range compoundProfiles {
			if err := ctx.Err(); err != nil {
				return err
			}
			stopWorkers := r.startCompoundWorkers(ctx)
			start := time.Now()
			errs := make(chan error, len(profile.items))
			var wg sync.WaitGroup
			for _, item := range profile.items {
				item := item
				wg.Add(1)
				go func() {
					defer wg.Done()
					if err := sleepUntil(ctx, start.Add(item.offset)); err != nil {
						return
					}
					if err := r.runFault(ctx, item.kind, item.window); err != nil && !errors.Is(err, context.Canceled) {
						errs <- err
					}
				}()
			}
			wg.Wait()
			close(errs)
			var faultErr error
			for err := range errs {
				if faultErr == nil {
					faultErr = err
				}
			}
			if faultErr != nil {
				stopWorkers()
				return fmt.Errorf("compound %s: %w", profile.name, faultErr)
			}
			if err := sleepCtx(ctx, r.cfg.Settle); err != nil {
				stopWorkers()
				return err
			}
			stopWorkers()
			r.waitQuiescent(r.drainWindow())

			countIdx := r.reconnectMethodIndex(0, "", model.ShapeServer)
			recovery := []model.CallRecord{
				r.executeCall(r.directPlan("load", fmt.Sprintf("compound-r%d-%s-unary", cycle, profile.name), 0, 0, 32, 1, 0)),
				r.executeCall(r.directPlan("load", fmt.Sprintf("compound-r%d-%s-stream", cycle, profile.name), 0, countIdx, 32, 4, 32)),
			}
			if len(r.topo.Replica) > 0 {
				recovery = append(recovery, r.executeCall(r.directPlan(
					"load", fmt.Sprintf("compound-r%d-%s-replica", cycle, profile.name),
					r.topo.Replica[0], 0, 32, 1, 0,
				)))
			}
			recoveryOK := true
			detail := ""
			for _, rec := range recovery {
				if rec.Outcome != model.OutcomeOK {
					recoveryOK = false
					detail = fmt.Sprintf("call=%s code=%s error=%s", rec.ID, rec.ErrorCode, rec.ErrorMessage)
					break
				}
			}

			windows := r.snapshotFaults()
			overlapCount := 0
			for _, win := range windows {
				if len(win.OverlapWith) > 0 {
					overlapCount++
				}
			}
			overlapOK := overlapCount > previousOverlaps
			previousOverlaps = overlapCount
			if !overlapOK && detail == "" {
				detail = fmt.Sprintf("overlap windows=%d want>%d", overlapCount, previousOverlaps)
			}
			ok := recoveryOK && overlapOK
			r.compoundCheck(
				fmt.Sprintf("cycle %d profile %s recovered with recorded overlap", cycle, profile.name),
				ok, detail,
			)
		}
	}
	pairs := make(map[string][]string)
	for _, win := range r.snapshotFaults() {
		if len(win.OverlapWith) > 0 {
			pairs[win.ID] = win.OverlapWith
		}
	}
	r.event("load", "fault-overlaps", "recorded fault overlap graph", map[string]any{"overlaps": pairs})
	return nil
}
