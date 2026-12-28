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
	"runtime"
	"time"

	"github.com/chenjpu/chaoslab/internal/model"
)

const (
	soakWorkers  = 4
	soakServices = 5
)

type soakSample struct {
	At             time.Time `json:"at"`
	OffsetSeconds  float64   `json:"offset_seconds"`
	Goroutines     int       `json:"goroutines"`
	HeapAllocBytes uint64    `json:"heap_alloc_bytes"`
	LiveStreams    int64     `json:"live_streams"`
	HandlersActive int       `json:"handlers_active"`
	LedgerRows     int64     `json:"ledger_rows"`
	Cycle          int       `json:"cycle"`
	Fault          string    `json:"fault,omitempty"`
}

func (r *Runner) executeSoak(ctx context.Context) error {
	return r.executeFlowScenario(ctx, "soak", []string{
		"periodic-mixed-load",
		"rotating-client-proxy-service-faults",
		"resource-drift-samples",
	}, r.runSoakLoad)
}

func (r *Runner) soakSampleAt(start time.Time, cycle int, fault string) soakSample {
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	handlers := r.handlers.snapshot()
	return soakSample{
		At:             time.Now().UTC(),
		OffsetSeconds:  time.Since(start).Seconds(),
		Goroutines:     runtime.NumGoroutine(),
		HeapAllocBytes: mem.HeapAlloc,
		LiveStreams:    r.metrics.Live(),
		HandlersActive: len(handlers.Active),
		LedgerRows:     r.ledgerRows.Load(),
		Cycle:          cycle,
		Fault:          fault,
	}
}

func (r *Runner) runSoakLoad(ctx context.Context) error {
	start := time.Now()
	stopWorkers := r.startCompoundWorkers(ctx)

	samples := make([]soakSample, 0, 32)
	samples = append(samples, r.soakSampleAt(start, 0, ""))
	r.event("load", "soak-sample", "soak baseline sample", map[string]any{
		"samples": 1, "duration": r.cfg.Duration.String(),
	})

	faults := []struct {
		kind   string
		active time.Duration
	}{
		{kind: "proxy-delay", active: 400 * time.Millisecond},
		{kind: "client-restart", active: 300 * time.Millisecond},
		{kind: "service-shutdown", active: 400 * time.Millisecond},
		{kind: "proxy-flap", active: 350 * time.Millisecond},
	}
	interval := r.cfg.Duration / 5
	if interval < time.Second {
		interval = time.Second
	}
	if interval > 10*time.Second {
		interval = 10 * time.Second
	}
	deadline := start.Add(r.cfg.Duration)
	cycle := 0
	for time.Now().Before(deadline) {
		if err := ctx.Err(); err != nil {
			return err
		}
		fault := faults[cycle%len(faults)]
		cycle++
		if err := r.runFault(ctx, fault.kind, fault.active); err != nil && ctx.Err() == nil {
			r.warn(fmt.Sprintf("soak fault %s: %v", fault.kind, err))
		}
		sample := r.soakSampleAt(start, cycle, fault.kind)
		samples = append(samples, sample)
		r.event("load", "soak-sample", "soak cycle sample", map[string]any{
			"cycle":            cycle,
			"fault":            fault.kind,
			"offset_seconds":   sample.OffsetSeconds,
			"goroutines":       sample.Goroutines,
			"heap_alloc_bytes": sample.HeapAllocBytes,
			"live_streams":     sample.LiveStreams,
			"handlers_active":  sample.HandlersActive,
			"ledger_rows":      sample.LedgerRows,
		})
		next := start.Add(time.Duration(cycle) * interval)
		if err := sleepUntil(ctx, next); err != nil {
			break
		}
	}
	stopWorkers()
	r.waitQuiescent(r.drainWindow())
	finalSample := r.soakSampleAt(start, cycle, "final")
	samples = append(samples, finalSample)
	if err := r.store.WriteJSON("soak-samples.json", samples); err != nil {
		r.warn("artifact: soak-samples.json: " + err.Error())
	}

	countIdx := r.reconnectMethodIndex(0, "", model.ShapeServer)
	recovery := []model.CallRecord{
		r.executeCall(r.directPlan("load", "soak-recovery-unary", 0, 0, 32, 1, 0)),
		r.executeCall(r.directPlan("load", "soak-recovery-stream", 0, countIdx, 32, 4, 32)),
	}
	if len(r.topo.Replica) > 0 {
		recovery = append(recovery, r.executeCall(r.directPlan(
			"load", "soak-recovery-replica", r.topo.Replica[0], 0, 32, 1, 0,
		)))
	}
	ok := true
	detail := ""
	for _, rec := range recovery {
		if rec.Outcome != model.OutcomeOK {
			ok = false
			detail = fmt.Sprintf("call=%s code=%s error=%s", rec.ID, rec.ErrorCode, rec.ErrorMessage)
			break
		}
	}
	r.clusterCheck(cycle, "connectnats", "soak-recovery",
		"mixed load and rotating fault cycles drain to successful recovery",
		ok, fmt.Sprintf("%s cycles=%d samples=%d", detail, cycle, len(samples)))
	return nil
}
