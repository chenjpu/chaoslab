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

	"github.com/chenjpu/chaoslab/internal/model"
)

const (
	burstWorkers  = 2
	burstServices = 5
	burstRounds   = 2
)

func (r *Runner) executeBurst(ctx context.Context) error {
	return r.executeFlowScenario(ctx, "burst", []string{
		"zero-message-streams",
		"payload-boundaries",
		"long-server-client-bidi-streams",
		"mixed-concurrent-shapes",
	}, r.runBurstLoad)
}

type burstCase struct {
	id               string
	svcIdx           int
	methodIdx        int
	payloadSize      int
	streamCount      int
	streamPayloadMax int
}

func (r *Runner) runBurstLoad(ctx context.Context) error {
	serverIdx := r.reconnectMethodIndex(0, "", model.ShapeServer)
	clientIdx := r.reconnectMethodIndex(0, "", model.ShapeClient)
	bidiIdx := r.reconnectMethodIndex(0, "", model.ShapeBidi)
	if serverIdx < 0 || clientIdx < 0 || bidiIdx < 0 {
		return fmt.Errorf("service 0 is missing a normal RPC shape (%d/%d/%d)", serverIdx, clientIdx, bidiIdx)
	}
	if len(r.topo.Replica) == 0 {
		return fmt.Errorf("topology has no replicated service")
	}
	replicaIdx := r.topo.Replica[0]

	for round := 0; round < burstRounds; round++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		cases := []burstCase{
			{id: fmt.Sprintf("r%02d-zero-server", round), svcIdx: 0, methodIdx: serverIdx, streamCount: 0},
			{id: fmt.Sprintf("r%02d-zero-client", round), svcIdx: 0, methodIdx: clientIdx, streamCount: 0},
			{id: fmt.Sprintf("r%02d-zero-bidi", round), svcIdx: 0, methodIdx: bidiIdx, streamCount: 0},
			{id: fmt.Sprintf("r%02d-unary-empty", round), svcIdx: 0, methodIdx: 0, payloadSize: 0, streamCount: 1},
			{id: fmt.Sprintf("r%02d-unary-small", round), svcIdx: 0, methodIdx: 0, payloadSize: 1, streamCount: 1},
			{id: fmt.Sprintf("r%02d-unary-1mib", round), svcIdx: 0, methodIdx: 0, payloadSize: 1 << 20, streamCount: 1},
			{id: fmt.Sprintf("r%02d-long-server", round), svcIdx: 0, methodIdx: serverIdx, streamCount: 512},
			{id: fmt.Sprintf("r%02d-long-client", round), svcIdx: 0, methodIdx: clientIdx, payloadSize: 16, streamCount: 256, streamPayloadMax: 16},
			{id: fmt.Sprintf("r%02d-long-bidi", round), svcIdx: 0, methodIdx: bidiIdx, payloadSize: 16, streamCount: 128, streamPayloadMax: 16},
		}
		ok := true
		var failed []string
		for _, tc := range cases {
			rec := r.executeCall(r.directPlan("load", tc.id, tc.svcIdx, tc.methodIdx, tc.payloadSize, tc.streamCount, tc.streamPayloadMax))
			if rec.Outcome != model.OutcomeOK {
				ok = false
				failed = append(failed, fmt.Sprintf("%s:%s", rec.ID, rec.ErrorCode))
			}
		}

		mixed := []burstCase{
			{id: fmt.Sprintf("r%02d-mixed-unary", round), svcIdx: 0, methodIdx: 0, payloadSize: 64, streamCount: 1},
			{id: fmt.Sprintf("r%02d-mixed-unary-1mib", round), svcIdx: 0, methodIdx: 0, payloadSize: 1 << 20, streamCount: 1},
			{id: fmt.Sprintf("r%02d-mixed-server", round), svcIdx: 0, methodIdx: serverIdx, streamCount: 128},
			{id: fmt.Sprintf("r%02d-mixed-client", round), svcIdx: 0, methodIdx: clientIdx, payloadSize: 32, streamCount: 64, streamPayloadMax: 32},
			{id: fmt.Sprintf("r%02d-mixed-bidi", round), svcIdx: 0, methodIdx: bidiIdx, payloadSize: 32, streamCount: 64, streamPayloadMax: 32},
			{id: fmt.Sprintf("r%02d-mixed-replica", round), svcIdx: replicaIdx, methodIdx: 0, payloadSize: 32, streamCount: 1},
		}
		var wg sync.WaitGroup
		var mu sync.Mutex
		for _, tc := range mixed {
			tc := tc
			wg.Add(1)
			go func() {
				defer wg.Done()
				rec := r.executeCall(r.directPlan("load", tc.id, tc.svcIdx, tc.methodIdx, tc.payloadSize, tc.streamCount, tc.streamPayloadMax))
				if rec.Outcome != model.OutcomeOK {
					mu.Lock()
					ok = false
					failed = append(failed, fmt.Sprintf("%s:%s", rec.ID, rec.ErrorCode))
					mu.Unlock()
				}
			}()
		}
		wg.Wait()

		detail := ""
		if !ok {
			detail = fmt.Sprintf("failed calls: %v", failed)
		}
		r.event("load", "burst-check", "workload shape round completed", map[string]any{
			"round": round, "ok": ok, "detail": detail,
		})
		if !ok {
			r.addCheck(model.MicroCheck{
				Phase: "load", Service: "connectnats", Subject: "burst",
				OK: false, Error: detail, CheckedAt: time.Now().UTC(),
			})
		}
	}
	return nil
}
