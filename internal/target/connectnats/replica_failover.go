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
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/micro"

	"github.com/chenjpu/chaoslab/internal/model"
)

const (
	replicaFailoverWorkers  = 1
	replicaFailoverServices = 5
	replicaRounds           = 3
)

func (r *Runner) executeReplicaFailover(ctx context.Context) error {
	return r.executeFlowScenario(ctx, "replica-failover", []string{
		"queue-group-distribution",
		"primary-shutdown-replica-takeover",
		"remount-generation-micro-consistency",
	}, r.runReplicaFailoverLoad)
}

func (r *Runner) replicaMetricEnded(side, procedure string) int64 {
	snapshot := r.metrics.Snapshot("replica-check", int(r.ledgerRows.Load()))
	for _, count := range snapshot.Counts {
		if count.Side == side && count.Procedure == procedure {
			return count.Ended
		}
	}
	return 0
}

func (r *Runner) replicaMicroPing(name string) (micro.Ping, error) {
	var ping micro.Ping
	raw, err := r.microRequest("$SRV.PING." + name)
	if err != nil {
		return ping, err
	}
	if err := json.Unmarshal(raw, &ping); err != nil {
		return ping, fmt.Errorf("decode PING: %w", err)
	}
	return ping, nil
}

func (r *Runner) replicaMicroStats(name string) (micro.Stats, error) {
	var stats micro.Stats
	raw, err := r.microRequest("$SRV.STATS." + name)
	if err != nil {
		return stats, err
	}
	if err := json.Unmarshal(raw, &stats); err != nil {
		return stats, fmt.Errorf("decode STATS: %w", err)
	}
	return stats, nil
}

func replicaStatsTotal(stats micro.Stats) int64 {
	var total int64
	for _, endpoint := range stats.Endpoints {
		total += int64(endpoint.NumRequests)
	}
	return total
}

func replicaPingRequests(stats micro.Stats) int64 {
	var total int64
	for _, endpoint := range stats.Endpoints {
		if endpoint.Name == "Ping" {
			total += int64(endpoint.NumRequests)
		}
	}
	return total
}

func (r *Runner) replicaCheck(round int, service, subject, message string, ok bool, detail string) {
	check := model.MicroCheck{
		Phase:     "load",
		Service:   service,
		Subject:   subject,
		OK:        ok,
		Error:     detail,
		CheckedAt: time.Now().UTC(),
	}
	if ok {
		check.Error = ""
	}
	r.addCheck(check)
	r.event("load", "replica-check", message, map[string]any{
		"round":   round,
		"subject": subject,
		"ok":      ok,
		"detail":  detail,
	})
}

func (r *Runner) replicaCallUnary(round int, phase string, svcIdx int, expectedCode string) model.CallRecord {
	plan := r.directPlan("load", fmt.Sprintf("r%02d-%s-s%02d", round, phase, svcIdx), svcIdx, 0, 32, 1, 0)
	plan.ExpectedCode = expectedCode
	return r.executeCall(plan)
}

func (r *Runner) runReplicaFailoverLoad(ctx context.Context) error {
	if len(r.topo.Replica) == 0 {
		return errors.New("topology has no replicated service")
	}
	if state := r.currentMount(mountReplica); state == nil {
		return errors.New("replica mount is not running")
	}
	repIdx := r.topo.Replica[0]
	const nonIdx = 0
	repProcedure := r.topo.Services[repIdx].Methods[0].Spec.Procedure
	nonProcedure := r.topo.Services[nonIdx].Methods[0].Spec.Procedure
	expectations := r.microExpectations()
	nonName := expectations[nonIdx].name

	initialPing, err := r.replicaMicroPing(nonName)
	if err != nil {
		return fmt.Errorf("initial micro PING: %w", err)
	}
	if initialPing.ID == "" {
		return errors.New("initial micro PING returned an empty ID")
	}
	previousID := initialPing.ID
	r.event("load", "replica-start", "initial micro generation", map[string]any{
		"service": nonName,
		"id":      initialPing.ID,
	})

	for round := 0; round < replicaRounds; round++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		primary := r.currentMount(mountPrimary)
		replica := r.currentMount(mountReplica)
		if primary == nil || replica == nil {
			return errors.New("both mounts must be running at round start")
		}

		// While both mounts are up, the replicated service must be served by
		// both queue-group members.
		beforePrimary := r.replicaMetricEnded(primary.side, repProcedure)
		beforeReplica := r.replicaMetricEnded(replica.side, repProcedure)
		for i := 0; i < 32; i++ {
			r.replicaCallUnary(round, fmt.Sprintf("mounted-rep-%02d", i), repIdx, "")
		}
		primaryDelta := r.replicaMetricEnded(primary.side, repProcedure) - beforePrimary
		replicaDelta := r.replicaMetricEnded(replica.side, repProcedure) - beforeReplica
		r.replicaCheck(
			round, r.topo.Services[repIdx].Token, "queue-group-distribution",
			"queue-group distribution across primary and replica",
			primaryDelta > 0 && replicaDelta > 0,
			fmt.Sprintf("primary_delta=%d replica_delta=%d", primaryDelta, replicaDelta),
		)

		for i := 0; i < 2; i++ {
			r.replicaCallUnary(round, fmt.Sprintf("mounted-non-%02d", i), nonIdx, "")
		}

		if err := r.shutdownMount(mountPrimary); err != nil {
			return err
		}
		_, pingErr := r.replicaMicroPing(nonName)
		r.replicaCheck(
			round, r.topo.Services[nonIdx].Token, "$SRV.PING."+nonName,
			"old micro generation stops answering after primary Shutdown",
			pingErr != nil,
			fmt.Sprintf("ping_error=%v", pingErr),
		)

		// The replica must take over every replicated call while the primary
		// mount is down; non-replicated services are expected to be unavailable.
		beforeTakeover := r.replicaMetricEnded(replica.side, repProcedure)
		for i := 0; i < 8; i++ {
			r.replicaCallUnary(round, fmt.Sprintf("down-rep-%02d", i), repIdx, "")
		}
		takeoverDelta := r.replicaMetricEnded(replica.side, repProcedure) - beforeTakeover
		r.replicaCheck(
			round, r.topo.Services[repIdx].Token, "replica-takeover",
			"replica serves replicated calls while primary is down",
			takeoverDelta >= 8,
			fmt.Sprintf("replica_delta=%d want>=8", takeoverDelta),
		)
		for i := 0; i < 3; i++ {
			r.replicaCallUnary(round, fmt.Sprintf("down-non-%02d", i), nonIdx, "unavailable")
		}
		unknownPing, unknownErr := r.replicaMicroPing(nonName + "-missing")
		r.replicaCheck(
			round, r.topo.Services[nonIdx].Token, "$SRV.PING."+nonName+"-missing",
			"unknown discovery name is rejected",
			unknownErr != nil && unknownPing.ID == "",
			fmt.Sprintf("ping_error=%v", unknownErr),
		)

		if err := ctx.Err(); err != nil {
			return err
		}
		state, err := r.mountOne(mountPrimary, allServiceIndexes(len(r.topo.Services)), true)
		if err != nil {
			return fmt.Errorf("remount primary: %w", err)
		}

		ping, pingErr := r.replicaMicroPing(nonName)
		pingOK := pingErr == nil && ping.ID != "" && ping.ID != previousID &&
			ping.Name == expectations[nonIdx].name && ping.Version == expectations[nonIdx].version
		r.replicaCheck(
			round, r.topo.Services[nonIdx].Token, "$SRV.PING."+nonName,
			"remount publishes a new micro generation with stable identity",
			pingOK,
			fmt.Sprintf("old_id=%s new_id=%s version=%s err=%v", previousID, ping.ID, ping.Version, pingErr),
		)
		if pingErr == nil && ping.ID != "" {
			previousID = ping.ID
		}

		stats, statsErr := r.replicaMicroStats(nonName)
		resetOK := statsErr == nil && replicaStatsTotal(stats) == 0
		r.replicaCheck(
			round, r.topo.Services[nonIdx].Token, "$SRV.STATS."+nonName,
			"new micro generation starts with zero data counters",
			resetOK,
			fmt.Sprintf("requests=%d err=%v", replicaStatsTotal(stats), statsErr),
		)

		beforeNew := r.replicaMetricEnded(state.side, nonProcedure)
		for i := 0; i < 2; i++ {
			r.replicaCallUnary(round, fmt.Sprintf("remount-non-%02d", i), nonIdx, "")
		}
		newDelta := r.replicaMetricEnded(state.side, nonProcedure) - beforeNew
		r.replicaCheck(
			round, r.topo.Services[nonIdx].Token, "remount-route",
			"remounted generation serves real traffic",
			newDelta >= 2,
			fmt.Sprintf("new_side=%s delta=%d want>=2", state.side, newDelta),
		)
		stats, statsErr = r.replicaMicroStats(nonName)
		pingRequests := replicaPingRequests(stats)
		r.replicaCheck(
			round, r.topo.Services[nonIdx].Token, "$SRV.STATS."+nonName,
			"micro STATS matches traffic on the new generation",
			statsErr == nil && pingRequests == 2,
			fmt.Sprintf("ping_requests=%d want=2 err=%v", pingRequests, statsErr),
		)

		beforeNewRep := r.replicaMetricEnded(state.side, repProcedure)
		beforeRep := r.replicaMetricEnded(replica.side, repProcedure)
		for i := 0; i < 24; i++ {
			r.replicaCallUnary(round, fmt.Sprintf("remount-rep-%02d", i), repIdx, "")
		}
		newRepDelta := r.replicaMetricEnded(state.side, repProcedure) - beforeNewRep
		repDelta := r.replicaMetricEnded(replica.side, repProcedure) - beforeRep
		r.replicaCheck(
			round, r.topo.Services[repIdx].Token, "remount-queue-distribution",
			"remounted generation rejoins the queue group",
			newRepDelta > 0 && repDelta > 0,
			fmt.Sprintf("primary_delta=%d replica_delta=%d", newRepDelta, repDelta),
		)
	}

	// Concurrent discovery requests must all observe the current generation.
	const pingRequests = 8
	ids := make(chan string, pingRequests)
	errs := make(chan error, pingRequests)
	for i := 0; i < pingRequests; i++ {
		go func() {
			ping, err := r.replicaMicroPing(nonName)
			if err != nil {
				errs <- err
				return
			}
			ids <- ping.ID
		}()
	}
	pingOK := true
	detail := ""
	for i := 0; i < pingRequests; i++ {
		select {
		case err := <-errs:
			pingOK = false
			detail = err.Error()
		case id := <-ids:
			if id != previousID {
				pingOK = false
				detail = fmt.Sprintf("id=%s want=%s", id, previousID)
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	r.replicaCheck(
		0, r.topo.Services[nonIdx].Token, "$SRV.PING."+nonName,
		"concurrent discovery requests observe one current generation",
		pingOK, detail,
	)
	return nil
}
