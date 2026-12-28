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
	"os"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go"

	"github.com/chenjpu/chaoslab/internal/model"
)

func (r *Runner) executeClusterReload(ctx context.Context) error {
	return r.executeFlowScenario(ctx, "cluster-reload", []string{
		"baseline-max-payload",
		"reload-lower-max-payload-rejects-oversized",
		"reload-restore-accepts-oversized",
	}, r.runClusterReloadLoad)
}

func (r *Runner) reloadLogContains(container, want string, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		logs, err := r.dockerContainerLogs(container)
		if err == nil && strings.Contains(logs, want) {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (r *Runner) reloadCall(client *connect.Client, id string, payload int, timeout time.Duration) model.CallRecord {
	plan := r.directPlan("load", id, 0, 0, payload, 1, 0)
	plan.ClientOverride = client
	plan.Timeout = timeout
	return r.executeCall(plan)
}

func (r *Runner) runClusterReloadLoad(ctx context.Context) error {
	if len(r.cfg.ClusterConfigs) < 2 || len(r.cfg.ClusterContainers) < 2 {
		return fmt.Errorf("cluster-reload needs at least two configs and containers")
	}
	container := r.cfg.ClusterContainers[0]
	configPath := r.cfg.ClusterConfigs[0]
	original, err := os.ReadFile(configPath)
	if err != nil {
		return fmt.Errorf("read %s: %w", configPath, err)
	}
	modified := false
	defer func() {
		if !modified {
			return
		}
		_ = os.WriteFile(configPath, original, 0o644)
		_ = r.dockerContainerSignal(container, "HUP")
	}()

	pinned, err := r.newReconnectClient(
		"chaos-cluster-reload-client",
		[]string{r.cfg.ClusterURLs[0]},
		[]nats.Option{
			nats.MaxReconnects(-1),
			nats.ReconnectWait(50 * time.Millisecond),
			nats.ReconnectJitter(5*time.Millisecond, 10*time.Millisecond),
		},
	)
	if err != nil {
		return err
	}
	defer func() { _ = pinned.close() }()

	const oversized = 96 << 10
	baseRec := r.reloadCall(pinned.client, "reload-baseline-oversized", oversized, 3*time.Second)
	r.clusterCheck(0, "connectnats", "baseline-max-payload",
		"default max_payload accepts a 96 KiB request before reload",
		baseRec.Outcome == model.OutcomeOK,
		fmt.Sprintf("outcome=%s code=%s error=%s", baseRec.Outcome, baseRec.ErrorCode, baseRec.ErrorMessage))

	reloadStart := time.Now().UTC()
	updated := append(append([]byte(nil), original...), []byte("\nmax_payload: 65536\n")...)
	if err := os.WriteFile(configPath, updated, 0o644); err != nil {
		return fmt.Errorf("write %s: %w", configPath, err)
	}
	modified = true
	if err := r.dockerContainerSignal(container, "HUP"); err != nil {
		return err
	}
	reloaded := r.reloadLogContains(container, "max_payload = 65536", 3*time.Second)
	smallRec := r.reloadCall(pinned.client, "reload-small-call", 32, 2*time.Second)
	overRec := r.reloadCall(pinned.client, "reload-rejected-oversized", oversized, 2*time.Second)
	rejectedOK := overRec.Outcome == model.OutcomeError &&
		(overRec.ErrorCode == "resource_exhausted" || overRec.ErrorCode == "unavailable" ||
			overRec.ErrorCode == "deadline_exceeded" || overRec.ErrorCode == "data_loss")
	r.clusterCheck(1, "connectnats", "reload-lower-max-payload",
		"SIGHUP reload lowers max_payload, small calls succeed and oversized calls are rejected",
		reloaded && smallRec.Outcome == model.OutcomeOK && rejectedOK,
		fmt.Sprintf("reloaded=%t small_outcome=%s small_code=%s over_outcome=%s over_code=%s over_error=%s",
			reloaded, smallRec.Outcome, smallRec.ErrorCode, overRec.Outcome, overRec.ErrorCode, overRec.ErrorMessage))

	if err := os.WriteFile(configPath, original, 0o644); err != nil {
		return fmt.Errorf("restore %s: %w", configPath, err)
	}
	modified = false
	if err := r.dockerContainerSignal(container, "HUP"); err != nil {
		return err
	}
	time.Sleep(400 * time.Millisecond)
	fresh, err := r.newReconnectClient(
		"chaos-cluster-reload-restored",
		[]string{r.cfg.ClusterURLs[0]},
		[]nats.Option{
			nats.MaxReconnects(-1),
			nats.ReconnectWait(50 * time.Millisecond),
			nats.ReconnectJitter(5*time.Millisecond, 10*time.Millisecond),
		},
	)
	if err != nil {
		return err
	}
	restoredRec := r.reloadCall(fresh.client, "reload-restored-oversized", oversized, 3*time.Second)
	if err := fresh.close(); err != nil {
		return err
	}
	r.clusterCheck(2, "connectnats", "reload-restore-max-payload",
		"SIGHUP restore accepts the 96 KiB request again",
		restoredRec.Outcome == model.OutcomeOK,
		fmt.Sprintf("outcome=%s code=%s error=%s", restoredRec.Outcome, restoredRec.ErrorCode, restoredRec.ErrorMessage))
	r.recordReconnectFault("fault-cluster-reload-"+container, "max-payload", "cluster:"+container, reloadStart, time.Now().UTC())
	return nil
}
