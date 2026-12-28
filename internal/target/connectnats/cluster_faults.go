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
	"os/exec"
	"strings"
	"time"

	"github.com/chenjpu/chaoslab/internal/model"
)

func (r *Runner) executeClusterFaults(ctx context.Context) error {
	return r.executeFlowScenario(ctx, "cluster-faults", []string{
		"baseline-cross-node-distribution",
		"replica-node-kill",
		"replica-node-graceful-stop",
		"replica-node-lame-duck",
		"primary-node-stop-failover",
	}, r.runClusterFaultsLoad)
}

func (r *Runner) dockerContainerLogs(container string) (string, error) {
	out, err := exec.Command("docker", "logs", container).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("docker logs %s: %w: %s", container, err, strings.TrimSpace(string(out)))
	}
	return string(out), nil
}

func (r *Runner) dockerContainerSignal(container, signal string) error {
	out, err := exec.Command("docker", "kill", "--signal="+signal, container).CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker kill --signal=%s %s: %w: %s", signal, container, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (r *Runner) dockerContainerAction(container, action string) error {
	var args []string
	switch action {
	case "kill":
		args = []string{"kill", container}
	case "stop":
		args = []string{"stop", "-t", "2", container}
	case "start":
		args = []string{"start", container}
	default:
		return fmt.Errorf("unknown docker action %q", action)
	}
	out, err := exec.Command("docker", args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (r *Runner) waitContainerRunning(container string, want bool, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		out, err := exec.Command("docker", "inspect", "-f", "{{.State.Running}}", container).Output()
		if err == nil && strings.TrimSpace(string(out)) == fmt.Sprint(want) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("container %s running=%t not reached within %v", container, want, timeout)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (r *Runner) clusterFaultUnaryCalls(round int, label string, svcIdx, count int, expectedCode string) (bool, string) {
	for i := 0; i < count; i++ {
		plan := r.directPlan("load", fmt.Sprintf("cfault-r%d-%s-%02d", round, label, i), svcIdx, 0, 32, 1, 0)
		plan.ExpectedCode = expectedCode
		rec := r.executeCall(plan)
		if expectedCode == "" {
			if rec.Outcome != model.OutcomeOK {
				return false, fmt.Sprintf("call=%s code=%s error=%s", rec.ID, rec.ErrorCode, rec.ErrorMessage)
			}
			continue
		}
		if rec.Outcome != model.OutcomeError || rec.ErrorCode != expectedCode {
			return false, fmt.Sprintf("call=%s outcome=%s code=%s want error %s", rec.ID, rec.Outcome, rec.ErrorCode, expectedCode)
		}
	}
	return true, ""
}

func (r *Runner) clusterFaultDistribution(round int, label string, replicatedIdx int, primarySide, replicaSide string) (bool, string) {
	procedure := r.topo.Services[replicatedIdx].Methods[0].Spec.Procedure
	deadline := time.Now().Add(3 * time.Second)
	var detail string
	for {
		beforePrimary := r.replicaMetricEnded(primarySide, procedure)
		beforeReplica := r.replicaMetricEnded(replicaSide, procedure)
		callsOK, callDetail := r.clusterFaultUnaryCalls(round, label+"-dist", replicatedIdx, 16, "")
		primaryDelta := r.replicaMetricEnded(primarySide, procedure) - beforePrimary
		replicaDelta := r.replicaMetricEnded(replicaSide, procedure) - beforeReplica
		if callsOK && primaryDelta > 0 && replicaDelta > 0 {
			return true, fmt.Sprintf("primary_delta=%d replica_delta=%d", primaryDelta, replicaDelta)
		}
		detail = fmt.Sprintf("calls_ok=%t primary_delta=%d replica_delta=%d %s", callsOK, primaryDelta, replicaDelta, callDetail)
		if time.Now().After(deadline) {
			return false, detail
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (r *Runner) runClusterFaultsLoad(ctx context.Context) error {
	if len(r.cfg.ClusterContainers) < 2 || len(r.topo.Replica) == 0 {
		return fmt.Errorf("cluster-faults needs two containers and a replicated service")
	}
	primaryContainer := r.cfg.ClusterContainers[0]
	replicaContainer := r.cfg.ClusterContainers[1]
	replicatedIdx := r.topo.Replica[0]
	nonIdx := 0
	primary := r.currentMount(mountPrimary)
	replica := r.currentMount(mountReplica)
	if primary == nil || replica == nil {
		return fmt.Errorf("primary and replica mounts must both be running")
	}
	primarySide := primary.side
	replicaSide := replica.side
	replicatedToken := r.topo.Services[replicatedIdx].Token

	// Baseline: cross-node queue-group distribution works before any fault.
	ok, detail := r.clusterFaultDistribution(0, "baseline", replicatedIdx, primarySide, replicaSide)
	r.clusterCheck(0, replicatedToken, "baseline-distribution",
		"baseline cross-node queue-group distribution", ok, detail)

	// 1. SIGKILL the replica node (container kill), verify primary serves, then
	//    restart and wait for the replica mount to rejoin the queue group.
	if err := ctx.Err(); err != nil {
		return err
	}
	start := time.Now().UTC()
	if err := r.dockerContainerAction(replicaContainer, "kill"); err != nil {
		return err
	}
	if err := r.waitContainerRunning(replicaContainer, false, 5*time.Second); err != nil {
		return err
	}
	surviveOK, surviveDetail := r.clusterFaultUnaryCalls(1, "kill-replica-primary", replicatedIdx, 8, "")
	surviveOK2, surviveDetail2 := r.clusterFaultUnaryCalls(1, "kill-non-primary", nonIdx, 2, "")
	r.clusterCheck(1, replicatedToken, "replica-node-kill",
		"primary node serves replicated and non-replicated calls while replica node is killed",
		surviveOK && surviveOK2, surviveDetail+surviveDetail2)
	if err := r.dockerContainerAction(replicaContainer, "start"); err != nil {
		return err
	}
	if err := r.waitContainerRunning(replicaContainer, true, 10*time.Second); err != nil {
		return err
	}
	if err := r.waitConnected(10 * time.Second); err != nil {
		return err
	}
	time.Sleep(200 * time.Millisecond)
	ok, detail = r.clusterFaultDistribution(1, "after-kill-restart", replicatedIdx, primarySide, replicaSide)
	r.clusterCheck(1, replicatedToken, "replica-node-kill-recovery",
		"replica mount rejoins queue group after killed node restarts", ok, detail)
	r.recordReconnectFault("fault-cluster-kill-"+replicaContainer, "nats-kill", "cluster:"+replicaContainer, start, time.Now().UTC())

	// 2. Graceful docker stop of the replica node (SIGTERM / graceful nats-stop).
	start = time.Now().UTC()
	if err := r.dockerContainerAction(replicaContainer, "stop"); err != nil {
		return err
	}
	if err := r.waitContainerRunning(replicaContainer, false, 10*time.Second); err != nil {
		return err
	}
	surviveOK, surviveDetail = r.clusterFaultUnaryCalls(2, "stop-replica-primary", replicatedIdx, 8, "")
	r.clusterCheck(2, replicatedToken, "replica-node-graceful-stop",
		"primary node serves calls while replica node is gracefully stopped", surviveOK, surviveDetail)
	if err := r.dockerContainerAction(replicaContainer, "start"); err != nil {
		return err
	}
	if err := r.waitContainerRunning(replicaContainer, true, 10*time.Second); err != nil {
		return err
	}
	if err := r.waitConnected(10 * time.Second); err != nil {
		return err
	}
	time.Sleep(200 * time.Millisecond)
	ok, detail = r.clusterFaultDistribution(2, "after-stop-restart", replicatedIdx, primarySide, replicaSide)
	r.clusterCheck(2, replicatedToken, "replica-node-graceful-stop-recovery",
		"replica mount rejoins queue group after graceful stop restart", ok, detail)
	r.recordReconnectFault("fault-cluster-stop-"+replicaContainer, "nats-stop", "cluster:"+replicaContainer, start, time.Now().UTC())

	// 3. Lame-duck the replica node with SIGUSR2: the server must log lame-duck
	//    entry and stop, the primary keeps serving, and restarting rejoins the
	//    queue group.
	start = time.Now().UTC()
	if err := r.dockerContainerSignal(replicaContainer, "USR2"); err != nil {
		return err
	}
	if err := r.waitContainerRunning(replicaContainer, false, 10*time.Second); err != nil {
		return err
	}
	logs, err := r.dockerContainerLogs(replicaContainer)
	if err != nil {
		return err
	}
	lameLogOK := strings.Contains(logs, "Entering lame duck mode")
	lameReplicaOK, lameReplicaDetail := r.clusterFaultUnaryCalls(3, "lame-replica-primary", replicatedIdx, 8, "")
	lameNonOK, lameNonDetail := r.clusterFaultUnaryCalls(3, "lame-non-primary", nonIdx, 2, "")
	r.clusterCheck(3, replicatedToken, "replica-node-lame-duck",
		"lame-duck signal logs entry and primary serves while replica exits",
		lameLogOK && lameReplicaOK && lameNonOK,
		fmt.Sprintf("log_ok=%t %s%s", lameLogOK, lameReplicaDetail, lameNonDetail))
	if err := r.dockerContainerAction(replicaContainer, "start"); err != nil {
		return err
	}
	if err := r.waitContainerRunning(replicaContainer, true, 10*time.Second); err != nil {
		return err
	}
	if err := r.waitConnected(10 * time.Second); err != nil {
		return err
	}
	time.Sleep(200 * time.Millisecond)
	ok, detail = r.clusterFaultDistribution(3, "after-lame-duck-restart", replicatedIdx, primarySide, replicaSide)
	r.clusterCheck(3, replicatedToken, "replica-node-lame-duck-recovery",
		"replica mount rejoins queue group after lame-duck restart", ok, detail)
	r.recordReconnectFault("fault-cluster-lame-duck-"+replicaContainer, "nats-stop", "cluster:"+replicaContainer, start, time.Now().UTC())

	// 4. Gracefully stop the primary node: non-replicated calls must be
	//    unavailable, replicated calls must fail over to the replica node, and
	//    restarting the primary must restore routing and micro discovery.
	start = time.Now().UTC()
	if err := r.dockerContainerAction(primaryContainer, "stop"); err != nil {
		return err
	}
	if err := r.waitContainerRunning(primaryContainer, false, 10*time.Second); err != nil {
		return err
	}
	downReplicaOK, downReplicaDetail := r.clusterFaultUnaryCalls(4, "down-replica", replicatedIdx, 8, "")
	downNonOK, downNonDetail := r.clusterFaultUnaryCalls(4, "down-non", nonIdx, 3, "unavailable")
	r.clusterCheck(4, replicatedToken, "primary-node-down-failover",
		"replicated calls fail over to replica while primary node is stopped",
		downReplicaOK && downNonOK, downReplicaDetail+downNonDetail)
	if err := r.dockerContainerAction(primaryContainer, "start"); err != nil {
		return err
	}
	if err := r.waitContainerRunning(primaryContainer, true, 10*time.Second); err != nil {
		return err
	}
	if err := r.waitConnected(10 * time.Second); err != nil {
		return err
	}
	time.Sleep(200 * time.Millisecond)
	upOK, upDetail := r.clusterFaultUnaryCalls(4, "up-non", nonIdx, 3, "")
	ok, detail = r.clusterFaultDistribution(4, "after-primary-restart", replicatedIdx, primarySide, replicaSide)
	r.clusterCheck(4, replicatedToken, "primary-node-stop-recovery",
		"primary node restart restores routing and cross-node queue group",
		upOK && ok, upDetail+detail)
	r.recordReconnectFault("fault-cluster-stop-"+primaryContainer, "nats-stop", "cluster:"+primaryContainer, start, time.Now().UTC())
	return nil
}
