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

	"github.com/nats-io/nats.go"

	"github.com/chenjpu/chaoslab/internal/model"
)

func (r *Runner) executeClusterNetworkFaults(ctx context.Context) error {
	return r.executeFlowScenario(ctx, "cluster-network-faults", []string{
		"baseline-cross-node-distribution",
		"route-partition-node2",
		"netem-latency-loss-all-nodes",
	}, r.runClusterNetworkFaultsLoad)
}

func dockerExec(container string, args ...string) (string, error) {
	full := append([]string{"exec", container}, args...)
	out, err := exec.Command("docker", full...).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("docker %s: %w: %s", strings.Join(full, " "), err, strings.TrimSpace(string(out)))
	}
	return strings.TrimSpace(string(out)), nil
}

func (r *Runner) netContainerInterface(container string) string {
	out, err := dockerExec(container, "sh", "-c", "ip -o route show default | awk '{print $5}' | head -n1")
	if err == nil && strings.TrimSpace(out) != "" {
		fields := strings.Fields(out)
		if len(fields) > 0 {
			return fields[0]
		}
	}
	return "eth0"
}

type clusterNetworkPartition struct {
	containerID string
	network     string
	aliases     []string
}

// prepareNetworkPartition resolves the NATS node container behind a network
// namespace sidecar, including its Docker network and DNS aliases.
func (r *Runner) prepareNetworkPartition(sidecar string) (clusterNetworkPartition, error) {
	mode, err := exec.Command("docker", "inspect", "-f", "{{.HostConfig.NetworkMode}}", sidecar).Output()
	if err != nil {
		return clusterNetworkPartition{}, fmt.Errorf("inspect network mode of %s: %w", sidecar, err)
	}
	id := strings.TrimSpace(string(mode))
	if !strings.HasPrefix(id, "container:") {
		return clusterNetworkPartition{}, fmt.Errorf("%s is not sharing a NATS container network namespace (mode=%q)", sidecar, id)
	}
	id = strings.TrimPrefix(id, "container:")
	networkOut, err := exec.Command("docker", "inspect", "-f",
		"{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}", id).Output()
	if err != nil {
		return clusterNetworkPartition{}, fmt.Errorf("inspect network of %s: %w", id, err)
	}
	network := strings.TrimSpace(string(networkOut))
	if network == "" {
		return clusterNetworkPartition{}, fmt.Errorf("container %s has no Docker network", id)
	}
	aliasesOut, err := exec.Command("docker", "inspect", "-f",
		"{{range $k,$v := .NetworkSettings.Networks}}{{range $v.Aliases}}{{.}} {{end}}{{end}}", id).Output()
	if err != nil {
		return clusterNetworkPartition{}, fmt.Errorf("inspect aliases of %s: %w", id, err)
	}
	return clusterNetworkPartition{containerID: id, network: network, aliases: strings.Fields(string(aliasesOut))}, nil
}

func (p clusterNetworkPartition) disconnect() error {
	out, err := exec.Command("docker", "network", "disconnect", "-f", p.network, p.containerID).CombinedOutput()
	if err != nil {
		return fmt.Errorf("disconnect %s from %s: %w: %s", p.containerID, p.network, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (p clusterNetworkPartition) reconnect() error {
	args := []string{"network", "connect"}
	seen := make(map[string]bool)
	for _, alias := range p.aliases {
		if alias == "" || seen[alias] {
			continue
		}
		seen[alias] = true
		args = append(args, "--alias", alias)
	}
	args = append(args, p.network, p.containerID)
	out, err := exec.Command("docker", args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("reconnect %s to %s: %w: %s", p.containerID, p.network, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (r *Runner) applyNetem(container, iface string) error {
	_, err := dockerExec(container, "/sbin/tc", "qdisc", "replace", "dev", iface,
		"root", "netem", "delay", "80ms", "10ms", "loss", "2%")
	return err
}

func (r *Runner) clearNetem(container, iface string) {
	_, _ = dockerExec(container, "sh", "-c", "/sbin/tc qdisc del dev "+iface+" root 2>/dev/null || true")
}

func (r *Runner) runClusterNetworkFaultsLoad(ctx context.Context) error {
	if len(r.cfg.ClusterNetContainers) < 2 || len(r.topo.Replica) == 0 {
		return fmt.Errorf("cluster-network-faults needs two network sidecars and a replicated service")
	}
	netContainers := r.cfg.ClusterNetContainers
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

	ok, detail := r.clusterFaultDistribution(0, "baseline", replicatedIdx, primarySide, replicaSide)
	r.clusterCheck(0, replicatedToken, "baseline-distribution",
		"baseline cross-node queue-group distribution", ok, detail)

	ifaces := make([]string, len(netContainers))
	for i, container := range netContainers {
		ifaces[i] = r.netContainerInterface(container)
	}
	defer func() {
		for i, container := range netContainers {
			r.clearNetem(container, ifaces[i])
		}
	}()

	// 1. Node-2 network partition: disconnect the node-2 container from the
	//    Docker network so its routes and client listener are isolated while
	//    node-1 keeps serving. A client pinned to node-1 reaches the primary
	//    subscription; the isolated replica receives no traffic.
	partition, err := r.prepareNetworkPartition(netContainers[1])
	if err != nil {
		return err
	}
	partitioned := false
	defer func() {
		if partitioned {
			_ = partition.reconnect()
		}
	}()
	partitionStart := time.Now().UTC()
	if err := partition.disconnect(); err != nil {
		return err
	}
	partitioned = true
	time.Sleep(300 * time.Millisecond)
	pinned, err := r.newReconnectClient(
		"chaos-cluster-pinned-node1",
		[]string{r.cfg.ClusterURLs[0]},
		[]nats.Option{
			nats.MaxReconnects(-1),
			nats.ReconnectWait(50 * time.Millisecond),
			nats.ReconnectJitter(5*time.Millisecond, 10*time.Millisecond),
		},
	)
	if err != nil {
		_ = partition.reconnect()
		partitioned = false
		return err
	}
	procedure := r.topo.Services[replicatedIdx].Methods[0].Spec.Procedure
	beforePrimary := r.replicaMetricEnded(primarySide, procedure)
	beforeReplica := r.replicaMetricEnded(replicaSide, procedure)
	partitionOK := true
	partitionDetail := ""
	successes := 0
	failures := 0
	for i := 0; i < 4; i++ {
		plan := r.directPlan("load", fmt.Sprintf("route-part-rep-%02d", i), replicatedIdx, 0, 32, 1, 0)
		plan.ClientOverride = pinned.client
		// Stale remote queue-group entries may blackhole some calls until the
		// isolated node's route is declared down; they must fail cleanly rather
		// than hang past the per-call deadline.
		plan.Timeout = 800 * time.Millisecond
		rec := r.executeCall(plan)
		switch rec.Outcome {
		case model.OutcomeOK:
			successes++
		case model.OutcomeError:
			switch rec.ErrorCode {
			case "deadline_exceeded", "unavailable", "data_loss":
				failures++
			default:
				partitionOK = false
				partitionDetail += fmt.Sprintf(" unexpected_call=%s code=%s", rec.ID, rec.ErrorCode)
			}
		default:
			partitionOK = false
			partitionDetail += fmt.Sprintf(" call=%s outcome=%s", rec.ID, rec.Outcome)
		}
	}
	nonPlan := r.directPlan("load", "route-part-non", nonIdx, 0, 32, 1, 0)
	nonPlan.ClientOverride = pinned.client
	nonPlan.Timeout = 2 * time.Second
	nonRec := r.executeCall(nonPlan)
	if nonRec.Outcome != model.OutcomeOK {
		partitionOK = false
		partitionDetail += fmt.Sprintf(" non_call=%s code=%s", nonRec.ID, nonRec.ErrorCode)
	}
	primaryDelta := r.replicaMetricEnded(primarySide, procedure) - beforePrimary
	replicaDelta := r.replicaMetricEnded(replicaSide, procedure) - beforeReplica
	if int(primaryDelta) != successes || replicaDelta != 0 {
		partitionOK = false
		partitionDetail += fmt.Sprintf(" primary_delta=%d replica_delta=%d successes=%d want=%d/0",
			primaryDelta, replicaDelta, successes, successes)
	}
	if partitionDetail == "" {
		partitionDetail = fmt.Sprintf("successes=%d clean_failures=%d primary_delta=%d replica_delta=%d",
			successes, failures, primaryDelta, replicaDelta)
	}
	r.clusterCheck(1, replicatedToken, "route-partition-node2",
		"node-2 network partition isolates replica traffic; non-replicated node-1 calls still succeed and stale queue calls fail cleanly",
		partitionOK, partitionDetail)
	if err := pinned.close(); err != nil {
		return err
	}
	if err := partition.reconnect(); err != nil {
		return err
	}
	partitioned = false
	if err := r.waitConnected(10 * time.Second); err != nil {
		return err
	}
	time.Sleep(200 * time.Millisecond)
	ok, detail = r.clusterFaultDistribution(1, "after-route-partition", replicatedIdx, primarySide, replicaSide)
	r.clusterCheck(1, replicatedToken, "route-partition-recovery",
		"routes reconnect and cross-node queue group resumes after partition removal", ok, detail)
	r.recordReconnectFault("fault-cluster-route-partition-"+netContainers[1], "route-partition", "cluster-route:"+netContainers[1], partitionStart, time.Now().UTC())

	// 2. Netem on every cluster node: 80ms ±10ms delay and 2% loss. A unary
	//    call must stay successful and observe the added latency; removing the
	//    qdisc must restore low latency.
	netemStart := time.Now().UTC()
	for i, container := range netContainers {
		if err := r.applyNetem(container, ifaces[i]); err != nil {
			return err
		}
	}
	time.Sleep(100 * time.Millisecond)
	slowRec := r.executeCall(r.directPlan("load", "netem-unary-slow", 0, 0, 32, 1, 0))
	countIdx := r.reconnectMethodIndex(0, "", model.ShapeServer)
	streamRec := r.executeCall(r.directPlan("load", "netem-stream-slow", 0, countIdx, 32, 4, 32))
	slowOK := slowRec.Outcome == model.OutcomeOK && slowRec.DurationMS >= 100
	streamOK := streamRec.Outcome == model.OutcomeOK
	r.clusterCheck(2, "connectnats", "netem-latency-loss-all-nodes",
		"calls succeed under cluster netem delay/loss and observe added latency",
		slowOK && streamOK,
		fmt.Sprintf("unary_ms=%.1f unary_ok=%t stream_ms=%.1f stream_ok=%t",
			slowRec.DurationMS, slowRec.Outcome == model.OutcomeOK, streamRec.DurationMS, streamRec.Outcome == model.OutcomeOK))
	for i, container := range netContainers {
		r.clearNetem(container, ifaces[i])
	}
	time.Sleep(100 * time.Millisecond)
	fastRec := r.executeCall(r.directPlan("load", "netem-unary-fast", 0, 0, 32, 1, 0))
	fastOK := fastRec.Outcome == model.OutcomeOK && fastRec.DurationMS < 80
	r.clusterCheck(2, "connectnats", "netem-recovery",
		"removing netem restores low-latency calls", fastOK,
		fmt.Sprintf("unary_ms=%.1f ok=%t", fastRec.DurationMS, fastRec.Outcome == model.OutcomeOK))
	r.recordReconnectFault("fault-cluster-netem", "proxy-delay", "cluster:netem", netemStart, time.Now().UTC())
	return nil
}
