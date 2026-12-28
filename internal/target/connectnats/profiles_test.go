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
	"testing"
	"time"

	"github.com/chenjpu/chaoslab/internal/model"
)

func TestResolveConfigDefaultsAndValidation(t *testing.T) {
	cfg, err := ResolveConfig(model.Config{Scenario: "smoke", Seed: 1})
	if err != nil {
		t.Fatalf("smoke defaults: %v", err)
	}
	if cfg.Duration != 20*time.Second || cfg.Workers != 6 || cfg.Services != 5 ||
		cfg.DrainWindow != 5*time.Second || cfg.ConnectionDrainWindow != 10*time.Second {
		t.Fatalf("unexpected smoke defaults: %+v", cfg)
	}
	if len(cfg.FaultSet) == 0 {
		t.Fatal("smoke default faults are empty")
	}

	cfg, err = ResolveConfig(model.Config{Scenario: "light", Seed: 2, FaultSet: []string{}})
	if err != nil {
		t.Fatalf("light explicit no faults: %v", err)
	}
	if len(cfg.FaultSet) != 0 {
		t.Fatalf("explicit empty faults changed to %v", cfg.FaultSet)
	}
	if cfg.Workers < 5 || cfg.Workers > 20 {
		t.Fatalf("light workers %d out of 5..20", cfg.Workers)
	}
	if cfg.Services < 5 || cfg.Services > 10 {
		t.Fatalf("light services %d out of 5..10", cfg.Services)
	}

	cfg, err = ResolveConfig(model.Config{Scenario: "heavy", Seed: 3})
	if err != nil {
		t.Fatalf("heavy defaults: %v", err)
	}
	if cfg.Duration != 5*time.Minute || cfg.Workers < 64 || cfg.Workers > 256 {
		t.Fatalf("unexpected heavy defaults: %+v", cfg)
	}

	cfg, err = ResolveConfig(model.Config{Scenario: "opening-cancel", Seed: 1})
	if err != nil {
		t.Fatalf("opening-cancel defaults: %v", err)
	}
	if cfg.Duration != 10*time.Second || cfg.Workers != 8 || cfg.Services != 5 ||
		cfg.CallTimeout != 8*time.Second || cfg.Settle != time.Second || len(cfg.FaultSet) != 0 {
		t.Fatalf("unexpected opening-cancel defaults: %+v", cfg)
	}
	if cfg, err = ResolveConfig(model.Config{Scenario: "opening-cancel", Seed: 1, FaultSet: []string{}}); err != nil {
		t.Fatalf("opening-cancel --faults none: %v", err)
	}

	cfg, err = ResolveConfig(model.Config{Scenario: "late-frame", Seed: 1})
	if err != nil {
		t.Fatalf("late-frame defaults: %v", err)
	}
	if cfg.Duration != 10*time.Second || cfg.Workers != 5 || cfg.Services != 5 ||
		cfg.CallTimeout != 8*time.Second || cfg.Settle != time.Second || len(cfg.FaultSet) != 0 {
		t.Fatalf("unexpected late-frame defaults: %+v", cfg)
	}
	if cfg, err = ResolveConfig(model.Config{Scenario: "late-frame", Seed: 1, FaultSet: []string{}}); err != nil {
		t.Fatalf("late-frame --faults none: %v", err)
	}

	for _, tc := range []struct {
		name     string
		workers  int
		services int
		duration time.Duration
	}{
		{name: "credit-stall", workers: 4, services: 5, duration: 8 * time.Second},
		{name: "slow-consumer", workers: 2, services: 5, duration: 8 * time.Second},
		{name: "restart-opening", workers: 4, services: 5, duration: 10 * time.Second},
		{name: "cancel-loss", workers: 4, services: 5, duration: 8 * time.Second},
		{name: "callback-panic", workers: 2, services: 5, duration: 10 * time.Second},
		{name: "protocol-adversarial", workers: 2, services: 8, duration: 10 * time.Second},
		{name: "resource-limits", workers: 2, services: 5, duration: 10 * time.Second},
		{name: "replica-failover", workers: 1, services: 5, duration: 10 * time.Second},
		{name: "reconnect-patterns", workers: 1, services: 5, duration: 10 * time.Second},
		{name: "burst", workers: 2, services: 5, duration: 10 * time.Second},
		{name: "compound-faults", workers: 2, services: 5, duration: 10 * time.Second},
	} {
		cfg, err = ResolveConfig(model.Config{Scenario: tc.name, Seed: 1})
		if err != nil {
			t.Fatalf("%s defaults: %v", tc.name, err)
		}
		if cfg.Duration != tc.duration || cfg.Workers != tc.workers || cfg.Services != tc.services ||
			cfg.CallTimeout != 8*time.Second || cfg.Settle != time.Second || len(cfg.FaultSet) != 0 {
			t.Fatalf("unexpected %s defaults: %+v", tc.name, cfg)
		}
		if _, err = ResolveConfig(model.Config{Scenario: tc.name, Seed: 1, FaultSet: []string{}}); err != nil {
			t.Fatalf("%s --faults none: %v", tc.name, err)
		}
	}

	clusterCfg, err := ResolveConfig(model.Config{
		Scenario:    "cluster-smoke",
		Seed:        1,
		ClusterURLs: []string{"nats://127.0.0.1:4222", "nats://127.0.0.1:4223"},
	})
	if err != nil {
		t.Fatalf("cluster-smoke defaults: %v", err)
	}
	if clusterCfg.Duration != 10*time.Second || clusterCfg.Workers != 1 || clusterCfg.Services != 5 ||
		clusterCfg.CallTimeout != 8*time.Second || clusterCfg.Settle != time.Second || len(clusterCfg.FaultSet) != 0 {
		t.Fatalf("unexpected cluster-smoke defaults: %+v", clusterCfg)
	}
	clusterFaultCfg, err := ResolveConfig(model.Config{
		Scenario:          "cluster-faults",
		Seed:              1,
		ClusterURLs:       []string{"nats://127.0.0.1:14222", "nats://127.0.0.1:14223", "nats://127.0.0.1:14224"},
		ClusterContainers: []string{"chaoslab-nats-1", "chaoslab-nats-2", "chaoslab-nats-3"},
	})
	if err != nil {
		t.Fatalf("cluster-faults defaults: %v", err)
	}
	if clusterFaultCfg.Duration != 10*time.Second || clusterFaultCfg.Workers != 1 || clusterFaultCfg.Services != 5 ||
		clusterFaultCfg.CallTimeout != 8*time.Second || clusterFaultCfg.Settle != time.Second || len(clusterFaultCfg.FaultSet) != 0 {
		t.Fatalf("unexpected cluster-faults defaults: %+v", clusterFaultCfg)
	}
	networkCfg, err := ResolveConfig(model.Config{
		Scenario:             "cluster-network-faults",
		Seed:                 1,
		ClusterURLs:          []string{"nats://127.0.0.1:14222", "nats://127.0.0.1:14223", "nats://127.0.0.1:14224"},
		ClusterNetContainers: []string{"chaoslab-net-1", "chaoslab-net-2", "chaoslab-net-3"},
	})
	if err != nil {
		t.Fatalf("cluster-network-faults defaults: %v", err)
	}
	if networkCfg.Duration != 10*time.Second || networkCfg.Workers != 1 || networkCfg.Services != 5 ||
		networkCfg.CallTimeout != 8*time.Second || networkCfg.Settle != time.Second || len(networkCfg.FaultSet) != 0 {
		t.Fatalf("unexpected cluster-network-faults defaults: %+v", networkCfg)
	}
	tlsGatewayCfg, err := ResolveConfig(model.Config{
		Scenario: "cluster-tls-gateway",
		Seed:     1,
		ClusterURLs: []string{
			"tls://127.0.0.1:44222", "tls://127.0.0.1:44223",
			"tls://127.0.0.1:44224", "tls://127.0.0.1:44225",
		},
		ClusterCA:   "deploy/docker/certs/ca.crt",
		ClusterCert: "deploy/docker/certs/client.crt",
		ClusterKey:  "deploy/docker/certs/client.key",
	})
	if err != nil {
		t.Fatalf("cluster-tls-gateway defaults: %v", err)
	}
	if tlsGatewayCfg.Duration != 10*time.Second || tlsGatewayCfg.Workers != 1 || tlsGatewayCfg.Services != 5 ||
		tlsGatewayCfg.CallTimeout != 8*time.Second || tlsGatewayCfg.Settle != time.Second || len(tlsGatewayCfg.FaultSet) != 0 {
		t.Fatalf("unexpected cluster-tls-gateway defaults: %+v", tlsGatewayCfg)
	}
	certRotationCfg, err := ResolveConfig(model.Config{
		Scenario: "cluster-cert-rotation",
		Seed:     1,
		ClusterURLs: []string{
			"tls://127.0.0.1:44222", "tls://127.0.0.1:44223",
			"tls://127.0.0.1:44224", "tls://127.0.0.1:44225",
		},
		ClusterCA:         "deploy/docker/certs/ca.crt",
		ClusterCert:       "deploy/docker/certs/client.crt",
		ClusterKey:        "deploy/docker/certs/client.key",
		ClusterContainers: []string{"a1", "a2", "b1", "b2"},
	})
	if err != nil {
		t.Fatalf("cluster-cert-rotation defaults: %v", err)
	}
	if certRotationCfg.Duration != 10*time.Second || certRotationCfg.Workers != 1 || certRotationCfg.Services != 5 ||
		certRotationCfg.CallTimeout != 8*time.Second || certRotationCfg.Settle != time.Second || len(certRotationCfg.FaultSet) != 0 {
		t.Fatalf("unexpected cluster-cert-rotation defaults: %+v", certRotationCfg)
	}

	for _, tc := range []struct {
		name string
		cfg  model.Config
	}{
		{"unknown scenario", model.Config{Scenario: "nope"}},
		{"short duration", model.Config{Scenario: "smoke", Duration: time.Second}},
		{"short drain window", model.Config{Scenario: "smoke", DrainWindow: 10 * time.Millisecond}},
		{"short connection drain window", model.Config{Scenario: "smoke", ConnectionDrainWindow: 10 * time.Millisecond}},
		{"bad service count", model.Config{Scenario: "smoke", Services: 4}},
		{"unknown fault", model.Config{Scenario: "smoke", FaultSet: []string{"proxy-delay", "meteor"}}},
		{"invalid frame fault", model.Config{Scenario: "smoke", FrameFaults: []string{"action=drop,meteor=1"}}},
		{"opening-cancel extra faults", model.Config{Scenario: "opening-cancel", FaultSet: []string{"proxy-delay"}}},
		{"opening-cancel extra frame faults", model.Config{Scenario: "opening-cancel", FrameFaults: []string{"action=drop"}}},
		{"late-frame extra faults", model.Config{Scenario: "late-frame", FaultSet: []string{"proxy-delay"}}},
		{"late-frame extra frame faults", model.Config{Scenario: "late-frame", FrameFaults: []string{"action=drop"}}},
		{"credit-stall extra faults", model.Config{Scenario: "credit-stall", FaultSet: []string{"proxy-delay"}}},
		{"credit-stall extra frame faults", model.Config{Scenario: "credit-stall", FrameFaults: []string{"action=drop"}}},
		{"slow-consumer extra faults", model.Config{Scenario: "slow-consumer", FaultSet: []string{"proxy-delay"}}},
		{"slow-consumer extra frame faults", model.Config{Scenario: "slow-consumer", FrameFaults: []string{"action=drop"}}},
		{"restart-opening extra faults", model.Config{Scenario: "restart-opening", FaultSet: []string{"proxy-delay"}}},
		{"restart-opening extra frame faults", model.Config{Scenario: "restart-opening", FrameFaults: []string{"action=drop"}}},
		{"cancel-loss extra faults", model.Config{Scenario: "cancel-loss", FaultSet: []string{"proxy-delay"}}},
		{"cancel-loss extra frame faults", model.Config{Scenario: "cancel-loss", FrameFaults: []string{"action=drop"}}},
		{"callback-panic extra faults", model.Config{Scenario: "callback-panic", FaultSet: []string{"proxy-delay"}}},
		{"callback-panic extra frame faults", model.Config{Scenario: "callback-panic", FrameFaults: []string{"action=drop"}}},
		{"protocol-adversarial extra faults", model.Config{Scenario: "protocol-adversarial", FaultSet: []string{"proxy-delay"}}},
		{"protocol-adversarial extra frame faults", model.Config{Scenario: "protocol-adversarial", FrameFaults: []string{"action=drop"}}},
		{"resource-limits extra faults", model.Config{Scenario: "resource-limits", FaultSet: []string{"proxy-delay"}}},
		{"resource-limits extra frame faults", model.Config{Scenario: "resource-limits", FrameFaults: []string{"action=drop"}}},
		{"replica-failover extra faults", model.Config{Scenario: "replica-failover", FaultSet: []string{"proxy-delay"}}},
		{"replica-failover extra frame faults", model.Config{Scenario: "replica-failover", FrameFaults: []string{"action=drop"}}},
		{"reconnect-patterns extra faults", model.Config{Scenario: "reconnect-patterns", FaultSet: []string{"proxy-delay"}}},
		{"reconnect-patterns extra frame faults", model.Config{Scenario: "reconnect-patterns", FrameFaults: []string{"action=drop"}}},
		{"burst extra faults", model.Config{Scenario: "burst", FaultSet: []string{"proxy-delay"}}},
		{"burst extra frame faults", model.Config{Scenario: "burst", FrameFaults: []string{"action=drop"}}},
		{"compound-faults extra faults", model.Config{Scenario: "compound-faults", FaultSet: []string{"proxy-delay"}}},
		{"compound-faults extra frame faults", model.Config{Scenario: "compound-faults", FrameFaults: []string{"action=drop"}}},
		{"cluster-smoke missing urls", model.Config{Scenario: "cluster-smoke"}},
		{"cluster-smoke extra faults", model.Config{Scenario: "cluster-smoke", ClusterURLs: []string{"nats://127.0.0.1:4222"}, FaultSet: []string{"proxy-delay"}}},
		{"cluster-smoke extra frame faults", model.Config{Scenario: "cluster-smoke", ClusterURLs: []string{"nats://127.0.0.1:4222"}, FrameFaults: []string{"action=drop"}}},
		{"cluster-smoke containers", model.Config{Scenario: "cluster-smoke", ClusterURLs: []string{"nats://127.0.0.1:4222"}, ClusterContainers: []string{"c1"}}},
		{"cluster-faults missing containers", model.Config{Scenario: "cluster-faults", ClusterURLs: []string{"nats://127.0.0.1:4222", "nats://127.0.0.1:4223"}}},
		{"cluster-faults length mismatch", model.Config{Scenario: "cluster-faults", ClusterURLs: []string{"nats://127.0.0.1:4222", "nats://127.0.0.1:4223"}, ClusterContainers: []string{"c1"}}},
		{"cluster-faults extra faults", model.Config{Scenario: "cluster-faults", ClusterURLs: []string{"nats://127.0.0.1:4222", "nats://127.0.0.1:4223"}, ClusterContainers: []string{"c1", "c2"}, FaultSet: []string{"proxy-delay"}}},
		{"cluster-reload missing containers", model.Config{Scenario: "cluster-reload", ClusterURLs: []string{"nats://127.0.0.1:4222", "nats://127.0.0.1:4223"}, ClusterConfigs: []string{"a", "b"}}},
		{"cluster-reload missing configs", model.Config{Scenario: "cluster-reload", ClusterURLs: []string{"nats://127.0.0.1:4222", "nats://127.0.0.1:4223"}, ClusterContainers: []string{"c1", "c2"}}},
		{"cluster-reload configs length", model.Config{Scenario: "cluster-reload", ClusterURLs: []string{"nats://127.0.0.1:4222", "nats://127.0.0.1:4223"}, ClusterContainers: []string{"c1", "c2"}, ClusterConfigs: []string{"a"}}},
		{"cluster-smoke configs", model.Config{Scenario: "cluster-smoke", ClusterURLs: []string{"nats://127.0.0.1:4222"}, ClusterConfigs: []string{"a"}}},
		{"cluster-auth missing containers", model.Config{Scenario: "cluster-auth", ClusterURLs: []string{"nats://127.0.0.1:4222", "nats://127.0.0.1:4223"}, ClusterConfigs: []string{"a", "b"}}},
		{"cluster-auth missing configs", model.Config{Scenario: "cluster-auth", ClusterURLs: []string{"nats://127.0.0.1:4222", "nats://127.0.0.1:4223"}, ClusterContainers: []string{"c1", "c2"}}},
		{"cluster-reload container + config ok wrong net", model.Config{Scenario: "cluster-reload", ClusterURLs: []string{"nats://127.0.0.1:4222"}, ClusterNetContainers: []string{"n1"}}},
		{"cluster-network-faults missing net containers", model.Config{Scenario: "cluster-network-faults", ClusterURLs: []string{"nats://127.0.0.1:4222", "nats://127.0.0.1:4223"}}},
		{"cluster-network-faults length mismatch", model.Config{Scenario: "cluster-network-faults", ClusterURLs: []string{"nats://127.0.0.1:4222", "nats://127.0.0.1:4223"}, ClusterNetContainers: []string{"n1"}}},
		{"cluster-network-faults containers arg", model.Config{Scenario: "cluster-network-faults", ClusterURLs: []string{"nats://127.0.0.1:4222", "nats://127.0.0.1:4223"}, ClusterNetContainers: []string{"n1", "n2"}, ClusterContainers: []string{"c1", "c2"}}},
		{"cluster-smoke net containers", model.Config{Scenario: "cluster-smoke", ClusterURLs: []string{"nats://127.0.0.1:4222"}, ClusterNetContainers: []string{"n1"}}},
		{"cluster-tls-gateway missing ca", model.Config{Scenario: "cluster-tls-gateway", ClusterURLs: []string{"tls://127.0.0.1:1", "tls://127.0.0.1:2", "tls://127.0.0.1:3", "tls://127.0.0.1:4"}, ClusterCert: "c", ClusterKey: "k"}},
		{"cluster-tls-gateway missing client cert", model.Config{Scenario: "cluster-tls-gateway", ClusterURLs: []string{"tls://127.0.0.1:1", "tls://127.0.0.1:2", "tls://127.0.0.1:3", "tls://127.0.0.1:4"}, ClusterCA: "ca", ClusterKey: "k"}},
		{"cluster-tls-gateway missing client key", model.Config{Scenario: "cluster-tls-gateway", ClusterURLs: []string{"tls://127.0.0.1:1", "tls://127.0.0.1:2", "tls://127.0.0.1:3", "tls://127.0.0.1:4"}, ClusterCA: "ca", ClusterCert: "c"}},
		{"cluster-tls-gateway too few urls", model.Config{Scenario: "cluster-tls-gateway", ClusterURLs: []string{"tls://127.0.0.1:1", "tls://127.0.0.1:2", "tls://127.0.0.1:3"}, ClusterCA: "ca", ClusterCert: "c", ClusterKey: "k"}},
		{"cluster-tls-gateway extra faults", model.Config{Scenario: "cluster-tls-gateway", ClusterURLs: []string{"tls://127.0.0.1:1", "tls://127.0.0.1:2", "tls://127.0.0.1:3", "tls://127.0.0.1:4"}, ClusterCA: "ca", ClusterCert: "c", ClusterKey: "k", FaultSet: []string{"proxy-delay"}}},
		{"cluster-tls-leaf client cert arg", model.Config{Scenario: "cluster-tls-leaf", ClusterURLs: []string{"tls://127.0.0.1:1", "tls://127.0.0.1:2", "tls://127.0.0.1:3", "tls://127.0.0.1:4"}, ClusterCA: "ca", ClusterCert: "c", ClusterKey: "k"}},
		{"cluster-cert-rotation missing client key", model.Config{Scenario: "cluster-cert-rotation", ClusterURLs: []string{"tls://127.0.0.1:1", "tls://127.0.0.1:2", "tls://127.0.0.1:3", "tls://127.0.0.1:4"}, ClusterCA: "ca", ClusterCert: "c"}},
		{"cluster-cert-rotation missing ca", model.Config{Scenario: "cluster-cert-rotation", ClusterURLs: []string{"tls://127.0.0.1:1", "tls://127.0.0.1:2", "tls://127.0.0.1:3", "tls://127.0.0.1:4"}, ClusterCert: "c", ClusterKey: "k"}},
		{"cluster-cert-rotation missing containers", model.Config{Scenario: "cluster-cert-rotation", ClusterURLs: []string{"tls://127.0.0.1:1", "tls://127.0.0.1:2", "tls://127.0.0.1:3", "tls://127.0.0.1:4"}, ClusterCA: "ca", ClusterCert: "c", ClusterKey: "k"}},
		{"cluster-cert-rotation extra faults", model.Config{Scenario: "cluster-cert-rotation", ClusterURLs: []string{"tls://127.0.0.1:1", "tls://127.0.0.1:2", "tls://127.0.0.1:3", "tls://127.0.0.1:4"}, ClusterCA: "ca", ClusterCert: "c", ClusterKey: "k", ClusterContainers: []string{"a1", "a2", "b1", "b2"}, FaultSet: []string{"proxy-delay"}}},
		{"local scenario cluster urls", model.Config{Scenario: "burst", ClusterURLs: []string{"nats://127.0.0.1:4222"}}},
		{"local scenario cluster containers", model.Config{Scenario: "burst", ClusterContainers: []string{"c1"}}},
		{"local scenario cluster net containers", model.Config{Scenario: "burst", ClusterNetContainers: []string{"n1"}}},
	} {
		if _, err := ResolveConfig(tc.cfg); err == nil {
			t.Errorf("%s: expected error", tc.name)
		}
	}
}

func TestResolveConfigAcceptsEveryCatalogueFault(t *testing.T) {
	for _, kind := range model.FaultSetAll {
		cfg, err := ResolveConfig(model.Config{
			Scenario: "smoke",
			Seed:     1,
			FaultSet: []string{kind},
		})
		if err != nil {
			t.Errorf("catalogue fault %q rejected: %v", kind, err)
			continue
		}
		if len(cfg.FaultSet) != 1 || cfg.FaultSet[0] != kind {
			t.Errorf("catalogue fault %q resolved to %v", kind, cfg.FaultSet)
		}
	}
}

func TestTopologyDeterministicAndCoversShapes(t *testing.T) {
	a := GenerateTopology(42, 0)
	b := GenerateTopology(42, 0)
	if len(a.Services) != len(b.Services) || len(a.Replica) != len(b.Replica) {
		t.Fatalf("topology differs: %d/%d services, %d/%d replicas",
			len(a.Services), len(b.Services), len(a.Replica), len(b.Replica))
	}
	for i := range a.Services {
		sa, sb := &a.Services[i], &b.Services[i]
		if sa.Token != sb.Token || len(sa.Methods) != len(sb.Methods) {
			t.Fatalf("service %d differs: %s vs %s", i, sa.Token, sb.Token)
		}
		shapes := map[string]bool{}
		for j := range sa.Methods {
			ma, mb := &sa.Methods[j], &sb.Methods[j]
			if ma.Name != mb.Name || ma.Shape != mb.Shape || ma.Behavior != mb.Behavior {
				t.Fatalf("service %d method %d differs: %+v vs %+v", i, j, ma, mb)
			}
			shapes[ma.Shape] = true
		}
		for _, want := range []string{model.ShapeUnary, model.ShapeClient, model.ShapeServer, model.ShapeBidi} {
			if !shapes[want] {
				t.Fatalf("service %s is missing shape %s", sa.Token, want)
			}
		}
	}
	for i := range a.Replica {
		if a.Replica[i] != b.Replica[i] {
			t.Fatalf("replica %d differs: %d vs %d", i, a.Replica[i], b.Replica[i])
		}
	}
	for _, idx := range a.Replica {
		if !a.Services[idx].Replicated {
			t.Fatalf("replica service %d not marked replicated", idx)
		}
	}
}

func TestMicroConfigReturnsIndependentMaps(t *testing.T) {
	topo := GenerateTopology(1, 5)
	first := topo.MicroConfig()
	first.Metadata["suite"] = "mutated"
	second := topo.MicroConfig()
	if second.Metadata["suite"] == "mutated" {
		t.Fatal("MicroConfig reused a mutable metadata map")
	}
	for _, info := range first.Services {
		info.Metadata["leak"] = "x"
	}
	third := topo.MicroConfig()
	for token, info := range third.Services {
		if _, ok := info.Metadata["leak"]; ok {
			t.Fatalf("service %s metadata map was shared across calls", token)
		}
	}
}
