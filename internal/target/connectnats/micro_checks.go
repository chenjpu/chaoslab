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
	"maps"
	"strings"
	"time"

	"github.com/nats-io/nats.go/micro"

	"github.com/chenjpu/chaoslab/internal/model"
)

type microExpectation struct {
	name        string
	version     string
	description string
	metadata    map[string]string
}

type microEndpointExpectation struct {
	name       string
	subject    string
	queueGroup string
}

func (r *Runner) microExpectations() []microExpectation {
	cfg := r.topo.MicroConfig()
	out := make([]microExpectation, len(r.topo.Services))
	for i := range r.topo.Services {
		svc := &r.topo.Services[i]
		exp := microExpectation{
			name:        strings.ReplaceAll(svc.Token, ".", "-"),
			version:     cfg.Version,
			description: cfg.Description,
			metadata:    maps.Clone(cfg.Metadata),
		}
		if override, ok := cfg.Services[svc.Token]; ok {
			if override.Name != "" {
				exp.name = override.Name
			}
			if override.Version != "" {
				exp.version = override.Version
			}
			if override.Description != "" {
				exp.description = override.Description
			}
			if override.Metadata != nil {
				exp.metadata = maps.Clone(override.Metadata)
			}
		}
		out[i] = exp
	}
	return out
}

func microEndpointsFor(svc *ServiceDef) map[string]microEndpointExpectation {
	out := make(map[string]microEndpointExpectation, len(svc.Methods))
	for i := range svc.Methods {
		method := &svc.Methods[i]
		out[method.Name] = microEndpointExpectation{
			name:       method.Name,
			subject:    fmt.Sprintf("connect.rpc.%s.%s", svc.Token, method.Name),
			queueGroup: "connectnats-" + svc.Token,
		}
	}
	return out
}

func (r *Runner) microRequest(subject string) ([]byte, error) {
	if r.monitorConn == nil {
		return nil, errors.New("monitor connection is not available")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	msg, err := r.monitorConn.RequestWithContext(ctx, subject, nil)
	if err != nil {
		return nil, err
	}
	if status := msg.Header.Get("Status"); status != "" {
		return nil, fmt.Errorf("NATS status %s: %s", status, msg.Header.Get("Description"))
	}
	return msg.Data, nil
}

// runMicroChecks probes the discovery adapter. In the initial phase it checks
// PING and INFO on the first mount generation. In the final phase it checks
// PING and INFO again after any remount and requests STATS, whose counters are
// reconciled against the final mount's server metrics by the oracle.
func (r *Runner) runMicroChecks(phase, finalSide string) {
	expectations := r.microExpectations()
	for i := range r.topo.Services {
		svc := &r.topo.Services[i]
		exp := expectations[i]
		pingPhase, infoPhase := phase+"-ping", phase+"-info"
		r.checkMicroPing(pingPhase, svc, exp)
		r.checkMicroInfo(infoPhase, svc, exp)
		if phase == "final" {
			r.checkMicroStats("final", svc, exp, finalSide)
		}
	}
}

func (r *Runner) checkMicroPing(phase string, svc *ServiceDef, exp microExpectation) {
	check := model.MicroCheck{
		Phase:         phase,
		Service:       svc.Token,
		PublishedName: exp.name,
		Subject:       "$SRV.PING." + exp.name,
		CheckedAt:     time.Now().UTC(),
	}
	raw, err := r.microRequest(check.Subject)
	if err != nil {
		check.Error = err.Error()
		r.addCheck(check)
		return
	}
	var ping micro.Ping
	if err := json.Unmarshal(raw, &ping); err != nil {
		check.Error = "decode PING: " + err.Error()
		r.addCheck(check)
		return
	}
	check.Type = ping.Type
	check.Name = ping.Name
	check.Version = ping.Version
	check.Metadata = ping.Metadata
	var errs []string
	if ping.Type != micro.PingResponseType {
		errs = append(errs, fmt.Sprintf("type=%q want %q", ping.Type, micro.PingResponseType))
	}
	if ping.ID == "" {
		errs = append(errs, "id is empty")
	}
	if ping.Name != exp.name {
		errs = append(errs, fmt.Sprintf("name=%q want %q", ping.Name, exp.name))
	}
	if ping.Version != exp.version {
		errs = append(errs, fmt.Sprintf("version=%q want %q", ping.Version, exp.version))
	}
	if !maps.Equal(ping.Metadata, exp.metadata) {
		errs = append(errs, fmt.Sprintf("metadata=%v want %v", ping.Metadata, exp.metadata))
	}
	check.Error = strings.Join(errs, "; ")
	check.OK = len(errs) == 0
	r.addCheck(check)
}

func (r *Runner) checkMicroInfo(phase string, svc *ServiceDef, exp microExpectation) {
	check := model.MicroCheck{
		Phase:         phase,
		Service:       svc.Token,
		PublishedName: exp.name,
		Subject:       "$SRV.INFO." + exp.name,
		CheckedAt:     time.Now().UTC(),
	}
	raw, err := r.microRequest(check.Subject)
	if err != nil {
		check.Error = err.Error()
		r.addCheck(check)
		return
	}
	var info micro.Info
	if err := json.Unmarshal(raw, &info); err != nil {
		check.Error = "decode INFO: " + err.Error()
		r.addCheck(check)
		return
	}
	check.Type = info.Type
	check.Name = info.Name
	check.Version = info.Version
	check.Description = info.Description
	check.Metadata = info.Metadata
	check.Endpoints = len(info.Endpoints)
	var errs []string
	if info.Type != micro.InfoResponseType {
		errs = append(errs, fmt.Sprintf("type=%q want %q", info.Type, micro.InfoResponseType))
	}
	if info.ID == "" {
		errs = append(errs, "id is empty")
	}
	if info.Name != exp.name {
		errs = append(errs, fmt.Sprintf("name=%q want %q", info.Name, exp.name))
	}
	if info.Version != exp.version {
		errs = append(errs, fmt.Sprintf("version=%q want %q", info.Version, exp.version))
	}
	if info.Description != exp.description {
		errs = append(errs, fmt.Sprintf("description=%q want %q", info.Description, exp.description))
	}
	if !maps.Equal(info.Metadata, exp.metadata) {
		errs = append(errs, fmt.Sprintf("metadata=%v want %v", info.Metadata, exp.metadata))
	}
	expected := microEndpointsFor(svc)
	if len(info.Endpoints) != len(expected) {
		errs = append(errs, fmt.Sprintf("endpoints=%d want %d", len(info.Endpoints), len(expected)))
	}
	seen := make(map[string]bool, len(info.Endpoints))
	for _, ep := range info.Endpoints {
		want, ok := expected[ep.Name]
		if !ok {
			errs = append(errs, fmt.Sprintf("unexpected endpoint %q", ep.Name))
			continue
		}
		if seen[ep.Name] {
			errs = append(errs, fmt.Sprintf("duplicate endpoint %q", ep.Name))
			continue
		}
		seen[ep.Name] = true
		if ep.Subject != want.subject {
			errs = append(errs, fmt.Sprintf("endpoint %s subject=%q want %q", ep.Name, ep.Subject, want.subject))
		}
		if ep.QueueGroup != want.queueGroup {
			errs = append(errs, fmt.Sprintf("endpoint %s queue_group=%q want %q", ep.Name, ep.QueueGroup, want.queueGroup))
		}
	}
	for name := range expected {
		if !seen[name] {
			errs = append(errs, fmt.Sprintf("missing endpoint %q", name))
		}
	}
	check.Error = strings.Join(errs, "; ")
	check.OK = len(errs) == 0
	r.addCheck(check)
}

func (r *Runner) checkMicroStats(phase string, svc *ServiceDef, exp microExpectation, mountSide string) {
	check := model.MicroCheck{
		Phase:         phase,
		Service:       svc.Token,
		PublishedName: exp.name,
		MountSide:     mountSide,
		Subject:       "$SRV.STATS." + exp.name,
		CheckedAt:     time.Now().UTC(),
	}
	raw, err := r.microRequest(check.Subject)
	if err != nil {
		check.Error = err.Error()
		r.addCheck(check)
		return
	}
	var stats micro.Stats
	if err := json.Unmarshal(raw, &stats); err != nil {
		check.Error = "decode STATS: " + err.Error()
		r.addCheck(check)
		return
	}
	check.Type = stats.Type
	check.Name = stats.Name
	check.Version = stats.Version
	check.Metadata = stats.Metadata
	check.Endpoints = len(stats.Endpoints)
	var requests, failures int64
	for _, ep := range stats.Endpoints {
		requests += int64(ep.NumRequests)
		failures += int64(ep.NumErrors)
	}
	check.NumRequests = requests
	check.NumErrors = failures

	var errs []string
	if stats.Type != micro.StatsResponseType {
		errs = append(errs, fmt.Sprintf("type=%q want %q", stats.Type, micro.StatsResponseType))
	}
	if stats.ID == "" {
		errs = append(errs, "id is empty")
	}
	if stats.Name != exp.name {
		errs = append(errs, fmt.Sprintf("name=%q want %q", stats.Name, exp.name))
	}
	if stats.Version != exp.version {
		errs = append(errs, fmt.Sprintf("version=%q want %q", stats.Version, exp.version))
	}
	if !maps.Equal(stats.Metadata, exp.metadata) {
		errs = append(errs, fmt.Sprintf("metadata=%v want %v", stats.Metadata, exp.metadata))
	}
	expected := microEndpointsFor(svc)
	if len(stats.Endpoints) != len(expected) {
		errs = append(errs, fmt.Sprintf("endpoints=%d want %d", len(stats.Endpoints), len(expected)))
	}
	seen := make(map[string]bool, len(stats.Endpoints))
	for _, ep := range stats.Endpoints {
		want, ok := expected[ep.Name]
		if !ok {
			errs = append(errs, fmt.Sprintf("unexpected endpoint %q", ep.Name))
			continue
		}
		if seen[ep.Name] {
			errs = append(errs, fmt.Sprintf("duplicate endpoint %q", ep.Name))
			continue
		}
		seen[ep.Name] = true
		if ep.Subject != want.subject {
			errs = append(errs, fmt.Sprintf("endpoint %s subject=%q want %q", ep.Name, ep.Subject, want.subject))
		}
		if ep.QueueGroup != want.queueGroup {
			errs = append(errs, fmt.Sprintf("endpoint %s queue_group=%q want %q", ep.Name, ep.QueueGroup, want.queueGroup))
		}
	}
	for name := range expected {
		if !seen[name] {
			errs = append(errs, fmt.Sprintf("missing endpoint %q", name))
		}
	}
	check.Error = strings.Join(errs, "; ")
	check.OK = len(errs) == 0
	r.addCheck(check)
}
