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

// Package connectnats drives connectnats-go as the system under test.
package connectnats

import (
	"fmt"
	"strconv"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/chaoslab/internal/model"
	"github.com/chenjpu/chaoslab/internal/rng"
)

const (
	primaryMount = "primary"
	replicaMount = "replica"

	microVersion     = "0.1.0-chaos"
	microDescription = "chaoslab generated connectnats service"
)

// MethodDef is one generated RPC method.
type MethodDef struct {
	Name     string
	Shape    string
	Behavior string
	Slow     time.Duration
	Spec     connect.Spec
}

// ServiceDef is one generated Connect service.
type ServiceDef struct {
	Token         string
	PublishedName string
	OverrideName  bool
	MicroVersion  string
	MicroMetadata map[string]string
	Replicated    bool
	Methods       []MethodDef
}

// Topology is the generated service graph for one seed.
type Topology struct {
	Seed          uint64
	Services      []ServiceDef
	Primary       []int
	Replica       []int
	MicroServices []int
	Workers       int
}

var extraBehaviors = []string{
	model.BehaviorFail,
	model.BehaviorPanic,
	model.BehaviorSlow,
	model.BehaviorIgnoreCtx,
}

// StreamType maps the model shape to connect's StreamType.
func StreamType(shape string) connect.StreamType {
	switch shape {
	case model.ShapeClient:
		return connect.StreamTypeClient
	case model.ShapeServer:
		return connect.StreamTypeServer
	case model.ShapeBidi:
		return connect.StreamTypeBidi
	default:
		return connect.StreamTypeUnary
	}
}

// GenerateTopology builds 5-10 services, each with the four required RPC
// shapes plus zero to four special unary methods. One service is replicated on
// a second non-micro Mount so queue-group distribution is exercised.
func GenerateTopology(seed uint64, requested int) *Topology {
	r := rng.New(rng.SeedFor(seed, "topology"))
	n := requested
	if n == 0 {
		n = r.Range(5, 10)
	}
	if n < 5 {
		n = 5
	}
	if n > 10 {
		n = 10
	}
	topo := &Topology{Seed: seed, Workers: r.Range(5, 20)}
	for i := 0; i < n; i++ {
		token := fmt.Sprintf("svc%02d", i+1)
		svc := ServiceDef{Token: token, PublishedName: token}
		for _, base := range []struct {
			name  string
			shape string
		}{
			{"Ping", model.ShapeUnary},
			{"Collect", model.ShapeClient},
			{"Count", model.ShapeServer},
			{"Echo", model.ShapeBidi},
		} {
			svc.Methods = append(svc.Methods, newMethodDef(token, base.name, base.shape, model.BehaviorNormal))
		}
		var extras []string
		if i == 0 {
			// Service 0 always carries the full failure-handling matrix.
			extras = append(extras, extraBehaviors...)
		} else {
			perm := append([]string(nil), extraBehaviors...)
			r.Shuffle(len(perm), func(a, b int) { perm[a], perm[b] = perm[b], perm[a] })
			count := r.IntN(len(perm) + 1)
			extras = append(extras, perm[:count]...)
		}
		for _, behavior := range extras {
			svc.Methods = append(svc.Methods, newMethodDef(token, extraMethodName(behavior), model.ShapeUnary, behavior))
		}
		topo.Services = append(topo.Services, svc)
		topo.Primary = append(topo.Primary, i)
		topo.MicroServices = append(topo.MicroServices, i)
	}

	// The last service overrides its discovery identity to cover names,
	// versions, and per-service metadata.
	last := &topo.Services[n-1]
	last.OverrideName = true
	last.PublishedName = last.Token + "-custom"
	last.MicroVersion = "9.9.9-chaos"
	last.MicroMetadata = map[string]string{"role": "override"}

	// Pick one or two services outside service 0 and the override service as
	// queue-group replicas. They are mounted on a second non-micro Mount.
	candidates := make([]int, 0, n-2)
	for i := 1; i < n-1; i++ {
		candidates = append(candidates, i)
	}
	r.Shuffle(len(candidates), func(a, b int) { candidates[a], candidates[b] = candidates[b], candidates[a] })
	replicas := 1
	if n >= 6 && r.Bool(1, 2) {
		replicas = 2
	} else if r.Bool(1, 2) {
		replicas = 2
	}
	if replicas > len(candidates) {
		replicas = len(candidates)
	}
	for _, idx := range candidates[:replicas] {
		topo.Services[idx].Replicated = true
		topo.Replica = append(topo.Replica, idx)
	}
	return topo
}

func extraMethodName(behavior string) string {
	switch behavior {
	case model.BehaviorFail:
		return "Fail"
	case model.BehaviorPanic:
		return "Panic"
	case model.BehaviorSlow:
		return "Slow"
	case model.BehaviorIgnoreCtx:
		return "IgnoreCtx"
	default:
		return "Extra"
	}
}

func newMethodDef(token, name, shape, behavior string) MethodDef {
	slow := time.Duration(0)
	switch behavior {
	case model.BehaviorSlow:
		slow = 120 * time.Millisecond
	case model.BehaviorIgnoreCtx:
		slow = 180 * time.Millisecond
	}
	procedure := "/" + token + "/" + name
	return MethodDef{
		Name:     name,
		Shape:    shape,
		Behavior: behavior,
		Slow:     slow,
		Spec: connect.Spec{
			Procedure:  procedure,
			StreamType: StreamType(shape),
		},
	}
}

// MicroConfig builds the discovery option for the primary mount. The map is
// new on every call because Mount copies it, and a remount must not share
// mutable state with the previous generation.
func (t *Topology) MicroConfig() MicroConfig {
	config := MicroConfig{
		Version:     microVersion,
		Description: microDescription,
		Metadata: map[string]string{
			"suite": "chaoslab",
			"seed":  strconv.FormatUint(t.Seed, 10),
		},
		Services: make(map[string]MicroServiceInfo),
	}
	for i := range t.Services {
		svc := &t.Services[i]
		if !svc.OverrideName {
			continue
		}
		config.Services[svc.Token] = MicroServiceInfo{
			Name:        svc.PublishedName,
			Version:     svc.MicroVersion,
			Description: "override service",
			Metadata:    copyStringMap(svc.MicroMetadata),
		}
	}
	return config
}

// MicroConfig is the subset of connectnats.MicroConfig the runner builds
// directly. Keeping our own alias-free struct avoids importing the package in
// the topology generator.
type MicroConfig struct {
	Version     string
	Description string
	Metadata    map[string]string
	Services    map[string]MicroServiceInfo
}

// MicroServiceInfo mirrors connectnats.MicroServiceInfo.
type MicroServiceInfo struct {
	Name        string
	Version     string
	Description string
	Metadata    map[string]string
}

func copyStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// NormalMethods returns the four required methods of a service in order.
func (s *ServiceDef) NormalMethods() []MethodDef {
	out := make([]MethodDef, 0, 4)
	for _, m := range s.Methods {
		if m.Behavior == model.BehaviorNormal {
			out = append(out, m)
		}
	}
	return out
}

// FindMethod returns the method with the given name.
func (s *ServiceDef) FindMethod(name string) (MethodDef, bool) {
	for _, m := range s.Methods {
		if m.Name == name {
			return m, true
		}
	}
	return MethodDef{}, false
}

// DisplayName returns the discovery name a monitor sees.
func (s *ServiceDef) DisplayName() string {
	return s.PublishedName
}
