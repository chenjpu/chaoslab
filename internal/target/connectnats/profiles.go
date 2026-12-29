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
	"fmt"
	"time"

	"github.com/chenjpu/chaoslab/internal/fault"
	"github.com/chenjpu/chaoslab/internal/model"
	"github.com/chenjpu/chaoslab/internal/rng"
)

const (
	oneMiB                       = 1 << 20
	heavyBigMax                  = 257 << 10
	lightScenario                = "light"
	smokeScenario                = "smoke"
	heavyScenario                = "heavy"
	openingCancelScenario        = "opening-cancel"
	lateFrameScenario            = "late-frame"
	creditStallScenario          = "credit-stall"
	slowConsumerScenario         = "slow-consumer"
	restartOpeningScenario       = "restart-opening"
	cancelLossScenario           = "cancel-loss"
	callbackPanicScenario        = "callback-panic"
	protocolAdversarialScenario  = "protocol-adversarial"
	resourceLimitsScenario       = "resource-limits"
	replicaFailoverScenario      = "replica-failover"
	reconnectPatternsScenario    = "reconnect-patterns"
	burstScenario                = "burst"
	compoundFaultsScenario       = "compound-faults"
	clusterSmokeScenario         = "cluster-smoke"
	clusterFaultsScenario        = "cluster-faults"
	clusterNetworkFaultsScenario = "cluster-network-faults"
	clusterReloadScenario        = "cluster-reload"
	clusterAuthScenario          = "cluster-auth"
	clusterTLSLeafScenario       = "cluster-tls-leaf"
	clusterTLSGatewayScenario    = "cluster-tls-gateway"
	clusterCertRotationScenario  = "cluster-cert-rotation"
	clusterGatewayScenario       = "cluster-gateway"
	clusterGatewayFaultsScenario = "cluster-gateway-faults"
	clusterLinkFaultsScenario    = "cluster-link-faults"
	clusterLeafFaultsScenario    = "cluster-leaf-faults"
	soakScenario                 = "soak"
)

// workloadProfile is the per-level payload and stream mix.
type workloadProfile struct {
	name               string
	smallUnaryMax      int
	hugeUnaryPermille  int // >= 1 MiB
	bigUnaryPermille   int // > small max, <= 257 KiB
	streamPayloadMax   int
	streamMin          int
	streamMax          int
	zeroStreamPermille int
	specialPermille    int
}

var profiles = map[string]workloadProfile{
	model.LevelSmoke: {
		name:             model.LevelSmoke,
		smallUnaryMax:    1024,
		streamPayloadMax: 512,
		streamMin:        1,
		streamMax:        6,
		specialPermille:  50,
	},
	model.LevelLight: {
		name:               model.LevelLight,
		smallUnaryMax:      4096,
		streamPayloadMax:   1024,
		streamMin:          1,
		streamMax:          8,
		zeroStreamPermille: 100,
		specialPermille:    50,
	},
	model.LevelHeavy: {
		name:               model.LevelHeavy,
		smallUnaryMax:      4096,
		hugeUnaryPermille:  20,
		bigUnaryPermille:   400,
		streamPayloadMax:   2048,
		streamMin:          10,
		streamMax:          200,
		zeroStreamPermille: 20,
		specialPermille:    50,
	},
	model.LevelOpeningCancel: {
		name:             model.LevelOpeningCancel,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        2,
	},
	model.LevelLateFrame: {
		name:             model.LevelLateFrame,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        2,
	},
	model.LevelCreditStall: {
		name:             model.LevelCreditStall,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        2,
	},
	model.LevelSlowConsumer: {
		name:             model.LevelSlowConsumer,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        2,
	},
	model.LevelRestartOpening: {
		name:             model.LevelRestartOpening,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        2,
	},
	model.LevelCancelLoss: {
		name:             model.LevelCancelLoss,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        2,
	},
	model.LevelCallbackPanic: {
		name:             model.LevelCallbackPanic,
		smallUnaryMax:    1024,
		streamPayloadMax: 2048,
		streamMin:        1,
		streamMax:        2,
	},
	model.LevelProtocolAdversarial: {
		name:             model.LevelProtocolAdversarial,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        4,
	},
	model.LevelResourceLimits: {
		name:             model.LevelResourceLimits,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        2,
	},
	model.LevelReplicaFailover: {
		name:             model.LevelReplicaFailover,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        2,
	},
	model.LevelReconnectPatterns: {
		name:             model.LevelReconnectPatterns,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        2,
	},
	model.LevelBurst: {
		name:             model.LevelBurst,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        8,
	},
	model.LevelCompoundFaults: {
		name:             model.LevelCompoundFaults,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        4,
	},
	model.LevelClusterSmoke: {
		name:             model.LevelClusterSmoke,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        4,
	},
	model.LevelClusterFaults: {
		name:             model.LevelClusterFaults,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        4,
	},
	model.LevelClusterNetworkFaults: {
		name:             model.LevelClusterNetworkFaults,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        4,
	},
	model.LevelClusterReload: {
		name:             model.LevelClusterReload,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        4,
	},
	model.LevelClusterAuth: {
		name:             model.LevelClusterAuth,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        4,
	},
	model.LevelClusterTLSLeaf: {
		name:             model.LevelClusterTLSLeaf,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        4,
	},
	model.LevelClusterTLSGateway: {
		name:             model.LevelClusterTLSGateway,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        4,
	},
	model.LevelClusterCertRotation: {
		name:             model.LevelClusterCertRotation,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        4,
	},
	model.LevelClusterGateway: {
		name:             model.LevelClusterGateway,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        4,
	},
	model.LevelClusterGatewayFaults: {
		name:             model.LevelClusterGatewayFaults,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        4,
	},
	model.LevelClusterLinkFaults: {
		name:             model.LevelClusterLinkFaults,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        4,
	},
	model.LevelClusterLeafFaults: {
		name:             model.LevelClusterLeafFaults,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        4,
	},
	model.LevelSoak: {
		name:             model.LevelSoak,
		smallUnaryMax:    1024,
		streamPayloadMax: 1024,
		streamMin:        1,
		streamMax:        4,
	},
}

// ResolveConfig fills profile defaults and validates values. The zero FaultSet
// selects the scenario default; a non-nil empty slice disables faults.
func ResolveConfig(cfg model.Config) (model.Config, error) {
	if cfg.Scenario == "" {
		cfg.Scenario = lightScenario
	}
	switch cfg.Scenario {
	case smokeScenario:
		cfg.Level = model.LevelSmoke
	case lightScenario:
		cfg.Level = model.LevelLight
	case heavyScenario:
		cfg.Level = model.LevelHeavy
	case openingCancelScenario:
		cfg.Level = model.LevelOpeningCancel
	case lateFrameScenario:
		cfg.Level = model.LevelLateFrame
	case creditStallScenario:
		cfg.Level = model.LevelCreditStall
	case slowConsumerScenario:
		cfg.Level = model.LevelSlowConsumer
	case restartOpeningScenario:
		cfg.Level = model.LevelRestartOpening
	case cancelLossScenario:
		cfg.Level = model.LevelCancelLoss
	case callbackPanicScenario:
		cfg.Level = model.LevelCallbackPanic
	case protocolAdversarialScenario:
		cfg.Level = model.LevelProtocolAdversarial
	case resourceLimitsScenario:
		cfg.Level = model.LevelResourceLimits
	case replicaFailoverScenario:
		cfg.Level = model.LevelReplicaFailover
	case reconnectPatternsScenario:
		cfg.Level = model.LevelReconnectPatterns
	case burstScenario:
		cfg.Level = model.LevelBurst
	case compoundFaultsScenario:
		cfg.Level = model.LevelCompoundFaults
	case clusterSmokeScenario:
		cfg.Level = model.LevelClusterSmoke
	case clusterFaultsScenario:
		cfg.Level = model.LevelClusterFaults
	case clusterNetworkFaultsScenario:
		cfg.Level = model.LevelClusterNetworkFaults
	case clusterReloadScenario:
		cfg.Level = model.LevelClusterReload
	case clusterAuthScenario:
		cfg.Level = model.LevelClusterAuth
	case clusterTLSLeafScenario:
		cfg.Level = model.LevelClusterTLSLeaf
	case clusterTLSGatewayScenario:
		cfg.Level = model.LevelClusterTLSGateway
	case clusterCertRotationScenario:
		cfg.Level = model.LevelClusterCertRotation
	case clusterGatewayScenario:
		cfg.Level = model.LevelClusterGateway
	case clusterGatewayFaultsScenario:
		cfg.Level = model.LevelClusterGatewayFaults
	case clusterLinkFaultsScenario:
		cfg.Level = model.LevelClusterLinkFaults
	case clusterLeafFaultsScenario:
		cfg.Level = model.LevelClusterLeafFaults
	case soakScenario:
		cfg.Level = model.LevelSoak
	default:
		return cfg, fmt.Errorf("unknown scenario %q (want smoke, light, heavy, opening-cancel, late-frame, credit-stall, slow-consumer, restart-opening, cancel-loss, callback-panic, protocol-adversarial, resource-limits, replica-failover, reconnect-patterns, burst, compound-faults, cluster-smoke, cluster-faults, cluster-network-faults, cluster-reload, cluster-auth, cluster-tls-leaf, cluster-gateway, cluster-tls-gateway, cluster-cert-rotation, cluster-gateway-faults, cluster-link-faults, cluster-leaf-faults, or soak)", cfg.Scenario)
	}
	isCluster := cfg.Scenario == clusterSmokeScenario || cfg.Scenario == clusterFaultsScenario || cfg.Scenario == clusterNetworkFaultsScenario || cfg.Scenario == clusterReloadScenario || cfg.Scenario == clusterAuthScenario || cfg.Scenario == clusterTLSLeafScenario || cfg.Scenario == clusterTLSGatewayScenario || cfg.Scenario == clusterCertRotationScenario || cfg.Scenario == clusterGatewayScenario || cfg.Scenario == clusterGatewayFaultsScenario || cfg.Scenario == clusterLinkFaultsScenario || cfg.Scenario == clusterLeafFaultsScenario
	if isCluster && len(cfg.ClusterURLs) == 0 {
		return cfg, fmt.Errorf("scenario %q requires --cluster-urls", cfg.Scenario)
	}
	if !isCluster && len(cfg.ClusterURLs) > 0 {
		return cfg, fmt.Errorf("--cluster-urls is only supported by cluster scenarios")
	}
	if cfg.Scenario == soakScenario {
		cfg.StreamLedger = true
	}
	usesContainers := cfg.Scenario == clusterFaultsScenario || cfg.Scenario == clusterReloadScenario || cfg.Scenario == clusterAuthScenario || cfg.Scenario == clusterGatewayFaultsScenario || cfg.Scenario == clusterLeafFaultsScenario || cfg.Scenario == clusterCertRotationScenario
	if usesContainers && len(cfg.ClusterContainers) < 2 {
		return cfg, fmt.Errorf("scenario %q requires at least two --cluster-containers entries", cfg.Scenario)
	}
	if !usesContainers && len(cfg.ClusterContainers) > 0 {
		return cfg, fmt.Errorf("--cluster-containers is only supported by cluster fault scenarios")
	}
	if usesContainers && len(cfg.ClusterContainers) != len(cfg.ClusterURLs) {
		return cfg, fmt.Errorf("--cluster-containers and --cluster-urls must have the same length")
	}
	usesConfigs := cfg.Scenario == clusterReloadScenario || cfg.Scenario == clusterAuthScenario
	if usesConfigs && len(cfg.ClusterConfigs) != len(cfg.ClusterURLs) {
		return cfg, fmt.Errorf("--cluster-configs and --cluster-urls must have the same length")
	}
	if !usesConfigs && len(cfg.ClusterConfigs) > 0 {
		return cfg, fmt.Errorf("--cluster-configs is only supported by cluster-reload and cluster-auth")
	}
	usesTLS := cfg.Scenario == clusterTLSLeafScenario || cfg.Scenario == clusterLeafFaultsScenario || cfg.Scenario == clusterTLSGatewayScenario || cfg.Scenario == clusterCertRotationScenario
	if usesTLS {
		if len(cfg.ClusterURLs) < 4 {
			return cfg, fmt.Errorf("scenario %q requires at least four --cluster-urls entries", cfg.Scenario)
		}
		if cfg.ClusterCA == "" {
			return cfg, fmt.Errorf("scenario %q requires --cluster-ca", cfg.Scenario)
		}
	} else if cfg.ClusterCA != "" {
		return cfg, fmt.Errorf("--cluster-ca is only supported by TLS cluster scenarios")
	}
	usesClientCert := cfg.Scenario == clusterTLSGatewayScenario || cfg.Scenario == clusterCertRotationScenario
	if usesClientCert {
		if cfg.ClusterCert == "" || cfg.ClusterKey == "" {
			return cfg, fmt.Errorf("scenario %q requires both --cluster-cert and --cluster-key", cfg.Scenario)
		}
	} else if cfg.ClusterCert != "" || cfg.ClusterKey != "" {
		return cfg, fmt.Errorf("--cluster-cert and --cluster-key are only supported by cluster-tls-gateway and cluster-cert-rotation")
	}
	if (cfg.Scenario == clusterGatewayScenario || cfg.Scenario == clusterGatewayFaultsScenario || cfg.Scenario == clusterTLSGatewayScenario || cfg.Scenario == clusterCertRotationScenario) && len(cfg.ClusterURLs) < 4 {
		return cfg, fmt.Errorf("scenario %q requires at least four --cluster-urls entries (2 per cluster)", cfg.Scenario)
	}
	usesNet := cfg.Scenario == clusterNetworkFaultsScenario || cfg.Scenario == clusterLinkFaultsScenario
	if usesNet && len(cfg.ClusterNetContainers) < 2 {
		return cfg, fmt.Errorf("scenario %q requires at least two --cluster-net-containers entries", cfg.Scenario)
	}
	if !usesNet && len(cfg.ClusterNetContainers) > 0 {
		return cfg, fmt.Errorf("--cluster-net-containers is only supported by cluster-network-faults and cluster-link-faults")
	}
	if usesNet && len(cfg.ClusterNetContainers) != len(cfg.ClusterURLs) {
		return cfg, fmt.Errorf("--cluster-net-containers and --cluster-urls must have the same length")
	}
	if _, ok := profiles[cfg.Level]; !ok {
		return cfg, fmt.Errorf("unsupported level %q", cfg.Level)
	}
	r := rng.New(rng.SeedFor(cfg.Seed, "config:"+cfg.Scenario))
	if cfg.Duration == 0 {
		switch cfg.Level {
		case model.LevelSmoke:
			cfg.Duration = 20 * time.Second
		case model.LevelLight:
			cfg.Duration = 60 * time.Second
		case model.LevelHeavy:
			cfg.Duration = 5 * time.Minute
		case model.LevelOpeningCancel, model.LevelLateFrame, model.LevelRestartOpening, model.LevelCallbackPanic, model.LevelProtocolAdversarial, model.LevelResourceLimits, model.LevelReplicaFailover, model.LevelReconnectPatterns, model.LevelBurst, model.LevelCompoundFaults, model.LevelClusterSmoke, model.LevelClusterFaults, model.LevelClusterNetworkFaults, model.LevelClusterReload, model.LevelClusterAuth, model.LevelClusterTLSLeaf, model.LevelClusterTLSGateway, model.LevelClusterCertRotation, model.LevelClusterGateway, model.LevelClusterGatewayFaults, model.LevelClusterLinkFaults, model.LevelClusterLeafFaults:
			cfg.Duration = 10 * time.Second
		case model.LevelSoak:
			cfg.Duration = 30 * time.Second
		case model.LevelCreditStall, model.LevelSlowConsumer, model.LevelCancelLoss:
			cfg.Duration = 8 * time.Second
		}
	}
	if cfg.Duration < 5*time.Second {
		return cfg, fmt.Errorf("duration %v is too short; need at least 5s", cfg.Duration)
	}
	if cfg.Workers == 0 {
		switch cfg.Level {
		case model.LevelSmoke:
			cfg.Workers = 6
		case model.LevelLight:
			cfg.Workers = r.Range(5, 20)
		case model.LevelHeavy:
			cfg.Workers = r.Range(64, 256)
		case model.LevelOpeningCancel:
			cfg.Workers = 8
		case model.LevelLateFrame:
			cfg.Workers = 5
		case model.LevelCreditStall:
			cfg.Workers = creditWorkers
		case model.LevelSlowConsumer:
			cfg.Workers = slowConsumerWorkers
		case model.LevelRestartOpening:
			cfg.Workers = restartOpeningWorkers
		case model.LevelCancelLoss:
			cfg.Workers = cancelLossWorkers
		case model.LevelCallbackPanic:
			cfg.Workers = callbackPanicWorkers
		case model.LevelProtocolAdversarial:
			cfg.Workers = protocolAdversarialWorkers
		case model.LevelResourceLimits:
			cfg.Workers = resourceLimitsWorkers
		case model.LevelReplicaFailover:
			cfg.Workers = replicaFailoverWorkers
		case model.LevelReconnectPatterns:
			cfg.Workers = reconnectPatternsWorkers
		case model.LevelBurst:
			cfg.Workers = burstWorkers
		case model.LevelCompoundFaults:
			cfg.Workers = compoundFaultsWorkers
		case model.LevelClusterSmoke:
			cfg.Workers = clusterSmokeWorkers
		case model.LevelClusterFaults:
			cfg.Workers = clusterSmokeWorkers
		case model.LevelClusterNetworkFaults:
			cfg.Workers = clusterSmokeWorkers
		case model.LevelClusterReload:
			cfg.Workers = clusterSmokeWorkers
		case model.LevelClusterAuth:
			cfg.Workers = clusterSmokeWorkers
		case model.LevelClusterTLSLeaf:
			cfg.Workers = clusterSmokeWorkers
		case model.LevelClusterTLSGateway:
			cfg.Workers = clusterSmokeWorkers
		case model.LevelClusterCertRotation:
			cfg.Workers = clusterSmokeWorkers
		case model.LevelClusterGateway:
			cfg.Workers = clusterSmokeWorkers
		case model.LevelClusterGatewayFaults:
			cfg.Workers = clusterSmokeWorkers
		case model.LevelClusterLinkFaults:
			cfg.Workers = clusterSmokeWorkers
		case model.LevelClusterLeafFaults:
			cfg.Workers = clusterSmokeWorkers
		case model.LevelSoak:
			cfg.Workers = soakWorkers
		}
	}
	if cfg.Workers < 1 || cfg.Workers > 2048 {
		return cfg, fmt.Errorf("workers %d out of range [1, 2048]", cfg.Workers)
	}
	if cfg.Services == 0 {
		switch cfg.Level {
		case model.LevelProtocolAdversarial:
			cfg.Services = protocolAdversarialServices
		case model.LevelResourceLimits:
			cfg.Services = resourceLimitsServices
		case model.LevelReplicaFailover:
			cfg.Services = replicaFailoverServices
		case model.LevelReconnectPatterns:
			cfg.Services = reconnectPatternsServices
		case model.LevelBurst:
			cfg.Services = burstServices
		case model.LevelCompoundFaults:
			cfg.Services = compoundFaultsServices
		case model.LevelClusterSmoke:
			cfg.Services = clusterSmokeServices
		case model.LevelClusterFaults:
			cfg.Services = clusterSmokeServices
		case model.LevelClusterNetworkFaults:
			cfg.Services = clusterSmokeServices
		case model.LevelClusterReload:
			cfg.Services = clusterSmokeServices
		case model.LevelClusterAuth:
			cfg.Services = clusterSmokeServices
		case model.LevelClusterTLSLeaf:
			cfg.Services = clusterSmokeServices
		case model.LevelClusterTLSGateway:
			cfg.Services = clusterSmokeServices
		case model.LevelClusterCertRotation:
			cfg.Services = clusterSmokeServices
		case model.LevelClusterGateway:
			cfg.Services = clusterSmokeServices
		case model.LevelClusterGatewayFaults:
			cfg.Services = clusterSmokeServices
		case model.LevelClusterLinkFaults:
			cfg.Services = clusterSmokeServices
		case model.LevelClusterLeafFaults:
			cfg.Services = clusterSmokeServices
		case model.LevelSoak:
			cfg.Services = soakServices
		case model.LevelSmoke, model.LevelOpeningCancel, model.LevelLateFrame,
			model.LevelCreditStall, model.LevelSlowConsumer,
			model.LevelRestartOpening, model.LevelCancelLoss, model.LevelCallbackPanic:
			cfg.Services = 5
		default:
			cfg.Services = r.Range(5, 10)
		}
	}
	if cfg.Services < 5 || cfg.Services > 10 {
		return cfg, fmt.Errorf("services %d out of range [5, 10]", cfg.Services)
	}
	if cfg.CallTimeout == 0 {
		switch cfg.Level {
		case model.LevelSmoke, model.LevelLight, model.LevelOpeningCancel, model.LevelLateFrame,
			model.LevelCreditStall, model.LevelSlowConsumer,
			model.LevelRestartOpening, model.LevelCancelLoss, model.LevelCallbackPanic, model.LevelProtocolAdversarial,
			model.LevelResourceLimits, model.LevelReplicaFailover, model.LevelReconnectPatterns, model.LevelBurst, model.LevelCompoundFaults, model.LevelClusterSmoke, model.LevelClusterFaults, model.LevelClusterNetworkFaults, model.LevelClusterReload, model.LevelClusterAuth, model.LevelClusterTLSLeaf, model.LevelClusterTLSGateway, model.LevelClusterCertRotation, model.LevelClusterGateway, model.LevelClusterGatewayFaults, model.LevelClusterLinkFaults, model.LevelClusterLeafFaults, model.LevelSoak:
			cfg.CallTimeout = 8 * time.Second
		case model.LevelHeavy:
			cfg.CallTimeout = 30 * time.Second
		}
	}
	if cfg.CallTimeout < time.Second {
		return cfg, fmt.Errorf("call timeout %v is too short; need at least 1s", cfg.CallTimeout)
	}
	if cfg.Settle == 0 {
		switch cfg.Level {
		case model.LevelSmoke:
			cfg.Settle = 1 * time.Second
		case model.LevelLight:
			cfg.Settle = 2 * time.Second
		case model.LevelHeavy:
			cfg.Settle = 3 * time.Second
		case model.LevelOpeningCancel, model.LevelLateFrame, model.LevelCreditStall, model.LevelSlowConsumer,
			model.LevelRestartOpening, model.LevelCancelLoss, model.LevelCallbackPanic, model.LevelProtocolAdversarial,
			model.LevelResourceLimits, model.LevelReplicaFailover, model.LevelReconnectPatterns, model.LevelBurst, model.LevelCompoundFaults, model.LevelClusterSmoke, model.LevelClusterFaults, model.LevelClusterNetworkFaults, model.LevelClusterReload, model.LevelClusterAuth, model.LevelClusterTLSLeaf, model.LevelClusterTLSGateway, model.LevelClusterCertRotation, model.LevelClusterGateway, model.LevelClusterGatewayFaults, model.LevelClusterLinkFaults, model.LevelClusterLeafFaults, model.LevelSoak:
			cfg.Settle = 1 * time.Second
		}
	}
	if cfg.DrainWindow == 0 {
		cfg.DrainWindow = 5 * time.Second
	}
	if cfg.ConnectionDrainWindow == 0 {
		cfg.ConnectionDrainWindow = 10 * time.Second
	}
	if cfg.DrainWindow < 100*time.Millisecond {
		return cfg, fmt.Errorf("drain window %v is too short; need at least 100ms", cfg.DrainWindow)
	}
	if cfg.ConnectionDrainWindow < 100*time.Millisecond {
		return cfg, fmt.Errorf("connection drain window %v is too short; need at least 100ms", cfg.ConnectionDrainWindow)
	}
	if cfg.FaultSet == nil {
		switch cfg.Level {
		case model.LevelSoak:
			cfg.FaultSet = []string{}
		case model.LevelSmoke:
			cfg.FaultSet = []string{"proxy-delay", "service-shutdown"}
		case model.LevelOpeningCancel, model.LevelLateFrame, model.LevelCreditStall, model.LevelSlowConsumer,
			model.LevelRestartOpening, model.LevelCancelLoss, model.LevelCallbackPanic, model.LevelProtocolAdversarial,
			model.LevelResourceLimits, model.LevelReplicaFailover, model.LevelReconnectPatterns, model.LevelBurst, model.LevelCompoundFaults, model.LevelClusterSmoke, model.LevelClusterFaults, model.LevelClusterNetworkFaults, model.LevelClusterReload, model.LevelClusterAuth, model.LevelClusterTLSLeaf, model.LevelClusterTLSGateway, model.LevelClusterCertRotation, model.LevelClusterGateway, model.LevelClusterGatewayFaults, model.LevelClusterLinkFaults, model.LevelClusterLeafFaults:
			cfg.FaultSet = []string{}
		default:
			cfg.FaultSet = append([]string(nil), model.FaultSetAll...)
		}
	}
	switch cfg.Scenario {
	case openingCancelScenario, lateFrameScenario, creditStallScenario, slowConsumerScenario,
		restartOpeningScenario, cancelLossScenario, callbackPanicScenario, protocolAdversarialScenario,
		resourceLimitsScenario, replicaFailoverScenario, reconnectPatternsScenario, burstScenario, compoundFaultsScenario, clusterSmokeScenario, clusterFaultsScenario, clusterNetworkFaultsScenario, clusterReloadScenario, clusterAuthScenario, clusterTLSLeafScenario, clusterTLSGatewayScenario, clusterCertRotationScenario, clusterGatewayScenario, clusterGatewayFaultsScenario, clusterLinkFaultsScenario, clusterLeafFaultsScenario, soakScenario:
		if len(cfg.FaultSet) > 0 {
			return cfg, fmt.Errorf("scenario %q manages its own fault injection; omit --faults or pass none", cfg.Scenario)
		}
		if len(cfg.FrameFaults) > 0 {
			return cfg, fmt.Errorf("scenario %q manages its own frame faults; omit --frame-faults", cfg.Scenario)
		}
	}
	for _, kind := range cfg.FaultSet {
		if !knownFault(kind) {
			return cfg, fmt.Errorf("unknown fault %q", kind)
		}
	}
	for _, spec := range cfg.FrameFaults {
		if _, err := fault.ParseFrameFault(spec); err != nil {
			return cfg, fmt.Errorf("invalid frame fault rule %q: %w", spec, err)
		}
	}
	return cfg, nil
}

func knownFault(kind string) bool {
	switch kind {
	case "proxy-delay", "proxy-delay-c2s", "proxy-delay-s2c",
		"proxy-cut", "proxy-bandwidth", "proxy-flap",
		"nats-kill", "nats-stop", "max-payload", "service-shutdown",
		"client-cancel", "client-restart", "client-shutdown":
		return true
	default:
		return false
	}
}

func (p workloadProfile) pickUnarySize(r *rng.RNG) int {
	roll := r.IntN(1000)
	if p.hugeUnaryPermille > 0 && roll < p.hugeUnaryPermille {
		return oneMiB
	}
	if p.bigUnaryPermille > 0 && roll < p.bigUnaryPermille {
		return r.Range(p.smallUnaryMax+1, heavyBigMax)
	}
	return r.IntN(p.smallUnaryMax + 1)
}

func (p workloadProfile) pickStreamCount(r *rng.RNG) int {
	if p.zeroStreamPermille > 0 && r.IntN(1000) < p.zeroStreamPermille {
		return 0
	}
	return r.Range(p.streamMin, p.streamMax)
}
