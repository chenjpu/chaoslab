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

// Package engine owns the run directory, invokes the target adapter, and
// writes the human-readable report next to the raw artifacts.
package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"time"

	"github.com/chenjpu/chaoslab/internal/artifact"
	"github.com/chenjpu/chaoslab/internal/model"
	"github.com/chenjpu/chaoslab/internal/target/connectnats"
)

// Run resolves the configuration, executes one scenario, and writes summary
// and report files. The returned error reports harness or run failures;
// oracle findings are carried in the summary instead.
func Run(ctx context.Context, cfg model.Config) (model.Summary, error) {
	resolved, err := connectnats.ResolveConfig(cfg)
	if err != nil {
		return model.Summary{}, err
	}
	if resolved.OutDir == "" {
		resolved.OutDir = filepath.Join("artifacts", fmt.Sprintf(
			"%s-seed%d-%s",
			resolved.Scenario,
			resolved.Seed,
			time.Now().UTC().Format("20060102T150405Z"),
		))
	}
	store, err := artifact.Open(resolved.OutDir)
	if err != nil {
		return model.Summary{}, err
	}
	runner := connectnats.NewRunner(resolved, store)
	summary, runErr := runner.Run(ctx)
	if runErr != nil {
		summary.Warnings = append(summary.Warnings, "run error: "+runErr.Error())
	}
	if err := store.WriteJSON("summary.json", summary); err != nil && runErr == nil {
		runErr = fmt.Errorf("write summary.json: %w", err)
	}
	if err := store.WriteText("report.md", RenderReport(summary)); err != nil && runErr == nil {
		runErr = fmt.Errorf("write report.md: %w", err)
	}
	if err := store.Close(); err != nil && runErr == nil {
		runErr = err
	}
	return summary, runErr
}
