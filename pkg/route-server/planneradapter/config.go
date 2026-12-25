// Copyright (c) 2024 Huawei Technologies Co., Ltd. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package planneradapter implements the router side of Evolving Infra's external
// dynamic-P/D role-control contract:
//
//	GET  <role-control-path>    role registry snapshot
//	PUT  <role-control-path>    epoch/revision compare-and-set role update
//	GET  <backend-loads-path>   per-worker load snapshot
//
// The shapes below are copied from the upstream router (sgl-router) and from
// the Python planner that consumes them, so they are a contract rather than a
// local design choice. Anything RouteServer cannot observe is left out of the
// contract instead of being invented.
package planneradapter

import (
	"fmt"
	"strings"
	"time"

	"route-server/pkg/common/config"
)

const (
	// DefaultRoleControlPath is what evolving_infra/planner/router_client.py
	// appends to router_url (RoleClient.__init__).
	DefaultRoleControlPath = "/symmetric_pd/roles"
	// DefaultBackendLoadsPath is what backend_loads() appends to router_url.
	DefaultBackendLoadsPath = "/symmetric_pd/backend/loads"
	// DefaultWindowPath is the planner's one-read aggregated decision window.
	DefaultWindowPath = "/symmetric_pd/window"
	// DefaultWindowRetention keeps more than one 30-minute learning interval.
	DefaultWindowRetention = time.Hour
	// DefaultWindowSample is the RouteServer-side accumulation cadence.
	DefaultWindowSample = time.Second
	// DefaultWorkerURLScheme is used to turn a route ip:port into the engine URL
	// the planner lists in --workers[].url.
	DefaultWorkerURLScheme = "http"
	// DefaultRoleDrainWindow models the planner-visible draining window after a
	// decode->prefill move.
	DefaultRoleDrainWindow = 30 * time.Second
	// DefaultThroughputWindow is the nominal window of the derived throughput
	// rates (the real window is the time between two scrapes).
	DefaultThroughputWindow = 10 * time.Second
	// DefaultSampleStaleness is the age beyond which a worker load sample is
	// reported as "stale" instead of "fresh".
	DefaultSampleStaleness = 5 * time.Second
)

// Config is the normalized form of config.PlannerAdapterConfig. Defaults are
// applied here so that an omitted YAML key has a defined meaning.
type Config struct {
	Enabled          bool
	ApplyRoleChanges bool

	RoleControlPath  string
	BackendLoadsPath string
	WindowPath       string
	TokenFile        string

	WorkerURLScheme    string
	WorkerURLOverrides map[string]string

	RoleDrainWindow  time.Duration
	ThroughputWindow time.Duration
	WindowRetention  time.Duration
	WindowSample     time.Duration
}

// NormalizeConfig resolves the zero values of the YAML section. Omitted
// `enable` means enabled and omitted `apply-role-changes` means applied; an
// explicit false for the latter keeps the adapter read-only (PUT is then
// rejected, never silently accepted without effect).
func NormalizeConfig(in config.PlannerAdapterConfig) Config {
	out := Config{
		Enabled:            true,
		ApplyRoleChanges:   true,
		RoleControlPath:    DefaultRoleControlPath,
		BackendLoadsPath:   DefaultBackendLoadsPath,
		WindowPath:         DefaultWindowPath,
		WorkerURLScheme:    DefaultWorkerURLScheme,
		WorkerURLOverrides: in.WorkerURLOverrides,
		RoleDrainWindow:    DefaultRoleDrainWindow,
		ThroughputWindow:   DefaultThroughputWindow,
		WindowRetention:    DefaultWindowRetention,
		WindowSample:       DefaultWindowSample,
		TokenFile:          in.RoleControlTokenFile,
	}
	if in.Enable != nil {
		out.Enabled = *in.Enable
	}
	if in.ApplyRoleChanges != nil {
		out.ApplyRoleChanges = *in.ApplyRoleChanges
	}
	if p := strings.TrimSpace(in.RoleControlPath); p != "" {
		out.RoleControlPath = p
	}
	if p := strings.TrimSpace(in.BackendLoadsPath); p != "" {
		out.BackendLoadsPath = p
	}
	if p := strings.TrimSpace(in.WindowPath); p != "" {
		out.WindowPath = p
	}
	if s := strings.TrimSpace(in.WorkerURLScheme); s != "" {
		out.WorkerURLScheme = s
	}
	if in.RoleDrainWindowSecs > 0 {
		out.RoleDrainWindow = time.Duration(in.RoleDrainWindowSecs * float64(time.Second))
	}
	if in.ThroughputWindowSecs > 0 {
		out.ThroughputWindow = time.Duration(in.ThroughputWindowSecs * float64(time.Second))
	}
	if in.WindowRetentionSecs > 0 {
		out.WindowRetention = time.Duration(in.WindowRetentionSecs * float64(time.Second))
	}
	if in.WindowSampleSecs > 0 {
		out.WindowSample = time.Duration(in.WindowSampleSecs * float64(time.Second))
	}
	return out
}

// validate checks the parts of the adapter that would otherwise fail at request
// time with an obscure error. Paths must be absolute because the routes are
// registered on the service engine rather than on a group prefix.
func (c Config) validate() error {
	if !strings.HasPrefix(c.RoleControlPath, "/") {
		return fmt.Errorf("planner-adapter.role-control-path %q must start with /", c.RoleControlPath)
	}
	if !strings.HasPrefix(c.BackendLoadsPath, "/") {
		return fmt.Errorf("planner-adapter.backend-loads-path %q must start with /", c.BackendLoadsPath)
	}
	if !strings.HasPrefix(c.WindowPath, "/") {
		return fmt.Errorf("planner-adapter.window-path %q must start with /", c.WindowPath)
	}
	if c.RoleControlPath == c.BackendLoadsPath || c.RoleControlPath == c.WindowPath ||
		c.BackendLoadsPath == c.WindowPath {
		return fmt.Errorf("planner-adapter role-control, backend-loads and window paths must differ")
	}
	if c.WindowRetention <= 0 || c.WindowSample <= 0 {
		return fmt.Errorf("planner-adapter window retention/sample must be positive")
	}
	return nil
}
