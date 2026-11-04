/*
 * Copyright 2026 The RouteServer Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Package source provides instance discovery abstractions.
//
// Two implementations are planned:
//   - ConfigSource: loads from the static route-table yaml (existing behavior).
//   - K8sSource: watches InferencePool CRD + Pods for dynamic discovery (GIE §2).
//
// Both feed instances into InstanceManager via the InstanceSink interface.
package source

import (
	"context"

	"route-server/pkg/common/config"
)

// InstanceEndpoint represents a single model-server endpoint discovered by
// a source. It maps directly to config.Route used by InstanceManager.
type InstanceEndpoint struct {
	ID   string
	IP   string
	Port int
	Role string            // prefill / decode / encode (phase 4: from Pod labels)
	Tag  string            // optional SLO tag
	Info map[string]string // static infos
}

// InstanceSink is the interface a source uses to push discovered instances.
// InstanceManager implements this — OnAddInstance / OnRemoveInstance map to
// the existing dynamic-instance-management methods.
type InstanceSink interface {
	// OnAddInstances notifies the sink that new instances were discovered.
	OnAddInstances(instances []*InstanceEndpoint, reason string)
	// OnRemoveInstances notifies the sink that instances were removed.
	OnRemoveInstances(ids []string, reason string)
}

// InstanceSource is the abstraction for instance discovery.
type InstanceSource interface {
	// Start begins instance discovery (blocking or starts background goroutine).
	// Returns when the initial sync is complete or an error occurs.
	Start(ctx context.Context) error
	// HasSynced reports whether the initial list has been received.
	HasSynced() bool
	// Stop gracefully stops the source.
	Stop()
}

// ToRoute converts an InstanceEndpoint to config.Route (InstanceManager's
// internal representation).
func (ep *InstanceEndpoint) ToRoute() *config.Route {
	return &config.Route{
		Ip:          ep.IP,
		Port:        ep.Port,
		Role:        ep.Role,
		StaticInfos: ep.Info,
		Tag:         ep.Tag,
	}
}
