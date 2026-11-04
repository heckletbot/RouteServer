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

package source

import (
	"context"
	"fmt"

	"route-server/pkg/common/config"
	"route-server/pkg/common/logger"
)

// ConfigSource loads instances from the static route-table yaml configuration.
// It implements InstanceSource so the InstanceManager can use it uniformly with
// K8sSource. Start pushes the configured routes into the sink immediately.
type ConfigSource struct {
	routeTable *config.RouteTable
	sink       InstanceSink
	synced     bool
}

// NewConfigSource creates a config-based instance source.
func NewConfigSource(routeTable *config.RouteTable, sink InstanceSink) *ConfigSource {
	return &ConfigSource{
		routeTable: routeTable,
		sink:       sink,
	}
}

// Start pushes the statically configured routes to the sink.
func (s *ConfigSource) Start(_ context.Context) error {
	if s.routeTable == nil {
		return fmt.Errorf("route table is nil")
	}

	var instances []*InstanceEndpoint
	for id, route := range s.routeTable.InstanceRoutes {
		if id == "" {
			continue
		}
		instances = append(instances, &InstanceEndpoint{
			ID:   id,
			IP:   route.Ip,
			Port: route.Port,
			Role: route.Role,
			Tag:  route.Tag,
			Info: route.StaticInfos,
		})
	}

	if len(instances) > 0 {
		s.sink.OnAddInstances(instances, "config-source-init")
	}
	logger.Log().Infof("Config source loaded %d instances from route-table", len(instances))

	s.synced = true
	return nil
}

// HasSynced always returns true after Start (static config is synchronous).
func (s *ConfigSource) HasSynced() bool {
	return s.synced
}

// Stop is a no-op (static config has no background goroutines).
func (s *ConfigSource) Stop() {}
