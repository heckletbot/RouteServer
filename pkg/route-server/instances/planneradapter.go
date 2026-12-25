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

package instances

import (
	"fmt"
	"sort"

	"route-server/pkg/common/client"
	"route-server/pkg/common/constant"
	instance_metrics "route-server/pkg/common/instance-metrics"
	"route-server/pkg/route-server/planneradapter"

	"sync/atomic"
)

// GetInstanceEndpoints returns the role registry view the planner adapter serves
// on GET /symmetric_pd/roles. It is a fresh copy on every call.
func (m *InstanceManager) GetInstanceEndpoints() map[string]planneradapter.InstanceEndpoint {
	m.routeMapMutex.RLock()
	defer m.routeMapMutex.RUnlock()
	out := make(map[string]planneradapter.InstanceEndpoint, len(m.allInstanceMap))
	for id, instance := range m.allInstanceMap {
		role := m.roleLookUp[id]
		if role == "" {
			role = instance.Stats.GetRole()
		}
		out[id] = planneradapter.InstanceEndpoint{
			ID:   id,
			IP:   instance.IP,
			Port: instance.Port,
			Role: role,
		}
	}
	return out
}

// ApplyRoles moves instances between prefill and decode. The adapter calls it
// only after the whole target state has been validated, so a rejected update
// leaves the instance tables untouched.
func (m *InstanceManager) ApplyRoles(rolesByInstanceID map[string]string) error {
	if len(rolesByInstanceID) == 0 {
		return nil
	}
	for id, role := range rolesByInstanceID {
		if role != constant.Prefill && role != constant.Decode {
			return fmt.Errorf("planner-adapter: instance %s has invalid role %q", id, role)
		}
	}

	m.routeMapMutex.Lock()
	for id := range rolesByInstanceID {
		instance, ok := m.allInstanceMap[id]
		if !ok || instance == nil {
			m.routeMapMutex.Unlock()
			return fmt.Errorf("planner-adapter: instance %s is not registered", id)
		}
		oldRole := m.roleLookUp[id]
		if oldRole == rolesByInstanceID[id] {
			continue
		}
		if _, ok := m.available[oldRole][id]; !ok {
			if _, ok := m.unavailable[oldRole][id]; !ok {
				m.routeMapMutex.Unlock()
				return fmt.Errorf("planner-adapter: instance %s is absent from role %s tables", id, oldRole)
			}
		}
	}

	for id, newRole := range rolesByInstanceID {
		instance := m.allInstanceMap[id]
		oldRole := m.roleLookUp[id]
		if oldRole == newRole {
			continue
		}

		wasAvailable := false
		if _, ok := m.available[oldRole][id]; ok {
			wasAvailable = true
			delete(m.available[oldRole], id)
		} else {
			delete(m.unavailable[oldRole], id)
		}
		delete(m.availableMap, id)
		delete(m.unavailableMap, id)

		if m.available[newRole] == nil {
			m.available[newRole] = make(map[string]*client.Instance)
			m.unavailable[newRole] = make(map[string]*client.Instance)
			val := atomic.Value{}
			roleStats := make(map[string]instance_metrics.WorkerStats)
			val.Store(&roleStats)
			m.availableStats[newRole] = &val
			unavailableVal := atomic.Value{}
			roleUnavailableStats := make(map[string]instance_metrics.WorkerStats)
			unavailableVal.Store(&roleUnavailableStats)
			m.unavailableStats[newRole] = &unavailableVal
			m.roleInstanceSize[newRole] = 0
			seen := false
			for _, role := range m.seenRoles {
				if role == newRole {
					seen = true
					break
				}
			}
			if !seen {
				m.seenRoles = append(m.seenRoles, newRole)
				sort.Strings(m.seenRoles)
			}
		}

		if wasAvailable {
			m.available[newRole][id] = instance
			m.availableMap[id] = instance
		} else {
			m.unavailable[newRole][id] = instance
			m.unavailableMap[id] = instance
		}
		m.roleLookUp[id] = newRole
		if m.roleInstanceSize[oldRole] > 0 {
			m.roleInstanceSize[oldRole]--
		}
		m.roleInstanceSize[newRole]++
		if workerStats, ok := instance.Stats.(*instance_metrics.ZeroCopyStats); ok {
			workerStats.SetRole(newRole)
		} else {
			instance.Stats.SetRole(newRole)
		}
	}

	m.healthChangesSync()
	m.routeMapMutex.Unlock()

	m.routeMapMutex.RLock()
	if m.schedulerManager != nil {
		m.schedulerManager.UpdateFallbackAlgoStats(m.getAllInstanceStatsNoLock())
	}
	if m.leaderHealthChecker != nil {
		m.leaderHealthChecker.OnAllInstancesRenewed(m.availableMap, m.unavailableMap)
	}
	m.routeMapMutex.RUnlock()
	return nil
}
