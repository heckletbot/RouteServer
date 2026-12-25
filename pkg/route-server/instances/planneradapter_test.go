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
	"testing"

	"route-server/pkg/common/constant"
	"route-server/pkg/common/utils"
)

func TestApplyRolesMovesInstancesAndRejectsInvalidState(t *testing.T) {
	cfg, scheduleManager, monitorClient := PrepareInstanceManager(t)
	manager, err := NewManager(testConfig(cfg, true), scheduleManager, monitorClient, utils.NewRegularMessageCenter())
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	im := manager.(*InstanceManager)
	clusterService := initMockClusterService(&cfg.RouteTable)
	startTestManager(t, im, clusterService)
	t.Cleanup(im.Stop)

	if got := im.GetInstanceEndpoints(); len(got) != 2 {
		t.Fatalf("GetInstanceEndpoints returned %d endpoints, want 2", len(got))
	}
	if got := im.GetInstanceEndpoints()["p1"].Role; got != constant.Prefill {
		t.Fatalf("p1 role = %s, want %s", got, constant.Prefill)
	}

	// An unavailable instance keeps its unavailable status while its role moves.
	if err = im.ApplyRoles(map[string]string{"p1": constant.Decode}); err != nil {
		t.Fatalf("ApplyRoles p1->decode: %v", err)
	}
	if im.roleLookUp["p1"] != constant.Decode {
		t.Fatalf("roleLookUp[p1] = %s, want %s", im.roleLookUp["p1"], constant.Decode)
	}
	if _, ok := im.unavailable[constant.Decode]["p1"]; !ok {
		t.Fatal("p1 is not in the decode unavailable map")
	}
	if _, ok := im.unavailable[constant.Prefill]["p1"]; ok {
		t.Fatal("p1 is still in the prefill unavailable map")
	}
	if got := im.allInstanceMap["p1"].Stats.GetRole(); got != constant.Decode {
		t.Fatalf("p1 stats role = %s, want %s", got, constant.Decode)
	}
	if got := im.GetInstanceEndpoints()["p1"].Role; got != constant.Decode {
		t.Fatalf("GetInstanceEndpoints p1 role = %s, want %s", got, constant.Decode)
	}

	// An available instance moves between the available tables.
	im.switchToAvailable(im.allInstanceMap["p1"])
	if err = im.ApplyRoles(map[string]string{"p1": constant.Prefill}); err != nil {
		t.Fatalf("ApplyRoles p1->prefill: %v", err)
	}
	if _, ok := im.available[constant.Prefill]["p1"]; !ok {
		t.Fatal("p1 is not in the prefill available map")
	}
	if _, ok := im.available[constant.Decode]["p1"]; ok {
		t.Fatal("p1 is still in the decode available map")
	}

	if err = im.ApplyRoles(map[string]string{"p1": "encode"}); err == nil {
		t.Fatal("ApplyRoles accepted an invalid role")
	}
	if err = im.ApplyRoles(map[string]string{"does-not-exist": constant.Decode}); err == nil {
		t.Fatal("ApplyRoles accepted an unknown instance")
	}
	if im.roleLookUp["p1"] != constant.Prefill {
		t.Fatal("a rejected ApplyRoles mutated the role table")
	}
}
