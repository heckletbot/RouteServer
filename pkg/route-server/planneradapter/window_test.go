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

package planneradapter

import (
	"testing"
	"time"
)

func TestWindowSlicesCoverTheWholeInterval(t *testing.T) {
	ledger := newWindowLedger(time.Hour, time.Second)
	assignment := Assignment{Epoch: "e", Revision: 0,
		Roles: map[string]string{"http://p:1": RolePrefill, "http://d:1": RoleDecode}}
	base := time.Unix(1000, 0)
	for i := 0; i <= 200; i++ {
		at := base.Add(time.Duration(i*3) * time.Second)
		requests := uint64(i / 2)
		work := CompletedWorkload{Requests: requests, InputTokens: requests * 10,
			UncachedTokens: requests * 5, OutputTokens: requests * 4,
			VerifiedOutputTokens: requests * 4, VerifySteps: requests}
		ledger.observe(at, work, [3]uint64{8, 0, 0}, assignment, false, false)
	}
	window, err := ledger.window(1000, 1600, 60)
	if err != nil {
		t.Fatalf("window() error = %v", err)
	}
	if len(window.Slices) != 10 {
		t.Fatalf("slices = %d, want 10", len(window.Slices))
	}
	if !window.Coverage.Complete {
		t.Fatalf("coverage = %+v, want complete", window.Coverage)
	}
	var requests uint64
	for _, slice := range window.Slices {
		if !slice.Observed || !slice.Complete {
			t.Fatalf("slice %d = %+v, want observed and complete", slice.Index, slice)
		}
		requests += slice.Work.Requests
	}
	if requests != window.Work.Requests {
		t.Fatalf("slice requests %d != window requests %d", requests, window.Work.Requests)
	}
	if window.Population.Potential != 8 {
		t.Fatalf("population = %+v, want 8", window.Population)
	}
}

func TestWindowSlicesSumToTheWholeIntervalWithAPartialTail(t *testing.T) {
	ledger := newWindowLedger(time.Hour, time.Second)
	assignment := Assignment{Epoch: "e", Revision: 0,
		Roles: map[string]string{"http://p:1": RolePrefill, "http://d:1": RoleDecode}}
	base := time.Unix(1000, 0)
	for i := 0; i <= 125; i++ {
		at := base.Add(time.Duration(i) * time.Second)
		ledger.observe(at, CompletedWorkload{Requests: uint64(i), InputTokens: uint64(i * 10)},
			[3]uint64{1}, assignment, false, false)
	}
	window, err := ledger.window(1000, 1125, 60)
	if err != nil {
		t.Fatalf("window() error = %v", err)
	}
	if len(window.Slices) != 2 || window.Slices[1].End != 1125 {
		t.Fatalf("slices = %+v, want 2 ending at 1125", window.Slices)
	}
	var requests uint64
	for _, slice := range window.Slices {
		requests += slice.Work.Requests
	}
	if requests != window.Work.Requests {
		t.Fatalf("slice requests %d != window requests %d", requests, window.Work.Requests)
	}
}

func TestWindowRejectsAnEndBeyondTheLatestSample(t *testing.T) {
	ledger := newWindowLedger(time.Hour, time.Second)
	assignment := Assignment{Epoch: "e", Revision: 0,
		Roles: map[string]string{"http://p:1": RolePrefill, "http://d:1": RoleDecode}}
	base := time.Unix(1000, 0)
	for i := 0; i <= 20; i++ {
		ledger.observe(base.Add(time.Duration(i)*time.Second), CompletedWorkload{Requests: uint64(i)},
			[3]uint64{1}, assignment, false, false)
	}
	if _, err := ledger.window(1000, 1030, 10); err == nil {
		t.Fatalf("window() accepted an end newer than the retained samples")
	}
}

func TestWindowRejectsRoleChangeAndMissingStart(t *testing.T) {
	ledger := newWindowLedger(time.Hour, time.Second)
	base := time.Unix(1000, 0)
	first := Assignment{Epoch: "e", Revision: 0, Roles: map[string]string{"http://p:1": RolePrefill}}
	second := Assignment{Epoch: "e", Revision: 1, Roles: map[string]string{"http://p:1": RoleDecode}}
	ledger.observe(base, CompletedWorkload{}, [3]uint64{}, first, false, false)
	ledger.observe(base.Add(30*time.Second), CompletedWorkload{}, [3]uint64{}, second, false, false)
	ledger.observe(base.Add(60*time.Second), CompletedWorkload{}, [3]uint64{}, second, false, false)
	if _, err := ledger.window(1000, 1060, 30); err == nil {
		t.Fatal("expected a role-change rejection")
	}
	if _, err := ledger.window(999, 1060, 30); err == nil {
		t.Fatal("expected a missing-start rejection")
	}
}

func TestWindowRejectsATransientRoleChangeInsideTheInterval(t *testing.T) {
	ledger := newWindowLedger(time.Hour, time.Second)
	base := time.Unix(1000, 0)
	first := Assignment{Epoch: "e", Revision: 0, Roles: map[string]string{"http://p:1": RolePrefill}}
	second := Assignment{Epoch: "e", Revision: 1, Roles: map[string]string{"http://p:1": RoleDecode}}
	ledger.observe(base, CompletedWorkload{}, [3]uint64{}, first, false, false)
	ledger.observe(base.Add(30*time.Second), CompletedWorkload{}, [3]uint64{}, second, false, false)
	ledger.observe(base.Add(60*time.Second), CompletedWorkload{}, [3]uint64{}, first, false, false)
	if _, err := ledger.window(1000, 1060, 30); err == nil {
		t.Fatal("expected a transient role-change rejection")
	}
}

func TestWindowRejectsCounterResetInsideTheInterval(t *testing.T) {
	ledger := newWindowLedger(time.Hour, time.Second)
	assignment := Assignment{Epoch: "e", Revision: 0,
		Roles: map[string]string{"http://d:1": RoleDecode}}
	base := time.Unix(1000, 0)
	ledger.observe(base, CompletedWorkload{Requests: 10, InputTokens: 100, UncachedTokens: 50,
		OutputTokens: 40}, [3]uint64{}, assignment, false, false)
	ledger.observe(base.Add(30*time.Second), CompletedWorkload{Requests: 1, InputTokens: 10,
		UncachedTokens: 5, OutputTokens: 4}, [3]uint64{}, assignment, false, false)
	ledger.observe(base.Add(60*time.Second), CompletedWorkload{Requests: 3, InputTokens: 30,
		UncachedTokens: 15, OutputTokens: 12}, [3]uint64{}, assignment, false, false)
	if _, err := ledger.window(1000, 1060, 30); err == nil {
		t.Fatal("expected a counter-reset rejection")
	}
}
