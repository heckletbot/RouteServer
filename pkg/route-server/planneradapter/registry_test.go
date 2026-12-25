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
	"encoding/json"
	"errors"
	"testing"
	"time"
)

type fakeCluster struct {
	roles map[string]string
	// applied records the last accepted assignment so tests can assert that a
	// rejected update never reached the applier.
	applied map[string]string
}

func (f *fakeCluster) current() map[string]string {
	out := make(map[string]string, len(f.roles))
	for url, role := range f.roles {
		out[url] = role
	}
	return out
}

func (f *fakeCluster) apply(desired map[string]string) error {
	f.applied = make(map[string]string, len(desired))
	for url, role := range desired {
		f.applied[url] = role
	}
	f.roles = f.currentFrom(desired)
	return nil
}

func (f *fakeCluster) currentFrom(desired map[string]string) map[string]string {
	out := make(map[string]string, len(desired))
	for url, role := range desired {
		out[url] = role
	}
	return out
}

func newTestRegistry(drainWindow time.Duration) *registry {
	r := newRegistry("epoch-1", drainWindow)
	r.now = func() time.Time { return time.Unix(1000, 0) }
	return r
}

func TestRegistryRejectsStaleEpochOrRevision(t *testing.T) {
	c := &fakeCluster{roles: map[string]string{
		"http://p:1": RolePrefill,
		"http://d:2": RoleDecode,
	}}
	r := newTestRegistry(time.Minute)

	_, _, err := r.replace(c.current, PutRequest{
		Epoch:    "epoch-1",
		Revision: 7,
		Expected: c.current(),
		Desired:  c.current(),
	}, c.apply)
	var updateErr *UpdateError
	if !errors.As(err, &updateErr) || updateErr.Status != 409 || updateErr.Code != "stale_controller_epoch_revision" {
		t.Fatalf("expected stale epoch/revision 409, got %v", err)
	}
	if c.applied != nil {
		t.Fatalf("rejected update must not reach the applier")
	}
}

func TestRegistryRejectsChangedExpectedRoles(t *testing.T) {
	c := &fakeCluster{roles: map[string]string{
		"http://p:1": RolePrefill,
		"http://d:2": RoleDecode,
	}}
	r := newTestRegistry(time.Minute)

	expected := map[string]string{"http://p:1": RolePrefill, "http://d:2": RolePrefill}
	_, _, err := r.replace(c.current, PutRequest{
		Epoch:    "epoch-1",
		Revision: 0,
		Expected: expected,
		Desired:  c.current(),
	}, c.apply)
	var updateErr *UpdateError
	if !errors.As(err, &updateErr) || updateErr.Code != "role_assignment_changed" {
		t.Fatalf("expected role_assignment_changed, got %v", err)
	}
}

func TestRegistryRejectsMembershipAndSingleRole(t *testing.T) {
	c := &fakeCluster{roles: map[string]string{
		"http://p:1": RolePrefill,
		"http://d:2": RoleDecode,
	}}
	r := newTestRegistry(time.Minute)

	_, _, err := r.replace(c.current, PutRequest{
		Epoch:    "epoch-1",
		Revision: 0,
		Expected: c.current(),
		Desired:  map[string]string{"http://p:1": RolePrefill, "http://d:2": RolePrefill, "http://x:3": RoleDecode},
	}, c.apply)
	var updateErr *UpdateError
	if !errors.As(err, &updateErr) || updateErr.Code != "worker_membership_changed" {
		t.Fatalf("expected worker_membership_changed, got %v", err)
	}

	_, _, err = r.replace(c.current, PutRequest{
		Epoch:    "epoch-1",
		Revision: 0,
		Expected: c.current(),
		Desired:  map[string]string{"http://p:1": RolePrefill, "http://d:2": RolePrefill},
	}, c.apply)
	if !errors.As(err, &updateErr) || updateErr.Code != "invalid_role_assignment" {
		t.Fatalf("expected invalid_role_assignment, got %v", err)
	}
}

func TestRegistryAppliesAndBumpsRevision(t *testing.T) {
	c := &fakeCluster{roles: map[string]string{
		"http://p:1": RolePrefill,
		"http://d:2": RoleDecode,
	}}
	r := newTestRegistry(time.Minute)

	desired := map[string]string{"http://p:1": RoleDecode, "http://d:2": RolePrefill}
	assignment, started, err := r.replace(c.current, PutRequest{
		Epoch:    "epoch-1",
		Revision: 0,
		Expected: c.current(),
		Desired:  desired,
	}, c.apply)
	if err != nil {
		t.Fatalf("replace() error = %v", err)
	}
	if assignment.Revision != 1 || assignment.Epoch != "epoch-1" {
		t.Fatalf("unexpected assignment %+v", assignment)
	}
	if len(started) != 1 || started[0] != "http://d:2" {
		t.Fatalf("expected the decode->prefill worker to start draining, got %v", started)
	}
	_, draining := r.snapshot(c.current)
	if _, ok := draining["http://d:2"]; !ok {
		t.Fatalf("expected http://d:2 in draining, got %v", draining)
	}
	// The next CAS must use the new revision.
	if _, _, err := r.replace(c.current, PutRequest{
		Epoch:    "epoch-1",
		Revision: 0,
		Expected: c.current(),
		Desired:  c.current(),
	}, c.apply); err == nil {
		t.Fatalf("expected the old revision to be rejected after a successful update")
	}
}

func TestRegistryDrainExpires(t *testing.T) {
	c := &fakeCluster{roles: map[string]string{
		"http://p:1": RolePrefill,
		"http://d:2": RoleDecode,
	}}
	r := newTestRegistry(time.Minute)
	now := time.Unix(1000, 0)

	if _, _, err := r.replace(c.current, PutRequest{
		Epoch: "epoch-1", Revision: 0, Expected: c.current(),
		Desired: map[string]string{"http://p:1": RolePrefill, "http://d:2": RolePrefill},
	}, c.apply); err != nil {
		// desired has two prefill workers, so this must be rejected, not applied.
		var updateErr *UpdateError
		if !errors.As(err, &updateErr) || updateErr.Code != "invalid_role_assignment" {
			t.Fatalf("expected invalid_role_assignment, got %v", err)
		}
	} else {
		t.Fatalf("expected a single-role assignment to be rejected")
	}

	// Use a valid 3-worker cluster to create a drain, then advance the clock.
	c = &fakeCluster{roles: map[string]string{
		"http://p:1": RolePrefill,
		"http://d:2": RoleDecode,
		"http://d:3": RoleDecode,
	}}
	desired := map[string]string{"http://p:1": RolePrefill, "http://d:2": RoleDecode, "http://d:3": RolePrefill}
	if _, _, err := r.replace(c.current, PutRequest{
		Epoch: "epoch-1", Revision: 0, Expected: c.current(), Desired: desired,
	}, c.apply); err != nil {
		t.Fatalf("replace() error = %v", err)
	}
	_, draining := r.snapshot(c.current)
	if _, ok := draining["http://d:3"]; !ok {
		t.Fatalf("expected http://d:3 to be draining")
	}
	r.now = func() time.Time { return now.Add(2 * time.Minute) }
	if _, draining = r.snapshot(c.current); len(draining) != 0 {
		t.Fatalf("expected the drain to expire, got %v", draining)
	}
}

func TestAssignmentMarshalsExactlyThreeKeys(t *testing.T) {
	raw, err := json.Marshal(Assignment{
		Epoch:    "e",
		Revision: 3,
		Roles:    map[string]string{"http://p:1": RolePrefill},
	})
	if err != nil {
		t.Fatalf("marshal error = %v", err)
	}
	var decoded map[string]interface{}
	if err = json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal error = %v", err)
	}
	if len(decoded) != 3 {
		t.Fatalf("assignment must have exactly epoch/revision/roles, got %s", raw)
	}
	for _, key := range []string{"epoch", "revision", "roles"} {
		if _, ok := decoded[key]; !ok {
			t.Fatalf("assignment is missing %q: %s", key, raw)
		}
	}
}
