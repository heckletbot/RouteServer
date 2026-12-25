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
	"fmt"
	"net/http"
	"sort"
	"sync"
	"time"
)

// UpdateError carries the HTTP status the handler must return. The planner
// treats every rejected PUT identically (it reads the registry back and never
// retries), but the status and code make local diagnosis possible.
type UpdateError struct {
	Status int
	Code   string
	Detail string
}

func (e *UpdateError) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Detail)
}

func newUpdateError(status int, code string, format string, args ...interface{}) *UpdateError {
	return &UpdateError{Status: status, Code: code, Detail: fmt.Sprintf(format, args...)}
}

// registry is the epoch/revision compare-and-set state. Roles themselves are not
// cached: they are read from the live instance table on every request, so an
// instance added or removed externally can never be silently "kept alive" by a
// stale adapter cache. That matches the router, whose assignments are derived
// from the live worker registry.
type registry struct {
	mu          sync.Mutex
	epoch       string
	revision    uint64
	drains      map[string]time.Time
	drainWindow time.Duration
	now         func() time.Time
}

func newRegistry(epoch string, drainWindow time.Duration) *registry {
	return &registry{
		epoch:       epoch,
		revision:    0,
		drains:      make(map[string]time.Time),
		drainWindow: drainWindow,
		now:         time.Now,
	}
}

// assignment must be called with r.mu held.
func (r *registry) assignmentLocked(roles map[string]string) Assignment {
	out := make(map[string]string, len(roles))
	for url, role := range roles {
		out[url] = role
	}
	return Assignment{Epoch: r.epoch, Revision: r.revision, Roles: out}
}

// snapshot reads the assignment and the still-active drain ages atomically.
func (r *registry) snapshot(currentRoles func() map[string]string) (Assignment, DrainAge) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.assignmentLocked(currentRoles()), r.drainingLocked()
}

// drainingLocked prunes expired drains and converts the rest to ages in seconds.
func (r *registry) drainingLocked() DrainAge {
	now := r.now()
	out := make(DrainAge, len(r.drains))
	for url, started := range r.drains {
		age := now.Sub(started)
		if age >= r.drainWindow {
			delete(r.drains, url)
			continue
		}
		if age < 0 {
			age = 0
		}
		out[url] = age.Seconds()
	}
	return out
}

// replace performs the compare-and-set update. The order of the checks follows
// the upstream router: epoch+revision first (the controller's view is stale),
// then the expected role map (the assignment moved under the controller), then
// the requested shape. A mismatch is always an error: the planner is expected to
// read the registry back and decide again.
func (r *registry) replace(currentRoles func() map[string]string,
	req PutRequest, apply func(map[string]string) error) (Assignment, []string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	current := currentRoles()
	if req.Epoch != r.epoch || req.Revision != r.revision {
		return Assignment{}, nil, newUpdateError(http.StatusConflict, "stale_controller_epoch_revision",
			"controller sent epoch=%q revision=%d, current epoch=%q revision=%d; reread before deciding",
			req.Epoch, req.Revision, r.epoch, r.revision)
	}
	if !equalRoles(req.Expected, current) {
		return Assignment{}, nil, newUpdateError(http.StatusConflict, "role_assignment_changed",
			"expected role assignment does not match the current one; reread before deciding")
	}
	if len(req.Desired) == 0 {
		return Assignment{}, nil, newUpdateError(http.StatusBadRequest, "invalid_role_assignment",
			"desired must list every worker url")
	}
	if err := checkMembership(current, req.Desired); err != nil {
		return Assignment{}, nil, err
	}
	if err := checkRoles(req.Desired); err != nil {
		return Assignment{}, nil, err
	}
	if apply == nil {
		return Assignment{}, nil, newUpdateError(http.StatusConflict, "role_apply_disabled",
			"planner adapter is shadow-only (apply-role-changes=false); role changes are rejected")
	}

	// The applier validates the whole target state before mutating anything, so a
	// failure leaves the registry revision untouched. Never bump the revision for
	// an assignment that was not applied: the planner would then believe a change
	// is live and stop re-reading.
	if err := apply(req.Desired); err != nil {
		return Assignment{}, nil, newUpdateError(http.StatusInternalServerError, "role_apply_failed",
			"failed to apply the desired role assignment: %v", err)
	}

	now := r.now()
	started := make([]string, 0, len(req.Desired))
	for url, role := range req.Desired {
		switch {
		case current[url] == RoleDecode && role == RolePrefill:
			r.drains[url] = now
			started = append(started, url)
		case current[url] == RolePrefill && role == RoleDecode:
			// A reversed decision before the drain completed: stop reporting it,
			// the worker is back in its old role.
			delete(r.drains, url)
		}
	}
	sort.Strings(started)
	r.revision++
	return r.assignmentLocked(req.Desired), started, nil
}

// checkMembership rejects a desired map whose key set differs from the current
// one, mirroring "role assignment or worker membership changed" upstream.
func checkMembership(current, desired map[string]string) *UpdateError {
	if len(current) != len(desired) {
		return newUpdateError(http.StatusConflict, "worker_membership_changed",
			"desired has %d workers but %d are registered", len(desired), len(current))
	}
	for url := range current {
		if _, ok := desired[url]; !ok {
			return newUpdateError(http.StatusConflict, "worker_membership_changed",
				"desired omits registered worker %s", url)
		}
	}
	for url := range desired {
		if _, ok := current[url]; !ok {
			return newUpdateError(http.StatusConflict, "worker_membership_changed",
				"desired contains unknown worker %s", url)
		}
	}
	return nil
}

// checkRoles validates the role values and keeps at least one worker in each
// role; a state with a single role would make the PD pipeline unusable.
func checkRoles(desired map[string]string) *UpdateError {
	prefill, decode := 0, 0
	for url, role := range desired {
		switch role {
		case RolePrefill:
			prefill++
		case RoleDecode:
			decode++
		default:
			return newUpdateError(http.StatusBadRequest, "invalid_role",
				"worker %s has role %q, must be %q or %q", url, role, RolePrefill, RoleDecode)
		}
	}
	if prefill == 0 || decode == 0 {
		return newUpdateError(http.StatusConflict, "invalid_role_assignment",
			"at least one %s and one %s worker must remain (got %d/%d)",
			RolePrefill, RoleDecode, prefill, decode)
	}
	return nil
}

func equalRoles(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for url, role := range a {
		if b[url] != role {
			return false
		}
	}
	return true
}
