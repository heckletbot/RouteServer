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

package scheduler

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"route-server/pkg/common/scheduler"
)

func TestSkipCandidate(t *testing.T) {
	blacklist := map[string]interface{}{"blocked": nil}
	allow := map[string]interface{}{"allowed": nil}

	// no blacklist, no allow map: everything is a candidate.
	assert.False(t, scheduler.SkipCandidate("x", nil, nil))
	// blacklisted instance is skipped.
	assert.True(t, scheduler.SkipCandidate("blocked", blacklist, nil))
	// instance outside a non-nil allow map is skipped.
	assert.True(t, scheduler.SkipCandidate("other", nil, allow))
	// instance inside the allow map and not blacklisted is a candidate.
	assert.False(t, scheduler.SkipCandidate("allowed", blacklist, allow))
	// blacklisted wins over allow map (both conditions are ANDed).
	assert.True(t, scheduler.SkipCandidate("allowed", map[string]interface{}{"allowed": nil}, allow))
	// empty (non-nil) allow map: nothing is a candidate.
	assert.True(t, scheduler.SkipCandidate("x", nil, map[string]interface{}{}))
}

func TestRoundRobin_AllowMap(t *testing.T) {
	rr := &RoundRobin{instances: []string{"decode-1", "decode-2"}}

	// Only decode-2 is allowed, so it is always picked. Depending on where the
	// round-robin cursor starts, decode-1 may or may not be walked over first,
	// so `skipped` is not asserted here.
	for i := 0; i < 4; i++ {
		picked, _, err := rr.DispatchRequest(nil, nil, nil,
			map[string]interface{}{"decode-2": nil})
		if err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		assert.Equal(t, "decode-2", picked)
	}

	// An empty allow map blocks everything: no instance, no error.
	picked, _, err := rr.DispatchRequest(nil, nil, nil, map[string]interface{}{})
	assert.NoError(t, err)
	assert.Empty(t, picked)

	// nil allow map keeps the original round-robin behavior.
	picked, _, err = rr.DispatchRequest(nil, nil, nil, nil)
	assert.NoError(t, err)
	assert.NotEmpty(t, picked)
}
