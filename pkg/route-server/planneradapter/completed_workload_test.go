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

	"route-server/pkg/common/constant"
	instance_metrics "route-server/pkg/common/instance-metrics"
)

// labeledStats builds a worker whose counters carry the several parallel series
// vLLM exports for labeled metrics (finished_reason on request_success_total).
// The values are the real-world shape: the first series is not the total.
func labeledStats(id, role string) *instance_metrics.ZeroCopyStats {
	numeric := map[string][]*instance_metrics.MetricInfo{
		constant.MetricNumRequestsRunning: {{MetricName: constant.MetricNumRequestsRunning, Value: 2}},
		constant.MetricPromptTokensTotal: {
			{MetricName: constant.MetricPromptTokensTotal, Value: 6000},
			{MetricName: constant.MetricPromptTokensTotal, Value: 4000},
		},
		constant.MetricGenerationTokensTotal: {
			{MetricName: constant.MetricGenerationTokensTotal, Value: 300},
			{MetricName: constant.MetricGenerationTokensTotal, Value: 200},
		},
		// The instance collector keys a labeled metric by its full name including the
		// label set, which is what an exact-name lookup silently missed.
		constant.MetricRequestSuccessTotal + `{finished_reason="stop"}`: {
			{MetricName: constant.MetricRequestSuccessTotal, Value: 7},
		},
		constant.MetricRequestSuccessTotal + `{finished_reason="abort"}`: {
			{MetricName: constant.MetricRequestSuccessTotal, Value: 3},
		},
		// vllm exports the prefix-cache hits as labeled series as well; the first
		// series is not the total here either.
		constant.MetricPrefixCacheHits: {
			{MetricName: constant.MetricPrefixCacheHits, Value: 5000},
			{MetricName: constant.MetricPrefixCacheHits, Value: 1000},
		},
	}
	return statsWithNumeric(id, role, numeric)
}

// labeledStatsAt is the next scrape of a worker: cumulative counters advanced to
// the given totals.
func labeledStatsAt(id, role string, requests, prompt, cached, generation float64) *instance_metrics.ZeroCopyStats {
	numeric := map[string][]*instance_metrics.MetricInfo{
		constant.MetricRequestSuccessTotal: {{
			MetricName: constant.MetricRequestSuccessTotal, Value: requests,
		}},
		constant.MetricPromptTokensTotal: {{
			MetricName: constant.MetricPromptTokensTotal, Value: prompt,
		}},
		constant.MetricPrefixCacheHits: {{
			MetricName: constant.MetricPrefixCacheHits, Value: cached,
		}},
		constant.MetricGenerationTokensTotal: {{
			MetricName: constant.MetricGenerationTokensTotal, Value: generation,
		}},
	}
	return statsWithNumeric(id, role, numeric)
}

func statsWithNumeric(id, role string, numeric map[string][]*instance_metrics.MetricInfo) *instance_metrics.ZeroCopyStats {
	stats := &instance_metrics.ZeroCopyStats{
		Id:           id,
		Role:         role,
		Status:       instance_metrics.Available,
		NumericStats: &numeric,
	}
	stats.UpdateNumericStats(&numeric, time.Now())
	return stats
}

// TestCompletedWorkloadSumsLabeledSeries locks in the fix for the cold-start
// gap: the adapter must report the engines' real completed workload instead of
// zero, and must not under-report by reading only the first labeled series.
func TestCompletedWorkloadSumsLabeledSeries(t *testing.T) {
	registry := &fakeRegistry{
		endpoints: map[string]InstanceEndpoint{
			"p0": {ID: "p0", IP: "7.242.105.78", Port: 8010, Role: "prefill"},
			"d0": {ID: "d0", IP: "7.242.105.78", Port: 8020, Role: "decode"},
		},
		stats: map[string]map[string]instance_metrics.WorkerStats{
			"prefill": {"p0": labeledStats("p0", "prefill")},
			"decode":  {"d0": labeledStats("d0", "decode")},
		},
	}
	adapter, _ := newTestAdapter(t, registry)

	views := adapter.Loads().Workers
	if len(views) != 2 {
		t.Fatalf("Loads() returned %d workers, want 2", len(views))
	}
	for url, view := range views {
		if got := view.PerRequest.Counts.CompletedRequestsTotal; got != 10 {
			t.Fatalf("%s completed_requests_total = %v, want 10 (7+3 across labeled series)", url, got)
		}
		if got := view.PerRequest.Counts.PromptTokensTotal; got != 10000 {
			t.Fatalf("%s prompt_tokens_total = %v, want 10000 (6000+4000)", url, got)
		}
	}

	// The ledger treats the first scrape as a baseline: the already-finished
	// work belongs to no slice. Prime it, then advance the engine counters.
	adapter.Snapshot()
	for role, byID := range registry.stats {
		for id := range byID {
			registry.stats[role][id] = labeledStatsAt(id, role, 20, 20000, 12000, 1000)
		}
	}

	snapshot := adapter.Snapshot()
	got := snapshot.CompletedWorkload
	if got.Requests != 20 {
		t.Errorf("completed_workload.requests = %d, want 20 (10 per worker)", got.Requests)
	}
	if got.InputTokens != 20000 {
		t.Errorf("completed_workload.input_tokens = %d, want 20000", got.InputTokens)
	}
	if got.OutputTokens != 1000 {
		t.Errorf("completed_workload.output_tokens = %d, want 1000", got.OutputTokens)
	}
	// Uncached work is the prompt tokens the engines did not serve from their prefix
	// cache: 20000 prompt tokens minus 12000 hits (6000 per worker).
	if got.UncachedTokens != 8000 {
		t.Errorf("completed_workload.uncached_tokens = %d, want 8000 (20000 prompt - 12000 hits)",
			got.UncachedTokens)
	}
	if got.UncachedTokens >= got.InputTokens {
		t.Error("uncached_tokens did not exclude prefix-cache hits: the planner would read every token as uncached")
	}
	if got.Requests == 0 {
		t.Error("completed_workload.requests is zero: the planner cold-start gate would never see progress")
	}
}

// noCacheStats is labeledStats without the prefix-cache counter: an engine build that
// does not export it must not make the adapter claim the whole prompt was uncached, and
// must not make it claim the opposite either.
func noCacheStats(id, role string) *instance_metrics.ZeroCopyStats {
	numeric := map[string][]*instance_metrics.MetricInfo{
		constant.MetricPromptTokensTotal: {{MetricName: constant.MetricPromptTokensTotal, Value: 1000}},
		constant.MetricRequestSuccessTotal: {
			{MetricName: constant.MetricRequestSuccessTotal, Value: 2},
		},
	}
	return statsWithNumeric(id, role, numeric)
}

// noCacheStatsAt is the next scrape without the prefix-cache counter.
func noCacheStatsAt(id, role string, requests, prompt float64) *instance_metrics.ZeroCopyStats {
	numeric := map[string][]*instance_metrics.MetricInfo{
		constant.MetricPromptTokensTotal: {{MetricName: constant.MetricPromptTokensTotal, Value: prompt}},
		constant.MetricRequestSuccessTotal: {
			{MetricName: constant.MetricRequestSuccessTotal, Value: requests},
		},
	}
	return statsWithNumeric(id, role, numeric)
}

// TestUncachedFallsBackWhenCacheCounterIsAbsent keeps the absent-counter case honest:
// uncached stays equal to the prompt tokens, so nothing is attributed to a cache the
// engine never reported.
func TestUncachedFallsBackWhenCacheCounterIsAbsent(t *testing.T) {
	registry := &fakeRegistry{
		endpoints: map[string]InstanceEndpoint{
			"p0": {ID: "p0", IP: "7.242.105.78", Port: 8010, Role: "prefill"},
			"d0": {ID: "d0", IP: "7.242.105.78", Port: 8020, Role: "decode"},
		},
		stats: map[string]map[string]instance_metrics.WorkerStats{
			"prefill": {"p0": noCacheStats("p0", "prefill")},
			"decode":  {"d0": noCacheStats("d0", "decode")},
		},
	}
	adapter, _ := newTestAdapter(t, registry)
	// Prime the ledger with the first scrape; the next scrape contributes deltas.
	adapter.Snapshot()
	for role, byID := range registry.stats {
		for id := range byID {
			registry.stats[role][id] = noCacheStatsAt(id, role, 4, 2000)
		}
	}
	got := adapter.Snapshot().CompletedWorkload
	if got.InputTokens != 2000 || got.Requests != 4 {
		t.Fatalf("completed_workload = %+v, want input 2000 and requests 4", got)
	}
	if got.UncachedTokens != got.InputTokens {
		t.Errorf("uncached_tokens = %d, want %d when no cache counter is exported",
			got.UncachedTokens, got.InputTokens)
	}
}
