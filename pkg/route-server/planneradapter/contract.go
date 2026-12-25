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

// Role values use the router's serde(snake_case) names. The planner rejects any
// other value (split_controller.node_assignment compares the value set with
// {'prefill', 'decode'}), so this is not configurable.
const (
	RolePrefill = "prefill"
	RoleDecode  = "decode"

	// workloadMode is reported in each load view. The upstream router reports a
	// reservation-based mode; RouteServer only has vLLM gauges, and this string
	// keeps that difference explicit in the payload.
	workloadModeApprox = "route_server_vllm_gauges"
)

// Assignment is the role registry snapshot. It must serialize to exactly the
// three keys epoch/revision/roles: router_client.cas_update confirms success
// with `response['assignment'] == dict(epoch=..., revision=…, roles=…)`, i.e. a
// value comparison of the whole object.
type Assignment struct {
	Epoch    string            `json:"epoch"`
	Revision uint64            `json:"revision"`
	Roles    map[string]string `json:"roles"`
}

// CompletedWorkload mirrors the router's WorkloadSums. RouteServer has no
// router-side completion ledger, so every counter is reported as zero (see the
// adapter notes in Snapshot.Adapter); the planner's workload_delta therefore
// observes no completed work rather than an invented mix.
type CompletedWorkload struct {
	Requests             uint64  `json:"requests"`
	InputTokens          uint64  `json:"input_tokens"`
	UncachedTokens       uint64  `json:"uncached_tokens"`
	CausalAttentionPairs float64 `json:"causal_attention_pairs"`
	OutputTokens         uint64  `json:"output_tokens"`
	VerifiedOutputTokens uint64  `json:"verified_output_tokens"`
	VerifySteps          uint64  `json:"verify_steps"`
	VisionMatmulFlops    float64 `json:"vision_matmul_flops"`
	ImageAttentionPairs  float64 `json:"image_attention_pairs"`
}

// decodePopulationFields is compared for equality by
// policy/workload.population_mean; the order is part of the contract.
var decodePopulationFields = [3]string{"p_completed", "p_pending", "unknown"}

// DecodePopulation mirrors the router's per-worker decode execution states.
// RouteServer does not keep a per-request execution ledger, so Workers is always
// empty: that is the router's own representation of "no decode work observed",
// and it avoids fabricating p_completed/p_pending values.
type DecodePopulation struct {
	Fields  []string             `json:"fields"`
	Workers map[string][3]uint64 `json:"workers"`
}

// DrainAge is reported as seconds since the decode->prefill move was accepted.
type DrainAge map[string]float64

// AdapterInfo is extra, top-level metadata. The planner only reads known keys of
// the snapshot, so this is informational. It makes the gaps of this adapter
// visible in the exact response the planner polls, which is easier to diagnose
// than a source comment.
type AdapterInfo struct {
	Name             string   `json:"name"`
	ApplyRoleChanges bool     `json:"apply_role_changes"`
	Notes            []string `json:"notes"`
}

// Snapshot is the GET response of the role registry.
type Snapshot struct {
	Assignment        Assignment        `json:"assignment"`
	CompletedWorkload CompletedWorkload `json:"completed_workload"`
	DecodePopulation  DecodePopulation  `json:"decode_population"`
	Draining          DrainAge          `json:"draining"`
	Adapter           AdapterInfo       `json:"adapter"`
}

// PutRequest is the body of a role update. Field names and semantics follow
// prepared.rs::ReplaceRoles: all four fields are required, unknown fields are
// rejected, and Expected is compared as a whole map with the current roles.
type PutRequest struct {
	Epoch    string            `json:"epoch"`
	Revision uint64            `json:"revision"`
	Expected map[string]string `json:"expected"`
	Desired  map[string]string `json:"desired"`
}

// PutResponse is what the upstream router returns from a role update: the new
// assignment plus the workers whose drain window has just started. The planner
// only inspects `assignment`.
type PutResponse struct {
	Assignment Assignment `json:"assignment"`
	Draining   []string   `json:"draining"`
}

// LoadObservation mirrors the router's observation of one engine sample. Only
// running/waiting are observable here; uncached_tokens would require a
// router-side token reservation, so it is null.
type LoadObservation struct {
	UncachedTokens *float64 `json:"uncached_tokens"`
	Running        *float64 `json:"running"`
	Waiting        *float64 `json:"waiting"`
}

// HistogramSummary carries the raw count/sum of a vLLM histogram, which is what
// per-request latency statistics are computed from.
type HistogramSummary struct {
	Count      float64 `json:"count"`
	SumSeconds float64 `json:"sum_seconds"`
}

// PerRequestHistograms exposes the raw histograms used for per-request stats.
// A nil summary means the metric was not subscribed or not scraped.
type PerRequestHistograms struct {
	TTFT   *HistogramSummary  `json:"ttft,omitempty"`
	TPOT   *HistogramSummary  `json:"tpot,omitempty"`
	E2E    *HistogramSummary  `json:"e2e,omitempty"`
	Counts PerRequestCounters `json:"counters"`
}

// PerRequestCounters carries the raw vLLM counters from which per-request
// averages are computed (e.g. average input tokens =
// prompt_tokens_total / completed_requests_total). A missing metric is reported
// as 0, the same value vLLM reports before the first request.
type PerRequestCounters struct {
	PromptTokensTotal      float64 `json:"prompt_tokens_total"`
	GenerationTokensTotal  float64 `json:"generation_tokens_total"`
	CompletedRequestsTotal float64 `json:"completed_requests_total"`
	// PrefixCacheHitsTotal is the prompt tokens the engine served from its prefix cache,
	// in the same unit as PromptTokensTotal.
	PrefixCacheHitsTotal float64 `json:"prefix_cache_hits_total"`
}

// Throughput holds the rates derived from consecutive counter samples. The
// window is the elapsed time between the two samples, which is bounded by the
// scrape interval; ThroughputWindow is only informational.
type Throughput struct {
	WindowSeconds          float64 `json:"window_seconds"`
	PromptTokensPerSecond  float64 `json:"prompt_tokens_per_second"`
	OutputTokensPerSecond  float64 `json:"output_tokens_per_second"`
	CompletedReqsPerSecond float64 `json:"completed_requests_per_second"`
}

// LoadView mirrors state.rs::BackendLoadView field for field (snake_case), then
// adds RouteServer-specific extras. The planner reads `active_prefill_reqs` and
// `unknown_prefill_reqs` (transition_guard) and the whole object is copied by
// adjusted_loads, so all contract keys must be present.
//
// RouteServer has no reservation ledger: ActivePrefillReqs/ActiveDecodeReqs are
// the vLLM running gauge and the remaining reservation fields are zero. This is
// reported through the adapter notes rather than presented as a reservation.
type LoadView struct {
	Observation            *LoadObservation `json:"observation"`
	Status                 string           `json:"status"`
	SampleAgeMs            *uint64          `json:"sample_age_ms"`
	ReservedUncachedTokens uint64           `json:"reserved_uncached_tokens"`
	ActivePrefillReqs      uint64           `json:"active_prefill_reqs"`
	ActiveDecodeReqs       uint64           `json:"active_decode_reqs"`
	UnknownPrefillReqs     uint64           `json:"unknown_prefill_reqs"`
	ProgressObservedReqs   uint64           `json:"progress_observed_reqs"`
	WorkloadMode           string           `json:"workload_mode"`
	UnknownRetiredReqs     uint64           `json:"unknown_retired_reqs"`

	// Extras, not part of the upstream contract but useful to operators.
	Role             string               `json:"role"`
	KVCacheUsagePerc *float64             `json:"kv_cache_usage_perc"`
	Throughput       Throughput           `json:"throughput"`
	PerRequest       PerRequestHistograms `json:"per_request"`
}

// LoadsResponse is the GET response of the load snapshot.
type LoadsResponse struct {
	Workers map[string]LoadView `json:"workers"`
}
