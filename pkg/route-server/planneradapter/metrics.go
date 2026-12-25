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
	"route-server/pkg/common/config"
	"route-server/pkg/common/constant"
)

// plannerMetrics are the vLLM metrics the adapter needs on every PD role:
// the load view itself (running/waiting/kv) and the counters/histograms used for
// throughput and per-request statistics.
//
// Before this list existed, a role only got a subscription when a scheduler
// declared the metric (scheduler.Manager.GetStatsRegistrations) or when Coord
// routing was enabled (instances_manager.initMetricsRegistration). In a
// non-Coord deployment a role with no matching scheduler declaration silently
// lost its stats: prometheusMonitorClient.Init drops a role whose metric
// intersection with the prometheus whitelist is empty (client.go), and
// GetMonitorStats skips roles with no subscribed metric, leaving the per-instance
// gauges at zero. Declaring the metrics here makes the subscription independent
// of both the Coord flag and the scheduler declarations.
var plannerMetrics = []string{
	constant.MetricNumRequestsRunning,
	constant.MetricNumRequestsWaiting,
	constant.MetricKVCacheUsagePerc,
	constant.MetricPromptTokensTotal,
	constant.MetricGenerationTokensTotal,
	constant.MetricPrefixCacheHits,
	constant.MetricRequestSuccessTotal,
	constant.MetricTTFTSeconds,
	constant.MetricTPOTSeconds,
	constant.MetricE2ELatencySeconds,
}

// MetricSubscriptions returns the extra role subscriptions to merge into the
// monitor registration when the adapter is enabled, or nil when it is disabled
// (in which case the pre-existing subscription set is left untouched).
//
// The metrics are declared for prefill and decode explicitly rather than derived
// from the route table: role membership can change at runtime, but the set of
// metrics a PD engine exports does not depend on which side it currently serves.
func MetricSubscriptions(in config.PlannerAdapterConfig) map[string][]string {
	if !NormalizeConfig(in).Enabled {
		return nil
	}
	out := make(map[string][]string, 2)
	for _, role := range []string{constant.Prefill, constant.Decode} {
		metrics := make([]string, len(plannerMetrics))
		copy(metrics, plannerMetrics)
		out[role] = metrics
	}
	return out
}
