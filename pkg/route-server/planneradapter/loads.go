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
	"strings"
	"time"

	"route-server/pkg/common/constant"
	instance_metrics "route-server/pkg/common/instance-metrics"
)

// Loads builds the GET /backend/loads response. Every registered worker gets an
// entry: the planner compares the worker set with the role map
// (transition_guard) and treats a missing worker as an error.
func (a *Adapter) Loads() LoadsResponse {
	endpoints, _ := a.current()
	statsByRole := a.source.GetAllInstanceStats()
	now := a.now()

	out := LoadsResponse{Workers: make(map[string]LoadView, len(endpoints))}
	for url, ep := range endpoints {
		var stats instance_metrics.WorkerStats
		if byID, ok := statsByRole[ep.Role]; ok {
			stats = byID[ep.ID]
		}
		out.Workers[url] = a.buildLoadView(url, ep.Role, stats, now)
	}
	return out
}

// buildLoadView maps the vLLM gauges/counters the monitor stores onto the
// router's BackendLoadView. Fields that would require a router-side reservation
// ledger stay zero and are documented in AdapterInfo.Notes; they are not guessed
// from unrelated vLLM metrics.
func (a *Adapter) buildLoadView(url string, role string, stats instance_metrics.WorkerStats, now time.Time) LoadView {
	view := LoadView{
		Status:       "missing",
		WorkloadMode: workloadModeApprox,
		Role:         role,
	}

	var running, waiting float64
	if stats != nil {
		if v, ok := metricValue(stats, constant.MetricNumRequestsRunning); ok {
			running = v
			view.Observation = &LoadObservation{Running: &running}
		}
		if v, ok := metricValue(stats, constant.MetricNumRequestsWaiting); ok {
			waiting = v
			if view.Observation == nil {
				view.Observation = &LoadObservation{}
			}
			view.Observation.Waiting = &waiting
		}
		if v, ok := metricValue(stats, constant.MetricKVCacheUsagePerc); ok {
			view.KVCacheUsagePerc = &v
		}
		if view.Observation != nil {
			// Approximate the router's active request counters with the vLLM
			// running gauge; see the package notes for the semantic gap.
			if role == RolePrefill {
				view.ActivePrefillReqs = nonNegativeCount(running)
			} else {
				view.ActiveDecodeReqs = nonNegativeCount(running)
			}
		}

		sampleTime := stats.GetTimeStamp()
		if !sampleTime.IsZero() {
			age := now.Sub(sampleTime)
			if age < 0 {
				age = 0
			}
			ageMs := uint64(age.Milliseconds())
			view.SampleAgeMs = &ageMs
			view.Status = "fresh"
			if age > DefaultSampleStaleness {
				view.Status = "stale"
			}
		}

		// 带标签的计数器会有多条并列序列（vllm:request_success_total 的 finished_reason），
		// metricValue 只取第一条会漏掉大部分完成量（实测 completed 恒为 0），故按名求和。
		prompt := metricTotal(stats, constant.MetricPromptTokensTotal)
		generation := metricTotal(stats, constant.MetricGenerationTokensTotal)
		completed := metricTotal(stats, constant.MetricRequestSuccessTotal)
		cached := metricTotal(stats, constant.MetricPrefixCacheHits)
		sampleAt := stats.GetTimeStamp()
		if sampleAt.IsZero() {
			sampleAt = now
		}
		view.Throughput = a.loads.observe(url, sampleAt, prompt, generation, completed)

		view.PerRequest = PerRequestHistograms{
			TTFT: histogramSummary(stats, constant.MetricTTFTSeconds),
			TPOT: histogramSummary(stats, constant.MetricTPOTSeconds),
			E2E:  histogramSummary(stats, constant.MetricE2ELatencySeconds),
			Counts: PerRequestCounters{
				PromptTokensTotal:      prompt,
				GenerationTokensTotal:  generation,
				CompletedRequestsTotal: completed,
				PrefixCacheHitsTotal:   cached,
			},
		}
	}
	return view
}

// metricTotal sums every parallel series of one counter. Labeled counters such as
// vllm:request_success_total (finished_reason) export several samples; taking only
// the first reports a fraction of the real total, which made the adapter report
// zero completed requests while the engines kept finishing them.
// metricTotal sums every series of a metric under any keying. A labeled metric is keyed
// by its name with the label set (vllm:request_success_total{finished_reason="stop"}), so
// an exact-name lookup finds nothing; that is why the completion count stayed zero while
// the prompt-token counter (unlabeled) already reported real traffic.
func metricTotal(stats instance_metrics.WorkerStats, key string) float64 {
	total := 0.0
	if keys := stats.GetNumericStatKeys(); keys != nil {
		for _, name := range *keys {
			if name != key && !strings.HasPrefix(name, key+"{") {
				continue
			}
			for _, info := range stats.GetNumericStat(name) {
				if info != nil {
					total += info.Value
				}
			}
		}
		return total
	}
	for _, info := range stats.GetNumericStat(key) {
		if info != nil {
			total += info.Value
		}
	}
	return total
}

// metricValue returns the first sample of a scalar metric. vLLM exposes these
// gauges/counters without labels per engine, so there is exactly one sample.
func metricValue(stats instance_metrics.WorkerStats, key string) (float64, bool) {
	infos := stats.GetNumericStat(key)
	if len(infos) == 0 || infos[0] == nil {
		return 0, false
	}
	return infos[0].Value, true
}

func histogramSummary(stats instance_metrics.WorkerStats, key string) *HistogramSummary {
	infos := stats.GetNumericStat(key)
	if len(infos) == 0 || infos[0] == nil || infos[0].Histogram == nil {
		return nil
	}
	return &HistogramSummary{
		Count:      infos[0].Histogram.Count,
		SumSeconds: infos[0].Histogram.Sum,
	}
}

func nonNegativeCount(v float64) uint64 {
	if v <= 0 {
		return 0
	}
	return uint64(v)
}
