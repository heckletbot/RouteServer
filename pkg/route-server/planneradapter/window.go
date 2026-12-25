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
	"math"
	"sort"
	"sync"
	"time"
)

const windowSchema = "route_server.planner.window.v1"

// WindowPopulation is the time-weighted decode population of one slice or the
// whole window. It is the same three-state population the planner samples every
// poll, but accumulated here so the planner can read it once.
type WindowPopulation struct {
	PCompleted float64 `json:"p_completed"`
	PPending   float64 `json:"p_pending"`
	Potential  float64 `json:"potential"`
	CoveredS   float64 `json:"covered_s"`
}

// WindowSlice is one scoring sub-window. Work is the raw delta of the cumulative
// CompletedWorkload counters, never a rate; the planner normalizes it per request.
type WindowSlice struct {
	Index          int               `json:"index"`
	Start          float64           `json:"start"`
	End            float64           `json:"end"`
	Observed       bool              `json:"observed"`
	Complete       bool              `json:"complete"`
	CoverageS      float64           `json:"coverage_s"`
	MissingS       float64           `json:"missing_s"`
	Work           CompletedWorkload `json:"work"`
	Population     WindowPopulation  `json:"population"`
	Assignment     Assignment        `json:"assignment"`
	Draining       bool              `json:"draining"`
	ObservationCnt int               `json:"observations"`
}

// WindowCoverage describes how much of the requested interval RouteServer
// actually observed. A single average over the interval would hide a scrape
// outage, so the planner sees the missing seconds and refuses to score.
type WindowCoverage struct {
	ObservedS float64 `json:"observed_s"`
	MissingS  float64 `json:"missing_s"`
	Samples   int     `json:"samples"`
	Complete  bool    `json:"complete"`
}

// WindowResponse is the GET /symmetric_pd/window response. It deliberately
// carries raw counters and the same slice boundaries as the planner's
// per-second samples. The planner can compare both paths without re-deriving
// a different average.
type WindowResponse struct {
	Schema     string            `json:"schema"`
	Start      float64           `json:"start"`
	End        float64           `json:"end"`
	SliceSecs  float64           `json:"slice_secs"`
	Assignment Assignment        `json:"assignment"`
	Draining   bool              `json:"draining"`
	Work       CompletedWorkload `json:"work"`
	Population WindowPopulation  `json:"population"`
	Coverage   WindowCoverage    `json:"coverage"`
	Slices     []WindowSlice     `json:"slices"`
}

type windowSample struct {
	at         float64
	work       CompletedWorkload
	population [3]uint64
	assignment Assignment
	draining   bool
	reset      bool
}

type windowLedger struct {
	mu        sync.Mutex
	retention time.Duration
	sample    time.Duration
	samples   []windowSample
}

func newWindowLedger(retention, sample time.Duration) *windowLedger {
	return &windowLedger{retention: retention, sample: sample}
}

func (l *windowLedger) observe(at time.Time, work CompletedWorkload, population [3]uint64,
	assignment Assignment, draining, reset bool) {
	sample := windowSample{
		at: float64(at.UnixNano()) / 1e9, work: work, population: population,
		assignment: assignment, draining: draining, reset: reset,
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if n := len(l.samples); n > 0 && sample.at < l.samples[n-1].at {
		// The clock moved backwards; never make a window appear to cover time twice.
		return
	}
	l.samples = append(l.samples, sample)
	cutoff := sample.at - l.retention.Seconds()
	first := 0
	for first < len(l.samples) && l.samples[first].at < cutoff {
		first++
	}
	if first > 0 {
		l.samples = append([]windowSample(nil), l.samples[first:]...)
	}
}

func (l *windowLedger) snapshot() []windowSample {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]windowSample(nil), l.samples...)
}

func (l *windowLedger) window(start, end, sliceSecs float64) (WindowResponse, error) {
	if !isFinite(start) || !isFinite(end) || !isFinite(sliceSecs) || end <= start || sliceSecs <= 0 {
		return WindowResponse{}, fmt.Errorf("planner window: invalid start/end/slice")
	}
	samples := l.snapshot()
	if len(samples) < 2 {
		return WindowResponse{}, fmt.Errorf("planner window: only %d samples retained", len(samples))
	}
	if start < samples[0].at {
		return WindowResponse{}, fmt.Errorf("planner window: start %.3f precedes retained data %.3f",
			start, samples[0].at)
	}
	if end > samples[len(samples)-1].at+2*l.sample.Seconds() {
		return WindowResponse{}, fmt.Errorf("planner window: end %.3f is newer than retained data",
			end)
	}
	baseline, ok := atOrBefore(samples, start)
	if !ok {
		return WindowResponse{}, fmt.Errorf("planner window: no sample at or before start")
	}
	last, ok := atOrBefore(samples, end)
	if !ok {
		return WindowResponse{}, fmt.Errorf("planner window: no sample at or before end")
	}
	if !sameAssignment(last.assignment, baseline.assignment) {
		return WindowResponse{}, fmt.Errorf("planner window: role assignment changed inside the window")
	}
	for _, sample := range samples {
		if sample.at >= baseline.at && sample.at <= last.at &&
			!sameAssignment(sample.assignment, baseline.assignment) {
			return WindowResponse{}, fmt.Errorf("planner window: role assignment changed inside the window")
		}
	}
	if workRegressed(samples, baseline.at, last.at) || resetBetween(samples, baseline.at, last.at) {
		return WindowResponse{}, fmt.Errorf("planner window: a completed-work counter reset inside the window")
	}
	if last.at <= baseline.at {
		return WindowResponse{}, fmt.Errorf("planner window: no elapsed observation time")
	}

	count := int(math.Floor((end - start) / sliceSecs))
	if count < 2 {
		return WindowResponse{}, fmt.Errorf("planner window: interval has fewer than two slices")
	}
	response := WindowResponse{
		Schema:     windowSchema,
		Start:      start,
		End:        end,
		SliceSecs:  sliceSecs,
		Assignment: last.assignment,
		Draining:   anyDrainingBetween(samples, baseline.at, end),
		Work:       subtractWork(last.work, baseline.work),
		Coverage:   WindowCoverage{Samples: countBetween(samples, baseline.at, end)},
	}
	response.Population = populationBetween(samples, start, end)
	for index := 0; index < count; index++ {
		left := start + float64(index)*sliceSecs
		right := math.Min(left+sliceSecs, end)
		if index == count-1 {
			// The remainder of a non-multiple interval belongs to the last slice:
			// otherwise a few jitter milliseconds become an unobserved extra slice
			// and the slice work no longer sums to the window work.
			right = end
		}
		response.Slices = append(response.Slices, buildSlice(samples, index, left, right,
			last.assignment, l.sample))
	}
	covered := last.at - baseline.at
	response.Coverage.ObservedS = covered
	response.Coverage.MissingS = math.Max(0, end-start-covered)
	response.Coverage.Complete = response.Coverage.MissingS <= math.Max(2*sliceSecs, .05*(end-start))
	for _, slice := range response.Slices {
		if !slice.Complete {
			response.Coverage.Complete = false
		}
	}
	return response, nil
}

func buildSlice(samples []windowSample, index int, start, end float64, assignment Assignment,
	sample time.Duration) WindowSlice {
	out := WindowSlice{Index: index, Start: start, End: end, Assignment: assignment}
	base, hasBase := atOrBefore(samples, start)
	last, hasLast := atOrBefore(samples, end)
	if !hasBase || !hasLast || last.at <= base.at {
		out.MissingS = end - start
		return out
	}
	out.Observed = true
	out.CoverageS = last.at - base.at
	out.MissingS = math.Max(0, end-start-out.CoverageS)
	out.Complete = out.MissingS <= math.Max(2*sample.Seconds(), .05*(end-start))
	out.Work = subtractWork(last.work, base.work)
	out.Population = populationBetween(samples, start, end)
	out.ObservationCnt = countBetween(samples, start, end)
	if !sameAssignment(last.assignment, assignment) || !sameAssignment(base.assignment, assignment) ||
		last.draining {
		out.Complete = false
	}
	return out
}

func populationBetween(samples []windowSample, start, end float64) WindowPopulation {
	var totals [3]float64
	covered := 0.0
	for index := 0; index+1 < len(samples); index++ {
		left, right := samples[index], samples[index+1]
		a, b := math.Max(left.at, start), math.Min(right.at, end)
		if b <= a {
			continue
		}
		seconds := b - a
		totals[0] += seconds * float64(left.population[0])
		totals[1] += seconds * float64(left.population[1])
		covered += seconds
	}
	if covered <= 0 {
		return WindowPopulation{}
	}
	return WindowPopulation{
		PCompleted: totals[0] / covered,
		PPending:   totals[1] / covered,
		Potential:  (totals[0] + totals[1]) / covered,
		CoveredS:   covered,
	}
}

func anyDrainingBetween(samples []windowSample, start, end float64) bool {
	for _, sample := range samples {
		if sample.at >= start && sample.at <= end && sample.draining {
			return true
		}
	}
	return false
}

func countBetween(samples []windowSample, start, end float64) int {
	count := 0
	for _, sample := range samples {
		if sample.at >= start && sample.at <= end {
			count++
		}
	}
	return count
}

func atOrBefore(samples []windowSample, at float64) (windowSample, bool) {
	index := sort.Search(len(samples), func(i int) bool { return samples[i].at > at })
	if index == 0 {
		return windowSample{}, false
	}
	return samples[index-1], true
}

func resetBetween(samples []windowSample, start, end float64) bool {
	for _, sample := range samples {
		if sample.reset && sample.at >= start && sample.at <= end {
			return true
		}
	}
	return false
}

func workRegressed(samples []windowSample, start, end float64) bool {
	previous, seen := CompletedWorkload{}, false
	for _, sample := range samples {
		if sample.at < start || sample.at > end {
			continue
		}
		if seen && (sample.work.Requests < previous.Requests ||
			sample.work.InputTokens < previous.InputTokens ||
			sample.work.UncachedTokens < previous.UncachedTokens ||
			sample.work.OutputTokens < previous.OutputTokens ||
			sample.work.VerifiedOutputTokens < previous.VerifiedOutputTokens ||
			sample.work.VerifySteps < previous.VerifySteps ||
			sample.work.CausalAttentionPairs < previous.CausalAttentionPairs ||
			sample.work.VisionMatmulFlops < previous.VisionMatmulFlops ||
			sample.work.ImageAttentionPairs < previous.ImageAttentionPairs) {
			return true
		}
		previous, seen = sample.work, true
	}
	return false
}

func subtractWork(current, previous CompletedWorkload) CompletedWorkload {
	return CompletedWorkload{
		Requests:             positiveSubtract(current.Requests, previous.Requests),
		InputTokens:          positiveSubtract(current.InputTokens, previous.InputTokens),
		UncachedTokens:       positiveSubtract(current.UncachedTokens, previous.UncachedTokens),
		CausalAttentionPairs: math.Max(0, current.CausalAttentionPairs-previous.CausalAttentionPairs),
		OutputTokens:         positiveSubtract(current.OutputTokens, previous.OutputTokens),
		VerifiedOutputTokens: positiveSubtract(current.VerifiedOutputTokens, previous.VerifiedOutputTokens),
		VerifySteps:          positiveSubtract(current.VerifySteps, previous.VerifySteps),
		VisionMatmulFlops:    math.Max(0, current.VisionMatmulFlops-previous.VisionMatmulFlops),
		ImageAttentionPairs:  math.Max(0, current.ImageAttentionPairs-previous.ImageAttentionPairs),
	}
}

func positiveSubtract(current, previous uint64) uint64 {
	if current <= previous {
		return 0
	}
	return current - previous
}

func isFinite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}

func sameAssignment(left, right Assignment) bool {
	if left.Epoch != right.Epoch || left.Revision != right.Revision || len(left.Roles) != len(right.Roles) {
		return false
	}
	for url, role := range left.Roles {
		if right.Roles[url] != role {
			return false
		}
	}
	return true
}
