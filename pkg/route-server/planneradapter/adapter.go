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
	"os"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"route-server/pkg/common/config"
	instance_metrics "route-server/pkg/common/instance-metrics"
	"route-server/pkg/common/logger"
)

// InstanceEndpoint is the adapter's view of one registered engine. The ID is the
// route-table key; it is what the role applier uses to move the instance between
// the per-role instance tables.
type InstanceEndpoint struct {
	ID   string
	IP   string
	Port int
	Role string
}

// InstanceRegistry is the part of the instance manager the adapter needs. It is
// kept as an interface here so this package does not import (and cannot create an
// import cycle with) pkg/route-server/instances.
type InstanceRegistry interface {
	// GetInstanceEndpoints returns every registered instance, available or not:
	// the upstream registry's assignment also lists unhealthy workers.
	GetInstanceEndpoints() map[string]InstanceEndpoint
	// GetAllInstanceStats returns role -> instance id -> stats, the same shape the
	// scheduler and the monitor use.
	GetAllInstanceStats() map[string]map[string]instance_metrics.WorkerStats
	// ApplyRoles moves instances between roles. It must validate the whole target
	// state before mutating anything so that a rejected update leaves the
	// registry untouched.
	ApplyRoles(rolesByInstanceID map[string]string) error
}

// Adapter serves the planner contract on top of the instance manager.
type Adapter struct {
	cfg    Config
	source InstanceRegistry

	registry *registry
	loads    *loadTracker
	workload *workloadLedger
	window   *windowLedger
	scrape   sync.Mutex

	token    string
	tokenErr error

	now func() time.Time
}

// New builds the adapter. A nil adapter means the feature is disabled. A
// missing/unreadable role-control token does not fail startup: the role
// endpoints then answer 503 with a precise reason, while the load endpoint keeps
// working (the upstream load endpoint is unauthenticated).
func New(in config.PlannerAdapterConfig, source InstanceRegistry) (*Adapter, error) {
	cfg := NormalizeConfig(in)
	if !cfg.Enabled {
		return nil, nil
	}
	if source == nil {
		return nil, fmt.Errorf("planner-adapter: instance registry is nil")
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	a := &Adapter{
		cfg:      cfg,
		source:   source,
		registry: newRegistry(uuid.NewString(), cfg.RoleDrainWindow),
		loads:    newLoadTracker(cfg.ThroughputWindow),
		workload: newWorkloadLedger(),
		window:   newWindowLedger(cfg.WindowRetention, cfg.WindowSample),
		now:      time.Now,
	}
	go a.windowLoop()
	a.token, a.tokenErr = readRoleControlToken(cfg.TokenFile)
	if a.tokenErr != nil {
		logger.Log().Errorf("planner-adapter: role control is unavailable: %v", a.tokenErr)
	} else {
		logger.Log().Infof("planner-adapter: role control enabled, GET/PUT %s, token source %s",
			cfg.RoleControlPath, cfg.TokenFile)
	}
	logger.Log().Infof("planner-adapter: GET %s enabled, apply-role-changes=%t, worker url scheme=%s",
		cfg.BackendLoadsPath, cfg.ApplyRoleChanges, cfg.WorkerURLScheme)
	return a, nil
}

// Enabled reports whether role updates are applied to the instance tables.
func (a *Adapter) Enabled() bool {
	return a != nil && a.cfg.ApplyRoleChanges
}

// Epoch exposes the registry epoch for startup logging and for tests.
func (a *Adapter) Epoch() string {
	if a == nil {
		return ""
	}
	a.registry.mu.Lock()
	defer a.registry.mu.Unlock()
	return a.registry.epoch
}

// RolesByURL returns the live role assignment keyed by worker URL.
func (a *Adapter) RolesByURL() map[string]string {
	if a == nil {
		return nil
	}
	_, roles := a.current()
	return roles
}

// current reads the live instance table once and derives both the URL->endpoint
// map and the URL->role map. Roles are never cached: see registry.
func (a *Adapter) current() (map[string]InstanceEndpoint, map[string]string) {
	endpoints := a.source.GetInstanceEndpoints()
	byURL := make(map[string]InstanceEndpoint, len(endpoints))
	roles := make(map[string]string, len(endpoints))
	for id, ep := range endpoints {
		url := a.workerURL(id, ep)
		byURL[url] = ep
		roles[url] = ep.Role
	}
	return byURL, roles
}

// workerURL builds the engine URL the planner uses in --workers[].url. An
// override keyed by instance id wins, because the planner's URL is its identity
// for the whole role map.
func (a *Adapter) workerURL(id string, ep InstanceEndpoint) string {
	if override, ok := a.cfg.WorkerURLOverrides[id]; ok && strings.TrimSpace(override) != "" {
		return strings.TrimSpace(override)
	}
	return fmt.Sprintf("%s://%s:%d", a.cfg.WorkerURLScheme, ep.IP, ep.Port)
}

// Snapshot builds the GET /roles response.
func (a *Adapter) Snapshot() Snapshot {
	assignment, draining := a.registry.snapshot(a.RolesByURL)
	return Snapshot{
		Assignment: assignment,
		// RouteServer 没有完成量账本，但每个引擎的计数器真实可读；汇总 Loads() 的观测值，
		// 而不是返回零值让 planner 永远停在冷启动。
		CompletedWorkload: a.completedWorkload(),
		// RouteServer keeps no per-request ledger, so the decode population is read
		// from each engine's own running/waiting gauges: a request the engine is
		// running has finished prefill (p_completed), one it still queues is pending
		// (p_pending), and the terminal state is never unknown. A prefill worker
		// holds no decode population, so it reports zeros.
		DecodePopulation: DecodePopulation{
			Fields:  decodePopulationFields[:],
			Workers: a.decodePopulation(assignment.Roles),
		},
		Draining: draining,
		Adapter: AdapterInfo{
			Name:             "route-server-planner-adapter",
			ApplyRoleChanges: a.cfg.ApplyRoleChanges,
			Notes:            a.notes(),
		},
	}
}

// decodePopulation reports, per worker URL, the decode requests the engine is
// already running, the ones it still queues, and the ones in an unknown terminal
// state (always zero: the engines expose no such count, so none is claimed).
func (a *Adapter) decodePopulation(roles map[string]string) map[string][3]uint64 {
	out := make(map[string][3]uint64, len(roles))
	views := a.Loads().Workers
	for url, role := range roles {
		counts := [3]uint64{}
		if role == "decode" {
			if view, ok := views[url]; ok && view.Observation != nil {
				if view.Observation.Running != nil {
					counts[0] = nonNegativeUint(*view.Observation.Running)
				}
				if view.Observation.Waiting != nil {
					counts[1] = nonNegativeUint(*view.Observation.Waiting)
				}
			}
		}
		out[url] = counts
	}
	return out
}

// notes describes, in the response the planner already polls, which parts of the
// contract RouteServer cannot supply. Keeping this next to the data avoids the
// impression that zeros are measurements.
func (a *Adapter) notes() []string {
	notes := []string{
		"completed_workload: monotone per-worker deltas of the engines' own counters " +
			"(request_success_total / prompt_tokens_total / generation_tokens_total / prefix_cache_hits_total)",
		"decode_population: engine running gauge as p_completed and waiting gauge as p_pending; no unknown state is exposed",
		"load views: active_*_reqs are the vLLM running gauge, not router reservations",
	}
	if !a.cfg.ApplyRoleChanges {
		notes = append(notes, "apply-role-changes=false: role updates are rejected, not applied")
	}
	return notes
}

// Put applies a compare-and-set role update.
func (a *Adapter) Put(req PutRequest) (PutResponse, error) {
	var apply func(map[string]string) error
	if a.cfg.ApplyRoleChanges {
		apply = func(desired map[string]string) error {
			byID, err := a.rolesByInstanceID(desired)
			if err != nil {
				return err
			}
			return a.source.ApplyRoles(byID)
		}
	}
	assignment, started, err := a.registry.replace(a.RolesByURL, req, apply)
	if err != nil {
		return PutResponse{}, err
	}
	return PutResponse{Assignment: assignment, Draining: started}, nil
}

// rolesByInstanceID translates the planner's URL-keyed map into the instance ids
// used by the instance manager. It reads the instance table again: between the
// CAS check and the apply a worker could have been removed, and moving an id
// that no longer exists must fail rather than create a phantom role.
func (a *Adapter) rolesByInstanceID(desired map[string]string) (map[string]string, error) {
	byURL, _ := a.current()
	out := make(map[string]string, len(desired))
	for url, role := range desired {
		ep, ok := byURL[url]
		if !ok {
			return nil, fmt.Errorf("worker %s is no longer registered", url)
		}
		out[ep.ID] = role
	}
	return out, nil
}

// readRoleControlToken loads the bearer token. The planner creates the file
// before starting (role_control_token_file), so an empty path is a configuration
// error rather than "no auth required".
func readRoleControlToken(path string) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", fmt.Errorf("planner-adapter.role-control-token-file is empty; " +
			"set it to the file holding the planner's role-control token")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("cannot read planner-adapter.role-control-token-file %q: %w", path, err)
	}
	token := strings.TrimSpace(string(raw))
	if token == "" {
		return "", fmt.Errorf("planner-adapter.role-control-token-file %q is empty", path)
	}
	return token, nil
}

// loadTracker keeps the previous counter sample per worker so throughput can be
// derived from two consecutive scrapes. It is separate from the metrics client
// because the monitor only stores the current sample.
type loadTracker struct {
	mu     sync.Mutex
	window time.Duration
	last   map[string]counterSample
}

type counterSample struct {
	at         time.Time
	prompt     float64
	generation float64
	completed  float64
}

func newLoadTracker(window time.Duration) *loadTracker {
	return &loadTracker{window: window, last: make(map[string]counterSample)}
}

// observe stores the sample and returns the rates against the previous one. A
// counter reset (negative delta) or a repeated timestamp yields zero rates rather
// than a spike.
func (t *loadTracker) observe(url string, at time.Time, prompt, generation, completed float64) Throughput {
	out := Throughput{WindowSeconds: t.window.Seconds()}
	t.mu.Lock()
	defer t.mu.Unlock()
	prev, ok := t.last[url]
	t.last[url] = counterSample{at: at, prompt: prompt, generation: generation, completed: completed}
	if !ok || !at.After(prev.at) {
		return out
	}
	secs := at.Sub(prev.at).Seconds()
	if secs <= 0 {
		return out
	}
	out.WindowSeconds = secs
	out.PromptTokensPerSecond = nonNegativeRate(prompt-prev.prompt, secs)
	out.OutputTokensPerSecond = nonNegativeRate(generation-prev.generation, secs)
	out.CompletedReqsPerSecond = nonNegativeRate(completed-prev.completed, secs)
	return out
}

func nonNegativeRate(delta, secs float64) float64 {
	if delta < 0 {
		return 0
	}
	return delta / secs
}

// workloadSample is one worker's cumulative engine counters at one scrape.
type workloadSample struct {
	requests uint64
	input    uint64
	cached   uint64
	output   uint64
}

// workloadLedger turns monotone per-worker engine counters into monotone totals.
//
// The engines' counters only grow, but their SUM does not: when a worker's last
// scrape is missing or stale for one poll, the sum over workers drops. The
// planner's workload slices require every cumulative field to be non-decreasing
// ("Completed workload counters reset or became invalid") and one slice to hold a
// positive completed-request delta, so summing raw scrapes made every decision
// unusable. This ledger keeps the last scrape per worker and adds each worker's
// clamped positive delta, so a dropout can never move a total backwards and no
// observation is counted twice.
type workloadLedger struct {
	mu    sync.Mutex
	last  map[string]workloadSample
	total CompletedWorkload
	reset bool
}

func newWorkloadLedger() *workloadLedger {
	return &workloadLedger{last: make(map[string]workloadSample)}
}

// add applies one scrape and returns the cumulative totals. The first scrape of a
// worker is a baseline only: its already-finished work belongs to no slice.
func (l *workloadLedger) current() CompletedWorkload {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.total
}

func (l *workloadLedger) consumeReset() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	reset := l.reset
	l.reset = false
	return reset
}

func (l *workloadLedger) add(samples map[string]workloadSample) CompletedWorkload {
	l.mu.Lock()
	defer l.mu.Unlock()
	for url, current := range samples {
		previous, seen := l.last[url]
		l.last[url] = current
		if !seen {
			continue
		}
		if current.requests < previous.requests || current.input < previous.input ||
			current.cached < previous.cached || current.output < previous.output {
			l.reset = true
		}
		deltaRequests := positiveDelta(current.requests, previous.requests)
		deltaInput := positiveDelta(current.input, previous.input)
		deltaCached := positiveDelta(current.cached, previous.cached)
		deltaOutput := positiveDelta(current.output, previous.output)
		deltaUncached := deltaInput
		if deltaCached < deltaInput {
			deltaUncached = deltaInput - deltaCached
		} else {
			deltaUncached = 0
		}
		l.total.Requests += deltaRequests
		l.total.InputTokens += deltaInput
		l.total.UncachedTokens += deltaUncached
		l.total.OutputTokens += deltaOutput
	}
	return l.total
}

// positiveDelta returns current-previous, clamped at zero for a counter reset.
func positiveDelta(current, previous uint64) uint64 {
	if current <= previous {
		return 0
	}
	return current - previous
}

// windowLoop accumulates what the planner would otherwise reconstruct from its
// own per-second polls. It runs even when no planner is connected; the ring is
// bounded by window-retention-secs and a later planner reads one coherent batch.
func (a *Adapter) windowLoop() {
	ticker := time.NewTicker(a.cfg.WindowSample)
	defer ticker.Stop()
	for now := range ticker.C {
		a.sampleWindow(now)
	}
}

func (a *Adapter) sampleWindow(now time.Time) {
	assignment, draining := a.registry.snapshot(a.RolesByURL)
	loads, total := a.refreshWorkload()
	a.window.observe(now, total,
		decodePopulationFromLoads(loads, assignment.Roles), assignment, len(draining) > 0,
		a.workload.consumeReset())
}

// refreshWorkload serializes Loads() with the ledger add. Snapshot() and the
// window tick can both scrape concurrently; an older scrape must not be added
// after a newer one, because that looks like a completed-work counter reset.
func (a *Adapter) refreshWorkload() (LoadsResponse, CompletedWorkload) {
	a.scrape.Lock()
	defer a.scrape.Unlock()
	loads := a.Loads()
	return loads, a.workload.add(a.workloadSamples(loads))
}

// Window returns the RouteServer-accumulated decision window.
func (a *Adapter) Window(start, end, sliceSecs float64) (WindowResponse, error) {
	if a == nil || a.window == nil {
		return WindowResponse{}, fmt.Errorf("planner-adapter window is disabled")
	}
	return a.window.window(start, end, sliceSecs)
}

func (a *Adapter) workloadSamples(views LoadsResponse) map[string]workloadSample {
	samples := make(map[string]workloadSample, len(views.Workers))
	for url, view := range views.Workers {
		counters := view.PerRequest.Counts
		samples[url] = workloadSample{
			requests: nonNegativeUint(counters.CompletedRequestsTotal),
			input:    nonNegativeUint(counters.PromptTokensTotal),
			cached:   nonNegativeUint(counters.PrefixCacheHitsTotal),
			output:   nonNegativeUint(counters.GenerationTokensTotal),
		}
	}
	return samples
}

func decodePopulationFromLoads(views LoadsResponse, roles map[string]string) [3]uint64 {
	var out [3]uint64
	for url, role := range roles {
		if role != RoleDecode {
			continue
		}
		view, ok := views.Workers[url]
		if !ok || view.Observation == nil {
			continue
		}
		if view.Observation.Running != nil && *view.Observation.Running > 0 {
			out[0] += uint64(*view.Observation.Running)
		}
		if view.Observation.Waiting != nil && *view.Observation.Waiting > 0 {
			out[1] += uint64(*view.Observation.Waiting)
		}
	}
	return out
}

// completedWorkload aggregates the engines' own counters into the workload the
// planner's cold-start gate and its workload slices read. Every field is a
// monotone accumulation of per-worker deltas (see workloadLedger); uncached tokens
// are the prompt tokens the engines did not serve from their prefix caches, so the
// cache share the cold start watches is measured, not assumed.
func (a *Adapter) completedWorkload() CompletedWorkload {
	// A fresh scrape advances the ledger; reading the same counters again adds
	// zero, so the /roles snapshot and the window tick can share the total.
	_, total := a.refreshWorkload()
	return total
}

// nonNegativeUint converts an observed counter to the contract's uint64 field.
func nonNegativeUint(value float64) uint64 {
	if value <= 0 {
		return 0
	}
	return uint64(value)
}
