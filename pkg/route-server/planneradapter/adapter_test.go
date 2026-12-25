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
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"route-server/pkg/common/config"
	"route-server/pkg/common/constant"
	instance_metrics "route-server/pkg/common/instance-metrics"
)

type fakeRegistry struct {
	endpoints   map[string]InstanceEndpoint
	stats       map[string]map[string]instance_metrics.WorkerStats
	lastApplied map[string]string
	applyErr    error
}

func (f *fakeRegistry) GetInstanceEndpoints() map[string]InstanceEndpoint {
	out := make(map[string]InstanceEndpoint, len(f.endpoints))
	for id, ep := range f.endpoints {
		out[id] = ep
	}
	return out
}

func (f *fakeRegistry) GetAllInstanceStats() map[string]map[string]instance_metrics.WorkerStats {
	return f.stats
}

func (f *fakeRegistry) ApplyRoles(rolesByInstanceID map[string]string) error {
	if f.applyErr != nil {
		return f.applyErr
	}
	f.lastApplied = make(map[string]string, len(rolesByInstanceID))
	for id, role := range rolesByInstanceID {
		f.lastApplied[id] = role
		ep := f.endpoints[id]
		ep.Role = role
		f.endpoints[id] = ep
	}
	return nil
}

func testStats(id, role string, running, waiting float64) *instance_metrics.ZeroCopyStats {
	numeric := map[string][]*instance_metrics.MetricInfo{
		constant.MetricNumRequestsRunning:    {{MetricName: constant.MetricNumRequestsRunning, Value: running}},
		constant.MetricNumRequestsWaiting:    {{MetricName: constant.MetricNumRequestsWaiting, Value: waiting}},
		constant.MetricKVCacheUsagePerc:      {{MetricName: constant.MetricKVCacheUsagePerc, Value: 0.25}},
		constant.MetricPromptTokensTotal:     {{MetricName: constant.MetricPromptTokensTotal, Value: 1000}},
		constant.MetricGenerationTokensTotal: {{MetricName: constant.MetricGenerationTokensTotal, Value: 2000}},
		constant.MetricRequestSuccessTotal:   {{MetricName: constant.MetricRequestSuccessTotal, Value: 10}},
	}
	stats := &instance_metrics.ZeroCopyStats{
		Id:           id,
		Role:         role,
		Status:       instance_metrics.Available,
		NumericStats: &numeric,
	}
	stats.UpdateNumericStats(&numeric, time.Now())
	return stats
}

func newTestAdapter(t *testing.T, registry InstanceRegistry) (*Adapter, string) {
	t.Helper()
	token := "planner-secret"
	path := filepath.Join(t.TempDir(), "role-control.token")
	if err := os.WriteFile(path, []byte(token+"\n"), 0o600); err != nil {
		t.Fatalf("write token: %v", err)
	}
	adapter, err := New(config.PlannerAdapterConfig{
		RoleControlTokenFile: path,
		RoleDrainWindowSecs:  60,
	}, registry)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if adapter == nil {
		t.Fatalf("adapter is unexpectedly disabled")
	}
	return adapter, token
}

func doRequest(t *testing.T, engine *gin.Engine, method, path, token, body string) *httptest.ResponseRecorder {
	t.Helper()
	var reader *strings.Reader
	if body == "" {
		reader = strings.NewReader("")
	} else {
		reader = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, reader)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	recorder := httptest.NewRecorder()
	engine.ServeHTTP(recorder, req)
	return recorder
}

func decodeBody(t *testing.T, recorder *httptest.ResponseRecorder) map[string]interface{} {
	t.Helper()
	var out map[string]interface{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode %q: %v", recorder.Body.String(), err)
	}
	return out
}

func newFakeCluster() *fakeRegistry {
	endpoints := map[string]InstanceEndpoint{
		"p0": {ID: "p0", IP: "10.0.0.1", Port: 8010, Role: RolePrefill},
		"d0": {ID: "d0", IP: "10.0.0.2", Port: 8020, Role: RoleDecode},
		"d1": {ID: "d1", IP: "10.0.0.3", Port: 8021, Role: RoleDecode},
	}
	stats := map[string]map[string]instance_metrics.WorkerStats{
		RolePrefill: {"p0": testStats("p0", RolePrefill, 2, 0)},
		RoleDecode:  {"d0": testStats("d0", RoleDecode, 5, 1), "d1": testStats("d1", RoleDecode, 0, 0)},
	}
	return &fakeRegistry{endpoints: endpoints, stats: stats}
}

func TestHandlersRequireTheControllerToken(t *testing.T) {
	registry := newFakeCluster()
	adapter, token := newTestAdapter(t, registry)
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	adapter.Register(engine)

	if got := doRequest(t, engine, http.MethodGet, DefaultRoleControlPath, "", ""); got.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /roles = %d, want 401 (%s)", got.Code, got.Body.String())
	}
	bad := doRequest(t, engine, http.MethodGet, DefaultRoleControlPath, "wrong", "")
	if bad.Code != http.StatusUnauthorized {
		t.Fatalf("wrong token GET /roles = %d, want 401", bad.Code)
	}
	ok := doRequest(t, engine, http.MethodGet, DefaultRoleControlPath, token, "")
	if ok.Code != http.StatusOK {
		t.Fatalf("authenticated GET /roles = %d (%s)", ok.Code, ok.Body.String())
	}
	// The upstream load endpoint is unauthenticated.
	loads := doRequest(t, engine, http.MethodGet, DefaultBackendLoadsPath, "", "")
	if loads.Code != http.StatusOK {
		t.Fatalf("GET /backend/loads = %d (%s)", loads.Code, loads.Body.String())
	}
}

func TestWindowHandlerAuthorizesAndReturnsSlices(t *testing.T) {
	registry := newFakeCluster()
	adapter, token := newTestAdapter(t, registry)
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	adapter.Register(engine)

	assignment := adapter.Snapshot().Assignment
	base := time.Unix(1000, 0)
	for i := 0; i <= 4; i++ {
		requests := uint64(10 * i)
		work := CompletedWorkload{Requests: requests, InputTokens: requests * 10,
			UncachedTokens: requests * 5, OutputTokens: requests * 4,
			VerifiedOutputTokens: requests * 4, VerifySteps: requests}
		adapter.window.observe(base.Add(time.Duration(i*30)*time.Second), work,
			[3]uint64{4, 0, 0}, assignment, false, false)
	}

	if got := doRequest(t, engine, http.MethodGet,
		DefaultWindowPath+"?start=1000&end=1120&slice_secs=60", "", ""); got.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /window = %d", got.Code)
	}
	if got := doRequest(t, engine, http.MethodGet,
		DefaultWindowPath+"?start=1000&end=1120", token, ""); got.Code != http.StatusBadRequest {
		t.Fatalf("missing slice_secs = %d, want 400", got.Code)
	}
	if got := doRequest(t, engine, http.MethodGet,
		DefaultWindowPath+"?start=999&end=1120&slice_secs=60", token, ""); got.Code != http.StatusConflict {
		t.Fatalf("start before retained data = %d, want 409", got.Code)
	}
	if got := doRequest(t, engine, http.MethodGet,
		DefaultWindowPath+"?start=1000&end=2000&slice_secs=60", token, ""); got.Code != http.StatusConflict {
		t.Fatalf("end newer than rendered samples = %d, want 409", got.Code)
	}
	ok := doRequest(t, engine, http.MethodGet,
		DefaultWindowPath+"?start=1000&end=1120&slice_secs=60", token, "")
	if ok.Code != http.StatusOK {
		t.Fatalf("GET /window = %d (%s)", ok.Code, ok.Body.String())
	}
	body := decodeBody(t, ok)
	if body["schema"] != windowSchema {
		t.Fatalf("schema = %v", body["schema"])
	}
	slices, _ := body["slices"].([]interface{})
	if len(slices) != 2 {
		t.Fatalf("slices = %d, want 2", len(slices))
	}
}

func TestSnapshotShapeMatchesThePlannerContract(t *testing.T) {
	registry := newFakeCluster()
	adapter, _ := newTestAdapter(t, registry)

	body := adapter.Snapshot()
	assignment := body.Assignment
	if assignment.Epoch == "" || assignment.Revision != 0 {
		t.Fatalf("unexpected initial assignment %+v", assignment)
	}
	if len(assignment.Roles) != 3 {
		t.Fatalf("expected 3 workers in the role map, got %v", assignment.Roles)
	}
	if assignment.Roles["http://10.0.0.1:8010"] != RolePrefill {
		t.Fatalf("prefill worker missing from role map: %v", assignment.Roles)
	}
	if len(body.DecodePopulation.Fields) != 3 ||
		body.DecodePopulation.Fields[0] != "p_completed" ||
		body.DecodePopulation.Fields[1] != "p_pending" ||
		body.DecodePopulation.Fields[2] != "unknown" {
		t.Fatalf("decode_population.fields = %v", body.DecodePopulation.Fields)
	}
	if len(body.DecodePopulation.Workers) != 3 {
		t.Fatalf("decode_population.workers = %v, want one entry per registered worker",
			body.DecodePopulation.Workers)
	}
	if got := body.DecodePopulation.Workers["http://10.0.0.2:8020"]; got != [3]uint64{5, 1, 0} {
		t.Fatalf("decode_population for d0 = %v, want [5,1,0] from the engine gauges", got)
	}
	if got := body.DecodePopulation.Workers["http://10.0.0.1:8010"]; got != [3]uint64{0, 0, 0} {
		t.Fatalf("decode_population for prefiller p0 = %v, want [0,0,0]", got)
	}

	// The assignment object itself must have exactly the three contract keys.
	raw, err := json.Marshal(body.Assignment)
	if err != nil {
		t.Fatalf("marshal assignment: %v", err)
	}
	var keys map[string]interface{}
	if err = json.Unmarshal(raw, &keys); err != nil {
		t.Fatalf("unmarshal assignment: %v", err)
	}
	if len(keys) != 3 {
		t.Fatalf("assignment must have exactly epoch/revision/roles, got %s", raw)
	}
}

func TestPutUsesEpochRevisionCompareAndSet(t *testing.T) {
	registry := newFakeCluster()
	adapter, token := newTestAdapter(t, registry)
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	adapter.Register(engine)

	// Wrong revision -> 409, and the applier must not have been called.
	staleBody := `{"epoch":"` + adapter.Epoch() + `","revision":9,"expected":` +
		`{"http://10.0.0.1:8010":"prefill","http://10.0.0.2:8020":"decode"},"desired":` +
		`{"http://10.0.0.1:8010":"decode","http://10.0.0.2:8020":"prefill"}}`
	stale := doRequest(t, engine, http.MethodPut, DefaultRoleControlPath, token, staleBody)
	if stale.Code != http.StatusConflict {
		t.Fatalf("stale revision PUT = %d (%s)", stale.Code, stale.Body.String())
	}
	if registry.lastApplied != nil {
		t.Fatalf("rejected PUT must not be applied: %v", registry.lastApplied)
	}

	// Real update: move p0 to decode and d1 to prefill.
	putBody := `{"epoch":"` + adapter.Epoch() + `","revision":0,` +
		`"expected":{"http://10.0.0.1:8010":"prefill","http://10.0.0.2:8020":"decode","http://10.0.0.3:8021":"decode"},` +
		`"desired":{"http://10.0.0.1:8010":"decode","http://10.0.0.2:8020":"decode","http://10.0.0.3:8021":"prefill"}}`
	put := doRequest(t, engine, http.MethodPut, DefaultRoleControlPath, token, putBody)
	if put.Code != http.StatusOK {
		t.Fatalf("valid PUT = %d (%s)", put.Code, put.Body.String())
	}
	response := decodeBody(t, put)
	assignment, ok := response["assignment"].(map[string]interface{})
	if !ok {
		t.Fatalf("response has no assignment: %v", response)
	}
	if assignment["revision"].(float64) != 1 {
		t.Fatalf("revision must be bumped to 1, got %v", assignment["revision"])
	}
	roles := assignment["roles"].(map[string]interface{})
	if roles["http://10.0.0.3:8021"] != RolePrefill || roles["http://10.0.0.1:8010"] != RoleDecode {
		t.Fatalf("unexpected roles after PUT: %v", roles)
	}
	if registry.lastApplied["p0"] != RoleDecode || registry.lastApplied["d1"] != RolePrefill {
		t.Fatalf("roles were not applied by instance id: %v", registry.lastApplied)
	}
	draining, _ := response["draining"].([]interface{})
	if len(draining) != 1 || draining[0] != "http://10.0.0.3:8021" {
		t.Fatalf("expected the decode->prefill worker to drain, got %v", draining)
	}

	// The old revision is now stale.
	again := doRequest(t, engine, http.MethodPut, DefaultRoleControlPath, token, putBody)
	if again.Code != http.StatusConflict {
		t.Fatalf("replayed PUT = %d, want 409 (%s)", again.Code, again.Body.String())
	}
}

func TestPutRejectsDuplicatedWorkerAndUnknownRole(t *testing.T) {
	registry := newFakeCluster()
	adapter, token := newTestAdapter(t, registry)
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	adapter.Register(engine)

	epoch := adapter.Epoch()
	allPrefill := `{"epoch":"` + epoch + `","revision":0,` +
		`"expected":{"http://10.0.0.1:8010":"prefill","http://10.0.0.2:8020":"decode","http://10.0.0.3:8021":"decode"},` +
		`"desired":{"http://10.0.0.1:8010":"prefill","http://10.0.0.2:8020":"prefill","http://10.0.0.3:8021":"prefill"}}`
	if got := doRequest(t, engine, http.MethodPut, DefaultRoleControlPath, token, allPrefill); got.Code != http.StatusConflict {
		t.Fatalf("single-role PUT = %d (%s)", got.Code, got.Body.String())
	}

	badRole := `{"epoch":"` + epoch + `","revision":0,` +
		`"expected":{"http://10.0.0.1:8010":"prefill","http://10.0.0.2:8020":"decode","http://10.0.0.3:8021":"decode"},` +
		`"desired":{"http://10.0.0.1:8010":"encode","http://10.0.0.2:8020":"decode","http://10.0.0.3:8021":"decode"}}`
	if got := doRequest(t, engine, http.MethodPut, DefaultRoleControlPath, token, badRole); got.Code != http.StatusBadRequest {
		t.Fatalf("unknown role PUT = %d (%s)", got.Code, got.Body.String())
	}

	unknownField := `{"epoch":"` + epoch + `","revision":0,"expected":{},"desired":{},"extra":1}`
	if got := doRequest(t, engine, http.MethodPut, DefaultRoleControlPath, token, unknownField); got.Code != http.StatusBadRequest {
		t.Fatalf("unknown field PUT = %d (%s)", got.Code, got.Body.String())
	}
}

func TestLoadsExposeGaugesThroughputAndPerRequestCounters(t *testing.T) {
	registry := newFakeCluster()
	adapter, _ := newTestAdapter(t, registry)
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	adapter.Register(engine)

	got := doRequest(t, engine, http.MethodGet, DefaultBackendLoadsPath, "", "")
	if got.Code != http.StatusOK {
		t.Fatalf("GET loads = %d (%s)", got.Code, got.Body.String())
	}
	body := decodeBody(t, got)
	workers, ok := body["workers"].(map[string]interface{})
	if !ok || len(workers) != 3 {
		t.Fatalf("workers = %v (want 3)", body["workers"])
	}
	prefill, ok := workers["http://10.0.0.1:8010"].(map[string]interface{})
	if !ok {
		t.Fatalf("missing prefill worker: %v", workers)
	}
	if prefill["status"] != "fresh" {
		t.Fatalf("status = %v", prefill["status"])
	}
	if prefill["active_prefill_reqs"].(float64) != 2 {
		t.Fatalf("active_prefill_reqs = %v", prefill["active_prefill_reqs"])
	}
	observation := prefill["observation"].(map[string]interface{})
	if observation["running"].(float64) != 2 || observation["waiting"].(float64) != 0 {
		t.Fatalf("observation = %v", observation)
	}
	if _, exists := observation["uncached_tokens"]; !exists {
		t.Fatalf("uncached_tokens must be present (null) for shape compatibility: %v", observation)
	}
	perRequest := prefill["per_request"].(map[string]interface{})
	counters := perRequest["counters"].(map[string]interface{})
	if counters["prompt_tokens_total"].(float64) != 1000 ||
		counters["completed_requests_total"].(float64) != 10 {
		t.Fatalf("per_request counters = %v", counters)
	}
	throughput := prefill["throughput"].(map[string]interface{})
	if _, exists := throughput["prompt_tokens_per_second"]; !exists {
		t.Fatalf("throughput is missing: %v", throughput)
	}
}

func TestMissingTokenFileIsDiagnosable(t *testing.T) {
	gin.SetMode(gin.TestMode)
	adapter, err := New(config.PlannerAdapterConfig{
		RoleControlTokenFile: filepath.Join(t.TempDir(), "does-not-exist"),
	}, newFakeCluster())
	if err != nil {
		t.Fatalf("New() must not fail on a missing token file, got %v", err)
	}
	engine := gin.New()
	adapter.Register(engine)
	got := doRequest(t, engine, http.MethodGet, DefaultRoleControlPath, "anything", "")
	if got.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /roles with missing token = %d, want 503 (%s)", got.Code, got.Body.String())
	}
	body := decodeBody(t, got)
	detail, _ := body["detail"].(string)
	if !strings.Contains(detail, "role-control-token-file") {
		t.Fatalf("detail must name the config key, got %q", detail)
	}
	if !strings.Contains(detail, "does-not-exist") {
		t.Fatalf("detail must name the path, got %q", detail)
	}
}

func TestDisabledAdapterRegistersNothing(t *testing.T) {
	off := false
	adapter, err := New(config.PlannerAdapterConfig{Enable: &off}, newFakeCluster())
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if adapter != nil {
		t.Fatalf("adapter must be nil when planner-adapter.enable=false")
	}
	if MetricSubscriptions(config.PlannerAdapterConfig{Enable: &off}) != nil {
		t.Fatalf("disabled adapter must not change the metric subscription")
	}
	if len(MetricSubscriptions(config.PlannerAdapterConfig{})) != 2 {
		t.Fatalf("default-enabled adapter must subscribe prefill and decode")
	}
}

func TestShadowModeRejectsPut(t *testing.T) {
	off := false
	registry := newFakeCluster()
	token := "planner-secret"
	path := filepath.Join(t.TempDir(), "role-control.token")
	if err := os.WriteFile(path, []byte(token), 0o600); err != nil {
		t.Fatalf("write token: %v", err)
	}
	adapter, err := New(config.PlannerAdapterConfig{
		RoleControlTokenFile: path,
		ApplyRoleChanges:     &off,
	}, registry)
	if err != nil || adapter == nil {
		t.Fatalf("New() = %v, %v", adapter, err)
	}
	engine := gin.New()
	adapter.Register(engine)

	body := `{"epoch":"` + adapter.Epoch() + `","revision":0,` +
		`"expected":{"http://10.0.0.1:8010":"prefill","http://10.0.0.2:8020":"decode","http://10.0.0.3:8021":"decode"},` +
		`"desired":{"http://10.0.0.1:8010":"prefill","http://10.0.0.2:8020":"decode","http://10.0.0.3:8021":"decode"}}`
	got := doRequest(t, engine, http.MethodPut, DefaultRoleControlPath, token, body)
	if got.Code != http.StatusConflict {
		t.Fatalf("shadow-mode PUT = %d, want 409 (%s)", got.Code, got.Body.String())
	}
	if decodeBody(t, got)["error"] != "role_apply_disabled" {
		t.Fatalf("unexpected error body: %s", got.Body.String())
	}
	if registry.lastApplied != nil {
		t.Fatalf("shadow mode must not touch the instance table")
	}
}
