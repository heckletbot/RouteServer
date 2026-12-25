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

package pipeline

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/goccy/go-yaml"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	instanceclient "route-server/pkg/common/client/instance-client"
	"route-server/pkg/common/config"
	"route-server/pkg/common/constant"
	commoninfer "route-server/pkg/common/infer"
	"route-server/pkg/route-server/metrics"
)

func TestPDSidecarHTTP(t *testing.T) {
	metrics.InitMetrics(nil)
	oldRegistry := phaseRegistry
	phaseRegistry = make(map[string]PhaseFactoryFunc)
	t.Cleanup(func() { phaseRegistry = oldRegistry })
	require.NoError(t, initBuiltinPhases())

	path := filepath.Join("..", "..", "..", "..", "deploy", "pipelines", "gie", "pd_sidecar.yaml")
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	var spec struct {
		Pipeline commoninfer.PipelineConfig `yaml:"pipeline_cfg"`
	}
	require.NoError(t, yaml.Unmarshal(raw, &spec))

	for _, scenario := range []struct {
		name            string
		prefillResponse string
		header          string
		status          int
		decodeCalls     int
		failureStage    string
		stream          bool
		customHeaders   bool
	}{
		{"KV handoff", `{"choices":[],"kv_transfer_params":{"remote_block_ids":[7]}}`, "valid", 200, 1, "", false, false},
		{"streaming KV handoff", `{"choices":[],"kv_transfer_params":{"remote_block_ids":[7]}}`, "valid", 200, 1, "", true, true},
		{"missing KV handoff", `{"choices":[]}`, "valid", 500, 0, constant.StagePrefill, false, true},
		{"unregistered endpoint", "", "192.0.2.1:8000", 503, 0, constant.StagePrepare, false, false},
		{"missing routing header", "", "", 400, 0, constant.StagePrepare, false, false},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			cfg := spec.Pipeline.Clone()
			server := *serverCfg
			server.InferMode = constant.PDSidecarMode
			if scenario.customHeaders {
				server.Sidecar = config.SidecarConfig{
					PrefillHeader:      "X-Test-Prefill",
					DecodeHeader:       "X-Test-Decode",
					FailureStageHeader: "X-Test-Failed-Stage",
				}
			}
			require.NoError(t, server.Sidecar.ApplyDefaultsAndValidate())
			prefillHeader := server.Sidecar.PrefillHeader
			decodeHeader := server.Sidecar.DecodeHeader
			failureHeader := server.Sidecar.FailureStageHeader
			var prefillCalls atomic.Int32
			prefill := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				prefillCalls.Add(1)
				assert.Equal(t, "/v1/chat/completions", r.URL.Path)
				assert.Empty(t, r.Header.Get(prefillHeader))
				assert.Empty(t, r.Header.Get(decodeHeader))
				var body map[string]interface{}
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
				assert.Equal(t, float64(1), body["max_tokens"])
				assert.Equal(t, false, body["stream"])
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, scenario.prefillResponse)
			}))
			defer prefill.Close()
			var decodeCalls atomic.Int32
			decode := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				decodeCalls.Add(1)
				var body map[string]interface{}
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
				assert.Equal(t, map[string]interface{}{"remote_block_ids": []interface{}{float64(7)}}, body["kv_transfer_params"])
				if scenario.stream {
					assert.Equal(t, true, body["stream"])
					w.Header().Set("Content-Type", "text/event-stream")
					fmt.Fprint(w, `data: {"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
					return
				}
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`)
			}))
			defer decode.Close()

			clients := make(map[string]instanceclient.InstanceClient)
			addresses := map[string]string{constant.Prefill: strings.TrimPrefix(prefill.URL, "http://"), constant.Decode: strings.TrimPrefix(decode.URL, "http://")}
			for role, address := range addresses {
				endpoint, err := netip.ParseAddrPort(address)
				require.NoError(t, err)
				clients[role], err = instanceclient.NewClient(constant.ClientTypeVllm, config.Route{Ip: endpoint.Addr().String(), Port: int(endpoint.Port()), Role: role}, instanceclient.ClientConfig{})
				require.NoError(t, err)
			}
			manager := &mockInstanceManager{
				getInstanceClient: func(id string) (instanceclient.InstanceClient, error) { return clients[id], nil },
				getInstanceIDsByEndpoints: func(role string, endpoints []string) []string {
					if len(endpoints) == 1 && endpoints[0] == addresses[role] {
						return []string{role}
					}
					return nil
				},
			}
			server.Sidecar.DecodeEndpoint = addresses[constant.Decode]
			pipeline, err := newPipelineFromConfig(cfg)
			require.NoError(t, err)
			pipeline.Name = constant.PDSidecarMode
			pipeline.isMain = true
			infer := &PipelineInfer{
				Cfg: &server, InstanceMgr: manager, SchedulerMgr: &recordingSchedulerManager{},
				WorkerEventCollector: initMockEventCollector(), RunningRequestManager: initMockRunningRequestManager(),
				pipeline: pipeline,
			}
			router := gin.New()
			router.POST("/v1/chat/completions", infer.ChatCompletionsInfer)
			body := fmt.Sprintf(`{"model":"test","messages":[{"role":"user","content":"hi"}],"max_tokens":8,"stream":%t}`, scenario.stream)
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			if scenario.header == "valid" {
				req.Header.Set(prefillHeader, addresses[constant.Prefill])
			} else if scenario.header != "" {
				req.Header.Set(prefillHeader, scenario.header)
			}
			req.Header.Set(decodeHeader, addresses[constant.Prefill])
			response := httptest.NewRecorder()
			router.ServeHTTP(response, req)
			require.Equal(t, scenario.status, response.Code, response.Body.String())
			if scenario.stream {
				require.Contains(t, response.Body.String(), "data: [DONE]")
				require.Contains(t, response.Body.String(), "ok")
			}
			require.Equal(t, scenario.decodeCalls, int(decodeCalls.Load()))
			require.Equal(t, scenario.failureStage, response.Header().Get(failureHeader))
			if scenario.customHeaders {
				require.Empty(t, response.Header().Get(constant.SidecarFailureStageHeader))
			}
			if scenario.header == "valid" {
				require.Equal(t, int32(1), prefillCalls.Load())
			} else {
				require.Zero(t, prefillCalls.Load())
			}
		})
	}
}
