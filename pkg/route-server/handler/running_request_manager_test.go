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

package handler

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"route-server/pkg/common/config"
)

func newTestRunningRequestsManager(limit int) *RunningRequestsManager {
	return NewRunningRequestsManager(config.ServerConfig{
		RateLimitCfg: &config.RateLimitCfg{MaxConcurrentRequests: limit},
	})
}

func TestRunningRequestsManager_ConcurrencyLimit(t *testing.T) {
	mgr := newTestRunningRequestsManager(2)

	_, err := mgr.NewReqCancelCtx("req-1", nil)
	require.NoError(t, err)
	_, err = mgr.NewReqCancelCtx("req-2", nil)
	require.NoError(t, err)

	// The limit is inclusive: a further in-flight request is rejected, and the
	// pipeline turns that error into a 429 on the response transport.
	_, err = mgr.NewReqCancelCtx("req-3", nil)
	require.Error(t, err)

	// Releasing one slot admits the next request again.
	mgr.DeleteReqCancelCtx("req-1")
	_, err = mgr.NewReqCancelCtx("req-3", nil)
	require.NoError(t, err)
}

func TestRunningRequestsManager_NoLimit(t *testing.T) {
	// No rate-limit config -> unlimited.
	mgr := NewRunningRequestsManager(config.ServerConfig{})
	for i := 0; i < 50; i++ {
		_, err := mgr.NewReqCancelCtx(fmt.Sprintf("req-%d", i), nil)
		require.NoError(t, err)
	}
	assert.Len(t, mgr.reqCtx, 50)
}

func TestRunningRequestsManager_AbortByPipeline(t *testing.T) {
	mgr := newTestRunningRequestsManager(10)
	mgr.SetPhases("test-pipeline", []string{"decode"})

	reqCtx, err := mgr.NewReqCancelCtx("req-1", nil)
	require.NoError(t, err)
	reqCtx.RecordNewPhase("decode")
	phaseCtx := reqCtx.WrapContext(context.Background(), "decode-1-8000", "decode")

	mgr.AbortByPipeline("req-1", "test-pipeline", nil)
	assert.True(t, reqCtx.IsCancel.Load())
	select {
	case <-phaseCtx.Done():
	default:
		t.Fatal("phase context should be cancelled by abort")
	}

	// Unknown request ids are ignored.
	mgr.AbortByPipeline("missing", "test-pipeline", nil)
}

func TestRunningRequestsManager_HandleRunningDetails(t *testing.T) {
	gin.SetMode(gin.TestMode)

	mgr := newTestRunningRequestsManager(10)
	mgr.SetPhases("test-pipeline", []string{"decode", "report"})

	reqCtx, err := mgr.NewReqCancelCtx("req-1", nil)
	require.NoError(t, err)
	reqCtx.RecordNewPhase("decode")

	recorder := httptest.NewRecorder()
	ginCtx, _ := gin.CreateTestContext(recorder)
	ginCtx.Request = httptest.NewRequest(http.MethodGet, "/internal/running-details", nil)

	mgr.HandleRunningDetails(ginCtx)

	assert.Equal(t, http.StatusOK, recorder.Code)
	body := recorder.Body.String()
	assert.Contains(t, body, "req-1")
	// "decode" is running, "report" never started -> it must show up as waiting.
	assert.Contains(t, body, "decode")
	assert.Contains(t, body, "report")
}