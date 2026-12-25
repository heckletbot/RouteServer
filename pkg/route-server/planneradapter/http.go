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
	"crypto/subtle"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	"route-server/pkg/common/logger"
	"route-server/pkg/common/utils"
)

type errorBody struct {
	Error  string `json:"error"`
	Detail string `json:"detail"`
}

// Register installs the three contract endpoints on the service-port engine.
//
// The paths are also added to utils.LeaderOperationSet so that a follower proxies
// them to the leader instead of answering from its own (possibly different)
// instance table: the role registry must have a single writer for the
// epoch/revision CAS to mean anything.
func (a *Adapter) Register(r gin.IRoutes) {
	if a == nil || r == nil {
		return
	}
	r.GET(a.cfg.RoleControlPath, a.handleGetRoles)
	r.PUT(a.cfg.RoleControlPath, a.handlePutRoles)
	r.GET(a.cfg.BackendLoadsPath, a.handleGetLoads)
	r.GET(a.cfg.WindowPath, a.handleGetWindow)
	utils.LeaderOperationSet[a.cfg.RoleControlPath] = nil
	utils.LeaderOperationSet[a.cfg.BackendLoadsPath] = nil
	utils.LeaderOperationSet[a.cfg.WindowPath] = nil
	logger.Log().Infof("planner-adapter: routes registered, GET/PUT %s, GET %s",
		a.cfg.RoleControlPath, a.cfg.BackendLoadsPath)
}

// authorize mirrors the upstream router: both GET and PUT of the role registry
// require the controller bearer token. Missing configuration is a server-side
// problem, so it is reported as 503 with the exact reason instead of pretending
// the endpoint is open.
func (a *Adapter) authorize(c *gin.Context) bool {
	if a.tokenErr != nil {
		c.JSON(http.StatusServiceUnavailable, errorBody{
			Error:  "role_control_token_unavailable",
			Detail: a.tokenErr.Error(),
		})
		return false
	}
	const prefix = "Bearer "
	header := c.GetHeader("Authorization")
	if !strings.HasPrefix(header, prefix) {
		c.JSON(http.StatusUnauthorized, errorBody{
			Error:  "invalid_controller_credentials",
			Detail: "expected an Authorization header of the form 'Bearer <role-control token>'",
		})
		return false
	}
	got := header[len(prefix):]
	if subtle.ConstantTimeCompare([]byte(got), []byte(a.token)) != 1 {
		c.JSON(http.StatusUnauthorized, errorBody{
			Error:  "invalid_controller_credentials",
			Detail: "the bearer token does not match the configured role-control token",
		})
		return false
	}
	return true
}

func (a *Adapter) handleGetRoles(c *gin.Context) {
	if !a.authorize(c) {
		return
	}
	c.JSON(http.StatusOK, a.Snapshot())
}

func (a *Adapter) handleGetLoads(c *gin.Context) {
	// The upstream backend_loads endpoint is unauthenticated: the planner calls it
	// without the controller token (router_client.backend_loads).
	c.JSON(http.StatusOK, a.Loads())
}

func (a *Adapter) handleGetWindow(c *gin.Context) {
	if !a.authorize(c) {
		return
	}
	parse := func(name string) (float64, bool) {
		raw := strings.TrimSpace(c.Query(name))
		if raw == "" {
			c.JSON(http.StatusBadRequest, errorBody{Error: "invalid_query",
				Detail: name + " is required"})
			return 0, false
		}
		value, err := strconv.ParseFloat(raw, 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
			c.JSON(http.StatusBadRequest, errorBody{Error: "invalid_query",
				Detail: name + " must be a finite number"})
			return 0, false
		}
		return value, true
	}
	start, ok := parse("start")
	if !ok {
		return
	}
	end, ok := parse("end")
	if !ok {
		return
	}
	slice, ok := parse("slice_secs")
	if !ok {
		return
	}
	window, err := a.Window(start, end, slice)
	if err != nil {
		c.JSON(http.StatusConflict, errorBody{Error: "window_unavailable", Detail: err.Error()})
		return
	}
	c.JSON(http.StatusOK, window)
}

func (a *Adapter) handlePutRoles(c *gin.Context) {
	if !a.authorize(c) {
		return
	}
	var req PutRequest
	decoder := json.NewDecoder(c.Request.Body)
	// The upstream request type denies unknown fields; accepting typos would
	// silently change the meaning of a role update.
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&req); err != nil {
		c.JSON(http.StatusBadRequest, errorBody{
			Error:  "invalid_request_body",
			Detail: err.Error(),
		})
		return
	}
	if strings.TrimSpace(req.Epoch) == "" {
		c.JSON(http.StatusBadRequest, errorBody{Error: "invalid_request_body", Detail: "epoch is required"})
		return
	}
	if req.Expected == nil || req.Desired == nil {
		c.JSON(http.StatusBadRequest, errorBody{
			Error:  "invalid_request_body",
			Detail: "expected and desired are required and must be objects",
		})
		return
	}

	resp, err := a.Put(req)
	if err != nil {
		var updateErr *UpdateError
		if errors.As(err, &updateErr) {
			c.JSON(updateErr.Status, errorBody{Error: updateErr.Code, Detail: updateErr.Detail})
			return
		}
		c.JSON(http.StatusInternalServerError, errorBody{Error: "internal_error", Detail: err.Error()})
		return
	}
	c.JSON(http.StatusOK, resp)
}
