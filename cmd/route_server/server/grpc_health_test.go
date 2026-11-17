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

package server

import (
	"context"
	"testing"

	extProcPb "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	healthgrpc "google.golang.org/grpc/health/grpc_health_v1"

	"route-server/pkg/common/cluster"
	"route-server/pkg/common/constant"
	"route-server/pkg/route-server/instances"
)

// probeCluster overrides only the leadership answer.
type probeCluster struct {
	cluster.ClusterService
	leader bool
}

func (c *probeCluster) IsLeader() bool { return c.leader }

// probeInstances overrides only the instance-count decision.
type probeInstances struct {
	instances.Manager
	status instances.ReadinessStatus
}

func (m *probeInstances) GetReadinessStatus(map[string]int) instances.ReadinessStatus {
	return m.status
}

func newProbeHandler(leader, ready bool) *ProbeHandler {
	return &ProbeHandler{
		ClusterService:  &probeCluster{leader: leader},
		InstanceManager: &probeInstances{status: instances.ReadinessStatus{Ready: ready, Message: "test"}},
	}
}

// TestExtProcHealthServer_ServingStatuses pins that the gRPC health answers follow
// the same decision as the HTTP probes instead of a startup snapshot.
func TestExtProcHealthServer_ServingStatuses(t *testing.T) {
	cases := []struct {
		name     string
		handler  *ProbeHandler
		service  string
		expected healthgrpc.HealthCheckResponse_ServingStatus
	}{
		{
			name:     "liveness is always serving",
			handler:  newProbeHandler(false, false),
			service:  constant.GrpcLivenessServiceName,
			expected: healthgrpc.HealthCheckResponse_SERVING,
		},
		{
			name:     "readiness serving when leader and ready",
			handler:  newProbeHandler(true, true),
			service:  constant.GrpcReadinessServiceName,
			expected: healthgrpc.HealthCheckResponse_SERVING,
		},
		{
			name:     "readiness not serving without instances",
			handler:  newProbeHandler(true, false),
			service:  constant.GrpcReadinessServiceName,
			expected: healthgrpc.HealthCheckResponse_NOT_SERVING,
		},
		{
			name:     "readiness not serving when follower",
			handler:  newProbeHandler(false, true),
			service:  constant.GrpcReadinessServiceName,
			expected: healthgrpc.HealthCheckResponse_NOT_SERVING,
		},
		{
			name:     "ext-proc service follows readiness",
			handler:  newProbeHandler(false, true),
			service:  extProcPb.ExternalProcessor_ServiceDesc.ServiceName,
			expected: healthgrpc.HealthCheckResponse_NOT_SERVING,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := &extProcHealthServer{probe: tc.handler}
			resp, err := srv.Check(context.Background(), &healthgrpc.HealthCheckRequest{Service: tc.service})
			require.NoError(t, err)
			assert.Equal(t, tc.expected, resp.GetStatus())
		})
	}
}

// TestExtProcHealthServer_NilProbe keeps the no-probe fallback (tests, tooling)
// reporting SERVING rather than failing.
func TestExtProcHealthServer_NilProbe(t *testing.T) {
	srv := &extProcHealthServer{}
	resp, err := srv.Check(context.Background(), &healthgrpc.HealthCheckRequest{
		Service: constant.GrpcReadinessServiceName,
	})
	require.NoError(t, err)
	assert.Equal(t, healthgrpc.HealthCheckResponse_SERVING, resp.GetStatus())
}

// TestExtProcHealthServer_UnknownService pins that an unknown name is reported as
// NotFound instead of silently serving.
func TestExtProcHealthServer_UnknownService(t *testing.T) {
	srv := &extProcHealthServer{probe: newProbeHandler(true, true)}
	_, err := srv.Check(context.Background(), &healthgrpc.HealthCheckRequest{Service: "nope"})
	require.Error(t, err)
}
