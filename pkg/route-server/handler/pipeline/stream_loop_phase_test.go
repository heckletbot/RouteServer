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
	"context"
	"io"
	"net/http"
	"strconv"
	"sync"
	"testing"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extProcPb "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/structpb"

	"route-server/pkg/common/constant"
	"route-server/pkg/common/health"
	"route-server/pkg/common/utils"
	"route-server/pkg/route-server/handler"
	"route-server/pkg/route-server/handler/request"
	"route-server/pkg/route-server/instances"
	"route-server/pkg/route-server/scheduler"
)

// scriptedExtProcStream feeds a fixed list of ext-proc requests and records what
// the pipeline sends back.
type scriptedExtProcStream struct {
	grpc.ServerStream
	ctx    context.Context
	events []*extProcPb.ProcessingRequest
	next   int
	sent   []*extProcPb.ProcessingResponse
}

func (s *scriptedExtProcStream) Context() context.Context {
	if s.ctx != nil {
		return s.ctx
	}
	return context.Background()
}

func (s *scriptedExtProcStream) Send(resp *extProcPb.ProcessingResponse) error {
	s.sent = append(s.sent, resp)
	return nil
}

func (s *scriptedExtProcStream) Recv() (*extProcPb.ProcessingRequest, error) {
	if s.next >= len(s.events) {
		return nil, io.EOF
	}
	req := s.events[s.next]
	s.next++
	return req, nil
}

// recordingSchedulerManager captures the failure reports handed to the health
// fallback module; every other scheduler.Manager method is unused here.
type recordingSchedulerManager struct {
	scheduler.Manager
	mu       sync.Mutex
	failures []recordedFailure
}

type recordedFailure struct {
	reqType     string
	target      string
	preInstance string
	details     *utils.InstanceFailureDetails
}

func (m *recordingSchedulerManager) DealWithRequestFailureLocally(request utils.GenerateRequest,
	inferMsg *health.InferMsg, details *utils.InstanceFailureDetails) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failures = append(m.failures, recordedFailure{
		reqType:     request.GetType(),
		target:      inferMsg.GetInstance(request.GetType()),
		preInstance: inferMsg.GetInstance(constant.Prefill),
		details:     details,
	})
}

func (m *recordingSchedulerManager) snapshot() []recordedFailure {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]recordedFailure(nil), m.failures...)
}

func responseHeadersEvent(status int) *extProcPb.ProcessingRequest {
	return &extProcPb.ProcessingRequest{
		Request: &extProcPb.ProcessingRequest_ResponseHeaders{
			ResponseHeaders: &extProcPb.HttpHeaders{
				Headers: &corev3.HeaderMap{
					Headers: []*corev3.HeaderValue{
						{Key: constant.HTTP2StatusPseudoHeader, RawValue: []byte(strconv.Itoa(status))},
					},
				},
			},
		},
	}
}

func responseBodyEvent(body []byte, endOfStream bool) *extProcPb.ProcessingRequest {
	return &extProcPb.ProcessingRequest{
		Request: &extProcPb.ProcessingRequest_ResponseBody{
			ResponseBody: &extProcPb.HttpBody{Body: body, EndOfStream: endOfStream},
		},
	}
}

func responseTrailersEvent() *extProcPb.ProcessingRequest {
	return &extProcPb.ProcessingRequest{
		Request: &extProcPb.ProcessingRequest_ResponseTrailers{
			ResponseTrailers: &extProcPb.HttpTrailers{},
		},
	}
}

// servedEndpointMetadata carries the endpoint the data plane routed to, which is
// the only evidence that the request really reached an instance.
func servedEndpointMetadata(endpoint string) *corev3.Metadata {
	return &corev3.Metadata{FilterMetadata: map[string]*structpb.Struct{
		constant.GieMetadataNamespace: {
			Fields: map[string]*structpb.Value{
				constant.GieDestinationEndpointServedKey: structpb.NewStringValue(endpoint),
			},
		},
	}}
}

func responseHeadersEventServed(status int, endpoint string) *extProcPb.ProcessingRequest {
	event := responseHeadersEvent(status)
	event.MetadataContext = servedEndpointMetadata(endpoint)
	return event
}

// endpointIndexInstanceManager resolves served endpoints back to instance ids.
type endpointIndexInstanceManager struct {
	instances.Manager
	byEndpoint map[string]string
}

func (m *endpointIndexInstanceManager) GetInstanceIDsByEndpoints(role string, endpoints []string) []string {
	ids := make([]string, 0, len(endpoints))
	for _, endpoint := range endpoints {
		if id, ok := m.byEndpoint[endpoint]; ok {
			ids = append(ids, id)
		}
	}
	return ids
}

func newStreamLoopTestContext(t *testing.T, events []*extProcPb.ProcessingRequest,
	decodeInstance string) (*PipelineContext, *scriptedExtProcStream, *recordingSchedulerManager, *health.WorkerEventCollector) {
	t.Helper()

	stream := &scriptedExtProcStream{ctx: context.Background(), events: events}
	collector := initMockEventCollector()
	schedulerMgr := &recordingSchedulerManager{}
	infer := &PipelineInfer{
		Cfg:                  serverCfg,
		SchedulerMgr:         schedulerMgr,
		WorkerEventCollector: collector,
	}

	pipelineCtx := NewPipelineContext(&GrpcRequestSource{Ctx: context.Background(), Stream: stream}, infer)
	require.NotNil(t, pipelineCtx)
	pipelineCtx.RequestContext.ParsedRequest = &request.GenerateRequestImplV1{}
	pipelineCtx.RequestContext.InferMsg = health.NewInferMsg(false, "", "", decodeInstance)
	return pipelineCtx, stream, schedulerMgr, collector
}

// TestStreamLoopPhase_ReportsFailureOn5xx pins M1: a 5xx response observed on the
// ext-proc stream is reported through the regular failure chain (fallback health
// module), attributed to the decode instance the gateway sent the request to.
func TestStreamLoopPhase_ReportsFailureOn5xx(t *testing.T) {
	events := []*extProcPb.ProcessingRequest{
		responseHeadersEvent(500),
		responseBodyEvent([]byte(`{"error":{"code":500,"message":"boom"}}`), true),
	}
	pipelineCtx, stream, schedulerMgr, _ := newStreamLoopTestContext(t, events, "decode-ins")

	phase := NewStreamLoopPhase()
	require.Nil(t, phase.ExecutePhase(pipelineCtx))

	failures := schedulerMgr.snapshot()
	require.Len(t, failures, 1)
	assert.Equal(t, constant.Decode, failures[0].reqType)
	assert.Equal(t, "decode-ins", failures[0].target)
	assert.Equal(t, 500, failures[0].details.StatusCode)
	assert.Equal(t, "boom", failures[0].details.ErrorMessage)

	// headers ack + body ack
	assert.Len(t, stream.sent, 2)
}

// TestStreamLoopPhase_ReportsSuccessOn2xx pins the success side: a normal
// response ends the request lifecycle without touching the failure module.
func TestStreamLoopPhase_ReportsSuccessOn2xx(t *testing.T) {
	events := []*extProcPb.ProcessingRequest{responseHeadersEvent(200)}
	pipelineCtx, stream, schedulerMgr, collector := newStreamLoopTestContext(t, events, "decode-ins")

	phase := NewStreamLoopPhase()
	require.Nil(t, phase.ExecutePhase(pipelineCtx))

	assert.Empty(t, schedulerMgr.snapshot())
	assert.Len(t, stream.sent, 1)

	newEvent := <-collector.RequestEventChan
	require.NotNil(t, newEvent)
	assert.Equal(t, constant.RequestNew, newEvent.EventType)
	assert.Equal(t, "decode-ins", newEvent.TargetInstance)

	successEvent := <-collector.RequestEventChan
	require.NotNil(t, successEvent)
	assert.Equal(t, constant.RequestDecodeSuccess, successEvent.EventType)
	assert.Equal(t, "decode-ins", successEvent.TargetInstance)
}

// TestStreamLoopPhase_NoScheduledInstanceSkipsHealthEvents guards the degenerate
// case: without a scheduled instance there is nothing to attribute a failure to.
func TestStreamLoopPhase_NoScheduledInstanceSkipsHealthEvents(t *testing.T) {
	events := []*extProcPb.ProcessingRequest{responseHeadersEvent(500)}
	stream := &scriptedExtProcStream{ctx: context.Background(), events: events}
	collector := initMockEventCollector()
	schedulerMgr := &recordingSchedulerManager{}
	infer := &PipelineInfer{Cfg: serverCfg, SchedulerMgr: schedulerMgr, WorkerEventCollector: collector}
	pipelineCtx := NewPipelineContext(&GrpcRequestSource{Ctx: context.Background(), Stream: stream}, infer)
	require.NotNil(t, pipelineCtx)
	pipelineCtx.RequestContext.ParsedRequest = &request.GenerateRequestImplV1{}
	pipelineCtx.RequestContext.InferMsg = health.NewInferMsg(false, "", "", "")

	phase := NewStreamLoopPhase()
	require.Nil(t, phase.ExecutePhase(pipelineCtx))

	assert.Empty(t, schedulerMgr.snapshot())
	select {
	case event := <-collector.RequestEventChan:
		t.Fatalf("unexpected health event: %+v", event)
	default:
	}
}

// TestStreamLoopPhase_CancelledRequestReportsCanceledFailure pins the cancel
// path: the request is closed for the hang checker but flagged as a client
// cancel, which the fallback module ignores.
func TestStreamLoopPhase_CancelledRequestReportsCanceledFailure(t *testing.T) {
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	stream := &scriptedExtProcStream{ctx: canceledCtx}
	collector := initMockEventCollector()
	schedulerMgr := &recordingSchedulerManager{}
	infer := &PipelineInfer{Cfg: serverCfg, SchedulerMgr: schedulerMgr, WorkerEventCollector: collector}
	pipelineCtx := NewPipelineContext(&GrpcRequestSource{Ctx: context.Background(), Stream: stream}, infer)
	require.NotNil(t, pipelineCtx)
	pipelineCtx.RequestContext.ParsedRequest = &request.GenerateRequestImplV1{}
	pipelineCtx.RequestContext.InferMsg = health.NewInferMsg(false, "", "", "decode-ins")

	phase := NewStreamLoopPhase()
	require.Nil(t, phase.ExecutePhase(pipelineCtx))

	failures := schedulerMgr.snapshot()
	require.Len(t, failures, 1)
	assert.True(t, failures[0].details.IsCanceledErr)
	assert.Equal(t, "decode-ins", failures[0].target)
}

// TestStreamLoopPhase_AcksAllEventTypes pins the wiring: every ext-proc event
// type is consumed and answered with its own response type, even though payloads
// are currently discarded.
func TestStreamLoopPhase_AcksAllEventTypes(t *testing.T) {
	events := []*extProcPb.ProcessingRequest{
		responseHeadersEvent(200),
		responseBodyEvent([]byte("chunk"), false),
		responseTrailersEvent(),
		// Request-side events that arrive after scheduling (streamed bodies).
		{Request: &extProcPb.ProcessingRequest_RequestHeaders{RequestHeaders: &extProcPb.HttpHeaders{}}},
		{Request: &extProcPb.ProcessingRequest_RequestBody{RequestBody: &extProcPb.HttpBody{Body: []byte("x"), EndOfStream: true}}},
		{Request: &extProcPb.ProcessingRequest_RequestTrailers{RequestTrailers: &extProcPb.HttpTrailers{}}},
	}
	pipelineCtx, stream, schedulerMgr, _ := newStreamLoopTestContext(t, events, "decode-ins")

	require.Nil(t, NewStreamLoopPhase().ExecutePhase(pipelineCtx))

	require.Len(t, stream.sent, len(events))
	assert.IsType(t, &extProcPb.ProcessingResponse_ResponseHeaders{}, stream.sent[0].Response)
	assert.IsType(t, &extProcPb.ProcessingResponse_ResponseBody{}, stream.sent[1].Response)
	assert.IsType(t, &extProcPb.ProcessingResponse_ResponseTrailers{}, stream.sent[2].Response)
	assert.IsType(t, &extProcPb.ProcessingResponse_RequestHeaders{}, stream.sent[3].Response)
	assert.IsType(t, &extProcPb.ProcessingResponse_RequestBody{}, stream.sent[4].Response)
	assert.IsType(t, &extProcPb.ProcessingResponse_RequestTrailers{}, stream.sent[5].Response)
	assert.Empty(t, schedulerMgr.snapshot())
}

// TestStreamLoopPhase_BlamesServedDecodeInstance pins event-driven attribution:
// the failure is blamed on the endpoint the data plane reports as served, not on
// the instance the scheduler picked.
func TestStreamLoopPhase_BlamesServedDecodeInstance(t *testing.T) {
	events := []*extProcPb.ProcessingRequest{
		responseHeadersEventServed(500, "10.0.0.9:8080"),
		responseBodyEvent([]byte(`{"error":{"code":500,"message":"oom"}}`), true),
	}
	pipelineCtx, _, schedulerMgr, _ := newStreamLoopTestContext(t, events, "decode-ins")
	pipelineCtx.InferManager.InstanceMgr = &endpointIndexInstanceManager{
		byEndpoint: map[string]string{"10.0.0.9:8080": "decode-ins-b"},
	}
	pipelineCtx.RequestContext.InferMsg = health.NewInferMsg(false, "", "prefill-ins", "decode-ins")

	require.Nil(t, NewStreamLoopPhase().ExecutePhase(pipelineCtx))

	failures := schedulerMgr.snapshot()
	require.Len(t, failures, 1)
	assert.Equal(t, "decode-ins-b", failures[0].target, "served instance must receive the blame")
	assert.Equal(t, "prefill-ins", failures[0].preInstance, "the rest of the role map must be preserved")
	assert.Equal(t, 500, failures[0].details.StatusCode)
}

// TestStreamLoopPhase_FallsBackToScheduledWhenServedUnknown pins the degraded path:
// with no served endpoint (or an endpoint we cannot map) the scheduled decode
// instance is kept, because the gateway only routes this stream to decode.
func TestStreamLoopPhase_FallsBackToScheduledWhenServedUnknown(t *testing.T) {
	cases := []struct {
		name  string
		event *extProcPb.ProcessingRequest
	}{
		{"no metadata", responseHeadersEvent(502)},
		{"unknown endpoint", responseHeadersEventServed(502, "10.9.9.9:8080")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pipelineCtx, _, schedulerMgr, _ := newStreamLoopTestContext(t,
				[]*extProcPb.ProcessingRequest{tc.event}, "decode-ins")
			pipelineCtx.InferManager.InstanceMgr = &endpointIndexInstanceManager{
				byEndpoint: map[string]string{"10.0.0.9:8080": "decode-ins-b"},
			}

			require.Nil(t, NewStreamLoopPhase().ExecutePhase(pipelineCtx))

			failures := schedulerMgr.snapshot()
			require.Len(t, failures, 1)
			assert.Equal(t, "decode-ins", failures[0].target)
		})
	}
}

// TestStreamLoopPhase_ReportsTokenEvents pins the per-chunk timing triggers copied
// from the HTTP writer. The token events themselves are not observable from this
// package (the collector's consumer goroutine drains them), so only the timing is
// asserted here.
func TestStreamLoopPhase_ReportsTokenEvents(t *testing.T) {
	events := []*extProcPb.ProcessingRequest{responseHeadersEvent(http.StatusOK)}
	for i := 0; i < 11; i++ {
		events = append(events, responseBodyEvent([]byte("data: {}\n\n"), false))
	}
	events = append(events, responseBodyEvent(nil, true))

	pipelineCtx, _, _, _ := newStreamLoopTestContext(t, events, "decode-ins")
	perfMetrics := &handler.PerfMetrics{}
	pipelineCtx.RequestContext.PerfMetrics = perfMetrics

	require.Nil(t, NewStreamLoopPhase().ExecutePhase(pipelineCtx))

	assert.False(t, perfMetrics.FirstToken.IsZero(), "first token time must be set")
	assert.False(t, perfMetrics.SecondDTokenTime.IsZero(), "second token time must be set")
	assert.False(t, perfMetrics.FirstDTokenTime.After(perfMetrics.SecondDTokenTime),
		"first token must not be later than the second")
}

// TestStreamLoopPhase_ReportsKVTransferError pins the end-to-end path: a 500
// followed by a streamed error frame reaches the failure chain with the flag set.
func TestStreamLoopPhase_ReportsKVTransferError(t *testing.T) {
	events := []*extProcPb.ProcessingRequest{
		responseHeadersEvent(500),
		responseBodyEvent([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n"), false),
		responseBodyEvent([]byte("data: {\"error\":{\"message\":\"KV cache load failed for one or more remote blocks.\",\"type\":\"InternalServerError\",\"code\":500}}\n\n"), true),
	}
	pipelineCtx, _, schedulerMgr, _ := newStreamLoopTestContext(t, events, "decode-ins")

	require.Nil(t, NewStreamLoopPhase().ExecutePhase(pipelineCtx))

	failures := schedulerMgr.snapshot()
	require.Len(t, failures, 1)
	assert.True(t, failures[0].details.IsKVTransferErr)
	assert.Contains(t, failures[0].details.ErrorMessage, "KV cache load failed")
}
