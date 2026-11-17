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
	"bytes"
	"fmt"
	"io"
	"net/http"

	extProcPb "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"route-server/pkg/common/constant"
	"route-server/pkg/common/errs"
	"route-server/pkg/common/health"
	common_infer "route-server/pkg/common/infer"
	"route-server/pkg/common/logger"
	"route-server/pkg/common/utils"
	"route-server/pkg/route-server/handler"
)

// StreamLoopPhaseName is the registered type name for the EPP stream-loop phase.
const StreamLoopPhaseName = "StreamLoop"

// maxBodyWindow caps the response body kept for error parsing; the rest is
// dropped, so errors that only show up at the end of a long stream are missed.
const maxBodyWindow = 64 * 1024

// StreamLoopPhase owns the ext-proc stream after EPPReportPhase answered the
// request side: it acks every response-side event and reports the outcome at the
// end. It blocks until the stream ends, so the pipeline lifetime equals the
// request lifetime (same model as DummyPhase).
type StreamLoopPhase struct {
	*BasePhase
}

// NewStreamLoopPhase creates a StreamLoopPhase.
func NewStreamLoopPhase() Phase {
	return &StreamLoopPhase{
		BasePhase: NewBasePhase(StreamLoopPhaseName, ""),
	}
}

// Init validates the phase config.
func (p *StreamLoopPhase) Init(phaseCfg *common_infer.PhaseConfig) error {
	return p.BasePhase.Init(phaseCfg)
}

// ExecutePhase takes over the gRPC stream and runs the response-side event loop.
// This method blocks until the stream ends or the context is cancelled.
func (p *StreamLoopPhase) ExecutePhase(ctx *PipelineContext) *errs.RSError {
	// Gin-mode pipelines never declare this phase; the nil check keeps a
	// misconfigured pipeline from deadlocking on DoneChannel.
	stream := ctx.GrpcStream()
	if stream == nil {
		return nil
	}

	// The gateway sends the request to the decode endpoint (see deploy/pipelines/
	// gie/*.yaml), so this response stream belongs to that role.
	subReq := p.subRequest(ctx)
	if subReq != nil && ctx.InferManager != nil && ctx.InferManager.WorkerEventCollector != nil {
		// Start the hang-check clock; one completion event closes it in finish.
		ctx.InferManager.WorkerEventCollector.OnRequestNew(subReq, ctx.RequestContext.InferMsg)
	}

	// WriteToHeaderPhase has already sent the request-side responses
	// Here we only handle response-side events.
	var statusCode int
	var servedEndpoint string
	var bodyBuf []byte
	var cancelErr error
	defer func() { p.reportOutcome(ctx, subReq, statusCode, servedEndpoint, bodyBuf, cancelErr) }()

	for {
		// Check context cancellation
		select {
		case <-stream.Context().Done():
			cancelErr = stream.Context().Err()
			logger.Log().Debugf("stream_loop [%s]: stream context cancelled for request [%s]",
				p.PhaseName(), ctx.RequestId())
			return nil
		default:
		}

		req, err := stream.Recv()
		if err == io.EOF || status.Code(err) == codes.Canceled {
			logger.Log().Debugf("stream_loop [%s]: stream ended (EOF) for request [%s]",
				p.PhaseName(), ctx.RequestId())
			return nil
		}
		if err != nil {
			logger.Log().Warnf("stream_loop [%s]: recv error for request [%s]: %v",
				p.PhaseName(), ctx.RequestId(), err)
			return nil
		}

		var ack *extProcPb.ProcessingResponse
		switch v := req.Request.(type) {

		case *extProcPb.ProcessingRequest_ResponseHeaders:
			statusCode = p.extractStatusCode(v)
			// Evidence that the request really reached an instance: the endpoint the
			// data plane routed to. Absent for local replies and connect failures.
			if endpoint, ok := utils.ServedEndpointFromMetadata(req.GetMetadataContext()); ok {
				servedEndpoint = endpoint
			}
			logger.Log().Debugf("stream_loop [%s]: response headers (status=%d, served=%q) for request [%s]",
				p.PhaseName(), statusCode, servedEndpoint, ctx.RequestId())
			ack = handler.AckResponseHeaders()

		case *extProcPb.ProcessingRequest_ResponseBody:
			// Bounded window only: the tail of a long stream is dropped.
			if room := maxBodyWindow - len(bodyBuf); room > 0 {
				bodyBuf = append(bodyBuf, v.ResponseBody.Body[:min(len(v.ResponseBody.Body), room)]...)
			}
			if v.ResponseBody.EndOfStream {
				logger.Log().Debugf("stream_loop [%s]: response body end (kept=%d) for request [%s]",
					p.PhaseName(), len(bodyBuf), ctx.RequestId())
			}
			ack = handler.AckResponseBody()

		case *extProcPb.ProcessingRequest_ResponseTrailers:
			logger.Log().Debugf("stream_loop [%s]: response trailers for request [%s]",
				p.PhaseName(), ctx.RequestId())
			ack = handler.AckResponseTrailers()

		// Late request-side events (streamed request bodies arrive after scheduling).
		case *extProcPb.ProcessingRequest_RequestHeaders:
			ack = handler.AckRequestHeaders()

		case *extProcPb.ProcessingRequest_RequestBody:
			ack = handler.AckBody()

		case *extProcPb.ProcessingRequest_RequestTrailers:
			ack = handler.AckRequestTrailers()

		default:
			logger.Log().Warnf("stream_loop [%s]: unhandled event %T for request [%s]", p.PhaseName(), req.Request, ctx.RequestId())
			continue
		}

		if sendErr := stream.Send(ack); sendErr != nil {
			logger.Log().Warnf("stream_loop [%s]: failed to ack event %T: %v", p.PhaseName(), req.Request, sendErr)
			return nil
		}
	}
}

// extractStatusCode extracts the HTTP status code from a ResponseHeaders event.
func (p *StreamLoopPhase) extractStatusCode(v *extProcPb.ProcessingRequest_ResponseHeaders) int {
	if v == nil || v.ResponseHeaders == nil || v.ResponseHeaders.Headers == nil {
		return 0
	}
	for _, hv := range v.ResponseHeaders.Headers.Headers {
		if hv.Key == ":status" {
			var code int
			fmt.Sscanf(string(hv.RawValue), "%d", &code)
			return code
		}
	}
	return 0
}

// subRequest wraps the parsed request with the serving role, which is how the
// health module resolves the target instance (InferMsg.GetInstance(role)).
func (p *StreamLoopPhase) subRequest(ctx *PipelineContext) utils.GenerateRequest {
	inferMsg := ctx.RequestContext.InferMsg
	if inferMsg == nil {
		return nil
	}

	// Decode first: the gateway sends the request there; prefill/encode are only
	// hints handed to decode.
	var role string
	for _, candidate := range []string{constant.Decode, constant.Prefill, constant.Encode} {
		if _, skipped := inferMsg.IsSkipped(candidate); skipped {
			continue
		}
		if inferMsg.GetInstance(candidate) != "" {
			role = candidate
			break
		}
	}
	if role == "" {
		return nil
	}

	wrapped := utils.WrapRequest(ctx.RequestContext.ParsedRequest, false)
	if wrapped == nil {
		return nil
	}
	wrapped.Type = role
	return wrapped
}

// reportOutcome reports the single lifecycle event of the request: a 5xx (or a
// cancelled request) goes through ReportInstanceFailure, anything else counts as
// success. statusCode 0 means no response headers were observed (e.g. the data
// plane skips response forwarding).
func (p *StreamLoopPhase) reportOutcome(ctx *PipelineContext, subReq utils.GenerateRequest,
	statusCode int, servedEndpoint string, body []byte, cancelErr error) {
	if subReq == nil || ctx.InferManager == nil {
		return
	}
	collector := ctx.InferManager.WorkerEventCollector
	inferMsg := ctx.RequestContext.InferMsg
	if collector == nil || inferMsg == nil {
		return
	}

	// Client cancelled the request: not an instance failure, but the hang checker
	// still needs the request to be closed.
	if cancelErr != nil {
		p.reportFailure(ctx, subReq, collector, inferMsg, utils.DetailsFromError(http.StatusOK, cancelErr))
		return
	}

	if statusCode < http.StatusInternalServerError {
		collector.OnRequestSuccess(subReq, inferMsg)
		logger.Log().Debugf("stream_loop [%s]: request [%s] finished with status %d, success reported",
			p.PhaseName(), ctx.RequestId(), statusCode)
		return
	}

	details := failureDetails(statusCode, body, ctx.IsMessages())
	target := p.attributedMsg(ctx, inferMsg, subReq.GetType(), servedEndpoint)
	logger.Log().Warnf("stream_loop [%s]: request [%s] got status %d from [%s] (%s, served=%q), reporting failure: %s",
		p.PhaseName(), ctx.RequestId(), statusCode, target.GetInstance(subReq.GetType()),
		subReq.GetType(), servedEndpoint, details.ErrorMessage)
	p.reportFailure(ctx, subReq, collector, target, details)
}

// attributedMsg points the failure at the instance the data plane really used.
// Without that evidence the scheduled role is kept: the gateway only ever routes
// this response stream to the decode instance.
func (p *StreamLoopPhase) attributedMsg(ctx *PipelineContext, inferMsg *health.InferMsg,
	role string, servedEndpoint string) *health.InferMsg {
	if servedEndpoint == "" || ctx.InferManager.InstanceMgr == nil {
		return inferMsg
	}

	ids := ctx.InferManager.InstanceMgr.GetInstanceIDsByEndpoints(role, []string{servedEndpoint})
	if len(ids) == 0 {
		logger.Log().Debugf("stream_loop [%s]: served endpoint [%s] matches no [%s] instance, keeping scheduled attribution",
			p.PhaseName(), servedEndpoint, role)
		return inferMsg
	}
	if scheduled := inferMsg.GetInstance(role); ids[0] != scheduled {
		logger.Log().Infof("stream_loop [%s]: served instance [%s] differs from scheduled [%s], blaming the served one",
			p.PhaseName(), ids[0], scheduled)
	}
	return inferMsgWithInstance(inferMsg, role, ids[0])
}

// inferMsgWithInstance clones the role -> instance mapping with one role replaced.
func inferMsgWithInstance(src *health.InferMsg, role string, instance string) *health.InferMsg {
	out := &health.InferMsg{
		IsTesting: src.IsTesting,
		Instances: make(map[string]string, 3),
		SkipFlags: make(map[string]string, 3),
	}
	for _, r := range []string{constant.Decode, constant.Prefill, constant.Encode} {
		out.Instances[r] = src.GetInstance(r)
		if reason, skipped := src.IsSkipped(r); skipped {
			out.SkipFlags[r] = reason
		}
	}
	out.Instances[role] = instance
	return out
}

// reportFailure reuses the regular failure chain (fallback health module +
// event collector).
func (p *StreamLoopPhase) reportFailure(ctx *PipelineContext, subReq utils.GenerateRequest,
	collector *health.WorkerEventCollector, inferMsg *health.InferMsg, details *utils.InstanceFailureDetails) {
	if ctx.InferManager.SchedulerMgr == nil {
		collector.OnRequestFail(subReq, inferMsg, details)
		return
	}
	handler.ReportInstanceFailure(details, inferMsg, subReq, collector, ctx.InferManager.SchedulerMgr)
}

// failureDetails parses a JSON error body (non-stream case); SSE bodies would
// need frame parsing, which is not done yet.
func failureDetails(statusCode int, body []byte, isMessages bool) *utils.InstanceFailureDetails {
	if isJSON(body) {
		if details, _ := utils.DetailsFromNonStreamResponse(statusCode, body, isMessages); details != nil {
			return details
		}
	}
	return &utils.InstanceFailureDetails{
		StatusCode:   statusCode,
		ErrorMessage: constant.UnKnownReason,
	}
}

// isJSON reports whether body looks like a JSON object.
func isJSON(body []byte) bool {
	trimmed := bytes.TrimSpace(body)
	return len(trimmed) > 0 && trimmed[0] == '{'
}

// RelateInstanceType is not bound to a single instance role.
func (p *StreamLoopPhase) RelateInstanceType() string {
	return ""
}
