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
	"io"
	"net/http"
	"strconv"
	"time"

	extProcPb "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"route-server/pkg/common/constant"
	"route-server/pkg/common/errs"
	"route-server/pkg/common/health"
	common_infer "route-server/pkg/common/infer"
	"route-server/pkg/common/logger"
	"route-server/pkg/common/openai"
	"route-server/pkg/common/utils"
	"route-server/pkg/route-server/handler"
	"route-server/pkg/route-server/metrics"
)

// StreamLoopPhaseName is the registered type name for the EPP stream-loop phase.
const StreamLoopPhaseName = "StreamLoop"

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
	servingReq := p.servingRequest(ctx)
	if servingReq != nil && ctx.InferManager != nil && ctx.InferManager.WorkerEventCollector != nil {
		// Start the hang-check clock; one completion event closes it in finish.
		ctx.InferManager.WorkerEventCollector.OnRequestNew(servingReq, ctx.RequestContext.InferMsg)
	}

	// EPPReportPhase has already sent the request-side responses
	// Here we only handle response-side events.
	var statusCode int
	var servedEndpoint string
	body := handler.NewExtProcBodyProcessor()
	var cancelErr error
	defer func() { p.reportOutcome(ctx, servingReq, statusCode, servedEndpoint, body, cancelErr) }()

	// Token events and first/second token timing, mirroring the HTTP writer:
	// there one read chunk == one response_body event here.
	var chunks int
	perfMetrics := ctx.GetPerfMetrics()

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
			for _, hv := range v.ResponseHeaders.GetHeaders().GetHeaders() {
				if hv.GetKey() == constant.HTTP2StatusPseudoHeader {
					statusCode, _ = strconv.Atoi(string(hv.GetRawValue()))
				}
			}
			// Evidence that the request really reached an instance: the endpoint the
			// data plane routed to. Absent for local replies and connect failures.
			if endpoint, ok := utils.ServedEndpointFromMetadata(req.GetMetadataContext()); ok {
				servedEndpoint = endpoint
			}
			logger.Log().Debugf("stream_loop [%s]: response headers (status=%d, served=%q) for request [%s]",
				p.PhaseName(), statusCode, servedEndpoint, ctx.RequestId())
			ack = handler.AckResponseHeaders()

		case *extProcPb.ProcessingRequest_ResponseBody:
			body.AppendChunk(v.ResponseBody.Body)
			chunks++
			// Mirrors the HTTP writer's per-chunk triggers: first/second token
			// timing and a token event every 5 chunks.
			if perfMetrics != nil {
				if chunks == 1 {
					perfMetrics.FirstDTokenTime = time.Now()
					perfMetrics.FirstToken = perfMetrics.FirstDTokenTime
					if perfMetrics.PrefillFinish.IsZero() {
						perfMetrics.PrefillFinish = perfMetrics.FirstToken
					}
				} else if chunks == 2 {
					perfMetrics.SecondDTokenTime = time.Now()
				}
			}
			if chunks%5 == 0 {
				p.reportTokenEvent(ctx, servingReq, 5)
			}
			if v.ResponseBody.EndOfStream {
				// Flush the tail so the leader sees the full token count.
				if remainder := chunks % 5; remainder != 0 {
					p.reportTokenEvent(ctx, servingReq, remainder)
				}
				logger.Log().Debugf("stream_loop [%s]: response body end for request [%s]， total chunks cnt=%d",
					p.PhaseName(), ctx.RequestId(), chunks)
			}
			ack = handler.AckResponseBody(v.ResponseBody.Body, v.ResponseBody.EndOfStream)

		case *extProcPb.ProcessingRequest_ResponseTrailers:
			logger.Log().Debugf("stream_loop [%s]: response trailers for request [%s]",
				p.PhaseName(), ctx.RequestId())
			ack = handler.AckResponseTrailers()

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

// RelateInstanceType is not bound to a single instance role.
func (p *StreamLoopPhase) RelateInstanceType() string {
	return ""
}

// reportTokenEvent reports output tokens to the leader, mirroring the HTTP writer's
// OnLocalTokenEvent calls. One response_body event counts as one chunk, so the
// count is an estimate in both paths.
func (p *StreamLoopPhase) reportTokenEvent(ctx *PipelineContext, servingReq utils.GenerateRequest, count int) {
	if count <= 0 || servingReq == nil || ctx.InferManager == nil || ctx.InferManager.WorkerEventCollector == nil {
		return
	}
	inferMsg := ctx.RequestContext.InferMsg
	if inferMsg == nil {
		return
	}
	instance := inferMsg.GetInstance(servingReq.GetType())
	if instance == "" {
		return
	}
	ctx.InferManager.WorkerEventCollector.OnLocalTokenEvent(servingReq.GetRequestId(), instance, count)
}

// servingRequest wraps the parsed request with the serving role, which is how the
// health module resolves the target instance (InferMsg.GetInstance(role)).
func (p *StreamLoopPhase) servingRequest(ctx *PipelineContext) utils.GenerateRequest {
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

// reportOutcome reports the single lifecycle event of the request
func (p *StreamLoopPhase) reportOutcome(ctx *PipelineContext, servingReq utils.GenerateRequest,
	statusCode int, servedEndpoint string, body *handler.ExtProcBodyProcessor, cancelErr error) {
	if servingReq == nil || ctx.InferManager == nil {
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
		p.reportFailure(ctx, servingReq, collector, inferMsg, utils.DetailsFromError(http.StatusOK, cancelErr))
		return
	}

	usage := body.ParseAndRecordTokens()
	p.recordLatency(ctx, usage)
	p.logSummary(ctx, servingReq, statusCode, servedEndpoint, usage, body)

	if statusCode < http.StatusInternalServerError {
		collector.OnRequestSuccess(servingReq, inferMsg)
		return
	}

	details := body.FailureDetails(statusCode, ctx.IsMessages())
	target := p.attributedMsg(ctx, inferMsg, servingReq.GetType(), servedEndpoint)
	logger.Log().Warnf("stream_loop [%s]: request [%s] got status %d from [%s] (%s, served=%q), reporting failure: %s",
		p.PhaseName(), ctx.RequestId(), statusCode, target.GetInstance(servingReq.GetType()),
		servingReq.GetType(), servedEndpoint, details.ErrorMessage)
	p.reportFailure(ctx, servingReq, collector, target, details)
}

// recordLatency records TTFT/TPOT and the per-token latencies, mirroring what
// PostDecodePhaseProcess does for the HTTP pipelines.
func (p *StreamLoopPhase) recordLatency(ctx *PipelineContext, usage *openai.Usage) {
	perfMetrics := ctx.GetPerfMetrics()
	if perfMetrics == nil || perfMetrics.FirstToken.IsZero() {
		// No token was observed, or the pipeline ran without a prepare phase.
		return
	}

	stopTime := time.Now()
	perfMetrics.FinishTime = stopTime

	ttftSec := 0.0
	if perfMetrics.FirstToken.After(perfMetrics.StartTime) {
		ttftSec = perfMetrics.FirstToken.Sub(perfMetrics.StartTime).Seconds()
	}

	completionTokens := 0
	if usage != nil {
		completionTokens = usage.CompletionTokens
	}
	tpotSec := 0.0
	if completionTokens > 1 {
		decodeDuration := stopTime.Sub(perfMetrics.FirstToken)
		tpotSec = computeTPOT(ctx, perfMetrics.StartTime, stopTime, completionTokens-1, decodeDuration)
		if tpotSec > 0 {
			metrics.RecordTPOT(tpotSec, completionTokens-1)
		}
	}
	if ttftSec > 0 {
		metrics.RecordTTFT(ttftSec)
	}

	perfMetrics.Metrics.Store(constant.FirstTokenLatencyMs,
		perfMetrics.FirstToken.Sub(perfMetrics.StartTime).Milliseconds())
	if !perfMetrics.FirstDTokenTime.IsZero() {
		perfMetrics.Metrics.Store(constant.FirstDTokenLatencyMs,
			perfMetrics.FirstDTokenTime.Sub(perfMetrics.StartTime).Milliseconds())
	}
	if !perfMetrics.FirstDTokenTime.IsZero() && perfMetrics.SecondDTokenTime.After(perfMetrics.FirstDTokenTime) {
		perfMetrics.Metrics.Store(constant.SecondDTokenLatencyMs,
			perfMetrics.SecondDTokenTime.Sub(perfMetrics.FirstDTokenTime).Milliseconds())
	}
}

// logSummary reports the request outcome in one line, including the finish reason.
func (p *StreamLoopPhase) logSummary(ctx *PipelineContext, servingReq utils.GenerateRequest,
	statusCode int, servedEndpoint string, usage *openai.Usage, body *handler.ExtProcBodyProcessor) {
	promptTokens, completionTokens := 0, 0
	if usage != nil {
		promptTokens, completionTokens = usage.PromptTokens, usage.CompletionTokens
	}
	perfMetrics := ctx.GetPerfMetrics()
	ttftMs, decodeMs := int64(0), int64(0)
	if perfMetrics != nil && !perfMetrics.FirstToken.IsZero() {
		ttftMs = perfMetrics.FirstToken.Sub(perfMetrics.StartTime).Milliseconds()
		if finish := perfMetrics.FinishTime; !finish.IsZero() {
			decodeMs = finish.Sub(perfMetrics.FirstToken).Milliseconds()
		}
	}

	instance := ""
	if inferMsg := ctx.RequestContext.InferMsg; inferMsg != nil {
		instance = inferMsg.GetInstance(servingReq.GetType())
	}
	logger.Log().Infof("stream_loop [%s]: request [%s] done, instance=%s role=%s status=%d served=%q "+
		"finish_reason=%s prompt_tokens=%d completion_tokens=%d ttft_ms=%d decode_ms=%d",
		p.PhaseName(), ctx.RequestId(), instance, servingReq.GetType(), statusCode, servedEndpoint,
		body.ParseFinishReason(), promptTokens, completionTokens, ttftMs, decodeMs)
}

// attributedMsg points the failure at the instance the data plane really used.
// Without that evidence the scheduled role is kept: the gateway only ever routes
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

	attributed := &health.InferMsg{
		IsTesting: inferMsg.IsTesting,
		Instances: make(map[string]string, 3),
		SkipFlags: make(map[string]string, 3),
	}
	for _, r := range []string{constant.Decode, constant.Prefill, constant.Encode} {
		attributed.Instances[r] = inferMsg.GetInstance(r)
		if reason, skipped := inferMsg.IsSkipped(r); skipped {
			attributed.SkipFlags[r] = reason
		}
	}
	attributed.Instances[role] = ids[0]
	return attributed
}

// reportFailure reuses the regular failure chain (fallback health module +
// event collector).
func (p *StreamLoopPhase) reportFailure(ctx *PipelineContext, servingReq utils.GenerateRequest,
	collector *health.WorkerEventCollector, inferMsg *health.InferMsg, details *utils.InstanceFailureDetails) {
	if ctx.InferManager.SchedulerMgr == nil {
		collector.OnRequestFail(servingReq, inferMsg, details)
		return
	}
	handler.ReportInstanceFailure(details, inferMsg, servingReq, collector, ctx.InferManager.SchedulerMgr)
}
