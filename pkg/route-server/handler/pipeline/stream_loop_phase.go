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
	"fmt"
	"io"

	extProcPb "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"route-server/pkg/common/errs"
	common_infer "route-server/pkg/common/infer"
	"route-server/pkg/common/logger"
	"route-server/pkg/route-server/handler"
)

// StreamLoopPhaseName is the registered type name for the EPP stream-loop phase.
const StreamLoopPhaseName = "StreamLoop"

// maxResponseBodySize limits the amount of response body buffered in memory
// for health-check parsing (e.g. PD linkdown error detection).
const maxResponseBodySize = 10 * 1024 * 1024 // 10MB

// StreamLoopPhase is a blocking phase that takes full ownership of the gRPC
// ext-proc stream for response-side events. EPPReportPhase has already
// answered the request side (HeadersResponse + BodyResponse ack); this phase:
//
//  1. Enters a Recv/Send loop for response-side events (ResponseHeaders,
//     ResponseBody, trailers), acking each message and extracting health-check
//     signals (HTTP status code → 500 check, response body → PD linkdown).
//  2. Exits when the stream ends (io.EOF / codes.Canceled) or the context is
//     cancelled.
//
// The pipeline runner waits for all phases to finish (defer wg.Wait() in
// ExecutePipeline), so this blocking phase makes the pipeline lifecycle equal
// to the stream lifecycle — same model as the existing DummyPhase.
//
// This phase uses extProcPb.ExternalProcessor_ProcessServer (a third-party
// type from go-control-plane) directly, just as other phases use gin.Context
// (a third-party type). No project-internal circular dependency is introduced.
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
	// StreamLoop only belongs to EPP (gRPC) pipelines — gin-mode pipeline configs
	// never declare it. The nil check is pure defense (a misconfigured gin
	// pipeline must not hang here waiting for DoneChannel, which would deadlock
	// since ExecutePipeline's defer closes it only after this phase returns).
	stream := ctx.GrpcStream()
	if stream == nil {
		return nil
	}

	// WriteToHeaderPhase has already sent the request-side responses
	// (HeadersResponse with scheduling result + BodyResponse ack).
	// Here we only handle response-side events.
	var statusCode int
	var bodyBuf []byte

	for {
		// Check context cancellation
		select {
		case <-stream.Context().Done():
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

		switch v := req.Request.(type) {

		case *extProcPb.ProcessingRequest_ResponseHeaders:
			// Extract HTTP status code for health checking (§3.2: consecutive 500)
			statusCode = p.extractStatusCode(v)
			logger.Log().Debugf("stream_loop [%s]: response headers (status=%d) for request [%s]",
				p.PhaseName(), statusCode, ctx.RequestId())

			if statusCode >= 500 {
				// Report 500 to health check (§3.2)
				p.reportFailure(ctx, statusCode, nil)
			}

			// Ack
			if sendErr := stream.Send(handler.AckResponseHeaders()); sendErr != nil {
				logger.Log().Warnf("stream_loop [%s]: failed to ack response headers: %v",
					p.PhaseName(), sendErr)
				return nil
			}

		case *extProcPb.ProcessingRequest_ResponseBody:
			// Accumulate body for health-check parsing (§3.5: PD linkdown)
			if len(bodyBuf)+len(v.ResponseBody.Body) > maxResponseBodySize {
				logger.Log().Warnf("stream_loop [%s]: response body size limit exceeded, discarding buffer",
					p.PhaseName())
				bodyBuf = bodyBuf[:0]
			}
			bodyBuf = append(bodyBuf, v.ResponseBody.Body...)

			if v.ResponseBody.EndOfStream {
				// Complete response body — parse for health-check signals (§3.5)
				if statusCode >= 500 || statusCode == 0 {
					p.reportFailure(ctx, statusCode, bodyBuf)
				}
				bodyBuf = nil
			}

			// Ack
			if sendErr := stream.Send(handler.AckResponseBody()); sendErr != nil {
				logger.Log().Warnf("stream_loop [%s]: failed to ack response body: %v",
					p.PhaseName(), sendErr)
				return nil
			}

		default:
			// RequestTrailers / ResponseTrailers — ack and continue
			if sendErr := stream.Send(handler.AckResponseBody()); sendErr != nil {
				return nil
			}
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

// reportFailure reports a backend failure to the health-check system.
// This reuses the existing ReportInstanceFailure chain (§3.6.4).
// body is the complete response body (may be nil for status-code-only checks).
func (p *StreamLoopPhase) reportFailure(ctx *PipelineContext, statusCode int, body []byte) {
	// TODO(§3): Wire to handler.ReportInstanceFailure.
	// For now, log the signal — the actual health-check integration will
	// parse body for PD linkdown errors and call the existing failure chain.
	logger.Log().Debugf("stream_loop [%s]: health signal — status=%d, bodyLen=%d for request [%s]",
		p.PhaseName(), statusCode, len(body), ctx.RequestId())
}

// RelateInstanceType is not bound to a single instance role.
func (p *StreamLoopPhase) RelateInstanceType() string {
	return ""
}
