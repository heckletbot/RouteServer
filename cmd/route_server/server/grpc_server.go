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
	"fmt"
	"io"
	"net"
	"net/http"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extProcPb "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthgrpc "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	commoncfg "route-server/pkg/common/config"
	"route-server/pkg/common/logger"
	"route-server/pkg/route-server/handler"
	"route-server/pkg/route-server/handler/pipeline"
	"route-server/pkg/route-server/middleware"
)

// startGrpcExtProcServer starts the Envoy ext-proc gRPC server
func startGrpcExtProcServer(ctx context.Context, addr string, handler extProcPb.ExternalProcessorServer) error {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("grpc server listen on %s failed: %w", addr, err)
	}

	grpcServer := grpc.NewServer()

	// Register the Envoy-required entry point: ext-proc v3 protocol
	extProcPb.RegisterExternalProcessorServer(grpcServer, handler)

	// Register gRPC health protocol service (for Kubernetes readiness/liveness probes)
	healthSvc := health.NewServer()
	healthgrpc.RegisterHealthServer(grpcServer, healthSvc)
	healthSvc.SetServingStatus(extProcPb.ExternalProcessor_ServiceDesc.ServiceName,
		healthgrpc.HealthCheckResponse_SERVING)

	logger.Log().Infof("Starting gRPC ext-proc server on %s", addr)

	go func() {
		if err := grpcServer.Serve(lis); err != nil && err != grpc.ErrServerStopped {
			logger.Log().Errorf("gRPC ext-proc server error: %v", err)
		}
	}()

	go func() {
		<-ctx.Done()
		logger.Log().Infof("gRPC ext-proc server shutting down (context cancelled)")
		grpcServer.GracefulStop()
	}()

	return nil
}

// ExtProcHandler implements extProcPb.ExternalProcessorServer
type ExtProcHandler struct {
	infer *pipeline.PipelineInfer
	cfg   *commoncfg.ServerConfig
}

func NewExtProcHandler(infer *pipeline.PipelineInfer, cfg *commoncfg.ServerConfig) *ExtProcHandler {
	return &ExtProcHandler{infer: infer, cfg: cfg}
}

func (h *ExtProcHandler) Process(srv extProcPb.ExternalProcessor_ProcessServer) error {
	ctx := srv.Context()
	logger.Log().Infof("ext-proc: new stream started")

	var bodyBuf []byte
	var reqHeader http.Header
	var reqPath string
	var metadata *corev3.Metadata
	var hasBody bool

	for {
		select {
		case <-ctx.Done():
			logger.Log().Infof("ext-proc: stream context cancelled")
			return ctx.Err()
		default:
		}
		req, err := srv.Recv()
		if err == io.EOF || status.Code(err) == codes.Canceled {
			logger.Log().Infof("ext-proc: stream ended (EOF)")
			return nil
		}
		if err != nil {
			return status.Errorf(codes.Unknown, "ext-proc: cannot receive stream request: %v", err)
		}
		// Every message may carry the request metadata; keep the latest one. It
		// transports the GIE endpoint subset hint to the pipeline.
		if reqMetadata := req.GetMetadataContext(); reqMetadata != nil {
			metadata = reqMetadata
		}
		switch v := req.Request.(type) {
		case *extProcPb.ProcessingRequest_RequestHeaders:
			logger.Log().Infof("ext-proc: received request headers (endOfStream=%v)", v.RequestHeaders.EndOfStream)
			reqHeader = handler.ExtractHeaders(v.RequestHeaders.Headers)
			reqPath = handler.ExtractPath(reqHeader)

			// rate limiting : if the path is over the configured RPM, reject with an ImmediateResponse(429).
			if allowed, err := middleware.AllowRequestGlobal(reqPath); err != nil || !allowed {
				logger.Log().Warnf("ext-proc: rate limit exceeded for path %s: %v", reqPath, err)
				resp := handler.BuildScheduleResponse(nil, nil, http.StatusTooManyRequests, "rate limit exceeded")
				if sendErr := srv.Send(resp); sendErr != nil {
					return status.Errorf(codes.Unknown, "ext-proc: failed to send rate limit response: %v", sendErr)
				}
				return nil
			}

			if v.RequestHeaders.EndOfStream {
				// has no body, run scheduling immediately, then close the stream.
				hasBody = false
				h.runSchedule(srv, ctx, reqHeader, metadata, nil, reqPath, hasBody)
				return nil
			}
			hasBody = true
		case *extProcPb.ProcessingRequest_RequestBody:
			//  rate limiting : if the path is over the configured size, reject with an ImmediateResponse(429).
			maxBodyBytes := h.cfg.MaxRequestBodySizeMB * 1024 * 1024
			if len(bodyBuf)+len(v.RequestBody.Body) > int(maxBodyBytes) {
				logger.Log().Errorf("ext-proc: request body size limit exceeded (%d bytes)", len(bodyBuf)+len(v.RequestBody.Body))
				return status.Errorf(codes.ResourceExhausted, "request body size limit of %d bytes exceeded", maxBodyBytes)
			}
			bodyBuf = append(bodyBuf, v.RequestBody.Body...)
			if v.RequestBody.EndOfStream {
				logger.Log().Infof("ext-proc: request body complete (%d bytes), running scheduling pipeline", len(bodyBuf))
				h.runSchedule(srv, ctx, reqHeader, metadata, bodyBuf, reqPath, hasBody)
				return nil
			}
		case *extProcPb.ProcessingRequest_RequestTrailers:
			// Streamed bodies end with trailers instead of end_of_stream on the body.
			logger.Log().Debugf("ext-proc: received request trailers, running scheduling pipeline")
			if sendErr := srv.Send(handler.AckRequestTrailers()); sendErr != nil {
				return status.Errorf(codes.Unknown, "ext-proc: failed to ack request trailers: %v", sendErr)
			}
			h.runSchedule(srv, ctx, reqHeader, metadata, bodyBuf, reqPath, hasBody)
			return nil
		default:
			logger.Log().Warnf("ext-proc: unhandled request-side event %T", req.Request)
		}
	}
}

func (h *ExtProcHandler) runSchedule(srv extProcPb.ExternalProcessor_ProcessServer,
	ctx context.Context, header http.Header, metadata *corev3.Metadata, body []byte, path string, hasBody bool) {
	src := &pipeline.GrpcRequestSource{
		Ctx:         ctx,
		Hdr:         header,
		BodyBytes:   body,
		Path:        path,
		Stream:      srv,
		MetadataCtx: metadata,
		HasBody:     hasBody,
	}

	h.infer.GrpcInfer(src)
}
