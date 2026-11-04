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
	"context"
	"io"
	"net/http"
	"sync"

	extProcPb "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"github.com/gin-gonic/gin"

	"route-server/pkg/common/logger"
)

const (
	HttpRequest = "http"
	GRPCRequest = "grpc"
)

// RequestSource abstracts the request metadata
type RequestSource interface {
	// Type returns the transport kind backing this source
	Type() string
	// Context returns the request-lifecycle context (for cancel / timeout / span).
	Context() context.Context

	Header() http.Header
	Body() []byte
	RequestPath() string
	HTTPRequest() *http.Request

	IsChat() bool
	IsMessages() bool

	// GinContext returns the underlying *gin.Context for the request
	GinContext() *gin.Context
	// GrpcStream returns the ext-proc bidirectional stream handle for the request
	GrpcStream() extProcPb.ExternalProcessor_ProcessServer
}

type GinRequestSource struct {
	Ctx *gin.Context

	// bodyOnce ensures the body is read from the gin stream exactly once;
	// cachedBody holds the result for all subsequent callers.
	bodyOnce    sync.Once
	cachedBody  []byte
	bodyReadErr error
}

func (g *GinRequestSource) Context() context.Context {
	if g.Ctx == nil {
		return context.Background()
	}
	return g.Ctx.Request.Context()
}

func (g *GinRequestSource) Header() http.Header {
	if g.Ctx == nil {
		return http.Header{}
	}
	return g.Ctx.Request.Header
}

func (g *GinRequestSource) Body() []byte {
	g.bodyOnce.Do(func() {
		if g.Ctx == nil || g.Ctx.Request == nil || g.Ctx.Request.Body == nil {
			return
		}
		g.cachedBody, g.bodyReadErr = io.ReadAll(g.Ctx.Request.Body)
		if g.bodyReadErr != nil {
			logger.Log().Errorf("GinRequestSource: failed to read body: %v", g.bodyReadErr)
			return
		}
		// Put the bytes back so gin's downstream handlers can still read them.
		g.Ctx.Request.Body = io.NopCloser(bytes.NewReader(g.cachedBody))
	})
	return g.cachedBody
}

func (g *GinRequestSource) RequestPath() string {
	if g.Ctx == nil || g.Ctx.Request == nil {
		return ""
	}
	return g.Ctx.Request.URL.Path
}

func (g *GinRequestSource) HTTPRequest() *http.Request {
	if g.Ctx == nil {
		return nil
	}
	return g.Ctx.Request
}

func (g *GinRequestSource) IsChat() bool {
	path := g.RequestPath()
	return path == "/v1/chat/completions" || path == "v1/chat/completions"
}

func (g *GinRequestSource) IsMessages() bool {
	path := g.RequestPath()
	return path == "/v1/messages" || path == "v1/messages"
}

func (g *GinRequestSource) Type() string {
	return HttpRequest
}

func (g *GinRequestSource) GinContext() *gin.Context {
	return g.Ctx
}

func (g *GinRequestSource) GrpcStream() extProcPb.ExternalProcessor_ProcessServer {
	// gin mode has no gRPC stream.
	return nil
}

// GrpcRequestSource adapts a gRPC ext-proc stream to RequestSource
type GrpcRequestSource struct {
	Ctx       context.Context
	Hdr       http.Header
	BodyBytes []byte
	Path      string
	Stream    extProcPb.ExternalProcessor_ProcessServer
	// HasBody records whether the request had a body
	HasBody bool
	// cachedReq is built once and reused
	cachedReq *http.Request
}

func (g *GrpcRequestSource) Context() context.Context {
	if g.Ctx == nil {
		return context.Background()
	}
	return g.Ctx
}

func (g *GrpcRequestSource) Header() http.Header {
	if g.Hdr == nil {
		return http.Header{}
	}
	return g.Hdr
}

func (g *GrpcRequestSource) Body() []byte {
	return g.BodyBytes
}

func (g *GrpcRequestSource) RequestPath() string {
	return g.Path
}

// HTTPRequest builds a synthetic *http.Request from the ext-proc header/body/
// context. The request is built once and cached — all callers get the same
// instance, consistent with GinRequestSource.HTTPRequest().
func (g *GrpcRequestSource) HTTPRequest() *http.Request {
	if g.cachedReq == nil {
		req, _ := http.NewRequestWithContext(g.Context(), http.MethodPost, g.Path, bytes.NewReader(g.BodyBytes))
		if req != nil {
			req.Header = g.Header()
		}
		g.cachedReq = req
	}
	return g.cachedReq
}

func (g *GrpcRequestSource) IsChat() bool {
	path := g.RequestPath()
	return path == "/v1/chat/completions" || path == "v1/chat/completions"
}

func (g *GrpcRequestSource) IsMessages() bool {
	path := g.RequestPath()
	return path == "/v1/messages" || path == "v1/messages"
}

func (g *GrpcRequestSource) GinContext() *gin.Context {
	// gRPC mode has no gin.Context.
	return nil
}

func (g *GrpcRequestSource) Type() string {
	return GRPCRequest
}

func (g *GrpcRequestSource) GrpcStream() extProcPb.ExternalProcessor_ProcessServer {
	return g.Stream
}
