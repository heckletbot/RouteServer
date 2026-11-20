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
	"net/http"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extProcPb "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
)

// ExtProcSource is the optional EPP capability: ext-proc stream + request metadata.
type ExtProcSource interface {
	GrpcStream() extProcPb.ExternalProcessor_ProcessServer
	// Metadata nil when the data plane sent none.
	Metadata() *corev3.Metadata
}

// GrpcRequestSource adapts a gRPC ext-proc stream to RequestSource
type GrpcRequestSource struct {
	Ctx       context.Context
	Hdr       http.Header
	BodyBytes []byte
	Path      string
	Stream    extProcPb.ExternalProcessor_ProcessServer
	// MetadataCtx is the request's ext-proc metadata_context (GIE filter metadata).
	MetadataCtx *corev3.Metadata
	// HasBody records whether the request had a body
	HasBody bool
	// MaxBodyResponseBytes caps the payload of one ext-proc body response; a
	// non-positive value echoes the whole body in a single response.
	MaxBodyResponseBytes int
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

func (g *GrpcRequestSource) Type() string {
	return GRPCRequest
}

func (g *GrpcRequestSource) GrpcStream() extProcPb.ExternalProcessor_ProcessServer {
	return g.Stream
}

func (g *GrpcRequestSource) Metadata() *corev3.Metadata {
	return g.MetadataCtx
}
