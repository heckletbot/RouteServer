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

	"github.com/gin-gonic/gin"

	"route-server/pkg/common/logger"
)

// GinContextSource is the optional HTTP capability: the *gin.Context used to
// write the response. EPP sources do not implement it.
type GinContextSource interface {
	GinContext() *gin.Context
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
