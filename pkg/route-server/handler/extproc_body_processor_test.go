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

package handler

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commoncfg "route-server/pkg/common/config"
	"route-server/pkg/route-server/metrics"
)

// extProcBodyProcessorOf feeds raw bytes through the same processor the phase uses,
// chunk by chunk.
func extProcBodyProcessorOf(chunks ...string) *ExtProcBodyProcessor {
	body := NewExtProcBodyProcessor()
	for _, chunk := range chunks {
		body.AppendChunk([]byte(chunk))
	}
	return body
}

// TestExtProcBodyProcessorUsage pins token accounting: a streamed response carries usage in
// the frame before the trailing [DONE], a non-stream response in its body.
func TestExtProcBodyProcessorUsage(t *testing.T) {
	metrics.InitMetrics(&commoncfg.MetricsCfg{Enable: true})
	const usageFrame = `data: {"choices":[],"usage":{"prompt_tokens":11,"completion_tokens":7,"total_tokens":18}}` + "\n\n"

	t.Run("streamed response", func(t *testing.T) {
		body := extProcBodyProcessorOf(`data: {"choices":[{"delta":{"content":"hi"}}]}`+"\n\n", usageFrame, "data: [DONE]\n\n")
		usage := body.ParseAndRecordTokens()
		require.NotNil(t, usage)
		assert.Equal(t, 11, usage.PromptTokens)
		assert.Equal(t, 7, usage.CompletionTokens)
	})

	t.Run("non-stream response", func(t *testing.T) {
		body := extProcBodyProcessorOf(`{"choices":[],"usage":{"prompt_tokens":5,"completion_tokens":3}}`)
		usage := body.ParseAndRecordTokens()
		require.NotNil(t, usage)
		assert.Equal(t, 5, usage.PromptTokens)
	})

	t.Run("zero prompt tokens is not recorded", func(t *testing.T) {
		body := extProcBodyProcessorOf(`{"choices":[],"usage":{"prompt_tokens":0,"completion_tokens":9}}`)
		assert.Nil(t, body.ParseAndRecordTokens())
	})
}

// TestExtProcBodyProcessorFailureDetails covers both response shapes and the KV-transfer
// marker that drives the PD link blacklist.
func TestExtProcBodyProcessorFailureDetails(t *testing.T) {
	const normalFrame = `data: {"choices":[{"delta":{"content":"hi"}}]}` + "\n\n"
	const kvErrorFrame = `data: {"error":{"message":"pd link is down!","type":"PDLinkDownError","code":500}}` + "\n\n"

	t.Run("non-stream json error", func(t *testing.T) {
		details := extProcBodyProcessorOf(`{"error":{"code":500,"message":"link down"}}`).FailureDetails(http.StatusInternalServerError, false)
		require.NotNil(t, details)
		assert.Equal(t, 500, details.StatusCode)
		assert.Equal(t, "link down", details.ErrorMessage)
	})

	t.Run("stream error frame", func(t *testing.T) {
		details := extProcBodyProcessorOf(normalFrame+kvErrorFrame).FailureDetails(http.StatusInternalServerError, false)
		require.NotNil(t, details)
		assert.True(t, details.IsKVTransferErr)
		assert.Equal(t, "pd link is down!", details.ErrorMessage)
	})

	t.Run("chunk boundaries may split a frame", func(t *testing.T) {
		raw := normalFrame + kvErrorFrame
		var chunks []string
		for len(raw) > 0 {
			n := min(len(raw), 7)
			chunks = append(chunks, raw[:n])
			raw = raw[n:]
		}
		details := extProcBodyProcessorOf(chunks...).FailureDetails(http.StatusInternalServerError, false)
		require.NotNil(t, details)
		assert.True(t, details.IsKVTransferErr)
	})

	t.Run("plain text falls back to status", func(t *testing.T) {
		details := extProcBodyProcessorOf("upstream connect error").FailureDetails(http.StatusServiceUnavailable, false)
		require.NotNil(t, details)
		assert.Equal(t, http.StatusServiceUnavailable, details.StatusCode)
		// Same as the HTTP path: a non-JSON body is reported verbatim.
		assert.Equal(t, "upstream connect error", details.ErrorMessage)
	})
}

// TestExtProcBodyProcessorFinishReason pins the streamed finish reason, which the HTTP path
// reads from the oldest retained line.
func TestExtProcBodyProcessorFinishReason(t *testing.T) {
	body := extProcBodyProcessorOf(
		`data: {"choices":[{"delta":{},"finish_reason":"stop"}]}`+"\n\n",
		`data: {"choices":[],"usage":{"prompt_tokens":3,"completion_tokens":1}}`+"\n\n",
		"data: [DONE]\n\n",
	)
	assert.Equal(t, "stop", body.ParseFinishReason())
}
