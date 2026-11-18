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
	"route-server/pkg/common/constant"
	"route-server/pkg/common/openai"
	"route-server/pkg/common/utils"
)

type ExtProcBodyProcessor struct {
	stream StreamDataProcessor
	raw    []byte
}

// NewExtProcBodyProcessor creates a processor that keeps the same number of trailing
// lines as the HTTP path, so error and usage extraction behave identically.
func NewExtProcBodyProcessor() *ExtProcBodyProcessor {
	return &ExtProcBodyProcessor{stream: StreamDataProcessor{retainLineNums: DecodeRemainLineNums}}
}

// AppendChunk adds one response_body event payload.
func (b *ExtProcBodyProcessor) AppendChunk(chunk []byte) {
	if len(chunk) == 0 {
		return
	}
	b.raw = append(b.raw, chunk...)
	b.stream.ProcessStream(string(chunk))
}

// FailureDetails extracts the failure details the same way the HTTP path does
func (b *ExtProcBodyProcessor) FailureDetails(statusCode int, isMessages bool) *utils.InstanceFailureDetails {
	if details, _, _, _ := b.stream.ParseAndRecordError(); details != nil {
		return details
	}
	// ext-proc only: the gateway may close the stream right after the error frame,
	// so the newest line is inspected too (the HTTP path assumes a trailing
	// [DONE] after it).
	if lines := b.stream.lastLines; len(lines) > 0 {
		if details, _ := utils.TryParseErrFromStreamResponse([]byte(lines[len(lines)-1])); details != nil {
			return details
		}
	}
	details, _ := utils.DetailsFromNonStreamResponse(statusCode, b.raw, isMessages)
	return details
}

// ParseAndRecordTokens extracts token usage and records the token metrics.
func (b *ExtProcBodyProcessor) ParseAndRecordTokens() *openai.Usage {
	if usage := b.stream.ParseAndRecordTokens(); usage != nil {
		return usage
	}
	usage, _ := extractNonStreamBody(b.raw)
	return usage
}

// ParseFinishReason extracts the finish reason for the request log
func (b *ExtProcBodyProcessor) ParseFinishReason() string {
	if reason := b.stream.ParseFinishReason(); reason != constant.UnKnownReason {
		return reason
	}
	_, reason := extractNonStreamBody(b.raw)
	return reason
}
