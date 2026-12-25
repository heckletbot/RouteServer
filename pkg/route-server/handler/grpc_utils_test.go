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
	"testing"

	extProcPb "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// bodyOf returns the streamed payload and eos flag of a request-body response.
func bodyOf(t *testing.T, resp *extProcPb.ProcessingResponse) ([]byte, bool) {
	t.Helper()
	streamed := resp.GetRequestBody().GetResponse().GetBodyMutation().GetStreamedResponse()
	require.NotNil(t, streamed, "body response must use the streamed shape")
	return streamed.GetBody(), streamed.GetEndOfStream()
}

// TestBuildRequestBodyResponses pins the shape FULL_DUPLEX_STREAMED requires: the
// body is echoed back (the data plane injects what we send), the response is always
// the streamed variant, and end_of_stream is set on the last one only.
func TestBuildRequestBodyResponses(t *testing.T) {
	t.Run("unlimited sends the whole body once", func(t *testing.T) {
		body := []byte("hello world")
		responses := BuildRequestBodyResponses(body, 0)

		require.Len(t, responses, 1)
		chunk, eos := bodyOf(t, responses[0])
		assert.Equal(t, body, chunk)
		assert.True(t, eos, "a single response must close the direction")
	})

	t.Run("negative limit is treated as unlimited", func(t *testing.T) {
		responses := BuildRequestBodyResponses([]byte("abc"), -1)
		require.Len(t, responses, 1)
	})

	t.Run("empty body still yields one response", func(t *testing.T) {
		responses := BuildRequestBodyResponses(nil, 0)

		require.Len(t, responses, 1, "the last response of a direction must exist to carry eos")
		chunk, eos := bodyOf(t, responses[0])
		assert.Empty(t, chunk)
		assert.True(t, eos)
	})

	t.Run("splits when the body exceeds the limit", func(t *testing.T) {
		body := []byte("0123456789")
		responses := BuildRequestBodyResponses(body, 4)

		require.Len(t, responses, 3)
		var joined []byte
		for i, resp := range responses {
			chunk, eos := bodyOf(t, resp)
			joined = append(joined, chunk...)
			if i == len(responses)-1 {
				assert.True(t, eos, "last chunk closes the direction")
			} else {
				assert.False(t, eos, "eos must only appear on the last chunk")
			}
		}
		assert.Equal(t, body, joined, "concatenated chunks must reproduce the body")
	})

	t.Run("exact multiple of the limit does not add an empty tail", func(t *testing.T) {
		responses := BuildRequestBodyResponses([]byte("01234567"), 4)
		require.Len(t, responses, 2)

		chunk, eos := bodyOf(t, responses[1])
		assert.Equal(t, []byte("4567"), chunk)
		assert.True(t, eos)
	})
}

// TestAckResponseBodyUsesStreamedShape guards the response side, which runs under
// response_body_mode: FULL_DUPLEX_STREAMED and is rejected the same way.
func TestAckResponseBodyUsesStreamedShape(t *testing.T) {
	resp := AckResponseBody([]byte("chunk"), true)

	streamed := resp.GetResponseBody().GetResponse().GetBodyMutation().GetStreamedResponse()
	require.NotNil(t, streamed)
	assert.Equal(t, []byte("chunk"), streamed.GetBody())
	assert.True(t, streamed.GetEndOfStream())
}
