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
	"fmt"
	"net/http"

	configPb "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extProcPb "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	typePb "github.com/envoyproxy/go-control-plane/envoy/type/v3"
	"google.golang.org/protobuf/types/known/structpb"

	"route-server/pkg/common/constant"
	"route-server/pkg/common/errs"
	"route-server/pkg/common/logger"
	"route-server/pkg/common/trace"
	"route-server/pkg/route-server/metrics"
)

func ProcessGrpcRequestError(stream extProcPb.ExternalProcessor_ProcessServer, rsErr *errs.RSError, tracer trace.RequestTracer, finishReason string) (retCode int) {
	metrics.RecordFailedRequest()
	if rsErr == nil {
		return 0
	}

	if rsErr.EngineErr != nil {
		retCode = rsErr.EngineErr.EngineStatus
		tracer.ErrorSpan(trace.RequestSpanE2E, fmt.Errorf("%s, finish_reason = %s, err_stage = %s, failure_type = %s",
			string(rsErr.EngineErr.EngineErrBody), finishReason, rsErr.ErrorStage, rsErr.FailureType), trace.GtLogPermission)
	} else if rsErr.EngineStreamErr != nil {
		retCode = rsErr.EngineStreamErr.EngineStatus
		tracer.ErrorSpan(trace.RequestSpanE2E, fmt.Errorf("error during streaming writing from decode [%s], "+
			"status_code in body is [%v], err = %s, finish_reason = %s, err_stage = %s, failure_type = %s",
			rsErr.EngineStreamErr.InstanceID, retCode, rsErr.EngineStreamErr.EngineErrBody, rsErr.FailureType,
			finishReason, rsErr.ErrorStage), trace.GtLogPermission)
	} else if rsErr.MaErr != nil {
		retCode = rsErr.MaErr.Status
		tracer.ErrorSpan(trace.RequestSpanE2E, fmt.Errorf("%s, finish_reason = %s, err_stage = %s, failure_type = %s",
			rsErr.MaErr.Error(), finishReason, rsErr.ErrorStage, rsErr.FailureType), trace.GtLogPermission)
	} else {
		retCode = http.StatusInternalServerError
	}

	resp := BuildScheduleResponse(nil, nil, retCode, rsErr.Error())
	if sendErr := stream.Send(resp); sendErr != nil {
		logger.Log().Errorf("failed to send immediate error response: %v", sendErr)
	}
	return
}

func BuildScheduleResponse(headers, metadata map[string]string, statusCode int, errorBody string) *extProcPb.ProcessingResponse {
	// Scheduling error → ImmediateResponse
	if statusCode > 0 {
		return &extProcPb.ProcessingResponse{
			Response: &extProcPb.ProcessingResponse_ImmediateResponse{
				ImmediateResponse: &extProcPb.ImmediateResponse{
					Status: &typePb.HttpStatus{
						Code: HTTPStatusToEnvoy(statusCode),
					},
					Body: []byte(errorBody),
				},
			},
		}
	}

	// Success → write headers + dynamic metadata
	resp := &extProcPb.ProcessingResponse{
		Response: &extProcPb.ProcessingResponse_RequestHeaders{
			RequestHeaders: &extProcPb.HeadersResponse{
				Response: &extProcPb.CommonResponse{
					ClearRouteCache: true,
				},
			},
		},
	}

	if len(headers) > 0 {
		setHeaders := make([]*configPb.HeaderValueOption, 0, len(headers))
		for key, val := range headers {
			setHeaders = append(setHeaders, &configPb.HeaderValueOption{
				Header: &configPb.HeaderValue{
					Key:      key,
					RawValue: []byte(val),
				},
			})
		}
		resp.GetRequestHeaders().Response.HeaderMutation = &extProcPb.HeaderMutation{
			SetHeaders: setHeaders,
		}

		// Also write dynamic metadata (envoy.lb namespace, required by GIE)
		if len(metadata) > 0 {
			fields := make(map[string]*structpb.Value, len(metadata))
			for k, v := range metadata {
				fields[k] = structpb.NewStringValue(v)
			}
			resp.DynamicMetadata = &structpb.Struct{
				Fields: map[string]*structpb.Value{
					constant.GieMetadataNamespace: structpb.NewStructValue(&structpb.Struct{Fields: fields}),
				},
			}
		}
	}

	return resp
}

func AckBody() *extProcPb.ProcessingResponse {
	return &extProcPb.ProcessingResponse{
		Response: &extProcPb.ProcessingResponse_RequestBody{
			RequestBody: &extProcPb.BodyResponse{
				Response: &extProcPb.CommonResponse{},
			},
		},
	}
}

func AckResponseHeaders() *extProcPb.ProcessingResponse {
	return &extProcPb.ProcessingResponse{
		Response: &extProcPb.ProcessingResponse_ResponseHeaders{
			ResponseHeaders: &extProcPb.HeadersResponse{
				Response: &extProcPb.CommonResponse{},
			},
		},
	}
}

func AckResponseBody() *extProcPb.ProcessingResponse {
	return &extProcPb.ProcessingResponse{
		Response: &extProcPb.ProcessingResponse_ResponseBody{
			ResponseBody: &extProcPb.BodyResponse{
				Response: &extProcPb.CommonResponse{},
			},
		},
	}
}

// AckRequestHeaders acknowledges a request-header event without mutation.
func AckRequestHeaders() *extProcPb.ProcessingResponse {
	return &extProcPb.ProcessingResponse{
		Response: &extProcPb.ProcessingResponse_RequestHeaders{
			RequestHeaders: &extProcPb.HeadersResponse{Response: &extProcPb.CommonResponse{}},
		},
	}
}

// AckRequestTrailers acknowledges a request-trailer event without mutation.
func AckRequestTrailers() *extProcPb.ProcessingResponse {
	return &extProcPb.ProcessingResponse{
		Response: &extProcPb.ProcessingResponse_RequestTrailers{
			RequestTrailers: &extProcPb.TrailersResponse{},
		},
	}
}

// AckResponseTrailers acknowledges a response-trailer event without mutation.
func AckResponseTrailers() *extProcPb.ProcessingResponse {
	return &extProcPb.ProcessingResponse{
		Response: &extProcPb.ProcessingResponse_ResponseTrailers{
			ResponseTrailers: &extProcPb.TrailersResponse{},
		},
	}
}

func ExtractHeaders(hm *configPb.HeaderMap) http.Header {
	h := http.Header{}
	if hm == nil {
		return h
	}
	for _, hv := range hm.Headers {
		h.Add(hv.Key, string(hv.RawValue))
	}
	return h
}

func ExtractPath(h http.Header) string {
	if h == nil {
		return ""
	}
	if p := h.Get(":path"); p != "" {
		return p
	}
	if p := h.Get("x-forwarded-path"); p != "" {
		return p
	}
	return "/v1/chat/completions" // default
}

func HTTPStatusToEnvoy(code int) typePb.StatusCode {
	switch code {
	case 200:
		return typePb.StatusCode_OK
	case 400:
		return typePb.StatusCode_BadRequest
	case 429:
		return typePb.StatusCode_TooManyRequests
	case 500:
		return typePb.StatusCode_InternalServerError
	case 503:
		return typePb.StatusCode_ServiceUnavailable
	default:
		return typePb.StatusCode_InternalServerError
	}
}
