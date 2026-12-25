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
	"net/url"

	"route-server/pkg/common/constant"
	"route-server/pkg/common/logger"
	"route-server/pkg/common/openai"
	"route-server/pkg/common/utils"
	"route-server/pkg/route-server/handler/request"
)

// Upstream vLLM's MooncakeConnector (the non-Ascend connector) requires the
// router to hand it the full KV-transfer contract:
//
//	prefill: do_remote_decode=true + transfer_id
//	decode:  do_remote_prefill=true + transfer_id + remote_engine_id +
//	         remote_bootstrap_addr
//
// The Ascend connector generates the decode-side fields itself from the
// prefill response, so the existing vllm_ascend_prepare_request path does not
// fit here. These hooks keep the H20/vLLM path identical to the reference
// mooncake_connector_proxy.
const (
	TransferIdKey          = "transfer_id"
	RemoteBootstrapAddrKey = "remote_bootstrap_addr"
	EngineIdStaticKey      = "engine_id"
	BootstrapPortStaticKey = "bootstrap_port"
)

func transferIdForRequest(ctx *PipelineContext) string {
	return "xfer-" + ctx.RequestId()
}

// PrepareVllmMooncakePrefillRequestBody prepares the prefill request and tells
// the upstream connector to export its KV cache. It mirrors
// PreparePrefillStreamRequestBody, then attaches the transfer id.
func PrepareVllmMooncakePrefillRequestBody(ctx *PipelineContext, copiedBody *utils.JSONModifier) *utils.JSONModifier {
	copiedBody.Set(openai.MaxTokenKey, 1)
	if copiedBody.Exists(openai.MaxCompletionTokenKey) {
		copiedBody.Set(openai.MaxCompletionTokenKey, 1)
	}
	copiedBody.Remove(openai.MinTokensKey)
	// The prefill request generates exactly one dummy token.  If that token is
	// EOS (or a client stop string matches it), vLLM finishes the request with
	// FINISHED_STOPPED and MooncakeConnector.request_finished returns no
	// kv_transfer_params; the router then cannot build the decode request.
	// Force a length-capped finish so the connector always exports the
	// transfer metadata for the decoder.
	copiedBody.Set("ignore_eos", true)
	copiedBody.Remove("stop")
	copiedBody.Remove("stop_token_ids")

	if ctx.RequestContext.ParsedRequest.IsStream() && ctx.IsChat() {
		request.PrepareStreamOptions(copiedBody)
	} else {
		copiedBody.Set(openai.StreamKey, false)
		copiedBody.Remove(openai.StreamOptionsKey)
	}

	if ecParams := ctx.RequestContext.ParsedRequest.EcTransferParams; ecParams != nil {
		copiedBody.Set(openai.EcTransferParamsKey, ecParams)
	}
	attachPrefillPromptIDs(ctx, copiedBody)

	params := map[string]interface{}{
		DoRemoteDecodeKey:  true,
		DoRemotePrefillKey: false,
		TransferIdKey:      transferIdForRequest(ctx),
	}
	copiedBody.Set(openai.KvTransferParamsKey, params)
	ctx.RequestContext.ParsedRequest.KvTransferParams = params
	return copiedBody
}

// PrepareVllmMooncakeDecodeRequestBody prepares the decode request and gives
// the decoder the prefill worker's bootstrap address, engine id and the same
// transfer id used by the prefill request.
func PrepareVllmMooncakeDecodeRequestBody(ctx *PipelineContext, copiedBody *utils.JSONModifier) *utils.JSONModifier {
	copiedBody = PrepareDecodeRequestBody(ctx, copiedBody)

	params, err := vllmMooncakeDecodeParams(ctx)
	if err != nil {
		// Do not fail the request here: the decode engine will report the
		// missing KV transfer in its own response. The warning is enough to
		// catch a misconfigured route table.
		logger.Log().Warnf("request [%s] vllm mooncake decode params unavailable: %v",
			ctx.RequestId(), err)
		return copiedBody
	}
	copiedBody.Set(openai.KvTransferParamsKey, params)
	ctx.RequestContext.ParsedRequest.KvTransferParams = params
	return copiedBody
}

func vllmMooncakeDecodeParams(ctx *PipelineContext) (map[string]interface{}, error) {
	prefillerId := ctx.RequestContext.InferMsg.GetInstance(constant.Prefill)
	if prefillerId == "" {
		return nil, fmt.Errorf("no prefill instance selected")
	}

	prefillClient, err := ctx.InferManager.InstanceMgr.GetInstanceClient(prefillerId)
	if err != nil {
		return nil, fmt.Errorf("lookup prefill instance %s: %w", prefillerId, err)
	}
	endpoint := prefillClient.GetEndpoint()
	parsedEndpoint, err := url.Parse(endpoint)
	if err != nil {
		return nil, fmt.Errorf("parse prefill endpoint %s: %w", endpoint, err)
	}

	var prefillRoute = -1
	routes := ctx.InferManager.InstanceMgr.GetAllInstance()
	for i, route := range routes {
		if parsedEndpoint.Host == fmt.Sprintf("%s:%d", route.Ip, route.Port) {
			prefillRoute = i
			break
		}
	}
	if prefillRoute < 0 {
		return nil, fmt.Errorf("prefill endpoint %s not found in route table", endpoint)
	}

	route := routes[prefillRoute]
	bootstrapPort := route.StaticInfos[BootstrapPortStaticKey]
	if bootstrapPort == "" {
		return nil, fmt.Errorf("prefill instance %s has no static %s", prefillerId, BootstrapPortStaticKey)
	}
	engineId := route.StaticInfos[EngineIdStaticKey]
	if engineId == "" {
		return nil, fmt.Errorf("prefill instance %s has no static %s", prefillerId, EngineIdStaticKey)
	}

	return map[string]interface{}{
		DoRemoteDecodeKey:      false,
		DoRemotePrefillKey:     true,
		RemoteEngineIdKey:      engineId,
		RemoteBootstrapAddrKey: fmt.Sprintf("http://%s:%s", route.Ip, bootstrapPort),
		TransferIdKey:          transferIdForRequest(ctx),
	}, nil
}
