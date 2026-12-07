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
	"net/netip"
	"strings"

	"route-server/pkg/common/constant"
	"route-server/pkg/common/errs"
)

type sidecarRoutingPhase struct {
	*BasePhase
}

func newSidecarRoutingPhase() Phase {
	return &sidecarRoutingPhase{BasePhase: NewBasePhase("SidecarRouting", constant.StagePrepare)}
}

func (p *sidecarRoutingPhase) ExecutePhase(ctx *PipelineContext) *errs.RSError {
	msg := ctx.RequestContext.InferMsg
	// Recovery probes are pinned to an instance and exercise only that engine.
	if msg.IsTesting {
		if msg.GetInstance(constant.Prefill) == "" {
			msg.SkipInferRole(constant.StagePrefill, "testing decode")
		}
		if msg.GetInstance(constant.Decode) == "" {
			msg.SkipInferRole(constant.StageDecode, "testing prefill")
		}
		return nil
	}

	cfg := ctx.ServerCfg.Sidecar
	headers := ctx.GetParsedRequest().GetHeader()
	values := headers.Values(cfg.PrefillHeader)
	if len(values) != 1 {
		return errs.NewRSMaError(errs.BadReqErr.BuildArgs("expected exactly one "+cfg.PrefillHeader+" header"), p.StageName())
	}
	prefill, err := netip.ParseAddrPort(strings.TrimSpace(values[0]))
	if err != nil || prefill.Port() == 0 {
		return errs.NewRSMaError(errs.BadReqErr.BuildArgs("invalid "+cfg.PrefillHeader+" endpoint"), p.StageName())
	}

	manager := ctx.InferManager.InstanceMgr
	prefillIDs := manager.GetInstanceIDsByEndpoints(constant.Prefill, []string{prefill.String()})
	if len(prefillIDs) != 1 {
		return errs.NewRSMaError(errs.ServiceUnavailableErr.BuildArgs(constant.Prefill, "selected endpoint is unavailable or ambiguous"), p.StageName())
	}
	decodeIDs := manager.GetInstanceIDsByEndpoints(constant.Decode, []string{cfg.DecodeEndpoint})
	if len(decodeIDs) != 1 {
		return errs.NewRSMaError(errs.ServiceUnavailableErr.BuildArgs(constant.Decode, "local endpoint is unavailable or ambiguous"), p.StageName())
	}
	msg.SetInstance(constant.Prefill, prefillIDs[0])
	msg.SetInstance(constant.Decode, decodeIDs[0])
	headers.Del(cfg.PrefillHeader)
	headers.Del(cfg.DecodeHeader)
	return nil
}
