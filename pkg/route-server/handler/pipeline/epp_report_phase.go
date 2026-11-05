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

	"route-server/pkg/common/constant"
	"route-server/pkg/common/errs"
	common_infer "route-server/pkg/common/infer"
	"route-server/pkg/common/logger"
	"route-server/pkg/common/utils"
	"route-server/pkg/route-server/handler"
)

// GIE ext-proc protocol header keys are defined in pkg/common/constant/gie.go.

// EPPReportPhaseName is the registered type name for the EPP write-back phase.
const EPPReportPhaseName = "EPPReport"

// Phase config keys for the EPPReport phase.
const (
	HeaderMappingsKey            = "header_mappings"
	HeaderMappingInstanceTypeKey = "instance_type"
	HeaderMappingHeaderKeyKey    = "header_key"
)

type HeaderMapping struct {
	InstanceType string
	HeaderKey    string
}

type EPPReportPhase struct {
	*BasePhase
	headerMappings []HeaderMapping
}

func NewEPPReportPhase() Phase {
	return &EPPReportPhase{
		BasePhase: NewBasePhase(EPPReportPhaseName, ""),
	}
}

func (p *EPPReportPhase) Init(phaseCfg *common_infer.PhaseConfig) error {
	if err := p.BasePhase.Init(phaseCfg); err != nil {
		return err
	}

	mappings, ok := phaseCfg.Config[HeaderMappingsKey]
	if !ok {
		p.headerMappings = defaultHeaderMappings()
		return nil
	}

	rawMappings, ok := mappings.([]interface{})
	if !ok {
		return fmt.Errorf("invalid header_mappings config, expect list, got %T", mappings)
	}

	for _, raw := range rawMappings {
		m, ok := raw.(map[string]interface{})
		if !ok {
			return fmt.Errorf("invalid header_mapping entry %v", raw)
		}
		instanceType, _ := m[HeaderMappingInstanceTypeKey].(string)
		headerKey, _ := m[HeaderMappingHeaderKeyKey].(string)
		if instanceType == "" || headerKey == "" {
			return fmt.Errorf("header_mapping requires both instance_type and header_key, got %v", m)
		}
		p.headerMappings = append(p.headerMappings, HeaderMapping{
			InstanceType: instanceType,
			HeaderKey:    headerKey,
		})
	}
	return nil
}

func (p *EPPReportPhase) ExecutePhase(ctx *PipelineContext) *errs.RSError {
	inferMsg := ctx.RequestContext.InferMsg
	if inferMsg == nil {
		return errs.NewRSMaError(errs.InternalErr.BuildArgs(
			fmt.Sprintf("epp_report phase [%s] requires InferMsg, got nil", p.PhaseName())), p.StageName())
	}

	headers := make(map[string]string)
	metadata := make(map[string]string)

	for _, m := range p.headerMappings {
		instanceId := inferMsg.GetInstance(m.InstanceType)
		if instanceId == "" {
			logger.Log().Debugf("no scheduled instance for role [%s], skip header [%s]",
				m.InstanceType, m.HeaderKey)
			continue
		}

		instanceClient, err := ctx.InferManager.InstanceMgr.GetInstanceClient(instanceId)
		if err != nil {
			logger.Log().Warnf("failed to get instance client for [%s] (%s): %v",
				m.InstanceType, instanceId, err)
			continue
		}

		// The protocol mandates "<ip:port>", the client exposes an "http://ip:port" URL.
		endpoint := utils.EndpointFromURL(instanceClient.GetEndpoint())
		headers[m.HeaderKey] = endpoint
		metadata[m.HeaderKey] = endpoint
		logger.Log().Debugf("EPP write_back: %s -> %s (%s)", m.HeaderKey, endpoint, m.InstanceType)
	}

	if stream := ctx.GrpcStream(); stream != nil {
		// HeadersResponse with scheduling result (answers deferred RequestHeaders)
		headerResp := handler.BuildScheduleResponse(headers, metadata, 0, "")
		if sendErr := stream.Send(headerResp); sendErr != nil {
			logger.Log().Errorf("epp_report [%s]: failed to send schedule response for request [%s]: %v",
				p.PhaseName(), ctx.RequestId(), sendErr)
			return nil
		}
		logger.Log().Debugf("epp_report [%s]: sent schedule response (headers=%d) for request [%s]",
			p.PhaseName(), len(headers), ctx.RequestId())

		// BodyResponse ack — only if the request had a body
		hasBody := false
		if grpcSrc, ok := ctx.ReqSource.(*GrpcRequestSource); ok {
			hasBody = grpcSrc.HasBody
		}
		if hasBody {
			if sendErr := stream.Send(handler.AckBody()); sendErr != nil {
				logger.Log().Errorf("epp_report [%s]: failed to ack body for request [%s]: %v",
					p.PhaseName(), ctx.RequestId(), sendErr)
			}
		}
	}

	return nil
}

func (p *EPPReportPhase) RelateInstanceType() string {
	return ""
}

func defaultHeaderMappings() []HeaderMapping {
	return []HeaderMapping{
		{InstanceType: constant.Decode, HeaderKey: constant.GieDestinationEndpointKey},
		{InstanceType: constant.Prefill, HeaderKey: constant.GiePrefillerHostPortKey},
	}
}
