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

package config

import (
	"fmt"
	"net/netip"
	"strings"

	"golang.org/x/net/http/httpguts"

	"route-server/pkg/common/constant"
)

type SidecarConfig struct {
	DecodeEndpoint     string `yaml:"decode-endpoint,omitempty"`
	PrefillHeader      string `yaml:"prefill-header,omitempty"`
	DecodeHeader       string `yaml:"decode-header,omitempty"`
	FailureStageHeader string `yaml:"failure-stage-header,omitempty"`
}

func (s *SidecarConfig) ApplyDefaultsAndValidate() error {
	if s.DecodeEndpoint == "" {
		s.DecodeEndpoint = "127.0.0.1:8000"
	}
	address, err := netip.ParseAddrPort(s.DecodeEndpoint)
	if err != nil || !address.Addr().Is4() || !address.Addr().IsLoopback() || address.Port() == 0 {
		return fmt.Errorf("server.sidecar.decode-endpoint must be an IPv4 loopback address with a nonzero port")
	}
	s.DecodeEndpoint = address.String()

	for _, header := range []struct {
		key         string
		value       *string
		defaultName string
	}{
		{"prefill-header", &s.PrefillHeader, constant.GiePrefillerHostPortKey},
		{"decode-header", &s.DecodeHeader, constant.GieDestinationEndpointKey},
		{"failure-stage-header", &s.FailureStageHeader, constant.SidecarFailureStageHeader},
	} {
		if *header.value == "" {
			*header.value = header.defaultName
		}
		if !httpguts.ValidHeaderFieldName(*header.value) {
			return fmt.Errorf("server.sidecar.%s must be an HTTP header name", header.key)
		}
	}
	if strings.EqualFold(s.PrefillHeader, s.DecodeHeader) {
		return fmt.Errorf("server.sidecar.prefill-header and decode-header must differ")
	}
	return nil
}
