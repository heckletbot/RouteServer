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

package utils

import (
	"net"
	"net/url"
	"strconv"
	"strings"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"

	"route-server/pkg/common/constant"
)

// EndpointKey renders the canonical "ip:port" key (IPv6 hosts bracketed) shared
// by the subset hint, discovery ids and instance lookups.
func EndpointKey(ip string, port int) string {
	return net.JoinHostPort(ip, strconv.Itoa(port))
}

// ParseEndpoints normalizes an endpoint list (comma/semicolon/space separated,
// scheme tolerated) into canonical "ip:port" keys, dropping bad tokens and dupes.
func ParseEndpoints(raw string) []string {
	endpoints := make([]string, 0, 4)
	seen := make(map[string]struct{})
	for _, token := range strings.FieldsFunc(raw, func(r rune) bool {
		switch r {
		case ',', ';', ' ', '\t', '\n', '\r':
			return true
		}
		return false
	}) {
		token = strings.TrimPrefix(strings.TrimPrefix(token, "http://"), "https://")
		token = strings.TrimSuffix(token, "/")
		if token == "" {
			continue
		}
		host, port, err := net.SplitHostPort(token)
		if err != nil || host == "" {
			continue
		}
		portNum, err := strconv.Atoi(port)
		if err != nil || portNum <= 0 || portNum > 65535 {
			continue
		}
		key := EndpointKey(host, portNum)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		endpoints = append(endpoints, key)
	}
	return endpoints
}

// EndpointFromURL converts an instance URL ("http://10.0.1.15:8080") to the
// "<ip:port>" form the protocol requires; "" when the URL has no host.
func EndpointFromURL(endpointURL string) string {
	parsed, err := url.Parse(endpointURL)
	if err != nil || parsed.Host == "" {
		return ""
	}
	return parsed.Host
}

// SubsetEndpointsFromMetadata extracts the endpoint subset hint from the ext-proc
// filter metadata: filterMetadata["envoy.lb.subset_hint"][<subset key>].
func SubsetEndpointsFromMetadata(metadata *corev3.Metadata) ([]string, bool) {
	if metadata == nil {
		return nil, false
	}

	namespace, ok := metadata.GetFilterMetadata()[constant.GieSubsetFilterNamespace]
	if !ok || namespace == nil {
		return nil, false
	}

	hint, ok := namespace.GetFields()[constant.GieSubsetFilterKey]
	if !ok || hint == nil {
		return nil, false
	}

	if list := hint.GetListValue(); list != nil {
		raw := make([]string, 0, len(list.GetValues()))
		for _, item := range list.GetValues() {
			raw = append(raw, item.GetStringValue())
		}
		return ParseEndpoints(strings.Join(raw, ",")), true
	}

	return ParseEndpoints(hint.GetStringValue()), true
}

// ServedEndpointFromMetadata returns the endpoint the data plane actually routed
// the request to: filterMetadata["envoy.lb"]["x-gateway-destination-endpoint-served"].
// ok is false when the data plane did not report one.
func ServedEndpointFromMetadata(metadata *corev3.Metadata) (string, bool) {
	if metadata == nil {
		return "", false
	}

	namespace, ok := metadata.GetFilterMetadata()[constant.GieMetadataNamespace]
	if !ok || namespace == nil {
		return "", false
	}

	value, ok := namespace.GetFields()[constant.GieDestinationEndpointServedKey]
	if !ok || value == nil {
		return "", false
	}

	endpoints := ParseEndpoints(value.GetStringValue())
	if len(endpoints) == 0 {
		return "", false
	}
	return endpoints[0], true
}
