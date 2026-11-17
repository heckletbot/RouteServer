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
	"testing"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/structpb"

	"route-server/pkg/common/constant"
)

func testMetadata(t *testing.T, namespace string, fields map[string]interface{}) *corev3.Metadata {
	t.Helper()
	value, err := structpb.NewStruct(fields)
	require.NoError(t, err)
	return &corev3.Metadata{FilterMetadata: map[string]*structpb.Struct{namespace: value}}
}

func TestEndpointKey(t *testing.T) {
	assert.Equal(t, "10.0.1.15:8080", EndpointKey("10.0.1.15", 8080))
	assert.Equal(t, "[fd00::1]:8080", EndpointKey("fd00::1", 8080))
}

func TestEndpointFromURL(t *testing.T) {
	tests := []struct {
		name string
		url  string
		want string
	}{
		{name: "http", url: "http://10.0.1.15:8080", want: "10.0.1.15:8080"},
		{name: "https", url: "https://10.0.1.15:8080", want: "10.0.1.15:8080"},
		{name: "trailing slash", url: "http://10.0.1.15:8080/", want: "10.0.1.15:8080"},
		{name: "ipv6 keeps brackets", url: "http://[fd00::1]:8080", want: "[fd00::1]:8080"},
		// url.Parse treats "10.0.1.15:8080" as scheme "10.0.1.15" with an opaque
		// "8080" payload, so Host is empty; callers must pass a full URL.
		{name: "scheme-less yields empty", url: "10.0.1.15:8080", want: ""},
		{name: "empty", url: "", want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, EndpointFromURL(tt.url))
		})
	}
}

func TestParseEndpoints(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want []string
	}{
		{
			name: "single endpoint",
			raw:  "10.0.1.15:8080",
			want: []string{"10.0.1.15:8080"},
		},
		{
			name: "comma separated keeps order",
			raw:  "10.0.1.15:8080,10.0.1.16:8080",
			want: []string{"10.0.1.15:8080", "10.0.1.16:8080"},
		},
		{
			name: "scheme and trailing slash are stripped",
			raw:  "http://10.0.1.15:8080/, https://10.0.1.16:8080",
			want: []string{"10.0.1.15:8080", "10.0.1.16:8080"},
		},
		{
			name: "ipv6 endpoint keeps brackets",
			raw:  "[fd00::1]:8080",
			want: []string{"[fd00::1]:8080"},
		},
		{
			name: "duplicates collapse",
			raw:  "10.0.1.15:8080 10.0.1.15:8080",
			want: []string{"10.0.1.15:8080"},
		},
		{
			name: "malformed tokens are skipped",
			raw:  "10.0.1.15,garbage,:8080,10.0.1.16:0,10.0.1.17:99999,10.0.1.18:8080",
			want: []string{"10.0.1.18:8080"},
		},
		{
			name: "empty hint yields no endpoints",
			raw:  "",
			want: []string{},
		},
		{
			name: "only separators yield no endpoints",
			raw:  " , ; \t\n",
			want: []string{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, ParseEndpoints(tt.raw))
		})
	}
}

func TestSubsetEndpointsFromMetadata(t *testing.T) {
	namespace := constant.GieSubsetFilterNamespace
	key := constant.GieSubsetFilterKey

	t.Run("no metadata means no restriction", func(t *testing.T) {
		endpoints, present := SubsetEndpointsFromMetadata(nil)
		assert.False(t, present)
		assert.Empty(t, endpoints)
	})

	t.Run("unknown namespace is ignored", func(t *testing.T) {
		md := testMetadata(t, "some.other.namespace", map[string]interface{}{
			key: []interface{}{"10.0.1.15:8080"},
		})
		_, present := SubsetEndpointsFromMetadata(md)
		assert.False(t, present)
	})

	t.Run("list of ip:port is parsed", func(t *testing.T) {
		md := testMetadata(t, namespace, map[string]interface{}{
			key: []interface{}{"10.0.1.15:8080", "10.0.1.16:8080"},
		})
		endpoints, present := SubsetEndpointsFromMetadata(md)
		assert.True(t, present)
		assert.Equal(t, []string{"10.0.1.15:8080", "10.0.1.16:8080"}, endpoints)
	})

	t.Run("empty list is present but empty", func(t *testing.T) {
		md := testMetadata(t, namespace, map[string]interface{}{
			key: []interface{}{},
		})
		endpoints, present := SubsetEndpointsFromMetadata(md)
		assert.True(t, present)
		assert.Empty(t, endpoints)
	})

	t.Run("comma separated string is tolerated", func(t *testing.T) {
		md := testMetadata(t, namespace, map[string]interface{}{
			key: "10.0.1.15:8080,10.0.1.16:8080",
		})
		endpoints, present := SubsetEndpointsFromMetadata(md)
		assert.True(t, present)
		assert.Equal(t, []string{"10.0.1.15:8080", "10.0.1.16:8080"}, endpoints)
	})

	t.Run("scheme and duplicates are normalized", func(t *testing.T) {
		md := testMetadata(t, namespace, map[string]interface{}{
			key: []interface{}{"http://10.0.1.15:8080/", "10.0.1.15:8080"},
		})
		endpoints, _ := SubsetEndpointsFromMetadata(md)
		assert.Equal(t, []string{"10.0.1.15:8080"}, endpoints)
	})
}

func TestServedEndpointFromMetadata(t *testing.T) {
	key := constant.GieDestinationEndpointServedKey

	t.Run("missing metadata means no evidence", func(t *testing.T) {
		endpoint, ok := ServedEndpointFromMetadata(nil)
		assert.False(t, ok)
		assert.Empty(t, endpoint)
	})

	t.Run("unknown namespace is ignored", func(t *testing.T) {
		md := testMetadata(t, "some.other.namespace", map[string]interface{}{key: "10.0.1.15:8080"})
		_, ok := ServedEndpointFromMetadata(md)
		assert.False(t, ok)
	})

	t.Run("absent key means the request never reached an instance", func(t *testing.T) {
		md := testMetadata(t, constant.GieMetadataNamespace, map[string]interface{}{"other": "x"})
		_, ok := ServedEndpointFromMetadata(md)
		assert.False(t, ok)
	})

	t.Run("ip:port is returned", func(t *testing.T) {
		md := testMetadata(t, constant.GieMetadataNamespace, map[string]interface{}{key: "10.0.1.15:8080"})
		endpoint, ok := ServedEndpointFromMetadata(md)
		assert.True(t, ok)
		assert.Equal(t, "10.0.1.15:8080", endpoint)
	})

	t.Run("scheme and padding are normalized", func(t *testing.T) {
		md := testMetadata(t, constant.GieMetadataNamespace, map[string]interface{}{key: " http://10.0.1.15:8080/ "})
		endpoint, ok := ServedEndpointFromMetadata(md)
		assert.True(t, ok)
		assert.Equal(t, "10.0.1.15:8080", endpoint)
	})

	t.Run("blank value is not evidence", func(t *testing.T) {
		md := testMetadata(t, constant.GieMetadataNamespace, map[string]interface{}{key: "  "})
		_, ok := ServedEndpointFromMetadata(md)
		assert.False(t, ok)
	})
}
