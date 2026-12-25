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

package constant

// GIE (Gateway API Inference Extension) ext-proc protocol constants

const (
	// GieDestinationEndpointKey is the header key used by Envoy to route the
	// request to the selected endpoint (e.g. "10.0.1.15:8080"). RS writes it in
	// the ext-proc response HeaderMutation; the data plane reads it for routing.
	GieDestinationEndpointKey = "x-gateway-destination-endpoint"

	// GiePrefillerHostPortKey is the header key carrying the prefill instance
	// endpoint in PD-disaggregated deployments.
	GiePrefillerHostPortKey = "x-prefiller-host-port"

	// SidecarFailureStageHeader identifies failures before the response starts.
	SidecarFailureStageHeader = "x-rs-failed-stage"

	// GieMetadataNamespace is the dynamic-metadata namespace Envoy reads the
	// destination endpoint from. Header and metadata values must be identical
	// (GIE protocol requirement).
	GieMetadataNamespace = "envoy.lb"

	// GieDestinationEndpointServedKey is the metadata key Envoy sets to the
	// endpoint that actually served the request (used for observability and
	// health-check attribution).
	GieDestinationEndpointServedKey = "x-gateway-destination-endpoint-served"

	// GieSubsetFilterNamespace is the metadata namespace wrapping the subset
	// filter hint sent by the data plane to constrain candidate endpoints.
	GieSubsetFilterNamespace = "envoy.lb.subset_hint"

	// GieSubsetFilterKey is the metadata key through which the data plane passes
	// candidate endpoints; when set, the EPP may only pick among them. It is a
	// filter-metadata key only — the protocol defines no HTTP-header form for it.
	GieSubsetFilterKey = "x-gateway-destination-endpoint-subset"

	// GieFlowFairnessIDKey is the header key for the flow-control fairness ID.
	GieFlowFairnessIDKey = "x-gateway-inference-fairness-id"

	// GieObjectiveKey is the header key for the inference objective of a request.
	GieObjectiveKey = "x-gateway-inference-objective"

	// GieModelNameRewriteKey is the header key for rewriting the model name
	// before forwarding to the model server.
	GieModelNameRewriteKey = "x-gateway-model-name-rewrite"

	// HTTP2StatusPseudoHeader is the HTTP/2 pseudo-header carrying the response
	// status code in an ext-proc response-headers event.
	HTTP2StatusPseudoHeader = ":status"

	// GrpcLivenessServiceName is the gRPC health service name the gateway probes
	// to tell whether the EPP process is alive.
	GrpcLivenessServiceName = "liveness"

	// GrpcReadinessServiceName is the gRPC health service name the gateway probes
	// to tell whether the EPP may receive inference requests.
	GrpcReadinessServiceName = "readiness"
)
