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

package discovery

import (
	"fmt"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"route-server/pkg/common/config"
	"route-server/pkg/common/constant"
)

const (
	// defaultRoleLabelKey carries the RS role of a Pod. This is an RS
	// convention: the GIE InferencePool spec has no role concept, RS needs it
	// to build role-scoped schedulers. Deployments using another key must set
	// k8s-source.role-label-key (e.g. to adopt the llm-d.ai/role convention).
	defaultRoleLabelKey = "routeserver.io/role"

	// roleDefaultDisabled is the role-default sentinel that skips Pods without
	// the role label (fail closed) instead of assigning the fallback role.
	roleDefaultDisabled = "-"

	// active-ports annotations list the ports a Pod actually serves. The first
	// key is the RS/llm-d convention, the second is the GIE key.
	annotationLLMDActivePorts = "llm-d.ai/active-ports"
	annotationGIEActivePorts  = "inference.networking.x-k8s.io/active-ports"

	protocolHTTP = "http"
	protocolH2C  = "h2c"
)

// instanceOptions are the tunables that map K8s objects onto RS instances.
// They are resolved once from k8s-source config so conversion stays pure.
type instanceOptions struct {
	roleLabelKey string
	roleDefault  string
	roleMap      map[string]string
}

// newInstanceOptions applies defaults and validates the role-related config.
func newInstanceOptions(cfg *config.K8sSourceConfig) (instanceOptions, error) {
	opts := instanceOptions{
		roleLabelKey: defaultRoleLabelKey,
		roleDefault:  constant.Decode,
	}
	if cfg.RoleLabelKey != "" {
		opts.roleLabelKey = cfg.RoleLabelKey
	}
	if cfg.RoleDefault == roleDefaultDisabled {
		opts.roleDefault = ""
	} else if cfg.RoleDefault != "" {
		opts.roleDefault = strings.ToLower(strings.TrimSpace(cfg.RoleDefault))
		if !isValidRole(opts.roleDefault) {
			return opts, fmt.Errorf("k8s-source.role-default %q is not one of decode/prefill/encode (or %q to skip unlabeled pods)",
				cfg.RoleDefault, roleDefaultDisabled)
		}
	}
	if len(cfg.RoleMap) > 0 {
		opts.roleMap = make(map[string]string, len(cfg.RoleMap))
		for value, role := range cfg.RoleMap {
			normalized := strings.ToLower(strings.TrimSpace(role))
			if !isValidRole(normalized) {
				return opts, fmt.Errorf("k8s-source.role-map[%q] = %q is not one of decode/prefill/encode", value, role)
			}
			opts.roleMap[strings.ToLower(strings.TrimSpace(value))] = normalized
		}
	}
	return opts, nil
}

func isValidRole(role string) bool {
	return role == constant.Decode || role == constant.Prefill || role == constant.Encode
}

// poolPort is one port exposed by an InferencePool.
type poolPort struct {
	number   int32
	protocol string
}

// poolSpec is the subset of the InferencePool CRD the discovery needs.
type poolSpec struct {
	selector map[string]string
	ports    []poolPort
}

// toPoolSpec extracts selector + target ports from an InferencePool object.
// It fails closed: a pool without selector or without usable ports yields an
// error and therefore no endpoints.
func toPoolSpec(obj *unstructured.Unstructured) (*poolSpec, error) {
	selector, found, err := unstructured.NestedStringMap(obj.Object, "spec", "selector", "matchLabels")
	if err != nil {
		return nil, fmt.Errorf("parse pool selector: %w", err)
	}
	if !found || len(selector) == 0 {
		return nil, fmt.Errorf("pool %s/%s has no spec.selector.matchLabels", obj.GetNamespace(), obj.GetName())
	}

	rawPorts, found, err := unstructured.NestedSlice(obj.Object, "spec", "targetPorts")
	if err != nil {
		return nil, fmt.Errorf("parse pool targetPorts: %w", err)
	}
	if !found || len(rawPorts) == 0 {
		return nil, fmt.Errorf("pool %s/%s has no spec.targetPorts", obj.GetNamespace(), obj.GetName())
	}

	spec := &poolSpec{selector: selector, ports: make([]poolPort, 0, len(rawPorts))}
	for _, raw := range rawPorts {
		entry, ok := raw.(map[string]interface{})
		if !ok {
			continue
		}
		number, found, err := unstructured.NestedInt64(entry, "number")
		if err != nil || !found {
			continue
		}
		protocol, _, _ := unstructured.NestedString(entry, "appProtocol")
		if protocol == "" {
			protocol = protocolHTTP
		}
		spec.ports = append(spec.ports, poolPort{number: int32(number), protocol: protocol})
	}
	if len(spec.ports) == 0 {
		return nil, fmt.Errorf("pool %s/%s has no usable target ports", obj.GetNamespace(), obj.GetName())
	}
	return spec, nil
}

// resolveRole maps the role label to an RS role. When role-map is configured it
// is an exact match on the raw label value; otherwise multi-role labels are
// projected onto a single role, preferring decode over prefill over encode.
// An absent or unknown value falls back to roleDefault ("" = skip the Pod).
func resolveRole(labels map[string]string, opts instanceOptions) string {
	raw := strings.ToLower(strings.TrimSpace(labels[opts.roleLabelKey]))
	if raw == "" {
		return opts.roleDefault
	}
	if opts.roleMap != nil {
		if role, ok := opts.roleMap[raw]; ok {
			return role
		}
		return opts.roleDefault
	}
	switch {
	case strings.Contains(raw, constant.Decode):
		return constant.Decode
	case strings.Contains(raw, constant.Prefill):
		return constant.Prefill
	case strings.Contains(raw, constant.Encode):
		return constant.Encode
	}
	return opts.roleDefault
}

// isPodReady reports whether the Pod is Ready and not terminating. llm-d/GIE
// only publish endpoints for ready pods; registering the same set keeps RS's
// per-role readiness counters from being diluted by pods that cannot serve yet.
func isPodReady(pod *corev1.Pod) bool {
	if pod == nil || pod.DeletionTimestamp != nil {
		return false
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

// activePorts returns the ports a Pod advertises through its annotations.
func activePorts(pod *corev1.Pod) []int32 {
	raw := pod.Annotations[annotationLLMDActivePorts]
	if raw == "" {
		raw = pod.Annotations[annotationGIEActivePorts]
	}
	if raw == "" {
		return nil
	}
	ports := make([]int32, 0, 2)
	for _, part := range strings.Split(raw, ",") {
		value, err := strconv.ParseInt(strings.TrimSpace(part), 10, 32)
		if err != nil {
			continue
		}
		ports = append(ports, int32(value))
	}
	return ports
}

// selectorMatches reports whether labels satisfy the pool selector.
func selectorMatches(selector, labels map[string]string) bool {
	for key, want := range selector {
		if labels[key] != want {
			return false
		}
	}
	return true
}

// endpointID builds the instance key. Identity is role+IP+port so a Pod that
// changes role or IP is removed and re-added instead of silently mutated.
func endpointID(role, ip string, port int32) string {
	return fmt.Sprintf("%s_%s_%d", role, ip, port)
}

// buildRoutes converts one Pod into instances of the given pool. Pods without
// an IP, not Running, terminating, not Ready, without a known role, or only
// exposing non-http ports produce no instances (fail closed).
func buildRoutes(pod *corev1.Pod, spec *poolSpec, opts instanceOptions) map[string]*config.Route {
	routes := make(map[string]*config.Route)
	if pod == nil || spec == nil {
		return routes
	}
	if pod.Status.Phase != corev1.PodRunning {
		return routes
	}
	if pod.DeletionTimestamp != nil {
		return routes
	}
	if !isPodReady(pod) {
		return routes
	}
	ip := strings.TrimSpace(pod.Status.PodIP)
	if ip == "" || strings.Contains(ip, ":") { // skip IPv6 for now
		return routes
	}
	if !selectorMatches(spec.selector, pod.Labels) {
		return routes
	}
	role := resolveRole(pod.Labels, opts)
	if role == "" {
		return routes
	}

	advertised := activePorts(pod)
	for _, port := range spec.ports {
		if port.protocol != protocolHTTP && port.protocol != protocolH2C {
			continue
		}
		if len(advertised) > 0 && !containsPort(advertised, port.number) {
			continue
		}
		id := endpointID(role, ip, port.number)
		routes[id] = &config.Route{
			Ip:   ip,
			Port: int(port.number),
			Role: role,
			Tag:  constant.SLOTagDefault,
		}
	}
	return routes
}

func containsPort(ports []int32, want int32) bool {
	for _, port := range ports {
		if port == want {
			return true
		}
	}
	return false
}

// routeEqual reports whether two routes are the same registration.
func routeEqual(left, right *config.Route) bool {
	if left == nil || right == nil {
		return left == right
	}
	return left.Ip == right.Ip && left.Port == right.Port && left.Role == right.Role && left.Tag == right.Tag
}
