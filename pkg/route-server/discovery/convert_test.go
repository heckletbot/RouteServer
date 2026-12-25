package discovery

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"route-server/pkg/common/config"
	"route-server/pkg/common/constant"
)

const (
	testNamespace = "ns1"
	testPoolName  = "pool-a"
	testPodIP     = "10.0.0.1"
)

func testPoolObject(selector map[string]interface{}, ports ...map[string]interface{}) *unstructured.Unstructured {
	spec := map[string]interface{}{}
	if selector != nil {
		spec["selector"] = map[string]interface{}{"matchLabels": selector}
	}
	if ports != nil {
		entries := make([]interface{}, 0, len(ports))
		for _, port := range ports {
			entries = append(entries, port)
		}
		spec["targetPorts"] = entries
	}
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "inference.networking.k8s.io/v1",
		"kind":       "InferencePool",
		"metadata": map[string]interface{}{
			"name":      testPoolName,
			"namespace": testNamespace,
		},
		"spec": spec,
	}}
}

func testPoolPort(number int64, protocol string) map[string]interface{} {
	port := map[string]interface{}{"number": number}
	if protocol != "" {
		port["appProtocol"] = protocol
	}
	return port
}

// testPod builds a Running Pod that is Ready unless ready=false.
func testPod(ip, role string, ready bool) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pod-1",
			Namespace: testNamespace,
			Labels:    map[string]string{"app": "vllm"},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: ip,
		},
	}
	if role != "" {
		pod.Labels[defaultRoleLabelKey] = role
	}
	if ready {
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	}
	return pod
}

func mustOptions(t *testing.T, cfg *config.K8sSourceConfig) instanceOptions {
	t.Helper()
	opts, err := newInstanceOptions(cfg)
	require.NoError(t, err)
	return opts
}

func defaultTestOptions(t *testing.T) instanceOptions {
	t.Helper()
	return mustOptions(t, &config.K8sSourceConfig{})
}

func testPoolSpec(t *testing.T, ports ...map[string]interface{}) *poolSpec {
	t.Helper()
	spec, err := toPoolSpec(testPoolObject(map[string]interface{}{"app": "vllm"}, ports...))
	require.NoError(t, err)
	return spec
}

func TestToPoolSpec(t *testing.T) {
	t.Run("valid pool", func(t *testing.T) {
		spec := testPoolSpec(t, testPoolPort(8000, "http"), testPoolPort(8001, "h2c"))
		assert.Equal(t, map[string]string{"app": "vllm"}, spec.selector)
		require.Len(t, spec.ports, 2)
		assert.Equal(t, poolPort{number: 8000, protocol: "http"}, spec.ports[0])
		assert.Equal(t, poolPort{number: 8001, protocol: "h2c"}, spec.ports[1])
	})

	t.Run("appProtocol defaults to http", func(t *testing.T) {
		spec := testPoolSpec(t, testPoolPort(8000, ""))
		require.Len(t, spec.ports, 1)
		assert.Equal(t, protocolHTTP, spec.ports[0].protocol)
	})

	t.Run("missing selector fails closed", func(t *testing.T) {
		_, err := toPoolSpec(testPoolObject(nil, testPoolPort(8000, "http")))
		assert.Error(t, err)
	})

	t.Run("empty matchLabels fails closed", func(t *testing.T) {
		_, err := toPoolSpec(testPoolObject(map[string]interface{}{}, testPoolPort(8000, "http")))
		assert.Error(t, err)
	})

	t.Run("missing targetPorts fails closed", func(t *testing.T) {
		_, err := toPoolSpec(testPoolObject(map[string]interface{}{"app": "vllm"}))
		assert.Error(t, err)
	})

	t.Run("ports without number are skipped", func(t *testing.T) {
		spec := testPoolSpec(t, map[string]interface{}{"appProtocol": "http"}, testPoolPort(8000, "http"))
		require.Len(t, spec.ports, 1)
		assert.Equal(t, int32(8000), spec.ports[0].number)
	})

	t.Run("no usable port fails closed", func(t *testing.T) {
		_, err := toPoolSpec(testPoolObject(map[string]interface{}{"app": "vllm"}, map[string]interface{}{"appProtocol": "http"}))
		assert.Error(t, err)
	})
}

func TestNewInstanceOptions(t *testing.T) {
	t.Run("defaults use the RS convention", func(t *testing.T) {
		opts := defaultTestOptions(t)
		assert.Equal(t, "routeserver.io/role", opts.roleLabelKey)
		assert.Equal(t, constant.Decode, opts.roleDefault)
		assert.Nil(t, opts.roleMap)
	})

	t.Run("custom label key", func(t *testing.T) {
		opts := mustOptions(t, &config.K8sSourceConfig{RoleLabelKey: "llm-d.ai/role"})
		assert.Equal(t, "llm-d.ai/role", opts.roleLabelKey)
	})

	t.Run("sentinel disables the fallback role", func(t *testing.T) {
		opts := mustOptions(t, &config.K8sSourceConfig{RoleDefault: roleDefaultDisabled})
		assert.Equal(t, "", opts.roleDefault)
	})

	t.Run("role default is normalized", func(t *testing.T) {
		opts := mustOptions(t, &config.K8sSourceConfig{RoleDefault: " PREfill "})
		assert.Equal(t, constant.Prefill, opts.roleDefault)
	})

	t.Run("invalid role default is rejected", func(t *testing.T) {
		_, err := newInstanceOptions(&config.K8sSourceConfig{RoleDefault: "router"})
		assert.Error(t, err)
	})

	t.Run("role map values are validated and normalized", func(t *testing.T) {
		opts := mustOptions(t, &config.K8sSourceConfig{
			RoleMap: map[string]string{"Worker-A": "DECODE", "prefill-pool": "prefill"},
		})
		assert.Equal(t, map[string]string{"worker-a": constant.Decode, "prefill-pool": constant.Prefill}, opts.roleMap)
	})

	t.Run("invalid role map value is rejected", func(t *testing.T) {
		_, err := newInstanceOptions(&config.K8sSourceConfig{RoleMap: map[string]string{"worker": "router"}})
		assert.Error(t, err)
	})
}

func TestResolveRole(t *testing.T) {
	opts := defaultTestOptions(t)

	cases := []struct {
		name   string
		labels map[string]string
		opts   instanceOptions
		want   string
	}{
		{name: "absent label falls back to default", labels: map[string]string{}, opts: opts, want: constant.Decode},
		{name: "decode", labels: map[string]string{defaultRoleLabelKey: "decode"}, opts: opts, want: constant.Decode},
		{name: "prefill", labels: map[string]string{defaultRoleLabelKey: "prefill"}, opts: opts, want: constant.Prefill},
		{name: "encode", labels: map[string]string{defaultRoleLabelKey: "encode"}, opts: opts, want: constant.Encode},
		{name: "case insensitive", labels: map[string]string{defaultRoleLabelKey: "DECODE"}, opts: opts, want: constant.Decode},
		{name: "multi-role prefers decode", labels: map[string]string{defaultRoleLabelKey: "prefill,decode"}, opts: opts, want: constant.Decode},
		{name: "unknown value falls back to default", labels: map[string]string{defaultRoleLabelKey: "worker"}, opts: opts, want: constant.Decode},
		{
			name:   "unknown value is skipped when fallback is disabled",
			labels: map[string]string{defaultRoleLabelKey: "worker"},
			opts:   mustOptions(t, &config.K8sSourceConfig{RoleDefault: roleDefaultDisabled}),
			want:   "",
		},
		{
			name:   "custom label key",
			labels: map[string]string{"llm-d.ai/role": "prefill"},
			opts:   mustOptions(t, &config.K8sSourceConfig{RoleLabelKey: "llm-d.ai/role"}),
			want:   constant.Prefill,
		},
		{
			name:   "role map hit wins over projection",
			labels: map[string]string{defaultRoleLabelKey: "decode-worker"},
			opts:   mustOptions(t, &config.K8sSourceConfig{RoleMap: map[string]string{"decode-worker": constant.Encode}}),
			want:   constant.Encode,
		},
		{
			name:   "role map miss falls back to default",
			labels: map[string]string{defaultRoleLabelKey: "unknown-worker"},
			opts:   mustOptions(t, &config.K8sSourceConfig{RoleMap: map[string]string{"decode-worker": constant.Decode}}),
			want:   constant.Decode,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, resolveRole(tc.labels, tc.opts))
		})
	}
}

func TestBuildRoutes(t *testing.T) {
	opts := defaultTestOptions(t)
	spec := testPoolSpec(t, testPoolPort(8000, "http"))

	t.Run("ready pod produces one route", func(t *testing.T) {
		routes := buildRoutes(testPod(testPodIP, "decode", true), spec, opts)
		require.Len(t, routes, 1)
		route, ok := routes["decode_10.0.0.1_8000"]
		require.True(t, ok)
		assert.Equal(t, testPodIP, route.Ip)
		assert.Equal(t, 8000, route.Port)
		assert.Equal(t, constant.Decode, route.Role)
		assert.Equal(t, constant.SLOTagDefault, route.Tag)
	})

	t.Run("one route per pool port", func(t *testing.T) {
		multi := testPoolSpec(t, testPoolPort(8000, "http"), testPoolPort(8001, "h2c"))
		routes := buildRoutes(testPod(testPodIP, "decode", true), multi, opts)
		assert.Len(t, routes, 2)
	})

	t.Run("not ready pod produces nothing", func(t *testing.T) {
		assert.Empty(t, buildRoutes(testPod(testPodIP, "decode", false), spec, opts))
	})

	t.Run("terminating pod produces nothing", func(t *testing.T) {
		pod := testPod(testPodIP, "decode", true)
		now := metav1.Now()
		pod.DeletionTimestamp = &now
		assert.Empty(t, buildRoutes(pod, spec, opts))
	})

	t.Run("pod without ip produces nothing", func(t *testing.T) {
		assert.Empty(t, buildRoutes(testPod("", "decode", true), spec, opts))
	})

	t.Run("ipv6 pod produces nothing", func(t *testing.T) {
		assert.Empty(t, buildRoutes(testPod("fd00::1", "decode", true), spec, opts))
	})

	t.Run("pod outside the selector produces nothing", func(t *testing.T) {
		pod := testPod(testPodIP, "decode", true)
		pod.Labels["app"] = "other"
		assert.Empty(t, buildRoutes(pod, spec, opts))
	})

	t.Run("unlabeled pod is skipped when fallback is disabled", func(t *testing.T) {
		skipOpts := mustOptions(t, &config.K8sSourceConfig{RoleDefault: roleDefaultDisabled})
		assert.Empty(t, buildRoutes(testPod(testPodIP, "", true), spec, skipOpts))
	})

	t.Run("unlabeled pod uses the fallback role", func(t *testing.T) {
		routes := buildRoutes(testPod(testPodIP, "", true), spec, opts)
		require.Len(t, routes, 1)
		assert.Contains(t, routes, "decode_10.0.0.1_8000")
	})

	t.Run("non http protocol produces nothing", func(t *testing.T) {
		grpcSpec := testPoolSpec(t, testPoolPort(8000, "grpc"))
		assert.Empty(t, buildRoutes(testPod(testPodIP, "decode", true), grpcSpec, opts))
	})

	t.Run("active-ports annotation restricts pool ports", func(t *testing.T) {
		multi := testPoolSpec(t, testPoolPort(8000, "http"), testPoolPort(8001, "http"))
		pod := testPod(testPodIP, "decode", true)
		pod.Annotations = map[string]string{annotationLLMDActivePorts: "8001"}
		routes := buildRoutes(pod, multi, opts)
		require.Len(t, routes, 1)
		assert.Contains(t, routes, "decode_10.0.0.1_8001")
	})

	t.Run("GIE active-ports annotation is honored", func(t *testing.T) {
		multi := testPoolSpec(t, testPoolPort(8000, "http"), testPoolPort(8001, "http"))
		pod := testPod(testPodIP, "decode", true)
		pod.Annotations = map[string]string{annotationGIEActivePorts: "8000"}
		routes := buildRoutes(pod, multi, opts)
		require.Len(t, routes, 1)
		assert.Contains(t, routes, "decode_10.0.0.1_8000")
	})

	t.Run("nil inputs produce nothing", func(t *testing.T) {
		assert.Empty(t, buildRoutes(nil, spec, opts))
		assert.Empty(t, buildRoutes(testPod(testPodIP, "decode", true), nil, opts))
	})
}

func TestIsPodReady(t *testing.T) {
	cases := []struct {
		name string
		pod  *corev1.Pod
		want bool
	}{
		{name: "nil pod", pod: nil, want: false},
		{name: "ready pod", pod: testPod(testPodIP, "decode", true), want: true},
		{name: "no conditions", pod: testPod(testPodIP, "decode", false), want: false},
		{
			name: "ready condition false",
			pod: func() *corev1.Pod {
				pod := testPod(testPodIP, "decode", false)
				pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
				return pod
			}(),
			want: false,
		},
		{
			name: "terminating pod",
			pod: func() *corev1.Pod {
				pod := testPod(testPodIP, "decode", true)
				now := metav1.Now()
				pod.DeletionTimestamp = &now
				return pod
			}(),
			want: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, isPodReady(tc.pod))
		})
	}
}

func TestRouteEqual(t *testing.T) {
	base := &config.Route{Ip: testPodIP, Port: 8000, Role: constant.Decode, Tag: constant.SLOTagDefault}

	assert.True(t, routeEqual(base, &config.Route{Ip: testPodIP, Port: 8000, Role: constant.Decode, Tag: constant.SLOTagDefault}))
	assert.True(t, routeEqual(nil, nil))
	assert.False(t, routeEqual(base, nil))

	changed := []*config.Route{
		{Ip: "10.0.0.2", Port: 8000, Role: constant.Decode, Tag: constant.SLOTagDefault},
		{Ip: testPodIP, Port: 8001, Role: constant.Decode, Tag: constant.SLOTagDefault},
		{Ip: testPodIP, Port: 8000, Role: constant.Prefill, Tag: constant.SLOTagDefault},
		{Ip: testPodIP, Port: 8000, Role: constant.Decode, Tag: "canary"},
	}
	for _, route := range changed {
		assert.False(t, routeEqual(base, route))
	}
}

func TestEndpointID(t *testing.T) {
	assert.Equal(t, "decode_10.0.0.1_8000", endpointID(constant.Decode, testPodIP, 8000))
	assert.NotEqual(t,
		endpointID(constant.Decode, testPodIP, 8000),
		endpointID(constant.Prefill, testPodIP, 8000),
		"role must be part of the identity",
	)
}

func TestActivePorts(t *testing.T) {
	pod := testPod(testPodIP, "decode", true)
	assert.Nil(t, activePorts(pod))

	pod.Annotations = map[string]string{annotationLLMDActivePorts: "8000, 8001, bad"}
	assert.Equal(t, []int32{8000, 8001}, activePorts(pod))

	pod.Annotations = map[string]string{annotationGIEActivePorts: "9000"}
	assert.Equal(t, []int32{9000}, activePorts(pod))
}
