package discovery

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic/dynamicinformer"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/informers"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"

	"route-server/pkg/common/config"
)

type fakeSinkCall struct {
	added   map[string]*config.Route
	removed []string
	reason  string
}

type fakeSink struct {
	mu    sync.Mutex
	calls []fakeSinkCall
	err   error
}

func (f *fakeSink) ApplyInstanceChanges(added map[string]*config.Route, removed []string, reason string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fakeSinkCall{added: added, removed: removed, reason: reason})
	return f.err
}

func (f *fakeSink) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *fakeSink) lastCall(t *testing.T) fakeSinkCall {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	require.NotEmpty(t, f.calls, "sink was never called")
	return f.calls[len(f.calls)-1]
}

func newTestDiscovery(t *testing.T, sink InstanceSink) *Discovery {
	t.Helper()
	d, err := New(&config.K8sSourceConfig{
		Enabled:       true,
		PoolName:      testPoolName,
		PoolNamespace: testNamespace,
	}, sink)
	require.NoError(t, err)
	return d
}

func testRoute(ip string, port int, role string) *config.Route {
	return &config.Route{Ip: ip, Port: port, Role: role, Tag: "default"}
}

func TestNewValidation(t *testing.T) {
	enabled := &config.K8sSourceConfig{Enabled: true, PoolName: testPoolName, PoolNamespace: testNamespace}

	t.Run("valid config applies defaults", func(t *testing.T) {
		d, err := New(enabled, &fakeSink{})
		require.NoError(t, err)
		assert.Equal(t, testNamespace, d.ns)
		assert.Equal(t, defaultResyncPeriod, d.resync)
		assert.Equal(t, debounceDelay, d.debounce)
		assert.Equal(t, "routeserver.io/role", d.options.roleLabelKey)
		assert.Equal(t, "decode", d.options.roleDefault)
	})

	t.Run("custom resync and debounce", func(t *testing.T) {
		d, err := New(&config.K8sSourceConfig{
			Enabled:        true,
			PoolName:       testPoolName,
			PoolNamespace:  testNamespace,
			ResyncPeriodMs: 5000,
			DebounceMs:     250,
		}, &fakeSink{})
		require.NoError(t, err)
		assert.Equal(t, 5*time.Second, d.resync)
		assert.Equal(t, 250*time.Millisecond, d.debounce)
	})

	cases := []struct {
		name string
		cfg  *config.K8sSourceConfig
		sink InstanceSink
	}{
		{name: "nil sink", cfg: enabled},
		{name: "nil config", sink: &fakeSink{}},
		{name: "disabled", cfg: &config.K8sSourceConfig{}, sink: &fakeSink{}},
		{name: "empty pool name", cfg: &config.K8sSourceConfig{Enabled: true, PoolNamespace: testNamespace}, sink: &fakeSink{}},
		{name: "negative resync", cfg: &config.K8sSourceConfig{Enabled: true, PoolName: testPoolName, PoolNamespace: testNamespace, ResyncPeriodMs: -1}, sink: &fakeSink{}},
		{name: "negative debounce", cfg: &config.K8sSourceConfig{Enabled: true, PoolName: testPoolName, PoolNamespace: testNamespace, DebounceMs: -1}, sink: &fakeSink{}},
		{name: "invalid role default", cfg: &config.K8sSourceConfig{Enabled: true, PoolName: testPoolName, PoolNamespace: testNamespace, RoleDefault: "router"}, sink: &fakeSink{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := New(tc.cfg, tc.sink)
			assert.Error(t, err)
		})
	}

	t.Run("namespace is required", func(t *testing.T) {
		t.Setenv("POD_NAMESPACE", "")
		_, err := New(&config.K8sSourceConfig{Enabled: true, PoolName: testPoolName}, &fakeSink{})
		assert.Error(t, err)
	})
}

func TestApplyDelta(t *testing.T) {
	t.Run("new endpoints are added", func(t *testing.T) {
		sink := &fakeSink{}
		d := newTestDiscovery(t, sink)
		desired := map[string]*config.Route{"a": testRoute("10.0.0.1", 8000, "decode")}

		d.apply(desired)

		require.Equal(t, 1, sink.callCount())
		call := sink.lastCall(t)
		assert.Equal(t, desired, call.added)
		assert.Empty(t, call.removed)
		assert.Equal(t, "k8s-discovery:ns1/pool-a", call.reason)
		assert.Equal(t, desired, d.current)
	})

	t.Run("no change triggers no call", func(t *testing.T) {
		sink := &fakeSink{}
		d := newTestDiscovery(t, sink)
		desired := map[string]*config.Route{"a": testRoute("10.0.0.1", 8000, "decode")}

		d.apply(desired)
		d.apply(copyRoutes(desired))

		assert.Equal(t, 1, sink.callCount(), "identical desired set must not be re-sent")
	})

	t.Run("changed route is re-sent as add", func(t *testing.T) {
		sink := &fakeSink{}
		d := newTestDiscovery(t, sink)
		d.apply(map[string]*config.Route{"a": testRoute("10.0.0.1", 8000, "decode")})

		changed := map[string]*config.Route{"a": testRoute("10.0.0.2", 8000, "decode")}
		d.apply(changed)

		call := sink.lastCall(t)
		assert.Equal(t, changed, call.added)
		assert.Empty(t, call.removed)
	})

	t.Run("vanished endpoints are removed", func(t *testing.T) {
		sink := &fakeSink{}
		d := newTestDiscovery(t, sink)
		d.apply(map[string]*config.Route{"a": testRoute("10.0.0.1", 8000, "decode")})

		d.apply(map[string]*config.Route{})

		call := sink.lastCall(t)
		assert.Empty(t, call.added)
		assert.Equal(t, []string{"a"}, call.removed)
		assert.Empty(t, d.current)
	})

	t.Run("sink failure keeps the local set and retries", func(t *testing.T) {
		sink := &fakeSink{err: errors.New("not the leader")}
		d := newTestDiscovery(t, sink)
		desired := map[string]*config.Route{"a": testRoute("10.0.0.1", 8000, "decode")}

		d.apply(desired)
		assert.Empty(t, d.current, "failed writes must not advance the announced set")
		assert.Equal(t, 1, sink.callCount())

		sink.err = nil
		d.apply(copyRoutes(desired))
		assert.Equal(t, 2, sink.callCount(), "the same delta is retried")
		assert.Equal(t, desired, d.current)
	})
}

func copyRoutes(routes map[string]*config.Route) map[string]*config.Route {
	copied := make(map[string]*config.Route, len(routes))
	for id, route := range routes {
		clone := *route
		copied[id] = &clone
	}
	return copied
}

func TestPodIdentityChanged(t *testing.T) {
	d := newTestDiscovery(t, &fakeSink{})

	base := testPod(testPodIP, "decode", true)
	withResourceVersion := testPod(testPodIP, "decode", true)
	withResourceVersion.ResourceVersion = "42"

	cases := []struct {
		name string
		old  interface{}
		new  interface{}
		want bool
	}{
		{name: "resource version only", old: base, new: withResourceVersion, want: false},
		{name: "ip change", old: base, new: testPod("10.0.0.2", "decode", true), want: true},
		{name: "phase change", old: base, new: func() interface{} {
			pod := testPod(testPodIP, "decode", true)
			pod.Status.Phase = corev1.PodSucceeded
			return pod
		}(), want: true},
		{name: "role change", old: base, new: testPod(testPodIP, "prefill", true), want: true},
		{name: "active-ports change", old: base, new: func() interface{} {
			pod := testPod(testPodIP, "decode", true)
			pod.Annotations = map[string]string{annotationLLMDActivePorts: "8000"}
			return pod
		}(), want: true},
		{name: "readiness change", old: base, new: testPod(testPodIP, "decode", false), want: true},
		{name: "termination", old: base, new: func() interface{} {
			pod := testPod(testPodIP, "decode", true)
			now := metav1.Now()
			pod.DeletionTimestamp = &now
			return pod
		}(), want: true},
		{name: "unexpected types", old: "not-a-pod", new: "not-a-pod", want: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, d.podIdentityChanged(tc.old, tc.new))
		})
	}
}

func TestPoolSpecChanged(t *testing.T) {
	base := testPoolObject(map[string]interface{}{"app": "vllm"}, testPoolPort(8000, "http"))
	base.SetGeneration(1)

	t.Run("status only", func(t *testing.T) {
		updated := testPoolObject(map[string]interface{}{"app": "vllm"}, testPoolPort(8000, "http"))
		updated.SetGeneration(1)
		assert.False(t, poolSpecChanged(base, updated))
	})

	t.Run("generation change", func(t *testing.T) {
		updated := testPoolObject(map[string]interface{}{"app": "vllm2"}, testPoolPort(8000, "http"))
		updated.SetGeneration(2)
		assert.True(t, poolSpecChanged(base, updated))
	})

	t.Run("termination", func(t *testing.T) {
		updated := testPoolObject(map[string]interface{}{"app": "vllm"}, testPoolPort(8000, "http"))
		updated.SetGeneration(1)
		now := metav1.Now()
		updated.SetDeletionTimestamp(&now)
		assert.True(t, poolSpecChanged(base, updated))
	})

	t.Run("unexpected types", func(t *testing.T) {
		assert.True(t, poolSpecChanged(nil, nil))
	})
}

func TestCurrentPoolSpec(t *testing.T) {
	gvr := poolGVRs[0]

	newDiscoveryWithPool := func(t *testing.T, obj *unstructured.Unstructured) *Discovery {
		t.Helper()
		d := newTestDiscovery(t, &fakeSink{})
		client := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
		inf := dynamicinformer.NewFilteredDynamicInformer(client, gvr, testNamespace, 0, cache.Indexers{}, nil)
		d.pool = inf
		if obj != nil {
			require.NoError(t, inf.Informer().GetStore().Add(obj))
		}
		return d
	}

	t.Run("returns the parsed spec", func(t *testing.T) {
		d := newDiscoveryWithPool(t, testPoolObject(map[string]interface{}{"app": "vllm"}, testPoolPort(8000, "http")))
		spec := d.currentPoolSpec()
		require.NotNil(t, spec)
		assert.Equal(t, map[string]string{"app": "vllm"}, spec.selector)
		require.Len(t, spec.ports, 1)
	})

	t.Run("absent pool means no endpoints", func(t *testing.T) {
		assert.Nil(t, newDiscoveryWithPool(t, nil).currentPoolSpec())
	})

	t.Run("terminating pool means no endpoints", func(t *testing.T) {
		pool := testPoolObject(map[string]interface{}{"app": "vllm"}, testPoolPort(8000, "http"))
		now := metav1.Now()
		pool.SetDeletionTimestamp(&now)
		assert.Nil(t, newDiscoveryWithPool(t, pool).currentPoolSpec())
	})

	t.Run("unusable pool means no endpoints", func(t *testing.T) {
		pool := testPoolObject(nil, testPoolPort(8000, "http"))
		assert.Nil(t, newDiscoveryWithPool(t, pool).currentPoolSpec())
	})
}

func TestDesiredRoutes(t *testing.T) {
	gvr := poolGVRs[0]

	newDiscovery := func(t *testing.T, pool *unstructured.Unstructured, pods ...*corev1.Pod) *Discovery {
		t.Helper()
		d := newTestDiscovery(t, &fakeSink{})
		dynClient := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
		d.pool = dynamicinformer.NewFilteredDynamicInformer(dynClient, gvr, testNamespace, 0, cache.Indexers{}, nil)
		if pool != nil {
			require.NoError(t, d.pool.Informer().GetStore().Add(pool))
		}
		factory := informers.NewSharedInformerFactoryWithOptions(
			k8sfake.NewSimpleClientset(), 0, informers.WithNamespace(testNamespace))
		d.pods = factory.Core().V1().Pods()
		for _, pod := range pods {
			require.NoError(t, d.pods.Informer().GetStore().Add(pod))
		}
		return d
	}

	t.Run("pool and ready pods", func(t *testing.T) {
		pool := testPoolObject(map[string]interface{}{"app": "vllm"}, testPoolPort(8000, "http"))
		decode := testPod("10.0.0.1", "decode", true)
		decode.Name = "decode-1"
		prefill := testPod("10.0.0.2", "prefill", true)
		prefill.Name = "prefill-1"
		d := newDiscovery(t, pool, decode, prefill)

		desired := d.desiredRoutes()
		require.Len(t, desired, 2)
		assert.Contains(t, desired, "decode_10.0.0.1_8000")
		assert.Contains(t, desired, "prefill_10.0.0.2_8000")
		assert.Equal(t, 8000, desired["decode_10.0.0.1_8000"].Port)
	})

	t.Run("absent pool means no endpoints", func(t *testing.T) {
		d := newDiscovery(t, nil, testPod(testPodIP, "decode", true))
		assert.Empty(t, d.desiredRoutes())
	})

	t.Run("not ready pods are skipped", func(t *testing.T) {
		pool := testPoolObject(map[string]interface{}{"app": "vllm"}, testPoolPort(8000, "http"))
		d := newDiscovery(t, pool, testPod(testPodIP, "decode", false))
		assert.Empty(t, d.desiredRoutes())
	})

	t.Run("pods outside the selector are skipped", func(t *testing.T) {
		pool := testPoolObject(map[string]interface{}{"app": "other"}, testPoolPort(8000, "http"))
		d := newDiscovery(t, pool, testPod(testPodIP, "decode", true))
		assert.Empty(t, d.desiredRoutes())
	})
}

func TestStopBeforeStart(t *testing.T) {
	d := newTestDiscovery(t, &fakeSink{})
	d.Stop()
	d.Stop() // idempotent
	assert.True(t, d.stopped.Load())

	require.Error(t, d.Start(context.Background()))
}

func TestStartRequiresKubeConfig(t *testing.T) {
	d := newTestDiscovery(t, &fakeSink{})
	d.cfg.Kubeconfig = filepath.Join(t.TempDir(), "missing-kubeconfig")
	err := d.Start(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "load kube config")
}
