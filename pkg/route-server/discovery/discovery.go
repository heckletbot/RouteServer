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

// Package discovery watches an InferencePool CRD and its Pods and pushes the
// resulting endpoint changes into the cluster service, which broadcasts them to
// every StateApplier (InstanceManager, APC, ...).
//
// The service is intentionally independent of InstanceManager: it is a local
// instance source, and the cluster service owns delivery and restore
// semantics. Endpoints are never written back to the apiserver.
package discovery

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/informers"
	coreinformers "k8s.io/client-go/informers/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"

	"route-server/pkg/common/config"
	"route-server/pkg/common/logger"
)

const (
	// defaultResyncPeriod is used when k8s-source.resync-period-ms is unset.
	defaultResyncPeriod = 30 * time.Second
	// debounceDelay coalesces bursts of informer events (including resync)
	// into one reconcile.
	debounceDelay = 100 * time.Millisecond
	// stopTimeout bounds how long Stop waits for an in-flight reconcile.
	stopTimeout = 5 * time.Second
	// serviceAccountNamespacePath is the in-cluster namespace fallback.
	serviceAccountNamespacePath = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
)

// poolGVRs lists the InferencePool CRD versions, newest first. The discovery
// uses the first one the apiserver accepts.
var poolGVRs = []schema.GroupVersionResource{
	{Group: "inference.networking.k8s.io", Version: "v1", Resource: "inferencepools"},
	{Group: "inference.networking.x-k8s.io", Version: "v1alpha2", Resource: "inferencepools"},
}

// InstanceSink receives endpoint-level deltas. cluster.ClusterService
// implements it.
type InstanceSink interface {
	ApplyInstanceChanges(added map[string]*config.Route, removed []string, reason string) error
}

// Discovery watches one InferencePool and the Pods matching its selector.
type Discovery struct {
	cfg      *config.K8sSourceConfig
	sink     InstanceSink
	ns       string
	resync   time.Duration
	debounce time.Duration
	options  instanceOptions

	pool informers.GenericInformer
	pods coreinformers.PodInformer

	wake   chan struct{}
	stopCh chan struct{}
	doneCh chan struct{}

	stopOnce sync.Once
	stopped  atomic.Bool
	started  atomic.Bool

	mu      sync.RWMutex
	current map[string]*config.Route
}

// New validates the source config and builds a Discovery. Client construction
// is deferred to Start so that config errors surface before any network call.
func New(cfg *config.K8sSourceConfig, sink InstanceSink) (*Discovery, error) {
	if sink == nil {
		return nil, fmt.Errorf("discovery sink is nil")
	}
	if cfg == nil || !cfg.Enabled {
		return nil, fmt.Errorf("k8s-source is not enabled")
	}
	if cfg.PoolName == "" {
		return nil, fmt.Errorf("k8s-source.pool-name is required")
	}
	if cfg.ResyncPeriodMs < 0 {
		return nil, fmt.Errorf("k8s-source.resync-period-ms must not be negative")
	}
	ns := resolveNamespace(cfg.PoolNamespace)
	if ns == "" {
		return nil, fmt.Errorf("k8s-source.pool-namespace is required (or POD_NAMESPACE / service account namespace)")
	}
	resync := defaultResyncPeriod
	if cfg.ResyncPeriodMs > 0 {
		resync = time.Duration(cfg.ResyncPeriodMs) * time.Millisecond
	}
	if cfg.DebounceMs < 0 {
		return nil, fmt.Errorf("k8s-source.debounce-ms must not be negative")
	}
	debounce := debounceDelay
	if cfg.DebounceMs > 0 {
		debounce = time.Duration(cfg.DebounceMs) * time.Millisecond
	}
	options, err := newInstanceOptions(cfg)
	if err != nil {
		return nil, err
	}
	return &Discovery{
		cfg:      cfg,
		sink:     sink,
		ns:       ns,
		resync:   resync,
		debounce: debounce,
		options:  options,
		wake:     make(chan struct{}, 1),
		stopCh:   make(chan struct{}),
		doneCh:   make(chan struct{}),
		current:  make(map[string]*config.Route),
	}, nil
}

// Start builds the K8s clients and starts the informers plus the reconcile
// loop. It does not wait for the caches to sync; the first reconcile is gated
// by HasSynced so a slow API server cannot block process startup.
func (d *Discovery) Start(ctx context.Context) error {
	if d.stopped.Load() {
		return fmt.Errorf("discovery is already stopped")
	}
	if d.started.Load() {
		return fmt.Errorf("discovery is already started")
	}

	restCfg, err := loadRestConfig(d.cfg.Kubeconfig)
	if err != nil {
		return fmt.Errorf("load kube config: %w", err)
	}
	kubeClient, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return fmt.Errorf("create kube client: %w", err)
	}
	dynClient, err := dynamic.NewForConfig(restCfg)
	if err != nil {
		return fmt.Errorf("create dynamic client: %w", err)
	}

	gvr, err := detectPoolGVR(ctx, dynClient, d.ns, d.cfg.PoolName)
	if err != nil {
		return err
	}

	factory := informers.NewSharedInformerFactoryWithOptions(kubeClient, d.resync, informers.WithNamespace(d.ns))
	d.pods = factory.Core().V1().Pods()
	d.pool = dynamicinformer.NewFilteredDynamicInformer(dynClient, gvr, d.ns, d.resync, cache.Indexers{}, nil)

	d.pods.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(interface{}) { d.notify() },
		UpdateFunc: func(oldObj, newObj interface{}) {
			if d.podIdentityChanged(oldObj, newObj) {
				d.notify()
			}
		},
		DeleteFunc: func(interface{}) { d.notify() },
	})
	d.pool.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(interface{}) { d.notify() },
		UpdateFunc: func(oldObj, newObj interface{}) {
			if poolSpecChanged(oldObj, newObj) {
				d.notify()
			}
		},
		DeleteFunc: func(interface{}) { d.notify() },
	})

	go d.pods.Informer().Run(d.stopCh)
	go d.pool.Informer().Run(d.stopCh)
	go d.run()
	d.started.Store(true)

	logger.Log().Infof("instance discovery started: pool=%s/%s gvr=%s resync=%s",
		d.ns, d.cfg.PoolName, gvr.String(), d.resync)
	return nil
}

// Stop stops the informers and waits (bounded) for the reconcile loop.
func (d *Discovery) Stop() {
	d.stopOnce.Do(func() {
		d.stopped.Store(true)
		close(d.stopCh)
	})
	if !d.started.Load() {
		return
	}
	select {
	case <-d.doneCh:
	case <-time.After(stopTimeout):
		logger.Log().Warnf("instance discovery stop timed out")
	}
}

// HasSynced reports whether both informer caches have completed their initial
// list. Reconciles are skipped until this is true.
func (d *Discovery) HasSynced() bool {
	if d.pool == nil || d.pods == nil {
		return false
	}
	return d.pool.Informer().HasSynced() && d.pods.Informer().HasSynced()
}

// notify wakes the reconcile loop. Bursts collapse into one wake-up.
func (d *Discovery) notify() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

func (d *Discovery) run() {
	defer close(d.doneCh)
	for {
		select {
		case <-d.stopCh:
			return
		case <-d.wake:
			select {
			case <-time.After(d.debounce):
			case <-d.stopCh:
				return
			}
			d.rebuild()
		}
	}
}

// rebuild recomputes the full desired endpoint set from the informer caches and
// pushes only the delta. Full recompute is what makes selector changes, Pod
// identity changes and resync replays safe.
func (d *Discovery) rebuild() {
	if !d.HasSynced() {
		return
	}
	d.apply(d.desiredRoutes())
}

// desiredRoutes recomputes the full endpoint set from the informer caches. A
// nil pool spec (absent, terminating or unusable) means "no endpoints".
func (d *Discovery) desiredRoutes() map[string]*config.Route {
	desired := make(map[string]*config.Route)
	spec := d.currentPoolSpec()
	if spec == nil {
		return desired
	}
	for _, obj := range d.pods.Informer().GetStore().List() {
		pod, ok := obj.(*corev1.Pod)
		if !ok {
			continue
		}
		for id, route := range buildRoutes(pod, spec, d.options) {
			desired[id] = route
		}
	}
	return desired
}

// currentPoolSpec returns the pool spec from the informer cache, or nil when
// the pool is absent or unusable (both mean "no endpoints").
func (d *Discovery) currentPoolSpec() *poolSpec {
	key := d.ns + "/" + d.cfg.PoolName
	obj, exists, err := d.pool.Informer().GetStore().GetByKey(key)
	if err != nil {
		logger.Log().Warnf("read pool %s from cache failed: %v", key, err)
		return nil
	}
	if !exists {
		return nil
	}
	pool, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return nil
	}
	if pool.GetDeletionTimestamp() != nil {
		// Terminating pool: publish no endpoints, mirroring llm-d's
		// "not terminating" rule.
		return nil
	}
	spec, err := toPoolSpec(pool)
	if err != nil {
		logger.Log().Warnf("ignore pool %s: %v", key, err)
		return nil
	}
	return spec
}

// apply diffs desired against the last announced set and forwards the delta.
func (d *Discovery) apply(desired map[string]*config.Route) {
	d.mu.Lock()
	added := make(map[string]*config.Route)
	removed := make([]string, 0, len(d.current))
	for id, route := range desired {
		if current, exists := d.current[id]; !exists || !routeEqual(current, route) {
			added[id] = route
		}
	}
	for id := range d.current {
		if _, exists := desired[id]; !exists {
			removed = append(removed, id)
		}
	}
	d.mu.Unlock()

	if len(added) == 0 && len(removed) == 0 {
		return
	}

	// Advance the local set only after the cluster state accepted the change.
	// On failure (etcd follower, configmap mode) the next reconcile re-emits
	// the same delta until it lands.
	if err := d.sink.ApplyInstanceChanges(added, removed, d.reason()); err != nil {
		logger.Log().Warnf("instance discovery apply failed (+%d -%d): %v",
			len(added), len(removed), err)
		return
	}

	d.mu.Lock()
	d.current = desired
	d.mu.Unlock()
	logger.Log().Infof("instance discovery reconciled: +%d -%d total=%d",
		len(added), len(removed), len(desired))
}

func (d *Discovery) reason() string {
	return fmt.Sprintf("k8s-discovery:%s/%s", d.ns, d.cfg.PoolName)
}

// podIdentityChanged reports whether an update can change the endpoint set:
// IP, phase, role, readiness or termination. Status-only updates that do not
// touch these fields are ignored so resourceVersion churn does not trigger
// reconciles.
func (d *Discovery) podIdentityChanged(oldObj, newObj interface{}) bool {
	oldPod, okOld := oldObj.(*corev1.Pod)
	newPod, okNew := newObj.(*corev1.Pod)
	if !okOld || !okNew {
		return true
	}
	if oldPod.Status.PodIP != newPod.Status.PodIP {
		return true
	}
	if oldPod.Status.Phase != newPod.Status.Phase {
		return true
	}
	if oldPod.Labels[d.options.roleLabelKey] != newPod.Labels[d.options.roleLabelKey] {
		return true
	}
	if oldPod.Annotations[annotationLLMDActivePorts] != newPod.Annotations[annotationLLMDActivePorts] ||
		oldPod.Annotations[annotationGIEActivePorts] != newPod.Annotations[annotationGIEActivePorts] {
		return true
	}
	// Readiness and termination both change the endpoint set (see buildRoutes).
	return isPodReady(oldPod) != isPodReady(newPod)
}

// poolSpecChanged reports whether an update can change the pool definition.
// Status-only updates keep the same generation and are ignored.
func poolSpecChanged(oldObj, newObj interface{}) bool {
	oldPool, okOld := oldObj.(*unstructured.Unstructured)
	newPool, okNew := newObj.(*unstructured.Unstructured)
	if !okOld || !okNew {
		return true
	}
	if oldPool.GetGeneration() != newPool.GetGeneration() {
		return true
	}
	return (oldPool.GetDeletionTimestamp() == nil) != (newPool.GetDeletionTimestamp() == nil)
}

// resolveNamespace picks the pool namespace: explicit config first, then the
// Pod namespace, then the service-account namespace file.
func resolveNamespace(configured string) string {
	if configured != "" {
		return configured
	}
	if ns := os.Getenv("POD_NAMESPACE"); ns != "" {
		return ns
	}
	if data, err := os.ReadFile(serviceAccountNamespacePath); err == nil {
		return string(bytesTrim(data))
	}
	return ""
}

func bytesTrim(data []byte) []byte {
	for len(data) > 0 {
		last := data[len(data)-1]
		if last != '\n' && last != '\r' && last != ' ' && last != '\t' {
			break
		}
		data = data[:len(data)-1]
	}
	return data
}

// loadRestConfig builds a REST config from an explicit kubeconfig or from the
// in-cluster environment.
func loadRestConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig != "" {
		return clientcmd.BuildConfigFromFlags("", kubeconfig)
	}
	return rest.InClusterConfig()
}

// detectPoolGVR returns the first InferencePool version the apiserver accepts.
func detectPoolGVR(ctx context.Context, client dynamic.Interface, namespace, name string) (schema.GroupVersionResource, error) {
	var lastErr error
	tried := make([]string, 0, len(poolGVRs))
	for _, gvr := range poolGVRs {
		tried = append(tried, gvr.String())
		_, err := client.Resource(gvr).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
		// NotFound proves the CRD version exists; the pool may simply not be
		// created yet and the informer will pick it up later.
		if err == nil || apierrors.IsNotFound(err) {
			return gvr, nil
		}
		lastErr = err
	}
	return schema.GroupVersionResource{}, fmt.Errorf("no InferencePool CRD version available (tried %v): %w", tried, lastErr)
}
