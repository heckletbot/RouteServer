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

package source

import (
	"context"
	"fmt"
	"sync"
	"time"

	"route-server/pkg/common/config"
	"route-server/pkg/common/constant"
	"route-server/pkg/common/logger"
)

// K8sSource watches InferencePool CRD + Pods via K8s informers and pushes
// discovered instances to an InstanceSink (InstanceManager). It mirrors the
// LWEPP controller pattern (InferencePoolReconciler + PodReconciler) but uses
// the lighter-weight client-go SharedInformerFactory instead of
// controller-runtime.
//
// Lifecycle:
//  1. Start: creates K8s clients, starts informers for InferencePool + Pods.
//  2. InferencePool informer: extracts selector labels + targetPorts → poolSpec.
//  3. Pod informer: filters by pool selector labels; Ready pods become instances.
//  4. Endpoint construction: podIP:targetPort → InstanceEndpoint (role=decode
//     in phase 2; phase 4 will map role from Pod labels).
//  5. On pool/pod change: diff against current set → OnAddInstances/OnRemoveInstances.
//  6. Stop: stops informers.
type K8sSource struct {
	cfg   *config.K8sSourceConfig
	sink  InstanceSink
	stop  chan struct{}
	done  chan struct{}
	mutex sync.RWMutex

	// poolSpec holds the current InferencePool selector + targetPorts.
	poolSpec *poolSpec

	// currentInstances maps instance-ID → InstanceEndpoint for tracking.
	currentInstances map[string]*InstanceEndpoint

	// synced is set true after the initial InferencePool + Pod list completes.
	synced bool

	// K8s client fields are set in Start (to avoid importing K8s types at
	// package-init time). See buildK8sClients().
	// TODO(phase-2-impl): add client-go types when K8s deps are introduced.
}

type poolSpec struct {
	// selectorLabels are the labels Pods must match to belong to the pool.
	selectorLabels map[string]string
	// targetPorts are the ports exposed by the pool (from InferencePool.spec.targetPorts).
	targetPorts []int
	// namespace limits Pod queries.
	namespace string
}

// NewK8sSource creates a K8s instance discovery source.
func NewK8sSource(cfg *config.K8sSourceConfig, sink InstanceSink) *K8sSource {
	return &K8sSource{
		cfg:              cfg,
		sink:             sink,
		stop:             make(chan struct{}),
		done:             make(chan struct{}),
		currentInstances: make(map[string]*InstanceEndpoint),
	}
}

// Start initializes K8s clients, starts informers, and waits for initial sync.
func (s *K8sSource) Start(ctx context.Context) error {
	if s.cfg == nil || !s.cfg.Enabled {
		return fmt.Errorf("K8s source is not enabled")
	}
	logger.Log().Infof("Starting K8s instance source (pool=%s/%s, resync=%dms)",
		s.cfg.PoolNamespace, s.cfg.PoolName, s.cfg.ResyncPeriodMs)

	// TODO(phase-2-impl): Build K8s clients (kubernetes.Interface + dynamic
	// client for InferencePool CRD), create SharedInformerFactory, register
	// Pod informer + CRD informer, start watchers.
	//
	// Key steps (mirrors LWEPP controllers):
	// 1. Create rest.Config from kubeconfig or in-cluster config.
	// 2. Create kubernetes.Clientset for Pod access.
	// 3. Create dynamic client for InferencePool CRD access
	//    (Group: inference.networking.k8s.io, Version: v1, Resource: inferencepools).
	// 4. Create SharedInformerFactory with resync period.
	// 5. Start Pod informer with label-filter from pool selector (after pool sync).
	// 6. Start InferencePool informer filtered by pool name.
	// 7. Register event handlers:
	//    - OnAdd/OnUpdate pool → update poolSpec (selector + targetPorts).
	//    - OnDelete pool → clear all instances.
	//    - OnAdd/OnUpdate pod → if Ready + labels match → add instance.
	//    - OnDelete pod → remove instance.
	// 8. Wait for cache sync (HasSynced).
	// 9. Start background goroutine to run informers.
	//
	// For now, this is a skeleton — K8s client-go dependencies are not yet
	// in go.mod. The actual implementation will be added once the deps are
	// introduced.

	go func() {
		defer close(s.done)
		logger.Log().Infof("K8s instance source started (skeleton — K8s client-go deps pending)")
		<-s.stop
		logger.Log().Infof("K8s instance source stopping")
	}()

	// Mark as synced (skeleton only — real implementation waits for informer cache sync).
	s.mutex.Lock()
	s.synced = true
	s.mutex.Unlock()

	return nil
}

// HasSynced reports whether the initial InferencePool + Pod list has been received.
func (s *K8sSource) HasSynced() bool {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.synced
}

// Stop gracefully stops the source.
func (s *K8sSource) Stop() {
	close(s.stop)
	select {
	case <-s.done:
	case <-time.After(5 * time.Second):
		logger.Log().Warnf("K8s instance source stop timed out")
	}
}

// reconcilePods is the core reconciliation logic: given the current poolSpec
// and a list of ready pods matching the selector, compute the diff against
// currentInstances and push adds/removes to the sink.
//
// This is called by the informer event handlers (OnAdd/OnUpdate/OnDelete).
func (s *K8sSource) reconcilePods(readyPods []podInfo) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if s.poolSpec == nil {
		// Pool not synced yet — nothing to do.
		return
	}

	// Build the new instance set from ready pods.
	newInstances := make(map[string]*InstanceEndpoint)
	for _, pod := range readyPods {
		for _, port := range s.poolSpec.targetPorts {
			id := fmt.Sprintf("%s:%d", pod.IP, port)
			newInstances[id] = &InstanceEndpoint{
				ID:   id,
				IP:   pod.IP,
				Port: port,
				Role: constant.Decode, // phase 2: all decode; phase 4: from Pod labels
				Tag:  constant.SLOTagDefault,
			}
		}
	}

	// Compute diff.
	var toAdd []*InstanceEndpoint
	var toRemove []string

	for id, ep := range newInstances {
		if _, exists := s.currentInstances[id]; !exists {
			toAdd = append(toAdd, ep)
		}
	}
	for id := range s.currentInstances {
		if _, exists := newInstances[id]; !exists {
			toRemove = append(toRemove, id)
		}
	}

	// Apply diff.
	for _, ep := range toAdd {
		s.currentInstances[ep.ID] = ep
	}
	for _, id := range toRemove {
		delete(s.currentInstances, id)
	}

	// Push to sink.
	if len(toAdd) > 0 {
		s.sink.OnAddInstances(toAdd, "k8s-source-pod-added")
	}
	if len(toRemove) > 0 {
		s.sink.OnRemoveInstances(toRemove, "k8s-source-pod-removed")
	}

	if len(toAdd) > 0 || len(toRemove) > 0 {
		logger.Log().Infof("K8s source reconciled: +%d -%d (total=%d)",
			len(toAdd), len(toRemove), len(s.currentInstances))
	}
}

// podInfo is the minimal pod data extracted from K8s Pod objects.
type podInfo struct {
	Name   string
	IP     string
	Labels map[string]string
}
