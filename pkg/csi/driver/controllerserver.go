/*
Copyright 2025, OpenNebula Project, OpenNebula Systems.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package driver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/kubernetes-csi/csi-lib-utils/protosanitizer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"strings"
	"time"
)

var (
	controllerCapabilityTypes = []csi.ControllerServiceCapability_RPC_Type{
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
		csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME,
		csi.ControllerServiceCapability_RPC_LIST_VOLUMES,
		csi.ControllerServiceCapability_RPC_LIST_SNAPSHOTS,
		csi.ControllerServiceCapability_RPC_GET_CAPACITY,
		csi.ControllerServiceCapability_RPC_EXPAND_VOLUME,
		csi.ControllerServiceCapability_RPC_CLONE_VOLUME,
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
	}

	supportedAccessModes = []csi.VolumeCapability_AccessMode_Mode{
		csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY,
		csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
		csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY,
	}
)

const publishContextHotplugTimeoutSeconds = "hotplugTimeoutSeconds"
const publishContextDeviceDiscoveryTimeoutSeconds = "deviceDiscoveryTimeoutSeconds"
const publishContextRecoveryMode = "recoveryMode"
const publishContextRecoveryTicket = "recoveryTicket"
const publishContextRecoveryAdoptedDevice = "recoveryAdoptedDevice"
const volumeContextUUID = "uuid"
const stickyDetachReaperInterval = 5 * time.Second
const hotplugGuardCleanupInterval = 30 * time.Second

type ControllerServer struct {
	driver                   *Driver
	volumeProvider           opennebula.OpenNebulaVolumeProvider
	sharedFilesystemProvider opennebula.SharedFilesystemProvider
	csi.UnimplementedControllerServer
}

func NewControllerServer(d *Driver, vp opennebula.OpenNebulaVolumeProvider, sharedProvider opennebula.SharedFilesystemProvider) *ControllerServer {
	if d.operationLocks == nil {
		d.operationLocks = NewOperationLocks()
	}
	if d.controllerLeadership != nil {
		d.controllerLeadership.SetOnStartedLeading(d.reloadLeaderState)
	}
	return &ControllerServer{
		driver:                   d,
		volumeProvider:           vp,
		sharedFilesystemProvider: sharedProvider,
	}
}

func (s *ControllerServer) StartBackgroundWorkers(ctx context.Context) {
	if s == nil || s.driver == nil || strings.TrimSpace(s.driver.nodeID) != "" || s.driver.stickyAttachments == nil {
		return
	}
	if s.driver.maintenanceMode != nil {
		go s.driver.maintenanceMode.Run(ctx)
	}
	go s.driver.stickyAttachments.RunConfigMapSync(ctx)
	go s.runStickyDetachReaper(ctx)
	if enabled, ok := s.driver.PluginConfig.GetBool(config.StuckAttachmentReconcilerEnabledVar); !ok || enabled {
		go NewAttachmentReconciler(s).Run(ctx)
	}
	if s.localDeviceRecoveryEnabled() {
		go s.runLocalDeviceRecovery(ctx)
	}
	if s.nodeHotplugGuardEnabled() && s.driver.hotplugGuard != nil {
		go s.runHotplugGuardCleanup(ctx)
	}
}

func (s *ControllerServer) ValidateVolumeCapabilities(ctx context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	klog.V(1).InfoS("ValidateVolumeCapabilities called", "req", protosanitizer.StripSecrets(req))
	if req.VolumeId == "" {
		klog.V(0).ErrorS(nil, "method", "ValidateVolumeCapabilities", "ValidateVolumeCapabilities called with empty volume ID")
		return nil, status.Error(codes.InvalidArgument, "missing volume ID")
	}

	if len(req.VolumeCapabilities) == 0 {
		klog.V(0).ErrorS(nil, "method", "ValidateVolumeCapabilities", "ValidateVolumeCapabilities called with empty volume capabilities")
		return nil, status.Error(codes.InvalidArgument, "missing volume capabilities")
	}

	if opennebula.IsSharedFilesystemVolumeID(req.VolumeId) {
		if s.sharedFilesystemProvider == nil {
			return nil, status.Error(codes.FailedPrecondition, "shared filesystem provider is not configured")
		}
		if _, err := s.sharedFilesystemProvider.ValidateSharedVolume(ctx, req.VolumeId); err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil, status.FromContextError(err).Err()
			}
			if errors.Is(err, opennebula.ErrVolumeNotFound) || status.Code(err) == codes.NotFound || volumeLookupNotFound(err) {
				klog.V(0).ErrorS(err, "Shared volume not found",
					"method", "ValidateVolumeCapabilities", "volumeID", req.VolumeId)
				return nil, status.Error(codes.NotFound, "volume not found")
			}
			return nil, status.Errorf(codes.Unavailable, "failed to verify shared volume %q: %v", req.VolumeId, err)
		}
	} else {
		volumeID, _, err := s.volumeProvider.VolumeExists(ctx, req.VolumeId)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil, status.FromContextError(err).Err()
			}
			if errors.Is(err, opennebula.ErrVolumeNotFound) || status.Code(err) == codes.NotFound || volumeLookupNotFound(err) {
				klog.V(0).ErrorS(err, "Volume not found",
					"method", "ValidateVolumeCapabilities", "volumeID", req.VolumeId)
				return nil, status.Error(codes.NotFound, "volume not found")
			}
			return nil, status.Errorf(codes.Unavailable, "failed to verify volume %q: %v", req.VolumeId, err)
		}
		if volumeID == -1 {
			klog.V(0).ErrorS(nil, "Volume not found",
				"method", "ValidateVolumeCapabilities", "volumeID", req.VolumeId)
			return nil, status.Error(codes.NotFound, "volume not found")
		}
	}

	if err := validateAccessMode(req.VolumeCapabilities, s.driver.getAllowedDatastoreTypes()); err != nil {
		klog.V(0).ErrorS(err, "Unsupported access mode",
			"method", "ValidateVolumeCapabilities", "volumeID", req.VolumeId, "volumeCapabilities", req.VolumeCapabilities)
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	klog.V(1).InfoS("Volume capabilities validated successfully",
		"method", "ValidateVolumeCapabilities", "volumeID", req.VolumeId, "volumeCapabilities", req.VolumeCapabilities)

	return &csi.ValidateVolumeCapabilitiesResponse{
		Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{
			VolumeCapabilities: req.VolumeCapabilities,
		},
	}, nil
}

func (s *ControllerServer) GetCapacity(ctx context.Context, req *csi.GetCapacityRequest) (*csi.GetCapacityResponse, error) {
	started := time.Now()
	klog.V(1).InfoS("GetCapacity called", "req", protosanitizer.StripSecrets(req))

	selection, err := s.driver.GetDatastoreSelectionConfig(req.GetParameters())
	if err != nil {
		s.driver.metrics.RecordOperation("get_capacity", "unknown", "invalid_argument", time.Since(started))
		klog.V(0).ErrorS(err, "Invalid datastore configuration", "method", "GetCapacity")
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	availableCapacity, err := s.volumeProvider.GetCapacity(ctx, selection)
	if err != nil {
		switch {
		case opennebula.IsDatastoreConfigError(err):
			s.driver.metrics.RecordOperation("get_capacity", "disk", "invalid_argument", time.Since(started))
			return nil, status.Error(codes.InvalidArgument, err.Error())
		case opennebula.IsDatastoreCapacityError(err):
			s.driver.metrics.RecordOperation("get_capacity", "disk", "resource_exhausted", time.Since(started))
			return nil, status.Error(codes.ResourceExhausted, err.Error())
		}
		s.driver.metrics.RecordOperation("get_capacity", "disk", "internal", time.Since(started))
		klog.V(0).ErrorS(err, "Failed to get available capacity", "method", "GetCapacity")
		return nil, status.Error(codes.Internal, "failed to get capacity")
	}

	s.driver.metrics.RecordOperation("get_capacity", "disk", "success", time.Since(started))
	klog.V(1).InfoS("Available capacity retrieved successfully",
		"method", "GetCapacity", "availableCapacity", availableCapacity)
	return &csi.GetCapacityResponse{
		AvailableCapacity: availableCapacity,
	}, nil
}

func controllerNodeLockKey(nodeID string) string {
	return "node:" + nodeID
}

func controllerVolumeLockKey(volumeID string) string {
	return "volume:" + volumeID
}

type hotplugNodeHealth struct {
	KubernetesReady bool
	KubernetesKnown bool
	OpenNebulaReady bool
	OpenNebulaKnown bool
	Unschedulable   bool
	KubernetesErr   error
	OpenNebulaErr   error
}

func (s *ControllerServer) hotplugCooldownState(ctx context.Context, node string) (opennebula.HotplugCooldownState, bool) {
	if !s.nodeHotplugGuardEnabled() {
		return opennebula.HotplugCooldownState{}, false
	}
	if state, ok := s.openNebulaNodeHotplugPauseState(ctx, node); ok {
		if controllerDispatchError(ctx) != nil {
			return state, true
		}
		state = s.driver.hotplugGuard.MarkPaused(state)
		s.persistHotplugStateSnapshot(ctx, state)
		s.driver.metrics.RecordHotplugGuard(strings.TrimSpace(state.Operation), state.Reason, "paused")
		return state, true
	}
	cooldown, ok := s.driver.hotplugGuard.Get(node)
	if !ok {
		return opennebula.HotplugCooldownState{}, false
	}
	cm, err := s.observeCooldowns(ctx)
	health := s.nodeHotplugHealth(ctx, node, cooldown.LastObservedReady)
	if err == nil && s.hotplugGuardStateCleared(cooldown, health) && s.changeCooldown(ctx, cm, node, &cooldown, nil) {
		return opennebula.HotplugCooldownState{}, false
	}
	cooldown.KubernetesReady = health.KubernetesReady
	cooldown.OpenNebulaReady = health.OpenNebulaReady
	cooldown.Unschedulable = health.Unschedulable
	return cooldown, true
}

func (s *ControllerServer) openNebulaNodeHotplugPauseState(ctx context.Context, node string) (opennebula.HotplugCooldownState, bool) {
	if s == nil || s.driver == nil || s.driver.kubeRuntime == nil || s.driver.hotplugGuard == nil || strings.TrimSpace(node) == "" {
		return opennebula.HotplugCooldownState{}, false
	}
	openNebulaNode, err := s.driver.kubeRuntime.OpenNebulaNode(ctx, node)
	if err != nil || openNebulaNode == nil {
		return opennebula.HotplugCooldownState{}, false
	}
	diagnosis := openNebulaNode.Status.Hotplug.Diagnosis
	classification := strings.TrimSpace(diagnosis.Classification)
	if !strings.EqualFold(classification, opennebula.HotplugClassificationStuck) &&
		!strings.EqualFold(strings.TrimSpace(openNebulaNode.Status.DisplayState), "HotplugStuck") {
		return opennebula.HotplugCooldownState{}, false
	}
	health := s.nodeHotplugHealth(ctx, node, false)
	state := opennebula.HotplugCooldownState{
		Node:                 node,
		Operation:            strings.TrimSpace(diagnosis.Operation),
		Volume:               strings.TrimSpace(diagnosis.VolumeHandle),
		Timeout:              loadHotplugDiagnosisConfig(s.driver.PluginConfig).StuckAfter,
		LastObservedAttached: strings.EqualFold(strings.TrimSpace(diagnosis.DiskAttachFlag), "YES"),
		LastObservedReady:    false,
		FailureCount:         1,
		Reason:               "opennebula_hotplug_stuck",
		PauseUntilReady:      true,
		KubernetesReady:      health.KubernetesReady,
		OpenNebulaReady:      false,
		Unschedulable:        health.Unschedulable,
		FirstFailureAt:       time.Now().UTC(),
		LastFailureAt:        time.Now().UTC(),
	}
	if diagnosis.FirstObservedAt != nil {
		state.FirstFailureAt = diagnosis.FirstObservedAt.Time
	}
	if diagnosis.LastObservedAt != nil {
		state.LastFailureAt = diagnosis.LastObservedAt.Time
	}
	if state.Operation == "" {
		state.Operation = "hotplug"
	}
	if state.Volume == "" {
		state.Volume = "unknown"
	}
	return state, true
}

func (s *ControllerServer) hotplugGuardStateCleared(state opennebula.HotplugCooldownState, health hotplugNodeHealth) bool {
	if state.PauseUntilReady {
		return (!s.nodeHotplugGuardRequireKubernetesReady() || health.KubernetesReady) &&
			(!s.nodeHotplugGuardRequireOpenNebulaReady() || health.OpenNebulaReady) &&
			(!s.nodeHotplugGuardTreatUnschedulableAsUnhealthy() || !health.Unschedulable)
	}
	if !state.ExpiresAt.IsZero() && time.Now().UTC().After(state.ExpiresAt) {
		return true
	}
	return health.OpenNebulaReady
}

func (s *ControllerServer) nodeHotplugHealth(ctx context.Context, node string, fallbackOpenNebulaReady bool) hotplugNodeHealth {
	health := hotplugNodeHealth{
		KubernetesReady: !s.nodeHotplugGuardRequireKubernetesReady(),
		OpenNebulaReady: fallbackOpenNebulaReady || !s.nodeHotplugGuardRequireOpenNebulaReady(),
	}
	if s.nodeHotplugGuardRequireKubernetesReady() && s != nil && s.driver != nil && s.driver.kubeRuntime != nil && s.driver.kubeRuntime.enabled {
		kubeHealth, err := s.driver.kubeRuntime.NodeHealth(ctx, node)
		if err != nil {
			health.KubernetesErr = err
		} else {
			health.KubernetesReady = kubeHealth.Ready
			health.Unschedulable = kubeHealth.Unschedulable
			health.KubernetesKnown = true
		}
	}
	if s.nodeHotplugGuardRequireOpenNebulaReady() && s != nil && s.volumeProvider != nil {
		ready, err := s.volumeProvider.NodeReady(ctx, node)
		if err != nil {
			health.OpenNebulaErr = err
		} else {
			health.OpenNebulaReady = ready
			health.OpenNebulaKnown = true
		}
	}
	return health
}

func (s *ControllerServer) hotplugUnhealthyReason(health hotplugNodeHealth) string {
	reasons := make([]string, 0, 2)
	if s.nodeHotplugGuardRequireKubernetesReady() && health.KubernetesKnown && !health.KubernetesReady {
		reasons = append(reasons, "kubernetes_node_not_ready")
	}
	if s.nodeHotplugGuardRequireOpenNebulaReady() && !health.OpenNebulaReady {
		reasons = append(reasons, "opennebula_vm_not_running")
	}
	if s.nodeHotplugGuardTreatUnschedulableAsUnhealthy() && health.Unschedulable {
		reasons = append(reasons, "kubernetes_node_unschedulable")
	}
	if len(reasons) == 0 {
		return "node_unhealthy"
	}
	return strings.Join(reasons, ",")
}

func (s *ControllerServer) hotplugNodeUnhealthy(health hotplugNodeHealth) bool {
	if s.nodeHotplugGuardRequireKubernetesReady() && health.KubernetesKnown && !health.KubernetesReady {
		return true
	}
	if s.nodeHotplugGuardRequireOpenNebulaReady() && !health.OpenNebulaReady {
		return true
	}
	if s.nodeHotplugGuardTreatUnschedulableAsUnhealthy() && health.Unschedulable {
		return true
	}
	return false
}

func (s *ControllerServer) nodeHotplugGuardTreatUnschedulableAsUnhealthy() bool {
	return s != nil &&
		s.driver != nil &&
		s.driver.maintenanceMode != nil &&
		s.driver.maintenanceMode.Active()
}

func (s *ControllerServer) runHotplugGuardCleanup(ctx context.Context) {
	ticker := time.NewTicker(hotplugGuardCleanupInterval)
	defer ticker.Stop()

	s.reconcileHotplugGuardCleanup(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.reconcileHotplugGuardCleanup(ctx)
		}
	}
}

func (s *ControllerServer) reconcileHotplugGuardCleanup(ctx context.Context) {
	if s == nil || s.driver == nil || s.driver.hotplugGuard == nil || !s.nodeHotplugGuardEnabled() {
		return
	}
	ctx, cancel := s.driver.controllerLeadership.bindTerm(ctx)
	defer cancel()
	if controllerDispatchError(ctx) != nil {
		return
	}
	states := s.driver.hotplugGuard.Snapshot()
	cm, err := s.observeCooldowns(ctx)
	if err != nil {
		klog.V(2).InfoS("Skipping hotplug cleanup while persisted state is unavailable", "err", err)
		return
	}
	// Startup and HotplugGuard.Get omit expired entries from the local cache.
	if cm != nil {
		now := time.Now().UTC()
		for node, raw := range cm.Data {
			if _, cached := states[node]; cached || isMaintenanceConfigMapKey(node) {
				continue
			}
			var state opennebula.HotplugCooldownState
			if json.Unmarshal([]byte(raw), &state) == nil && !state.PauseUntilReady && !state.ExpiresAt.IsZero() && now.After(state.ExpiresAt) {
				s.changeCooldown(ctx, cm, node, nil, nil)
			}
		}
	}
	for node, state := range states {
		if controllerDispatchError(ctx) != nil {
			return
		}
		node = strings.TrimSpace(node)
		if node == "" {
			continue
		}
		health := s.nodeHotplugHealth(ctx, node, state.LastObservedReady)
		if health.KubernetesErr != nil || health.OpenNebulaErr != nil {
			klog.V(4).InfoS("Skipping hotplug guard cleanup while node health is unavailable",
				"node", node, "kubernetesErr", health.KubernetesErr, "openNebulaErr", health.OpenNebulaErr)
			continue
		}
		if s.hotplugGuardStateCleared(state, health) {
			if !s.changeCooldown(ctx, cm, node, &state, nil) {
				continue
			}
			klog.V(2).InfoS("Cleared stale hotplug guard state",
				"node", node, "operation", state.Operation, "volumeID", state.Volume,
				"kubernetesReady", health.KubernetesReady, "openNebulaReady", health.OpenNebulaReady,
				"unschedulable", health.Unschedulable)
			continue
		}
		next := state
		next.KubernetesReady = health.KubernetesReady
		next.OpenNebulaReady = health.OpenNebulaReady
		next.Unschedulable = health.Unschedulable
		if next != state {
			s.changeCooldown(ctx, cm, node, &state, &next)
		}
	}
}

func (s *ControllerServer) formatHotplugGuardMessage(state opennebula.HotplugCooldownState) string {
	if state.PauseUntilReady {
		return fmt.Sprintf(
			"node %s hotplug operations are paused after %d unhealthy-node failure(s) during %s of volume %s; waiting for required readiness gates (kubernetesReady=%t openNebulaReady=%t unschedulable=%t lastObservedAttached=%t)",
			state.Node,
			state.FailureCount,
			state.Operation,
			state.Volume,
			state.KubernetesReady,
			state.OpenNebulaReady,
			state.Unschedulable,
			state.LastObservedAttached,
		)
	}
	return fmt.Sprintf(
		"node %s is in hotplug recovery cooldown until %s after timed out %s (last observed attached=%t ready=%t)",
		state.Node,
		state.ExpiresAt.Format(time.RFC3339),
		state.Operation,
		state.LastObservedAttached,
		state.LastObservedReady,
	)
}

func (s *ControllerServer) nodeDeviceDiscoveryTimeout(backend string, sizeBytes int64, hotplugTimeout time.Duration) time.Duration {
	timeoutSeconds, ok := s.driver.PluginConfig.GetInt(config.NodeDeviceDiscoveryTimeoutVar)
	if !ok || timeoutSeconds <= 0 {
		timeoutSeconds = 30
	}

	timeout := time.Duration(timeoutSeconds) * time.Second
	if s.driver != nil && s.driver.adaptiveTimeouts != nil {
		recommendation := s.driver.adaptiveTimeouts.Recommend(opennebula.NormalizeObservationKey("device_resolution", backend, sizeBytes), timeout)
		s.driver.metrics.SetHotplugRecommendation("device_resolution", backend, recommendation.Key.SizeBucket, recommendation.Recommended, recommendation.SampleCount)
		timeout = recommendation.Recommended
	}
	if hotplugTimeout > 0 && hotplugTimeout < timeout {
		return hotplugTimeout
	}
	return timeout
}

func (s *ControllerServer) effectiveHotplugTimeout(operation, backend string, sizeBytes int64, staticFloor time.Duration) time.Duration {
	if s == nil || s.driver == nil || s.driver.adaptiveTimeouts == nil {
		return staticFloor
	}
	recommendation := s.driver.adaptiveTimeouts.Recommend(opennebula.NormalizeObservationKey(operation, backend, sizeBytes), staticFloor)
	s.driver.metrics.SetHotplugRecommendation(operation, backend, recommendation.Key.SizeBucket, recommendation.Recommended, recommendation.SampleCount)
	return recommendation.Recommended
}

func (s *ControllerServer) hotplugQueueEnabled() bool {
	if s == nil || s.driver == nil || s.driver.hotplugQueue == nil {
		return false
	}
	enabled, ok := s.driver.PluginConfig.GetBool(config.HotplugQueueEnabledVar)
	if !ok {
		return true
	}
	return enabled
}

func (s *ControllerServer) withQueuedHotplug(ctx context.Context, node, operation, volume string, priority HotplugQueuePriority, fn func(context.Context) error) error {
	ctx, cancel := s.driver.controllerLeadership.bindTerm(ctx)
	defer cancel()
	if err := controllerDispatchError(ctx); err != nil {
		return err
	}
	if !s.hotplugQueueEnabled() {
		return fn(ctx)
	}
	return s.driver.hotplugQueue.Run(ctx, node, operation, volume, priority, fn)
}

func (s *ControllerServer) validateHotplugQueueRequest(ctx context.Context, node, operation, volume string) HotplugQueueValidation {
	validation := s.evaluateVolumeReconcile(ctx, node, operation, volume).HotplugQueueValidation()
	if validation.Decision == HotplugQueueValidationCompleted {
		validation.Decision = HotplugQueueValidationValid
	}
	if validation.Decision == HotplugQueueValidationPaused &&
		strings.EqualFold(strings.TrimSpace(operation), "detach") &&
		allowsDetachPauseRescue(ctx) &&
		detachPauseCanReturnSuccess(validation.Reason) {
		validation.PauseRescueEligible = true
	}
	return validation
}

func (s *ControllerServer) handleHotplugTimeout(ctx context.Context, node, volume string, params map[string]string, operation, backend string, err error) {
	var timeoutErr *opennebula.HotplugTimeoutError
	if controllerDispatchError(ctx) != nil || !errors.As(err, &timeoutErr) {
		return
	}

	s.driver.metrics.RecordHotplugTimeout(operation, backend, "timeout_exhausted")
	s.driver.metrics.RecordHotplugRecovery(operation, "timeout_exhausted", "observed")
	diagCtx, diagCancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	diagnosis, ok := s.diagnoseAndPersistHotplug(diagCtx, node)
	diagCancel()
	if ok {
		s.driver.metrics.RecordHotplugRecovery(operation, strings.ToLower(diagnosis.Classification), "observed")
		if diagnosis.Classification == opennebula.HotplugClassificationStuck {
			s.recordPVCWarningFromParams(ctx, params, eventReasonHotplugCooldown, diagnosis.Message)
		}
	}
	if !s.nodeHotplugGuardEnabled() {
		return
	}

	health := s.nodeHotplugHealth(ctx, node, timeoutErr.LastObservedReady)
	if controllerDispatchError(ctx) != nil || !s.hotplugNodeUnhealthy(health) {
		return
	}

	state, paused := s.driver.hotplugGuard.MarkUnhealthyFailure(
		node,
		operation,
		volume,
		timeoutErr.Timeout,
		timeoutErr.LastObservedAttached,
		health.OpenNebulaReady,
		health.KubernetesReady,
		health.Unschedulable,
		s.nodeHotplugGuardFailureThreshold(),
		s.hotplugUnhealthyReason(health),
	)
	s.persistHotplugStateSnapshot(ctx, state)
	outcome := "observed"
	if paused {
		outcome = "paused"
	}
	s.driver.metrics.RecordHotplugGuard(operation, state.Reason, outcome)
	s.driver.metrics.RecordHotplugRecovery(operation, state.Reason, outcome)
	message := fmt.Sprintf(
		"node %s recorded unhealthy hotplug failure %d/%d after %s timeout %s (kubernetesReady=%t openNebulaReady=%t unschedulable=%t attached=%t)",
		node,
		state.FailureCount,
		s.nodeHotplugGuardFailureThreshold(),
		operation,
		timeoutErr.Timeout,
		state.KubernetesReady,
		state.OpenNebulaReady,
		state.Unschedulable,
		timeoutErr.LastObservedAttached,
	)
	if paused {
		message = s.formatHotplugGuardMessage(state)
	}
	s.recordPVCWarningFromParams(ctx, params, eventReasonHotplugCooldown, message)
}

func (s *ControllerServer) persistHotplugStateSnapshot(ctx context.Context, state opennebula.HotplugCooldownState) {
	if s.driver == nil || s.driver.kubeRuntime == nil || controllerDispatchError(ctx) != nil {
		return
	}
	payload, err := json.Marshal(state)
	if err != nil {
		klog.V(2).InfoS("Failed to marshal hotplug cooldown snapshot", "node", state.Node, "err", err)
		return
	}
	if err := s.driver.kubeRuntime.UpsertConfigMapData(ctx, namespaceFromServiceAccount(), hotplugStateConfigMapName, map[string]string{
		state.Node: string(payload),
	}); err != nil {
		klog.V(2).InfoS("Failed to persist hotplug cooldown snapshot", "node", state.Node, "err", err)
	}
}

func (s *ControllerServer) observeCooldowns(ctx context.Context) (*corev1.ConfigMap, error) {
	runtime := s.driver.kubeRuntime
	if runtime == nil || !runtime.enabled {
		return nil, nil
	}
	cm, err := runtime.GetConfigMap(ctx, namespaceFromServiceAccount(), hotplugStateConfigMapName)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	return cm, err
}

// A nil expected state requires an empty cache slot. A nil next state removes
// the entry. Never hold the guard mutex across a Kubernetes API call.
func (s *ControllerServer) changeCooldown(ctx context.Context, cm *corev1.ConfigMap, node string, expected, next *opennebula.HotplugCooldownState) bool {
	guard := s.driver.hotplugGuard
	matchesLocked := func() bool {
		state, ok := guard.states[node]
		if expected == nil {
			return !ok
		}
		return ok && state == *expected
	}
	stillCurrent := func() bool {
		guard.mu.Lock()
		defer guard.mu.Unlock()
		return matchesLocked()
	}
	if isMaintenanceConfigMapKey(node) || controllerDispatchError(ctx) != nil || !stillCurrent() {
		return false
	}
	if cm != nil {
		if raw, exists := cm.Data[node]; exists {
			if expected != nil {
				var stored opennebula.HotplugCooldownState
				if json.Unmarshal([]byte(raw), &stored) != nil {
					return false
				}
				stored.Node = node
				if stored != *expected {
					return false
				}
			}
			var replacement *string
			if next != nil {
				payload, err := json.Marshal(next)
				if err != nil {
					return false
				}
				value := string(payload)
				replacement = &value
			}
			changed, err := s.driver.kubeRuntime.changeConfigMapKeyIfCurrent(ctx, cm, node, raw, replacement, stillCurrent)
			if err != nil {
				klog.V(2).InfoS("Failed to update hotplug cooldown snapshot", "node", node, "err", err)
			}
			if !changed || err != nil {
				return false
			}
		}
	}
	guard.mu.Lock()
	defer guard.mu.Unlock()
	if controllerDispatchError(ctx) != nil || !matchesLocked() {
		return false
	}
	if next == nil {
		delete(guard.states, node)
	} else {
		guard.states[node] = *next
	}
	return true
}

func (s *ControllerServer) clearHotplugGuardState(ctx context.Context, node string) {
	if s == nil || s.driver == nil || s.driver.hotplugGuard == nil || strings.TrimSpace(node) == "" {
		return
	}
	state, ok := s.driver.hotplugGuard.Snapshot()[node]
	if !ok || state.PauseUntilReady {
		return
	}
	if cm, err := s.observeCooldowns(ctx); err == nil {
		s.changeCooldown(ctx, cm, node, &state, nil)
	}
}

func (s *ControllerServer) testConnectivity() {
	endpoint, _ := s.driver.PluginConfig.GetString(config.OpenNebulaRPCEndpointVar)
	credentials, ok := s.driver.PluginConfig.GetString(config.OpenNebulaCredentialsVar)
	if !ok {
		klog.V(0).ErrorS(nil, "Missing OpenNebula credentials", "method", "testConnectivity")
	}
	oneConfig := opennebula.OpenNebulaConfig{
		Endpoint:    endpoint,
		Credentials: credentials,
	}
	client := opennebula.NewClient(oneConfig)
	if err := client.Probe(context.TODO()); err != nil {
		klog.V(0).ErrorS(err, "Failed to connect to OpenNebula",
			"method", "testConnectivity", "endpoint", endpoint)
	}
	klog.V(3).InfoS("Successfully connected to OpenNebula",
		"method", "testConnectivity", "endpoint", endpoint)
}

func volumeLookupNotFound(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, opennebula.ErrVolumeNotFound) {
		return true
	}
	message := strings.ToLower(strings.TrimSpace(err.Error()))
	return strings.Contains(message, "not found") || strings.Contains(message, "does not exist")
}

func (s *ControllerServer) recordPVCEventFromParams(ctx context.Context, params map[string]string, reason, message string) {
	if s == nil || s.driver == nil || s.driver.kubeRuntime == nil {
		return
	}
	if uid := types.UID(params[paramPVCUID]); uid != "" {
		s.driver.kubeRuntime.EmitPVCEvent(ctx, params[paramPVCNamespace], params[paramPVCName], reason, message, uid)
		return
	}
	s.driver.kubeRuntime.EmitPVCEvent(ctx, params[paramPVCNamespace], params[paramPVCName], reason, message)
}

func (s *ControllerServer) recordPVCWarningFromParams(ctx context.Context, params map[string]string, reason, message string) {
	if s == nil || s.driver == nil || s.driver.kubeRuntime == nil {
		return
	}
	if uid := types.UID(params[paramPVCUID]); uid != "" {
		s.driver.kubeRuntime.EmitWarningEventOnPVC(ctx, params[paramPVCNamespace], params[paramPVCName], reason, message, uid)
		return
	}
	s.driver.kubeRuntime.EmitWarningEventOnPVC(ctx, params[paramPVCNamespace], params[paramPVCName], reason, message)
}

func (s *ControllerServer) maintenanceBlocksPublish(ctx context.Context, req *csi.ControllerPublishVolumeRequest) (bool, string) {
	if s == nil || s.driver == nil || s.driver.maintenanceMode == nil || !s.driver.maintenanceMode.Active() {
		return false, ""
	}
	if req == nil || s.driver.kubeRuntime == nil || !s.driver.kubeRuntime.enabled {
		return false, ""
	}
	runtimeCtx, err := s.driver.kubeRuntime.ResolveVolumeRuntimeContext(ctx, req.VolumeId)
	if err != nil || !runtimeContextEligibleForMaintenance(runtimeCtx, req.VolumeId) {
		return false, ""
	}
	lastNode := maintenanceLastNodeForVolume(ctx, s.driver, runtimeCtx, req.VolumeId)
	if strings.TrimSpace(lastNode) == "" || strings.TrimSpace(lastNode) == strings.TrimSpace(req.NodeId) {
		return false, ""
	}
	return true, maintenanceModeError(req.VolumeId, req.NodeId, lastNode).Error()
}

func (s *ControllerServer) recordPVCEventFromRuntimeContext(ctx context.Context, runtimeCtx *VolumeRuntimeContext, reason, message string) {
	if s == nil || s.driver == nil || runtimeCtx == nil {
		return
	}
	s.driver.kubeRuntime.EmitPVCEvent(ctx, runtimeCtx.PVCNamespace, runtimeCtx.PVCName, reason, message, runtimeCtx.PVCUID)
}

func (s *ControllerServer) recordPVCWarningFromRuntimeContext(ctx context.Context, runtimeCtx *VolumeRuntimeContext, reason, message string) {
	if s == nil || s.driver == nil || runtimeCtx == nil {
		return
	}
	s.driver.kubeRuntime.EmitWarningEventOnPVC(ctx, runtimeCtx.PVCNamespace, runtimeCtx.PVCName, reason, message, runtimeCtx.PVCUID)
}

func (s *ControllerServer) recordPVCEventFromStickyState(ctx context.Context, state StickyAttachmentState, reason, message string) {
	s.recordPVCEventFromRuntimeContext(ctx, state.pvcEventContext(), reason, message)
}

func (s *ControllerServer) localRestartOptimizationEnabled() bool {
	if s == nil || s.driver == nil {
		return false
	}
	enabled, ok := s.driver.PluginConfig.GetBool(config.LocalRestartOptimizationEnabledVar)
	return !ok || enabled
}

func (s *ControllerServer) localRestartRequireNodeReady() bool {
	if s == nil || s.driver == nil {
		return true
	}
	enabled, ok := s.driver.PluginConfig.GetBool(config.LocalRestartRequireNodeReadyVar)
	return !ok || enabled
}

func (s *ControllerServer) nodeHotplugGuardEnabled() bool {
	if s == nil || s.driver == nil {
		return true
	}
	enabled, ok := s.driver.PluginConfig.GetBool(config.NodeHotplugGuardEnabledVar)
	return !ok || enabled
}

func (s *ControllerServer) nodeHotplugGuardFailureThreshold() int {
	if s == nil || s.driver == nil {
		return 2
	}
	threshold, ok := s.driver.PluginConfig.GetInt(config.NodeHotplugGuardFailureThresholdVar)
	if !ok || threshold <= 0 {
		return 2
	}
	return threshold
}

func (s *ControllerServer) nodeHotplugGuardRequireKubernetesReady() bool {
	if s == nil || s.driver == nil {
		return true
	}
	enabled, ok := s.driver.PluginConfig.GetBool(config.NodeHotplugGuardRequireKubernetesReadyVar)
	return !ok || enabled
}

func (s *ControllerServer) nodeHotplugGuardRequireOpenNebulaReady() bool {
	if s == nil || s.driver == nil {
		return true
	}
	enabled, ok := s.driver.PluginConfig.GetBool(config.NodeHotplugGuardRequireOpenNebulaReadyVar)
	return !ok || enabled
}

func (s *ControllerServer) effectiveDetachGraceSeconds(runtimeCtx *VolumeRuntimeContext) int {
	defaultGrace, ok := s.driver.PluginConfig.GetInt(config.LocalRestartDetachGraceSecondsVar)
	if !ok || defaultGrace <= 0 {
		defaultGrace = 90
	}
	maxGrace, ok := s.driver.PluginConfig.GetInt(config.LocalRestartDetachGraceMaxSecondsVar)
	if !ok || maxGrace <= 0 {
		maxGrace = 300
	}
	grace := defaultGrace
	if runtimeCtx != nil && runtimeCtx.DetachGraceHint > 0 {
		grace = runtimeCtx.DetachGraceHint
	}
	if grace < 30 {
		grace = 30
	}
	if grace > maxGrace {
		grace = maxGrace
	}
	return grace
}

func hasSingleWriterAccessMode(modes []corev1.PersistentVolumeAccessMode) bool {
	if len(modes) == 0 {
		return false
	}
	for _, mode := range modes {
		switch mode {
		case corev1.ReadWriteMany, corev1.ReadOnlyMany:
			return false
		}
	}
	for _, mode := range modes {
		if mode == corev1.ReadWriteOnce || mode == corev1.ReadWriteOncePod {
			return true
		}
	}
	return false
}
