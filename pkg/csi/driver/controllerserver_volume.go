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
	"errors"
	"fmt"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/kubernetes-csi/csi-lib-utils/protosanitizer"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"strconv"
	"strings"
	"time"
)

func provisioningConflictStatus(err error) error {
	klog.V(0).ErrorS(err, "Provider evidence blocked volume provisioning", "method", "CreateVolume")
	if errors.Is(err, opennebula.ErrConflictingAttachmentEvidence) {
		return status.Error(codes.Unavailable, "provider storage evidence conflicts; retry after provider reconciliation")
	}
	if errors.Is(err, opennebula.ErrCloneTargetCollision) {
		return status.Error(codes.AlreadyExists, "the existing CephFS target is bound to a different source")
	}
	if errors.Is(err, opennebula.ErrCloneConflict) {
		return status.Error(codes.AlreadyExists, "the existing image does not match the requested clone")
	}
	return status.Error(codes.Internal, "could not verify provider storage evidence")
}

func cephFSProvisioningUnavailable(err error) error {
	klog.ErrorS(err, "CephFS provisioning authority could not be verified", "method", "CreateVolume")
	if errors.Is(err, errCephFSProvisioningClaimUnavailable) {
		return errCephFSProvisioningClaimUnavailable
	}
	return status.Error(codes.Unavailable, "CephFS provisioning authority could not be verified; retry provisioning")
}

func validationClaimStatus(err error) error {
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.FailedPrecondition, err.Error())
}

func (s *ControllerServer) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	started := time.Now()
	backend := "unknown"
	klog.V(1).InfoS("CreateVolume called", "req", protosanitizer.StripSecrets(req))

	name := req.GetName()
	if name == "" {
		s.driver.metrics.RecordOperation("create_volume", backend, "invalid_argument", time.Since(started))
		klog.V(0).ErrorS(nil, "method", "CreateVolume", "CreateVolume called with empty volume name")
		return nil, status.Error(codes.InvalidArgument, "missing volume name")
	}

	volumeCapabilities := req.GetVolumeCapabilities()
	if len(volumeCapabilities) == 0 {
		s.driver.metrics.RecordOperation("create_volume", backend, "invalid_argument", time.Since(started))
		klog.V(0).ErrorS(nil, "method", "CreateVolume", "CreateVolume called with empty or nil volume capabilities")
		return nil, status.Error(codes.InvalidArgument, "missing volume capabilities")
	}

	requiredBytes, limitBytes := req.GetCapacityRange().GetRequiredBytes(), req.GetCapacityRange().GetLimitBytes()
	if requiredBytes < 0 || limitBytes < 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid volume capacity range")
	}
	if limitBytes > 0 && requiredBytes > limitBytes {
		return nil, status.Error(codes.OutOfRange, "required capacity exceeds the requested limit")
	}

	rawParams := req.GetParameters()
	requestedPVCUUID := strings.TrimSpace(rawParams[paramPVCUID])
	eventClaimUID, _ := provisioningPVCUID(name, rawParams)
	emitProvisioningEvent := func(eventType, reason, message string) {
		if eventClaimUID != "" {
			s.driver.kubeRuntime.emitPVCEvent(ctx, rawParams[paramPVCNamespace], rawParams[paramPVCName],
				eventType, reason, message, types.UID(eventClaimUID))
		}
	}
	claim, err := s.driver.kubeRuntime.readProvisioningValidationClaim(ctx, rawParams)
	if err != nil {
		return nil, validationClaimStatus(err)
	}
	claimAuthority, err := s.driver.kubeRuntime.validationClaimDatastore(ctx, name, rawParams, claim)
	if err != nil {
		return nil, validationClaimStatus(err)
	}
	if claimAuthority != nil {
		eventClaimUID = claimAuthority.claimUID
	}
	if claimAuthority != nil && req.GetVolumeContentSource() != nil {
		return nil, status.Error(codes.FailedPrecondition, "validation claims do not support volume content sources")
	}
	cephFSValidationHeld := possibleCephFSValidationClaim(claim, false)
	if cephFSValidationHeld && storageClassRequestsSharedFilesystem(rawParams) {
		return nil, status.Error(codes.FailedPrecondition, opennebula.ErrCephFSInventoryValidationDisabled.Error())
	}
	selection, err := s.driver.datastoreSelectionConfig(rawParams, claimAuthority != nil)
	if err != nil {
		s.driver.metrics.RecordOperation("create_volume", backend, "invalid_argument", time.Since(started))
		emitProvisioningEvent(corev1.EventTypeWarning, eventReasonDatastoreRejected, err.Error())
		klog.V(0).ErrorS(err, "Invalid datastore configuration", "method", "CreateVolume", "params", rawParams)
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	selection, topologyErr := s.applyCreateVolumeTopology(ctx, selection, name, rawParams, req.GetAccessibilityRequirements())
	if errors.Is(topologyErr, errSelectedClaimIncarnation) {
		s.driver.metrics.RecordOperation("create_volume", backend, "unavailable", time.Since(started))
		return nil, status.Error(codes.Unavailable, topologyErr.Error())
	}

	if err := validateAccessMode(volumeCapabilities, selection.AllowedTypes); err != nil {
		s.driver.metrics.RecordOperation("create_volume", backend, "invalid_argument", time.Since(started))
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	candidateSelection := selection
	if topologyErr != nil {
		candidateSelection.RequiredSystemDatastores = nil
	}
	candidates, err := s.volumeProvider.ResolveProvisioningDatastores(ctx, candidateSelection)
	if err != nil {
		if topologyErr != nil {
			return nil, status.Error(codes.Unavailable, topologyErr.Error())
		}
		if errors.Is(err, opennebula.ErrConflictingAttachmentEvidence) {
			// Ambiguous datastore identity is refused without mutation and may
			// clear once the provider pool is consistent again.
			s.driver.metrics.RecordOperation("create_volume", backend, "unavailable", time.Since(started))
			return nil, provisioningConflictStatus(err)
		}
		if opennebula.IsDatastoreTopologyError(err) {
			s.driver.metrics.RecordOperation("create_volume", backend, "resource_exhausted", time.Since(started))
			emitProvisioningEvent(corev1.EventTypeWarning, eventReasonDatastoreRejected, err.Error())
			klog.V(0).ErrorS(err, "No datastore candidates match selected topology", "method", "CreateVolume", "params", rawParams)
			return nil, status.Error(codes.ResourceExhausted, err.Error())
		}
		s.driver.metrics.RecordOperation("create_volume", backend, "invalid_argument", time.Since(started))
		emitProvisioningEvent(corev1.EventTypeWarning, eventReasonDatastoreRejected, err.Error())
		klog.V(0).ErrorS(err, "Invalid datastore candidates", "method", "CreateVolume", "params", rawParams)
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if claimAuthority != nil {
		if len(candidates) == 0 {
			return nil, status.Error(codes.FailedPrecondition, "validation claim has no verified datastore candidate")
		}
		for _, candidate := range candidates {
			if candidate.ID != claimAuthority.datastoreID {
				return nil, status.Error(codes.FailedPrecondition, "selected datastore differs from validation claim expectation")
			}
			if strings.EqualFold(candidate.Backend, "cephfs") {
				return nil, status.Error(codes.FailedPrecondition, opennebula.ErrCephFSInventoryValidationDisabled.Error())
			}
		}
		selection.ValidationClaimUID = claimAuthority.claimUID
		authorize := selection.Authorize
		selection.Authorize = func(ctx context.Context, ids ...int) error {
			if len(ids) != 1 || ids[0] != claimAuthority.datastoreID {
				return status.Error(codes.FailedPrecondition, "selected datastore differs from validation claim expectation")
			}
			id := ids[0]
			if authorize != nil {
				if err := authorize(ctx, id); err != nil {
					return validationInventoryReadStatus(fmt.Errorf("inventory denied validation datastore %d: %w", id, err))
				}
			}
			claim, err := s.driver.kubeRuntime.readProvisioningValidationClaim(ctx, rawParams)
			if err != nil {
				return validationClaimStatus(err)
			}
			current, err := s.driver.kubeRuntime.validationClaimDatastore(ctx, name, rawParams, claim)
			if err != nil {
				return validationClaimStatus(err)
			}
			if current == nil || *current != *claimAuthority {
				return status.Error(codes.FailedPrecondition, "validation claim identity or authorized datastore changed")
			}
			return nil
		}
	}

	checkDiskResponse := func(expected *opennebula.Datastore, imageID, cloneSourceID *int) (opennebula.Datastore, int64, error) {
		if imageID == nil || *imageID < 0 {
			return opennebula.Datastore{}, 0, status.Error(codes.Unavailable, "disk response has no verified image identity")
		}
		if claimAuthority != nil && (expected == nil || expected.ID != claimAuthority.datastoreID) {
			return opennebula.Datastore{}, 0, status.Error(codes.FailedPrecondition, "selected datastore differs from validation claim expectation")
		}
		inspection := selection
		inspection.RequiredBytes = requiredBytes
		datastore, capacity, err := s.volumeProvider.InspectDiskForResponse(ctx, name, *imageID, expected, cloneSourceID, inspection)
		if err != nil {
			switch status.Code(err) {
			case codes.Unavailable:
				s.driver.metrics.RecordOperation("create_volume", backend, "unavailable", time.Since(started))
			case codes.AlreadyExists:
				s.driver.metrics.RecordOperation("create_volume", backend, "already_exists", time.Since(started))
			}
			return datastore, 0, err
		}
		if expected == nil && !opennebula.DatastoreSatisfiesRequiredSystemDatastores(datastore, selection.RequiredSystemDatastores) {
			return datastore, 0, status.Error(codes.Unavailable, "existing disk datastore is unverified for the required system datastores")
		}
		if err := selection.CheckSelectedTopology(ctx); err != nil {
			s.driver.metrics.RecordOperation("create_volume", backend, "unavailable", time.Since(started))
			return datastore, 0, err
		}
		if claimAuthority != nil {
			if err := selection.Authorize(ctx, datastore.ID); err != nil {
				return datastore, 0, err
			}
		}
		return datastore, capacity, nil
	}

	accessMode := volumeCapabilities[0].GetAccessMode()
	if accessMode == nil {
		s.driver.metrics.RecordOperation("create_volume", backend, "invalid_argument", time.Since(started))
		klog.V(0).ErrorS(nil, "method", "CreateVolume", "CreateVolume called with empty access mode")
		return nil, status.Error(codes.InvalidArgument, "missing access mode")
	}

	volumeAccessModel, err := resolveVolumeAccessModel(volumeCapabilities[0], selection.AllowedTypes, rawParams, candidates)
	if err != nil {
		s.driver.metrics.RecordOperation("create_volume", backend, "invalid_argument", time.Since(started))
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if topologyErr != nil && volumeAccessModel != opennebula.VolumeAccessModelSharedFS {
		if errors.Is(topologyErr, errUnsatisfiableCSIRequisite) {
			s.driver.metrics.RecordOperation("create_volume", backend, "resource_exhausted", time.Since(started))
			return nil, status.Error(codes.ResourceExhausted, topologyErr.Error())
		}
		return nil, status.Error(codes.Unavailable, topologyErr.Error())
	}

	response := &csi.CreateVolumeResponse{
		Volume: &csi.Volume{
			VolumeId:      name,
			CapacityBytes: requiredBytes,
		},
	}

	volumeContext := buildVolumeContext(rawParams)
	params := filterProvisioningParams(rawParams)
	fsType := getRequestedFSType(rawParams, volumeCapabilities[0])
	immutableVolume := accessMode.Mode == csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY
	contentSource := req.GetVolumeContentSource()

	response.Volume.VolumeContext = volumeContext

	persistPlacement := func(volumeID string, report PlacementReport) {
		if eventClaimUID == "" {
			return
		}
		claim := corev1.ObjectReference{
			Namespace: rawParams[paramPVCNamespace], Name: rawParams[paramPVCName], UID: types.UID(eventClaimUID),
		}
		s.driver.kubeRuntime.annotateProvisionedPVAsync(ctx, rawParams[paramPVName], s.driver.name, volumeID, claim, report)
	}
	reportSelection := func(volumeID, backend string, datastore opennebula.Datastore, reused, fallback bool, attempts []int, cloneMessage string) {
		policy := ""
		if !reused {
			policy = string(selection.Policy)
		}
		setVolumeContextPlacement(response.Volume, backend, datastore.ID, datastore.Name, policy)
		report := PlacementReport{Backend: backend, DatastoreID: &datastore.ID, DatastoreName: datastore.Name}
		if reused {
			persistPlacement(volumeID, report)
			return
		}
		s.driver.metrics.RecordDatastoreSelection(policy, datastore.Backend, datastore.ID, "selected")
		s.driver.metrics.SetDatastoreCapacity(datastore.Backend, datastore.ID, datastore.FreeBytes, datastore.TotalBytes)
		compatibilityAware := s.driver.featureGates.CompatibilityAwareSelection
		report.SelectionPolicy = policy
		report.FallbackUsed = &fallback
		report.CompatibilityAwareSelection = &compatibilityAware
		persistPlacement(volumeID, report)
		if eventClaimUID == "" {
			return
		}
		claimUID := types.UID(eventClaimUID)
		namespace, claimName := rawParams[paramPVCNamespace], rawParams[paramPVCName]
		go func() {
			eventCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			emit := func(reason, message string) {
				s.driver.kubeRuntime.EmitPVCEvent(eventCtx, namespace, claimName, reason, message, claimUID)
			}
			if cloneMessage != "" {
				emit(eventReasonCloneCreated, cloneMessage)
			}
			if fallback {
				emit(eventReasonDatastoreFallback, fmt.Sprintf("fallback selected datastore %d after attempts %v", datastore.ID, attempts))
			}
			emit(eventReasonDatastoreSelected, fmt.Sprintf("selected %s datastore %d (%s) with policy %s", datastore.Backend, datastore.ID, datastore.Name, policy))
		}()
	}

	if volumeAccessModel == opennebula.VolumeAccessModelSharedFS {
		sharedSize := requiredBytes
		if sharedSize == 0 {
			sharedSize = DefaultVolumeSizeBytes
			if limitBytes > 0 {
				sharedSize = min(sharedSize, limitBytes)
			}
		}
		selection.RequiredBytes = requiredBytes
		selection.LimitBytes = limitBytes
		if cephFSValidationHeld {
			return nil, status.Error(codes.FailedPrecondition, opennebula.ErrCephFSInventoryValidationDisabled.Error())
		}
		if s.sharedFilesystemProvider == nil {
			s.driver.metrics.RecordOperation("create_volume", "cephfs", "failed_precondition", time.Since(started))
			return nil, status.Error(codes.FailedPrecondition, "shared filesystem provider is not configured")
		}
		backend = "cephfs"
		checkClaim, claimUID, err := s.sharedProvisioningClaimCheck(ctx, name, rawParams)
		if err != nil {
			return nil, err
		}
		selection.RecheckProvisioningClaim = checkClaim
		if claimUID != "" {
			eventClaimUID = claimUID
		}

		if contentSource != nil {
			var (
				result   *opennebula.SharedVolumeCreateResult
				cloneErr error
			)
			switch source := contentSource.Type.(type) {
			case *csi.VolumeContentSource_Volume:
				if !s.driver.featureGates.CephFSClones {
					s.driver.metrics.RecordOperation("create_volume", backend, "unimplemented", time.Since(started))
					return nil, status.Error(codes.Unimplemented, "CephFS volume cloning is disabled by feature gate")
				}
				result, cloneErr = s.sharedFilesystemProvider.CloneSharedVolume(ctx, opennebula.SharedVolumeCloneRequest{
					Name:           name,
					SizeBytes:      sharedSize,
					Selection:      selection,
					Parameters:     rawParams,
					Secrets:        req.GetSecrets(),
					SourceVolumeID: source.Volume.GetVolumeId(),
				})
			case *csi.VolumeContentSource_Snapshot:
				if !opennebula.IsSharedFilesystemSnapshotID(source.Snapshot.GetSnapshotId()) {
					s.driver.metrics.RecordOperation("create_volume", backend, "invalid_argument", time.Since(started))
					return nil, status.Error(codes.InvalidArgument, "shared filesystem restore requires a CephFS snapshot source")
				}
				if !s.driver.featureGates.CephFSSnapshots || !s.driver.featureGates.CephFSClones {
					s.driver.metrics.RecordOperation("create_volume", backend, "unimplemented", time.Since(started))
					return nil, status.Error(codes.Unimplemented, "CephFS snapshot restore is disabled by feature gate")
				}
				result, cloneErr = s.sharedFilesystemProvider.CloneSharedVolume(ctx, opennebula.SharedVolumeCloneRequest{
					Name:             name,
					SizeBytes:        sharedSize,
					Selection:        selection,
					Parameters:       rawParams,
					Secrets:          req.GetSecrets(),
					SourceSnapshotID: source.Snapshot.GetSnapshotId(),
				})
			default:
				s.driver.metrics.RecordOperation("create_volume", backend, "invalid_argument", time.Since(started))
				return nil, status.Error(codes.InvalidArgument, "unsupported shared filesystem content source")
			}

			if cloneErr != nil {
				switch {
				case status.Code(cloneErr) == codes.Unavailable:
					return nil, cephFSProvisioningUnavailable(cloneErr)
				case status.Code(cloneErr) == codes.OutOfRange:
					s.driver.metrics.RecordOperation("create_volume", backend, "out_of_range", time.Since(started))
					return nil, status.Error(codes.OutOfRange, "the CephFS subvolume cannot satisfy the requested capacity range")
				case status.Code(cloneErr) == codes.AlreadyExists:
					s.driver.metrics.RecordOperation("create_volume", backend, "already_exists", time.Since(started))
					return nil, status.Error(codes.AlreadyExists, "the existing CephFS subvolume cannot satisfy the requested capacity")
				case errors.Is(cloneErr, opennebula.ErrConflictingAttachmentEvidence):
					s.driver.metrics.RecordOperation("create_volume", backend, "unavailable", time.Since(started))
					return nil, provisioningConflictStatus(cloneErr)
				case errors.Is(cloneErr, opennebula.ErrCloneTargetCollision):
					s.driver.metrics.RecordOperation("create_volume", backend, "already_exists", time.Since(started))
					return nil, provisioningConflictStatus(cloneErr)
				case opennebula.IsDatastoreTopologyError(cloneErr):
					s.driver.metrics.RecordOperation("create_volume", backend, "resource_exhausted", time.Since(started))
					return nil, status.Error(codes.ResourceExhausted, cloneErr.Error())
				case opennebula.IsDatastoreConfigError(cloneErr):
					s.driver.metrics.RecordOperation("create_volume", backend, "invalid_argument", time.Since(started))
					klog.V(0).ErrorS(cloneErr, "CephFS clone datastore configuration rejected", "method", "CreateVolume")
					return nil, status.Error(codes.InvalidArgument, "verify that the CephFS content source and destination use valid datastores")
				case opennebula.IsDatastoreCapacityError(cloneErr):
					s.driver.metrics.RecordOperation("create_volume", backend, "resource_exhausted", time.Since(started))
					return nil, status.Error(codes.ResourceExhausted, cloneErr.Error())
				}
				s.driver.metrics.RecordOperation("create_volume", backend, "internal", time.Since(started))
				return nil, status.Error(codes.Internal, "failed to clone shared filesystem volume")
			}

			response.Volume.VolumeId = result.VolumeID
			response.Volume.CapacityBytes = result.CapacityBytes
			ensureVolumeContextUUID(response.Volume, requestedPVCUUID)
			response.Volume.ContentSource = contentSource
			if err := selection.CheckProvisioningClaim(ctx); err != nil {
				return nil, err
			}
			reportSelection(result.VolumeID, result.Metadata.Backend, result.Datastore, result.Reused, result.FallbackUsed, result.AttemptedDatastoreIDs,
				fmt.Sprintf("created CephFS clone in datastore %d from content source", result.Datastore.ID))
			s.driver.metrics.RecordOperation("create_volume", backend, "success", time.Since(started))
			return response, nil
		}

		result, sharedErr := s.sharedFilesystemProvider.CreateSharedVolume(ctx, opennebula.SharedVolumeRequest{
			Name:       name,
			SizeBytes:  sharedSize,
			Selection:  selection,
			Parameters: rawParams,
			Secrets:    req.GetSecrets(),
		})
		if sharedErr != nil {
			switch {
			case status.Code(sharedErr) == codes.Unavailable:
				return nil, cephFSProvisioningUnavailable(sharedErr)
			case status.Code(sharedErr) == codes.OutOfRange:
				s.driver.metrics.RecordOperation("create_volume", backend, "out_of_range", time.Since(started))
				return nil, status.Error(codes.OutOfRange, "the CephFS subvolume cannot satisfy the requested capacity range")
			case status.Code(sharedErr) == codes.AlreadyExists:
				s.driver.metrics.RecordOperation("create_volume", backend, "already_exists", time.Since(started))
				return nil, sharedErr
			case errors.Is(sharedErr, opennebula.ErrConflictingAttachmentEvidence):
				s.driver.metrics.RecordOperation("create_volume", backend, "unavailable", time.Since(started))
				return nil, provisioningConflictStatus(sharedErr)
			case opennebula.IsDatastoreTopologyError(sharedErr):
				s.driver.metrics.RecordOperation("create_volume", backend, "resource_exhausted", time.Since(started))
				emitProvisioningEvent(corev1.EventTypeWarning, eventReasonDatastoreRejected, sharedErr.Error())
				return nil, status.Error(codes.ResourceExhausted, sharedErr.Error())
			case opennebula.IsDatastoreConfigError(sharedErr):
				s.driver.metrics.RecordOperation("create_volume", backend, "invalid_argument", time.Since(started))
				emitProvisioningEvent(corev1.EventTypeWarning, eventReasonDatastoreRejected, sharedErr.Error())
				return nil, status.Error(codes.InvalidArgument, sharedErr.Error())
			case opennebula.IsDatastoreCapacityError(sharedErr):
				s.driver.metrics.RecordOperation("create_volume", backend, "resource_exhausted", time.Since(started))
				return nil, status.Error(codes.ResourceExhausted, sharedErr.Error())
			}
			s.driver.metrics.RecordOperation("create_volume", backend, "internal", time.Since(started))
			klog.V(0).ErrorS(sharedErr, "Failed to create shared filesystem volume",
				"method", "CreateVolume", "volumeName", name, "requiredBytes", requiredBytes,
				"policy", selection.Policy, "datastores", selection.Identifiers)
			return nil, status.Error(codes.Internal, "failed to create volume")
		}

		response.Volume.VolumeId = result.VolumeID
		response.Volume.CapacityBytes = result.CapacityBytes
		ensureVolumeContextUUID(response.Volume, requestedPVCUUID)
		if err := selection.CheckProvisioningClaim(ctx); err != nil {
			return nil, err
		}
		reportSelection(result.VolumeID, result.Metadata.Backend, result.Datastore, result.Reused, result.FallbackUsed, result.AttemptedDatastoreIDs, "")
		klog.V(1).InfoS("Shared filesystem volume created successfully",
			"method", "CreateVolume", "volumeName", name, "requiredBytes", requiredBytes,
			"policy", selection.Policy, "datastores", selection.Identifiers,
			"selectedDatastoreID", result.Datastore.ID, "selectedDatastoreName", result.Datastore.Name,
			"backend", result.Metadata.Backend, "mode", result.Metadata.Mode)
		s.driver.metrics.RecordOperation("create_volume", backend, "success", time.Since(started))
		return response, nil
	}
	backend = "disk"
	if rawDiscard, present := params["discard"]; present {
		discard, discardErr := opennebula.ValidateDiscardParam(rawDiscard)
		if discardErr != nil {
			s.driver.metrics.RecordOperation("create_volume", backend, "invalid_argument", time.Since(started))
			return nil, status.Error(codes.InvalidArgument, discardErr.Error())
		}
		if discard != "" {
			params["discard"] = discard
			volumeContext["discard"] = discard
		} else {
			delete(params, "discard")
			delete(volumeContext, "discard")
		}
	}
	effectiveDevPrefix, devPrefixErr := opennebula.ValidateDevPrefix(params["devPrefix"])
	if devPrefixErr != nil {
		s.driver.metrics.RecordOperation("create_volume", backend, "invalid_argument", time.Since(started))
		return nil, status.Error(codes.InvalidArgument, devPrefixErr.Error())
	}
	requestedDevPrefix := effectiveDevPrefix
	if effectiveDevPrefix == "" {
		if configured, ok := s.driver.PluginConfig.GetString(config.DefaultDevPrefixVar); ok && strings.TrimSpace(configured) != "" {
			effectiveDevPrefix, devPrefixErr = opennebula.ValidateDevPrefix(configured)
			if devPrefixErr != nil {
				s.driver.metrics.RecordOperation("create_volume", backend, "invalid_argument", time.Since(started))
				return nil, status.Error(codes.InvalidArgument, devPrefixErr.Error())
			}
		}
		if effectiveDevPrefix == "" {
			effectiveDevPrefix = "sd"
		}
	}
	params["devPrefix"] = effectiveDevPrefix
	volumeContext["devPrefix"] = effectiveDevPrefix
	selection.VerifyProvisionedTopology = s.driver.featureGates.TopologyAccessibility
	selection.LimitBytes = limitBytes

	if contentSource != nil {
		switch source := contentSource.Type.(type) {
		case *csi.VolumeContentSource_Volume:
			selection.RequiredBytes = requiredBytes
			selection.DevPrefix = effectiveDevPrefix
			sourceID := source.Volume.GetVolumeId()
			release, lockErr := s.driver.operationLocks.AcquireContext(ctx, controllerVolumeLockKey(sourceID))
			if lockErr != nil {
				return nil, status.FromContextError(lockErr).Err()
			}
			defer release()
			pin, err := s.validationImagePinForHandle(ctx, sourceID)
			if err != nil {
				return nil, err
			}
			sourceCtx := ctx
			if pin != nil {
				sourceCtx = opennebula.WithExpectedImageID(ctx, *pin)
			}
			result, err := s.volumeProvider.CloneVolume(sourceCtx, name, sourceID, selection)
			if err != nil {
				switch {
				case status.Code(err) == codes.Unavailable:
					s.driver.metrics.RecordOperation("create_volume", backend, "unavailable", time.Since(started))
					return nil, err
				case errors.Is(err, opennebula.ErrConflictingAttachmentEvidence):
					s.driver.metrics.RecordOperation("create_volume", backend, "unavailable", time.Since(started))
					return nil, provisioningConflictStatus(err)
				case errors.Is(err, opennebula.ErrCloneCapacity):
					s.driver.metrics.RecordOperation("create_volume", backend, "out_of_range", time.Since(started))
					return nil, status.Error(codes.OutOfRange, err.Error())
				case errors.Is(err, opennebula.ErrCloneConflict):
					s.driver.metrics.RecordOperation("create_volume", backend, "already_exists", time.Since(started))
					return nil, provisioningConflictStatus(err)
				case opennebula.IsDatastoreTopologyError(err):
					s.driver.metrics.RecordOperation("create_volume", backend, "resource_exhausted", time.Since(started))
					return nil, status.Error(codes.ResourceExhausted, err.Error())
				case opennebula.IsDatastoreConfigError(err):
					s.driver.metrics.RecordOperation("create_volume", backend, "invalid_argument", time.Since(started))
					return nil, status.Error(codes.InvalidArgument, err.Error())
				case opennebula.IsDatastoreCapacityError(err):
					s.driver.metrics.RecordOperation("create_volume", backend, "resource_exhausted", time.Since(started))
					return nil, status.Error(codes.ResourceExhausted, err.Error())
				}
				s.driver.metrics.RecordOperation("create_volume", backend, "internal", time.Since(started))
				return nil, status.Error(codes.Internal, "failed to clone volume")
			}

			if result.CloneSourceImageID == nil || *result.CloneSourceImageID < 0 {
				return nil, status.Error(codes.Unavailable, "clone response has no verified source image identity")
			}
			datastore, cloneCapacity, err := checkDiskResponse(&result.Datastore, result.ImageID, result.CloneSourceImageID)
			if err != nil {
				return nil, err
			}
			response.Volume.ContentSource = contentSource
			response.Volume.CapacityBytes = cloneCapacity
			if s.driver.featureGates.TopologyAccessibility {
				response.Volume.AccessibleTopology = accessibleTopologyForDatastore(datastore)
			}
			s.driver.metrics.RecordOperation("create_volume", datastore.Backend, "success", time.Since(started))
			reportSelection(name, datastore.Backend, datastore, result.Reused, result.FallbackUsed, result.AttemptedDatastoreIDs,
				fmt.Sprintf("cloned source volume %s into datastore %d", sourceID, datastore.ID))
			ensureVolumeContextUUID(response.Volume, requestedPVCUUID)
			return response, nil
		case *csi.VolumeContentSource_Snapshot:
			s.driver.metrics.RecordOperation("create_volume", backend, "unimplemented", time.Since(started))
			return nil, status.Error(codes.Unimplemented, "restoring a volume from an OpenNebula image snapshot is not supported by the current backend")
		default:
			s.driver.metrics.RecordOperation("create_volume", backend, "invalid_argument", time.Since(started))
			return nil, status.Error(codes.InvalidArgument, "unsupported volume content source")
		}
	}

	capacityFits := func(capacity int64) bool {
		return capacity >= requiredBytes && (selection.LimitBytes == 0 || capacity <= selection.LimitBytes)
	}
	volumeID, _, volumeExistsErr := s.volumeProvider.VolumeExists(ctx, name)
	if volumeExistsErr != nil && !errors.Is(volumeExistsErr, opennebula.ErrVolumeNotFound) {
		s.driver.metrics.RecordOperation("create_volume", backend, "unavailable", time.Since(started))
		klog.V(0).ErrorS(volumeExistsErr, "Failed to verify whether volume already exists",
			"method", "CreateVolume", "volumeName", name)
		return nil, status.Errorf(codes.Unavailable, "failed to verify whether volume %q already exists", name)
	}
	if volumeID != -1 {
		// Ordinary replay inspection accepts both READY and USED_PERS. A
		// READY-only wait would reject a compatible, already mounted volume.
		var expected *opennebula.Datastore
		if claimAuthority != nil {
			ready, readyErr := s.volumeProvider.VolumeReadyWithTimeout(ctx, volumeID)
			if readyErr != nil {
				s.driver.metrics.RecordOperation("create_volume", backend, "already_exists", time.Since(started))
				klog.V(0).ErrorS(readyErr, "Volume with same name already exists but readiness check failed",
					"method", "CreateVolume", "volumeID", volumeID, "requiredSize", requiredBytes)
				return nil, status.Errorf(codes.AlreadyExists,
					"volume with the same name already exists but readiness could not be confirmed: %v", readyErr)
			}
			if !ready {
				s.driver.metrics.RecordOperation("create_volume", backend, "already_exists", time.Since(started))
				klog.V(0).InfoS("Volume with same name already exists but is not ready",
					"method", "CreateVolume", "volumeID", volumeID, "requiredSize", requiredBytes)
				return nil, status.Error(codes.AlreadyExists,
					"volume with the same name already exists but is not ready")
			}
			expected = &candidates[0]
		}
		ctx = opennebula.WithDiskReplayRequirements(ctx, fsType, immutableVolume)
		selection.DevPrefix = requestedDevPrefix
		var storedPrefix string
		ctx = opennebula.WithDiskReplayPrefix(ctx, &storedPrefix)
		datastore, capacity, err := checkDiskResponse(expected, &volumeID, nil)
		if err != nil {
			return nil, err
		}
		if !capacityFits(capacity) {
			s.driver.metrics.RecordOperation("create_volume", backend, "already_exists", time.Since(started))
			return nil, status.Errorf(codes.AlreadyExists, "volume with the same name already exists with capacity %d outside the requested range", capacity)
		}
		if storedPrefix != "" {
			volumeContext["devPrefix"] = storedPrefix
		}
		response.Volume.CapacityBytes = capacity
		if s.driver.featureGates.TopologyAccessibility {
			response.Volume.AccessibleTopology = accessibleTopologyForDatastore(datastore)
		}
		setVolumeContextPlacement(response.Volume, datastore.Backend, datastore.ID, datastore.Name, "")
		ensureVolumeContextUUID(response.Volume, requestedPVCUUID)
		if claimAuthority != nil {
			volumeContext[opennebula.ValidationImageIDAttribute] = strconv.Itoa(volumeID)
		}
		s.driver.metrics.RecordOperation("create_volume", datastore.Backend, "success", time.Since(started))
		persistPlacement(name, PlacementReport{
			Backend:       datastore.Backend,
			DatastoreID:   &datastore.ID,
			DatastoreName: datastore.Name,
		})
		return response, nil
	}

	allocationBytes := requiredBytes
	if allocationBytes == 0 {
		allocationBytes = DefaultVolumeSizeBytes
		if selection.LimitBytes > 0 && selection.LimitBytes < allocationBytes {
			const allocationUnit = 1 << 20
			allocationBytes = selection.LimitBytes / allocationUnit * allocationUnit
			if allocationBytes == 0 {
				return nil, status.Error(codes.OutOfRange, "requested limit is below the minimum disk allocation size")
			}
		}
	}
	result, err := s.volumeProvider.CreateVolume(ctx, name, allocationBytes, DefaultDriverName, immutableVolume, fsType, params, selection)
	if err != nil {
		switch {
		case status.Code(err) == codes.OutOfRange:
			s.driver.metrics.RecordOperation("create_volume", backend, "out_of_range", time.Since(started))
			return nil, err
		case claimAuthority != nil && status.Code(err) == codes.FailedPrecondition:
			s.driver.metrics.RecordOperation("create_volume", backend, "failed_precondition", time.Since(started))
			return nil, err
		case status.Code(err) == codes.Unavailable:
			s.driver.metrics.RecordOperation("create_volume", backend, "unavailable", time.Since(started))
			return nil, err
		case errors.Is(err, opennebula.ErrConflictingAttachmentEvidence):
			s.driver.metrics.RecordOperation("create_volume", backend, "unavailable", time.Since(started))
			return nil, provisioningConflictStatus(err)
		case opennebula.IsDatastoreTopologyError(err):
			s.driver.metrics.RecordOperation("create_volume", backend, "resource_exhausted", time.Since(started))
			emitProvisioningEvent(corev1.EventTypeWarning, eventReasonDatastoreRejected, err.Error())
			return nil, status.Error(codes.ResourceExhausted, err.Error())
		case opennebula.IsDatastoreConfigError(err):
			s.driver.metrics.RecordOperation("create_volume", backend, "invalid_argument", time.Since(started))
			emitProvisioningEvent(corev1.EventTypeWarning, eventReasonDatastoreRejected, err.Error())
			return nil, status.Error(codes.InvalidArgument, err.Error())
		case opennebula.IsDatastoreCapacityError(err):
			s.driver.metrics.RecordOperation("create_volume", backend, "resource_exhausted", time.Since(started))
			return nil, status.Error(codes.ResourceExhausted, err.Error())
		}
		s.driver.metrics.RecordOperation("create_volume", backend, "internal", time.Since(started))
		klog.V(0).ErrorS(err, "Failed to create volume",
			"method", "CreateVolume", "volumeName", name, "requiredBytes", requiredBytes,
			"defaultDriverName", DefaultDriverName, "immutableVolume", immutableVolume,
			"policy", selection.Policy, "datastores", selection.Identifiers, "params", params)
		return nil, status.Error(codes.Internal, "failed to create volume")
	}
	datastore, capacity, err := checkDiskResponse(&result.Datastore, result.ImageID, nil)
	if err != nil {
		return nil, err
	}
	if !capacityFits(capacity) {
		s.driver.metrics.RecordOperation("create_volume", backend, "unavailable", time.Since(started))
		return nil, status.Errorf(codes.Unavailable, "allocated disk capacity %d is outside the requested range", capacity)
	}
	response.Volume.CapacityBytes = capacity
	if s.driver.featureGates.TopologyAccessibility {
		response.Volume.AccessibleTopology = accessibleTopologyForDatastore(datastore)
	}
	ensureVolumeContextUUID(response.Volume, requestedPVCUUID)
	if claimAuthority != nil {
		volumeContext[opennebula.ValidationImageIDAttribute] = strconv.Itoa(*result.ImageID)
	}
	s.driver.metrics.RecordOperation("create_volume", datastore.Backend, "success", time.Since(started))
	reportSelection(name, datastore.Backend, datastore, result.Reused, result.FallbackUsed, result.AttemptedDatastoreIDs, "")
	klog.V(1).InfoS("Volume created successfully",
		"method", "CreateVolume", "volumeName", name, "requiredBytes",
		requiredBytes, "defaultDriverName", DefaultDriverName, "immutableVolume", immutableVolume,
		"policy", selection.Policy, "datastores", selection.Identifiers,
		"selectedDatastoreID", datastore.ID, "selectedDatastoreName", datastore.Name,
		"params", params)

	return response, nil
}

func buildVolumeContext(params map[string]string) map[string]string {
	volumeContext := filterProvisioningParams(params)
	for _, key := range []string{paramPVCUID, paramPVCName, paramPVCNamespace, paramPVName} {
		if value := strings.TrimSpace(params[key]); value != "" {
			volumeContext[key] = value
		}
	}
	if value := strings.TrimSpace(params[storageClassParamCephFSMounter]); value != "" {
		volumeContext[storageClassParamCephFSMounter] = value
	}
	return volumeContext
}

func setVolumeContextPlacement(volume *csi.Volume, backend string, datastoreID int, datastoreName, selectionPolicy string) {
	if volume == nil {
		return
	}
	if volume.VolumeContext == nil {
		volume.VolumeContext = make(map[string]string)
	}
	if normalizedBackend := strings.TrimSpace(backend); normalizedBackend != "" {
		volume.VolumeContext[annotationBackend] = normalizedBackend
	}
	if datastoreID >= 0 {
		volume.VolumeContext[annotationDatastoreID] = strconv.Itoa(datastoreID)
	}
	if normalizedDatastoreName := strings.TrimSpace(datastoreName); normalizedDatastoreName != "" {
		volume.VolumeContext[annotationDatastoreName] = normalizedDatastoreName
	}
	if normalizedSelectionPolicy := strings.TrimSpace(selectionPolicy); normalizedSelectionPolicy != "" {
		volume.VolumeContext[annotationSelectionPolicy] = normalizedSelectionPolicy
	}
}

func ensureVolumeContextUUID(volume *csi.Volume, requestedUUID string) {
	if volume == nil {
		return
	}
	if volume.VolumeContext == nil {
		volume.VolumeContext = make(map[string]string)
	}
	if existing := strings.TrimSpace(volume.VolumeContext[volumeContextUUID]); existing != "" {
		return
	}
	if requested := strings.TrimSpace(requestedUUID); requested != "" {
		volume.VolumeContext[volumeContextUUID] = requested
		return
	}
	if volumeID := strings.TrimSpace(volume.GetVolumeId()); volumeID != "" {
		volume.VolumeContext[volumeContextUUID] = volumeID
	}
}

func csiReasonError(code codes.Code, message, reason string, metadata map[string]string) error {
	st := status.New(code, message)
	withReason, err := st.WithDetails(&errdetails.ErrorInfo{Domain: "csi.opennebula.io", Reason: reason, Metadata: metadata})
	if err != nil {
		return st.Err()
	}
	return withReason.Err()
}

func (s *ControllerServer) deletionFailure(ctx context.Context, started time.Time, backend, phase string, err error) error {
	code := status.Code(err)
	reason, message := "delete_volume_provider_error", "volume deletion failed at the provider"
	switch {
	case errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, context.Canceled):
		code = codes.Canceled
	case errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded):
		code = codes.DeadlineExceeded
	case phase == "cleanup":
		reason, message = "delete_volume_cleanup_error", "volume quarantine cleanup could not be verified"
	case code == codes.Canceled || code == codes.DeadlineExceeded:
	// Preserve provider context statuses even inside a failed admission check.
	case code == codes.FailedPrecondition || errors.Is(err, opennebula.ErrDeletionPrecondition) || opennebula.IsDatastoreConfigError(err) || errors.Is(err, opennebula.ErrConflictingAttachmentEvidence):
		code = codes.FailedPrecondition
		reason, message = "delete_volume_precondition", "volume deletion preconditions are not satisfied"
	case opennebula.IsDatastoreCapacityError(err):
		code = codes.ResourceExhausted
	case code == codes.Unknown:
		code = codes.Internal
	}
	// Keep the controller's actionable admission messages. Provider errors
	// can include command output, so only expose the bounded message above.
	if phase == "prepare" && (code == codes.Unavailable || code == codes.FailedPrecondition) {
		message = status.Convert(err).Message()
	}
	outcome := strings.ToLower(code.String())
	switch code {
	case codes.FailedPrecondition:
		outcome = "failed_precondition"
	case codes.ResourceExhausted:
		outcome = "resource_exhausted"
	case codes.DeadlineExceeded:
		outcome = "deadline_exceeded"
	}
	s.driver.metrics.RecordOperation("delete_volume", backend, outcome, time.Since(started))
	return csiReasonError(code, message, reason, map[string]string{"backend": backend, "phase": phase})
}

func (s *ControllerServer) DeleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	started := time.Now()
	klog.V(1).InfoS("DeleteVolume called", "req", protosanitizer.StripSecrets(req))

	if req.VolumeId == "" {
		s.driver.metrics.RecordOperation("delete_volume", "unknown", "invalid_argument", time.Since(started))
		klog.V(0).ErrorS(nil, "method", "DeleteVolume", "DeleteVolume called with empty volume ID")
		return nil, status.Error(codes.InvalidArgument, "missing volume ID")
	}

	klog.V(3).InfoS("Deleting volume", "method", "DeleteVolume", "volumeID", req.VolumeId)

	if opennebula.IsSharedFilesystemVolumeID(req.VolumeId) {
		if s.sharedFilesystemProvider == nil {
			return nil, s.deletionFailure(ctx, started, "cephfs", "prepare", status.Error(codes.FailedPrecondition, "shared filesystem provider is not configured"))
		}
		if err := s.checkSharedValidationClaim(ctx, req.VolumeId); err != nil {
			return nil, s.deletionFailure(ctx, started, "cephfs", "prepare", err)
		}
		if err := s.sharedFilesystemProvider.DeleteSharedVolume(ctx, req.VolumeId, req.GetSecrets()); err != nil {
			return nil, s.deletionFailure(ctx, started, "cephfs", "delete", err)
		}
		if err := s.cleanupDeletedVolumeState(ctx, req.VolumeId); err != nil {
			return nil, s.deletionFailure(ctx, started, "cephfs", "cleanup", err)
		}
		s.driver.metrics.RecordOperation("delete_volume", "cephfs", "success", time.Since(started))
		klog.V(1).InfoS("Shared filesystem volume deleted successfully", "method", "DeleteVolume", "volumeID", req.VolumeId)
		return &csi.DeleteVolumeResponse{}, nil
	}

	release, lockErr := s.driver.operationLocks.AcquireContext(ctx, controllerVolumeLockKey(req.VolumeId))
	if lockErr != nil {
		return nil, status.FromContextError(lockErr).Err()
	}
	defer release()
	ctx, err := s.prepareVolumeDeletion(ctx, req.VolumeId)
	if err != nil {
		return nil, s.deletionFailure(ctx, started, "disk", "prepare", err)
	}
	err = s.volumeProvider.DeleteVolume(ctx, req.VolumeId)
	if err == opennebula.ErrVolumeNotFound {
		if err = s.verifyUnpinnedVolumeAbsence(ctx, req.VolumeId); err != nil {
			return nil, s.deletionFailure(ctx, started, "disk", "verify", fmt.Errorf("%w: %w", opennebula.ErrDeletionPrecondition, err))
		}
	}
	if err != nil {
		return nil, s.deletionFailure(ctx, started, "disk", "delete", err)
	}

	if err := s.cleanupDeletedVolumeState(ctx, req.VolumeId); err != nil {
		return nil, s.deletionFailure(ctx, started, "disk", "cleanup", err)
	}
	s.driver.metrics.RecordOperation("delete_volume", "disk", "success", time.Since(started))
	klog.V(1).InfoS("Volume deleted successfully", "method", "DeleteVolume", "volumeID", req.VolumeId)
	return &csi.DeleteVolumeResponse{}, nil
}

func (s *ControllerServer) cleanupDeletedVolumeState(ctx context.Context, volumeID string) error {
	volumeID = strings.TrimSpace(volumeID)
	if s == nil || s.driver == nil || volumeID == "" {
		return nil
	}
	cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if s.driver.stickyAttachments != nil {
		if err := s.driver.stickyAttachments.Clear(cleanCtx, volumeID); err != nil {
			klog.V(2).InfoS("Failed to clear sticky attachment state on DeleteVolume", "volumeID", volumeID, "err", err)
		}
	}
	if s.driver.volumeHistory != nil {
		if pv, pvErr := s.ownedDeletionPV(cleanCtx, volumeID); pvErr == nil && pv == nil {
			err := s.driver.volumeHistory.clearUnlessRetained(cleanCtx, volumeID, func(history VolumeHistoryRecord) bool {
				return cephHistoryHasObservedAuthority(history)
			})
			if err != nil && !errors.Is(err, errVolumeHistoryRetained) {
				klog.V(2).InfoS("Failed to clear volume history state on DeleteVolume", "volumeID", volumeID, "err", err)
			}
		}
	}
	if s.driver.volumeRepairState != nil {
		if err := s.driver.volumeRepairState.Clear(cleanCtx, volumeID); err != nil {
			klog.V(2).InfoS("Failed to clear volume repair state on DeleteVolume", "volumeID", volumeID, "err", err)
		}
	}
	if s.driver.volumeRecoveryControl != nil {
		if err := s.driver.volumeRecoveryControl.Clear(cleanCtx, volumeID); err != nil {
			klog.V(2).InfoS("Failed to clear volume recovery control state on DeleteVolume", "volumeID", volumeID, "err", err)
		}
	}
	var cleanupErr error
	if s.driver.volumeQuarantine != nil {
		cleanupErr = s.driver.volumeQuarantine.Clear(cleanCtx, volumeID)
	}
	if s.driver.hostArtifactQuarantine != nil {
		cleanupErr = errors.Join(cleanupErr, s.driver.hostArtifactQuarantine.ClearByVolume(cleanCtx, volumeID))
	}
	if cleanupErr != nil {
		return status.Error(codes.Unavailable, "volume quarantine cleanup could not be verified")
	}
	return nil
}
