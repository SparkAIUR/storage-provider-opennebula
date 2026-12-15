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
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/kubernetes-csi/csi-lib-utils/protosanitizer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
	"time"
)

func (s *ControllerServer) ControllerExpandVolume(ctx context.Context, req *csi.ControllerExpandVolumeRequest) (*csi.ControllerExpandVolumeResponse, error) {
	started := time.Now()
	klog.V(1).InfoS("ControllerExpandVolume called", "req", protosanitizer.StripSecrets(req))

	if req.GetVolumeId() == "" {
		s.driver.metrics.RecordOperation("controller_expand_volume", "unknown", "invalid_argument", time.Since(started))
		return nil, status.Error(codes.InvalidArgument, "missing volume ID")
	}

	capacityRange := req.GetCapacityRange()
	if capacityRange == nil || capacityRange.GetRequiredBytes() <= 0 {
		s.driver.metrics.RecordOperation("controller_expand_volume", "unknown", "invalid_argument", time.Since(started))
		return nil, status.Error(codes.InvalidArgument, "missing required capacity range")
	}
	requestedBytes := capacityRange.GetRequiredBytes()
	limit := capacityRange.GetLimitBytes()
	if limit < 0 {
		return nil, status.Error(codes.InvalidArgument, "negative expansion limit")
	}
	if limit > 0 && requestedBytes > limit {
		return nil, status.Error(codes.OutOfRange, "requested capacity exceeds expansion limit")
	}
	ctx = opennebula.WithExpansionLimit(ctx, limit)
	checkResult := func(backend string, size int64, err error) (failure error) {
		defer func() {
			if failure != nil {
				outcome := "out_of_range"
				switch status.Code(failure) {
				case codes.Canceled:
					outcome = "canceled"
				case codes.DeadlineExceeded:
					outcome = "deadline_exceeded"
				}
				s.driver.metrics.RecordOperation("controller_expand_volume", backend, outcome, time.Since(started))
			}
		}()
		if ctx.Err() != nil {
			return status.FromContextError(ctx.Err()).Err()
		}
		if errors.Is(err, context.Canceled) {
			return status.FromContextError(context.Canceled).Err()
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return status.FromContextError(context.DeadlineExceeded).Err()
		}
		switch status.Code(err) {
		case codes.OutOfRange, codes.Canceled, codes.DeadlineExceeded:
			return err
		}
		if err == nil && limit > 0 && size > limit {
			return status.Error(codes.OutOfRange, "expanded capacity exceeds requested limit")
		}
		return nil
	}

	if opennebula.IsSharedFilesystemVolumeID(req.GetVolumeId()) {
		if s.sharedFilesystemProvider == nil {
			return nil, status.Error(codes.FailedPrecondition, "shared filesystem provider is not configured")
		}
		if !s.driver.featureGates.CephFSExpansion {
			s.driver.metrics.RecordOperation("controller_expand_volume", "cephfs", "unimplemented", time.Since(started))
			return nil, status.Error(codes.Unimplemented, "CephFS shared filesystem expansion is disabled by feature gate")
		}

		newSize, err := s.sharedFilesystemProvider.ExpandSharedVolume(ctx, req.GetVolumeId(), requestedBytes, req.GetSecrets())
		if failure := checkResult("cephfs", newSize, err); failure != nil {
			return nil, failure
		}
		if err != nil {
			switch {
			case opennebula.IsDatastoreConfigError(err):
				s.driver.metrics.RecordOperation("controller_expand_volume", "cephfs", "failed_precondition", time.Since(started))
				return nil, status.Error(codes.FailedPrecondition, err.Error())
			case opennebula.IsDatastoreCapacityError(err):
				s.driver.metrics.RecordOperation("controller_expand_volume", "cephfs", "resource_exhausted", time.Since(started))
				return nil, status.Error(codes.ResourceExhausted, err.Error())
			case status.Code(err) == codes.Unavailable:
				s.driver.metrics.RecordOperation("controller_expand_volume", "cephfs", "unavailable", time.Since(started))
				return nil, err
			}

			s.driver.metrics.RecordOperation("controller_expand_volume", "cephfs", "internal", time.Since(started))
			klog.V(0).ErrorS(err, "Failed to expand CephFS volume",
				"method", "ControllerExpandVolume",
				"volumeID", req.GetVolumeId(),
				"requestedBytes", requestedBytes,
				"returnedBytes", newSize,
				"nodeExpansionRequired", false)
			return nil, status.Error(codes.Internal, "failed to expand CephFS volume")
		}
		klog.V(1).InfoS("ControllerExpandVolume completed",
			"method", "ControllerExpandVolume",
			"volumeID", req.GetVolumeId(),
			"requestedBytes", requestedBytes,
			"returnedBytes", newSize,
			"nodeExpansionRequired", false)

		return &csi.ControllerExpandVolumeResponse{
			CapacityBytes:         newSize,
			NodeExpansionRequired: false,
		}, nil
	}

	release, lockErr := s.driver.operationLocks.AcquireContext(ctx, controllerVolumeLockKey(req.GetVolumeId()))
	if lockErr != nil {
		return nil, checkResult("disk", 0, lockErr)
	}
	defer release()

	pin, err := s.validationImagePinForHandle(ctx, req.GetVolumeId())
	if err != nil {
		return nil, err
	}
	if pin != nil {
		ctx = opennebula.WithExpectedImageID(ctx, *pin)
	}
	newSize, err := s.volumeProvider.ExpandVolume(ctx, req.GetVolumeId(), requestedBytes, s.driver.featureGates.DetachedDiskExpansion)
	if failure := checkResult("disk", newSize, err); failure != nil {
		return nil, failure
	}
	if err != nil {
		switch {
		case pin != nil && errors.Is(err, opennebula.ErrConflictingAttachmentEvidence):
			s.driver.metrics.RecordOperation("controller_expand_volume", "disk", "unavailable", time.Since(started))
			return nil, attachmentEvidenceUnavailable("volume image identity is unverified for expansion", err)
		case opennebula.IsDatastoreConfigError(err):
			s.driver.metrics.RecordOperation("controller_expand_volume", "disk", "failed_precondition", time.Since(started))
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		case opennebula.IsDatastoreCapacityError(err):
			s.driver.metrics.RecordOperation("controller_expand_volume", "disk", "resource_exhausted", time.Since(started))
			return nil, status.Error(codes.ResourceExhausted, err.Error())
		}

		s.driver.metrics.RecordOperation("controller_expand_volume", "disk", "internal", time.Since(started))
		klog.V(0).ErrorS(err, "Failed to expand volume",
			"method", "ControllerExpandVolume",
			"volumeID", req.GetVolumeId(),
			"requestedBytes", requestedBytes,
			"returnedBytes", newSize)
		return nil, status.Error(codes.Internal, "failed to expand volume")
	}

	nodeExpansionRequired := true
	if capability := req.GetVolumeCapability(); capability != nil {
		if _, ok := capability.GetAccessType().(*csi.VolumeCapability_Block); ok {
			nodeExpansionRequired = false
		}
	}
	klog.V(1).InfoS("ControllerExpandVolume completed",
		"method", "ControllerExpandVolume",
		"volumeID", req.GetVolumeId(),
		"requestedBytes", requestedBytes,
		"returnedBytes", newSize,
		"nodeExpansionRequired", nodeExpansionRequired)

	return &csi.ControllerExpandVolumeResponse{
		CapacityBytes:         newSize,
		NodeExpansionRequired: nodeExpansionRequired,
	}, nil
}
