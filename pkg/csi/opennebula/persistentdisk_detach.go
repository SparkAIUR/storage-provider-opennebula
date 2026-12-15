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

package opennebula

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	img "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/image"
	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/vm"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
)

func (p *PersistentDiskVolumeProvider) DetachVolume(ctx context.Context, volume, node string) error {
	_, err := p.DetachVolumeWithAuthority(ctx, volume, node, -1, "", nil, nil)
	return err
}

type detachAcceptanceKey struct{}

func WithDetachAcceptance(ctx context.Context, record func(context.Context, int, int, int) error) context.Context {
	return context.WithValue(ctx, detachAcceptanceKey{}, record)
}

func (p *PersistentDiskVolumeProvider) DetachVolumeWithAuthority(ctx context.Context, volume, node string, expectedVMID int, expectedBackend string, verifyOwner DetachOwnerCheck, authorize DetachAuthorization) (bool, error) {
	nodeID, vmName, _, err := resolveNodeVM(ctx, p.ctrl, node)
	if err != nil || nodeID < 0 {
		return false, detachEvidenceError(ctx, "detach VM identity is unavailable", err)
	}

	if expectedVMID >= 0 && nodeID != expectedVMID {
		return false, detachEvidenceError(ctx, "detach VM identity changed", fmt.Errorf("expected VM %d, observed %d", expectedVMID, nodeID))
	}

	volumeID, _, err := p.VolumeExists(ctx, volume)
	if err != nil || volumeID < 0 {
		return false, detachEvidenceError(ctx, "detach image identity is unavailable", err)
	}
	diskID, sizeBytes, _, err := p.observeDetachDisk(ctx, volume, volumeID, nodeID, vmName, nil, "")
	if errors.Is(err, ErrAttachmentNotFound) {
		_, observedErr := p.getVolumeInNode(ctx, volumeID, nodeID, vmName, true, false)
		if errors.Is(observedErr, ErrAttachmentNotFound) {
			return false, nil
		}
		return false, detachEvidenceError(ctx, "detach attachment absence is unverified", observedErr)
	}
	if err != nil {
		return false, detachEvidenceError(ctx, "detach disk identity or completed capacity is unverified", err)
	}
	hotplugTimeout := p.ComputeHotplugTimeout(sizeBytes)

	readback, replacement := ctx.Value(replacementDetachReadbackKey{}).(replacementDetachReadback)
	recordAcceptance, _ := ctx.Value(detachAcceptanceKey{}).(func(context.Context, int, int, int) error)
	accepted := false
	var authorityErr error
	deny := func(err error) error {
		authorityErr = err
		return errors.New("detach authorization denied")
	}
	detachDisk := func(ctx context.Context) error {
		currentNode, currentName, _, err := resolveNodeVM(ctx, p.ctrl, node)
		if err != nil || currentNode != nodeID || currentName != vmName {
			return deny(detachEvidenceError(ctx, "detach VM identity changed", fmt.Errorf("expected VM %d, observed %d: %v", nodeID, currentNode, err)))
		}
		var target string
		var ownershipErr error
		if verifyOwner != nil {
			target, ownershipErr = verifyOwner(ctx, volumeID, nodeID, diskID)
			if ownershipErr == nil && strings.TrimSpace(target) == "" {
				ownershipErr = detachEvidenceError(ctx, "detach census target is unavailable", nil)
			}
		}
		currentDisk, _, hotplugBusy, err := p.observeDetachDisk(ctx, volume, volumeID, nodeID, vmName, &expectedBackend, target)
		if errors.Is(err, ErrAttachmentNotFound) {
			_, observedErr := p.getVolumeInNode(ctx, volumeID, nodeID, vmName, true, false)
			if errors.Is(observedErr, ErrAttachmentNotFound) {
				return nil
			}
			return deny(detachEvidenceError(ctx, "detach attachment absence is unverified", observedErr))
		}
		if err != nil {
			return deny(detachEvidenceError(ctx, "detach disk identity or completed capacity is unverified", err))
		}
		if currentDisk != diskID {
			return deny(detachEvidenceError(ctx, "detach disk identity changed", fmt.Errorf("expected disk %d, observed %d", diskID, currentDisk)))
		}
		if ownershipErr != nil {
			return deny(ownershipErr)
		}
		if hotplugBusy {
			return errDetachVMHotplugBusy
		}
		liveID, err := p.lookupImageID(ctx, volume)
		if err != nil || liveID != volumeID {
			return deny(detachEvidenceError(ctx, "detach image identity changed or is unverified", err))
		}
		if authorize != nil {
			if err := authorize(ctx, volumeID, nodeID, diskID); err != nil {
				return deny(err)
			}
		}
		if err := ctx.Err(); err != nil {
			return deny(status.FromContextError(err).Err())
		}
		if replacement && readback.recordAccepted == nil {
			return deny(detachEvidenceError(ctx, "detach acceptance recording is unavailable", nil))
		}
		reply, err := p.ctrl.Client.VMDiskDetach(ctx, nodeID, diskID)
		CloseClientErrorResponse(err)
		if err != nil {
			if transfer := hotplugTransferRefusal(err); transfer != nil {
				return transfer
			}
			return err
		}
		if replacement {
			if reply == nil || reply.BodyInt() != nodeID {
				return deny(detachEvidenceError(ctx, "detach success reply is unverified", nil))
			}
			if err := readback.recordAccepted(ctx, vmName, volumeID, nodeID, diskID); err != nil {
				return deny(err)
			}
		} else if recordAcceptance != nil {
			if reply == nil || reply.BodyInt() != nodeID {
				return deny(detachEvidenceError(ctx, "detach success reply is unverified", nil))
			}
			if err := recordAcceptance(ctx, volumeID, nodeID, diskID); err != nil {
				return deny(err)
			}
		}
		accepted = true
		return nil
	}
	detachErr := detachDisk(ctx)
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if authorityErr != nil {
		return false, authorityErr
	}
	var transfer *HotplugTransferInProgressError
	if errors.As(detachErr, &transfer) {
		return false, transfer
	}
	if detachErr != nil && !isDetachHotplugDeferral(detachErr) {
		if vmError := strings.TrimSpace(p.latestVMError(ctx, nodeID)); vmError != "" {
			return false, fmt.Errorf("failed to detach volume %s from node %s: %w (latest OpenNebula VM error: %s)", volume, node, detachErr, vmError)
		}
		return false, fmt.Errorf("failed to detach volume %s from node %s: %w", volume, node, detachErr)
	}

	var retryDetach func(context.Context) error
	if detachErr != nil {
		retryDetach = detachDisk
	}
	if err := p.waitForDetachState(ctx, hotplugTimeout, p.hotplugPollWait, func(ctx context.Context) (bool, bool, error) {
		// Disk ownership can lag an epilog. Wait for a settled VM before
		// interpreting the attachment census or accepting absence.
		info, readyErr := p.readVMInfo(ctx, nodeID, vmState)
		if readyErr == nil {
			readyErr = verifyVMName(info, vmName)
		}
		var ready bool
		if readyErr == nil {
			ready, readyErr = hotplugReady(info)
		}
		if errors.As(readyErr, &transfer) {
			return false, false, transfer
		}
		if readyErr != nil {
			return false, false, deny(detachEvidenceError(ctx, "detach VM state is unavailable", readyErr))
		}
		_, infoErr := p.getVolumeInNode(ctx, volumeID, nodeID, vmName, true, accepted)
		ownershipLag := accepted && errors.Is(infoErr, errAttachmentOwnershipLag)
		attached := infoErr == nil
		if !attached && !ownershipLag && !errors.Is(infoErr, ErrAttachmentNotFound) {
			return false, false, deny(detachEvidenceError(ctx, "detach readback is unverified", infoErr))
		}
		if accepted && !attached && readback.originalVMID != 0 {
			if _, err := p.InspectReplacementRelease(ctx, volumeID, readback.originalVMID, readback.originalVMName); err != nil {
				if errors.Is(err, errReplacementVMSettling) {
					return false, false, err
				}
				return false, false, deny(detachEvidenceError(ctx, "original VM release is unverified", err))
			}
		}
		if ownershipLag {
			return false, false, infoErr
		}
		return attached, ready, nil
	}, retryDetach, volume, node); err != nil {
		if errors.As(err, &transfer) {
			return false, transfer
		}
		if parentErr := ctx.Err(); parentErr != nil {
			return false, parentErr
		}
		if detachErr != nil {
			klog.V(2).InfoS("Initial detach attempt failed", "volume", volume, "node", node, "err", detachErr)
		}
		var timeoutErr *HotplugTimeoutError
		if authorityErr != nil && !errors.As(err, &timeoutErr) {
			return false, authorityErr
		}
		if vmError := strings.TrimSpace(p.latestVMError(ctx, nodeID)); vmError != "" {
			err = fmt.Errorf("%w (latest OpenNebula VM error: %s)", err, vmError)
		}
		if detachErr != nil {
			return false, fmt.Errorf("%w (initial detach error: %w)", err, detachErr)
		}
		return false, err
	}
	return accepted, nil
}

// Keep provider diagnostics out of the public status message. ErrorInfo survives
// the gRPC boundary without changing the CSI code or the caller's retry policy.
func providerStatus(code codes.Code, message, reason string) *status.Status {
	st := status.New(code, message)
	detailed, err := st.WithDetails(&errdetails.ErrorInfo{Domain: "csi.opennebula.io", Reason: reason})
	if err != nil {
		return st
	}
	return detailed
}

type detachObservationError struct {
	reason string
	cause  error
}

func (e *detachObservationError) Error() string { return e.cause.Error() }
func (e *detachObservationError) Unwrap() error { return e.cause }

func detachEvidenceError(ctx context.Context, message string, cause error) error {
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	var transfer *HotplugTransferInProgressError
	if errors.As(cause, &transfer) {
		return transfer
	}
	code := codes.Unavailable
	if IsDatastoreConfigError(cause) {
		code = codes.FailedPrecondition
	}
	var observation *detachObservationError
	if errors.As(cause, &observation) {
		klog.V(2).InfoS("Provider detach evidence failed", "check", message, "error_reason", observation.reason)
		return providerStatus(code, message, observation.reason).Err()
	}
	if cause != nil {
		klog.V(2).InfoS("Provider detach evidence failed", "check", message, "err", cause)
	}
	return status.Error(code, message)
}

func (p *PersistentDiskVolumeProvider) waitForDetachState(ctx context.Context, timeout, pollInterval time.Duration, observe func(context.Context) (bool, bool, error), retryDetach func(context.Context) error, volume, node string) error {
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	if pollInterval <= 0 {
		pollInterval = time.Second
	}

	poll := newHotplugPoll(ctx, timeout)
	defer poll.close()

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	lastAttached := true
	lastReady := false
	retryPending := retryDetach != nil
	var settlementErr error
	timedOut := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		cause := fmt.Errorf("timed out after %s waiting for detach of volume %s on node %s (attached=%t ready=%t)",
			timeout, volume, node, lastAttached, lastReady)
		if settlementErr != nil {
			cause = fmt.Errorf("%w: %w", cause, settlementErr)
		}
		return &HotplugTimeoutError{
			Operation:            "detach",
			Volume:               volume,
			Node:                 node,
			Timeout:              timeout,
			LastObservedAttached: lastAttached,
			LastObservedReady:    lastReady,
			Cause:                cause,
		}
	}

	for {
		attached, ready, err := poll.observe(ctx, ticker.C, observe, "detach", volume, node)
		deadlineCtx := poll.ctx
		timeout = poll.timeout
		var transfer *HotplugTransferInProgressError
		if errors.As(err, &transfer) {
			return transfer
		}
		if deadlineCtx.Err() != nil {
			return timedOut()
		}
		if err != nil {
			if retryPending || (!errors.Is(err, errAttachmentOwnershipLag) && !errors.Is(err, errReplacementVMSettling)) {
				return fmt.Errorf("failed while waiting for detach of volume %s on node %s: %w", volume, node, err)
			}
			settlementErr = err
		} else {
			settlementErr = nil
			lastAttached = attached
			lastReady = ready
			if !attached {
				return nil
			}

			if retryPending && ready {
				retryErr := retryDetach(deadlineCtx)
				if errors.As(retryErr, &transfer) {
					return transfer
				}
				if deadlineCtx.Err() != nil {
					return timedOut()
				}
				if retryErr == nil {
					retryPending = false
				} else if !isDetachHotplugDeferral(retryErr) {
					return fmt.Errorf("failed to retry detach of volume %s on node %s: %w", volume, node, retryErr)
				}
			}
		}

		select {
		case <-deadlineCtx.Done():
			return timedOut()
		case <-ticker.C:
		}
	}
}

func (p *PersistentDiskVolumeProvider) observeDetachDisk(ctx context.Context, volume string, volumeID, vmID int, vmName string, expectedBackend *string, target string) (int, int64, bool, error) {
	var required []string
	if expectedBackend != nil {
		required = []string{"DATASTORE_ID"}
	}
	image, err := p.readAttachmentImageInfo(ctx, volumeID, required...)
	if err != nil {
		return 0, 0, false, &detachObservationError{"image_info_error", err}
	}
	if volumeID < 0 || image.ID != volumeID || image.Name != volume {
		return 0, 0, false, &detachObservationError{"image_identity", fmt.Errorf("image %d identity is unverified", volumeID)}
	}
	size, err := effectiveImageSize(image)
	if err != nil || size <= 0 {
		return 0, 0, false, &detachObservationError{"capacity_unverified", fmt.Errorf("durable capacity is unverified for image %d: %v", volumeID, err)}
	}
	info, err := p.readVMInfo(ctx, vmID, vmDisks|vmState)
	if err != nil {
		return 0, 0, false, &detachObservationError{"vm_info_error", err}
	}
	if err := verifyVMName(info, vmName); err != nil {
		return 0, 0, false, &detachObservationError{"vm_identity", err}
	}
	// Generic HOTPLUG retains the existing guarded retry path. Explicit
	// transfer phases must not be mistaken for a capacity or identity failure.
	if state := vm.LCMState(info.LCMStateRaw); state != vm.Hotplug && isActiveHotplugTransferLCMState(state) {
		return 0, 0, false, &HotplugTransferInProgressError{LCMState: state.String()}
	}
	diskID, disk, err := volumeDiskFromVM(info, volumeID, vmID, true)
	if err != nil {
		var conflict *diskImageConflict
		reason := "disk_identity"
		switch {
		case errors.Is(err, ErrAttachmentNotFound):
			return 0, 0, false, err
		case errors.As(err, &conflict):
			reason = "serial_mismatch"
		case strings.Contains(err.Error(), "multiple disks"), strings.Contains(err.Error(), "claimed by multiple records"):
			reason = "disk_not_unique"
		}
		return 0, 0, false, &detachObservationError{reason, err}
	}
	if !usedImageState(img.State(image.StateRaw)) || !slices.Contains(image.VMs.ID, vmID) {
		return 0, 0, false, &detachObservationError{"image_ownership", errors.New("image state or ownership does not verify the selected detach disk")}
	}
	if expectedBackend != nil {
		if err := p.verifyObservedAttachmentBackend(ctx, image, *disk, *expectedBackend); err != nil {
			return 0, 0, false, &detachObservationError{"backend_unverified", err}
		}
	}
	if target != "" {
		currentTarget, err := verifiedDiskTarget(info.Template.GetDisks(), *disk)
		if err != nil {
			return 0, 0, false, &detachObservationError{"target_unverified", err}
		}
		if image.RunningVMs != 1 || len(image.VMs.ID) != 1 || image.VMs.ID[0] != vmID || strings.TrimSpace(currentTarget) != target {
			return 0, 0, false, &detachObservationError{"census_mismatch", fmt.Errorf("final image %d owner or VM %d disk target differs from the census", volumeID, vmID)}
		}
	}
	completed, hotplugBusy, err := resolveDetachVolumeSizeBytes(info, *disk)
	if err != nil || completed <= 0 {
		reason := "capacity_unverified"
		prev, _ := disk.Get("SIZE_PREV")
		_, lcm, stateErr := info.State()
		switch {
		case strings.TrimSpace(prev) != "":
			reason = "size_prev"
		case err != nil && err.Error() == "disk resize remains pending", strings.Contains(lcm.String(), "RESIZE"):
			reason = "resize_pending"
		case hotplugBusy:
			reason = "hotplug_busy"
		case stateErr != nil || (err != nil && strings.Contains(err.Error(), "eligible detach state")):
			reason = "vm_state"
		}
		return 0, 0, false, &detachObservationError{reason, &datastoreConfigError{message: fmt.Sprintf("completed capacity is not verified for image %d on VM %d: %v", volumeID, vmID, err)}}
	}
	if completed != size {
		return 0, 0, false, &detachObservationError{"capacity_unverified", &datastoreConfigError{message: fmt.Sprintf("disk capacity %d differs from durable image capacity %d; verify expansion and persist capacity before detaching", completed, size)}}
	}
	return diskID, completed, hotplugBusy, nil
}

func detachOwnershipLagMatches(metadata *VolumeAttachmentMetadata, imageID, nodeID int, vmName string) bool {
	if metadata == nil || metadata.ImageID != imageID || metadata.RequestedNodeID != nodeID ||
		metadata.requestedVMName != vmName || metadata.AttachedToRequestedNode ||
		metadata.ImageRunningVMs != len(metadata.ImageVMIDs) || !usedImageState(img.State(metadata.ImageStateRaw)) {
		return false
	}
	if len(metadata.ImageVMIDs) == 0 {
		return len(metadata.DiskRecords) == 0
	}
	if len(metadata.ImageVMIDs) != len(metadata.DiskRecords)+1 || !slices.Contains(metadata.ImageVMIDs, nodeID) {
		return false
	}
	return !slices.ContainsFunc(metadata.DiskRecords, func(disk VolumeDiskRecord) bool {
		return !slices.Contains(metadata.ImageVMIDs, disk.NodeID)
	})
}
