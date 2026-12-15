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
	gocaerrors "github.com/OpenNebula/one/src/oca/go/src/goca/errors"
	"github.com/OpenNebula/one/src/oca/go/src/goca/parameters"
	img "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/image"
	imk "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/image/keys"
	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/shared"
	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/vm"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
	"slices"
	"strconv"
	"strings"
	"time"
)

// ImageInUseError reports a persistent-image conflict. Owners are observations
// from before dispatch, never authorization to detach another VM's disk.
type ImageInUseError struct {
	ImageID        int
	VMID           int
	ObservedOwners []int
	cause          error
}

func (e *ImageInUseError) Error() string {
	message := fmt.Sprintf("cannot attach persistent image %d to VM %d: already in use", e.ImageID, e.VMID)
	if len(e.ObservedOwners) != 0 {
		message += fmt.Sprintf(" (previously observed owner VMs %v)", e.ObservedOwners)
	}
	return message
}

func (e *ImageInUseError) Unwrap() error { return e.cause }

func (e *ImageInUseError) GRPCStatus() *status.Status {
	return providerStatus(codes.FailedPrecondition, e.Error(), "image_already_in_use")
}

func (p *PersistentDiskVolumeProvider) AttachVolume(ctx context.Context, volume string, node string, immutable bool, params map[string]string) error {
	dispatch, _ := ctx.Value(replacementAttachKey{}).(*ReplacementAttachDispatch)
	attempt := ""
	if dispatch != nil {
		attempt = dispatch.attempt
		dispatch.definitelyIdle = true
	}

	nodeID, vmName, _, err := resolveNodeVM(ctx, p.ctrl, node)
	if err != nil || nodeID == -1 {
		return fmt.Errorf("failed to check if node exists: %w", err)
	}

	volumeImage, sizeBytes, err := p.resolveAttachImage(ctx, volume)
	if err != nil {
		return fmt.Errorf("failed to check if volume exists: %w", err)
	}
	volumeID := volumeImage.ID
	hotplugTimeout := p.ComputeHotplugTimeout(sizeBytes)

	report, err := p.inspectAttachmentEnvironmentForImage(ctx, volumeImage, nodeID, vmName)
	if err != nil {
		return err
	}
	if report != nil {
		klog.V(1).InfoS("Validated volume attachment environment",
			"volumeID", volumeID,
			"nodeID", nodeID,
			"imageDatastoreID", report.ImageDatastore.ID,
			"imageDatastoreName", report.ImageDatastore.Name,
			"imageDatastoreType", report.ImageDatastore.Type,
			"backendProfile", report.ImageDatastore.Backend,
			"deploymentMode", report.DeploymentMode)
		if report.SystemDatastore != nil {
			klog.V(1).InfoS("Resolved target system datastore for attachment",
				"volumeID", volumeID,
				"nodeID", nodeID,
				"systemDatastoreID", report.SystemDatastore.ID,
				"systemDatastoreName", report.SystemDatastore.Name,
				"systemDatastoreTMMAD", report.SystemDatastore.TMMad)
		}
		for _, warning := range report.Warnings {
			klog.Warningf("volume %s attach validation warning: %s", volume, warning)
		}
	}
	effectiveParams, migrateImageDevPrefix, err := p.prepareAttachDiskParams(ctx, volume, volumeImage, nodeID, vmName, params, report)
	if err != nil {
		return err
	}
	var hostArtifactTarget *HostArtifactAttachmentTarget
	authorize, _ := ctx.Value(attachAuthorizationKey{}).(func(context.Context, *HostArtifactAttachmentTarget) error)
	klog.V(1).InfoS("Computed dynamic hotplug timeout for attach",
		"volume", volume,
		"node", node,
		"sizeBytes", sizeBytes,
		"timeout", hotplugTimeout)

	refresh := func(ctx context.Context) error {
		image, _, err := p.resolveAttachImage(ctx, volume)
		if err != nil || image.ID != volumeID {
			return status.Error(codes.Unavailable, "retry attachment image is unverified")
		}
		fresh, err := p.inspectAttachmentEnvironmentForImage(ctx, image, nodeID, vmName)
		if err != nil {
			return status.Error(codes.Unavailable, "retry attachment environment is unverified")
		}
		volumeImage, report = image, fresh
		effectiveParams, migrateImageDevPrefix, err = p.prepareAttachDiskParams(ctx, volume, image, nodeID, vmName, params, report)
		return err
	}
	var preAttachVMError string
	var attemptStartedAt time.Time
	attachDisk := func(ctx context.Context) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Refresh the baseline on each retry, before the final mutation checks.
		if hostArtifactCandidateDeployment(report) {
			preAttachVMError = strings.TrimSpace(p.latestVMError(ctx, nodeID))
			attemptStartedAt = time.Now().UTC()
		}
		verify := func() error {
			return p.verifyPublishMutation(ctx, nodeID, volumeID, vmName, func() error {
				var err error
				hostArtifactTarget, err = p.hostArtifactAttachmentTargetForResolved(ctx, volume, node, volumeID, nodeID, vmName, effectiveParams, report)
				if ctxErr := ctx.Err(); ctxErr != nil {
					return ctxErr
				}
				if err != nil {
					return status.Error(codes.Unavailable, "host artifact attachment target is unverified")
				}
				if authorize != nil {
					return authorize(ctx, hostArtifactTarget)
				}
				return nil
			})
		}
		if err := verify(); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if migrateImageDevPrefix != "" {
			if err := p.reconcileImageDevPrefix(ctx, volumeImage, volumeID, migrateImageDevPrefix); err != nil {
				return status.Errorf(codes.Unavailable, "failed to migrate image %d DEV_PREFIX to %q for volume %s: %v", volumeID, migrateImageDevPrefix, volume, err)
			}
			// The prefix is durable even when attach fails. Verify the merge
			// and re-authorize the independently mutable disk attachment.
			if err := refresh(ctx); err != nil {
				return err
			}
			prefix, err := volumeImage.Template.Get(imk.DevPrefix)
			if err != nil || !strings.EqualFold(strings.TrimSpace(prefix), "sd") || effectiveParams["devPrefix"] != "sd" {
				return status.Error(codes.Unavailable, "image DEV_PREFIX migration is unverified")
			}
			if err := verify(); err != nil {
				return err
			}
		}
		disk := shared.NewDisk()
		disk.Add(shared.ImageID, volumeID)
		disk.Add(shared.Serial, fmt.Sprintf("onecsi-%d", volumeID))
		if attempt != "" {
			disk.Add(attachAttemptField, attempt)
		}
		addDiskParams(disk, effectiveParams)
		if immutable {
			disk.Add("READONLY", "YES")
		}

		if err := ctx.Err(); err != nil {
			return err
		}
		if dispatch != nil {
			dispatch.definitelyIdle = false
		}
		err := p.ctrl.VM(nodeID).DiskAttachContext(ctx, disk.String())
		CloseClientErrorResponse(err)
		if dispatch != nil {
			var refusal *gocaerrors.ResponseError
			authRefused := errors.As(err, &refusal) && strings.TrimSpace(refusal.Msg) != "" &&
				(refusal.Code == gocaerrors.OneAuthenticationError || refusal.Code == gocaerrors.OneAuthorizationError)
			dispatch.definitelyIdle = authRefused || isDefinitiveHotplugRefusal(err)
		}
		if transfer := hotplugTransferRefusal(err); transfer != nil {
			return transfer
		}
		var response *gocaerrors.ResponseError
		if errors.As(err, &response) {
			conflict := fmt.Sprintf("[one.vm.attach] Cannot acquire image %d, it is persistent and already in use", volumeID)
			if strings.HasPrefix(strings.TrimSpace(response.Msg), conflict) {
				return &ImageInUseError{ImageID: volumeID, VMID: nodeID, ObservedOwners: slices.Clone(volumeImage.VMs.ID), cause: err}
			}
		}
		return err
	}

	attachErr := attachDisk(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	if status.Code(attachErr) == codes.Unavailable || status.Code(attachErr) == codes.FailedPrecondition {
		return attachErr
	}
	if attachErr != nil && !isHotplugStateError(attachErr) {
		if attempt != "" {
			return status.Error(codes.Unavailable, "replacement attach outcome is unverified")
		}
		if conflict, ok := p.classifyHostArtifactConflict(ctx, nodeID, report, hostArtifactTarget, attachErr, preAttachVMError, attemptStartedAt); ok {
			return conflict
		}
		return fmt.Errorf("failed to attach volume %s to node %s: %w",
			volume, node, attachErr)
	}

	var retryAttach func(context.Context) error
	if attachErr != nil {
		if attempt != "" {
			return status.Error(codes.Unavailable, "replacement attach outcome is unverified")
		}
		if dispatch != nil {
			return status.Error(codes.Unavailable, "attach outcome is unverified")
		}
		retryAttach = func(ctx context.Context) error {
			if err := refresh(ctx); err != nil {
				return err
			}
			return attachDisk(ctx)
		}
	}

	if err := p.waitForAttachState(ctx, hotplugTimeout, p.hotplugPollWait, func(ctx context.Context) (bool, bool, error) {
		return p.observePinnedAttachState(ctx, volume, volumeID, nodeID, vmName)
	}, retryAttach, volume, node); err != nil {
		if status.Code(err) == codes.Unavailable || status.Code(err) == codes.FailedPrecondition || ctx.Err() != nil {
			return err
		}
		if conflict, ok := p.classifyHostArtifactConflict(ctx, nodeID, report, hostArtifactTarget, err, preAttachVMError, attemptStartedAt); ok {
			return conflict
		}
		if vmError := strings.TrimSpace(p.latestVMError(ctx, nodeID)); currentVMError(vmError, preAttachVMError, attemptStartedAt) {
			err = fmt.Errorf("%w (latest OpenNebula VM error: %s)", err, vmError)
		}
		if attachErr != nil {
			return fmt.Errorf("%w (initial attach error: %w)", err, attachErr)
		}
		return err
	}
	if attempt != "" {
		return nil
	}
	return p.restoreVolumeCapacity(ctx, volume, volumeID, attachmentVMIdentity{id: nodeID, name: vmName, lookupName: node})
}

func (p *PersistentDiskVolumeProvider) InspectHostArtifactAttachmentTarget(ctx context.Context, volume string, node string, params map[string]string) (*HostArtifactAttachmentTarget, error) {
	nodeID, vmName, _, err := resolveNodeVM(ctx, p.ctrl, node)
	if err != nil || nodeID == -1 {
		return nil, fmt.Errorf("failed to check if node exists: %w", err)
	}

	volumeID, _, err := p.VolumeExists(ctx, volume)
	if err != nil || volumeID == -1 {
		return nil, fmt.Errorf("failed to check if volume exists: %w", err)
	}

	report, err := p.inspectAttachmentEnvironment(ctx, volumeID, nodeID, vmName)
	if err != nil {
		return nil, err
	}
	effectiveParams := make(map[string]string, len(params)+1)
	for k, v := range params {
		effectiveParams[k] = v
	}
	policy := p.attachDiskBusPolicy(ctx, volume)
	devPrefix, err := ValidateDevPrefix(effectiveParams["devPrefix"])
	if err == nil && devPrefix != "" {
		effectiveParams["devPrefix"] = devPrefix
	} else if err == nil {
		if defPrefix, defErr := ValidateDevPrefix(policy.DefaultDevPrefix); defErr == nil && defPrefix != "" {
			devPrefix = defPrefix
			effectiveParams["devPrefix"] = devPrefix
		}
	}
	if policy.VirtioSCSIMigrationOverride && report != nil && report.VMVirtioSCSI.Observed && report.VMVirtioSCSI.HasVirtioSCSIController && (devPrefix == "" || devPrefix == "vd") {
		effectiveParams["devPrefix"] = "sd"
		delete(effectiveParams, "virtioBLKQueues")
	}
	return p.hostArtifactAttachmentTargetForResolved(ctx, volume, node, volumeID, nodeID, vmName, effectiveParams, report)
}

func (p *PersistentDiskVolumeProvider) hostArtifactAttachmentTargetForResolved(ctx context.Context, volume, node string, volumeID, nodeID int, vmName string, params map[string]string, report *DatastoreEnvironmentReport) (*HostArtifactAttachmentTarget, error) {
	if !hostArtifactCandidateDeployment(report) {
		return nil, nil
	}
	vmInfo, err := p.readVMInfo(ctx, nodeID, vmDisks|vmHistory)
	if err != nil {
		return nil, fmt.Errorf("failed to inspect node %d for host artifact target: %w", nodeID, err)
	}

	if err := verifyVMName(vmInfo, vmName); err != nil {
		return nil, err
	}

	history := latestHistoryRecord(vmInfo)
	if history == nil || history.DSID != report.SystemDatastore.ID {
		return nil, fmt.Errorf("%w: VM system datastore history changed", ErrConflictingAttachmentEvidence)
	}
	diskID := nextAvailableDiskID(vmInfo)
	target := nextAvailableDiskTarget(vmInfo, params)
	candidate := &HostArtifactAttachmentTarget{
		VolumeHandle: volume,
		ImageID:      volumeID,
		NodeName:     node,
		VMID:         nodeID,
		DiskID:       diskID,
		Target:       target,
	}
	if diskID > 0 {
		candidate.LVName = fmt.Sprintf("lv-one-%d-%d", nodeID, diskID)
	}
	if report != nil && report.SystemDatastore != nil {
		candidate.SystemDatastoreID = report.SystemDatastore.ID
		candidate.SystemDatastoreName = report.SystemDatastore.Name
		candidate.SystemDatastoreTM = report.SystemDatastore.TMMad
	}
	candidate.HostID = history.HID
	candidate.HostName = history.Hostname
	return candidate, nil
}

func (p *PersistentDiskVolumeProvider) classifyHostArtifactConflict(ctx context.Context, nodeID int, report *DatastoreEnvironmentReport, target *HostArtifactAttachmentTarget, cause error, preAttachVMError string, attemptStartedAt time.Time) (*HostArtifactConflictError, bool) {
	if !hostArtifactCandidateDeployment(report) {
		return nil, false
	}
	candidate := HostArtifactAttachmentTarget{}
	if target != nil {
		candidate = *target
	}
	if conflict, ok := HostArtifactConflictFromMessage(causeMessage(cause), candidate, cause); ok {
		return conflict, true
	}
	vmError := strings.TrimSpace(p.latestVMError(ctx, nodeID))
	if !currentVMError(vmError, preAttachVMError, attemptStartedAt) {
		return nil, false
	}
	return HostArtifactConflictFromMessage(vmError, candidate, cause)
}

func (p *PersistentDiskVolumeProvider) latestVMError(ctx context.Context, nodeID int) string {
	vmInfo, err := p.ctrl.VM(nodeID).InfoContext(ctx, true)
	CloseClientErrorResponse(err)
	if err != nil {
		return ""
	}
	if value, err := vmInfo.UserTemplate.GetStr("ERROR"); err == nil {
		return value
	}
	return ""
}

func hostArtifactCandidateDeployment(report *DatastoreEnvironmentReport) bool {
	if report == nil || report.SystemDatastore == nil {
		return false
	}
	tm := strings.ToLower(strings.TrimSpace(report.SystemDatastore.TMMad))
	return report.DeploymentMode == DeploymentModeSSH &&
		(strings.Contains(tm, "lvm") || strings.Contains(tm, "fs_lvm"))
}

func nextAvailableDiskID(vmInfo *vm.VM) int {
	if vmInfo == nil {
		return 0
	}
	used := map[int]struct{}{}
	for _, disk := range vmInfo.Template.GetDisks() {
		if diskID, err := disk.GetI(shared.DiskID); err == nil && diskID >= 0 {
			used[diskID] = struct{}{}
		}
	}
	if raw, err := vmInfo.Template.GetStrFromVec("CONTEXT", "DISK_ID"); err == nil {
		if diskID, convErr := strconv.Atoi(strings.TrimSpace(raw)); convErr == nil && diskID >= 0 {
			used[diskID] = struct{}{}
		}
	}
	for diskID := 0; diskID < 512; diskID++ {
		if _, ok := used[diskID]; !ok {
			return diskID
		}
	}
	return len(used)
}

func nextAvailableDiskTarget(vmInfo *vm.VM, params map[string]string) string {
	prefix := "sd"
	if params != nil && strings.TrimSpace(params["devPrefix"]) != "" {
		prefix = strings.TrimSpace(params["devPrefix"])
	}
	used := map[int]struct{}{}
	if vmInfo != nil {
		for _, disk := range vmInfo.Template.GetDisks() {
			target, err := disk.Get(shared.TargetDisk)
			if err != nil {
				continue
			}
			if index, ok := linuxDiskTargetIndex(strings.TrimSpace(target), prefix); ok {
				used[index] = struct{}{}
			}
		}
		if raw, err := vmInfo.Template.GetStrFromVec("CONTEXT", "TARGET"); err == nil {
			if index, ok := linuxDiskTargetIndex(strings.TrimSpace(raw), prefix); ok {
				used[index] = struct{}{}
			}
		}
	}
	for index := 0; index < 512; index++ {
		if _, ok := used[index]; !ok {
			return prefix + linuxDiskLetters(index)
		}
	}
	return ""
}

func linuxDiskTargetIndex(target, prefix string) (int, bool) {
	target = strings.ToLower(strings.TrimSpace(target))
	prefix = strings.ToLower(strings.TrimSpace(prefix))
	if prefix == "" || !strings.HasPrefix(target, prefix) {
		return 0, false
	}
	suffix := strings.TrimPrefix(target, prefix)
	if suffix == "" {
		return 0, false
	}
	index := 0
	for _, char := range suffix {
		if char < 'a' || char > 'z' {
			return 0, false
		}
		index = index*26 + int(char-'a'+1)
	}
	return index - 1, true
}

func linuxDiskLetters(index int) string {
	if index < 0 {
		index = 0
	}
	letters := ""
	for {
		remainder := index % 26
		letters = string(rune('a'+remainder)) + letters
		index = index/26 - 1
		if index < 0 {
			break
		}
	}
	return letters
}

func (p *PersistentDiskVolumeProvider) resolveAttachImage(ctx context.Context, volume string) (*img.Image, int64, error) {
	id, known := ctx.Value(expectedImageIdentity{}).(int)
	var err error
	if !known {
		id, err = p.lookupImageID(ctx, volume)
		if err != nil {
			return nil, 0, err
		}
	}
	info, err := p.readScopedImageInfo(ctx, id, "ID", "NAME", "DATASTORE_ID")
	if err != nil {
		return nil, 0, err
	}
	if info.ID != id || info.Name != volume {
		return nil, 0, fmt.Errorf("image information differs from the expected ID or handle")
	}
	size, err := effectiveImageSize(info)
	if err != nil {
		return nil, 0, err
	}
	if size <= 0 {
		return nil, 0, fmt.Errorf("volume %s size is unavailable", volume)
	}
	return info, size, nil
}

func (p *PersistentDiskVolumeProvider) observePinnedAttachState(ctx context.Context, volume string, volumeID, nodeID int, vmName string) (bool, bool, error) {
	imageBefore, err := p.readAttachmentImageInfo(ctx, volumeID)
	if err != nil {
		return false, false, err
	}
	if imageBefore.ID != volumeID || imageBefore.Name != volume {
		return false, false, fmt.Errorf("%w: image attachment metadata returned a different identity", ErrConflictingAttachmentEvidence)
	}

	vmInfo, err := p.readVMInfo(ctx, nodeID, vmDisks|vmState)
	if err != nil {
		return false, false, fmt.Errorf("failed to get VM info: %w", err)
	}
	if err := verifyVMName(vmInfo, vmName); err != nil {
		return false, false, err
	}
	ready, err := hotplugReady(vmInfo)
	if err != nil {
		return false, false, err
	}

	disks := vmInfo.Template.GetDisks()
	attachedToNode := false
	var incompleteDiskErr error
	for _, disk := range disks {
		matches, matchErr := attachmentDiskImage(disk, volumeID)
		if matchErr != nil {
			if errors.Is(matchErr, ErrConflictingAttachmentEvidence) {
				return false, ready, matchErr
			}
			incompleteDiskErr = matchErr
		}
		if !matches {
			continue
		}
		if _, recErr := attachmentDiskRecord(vmInfo, disks, disk, volumeID); recErr != nil {
			return false, ready, recErr
		}
		if attachedToNode {
			return false, ready, fmt.Errorf("%w: image %d has multiple disks on VM %d", ErrConflictingAttachmentEvidence, volumeID, nodeID)
		}
		attachedToNode = true
	}
	if incompleteDiskErr != nil {
		return false, ready, incompleteDiskErr
	}

	imageAfter, err := p.readAttachmentImageInfo(ctx, volumeID)
	if err != nil {
		return false, ready, err
	}
	if imageAfter.ID != volumeID || imageAfter.Name != volume {
		return false, ready, fmt.Errorf("%w: image attachment metadata returned a different identity", ErrConflictingAttachmentEvidence)
	}
	if imageAfter.StateRaw != imageBefore.StateRaw || imageAfter.RunningVMs != imageBefore.RunningVMs || !slices.Equal(imageAfter.VMs.ID, imageBefore.VMs.ID) {
		return false, ready, fmt.Errorf("%w: %w: image ownership changed during attachment check", ErrConflictingAttachmentEvidence, errAttachmentOwnershipLag)
	}
	imageOwnsNode := slices.Contains(imageAfter.VMs.ID, nodeID)
	if attachedToNode != imageOwnsNode {
		return false, ready, fmt.Errorf("%w: %w: image usage disagrees with observed VM %d attachment", ErrConflictingAttachmentEvidence, errAttachmentOwnershipLag, nodeID)
	}
	for _, ownerVMID := range imageAfter.VMs.ID {
		if ownerVMID == nodeID {
			continue
		}
		otherVM, err := p.readVMInfo(ctx, ownerVMID, vmDisks)
		if err != nil {
			if IsAuthoritativeVolumeAbsence(err) {
				return false, ready, fmt.Errorf("%w: %w: image usage contradicts observed VM attachments", ErrConflictingAttachmentEvidence, errAttachmentOwnershipLag)
			}
			return false, ready, err
		}
		if _, _, err := volumeDiskFromVM(otherVM, volumeID, ownerVMID, true); err != nil {
			if errors.Is(err, ErrAttachmentNotFound) {
				return false, ready, fmt.Errorf("%w: %w: image usage contradicts observed VM attachments", ErrConflictingAttachmentEvidence, errAttachmentOwnershipLag)
			}
			return false, ready, err
		}
	}
	return attachedToNode, ready, nil
}

func (p *PersistentDiskVolumeProvider) inspectAttachmentEnvironment(ctx context.Context, volumeID, nodeID int, vmName string) (*DatastoreEnvironmentReport, error) {
	imageInfo, err := p.readScopedImageInfo(ctx, volumeID, "ID", "DATASTORE_ID")
	if err != nil {
		return nil, fmt.Errorf("failed to inspect image %d before attach: %w", volumeID, err)
	}
	if imageInfo.ID != volumeID {
		return nil, fmt.Errorf("image identity changed before attach")
	}
	return p.inspectAttachmentEnvironmentForImage(ctx, imageInfo, nodeID, vmName)
}

func (p *PersistentDiskVolumeProvider) inspectAttachmentEnvironmentForImage(ctx context.Context, imageInfo *img.Image, nodeID int, vmName string) (*DatastoreEnvironmentReport, error) {
	if imageInfo == nil || imageInfo.DatastoreID == nil {
		var volumeID int
		if imageInfo != nil {
			volumeID = imageInfo.ID
		}
		return nil, &datastoreConfigError{message: fmt.Sprintf("volume %d does not expose a source datastore ID", volumeID)}
	}

	datastorePool, err := readDatastoreAuthorityPool(ctx, p.ctrl)
	if err != nil {
		return nil, fmt.Errorf("failed to inspect datastores before attach: %w", err)
	}

	imageDatastore, err := selectDatastoreAuthority(datastorePool, *imageInfo.DatastoreID, false)
	if err != nil {
		return nil, err
	}

	report := &DatastoreEnvironmentReport{
		ImageDatastore: datastoreFromSchema(imageDatastore),
		DeploymentMode: DeploymentModeUnknown,
	}

	vmInfo, err := p.readVMInfo(ctx, nodeID, vmDisks|vmHistory)
	if err != nil {
		return nil, fmt.Errorf("failed to inspect node %d before attach: %w", nodeID, err)
	}

	if err := verifyVMName(vmInfo, vmName); err != nil {
		return nil, err
	}
	if len(vmInfo.Template.Elements) > 0 {
		report.VMVirtioSCSI = InspectVMVirtioSCSI(vmInfo)
	}

	systemDatastoreID, err := latestHistoryDatastoreID(vmInfo)
	if err != nil {
		return nil, err
	}

	systemDatastore, err := selectDatastoreAuthority(datastorePool, systemDatastoreID, false)
	if err != nil {
		return nil, err
	}

	normalizedSystemDatastore := datastoreFromSchema(systemDatastore)
	report.SystemDatastore = &normalizedSystemDatastore
	report.DeploymentMode = resolveDeploymentMode(systemDatastore)

	if err := validateCompatibleSystemDatastore(imageDatastore, systemDatastoreID); err != nil {
		return nil, err
	}
	if err := validateAttachmentDatastorePair(imageDatastore, systemDatastore); err != nil {
		return nil, err
	}
	if report.ImageDatastore.Type == datastoreTypeCeph && report.DeploymentMode == DeploymentModeSSH {
		report.Warnings = append(report.Warnings, "target VM is using an SSH system datastore; OpenNebula SSH mode limitations apply to Ceph-backed images")
	}
	return report, nil
}

func (p *PersistentDiskVolumeProvider) prepareAttachDiskParams(ctx context.Context, volume string, volumeImage *img.Image, nodeID int, vmName string, params map[string]string, report *DatastoreEnvironmentReport) (map[string]string, string, error) {
	effective := make(map[string]string, len(params)+1)
	for k, v := range params {
		effective[k] = v
	}
	if discardRaw, present := effective["discard"]; present {
		discard, err := ValidateDiscardParam(discardRaw)
		if err != nil {
			return nil, "", err
		}
		if discard != "" {
			effective["discard"] = discard
		} else {
			delete(effective, "discard")
		}
	}

	policy := p.attachDiskBusPolicy(ctx, volume)
	devPrefix, err := ValidateDevPrefix(effective["devPrefix"])
	if err != nil {
		return nil, "", err
	}
	if devPrefix != "" {
		effective["devPrefix"] = devPrefix
	} else {
		defaultPrefix, err := ValidateDevPrefix(policy.DefaultDevPrefix)
		if err != nil {
			return nil, "", err
		}
		if defaultPrefix != "" {
			devPrefix = defaultPrefix
			effective["devPrefix"] = devPrefix
		}
	}

	imageDevPrefix := ""
	if volumeImage != nil {
		if rawImgPrefix, err := volumeImage.Template.Get(imk.DevPrefix); err == nil {
			if normImgPrefix, normErr := ValidateDevPrefix(rawImgPrefix); normErr == nil {
				imageDevPrefix = normImgPrefix
			}
		}
	}
	guardDevPrefix := devPrefix
	if guardDevPrefix == "" {
		guardDevPrefix = imageDevPrefix
	}

	scsiStatus := VMVirtioSCSIStatus{}
	if report != nil {
		scsiStatus = report.VMVirtioSCSI
	}

	migrateImageDevPrefix := ""
	if DevPrefixMigrationRequested(ctx, volume) && imageDevPrefix == "sd" && (guardDevPrefix == "vd" || guardDevPrefix == "sd") {
		if !scsiStatus.Observed || !scsiStatus.HasVirtioSCSIController {
			return nil, "", status.Error(codes.FailedPrecondition, "migrated image requires virtio-scsi")
		}
		guardDevPrefix = "sd"
		effective["devPrefix"] = "sd"
		delete(effective, "virtioBLKQueues")
	}
	if policy.VirtioSCSIMigrationOverride && (guardDevPrefix == "" || guardDevPrefix == "vd") {
		switch {
		case !scsiStatus.Observed:
			if policy.Q35SCSIGuardMode == Q35SCSIGuardModeStrict {
				return nil, "", status.Errorf(codes.FailedPrecondition,
					"cannot evaluate virtio-scsi migration override for volume %s onto VM %s (ID %d) in strict mode: VM template was not observed",
					volume, vmName, nodeID)
			}
			klog.Warningf("Skipping virtio-scsi migration override for volume %s onto VM %s (ID %d): VM template was not observed", volume, vmName, nodeID)
		case scsiStatus.HasVirtioSCSIController:
			if DevPrefixMigrationRequested(ctx, volume) {
				klog.InfoS("Applying per-volume virtio-scsi migration", "volume", volume, "node", vmName, "vmID", nodeID, "from", guardDevPrefix, "to", "sd", "annotation", MigrateDevPrefixAnnotation)
			}
			if imageDevPrefix != "sd" {
				migrateImageDevPrefix = "sd"
			}
			guardDevPrefix = "sd"
			effective["devPrefix"] = "sd"
			delete(effective, "virtioBLKQueues")
		case scsiStatus.IsQ35Risk() && policy.Q35SCSIGuardMode == Q35SCSIGuardModeStrict:
			return nil, "", status.Errorf(codes.FailedPrecondition, "%s", formatQ35SCSIGuardMessage("migrate", volume, vmName, nodeID, scsiStatus))
		default:
			klog.Warningf("Skipping virtio-scsi migration override for volume %s on VM %s (ID %d): configure OS=[SD_DISK_BUS=\"scsi\"] and FEATURES=[VIRTIO_SCSI_QUEUES=\"auto\"] to avoid SATA fallback", volume, vmName, nodeID)
		}
	}

	if guardDevPrefix == "sd" {
		if !scsiStatus.Observed {
			if policy.Q35SCSIGuardMode == Q35SCSIGuardModeStrict {
				return nil, "", status.Errorf(codes.FailedPrecondition,
					"cannot attach devPrefix=sd volume %s to VM %s (ID %d) in strict mode: VM template was not observed",
					volume, vmName, nodeID)
			}
		} else if scsiStatus.IsQ35Risk() && !scsiStatus.HasVirtioSCSIController {
			msg := formatQ35SCSIGuardMessage("attach", volume, vmName, nodeID, scsiStatus)
			switch policy.Q35SCSIGuardMode {
			case Q35SCSIGuardModeStrict:
				return nil, "", status.Error(codes.FailedPrecondition, msg)
			case Q35SCSIGuardModeWarn:
				if report != nil {
					report.Warnings = append(report.Warnings, msg)
				}
				klog.Warningf("volume %s attach validation warning: %s", volume, msg)
			}
		} else if scsiStatus.HasVirtioSCSIController {
			if scsiStatus.VirtioSCSIQueues == "" {
				klog.V(1).InfoS("VM exposes virtio-scsi without explicit FEATURES/VIRTIO_SCSI_QUEUES; consider setting VIRTIO_SCSI_QUEUES=\"auto\" for multi-queue SCSI performance",
					"volume", volume, "node", vmName, "vmID", nodeID)
			} else if _, qErr := ValidateVirtioSCSIQueues(scsiStatus.VirtioSCSIQueues); qErr != nil {
				msg := fmt.Sprintf("VM %s (ID %d) has invalid FEATURES/VIRTIO_SCSI_QUEUES=%q (%v)", vmName, nodeID, scsiStatus.VirtioSCSIQueues, qErr)
				if report != nil {
					report.Warnings = append(report.Warnings, msg)
				}
				klog.Warningf("volume %s attach validation warning: %s", volume, msg)
			}
		}
	}

	return effective, migrateImageDevPrefix, nil
}

func formatQ35SCSIGuardMessage(action, volume, vmName string, nodeID int, scsi VMVirtioSCSIStatus) string {
	machineDesc := fmt.Sprintf("q35 VM %s (ID %d)", vmName, nodeID)
	if scsi.ImplicitQ35 {
		machineDesc = fmt.Sprintf("VM %s (ID %d) with unset OS/MACHINE (arch=%q; cold-boots as q35 on OpenNebula 7.4.2)", vmName, nodeID, scsi.Arch)
	}
	notes := ""
	if scsi.HasRawVirtioSCSIController {
		notes += "; RAW virtio-scsi controller alone does not switch OpenNebula sd* attachments away from SATA"
	}
	if scsi.LegacyContextHDA {
		notes += "; CONTEXT/TARGET=\"hda\" indicates legacy i440fx config until cold reboot"
	}
	if action == "migrate" {
		return fmt.Sprintf("cannot migrate volume %s to devPrefix=sd on %s: OS/SD_DISK_BUS is %q (expected \"scsi\")%s; set OS=[SD_DISK_BUS=\"scsi\"] and FEATURES=[VIRTIO_SCSI_QUEUES=\"auto\"]",
			volume, machineDesc, scsi.SDDiskBus, notes)
	}
	return fmt.Sprintf("attaching devPrefix=sd volume %s to %s without OS/SD_DISK_BUS=\"scsi\" (observed %q)%s: libvirt will attach sd* to the 6-port SATA/AHCI controller; set OS=[SD_DISK_BUS=\"scsi\"] and FEATURES=[VIRTIO_SCSI_QUEUES=\"auto\"]",
		volume, machineDesc, scsi.SDDiskBus, notes)
}

func (p *PersistentDiskVolumeProvider) reconcileImageDevPrefix(ctx context.Context, volumeImage *img.Image, volumeID int, targetPrefix string) error {
	if p == nil || p.ctrl == nil {
		return fmt.Errorf("OpenNebula controller is not initialized")
	}
	if volumeImage != nil {
		if current, err := volumeImage.Template.Get(imk.DevPrefix); err == nil && strings.EqualFold(strings.TrimSpace(current), targetPrefix) {
			return nil
		}
	}
	err := p.ctrl.Image(volumeID).UpdateContext(ctx, fmt.Sprintf("%s = %q", imk.DevPrefix, targetPrefix), parameters.Merge)
	CloseClientErrorResponse(err)
	return err
}

func addDiskParams(disk *shared.Disk, params map[string]string) {
	isSCSIPrefix := params != nil && strings.EqualFold(strings.TrimSpace(params["devPrefix"]), "sd")
	for key, val := range params {
		if val == "" {
			continue
		}
		switch key {
		case "devPrefix":
			disk.Add(shared.DevPrefix, val)
		case "discard":
			if norm, err := ValidateDiscardParam(val); err == nil && norm != "" {
				disk.Add(shared.Discard, norm)
			}
		case "cache":
			disk.Add(shared.Cache, val)
		case "driver":
			disk.Add(shared.Driver, val)
		case "io":
			disk.Add(shared.IO, val)
		case "ioThread":
			disk.Add(shared.IOThread, val)
		case "virtioBLKQueues":
			if !isSCSIPrefix {
				disk.Add(shared.VirtioBLKQueues, val)
			}
		case "totalBytesSec":
			disk.Add(shared.TotalBytesSec, val)
		case "readBytesSec":
			disk.Add(shared.ReadBytesSec, val)
		case "writeBytesSec":
			disk.Add(shared.WriteBytesSec, val)
		case "totalIOPSSec":
			disk.Add(shared.TotalIOPSSec, val)
		case "readIOPSSec":
			disk.Add(shared.ReadIOPSSec, val)
		case "writeIOPSSec":
			disk.Add(shared.WriteIOPSSec, val)
		case "totalBytesSecMax":
			disk.Add(shared.TotalBytesSecMax, val)
		case "readBytesSecMax":
			disk.Add(shared.ReadBytesSecMax, val)
		case "writeBytesSecMax":
			disk.Add(shared.WriteBytesSecMax, val)
		case "totalIOPSSecMax":
			disk.Add(shared.TotalIOPSSecMax, val)
		case "readIOPSSecMax":
			disk.Add(shared.ReadIOPSSecMax, val)
		case "writeIOPSSecMax":
			disk.Add(shared.WriteIOPSSecMax, val)
		case "totalBytesSecMaxLength":
			disk.Add(shared.TotalBytesSecMaxLength, val)
		case "readBytesSecMaxLength":
			disk.Add(shared.ReadBytesSecMaxLength, val)
		case "writeBytesSecMaxLength":
			disk.Add(shared.WriteBytesSecMaxLength, val)
		case "totalIOPSSecMaxLength":
			disk.Add(shared.TotalIOPSSecMaxLength, val)
		case "readIOPSSecMaxLength":
			disk.Add(shared.ReadIOPSSecMaxLength, val)
		case "writeIOPSSecMaxLength":
			disk.Add(shared.WriteIOPSSecMaxLength, val)
		case "sizeIOPSSec":
			disk.Add(shared.SizeIOPSSec, val)
		}
	}
}

type attachAuthorizationKey struct{}

func WithAttachAuthorization(ctx context.Context, authorize func(context.Context, *HostArtifactAttachmentTarget) error) context.Context {
	return context.WithValue(ctx, attachAuthorizationKey{}, authorize)
}

type publishMutationKey struct{}

type publishMutationAdmission struct {
	volume, node  string
	vmID, imageID int
	verifyNode    func(context.Context) error
}

func WithPublishMutationAuthorization(ctx context.Context, volume, node string, vmID, imageID int, verifyNode func(context.Context) error) context.Context {
	return context.WithValue(ctx, publishMutationKey{}, publishMutationAdmission{volume, node, vmID, imageID, verifyNode})
}

func (p *PersistentDiskVolumeProvider) verifyPublishMutation(ctx context.Context, vmID, imageID int, vmName string, verifyTarget func() error) error {
	admitted, ok := ctx.Value(publishMutationKey{}).(publishMutationAdmission)
	if !ok {
		return verifyTarget()
	}
	if admitted.vmID != vmID || admitted.imageID != imageID {
		return status.Error(codes.Unavailable, "publish mutation target differs from admission")
	}
	currentImage, err := p.lookupImageID(ctx, admitted.volume)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil || currentImage != imageID {
		return status.Error(codes.Unavailable, "publish mutation image identity is unverified")
	}
	image, err := p.readImageInfo(ctx, imageID)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil || image.ID != imageID || image.Name != admitted.volume {
		return status.Error(codes.Unavailable, "publish mutation image identity differs from admission")
	}
	currentVM, currentName, _, err := resolveNodeVM(ctx, p.ctrl, admitted.node)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil || currentVM != vmID || (vmName != "" && vmName != currentName) {
		return status.Error(codes.Unavailable, "publish mutation VM identity is unverified")
	}
	if verifyTarget != nil {
		if err := verifyTarget(); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return admitted.verifyNode(ctx)
}

func (p *PersistentDiskVolumeProvider) waitForAttachState(ctx context.Context, timeout, pollInterval time.Duration, observe func(context.Context) (bool, bool, error), retryAttach func(context.Context) error, volume, node string) error {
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

	lastAttached := false
	lastReady := false
	retryPending := retryAttach != nil

	timedOut := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return &HotplugTimeoutError{
			Operation:            "attach",
			Volume:               volume,
			Node:                 node,
			Timeout:              timeout,
			LastObservedAttached: lastAttached,
			LastObservedReady:    lastReady,
			Cause: fmt.Errorf(
				"timed out after %s waiting for attach of volume %s on node %s (attached=%t ready=%t)",
				timeout,
				volume,
				node,
				lastAttached,
				lastReady,
			),
		}
	}

	for {
		attached, ready, err := poll.observe(ctx, ticker.C, observe, "attach", volume, node)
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
			if retryPending || !errors.Is(err, errAttachmentOwnershipLag) {
				return fmt.Errorf("failed while waiting for attach of volume %s on node %s: %w", volume, node, err)
			}
			attached, ready = false, false
		}

		lastAttached = attached
		lastReady = ready
		if attached && ready && deadlineCtx.Err() == nil {
			return nil
		}

		if retryPending && ready && !attached && deadlineCtx.Err() == nil {
			retryErr := retryAttach(deadlineCtx)
			if errors.As(retryErr, &transfer) {
				return transfer
			}
			if deadlineCtx.Err() != nil {
				return timedOut()
			}
			if retryErr != nil {
				if !isHotplugStateError(retryErr) || status.Code(retryErr) == codes.Unavailable || status.Code(retryErr) == codes.FailedPrecondition {
					return fmt.Errorf("failed to retry attach of volume %s on node %s: %w", volume, node, retryErr)
				}
			} else {
				retryPending = false
			}
		}

		select {
		case <-deadlineCtx.Done():
			return timedOut()
		case <-ticker.C:
		}
	}
}
