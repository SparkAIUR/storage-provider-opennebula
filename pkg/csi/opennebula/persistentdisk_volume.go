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
	"encoding/xml"
	"errors"
	"fmt"
	"github.com/OpenNebula/one/src/oca/go/src/goca/parameters"
	datastoreSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/datastore"
	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/image"
	img "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/image"
	imk "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/image/keys"
	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/vm"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
)

func (p *PersistentDiskVolumeProvider) CreateVolume(ctx context.Context, name string, size int64, owner string, immutable bool, fsType string, params map[string]string, selection DatastoreSelectionConfig) (*VolumeCreateResult, error) {
	if name == "" {
		return nil, fmt.Errorf("volume name cannot be empty")
	}

	if size <= 0 || selection.LimitBytes < 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid disk capacity range")
	}

	sizeMB := size / sizeConversion
	if size%sizeConversion != 0 {
		sizeMB++
	}
	if sizeMB > math.MaxInt64/sizeConversion || sizeMB > int64(math.MaxInt) {
		return nil, status.Error(codes.OutOfRange, "rounded disk capacity exceeds the supported range")
	}
	size = sizeMB * sizeConversion
	if selection.LimitBytes > 0 && size > selection.LimitBytes {
		return nil, status.Error(codes.OutOfRange, "rounded disk capacity exceeds the requested limit")
	}

	if params != nil {
		if rawDiscard, present := params["discard"]; present {
			if _, err := ValidateDiscardParam(rawDiscard); err != nil {
				return nil, err
			}
		}
	}

	candidates, err := p.resolveDiskProvisioningDatastores(ctx, selection)
	if err != nil {
		return nil, err
	}

	tpl := img.NewTemplate()
	tpl.Add(imk.Name, name)
	tpl.Add(imk.Size, int(sizeMB))
	tpl.Add(imk.Persistent, "YES")
	tpl.AddPair(ownerTag, owner)
	if uid := selection.ValidationClaimUID; uid != "" {
		if name != "pvc-"+uid {
			return nil, status.Error(codes.FailedPrecondition, "validation volume name differs from the claim UID")
		}
		if err := tpl.AddPair(validationClaimTag, uid); err != nil {
			return nil, err
		}
	}
	tpl.Add(imk.Type, string(image.Datablock))
	if immutable {
		tpl.Add(imk.PersistentType, "SHAREABLE")
	}
	if fsType != "" {
		tpl.Add(fsTypeTag, fsType)
	}

	rawDevPrefix := ""
	if params != nil {
		rawDevPrefix = params["devPrefix"]
	}
	devPrefix, err := ValidateDevPrefix(rawDevPrefix)
	if err != nil {
		return nil, err
	}
	if devPrefix == "" {
		defaultPrefix, err := ValidateDevPrefix(p.DiskBusPolicy().DefaultDevPrefix)
		if err != nil {
			return nil, err
		}
		devPrefix = defaultPrefix
	}
	if devPrefix == "" {
		devPrefix = "sd"
	}
	tpl.Add(imk.DevPrefix, devPrefix)

	var insufficientCapacity []string
	var candidateErrors []error
	attemptedDatastores := make([]int, 0, len(candidates))
	for _, datastore := range candidates {
		attemptedDatastores = append(attemptedDatastores, datastore.ID)
		if datastore.FreeBytes < size {
			p.selectionRuntime.recordResult(datastore.ID, false)
			insufficientCapacity = append(insufficientCapacity, fmt.Sprintf("%d", datastore.ID))
			continue
		}

		if err := ProvisioningFeasible(ctx, p.ctrl, datastore, p.bridgeIdentities); err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			p.selectionRuntime.recordResult(datastore.ID, false)
			candidateErrors = append(candidateErrors, err)
			continue
		}
		current, err := ReadProvisionedDiskDatastore(ctx, datastore, selection, p.resolveDiskProvisioningDatastores)
		if err != nil {
			return nil, err
		}
		if current.FreeBytes < size {
			p.selectionRuntime.recordResult(datastore.ID, false)
			insufficientCapacity = append(insufficientCapacity, strconv.Itoa(datastore.ID))
			continue
		}
		if selection.Authorize != nil {
			if err := selection.Authorize(ctx, datastore.ID); err != nil {
				if ctxErr := ctx.Err(); ctxErr != nil {
					return nil, ctxErr
				}
				p.selectionRuntime.recordResult(datastore.ID, false)
				candidateErrors = append(candidateErrors, err)
				continue
			}
		}
		if err := selection.CheckSelectedTopology(ctx); err != nil {
			return nil, err
		}
		finishAttempt := p.selectionRuntime.beginAttempt(datastore.ID)
		imageID, err := p.ctrl.Images().CreateContext(ctx, tpl.String(), uint(datastore.ID))
		CloseClientErrorResponse(err)
		finishAttempt()
		if err != nil {
			p.selectionRuntime.recordResult(datastore.ID, false)
			if isInsufficientCapacityError(err) {
				insufficientCapacity = append(insufficientCapacity, fmt.Sprintf("%d", datastore.ID))
				continue
			}

			return nil, fmt.Errorf("failed to create volume on datastore %d: %w", datastore.ID, err)
		}
		p.selectionRuntime.recordResult(datastore.ID, true)

		err = p.waitForResourceStatusContext(ctx, imageID, p.hotplugPolicy.BaseTimeout, p.volumeReadyContext)
		if err != nil {
			return nil, fmt.Errorf("failed to wait for volume readiness: %w", err)
		}

		if uid := selection.ValidationClaimUID; uid != "" {
			if err := p.VerifyValidationDisk(ctx, imageID, datastore.ID, uid); err != nil {
				return nil, err
			}
		}
		if selection.VerifyProvisionedTopology || len(selection.RequiredSystemDatastores) > 0 {
			image, err := p.readScopedImageInfo(ctx, imageID, "ID", "NAME", "DATASTORE_ID", "STATE")
			if err != nil || cloneTargetBoundTo(image, imageID, name, datastore.ID) != nil || image.StateRaw != int(img.Ready) {
				return nil, status.Error(codes.Unavailable, "allocated disk identity or readiness is unverified")
			}
		}
		datastore, err = p.readyDiskDatastore(ctx, datastore, selection)
		if err != nil {
			return nil, err
		}
		return &VolumeCreateResult{
			ImageID:               &imageID,
			Datastore:             datastore,
			CapacityBytes:         size,
			FallbackUsed:          len(attemptedDatastores) > 1,
			AttemptedDatastoreIDs: append([]int(nil), attemptedDatastores...),
		}, nil
	}

	return nil, aggregateCandidateErrors(
		"create volume",
		candidateErrors,
		insufficientCapacity,
		fmt.Sprintf("none of the configured datastores had enough free capacity for %d bytes; attempted datastores: %s", size, strings.Join(insufficientCapacity, ",")),
	)
}

// ErrDeletionPrecondition distinguishes failed authority and absence checks
// from failures of the image deletion RPC itself.
var ErrDeletionPrecondition = errors.New("volume deletion precondition failed")

func (p *PersistentDiskVolumeProvider) DeleteVolume(ctx context.Context, volume string) error {
	expectedID, pinned := ctx.Value(expectedImageIdentity{}).(int)
	vmID, _ := ctx.Value(expectedDeletionVMIdentity{}).(int)
	admission, _ := ctx.Value(volumeDeletionAuthorization{}).(deletionAdmission)
	volumeID, err := p.lookupImageID(ctx, volume)
	if errors.Is(err, ErrVolumeNotFound) {
		if pinned {
			return p.confirmVolumeDeletion(ctx, volume, expectedID, vmID, admission.verify)
		}
		if admission.verify != nil {
			if err := admission.verify(ctx, -1, false); err != nil {
				return fmt.Errorf("%w: %w", ErrDeletionPrecondition, err)
			}
		}
		return ErrVolumeNotFound
	}
	if err != nil {
		return fmt.Errorf("%w: %w", ErrDeletionPrecondition, err)
	}
	if pinned && volumeID != expectedID {
		return fmt.Errorf("%w: live image differs from the expected deletion identity", ErrDeletionPrecondition)
	}
	ctx = WithExpectedImageID(ctx, volumeID)
	if err := p.checkVolumeDeletion(ctx, volume, volumeID, vmID); err != nil {
		return fmt.Errorf("%w: %w", ErrDeletionPrecondition, err)
	}
	if admission.prepare != nil {
		if err := admission.prepare(ctx, volumeID); err != nil {
			return fmt.Errorf("%w: %w", ErrDeletionPrecondition, err)
		}
		if err := p.checkVolumeDeletion(ctx, volume, volumeID, vmID); err != nil {
			return fmt.Errorf("%w: %w", ErrDeletionPrecondition, err)
		}
	}
	if admission.verify != nil {
		if err := admission.verify(ctx, volumeID, false); err != nil {
			return fmt.Errorf("%w: %w", ErrDeletionPrecondition, err)
		}
	}
	if err := p.ctrl.Image(volumeID).DeleteContext(ctx); err != nil {
		CloseClientErrorResponse(err)
		return fmt.Errorf("delete image %d: %w", volumeID, err)
	}
	if err := p.waitForResourceStatusContext(ctx, volumeID, p.hotplugPolicy.BaseTimeout, p.volumeDeletedContext); err != nil {
		return err
	}
	return p.confirmVolumeDeletion(ctx, volume, volumeID, vmID, admission.verify)
}

func (p *PersistentDiskVolumeProvider) confirmVolumeDeletion(ctx context.Context, volume string, imageID, vmID int, verify func(context.Context, int, bool) error) error {
	if err := p.VerifyVolumeAbsent(ctx, volume, imageID, vmID); err != nil {
		return fmt.Errorf("%w: %w", ErrDeletionPrecondition, err)
	}
	if verify != nil {
		if err := verify(ctx, imageID, true); err != nil {
			return fmt.Errorf("%w: %w", ErrDeletionPrecondition, err)
		}
	}
	return ctx.Err()
}

func (p *PersistentDiskVolumeProvider) readDeletionImage(ctx context.Context, id int) (*img.Image, error) {
	response, err := p.ctrl.Client.ImageInfo(ctx, id, true)
	CloseClientErrorResponse(err)
	if err != nil {
		return nil, err
	}
	data := []byte(response.Body())
	var inventory snapshotInventory
	if xml.Unmarshal(data, &inventory) != nil {
		return nil, fmt.Errorf("%w: malformed deletion evidence", ErrConflictingAttachmentEvidence)
	}
	if _, err := validateSnapshotContainers(inventory.Containers); err != nil {
		return nil, err
	}
	info, err := decodeScopedImageInfo(data, "STATE", "RUNNING_VMS", "VMS", "CLONING_OPS")
	if err != nil {
		return nil, err
	}
	return validateAttachmentImage(info)
}

func (p *PersistentDiskVolumeProvider) checkVolumeDeletion(ctx context.Context, volume string, volumeID, vmID int) error {
	info, err := p.readDeletionImage(ctx, volumeID)
	if err != nil {
		return fmt.Errorf("cannot establish deletion authority for image %d: %w", volumeID, err)
	}
	if info.ID != volumeID || info.Name != volume {
		return fmt.Errorf("image information differs from the expected deletion identity")
	}
	state, err := info.State()
	if err != nil {
		return err
	}
	if !idleImageState(state) || info.RunningVMs != 0 {
		return fmt.Errorf("image %d is not in a deletable state: %v", volumeID, state)
	}
	if flag, _ := info.Template.GetStr("FORCE_DELETE"); strings.EqualFold(flag, "YES") || strings.EqualFold(flag, "true") || flag == "1" {
		return fmt.Errorf("image %d carries historical FORCE_DELETE; external cleanup verification required", volumeID)
	}
	if len(info.Snapshots.Snapshots) > 0 {
		return fmt.Errorf("image %d has dependent snapshots; source deletion is blocked", volumeID)
	}
	metadata, err := p.inspectVolumeAttachment(ctx, volume, "", vmID, false)
	if err != nil {
		return err
	}
	if metadata.ImageID != volumeID || metadata.ImageName != volume || !idleImageState(img.State(metadata.ImageStateRaw)) || len(metadata.DiskRecords) != 0 || metadata.ImageRunningVMs != 0 || len(metadata.ImageVMIDs) != 0 {
		return fmt.Errorf("image %d ownership is not consistently absent", volumeID)
	}
	if strings.TrimSpace(info.Source) == "" {
		return fmt.Errorf("image %d has no backend SOURCE; cleanup cannot be established", volumeID)
	}
	liveID, err := p.lookupImageID(ctx, volume)
	if err != nil {
		return fmt.Errorf("cannot verify live image identity before deletion: %w", err)
	}
	if liveID != volumeID {
		return fmt.Errorf("live image identity changed before deletion")
	}
	return ctx.Err()
}

func (p *PersistentDiskVolumeProvider) VerifyVolumeAbsent(ctx context.Context, volume string, imageID int, vmIDs ...int) error {
	if imageID < 0 {
		return fmt.Errorf("image identity is required to verify volume absence")
	}
	_, err := p.ctrl.Image(imageID).InfoContext(ctx, true)
	CloseClientErrorResponse(err)
	if !IsAuthoritativeVolumeAbsence(err) {
		if err != nil {
			return fmt.Errorf("cannot verify pinned image absence: %w", err)
		}
		return fmt.Errorf("pinned image still exists")
	}
	vms, err := p.readAttachmentVMs(ctx, imageID, attachmentVMIdentity{}, vmIDs...)
	if err != nil {
		return fmt.Errorf("cannot verify pinned image ownership: %w", err)
	}
	for _, info := range vms {
		for _, disk := range info.Template.GetDisks() {
			id, present, err := diskImageReferenceForVolume(disk, imageID, true)
			if err != nil {
				return err
			}
			if present && id == imageID {
				return fmt.Errorf("pinned image still has a VM disk reference")
			}
		}
	}
	for _, vmID := range vmIDs {
		if err := p.verifyPinnedVMDiskAbsent(ctx, imageID, vmID, vms); err != nil {
			return err
		}
	}
	row, err := p.findPinnedImageInPool(ctx, volume, imageID)
	if err != nil {
		return err
	}
	if row != "" {
		return fmt.Errorf("%w: deleted image is still visible in the provider pool", ErrConflictingAttachmentEvidence)
	}
	return ctx.Err()
}

func (p *PersistentDiskVolumeProvider) verifyPinnedVMDiskAbsent(ctx context.Context, imageID, vmID int, census []vm.VM) error {
	if vmID <= 0 {
		return nil
	}
	info, err := p.readVMInfo(ctx, vmID, vmDisks)
	if IsAuthoritativeVolumeAbsence(err) && !slices.ContainsFunc(census, func(info vm.VM) bool { return info.ID == vmID }) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("cannot verify pinned VM disk absence: %w", err)
	}
	for _, observed := range census {
		if observed.ID == vmID {
			if err := verifyVMName(info, observed.Name); err != nil {
				return err
			}
			break
		}
	}
	if _, _, err := volumeDiskFromVM(info, imageID, vmID, true); !errors.Is(err, ErrAttachmentNotFound) {
		if err != nil {
			return fmt.Errorf("pinned VM disk absence is unverified: %w", err)
		}
		return fmt.Errorf("pinned VM still has the image disk")
	}
	return nil
}

func (p *PersistentDiskVolumeProvider) VerifyVolumeAbsentFromVM(ctx context.Context, volume string, imageID, vmID int) error {
	return p.verifyVolumeAttachmentAbsence(ctx, volume, imageID, vmID, false)
}

func (p *PersistentDiskVolumeProvider) VerifyVolumeReleased(ctx context.Context, volume string, imageID, vmID int) error {
	return p.verifyVolumeAttachmentAbsence(ctx, volume, imageID, vmID, true)
}

func (p *PersistentDiskVolumeProvider) verifyVolumeAttachmentAbsence(ctx context.Context, volume string, imageID, vmID int, imageWide bool) error {
	if imageID < 0 || vmID <= 0 {
		return fmt.Errorf("pinned image and VM identities are required")
	}
	metadata, err := p.inspectVolumeAttachment(WithExpectedImageID(ctx, imageID), volume, "", vmID, false)
	if err != nil {
		return err
	}
	metadata.RequestedNodeID = vmID
	if present, err := attachmentPresence(metadata, volume, imageID, vmID); err != nil {
		return err
	} else if present {
		return fmt.Errorf("pinned VM still owns the image")
	}
	if imageWide && metadata.ImageRunningVMs != 0 {
		return fmt.Errorf("image still has VM owners")
	}
	row, err := p.findPinnedImageInPool(ctx, volume, imageID)
	if err != nil {
		return err
	}
	if row == "" {
		return fmt.Errorf("%w: live image is missing from the provider pool", ErrConflictingAttachmentEvidence)
	}
	image, err := decodeScopedImageInfo([]byte(row), "ID", "NAME", "STATE", "RUNNING_VMS", "VMS", "CLONING_OPS")
	if err != nil {
		return err
	}
	if _, err := validateAttachmentImage(image); err != nil {
		return err
	}
	if image.StateRaw != metadata.ImageStateRaw || image.RunningVMs != metadata.ImageRunningVMs ||
		slices.ContainsFunc(image.VMs.ID, func(id int) bool { return !slices.Contains(metadata.ImageVMIDs, id) }) {
		return fmt.Errorf("%w: final image pool ownership differs from the VM census", ErrConflictingAttachmentEvidence)
	}
	return ctx.Err()
}

func (p *PersistentDiskVolumeProvider) CloneVolume(ctx context.Context, name string, sourceVolume string, selection DatastoreSelectionConfig) (*VolumeCreateResult, error) {
	if selection.RequiredBytes < 0 || selection.LimitBytes < 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid disk capacity range")
	}
	targetDevPrefix, err := ValidateDevPrefix(selection.DevPrefix)
	if err != nil {
		return nil, err
	}
	selection.DevPrefix = targetDevPrefix
	if strings.TrimSpace(name) == "" {
		return nil, fmt.Errorf("clone name cannot be empty")
	}
	if strings.TrimSpace(sourceVolume) == "" {
		return nil, fmt.Errorf("source volume cannot be empty")
	}

	if err := p.verifyPinnedVolumeHandle(ctx, sourceVolume); err != nil {
		return nil, err
	}
	sourceVolumeID, _, err := p.VolumeExists(ctx, sourceVolume)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve source volume %q: %w", sourceVolume, err)
	}
	if sourceVolumeID == -1 {
		return nil, fmt.Errorf("source volume %q was not found", sourceVolume)
	}

	existing, lookupErr := p.lookupImageID(ctx, name)
	sourceFields := []string{"ID", "NAME", "DATASTORE_ID"}
	if errors.Is(lookupErr, ErrVolumeNotFound) {
		sourceFields = append(sourceFields, "SIZE")
	}
	sourceImage, err := p.readScopedImageInfo(ctx, sourceVolumeID, sourceFields...)
	if err != nil {
		return nil, fmt.Errorf("failed to inspect source volume %q: %w", sourceVolume, err)
	}
	// Normalization later writes to the returned ID; bind it to the request.
	if sourceImage.ID != sourceVolumeID || sourceImage.Name != sourceVolume {
		return nil, fmt.Errorf("%w: clone source identity differs from request", ErrCloneConflict)
	}

	candidates, err := p.resolveDiskProvisioningDatastores(ctx, selection)
	if err != nil {
		return nil, err
	}

	if name == sourceVolume {
		return nil, fmt.Errorf("%w: clone target equals source", ErrCloneConflict)
	}
	if lookupErr == nil {
		target, e := p.readScopedImageInfo(ctx, existing, "ID", "NAME", "DATASTORE_ID")
		if e != nil {
			return nil, e
		}
		if target.DatastoreID == nil {
			return nil, fmt.Errorf("clone target datastore unavailable")
		}
		for _, candidate := range candidates {
			if candidate.ID == *target.DatastoreID {
				if err := ProvisioningFeasible(ctx, p.ctrl, candidate, p.bridgeIdentities); err != nil {
					return nil, err
				}
				if e := cloneTargetBoundTo(target, existing, name, candidate.ID); e != nil {
					return nil, e
				}
				if targetDevPrefix != "" && usedImageState(img.State(target.StateRaw)) {
					return nil, status.Error(codes.Unavailable, "cannot reconcile DEV_PREFIX on an in-use clone")
				}
				if err := p.waitForResourceStatusContext(ctx, existing, p.hotplugPolicy.BaseTimeout, p.volumeReadyContext); err != nil {
					return nil, err
				}
				if selection.Authorize != nil {
					if e := selection.Authorize(ctx, candidate.ID); e != nil {
						return nil, e
					}
				}
				if e := p.verifyCloneTarget(ctx, target, sourceVolumeID, p.diskMutationAuthorizer(candidate, selection)); e != nil {
					return nil, e
				}
				targetSize, e := p.finishClone(ctx, existing, name, candidate, sourceVolumeID, selection)
				if e != nil {
					return nil, e
				}
				candidate, e = p.readyDiskDatastore(ctx, candidate, selection)
				if e != nil {
					return nil, e
				}

				return &VolumeCreateResult{ImageID: &existing, CloneSourceImageID: &sourceVolumeID, Datastore: candidate, CapacityBytes: targetSize, Reused: true, AttemptedDatastoreIDs: []int{candidate.ID}}, nil
			}
		}
		return nil, fmt.Errorf("%w: existing clone is outside selected datastores", ErrCloneConflict)
	} else if !errors.Is(lookupErr, ErrVolumeNotFound) {
		return nil, lookupErr
	}
	sourceSizeBytes, err := cloneSourceCapacity(sourceImage, selection)
	if err != nil {
		return nil, err
	}
	attemptedDatastores := make([]int, 0, len(candidates))
	insufficientCapacity := make([]string, 0)
	var candidateErrors []error
	for _, datastore := range candidates {
		attemptedDatastores = append(attemptedDatastores, datastore.ID)
		if datastore.FreeBytes < sourceSizeBytes {
			p.selectionRuntime.recordResult(datastore.ID, false)
			insufficientCapacity = append(insufficientCapacity, strconv.Itoa(datastore.ID))
			continue
		}

		if err := ProvisioningFeasible(ctx, p.ctrl, datastore, p.bridgeIdentities); err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			p.selectionRuntime.recordResult(datastore.ID, false)
			candidateErrors = append(candidateErrors, err)
			continue
		}
		if selection.Authorize != nil {
			if _, err := ReadProvisionedDiskDatastore(ctx, datastore, selection, p.resolveDiskProvisioningDatastores); err != nil {
				return nil, err
			}
			if err := selection.Authorize(ctx, datastore.ID); err != nil {
				if ctxErr := ctx.Err(); ctxErr != nil {
					return nil, ctxErr
				}
				p.selectionRuntime.recordResult(datastore.ID, false)
				candidateErrors = append(candidateErrors, err)
				continue
			}
		}
		check := p.diskMutationAuthorizer(datastore, selection)
		sourceImage, err = p.normalizeImageIdentity(ctx, sourceImage, check)
		if err != nil {
			return nil, err
		}
		currentSource, err := p.readBoundVolumeImage(ctx, sourceVolume, sourceVolumeID, "SIZE", ownerTag, imageSelfTag)
		if err != nil {
			return nil, err
		}
		if err := verifyCloneOwner(currentSource); err != nil {
			return nil, err
		}
		self, err := imageIdentityNumber(currentSource, imageSelfTag)
		if err != nil || self != sourceVolumeID || *currentSource.DatastoreID != *sourceImage.DatastoreID {
			return nil, fmt.Errorf("%w: clone source identity changed before dispatch", ErrConflictingAttachmentEvidence)
		}
		sourceImage = currentSource
		sourceSizeBytes, err = cloneSourceCapacity(sourceImage, selection)
		if err != nil {
			return nil, err
		}
		currentDatastore, err := ReadProvisionedDiskDatastore(ctx, datastore, selection, p.resolveDiskProvisioningDatastores)
		if err != nil {
			return nil, err
		}
		if currentDatastore.FreeBytes < sourceSizeBytes {
			p.selectionRuntime.recordResult(datastore.ID, false)
			insufficientCapacity = append(insufficientCapacity, strconv.Itoa(datastore.ID))
			continue
		}
		if selection.Authorize != nil {
			if err := selection.Authorize(ctx, datastore.ID); err != nil {
				if ctxErr := ctx.Err(); ctxErr != nil {
					return nil, ctxErr
				}
				p.selectionRuntime.recordResult(datastore.ID, false)
				candidateErrors = append(candidateErrors, err)
				continue
			}
		}
		if err := selection.CheckSelectedTopology(ctx); err != nil {
			return nil, err
		}
		finishAttempt := p.selectionRuntime.beginAttempt(datastore.ID)
		cloneID, err := p.ctrl.Image(sourceVolumeID).CloneContext(ctx, name, datastore.ID)
		CloseClientErrorResponse(err)
		finishAttempt()
		if err != nil {
			p.selectionRuntime.recordResult(datastore.ID, false)
			if isInsufficientCapacityError(err) {
				insufficientCapacity = append(insufficientCapacity, strconv.Itoa(datastore.ID))
				continue
			}
			return nil, fmt.Errorf("failed to clone volume %q into datastore %d: %w", sourceVolume, datastore.ID, err)
		}
		target, e := p.readScopedImageInfo(ctx, cloneID, "ID", "NAME", "DATASTORE_ID")
		if e != nil {
			return nil, fmt.Errorf("clone outcome unresolved for image %d: %w", cloneID, e)
		}
		if target.ID == sourceVolumeID || target.Name != name {
			return nil, fmt.Errorf("clone target identity differs from request")
		}
		// Provenance is written only to the exact image on the datastore
		// that admission authorized.
		if e := cloneTargetBoundTo(target, cloneID, name, datastore.ID); e != nil {
			return nil, e
		}
		// Normalizing the new target's provenance is a further write; recheck
		// destination authority after the clone round trips.
		if err := p.waitForResourceStatusContext(ctx, cloneID, p.hotplugPolicy.BaseTimeout, p.volumeReadyContext); err != nil {
			return nil, fmt.Errorf("failed waiting for clone %d to become ready: %w", cloneID, err)
		}
		if selection.Authorize != nil {
			if e := selection.Authorize(ctx, datastore.ID); e != nil {
				return nil, e
			}
		}
		if e := p.verifyCloneTarget(ctx, target, sourceVolumeID, p.diskMutationAuthorizer(datastore, selection)); e != nil {
			return nil, e
		}
		targetSize, e := p.finishClone(ctx, cloneID, name, datastore, sourceVolumeID, selection)
		if e != nil {
			return nil, e
		}
		p.selectionRuntime.recordResult(datastore.ID, true)
		datastore, e = p.readyDiskDatastore(ctx, datastore, selection)
		if e != nil {
			return nil, e
		}

		return &VolumeCreateResult{
			ImageID:               &cloneID,
			CloneSourceImageID:    &sourceVolumeID,
			Datastore:             datastore,
			CapacityBytes:         targetSize,
			FallbackUsed:          len(attemptedDatastores) > 1,
			AttemptedDatastoreIDs: append([]int(nil), attemptedDatastores...),
		}, nil
	}

	return nil, aggregateCandidateErrors(
		"clone volume",
		candidateErrors,
		insufficientCapacity,
		fmt.Sprintf("none of the configured datastores had enough free capacity to clone %q; attempted datastores: %s", sourceVolume, strings.Join(insufficientCapacity, ",")),
	)
}

func (p *PersistentDiskVolumeProvider) ListVolumes(ctx context.Context, owner string, maxEntries int32, startingToken string) ([]string, error) {
	if maxEntries < 0 {
		return nil, status.Error(codes.Aborted, "maxEntries must be non-negative")
	}

	start := 0
	if startingToken != "" {
		startIndex, err := strconv.Atoi(startingToken)
		if err != nil || startIndex < 0 {
			return nil, status.Error(codes.Aborted, "invalid starting token")
		}
		start = startIndex
	}

	images, err := p.ctrl.Images().InfoContext(ctx, parameters.PoolWhoAll, -1, -1)
	CloseClientErrorResponse(err)
	if err != nil {
		return nil, fmt.Errorf("failed to list volumes: %w", err)
	}

	// Filter images by the owner tag in deterministic ID order before slicing.
	owned := make([]img.Image, 0, len(images.Images))
	for _, image := range images.Images {
		owners := image.Template.GetStrs(ownerTag)
		if len(owners) == 1 && owners[0] == owner && len(image.Template.GetVectors(ownerTag)) == 0 {
			owned = append(owned, image)
		}
	}
	sort.Slice(owned, func(i, j int) bool {
		if owned[i].ID != owned[j].ID {
			return owned[i].ID < owned[j].ID
		}
		return owned[i].Name < owned[j].Name
	})
	if start > len(owned) {
		return nil, status.Error(codes.Aborted, "starting token is out of range")
	}

	end := len(owned)
	if maxEntries > 0 && int(maxEntries) < end-start {
		end = start + int(maxEntries)
	}

	volumeIDs := make([]string, 0, end-start)
	for _, image := range owned[start:end] {
		volumeIDs = append(volumeIDs, image.Name)
	}
	return volumeIDs, nil
}

// GetCapacity is advisory and read-only; it keeps the established datastore
// resolution rather than the strict provisioning checks.
func (p *PersistentDiskVolumeProvider) GetCapacity(ctx context.Context, selection DatastoreSelectionConfig) (int64, error) {
	datastores, err := p.ctrl.Datastores().InfoContext(ctx)
	CloseClientErrorResponse(err)
	if err != nil {
		return 0, fmt.Errorf("failed to get datastores info: %w", err)
	}
	resolved, err := ResolveDatastores(datastores.Datastores, selection)
	if err != nil {
		return 0, err
	}
	candidates, err := orderDatastores(resolved, selection.Policy, p.selectionRuntime)
	if err != nil {
		return 0, err
	}

	return SumDatastoreCapacity(candidates), nil
}

func (p *PersistentDiskVolumeProvider) ResolveProvisioningDatastores(ctx context.Context, selection DatastoreSelectionConfig) ([]Datastore, error) {
	return resolveProvisioningDatastoresWithRuntime(ctx, p.ctrl, selection, p.selectionRuntime)
}

func (p *PersistentDiskVolumeProvider) resolveDiskProvisioningDatastores(ctx context.Context, selection DatastoreSelectionConfig) ([]Datastore, error) {
	candidates, err := p.ResolveProvisioningDatastores(ctx, selection)
	if err != nil {
		return nil, err
	}
	for _, datastore := range candidates {
		if !isDiskProvisioningDatastore(datastore) {
			return nil, &datastoreConfigError{message: fmt.Sprintf("datastore %d is not an image-backed disk datastore", datastore.ID)}
		}
	}
	return candidates, nil
}

func isDiskProvisioningDatastore(datastore Datastore) bool {
	return datastore.Category == string(datastoreSchema.Image) &&
		(datastore.Backend == datastoreTypeLocal || datastore.Backend == datastoreTypeCeph)
}

func ReadProvisionedDiskDatastore(ctx context.Context, expected Datastore, selection DatastoreSelectionConfig, resolve func(context.Context, DatastoreSelectionConfig) ([]Datastore, error)) (Datastore, error) {
	datastores, err := resolve(ctx, selection)
	if err == nil {
		for _, datastore := range datastores {
			if sameProvisionedDiskDatastore(expected, datastore) {
				return datastore, nil
			}
		}
	}
	return Datastore{}, status.Error(codes.Unavailable, "provisioned disk datastore or topology changed or could not be verified")
}

func sameProvisionedDiskDatastore(expected, observed Datastore) bool {
	if !isDiskProvisioningDatastore(observed) || observed.ID != expected.ID || observed.Name != expected.Name || observed.Type != expected.Type || observed.Backend != expected.Backend ||
		observed.Category != expected.Category || observed.DSMad != expected.DSMad || observed.TMMad != expected.TMMad ||
		observed.DiskType != expected.DiskType {
		return false
	}
	if expected.Ceph == nil && observed.Ceph == nil {
		return true
	}
	want, wantErr := CephBridgeConfigFingerprint(expected)
	got, gotErr := CephBridgeConfigFingerprint(observed)
	return wantErr == nil && gotErr == nil && got == want
}

func (p *PersistentDiskVolumeProvider) readyDiskDatastore(ctx context.Context, expected Datastore, selection DatastoreSelectionConfig) (Datastore, error) {
	datastore, err := ReadProvisionedDiskDatastore(ctx, expected, selection, p.resolveDiskProvisioningDatastores)
	if err != nil {
		return Datastore{}, err
	}
	return datastore, selection.CheckSelectedTopology(ctx)
}

func (p *PersistentDiskVolumeProvider) diskMutationAuthorizer(expected Datastore, selection DatastoreSelectionConfig) func(context.Context, int) error {
	return func(ctx context.Context, id int) error {
		if _, err := ReadProvisionedDiskDatastore(ctx, expected, selection, p.resolveDiskProvisioningDatastores); err != nil {
			return err
		}
		return authorizeDiskMutation(ctx, selection, expected.ID, id)
	}
}

func authorizeDiskMutation(ctx context.Context, selection DatastoreSelectionConfig, destinationID, imageDatastoreID int) error {
	if selection.Authorize != nil {
		ids := []int{destinationID}
		if imageDatastoreID != destinationID {
			ids = append(ids, imageDatastoreID)
		}
		if err := selection.Authorize(ctx, ids...); err != nil {
			return err
		}
	}
	return selection.CheckSelectedTopology(ctx)
}

// cloneTargetBoundTo reports whether an observed clone target is the exact
// image, name and destination datastore that admission authorized.
func cloneTargetBoundTo(target *img.Image, imageID int, name string, datastoreID int) error {
	if target == nil || target.ID != imageID || target.Name != name || target.DatastoreID == nil || *target.DatastoreID != datastoreID {
		return fmt.Errorf("%w: clone target identity or datastore differs from the authorized target", ErrCloneConflict)
	}
	return nil
}

// Fresh and recovered clones must prove the same lineage, capacity and
// requested bus. Never use the image observed before provenance writes.
func (p *PersistentDiskVolumeProvider) finishClone(ctx context.Context, imageID int, name string, datastore Datastore, sourceID int, selection DatastoreSelectionConfig) (int64, error) {
	read := func() (*img.Image, int64, error) {
		target, err := p.readScopedImageInfo(ctx, imageID, "ID", "NAME", "DATASTORE_ID", "STATE", "SIZE")
		if err != nil || cloneTargetBoundTo(target, imageID, name, datastore.ID) != nil || target.StateRaw != int(img.Ready) {
			return nil, 0, status.Error(codes.Unavailable, "cloned disk identity or readiness is unverified")
		}
		size, err := validatedCloneCapacity(target, sourceID, selection)
		return target, size, err
	}
	target, size, err := read()
	if err != nil || selection.DevPrefix == "" {
		return size, err
	}
	if clonePrefixMatches(target, selection.DevPrefix) {
		return size, nil
	}

	// A prefix update changes future device names. Require explicit idle
	// evidence and reauthorize the exact destination before writing.
	current, err := p.readAttachmentImageInfo(ctx, imageID, "ID", "NAME", "DATASTORE_ID", "SIZE", ownerTag, imageSelfTag, cloneParentTag)
	if err != nil || cloneTargetBoundTo(current, imageID, name, datastore.ID) != nil || current.StateRaw != int(img.Ready) ||
		len(current.Template.GetStrs(string(imk.DevPrefix))) > 1 || len(current.Template.GetVectors(string(imk.DevPrefix))) != 0 {
		return 0, status.Error(codes.Unavailable, "cannot verify idle clone for DEV_PREFIX update")
	}
	if _, err := validatedCloneCapacity(current, sourceID, selection); err != nil {
		return 0, err
	}
	if err := p.diskMutationAuthorizer(datastore, selection)(ctx, datastore.ID); err != nil {
		return 0, err
	}
	if err := p.reconcileImageDevPrefix(ctx, current, imageID, selection.DevPrefix); err != nil {
		return 0, status.Error(codes.Unavailable, "failed to reconcile clone DEV_PREFIX")
	}
	target, size, err = read()
	if err != nil {
		return 0, err
	}
	if !clonePrefixMatches(target, selection.DevPrefix) {
		return 0, status.Error(codes.Unavailable, "clone DEV_PREFIX readback differs from request")
	}
	return size, nil
}

func clonePrefixMatches(image *img.Image, requested string) bool {
	values := image.Template.GetStrs(string(imk.DevPrefix))
	return len(values) == 1 && len(image.Template.GetVectors(string(imk.DevPrefix))) == 0 &&
		strings.EqualFold(strings.TrimSpace(values[0]), requested)
}

func validatedCloneCapacity(target *img.Image, sourceID int, selection DatastoreSelectionConfig) (int64, error) {
	if err := verifyCloneLineage(target, sourceID); err != nil {
		return 0, err
	}
	size, err := nativeCloneCapacity(target)
	if err != nil {
		return 0, err
	}
	if selection.LimitBytes > 0 && size > selection.LimitBytes {
		return 0, ErrCloneCapacity
	}
	recorded, err := effectiveImageSize(target)
	if err != nil {
		return 0, err
	}
	if (size < selection.RequiredBytes && recorded >= selection.RequiredBytes) ||
		(selection.LimitBytes > 0 && recorded > selection.LimitBytes) {
		return 0, fmt.Errorf("%w: clone %d's native capacity is %d bytes; the legacy marker of %d bytes has no independent target capacity proof for the requested range (required %d, limit %d); verify the target's capacity before retrying", ErrCloneCapacity, target.ID, size, recorded, selection.RequiredBytes, selection.LimitBytes)
	}
	if size < selection.RequiredBytes {
		return 0, ErrCloneCapacity
	}
	return size, nil
}

func cloneSourceCapacity(source *img.Image, selection DatastoreSelectionConfig) (int64, error) {
	size, err := nativeCloneCapacity(source)
	if err != nil {
		return 0, fmt.Errorf("%w: source image %d has no valid native capacity", err, source.ID)
	}
	recorded, err := effectiveImageSize(source)
	if err != nil {
		return 0, err
	}
	if recorded > size {
		return 0, fmt.Errorf("%w: source image %d has native capacity %d bytes below its verified capacity marker of %d bytes", ErrCloneCapacity, source.ID, size, recorded)
	}
	if size < selection.RequiredBytes || (selection.LimitBytes > 0 && size > selection.LimitBytes) {
		return 0, fmt.Errorf("%w: source capacity %d is outside requested clone range", ErrCloneCapacity, size)
	}
	return size, nil
}

func nativeCloneCapacity(target *img.Image) (int64, error) {
	size, verified := nativeImageCapacity(target)
	if !verified {
		return 0, ErrCloneCapacity
	}
	return size, nil
}

func nativeImageCapacity(image *img.Image) (int64, bool) {
	if image.Size <= 0 || int64(image.Size) > math.MaxInt64/sizeConversion {
		return 0, false
	}
	return int64(image.Size) * sizeConversion, true
}
