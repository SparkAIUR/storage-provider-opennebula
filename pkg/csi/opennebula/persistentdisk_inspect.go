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
	"github.com/OpenNebula/one/src/oca/go/src/goca"
	datastoreSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/datastore"
	img "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/image"
	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/shared"
	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/vm"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
	"slices"
	"strconv"
	"strings"
)

func (p *PersistentDiskVolumeProvider) findAttachedVolumeDisk(ctx context.Context, volumeID int) (int, int, bool, int64, error) {
	vmPool, err := p.ctrl.VMs().InfoContext(ctx)
	CloseClientErrorResponse(err)
	if err != nil {
		return 0, 0, false, 0, fmt.Errorf("failed to get vm info while locating attached volume %d: %w", volumeID, err)
	}

	var attachedVMID int
	var attachedDiskID int
	var attachedSizeBytes int64
	found := false
	for _, vmInfo := range vmPool.VMs {
		for _, disk := range vmInfo.Template.GetDisks() {
			diskImageID, diskErr := disk.GetI(shared.ImageID)
			if diskErr != nil || diskImageID != volumeID {
				continue
			}

			diskIDStr, diskIDErr := disk.Get(shared.DiskID)
			if diskIDErr != nil {
				return 0, 0, false, 0, fmt.Errorf("failed to determine disk ID for volume %d on vm %d: %w", volumeID, vmInfo.ID, diskIDErr)
			}
			diskID, convErr := strconv.Atoi(diskIDStr)
			if convErr != nil {
				return 0, 0, false, 0, fmt.Errorf("invalid disk ID for volume %d on vm %d: %w", volumeID, vmInfo.ID, convErr)
			}

			if found {
				return 0, 0, false, 0, &datastoreConfigError{
					message: fmt.Sprintf("volume %d is attached to multiple virtual machines; expansion currently requires a single attachment", volumeID),
				}
			}

			diskSizeBytes, sizeErr := diskSizeBytesFromTemplate(disk)
			if sizeErr != nil {
				return 0, 0, false, 0, fmt.Errorf("failed to determine attached size for volume %d on vm %d disk %d: %w", volumeID, vmInfo.ID, diskID, sizeErr)
			}

			attachedVMID = vmInfo.ID
			attachedDiskID = diskID
			attachedSizeBytes = diskSizeBytes
			found = true
		}
	}

	if !found {
		return 0, 0, false, 0, nil
	}

	return attachedVMID, attachedDiskID, true, attachedSizeBytes, nil
}

type diskImageConflict struct {
	imageID  int
	serialID int
}

func (*diskImageConflict) Error() string {
	return "CSI disk serial contradicts VM disk image identity"
}

func diskImageReference(disk shared.Disk, allowBlank bool) (int, bool, error) {
	raw, err := disk.Get(shared.ImageID)
	blank := err == nil && strings.TrimSpace(raw) == ""
	present := err == nil && !blank
	var id int
	if present {
		id, err = strconv.Atoi(raw)
		if err != nil || id < 0 {
			return 0, false, fmt.Errorf("malformed VM disk image identity")
		}
	}
	if !allowBlank {
		serial, _ := disk.Get(shared.Serial)
		if !present && (hasDiskBacking(disk, serial) || (blank && !isImageLessDisk(disk))) {
			return 0, false, fmt.Errorf("malformed VM disk image identity")
		}
		if suffix, ok := csiDiskSerialSuffix(serial); ok {
			serialID, parseErr := strconv.Atoi(suffix)
			if parseErr == nil && serialID >= 0 && serialID != id {
				return 0, false, &diskImageConflict{imageID: id, serialID: serialID}
			}
		}
	}
	return id, present, nil
}

func isImageLessDisk(disk shared.Disk) bool {
	kind, _ := disk.Get("TYPE")
	switch strings.ToUpper(strings.TrimSpace(kind)) {
	case "CDROM", "FS", "SWAP":
		return true
	default:
		volatile, _ := disk.Get("VOLATILE")
		return strings.EqualFold(strings.TrimSpace(volatile), "YES")
	}
}

func csiDiskSerialSuffix(serial string) (string, bool) {
	return strings.CutPrefix(strings.ToLower(strings.TrimSpace(serial)), "onecsi-")
}

func hasDiskBacking(disk shared.Disk, serial string) bool {
	if _, reserved := csiDiskSerialSuffix(serial); reserved {
		return true
	}
	for _, key := range []shared.DiskKeys{"IMAGE", "IMAGE_UNAME", "IMAGE_UID", "SOURCE", "ORIGINAL_SOURCE"} {
		if value, _ := disk.Get(key); strings.TrimSpace(value) != "" {
			return true
		}
	}
	persistent, _ := disk.Get("PERSISTENT")
	return strings.TrimSpace(persistent) != "" && !strings.EqualFold(strings.TrimSpace(persistent), "NO")
}

func diskImageReferenceForVolume(disk shared.Disk, volumeID int, requireComplete bool) (int, bool, error) {
	if requireComplete {
		if err := validateAttachmentDiskFields(disk, volumeID); err != nil {
			return 0, false, err
		}
	}
	id, present, err := diskImageReference(disk, !requireComplete)
	var conflict *diskImageConflict
	if errors.As(err, &conflict) && conflict.imageID != volumeID && conflict.serialID != volumeID {
		return 0, false, nil
	}
	return id, present, err
}

func validateAttachmentDiskFields(disk shared.Disk, imageID int) error {
	seen := make(map[string]struct{})
	for _, pair := range disk.Pairs {
		switch key := pair.Key(); key {
		case "IMAGE_ID", "DISK_ID", "TARGET", "SERIAL", "PERSISTENT", "CLONE", "TM_MAD", "LN_TARGET",
			"SIZE", "SIZE_PREV", "RESIZE", "IMAGE", "IMAGE_UNAME", "IMAGE_UID", "SOURCE", "ORIGINAL_SOURCE", "TYPE", "VOLATILE":
			if _, duplicate := seen[key]; duplicate && !diskIdentifiesOtherImage(disk, imageID) {
				return fmt.Errorf("%w: repeated VM disk field %s", ErrConflictingAttachmentEvidence, key)
			}
			seen[key] = struct{}{}
		}
	}
	return nil
}

func diskIdentifiesOtherImage(disk shared.Disk, imageID int) bool {
	if imageID < 0 {
		return false
	}
	id, err := disk.GetI(shared.ImageID)
	if err != nil || id < 0 || id == imageID || !diskHasOnlyImageID(disk, id) {
		return false
	}
	for _, serial := range disk.GetPairs(string(shared.Serial)) {
		suffix, isCSI := csiDiskSerialSuffix(serial.Value)
		serialID, err := strconv.Atoi(suffix)
		if isCSI && err == nil && serialID == imageID {
			return false
		}
	}
	return true
}

func diskHasOnlyImageID(disk shared.Disk, imageID int) bool {
	fields := disk.GetPairs(string(shared.ImageID))
	for _, field := range fields {
		id, err := strconv.Atoi(field.Value)
		if err != nil || id != imageID {
			return false
		}
	}
	return len(fields) != 0
}

func diskFieldsBelongToImage(disk shared.Disk, imageID int) bool {
	if !diskHasOnlyImageID(disk, imageID) {
		return false
	}
	for _, serial := range disk.GetPairs(string(shared.Serial)) {
		if suffix, ok := csiDiskSerialSuffix(serial.Value); ok {
			id, err := strconv.Atoi(suffix)
			if err != nil || id != imageID {
				return false
			}
		}
	}
	return true
}

func validateUniqueVMDiskSlot(disks []shared.Disk, diskID int) error {
	found := false
	for _, disk := range disks {
		for _, slot := range disk.GetInts(string(shared.DiskID)) {
			if slot != diskID {
				continue
			}
			if found {
				return fmt.Errorf("selected VM disk slot is claimed by multiple records")
			}
			found = true
		}
	}
	return nil
}

func volumeDiskFromVM(info *vm.VM, imageID, vmID int, requireCompleteImageReferences bool) (int, *shared.Disk, error) {
	if info.ID != vmID {
		return 0, nil, fmt.Errorf("requested VM %d identity changed to %d", vmID, info.ID)
	}
	var selected *shared.Disk
	var diskID int
	disks := info.Template.GetDisks()
	for _, disk := range disks {
		id, present, err := diskImageReferenceForVolume(disk, imageID, requireCompleteImageReferences)
		if err != nil {
			return 0, nil, err
		}
		if !present || id != imageID {
			continue
		}
		if selected != nil {
			return 0, nil, fmt.Errorf("image %d has multiple disks on VM %d", imageID, vmID)
		}
		diskID, err = disk.GetI(shared.DiskID)
		if err != nil || diskID < 0 {
			return 0, nil, fmt.Errorf("invalid disk identity for image %d on VM %d: %v", imageID, vmID, err)
		}
		selected = &disk
	}
	if selected == nil {
		return 0, nil, fmt.Errorf("%w: image %d VM %d", ErrAttachmentNotFound, imageID, vmID)
	}
	if requireCompleteImageReferences {
		if err := validateUniqueVMDiskSlot(disks, diskID); err != nil {
			return 0, nil, err
		}
	}
	return diskID, selected, nil
}

func (p *PersistentDiskVolumeProvider) VolumeExists(ctx context.Context, volume string) (int, int, error) {
	return p.volumeExists(ctx, volume, p.readImageInfo)
}

func (p *PersistentDiskVolumeProvider) volumeExists(ctx context.Context, volume string, readImage func(context.Context, int) (*img.Image, error)) (int, int, error) {
	id, known := ctx.Value(expectedImageIdentity{}).(int)
	var err error
	if !known {
		id, err = p.lookupImageID(ctx, volume)
	}
	if err != nil {
		return -1, -1, err
	}
	info, err := readImage(ctx, id)
	if err != nil {
		return -1, -1, err
	}
	if info.ID != id || info.Name != volume {
		return -1, -1, fmt.Errorf("image information differs from the expected ID or handle")
	}
	size, err := effectiveImageSize(info)
	if err != nil {
		return -1, -1, err
	}
	return id, int(size), nil
}

// Absence must be a successful, consistent provider observation, never a lookup error.
func attachmentPresence(metadata *VolumeAttachmentMetadata, volume string, imageID, nodeID int) (bool, error) {
	if metadata == nil || metadata.VolumeHandle != volume || metadata.ImageID != imageID || metadata.RequestedNodeID != nodeID || nodeID <= 0 {
		return false, fmt.Errorf("attachment identity could not be verified")
	}
	if err := metadata.VerifyOwnership(); err != nil {
		return false, err
	}
	return metadata.AttachedToRequestedNode, nil
}

func (metadata *VolumeAttachmentMetadata) VerifyOwnership() error {
	owners := make(map[int]bool, len(metadata.DiskRecords))
	for _, disk := range metadata.DiskRecords {
		if disk.NodeID <= 0 || strings.TrimSpace(disk.Target) == "" || owners[disk.NodeID] {
			return fmt.Errorf("%w: VM disk ownership is invalid or ambiguous", ErrConflictingAttachmentEvidence)
		}
		owners[disk.NodeID] = true
	}
	if metadata.ImageRunningVMs != len(owners) || len(metadata.ImageVMIDs) != len(owners) {
		return fmt.Errorf("%w: %w: image usage differs from observed VM attachments", ErrConflictingAttachmentEvidence, errAttachmentOwnershipLag)
	}
	if owners[metadata.RequestedNodeID] != metadata.AttachedToRequestedNode {
		return fmt.Errorf("%w: requested-node attachment observations contradict one another", ErrConflictingAttachmentEvidence)
	}
	for _, id := range metadata.ImageVMIDs {
		if !owners[id] {
			return fmt.Errorf("%w: %w: image usage contradicts observed VM attachments", ErrConflictingAttachmentEvidence, errAttachmentOwnershipLag)
		}
		delete(owners, id)
	}
	return verifyImageOwnershipState(img.State(metadata.ImageStateRaw), metadata.ImageRunningVMs)
}

func verifyImageOwnershipState(state img.State, owners int) error {
	if owners == 0 && !idleImageState(state) || owners > 0 && !usedImageState(state) {
		if state == img.Ready || usedImageState(state) {
			return fmt.Errorf("%w: %w: image state disagrees with ownership", ErrConflictingAttachmentEvidence, errAttachmentOwnershipLag)
		}
		return fmt.Errorf("%w: image state disagrees with attachment ownership", ErrConflictingAttachmentEvidence)
	}
	return nil
}

func (p *PersistentDiskVolumeProvider) GetVolumeInNode(ctx context.Context, volumeID int, nodeID int) (string, error) {
	return p.getVolumeInNode(ctx, volumeID, nodeID, "", false, false)
}

func (p *PersistentDiskVolumeProvider) getVolumeInNode(ctx context.Context, volumeID, nodeID int, vmName string, requireCompleteImageReferences, acceptedDetach bool) (string, error) {
	vmInfo, err := p.readVMInfo(ctx, nodeID, vmDisks)
	if err != nil {
		return "", fmt.Errorf("failed to get VM info: %w", err)
	}

	if vmName != "" {
		if err := verifyVMName(vmInfo, vmName); err != nil {
			return "", err
		}
	}

	var target string
	disks := vmInfo.Template.GetDisks()
	for _, disk := range disks {
		if !requireCompleteImageReferences {
			if err := validateAttachmentDiskFields(disk, volumeID); err != nil {
				return "", err
			}
		}
		diskImageID, present, err := diskImageReferenceForVolume(disk, volumeID, requireCompleteImageReferences)
		if err != nil {
			return "", err
		}
		if present && diskImageID == volumeID {
			if target != "" {
				return "", fmt.Errorf("image %d has multiple disks on VM %d", volumeID, nodeID)
			}
			if requireCompleteImageReferences {
				diskID, err := disk.GetI(shared.DiskID)
				if err != nil || diskID < 0 {
					return "", fmt.Errorf("attachment disk slot is unverified")
				}
				if err := validateUniqueVMDiskSlot(disks, diskID); err != nil {
					return "", err
				}
			}
			target, err = verifiedDiskTarget(disks, disk)
			if err != nil {
				return "", err
			}
		}
	}
	if target != "" {
		return target, nil
	}
	if !requireCompleteImageReferences {
		for _, disk := range disks {
			if _, _, err := diskImageReferenceForVolume(disk, volumeID, true); err != nil {
				return "", err
			}
		}
	}
	info, err := p.readImageInfo(ctx, volumeID)
	if err != nil {
		return "", err
	}
	if info.ID != volumeID || strings.TrimSpace(info.Name) == "" {
		return "", fmt.Errorf("image identity is unverified while checking attachment absence")
	}
	metadata, err := p.inspectVolumeAttachment(ctx, info.Name, vmInfo.Name, 0, acceptedDetach)
	_, replacement := ctx.Value(replacementDetachReadbackKey{}).(replacementDetachReadback)
	if acceptedDetach && replacement && metadata != nil && len(metadata.DiskRecords) != 0 {
		return "", fmt.Errorf("%w: replacement detach has additional disk owners", ErrConflictingAttachmentEvidence)
	}
	if err != nil {
		if acceptedDetach && errors.Is(err, errAttachmentOwnershipLag) && !detachOwnershipLagMatches(metadata, volumeID, nodeID, vmInfo.Name) {
			return "", fmt.Errorf("%w: detach ownership differs from the admitted VM", ErrConflictingAttachmentEvidence)
		}
		return "", err
	}
	if metadata.requestedVMName != vmInfo.Name {
		return "", fmt.Errorf("%w: VM %d name differs across observations", ErrConflictingAttachmentEvidence, nodeID)
	}
	present, err := attachmentPresence(metadata, info.Name, volumeID, nodeID)
	if err != nil {
		return "", err
	}
	if present {
		return "", fmt.Errorf("contradictory VM observations")
	}
	return "", fmt.Errorf("%w: image %d node %d", ErrAttachmentNotFound, volumeID, nodeID)
}

func (p *PersistentDiskVolumeProvider) InspectVolumeLookup(ctx context.Context, volume string, requestedNode string) (*VolumeLookupResult, error) {
	result := &VolumeLookupResult{
		Status:        VolumeLookupNotFound,
		VolumeHandle:  strings.TrimSpace(volume),
		RequestedNode: strings.TrimSpace(requestedNode),
	}

	if strings.TrimSpace(requestedNode) != "" {
		nodeID, resolution, err := ResolveNodeVMID(ctx, p.ctrl, requestedNode)
		if err == nil {
			result.RequestedNodeID = nodeID
			result.NodeResolution = resolution
		}
	}

	imgID, err := p.lookupImageID(ctx, volume)
	if err != nil {
		if errors.Is(err, ErrVolumeNotFound) {
			result.Status = VolumeLookupNotFound
			result.Message = fmt.Sprintf("OpenNebula image record for volume %s is missing", volume)
			return result, nil
		}
		return nil, fmt.Errorf("failed to inspect volume %s by name: %w", volume, err)
	}

	imageInfo, err := p.readImageInfo(ctx, imgID)
	if err != nil {
		if openNebulaLookupNotFound(err) {
			result.Status = VolumeLookupProviderInconsistent
			result.ImageID = imgID
			result.Message = fmt.Sprintf("OpenNebula image %d for volume %s resolved by name but could not be loaded", imgID, volume)
			return result, nil
		}
		return nil, fmt.Errorf("failed to inspect OpenNebula image %d for volume %s: %w", imgID, volume, err)
	}
	if imageInfo.ID != imgID || imageInfo.Name != volume {
		result.Status = VolumeLookupProviderInconsistent
		result.Message = "image lookup returned a different identity"
		return result, nil
	}

	result.Status = VolumeLookupPresent
	result.ImageID = imgID
	result.SizeBytes = int64(imageInfo.Size) * sizeConversion
	metadata, metadataErr := p.InspectVolumeAttachment(ctx, volume, requestedNode)
	if metadataErr == nil && metadata.ImageID == imgID {
		result.AttachmentMetadata = metadata
	}
	return result, nil
}

func (p *PersistentDiskVolumeProvider) InspectVolumeDisk(ctx context.Context, imageID, vmID int) (VolumeDiskRecord, error) {
	info, err := p.readVMInfo(ctx, vmID, vmDisks)
	if err != nil {
		return VolumeDiskRecord{}, err
	}
	_, disk, err := publishDiskFromVM(info, imageID, vmID)
	if err != nil {
		return VolumeDiskRecord{}, err
	}
	image, err := p.readAttachmentImageInfo(ctx, imageID)
	if err != nil {
		return VolumeDiskRecord{}, err
	}
	if image.ID != imageID || len(image.VMs.ID) != 1 || image.VMs.ID[0] != vmID {
		return VolumeDiskRecord{}, fmt.Errorf("%w: image ownership contradicts the selected VM disk", ErrConflictingAttachmentEvidence)
	}
	return attachmentDiskRecord(info, info.Template.GetDisks(), *disk, imageID)
}

func publishDiskFromVM(info *vm.VM, imageID, vmID int) (int, *shared.Disk, error) {
	disks := info.Template.GetDisks()
	for _, candidate := range disks {
		if _, err := attachmentDiskImage(candidate, imageID); errors.Is(err, ErrConflictingAttachmentEvidence) {
			return 0, nil, err
		}
	}
	slot, disk, err := volumeDiskFromVM(info, imageID, vmID, false)
	if err != nil {
		return 0, nil, err
	}
	if err := validateUniqueVMDiskSlot(disks, slot); err != nil {
		return 0, nil, fmt.Errorf("%w: %v", ErrConflictingAttachmentEvidence, err)
	}
	return slot, disk, nil
}

func attachmentDiskImage(disk shared.Disk, imageID int) (bool, error) {
	id, present, err := diskImageReferenceForVolume(disk, imageID, true)
	if err != nil {
		if errors.Is(err, ErrConflictingAttachmentEvidence) {
			return false, err
		}
		if _, permissivePresent, permissiveErr := diskImageReference(disk, true); permissiveErr == nil && !permissivePresent {
			serial, _ := disk.Get(shared.Serial)
			if !hasDiskBacking(disk, serial) {
				return false, err
			}
		}
		return false, fmt.Errorf("%w: %v", ErrConflictingAttachmentEvidence, err)
	}
	return present && id == imageID, nil
}

func verifiedDiskTarget(disks []shared.Disk, selected shared.Disk) (string, error) {
	target, _ := selected.Get(shared.TargetDisk)
	name := strings.TrimPrefix(target, "/dev/")
	if name == "" || name == "." || name == ".." || strings.IndexFunc(name, func(r rune) bool {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '-', r == '.':
			return false
		default:
			return true
		}
	}) >= 0 {
		return "", fmt.Errorf("%w: selected VM disk target is invalid", ErrConflictingAttachmentEvidence)
	}
	matches := 0
	for _, disk := range disks {
		for _, field := range disk.GetPairs(string(shared.TargetDisk)) {
			if strings.TrimPrefix(strings.TrimSpace(field.Value), "/dev/") == name {
				matches++
			}
		}
	}
	if matches != 1 {
		return "", fmt.Errorf("%w: selected VM disk target is ambiguous", ErrConflictingAttachmentEvidence)
	}
	return target, nil
}

func attachmentDiskRecord(info *vm.VM, disks []shared.Disk, disk shared.Disk, imageID int) (VolumeDiskRecord, error) {
	slot, err := disk.GetI(shared.DiskID)
	if err != nil || slot < 0 {
		return VolumeDiskRecord{}, fmt.Errorf("%w: disk slot is invalid", ErrConflictingAttachmentEvidence)
	}
	if err := validateUniqueVMDiskSlot(disks, slot); err != nil {
		return VolumeDiskRecord{}, fmt.Errorf("%w: %v", ErrConflictingAttachmentEvidence, err)
	}
	target, err := verifiedDiskTarget(disks, disk)
	if err != nil {
		return VolumeDiskRecord{}, err
	}
	serial, _ := disk.Get(shared.Serial)
	if backing, err := disk.GetI(shared.ImageID); err == nil && backing == imageID && DeviceSerialMatchesImage(serial, imageID) {
		serial = fmt.Sprintf("onecsi-%d", imageID)
	}
	readOnly := disk.GetPairs("READONLY")
	return VolumeDiskRecord{NodeName: info.Name, NodeID: info.ID, DiskID: slot, Target: target, Serial: serial,
		ReadOnly: len(readOnly) == 1 && readOnly[0].Value == "YES", ReplacementMarked: len(disk.GetPairs(attachAttemptField)) != 0}, nil
}

func (p *PersistentDiskVolumeProvider) InspectVolumeAttachment(ctx context.Context, volume string, node string) (*VolumeAttachmentMetadata, error) {
	return p.inspectVolumeAttachment(ctx, volume, node, 0, false)
}

func (p *PersistentDiskVolumeProvider) inspectVolumeAttachment(ctx context.Context, volume, node string, expectedAbsentVMID int, acceptedDetach bool) (*VolumeAttachmentMetadata, error) {
	readImage := func(ctx context.Context, id int) (*img.Image, error) {
		info, err := p.readAttachmentImageInfo(ctx, id)
		if acceptedDetach && errors.Is(err, errAttachmentOwnershipLag) &&
			info != nil && info.RunningVMs == 0 && usedImageState(img.State(info.StateRaw)) {
			return info, nil
		}
		return info, err
	}
	volumeID, _, err := p.volumeExists(ctx, volume, readImage)
	if err != nil {
		return nil, fmt.Errorf("failed to check if volume exists while inspecting attachment metadata: %w", err)
	}
	if volumeID == -1 {
		return nil, fmt.Errorf("volume %s was not found while inspecting attachment metadata", volume)
	}

	requestedNodeID, requestedVMName := -1, ""
	if strings.TrimSpace(node) != "" {
		requestedNodeID, requestedVMName, _, err = resolveNodeVM(ctx, p.ctrl, node)
		if err != nil {
			return nil, fmt.Errorf("failed to check if node exists while inspecting attachment metadata: %w", err)
		}
	}

	vms, err := p.readAttachmentVMs(ctx, volumeID, attachmentVMIdentity{id: requestedNodeID, name: requestedVMName, lookupName: node}, expectedAbsentVMID)
	if err != nil {
		return nil, fmt.Errorf("failed to list virtual machines while inspecting volume %d attachment metadata: %w", volumeID, err)
	}
	if err := p.verifyPinnedVMDiskAbsent(ctx, volumeID, expectedAbsentVMID, vms); err != nil {
		return nil, err
	}

	imageInfo, err := readImage(ctx, volumeID)
	if err != nil {
		return nil, fmt.Errorf("failed to inspect image %d attachment metadata: %w", volumeID, err)
	}
	if imageInfo.ID != volumeID || imageInfo.Name != volume {
		return nil, fmt.Errorf("%w: image attachment metadata returned a different identity", ErrConflictingAttachmentEvidence)
	}

	imageState := fmt.Sprintf("UNKNOWN_%d", imageInfo.StateRaw)
	if parsed, stateErr := imageInfo.StateString(); stateErr == nil {
		imageState = parsed
	}

	metadata := &VolumeAttachmentMetadata{
		VolumeHandle:    volume,
		ImageID:         imageInfo.ID,
		ImageName:       imageInfo.Name,
		ImageState:      imageState,
		ImageStateRaw:   imageInfo.StateRaw,
		ImageRunningVMs: imageInfo.RunningVMs,
		ImageVMIDs:      append([]int(nil), imageInfo.VMs.ID...),
		RequestedNode:   strings.TrimSpace(node),
		RequestedNodeID: requestedNodeID,
		requestedVMName: requestedVMName,
	}

	var incompleteDiskEvidence error
	for _, vmInfo := range vms {
		disks := vmInfo.Template.GetDisks()
		seen := false
		for _, disk := range disks {
			matches, err := attachmentDiskImage(disk, volumeID)
			if err != nil {
				if errors.Is(err, ErrConflictingAttachmentEvidence) {
					return nil, err
				}
				incompleteDiskEvidence = err
			}
			if !matches {
				continue
			}
			record, err := attachmentDiskRecord(&vmInfo, disks, disk, volumeID)
			if err != nil {
				return nil, err
			}
			if requestedNodeID > 0 && vmInfo.ID == requestedNodeID {
				if seen {
					return nil, fmt.Errorf("%w: image %d has multiple disks on VM %d", ErrConflictingAttachmentEvidence, volumeID, vmInfo.ID)
				}
				seen = true
				metadata.AttachedToRequestedNode = true
			}
			metadata.DiskRecords = append(metadata.DiskRecords, record)
		}
	}

	if incompleteDiskEvidence != nil {
		return nil, incompleteDiskEvidence
	}
	if err := metadata.VerifyOwnership(); err != nil {
		return metadata, err
	}
	return metadata, nil
}

func (p *PersistentDiskVolumeProvider) ListCurrentAttachments(ctx context.Context) ([]ObservedAttachment, VMNameInventory, error) {
	rows, err := readVMPool(ctx, p.ctrl, true)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to list virtual machines: %w", err)
	}

	attachments := make([]ObservedAttachment, 0)
	vmNames := make(VMNameInventory, len(rows))
	conflictedImages := make(map[int]bool)
	incompleteImages := make(map[int]bool)
	counts := vmIdentityCounts(rows)
	for _, row := range rows {
		vmInfo, err := row.vm(vmDisks)
		if err == nil && counts[vmInfo.ID] > 1 {
			err = fmt.Errorf("%w: VM %d occurs more than once", ErrConflictingAttachmentEvidence, vmInfo.ID)
		}
		if err != nil {
			images, scoped := row.attachmentImages()
			if !scoped {
				return nil, nil, err
			}
			ids := row.candidateIDs()
			for _, name := range row.Names {
				vmNames[name] = append(vmNames[name], ids...)
				vmNames[name] = append(vmNames[name], -1, -1)
			}
			for _, imageID := range images {
				incompleteImages[imageID] = true
				attachments = append(attachments, ObservedAttachment{ImageID: imageID, NodeID: -1, DiskID: -1})
			}
			continue
		}
		vmNames[vmInfo.Name] = append(vmNames[vmInfo.Name], vmInfo.ID)
		for _, disk := range vmInfo.Template.GetDisks() {
			diskImageID, present, diskErr := diskImageReference(disk, false)
			if err := validateAttachmentDiskFields(disk, -1); err != nil {
				if diskErr != nil || !present || !diskFieldsBelongToImage(disk, diskImageID) {
					return nil, nil, err
				}
				incompleteImages[diskImageID] = true
			}
			var conflict *diskImageConflict
			if errors.As(diskErr, &conflict) {
				conflictedImages[conflict.imageID] = true
				conflictedImages[conflict.serialID] = true
				continue
			}
			if diskErr != nil {
				return nil, nil, diskErr
			}
			if !present {
				continue
			}
			diskID, diskIDErr := disk.GetI(shared.DiskID)
			if diskIDErr != nil {
				if !incompleteImages[diskImageID] {
					continue
				}
				diskID = -1
			}
			attachments = append(attachments, ObservedAttachment{
				ImageID: diskImageID, NodeName: vmInfo.Name, NodeID: vmInfo.ID, DiskID: diskID,
			})
		}
	}
	hasAttachments := false
	for _, attachment := range attachments {
		if !conflictedImages[attachment.ImageID] {
			hasAttachments = true
			break
		}
	}
	poolImages := map[int]*img.Image{}
	ambiguousPoolImages := map[int]bool{}
	var datastoreCache map[int]Datastore
	var datastoreErr error
	datastorePoolReads := 0
	loadDatastoreCache := func() {
		datastorePoolReads++
		var datastorePool []datastoreAuthorityXML
		datastorePool, datastoreErr = readDatastoreAuthorityPool(ctx, p.ctrl)
		if datastoreErr != nil {
			datastoreCache = nil
			return
		}
		datastoreCache = make(map[int]Datastore, len(datastorePool))
		for _, row := range datastorePool {
			if len(row.IDs) != 1 {
				continue
			}
			dsID, convErr := strconv.Atoi(strings.TrimSpace(row.IDs[0].Value))
			if convErr != nil {
				continue
			}
			if _, seen := datastoreCache[dsID]; seen {
				continue
			}
			if ds, dsErr := attachmentDatastoreFromPool(datastorePool, dsID); dsErr == nil {
				datastoreCache[dsID] = ds
			}
		}
	}
	if hasAttachments {
		body, poolErr := p.readImagePool(ctx)
		if poolErr != nil {
			return nil, nil, fmt.Errorf("failed to list images while listing attachments: %w", poolErr)
		}
		var pool struct {
			XMLName xml.Name                 `xml:"IMAGE_POOL"`
			Images  []pinnedImageIdentityXML `xml:"IMAGE"`
		}
		if err := xml.NewDecoder(strings.NewReader(body)).Decode(&pool); err != nil {
			return nil, nil, fmt.Errorf("failed to parse image pool while listing attachments: %w", err)
		}
		for _, row := range pool.Images {
			id, valid := row.imageID()
			if !valid {
				continue
			}
			if ambiguousPoolImages[id] {
				continue
			}
			if _, exists := poolImages[id]; exists {
				delete(poolImages, id)
				ambiguousPoolImages[id] = true
				continue
			}
			content := body[row.start:row.end]
			rawXML := "<IMAGE>" + content[:strings.LastIndexByte(content, '<')] + "</IMAGE>"
			decoded, decodeErr := decodeScopedImageInfo([]byte(rawXML))
			if decodeErr != nil {
				if errors.Is(decodeErr, ErrConflictingAttachmentEvidence) {
					delete(poolImages, id)
					ambiguousPoolImages[id] = true
				}
				continue
			}
			poolImages[id] = decoded
		}

		loadDatastoreCache()
	}
	datastoreLookupCount := 0
	imageCache := map[int]struct {
		name    string
		backend string
	}{}
	for i := range attachments {
		attachment := &attachments[i]
		imageID := attachment.ImageID
		if conflictedImages[imageID] {
			continue
		}
		imageMeta, ok := imageCache[imageID]
		if !ok {
			if ambiguousPoolImages[imageID] {
				conflictedImages[imageID] = true
				continue
			}
			imageInfo, inPool := poolImages[imageID]
			if !inPool {
				var imageErr error
				imageInfo, imageErr = p.readImageInfo(ctx, imageID)
				if IsAuthoritativeVolumeAbsence(imageErr) || errors.Is(imageErr, ErrConflictingAttachmentEvidence) {
					conflictedImages[imageID] = true
					continue
				}
				if imageErr != nil {
					return nil, nil, fmt.Errorf("failed to inspect image %d while listing attachments: %w", imageID, imageErr)
				}
			}
			if imageInfo.ID != imageID || strings.TrimSpace(imageInfo.Name) == "" {
				conflictedImages[imageID] = true
				klog.V(2).InfoS("Skipping attachment with unverified image identity", "imageID", imageID)
				continue
			}
			imageMeta.name = imageInfo.Name
			if imageInfo.DatastoreID != nil {
				datastoreLookupCount++
				if datastoreLookupCount > 1 && datastorePoolReads == 1 && transientDatastorePoolRead(datastoreErr) && ctx.Err() == nil {
					loadDatastoreCache()
				}
				if datastoreErr != nil {
					klog.V(2).InfoS("Attachment inventory backend is unknown", "imageID", imageID, "err", datastoreErr)
				} else if datastore, found := datastoreCache[*imageInfo.DatastoreID]; found {
					imageMeta.backend = datastore.Backend
				} else {
					klog.V(2).InfoS("Attachment inventory backend is unknown", "imageID", imageID, "datastoreID", *imageInfo.DatastoreID)
				}
			}
			imageCache[imageID] = imageMeta
		}
		attachment.VolumeHandle = imageMeta.name
		attachment.Backend = imageMeta.backend
		if incompleteImages[imageID] {
			attachment.DiskID = -1
		}
	}
	attachments = slices.DeleteFunc(attachments, func(a ObservedAttachment) bool { return conflictedImages[a.ImageID] })
	return attachments, vmNames, nil
}

func (p *PersistentDiskVolumeProvider) VerifyValidationDisk(ctx context.Context, imageID, datastoreID int, claimUID string) error {
	_, err := p.readValidationDisk(ctx, imageID, datastoreID, claimUID)
	return err
}

func VerifyValidationDisk(ctx context.Context, ctrl *goca.Controller, imageID, datastoreID int, claimUID string) error {
	provider := PersistentDiskVolumeProvider{ctrl: ctrl}
	return provider.VerifyValidationDisk(ctx, imageID, datastoreID, claimUID)
}

func (p *PersistentDiskVolumeProvider) readValidationDisk(ctx context.Context, imageID, datastoreID int, claimUID string, required ...string) (*img.Image, error) {
	if imageID < 0 || datastoreID < 0 || claimUID == "" {
		return nil, status.Error(codes.FailedPrecondition, "validation disk identity is incomplete")
	}
	if p.ctrl == nil {
		return nil, status.Error(codes.Unavailable, "OpenNebula validation disk readback is unavailable")
	}
	info, err := p.readScopedImageInfo(ctx, imageID, append(required, "ID", "NAME", "DATASTORE_ID", validationClaimTag, ownerTag)...)
	if err != nil {
		if errors.Is(err, ErrConflictingAttachmentEvidence) {
			return nil, status.Errorf(codes.FailedPrecondition, "unverified validation image %d: %v", imageID, err)
		}
		return nil, status.Errorf(codes.Unavailable, "cannot read validation image %d: %v", imageID, err)
	}
	markers := info.Template.GetStrs(validationClaimTag)
	if cloneTargetBoundTo(info, imageID, "pvc-"+claimUID, datastoreID) != nil ||
		verifyCloneOwner(info) != nil || len(markers) != 1 || markers[0] != claimUID {
		return nil, status.Errorf(codes.FailedPrecondition, "image %d does not prove disposable disk backing for claim UID %s on datastore %d", imageID, claimUID, datastoreID)
	}
	return info, nil
}

func (p *PersistentDiskVolumeProvider) readBoundVolumeImage(ctx context.Context, volume string, imageID int, required ...string) (*img.Image, error) {
	image, err := p.readScopedImageInfo(ctx, imageID, append(required, "ID", "NAME", "DATASTORE_ID")...)
	if err != nil {
		return nil, err
	}
	if imageID < 0 || image.ID != imageID || image.Name != volume || image.DatastoreID == nil || *image.DatastoreID < 0 {
		return nil, fmt.Errorf("image or datastore identity is unverified")
	}
	return image, nil
}

func (p *PersistentDiskVolumeProvider) InspectVolumeDatastore(ctx context.Context, volume string, imageID int) (Datastore, error) {
	image, err := p.readBoundVolumeImage(ctx, volume, imageID)
	if err != nil {
		return Datastore{}, err
	}
	return p.attachmentDatastore(ctx, *image.DatastoreID)
}

const csiDiskOwner = "csi.opennebula.io"

// Only automatic provisioning and snapshot operations require the driver
// marker. Static PVs can still use the ordinary volume lookup paths.
func diskOwnedByCSI(image *img.Image) (bool, error) {
	owners := image.Template.GetStrs(ownerTag)
	if len(owners) > 1 || len(image.Template.GetVectors(ownerTag)) != 0 {
		return false, status.Error(codes.Unavailable, "disk ownership evidence is ambiguous")
	}
	return len(owners) == 1 && owners[0] == csiDiskOwner, nil
}

// GoCA drops empty template elements. Check the raw fields as well so an
// empty duplicate cannot turn an ambiguous owner into a valid replay.
type diskReplayRequirements struct {
	fs             string
	shareable      bool
	verifiedPrefix *string
}

// WithDiskReplayRequirements scopes ordinary create retries to the requested
// disk format and access mode without affecting static volume lookups.
func WithDiskReplayRequirements(ctx context.Context, fs string, shareable bool) context.Context {
	return context.WithValue(ctx, diskReplayRequirements{}, diskReplayRequirements{fs: fs, shareable: shareable})
}

// WithDiskReplayPrefix captures the final verified prefix during synchronous
// response inspection. Legacy images without a prefix leave it empty.
func WithDiskReplayPrefix(ctx context.Context, prefix *string) context.Context {
	request, _ := ctx.Value(diskReplayRequirements{}).(diskReplayRequirements)
	request.verifiedPrefix = prefix
	return context.WithValue(ctx, diskReplayRequirements{}, request)
}

func verifyReplayTemplate(rootFS string, fields []imageAuthorityField, id int, request diskReplayRequirements, selection DatastoreSelectionConfig) error {
	values := map[string]string{}
	ambiguous := status.Error(codes.Unavailable, "disk replay metadata is ambiguous")
	conflict := status.Error(codes.AlreadyExists, "existing disk metadata differs from the requested volume")
	for _, field := range fields {
		key := field.XMLName.Local
		switch key {
		case imageSelfTag, cloneParentTag, validationClaimTag, fsTypeTag, "PERSISTENT_TYPE", "DEV_PREFIX":
		default:
			continue
		}
		value := strings.TrimSpace(field.Value)
		if _, duplicate := values[key]; duplicate || field.XMLName.Space != "" || value == "" || len(field.Children) != 0 {
			return ambiguous
		}
		values[key] = value
	}
	for _, key := range []string{imageSelfTag, cloneParentTag} {
		if raw, ok := values[key]; ok {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 0 {
				return ambiguous
			}
			if key == cloneParentTag || n != id {
				return conflict
			}
		}
	}
	// Older images may lack self, FS and DEV_PREFIX. Missing PERSISTENT_TYPE
	// denotes ordinary exclusive persistence, never shareability.
	kind := strings.ToUpper(values["PERSISTENT_TYPE"])
	if kind != "" && kind != "SHAREABLE" && kind != "IMMUTABLE" && kind != "PERSISTENT" {
		return ambiguous
	}
	prefix, err := ValidateDevPrefix(values["DEV_PREFIX"])
	if err != nil {
		return ambiguous
	}
	if values[validationClaimTag] != selection.ValidationClaimUID ||
		(rootFS != "" && !strings.EqualFold(rootFS, request.fs)) ||
		(kind == "SHAREABLE") != request.shareable || kind == "IMMUTABLE" ||
		(values[fsTypeTag] != "" && !strings.EqualFold(values[fsTypeTag], request.fs)) ||
		(prefix != "" && selection.DevPrefix != "" && !strings.EqualFold(prefix, selection.DevPrefix)) {
		return conflict
	}
	if request.verifiedPrefix != nil {
		*request.verifiedPrefix = prefix
	}
	return nil
}

func (p *PersistentDiskVolumeProvider) readReplayImage(ctx context.Context, volume string, imageID int, selection DatastoreSelectionConfig, required ...string) (*img.Image, error) {
	response, err := p.ctrl.Client.ImageInfo(ctx, imageID, true)
	CloseClientErrorResponse(err)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "cannot verify existing disk")
	}
	data := []byte(response.Body())
	var fields struct {
		FS       string `xml:"FS"`
		Template struct {
			Owners []imageAuthorityField `xml:"OWNER"`
			Fields []imageAuthorityField `xml:",any"`
		} `xml:"TEMPLATE"`
	}
	image, err := decodeScopedImageInfo(data, append(required, "ID", "NAME", "DATASTORE_ID")...)
	if err != nil || image.ID != imageID || image.Name != volume || image.DatastoreID == nil {
		return nil, status.Error(codes.Unavailable, "disk image identity or readiness is unverified")
	}
	if xml.Unmarshal(data, &fields) != nil || len(fields.Template.Owners) > 1 || (len(fields.Template.Owners) == 1 && len(fields.Template.Owners[0].Children) != 0) {
		return nil, status.Error(codes.Unavailable, "disk ownership evidence is ambiguous")
	}
	if len(fields.Template.Owners) == 0 || fields.Template.Owners[0].Value != csiDiskOwner {
		return nil, status.Error(codes.AlreadyExists, "same-name disk is not owned by this CSI driver")
	}
	request, requested := ctx.Value(diskReplayRequirements{}).(diskReplayRequirements)
	// Selector-only inspections can use legacy rows without persistence.
	// A CSI replay always supplies the requirements and must prove persistence.
	if image.Persistent == nil && requested {
		return nil, status.Error(codes.Unavailable, "disk persistence is unverified")
	}
	if image.Persistent != nil && *image.Persistent == 0 {
		return nil, status.Error(codes.AlreadyExists, "existing disk is not persistent")
	}
	// The initial datastore lookup is provisional. Only capture the final read.
	if !slices.Contains(required, "SIZE") {
		request.verifiedPrefix = nil
	}
	if err := verifyReplayTemplate(strings.TrimSpace(fields.FS), fields.Template.Fields, imageID, request, selection); err != nil {
		return nil, err
	}
	return image, nil
}

func (p *PersistentDiskVolumeProvider) InspectDiskForResponse(ctx context.Context, volume string, imageID int, expected *Datastore, cloneSourceID *int, selection DatastoreSelectionConfig) (Datastore, int64, error) {
	claimUID := selection.ValidationClaimUID
	if claimUID != "" && (expected == nil || volume != "pvc-"+claimUID) {
		return Datastore{}, 0, status.Error(codes.FailedPrecondition, "validation disk identity is incomplete")
	}
	var datastore Datastore
	var err error
	if expected != nil {
		datastore, err = ReadProvisionedDiskDatastore(ctx, *expected, selection, p.resolveDiskProvisioningDatastores)
		if err != nil {
			return Datastore{}, 0, err
		}
	} else {
		initial, err := p.readReplayImage(ctx, volume, imageID, selection)
		if err != nil {
			return Datastore{}, 0, err
		}
		candidates, err := p.resolveDiskProvisioningDatastores(ctx, selection)
		if err != nil {
			return Datastore{}, 0, status.Error(codes.Unavailable, "volume datastore is unverified")
		}
		index := slices.IndexFunc(candidates, func(candidate Datastore) bool { return candidate.ID == *initial.DatastoreID })
		if index < 0 {
			return Datastore{}, 0, status.Error(codes.Unavailable, "volume datastore is unverified")
		}
		datastore = candidates[index]
	}

	var image *img.Image
	_, replay := ctx.Value(diskReplayRequirements{}).(diskReplayRequirements)
	switch {
	case cloneSourceID == nil && (replay || expected == nil):
		image, err = p.readReplayImage(ctx, volume, imageID, selection, "STATE", "SIZE")
	case claimUID != "":
		image, err = p.readValidationDisk(ctx, imageID, datastore.ID, claimUID, "STATE", "SIZE")
	default:
		required := []string{"STATE", "SIZE"}
		if cloneSourceID != nil {
			required = append(required, ownerTag, imageSelfTag, cloneParentTag)
		}
		image, err = p.readBoundVolumeImage(ctx, volume, imageID, required...)
		if err != nil {
			return Datastore{}, 0, status.Error(codes.Unavailable, "disk image identity or readiness is unverified")
		}
	}
	if err != nil {
		return Datastore{}, 0, err
	}
	state, err := image.State()
	if err != nil || (state != img.Ready && (expected != nil || state != img.UsedPers)) {
		return Datastore{}, 0, status.Error(codes.Unavailable, "disk image identity or readiness is unverified")
	}
	if *image.DatastoreID != datastore.ID {
		return Datastore{}, 0, status.Error(codes.Unavailable, "disk image datastore differs from the verified placement")
	}
	var capacity int64
	if cloneSourceID != nil {
		if selection.DevPrefix != "" && !clonePrefixMatches(image, selection.DevPrefix) {
			return Datastore{}, 0, status.Error(codes.Unavailable, "clone DEV_PREFIX is unverified")
		}
		capacity, err = validatedCloneCapacity(image, *cloneSourceID, selection)
		if errors.Is(err, ErrCloneCapacity) {
			return Datastore{}, 0, status.Error(codes.OutOfRange, err.Error())
		}
		if err != nil {
			return Datastore{}, 0, status.Error(codes.Unavailable, "clone lineage or capacity is unverified")
		}
	} else {
		var verified bool
		capacity, verified = nativeImageCapacity(image)
		if !verified {
			return Datastore{}, 0, status.Error(codes.Unavailable, "disk image capacity is unverified")
		}
	}
	return datastore, capacity, nil
}

func (p *PersistentDiskVolumeProvider) attachmentDatastore(ctx context.Context, datastoreID int) (Datastore, error) {
	pool, err := readDatastoreAuthorityPool(ctx, p.ctrl)
	if err != nil {
		return Datastore{}, fmt.Errorf("cannot inspect attachment datastore %d: %w", datastoreID, err)
	}
	return attachmentDatastoreFromPool(pool, datastoreID)
}

func attachmentDatastoreFromPool(datastores []datastoreAuthorityXML, datastoreID int) (Datastore, error) {
	datastore, err := selectDatastoreAuthority(datastores, datastoreID, false)
	if err != nil {
		return Datastore{}, err
	}
	observed := datastoreFromSchema(datastore)
	if observed.Category != string(datastoreSchema.Image) {
		return Datastore{}, &datastoreConfigError{message: fmt.Sprintf("datastore %d is not an image datastore", datastoreID)}
	}
	if observed.Backend == datastoreTypeCeph && datastore.DiskType != cephDiskTypeRBD {
		return Datastore{}, &datastoreConfigError{message: fmt.Sprintf("datastore %d lacks consistent Ceph RBD evidence", datastoreID)}
	}
	declared, _ := compatibleSystemDatastores(datastore)
	observed.CompatibleSystemDatastores, _ = verifiedSystemDatastores(datastore, datastores, declared, nil)
	return observed, nil
}

func latestHistoryDatastoreID(vmInfo *vm.VM) (int, error) {
	if vmInfo == nil {
		return 0, &datastoreConfigError{message: "target VM information is not available"}
	}

	latest := latestHistoryRecord(vmInfo)

	if latest == nil {
		return 0, &datastoreConfigError{message: fmt.Sprintf("target VM %d does not expose a system datastore history record", vmInfo.ID)}
	}

	return latest.DSID, nil
}

func latestHistoryRecord(vmInfo *vm.VM) *vm.HistoryRecord {
	if vmInfo == nil {
		return nil
	}
	var latest *vm.HistoryRecord
	for idx := range vmInfo.HistoryRecords {
		record := &vmInfo.HistoryRecords[idx]
		if record.DSID < 0 {
			continue
		}
		if latest == nil || record.SEQ > latest.SEQ {
			latest = record
		}
	}
	return latest
}
