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
	img "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/image"
	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/shared"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

func (p *PersistentDiskVolumeProvider) CreateSnapshot(ctx context.Context, sourceVolume string, snapshotName string) (*VolumeSnapshot, error) {
	if strings.TrimSpace(sourceVolume) == "" {
		return nil, fmt.Errorf("source volume cannot be empty")
	}

	sourceVolumeID, _, err := p.VolumeExists(ctx, sourceVolume)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve source volume %q: %w", sourceVolume, err)
	}
	if sourceVolumeID == -1 {
		return nil, fmt.Errorf("source volume %q was not found", sourceVolume)
	}

	return nil, fmt.Errorf("new OpenNebula disk snapshots are unavailable until the complete backend snapshot lifecycle is qualified")
}

// An explicit NO_EXISTS from image.info is authoritative. Denials, pool
// failures and malformed responses must never establish deletion or absence.
func (p *PersistentDiskVolumeProvider) snapshotImage(ctx context.Context, imageID int) (*img.Image, error) {
	response, err := p.ctrl.Client.ImageInfo(ctx, imageID, true)
	if IsAuthoritativeVolumeAbsence(err) {
		return nil, nil
	}
	if err != nil {
		return nil, status.Error(codes.Unavailable, "cannot inspect snapshot source image")
	}
	info, err := decodeSnapshotImage([]byte(response.Body()))
	if err != nil || info.ID != imageID {
		return nil, status.Error(codes.Unavailable, "snapshot source image identity is unverified")
	}
	return info, nil
}

// Unknown rows must never be interpreted as proof that no snapshots exist.
func validateSnapshotContainers(containers []imageAuthorityField) error {
	if len(containers) > 1 {
		return fmt.Errorf("%w: duplicate snapshot container", ErrConflictingAttachmentEvidence)
	}
	for _, container := range containers {
		if strings.TrimSpace(container.Value) != "" {
			return fmt.Errorf("%w: unexpected snapshot text", ErrConflictingAttachmentEvidence)
		}
		for _, row := range container.Children {
			if row.XMLName.Local != "SNAPSHOT" || row.XMLName.Space != "" {
				return fmt.Errorf("%w: unknown snapshot row", ErrConflictingAttachmentEvidence)
			}
		}
	}
	return nil
}

func decodeSnapshotImage(data []byte) (*img.Image, error) {
	// GoCA decodes a missing ID as zero, which is itself a valid snapshot.
	var inventory struct {
		Containers []imageAuthorityField `xml:"SNAPSHOTS"`
		Owners     []string              `xml:"TEMPLATE>OWNER"`
	}
	if err := xml.Unmarshal(data, &inventory); err != nil || validateSnapshotContainers(inventory.Containers) != nil {
		return nil, status.Error(codes.Unavailable, "snapshot source evidence is incomplete")
	}
	required := []string{"ID", "NAME"}
	if slices.Contains(inventory.Owners, csiDiskOwner) {
		required = append(required, ownerTag, "STATE", "RUNNING_VMS", "VMS", "CLONING_OPS")
	}
	info, err := decodeScopedImageInfo(data, required...)
	var rows []imageAuthorityField
	if len(inventory.Containers) == 1 {
		rows = inventory.Containers[0].Children
	}
	if err != nil || len(rows) != len(info.Snapshots.Snapshots) {
		return nil, status.Error(codes.Unavailable, "snapshot inventory is unverified")
	}
	seen := make(map[int]bool)
	for i, row := range rows {
		var identity imageIdentityXML
		for _, field := range row.Children {
			if field.XMLName.Local == "ID" {
				if len(field.Children) != 0 {
					return nil, status.Error(codes.Unavailable, "snapshot identity is malformed")
				}
				identity.IDs = append(identity.IDs, field.Value)
			}
		}
		id, valid := identity.imageID()
		if !valid || seen[id] || id != info.Snapshots.Snapshots[i].ID {
			return nil, status.Error(codes.Unavailable, "snapshot identity is ambiguous")
		}
		seen[id] = true
	}
	return info, nil
}

func readySnapshotSource(info *img.Image) (bool, error) {
	owned, err := diskOwnedByCSI(info)
	if err != nil || !owned {
		return false, err
	}
	if info.StateRaw != int(img.Ready) {
		return false, status.Error(codes.FailedPrecondition, "snapshot source image is not ready")
	}
	if _, err := validateAttachmentImage(info); err != nil {
		return false, status.Error(codes.Unavailable, "snapshot source usage is inconsistent")
	}
	return true, nil
}

func (p *PersistentDiskVolumeProvider) DeleteSnapshot(ctx context.Context, handle string) error {
	imageID, snapshotID, err := DecodeVolumeSnapshotID(handle)
	if err != nil || imageID < 0 || snapshotID < 0 {
		return status.Error(codes.InvalidArgument, "invalid disk snapshot ID")
	}
	info, err := p.snapshotImage(ctx, imageID)
	if err != nil || info == nil {
		return err
	}
	if owned, err := readySnapshotSource(info); err != nil {
		return err
	} else if !owned {
		return status.Error(codes.FailedPrecondition, "snapshot source is not owned by this CSI driver")
	}
	if _, err := imageSnapshotByID(info, snapshotID); err != nil {
		return nil
	}
	metadata, err := p.InspectVolumeAttachment(ctx, info.Name, "")
	if err != nil || metadata.ImageID != imageID || metadata.ImageStateRaw != int(img.Ready) ||
		metadata.ImageRunningVMs != 0 || len(metadata.ImageVMIDs) != 0 || len(metadata.DiskRecords) != 0 {
		return status.Error(codes.Unavailable, "snapshot source attachment evidence is unverified")
	}
	// The VM census may span multiple provider reads. Rebind the target
	// and recheck ownership immediately before the destructive operation.
	current, err := p.snapshotImage(ctx, imageID)
	if err != nil || current == nil {
		return err
	}
	if owned, err := readySnapshotSource(current); err != nil || !owned || current.Name != info.Name {
		return status.Error(codes.Unavailable, "snapshot source changed before deletion")
	}
	if _, err := imageSnapshotByID(current, snapshotID); err != nil {
		return nil
	}
	if err := p.ctrl.Image(imageID).Snapshot(snapshotID).DeleteContext(ctx); err != nil {
		return status.Error(codes.Unavailable, "snapshot deletion could not be confirmed")
	}
	return p.waitForResourceStatusContext(ctx, imageID, p.hotplugPolicy.BaseTimeout, func(ctx context.Context, id int) (bool, error) {
		current, err := p.snapshotImage(ctx, id)
		if err != nil {
			return false, err
		}
		if current == nil {
			return true, nil
		}
		owned, err := diskOwnedByCSI(current)
		if err != nil || !owned || current.Name != info.Name {
			return false, status.Error(codes.Unavailable, "snapshot source changed during deletion")
		}
		state, err := current.State()
		if err != nil {
			return false, status.Error(codes.Unavailable, "cannot verify snapshot source state")
		}
		if state == img.Error || state == img.Disabled {
			return false, fmt.Errorf("backend snapshot deletion failed for image %d (%s): %s", id, state, imageTemplateErrorDetail(current, state))
		}
		if state != img.Ready {
			return false, nil
		}
		if _, err := readySnapshotSource(current); err != nil {
			return false, err
		}
		_, err = imageSnapshotByID(current, snapshotID)
		return err != nil, nil
	})
}

func (p *PersistentDiskVolumeProvider) ListSnapshots(ctx context.Context, snapshotID string, sourceVolumeID string, maxEntries int32, startingToken string) ([]VolumeSnapshot, string, error) {
	var snapshots []VolumeSnapshot
	var err error
	if snapshotID != "" || sourceVolumeID != "" {
		snapshots, err = p.filteredDiskSnapshots(ctx, snapshotID, sourceVolumeID)
	} else {
		snapshots, err = p.allDiskSnapshots(ctx)
	}
	if err != nil {
		return nil, "", err
	}
	sort.Slice(snapshots, func(i, j int) bool { return snapshots[i].SnapshotID < snapshots[j].SnapshotID })

	start := 0
	if strings.TrimSpace(startingToken) != "" {
		value, err := strconv.Atoi(startingToken)
		if err != nil || value < 0 {
			return nil, "", fmt.Errorf("invalid starting token %q", startingToken)
		}
		start = value
	}
	if start > len(snapshots) {
		return nil, "", fmt.Errorf("starting token %q is out of range", startingToken)
	}

	end := len(snapshots)
	nextToken := ""
	if maxEntries > 0 && int(maxEntries) < len(snapshots)-start {
		end = start + int(maxEntries)
		nextToken = strconv.Itoa(end)
	}

	return append([]VolumeSnapshot(nil), snapshots[start:end]...), nextToken, nil
}

func (p *PersistentDiskVolumeProvider) filteredDiskSnapshots(ctx context.Context, snapshotID, sourceVolumeID string) ([]VolumeSnapshot, error) {
	var imageID, wanted int
	var err error
	if snapshotID != "" {
		imageID, wanted, err = DecodeVolumeSnapshotID(snapshotID)
		if err != nil || imageID < 0 || wanted < 0 {
			return nil, status.Error(codes.InvalidArgument, "invalid disk snapshot ID")
		}
	} else {
		imageID, err = p.lookupImageID(ctx, sourceVolumeID)
		if errors.Is(err, ErrVolumeNotFound) {
			return nil, nil
		}
		if err != nil {
			return nil, status.Error(codes.Unavailable, "snapshot source lookup failed")
		}
	}
	info, err := p.snapshotImage(ctx, imageID)
	if err != nil || info == nil {
		return nil, err
	}
	if sourceVolumeID != "" && info.Name != sourceVolumeID {
		if snapshotID != "" {
			return nil, nil
		}
		return nil, status.Error(codes.Unavailable, "snapshot source identity changed")
	}
	if owned, err := readySnapshotSource(info); err != nil || !owned {
		return nil, err
	}
	if snapshotID != "" {
		if snapshot, err := imageSnapshotByID(info, wanted); err == nil {
			return []VolumeSnapshot{convertImageSnapshot(info, snapshot)}, nil
		}
		return nil, nil
	}
	return convertImageSnapshots(info), nil
}

func (p *PersistentDiskVolumeProvider) allDiskSnapshots(ctx context.Context) ([]VolumeSnapshot, error) {
	body, err := p.readImagePool(ctx)
	var pool struct {
		XMLName xml.Name `xml:"IMAGE_POOL"`
		Images  []struct {
			Raw        string                `xml:",innerxml"`
			Owners     []string              `xml:"TEMPLATE>OWNER"`
			Containers []imageAuthorityField `xml:"SNAPSHOTS"`
		} `xml:"IMAGE"`
	}
	if err != nil || xml.Unmarshal([]byte(body), &pool) != nil {
		return nil, status.Error(codes.Unavailable, "cannot enumerate snapshot sources")
	}
	var snapshots []VolumeSnapshot
	seen := make(map[int]bool)
	for _, row := range pool.Images {
		if !slices.Contains(row.Owners, csiDiskOwner) {
			continue
		}
		if validateSnapshotContainers(row.Containers) != nil {
			return nil, status.Error(codes.Unavailable, "snapshot inventory is unverified")
		}
		if len(row.Containers) == 0 || len(row.Containers[0].Children) == 0 {
			continue
		}
		info, err := decodeSnapshotImage([]byte("<IMAGE>" + row.Raw + "</IMAGE>"))
		if err != nil {
			return nil, err
		}
		owned, err := readySnapshotSource(info)
		if err != nil {
			return nil, err
		}
		if !owned || seen[info.ID] {
			return nil, status.Error(codes.Unavailable, "snapshot source identity is ambiguous")
		}
		seen[info.ID] = true
		snapshots = append(snapshots, convertImageSnapshots(info)...)
	}
	return snapshots, nil
}

func imageSnapshotByID(imageInfo *img.Image, snapshotID int) (shared.Snapshot, error) {
	for _, snapshot := range imageInfo.Snapshots.Snapshots {
		if snapshot.ID == snapshotID {
			return snapshot, nil
		}
	}

	return shared.Snapshot{}, fmt.Errorf("snapshot %d was not found in image %d", snapshotID, imageInfo.ID)
}

func convertImageSnapshots(imageInfo *img.Image) []VolumeSnapshot {
	converted := make([]VolumeSnapshot, 0, len(imageInfo.Snapshots.Snapshots))
	for _, snapshot := range imageInfo.Snapshots.Snapshots {
		converted = append(converted, convertImageSnapshot(imageInfo, snapshot))
	}
	return converted
}

func convertImageSnapshot(imageInfo *img.Image, snapshot shared.Snapshot) VolumeSnapshot {
	return VolumeSnapshot{
		SnapshotID:     EncodeVolumeSnapshotID(imageInfo.ID, snapshot.ID),
		SourceVolumeID: imageInfo.Name,
		CreationTime:   time.Unix(int64(snapshot.Date), 0).UTC(),
		SizeBytes:      int64(snapshot.Size) * sizeConversion,
		ReadyToUse:     true,
	}
}
