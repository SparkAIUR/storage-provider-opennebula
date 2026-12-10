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
	"fmt"
	img "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/image"
	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/shared"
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

func (p *PersistentDiskVolumeProvider) DeleteSnapshot(ctx context.Context, handle string) error {
	imageID, snapshotID, err := DecodeVolumeSnapshotID(handle)
	if err != nil {
		return err
	}
	info, err := p.ctrl.Image(imageID).InfoContext(ctx, true)
	if err != nil {
		return err
	}
	state, err := info.State()
	if err != nil {
		return err
	}
	if state != img.Ready {
		return &datastoreConfigError{message: "source image is attached or not ready; existing snapshot deletion requires verified VM-side lifecycle and is not available in this mode"}
	}
	metadata, err := p.InspectVolumeAttachment(ctx, info.Name, "")
	if err != nil {
		return err
	}
	if metadata.ImageID != imageID || metadata.ImageRunningVMs != 0 || len(metadata.ImageVMIDs) != 0 || len(metadata.DiskRecords) != 0 {
		return &datastoreConfigError{message: "snapshot source ownership is inconsistent; no deletion performed"}
	}
	if _, err := imageSnapshotByID(info, snapshotID); err != nil {
		return nil
	}
	if err := p.ctrl.Image(imageID).Snapshot(snapshotID).DeleteContext(ctx); err != nil {
		return err
	}
	return p.waitForResourceStatusContext(ctx, imageID, p.hotplugPolicy.BaseTimeout, func(ctx context.Context, id int) (bool, error) {
		current, e := p.ctrl.Image(id).InfoContext(ctx, true)
		if e != nil {
			return false, e
		}
		state, e := current.State()
		if e != nil {
			return false, e
		}
		if state == img.Error || state == img.Disabled {
			return false, fmt.Errorf("backend snapshot deletion failed for image %d (%s): %s", id, state, imageTemplateErrorDetail(current, state))
		}
		_, e = imageSnapshotByID(current, snapshotID)
		return e != nil && state == img.Ready, nil
	})
}

func (p *PersistentDiskVolumeProvider) ListSnapshots(ctx context.Context, snapshotID string, sourceVolumeID string, maxEntries int32, startingToken string) ([]VolumeSnapshot, string, error) {
	snapshots := make([]VolumeSnapshot, 0)

	switch {
	case strings.TrimSpace(snapshotID) != "":
		imageID, imageSnapshotID, err := DecodeVolumeSnapshotID(snapshotID)
		if err != nil {
			return nil, "", err
		}

		imageInfo, err := p.ctrl.Image(imageID).InfoContext(ctx, true)
		if err != nil {
			return nil, "", fmt.Errorf("failed to inspect image %d while listing snapshot %q: %w", imageID, snapshotID, err)
		}
		snapshot, err := imageSnapshotByID(imageInfo, imageSnapshotID)
		if err != nil {
			return nil, "", err
		}
		snapshots = append(snapshots, convertImageSnapshot(imageInfo, snapshot))
	case strings.TrimSpace(sourceVolumeID) != "":
		imageID, _, err := p.VolumeExists(ctx, sourceVolumeID)
		if err != nil {
			return nil, "", fmt.Errorf("failed to resolve source volume %q: %w", sourceVolumeID, err)
		}
		if imageID == -1 {
			return nil, "", fmt.Errorf("source volume %q was not found", sourceVolumeID)
		}

		imageInfo, err := p.ctrl.Image(imageID).InfoContext(ctx, true)
		if err != nil {
			return nil, "", fmt.Errorf("failed to inspect source volume %q: %w", sourceVolumeID, err)
		}
		if state, e := imageInfo.State(); e != nil || state != img.Ready {
			return nil, "", &datastoreConfigError{message: "attached or transitional source snapshot inventory is incomplete; VM-side lifecycle inspection requires operator reconciliation"}
		}
		snapshots = append(snapshots, convertImageSnapshots(imageInfo)...)
	default:
		pool, err := p.ctrl.Images().InfoContext(ctx)
		if err != nil {
			return nil, "", fmt.Errorf("failed to list images while enumerating snapshots: %w", err)
		}
		for _, imageInfo := range pool.Images {
			imageCopy := imageInfo
			snapshots = append(snapshots, convertImageSnapshots(&imageCopy)...)
		}
	}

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
	if maxEntries > 0 && start+int(maxEntries) < len(snapshots) {
		end = start + int(maxEntries)
		nextToken = strconv.Itoa(end)
	}

	return append([]VolumeSnapshot(nil), snapshots[start:end]...), nextToken, nil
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
