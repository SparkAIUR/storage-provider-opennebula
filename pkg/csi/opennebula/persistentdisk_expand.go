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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"math"
	"strconv"
)

type expansionLimitKey struct{}

// WithExpansionLimit carries the CSI upper bound through both provider interfaces.
func WithExpansionLimit(ctx context.Context, limit int64) context.Context {
	return context.WithValue(ctx, expansionLimitKey{}, limit)
}

func checkExpansionLimit(ctx context.Context, size int64) error {
	if limit, _ := ctx.Value(expansionLimitKey{}).(int64); limit > 0 && size > limit {
		return status.Error(codes.OutOfRange, "expanded capacity exceeds requested limit")
	}
	return nil
}

func (p *PersistentDiskVolumeProvider) ExpandVolume(ctx context.Context, volume string, size int64, allowDetached bool) (int64, error) {
	if size <= 0 {
		return 0, fmt.Errorf("requested capacity must be positive")
	}
	if err := checkExpansionLimit(ctx, size); err != nil {
		return 0, err
	}
	if err := p.verifyPinnedVolumeHandle(ctx, volume); err != nil {
		return 0, err
	}
	id, current, err := p.volumeExists(ctx, volume, func(ctx context.Context, id int) (*img.Image, error) {
		return p.readResizeImage(ctx, id, volume, false)
	})
	if err != nil {
		return 0, err
	}
	if err := checkExpansionLimit(ctx, int64(current)); err != nil {
		return 0, err
	}
	if size < int64(current) {
		return 0, &datastoreConfigError{message: "shrinking volumes is unsupported"}
	}
	vmID, diskID, attached, _, err := p.findAttachedVolumeDisk(ctx, id)
	if err != nil {
		return 0, err
	}
	if !attached {
		if size == int64(current) {
			return int64(current), nil
		}
		return 0, &datastoreConfigError{message: "detached disk growth is unsupported; attach the volume and retry"}
	}
	return p.expandAttachedDisk(ctx, volume, attachmentVMIdentity{id: vmID}, diskID, id, size)
}

func (p *PersistentDiskVolumeProvider) expandAttachedDisk(ctx context.Context, volume string, identity attachmentVMIdentity, diskID, id int, size int64) (int64, error) {
	vmID, vmName := identity.id, identity.name
	actual, err := p.completedDiskSize(ctx, vmID, diskID, id, vmName)
	if err != nil {
		return 0, err
	}
	if actual < size && actual > 0 {
		if err := p.authorizePersistentDiskGrowth(ctx, volume, identity, diskID, id, actual); err != nil {
			return 0, err
		}
		mb := size / sizeConversion
		if size%sizeConversion != 0 {
			mb++
		}
		if mb > math.MaxInt64/sizeConversion {
			return 0, status.Error(codes.OutOfRange, "rounded disk size overflows capacity")
		}
		if err := checkExpansionLimit(ctx, mb*sizeConversion); err != nil {
			return 0, err
		}
		if err := p.ctrl.VM(vmID).Disk(diskID).ResizeContext(ctx, strconv.FormatInt(mb, 10)); err != nil {
			return 0, fmt.Errorf("resize outcome uncertain; retry after observing completion: %w", err)
		}
	}
	var completed int64
	err = p.waitForResourceStatusContext(ctx, id, p.hotplugPolicy.MaxTimeout, func(ctx context.Context, _ int) (bool, error) {
		observed, e := p.completedDiskSize(ctx, vmID, diskID, id, vmName)
		if e != nil {
			return false, e
		}
		completed = observed
		return observed >= size, nil
	})
	if err != nil {
		return 0, err
	}
	if err := checkExpansionLimit(ctx, completed); err != nil {
		return 0, err
	}
	if err := p.persistVerifiedSize(ctx, volume, identity, diskID, id, completed); err != nil {
		return 0, err
	}
	return completed, nil
}

func diskSizeBytesFromTemplate(disk shared.Disk) (int64, error) {
	sizeMB, err := disk.GetI(shared.Size)
	if err != nil {
		return 0, err
	}
	if sizeMB <= 0 || int64(sizeMB) > math.MaxInt64/sizeConversion {
		return 0, fmt.Errorf("%w: VM disk capacity is invalid or out of range", ErrConflictingAttachmentEvidence)
	}
	return int64(sizeMB) * sizeConversion, nil
}
