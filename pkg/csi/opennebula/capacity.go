package opennebula

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/OpenNebula/one/src/oca/go/src/goca/parameters"
	img "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/image"
	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/shared"
	vm "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/vm"
)

const requestedSizeTag = "CSI_REQUESTED_SIZE_BYTES"

var ErrRestorationDiskSlotChanged = errors.New("restoration disk slot differs")

func restorationDiskSlotError(expected, observed int) error {
	return fmt.Errorf("%w: expected %d, observed %d", ErrRestorationDiskSlotChanged, expected, observed)
}

func effectiveImageSize(info *img.Image) (int64, error) {
	size := int64(info.Size) * sizeConversion
	if raw, err := info.Template.GetStr(requestedSizeTag); err == nil && raw != "" {
		recorded, e := strconv.ParseInt(raw, 10, 64)
		if e != nil || recorded <= 0 {
			return 0, fmt.Errorf("invalid verified requested capacity on image %d", info.ID)
		}
		if recorded > size {
			size = recorded
		}
	}
	return size, nil
}

// A disk's requested SIZE is optimistic while RESIZE/SIZE_PREV or resize LCM state remains.
// Every completion read, for explicit growth and restoration alike, must
// observe exactly the dispatched VM, a single attachment of the image and a
// unique slot equal to the dispatched one; contrary evidence never yields a
// size that could be persisted as verified capacity.
func (p *PersistentDiskVolumeProvider) completedDiskSize(ctx context.Context, vmID, diskID, imageID int, vmName string) (int64, error) {
	// The strict reader refuses a response for any other VM.
	info, err := p.readResizeVM(ctx, vmID)
	if err != nil {
		return 0, err
	}
	if vmName != "" {
		if err := verifyVMName(info, vmName); err != nil {
			return 0, err
		}
	}
	selectedID, disk, err := publishDiskFromVM(info, imageID, vmID)
	if err != nil {
		return 0, err
	}
	if selectedID != diskID {
		if vmName != "" {
			return 0, restorationDiskSlotError(diskID, selectedID)
		}
		return 0, fmt.Errorf("%w: resize identity changed: image %d vm %d disk %d now in slot %d", ErrConflictingAttachmentEvidence, imageID, vmID, diskID, selectedID)
	}
	return completedSelectedDiskSize(info, *disk)
}

// readResizeVM reads resize evidence through the strict raw VM reader for
// explicit growth and restoration alike, so repeated or conflicting identity,
// state or disk elements cannot be hidden by scalar decoding.
func (p *PersistentDiskVolumeProvider) readResizeVM(ctx context.Context, vmID int) (*vm.VM, error) {
	return p.readVMInfo(ctx, vmID, vmDisks|vmState)
}

func (p *PersistentDiskVolumeProvider) readResizeImage(ctx context.Context, imageID int, volume string, ownership bool) (*img.Image, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	required := []string{"ID", "NAME", "SIZE"}
	read := p.readScopedImageInfo
	if ownership {
		read = p.readAttachmentImageInfo
	}
	info, err := read(ctx, imageID, required...)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	if err != nil {
		return nil, err
	}
	if info.ID != imageID || info.Name != volume {
		return nil, fmt.Errorf("%w: resize image identity differs from the expected ID or handle", ErrConflictingAttachmentEvidence)
	}
	self, err := imageIdentityNumber(info, imageSelfTag)
	if err != nil {
		return nil, err
	}
	if self >= 0 && self != info.ID {
		return nil, fmt.Errorf("%w: clone capacity is not normalized", ErrConflictingAttachmentEvidence)
	}
	if info.Size <= 0 || int64(info.Size) > math.MaxInt64/sizeConversion {
		return nil, fmt.Errorf("%w: resize image capacity is invalid or out of range", ErrConflictingAttachmentEvidence)
	}
	return info, nil
}

func (p *PersistentDiskVolumeProvider) readPersistentResizeImage(ctx context.Context, imageID int, volume string, ownership bool) (*img.Image, error) {
	info, err := p.readResizeImage(ctx, imageID, volume, ownership)
	if err != nil {
		return nil, err
	}
	if info.Persistent == nil || *info.Persistent != 1 {
		return nil, fmt.Errorf("%w: image persistence is unknown or inconsistent", ErrConflictingAttachmentEvidence)
	}
	return info, nil
}

func completedSelectedDiskSize(info *vm.VM, disk shared.Disk) (int64, error) {
	state, lcm, err := info.State()
	if err != nil {
		return 0, err
	}
	if strings.Contains(lcm.String(), "RESIZE") {
		return 0, nil
	}
	if (state != vm.Active || lcm != vm.Running) && (state != vm.Poweroff || lcm != vm.LcmInit) {
		return 0, fmt.Errorf("VM is not in an eligible resize-completion state: %s/%s", state, lcm)
	}
	if prev, e := disk.Get("SIZE_PREV"); e == nil && strings.TrimSpace(prev) != "" {
		return 0, nil
	}
	if marker, e := disk.Get("RESIZE"); e == nil && marker != "" && marker != "NO" && marker != "0" && marker != "false" {
		return 0, nil
	}
	return diskSizeBytesFromTemplate(disk)
}

// resolveDetachVolumeSizeBytes verifies disk capacity for detach. It fails closed
// whenever an active resize is observed (RESIZE/SIZE_PREV or a *RESIZE* LCM state),
// while distinguishing non-resize ACTIVE/HOTPLUG so waitForDetachState can wait
// for the VM to return to RUNNING.
func resolveDetachVolumeSizeBytes(info *vm.VM, disk shared.Disk) (int64, bool, error) {
	if prev, e := disk.Get("SIZE_PREV"); e == nil && strings.TrimSpace(prev) != "" {
		return 0, false, fmt.Errorf("disk resize remains pending")
	}
	if marker, e := disk.Get("RESIZE"); e == nil && marker != "" && marker != "NO" && marker != "0" && marker != "false" {
		return 0, false, fmt.Errorf("disk resize remains pending")
	}
	state, lcm, err := info.State()
	if err != nil {
		return 0, false, err
	}
	if strings.Contains(lcm.String(), "RESIZE") {
		return 0, false, fmt.Errorf("VM disk resize in progress: %s/%s", state, lcm)
	}
	if (state == vm.Active && lcm == vm.Running) || (state == vm.Poweroff && lcm == vm.LcmInit) {
		size, err := diskSizeBytesFromTemplate(disk)
		return size, false, err
	}
	if state == vm.Active && lcm == vm.Hotplug {
		size, err := diskSizeBytesFromTemplate(disk)
		return size, true, err
	}
	return 0, false, fmt.Errorf("VM is not in an eligible detach state: %s/%s", state, lcm)
}

func (p *PersistentDiskVolumeProvider) persistVerifiedSize(ctx context.Context, volume string, identity attachmentVMIdentity, diskID, id int, completed int64) error {
	var size int64
	err := p.verifyGrowthMutation(ctx, identity, id, func() error {
		info, err := p.readPersistentResizeImage(ctx, id, volume, true)
		if err != nil {
			return err
		}
		existing, err := effectiveImageSize(info)
		if err != nil {
			return err
		}
		_, actual, err := p.observeGrowthTarget(ctx, identity, diskID, info)
		if err != nil {
			return err
		}
		if actual != completed {
			return fmt.Errorf("completed capacity changed before recording it")
		}
		size = max(existing, completed)
		return nil
	})
	if err != nil {
		return err
	}
	tpl := img.NewTemplate()
	if err := tpl.AddPair(requestedSizeTag, strconv.FormatInt(size, 10)); err != nil {
		return err
	}
	if err := p.ctrl.Image(id).UpdateContext(ctx, tpl.String(), parameters.Merge); err != nil {
		return err
	}
	info, err := p.readPersistentResizeImage(ctx, id, volume, false)
	if err != nil {
		return err
	}
	markers := info.Template.GetStrs(requestedSizeTag)
	if len(markers) != 1 || markers[0] != strconv.FormatInt(size, 10) {
		return fmt.Errorf("verified size metadata readback failed for image %d", id)
	}
	return nil
}

func (p *PersistentDiskVolumeProvider) RestoreVolumeCapacity(ctx context.Context, volume string, vmID, imageID int) error {
	admitted, _ := ctx.Value(publishMutationKey{}).(publishMutationAdmission)
	return p.restoreVolumeCapacity(ctx, volume, imageID, attachmentVMIdentity{id: vmID, lookupName: admitted.node})
}

func (p *PersistentDiskVolumeProvider) restoreVolumeCapacity(ctx context.Context, volume string, imageID int, identity attachmentVMIdentity) error {
	info, err := p.readResizeImage(ctx, imageID, volume, false)
	if err != nil {
		return err
	}
	raw, err := info.Template.GetStr(requestedSizeTag)
	if err != nil || raw == "" {
		return nil
	}
	desired, err := effectiveImageSize(info)
	if err != nil {
		return err
	}
	vmID := identity.id
	if identity.name == "" && identity.lookupName != "" {
		resolvedID, name, _, err := resolveNodeVM(ctx, p.ctrl, identity.lookupName)
		if err != nil {
			return err
		}
		if resolvedID != vmID {
			return fmt.Errorf("%w: restoration VM identity changed", ErrConflictingAttachmentEvidence)
		}
		identity.name = name
	}
	vmInfo, err := p.readVMInfo(ctx, vmID, vmDisks|vmState)
	if err != nil {
		return err
	}
	if identity.name == "" {
		identity.name = vmInfo.Name
	} else if err := verifyVMName(vmInfo, identity.name); err != nil {
		return err
	}
	slot, _, err := publishDiskFromVM(vmInfo, imageID, vmID)
	if err != nil {
		return err
	}
	actual, err := p.completedDiskSize(ctx, vmID, slot, imageID, vmInfo.Name)
	if err != nil {
		return err
	}
	if actual < desired {
		_, err = p.expandAttachedDisk(ctx, volume, identity, slot, imageID, desired)
		return err
	}
	return nil
}
