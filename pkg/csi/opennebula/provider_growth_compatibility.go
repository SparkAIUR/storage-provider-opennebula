package opennebula

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	img "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/image"
	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/shared"
	vm "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/vm"
)

var supportedGrowthVersion = regexp.MustCompile(`^7\.4\.(0|[1-9][0-9]*)$`)

// authorizePersistentDiskGrowth is operation-specific. Probe and satisfied-capacity
// retries retain 7.4.0 support. No result is cached across growth attempts.
func (p *PersistentDiskVolumeProvider) authorizePersistentDiskGrowth(ctx context.Context, volume string, identity attachmentVMIdentity, diskID, imageID int, expectedSize int64) error {
	vmName := identity.name
	deny := func(reason string) error {
		return &datastoreConfigError{message: fmt.Sprintf("persistent disk growth requires verified OpenNebula 7.4.1+ metadata support for non-NONE transfer targets: %s", reason)}
	}
	observe := func() (string, error) {
		image, err := p.readPersistentResizeImage(ctx, imageID, volume, vmName != "")
		if err == nil {
			var target string
			var size int64
			target, size, err = p.observeGrowthTarget(ctx, identity, diskID, image)
			if err == nil {
				if size != expectedSize {
					return "", deny("selected disk capacity changed")
				}
				return target, ctx.Err()
			}
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		return "", deny(err.Error())
	}
	target, err := observe()
	if err != nil {
		return err
	}
	version, err := p.ctrl.SystemVersionContext(ctx)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if err != nil {
		return deny(fmt.Sprintf("cannot authenticate provider version: %v", err))
	}
	if !supportedGrowthVersion.MatchString(version) {
		return deny(fmt.Sprintf("unqualified provider version %q; require canonical 7.4.patch", version))
	}
	patch, err := strconv.ParseUint(strings.TrimPrefix(version, "7.4."), 10, 64)
	if err != nil {
		return deny("provider patch version is out of range")
	}
	if target != "NONE" && patch < 1 {
		return deny(fmt.Sprintf("provider %s lacks persistent %s-target detach metadata support", version, target))
	}
	return p.verifyGrowthMutation(ctx, identity, imageID, func() error {
		current, err := observe()
		if err != nil {
			return err
		}
		if current != target {
			return deny("disk transfer target changed")
		}
		return nil
	})
}

func (p *PersistentDiskVolumeProvider) verifyGrowthMutation(ctx context.Context, identity attachmentVMIdentity, imageID int, verifyProvider func() error) error {
	admitted, ok := ctx.Value(publishMutationKey{}).(publishMutationAdmission)
	if identity.name == "" || !ok {
		return verifyProvider()
	}
	if err := p.verifyPublishMutation(ctx, identity.id, imageID, identity.name, nil); err != nil {
		return err
	}
	if err := verifyProvider(); err != nil {
		return err
	}
	if err := admitted.verifyNode(ctx); err != nil {
		return err
	}
	return ctx.Err()
}

func (p *PersistentDiskVolumeProvider) observeGrowthTarget(ctx context.Context, identity attachmentVMIdentity, diskID int, image *img.Image) (string, int64, error) {
	imageID, vmID, vmName := image.ID, identity.id, identity.name
	restoring := vmName != ""
	var censusDisk VolumeDiskRecord
	if restoring {
		var err error
		censusDisk, err = p.verifyRestorationCensus(ctx, identity, diskID, image)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return "", 0, ctxErr
			}
			return "", 0, err
		}
	}
	info, err := p.readResizeVM(ctx, vmID)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return "", 0, ctxErr
	}
	if err != nil {
		return "", 0, fmt.Errorf("cannot inspect VM identity: %w", err)
	}
	if info.ID != vmID {
		return "", 0, fmt.Errorf("VM identity changed")
	}
	state, lcm, err := info.State()
	if err != nil || ((state != vm.Active || lcm != vm.Running) && (state != vm.Poweroff || lcm != vm.LcmInit)) {
		return "", 0, fmt.Errorf("VM is not in a terminal eligible growth state")
	}
	var selected *shared.Disk
	if restoring {
		if censusDisk.NodeName != vmName {
			return "", 0, fmt.Errorf("restoration VM name differs from the census")
		}
		if err := verifyVMName(info, censusDisk.NodeName); err != nil {
			return "", 0, err
		}
		slot, disk, err := publishDiskFromVM(info, imageID, vmID)
		if err != nil || slot != diskID {
			return "", 0, fmt.Errorf("restoration attachment or disk slot is unverified")
		}
		observed, err := attachmentDiskRecord(info, info.Template.GetDisks(), *disk, imageID)
		if err != nil || observed != censusDisk {
			return "", 0, fmt.Errorf("restoration disk differs from the owner census")
		}
		selected = disk
	} else {
		// Explicit growth uses the same strict selector as completion: one
		// attachment of the image in a unique slot equal to the dispatched one.
		slot, disk, err := publishDiskFromVM(info, imageID, vmID)
		if err != nil {
			return "", 0, fmt.Errorf("ambiguous attachment identity: %w", err)
		}
		if slot != diskID {
			return "", 0, fmt.Errorf("attachment identity changed")
		}
		selected = disk
	}
	if previous, _ := selected.Get("SIZE_PREV"); strings.TrimSpace(previous) != "" {
		return "", 0, fmt.Errorf("disk growth remains pending")
	}
	if marker, _ := selected.Get("RESIZE"); marker != "" && marker != "NO" && marker != "0" && marker != "false" {
		return "", 0, fmt.Errorf("disk growth remains pending")
	}
	persistent, _ := selected.Get("PERSISTENT")
	clone, _ := selected.Get("CLONE")
	tm, _ := selected.Get("TM_MAD")
	target, _ := selected.Get("LN_TARGET")
	if !strings.EqualFold(persistent, "YES") || !strings.EqualFold(clone, "NO") || strings.TrimSpace(tm) == "" {
		return "", 0, fmt.Errorf("disk persistence, clone mode or transfer driver is unknown or inconsistent")
	}
	target = strings.ToUpper(target)
	switch target {
	case "NONE", "SYSTEM", "SELF":
	default:
		return "", 0, fmt.Errorf("effective transfer target is unknown")
	}
	size, err := diskSizeBytesFromTemplate(*selected)
	return target, size, err
}

func (p *PersistentDiskVolumeProvider) verifyRestorationCensus(ctx context.Context, identity attachmentVMIdentity, diskID int, image *img.Image) (VolumeDiskRecord, error) {
	vmID, imageID := identity.id, image.ID
	vms, err := p.readAttachmentVMs(ctx, imageID, identity)
	if err != nil {
		return VolumeDiskRecord{}, err
	}
	metadata := VolumeAttachmentMetadata{ImageStateRaw: image.StateRaw, ImageRunningVMs: image.RunningVMs,
		ImageVMIDs: image.VMs.ID, RequestedNodeID: vmID, AttachedToRequestedNode: true}
	var selected VolumeDiskRecord
	for _, info := range vms {
		slot, disk, err := publishDiskFromVM(&info, imageID, info.ID)
		if errors.Is(err, ErrAttachmentNotFound) {
			continue
		}
		if err != nil {
			return VolumeDiskRecord{}, err
		}
		record, err := attachmentDiskRecord(&info, info.Template.GetDisks(), *disk, imageID)
		if err != nil {
			return VolumeDiskRecord{}, err
		}
		metadata.DiskRecords = append(metadata.DiskRecords, record)
		if info.ID == vmID && slot == diskID {
			selected = record
		}
	}
	if err := metadata.VerifyOwnership(); err != nil {
		return VolumeDiskRecord{}, err
	}
	if selected.NodeID == 0 {
		return VolumeDiskRecord{}, fmt.Errorf("restoration disk slot differs from the owner census")
	}
	return selected, nil
}
