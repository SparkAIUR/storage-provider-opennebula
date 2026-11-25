package opennebula

import (
	"context"
	"fmt"
	"strconv"

	"github.com/OpenNebula/one/src/oca/go/src/goca/parameters"
	img "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/image"
)

const imageSelfTag = "CSI_IMAGE_ID"
const cloneParentTag = "CSI_CLONE_SOURCE_IMAGE_ID"

// singleTemplateValue refuses a template key that appears more than once, so
// ownership and lineage are never decided by which duplicate a decoder keeps.
func singleTemplateValue(info *img.Image, key string) error {
	if len(info.Template.GetStrs(key)) > 1 {
		return fmt.Errorf("%w: image %d repeats %s", ErrConflictingAttachmentEvidence, info.ID, key)
	}
	return nil
}

func imageIdentityNumber(info *img.Image, key string) (int, error) {
	if err := singleTemplateValue(info, key); err != nil {
		return 0, err
	}
	raw, err := info.Template.GetStr(key)
	if err != nil {
		return -1, nil
	}
	id, err := strconv.Atoi(raw)
	if err != nil || id < 0 {
		return 0, fmt.Errorf("invalid %s on image %d", key, info.ID)
	}
	return id, nil
}

// OpenNebula clone_template copies the whole template. A child's inherited self
// marker is durable origin evidence even if its clone acknowledgement was lost.
func (p *PersistentDiskVolumeProvider) normalizeImageIdentity(ctx context.Context, info *img.Image, authorize func(context.Context, int) error) (*img.Image, error) {
	if err := verifyCloneOwner(info); err != nil {
		return nil, err
	}
	self, err := imageIdentityNumber(info, imageSelfTag)
	if err != nil {
		return nil, err
	}
	parent, err := imageIdentityNumber(info, cloneParentTag)
	if err != nil {
		return nil, err
	}
	if self == info.ID {
		return info, nil
	}
	if self >= 0 {
		return nil, fmt.Errorf("%w: source clone lineage is not normalized", ErrCloneConflict)
	}
	if parent == info.ID {
		return nil, fmt.Errorf("image cannot be its own clone parent")
	}
	if authorize != nil {
		if info.DatastoreID == nil {
			return nil, fmt.Errorf("%w: clone source datastore is unavailable", ErrConflictingAttachmentEvidence)
		}
		if err := authorize(ctx, *info.DatastoreID); err != nil {
			return nil, err
		}
	}
	return p.writeImageIdentity(ctx, info, parent, 0)
}

func (p *PersistentDiskVolumeProvider) writeImageIdentity(ctx context.Context, info *img.Image, parent int, capacity int64) (*img.Image, error) {
	tpl := img.NewTemplate()
	if err := tpl.AddPair(imageSelfTag, strconv.Itoa(info.ID)); err != nil {
		return nil, err
	}
	if parent >= 0 {
		if err := tpl.AddPair(cloneParentTag, strconv.Itoa(parent)); err != nil {
			return nil, err
		}
	}
	required := []string{"ID", "NAME", "DATASTORE_ID"}
	if capacity > 0 {
		required = append(required, "STATE", "SIZE")
		if err := tpl.AddPair(requestedSizeTag, strconv.FormatInt(capacity, 10)); err != nil {
			return nil, err
		}
	}
	if err := p.ctrl.Image(info.ID).UpdateContext(ctx, tpl.String(), parameters.Merge); err != nil {
		return nil, err
	}
	current, err := p.readScopedImageInfo(ctx, info.ID, required...)
	if err != nil {
		return nil, err
	}
	recorded, e := imageIdentityNumber(current, imageSelfTag)
	recordedParent, e2 := imageIdentityNumber(current, cloneParentTag)
	if err := verifyCloneOwner(current); err != nil {
		return nil, err
	}
	if e != nil || e2 != nil || current.ID != info.ID || current.Name != info.Name || recorded != info.ID || recordedParent != parent {
		return nil, fmt.Errorf("image identity normalization readback differs")
	}
	if current.DatastoreID == nil || info.DatastoreID == nil || *current.DatastoreID != *info.DatastoreID {
		return nil, fmt.Errorf("%w: image datastore identity normalization readback differs", ErrConflictingAttachmentEvidence)
	}
	if capacity > 0 {
		markers := current.Template.GetStrs(requestedSizeTag)
		if current.Size != info.Size || len(markers) != 1 || markers[0] != strconv.FormatInt(capacity, 10) {
			return nil, fmt.Errorf("%w: clone target capacity normalization readback differs", ErrConflictingAttachmentEvidence)
		}
	}
	return current, nil
}

func (p *PersistentDiskVolumeProvider) verifyCloneTarget(ctx context.Context, target *img.Image, sourceID int, authorize func(context.Context, int) error) error {
	if target.ID == sourceID {
		return ErrCloneConflict
	}
	self, err := imageIdentityNumber(target, imageSelfTag)
	if err != nil {
		return err
	}
	if self == target.ID {
		return verifyCloneLineage(target, sourceID)
	}
	if self != sourceID || target.DatastoreID == nil {
		return fmt.Errorf("%w: target has no durable clone origin", ErrCloneConflict)
	}
	current, err := p.readScopedImageInfo(ctx, target.ID, "ID", "NAME", "DATASTORE_ID", "STATE", "SIZE")
	if err != nil {
		return err
	}
	if err := cloneTargetBoundTo(current, target.ID, target.Name, *target.DatastoreID); err != nil {
		return err
	}
	if err := verifyCloneOwner(current); err != nil {
		return err
	}
	currentSelf, err := imageIdentityNumber(current, imageSelfTag)
	if err != nil {
		return err
	}
	if currentSelf == current.ID {
		return verifyCloneLineage(current, sourceID)
	}
	if currentSelf != sourceID || current.StateRaw != int(img.Ready) {
		return fmt.Errorf("%w: clone target origin or state changed before normalization", ErrCloneConflict)
	}
	if _, err := imageIdentityNumber(current, cloneParentTag); err != nil {
		return err
	}
	capacity, err := nativeCloneCapacity(current)
	if err != nil {
		return err
	}
	if authorize != nil {
		if err := authorize(ctx, *current.DatastoreID); err != nil {
			return err
		}
	}
	_, err = p.writeImageIdentity(ctx, current, sourceID, capacity)
	return err
}

func verifyCloneOwner(info *img.Image) error {
	if err := singleTemplateValue(info, ownerTag); err != nil {
		return err
	}
	owner, err := info.Template.GetStr(ownerTag)
	if err != nil || owner != "csi.opennebula.io" {
		return fmt.Errorf("image %d is not owned by this CSI driver", info.ID)
	}
	return nil
}

func verifyCloneLineage(info *img.Image, sourceID int) error {
	if err := verifyCloneOwner(info); err != nil {
		return err
	}
	self, err := imageIdentityNumber(info, imageSelfTag)
	if err != nil {
		return err
	}
	parent, err := imageIdentityNumber(info, cloneParentTag)
	if err != nil {
		return err
	}
	if self != info.ID || parent != sourceID {
		return fmt.Errorf("%w: clone target lineage differs from the request", ErrCloneConflict)
	}
	return nil
}
