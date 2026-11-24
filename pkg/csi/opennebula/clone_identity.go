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
// Normalize self and parent together before an image is used as a clone source.
func (p *PersistentDiskVolumeProvider) normalizeImageIdentity(ctx context.Context, info *img.Image) (*img.Image, error) {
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
		parent = self
	}
	if parent == info.ID {
		return nil, fmt.Errorf("image cannot be its own clone parent")
	}
	tpl := img.NewTemplate()
	if err := tpl.AddPair(imageSelfTag, strconv.Itoa(info.ID)); err != nil {
		return nil, err
	}
	if parent >= 0 {
		if err := tpl.AddPair(cloneParentTag, strconv.Itoa(parent)); err != nil {
			return nil, err
		}
	}
	if err := p.ctrl.Image(info.ID).UpdateContext(ctx, tpl.String(), parameters.Merge); err != nil {
		return nil, err
	}
	current, err := p.readImageInfo(ctx, info.ID)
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
	return current, nil
}

func (p *PersistentDiskVolumeProvider) verifyCloneTarget(ctx context.Context, target *img.Image, sourceID int) error {
	if target.ID == sourceID {
		return ErrCloneConflict
	}
	self, err := imageIdentityNumber(target, imageSelfTag)
	if err != nil {
		return err
	}
	parent, err := imageIdentityNumber(target, cloneParentTag)
	if err != nil {
		return err
	}
	if self != sourceID && (self != target.ID || parent != sourceID) {
		return fmt.Errorf("%w: target has no durable clone origin", ErrCloneConflict)
	}
	current, err := p.normalizeImageIdentity(ctx, target)
	if err != nil {
		return err
	}
	return verifyCloneLineage(current, sourceID)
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
