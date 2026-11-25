package opennebula

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
)

const cephFSValidationMetadataKey = "one_csi_validation_binding"

type ValidationSharedVolumeVerifier interface {
	VerifyValidationSharedVolume(context.Context, string, string, map[string]string) (Datastore, error)
}

func cephFSBackingIdentity(ds Datastore) string {
	if ds.CephFS == nil {
		return ""
	}
	attrs := *ds.CephFS
	attrs.Monitors = slices.Clone(attrs.Monitors)
	slices.Sort(attrs.Monitors)
	data, _ := json.Marshal(struct {
		ID                      int
		Name, Backend, Category string
		DSMad, TMMad            string
		Attributes              CephFSDatastoreAttributes
	}{ds.ID, ds.Name, ds.Backend, ds.Category, ds.DSMad, ds.TMMad, attrs})
	return fmt.Sprintf("%x", sha256.Sum256(data))
}

func (p *CephFSVolumeProvider) authorizeCephFSWrite(ctx context.Context, authorize func(context.Context, int) error, target Datastore, related ...Datastore) error {
	if authorize != nil {
		if err := authorize(ctx, target.ID); err != nil {
			return err
		}
	}
	resolve, err := ReadProvisioningDatastoreResolver(ctx, p.ctrl)
	if err != nil {
		return err
	}
	for _, admitted := range append([]Datastore{target}, related...) {
		current, err := resolve(DatastoreSelectionConfig{
			Identifiers:  []string{fmt.Sprint(admitted.ID)},
			AllowedTypes: []string{datastoreTypeCephFS},
		})
		if err != nil || len(current) != 1 || admitted.CephFS == nil || cephFSBackingIdentity(current[0]) != cephFSBackingIdentity(admitted) {
			return fmt.Errorf("%w: CephFS backing for datastore %d changed or could not be verified", ErrConflictingAttachmentEvidence, admitted.ID)
		}
	}
	return ctx.Err()
}

func canonicalValidationCephFSPath(value string) bool {
	return strings.HasPrefix(value, "/") && value != "/" && value == path.Clean(value)
}

func validationCephFSMarker(metadata SharedVolumeMetadata) string {
	data, _ := json.Marshal(metadata)
	return fmt.Sprintf("%x", sha256.Sum256(data))
}

func validationCephFSMetadataArgs(action string, volume SharedVolumeMetadata) []string {
	return []string{"fs", "subvolume", "metadata", action, volume.FSName, volume.SubvolumeName, cephFSValidationMetadataKey}
}

func (p *CephFSVolumeProvider) verifyValidationCephFSReadback(ctx context.Context, ds Datastore, volume SharedVolumeMetadata, secrets map[string]string) error {
	pathArgs := []string{"fs", "subvolume", "getpath", volume.FSName, volume.SubvolumeName, "--group_name", volume.SubvolumeGroup}
	actual, err := p.runCephReadback(ctx, ds, secrets, pathArgs...)
	if isCephNotFoundError(err, actual) {
		return ErrVolumeNotFound
	}
	if err != nil || !canonicalValidationCephFSPath(volume.Subpath) || strings.TrimSpace(string(actual)) != volume.Subpath {
		return fmt.Errorf("%w: validation CephFS path could not be verified", ErrConflictingAttachmentEvidence)
	}
	args := append(validationCephFSMetadataArgs("get", volume), "--group_name", volume.SubvolumeGroup)
	marker, err := p.runCephReadback(ctx, ds, secrets, args...)
	if err != nil || strings.TrimSpace(string(marker)) != validationCephFSMarker(volume) {
		return fmt.Errorf("%w: validation CephFS provisioning identity could not be verified", ErrConflictingAttachmentEvidence)
	}
	return nil
}

func (p *CephFSVolumeProvider) validationCephFSBacking(ctx context.Context, volume SharedVolumeMetadata) (Datastore, error) {
	if volume.ValidationClaimUID == "" || volume.ValidationBacking == "" ||
		!volume.MatchesDynamicVolume("pvc-"+volume.ValidationClaimUID) || !canonicalValidationCephFSPath(volume.Subpath) {
		return Datastore{}, fmt.Errorf("%w: validation CephFS handle is incomplete", ErrConflictingAttachmentEvidence)
	}
	ds, err := VerifyProvisioningDatastore(ctx, p.ctrl, volume.DatastoreID)
	if err != nil || ds.CephFS == nil || volume.FSName != ds.CephFS.FSName ||
		volume.ValidationBacking != cephFSBackingIdentity(ds) {
		return Datastore{}, fmt.Errorf("%w: validation CephFS backing changed or could not be verified", ErrConflictingAttachmentEvidence)
	}
	return ds, nil
}

func (p *CephFSVolumeProvider) VerifyValidationSharedVolume(ctx context.Context, volumeID, claimUID string, secrets map[string]string) (Datastore, error) {
	volume, err := DecodeSharedVolumeID(volumeID)
	if err != nil {
		return Datastore{}, err
	}
	if claimUID == "" || volume.ValidationClaimUID != claimUID {
		return Datastore{}, fmt.Errorf("%w: validation CephFS handle does not identify its claim", ErrConflictingAttachmentEvidence)
	}
	ds, err := p.validationCephFSBacking(ctx, volume)
	if err != nil {
		return Datastore{}, err
	}
	if err := p.verifyValidationCephFSReadback(ctx, ds, volume, secrets); err != nil {
		if errors.Is(err, ErrVolumeNotFound) {
			if currentErr := p.authorizeCephFSWrite(ctx, nil, ds); currentErr != nil {
				return Datastore{}, currentErr
			}
		}
		return Datastore{}, err
	}
	if err := p.authorizeCephFSWrite(ctx, nil, ds); err != nil {
		return Datastore{}, err
	}
	return ds, nil
}

func (p *CephFSVolumeProvider) createValidationSharedVolume(ctx context.Context, req SharedVolumeRequest, ds Datastore, volume *SharedVolumeMetadata) error {
	volume.ValidationClaimUID = req.Selection.ValidationClaimUID
	volume.ValidationBacking = cephFSBackingIdentity(ds)
	if req.Name != "pvc-"+volume.ValidationClaimUID {
		return fmt.Errorf("%w: validation CephFS name does not identify its claim", ErrConflictingAttachmentEvidence)
	}
	currentPath, err := p.getSubvolumePath(ctx, ds, *volume, req.Secrets)
	if err == nil {
		volume.Subpath = currentPath
		if err := p.verifyValidationCephFSReadback(ctx, ds, *volume, req.Secrets); err != nil {
			return err
		}
		return p.authorizeCephFSWrite(ctx, req.Selection.Authorize, ds)
	}
	if errors.Is(err, errCephCommandNotDispatched) || !isCephNotFoundError(err, nil) {
		return err
	}
	if err := p.authorizeCephFSWrite(ctx, req.Selection.Authorize, ds); err != nil {
		return err
	}
	if err := p.ensureSubvolume(ctx, ds, *volume, req.SizeBytes, req.Secrets); err != nil {
		return err
	}
	currentPath, err = p.getSubvolumePath(ctx, ds, *volume, req.Secrets)
	if err != nil || !canonicalValidationCephFSPath(currentPath) {
		return fmt.Errorf("%w: created validation CephFS path is unverified", ErrConflictingAttachmentEvidence)
	}
	volume.Subpath = currentPath
	if err := p.authorizeCephFSWrite(ctx, req.Selection.Authorize, ds); err != nil {
		return err
	}
	args := append(validationCephFSMetadataArgs("set", *volume), validationCephFSMarker(*volume), "--group_name", volume.SubvolumeGroup)
	if _, err := p.runCephCommand(ctx, ds, req.Secrets, args...); err != nil {
		return err
	}
	if err := p.verifyValidationCephFSReadback(ctx, ds, *volume, req.Secrets); err != nil {
		return err
	}
	return p.authorizeCephFSWrite(ctx, req.Selection.Authorize, ds)
}
