package opennebula

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

func cephFSBackingIdentity(ds Datastore) string {
	if ds.CephFS == nil {
		return ""
	}
	attrs := *ds.CephFS
	attrs.Monitors = normalizeMonitorList(strings.Join(attrs.Monitors, ","))
	slices.Sort(attrs.Monitors)
	attrs.Monitors = slices.Compact(attrs.Monitors)
	data, _ := json.Marshal(struct {
		ID                      int
		Name, Backend, Category string
		DSMad, TMMad            string
		Attributes              CephFSDatastoreAttributes
	}{ds.ID, ds.Name, ds.Backend, ds.Category, ds.DSMad, ds.TMMad, attrs})
	return fmt.Sprintf("%x", sha256.Sum256(data))
}

func (p *CephFSVolumeProvider) verifyCephFSBacking(ctx context.Context, selection *DatastoreSelectionConfig, target Datastore, related ...Datastore) error {
	resolve, err := ReadProvisioningDatastoreResolver(ctx, p.ctrl)
	if err != nil {
		return err
	}
	if selection == nil {
		related = append([]Datastore{target}, related...)
	} else {
		candidates, err := resolve(*selection)
		if err != nil {
			return fmt.Errorf("%w: CephFS provisioning datastore selection could not be verified: %v", ErrConflictingAttachmentEvidence, err)
		}
		identity := cephFSBackingIdentity(target)
		if identity == "" || !slices.ContainsFunc(candidates, func(candidate Datastore) bool {
			return candidate.ID == target.ID && cephFSBackingIdentity(candidate) == identity
		}) {
			return fmt.Errorf("%w: CephFS destination datastore %d is no longer eligible or its backing changed", ErrConflictingAttachmentEvidence, target.ID)
		}
	}
	for _, admitted := range related {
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

func (p *CephFSVolumeProvider) authorizeCephFSWrite(ctx context.Context, authorize func(context.Context, ...int) error, target Datastore, related ...Datastore) error {
	if err := p.verifyCephFSBacking(ctx, nil, target, related...); err != nil {
		return err
	}
	if authorize != nil {
		if err := authorize(ctx, target.ID); err != nil {
			return err
		}
	}
	return ctx.Err()
}

type candidateAuthorizationError struct {
	cause error
}

func (e *candidateAuthorizationError) Error() string {
	return e.cause.Error()
}

func (e *candidateAuthorizationError) Unwrap() error {
	return e.cause
}

func (p *CephFSVolumeProvider) authorizeCephFSProvisioning(ctx context.Context, selection DatastoreSelectionConfig, target Datastore, related ...Datastore) error {
	if err := p.verifyCephFSBacking(ctx, &selection, target, related...); err != nil {
		return err
	}
	if selection.Authorize != nil {
		if err := selection.Authorize(ctx, target.ID); err != nil {
			return &candidateAuthorizationError{cause: err}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return selection.CheckProvisioningClaim(ctx)
}
