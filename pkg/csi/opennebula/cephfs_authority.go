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

func (p *CephFSVolumeProvider) authorizeCephFSWrite(ctx context.Context, authorize func(context.Context, ...int) error, target Datastore, related ...Datastore) error {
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
	if authorize != nil {
		if err := authorize(ctx, target.ID); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (p *CephFSVolumeProvider) authorizeCephFSProvisioning(ctx context.Context, selection DatastoreSelectionConfig, target Datastore, related ...Datastore) error {
	if err := p.authorizeCephFSWrite(ctx, selection.Authorize, target, related...); err != nil {
		return err
	}
	return selection.CheckProvisioningClaim(ctx)
}
