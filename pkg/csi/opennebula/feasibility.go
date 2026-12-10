package opennebula

import (
	"context"
	"fmt"
	"strings"

	"github.com/OpenNebula/one/src/oca/go/src/goca"
)

func (ds Datastore) RequiresCephBridge() bool {
	return strings.EqualFold(ds.Backend, "ceph-rbd") ||
		strings.EqualFold(ds.Backend, datastoreTypeCeph) ||
		strings.EqualFold(ds.Type, datastoreTypeCeph)
}

// ProvisioningFeasible is observation-only; it never changes host or datastore state.
func ProvisioningFeasible(ctx context.Context, ctrl *goca.Controller, ds Datastore, identities CephBridgeIdentities) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !ds.Enabled {
		return fmt.Errorf("datastore %d is disabled in OpenNebula", ds.ID)
	}
	if strings.EqualFold(strings.TrimSpace(ds.Category), "SYSTEM") {
		return nil
	}
	if !ds.RequiresCephBridge() {
		return nil
	}
	if ds.Ceph == nil {
		return fmt.Errorf("datastore %d has no Ceph bridge configuration", ds.ID)
	}
	if ctrl == nil {
		return fmt.Errorf("ceph bridge provider observation unavailable")
	}
	pool, err := ctrl.Hosts().InfoContext(ctx)
	if err != nil {
		return fmt.Errorf("ceph bridge availability unknown: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return CephBridgeFeasible(ds, pool.Hosts, identities)
}
