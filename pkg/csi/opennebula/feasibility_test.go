package opennebula

import (
	"context"
	"testing"

	host "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/host"
	"github.com/stretchr/testify/require"
)

func TestCephBridgeFeasibility(t *testing.T) {
	for _, tc := range []struct {
		name    string
		bridges string
		hosts   []host.Host
		pass    bool
	}{
		{"empty", "", nil, false}, {"unregistered", "bridge", nil, false},
		{"disabled", "bridge", []host.Host{{Name: "bridge", StateRaw: int(host.Disabled)}}, false},
		{"healthy plus unknown selectable", "bad bridge", []host.Host{{Name: "bridge", StateRaw: int(host.Monitored)}}, false},
		{"literal ready", "bridge", []host.Host{{Name: "bridge", StateRaw: int(host.Monitored)}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := CephBridgeFeasible(Datastore{ID: 42, Ceph: &CephDatastoreAttributes{BridgeList: tc.bridges}}, tc.hosts, CephBridgeIdentities{})
			if tc.pass {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestProvisioningFeasibleSkipsSystemDatastores(t *testing.T) {
	systemDS := Datastore{
		ID:       123,
		Name:     "ceph-system",
		Category: "SYSTEM",
		Backend:  "ceph-rbd",
		Type:     "ceph",
		Enabled:  true,
		Ceph:     nil,
	}
	require.NoError(t, ProvisioningFeasible(context.Background(), nil, systemDS, CephBridgeIdentities{}))

	systemDSWithBridge := systemDS
	systemDSWithBridge.Category = " system "
	systemDSWithBridge.Ceph = &CephDatastoreAttributes{BridgeList: "unregistered-bridge"}
	require.NoError(t, ProvisioningFeasible(context.Background(), nil, systemDSWithBridge, CephBridgeIdentities{}))

	disabledSystemDS := systemDS
	disabledSystemDS.Enabled = false
	require.Error(t, ProvisioningFeasible(context.Background(), nil, disabledSystemDS, CephBridgeIdentities{}))
}
