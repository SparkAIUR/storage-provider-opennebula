package driver

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestChartSnapshotter(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		gate, cephfs, enabled, want bool
	}{
		{"default", false, true, true, false},
		{"supported", true, true, true, true},
		{"disk only", true, false, true, false},
		{"disabled", true, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := map[string]any{"preflight": map[string]any{"enabled": true}}
			if tc.gate {
				values["featureGates"] = map[string]any{"cephfsSnapshots": true}
			}
			if !tc.cephfs {
				values["driver"] = map[string]any{"allowedDatastoreTypes": []any{"local", "ceph"}}
			}
			if !tc.enabled {
				values["snapshotter"] = map[string]any{"enabled": false}
			}
			rendered := renderChartTemplatesWithInput(t, values)
			for path, needle := range map[string]string{"csi-controller-server": "name: csi-snapshotter", "preflight-job": "--require-snapshot-crds"} {
				body := rendered["opennebula-csi/templates/"+path+".yaml"]
				require.NotEmpty(t, body)
				if tc.want {
					require.Contains(t, body, needle)
				} else {
					require.NotContains(t, body, needle)
				}
			}
		})
	}
}
