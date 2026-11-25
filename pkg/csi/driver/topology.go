package driver

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	"github.com/container-storage-interface/spec/lib/go/csi"
)

var errNodeSystemDatastoreConflict = errors.New("node system datastore label conflicts with verified OpenNebula topology")

func (s *ControllerServer) applyCreateVolumeTopology(ctx context.Context, selection opennebula.DatastoreSelectionConfig, params map[string]string, requirements *csi.TopologyRequirement) (opennebula.DatastoreSelectionConfig, error) {
	if s == nil || s.driver == nil {
		return selection, nil
	}
	systemDS, ok, err := s.selectedNodeSystemDatastore(ctx, params)
	if err != nil {
		return selection, err
	}
	if ok {
		selection.RequiredSystemDatastores = []int{systemDS}
		return selection, nil
	}
	required := systemDatastoresFromTopologyRequirement(requirements)
	if len(required) > 0 {
		selection.RequiredSystemDatastores = required
	}
	return selection, nil
}

func (s *ControllerServer) selectedNodeSystemDatastore(ctx context.Context, params map[string]string) (int, bool, error) {
	if s == nil || s.driver == nil || s.driver.kubeRuntime == nil {
		return 0, false, nil
	}
	selectedNode, err := s.driver.kubeRuntime.SelectedNodeForPVC(ctx, params[paramPVCNamespace], params[paramPVCName])
	if err != nil || strings.TrimSpace(selectedNode) == "" {
		return 0, false, nil
	}
	systemDS, err := s.driver.kubeRuntime.NodeSystemDatastore(ctx, selectedNode)
	if errors.Is(err, errNodeSystemDatastoreConflict) {
		return 0, false, err
	}
	if err != nil {
		return 0, false, nil
	}
	id, err := strconv.Atoi(strings.TrimSpace(systemDS))
	if err != nil || id < 0 {
		return 0, false, nil
	}
	return id, true, nil
}

func systemDatastoresFromTopologyRequirement(requirements *csi.TopologyRequirement) []int {
	if requirements == nil {
		return nil
	}
	if preferred := systemDatastoresFromTopologies(requirements.GetPreferred()); len(preferred) > 0 {
		return preferred
	}
	return systemDatastoresFromTopologies(requirements.GetRequisite())
}

func systemDatastoresFromTopologies(topologies []*csi.Topology) []int {
	if len(topologies) == 0 {
		return nil
	}
	seen := map[int]struct{}{}
	values := make([]int, 0, len(topologies))
	for _, topology := range topologies {
		if topology == nil {
			continue
		}
		raw := strings.TrimSpace(topology.GetSegments()[topologySystemDSLabel])
		if raw == "" {
			continue
		}
		id, err := strconv.Atoi(raw)
		if err != nil || id < 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		values = append(values, id)
	}
	return values
}

func (d *Driver) nodeAccessibleTopology(ctx context.Context) []*csi.Topology {
	if d == nil || !d.featureGates.TopologyAccessibility {
		return nil
	}

	var value string
	if d.kubeRuntime != nil {
		node, err := d.kubeRuntime.GetNode(ctx, d.nodeID)
		if err == nil {
			if _, conflict := node.Labels[inventoryv1alpha1.NodeSystemDatastoreConflictLabel]; conflict {
				return nil
			}
			value = node.Labels[topologySystemDSLabel]
		}
	}
	if value, ok := d.PluginConfig.GetString(config.NodeTopologySystemDSVar); ok {
		if topology := topologyForSystemDatastore(strings.TrimSpace(value)); topology != nil {
			return []*csi.Topology{topology}
		}
	}

	if topology := topologyForSystemDatastore(value); topology != nil {
		return []*csi.Topology{topology}
	}

	return nil
}

func accessibleTopologyForDatastore(datastore opennebula.Datastore) []*csi.Topology {
	if len(datastore.CompatibleSystemDatastores) == 0 {
		return nil
	}

	topologies := make([]*csi.Topology, 0, len(datastore.CompatibleSystemDatastores))
	for _, systemDSID := range datastore.CompatibleSystemDatastores {
		topology := topologyForSystemDatastore(strconv.Itoa(systemDSID))
		if topology == nil {
			continue
		}
		topologies = append(topologies, topology)
	}

	if len(topologies) == 0 {
		return nil
	}

	return topologies
}

func topologyForSystemDatastore(value string) *csi.Topology {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return nil
	}

	return &csi.Topology{
		Segments: map[string]string{
			topologySystemDSLabel: trimmed,
		},
	}
}
