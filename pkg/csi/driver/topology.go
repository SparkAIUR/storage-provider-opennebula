package driver

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	"github.com/container-storage-interface/spec/lib/go/csi"
)

var errNodeSystemDatastoreConflict = errors.New("node system datastore label conflicts with verified OpenNebula topology")
var errUnsatisfiableCSIRequisite = errors.New("no CSI requisite topology term can be satisfied by OpenNebula")

func (s *ControllerServer) applyCreateVolumeTopology(ctx context.Context, selection opennebula.DatastoreSelectionConfig, params map[string]string, requirements *csi.TopologyRequirement) (opennebula.DatastoreSelectionConfig, error) {
	if s == nil || s.driver == nil || !s.driver.featureGates.TopologyAccessibility {
		return selection, nil
	}
	requisite := requirements.GetRequisite()
	required := systemDatastoresFromTopologies(requisite)
	if len(requisite) > 0 && len(required) == 0 {
		return selection, errUnsatisfiableCSIRequisite
	}
	selection.RequiredSystemDatastores = required
	systemDS, ok, err := s.selectedNodeSystemDatastore(ctx, params)
	if err != nil {
		return selection, err
	}
	if ok {
		if len(required) > 0 && !slices.Contains(required, systemDS) {
			return selection, fmt.Errorf("selected node system datastore %d is outside CSI requisite system datastores %v", systemDS, required)
		}
		selection.RequiredSystemDatastores = []int{systemDS}
	} else {
		selection.PreferredSystemDatastores = systemDatastoresFromTopologies(requirements.GetPreferred())
	}
	return selection, nil
}

func (s *ControllerServer) selectedNodeSystemDatastore(ctx context.Context, params map[string]string) (int, bool, error) {
	namespace, claim := strings.TrimSpace(params[paramPVCNamespace]), strings.TrimSpace(params[paramPVCName])
	if namespace == "" && claim == "" {
		return 0, false, nil
	}
	if namespace == "" || claim == "" || s == nil || s.driver == nil {
		return 0, false, fmt.Errorf("claim identity is incomplete for disk topology")
	}
	selectedNode, err := s.driver.kubeRuntime.SelectedNodeForPVC(ctx, namespace, claim, params[paramPVCUID])
	if err != nil {
		return 0, false, fmt.Errorf("cannot verify claim selection: %w", err)
	}
	if selectedNode == "" {
		return 0, false, nil
	}
	systemDS, err := s.driver.kubeRuntime.NodeSystemDatastore(ctx, selectedNode)
	if err != nil {
		return 0, false, fmt.Errorf("cannot verify selected node topology: %w", err)
	}
	id, ok := parseSystemDatastoreTopologyID(systemDS)
	if !ok {
		return 0, false, fmt.Errorf("selected node %s has no verified system datastore", selectedNode)
	}
	return id, true, nil
}

func systemDatastoresFromTopologies(topologies []*csi.Topology) []int {
	if len(topologies) == 0 {
		return nil
	}
	seen := map[int]struct{}{}
	values := make([]int, 0, len(topologies))
	for _, topology := range topologies {
		segments := topology.GetSegments()
		if len(segments) != 1 {
			continue
		}
		id, ok := parseSystemDatastoreTopologyID(segments[topologySystemDSLabel])
		if !ok {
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
		if topology := topologyForSystemDatastore(value); topology != nil {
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

func parseSystemDatastoreTopologyID(value string) (int, bool) {
	id, err := strconv.Atoi(value)
	return id, err == nil && id >= 0 && strconv.Itoa(id) == value
}

func topologyForSystemDatastore(value string) *csi.Topology {
	if _, ok := parseSystemDatastoreTopologyID(value); !ok {
		return nil
	}

	return &csi.Topology{
		Segments: map[string]string{
			topologySystemDSLabel: value,
		},
	}
}
