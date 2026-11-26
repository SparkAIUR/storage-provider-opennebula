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
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var errNodeSystemDatastoreConflict = errors.New("node system datastore label conflicts with verified OpenNebula topology")
var errUnsatisfiableCSIRequisite = errors.New("no CSI requisite topology term can be satisfied by OpenNebula")
var errSelectedClaimIncarnation = errors.New("volume request does not match the selected claim incarnation")

type selectedNodeTopology struct {
	claimUID, nodeName, nodeUID string
	systemDatastore             int
}

func (s *ControllerServer) applyCreateVolumeTopology(ctx context.Context, selection opennebula.DatastoreSelectionConfig, volumeName string, params map[string]string, requirements *csi.TopologyRequirement) (opennebula.DatastoreSelectionConfig, error) {
	if s == nil || s.driver == nil || !s.driver.featureGates.TopologyAccessibility {
		return selection, nil
	}
	requisite := requirements.GetRequisite()
	required := systemDatastoresFromTopologies(requisite)
	if len(requisite) > 0 && len(required) == 0 {
		return selection, errUnsatisfiableCSIRequisite
	}
	selection.RequiredSystemDatastores = required
	selected, err := s.selectedNodeSystemDatastore(ctx, volumeName, params)
	if err != nil {
		return selection, err
	}
	if selected.nodeName != "" {
		systemDS := selected.systemDatastore
		if len(required) > 0 && !slices.Contains(required, systemDS) {
			return selection, fmt.Errorf("selected node system datastore %d is outside CSI requisite system datastores %v", systemDS, required)
		}
		selection.RequiredSystemDatastores = []int{systemDS}
		selection.RecheckSelectedTopology = func(ctx context.Context) error {
			current, err := s.selectedNodeSystemDatastore(ctx, volumeName, params)
			if err != nil || current != selected {
				return status.Error(codes.Unavailable, "selected claim or node topology changed or could not be verified; retry provisioning")
			}
			return nil
		}
	} else {
		selection.PreferredSystemDatastores = systemDatastoresFromTopologies(requirements.GetPreferred())
	}
	return selection, nil
}

func (s *ControllerServer) selectedNodeSystemDatastore(ctx context.Context, volumeName string, params map[string]string) (selectedNodeTopology, error) {
	namespace, claim := strings.TrimSpace(params[paramPVCNamespace]), strings.TrimSpace(params[paramPVCName])
	if namespace == "" && claim == "" {
		return selectedNodeTopology{}, nil
	}
	if namespace == "" || claim == "" || s == nil || s.driver == nil {
		return selectedNodeTopology{}, fmt.Errorf("claim identity is incomplete for disk topology")
	}
	selectedNode, claimUID, err := s.driver.kubeRuntime.selectedNodeForPVC(ctx, namespace, claim, params[paramPVCUID])
	if err != nil {
		return selectedNodeTopology{}, fmt.Errorf("cannot verify claim selection: %w", err)
	}
	if selectedNode == "" {
		return selectedNodeTopology{}, nil
	}
	if suffix, ok := strings.CutPrefix(volumeName, "pvc-"); ok {
		if uid, err := uuid.Parse(suffix); err == nil && uid.String() == suffix && suffix != claimUID {
			return selectedNodeTopology{}, errSelectedClaimIncarnation
		}
	}
	node, err := s.driver.kubeRuntime.GetNode(ctx, selectedNode)
	if err != nil {
		return selectedNodeTopology{}, fmt.Errorf("cannot verify selected node topology: %w", err)
	}
	if node.Name != selectedNode || node.UID == "" {
		return selectedNodeTopology{}, fmt.Errorf("selected node %s has no verified Kubernetes identity", selectedNode)
	}
	value, err := liveNodeSystemDatastore(node)
	if err != nil {
		return selectedNodeTopology{}, fmt.Errorf("cannot verify selected node topology: %w", err)
	}
	id, ok := parseSystemDatastoreTopologyID(value)
	if !ok {
		return selectedNodeTopology{}, fmt.Errorf("selected node %s has no verified system datastore", selectedNode)
	}
	return selectedNodeTopology{claimUID, selectedNode, string(node.UID), id}, nil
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
	if d.kubeRuntime != nil && d.kubeRuntime.enabled {
		var err error
		value, err = d.kubeRuntime.NodeSystemDatastore(ctx, d.nodeID)
		if err != nil {
			return nil
		}
	} else {
		value, _ = d.PluginConfig.GetString(config.NodeTopologySystemDSVar)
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
