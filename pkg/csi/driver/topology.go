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
var errCephFSProvisioningClaimUnavailable = status.Error(codes.Unavailable, "CephFS provisioning claim incarnation could not be verified; retry provisioning")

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
	selected, err := s.selectedNodeSystemDatastore(ctx, volumeName, params)
	if errors.Is(err, errSelectedClaimIncarnation) {
		return selection, err
	}
	if len(requisite) > 0 && len(required) == 0 {
		return selection, errUnsatisfiableCSIRequisite
	}
	selection.RequiredSystemDatastores = required
	if err != nil {
		return selection, err
	}
	if selected.nodeName != "" {
		systemDS := selected.systemDatastore
		if len(required) > 0 && !slices.Contains(required, systemDS) {
			return selection, fmt.Errorf("selected node system datastore %d is outside CSI requisite system datastores %v", systemDS, required)
		}
		selection.RequiredSystemDatastores = []int{systemDS}
	} else {
		selection.PreferredSystemDatastores = systemDatastoresFromTopologies(requirements.GetPreferred())
	}
	if selected.claimUID != "" {
		selection.RecheckSelectedTopology = func(ctx context.Context) error {
			current, err := s.selectedNodeSystemDatastore(ctx, volumeName, params)
			if err != nil || current != selected {
				return status.Error(codes.Unavailable, "selected claim or node topology changed or could not be verified; retry provisioning")
			}
			return nil
		}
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
	expectedUID, err := provisioningPVCUID(volumeName, params)
	if err != nil {
		return selectedNodeTopology{}, err
	}
	selectedNode, claimUID, err := s.driver.kubeRuntime.selectedNodeForPVC(ctx, namespace, claim, expectedUID)
	if err != nil {
		return selectedNodeTopology{}, fmt.Errorf("cannot verify claim selection: %w", err)
	}
	if selectedNode == "" {
		if expectedUID == "" && params[paramPVName] == "" {
			return selectedNodeTopology{}, nil
		}
		if claimUID == "" {
			return selectedNodeTopology{}, fmt.Errorf("claim has no Kubernetes UID")
		}
		return selectedNodeTopology{claimUID: claimUID}, nil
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
	id, ok := opennebula.ParseSystemDatastoreTopologyID(value)
	if !ok {
		return selectedNodeTopology{}, fmt.Errorf("selected node %s has no verified system datastore", selectedNode)
	}
	return selectedNodeTopology{claimUID, selectedNode, string(node.UID), id}, nil
}

func provisioningPVCUID(volumeName string, params map[string]string) (string, error) {
	expectedUID := params[paramPVCUID]
	if suffix, ok := strings.CutPrefix(volumeName, "pvc-"); ok {
		if uid, err := uuid.Parse(suffix); err == nil && uid.String() == suffix {
			if expectedUID != "" && expectedUID != suffix {
				return "", errSelectedClaimIncarnation
			}
			return suffix, nil
		}
	}
	return expectedUID, nil
}

func (s *ControllerServer) sharedProvisioningClaimCheck(ctx context.Context, volumeName string, params map[string]string) (func(context.Context) error, string, error) {
	namespace, name := strings.TrimSpace(params[paramPVCNamespace]), strings.TrimSpace(params[paramPVCName])
	if namespace == "" && name == "" {
		return nil, "", nil
	}
	if namespace == "" || name == "" {
		return nil, "", errCephFSProvisioningClaimUnavailable
	}
	uid, err := provisioningPVCUID(volumeName, params)
	if err != nil {
		return nil, "", errCephFSProvisioningClaimUnavailable
	}
	pvc, err := s.driver.kubeRuntime.readProvisioningPVC(ctx, namespace, name, uid)
	if err != nil || pvc.UID == "" {
		return nil, "", errCephFSProvisioningClaimUnavailable
	}
	uid = string(pvc.UID)
	return func(ctx context.Context) error {
		if _, err := s.driver.kubeRuntime.readProvisioningPVC(ctx, namespace, name, uid); err != nil {
			return errCephFSProvisioningClaimUnavailable
		}
		return nil
	}, uid, nil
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
		id, ok := opennebula.ParseSystemDatastoreTopologyID(segments[topologySystemDSLabel])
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

func (d *Driver) nodeAccessibleTopology(ctx context.Context) (*csi.Topology, error) {
	if d == nil || !d.featureGates.TopologyAccessibility {
		return nil, nil
	}

	var value string
	if d.kubeRuntime != nil && d.kubeRuntime.enabled {
		node, err := d.kubeRuntime.GetNode(ctx, d.nodeID)
		if err != nil {
			return nil, err
		}
		value, err = liveNodeSystemDatastore(node)
		if errors.Is(err, errNodeSystemDatastoreConflict) || (d.featureGates.NodeRequireTopology && err != nil) {
			return nil, err
		}
		if d.featureGates.NodeRequireTopology && value == "" {
			return nil, csiReasonError(codes.Unavailable, "node has no system datastore label", "topology_label_missing", nil)
		}
	} else if d.featureGates.NodeRequireTopology {
		return nil, fmt.Errorf("live Kubernetes node topology is required")
	} else {
		value, _ = d.PluginConfig.GetString(config.NodeTopologySystemDSVar)
	}

	return topologyForSystemDatastore(value), nil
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
	if _, ok := opennebula.ParseSystemDatastoreTopologyID(value); !ok {
		return nil
	}

	return &csi.Topology{
		Segments: map[string]string{
			topologySystemDSLabel: value,
		},
	}
}
