package driver

import (
	"context"
	"testing"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func TestSystemDatastoreZeroSurvivesPlacement(t *testing.T) {
	ctx := context.Background()
	pv, pvc := newLocalPVAndPVC("vol-zero-placement", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
		annotationDatastoreID: "111",
	})
	pvc.Annotations[annotationSelectedNode] = "node-zero"
	node := newReadyNode("node-zero", true)
	node.UID = "node-zero-uid"
	node.Labels = map[string]string{topologySystemDSLabel: "0"}
	driver := newWebhookTestDriver(pv, pvc, node)
	driver.nodeID = node.Name
	driver.featureGates.TopologyAccessibility = true
	driver.kubeRuntime.inventoryClient = newInventoryFakeClient(t,
		topologyRecord("ds-111", 111, 111, 0),
		&inventoryv1alpha1.OpenNebulaNode{
			ObjectMeta: metav1.ObjectMeta{Name: node.Name},
			Status: inventoryv1alpha1.OpenNebulaNodeStatus{
				Phase:      inventoryv1alpha1.NodePhaseReady,
				Kubernetes: inventoryv1alpha1.OpenNebulaNodeKubernetesStatus{UID: string(node.UID)},
				OpenNebula: inventoryv1alpha1.OpenNebulaNodeOpenNebulaStatus{SystemDatastoreID: ptr.To(0)},
				Storage:    inventoryv1alpha1.OpenNebulaNodeStorageStatus{TopologySystemDatastore: "0"},
			},
		},
	)
	runtimeCtx := &VolumeRuntimeContext{Backend: "local", DatastoreID: 111}
	require.NoError(t, driver.kubeRuntime.ValidateManualNodeTarget(ctx, runtimeCtx, node.Name, "target"))

	controller := &ControllerServer{driver: driver}
	selection := opennebula.DatastoreSelectionConfig{}
	selected, err := controller.applyCreateVolumeTopology(ctx, selection, "fixture", map[string]string{
		paramPVCNamespace: pvc.Namespace, paramPVCName: pvc.Name,
	}, &csi.TopologyRequirement{Preferred: []*csi.Topology{topologyForSystemDatastore("7")}})
	require.NoError(t, err)
	require.Equal(t, []int{0}, selected.RequiredSystemDatastores)
	selected, err = controller.applyCreateVolumeTopology(ctx, selection, "fixture", nil, &csi.TopologyRequirement{
		Requisite: []*csi.Topology{topologyForSystemDatastore("0")},
	})
	require.NoError(t, err)
	require.Equal(t, []int{0}, selected.RequiredSystemDatastores)

	nodeServer := &NodeServer{Driver: driver}
	nodeInfo, err := nodeServer.NodeGetInfo(ctx, &csi.NodeGetInfoRequest{})
	require.NoError(t, err)
	require.Equal(t, map[string]string{topologySystemDSLabel: "0"}, nodeInfo.GetAccessibleTopology().GetSegments())

	nodes := driver.kubeRuntime.client.CoreV1().Nodes()
	liveNode, err := nodes.Get(ctx, node.Name, metav1.GetOptions{})
	require.NoError(t, err)
	delete(liveNode.Labels, topologySystemDSLabel)
	updated, err := nodes.Update(ctx, liveNode, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.Equal(t, node.UID, updated.UID)
	withdrawn, err := nodeServer.NodeGetInfo(ctx, &csi.NodeGetInfoRequest{})
	require.NoError(t, err)
	require.Nil(t, withdrawn.GetAccessibleTopology())
	require.ErrorContains(t, driver.kubeRuntime.ValidateManualNodeTarget(ctx, runtimeCtx, node.Name, "target"),
		"does not report topology system datastore compatibility")

	provider := &MockOpenNebulaVolumeProviderTestify{}
	controller.volumeProvider = provider
	replied, err := controller.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: "pvc-" + string(pvc.UID),
		Parameters: map[string]string{storageClassParamDatastoreIDs: "111", paramPVCName: pvc.Name,
			paramPVCNamespace: pvc.Namespace, paramPVCUID: string(pvc.UID)},
		AccessibilityRequirements: &csi.TopologyRequirement{Requisite: []*csi.Topology{nodeInfo.GetAccessibleTopology()}},
		VolumeCapabilities:        []*csi.VolumeCapability{newPublishReq("fixture", node.Name).VolumeCapability},
	})
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.ErrorContains(t, err, "has no verified system datastore")
	require.Nil(t, replied)
	provider.AssertNotCalled(t, "CreateVolume")
}

func TestConflictingProviderTopologyIsUnavailableForPlacement(t *testing.T) {
	ctx := context.Background()
	pv, pvc := newBoundWebhookPVAndPVC("volume-conflict", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{annotationDatastoreID: "111"})
	node := newReadyNode("conflicting-node", true)
	node.Labels = map[string]string{
		topologySystemDSLabel:                              "104",
		inventoryv1alpha1.NodeSystemDatastoreConflictLabel: "true",
	}
	pvc.Annotations[annotationSelectedNode] = node.Name
	pvc.Spec.VolumeName = pv.Name
	driver := newWebhookTestDriver(pv, pvc, node)
	driver.kubeRuntime.inventoryClient = newInventoryFakeClient(t, topologyRecord("ds-111", 111, 111, 104),
		&inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: node.Name}})
	driver.nodeID = node.Name
	driver.featureGates.TopologyAccessibility = true
	nodeServer := &NodeServer{Driver: driver}
	info, err := nodeServer.NodeGetInfo(ctx, &csi.NodeGetInfoRequest{})
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.ErrorContains(t, err, "conflicts with verified OpenNebula topology")
	require.Nil(t, info)

	driver.featureGates.TopologyAccessibility = false
	info, err = nodeServer.NodeGetInfo(ctx, &csi.NodeGetInfoRequest{})
	require.NoError(t, err)
	require.Nil(t, info.GetAccessibleTopology())
	driver.featureGates.TopologyAccessibility = true

	require.ErrorContains(t, driver.kubeRuntime.ValidateManualNodeTarget(ctx, &VolumeRuntimeContext{Backend: "local", DatastoreID: 111}, node.Name, "target"), "conflicts with verified OpenNebula topology")
	controller := &ControllerServer{driver: driver}
	_, err = controller.applyCreateVolumeTopology(ctx, opennebula.DatastoreSelectionConfig{}, "fixture", map[string]string{
		paramPVCNamespace: pvc.Namespace, paramPVCName: pvc.Name,
	}, &csi.TopologyRequirement{Preferred: []*csi.Topology{topologyForSystemDatastore("104")}})
	require.ErrorIs(t, err, errNodeSystemDatastoreConflict)

	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "consumer", Namespace: pvc.Namespace}}
	pod.Spec.Volumes = []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{
		PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
	}}}
	patch, _, err := NewLastNodePreferenceWebhook(driver).buildPatch(ctx, pod)
	require.NoError(t, err)
	for _, op := range patch {
		if op.Path == "/spec/affinity" {
			affinity := op.Value.(corev1.Affinity)
			pod.Spec.Affinity = &affinity
		}
	}
	allowed, _ := podAllowsNodeTarget(pod, node)
	require.False(t, allowed)
	delete(node.Labels, inventoryv1alpha1.NodeSystemDatastoreConflictLabel)
	_, err = driver.kubeRuntime.client.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})
	require.NoError(t, err)
	info, err = nodeServer.NodeGetInfo(ctx, &csi.NodeGetInfoRequest{})
	require.NoError(t, err)
	require.Equal(t, map[string]string{"topology.opennebula.sparkaiur.io/system-ds": "104"}, info.GetAccessibleTopology().GetSegments())
	allowed, _ = podAllowsNodeTarget(pod, node)
	require.True(t, allowed)
}

func TestLocalRWOProtectionDecisionUsesExplicitRequiredNode(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-manual", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
		annotationDatastoreID: "111",
	})
	pvc.Spec.VolumeName = pv.Name
	pvc.Annotations[annotationRequiredNode] = "node-b"
	nodeA := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{corev1.LabelHostname: hostLabel("a"), topologySystemDSLabel: "104"}}}
	nodeB := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-b", Labels: map[string]string{corev1.LabelHostname: hostLabel("b"), topologySystemDSLabel: "104"}}}
	driver := newWebhookTestDriver(pv, pvc, nodeA, nodeB)
	driver.kubeRuntime.inventoryClient = newInventoryFakeClient(t,
		&inventoryv1alpha1.OpenNebulaDatastore{
			ObjectMeta: metav1.ObjectMeta{Name: "ds-111"},
			Spec:       inventoryv1alpha1.OpenNebulaDatastoreSpec{Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{OpenNebulaDatastoreID: ptr.To(111)}},
			Status: inventoryv1alpha1.OpenNebulaDatastoreStatus{
				ID:      ptr.To(111),
				Backend: "local",
				OpenNebula: inventoryv1alpha1.OpenNebulaDatastoreOpenNebulaStatus{
					CompatibleSystemDatastores: []int{104},
				},
			},
		},
		&inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}, Status: inventoryv1alpha1.OpenNebulaNodeStatus{Phase: inventoryv1alpha1.NodePhaseReady, OpenNebula: inventoryv1alpha1.OpenNebulaNodeOpenNebulaStatus{SystemDatastoreID: ptr.To(104)}}},
		&inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: "node-b"}, Status: inventoryv1alpha1.OpenNebulaNodeStatus{Phase: inventoryv1alpha1.NodePhaseReady, OpenNebula: inventoryv1alpha1.OpenNebulaNodeOpenNebulaStatus{SystemDatastoreID: ptr.To(104)}}},
	)

	decision, err := localRWOProtectionDecisionForDriver(context.Background(), driver, "vol-manual", "node-a")
	require.NoError(t, err)
	assert.True(t, decision.Protected)
	assert.Equal(t, "node-b", decision.RequiredNode)
	assert.Equal(t, protectionSourceExplicitRequiredNode, decision.Source)
	assert.Equal(t, placementSourcePVCRequiredNode, decision.PlacementSource)
	assert.Equal(t, placementDecisionRequired, decision.PlacementDecision)
	assert.Contains(t, decision.Message, "manual local RWO required-node is active")
}

func TestLocalRWOProtectionDecisionRejectsConflictingRequiredNodeWithoutOverride(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-conflict", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
		annotationDatastoreID: "111",
	})
	pvc.Spec.VolumeName = pv.Name
	pvc.Annotations[annotationRequiredNode] = "node-b"
	nodeA := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{corev1.LabelHostname: hostLabel("a"), topologySystemDSLabel: "104"}}}
	nodeB := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-b", Labels: map[string]string{corev1.LabelHostname: hostLabel("b"), topologySystemDSLabel: "104"}}}
	driver := newWebhookTestDriver(pv, pvc, nodeA, nodeB)
	driver.kubeRuntime.inventoryClient = newInventoryFakeClient(t,
		&inventoryv1alpha1.OpenNebulaDatastore{
			ObjectMeta: metav1.ObjectMeta{Name: "ds-111"},
			Spec:       inventoryv1alpha1.OpenNebulaDatastoreSpec{Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{OpenNebulaDatastoreID: ptr.To(111)}},
			Status: inventoryv1alpha1.OpenNebulaDatastoreStatus{
				ID:      ptr.To(111),
				Backend: "local",
				OpenNebula: inventoryv1alpha1.OpenNebulaDatastoreOpenNebulaStatus{
					CompatibleSystemDatastores: []int{104},
				},
			},
		},
		&inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}, Status: inventoryv1alpha1.OpenNebulaNodeStatus{Phase: inventoryv1alpha1.NodePhaseReady, OpenNebula: inventoryv1alpha1.OpenNebulaNodeOpenNebulaStatus{SystemDatastoreID: ptr.To(104)}}},
		&inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: "node-b"}, Status: inventoryv1alpha1.OpenNebulaNodeStatus{Phase: inventoryv1alpha1.OpenNebulaNodeStatus{}.Phase, OpenNebula: inventoryv1alpha1.OpenNebulaNodeOpenNebulaStatus{SystemDatastoreID: ptr.To(104)}}},
	)
	require.NoError(t, driver.stickyAttachments.StartGrace(context.Background(), StickyAttachmentState{
		VolumeID:     "vol-conflict",
		NodeID:       "node-a",
		Backend:      "local",
		PVCNamespace: "default",
		PVCName:      pvc.Name,
		StartedAt:    time.Now().Add(-10 * time.Second),
		ExpiresAt:    time.Now().Add(90 * time.Second),
		GraceSeconds: 90,
		Reason:       "stateful_restart",
	}))

	decision, err := localRWOProtectionDecisionForDriver(context.Background(), driver, "vol-conflict", "node-b")
	require.NoError(t, err)
	assert.True(t, decision.Invalid)
	assert.Equal(t, placementDecisionConflicting, decision.PlacementDecision)
	assert.Equal(t, "node-a", decision.InferredRequiredNode)
	assert.Contains(t, decision.Message, "conflicts with protected node")
}

func TestLocalRWOProtectionDecisionAllowsConflictingRequiredNodeWithOverride(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-override", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
		annotationDatastoreID: "111",
	})
	pvc.Spec.VolumeName = pv.Name
	pvc.Annotations[annotationRequiredNode] = "node-b"
	pv.Annotations[annotationAllowCrossNodeUntil] = time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	nodeA := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{corev1.LabelHostname: hostLabel("a"), topologySystemDSLabel: "104"}}}
	nodeB := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-b", Labels: map[string]string{corev1.LabelHostname: hostLabel("b"), topologySystemDSLabel: "104"}}}
	driver := newWebhookTestDriver(pv, pvc, nodeA, nodeB)
	driver.kubeRuntime.inventoryClient = newInventoryFakeClient(t,
		&inventoryv1alpha1.OpenNebulaDatastore{
			ObjectMeta: metav1.ObjectMeta{Name: "ds-111"},
			Spec:       inventoryv1alpha1.OpenNebulaDatastoreSpec{Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{OpenNebulaDatastoreID: ptr.To(111)}},
			Status: inventoryv1alpha1.OpenNebulaDatastoreStatus{
				ID:      ptr.To(111),
				Backend: "local",
				OpenNebula: inventoryv1alpha1.OpenNebulaDatastoreOpenNebulaStatus{
					CompatibleSystemDatastores: []int{104},
				},
			},
		},
		&inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}, Status: inventoryv1alpha1.OpenNebulaNodeStatus{Phase: inventoryv1alpha1.NodePhaseReady, OpenNebula: inventoryv1alpha1.OpenNebulaNodeOpenNebulaStatus{SystemDatastoreID: ptr.To(104)}}},
		&inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: "node-b"}, Status: inventoryv1alpha1.OpenNebulaNodeStatus{Phase: inventoryv1alpha1.NodePhaseReady, OpenNebula: inventoryv1alpha1.OpenNebulaNodeOpenNebulaStatus{SystemDatastoreID: ptr.To(104)}}},
	)
	require.NoError(t, driver.stickyAttachments.StartGrace(context.Background(), StickyAttachmentState{
		VolumeID:     "vol-override",
		NodeID:       "node-a",
		Backend:      "local",
		PVCNamespace: "default",
		PVCName:      pvc.Name,
		StartedAt:    time.Now().Add(-10 * time.Second),
		ExpiresAt:    time.Now().Add(90 * time.Second),
		GraceSeconds: 90,
		Reason:       "stateful_restart",
	}))

	decision, err := localRWOProtectionDecisionForDriver(context.Background(), driver, "vol-override", "node-b")
	require.NoError(t, err)
	assert.False(t, decision.Invalid)
	assert.True(t, decision.Protected)
	assert.True(t, decision.OverrideUsed)
	assert.Equal(t, "node-b", decision.RequiredNode)
	assert.Equal(t, "node-a", decision.InferredRequiredNode)
}

func TestLocalRWOProtectionDecisionFallsBackAfterExpiredRequiredNode(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-expired", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pv.Annotations[annotationLastAttachedNode] = "node-a"
	pvc.Spec.VolumeName = pv.Name
	pvc.Annotations[annotationRequiredNode] = "node-b"
	pvc.Annotations[annotationRequiredNodeUntil] = time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	node := newReadyNode("node-a", true)
	node.Labels = map[string]string{corev1.LabelHostname: hostLabel("a")}
	driver := newWebhookTestDriver(pv, pvc, node)

	decision, err := localRWOProtectionDecisionForDriver(context.Background(), driver, "vol-expired", "")
	require.NoError(t, err)
	assert.False(t, decision.Protected)
	assert.True(t, decision.ExplicitRequiredNodeExpired)
	assert.Empty(t, decision.RequiredNode)
	assert.Equal(t, "node-a", decision.PreferredNode)
	assert.Equal(t, placementDecisionPreferred, decision.PlacementDecision)
	assert.Equal(t, protectionSourceHistoricalOwnership, decision.Source)
	assert.NotEmpty(t, decision.Warnings)
}

func TestLocalRWOProtectionDecisionSkipsMissingHistoricalLastAttachedNode(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-missing-last", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pv.Annotations[annotationLastAttachedNode] = "node-missing"
	pvc.Spec.VolumeName = pv.Name
	driver := newWebhookTestDriver(pv, pvc)

	decision, err := localRWOProtectionDecisionForDriver(context.Background(), driver, "vol-missing-last", "")
	require.NoError(t, err)
	assert.False(t, decision.Protected)
	assert.Empty(t, decision.RequiredNode)
	assert.Empty(t, decision.PreferredNode)
	assert.Equal(t, placementDecisionIgnored, decision.PlacementDecision)
	assert.False(t, decision.Invalid)
	require.NotEmpty(t, decision.Warnings)
	assert.Contains(t, decision.Warnings[len(decision.Warnings)-1], "historical last-attached-node was ignored")
}

func TestLocalRWOProtectionDecisionSkipsTopologyIncompatibleHistoricalLastAttachedNode(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-incompatible-last", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
		annotationDatastoreID: "111",
	})
	pv.Annotations[annotationLastAttachedNode] = "node-a"
	pvc.Spec.VolumeName = pv.Name
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name: "node-a",
		Labels: map[string]string{
			corev1.LabelHostname:  hostLabel("a"),
			topologySystemDSLabel: "999",
		},
	}}
	driver := newWebhookTestDriver(pv, pvc, node)
	driver.kubeRuntime.inventoryClient = newInventoryFakeClient(t,
		&inventoryv1alpha1.OpenNebulaDatastore{
			ObjectMeta: metav1.ObjectMeta{Name: "ds-111"},
			Spec:       inventoryv1alpha1.OpenNebulaDatastoreSpec{Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{OpenNebulaDatastoreID: ptr.To(111)}},
			Status: inventoryv1alpha1.OpenNebulaDatastoreStatus{
				ID:      ptr.To(111),
				Backend: "local",
				OpenNebula: inventoryv1alpha1.OpenNebulaDatastoreOpenNebulaStatus{
					CompatibleSystemDatastores: []int{104},
				},
			},
		},
		&inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}, Status: inventoryv1alpha1.OpenNebulaNodeStatus{Phase: inventoryv1alpha1.NodePhaseReady, OpenNebula: inventoryv1alpha1.OpenNebulaNodeOpenNebulaStatus{SystemDatastoreID: ptr.To(999)}}},
	)

	decision, err := localRWOProtectionDecisionForDriver(context.Background(), driver, "vol-incompatible-last", "")
	require.NoError(t, err)
	assert.False(t, decision.Protected)
	assert.Empty(t, decision.RequiredNode)
	assert.Empty(t, decision.PreferredNode)
	assert.Equal(t, placementDecisionIgnored, decision.PlacementDecision)
	assert.False(t, decision.Invalid)
	require.NotEmpty(t, decision.Warnings)
	assert.Contains(t, decision.Warnings[len(decision.Warnings)-1], "historical last-attached-node was ignored")
}

func TestLocalRWOProtectionDecisionIgnoresHistoricalOwnerWhenUnschedulableForCrossNodePublish(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-cordoned-last", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pv.Annotations[annotationLastAttachedNode] = "node-old"
	pvc.Spec.VolumeName = pv.Name
	nodeOld := newReadyNode("node-old", true)
	nodeOld.Spec.Unschedulable = true
	nodeNew := newReadyNode("node-new", true)
	driver := newStickyTestDriver(t, pv, pvc, nodeOld, nodeNew)

	decision, err := localRWOProtectionDecisionForDriver(context.Background(), driver, "vol-cordoned-last", "node-new")
	require.NoError(t, err)
	assert.False(t, decision.Protected)
	assert.Empty(t, decision.RequiredNode)
	assert.Empty(t, decision.PreferredNode)
	assert.Equal(t, placementDecisionIgnored, decision.PlacementDecision)
	require.NotEmpty(t, decision.Warnings)
	assert.Contains(t, decision.Warnings[len(decision.Warnings)-1], "historical last-attached-node was ignored")
}

func TestLocalRWOProtectionDecisionWarnsOnInvalidExplicitPreferredNode(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-invalid-preferred", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pvc.Spec.VolumeName = pv.Name
	pvc.Annotations[annotationPreferredNode] = "node-missing"
	driver := newWebhookTestDriver(pv, pvc)

	decision, err := localRWOProtectionDecisionForDriver(context.Background(), driver, "vol-invalid-preferred", "")
	require.NoError(t, err)
	assert.False(t, decision.Invalid)
	assert.Empty(t, decision.PreferredNode)
	assert.NotEmpty(t, decision.Warnings)
	assert.Contains(t, decision.Warnings[0], "soft preferred-node was ignored")
}
