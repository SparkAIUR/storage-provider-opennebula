package driver

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	jsonpatch "github.com/evanphx/json-patch/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

func newWebhookTestDriver(objects ...runtime.Object) *Driver {
	cfg := config.LoadConfiguration()
	cfg.OverrideVal(config.LastNodePreferenceEnabledVar, true)
	cfg.OverrideVal(config.LastNodePreferenceWebhookEnabledVar, true)
	runtime := &KubeRuntime{client: fake.NewSimpleClientset(objects...), enabled: true}
	driver := &Driver{
		name:         DefaultDriverName,
		PluginConfig: cfg,
		kubeRuntime:  runtime,
		metrics:      NewDriverMetrics("test", "test"),
	}
	driver.featureGates = loadFeatureGates(cfg)
	driver.stickyAttachments = NewStickyAttachmentManager(runtime, "default")
	driver.volumeHistory = NewVolumeHistoryManager(runtime, "default")
	driver.volumeRepairState = NewVolumeRepairStateManager(runtime, "default")
	return driver
}

func localRWOProtectionDecisionForDriver(ctx context.Context, driver *Driver, volumeID, requestedNode string) (LocalRWOProtectionDecision, error) {
	if driver == nil {
		return LocalRWOProtectionDecision{}, nil
	}
	return (&ControllerServer{driver: driver}).localRWOProtectionDecision(ctx, volumeID, requestedNode)
}

func newBoundWebhookPVAndPVC(handle string, modes []corev1.PersistentVolumeAccessMode, annotations map[string]string) (*corev1.PersistentVolume, *corev1.PersistentVolumeClaim) {
	pv, pvc := newLocalPVAndPVC(handle, modes, annotations)
	pv.Status.Phase, pvc.Status.Phase = corev1.VolumeBound, corev1.ClaimBound
	return pv, pvc
}

func applyWebhookPatch(t *testing.T, pod *corev1.Pod, operations []jsonPatchOperation) *corev1.Pod {
	t.Helper()
	original, err := json.Marshal(pod)
	require.NoError(t, err)
	encoded, err := json.Marshal(operations)
	require.NoError(t, err)
	patch, err := jsonpatch.DecodePatch(encoded)
	require.NoError(t, err)
	patched, err := patch.Apply(original)
	require.NoError(t, err)
	var result corev1.Pod
	require.NoError(t, json.Unmarshal(patched, &result))
	return &result
}

func requirePatchedPodNodePin(t *testing.T, pod *corev1.Pod, operations []jsonPatchOperation, node *corev1.Node) *corev1.Pod {
	t.Helper()
	result := applyWebhookPatch(t, pod, operations)
	assert.Equal(t, node.Name, result.Annotations[annotationRequiredNodeInjected])
	assert.Equal(t, "required", result.Annotations[annotationPlacementDecision])
	assert.NotEmpty(t, result.Annotations[annotationPlacementSource])
	require.NotNil(t, result.Spec.Affinity)
	require.NotNil(t, result.Spec.Affinity.NodeAffinity)
	required := result.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	require.NotNil(t, required)
	viableTerms := 0
	for i, term := range required.NodeSelectorTerms {
		if len(term.MatchExpressions) == 0 && len(term.MatchFields) == 0 {
			continue
		}
		viableTerms++
		assert.Contains(t, term.MatchFields, corev1.NodeSelectorRequirement{
			Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{node.Name},
		}, "required affinity term %d", i)
	}
	require.Positive(t, viableTerms)
	assertWebhookNodeEligibility(t, result, node.Name, node.Labels, true)
	assertWebhookNodeEligibility(t, result, node.Name+"-peer", node.Labels, false)
	return result
}

func matchWebhookSelectorTerm(t *testing.T, term corev1.NodeSelectorTerm, name string, nodeLabels labels.Set) bool {
	t.Helper()
	if len(term.MatchExpressions) == 0 && len(term.MatchFields) == 0 {
		return false
	}
	operators := map[corev1.NodeSelectorOperator]selection.Operator{
		corev1.NodeSelectorOpIn:           selection.In,
		corev1.NodeSelectorOpNotIn:        selection.NotIn,
		corev1.NodeSelectorOpExists:       selection.Exists,
		corev1.NodeSelectorOpDoesNotExist: selection.DoesNotExist,
		corev1.NodeSelectorOpGt:           selection.GreaterThan,
		corev1.NodeSelectorOpLt:           selection.LessThan,
	}
	selector := labels.NewSelector()
	for _, expression := range term.MatchExpressions {
		requirement, err := labels.NewRequirement(expression.Key, operators[expression.Operator], expression.Values)
		require.NoError(t, err)
		selector = selector.Add(*requirement)
	}
	var fieldSelectors []fields.Selector
	for _, field := range term.MatchFields {
		require.Equal(t, "metadata.name", field.Key)
		require.Len(t, field.Values, 1)
		switch field.Operator {
		case corev1.NodeSelectorOpIn:
			fieldSelectors = append(fieldSelectors, fields.OneTermEqualSelector(field.Key, field.Values[0]))
		case corev1.NodeSelectorOpNotIn:
			fieldSelectors = append(fieldSelectors, fields.OneTermNotEqualSelector(field.Key, field.Values[0]))
		default:
			t.Fatalf("invalid node selector field operator %q", field.Operator)
		}
	}
	return selector.Matches(nodeLabels) && fields.AndSelectors(fieldSelectors...).Matches(fields.Set{"metadata.name": name})
}

func assertWebhookNodeEligibility(t *testing.T, pod *corev1.Pod, name string, nodeLabels labels.Set, want bool) {
	t.Helper()
	selector, err := labels.ValidatedSelectorFromSet(pod.Spec.NodeSelector)
	require.NoError(t, err)
	affinityMatches := true
	if affinity := pod.Spec.Affinity; affinity != nil && affinity.NodeAffinity != nil {
		if required := affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution; required != nil {
			affinityMatches = false
			for _, term := range required.NodeSelectorTerms {
				affinityMatches = matchWebhookSelectorTerm(t, term, name, nodeLabels) || affinityMatches
			}
		}
	}
	assert.Equal(t, want, selector.Matches(nodeLabels) && affinityMatches, "node %s with labels %v", name, nodeLabels)
}

func TestLastNodePreferenceWebhookPinsHistoricalOwner(t *testing.T) {
	pv, pvc := newBoundWebhookPVAndPVC("vol-1", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pv.Annotations[annotationLastAttachedNode] = "node-a"
	pvc.Spec.VolumeName = pv.Name
	node := newReadyNode("node-a", true)
	node.Labels = map[string]string{corev1.LabelHostname: "host-a"}
	driver := newWebhookTestDriver(pv, pvc, node)
	webhook := NewLastNodePreferenceWebhook(driver)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "minio-0", Namespace: "default"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name: "data",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
				},
			}},
		},
	}
	patch, warnings, err := webhook.buildPatch(context.Background(), pod)
	require.NoError(t, err)
	assert.Empty(t, warnings)
	require.NotEmpty(t, patch)

	patched := applyWebhookPatch(t, pod, patch)
	assert.Equal(t, node.Name, patched.Annotations[annotationPreferredNodeInjected])
	assert.NotContains(t, patched.Annotations, annotationRequiredNodeInjected)
	assert.Equal(t, placementDecisionPreferred, patched.Annotations[annotationPlacementDecision])
	assert.Equal(t, protectionSourceHistoricalOwnership, patched.Annotations[annotationPlacementSource])
	require.NotNil(t, patched.Spec.Affinity)
	require.NotNil(t, patched.Spec.Affinity.NodeAffinity)
	assert.Nil(t, patched.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution)
	require.Len(t, patched.Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution, 1)
}

func TestLastNodePreferenceWebhookSkipsHistoricalHardAffinityForCordonedNode(t *testing.T) {
	pv, pvc := newBoundWebhookPVAndPVC("vol-cordoned-last", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
		annotationDatastoreID: "111",
	})
	pv.Annotations[annotationLastAttachedNode] = "node-a"
	pvc.Spec.VolumeName = pv.Name
	node := newReadyNode("node-a", true)
	node.Spec.Unschedulable = true
	node.Labels = map[string]string{
		corev1.LabelHostname:  hostLabel("a"),
		topologySystemDSLabel: "104",
	}
	driver := newWebhookTestDriver(pv, pvc, node)
	driver.kubeRuntime.inventoryClient = newInventoryFakeClient(t, &inventoryv1alpha1.OpenNebulaDatastore{
		ObjectMeta: metav1.ObjectMeta{Name: "ds-111"},
		Spec:       inventoryv1alpha1.OpenNebulaDatastoreSpec{Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{OpenNebulaDatastoreID: ptr.To(111)}},
		Status: inventoryv1alpha1.OpenNebulaDatastoreStatus{
			ID:      ptr.To(111),
			Backend: "local",
			OpenNebula: inventoryv1alpha1.OpenNebulaDatastoreOpenNebulaStatus{
				CompatibleSystemDatastores: []int{104, 106},
			},
		},
	})
	webhook := NewLastNodePreferenceWebhook(driver)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "minio-0", Namespace: "default"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name: "data",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
				},
			}},
		},
	}
	patch, warnings, err := webhook.buildPatch(context.Background(), pod)
	require.NoError(t, err)
	require.NotEmpty(t, warnings)
	assert.Contains(t, warnings[len(warnings)-1], "historical last-attached-node was ignored")
	require.NotEmpty(t, patch)

	patched := applyWebhookPatch(t, pod, patch)
	assert.Equal(t, "true", patched.Annotations[annotationSystemDSInjected])
	assert.NotContains(t, patched.Annotations, annotationRequiredNodeInjected)
	require.NotNil(t, patched.Spec.Affinity)
	require.NotNil(t, patched.Spec.Affinity.NodeAffinity)
	assert.Empty(t, patched.Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution)
	assertWebhookNodeEligibility(t, patched, "other-104", map[string]string{topologySystemDSLabel: "104"}, true)
	assertWebhookNodeEligibility(t, patched, "other-106", map[string]string{topologySystemDSLabel: "106"}, true)
	assertWebhookNodeEligibility(t, patched, "other-100", map[string]string{topologySystemDSLabel: "100"}, false)
}

func TestLastNodePreferenceWebhookSkipsHistoricalHardAffinityForNotReadyNode(t *testing.T) {
	pv, pvc := newBoundWebhookPVAndPVC("vol-not-ready-last", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pv.Annotations[annotationLastAttachedNode] = "node-a"
	pvc.Spec.VolumeName = pv.Name
	node := newReadyNode("node-a", false)
	node.Labels = map[string]string{corev1.LabelHostname: hostLabel("a")}
	driver := newWebhookTestDriver(pv, pvc, node)
	webhook := NewLastNodePreferenceWebhook(driver)

	patch, warnings, err := webhook.buildPatch(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "minio-0", Namespace: "default"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name: "data",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
				},
			}},
		},
	})
	require.NoError(t, err)
	assert.Empty(t, patch)
	require.NotEmpty(t, warnings)
	assert.Contains(t, warnings[len(warnings)-1], "historical last-attached-node was ignored")
}

func TestLastNodePreferenceWebhookSkipsHistoricalHardAffinityForUntoleratedTaint(t *testing.T) {
	pv, pvc := newBoundWebhookPVAndPVC("vol-tainted-last", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pv.Annotations[annotationLastAttachedNode] = "node-a"
	pvc.Spec.VolumeName = pv.Name
	node := newReadyNode("node-a", true)
	node.Labels = map[string]string{corev1.LabelHostname: hostLabel("a")}
	node.Spec.Taints = []corev1.Taint{{
		Key:    "storage.example.com/drain",
		Effect: corev1.TaintEffectNoSchedule,
	}}
	driver := newWebhookTestDriver(pv, pvc, node)
	webhook := NewLastNodePreferenceWebhook(driver)

	patch, warnings, err := webhook.buildPatch(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "minio-0", Namespace: "default"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name: "data",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
				},
			}},
		},
	})
	require.NoError(t, err)
	assert.Empty(t, patch)
	require.NotEmpty(t, warnings)
	assert.Contains(t, warnings[len(warnings)-1], "untolerated taint")
}

func TestLastNodePreferenceWebhookInjectsHardAffinityDuringMaintenance(t *testing.T) {
	pv, pvc := newBoundWebhookPVAndPVC("vol-1", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pv.Annotations[annotationLastAttachedNode] = "node-a"
	pvc.Spec.VolumeName = pv.Name
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{corev1.LabelHostname: "host-a"}}}
	driver := newWebhookTestDriver(pv, pvc, node)
	driver.maintenanceMode = NewMaintenanceModeManager(driver, "default")
	driver.maintenanceMode.setState(true, true, false)
	webhook := NewLastNodePreferenceWebhook(driver)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "minio-0", Namespace: "default"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name: "data",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
				},
			}},
		},
	}
	patch, warnings, err := webhook.buildPatch(context.Background(), pod)
	require.NoError(t, err)
	assert.Empty(t, warnings)
	require.NotEmpty(t, patch)

	assert.Empty(t, requirePatchedPodNodePin(t, pod, patch, node).Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution)
}

func TestLastNodePreferenceWebhookInjectsHardAffinityForProtectedStickyVolume(t *testing.T) {
	pv, pvc := newBoundWebhookPVAndPVC("vol-1", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pvc.Spec.VolumeName = pv.Name
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{corev1.LabelHostname: "host-a"}}}
	driver := newWebhookTestDriver(pv, pvc, node)
	require.NoError(t, driver.stickyAttachments.StartGrace(context.Background(), StickyAttachmentState{
		VolumeID:     "vol-1",
		NodeID:       "node-a",
		Backend:      "local",
		PVCNamespace: "default",
		PVCName:      pvc.Name,
		StartedAt:    time.Now().Add(-10 * time.Second),
		ExpiresAt:    time.Now().Add(90 * time.Second),
		GraceSeconds: 90,
		Reason:       "stateful_restart",
	}))
	webhook := NewLastNodePreferenceWebhook(driver)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "minio-0",
			Namespace:   "default",
			Annotations: map[string]string{annotationLastNodePref: lastNodePreferenceDisabledValue},
		},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name: "data",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
				},
			}},
		},
	}
	patch, warnings, err := webhook.buildPatch(context.Background(), pod)
	require.NoError(t, err)
	assert.Empty(t, warnings)
	require.NotEmpty(t, patch)

	assert.Empty(t, requirePatchedPodNodePin(t, pod, patch, node).Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution)
}

func TestLastNodePreferenceWebhookRejectsConflictingNodesDuringMaintenance(t *testing.T) {
	pv1, pvc1 := newBoundWebhookPVAndPVC("vol-1", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pv2, pvc2 := newBoundWebhookPVAndPVC("vol-2", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pv1.Annotations[annotationLastAttachedNode] = "node-a"
	pv2.Annotations[annotationLastAttachedNode] = "node-b"
	pvc1.Spec.VolumeName = pv1.Name
	pvc2.Spec.VolumeName = pv2.Name
	nodeA := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{corev1.LabelHostname: hostLabel("a")}}}
	nodeB := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-b", Labels: map[string]string{corev1.LabelHostname: hostLabel("b")}}}
	driver := newWebhookTestDriver(pv1, pvc1, pv2, pvc2, nodeA, nodeB)
	driver.maintenanceMode = NewMaintenanceModeManager(driver, "default")
	driver.maintenanceMode.setState(true, true, false)
	webhook := NewLastNodePreferenceWebhook(driver)

	patch, warnings, err := webhook.buildPatch(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "minio-0", Namespace: "default"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{
				{Name: "data-a", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc1.Name}}},
				{Name: "data-b", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc2.Name}}},
			},
		},
	})
	require.Error(t, err)
	assert.Empty(t, patch)
	assert.NotEmpty(t, warnings)
}

func TestLastNodePreferenceWebhookSkipsConflictingPVCs(t *testing.T) {
	pv1, pvc1 := newBoundWebhookPVAndPVC("vol-1", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pv2, pvc2 := newBoundWebhookPVAndPVC("vol-2", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pv1.Annotations[annotationLastAttachedNode] = "node-a"
	pv2.Annotations[annotationLastAttachedNode] = "node-b"
	pvc1.Spec.VolumeName = pv1.Name
	pvc2.Spec.VolumeName = pv2.Name
	nodeA := newReadyNode("node-a", true)
	nodeB := newReadyNode("node-b", true)
	driver := newWebhookTestDriver(pv1, pvc1, pv2, pvc2, nodeA, nodeB)
	webhook := NewLastNodePreferenceWebhook(driver)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "minio-0", Namespace: "default"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{
				{Name: "data-a", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc1.Name}}},
				{Name: "data-b", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc2.Name}}},
			},
		},
	}

	patch, warnings, err := webhook.buildPatch(context.Background(), pod)
	require.NoError(t, err)
	assert.Empty(t, patch)
	require.NotEmpty(t, warnings)
	assert.Contains(t, warnings[len(warnings)-1], "skipping soft last-node preference because referenced PVCs disagree")

	driver.maintenanceMode = NewMaintenanceModeManager(driver, "default")
	driver.maintenanceMode.setState(true, true, false)
	patch, warnings, err = webhook.buildPatch(context.Background(), pod)
	require.Error(t, err)
	assert.Empty(t, patch)
	assert.NotEmpty(t, warnings)
	assert.Contains(t, warnings[len(warnings)-1], "conflicting local RWO volumes require different manual or protected nodes")
}

func TestLastNodePreferenceWebhookKeepsHardPinWhenSoftPlacementOptsOut(t *testing.T) {
	pv, pvc := newBoundWebhookPVAndPVC("vol-1", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pv.Annotations[annotationLastAttachedNode] = "node-a"
	pvc.Spec.VolumeName = pv.Name
	node := newReadyNode("node-a", true)
	node.Labels = map[string]string{corev1.LabelHostname: hostLabel("a")}
	driver := newWebhookTestDriver(pv, pvc, node)
	driver.maintenanceMode = NewMaintenanceModeManager(driver, "default")
	driver.maintenanceMode.setState(true, true, false)
	webhook := NewLastNodePreferenceWebhook(driver)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "minio-0",
			Namespace:   "default",
			Annotations: map[string]string{annotationLastNodePref: lastNodePreferenceDisabledValue},
		},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name: "data",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
				},
			}},
		},
	}
	patch, warnings, err := webhook.buildPatch(context.Background(), pod)
	require.NoError(t, err)
	require.NotEmpty(t, patch)
	assert.Empty(t, warnings)

	assert.Empty(t, requirePatchedPodNodePin(t, pod, patch, node).Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution)
}

func TestLastNodePreferenceWebhookInjectsExplicitRequiredNode(t *testing.T) {
	pv, pvc := newBoundWebhookPVAndPVC("vol-required", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
		annotationDatastoreID: "111",
	})
	pvc.Spec.VolumeName = pv.Name
	pvc.Annotations[annotationRequiredNode] = "node-b"
	pvc.Annotations[annotationPlacementReason] = "manual-recovery"
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name: "node-b",
		Labels: map[string]string{
			corev1.LabelHostname:  hostLabel("b"),
			topologySystemDSLabel: "104",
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
		&inventoryv1alpha1.OpenNebulaNode{
			ObjectMeta: metav1.ObjectMeta{Name: "node-b"},
			Status: inventoryv1alpha1.OpenNebulaNodeStatus{
				Phase: inventoryv1alpha1.NodePhaseReady,
				OpenNebula: inventoryv1alpha1.OpenNebulaNodeOpenNebulaStatus{
					SystemDatastoreID: ptr.To(104),
				},
			},
		},
	)
	webhook := NewLastNodePreferenceWebhook(driver)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "minio-0", Namespace: "default"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name: "data",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
				},
			}},
		},
	}
	patch, warnings, err := webhook.buildPatch(context.Background(), pod)
	require.NoError(t, err)
	assert.Empty(t, warnings)
	patched := requirePatchedPodNodePin(t, pod, patch, node)
	wrongDatastoreLabels := node.DeepCopy().Labels
	wrongDatastoreLabels[topologySystemDSLabel] = "106"
	assertWebhookNodeEligibility(t, patched, node.Name, wrongDatastoreLabels, false)
}

func TestLastNodePreferenceWebhookRejectsConflictingExplicitRequiredNode(t *testing.T) {
	pv, pvc := newBoundWebhookPVAndPVC("vol-conflict", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
		annotationDatastoreID: "111",
	})
	pvc.Spec.VolumeName = pv.Name
	pvc.Annotations[annotationRequiredNode] = "node-b"
	nodeA := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name: "node-a",
		Labels: map[string]string{
			corev1.LabelHostname:  hostLabel("a"),
			topologySystemDSLabel: "104",
		},
	}}
	nodeB := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name: "node-b",
		Labels: map[string]string{
			corev1.LabelHostname:  hostLabel("b"),
			topologySystemDSLabel: "104",
		},
	}}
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
	webhook := NewLastNodePreferenceWebhook(driver)

	patch, warnings, err := webhook.buildPatch(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "minio-0", Namespace: "default"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name: "data",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
				},
			}},
		},
	})
	require.Error(t, err)
	assert.Empty(t, patch)
	assert.NotEmpty(t, warnings)
	assert.Contains(t, err.Error(), "conflicts with protected node")
}

func TestLastNodePreferenceWebhookInjectsExplicitPreferredNodeWhenSoftPreferenceDisabled(t *testing.T) {
	pv, pvc := newBoundWebhookPVAndPVC("vol-preferred", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
		annotationDatastoreID: "111",
	})
	pvc.Spec.VolumeName = pv.Name
	pvc.Annotations[annotationPreferredNode] = "node-b"
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name: "node-b",
		Labels: map[string]string{
			corev1.LabelHostname:  hostLabel("b"),
			topologySystemDSLabel: "104",
		},
	}}
	driver := newWebhookTestDriver(pv, pvc, node)
	driver.PluginConfig.OverrideVal(config.LastNodePreferenceEnabledVar, false)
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
		&inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: "node-b"}, Status: inventoryv1alpha1.OpenNebulaNodeStatus{Phase: inventoryv1alpha1.NodePhaseReady, OpenNebula: inventoryv1alpha1.OpenNebulaNodeOpenNebulaStatus{SystemDatastoreID: ptr.To(104)}}},
	)
	webhook := NewLastNodePreferenceWebhook(driver)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "minio-0",
			Namespace:   "default",
			Annotations: map[string]string{annotationLastNodePref: lastNodePreferenceDisabledValue},
		},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name: "data",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
				},
			}},
		},
	}
	patch, warnings, err := webhook.buildPatch(context.Background(), pod)
	require.NoError(t, err)
	assert.Empty(t, warnings)
	patched := applyWebhookPatch(t, pod, patch)
	assert.Equal(t, "node-b", patched.Annotations[annotationPreferredNodeInjected])
	assert.NotContains(t, patched.Annotations, annotationRequiredNodeInjected)
	assert.Equal(t, lastNodePreferenceDisabledValue, patched.Annotations[annotationLastNodePref])
	require.NotNil(t, patched.Spec.Affinity)
	require.NotNil(t, patched.Spec.Affinity.NodeAffinity)
	preferred := patched.Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution
	require.Len(t, preferred, 1)
	assert.Positive(t, preferred[0].Weight)
	assert.True(t, matchWebhookSelectorTerm(t, preferred[0].Preference, node.Name, node.Labels))
	assert.True(t, matchWebhookSelectorTerm(t, preferred[0].Preference, "hostname-peer", labels.Set{corev1.LabelHostname: "host-b"}))
	assert.False(t, matchWebhookSelectorTerm(t, preferred[0].Preference, node.Name, labels.Set{corev1.LabelHostname: "host-c"}))
	assertWebhookNodeEligibility(t, patched, node.Name, node.Labels, true)
	assertWebhookNodeEligibility(t, patched, "node-c", map[string]string{corev1.LabelHostname: "host-c", topologySystemDSLabel: "104"}, true)
	assertWebhookNodeEligibility(t, patched, "node-d", map[string]string{corev1.LabelHostname: "host-b", topologySystemDSLabel: "106"}, false)
}

func TestLastNodePreferenceWebhookSkipsMissingHistoricalLastAttachedNode(t *testing.T) {
	pv, pvc := newBoundWebhookPVAndPVC("vol-missing-last", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pv.Annotations[annotationLastAttachedNode] = "node-missing"
	pvc.Spec.VolumeName = pv.Name
	driver := newWebhookTestDriver(pv, pvc)
	webhook := NewLastNodePreferenceWebhook(driver)

	patch, warnings, err := webhook.buildPatch(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "minio-0", Namespace: "default"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name: "data",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
				},
			}},
		},
	})
	require.NoError(t, err)
	assert.Empty(t, patch)
	require.NotEmpty(t, warnings)
	assert.Contains(t, warnings[len(warnings)-1], "node-missing")
}

func TestLastNodePreferenceWebhookKeepsPinForTombstonedHistoricalOwner(t *testing.T) {
	pv, pvc := newBoundWebhookPVAndPVC("vol-tombstoned-last", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
		annotationDatastoreID: "111",
	})
	pv.Annotations[annotationLastAttachedNode] = "node-a"
	pvc.Spec.VolumeName = pv.Name
	node := newReadyNode("node-a", true)
	node.Labels = map[string]string{
		corev1.LabelHostname:  hostLabel("a"),
		topologySystemDSLabel: "104",
	}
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
		&inventoryv1alpha1.OpenNebulaNode{
			ObjectMeta: metav1.ObjectMeta{Name: "node-a"},
			Status: inventoryv1alpha1.OpenNebulaNodeStatus{
				Phase: inventoryv1alpha1.NodePhaseNotFound,
				OpenNebula: inventoryv1alpha1.OpenNebulaNodeOpenNebulaStatus{
					SystemDatastoreID: ptr.To(104),
				},
			},
		},
	)
	webhook := NewLastNodePreferenceWebhook(driver)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "minio-0", Namespace: "default"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name: "data",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
				},
			}},
		},
	}
	patch, warnings, err := webhook.buildPatch(context.Background(), pod)
	require.NoError(t, err)
	require.NotEmpty(t, warnings)
	assert.Contains(t, warnings[len(warnings)-1], "tombstoned in OpenNebula inventory")
	patched := applyWebhookPatch(t, pod, patch)
	assert.Equal(t, "true", patched.Annotations[annotationSystemDSInjected])
	assert.NotContains(t, patched.Annotations, annotationRequiredNodeInjected)
	assert.NotContains(t, patched.Annotations, annotationPreferredNodeInjected)

	// Active sticky attachment still hard-pins tombstoned owner when explicit/sticky protection holds.
	require.NoError(t, driver.stickyAttachments.StartGrace(context.Background(), StickyAttachmentState{
		VolumeID: "vol-tombstoned-last", NodeID: "node-a", Backend: "local",
		StartedAt: time.Now().Add(-10 * time.Second), ExpiresAt: time.Now().Add(time.Minute), GraceSeconds: 60, Reason: "stateful_restart",
	}))
	patch, warnings, err = webhook.buildPatch(context.Background(), pod)
	require.NoError(t, err)
	assert.Empty(t, warnings)
	patched = requirePatchedPodNodePin(t, pod, patch, node)
	wrongDatastoreLabels := node.DeepCopy().Labels
	wrongDatastoreLabels[topologySystemDSLabel] = "106"
	assertWebhookNodeEligibility(t, patched, node.Name, wrongDatastoreLabels, false)
	assert.Empty(t, patched.Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution)
}

func TestLastNodePreferenceWebhookSkipsMissingExplicitPreferredNode(t *testing.T) {
	pv, pvc := newBoundWebhookPVAndPVC("vol-missing-preferred", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pvc.Spec.VolumeName = pv.Name
	pvc.Annotations[annotationPreferredNode] = "node-missing"
	driver := newWebhookTestDriver(pv, pvc)
	webhook := NewLastNodePreferenceWebhook(driver)

	patch, warnings, err := webhook.buildPatch(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "minio-0", Namespace: "default"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name: "data",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
				},
			}},
		},
	})
	require.NoError(t, err)
	assert.Empty(t, patch)
	assert.NotEmpty(t, warnings)
	assert.Contains(t, warnings[0], "soft preferred-node was ignored")
}

func TestLastNodePreferenceWebhookRejectsMissingExplicitRequiredNode(t *testing.T) {
	pv, pvc := newBoundWebhookPVAndPVC("vol-missing-required", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pvc.Spec.VolumeName = pv.Name
	pvc.Annotations[annotationRequiredNode] = "node-missing"
	driver := newWebhookTestDriver(pv, pvc)
	webhook := NewLastNodePreferenceWebhook(driver)

	patch, warnings, err := webhook.buildPatch(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "minio-0", Namespace: "default"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name: "data",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
				},
			}},
		},
	})
	require.Error(t, err)
	assert.Empty(t, patch)
	assert.NotEmpty(t, warnings)
	assert.Contains(t, err.Error(), "required-node node-missing does not exist in Kubernetes")
}

func TestLastNodePreferenceWebhookIgnoresExpiredExplicitRequiredNode(t *testing.T) {
	pv, pvc := newBoundWebhookPVAndPVC("vol-expired", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pv.Annotations[annotationLastAttachedNode] = "node-a"
	pvc.Spec.VolumeName = pv.Name
	pvc.Annotations[annotationRequiredNode] = "node-b"
	pvc.Annotations[annotationRequiredNodeUntil] = time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	node := newReadyNode("node-a", true)
	node.Labels = map[string]string{corev1.LabelHostname: hostLabel("a")}
	driver := newWebhookTestDriver(pv, pvc, node)
	webhook := NewLastNodePreferenceWebhook(driver)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "minio-0", Namespace: "default"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name: "data",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
				},
			}},
		},
	}
	patch, warnings, err := webhook.buildPatch(context.Background(), pod)
	require.NoError(t, err)
	assert.NotEmpty(t, warnings)
	patched := applyWebhookPatch(t, pod, patch)
	assert.Equal(t, node.Name, patched.Annotations[annotationPreferredNodeInjected])
	assert.NotContains(t, patched.Annotations, annotationRequiredNodeInjected)
	assert.Equal(t, placementDecisionPreferred, patched.Annotations[annotationPlacementDecision])
	require.NotNil(t, patched.Spec.Affinity)
	require.NotNil(t, patched.Spec.Affinity.NodeAffinity)
	assert.Nil(t, patched.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution)
	require.Len(t, patched.Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution, 1)
}

func hostLabel(suffix string) string {
	return "host-" + suffix
}

func TestLastNodePreferenceWebhookInjectsRequiredSystemDatastoreAffinity(t *testing.T) {
	pv, pvc := newBoundWebhookPVAndPVC("vol-1", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
		annotationDatastoreID: "111",
	})
	pvc.Spec.VolumeName = pv.Name
	driver := newWebhookTestDriver(pv, pvc)
	driver.kubeRuntime.inventoryClient = newInventoryFakeClient(t, &inventoryv1alpha1.OpenNebulaDatastore{
		ObjectMeta: metav1.ObjectMeta{Name: "ds-111"},
		Spec: inventoryv1alpha1.OpenNebulaDatastoreSpec{
			Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{OpenNebulaDatastoreID: ptr.To(111)},
		},
		Status: inventoryv1alpha1.OpenNebulaDatastoreStatus{
			ID:      ptr.To(111),
			Backend: "local",
			OpenNebula: inventoryv1alpha1.OpenNebulaDatastoreOpenNebulaStatus{
				CompatibleSystemDatastores: []int{104, 100},
			},
		},
	})
	webhook := NewLastNodePreferenceWebhook(driver)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "postgres-1", Namespace: "default"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name:         "data",
				VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name}},
			}},
		},
	}
	patch, warnings, err := webhook.buildPatch(context.Background(), pod)
	require.NoError(t, err)
	assert.Empty(t, warnings)
	require.NotEmpty(t, patch)

	patched := applyWebhookPatch(t, pod, patch)
	assert.Equal(t, "100,104", patched.Annotations[annotationSystemDSAffinity])
	assert.Equal(t, "true", patched.Annotations[annotationSystemDSInjected])
	assertWebhookNodeEligibility(t, patched, "node-100", map[string]string{topologySystemDSLabel: "100"}, true)
	assertWebhookNodeEligibility(t, patched, "node-104", map[string]string{topologySystemDSLabel: "104"}, true)
	assertWebhookNodeEligibility(t, patched, "node-106", map[string]string{topologySystemDSLabel: "106"}, false)
	assertWebhookNodeEligibility(t, patched, "unlabeled", nil, false)
	assertWebhookNodeEligibility(t, patched, "conflicted", map[string]string{
		topologySystemDSLabel: "104", inventoryv1alpha1.NodeSystemDatastoreConflictLabel: "false",
	}, false)
}

func TestLastNodePreferenceWebhookUsesOnlyBoundClaimPlacement(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*corev1.PersistentVolume, *corev1.PersistentVolumeClaim)
	}{
		{"bound", nil},
		{"pending claim", func(_ *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim) {
			pvc.Status.Phase = corev1.ClaimPending
		}},
		{"released volume", func(pv *corev1.PersistentVolume, _ *corev1.PersistentVolumeClaim) {
			pv.Status.Phase = corev1.VolumeReleased
		}},
		{"different claim namespace", func(pv *corev1.PersistentVolume, _ *corev1.PersistentVolumeClaim) {
			pv.Spec.ClaimRef.Namespace = "other"
		}},
		{"different claim name", func(pv *corev1.PersistentVolume, _ *corev1.PersistentVolumeClaim) { pv.Spec.ClaimRef.Name = "other" }},
		{"replaced claim UID", func(pv *corev1.PersistentVolume, _ *corev1.PersistentVolumeClaim) { pv.Spec.ClaimRef.UID = "old-claim" }},
		{"missing claim UID", func(pv *corev1.PersistentVolume, _ *corev1.PersistentVolumeClaim) { pv.Spec.ClaimRef.UID = "" }},
		{"deleting claim", func(_ *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim) {
			pvc.DeletionTimestamp = ptr.To(metav1.Now())
		}},
		{"deleting volume", func(pv *corev1.PersistentVolume, _ *corev1.PersistentVolumeClaim) {
			pv.DeletionTimestamp = ptr.To(metav1.Now())
		}},
		{"foreign malformed placement", func(pv *corev1.PersistentVolume, _ *corev1.PersistentVolumeClaim) {
			pv.Spec.ClaimRef.UID = "other-claim"
			pv.Spec.CSI.VolumeAttributes[annotationDatastoreID] = "private-invalid-datastore"
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			pv, pvc := newBoundWebhookPVAndPVC("volume-1", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
			delete(pv.Annotations, annotationDatastoreID)
			pv.Spec.CSI.VolumeAttributes = map[string]string{annotationDatastoreID: "111"}
			pv.Annotations[annotationLastAttachedNode] = "node-a"
			if test.change != nil {
				test.change(pv, pvc)
			}
			node := newReadyNode("node-a", true)
			node.Labels = map[string]string{corev1.LabelHostname: "host-a", topologySystemDSLabel: "104"}
			driver := newWebhookTestDriver(pv, pvc, node)
			driver.maintenanceMode = NewMaintenanceModeManager(driver, "default")
			driver.maintenanceMode.setState(true, true, false)
			driver.kubeRuntime.inventoryClient = newInventoryFakeClient(t, topologyRecord("ds-111", 111, 111, 104), &inventoryv1alpha1.OpenNebulaNode{
				ObjectMeta: metav1.ObjectMeta{Name: "node-a"},
				Status: inventoryv1alpha1.OpenNebulaNodeStatus{
					Phase:      inventoryv1alpha1.NodePhaseReady,
					OpenNebula: inventoryv1alpha1.OpenNebulaNodeOpenNebulaStatus{SystemDatastoreID: ptr.To(104)},
				},
			})
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "consumer", Namespace: pvc.Namespace},
				Spec: corev1.PodSpec{Volumes: []corev1.Volume{{
					Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name}},
				}}},
			}
			patch, warnings, err := NewLastNodePreferenceWebhook(driver).buildPatch(context.Background(), pod)
			require.NoError(t, err)
			require.Empty(t, warnings)
			if test.change != nil {
				require.Empty(t, patch)
				return
			}
			patched := requirePatchedPodNodePin(t, pod, patch, node)
			require.Equal(t, "104", patched.Annotations[annotationSystemDSAffinity])
			assertWebhookNodeEligibility(t, patched, "node-a", map[string]string{topologySystemDSLabel: "106"}, false)
		})
	}
}

func TestLastNodePreferenceWebhookRechecksBindingAcrossProjections(t *testing.T) {
	for _, scenario := range []string{"stable", "claim replaced", "claim rebound", "claim pending", "placement updated"} {
		t.Run(scenario, func(t *testing.T) {
			modes := []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
			pv, pvc := newBoundWebhookPVAndPVC("volume-before", modes, map[string]string{annotationDatastoreID: "111"})
			pv.Annotations[annotationLastAttachedNode] = "node-before"
			current := pvc.DeepCopy()
			switch scenario {
			case "claim replaced":
				current.UID = "new-claim-uid"
			case "claim rebound":
				current.Spec.VolumeName = "new-pv"
			case "claim pending":
				current.Status.Phase = corev1.ClaimPending
			case "placement updated":
				pvc.Annotations[annotationRequiredNode] = "retired-node"
			}
			node := newReadyNode("node-before", true)
			node.Labels = map[string]string{topologySystemDSLabel: "104"}
			driver := newWebhookTestDriver(pv, pvc, node)
			driver.maintenanceMode = NewMaintenanceModeManager(driver, "default")
			driver.maintenanceMode.setState(true, true, false)
			driver.kubeRuntime.inventoryClient = newInventoryFakeClient(t, topologyRecord("ds-111", 111, 111, 104), &inventoryv1alpha1.OpenNebulaNode{
				ObjectMeta: metav1.ObjectMeta{Name: "node-before"},
				Status: inventoryv1alpha1.OpenNebulaNodeStatus{
					Phase:      inventoryv1alpha1.NodePhaseReady,
					OpenNebula: inventoryv1alpha1.OpenNebulaNodeOpenNebulaStatus{SystemDatastoreID: ptr.To(104)},
				},
			})
			client := driver.kubeRuntime.client.(*fake.Clientset)
			claimReads := 0
			client.PrependReactor("get", "persistentvolumeclaims", func(ktesting.Action) (bool, runtime.Object, error) {
				claimReads++
				if claimReads == 1 {
					return true, pvc.DeepCopy(), nil
				}
				return true, current.DeepCopy(), nil
			})

			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "consumer", Namespace: pvc.Namespace}}
			for _, name := range []string{"data", "same-claim"} {
				pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
				}})
			}

			patch, warnings, err := NewLastNodePreferenceWebhook(driver).buildPatch(context.Background(), pod)
			require.NoError(t, err)
			require.Empty(t, warnings)
			require.Equal(t, 2, claimReads)
			var bindingReads []string
			for _, action := range client.Actions() {
				if action.Matches("get", "persistentvolumes") || action.Matches("get", "persistentvolumeclaims") {
					bindingReads = append(bindingReads, action.GetResource().Resource)
				}
			}
			require.Equal(t, []string{"persistentvolumeclaims", "persistentvolumes", "persistentvolumeclaims"}, bindingReads)
			if scenario != "stable" && scenario != "placement updated" {
				require.Empty(t, patch)
				return
			}
			patched := requirePatchedPodNodePin(t, pod, patch, node)
			require.Equal(t, "104", patched.Annotations[annotationSystemDSAffinity])
			assertWebhookNodeEligibility(t, patched, "node-before", map[string]string{topologySystemDSLabel: "106"}, false)
		})
	}
}

func TestLastNodePreferenceWebhookChecksCombinedRequiredAffinity(t *testing.T) {
	for _, tc := range []struct {
		name, nodeDatastore, selectedRegion string
		allowed, sharedHostname             bool
	}{
		{"in the intersection without hostname", "105", "east", true, false},
		{"in the intersection with shared hostname", "105", "east", true, true},
		{"outside the intersection", "104", "east", false, false},
		{"excluded by the pod selector", "105", "west", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			modes := []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
			first, claim1 := newBoundWebhookPVAndPVC("volume-1", modes, map[string]string{annotationDatastoreID: "111"})
			second, claim2 := newBoundWebhookPVAndPVC("volume-2", modes, map[string]string{annotationDatastoreID: "112"})
			first.Annotations[annotationLastAttachedNode] = "node-a"
			node := newReadyNode("node-a", true)
			node.Labels = map[string]string{topologySystemDSLabel: tc.nodeDatastore, "region": "east", "zone": "zone-a"}
			if tc.sharedHostname {
				node.Labels[corev1.LabelHostname] = "shared-host"
			}
			other := node.DeepCopy()
			other.Name = "other-node"
			driver := newWebhookTestDriver(first, claim1, second, claim2, node, other)
			driver.maintenanceMode = NewMaintenanceModeManager(driver, "default")
			driver.maintenanceMode.setState(true, true, false)
			sysDS := 105
			if tc.nodeDatastore == "104" {
				sysDS = 104
			}
			driver.kubeRuntime.inventoryClient = newInventoryFakeClient(t,
				topologyRecord("ds-111", 111, 111, 104, 105),
				topologyRecord("ds-112", 112, 112, 105),
				&inventoryv1alpha1.OpenNebulaNode{
					ObjectMeta: metav1.ObjectMeta{Name: "node-a"},
					Status: inventoryv1alpha1.OpenNebulaNodeStatus{
						Phase:      inventoryv1alpha1.NodePhaseReady,
						OpenNebula: inventoryv1alpha1.OpenNebulaNodeOpenNebulaStatus{SystemDatastoreID: ptr.To(sysDS)},
					},
				},
			)
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "consumer", Namespace: claim1.Namespace},
				Spec: corev1.PodSpec{
					NodeSelector: map[string]string{"region": tc.selectedRegion},
					Volumes: []corev1.Volume{
						{Name: "data-one", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim1.Name}}},
						{Name: "data-two", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim2.Name}}},
					},
					Affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
						RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{
							{},
							{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"zone-a"}}}},
							{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"zone-b"}}}},
						}},
					}},
				},
			}

			patch, warnings, err := NewLastNodePreferenceWebhook(driver).buildPatch(context.Background(), pod)
			require.Empty(t, warnings)
			if !tc.allowed {
				require.ErrorContains(t, err, "scheduling constraints exclude required node")
				require.Empty(t, patch)
				return
			}
			require.NoError(t, err)
			patched := requirePatchedPodNodePin(t, pod, patch, node)
			terms := patched.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
			require.Len(t, terms, 3)
			require.Empty(t, terms[0].MatchExpressions)
			require.Empty(t, terms[0].MatchFields)
			for _, term := range terms[1:] {
				require.Contains(t, term.MatchExpressions, corev1.NodeSelectorRequirement{
					Key: topologySystemDSLabel, Operator: corev1.NodeSelectorOpIn, Values: []string{"105"},
				})
				require.Equal(t, []corev1.NodeSelectorRequirement{{
					Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{"node-a"},
				}}, term.MatchFields)
			}
			assertWebhookNodeEligibility(t, patched, other.Name, other.Labels, false)
			alternate := node.DeepCopy()
			alternate.Labels["zone"] = "zone-b"
			assertWebhookNodeEligibility(t, patched, alternate.Name, alternate.Labels, true)
			alternate.Labels["zone"] = "zone-c"
			assertWebhookNodeEligibility(t, patched, alternate.Name, alternate.Labels, false)
		})
	}
}

func TestLastNodePreferenceWebhookIntersectsSystemDatastoreAffinity(t *testing.T) {
	pv1, pvc1 := newBoundWebhookPVAndPVC("vol-1", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
		annotationDatastoreID: "111",
	})
	pv2, pvc2 := newBoundWebhookPVAndPVC("vol-2", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
		annotationDatastoreID: "124",
	})
	pvc1.Spec.VolumeName = pv1.Name
	pvc2.Spec.VolumeName = pv2.Name
	driver := newWebhookTestDriver(pv1, pvc1, pv2, pvc2)
	driver.kubeRuntime.inventoryClient = newInventoryFakeClient(t,
		&inventoryv1alpha1.OpenNebulaDatastore{
			ObjectMeta: metav1.ObjectMeta{Name: "ds-111"},
			Spec:       inventoryv1alpha1.OpenNebulaDatastoreSpec{Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{OpenNebulaDatastoreID: ptr.To(111)}},
			Status: inventoryv1alpha1.OpenNebulaDatastoreStatus{
				ID:      ptr.To(111),
				Backend: "local",
				OpenNebula: inventoryv1alpha1.OpenNebulaDatastoreOpenNebulaStatus{
					CompatibleSystemDatastores: []int{100, 104},
				},
			},
		},
		&inventoryv1alpha1.OpenNebulaDatastore{
			ObjectMeta: metav1.ObjectMeta{Name: "ds-124"},
			Spec:       inventoryv1alpha1.OpenNebulaDatastoreSpec{Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{OpenNebulaDatastoreID: ptr.To(124)}},
			Status: inventoryv1alpha1.OpenNebulaDatastoreStatus{
				ID:      ptr.To(124),
				Backend: "ceph-rbd",
				OpenNebula: inventoryv1alpha1.OpenNebulaDatastoreOpenNebulaStatus{
					CompatibleSystemDatastores: []int{104, 123},
				},
			},
		},
	)
	webhook := NewLastNodePreferenceWebhook(driver)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "postgres-1", Namespace: "default"},
		Spec: corev1.PodSpec{
			Affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
					MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "region", Operator: corev1.NodeSelectorOpIn, Values: []string{"west"}}},
				}}},
			}},
			Volumes: []corev1.Volume{
				{Name: "data-a", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc1.Name}}},
				{Name: "data-b", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc2.Name}}},
			},
		},
	}
	patch, warnings, err := webhook.buildPatch(context.Background(), pod)
	require.NoError(t, err)
	assert.Empty(t, warnings)
	patched := applyWebhookPatch(t, pod, patch)
	assert.Equal(t, "104", patched.Annotations[annotationSystemDSAffinity])
	assertWebhookNodeEligibility(t, patched, "node-west-104", map[string]string{"region": "west", topologySystemDSLabel: "104"}, true)
	assertWebhookNodeEligibility(t, patched, "node-west-100", map[string]string{"region": "west", topologySystemDSLabel: "100"}, false)
	assertWebhookNodeEligibility(t, patched, "node-west-123", map[string]string{"region": "west", topologySystemDSLabel: "123"}, false)
	assertWebhookNodeEligibility(t, patched, "node-east-104", map[string]string{"region": "east", topologySystemDSLabel: "104"}, false)
}

func TestLastNodePreferenceWebhookRejectsDisjointSystemDatastoreAffinity(t *testing.T) {
	pv1, pvc1 := newBoundWebhookPVAndPVC("vol-1", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
		annotationDatastoreID: "111",
	})
	pv2, pvc2 := newBoundWebhookPVAndPVC("vol-2", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
		annotationDatastoreID: "124",
	})
	pvc1.Spec.VolumeName = pv1.Name
	pvc2.Spec.VolumeName = pv2.Name
	driver := newWebhookTestDriver(pv1, pvc1, pv2, pvc2)
	driver.kubeRuntime.inventoryClient = newInventoryFakeClient(t,
		&inventoryv1alpha1.OpenNebulaDatastore{
			ObjectMeta: metav1.ObjectMeta{Name: "ds-111"},
			Spec:       inventoryv1alpha1.OpenNebulaDatastoreSpec{Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{OpenNebulaDatastoreID: ptr.To(111)}},
			Status: inventoryv1alpha1.OpenNebulaDatastoreStatus{
				ID:      ptr.To(111),
				Backend: "local",
				OpenNebula: inventoryv1alpha1.OpenNebulaDatastoreOpenNebulaStatus{
					CompatibleSystemDatastores: []int{100},
				},
			},
		},
		&inventoryv1alpha1.OpenNebulaDatastore{
			ObjectMeta: metav1.ObjectMeta{Name: "ds-124"},
			Spec:       inventoryv1alpha1.OpenNebulaDatastoreSpec{Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{OpenNebulaDatastoreID: ptr.To(124)}},
			Status: inventoryv1alpha1.OpenNebulaDatastoreStatus{
				ID:      ptr.To(124),
				Backend: "ceph-rbd",
				OpenNebula: inventoryv1alpha1.OpenNebulaDatastoreOpenNebulaStatus{
					CompatibleSystemDatastores: []int{123},
				},
			},
		},
	)
	webhook := NewLastNodePreferenceWebhook(driver)

	patch, _, err := webhook.buildPatch(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "postgres-1", Namespace: "default"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{
				{Name: "data-a", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc1.Name}}},
				{Name: "data-b", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc2.Name}}},
			},
		},
	})
	require.Error(t, err)
	assert.Empty(t, patch)
}

func TestAdmissionWebhookSharedVolumeSkipsAffinitySilently(t *testing.T) {
	for _, handle := range []string{"cephfs:shared", "legacy"} {
		pv, pvc := newBoundWebhookPVAndPVC("shared", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}, nil)
		pv.Spec.CSI.VolumeHandle = handle
		if handle == "legacy" {
			pv.Annotations[annotationBackend] = "CephFS"
		}
		d := newWebhookTestDriver(pv, pvc)
		d.kubeRuntime.inventoryClient = newInventoryFakeClient(t)
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: pvc.Namespace}}
		pod.Spec.Volumes = []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name}}}}
		patch, warnings, err := NewLastNodePreferenceWebhook(d).buildPatch(t.Context(), pod)
		require.NoError(t, err)
		require.Empty(t, patch)
		require.Empty(t, warnings)
	}
}
