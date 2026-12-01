package driver

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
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

func TestLastNodePreferenceWebhookInjectsSoftAffinity(t *testing.T) {
	pv, pvc := newBoundWebhookPVAndPVC("vol-1", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pv.Annotations[annotationLastAttachedNode] = "node-a"
	pvc.Spec.VolumeName = pv.Name
	node := newReadyNode("node-a", true)
	node.Labels = map[string]string{corev1.LabelHostname: "host-a"}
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
	assert.Empty(t, warnings)
	require.NotEmpty(t, patch)

	raw, err := json.Marshal(patch)
	require.NoError(t, err)
	assert.Contains(t, string(raw), jsonPointerEscape(annotationRequiredNodeInjected))
	assert.Contains(t, string(raw), jsonPointerEscape(annotationPlacementSource))
	assert.Contains(t, string(raw), jsonPointerEscape(annotationPlacementDecision))
	assert.Contains(t, string(raw), "requiredDuringSchedulingIgnoredDuringExecution")
	assert.Contains(t, string(raw), "metadata.name")
	assert.Contains(t, string(raw), "node-a")
	assert.NotContains(t, string(raw), "preferredDuringSchedulingIgnoredDuringExecution")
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
	require.NotEmpty(t, warnings)
	assert.Contains(t, warnings[len(warnings)-1], "historical ownership required-node was ignored")
	require.NotEmpty(t, patch)

	raw, err := json.Marshal(patch)
	require.NoError(t, err)
	assert.Contains(t, string(raw), jsonPointerEscape(annotationSystemDSInjected))
	assert.Contains(t, string(raw), topologySystemDSLabel)
	assert.NotContains(t, string(raw), jsonPointerEscape(annotationRequiredNodeInjected))
	assert.NotContains(t, string(raw), hostLabel("a"))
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
	assert.Contains(t, warnings[len(warnings)-1], "historical ownership required-node was ignored")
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
	assert.Empty(t, warnings)
	require.NotEmpty(t, patch)

	raw, err := json.Marshal(patch)
	require.NoError(t, err)
	assert.Contains(t, string(raw), "requiredDuringSchedulingIgnoredDuringExecution")
	assert.Contains(t, string(raw), "metadata.name")
	assert.Contains(t, string(raw), "node-a")
	assert.NotContains(t, string(raw), "preferredDuringSchedulingIgnoredDuringExecution")
}

func TestLastNodePreferenceWebhookInjectsHardAffinityForProtectedStickyVolume(t *testing.T) {
	pv, pvc := newBoundWebhookPVAndPVC("vol-1", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pvc.Spec.VolumeName = pv.Name
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{corev1.LabelHostname: "host-a"}}}
	driver := newWebhookTestDriver(pv, pvc, node)
	require.NoError(t, driver.stickyAttachments.StartGrace(StickyAttachmentState{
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

	patch, warnings, err := webhook.buildPatch(context.Background(), &corev1.Pod{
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
	})
	require.NoError(t, err)
	assert.Empty(t, warnings)
	require.NotEmpty(t, patch)

	raw, err := json.Marshal(patch)
	require.NoError(t, err)
	assert.Contains(t, string(raw), "requiredDuringSchedulingIgnoredDuringExecution")
	assert.Contains(t, string(raw), "metadata.name")
	assert.Contains(t, string(raw), "node-a")
	assert.NotContains(t, string(raw), "preferredDuringSchedulingIgnoredDuringExecution")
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
	driver := newWebhookTestDriver(pv1, pvc1, pv2, pvc2)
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
	assert.Contains(t, warnings[len(warnings)-1], "conflicting local RWO volumes require different manual or protected nodes")
}

func TestLastNodePreferenceWebhookHonorsOptOut(t *testing.T) {
	pv, pvc := newBoundWebhookPVAndPVC("vol-1", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pv.Annotations[annotationLastAttachedNode] = "node-a"
	pvc.Spec.VolumeName = pv.Name
	node := newReadyNode("node-a", true)
	node.Labels = map[string]string{corev1.LabelHostname: hostLabel("a")}
	driver := newWebhookTestDriver(pv, pvc, node)
	webhook := NewLastNodePreferenceWebhook(driver)

	patch, warnings, err := webhook.buildPatch(context.Background(), &corev1.Pod{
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
	})
	require.NoError(t, err)
	require.NotEmpty(t, patch)
	assert.Empty(t, warnings)

	raw, err := json.Marshal(patch)
	require.NoError(t, err)
	assert.Contains(t, string(raw), jsonPointerEscape(annotationRequiredNodeInjected))
	assert.Contains(t, string(raw), "requiredDuringSchedulingIgnoredDuringExecution")
	assert.Contains(t, string(raw), "metadata.name")
	assert.Contains(t, string(raw), "node-a")
	assert.NotContains(t, string(raw), "preferredDuringSchedulingIgnoredDuringExecution")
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
	assert.Empty(t, warnings)
	raw, err := json.Marshal(patch)
	require.NoError(t, err)
	assert.Contains(t, string(raw), jsonPointerEscape(annotationRequiredNodeInjected))
	assert.Contains(t, string(raw), jsonPointerEscape(annotationPlacementSource))
	assert.Contains(t, string(raw), jsonPointerEscape(annotationPlacementDecision))
	assert.Contains(t, string(raw), `"required"`)
	assert.Contains(t, string(raw), "metadata.name")
	assert.Contains(t, string(raw), "node-b")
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
	require.NoError(t, driver.stickyAttachments.StartGrace(StickyAttachmentState{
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

	patch, warnings, err := webhook.buildPatch(context.Background(), &corev1.Pod{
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
	})
	require.NoError(t, err)
	assert.Empty(t, warnings)
	raw, err := json.Marshal(patch)
	require.NoError(t, err)
	assert.Contains(t, string(raw), jsonPointerEscape(annotationPreferredNodeInjected))
	assert.Contains(t, string(raw), hostLabel("b"))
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
	require.Error(t, err)
	assert.Empty(t, patch)
	assert.Empty(t, warnings)
	assert.Contains(t, err.Error(), "node-missing")
}

func TestLastNodePreferenceWebhookSkipsTombstonedHistoricalLastAttachedNode(t *testing.T) {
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
	assert.Empty(t, warnings)
	raw, err := json.Marshal(patch)
	require.NoError(t, err)
	assert.Contains(t, string(raw), jsonPointerEscape(annotationRequiredNodeInjected))
	assert.Contains(t, string(raw), "requiredDuringSchedulingIgnoredDuringExecution")
	assert.NotContains(t, string(raw), "preferredDuringSchedulingIgnoredDuringExecution")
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
	assert.NotEmpty(t, warnings)
	raw, err := json.Marshal(patch)
	require.NoError(t, err)
	assert.Contains(t, string(raw), jsonPointerEscape(annotationRequiredNodeInjected))
	assert.Contains(t, string(raw), "requiredDuringSchedulingIgnoredDuringExecution")
	assert.Contains(t, string(raw), "metadata.name")
	assert.Contains(t, string(raw), "node-a")
	assert.NotContains(t, string(raw), "preferredDuringSchedulingIgnoredDuringExecution")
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

	patch, warnings, err := webhook.buildPatch(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "postgres-1", Namespace: "default"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name:         "data",
				VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name}},
			}},
		},
	})
	require.NoError(t, err)
	assert.Empty(t, warnings)
	require.NotEmpty(t, patch)

	raw, err := json.Marshal(patch)
	require.NoError(t, err)
	assert.Contains(t, string(raw), jsonPointerEscape(annotationSystemDSAffinity))
	assert.Contains(t, string(raw), jsonPointerEscape(annotationSystemDSInjected))
	assert.Contains(t, string(raw), topologySystemDSLabel)
	assert.Contains(t, string(raw), "100")
	assert.Contains(t, string(raw), "104")
	assert.Contains(t, string(raw), "requiredDuringSchedulingIgnoredDuringExecution")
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
			driver.kubeRuntime.inventoryClient = newInventoryFakeClient(t, topologyRecord("ds-111", 111, 111, 104))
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
			annotations := map[string]any{}
			for _, operation := range patch {
				annotations[operation.Path] = operation.Value
			}
			require.Equal(t, "104", annotations["/metadata/annotations/"+jsonPointerEscape(annotationSystemDSAffinity)])
			require.Equal(t, "node-a", annotations["/metadata/annotations/"+jsonPointerEscape(annotationRequiredNodeInjected)])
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
			driver.kubeRuntime.inventoryClient = newInventoryFakeClient(t, topologyRecord("ds-111", 111, 111, 104))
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
			annotations := map[string]any{}
			for _, operation := range patch {
				annotations[operation.Path] = operation.Value
			}
			require.Equal(t, "104", annotations["/metadata/annotations/"+jsonPointerEscape(annotationSystemDSAffinity)])
			require.Equal(t, "node-before", annotations["/metadata/annotations/"+jsonPointerEscape(annotationRequiredNodeInjected)])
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
			node.Labels = map[string]string{topologySystemDSLabel: tc.nodeDatastore, "region": "east"}
			if tc.sharedHostname {
				node.Labels[corev1.LabelHostname] = "shared-host"
			}
			other := node.DeepCopy()
			other.Name = "other-node"
			driver := newWebhookTestDriver(first, claim1, second, claim2, node, other)
			driver.kubeRuntime.inventoryClient = newInventoryFakeClient(t, topologyRecord("ds-111", 111, 111, 104, 105), topologyRecord("ds-112", 112, 112, 105))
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
							{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "region", Operator: corev1.NodeSelectorOpExists}}},
							{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "region", Operator: corev1.NodeSelectorOpIn, Values: []string{"east"}}}},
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
			var affinity corev1.Affinity
			for _, operation := range patch {
				if operation.Path == "/spec/affinity" {
					affinity = operation.Value.(corev1.Affinity)
				}
			}
			require.NotNil(t, affinity.NodeAffinity)
			terms := affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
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
			pod.Spec.Affinity = &affinity
			allowed, _ := podAllowsNodeTarget(pod, other)
			require.False(t, allowed)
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

	patch, warnings, err := webhook.buildPatch(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "postgres-1", Namespace: "default"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{
				{Name: "data-a", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc1.Name}}},
				{Name: "data-b", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc2.Name}}},
			},
		},
	})
	require.NoError(t, err)
	assert.Empty(t, warnings)
	raw, err := json.Marshal(patch)
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"104"`)
	assert.NotContains(t, string(raw), `"100"`)
	assert.NotContains(t, string(raw), `"123"`)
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
