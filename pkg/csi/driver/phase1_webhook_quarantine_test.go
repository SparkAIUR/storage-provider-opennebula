package driver

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/stretchr/testify/require"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

func phase1Pod(claims ...string) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "pod"}}
	for _, claim := range claims {
		pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{Name: claim, VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim},
		}})
	}
	return pod
}

func TestPhase1WebhookAdmissionIsReadOnly(t *testing.T) {
	for _, tc := range []struct {
		name   string
		dryRun *bool
		reject bool
	}{
		{"normal", nil, false},
		{"dry-run", ptr.To(true), false},
		{"rejected", ptr.To(false), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pv, pvc := newBoundWebhookPVAndPVC("history", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
			pv.Annotations[annotationLastAttachedNode] = "node-a"
			if tc.reject {
				pvc.Annotations[annotationRequiredNode] = "missing"
			}
			driver := newWebhookTestDriver(pv, pvc, newReadyNode("node-a", true))
			raw, err := json.Marshal(phase1Pod(pvc.Name))
			require.NoError(t, err)
			body, err := json.Marshal(admissionv1.AdmissionReview{Request: &admissionv1.AdmissionRequest{
				UID: "admission", Kind: metav1.GroupVersionKind{Kind: "Pod"}, Operation: admissionv1.Create,
				Object: runtime.RawExtension{Raw: raw}, DryRun: tc.dryRun,
			}})
			require.NoError(t, err)
			rw := httptest.NewRecorder()
			NewLastNodePreferenceWebhook(driver).ServeHTTP(rw, httptest.NewRequest(http.MethodPost, lastNodePreferenceWebhookPath, bytes.NewReader(body)))
			require.Equal(t, http.StatusOK, rw.Code)
			var result admissionv1.AdmissionReview
			require.NoError(t, json.Unmarshal(rw.Body.Bytes(), &result))
			require.NotNil(t, result.Response)
			require.Equal(t, !tc.reject, result.Response.Allowed)
			if tc.reject {
				require.Contains(t, result.Response.Result.Message, "missing")
			} else {
				require.NotEmpty(t, result.Response.Patch)
			}
			for _, action := range driver.kubeRuntime.client.(*fake.Clientset).Actions() {
				require.Contains(t, []string{"get", "list"}, action.GetVerb(), "unexpected %s of %s", action.GetVerb(), action.GetResource())
			}
			require.Empty(t, driver.volumeHistory.Snapshot())
		})
	}
}

func TestPhase1WebhookAggregatesSameNodeSources(t *testing.T) {
	for _, required := range []bool{false, true} {
		source := placementSourcePVCPreferredNode
		target := annotationPreferredNode
		decision := placementDecisionPreferred
		if required {
			source, target, decision = placementSourcePVCRequiredNode, annotationRequiredNode, placementDecisionRequired
		}
		t.Run(decision, func(t *testing.T) {
			modes := []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
			pv1, pvc1 := newBoundWebhookPVAndPVC("manual", modes, map[string]string{target: "node-a"})
			pv2, pvc2 := newBoundWebhookPVAndPVC("automatic", modes, nil)
			pv2.Annotations[annotationLastAttachedNode] = "node-a"
			driver := newWebhookTestDriver(pv1, pvc1, pv2, pvc2, newReadyNode("node-a", true))
			driver.PluginConfig.OverrideVal(config.LastNodePreferenceEnabledVar, false)
			automatic := protectionSourceHistoricalOwnership
			if required {
				driver.maintenanceMode = NewMaintenanceModeManager(driver, "default")
				driver.maintenanceMode.setState(true, true, false)
				automatic = protectionSourceExplicitMaintenance
			}
			webhook := NewLastNodePreferenceWebhook(driver)
			for _, pod := range []*corev1.Pod{phase1Pod(pvc1.Name, pvc2.Name), phase1Pod(pvc2.Name, pvc1.Name)} {
				pod.Annotations = map[string]string{annotationLastNodePref: lastNodePreferenceDisabledValue}
				patch, _, err := webhook.buildPatch(context.Background(), pod)
				require.NoError(t, err)
				require.NotEmpty(t, patch)
				patched := applyWebhookPatch(t, pod, patch)
				require.Equal(t, decision, patched.Annotations[annotationPlacementDecision])
				require.Equal(t, automatic+","+source, patched.Annotations[annotationPlacementSource])
			}
		})
	}
}

func TestPhase1QuarantineRecomputesFailureOnConflict(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	rt := &KubeRuntime{client: client, enabled: true}
	manager := NewVolumeQuarantineManager(rt, "default")
	failure := VolumeQuarantineState{VolumeID: "vol", Reason: "drift"}
	first, active, err := manager.MarkFailure(ctx, failure, 3, time.Hour)
	require.NoError(t, err)
	require.False(t, active)
	second := first
	second.FailureCount++
	second.LastObservedAt = time.Now().UTC()
	injectQuarantineConflict(t, client, second)

	third, active, err := manager.MarkFailure(ctx, failure, 3, time.Hour)
	require.NoError(t, err)
	require.Equal(t, 3, third.FailureCount)
	require.True(t, active)
	require.Equal(t, first.FirstObservedAt, third.FirstObservedAt)
	fresh := NewVolumeQuarantineManager(rt, "default")
	require.NoError(t, fresh.LoadFromConfigMap(ctx))
	require.Equal(t, third, fresh.Snapshot()["vol"])
}

func injectQuarantineConflict(t *testing.T, client *fake.Clientset, concurrent VolumeQuarantineState) {
	t.Helper()
	payload, err := json.Marshal(concurrent)
	require.NoError(t, err)
	injected := false
	client.PrependReactor("*", "configmaps", func(a ktesting.Action) (bool, runtime.Object, error) {
		if injected || (a.GetVerb() != "update" && a.GetVerb() != "patch") {
			return false, nil, nil
		}
		injected = true
		obj, err := client.Tracker().Get(a.GetResource(), "default", volumeQuarantineStateConfigMapName)
		require.NoError(t, err)
		cm := obj.(*corev1.ConfigMap)
		cm.Data[concurrent.VolumeID] = string(payload)
		require.NoError(t, client.Tracker().Update(a.GetResource(), cm, "default"))
		return true, nil, apierrors.NewConflict(corev1.Resource("configmaps"), cm.Name, nil)
	})
	t.Cleanup(func() { require.True(t, injected) })
}

func TestPhase1QuarantineClearIfCurrent(t *testing.T) {
	ctx := context.Background()
	expired := VolumeQuarantineState{
		VolumeID: "vol", Reason: "drift", FailureCount: 1, OwnerVMIDs: []int{7},
		FirstObservedAt: time.Now().UTC().Add(-2 * time.Hour),
		LastObservedAt:  time.Now().UTC().Add(-2 * time.Hour),
		ExpiresAt:       time.Now().UTC().Add(-time.Hour),
	}
	for _, scenario := range []string{"expired", "renewed-before-read", "renewed-during-write", "memory-only"} {
		t.Run(scenario, func(t *testing.T) {
			client := fake.NewSimpleClientset()
			rt := &KubeRuntime{client: client, enabled: scenario != "memory-only"}
			manager := NewVolumeQuarantineManager(rt, "default")
			require.NoError(t, manager.Set(ctx, "vol", expired))
			observed := manager.Snapshot()["vol"]
			var renewed VolumeQuarantineState
			switch scenario {
			case "renewed-before-read", "memory-only":
				var err error
				renewed, _, err = manager.MarkFailure(ctx, VolumeQuarantineState{VolumeID: "vol", Reason: "drift"}, 1, time.Hour)
				require.NoError(t, err)
			case "renewed-during-write":
				renewed = expired
				renewed.FailureCount++
				renewed.LastObservedAt = time.Now().UTC()
				renewed.ExpiresAt = renewed.LastObservedAt.Add(time.Hour)
				injectQuarantineConflict(t, client, renewed)
			}
			require.NoError(t, manager.clearIfCurrent(ctx, "vol", observed))
			if scenario == "expired" {
				require.Empty(t, manager.Snapshot())
				cm, err := manager.GetConfigMap(ctx)
				require.NoError(t, err)
				require.NotContains(t, cm.Data, "vol")
				return
			}
			if scenario == "renewed-during-write" {
				require.NoError(t, manager.RefreshEntry(ctx, "vol"))
			}
			require.Equal(t, renewed, manager.Snapshot()["vol"])
			if rt.enabled {
				fresh := NewVolumeQuarantineManager(rt, "default")
				require.NoError(t, fresh.LoadFromConfigMap(ctx))
				require.Equal(t, renewed, fresh.Snapshot()["vol"])
			}
		})
	}
}

func TestPhase1WebhookHistoricalOwnerCannotRelaxExplicitRequirement(t *testing.T) {
	explicit := podNodePlacementDecision{Required: true, Source: placementSourcePVRequiredNode, TargetNode: "node-a"}
	historical := podNodePlacementDecision{Required: true, Source: protectionSourceHistoricalOwnership, TargetNode: "node-a"}
	preferred := podNodePlacementDecision{Source: placementSourcePVCPreferredNode, TargetNode: "node-a"}
	for _, candidates := range [][]podNodePlacementDecision{
		{explicit, historical, preferred},
		{preferred, historical, explicit, explicit},
	} {
		got := aggregateNodePlacement(candidates)
		require.True(t, got.Required)
		require.Equal(t, explicit.Source, got.Source)
		require.Equal(t, []string{historical.Source, explicit.Source, preferred.Source}, got.Sources)
	}
}

func TestQuarantineVerification(t *testing.T) {
	for _, healthy := range []bool{false, true} {
		t.Run(fmt.Sprintf("healthy=%v", healthy), func(t *testing.T) {
			ctx := t.Context()
			rt := &KubeRuntime{enabled: true, client: fake.NewSimpleClientset()}
			volume := NewVolumeQuarantineManager(rt, "default")
			host := NewHostArtifactQuarantineManager(rt, "default")
			v, _, err := volume.MarkFailure(ctx, VolumeQuarantineState{VolumeID: "vol", RequestedNode: "node", Reason: metadataDriftReason}, 1, time.Hour)
			require.NoError(t, err)
			h, _, err := host.MarkFailure(ctx, HostArtifactQuarantineState{VolumeID: "vol", NodeName: "node", Key: "vm-11.disk-2", ImageID: 7, VMID: 11, DiskID: 2}, 1, time.Hour)
			require.NoError(t, err)
			volumeCalls, hostCalls := 0, 0
			volume.verifier = func(_ context.Context, got VolumeQuarantineState) bool {
				volumeCalls++
				require.Equal(t, v, got)
				return healthy
			}
			host.verifier = func(_ context.Context, got HostArtifactQuarantineState) bool {
				hostCalls++
				require.Equal(t, h, got)
				return healthy
			}
			for range 2 {
				require.NoError(t, volume.RefreshEntry(ctx, "vol"))
				_, active := volume.GetActive("vol", time.Now())
				require.Equal(t, !healthy, active)
				require.NoError(t, host.RefreshVolume(ctx, "vol"))
				require.Equal(t, !healthy, len(host.Snapshot()) != 0)
				_, active = host.GetActive(h.Key, time.Now())
				require.Equal(t, !healthy, active)
			}
			require.Equal(t, 1, volumeCalls)
			require.Equal(t, 1, hostCalls)
			for _, name := range []string{hostArtifactStateConfigMapName, volumeQuarantineStateConfigMapName} {
				cm, err := rt.GetConfigMap(ctx, "default", name)
				require.NoError(t, err)
				require.Equal(t, healthy, len(cm.Data) == 0)
			}
		})
	}
}

func TestQuarantineVerificationPreservesRenewal(t *testing.T) {
	ctx := t.Context()
	client := fake.NewSimpleClientset()
	m := NewVolumeQuarantineManager(&KubeRuntime{enabled: true, client: client}, "default")
	initial, _, err := m.MarkFailure(ctx, VolumeQuarantineState{VolumeID: "vol", RequestedNode: "node", Reason: metadataDriftReason}, 1, time.Hour)
	require.NoError(t, err)
	renewed := initial
	renewed.FailureCount++
	injectQuarantineConflict(t, client, renewed)
	m.verifier = func(context.Context, VolumeQuarantineState) bool { return true }
	_, active := m.GetActive("vol", time.Now())
	require.True(t, active)
	require.NoError(t, m.LoadFromConfigMap(ctx))
	require.Equal(t, renewed, m.Snapshot()["vol"])
}

func TestQuarantineControllerRecovery(t *testing.T) {
	ctx := t.Context()
	provider, wire := nodeAttachmentProvider(t)
	t.Setenv(config.OpenNebulaRPCEndpointVar, wire.endpoint)
	t.Setenv(config.OpenNebulaCredentialsVar, "fixture:fixture")
	driver := newStickyTestDriver(t)
	server := NewControllerServer(driver, provider, nil)
	const volume = "volume-test"
	const node = "node-old"
	_, _, err := driver.volumeQuarantine.MarkFailure(ctx, VolumeQuarantineState{VolumeID: volume, RequestedNode: node, Reason: metadataDriftReason}, 1, time.Hour)
	require.NoError(t, err)
	_, active, err := server.activeVolumeQuarantine(ctx, volume)
	require.NoError(t, err)
	require.False(t, active)

	target := opennebula.HostArtifactAttachmentTarget{VolumeHandle: volume, VMID: 41, NodeName: node, ImageID: 7, DiskID: 2, Target: "vdb"}
	state := hostArtifactStateFromConflict(volume, &opennebula.HostArtifactConflictError{Target: target})
	_, _, err = driver.hostArtifactQuarantine.MarkFailure(ctx, state, 1, time.Hour)
	require.NoError(t, err)
	require.NoError(t, server.checkHostArtifactAttachTarget(ctx, newPublishReq(volume, node), &target))
	for _, name := range []string{hostArtifactStateConfigMapName, volumeQuarantineStateConfigMapName} {
		cm, err := driver.kubeRuntime.GetConfigMap(ctx, "default", name)
		require.NoError(t, err)
		require.Empty(t, cm.Data)
	}
	wire.mu.Lock()
	defer wire.mu.Unlock()
	require.Empty(t, wire.mutations)
}
