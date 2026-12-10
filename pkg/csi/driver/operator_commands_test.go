package driver

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"github.com/stretchr/testify/require"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	inventorycache "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/cache"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
	mount "k8s.io/mount-utils"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestValidationSummaryForCommandPrefersDisplaySummary(t *testing.T) {
	status := inventoryv1alpha1.OpenNebulaDatastoreStatus{
		LastValidationSummary: "R:12k W:8k p99:4ms",
		Validation: inventoryv1alpha1.OpenNebulaDatastoreValidationStatus{
			Phase:   inventoryv1alpha1.ValidationPhaseSucceeded,
			Message: "validation completed",
		},
	}
	if got := validationSummaryForCommand(status); got != "R:12k W:8k p99:4ms" {
		t.Fatalf("unexpected validation summary: %q", got)
	}
}

func TestBenchmarkSummaryForCommandPrefersDisplaySummary(t *testing.T) {
	status := inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{
		Phase:   inventoryv1alpha1.ValidationPhaseSucceeded,
		Message: "benchmark completed",
	}
	for _, summary := range []string{"R:- W:8k p99:0µs", "R:12k W:8k first-job read p99:4ms"} {
		status.Summary = summary
		if got := benchmarkSummaryForCommand(status); got != summary {
			t.Fatalf("unexpected benchmark summary: %q", got)
		}
	}
}

func TestInventoryBenchmarkDatastoreLookupRejectsConflictingRecords(t *testing.T) {
	ctx := context.Background()
	healthy := topologyRecord("ds-101", 101, 101)
	runtime := topologyRuntime(t, healthy)
	record, err := findDatastoreByID(ctx, runtime.inventoryClient, 101)
	require.NoError(t, err)
	require.Equal(t, healthy.Name, record.Name)
	for _, other := range []*inventoryv1alpha1.OpenNebulaDatastore{
		topologyRecord("duplicate", 101, 101),
		topologyRecord("repointed", 101, 0),
	} {
		runtime := topologyRuntime(t, healthy, other)
		_, err := findDatastoreByID(ctx, runtime.inventoryClient, 101)
		require.ErrorIs(t, err, inventorycache.ErrAmbiguousDatastoreAuthority)
	}
}

func TestInventoryValidationReportsLastStatusOnTimeout(t *testing.T) {
	for _, scenario := range []string{"poll deadline", "GET deadline", "missing job hold", "hold with cleanup pending", "terminal"} {
		t.Run(scenario, func(t *testing.T) {
			message := "StorageClass disks must use Immediate volume binding for new validation claims"
			displayPhase := "Running"
			held := scenario == "missing job hold" || scenario == "hold with cleanup pending"
			if held {
				message = "benchmark held: previously started Job is missing"
				displayPhase = "Held"
			}
			if scenario == "hold with cleanup pending" {
				message += "\nCleanup pending: benchmark PVC attribution is unverified"
			}
			scheme := kruntime.NewScheme()
			require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
			gets := 0
			client := ctrlfake.NewClientBuilder().WithScheme(scheme).WithObjects(topologyRecord("ds-101", 101, 101)).
				WithInterceptorFuncs(interceptor.Funcs{
					Get: func(ctx context.Context, c ctrlclient.WithWatch, key ctrlclient.ObjectKey, obj ctrlclient.Object, opts ...ctrlclient.GetOption) error {
						if err := c.Get(ctx, key, obj, opts...); err != nil {
							return err
						}
						run := obj.(*inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun)
						gets++
						if gets == 2 {
							return fmt.Errorf("private API request details: %w", context.DeadlineExceeded)
						}
						run.Status.Phase = inventoryv1alpha1.ValidationPhaseRunning
						if scenario == "terminal" {
							run.Status.Phase = inventoryv1alpha1.ValidationPhaseFailed
						}
						run.Status.DatastoreID = ptr.To(101)
						run.Status.Message = message
						run.Status.FailureLog = "private fio output"
						return nil
					},
				}).Build()
			timeout := 10 * time.Second
			if scenario == "poll deadline" || held {
				timeout = 50 * time.Millisecond
			}
			var out bytes.Buffer
			err := runInventoryValidation(context.Background(), client, InventoryValidateOptions{DatastoreID: 101, StorageClass: "disks", Timeout: timeout}, &out)
			if scenario == "terminal" {
				require.NoError(t, err)
				var result inventoryValidateResult
				require.NoError(t, json.Unmarshal(out.Bytes(), &result))
				require.Equal(t, inventoryv1alpha1.ValidationPhaseFailed, result.Phase)
				require.Equal(t, message, result.Message)
				require.NotContains(t, out.String(), "private fio output")
				return
			}
			if scenario == "GET deadline" {
				require.Equal(t, 2, gets)
			} else {
				require.Equal(t, 1, gets)
			}
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.ErrorContains(t, err, "on datastore 101")
			require.ErrorContains(t, err, fmt.Sprintf("last phase %q", displayPhase))
			require.ErrorContains(t, err, fmt.Sprintf("message %q", message))
			require.NotContains(t, err.Error(), "private")
			require.Empty(t, out.String())
		})
	}
}

func TestFlattenStorageClassDetails(t *testing.T) {
	datastores := []inventoryv1alpha1.OpenNebulaDatastore{
		{
			Status: inventoryv1alpha1.OpenNebulaDatastoreStatus{
				StorageClassDetails: []inventoryv1alpha1.StorageClassDetail{{
					Name:              "opennebula-local",
					VolumeBindingMode: string(storagev1.VolumeBindingImmediate),
					Warnings:          []string{"local datastore uses Immediate binding"},
				}},
			},
		},
	}
	classes := []storagev1.StorageClass{{ObjectMeta: metav1.ObjectMeta{Name: "opennebula-local"}}}
	flattened := flattenStorageClassDetails(datastores, classes)
	if len(flattened) != 1 {
		t.Fatalf("expected 1 flattened storage class detail, got %d", len(flattened))
	}
	if len(flattened[0].Warnings) != 1 {
		t.Fatalf("expected warnings to be preserved, got %#v", flattened[0].Warnings)
	}
}

func TestSupportBundleConfigIncludesInventorySettings(t *testing.T) {
	cfg := config.LoadConfiguration()
	cfg.OverrideVal(config.InventoryControllerEnabledVar, true)
	cfg.OverrideVal(config.InventoryDatastoreAuthorityModeVar, "strict")
	cfg.OverrideVal(config.PreflightLocalImmediateBindingPolicyVar, "warn")
	cfg.OverrideVal(config.LocalDeviceRecoveryEnabledVar, true)
	cfg.OverrideVal(config.LocalDeviceRecoveryMinAttemptsVar, 3)
	cfg.OverrideVal(config.HostArtifactQuarantineEnabledVar, true)
	cfg.OverrideVal(config.HostArtifactQuarantineFailureThresholdVar, 1)

	bundleCfg := supportBundleConfig(cfg)
	if enabled, ok := bundleCfg["inventoryControllerEnabled"].(bool); !ok || !enabled {
		t.Fatalf("expected inventory controller enabled in support bundle config, got %#v", bundleCfg["inventoryControllerEnabled"])
	}
	if bundleCfg["inventoryAuthorityMode"] != "strict" {
		t.Fatalf("unexpected authority mode: %#v", bundleCfg["inventoryAuthorityMode"])
	}
	if enabled, ok := bundleCfg["localDeviceRecoveryEnabled"].(bool); !ok || !enabled {
		t.Fatalf("expected local device recovery enabled in support bundle config, got %#v", bundleCfg["localDeviceRecoveryEnabled"])
	}
	if bundleCfg["localDeviceRecoveryMinAttempts"] != 3 {
		t.Fatalf("unexpected local device recovery min attempts: %#v", bundleCfg["localDeviceRecoveryMinAttempts"])
	}
	if enabled, ok := bundleCfg["hostArtifactQuarantineEnabled"].(bool); !ok || !enabled {
		t.Fatalf("expected host artifact quarantine enabled in support bundle config, got %#v", bundleCfg["hostArtifactQuarantineEnabled"])
	}
	if bundleCfg["hostArtifactQuarantineFailureThreshold"] != 1 {
		t.Fatalf("unexpected host artifact quarantine threshold: %#v", bundleCfg["hostArtifactQuarantineFailureThreshold"])
	}
}

func TestSupportBundleLocalRWOSnapshotMarksBootstrappedHistory(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-support-bootstrap", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pv.Annotations[annotationLastAttachedNode] = "node-old"
	client := fake.NewSimpleClientset(pv, pvc, newReadyNode("node-old", true))
	cfg := config.LoadConfiguration()

	history, _, _, _, _ := collectSupportBundleLocalRWOSnapshot(context.Background(), cfg, client, newInventoryFakeClient(t), []corev1.PersistentVolume{*pv}, &storagev1.VolumeAttachmentList{})
	record, ok := history["vol-support-bootstrap"]
	if !ok {
		t.Fatalf("expected bootstrapped support history for volume")
	}
	if !record.Bootstrapped {
		t.Fatalf("expected support history to be marked bootstrapped: %#v", record)
	}
	if record.EvidenceSource != volumeHistoryEvidenceSourceBootstrap {
		t.Fatalf("expected bootstrap evidence source, got %q", record.EvidenceSource)
	}
	if record.LastSuccessfulNodeName != "node-old" {
		t.Fatalf("expected last attached node to be preserved, got %q", record.LastSuccessfulNodeName)
	}
	if !record.LastSuccessfulPublishTime.IsZero() || !record.LastSuccessfulStageTime.IsZero() {
		t.Fatalf("support bootstrap must not fabricate successful publish/stage timestamps: %#v", record)
	}
}

func TestCollectVolumeHealthReportsFlagsLegacyLastAttachedNodeAnnotation(t *testing.T) {
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pv-legacy",
			Annotations: map[string]string{
				annotationLegacyLastAttachedNode: "node-old",
				annotationBackend:                "local",
			},
		},
		Spec: corev1.PersistentVolumeSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			ClaimRef: &corev1.ObjectReference{
				Namespace: "default",
				Name:      "pvc-legacy",
			},
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{
					Driver:       DefaultDriverName,
					VolumeHandle: "vol-legacy",
				},
			},
		},
	}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default",
			Name:      "pvc-legacy",
			Annotations: map[string]string{
				annotationLegacyLastAttachedNode: "node-old",
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{VolumeName: pv.Name},
	}
	kubeClient := fake.NewSimpleClientset(pv, pvc)
	cfg := config.LoadConfiguration()
	cfg.OverrideVal(config.OpenNebulaCredentialsVar, "")

	reports, err := collectVolumeHealthReports(context.Background(), kubeClient, newInventoryFakeClient(t), cfg, VolumeHealthOptions{VolumeID: "vol-legacy"})
	if err != nil {
		t.Fatalf("collectVolumeHealthReports returned error: %v", err)
	}
	if len(reports) != 1 {
		t.Fatalf("expected 1 report, got %d", len(reports))
	}
	if len(reports[0].AnnotationAudit) != 2 {
		t.Fatalf("expected PV and PVC legacy annotation audit findings, got %#v", reports[0].AnnotationAudit)
	}
	for _, finding := range reports[0].AnnotationAudit {
		if finding.CanonicalKey != annotationLastAttachedNode {
			t.Fatalf("expected canonical annotation key %q, got %#v", annotationLastAttachedNode, finding)
		}
	}
}

func TestCollectVolumeHealthReportsFlagsStaleLastAttachedNodeAnnotation(t *testing.T) {
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pv-stale-last",
			Annotations: map[string]string{
				annotationLastAttachedNode: "node-missing",
				annotationBackend:          "local",
			},
		},
		Spec: corev1.PersistentVolumeSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			ClaimRef: &corev1.ObjectReference{
				Namespace: "default",
				Name:      "pvc-stale-last",
			},
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{
					Driver:       DefaultDriverName,
					VolumeHandle: "vol-stale-last",
				},
			},
		},
	}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default",
			Name:      "pvc-stale-last",
		},
		Spec: corev1.PersistentVolumeClaimSpec{VolumeName: pv.Name},
	}
	kubeClient := fake.NewSimpleClientset(pv, pvc)
	cfg := config.LoadConfiguration()
	cfg.OverrideVal(config.OpenNebulaCredentialsVar, "")

	reports, err := collectVolumeHealthReports(context.Background(), kubeClient, newInventoryFakeClient(t), cfg, VolumeHealthOptions{VolumeID: "vol-stale-last"})
	if err != nil {
		t.Fatalf("collectVolumeHealthReports returned error: %v", err)
	}
	if len(reports) != 1 {
		t.Fatalf("expected 1 report, got %d", len(reports))
	}
	found := false
	for _, finding := range reports[0].AnnotationAudit {
		if finding.Key == annotationLastAttachedNode {
			found = true
			if !strings.Contains(finding.Message, "stale soft-placement hint") {
				t.Fatalf("expected stale soft-placement audit message, got %#v", finding)
			}
		}
	}
	if !found {
		t.Fatalf("expected stale last-attached-node audit finding, got %#v", reports[0].AnnotationAudit)
	}
}

func TestSupportBundleLocalRWOSnapshotIsReadOnly(t *testing.T) {
	for _, tc := range []struct {
		name                                string
		active, hasHistory, malformedDevice bool
	}{
		{name: "maintenance-active", active: true, hasHistory: true},
		{name: "maintenance-inactive", hasHistory: true},
		{name: "missing-history", active: true},
		{name: "bootstrap-with-protection-error", malformedDevice: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pv, pvc := newLocalPVAndPVC("volume-test", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
			pv.Annotations[annotationLastAttachedNode] = "node-old"
			node := newReadyNode("node-old", true)
			node.UID = "node-owned"
			state := StickyAttachmentState{VolumeID: "volume-test", NodeID: "node-old", Backend: "local", Reason: maintenanceStickyReason, StartedAt: time.Now().UTC(), ExpiresAt: time.Now().Add(time.Hour)}
			payload, err := json.Marshal(state)
			require.NoError(t, err)
			held := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: stickyAttachmentStateConfigMapName, Namespace: namespaceFromServiceAccount()}, Data: map[string]string{"volume-test": string(payload)}}
			maintenance := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: hotplugStateConfigMapName, Namespace: namespaceFromServiceAccount()}, Data: map[string]string{maintenanceModeKey: fmt.Sprint(tc.active), maintenanceReadyKey: "true"}}
			va := &storagev1.VolumeAttachment{
				ObjectMeta: metav1.ObjectMeta{Name: "fixture-va", UID: "fixture-va"},
				Spec: storagev1.VolumeAttachmentSpec{Attacher: DefaultDriverName, NodeName: node.Name,
					Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: &pv.Name}},
				Status: storagev1.VolumeAttachmentStatus{Attached: true},
			}
			objects := []kruntime.Object{pv, pvc, node, maintenance, va}
			if tc.malformedDevice {
				objects = append(objects, &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: localDeviceStateConfigMapName, Namespace: held.Namespace},
					Data:       map[string]string{localDeviceReportKey(node.Name, pv.Spec.CSI.VolumeHandle): `{"volumeID":`},
				})
			} else {
				objects = append(objects, held)
			}
			var persistedHistory string
			if tc.hasHistory {
				record := VolumeHistoryRecord{VolumeID: "volume-test", Version: stateObjectVersion, Backend: "local",
					LastSuccessfulNodeName: node.Name, LastSuccessfulPublishTime: time.Now().Add(-time.Hour).UTC(),
					EvidenceSource: volumeHistoryEvidenceSourceObserved}
				record.PendingReplacementAttach = &replacementAttachAttempt{
					Version: 2, Phase: replacementAttachDetached, ID: strings.Repeat("a", 64),
					Driver: DefaultDriverName, VolumeID: record.VolumeID, Node: node.Name,
					PVUID: string(pv.UID), PVCUID: string(pvc.UID), OriginalNodeUID: string(node.UID),
					ReplacementUID: "replacement-node", VMID: 42, ImageID: 7, OriginalVMID: 41,
					OriginalVMName: "retired-vm", HistoryGeneration: replacementHistoryGeneration(record),
					DetachCompletion: replacementDetachCompletion{VAName: "deleting-va", VAUID: "deleting-va-uid", DiskID: "2", Target: "vdb", Serial: "onecsi-7"},
				}
				data, err := json.Marshal(record)
				require.NoError(t, err)
				persistedHistory = string(data)
				objects = append(objects, &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: volumeHistoryStateConfigMapName, Namespace: held.Namespace},
					Data:       map[string]string{"volume-test": persistedHistory},
				})
			}
			client := fake.NewSimpleClientset(objects...)
			client.PrependReactor("*", "*", func(action ktesting.Action) (bool, kruntime.Object, error) {
				switch action.GetVerb() {
				case "get", "list":
					return false, nil, nil
				default:
					t.Errorf("diagnostic collection attempted %s %s", action.GetVerb(), action.GetResource().Resource)
					return true, nil, fmt.Errorf("diagnostics must be read-only")
				}
			})
			var imageReads, vmReads, unexpectedRPCs atomic.Int32
			_, wire := nodeAttachmentProvider(t, func(method string, _ context.Context) {
				switch method {
				case "one.imagepool.info", "one.image.info":
					imageReads.Add(1)
				case "one.vmpool.info", "one.vmpool.infoextended":
					vmReads.Add(1)
				default:
					unexpectedRPCs.Add(1)
				}
			})
			cfg := config.LoadConfiguration()
			cfg.OverrideVal(config.OpenNebulaRPCEndpointVar, wire.endpoint)
			cfg.OverrideVal(config.OpenNebulaCredentialsVar, "fixture:fixture")
			inventory := newInventoryFakeClient(t,
				&inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: node.Name}},
				&inventoryv1alpha1.OpenNebulaDatastore{ObjectMeta: metav1.ObjectMeta{Name: "image-datastore"},
					Status: inventoryv1alpha1.OpenNebulaDatastoreStatus{ID: ptr.To(1), Backend: "local"}},
			)
			var output bytes.Buffer
			require.NoError(t, writeSupportBundle(context.Background(), cfg, client, inventory, &output))
			var bundle SupportBundle
			require.NoError(t, json.Unmarshal(output.Bytes(), &bundle))
			require.Greater(t, imageReads.Load(), int32(0))
			require.Greater(t, vmReads.Load(), int32(0))
			require.Zero(t, unexpectedRPCs.Load())
			require.Len(t, bundle.VolumeHealth, 1)
			attachment := bundle.VolumeHealth[0].OpenNebulaAttachment
			require.NotNil(t, attachment)
			require.True(t, attachment.AttachedToRequestedNode)
			require.Equal(t, 41, attachment.RequestedNodeID)
			history, demand, protection := bundle.VolumeHistory, bundle.VolumeDemand, bundle.LastNodeProtection
			require.Equal(t, !tc.hasHistory, history["volume-test"].Bootstrapped)
			require.Equal(t, "node-old", history["volume-test"].LastSuccessfulNodeName)
			require.Contains(t, demand, "volume-test")
			if tc.malformedDevice {
				record := history["volume-test"]
				require.Equal(t, volumeHistoryEvidenceSourceBootstrap, record.EvidenceSource)
				require.True(t, record.LastSuccessfulPublishTime.IsZero())
				require.True(t, record.LastSuccessfulStageTime.IsZero())
				require.Nil(t, record.PendingReplacementAttach)
				require.False(t, protection["volume-test"].Protected)
				require.Equal(t, "evaluation_error", protection["volume-test"].Reason)
				require.Contains(t, protection["volume-test"].Message, "node device report is malformed")
				return
			}
			require.True(t, protection["volume-test"].Protected)
			require.Equal(t, "node-old", protection["volume-test"].RequiredNode)
			if tc.hasHistory {
				var exported struct {
					VolumeHistory      map[string]map[string]json.RawMessage
					LastNodeProtection map[string]struct{ History map[string]json.RawMessage }
				}
				require.NoError(t, json.Unmarshal(output.Bytes(), &exported))
				for _, fields := range []map[string]json.RawMessage{exported.VolumeHistory["volume-test"], exported.LastNodeProtection["volume-test"].History} {
					require.Contains(t, fields, "lastSuccessfulNodeName")
					require.NotContains(t, fields, "pendingReplacementAttach")
				}
				state, err := client.CoreV1().ConfigMaps(held.Namespace).Get(context.Background(), volumeHistoryStateConfigMapName, metav1.GetOptions{})
				require.NoError(t, err)
				require.Equal(t, persistedHistory, state.Data["volume-test"])
			}
			current, err := client.CoreV1().ConfigMaps(held.Namespace).Get(context.Background(), held.Name, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, held.Data, current.Data)
		})
	}
}

func TestSupportBundleProjectsLiveMaintenanceAttachmentWithoutWrites(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-live-diagnostics", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	node := newReadyNode("node-old", true)
	va := &storagev1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Name: "va-live", UID: "va-live-uid"}, Spec: storagev1.VolumeAttachmentSpec{Attacher: DefaultDriverName, NodeName: node.Name, Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: &pv.Name}}, Status: storagev1.VolumeAttachmentStatus{Attached: true}}
	maintenance := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: hotplugStateConfigMapName, Namespace: namespaceFromServiceAccount()}, Data: map[string]string{maintenanceModeKey: "true"}}
	secondPV, secondPVC := newLocalPVAndPVC("vol-diagnostics-second", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	secondPV.Annotations[annotationPreferredNode] = "invalid-explicit"
	secondPV.Annotations[annotationPreferredLastNode] = "legacy-node"
	legacy := newReadyNode("legacy-node", true)
	secondVA := va.DeepCopy()
	secondVA.Name = "va-second"
	secondVA.Spec.Source.PersistentVolumeName = &secondPV.Name
	client := fake.NewSimpleClientset(pv, pvc, secondPV, secondPVC, node, legacy, va, secondVA, maintenance)
	censuses := 0
	client.PrependReactor("list", "volumeattachments", func(ktesting.Action) (bool, kruntime.Object, error) {
		censuses++
		return false, nil, nil
	})
	client.PrependReactor("*", "*", func(action ktesting.Action) (bool, kruntime.Object, error) {
		if action.GetVerb() == "get" || action.GetVerb() == "list" {
			return false, nil, nil
		}
		t.Errorf("diagnostics attempted %s %s", action.GetVerb(), action.GetResource().Resource)
		return true, nil, fmt.Errorf("unexpected diagnostic write")
	})
	inventory := newInventoryFakeClient(t,
		&inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: node.Name}},
		&inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: legacy.Name}},
		&inventoryv1alpha1.OpenNebulaDatastore{
			ObjectMeta: metav1.ObjectMeta{Name: "image-datastore"},
			Status:     inventoryv1alpha1.OpenNebulaDatastoreStatus{ID: ptr.To(1), Backend: "local"},
		},
	)
	cfg := config.LoadConfiguration()
	cfg.OverrideVal(config.OpenNebulaCredentialsVar, "")
	var output bytes.Buffer
	require.NoError(t, writeSupportBundle(context.Background(), cfg, client, inventory, &output))
	var bundle SupportBundle
	require.NoError(t, json.Unmarshal(output.Bytes(), &bundle))
	require.Equal(t, 1, censuses)
	require.Len(t, bundle.VolumeDemand, 2)
	require.Len(t, bundle.VolumeAttachments, 2)
	require.Len(t, bundle.VolumeHealth, 2)
	for _, report := range bundle.VolumeHealth {
		require.Equal(t, node.Name, report.NodeName)
	}
	history, protection := bundle.VolumeHistory, bundle.LastNodeProtection
	require.Equal(t, node.Name, history["vol-diagnostics-second"].LastSuccessfulNodeName)
	require.Equal(t, node.Name, protection["vol-diagnostics-second"].RequiredNode)
	require.Equal(t, node.Name, history["vol-live-diagnostics"].LastSuccessfulNodeName)
	require.True(t, history["vol-live-diagnostics"].Bootstrapped)
	require.Equal(t, history["vol-live-diagnostics"], protection["vol-live-diagnostics"].History)
	require.Equal(t, history["vol-diagnostics-second"], protection["vol-diagnostics-second"].History)
	require.Equal(t, node.Name, protection["vol-live-diagnostics"].RequiredNode)
	require.True(t, protection["vol-live-diagnostics"].Protected)
	current, err := client.CoreV1().PersistentVolumes().Get(context.Background(), pv.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, pv.Annotations, current.Annotations)
}

func TestSupportBundleProjectsLiveMaintenanceAttachmentConflict(t *testing.T) {
	ctx := context.Background()
	const volume = "vol-conflicting-diagnostics"
	pv, pvc := newLocalPVAndPVC(volume, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	nodeA, nodeB := newReadyNode("node-a", true), newReadyNode("node-b", true)
	owned := &storagev1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: "owned", UID: "owned-uid"},
		Spec: storagev1.VolumeAttachmentSpec{
			Attacher: DefaultDriverName, NodeName: nodeA.Name,
			Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: &pv.Name},
		},
		Status: storagev1.VolumeAttachmentStatus{Attached: true},
	}
	foreign := owned.DeepCopy()
	foreign.Name, foreign.UID = "foreign", "foreign-uid"
	foreign.Spec.Attacher, foreign.Spec.NodeName = "foreign.example", nodeB.Name
	maintenance := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: hotplugStateConfigMapName, Namespace: namespaceFromServiceAccount()},
		Data:       map[string]string{maintenanceModeKey: "true"},
	}
	objects := []kruntime.Object{pv, pvc, nodeA, nodeB, owned, foreign, maintenance}
	inventory := newInventoryFakeClient(t,
		&inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: nodeA.Name}},
		&inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: nodeB.Name}},
		&inventoryv1alpha1.OpenNebulaDatastore{
			ObjectMeta: metav1.ObjectMeta{Name: "image-datastore"},
			Status:     inventoryv1alpha1.OpenNebulaDatastoreStatus{ID: ptr.To(1), Backend: "local"},
		},
	)
	live := newMaintenanceTestDriver(t, objects...)
	live.kubeRuntime.inventoryClient = inventory
	require.Equal(t, 1, live.maintenanceMode.prepare(ctx).Conflicts)
	prepared, err := live.kubeRuntime.client.CoreV1().PersistentVolumes().Get(ctx, pv.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Empty(t, prepared.Annotations[annotationLastAttachedNode])

	client := fake.NewSimpleClientset(objects...)
	cfg := config.LoadConfiguration()
	cfg.OverrideVal(config.OpenNebulaCredentialsVar, "")
	var output bytes.Buffer
	require.NoError(t, writeSupportBundle(ctx, cfg, client, inventory, &output))
	var bundle SupportBundle
	require.NoError(t, json.Unmarshal(output.Bytes(), &bundle))
	require.Len(t, bundle.VolumeAttachments, 2)
	require.Equal(t, prepared.Annotations[annotationLastAttachedNode], bundle.VolumeHistory[volume].LastSuccessfulNodeName)
	require.Empty(t, bundle.LastNodeProtection[volume].RequiredNode)
	censuses := 0
	for _, action := range client.Actions() {
		require.Contains(t, []string{"get", "list"}, action.GetVerb())
		if action.Matches("list", "volumeattachments") {
			censuses++
		}
	}
	require.Equal(t, 1, censuses)
}

func TestSupportBundleReturnsAttachmentListFailure(t *testing.T) {
	modes := []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
	pv, pvc := newLocalPVAndPVC("vol-active", modes, nil)
	pod := activePodForPVC("consumer", pvc.Name, "node-a")
	client := fake.NewSimpleClientset(pv, pvc, pod)
	attachmentLists := 0
	listErr := fmt.Errorf("VolumeAttachment census denied")
	client.PrependReactor("*", "*", func(action ktesting.Action) (bool, kruntime.Object, error) {
		switch action.GetVerb() {
		case "list", "get":
			if action.GetResource().Resource == "volumeattachments" {
				attachmentLists++
				return true, nil, listErr
			}
			return false, nil, nil
		default:
			t.Errorf("diagnostic collection attempted %s %s", action.GetVerb(), action.GetResource().Resource)
			return true, nil, fmt.Errorf("diagnostics must be read-only")
		}
	})
	cfg := config.LoadConfiguration()
	cfg.OverrideVal(config.OpenNebulaCredentialsVar, "")
	var output bytes.Buffer
	inventory := newInventoryFakeClient(t)
	require.ErrorIs(t, writeSupportBundle(context.Background(), cfg, client, inventory, &output), listErr)
	require.Empty(t, output.Bytes())
	require.Equal(t, 1, attachmentLists)
}

func TestSupportBundleLocalRWOSnapshotAvoidsQuadraticPVLists(t *testing.T) {
	modes := []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
	pv1, pvc1 := newLocalPVAndPVC("vol-idx-1", modes, nil)
	pv2, pvc2 := newLocalPVAndPVC("vol-idx-2", modes, nil)
	pv3, pvc3 := newLocalPVAndPVC("vol-idx-3", modes, nil)
	pv2.Name, pvc2.Name, pvc2.Spec.VolumeName = "pv-idx-2", "pvc-idx-2", "pv-idx-2"
	pv2.Spec.ClaimRef.Name = "pvc-idx-2"
	pv3.Name, pvc3.Name, pvc3.Spec.VolumeName = "pv-idx-3", "pvc-idx-3", "pv-idx-3"
	pv3.Spec.ClaimRef.Name = "pvc-idx-3"

	client := fake.NewSimpleClientset(pv1, pvc1, pv2, pvc2, pv3, pvc3)
	var pvListCalls atomic.Int32
	var pvGetCalls atomic.Int32
	client.PrependReactor("list", "persistentvolumes", func(ktesting.Action) (bool, kruntime.Object, error) {
		pvListCalls.Add(1)
		return false, nil, nil
	})
	client.PrependReactor("get", "persistentvolumes", func(ktesting.Action) (bool, kruntime.Object, error) {
		pvGetCalls.Add(1)
		return false, nil, nil
	})

	cfg := config.LoadConfiguration()
	cfg.OverrideVal(config.OpenNebulaCredentialsVar, "")
	inv := newInventoryFakeClient(t)
	var out bytes.Buffer
	require.NoError(t, writeSupportBundle(context.Background(), cfg, client, inv, &out))
	require.Equal(t, int32(1), pvListCalls.Load(), "expected single PV list across entire support bundle")
	require.Zero(t, pvGetCalls.Load(), "expected zero per-PV Get calls when using in-memory index")
}

func TestRunOperatorCommandModes(t *testing.T) {
	origKubeClients := preflightKubeClients
	origInvClient := inventoryClient
	origSessionRoot := localDiskSessionRootPath
	origSharedSessionRoot := sharedFilesystemSessionRootPath
	t.Cleanup(func() {
		preflightKubeClients = origKubeClients
		inventoryClient = origInvClient
		localDiskSessionRootPath = origSessionRoot
		sharedFilesystemSessionRootPath = origSharedSessionRoot
	})

	localDiskSessionRootPath = t.TempDir()
	sharedFilesystemSessionRootPath = t.TempDir()

	pv, pvc := newLocalPVAndPVC("vol-cmd-1", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	queuePayload, err := json.Marshal(HotplugQueueNodeSnapshot{Node: "node-a", QueuedCount: 1, OldestAgeSeconds: 400})
	require.NoError(t, err)
	queueCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: hotplugQueueStateConfigMapName, Namespace: namespaceFromServiceAccount()},
		Data:       map[string]string{"node-a": string(queuePayload)},
	}
	client := fake.NewSimpleClientset(pv, pvc, queueCM)
	inv := newInventoryFakeClient(t, &inventoryv1alpha1.OpenNebulaDatastore{
		ObjectMeta: metav1.ObjectMeta{Name: "ds-101"},
		Spec: inventoryv1alpha1.OpenNebulaDatastoreSpec{
			Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{OpenNebulaDatastoreID: ptr.To(101)},
		},
		Status: inventoryv1alpha1.OpenNebulaDatastoreStatus{ID: ptr.To(101), Name: "local-101", Backend: "local"},
	})
	preflightKubeClients = func() (kubernetes.Interface, discovery.DiscoveryInterface, error) {
		return client, client.Discovery(), nil
	}
	inventoryClient = func() (ctrlclient.Client, error) {
		return inv, nil
	}

	cfg := config.LoadConfiguration()
	cfg.OverrideVal(config.OpenNebulaCredentialsVar, "")

	var healthBuf bytes.Buffer
	require.NoError(t, RunVolumeHealthCommand(context.Background(), cfg, VolumeHealthOptions{VolumeID: "vol-cmd-1"}, &healthBuf))
	var healthReports []VolumeHealthReport
	require.NoError(t, json.Unmarshal(healthBuf.Bytes(), &healthReports))
	require.Len(t, healthReports, 1)

	var diagBuf bytes.Buffer
	require.NoError(t, RunHotplugDiagnoseCommand(context.Background(), cfg, HotplugDiagnoseOptions{Node: "node-a"}, &diagBuf))
	var diagReport HotplugDiagnoseReport
	require.NoError(t, json.Unmarshal(diagBuf.Bytes(), &diagReport))
	require.Equal(t, "node-a", diagReport.Node)
	require.Contains(t, diagReport.Queue, "node-a")

	stagePath := filepath.Join(t.TempDir(), "stage")
	require.NoError(t, os.MkdirAll(stagePath, 0o750))
	require.NoError(t, newLocalDiskSessionStore(localDiskSessionRootPath).Save(localDiskSession{
		VolumeID:          "vol-cmd-1",
		VolumeName:        "sdd",
		StagingTargetPath: stagePath,
	}))

	var sessionsBuf bytes.Buffer
	require.NoError(t, RunLocalDiskSessionsCommand(context.Background(), &sessionsBuf))
	var sessionsReport LocalDiskSessionsReport
	require.NoError(t, json.Unmarshal(sessionsBuf.Bytes(), &sessionsReport))
	require.Len(t, sessionsReport.Sessions, 1)

	var reprobeBuf bytes.Buffer
	origMounter := operatorMounter
	operatorMounter = func() mount.Interface { return mount.NewFakeMounter(nil) }
	defer func() { operatorMounter = origMounter }()
	require.NoError(t, RunLocalDiskReprobeCommand(context.Background(), LocalDiskReprobeOptions{VolumeID: "vol-cmd-1"}, &reprobeBuf))
	var reprobeReport LocalDiskReprobeReport
	require.NoError(t, json.Unmarshal(reprobeBuf.Bytes(), &reprobeReport))
	require.True(t, reprobeReport.CleanupPerformed)

	var bundleBuf bytes.Buffer
	require.NoError(t, RunSupportBundleCommand(context.Background(), cfg, &bundleBuf))
	var bundle SupportBundle
	require.NoError(t, json.Unmarshal(bundleBuf.Bytes(), &bundle))
	require.Len(t, bundle.Datastores, 1)
}
