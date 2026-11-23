package driver

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

const remoteFixtureVAName = "csi-ac85754d1970193a7b964d41879b5a4ea619375d488aa789c4f066d11eb33e72"

func TestControllerMarkedReplacementWithRenewedDemand(t *testing.T) {
	for _, queued := range []bool{false, true} {
		for _, distinctVM := range []bool{false, true} {
			for _, mode := range []string{"retained", "successor-deleted", "successor-remote-before-detach", "successor-expanded", "remote-reschedule", "remote-reschedule-finalized", "remote-reschedule-cancel-before", "remote-reschedule-cancel-after", "released-reused", "released-reused-no-va", "released-rebound", "released-unbound", "released-old-pod"} {
				t.Run(fmt.Sprintf("queued=%t/distinctVM=%t/%s", queued, distinctVM, mode), func(t *testing.T) {
					ctx := context.Background()
					const volume = "volume-test"
					pv, pvc := newLocalPVAndPVC(volume, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{annotationBackend: "ceph"})
					pv.Status.Phase, pvc.Status.Phase = corev1.VolumeBound, corev1.ClaimBound
					pvc.Spec.AccessModes = pv.Spec.AccessModes
					pv.Spec.Capacity = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("128Mi")}
					pvc.Spec.Resources.Requests = pv.Spec.Capacity.DeepCopy()
					pvc.Status.Capacity = pv.Spec.Capacity.DeepCopy()
					original := newReadyNode("node-old", true)
					original.UID = "original-node-uid"
					driver := newStickyTestDriver(t, pv, pvc, original)
					var onDestinationEvidence atomic.Pointer[func()]
					provider, wire := nodeAttachmentProvider(t, func(method string, _ context.Context) {
						if method == "one.system.version" {
							if change := onDestinationEvidence.Swap(nil); change != nil {
								(*change)()
							}
						}
					})
					wire.mu.Lock()
					wire.disks[41], wire.marker = 128, 128*1024*1024
					wire.ceph, wire.version = true, admittedProviderPatch
					wire.mu.Unlock()
					wire.requirePersistedAttachNonce(t, driver, volume)
					makeServer := func(d *Driver) *ControllerServer {
						d.PluginConfig.OverrideVal(config.StuckAttachmentReconcilerEnabledVar, true)
						server := NewControllerServer(d, provider, nil)
						if queued {
							d.hotplugQueue = NewHotplugQueueManager(nil, "default", d.metrics, 5*time.Second, time.Second)
							d.hotplugQueue.Configure(true, 0, 0, 0, server.validateHotplugQueueRequest)
						}
						return server
					}
					server := makeServer(driver)
					client := reviewControllerClient(t, server)
					publish := newPublishReq(volume, original.Name)
					kube := driver.kubeRuntime.client.(*fake.Clientset)
					placementWatch, err := kube.CoreV1().PersistentVolumes().Watch(ctx, metav1.ListOptions{})
					require.NoError(t, err)
					defer placementWatch.Stop()
					originalReply, err := client.ControllerPublishVolume(ctx, publish)
					require.NoError(t, err)
					require.Equal(t, "vdb", originalReply.GetPublishContext()["volumeName"])
					waitForSeedPublishPlacement(t, placementWatch, pv.UID, original.Name)
					before, err := server.readAttachmentHistory(ctx, volume)
					require.NoError(t, err)
					require.Equal(t, string(original.UID), before.LastSuccessfulNodeUID)
					setReplacementHistoryVersion(t, driver)

					core := kube.CoreV1()
					nodes := core.Nodes()
					require.NoError(t, nodes.Delete(ctx, original.Name, metav1.DeleteOptions{}))
					node := original.DeepCopy()
					node.UID = "replacement-node-uid"
					node.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Minute))
					_, err = nodes.Create(ctx, node, metav1.CreateOptions{})
					require.NoError(t, err)
					pods := core.Pods(pvc.Namespace)
					consumer := activePodForPVC("first-consumer", pvc.Name, node.Name)
					consumer.UID, consumer.Status.Phase, consumer.CreationTimestamp = "first-consumer-uid", corev1.PodPending, metav1.Now()
					_, err = pods.Create(ctx, consumer, metav1.CreateOptions{})
					require.NoError(t, err)
					vas := kube.StorageV1().VolumeAttachments()
					va := replacementPublishVA(pv, node)
					_, err = vas.Create(ctx, va, metav1.CreateOptions{})
					require.NoError(t, err)
					wire.mu.Lock()
					delete(wire.disks, 41)
					target := 41
					if distinctVM {
						target = 42
						wire.vmNames = map[int]string{41: "retired-vm", 42: node.Name}
					}
					wire.loseAttachReply = true
					wire.mu.Unlock()
					_, err = client.ControllerPublishVolume(ctx, publish)
					require.Error(t, err)
					t.Logf("first replacement Publish with lost attach reply: %v", err)
					assertWire := func(detached bool) {
						t.Helper()
						wire.mu.Lock()
						defer wire.mu.Unlock()
						expected := []string{fmt.Sprintf("attach:%d:false", target)}
						if detached {
							expected = append(expected, fmt.Sprintf("detach:%d", target))
						}
						require.Equal(t, expected, wire.mutations)
						require.Equal(t, 1, wire.attachAttempts)
						require.Equal(t, len(expected)-1, wire.detachAttempts)
					}
					assertWire(false)
					if mode == "retained" || mode == "released-reused" {
						wire.mu.Lock()
						wire.attachedDisks[target]["SERIAL"] = "ONECSI-7"
						wire.alterDirectVM = func(xml string) string {
							return strings.ReplaceAll(xml, "<SERIAL>ONECSI-7</SERIAL>", "<SERIAL>onEcSI-7</SERIAL>")
						}
						wire.mu.Unlock()
						va.Status.AttachmentMetadata = map[string]string{publishContextDeviceSerial: "OnEcSi-7"}
					}
					lost, err := server.readAttachmentHistory(ctx, volume)
					require.NoError(t, err)
					require.NotNil(t, lost.PendingReplacementAttach)
					require.Equal(t, string(va.UID), lost.PendingReplacementAttach.VAUID)
					require.Equal(t, before.LastSuccessfulPublishTime, lost.LastSuccessfulPublishTime)
					require.Equal(t, before.LastSuccessfulStageTime, lost.LastSuccessfulStageTime)
					require.Equal(t, before.LastSuccessfulNodeUID, lost.LastSuccessfulNodeUID)
					require.Equal(t, before.LastSuccessfulOpenNebulaVMID, lost.LastSuccessfulOpenNebulaVMID)

					if mode != "released-old-pod" {
						require.NoError(t, pods.Delete(ctx, consumer.Name, metav1.DeleteOptions{}))
					}
					restarted := newStickyTestDriver(t)
					restarted.kubeRuntime.client = kube
					require.NoError(t, restarted.volumeHistory.LoadFromConfigMap(ctx))
					localMaintenance := mode == "retained" || strings.HasPrefix(mode, "remote-reschedule")
					if localMaintenance {
						restarted.maintenanceMode = NewMaintenanceModeManager(restarted, "default")
						restarted.maintenanceMode.setState(true, false, false)
						require.NoError(t, restarted.kubeRuntime.UpsertConfigMapData(ctx, "default", hotplugStateConfigMapName,
							map[string]string{maintenanceModeKey: "true"}))
						var maintenanceWrites atomic.Int32
						for _, verb := range []string{"create", "update", "patch", "delete"} {
							kube.PrependReactor(verb, "configmaps", func(action ktesting.Action) (bool, kruntime.Object, error) {
								var name string
								switch action := action.(type) {
								case interface{ GetObject() kruntime.Object }:
									name = action.GetObject().(*corev1.ConfigMap).Name
								case ktesting.PatchAction:
									if action.GetName() == hotplugStateConfigMapName {
										var patch struct {
											Data map[string]json.RawMessage `json:"data"`
										}
										require.NoError(t, json.Unmarshal(action.GetPatch(), &patch))
										for key := range patch.Data {
											if isMaintenanceConfigMapKey(key) {
												maintenanceWrites.Add(1)
											}
										}
									}
								case ktesting.DeleteAction:
									name = action.GetName()
								}
								if name == hotplugStateConfigMapName {
									maintenanceWrites.Add(1)
								}
								return false, nil, nil
							})
						}
						t.Cleanup(func() {
							require.Zero(t, maintenanceWrites.Load(), "verified Ceph lifecycle must not write maintenance state")
						})
					}
					server = makeServer(restarted)
					client = reviewControllerClient(t, server)
					unpublish := &csi.ControllerUnpublishVolumeRequest{VolumeId: volume, NodeId: node.Name}

					if strings.HasPrefix(mode, "released-") {
						now := metav1.Now()
						va.DeletionTimestamp = &now
						va.Status.Attached = true
						_, err = vas.Update(ctx, va, metav1.UpdateOptions{})
						require.NoError(t, err)
						require.NoError(t, core.PersistentVolumeClaims(pvc.Namespace).Delete(ctx, pvc.Name, metav1.DeleteOptions{}))
						pv.Status.Phase = corev1.VolumeReleased
						_, err = core.PersistentVolumes().UpdateStatus(ctx, pv, metav1.UpdateOptions{})
						require.NoError(t, err)
						reused := pvc.DeepCopy()
						reused.UID, reused.CreationTimestamp = "reused-claim-uid", metav1.Now()
						if mode != "released-rebound" {
							other, _ := newLocalPVAndPVC("different-provider-handle", pv.Spec.AccessModes, nil)
							other.Status.Phase = corev1.VolumeBound
							other.Spec.ClaimRef = &corev1.ObjectReference{Name: reused.Name, Namespace: reused.Namespace, UID: reused.UID}
							_, err = core.PersistentVolumes().Create(ctx, other, metav1.CreateOptions{})
							require.NoError(t, err)
							reused.Spec.VolumeName = other.Name
						}
						if mode == "released-unbound" {
							reused.Spec.VolumeName = ""
							reused.Status.Phase = corev1.ClaimPending
						}
						_, err = core.PersistentVolumeClaims(pvc.Namespace).Create(ctx, reused, metav1.CreateOptions{})
						require.NoError(t, err)
						if mode == "released-reused-no-va" {
							require.NoError(t, vas.Delete(ctx, va.Name, metav1.DeleteOptions{}))
							reconciler := NewAttachmentReconciler(server)
							reconciler.orphanGrace = 0
							require.NoError(t, reconciler.ReconcileOnce(ctx))
							require.NoError(t, reconciler.ReconcileOnce(ctx))
							assertWire(true)
						} else {
							_, err = client.ControllerUnpublishVolume(ctx, unpublish)
							if mode == "released-reused" {
								require.NoError(t, err)
								assertWire(true)
								_, err = client.ControllerUnpublishVolume(ctx, unpublish)
								require.NoError(t, err)
								assertWire(true)
							} else {
								require.Error(t, err)
								assertWire(false)
							}
						}
						current, err := server.readAttachmentHistory(ctx, volume)
						require.NoError(t, err)
						require.Equal(t, before.LastSuccessfulNodeUID, current.LastSuccessfulNodeUID)
						if mode == "released-reused-no-va" {
							require.Nil(t, current.PendingReplacementAttach)
						}
						return
					}

					if strings.HasPrefix(mode, "remote-reschedule") {
						finalized := mode != "remote-reschedule"
						const remoteVM = 43
						remote := newReadyNode("remote-node", true)
						remote.UID = "remote-node-uid"
						remote.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Minute))
						_, err = nodes.Create(ctx, remote, metav1.CreateOptions{})
						require.NoError(t, err)
						demand := activePodForPVC("remote-consumer", pvc.Name, remote.Name)
						demand.UID = "remote-consumer-uid"
						demand.Status.Phase = corev1.PodPending
						_, err = pods.Create(ctx, demand, metav1.CreateOptions{})
						require.NoError(t, err)
						wire.mu.Lock()
						if wire.vmNames == nil {
							wire.vmNames = make(map[int]string)
						}
						wire.vmNames[remoteVM] = remote.Name
						wire.mu.Unlock()
						remoteVA := replacementPublishVA(pv, remote)
						remoteVA.CreationTimestamp = metav1.NewTime(remote.CreationTimestamp.Add(10 * time.Second))
						remoteVA.Name = remoteFixtureVAName
						remoteVA.UID = "remote-va-uid"
						reconciler := NewAttachmentReconciler(server)
						reconciler.orphanGrace = 0
						reconcile := func() {
							t.Helper()
							require.NoError(t, reconciler.ReconcileOnce(ctx))
							require.NoError(t, reconciler.ReconcileOnce(ctx))
						}
						reconcile()
						assertWire(false)
						if finalized {
							now := metav1.Now()
							va.DeletionTimestamp = &now
							va.Finalizers = []string{"external-attacher/" + DefaultDriverName}
							va.Status.Attached = distinctVM
							_, err = vas.Update(ctx, va, metav1.UpdateOptions{})
							require.NoError(t, err)
						} else {
							require.NoError(t, vas.Delete(ctx, va.Name, metav1.DeleteOptions{}))
						}
						_, err = client.ControllerUnpublishVolume(ctx, unpublish)
						require.Error(t, err, "foreground Unpublish cannot use the remote demand exception")
						assertWire(false)

						if strings.HasPrefix(mode, "remote-reschedule-cancel-") {
							detached := mode == "remote-reschedule-cancel-after"
							_, err = vas.Create(ctx, remoteVA, metav1.CreateOptions{})
							require.NoError(t, err)
							if detached {
								reconcile()
							}
							assertWire(detached)
							beforeCancellation, err := server.readAttachmentHistory(ctx, volume)
							require.NoError(t, err)
							require.NotNil(t, beforeCancellation.PendingReplacementAttach)
							require.Equal(t, detached, beforeCancellation.PendingReplacementAttach.detached())

							require.NoError(t, pods.Delete(ctx, demand.Name, metav1.DeleteOptions{}))
							deleting := metav1.Now()
							remoteVA.DeletionTimestamp = &deleting
							remoteVA.Finalizers = []string{"external-attacher/" + DefaultDriverName}
							_, err = vas.Update(ctx, remoteVA, metav1.UpdateOptions{})
							require.NoError(t, err)
							reconcile()
							_, err = client.ControllerUnpublishVolume(ctx, unpublish)
							require.Error(t, err, "source cannot complete while the canceled destination blocks its proof")
							assertWire(detached)

							destinationRequest := &csi.ControllerUnpublishVolumeRequest{VolumeId: volume, NodeId: remote.Name}
							denyDestination := func() {
								t.Helper()
								_, err := client.ControllerUnpublishVolume(ctx, destinationRequest)
								require.Error(t, err)
								current, err := server.readAttachmentHistory(ctx, volume)
								require.NoError(t, err)
								require.Equal(t, beforeCancellation, current)
								assertWire(detached)
							}
							for _, invalidate := range []func(*storagev1.VolumeAttachment){
								func(va *storagev1.VolumeAttachment) { va.Status.Attached = true },
								func(va *storagev1.VolumeAttachment) { va.Spec.Attacher = "foreign.example.com" },
							} {
								wrong := remoteVA.DeepCopy()
								invalidate(wrong)
								_, err = vas.Update(ctx, wrong, metav1.UpdateOptions{})
								require.NoError(t, err)
								denyDestination()
							}
							require.NoError(t, vas.Delete(ctx, remoteVA.Name, metav1.DeleteOptions{}))
							wrong := remoteVA.DeepCopy()
							wrong.Name = "other-destination"
							_, err = vas.Create(ctx, wrong, metav1.CreateOptions{})
							require.NoError(t, err)
							denyDestination()
							require.NoError(t, vas.Delete(ctx, wrong.Name, metav1.DeleteOptions{}))
							_, err = vas.Create(ctx, remoteVA, metav1.CreateOptions{})
							require.NoError(t, err)

							localUse := demand.DeepCopy()
							localUse.DeletionTimestamp = &deleting
							_, err = pods.Create(ctx, localUse, metav1.CreateOptions{})
							require.NoError(t, err)
							denyDestination()
							require.NoError(t, pods.Delete(ctx, localUse.Name, metav1.DeleteOptions{}))

							wire.mu.Lock()
							wire.disks[remoteVM] = 128
							wire.mu.Unlock()
							denyDestination()
							wire.mu.Lock()
							delete(wire.disks, remoteVM)
							wire.mu.Unlock()

							changedVA := func() {
								wrong := remoteVA.DeepCopy()
								wrong.UID = "changed-destination-va"
								_, err := vas.Update(ctx, wrong, metav1.UpdateOptions{})
								require.NoError(t, err)
							}
							onDestinationEvidence.Store(&changedVA)
							denyDestination()
							require.Nil(t, onDestinationEvidence.Load())
							_, err = vas.Update(ctx, remoteVA, metav1.UpdateOptions{})
							require.NoError(t, err)

							changedNode := func() {
								wrong := remote.DeepCopy()
								wrong.UID = "changed-destination-node"
								_, err := nodes.Update(ctx, wrong, metav1.UpdateOptions{})
								require.NoError(t, err)
							}
							onDestinationEvidence.Store(&changedNode)
							denyDestination()
							require.Nil(t, onDestinationEvidence.Load())
							_, err = nodes.Update(ctx, remote, metav1.UpdateOptions{})
							require.NoError(t, err)

							acknowledgeDestination := func() {
								t.Helper()
								kube.ClearActions()
								_, err := client.ControllerUnpublishVolume(ctx, destinationRequest)
								require.NoError(t, err)
								for _, action := range kube.Actions() {
									require.Contains(t, []string{"get", "list"}, action.GetVerb(), "destination acknowledgement must be read-only")
								}
								assertWire(detached)
								current, err := server.readAttachmentHistory(ctx, volume)
								require.NoError(t, err)
								require.Equal(t, beforeCancellation, current)
							}
							acknowledgeDestination()
							pv.Annotations[annotationRecoveryMode] = recoveryModeObserve
							_, err = core.PersistentVolumes().Update(ctx, pv, metav1.UpdateOptions{})
							require.NoError(t, err)
							denyDestination()
							delete(pv.Annotations, annotationRecoveryMode)
							_, err = core.PersistentVolumes().Update(ctx, pv, metav1.UpdateOptions{})
							require.NoError(t, err)

							remote.Status.VolumesInUse = []corev1.UniqueVolumeName{"kubernetes.io/csi/" + DefaultDriverName + "^" + volume}
							_, err = nodes.UpdateStatus(ctx, remote, metav1.UpdateOptions{})
							require.NoError(t, err)
							denyDestination()
							waiting := activePodForPVC("renewed-consumer", pvc.Name, remote.Name)
							waiting.UID, waiting.Status.Phase = "renewed-consumer-uid", corev1.PodPending
							waiting.ResourceVersion = "201"
							waiting.CreationTimestamp = metav1.NewTime(remoteVA.CreationTimestamp.Add(-5 * time.Second))
							require.True(t, waiting.CreationTimestamp.Before(&remoteVA.CreationTimestamp))
							waiting.Spec.Containers = []corev1.Container{{Name: "app", Image: "test"}}
							_, err = pods.Create(ctx, waiting, metav1.CreateOptions{})
							require.NoError(t, err)
							denyDestination()
							setPremountKubeletFixtureStatus(waiting, "ContainerCreating")
							waiting.Status.StartTime = &deleting
							_, err = pods.UpdateStatus(ctx, waiting, metav1.UpdateOptions{})
							require.NoError(t, err)
							acknowledgeDestination()

							mounted := waiting.DeepCopy()
							mounted.Status.ContainerStatuses[0].ContainerID = "containerd://may-be-mounted"
							_, err = pods.UpdateStatus(ctx, mounted, metav1.UpdateOptions{})
							require.NoError(t, err)
							denyDestination()
							_, err = pods.UpdateStatus(ctx, waiting, metav1.UpdateOptions{})
							require.NoError(t, err)
							changedWaiting := func() {
								changed := waiting.DeepCopy()
								changed.ResourceVersion = "202"
								changed.Status.ContainerStatuses[0].State.Waiting.Reason = "PodInitializing"
								_, err := pods.UpdateStatus(ctx, changed, metav1.UpdateOptions{})
								require.NoError(t, err)
							}
							onDestinationEvidence.Store(&changedWaiting)
							denyDestination()
							require.Nil(t, onDestinationEvidence.Load())
							require.NoError(t, pods.Delete(ctx, waiting.Name, metav1.DeleteOptions{}))
							remote.Status.VolumesInUse = nil
							_, err = nodes.UpdateStatus(ctx, remote, metav1.UpdateOptions{})
							require.NoError(t, err)

							pvcs := core.PersistentVolumeClaims(pvc.Namespace)
							pvc.DeletionTimestamp = &deleting
							_, err = pvcs.Update(ctx, pvc, metav1.UpdateOptions{})
							require.NoError(t, err)
							acknowledgeDestination()
							_, err = pods.Create(ctx, waiting, metav1.CreateOptions{})
							require.NoError(t, err)
							denyDestination()
							require.NoError(t, pods.Delete(ctx, waiting.Name, metav1.DeleteOptions{}))

							require.NoError(t, pvcs.Delete(ctx, pvc.Name, metav1.DeleteOptions{}))
							denyDestination()
							pv.Status.Phase = corev1.VolumeReleased
							_, err = core.PersistentVolumes().UpdateStatus(ctx, pv, metav1.UpdateOptions{})
							require.NoError(t, err)
							acknowledgeDestination()
							reused := pvc.DeepCopy()
							reused.UID, reused.DeletionTimestamp = "reused-destination-claim", nil
							reused.CreationTimestamp = metav1.Now()
							pending := reused.DeepCopy()
							pending.Status.Phase = corev1.ClaimPending
							_, err = pvcs.Create(ctx, pending, metav1.CreateOptions{})
							require.NoError(t, err)
							denyDestination()
							pending.Spec.VolumeName = ""
							_, err = pvcs.Update(ctx, pending, metav1.UpdateOptions{})
							require.NoError(t, err)
							acknowledgeDestination()
							mountedPending := waiting.DeepCopy()
							mountedPending.Status.Phase = corev1.PodRunning
							mountedPending.CreationTimestamp = metav1.NewTime(pending.CreationTimestamp.Add(time.Second))
							_, err = pods.Create(ctx, mountedPending, metav1.CreateOptions{})
							require.NoError(t, err)
							denyDestination()
							require.NoError(t, pods.Delete(ctx, mountedPending.Name, metav1.DeleteOptions{}))
							pendingWaiter := mountedPending.DeepCopy()
							pendingWaiter.Spec.NodeName = ""
							pendingWaiter.Status = corev1.PodStatus{Phase: corev1.PodPending}
							_, err = pods.Create(ctx, pendingWaiter, metav1.CreateOptions{})
							require.NoError(t, err)
							acknowledgeDestination()
							pendingWaiter.Spec.NodeName = remote.Name
							_, err = pods.Update(ctx, pendingWaiter, metav1.UpdateOptions{})
							require.NoError(t, err)
							denyDestination()
							require.NoError(t, pods.Delete(ctx, pendingWaiter.Name, metav1.DeleteOptions{}))
							require.NoError(t, pvcs.Delete(ctx, pending.Name, metav1.DeleteOptions{}))
							other, _ := newLocalPVAndPVC("separate-destination-handle", pv.Spec.AccessModes, nil)
							other.Status.Phase = corev1.VolumeBound
							other.Spec.ClaimRef = &corev1.ObjectReference{Namespace: reused.Namespace, Name: reused.Name, UID: pvc.UID}
							reused.Spec.VolumeName = other.Name
							_, err = core.PersistentVolumes().Create(ctx, other, metav1.CreateOptions{})
							require.NoError(t, err)
							_, err = pvcs.Create(ctx, reused, metav1.CreateOptions{})
							require.NoError(t, err)
							denyDestination()
							other.Spec.ClaimRef.UID = reused.UID
							_, err = core.PersistentVolumes().Update(ctx, other, metav1.UpdateOptions{})
							require.NoError(t, err)
							acknowledgeDestination()
							changedBinding := func() {
								wrong := pv.DeepCopy()
								wrong.Spec.ClaimRef.UID = reused.UID
								_, err := core.PersistentVolumes().Update(ctx, wrong, metav1.UpdateOptions{})
								require.NoError(t, err)
							}
							onDestinationEvidence.Store(&changedBinding)
							denyDestination()
							require.Nil(t, onDestinationEvidence.Load())
							_, err = core.PersistentVolumes().Update(ctx, pv, metav1.UpdateOptions{})
							require.NoError(t, err)

							remoteVA.Finalizers = nil
							_, err = vas.Update(ctx, remoteVA, metav1.UpdateOptions{})
							require.NoError(t, err)
							require.NoError(t, vas.Delete(ctx, remoteVA.Name, metav1.DeleteOptions{}))
							_, err = client.ControllerUnpublishVolume(ctx, unpublish)
							require.NoError(t, err)
							assertWire(true)
							current, err := server.readAttachmentHistory(ctx, volume)
							require.NoError(t, err)
							require.NotNil(t, current.PendingReplacementAttach)
							require.Equal(t, string(va.UID), current.PendingReplacementAttach.DetachCompletion.VAUID)
							va.Finalizers = nil
							_, err = vas.Update(ctx, va, metav1.UpdateOptions{})
							require.NoError(t, err)
							require.NoError(t, vas.Delete(ctx, va.Name, metav1.DeleteOptions{}))
							reconcile()
							current, err = server.readAttachmentHistory(ctx, volume)
							require.NoError(t, err)
							require.Nil(t, current.PendingReplacementAttach)
							return
						}

						invalid := remoteVA.DeepCopy()
						invalid.Status.Attached = true
						_, err = vas.Create(ctx, invalid, metav1.CreateOptions{})
						require.NoError(t, err)
						reconcile()
						assertWire(false)
						invalid.Status.Attached = false
						now := metav1.Now()
						invalid.DeletionTimestamp = &now
						_, err = vas.Update(ctx, invalid, metav1.UpdateOptions{})
						require.NoError(t, err)
						reconcile()
						assertWire(false)
						require.NoError(t, vas.Delete(ctx, remoteVA.Name, metav1.DeleteOptions{}))

						noncanonical := remoteVA.DeepCopy()
						noncanonical.Name = "noncanonical-remote-va"
						_, err = vas.Create(ctx, noncanonical, metav1.CreateOptions{})
						require.NoError(t, err)
						reconcile()
						assertWire(false)
						require.NoError(t, vas.Delete(ctx, noncanonical.Name, metav1.DeleteOptions{}))

						blocking := activePodForPVC("releasing-local-consumer", pvc.Name, node.Name)
						blocking.UID = "releasing-local-uid"
						blocking.DeletionTimestamp = &now
						_, err = pods.Create(ctx, blocking, metav1.CreateOptions{})
						require.NoError(t, err)
						reconcile()
						assertWire(false)
						require.NoError(t, pods.Delete(ctx, blocking.Name, metav1.DeleteOptions{}))

						if distinctVM {
							_, err = vas.Create(ctx, remoteVA, metav1.CreateOptions{})
							require.NoError(t, err)
						}
						if finalized {
							wrong := va.DeepCopy()
							wrong.UID = "unverified-source-uid"
							var originalStillPresent atomic.Bool
							originalStillPresent.Store(true)
							kube.PrependReactor("get", "volumeattachments", func(action ktesting.Action) (bool, kruntime.Object, error) {
								if action.(ktesting.GetAction).GetName() == va.Name && originalStillPresent.Load() {
									return true, va.DeepCopy(), nil
								}
								return false, nil, nil
							})
							_, err = vas.Update(ctx, wrong, metav1.UpdateOptions{})
							require.NoError(t, err)
							reconcile()
							assertWire(false)
							originalStillPresent.Store(false)
							_, err = vas.Update(ctx, va, metav1.UpdateOptions{})
							require.NoError(t, err)
							extra := remoteVA.DeepCopy()
							extra.Name, extra.UID = "unexpected-destination", "unexpected-destination-uid"
							_, err = vas.Create(ctx, extra, metav1.CreateOptions{})
							require.NoError(t, err)
							reconcile()
							assertWire(false)
							require.NoError(t, vas.Delete(ctx, extra.Name, metav1.DeleteOptions{}))
						}
						wire.mu.Lock()
						nonce := wire.attachAttempt
						wire.attachAttempt = ""
						wire.mu.Unlock()
						reconcile()
						assertWire(false)
						wire.mu.Lock()
						wire.attachAttempt = nonce
						wire.mu.Unlock()

						if finalized && distinctVM {
							var changed atomic.Bool
							kube.PrependReactor("get", "nodes", func(action ktesting.Action) (bool, kruntime.Object, error) {
								if action.(ktesting.GetAction).GetName() == remote.Name && changed.CompareAndSwap(false, true) {
									current := remoteVA.DeepCopy()
									current.UID = "changed-destination-uid"
									resource := storagev1.SchemeGroupVersion.WithResource("volumeattachments")
									require.NoError(t, kube.Tracker().Update(resource, current, ""))
								}
								return false, nil, nil
							})
							require.NoError(t, reconciler.ReconcileOnce(ctx))
							require.True(t, changed.Load())
							assertWire(false)
							_, err = vas.Update(ctx, remoteVA, metav1.UpdateOptions{})
							require.NoError(t, err)
						}
						reconcile()
						assertWire(true)
						current, err := server.readAttachmentHistory(ctx, volume)
						require.NoError(t, err)
						if finalized {
							require.NotNil(t, current.PendingReplacementAttach)
							require.Equal(t, string(va.UID), current.PendingReplacementAttach.DetachCompletion.VAUID)
							source, err := vas.Get(ctx, va.Name, metav1.GetOptions{})
							require.NoError(t, err)
							require.Equal(t, va.Finalizers, source.Finalizers)
							_, err = client.ControllerPublishVolume(ctx, newPublishReq(volume, remote.Name))
							require.Error(t, err, "destination Publish cannot use the source receipt")
							_, err = client.ControllerUnpublishVolume(ctx, unpublish)
							require.NoError(t, err)
							assertWire(true)
							source.Finalizers = nil
							_, err = vas.Update(ctx, source, metav1.UpdateOptions{})
							require.NoError(t, err)
							require.NoError(t, vas.Delete(ctx, source.Name, metav1.DeleteOptions{}))
							reconcile()
							current, err = server.readAttachmentHistory(ctx, volume)
							require.NoError(t, err)
						}
						require.Nil(t, current.PendingReplacementAttach)
						require.Equal(t, before.LastSuccessfulNodeUID, current.LastSuccessfulNodeUID)
						if distinctVM {
							currentVA, err := vas.Get(ctx, remoteVA.Name, metav1.GetOptions{})
							require.NoError(t, err)
							require.Equal(t, remoteVA, currentVA)
						} else {
							_, err = vas.Create(ctx, remoteVA, metav1.CreateOptions{})
							require.NoError(t, err)
						}
						wire.mu.Lock()
						wire.loseAttachReply = false
						wire.expectedAttachNonce = nil
						wire.mu.Unlock()
						reply, err := client.ControllerPublishVolume(ctx, newPublishReq(volume, remote.Name))
						require.NoError(t, err)
						require.Equal(t, "vdb", reply.GetPublishContext()["volumeName"])
						wire.mu.Lock()
						defer wire.mu.Unlock()
						require.Equal(t, []string{fmt.Sprintf("attach:%d:false", target), fmt.Sprintf("detach:%d", target), "attach:43:false"}, wire.mutations)
						return
					}

					waiting := activePodForPVC("waiting-consumer", pvc.Name, node.Name)
					waiting.UID, waiting.Status.Phase, waiting.CreationTimestamp = "waiting-consumer-uid", corev1.PodPending, metav1.Now()
					waiting.Spec.Containers = []corev1.Container{{Name: "app", Image: "app"}}
					setPremountKubeletFixtureStatus(waiting, "ContainerCreating")
					_, err = pods.Create(ctx, waiting, metav1.CreateOptions{})
					require.NoError(t, err)
					node.Status.VolumesInUse = []corev1.UniqueVolumeName{corev1.UniqueVolumeName("kubernetes.io/csi/" + DefaultDriverName + "^" + volume)}
					_, err = nodes.UpdateStatus(ctx, node, metav1.UpdateOptions{})
					require.NoError(t, err)
					_, err = client.ControllerUnpublishVolume(ctx, unpublish)
					require.Error(t, err, "a non-deleting VA cannot authorize retention")
					now := metav1.Now()
					va.DeletionTimestamp = &now
					va.Status.Attached = distinctVM
					_, err = vas.Update(ctx, va, metav1.UpdateOptions{})
					require.NoError(t, err)

					if mode == "retained" {
						wire.mu.Lock()
						wire.attachedDisks[target]["SERIAL"] = "ONECSI-8"
						wire.mu.Unlock()
						_, err = client.ControllerUnpublishVolume(ctx, unpublish)
						require.Error(t, err, "a contradictory image serial cannot authorize retention")
						assertWire(false)
						wire.mu.Lock()
						wire.attachedDisks[target]["SERIAL"] = "ONECSI-7"
						wire.mu.Unlock()
					}

					wire.mu.Lock()
					nonce := wire.attachAttempt
					wire.attachAttempt = ""
					wire.mu.Unlock()
					_, err = client.ControllerUnpublishVolume(ctx, unpublish)
					require.Error(t, err, "an unmarked disk cannot authorize retention")
					wire.mu.Lock()
					wire.attachAttempt = nonce
					wire.pending = true
					wire.mu.Unlock()
					_, err = client.ControllerUnpublishVolume(ctx, unpublish)
					require.Error(t, err, "an unfinished resize cannot authorize retention")
					wire.mu.Lock()
					wire.pending, wire.ownerCount = false, 2
					wire.mu.Unlock()
					_, err = client.ControllerUnpublishVolume(ctx, unpublish)
					require.Error(t, err, "ambiguous ownership cannot authorize retention")
					wire.mu.Lock()
					wire.ownerCount = 0
					wire.mu.Unlock()

					pv.Annotations[annotationRecoveryMode] = recoveryModeObserve
					_, err = core.PersistentVolumes().Update(ctx, pv, metav1.UpdateOptions{})
					require.NoError(t, err)
					_, err = client.ControllerUnpublishVolume(ctx, unpublish)
					require.Error(t, err, "observe mode blocks automatic retention")
					delete(pv.Annotations, annotationRecoveryMode)
					_, err = core.PersistentVolumes().Update(ctx, pv, metav1.UpdateOptions{})
					require.NoError(t, err)

					for range 2 {
						_, err = client.ControllerUnpublishVolume(ctx, unpublish)
						require.NoError(t, err)
						current, err := server.readAttachmentHistory(ctx, volume)
						require.NoError(t, err)
						require.Equal(t, lost, current)
						assertWire(false)
					}

					successor := replacementPublishVA(pv, node)
					successor.Name, successor.UID = "successor-va", "successor-uid"
					_, err = vas.Create(ctx, successor, metav1.CreateOptions{})
					require.NoError(t, err)
					_, err = client.ControllerPublishVolume(ctx, publish)
					require.Error(t, err, "the original pinned VA has not retired")
					require.NoError(t, vas.Delete(ctx, va.Name, metav1.DeleteOptions{}))
					_, err = client.ControllerPublishVolume(ctx, publish)
					require.Error(t, err, "the successor must reuse the pinned name")
					now = metav1.Now()
					successor.DeletionTimestamp = &now
					_, err = vas.Update(ctx, successor, metav1.UpdateOptions{})
					require.NoError(t, err)
					_, err = client.ControllerUnpublishVolume(ctx, unpublish)
					require.Error(t, err, "a differently named deleting object cannot use the pinned attempt")
					require.NoError(t, vas.Delete(ctx, successor.Name, metav1.DeleteOptions{}))
					successor.Name, successor.DeletionTimestamp = va.Name, nil
					_, err = vas.Create(ctx, successor, metav1.CreateOptions{})
					require.NoError(t, err)
					_, err = client.ControllerUnpublishVolume(ctx, unpublish)
					require.Error(t, err, "a delayed Unpublish cannot acknowledge the successor")
					if mode == "successor-deleted" || mode == "successor-remote-before-detach" {
						remoteBeforeDetach := mode == "successor-remote-before-detach"
						now := metav1.Now()
						successor.DeletionTimestamp = &now
						successor.Finalizers = []string{"external-attacher/" + DefaultDriverName}
						successor.Status.Attached = remoteBeforeDetach && distinctVM
						_, err = vas.Update(ctx, successor, metav1.UpdateOptions{})
						require.NoError(t, err)
						_, err = client.ControllerUnpublishVolume(ctx, unpublish)
						require.NoError(t, err)
						current, err := server.readAttachmentHistory(ctx, volume)
						require.NoError(t, err)
						require.Equal(t, lost, current)
						assertWire(false)

						require.NoError(t, pods.Delete(ctx, waiting.Name, metav1.DeleteOptions{}))
						_, err = client.ControllerUnpublishVolume(ctx, unpublish)
						require.Error(t, err, "the node has yet to release its volume use")
						node.Status.VolumesInUse = nil
						_, err = nodes.UpdateStatus(ctx, node, metav1.UpdateOptions{})
						require.NoError(t, err)
						wire.mu.Lock()
						delete(wire.disks, target)
						wire.mu.Unlock()
						_, err = client.ControllerUnpublishVolume(ctx, unpublish)
						require.Error(t, err, "absence alone cannot resolve an armed attach")
						assertWire(false)
						wire.mu.Lock()
						wire.disks[target] = 128
						wire.mu.Unlock()

						vaResource := storagev1.SchemeGroupVersion.WithResource("volumeattachments")
						var changedDuringDetach atomic.Bool
						kube.PrependReactor("get", "volumeattachments", func(action ktesting.Action) (bool, kruntime.Object, error) {
							if action.(ktesting.GetAction).GetName() == va.Name && changedDuringDetach.CompareAndSwap(false, true) {
								changed := successor.DeepCopy()
								changed.UID = "changed-during-detach"
								require.NoError(t, kube.Tracker().Update(vaResource, changed, ""))
							}
							return false, nil, nil
						})
						_, err = client.ControllerUnpublishVolume(ctx, unpublish)
						require.Error(t, err, "a changed successor UID invalidates the current detach authorization")
						require.True(t, changedDuringDetach.Load())
						assertWire(false)
						_, err = vas.Update(ctx, successor, metav1.UpdateOptions{})
						require.NoError(t, err)

						remote := newReadyNode("remote-node", true)
						remote.UID = "remote-node-uid"
						remote.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Minute))
						remoteVA := replacementPublishVA(pv, remote)
						remoteVA.Name, remoteVA.UID = remoteFixtureVAName, "remote-destination-uid"
						scheduleRemote := func() {
							t.Helper()
							_, err := nodes.Create(ctx, remote, metav1.CreateOptions{})
							require.NoError(t, err)
							demand := activePodForPVC("remote-consumer", pvc.Name, remote.Name)
							demand.UID, demand.Status.Phase = "remote-consumer-uid", corev1.PodPending
							_, err = pods.Create(ctx, demand, metav1.CreateOptions{})
							require.NoError(t, err)
						}
						reconciler := NewAttachmentReconciler(server)
						reconciler.orphanGrace = 0
						reconcile := func() {
							t.Helper()
							require.NoError(t, reconciler.ReconcileOnce(ctx))
							require.NoError(t, reconciler.ReconcileOnce(ctx))
						}
						if remoteBeforeDetach {
							scheduleRemote()
							invalid := remoteVA.DeepCopy()
							invalid.Status.Attached = true
							_, err = vas.Create(ctx, invalid, metav1.CreateOptions{})
							require.NoError(t, err)
							reconcile()
							assertWire(false)
							_, err = vas.Update(ctx, remoteVA, metav1.UpdateOptions{})
							require.NoError(t, err)
							_, err = client.ControllerUnpublishVolume(ctx, unpublish)
							require.Error(t, err, "foreground Unpublish cannot detach for remote demand")
							assertWire(false)

							var unverifiedOrigin atomic.Bool
							unverifiedOrigin.Store(true)
							kube.PrependReactor("get", "volumeattachments", func(action ktesting.Action) (bool, kruntime.Object, error) {
								if action.(ktesting.GetAction).GetName() == va.Name && unverifiedOrigin.Load() {
									return true, nil, fmt.Errorf("fixture cannot verify the original VA retired")
								}
								return false, nil, nil
							})
							reconcile()
							assertWire(false)
							unverifiedOrigin.Store(false)
						}
						if remoteBeforeDetach || distinctVM {
							reconcile()
						} else {
							_, err = client.ControllerUnpublishVolume(ctx, unpublish)
							require.NoError(t, err)
						}
						assertWire(true)
						current, err = server.readAttachmentHistory(ctx, volume)
						require.NoError(t, err)
						require.NotNil(t, current.PendingReplacementAttach)
						require.Equal(t, lost.PendingReplacementAttach.VAUID, current.PendingReplacementAttach.VAUID)
						require.Equal(t, successor.Name, current.PendingReplacementAttach.DetachCompletion.VAName)
						require.Equal(t, string(successor.UID), current.PendingReplacementAttach.DetachCompletion.VAUID)
						require.Equal(t, before.LastSuccessfulNodeUID, current.LastSuccessfulNodeUID)
						_, err = client.ControllerUnpublishVolume(ctx, unpublish)
						require.NoError(t, err)

						if !remoteBeforeDetach {
							scheduleRemote()
							_, err = vas.Create(ctx, remoteVA, metav1.CreateOptions{})
							require.NoError(t, err)
						}
						invalid := remoteVA.DeepCopy()
						invalid.Status.Attached = true
						_, err = vas.Update(ctx, invalid, metav1.UpdateOptions{})
						require.NoError(t, err)
						_, err = client.ControllerUnpublishVolume(ctx, unpublish)
						require.Error(t, err, "receipt replay requires a safe destination attachment")
						_, err = vas.Update(ctx, remoteVA, metav1.UpdateOptions{})
						require.NoError(t, err)

						node.Status.VolumesInUse = []corev1.UniqueVolumeName{corev1.UniqueVolumeName("kubernetes.io/csi/" + DefaultDriverName + "^" + volume)}
						_, err = nodes.UpdateStatus(ctx, node, metav1.UpdateOptions{})
						require.NoError(t, err)
						_, err = client.ControllerUnpublishVolume(ctx, unpublish)
						require.Error(t, err, "remote receipt replay requires continued local mount release")
						node.Status.VolumesInUse = nil
						_, err = nodes.UpdateStatus(ctx, node, metav1.UpdateOptions{})
						require.NoError(t, err)

						wire.mu.Lock()
						if wire.vmNames == nil {
							wire.vmNames = make(map[int]string)
						}
						wire.vmNames[43] = remote.Name
						wire.mu.Unlock()
						_, err = client.ControllerPublishVolume(ctx, newPublishReq(volume, remote.Name))
						require.Error(t, err, "destination Publish waits for the source receipt to retire")
						_, err = client.ControllerUnpublishVolume(ctx, unpublish)
						require.NoError(t, err)
						assertWire(true)
						_, err = vas.Get(ctx, successor.Name, metav1.GetOptions{})
						require.NoError(t, err)
						successor.Finalizers = nil
						_, err = vas.Update(ctx, successor, metav1.UpdateOptions{})
						require.NoError(t, err)
						require.NoError(t, vas.Delete(ctx, successor.Name, metav1.DeleteOptions{}))
						changed := successor.DeepCopy()
						changed.UID = "late-unrelated-uid"
						_, err = vas.Create(ctx, changed, metav1.CreateOptions{})
						require.NoError(t, err)
						_, err = client.ControllerUnpublishVolume(ctx, unpublish)
						require.Error(t, err, "a different deleting VA cannot replay the detach receipt")

						require.NoError(t, reconciler.ReconcileOnce(ctx))
						current, err = server.readAttachmentHistory(ctx, volume)
						require.NoError(t, err)
						require.Nil(t, current.PendingReplacementAttach)
						require.Equal(t, before.LastSuccessfulNodeUID, current.LastSuccessfulNodeUID)
						assertWire(true)
						require.NoError(t, vas.Delete(ctx, changed.Name, metav1.DeleteOptions{}))
						wire.mu.Lock()
						wire.loseAttachReply = false
						wire.expectedAttachNonce = nil
						wire.mu.Unlock()
						reply, err := client.ControllerPublishVolume(ctx, newPublishReq(volume, remote.Name))
						require.NoError(t, err)
						require.Equal(t, "onecsi-7", reply.GetPublishContext()[publishContextDeviceSerial])
						wire.mu.Lock()
						defer wire.mu.Unlock()
						require.Equal(t, []string{fmt.Sprintf("attach:%d:false", target), fmt.Sprintf("detach:%d", target), "attach:43:false"}, wire.mutations)
						return
					}
					if mode == "successor-expanded" {
						wire.mu.Lock()
						wire.imageSizeMiB, wire.disks[target], wire.marker = 256, 256, 256*1024*1024
						wire.mu.Unlock()
						expanded := corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("256Mi")}
						pvc.Spec.Resources.Requests = expanded.DeepCopy()
						claims := core.PersistentVolumeClaims(pvc.Namespace)
						_, err = claims.Update(ctx, pvc, metav1.UpdateOptions{})
						require.NoError(t, err)
						pvc.Status.Conditions = []corev1.PersistentVolumeClaimCondition{{
							Type: corev1.PersistentVolumeClaimFileSystemResizePending, Status: corev1.ConditionTrue,
						}}
						pvc.Status.AllocatedResources = expanded.DeepCopy()
						pvc.Status.AllocatedResourceStatuses = map[corev1.ResourceName]corev1.ClaimResourceStatus{
							corev1.ResourceStorage: corev1.PersistentVolumeClaimNodeResizePending,
						}
						_, err = claims.UpdateStatus(ctx, pvc, metav1.UpdateOptions{})
						require.NoError(t, err)
						_, err = client.ControllerPublishVolume(ctx, publish)
						require.Error(t, err, "the provider capacity must match the PV")
						pv.Spec.Capacity = expanded
						_, err = core.PersistentVolumes().Update(ctx, pv, metav1.UpdateOptions{})
						require.NoError(t, err)

						wire.mu.Lock()
						wire.pending = true
						wire.mu.Unlock()
						_, err = client.ControllerPublishVolume(ctx, publish)
						require.Error(t, err, "the provider has a resize in flight")
						wire.mu.Lock()
						wire.pending = false
						wire.mu.Unlock()

						pvc.Status.AllocatedResourceStatuses[corev1.ResourceStorage] = corev1.PersistentVolumeClaimControllerResizeInProgress
						_, err = claims.UpdateStatus(ctx, pvc, metav1.UpdateOptions{})
						require.NoError(t, err)
						_, err = client.ControllerPublishVolume(ctx, publish)
						require.Error(t, err, "controller resize pending is ineligible")
						pvc.Status.AllocatedResourceStatuses[corev1.ResourceStorage] = corev1.PersistentVolumeClaimNodeResizePending
						pvc.Status.Conditions[0].Status = corev1.ConditionUnknown
						_, err = claims.UpdateStatus(ctx, pvc, metav1.UpdateOptions{})
						require.NoError(t, err)
						_, err = client.ControllerPublishVolume(ctx, publish)
						require.Error(t, err, "an unknown filesystem resize condition is ineligible")
						pvc.Status.Conditions[0].Status = corev1.ConditionTrue
						_, err = claims.UpdateStatus(ctx, pvc, metav1.UpdateOptions{})
						require.NoError(t, err)

						block := newPublishReq(volume, original.Name)
						block.VolumeCapability.AccessType = &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}}
						_, err = client.ControllerPublishVolume(ctx, block)
						require.Error(t, err, "a raw block request cannot use filesystem resize evidence")
						now := metav1.Now()
						successor.DeletionTimestamp = &now
						_, err = vas.Update(ctx, successor, metav1.UpdateOptions{})
						require.NoError(t, err)
						wire.mu.Lock()
						wire.pending = true
						wire.mu.Unlock()
						_, err = client.ControllerUnpublishVolume(ctx, unpublish)
						require.Error(t, err, "retention still requires a settled provider device")
						wire.mu.Lock()
						wire.pending = false
						wire.mu.Unlock()
						blockMode := corev1.PersistentVolumeBlock
						pvc.Spec.VolumeMode = &blockMode
						_, err = claims.Update(ctx, pvc, metav1.UpdateOptions{})
						require.NoError(t, err)
						_, err = client.ControllerUnpublishVolume(ctx, unpublish)
						require.Error(t, err, "retention cannot use filesystem resize evidence for a block claim")
						pvc.Spec.VolumeMode = nil
						_, err = claims.Update(ctx, pvc, metav1.UpdateOptions{})
						require.NoError(t, err)
						_, err = client.ControllerUnpublishVolume(ctx, unpublish)
						require.NoError(t, err)
						require.NoError(t, vas.Delete(ctx, successor.Name, metav1.DeleteOptions{}))
						successor.UID, successor.DeletionTimestamp = "post-expansion-uid", nil
						_, err = vas.Create(ctx, successor, metav1.CreateOptions{})
						require.NoError(t, err)
						current, err := server.readAttachmentHistory(ctx, volume)
						require.NoError(t, err)
						require.Equal(t, lost, current)
						assertWire(false)
					}
					reply, err := client.ControllerPublishVolume(ctx, publish)
					require.NoError(t, err)
					require.Equal(t, "vdb", reply.GetPublishContext()["volumeName"])
					require.Equal(t, "onecsi-7", reply.GetPublishContext()[publishContextDeviceSerial])
					current, err := server.readAttachmentHistory(ctx, volume)
					require.NoError(t, err)
					require.Nil(t, current.PendingReplacementAttach)
					require.Equal(t, string(node.UID), current.LastSuccessfulNodeUID)
					require.Equal(t, target, current.LastSuccessfulOpenNebulaVMID)
					require.True(t, current.LastSuccessfulPublishTime.After(before.LastSuccessfulPublishTime))
					require.Equal(t, before.LastSuccessfulStageTime, current.LastSuccessfulStageTime)
					_, err = client.ControllerUnpublishVolume(ctx, unpublish)
					require.Error(t, err, "a late Unpublish cannot use the newly published successor")
					assertWire(false)
				})
			}
		}
	}
}
