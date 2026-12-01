package driver

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// A static Ceph RBD PV reclaim/rebind briefly leaves no PV for the volume
// handle. A reconciler pass in that gap must not discard the observed Node
// identity while OpenNebula still reports the attachment (or its release is
// unproven); otherwise a later same-name Node replacement reaches ordinary
// Publish and inherits the predecessor's attachment without replacement
// verification. Once release is proven, ordinary cleanup still applies.
func TestCephStaticRebindGapRetainsReplacementIdentity(t *testing.T) {
	for _, mode := range []string{
		"no-gap-replace",     // control: no gap pass, replacement Publish fails closed
		"gap-replace",        // defect: gap pass, replacement Publish must still fail closed
		"gap-same-node",      // gap pass, successor PV on the unreplaced Node publishes normally
		"gap-released-later", // retained while attached, cleared once the provider shows release
		"gap-detached",       // provider release proven during the gap: ordinary cleanup
		"gap-unproven",       // inventory silent but direct readback unavailable: retained
	} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			const volume = "volume-test"
			pv, pvc := newLocalPVAndPVC(volume, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
				annotationBackend: "ceph", annotationDatastoreID: "100",
			})
			pv.Status.Phase = corev1.VolumeBound
			pv.Spec.Capacity = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("128Mi")}
			pvc.Status.Phase = corev1.ClaimBound
			pvc.Spec.AccessModes = pv.Spec.AccessModes
			pvc.Spec.Resources.Requests = pv.Spec.Capacity.DeepCopy()
			pvc.Status.Capacity = pv.Spec.Capacity.DeepCopy()
			node := newReadyNode("node-old", true)
			driver := newStickyTestDriver(t, pv, pvc, node)
			driver.nodeID = node.Name
			driver.featureGates = defaultFeatureGates()
			driver.PluginConfig.OverrideVal(config.StuckAttachmentReconcilerEnabledVar, true)
			provider, wire := nodeAttachmentProvider(t)
			wire.mu.Lock()
			wire.ceph, wire.version = true, "7.4.0"
			wire.disks[41], wire.marker = 128, 128*1024*1024
			wire.mu.Unlock()
			server := NewControllerServer(driver, provider, nil)
			kube := driver.kubeRuntime.client.(*fake.Clientset)
			client := reviewControllerClient(t, server)

			publish := newPublishReq(volume, node.Name)
			publish.VolumeContext = map[string]string{paramPVName: pv.Name, paramPVCName: pvc.Name, paramPVCNamespace: pvc.Namespace}
			publish.VolumeCapability.GetMount().FsType = "ext4"
			_, err := client.ControllerPublishVolume(ctx, publish)
			require.NoError(t, err)
			published, err := server.readAttachmentHistory(ctx, volume)
			require.NoError(t, err)
			require.Equal(t, string(node.UID), published.LastSuccessfulNodeUID)
			require.True(t, cephHistoryHasObservedAuthority(published))

			// Reclaim: the old PV and claim are gone; the successor is not yet present.
			require.NoError(t, kube.CoreV1().PersistentVolumes().Delete(ctx, pv.Name, metav1.DeleteOptions{}))
			require.NoError(t, kube.CoreV1().PersistentVolumeClaims(pvc.Namespace).Delete(ctx, pvc.Name, metav1.DeleteOptions{}))
			wire.mu.Lock()
			switch mode {
			case "gap-detached":
				delete(wire.disks, 41)
			case "gap-unproven":
				delete(wire.disks, 41)
				wire.failMethod = "one.vm.info"
			}
			wire.mu.Unlock()
			reconciler := NewAttachmentReconciler(server)
			reconciler.orphanGrace = time.Nanosecond
			if mode != "no-gap-replace" {
				require.NoError(t, reconciler.ReconcileOnce(ctx))
				after, err := server.readAttachmentHistory(ctx, volume)
				require.NoError(t, err)
				_, cached := driver.volumeHistory.Get(volume)
				if mode == "gap-detached" {
					require.Equal(t, VolumeHistoryRecord{}, after, "proven release keeps ordinary cleanup")
					require.False(t, cached)
					return
				}
				require.Equal(t, published, after, "gap pass must retain identity while release is unproven")
				require.True(t, cached)
			}
			wire.mu.Lock()
			require.Empty(t, wire.mutations, "gap handling must not detach")
			wire.failMethod = ""
			wire.mu.Unlock()
			switch mode {
			case "gap-unproven":
				require.NoError(t, reconciler.ReconcileOnce(ctx))
				cleared, err := server.readAttachmentHistory(ctx, volume)
				require.NoError(t, err)
				require.Equal(t, VolumeHistoryRecord{}, cleared, "cleanup resumes once release is proven")
				return
			case "gap-released-later":
				require.NoError(t, reconciler.ReconcileOnce(ctx))
				still, err := server.readAttachmentHistory(ctx, volume)
				require.NoError(t, err)
				require.Equal(t, published, still)
				wire.mu.Lock()
				delete(wire.disks, 41)
				wire.mu.Unlock()
				require.NoError(t, reconciler.ReconcileOnce(ctx))
				cleared, err := server.readAttachmentHistory(ctx, volume)
				require.NoError(t, err)
				require.Equal(t, VolumeHistoryRecord{}, cleared)
				_, cached := driver.volumeHistory.Get(volume)
				require.False(t, cached)
				return
			}

			pv, pvc = pv.DeepCopy(), pvc.DeepCopy()
			pv.Name, pv.UID, pv.ResourceVersion = "rebound-static-pv", "rebound-static-pv-uid", ""
			pvc.Name, pvc.UID, pvc.ResourceVersion = "rebound-static-pvc", "rebound-static-pvc-uid", ""
			pv.Spec.ClaimRef.Name, pv.Spec.ClaimRef.UID = pvc.Name, pvc.UID
			pvc.Spec.VolumeName = pv.Name
			delete(pv.Annotations, annotationBackend)
			pv.Spec.CSI.VolumeAttributes = map[string]string{annotationBackend: "Ceph", paramPVName: pv.Name, paramPVCName: pvc.Name, paramPVCNamespace: pvc.Namespace}
			_, err = kube.CoreV1().PersistentVolumes().Create(ctx, pv, metav1.CreateOptions{})
			require.NoError(t, err)
			_, err = kube.CoreV1().PersistentVolumeClaims(pvc.Namespace).Create(ctx, pvc, metav1.CreateOptions{})
			require.NoError(t, err)
			publish.VolumeContext = pv.Spec.CSI.VolumeAttributes

			if mode == "gap-same-node" {
				reply, err := client.ControllerPublishVolume(ctx, publish)
				require.NoError(t, err)
				require.Equal(t, "onecsi-7", reply.PublishContext[publishContextDeviceSerial])
				require.Equal(t, pv.Name, reply.PublishContext[paramPVName])
				rebound, err := server.readAttachmentHistory(ctx, volume)
				require.NoError(t, err)
				require.Equal(t, pv.Name, rebound.PVName)
				require.Equal(t, string(node.UID), rebound.LastSuccessfulNodeUID)
				wire.mu.Lock()
				defer wire.mu.Unlock()
				require.Empty(t, wire.mutations)
				return
			}

			// Same-name Node replacement while OpenNebula still holds the predecessor's disk.
			setReplacementHistoryVersion(t, driver)
			require.NoError(t, kube.CoreV1().Nodes().Delete(ctx, node.Name, metav1.DeleteOptions{}))
			newNode := node.DeepCopy()
			newNode.UID, newNode.ResourceVersion = "rebound-replacement-node", ""
			newNode.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Minute))
			_, err = kube.CoreV1().Nodes().Create(ctx, newNode, metav1.CreateOptions{})
			require.NoError(t, err)
			pod := activePodForPVC("replacement", pvc.Name, node.Name)
			pod.Namespace, pod.UID = pvc.Namespace, "rebound-replacement-pod"
			pod.CreationTimestamp = metav1.Now()
			pod.Status.Phase = corev1.PodPending
			setPremountKubeletFixtureStatus(pod, "ContainerCreating")
			_, err = kube.CoreV1().Pods(pod.Namespace).Create(ctx, pod, metav1.CreateOptions{})
			require.NoError(t, err)
			_, err = kube.StorageV1().VolumeAttachments().Create(ctx, replacementPublishVA(pv, newNode), metav1.CreateOptions{})
			require.NoError(t, err)

			reply, err := client.ControllerPublishVolume(ctx, publish)
			require.Equal(t, codes.Unavailable, status.Code(err), "replacement must not inherit the predecessor attachment: %v", err)
			require.ErrorContains(t, err, "current Kubernetes Node UID does not match the retained attachment")
			require.Nil(t, reply)
			observed, err := server.readAttachmentHistory(ctx, volume)
			require.NoError(t, err)
			require.Equal(t, string(node.UID), observed.LastSuccessfulNodeUID)
			require.NotEqual(t, string(newNode.UID), observed.LastSuccessfulNodeUID)
			require.Nil(t, observed.PendingReplacementAttach)
			wire.mu.Lock()
			defer wire.mu.Unlock()
			require.Empty(t, wire.mutations)
			require.Equal(t, 128, wire.disks[41])
		})
	}
}

// Records without observed Ceph replacement identity keep the ordinary PV-less
// cleanup, even while the provider still reports an attachment for the handle.
func TestPVlessHistoryCleanupUnchangedWithoutCephAuthority(t *testing.T) {
	for _, mode := range []string{"local", "ceph-bootstrapped", "ceph-without-node-uid"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			const volume = "volume-test"
			driver := newStickyTestDriver(t, newReadyNode("node-old", true))
			driver.PluginConfig.OverrideVal(config.StuckAttachmentReconcilerEnabledVar, true)
			provider, wire := nodeAttachmentProvider(t)
			wire.mu.Lock()
			wire.ceph = mode != "local"
			wire.mu.Unlock()
			server := NewControllerServer(driver, provider, nil)
			_, err := driver.volumeHistory.Upsert(ctx, volume, func(record *VolumeHistoryRecord) {
				record.Backend = "local"
				record.EvidenceSource = volumeHistoryEvidenceSourceObserved
				if mode == "ceph-bootstrapped" {
					record.Backend = "ceph"
					record.EvidenceSource = volumeHistoryEvidenceSourceBootstrap
					record.Bootstrapped = true
				}
				record.LastSuccessfulNodeName, record.LastSuccessfulNodeUID = "node-old", "node-old-uid"
				if mode == "ceph-without-node-uid" {
					record.Backend, record.LastSuccessfulNodeUID = "ceph", ""
				}
				record.LastSuccessfulOpenNebulaVMID, record.LastSuccessfulImageID = 41, 7
				record.LastSuccessfulPublishTime = time.Now().UTC()
			})
			require.NoError(t, err)
			seeded, err := server.readAttachmentHistory(ctx, volume)
			require.NoError(t, err)
			if mode == "ceph-without-node-uid" {
				require.True(t, cephHistoryHasObservedAuthority(seeded))
				require.Empty(t, seeded.LastSuccessfulNodeUID)
			} else {
				require.Equal(t, "node-old-uid", seeded.LastSuccessfulNodeUID)
				require.False(t, cephHistoryHasObservedAuthority(seeded))
			}

			require.NoError(t, NewAttachmentReconciler(server).ReconcileOnce(ctx))
			cleared, err := server.readAttachmentHistory(ctx, volume)
			require.NoError(t, err)
			require.Equal(t, VolumeHistoryRecord{}, cleared)
			wire.mu.Lock()
			defer wire.mu.Unlock()
			require.Empty(t, wire.mutations)
			require.Equal(t, 256, wire.disks[41], "provider still reports the attachment")
		})
	}
}

// The PV-gap release proof must be global and positive. A stale or partial
// initial census plus a retired recorded VM is not proof while another VM owns
// the pinned image or its ownership readback is unknown; a verified global
// release or an authoritatively deleted image still allows ordinary cleanup.
func TestPVlessCephHistoryRequiresGlobalReleaseProof(t *testing.T) {
	for _, mode := range []string{
		"old-vm-gone-other-owner", // partial census, VM 41 retired, VM 43 owns image 7: retained until VM 43 releases
		"old-vm-gone-image-lag",   // VM 41 retired but the image still records it as owner: retained
		"unknown-image-readback",  // image readback unavailable: retained until it is readable
		"image-deleted",           // pinned image authoritatively gone with no disk references: cleared
		"owner-during-pinned-read",
		"owner-during-handle-lookup",
		"global-release", // zero owners and VM 41 verified free of the image: cleared
		"image-zero-released",
		"image-zero-deleted",
		"image-zero-omitted",
	} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			const volume = "volume-test"
			pv, pvc := newLocalPVAndPVC(volume, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
				annotationBackend: "ceph", annotationDatastoreID: "100",
			})
			pv.Status.Phase = corev1.VolumeBound
			pv.Spec.Capacity = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("128Mi")}
			pvc.Status.Phase = corev1.ClaimBound
			pvc.Spec.AccessModes = pv.Spec.AccessModes
			pvc.Spec.Resources.Requests = pv.Spec.Capacity.DeepCopy()
			pvc.Status.Capacity = pv.Spec.Capacity.DeepCopy()
			node := newReadyNode("node-old", true)
			driver := newStickyTestDriver(t, pv, pvc, node)
			driver.nodeID = node.Name
			driver.featureGates = defaultFeatureGates()
			driver.PluginConfig.OverrideVal(config.StuckAttachmentReconcilerEnabledVar, true)
			var protocol *nodeAttachmentProtocol
			var partialCensus, ownerDuringPinnedRead atomic.Bool
			var censusReads atomic.Int32
			provider, wire := nodeAttachmentProvider(t, func(method string, _ context.Context) {
				if method == "one.vm.info" && ownerDuringPinnedRead.CompareAndSwap(true, false) {
					protocol.mu.Lock()
					protocol.disks[43] = 128
					protocol.vmNames[43] = "node-other"
					protocol.mu.Unlock()
				}
				if !partialCensus.Load() {
					return
				}
				if method == "one.vmpool.info" || method == "one.vmpool.infoextended" {
					censusReads.Add(1)
					return
				}
				// After the inventory census, VM 43 is observed owning the image.
				if censusReads.Load() > 0 &&
					(method == "one.imagepool.info" || (method == "one.image.info" && mode != "owner-during-handle-lookup")) &&
					partialCensus.CompareAndSwap(true, false) {
					protocol.mu.Lock()
					protocol.disks[43] = 128
					protocol.vmNames[43] = "node-other"
					protocol.mu.Unlock()
				}
			})
			protocol = wire
			wire.mu.Lock()
			wire.ceph, wire.version = true, "7.4.0"
			wire.zeroImage = mode == "image-zero-released" || mode == "image-zero-deleted" || mode == "image-zero-omitted"
			wire.disks[41], wire.marker = 128, 128*1024*1024
			wire.vmNames = map[int]string{}
			wire.mu.Unlock()
			server := NewControllerServer(driver, provider, nil)
			kube := driver.kubeRuntime.client.(*fake.Clientset)
			if wire.zeroImage {
				_, err := driver.volumeHistory.Upsert(ctx, volume, func(history *VolumeHistoryRecord) {
					history.Backend = "ceph"
					history.LastSuccessfulNodeName = node.Name
					history.LastSuccessfulNodeUID = string(node.UID)
					history.LastSuccessfulOpenNebulaVMID = 41
					history.LastSuccessfulPublishTime = time.Now()
					if mode != "image-zero-omitted" {
						history.LastSuccessfulDeviceSerial = "onecsi-0"
					}
				})
				require.NoError(t, err)
			} else {
				publish := newPublishReq(volume, node.Name)
				publish.VolumeContext = map[string]string{paramPVName: pv.Name, paramPVCName: pvc.Name, paramPVCNamespace: pvc.Namespace}
				publish.VolumeCapability.GetMount().FsType = "ext4"
				_, err := reviewControllerClient(t, server).ControllerPublishVolume(ctx, publish)
				require.NoError(t, err)
			}
			published, err := server.readAttachmentHistory(ctx, volume)
			require.NoError(t, err)
			require.True(t, cephHistoryHasObservedAuthority(published))
			require.Equal(t, 41, published.LastSuccessfulOpenNebulaVMID)
			if wire.zeroImage {
				require.Zero(t, published.LastSuccessfulImageID)
				if mode != "image-zero-omitted" {
					require.Equal(t, "onecsi-0", published.LastSuccessfulDeviceSerial)
				}
			} else {
				require.Equal(t, 7, published.LastSuccessfulImageID)
			}

			require.NoError(t, kube.CoreV1().PersistentVolumes().Delete(ctx, pv.Name, metav1.DeleteOptions{}))
			require.NoError(t, kube.CoreV1().PersistentVolumeClaims(pvc.Namespace).Delete(ctx, pvc.Name, metav1.DeleteOptions{}))
			wire.mu.Lock()
			switch mode {
			case "old-vm-gone-other-owner":
				delete(wire.disks, 41)
				wire.omitOriginalVM, wire.missingOriginalVM = true, true
				partialCensus.Store(true)
			case "old-vm-gone-image-lag":
				wire.omitOriginalVM, wire.missingOriginalVM = true, true
			case "unknown-image-readback":
				delete(wire.disks, 41)
				wire.failMethod = "one.image.info"
			case "image-deleted", "image-zero-deleted":
				delete(wire.disks, 41)
				wire.missingImage = true
			case "owner-during-pinned-read":
				delete(wire.disks, 41)
				ownerDuringPinnedRead.Store(true)
			case "owner-during-handle-lookup":
				delete(wire.disks, 41)
				partialCensus.Store(true)
			case "global-release", "image-zero-released", "image-zero-omitted":
				delete(wire.disks, 41)
			}
			wire.mu.Unlock()

			reconciler := NewAttachmentReconciler(server)
			pass := func() VolumeHistoryRecord {
				t.Helper()
				require.NoError(t, reconciler.ReconcileOnce(ctx))
				record, err := server.readAttachmentHistory(ctx, volume)
				require.NoError(t, err)
				return record
			}
			if mode == "image-deleted" || mode == "global-release" || mode == "image-zero-released" || mode == "image-zero-deleted" {
				require.Equal(t, VolumeHistoryRecord{}, pass(), "a positive global release proof keeps ordinary cleanup")
				_, cached := driver.volumeHistory.Get(volume)
				require.False(t, cached)
				wire.mu.Lock()
				defer wire.mu.Unlock()
				require.Empty(t, wire.mutations)
				return
			}
			require.Equal(t, published, pass(), "release is not globally proven")
			if mode == "image-zero-omitted" {
				return
			}
			if mode == "old-vm-gone-other-owner" || mode == "owner-during-handle-lookup" {
				require.Positive(t, censusReads.Load())
				require.False(t, partialCensus.Load(), "the other owner must appear after the inventory census")
			}
			if mode == "owner-during-pinned-read" {
				require.False(t, ownerDuringPinnedRead.Load())
			}
			require.Equal(t, published, pass(), "retention is stable while release stays unproven")
			_, cached := driver.volumeHistory.Get(volume)
			require.True(t, cached)

			wire.mu.Lock()
			switch mode {
			case "old-vm-gone-other-owner", "owner-during-pinned-read", "owner-during-handle-lookup":
				delete(wire.disks, 43)
			case "old-vm-gone-image-lag":
				delete(wire.disks, 41)
			case "unknown-image-readback":
				wire.failMethod = ""
			}
			wire.mu.Unlock()
			require.Equal(t, VolumeHistoryRecord{}, pass(), "cleanup resumes once global release is proven")
			wire.mu.Lock()
			defer wire.mu.Unlock()
			require.Empty(t, wire.mutations)
		})
	}
}

func TestProviderAbsenceRejectsHandleRecreatedDuringVMCensus(t *testing.T) {
	for _, proof := range []string{"deleted image", "image-wide release", "retired VM"} {
		t.Run(proof, func(t *testing.T) {
			var wire *nodeAttachmentProtocol
			var recreate atomic.Bool
			provider, protocol := nodeAttachmentProvider(t, func(method string, _ context.Context) {
				if (method == "one.vmpool.infoextended" || method == "one.vmpool.info") && recreate.CompareAndSwap(true, false) {
					wire.mu.Lock()
					wire.hideImageName = true
					wire.extraImages = `<IMAGE><ID>8</ID><NAME>volume-test</NAME></IMAGE>`
					wire.mu.Unlock()
				}
			})
			wire = protocol
			wire.mu.Lock()
			delete(wire.disks, 41)
			wire.missingImage = proof == "deleted image"
			if proof == "retired VM" {
				wire.disks[42] = 128
			}
			wire.mu.Unlock()
			ctx := context.Background()
			verify := func() error {
				switch proof {
				case "deleted image":
					return provider.VerifyVolumeAbsent(ctx, "volume-test", 7, 41)
				case "image-wide release":
					return provider.VerifyVolumeReleased(ctx, "volume-test", 7, 41)
				default:
					return provider.VerifyVolumeAbsentFromVM(ctx, "volume-test", 7, 41)
				}
			}
			require.NoError(t, verify())
			recreate.Store(true)
			require.ErrorContains(t, verify(), "image handle or pinned ID is ambiguous")
			require.False(t, recreate.Load())
			wire.mu.Lock()
			defer wire.mu.Unlock()
			require.Empty(t, wire.mutations)
			if proof == "retired VM" {
				require.Equal(t, 128, wire.disks[42])
			}
		})
	}
}

func TestProviderImageZeroAbsenceChecksVMOwnership(t *testing.T) {
	ctx := context.Background()
	provider, wire := nodeAttachmentProvider(t)
	wire.mu.Lock()
	wire.zeroImage = true
	delete(wire.disks, 41)
	wire.disks[42] = 256
	wire.mu.Unlock()
	require.NoError(t, provider.VerifyVolumeAbsentFromVM(ctx, "volume-test", 0, 41))
	require.Error(t, provider.VerifyVolumeAbsentFromVM(ctx, "volume-test", 0, 42))
	require.Error(t, provider.VerifyVolumeReleased(ctx, "volume-test", 0, 41))
	wire.mu.Lock()
	delete(wire.disks, 42)
	wire.mu.Unlock()
	require.NoError(t, provider.VerifyVolumeReleased(ctx, "volume-test", 0, 41))
}
