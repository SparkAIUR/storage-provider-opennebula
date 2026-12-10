package driver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func TestHistoricalOwnershipSoftDowngradeVsHardProtections(t *testing.T) {
	ctx := context.Background()
	pv, pvc := newLocalPVAndPVC("vol-soft", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pv.Annotations[annotationLastAttachedNode] = "node-a"
	pvc.Spec.VolumeName = pv.Name
	nodeA := newReadyNode("node-a", true)
	nodeA.Labels = map[string]string{corev1.LabelHostname: "host-a"}
	nodeB := newReadyNode("node-b", true)
	driver := newStickyTestDriver(t, pv, pvc, nodeA, nodeB)
	server := NewControllerServer(driver, nil, nil)

	// Inactive protections -> soft PreferredNode, NOT hard-protected.
	decision, err := server.localRWOProtectionDecision(ctx, "vol-soft", "node-b")
	require.NoError(t, err)
	assert.False(t, decision.Protected)
	assert.Empty(t, decision.RequiredNode)
	assert.Equal(t, "node-a", decision.PreferredNode)
	assert.Equal(t, placementDecisionPreferred, decision.PlacementDecision)
	assert.Equal(t, protectionSourceHistoricalOwnership, decision.Source)

	// Webhook respects LastNodePreferenceEnabled=false when placement is soft.
	driver.PluginConfig.OverrideVal(config.LastNodePreferenceEnabledVar, false)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "app-0", Namespace: pvc.Namespace},
		Spec: corev1.PodSpec{Volumes: []corev1.Volume{{
			Name:         "data",
			VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name}},
		}}},
	}
	patch, _, err := NewLastNodePreferenceWebhook(driver).buildPatch(ctx, pod)
	require.NoError(t, err)
	assert.Empty(t, patch)

	// Active maintenanceMode hard-pins.
	driver.maintenanceMode = NewMaintenanceModeManager(driver, "default")
	driver.maintenanceMode.setState(true, true, false)
	decision, err = server.localRWOProtectionDecision(ctx, "vol-soft", "node-b")
	require.NoError(t, err)
	assert.True(t, decision.Protected)
	assert.Equal(t, "node-a", decision.RequiredNode)
	assert.Equal(t, protectionReasonMaintenance, decision.Reason)
	driver.maintenanceMode.setState(false, false, false)

	// Active LocalRWOAutoProtection with cordoned owner hard-pins.
	nodeA.Spec.Unschedulable = true
	_, err = driver.kubeRuntime.client.CoreV1().Nodes().Update(ctx, nodeA, metav1.UpdateOptions{})
	require.NoError(t, err)
	driver.featureGates.LocalRWOAutoProtection = true
	decision, err = server.localRWOProtectionDecision(ctx, "vol-soft", "node-b")
	require.NoError(t, err)
	assert.True(t, decision.Protected)
	assert.Equal(t, "node-a", decision.RequiredNode)
	assert.Equal(t, protectionReasonAutomaticMaintenance, decision.Reason)
}

func TestCrossNodeOverrideHonoredOnOldNodeDetachAndSameNodePublish(t *testing.T) {
	ctx := context.Background()
	pv, pvc := newLocalPVAndPVC("vol-override-old", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pv.Annotations[annotationLastAttachedNode] = "node-old"
	pv.Annotations[annotationAllowCrossNodeUntil] = time.Now().UTC().Add(10 * time.Minute).Format(time.RFC3339)
	pvc.Spec.VolumeName = pv.Name
	nodeOld := newReadyNode("node-old", true)
	nodeNew := newReadyNode("node-new", true)
	driver := newStickyTestDriver(t, pv, pvc, nodeOld, nodeNew)
	driver.maintenanceMode = NewMaintenanceModeManager(driver, "default")
	driver.maintenanceMode.setState(true, true, false)
	provider := &MockOpenNebulaVolumeProviderTestify{}
	provider.On("VolumeExists", mock.Anything, "vol-override-old").Return(7, 1024, nil)
	provider.On("NodeExists", mock.Anything, "node-old").Return(41, nil)
	provider.On("GetVolumeInNode", mock.Anything, 7, 41).Return("vdb", nil)
	server := NewControllerServer(driver, provider, nil)

	// Even when requestedNode == inferredRequiredNode ("node-old"), OverrideUsed is populated
	// so old-node detach proceeds, while crossNodeMoveOverride stays false on "node-old".
	decision, err := server.localRWOProtectionDecision(ctx, "vol-override-old", "node-old")
	require.NoError(t, err)
	assert.True(t, decision.Protected)
	assert.True(t, decision.OverrideUsed)
	assert.False(t, decision.crossNodeMoveOverride("node-old"))
	assert.True(t, decision.crossNodeMoveOverride("node-new"))

	reconcileDecision := server.evaluateVolumeReconcile(ctx, "node-old", "detach", "vol-override-old")
	assert.Equal(t, VolumeReconcileProceed, reconcileDecision.Action)
}

func TestQueuedForegroundUnpublishRescuesWithoutRecordSafeDetach(t *testing.T) {
	ctx := context.Background()
	pv, pvc := newLocalPVAndPVC("vol-rescue", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pvc.Spec.VolumeName = pv.Name
	node := newReadyNode("node-old", true)
	pod := activePodForPVC("pod-0", pvc.Name, node.Name)
	driver := newStickyTestDriver(t, pv, pvc, node, pod)

	provider := &MockOpenNebulaVolumeProviderTestify{}
	provider.On("VolumeExists", mock.Anything, "vol-rescue").Return(17, 1024, nil)
	provider.On("NodeExists", mock.Anything, "node-old").Return(41, nil)
	provider.On("GetVolumeInNode", mock.Anything, 17, 41).Return("vdb", nil)
	provider.On("InspectVolumeAttachment", mock.Anything, "vol-rescue", "node-old").Return(&opennebula.VolumeAttachmentMetadata{
		VolumeHandle:            "vol-rescue",
		ImageID:                 17,
		ImageName:               "vol-rescue",
		RequestedNode:           "node-old",
		RequestedNodeID:         41,
		AttachedToRequestedNode: true,
		ImageVMIDs:              []int{41},
		DiskRecords: []opennebula.VolumeDiskRecord{{
			NodeName: "node-old",
			NodeID:   41,
			DiskID:   0,
			Target:   "vdb",
		}},
	}, nil).Maybe()

	server := NewControllerServer(driver, provider, &MockSharedFilesystemProviderTestify{})
	driver.hotplugQueue = NewHotplugQueueManager(driver.kubeRuntime, "default", driver.metrics, 5*time.Second, time.Second)
	driver.hotplugQueue.Configure(true, 0, 0, 0, server.validateHotplugQueueRequest)

	// Background detach sees Paused cleanly.
	bgErr := driver.hotplugQueue.Run(ctx, "node-old", "detach", "vol-rescue", hotplugQueuePriorityBackground, func(context.Context) error {
		t.Fatal("background paused detach should not execute fn")
		return nil
	})
	var pausedErr *HotplugQueuePausedError
	require.ErrorAs(t, bgErr, &pausedErr)
	assert.Equal(t, queueReasonSameNodeReuseRequired, pausedErr.Reason)

	// Foreground ControllerUnpublishVolume rescues cleanly and does NOT record safe detach.
	resp, err := reviewControllerClient(t, server).ControllerUnpublishVolume(ctx, &csi.ControllerUnpublishVolumeRequest{
		VolumeId: "vol-rescue",
		NodeId:   "node-old",
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
	provider.AssertNotCalled(t, "DetachVolume", mock.Anything, mock.Anything, mock.Anything)
	history, ok := driver.volumeHistory.Get("vol-rescue")
	assert.True(t, !ok || history.LastSafeDetachTime.IsZero())
}

func TestHotplugQueueCoalescedWaiterTimeoutDoesNotCancelSibling(t *testing.T) {
	queue := NewHotplugQueueManager(nil, "", NewDriverMetrics("test", "test"), 2*time.Second, 0)
	queue.Configure(true, 0, 0, 2*time.Second, nil)

	// Block node queue so both duplicate requests wait behind blocker.
	blockerStarted := make(chan struct{})
	releaseBlocker := make(chan struct{})
	blockerDone := make(chan error, 1)
	go func() {
		blockerDone <- queue.Run(context.Background(), "node-a", "attach", "vol-blocker", hotplugQueuePriorityNormal, func(context.Context) error {
			close(blockerStarted)
			<-releaseBlocker
			return nil
		})
	}()
	<-blockerStarted

	ctx1, cancel1 := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel1()
	errCh1 := make(chan error, 1)
	errCh2 := make(chan error, 1)

	go func() {
		errCh1 <- queue.Run(ctx1, "node-a", "attach", "vol-1", hotplugQueuePriorityNormal, func(runCtx context.Context) error {
			return runCtx.Err()
		})
	}()
	require.Eventually(t, func() bool {
		return queue.Snapshot()["node-a"].QueuedCount == 1
	}, time.Second, time.Millisecond)

	go func() {
		errCh2 <- queue.Run(context.Background(), "node-a", "attach", "vol-1", hotplugQueuePriorityNormal, func(context.Context) error {
			return errors.New("coalesced caller should reuse primary fn")
		})
	}()
	require.Eventually(t, func() bool {
		snap := queue.Snapshot()["node-a"]
		return len(snap.Queued) == 1 && snap.Queued[0].Coalesced == 1
	}, time.Second, time.Millisecond)

	// Wait for first caller timeout; sibling keeps item queued.
	require.ErrorIs(t, <-errCh1, context.DeadlineExceeded)
	require.Equal(t, 1, queue.Snapshot()["node-a"].QueuedCount)

	close(releaseBlocker)
	require.NoError(t, <-blockerDone)
	require.NoError(t, <-errCh2)

	// Distinguish sub-call DeadlineExceeded from maxActive timeout.
	err := queue.Run(context.Background(), "node-a", "attach", "vol-sub", hotplugQueuePriorityNormal, func(runCtx context.Context) error {
		subCtx, cancel := context.WithTimeout(runCtx, 5*time.Millisecond)
		defer cancel()
		<-subCtx.Done()
		return subCtx.Err()
	})
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	var activeErr *HotplugQueueActiveTimeoutError
	assert.False(t, errors.As(err, &activeErr))
}

func TestLeaderReloadAndMaintenanceLeaderGating(t *testing.T) {
	ctx := context.Background()
	staleDriver := newStickyTestDriver(t)
	staleDriver.hotplugGuard.MarkUnhealthyFailure("stale-node", "attach", "vol-stale", time.Minute, false, false, true, false, 1, "timeout")
	require.NoError(t, staleDriver.stickyAttachments.StartGrace(ctx, StickyAttachmentState{
		VolumeID: "vol-stale", NodeID: "stale-node", Backend: "local",
		StartedAt: time.Now(), ExpiresAt: time.Now().Add(time.Minute), GraceSeconds: 60,
	}))
	// Delete ConfigMap directly so LoadFromConfigMap observes NotFound.
	client := staleDriver.kubeRuntime.client.(*fake.Clientset)
	require.NoError(t, client.CoreV1().ConfigMaps("default").Delete(ctx, stickyAttachmentStateConfigMapName, metav1.DeleteOptions{}))

	staleDriver.reloadLeaderState(ctx)
	_, stillSticky := staleDriver.stickyAttachments.Get("vol-stale")
	assert.False(t, stillSticky)
	assert.Empty(t, staleDriver.hotplugGuard.Snapshot())

	// Non-leader MaintenanceModeManager syncs read-only Active flag but does not write ConfigMaps.
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: hotplugStateConfigMapName, Namespace: "default"},
		Data:       map[string]string{maintenanceModeKey: "false", maintenanceReadyKey: "true"},
	}
	_, err := client.CoreV1().ConfigMaps("default").Create(ctx, cm, metav1.CreateOptions{})
	require.NoError(t, err)

	staleDriver.controllerLeadership = &ControllerLeadership{enabled: true}
	staleDriver.maintenanceMode = NewMaintenanceModeManager(staleDriver, "default")
	writes := 0
	client.PrependReactor("*", "configmaps", func(action ktesting.Action) (bool, kruntime.Object, error) {
		if action.GetVerb() != "get" {
			writes++
		}
		return false, nil, nil
	})
	require.NoError(t, staleDriver.maintenanceMode.Reconcile(ctx))
	assert.Equal(t, 0, writes)

	// When leader runs Reconcile after ready keys are already cleared, it skips no-op PATCHes.
	staleDriver.controllerLeadership.isLeader.Store(true)
	require.NoError(t, client.CoreV1().ConfigMaps("default").Delete(ctx, hotplugStateConfigMapName, metav1.DeleteOptions{}))
	writes = 0
	_, err = client.CoreV1().ConfigMaps("default").Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: hotplugStateConfigMapName, Namespace: "default"},
		Data:       map[string]string{maintenanceModeKey: "false"},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	writes = 0
	require.NoError(t, staleDriver.maintenanceMode.Reconcile(ctx))
	assert.Equal(t, 0, writes)

	// SetOnStartedLeading runs before IsLeader becomes true.
	leadership := &ControllerLeadership{enabled: true}
	var sawLeaderDuringHook bool
	leadership.SetOnStartedLeading(func(context.Context) {
		sawLeaderDuringHook = leadership.IsLeader()
	})
	leadership.runStartedLeadingHook(ctx)
	assert.False(t, sawLeaderDuringHook)
}

func TestStateManagersPostPersistAndIsolationAndPruning(t *testing.T) {
	ctx := context.Background()
	driver := newStickyTestDriver(t)
	client := driver.kubeRuntime.client.(*fake.Clientset)

	// Inject ConfigMap write error: sticky/quarantine/hostArtifact do not mutate in-memory maps.
	failWrites := true
	client.PrependReactor("create", "configmaps", func(ktesting.Action) (bool, kruntime.Object, error) {
		if failWrites {
			return true, nil, errors.New("injected cm write error")
		}
		return false, nil, nil
	})
	require.Error(t, driver.stickyAttachments.StartGrace(ctx, StickyAttachmentState{
		VolumeID: "v1", NodeID: "n1", StartedAt: time.Now(), ExpiresAt: time.Now().Add(time.Minute), GraceSeconds: 60,
	}))
	_, ok := driver.stickyAttachments.Get("v1")
	assert.False(t, ok)

	_, _, err := driver.volumeQuarantine.MarkFailure(ctx, VolumeQuarantineState{VolumeID: "v1", Reason: "r", RequestedNode: "n1"}, 1, time.Minute)
	require.Error(t, err)
	assert.Empty(t, driver.volumeQuarantine.Snapshot())

	_, _, err = driver.hostArtifactQuarantine.MarkFailure(ctx, HostArtifactQuarantineState{Key: "k1", VolumeID: "v1"}, 1, time.Minute)
	require.Error(t, err)
	assert.Empty(t, driver.hostArtifactQuarantine.Snapshot())
	failWrites = false

	// Malformed unrelated device report is ignored while malformed target report fails closed.
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: localDeviceStateConfigMapName, Namespace: "default"},
		Data: map[string]string{
			"node-a.other-vol": "{bad-json",
		},
	}
	_, err = client.CoreV1().ConfigMaps("default").Create(ctx, cm, metav1.CreateOptions{})
	require.NoError(t, err)
	_, active, err := driver.volumeRepairState.GetCurrent(ctx, "vol-target")
	require.NoError(t, err)
	assert.False(t, active)

	cm.Data["node-a.vol-target"] = "{bad-json"
	_, err = client.CoreV1().ConfigMaps("default").Update(ctx, cm, metav1.UpdateOptions{})
	require.NoError(t, err)
	_, _, err = driver.volumeRepairState.GetCurrent(ctx, "vol-target")
	require.Error(t, err)

	// PodUIDExistsOnNode filters by spec.nodeName field selector.
	var sawFieldSelector string
	client.PrependReactor("list", "pods", func(action ktesting.Action) (bool, kruntime.Object, error) {
		listAction := action.(ktesting.ListAction)
		sawFieldSelector = listAction.GetListRestrictions().Fields.String()
		return false, nil, nil
	})
	exists, err := driver.kubeRuntime.PodUIDExistsOnNode(ctx, "node-a", "uid-missing")
	require.NoError(t, err)
	assert.False(t, exists)
	assert.Equal(t, "spec.nodeName=node-a", sawFieldSelector)

	// VolumeHistoryManager.writeLocks cleans up entries after release.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			release, lockErr := driver.volumeHistory.lockWrite(ctx, "vol-lock")
			require.NoError(t, lockErr)
			release()
		}()
	}
	wg.Wait()
	driver.volumeHistory.mu.RLock()
	assert.Empty(t, driver.volumeHistory.writeLocks)
	driver.volumeHistory.mu.RUnlock()

	// cleanupStaleDriverState prunes expired quarantine + retired hotplug-queue-state snapshot annotation.
	_, _, err = driver.volumeQuarantine.MarkFailure(ctx, VolumeQuarantineState{VolumeID: "vol-gone", Reason: "r", RequestedNode: "n1"}, 1, time.Minute)
	require.NoError(t, err)
	queueCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:        hotplugQueueStateConfigMapName,
			Namespace:   "default",
			Annotations: map[string]string{hotplugSnapshotAnnotationKey("retired-node"): "snap-1"},
		},
		Data: map[string]string{"retired-node": `{}`},
	}
	_, err = client.CoreV1().ConfigMaps("default").Create(ctx, queueCM, metav1.CreateOptions{})
	require.NoError(t, err)

	reconciler := NewAttachmentReconciler(NewControllerServer(driver, nil, nil))
	reconciler.cleanupStaleDriverState(ctx, map[string]*corev1.PersistentVolume{}, map[string]struct{}{"live-node": {}}, nil)
	assert.Empty(t, driver.volumeQuarantine.Snapshot())
	updatedQueueCM, err := client.CoreV1().ConfigMaps("default").Get(ctx, hotplugQueueStateConfigMapName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.NotContains(t, updatedQueueCM.Data, "retired-node")
	assert.NotContains(t, updatedQueueCM.Annotations, hotplugSnapshotAnnotationKey("retired-node"))

	// DeleteVolume clears manager entries.
	provider := &MockOpenNebulaVolumeProviderTestify{}
	provider.On("DeleteVolume", mock.Anything, "vol-del").Return(nil).Once()
	server := NewControllerServer(driver, provider, nil)
	_, err = driver.volumeHistory.Upsert(ctx, "vol-del", func(r *VolumeHistoryRecord) { r.Backend = "local" })
	require.NoError(t, err)
	_, err = server.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: "vol-del"})
	require.NoError(t, err)
	_, hasHist := driver.volumeHistory.Get("vol-del")
	assert.False(t, hasHist)
	_ = json.Marshal // keep encoding/json clean
}

func TestControllerRPCAndContextErrorClassification(t *testing.T) {
	ctx := context.Background()
	driver := newStickyTestDriver(t)
	provider := &MockOpenNebulaVolumeProviderTestify{}
	shared := &MockSharedFilesystemProviderTestify{}
	server := NewControllerServer(driver, provider, shared)

	// ControllerPublishVolume NodeExists RPC error -> Unavailable; VMNotFound -> NotFound.
	provider.On("VolumeExists", mock.Anything, "vol-1").Return(10, 1024, nil)
	provider.On("NodeExists", mock.Anything, "node-rpc-err").Return(-1, errors.New("xmlrpc transport reset")).Once()
	_, err := server.ControllerPublishVolume(ctx, &csi.ControllerPublishVolumeRequest{
		VolumeId:         "vol-1",
		NodeId:           "node-rpc-err",
		VolumeCapability: newPublishReq("vol-1", "node-rpc-err").VolumeCapability,
	})
	assert.Equal(t, codes.Unavailable, status.Code(err))

	provider.On("NodeExists", mock.Anything, "node-missing").Return(-1, fmt.Errorf("missing: %w", &opennebula.VMNotFoundError{Name: "node-missing"})).Once()
	_, err = server.ControllerPublishVolume(ctx, &csi.ControllerPublishVolumeRequest{
		VolumeId:         "vol-1",
		NodeId:           "node-missing",
		VolumeCapability: newPublishReq("vol-1", "node-missing").VolumeCapability,
	})
	assert.Equal(t, codes.NotFound, status.Code(err))

	// ValidateVolumeCapabilities distinguishes RPC errors vs NotFound.
	provider.On("VolumeExists", mock.Anything, "vol-rpc").Return(-1, -1, errors.New("xmlrpc timeout")).Once()
	_, err = server.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId:           "vol-rpc",
		VolumeCapabilities: []*csi.VolumeCapability{newPublishReq("vol-rpc", "n1").VolumeCapability},
	})
	assert.Equal(t, codes.Unavailable, status.Code(err))

	provider.On("VolumeExists", mock.Anything, "vol-missing").Return(-1, -1, opennebula.ErrVolumeNotFound).Once()
	_, err = server.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId:           "vol-missing",
		VolumeCapabilities: []*csi.VolumeCapability{newPublishReq("vol-missing", "n1").VolumeCapability},
	})
	assert.Equal(t, codes.NotFound, status.Code(err))

	shared.On("ValidateSharedVolume", mock.Anything, "cephfs:101:subvol").Return((*opennebula.SharedVolumeMetadata)(nil), errors.New("mds unreachable")).Once()
	_, err = server.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId:           "cephfs:101:subvol",
		VolumeCapabilities: []*csi.VolumeCapability{newPublishReq("cephfs:101:subvol", "n1").VolumeCapability},
	})
	assert.Equal(t, codes.Unavailable, status.Code(err))

	// ControllerUnpublishVolume preserves context.Canceled.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	provider.On("VolumeExists", mock.Anything, "vol-cancel").Return(-1, -1, context.Canceled).Once()
	_, err = server.ControllerUnpublishVolume(canceledCtx, &csi.ControllerUnpublishVolumeRequest{
		VolumeId: "vol-cancel",
		NodeId:   "node-a",
	})
	assert.Equal(t, codes.Canceled, status.Code(err))

	// unsupportedRWXError mentions CephFS cleanly.
	rwxErr := unsupportedRWXError(csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER, nil)
	assert.Contains(t, rwxErr.Error(), "CephFS")
	assert.NotContains(t, rwxErr.Error(), "does not provide a shared-filesystem publish path")
}
