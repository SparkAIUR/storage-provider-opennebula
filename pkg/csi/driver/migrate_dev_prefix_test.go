package driver

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func TestPublishDevPrefixMigrationAndTransferQuarantine(t *testing.T) {
	const volume, node = "legacy-volume", "node-161"
	const annotation = "storage-provider.opennebula.sparkaiur.io/migrate-dev-prefix"
	for _, tc := range []struct {
		name, pv, claim, state string
		migrate                bool
	}{
		{"PV", "sd", "", "HOTPLUG_PROLOG", true},
		{"PVC", "", "sd", "HOTPLUG_EPILOG", true},
		{"unannotated", "", "", "HOTPLUG_EPILOG_POWEROFF", false},
		{"invalid", "vd", "true", "HOTPLUG", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pv, pvc := newLocalPVAndPVC(volume, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
			if tc.pv != "" {
				pv.Annotations[annotation] = tc.pv
			}
			if tc.claim != "" {
				pvc.Annotations[annotation] = tc.claim
			}
			driver := newStickyTestDriver(t, pv, pvc)
			provider := new(MockOpenNebulaVolumeProviderTestify)
			provider.On("VolumeExists", mock.Anything, volume).Return(233, volumeSize, nil)
			provider.On("NodeExists", mock.Anything, node).Return(161, nil)
			provider.On("GetVolumeInNode", mock.Anything, 233, 161).Return("", opennebula.ErrAttachmentNotFound)
			// A wrapped transfer takes precedence over stale host diagnostics.
			transfer := &opennebula.HotplugTransferInProgressError{LCMState: tc.state, Cause: context.DeadlineExceeded}
			conflict := &opennebula.HostArtifactConflictError{
				Classification: opennebula.HostArtifactConflictClassification,
				Target:         opennebula.HostArtifactAttachmentTarget{VolumeHandle: volume, ImageID: 233, VMID: 161, NodeName: node, DiskID: 2, LVName: "lv-one-161-2"},
				Cause:          fmt.Errorf("pending transfer: %w", transfer),
			}
			var requested bool
			provider.On("AttachVolume", mock.Anything, volume, node, false, mock.Anything).Run(func(args mock.Arguments) {
				ctx := args.Get(0).(context.Context)
				requested = opennebula.DevPrefixMigrationRequested(ctx, volume)
			}).Return(conflict).Once()
			cs := NewControllerServer(driver, provider, &MockSharedFilesystemProviderTestify{})
			req := newPublishReq(volume, node)
			req.VolumeContext = map[string]string{"devPrefix": "vd", annotation: "sd"}
			_, err := cs.ControllerPublishVolume(t.Context(), req)
			require.Equal(t, codes.Unavailable, status.Code(err), "%v", err)
			require.ErrorContains(t, err, tc.state)
			require.Equal(t, tc.migrate, requested)
			require.Equal(t, "vd", req.VolumeContext["devPrefix"])
			require.Empty(t, driver.volumeQuarantine.Snapshot())
			require.Empty(t, driver.hostArtifactQuarantine.Snapshot())
			provider.AssertExpectations(t)
		})
	}
}

func TestUnpublishActiveTransferSkipsDriftQuarantine(t *testing.T) {
	const volume, node = "vol-detaching", "node-old"
	pv, pvc := newLocalPVAndPVC(volume, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	driver := newStickyTestDriver(t, pv, pvc, newReadyNode(node, true))
	provider := new(MockOpenNebulaVolumeProviderTestify)
	provider.On("VolumeExists", mock.Anything, volume).Return(489, volumeSize, nil)
	provider.On("NodeExists", mock.Anything, node).Return(160, nil)
	provider.On("GetVolumeInNode", mock.Anything, 489, 160).Return("sdd", nil)
	transfer := &opennebula.HotplugTransferInProgressError{LCMState: "HOTPLUG_EPILOG_POWEROFF", Cause: context.DeadlineExceeded}
	provider.On("DetachVolume", mock.Anything, volume, node).Return(fmt.Errorf("detach: %w", transfer)).Once()
	cs := NewControllerServer(driver, provider, &MockSharedFilesystemProviderTestify{})
	_, err := cs.ControllerUnpublishVolume(t.Context(), &csi.ControllerUnpublishVolumeRequest{VolumeId: volume, NodeId: node})
	require.Equal(t, codes.Unavailable, status.Code(err), "%v", err)
	require.ErrorContains(t, err, transfer.LCMState)
	require.Empty(t, driver.volumeQuarantine.Snapshot())
	require.Empty(t, driver.hostArtifactQuarantine.Snapshot())
	require.Empty(t, driver.hotplugGuard.Snapshot())
	provider.AssertExpectations(t)
}

func TestQuarantinePhysicalHoldSurvivesVolumeDeletion(t *testing.T) {
	ctx := t.Context()
	d := newStickyTestDriver(t)
	server := NewControllerServer(d, nil, nil)
	m := d.hostArtifactQuarantine
	state, _, err := m.MarkFailure(ctx, HostArtifactQuarantineState{Key: "vm-11.disk-2", VolumeID: "a", VMID: 11, DiskID: 2, NodeName: "node", LVName: "lv-one-11-2"}, 1, time.Hour)
	require.NoError(t, err)
	require.NoError(t, server.cleanupDeletedVolumeState(ctx, "a"))
	r := &AttachmentReconciler{server: server}
	r.cleanupStaleDriverState(ctx, nil, nil, nil)
	require.NoError(t, m.LoadFromConfigMap(ctx))
	require.Equal(t, state, m.Snapshot()[state.Key])
	renewed := state
	renewed.VolumeID = "b"
	require.NoError(t, m.Set(ctx, state.Key, renewed))
	removed, err := m.removeObserved(ctx, state.Key, state)
	require.NoError(t, err)
	require.False(t, removed)
	require.NoError(t, m.ClearByVolume(ctx, "a"))
	require.NoError(t, m.LoadFromConfigMap(ctx))
	require.Equal(t, renewed, m.Snapshot()[state.Key])
}

func TestHotplugQueueExecutionBudget(t *testing.T) {
	for _, mode := range []string{"validator", "lock", "cancel", "readback"} {
		t.Run(mode, func(t *testing.T) {
			m := NewHotplugQueueManager(nil, "", NewDriverMetrics("test", "test"), time.Second, time.Second)
			locks := NewOperationLocks()
			release := locks.Acquire("b")
			defer release()
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			deadline, _ := ctx.Deadline()
			limit := 30 * time.Millisecond
			if mode == "readback" {
				limit = 0
			}
			m.Configure(false, 0, 0, limit, func(run context.Context, _, _, _ string) HotplugQueueValidation {
				if mode == "validator" {
					<-run.Done()
				}
				return HotplugQueueValidation{}
			})
			done := make(chan struct{})
			err := m.Run(ctx, "node", "attach", "vol", hotplugQueuePriorityNormal, func(run context.Context) error {
				defer close(done)
				if mode == "readback" {
					end, ok := run.Deadline()
					if !ok || !end.Before(deadline) {
						return fmt.Errorf("no readback budget")
					}
					return nil
				}
				if mode == "cancel" {
					cancel()
				}
				unlock, err := locks.AcquireContext(run, "a", "b")
				if err == nil {
					unlock()
					return fmt.Errorf("unexpected acquisition")
				}
				return err
			})
			switch mode {
			case "readback":
				require.NoError(t, err)
			case "cancel":
				require.ErrorIs(t, err, context.Canceled)
				select {
				case <-done:
				case <-time.After(time.Second):
					t.Fatal("owner still blocked")
				}
			default:
				require.ErrorAs(t, err, new(*HotplugQueueActiveTimeoutError))
			}
			unlock, ok := locks.TryAcquire("a")
			require.True(t, ok)
			unlock()
		})
	}
}

func TestQuarantineClearByVolumePreservesReusedSlot(t *testing.T) {
	ctx := t.Context()
	client := fake.NewSimpleClientset()
	m := NewHostArtifactQuarantineManager(&KubeRuntime{enabled: true, client: client}, "default")
	old := HostArtifactQuarantineState{Key: "vm-11.disk-2", VMID: 11, DiskID: 2, VolumeID: "a", ExpiresAt: time.Now().UTC().Add(-time.Minute)}
	require.NoError(t, m.Set(ctx, old.Key, old))
	replacement := old
	replacement.VolumeID = "b"
	replacement.Classification = opennebula.HostArtifactConflictClassification
	replacement.ExpiresAt = time.Now().UTC().Add(time.Hour)
	payload, err := json.Marshal(replacement)
	require.NoError(t, err)
	injected := false
	client.PrependReactor("update", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
		if injected {
			return false, nil, nil
		}
		injected = true
		cm := action.(ktesting.UpdateAction).GetObject().(*corev1.ConfigMap).DeepCopy()
		cm.Data[old.Key] = string(payload)
		require.NoError(t, client.Tracker().Update(corev1.SchemeGroupVersion.WithResource("configmaps"), cm, "default"))
		return true, nil, apierrors.NewConflict(corev1.Resource("configmaps"), cm.Name, fmt.Errorf("slot changed"))
	})
	require.NoError(t, m.ClearByVolume(ctx, old.VolumeID))
	require.True(t, injected)
	require.NoError(t, m.LoadFromConfigMap(ctx))
	require.Equal(t, replacement, m.Snapshot()[old.Key])
}

func TestQuarantinePeerHostClear(t *testing.T) {
	rt := &KubeRuntime{enabled: true, client: fake.NewSimpleClientset()}
	a, b := NewHostArtifactQuarantineManager(rt, "default"), NewHostArtifactQuarantineManager(rt, "default")
	hold, _, err := a.MarkFailure(t.Context(), HostArtifactQuarantineState{Key: "vm-11.disk-2", VMID: 11, DiskID: 2, VolumeID: "vol", NodeName: "worker"}, 1, time.Hour)
	require.NoError(t, err)
	require.NoError(t, b.Clear(t.Context(), hold.Key))
	require.NoError(t, b.ClearByVolume(t.Context(), "vol"))
	cm, err := a.GetConfigMap(t.Context())
	require.NoError(t, err)
	require.Contains(t, cm.Data, hold.Key)
}

func TestQuarantineCleanupReadFailure(t *testing.T) {
	d := newStickyTestDriver(t)
	client := fake.NewSimpleClientset()
	d.volumeQuarantine = NewVolumeQuarantineManager(&KubeRuntime{enabled: true, client: client}, "default")
	client.PrependReactor("get", "configmaps", func(ktesting.Action) (bool, runtime.Object, error) { return true, nil, fmt.Errorf("read refused") })
	server := NewControllerServer(d, nil, nil)
	require.Equal(t, codes.Unavailable, status.Code(server.cleanupDeletedVolumeState(t.Context(), "vol")))
}
