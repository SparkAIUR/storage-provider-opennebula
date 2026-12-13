package driver

import (
	"context"
	"fmt"
	"testing"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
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
