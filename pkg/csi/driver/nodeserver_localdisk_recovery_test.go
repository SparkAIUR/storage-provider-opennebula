package driver

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	mount "k8s.io/mount-utils"
)

type failingCleanupMounter struct {
	*mount.FakeMounter
	unmountErr error
}

func (f *failingCleanupMounter) IsLikelyNotMountPoint(file string) (bool, error) {
	for _, mp := range f.MountPoints {
		if mp.Path == file {
			return false, nil
		}
	}
	return true, nil
}

func (f *failingCleanupMounter) IsMountPoint(file string) (bool, error) {
	notMnt, err := f.IsLikelyNotMountPoint(file)
	return !notMnt, err
}

func (f *failingCleanupMounter) Unmount(target string) error {
	if f.unmountErr != nil {
		return f.unmountErr
	}
	err := f.FakeMounter.Unmount(target)
	filtered := f.MountPoints[:0]
	for _, mp := range f.MountPoints {
		if mp.Path != target {
			filtered = append(filtered, mp)
		}
	}
	f.MountPoints = filtered
	return err
}

func TestLocalDiskSessionStoreAtomicSaveAndCleanupOrder(t *testing.T) {
	store := newLocalDiskSessionStore(t.TempDir())
	session := localDiskSession{
		VolumeID:          "vol-atomic",
		VolumeName:        "sdd",
		StagingTargetPath: phase1StagePath(t, "vol-atomic"),
		DevicePath:        filepath.Join(t.TempDir(), "sdd"),
		FSType:            "ext4",
	}
	require.NoError(t, os.WriteFile(session.DevicePath, nil, 0600))
	require.NoError(t, store.Save(session))

	entries, err := os.ReadDir(store.root)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.NotContains(t, entries[0].Name(), ".tmp")

	loaded, exists, err := store.Load("vol-atomic")
	require.NoError(t, err)
	require.True(t, exists)
	require.Equal(t, session.VolumeID, loaded.VolumeID)

	stagePath := session.StagingTargetPath
	failing := &failingCleanupMounter{
		FakeMounter: mount.NewFakeMounter([]mount.MountPoint{{Path: stagePath, Device: session.DevicePath, Type: "ext4", Opts: []string{"rw"}}}),
		unmountErr:  errors.New("device is busy"),
	}
	err = cleanupLocalDiskStagePath("vol-atomic", stagePath, failing, store)
	require.ErrorIs(t, err, failing.unmountErr)
	_, stillExists, loadErr := store.Load("vol-atomic")
	require.NoError(t, loadErr)
	require.True(t, stillExists, "session file must remain when mount cleanup fails")

	failing.unmountErr = nil
	require.NoError(t, cleanupLocalDiskStagePath("vol-atomic", stagePath, failing, store))
	_, afterExists, loadErr := store.Load("vol-atomic")
	require.NoError(t, loadErr)
	require.False(t, afterExists, "session file must be deleted after mount cleanup succeeds")
}

func TestRecoverLocalDiskSessionFailsClosedOnUnknownPodLiveness(t *testing.T) {
	disk := withTestDiskPath(t)
	device := filepath.Join(disk, "sdd")
	require.NoError(t, os.WriteFile(device, []byte("disk"), 0o600))
	stagePath := t.TempDir()
	targetPath := filepath.Join(t.TempDir(), "pods", "pod-uid-123", "volumes", "kubernetes.io~csi", "pvc-1", "mount")

	for _, scenario := range []string{"api-error", "active-pod", "pod-gone"} {
		t.Run(scenario, func(t *testing.T) {
			client := fake.NewSimpleClientset()
			switch scenario {
			case "api-error":
				client.PrependReactor("list", "pods", func(ktesting.Action) (bool, runtime.Object, error) {
					return true, nil, errors.New("pods.list forbidden")
				})
			case "active-pod":
				client = fake.NewSimpleClientset(&corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{Name: "active", Namespace: "default", UID: "pod-uid-123"},
				})
			}

			ns := getTestNodeServer(nil)
			ns.localDiskSessions = newLocalDiskSessionStore(t.TempDir())
			ns.Driver.featureGates.LocalRWOStaleMountRecovery = true
			ns.Driver.PluginConfig.OverrideVal(config.LocalRWOStaleMountActivePodRecoveryVar, false)
			ns.Driver.kubeRuntime = &KubeRuntime{client: client, enabled: true}

			session := localDiskSession{
				VolumeID:          "vol-recover",
				VolumeName:        "sdd",
				StagingTargetPath: stagePath,
				DevicePath:        device,
				FSType:            "ext4",
				PublishedTargets:  []localDiskPublishedTarget{{TargetPath: targetPath}},
			}
			err := ns.recoverLocalDiskSession(context.Background(), session, "test")
			if scenario == "pod-gone" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.Contains(t, err.Error(), "active-pod local RWO recovery")
			}
		})
	}
}

func TestLocalDiskOperationsReturnAbortedOnLockContention(t *testing.T) {
	ns := getTestNodeServer(nil)
	ns.localDiskSessions = newLocalDiskSessionStore(t.TempDir())
	volumeID := "vol-locked"
	release, acquired := ns.Driver.operationLocks.TryAcquire("localdisk:" + volumeID)
	require.True(t, acquired)
	defer release()

	mountCap := &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{FsType: "ext4"}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}

	_, err := ns.NodeStageVolume(context.Background(), &csi.NodeStageVolumeRequest{
		VolumeId: volumeID, StagingTargetPath: t.TempDir(), VolumeCapability: mountCap,
	})
	require.Equal(t, codes.Aborted, status.Code(err))

	_, err = ns.NodeUnstageVolume(context.Background(), &csi.NodeUnstageVolumeRequest{
		VolumeId: volumeID, StagingTargetPath: t.TempDir(),
	})
	require.Equal(t, codes.Aborted, status.Code(err))

	_, err = ns.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
		VolumeId: volumeID, StagingTargetPath: t.TempDir(), TargetPath: t.TempDir(), VolumeCapability: mountCap,
	})
	require.Equal(t, codes.Aborted, status.Code(err))

	_, err = ns.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{
		VolumeId: volumeID, TargetPath: t.TempDir(),
	})
	require.Equal(t, codes.Aborted, status.Code(err))

	_, err = ns.NodeExpandVolume(context.Background(), &csi.NodeExpandVolumeRequest{
		VolumeId: volumeID, VolumePath: t.TempDir(), CapacityRange: &csi.CapacityRange{RequiredBytes: 1024},
	})
	require.Equal(t, codes.Aborted, status.Code(err))

	err = ns.handleStaleLocalDiskPath(volumeID, "/tmp/stale", unix.EIO)
	require.Equal(t, codes.Aborted, status.Code(err))
}

func TestHandleBlockVolumePublishChecksBlockDeviceRdev(t *testing.T) {
	disk := withTestDiskPath(t)
	devA := filepath.Join(disk, "sdd")
	devB := filepath.Join(disk, "sde")
	target := filepath.Join(t.TempDir(), "block-target")
	require.NoError(t, os.WriteFile(devA, nil, 0o600))
	require.NoError(t, os.WriteFile(devB, nil, 0o600))
	require.NoError(t, os.WriteFile(target, nil, 0o600))

	originalStat := nodeDeviceStat
	nodeDeviceStat = func(path string, st *unix.Stat_t) error {
		if err := originalStat(path, st); err != nil {
			return err
		}
		st.Mode = unix.S_IFBLK | 0o600
		if path == devB {
			st.Rdev = 0x820
		} else {
			st.Rdev = 0x810
		}
		return nil
	}
	t.Cleanup(func() { nodeDeviceStat = originalStat })

	ns := getTestNodeServerWithMountPoints([]mount.MountPoint{
		{Path: target, Device: "udev"},
	})
	capBlock := &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}

	// Matching Rdev succeeds idempotently even when mountinfo source is "udev".
	_, err := ns.handleBlockVolumePublish(devA, target, capBlock, []string{"bind"})
	require.NoError(t, err)
	require.Empty(t, ns.mounter.Interface.(*mount.FakeMounter).GetLog())

	// Different block device fails closed.
	_, err = ns.handleBlockVolumePublish(devB, target, capBlock, []string{"bind"})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
}

func TestSharedFilesystemOwnershipHonorsConfiguredDriverName(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	volID := "cephfs:12:myfs:/sub"
	sum := sha256.Sum256([]byte(volID))
	stageDir := filepath.Join(root, hex.EncodeToString(sum[:]))
	stagePath := filepath.Join(stageDir, "globalmount")
	require.NoError(t, os.MkdirAll(stagePath, 0o750))
	payload, err := json.Marshal(sharedFilesystemVolumeData{
		DriverName:   "custom.opennebula.io",
		VolumeHandle: volID,
		SpecVolID:    hex.EncodeToString(sum[:]),
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(stageDir, "vol_data.json"), payload, 0o600))

	ns := getTestNodeServer(nil)
	ns.Driver.name = "custom.opennebula.io"
	require.NoError(t, ns.verifySharedFilesystemStage(volID, stagePath))

	ns.Driver.name = DefaultDriverName
	require.Error(t, ns.verifySharedFilesystemStage(volID, stagePath))
}
