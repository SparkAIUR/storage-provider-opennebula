package driver

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	mount "k8s.io/mount-utils"
)

func phase1StagePath(t *testing.T, id string) string {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	stage := filepath.Join(root, "plugins/kubernetes.io/csi", DefaultDriverName, fmt.Sprintf("%x", sha256.Sum256([]byte(id))), "globalmount")
	require.NoError(t, os.MkdirAll(stage, 0750))
	return stage
}

func phase1Disk(t *testing.T) (*NodeServer, *csi.NodeStageVolumeRequest, string) {
	t.Helper()
	disk := withTestDiskPath(t)
	device := filepath.Join(disk, "sdd")
	require.NoError(t, os.WriteFile(device, nil, 0600))
	ns := getTestNodeServer(nil)
	ns.localDiskSessions = newLocalDiskSessionStore(t.TempDir())
	exec := reviewDeviceSerialFixture(t, func(string) string { return "onecsi-42" })
	ns.mounter.Exec, ns.deviceResolver.exec = exec, exec
	return ns, &csi.NodeStageVolumeRequest{
		VolumeId: "sdd", StagingTargetPath: phase1StagePath(t, "sdd"),
		PublishContext: map[string]string{publishContextDeviceSerial: "onecsi-42", "volumeName": "sdd"},
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{FsType: "ext4"}},
			AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
		},
	}, device
}

func TestPhase1NodeUnstagePreservesStateOnUnsafeCleanup(t *testing.T) {
	for _, scenario := range []string{"nonempty", "different-session", "symlink", "parent-link", "file", "stacked", "nested", "foreign", "unreadable-mountinfo", "wrong-driver"} {
		t.Run(scenario, func(t *testing.T) {
			ns, req, device := phase1Disk(t)
			stage := req.StagingTargetPath
			session := localDiskSession{VolumeID: req.VolumeId, StagingTargetPath: stage, DevicePath: device, FSType: "ext4"}
			fake := ns.mounter.Interface.(*mount.FakeMounter)
			point := mount.MountPoint{Device: device, Path: stage, Type: "ext4", Opts: []string{"rw"}}
			switch scenario {
			case "nonempty":
				require.NoError(t, os.WriteFile(filepath.Join(stage, "keep"), []byte("data"), 0600))
			case "different-session":
				session.StagingTargetPath = phase1StagePath(t, req.VolumeId)
			case "symlink", "file":
				require.NoError(t, os.Remove(stage))
				if scenario == "file" {
					require.NoError(t, os.WriteFile(stage, nil, 0600))
				} else {
					require.NoError(t, os.Symlink(t.TempDir(), stage))
				}
			case "parent-link":
				parent := filepath.Dir(stage)
				require.NoError(t, os.Rename(parent, parent+".real"))
				require.NoError(t, os.Symlink(parent+".real", parent))
			case "stacked":
				fake.MountPoints = []mount.MountPoint{point, point}
			case "nested":
				point.Path = filepath.Join(stage, "nested")
				fake.MountPoints = []mount.MountPoint{point}
			case "foreign":
				point.Device = filepath.Join(t.TempDir(), "sde")
				require.NoError(t, os.WriteFile(point.Device, nil, 0600))
				fake.MountPoints = []mount.MountPoint{point}
			case "unreadable-mountinfo":
				ns.localMountInfo = func() ([]mount.MountInfo, error) { return nil, errors.New("unreadable") }
			case "wrong-driver":
				ns.Driver.name = "different.csi.io"
			}
			require.NoError(t, ns.localDiskSessions.Save(session))
			ns.deviceResolver.cacheEnabled = true
			ns.deviceResolver.remember(req.VolumeId, "", "onecsi-42", device, "")
			_, err := ns.NodeUnstageVolume(context.Background(), &csi.NodeUnstageVolumeRequest{VolumeId: req.VolumeId, StagingTargetPath: stage})
			require.Error(t, err)
			require.Empty(t, fake.GetLog())
			_, err = os.Lstat(stage)
			require.NoError(t, err)
			if scenario == "nonempty" {
				data, err := os.ReadFile(filepath.Join(stage, "keep"))
				require.NoError(t, err)
				require.Equal(t, "data", string(data))
			}
			_, exists, err := ns.localDiskSessions.Load(req.VolumeId)
			require.NoError(t, err)
			require.True(t, exists)
			require.Contains(t, ns.deviceResolver.cache, req.VolumeId)
		})
	}
}

func TestPhase1NodeStageFallbackAndReadOnlyPublish(t *testing.T) {
	ns, req, _ := phase1Disk(t)
	delete(req.PublishContext, "volumeName")
	req.VolumeCapability.GetMount().MountFlags = []string{"noatime,rw", "ro", "ro"}
	ctx := context.Background()
	for range 2 {
		_, err := ns.NodeStageVolume(ctx, req)
		require.NoError(t, err)
	}
	session, ok, err := ns.localDiskSessions.Load(req.VolumeId)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, req.VolumeId, session.VolumeName)
	require.Equal(t, []string{"noatime", "ro"}, session.StageMountOptions)
	require.NotContains(t, req.PublishContext, "volumeName")
	req.VolumeCapability.GetMount().MountFlags = []string{"rw", "noatime"}
	publish := &csi.NodePublishVolumeRequest{VolumeId: req.VolumeId, StagingTargetPath: req.StagingTargetPath, TargetPath: filepath.Join(filepath.Dir(req.StagingTargetPath), "target"), PublishContext: map[string]string{"volumeName": req.VolumeId}, VolumeCapability: req.VolumeCapability}
	for range 2 {
		_, err = ns.NodePublishVolume(ctx, publish)
		require.NoError(t, err)
	}
	session, ok, err = ns.localDiskSessions.Load(req.VolumeId)
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, session.PublishedTargets, 1)
	require.Equal(t, []string{"bind", "noatime", "ro"}, session.PublishedTargets[0].MountOptions)
	require.Len(t, ns.mounter.Interface.(*mount.FakeMounter).GetLog(), 2)
}

func TestPhase1NodeStageFallbackRejectsWrongSerial(t *testing.T) {
	ns, req, _ := phase1Disk(t)
	reviewDeviceResolutionClock(t)
	req.PublishContext = map[string]string{publishContextDeviceSerial: "onecsi-99", publishContextDeviceDiscoveryTimeoutSeconds: "1"}
	_, err := ns.NodeStageVolume(context.Background(), req)
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	for _, id := range []string{"", "  ", "../sdd"} {
		req.VolumeId = id
		_, err = ns.NodeStageVolume(context.Background(), req)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	}
	require.Empty(t, ns.mounter.Interface.(*mount.FakeMounter).GetLog())
}

func TestPhase1NodeRejectsForeignOrAmbiguousMounts(t *testing.T) {
	for _, scenario := range []string{"stage-device", "stage-stacked", "stage-flags", "target-device", "target-stacked", "target-flags", "health-error", "post-bind-access", "post-bind-source", "post-stage-access", "root-mismatch"} {
		t.Run(scenario, func(t *testing.T) {
			ns, req, device := phase1Disk(t)
			ctx := context.Background()
			fake := ns.mounter.Interface.(*mount.FakeMounter)
			stage := req.StagingTargetPath
			target := filepath.Join(filepath.Dir(stage), "target")
			require.NoError(t, os.Mkdir(target, 0750))
			foreign := filepath.Join(t.TempDir(), "sde")
			require.NoError(t, os.WriteFile(foreign, nil, 0600))
			original := ns.localMountInfo
			ns.localMountInfo = func() ([]mount.MountInfo, error) {
				infos, err := original()
				for i, mp := range infos {
					if mp.MountPoint == target {
						switch scenario {
						case "post-bind-access":
							infos[i].MountOptions = []string{"rw"}
						case "post-bind-source":
							infos[i].Source = foreign
						case "root-mismatch":
							infos[i].Root = "/foreign"
						}
					}
					if scenario == "post-stage-access" {
						infos[i].MountOptions = []string{"ro"}
					}
				}
				return infos, err
			}
			if scenario == "post-stage-access" {
				_, err := ns.NodeStageVolume(ctx, req)
				require.Error(t, err)
				_, ok, err := ns.localDiskSessions.Load(req.VolumeId)
				require.NoError(t, err)
				require.False(t, ok)
				return
			}
			_, err := ns.NodeStageVolume(ctx, req)
			require.NoError(t, err)
			fake.ResetLog()
			mp := mount.MountPoint{Path: target, Device: device, Type: "ext4", Opts: []string{"ro"}}
			switch scenario {
			case "stage-device":
				fake.MountPoints[0].Device = foreign
			case "stage-stacked":
				fake.MountPoints = append(fake.MountPoints, fake.MountPoints[0])
			case "stage-flags":
				fake.MountPoints[0].Opts = []string{"ro"}
			case "target-device":
				mp.Device = foreign
			case "target-stacked":
				fake.MountPoints = append(fake.MountPoints, mp)
			case "target-flags":
				mp.Opts = []string{"rw"}
			case "health-error":
				originalStat := nodeVolumePathStat
				nodeVolumePathStat = func(p string) (os.FileInfo, error) {
					if p == target {
						return nil, os.ErrPermission
					}
					return originalStat(p)
				}
				t.Cleanup(func() { nodeVolumePathStat = originalStat })
			}
			if scenario != "post-bind-access" && scenario != "post-bind-source" {
				fake.MountPoints = append(fake.MountPoints, mp)
			}
			if scenario == "stage-device" || scenario == "stage-stacked" || scenario == "stage-flags" {
				ns.Driver.featureGates.LocalRWOStaleMountRecovery = true
				_, err = ns.NodeStageVolume(ctx, req)
				require.Error(t, err)
				require.Empty(t, fake.GetLog())
			}
			_, err = ns.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{VolumeId: req.VolumeId, StagingTargetPath: stage, TargetPath: target, PublishContext: req.PublishContext, VolumeCapability: req.VolumeCapability, Readonly: true})
			require.Error(t, err)
			session, ok, err := ns.localDiskSessions.Load(req.VolumeId)
			require.NoError(t, err)
			require.True(t, ok)
			require.Empty(t, session.PublishedTargets)
		})
	}
}

func TestPhase1NodeSharedFilesystemSeedFencesUnreapedUnpublish(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	ctx := context.Background()
	id, stage, target := stageSharedFilesystemFixture(t, ns, "seed-fence")
	_, err := ns.NodePublishVolume(ctx, newSharedFilesystemPublishRequest(id, stage, target))
	require.NoError(t, err)
	require.NoError(t, ns.sharedFilesystemRecovery.store.setUnpublishIntent(id, target, true))
	done := make(chan struct{})
	called := false
	ns.sharedFS.unmount = func(ctx context.Context, path string) error {
		require.Equal(t, target, path)
		called = true
		expired, cancel := context.WithDeadline(ctx, time.Now().Add(-2*time.Second))
		defer cancel()
		return awaitSharedFilesystemExit(expired, done, func() {})
	}
	ns.sharedFilesystemRecovery.seedSessionsFromMounts(ctx)
	require.True(t, called)
	_, acquired := ns.Driver.operationLocks.TryAcquire("sharedfs:" + id)
	other, otherAcquired := ns.Driver.operationLocks.TryAcquire("sharedfs:other")
	close(done)
	require.False(t, acquired)
	require.True(t, otherAcquired)
	other()
	require.Eventually(t, func() bool {
		unlock, ok := ns.Driver.operationLocks.TryAcquire("sharedfs:" + id)
		if ok {
			unlock()
		}
		return ok
	}, time.Second, time.Millisecond)
}

func TestPhase1NodePublishBtrfsMembership(t *testing.T) {
	ns, req, device := phase1Disk(t)
	stage := req.StagingTargetPath
	target := filepath.Join(filepath.Dir(stage), "pod")
	require.NoError(t, os.Mkdir(target, 0750))
	info, err := os.Stat(stage)
	require.NoError(t, err)
	filesystem := uint64(info.Sys().(*syscall.Stat_t).Dev)
	expected := nodeExpandDeviceID{kind: unix.S_IFBLK, device: 0x810}
	oldDevice, oldBtrfs := nodeExpandBackingIdentity, nodeExpandBtrfsIdentity
	t.Cleanup(func() { nodeExpandBackingIdentity, nodeExpandBtrfsIdentity = oldDevice, oldBtrfs })
	nodeExpandBackingIdentity = func(path string) (nodeExpandDeviceID, error) { require.Equal(t, device, path); return expected, nil }
	witness := nodeExpandBtrfsID{filesystemDevice: filesystem, filesystem: [16]byte{1}, device: expected.device}
	published := witness
	nodeExpandBtrfsIdentity = func(_ context.Context, path string) (nodeExpandBtrfsID, error) {
		if path == target {
			return published, nil
		}
		return witness, nil
	}
	ns.localMountInfo = func() ([]mount.MountInfo, error) {
		mp := mount.MountInfo{MountPoint: stage, Source: device, Root: "/", FsType: "btrfs", Major: int(unix.Major(filesystem)), Minor: int(unix.Minor(filesystem)), MountOptions: []string{"rw"}}
		bind := mp
		bind.MountPoint = target
		return []mount.MountInfo{mp, bind}, nil
	}
	req.VolumeCapability.GetMount().FsType = "btrfs"
	require.NoError(t, ns.localDiskSessions.Save(localDiskSession{VolumeID: req.VolumeId, StagingTargetPath: stage, DevicePath: device, FSType: "btrfs"}))
	publish := &csi.NodePublishVolumeRequest{VolumeId: req.VolumeId, StagingTargetPath: stage, TargetPath: target, PublishContext: req.PublishContext, VolumeCapability: req.VolumeCapability}
	_, err = ns.NodePublishVolume(context.Background(), publish)
	require.NoError(t, err)
	published.device++
	_, err = ns.NodePublishVolume(context.Background(), publish)
	require.ErrorContains(t, err, "membership")
	published = witness
	published.filesystem[0]++
	_, err = ns.NodePublishVolume(context.Background(), publish)
	require.ErrorContains(t, err, "filesystem identities differ")
	require.Empty(t, ns.mounter.Interface.(*mount.FakeMounter).GetLog())
}

func TestPhase1NodeBlockPublishAccessAndStacking(t *testing.T) {
	ns, req, device := phase1Disk(t)
	target := filepath.Join(filepath.Dir(req.StagingTargetPath), "block")
	capability := &csi.VolumeCapability{AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}}, AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY}}
	fake := ns.mounter.Interface.(*mount.FakeMounter)
	_, err := ns.handleBlockVolumePublish(device, target, capability, []string{"bind", "rw"})
	require.NoError(t, err)
	require.Equal(t, []string{"bind", "ro"}, fake.MountPoints[0].Opts)
	fake.MountPoints[0].Opts = []string{"rw"}
	_, err = ns.handleBlockVolumePublish(device, target, capability, nil)
	require.ErrorContains(t, err, "mount access")
	fake.MountPoints[0].Opts = []string{"ro"}
	fake.MountPoints = append(fake.MountPoints, fake.MountPoints[0])
	_, err = ns.handleBlockVolumePublish(device, target, capability, nil)
	require.ErrorContains(t, err, "ambiguous mount")
	require.Len(t, fake.GetLog(), 1)
}

func TestPhase1NodePublishPersistsSeparateTargetAccess(t *testing.T) {
	ns, req, _ := phase1Disk(t)
	ctx := context.Background()
	_, err := ns.NodeStageVolume(ctx, req)
	require.NoError(t, err)
	req.VolumeCapability.GetMount().MountFlags = []string{"rw,nodev", "rw"}
	for i, readOnly := range []bool{true, false} {
		target := filepath.Join(filepath.Dir(req.StagingTargetPath), fmt.Sprintf("pod-%d", i))
		publish := &csi.NodePublishVolumeRequest{VolumeId: req.VolumeId, StagingTargetPath: req.StagingTargetPath, TargetPath: target, PublishContext: req.PublishContext, VolumeCapability: req.VolumeCapability, Readonly: readOnly}
		_, err = ns.NodePublishVolume(ctx, publish)
		require.NoError(t, err)
		publish.Readonly = !readOnly
		_, err = ns.NodePublishVolume(ctx, publish)
		require.ErrorContains(t, err, "mount access")
	}
	session, ok, err := ns.localDiskSessions.Load(req.VolumeId)
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, session.PublishedTargets, 2)
	require.Equal(t, []string{"bind", "nodev", "ro"}, session.PublishedTargets[0].MountOptions)
	require.Equal(t, []string{"bind", "nodev", "rw"}, session.PublishedTargets[1].MountOptions)
}

func TestPhase1NodeUnstageRechecksMountAndForgetsOnlyAfterRemoval(t *testing.T) {
	ns, req, device := phase1Disk(t)
	ns.deviceResolver.cacheEnabled = true
	ctx := context.Background()
	_, err := ns.NodeStageVolume(ctx, req)
	require.NoError(t, err)
	unstage := &csi.NodeUnstageVolumeRequest{VolumeId: req.VolumeId, StagingTargetPath: req.StagingTargetPath}
	read := ns.localMountInfo
	ns.localMountInfo = func() ([]mount.MountInfo, error) {
		return []mount.MountInfo{{MountPoint: req.StagingTargetPath, Source: device, Root: "/", FsType: "ext4", MountOptions: []string{"rw"}}}, nil
	}
	_, err = ns.NodeUnstageVolume(ctx, unstage)
	require.ErrorContains(t, err, "mount remains")
	require.DirExists(t, req.StagingTargetPath)
	_, exists, err := ns.localDiskSessions.Load(req.VolumeId)
	require.NoError(t, err)
	require.True(t, exists)
	require.Contains(t, ns.deviceResolver.cache, req.VolumeId)
	ns.localMountInfo = read
	for range 2 {
		_, err = ns.NodeUnstageVolume(ctx, unstage)
		require.NoError(t, err)
	}
	require.NoDirExists(t, req.StagingTargetPath)
	_, exists, err = ns.localDiskSessions.Load(req.VolumeId)
	require.NoError(t, err)
	require.False(t, exists)
	require.NotContains(t, ns.deviceResolver.cache, req.VolumeId)
}

func TestPhase1NodeRejectsNonKubeletUnstage(t *testing.T) {
	ns, req, _ := phase1Disk(t)
	for _, stage := range []string{"/", "relative", t.TempDir(), filepath.Dir(req.StagingTargetPath), req.StagingTargetPath + "/../globalmount", phase1StagePath(t, "another-volume")} {
		_, err := ns.NodeUnstageVolume(context.Background(), &csi.NodeUnstageVolumeRequest{VolumeId: req.VolumeId, StagingTargetPath: stage})
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	}
	require.DirExists(t, req.StagingTargetPath)
}
