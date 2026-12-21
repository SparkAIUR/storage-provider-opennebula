package driver

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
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

func requireNodeReason(t *testing.T, err error, code codes.Code, reason string) {
	t.Helper()
	require.Equal(t, code, status.Code(err))
	details := status.Convert(err).Details()
	require.Len(t, details, 1)
	info := details[0].(*errdetails.ErrorInfo)
	require.Equal(t, "csi.opennebula.io", info.Domain)
	require.Equal(t, reason, info.Reason)
}

func TestPhase1NodeStatsBoundaryAndReasons(t *testing.T) {
	ns := getTestNodeServer(nil)
	path := t.TempDir()
	req := &csi.NodeGetVolumeStatsRequest{VolumeId: "disk", VolumePath: path}
	_, err := ns.NodeGetVolumeStats(t.Context(), req)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	old := nodeVolumePathStat
	defer func() { nodeVolumePathStat = old }()
	for _, cause := range []error{unix.EIO, unix.ESTALE, unix.ENXIO, unix.ENODEV, unix.ENOTCONN} {
		nodeVolumePathStat = func(string) (os.FileInfo, error) { return nil, cause }
		req.VolumeId = "cephfs:sentinel"
		_, err = ns.NodeGetVolumeStats(t.Context(), req)
		reason := "cephfs_mount_io_error"
		if cause == unix.ENOTCONN {
			reason = "cephfs_mount_stale"
		}
		requireNodeReason(t, err, codes.FailedPrecondition, reason)
	}
	ns.localDiskSessions = newLocalDiskSessionStore(t.TempDir())
	req.VolumeId = "disk"
	nodeVolumePathStat = func(string) (os.FileInfo, error) { return nil, unix.EIO }
	_, err = ns.NodeGetVolumeStats(t.Context(), req)
	requireNodeReason(t, err, codes.FailedPrecondition, "local_disk_stale")
}

func TestNodeGetVolumeStatsCoalescesExactPath(t *testing.T) {
	path, other := t.TempDir(), t.TempDir()
	ns := getTestNodeServer([]string{path, other})
	old := nodeVolumePathStat
	defer func() { nodeVolumePathStat = old }()
	synctest.Test(t, func(t *testing.T) {
		var probes atomic.Int32
		release := make(chan struct{})
		nodeVolumePathStat = func(p string) (os.FileInfo, error) {
			if p == path && probes.Add(1) == 1 {
				<-release
			}
			return old(p)
		}
		type result struct {
			resp *csi.NodeGetVolumeStatsResponse
			err  error
		}
		start := func(ctx context.Context, id, p string) <-chan result {
			done := make(chan result, 1)
			go func() {
				r, err := ns.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{VolumeId: id, VolumePath: p})
				done <- result{r, err}
			}()
			synctest.Wait()
			return done
		}
		const id = "cephfs:shared"
		leaderCtx, cancel := context.WithCancel(t.Context())
		first := start(leaderCtx, id, path)
		second, third := start(t.Context(), id, path), start(t.Context(), id, path)
		short, stop := context.WithTimeout(t.Context(), time.Second)
		defer stop()
		expired := start(short, id, path)
		differentPath := start(t.Context(), id, other)
		differentID := start(t.Context(), "cephfs:other", path)
		cancel()
		time.Sleep(time.Second)
		synctest.Wait()
		// The blocked syscall must not keep canceled RPCs waiting.
		leaderReturned, expiredReturned := len(first), len(expired)
		otherReturned := len(differentPath) + len(differentID)
		close(release)
		synctest.Wait()
		require.Equal(t, 1, leaderReturned)
		require.Equal(t, 1, expiredReturned)
		require.Equal(t, codes.Canceled, status.Code((<-first).err))
		require.Equal(t, codes.DeadlineExceeded, status.Code((<-expired).err))
		require.Equal(t, 2, otherReturned)
		require.NoError(t, (<-differentPath).err)
		require.NoError(t, (<-differentID).err)
		a, b := <-second, <-third
		require.NoError(t, a.err)
		require.NoError(t, b.err)
		require.EqualValues(t, 2, probes.Load())
		require.Positive(t, b.resp.Usage[0].Total)
		a.resp.Usage[0].Total = 0
		require.Positive(t, b.resp.Usage[0].Total)
		require.NoError(t, (<-start(t.Context(), id, path)).err)
		require.EqualValues(t, 3, probes.Load())
	})
}

func TestNodeGetVolumeStatsAbandonedProbe(t *testing.T) {
	path := t.TempDir()
	ns := getTestNodeServer([]string{path})
	old := nodeVolumePathStat
	defer func() { nodeVolumePathStat = old }()
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var probes atomic.Int32
		nodeVolumePathStat = func(p string) (os.FileInfo, error) {
			if probes.Add(1) == 1 {
				<-release
				return nil, unix.ENOTCONN
			}
			return old(p)
		}
		req := &csi.NodeGetVolumeStatsRequest{VolumeId: "cephfs:abandoned", VolumePath: path}
		run := func(ctx context.Context, done chan error) { _, err := ns.NodeGetVolumeStats(ctx, req); done <- err }
		ctx, cancel := context.WithCancel(t.Context())
		first, next := make(chan error, 1), make(chan error, 1)
		go run(ctx, first)
		synctest.Wait()
		cancel()
		synctest.Wait()
		go run(t.Context(), next)
		synctest.Wait()
		before := probes.Load()
		close(release)
		synctest.Wait()
		require.Equal(t, codes.Canceled, status.Code(<-first))
		require.EqualValues(t, 1, before)
		require.NoError(t, <-next)
		require.EqualValues(t, 2, probes.Load())
	})
}

func TestNodeGetVolumeStatsSaturationStillSharesStaleResult(t *testing.T) {
	ns := getTestNodeServer(nil)
	old := nodeVolumePathStat
	defer func() { nodeVolumePathStat = old }()
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var probes atomic.Int32
		nodeVolumePathStat = func(string) (os.FileInfo, error) { probes.Add(1); <-release; return nil, unix.ENOTCONN }
		done := make(chan error, cap(volumeStatsSlots)+1)
		run := func(i int) {
			_, err := ns.NodeGetVolumeStats(t.Context(), &csi.NodeGetVolumeStatsRequest{VolumeId: "cephfs:shared", VolumePath: fmt.Sprintf("/mount/%d", i)})
			done <- err
		}
		for i := range cap(volumeStatsSlots) {
			go run(i)
		}
		synctest.Wait()
		go run(0)
		synctest.Wait()
		_, busy := ns.NodeGetVolumeStats(t.Context(), &csi.NodeGetVolumeStatsRequest{VolumeId: "cephfs:other", VolumePath: "/mount/0"})
		close(release)
		synctest.Wait()
		require.Equal(t, codes.ResourceExhausted, status.Code(busy))
		require.EqualValues(t, cap(volumeStatsSlots), probes.Load())
		for range cap(done) {
			requireNodeReason(t, <-done, codes.FailedPrecondition, "cephfs_mount_stale")
		}
		require.Empty(t, volumeStatsSlots)
	})
}

func TestPhase1NodeSharedTeardownContext(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	id, stage, target := stageSharedFilesystemFixture(t, ns, "deadline")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := ns.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: id, TargetPath: target})
	requireNodeReason(t, err, codes.Canceled, "sharedfs_unpublish_deadline")
	ns.sharedFS.unmount = func(context.Context, string) error { return context.DeadlineExceeded }
	_, err = ns.NodeUnstageVolume(t.Context(), &csi.NodeUnstageVolumeRequest{VolumeId: id, StagingTargetPath: stage})
	requireNodeReason(t, err, codes.DeadlineExceeded, "sharedfs_cleanup_deadline")
	_, err = ns.NodeExpandVolume(t.Context(), &csi.NodeExpandVolumeRequest{VolumeId: id, VolumePath: stage, CapacityRange: &csi.CapacityRange{RequiredBytes: 42}, VolumeCapability: &csi.VolumeCapability{AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}}}})
	require.Equal(t, codes.Unimplemented, status.Code(err))
}

func TestPhase1NodeUnpublishRejectsForeignRoot(t *testing.T) {
	ns := getTestNodeServer(nil)
	ns.localDiskSessions = newLocalDiskSessionStore(t.TempDir())
	stage, target := t.TempDir(), t.TempDir()
	device := filepath.Join(t.TempDir(), "disk")
	require.NoError(t, os.WriteFile(device, nil, 0600))
	require.NoError(t, ns.localDiskSessions.Save(localDiskSession{VolumeID: "disk", DevicePath: device, FSType: "ext4", StagingTargetPath: stage, PublishedTargets: []localDiskPublishedTarget{{TargetPath: target}}}))
	ns.localMountInfo = func() ([]mount.MountInfo, error) {
		return []mount.MountInfo{{MountPoint: stage, Root: "/", FsType: "ext4", Source: device}, {MountPoint: target, Root: "/foreign", FsType: "ext4", Source: device}}, nil
	}
	_, err := ns.NodeUnpublishVolume(t.Context(), &csi.NodeUnpublishVolumeRequest{VolumeId: "disk", TargetPath: target})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.DirExists(t, target)
}

func TestPhase1NodeUnstageDeadlineWhileStoreBusy(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	id, stage, _ := stageSharedFilesystemFixture(t, ns, "busy-store")
	store := ns.sharedFilesystemRecovery.store
	store.mu.Lock()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := ns.NodeUnstageVolume(ctx, &csi.NodeUnstageVolumeRequest{VolumeId: id, StagingTargetPath: stage})
		done <- err
	}()
	select {
	case err := <-done:
		store.mu.Unlock()
		requireNodeReason(t, err, codes.DeadlineExceeded, "sharedfs_cleanup_deadline")
	case <-time.After(time.Second):
		store.mu.Unlock()
		t.Fatal("session IO blocked cleanup deadline")
	}
	wait, cancelWait := context.WithTimeout(t.Context(), time.Second)
	defer cancelWait()
	_, release, err := ns.lockSharedFilesystemOperation(wait, id)
	require.NoError(t, err)
	defer release()
	session, ok, err := store.Load(id)
	require.NoError(t, err)
	require.True(t, ok)
	require.False(t, session.Unstaging)
}

func TestPhase1NodeBlockUnpublishChecksRdevAndPersistence(t *testing.T) {
	ns, req, device := phase1Disk(t)
	target := filepath.Join(filepath.Dir(req.StagingTargetPath), "block")
	require.NoError(t, os.WriteFile(target, nil, 0600))
	session := localDiskSession{VolumeID: req.VolumeId, DevicePath: device, StagingTargetPath: req.StagingTargetPath, PublishedTargets: []localDiskPublishedTarget{{TargetPath: target}}}
	require.NoError(t, ns.localDiskSessions.Save(session))
	ns.localMountInfo = func() ([]mount.MountInfo, error) {
		return []mount.MountInfo{{MountPoint: target, Source: "devtmpfs", Root: "/vda"}}, nil
	}
	old := nodeDeviceStat
	defer func() { nodeDeviceStat = old }()
	nodeDeviceStat = func(path string, stat *unix.Stat_t) error {
		stat.Mode = unix.S_IFBLK
		stat.Rdev = 1
		if path == target {
			stat.Rdev = 2
		}
		return nil
	}
	unpublish := &csi.NodeUnpublishVolumeRequest{VolumeId: req.VolumeId, TargetPath: target}
	_, err := ns.NodeUnpublishVolume(t.Context(), unpublish)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.FileExists(t, target)
	ns.localMountInfo = func() ([]mount.MountInfo, error) { return nil, nil }
	ns.localDiskSessions.write = failSessionWrite(ns.localDiskSessions.pathForVolume(req.VolumeId))
	_, err = ns.NodeUnpublishVolume(t.Context(), unpublish)
	require.Equal(t, codes.Internal, status.Code(err))
	saved, ok, err := ns.localDiskSessions.Load(req.VolumeId)
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, saved.PublishedTargets, 1)
}

func TestPhase1NodeCrashTemps(t *testing.T) {
	root := t.TempDir()
	store := newLocalDiskSessionStore(root)
	path := store.pathForVolume("disk")
	for _, suffix := range []string{".tmp", ".tmp-abandoned"} {
		require.NoError(t, os.WriteFile(path+suffix, nil, 0600))
	}
	require.NoError(t, os.Symlink(path, path+".tmp-link"))
	require.NoError(t, newLocalDiskSessionStore(root).Save(localDiskSession{VolumeID: "disk"}))
	require.NoFileExists(t, path+".tmp-abandoned")
	_, err := os.Readlink(path + ".tmp-link")
	require.NoError(t, err)
}

func TestPhase1NodePublishCrash(t *testing.T) {
	for _, block := range []bool{false, true} {
		t.Run(fmt.Sprint(block), func(t *testing.T) {
			ns, req, device := phase1Disk(t)
			if block {
				req.VolumeCapability.AccessType = &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}}
			}
			_, err := ns.NodeStageVolume(t.Context(), req)
			require.NoError(t, err)
			target := filepath.Join(filepath.Dir(req.StagingTargetPath), "pod")
			writes := 0
			ns.localDiskSessions.write = func(path string, payload []byte) error {
				writes++
				if writes == 2 {
					return unix.EIO
				}
				return durableSharedFilesystemWrite(path, payload)
			}
			_, err = ns.NodePublishVolume(t.Context(), &csi.NodePublishVolumeRequest{VolumeId: req.VolumeId, StagingTargetPath: req.StagingTargetPath, TargetPath: target, PublishContext: req.PublishContext, VolumeCapability: req.VolumeCapability})
			require.Error(t, err)
			require.Equal(t, 2, writes)
			ns.localDiskSessions = newLocalDiskSessionStore(ns.localDiskSessions.root)
			session, ok, err := ns.localDiskSessions.Load(req.VolumeId)
			require.NoError(t, err)
			require.True(t, ok)
			require.Empty(t, session.PublishedTargets)
			require.Len(t, session.PendingTargets, 1)
			if block {
				old := nodeDeviceStat
				defer func() { nodeDeviceStat = old }()
				nodeDeviceStat = func(path string, st *unix.Stat_t) error {
					if path != device && path != target {
						return unix.ENOENT
					}
					st.Mode = unix.S_IFBLK
					st.Rdev = 42
					return nil
				}
			}
			_, err = ns.NodeUnpublishVolume(t.Context(), &csi.NodeUnpublishVolumeRequest{VolumeId: req.VolumeId, TargetPath: target})
			require.NoError(t, err)
			saved, _, err := ns.localDiskSessions.Load(req.VolumeId)
			require.NoError(t, err)
			require.Empty(t, saved.PendingTargets)
		})
	}
}

func TestPhase1NodeBlockUpgradeAndStatsAlias(t *testing.T) {
	ns, req, device := phase1Disk(t)
	root := filepath.Join(filepath.Dir(req.StagingTargetPath), "plugins/kubernetes.io/csi/volumeDevices")
	target := filepath.Join(root, "publish/pv/uid")
	alias := filepath.Join(root, "pv/dev/uid")
	metadata := filepath.Join(root, "pv/data/vol_data.json")
	for _, p := range []string{target, alias, metadata} {
		require.NoError(t, os.MkdirAll(filepath.Dir(p), 0750))
	}
	raw, err := json.Marshal(sharedFilesystemVolumeData{DriverName: DefaultDriverName, VolumeHandle: req.VolumeId, SpecVolID: "pv", NodeName: ns.Driver.nodeID})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(metadata, raw, 0600))
	for _, p := range []string{target, alias} {
		require.NoError(t, os.WriteFile(p, nil, 0600))
		require.NoError(t, ns.mounter.Mount(device, p, "", []string{"bind"}))
	}
	old := nodeDeviceStat
	defer func() { nodeDeviceStat = old }()
	foreign := ""
	nodeDeviceStat = func(path string, st *unix.Stat_t) error {
		if path != device && path != target && path != alias {
			return unix.ENOENT
		}
		st.Mode = unix.S_IFBLK
		st.Rdev = 42
		if path == foreign {
			st.Rdev = 43
		}
		return nil
	}
	s := localDiskSession{VolumeID: req.VolumeId, DevicePath: device, StagingTargetPath: filepath.Join(root, "staging/pv"), PublishedTargets: []localDiskPublishedTarget{{TargetPath: target}}}
	require.NoError(t, ns.localDiskSessions.Save(s))
	stats := &csi.NodeGetVolumeStatsRequest{VolumeId: req.VolumeId, VolumePath: alias}
	_, err = ns.NodeGetVolumeStats(t.Context(), stats)
	require.NoError(t, err)
	for _, foreign = range []string{alias, target} {
		_, err = ns.NodeGetVolumeStats(t.Context(), stats)
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
	}
	foreign = ""
	_, err = ns.NodeUnpublishVolume(t.Context(), &csi.NodeUnpublishVolumeRequest{VolumeId: req.VolumeId, TargetPath: alias})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.NoError(t, ns.localDiskSessions.Delete(req.VolumeId))
	unpublish := &csi.NodeUnpublishVolumeRequest{VolumeId: req.VolumeId, TargetPath: target}
	read := ns.localMountInfo
	ns.localMountInfo = func() ([]mount.MountInfo, error) {
		infos, err := read()
		return append(infos, mount.MountInfo{MountPoint: target, Source: device}), err
	}
	_, err = ns.NodeUnpublishVolume(t.Context(), unpublish)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	ns.localMountInfo = read
	foreign = target
	_, err = ns.NodeUnpublishVolume(t.Context(), unpublish)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	foreign = ""
	_, err = ns.NodeUnpublishVolume(t.Context(), unpublish)
	require.NoError(t, err)
	require.FileExists(t, alias)
}

func TestPhase1NodeStatsGeneration(t *testing.T) {
	ns, req, _ := phase1Disk(t)
	_, err := ns.NodeStageVolume(t.Context(), req)
	require.NoError(t, err)
	observed := ns.observeLocalStats(req.VolumeId, req.StagingTargetPath)
	require.NotNil(t, observed)
	observed.leaf.ID++
	ns.Driver.featureGates.LocalRWOStaleMountRecovery = true
	for _, path := range []string{req.StagingTargetPath, t.TempDir()} {
		err = ns.staleDiskStats(t.Context(), req.VolumeId, path, unix.EIO, observed)
		require.ErrorContains(t, err, "without stable ownership")
	}
	s, _, err := ns.localDiskSessions.Load(req.VolumeId)
	require.NoError(t, err)
	require.Zero(t, s.RecoveryAttempts)
}

func TestPhase1NodeRecoveryCompletesAfterCancellation(t *testing.T) {
	ns, req, _ := phase1Disk(t)
	ns.Driver.featureGates.LocalRWOStaleMountRecovery = true
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err := ns.NodeStageVolume(ctx, req)
	require.NoError(t, err)
	target := filepath.Join(filepath.Dir(req.StagingTargetPath), "target")
	_, err = ns.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{VolumeId: req.VolumeId, StagingTargetPath: req.StagingTargetPath, TargetPath: target, VolumeCapability: req.VolumeCapability, PublishContext: req.PublishContext})
	require.NoError(t, err)
	s, _, err := ns.localDiskSessions.Load(req.VolumeId)
	require.NoError(t, err)
	ns.mounter.Interface.(*mount.FakeMounter).UnmountFunc = func(string) error { cancel(); return nil }
	require.NoError(t, ns.recoverLocalDiskSession(ctx, s, "volume_stats"))
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	for _, path := range []string{target, req.StagingTargetPath} {
		require.NoError(t, ns.verifyLocalOwnership(s, path, s.DevicePath, false))
	}
}
