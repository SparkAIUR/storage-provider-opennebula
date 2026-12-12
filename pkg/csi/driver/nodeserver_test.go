package driver

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/assert"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/mount-utils"
	"k8s.io/utils/exec"
	testingexec "k8s.io/utils/exec/testing"
)

const (
	targetPath = "/tmp/target" // Example target path for publishing
)

type failingMountInterface struct {
	*mount.FakeMounter
	err error
}

func (f *failingMountInterface) Mount(source, target, fstype string, options []string) error {
	return f.MountSensitive(source, target, fstype, options, nil)
}

func (f *failingMountInterface) MountSensitive(string, string, string, []string, []string) error {
	return f.err
}

func (f *failingMountInterface) MountSensitiveWithoutSystemd(source, target, fstype string, options []string, sensitiveOptions []string) error {
	return f.MountSensitive(source, target, fstype, options, sensitiveOptions)
}

func (f *failingMountInterface) MountSensitiveWithoutSystemdWithMountFlags(source, target, fstype string, options []string, sensitiveOptions []string, _ []string) error {
	return f.MountSensitive(source, target, fstype, options, sensitiveOptions)
}

// Tests constructing a NodeServer directly also need a mountinfo view of
// their in-memory mounts. Real mounters still use the kernel reader.
func init() {
	kernel := localDiskMountReader
	localDiskMountReader = func(mounter mount.Interface) func() ([]mount.MountInfo, error) {
		if _, fake := mounter.(interface{ GetLog() []mount.FakeAction }); !fake {
			return kernel(mounter)
		}
		return func() ([]mount.MountInfo, error) {
			points, err := mounter.List()
			if err != nil {
				return nil, err
			}
			var infos []mount.MountInfo
			for _, mp := range points {
				opts := mp.Opts
				if !slices.Contains(opts, "rw") && !slices.Contains(opts, "ro") {
					opts = append(slices.Clone(opts), "rw")
				}
				info := mount.MountInfo{MountPoint: mp.Path, Root: "/", Source: mp.Device, FsType: mp.Type, MountOptions: opts}
				infos = append(infos, info)
				// FakeMounter resolves macOS's /var alias when recording mounts.
				if strings.HasPrefix(mp.Path, "/private/var/") {
					info.MountPoint = strings.TrimPrefix(mp.Path, "/private")
					infos = append(infos, info)
				}
			}
			return infos, nil
		}
	}
}

func getTestNodeServer(mountPoints []string) *NodeServer {
	mountPointList := make([]mount.MountPoint, 0, len(mountPoints))
	for _, mountPoint := range mountPoints {
		mountPointList = append(mountPointList, mount.MountPoint{
			Path: mountPoint,
		})
	}
	return getTestNodeServerWithMountPoints(mountPointList)
}

func getTestNodeServerWithMountPoints(mountPointList []mount.MountPoint) *NodeServer {
	pluginConfig := config.LoadConfiguration()
	pluginConfig.OverrideVal(config.NodeDeviceRescanOnMissEnabledVar, false)
	pluginConfig.OverrideVal(config.NodeDeviceUdevSettleTimeoutSecondsVar, 0)
	driver := &Driver{
		name:               DefaultDriverName,
		version:            driverVersion,
		grpcServerEndpoint: DefaultGRPCServerEndpoint,
		nodeID:             "test-node-id",
		maxVolumesPerNode:  30,
		PluginConfig:       pluginConfig,
		featureGates:       defaultFeatureGates(),
		metrics:            NewDriverMetrics(driverVersion, "test"),
	}
	commandScriptArray := []testingexec.FakeCommandAction{}
	//TODO: Simulate real commands
	for i := 0; i < 10; i++ {
		commandScriptArray = append(commandScriptArray, func(cmd string, args ...string) exec.Cmd {
			return &testingexec.FakeCmd{
				Argv:           append([]string{cmd}, args...),
				Stdout:         nil,
				Stderr:         nil,
				DisableScripts: true, // Disable script checking for simplicity
			}
		})
	}

	mounter := mount.NewSafeFormatAndMount(
		mount.NewFakeMounter(mountPointList), // using fake mounter implementation
		&testingexec.FakeExec{
			CommandScript: commandScriptArray,
			LookPathFunc: func(path string) (string, error) {
				return path, nil
			},
		}, // using fake exec implementation
	)
	ns := NewNodeServer(driver, mounter)
	ns.sharedFS.run = func(ctx context.Context, name string, args ...string) ([]byte, error) {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return mounter.Exec.CommandContext(ctx, name, args...).CombinedOutput()
	}
	ns.sharedFS.probe = func(ctx context.Context, path string) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return detectSharedFilesystemMount(path)
	}
	ns.sharedFS.mkdir = func(ctx context.Context, path string) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return os.MkdirAll(path, 0750)
	}
	ns.sharedFS.rmdir = func(ctx context.Context, path string) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return os.Remove(path)
	}
	ns.sharedFS.unmount = func(ctx context.Context, path string) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return mounter.Unmount(path)
	}
	ns.sharedFS.bind = func(ctx context.Context, stage, target string, options []string) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		mp, _, _ := ns.mountPointForPath(stage)
		return mounter.Mount(stage, target, mp.Type, options)
	}
	ns.sharedFS.fuse = func(ctx context.Context, session sharedFilesystemSession, args []string) error {
		_, err := ns.sharedFS.run(ctx, "ceph-fuse", args...)
		return err
	}
	ns.sharedFS.mountInfo = func() ([]mount.MountInfo, error) {
		points, err := mounter.List()
		if err != nil {
			return nil, err
		}
		devices := map[string]int{}
		var result []mount.MountInfo
		for _, mp := range points {
			if devices[mp.Device] == 0 {
				devices[mp.Device] = len(devices) + 1
			}
			result = append(result, mount.MountInfo{MountPoint: mp.Path, Major: 0, Minor: devices[mp.Device], Root: "/", Source: mp.Device, FsType: mp.Type, MountOptions: mp.Opts})
		}
		return result, nil
	}
	return ns
}

func withTestDiskPath(t *testing.T) string {
	t.Helper()

	originalDiskPath := defaultDiskPath
	originalStat := nodeVolumePathStat
	originalSleep := nodeDeviceSleep
	diskPath := t.TempDir()

	defaultDiskPath = diskPath
	nodeVolumePathStat = os.Stat
	nodeDeviceSleep = func(ctx context.Context, _ time.Duration) error { return ctx.Err() }

	t.Cleanup(func() {
		defaultDiskPath = originalDiskPath
		nodeVolumePathStat = originalStat
		nodeDeviceSleep = originalSleep
	})

	return diskPath
}

func TestStageVolume(t *testing.T) {
	tempDir := t.TempDir()
	diskPath := withTestDiskPath(t)
	err := os.WriteFile(filepath.Join(diskPath, "zero"), []byte("test"), 0o644)
	assert.NoError(t, err)

	tcs := []struct {
		name           string
		request        *csi.NodeStageVolumeRequest
		expectResponse *csi.NodeStageVolumeResponse
		expectError    bool
	}{
		{
			name: "[SUCCESS] Test basic volume mount",
			request: &csi.NodeStageVolumeRequest{
				VolumeId:          "test-volume-id",
				StagingTargetPath: tempDir,
				VolumeCapability: &csi.VolumeCapability{
					AccessType: &csi.VolumeCapability_Mount{
						Mount: &csi.VolumeCapability_MountVolume{
							FsType: "ext4",
						},
					},
					AccessMode: &csi.VolumeCapability_AccessMode{
						Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
					},
				},
				PublishContext: map[string]string{
					"volumeName": "zero",
				},
			},
			expectResponse: &csi.NodeStageVolumeResponse{},
			expectError:    false,
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			ns := getTestNodeServer([]string{})
			ns.localDiskSessions = newLocalDiskSessionStore(t.TempDir())
			response, err := ns.NodeStageVolume(context.Background(), tc.request)
			if tc.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
			if tc.expectResponse != nil {
				assert.Equal(t, tc.expectResponse, response)
			} else {
				assert.NotNil(t, response)
			}
		})
	}
}

func TestStageVolumeKeepsLocalDeviceReportUntilMountSucceeds(t *testing.T) {
	tempDir := t.TempDir()
	diskPath := withTestDiskPath(t)
	err := os.WriteFile(filepath.Join(diskPath, "sdd"), []byte("test"), 0o644)
	assert.NoError(t, err)

	pluginConfig := config.LoadConfiguration()
	pluginConfig.OverrideVal(config.LocalDeviceRecoveryEnabledVar, true)
	pluginConfig.OverrideVal(config.NodeDeviceRescanOnMissEnabledVar, false)
	pluginConfig.OverrideVal(config.NodeDeviceUdevSettleTimeoutSecondsVar, 0)
	driver := &Driver{
		name:         DefaultDriverName,
		version:      driverVersion,
		nodeID:       "node-a",
		PluginConfig: pluginConfig,
		featureGates: defaultFeatureGates(),
		metrics:      NewDriverMetrics(driverVersion, "test"),
		kubeRuntime:  &KubeRuntime{client: fake.NewSimpleClientset(), enabled: true},
	}
	mountErr := errors.New("can't read superblock")
	ns := NewNodeServer(driver, mount.NewSafeFormatAndMount(
		&failingMountInterface{FakeMounter: mount.NewFakeMounter(nil), err: mountErr},
		reviewDeviceSerialFixture(t, func(string) string { return "onecsi-439" }),
	))
	ns.localDiskSessions = newLocalDiskSessionStore(t.TempDir())
	publishContext := map[string]string{
		"volumeName":                    "sdd",
		annotationBackend:               "local",
		publishContextDeviceSerial:      "onecsi-439",
		publishContextOpenNebulaImageID: "439",
	}
	ns.recordLocalDeviceMissing(context.Background(), "vol-1", "sdd", tempDir, publishContext, errors.New("device not found"))
	delete(publishContext, publishContextDeviceSerial)

	req := &csi.NodeStageVolumeRequest{
		VolumeId:          "vol-1",
		StagingTargetPath: tempDir,
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{FsType: "ext4"},
			},
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
		},
		PublishContext: publishContext,
	}

	_, err = ns.NodeStageVolume(context.Background(), req)
	assert.Error(t, err)
	_, err = ns.NodeStageVolume(context.Background(), req)
	assert.Error(t, err)

	cm, err := driver.kubeRuntime.client.CoreV1().ConfigMaps(namespaceFromServiceAccount()).Get(context.Background(), localDeviceStateConfigMapName, metav1.GetOptions{})
	assert.NoError(t, err)
	raw := cm.Data[localDeviceReportKey("node-a", "vol-1")]
	var report LocalDeviceMissingReport
	assert.NoError(t, json.Unmarshal([]byte(raw), &report))
	assert.Equal(t, localDeviceFailureClassMountFailed, report.FailureClass)
	assert.Equal(t, "onecsi-439", report.DeviceSerial)
	assert.Equal(t, 3, report.Attempts)
	assert.Equal(t, filepath.Join(diskPath, "sdd"), report.DevicePath)
}

func TestRecordLocalDiskStageSessionClearsPreviousRecoveryFailure(t *testing.T) {
	ns := getTestNodeServer(nil)
	ns.localDiskSessions = newLocalDiskSessionStore(t.TempDir())
	recoveredAt := time.Now().Add(-time.Minute)
	ns.recordLocalDiskSession(localDiskSession{
		VolumeID: "vol-1",
		PublishedTargets: []localDiskPublishedTarget{
			{TargetPath: "/pods/pod-a/vol", MountOptions: []string{"rw"}},
		},
		LastRecoveredAt:   &recoveredAt,
		LastRecoveryError: "local RWO recovery attempts exhausted",
		RecoveryAttempts:  3,
	})

	ns.recordLocalDiskStageSession(context.Background(), &csi.NodeStageVolumeRequest{
		VolumeId:          "vol-1",
		StagingTargetPath: "/stage/vol-1",
		PublishContext: map[string]string{
			"volumeName": "sdg",
		},
	}, "/dev/sdg", "xfs", []string{"rw"}, &LocalDiskIdentity{
		Version: stateObjectVersion,
		AssertedByController: &LocalDiskControllerAssertion{
			DiskTarget: "sdg",
		},
		ObservedFromDevice: &LocalDiskObservedIdentity{
			Block: &LocalDiskObservedBlockIdentity{
				DevicePath:          "/dev/sdg",
				MountSourceIdentity: "/dev/sdg",
			},
			Filesystem: &LocalDiskObservedFilesystemIdentity{
				FilesystemType: "xfs",
			},
		},
	}, nil)

	session, exists, err := ns.loadLocalDiskSession("vol-1")
	assert.NoError(t, err)
	assert.True(t, exists)
	assert.Len(t, session.PublishedTargets, 1)
	assert.Nil(t, session.LastRecoveredAt)
	assert.Empty(t, session.LastRecoveryError)
	assert.Equal(t, 0, session.RecoveryAttempts)
}

func TestResolveDevicePath(t *testing.T) {
	t.Run("returns exact device path when present", func(t *testing.T) {
		diskPath := withTestDiskPath(t)
		err := os.WriteFile(filepath.Join(diskPath, "sde"), []byte("test"), 0o644)
		assert.NoError(t, err)

		ns := getTestNodeServer(nil)
		devicePath, resolution, resolveErr := ns.resolveDevicePath("sde", time.Second)

		assert.NoError(t, resolveErr)
		assert.Equal(t, filepath.Join(diskPath, "sde"), devicePath)
		assert.Equal(t, "exact", resolution.ResolvedBy)
	})

	t.Run("falls back to virtio alias when present", func(t *testing.T) {
		diskPath := withTestDiskPath(t)
		err := os.WriteFile(filepath.Join(diskPath, "vde"), []byte("test"), 0o644)
		assert.NoError(t, err)

		ns := getTestNodeServer(nil)
		devicePath, resolution, resolveErr := ns.resolveDevicePath("sde", time.Second)

		assert.NoError(t, resolveErr)
		assert.Equal(t, filepath.Join(diskPath, "vde"), devicePath)
		assert.Equal(t, "alias", resolution.ResolvedBy)
	})

	t.Run("times out when no candidate device appears", func(t *testing.T) {
		withTestDiskPath(t)
		ns := getTestNodeServer(nil)
		ns.Driver.PluginConfig.OverrideVal(config.NodeDeviceDiscoveryTimeoutVar, 1)

		devicePath, _, resolveErr := ns.resolveDevicePath("sdf", ns.deviceDiscoveryTimeout(nil))

		assert.Empty(t, devicePath)
		assert.Error(t, resolveErr)
		assert.Contains(t, resolveErr.Error(), "timed out after 1s")
		assert.Contains(t, resolveErr.Error(), "sdf")
	})

	t.Run("uses dedicated publish context timeout override when present", func(t *testing.T) {
		ns := getTestNodeServer(nil)
		ns.Driver.PluginConfig.OverrideVal(config.NodeDeviceDiscoveryTimeoutVar, 30)

		timeout := ns.deviceDiscoveryTimeout(map[string]string{
			publishContextDeviceDiscoveryTimeoutSeconds: "30",
			publishContextHotplugTimeoutSeconds:         "300",
		})

		assert.Equal(t, 30*time.Second, timeout)
	})

	t.Run("falls back to configured device discovery timeout", func(t *testing.T) {
		ns := getTestNodeServer(nil)
		ns.Driver.PluginConfig.OverrideVal(config.NodeDeviceDiscoveryTimeoutVar, 45)

		timeout := ns.deviceDiscoveryTimeout(nil)

		assert.Equal(t, 45*time.Second, timeout)
	})
}

func TestStageSharedFilesystemVolume(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	id, stage, _ := sharedFilesystemFixturePaths(t, ns, "stage-volume")
	resp, err := ns.NodeStageVolume(context.Background(), newSharedFilesystemStageRequest(id, stage, "fuse"))
	assert.NoError(t, err)
	assert.Equal(t, &csi.NodeStageVolumeResponse{}, resp)
}

func TestUnstageVolume(t *testing.T) {
	tempDir := phase1StagePath(t, "test-volume-id")
	device := filepath.Join(t.TempDir(), "sdd")
	assert.NoError(t, os.WriteFile(device, nil, 0600))
	tcs := []struct {
		name           string
		request        *csi.NodeUnstageVolumeRequest
		expectResponse *csi.NodeUnstageVolumeResponse
		expectError    bool
	}{
		{
			name: "[SUCCESS] Test correct staging target path",
			request: &csi.NodeUnstageVolumeRequest{
				VolumeId:          "test-volume-id",
				StagingTargetPath: tempDir,
			},
			expectResponse: &csi.NodeUnstageVolumeResponse{},
			expectError:    false,
		},
		{
			name: "[SUCCESS] Test unmounted staging target path",
			request: &csi.NodeUnstageVolumeRequest{
				VolumeId:          "test-volume-id",
				StagingTargetPath: tempDir,
			},
			expectResponse: &csi.NodeUnstageVolumeResponse{},
			expectError:    false,
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			ns := getTestNodeServer(nil)
			ns.localDiskSessions = newLocalDiskSessionStore(t.TempDir())
			if _, err := os.Stat(tempDir); err == nil {
				assert.NoError(t, ns.localDiskSessions.Save(localDiskSession{VolumeID: tc.request.VolumeId, DevicePath: device, FSType: "ext4", StagingTargetPath: tempDir}))
				assert.NoError(t, ns.mounter.Mount(device, tempDir, "ext4", []string{"rw"}))
			}
			response, err := ns.NodeUnstageVolume(context.Background(), tc.request)
			if tc.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
			if tc.expectResponse != nil {
				assert.Equal(t, tc.expectResponse, response)
			} else {
				assert.NotNil(t, response)
			}
		})
	}
}

func TestPublishVolume(t *testing.T) {
	tempDir := phase1StagePath(t, "test-volume-id")
	device := filepath.Join(t.TempDir(), "zero")
	assert.NoError(t, os.WriteFile(device, nil, 0600))
	tcs := []struct {
		name           string
		request        *csi.NodePublishVolumeRequest
		expectResponse *csi.NodePublishVolumeResponse
		expectError    bool
	}{
		{
			name: "[SUCCESS] Test correct staging target path",
			request: &csi.NodePublishVolumeRequest{
				VolumeId:          "test-volume-id",
				StagingTargetPath: tempDir,
				TargetPath:        filepath.Join(filepath.Dir(tempDir), "target"),
				VolumeCapability: &csi.VolumeCapability{
					AccessType: &csi.VolumeCapability_Mount{
						Mount: &csi.VolumeCapability_MountVolume{
							FsType:     "ext4",
							MountFlags: []string{"ro"},
						},
					},
				},
				PublishContext: map[string]string{
					"volumeName": "zero",
				},
			},
			expectResponse: &csi.NodePublishVolumeResponse{},
			expectError:    false,
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			ns := getTestNodeServerWithMountPoints([]mount.MountPoint{{Path: tempDir, Device: device, Type: "ext4", Opts: []string{"ro"}}})
			ns.localDiskSessions = newLocalDiskSessionStore(t.TempDir())
			assert.NoError(t, ns.localDiskSessions.Save(localDiskSession{VolumeID: tc.request.VolumeId, DevicePath: device, FSType: "ext4", StagingTargetPath: tempDir, StageMountOptions: []string{"ro"}}))
			response, err := ns.NodePublishVolume(context.Background(), tc.request)
			if tc.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
			if tc.expectResponse != nil {
				assert.Equal(t, tc.expectResponse, response)
			} else {
				assert.NotNil(t, response)
			}
		})
	}
}

func TestPublishSharedFilesystemVolume(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	id, stage, target := stageSharedFilesystemFixture(t, ns, "publish-volume")
	resp, err := ns.NodePublishVolume(context.Background(), newSharedFilesystemPublishRequest(id, stage, target))
	assert.NoError(t, err)
	assert.Equal(t, &csi.NodePublishVolumeResponse{}, resp)
}

func TestUnpublishVolume(t *testing.T) {
	tempDir := t.TempDir()
	tcs := []struct {
		name           string
		request        *csi.NodeUnpublishVolumeRequest
		expectResponse *csi.NodeUnpublishVolumeResponse
		expectError    bool
	}{
		{
			name: "[SUCCESS] Test correct staging target path",
			request: &csi.NodeUnpublishVolumeRequest{
				VolumeId:   "test-volume-id",
				TargetPath: targetPath,
			},
			expectResponse: &csi.NodeUnpublishVolumeResponse{},
			expectError:    false,
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			ns := getTestNodeServer([]string{tempDir})
			response, err := ns.NodeUnpublishVolume(context.Background(), tc.request)
			if tc.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
			if tc.expectResponse != nil {
				assert.Equal(t, tc.expectResponse, response)
			} else {
				assert.NotNil(t, response)
			}
		})
	}
}

func TestNodeGetVolumeStats(t *testing.T) {
	t.Run("returns filesystem stats for mounted directory", func(t *testing.T) {
		tempDir := t.TempDir()
		ns := getTestNodeServer([]string{tempDir})

		response, err := ns.NodeGetVolumeStats(context.Background(), &csi.NodeGetVolumeStatsRequest{
			VolumeId:   "test-volume-id",
			VolumePath: tempDir,
		})

		assert.NoError(t, err)
		if assert.Len(t, response.GetUsage(), 2) {
			assert.Equal(t, csi.VolumeUsage_BYTES, response.GetUsage()[0].GetUnit())
			assert.Greater(t, response.GetUsage()[0].GetTotal(), int64(0))
			assert.Equal(t, csi.VolumeUsage_INODES, response.GetUsage()[1].GetUnit())
			assert.Greater(t, response.GetUsage()[1].GetTotal(), int64(0))
		}
	})

	t.Run("returns byte stats for block-like file", func(t *testing.T) {
		tempDir := t.TempDir()
		filePath := tempDir + "/volume.img"
		payload := make([]byte, 4096)
		err := os.WriteFile(filePath, payload, 0o644)
		assert.NoError(t, err)

		ns := getTestNodeServer([]string{tempDir})
		response, err := ns.NodeGetVolumeStats(context.Background(), &csi.NodeGetVolumeStatsRequest{
			VolumeId:   "test-volume-id",
			VolumePath: filePath,
		})

		assert.NoError(t, err)
		if assert.Len(t, response.GetUsage(), 1) {
			assert.Equal(t, csi.VolumeUsage_BYTES, response.GetUsage()[0].GetUnit())
			assert.Equal(t, int64(len(payload)), response.GetUsage()[0].GetTotal())
			assert.Equal(t, int64(len(payload)), response.GetUsage()[0].GetUsed())
		}
	})

	t.Run("rejects empty volume path", func(t *testing.T) {
		ns := getTestNodeServer(nil)
		response, err := ns.NodeGetVolumeStats(context.Background(), &csi.NodeGetVolumeStatsRequest{
			VolumeId: "test-volume-id",
		})

		assert.Error(t, err)
		assert.Nil(t, response)
	})

	t.Run("maps disconnected cephfs statfs to failed precondition", func(t *testing.T) {
		tempDir := t.TempDir()
		ns := getTestNodeServer([]string{tempDir})

		originalStat := nodeVolumePathStat
		originalStatfs := nodeVolumePathFS
		t.Cleanup(func() {
			nodeVolumePathStat = originalStat
			nodeVolumePathFS = originalStatfs
		})

		nodeVolumePathStat = func(name string) (os.FileInfo, error) {
			return originalStat(name)
		}
		nodeVolumePathFS = func(path string, buf *unix.Statfs_t) error {
			return syscall.ENOTCONN
		}

		response, err := ns.NodeGetVolumeStats(context.Background(), &csi.NodeGetVolumeStatsRequest{
			VolumeId:   "cephfs:test-volume-id",
			VolumePath: tempDir,
		})

		assert.Nil(t, response)
		assert.Error(t, err)
		assert.Equal(t, codes.FailedPrecondition, status.Code(err))
		assert.Contains(t, err.Error(), "stale CephFS mount detected")
	})

	t.Run("maps stale local disk statfs to failed precondition", func(t *testing.T) {
		tempDir := t.TempDir()
		ns := getTestNodeServer([]string{tempDir})
		ns.localDiskSessions = newLocalDiskSessionStore(t.TempDir())
		ns.recordLocalDiskSession(localDiskSession{
			VolumeID:          "test-volume-id",
			StagingTargetPath: tempDir,
			PVCNamespace:      "default",
			PVCName:           "claim",
		})

		originalStat := nodeVolumePathStat
		originalStatfs := nodeVolumePathFS
		t.Cleanup(func() {
			nodeVolumePathStat = originalStat
			nodeVolumePathFS = originalStatfs
		})

		nodeVolumePathStat = func(name string) (os.FileInfo, error) {
			return originalStat(name)
		}
		nodeVolumePathFS = func(path string, buf *unix.Statfs_t) error {
			return unix.EIO
		}

		response, err := ns.NodeGetVolumeStats(context.Background(), &csi.NodeGetVolumeStatsRequest{
			VolumeId:   "test-volume-id",
			VolumePath: tempDir,
		})

		assert.Nil(t, response)
		assert.Error(t, err)
		assert.Equal(t, codes.FailedPrecondition, status.Code(err))
		assert.Contains(t, err.Error(), "stale local disk mount detected")
	})
}

func TestNodeExpandVolume(t *testing.T) {
	const requiredBytes = int64(2 * 1024 * 1024 * 1024)

	setFilesystemBytesSequence := func(sequence []int64) {
		index := 0
		nodeVolumePathFS = func(_ string, buf *unix.Statfs_t) error {
			sizeBytes := sequence[len(sequence)-1]
			if index < len(sequence) {
				sizeBytes = sequence[index]
				index++
			}
			buf.Bsize = 4096
			buf.Blocks = uint64(sizeBytes / int64(buf.Bsize))
			buf.Bavail = buf.Blocks
			buf.Bfree = buf.Blocks
			buf.Files = 1024
			buf.Ffree = 1024
			return nil
		}
	}

	makeFilesystemRequest := func(volumePath string) *csi.NodeExpandVolumeRequest {
		return &csi.NodeExpandVolumeRequest{
			VolumeId:          "test-volume-id",
			VolumePath:        volumePath,
			StagingTargetPath: volumePath,
			CapacityRange: &csi.CapacityRange{
				RequiredBytes: requiredBytes,
			},
			VolumeCapability: &csi.VolumeCapability{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{FsType: "xfs"},
				},
			},
		}
	}

	t.Run("returns immediately for block volume", func(t *testing.T) {
		tempDir := t.TempDir()
		ns := getTestNodeServer([]string{tempDir})
		response, err := ns.NodeExpandVolume(context.Background(), &csi.NodeExpandVolumeRequest{
			VolumeId:   "test-volume-id",
			VolumePath: tempDir,
			CapacityRange: &csi.CapacityRange{
				RequiredBytes: requiredBytes,
			},
			VolumeCapability: &csi.VolumeCapability{
				AccessType: &csi.VolumeCapability_Block{
					Block: &csi.VolumeCapability_BlockVolume{},
				},
			},
		})
		assert.NoError(t, err)
		assert.Equal(t, &csi.NodeExpandVolumeResponse{CapacityBytes: requiredBytes}, response)
	})

	t.Run("accepts fully expanded ext4 with metadata overhead", func(t *testing.T) {
		originalStatfs := nodeVolumePathFS
		originalSleep := nodeExpandSleep
		originalNow := nodeNow
		originalResizeFS := nodeResizeFS
		originalGOOS := nodeRuntimeGOOS
		t.Cleanup(func() {
			nodeVolumePathFS = originalStatfs
			nodeExpandSleep = originalSleep
			nodeNow = originalNow
			nodeResizeFS = originalResizeFS
			nodeRuntimeGOOS = originalGOOS
		})

		const requiredBytes = int64(42949672960)
		volumePath := t.TempDir()
		devicePath := filepath.Join(t.TempDir(), "device")
		assert.NoError(t, os.WriteFile(devicePath, []byte("x"), 0o644))
		assert.NoError(t, os.Truncate(devicePath, requiredBytes))

		ns := getTestNodeServerWithMountPoints([]mount.MountPoint{
			{Path: volumePath, Device: devicePath},
		})
		ns.Driver.PluginConfig.OverrideVal(config.NodeExpandVerifyTimeoutSecondsVar, 30)
		ns.Driver.PluginConfig.OverrideVal(config.NodeExpandRetryIntervalSecondsVar, 2)
		ns.Driver.PluginConfig.OverrideVal(config.NodeExpandSizeToleranceBytesVar, 536870912)

		nodeRuntimeGOOS = "linux"
		now := time.Unix(0, 0)
		nodeNow = func() time.Time { return now }
		nodeExpandSleep = func(_ context.Context, d time.Duration) error { now = now.Add(d); return nil }

		resizeCalls := 0
		nodeResizeFS = func(_ exec.Interface, _, _ string) (bool, error) {
			resizeCalls++
			return true, nil
		}
		setFilesystemBytesSequence([]int64{42158374912})

		request := makeFilesystemRequest(volumePath)
		request.CapacityRange.RequiredBytes = requiredBytes
		request.VolumeCapability.GetMount().FsType = "ext4"
		response, err := ns.NodeExpandVolume(context.Background(), request)
		assert.NoError(t, err)
		assert.Equal(t, &csi.NodeExpandVolumeResponse{CapacityBytes: requiredBytes}, response)
		assert.Equal(t, 1, resizeCalls)
	})

	t.Run("waits for full device capacity before one successful resize", func(t *testing.T) {
		originalStatfs := nodeVolumePathFS
		originalSleep := nodeExpandSleep
		originalNow := nodeNow
		originalResizeFS := nodeResizeFS
		originalGOOS := nodeRuntimeGOOS
		t.Cleanup(func() {
			nodeVolumePathFS = originalStatfs
			nodeExpandSleep = originalSleep
			nodeNow = originalNow
			nodeResizeFS = originalResizeFS
			nodeRuntimeGOOS = originalGOOS
		})

		volumePath := t.TempDir()
		devicePath := filepath.Join(t.TempDir(), "device")
		assert.NoError(t, os.WriteFile(devicePath, []byte("x"), 0o644))
		assert.NoError(t, os.Truncate(devicePath, requiredBytes/2))

		ns := getTestNodeServerWithMountPoints([]mount.MountPoint{
			{Path: volumePath, Device: devicePath},
		})
		ns.Driver.PluginConfig.OverrideVal(config.NodeExpandVerifyTimeoutSecondsVar, 30)
		ns.Driver.PluginConfig.OverrideVal(config.NodeExpandRetryIntervalSecondsVar, 2)
		ns.Driver.PluginConfig.OverrideVal(config.NodeExpandSizeToleranceBytesVar, 0)

		nodeRuntimeGOOS = "linux"
		now := time.Unix(0, 0)
		nodeNow = func() time.Time { return now }
		nodeExpandSleep = func(_ context.Context, d time.Duration) error {
			now = now.Add(d)
			if now.Sub(time.Unix(0, 0)) >= 4*time.Second {
				assert.NoError(t, os.Truncate(devicePath, requiredBytes))
			}
			return nil
		}

		resizeCalls := 0
		nodeResizeFS = func(_ exec.Interface, _, _ string) (bool, error) {
			resizeCalls++
			return true, nil
		}
		setFilesystemBytesSequence([]int64{requiredBytes - 67108864})

		response, err := ns.NodeExpandVolume(context.Background(), makeFilesystemRequest(volumePath))
		assert.NoError(t, err)
		assert.Equal(t, &csi.NodeExpandVolumeResponse{CapacityBytes: requiredBytes}, response)
		assert.Equal(t, 1, resizeCalls)
		assert.Equal(t, 4*time.Second, now.Sub(time.Unix(0, 0)))
	})

	t.Run("returns deadline exceeded without resizing a permanently short device", func(t *testing.T) {
		originalStatfs := nodeVolumePathFS
		originalSleep := nodeExpandSleep
		originalNow := nodeNow
		originalResizeFS := nodeResizeFS
		originalGOOS := nodeRuntimeGOOS
		t.Cleanup(func() {
			nodeVolumePathFS = originalStatfs
			nodeExpandSleep = originalSleep
			nodeNow = originalNow
			nodeResizeFS = originalResizeFS
			nodeRuntimeGOOS = originalGOOS
		})

		volumePath := t.TempDir()
		devicePath := filepath.Join(t.TempDir(), "device")
		assert.NoError(t, os.WriteFile(devicePath, []byte("x"), 0o644))
		assert.NoError(t, os.Truncate(devicePath, requiredBytes/2))

		ns := getTestNodeServerWithMountPoints([]mount.MountPoint{
			{Path: volumePath, Device: devicePath},
		})
		ns.Driver.PluginConfig.OverrideVal(config.NodeExpandVerifyTimeoutSecondsVar, 10)
		ns.Driver.PluginConfig.OverrideVal(config.NodeExpandRetryIntervalSecondsVar, 5)
		ns.Driver.PluginConfig.OverrideVal(config.NodeExpandSizeToleranceBytesVar, 0)

		nodeRuntimeGOOS = "linux"
		now := time.Unix(0, 0)
		nodeNow = func() time.Time { return now }
		nodeExpandSleep = func(_ context.Context, d time.Duration) error { now = now.Add(d); return nil }

		resizeCalls := 0
		nodeResizeFS = func(_ exec.Interface, _, _ string) (bool, error) {
			resizeCalls++
			return true, nil
		}
		setFilesystemBytesSequence([]int64{requiredBytes / 2})

		response, err := ns.NodeExpandVolume(context.Background(), makeFilesystemRequest(volumePath))
		assert.Nil(t, response)
		assert.Error(t, err)
		assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
		assert.Contains(t, err.Error(), "requested_bytes")
		assert.Zero(t, resizeCalls)
	})

	t.Run("waits for device expansion before resizing filesystem", func(t *testing.T) {
		originalStatfs := nodeVolumePathFS
		originalSleep := nodeExpandSleep
		originalNow := nodeNow
		originalResizeFS := nodeResizeFS
		originalGOOS := nodeRuntimeGOOS
		t.Cleanup(func() {
			nodeVolumePathFS = originalStatfs
			nodeExpandSleep = originalSleep
			nodeNow = originalNow
			nodeResizeFS = originalResizeFS
			nodeRuntimeGOOS = originalGOOS
		})

		volumePath := t.TempDir()
		devicePath := filepath.Join(t.TempDir(), "device")
		assert.NoError(t, os.WriteFile(devicePath, []byte("x"), 0o644))
		assert.NoError(t, os.Truncate(devicePath, requiredBytes/2))

		ns := getTestNodeServerWithMountPoints([]mount.MountPoint{
			{Path: volumePath, Device: devicePath},
		})
		ns.Driver.PluginConfig.OverrideVal(config.NodeExpandVerifyTimeoutSecondsVar, 20)
		ns.Driver.PluginConfig.OverrideVal(config.NodeExpandRetryIntervalSecondsVar, 2)
		ns.Driver.PluginConfig.OverrideVal(config.NodeExpandSizeToleranceBytesVar, 0)

		nodeRuntimeGOOS = "linux"
		now := time.Unix(0, 0)
		nodeNow = func() time.Time { return now }

		sleepCalls := 0
		nodeExpandSleep = func(_ context.Context, d time.Duration) error {
			sleepCalls++
			now = now.Add(d)
			if sleepCalls == 1 {
				assert.NoError(t, os.Truncate(devicePath, requiredBytes))
			}
			return nil
		}

		resizeCalls := 0
		nodeResizeFS = func(_ exec.Interface, _, _ string) (bool, error) {
			resizeCalls++
			return true, nil
		}
		setFilesystemBytesSequence([]int64{requiredBytes})

		response, err := ns.NodeExpandVolume(context.Background(), makeFilesystemRequest(volumePath))
		assert.NoError(t, err)
		assert.Equal(t, &csi.NodeExpandVolumeResponse{CapacityBytes: requiredBytes}, response)
		assert.Equal(t, 1, sleepCalls)
		assert.Equal(t, 1, resizeCalls)
	})
}

// Resize=false is a negative result, even with full device/statfs capacity.
func TestNodeExpandUnperformedResizeAndCephFS(t *testing.T) {
	t.Run("unperformed resize", func(t *testing.T) {
		oldResize, oldGOOS, oldFS := nodeResizeFS, nodeRuntimeGOOS, nodeVolumePathFS
		t.Cleanup(func() { nodeResizeFS, nodeRuntimeGOOS, nodeVolumePathFS = oldResize, oldGOOS, oldFS })
		nodeRuntimeGOOS = "linux"
		nodeResizeFS = func(exec.Interface, string, string) (bool, error) { return false, nil }
		nodeVolumePathFS = func(_ string, st *unix.Statfs_t) error { st.Bsize = 4096; st.Blocks = 512; return nil }
		device := filepath.Join(t.TempDir(), "device")
		assert.NoError(t, os.WriteFile(device, make([]byte, 4096), 0600))
		volumePath := t.TempDir()
		ns := getTestNodeServerWithMountPoints([]mount.MountPoint{{Path: volumePath, Device: device}})
		response, err := ns.NodeExpandVolume(context.Background(), &csi.NodeExpandVolumeRequest{VolumeId: "owned-fixture", VolumePath: volumePath, StagingTargetPath: volumePath, CapacityRange: &csi.CapacityRange{RequiredBytes: 4096}})
		assert.Nil(t, response)
		assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	})
	t.Run("CephFS remains unsupported", func(t *testing.T) {
		ns := getTestNodeServer(nil)
		response, err := ns.NodeExpandVolume(context.Background(), &csi.NodeExpandVolumeRequest{VolumeId: "cephfs:test", VolumePath: "/fixture", CapacityRange: &csi.CapacityRange{RequiredBytes: 4096}})
		assert.Nil(t, response)
		assert.Equal(t, codes.Unimplemented, status.Code(err))
	})
}

func TestNodeGetCapabilities(t *testing.T) {
	tempDir := t.TempDir()
	tcs := []struct {
		name           string
		request        *csi.NodeGetCapabilitiesRequest
		expectResponse *csi.NodeGetCapabilitiesResponse
		expectError    bool
	}{
		{
			name:    "[Success] Test capabilities",
			request: &csi.NodeGetCapabilitiesRequest{},
			expectResponse: &csi.NodeGetCapabilitiesResponse{
				Capabilities: []*csi.NodeServiceCapability{
					{
						Type: &csi.NodeServiceCapability_Rpc{
							Rpc: &csi.NodeServiceCapability_RPC{
								Type: csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME,
							},
						},
					},
					{
						Type: &csi.NodeServiceCapability_Rpc{
							Rpc: &csi.NodeServiceCapability_RPC{
								Type: csi.NodeServiceCapability_RPC_EXPAND_VOLUME,
							},
						},
					},
					{
						Type: &csi.NodeServiceCapability_Rpc{
							Rpc: &csi.NodeServiceCapability_RPC{
								Type: csi.NodeServiceCapability_RPC_GET_VOLUME_STATS,
							},
						},
					},
				},
			},
			expectError: false,
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			ns := getTestNodeServer([]string{tempDir})
			response, err := ns.NodeGetCapabilities(context.Background(), tc.request)
			if tc.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
			if tc.expectResponse != nil {
				assert.Equal(t, tc.expectResponse, response)
			} else {
				assert.NotNil(t, response)
			}
		})
	}
}

func TestNodeGetInfo(t *testing.T) {
	tempDir := t.TempDir()
	tcs := []struct {
		name           string
		request        *csi.NodeGetInfoRequest
		expectResponse *csi.NodeGetInfoResponse
		expectError    bool
	}{
		{
			name:    "[Success] Test retrieved node info",
			request: &csi.NodeGetInfoRequest{},
			expectResponse: &csi.NodeGetInfoResponse{
				NodeId:            "test-node-id",
				MaxVolumesPerNode: 30,
			},
			expectError: false,
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			ns := getTestNodeServer([]string{tempDir})
			response, err := ns.NodeGetInfo(context.Background(), tc.request)
			if tc.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
			if tc.expectResponse != nil {
				assert.Equal(t, tc.expectResponse, response)
			} else {
				assert.NotNil(t, response)
			}
		})
	}
}

func TestNodeGetInfoRetriesAuthoritativeTopologyRead(t *testing.T) {
	node := newReadyNode("worker", true)
	node.Labels = map[string]string{topologySystemDSLabel: "104"}
	client := fake.NewSimpleClientset(node)
	nodeReads := 0
	client.PrependReactor("get", "nodes", func(action ktesting.Action) (bool, runtime.Object, error) {
		nodeReads++
		if nodeReads == 1 {
			return true, nil, apierrors.NewTimeoutError("Node observation timed out", 1)
		}
		return false, nil, nil
	})
	ns := getTestNodeServer(nil)
	ns.Driver.nodeID = node.Name
	ns.Driver.featureGates.TopologyAccessibility = true
	ns.Driver.PluginConfig.OverrideVal(config.NodeTopologySystemDSVar, "0")
	ns.Driver.kubeRuntime = &KubeRuntime{client: client, enabled: true}

	info, err := ns.NodeGetInfo(context.Background(), &csi.NodeGetInfoRequest{})
	assert.Equal(t, codes.Unavailable, status.Code(err))
	assert.Nil(t, info)
	info, err = ns.NodeGetInfo(context.Background(), &csi.NodeGetInfoRequest{})
	assert.NoError(t, err)
	assert.Equal(t, map[string]string{topologySystemDSLabel: "104"}, info.GetAccessibleTopology().GetSegments())
	assert.Equal(t, 2, nodeReads)
}

func TestNodeGetInfoStrictTopologyRecoversAfterLabelAcquisition(t *testing.T) {
	ctx := context.Background()
	node := newReadyNode("worker", true)
	client := fake.NewSimpleClientset(node)
	ns := getTestNodeServer(nil)
	ns.Driver.nodeID = node.Name
	ns.Driver.PluginConfig.OverrideVal(config.NodeRequireTopologyVar, true)
	ns.Driver.featureGates = loadFeatureGates(ns.Driver.PluginConfig)
	ns.Driver.kubeRuntime = &KubeRuntime{client: client, enabled: true}
	for _, label := range []string{"", "0104", "0"} {
		node.Labels = map[string]string{"topology.opennebula.sparkaiur.io/system-ds": label}
		_, err := client.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})
		if !assert.NoError(t, err) {
			return
		}
		info, err := ns.NodeGetInfo(ctx, &csi.NodeGetInfoRequest{})
		if label == "0" {
			assert.NoError(t, err)
			assert.Equal(t, map[string]string{"topology.opennebula.sparkaiur.io/system-ds": "0"}, info.GetAccessibleTopology().GetSegments())
		} else {
			assert.Equal(t, codes.Unavailable, status.Code(err))
			assert.Nil(t, info)
		}
	}
}

func TestNodeGetInfoIncludesAccessibleTopologyWhenEnabled(t *testing.T) {
	tempDir := t.TempDir()
	ns := getTestNodeServer([]string{tempDir})
	ns.Driver.featureGates.TopologyAccessibility = true
	ns.Driver.PluginConfig.OverrideVal(config.NodeTopologySystemDSVar, "111")

	response, err := ns.NodeGetInfo(context.Background(), &csi.NodeGetInfoRequest{})
	assert.NoError(t, err)
	if assert.NotNil(t, response.GetAccessibleTopology()) {
		assert.Equal(t, "111", response.GetAccessibleTopology().Segments[topologySystemDSLabel])
	}
}

func TestNodeExpandDeadlineInterruptsDeviceWait(t *testing.T) {
	oldGOOS := nodeRuntimeGOOS
	t.Cleanup(func() { nodeRuntimeGOOS = oldGOOS })
	nodeRuntimeGOOS = "linux"
	device := filepath.Join(t.TempDir(), "device")
	assert.NoError(t, os.WriteFile(device, []byte("short"), 0600))
	volumePath := t.TempDir()
	ns := getTestNodeServerWithMountPoints([]mount.MountPoint{{Path: volumePath, Device: device}})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	started := time.Now()
	response, err := ns.NodeExpandVolume(ctx, &csi.NodeExpandVolumeRequest{VolumeId: "owned-fixture", VolumePath: volumePath, StagingTargetPath: volumePath, CapacityRange: &csi.CapacityRange{RequiredBytes: 4096}})
	assert.Nil(t, response)
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
	assert.Less(t, time.Since(started), time.Second, "RPC deadline must interrupt the two-second device retry wait")
}
