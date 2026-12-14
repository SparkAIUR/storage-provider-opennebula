package driver

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/assert"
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
	"k8s.io/utils/ptr"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestLoadFeatureGatesIncludesCephFSRecoveryDefaults(t *testing.T) {
	gates := defaultFeatureGates()
	assert.True(t, gates.CephFSPersistentRecovery)
	assert.False(t, gates.CephFSKernelMounts)

	cfg := config.LoadConfiguration()
	cfg.OverrideVal(config.FeatureGatesVar, "cephfsPersistentRecovery=false,cephfsKernelMounts=true")
	loaded := loadFeatureGates(cfg)
	assert.False(t, loaded.CephFSPersistentRecovery)
	assert.True(t, loaded.CephFSKernelMounts)
}

func TestStageSharedFilesystemPersistsSessionAndCredentials(t *testing.T) {
	withSharedFilesystemTestPaths(t)

	ns := getTestNodeServer(nil)
	volumeID, stagePath, _ := sharedFilesystemFixturePaths(t, ns, "test")

	resp, err := ns.NodeStageVolume(context.Background(), newSharedFilesystemStageRequest(volumeID, stagePath, "fuse"))
	require.NoError(t, err)
	assert.Equal(t, &csi.NodeStageVolumeResponse{}, resp)

	session, exists, err := ns.sharedFilesystemRecovery.store.Load(volumeID)
	require.NoError(t, err)
	require.True(t, exists)
	assert.Equal(t, sharedFilesystemMounterFuse, session.Mounter)
	assert.Equal(t, "csi-node", session.UserID)
	assert.Equal(t, []string{"mon1", "mon2"}, session.Monitors)
	assert.Equal(t, "/kubernetes/dynamic/test", session.Subpath)

	_, err = os.Stat(sharedCephFSKeyringPath(stagePath))
	assert.NoError(t, err)
	_, err = os.Stat(sharedCephFSSecretPath(stagePath))
	assert.NoError(t, err)
}

func TestNodeGetVolumeStatsQueuesRecoveryForStaleCephFSMount(t *testing.T) {
	withSharedFilesystemTestPaths(t)

	tempDir := t.TempDir()
	volumeID := "cephfs:test-stale-stats"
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

	resp, err := ns.NodeGetVolumeStats(context.Background(), &csi.NodeGetVolumeStatsRequest{
		VolumeId:   volumeID,
		VolumePath: tempDir,
	})

	assert.Nil(t, resp)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "stale CephFS mount detected")

	ns.sharedFilesystemRecovery.mu.Lock()
	_, queued := ns.sharedFilesystemRecovery.queued[volumeID]
	ns.sharedFilesystemRecovery.mu.Unlock()
	assert.True(t, queued)
}

func TestSharedFilesystemRecoveryRebindsMissingTarget(t *testing.T) {
	withSharedFilesystemTestPaths(t)

	ns := getTestNodeServer(nil)
	volumeID, stagePath, targetPath := stageSharedFilesystemFixture(t, ns, "rebind")
	var err error

	_, err = ns.NodePublishVolume(context.Background(), newSharedFilesystemPublishRequest(volumeID, stagePath, targetPath))
	require.NoError(t, err)
	session, exists, err := ns.sharedFilesystemRecovery.store.Load(volumeID)
	require.NoError(t, err)
	require.True(t, exists)
	require.Len(t, session.PublishedTargets, 1)

	fakeMounter, ok := ns.mounter.Interface.(*mount.FakeMounter)
	require.True(t, ok)
	filtered := make([]mount.MountPoint, 0, len(fakeMounter.MountPoints))
	for _, mountPoint := range fakeMounter.MountPoints {
		if mountPoint.Path == targetPath {
			continue
		}
		filtered = append(filtered, mountPoint)
	}
	fakeMounter.MountPoints = filtered

	err = ns.sharedFilesystemRecovery.recoverVolume(context.Background(), volumeID)
	require.NoError(t, err)

	check, err := ns.checkMountPoint(stagePath, targetPath, nil)
	require.NoError(t, err)
	assert.True(t, check.targetIsMountPoint)
}

func TestSharedFilesystemPublishRejectsStaleStageWithoutBinding(t *testing.T) {
	withSharedFilesystemTestPaths(t)

	ns := getTestNodeServer(nil)
	ns.Driver.featureGates.CephFSSelfHealing = false
	volumeID, stagePath, targetPath := stageSharedFilesystemFixture(t, ns, "stale-stage-publish")

	originalDetect := detectSharedFilesystemMount
	detectSharedFilesystemMount = func(path string) error {
		if path == stagePath {
			return syscall.ENOTCONN
		}
		return originalDetect(path)
	}
	t.Cleanup(func() {
		detectSharedFilesystemMount = originalDetect
	})

	resp, err := ns.NodePublishVolume(context.Background(), newSharedFilesystemPublishRequest(volumeID, stagePath, targetPath))
	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "stale shared filesystem staging target")

	check, checkErr := ns.checkMountPoint(stagePath, targetPath, nil)
	require.NoError(t, checkErr)
	assert.False(t, check.targetIsMountPoint)
}

func TestSharedFilesystemPublishRehydratesMissingSession(t *testing.T) {
	withSharedFilesystemTestPaths(t)

	ns := getTestNodeServer(nil)
	volumeID, stagePath, targetPath := stageSharedFilesystemFixture(t, ns, "rehydrate")
	stageReq := newSharedFilesystemStageRequest(volumeID, stagePath, "fuse")
	require.NoError(t, ns.deleteSharedFilesystemSession(volumeID))
	var err error

	publishReq := newSharedFilesystemPublishRequest(volumeID, stagePath, targetPath)
	for key, value := range stageReq.GetPublishContext() {
		publishReq.PublishContext[key] = value
	}

	_, err = ns.NodePublishVolume(context.Background(), publishReq)
	require.NoError(t, err)

	session, exists, err := ns.sharedFilesystemRecovery.store.Load(volumeID)
	require.NoError(t, err)
	require.True(t, exists)
	assert.Equal(t, "csi-node", session.UserID)
	require.Len(t, session.PublishedTargets, 1)
	assert.Equal(t, targetPath, session.PublishedTargets[0].TargetPath)
}

func TestSharedFilesystemRestageRehydratesStaleSession(t *testing.T) {
	for _, mountBecomesHealthy := range []bool{true, false} {
		name := "recovered"
		if !mountBecomesHealthy {
			name = "still-disconnected"
		}
		t.Run(name, func(t *testing.T) {
			withSharedFilesystemTestPaths(t)
			ns := getTestNodeServer(nil)
			ns.Driver.featureGates.CephFSSelfHealing = true
			id, stage, target := stageSharedFilesystemFixture(t, ns, "restage-missing-record")
			_, err := ns.NodePublishVolume(context.Background(), newSharedFilesystemPublishRequest(id, stage, target))
			require.NoError(t, err)
			// A client can outlive a missing session record. Kubelet's adjacent
			// metadata and the existing mount identities still prove its targets.
			require.NoError(t, ns.deleteSharedFilesystemSession(id))
			healthy := false
			ns.sharedFS.probe = func(context.Context, string) error {
				if !healthy {
					return syscall.ENOTCONN
				}
				return nil
			}
			mountAttempts := 0
			originalFuse := ns.sharedFS.fuse
			ns.sharedFS.fuse = func(ctx context.Context, session sharedFilesystemSession, args []string) error {
				mountAttempts++
				persisted, exists, err := ns.sharedFilesystemRecovery.store.Load(id)
				require.NoError(t, err)
				require.True(t, exists, "mount intent must be durable before remount")
				require.Len(t, persisted.PublishedTargets, 1)
				require.Equal(t, target, persisted.PublishedTargets[0].TargetPath)
				healthy = mountBecomesHealthy
				return originalFuse(ctx, session, args)
			}

			response, err := ns.NodeStageVolume(context.Background(), newSharedFilesystemStageRequest(id, stage, "fuse"))
			if mountBecomesHealthy {
				require.NoError(t, err)
				require.NotNil(t, response)
				require.NoError(t, ns.verifySharedFilesystemBind(stage, target))
			} else {
				require.Error(t, err, "a disconnected stage cannot be acknowledged as staged")
				require.Nil(t, response)
			}
			require.Equal(t, 1, mountAttempts, "restage must actually recover the disconnected mount")
			persisted, exists, err := ns.sharedFilesystemRecovery.store.Load(id)
			require.NoError(t, err)
			require.True(t, exists)
			require.Len(t, persisted.PublishedTargets, 1, "discovered bind intent must survive recovery failures")
		})
	}
}

func TestSharedFilesystemReadonlyPublishOverridesWritableCapabilityFlags(t *testing.T) {
	for _, test := range []struct {
		name  string
		flags []string
		keep  []string
	}{
		{name: "rw", flags: []string{"rw"}},
		{name: "comma-separated", flags: []string{"noexec,rw,nodev"}, keep: []string{"noexec", "nodev"}},
		{name: "duplicates", flags: []string{"ro", "rw", "ro"}},
		{name: "mixed-duplicates", flags: []string{"ro,rw,ro", "nosuid,rw"}, keep: []string{"nosuid"}},
	} {
		for _, partial := range []bool{false, true} {
			name := test.name + "/complete-bind"
			if partial {
				name = test.name + "/partial-bind"
			}
			t.Run(name, func(t *testing.T) {
				withSharedFilesystemTestPaths(t)
				ns := getTestNodeServer(nil)
				id, stage, target := stageSharedFilesystemFixture(t, ns, "readonly-capability")
				req := newSharedFilesystemPublishRequest(id, stage, target)
				req.Readonly = true
				req.VolumeCapability.GetMount().MountFlags = test.flags
				bind := ns.sharedFS.bind
				leaveWritable := partial
				ns.sharedFS.bind = func(ctx context.Context, stage, target string, options []string) error {
					// Model mount's effective ro/rw state, including comma-separated
					// options. Mountinfo reports that effective state, not the input.
					readonly := false
					var effective []string
					for _, argument := range options {
						for _, option := range strings.Split(argument, ",") {
							switch option = strings.TrimSpace(option); option {
							case "ro":
								readonly = true
							case "rw":
								readonly = false
							default:
								effective = append(effective, option)
							}
						}
					}
					if readonly && !leaveWritable {
						effective = append(effective, "ro")
					} else {
						effective = append(effective, "rw")
					}
					if err := bind(ctx, stage, target, effective); err != nil {
						return err
					}
					if leaveWritable {
						return syscall.EIO
					}
					return nil
				}

				_, err := ns.NodePublishVolume(context.Background(), req)
				if partial {
					require.Error(t, err)
					_, err = ns.NodePublishVolume(context.Background(), req)
					require.Error(t, err, "readonly retry cannot accept a writable partial bind")
					session, _, err := ns.sharedFilesystemRecovery.store.Load(id)
					require.NoError(t, err)
					health, err := ns.evaluateSharedFilesystemSession(context.Background(), session)
					require.NoError(t, err)
					require.Len(t, health.TargetsToRebind, 1)
					leaveWritable = false
					require.NoError(t, ns.sharedFilesystemRecovery.recoverVolume(context.Background(), id))
				} else {
					require.NoError(t, err)
				}
				actual, mounted, err := ns.mountPointForPath(target)
				require.NoError(t, err)
				require.True(t, mounted)
				require.Contains(t, actual.Opts, "ro", "explicit readonly must determine the effective bind permission")
				require.NotContains(t, actual.Opts, "rw")
				for _, option := range test.keep {
					require.Contains(t, actual.Opts, option)
				}
				_, err = ns.NodePublishVolume(context.Background(), req)
				require.NoError(t, err)
			})
		}
	}
}

func TestSharedFilesystemGarbageCollectSkipsWhenPodLookupUnknown(t *testing.T) {
	withSharedFilesystemTestPaths(t)

	ns := getTestNodeServer(nil)
	client := fake.NewSimpleClientset()
	client.PrependReactor("list", "pods", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("api unavailable")
	})
	ns.Driver.kubeRuntime = &KubeRuntime{client: client, enabled: true}

	volumeID := "cephfs:test-gc-pod-lookup-unknown"
	session := sharedFilesystemSession{
		VolumeID:          volumeID,
		StagingTargetPath: filepath.Join(t.TempDir(), "globalmount"),
		PublishedTargets: []sharedFilesystemPublishedTarget{
			{TargetPath: "/var/lib/kubelet/pods/test-pod-uid/volumes/kubernetes.io~csi/pvc-test/mount"},
		},
	}
	require.NoError(t, ns.recordSharedFilesystemSession(session))

	collected, gcErr := ns.sharedFilesystemRecovery.garbageCollectOrphanedSession(context.Background(), session)
	require.NoError(t, gcErr)
	assert.False(t, collected)

	_, exists, err := ns.sharedFilesystemRecovery.store.Load(volumeID)
	require.NoError(t, err)
	assert.True(t, exists)
}

func TestMountSharedFilesystemSessionRecreatesMissingStagePath(t *testing.T) {
	withSharedFilesystemTestPaths(t)

	ns := getTestNodeServer(nil)
	volumeID, stagePath, _ := sharedFilesystemFixturePaths(t, ns, "missing-stage-path")

	_, err := ns.NodeStageVolume(context.Background(), newSharedFilesystemStageRequest(volumeID, stagePath, "fuse"))
	require.NoError(t, err)

	require.NoError(t, os.RemoveAll(stagePath))
	_, err = os.Stat(stagePath)
	require.Error(t, err)
	require.True(t, os.IsNotExist(err))

	session, exists, err := ns.sharedFilesystemRecovery.store.Load(volumeID)
	require.NoError(t, err)
	require.True(t, exists)

	require.NoError(t, ns.mountSharedFilesystemSession(context.Background(), session))

	info, err := os.Stat(stagePath)
	require.NoError(t, err)
	assert.True(t, info.IsDir())
}

func TestStageSharedFilesystemKernelMounterRequiresFeatureGate(t *testing.T) {
	withSharedFilesystemTestPaths(t)

	ns := getTestNodeServer(nil)
	volumeID, stagePath, _ := sharedFilesystemFixturePaths(t, ns, "kernel-gate")
	_, err := ns.NodeStageVolume(context.Background(), newSharedFilesystemStageRequest(volumeID, stagePath, "kernel"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cephfsKernelMounts=true")
}

func TestStageSharedFilesystemKernelMounterSucceedsWhenEnabled(t *testing.T) {
	withSharedFilesystemTestPaths(t)

	procFile := filepath.Join(t.TempDir(), "filesystems")
	require.NoError(t, os.WriteFile(procFile, []byte("nodev\tceph\n"), 0o644))
	sharedFilesystemProcFilesystemsPath = procFile

	ns := getTestNodeServer(nil)
	volumeID, stagePath, _ := sharedFilesystemFixturePaths(t, ns, "kernel-success")
	ns.Driver.featureGates.CephFSKernelMounts = true

	resp, err := ns.NodeStageVolume(context.Background(), newSharedFilesystemStageRequest(volumeID, stagePath, "kernel"))
	require.NoError(t, err)
	assert.Equal(t, &csi.NodeStageVolumeResponse{}, resp)

	session, exists, err := ns.sharedFilesystemRecovery.store.Load(volumeID)
	require.NoError(t, err)
	require.True(t, exists)
	assert.Equal(t, sharedFilesystemMounterKernel, session.Mounter)

	_, err = os.Stat(sharedCephFSSecretPath(stagePath))
	assert.NoError(t, err)
}

func TestHostSupportsCephKernelClient(t *testing.T) {
	tempFile := filepath.Join(t.TempDir(), "filesystems")

	require.NoError(t, os.WriteFile(tempFile, []byte("nodev\text4\n"), 0o644))
	supported, err := hostSupportsCephKernelClient(tempFile)
	require.NoError(t, err)
	assert.False(t, supported)

	require.NoError(t, os.WriteFile(tempFile, []byte("nodev\tceph\n"), 0o644))
	supported, err = hostSupportsCephKernelClient(tempFile)
	require.NoError(t, err)
	assert.True(t, supported)
}

func withSharedFilesystemTestPaths(t *testing.T) {
	t.Helper()

	originalSessionRoot := sharedFilesystemSessionRootPath
	originalProcFilesystems := sharedFilesystemProcFilesystemsPath
	sharedFilesystemSessionRootPath = filepath.Join(t.TempDir(), "cephfs-sessions")
	sharedFilesystemProcFilesystemsPath = "/proc/filesystems"

	t.Cleanup(func() {
		sharedFilesystemSessionRootPath = originalSessionRoot
		sharedFilesystemProcFilesystemsPath = originalProcFilesystems
	})
}

func newSharedFilesystemStageRequest(volumeID, stagePath, mounter string) *csi.NodeStageVolumeRequest {
	subpath := "/kubernetes/dynamic/test"
	if metadata, err := opennebula.DecodeSharedVolumeID(volumeID); err == nil {
		subpath = metadata.Subpath
	}
	return &csi.NodeStageVolumeRequest{
		VolumeId:          volumeID,
		StagingTargetPath: stagePath,
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{FsType: "xfs"},
			},
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
			},
		},
		VolumeContext: map[string]string{
			storageClassParamCephFSMounter: mounter,
		},
		PublishContext: map[string]string{
			sharedPublishContextShareBackend:   "cephfs",
			sharedPublishContextCephFSMonitors: "mon1,mon2",
			sharedPublishContextCephFSFSName:   "cephfs-prod",
			sharedPublishContextCephFSSubpath:  subpath,
			sharedPublishContextCephFSReadonly: "false",
		},
		Secrets: map[string]string{
			sharedNodeStageSecretUserIDKey:  "csi-node",
			sharedNodeStageSecretUserKeyKey: "super-secret",
		},
	}
}

func newSharedFilesystemPublishRequest(volumeID, stagePath, targetPath string) *csi.NodePublishVolumeRequest {
	return &csi.NodePublishVolumeRequest{
		VolumeId:          volumeID,
		StagingTargetPath: stagePath,
		TargetPath:        targetPath,
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{FsType: "xfs"},
			},
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
			},
		},
		PublishContext: map[string]string{
			sharedPublishContextShareBackend: "cephfs",
		},
	}
}

func TestSharedFilesystemPublishRehydratesStaleSessionWithExistingBinds(t *testing.T) {
	for _, mountBecomesHealthy := range []bool{true, false} {
		name := "recovered"
		if !mountBecomesHealthy {
			name = "still-disconnected"
		}
		t.Run(name, func(t *testing.T) {
			withSharedFilesystemTestPaths(t)
			ns := getTestNodeServer(nil)
			ns.Driver.featureGates.CephFSSelfHealing = true
			id, stage, target := stageSharedFilesystemFixture(t, ns, "publish-missing-record")
			_, err := ns.NodePublishVolume(context.Background(), newSharedFilesystemPublishRequest(id, stage, target))
			require.NoError(t, err)
			require.NoError(t, ns.deleteSharedFilesystemSession(id))
			healthy := false
			ns.sharedFS.probe = func(context.Context, string) error {
				if !healthy {
					return syscall.ENOTCONN
				}
				return nil
			}
			mountAttempts := 0
			originalFuse := ns.sharedFS.fuse
			ns.sharedFS.fuse = func(ctx context.Context, session sharedFilesystemSession, args []string) error {
				mountAttempts++
				persisted, exists, err := ns.sharedFilesystemRecovery.store.Load(id)
				require.NoError(t, err)
				require.True(t, exists, "mount intent must be durable before remount")
				require.Len(t, persisted.PublishedTargets, 1)
				require.Equal(t, target, persisted.PublishedTargets[0].TargetPath)
				healthy = mountBecomesHealthy
				return originalFuse(ctx, session, args)
			}

			request := newSharedFilesystemPublishRequest(id, stage, target)
			for key, value := range newSharedFilesystemStageRequest(id, stage, "fuse").PublishContext {
				request.PublishContext[key] = value
			}
			response, err := ns.NodePublishVolume(context.Background(), request)
			if mountBecomesHealthy {
				require.NoError(t, err)
				require.NotNil(t, response)
				require.NoError(t, ns.verifySharedFilesystemBind(stage, target))
			} else {
				require.Error(t, err, "a disconnected stage cannot be acknowledged as published")
				require.Nil(t, response)
			}
			require.Equal(t, 1, mountAttempts, "publish must actually recover the disconnected mount")
			persisted, exists, err := ns.sharedFilesystemRecovery.store.Load(id)
			require.NoError(t, err)
			require.True(t, exists)
			require.Len(t, persisted.PublishedTargets, 1, "discovered bind intent must survive recovery failures")
		})
	}
}

func TestSharedFilesystemReconstructionPreservesSiblingGenerations(t *testing.T) {
	for _, operation := range []string{"stage", "publish"} {
		for _, generation := range []string{"absent-stage", "new-stage", "ambiguous", "missing-metadata", "foreign-driver-absent-stage", "foreign-driver-new-stage", "foreign-sibling", "foreign-stage", "foreign-volume-handle"} {
			t.Run(operation+"/"+generation, func(t *testing.T) {
				withSharedFilesystemTestPaths(t)
				ns := getTestNodeServer(nil)
				ns.Driver.featureGates.CephFSSelfHealing = true
				id, stage, first := stageSharedFilesystemFixture(t, ns, "siblings")
				otherID, otherStage, otherTarget := stageSharedFilesystemFixture(t, ns, "unrelated")
				_, err := ns.NodePublishVolume(context.Background(), newSharedFilesystemPublishRequest(otherID, otherStage, otherTarget))
				require.NoError(t, err)
				second := filepath.Join(filepath.Dir(filepath.Dir(first)), "pvc-sibling", "mount")
				require.NoError(t, os.MkdirAll(filepath.Dir(second), 0750))
				payload, err := json.Marshal(sharedFilesystemVolumeData{DriverName: DefaultDriverName, VolumeHandle: id, SpecVolID: "pvc-sibling", NodeName: ns.Driver.nodeID})
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(filepath.Join(filepath.Dir(second), "vol_data.json"), payload, 0600))
				for _, target := range []string{first, second} {
					req := newSharedFilesystemPublishRequest(id, stage, target)
					req.Readonly = target == second
					_, err := ns.NodePublishVolume(context.Background(), req)
					require.NoError(t, err)
				}
				fakeMount := ns.mounter.Interface.(*mount.FakeMounter)
				ns.sharedFS.unmount = func(ctx context.Context, path string) error {
					if err := ctx.Err(); err != nil {
						return err
					}
					before, err := fakeMount.List()
					if err != nil {
						return err
					}
					if err := fakeMount.Unmount(path); err != nil {
						return err
					}
					for i, remaining := range fakeMount.MountPoints {
						for _, original := range before {
							if remaining.Path == original.Path {
								fakeMount.MountPoints[i] = original
							}
						}
					}
					return nil
				}
				for i := range fakeMount.MountPoints {
					if fakeMount.MountPoints[i].Path == first || fakeMount.MountPoints[i].Path == second {
						fakeMount.MountPoints[i].Device = "old-superblock"
					}
				}
				if strings.HasPrefix(generation, "foreign-") {
					for _, path := range []string{otherStage, otherTarget} {
						payload, err := json.Marshal(sharedFilesystemVolumeData{DriverName: "rook-ceph.cephfs.csi.ceph.com", VolumeHandle: "rook-volume", SpecVolID: "pvc-unrelated", NodeName: ns.Driver.nodeID})
						require.NoError(t, err)
						require.NoError(t, os.WriteFile(filepath.Join(filepath.Dir(path), "vol_data.json"), payload, 0600))
					}
					if generation == "foreign-sibling" || generation == "foreign-stage" {
						for i := range fakeMount.MountPoints {
							if fakeMount.MountPoints[i].Path == otherTarget {
								fakeMount.MountPoints[i].Device = "old-superblock"
								if generation == "foreign-stage" {
									fakeMount.MountPoints[i].Device = stage
								}
							}
						}
					}
					if generation == "foreign-volume-handle" {
						payload, err := json.Marshal(sharedFilesystemVolumeData{DriverName: "rook-ceph.cephfs.csi.ceph.com", VolumeHandle: id, SpecVolID: "pvc-unrelated", NodeName: ns.Driver.nodeID})
						require.NoError(t, err)
						require.NoError(t, os.WriteFile(filepath.Join(filepath.Dir(otherTarget), "vol_data.json"), payload, 0600))
					}
				}
				absentStage := generation == "absent-stage" || generation == "foreign-driver-absent-stage" || generation == "foreign-sibling"
				if absentStage {
					require.NoError(t, ns.sharedFS.unmount(context.Background(), stage))
				}
				if generation == "ambiguous" {
					fakeMount.MountPoints = append(fakeMount.MountPoints, mount.MountPoint{Device: "duplicate", Path: second, Type: "fuse.ceph-fuse"})
				}
				if generation == "missing-metadata" {
					require.NoError(t, os.Remove(filepath.Join(filepath.Dir(second), "vol_data.json")))
				}
				require.NoError(t, ns.deleteSharedFilesystemSession(id))
				healthy := false
				ns.sharedFS.probe = func(_ context.Context, path string) error {
					if path == otherStage || path == otherTarget || healthy {
						return nil
					}
					return syscall.ENOTCONN
				}
				mounts := 0
				fuse := ns.sharedFS.fuse
				ns.sharedFS.fuse = func(ctx context.Context, session sharedFilesystemSession, args []string) error {
					mounts++
					persisted, exists, err := ns.sharedFilesystemRecovery.store.Load(id)
					require.NoError(t, err)
					require.True(t, exists)
					require.Len(t, persisted.PublishedTargets, 2)
					for _, target := range persisted.PublishedTargets {
						if target.TargetPath == second {
							require.Contains(t, target.MountOptions, "ro")
						}
					}
					healthy = true
					return fuse(ctx, session, args)
				}
				before, err := ns.mounter.List()
				require.NoError(t, err)
				if operation == "stage" {
					_, err = ns.NodeStageVolume(context.Background(), newSharedFilesystemStageRequest(id, stage, "fuse"))
				} else {
					req := newSharedFilesystemPublishRequest(id, stage, first)
					for key, value := range newSharedFilesystemStageRequest(id, stage, "fuse").PublishContext {
						req.PublishContext[key] = value
					}
					_, err = ns.NodePublishVolume(context.Background(), req)
					if absentStage && generation != "foreign-sibling" {
						require.Error(t, err)
						require.Zero(t, mounts)
						require.NoError(t, ns.sharedFilesystemRecovery.recoverVolume(context.Background(), id))
						_, err = ns.NodePublishVolume(context.Background(), req)
					}
				}
				if generation == "ambiguous" || generation == "missing-metadata" || generation == "foreign-sibling" || generation == "foreign-stage" || generation == "foreign-volume-handle" {
					require.Error(t, err)
					require.Zero(t, mounts)
					_, exists, err := ns.sharedFilesystemRecovery.store.Load(id)
					require.NoError(t, err)
					require.False(t, exists)
					after, err := ns.mounter.List()
					require.NoError(t, err)
					require.Equal(t, before, after)
					return
				}
				require.NoError(t, err)
				require.Equal(t, 1, mounts)
				require.NoError(t, ns.verifySharedFilesystemBind(stage, first))
				require.NoError(t, ns.verifySharedFilesystemBind(stage, second))
				require.NoError(t, ns.verifySharedFilesystemTargetFlags(sharedFilesystemPublishedTarget{TargetPath: second, MountOptions: []string{"ro"}}))
				require.NoError(t, ns.verifySharedFilesystemBind(otherStage, otherTarget))
				for _, original := range before {
					if original.Path == otherStage || original.Path == otherTarget {
						current, mounted, err := ns.mountPointForPath(original.Path)
						require.NoError(t, err)
						require.True(t, mounted)
						require.Equal(t, original, current)
					}
				}
			})
		}
	}
}

func TestSharedFilesystemRejectsMountOptionAndFieldInjection(t *testing.T) {
	withSharedFilesystemTestPaths(t)

	t.Run("stage rejects injected fields and mount options", func(t *testing.T) {
		ns := getTestNodeServer(nil)
		id, stage, _ := sharedFilesystemFixturePaths(t, ns, "inject")
		for _, tc := range []struct {
			name   string
			mutate func(*csi.NodeStageVolumeRequest)
		}{
			{
				name: "secret mount option",
				mutate: func(r *csi.NodeStageVolumeRequest) {
					r.PublishContext[sharedPublishContextCephFSMounts] = "secret=evil"
				},
			},
			{
				name: "secretfile mount option",
				mutate: func(r *csi.NodeStageVolumeRequest) {
					r.PublishContext[sharedPublishContextCephFSMounts] = "secretfile=/etc/shadow"
				},
			},
			{
				name: "mon_addr mount option",
				mutate: func(r *csi.NodeStageVolumeRequest) {
					r.PublishContext[sharedPublishContextCephFSMounts] = "mon_addr=1.2.3.4"
				},
			},
			{
				name:   "leading dash mount flag",
				mutate: func(r *csi.NodeStageVolumeRequest) { r.VolumeCapability.GetMount().MountFlags = []string{"-oexec"} },
			},
			{
				name: "newline in userKey",
				mutate: func(r *csi.NodeStageVolumeRequest) {
					r.Secrets[sharedNodeStageSecretUserKeyKey] = "abc\n[client.admin]"
				},
			},
			{
				name:   "invalid userID",
				mutate: func(r *csi.NodeStageVolumeRequest) { r.Secrets[sharedNodeStageSecretUserIDKey] = "bad]id" },
			},
			{
				name:   "invalid fsName",
				mutate: func(r *csi.NodeStageVolumeRequest) { r.PublishContext[sharedPublishContextCephFSFSName] = "cephfs,ro" },
			},
			{
				name: "subpath traversal",
				mutate: func(r *csi.NodeStageVolumeRequest) {
					r.PublishContext[sharedPublishContextCephFSSubpath] = "/volumes/../etc"
				},
			},
			{
				name: "monitor injection",
				mutate: func(r *csi.NodeStageVolumeRequest) {
					r.PublishContext[sharedPublishContextCephFSMonitors] = "10.0.0.1/bad"
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				req := newSharedFilesystemStageRequest(id, stage, "fuse")
				tc.mutate(req)
				_, err := ns.NodeStageVolume(context.Background(), req)
				require.Equal(t, codes.InvalidArgument, status.Code(err))
			})
		}
	})

	t.Run("publish rejects injected mount flags", func(t *testing.T) {
		ns := getTestNodeServer(nil)
		id, stage, target := stageSharedFilesystemFixture(t, ns, "publish-inject")
		for _, badFlag := range []string{"secret=leak", "secretfile=/tmp/x", "mon_addr=10.0.0.9", "-o", "ro\nnoexec"} {
			req := newSharedFilesystemPublishRequest(id, stage, target)
			req.VolumeCapability.GetMount().MountFlags = []string{badFlag}
			_, err := ns.NodePublishVolume(context.Background(), req)
			require.Equal(t, codes.InvalidArgument, status.Code(err), badFlag)
		}
	})

	t.Run("credential files written atomically with 0600 mode", func(t *testing.T) {
		stage := t.TempDir()
		keyringPath, secretPath, err := ensureSharedFilesystemCredentials(stage, "csi-node", "AQAB==")
		require.NoError(t, err)
		for _, path := range []string{keyringPath, secretPath} {
			info, statErr := os.Stat(path)
			require.NoError(t, statErr)
			require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
			_, tmpErr := os.Stat(path + ".tmp")
			require.ErrorIs(t, tmpErr, os.ErrNotExist)
		}
	})
}

func TestResolveSharedFilesystemDatastoreWithoutOneAuth(t *testing.T) {
	withSharedFilesystemTestPaths(t)

	t.Run("from OpenNebulaDatastore CR annotations", func(t *testing.T) {
		ns := getTestNodeServer(nil)
		ns.Driver.PluginConfig.OverrideVal(config.OpenNebulaRPCEndpointVar, "")
		ns.Driver.PluginConfig.OverrideVal(config.OpenNebulaCredentialsVar, "")

		scheme := runtime.NewScheme()
		require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
		dsObj := &inventoryv1alpha1.OpenNebulaDatastore{
			ObjectMeta: metav1.ObjectMeta{
				Name: "cephfs-12",
				Annotations: map[string]string{
					annotationCephFSMonitors:     "10.0.0.10:6789,10.0.0.11:6789",
					annotationCephFSMountOptions: "noatime",
				},
			},
			Spec: inventoryv1alpha1.OpenNebulaDatastoreSpec{
				Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{
					OpenNebulaDatastoreID: ptr.To(12),
				},
			},
			Status: inventoryv1alpha1.OpenNebulaDatastoreStatus{
				ID:   ptr.To(12),
				Name: "cephfs-prod",
			},
		}
		ns.Driver.kubeRuntime = &KubeRuntime{
			enabled:         true,
			client:          fake.NewSimpleClientset(),
			inventoryClient: ctrlfake.NewClientBuilder().WithScheme(scheme).WithObjects(dsObj).Build(),
		}

		ds, err := ns.resolveSharedFilesystemDatastore(context.Background(), 12)
		require.NoError(t, err)
		require.Equal(t, []string{"10.0.0.10:6789", "10.0.0.11:6789"}, ds.CephFS.Monitors)
		require.Equal(t, []string{"noatime"}, ds.CephFS.MountOptions)
	})

	t.Run("from persisted session store without ONE_AUTH", func(t *testing.T) {
		ns := getTestNodeServer(nil)
		ns.Driver.PluginConfig.OverrideVal(config.OpenNebulaRPCEndpointVar, "")
		ns.Driver.PluginConfig.OverrideVal(config.OpenNebulaCredentialsVar, "")
		ns.Driver.kubeRuntime = nil

		volID, err := opennebula.EncodeSharedVolumeID(opennebula.SharedVolumeMetadata{
			Mode:        opennebula.SharedVolumeModeDynamic,
			DatastoreID: 15,
			FSName:      "cephfs",
			Subpath:     "/volumes/a",
		})
		require.NoError(t, err)
		require.NoError(t, ns.sharedFilesystemRecovery.store.Save(sharedFilesystemSession{
			VolumeID:          volID,
			Mounter:           sharedFilesystemMounterFuse,
			UserID:            "csi-node",
			StagingTargetPath: "/var/lib/kubelet/plugins/kubernetes.io/csi/csi.opennebula.io/x/globalmount",
			Monitors:          []string{"10.0.1.1:6789"},
			FSName:            "cephfs",
			Subpath:           "/volumes/a",
		}))

		ds, err := ns.resolveSharedFilesystemDatastore(context.Background(), 15)
		require.NoError(t, err)
		require.Equal(t, []string{"10.0.1.1:6789"}, ds.CephFS.Monitors)
	})

	t.Run("fails cleanly when neither CR nor session nor ONE_AUTH is available", func(t *testing.T) {
		ns := getTestNodeServer(nil)
		ns.Driver.PluginConfig.OverrideVal(config.OpenNebulaRPCEndpointVar, "")
		ns.Driver.PluginConfig.OverrideVal(config.OpenNebulaCredentialsVar, "")
		ns.Driver.kubeRuntime = nil

		_, err := ns.resolveSharedFilesystemDatastore(context.Background(), 99)
		require.Error(t, err)
		require.Contains(t, err.Error(), "ONE_AUTH is not configured")
	})
}

func TestSharedFilesystemReconstructUsesOnlyOwnStageOptions(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	id, first, _ := stageSharedFilesystemFixture(t, ns, "readonly")
	_, second, _ := sharedFilesystemFixturePaths(t, ns, "writable")
	other, ok, err := ns.sharedFilesystemRecovery.store.Load(id)
	require.NoError(t, err)
	require.True(t, ok)
	other.StageMountOptions = []string{"ro", "noexec"}
	require.NoError(t, ns.sharedFilesystemRecovery.store.Save(other))
	_, _, err = ensureSharedFilesystemCredentials(second, other.UserID, kernelFixtureKey)
	require.NoError(t, err)
	cache := map[int]opennebula.Datastore{}
	_, err = ns.reconstructSharedFilesystemSessionFromMount(t.Context(), mount.MountPoint{Path: first, Type: "fuse.ceph-fuse", Opts: other.StageMountOptions}, nil, cache)
	require.NoError(t, err)
	session, err := ns.reconstructSharedFilesystemSessionFromMount(t.Context(), mount.MountPoint{Path: second, Type: "fuse.ceph-fuse", Opts: []string{"rw", "nosuid"}}, nil, cache)
	require.NoError(t, err)
	require.Equal(t, other.Monitors, session.Monitors)
	require.Equal(t, []string{"nosuid"}, session.StageMountOptions)
}

func TestKernelCephFSExactPVPolicy(t *testing.T) {
	ns, req, _ := kernelStageFixture(t, false)
	data, err := csiVolumeMetadata(req.StagingTargetPath)
	require.NoError(t, err)
	pv := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: data.SpecVolID}, Spec: corev1.PersistentVolumeSpec{MountOptions: []string{"ms_mode=secure,recover_session=clean"}, PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: DefaultDriverName, VolumeHandle: req.VolumeId}}}}
	ns.Driver.kubeRuntime = &KubeRuntime{enabled: true, client: fake.NewSimpleClientset(pv)}
	s := sharedFilesystemSession{VolumeID: req.VolumeId, StagingTargetPath: req.StagingTargetPath}
	require.NoError(t, ns.restoreKernelPolicy(t.Context(), &s))
	require.False(t, s.TransportUnknown)
	require.Equal(t, []string{"ms_mode=secure", "recover_session=clean"}, s.StageMountOptions)
	s.StageMountOptions = []string{"ms_mode=crc"}
	require.Error(t, ns.restoreKernelPolicy(t.Context(), &s))
	s.VolumeID = "other"
	s.StageMountOptions = nil
	require.NoError(t, ns.restoreKernelPolicy(t.Context(), &s))
	require.True(t, s.TransportUnknown)
	require.Empty(t, s.StageMountOptions)
}

func TestSharedFilesystemRestartReclaimsTemps(t *testing.T) {
	root := t.TempDir()
	store := newSharedFilesystemSessionStore(root)
	id := "cephfs:temp"
	sessionPath := store.pathForVolume(id)
	intent := store.unpublishIntentPath(id, "target")
	for _, path := range []string{sessionPath, intent} {
		require.NoError(t, os.WriteFile(path+".tmp-old", nil, 0600))
		require.NoError(t, os.Mkdir(path+".tmp-dir", 0700))
	}
	store = newSharedFilesystemSessionStore(root)
	require.NoError(t, store.Save(sharedFilesystemSession{VolumeID: id}))
	require.NoError(t, store.setUnpublishIntent(id, "target", true))
	for _, path := range []string{sessionPath, intent} {
		require.NoFileExists(t, path+".tmp-old")
		require.DirExists(t, path+".tmp-dir")
		require.FileExists(t, path)
	}
}
