package driver

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	mount "k8s.io/mount-utils"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/yaml"
)

func TestSharedFilesystemStalePublishDoesNotReenterVolumeLock(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	require.NotNil(t, ns.Driver.operationLocks)
	ns.Driver.featureGates.CephFSSelfHealing = true
	id, stage, target := stageSharedFilesystemFixture(t, ns, "lock-regression")
	original := detectSharedFilesystemMount
	detectSharedFilesystemMount = func(string) error { return syscall.ENOTCONN }
	t.Cleanup(func() { detectSharedFilesystemMount = original })
	done := make(chan error, 1)
	go func() {
		_, err := ns.NodePublishVolume(context.Background(), newSharedFilesystemPublishRequest(id, stage, target))
		done <- err
	}()
	select {
	case err := <-done:
		require.Equal(t, codes.Unavailable, status.Code(err))
	case <-time.After(time.Second):
		t.Fatal("stale publish blocked while already owning the per-volume lock")
	}
}

func sharedFilesystemFixturePaths(t *testing.T, ns *NodeServer, label string) (string, string, string) {
	t.Helper()
	return sharedFilesystemFixturePathsForMode(t, ns, label, opennebula.SharedVolumeModeDynamic)
}

func sharedFilesystemFixturePathsForMode(t *testing.T, ns *NodeServer, label string, mode opennebula.SharedVolumeMode) (string, string, string) {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	metadata := opennebula.SharedVolumeMetadata{DatastoreID: 125, Mode: mode, FSName: "cephfs-prod", Subpath: "/kubernetes/" + string(mode) + "/" + label}
	if mode == opennebula.SharedVolumeModeDynamic {
		metadata.SubvolumeName = label
	}
	id, err := opennebula.EncodeSharedVolumeID(metadata)
	require.NoError(t, err)
	sum := sha256.Sum256([]byte(id))
	stage := filepath.Join(root, "plugins/kubernetes.io/csi/csi.opennebula.io", hex.EncodeToString(sum[:]), "globalmount")
	target := filepath.Join(root, "pods", "pod-"+label, "volumes/kubernetes.io~csi", "pvc-"+label, "mount")
	for _, path := range []string{stage, target} {
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0750))
		metadata, err := json.Marshal(sharedFilesystemVolumeData{DriverName: DefaultDriverName, VolumeHandle: id, SpecVolID: "pvc-" + label, NodeName: ns.Driver.nodeID})
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(filepath.Dir(path), "vol_data.json"), metadata, 0600))
	}
	return id, stage, target
}

func stageSharedFilesystemFixture(t *testing.T, ns *NodeServer, label string) (string, string, string) {
	t.Helper()
	id, stage, target := sharedFilesystemFixturePaths(t, ns, label)
	_, err := ns.NodeStageVolume(context.Background(), newSharedFilesystemStageRequest(id, stage, "fuse"))
	require.NoError(t, err)
	return id, stage, target
}

func TestSharedFilesystemBusyVolumeDoesNotBlockAnotherRecovery(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	first, _, _ := stageSharedFilesystemFixture(t, ns, "busy")
	second, _, _ := stageSharedFilesystemFixture(t, ns, "ready")
	release := ns.acquireSharedFilesystemOperationLock(first)
	defer release()
	require.Equal(t, codes.Aborted, status.Code(ns.sharedFilesystemRecovery.recoverVolume(context.Background(), first)))
	require.NoError(t, ns.sharedFilesystemRecovery.recoverVolume(context.Background(), second))
}

func TestSharedFilesystemUnmountFailurePreservesBytesAndSession(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	id, stage, target := stageSharedFilesystemFixture(t, ns, "unmount-failure")
	_, err := ns.NodePublishVolume(context.Background(), newSharedFilesystemPublishRequest(id, stage, target))
	require.NoError(t, err)
	sentinel := filepath.Join(target, "keep.bin")
	require.NoError(t, os.WriteFile(sentinel, []byte("preserve"), 0600))
	ns.sharedFS.unmount = func(context.Context, string) error { return syscall.EBUSY }
	_, err = ns.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{VolumeId: id, TargetPath: target})
	require.Error(t, err)
	bytes, err := os.ReadFile(sentinel)
	require.NoError(t, err)
	require.Equal(t, "preserve", string(bytes))
	session, exists, err := ns.sharedFilesystemRecovery.store.Load(id)
	require.NoError(t, err)
	require.True(t, exists)
	require.Len(t, session.PublishedTargets, 1)
}

func TestSharedFilesystemRecoveryRejectsForeignTarget(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	first, _, _ := stageSharedFilesystemFixture(t, ns, "first")
	second, stage, target := stageSharedFilesystemFixture(t, ns, "second")
	_, err := ns.NodePublishVolume(context.Background(), newSharedFilesystemPublishRequest(second, stage, target))
	require.NoError(t, err)
	session, _, err := ns.sharedFilesystemRecovery.store.Load(first)
	require.NoError(t, err)
	session.PublishedTargets = []sharedFilesystemPublishedTarget{{TargetPath: target}}
	require.NoError(t, ns.sharedFilesystemRecovery.store.Save(session))
	before, err := ns.mounter.List()
	require.NoError(t, err)
	require.ErrorContains(t, ns.sharedFilesystemRecovery.recoverVolume(context.Background(), first), "ownership mismatch")
	after, err := ns.mounter.List()
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestSharedFilesystemDiscoverySeparatesGenericFuseSources(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	first, stage1, target1 := stageSharedFilesystemFixture(t, ns, "first")
	_, stage2, target2 := stageSharedFilesystemFixture(t, ns, "second")
	ns.sharedFS.mountInfo = func() ([]mount.MountInfo, error) {
		return []mount.MountInfo{
			{MountPoint: stage1, Minor: 223, Root: "/", Source: "ceph-fuse", FsType: "fuse.ceph-fuse"},
			{MountPoint: target1, Minor: 223, Root: "/", Source: "ceph-fuse", FsType: "fuse.ceph-fuse"},
			{MountPoint: stage2, Minor: 422, Root: "/", Source: "ceph-fuse", FsType: "fuse.ceph-fuse"},
			{MountPoint: target2, Minor: 422, Root: "/", Source: "ceph-fuse", FsType: "fuse.ceph-fuse"},
		}, nil
	}
	targets, err := ns.discoverSharedFilesystemTargets(first, stage1)
	require.NoError(t, err)
	require.Len(t, targets, 1)
	require.Equal(t, target1, targets[0].TargetPath)
}

func TestSharedFilesystemCommandCancellationPreventsLateWrites(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "late-write")
	pidPath := filepath.Join(dir, "child.pid")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, err := runSharedFilesystemCommand(ctx, "sh", "-c", "printf '%s' \"$$\" > \"$2\"; sleep 0.2; printf late > \"$1\"", "test", path, pidPath)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	if rawPID, readErr := os.ReadFile(pidPath); readErr == nil {
		if pid, convErr := strconv.Atoi(strings.TrimSpace(string(rawPID))); convErr == nil && pid > 0 {
			require.Eventually(t, func() bool {
				return syscall.Kill(-pid, 0) != nil
			}, 2*time.Second, 2*time.Millisecond)
		}
	}
	_, err = os.Stat(path)
	require.True(t, os.IsNotExist(err), fmt.Sprint(err))
}

func TestSharedFilesystemRecoveryWorkerContinuesPastBlockedProbe(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	first, firstStage, _ := stageSharedFilesystemFixture(t, ns, "blocked-probe")
	second, secondStage, _ := stageSharedFilesystemFixture(t, ns, "independent-probe")
	started, completed := make(chan struct{}, 1), make(chan struct{}, 1)
	ns.sharedFS.probe = func(ctx context.Context, path string) error {
		if path == firstStage {
			select {
			case started <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return ctx.Err()
		}
		if path == secondStage {
			select {
			case completed <- struct{}{}:
			default:
			}
		}
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { ns.sharedFilesystemRecovery.run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	ns.sharedFilesystemRecovery.enqueue(first, "test")
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("first recovery did not start")
	}
	ns.sharedFilesystemRecovery.enqueue(second, "test")
	select {
	case <-completed:
	case <-time.After(time.Second):
		t.Fatal("blocked volume starved the other recovery worker")
	}
}

func TestSharedFilesystemPublishRejectsDifferentPersistedStage(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	first, _, target := stageSharedFilesystemFixture(t, ns, "first")
	_, otherStage, _ := stageSharedFilesystemFixture(t, ns, "second")
	_, err := ns.NodePublishVolume(context.Background(), newSharedFilesystemPublishRequest(first, otherStage, target))
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	_, mounted, err := ns.mountPointForPath(target)
	require.NoError(t, err)
	require.False(t, mounted)
}

func TestSharedFilesystemSeedKeepsMissingPublishedTarget(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	id, stage, target := stageSharedFilesystemFixture(t, ns, "seed-target")
	_, err := ns.NodePublishVolume(context.Background(), newSharedFilesystemPublishRequest(id, stage, target))
	require.NoError(t, err)
	require.NoError(t, ns.mounter.Unmount(target))
	ns.sharedFilesystemRecovery.seedSessionsFromMounts(context.Background())
	session, exists, err := ns.sharedFilesystemRecovery.store.Load(id)
	require.NoError(t, err)
	require.True(t, exists)
	require.Len(t, session.PublishedTargets, 1)
	require.Equal(t, target, session.PublishedTargets[0].TargetPath)
}

func TestSharedFilesystemUnreapedChildFencesOnlyItsVolume(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	ctx, cancel := context.WithCancel(context.Background())
	ctx, release, err := ns.lockSharedFilesystemOperation(ctx, "cephfs:blocked-child")
	require.NoError(t, err)
	done := make(chan struct{})
	cancel()
	started := time.Now()
	require.ErrorIs(t, awaitSharedFilesystemExit(ctx, done, func() {}), context.Canceled)
	require.Less(t, time.Since(started), 2*time.Second)
	release()
	_, acquired := ns.Driver.operationLocks.TryAcquire("sharedfs:cephfs:blocked-child")
	require.False(t, acquired)
	other, acquired := ns.Driver.operationLocks.TryAcquire("sharedfs:cephfs:other-child")
	require.True(t, acquired)
	other()
	close(done)
	require.Eventually(t, func() bool {
		unlock, ok := ns.Driver.operationLocks.TryAcquire("sharedfs:cephfs:blocked-child")
		if ok {
			unlock()
		}
		return ok
	}, time.Second, time.Millisecond)
}

func TestSharedFilesystemUnpublishIntentSurvivesFailedSessionSave(t *testing.T) {
	for _, mode := range []opennebula.SharedVolumeMode{opennebula.SharedVolumeModeStatic, opennebula.SharedVolumeModeDynamic} {
		t.Run(string(mode), func(t *testing.T) {
			withSharedFilesystemTestPaths(t)
			ctx := context.Background()
			ns := getTestNodeServer(nil)
			id, stage, target := sharedFilesystemFixturePathsForMode(t, ns, "unpublish-restart", mode)
			stageRequest := newSharedFilesystemStageRequest(id, stage, "fuse")
			_, err := ns.NodeStageVolume(ctx, stageRequest)
			require.NoError(t, err)
			publish := newSharedFilesystemPublishRequest(id, stage, target)
			unpublish := &csi.NodeUnpublishVolumeRequest{VolumeId: id, TargetPath: target}
			_, err = ns.NodePublishVolume(ctx, publish)
			require.NoError(t, err)
			unmount := ns.sharedFS.unmount
			savePath := ns.sharedFilesystemRecovery.store.pathForVolume(id)
			ns.sharedFS.unmount = func(ctx context.Context, path string) error {
				if err := unmount(ctx, path); err != nil {
					return err
				}
				ns.sharedFilesystemRecovery.store.write = failSessionWrite(savePath)
				return nil
			}
			_, err = ns.NodeUnpublishVolume(ctx, unpublish)
			require.Error(t, err)
			ns.sharedFilesystemRecovery.store.write = nil
			ns.sharedFS.unmount = unmount

			assertUnpublished := func() {
				t.Helper()
				store := ns.sharedFilesystemRecovery.store
				_, mounted, err := ns.mountPointForPath(target)
				require.NoError(t, err)
				require.False(t, mounted)
				pending, err := store.isUnpublished(id, target)
				require.NoError(t, err)
				require.True(t, pending)
				session, _, err := store.Load(id)
				require.NoError(t, err)
				if mode == opennebula.SharedVolumeModeStatic {
					require.Len(t, session.UnpublishedTargets, 1)
					require.Equal(t, target, session.UnpublishedTargets[0].TargetPath)
				} else {
					require.Empty(t, session.UnpublishedTargets)
				}
				for _, published := range session.PublishedTargets {
					require.NotEqual(t, target, published.TargetPath)
				}
			}

			ns.sharedFilesystemRecovery = newSharedFilesystemRecoveryManager(ns)
			require.NoError(t, ns.sharedFilesystemRecovery.recoverVolume(ctx, id))
			assertUnpublished()
			_, err = ns.NodePublishVolume(ctx, publish)
			require.NoError(t, err)
			require.NoError(t, ns.verifySharedFilesystemBind(stage, target))
			_, err = ns.NodeUnpublishVolume(ctx, unpublish)
			require.NoError(t, err)
			assertUnpublished()

			_, err = ns.NodePublishVolume(ctx, publish)
			require.NoError(t, err)
			store := ns.sharedFilesystemRecovery.store
			require.NoError(t, store.setUnpublishIntent(id, target, true))
			require.NoError(t, os.Remove(store.pathForVolume(id)))
			second := sharedFilesystemAliasTarget(t, ns, id, target, "pod-second", "pvc-unpublish-restart")
			reconstruct := newSharedFilesystemPublishRequest(id, stage, second)
			reconstruct.PublishContext = stageRequest.PublishContext
			_, err = ns.NodePublishVolume(ctx, reconstruct)
			require.NoError(t, err)
			assertUnpublished()
			require.NoError(t, ns.verifySharedFilesystemBind(stage, second))
		})
	}
}

func TestSharedFilesystemUnpublishIntentFailureLeavesMountUntouched(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	id, stage, target := stageSharedFilesystemFixture(t, ns, "intent-failure")
	_, err := ns.NodePublishVolume(context.Background(), newSharedFilesystemPublishRequest(id, stage, target))
	require.NoError(t, err)
	path := ns.sharedFilesystemRecovery.store.unpublishIntentPath(id, target)
	ns.sharedFilesystemRecovery.store.write = failSessionWrite(path)
	before, err := ns.mounter.List()
	require.NoError(t, err)
	_, err = ns.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{VolumeId: id, TargetPath: target})
	require.Error(t, err)
	after, err := ns.mounter.List()
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestSharedFilesystemUnstageRetainsMissingStageWithPublishedBind(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	id, stage, target := stageSharedFilesystemFixture(t, ns, "unstage-bind")
	_, err := ns.NodePublishVolume(context.Background(), newSharedFilesystemPublishRequest(id, stage, target))
	require.NoError(t, err)
	require.NoError(t, ns.sharedFS.unmount(context.Background(), stage))
	_, err = ns.NodeUnstageVolume(context.Background(), &csi.NodeUnstageVolumeRequest{VolumeId: id, StagingTargetPath: stage})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	session, exists, err := ns.sharedFilesystemRecovery.store.Load(id)
	require.NoError(t, err)
	require.True(t, exists)
	require.False(t, session.Unstaging)
	require.Len(t, session.PublishedTargets, 1)
	require.FileExists(t, session.KeyringPath)
}

func TestSharedFilesystemUnstageRejectsForeignStage(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	first, _, _ := stageSharedFilesystemFixture(t, ns, "unstage-first")
	_, otherStage, _ := stageSharedFilesystemFixture(t, ns, "unstage-second")
	before, err := ns.mounter.List()
	require.NoError(t, err)
	_, err = ns.NodeUnstageVolume(context.Background(), &csi.NodeUnstageVolumeRequest{VolumeId: first, StagingTargetPath: otherStage})
	require.Error(t, err)
	after, err := ns.mounter.List()
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestSharedFilesystemHealthyStageAliasRejectedWithoutTargets(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	id, stage, target := stageSharedFilesystemFixture(t, ns, "stage-alias")
	_, otherStage, _ := stageSharedFilesystemFixture(t, ns, "stage-owner")
	ns.sharedFS.mountInfo = func() ([]mount.MountInfo, error) {
		return []mount.MountInfo{
			{MountPoint: stage, Minor: 223, Root: "/", FsType: "fuse.ceph-fuse"},
			{MountPoint: otherStage, Minor: 223, Root: "/", FsType: "fuse.ceph-fuse"},
		}, nil
	}
	_, err := ns.NodeStageVolume(context.Background(), newSharedFilesystemStageRequest(id, stage, "fuse"))
	require.ErrorContains(t, err, "belongs to another volume")
	_, err = ns.NodePublishVolume(context.Background(), newSharedFilesystemPublishRequest(id, stage, target))
	require.ErrorContains(t, err, "belongs to another volume")
	require.Error(t, ns.sharedFilesystemRecovery.recoverVolume(context.Background(), id))
}

func TestSharedFilesystemRecoveryDoesNotResurrectMissingKubeletTarget(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	id, stage, target := stageSharedFilesystemFixture(t, ns, "missing-kubelet-target")
	_, err := ns.NodePublishVolume(context.Background(), newSharedFilesystemPublishRequest(id, stage, target))
	require.NoError(t, err)
	require.NoError(t, ns.sharedFS.unmount(context.Background(), target))
	require.NoError(t, os.RemoveAll(filepath.Dir(target)))
	require.Error(t, ns.sharedFilesystemRecovery.recoverVolume(context.Background(), id))
	_, mounted, err := ns.mountPointForPath(target)
	require.NoError(t, err)
	require.False(t, mounted)
}

func TestSharedFilesystemUnknownTargetProbeErrorCannotReportHealthy(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	id, stage, target := stageSharedFilesystemFixture(t, ns, "unknown-probe")
	_, err := ns.NodePublishVolume(context.Background(), newSharedFilesystemPublishRequest(id, stage, target))
	require.NoError(t, err)
	original := ns.sharedFS.probe
	ns.sharedFS.probe = func(ctx context.Context, path string) error {
		if path == target {
			return syscall.EIO
		}
		return original(ctx, path)
	}
	require.ErrorIs(t, ns.sharedFilesystemRecovery.recoverVolume(context.Background(), id), syscall.EIO)
}

func TestSharedFilesystemLegacySessionRecoversMissingStage(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	id, stage, target := stageSharedFilesystemFixture(t, ns, "legacy-session")
	_, err := ns.NodePublishVolume(context.Background(), newSharedFilesystemPublishRequest(id, stage, target))
	require.NoError(t, err)
	session, _, err := ns.sharedFilesystemRecovery.store.Load(id)
	require.NoError(t, err)
	// Same JSON shape as v0.5.27, also exercise older omitted derived paths.
	session.KeyringPath, session.SecretFilePath = "", ""
	payload, err := json.Marshal(session)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(ns.sharedFilesystemRecovery.store.pathForVolume(id), payload, 0600))
	require.NoError(t, ns.sharedFS.unmount(context.Background(), stage))
	require.NoError(t, os.Remove(stage))
	// A retained bind from the lost FUSE generation must be demonstrably disconnected.
	probe, fuse := ns.sharedFS.probe, ns.sharedFS.fuse
	disconnected := true
	ns.sharedFS.probe = func(ctx context.Context, path string) error {
		if path == target && disconnected {
			return syscall.ENOTCONN
		}
		return probe(ctx, path)
	}
	ns.sharedFS.fuse = func(ctx context.Context, session sharedFilesystemSession, args []string) error {
		disconnected = false
		return fuse(ctx, session, args)
	}
	ns.sharedFilesystemRecovery = newSharedFilesystemRecoveryManager(ns)
	require.NoError(t, ns.sharedFilesystemRecovery.recoverVolume(context.Background(), id))
	require.NoError(t, ns.verifySharedFilesystemBind(stage, target))
}

func TestSharedFilesystemRecoveryUsesPersistedStaticAliasBinding(t *testing.T) {
	for _, scenario := range []string{"released alias", "prebound alias", "first stage retry", "first publish", "competing first binding",
		"first publish wrong PV", "first publish unverified target", "first publish rebound claim",
		"publish adds second alias after disconnect", "validation first binding", "single inventory name collision", "verified single inventory binding", "validation alias", "claim rebound",
		"different bound PV", "dynamic alias", "PV list denied"} {
		t.Run(scenario, func(t *testing.T) {
			withSharedFilesystemTestPaths(t)
			ctx := context.Background()
			ns := getTestNodeServer(nil)
			ns.Driver.featureGates.CephFSSelfHealing = true
			mode := opennebula.SharedVolumeModeStatic
			if scenario == "dynamic alias" {
				mode = opennebula.SharedVolumeModeDynamic
			}
			id, stage, target := sharedFilesystemFixturePathsForMode(t, ns, "active", mode)
			_, err := ns.NodeStageVolume(ctx, newSharedFilesystemStageRequest(id, stage, "fuse"))
			require.NoError(t, err)
			publishRetry := strings.HasPrefix(scenario, "first publish") || scenario == "publish adds second alias after disconnect"
			beforePublish := (publishRetry && scenario != "publish adds second alias after disconnect") ||
				scenario == "first stage retry" || scenario == "competing first binding" || scenario == "validation first binding"
			if !beforePublish {
				_, err = ns.NodePublishVolume(ctx, newSharedFilesystemPublishRequest(id, stage, target))
				require.NoError(t, err)
			}
			active, claim := newLocalPVAndPVC(id, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}, nil)
			active.Name, active.UID = "pvc-active", "active-pv"
			claim.Name, claim.UID = "active-claim", "active-claim-uid"
			active.Spec.ClaimRef.Name, active.Spec.ClaimRef.UID = claim.Name, claim.UID
			active.Status.Phase, claim.Status.Phase = corev1.VolumeBound, corev1.ClaimBound
			claim.Spec.VolumeName = active.Name
			prior := active.DeepCopy()
			prior.Name, prior.UID, prior.Status.Phase = "old-pv", "old-pv-uid", corev1.VolumeReleased
			prior.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
			prior.Spec.ClaimRef = &corev1.ObjectReference{Namespace: "apps", Name: "previous", UID: "previous-claim"}
			switch scenario {
			case "prebound alias":
				prior.Status.Phase = corev1.VolumeAvailable
				prior.Spec.ClaimRef.UID = ""
			case "single inventory name collision", "verified single inventory binding":
				claim.Namespace, claim.Name = "inventory", "one-ds-validate-pvc-fixture-fed9e7e2"
				active.Spec.ClaimRef.Namespace, active.Spec.ClaimRef.Name = claim.Namespace, claim.Name
				if scenario == "verified single inventory binding" {
					active.Labels = map[string]string{"fixture.example/static-path": "data"}
					claim.Spec.Selector = &metav1.LabelSelector{MatchLabels: active.Labels}
				}
			case "validation alias", "validation first binding":
				prior.Spec.ClaimRef = &corev1.ObjectReference{Namespace: "inventory", Name: "one-ds-validate-pvc-fixture-fed9e7e2", UID: "validation"}
			case "claim rebound":
				claim.Spec.VolumeName = prior.Name
			case "different bound PV":
				active.Name, claim.Spec.VolumeName = "another-bound-pv", "another-bound-pv"
			}
			if publishRetry || scenario == "competing first binding" {
				prior.Status.Phase = corev1.VolumeBound
			}
			if scenario == "first publish rebound claim" {
				claim.Spec.VolumeName = prior.Name
			}
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: claim.Namespace, Name: "active", UID: "pod-active"}}
			kube := fake.NewSimpleClientset(active, claim, pod)
			if scenario != "single inventory name collision" && scenario != "verified single inventory binding" {
				_, err := kube.CoreV1().PersistentVolumes().Create(ctx, prior, metav1.CreateOptions{})
				require.NoError(t, err)
			}
			if prior.Status.Phase == corev1.VolumeBound {
				otherClaim := claim.DeepCopy()
				otherClaim.Namespace, otherClaim.Name, otherClaim.UID = prior.Spec.ClaimRef.Namespace, prior.Spec.ClaimRef.Name, prior.Spec.ClaimRef.UID
				otherClaim.Spec.VolumeName = prior.Name
				_, err := kube.CoreV1().PersistentVolumeClaims(otherClaim.Namespace).Create(ctx, otherClaim, metav1.CreateOptions{})
				require.NoError(t, err)
			}
			if scenario == "PV list denied" {
				kube.PrependReactor("list", "persistentvolumes", func(ktesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "persistentvolumes"}, "", fmt.Errorf("fixture node role denies PV list"))
				})
			}
			ns.Driver.kubeRuntime = &KubeRuntime{client: kube, enabled: true, inventoryNamespace: "inventory"}
			probe, fuse := ns.sharedFS.probe, ns.sharedFS.fuse
			remounts := 0
			ns.sharedFS.probe = func(ctx context.Context, path string) error {
				if remounts == 0 && path == stage {
					return syscall.ENOTCONN
				}
				return probe(ctx, path)
			}
			ns.sharedFS.fuse = func(ctx context.Context, session sharedFilesystemSession, args []string) error {
				remounts++
				return fuse(ctx, session, args)
			}
			publishTarget := target
			switch scenario {
			case "first publish wrong PV", "publish adds second alias after disconnect":
				pvName := "absent-pv"
				if scenario == "publish adds second alias after disconnect" {
					pvName = prior.Name
				}
				publishTarget = filepath.Join(filepath.Dir(filepath.Dir(target)), pvName, "mount")
				require.NoError(t, os.MkdirAll(filepath.Dir(publishTarget), 0750))
				data, err := json.Marshal(sharedFilesystemVolumeData{
					DriverName: DefaultDriverName, VolumeHandle: id, SpecVolID: pvName, NodeName: ns.Driver.nodeID,
				})
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(filepath.Join(filepath.Dir(publishTarget), "vol_data.json"), data, 0600))
			case "first publish unverified target":
				require.NoError(t, os.Remove(filepath.Join(filepath.Dir(target), "vol_data.json")))
			}
			switch {
			case scenario == "first stage retry":
				_, err = ns.NodeStageVolume(ctx, newSharedFilesystemStageRequest(id, stage, "fuse"))
			case publishRetry:
				_, err = ns.NodePublishVolume(ctx, newSharedFilesystemPublishRequest(id, stage, publishTarget))
			default:
				err = ns.sharedFilesystemRecovery.recoverVolume(ctx, id)
			}
			switch scenario {
			case "released alias", "prebound alias", "verified single inventory binding", "first stage retry", "first publish", "publish adds second alias after disconnect":
				require.NoError(t, err)
				require.Equal(t, 1, remounts)
				if scenario == "first stage retry" {
					_, err = ns.NodePublishVolume(ctx, newSharedFilesystemPublishRequest(id, stage, target))
					require.NoError(t, err)
				}
				require.NoError(t, ns.verifySharedFilesystemBind(stage, target))
				require.NoError(t, ns.verifySharedFilesystemBind(stage, publishTarget))
			default:
				require.Error(t, err)
				require.Zero(t, remounts)
				if !beforePublish {
					require.NoError(t, ns.verifySharedFilesystemBind(stage, target))
				}
				switch scenario {
				case "PV list denied":
					require.ErrorContains(t, err, "live PV list")
				case "first publish wrong PV":
					require.ErrorContains(t, err, "exact static recovery PV binding is unverified")
				case "first publish unverified target":
					require.Equal(t, codes.FailedPrecondition, status.Code(err))
				case "first publish rebound claim", "single inventory name collision":
					require.ErrorContains(t, err, "shared validation claim use is unverified")
				}
			}
		})
	}
}

func sharedFilesystemAliasTarget(t *testing.T, ns *NodeServer, id, existing, podUID, pvName string) string {
	t.Helper()
	podDir := filepath.Dir(filepath.Dir(filepath.Dir(filepath.Dir(existing))))
	target := filepath.Join(filepath.Dir(podDir), podUID, "volumes/kubernetes.io~csi", pvName, "mount")
	require.NoError(t, os.MkdirAll(filepath.Dir(target), 0750))
	data, err := json.Marshal(sharedFilesystemVolumeData{
		DriverName: DefaultDriverName, VolumeHandle: id, SpecVolID: pvName, NodeName: ns.Driver.nodeID,
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(filepath.Dir(target), "vol_data.json"), data, 0600))
	return target
}

func TestSharedFilesystemStaticPublishWithRenderedNodeRole(t *testing.T) {
	rendered := renderChartForRBAC(t, "fixture", 2, map[string]interface{}{})
	var node appsv1.DaemonSet
	for key, doc := range rendered.docs {
		if strings.HasPrefix(key, "DaemonSet/") {
			require.NoError(t, yaml.Unmarshal([]byte(doc), &node))
		}
	}
	require.NotEmpty(t, node.Name)
	account := rbacv1.Subject{Kind: "ServiceAccount", Name: node.Spec.Template.Spec.ServiceAccountName, Namespace: node.Namespace}
	require.True(t, rendered.allows(account, "get", "", "persistentvolumeclaims", "default", "application"))
	require.False(t, rendered.allows(account, "list", "", "persistentvolumeclaims", "", ""))
	require.True(t, rendered.allows(account, "get", "", "persistentvolumes", "", ""))
	require.True(t, rendered.allows(account, "list", "", "persistentvolumes", "", ""))
	require.True(t, rendered.allows(account, "list", "", "pods", "", ""))
	require.True(t, rendered.allows(account, "get", "storageprovider.opennebula.sparkaiur.io", "opennebuladatastores", "", ""))
	require.True(t, rendered.allows(account, "list", "storageprovider.opennebula.sparkaiur.io", "opennebuladatastores", "", ""))

	cfg := config.LoadConfiguration()
	for _, container := range node.Spec.Template.Spec.Containers {
		for _, env := range container.Env {
			if env.Name == config.FeatureGatesVar {
				cfg.OverrideVal(env.Name, env.Value)
			}
		}
	}
	withSharedFilesystemTestPaths(t)
	ctx := context.Background()
	ns := getTestNodeServer(nil)
	ns.Driver.featureGates = loadFeatureGates(cfg)
	require.True(t, ns.Driver.featureGates.CephFSPersistentRecovery)

	id, stage, target := sharedFilesystemFixturePathsForMode(t, ns, "application", opennebula.SharedVolumeModeStatic)
	pv, claim := newLocalPVAndPVC(id, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}, nil)
	pv.Name, pv.UID = "pvc-application", types.UID("pv-application")
	pv.Status.Phase = corev1.VolumeBound
	claim.Name, claim.UID = "application", types.UID("claim-application")
	claim.Status.Phase = corev1.ClaimBound
	claim.Spec.VolumeName = pv.Name
	pv.Spec.ClaimRef.Name, pv.Spec.ClaimRef.UID = claim.Name, claim.UID

	allowRenderedRole := func(client *fake.Clientset) {
		client.PrependReactor("*", "*", func(action ktesting.Action) (bool, runtime.Object, error) {
			resource := action.GetResource()
			name := ""
			if get, ok := action.(ktesting.GetAction); ok {
				name = get.GetName()
			}
			if rendered.allows(account, action.GetVerb(), resource.Group, resource.Resource, action.GetNamespace(), name) {
				return false, nil, nil
			}
			return true, nil, apierrors.NewForbidden(resource.GroupResource(), name, fmt.Errorf("denied by rendered node role"))
		})
	}

	kube := fake.NewSimpleClientset(pv, claim)
	allowRenderedRole(kube)
	ns.Driver.kubeRuntime = &KubeRuntime{client: kube, enabled: true, inventoryNamespace: "inventory"}

	stageRequest := newSharedFilesystemStageRequest(id, stage, "fuse")
	publish := newSharedFilesystemPublishRequest(id, stage, target)
	publish.PublishContext = stageRequest.PublishContext
	_, err := ns.NodeStageVolume(ctx, stageRequest)
	require.NoError(t, err)
	for range 2 {
		_, err = ns.NodePublishVolume(ctx, publish)
		require.NoError(t, err)
		_, err = ns.NodeStageVolume(ctx, stageRequest)
		require.NoError(t, err)
		require.NoError(t, ns.verifySharedFilesystemBind(stage, target))
	}

	// Unowned alias target fails closed under rendered RBAC (PV list is permitted, target does not belong to the owned PV).
	alias := sharedFilesystemAliasTarget(t, ns, id, target, "pod-other", "pvc-other")
	_, err = ns.NodePublishVolume(ctx, newSharedFilesystemPublishRequest(id, stage, alias))
	require.ErrorContains(t, err, "target does not belong to recovery PV")
	_, mounted, err := ns.mountPointForPath(alias)
	require.NoError(t, err)
	require.False(t, mounted)
	session, exists, err := ns.sharedFilesystemRecovery.store.Load(id)
	require.NoError(t, err)
	require.True(t, exists)
	require.Len(t, session.PublishedTargets, 1)
	require.Equal(t, target, session.PublishedTargets[0].TargetPath)

	// Under a restricted legacy role that denies persistentvolumes list, healthy single-identity
	// publish still succeeds after clearing the session cache, while alias publish and recovery fail closed.
	restricted := fake.NewSimpleClientset()
	restricted.PrependReactor("list", "persistentvolumes", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(corev1.Resource("persistentvolumes"), "", fmt.Errorf("denied by restricted node role"))
	})
	ns.Driver.kubeRuntime = &KubeRuntime{client: restricted, enabled: true, inventoryNamespace: "inventory"}
	require.NoError(t, ns.sharedFilesystemRecovery.store.Delete(id))
	_, err = ns.NodePublishVolume(ctx, publish)
	require.NoError(t, err)
	ns.sharedFilesystemRecovery.seedSessionsFromMounts(ctx)

	_, err = ns.NodePublishVolume(ctx, newSharedFilesystemPublishRequest(id, stage, alias))
	require.ErrorContains(t, err, "denied by restricted node role")

	probe := ns.sharedFS.probe
	ns.sharedFS.probe = func(ctx context.Context, path string) error {
		if path == stage {
			return syscall.ENOTCONN
		}
		return probe(ctx, path)
	}
	before, err := ns.mounter.List()
	require.NoError(t, err)
	require.ErrorContains(t, ns.sharedFilesystemRecovery.recoverVolume(ctx, id), "denied by restricted node role")
	_, err = ns.NodeStageVolume(ctx, stageRequest)
	require.ErrorContains(t, err, "denied by restricted node role")
	after, err := ns.mounter.List()
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestSharedFilesystemStaticAliasesSurviveRecovery(t *testing.T) {
	for _, scenario := range []string{"background recovery", "stage retry", "replaced claim", "inventory alias",
		"replay before stage", "replay before publish", "replay before seed", "replay before reconstructed publish",
		"replay before scoped retirement", "replay before scoped retirement with multiple targets",
		"replay before scoped retirement with active target", "replay before scoped retirement with missing proof",
		"replay before scoped retirement with different PV UID", "replay before scoped retirement with forged intent",
		"replay before scoped retirement with interrupted cleanup", "replay before scoped retirement with recreated PV",
		"replay before scoped retirement with reused claim name", "replay before scoped retirement strict stage",
		"replay before scoped retirement strict publish"} {
		t.Run(scenario, func(t *testing.T) {
			withSharedFilesystemTestPaths(t)
			ctx := context.Background()
			ns := getTestNodeServer(nil)
			ns.Driver.featureGates.CephFSSelfHealing = true
			id, stage, first := sharedFilesystemFixturePathsForMode(t, ns, "first", opennebula.SharedVolumeModeStatic)
			_, err := ns.NodeStageVolume(ctx, newSharedFilesystemStageRequest(id, stage, "fuse"))
			require.NoError(t, err)
			second := sharedFilesystemAliasTarget(t, ns, id, first, "pod-second", "pvc-second")

			binding := func(name string) (*corev1.PersistentVolume, *corev1.PersistentVolumeClaim, *corev1.Pod) {
				pv, claim := newLocalPVAndPVC(id, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}, nil)
				pv.Name, pv.UID = "pvc-"+name, types.UID("pv-"+name)
				pv.Status.Phase = corev1.VolumeBound
				claim.Name, claim.UID = name, types.UID("claim-"+name)
				claim.Status.Phase = corev1.ClaimBound
				claim.Spec.VolumeName = pv.Name
				pv.Spec.ClaimRef.Name, pv.Spec.ClaimRef.UID = claim.Name, claim.UID
				pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: claim.Namespace, UID: types.UID("pod-" + name)}}
				return pv, claim, pod
			}
			firstPV, firstClaim, firstPod := binding("first")
			secondPV, secondClaim, secondPod := binding("second")
			scoped := strings.Contains(scenario, "scoped retirement")
			if scoped {
				firstClaim.Namespace, firstClaim.Name = "inventory", "one-ds-validate-pvc-fixture-fed9e7e2"
				firstPV.Spec.ClaimRef.Namespace, firstPV.Spec.ClaimRef.Name = firstClaim.Namespace, firstClaim.Name
				firstPV.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
				firstPV.Labels = map[string]string{"fixture.example/path": "first"}
				firstClaim.Spec.Selector = &metav1.LabelSelector{MatchLabels: firstPV.Labels}
				firstPod.Namespace = firstClaim.Namespace
			}
			kube := fake.NewSimpleClientset(firstPV, firstClaim, firstPod, secondPV, secondClaim, secondPod)
			for _, verb := range []string{"get", "list"} {
				kube.PrependReactor(verb, "*", func(action ktesting.Action) (bool, runtime.Object, error) {
					resource := action.GetResource()
					if resource.Resource == "persistentvolumes" ||
						(resource.Resource == "persistentvolumeclaims" && action.GetVerb() == "get") {
						return false, nil, nil
					}
					return true, nil, apierrors.NewForbidden(resource.GroupResource(), "", fmt.Errorf("outside fixture recovery read grants"))
				})
			}
			ns.Driver.kubeRuntime = &KubeRuntime{client: kube, enabled: true, inventoryNamespace: "inventory"}
			strict := strings.Contains(scenario, "strict")
			if strict {
				ns.Driver.featureGates.CephFSStrictNodeBinding = true
				ns.Driver.featureGates.CephFSSelfHealing = false
				ns.Driver.featureGates.CephFSPersistentRecovery = false
			}

			_, err = ns.NodePublishVolume(ctx, newSharedFilesystemPublishRequest(id, stage, first))
			require.NoError(t, err)
			secondRequest := newSharedFilesystemPublishRequest(id, stage, second)
			secondRequest.Readonly = !strings.HasPrefix(scenario, "replay before ")
			if scenario == "inventory alias" {
				secondPV.Spec.ClaimRef = &corev1.ObjectReference{
					Namespace: "inventory", Name: "one-ds-validate-pvc-fixture-fed9e7e2", UID: "unverified-claim",
				}
				_, err := kube.CoreV1().PersistentVolumes().Update(ctx, secondPV, metav1.UpdateOptions{})
				require.NoError(t, err)
				_, err = ns.NodePublishVolume(ctx, secondRequest)
				require.ErrorContains(t, err, "claim use is unverified")
				persisted, exists, err := ns.sharedFilesystemRecovery.store.Load(id)
				require.NoError(t, err)
				require.True(t, exists)
				require.Len(t, persisted.PublishedTargets, 1)
				require.Equal(t, first, persisted.PublishedTargets[0].TargetPath)
				require.NoError(t, ns.verifySharedFilesystemBind(stage, first))
				_, mounted, err := ns.mountPointForPath(second)
				require.NoError(t, err)
				require.False(t, mounted)
				return
			}

			_, err = ns.NodePublishVolume(ctx, secondRequest)
			require.NoError(t, err)
			third := ""
			if strings.HasSuffix(scenario, "with multiple targets") || strings.HasSuffix(scenario, "with active target") {
				third = sharedFilesystemAliasTarget(t, ns, id, first, "pod-first-other", firstPV.Name)
				_, err = ns.NodePublishVolume(ctx, newSharedFilesystemPublishRequest(id, stage, third))
				require.NoError(t, err)
				if strings.HasSuffix(scenario, "with multiple targets") {
					_, err = ns.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: id, TargetPath: third})
					require.NoError(t, err)
				}
			}
			persisted, exists, err := ns.sharedFilesystemRecovery.store.Load(id)
			require.NoError(t, err)
			require.True(t, exists)
			expectedActive := 2
			if strings.HasSuffix(scenario, "with active target") {
				expectedActive++
			}
			require.Len(t, persisted.PublishedTargets, expectedActive)
			if strict {
				for _, target := range persisted.PublishedTargets {
					if target.TargetPath == first {
						require.NotNil(t, target.OrdinaryBinding)
						require.Equal(t, firstPV.UID, target.OrdinaryBinding.PVUID)
						require.Equal(t, firstClaim.UID, target.OrdinaryBinding.ClaimUID)
					}
				}
			}
			if strings.HasSuffix(scenario, "with missing proof") {
				for i := range persisted.PublishedTargets {
					persisted.PublishedTargets[i].OrdinaryBinding = nil
				}
				require.NoError(t, ns.sharedFilesystemRecovery.store.Save(persisted))
			}
			for _, target := range persisted.PublishedTargets {
				require.NoError(t, ns.verifySharedFilesystemBind(stage, target.TargetPath))
			}
			if strings.HasPrefix(scenario, "replay before ") {
				if scenario == "replay before reconstructed publish" {
					require.NoError(t, ns.sharedFilesystemRecovery.store.setUnpublishIntent(id, first, true))
					require.NoError(t, os.Remove(ns.sharedFilesystemRecovery.store.pathForVolume(id)))
				} else {
					unmount := ns.sharedFS.unmount
					savePath := ns.sharedFilesystemRecovery.store.pathForVolume(id)
					ns.sharedFS.unmount = func(ctx context.Context, path string) error {
						if strings.HasSuffix(scenario, "with interrupted cleanup") {
							return fmt.Errorf("fixture unmount interrupted")
						}
						if err := unmount(ctx, path); err != nil {
							return err
						}
						ns.sharedFilesystemRecovery.store.write = failSessionWrite(savePath)
						return nil
					}
					_, err = ns.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: id, TargetPath: first})
					require.Error(t, err)
					if strings.HasSuffix(scenario, "with interrupted cleanup") {
						ns.sharedFilesystemRecovery = newSharedFilesystemRecoveryManager(ns)
						require.ErrorContains(t, ns.sharedFilesystemRecovery.recoverVolume(ctx, id), "fixture unmount interrupted")
						require.NoError(t, ns.verifySharedFilesystemBind(stage, first))
						require.NoError(t, ns.verifySharedFilesystemBind(stage, second))
					} else {
						ns.sharedFilesystemRecovery.store.write = nil
					}
					ns.sharedFS.unmount = unmount
					stale, exists, err := ns.sharedFilesystemRecovery.store.Load(id)
					require.NoError(t, err)
					require.True(t, exists)
					require.Len(t, stale.PublishedTargets, expectedActive)
				}
				require.NoError(t, kube.CoreV1().PersistentVolumeClaims(firstClaim.Namespace).Delete(ctx, firstClaim.Name, metav1.DeleteOptions{}))
				firstPV.Status.Phase = corev1.VolumeReleased
				if strings.HasSuffix(scenario, "with different PV UID") {
					require.NoError(t, kube.CoreV1().PersistentVolumes().Delete(ctx, firstPV.Name, metav1.DeleteOptions{}))
					firstPV.UID = "different-pv-uid"
					_, err = kube.CoreV1().PersistentVolumes().Create(ctx, firstPV, metav1.CreateOptions{})
					require.NoError(t, err)
				}
				if strings.HasSuffix(scenario, "with forged intent") {
					intent := ns.sharedFilesystemRecovery.store.unpublishIntentPath(id, first)
					require.NoError(t, os.WriteFile(intent, []byte("invalid!!\n"), 0600))
				}
				_, err = kube.CoreV1().PersistentVolumes().Update(ctx, firstPV, metav1.UpdateOptions{})
				require.NoError(t, err)
				ns.sharedFilesystemRecovery = newSharedFilesystemRecoveryManager(ns)
				switch scenario {
				case "replay before stage", "replay before scoped retirement strict stage":
					_, err = ns.NodeStageVolume(ctx, newSharedFilesystemStageRequest(id, stage, "fuse"))
					require.NoError(t, err)
				case "replay before seed":
					ns.sharedFilesystemRecovery.seedSessionsFromMounts(ctx)
				case "replay before scoped retirement with active target", "replay before scoped retirement with missing proof",
					"replay before scoped retirement with different PV UID", "replay before scoped retirement with forged intent":
					_, err = ns.NodePublishVolume(ctx, secondRequest)
					require.ErrorContains(t, err, "claim use is unverified")
					require.ErrorContains(t, ns.sharedFilesystemRecovery.recoverVolume(ctx, id), "claim use is unverified")
					require.NoError(t, ns.verifySharedFilesystemBind(stage, second))
					return
				default:
					secondRequest.PublishContext = newSharedFilesystemStageRequest(id, stage, "fuse").PublishContext
					_, err = ns.NodePublishVolume(ctx, secondRequest)
					require.NoError(t, err)
				}
				active, exists, err := ns.sharedFilesystemRecovery.store.Load(id)
				require.NoError(t, err)
				require.True(t, exists)
				require.Len(t, active.PublishedTargets, 1)
				require.Equal(t, second, active.PublishedTargets[0].TargetPath)
				require.NoError(t, ns.verifySharedFilesystemBind(stage, second))
				_, mounted, err := ns.mountPointForPath(first)
				require.NoError(t, err)
				require.False(t, mounted)

				firstRequest := newSharedFilesystemPublishRequest(id, stage, first)
				_, err = ns.NodePublishVolume(ctx, firstRequest)
				require.ErrorContains(t, err, "claim use is unverified")
				unpublished, err := ns.sharedFilesystemRecovery.store.isUnpublished(id, first)
				require.NoError(t, err)
				require.True(t, unpublished)

				if scoped {
					_, err = ns.NodeStageVolume(ctx, newSharedFilesystemStageRequest(id, stage, "fuse"))
					require.NoError(t, err)
					ns.sharedFilesystemRecovery.seedSessionsFromMounts(ctx)
					ns.sharedFilesystemRecovery = newSharedFilesystemRecoveryManager(ns)
					probe, fuse := ns.sharedFS.probe, ns.sharedFS.fuse
					remounts := 0
					ns.sharedFS.probe = func(ctx context.Context, path string) error {
						if remounts == 0 && path == stage {
							return syscall.ENOTCONN
						}
						return probe(ctx, path)
					}
					ns.sharedFS.fuse = func(ctx context.Context, session sharedFilesystemSession, args []string) error {
						remounts++
						return fuse(ctx, session, args)
					}
					require.NoError(t, ns.sharedFilesystemRecovery.recoverVolume(ctx, id))
					require.Equal(t, 1, remounts)
					require.NoError(t, ns.verifySharedFilesystemBind(stage, second))
					_, mounted, err = ns.mountPointForPath(first)
					require.NoError(t, err)
					require.False(t, mounted)
				}
				newClaim := firstClaim.DeepCopy()
				newClaim.UID, newClaim.ResourceVersion = "claim-first-next", ""
				_, err = kube.CoreV1().PersistentVolumeClaims(newClaim.Namespace).Create(ctx, newClaim, metav1.CreateOptions{})
				require.NoError(t, err)
				_, err = ns.NodePublishVolume(ctx, firstRequest)
				require.ErrorContains(t, err, "claim use is unverified")

				if scenario == "replay before scoped retirement with reused claim name" {
					_, err = ns.NodePublishVolume(ctx, secondRequest)
					require.ErrorContains(t, err, "claim use is unverified")
					replacementPV := firstPV.DeepCopy()
					replacementPV.Name, replacementPV.UID, replacementPV.ResourceVersion = "independent-pv", "independent-pv-uid", ""
					replacementPV.Status.Phase = corev1.VolumeBound
					replacementPV.Spec.ClaimRef.UID = newClaim.UID
					newClaim.Spec.VolumeName = replacementPV.Name
					_, err = kube.CoreV1().PersistentVolumes().Create(ctx, replacementPV, metav1.CreateOptions{})
					require.NoError(t, err)
					_, err = kube.CoreV1().PersistentVolumeClaims(newClaim.Namespace).Update(ctx, newClaim, metav1.UpdateOptions{})
					require.NoError(t, err)
					_, err = ns.NodePublishVolume(ctx, secondRequest)
					require.ErrorContains(t, err, "claim use is unverified")
					require.NoError(t, kube.CoreV1().PersistentVolumes().Delete(ctx, replacementPV.Name, metav1.DeleteOptions{}))
					replacementPV.UID, replacementPV.ResourceVersion = "other-independent-pv-uid", ""
					replacementPV.Spec.CSI.VolumeHandle = "independent-storage"
					_, err = kube.CoreV1().PersistentVolumes().Create(ctx, replacementPV, metav1.CreateOptions{})
					require.NoError(t, err)
					probe, fuse := ns.sharedFS.probe, ns.sharedFS.fuse
					remounts := 0
					ns.sharedFS.probe = func(ctx context.Context, path string) error {
						if remounts == 0 && path == stage {
							return syscall.ENOTCONN
						}
						return probe(ctx, path)
					}
					ns.sharedFS.fuse = func(ctx context.Context, session sharedFilesystemSession, args []string) error {
						remounts++
						return fuse(ctx, session, args)
					}
					require.NoError(t, ns.sharedFilesystemRecovery.recoverVolume(ctx, id))
					require.Equal(t, 1, remounts)
					require.NoError(t, ns.verifySharedFilesystemBind(stage, second))
					_, mounted, err = ns.mountPointForPath(first)
					require.NoError(t, err)
					require.False(t, mounted)
					return
				}

				firstPV.Spec.ClaimRef.UID = newClaim.UID
				firstPV.Status.Phase = corev1.VolumeBound
				recreatedPV := scenario == "replay before scoped retirement with recreated PV"
				if recreatedPV {
					require.NoError(t, kube.CoreV1().PersistentVolumes().Delete(ctx, firstPV.Name, metav1.DeleteOptions{}))
					firstPV.UID, firstPV.ResourceVersion = "recreated-first-pv", ""
					_, err = kube.CoreV1().PersistentVolumes().Create(ctx, firstPV, metav1.CreateOptions{})
				} else {
					_, err = kube.CoreV1().PersistentVolumes().Update(ctx, firstPV, metav1.UpdateOptions{})
				}
				require.NoError(t, err)
				newPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: newClaim.Namespace, Name: "first-next", UID: "pod-first-next"}}
				_, err = kube.CoreV1().Pods(newPod.Namespace).Create(ctx, newPod, metav1.CreateOptions{})
				require.NoError(t, err)
				newTarget := sharedFilesystemAliasTarget(t, ns, id, first, string(newPod.UID), firstPV.Name)
				_, err = ns.NodePublishVolume(ctx, newSharedFilesystemPublishRequest(id, stage, newTarget))
				require.NoError(t, err)
				unpublished, err = ns.sharedFilesystemRecovery.store.isUnpublished(id, first)
				require.NoError(t, err)
				require.True(t, unpublished)
				_, mounted, err = ns.mountPointForPath(first)
				require.NoError(t, err)
				require.False(t, mounted)
				require.NoError(t, ns.verifySharedFilesystemBind(stage, newTarget))
				require.NoError(t, ns.verifySharedFilesystemBind(stage, second))
				if scoped {
					_, err = ns.NodePublishVolume(ctx, firstRequest)
					require.ErrorContains(t, err, "persisted ordinary CephFS target binding changed")
				}
				if scenario == "replay before scoped retirement" || recreatedPV {
					unpublish := &csi.NodeUnpublishVolumeRequest{VolumeId: id, TargetPath: newTarget}
					_, err = ns.NodeUnpublishVolume(ctx, unpublish)
					require.NoError(t, err)

					store := ns.sharedFilesystemRecovery.store
					intent := store.unpublishIntentPath(id, newTarget)
					savePath := store.pathForVolume(id)
					beforeRepublish, _, err := store.Load(id)
					require.NoError(t, err)

					publish := newSharedFilesystemPublishRequest(id, stage, newTarget)
					store.write = failSessionWrite(savePath)
					_, err = ns.NodePublishVolume(ctx, publish)
					require.Error(t, err)
					ns.sharedFilesystemRecovery.store.write = nil
					require.FileExists(t, intent)
					failedWrite, _, err := store.Load(id)
					require.NoError(t, err)
					require.Equal(t, beforeRepublish.UnpublishedTargets, failedWrite.UnpublishedTargets)
					require.Equal(t, beforeRepublish.PublishedTargets, failedWrite.PublishedTargets)

					require.NoError(t, os.Rename(intent, intent+".fixture"))
					require.NoError(t, os.Mkdir(intent, 0700))
					require.NoError(t, os.WriteFile(filepath.Join(intent, "occupied"), nil, 0600))
					_, err = ns.NodePublishVolume(ctx, publish)
					require.Error(t, err)
					stopped, _, err := store.Load(id)
					require.NoError(t, err)
					require.Len(t, stopped.PublishedTargets, 2)
					require.Len(t, stopped.UnpublishedTargets, 1)
					_, mounted, err = ns.mountPointForPath(newTarget)
					require.NoError(t, err)
					require.False(t, mounted)
					require.NoError(t, os.Remove(filepath.Join(intent, "occupied")))
					require.NoError(t, os.Remove(intent))
					require.NoError(t, os.Rename(intent+".fixture", intent))

					ns.sharedFilesystemRecovery = newSharedFilesystemRecoveryManager(ns)
					require.NoError(t, ns.sharedFilesystemRecovery.recoverVolume(ctx, id))
					replayed, _, err := store.Load(id)
					require.NoError(t, err)
					require.Equal(t, beforeRepublish.UnpublishedTargets, replayed.UnpublishedTargets)
					require.Equal(t, beforeRepublish.PublishedTargets, replayed.PublishedTargets)
					_, mounted, err = ns.mountPointForPath(newTarget)
					require.NoError(t, err)
					require.False(t, mounted)

					_, err = ns.NodePublishVolume(ctx, publish)
					require.NoError(t, err)
					require.NoFileExists(t, intent)
					require.NoError(t, ns.verifySharedFilesystemBind(stage, newTarget))
					_, err = ns.NodeUnpublishVolume(ctx, unpublish)
					require.NoError(t, err)
					require.NoError(t, kube.CoreV1().PersistentVolumeClaims(newClaim.Namespace).Delete(ctx, newClaim.Name, metav1.DeleteOptions{}))
					firstPV.Status.Phase = corev1.VolumeReleased
					_, err = kube.CoreV1().PersistentVolumes().Update(ctx, firstPV, metav1.UpdateOptions{})
					require.NoError(t, err)

					for _, target := range []string{first, newTarget} {
						marker := store.unpublishIntentPath(id, target)
						require.NoError(t, os.Rename(marker, marker+".fixture"))
						_, err = ns.NodePublishVolume(ctx, secondRequest)
						require.ErrorContains(t, err, "claim use is unverified")
						require.NoError(t, os.Rename(marker+".fixture", marker))
					}

					retired, _, err := store.Load(id)
					require.NoError(t, err)
					require.Len(t, retired.UnpublishedTargets, 2)
					for _, target := range retired.UnpublishedTargets {
						if target.TargetPath != newTarget {
							continue
						}
						conflict := target
						conflict.OrdinaryBinding = nil
						broken := retired
						broken.UnpublishedTargets = append(broken.UnpublishedTargets, conflict)
						require.NoError(t, store.Save(broken))
						_, err = ns.NodePublishVolume(ctx, secondRequest)
						require.ErrorContains(t, err, "claim use is unverified")
						break
					}
					require.NoError(t, store.Save(retired))

					probe, fuse := ns.sharedFS.probe, ns.sharedFS.fuse
					remounts := 0
					ns.sharedFS.probe = func(ctx context.Context, path string) error {
						if remounts == 0 && path == stage {
							return syscall.ENOTCONN
						}
						return probe(ctx, path)
					}
					ns.sharedFS.fuse = func(ctx context.Context, session sharedFilesystemSession, args []string) error {
						remounts++
						return fuse(ctx, session, args)
					}
					ns.sharedFilesystemRecovery = newSharedFilesystemRecoveryManager(ns)
					require.NoError(t, ns.sharedFilesystemRecovery.recoverVolume(ctx, id))
					require.Equal(t, 1, remounts)
					require.NoError(t, ns.verifySharedFilesystemBind(stage, second))
					for _, target := range []string{first, newTarget} {
						_, mounted, err = ns.mountPointForPath(target)
						require.NoError(t, err)
						require.False(t, mounted)
					}
				}
				return
			}
			if scenario == "replaced claim" {
				require.NoError(t, kube.CoreV1().PersistentVolumeClaims(secondClaim.Namespace).Delete(ctx, secondClaim.Name, metav1.DeleteOptions{}))
				secondClaim.UID = "different-claim-uid"
				_, err = kube.CoreV1().PersistentVolumeClaims(secondClaim.Namespace).Create(ctx, secondClaim, metav1.CreateOptions{})
				require.NoError(t, err)

				firstRequest := newSharedFilesystemPublishRequest(id, stage, first)
				firstRequest.Readonly = true
				_, err = ns.NodePublishVolume(ctx, firstRequest)
				require.ErrorContains(t, err, "claim use is unverified")
				unchanged, exists, err := ns.sharedFilesystemRecovery.store.Load(id)
				require.NoError(t, err)
				require.True(t, exists)
				require.Equal(t, persisted.PublishedTargets, unchanged.PublishedTargets)
			}

			probe, fuse := ns.sharedFS.probe, ns.sharedFS.fuse
			remounts := 0
			ns.sharedFS.probe = func(ctx context.Context, path string) error {
				if remounts == 0 && path == stage {
					return syscall.ENOTCONN
				}
				return probe(ctx, path)
			}
			ns.sharedFS.fuse = func(ctx context.Context, session sharedFilesystemSession, args []string) error {
				remounts++
				return fuse(ctx, session, args)
			}
			before, err := ns.mounter.List()
			require.NoError(t, err)
			if scenario == "stage retry" {
				_, err = ns.NodeStageVolume(ctx, newSharedFilesystemStageRequest(id, stage, "fuse"))
			} else {
				err = ns.sharedFilesystemRecovery.recoverVolume(ctx, id)
			}
			if scenario == "replaced claim" {
				require.ErrorContains(t, err, "claim use is unverified")
				require.Zero(t, remounts)
				after, err := ns.mounter.List()
				require.NoError(t, err)
				require.Equal(t, before, after)
				return
			}
			require.NoError(t, err)
			require.Equal(t, 1, remounts)
			for _, target := range persisted.PublishedTargets {
				require.NoError(t, ns.verifySharedFilesystemBind(stage, target.TargetPath))
			}
			require.NoError(t, ns.verifySharedFilesystemTargetFlags(sharedFilesystemPublishedTarget{
				TargetPath: second, MountOptions: []string{"ro"},
			}))
		})
	}
}

func TestSharedFilesystemUnstageReplaysAfterRestart(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	id, stage, _ := stageSharedFilesystemFixture(t, ns, "unstage-replay")
	session, _, err := ns.sharedFilesystemRecovery.store.Load(id)
	require.NoError(t, err)
	session.Unstaging = true
	require.NoError(t, ns.sharedFilesystemRecovery.store.Save(session))
	ns.sharedFilesystemRecovery = newSharedFilesystemRecoveryManager(ns)
	require.NoError(t, ns.sharedFilesystemRecovery.recoverVolume(context.Background(), id))
	_, exists, err := ns.sharedFilesystemRecovery.store.Load(id)
	require.NoError(t, err)
	require.False(t, exists)
	require.NoDirExists(t, stage)
	require.NoDirExists(t, sharedCephFSKeyringDir(stage))
}

func TestSharedFilesystemRecoveryRetainsEventDuringAttempt(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	id, stage, _ := stageSharedFilesystemFixture(t, ns, "event-during-attempt")
	m := ns.sharedFilesystemRecovery
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	probe := ns.sharedFS.probe
	once := false
	ns.sharedFS.probe = func(ctx context.Context, path string) error {
		if path == stage && !once {
			once = true
			m.enqueue(id, "fuse_exit")
		}
		return probe(ctx, path)
	}
	m.enqueue(id, "sweep")
	require.Equal(t, id, <-m.queue)
	m.recoverQueuedVolume(ctx, id)
	select {
	case next := <-m.queue:
		require.Equal(t, id, next)
	case <-time.After(7 * time.Second):
		t.Fatal("event raised during recovery was lost")
	}
}

func TestSharedFilesystemRejectsSessionStoredUnderAnotherVolume(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	first, _, _ := stageSharedFilesystemFixture(t, ns, "session-owner")
	second, secondStage, _ := stageSharedFilesystemFixture(t, ns, "session-other")
	payload, err := os.ReadFile(ns.sharedFilesystemRecovery.store.pathForVolume(second))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(ns.sharedFilesystemRecovery.store.pathForVolume(first), payload, 0600))
	require.NoError(t, ns.sharedFS.unmount(context.Background(), secondStage))
	before, err := ns.mounter.List()
	require.NoError(t, err)
	require.Error(t, ns.sharedFilesystemRecovery.recoverVolume(context.Background(), first))
	after, err := ns.mounter.List()
	require.NoError(t, err)
	require.Equal(t, before, after)
	_, err = ns.sharedFilesystemRecovery.store.List()
	require.Error(t, err)
}

func TestSharedFilesystemOrphanCleanupRetriesPartialIntentWrite(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	id, stage, target := stageSharedFilesystemFixture(t, ns, "gc-intent")
	other := strings.Replace(target, "pod-gc-intent", "pod-gc-intent-other", 1)
	require.NoError(t, os.MkdirAll(filepath.Dir(other), 0750))
	metadata, err := os.ReadFile(filepath.Join(filepath.Dir(target), "vol_data.json"))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(filepath.Dir(other), "vol_data.json"), metadata, 0600))
	for _, path := range []string{target, other} {
		_, err := ns.NodePublishVolume(context.Background(), newSharedFilesystemPublishRequest(id, stage, path))
		require.NoError(t, err)
		require.NoError(t, ns.sharedFS.unmount(context.Background(), path))
	}
	ns.Driver.kubeRuntime = &KubeRuntime{client: fake.NewSimpleClientset(), enabled: true}
	session, _, err := ns.sharedFilesystemRecovery.store.Load(id)
	require.NoError(t, err)
	failedPath := ns.sharedFilesystemRecovery.store.unpublishIntentPath(id, session.PublishedTargets[1].TargetPath)
	ns.sharedFilesystemRecovery.store.write = failSessionWrite(failedPath)
	collected, err := ns.sharedFilesystemRecovery.garbageCollectOrphanedSession(context.Background(), session)
	require.Error(t, err)
	require.False(t, collected)
	persisted, _, err := ns.sharedFilesystemRecovery.store.Load(id)
	require.NoError(t, err)
	require.False(t, persisted.Unstaging)
	ns.sharedFilesystemRecovery.store.write = nil
	ns.sharedFilesystemRecovery = newSharedFilesystemRecoveryManager(ns)
	require.NoError(t, ns.sharedFilesystemRecovery.recoverVolume(context.Background(), id))
	_, exists, err := ns.sharedFilesystemRecovery.store.Load(id)
	require.NoError(t, err)
	require.False(t, exists)
}

func TestSharedFilesystemOrphanUnmountFailurePreservesVolumeBytes(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	id, stage, _ := stageSharedFilesystemFixture(t, ns, "gc-busy")
	sentinel := filepath.Join(stage, "keep.bin")
	require.NoError(t, os.WriteFile(sentinel, []byte("preserve orphan bytes"), 0600))
	ns.Driver.kubeRuntime = &KubeRuntime{client: fake.NewSimpleClientset(), enabled: true}
	ns.sharedFS.unmount = func(context.Context, string) error { return syscall.EBUSY }
	session, _, err := ns.sharedFilesystemRecovery.store.Load(id)
	require.NoError(t, err)
	collected, err := ns.sharedFilesystemRecovery.garbageCollectOrphanedSession(context.Background(), session)
	require.Error(t, err)
	require.False(t, collected)
	payload, err := os.ReadFile(sentinel)
	require.NoError(t, err)
	require.Equal(t, "preserve orphan bytes", string(payload))
	_, exists, err := ns.sharedFilesystemRecovery.store.Load(id)
	require.NoError(t, err)
	require.True(t, exists)
}

func TestSharedFilesystemPartialBindCannotWeakenRequestedFlags(t *testing.T) {
	for _, flag := range []string{"ro", "nosuid", "nodev", "noexec"} {
		for _, failure := range []error{syscall.EIO, context.DeadlineExceeded} {
			t.Run(flag+"/"+failure.Error(), func(t *testing.T) {
				withSharedFilesystemTestPaths(t)
				ns := getTestNodeServer(nil)
				id, stage, target := stageSharedFilesystemFixture(t, ns, "partial-bind")
				req := newSharedFilesystemPublishRequest(id, stage, target)
				req.VolumeCapability.GetMount().MountFlags = []string{flag}
				req.Readonly = flag == "ro"
				bind := ns.sharedFS.bind
				ns.sharedFS.bind = func(ctx context.Context, stage, target string, options []string) error {
					var partial []string
					for _, option := range options {
						if option != flag {
							partial = append(partial, option)
						}
					}
					if err := bind(ctx, stage, target, partial); err != nil {
						return err
					}
					return failure
				}
				_, err := ns.NodePublishVolume(context.Background(), req)
				require.Error(t, err)
				// The writable/permissive first bind survived. A retry must reject it.
				_, err = ns.NodePublishVolume(context.Background(), req)
				require.Error(t, err)
				session, _, err := ns.sharedFilesystemRecovery.store.Load(id)
				require.NoError(t, err)
				health, err := ns.evaluateSharedFilesystemSession(context.Background(), session)
				require.NoError(t, err)
				require.Len(t, health.TargetsToRebind, 1)
				ns.sharedFS.bind = bind
				require.NoError(t, ns.sharedFilesystemRecovery.recoverVolume(context.Background(), id))
				require.NoError(t, ns.verifySharedFilesystemTargetFlags(session.PublishedTargets[0]))
				_, err = ns.NodePublishVolume(context.Background(), req)
				require.NoError(t, err)
			})
		}
	}
}

func TestSharedFilesystemRejectsUnmountedLeafSymlinks(t *testing.T) {
	for _, leaf := range []string{"stage", "target"} {
		t.Run(leaf, func(t *testing.T) {
			withSharedFilesystemTestPaths(t)
			ns := getTestNodeServer(nil)
			id, stage, target := sharedFilesystemFixturePaths(t, ns, "leaf-symlink")
			destination := t.TempDir()
			sentinel := filepath.Join(destination, "keep.bin")
			require.NoError(t, os.WriteFile(sentinel, []byte("untouched"), 0600))
			if leaf == "stage" {
				require.NoError(t, os.Symlink(destination, stage))
				_, err := ns.NodeStageVolume(context.Background(), newSharedFilesystemStageRequest(id, stage, "fuse"))
				require.ErrorContains(t, err, "not a real directory")
			} else {
				_, err := ns.NodeStageVolume(context.Background(), newSharedFilesystemStageRequest(id, stage, "fuse"))
				require.NoError(t, err)
				require.NoError(t, os.Symlink(destination, target))
				_, err = ns.NodePublishVolume(context.Background(), newSharedFilesystemPublishRequest(id, stage, target))
				require.ErrorContains(t, err, "not a real directory")
			}
			points, err := ns.mounter.List()
			require.NoError(t, err)
			for _, point := range points {
				require.NotEqual(t, destination, point.Path)
				require.NotEqual(t, target, point.Path)
			}
			payload, err := os.ReadFile(sentinel)
			require.NoError(t, err)
			require.Equal(t, "untouched", string(payload))
		})
	}
}

func TestSharedFilesystemPublishRequiresActualBindPostcondition(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	id, stage, target := stageSharedFilesystemFixture(t, ns, "missing-bind-postcondition")
	ns.sharedFS.bind = func(context.Context, string, string, []string) error { return nil }
	_, err := ns.NodePublishVolume(context.Background(), newSharedFilesystemPublishRequest(id, stage, target))
	require.Error(t, err)
}

func TestSharedFilesystemAbsentStagesRejectUnprovenRetainedBinds(t *testing.T) {
	for _, scenario := range []string{"conflicting-sibling", "healthy", "unknown"} {
		t.Run(scenario, func(t *testing.T) {
			withSharedFilesystemTestPaths(t)
			ns := getTestNodeServer(nil)
			id, stage, target := stageSharedFilesystemFixture(t, ns, "absent-owner")
			other, otherStage, otherTarget := stageSharedFilesystemFixture(t, ns, "absent-other")
			_, err := ns.NodePublishVolume(context.Background(), newSharedFilesystemPublishRequest(id, stage, target))
			require.NoError(t, err)
			_, err = ns.NodePublishVolume(context.Background(), newSharedFilesystemPublishRequest(other, otherStage, otherTarget))
			require.NoError(t, err)
			require.NoError(t, ns.sharedFS.unmount(context.Background(), stage))
			require.NoError(t, ns.sharedFS.unmount(context.Background(), otherStage))
			if scenario == "conflicting-sibling" {
				ns.sharedFS.mountInfo = func() ([]mount.MountInfo, error) {
					return []mount.MountInfo{
						{MountPoint: target, Minor: 9, Root: "/", FsType: "fuse.ceph-fuse"},
						{MountPoint: otherTarget, Minor: 9, Root: "/", FsType: "fuse.ceph-fuse"},
					}, nil
				}
			}
			ns.sharedFS.probe = func(context.Context, string) error {
				if scenario == "healthy" {
					return nil
				}
				if scenario == "unknown" {
					return syscall.EIO
				}
				return syscall.ENOTCONN
			}
			mounts := 0
			ns.sharedFS.fuse = func(context.Context, sharedFilesystemSession, []string) error { mounts++; return nil }
			before, err := ns.mounter.List()
			require.NoError(t, err)
			require.Error(t, ns.sharedFilesystemRecovery.recoverVolume(context.Background(), id))
			after, err := ns.mounter.List()
			require.NoError(t, err)
			require.Equal(t, before, after)
			require.Zero(t, mounts)
		})
	}
}

func TestNodeRejectsInventoryCephFSEvenWithHealthyStage(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ctx := context.Background()
	ns := getTestNodeServer(nil)
	id, stage, target := stageSharedFilesystemFixture(t, ns, "existing-application")
	claim := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "inventory", Name: "one-ds-bench-pvc-legacy-94cdfaff", UID: "existing-application",
			Labels: map[string]string{
				"app.kubernetes.io/component":                            "datastore-benchmark",
				"storage-provider.opennebula.sparkaiur.io/benchmark-run": "legacy",
				"storage-provider.opennebula.sparkaiur.io/datastore-id":  "124",
			},
		},
		Spec:   corev1.PersistentVolumeClaimSpec{VolumeName: "pvc-existing-application"},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: claim.Spec.VolumeName, UID: "existing-pv"},
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef: &corev1.ObjectReference{Namespace: claim.Namespace, Name: claim.Name, UID: claim.UID},
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{Driver: DefaultDriverName, VolumeHandle: id},
			},
		},
	}
	ns.Driver.kubeRuntime = &KubeRuntime{client: fake.NewSimpleClientset(claim, pv), enabled: true, inventoryNamespace: claim.Namespace}
	before, err := ns.mounter.List()
	require.NoError(t, err)
	reqStage := newSharedFilesystemStageRequest(id, stage, "fuse")
	reqPublish := newSharedFilesystemPublishRequest(id, stage, target)
	claimContext := map[string]string{paramPVCNamespace: claim.Namespace, paramPVCName: claim.Name, paramPVName: pv.Name}
	reqStage.VolumeContext = claimContext
	reqPublish.VolumeContext = claimContext
	_, err = ns.NodeStageVolume(ctx, reqStage)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.ErrorContains(t, err, "CephFS inventory fio is disabled in RC1")
	_, err = ns.NodePublishVolume(ctx, reqPublish)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.ErrorContains(t, err, "CephFS inventory fio is disabled in RC1")
	err = ns.sharedFilesystemRecovery.recoverVolume(ctx, id)
	require.ErrorContains(t, err, "CephFS inventory fio is disabled in RC1")
	after, err := ns.mounter.List()
	require.NoError(t, err)
	require.Equal(t, before, after)
	session, found, err := ns.sharedFilesystemRecovery.store.Load(id)
	require.NoError(t, err)
	require.True(t, found)
	require.Empty(t, session.PublishedTargets)
	kube := ns.Driver.kubeRuntime.client
	require.NoError(t, kube.CoreV1().PersistentVolumeClaims(claim.Namespace).Delete(ctx, claim.Name, metav1.DeleteOptions{}))
	assertHeld := func() {
		_, err := ns.NodeStageVolume(ctx, reqStage)
		require.Equal(t, codes.Unavailable, status.Code(err))
		_, err = ns.NodePublishVolume(ctx, reqPublish)
		require.Equal(t, codes.Unavailable, status.Code(err))
		require.ErrorContains(t, ns.sharedFilesystemRecovery.recoverVolume(ctx, id), "claim identity is unverified")
	}
	assertHeld()
	ordinary := claim.DeepCopy()
	ordinary.UID = "recreated-ordinary"
	ordinary.Labels = nil
	_, err = kube.CoreV1().PersistentVolumeClaims(claim.Namespace).Create(ctx, ordinary, metav1.CreateOptions{})
	require.NoError(t, err)
	assertHeld()

	claimContext[paramPVName] = "existing-application"
	_, err = ns.NodePublishVolume(ctx, reqPublish)
	require.ErrorContains(t, err, "claim identity is unverified")
	claimContext[paramPVName] = pv.Name
	claimContext[paramPVCUID] = string(ordinary.UID)
	pv.Spec.ClaimRef.UID = ordinary.UID
	_, err = kube.CoreV1().PersistentVolumes().Update(ctx, pv, metav1.UpdateOptions{})
	require.NoError(t, err)
	_, err = ns.NodeStageVolume(ctx, reqStage)
	require.NoError(t, err)
	_, err = ns.NodePublishVolume(ctx, reqPublish)
	require.NoError(t, err)
}

func TestOwnerlessManualCephFSRequiresOrdinaryStaticBinding(t *testing.T) {
	for _, scenario := range []string{"bound dynamic", "pending dynamic", "bound static without selector", "bound static with selector"} {
		t.Run(scenario, func(t *testing.T) {
			withSharedFilesystemTestPaths(t)
			ctx := context.Background()
			ns := getTestNodeServer(nil)
			mode := opennebula.SharedVolumeModeDynamic
			if strings.HasPrefix(scenario, "bound static") {
				mode = opennebula.SharedVolumeModeStatic
			}
			id, stage, target := sharedFilesystemFixturePathsForMode(t, ns, "ownerless", mode)
			stageRequest := newSharedFilesystemStageRequest(id, stage, "fuse")
			_, err := ns.NodeStageVolume(ctx, stageRequest)
			require.NoError(t, err)
			claim := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Namespace: "inventory", Name: "one-ds-validate-pvc-legacy-94cdfaff", UID: "ownerless"},
				Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pvc-ownerless"},
				Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
			}
			if scenario == "pending dynamic" {
				claim.Spec.VolumeName, claim.Status.Phase = "", corev1.ClaimPending
			}
			pv := &corev1.PersistentVolume{
				ObjectMeta: metav1.ObjectMeta{Name: "pvc-ownerless", UID: "ownerless-pv"},
				Spec: corev1.PersistentVolumeSpec{
					ClaimRef: &corev1.ObjectReference{Namespace: claim.Namespace, Name: claim.Name, UID: claim.UID},
					PersistentVolumeSource: corev1.PersistentVolumeSource{
						CSI: &corev1.CSIPersistentVolumeSource{Driver: DefaultDriverName, VolumeHandle: id},
					},
				},
				Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound},
			}
			ordinary := scenario == "bound static with selector"
			if ordinary {
				pv.Labels = map[string]string{"fixture.example/static-path": "data"}
				claim.Spec.Selector = &metav1.LabelSelector{MatchLabels: pv.Labels}
			}
			kube := &KubeRuntime{client: fake.NewSimpleClientset(claim, pv), enabled: true, inventoryNamespace: claim.Namespace}
			ns.Driver.kubeRuntime = kube
			shared := &MockSharedFilesystemProviderTestify{}
			controller := getTestControllerServerWithAllowedTypes(&MockOpenNebulaVolumeProviderTestify{}, shared, "cephfs")
			controller.driver.kubeRuntime = kube
			if ordinary {
				shared.On("PublishSharedVolume", mock.Anything, id, false).Return(map[string]string{"shareBackend": "cephfs"}, nil).Once()
				shared.On("DeleteSharedVolume", mock.Anything, id, mock.Anything).Return(nil).Once()
			}
			publish := newSharedFilesystemControllerPublishReq()
			publish.VolumeId = id
			_, controllerErr := controller.ControllerPublishVolume(ctx, publish)
			_, reclaimErr := controller.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: id})
			claimContext := map[string]string{paramPVCNamespace: claim.Namespace, paramPVCName: claim.Name, paramPVName: pv.Name}
			stageRequest.VolumeContext = claimContext
			publishRequest := newSharedFilesystemPublishRequest(id, stage, target)
			publishRequest.VolumeContext = claimContext
			_, stageErr := ns.NodeStageVolume(ctx, stageRequest)
			_, publishErr := ns.NodePublishVolume(ctx, publishRequest)
			recoveryErr := ns.sharedFilesystemRecovery.recoverVolume(ctx, id)
			for _, err := range []error{controllerErr, reclaimErr, stageErr, publishErr, recoveryErr} {
				if ordinary {
					require.NoError(t, err)
				} else {
					require.Error(t, err)
				}
			}
			_, mounted, err := ns.mountPointForPath(target)
			require.NoError(t, err)
			require.Equal(t, ordinary, mounted)
			shared.AssertExpectations(t)
		})
	}
}

func TestStrictCephFSNodeBinding(t *testing.T) {
	t.Setenv(config.CephFSStrictNodeBindingVar, "true")
	for _, scenario := range []string{"ordinary first mount", "ordinary static aliases", "ordinary with terminating remote alias", "legacy manual healthy stage",
		"legacy benchmark static PV", "conflicting metadata", "forbidden PV list", "forbidden PVC get", "missing PV", "wrong target"} {
		t.Run(scenario, func(t *testing.T) {
			withSharedFilesystemTestPaths(t)
			ctx := context.Background()
			ns := getTestNodeServer(nil)
			id, stage, target := sharedFilesystemFixturePathsForMode(t, ns, "operator-volume", opennebula.SharedVolumeModeStatic)
			stageRequest := newSharedFilesystemStageRequest(id, stage, "fuse")
			publishRequest := newSharedFilesystemPublishRequest(id, stage, target)
			ordinary := strings.HasPrefix(scenario, "ordinary ")
			if !ordinary {
				_, err := ns.NodeStageVolume(ctx, stageRequest)
				require.NoError(t, err)
			}

			pv, claim := newLocalPVAndPVC(id, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}, nil)
			pv.Name, pv.UID, pv.Status.Phase = "pvc-operator-volume", "operator-pv-uid", corev1.VolumeBound
			claim.Namespace, claim.Name, claim.UID = "inventory", "one-ds-validate-pvc-fixture-fed9e7e2", "claim-uid"
			claim.Spec.VolumeName, claim.Status.Phase = pv.Name, corev1.ClaimBound
			pv.Labels = map[string]string{"fixture.example/path": "ordinary"}
			claim.Spec.Selector = &metav1.LabelSelector{MatchLabels: pv.Labels}
			switch scenario {
			case "legacy manual healthy stage":
				claim.Spec.Selector = nil
			case "legacy benchmark static PV":
				claim.Name = "one-ds-bench-pvc-legacy-7978faad"
				claim.Labels = map[string]string{
					"app.kubernetes.io/component":                            "datastore-benchmark",
					"storage-provider.opennebula.sparkaiur.io/benchmark-run": "legacy",
					"storage-provider.opennebula.sparkaiur.io/datastore-id":  "124",
				}
			case "conflicting metadata":
				stageRequest.VolumeContext = map[string]string{paramPVCNamespace: "application", paramPVCName: "other"}
				publishRequest.VolumeContext = stageRequest.VolumeContext
			case "wrong target":
				publishRequest.TargetPath = sharedFilesystemAliasTarget(t, ns, id, target, "pod-wrong", "pv-other")
			}
			pv.Spec.ClaimRef = &corev1.ObjectReference{Namespace: claim.Namespace, Name: claim.Name, UID: claim.UID}
			objects := []runtime.Object{pv, claim}
			if scenario == "missing PV" {
				objects = []runtime.Object{claim}
			}
			if scenario == "ordinary static aliases" || scenario == "ordinary with terminating remote alias" {
				aliasPV, aliasClaim := pv.DeepCopy(), claim.DeepCopy()
				aliasPV.Name, aliasPV.UID = "second-pv", "second-pv-uid"
				aliasClaim.Name, aliasClaim.UID, aliasClaim.Spec.VolumeName = "ordinary-data", "second-claim-uid", aliasPV.Name
				aliasPV.Spec.ClaimRef.Name, aliasPV.Spec.ClaimRef.UID = aliasClaim.Name, aliasClaim.UID
				if scenario == "ordinary with terminating remote alias" {
					aliasPV.DeletionTimestamp = ptr.To(metav1.Now())
					aliasPV.Finalizers = []string{"kubernetes.io/pv-protection"}
				} else {
					publishRequest.TargetPath = sharedFilesystemAliasTarget(t, ns, id, target, "pod-second", aliasPV.Name)
				}
				objects = append(objects, aliasPV, aliasClaim)
			}
			kube := fake.NewSimpleClientset(objects...)
			if strings.HasPrefix(scenario, "forbidden ") {
				verb, resource := "list", "persistentvolumes"
				if scenario == "forbidden PVC get" {
					verb, resource = "get", "persistentvolumeclaims"
				}
				kube.PrependReactor(verb, resource, func(action ktesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewForbidden(action.GetResource().GroupResource(), "", fmt.Errorf("fixture binding read denied"))
				})
			}
			ns.Driver.kubeRuntime = &KubeRuntime{client: kube, enabled: true, inventoryNamespace: "inventory"}
			ns.Driver.featureGates = loadFeatureGates(config.LoadConfiguration())
			require.True(t, ns.Driver.featureGates.CephFSStrictNodeBinding)

			before, err := ns.mounter.List()
			require.NoError(t, err)
			_, stageErr := ns.NodeStageVolume(ctx, stageRequest)
			_, publishErr := ns.NodePublishVolume(ctx, publishRequest)
			if ordinary {
				require.NoError(t, stageErr)
				require.NoError(t, publishErr)
				require.NoError(t, ns.verifySharedFilesystemBind(stage, publishRequest.TargetPath))
				require.NoError(t, ns.sharedFilesystemRecovery.recoverVolume(ctx, id))
			} else {
				if scenario == "wrong target" {
					require.NoError(t, stageErr)
				} else {
					require.Equal(t, codes.Unavailable, status.Code(stageErr), "%v", stageErr)
				}
				require.Equal(t, codes.Unavailable, status.Code(publishErr), "%v", publishErr)
				if strings.HasPrefix(scenario, "legacy ") || strings.HasPrefix(scenario, "forbidden ") {
					require.Error(t, ns.sharedFilesystemRecovery.recoverVolume(ctx, id))
				}
				after, err := ns.mounter.List()
				require.NoError(t, err)
				require.Equal(t, before, after)
			}
		})
	}
}

func failSessionWrite(path string) sessionWriter {
	return func(target string, data []byte) error {
		if target == path {
			return fmt.Errorf("injected session write failure")
		}
		return durableSharedFilesystemWrite(target, data)
	}
}

func TestSharedFilesystemRetireOrphan(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	id, stage, target := stageSharedFilesystemFixture(t, ns, "orphan")
	_, err := ns.NodePublishVolume(t.Context(), newSharedFilesystemPublishRequest(id, stage, target))
	require.NoError(t, err)
	require.NoError(t, ns.sharedFS.unmount(t.Context(), stage))
	read := ns.sharedFS.mountInfo
	ns.sharedFS.mountInfo = func() ([]mount.MountInfo, error) {
		infos, err := read()
		for i := range infos {
			infos[i].Source = "foreign"
		}
		return infos, err
	}
	req := &csi.NodeUnpublishVolumeRequest{VolumeId: id, TargetPath: target}
	_, err = ns.NodeUnpublishVolume(t.Context(), req)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	ns.sharedFS.mountInfo = read
	ns.sharedFS.probe = func(context.Context, string) error { return syscall.EIO }
	_, err = ns.NodeUnpublishVolume(t.Context(), req)
	require.NoError(t, err)
	require.NoDirExists(t, target)
}
