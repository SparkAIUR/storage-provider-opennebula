package driver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/telemetry"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	mount "k8s.io/mount-utils"
)

// Use the production stats path and parse Linux mountinfo, bypassing
// the path-only fixture shortcuts in verifyStatsMount.
type statsMounter struct{ mount.Interface }

func TestRemovedPodMountStats(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	ns.mounter.Interface = statsMounter{ns.mounter.Interface}
	ns.localDiskSessions = newLocalDiskSessionStore(t.TempDir())
	shared, _, target := sharedFilesystemFixturePaths(t, ns, "stats")
	file := filepath.Join(t.TempDir(), "mountinfo")
	read := func() ([]mount.MountInfo, error) { return mount.ParseMountInfo(file) }
	ns.localMountInfo = read
	ns.sharedFS.mountInfo = read
	for _, id := range []string{shared, "disk"} {
		for _, scenario := range []string{"removed", "foreign", "stacked", "nested", "unreadable"} {
			t.Run(scenario, func(t *testing.T) {
				rows := "1 0 8:1 / / rw - ext4 /dev/root rw\n"
				row := func(path string) string { return fmt.Sprintf("2 1 8:2 / %s rw - ext4 /dev/other rw\n", path) }
				switch scenario {
				case "foreign":
					rows += row(target)
				case "stacked":
					rows += row(target) + row(target)
				case "nested":
					rows += row(target + "/nested")
				case "unreadable":
					rows = "broken"
				}
				require.NoError(t, os.WriteFile(file, []byte(rows), 0600))
				_, err := ns.NodeGetVolumeStats(t.Context(), &csi.NodeGetVolumeStatsRequest{VolumeId: id, VolumePath: target})
				if scenario == "removed" {
					require.Equal(t, codes.NotFound, status.Code(err))
					require.Equal(t, "volume path "+target+" was not found", status.Convert(err).Message())
				} else {
					require.Equal(t, codes.FailedPrecondition, status.Code(err))
				}
			})
		}
	}
}

func recoveryPV(id string) *corev1.PersistentVolume {
	return &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pvc-kernel", UID: "pv-uid"}, Spec: corev1.PersistentVolumeSpec{PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: DefaultDriverName, VolumeHandle: id}}}}
}

func TestPersistedKernelTransportRecovery(t *testing.T) {
	for _, scenario := range []string{"legacy", "missing-flag", "late-pv", "mountinfo", "conflict"} {
		t.Run(scenario, func(t *testing.T) {
			ns, req, _ := kernelStageFixture(t, false)
			req.PublishContext[sharedPublishContextCephFSMonitors] = "192.0.2.1:3300"
			ctx := t.Context()
			_, err := ns.NodeStageVolume(ctx, req)
			require.NoError(t, err)
			m := ns.sharedFilesystemRecovery
			id := req.VolumeId
			path := m.store.pathForVolume(id)
			payload, err := os.ReadFile(path)
			require.NoError(t, err)
			var raw map[string]any
			require.NoError(t, json.Unmarshal(payload, &raw))
			require.EqualValues(t, 1, raw["policyVersion"])
			require.Equal(t, false, raw["transportUnknown"])
			if scenario != "missing-flag" {
				delete(raw, "policyVersion")
			}
			if scenario == "legacy" {
				raw["transportUnknown"] = false
			} else {
				delete(raw, "transportUnknown")
			}
			payload, err = json.Marshal(raw)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path, payload, 0600))
			s, _, err := m.store.Load(id)
			require.NoError(t, err)
			require.True(t, s.TransportUnknown)
			list, err := m.store.List()
			require.NoError(t, err)
			require.True(t, list[0].TransportUnknown)
			var mounted bool
			ns.sharedFS.direct = func(_ context.Context, r cephFSMountRequest) error {
				mounted = true
				require.Contains(t, r.Options, "ms_mode=secure")
				require.NotContains(t, r.Options, "ms_mode=prefer-crc")
				return nil
			}
			pv := recoveryPV(id)
			client := fake.NewSimpleClientset(pv)
			ns.Driver.kubeRuntime = &KubeRuntime{enabled: true, client: client}
			if scenario == "mountinfo" || scenario == "conflict" {
				ns.mounter.Interface.(*mount.FakeMounter).MountPoints[0].Opts = []string{"ms_mode=secure"}
				ns.sharedFS.probe = func(context.Context, string) error {
					if !mounted {
						return syscall.ENOTCONN
					}
					return nil
				}
				if scenario == "conflict" {
					pv.Spec.MountOptions = []string{"ms_mode=crc"}
					_, err = client.CoreV1().PersistentVolumes().Update(ctx, pv, metav1.UpdateOptions{})
					require.NoError(t, err)
				}
			} else {
				require.NoError(t, ns.mounter.Unmount(req.StagingTargetPath))
				require.Error(t, m.recoverVolume(ctx, id))
				require.False(t, mounted)
				if scenario != "late-pv" {
					return
				}
				pv.Spec.MountOptions = []string{"ms_mode=secure"}
				_, err = client.CoreV1().PersistentVolumes().Update(ctx, pv, metav1.UpdateOptions{})
				require.NoError(t, err)
			}
			err = m.recoverVolume(ctx, id)
			if scenario == "conflict" {
				require.Error(t, err)
				require.False(t, mounted)
				return
			}
			require.NoError(t, err)
			require.True(t, mounted)
			s, _, err = m.store.Load(id)
			require.NoError(t, err)
			require.False(t, s.TransportUnknown)
			require.Contains(t, s.StageMountOptions, "ms_mode=secure")
		})
	}
}

func TestRecoveryKeepsVerifiedEndpointsUntilRemount(t *testing.T) {
	ns, req, _ := kernelStageFixture(t, false)
	req.PublishContext[sharedPublishContextCephFSMounts] = "ms_mode=secure"
	ctx := t.Context()
	_, err := ns.NodeStageVolume(ctx, req)
	require.NoError(t, err)
	m := ns.sharedFilesystemRecovery
	s, _, err := m.store.Load(req.VolumeId)
	require.NoError(t, err)
	old := s.ResolvedMonitors
	s.Monitors = []string{"192.0.2.77:3300"}
	require.NoError(t, m.store.Save(s))
	unmount := ns.sharedFS.unmount
	ns.sharedFS.unmount = func(context.Context, string) error { return syscall.EBUSY }
	mounted := false
	ns.sharedFS.probe = func(context.Context, string) error {
		if !mounted {
			return syscall.ENOTCONN
		}
		return nil
	}
	require.Error(t, m.recoverVolume(ctx, s.VolumeID))
	stored, _, err := m.store.Load(s.VolumeID)
	require.NoError(t, err)
	require.Equal(t, old, stored.ResolvedMonitors)
	require.NoError(t, ns.verifySharedFilesystemSession(ctx, stored))
	ns.sharedFS.unmount = unmount
	ns.sharedFS.direct = func(context.Context, cephFSMountRequest) error {
		stored, _, err := m.store.Load(s.VolumeID)
		require.NoError(t, err)
		require.Equal(t, old, stored.ResolvedMonitors)
		mounted = true
		return nil
	}
	// Simulate interruption between a successful mount syscall and the
	// first successful health probe. The next worker must verify the new
	// source without losing the last verified endpoints or mounting twice.
	probe := ns.sharedFS.probe
	ns.sharedFS.probe = func(ctx context.Context, path string) error {
		if mounted {
			return syscall.EIO
		}
		return probe(ctx, path)
	}
	require.Error(t, m.recoverVolume(ctx, s.VolumeID))
	stored, _, err = m.store.Load(s.VolumeID)
	require.NoError(t, err)
	require.True(t, mounted)
	require.Equal(t, old, stored.ResolvedMonitors)
	require.Equal(t, s.Monitors, stored.PendingMonitors)
	ns.sharedFS.probe = probe
	ns.sharedFS.direct = func(context.Context, cephFSMountRequest) error { t.Fatal("unexpected second mount"); return nil }
	ns.sharedFilesystemRecovery = newSharedFilesystemRecoveryManager(ns)
	m = ns.sharedFilesystemRecovery
	require.NoError(t, m.recoverVolume(ctx, s.VolumeID))
	stored, _, err = m.store.Load(s.VolumeID)
	require.NoError(t, err)
	require.Equal(t, s.Monitors, stored.ResolvedMonitors)
	require.Empty(t, stored.PendingMonitors)
}

func TestRecoverySweepIsolatesCorruption(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	m := ns.sharedFilesystemRecovery
	id, _, _ := stageSharedFilesystemFixture(t, ns, "valid")
	require.NoError(t, os.WriteFile(m.store.pathForVolume("broken"), []byte("{"), 0600))
	require.NoError(t, os.WriteFile(m.store.pathForVolume("mismatch"), []byte("{}"), 0600))
	m.enqueueUnhealthySessions(t.Context(), "sweep")
	require.Len(t, m.queue, 1)
	require.Equal(t, id, <-m.queue)
	_, _, err := m.store.Load("broken")
	require.Error(t, err)
}

func TestRecoveryGCRequiresRepeatedConfirmedAbsence(t *testing.T) {
	for _, scenario := range []string{"ambiguous-error", "appeared", "lost-api"} {
		t.Run(scenario, func(t *testing.T) {
			withSharedFilesystemTestPaths(t)
			ns := getTestNodeServer(nil)
			id, _, _ := stageSharedFilesystemFixture(t, ns, "kernel")
			client := fake.NewSimpleClientset()
			reads := 0
			client.PrependReactor("list", "persistentvolumes", func(ktesting.Action) (bool, runtime.Object, error) {
				reads++
				if scenario == "ambiguous-error" {
					return true, nil, errors.New("persistent volume for handle lookup failed")
				}
				if reads == 1 {
					return true, &corev1.PersistentVolumeList{}, nil
				}
				if scenario == "lost-api" {
					return true, nil, syscall.ECONNREFUSED
				}
				return true, &corev1.PersistentVolumeList{Items: []corev1.PersistentVolume{*recoveryPV(id)}}, nil
			})
			ns.Driver.kubeRuntime = &KubeRuntime{enabled: true, client: client}
			m := ns.sharedFilesystemRecovery
			s, _, err := m.store.Load(id)
			require.NoError(t, err)
			collected, err := m.garbageCollectOrphanedSession(t.Context(), s)
			require.NoError(t, err)
			require.False(t, collected)
			saved, exists, err := m.store.Load(id)
			require.NoError(t, err)
			require.True(t, exists)
			require.False(t, saved.Unstaging)
		})
	}
}

func TestRecoveryTransientPVListDebounce(t *testing.T) {
	var events atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { events.Add(1); w.WriteHeader(http.StatusOK) }))
	defer srv.Close()
	t.Setenv("ONE_CSI_SENTRY_DSN", "http://pub@"+strings.TrimPrefix(srv.URL, "http://")+"/1")
	flush, err := telemetry.InitFromEnv("node", "test")
	require.NoError(t, err)
	defer func() {
		flush()
		t.Setenv("ONE_CSI_SENTRY_DSN", "")
		t.Setenv("SENTRY_DSN", "")
		_, _ = telemetry.InitFromEnv("", "")
	}()
	withSharedFilesystemTestPaths(t)
	ns := getTestNodeServer(nil)
	id, stage, _ := stageSharedFilesystemFixture(t, ns, "kernel")
	pv := recoveryPV(id)
	pv.Status.Phase = corev1.VolumeBound
	pv.Spec.ClaimRef = &corev1.ObjectReference{Namespace: "app", Name: "data", UID: "claim-uid"}
	claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: "app", Name: "data", UID: "claim-uid"}, Spec: corev1.PersistentVolumeClaimSpec{VolumeName: pv.Name}, Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound}}
	client := fake.NewSimpleClientset(pv, claim)
	ns.Driver.featureGates.CephFSStrictNodeBinding = true
	fail := true
	client.PrependReactor("list", "persistentvolumes", func(ktesting.Action) (bool, runtime.Object, error) {
		if fail {
			return true, nil, fmt.Errorf("list: %w", syscall.ECONNREFUSED)
		}
		return false, nil, nil
	})
	ns.Driver.kubeRuntime = &KubeRuntime{enabled: true, client: client, inventoryNamespace: "inventory"}
	m := ns.sharedFilesystemRecovery
	require.NoError(t, ns.mounter.Unmount(stage))
	for i, failed := range []bool{true, false, true, true} {
		fail = failed
		m.recoverQueuedVolume(t.Context(), id)
		flush()
		if i == 0 {
			_, mounted, err := ns.mountPointForPath(stage)
			require.NoError(t, err)
			require.False(t, mounted)
		}
		if i == 1 {
			_, mounted, err := ns.mountPointForPath(stage)
			require.NoError(t, err)
			require.True(t, mounted)
		}
		if i < 3 {
			require.Zero(t, events.Load())
		} else {
			require.EqualValues(t, 1, events.Load())
		}
	}
}

func TestStageRejectsPersistedMounterChange(t *testing.T) {
	for _, from := range []string{"kernel", "fuse"} {
		t.Run(from, func(t *testing.T) {
			ns, req, _ := kernelStageFixture(t, false)
			req.VolumeContext[storageClassParamCephFSMounter] = from
			_, err := ns.NodeStageVolume(t.Context(), req)
			require.NoError(t, err)
			before, exists, err := ns.sharedFilesystemRecovery.store.Load(req.VolumeId)
			require.NoError(t, err)
			require.True(t, exists)
			// Even a missing stage must not allow switching the persisted client.
			require.NoError(t, ns.mounter.Unmount(req.StagingTargetPath))
			to := "kernel"
			if from == "kernel" {
				to = ""
			}
			req.VolumeContext[storageClassParamCephFSMounter] = to
			_, err = ns.NodeStageVolume(t.Context(), req)
			require.Equal(t, codes.FailedPrecondition, status.Code(err))
			require.ErrorContains(t, err, "CephFS mounter differs from persisted session; complete unstage first")
			after, exists, err := ns.sharedFilesystemRecovery.store.Load(req.VolumeId)
			require.NoError(t, err)
			require.True(t, exists)
			require.Equal(t, before, after)
		})
	}
}

func TestKernelRecoveryChecksPrerequisitesBeforeUnmount(t *testing.T) {
	for _, tc := range []string{"disabled", "unsupported", "missing-key", "unsafe-key"} {
		t.Run(tc, func(t *testing.T) {
			ns, req, _ := kernelStageFixture(t, false)
			_, err := ns.NodeStageVolume(t.Context(), req)
			require.NoError(t, err)
			key := sharedCephFSSecretPath(req.StagingTargetPath)
			switch tc {
			case "disabled":
				ns.Driver.featureGates.CephFSKernelMounts = false
			case "unsupported":
				require.NoError(t, os.WriteFile(sharedFilesystemProcFilesystemsPath, []byte("nodev\text4\n"), 0600))
			case "missing-key":
				require.NoError(t, os.Remove(key))
			case "unsafe-key":
				require.NoError(t, os.Chmod(key, 0644))
			}
			ns.sharedFS.probe = func(context.Context, string) error { return syscall.ENOTCONN }
			ns.sharedFS.unmount = func(context.Context, string) error { t.Fatal("unmount before kernel prerequisites"); return nil }
			err = ns.sharedFilesystemRecovery.recoverVolume(t.Context(), req.VolumeId)
			require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
			require.NotContains(t, err.Error(), kernelFixtureKey)
		})
	}
}
