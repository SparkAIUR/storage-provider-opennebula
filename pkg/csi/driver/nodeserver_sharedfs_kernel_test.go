package driver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
	mount "k8s.io/mount-utils"
	testingexec "k8s.io/utils/exec/testing"
)

const kernelFixtureKey = "YWJj+/8="

func kernelStageFixture(t *testing.T, helper bool) (*NodeServer, *csi.NodeStageVolumeRequest, string) {
	t.Helper()
	withSharedFilesystemTestPaths(t)
	sharedFilesystemProcFilesystemsPath = filepath.Join(t.TempDir(), "filesystems")
	require.NoError(t, os.WriteFile(sharedFilesystemProcFilesystemsPath, []byte("nodev\tceph\n"), 0600))
	ns := getTestNodeServer(nil)
	ns.Driver.featureGates.CephFSKernelMounts = true
	ns.mounter.Exec.(*testingexec.FakeExec).LookPathFunc = func(name string) (string, error) {
		if name == "mount.ceph" && !helper {
			return "", os.ErrNotExist
		}
		return name, nil
	}
	id, stage, target := sharedFilesystemFixturePaths(t, ns, "kernel")
	req := newSharedFilesystemStageRequest(id, stage, "kernel")
	req.PublishContext[sharedPublishContextCephFSMonitors] = "192.0.2.1:6789,[2001:db8::1]:6789"
	req.PublishContext[sharedPublishContextCephFSMounts] = "noatime,noatime"
	req.Secrets[sharedNodeStageSecretUserKeyKey] = kernelFixtureKey
	ns.sharedFS.direct = func(_ context.Context, r cephFSMountRequest) error { _, err := r.readKey(); return err }
	return ns, req, target
}

func TestKernelCephFSMount(t *testing.T) {
	for _, mode := range []string{"helper", "direct"} {
		t.Run(mode, func(t *testing.T) {
			ns, req, _ := kernelStageFixture(t, mode == "helper")
			req.PublishContext[sharedPublishContextCephFSReadonly] = "true"
			req.VolumeCapability.GetMount().MountFlags = []string{"nosuid,nodev"}
			stage := req.StagingTargetPath
			subpath := req.PublishContext[sharedPublishContextCephFSSubpath]
			calls := 0
			var want []string
			ns.sharedFS.direct = func(ctx context.Context, r cephFSMountRequest) error {
				require.Equal(t, "direct", mode)
				cmd, err := directCephFSCommand(ctx, r)
				require.NoError(t, err)
				require.Equal(t, []string{"/proc/self/exe", InternalCephFSKernelMountArg}, cmd.Args)
				require.Empty(t, cmd.Environ())
				payload, err := io.ReadAll(cmd.Stdin)
				require.NoError(t, err)
				require.NotContains(t, string(payload), kernelFixtureKey)
				var got cephFSMountRequest
				require.NoError(t, json.Unmarshal(payload, &got))
				require.Equal(t, cephFSMountRequest{"192.0.2.1:6789,[2001:db8::1]:6789:" + subpath, stage, sharedCephFSSecretPath(stage), []string{"name=csi-node", "mds_namespace=cephfs-prod", "noatime", "nosuid", "nodev", "ro"}}, got)
				calls++
				return nil
			}
			if mode == "helper" {
				want = []string{"-t", "ceph", "csi-node@.cephfs-prod=" + subpath, stage, "-o",
					"mon_addr=192.0.2.1:6789/[2001:db8::1]:6789,secretfile=" + sharedCephFSSecretPath(stage) + ",noatime,nosuid,nodev,ro"}
			}
			ns.sharedFS.run = func(_ context.Context, name string, args ...string) ([]byte, error) {
				calls++
				require.Equal(t, "mount", name)
				require.Equal(t, want, args)
				return nil, nil
			}
			_, err := ns.NodeStageVolume(t.Context(), req)
			require.NoError(t, err)
			require.Equal(t, 1, calls)
			data, err := os.ReadFile(ns.sharedFilesystemRecovery.store.pathForVolume(req.VolumeId))
			require.NoError(t, err)
			require.NotContains(t, string(data), kernelFixtureKey)
		})
	}
}

func TestKernelCephFSMountRedactsFailures(t *testing.T) {
	for _, helper := range []bool{false, true} {
		ns, req, _ := kernelStageFixture(t, helper)
		var logs bytes.Buffer
		state := klog.CaptureState()
		klog.LogToStderr(false)
		klog.SetOutput(&logs)
		calls := 0
		ns.sharedFS.run = func(_ context.Context, name string, args ...string) ([]byte, error) {
			calls++
			diagnostic := name + " " + strings.Join(args, " ") + " rejected key " + kernelFixtureKey
			return []byte(diagnostic), errors.New(diagnostic)
		}
		ns.sharedFS.direct = func(context.Context, cephFSMountRequest) error { calls++; return errors.New(kernelFixtureKey) }
		_, err := ns.NodeStageVolume(t.Context(), req)
		klog.Flush()
		state.Restore()
		require.Equal(t, codes.Internal, status.Code(err))
		require.Equal(t, 1, calls)
		require.NotContains(t, err.Error()+logs.String(), kernelFixtureKey)
	}
}

func TestKernelCephFSRestart(t *testing.T) {
	for _, scenario := range []string{"persisted", "reconstructed", "already-unmounted"} {
		t.Run(scenario, func(t *testing.T) {
			ns, req, target := kernelStageFixture(t, false)
			id, stage := req.VolumeId, req.StagingTargetPath
			ctx := t.Context()
			_, err := ns.NodeStageVolume(ctx, req)
			require.NoError(t, err)
			publish := newSharedFilesystemPublishRequest(id, stage, target)
			publish.Readonly = true
			_, err = ns.NodePublishVolume(ctx, publish)
			require.NoError(t, err)
			// Cancellation on node shutdown must not unmount healthy clients.
			shutdown, cancel := context.WithCancel(ctx)
			cancel()
			ns.sharedFilesystemRecovery.run(shutdown)
			points, err := ns.mounter.List()
			require.NoError(t, err)
			require.Len(t, points, 2)
			for i := range points {
				require.Equal(t, "ceph", points[i].Type)
				points[i].Device = req.PublishContext[sharedPublishContextCephFSMonitors] + ":" + req.PublishContext[sharedPublishContextCephFSSubpath]
			}
			if scenario == "reconstructed" {
				require.NoError(t, ns.deleteSharedFilesystemSession(id))
			}

			// A new node process sees only the surviving kernel mounts and host files.
			restarted := getTestNodeServerWithMountPoints(points)
			restarted.Driver.featureGates.CephFSKernelMounts = true
			restarted.sharedFS.run = func(context.Context, string, ...string) ([]byte, error) {
				t.Fatal("healthy stage must not be remounted")
				return nil, nil
			}
			recovery := restarted.sharedFilesystemRecovery
			recovery.seedSessionsFromMounts(ctx)
			session, exists, err := recovery.store.Load(id)
			require.NoError(t, err)
			require.True(t, exists)
			require.Equal(t, sharedFilesystemMounterKernel, session.Mounter)
			require.Len(t, session.PublishedTargets, 1)
			require.NoError(t, recovery.recoverVolume(ctx, id))
			_, err = restarted.NodeStageVolume(ctx, req)
			require.NoError(t, err)
			_, err = restarted.NodePublishVolume(ctx, publish)
			require.NoError(t, err)
			unstage := &csi.NodeUnstageVolumeRequest{VolumeId: id, StagingTargetPath: stage}
			_, err = restarted.NodeUnstageVolume(ctx, unstage)
			require.Equal(t, codes.FailedPrecondition, status.Code(err))
			fake := restarted.mounter.Interface.(*mount.FakeMounter)
			require.Empty(t, fake.GetLog())

			for range 2 {
				_, err = restarted.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: id, TargetPath: target})
				require.NoError(t, err)
			}
			if scenario == "already-unmounted" {
				require.NoError(t, fake.Unmount(stage))
			}
			for range 2 {
				_, err = restarted.NodeUnstageVolume(ctx, unstage)
				require.NoError(t, err)
			}
			require.Len(t, fake.GetLog(), 2)
			require.Empty(t, fake.MountPoints)
			require.NoDirExists(t, sharedCephFSKeyringDir(stage))
			require.NoFileExists(t, recovery.store.pathForVolume(id))
		})
	}
}

func TestKernelCephFSRejectsInvalidSecrets(t *testing.T) {
	ns, req, _ := kernelStageFixture(t, false)
	session, err := sharedFilesystemSessionFromStageRequest(req)
	require.NoError(t, err)
	ns.sharedFS.run = func(context.Context, string, ...string) ([]byte, error) {
		t.Fatal("invalid credential reached mount")
		return nil, nil
	}
	_, err = (cephFSMountRequest{Target: session.StagingTargetPath, SecretFilePath: session.SecretFilePath}).readKey()
	require.Error(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(session.SecretFilePath), 0700))
	for _, raw := range []string{"", "!", "[client.csi-node]\nkey = " + kernelFixtureKey, kernelFixtureKey + ",rw", kernelFixtureKey + "\n\n"} {
		require.NoError(t, os.WriteFile(session.SecretFilePath, []byte(raw), 0600))
		_, err := (cephFSMountRequest{Target: session.StagingTargetPath, SecretFilePath: session.SecretFilePath}).readKey()
		require.Error(t, err)
		require.NotContains(t, err.Error(), kernelFixtureKey)
	}
}

func TestKernelCephFSCommandDiscardsDiagnostics(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "mount"), []byte("#!/bin/sh\necho \"$@\"\necho "+kernelFixtureKey+" >&2\nexit 1\n"), 0700))
	t.Setenv("PATH", dir)
	out, err := runSharedFilesystemCommand(t.Context(), "mount", "-t", "ceph", "-o", "secretfile=/credential")
	require.Error(t, err)
	require.Empty(t, out)
	require.NotContains(t, err.Error(), kernelFixtureKey)
}

func TestKernelCephFSMonitors(t *testing.T) {
	monitors, err := kernelCephFSMonitors(t.Context(), []string{"192.0.2.1", "2001:db8::a", "[2001:db8::a]", "192.0.2.1:6789", "[::1]:3300"})
	require.NoError(t, err)
	require.Equal(t, []string{"192.0.2.1:6789", "[2001:db8::a]:6789", "[::1]:3300"}, monitors)
	monitors, err = kernelCephFSMonitors(t.Context(), []string{"localhost:4321"})
	require.NoError(t, err)
	require.NotEmpty(t, monitors)
	for _, endpoint := range monitors {
		require.Contains(t, []string{"127.0.0.1:4321", "[::1]:4321"}, endpoint)
	}
	for _, bad := range []string{"host:0", "host:65536", "host:foo", ":6789", "[bad]", "[::1", "host:1:2"} {
		_, err := kernelCephFSMonitors(t.Context(), []string{bad})
		require.Equal(t, codes.InvalidArgument, status.Code(err), bad)
	}
}

func TestKernelCephFSDirectOptions(t *testing.T) {
	ns, req, _ := kernelStageFixture(t, false)
	session, err := sharedFilesystemSessionFromStageRequest(req)
	require.NoError(t, err)
	_, _, err = ensureSharedFilesystemCredentials(session.StagingTargetPath, session.UserID, kernelFixtureKey)
	require.NoError(t, err)
	session.Monitors = []string{"192.0.2.1:3300", "[::1]:3300"}
	for _, mode := range []string{"ms_mode=prefer-crc", "ms_mode=secure"} {
		if mode == "ms_mode=secure" {
			session.StageMountOptions = []string{mode}
		}
		ns.sharedFS.direct = func(_ context.Context, r cephFSMountRequest) error {
			options := strings.Join(r.Options, ",")
			require.Contains(t, options, mode)
			require.Equal(t, 1, strings.Count(options, "ms_mode="))
			return nil
		}
		require.NoError(t, ns.mountSharedFilesystemKernel(t.Context(), session))
	}
	ns.sharedFS.run = func(context.Context, string, ...string) ([]byte, error) {
		t.Fatal("unsafe option reached mount")
		return nil, nil
	}
	for _, opt := range []string{"source=other", "key=other"} {
		session.StageMountOptions = []string{opt}
		require.Equal(t, codes.InvalidArgument, status.Code(ns.mountSharedFilesystemKernel(t.Context(), session)))
	}
}

func TestKernelCephFSPrivateFilesAndOptions(t *testing.T) {
	ns, req, _ := kernelStageFixture(t, false)
	stage := req.StagingTargetPath
	_, secret, err := ensureSharedFilesystemCredentials(stage, "user", kernelFixtureKey)
	require.NoError(t, err)
	require.NoError(t, os.Chmod(filepath.Dir(secret), os.ModeSetgid|0700))
	r := cephFSMountRequest{Target: stage, SecretFilePath: secret}
	_, err = r.readKey()
	require.NoError(t, err)
	dirInfo, err := os.Stat(filepath.Dir(secret))
	require.NoError(t, err)
	require.Equal(t, os.ModeDir|0700, dirInfo.Mode())
	require.NoError(t, os.Chmod(filepath.Dir(secret), 0770))
	_, err = r.readKey()
	require.Error(t, err)
	require.NoError(t, os.Chmod(filepath.Dir(secret), 0700))
	require.NoError(t, os.Chmod(secret, 0644))
	_, err = r.readKey()
	require.Error(t, err)
	require.NoError(t, os.Remove(secret))
	require.NoError(t, os.Symlink(sharedCephFSKeyringPath(stage), secret))
	_, err = r.readKey()
	require.Error(t, err)
	require.NoError(t, os.Remove(secret))
	require.NoError(t, os.Chmod(filepath.Dir(secret), os.ModeSetgid|0700))
	_, _, err = ensureSharedFilesystemCredentials(stage, "user", kernelFixtureKey)
	require.NoError(t, err)
	require.NoError(t, os.Chmod(filepath.Dir(secret), os.ModeSetgid|0700))
	require.NoError(t, os.WriteFile(secret+".tmp-crash", nil, 0600))
	require.NoError(t, ns.cleanupSharedFilesystemCredentials(t.Context(), stage))
	require.NoDirExists(t, sharedCephFSKeyringDir(stage))
	for _, flag := range []string{"secret=", "secretfile=", "key=", "bad option="} {
		err := validateSharedFilesystemMountOptions([]string{flag + kernelFixtureKey})
		require.Error(t, err)
		require.NotContains(t, err.Error(), kernelFixtureKey)
	}
	req.PublishContext[sharedPublishContextCephFSReadonly] = "true"
	req.PublishContext[sharedPublishContextCephFSMounts] = "ro,rw"
	require.Equal(t, []string{"ro"}, sharedFilesystemStageMountOptions(req))
	require.Equal(t, []string{"ro"}, sharedFilesystemStageMountOptionsFromPublishRequest(&csi.NodePublishVolumeRequest{PublishContext: req.PublishContext}))
}

func TestKernelCephFSStageRejectsForeignSource(t *testing.T) {
	ns, req, _ := kernelStageFixture(t, false)
	_, err := ns.NodeStageVolume(t.Context(), req)
	require.NoError(t, err)
	fake := ns.mounter.Interface.(*mount.FakeMounter)
	fake.MountPoints[0].Device = "192.0.2.1:6789:/foreign"
	_, err = ns.NodeStageVolume(t.Context(), req)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	fake.MountPoints[0].Type = "fuse.ceph-fuse"
	_, err = ns.NodeStageVolume(t.Context(), req)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
}

func TestKernelCephFSLostSessionPolicy(t *testing.T) {
	for _, mode := range []string{"ms_mode=secure", ""} {
		t.Run("mode-"+mode, func(t *testing.T) {
			ns, req, _ := kernelStageFixture(t, false)
			req.PublishContext[sharedPublishContextCephFSMonitors] = "192.0.2.1:3300"
			req.PublishContext[sharedPublishContextCephFSMounts] = mode + ",recover_session=clean"
			_, err := ns.NodeStageVolume(t.Context(), req)
			require.NoError(t, err)
			require.NoError(t, ns.deleteSharedFilesystemSession(req.VolumeId))
			recovery := ns.sharedFilesystemRecovery
			recovery.seedSessionsFromMounts(t.Context())
			session, ok, err := recovery.store.Load(req.VolumeId)
			require.NoError(t, err)
			require.True(t, ok)
			require.Contains(t, session.StageMountOptions, "recover_session=clean")
			require.NoError(t, ns.mounter.Unmount(req.StagingTargetPath))
			called := false
			ns.sharedFS.direct = func(_ context.Context, r cephFSMountRequest) error {
				called = true
				require.Contains(t, r.Options, "ms_mode=secure")
				require.NotContains(t, r.Options, "ms_mode=prefer-crc")
				require.Contains(t, r.Options, "recover_session=clean")
				return nil
			}
			err = recovery.recoverVolume(t.Context(), req.VolumeId)
			if mode == "" {
				require.Error(t, err)
				require.False(t, called)
			} else {
				require.NoError(t, err)
				require.True(t, called)
			}
		})
	}
}

func TestKernelCephFSOptionFamiliesAndEndpointOrder(t *testing.T) {
	opts := canonicalStageOptions(splitCSV("ro,rw,ro,nosuid,suid,noexec,exec,nodev,dev,strictatime,noatime,relatime,ms_mode=crc,ms_mode=secure"))
	require.Equal(t, []string{"ro", "suid", "exec", "dev", "relatime", "ms_mode=secure"}, opts)
	s := sharedFilesystemSession{Mounter: sharedFilesystemMounterKernel, Monitors: []string{"unavailable.invalid:3300"}, ResolvedMonitors: []string{"192.0.2.1:3300", "192.0.2.2:3300"}, Subpath: "/volume"}
	mp := mount.MountInfo{FsType: "ceph", Source: "192.0.2.2:3300,192.0.2.1:3300:/volume"}
	require.NoError(t, verifyStageSource(t.Context(), s, mp))
	mp.Source = "192.0.2.2:3300:/volume"
	require.Error(t, verifyStageSource(t.Context(), s, mp))
}
