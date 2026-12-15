package opennebula

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	utilexec "k8s.io/utils/exec"
)

type captureExec struct {
	lastCommand string
	lastArgs    []string
	output      []byte
	err         error
}

func (e *captureExec) Command(cmd string, args ...string) utilexec.Cmd {
	e.lastCommand = cmd
	e.lastArgs = append([]string(nil), args...)
	return &captureCmd{output: e.output, err: e.err}
}

func (e *captureExec) CommandContext(_ context.Context, cmd string, args ...string) utilexec.Cmd {
	return e.Command(cmd, args...)
}

func (e *captureExec) LookPath(file string) (string, error) {
	return file, nil
}

type captureCmd struct {
	output []byte
	err    error
}

func (c *captureCmd) Run() error                         { return c.err }
func (c *captureCmd) CombinedOutput() ([]byte, error)    { return c.output, c.err }
func (c *captureCmd) Output() ([]byte, error)            { return c.output, c.err }
func (c *captureCmd) SetDir(string)                      {}
func (c *captureCmd) SetStdin(io.Reader)                 {}
func (c *captureCmd) SetStdout(io.Writer)                {}
func (c *captureCmd) SetStderr(io.Writer)                {}
func (c *captureCmd) SetEnv([]string)                    {}
func (c *captureCmd) StdoutPipe() (io.ReadCloser, error) { return nil, nil }
func (c *captureCmd) StderrPipe() (io.ReadCloser, error) { return nil, nil }
func (c *captureCmd) Start() error                       { return c.err }
func (c *captureCmd) Wait() error                        { return c.err }
func (c *captureCmd) Stop()                              {}

func TestRunCephCommandFallsBackToEmptyConfigWhenUnset(t *testing.T) {
	exec := &captureExec{output: []byte("ok")}
	provider := &CephFSVolumeProvider{exec: exec}

	_, err := provider.runCephCommand(context.Background(), Datastore{
		ID: 104,
		CephFS: &CephFSDatastoreAttributes{
			Monitors: []string{"mon1", "mon2"},
		},
	}, map[string]string{
		cephProvisionerSecretAdminIDKey:  "admin",
		cephProvisionerSecretAdminKeyKey: "secret",
	}, "fs", "subvolume", "info")
	require.NoError(t, err)

	require.Equal(t, cephFsCommandBin, exec.lastCommand)
	require.GreaterOrEqual(t, len(exec.lastArgs), 8)
	assert.Equal(t, []string{"-c", "/dev/null", "-m", "mon1,mon2", "--id", "admin"}, exec.lastArgs[:6])
	assert.Equal(t, "--keyfile", exec.lastArgs[6])
	assert.NotEmpty(t, exec.lastArgs[7])
	assert.Equal(t, []string{"fs", "subvolume", "info"}, exec.lastArgs[8:])
}

func TestRunCephCommandFallsBackToEmptyConfigWhenConfiguredPathMissing(t *testing.T) {
	exec := &captureExec{output: []byte("ok")}
	provider := &CephFSVolumeProvider{exec: exec}

	_, err := provider.runCephCommand(context.Background(), Datastore{
		ID: 104,
		CephFS: &CephFSDatastoreAttributes{
			Monitors:         []string{"mon1"},
			OptionalCephConf: "/etc/ceph/ceph.conf",
		},
	}, map[string]string{
		cephProvisionerSecretAdminIDKey:  "admin",
		cephProvisionerSecretAdminKeyKey: "secret",
	}, "fs", "subvolume", "info")
	require.NoError(t, err)

	assert.Equal(t, []string{"-c", "/dev/null", "-m", "mon1", "--id", "admin"}, exec.lastArgs[:6])
}

func TestRunCephCommandUsesConfiguredCephConfWhenPresent(t *testing.T) {
	tempFile, err := os.CreateTemp("", "ceph-conf-*")
	require.NoError(t, err)
	require.NoError(t, tempFile.Close())
	t.Cleanup(func() { _ = os.Remove(tempFile.Name()) })

	exec := &captureExec{output: []byte("ok")}
	provider := &CephFSVolumeProvider{exec: exec}

	_, err = provider.runCephCommand(context.Background(), Datastore{
		ID: 104,
		CephFS: &CephFSDatastoreAttributes{
			Monitors:         []string{"mon1"},
			OptionalCephConf: tempFile.Name(),
		},
	}, map[string]string{
		cephProvisionerSecretAdminIDKey:  "admin",
		cephProvisionerSecretAdminKeyKey: "secret",
	}, "fs", "subvolume", "info")
	require.NoError(t, err)

	assert.Equal(t, []string{"-c", tempFile.Name(), "-m", "mon1", "--id", "admin"}, exec.lastArgs[:6])
}

func TestCephFSLifecycleMethods(t *testing.T) {
	secrets := map[string]string{
		cephProvisionerSecretAdminIDKey:  "admin",
		cephProvisionerSecretAdminKeyKey: "secret",
	}

	t.Run("CreateSharedVolume static, dynamic create, reuse, and fallback", func(t *testing.T) {
		ctx := context.Background()
		model := newCephModel()
		provider := cephFSCloneFixture(t, model)

		// Static volume
		staticRes, err := provider.CreateSharedVolume(ctx, SharedVolumeRequest{
			Name:       "static-vol",
			SizeBytes:  1 << 30,
			Selection:  DatastoreSelectionConfig{Identifiers: []string{"300"}, AllowedTypes: []string{"cephfs"}, RequiredBytes: 1 << 30},
			Parameters: map[string]string{sharedFilesystemPathParam: "app/data"},
			Secrets:    secrets,
		})
		require.NoError(t, err)
		assert.Equal(t, SharedVolumeModeStatic, staticRes.Metadata.Mode)
		assert.Equal(t, "/kubernetes/app/data", staticRes.Metadata.Subpath)
		assert.Empty(t, model.commands)

		// Dynamic create
		dynRes, err := provider.CreateSharedVolume(ctx, SharedVolumeRequest{
			Name:      "pvc-dyn",
			SizeBytes: 1 << 30,
			Selection: DatastoreSelectionConfig{Identifiers: []string{"300"}, AllowedTypes: []string{"cephfs"}, RequiredBytes: 1 << 30},
			Secrets:   secrets,
		})
		require.NoError(t, err)
		assert.False(t, dynRes.Reused)
		assert.Equal(t, SharedVolumeModeDynamic, dynRes.Metadata.Mode)
		assert.Equal(t, "one-csi-pvc-dyn", dynRes.Metadata.SubvolumeName)
		assert.Equal(t, "/volumes/csi/one-csi-pvc-dyn", dynRes.Metadata.Subpath)
		assert.EqualValues(t, 1<<30, dynRes.CapacityBytes)

		// Dynamic reuse
		reuseRes, err := provider.CreateSharedVolume(ctx, SharedVolumeRequest{
			Name:      "pvc-dyn",
			SizeBytes: 1 << 30,
			Selection: DatastoreSelectionConfig{Identifiers: []string{"300"}, AllowedTypes: []string{"cephfs"}, RequiredBytes: 1 << 30},
			Secrets:   secrets,
		})
		require.NoError(t, err)
		assert.True(t, reuseRes.Reused)
		assert.Equal(t, dynRes.VolumeID, reuseRes.VolumeID)

		// Multi-datastore fallback when first candidate is denied by Authorize
		model.pool = fmt.Sprintf(cephFSCloneDatastoreXML, 300, 300) + fmt.Sprintf(cephFSCloneDatastoreXML, 301, 301)
		fallbackRes, err := provider.CreateSharedVolume(ctx, SharedVolumeRequest{
			Name:      "pvc-fallback",
			SizeBytes: 1 << 30,
			Selection: DatastoreSelectionConfig{
				Identifiers:   []string{"300", "301"},
				AllowedTypes:  []string{"cephfs"},
				Policy:        DatastoreSelectionPolicyOrdered,
				RequiredBytes: 1 << 30,
				Authorize: func(_ context.Context, ids ...int) error {
					if len(ids) > 0 && ids[0] == 300 {
						return errors.New("datastore 300 in maintenance")
					}
					return nil
				},
			},
			Secrets: secrets,
		})
		require.NoError(t, err)
		assert.True(t, fallbackRes.FallbackUsed)
		assert.Equal(t, 301, fallbackRes.Datastore.ID)
		assert.Equal(t, []int{300, 301}, fallbackRes.AttemptedDatastoreIDs)
	})

	t.Run("DeleteSharedVolume static noop, dynamic delete, and ENOENT idempotency", func(t *testing.T) {
		ctx := context.Background()
		model := newCephModel()
		provider := cephFSCloneFixture(t, model)

		staticID, err := EncodeSharedVolumeID(SharedVolumeMetadata{
			DatastoreID: 300, Mode: SharedVolumeModeStatic, FSName: "cephfs-prod", Subpath: "/kubernetes/static", Backend: sharedBackendCephFS,
		})
		require.NoError(t, err)
		require.NoError(t, provider.DeleteSharedVolume(ctx, staticID, secrets))
		assert.Empty(t, model.commands)

		dynID, err := EncodeSharedVolumeID(SharedVolumeMetadata{
			DatastoreID: 300, Mode: SharedVolumeModeDynamic, FSName: "cephfs-prod", SubvolumeGroup: "csi",
			Subpath: "/volumes/csi/one-csi-del", Backend: sharedBackendCephFS, SubvolumeName: "one-csi-del",
		})
		require.NoError(t, err)

		model.subvolumes["one-csi-del"] = 1 << 30
		model.hook("fs subvolume rm cephfs-prod one-csi-del --group_name csi", func(context.Context) ([]byte, error, bool) {
			if _, ok := model.subvolumes["one-csi-del"]; !ok {
				return []byte("Error ENOENT: subvolume 'one-csi-del' does not exist"), errCephENOENT, true
			}
			delete(model.subvolumes, "one-csi-del")
			return nil, nil, true
		})
		require.NoError(t, provider.DeleteSharedVolume(ctx, dynID, secrets))
		require.NoError(t, provider.DeleteSharedVolume(ctx, dynID, secrets))
	})

	t.Run("ExpandSharedVolume rejects invalid/static and resizes dynamic", func(t *testing.T) {
		ctx := context.Background()
		model := newCephModel()
		provider := cephFSCloneFixture(t, model)

		dynID, err := EncodeSharedVolumeID(SharedVolumeMetadata{
			DatastoreID: 300, Mode: SharedVolumeModeDynamic, FSName: "cephfs-prod", SubvolumeGroup: "csi",
			Subpath: "/volumes/csi/one-csi-exp", Backend: sharedBackendCephFS, SubvolumeName: "one-csi-exp",
		})
		require.NoError(t, err)
		staticID, err := EncodeSharedVolumeID(SharedVolumeMetadata{
			DatastoreID: 300, Mode: SharedVolumeModeStatic, FSName: "cephfs-prod", Subpath: "/kubernetes/static", Backend: sharedBackendCephFS,
		})
		require.NoError(t, err)

		_, err = provider.ExpandSharedVolume(ctx, dynID, 0, secrets)
		require.Error(t, err)
		assert.True(t, IsDatastoreConfigError(err))

		_, err = provider.ExpandSharedVolume(ctx, staticID, 2<<30, secrets)
		require.Error(t, err)
		assert.True(t, IsDatastoreConfigError(err))

		model.subvolumes["one-csi-exp"] = 1 << 30
		model.hook("fs subvolume resize cephfs-prod one-csi-exp 2147483648 --group_name csi --no_shrink", func(context.Context) ([]byte, error, bool) {
			model.subvolumes["one-csi-exp"] = 2 << 30
			return nil, nil, true
		})
		newSize, err := provider.ExpandSharedVolume(ctx, dynID, 2<<30, secrets)
		require.NoError(t, err)
		assert.EqualValues(t, 2<<30, newSize)
	})

	t.Run("CreateSharedSnapshot and DeleteSharedSnapshot", func(t *testing.T) {
		ctx := context.Background()
		model := newCephModel()
		provider := cephFSCloneFixture(t, model)

		staticID, err := EncodeSharedVolumeID(SharedVolumeMetadata{
			DatastoreID: 300, Mode: SharedVolumeModeStatic, FSName: "cephfs-prod", Subpath: "/kubernetes/static", Backend: sharedBackendCephFS,
		})
		require.NoError(t, err)
		_, err = provider.CreateSharedSnapshot(ctx, staticID, "snap1", secrets)
		require.Error(t, err)
		assert.True(t, IsDatastoreConfigError(err))

		srcID := cephFSSourceVolumeID(t)
		snap, err := provider.CreateSharedSnapshot(ctx, srcID, "snap1", secrets)
		require.NoError(t, err)
		assert.True(t, snap.ReadyToUse)
		assert.EqualValues(t, 1<<30, snap.SizeBytes)

		retrySnap, err := provider.CreateSharedSnapshot(ctx, srcID, "snap1", secrets)
		require.NoError(t, err)
		assert.Equal(t, snap.SnapshotID, retrySnap.SnapshotID)

		require.NoError(t, provider.DeleteSharedSnapshot(ctx, snap.SnapshotID, secrets))
		assert.False(t, model.hasSnapshot("one-csi-snap-snap1"))
		// Idempotent on absent snapshot
		require.NoError(t, provider.DeleteSharedSnapshot(ctx, snap.SnapshotID, secrets))
	})

	t.Run("ListSharedSnapshots paginates sorted names before getSnapshotInfo", func(t *testing.T) {
		ctx := context.Background()
		model := newCephModel()
		model.snapshots["one-csi-snap-c"] = true
		model.snapshots["one-csi-snap-a"] = true
		model.snapshots["one-csi-snap-b"] = true
		provider := cephFSCloneFixture(t, model)
		srcID := cephFSSourceVolumeID(t)

		page1, next1, err := provider.ListSharedSnapshots(ctx, "", srcID, 2, "", secrets)
		require.NoError(t, err)
		require.Len(t, page1, 2)
		assert.Equal(t, "2", next1)
		infoCalls := model.mentioning("fs subvolume snapshot info")
		assert.Len(t, infoCalls, 2, "getSnapshotInfo must only run for the requested page")

		d0, err := DecodeSharedVolumeSnapshotID(page1[0].SnapshotID)
		require.NoError(t, err)
		d1, err := DecodeSharedVolumeSnapshotID(page1[1].SnapshotID)
		require.NoError(t, err)
		assert.Equal(t, "one-csi-snap-a", d0.SnapshotName)
		assert.Equal(t, "one-csi-snap-b", d1.SnapshotName)

		page2, next2, err := provider.ListSharedSnapshots(ctx, "", srcID, 2, next1, secrets)
		require.NoError(t, err)
		require.Len(t, page2, 1)
		assert.Empty(t, next2)
		d2, err := DecodeSharedVolumeSnapshotID(page2[0].SnapshotID)
		require.NoError(t, err)
		assert.Equal(t, "one-csi-snap-c", d2.SnapshotName)

		_, _, err = provider.ListSharedSnapshots(ctx, "", srcID, 1, "bad", secrets)
		require.Error(t, err)
		_, _, err = provider.ListSharedSnapshots(ctx, "", srcID, 1, "99", secrets)
		require.Error(t, err)
		_, _, err = provider.ListSharedSnapshots(ctx, "", "", 0, "", secrets)
		require.Error(t, err)
	})

	t.Run("CloneSharedVolume cleans seed on authorize failure or cancel and waits on EEXIST", func(t *testing.T) {
		// Seed cleanup on post-seed Authorize failure
		model := newCephModel()
		provider := cephFSCloneFixture(t, model)
		req := cephFSCloneRequest(t, nil)
		authCalls := 0
		req.Selection.Authorize = func(_ context.Context, ids ...int) error {
			authCalls++
			if authCalls == 3 {
				return errors.New("destination held before clone")
			}
			return nil
		}
		_, err := provider.CloneSharedVolume(context.Background(), req)
		require.ErrorContains(t, err, "destination held before clone")
		assert.False(t, model.hasSnapshot(reservedSeed), "seed must be removed on post-seed authorize failure")

		// Seed cleanup on caller cancellation after seed creation and before clone dispatch
		cancelModel := newCephModel()
		cancelProvider := cephFSCloneFixture(t, cancelModel)
		ctx, cancel := context.WithCancel(context.Background())
		cancelReq := cephFSCloneRequest(t, nil)
		cancelAuthCalls := 0
		cancelReq.Selection.Authorize = func(_ context.Context, ids ...int) error {
			cancelAuthCalls++
			if cancelAuthCalls == 3 {
				cancel()
			}
			return nil
		}
		_, err = cancelProvider.CloneSharedVolume(ctx, cancelReq)
		require.ErrorIs(t, err, context.Canceled)
		assert.False(t, cancelModel.hasSnapshot(reservedSeed), "seed must be cleaned up with non-canceled context")

		// EEXIST from snapshot clone still runs waitForCloneCompletion
		eexistModel := newCephModel()
		eexistProvider := cephFSCloneFixture(t, eexistModel)
		snap, err := eexistProvider.CreateSharedSnapshot(context.Background(), req.SourceVolumeID, "existing", secrets)
		require.NoError(t, err)
		eexistModel.hook("fs subvolume snapshot clone cephfs-prod src one-csi-snap-existing one-csi-pvc-clone --group_name csi --target_group_name csi", func(context.Context) ([]byte, error, bool) {
			eexistModel.target = &cephTarget{states: []string{"pending", "complete"}, source: "one-csi-snap-existing"}
			return []byte("Error EEXIST: subvolume already exists"), errors.New("exit status 17"), true
		})
		restoreReq := cephFSCloneRequest(t, nil)
		restoreReq.SourceVolumeID = ""
		restoreReq.SourceSnapshotID = snap.SnapshotID
		res, err := eexistProvider.CloneSharedVolume(context.Background(), restoreReq)
		require.NoError(t, err)
		assert.True(t, res.Reused)
		assert.NotEmpty(t, eexistModel.mentioning("fs clone status"))
	})
}

func TestSnapshotAndSharedFSCodecsAndSubpath(t *testing.T) {
	encodedSnap := EncodeVolumeSnapshotID(7, 3)
	assert.Equal(t, "image-snapshot:7:3", encodedSnap)
	imgID, snapID, err := DecodeVolumeSnapshotID(encodedSnap)
	require.NoError(t, err)
	assert.Equal(t, 7, imgID)
	assert.Equal(t, 3, snapID)
	for _, bad := range []string{"", "bad-prefix:7:3", "image-snapshot:7", "image-snapshot:x:3", "image-snapshot:7:y"} {
		_, _, err := DecodeVolumeSnapshotID(bad)
		require.Error(t, err, bad)
	}

	assert.True(t, IsSharedFilesystemSnapshotID(" cephfs-snapshot:abc "))
	assert.False(t, IsSharedFilesystemSnapshotID("image-snapshot:1:2"))

	ns := 123456000
	sharedSnapID, err := EncodeSharedVolumeSnapshotID(SharedVolumeSnapshotMetadata{
		DatastoreID:        300,
		FSName:             "cephfs-prod",
		SubvolumeGroup:     "csi",
		SubvolumeName:      "one-csi-src",
		SnapshotName:       "one-csi-snap-1",
		SourceVolumeID:     "cephfs:src",
		CreationUnix:       1700000000,
		CreationNanosecond: &ns,
		SizeBytes:          1 << 30,
	})
	require.NoError(t, err)
	decodedSnap, err := DecodeSharedVolumeSnapshotID(sharedSnapID)
	require.NoError(t, err)
	assert.Equal(t, sharedSnapshotBackendCephFS, decodedSnap.Backend)
	assert.Equal(t, int64(1700000000), decodedSnap.CreationUnix)
	require.NotNil(t, decodedSnap.CreationNanosecond)
	assert.Equal(t, ns, *decodedSnap.CreationNanosecond)

	zeroTimeID := sharedSnapshotIDPrefix + base64.RawURLEncoding.EncodeToString([]byte(`{"datastoreID":300,"fsName":"fs","subvolumeName":"sub","snapshotName":"snap","creationUnix":-62135596800}`))
	decodedZero, err := DecodeSharedVolumeSnapshotID(zeroTimeID)
	require.NoError(t, err)
	assert.Zero(t, decodedZero.CreationUnix)

	for _, bad := range []string{"not-shared", sharedSnapshotIDPrefix + "!!!", sharedSnapshotIDPrefix + base64.RawURLEncoding.EncodeToString([]byte(`{"datastoreID":0}`))} {
		_, err := DecodeSharedVolumeSnapshotID(bad)
		require.Error(t, err)
	}

	assert.True(t, IsSharedFilesystemVolumeID(" cephfs:abc "))
	assert.False(t, IsSharedFilesystemVolumeID("vol-1"))
	for _, bad := range []string{"vol-1", sharedVolumeIDPrefix + "!!!", sharedVolumeIDPrefix + base64.RawURLEncoding.EncodeToString([]byte(`{"datastoreID":0}`))} {
		_, err := DecodeSharedVolumeID(bad)
		require.Error(t, err)
	}

	// normalizeSharedSubpath cases
	subpath, err := normalizeSharedSubpath("/kubernetes", "/kubernetes/app")
	require.NoError(t, err)
	assert.Equal(t, "/kubernetes/app", subpath)

	subpath, err = normalizeSharedSubpath("/kubernetes", "app/data")
	require.NoError(t, err)
	assert.Equal(t, "/kubernetes/app/data", subpath)

	subpath, err = normalizeSharedSubpath("", "app/data")
	require.NoError(t, err)
	assert.Equal(t, "/app/data", subpath)

	_, err = normalizeSharedSubpath("/kubernetes", "../escape")
	require.Error(t, err)
	assert.True(t, IsDatastoreConfigError(err))

	_, err = normalizeSharedSubpath("/kubernetes", "/outside/app")
	require.Error(t, err)
	assert.True(t, IsDatastoreConfigError(err))

	_, err = normalizeSharedSubpath("/kubernetes", "   ")
	require.Error(t, err)
	assert.True(t, IsDatastoreConfigError(err))

	assert.Equal(t, "one-csi-volume", sanitizeSubvolumeName("   "))
	assert.Equal(t, "one-csi-my-vol", sanitizeSubvolumeName("My_Vol!"))
	assert.Equal(t, "one-csi-already", sanitizeSubvolumeName("one-csi-already"))
	assert.Len(t, sanitizeSubvolumeName(strings.Repeat("a", 150)), 96)
	assert.Equal(t, "/a/b", cleanSharedPath(" a/b/ "))
	assert.Empty(t, cleanSharedPath("  "))
}

func TestCephFSMutationRequiresCurrentSubpath(t *testing.T) {
	for _, op := range []string{"delete", "resize"} {
		for _, scenario := range []string{"replacement", "unknown-mode", "wrong-fs", "duplicate", "absent", "unconfirmed"} {
			t.Run(op+"/"+scenario, func(t *testing.T) {
				m := newCephModel()
				p := cephFSCloneFixture(t, m)
				req := cephFSCloneRequest(t, nil)
				meta, err := DecodeSharedVolumeID(req.SourceVolumeID)
				require.NoError(t, err)
				const get = "fs subvolume getpath cephfs-prod src --group_name csi"
				switch scenario {
				case "replacement":
					m.hook(get, func(context.Context) ([]byte, error, bool) { return []byte("/volumes/csi/src/new-id"), nil, true })
				case "unknown-mode":
					meta.Mode = "other"
				case "wrong-fs":
					meta.FSName = "foreign"
				case "duplicate":
					m.poolReply = func(_ int, rows string) string { return rows + rows }
				case "absent":
					delete(m.subvolumes, "src")
				case "unconfirmed":
					m.hook(get, func(context.Context) ([]byte, error, bool) {
						return []byte("Error ENOENT: subvolume 'other' does not exist"), errCephENOENT, true
					})
				}
				id, err := EncodeSharedVolumeID(meta)
				require.NoError(t, err)
				if op == "delete" {
					err = p.DeleteSharedVolume(t.Context(), id, req.Secrets)
				} else {
					_, err = p.ExpandSharedVolume(t.Context(), id, 2<<20, req.Secrets)
				}
				if scenario == "absent" && op == "delete" {
					require.NoError(t, err)
				} else {
					require.Error(t, err)
				}
				require.Empty(t, m.mentioning("fs subvolume rm"))
				require.Empty(t, m.mentioning("fs subvolume resize"))
				if scenario == "replacement" || scenario == "absent" || scenario == "unconfirmed" {
					require.Equal(t, 1, m.count(get))
				}
			})
		}
	}
}

func TestCephFSBackingNameExclusion(t *testing.T) {
	m := newCephModel()
	p := cephFSCloneFixture(t, m)
	req := cephFSCloneRequest(t, nil)
	name := sanitizeSubvolumeName(req.Name)
	m.subvolumes[name] = 1 << 30
	id, err := EncodeSharedVolumeID(SharedVolumeMetadata{DatastoreID: 300, Mode: SharedVolumeModeDynamic, FSName: "cephfs-prod", SubvolumeGroup: "csi", SubvolumeName: name, Subpath: "/volumes/csi/" + name})
	require.NoError(t, err)
	entered, release := make(chan struct{}), make(chan struct{})
	m.hook("fs subvolume rm cephfs-prod "+name+" --group_name csi", func(ctx context.Context) ([]byte, error, bool) {
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil, nil, true
	})
	done := make(chan error, 1)
	go func() { done <- p.DeleteSharedVolume(t.Context(), id, req.Secrets) }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("delete did not reach rm: %v", err)
	}
	_, createErr := p.CreateSharedVolume(t.Context(), SharedVolumeRequest{Name: req.Name, Selection: req.Selection, Secrets: req.Secrets})
	_, resizeErr := p.ExpandSharedVolume(t.Context(), id, 2<<20, req.Secrets)
	_, cloneErr := p.CloneSharedVolume(t.Context(), req)
	close(release)
	require.NoError(t, <-done)
	for _, err := range []error{createErr, resizeErr, cloneErr} {
		require.Equal(t, codes.Aborted, status.Code(err))
	}
	require.Empty(t, m.mentioning("fs subvolume resize"))
	require.Empty(t, m.mentioning("fs subvolume snapshot clone"))
}
