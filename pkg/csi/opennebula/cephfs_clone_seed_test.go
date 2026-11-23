package opennebula

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	utilexec "k8s.io/utils/exec"
)

const cephFSCloneDatastoreXML = `<DATASTORE><ID>%d</ID><NAME>cephfs-%d</NAME><TYPE>2</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>shared</TM_MAD><STATE>0</STATE><FREE_MB>100000</FREE_MB><TOTAL_MB>200000</TOTAL_MB><TEMPLATE><TYPE>FILE_DS</TYPE><SPARKAI_CSI_SHARE_BACKEND>cephfs</SPARKAI_CSI_SHARE_BACKEND><SPARKAI_CSI_CEPHFS_FS_NAME>cephfs-prod</SPARKAI_CSI_CEPHFS_FS_NAME><SPARKAI_CSI_CEPHFS_ROOT_PATH>/kubernetes</SPARKAI_CSI_CEPHFS_ROOT_PATH><SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP>csi</SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP><CEPH_HOST>mon1,mon2</CEPH_HOST></TEMPLATE></DATASTORE>`

// Exact Ceph command tuples, written out independently of the production
// name sanitizers: source fs/subvolume/group come from the fixture volume ID.
const (
	seedInfo   = "--format json fs subvolume snapshot info cephfs-prod src one-csi-snap-pvc-clone-seed --group_name csi"
	seedCreate = "fs subvolume snapshot create cephfs-prod src one-csi-snap-pvc-clone-seed --group_name csi"
	seedRemove = "fs subvolume snapshot rm cephfs-prod src one-csi-snap-pvc-clone-seed --group_name csi --force"
	cloneStart = "fs subvolume snapshot clone cephfs-prod src one-csi-snap-pvc-clone-seed one-csi-pvc-clone --group_name csi --target_group_name csi"
	cloneState = "--format json fs clone status cephfs-prod one-csi-pvc-clone --group_name csi"
	userRemove = "fs subvolume snapshot rm cephfs-prod src user-snap --group_name csi --force"
)

var errCephENOENT = errors.New("exit status 2")

// cephModel is a small stateful model of the Ceph volumes module.
type cephModel struct {
	mu          sync.Mutex
	commands    []string
	seedPresent bool
	// cloneStates are returned by successive clone status reads; the last
	// one repeats. Empty means the target clone does not exist.
	cloneStates []string
	// hooks run before the model answers a command; a non-nil result wins.
	hooks map[string]func(context.Context) ([]byte, error, bool)
}

func (m *cephModel) Command(cmd string, args ...string) utilexec.Cmd {
	return m.CommandContext(context.Background(), cmd, args...)
}

func (m *cephModel) CommandContext(ctx context.Context, _ string, args ...string) utilexec.Cmd {
	for i, arg := range args {
		if arg == "--keyfile" && i+2 <= len(args) {
			args = args[i+2:]
			break
		}
	}
	command := strings.Join(args, " ")
	m.mu.Lock()
	m.commands = append(m.commands, command)
	hook := m.hooks[command]
	m.mu.Unlock()
	if hook != nil {
		if output, err, handled := hook(ctx); handled {
			return &captureCmd{output: output, err: err}
		}
	}
	output, err := m.answer(command)
	return &captureCmd{output: output, err: err}
}

func (m *cephModel) answer(command string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch command {
	case seedInfo:
		if !m.seedPresent {
			return []byte("Error ENOENT: snapshot does not exist"), errCephENOENT
		}
		return []byte(`{"created_at":"2026-11-23 00:00:00.000000"}`), nil
	case seedCreate:
		// Ceph treats creating an existing snapshot as a successful no-op.
		m.seedPresent = true
		return nil, nil
	case seedRemove:
		m.seedPresent = false
		return nil, nil
	case cloneStart:
		if len(m.cloneStates) == 0 {
			m.cloneStates = []string{"complete"}
		}
		return nil, nil
	case cloneState:
		if len(m.cloneStates) == 0 {
			return []byte("Error ENOENT: subvolume does not exist"), errCephENOENT
		}
		state := m.cloneStates[0]
		if len(m.cloneStates) > 1 {
			m.cloneStates = m.cloneStates[1:]
		}
		return []byte(fmt.Sprintf(`{"status":{"state":%q}}`, state)), nil
	}
	switch {
	case strings.HasPrefix(command, "fs subvolume getpath"):
		return []byte("/volumes/csi/one-csi-pvc-clone\n"), nil
	case strings.HasPrefix(command, "--format json fs subvolume info"):
		return []byte(`{"bytes_quota": 0}`), nil
	}
	return nil, nil
}

func (m *cephModel) LookPath(file string) (string, error) { return file, nil }

func (m *cephModel) count(command string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, issued := range m.commands {
		if issued == command {
			n++
		}
	}
	return n
}

func (m *cephModel) index(command string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, issued := range m.commands {
		if issued == command {
			return i
		}
	}
	return -1
}

func (m *cephModel) hook(command string, fn func(context.Context) ([]byte, error, bool)) {
	if m.hooks == nil {
		m.hooks = map[string]func(context.Context) ([]byte, error, bool){}
	}
	m.hooks[command] = fn
}

func cephFSCloneFixture(t *testing.T, model *cephModel) *CephFSVolumeProvider {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var call struct {
			Method string `xml:"methodName"`
		}
		raw, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.NoError(t, xml.NewDecoder(bytes.NewReader(raw)).Decode(&call))
		ok, body := 0, "unexpected "+call.Method
		if call.Method == "one.datastorepool.info" {
			ok, body = 1, "<DATASTORE_POOL>"+fmt.Sprintf(cephFSCloneDatastoreXML, 300, 300)+"</DATASTORE_POOL>"
		}
		var escaped strings.Builder
		require.NoError(t, xml.EscapeText(&escaped, []byte(body)))
		w.Header().Set("Content-Type", "text/xml")
		_, err = fmt.Fprintf(w, `<?xml version="1.0"?><methodResponse><params><param><value><array><data><value><boolean>%d</boolean></value><value><string>%s</string></value><value><int>0</int></value></data></array></value></param></params></methodResponse>`, ok, escaped.String())
		require.NoError(t, err)
	}))
	t.Cleanup(server.Close)
	p, err := NewCephFSVolumeProvider(NewClient(OpenNebulaConfig{Endpoint: server.URL, Credentials: "fixture:fixture"}), model)
	require.NoError(t, err)
	return p
}

func cephFSSourceVolumeID(t *testing.T) string {
	t.Helper()
	id, err := EncodeSharedVolumeID(SharedVolumeMetadata{
		DatastoreID: 300, Mode: SharedVolumeModeDynamic, FSName: "cephfs-prod", SubvolumeGroup: "csi",
		Subpath: "/volumes/csi/src", Backend: sharedBackendCephFS, SubvolumeName: "src",
	})
	require.NoError(t, err)
	return id
}

func cephFSCloneRequest(t *testing.T, authorize func(context.Context, int) error) SharedVolumeCloneRequest {
	return SharedVolumeCloneRequest{
		Name:           "pvc-clone",
		SourceVolumeID: cephFSSourceVolumeID(t),
		Secrets:        map[string]string{cephProvisionerSecretAdminIDKey: "admin", cephProvisionerSecretAdminKeyKey: "key"},
		Selection: DatastoreSelectionConfig{
			Authorize:    authorize,
			Identifiers:  []string{"300"},
			Policy:       DatastoreSelectionPolicyOrdered,
			AllowedTypes: []string{"cephfs"},
		},
	}
}

// lateDenial allows the pre-seed admission and denies the recheck.
func lateDenial(denied error, calls *int) func(context.Context, int) error {
	return func(context.Context, int) error {
		*calls++
		if *calls > 1 {
			return denied
		}
		return nil
	}
}

func TestCephFSCloneDeniedTargetNeverSeedsSource(t *testing.T) {
	model := &cephModel{}
	p := cephFSCloneFixture(t, model)
	denied := errors.New("inventory authority rejected datastore 300")
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, func(context.Context, int) error { return denied }))
	require.ErrorIs(t, err, denied)
	require.Empty(t, model.commands, "a denied clone must not touch the backend")
}

func TestCephFSCloneLateDenialRemovesOwnedSeed(t *testing.T) {
	model := &cephModel{}
	p := cephFSCloneFixture(t, model)
	denied := errors.New("datastore 300 entered maintenance")
	calls := 0
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, lateDenial(denied, &calls)))
	require.ErrorIs(t, err, denied)
	require.Equal(t, 2, calls, "admission must be checked before seeding and rechecked before cloning")
	require.Equal(t, 1, model.count(seedCreate))
	require.Zero(t, model.count(cloneStart))
	require.Equal(t, 1, model.count(seedRemove))
	require.False(t, model.seedPresent)
}

func TestCephFSCloneCancelledBeforeCloneRemovesOwnedSeed(t *testing.T) {
	model := &cephModel{}
	p := cephFSCloneFixture(t, model)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	_, err := p.CloneSharedVolume(ctx, cephFSCloneRequest(t, func(ctx context.Context, _ int) error {
		calls++
		if calls > 1 {
			cancel()
			return ctx.Err()
		}
		return nil
	}))
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, model.count(cloneStart))
	require.Equal(t, 1, model.count(seedRemove), "owned seed must be removed after caller cancellation")
	require.False(t, model.seedPresent)
}

func TestCephFSCloneCancelledSeedCreateThatLandedIsRemoved(t *testing.T) {
	model := &cephModel{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	model.hook(seedCreate, func(context.Context) ([]byte, error, bool) {
		model.mu.Lock()
		model.seedPresent = true // Ceph applied the create
		model.mu.Unlock()
		cancel() // but the caller went away before the acknowledgement
		return nil, nil, true
	})
	p := cephFSCloneFixture(t, model)
	_, err := p.CloneSharedVolume(ctx, cephFSCloneRequest(t, nil))
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, model.count(cloneStart))
	require.Equal(t, 1, model.count(seedRemove))
	require.False(t, model.seedPresent)
}

func TestCephFSCloneRejectedRequestRemovesOwnedSeed(t *testing.T) {
	model := &cephModel{}
	model.hook(cloneStart, func(context.Context) ([]byte, error, bool) {
		return []byte("Error EINVAL: invalid target group"), errors.New("exit status 22"), true
	})
	p := cephFSCloneFixture(t, model)
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, nil))
	require.Error(t, err)
	require.Equal(t, 1, model.count(cloneState), "a rejected clone request is read back before releasing the seed")
	require.Equal(t, 1, model.count(seedRemove))
}

func TestCephFSCloneCancelledAfterCompletionRemovesSeed(t *testing.T) {
	model := &cephModel{cloneStates: []string{"in-progress", "complete"}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := true
	model.hook(cloneState, func(context.Context) ([]byte, error, bool) {
		if first {
			first = false
			cancel() // caller leaves while the clone finishes
		}
		return nil, nil, false
	})
	p := cephFSCloneFixture(t, model)
	_, err := p.CloneSharedVolume(ctx, cephFSCloneRequest(t, nil))
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 2, model.count(cloneState), "interrupted polling is read back once")
	require.Equal(t, 1, model.count(seedRemove))
}

func TestCephFSCloneInProgressKeepsSeed(t *testing.T) {
	t.Run("caller cancellation", func(t *testing.T) {
		model := &cephModel{cloneStates: []string{"in-progress"}}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		model.hook(cloneState, func(context.Context) ([]byte, error, bool) {
			cancel()
			return nil, nil, false
		})
		p := cephFSCloneFixture(t, model)
		_, err := p.CloneSharedVolume(ctx, cephFSCloneRequest(t, nil))
		require.ErrorIs(t, err, context.Canceled)
		require.Contains(t, err.Error(), "one-csi-snap-pvc-clone-seed")
		require.Contains(t, err.Error(), "retained")
		require.Zero(t, model.count(seedRemove), "a seed still read by an in-progress clone must be kept")
		require.True(t, model.seedPresent)
	})
	t.Run("unrecognised clone state", func(t *testing.T) {
		model := &cephModel{cloneStates: []string{"snapshot-retained"}}
		p := cephFSCloneFixture(t, model)
		_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, nil))
		require.Error(t, err)
		require.True(t, IsDatastoreConfigError(err), "error classification is preserved")
		require.Contains(t, err.Error(), "retained")
		require.Zero(t, model.count(seedRemove))
	})
	t.Run("interrupted request with absent readback", func(t *testing.T) {
		model := &cephModel{}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		model.hook(cloneStart, func(context.Context) ([]byte, error, bool) {
			cancel()
			return nil, errors.New("interrupted"), true
		})
		p := cephFSCloneFixture(t, model)
		_, err := p.CloneSharedVolume(ctx, cephFSCloneRequest(t, nil))
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 1, model.count(cloneState))
		require.Zero(t, model.count(seedRemove), "an interrupted request may still be processed")
	})
}

func TestCephFSCloneTerminalFailureRemovesSeed(t *testing.T) {
	model := &cephModel{cloneStates: []string{"failed"}}
	p := cephFSCloneFixture(t, model)
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, nil))
	require.Error(t, err)
	require.True(t, IsDatastoreConfigError(err))
	require.Equal(t, 1, model.count(seedRemove))
}

func TestCephFSCloneSuccessRemovesSeedAfterCompletion(t *testing.T) {
	model := &cephModel{}
	p := cephFSCloneFixture(t, model)
	authorized := 0
	result, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, func(context.Context, int) error {
		authorized++
		return nil
	}))
	require.NoError(t, err)
	require.Equal(t, 300, result.Datastore.ID)
	require.Equal(t, 2, authorized)
	require.Equal(t, 1, model.count(seedRemove))
	require.Less(t, model.index(seedInfo), model.index(seedCreate))
	require.Less(t, model.index(seedCreate), model.index(cloneStart))
	require.Less(t, model.index(cloneStart), model.index(seedRemove))
	require.False(t, model.seedPresent)
}

func TestCephFSCloneReportsUnresolvedSeedCleanup(t *testing.T) {
	model := &cephModel{}
	model.hook(seedRemove, func(context.Context) ([]byte, error, bool) {
		return []byte("Error EPERM"), errors.New("exit status 1"), true
	})
	p := cephFSCloneFixture(t, model)
	denied := errors.New("late denial")
	calls := 0
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, lateDenial(denied, &calls)))
	require.ErrorIs(t, err, denied)
	require.Contains(t, err.Error(), "one-csi-snap-pvc-clone-seed")
	require.Contains(t, err.Error(), "cleanup failed")
	require.Equal(t, 1, model.count(seedRemove))
}

func TestCephFSClonePreexistingSnapshotSurvivesLateDenial(t *testing.T) {
	// Ceph's create is a successful no-op on an existing snapshot, so a
	// same-named snapshot this attempt did not create must not be removed.
	model := &cephModel{seedPresent: true}
	p := cephFSCloneFixture(t, model)
	denied := errors.New("late denial")
	calls := 0
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, lateDenial(denied, &calls)))
	require.ErrorIs(t, err, denied)
	require.Contains(t, err.Error(), "retained")
	require.Zero(t, model.count(seedRemove))
	require.True(t, model.seedPresent)
}

func TestCephFSCloneRetryReleasesAdoptedSeedAfterCompletion(t *testing.T) {
	// An earlier attempt left its seed for an in-progress clone; the ordinary
	// retry resumes that clone and releases the seed once it completes.
	model := &cephModel{seedPresent: true, cloneStates: []string{"in-progress", "complete"}}
	p := cephFSCloneFixture(t, model)
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, nil))
	require.NoError(t, err)
	require.Equal(t, 1, model.count(seedRemove))
}

func TestCephFSSnapshotRestoreNeverRemovesUserSnapshot(t *testing.T) {
	model := &cephModel{}
	model.hook("fs subvolume snapshot clone cephfs-prod src user-snap one-csi-pvc-clone --group_name csi --target_group_name csi", func(context.Context) ([]byte, error, bool) {
		model.mu.Lock()
		model.cloneStates = []string{"failed"}
		model.mu.Unlock()
		return nil, nil, true
	})
	p := cephFSCloneFixture(t, model)
	snapshotID, err := EncodeSharedVolumeSnapshotID(SharedVolumeSnapshotMetadata{
		DatastoreID: 300, Backend: sharedSnapshotBackendCephFS, FSName: "cephfs-prod", SubvolumeGroup: "csi",
		SubvolumeName: "src", SnapshotName: "user-snap", SourceVolumeID: cephFSSourceVolumeID(t),
	})
	require.NoError(t, err)
	authorized := 0
	req := cephFSCloneRequest(t, func(context.Context, int) error {
		authorized++
		return nil
	})
	req.SourceVolumeID = ""
	req.SourceSnapshotID = snapshotID
	_, err = p.CloneSharedVolume(context.Background(), req)
	require.Error(t, err)
	require.Equal(t, 1, authorized, "restores take no seed and keep the single pre-dispatch admission")
	require.Zero(t, model.count(seedInfo))
	require.Zero(t, model.count(seedCreate))
	require.Zero(t, model.count(userRemove))
	require.Zero(t, model.count(seedRemove))
}

func TestCephFSCloneSeedCreateCommandDeadlineIsReadBack(t *testing.T) {
	// The Ceph command's own deadline expires after the create landed while
	// the caller's context is still live.
	model := &cephModel{}
	model.hook(seedCreate, func(context.Context) ([]byte, error, bool) {
		model.mu.Lock()
		model.seedPresent = true
		model.mu.Unlock()
		return nil, context.DeadlineExceeded, true
	})
	p := cephFSCloneFixture(t, model)
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, nil))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Zero(t, model.count(cloneStart))
	require.Equal(t, 1, model.count(seedRemove))
	require.False(t, model.seedPresent)
}

func TestCephFSCloneInterruptedSeedCreateWithAbsentReadbackIsReported(t *testing.T) {
	// The create may still land after an absent readback; nothing is removed
	// and the seed identity is reported as unresolved.
	model := &cephModel{}
	model.hook(seedCreate, func(context.Context) ([]byte, error, bool) {
		return nil, context.DeadlineExceeded, true
	})
	p := cephFSCloneFixture(t, model)
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, nil))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Contains(t, err.Error(), "one-csi-snap-pvc-clone-seed")
	require.Contains(t, err.Error(), "outcome is unknown")
	require.Zero(t, model.count(cloneStart))
	require.Zero(t, model.count(seedRemove))
}

func TestCephFSCloneRechecksAdmissionBeforeResize(t *testing.T) {
	model := &cephModel{}
	p := cephFSCloneFixture(t, model)
	denied := errors.New("datastore 300 entered maintenance during the clone")
	calls := 0
	req := cephFSCloneRequest(t, func(context.Context, int) error {
		calls++
		if calls > 2 {
			return denied
		}
		return nil
	})
	req.SizeBytes = 256 * 1024 * 1024
	_, err := p.CloneSharedVolume(context.Background(), req)
	require.ErrorIs(t, err, denied)
	require.Equal(t, 3, calls)
	require.Equal(t, 1, model.count(cloneStart))
	for _, command := range model.commands {
		require.NotContains(t, command, "fs subvolume resize", "a held datastore must not be resized")
	}
	require.Equal(t, 1, model.count(seedRemove), "the completed clone no longer needs the seed")
}

func TestCephFSStaticRegistrationHonoursHold(t *testing.T) {
	// Static registration does not mutate Ceph, but it must not hand out a
	// handle for a held datastore that the numeric filter would refuse.
	model := &cephModel{}
	p := cephFSCloneFixture(t, model)
	denied := errors.New("inventory authority rejected datastore 300")
	_, err := p.CreateSharedVolume(context.Background(), SharedVolumeRequest{
		Name:       "pvc-static",
		Parameters: map[string]string{sharedFilesystemPathParam: "/kubernetes/static"},
		Secrets:    map[string]string{cephProvisionerSecretAdminIDKey: "admin", cephProvisionerSecretAdminKeyKey: "key"},
		Selection: DatastoreSelectionConfig{
			Authorize:    func(context.Context, int) error { return denied },
			Identifiers:  []string{"300"},
			AllowedTypes: []string{"cephfs"},
		},
	})
	require.ErrorIs(t, err, denied)
	require.Empty(t, model.commands)
}
