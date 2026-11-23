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

// cephScript answers ceph subcommands (everything after --keyfile <path>).
type cephScript func(ctx context.Context, command string) ([]byte, error)

type scriptedCephExec struct {
	mu       sync.Mutex
	script   cephScript
	commands []string
}

func (e *scriptedCephExec) Command(cmd string, args ...string) utilexec.Cmd {
	return e.CommandContext(context.Background(), cmd, args...)
}

func (e *scriptedCephExec) CommandContext(ctx context.Context, _ string, args ...string) utilexec.Cmd {
	for i, arg := range args {
		if arg == "--keyfile" && i+2 <= len(args) {
			args = args[i+2:]
			break
		}
	}
	command := strings.Join(args, " ")
	e.mu.Lock()
	e.commands = append(e.commands, command)
	e.mu.Unlock()
	output, err := e.script(ctx, command)
	return &captureCmd{output: output, err: err}
}

func (e *scriptedCephExec) LookPath(file string) (string, error) { return file, nil }

func (e *scriptedCephExec) issued(prefix string) []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []string
	for _, command := range e.commands {
		if strings.HasPrefix(command, prefix) {
			out = append(out, command)
		}
	}
	return out
}

func cephFSCloneFixture(t *testing.T, script cephScript) (*CephFSVolumeProvider, *scriptedCephExec) {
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
	exec := &scriptedCephExec{script: script}
	p, err := NewCephFSVolumeProvider(NewClient(OpenNebulaConfig{Endpoint: server.URL, Credentials: "fixture:fixture"}), exec)
	require.NoError(t, err)
	return p, exec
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
		SizeBytes:      0,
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

var (
	seedName   = sanitizeCephFSSnapshotName("pvc-clone-seed")
	targetName = sanitizeSubvolumeName("pvc-clone")
	seedCreate = "fs subvolume snapshot create cephfs-prod src " + seedName
	seedRemove = "fs subvolume snapshot rm cephfs-prod src " + seedName
	cloneStart = "fs subvolume snapshot clone cephfs-prod src " + seedName + " " + targetName
	cloneState = "--format json fs clone status cephfs-prod " + targetName
)

// cephCloneScript simulates a healthy Ceph cluster with an overridable clone state.
func cephCloneScript(cloneStatus func(context.Context) ([]byte, error)) cephScript {
	return func(ctx context.Context, command string) ([]byte, error) {
		switch {
		case strings.HasPrefix(command, cloneState):
			return cloneStatus(ctx)
		case strings.HasPrefix(command, "fs subvolume getpath"):
			return []byte("/volumes/csi/pvc-clone\n"), nil
		case strings.HasPrefix(command, "--format json fs subvolume info"):
			return []byte(`{"bytes_quota": 0}`), nil
		default:
			return nil, nil
		}
	}
}

func completeClone(context.Context) ([]byte, error) {
	return []byte(`{"status":{"state":"complete"}}`), nil
}

func TestCephFSCloneDeniedTargetNeverSeedsSource(t *testing.T) {
	p, exec := cephFSCloneFixture(t, cephCloneScript(completeClone))
	denied := errors.New("inventory authority rejected datastore 300")
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, func(context.Context, int) error { return denied }))
	require.ErrorIs(t, err, denied)
	require.Empty(t, exec.commands, "a denied clone must not touch the backend")
}

func TestCephFSCloneLateDenialRemovesOwnedSeed(t *testing.T) {
	p, exec := cephFSCloneFixture(t, cephCloneScript(completeClone))
	denied := errors.New("datastore 300 entered maintenance")
	calls := 0
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, func(context.Context, int) error {
		calls++
		if calls > 1 {
			return denied
		}
		return nil
	}))
	require.ErrorIs(t, err, denied)
	require.Equal(t, 2, calls, "admission must be checked before seeding and rechecked before cloning")
	require.Len(t, exec.issued(seedCreate), 1)
	require.Empty(t, exec.issued(cloneStart))
	require.Len(t, exec.issued(seedRemove), 1)
}

func TestCephFSCloneCancelledBeforeCloneRemovesOwnedSeed(t *testing.T) {
	p, exec := cephFSCloneFixture(t, cephCloneScript(completeClone))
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
	require.Empty(t, exec.issued(cloneStart))
	require.Len(t, exec.issued(seedRemove), 1, "owned seed must be removed after caller cancellation")
}

func TestCephFSCloneCancelledRequestWithoutCloneRemovesOwnedSeed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p, exec := cephFSCloneFixture(t, func(_ context.Context, command string) ([]byte, error) {
		switch {
		case strings.HasPrefix(command, cloneStart):
			cancel()
			return nil, errors.New("interrupted")
		case strings.HasPrefix(command, cloneState):
			return []byte("Error ENOENT: subvolume does not exist"), errors.New("exit status 2")
		}
		return nil, nil
	})
	_, err := p.CloneSharedVolume(ctx, cephFSCloneRequest(t, nil))
	require.ErrorIs(t, err, context.Canceled)
	require.Len(t, exec.issued(cloneState), 1, "an interrupted clone request is probed before releasing the seed")
	require.Len(t, exec.issued(seedRemove), 1)
}

func TestCephFSCloneInProgressKeepsSeed(t *testing.T) {
	t.Run("caller cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		p, exec := cephFSCloneFixture(t, cephCloneScript(func(context.Context) ([]byte, error) {
			cancel()
			return []byte(`{"status":{"state":"in-progress"}}`), nil
		}))
		_, err := p.CloneSharedVolume(ctx, cephFSCloneRequest(t, nil))
		require.ErrorIs(t, err, context.Canceled)
		require.Contains(t, err.Error(), "retained")
		require.Empty(t, exec.issued(seedRemove), "a seed still read by an in-progress clone must be kept")
	})
	t.Run("unrecognised clone state", func(t *testing.T) {
		p, exec := cephFSCloneFixture(t, cephCloneScript(func(context.Context) ([]byte, error) {
			return []byte(`{"status":{"state":"snapshot-retained"}}`), nil
		}))
		_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, nil))
		require.Error(t, err)
		require.True(t, IsDatastoreConfigError(err), "error classification is preserved")
		require.Contains(t, err.Error(), "retained")
		require.Empty(t, exec.issued(seedRemove))
	})
	t.Run("interrupted request with unknown clone", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		p, exec := cephFSCloneFixture(t, func(_ context.Context, command string) ([]byte, error) {
			switch {
			case strings.HasPrefix(command, cloneStart):
				cancel()
				return nil, errors.New("interrupted")
			case strings.HasPrefix(command, cloneState):
				return []byte(`{"status":{"state":"pending"}}`), nil
			}
			return nil, nil
		})
		_, err := p.CloneSharedVolume(ctx, cephFSCloneRequest(t, nil))
		require.ErrorIs(t, err, context.Canceled)
		require.Empty(t, exec.issued(seedRemove))
	})
}

func TestCephFSCloneTerminalFailureRemovesSeed(t *testing.T) {
	p, exec := cephFSCloneFixture(t, cephCloneScript(func(context.Context) ([]byte, error) {
		return []byte(`{"status":{"state":"failed","failure":{"errno":"28","errstr":"no space"}}}`), nil
	}))
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, nil))
	require.Error(t, err)
	require.True(t, IsDatastoreConfigError(err))
	require.Len(t, exec.issued(seedRemove), 1)
}

func TestCephFSCloneSuccessRemovesSeedAfterCompletion(t *testing.T) {
	p, exec := cephFSCloneFixture(t, cephCloneScript(completeClone))
	authorized := 0
	result, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, func(context.Context, int) error {
		authorized++
		return nil
	}))
	require.NoError(t, err)
	require.Equal(t, 300, result.Datastore.ID)
	require.Equal(t, 2, authorized)
	require.Len(t, exec.issued(seedRemove), 1)
	order := strings.Join(exec.commands, "\n")
	require.Less(t, strings.Index(order, seedCreate), strings.Index(order, cloneStart))
	require.Less(t, strings.Index(order, cloneStart), strings.Index(order, seedRemove))
}

func TestCephFSCloneReportsUnresolvedSeedCleanup(t *testing.T) {
	p, exec := cephFSCloneFixture(t, func(_ context.Context, command string) ([]byte, error) {
		if strings.HasPrefix(command, seedRemove) {
			return []byte("Error EPERM"), errors.New("exit status 1")
		}
		return nil, nil
	})
	denied := errors.New("late denial")
	calls := 0
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, func(context.Context, int) error {
		calls++
		if calls > 1 {
			return denied
		}
		return nil
	}))
	require.ErrorIs(t, err, denied)
	require.Contains(t, err.Error(), seedName)
	require.Contains(t, err.Error(), "cleanup failed")
	require.Len(t, exec.issued(seedRemove), 1)
}

func TestCephFSClonePreexistingSeedIsNotRemovedWithoutCloneOutcome(t *testing.T) {
	p, exec := cephFSCloneFixture(t, func(_ context.Context, command string) ([]byte, error) {
		if strings.HasPrefix(command, seedCreate) {
			return []byte("Error EEXIST: snapshot already exists"), errors.New("exit status 17")
		}
		return nil, nil
	})
	denied := errors.New("late denial")
	calls := 0
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, func(context.Context, int) error {
		calls++
		if calls > 1 {
			return denied
		}
		return nil
	}))
	require.ErrorIs(t, err, denied)
	require.Contains(t, err.Error(), "retained")
	require.Empty(t, exec.issued(seedRemove), "a seed this attempt did not create may serve an earlier clone")
}

func TestCephFSSnapshotRestoreNeverRemovesUserSnapshot(t *testing.T) {
	p, exec := cephFSCloneFixture(t, cephCloneScript(func(context.Context) ([]byte, error) {
		return []byte(`{"status":{"state":"failed"}}`), nil
	}))
	snapshotID, err := EncodeSharedVolumeSnapshotID(SharedVolumeSnapshotMetadata{
		DatastoreID: 300, Backend: sharedSnapshotBackendCephFS, FSName: "cephfs-prod", SubvolumeGroup: "csi",
		SubvolumeName: "src", SnapshotName: "user-snap", SourceVolumeID: cephFSSourceVolumeID(t),
	})
	require.NoError(t, err)
	req := cephFSCloneRequest(t, nil)
	req.SourceVolumeID = ""
	req.SourceSnapshotID = snapshotID
	_, err = p.CloneSharedVolume(context.Background(), req)
	require.Error(t, err)
	require.Empty(t, exec.issued("fs subvolume snapshot create"))
	require.Empty(t, exec.issued("fs subvolume snapshot rm"))
}
