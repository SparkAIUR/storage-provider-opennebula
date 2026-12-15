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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	utilexec "k8s.io/utils/exec"
)

const cephFSCloneDatastoreXML = `<DATASTORE><ID>%d</ID><NAME>cephfs-%d</NAME><TYPE>2</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>shared</TM_MAD><STATE>0</STATE><FREE_MB>100000</FREE_MB><TOTAL_MB>200000</TOTAL_MB><TEMPLATE><TYPE>FILE_DS</TYPE><SPARKAI_CSI_SHARE_BACKEND>cephfs</SPARKAI_CSI_SHARE_BACKEND><SPARKAI_CSI_CEPHFS_FS_NAME>cephfs-prod</SPARKAI_CSI_CEPHFS_FS_NAME><SPARKAI_CSI_CEPHFS_ROOT_PATH>/kubernetes</SPARKAI_CSI_CEPHFS_ROOT_PATH><SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP>csi</SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP><CEPH_HOST>mon1,mon2</CEPH_HOST></TEMPLATE></DATASTORE>`

// reservedSeed is the worked seed name for the fixture's exact clone
// identity (filesystem cephfs-prod, source csi/src, target csi/one-csi-pvc-clone),
// fixed here as the namespace contract rather than derived from the helper.
const reservedSeed = "one-csi-seed-0f2ffe340af58b18333871a5703e8a2bde4b52cc"

// otherGroupSeed is the same clone into target group "other".
const otherGroupSeed = "one-csi-seed-98112bb3deeee0bf45d394733ef361c879b2c4d4"

// legacySeed is the pre-upgrade seed name, shared with user snapshots.
const legacySeed = "one-csi-snap-pvc-clone-seed"

// Exact Ceph command tuples for the fixture's source and target.
var (
	seedInfo   = "--format json fs subvolume snapshot info cephfs-prod src " + reservedSeed + " --group_name csi"
	seedCreate = "fs subvolume snapshot create cephfs-prod src " + reservedSeed + " --group_name csi"
	seedRemove = "fs subvolume snapshot rm cephfs-prod src " + reservedSeed + " --group_name csi --force"
	cloneStart = "fs subvolume snapshot clone cephfs-prod src " + reservedSeed + " one-csi-pvc-clone --group_name csi --target_group_name csi"
	cloneState = "--format json fs clone status cephfs-prod one-csi-pvc-clone --group_name csi"
)

var errCephENOENT = utilexec.CodeExitError{Err: errors.New("exit status 2"), Code: 2}

// cephTarget is the clone target subvolume as Ceph sees it.
type cephTarget struct {
	// states are returned by successive clone status reads; the last repeats.
	states []string
	// source is the snapshot the clone reads; Ceph reports it while the
	// clone is pending or in progress.
	source         string
	terminalSource bool
}

// cephModel is a small stateful model of the Ceph volumes module.
type cephModel struct {
	mu         sync.Mutex
	commands   []string
	snapshots  map[string]bool // snapshots on the source subvolume
	target     *cephTarget
	subvolumes map[string]int64
	// dispatched are the states a newly dispatched clone goes through.
	dispatched []string
	// hooks run before the model answers a command; handled results win.
	hooks map[string]func(context.Context) ([]byte, error, bool)
	// pool overrides the OpenNebula datastore pool rows.
	pool      string
	poolReply func(int, string) string
}

func newCephModel() *cephModel {
	return &cephModel{snapshots: map[string]bool{}, subvolumes: map[string]int64{"src": 1 << 30}}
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
	output, err := m.answer(args)
	return &captureCmd{output: output, err: err}
}

func (m *cephModel) answer(args []string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	command := strings.Join(args, " ")
	switch {
	case strings.HasPrefix(command, "--format json fs subvolume snapshot info cephfs-prod src "):
		if !m.snapshots[args[8]] {
			return fmt.Appendf(nil, "Error ENOENT: snapshot '%s' does not exist", args[8]), errCephENOENT
		}
		return []byte(`{"created_at":"2026-11-23 00:00:00.000000","bytes_quota":1073741824}`), nil
	case strings.HasPrefix(command, "fs subvolume snapshot create cephfs-prod src "):
		// Ceph treats creating an existing snapshot as a successful no-op.
		m.snapshots[args[6]] = true
		return nil, nil
	case strings.HasPrefix(command, "fs subvolume snapshot rm cephfs-prod src "):
		delete(m.snapshots, args[6])
		return nil, nil
	case strings.HasPrefix(command, "fs subvolume snapshot clone cephfs-prod src "):
		if m.target != nil {
			return []byte("Error EEXIST: subvolume already exists"), errors.New("exit status 17")
		}
		states := m.dispatched
		if len(states) == 0 {
			states = []string{"complete"}
		}
		m.target = &cephTarget{states: states, source: args[6]}
		return nil, nil
	case strings.HasPrefix(command, "--format json fs clone status cephfs-prod one-csi-pvc-clone --group_name "):
		if m.target == nil {
			return []byte("Error ENOENT: subvolume 'one-csi-pvc-clone' does not exist"), errCephENOENT
		}
		state := m.target.states[0]
		if len(m.target.states) > 1 {
			m.target.states = m.target.states[1:]
		}
		if (state == "pending" || state == "in-progress" || m.target.terminalSource) && m.target.source != "" {
			return []byte(fmt.Sprintf(`{"status":{"state":%q,"source":{"volume":"cephfs-prod","subvolume":"src","snapshot":%q,"group":"csi"}}}`, state, m.target.source)), nil
		}
		return []byte(fmt.Sprintf(`{"status":{"state":%q}}`, state)), nil
	case command == "--format json fs subvolume snapshot ls cephfs-prod src --group_name csi":
		names := make([]string, 0, len(m.snapshots))
		for name := range m.snapshots {
			names = append(names, fmt.Sprintf(`{"name":%q}`, name))
		}
		return []byte("[" + strings.Join(names, ",") + "]"), nil
	case strings.HasPrefix(command, "fs subvolume create "):
		var quota int64
		if args[len(args)-2] == "--size" {
			var err error
			quota, err = strconv.ParseInt(args[len(args)-1], 10, 64)
			if err != nil {
				return nil, err
			}
		}
		m.subvolumes[args[4]] = quota
		return nil, nil
	case strings.HasPrefix(command, "fs subvolume getpath"):
		if _, exists := m.subvolumes[args[4]]; m.target == nil && !exists {
			return fmt.Appendf(nil, "Error ENOENT: subvolume '%s' does not exist", args[4]), errCephENOENT
		}
		return []byte("/volumes/csi/" + args[4] + "\n"), nil
	case strings.HasPrefix(command, "fs subvolume resize cephfs-prod one-csi-pvc-clone "):
		requested, err := strconv.ParseInt(args[5], 10, 64)
		if err != nil {
			return nil, err
		}
		m.subvolumes[args[4]] = max(m.subvolumes[args[4]], 1<<30, requested)
		return nil, nil
	case strings.HasPrefix(command, "--format json fs subvolume info"):
		quota, set := m.subvolumes[args[6]]
		if !set && args[6] == "one-csi-pvc-clone" && m.target != nil {
			quota = 1 << 30
		}
		return []byte(fmt.Sprintf(`{"bytes_quota":%d}`, quota)), nil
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

func (m *cephModel) mentioning(fragment string) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for _, issued := range m.commands {
		if strings.Contains(issued, fragment) {
			out = append(out, issued)
		}
	}
	return out
}

func (m *cephModel) hook(command string, fn func(context.Context) ([]byte, error, bool)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.hooks == nil {
		m.hooks = map[string]func(context.Context) ([]byte, error, bool){}
	}
	m.hooks[command] = fn
}

func (m *cephModel) unhook(command string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.hooks, command)
}

func (m *cephModel) hasSnapshot(name string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.snapshots[name]
}

func cephFSCloneFixture(t *testing.T, model *cephModel) *CephFSVolumeProvider {
	t.Helper()
	var poolReads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var call struct {
			Method string `xml:"methodName"`
		}
		raw, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.NoError(t, xml.NewDecoder(bytes.NewReader(raw)).Decode(&call))
		ok, body := 0, "unexpected "+call.Method
		if call.Method == "one.datastorepool.info" {
			rows := fmt.Sprintf(cephFSCloneDatastoreXML, 300, 300)
			model.mu.Lock()
			if model.pool != "" {
				rows = model.pool
			}
			model.mu.Unlock()
			if model.poolReply != nil {
				rows = model.poolReply(int(poolReads.Add(1)), rows)
			}
			ok, body = 1, "<DATASTORE_POOL>"+rows+"</DATASTORE_POOL>"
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
	var authorizeDatastores func(context.Context, ...int) error
	if authorize != nil {
		authorizeDatastores = func(ctx context.Context, ids ...int) error {
			for _, id := range ids {
				if err := authorize(ctx, id); err != nil {
					return err
				}
			}
			return nil
		}
	}
	return SharedVolumeCloneRequest{
		Name:           "pvc-clone",
		SourceVolumeID: cephFSSourceVolumeID(t),
		Secrets:        map[string]string{cephProvisionerSecretAdminIDKey: "admin", cephProvisionerSecretAdminKeyKey: "key"},
		Selection: DatastoreSelectionConfig{
			Authorize:    authorizeDatastores,
			Identifiers:  []string{"300"},
			Policy:       DatastoreSelectionPolicyOrdered,
			AllowedTypes: []string{"cephfs"},
		},
	}
}

// denyFrom allows authority checks before call n and denies from call n.
// A fresh volume clone checks before reading the target (1), at the
// seed-create boundary after the reads (2), after seeding (3) and before
// resizing (4).
func denyFrom(n int, denied error, calls *int) func(context.Context, int) error {
	return func(context.Context, int) error {
		*calls++
		if *calls >= n {
			return denied
		}
		return nil
	}
}

// lateDenial denies the recheck that follows seeding.
func lateDenial(denied error, calls *int) func(context.Context, int) error {
	return denyFrom(3, denied, calls)
}

func TestCephFSSeedNamespaceIsDisjointFromUserSnapshots(t *testing.T) {
	// User snapshots created through the provider, even with adversarial
	// names, never land in the reserved seed namespace.
	model := newCephModel()
	p := cephFSCloneFixture(t, model)
	for _, name := range []string{"snapshot-1", "pvc-clone-seed", reservedSeed, "one-csi-seed-x", strings.ToUpper(reservedSeed), " " + reservedSeed, strings.Repeat("s", 300)} {
		snapshot, err := p.CreateSharedSnapshot(context.Background(), cephFSSourceVolumeID(t), name, map[string]string{cephProvisionerSecretAdminIDKey: "admin", cephProvisionerSecretAdminKeyKey: "key"})
		require.NoError(t, err)
		identity, err := DecodeSharedVolumeSnapshotID(snapshot.SnapshotID)
		require.NoError(t, err)
		require.True(t, strings.HasPrefix(identity.SnapshotName, "one-csi-snap-"))
		require.True(t, model.hasSnapshot(identity.SnapshotName))
	}
	creates := model.mentioning("fs subvolume snapshot create cephfs-prod src ")
	require.Len(t, creates, 5)
	for _, create := range creates {
		require.NotContains(t, create, " one-csi-seed-", "user snapshot entered the seed namespace: %s", create)
		require.Contains(t, create, " one-csi-snap-")
	}
	// The clone itself seeds with the fixed worked identity.
	clone := newCephModel()
	_, err := cephFSCloneFixture(t, clone).CloneSharedVolume(context.Background(), cephFSCloneRequest(t, nil))
	require.NoError(t, err)
	require.Equal(t, 1, clone.count(seedCreate))
}

func TestCephFSSeedIdentityIncludesDestinationGroup(t *testing.T) {
	model := newCephModel()
	p := cephFSCloneFixture(t, model)
	req := cephFSCloneRequest(t, nil)
	req.Parameters = map[string]string{"sharedFilesystemSubvolumeGroup": "other"}
	_, _ = p.CloneSharedVolume(context.Background(), req)
	require.Len(t, model.mentioning("fs subvolume snapshot create cephfs-prod src "+otherGroupSeed), 1)
	require.Zero(t, model.count(seedCreate))
}

func TestCephFSCloneSourceFilesystemMustMatchDatastore(t *testing.T) {
	model := newCephModel()
	p := cephFSCloneFixture(t, model)
	id, err := EncodeSharedVolumeID(SharedVolumeMetadata{
		DatastoreID: 300, Mode: SharedVolumeModeDynamic, FSName: "cephfs-old", SubvolumeGroup: "csi",
		Subpath: "/volumes/csi/src", Backend: sharedBackendCephFS, SubvolumeName: "src",
	})
	require.NoError(t, err)
	req := cephFSCloneRequest(t, nil)
	req.SourceVolumeID = id
	_, err = p.CloneSharedVolume(context.Background(), req)
	require.ErrorIs(t, err, ErrCloneConflict)
	require.Empty(t, model.commands)
}

func TestCephFSCloneDeniedTargetNeverSeedsSource(t *testing.T) {
	model := newCephModel()
	p := cephFSCloneFixture(t, model)
	denied := errors.New("inventory authority rejected datastore 300")
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, func(context.Context, int) error { return denied }))
	require.ErrorIs(t, err, denied)
	require.Empty(t, model.commands, "a denied clone must not touch the backend")
}

func TestCephFSCloneLateDestinationDenialRemovesSeedOnAllowedSource(t *testing.T) {
	model := newCephModel()
	model.pool = fmt.Sprintf(cephFSCloneDatastoreXML, 300, 300) + fmt.Sprintf(cephFSCloneDatastoreXML, 301, 301)
	p := cephFSCloneFixture(t, model)
	denied := errors.New("destination datastore entered maintenance")
	destinationChecks := 0
	req := cephFSCloneRequest(t, func(_ context.Context, id int) error {
		if id == 301 {
			destinationChecks++
			if destinationChecks == 3 {
				return denied
			}
		}
		return nil
	})
	req.Selection.Identifiers = []string{"301"}
	_, err := p.CloneSharedVolume(context.Background(), req)
	require.ErrorIs(t, err, denied)
	require.Equal(t, 1, model.count(seedCreate))
	require.Zero(t, model.count(cloneStart))
	require.Equal(t, 1, model.count(seedRemove))
	require.False(t, model.hasSnapshot(reservedSeed))
}

func TestCephFSCloneSourceHoldBlocksSeedMutations(t *testing.T) {
	for _, holdBeforeSeed := range []bool{false, true} {
		t.Run(fmt.Sprintf("before-seed=%t", holdBeforeSeed), func(t *testing.T) {
			model := newCephModel()
			model.pool = fmt.Sprintf(cephFSCloneDatastoreXML, 300, 300) + fmt.Sprintf(cephFSCloneDatastoreXML, 301, 301)
			p := cephFSCloneFixture(t, model)
			held := holdBeforeSeed
			model.hook(cloneStart, func(context.Context) ([]byte, error, bool) {
				held = true
				return nil, nil, false
			})
			denied := errors.New("source datastore entered maintenance")
			req := cephFSCloneRequest(t, func(_ context.Context, id int) error {
				if id == 300 && held {
					return denied
				}
				return nil
			})
			req.Selection.Identifiers = []string{"301"}
			result, err := p.CloneSharedVolume(context.Background(), req)
			require.Zero(t, model.count(seedRemove))
			if holdBeforeSeed {
				require.ErrorIs(t, err, denied)
				require.Zero(t, model.count(seedCreate))
				require.Zero(t, model.count(cloneStart))
			} else {
				require.NoError(t, err)
				require.Equal(t, 301, result.Datastore.ID)
				require.Equal(t, 1, model.count(seedCreate))
				require.Equal(t, 1, model.count(cloneStart))
				require.True(t, model.hasSnapshot(reservedSeed))
			}
		})
	}
}

func TestCephFSCloneCancelledBeforeCloneRemovesOwnedSeed(t *testing.T) {
	model := newCephModel()
	p := cephFSCloneFixture(t, model)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	_, err := p.CloneSharedVolume(ctx, cephFSCloneRequest(t, func(ctx context.Context, _ int) error {
		calls++
		if calls > 2 {
			cancel()
			return ctx.Err()
		}
		return nil
	}))
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, model.count(cloneStart))
	require.Equal(t, 1, model.count(seedRemove), "owned seed must be removed after caller cancellation")
	require.False(t, model.hasSnapshot(reservedSeed))
}

func TestCephFSCloneInterruptedSeedCreateThatLandedIsRemoved(t *testing.T) {
	for name, interrupt := range map[string]func(cancel context.CancelFunc) error{
		"caller cancellation": func(cancel context.CancelFunc) error { cancel(); return nil },
		"command deadline":    func(context.CancelFunc) error { return context.DeadlineExceeded },
	} {
		t.Run(name, func(t *testing.T) {
			model := newCephModel()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			model.hook(seedCreate, func(context.Context) ([]byte, error, bool) {
				model.mu.Lock()
				model.snapshots[reservedSeed] = true // Ceph applied the create
				model.mu.Unlock()
				return nil, interrupt(cancel), true // but the acknowledgement was lost
			})
			p := cephFSCloneFixture(t, model)
			_, err := p.CloneSharedVolume(ctx, cephFSCloneRequest(t, nil))
			require.True(t, errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded), "got %v", err)
			require.Equal(t, 2, model.count(seedInfo), "the seed is probed before the create and read back after it")
			require.Zero(t, model.count(cloneStart))
			require.Equal(t, 1, model.count(seedRemove))
			require.False(t, model.hasSnapshot(reservedSeed))
		})
	}
}

func TestCephFSCloneInterruptedSeedCreateWithAbsentReadbackIsReported(t *testing.T) {
	// The create may still land after an absent readback; nothing is removed
	// and the seed identity is reported as unresolved.
	model := newCephModel()
	model.hook(seedCreate, func(context.Context) ([]byte, error, bool) {
		return nil, context.DeadlineExceeded, true
	})
	p := cephFSCloneFixture(t, model)
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, nil))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Contains(t, err.Error(), reservedSeed)
	require.Contains(t, err.Error(), "outcome is unknown")
	require.Zero(t, model.count(cloneStart))
	require.Zero(t, model.count(seedRemove))
}

func TestCephFSCloneRejectedRequestRemovesOwnedSeed(t *testing.T) {
	model := newCephModel()
	model.hook(cloneStart, func(context.Context) ([]byte, error, bool) {
		return []byte("Error EINVAL: invalid target group"), errors.New("exit status 22"), true
	})
	p := cephFSCloneFixture(t, model)
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, nil))
	require.Error(t, err)
	require.Equal(t, 1, model.count(seedRemove), "a clone Ceph rejected cannot read the seed")
	require.False(t, model.hasSnapshot(reservedSeed))
}

func TestCephFSCloneDoesNotTreatUnreadableResourcesAsAbsent(t *testing.T) {
	for _, read := range []string{cloneState, seedInfo, "cleanup probe"} {
		t.Run(read, func(t *testing.T) {
			model := newCephModel()
			failedRead := read
			if read == "cleanup probe" {
				failedRead = cloneState
				model.hook(cloneStart, func(context.Context) ([]byte, error, bool) {
					return []byte("Error EINVAL: invalid target group"), errors.New("exit status 22"), true
				})
			}
			model.hook(failedRead, func(context.Context) ([]byte, error, bool) {
				if read == "cleanup probe" && model.count(cloneStart) == 0 {
					return nil, nil, false
				}
				return []byte("Error EACCES: keyring not found"), errors.New("exit status 13"), true
			})
			p := cephFSCloneFixture(t, model)
			_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, nil))
			require.Error(t, err)
			if read == "cleanup probe" {
				require.True(t, model.hasSnapshot(reservedSeed))
			} else {
				require.ErrorContains(t, err, "keyring not found")
				require.Zero(t, model.count(seedCreate))
				require.Zero(t, model.count(cloneStart))
			}
			require.Zero(t, model.count(seedRemove))
		})
	}
}

func TestCephFSCloneCancelledAfterCompletionRemovesSeed(t *testing.T) {
	model := newCephModel()
	model.dispatched = []string{"in-progress", "complete"}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	model.hook(cloneStart, func(context.Context) ([]byte, error, bool) {
		model.hook(cloneState, func(context.Context) ([]byte, error, bool) {
			cancel() // caller leaves while the clone finishes
			model.unhook(cloneState)
			return nil, nil, false
		})
		return nil, nil, false
	})
	p := cephFSCloneFixture(t, model)
	_, err := p.CloneSharedVolume(ctx, cephFSCloneRequest(t, nil))
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, model.count(seedRemove), "the readback shows the clone complete")
	require.False(t, model.hasSnapshot(reservedSeed))
}

func TestCephFSCloneUnresolvedCloneKeepsSeed(t *testing.T) {
	t.Run("in progress at caller cancellation", func(t *testing.T) {
		model := newCephModel()
		model.dispatched = []string{"in-progress"}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		model.hook(cloneStart, func(context.Context) ([]byte, error, bool) {
			cancel()
			return nil, nil, false
		})
		p := cephFSCloneFixture(t, model)
		_, err := p.CloneSharedVolume(ctx, cephFSCloneRequest(t, nil))
		require.ErrorIs(t, err, context.Canceled)
		require.Contains(t, err.Error(), reservedSeed)
		require.Contains(t, err.Error(), "retained")
		require.Zero(t, model.count(seedRemove), "a seed still read by an in-progress clone must be kept")
		require.True(t, model.hasSnapshot(reservedSeed))
	})
	t.Run("unrecognised clone state", func(t *testing.T) {
		model := newCephModel()
		model.dispatched = []string{"snapshot-retained"}
		p := cephFSCloneFixture(t, model)
		_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, nil))
		require.Error(t, err)
		require.True(t, IsDatastoreConfigError(err), "error classification is preserved")
		require.Contains(t, err.Error(), "retained")
		require.Zero(t, model.count(seedRemove))
	})
	t.Run("interrupted request with absent readback", func(t *testing.T) {
		model := newCephModel()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		model.hook(cloneStart, func(context.Context) ([]byte, error, bool) {
			cancel()
			return nil, errors.New("interrupted"), true
		})
		p := cephFSCloneFixture(t, model)
		_, err := p.CloneSharedVolume(ctx, cephFSCloneRequest(t, nil))
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, model.count(seedRemove), "an interrupted request may still be processed")
	})
}

func TestCephFSCloneTerminalFailureRemovesSeed(t *testing.T) {
	model := newCephModel()
	model.dispatched = []string{"failed"}
	p := cephFSCloneFixture(t, model)
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, nil))
	require.Error(t, err)
	require.True(t, IsDatastoreConfigError(err))
	require.Equal(t, 1, model.count(seedRemove))
}

func TestCephFSCloneSuccessRemovesSeedAfterCompletion(t *testing.T) {
	model := newCephModel()
	terminalRead := false
	model.hook(cloneStart, func(context.Context) ([]byte, error, bool) {
		model.hook(cloneState, func(context.Context) ([]byte, error, bool) {
			output, err := model.answer(strings.Fields(cloneState))
			require.NoError(t, err)
			terminalRead = bytes.Contains(output, []byte(`"state":"complete"`))
			return output, err, true
		})
		return nil, nil, false
	})
	model.hook(seedRemove, func(context.Context) ([]byte, error, bool) {
		require.True(t, terminalRead, "the dispatched clone must report completion before snapshot removal")
		return nil, nil, false
	})
	p := cephFSCloneFixture(t, model)
	authorized := 0
	result, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, func(context.Context, int) error {
		authorized++
		return nil
	}))
	require.NoError(t, err)
	require.Equal(t, 300, result.Datastore.ID)
	require.Equal(t, 4, authorized)
	require.Equal(t, 1, model.count(seedRemove))
	require.Less(t, model.index(cloneState), model.index(seedCreate), "the target is inspected before seeding")
	require.Less(t, model.index(seedCreate), model.index(cloneStart))
	require.Less(t, model.index(cloneStart), model.index(seedRemove))
	require.False(t, model.hasSnapshot(reservedSeed))
	require.Empty(t, model.mentioning(legacySeed))
}

func TestCephFSCloneReportsUnresolvedSeedCleanup(t *testing.T) {
	model := newCephModel()
	model.hook(seedRemove, func(context.Context) ([]byte, error, bool) {
		return []byte("Error EAGAIN: snapshot has pending clones"), errors.New("exit status 11"), true
	})
	p := cephFSCloneFixture(t, model)
	model.hook(cloneStart, func(context.Context) ([]byte, error, bool) {
		return []byte("Error EINVAL: invalid target group"), errors.New("exit status 22"), true
	})
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, nil))
	require.Error(t, err)
	require.Contains(t, err.Error(), reservedSeed)
	require.Contains(t, err.Error(), "cleanup failed")
	require.Equal(t, 1, model.count(seedRemove))
}

func TestCephFSCloneLegacyCollidingUserSnapshotIsUntouched(t *testing.T) {
	// A user snapshot occupies the legacy seed name. New clones use the
	// reserved namespace and never read, adopt or remove it.
	for _, denied := range []bool{false, true} {
		t.Run(fmt.Sprintf("late-denial=%v", denied), func(t *testing.T) {
			model := newCephModel()
			model.snapshots[legacySeed] = true
			p := cephFSCloneFixture(t, model)
			var authorize func(context.Context, int) error
			calls := 0
			if denied {
				authorize = lateDenial(errors.New("late denial"), &calls)
			}
			_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, authorize))
			require.Equal(t, denied, err != nil)
			require.True(t, model.hasSnapshot(legacySeed))
			require.Empty(t, model.mentioning(legacySeed))
		})
	}
}

func TestCephFSCloneLegacyCloneCrossingUpgradeResumes(t *testing.T) {
	// A clone dispatched before upgrade from the legacy seed is still running.
	model := newCephModel()
	model.snapshots[legacySeed] = true
	model.target = &cephTarget{states: []string{"in-progress", "complete"}, source: legacySeed}
	p := cephFSCloneFixture(t, model)
	result, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, nil))
	require.NoError(t, err)
	require.True(t, result.Reused)
	require.Equal(t, 300, result.Datastore.ID)
	require.Zero(t, model.count(seedCreate), "no new seed is taken for a bound target")
	require.Empty(t, model.mentioning("fs subvolume snapshot clone"), "no new clone is dispatched")
	require.True(t, model.hasSnapshot(legacySeed), "the legacy seed is left in place")
	require.Empty(t, model.mentioning("snapshot rm cephfs-prod src "+legacySeed))
}

func TestCephFSCloneExistingTargetBoundElsewhereStops(t *testing.T) {
	model := newCephModel()
	model.snapshots["one-csi-snap-someone-else"] = true
	model.target = &cephTarget{states: []string{"in-progress"}, source: "one-csi-snap-someone-else"}
	p := cephFSCloneFixture(t, model)
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, nil))
	require.ErrorIs(t, err, ErrCloneConflict)
	require.ErrorIs(t, err, ErrCloneTargetCollision)
	require.Zero(t, model.count(seedCreate))
	require.Empty(t, model.mentioning("fs subvolume snapshot clone"))
	require.Empty(t, model.mentioning("snapshot rm"))
	require.True(t, model.hasSnapshot("one-csi-snap-someone-else"))
}

func TestCephFSCloneRetryAfterUnboundCompletionRetainsReservedSeed(t *testing.T) {
	model := newCephModel()
	model.snapshots[reservedSeed] = true
	model.target = &cephTarget{states: []string{"complete"}}
	p := cephFSCloneFixture(t, model)
	req := cephFSCloneRequest(t, nil)
	req.Selection.RequiredBytes = 1 << 29
	result, err := p.CloneSharedVolume(context.Background(), req)
	require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
	require.Nil(t, result)
	require.Zero(t, model.count(seedCreate))
	require.Empty(t, model.mentioning("fs subvolume snapshot clone"))
	require.Zero(t, model.count(seedRemove))
	require.True(t, model.hasSnapshot(reservedSeed))
	require.NotNil(t, model.target)
}

func TestCephFSCloneUnboundTerminalReadbackDoesNotReleaseSeed(t *testing.T) {
	for _, reply := range []string{"lost", "already exists"} {
		t.Run(reply, func(t *testing.T) {
			model := newCephModel()
			model.hook(cloneStart, func(context.Context) ([]byte, error, bool) {
				model.mu.Lock()
				model.target = &cephTarget{states: []string{"complete"}, source: "another-snapshot"}
				model.mu.Unlock()
				if reply == "lost" {
					return nil, context.DeadlineExceeded, true
				}
				return []byte("Error EEXIST: subvolume already exists"), errors.New("exit status 17"), true
			})
			p := cephFSCloneFixture(t, model)
			result, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, nil))
			require.Nil(t, result)
			if reply == "lost" {
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.ErrorContains(t, err, "not bound to this seed")
			} else {
				require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
			}
			require.Zero(t, model.count(seedRemove))
			require.True(t, model.hasSnapshot(reservedSeed))
			require.Equal(t, "another-snapshot", model.target.source)
		})
	}
}

func TestCephFSSnapshotRestoreRequiresProofOfCompletedSource(t *testing.T) {
	for _, scenario := range []string{"existing", "EEXIST", "acknowledged", "verified lineage"} {
		t.Run(scenario, func(t *testing.T) {
			model := newCephModel()
			p := cephFSCloneFixture(t, model)
			req := cephFSCloneRequest(t, nil)
			req.Selection.RequiredBytes = 1 << 29
			const source = "user-snap"
			snapshotID, err := EncodeSharedVolumeSnapshotID(SharedVolumeSnapshotMetadata{
				DatastoreID: 300, Backend: sharedSnapshotBackendCephFS, FSName: "cephfs-prod", SubvolumeGroup: "csi",
				SubvolumeName: "src", SnapshotName: source, SourceVolumeID: req.SourceVolumeID,
			})
			require.NoError(t, err)
			req.SourceVolumeID, req.SourceSnapshotID = "", snapshotID
			model.snapshots[source] = true
			other := &cephTarget{states: []string{"complete"}, source: "another-snapshot"}
			switch scenario {
			case "existing":
				model.target = other
			case "EEXIST":
				model.hook(strings.Replace(cloneStart, reservedSeed, source, 1), func(context.Context) ([]byte, error, bool) {
					model.target = other
					return []byte("Error EEXIST: subvolume 'one-csi-pvc-clone' exists"), errors.New("exit status 17"), true
				})
			case "verified lineage":
				model.target = &cephTarget{states: []string{"in-progress", "complete"}, source: source}
			}
			result, err := p.CloneSharedVolume(context.Background(), req)
			if scenario == "existing" || scenario == "EEXIST" {
				require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
				require.Nil(t, result)
				require.Same(t, other, model.target)
			} else {
				require.NoError(t, err)
				require.NotEmpty(t, result.VolumeID)
				require.Equal(t, scenario == "verified lineage", result.Reused)
			}
			require.True(t, model.hasSnapshot(source))
			require.Empty(t, model.mentioning("snapshot rm"))
			require.Empty(t, model.mentioning("subvolume resize"))
		})
	}
}

func TestCephFSCloneRetryResumesReservedSeedClone(t *testing.T) {
	model := newCephModel()
	model.snapshots[reservedSeed] = true
	model.target = &cephTarget{states: []string{"in-progress", "complete"}, source: reservedSeed}
	p := cephFSCloneFixture(t, model)
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, nil))
	require.NoError(t, err)
	require.Zero(t, model.count(seedCreate))
	require.Equal(t, 1, model.count(seedRemove))
}

func TestCephFSCloneRejectsDifferentSnapshotAfterAcknowledgement(t *testing.T) {
	model := newCephModel()
	model.hook(cloneStart, func(context.Context) ([]byte, error, bool) {
		model.target = &cephTarget{states: []string{"complete"}, source: legacySeed, terminalSource: true}
		return nil, nil, true
	})
	p := cephFSCloneFixture(t, model)
	req := cephFSCloneRequest(t, nil)
	req.Selection.RequiredBytes = 1 << 29
	result, err := p.CloneSharedVolume(context.Background(), req)
	require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
	require.Nil(t, result)
	require.Equal(t, legacySeed, model.target.source)
	require.True(t, model.hasSnapshot(reservedSeed))
	require.Zero(t, model.count(seedRemove))
}

func TestCephFSCloneRechecksAdmissionBeforeResize(t *testing.T) {
	model := newCephModel()
	p := cephFSCloneFixture(t, model)
	denied := errors.New("datastore 300 entered maintenance during the clone")
	calls := 0
	req := cephFSCloneRequest(t, func(context.Context, int) error {
		calls++
		if calls > 3 {
			return denied
		}
		return nil
	})
	req.SizeBytes = 2 << 30
	_, err := p.CloneSharedVolume(context.Background(), req)
	require.ErrorIs(t, err, denied)
	require.Equal(t, 5, calls)
	require.Equal(t, 1, model.count(cloneStart))
	require.Empty(t, model.mentioning("fs subvolume resize"), "a held datastore must not be resized")
	require.Zero(t, model.count(seedRemove), "the source datastore is held")
	require.True(t, model.hasSnapshot(reservedSeed))
}

func TestCephFSCloneHoldDuringFinalStatusBlocksResize(t *testing.T) {
	const quotaRead = "--format json fs subvolume info cephfs-prod one-csi-pvc-clone --group_name csi"
	for _, operation := range []string{"clone", "restore"} {
		for _, target := range []string{"fresh", "existing", "EEXIST"} {
			t.Run(operation+"/"+target, func(t *testing.T) {
				model := newCephModel()
				denied := errors.New("datastore 300 entered maintenance during clone status")
				held := false
				req := cephFSCloneRequest(t, func(context.Context, int) error {
					if held {
						return denied
					}
					return nil
				})
				req.SizeBytes, req.Selection.RequiredBytes = 2<<30, 2<<30

				source, dispatch := reservedSeed, cloneStart
				if operation == "restore" {
					source = "user-snap"
					snapshot, err := EncodeSharedVolumeSnapshotID(SharedVolumeSnapshotMetadata{
						DatastoreID: 300, Backend: sharedSnapshotBackendCephFS, FSName: "cephfs-prod", SubvolumeGroup: "csi",
						SubvolumeName: "src", SnapshotName: source, SourceVolumeID: req.SourceVolumeID,
					})
					require.NoError(t, err)
					req.SourceVolumeID, req.SourceSnapshotID = "", snapshot
					dispatch = strings.Replace(cloneStart, reservedSeed, source, 1)
				}
				model.snapshots[source] = true
				bound := &cephTarget{states: []string{"complete"}, source: source, terminalSource: true}
				switch target {
				case "existing":
					model.target = bound
				case "EEXIST":
					model.hook(dispatch, func(context.Context) ([]byte, error, bool) {
						model.target = bound
						return []byte("Error EEXIST: subvolume already exists"), errors.New("exit status 17"), true
					})
				}
				model.hook(cloneState, func(context.Context) ([]byte, error, bool) {
					if model.count(quotaRead) > 0 {
						held = true
					}
					return nil, nil, false
				})

				provider := cephFSCloneFixture(t, model)
				result, err := provider.CloneSharedVolume(context.Background(), req)
				require.True(t, held)
				require.ErrorIs(t, err, denied)
				require.Nil(t, result)
				require.Empty(t, model.mentioning("fs subvolume resize"))
			})
		}
	}
}

func TestCephFSCreateRejectsMixedBackendsAfterDefaultMoves(t *testing.T) {
	model := newCephModel()
	model.poolReply = func(read int, rows string) string {
		if read == 1 {
			return rows + strings.Replace(fmt.Sprintf(cephFSCloneDatastoreXML, 301, 301), "<NAME>cephfs-301</NAME>", "<NAME>default</NAME>", 1)
		}
		return rows + `<DATASTORE><ID>100</ID><NAME>default</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>ssh</TM_MAD><STATE>0</STATE></DATASTORE>`
	}
	p := cephFSCloneFixture(t, model)
	ctx := context.Background()
	selection := DatastoreSelectionConfig{
		Identifiers: []string{"300", "default"}, AllowedTypes: []string{"cephfs", "local"},
		Policy: DatastoreSelectionPolicyOrdered,
	}
	disk := &PersistentDiskVolumeProvider{ctrl: p.ctrl}
	candidates, err := disk.ResolveProvisioningDatastores(ctx, selection)
	require.NoError(t, err)
	require.Len(t, candidates, 2)
	require.Equal(t, 301, candidates[1].ID)
	require.Equal(t, "cephfs", candidates[1].Backend)

	result, err := p.CreateSharedVolume(ctx, SharedVolumeRequest{
		Name: "pvc-clone", Selection: selection,
		Secrets: map[string]string{cephProvisionerSecretAdminIDKey: "admin", cephProvisionerSecretAdminKeyKey: "key"},
	})
	require.ErrorContains(t, err, "mixes CephFS and disk datastores")
	require.True(t, IsDatastoreConfigError(err))
	require.Nil(t, result)
	require.Empty(t, model.commands)

	audit, err := ReadDatastoreAuditResolver(ctx, p.ctrl)
	require.NoError(t, err)
	candidates, err = audit(selection)
	require.NoError(t, err)
	require.Len(t, candidates, 2)
	require.Equal(t, 300, candidates[0].ID)
	require.Equal(t, 100, candidates[1].ID)
}

func TestCephFSProvisioningRejectsDiskOnlySelector(t *testing.T) {
	model := newCephModel()
	model.pool = fmt.Sprintf(cephFSCloneDatastoreXML, 300, 300) + fmt.Sprintf(admissionLocalDatastoreXML, 100, "default")
	provider := cephFSCloneFixture(t, model)
	ctx := context.Background()
	clone := cephFSCloneRequest(t, nil)
	clone.Selection.Identifiers = []string{"default"}
	clone.Selection.AllowedTypes = []string{"local", "cephfs"}
	result, err := provider.CreateSharedVolume(ctx, SharedVolumeRequest{
		Name: clone.Name, Selection: clone.Selection, Secrets: clone.Secrets,
	})
	require.Nil(t, result)
	require.ErrorContains(t, err, "datastore 100 does not expose CephFS metadata")
	result, err = provider.CloneSharedVolume(ctx, clone)
	require.Nil(t, result)
	require.ErrorContains(t, err, "datastore 100 does not expose CephFS metadata")
	require.Empty(t, model.commands)
}

func TestCephFSCreateReportsExistingSubvolumeAsReuse(t *testing.T) {
	model := newCephModel()
	p := cephFSCloneFixture(t, model)
	req := SharedVolumeRequest{
		Name:      "application",
		SizeBytes: 1 << 30,
		Selection: DatastoreSelectionConfig{Identifiers: []string{"300"}, AllowedTypes: []string{"cephfs"}},
		Secrets:   map[string]string{"adminID": "admin", "adminKey": "key"},
	}
	first, err := p.CreateSharedVolume(context.Background(), req)
	require.NoError(t, err)
	require.False(t, first.Reused)
	model.pool = strings.Replace(fmt.Sprintf(cephFSCloneDatastoreXML, 300, 300), "<FREE_MB>100000</FREE_MB>", "<FREE_MB>128</FREE_MB>", 1)
	req.SizeBytes = 1 << 29
	second, err := p.CreateSharedVolume(context.Background(), req)
	require.NoError(t, err)
	require.True(t, second.Reused)
	require.Equal(t, first.VolumeID, second.VolumeID)
	require.EqualValues(t, 1<<30, second.CapacityBytes)

	req.SizeBytes = 2 << 30
	req.Selection.RequiredBytes = 2 << 30
	result, err := p.CreateSharedVolume(context.Background(), req)
	require.Equal(t, codes.AlreadyExists, status.Code(err))
	require.Nil(t, result)
	require.Len(t, model.mentioning("fs subvolume create"), 1)
	require.Empty(t, model.mentioning("fs subvolume resize"))
}

func TestCephFSLifecyclePreservesCredentialFailures(t *testing.T) {
	ctx := context.Background()
	model := newCephModel()
	p := cephFSCloneFixture(t, model)
	clone := cephFSCloneRequest(t, nil)
	snapshot, err := p.CreateSharedSnapshot(ctx, clone.SourceVolumeID, "data", clone.Secrets)
	require.NoError(t, err)
	denied := func(context.Context) ([]byte, error, bool) {
		return []byte("Error EACCES: keyring not found"), errors.New("exit status 13"), true
	}
	model.hook("fs subvolume getpath cephfs-prod one-csi-pvc-clone --group_name csi", denied)
	model.hook("fs subvolume rm cephfs-prod src --group_name csi", denied)
	model.hook("fs subvolume snapshot rm cephfs-prod src one-csi-snap-data --group_name csi --force", denied)
	model.hook("--format json fs subvolume snapshot info cephfs-prod src one-csi-snap-data --group_name csi", denied)
	_, err = p.CreateSharedVolume(ctx, SharedVolumeRequest{Name: clone.Name, Selection: clone.Selection, Secrets: clone.Secrets})
	require.ErrorContains(t, err, "keyring not found")
	require.Empty(t, model.mentioning("fs subvolume create"))
	require.ErrorContains(t, p.DeleteSharedVolume(ctx, clone.SourceVolumeID, clone.Secrets), "keyring not found")
	require.ErrorContains(t, p.DeleteSharedSnapshot(ctx, snapshot.SnapshotID, clone.Secrets), "keyring not found")
	require.Empty(t, model.mentioning("fs subvolume snapshot rm"))
	_, err = p.CreateSharedSnapshot(ctx, clone.SourceVolumeID, "data", clone.Secrets)
	require.ErrorContains(t, err, "keyring not found")
	require.Len(t, model.mentioning("snapshot create"), 1)
	clone.SourceVolumeID, clone.SourceSnapshotID = "", snapshot.SnapshotID
	result, err := p.CloneSharedVolume(ctx, clone)
	require.ErrorContains(t, err, "keyring not found")
	require.Nil(t, result)
	require.Empty(t, model.mentioning("fs subvolume snapshot clone"))
	require.True(t, model.hasSnapshot("one-csi-snap-data"))
}

func TestCephFSSubvolumeDeletionRequiresNamedAbsence(t *testing.T) {
	for _, tc := range []struct {
		output string
		absent bool
	}{
		{"Error ENOENT: subvolume 'src' does not exist\n", true},
		{"Error ENOENT: subvolume 'other' does not exist", false},
		{"Error ENOENT: mount path missing for subvolume 'src'", false},
		{"Error ENOENT: subvolume does not exist", false},
	} {
		t.Run(strings.TrimSpace(tc.output), func(t *testing.T) {
			model := newCephModel()
			p := cephFSCloneFixture(t, model)
			req := cephFSCloneRequest(t, nil)
			model.hook("fs subvolume rm cephfs-prod src --group_name csi", func(context.Context) ([]byte, error, bool) {
				return []byte(tc.output), errCephENOENT, true
			})
			err := p.DeleteSharedVolume(context.Background(), req.SourceVolumeID, req.Secrets)
			if tc.absent {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, errCephENOENT)
			}
		})
	}
}

func TestCephFSReuseRequiresVerifiedQuota(t *testing.T) {
	for _, operation := range []string{"create race", "clone", "restore"} {
		for _, tc := range []struct {
			name, quota               string
			required, limit, expected int64
			code                      codes.Code
		}{
			{"compatible", `{"bytes_quota":"1073741824"}`, 1 << 29, 0, 1 << 30, codes.OK},
			{"above limit", `{"bytes_quota":1073741824}`, 1 << 29, 768 << 20, 0, codes.AlreadyExists},
			{"limit only", `{"bytes_quota":268435456}`, 0, 512 << 20, 256 << 20, codes.OK},
			{"undersized", `{"bytes_quota":268435456}`, 1 << 29, 0, 0, codes.AlreadyExists},
			{"missing", `{}`, 1 << 29, 0, 0, codes.Unavailable},
			{"unlimited", `{"bytes_quota":"infinite"}`, 1 << 29, 0, 0, codes.Unavailable},
			{"malformed", `{"bytes_quota":1073741824.5}`, 1 << 29, 0, 0, codes.Unavailable},
			{"overflow", `{"bytes_quota":9223372036854775808}`, 1 << 29, 0, 0, codes.Unavailable},
			{"unreadable", "", 1 << 29, 0, 0, codes.Unavailable},
		} {
			t.Run(operation+"/"+tc.name, func(t *testing.T) {
				ctx := context.Background()
				model := newCephModel()
				p := cephFSCloneFixture(t, model)
				req := cephFSCloneRequest(t, nil)
				req.SizeBytes = 1 << 29
				req.Selection.RequiredBytes, req.Selection.LimitBytes = tc.required, tc.limit
				var result *SharedVolumeCreateResult
				var err error
				quota := func(context.Context) ([]byte, error, bool) {
					if tc.quota == "" {
						return nil, errors.New("quota read failed"), true
					}
					return []byte(tc.quota), nil, true
				}
				if operation == "create race" {
					model.hook("fs subvolume create cephfs-prod one-csi-pvc-clone --group_name csi --size 536870912", func(context.Context) ([]byte, error, bool) {
						model.subvolumes["one-csi-pvc-clone"] = 1 << 30
						return []byte("Error EEXIST: subvolume already exists"), errors.New("exit status 17"), true
					})
				} else {
					source := reservedSeed
					if operation == "restore" {
						source = "user-snap"
						snapshotID, encodeErr := EncodeSharedVolumeSnapshotID(SharedVolumeSnapshotMetadata{
							DatastoreID: 300, Backend: sharedSnapshotBackendCephFS, FSName: "cephfs-prod", SubvolumeGroup: "csi",
							SubvolumeName: "src", SnapshotName: "user-snap", SourceVolumeID: req.SourceVolumeID,
						})
						require.NoError(t, encodeErr)
						req.SourceVolumeID, req.SourceSnapshotID = "", snapshotID
					}
					model.target = &cephTarget{states: []string{"complete"}, source: source, terminalSource: true}
					if tc.name == "undersized" {
						model.target.states = []string{"in-progress", "complete"}
						model.target.terminalSource = false
					}
				}
				model.hook("--format json fs subvolume info cephfs-prod one-csi-pvc-clone --group_name csi", quota)
				if operation == "create race" {
					result, err = p.CreateSharedVolume(ctx, SharedVolumeRequest{
						Name: req.Name, SizeBytes: req.SizeBytes, Selection: req.Selection, Secrets: req.Secrets,
					})
				} else {
					result, err = p.CloneSharedVolume(ctx, req)
					require.Empty(t, model.mentioning("fs subvolume snapshot clone"))
				}
				if tc.code == codes.Unavailable {
					require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
				} else {
					require.Equal(t, tc.code, status.Code(err), "%v", err)
				}
				if tc.code == codes.OK {
					require.True(t, result.Reused)
					require.Equal(t, tc.expected, result.CapacityBytes)
				} else {
					require.Nil(t, result)
				}
				require.Empty(t, model.mentioning("fs subvolume resize"))
			})
		}
	}
}

func TestCephFSCloneChecksSnapshotQuotaBeforeDispatch(t *testing.T) {
	for _, operation := range []string{"clone", "restore"} {
		for _, test := range []struct {
			name, snapshotInfo string
			limit              int64
			code               codes.Code
		}{
			{"oversized", `{"bytes_quota":1073741824}`, 768 << 20, codes.OutOfRange},
			{"missing", `{"size":268435456}`, 1 << 30, codes.Unavailable},
			{"unlimited", `{"bytes_quota":"infinite"}`, 1 << 30, codes.Unavailable},
			{"invalid", `{"bytes_quota":9223372036854775808}`, 1 << 30, codes.Unavailable},
			{"equal to limit", `{"bytes_quota":"1073741824"}`, 1 << 30, codes.OK},
			{"no limit", `{}`, 0, codes.OK},
		} {
			t.Run(operation+"/"+test.name, func(t *testing.T) {
				model := newCephModel()
				provider := cephFSCloneFixture(t, model)
				req := cephFSCloneRequest(t, nil)
				req.SizeBytes, req.Selection.RequiredBytes, req.Selection.LimitBytes = 512<<20, 512<<20, test.limit
				source := reservedSeed
				if operation == "restore" {
					source = "user-snap"
					snapshot, err := EncodeSharedVolumeSnapshotID(SharedVolumeSnapshotMetadata{
						DatastoreID: 300, Backend: sharedSnapshotBackendCephFS, FSName: "cephfs-prod", SubvolumeGroup: "csi",
						SubvolumeName: "src", SnapshotName: source, SourceVolumeID: req.SourceVolumeID,
					})
					require.NoError(t, err)
					req.SourceVolumeID, req.SourceSnapshotID = "", snapshot
					model.snapshots[source] = true
				}
				info := "--format json fs subvolume snapshot info cephfs-prod src " + source + " --group_name csi"
				model.hook(info, func(context.Context) ([]byte, error, bool) {
					if model.hasSnapshot(source) {
						return []byte(test.snapshotInfo), nil, true
					}
					return nil, nil, false
				})
				model.subvolumes["src"] = 256 << 20
				result, err := provider.CloneSharedVolume(context.Background(), req)
				if test.code == codes.OK {
					require.NoError(t, err)
					require.EqualValues(t, 1<<30, result.CapacityBytes)
					require.Len(t, model.mentioning("fs subvolume snapshot clone "), 1)
				} else {
					require.Nil(t, result)
					if test.code == codes.Unavailable {
						require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
					} else {
						require.Equal(t, test.code, status.Code(err))
					}
					require.Nil(t, model.target)
					require.Empty(t, model.mentioning("fs subvolume snapshot clone "))
				}
				require.Equal(t, operation == "restore", model.hasSnapshot(source))
			})
		}
	}
}

func TestCephFSCloneQuotaRetryRequiresCurrentLineage(t *testing.T) {
	const quotaRead = "--format json fs subvolume info cephfs-prod one-csi-pvc-clone --group_name csi"
	const resize = "fs subvolume resize cephfs-prod one-csi-pvc-clone 2147483648 --group_name csi --no_shrink"
	for _, operation := range []string{"clone", "restore"} {
		for _, scenario := range []string{"verified", "EEXIST", "missing lineage", "changed lineage", "unchanged quota"} {
			t.Run(operation+"/"+scenario, func(t *testing.T) {
				model := newCephModel()
				provider := cephFSCloneFixture(t, model)
				req := cephFSCloneRequest(t, nil)
				req.SizeBytes = 2 << 30
				req.Selection.RequiredBytes, req.Selection.LimitBytes = 2<<30, 2<<30
				command, source := cloneStart, reservedSeed
				if operation == "restore" {
					snapshot, err := EncodeSharedVolumeSnapshotID(SharedVolumeSnapshotMetadata{
						DatastoreID: 300, Backend: sharedSnapshotBackendCephFS, FSName: "cephfs-prod", SubvolumeGroup: "csi",
						SubvolumeName: "src", SnapshotName: "user-snap", SourceVolumeID: req.SourceVolumeID,
					})
					require.NoError(t, err)
					req.SourceVolumeID, req.SourceSnapshotID = "", snapshot
					source = "user-snap"
					command = strings.Replace(cloneStart, reservedSeed, source, 1)
					model.snapshots[source] = true
				}

				if scenario == "EEXIST" {
					model.hook(command, func(context.Context) ([]byte, error, bool) {
						model.target = &cephTarget{states: []string{"complete"}, source: source, terminalSource: true}
						return []byte("Error EEXIST: subvolume already exists"), errors.New("exit status 17"), true
					})
				} else {
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					req.Selection.RecheckProvisioningClaim = func(ctx context.Context) error {
						if model.count(quotaRead) != 0 {
							cancel()
						}
						return ctx.Err()
					}
					result, err := provider.CloneSharedVolume(ctx, req)
					require.ErrorIs(t, err, context.Canceled)
					require.Nil(t, result)
					require.Zero(t, model.count(resize))
					require.NotNil(t, model.target)
					req.Selection.RecheckProvisioningClaim = nil
					model.target.terminalSource = scenario != "missing lineage"
				}

				if scenario == "changed lineage" {
					model.hook(quotaRead, func(context.Context) ([]byte, error, bool) {
						model.target.source = "another-snapshot"
						return nil, nil, false
					})
				}
				if scenario == "unchanged quota" {
					model.hook(resize, func(context.Context) ([]byte, error, bool) {
						return nil, nil, true
					})
				}

				result, err := provider.CloneSharedVolume(context.Background(), req)
				require.Equal(t, 1, model.count(command))
				switch scenario {
				case "missing lineage":
					require.Nil(t, result)
					require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
					require.Zero(t, model.count(resize))
				case "changed lineage":
					require.Nil(t, result)
					require.ErrorIs(t, err, ErrCloneTargetCollision)
					require.Zero(t, model.count(resize))
				case "unchanged quota":
					require.Nil(t, result)
					require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
					require.Equal(t, 1, model.count(resize))
				default:
					require.NoError(t, err)
					require.True(t, result.Reused)
					require.EqualValues(t, 2147483648, result.CapacityBytes)
					require.Equal(t, 1, model.count(resize))
				}
			})
		}
	}
}

func TestCephFSCreateRechecksClaimIncarnation(t *testing.T) {
	for _, stage := range []string{"registration", "before create", "after create"} {
		t.Run(stage, func(t *testing.T) {
			model := newCephModel()
			p := cephFSCloneFixture(t, model)
			denied := errors.New("claim disappeared")
			req := SharedVolumeRequest{
				Name: "pvc-clone",
				Secrets: map[string]string{
					cephProvisionerSecretAdminIDKey: "admin", cephProvisionerSecretAdminKeyKey: "key",
				},
				Selection: DatastoreSelectionConfig{
					Identifiers: []string{"300"}, AllowedTypes: []string{"cephfs"},
					RecheckProvisioningClaim: func(context.Context) error {
						if stage != "after create" || len(model.mentioning("fs subvolume create")) > 0 {
							return denied
						}
						return nil
					},
				},
			}
			if stage == "registration" {
				req.Parameters = map[string]string{sharedFilesystemPathParam: "/kubernetes/static"}
			}
			result, err := p.CreateSharedVolume(context.Background(), req)
			require.ErrorIs(t, err, denied)
			require.Nil(t, result)
			if stage == "after create" {
				require.Len(t, model.mentioning("fs subvolume create"), 1)
			} else {
				require.Empty(t, model.commands)
			}
		})
	}
}

func TestCephFSProvisioningRechecksOriginalSelector(t *testing.T) {
	const diskDefault = `<DATASTORE><ID>100</ID><NAME>default</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>ssh</TM_MAD><STATE>0</STATE></DATASTORE>`
	sharedDefault := strings.Replace(fmt.Sprintf(cephFSCloneDatastoreXML, 301, 301), "<NAME>cephfs-301</NAME>", "<NAME>default</NAME>", 1)
	selection := DatastoreSelectionConfig{
		Identifiers: []string{"300", "default"}, AllowedTypes: []string{"cephfs", "local"}, Policy: DatastoreSelectionPolicyOrdered,
	}
	for _, stage := range []string{"registration", "before create", "after create", "after seed"} {
		t.Run(stage, func(t *testing.T) {
			model := newCephModel()
			model.poolReply = func(read int, rows string) string {
				switch stage {
				case "after seed":
					if model.count(seedCreate) > 0 {
						return rows + diskDefault
					}
				case "after create":
					if len(model.mentioning("fs subvolume create")) > 0 {
						return rows + diskDefault
					}
				default:
					if read > 1 {
						return rows + diskDefault
					}
				}
				return rows + sharedDefault
			}
			p := cephFSCloneFixture(t, model)
			if stage == "after seed" {
				req := cephFSCloneRequest(t, nil)
				req.Selection = selection
				result, err := p.CloneSharedVolume(context.Background(), req)
				require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
				require.Nil(t, result)
				require.Equal(t, 1, model.count(seedCreate))
				require.Zero(t, model.count(cloneStart))
				require.Equal(t, 1, model.count(seedRemove))
				require.False(t, model.hasSnapshot(reservedSeed))
				return
			}
			req := SharedVolumeRequest{
				Name: "application", Selection: selection,
				Secrets: map[string]string{"adminID": "fixture-admin", "adminKey": "fixture-key"},
			}
			if stage == "registration" {
				req.Parameters = map[string]string{sharedFilesystemPathParam: "/kubernetes/application"}
			}
			result, err := p.CreateSharedVolume(context.Background(), req)
			require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
			require.Nil(t, result)
			if stage == "after create" {
				require.Len(t, model.mentioning("fs subvolume create"), 1)
			} else {
				require.Empty(t, model.commands)
			}
		})
	}
}

func TestCephFSCloneAndRestoreRecheckSelectorAfterReadback(t *testing.T) {
	sharedDefault := strings.Replace(fmt.Sprintf(cephFSCloneDatastoreXML, 301, 301), "<NAME>cephfs-301</NAME>", "<NAME>default</NAME>", 1)
	diskDefault := fmt.Sprintf(admissionLocalDatastoreXML, 100, "default")
	for _, tc := range []struct {
		name, command string
		restore       bool
	}{
		{"clone path", "fs subvolume getpath", false},
		{"clone quota", "fs subvolume info", false},
		{"seed cleanup", seedRemove, false},
		{"restore path", "fs subvolume getpath", true},
		{"restore quota", "fs subvolume info", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			model := newCephModel()
			model.poolReply = func(_ int, rows string) string {
				if len(model.mentioning(tc.command)) != 0 {
					return rows + diskDefault
				}
				return rows + sharedDefault
			}
			p := cephFSCloneFixture(t, model)
			req := cephFSCloneRequest(t, nil)
			req.Selection.Identifiers = []string{"300", "default"}
			req.Selection.AllowedTypes = []string{"cephfs", "local"}
			if tc.restore {
				model.snapshots["user-snap"] = true
				snapshotID, err := EncodeSharedVolumeSnapshotID(SharedVolumeSnapshotMetadata{
					DatastoreID: 300, Backend: sharedSnapshotBackendCephFS, FSName: "cephfs-prod", SubvolumeGroup: "csi",
					SubvolumeName: "src", SnapshotName: "user-snap", SourceVolumeID: req.SourceVolumeID,
				})
				require.NoError(t, err)
				req.SourceVolumeID, req.SourceSnapshotID = "", snapshotID
			}
			result, err := p.CloneSharedVolume(context.Background(), req)
			require.Nil(t, result)
			require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
			require.ErrorContains(t, err, "mixes CephFS and disk datastores")
			require.Len(t, model.mentioning(tc.command), 1)
			if tc.restore {
				require.True(t, model.hasSnapshot("user-snap"))
				require.Zero(t, model.count(seedRemove))
			} else {
				require.Equal(t, 1, model.count(seedRemove))
				require.False(t, model.hasSnapshot(reservedSeed))
			}
		})
	}
}

func TestCephFSCloneRechecksClaimIncarnation(t *testing.T) {
	for _, tc := range []struct {
		name, lastReadOrWrite, blocked string
	}{
		{"volume seed", "fs subvolume snapshot info ", "fs subvolume snapshot create "},
		{"volume dispatch", "fs subvolume snapshot create ", "fs subvolume snapshot clone "},
		{"snapshot dispatch", "fs clone status ", "fs subvolume snapshot clone "},
		{"resize", "fs subvolume snapshot clone ", "fs subvolume resize "},
		{"existing result", "fs subvolume info ", "fs subvolume snapshot clone "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			model := newCephModel()
			p := cephFSCloneFixture(t, model)
			req := cephFSCloneRequest(t, nil)
			req.Selection.Authorize = nil
			denied := errors.New("claim replaced")
			req.Selection.RecheckProvisioningClaim = func(context.Context) error {
				if len(model.mentioning(tc.lastReadOrWrite)) > 0 {
					return denied
				}
				return nil
			}
			switch tc.name {
			case "snapshot dispatch":
				model.snapshots["user-snap"] = true
				source, err := EncodeSharedVolumeSnapshotID(SharedVolumeSnapshotMetadata{
					DatastoreID: 300, Backend: sharedSnapshotBackendCephFS, FSName: "cephfs-prod", SubvolumeGroup: "csi",
					SubvolumeName: "src", SnapshotName: "user-snap", SourceVolumeID: req.SourceVolumeID,
				})
				require.NoError(t, err)
				req.SourceVolumeID, req.SourceSnapshotID = "", source
			case "resize":
				req.SizeBytes = 2 << 30
			case "existing result":
				model.target = &cephTarget{states: []string{"complete"}, source: reservedSeed, terminalSource: true}
				req.SizeBytes = 0
			}
			result, err := p.CloneSharedVolume(context.Background(), req)
			require.ErrorIs(t, err, denied)
			require.Nil(t, result)
			require.NotEmpty(t, model.mentioning(tc.lastReadOrWrite))
			require.Empty(t, model.mentioning(tc.blocked))
		})
	}
}

func TestCephFSStaticRegistrationHonoursHold(t *testing.T) {
	// Static registration does not mutate Ceph, but it must not hand out a
	// handle for a held datastore that the numeric filter would refuse.
	model := newCephModel()
	p := cephFSCloneFixture(t, model)
	denied := errors.New("inventory authority rejected datastore 300")
	_, err := p.CreateSharedVolume(context.Background(), SharedVolumeRequest{
		Name:       "pvc-static",
		Parameters: map[string]string{sharedFilesystemPathParam: "/kubernetes/static"},
		Secrets:    map[string]string{cephProvisionerSecretAdminIDKey: "admin", cephProvisionerSecretAdminKeyKey: "key"},
		Selection: DatastoreSelectionConfig{
			Authorize:    func(context.Context, ...int) error { return denied },
			Identifiers:  []string{"300"},
			AllowedTypes: []string{"cephfs"},
		},
	})
	require.ErrorIs(t, err, denied)
	require.Empty(t, model.commands)
}

func TestCephFSSnapshotRestoreNeverRemovesUserSnapshot(t *testing.T) {
	model := newCephModel()
	model.snapshots["user-snap"] = true
	model.dispatched = []string{"failed"}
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
	require.Equal(t, 2, authorized, "restores check before reading the target and before dispatch")
	require.Len(t, model.mentioning("fs subvolume snapshot clone cephfs-prod src user-snap one-csi-pvc-clone"), 1)
	require.Empty(t, model.mentioning("snapshot create"))
	require.Empty(t, model.mentioning("snapshot rm"))
	require.True(t, model.hasSnapshot("user-snap"))
}

func TestCephFSCloneHoldAfterTargetReadStopsBeforeSeeding(t *testing.T) {
	model := newCephModel()
	p := cephFSCloneFixture(t, model)
	denied := errors.New("hold installed during the target read")
	calls := 0
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, denyFrom(2, denied, &calls)))
	require.ErrorIs(t, err, denied)
	require.Equal(t, []string{cloneState, seedInfo}, model.commands, "only reads precede the denial at the seed-create boundary")
}

func TestCephFSRestoreHoldAfterTargetReadStopsDispatch(t *testing.T) {
	model := newCephModel()
	model.snapshots["user-snap"] = true
	p := cephFSCloneFixture(t, model)
	snapshotID, err := EncodeSharedVolumeSnapshotID(SharedVolumeSnapshotMetadata{
		DatastoreID: 300, Backend: sharedSnapshotBackendCephFS, FSName: "cephfs-prod", SubvolumeGroup: "csi",
		SubvolumeName: "src", SnapshotName: "user-snap", SourceVolumeID: cephFSSourceVolumeID(t),
	})
	require.NoError(t, err)
	denied := errors.New("hold installed during the target read")
	calls := 0
	req := cephFSCloneRequest(t, denyFrom(2, denied, &calls))
	req.SourceVolumeID, req.SourceSnapshotID = "", snapshotID
	_, err = p.CloneSharedVolume(context.Background(), req)
	require.ErrorIs(t, err, denied)
	require.Empty(t, model.mentioning("fs subvolume snapshot clone"))
}

func TestCephFSClonePreexistingSeedWithAbsentTargetIsRetained(t *testing.T) {
	// An earlier attempt's dispatch was interrupted and its seed retained.
	// The retry sees the target absent, but that alone does not prove the
	// earlier request will not still land, so a late hold keeps the seed.
	model := newCephModel()
	model.snapshots[reservedSeed] = true
	p := cephFSCloneFixture(t, model)
	denied := errors.New("late denial")
	calls := 0
	// No create is needed, so the second check is the pre-dispatch recheck.
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, denyFrom(2, denied, &calls)))
	require.ErrorIs(t, err, denied)
	require.Contains(t, err.Error(), "predates this attempt")
	require.Zero(t, model.count(seedCreate))
	require.Zero(t, model.count(seedRemove))
	require.True(t, model.hasSnapshot(reservedSeed))
}

func TestCephFSCloneActiveTargetWithoutSourceStops(t *testing.T) {
	model := newCephModel()
	model.target = &cephTarget{states: []string{"pending", "complete"}}
	p := cephFSCloneFixture(t, model)
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, nil))
	require.ErrorIs(t, err, ErrCloneConflict)
	require.NotErrorIs(t, err, ErrCloneTargetCollision)
	require.Zero(t, model.count(seedCreate))
	require.Empty(t, model.mentioning("fs subvolume snapshot clone"))
	require.Empty(t, model.mentioning("snapshot rm"))
}

func TestCephFSCloneUndispatchedRequestReleasesOwnedSeed(t *testing.T) {
	// The seed create was acknowledged, then the caller went away before the
	// clone command started: nothing can read the seed.
	model := newCephModel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	model.hook(seedCreate, func(context.Context) ([]byte, error, bool) {
		model.mu.Lock()
		model.snapshots[reservedSeed] = true
		model.mu.Unlock()
		cancel()
		return nil, nil, true
	})
	p := cephFSCloneFixture(t, model)
	_, err := p.CloneSharedVolume(ctx, cephFSCloneRequest(t, nil))
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, model.mentioning("fs subvolume snapshot clone"), "the clone command never started")
	require.Equal(t, 1, model.count(seedRemove))
	require.False(t, model.hasSnapshot(reservedSeed))
}

func TestCephFSCloneBoundRetryReportsRetainedSeed(t *testing.T) {
	// A retry binds the running clone to its reserved seed, then the caller
	// leaves while it still runs: the seed is kept and reported.
	model := newCephModel()
	model.snapshots[reservedSeed] = true
	model.target = &cephTarget{states: []string{"in-progress"}, source: reservedSeed}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reads := 0
	model.hook(cloneState, func(context.Context) ([]byte, error, bool) {
		if reads++; reads == 2 {
			cancel()
		}
		return nil, nil, false
	})
	p := cephFSCloneFixture(t, model)
	_, err := p.CloneSharedVolume(ctx, cephFSCloneRequest(t, nil))
	require.ErrorIs(t, err, context.Canceled)
	require.Contains(t, err.Error(), reservedSeed)
	require.Contains(t, err.Error(), "retained")
	require.Zero(t, model.count(seedRemove))
	require.True(t, model.hasSnapshot(reservedSeed))
}

func TestCephFSReservedSeedHandleIsNotACSISnapshot(t *testing.T) {
	model := newCephModel()
	model.snapshots[reservedSeed] = true
	p := cephFSCloneFixture(t, model)
	snapshotID, err := EncodeSharedVolumeSnapshotID(SharedVolumeSnapshotMetadata{
		DatastoreID: 300, Backend: sharedSnapshotBackendCephFS, FSName: "cephfs-prod", SubvolumeGroup: "csi",
		SubvolumeName: "src", SnapshotName: reservedSeed, SourceVolumeID: cephFSSourceVolumeID(t),
	})
	require.NoError(t, err)
	req := cephFSCloneRequest(t, nil)
	req.SourceVolumeID, req.SourceSnapshotID = "", snapshotID
	_, err = p.CloneSharedVolume(context.Background(), req)
	require.Error(t, err)
	require.True(t, IsDatastoreConfigError(err))
	require.Error(t, p.DeleteSharedSnapshot(context.Background(), snapshotID, req.Secrets))
	require.Empty(t, model.commands)
	require.True(t, model.hasSnapshot(reservedSeed))
}

func TestCephFSCloneClientTimeoutKeepsSeed(t *testing.T) {
	// The CLI timed out after sending the clone: the manager may still apply
	// it, so an absent target does not release the seed.
	model := newCephModel()
	model.hook(cloneStart, func(context.Context) ([]byte, error, bool) {
		return []byte("Error ETIMEDOUT: timed out waiting for the manager"), errors.New("exit status 110"), true
	})
	p := cephFSCloneFixture(t, model)
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, nil))
	require.Error(t, err)
	require.Contains(t, err.Error(), "retained")
	require.Zero(t, model.count(seedRemove))
	require.True(t, model.hasSnapshot(reservedSeed))
}

const rc4HandlePrefix = "cephfs-snapshot:eyJkYXRhc3RvcmVJRCI6MzAwLCJiYWNrZW5kIjoiY2VwaGZzIiwiZnNOYW1lIjoiY2VwaGZzLXByb2QiLCJzdWJ2b2x1bWVH" +
	"cm91cCI6ImNzaSIsInN1YnZvbHVtZU5hbWUiOiJzcmMiLCJzbmFwc2hvdE5hbWUiOiJvbmUtY3NpLXNuYXAtZGF0YSIsInNvdXJjZVZvbHVtZUlE" +
	"IjoiY2VwaGZzOmV5SmtZWFJoYzNSdmNtVkpSQ0k2TXpBd0xDSnRiMlJsSWpvaVpIbHVZVzFwWXlJc0ltWnpUbUZ0WlNJNkltTmxjR2htY3kxd2Nt" +
	"OWtJaXdpYzNWaWRtOXNkVzFsUjNKdmRYQWlPaUpqYzJraUxDSnpkV0p3WVhSb0lqb2lMM1p2YkhWdFpYTXZZM05wTDNOeVl5SXNJbUpoWTJ0bGJt" +
	"UWlPaUpqWlhCb1puTWlMQ0p6ZFdKMmIyeDFiV1ZPWVcxbElqb2ljM0pqSW4wI"

func TestCephFSSnapshotRepliesKeepObservedQuotaAfterSourceGrowth(t *testing.T) {
	const rc4ListID = rc4HandlePrefix + "n0"
	const rc4CreateID = rc4HandlePrefix + "iwiY3JlYXRpb25Vbml4IjoxNzk1MzkyMDAwLCJzaXplQnl0ZXMiOjEwNzM3NDE4MjR9"
	const rc4ExpandedSourceID = rc4HandlePrefix + "iwiY3JlYXRpb25Vbml4IjoxNzk1MzkyMDAwLCJzaXplQnl0ZXMiOjIxNDc0ODM2NDh9"
	const rc1CreateID = rc4HandlePrefix + "iwiY3JlYXRpb25Vbml4IjoxNzk1MzkyMDAwLCJjcmVhdGlvbk5hbm9zZWNvbmQiOjB9"
	ctx := context.Background()
	model := newCephModel()
	provider := cephFSCloneFixture(t, model)
	req := cephFSCloneRequest(t, nil)
	model.subvolumes["src"] = 1 << 30
	initial, err := provider.CreateSharedSnapshot(ctx, req.SourceVolumeID, "data", req.Secrets)
	require.NoError(t, err)
	require.EqualValues(t, 1<<30, initial.SizeBytes)
	created := time.Date(2026, 11, 23, 0, 0, 0, 0, time.UTC)
	require.Equal(t, rc1CreateID, initial.SnapshotID)

	model.subvolumes["src"] = 2 << 30
	retry, err := provider.CreateSharedSnapshot(ctx, req.SourceVolumeID, "data", req.Secrets)
	require.NoError(t, err)
	require.EqualValues(t, 1<<30, retry.SizeBytes)
	require.Equal(t, rc1CreateID, retry.SnapshotID)
	require.Empty(t, model.mentioning(" fs subvolume info "))

	for snapshotID, expectedID := range map[string]string{rc1CreateID: rc1CreateID, rc4CreateID: rc4CreateID, rc4ListID: rc4ListID, "": rc4ListID} {
		snapshots, _, err := provider.ListSharedSnapshots(ctx, snapshotID, req.SourceVolumeID, 0, "", req.Secrets)
		require.NoError(t, err)
		require.Len(t, snapshots, 1)
		require.EqualValues(t, 1<<30, snapshots[0].SizeBytes)
		require.Equal(t, expectedID, snapshots[0].SnapshotID)
		require.Equal(t, created, snapshots[0].CreationTime)
	}
	require.Len(t, model.mentioning("snapshot create"), 1)
	require.Empty(t, model.mentioning(" fs subvolume info "))

	model.hook("--format json fs subvolume snapshot info cephfs-prod src one-csi-snap-data --group_name csi", func(context.Context) ([]byte, error, bool) {
		return []byte(`{"created_at":"2026-11-23 00:00:00","bytes_quota":1073741824}`), nil, true
	})
	snapshots, _, err := provider.ListSharedSnapshots(ctx, rc4ExpandedSourceID, "", 0, "", req.Secrets)
	require.NoError(t, err)
	require.Len(t, snapshots, 1)
	require.Equal(t, rc4ExpandedSourceID, snapshots[0].SnapshotID)
	require.EqualValues(t, 1<<30, snapshots[0].SizeBytes)
	snapshots, _, err = provider.ListSharedSnapshots(ctx, rc4ExpandedSourceID, "", 0, "", nil)
	require.NoError(t, err)
	require.Len(t, snapshots, 1)
	require.Equal(t, rc4ExpandedSourceID, snapshots[0].SnapshotID)
	require.Zero(t, snapshots[0].SizeBytes)
	req.SourceVolumeID, req.SourceSnapshotID = "", rc4ExpandedSourceID
	restored, err := provider.CloneSharedVolume(ctx, req)
	require.NoError(t, err)
	require.NotEmpty(t, restored.VolumeID)
	require.True(t, model.hasSnapshot("one-csi-snap-data"))
	require.NoError(t, provider.DeleteSharedSnapshot(ctx, rc4ExpandedSourceID, req.Secrets))
	require.False(t, model.hasSnapshot("one-csi-snap-data"))
}

func TestCephFSRestoreAcceptsLegacyHandlesWithoutTimeEvidence(t *testing.T) {
	const snapshotInfo = "--format json fs subvolume snapshot info cephfs-prod src one-csi-snap-data --group_name csi"
	for _, tc := range []struct{ name, handle string }{
		{"identity only", rc4HandlePrefix + "n0"},
		{"RC4 zero time and quota", rc4HandlePrefix + "iwiY3JlYXRpb25Vbml4IjotNjIxMzU1OTY4MDAsInNpemVCeXRlcyI6MTA3Mzc0MTgyNH0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			model := newCephModel()
			model.snapshots["one-csi-snap-data"] = true
			provider := cephFSCloneFixture(t, model)
			req := cephFSCloneRequest(t, nil)
			found, _, err := provider.ListSharedSnapshots(ctx, tc.handle, "", 0, "", req.Secrets)
			require.NoError(t, err)
			require.Equal(t, []VolumeSnapshot{{
				SnapshotID: tc.handle, SourceVolumeID: req.SourceVolumeID,
				CreationTime: time.Date(2026, 11, 23, 0, 0, 0, 0, time.UTC), SizeBytes: 1 << 30, ReadyToUse: true,
			}}, found)
			found, _, err = provider.ListSharedSnapshots(ctx, tc.handle, "", 0, "", nil)
			require.NoError(t, err)
			require.Equal(t, []VolumeSnapshot{{
				SnapshotID: tc.handle, SourceVolumeID: req.SourceVolumeID,
				CreationTime: time.Unix(0, 0).UTC(), ReadyToUse: false,
			}}, found)

			readErr := errors.New("snapshot info unavailable")
			model.hook(snapshotInfo, func(context.Context) ([]byte, error, bool) { return nil, readErr, true })
			req.SourceVolumeID, req.SourceSnapshotID = "", tc.handle
			req.Selection.LimitBytes = 1 << 30
			result, err := provider.CloneSharedVolume(ctx, req)
			require.ErrorIs(t, err, readErr)
			require.Nil(t, result)
			require.Empty(t, model.mentioning("fs subvolume snapshot clone"))

			req.Selection.LimitBytes = 0
			result, err = provider.CloneSharedVolume(ctx, req)
			require.NoError(t, err)
			require.NotEmpty(t, result.VolumeID)
			require.NoError(t, provider.DeleteSharedSnapshot(ctx, tc.handle, req.Secrets))
			require.False(t, model.hasSnapshot("one-csi-snap-data"))
			require.Equal(t, 2, model.count(snapshotInfo))
		})
	}
}

func TestCephFSSnapshotRepliesUseZeroForUnknownQuota(t *testing.T) {
	ctx := context.Background()
	created := time.Date(2026, 11, 23, 0, 0, 0, 0, time.UTC)
	model := newCephModel()
	provider := cephFSCloneFixture(t, model)
	req := cephFSCloneRequest(t, nil)
	model.subvolumes["src"] = 1 << 30
	model.snapshots["one-csi-snap-large"] = true
	model.snapshots["one-csi-snap-small"] = true
	model.hook("--format json fs subvolume snapshot info cephfs-prod src one-csi-snap-small --group_name csi", func(context.Context) ([]byte, error, bool) {
		return []byte(`{"created_at":"2026-11-23 00:00:00.000000","bytes_quota":536870912}`), nil, true
	})
	snapshotInfo := `{"created_at":"2026-11-23 00:00:00.000000"}`
	model.hook("--format json fs subvolume snapshot info cephfs-prod src one-csi-snap-legacy --group_name csi", func(context.Context) ([]byte, error, bool) {
		if !model.hasSnapshot("one-csi-snap-legacy") {
			return nil, nil, false
		}
		return []byte(snapshotInfo), nil, true
	})
	legacy, err := provider.CreateSharedSnapshot(ctx, req.SourceVolumeID, "legacy", req.Secrets)
	require.NoError(t, err)
	require.Zero(t, legacy.SizeBytes)
	require.Equal(t, created, legacy.CreationTime)
	require.True(t, legacy.ReadyToUse)

	model.subvolumes["src"] = 2 << 30
	retry, err := provider.CreateSharedSnapshot(ctx, req.SourceVolumeID, "legacy", req.Secrets)
	require.NoError(t, err)
	require.Zero(t, retry.SizeBytes)
	require.Equal(t, created, retry.CreationTime)
	require.Equal(t, legacy.SnapshotID, retry.SnapshotID)

	issued, err := DecodeSharedVolumeSnapshotID(legacy.SnapshotID)
	require.NoError(t, err)
	require.Equal(t, created.Unix(), issued.CreationUnix)
	require.Zero(t, issued.SizeBytes)
	found, _, err := provider.ListSharedSnapshots(ctx, legacy.SnapshotID, "", 0, "", nil)
	require.NoError(t, err)
	unverified := *legacy
	unverified.ReadyToUse = false
	require.Equal(t, []VolumeSnapshot{unverified}, found)

	issued.SizeBytes = 1 << 30
	issued.CreationNanosecond = nil
	issuedID, err := EncodeSharedVolumeSnapshotID(issued)
	require.NoError(t, err)
	for _, requestedID := range []string{legacy.SnapshotID, issuedID} {
		found, _, err := provider.ListSharedSnapshots(ctx, requestedID, "", 0, "", req.Secrets)
		require.NoError(t, err)
		require.Len(t, found, 1)
		require.Zero(t, found[0].SizeBytes)
		require.Equal(t, requestedID, found[0].SnapshotID)
		require.Equal(t, created, found[0].CreationTime)
		require.True(t, found[0].ReadyToUse)
	}

	snapshots, _, err := provider.ListSharedSnapshots(ctx, "", req.SourceVolumeID, 0, "", req.Secrets)
	require.NoError(t, err)
	capacities := map[string]int64{}
	for _, entry := range snapshots {
		identity, err := DecodeSharedVolumeSnapshotID(entry.SnapshotID)
		require.NoError(t, err)
		require.Zero(t, identity.CreationUnix)
		require.Nil(t, identity.CreationNanosecond)
		require.Zero(t, identity.SizeBytes)
		require.Equal(t, created, entry.CreationTime)
		capacities[identity.SnapshotName] = entry.SizeBytes
		if identity.SnapshotName == "one-csi-snap-legacy" {
			require.NotEqual(t, legacy.SnapshotID, entry.SnapshotID)
			found, next, err := provider.ListSharedSnapshots(ctx, entry.SnapshotID, "", 0, "", nil)
			require.NoError(t, err)
			require.Equal(t, []VolumeSnapshot{{
				SnapshotID: entry.SnapshotID, SourceVolumeID: req.SourceVolumeID,
				CreationTime: time.Unix(0, 0).UTC(), ReadyToUse: false,
			}}, found)
			require.Empty(t, next)
			found, _, err = provider.ListSharedSnapshots(ctx, entry.SnapshotID, "", 0, "", req.Secrets)
			require.NoError(t, err)
			require.Equal(t, []VolumeSnapshot{entry}, found)
		}
	}
	require.Equal(t, map[string]int64{
		"one-csi-snap-large":  1 << 30,
		"one-csi-snap-small":  1 << 29,
		"one-csi-snap-legacy": 0,
	}, capacities)
	snapshotInfo = `{"created_at":"2026-11-23 00:00:00.000000","bytes_quota":1073741824}`
	retry, err = provider.CreateSharedSnapshot(ctx, req.SourceVolumeID, "legacy", req.Secrets)
	require.NoError(t, err)
	require.Equal(t, legacy.SnapshotID, retry.SnapshotID)
	require.EqualValues(t, 1<<30, retry.SizeBytes)
	require.Empty(t, model.mentioning(" fs subvolume info "))
	require.Len(t, model.mentioning("snapshot create"), 1)

	req.SourceVolumeID, req.SourceSnapshotID = "", issuedID
	restored, err := provider.CloneSharedVolume(ctx, req)
	require.NoError(t, err)
	require.NotEmpty(t, restored.VolumeID)
	require.True(t, model.hasSnapshot("one-csi-snap-legacy"))
	require.NoError(t, provider.DeleteSharedSnapshot(ctx, issuedID, req.Secrets))
	require.False(t, model.hasSnapshot("one-csi-snap-legacy"))
}

func TestCephFSSnapshotReplayRequiresCreationTime(t *testing.T) {
	ctx := context.Background()
	model := newCephModel()
	provider := cephFSCloneFixture(t, model)
	req := cephFSCloneRequest(t, nil)
	createdAt := time.Date(2026, 11, 23, 0, 0, 0, 123456000, time.UTC)
	snapshotInfo := `{"created_at":"2026-11-23 00:00:00.123456","bytes_quota":1073741824}`
	model.hook("--format json fs subvolume snapshot info cephfs-prod src one-csi-snap-data --group_name csi", func(context.Context) ([]byte, error, bool) {
		if !model.hasSnapshot("one-csi-snap-data") {
			return nil, nil, false
		}
		return []byte(snapshotInfo), nil, true
	})
	created, err := provider.CreateSharedSnapshot(ctx, req.SourceVolumeID, "data", req.Secrets)
	require.NoError(t, err)
	require.Equal(t, createdAt, created.CreationTime)
	replay, err := provider.CreateSharedSnapshot(ctx, req.SourceVolumeID, "data", req.Secrets)
	require.NoError(t, err)
	require.Equal(t, created.SnapshotID, replay.SnapshotID)

	const identityID = rc4HandlePrefix + "n0"
	listed, _, err := provider.ListSharedSnapshots(ctx, "", req.SourceVolumeID, 0, "", req.Secrets)
	require.NoError(t, err)
	require.Equal(t, []VolumeSnapshot{{
		SnapshotID: identityID, SourceVolumeID: req.SourceVolumeID,
		CreationTime: createdAt, SizeBytes: 1 << 30, ReadyToUse: true,
	}}, listed)
	for _, snapshotID := range []string{created.SnapshotID, identityID} {
		found, _, err := provider.ListSharedSnapshots(ctx, snapshotID, "", 0, "", req.Secrets)
		require.NoError(t, err)
		require.Len(t, found, 1)
		require.Equal(t, snapshotID, found[0].SnapshotID)
		require.Equal(t, createdAt, found[0].CreationTime)
	}

	restore := req
	restore.SourceVolumeID, restore.SourceSnapshotID = "", created.SnapshotID
	for _, providerTime := range []string{"2026-11-23 00:00:00", "unknown"} {
		t.Run(providerTime, func(t *testing.T) {
			snapshotInfo = fmt.Sprintf(`{"created_at":%q,"bytes_quota":2147483648}`, providerTime)
			found, _, err := provider.ListSharedSnapshots(ctx, created.SnapshotID, "", 0, "", req.Secrets)
			require.ErrorContains(t, err, "has no verified fractional creation time")
			require.Empty(t, found)
			require.ErrorContains(t, provider.DeleteSharedSnapshot(ctx, created.SnapshotID, req.Secrets), "has no verified fractional creation time")
			for _, target := range []*cephTarget{nil, {states: []string{"complete"}, source: "one-csi-snap-data", terminalSource: true}} {
				model.target = target
				for _, limit := range []int64{0, 3 << 30} {
					restore.Selection.LimitBytes = limit
					result, err := provider.CloneSharedVolume(ctx, restore)
					require.ErrorContains(t, err, "has no verified fractional creation time")
					require.Nil(t, result)
				}
			}
			model.target = nil
			require.True(t, model.hasSnapshot("one-csi-snap-data"))
			require.Empty(t, model.mentioning("fs subvolume snapshot rm"))
			require.Empty(t, model.mentioning("fs subvolume snapshot clone"))
		})
	}

	snapshotInfo = `{"created_at":"unknown","bytes_quota":1073741824}`
	retry, err := provider.CreateSharedSnapshot(ctx, req.SourceVolumeID, "data", req.Secrets)
	require.ErrorContains(t, err, "has no verified creation time")
	require.Nil(t, retry)
	require.Len(t, model.mentioning("snapshot create"), 1)
	for _, tc := range []struct {
		requested, expected string
		time                time.Time
	}{
		{identityID, identityID, time.Unix(0, 0).UTC()},
		{"", identityID, time.Unix(0, 0).UTC()},
	} {
		found, next, err := provider.ListSharedSnapshots(ctx, tc.requested, req.SourceVolumeID, 0, "", req.Secrets)
		require.NoError(t, err)
		require.Equal(t, []VolumeSnapshot{{
			SnapshotID: tc.expected, SourceVolumeID: req.SourceVolumeID,
			CreationTime: tc.time, SizeBytes: 1 << 30, ReadyToUse: true,
		}}, found)
		require.Empty(t, next)
	}
	for _, tc := range []struct {
		providerTime string
		creationTime time.Time
	}{
		{"2026-11-23 00:00:00.654321", time.Date(2026, 11, 23, 0, 0, 0, 654321000, time.UTC)},
		{"2026-11-23 00:00:01", time.Date(2026, 11, 23, 0, 0, 1, 0, time.UTC)},
	} {
		t.Run(tc.providerTime, func(t *testing.T) {
			snapshotInfo = fmt.Sprintf(`{"created_at":%q,"bytes_quota":2147483648}`, tc.providerTime)
			found, next, err := provider.ListSharedSnapshots(ctx, created.SnapshotID, "", 0, "", req.Secrets)
			require.NoError(t, err)
			require.Empty(t, found)
			require.Empty(t, next)
			for _, snapshotID := range []string{identityID, ""} {
				found, next, err := provider.ListSharedSnapshots(ctx, snapshotID, req.SourceVolumeID, 0, "", req.Secrets)
				require.NoError(t, err)
				require.Equal(t, []VolumeSnapshot{{
					SnapshotID: identityID, SourceVolumeID: req.SourceVolumeID,
					CreationTime: tc.creationTime, SizeBytes: 2 << 30, ReadyToUse: true,
				}}, found)
				require.Empty(t, next)
			}
			require.NoError(t, provider.DeleteSharedSnapshot(ctx, created.SnapshotID, req.Secrets))
			for _, target := range []*cephTarget{nil, {states: []string{"complete"}, source: "one-csi-snap-data", terminalSource: true}} {
				model.target = target
				for _, limit := range []int64{0, 3 << 30} {
					restore.Selection.LimitBytes = limit
					result, err := provider.CloneSharedVolume(ctx, restore)
					require.ErrorIs(t, err, errCephSnapshotIncarnationMismatch)
					require.Nil(t, result)
				}
			}
			model.target = nil
			require.True(t, model.hasSnapshot("one-csi-snap-data"))
			require.Empty(t, model.mentioning("fs subvolume snapshot rm"))
			require.Empty(t, model.mentioning("fs subvolume snapshot clone"))
		})
	}
}

func TestCephFSCredentialedSnapshotLookupRequiresCephReadback(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name, output string
		cause        error
		absent       bool
	}{
		{"authoritative absence", "\nError ENOENT: snapshot 'one-csi-snap-data' does not exist\n", errCephENOENT, true},
		{"authoritative source absence", "Error ENOENT: subvolume 'src' does not exist", errCephENOENT, true},
		{"different snapshot", "Error ENOENT: snapshot 'other' does not exist", errCephENOENT, false},
		{"unnamed snapshot", "Error ENOENT: snapshot does not exist", errCephENOENT, false},
		{"wrong exit status", "Error ENOENT: snapshot 'one-csi-snap-data' does not exist", utilexec.CodeExitError{Err: errors.New("exit status 1"), Code: 1}, false},
		{"missing keyring", "Error ENOENT: keyring not found", errCephENOENT, false},
		{"permission error", "Error EACCES: keyring not found", errors.New("exit status 13"), false},
		{"transport error", "Error ENOTCONN: not connected", errors.New("connection lost"), false},
		{"timed out with partial output", "Error ENOENT: snapshot 'one-csi-snap-data' does not exist", context.DeadlineExceeded, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			model := newCephModel()
			provider := cephFSCloneFixture(t, model)
			req := cephFSCloneRequest(t, nil)
			previous, err := provider.CreateSharedSnapshot(ctx, req.SourceVolumeID, "data", req.Secrets)
			require.NoError(t, err)
			model.hook("--format json fs subvolume snapshot info cephfs-prod src one-csi-snap-data --group_name csi", func(context.Context) ([]byte, error, bool) {
				return []byte(tc.output), tc.cause, true
			})
			found, next, err := provider.ListSharedSnapshots(ctx, previous.SnapshotID, "", 0, "", req.Secrets)
			if tc.absent {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.cause)
			}
			require.Empty(t, found)
			require.Empty(t, next)
		})
	}
}

func TestCephFSSnapshotListingOmitsReservedSeeds(t *testing.T) {
	model := newCephModel()
	model.snapshots[reservedSeed] = true
	model.snapshots["one-csi-snap-user"] = true
	model.snapshots[legacySeed] = true
	p := cephFSCloneFixture(t, model)
	snapshots, _, err := p.ListSharedSnapshots(context.Background(), "", cephFSSourceVolumeID(t), 0, "", map[string]string{cephProvisionerSecretAdminIDKey: "admin", cephProvisionerSecretAdminKeyKey: "key"})
	require.NoError(t, err)
	require.Len(t, snapshots, 2, "user and legacy snapshots are listed; the reserved seed is not")
	require.Empty(t, model.mentioning("snapshot info cephfs-prod src "+reservedSeed))
}

func TestCephFSCloneRefusesRepeatedBackendFieldsOnSelectedRow(t *testing.T) {
	model := newCephModel()
	model.pool = strings.Replace(fmt.Sprintf(cephFSCloneDatastoreXML, 300, 300),
		"<SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP>csi</SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP>",
		"<SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP>other</SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP><SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP>csi</SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP>", 1)
	p := cephFSCloneFixture(t, model)
	_, err := p.CloneSharedVolume(context.Background(), cephFSCloneRequest(t, nil))
	require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
	require.Empty(t, model.commands)
}

func TestCephFSInventoryValidationDoesNotCreateAdoptOrReclaim(t *testing.T) {
	ctx := context.Background()
	model := newCephModel()
	p := cephFSCloneFixture(t, model)
	secrets := map[string]string{"adminID": "fixture-admin", "adminKey": "fixture-key"}
	selection := DatastoreSelectionConfig{Identifiers: []string{"300"}, AllowedTypes: []string{"cephfs"},
		Policy: DatastoreSelectionPolicyOrdered, ValidationClaimUID: "validation-claim"}
	for _, params := range []map[string]string{nil, {"sharedFilesystemPath": "/kubernetes/application"}} {
		result, err := p.CreateSharedVolume(ctx, SharedVolumeRequest{
			Name: "pvc-validation-claim", SizeBytes: 1024, Secrets: secrets, Selection: selection, Parameters: params,
		})
		require.ErrorIs(t, err, ErrCephFSInventoryValidationDisabled)
		require.Nil(t, result)
	}
	clone := cephFSCloneRequest(t, nil)
	clone.Selection = selection
	result, err := p.CloneSharedVolume(ctx, clone)
	require.ErrorIs(t, err, ErrCephFSInventoryValidationDisabled)
	require.Nil(t, result)

	require.Empty(t, model.commands)
}

func TestCephFSRegistrationAcceptsMonitorMembershipReordering(t *testing.T) {
	model := newCephModel()
	model.poolReply = func(read int, rows string) string {
		if read > 1 {
			return strings.Replace(rows, "mon1,mon2", "mon2,mon1,mon1", 1)
		}
		return rows
	}
	p := cephFSCloneFixture(t, model)
	req := SharedVolumeRequest{
		Name: "application", Parameters: map[string]string{"sharedFilesystemPath": "/kubernetes/application"},
		Selection: DatastoreSelectionConfig{
			Identifiers: []string{"300"}, AllowedTypes: []string{"cephfs"}, Policy: DatastoreSelectionPolicyOrdered,
		},
	}
	result, err := p.CreateSharedVolume(context.Background(), req)
	require.NoError(t, err)
	require.Equal(t, "/kubernetes/application", result.Metadata.Subpath)
	require.Empty(t, model.commands)
}

func TestCephFSClonePreservesSeedWhenProviderBackingChangesBeforeResize(t *testing.T) {
	model := newCephModel()
	p := cephFSCloneFixture(t, model)
	model.hook(cloneState, func(context.Context) ([]byte, error, bool) {
		model.mu.Lock()
		defer model.mu.Unlock()
		if model.target != nil {
			model.pool = strings.Replace(fmt.Sprintf(cephFSCloneDatastoreXML, 300, 300), "mon1,mon2", "new-mon", 1)
		}
		return nil, nil, false
	})
	req := cephFSCloneRequest(t, nil)
	req.SizeBytes = 2 << 30
	_, err := p.CloneSharedVolume(context.Background(), req)
	require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
	require.Equal(t, 1, model.count(cloneStart))
	require.Empty(t, model.mentioning("fs subvolume resize"))
	require.Zero(t, model.count(seedRemove))
	require.True(t, model.hasSnapshot(reservedSeed))
}

func TestCephFSCreateAndRegistrationRejectRepointedDatastore(t *testing.T) {
	for _, static := range []bool{false, true} {
		t.Run(fmt.Sprintf("static=%t", static), func(t *testing.T) {
			model := newCephModel()
			model.poolReply = func(read int, rows string) string {
				if read == 2 {
					return strings.Replace(rows, "mon1,mon2", "new-mon", 1)
				}
				return rows
			}
			p := cephFSCloneFixture(t, model)
			req := SharedVolumeRequest{
				Name: "fixture", SizeBytes: 1024,
				Secrets: map[string]string{"adminID": "fixture-admin", "adminKey": "fixture-key"},
				Selection: DatastoreSelectionConfig{
					Identifiers: []string{"300"}, AllowedTypes: []string{"cephfs"}, Policy: DatastoreSelectionPolicyOrdered,
				},
			}
			if static {
				req.Parameters = map[string]string{"sharedFilesystemPath": "/kubernetes/application"}
			}
			result, err := p.CreateSharedVolume(context.Background(), req)
			require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
			require.Nil(t, result)
			require.Empty(t, model.mentioning("fs subvolume"))
		})
	}
}

func TestCephFSExpandUsesExistingDisabledBacking(t *testing.T) {
	for _, changed := range []bool{false, true} {
		t.Run(fmt.Sprintf("backing-changed=%t", changed), func(t *testing.T) {
			model := newCephModel()
			model.hook("fs subvolume resize cephfs-prod src 2097152 --group_name csi --no_shrink", func(context.Context) ([]byte, error, bool) {
				model.subvolumes["src"] = 2 << 20
				return nil, nil, true
			})
			model.poolReply = func(read int, rows string) string {
				rows = strings.ReplaceAll(rows, "<STATE>0</STATE>", "<STATE>1</STATE>")
				if changed && read == 2 {
					rows = strings.Replace(rows, "mon1,mon2", "new-mon", 1)
				}
				return rows
			}
			provider := cephFSCloneFixture(t, model)
			req := cephFSCloneRequest(t, nil)
			size, err := provider.ExpandSharedVolume(context.Background(), req.SourceVolumeID, 2<<20, req.Secrets)
			if changed {
				require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
				require.Empty(t, model.mentioning("fs subvolume resize"))
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, 2<<20, size)
			require.Equal(t, 1, model.count("fs subvolume resize cephfs-prod src 2097152 --group_name csi --no_shrink"))
		})
	}
}

func TestCephFSCreateAndRegistrationRecheckHoldAfterProviderRead(t *testing.T) {
	for _, static := range []bool{false, true} {
		t.Run(fmt.Sprintf("static=%t", static), func(t *testing.T) {
			model := newCephModel()
			var held atomic.Bool
			model.poolReply = func(read int, rows string) string {
				if read == 2 {
					held.Store(true)
				}
				return rows
			}
			p := cephFSCloneFixture(t, model)
			denied := errors.New("datastore 300 entered maintenance")
			req := SharedVolumeRequest{
				Name: "pvc-fixture", SizeBytes: 1024,
				Secrets: map[string]string{"adminID": "admin", "adminKey": "key"},
				Selection: DatastoreSelectionConfig{
					Identifiers: []string{"300"}, AllowedTypes: []string{"cephfs"},
					Authorize: func(_ context.Context, ids ...int) error {
						require.Equal(t, []int{300}, ids)
						if held.Load() {
							return denied
						}
						return nil
					},
				},
			}
			if static {
				req.Parameters = map[string]string{sharedFilesystemPathParam: "/kubernetes/static"}
			}
			result, err := p.CreateSharedVolume(context.Background(), req)
			require.ErrorIs(t, err, denied)
			require.Nil(t, result)
			require.Empty(t, model.commands)
		})
	}
}

func TestCephFSSeedRechecksBothHoldsAfterProviderRead(t *testing.T) {
	for _, heldDatastore := range []int{300, 301} {
		t.Run(fmt.Sprint(heldDatastore), func(t *testing.T) {
			model := newCephModel()
			model.pool = fmt.Sprintf(cephFSCloneDatastoreXML, 300, 300) + fmt.Sprintf(cephFSCloneDatastoreXML, 301, 301)
			var held atomic.Bool
			model.poolReply = func(_ int, rows string) string {
				if model.count(seedInfo) > 0 {
					held.Store(true)
				}
				return rows
			}
			p := cephFSCloneFixture(t, model)
			denied := fmt.Errorf("datastore %d entered maintenance", heldDatastore)
			req := cephFSCloneRequest(t, nil)
			req.Selection.Authorize = func(_ context.Context, ids ...int) error {
				if held.Load() {
					require.Equal(t, []int{301, 300}, ids)
					for _, id := range ids {
						if id == heldDatastore {
							return denied
						}
					}
				}
				return nil
			}
			req.Selection.Identifiers = []string{"301"}
			_, err := p.CloneSharedVolume(context.Background(), req)
			require.ErrorIs(t, err, denied)
			require.Zero(t, model.count(seedCreate))
			require.Zero(t, model.count(cloneStart))
		})
	}
}
