package opennebula

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// Literal one.system.version replies. Only the audited patches are admitted;
// adjacent patches and every non-canonical spelling of an admitted patch are denied.
var replacementAttachVersionCases = []struct {
	version  string
	admitted bool
}{
	{"7.4.0", true}, {"7.4.2", true}, {"7.4.2-1", true}, {"7.4.2-2", true}, {"7.4.2-10", true},
	{"7.4.0-1", false}, {"7.4.1-1", false}, {"7.4.3-1", false},
	{"7.4.2-0", false}, {"7.4.2-01", false}, {"7.4.2-", false}, {"7.4.2-1-2", false},
	{"7.4.2-1+vendor", false}, {"7.4.2-1rc1", false}, {" 7.4.2-1", false}, {"7.4.2-1 ", false}, {"7.4.2-1\n", false},
	{"7.4.2-18446744073709551616", false},
	{"7.4.1", false}, {"7.4.3", false}, {"7.4.20", false}, {"7.4.02", false}, {"7.4.00", false},
	{"7.4", false}, {"7.4.2.0", false}, {"7.4.0.2", false}, {"7.5.2", false}, {"7.3.2", false}, {"8.4.2", false},
	{"7.4.2-ee", false}, {"7.4.2-rc.1", false}, {"7.4.2+vendor", false}, {"7.4.2 (EE)", false},
	{"OpenNebula 7.4.2", false}, {"v7.4.2", false}, {" 7.4.2", false}, {"7.4.2 ", false}, {"7.4.2\n", false},
	{"7.4.O", false}, {"", false},
}

type replacementVersionWire struct {
	mu           sync.Mutex
	calls        []string
	version      string
	versionFault bool
	attached     bool
	marker       string
	// vmAbsent models a retired destination VM: no pool row and a typed
	// NO_EXISTS reply from one.vm.info.
	vmAbsent bool
}

func (w *replacementVersionWire) methods() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.calls)
}

func replacementVersionFixture(t *testing.T, wire *replacementVersionWire) *PersistentDiskVolumeProvider {
	t.Helper()
	image := `<IMAGE><ID>7</ID><NAME>volume-test</NAME><STATE>1</STATE><SIZE>1024</SIZE><PERSISTENT>1</PERSISTENT><DATASTORE_ID>124</DATASTORE_ID><RUNNING_VMS>0</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS/><TEMPLATE/></IMAGE>`
	disks := `<DISK><DISK_ID>0</DISK_ID><IMAGE_ID>3</IMAGE_ID><TARGET>vda</TARGET><SIZE>1024</SIZE></DISK>`
	if wire.attached {
		image = `<IMAGE><ID>7</ID><NAME>volume-test</NAME><STATE>8</STATE><SIZE>1024</SIZE><PERSISTENT>1</PERSISTENT><DATASTORE_ID>124</DATASTORE_ID><RUNNING_VMS>1</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS><ID>11</ID></VMS><TEMPLATE/></IMAGE>`
		disks += `<DISK><DISK_ID>1</DISK_ID><IMAGE_ID>7</IMAGE_ID><TARGET>vdb</TARGET><SIZE>1024</SIZE><SERIAL>onecsi-7</SERIAL><TM_MAD>ceph</TM_MAD>`
		if wire.marker != "" {
			disks += "<CSI_ATTACH_ATTEMPT>" + wire.marker + "</CSI_ATTACH_ATTEMPT>"
		}
		disks += "</DISK>"
	}
	vm := "<VM><ID>11</ID><NAME>node-test</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE>" + disks + "</TEMPLATE></VM>"
	const datastore = `<DATASTORE><ID>124</ID><TYPE>IMAGE</TYPE><DS_MAD>ceph</DS_MAD><TM_MAD>ceph</TM_MAD><DISK_TYPE></DISK_TYPE><TEMPLATE><TYPE></TYPE><DISK_TYPE>RBD</DISK_TYPE></TEMPLATE></DATASTORE>`
	return lifecycleFixture(t, func(method string) (bool, string, int) {
		wire.mu.Lock()
		defer wire.mu.Unlock()
		wire.calls = append(wire.calls, method)
		switch method {
		case "one.system.version":
			if wire.versionFault {
				return false, "version unavailable", 0x200
			}
			return true, wire.version, 0
		case "one.imagepool.info":
			return true, "<IMAGE_POOL>" + image + "</IMAGE_POOL>", 0
		case "one.image.info":
			return true, image, 0
		case "one.vmpool.info", "one.vmpool.infoextended":
			if wire.vmAbsent {
				return true, "<VM_POOL/>", 0
			}
			return true, "<VM_POOL>" + vm + "</VM_POOL>", 0
		case "one.vm.info":
			if wire.vmAbsent {
				return false, "[one.vm.info] Error getting virtual machine [11].", 0x400
			}
			return true, vm, 0
		case "one.datastorepool.info":
			return true, "<DATASTORE_POOL>" + datastore + "</DATASTORE_POOL>", 0
		default:
			t.Errorf("unexpected provider method %s", method)
			return false, "unexpected operation", 0x800
		}
	})
}

// Each version-pinned inspector reads the provider version first. An
// unlisted or unreadable version denies with conflicting evidence after that
// single read; an admitted patch proceeds to the ordinary read-only proof.
func TestReplacementAttachVersionGate(t *testing.T) {
	inspectors := []struct {
		name     string
		vmAbsent bool
		run      func(context.Context, *PersistentDiskVolumeProvider) error
	}{
		{"settled absence before attach", false, func(ctx context.Context, p *PersistentDiskVolumeProvider) error {
			disk, err := p.InspectReplacementAttach(ctx, "volume-test", "node-test", 7, 11, "")
			if err == nil && disk != nil {
				return fmt.Errorf("unexpected attached disk %+v", disk)
			}
			return err
		}},
		{"destination disk absence", false, func(ctx context.Context, p *PersistentDiskVolumeProvider) error {
			return p.VerifyReplacementDestinationAbsent(ctx, "volume-test", "node-test", 7, 11, 12)
		}},
		{"retired replacement source", true, func(ctx context.Context, p *PersistentDiskVolumeProvider) error {
			return p.VerifyRetiredReplacementSource(ctx, "volume-test", "node-test", 7, 11, 0, "")
		}},
	}
	for _, inspector := range inspectors {
		for _, tc := range replacementAttachVersionCases {
			t.Run(fmt.Sprintf("%s/%q", inspector.name, tc.version), func(t *testing.T) {
				wire := &replacementVersionWire{version: tc.version, vmAbsent: inspector.vmAbsent}
				p := replacementVersionFixture(t, wire)
				err := inspector.run(context.Background(), p)
				calls := wire.methods()
				require.NotEmpty(t, calls)
				require.Equal(t, "one.system.version", calls[0], "the version is read before any other evidence")
				if tc.admitted {
					require.NoError(t, err)
					require.Greater(t, len(calls), 1, "an admitted patch continues to provider evidence")
					return
				}
				require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
				require.Equal(t, []string{"one.system.version"}, calls, "a denied patch stops at the version read")
			})
		}
		t.Run(inspector.name+"/version lookup failure", func(t *testing.T) {
			wire := &replacementVersionWire{version: "7.4.2", versionFault: true, vmAbsent: inspector.vmAbsent}
			p := replacementVersionFixture(t, wire)
			err := inspector.run(context.Background(), p)
			require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
			require.Equal(t, []string{"one.system.version"}, wire.methods())
		})
	}
}

// A marked-attempt readback is version-pinned too: an admitted patch still
// needs the ordinary proof, so the gate cannot substitute for evidence.
func TestReplacementAttachAdmittedVersionStillRequiresProof(t *testing.T) {
	const pendingAttempt = "pending-attempt"
	for _, version := range []string{"7.4.0", "7.4.2", "7.4.2-1"} {
		t.Run(version, func(t *testing.T) {
			for _, tc := range []struct {
				name   string
				marker string
			}{
				{name: "matching marker", marker: pendingAttempt},
				{name: "missing marker"},
				{name: "mismatched marker", marker: "different-attempt"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					p := replacementVersionFixture(t, &replacementVersionWire{
						version: version, attached: true, marker: tc.marker,
					})
					disk, err := p.InspectReplacementAttach(context.Background(), "volume-test", "node-test", 7, 11, pendingAttempt)
					if tc.marker == pendingAttempt {
						require.NoError(t, err)
						require.Equal(t, &VolumeDiskRecord{
							NodeName: "node-test", NodeID: 11, DiskID: 1, Target: "vdb",
							Serial: "onecsi-7", ReplacementMarked: true,
						}, disk)
						return
					}
					require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
					require.Nil(t, disk)
				})
			}

			wire := &replacementVersionWire{version: version}
			p := replacementVersionFixture(t, wire)
			_, err := p.InspectReplacementAttach(context.Background(), "volume-test", "node-test", 8, 11, pendingAttempt)
			require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
			require.Error(t, p.VerifyAcceptedReplacementDetach(context.Background(), "volume-test", "node-test", 7, 12, "node-test"))
			require.Error(t, p.VerifyReplacementDestinationAbsent(context.Background(), "volume-test", "node-test", 7, 11, 11),
				"a destination equal to its source is never absent evidence")
		})
	}
}
