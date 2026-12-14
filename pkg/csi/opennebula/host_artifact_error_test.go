package opennebula

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAttachHostArtifactErrorFreshness(t *testing.T) {
	const conflict = "lvcreate: lv-one-11-2 already exists"
	const refused = "attach refused"
	for _, tc := range []struct {
		name, before, after, cause string
		want                       bool
	}{
		{"unchanged", " " + conflict, conflict, refused, false},
		{"old ctime", "", "[Mon Dec 12 00:20:26 2005] " + conflict, refused, false},
		{"old ISO", "", "Error 2005-12-12 00:20:26 " + conflict, refused, false},
		{"old offset", "", "2005-12-12T00:20:26.123-06:00 " + conflict, refused, false},
		{"new", "previous", conflict, refused, true},
		{"fresh", "", time.Now().UTC().Format(time.RFC3339) + " " + conflict, refused, true},
		{"direct cause", conflict, conflict, conflict, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var attempted atomic.Bool
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				switch method {
				case "one.vmpool.info":
					return true, "<VM_POOL><VM><ID>11</ID><NAME>node-a</NAME></VM></VM_POOL>", 0
				case "one.imagepool.info":
					return true, "<IMAGE_POOL><IMAGE><ID>7</ID><NAME>vol-7</NAME></IMAGE></IMAGE_POOL>", 0
				case "one.image.info":
					return true, "<IMAGE><ID>7</ID><NAME>vol-7</NAME><STATE>1</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><DATASTORE_ID>100</DATASTORE_ID><RUNNING_VMS>0</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS/></IMAGE>", 0
				case "one.datastorepool.info":
					return true, "<DATASTORE_POOL><DATASTORE><ID>100</ID><NAME>images</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>fs_lvm_ssh</TM_MAD><STATE>0</STATE><TEMPLATE><COMPATIBLE_SYS_DS>0</COMPATIBLE_SYS_DS></TEMPLATE></DATASTORE><DATASTORE><ID>0</ID><NAME>system</NAME><TYPE>SYSTEM</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>", 0
				case "one.vm.info":
					message := tc.before
					if attempted.Load() {
						message = tc.after
					}
					return true, fmt.Sprintf("<VM><ID>11</ID><NAME>node-a</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE/><HISTORY_RECORDS><HISTORY><SEQ>0</SEQ><DS_ID>0</DS_ID><HID>5</HID><HOSTNAME>h1</HOSTNAME></HISTORY></HISTORY_RECORDS><USER_TEMPLATE><ERROR>%s</ERROR></USER_TEMPLATE></VM>", message), 0
				case "one.vm.attach":
					attempted.Store(true)
					return false, tc.cause, 0x800
				default:
					return false, "unexpected " + method, 0x800
				}
			})
			err := p.AttachVolume(t.Context(), "vol-7", "node-a", false, nil)
			require.True(t, attempted.Load(), "%v", err)
			if !tc.want {
				require.ErrorContains(t, err, tc.cause)
			}
			_, ok := AsHostArtifactConflictError(err)
			require.Equal(t, tc.want, ok, "%v", err)
		})
	}
}

func TestQuarantineRecovered(t *testing.T) {
	target := HostArtifactAttachmentTarget{VolumeHandle: "volume-test", NodeName: "node-test", ImageID: 7, VMID: 11, DiskID: 2}
	for _, tc := range []struct {
		name    string
		change  func(*retentionProtocolCase)
		healthy bool
	}{
		{"clean attachment", nil, true},
		{"nonrunning", func(c *retentionProtocolCase) { c.lcmState = 0 }, false},
		{"wrong VM", func(c *retentionProtocolCase) { c.vmID = 12 }, false},
		{"wrong slot", func(c *retentionProtocolCase) { c.diskID = 3 }, false},
		{"read error", func(c *retentionProtocolCase) { c.failMethod = "one.vm.info" }, false},
		{"conflict", func(c *retentionProtocolCase) { c.imageOwners = "<ID>12</ID>" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, mutations := retentionProtocolFixture(t, tc.change)
			require.Equal(t, tc.healthy, p.QuarantineRecovered(t.Context(), target))
			require.Zero(t, mutations.Load())
		})
	}
	for _, running := range []bool{false, true} {
		t.Run(fmt.Sprintf("ready running=%v", running), func(t *testing.T) {
			target := target
			lcm := 0
			if running {
				lcm = 3
			}
			info := fmt.Sprintf("<VM><ID>11</ID><NAME>node-test</NAME><STATE>3</STATE><LCM_STATE>%d</LCM_STATE><TEMPLATE/></VM>", lcm)
			const image = "<IMAGE><ID>7</ID><NAME>volume-test</NAME><STATE>1</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><RUNNING_VMS>0</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS/></IMAGE>"
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				switch method {
				case "one.vmpool.info", "one.vmpool.infoextended":
					return true, "<VM_POOL>" + info + "</VM_POOL>", 0
				case "one.vm.info":
					return true, info, 0
				case "one.imagepool.info":
					return true, "<IMAGE_POOL>" + image + "</IMAGE_POOL>", 0
				case "one.image.info":
					return true, image, 0
				default:
					return false, "unexpected " + method, 0x800
				}
			})
			require.False(t, p.QuarantineRecovered(t.Context(), target))
			target.VMID, target.DiskID, target.ImageID = 0, 0, 0
			require.Equal(t, running, p.QuarantineRecovered(t.Context(), target))
		})
	}
}

func TestVMErrorClockSkew(t *testing.T) {
	started := time.Date(2026, 12, 12, 0, 20, 31, 0, time.UTC)
	for _, stamp := range []string{"Mon Dec 12 00:20:26 2026", "2026-12-12T00:20:26Z", "Sat, 12 Dec 2026 01:20:26 +0100"} {
		require.True(t, currentVMError(stamp+" lvcreate", "", started))
		require.False(t, currentVMError(stamp+" lvcreate", "", started.Add(time.Nanosecond)))
	}
}
