package opennebula

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestResolveNodeVMIDFromOnePoolObservation(t *testing.T) {
	for _, tc := range []struct {
		name, rows, path string
		id               int
		wantErr          error
	}{
		{"exact-first", "<VM><ID>17</ID><NAME>node-test</NAME></VM><VM><ID>18</ID><NAME>NODE-TEST</NAME></VM>", VMResolutionByName, 17, nil},
		{"unique-case-folded", "<VM><ID>17</ID><NAME>NODE-TEST</NAME></VM>", VMResolutionPoolExactMatch, 17, nil},
		{"missing", "<VM><ID>18</ID><NAME>other</NAME></VM>", VMResolutionNotFound, -1, &VMNotFoundError{}},
		{"ambiguous", "<VM><ID>17</ID><NAME>NODE-TEST</NAME></VM><VM><ID>19</ID><NAME>Node-Test</NAME></VM>", VMResolutionDuplicateMatch, -1, &VMDuplicateNameError{}},
		{"malformed-selected", "<VM><ID>17</ID><NAME>node-test</NAME><NAME>other</NAME></VM>", VMResolutionNotFound, -1, ErrConflictingAttachmentEvidence},
		{"malformed-unrelated", "<VM><ID>17</ID><NAME>node-test</NAME></VM><VM><ID>19</ID><NAME>other</NAME><LCM_STATE>bad</LCM_STATE></VM>", VMResolutionByName, 17, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				require.Equal(t, "one.vmpool.info", method)
				calls.Add(1)
				return true, "<VM_POOL>" + tc.rows + "</VM_POOL>", 0
			})
			id, path, err := ResolveNodeVMID(context.Background(), p.ctrl, "node-test")
			switch tc.wantErr.(type) {
			case *VMNotFoundError:
				require.ErrorAs(t, err, new(*VMNotFoundError))
			case *VMDuplicateNameError:
				require.ErrorAs(t, err, new(*VMDuplicateNameError))
			default:
				require.ErrorIs(t, err, tc.wantErr)
			}
			require.Equal(t, tc.id, id)
			require.Equal(t, tc.path, path)
			require.EqualValues(t, 1, calls.Load())
		})
	}
}

func TestResolveNodeVMIDPropagatesTransportAndContextErrorsImmediately(t *testing.T) {
	t.Run("nil controller", func(t *testing.T) {
		id, path, err := ResolveNodeVMID(context.Background(), nil, "node-test")
		require.Error(t, err)
		require.Equal(t, -1, id)
		require.Equal(t, VMResolutionNotFound, path)
	})

	t.Run("provider error stops after single pool call", func(t *testing.T) {
		var calls atomic.Int32
		p := lifecycleFixture(t, func(method string) (bool, string, int) {
			calls.Add(1)
			return false, "xmlrpc unavailable", 0x200
		})
		id, path, err := ResolveNodeVMID(context.Background(), p.ctrl, "node-test")
		require.Error(t, err)
		require.Equal(t, -1, id)
		require.Equal(t, VMResolutionNotFound, path)
		require.EqualValues(t, 1, calls.Load())
	})

	t.Run("canceled context returns immediately", func(t *testing.T) {
		var calls atomic.Int32
		p := lifecycleFixture(t, func(method string) (bool, string, int) {
			calls.Add(1)
			return true, "<VM_POOL/>", 0
		})
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		id, path, err := ResolveNodeVMID(ctx, p.ctrl, "node-test")
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, -1, id)
		require.Equal(t, VMResolutionNotFound, path)
		require.Zero(t, calls.Load())
	})
}

func TestInventoryExtendedProjectionMatchesFullHistory(t *testing.T) {
	const start = `<VM><ID>125</ID><NAME>hplsvcw03</NAME><STATE>3</STATE><LCM_STATE>17</LCM_STATE><LAST_POLL>12345</LAST_POLL>
<TEMPLATE><OS><ARCH>x86_64</ARCH><MACHINE>pc-q35-9.0</MACHINE><SD_DISK_BUS>scsi</SD_DISK_BUS></OS>
<FEATURES><VIRTIO_SCSI_QUEUES>4</VIRTIO_SCSI_QUEUES></FEATURES><CONTEXT><TARGET>hda</TARGET></CONTEXT>
<RAW><TYPE>kvm</TYPE><DATA><![CDATA[<controller type='scsi' model='virtio-scsi'/>]]></DATA></RAW>`
	var template strings.Builder
	template.WriteString(start)
	for i := 0; i < 11; i++ {
		flag := "NO"
		if i == 6 {
			flag = "YES"
		}
		fmt.Fprintf(&template, "<DISK><DISK_ID>%d</DISK_ID><IMAGE_ID>%d</IMAGE_ID><TARGET>sd%c</TARGET><ATTACH>%s</ATTACH></DISK>", i, i+301, 'a'+i, flag)
	}
	template.WriteString("</TEMPLATE><HISTORY_RECORDS>")
	const current = "<HISTORY><SEQ>8878</SEQ><DS_ID>0</DS_ID><HID>9</HID><HOSTNAME>hv9</HOSTNAME></HISTORY></HISTORY_RECORDS></VM>"
	var full strings.Builder
	full.WriteString(template.String())
	padding := strings.Repeat("x", 500)
	for i := 0; i < 8878; i++ {
		fmt.Fprintf(&full, "<HISTORY><SEQ>%d</SEQ><DS_ID>104</DS_ID><HID>2</HID><HOSTNAME>hv2</HOSTNAME><VM_MAD>%s</VM_MAD></HISTORY>", i, padding)
	}
	full.WriteString(current)
	fullVM, err := decodeVMInfo([]byte(full.String()), 125, vmState|vmDisks|vmHistory)
	require.NoError(t, err)
	vm, err := DecodeInventoryPoolObservation([]byte("<VM_POOL>"+template.String()+current+"</VM_POOL>"), 125, "hplsvcw03")
	require.NoError(t, err)
	require.Equal(t, fullVM, vm)
	require.Len(t, vm.Template.GetDisks(), 11)
	require.Equal(t, 0, vm.HistoryRecords[0].DSID)
	require.Equal(t, "hv9", vm.HistoryRecords[0].Hostname)
	scsi := InspectVMVirtioSCSI(vm)
	require.True(t, scsi.HasRawVirtioSCSIController && scsi.HasVirtioSCSIController && scsi.IsQ35 && scsi.LegacyContextHDA)
	require.Equal(t, "4", scsi.VirtioSCSIQueues)
	require.Equal(t, "x86_64", scsi.Arch)
	now := func() time.Time { return time.Unix(45678, 0) }
	obs := BuildHotplugObservation(vm.Name, vm, now)
	require.Equal(t, BuildHotplugObservation(vm.Name, fullVM, now), obs)
	require.Equal(t, "attach", obs.Operation)
	require.Equal(t, "sdg", obs.DiskTarget)
}

func TestInventoryPoolRejectsAmbiguousEvidence(t *testing.T) {
	const history = "<HISTORY><SEQ>1</SEQ><DS_ID>0</DS_ID><HID>9</HID><HOSTNAME>hv9</HOSTNAME></HISTORY>"
	const row = "<VM><ID>125</ID><NAME>node</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE/><HISTORY_RECORDS>" + history + "</HISTORY_RECORDS></VM>"
	pool := func(rows string) string { return "<VM_POOL>" + rows + "</VM_POOL>" }
	for _, body := range []string{row, pool(""), pool(row + row), pool(row + "<EXTRA/>"), pool(row) + "<VM/>", pool(strings.Replace(row, history, history+history, 1))} {
		_, err := DecodeInventoryPoolObservation([]byte(body), 125, "node")
		require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
	}
	for _, pair := range [][2]string{
		{"125", "124"}, {"node", "other"}, {"<ID>", "<ID>125</ID><ID>"}, {"<NAME>", "<NAME>node</NAME><NAME>"},
		{"<STATE>3", "<STATE>6"}, {"<TEMPLATE/>", ""}, {"<TEMPLATE/>", "<TEMPLATE/><TEMPLATE/>"},
		{"<SEQ>1", "<SEQ>bad"}, {"<DS_ID>0", "<DS_ID>-1"}, {"<DS_ID>0", "<DS_ID>0</DS_ID><DS_ID>0"},
		{"<HID>9", "<HID>9</HID><HID>8"}, {"<HOSTNAME>hv9", "<HOSTNAME><NAME/>"},
	} {
		_, err := DecodeInventoryPoolObservation([]byte(pool(strings.Replace(row, pair[0], pair[1], 1))), 125, "node")
		require.ErrorIs(t, err, ErrConflictingAttachmentEvidence, "%v", pair)
	}
}
