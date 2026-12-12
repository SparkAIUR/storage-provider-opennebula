package opennebula

import (
	"fmt"
	"testing"

	gocaerrors "github.com/OpenNebula/one/src/oca/go/src/goca/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func requirePhase1Reason(t *testing.T, err error, reason string) {
	t.Helper()
	details := status.Convert(err).Details()
	require.Len(t, details, 1)
	require.Equal(t, reason, details[0].(*errdetails.ErrorInfo).Reason)
}

func TestPhase1DetachEvidence(t *testing.T) {
	for _, tc := range []struct {
		reason string
		lcm    int
		extra  string
		code   codes.Code
	}{
		{"size_prev", 3, "<SIZE_PREV>64</SIZE_PREV>", codes.FailedPrecondition},
		{"resize_pending", 3, "<RESIZE>YES</RESIZE>", codes.FailedPrecondition},
		{"vm_state", 0, "", codes.FailedPrecondition},
		{"hotplug_busy", 17, "", codes.FailedPrecondition},
		{"disk_not_unique", 3, "</DISK><DISK><IMAGE_ID>7</IMAGE_ID><DISK_ID>3</DISK_ID>", codes.Unavailable},
		{"serial_mismatch", 3, "<SERIAL>onecsi-8</SERIAL>", codes.Unavailable},
		{"capacity_unverified", 3, "", codes.FailedPrecondition},
		{"vm_info_error", 3, "", codes.Unavailable},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				switch method {
				case "one.vmpool.info":
					return true, "<VM_POOL><VM><ID>11</ID><NAME>node-a</NAME></VM></VM_POOL>", 0
				case "one.imagepool.info":
					return true, "<IMAGE_POOL><IMAGE><ID>7</ID><NAME>vol-7</NAME></IMAGE></IMAGE_POOL>", 0
				case "one.image.info":
					return true, "<IMAGE><ID>7</ID><NAME>vol-7</NAME><STATE>8</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><RUNNING_VMS>1</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS><ID>11</ID></VMS></IMAGE>", 0
				case "one.vm.info":
					if tc.reason == "vm_info_error" {
						return false, "provider-private", 0x800
					}
					size := 256
					if tc.reason == "hotplug_busy" {
						size = 0
					}
					return true, fmt.Sprintf("<VM><ID>11</ID><NAME>node-a</NAME><STATE>3</STATE><LCM_STATE>%d</LCM_STATE><TEMPLATE><DISK><IMAGE_ID>7</IMAGE_ID><DISK_ID>2</DISK_ID><TARGET>vdb</TARGET><SIZE>%d</SIZE>%s</DISK></TEMPLATE></VM>", tc.lcm, size, tc.extra), 0
				default:
					t.Errorf("unexpected %s", method)
					return false, "unexpected", 0x800
				}
			})
			err := p.DetachVolume(t.Context(), "vol-7", "node-a")
			require.Equal(t, tc.code, status.Code(err))
			require.Equal(t, "detach disk identity or completed capacity is unverified", status.Convert(err).Message())
			requirePhase1Reason(t, err, tc.reason)
		})
	}
}

func TestPhase1AttachImageAlreadyInUse(t *testing.T) {
	for _, id := range []int{7, 77} {
		t.Run(fmt.Sprint(id), func(t *testing.T) {
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				switch method {
				case "one.vmpool.info":
					return true, "<VM_POOL><VM><ID>11</ID><NAME>node-a</NAME></VM></VM_POOL>", 0
				case "one.imagepool.info":
					return true, "<IMAGE_POOL><IMAGE><ID>7</ID><NAME>vol-7</NAME></IMAGE></IMAGE_POOL>", 0
				case "one.image.info":
					return true, "<IMAGE><ID>7</ID><NAME>vol-7</NAME><STATE>8</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><DATASTORE_ID>100</DATASTORE_ID><RUNNING_VMS>1</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS><ID>42</ID></VMS></IMAGE>", 0
				case "one.datastorepool.info":
					return true, "<DATASTORE_POOL><DATASTORE><ID>100</ID><NAME>images</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE></DATASTORE><DATASTORE><ID>0</ID><NAME>system</NAME><TYPE>SYSTEM</TYPE><TM_MAD>ssh</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>", 0
				case "one.vm.info":
					return true, "<VM><ID>11</ID><NAME>node-a</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE/><HISTORY_RECORDS><HISTORY><SEQ>0</SEQ><DS_ID>0</DS_ID></HISTORY></HISTORY_RECORDS></VM>", 0
				case "one.vm.attach":
					return false, fmt.Sprintf("[one.vm.attach] Cannot acquire image %d, it is persistent and already in use", id), 0x800
				default:
					t.Errorf("unexpected %s", method)
					return false, "unexpected", 0x800
				}
			})
			err := p.AttachVolume(t.Context(), "vol-7", "node-a", false, nil)
			var cause *gocaerrors.ResponseError
			require.ErrorAs(t, err, &cause)
			if id != 7 {
				require.NotEqual(t, codes.FailedPrecondition, status.Code(err))
				return
			}
			require.Equal(t, codes.FailedPrecondition, status.Code(err))
			var conflict *ImageInUseError
			require.ErrorAs(t, err, &conflict)
			require.Equal(t, []int{42}, conflict.ObservedOwners)
			requirePhase1Reason(t, err, "image_already_in_use")
			require.ErrorContains(t, err, "image 7")
			require.ErrorContains(t, err, "VM 11")
			require.ErrorContains(t, err, "42")
		})
	}
}
