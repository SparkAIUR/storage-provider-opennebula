package opennebula

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/OpenNebula/one/src/oca/go/src/goca"
	"github.com/stretchr/testify/require"
)

type failedRPCTransport struct {
	calls, closes, detaches int
}

func (tr *failedRPCTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	tr.calls++
	data, err := io.ReadAll(req.Body)
	_ = req.Body.Close()
	if err != nil {
		return nil, err
	}
	if strings.Contains(string(data), "one.vm.detach") {
		tr.detaches++
	}
	return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: tr}, nil
}
func (*failedRPCTransport) Read([]byte) (int, error) { return 0, io.EOF }
func (tr *failedRPCTransport) Close() error          { tr.closes++; return nil }

func TestGOCAClosesHTTPFailures(t *testing.T) {
	for _, op := range []string{"pool", "extended", "vm", "images", "image", "ready", "detach"} {
		t.Run(op, func(t *testing.T) {
			tr := &failedRPCTransport{}
			ctrl := goca.NewController(goca.NewClient(goca.OneConfig{Endpoint: "http://fixture.invalid"}, &http.Client{Transport: tr}))
			p := &PersistentDiskVolumeProvider{ctrl: ctrl}
			var err error
			ctx := t.Context()
			switch op {
			case "pool", "extended":
				_, err = readVMPool(ctx, ctrl, op == "extended")
			case "vm":
				_, err = p.readVMInfo(ctx, 11, vmState)
			case "images":
				_, err = p.readImagePool(ctx)
			case "image":
				_, err = p.readScopedImageInfo(ctx, 7)
			case "ready":
				_, err = p.volumeReadyContext(ctx, 7)
			case "detach":
				p = lifecycleFixture(t, func(method string) (bool, string, int) {
					switch method {
					case "one.vmpool.info":
						return true, "<VM_POOL><VM><ID>11</ID><NAME>node</NAME></VM></VM_POOL>", 0
					case "one.imagepool.info":
						return true, "<IMAGE_POOL><IMAGE><ID>7</ID><NAME>vol</NAME></IMAGE></IMAGE_POOL>", 0
					case "one.datastorepool.info":
						return true, "<DATASTORE_POOL><DATASTORE><ID>100</ID><NAME>images</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>", 0
					case "one.image.info":
						return true, "<IMAGE><ID>7</ID><NAME>vol</NAME><STATE>8</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><DATASTORE_ID>100</DATASTORE_ID><RUNNING_VMS>1</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS><ID>11</ID></VMS></IMAGE>", 0
					case "one.vm.info":
						return true, "<VM><ID>11</ID><NAME>node</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE><DISK><IMAGE_ID>7</IMAGE_ID><DISK_ID>2</DISK_ID><TARGET>vdb</TARGET><SIZE>128</SIZE><TM_MAD>local</TM_MAD></DISK></TEMPLATE></VM>", 0
					default:
						return false, "unexpected", 0x800
					}
				})
				_, err = p.DetachVolumeWithAuthority(ctx, "vol", "node", 11, "", nil, func(context.Context, int, int, int) error { p.ctrl = ctrl; return nil })
				require.Equal(t, 1, tr.detaches)
			}
			require.Error(t, err)
			require.Positive(t, tr.calls)
			require.Equal(t, tr.calls, tr.closes)
		})
	}
}
