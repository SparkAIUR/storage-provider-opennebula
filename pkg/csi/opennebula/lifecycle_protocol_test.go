package opennebula

import (
	"bytes"
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The fixture exercises the actual GoCA XML-RPC transport, not a mocked provider.
func lifecycleFixture(t *testing.T, reply func(string) (bool, string, int), inspect ...func(string, []byte)) *PersistentDiskVolumeProvider {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var call struct {
			Method string `xml:"methodName"`
		}
		raw, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.NoError(t, xml.NewDecoder(bytes.NewReader(raw)).Decode(&call))
		for _, observe := range inspect {
			observe(call.Method, raw)
		}
		ok, body, code := reply(call.Method)
		var escaped strings.Builder
		require.NoError(t, xml.EscapeText(&escaped, []byte(body)))
		b := 0
		if ok {
			b = 1
		}
		w.Header().Set("Content-Type", "text/xml")
		if ok && (call.Method == "one.image.clone" || call.Method == "one.image.allocate") {
			_, err := fmt.Fprintf(w, `<?xml version="1.0"?><methodResponse><params><param><value><array><data><value><boolean>1</boolean></value><value><int>%s</int></value><value><int>0</int></value></data></array></value></param></params></methodResponse>`, body)
			require.NoError(t, err)
			return
		}
		_, err = fmt.Fprintf(w, `<?xml version="1.0"?><methodResponse><params><param><value><array><data><value><boolean>%d</boolean></value><value><string>%s</string></value><value><int>%d</int></value></data></array></value></param></params></methodResponse>`, b, escaped.String(), code)
		require.NoError(t, err)
	}))
	t.Cleanup(server.Close)
	p, err := NewPersistentDiskVolumeProvider(NewClient(OpenNebulaConfig{Endpoint: server.URL, Credentials: "fixture:fixture"}), HotplugTimeoutPolicy{BaseTimeout: time.Second, MaxTimeout: time.Second, PollInterval: time.Millisecond}, CephBridgeIdentities{})
	require.NoError(t, err)
	return p
}

func TestLifecycleLookupDNSIsUnknown(t *testing.T) {
	require.False(t, openNebulaLookupNotFound(fmt.Errorf("dial tcp: lookup unavailable.invalid: no such host")))
}

func TestLifecycleDeleteLookupFailureCannotSucceed(t *testing.T) {
	p := lifecycleFixture(t, func(method string) (bool, string, int) { return false, "authorization failed", 0x200 })
	require.Error(t, p.DeleteVolume(context.Background(), "volume-test"))
}

func TestLifecycleImageNameLookupUsesOnlyMatchingIdentity(t *testing.T) {
	const matching = `<IMAGE><ID>7</ID><NAME>volume-test</NAME><STATE>unverified</STATE><TEMPLATE><SECRET>row metadata</SECRET></TEMPLATE></IMAGE>`
	const unrelated = `<IMAGE><ID>unknown</ID><NAME>other</NAME><TEMPLATE><SECRET>unrelated metadata</SECRET></TEMPLATE></IMAGE>`
	for _, tc := range []struct {
		name, rows, wantError string
		notFound              bool
	}{
		{name: "unique match", rows: unrelated + matching},
		{name: "duplicate match", rows: matching + matching, wantError: "duplicate image name"},
		{name: "ambiguous row identity", rows: `<IMAGE><ID>7</ID><NAME>volume-test</NAME><NAME>other</NAME></IMAGE>`, wantError: "invalid image identity"},
		{name: "no match", rows: unrelated, notFound: true},
		{name: "truncated pool", rows: matching + "<IMAGE>", wantError: "XML syntax error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				switch method {
				case "one.imagepool.info":
					return true, "<IMAGE_POOL>" + tc.rows + "</IMAGE_POOL>", 0
				case "one.image.info":
					return true, `<IMAGE><ID>7</ID><NAME>volume-test</NAME><SIZE>128</SIZE></IMAGE>`, 0
				default:
					return false, "unexpected", 0x800
				}
			})
			id, capacity, err := p.VolumeExists(context.Background(), "volume-test")
			switch {
			case tc.notFound:
				require.ErrorIs(t, err, ErrVolumeNotFound)
			case tc.wantError != "":
				require.ErrorContains(t, err, tc.wantError)
			default:
				require.NoError(t, err)
				require.Equal(t, 7, id)
				require.Equal(t, 128*1024*1024, capacity)
			}
		})
	}
}

func TestLifecycleDeletionObservationUnknownAndPending(t *testing.T) {
	t.Run("unknown", func(t *testing.T) {
		p := lifecycleFixture(t, func(string) (bool, string, int) { return false, "authorization failed", 0x200 })
		absent, err := p.volumeDeleted(7)
		require.Error(t, err)
		require.False(t, absent)
	})
	t.Run("present remains pending", func(t *testing.T) {
		p := lifecycleFixture(t, func(string) (bool, string, int) {
			return true, `<IMAGE><ID>7</ID><NAME>volume-test</NAME><STATE>1</STATE><SIZE>128</SIZE></IMAGE>`, 0
		})
		absent, err := p.volumeDeleted(7)
		require.NoError(t, err)
		require.False(t, absent)
	})
}

func TestLifecycleHistoricalForceNeverDeletes(t *testing.T) {
	mutations := 0
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		switch method {
		case "one.imagepool.info":
			return true, `<IMAGE_POOL><IMAGE><ID>7</ID><NAME>volume-test</NAME></IMAGE></IMAGE_POOL>`, 0
		case "one.image.info":
			return true, `<IMAGE><ID>7</ID><NAME>volume-test</NAME><STATE>1</STATE><SIZE>128</SIZE><SOURCE>/fixture/disk</SOURCE><RUNNING_VMS>0</RUNNING_VMS><VMS/><CLONING_OPS>0</CLONING_OPS><TEMPLATE><FORCE_DELETE>YES</FORCE_DELETE></TEMPLATE></IMAGE>`, 0
		default:
			mutations++
			return false, "unexpected mutation", 0x800
		}
	})
	require.ErrorContains(t, p.DeleteVolume(context.Background(), "volume-test"), "FORCE_DELETE")
	require.Zero(t, mutations)
}

func TestLifecycleDeleteUsesPinnedIDAndNonforce(t *testing.T) {
	deleted := false
	polls := 0
	var deleteArgs struct {
		Params []struct {
			Value struct {
				Int  int    `xml:"int"`
				I4   int    `xml:"i4"`
				I8   int    `xml:"i8"`
				Bool string `xml:"boolean"`
			} `xml:"value"`
		} `xml:"params>param"`
	}
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		switch method {
		case "one.imagepool.info":
			if deleted {
				return true, "<IMAGE_POOL/>", 0
			}
			return true, `<IMAGE_POOL><IMAGE><ID>7</ID><NAME>volume-test</NAME></IMAGE></IMAGE_POOL>`, 0
		case "one.vmpool.info", "one.vmpool.infoextended":
			return true, `<VM_POOL/>`, 0
		case "one.image.info":
			if deleted {
				polls++
				if polls > 1 {
					return false, "not present", 0x400
				}
			}
			return true, `<IMAGE><ID>7</ID><NAME>volume-test</NAME><STATE>1</STATE><SIZE>128</SIZE><SOURCE>/fixture/disk</SOURCE><RUNNING_VMS>0</RUNNING_VMS><VMS/><CLONING_OPS>0</CLONING_OPS><SNAPSHOTS>` + snapshotMetadata74 + `</SNAPSHOTS></IMAGE>`, 0
		case "one.image.delete":
			deleted = true
			return true, "7", 0
		default:
			return false, "unexpected", 0x800
		}
	}, func(method string, raw []byte) {
		if method == "one.image.delete" {
			require.NoError(t, xml.Unmarshal(raw, &deleteArgs))
		}
	})
	require.NoError(t, p.DeleteVolume(context.Background(), "volume-test"))
	require.GreaterOrEqual(t, polls, 2)
	require.Len(t, deleteArgs.Params, 3)
	require.Equal(t, 7, deleteArgs.Params[1].Value.Int+deleteArgs.Params[1].Value.I4+deleteArgs.Params[1].Value.I8)
	require.Equal(t, "0", deleteArgs.Params[2].Value.Bool)
}

func TestLifecycleResizeOptimisticMetadataIsPending(t *testing.T) {
	for _, marker := range []string{`<RESIZE>YES</RESIZE>`, `<SIZE_PREV>128</SIZE_PREV>`} {
		t.Run(marker, func(t *testing.T) {
			p := lifecycleFixture(t, func(string) (bool, string, int) {
				return true, `<VM><ID>11</ID><NAME>node-test</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE><DISK><IMAGE_ID>7</IMAGE_ID><DISK_ID>2</DISK_ID><SIZE>256</SIZE>` + marker + `</DISK></TEMPLATE></VM>`, 0
			})
			size, err := p.completedDiskSize(context.Background(), 11, 2, 7, "")
			require.NoError(t, err)
			require.Zero(t, size)
		})
	}
}

func TestLifecycleResizeRejectsWrongStateOrIdentity(t *testing.T) {
	for _, vmXML := range []string{`<VM><ID>11</ID><STATE>3</STATE><LCM_STATE>16</LCM_STATE></VM>`, `<VM><ID>11</ID><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE><DISK><IMAGE_ID>8</IMAGE_ID><DISK_ID>2</DISK_ID><SIZE>256</SIZE></DISK></TEMPLATE></VM>`} {
		p := lifecycleFixture(t, func(string) (bool, string, int) { return true, vmXML, 0 })
		size, err := p.completedDiskSize(context.Background(), 11, 2, 7, "")
		require.Error(t, err)
		require.Zero(t, size)
	}
}

func TestLifecycleReattachRestoresVerifiedCapacityAndWaitsPending(t *testing.T) {
	for _, pending := range []bool{false, true} {
		t.Run(fmt.Sprint(pending), func(t *testing.T) {
			const desired = int64(256 * sizeConversion)
			resized, writes, reads := 0, 0, 0
			marker, diskSize := desired, 128
			image := func() string {
				return fmt.Sprintf(`<IMAGE><ID>7</ID><NAME>volume-test</NAME><STATE>8</STATE><SIZE>128</SIZE><RUNNING_VMS>1</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS><ID>11</ID></VMS><PERSISTENT>1</PERSISTENT><TEMPLATE><CSI_REQUESTED_SIZE_BYTES>%d</CSI_REQUESTED_SIZE_BYTES></TEMPLATE></IMAGE>`, marker)
			}
			vmXML := func(marker string, size int) string {
				return fmt.Sprintf(`<VM><ID>11</ID><NAME>node-test</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE><DISK><PERSISTENT>YES</PERSISTENT><CLONE>NO</CLONE><LN_TARGET>SYSTEM</LN_TARGET><TM_MAD>fs_lvm_ssh</TM_MAD><TM_MAD_SYSTEM>fs_lvm_ssh</TM_MAD_SYSTEM><IMAGE_ID>7</IMAGE_ID><DISK_ID>2</DISK_ID><TARGET>vdb</TARGET><SIZE>%d</SIZE>%s</DISK></TEMPLATE></VM>`, size, marker)
			}
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				switch method {
				case "one.image.info":
					return true, image(), 0
				case "one.imagepool.info":
					return true, "<IMAGE_POOL>" + image() + "</IMAGE_POOL>", 0
				case "one.vmpool.info", "one.vmpool.infoextended":
					return true, "<VM_POOL>" + vmXML("", diskSize) + "</VM_POOL>", 0
				case "one.vm.info":
					reads++
					if pending && reads <= 3 {
						return true, vmXML("<RESIZE>YES</RESIZE><SIZE_PREV>128</SIZE_PREV>", 256), 0
					}
					if pending {
						diskSize = 256
					}
					return true, vmXML("", diskSize), 0
				case "one.system.version":
					return true, "7.4.1", 0
				case "one.vm.diskresize":
					resized++
					return true, "11", 0
				case "one.image.update":
					return true, "7", 0
				default:
					t.Errorf("unexpected %s", method)
					return false, "unexpected", 0x800
				}
			}, func(method string, raw []byte) {
				if method != "one.vm.diskresize" && method != "one.image.update" {
					return
				}
				var call struct {
					Params []struct {
						Value struct {
							Int  int    `xml:"int"`
							I4   int    `xml:"i4"`
							I8   int    `xml:"i8"`
							Text string `xml:"string"`
						} `xml:"value"`
					} `xml:"params>param"`
				}
				require.NoError(t, xml.Unmarshal(raw, &call))
				require.Len(t, call.Params, 4)
				number := func(i int) int {
					value := call.Params[i].Value
					return value.Int + value.I4 + value.I8
				}
				if method == "one.vm.diskresize" {
					require.Equal(t, 11, number(1))
					require.Equal(t, 2, number(2))
					size, err := strconv.Atoi(call.Params[3].Value.Text)
					require.NoError(t, err)
					require.Equal(t, 256, size)
					diskSize = size
					return
				}
				require.Equal(t, 7, number(1))
				require.Equal(t, 1, number(3))
				key, value, found := strings.Cut(strings.TrimSpace(call.Params[2].Value.Text), "=")
				require.True(t, found)
				require.Equal(t, "CSI_REQUESTED_SIZE_BYTES", strings.TrimSpace(key))
				unquoted, err := strconv.Unquote(strings.TrimSpace(value))
				require.NoError(t, err)
				capacity, err := strconv.ParseInt(unquoted, 10, 64)
				require.NoError(t, err)
				require.Equal(t, desired, capacity)
				require.EqualValues(t, capacity, int64(diskSize)*sizeConversion)
				marker = capacity
				writes++
			})
			require.NoError(t, p.RestoreVolumeCapacity(context.Background(), "volume-test", 11, 7))
			require.GreaterOrEqual(t, reads, 3)
			require.Equal(t, 1, writes)
			if pending {
				require.Zero(t, resized)
			} else {
				require.Equal(t, 1, resized)
			}
		})
	}
}

func TestLifecycleMalformedVMImageCannotEstablishAbsence(t *testing.T) {
	p := lifecycleFixture(t, func(string) (bool, string, int) {
		return true, `<VM><ID>11</ID><NAME>node-test</NAME><TEMPLATE><DISK><IMAGE_ID>broken</IMAGE_ID></DISK></TEMPLATE></VM>`, 0
	})
	_, err := p.GetVolumeInNode(context.Background(), 7, 11)
	require.ErrorContains(t, err, "malformed")
	require.NotErrorIs(t, err, ErrAttachmentNotFound)
}

func TestLifecycleExistingSnapshotDeleteWaitsAndUsesSnapshotCapacity(t *testing.T) {
	deleted := false
	polls := 0
	mutations := 0
	snapshot := `<SNAPSHOTS>` + snapshotMetadata74 + `<SNAPSHOT><ID>3</ID><NAME>old</NAME><SIZE>64</SIZE><DATE>1</DATE></SNAPSHOT></SNAPSHOTS>`
	image := func(snap string) string {
		return `<IMAGE><ID>7</ID><NAME>source</NAME><STATE>1</STATE><SIZE>256</SIZE><RUNNING_VMS>0</RUNNING_VMS><VMS/><CLONING_OPS>0</CLONING_OPS><TEMPLATE><OWNER>csi.opennebula.io</OWNER></TEMPLATE>` + snap + `</IMAGE>`
	}
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		switch method {
		case "one.image.info":
			if deleted {
				polls++
				if polls > 1 {
					return true, image("<SNAPSHOTS>" + snapshotMetadata74 + "</SNAPSHOTS>"), 0
				}
			}
			return true, image(snapshot), 0
		case "one.imagepool.info":
			return true, "<IMAGE_POOL>" + image(snapshot) + "</IMAGE_POOL>", 0
		case "one.vmpool.info", "one.vmpool.infoextended":
			return true, "<VM_POOL/>", 0
		case "one.image.snapshotdelete":
			deleted = true
			mutations++
			return true, "7", 0
		default:
			t.Errorf("unexpected %s", method)
			return false, "unexpected", 0x800
		}
	})
	handle := EncodeVolumeSnapshotID(7, 3)
	snapshots, _, err := p.ListSnapshots(context.Background(), handle, "", 0, "")
	require.NoError(t, err)
	require.Len(t, snapshots, 1)
	require.EqualValues(t, 64*sizeConversion, snapshots[0].SizeBytes)
	require.NoError(t, p.DeleteSnapshot(context.Background(), handle))
	require.GreaterOrEqual(t, polls, 2)
	require.Equal(t, 1, mutations)
}

func TestLifecycleSnapshotMetadataListing(t *testing.T) {
	populated := strings.Replace(phase1Image(phase1Owner), "<SNAPSHOTS>", "<SNAPSHOTS>"+snapshotMetadata74, 1)
	empty := strings.Replace(populated, "<SNAPSHOT><ID>3</ID><SIZE>64</SIZE><DATE>1</DATE></SNAPSHOT>", "", 1)
	busy := strings.NewReplacer("<STATE>1", "<STATE>8", "<ID>7", "<ID>9").Replace(empty)
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		switch method {
		case "one.imagepool.info":
			return true, "<IMAGE_POOL>" + busy + populated + "</IMAGE_POOL>", 0
		case "one.image.info":
			return true, populated, 0
		default:
			return false, "unexpected", 0x800
		}
	})
	rows, _, err := p.ListSnapshots(t.Context(), "", "", 0, "")
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, EncodeVolumeSnapshotID(7, 3), rows[0].SnapshotID)
	require.ErrorContains(t, p.checkVolumeDeletion(t.Context(), "source", 7, 0), "dependent snapshots")
}
