package opennebula

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const phase1Owner = "<OWNER>csi.opennebula.io</OWNER>"

func phase1Image(owner string) string {
	return "<IMAGE><ID>7</ID><NAME>source</NAME><STATE>1</STATE><DATASTORE_ID>100</DATASTORE_ID><SIZE>128</SIZE><RUNNING_VMS>0</RUNNING_VMS><VMS/><CLONING_OPS>0</CLONING_OPS><TEMPLATE>" + owner + "</TEMPLATE><SNAPSHOTS><SNAPSHOT><ID>3</ID><SIZE>64</SIZE><DATE>1</DATE></SNAPSHOT></SNAPSHOTS></IMAGE>"
}

func TestPhase1SnapshotOwnership(t *testing.T) {
	ctx := context.Background()
	handle := EncodeVolumeSnapshotID(7, 3)
	owned := phase1Image(phase1Owner)
	for _, tc := range []struct {
		name, image          string
		failCode             int
		listCode, deleteCode codes.Code
	}{
		{"missing owner", phase1Image(""), 0, codes.OK, codes.FailedPrecondition},
		{"foreign", phase1Image("<OWNER>manual</OWNER>"), 0, codes.OK, codes.FailedPrecondition},
		{"duplicate owner", phase1Image(phase1Owner + phase1Owner), 0, codes.Unavailable, codes.Unavailable},
		{"busy", strings.Replace(owned, "<STATE>1", "<STATE>8", 1), 0, codes.FailedPrecondition, codes.FailedPrecondition},
		{"contradiction", strings.Replace(owned, "<RUNNING_VMS>0", "<RUNNING_VMS>1", 1), 0, codes.Unavailable, codes.Unavailable},
		{"different image", strings.Replace(owned, "<ID>7", "<ID>9", 1), 0, codes.Unavailable, codes.Unavailable},
		{"absent", "", 0x400, codes.OK, codes.OK},
		{"denied", "", 0x200, codes.Unavailable, codes.Unavailable},
		{"ambiguous", "", 0x800, codes.Unavailable, codes.Unavailable},
		{"unknown snapshot row", strings.ReplaceAll(owned, "SNAPSHOT>", "UNKNOWN>"), 0, codes.Unavailable, codes.Unavailable},
		{"missing snapshot ID", strings.Replace(owned, "<ID>3</ID>", "", 1), 0, codes.Unavailable, codes.Unavailable},
		{"duplicate snapshot ID", strings.Replace(owned, "</SNAPSHOTS>", "<SNAPSHOT><ID>3</ID></SNAPSHOT></SNAPSHOTS>", 1), 0, codes.Unavailable, codes.Unavailable},
		{"snapshot absent", strings.Replace(owned, "<ID>3", "<ID>4", 1), 0, codes.OK, codes.OK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mutations := 0
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				switch method {
				case "one.imagepool.info":
					return true, "<IMAGE_POOL>" + owned + "</IMAGE_POOL>", 0
				case "one.image.info":
					if tc.failCode != 0 {
						return false, "image not found", tc.failCode
					}
					return true, tc.image, 0
				case "one.vmpool.info", "one.vmpool.infoextended":
					return true, "<VM_POOL/>", 0
				default:
					mutations++
					return false, "unexpected", 0x800
				}
			})
			items, _, err := p.ListSnapshots(ctx, handle, "", 0, "")
			require.Equal(t, tc.listCode, status.Code(err), "%v", err)
			require.Empty(t, items)
			err = p.DeleteSnapshot(ctx, handle)
			require.Equal(t, tc.deleteCode, status.Code(err), "%v", err)
			require.Zero(t, mutations)
		})
	}
}

func TestPhase1SnapshotFiltersAndDeleteRecheck(t *testing.T) {
	ctx := context.Background()
	handle := EncodeVolumeSnapshotID(7, 3)
	owned := phase1Image(phase1Owner)
	foreign := strings.NewReplacer("<ID>7", "<ID>8", "source", "other").Replace(phase1Image("<OWNER>operator</OWNER>"))
	var changed, deleting bool
	var mutations int
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		switch method {
		case "one.imagepool.info":
			return true, "<IMAGE_POOL>" + foreign + owned + "</IMAGE_POOL>", 0
		case "one.image.info":
			if changed {
				return true, phase1Image(""), 0
			}
			return true, owned, 0
		case "one.vmpool.info", "one.vmpool.infoextended":
			changed = deleting
			return true, "<VM_POOL/>", 0
		default:
			mutations++
			return false, "unexpected", 0x800
		}
	})
	for _, filters := range [][2]string{{"", ""}, {handle, "source"}, {"", "source"}} {
		items, _, err := p.ListSnapshots(ctx, filters[0], filters[1], 0, "")
		require.NoError(t, err)
		require.Len(t, items, 1)
		require.Equal(t, handle, items[0].SnapshotID)
	}
	items, _, err := p.ListSnapshots(ctx, handle, "other", 0, "")
	require.NoError(t, err)
	require.Empty(t, items)
	deleting = true
	require.Error(t, p.DeleteSnapshot(ctx, handle))
	require.True(t, changed)
	require.Zero(t, mutations)
}

func TestPhase1CreateVolumeRefreshFreeSpace(t *testing.T) {
	var args []fixtureParam
	var allocations []int
	reads := 0
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		switch method {
		case "one.datastorepool.info":
			reads++
			first := fmt.Sprintf(admissionLocalDatastoreXML, 100, "first")
			if reads > 1 {
				first = strings.Replace(first, "<FREE_MB>10000", "<FREE_MB>1", 1)
			}
			return true, "<DATASTORE_POOL>" + first + fmt.Sprintf(admissionLocalDatastoreXML, 101, "second") + "</DATASTORE_POOL>", 0
		case "one.image.allocate":
			allocations = append(allocations, args[2].number())
			return true, "7", 0
		case "one.image.info":
			return true, strings.Replace(phase1Image(phase1Owner), "<DATASTORE_ID>100", "<DATASTORE_ID>101", 1), 0
		default:
			return false, "unexpected", 0x800
		}
	}, func(_ string, raw []byte) { args = fixtureArgs(t, raw) })
	selection := DatastoreSelectionConfig{Identifiers: []string{"100", "101"}, AllowedTypes: []string{"local"}, Policy: DatastoreSelectionPolicyOrdered}
	result, err := p.CreateVolume(context.Background(), "source", sizeConversion+1, "csi.opennebula.io", false, "", nil, selection)
	require.NoError(t, err)
	require.Equal(t, []int{101}, allocations)
	require.Equal(t, []int{100, 101}, result.AttemptedDatastoreIDs)
	require.True(t, result.FallbackUsed)
	require.EqualValues(t, 2*sizeConversion, result.CapacityBytes)
}

func TestPhase1ClonePrefix(t *testing.T) {
	for _, tc := range []struct {
		name, prefix string
		ignore, busy bool
		writes       int
		success      bool
	}{
		{"already correct", "sd", false, false, 0, true},
		{"repair", "vd", false, false, 1, true},
		{"lost update", "vd", true, false, 1, false},
		{"inconsistent usage", "vd", false, true, 0, false},
		{"attached", "vd", false, true, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := phase1Image(phase1Owner + "<CSI_IMAGE_ID>7</CSI_IMAGE_ID>")
			target := strings.NewReplacer("<ID>7", "<ID>8", "source", "child").Replace(phase1Image(phase1Owner + "<CSI_IMAGE_ID>8</CSI_IMAGE_ID><CSI_CLONE_SOURCE_IMAGE_ID>7</CSI_CLONE_SOURCE_IMAGE_ID><DEV_PREFIX>" + tc.prefix + "</DEV_PREFIX>"))
			if tc.busy {
				target = strings.Replace(target, "<RUNNING_VMS>0", "<RUNNING_VMS>1", 1)
			}
			if tc.name == "attached" {
				target = strings.NewReplacer("<STATE>1", "<STATE>8", "<VMS/>", "<VMS><ID>41</ID></VMS>").Replace(target)
			}
			var args []fixtureParam
			writes := 0
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				switch method {
				case "one.datastorepool.info":
					return true, "<DATASTORE_POOL>" + fmt.Sprintf(admissionLocalDatastoreXML, 100, "first") + "</DATASTORE_POOL>", 0
				case "one.imagepool.info":
					return true, "<IMAGE_POOL>" + source + target + "</IMAGE_POOL>", 0
				case "one.image.info":
					if args[1].number() == 7 {
						return true, source, 0
					}
					return true, target, 0
				case "one.image.update":
					writes++
					require.Equal(t, 8, args[1].number())
					require.Contains(t, args[2].String, `DEV_PREFIX = "sd"`)
					if !tc.ignore {
						target = strings.Replace(target, "<DEV_PREFIX>vd", "<DEV_PREFIX>sd", 1)
					}
					return true, "8", 0
				default:
					t.Errorf("unexpected method %s", method)
					return false, "unexpected", 0x800
				}
			}, func(_ string, raw []byte) { args = fixtureArgs(t, raw) })
			result, err := p.CloneVolume(context.Background(), "child", "source", DatastoreSelectionConfig{Identifiers: []string{"100"}, AllowedTypes: []string{"local"}, DevPrefix: "sd"})
			require.Equal(t, tc.writes, writes)
			if tc.success {
				require.NoError(t, err)
				require.True(t, result.Reused)
			} else {
				require.Error(t, err)
				require.Nil(t, result)
			}
		})
	}
}

func TestPhase1CephFSExpandQuota(t *testing.T) {
	for _, tc := range []struct {
		name, output string
		readErr      error
		want         int64
	}{
		{"short", `{"bytes_quota":100}`, nil, 0},
		{"zero", `{"bytes_quota":0}`, nil, 0},
		{"unlimited", `{"bytes_quota":"infinite"}`, nil, 0},
		{"failed", "", errors.New("private read failure"), 0},
		{"larger", `{"bytes_quota":"3145728"}`, nil, 3 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			model := newCephModel()
			const info = "--format json fs subvolume info cephfs-prod src --group_name csi"
			model.hook(info, func(context.Context) ([]byte, error, bool) { return []byte(tc.output), tc.readErr, true })
			provider := cephFSCloneFixture(t, model)
			req := cephFSCloneRequest(t, nil)
			size, err := provider.ExpandSharedVolume(context.Background(), req.SourceVolumeID, 2<<20, req.Secrets)
			require.Equal(t, tc.want, size)
			if tc.want == 0 {
				require.Equal(t, codes.Unavailable, status.Code(err))
				require.NotContains(t, err.Error(), "private")
			} else {
				require.NoError(t, err)
			}
			require.Greater(t, model.index(info), model.index("fs subvolume resize cephfs-prod src 2097152 --group_name csi --no_shrink"))
		})
	}
}

func TestPhase1DeleteSnapshotConfirmsRemoval(t *testing.T) {
	owned := phase1Image(phase1Owner)
	deletes, polls := 0, 0
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		switch method {
		case "one.imagepool.info":
			return true, "<IMAGE_POOL>" + owned + "</IMAGE_POOL>", 0
		case "one.image.info":
			if deletes > 0 {
				polls++
				if polls >= 2 {
					return true, strings.Replace(owned, "<ID>3", "<ID>4", 1), 0
				}
			}
			return true, owned, 0
		case "one.vmpool.info", "one.vmpool.infoextended":
			return true, "<VM_POOL/>", 0
		case "one.image.snapshotdelete":
			deletes++
			return true, "7", 0
		default:
			t.Errorf("unexpected operation %s", method)
			return false, "unexpected", 0x800
		}
	})
	handle := EncodeVolumeSnapshotID(7, 3)
	require.NoError(t, p.DeleteSnapshot(context.Background(), handle))
	require.Equal(t, 2, polls)
	require.NoError(t, p.DeleteSnapshot(context.Background(), handle))
	require.Equal(t, 1, deletes)
}

func TestPhase1ReplayRechecksOwnerWithoutRestrictingStaticLookup(t *testing.T) {
	owned := false
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		switch method {
		case "one.imagepool.info":
			return true, "<IMAGE_POOL>" + phase1Image("") + "</IMAGE_POOL>", 0
		case "one.image.info":
			if owned {
				return true, strings.Replace(phase1Image(phase1Owner), "<IMAGE>", "<IMAGE><PERSISTENT>1</PERSISTENT>", 1), 0
			}
			return true, phase1Image(""), 0
		case "one.datastorepool.info":
			owned = false
			return true, "<DATASTORE_POOL>" + fmt.Sprintf(admissionLocalDatastoreXML, 100, "images") + "</DATASTORE_POOL>", 0
		default:
			t.Errorf("unexpected operation %s", method)
			return false, "unexpected", 0x800
		}
	})
	ctx := context.Background()
	id, _, err := p.VolumeExists(ctx, "source")
	require.NoError(t, err)
	require.Equal(t, 7, id)
	owned = true
	_, _, err = p.InspectDiskForResponse(ctx, "source", id, nil, nil, DatastoreSelectionConfig{Identifiers: []string{"100"}, AllowedTypes: []string{"local"}})
	require.Equal(t, codes.AlreadyExists, status.Code(err))
}

func TestPhase1CephFSExpandRechecksBackingAfterResize(t *testing.T) {
	model := newCephModel()
	model.poolReply = func(read int, rows string) string {
		if read == 3 {
			return strings.Replace(rows, "mon1,mon2", "other-monitor", 1)
		}
		return rows
	}
	model.subvolumes["src"] = 3 << 20
	provider := cephFSCloneFixture(t, model)
	req := cephFSCloneRequest(t, nil)
	size, err := provider.ExpandSharedVolume(context.Background(), req.SourceVolumeID, 2<<20, req.Secrets)
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.Zero(t, size)
	require.Len(t, model.mentioning("fs subvolume resize"), 1)
	require.Empty(t, model.mentioning("fs subvolume info"))
}

func TestPhase1SharedSnapshotVerification(t *testing.T) {
	p := cephFSCloneFixture(t, newCephModel())
	rows, _, err := p.ListSharedSnapshots(t.Context(), rc4HandlePrefix+"n0", "different", 0, "", nil)
	require.NoError(t, err)
	require.Empty(t, rows)
	rows, _, err = p.ListSharedSnapshots(t.Context(), rc4HandlePrefix+"n0", "", 0, "", nil)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.False(t, rows[0].ReadyToUse)
}

func TestPhase1SnapshotContainerBlocksVolumeDelete(t *testing.T) {
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		require.Equal(t, "one.image.info", method)
		return true, strings.ReplaceAll(phase1Image(phase1Owner), "SNAPSHOT>", "UNKNOWN>"), 0
	})
	require.ErrorIs(t, p.checkVolumeDeletion(t.Context(), "source", 7, 0), ErrConflictingAttachmentEvidence)
}

func TestPhase1ExpansionLimits(t *testing.T) {
	disk, state := growthCompatibilityFixture(t, "7.4.2", false)
	limit := int64(128*sizeConversion + 1)
	_, err := disk.ExpandVolume(WithExpansionLimit(t.Context(), limit), "volume-test", limit, false)
	require.Equal(t, codes.OutOfRange, status.Code(err), "%v", err)
	require.Zero(t, state.resizeCalls.Load())
	require.Zero(t, state.metadataWrites.Load())
	model := newCephModel()
	model.hook("--format json fs subvolume info cephfs-prod src --group_name csi", func(context.Context) ([]byte, error, bool) { return []byte(`{"bytes_quota":3145728}`), nil, true })
	shared := cephFSCloneFixture(t, model)
	req := cephFSCloneRequest(t, nil)
	_, err = shared.ExpandSharedVolume(WithExpansionLimit(t.Context(), 2<<20), req.SourceVolumeID, 2<<20, req.Secrets)
	require.Equal(t, codes.OutOfRange, status.Code(err))
}

const snapshotMetadata74 = "<ALLOW_ORPHANS>NO</ALLOW_ORPHANS><CURRENT_BASE>-1</CURRENT_BASE><NEXT_SNAPSHOT>0</NEXT_SNAPSHOT>"

func TestPhase1SnapshotMetadata(t *testing.T) {
	for _, extra := range []string{"", "<SNAPSHOT><ID>0</ID></SNAPSHOT>"} {
		image, err := decodeSnapshotImage([]byte("<IMAGE><ID>1</ID><NAME>x</NAME><SNAPSHOTS>" + snapshotMetadata74 + extra + "</SNAPSHOTS></IMAGE>"))
		require.NoError(t, err)
		require.Equal(t, -1, image.Snapshots.CurrentBase)
		require.Len(t, image.Snapshots.Snapshots, strings.Count(extra, "<SNAPSHOT>"))
	}
	for _, bad := range []string{"<ALLOW_ORPHANS>maybe</ALLOW_ORPHANS>", "<CURRENT_BASE>-2</CURRENT_BASE>", "<NEXT_SNAPSHOT>-1</NEXT_SNAPSHOT>", "<NEXT_SNAPSHOT><ID>1</ID></NEXT_SNAPSHOT>", snapshotMetadata74 + snapshotMetadata74, "</SNAPSHOTS><SNAPSHOTS>", "<SNAPSHOT><ID>bad</ID></SNAPSHOT>"} {
		_, err := decodeSnapshotImage([]byte("<IMAGE><ID>1</ID><NAME>x</NAME><SNAPSHOTS>" + bad + "</SNAPSHOTS></IMAGE>"))
		require.Error(t, err, bad)
	}
}

func TestPhase1ExpansionRoundedRetry(t *testing.T) {
	disk, state := growthCompatibilityFixture(t, "7.4.2", false)
	const rounded = 256 * sizeConversion
	for range 2 {
		size, err := disk.ExpandVolume(WithExpansionLimit(t.Context(), rounded), "volume-test", rounded-1, false)
		require.NoError(t, err)
		require.EqualValues(t, rounded, size)
	}
	require.EqualValues(t, 1, state.resizeCalls.Load())
	_, err := disk.ExpandVolume(WithExpansionLimit(t.Context(), rounded-1), "volume-test", rounded-1, false)
	require.Equal(t, codes.OutOfRange, status.Code(err))
}
