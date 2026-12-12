package driver

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPhase1CreateVolumeReplayOwnership(t *testing.T) {
	const owned = "<OWNER>csi.opennebula.io</OWNER>"
	for _, tc := range []struct {
		name, owner   string
		inUse, denied bool
		want          codes.Code
	}{
		{"ready", owned, false, false, codes.OK},
		{"attached", owned, true, false, codes.OK},
		{"foreign", "<OWNER>operator</OWNER>", false, false, codes.AlreadyExists},
		{"missing", "", false, false, codes.AlreadyExists},
		{"ambiguous", owned + owned, false, false, codes.Unavailable},
		{"empty duplicate", owned + "<OWNER/>", false, false, codes.Unavailable},
		{"denied", owned, false, true, codes.Unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider, wire := nodeAttachmentProvider(t)
			wire.mu.Lock()
			wire.imageTemplateFields = tc.owner
			wire.disks = map[int]int{}
			if tc.inUse {
				wire.disks[41] = 128
			}
			if tc.denied {
				wire.failMethod = "one.image.info"
			}
			wire.mu.Unlock()
			cs := NewControllerServer(newStickyTestDriver(t), provider, nil)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			resp, err := cs.CreateVolume(ctx, &csi.CreateVolumeRequest{
				Name: "volume-test", CapacityRange: &csi.CapacityRange{RequiredBytes: 128 << 20},
				VolumeCapabilities: []*csi.VolumeCapability{newPublishReq("volume-test", "worker").VolumeCapability},
				Parameters:         map[string]string{storageClassParamDatastoreIDs: "100"},
			})
			require.Equal(t, tc.want, status.Code(err), "%v", err)
			if tc.want == codes.OK {
				require.EqualValues(t, 128<<20, resp.GetVolume().GetCapacityBytes())
			} else {
				require.Nil(t, resp)
			}
			wire.mu.Lock()
			defer wire.mu.Unlock()
			require.Empty(t, wire.mutations)
		})
	}
}

func TestPhase1ListVolumesContinuation(t *testing.T) {
	provider, wire := nodeAttachmentProvider(t)
	wire.mu.Lock()
	wire.extraImages = `<IMAGE><ID>44</ID><NAME>d</NAME><TEMPLATE><OWNER>csi.opennebula.io</OWNER></TEMPLATE></IMAGE>
<IMAGE><ID>10</ID><NAME>a</NAME><TEMPLATE><OWNER>csi.opennebula.io</OWNER></TEMPLATE></IMAGE>
<IMAGE><ID>15</ID><NAME>other</NAME><TEMPLATE><OWNER>operator</OWNER></TEMPLATE></IMAGE>
<IMAGE><ID>33</ID><NAME>c</NAME><TEMPLATE><OWNER>csi.opennebula.io</OWNER></TEMPLATE></IMAGE>
<IMAGE><ID>22</ID><NAME>b</NAME><TEMPLATE><OWNER>csi.opennebula.io</OWNER></TEMPLATE></IMAGE>`
	wire.mu.Unlock()
	cs := NewControllerServer(newStickyTestDriver(t), provider, nil)
	for _, tc := range []struct {
		max         int32
		token, next string
		names       []string
	}{
		{2, "", "2", []string{"a", "b"}},
		{2, "2", "", []string{"c", "d"}},
		{3, "0", "3", []string{"a", "b", "c"}},
		{3, "3", "", []string{"d"}},
		{1, "4", "", nil},
		{0, "1", "", []string{"b", "c", "d"}},
		{math.MaxInt32, "", "", []string{"a", "b", "c", "d"}},
	} {
		resp, err := cs.ListVolumes(context.Background(), &csi.ListVolumesRequest{MaxEntries: tc.max, StartingToken: tc.token})
		require.NoError(t, err)
		var names []string
		for _, e := range resp.Entries {
			names = append(names, e.Volume.VolumeId)
		}
		require.Equal(t, tc.names, names)
		require.Equal(t, tc.next, resp.NextToken)
	}
	_, err := cs.ListVolumes(context.Background(), &csi.ListVolumesRequest{MaxEntries: -1})
	require.Equal(t, codes.Aborted, status.Code(err))
	for _, token := range []string{"-1", "5", "bad", " ", "9999999999999999999999"} {
		_, err := cs.ListVolumes(context.Background(), &csi.ListVolumesRequest{StartingToken: token})
		require.Equal(t, codes.Aborted, status.Code(err), token)
	}
}

func TestPhase1ListSnapshotsMixedFilters(t *testing.T) {
	cs := getTestControllerServer(&MockOpenNebulaVolumeProviderTestify{})
	resp, err := cs.ListSnapshots(context.Background(), &csi.ListSnapshotsRequest{SnapshotId: "image-snapshot:7:3", SourceVolumeId: "cephfs:volume"})
	require.NoError(t, err)
	require.Empty(t, resp.Entries)
}

func TestPhase1SnapshotControllerPreservesProviderStatus(t *testing.T) {
	const handle = "image-snapshot:7:3"
	provider := &MockOpenNebulaVolumeProviderTestify{}
	provider.On("DeleteSnapshot", mock.Anything, handle).Return(status.Error(codes.FailedPrecondition, "foreign image")).Once()
	provider.On("ListSnapshots", mock.Anything, handle, "source", int32(0), "").Return([]opennebula.VolumeSnapshot(nil), "", status.Error(codes.Unavailable, "inconsistent evidence")).Once()
	cs := getTestControllerServer(provider)
	_, err := cs.DeleteSnapshot(context.Background(), &csi.DeleteSnapshotRequest{SnapshotId: handle})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	_, err = cs.ListSnapshots(context.Background(), &csi.ListSnapshotsRequest{SnapshotId: handle, SourceVolumeId: "source"})
	require.Equal(t, codes.Unavailable, status.Code(err))
	provider.AssertExpectations(t)
}

func TestPhase1CephFSExpandPreservesRetryableCodes(t *testing.T) {
	for _, want := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded} {
		t.Run(want.String(), func(t *testing.T) {
			mockProvider := &MockOpenNebulaVolumeProviderTestify{}
			sharedProvider := &MockSharedFilesystemProviderTestify{}
			cs := getTestControllerServerWithAllowedTypes(mockProvider, sharedProvider, "local,cephfs")
			cs.driver.featureGates.CephFSExpansion = true
			sharedProvider.On("ExpandSharedVolume", mock.Anything, "cephfs:volume", int64(2*1024*1024*1024), mock.Anything).
				Return(int64(0), status.Error(want, "quota readback lagging")).Once()
			_, err := cs.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
				VolumeId:      "cephfs:volume",
				CapacityRange: &csi.CapacityRange{RequiredBytes: int64(2 * 1024 * 1024 * 1024)},
			})
			require.Equal(t, want, status.Code(err), "%v", err)
			sharedProvider.AssertExpectations(t)
		})
	}
}
