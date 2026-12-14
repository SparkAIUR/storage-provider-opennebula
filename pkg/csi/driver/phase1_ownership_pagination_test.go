package driver

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func exclusiveDiskImage(body string) string {
	return strings.Replace(body, "<PERSISTENT_TYPE>SHAREABLE</PERSISTENT_TYPE>", "", 1)
}

func TestPhase1CreateVolumeReplayOwnership(t *testing.T) {
	const owned = "<OWNER>csi.opennebula.io</OWNER>"
	for _, tc := range []struct {
		name, owner   string
		inUse, denied bool
		want          codes.Code
	}{
		{"clone", owned + "<CSI_CLONE_SOURCE_IMAGE_ID>8</CSI_CLONE_SOURCE_IMAGE_ID>", false, false, codes.AlreadyExists},
		{"self", owned + "<CSI_IMAGE_ID>99</CSI_IMAGE_ID>", false, false, codes.AlreadyExists},
		{"validation", owned + "<CSI_VALIDATION_CLAIM_UID>other</CSI_VALIDATION_CLAIM_UID>", false, false, codes.AlreadyExists},
		{"fs", owned + "<FS>ext4</FS>", false, false, codes.AlreadyExists},
		{"omitted prefix", owned + "<DEV_PREFIX>VD</DEV_PREFIX>", false, false, codes.OK},
		{"conflicting fs", owned + "<FS>xfs</FS>", false, false, codes.AlreadyExists},
		{"root fs", owned, false, false, codes.AlreadyExists},
		{"duplicate root fs", owned, false, false, codes.Unavailable},
		{"both fs", owned + "<FS>XFS</FS>", false, false, codes.OK},
		{"prefix", owned + "<DEV_PREFIX>vd</DEV_PREFIX>", false, false, codes.AlreadyExists},
		{"shareable", owned, false, false, codes.AlreadyExists},
		{"nonpersistent", owned, false, false, codes.AlreadyExists},
		{"duplicate fs", owned + "<FS>xfs</FS><FS>xfs</FS>", false, false, codes.Unavailable},
		{"nested prefix", owned + "<DEV_PREFIX><VALUE>sd</VALUE></DEV_PREFIX>", false, false, codes.Unavailable},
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
			wire.alterDirectImage = func(body string) string {
				switch tc.name {
				case "root fs", "conflicting fs":
					body = strings.Replace(body, "</IMAGE>", "<FS>ext4</FS></IMAGE>", 1)
				case "duplicate root fs":
					body = strings.Replace(body, "</IMAGE>", "<FS>xfs</FS><FS>xfs</FS></IMAGE>", 1)
				case "both fs":
					body = strings.Replace(body, "</IMAGE>", "<FS>xfs</FS></IMAGE>", 1)
				}
				if tc.name == "shareable" {
					return body
				}
				if tc.name == "nonpersistent" {
					body = strings.Replace(body, "<PERSISTENT>1", "<PERSISTENT>0", 1)
				}
				return exclusiveDiskImage(body)
			}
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
			params := map[string]string{storageClassParamDatastoreIDs: "100"}
			if tc.name == "prefix" {
				params["devPrefix"] = "sd"
			}
			resp, err := cs.CreateVolume(ctx, &csi.CreateVolumeRequest{
				Name: "volume-test", CapacityRange: &csi.CapacityRange{RequiredBytes: 128 << 20},
				VolumeCapabilities: []*csi.VolumeCapability{newPublishReq("volume-test", "worker").VolumeCapability},
				Parameters:         params,
			})
			require.Equal(t, tc.want, status.Code(err), "%v", err)
			if tc.name == "omitted prefix" {
				require.Equal(t, "vd", resp.Volume.VolumeContext["devPrefix"])
			}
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

func TestPhase1ExpansionBoundsAndContext(t *testing.T) {
	for _, id := range []string{"disk", "cephfs:volume"} {
		t.Run(id, func(t *testing.T) {
			disk, shared := &MockOpenNebulaVolumeProviderTestify{}, &MockSharedFilesystemProviderTestify{}
			cs := getTestControllerServerWithAllowedTypes(disk, shared, "local,cephfs")
			cs.driver.featureGates.CephFSExpansion = true
			req := &csi.ControllerExpandVolumeRequest{VolumeId: id, CapacityRange: &csi.CapacityRange{RequiredBytes: 2, LimitBytes: 1}}
			_, err := cs.ControllerExpandVolume(t.Context(), req)
			require.Equal(t, codes.OutOfRange, status.Code(err))
			req.CapacityRange.LimitBytes = 1 << 20
			for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
				if id == "disk" {
					disk.On("ExpandVolume", mock.Anything, id, int64(2), mock.Anything).Return(int64(0), cause).Once()
				} else {
					shared.On("ExpandSharedVolume", mock.Anything, id, int64(2), mock.Anything).Return(int64(0), cause).Once()
				}
				_, err = cs.ControllerExpandVolume(t.Context(), req)
				require.Equal(t, status.FromContextError(cause).Code(), status.Code(err))
			}
		})
	}
}

func TestPhase1SnapshotCapabilities(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		cs := getTestControllerServerWithAllowedTypes(&MockOpenNebulaVolumeProviderTestify{}, &MockSharedFilesystemProviderTestify{}, "local,cephfs")
		cs.driver.featureGates.CephFSSnapshots = enabled
		resp, err := cs.ControllerGetCapabilities(t.Context(), &csi.ControllerGetCapabilitiesRequest{})
		require.NoError(t, err)
		var list, create bool
		for _, capability := range resp.Capabilities {
			switch capability.GetRpc().GetType() {
			case csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT:
				create = true
			case csi.ControllerServiceCapability_RPC_LIST_SNAPSHOTS:
				list = true
			}
		}
		require.True(t, list)
		require.Equal(t, enabled, create)
	}
}

func TestHotplugQueueDefaultNamespace(t *testing.T) {
	q := NewHotplugQueueManager(nil, "", nil, 0, 0)
	require.Equal(t, namespaceFromServiceAccount(), q.namespace)
	require.NotEmpty(t, q.namespace)
}

func TestQuarantinePeerCacheMiss(t *testing.T) {
	rt := &KubeRuntime{enabled: true, client: fake.NewSimpleClientset()}
	a, b := NewVolumeQuarantineManager(rt, "default"), NewVolumeQuarantineManager(rt, "default")
	_, _, err := a.MarkFailure(t.Context(), VolumeQuarantineState{VolumeID: "vol", Reason: "drift"}, 1, time.Hour)
	require.NoError(t, err)
	for range 2 {
		require.NoError(t, b.Clear(t.Context(), "vol"))
	}
	cm, err := a.GetConfigMap(t.Context())
	require.NoError(t, err)
	require.Contains(t, cm.Data, "vol")
}

func TestPhase1PublishRejectsLegacyFill(t *testing.T) {
	cs := NewControllerServer(newStickyTestDriver(t), nil, nil)
	binding := &VolumeRuntimeContext{verifiedClaimBinding: true, pvUID: "pv", PVCUID: "pvc", PVCAnnotations: map[string]string{annotationLastNodePref: "worker"}}
	pv := &corev1.PersistentVolume{}
	pv.Spec.CSI = &corev1.CSIPersistentVolumeSource{}
	for _, key := range []string{annotationPreferredLastNode, annotationLegacyLastAttachedNode, annotationLastNodePref} {
		pv.Annotations = map[string]string{key: "worker"}
		require.False(t, cs.verifiedPublishFill(binding, pv, "worker"), key)
	}
	pv.Annotations = map[string]string{annotationPlacementSummary: `{"lastAttachedNode":"worker"}`}
	require.False(t, cs.verifiedPublishFill(binding, pv, "worker"))
}
