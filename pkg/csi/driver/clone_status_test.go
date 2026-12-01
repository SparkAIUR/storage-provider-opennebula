package driver

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCreateVolumeCloneSentinelStatuses(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		code codes.Code
	}{
		{"capacity", opennebula.ErrCloneCapacity, codes.OutOfRange},
		{"wrapped_capacity", fmt.Errorf("source capacity 268435456 exceeds the 134217728 byte limit: %w", opennebula.ErrCloneCapacity), codes.OutOfRange},
		{"conflict", opennebula.ErrCloneConflict, codes.AlreadyExists},
		{"wrapped_conflict", fmt.Errorf("child has no durable clone origin for source 7: %w", opennebula.ErrCloneConflict), codes.AlreadyExists},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := &MockOpenNebulaVolumeProviderTestify{}
			provider.On("CloneVolume", mock.Anything, "child", "source", mock.Anything).Return((*opennebula.VolumeCreateResult)(nil), tc.err).Once()
			client := reviewControllerClient(t, getTestControllerServer(provider))
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			response, err := client.CreateVolume(ctx, &csi.CreateVolumeRequest{
				Name:                "child",
				CapacityRange:       &csi.CapacityRange{RequiredBytes: 128 * 1024 * 1024, LimitBytes: 128 * 1024 * 1024},
				VolumeCapabilities:  []*csi.VolumeCapability{newPublishReq("child", "node").VolumeCapability},
				Parameters:          map[string]string{storageClassParamDatastoreIDs: "100"},
				VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: "source"}}},
			})
			require.Nil(t, response)
			require.Equal(t, tc.code, status.Code(err))
			if tc.code == codes.AlreadyExists {
				require.Equal(t, "the existing image does not match the requested clone", status.Convert(err).Message())
			} else {
				require.Equal(t, tc.err.Error(), status.Convert(err).Message())
			}
			provider.AssertExpectations(t)
		})
	}
}

func TestCreateVolumeCloneRejectsNegativeCapacityBounds(t *testing.T) {
	for _, tc := range []struct {
		name            string
		required, limit int64
	}{
		{"required", -1, 0},
		{"limit", 128 * 1024 * 1024, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := &MockOpenNebulaVolumeProviderTestify{}
			provider.On("ResolveProvisioningDatastores", mock.Anything, mock.Anything).
				Return([]opennebula.Datastore{{ID: 100, Type: "local", Backend: "local"}}, nil).Once()
			client := reviewControllerClient(t, getTestControllerServer(provider))
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			response, err := client.CreateVolume(ctx, &csi.CreateVolumeRequest{
				Name:                "child",
				CapacityRange:       &csi.CapacityRange{RequiredBytes: tc.required, LimitBytes: tc.limit},
				VolumeCapabilities:  []*csi.VolumeCapability{newPublishReq("child", "node").VolumeCapability},
				Parameters:          map[string]string{storageClassParamDatastoreIDs: "100"},
				VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: "source"}}},
			})
			require.Nil(t, response)
			require.Equal(t, codes.InvalidArgument, status.Code(err))
			provider.AssertNotCalled(t, "CloneVolume", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			provider.AssertExpectations(t)
		})
	}
}

func TestCreateVolumeCloneWaitsForSourceExpansion(t *testing.T) {
	provider := &MockOpenNebulaVolumeProviderTestify{}
	server := getTestControllerServer(provider)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	expandStarted, allowExpansion := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(allowExpansion) })
	defer resume()
	cloneStarted := make(chan struct{})
	provider.On("ExpandVolume", mock.Anything, "source", int64(256*1024*1024), mock.Anything).
		Return(int64(256*1024*1024), nil).Once().Run(func(mock.Arguments) {
		close(expandStarted)
		<-allowExpansion
	})
	provider.On("ResolveProvisioningDatastores", mock.Anything, mock.Anything).
		Return([]opennebula.Datastore{{ID: 100, Type: "local", Backend: "local"}}, nil).Once()
	provider.On("CloneVolume", mock.Anything, "child", "source", mock.Anything).
		Return((*opennebula.VolumeCreateResult)(nil), opennebula.ErrCloneCapacity).Once().
		Run(func(mock.Arguments) { close(cloneStarted) })

	expandResult, cloneResult := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := server.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{
			VolumeId: "source", CapacityRange: &csi.CapacityRange{RequiredBytes: 256 * 1024 * 1024},
		})
		expandResult <- err
	}()
	select {
	case <-expandStarted:
	case err := <-expandResult:
		t.Fatalf("expansion returned before reaching the provider: %v", err)
	case <-ctx.Done():
		t.Fatal("expansion did not reach the provider")
	}
	go func() {
		_, err := server.CreateVolume(ctx, &csi.CreateVolumeRequest{
			Name: "child", VolumeCapabilities: []*csi.VolumeCapability{newPublishReq("child", "node").VolumeCapability},
			Parameters: map[string]string{storageClassParamDatastoreIDs: "100"},
			VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
				Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: "source"},
			}},
		})
		cloneResult <- err
	}()
	locks := server.driver.operationLocks
	require.Eventually(t, func() bool {
		if len(cloneResult) != 0 {
			return true
		}
		locks.mu.Lock()
		defer locks.mu.Unlock()
		ref := locks.locks[controllerVolumeLockKey("source")]
		return ref != nil && ref.refs == 2
	}, 5*time.Second, time.Millisecond, "clone must queue on the source operation lock")
	select {
	case <-cloneStarted:
		t.Fatal("clone reached the provider while its source was expanding")
	default:
	}
	require.Empty(t, cloneResult)
	resume()
	select {
	case err := <-expandResult:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("expansion did not complete")
	}
	select {
	case err := <-cloneResult:
		require.Equal(t, codes.OutOfRange, status.Code(err))
	case <-ctx.Done():
		t.Fatal("clone did not complete")
	}
	provider.AssertExpectations(t)
}

func TestCreateVolumeProviderConflictsHavePublicMessages(t *testing.T) {
	const private = "/private/cephfs/source-handle"
	conflict := fmt.Errorf("datastore 100 secret provider detail %s: %w", private, opennebula.ErrConflictingAttachmentEvidence)
	snapshot, err := opennebula.EncodeSharedVolumeSnapshotID(opennebula.SharedVolumeSnapshotMetadata{
		DatastoreID: 100, FSName: "fixture-filesystem", SubvolumeGroup: "fixture-group",
		SubvolumeName: "fixture-subvolume", SnapshotName: "fixture-snapshot",
	})
	require.NoError(t, err)
	for _, scenario := range []string{
		"resolve", "disk create", "disk clone", "shared create", "shared clone", "shared restore", "invalid shared source",
		"shared create claim loss", "shared clone claim loss", "shared restore claim loss",
	} {
		t.Run(scenario, func(t *testing.T) {
			block := &MockOpenNebulaVolumeProviderTestify{}
			shared := &MockSharedFilesystemProviderTestify{}
			server := getTestControllerServerWithAllowedTypes(block, shared, "local,cephfs")
			server.driver.featureGates.CephFSClones = true
			server.driver.featureGates.CephFSSnapshots = true
			req := &csi.CreateVolumeRequest{
				Name:               "child",
				VolumeCapabilities: []*csi.VolumeCapability{newPublishReq("child", "node").VolumeCapability},
				Parameters:         map[string]string{storageClassParamDatastoreIDs: "100"},
			}
			backend := "local"
			wantCode := codes.Unavailable
			wantMessage := "provider storage evidence conflicts; retry after provider reconciliation"
			operation, claimLost := strings.CutSuffix(scenario, " claim loss")
			providerErr := conflict
			if claimLost {
				providerErr = fmt.Errorf("%w; temporary seed fixture-reserved on source %s retained in datastore 100", errCephFSProvisioningClaimUnavailable, private)
				wantMessage = "CephFS provisioning claim incarnation could not be verified; retry provisioning"
			}
			switch operation {
			case "resolve":
				block.On("ResolveProvisioningDatastores", mock.Anything, mock.Anything).Return([]opennebula.Datastore(nil), conflict).Once()
			case "disk create":
				block.On("VolumeExists", mock.Anything, "child").Return(-1, -1, nil).Once()
				block.On("CreateVolume", mock.Anything, "child", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
					Return((*opennebula.VolumeCreateResult)(nil), conflict).Once()
			case "disk clone":
				block.On("CloneVolume", mock.Anything, "child", private, mock.Anything).Return((*opennebula.VolumeCreateResult)(nil), conflict).Once()
				req.VolumeContentSource = &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: private}}}
			case "shared create":
				backend = "cephfs"
				shared.On("CreateSharedVolume", mock.Anything, mock.Anything).Return((*opennebula.SharedVolumeCreateResult)(nil), providerErr).Once()
			case "shared clone":
				backend = "cephfs"
				shared.On("CloneSharedVolume", mock.Anything, mock.Anything).Return((*opennebula.SharedVolumeCreateResult)(nil), providerErr).Once()
				req.VolumeContentSource = &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: private}}}
			case "shared restore":
				backend = "cephfs"
				restoreErr := fmt.Errorf("cannot inspect shared snapshot %q: %w", snapshot, providerErr)
				shared.On("CloneSharedVolume", mock.Anything, mock.MatchedBy(func(req opennebula.SharedVolumeCloneRequest) bool {
					return req.SourceSnapshotID == snapshot
				})).Return((*opennebula.SharedVolumeCreateResult)(nil), restoreErr).Once()
				req.VolumeContentSource = &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Snapshot{Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snapshot}}}
			case "invalid shared source":
				backend = "cephfs"
				invalidSnapshot := snapshot + "/private-source"
				_, invalidSource := opennebula.DecodeSharedVolumeSnapshotID(invalidSnapshot)
				require.Error(t, invalidSource)
				shared.On("CloneSharedVolume", mock.Anything, mock.Anything).Return((*opennebula.SharedVolumeCreateResult)(nil), invalidSource).Once()
				req.VolumeContentSource = &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Snapshot{Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: invalidSnapshot}}}
				wantCode = codes.InvalidArgument
				wantMessage = "verify that the CephFS content source and destination use valid datastores"
			}
			if operation != "resolve" {
				block.On("ResolveProvisioningDatastores", mock.Anything, mock.Anything).
					Return([]opennebula.Datastore{{ID: 100, Type: backend, Backend: backend}}, nil).Once()
			}
			if backend == "cephfs" {
				req.Secrets = map[string]string{"adminID": "fixture", "adminKey": "fixture"}
			}
			resp, err := reviewControllerClient(t, server).CreateVolume(context.Background(), req)
			require.Nil(t, resp)
			require.Equal(t, wantCode, status.Code(err))
			require.Equal(t, wantMessage, status.Convert(err).Message())
			block.AssertExpectations(t)
			shared.AssertExpectations(t)
		})
	}
}

func TestCreateVolumeOnlyClassifiesProvenCephFSTargetCollisions(t *testing.T) {
	snapshot, err := opennebula.EncodeSharedVolumeSnapshotID(opennebula.SharedVolumeSnapshotMetadata{
		DatastoreID: 100, FSName: "fixture-filesystem", SubvolumeName: "source", SnapshotName: "fixture-snapshot",
	})
	require.NoError(t, err)
	for _, restore := range []bool{false, true} {
		for _, tc := range []struct {
			name, message string
			err           error
			code          codes.Code
		}{
			{"proven collision", "the existing CephFS target is bound to a different source", opennebula.ErrCloneTargetCollision, codes.AlreadyExists},
			{"unknown or drifting source", "failed to clone shared filesystem volume", opennebula.ErrCloneConflict, codes.Internal},
		} {
			t.Run(fmt.Sprintf("restore=%t/%s", restore, tc.name), func(t *testing.T) {
				block := &MockOpenNebulaVolumeProviderTestify{}
				shared := &MockSharedFilesystemProviderTestify{}
				block.On("ResolveProvisioningDatastores", mock.Anything, mock.Anything).
					Return([]opennebula.Datastore{{ID: 100, Type: "cephfs", Backend: "cephfs"}}, nil).Once()
				shared.On("CloneSharedVolume", mock.Anything, mock.Anything).Return(
					(*opennebula.SharedVolumeCreateResult)(nil), fmt.Errorf("source /private/fixture: %w", tc.err),
				).Once()
				server := getTestControllerServerWithAllowedTypes(block, shared, "local,cephfs")
				server.driver.featureGates.CephFSClones = true
				server.driver.featureGates.CephFSSnapshots = true
				req := &csi.CreateVolumeRequest{
					Name:               "child",
					VolumeCapabilities: []*csi.VolumeCapability{newPublishReq("child", "node").VolumeCapability},
					Parameters:         map[string]string{storageClassParamDatastoreIDs: "100"},
					Secrets:            map[string]string{"adminID": "fixture", "adminKey": "fixture"},
					VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
						Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: "fixture-source"},
					}},
				}
				if restore {
					req.VolumeContentSource = &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Snapshot{
						Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snapshot},
					}}
				}
				resp, err := reviewControllerClient(t, server).CreateVolume(context.Background(), req)
				require.Nil(t, resp)
				require.Equal(t, tc.code, status.Code(err))
				require.Equal(t, tc.message, status.Convert(err).Message())
				block.AssertExpectations(t)
				shared.AssertExpectations(t)
			})
		}
	}
}
