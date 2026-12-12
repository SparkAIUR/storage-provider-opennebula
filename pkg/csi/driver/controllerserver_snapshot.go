/*
Copyright 2025, OpenNebula Project, OpenNebula Systems.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package driver

import (
	"context"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/kubernetes-csi/csi-lib-utils/protosanitizer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/klog/v2"
	"strings"
	"time"
)

func (s *ControllerServer) CreateSnapshot(ctx context.Context, req *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
	started := time.Now()
	klog.V(1).InfoS("CreateSnapshot called", "req", protosanitizer.StripSecrets(req))

	if strings.TrimSpace(req.GetName()) == "" {
		s.driver.metrics.RecordSnapshot("disk", "create", "invalid_argument")
		return nil, status.Error(codes.InvalidArgument, "snapshot name is required")
	}
	if strings.TrimSpace(req.GetSourceVolumeId()) == "" {
		s.driver.metrics.RecordSnapshot("disk", "create", "invalid_argument")
		return nil, status.Error(codes.InvalidArgument, "source volume ID is required")
	}
	if opennebula.IsSharedFilesystemVolumeID(req.GetSourceVolumeId()) {
		if s.sharedFilesystemProvider == nil {
			return nil, status.Error(codes.FailedPrecondition, "shared filesystem provider is not configured")
		}
		if !s.driver.featureGates.CephFSSnapshots {
			s.driver.metrics.RecordSnapshot("cephfs", "create", "unimplemented")
			return nil, status.Error(codes.Unimplemented, "CephFS snapshots are disabled by feature gate")
		}

		snapshot, err := s.sharedFilesystemProvider.CreateSharedSnapshot(ctx, req.GetSourceVolumeId(), req.GetName(), req.GetSecrets())
		if err != nil {
			s.driver.metrics.RecordSnapshot("cephfs", "create", "internal")
			return nil, status.Error(codes.Internal, err.Error())
		}

		s.driver.metrics.RecordSnapshot("cephfs", "create", "success")
		s.driver.metrics.RecordOperation("create_snapshot", "cephfs", "success", time.Since(started))
		return &csi.CreateSnapshotResponse{
			Snapshot: &csi.Snapshot{
				SizeBytes:      snapshot.SizeBytes,
				SnapshotId:     snapshot.SnapshotID,
				SourceVolumeId: snapshot.SourceVolumeID,
				CreationTime:   timestamppb.New(snapshot.CreationTime),
				ReadyToUse:     snapshot.ReadyToUse,
			},
		}, nil
	}

	return nil, status.Error(codes.Unimplemented, "new disk snapshot creation is unavailable until backend lifecycle qualification")

}

func (s *ControllerServer) DeleteSnapshot(ctx context.Context, req *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error) {
	started := time.Now()
	klog.V(1).InfoS("DeleteSnapshot called", "req", protosanitizer.StripSecrets(req))

	if strings.TrimSpace(req.GetSnapshotId()) == "" {
		s.driver.metrics.RecordSnapshot("disk", "delete", "invalid_argument")
		return nil, status.Error(codes.InvalidArgument, "snapshot ID is required")
	}
	if opennebula.IsSharedFilesystemSnapshotID(req.GetSnapshotId()) {
		if s.sharedFilesystemProvider == nil {
			return nil, status.Error(codes.FailedPrecondition, "shared filesystem provider is not configured")
		}
		if !s.driver.featureGates.CephFSSnapshots {
			s.driver.metrics.RecordSnapshot("cephfs", "delete", "unimplemented")
			return nil, status.Error(codes.Unimplemented, "CephFS snapshots are disabled by feature gate")
		}
		if err := s.sharedFilesystemProvider.DeleteSharedSnapshot(ctx, req.GetSnapshotId(), req.GetSecrets()); err != nil {
			s.driver.metrics.RecordSnapshot("cephfs", "delete", "internal")
			return nil, status.Error(codes.Internal, err.Error())
		}
		s.driver.metrics.RecordSnapshot("cephfs", "delete", "success")
		s.driver.metrics.RecordOperation("delete_snapshot", "cephfs", "success", time.Since(started))
		return &csi.DeleteSnapshotResponse{}, nil
	}

	if err := s.volumeProvider.DeleteSnapshot(ctx, req.GetSnapshotId()); err != nil {
		s.driver.metrics.RecordSnapshot("disk", "delete", "internal")
		return nil, diskSnapshotError(err)
	}

	s.driver.metrics.RecordSnapshot("disk", "delete", "success")
	s.driver.metrics.RecordOperation("delete_snapshot", "disk", "success", time.Since(started))
	return &csi.DeleteSnapshotResponse{}, nil
}

func (s *ControllerServer) ListSnapshots(ctx context.Context, req *csi.ListSnapshotsRequest) (*csi.ListSnapshotsResponse, error) {
	klog.V(1).InfoS("ListSnapshots called", "req", protosanitizer.StripSecrets(req))

	sharedSnapshot := opennebula.IsSharedFilesystemSnapshotID(req.GetSnapshotId())
	sharedVolume := opennebula.IsSharedFilesystemVolumeID(req.GetSourceVolumeId())
	if req.GetSnapshotId() != "" && req.GetSourceVolumeId() != "" && sharedSnapshot != sharedVolume {
		return &csi.ListSnapshotsResponse{}, nil
	}
	if sharedSnapshot || sharedVolume {
		if s.sharedFilesystemProvider == nil {
			return nil, status.Error(codes.FailedPrecondition, "shared filesystem provider is not configured")
		}
		if !s.driver.featureGates.CephFSSnapshots {
			return nil, status.Error(codes.Unimplemented, "CephFS snapshots are disabled by feature gate")
		}

		snapshots, nextToken, err := s.sharedFilesystemProvider.ListSharedSnapshots(ctx, req.GetSnapshotId(), req.GetSourceVolumeId(), req.GetMaxEntries(), req.GetStartingToken(), req.GetSecrets())
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}

		entries := make([]*csi.ListSnapshotsResponse_Entry, 0, len(snapshots))
		for _, snapshot := range snapshots {
			entries = append(entries, &csi.ListSnapshotsResponse_Entry{
				Snapshot: &csi.Snapshot{
					SizeBytes:      snapshot.SizeBytes,
					SnapshotId:     snapshot.SnapshotID,
					SourceVolumeId: snapshot.SourceVolumeID,
					CreationTime:   timestamppb.New(snapshot.CreationTime),
					ReadyToUse:     snapshot.ReadyToUse,
				},
			})
		}

		return &csi.ListSnapshotsResponse{
			Entries:   entries,
			NextToken: nextToken,
		}, nil
	}

	snapshots, nextToken, err := s.volumeProvider.ListSnapshots(ctx, req.GetSnapshotId(), req.GetSourceVolumeId(), req.GetMaxEntries(), req.GetStartingToken())
	if err != nil {
		return nil, diskSnapshotError(err)
	}

	entries := make([]*csi.ListSnapshotsResponse_Entry, 0, len(snapshots))
	for _, snapshot := range snapshots {
		entries = append(entries, &csi.ListSnapshotsResponse_Entry{
			Snapshot: &csi.Snapshot{
				SizeBytes:      snapshot.SizeBytes,
				SnapshotId:     snapshot.SnapshotID,
				SourceVolumeId: snapshot.SourceVolumeID,
				CreationTime:   timestamppb.New(snapshot.CreationTime),
				ReadyToUse:     snapshot.ReadyToUse,
			},
		})
	}

	return &csi.ListSnapshotsResponse{
		Entries:   entries,
		NextToken: nextToken,
	}, nil
}

func diskSnapshotError(err error) error {
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Unavailable, "disk snapshot operation could not be verified")
}
