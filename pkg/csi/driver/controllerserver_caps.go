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
	"fmt"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/kubernetes-csi/csi-lib-utils/protosanitizer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
	"math"
	"slices"
	"strconv"
	"strings"
)

func (s *ControllerServer) ListVolumes(ctx context.Context, req *csi.ListVolumesRequest) (*csi.ListVolumesResponse, error) {
	klog.V(1).InfoS("ListVolumes called", "req", protosanitizer.StripSecrets(req))

	maxEntries := req.GetMaxEntries()
	if maxEntries < 0 {
		klog.V(0).ErrorS(nil, "Invalid max entries",
			"method", "ListVolumes", "maxEntries", maxEntries)
		return nil, status.Error(codes.Aborted, "invalid max_entries")
	}

	startingToken := req.GetStartingToken()
	start := 0
	if startingToken != "" {
		var err error
		start, err = strconv.Atoi(startingToken)
		if err != nil || start < 0 {
			klog.V(0).ErrorS(err, "Invalid starting token",
				"method", "ListVolumes", "startingToken", startingToken)
			return nil, status.Error(codes.Aborted, "invalid starting_token")
		}
	}

	// Read one extra owned image in the same pool observation. A full
	// final page must not produce a spurious continuation.
	limit := maxEntries
	if limit == math.MaxInt32 {
		limit = 0 // unbounded, avoiding int32 overflow
	} else if limit > 0 {
		limit++
	}
	volumes, err := s.volumeProvider.ListVolumes(ctx, DefaultDriverName, limit, startingToken)
	if err != nil {
		if status.Code(err) == codes.Aborted {
			return nil, err
		}
		klog.V(0).ErrorS(err, "Failed to list volumes",
			"method", "ListVolumes", "error", err.Error())
		return nil, status.Error(codes.Internal, "failed to list volumes")
	}

	nextToken := ""
	if maxEntries > 0 && len(volumes) > int(maxEntries) {
		volumes = volumes[:maxEntries]
		nextToken = strconv.Itoa(start + len(volumes))
	}
	entries := make([]*csi.ListVolumesResponse_Entry, 0, len(volumes))

	for _, volumeId := range volumes {
		volume := &csi.Volume{
			VolumeId: volumeId,
		}

		entry := &csi.ListVolumesResponse_Entry{
			Volume: volume,
		}

		entries = append(entries, entry)
	}

	klog.V(1).InfoS("Volumes listed successfully",
		"method", "ListVolumes", "volumeCount", len(entries), "startingToken", req.GetStartingToken())

	return &csi.ListVolumesResponse{
		Entries:   entries,
		NextToken: nextToken,
	}, nil
}

// TODO: Implement methods specified in https://github.com/container-storage-interface/spec/blob/98819c45a37a67e0cd466bd02b813faf91af4e45/spec.md#controller-service-rpc
func (s *ControllerServer) ControllerGetCapabilities(ctx context.Context, req *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
	klog.V(1).InfoS("ControllerGetCapabilities called", "req", protosanitizer.StripSecrets(req))

	snapshotCreation := s.sharedFilesystemProvider != nil && s.driver.featureGates.CephFSSnapshots &&
		slices.Contains(s.driver.getAllowedDatastoreTypes(), "cephfs")
	capabilities := make([]*csi.ControllerServiceCapability, 0, len(controllerCapabilityTypes))
	for _, cap := range controllerCapabilityTypes {
		if cap == csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT && !snapshotCreation {
			continue
		}
		capabilities = append(capabilities, &csi.ControllerServiceCapability{
			Type: &csi.ControllerServiceCapability_Rpc{
				Rpc: &csi.ControllerServiceCapability_RPC{Type: cap},
			},
		})
	}

	klog.V(1).InfoS("Controller capabilities retrieved successfully",
		"method", "ControllerGetCapabilities", "capabilitiesCount", len(capabilities))

	return &csi.ControllerGetCapabilitiesResponse{Capabilities: capabilities}, nil
}

func unsupportedRWXError(mode csi.VolumeCapability_AccessMode_Mode, profiles []opennebula.BackendCapabilityProfile) error {
	backends := unsupportedFilesystemRWXBackends(profiles)
	return fmt.Errorf(
		"access mode %q is not supported for VM-attached block volumes; ReadWriteMany requires a shared-filesystem StorageClass (such as CephFS or NFS). Configured backends without filesystem RWX support: %s",
		mode.String(),
		strings.Join(backends, ", "),
	)
}

func backendCapabilityProfiles(backends []string) []opennebula.BackendCapabilityProfile {
	if len(backends) == 0 {
		backends = []string{"local", "ceph", "cephfs"}
	}

	profiles := make([]opennebula.BackendCapabilityProfile, 0, len(backends))
	seen := make(map[string]struct{}, len(backends))
	for _, backend := range backends {
		profile := opennebula.GetBackendCapabilityProfile(backend)
		if _, ok := seen[profile.Backend]; ok {
			continue
		}
		seen[profile.Backend] = struct{}{}
		profiles = append(profiles, profile)
	}

	return profiles
}

func unsupportedFilesystemRWXBackends(profiles []opennebula.BackendCapabilityProfile) []string {
	backends := make([]string, 0, len(profiles))
	for _, profile := range profiles {
		if !profile.SupportsFilesystemRWX {
			backends = append(backends, profile.Backend)
		}
	}
	if len(backends) == 0 {
		return []string{"configured backends"}
	}

	return backends
}

func supportedAccessModeNames() []string {
	names := make([]string, 0, len(supportedAccessModes))
	for _, mode := range supportedAccessModes {
		names = append(names, mode.String())
	}

	return names
}
