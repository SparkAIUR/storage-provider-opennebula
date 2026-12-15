package opennebula

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/OpenNebula/one/src/oca/go/src/goca"
	datastoreSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/datastore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
	utilexec "k8s.io/utils/exec"
)

const (
	cephProvisionerSecretAdminIDKey  = "adminID"
	cephProvisionerSecretAdminKeyKey = "adminKey"
	cephFsCommandBin                 = "ceph"
	cephFSCloneTimeout               = 5 * time.Minute
	cephFSClonePollInterval          = 2 * time.Second
	// cephFSSeedCleanupTimeout bounds seed removal and clone probes that run
	// after the caller's context has ended.
	cephFSSeedCleanupTimeout = time.Minute
)

type CephFSVolumeProvider struct {
	mutating         sync.Map
	ctrl             *goca.Controller
	exec             utilexec.Interface
	selectionRuntime *datastoreSelectionRuntime
}

func NewCephFSVolumeProvider(client *OpenNebulaClient, exec utilexec.Interface) (*CephFSVolumeProvider, error) {
	if client == nil {
		return nil, fmt.Errorf("client reference is nil")
	}
	if exec == nil {
		return nil, fmt.Errorf("exec reference is nil")
	}

	return &CephFSVolumeProvider{
		ctrl:             goca.NewController(client.Client),
		exec:             exec,
		selectionRuntime: newDatastoreSelectionRuntime(),
	}, nil
}

// CSI handles change across recreations. Fence the backing name itself,
// including aliases and sanitized names, through the final readback.
func (p *CephFSVolumeProvider) acquireSubvolume(name string) (func(), error) {
	if _, busy := p.mutating.LoadOrStore(name, struct{}{}); busy {
		return nil, status.Error(codes.Aborted, "CephFS subvolume operation already in progress")
	}
	return func() { p.mutating.Delete(name) }, nil
}

func (p *CephFSVolumeProvider) CreateSharedVolume(ctx context.Context, req SharedVolumeRequest) (*SharedVolumeCreateResult, error) {
	if req.Selection.ValidationClaimUID != "" {
		return nil, ErrCephFSInventoryValidationDisabled
	}
	if strings.TrimSpace(req.Name) == "" {
		return nil, fmt.Errorf("shared volume name cannot be empty")
	}

	candidates, err := p.resolveProvisioningDatastores(ctx, req.Selection)
	if err != nil {
		return nil, err
	}

	staticPath := sharedFilesystemPath(req.Parameters)
	overrideGroup := sharedFilesystemSubvolumeGroup(req.Parameters)
	if staticPath == "" {
		release, err := p.acquireSubvolume(sanitizeSubvolumeName(req.Name))
		if err != nil {
			return nil, err
		}
		defer release()
	}
	var insufficientCapacity []string
	var candidateErrors []error
	attemptedDatastores := make([]int, 0, len(candidates))

	for _, datastore := range candidates {
		attemptedDatastores = append(attemptedDatastores, datastore.ID)
		metadata := SharedVolumeMetadata{
			DatastoreID:    datastore.ID,
			FSName:         datastore.CephFS.FSName,
			SubvolumeGroup: datastore.CephFS.SubvolumeGroup,
			Backend:        sharedBackendCephFS,
		}
		if overrideGroup != "" {
			metadata.SubvolumeGroup = overrideGroup
		}

		if staticPath != "" {
			metadata.Mode = SharedVolumeModeStatic
			metadata.Subpath, err = normalizeSharedSubpath(datastore.CephFS.RootPath, staticPath)
			if err != nil {
				return nil, err
			}
			// Static registration does not mutate Ceph, but the resolved
			// datastore must pass the same authority as a numeric identifier
			// so an alias cannot bypass a maintenance hold.
			if err := p.authorizeCephFSProvisioning(ctx, req.Selection, datastore); err != nil {
				var authErr *candidateAuthorizationError
				if errors.As(err, &authErr) && ctx.Err() == nil {
					p.selectionRuntime.recordResult(datastore.ID, false)
					candidateErrors = append(candidateErrors, authErr.cause)
					continue
				}
				return nil, err
			}

			volumeID, err := EncodeSharedVolumeID(metadata)
			if err != nil {
				return nil, err
			}

			return &SharedVolumeCreateResult{
				VolumeID:              volumeID,
				CapacityBytes:         req.SizeBytes,
				Datastore:             datastore,
				Metadata:              metadata,
				FallbackUsed:          len(attemptedDatastores) > 1,
				AttemptedDatastoreIDs: append([]int(nil), attemptedDatastores...),
			}, nil
		}

		if metadata.SubvolumeGroup == "" {
			candidateErrors = append(candidateErrors, &datastoreConfigError{message: fmt.Sprintf("datastore %d is missing a CephFS subvolume group", datastore.ID)})
			continue
		}

		metadata.Mode = SharedVolumeModeDynamic
		metadata.SubvolumeName = sanitizeSubvolumeName(req.Name)

		finishAttempt := p.selectionRuntime.beginAttempt(datastore.ID)
		subpath, reused, err := p.ensureSubvolume(ctx, datastore, metadata, req.SizeBytes, req.Secrets, func() error {
			return p.authorizeCephFSProvisioning(ctx, req.Selection, datastore)
		})
		finishAttempt()
		p.selectionRuntime.recordResult(datastore.ID, err == nil)
		if err != nil {
			if IsDatastoreCapacityError(err) {
				insufficientCapacity = append(insufficientCapacity, strconv.Itoa(datastore.ID))
				continue
			}
			var authErr *candidateAuthorizationError
			if errors.As(err, &authErr) && ctx.Err() == nil {
				candidateErrors = append(candidateErrors, authErr.cause)
				continue
			}
			return nil, err
		}
		if subpath == "" {
			subpath, err = p.getSubvolumePath(ctx, datastore, metadata, req.Secrets)
			if err != nil {
				return nil, err
			}
		}
		metadata.Subpath = cleanSharedPath(subpath)
		capacityBytes := req.SizeBytes
		if reused || req.SizeBytes > 0 {
			capacityBytes, err = p.readSubvolumeQuota(ctx, datastore, metadata, req.Secrets)
			if err != nil {
				return nil, err
			}
		}
		if err := checkCephFSProvisionedCapacity(capacityBytes, req.Selection, reused); err != nil {
			return nil, err
		}

		volumeID, err := EncodeSharedVolumeID(metadata)
		if err != nil {
			return nil, err
		}
		if err := p.verifyCephFSBacking(ctx, &req.Selection, datastore); err != nil {
			return nil, err
		}
		if err := req.Selection.CheckProvisioningClaim(ctx); err != nil {
			return nil, err
		}

		return &SharedVolumeCreateResult{
			VolumeID:              volumeID,
			CapacityBytes:         capacityBytes,
			Datastore:             datastore,
			Metadata:              metadata,
			Reused:                reused,
			FallbackUsed:          len(attemptedDatastores) > 1,
			AttemptedDatastoreIDs: append([]int(nil), attemptedDatastores...),
		}, nil
	}

	if len(candidateErrors) == 0 && len(insufficientCapacity) == 0 {
		return nil, &datastoreConfigError{message: "no eligible CephFS datastores were available for shared filesystem provisioning"}
	}
	return nil, aggregateCandidateErrors(
		"create shared volume",
		candidateErrors,
		insufficientCapacity,
		fmt.Sprintf("none of the configured CephFS datastores had enough free capacity for %d bytes; attempted datastores: %s", req.SizeBytes, strings.Join(insufficientCapacity, ",")),
	)
}

func (p *CephFSVolumeProvider) DeleteSharedVolume(ctx context.Context, volumeID string, secrets map[string]string) error {
	metadata, datastore, err := p.validateSharedVolumeWith(ctx, volumeID, true)
	if err != nil {
		return err
	}
	if metadata.Mode == SharedVolumeModeStatic {
		return nil
	}
	release, err := p.acquireSubvolume(metadata.SubvolumeName)
	if err != nil {
		return err
	}
	defer release()
	if err := p.verifyDynamicSubvolume(ctx, datastore, metadata, secrets); err != nil {
		if errors.Is(err, errCephSubvolumeNotFound) {
			return nil
		}
		return err
	}

	args := []string{"fs", "subvolume", "rm", metadata.FSName, metadata.SubvolumeName}
	if metadata.SubvolumeGroup != "" {
		args = append(args, "--group_name", metadata.SubvolumeGroup)
	}

	_, err = p.runCephCommand(ctx, datastore, secrets, args...)
	if errors.Is(err, errCephSubvolumeNotFound) {
		return nil
	}
	return err
}

func (p *CephFSVolumeProvider) PublishSharedVolume(ctx context.Context, volumeID string, readonly bool) (map[string]string, error) {
	metadata, datastore, err := p.validateSharedVolume(ctx, volumeID)
	if err != nil {
		return nil, err
	}

	publishContext := map[string]string{
		publishContextShareBackend:   sharedBackendCephFS,
		publishContextCephFSMonitors: strings.Join(datastore.CephFS.Monitors, ","),
		publishContextCephFSFSName:   metadata.FSName,
		publishContextCephFSSubpath:  metadata.Subpath,
		publishContextCephFSReadonly: strconv.FormatBool(readonly),
	}
	if len(datastore.CephFS.MountOptions) > 0 {
		publishContext[publishContextCephFSMounts] = strings.Join(datastore.CephFS.MountOptions, ",")
	}

	return publishContext, nil
}

func (p *CephFSVolumeProvider) ExpandSharedVolume(ctx context.Context, volumeID string, sizeBytes int64, secrets map[string]string) (int64, error) {
	if err := checkExpansionLimit(ctx, sizeBytes); err != nil {
		return 0, err
	}
	if sizeBytes <= 0 {
		return 0, &datastoreConfigError{message: "requested CephFS volume size must be greater than zero"}
	}

	metadata, datastore, err := p.validateSharedVolumeWith(ctx, volumeID, true)
	if err != nil {
		return 0, err
	}
	release, err := p.acquireSubvolume(metadata.SubvolumeName)
	if err != nil {
		return 0, err
	}
	defer release()
	if err := p.verifyDynamicSubvolume(ctx, datastore, metadata, secrets); err != nil {
		return 0, err
	}
	return p.expandDynamicSubvolume(ctx, datastore, metadata, sizeBytes, secrets)
}

// The caller holds the name fence. A group override is valid, so query
// exactly the group in the handle, never the current datastore default.
func (p *CephFSVolumeProvider) verifyDynamicSubvolume(ctx context.Context, datastore Datastore, metadata SharedVolumeMetadata, secrets map[string]string) error {
	if metadata.Mode != SharedVolumeModeDynamic || metadata.Backend != sharedBackendCephFS ||
		strings.TrimSpace(metadata.SubvolumeName) == "" || strings.TrimSpace(metadata.SubvolumeGroup) == "" ||
		metadata.Subpath == "/" || cleanSharedPath(metadata.Subpath) != metadata.Subpath {
		return &datastoreConfigError{message: "invalid dynamic CephFS subvolume metadata"}
	}
	if datastore.Backend != datastoreTypeCephFS || metadata.FSName != datastore.CephFS.FSName {
		return fmt.Errorf("%w: CephFS filesystem differs from the handle", ErrConflictingAttachmentEvidence)
	}
	current, err := p.lookupHandleDatastore(ctx, metadata.DatastoreID, true)
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if err != nil || cephFSBackingIdentity(datastoreFromSchema(current)) != cephFSBackingIdentity(datastore) {
		return fmt.Errorf("%w: CephFS backing for datastore %d changed or could not be verified", ErrConflictingAttachmentEvidence, metadata.DatastoreID)
	}
	path, err := p.getSubvolumePath(ctx, datastore, metadata, secrets)
	if err != nil {
		return err
	}
	if path != metadata.Subpath {
		return fmt.Errorf("%w: CephFS subvolume path differs from the handle", ErrConflictingAttachmentEvidence)
	}
	return ctx.Err()
}

func (p *CephFSVolumeProvider) CreateSharedSnapshot(ctx context.Context, sourceVolumeID string, snapshotName string, secrets map[string]string) (*VolumeSnapshot, error) {
	metadata, datastore, err := p.validateSharedVolume(ctx, sourceVolumeID)
	if err != nil {
		return nil, err
	}
	if metadata.Mode != SharedVolumeModeDynamic {
		return nil, &datastoreConfigError{message: fmt.Sprintf("shared volume %q is static and cannot be snapshotted", sourceVolumeID)}
	}

	snapshotName = sanitizeCephFSSnapshotName(snapshotName)
	snapshotMetadata := SharedVolumeSnapshotMetadata{
		DatastoreID:    metadata.DatastoreID,
		Backend:        sharedSnapshotBackendCephFS,
		FSName:         metadata.FSName,
		SubvolumeGroup: metadata.SubvolumeGroup,
		SubvolumeName:  metadata.SubvolumeName,
		SnapshotName:   snapshotName,
		SourceVolumeID: sourceVolumeID,
	}

	info, err := p.getSnapshotInfo(ctx, datastore, snapshotMetadata, secrets)
	if errors.Is(err, errCephSnapshotNotFound) {
		if err := p.createSubvolumeSnapshot(ctx, datastore, metadata, snapshotName, secrets); err != nil {
			return nil, err
		}
		info, err = p.getSnapshotInfo(ctx, datastore, snapshotMetadata, secrets)
	}
	if err != nil {
		return nil, err
	}

	if info.CreatedAt.IsZero() {
		return nil, fmt.Errorf("CephFS snapshot %q has no verified creation time", snapshotName)
	}
	snapshotMetadata.CreationUnix = info.CreatedAt.Unix()
	if info.HasFractionalTime {
		nanosecond := info.CreatedAt.Nanosecond()
		snapshotMetadata.CreationNanosecond = &nanosecond
	}
	snapshotID, err := EncodeSharedVolumeSnapshotID(snapshotMetadata)
	if err != nil {
		return nil, err
	}

	return &VolumeSnapshot{
		SnapshotID:     snapshotID,
		SourceVolumeID: sourceVolumeID,
		CreationTime:   info.CreatedAt,
		SizeBytes:      info.BytesQuota,
		ReadyToUse:     true,
	}, nil
}

func (p *CephFSVolumeProvider) DeleteSharedSnapshot(ctx context.Context, snapshotID string, secrets map[string]string) error {
	metadata, datastore, err := p.validateSharedSnapshot(ctx, snapshotID)
	if err != nil {
		return err
	}
	if metadata.hasCreationTime() {
		if _, err := p.readSnapshotForMutation(ctx, datastore, metadata, secrets); err != nil {
			if isCephSnapshotHandleAbsent(err) {
				return nil
			}
			return err
		}
	}

	args := []string{"fs", "subvolume", "snapshot", "rm", metadata.FSName, metadata.SubvolumeName, metadata.SnapshotName}
	if metadata.SubvolumeGroup != "" {
		args = append(args, "--group_name", metadata.SubvolumeGroup)
	}
	args = append(args, "--force")

	_, err = p.runCephCommand(ctx, datastore, secrets, args...)
	if errors.Is(err, errCephSnapshotNotFound) || errors.Is(err, errCephSubvolumeNotFound) {
		return nil
	}
	return err
}

func (p *CephFSVolumeProvider) ListSharedSnapshots(ctx context.Context, snapshotID string, sourceVolumeID string, maxEntries int32, startingToken string, secrets map[string]string) ([]VolumeSnapshot, string, error) {
	if maxEntries < 0 {
		return nil, "", fmt.Errorf("maxEntries must be non-negative")
	}

	start := 0
	if strings.TrimSpace(startingToken) != "" {
		value, err := strconv.Atoi(startingToken)
		if err != nil || value < 0 {
			return nil, "", fmt.Errorf("invalid starting token %q", startingToken)
		}
		start = value
	}

	var snapshots []VolumeSnapshot

	switch {
	case strings.TrimSpace(snapshotID) != "":
		metadata, datastore, err := p.validateSharedSnapshot(ctx, snapshotID)
		if err != nil {
			return nil, "", err
		}
		if sourceVolumeID != "" && sourceVolumeID != metadata.SourceVolumeID {
			return nil, "", nil
		}
		var info cephFSSnapshotInfo
		if len(secrets) > 0 {
			info, err = p.getSnapshotInfo(ctx, datastore, metadata, secrets)
			if isCephSnapshotHandleAbsent(err) {
				return nil, "", nil
			}
			if err != nil {
				return nil, "", err
			}
		}
		snapshots = append(snapshots, VolumeSnapshot{
			SnapshotID:     snapshotID,
			SourceVolumeID: metadata.SourceVolumeID,
			CreationTime:   info.listCreationTime(metadata),
			SizeBytes:      info.BytesQuota,
			ReadyToUse:     len(secrets) > 0,
		})
	case strings.TrimSpace(sourceVolumeID) != "":
		volumeMetadata, datastore, err := p.validateSharedVolume(ctx, sourceVolumeID)
		if err != nil {
			return nil, "", err
		}
		if volumeMetadata.Mode != SharedVolumeModeDynamic {
			return nil, "", &datastoreConfigError{message: fmt.Sprintf("shared volume %q is static and does not support snapshots", sourceVolumeID)}
		}

		names, err := p.listSnapshotNames(ctx, datastore, volumeMetadata, secrets)
		if err != nil {
			return nil, "", err
		}
		sort.Strings(names)
		if start > len(names) {
			return nil, "", fmt.Errorf("starting token %q is out of range", startingToken)
		}
		end := len(names)
		nextToken := ""
		if maxEntries > 0 && start+int(maxEntries) < end {
			end = start + int(maxEntries)
			nextToken = strconv.Itoa(end)
		}

		snapshots = make([]VolumeSnapshot, 0, end-start)
		for _, name := range names[start:end] {
			snapshotMetadata := SharedVolumeSnapshotMetadata{
				DatastoreID:    volumeMetadata.DatastoreID,
				Backend:        sharedSnapshotBackendCephFS,
				FSName:         volumeMetadata.FSName,
				SubvolumeGroup: volumeMetadata.SubvolumeGroup,
				SubvolumeName:  volumeMetadata.SubvolumeName,
				SnapshotName:   name,
				SourceVolumeID: sourceVolumeID,
			}
			info, err := p.getSnapshotInfo(ctx, datastore, snapshotMetadata, secrets)
			if err != nil {
				return nil, "", err
			}
			encodedSnapshotID, err := EncodeSharedVolumeSnapshotID(snapshotMetadata)
			if err != nil {
				return nil, "", err
			}
			snapshots = append(snapshots, VolumeSnapshot{
				SnapshotID:     encodedSnapshotID,
				SourceVolumeID: sourceVolumeID,
				CreationTime:   info.listCreationTime(snapshotMetadata),
				SizeBytes:      info.BytesQuota,
				ReadyToUse:     true,
			})
		}
		return snapshots, nextToken, nil
	default:
		return nil, "", &datastoreConfigError{message: "listing all CephFS snapshots without a source volume is not supported"}
	}

	if start > len(snapshots) {
		return nil, "", fmt.Errorf("starting token %q is out of range", startingToken)
	}

	end := len(snapshots)
	nextToken := ""
	if maxEntries > 0 && start+int(maxEntries) < len(snapshots) {
		end = start + int(maxEntries)
		nextToken = strconv.Itoa(end)
	}

	return append([]VolumeSnapshot(nil), snapshots[start:end]...), nextToken, nil
}

func (p *CephFSVolumeProvider) ValidateSharedVolume(ctx context.Context, volumeID string) (*SharedVolumeMetadata, error) {
	metadata, _, err := p.validateSharedVolume(ctx, volumeID)
	if err != nil {
		return nil, err
	}

	return &metadata, nil
}

func (p *CephFSVolumeProvider) validateSharedVolume(ctx context.Context, volumeID string) (SharedVolumeMetadata, Datastore, error) {
	return p.validateSharedVolumeWith(ctx, volumeID, false)
}

// validateSharedVolumeWith resolves a volume handle's datastore. Clone
// sources, deletion and expansion require unique, verified datastore identity.
func (p *CephFSVolumeProvider) validateSharedVolumeWith(ctx context.Context, volumeID string, strict bool) (SharedVolumeMetadata, Datastore, error) {
	metadata, err := DecodeSharedVolumeID(volumeID)
	if err != nil {
		return SharedVolumeMetadata{}, Datastore{}, err
	}

	sourceDatastore, err := p.lookupHandleDatastore(ctx, metadata.DatastoreID, strict)
	if err != nil {
		return SharedVolumeMetadata{}, Datastore{}, fmt.Errorf("failed to inspect datastores for shared volume %q: %w", volumeID, err)
	}

	datastore := datastoreFromSchema(sourceDatastore)
	if datastore.CephFS == nil {
		return SharedVolumeMetadata{}, Datastore{}, &datastoreConfigError{message: fmt.Sprintf("datastore %d no longer validates as a CephFS datastore", metadata.DatastoreID)}
	}

	return metadata, datastore, nil
}

func (p *CephFSVolumeProvider) validateSharedSnapshot(ctx context.Context, snapshotID string) (SharedVolumeSnapshotMetadata, Datastore, error) {
	return p.validateSharedSnapshotWith(ctx, snapshotID, false)
}

func (p *CephFSVolumeProvider) validateSharedSnapshotWith(ctx context.Context, snapshotID string, strict bool) (SharedVolumeSnapshotMetadata, Datastore, error) {
	metadata, err := DecodeSharedVolumeSnapshotID(snapshotID)
	if err != nil {
		return SharedVolumeSnapshotMetadata{}, Datastore{}, err
	}
	if strings.HasPrefix(metadata.SnapshotName, cephFSSeedPrefix) {
		// The reserved seed namespace is private to the clone lifecycle.
		return SharedVolumeSnapshotMetadata{}, Datastore{}, &datastoreConfigError{message: fmt.Sprintf("snapshot %q is a driver-owned clone seed, not a CSI snapshot", metadata.SnapshotName)}
	}

	sourceDatastore, err := p.lookupHandleDatastore(ctx, metadata.DatastoreID, strict)
	if err != nil {
		return SharedVolumeSnapshotMetadata{}, Datastore{}, fmt.Errorf("failed to inspect datastores for shared snapshot %q: %w", snapshotID, err)
	}

	datastore := datastoreFromSchema(sourceDatastore)
	if datastore.CephFS == nil {
		return SharedVolumeSnapshotMetadata{}, Datastore{}, &datastoreConfigError{message: fmt.Sprintf("datastore %d no longer validates as a CephFS datastore", metadata.DatastoreID)}
	}

	return metadata, datastore, nil
}

func (p *CephFSVolumeProvider) lookupHandleDatastore(ctx context.Context, datastoreID int, strict bool) (datastoreSchema.Datastore, error) {
	if strict {
		rows, err := readDatastoreAuthorityPool(ctx, p.ctrl)
		if err != nil {
			return datastoreSchema.Datastore{}, err
		}
		return selectDatastoreAuthority(rows, datastoreID, false)
	}
	pool, err := p.ctrl.Datastores().InfoContext(ctx)
	CloseClientErrorResponse(err)
	if err != nil {
		return datastoreSchema.Datastore{}, err
	}
	for _, ds := range pool.Datastores {
		if ds.ID == datastoreID {
			return ds, nil
		}
	}
	return datastoreSchema.Datastore{}, &datastoreConfigError{message: fmt.Sprintf("datastore %d was not found", datastoreID)}
}

func (p *CephFSVolumeProvider) resolveProvisioningDatastores(ctx context.Context, selection DatastoreSelectionConfig) ([]Datastore, error) {
	candidates, err := resolveProvisioningDatastoresWithRuntime(ctx, p.ctrl, selection, p.selectionRuntime)
	if err != nil {
		return nil, err
	}
	for _, datastore := range candidates {
		if datastore.Backend != datastoreTypeCephFS || datastore.CephFS == nil {
			return nil, &datastoreConfigError{message: fmt.Sprintf("datastore %d does not expose CephFS metadata", datastore.ID)}
		}
	}
	return candidates, nil
}

func (p *CephFSVolumeProvider) expandDynamicSubvolume(ctx context.Context, datastore Datastore, metadata SharedVolumeMetadata, sizeBytes int64, secrets map[string]string) (int64, error) {
	if err := p.resizeDynamicSubvolume(ctx, datastore, metadata, sizeBytes, secrets); err != nil {
		return 0, err
	}

	current, err := p.lookupHandleDatastore(ctx, metadata.DatastoreID, true)
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return 0, err
	}
	if err != nil || cephFSBackingIdentity(datastoreFromSchema(current)) != cephFSBackingIdentity(datastore) {
		return 0, status.Error(codes.Unavailable, "CephFS backing could not be verified after resize")
	}
	info, err := p.getSubvolumeInfo(ctx, datastore, metadata, secrets)
	if err != nil || info.BytesQuota <= 0 || info.BytesQuota < sizeBytes {
		if errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, context.Canceled) {
			return 0, status.Error(codes.Canceled, "CephFS quota readback canceled")
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
			return 0, status.Error(codes.DeadlineExceeded, "CephFS quota readback timed out")
		}
		return 0, status.Error(codes.Unavailable, "CephFS quota has not been verified at the requested size")
	}
	if err := checkExpansionLimit(ctx, info.BytesQuota); err != nil {
		return 0, err
	}
	return info.BytesQuota, nil
}

func (p *CephFSVolumeProvider) resizeDynamicSubvolume(ctx context.Context, datastore Datastore, metadata SharedVolumeMetadata, sizeBytes int64, secrets map[string]string) error {
	args := []string{"fs", "subvolume", "resize", metadata.FSName, metadata.SubvolumeName, strconv.FormatInt(sizeBytes, 10)}
	if metadata.SubvolumeGroup != "" {
		args = append(args, "--group_name", metadata.SubvolumeGroup)
	}
	args = append(args, "--no_shrink")

	_, err := p.runCephCommand(ctx, datastore, secrets, args...)
	return err
}

func (p *CephFSVolumeProvider) ensureSubvolume(ctx context.Context, datastore Datastore, metadata SharedVolumeMetadata, sizeBytes int64, secrets map[string]string, authorize func() error) (string, bool, error) {
	if err := authorize(); err != nil {
		return "", false, err
	}
	path, err := p.getSubvolumePath(ctx, datastore, metadata, secrets)
	if err == nil {
		return path, true, nil
	}
	if !errors.Is(err, errCephSubvolumeNotFound) {
		return "", false, err
	}
	if datastore.FreeBytes > 0 && sizeBytes > datastore.FreeBytes {
		return "", false, &datastoreCapacityError{message: fmt.Sprintf("datastore %d has insufficient free capacity", datastore.ID)}
	}
	if err := authorize(); err != nil {
		return "", false, err
	}
	args := []string{"fs", "subvolume", "create", metadata.FSName, metadata.SubvolumeName}
	if metadata.SubvolumeGroup != "" {
		args = append(args, "--group_name", metadata.SubvolumeGroup)
	}
	if sizeBytes > 0 {
		args = append(args, "--size", strconv.FormatInt(sizeBytes, 10))
	}

	output, err := p.runCephCommand(ctx, datastore, secrets, args...)
	reused := isCephAlreadyExistsError(err, output)
	if err != nil && !reused {
		return "", false, err
	}
	return "", reused, nil
}

func (p *CephFSVolumeProvider) createSubvolumeSnapshot(ctx context.Context, datastore Datastore, metadata SharedVolumeMetadata, snapshotName string, secrets map[string]string) error {
	args := []string{"fs", "subvolume", "snapshot", "create", metadata.FSName, metadata.SubvolumeName, snapshotName}
	if metadata.SubvolumeGroup != "" {
		args = append(args, "--group_name", metadata.SubvolumeGroup)
	}

	output, err := p.runCephCommand(ctx, datastore, secrets, args...)
	if err != nil {
		if isCephAlreadyExistsError(err, output) {
			return nil
		}
		return err
	}

	return nil
}

func (p *CephFSVolumeProvider) getSubvolumePath(ctx context.Context, datastore Datastore, metadata SharedVolumeMetadata, secrets map[string]string) (string, error) {
	args := []string{"fs", "subvolume", "getpath", metadata.FSName, metadata.SubvolumeName}
	if metadata.SubvolumeGroup != "" {
		args = append(args, "--group_name", metadata.SubvolumeGroup)
	}

	output, err := p.runCephCommand(ctx, datastore, secrets, args...)
	if err != nil {
		return "", err
	}

	return strings.TrimSpace(string(output)), nil
}

func (p *CephFSVolumeProvider) getSubvolumeInfo(ctx context.Context, datastore Datastore, metadata SharedVolumeMetadata, secrets map[string]string) (cephFSSubvolumeInfo, error) {
	args := []string{"--format", "json", "fs", "subvolume", "info", metadata.FSName, metadata.SubvolumeName}
	if metadata.SubvolumeGroup != "" {
		args = append(args, "--group_name", metadata.SubvolumeGroup)
	}

	output, err := p.runCephCommand(ctx, datastore, secrets, args...)
	if err != nil {
		return cephFSSubvolumeInfo{}, err
	}

	var info cephFSSubvolumeInfo
	if err := json.Unmarshal(output, &info); err != nil {
		return cephFSSubvolumeInfo{}, fmt.Errorf("failed to parse CephFS subvolume info: %w", err)
	}
	return info, nil
}

func (p *CephFSVolumeProvider) readSubvolumeQuota(ctx context.Context, datastore Datastore, metadata SharedVolumeMetadata, secrets map[string]string) (int64, error) {
	info, err := p.getSubvolumeInfo(ctx, datastore, metadata, secrets)
	if err != nil {
		return 0, fmt.Errorf("%w: cannot read CephFS subvolume quota: %v", ErrConflictingAttachmentEvidence, err)
	}
	if info.BytesQuota <= 0 {
		return 0, fmt.Errorf("%w: CephFS subvolume has no verified finite quota", ErrConflictingAttachmentEvidence)
	}
	return info.BytesQuota, nil
}

func checkCephFSProvisionedCapacity(capacity int64, selection DatastoreSelectionConfig, reused bool) error {
	if capacity >= selection.RequiredBytes && (selection.LimitBytes == 0 || capacity <= selection.LimitBytes) {
		return nil
	}
	code := codes.OutOfRange
	if reused {
		code = codes.AlreadyExists
	}
	return status.Errorf(code, "CephFS subvolume quota %d bytes is outside the requested range (required %d, limit %d)", capacity, selection.RequiredBytes, selection.LimitBytes)
}

func (p *CephFSVolumeProvider) getSnapshotInfo(ctx context.Context, datastore Datastore, metadata SharedVolumeSnapshotMetadata, secrets map[string]string) (cephFSSnapshotInfo, error) {
	args := []string{"--format", "json", "fs", "subvolume", "snapshot", "info", metadata.FSName, metadata.SubvolumeName, metadata.SnapshotName}
	if metadata.SubvolumeGroup != "" {
		args = append(args, "--group_name", metadata.SubvolumeGroup)
	}

	output, err := p.runCephCommand(ctx, datastore, secrets, args...)
	if err != nil {
		return cephFSSnapshotInfo{}, err
	}

	var raw struct {
		CreatedAt  string          `json:"created_at"`
		BytesQuota json.RawMessage `json:"bytes_quota"`
	}
	if err := json.Unmarshal(output, &raw); err != nil {
		return cephFSSnapshotInfo{}, fmt.Errorf("failed to parse CephFS snapshot info: %w", err)
	}

	createdAt := parseCephTimestamp(raw.CreatedAt)
	if metadata.hasCreationTime() && !createdAt.IsZero() && createdAt.Unix() != metadata.CreationUnix {
		return cephFSSnapshotInfo{}, errCephSnapshotIncarnationMismatch
	}
	fractional := !createdAt.IsZero() && strings.ContainsAny(raw.CreatedAt, ".,")
	if nanosecond := metadata.CreationNanosecond; nanosecond != nil {
		if !fractional {
			return cephFSSnapshotInfo{}, fmt.Errorf("CephFS snapshot %q has no verified fractional creation time", metadata.SnapshotName)
		}
		if createdAt.Nanosecond() != *nanosecond {
			return cephFSSnapshotInfo{}, errCephSnapshotIncarnationMismatch
		}
	}
	return cephFSSnapshotInfo{
		CreatedAt: createdAt, HasFractionalTime: fractional, BytesQuota: max(0, parseCephQuota(raw.BytesQuota)),
	}, nil
}

func (p *CephFSVolumeProvider) readSnapshotForMutation(ctx context.Context, datastore Datastore, metadata SharedVolumeSnapshotMetadata, secrets map[string]string) (cephFSSnapshotInfo, error) {
	info, err := p.getSnapshotInfo(ctx, datastore, metadata, secrets)
	if err == nil && metadata.hasCreationTime() && info.CreatedAt.IsZero() {
		return cephFSSnapshotInfo{}, fmt.Errorf("CephFS snapshot %q has no verified creation time", metadata.SnapshotName)
	}
	return info, err
}

func isCephSnapshotHandleAbsent(err error) bool {
	return errors.Is(err, errCephSnapshotNotFound) || errors.Is(err, errCephSubvolumeNotFound) || errors.Is(err, errCephSnapshotIncarnationMismatch)
}

func (p *CephFSVolumeProvider) listSnapshotNames(ctx context.Context, datastore Datastore, metadata SharedVolumeMetadata, secrets map[string]string) ([]string, error) {
	args := []string{"--format", "json", "fs", "subvolume", "snapshot", "ls", metadata.FSName, metadata.SubvolumeName}
	if metadata.SubvolumeGroup != "" {
		args = append(args, "--group_name", metadata.SubvolumeGroup)
	}

	output, err := p.runCephCommand(ctx, datastore, secrets, args...)
	if err != nil {
		return nil, err
	}

	var entries []struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal(output, &entries); err != nil {
		return nil, fmt.Errorf("failed to parse CephFS snapshot list: %w", err)
	}

	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if strings.TrimSpace(entry.Name) == "" || strings.HasPrefix(entry.Name, cephFSSeedPrefix) {
			// Reserved clone seeds are not CSI snapshots.
			continue
		}
		names = append(names, entry.Name)
	}

	return names, nil
}

func (p *CephFSVolumeProvider) getCloneStatus(ctx context.Context, datastore Datastore, metadata SharedVolumeMetadata, secrets map[string]string) (cephFSCloneStatus, error) {
	args := []string{"--format", "json", "fs", "clone", "status", metadata.FSName, metadata.SubvolumeName}
	if metadata.SubvolumeGroup != "" {
		args = append(args, "--group_name", metadata.SubvolumeGroup)
	}

	output, err := p.runCephCommand(ctx, datastore, secrets, args...)
	if err != nil {
		return cephFSCloneStatus{}, err
	}

	var raw struct {
		Status struct {
			State   string                   `json:"state"`
			Source  *cephFSCloneStatusSource `json:"source"`
			Failure struct {
				ErrNo  string `json:"errno"`
				ErrStr string `json:"errstr"`
			} `json:"failure"`
		} `json:"status"`
	}
	if err := json.Unmarshal(output, &raw); err != nil {
		return cephFSCloneStatus{}, fmt.Errorf("failed to parse CephFS clone status: %w", err)
	}

	return cephFSCloneStatus{
		State:  raw.Status.State,
		Source: raw.Status.Source,
		ErrNo:  raw.Status.Failure.ErrNo,
		ErrStr: raw.Status.Failure.ErrStr,
	}, nil
}

// errCephCommandNotDispatched marks a Ceph command that never started.
var errCephCommandNotDispatched = errors.New("ceph command was not dispatched")

func (p *CephFSVolumeProvider) runCephCommand(ctx context.Context, datastore Datastore, secrets map[string]string, args ...string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("%w: %w", errCephCommandNotDispatched, err)
	}
	if datastore.CephFS == nil {
		return nil, &datastoreConfigError{message: fmt.Sprintf("datastore %d does not expose CephFS metadata", datastore.ID)}
	}

	adminID := strings.TrimSpace(secrets[cephProvisionerSecretAdminIDKey])
	adminKey := strings.TrimSpace(secrets[cephProvisionerSecretAdminKeyKey])
	cephConfPath := strings.TrimSpace(datastore.CephFS.OptionalCephConf)
	commandArgs := make([]string, 0, len(args)+8)
	if adminID == "" || adminKey == "" {
		return nil, &datastoreConfigError{message: fmt.Sprintf("CephFS provisioning requires secret keys %q and %q", cephProvisionerSecretAdminIDKey, cephProvisionerSecretAdminKeyKey)}
	}

	if cephConfPath != "" {
		if _, err := os.Stat(cephConfPath); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				return nil, fmt.Errorf("configured Ceph config file is unavailable: %w", err)
			}
			klog.V(2).InfoS("Configured Ceph config file is not present inside the controller container, falling back to an empty config", "datastoreID", datastore.ID, "path", cephConfPath)
			cephConfPath = ""
		}
	}
	if cephConfPath == "" {
		cephConfPath = "/dev/null"
	}
	commandArgs = append(commandArgs, "-c", cephConfPath, "-m", strings.Join(datastore.CephFS.Monitors, ","))
	keyFile, err := os.CreateTemp("", "cephfs-admin-key-*")
	if err != nil {
		return nil, fmt.Errorf("failed to create temporary CephFS key file: %w", err)
	}
	keyFilePath := keyFile.Name()
	defer os.Remove(keyFilePath)
	_, err = keyFile.WriteString(adminKey)
	closeErr := keyFile.Close()
	if err != nil || closeErr != nil {
		return nil, fmt.Errorf("failed to write temporary CephFS key file: %w", errors.Join(err, closeErr))
	}
	commandArgs = append(commandArgs, "--id", adminID, "--keyfile", keyFilePath)
	commandArgs = append(commandArgs, args...)

	commandCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	cmd := p.exec.CommandContext(commandCtx, cephFsCommandBin, commandArgs...)
	output, err := cmd.CombinedOutput()
	if commandCtx.Err() != nil {
		return output, commandCtx.Err()
	}
	if err != nil {
		trimmedOutput := strings.TrimSpace(string(output))
		if absent := cephCommandAbsence(args, trimmedOutput, err); absent != nil && !cephCommandInterrupted(commandCtx, err) {
			return output, fmt.Errorf("%w: %w: %s", absent, err, trimmedOutput)
		}
		if trimmedOutput != "" {
			return output, fmt.Errorf("ceph command failed: %w: %s", err, trimmedOutput)
		}
		return output, fmt.Errorf("ceph command failed: %w", err)
	}

	return output, nil
}

func validateCephFSCloneTarget(source, target Datastore) error {
	if source.CephFS.FSName != target.CephFS.FSName {
		return &datastoreConfigError{message: fmt.Sprintf("CephFS clone requires matching filesystem names but source uses %q and target uses %q", source.CephFS.FSName, target.CephFS.FSName)}
	}
	if !sameStringSet(source.CephFS.Monitors, target.CephFS.Monitors) {
		return &datastoreConfigError{message: fmt.Sprintf("CephFS clone requires matching monitor sets between datastores %d and %d", source.ID, target.ID)}
	}

	return nil
}

func sameStringSet(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}

	seen := make(map[string]int, len(left))
	for _, item := range left {
		seen[item]++
	}
	for _, item := range right {
		seen[item]--
	}
	for _, count := range seen {
		if count != 0 {
			return false
		}
	}
	return true
}

func sanitizeCephFSSnapshotName(name string) string {
	normalized := strings.ToLower(strings.TrimSpace(name))
	normalized = invalidSubvolumeChars.ReplaceAllString(normalized, "-")
	normalized = strings.Trim(normalized, "-")
	if normalized == "" {
		return "one-csi-snapshot"
	}
	if !strings.HasPrefix(normalized, "one-csi-snap-") {
		normalized = "one-csi-snap-" + normalized
	}
	if len(normalized) > 96 {
		normalized = strings.Trim(normalized[:96], "-")
	}
	return normalized
}

type cephFSSubvolumeInfo struct {
	BytesQuota int64  `json:"-"`
	BytesUsed  int64  `json:"bytes_used"`
	Path       string `json:"path"`
	CreatedRaw string `json:"created_at"`
}

func (i *cephFSSubvolumeInfo) UnmarshalJSON(data []byte) error {
	type rawInfo struct {
		BytesQuota json.RawMessage `json:"bytes_quota"`
		BytesUsed  int64           `json:"bytes_used"`
		Path       string          `json:"path"`
		CreatedRaw string          `json:"created_at"`
	}
	var raw rawInfo
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}

	i.BytesQuota = parseCephQuota(raw.BytesQuota)
	i.BytesUsed = raw.BytesUsed
	i.Path = raw.Path
	i.CreatedRaw = raw.CreatedRaw
	return nil
}

func parseCephQuota(raw json.RawMessage) int64 {
	quota := string(raw)
	if strings.HasPrefix(quota, `"`) {
		if err := json.Unmarshal(raw, &quota); err != nil {
			return 0
		}
	}
	parsed, err := strconv.ParseInt(strings.TrimSpace(quota), 10, 64)
	if err != nil {
		return 0
	}
	return parsed
}

type cephFSSnapshotInfo struct {
	CreatedAt         time.Time
	HasFractionalTime bool
	BytesQuota        int64
}

type cephFSCloneStatus struct {
	State  string
	ErrNo  string
	ErrStr string
	// Source is reported by Ceph while a clone is pending or in progress.
	Source *cephFSCloneStatusSource
}

type cephFSCloneStatusSource struct {
	Volume    string `json:"volume"`
	Subvolume string `json:"subvolume"`
	Snapshot  string `json:"snapshot"`
	Group     string `json:"group"`
}

func (s cephFSCloneStatus) Error() string {
	if strings.TrimSpace(s.ErrStr) != "" {
		if strings.TrimSpace(s.ErrNo) != "" {
			return fmt.Sprintf("%s (errno=%s)", s.ErrStr, s.ErrNo)
		}
		return s.ErrStr
	}
	if strings.TrimSpace(s.ErrNo) != "" {
		return fmt.Sprintf("errno=%s", s.ErrNo)
	}
	return s.State
}

func parseCephTimestamp(value string) time.Time {
	trimmed := strings.TrimSpace(value)
	layouts := []string{
		"2006-01-02 15:04:05.999999",
		"2006-01-02 15:04:05",
		time.RFC3339,
		time.RFC3339Nano,
	}
	for _, layout := range layouts {
		parsed, err := time.ParseInLocation(layout, trimmed, time.UTC)
		if err == nil {
			return parsed.UTC()
		}
	}

	return time.Time{}
}

func (info cephFSSnapshotInfo) listCreationTime(metadata SharedVolumeSnapshotMetadata) time.Time {
	if !info.CreatedAt.IsZero() {
		return info.CreatedAt
	}
	var nanosecond int64
	if metadata.CreationNanosecond != nil {
		nanosecond = int64(*metadata.CreationNanosecond)
	}
	return time.Unix(metadata.CreationUnix, nanosecond).UTC()
}

func isCephAlreadyExistsError(err error, output []byte) bool {
	if err == nil {
		return false
	}

	message := strings.ToLower(err.Error() + " " + string(output))
	return strings.Contains(message, "already exists") || strings.Contains(message, "eexist")
}

var (
	errCephSnapshotNotFound            = errors.New("CephFS snapshot not found")
	errCephSubvolumeNotFound           = errors.New("CephFS subvolume not found")
	errCephSnapshotIncarnationMismatch = errors.New("CephFS snapshot creation time differs from the handle")
)

func cephCommandAbsence(args []string, output string, err error) error {
	var exitErr utilexec.ExitError
	if !errors.As(err, &exitErr) || !exitErr.Exited() || exitErr.ExitStatus() != int(syscall.ENOENT) {
		return nil
	}
	message, ok := strings.CutPrefix(output, "Error ENOENT: ")
	if !ok {
		return nil
	}
	if len(args) >= 2 && args[0] == "--format" && args[1] == "json" {
		args = args[2:]
	}
	if len(args) < 5 || args[0] != "fs" {
		return nil
	}
	switch {
	case len(args) >= 7 && args[1] == "subvolume" && args[2] == "snapshot" && (args[3] == "info" || args[3] == "rm"):
		if message == fmt.Sprintf("snapshot '%s' does not exist", args[6]) {
			return errCephSnapshotNotFound
		}
		if message == fmt.Sprintf("subvolume '%s' does not exist", args[5]) {
			return errCephSubvolumeNotFound
		}
	case args[1] == "clone" && args[2] == "status",
		args[1] == "subvolume" && (args[2] == "getpath" || args[2] == "rm"):
		if message == fmt.Sprintf("subvolume '%s' does not exist", args[4]) {
			return errCephSubvolumeNotFound
		}
	}
	return nil
}
