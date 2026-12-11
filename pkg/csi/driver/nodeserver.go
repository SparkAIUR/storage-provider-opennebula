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
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/kubernetes-csi/csi-lib-utils/protosanitizer"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
	mount "k8s.io/mount-utils"
	utilexec "k8s.io/utils/exec"
)

var (
	nodeVolumePathStat = os.Stat
	nodeVolumePathFS   = unix.Statfs
	nodeDeviceSleep    = func(ctx context.Context, interval time.Duration) error {
		timer := time.NewTimer(interval)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	}
	nodeNow            = time.Now
	nodeRuntimeGOOS    = runtime.GOOS
	nodeResizeFS       = func(exec utilexec.Interface, devicePath, deviceMountPath string) (bool, error) {
		return mount.NewResizeFs(exec).Resize(devicePath, deviceMountPath)
	}
	nodeExpandBtrfsIdentity = func(context.Context, string) (nodeExpandBtrfsID, error) {
		return nodeExpandBtrfsID{}, fmt.Errorf("btrfs mounted identity is unavailable on this platform")
	}
	nodeExpandSleep = func(ctx context.Context, interval time.Duration) error {
		timer := time.NewTimer(interval)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	}
	nodeExpandSysDevBlockRoot = "/sys/dev/block"
	nodeExpandRescanDevice    = defaultNodeExpandRescanDevice
	nodeExpandBackingIdentity = defaultNodeExpandBackingIdentity
)

func defaultNodeExpandRescanDevice(rdev uint64) error {
	rescanPath := filepath.Join(nodeExpandSysDevBlockRoot, fmt.Sprintf("%d:%d", unix.Major(rdev), unix.Minor(rdev)), "device", "rescan")
	if err := os.WriteFile(rescanPath, []byte("1\n"), 0o200); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

const (
	defaultFSType               = "ext4" // Default filesystem type for volumes
	defaultNodeDevicePollPeriod = time.Second
	defaultNodeExpandTimeout    = 120 * time.Second
	defaultNodeExpandRetry      = 2 * time.Second
	minNodeExpandTimeout        = 10 * time.Second
	minNodeExpandRetry          = time.Second
)

var defaultDiskPath = "/dev/" // Path to disk devices (probably we should include in volumecontext)

type mountPointMatch struct {
	targetIsMountPoint bool // The target path is a mount point
	deviceIsMounted    bool // The device is mounted at the target path
	fsTypeMatches      bool // The filesystem type matches the expected type
	//mountFlagsMatch    bool // The mount flags match the expected flags
	volumeCapabilitySupported      bool // The volume capability is supported by the volume
	compatibleWithVolumeCapability bool // The mount point is compatible with the volume capability
}

type NodeServer struct {
	Driver                   *Driver
	mounter                  *mount.SafeFormatAndMount
	deviceResolver           *NodeDeviceResolver
	sharedFilesystemRecovery *sharedFilesystemRecoveryManager
	sharedFS                 *sharedFilesystemRuntime
	localDiskSessions        *localDiskSessionStore
	csi.UnimplementedNodeServer
}

func NewNodeServer(d *Driver, mounter *mount.SafeFormatAndMount) *NodeServer {
	if d.operationLocks == nil {
		d.operationLocks = NewOperationLocks()
	}
	ns := &NodeServer{
		Driver:         d,
		mounter:        mounter,
		deviceResolver: NewNodeDeviceResolver(d.PluginConfig, mounter.Exec, nil),
	}
	ns.deviceResolver.deviceCandidatesFn = ns.deviceCandidates
	ns.sharedFS = newSharedFilesystemRuntime(ns)
	ns.sharedFilesystemRecovery = newSharedFilesystemRecoveryManager(ns)
	ns.localDiskSessions = newLocalDiskSessionStore(localDiskSessionRootPath)
	return ns
}

func (ns *NodeServer) StartBackgroundWorkers(ctx context.Context) {
	if ns == nil || ns.sharedFilesystemRecovery == nil {
		return
	}
	ns.sharedFilesystemRecovery.Start(ctx)
}

//Following functions are RPC implementations defined in
// - https://github.com/container-storage-interface/spec/blob/master/spec.md#rpc-interface
// - https://github.com/container-storage-interface/spec/blob/master/spec.md#node-service-rpc

// The NodeStageVolume method behaves differently depending on the access type of the volume.
// For block access type, it skips mounting and formatting, while for mount access type, it
// performs the necessary operations to prepare the volume for use, like formatting and mounting
// the volume at the staging target path.
func (ns *NodeServer) tryLockLocalDiskOperation(volumeID string) (func(), error) {
	if ns == nil || ns.Driver == nil || ns.Driver.operationLocks == nil {
		return func() {}, nil
	}
	release, acquired := ns.Driver.operationLocks.TryAcquire("localdisk:" + strings.TrimSpace(volumeID))
	if !acquired {
		return nil, status.Errorf(codes.Aborted, "local disk operation already in progress for volume %s", volumeID)
	}
	return release, nil
}

func (ns *NodeServer) NodeStageVolume(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
	started := time.Now()

	klog.V(1).InfoS("NodeStageVolume called", "req", protosanitizer.StripSecrets(req).String())

	volumeID := req.GetVolumeId()
	if len(volumeID) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}

	stagingTargetPath := req.GetStagingTargetPath()
	if len(stagingTargetPath) == 0 {
		return nil, status.Error(codes.InvalidArgument, "staging target path is required")
	}

	// volume capability defines the access type (block or mount) and access mode of the volume
	volumeCapability := req.GetVolumeCapability()
	if volumeCapability == nil {
		return nil, status.Error(codes.InvalidArgument, "volume capability is required")
	}

	if isSharedFilesystemRequest(volumeID, req.GetPublishContext()) {
		return ns.handleSharedFilesystemStage(ctx, req)
	}

	release, lockErr := ns.tryLockLocalDiskOperation(volumeID)
	if lockErr != nil {
		return nil, lockErr
	}
	defer release()

	accessType := volumeCapability.GetAccessType()
	if _, ok := accessType.(*csi.VolumeCapability_Block); ok {
		klog.V(3).Info("Block access type detected, skipping formatting and mounting")
		return &csi.NodeStageVolumeResponse{}, nil
	}

	volumeContext := req.GetPublishContext()
	volName := volumeContext["volumeName"]
	if len(volName) == 0 {
		return nil, status.Error(codes.InvalidArgument, "[volumeName] entry is required in volume context")
	}
	reportRef, repairRef, reportErr := ns.readLocalDeviceRecoveryAuthority(ctx, volumeID)
	if reportErr != nil {
		return nil, reportErr
	}
	deviceTimeout := ns.deviceDiscoveryTimeout(volumeContext)
	devicePath, resolution, err := ns.resolveDevicePathWithContext(ctx, volumeID, volName, volumeContext, deviceTimeout, reportRef)
	volumeContext = resolution.withExpectedSerial(volumeContext)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, status.FromContextError(ctxErr).Err()
		}
		ns.Driver.metrics.RecordNodeDeviceResolutionDuration("disk", "timeout", time.Since(started))
		ns.recordLocalDeviceMissing(ctx, volumeID, volName, stagingTargetPath, volumeContext, err)
		ns.recordPVCWarningFromPublishContext(ctx, volumeContext, eventReasonDeviceDiscoveryTimeout, err.Error())
		klog.V(0).ErrorS(err, "Failed to resolve device path",
			"method", "NodeStageVolume", "volumeID", volumeID, "volumeName", volName, "deviceDiscoveryTimeout", deviceTimeout)
		return nil, status.Error(codes.DeadlineExceeded, err.Error())
	}
	ns.recordDeviceResolutionFromPublishContext(ctx, volumeContext, resolution)
	ns.Driver.metrics.RecordNodeDeviceResolutionDuration("disk", "success", resolution.Latency)
	ns.Driver.observeAdaptiveTimeout(ctx, "device_resolution", ns.publishContextBackend(volumeContext), 0, resolution.Latency)
	if resolution.Latency > 10*time.Second {
		ns.recordPVCWarningFromPublishContext(ctx, volumeContext, eventReasonDeviceDiscoverySlow, fmt.Sprintf("device discovery for volume %s took %s", volumeID, resolution.Latency))
	}
	klog.V(2).InfoS("Resolved staged device path",
		"method", "NodeStageVolume", "volumeID", volumeID, "devicePath", devicePath, "deviceDiscoveryTimeout", deviceTimeout,
		"resolvedBy", resolution.ResolvedBy, "resolutionLatency", resolution.Latency)

	volMount := volumeCapability.GetMount()
	mountFlags := volMount.GetMountFlags()
	fsType := volMount.GetFsType()
	if fsType == "" {
		fsType = defaultFSType
	}

	accessMode := volumeCapability.GetAccessMode()
	if accessMode == nil || accessMode.Mode == csi.VolumeCapability_AccessMode_UNKNOWN {
		return nil, status.Error(codes.InvalidArgument, "access mode is required")
	}

	if accessMode.Mode == csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY {
		mountFlags = append(mountFlags, "ro")
	}
	if repairRef != nil {
		if err := ns.verifyStageRepairObservation(repairRef, ns.observeLocalDiskIdentity(devicePath, fsType, volumeContext)); err != nil {
			return nil, err
		}
	}
	if reportRef != nil {
		if err := verifyLocalDeviceReportIdentity(reportRef, ns.observeLocalDiskIdentity(devicePath, fsType, volumeContext), volumeContext); err != nil {
			return nil, err
		}
	}
	if session, exists, loadErr := ns.loadLocalDiskSession(volumeID); loadErr == nil && exists && session.Identity != nil {
		observedIdentity := ns.observeLocalDiskIdentity(devicePath, fsType, volumeContext)
		if ok, _ := localDiskIdentityMatches(session.Identity, observedIdentity); !ok {
			ns.recordWrongDeviceIdentityRepairState(ctx, session, observedIdentity)
			ns.recordWrongDeviceIdentityReport(ctx, session, observedIdentity, nil)
			message := wrongDeviceIdentityMessage(volumeID, session.Identity, observedIdentity)
			ns.recordPVCWarningFromPublishContext(ctx, volumeContext, eventReasonWrongDeviceIdentity, message)
			return nil, status.Error(codes.FailedPrecondition, message)
		}
	}

	mountCheck, err := ns.checkMountPoint(devicePath, stagingTargetPath, volumeCapability)
	if err != nil {
		klog.V(0).ErrorS(err, "Failed to check mount point",
			"method", "NodeStageVolume", "devicePath", devicePath, "stagingTargetPath", stagingTargetPath)
		return nil, status.Error(codes.Internal, "failed to check mount point")
	}
	if mountCheck.targetIsMountPoint {
		health, healthErr := ns.evaluateLocalDiskPath(volumeID, stagingTargetPath)
		if healthErr != nil {
			klog.V(0).ErrorS(healthErr, "Failed to evaluate local disk stage mount health",
				"method", "NodeStageVolume", "volumeID", volumeID, "stagingTargetPath", stagingTargetPath)
			return nil, status.Error(codes.Internal, "failed to evaluate local disk stage mount health")
		}
		if health.Stale || !mountCheck.deviceIsMounted {
			message := health.Message
			if message == "" {
				message = fmt.Sprintf("stage is mounted from unexpected source %q", health.MountSource)
			}
			ns.recordPVCWarningFromPublishContext(context.Background(), volumeContext, eventReasonLocalVolumeStaleMount, message)
			ns.recordLocalVolumeHealth("stage_stale_mount_detected", "observed")
			if !ns.localRWOStaleMountRecoveryEnabled() {
				return nil, status.Errorf(codes.FailedPrecondition, "stale local disk stage detected at %s: %s", stagingTargetPath, message)
			}
			if err := mount.CleanupMountPoint(stagingTargetPath, ns.mounter.Interface, true); err != nil {
				ns.recordLocalVolumeHealth("stage_cleanup", "failed")
				return nil, status.Errorf(codes.FailedPrecondition, "failed to cleanup stale local disk stage %s: %v", stagingTargetPath, err)
			}
			ns.recordLocalVolumeHealth("stage_cleanup", "succeeded")
			mountCheck.targetIsMountPoint = false
			mountCheck.deviceIsMounted = false
		}
	}

	//If the volume capability are not supported by the volume
	// return 9 FAILED_PRECONDITION error
	if !mountCheck.volumeCapabilitySupported {
		klog.V(0).ErrorS(err, "Volume capability is not supported by the volume",
			"method", "NodeStageVolume", "volumeName", volName, "stagingTargetPath", stagingTargetPath,
			"volumeCapability", protosanitizer.StripSecrets(volumeCapability))
		return nil, status.Error(codes.FailedPrecondition, "volume capability is not supported by the volume")
	}

	if mountCheck.targetIsMountPoint && mountCheck.deviceIsMounted {
		if !mountCheck.fsTypeMatches {
			klog.V(0).InfoS(
				"Warning! Already existing filesystem does not match the expected type",
				"method", "NodeStageVolume", "volumeID", volumeID, "devicePath", devicePath,
				"stagingTargetPath", stagingTargetPath, "fsType", fsType)
		}

		//Check if the volume with volumeID is already staged at stagingTargetPath
		// but is incompatible with the volumeCapability provided in the request,
		// then return 6 ALREADY_EXISTS error
		if !mountCheck.compatibleWithVolumeCapability {
			klog.V(0).ErrorS(nil, "Volume capability is not compatible with the volume",
				"method", "NodeStageVolume", "devicePath", devicePath, "stagingTargetPath", stagingTargetPath,
				"fsType", fsType, "mountFlags", mountFlags)
			return nil, status.Error(codes.AlreadyExists, "volume capability is not compatible with the volume")
		}

		//Check if volume_id is already staged in stagingTargetPath and is identical
		// to the volumeCapability provided in the request, then return 0 OK response
		observedIdentity := ns.observeLocalDiskIdentity(devicePath, fsType, volumeContext)
		ns.recordLocalDiskStageSession(ctx, req, devicePath, fsType, mountFlags, observedIdentity, reportRef)
		if err := ns.confirmLocalDeviceRecovery(ctx, reportRef, volumeID, devicePath, observedIdentity, volumeContext); err != nil {
			return nil, err
		}
		if err := ns.clearObservedStageRepair(ctx, volumeID, repairRef, observedIdentity); err != nil {
			return nil, err
		}
		return &csi.NodeStageVolumeResponse{}, nil
	}

	klog.V(3).InfoS("Formatting and mounting volume",
		"method", "NodeStageVolume", "volumeID", volumeID, "devicePath", devicePath,
		"stagingTargetPath", stagingTargetPath, "fsType", fsType)

	if _, err := os.Stat(stagingTargetPath); os.IsNotExist(err) {
		if err := os.MkdirAll(stagingTargetPath, 0775); err != nil {
			klog.V(0).ErrorS(err, "Failed to create staging target path",
				"method", "NodeStageVolume", "stagingTargetPath", stagingTargetPath)
			return nil, status.Errorf(codes.Internal,
				"failed to create staging target path %s: %v", stagingTargetPath, err)
		}
	}

	err = ns.mounter.FormatAndMount(devicePath, stagingTargetPath, fsType, mountFlags)
	if err != nil {
		if ns.deviceResolver != nil {
			ns.deviceResolver.Invalidate(volumeID)
		}
		ns.recordLocalDeviceMountFailure(ctx, volumeID, volName, devicePath, stagingTargetPath, fsType, resolution, volumeContext, err)
		klog.V(0).ErrorS(err, "Failed to format and mount volume",
			"method", "NodeStageVolume", "devicePath", devicePath,
			"stagingTargetPath", stagingTargetPath, "fsType", fsType)
		return nil, status.Errorf(codes.Internal, "failed to format and mount volume: %s", err)
	}

	ns.Driver.metrics.RecordNodeStageDuration("disk", "success", time.Since(started))
	klog.V(1).InfoS("Volume staged successfully",
		"method", "NodeStageVolume", "volumeID", volumeID, "devicePath", devicePath,
		"stagingTargetPath", stagingTargetPath, "fsType", fsType)

	observedIdentity := ns.observeLocalDiskIdentity(devicePath, fsType, volumeContext)
	ns.recordLocalDiskStageSession(ctx, req, devicePath, fsType, mountFlags, observedIdentity, reportRef)
	if err := ns.confirmLocalDeviceRecovery(ctx, reportRef, volumeID, devicePath, observedIdentity, volumeContext); err != nil {
		return nil, err
	}
	if err := ns.clearObservedStageRepair(ctx, volumeID, repairRef, observedIdentity); err != nil {
		return nil, err
	}
	return &csi.NodeStageVolumeResponse{}, nil
}

func (ns *NodeServer) NodeUnstageVolume(ctx context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
	klog.V(1).InfoS("NodeUnstageVolume called", "req", protosanitizer.StripSecrets(req).String())

	volumeID := req.GetVolumeId()
	if len(volumeID) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}

	stagingTargetPath := req.GetStagingTargetPath()
	if len(stagingTargetPath) == 0 {
		return nil, status.Error(codes.InvalidArgument, "staging target path is required")
	}

	if opennebula.IsSharedFilesystemVolumeID(volumeID) {
		return ns.handleSharedFilesystemUnstage(ctx, req)
	}

	release, lockErr := ns.tryLockLocalDiskOperation(volumeID)
	if lockErr != nil {
		return nil, lockErr
	}
	defer release()

	klog.V(3).InfoS("Cleaning staging target path volume mount point",
		"method", "NodeUnstageVolume", "volumeID", volumeID, "stagingTargetPath", stagingTargetPath)

	err := cleanupLocalDiskStagePath(volumeID, stagingTargetPath, ns.mounter.Interface, ns.localDiskSessions)
	if err != nil {
		klog.V(0).ErrorS(err, "Failed to clean mount point of staging target path",
			"method", "NodeUnstageVolume", "volumeID", volumeID, "stagingTargetPath", stagingTargetPath)
		return nil, status.Error(codes.Internal, "failed to cleanup mount point of staging target path")
	}
	if ns.deviceResolver != nil {
		ns.deviceResolver.Forget(volumeID)
	}

	klog.V(1).InfoS("Volume unstaged successfully",
		"method", "NodeUnstageVolume", "volumeID", volumeID, "stagingTargetPath", stagingTargetPath)

	return &csi.NodeUnstageVolumeResponse{}, nil
}

func (ns *NodeServer) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {

	klog.V(1).InfoS("NodePublishVolume called", "req", protosanitizer.StripSecrets(req).String())

	volumeID := req.GetVolumeId()
	if len(volumeID) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}

	stagingTargetPath := req.GetStagingTargetPath()
	if len(stagingTargetPath) == 0 {
		return nil, status.Error(codes.InvalidArgument, "staging target path is required")
	}

	targetPath := req.GetTargetPath()
	if len(targetPath) == 0 {
		return nil, status.Error(codes.InvalidArgument, "target path is required")
	}

	// volume capability defines the access type (block or mount) and access mode of the volume
	volumeCapability := req.GetVolumeCapability()
	if volumeCapability == nil {
		return nil, status.Error(codes.InvalidArgument, "volume capability is required")
	}

	if isSharedFilesystemRequest(volumeID, req.GetPublishContext()) {
		return ns.handleSharedFilesystemPublish(ctx, req)
	}

	release, lockErr := ns.tryLockLocalDiskOperation(volumeID)
	if lockErr != nil {
		return nil, lockErr
	}
	defer release()

	volumeContext := req.GetPublishContext()
	volName := volumeContext["volumeName"]
	if len(volName) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volueName is required in volume context")
	}

	//TODO: Check if the volume with volumeID exists
	// If not, return 5 NOT_FOUND error

	klog.V(3).InfoS("Publishing volume",
		"method", "NodePublishVolume", "volumeID", volumeID, "stagingTargetPath", stagingTargetPath,
		"targetPath", targetPath)

	targetDir := targetPath
	accessType := volumeCapability.GetAccessType()
	if _, ok := accessType.(*csi.VolumeCapability_Block); ok {
		targetDir = filepath.Dir(targetPath)
	}

	if _, err := os.Stat(targetDir); os.IsNotExist(err) {
		//TODO: Review permissions
		if err := os.MkdirAll(targetDir, 0750); err != nil {
			klog.V(0).ErrorS(err, "Failed to create target path",
				"method", "NodePublishVolume", "volumeID", volumeID, "stagingTargetPath", stagingTargetPath,
				"targetPath", targetDir)
			return nil, status.Errorf(codes.Internal,
				"failed to create target path %s: %v", targetDir, err)
		}
	}

	options := []string{"bind"}
	if req.Readonly {
		options = append(options, "ro")
	}

	var err error
	var resp *csi.NodePublishVolumeResponse
	switch accessType.(type) {
	case *csi.VolumeCapability_Block:
		reportRef, repairRef, authorityErr := ns.readLocalDeviceRecoveryAuthority(ctx, volumeID)
		if authorityErr != nil {
			return nil, authorityErr
		}
		deviceTimeout := ns.deviceDiscoveryTimeout(volumeContext)
		devicePath, resolution, resolveErr := ns.resolveDevicePathWithContext(ctx, volumeID, volName, volumeContext, deviceTimeout, reportRef)
		volumeContext = resolution.withExpectedSerial(volumeContext)
		if resolveErr != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, status.FromContextError(ctxErr).Err()
			}
			ns.Driver.metrics.RecordNodeDeviceResolutionDuration("disk", "timeout", deviceTimeout)
			ns.recordLocalDeviceMissing(ctx, volumeID, volName, stagingTargetPath, volumeContext, resolveErr)
			ns.recordPVCWarningFromPublishContext(ctx, volumeContext, eventReasonDeviceDiscoveryTimeout, resolveErr.Error())
			klog.V(0).ErrorS(resolveErr, "Failed to resolve device path for block volume publish",
				"method", "NodePublishVolume", "volumeID", volumeID, "volumeName", volName, "deviceDiscoveryTimeout", deviceTimeout)
			return nil, status.Error(codes.DeadlineExceeded, resolveErr.Error())
		}
		ns.recordDeviceResolutionFromPublishContext(ctx, volumeContext, resolution)
		ns.Driver.metrics.RecordNodeDeviceResolutionDuration("disk", "success", resolution.Latency)
		ns.Driver.observeAdaptiveTimeout(ctx, "device_resolution", ns.publishContextBackend(volumeContext), 0, resolution.Latency)
		klog.V(2).InfoS("Resolved block device path",
			"method", "NodePublishVolume", "volumeID", volumeID, "devicePath", devicePath, "deviceDiscoveryTimeout", deviceTimeout,
			"resolvedBy", resolution.ResolvedBy, "resolutionLatency", resolution.Latency)
		observedIdentity := ns.observeLocalDiskIdentity(devicePath, "", volumeContext)
		if err := ns.verifyStageRepairObservation(repairRef, observedIdentity); err != nil {
			return nil, err
		}
		if err := ns.confirmLocalDeviceRecovery(ctx, reportRef, volumeID, devicePath, observedIdentity, volumeContext); err != nil {
			return nil, err
		}
		if err := ns.clearObservedStageRepair(ctx, volumeID, repairRef, observedIdentity); err != nil {
			return nil, err
		}
		resp, err = ns.handleBlockVolumePublish(devicePath, targetPath, volumeCapability, options)
	case *csi.VolumeCapability_Mount:
		resp, err = ns.handleMountVolumePublish(stagingTargetPath, targetPath, volumeCapability, options)
	default:
		klog.V(0).ErrorS(nil, "Unsupported access type for volume capability",
			"method", "NodePublishVolume", "volumeID", volumeID, "accessType", accessType)
		return nil, status.Error(codes.InvalidArgument, "unsupported access type for volume capability")
	}

	if err != nil {
		klog.V(0).ErrorS(err, "Failed to publish volume",
			"method", "NodePublishVolume", "volumeID", volumeID, "stagingTargetPath", stagingTargetPath,
			"targetPath", targetPath, "accessType", reflect.TypeOf(accessType).String())
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		return nil, status.Error(codes.Internal, "failed to publish volume")
	}

	klog.V(1).InfoS("Volume published successfully",
		"method", "NodePublishVolume", "volumeID", volumeID, "stagingTargetPath", stagingTargetPath, "targetPath", targetPath)

	if _, ok := accessType.(*csi.VolumeCapability_Mount); ok {
		ns.updateLocalDiskPublishedTarget(volumeID, targetPath, options)
	}
	return resp, nil
}

func (ns NodeServer) handleBlockVolumePublish(devicePath, targetPath string, volumeCapability *csi.VolumeCapability, options []string) (*csi.NodePublishVolumeResponse, error) {

	checkMountPoint, err := ns.checkMountPoint(devicePath, targetPath, volumeCapability)
	if err != nil {
		klog.V(0).ErrorS(err, "Failed to check mount point",
			"method", "handleBlockVolumePublish", "stagingPath", devicePath, "targetPath", targetPath)
		return nil, fmt.Errorf("failed to check mount point: %w", err)
	}

	// Verify already-mounted block targets by device major/minor (Rdev) so retries
	// do not stack bind mounts when mountinfo reports udev/devtmpfs, while failing closed
	// if targetPath is backed by a different block device.
	if checkMountPoint.targetIsMountPoint {
		var targetStat, deviceStat unix.Stat_t
		if err := nodeDeviceStat(targetPath, &targetStat); err != nil {
			return nil, status.Errorf(codes.FailedPrecondition, "failed to stat mounted block target %s: %v", targetPath, err)
		}
		if err := nodeDeviceStat(devicePath, &deviceStat); err != nil {
			return nil, status.Errorf(codes.FailedPrecondition, "failed to stat block device %s: %v", devicePath, err)
		}
		targetIsBlk := targetStat.Mode&unix.S_IFMT == unix.S_IFBLK
		deviceIsBlk := deviceStat.Mode&unix.S_IFMT == unix.S_IFBLK
		if targetIsBlk && deviceIsBlk {
			if targetStat.Rdev == deviceStat.Rdev {
				return &csi.NodePublishVolumeResponse{}, nil
			}
			return nil, status.Errorf(codes.FailedPrecondition, "target path %s is already mounted from a different block device", targetPath)
		}
		if _, isFake := ns.mounter.Interface.(*mount.FakeMounter); isFake && checkMountPoint.deviceIsMounted && !targetIsBlk && !deviceIsBlk {
			return &csi.NodePublishVolumeResponse{}, nil
		}
		return nil, status.Errorf(codes.FailedPrecondition, "target path %s is already mounted and does not match block device %s", targetPath, devicePath)
	}

	klog.V(0).InfoS("Mounting block volume at target path",
		"method", "handleBlockVolumePublish", "stagingPath", devicePath, "targetPath", targetPath)

	// Create an empty file at the target path
	if _, err := os.Stat(targetPath); os.IsNotExist(err) {
		targetFile, err := os.Create(targetPath)
		if err != nil {
			klog.V(0).ErrorS(err, "Failed to create target path file",
				"method", "handleBlockVolumePublish", "stagingPath", devicePath, "targetPath", targetPath)
			return nil, fmt.Errorf("failed to create target path file: %w", err)
		}
		if err := targetFile.Close(); err != nil {
			return nil, fmt.Errorf("failed to close target path file: %w", err)
		}
	}

	// mount the device at the target path
	fsType := "" // Block volumes do not require a filesystem type
	err = ns.mounter.Mount(devicePath, targetPath, fsType, options)
	if err != nil {
		klog.V(0).ErrorS(err, "Failed to mount device at target path",
			"method", "handleBlockVolumePublish", "stagingPath", devicePath, "targetPath", targetPath)
		return nil, fmt.Errorf("failed to mount device at target path: %w", err)
	}

	klog.V(0).InfoS("Block volume successfully mounted at target path",
		"method", "handleBlockVolumePublish", "stagingPath", devicePath, "targetPath", targetPath)

	return &csi.NodePublishVolumeResponse{}, nil
}

func (ns NodeServer) handleMountVolumePublish(stagingPath, targetPath string, volumeCapability *csi.VolumeCapability, options []string) (*csi.NodePublishVolumeResponse, error) {

	checkMountPoint, err := ns.checkMountPoint(stagingPath, targetPath, volumeCapability)
	if err != nil {
		klog.V(0).ErrorS(err, "Failed to check mount point",
			"method", "handleMountVolumePublish", "stagingPath", stagingPath, "targetPath", targetPath)
		return nil, fmt.Errorf("failed to check mount point: %w", err)
	}

	//volume is already mounted at targetPath
	if checkMountPoint.targetIsMountPoint {
		if health, healthErr := ns.evaluateLocalDiskPath("", targetPath); healthErr == nil && health.Stale {
			return nil, status.Errorf(codes.FailedPrecondition, "stale local disk target detected at %s: %s", targetPath, health.Message)
		}
		klog.V(3).InfoS("Volume is already mounted at target path",
			"method", "handleMountVolumePublish", "stagingPath", stagingPath, "targetPath", targetPath)
		return &csi.NodePublishVolumeResponse{}, nil
	}

	mount := volumeCapability.GetMount()
	options = append(options, mount.GetMountFlags()...)

	fsType := mount.GetFsType()
	if fsType == "" {
		fsType = defaultFSType
	}

	klog.V(3).InfoS("Mounting file system volume at target path",
		"method", "handleMountVolumePublish", "nodeId", ns.Driver.nodeID, "stagingPath", stagingPath,
		"targetPath", targetPath, "fsType", fsType, "mountFlags", fmt.Sprintf("%v", options))

	err = ns.mounter.Mount(stagingPath, targetPath, fsType, options)
	if err != nil {
		klog.V(0).ErrorS(err, "Failed to mount file system volume at target path",
			"method", "handleMountVolumePublish", "nodeId", ns.Driver.nodeID,
			"stagingPath", stagingPath, "targetPath", targetPath, "fsType", fsType,
			"options", fmt.Sprintf("%v", options))
		return nil, status.Error(codes.Internal, "failed to mount file system volume at target path")
	}

	klog.V(3).InfoS("File system volume successfully mounted at target path",
		"method", "handleMountVolumePublish", "nodeId", ns.Driver.nodeID, "stagingPath", stagingPath,
		"targetPath", targetPath, "fsType", fsType, "mountFlags", fmt.Sprintf("%v", options))

	return &csi.NodePublishVolumeResponse{}, nil
}

func (ns *NodeServer) NodeUnpublishVolume(ctx context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	klog.V(1).InfoS("NodeUnpublishVolume called", "req", protosanitizer.StripSecrets(req).String())

	volumeID := req.GetVolumeId()
	if len(volumeID) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}

	targetPath := req.GetTargetPath()
	if len(targetPath) == 0 {
		return nil, status.Error(codes.InvalidArgument, "target path is required")
	}

	if opennebula.IsSharedFilesystemVolumeID(volumeID) {
		ctx, cancel := context.WithTimeout(ctx, sharedFilesystemAttemptTimeout)
		defer cancel()
		ctx, release, err := ns.lockSharedFilesystemOperation(ctx, volumeID)
		if err != nil {
			return nil, err
		}
		defer release()
		if err := ns.verifySharedFilesystemTarget(volumeID, targetPath); err != nil {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
		if err := ns.sharedFilesystemRecovery.store.setUnpublishIntent(volumeID, targetPath, true); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if err := ns.cleanupSharedFilesystemPath(ctx, targetPath); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if err := ns.removeSharedFilesystemPublishedTarget(volumeID, targetPath); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		return &csi.NodeUnpublishVolumeResponse{}, nil
	}

	//TODO: Check if the volume with volumeID exists

	release, lockErr := ns.tryLockLocalDiskOperation(volumeID)
	if lockErr != nil {
		return nil, lockErr
	}
	defer release()

	klog.V(3).InfoS("Unpublishing volume",
		"volumeID", volumeID, "targetPath", targetPath)

	err := mount.CleanupMountPoint(targetPath, ns.mounter.Interface, true)
	if err != nil {
		klog.V(0).ErrorS(err, "Failed to unmount volume at target path",
			"method", "NodeUnpublishVolume", "volumeID", volumeID, "targetPath", targetPath)
		return nil, status.Error(codes.Internal, fmt.Sprintf("failed to unmount volume at target path %s: %v", targetPath, err))
	}

	klog.V(1).InfoS("Volume successfully unpublished from target path",
		"method", "NodeUnpublishVolume", "volumeID", volumeID, "targetPath", targetPath)
	ns.removeLocalDiskPublishedTarget(volumeID, targetPath)

	return &csi.NodeUnpublishVolumeResponse{}, nil
}

func (ns *NodeServer) NodeGetVolumeStats(_ context.Context, req *csi.NodeGetVolumeStatsRequest) (*csi.NodeGetVolumeStatsResponse, error) {
	volumeID := req.GetVolumeId()
	if volumeID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}

	volumePath := req.GetVolumePath()
	if volumePath == "" {
		return nil, status.Error(codes.InvalidArgument, "volume path is required")
	}

	info, err := nodeVolumePathStat(volumePath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, status.Errorf(codes.NotFound, "volume path %s was not found", volumePath)
		}
		if opennebula.IsSharedFilesystemVolumeID(volumeID) && isDisconnectedSharedFilesystemError(err) {
			return nil, ns.handleDisconnectedSharedFilesystemPath(volumeID, volumePath, err)
		}
		if isStaleLocalDiskPathError(err) {
			return nil, ns.handleStaleLocalDiskPath(volumeID, volumePath, err)
		}
		return nil, status.Errorf(codes.Internal, "failed to stat volume path %s: %v", volumePath, err)
	}

	if info.IsDir() {
		var fs unix.Statfs_t
		if err := nodeVolumePathFS(volumePath, &fs); err != nil {
			if opennebula.IsSharedFilesystemVolumeID(volumeID) && isDisconnectedSharedFilesystemError(err) {
				return nil, ns.handleDisconnectedSharedFilesystemPath(volumeID, volumePath, err)
			}
			if isStaleLocalDiskPathError(err) {
				return nil, ns.handleStaleLocalDiskPath(volumeID, volumePath, err)
			}
			return nil, status.Errorf(codes.Internal, "failed to collect filesystem stats for %s: %v", volumePath, err)
		}

		totalBytes := int64(fs.Blocks) * int64(fs.Bsize)
		availableBytes := int64(fs.Bavail) * int64(fs.Bsize)
		usedBytes := totalBytes - (int64(fs.Bfree) * int64(fs.Bsize))
		totalInodes := int64(fs.Files)
		availableInodes := int64(fs.Ffree)
		usedInodes := totalInodes - availableInodes

		return &csi.NodeGetVolumeStatsResponse{
			Usage: []*csi.VolumeUsage{
				{
					Unit:      csi.VolumeUsage_BYTES,
					Total:     totalBytes,
					Available: availableBytes,
					Used:      usedBytes,
				},
				{
					Unit:      csi.VolumeUsage_INODES,
					Total:     totalInodes,
					Available: availableInodes,
					Used:      usedInodes,
				},
			},
		}, nil
	}

	sizeBytes, err := ns.getBlockVolumeSize(volumePath)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to collect block volume stats for %s: %v", volumePath, err)
	}

	return &csi.NodeGetVolumeStatsResponse{
		Usage: []*csi.VolumeUsage{
			{
				Unit:      csi.VolumeUsage_BYTES,
				Total:     sizeBytes,
				Available: 0,
				Used:      sizeBytes,
			},
		},
	}, nil
}

func (ns *NodeServer) NodeExpandVolume(ctx context.Context, req *csi.NodeExpandVolumeRequest) (*csi.NodeExpandVolumeResponse, error) {
	started := nodeNow()
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	volumeID := req.GetVolumeId()
	if volumeID == "" {
		ns.recordNodeExpandOperation(started, "unknown", "invalid_argument")
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}

	volumePath := req.GetVolumePath()
	if volumePath == "" {
		ns.recordNodeExpandOperation(started, "unknown", "invalid_argument")
		return nil, status.Error(codes.InvalidArgument, "volume path is required")
	}

	capacityRange := req.GetCapacityRange()
	if capacityRange == nil || capacityRange.GetRequiredBytes() <= 0 {
		ns.recordNodeExpandOperation(started, "unknown", "invalid_argument")
		return nil, status.Error(codes.InvalidArgument, "required capacity is missing")
	}

	requiredBytes := capacityRange.GetRequiredBytes()
	klog.V(1).InfoS("NodeExpandVolume called",
		"method", "NodeExpandVolume",
		"volumeID", volumeID,
		"volumePath", volumePath,
		"requiredBytes", requiredBytes)

	if capability := req.GetVolumeCapability(); capability != nil {
		if _, ok := capability.GetAccessType().(*csi.VolumeCapability_Block); ok {
			ns.recordNodeExpandOperation(started, "disk", "success")
			return &csi.NodeExpandVolumeResponse{
				CapacityBytes: requiredBytes,
			}, nil
		}
	}

	if opennebula.IsSharedFilesystemVolumeID(volumeID) {
		ns.recordNodeExpandOperation(started, "cephfs", "unimplemented")
		return nil, status.Error(codes.Unimplemented, "CephFS shared filesystem node expansion is not supported")
	}

	release, lockErr := ns.tryLockLocalDiskOperation(volumeID)
	if lockErr != nil {
		return nil, lockErr
	}
	defer release()

	// The node-side filesystem resizer is only available in the linux build of mount-utils.
	// Keep the RPC successful in non-linux unit-test environments.
	if nodeRuntimeGOOS != "linux" {
		ns.recordNodeExpandOperation(started, "disk", "success")
		return &csi.NodeExpandVolumeResponse{
			CapacityBytes: requiredBytes,
		}, nil
	}

	policy := ns.nodeExpandPolicy()
	ctx, cancel := context.WithTimeout(ctx, policy.verifyTimeout)
	defer cancel()
	_, deviceID, err := ns.nodeExpandMountedDevice(ctx, volumePath, req.GetStagingTargetPath())
	if contextErr := ctx.Err(); contextErr != nil {
		return nil, status.FromContextError(contextErr).Err()
	}
	if err != nil {
		ns.recordNodeExpandOperation(started, "disk", "failed_precondition")
		return nil, status.Errorf(codes.FailedPrecondition, "failed to resolve device path for volume expansion: %v", err)
	}

	// A PVC requests outer device capacity. Filesystem metadata is not
	// missing storage, and a byte tolerance must not hide a short device.
	targetMinBytes := requiredBytes

	deadline := nodeNow().Add(policy.verifyTimeout)
	var (
		lastDeviceBytes int64
		lastFSBytes     int64
		attempts        int
		resized         bool
	)

	for {
		if err := ctx.Err(); err != nil {
			return nil, status.FromContextError(err).Err()
		}
		attempts++

		// A wait may outlive a mount or device alias. Never reuse its old binding.
		devicePath, err := ns.nodeExpandBoundDevice(ctx, volumePath, req.GetStagingTargetPath(), deviceID)
		if contextErr := ctx.Err(); contextErr != nil {
			return nil, status.FromContextError(contextErr).Err()
		}
		if err != nil {
			return nil, status.Errorf(codes.FailedPrecondition, "volume expansion binding changed: %v", err)
		}
		lastDeviceBytes, err = ns.getBlockVolumeSizeWithExec(devicePath, nodeExpandExec{Interface: ns.mounter.Exec, ctx: ctx})
		if contextErr := ctx.Err(); contextErr != nil {
			return nil, status.FromContextError(contextErr).Err()
		}
		if err != nil {
			ns.recordNodeExpandOperation(started, "disk", "internal")
			return nil, status.Errorf(codes.Internal, "failed to collect device size for volume %s at %s: %v", volumeID, devicePath, err)
		}
		// Bind the capacity observation to the device that was queried, even if
		// that path was an alias which changed during blockdev.
		observedID, err := nodeExpandBackingIdentity(devicePath)
		if contextErr := ctx.Err(); contextErr != nil {
			return nil, status.FromContextError(contextErr).Err()
		}
		if err != nil || observedID != deviceID.backing {
			return nil, status.Errorf(codes.FailedPrecondition, "capacity device identity changed at %s: %v", devicePath, err)
		}
		devicePath, err = ns.nodeExpandBoundDevice(ctx, volumePath, req.GetStagingTargetPath(), deviceID)
		if contextErr := ctx.Err(); contextErr != nil {
			return nil, status.FromContextError(contextErr).Err()
		}
		if err != nil {
			return nil, status.Errorf(codes.FailedPrecondition, "volume expansion binding changed: %v", err)
		}

		if lastDeviceBytes < targetMinBytes {
			if !nodeNow().Before(deadline) {
				ns.recordNodeExpandOperation(started, "disk", "deadline_exceeded")
				klog.V(0).InfoS("NodeExpandVolume timed out waiting for device size",
					"method", "NodeExpandVolume",
					"volumeID", volumeID,
					"volumePath", volumePath,
					"devicePath", devicePath,
					"requiredBytes", requiredBytes,
					"targetMinBytes", targetMinBytes,
					"deviceBytes", lastDeviceBytes,
					"filesystemBytes", lastFSBytes,
					"attempts", attempts)
				return nil, status.Errorf(
					codes.DeadlineExceeded,
					"filesystem resize did not converge for volume %s: requested_bytes=%d target_min_bytes=%d device_bytes=%d filesystem_bytes=%d attempts=%d",
					volumeID, requiredBytes, targetMinBytes, lastDeviceBytes, lastFSBytes, attempts,
				)
			}

			klog.V(2).InfoS("NodeExpandVolume waiting for device capacity",
				"method", "NodeExpandVolume",
				"volumeID", volumeID,
				"volumePath", volumePath,
				"devicePath", devicePath,
				"requiredBytes", requiredBytes,
				"targetMinBytes", targetMinBytes,
				"deviceBytes", lastDeviceBytes,
				"attempt", attempts)
			if deviceID.backing.kind == unix.S_IFBLK {
				if rescanErr := nodeExpandRescanDevice(deviceID.backing.device); rescanErr != nil {
					klog.V(2).InfoS("NodeExpandVolume block device rescan failed",
						"method", "NodeExpandVolume",
						"volumeID", volumeID,
						"devicePath", devicePath,
						"error", rescanErr)
				}
			}
			if err := nodeExpandSleep(ctx, policy.retryInterval); err != nil {
				return nil, status.FromContextError(err).Err()
			}
			continue
		}

		if err := ctx.Err(); err != nil {
			return nil, status.FromContextError(err).Err()
		}
		checkBinding := func() error {
			if err := ctx.Err(); err != nil {
				return status.FromContextError(err).Err()
			}
			_, err := ns.nodeExpandBoundDevice(ctx, volumePath, req.GetStagingTargetPath(), deviceID)
			if contextErr := ctx.Err(); contextErr != nil {
				return status.FromContextError(contextErr).Err()
			}
			if err != nil {
				return status.Errorf(codes.FailedPrecondition, "volume expansion binding changed: %v", err)
			}
			observedID, err := nodeExpandBackingIdentity(devicePath)
			if contextErr := ctx.Err(); contextErr != nil {
				return status.FromContextError(contextErr).Err()
			}
			if err != nil || observedID != deviceID.backing {
				return status.Errorf(codes.FailedPrecondition, "resize source identity changed at %s: %v", devicePath, err)
			}
			return nil
		}
		var bindingErr error
		resized, err = nodeResizeFS(nodeExpandExec{Interface: ns.mounter.Exec, ctx: ctx, before: func() error {
			bindingErr = checkBinding()
			return bindingErr
		}}, devicePath, volumePath)
		if contextErr := ctx.Err(); contextErr != nil {
			return nil, status.FromContextError(contextErr).Err()
		}
		if bindingErr != nil {
			return nil, bindingErr
		}
		if bindingErr := checkBinding(); bindingErr != nil {
			return nil, bindingErr
		}
		if err != nil {
			ns.recordNodeExpandOperation(started, "disk", "internal")
			return nil, status.Errorf(codes.Internal, "failed to resize filesystem for volume %s: %v", volumeID, err)
		}

		lastFSBytes, err = ns.filesystemSizeBytes(volumePath)
		if contextErr := ctx.Err(); contextErr != nil {
			return nil, status.FromContextError(contextErr).Err()
		}
		if bindingErr := checkBinding(); bindingErr != nil {
			return nil, bindingErr
		}
		if err != nil {
			ns.recordNodeExpandOperation(started, "disk", "internal")
			return nil, status.Errorf(codes.Internal, "failed to collect filesystem size for volume %s at %s: %v", volumeID, volumePath, err)
		}

		// In mount-utils 0.36, NeedResize is eligibility for ext3/ext4/XFS,
		// not a completion check. Resize succeeds only when the recognized
		// filesystem tool reports convergence. Statfs excludes metadata overhead.
		if !resized {
			ns.recordNodeExpandOperation(started, "disk", "failed_precondition")
			return nil, status.Errorf(codes.FailedPrecondition, "filesystem resize was not performed for volume %s", volumeID)
		}

		if err := ctx.Err(); err != nil {
			return nil, status.FromContextError(err).Err()
		}
		ns.recordNodeExpandOperation(started, "disk", "success")
		klog.V(1).InfoS("NodeExpandVolume converged",
			"method", "NodeExpandVolume", "volumeID", volumeID,
			"volumePath", volumePath, "devicePath", devicePath,
			"requiredBytes", requiredBytes, "deviceBytes", lastDeviceBytes,
			"filesystemBytes", lastFSBytes, "resized", resized, "attempts", attempts)
		return &csi.NodeExpandVolumeResponse{CapacityBytes: requiredBytes}, nil
	}
}

// Device nodes can have different inodes while naming the same kernel device.
// Regular backing files retain the existing local-image capacity contract.
type nodeExpandDeviceID struct {
	kind   uint32
	device uint64
	inode  uint64
}

func defaultNodeExpandBackingIdentity(devicePath string) (nodeExpandDeviceID, error) {
	var st unix.Stat_t
	if err := unix.Stat(devicePath, &st); err != nil {
		return nodeExpandDeviceID{}, err
	}
	kind := uint32(st.Mode) & unix.S_IFMT
	switch kind {
	case unix.S_IFBLK, unix.S_IFCHR:
		return nodeExpandDeviceID{kind: kind, device: uint64(st.Rdev)}, nil
	case unix.S_IFREG:
		return nodeExpandDeviceID{kind: kind, device: uint64(st.Dev), inode: st.Ino}, nil
	default:
		return nodeExpandDeviceID{}, fmt.Errorf("unsupported backing device at %s", devicePath)
	}
}

type nodeExpandBtrfsID struct {
	filesystemDevice uint64
	filesystem       [16]byte
	device           uint64
}

type nodeExpandBindingID struct {
	backing          nodeExpandDeviceID
	filesystemDevice uint64
	btrfsFilesystem  [16]byte
}

func (ns *NodeServer) nodeExpandMountedDevice(ctx context.Context, volumePath, stagingPath string) (string, nodeExpandBindingID, error) {
	if err := ctx.Err(); err != nil {
		return "", nodeExpandBindingID{}, err
	}
	mountPoints, err := ns.mounter.List()
	if contextErr := ctx.Err(); contextErr != nil {
		return "", nodeExpandBindingID{}, contextErr
	}
	if err != nil {
		return "", nodeExpandBindingID{}, err
	}
	// Read both mount bindings from one observation. A supplied staging path
	// must be observable too; failure there cannot authorize a publish fallback.
	deviceAt := func(target string) (string, error) {
		var device string
		for _, mp := range mountPoints {
			if mp.Path == target {
				if device != "" || mp.Device == "" {
					return "", fmt.Errorf("mount %s has ambiguous or absent backing device", target)
				}
				device = mp.Device
			}
		}
		if device != "" {
			return device, nil
		}
		return "", fmt.Errorf("mount %s does not expose a backing device", target)
	}
	devicePath, err := deviceAt(volumePath)
	if err != nil {
		return "", nodeExpandBindingID{}, err
	}
	id, err := nodeExpandBackingIdentity(devicePath)
	if contextErr := ctx.Err(); contextErr != nil {
		return "", nodeExpandBindingID{}, contextErr
	}
	if err != nil {
		return "", nodeExpandBindingID{}, err
	}
	// Real mount observations must name block sources before local-image
	// shortcuts. Only blank-type synthetic fixtures may use regular images.
	for _, mp := range mountPoints {
		if (mp.Path == volumePath || (stagingPath != "" && mp.Path == stagingPath)) && mp.Type != "" && id.kind != unix.S_IFBLK {
			return "", nodeExpandBindingID{}, fmt.Errorf("observed filesystem mount requires a block-device capacity source")
		}
	}
	if stagingPath != "" && stagingPath != volumePath {
		stagingDevice, err := deviceAt(stagingPath)
		if err != nil {
			return "", nodeExpandBindingID{}, err
		}
		stagingID, err := nodeExpandBackingIdentity(stagingDevice)
		if contextErr := ctx.Err(); contextErr != nil {
			return "", nodeExpandBindingID{}, contextErr
		}
		if err != nil {
			return "", nodeExpandBindingID{}, err
		}
		if stagingID != id {
			return "", nodeExpandBindingID{}, fmt.Errorf("staging and published mounts have different backing devices")
		}
	}
	binding := nodeExpandBindingID{backing: id}
	if id.kind == unix.S_IFBLK {
		// A mount source alias can be retargeted without changing the mounted
		// filesystem. Verify the kernel filesystem identity as well as the node.
		var filesystemDevice uint64
		for i, target := range []string{volumePath, stagingPath} {
			if target == "" {
				continue
			}
			info, err := nodeVolumePathStat(target)
			if contextErr := ctx.Err(); contextErr != nil {
				return "", nodeExpandBindingID{}, contextErr
			}
			if err != nil {
				return "", nodeExpandBindingID{}, err
			}
			st, ok := info.Sys().(*syscall.Stat_t)
			if !ok {
				return "", nodeExpandBindingID{}, fmt.Errorf("mount %s filesystem identity is unavailable", target)
			}
			if i == 0 {
				filesystemDevice = uint64(st.Dev)
				binding.filesystemDevice = filesystemDevice
			}
			// Btrfs st_dev is anonymous. Require kernel filesystem membership
			// instead of treating mount agreement as device association.
			btrfs := false
			for _, mp := range mountPoints {
				if mp.Path == target {
					btrfs = mp.Type == "btrfs"
					break
				}
			}
			if btrfs {
				witness, e := nodeExpandBtrfsIdentity(ctx, target)
				if contextErr := ctx.Err(); contextErr != nil {
					return "", nodeExpandBindingID{}, contextErr
				}
				if e != nil {
					return "", nodeExpandBindingID{}, fmt.Errorf("mount %s Btrfs association is unknown: %w", target, e)
				}
				if witness.device != id.device || witness.filesystemDevice != uint64(st.Dev) || witness.filesystem == ([16]byte{}) {
					return "", nodeExpandBindingID{}, fmt.Errorf("mount %s Btrfs membership does not match capacity device", target)
				}
				if i == 0 {
					binding.btrfsFilesystem = witness.filesystem
				} else if binding.btrfsFilesystem != witness.filesystem {
					return "", nodeExpandBindingID{}, fmt.Errorf("staging and published Btrfs filesystem identities differ")
				}
			}
			if uint64(st.Dev) != filesystemDevice || (!btrfs && uint64(st.Dev) != id.device) {
				return "", nodeExpandBindingID{}, fmt.Errorf("mount %s filesystem identity does not match backing device", target)
			}
		}
	}
	return devicePath, binding, nil
}

func (ns *NodeServer) nodeExpandBoundDevice(ctx context.Context, volumePath, stagingPath string, expected nodeExpandBindingID) (string, error) {
	devicePath, id, err := ns.nodeExpandMountedDevice(ctx, volumePath, stagingPath)
	if err != nil {
		return "", err
	}
	if id != expected {
		return "", fmt.Errorf("mounted backing device identity changed")
	}
	return devicePath, nil
}

// mount-utils calls Command; bind those external calls to this RPC's deadline.
type nodeExpandExec struct {
	utilexec.Interface
	ctx    context.Context
	before func() error
}

func (e nodeExpandExec) Command(cmd string, args ...string) utilexec.Cmd {
	return e.CommandContext(e.ctx, cmd, args...)
}

func (e nodeExpandExec) CommandContext(ctx context.Context, cmd string, args ...string) utilexec.Cmd {
	command := e.Interface.CommandContext(ctx, cmd, args...)
	if e.before == nil {
		return command
	}
	return nodeExpandBoundCommand{Cmd: command, before: e.before}
}

type nodeExpandBoundCommand struct {
	utilexec.Cmd
	before func() error
}

func (c nodeExpandBoundCommand) CombinedOutput() ([]byte, error) {
	if err := c.before(); err != nil {
		return nil, err
	}
	return c.Cmd.CombinedOutput()
}

func (c nodeExpandBoundCommand) Output() ([]byte, error) {
	if err := c.before(); err != nil {
		return nil, err
	}
	return c.Cmd.Output()
}

func (c nodeExpandBoundCommand) Run() error {
	if err := c.before(); err != nil {
		return err
	}
	return c.Cmd.Run()
}

func (c nodeExpandBoundCommand) Start() error {
	if err := c.before(); err != nil {
		return err
	}
	return c.Cmd.Start()
}

type nodeExpandPolicy struct {
	verifyTimeout time.Duration
	retryInterval time.Duration
}

func (ns *NodeServer) nodeExpandPolicy() nodeExpandPolicy {
	policy := nodeExpandPolicy{
		verifyTimeout: defaultNodeExpandTimeout,
		retryInterval: defaultNodeExpandRetry,
	}
	if ns == nil || ns.Driver == nil {
		return policy
	}

	if timeoutSeconds, ok := ns.Driver.PluginConfig.GetInt(config.NodeExpandVerifyTimeoutSecondsVar); ok {
		timeout := time.Duration(timeoutSeconds) * time.Second
		if timeout >= minNodeExpandTimeout {
			policy.verifyTimeout = timeout
		}
	}

	if retrySeconds, ok := ns.Driver.PluginConfig.GetInt(config.NodeExpandRetryIntervalSecondsVar); ok {
		retry := time.Duration(retrySeconds) * time.Second
		if retry >= minNodeExpandRetry {
			policy.retryInterval = retry
		}
	}

	return policy
}

func (ns *NodeServer) filesystemSizeBytes(volumePath string) (int64, error) {
	var fs unix.Statfs_t
	if err := nodeVolumePathFS(volumePath, &fs); err != nil {
		return 0, err
	}
	return int64(fs.Blocks) * int64(fs.Bsize), nil
}

func (ns *NodeServer) recordNodeExpandOperation(started time.Time, backend, outcome string) {
	if ns == nil || ns.Driver == nil || ns.Driver.metrics == nil {
		return
	}
	ns.Driver.metrics.RecordOperation("node_expand_volume", backend, outcome, nodeNow().Sub(started))
}

func (ns *NodeServer) NodeGetCapabilities(_ context.Context, req *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	klog.V(1).InfoS("NodeGetCapabilities called", "req", protosanitizer.StripSecrets(req).String())

	capabilities := []*csi.NodeServiceCapability{
		{
			Type: &csi.NodeServiceCapability_Rpc{
				Rpc: &csi.NodeServiceCapability_RPC{
					Type: csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME,
				},
			},
		},
		{
			Type: &csi.NodeServiceCapability_Rpc{
				Rpc: &csi.NodeServiceCapability_RPC{
					Type: csi.NodeServiceCapability_RPC_EXPAND_VOLUME,
				},
			},
		},
		{
			Type: &csi.NodeServiceCapability_Rpc{
				Rpc: &csi.NodeServiceCapability_RPC{
					Type: csi.NodeServiceCapability_RPC_GET_VOLUME_STATS,
				},
			},
		},
	}

	return &csi.NodeGetCapabilitiesResponse{Capabilities: capabilities}, nil
}

func (ns *NodeServer) getBlockVolumeSize(volumePath string) (int64, error) {
	return ns.getBlockVolumeSizeWithExec(volumePath, ns.mounter.Exec)
}

func (ns *NodeServer) getBlockVolumeSizeWithExec(volumePath string, executor utilexec.Interface) (int64, error) {
	info, err := os.Stat(volumePath)
	if err != nil {
		return 0, err
	}

	if info.Mode().IsRegular() {
		return info.Size(), nil
	}

	output, err := executor.Command("blockdev", "--getsize64", volumePath).CombinedOutput()
	if err != nil {
		return 0, fmt.Errorf("blockdev failed: %w: %s", err, strings.TrimSpace(string(output)))
	}

	sizeBytes, err := strconv.ParseInt(strings.TrimSpace(string(output)), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid block size output %q: %w", strings.TrimSpace(string(output)), err)
	}

	return sizeBytes, nil
}

func (ns *NodeServer) NodeGetInfo(ctx context.Context, req *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	klog.V(1).InfoS("NodeGetInfo called", "req", protosanitizer.StripSecrets(req).String())

	nodeId := ns.Driver.nodeID
	maxVolumesPerNode := ns.Driver.maxVolumesPerNode

	klog.V(3).InfoS("Returning node info",
		"nodeId", nodeId, "maxVolumesPerNode", maxVolumesPerNode)

	response := &csi.NodeGetInfoResponse{
		NodeId:            nodeId,
		MaxVolumesPerNode: maxVolumesPerNode,
	}
	accessibleTopology, err := ns.Driver.nodeAccessibleTopology(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "cannot verify node topology: %v", err)
	}
	response.AccessibleTopology = accessibleTopology

	return response, nil
}

func (ns *NodeServer) getDeviceName(volumeName string) string {
	return path.Join(defaultDiskPath, volumeName)
}

type deviceResolutionResult struct {
	ResolvedBy     string
	Latency        time.Duration
	ExpectedSerial string
}

func (resolution deviceResolutionResult) withExpectedSerial(publishContext map[string]string) map[string]string {
	if resolution.ExpectedSerial == "" {
		return publishContext
	}
	result := cloneStringMap(publishContext)
	result[publishContextDeviceSerial] = resolution.ExpectedSerial
	return result
}

func (ns *NodeServer) resolveDevicePath(volumeName string, timeout time.Duration) (string, deviceResolutionResult, error) {
	return ns.resolveDevicePathWithContext(context.Background(), "", volumeName, nil, timeout, nil)
}

func (ns *NodeServer) resolveDevicePathWithContext(ctx context.Context, volumeID, volumeName string, publishContext map[string]string, timeout time.Duration, report *LocalDeviceMissingReport) (string, deviceResolutionResult, error) {
	if ns.deviceResolver == nil {
		return "", deviceResolutionResult{}, fmt.Errorf("node device resolver is unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return ns.deviceResolver.Resolve(ctx, volumeID, volumeName, publishContext, timeout, localDeviceReportSerials(report)...)
}

func (ns *NodeServer) deviceDiscoveryTimeout(publishContext map[string]string) time.Duration {
	if publishContext != nil {
		if raw, ok := publishContext[publishContextDeviceDiscoveryTimeoutSeconds]; ok && raw != "" {
			timeoutSeconds, err := strconv.Atoi(raw)
			if err == nil && timeoutSeconds > 0 {
				return time.Duration(timeoutSeconds) * time.Second
			}
		}
		if raw, ok := publishContext[publishContextHotplugTimeoutSeconds]; ok && raw != "" {
			timeoutSeconds, err := strconv.Atoi(raw)
			if err == nil && timeoutSeconds > 0 {
				return time.Duration(timeoutSeconds) * time.Second
			}
		}
	}

	timeoutSeconds, ok := ns.Driver.PluginConfig.GetInt(config.NodeDeviceDiscoveryTimeoutVar)
	if !ok || timeoutSeconds <= 0 {
		timeoutSeconds = 30
	}

	return time.Duration(timeoutSeconds) * time.Second
}

func (ns *NodeServer) recordPVCWarningFromPublishContext(ctx context.Context, publishContext map[string]string, reason, message string) {
	if ns == nil || ns.Driver == nil || ns.Driver.kubeRuntime == nil || publishContext == nil {
		return
	}
	namespace := strings.TrimSpace(publishContext[paramPVCNamespace])
	name := strings.TrimSpace(publishContext[paramPVCName])
	if namespace == "" || name == "" {
		return
	}
	ns.Driver.kubeRuntime.EmitWarningEventOnPVC(ctx, namespace, name, reason, message)
}

func (ns *NodeServer) recordPVCEventFromPublishContext(ctx context.Context, publishContext map[string]string, reason, message string) {
	if ns == nil || ns.Driver == nil || ns.Driver.kubeRuntime == nil || publishContext == nil {
		return
	}
	namespace := strings.TrimSpace(publishContext[paramPVCNamespace])
	name := strings.TrimSpace(publishContext[paramPVCName])
	if namespace == "" || name == "" {
		return
	}
	ns.Driver.kubeRuntime.EmitPVCEvent(ctx, namespace, name, reason, message)
}

func (ns *NodeServer) publishContextBackend(publishContext map[string]string) string {
	if publishContext == nil {
		return "disk"
	}
	if backend := strings.TrimSpace(publishContext[annotationBackend]); backend != "" {
		return backend
	}
	return "disk"
}

func (ns *NodeServer) recordDeviceResolutionFromPublishContext(ctx context.Context, publishContext map[string]string, resolution deviceResolutionResult) {
	if ns == nil || ns.Driver == nil || ns.Driver.metrics == nil {
		return
	}
	method := resolution.ResolvedBy
	if method == "" {
		method = "unknown"
	}
	ns.Driver.metrics.RecordNodeDeviceResolution(method, "success")
	switch {
	case strings.HasPrefix(method, "cache"):
		ns.Driver.metrics.RecordDeviceCache("lookup", "hit")
		ns.recordPVCEventFromPublishContext(ctx, publishContext, eventReasonDeviceCacheHit, fmt.Sprintf("resolved device using cache via %s", method))
	case strings.Contains(method, "by-id"):
		ns.Driver.metrics.RecordDeviceCache("lookup", "miss")
		ns.recordPVCEventFromPublishContext(ctx, publishContext, eventReasonDeviceByIDResolved, fmt.Sprintf("resolved device using /dev/disk/by-id via %s", method))
	default:
		ns.Driver.metrics.RecordDeviceCache("lookup", "miss")
		ns.recordPVCEventFromPublishContext(ctx, publishContext, eventReasonDeviceCacheMiss, fmt.Sprintf("resolved device after cache miss via %s", method))
	}
}

func (ns *NodeServer) deviceCandidates(volumeName string) []string {
	baseName := filepath.Base(volumeName)
	names := []string{baseName}

	switch {
	case strings.HasPrefix(baseName, "sd"):
		suffix := strings.TrimPrefix(baseName, "sd")
		names = append(names, "vd"+suffix, "xvd"+suffix)
	case strings.HasPrefix(baseName, "vd"):
		suffix := strings.TrimPrefix(baseName, "vd")
		names = append(names, "sd"+suffix, "xvd"+suffix)
	case strings.HasPrefix(baseName, "xvd"):
		suffix := strings.TrimPrefix(baseName, "xvd")
		names = append(names, "vd"+suffix, "sd"+suffix)
	}

	candidates := make([]string, 0, len(names))
	for _, name := range names {
		candidate := ns.getDeviceName(name)
		if slices.Contains(candidates, candidate) {
			continue
		}
		candidates = append(candidates, candidate)
	}

	return candidates
}

func (ns *NodeServer) checkMountPoint(srcPath string, targetPath string, volumeCapability *csi.VolumeCapability) (mountPointMatch, error) {

	mountPointMatch := mountPointMatch{
		targetIsMountPoint:             false,
		deviceIsMounted:                false,
		fsTypeMatches:                  false,
		volumeCapabilitySupported:      false,
		compatibleWithVolumeCapability: false,
	}

	mountPoints, err := ns.mounter.List()
	if err != nil {
		return mountPointMatch, fmt.Errorf("failed to list mount points: %w", err)
	}

	foundMountPoint := mount.MountPoint{}
	for _, mp := range mountPoints {
		if mp.Path == targetPath {
			foundMountPoint = mp
			klog.V(5).InfoS("Found mount point matching target path",
				"method", "checkMountPoint", "srcPath", srcPath, "targetPath", targetPath,
				"foundMountPoint", fmt.Sprintf("%+v", mp))
			break
		}
	}

	if !reflect.ValueOf(foundMountPoint).IsZero() {
		mountPointMatch.targetIsMountPoint = true
		if foundMountPoint.Device == srcPath {
			mountPointMatch.deviceIsMounted = true
		}
	}

	klog.V(5).InfoS("Mount point check results",
		"srcPath", srcPath,
		"targetPath", targetPath,
		"targetIsMountPoint", mountPointMatch.targetIsMountPoint,
		"deviceIsMounted", mountPointMatch.deviceIsMounted)

	//if volumeCapability is nil, skip volume capability checks
	if volumeCapability == nil {
		return mountPointMatch, nil
	}

	//check volume capability compatibility
	switch accessType := volumeCapability.GetAccessType().(type) {
	case *csi.VolumeCapability_Mount:
		// Check if the filesystem type matches
		fsType := accessType.Mount.GetFsType()
		klog.V(5).InfoS("Checking filesystem type for mount point compatibility",
			"fsType", fsType, "foundMountPointType", foundMountPoint.Type)
		if len(fsType) == 0 || foundMountPoint.Type == fsType {
			mountPointMatch.fsTypeMatches = true
		}
		// TODO: Check if the mount flags match
		mountPointMatch.volumeCapabilitySupported = true
		// TODO: Check
		mountPointMatch.compatibleWithVolumeCapability = true
	case *csi.VolumeCapability_Block:
		// For block access type, we don't check fsType or mountFlags
		mountPointMatch.fsTypeMatches = true
		mountPointMatch.volumeCapabilitySupported = true
		// TODO: Check
		mountPointMatch.compatibleWithVolumeCapability = true
	default:
		mountPointMatch.volumeCapabilitySupported = false
		mountPointMatch.compatibleWithVolumeCapability = false
	}

	klog.V(5).InfoS("Mount point check results",
		"srcPath", srcPath,
		"targetPath", targetPath,
		"targetIsMountPoint", mountPointMatch.targetIsMountPoint,
		"deviceIsMounted", mountPointMatch.deviceIsMounted,
		"fsTypeMatches", mountPointMatch.fsTypeMatches,
		"volumeCapabilitySupported", mountPointMatch.volumeCapabilitySupported,
		"compatibleWithVolumeCapability", mountPointMatch.compatibleWithVolumeCapability,
	)

	return mountPointMatch, nil
}
