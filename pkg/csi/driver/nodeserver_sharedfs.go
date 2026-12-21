package driver

import (
	"context"

	"errors"
	"fmt"
	"net"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	mount "k8s.io/mount-utils"
)

const (
	sharedPublishContextShareBackend   = "shareBackend"
	sharedPublishContextCephFSMonitors = "cephfsMonitors"
	sharedPublishContextCephFSFSName   = "cephfsFSName"
	sharedPublishContextCephFSSubpath  = "cephfsSubpath"
	sharedPublishContextCephFSReadonly = "cephfsReadonly"
	sharedPublishContextCephFSMounts   = "cephfsMountOptions"

	sharedNodeStageSecretUserIDKey  = "userID"
	sharedNodeStageSecretUserKeyKey = "userKey"

	sharedCephFSTempDirSuffix = ".cephfs"
	sharedCephFSKeyringFile   = "ceph.client.keyring"
)

func isSharedFilesystemRequest(volumeID string, publishContext map[string]string) bool {
	return opennebula.IsSharedFilesystemVolumeID(volumeID) || strings.TrimSpace(publishContext[sharedPublishContextShareBackend]) != ""
}

func (ns *NodeServer) checkSharedValidationMount(ctx context.Context, volumeID string, volumeContext map[string]string) error {
	if _, err := opennebula.DecodeSharedVolumeID(volumeID); err != nil {
		return status.Error(codes.FailedPrecondition, "CephFS volume handle is invalid")
	}
	if ns.Driver.featureGates.CephFSStrictNodeBinding {
		return nil
	}
	uid := volumeContext[paramPVCUID]
	if uid == "" {
		if candidate, dynamic := strings.CutPrefix(volumeContext[paramPVName], "pvc-"); dynamic {
			uid = candidate
		}
	}
	return ns.Driver.kubeRuntime.checkSharedValidationClaimReference(ctx, &corev1.ObjectReference{
		Namespace: volumeContext[paramPVCNamespace],
		Name:      volumeContext[paramPVCName],
		UID:       types.UID(uid),
	}, volumeContext[paramPVName], volumeID)
}

func (ns *NodeServer) handleSharedFilesystemStage(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, sharedFilesystemAttemptTimeout)
	defer cancel()
	ctx, release, lockErr := ns.lockSharedFilesystemOperation(ctx, req.GetVolumeId())
	if lockErr != nil {
		return nil, lockErr
	}
	defer release()

	if err := ns.checkSharedValidationMount(ctx, req.GetVolumeId(), req.GetVolumeContext()); err != nil {
		return nil, err
	}

	volumeCapability := req.GetVolumeCapability()
	if volumeCapability == nil {
		return nil, status.Error(codes.InvalidArgument, "volume capability is required")
	}

	if _, ok := volumeCapability.GetAccessType().(*csi.VolumeCapability_Block); ok {
		return nil, status.Error(codes.InvalidArgument, "shared filesystem volumes require a filesystem volume capability")
	}

	publishContext := req.GetPublishContext()
	if strings.TrimSpace(publishContext[sharedPublishContextShareBackend]) != "cephfs" {
		return nil, status.Errorf(codes.InvalidArgument, "unsupported shared filesystem backend %q", publishContext[sharedPublishContextShareBackend])
	}

	stagingTargetPath := req.GetStagingTargetPath()
	if stagingTargetPath == "" {
		return nil, status.Error(codes.InvalidArgument, "staging target path is required")
	}

	session, err := sharedFilesystemSessionFromStageRequest(req)
	if err != nil {
		return nil, err
	}

	secrets := req.GetSecrets()
	userID := strings.TrimSpace(secrets[sharedNodeStageSecretUserIDKey])
	userKey := strings.TrimSpace(secrets[sharedNodeStageSecretUserKeyKey])
	if userID == "" || userKey == "" {
		return nil, status.Errorf(codes.InvalidArgument, "CephFS node staging requires secret keys %q and %q", sharedNodeStageSecretUserIDKey, sharedNodeStageSecretUserKeyKey)
	}
	if err := validateSharedFilesystemUserID(userID); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := validateSharedFilesystemUserKey(userKey); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	if err := ns.verifySharedFilesystemStage(session.VolumeID, stagingTargetPath); err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	session.KeyringPath = sharedCephFSKeyringPath(stagingTargetPath)
	session.SecretFilePath = sharedCephFSSecretPath(stagingTargetPath)

	old, exists, err := ns.sharedFilesystemRecovery.store.Load(session.VolumeID)
	if err != nil {
		return nil, err
	}
	if exists {
		if old.Unstaging {
			return nil, status.Error(codes.FailedPrecondition, "volume is being unstaged")
		}
		if old.StagingTargetPath != session.StagingTargetPath {
			return nil, status.Error(codes.FailedPrecondition, "staging path differs from persisted session")
		}
		if old.Mounter != session.Mounter {
			return nil, status.Error(codes.FailedPrecondition, "CephFS mounter differs from persisted session; complete unstage first")
		}
		if session.Mounter == sharedFilesystemMounterKernel {
			requestHasMode := slices.ContainsFunc(session.StageMountOptions, func(o string) bool { return strings.HasPrefix(o, "ms_mode=") })
			if err := mergeKernelPolicy(&session, old.StageMountOptions); err != nil {
				return nil, status.Error(codes.FailedPrecondition, err.Error())
			}
			session.TransportUnknown = old.TransportUnknown && !requestHasMode
		}
		session.ResolvedMonitors = old.ResolvedMonitors
		session.PendingMonitors = old.PendingMonitors
		session.PublishedTargets = old.PublishedTargets
		session.UnpublishedTargets = old.UnpublishedTargets
	}
	_, mounted, err := ns.mountPointForPath(stagingTargetPath)
	if err != nil {
		return nil, err
	}
	if session.TransportUnknown {
		if err := ns.refreshKernelPolicy(ctx, &session); err != nil {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
	}
	if mounted && !exists && session.Mounter == sharedFilesystemMounterKernel {
		infos, err := ns.sharedFS.mountInfo()
		if err != nil {
			return nil, err
		}
		stage, err := localDiskMountAt(infos, stagingTargetPath)
		if err != nil || stage == nil {
			return nil, status.Error(codes.FailedPrecondition, "ambiguous kernel stage")
		}
		if err := mergeKernelPolicy(&session, append(stage.MountOptions, stage.SuperOptions...)); err != nil {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
		if err := verifyStageSource(ctx, session, *stage); err != nil {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
		session.ResolvedMonitors = parseMonitorsFromKernelMountDevice(stage.Source)
	}
	if !exists {
		// A preexisting client may have no session record. Reconstruct every
		// provable bind before recovery so remounting cannot abandon its targets.
		session.PublishedTargets, err = ns.discoverSharedFilesystemTargets(session.VolumeID, stagingTargetPath)
		if err != nil {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
	}
	if _, err := ns.replaySharedFilesystemUnpublish(ctx, &session); err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	if err := ns.verifySharedFilesystemSession(ctx, session); err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	if ns.Driver.featureGates.CephFSStrictNodeBinding || len(session.PublishedTargets) > 0 {
		if err := ns.verifySharedSessionBindings(ctx, &session, "", req.GetVolumeContext()); err != nil {
			if ns.Driver.featureGates.CephFSStrictNodeBinding {
				return nil, err
			}
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
	}
	if _, _, err := ensureSharedFilesystemCredentials(stagingTargetPath, userID, userKey); err != nil {
		return nil, err
	}
	if mounted {
		if err := ns.sharedFS.probe(ctx, stagingTargetPath); err == nil {
			if err := ns.recordSharedFilesystemSession(session); err != nil {
				return nil, err
			}
			return &csi.NodeStageVolumeResponse{}, nil
		} else if !isDisconnectedSharedFilesystemError(err) || !ns.Driver.featureGates.CephFSSelfHealing {
			return nil, sharedProbeError(err, status.Errorf(codes.FailedPrecondition, "stale CephFS mount detected at %s: %v", stagingTargetPath, err))
		}
		// Recovery treats an absent record as a completed unstage. Persist this
		// validated stage intent first, including any reconstructed bind targets.
		if err := ns.recordSharedFilesystemSession(session); err != nil {
			return nil, err
		}
		if err := ns.sharedFilesystemRecovery.recoverVolumeLocked(ctx, req.GetVolumeId(), ""); err != nil {
			return nil, status.Errorf(codes.Unavailable, "CephFS stage recovery failed: %v", err)
		}
		if err := ns.confirmSharedFilesystemStage(ctx, session.VolumeID, stagingTargetPath); err != nil {
			return nil, status.Errorf(codes.Unavailable, "CephFS stage recovery did not establish a healthy mount: %v", err)
		}
		return &csi.NodeStageVolumeResponse{}, nil
	}

	if len(session.PublishedTargets) > 0 {
		if err := ns.recordSharedFilesystemSession(session); err != nil {
			return nil, err
		}
		if err := ns.sharedFilesystemRecovery.recoverVolumeLocked(ctx, session.VolumeID, ""); err != nil {
			return nil, status.Errorf(codes.Unavailable, "CephFS stage recovery failed: %v", err)
		}
		if err := ns.confirmSharedFilesystemStage(ctx, session.VolumeID, stagingTargetPath); err != nil {
			return nil, status.Errorf(codes.Unavailable, "CephFS stage recovery did not establish a healthy mount: %v", err)
		}
		return &csi.NodeStageVolumeResponse{}, nil
	}

	if session.TransportUnknown {
		return nil, status.Error(codes.FailedPrecondition, "cannot remount kernel stage without verified transport policy")
	}
	if err := ns.prepareKernelEndpoints(ctx, &session); err != nil {
		return nil, err
	}
	if err := ns.recordSharedFilesystemSession(session); err != nil {
		return nil, err
	}
	if err := ns.mountSharedFilesystemSession(ctx, session); err != nil {
		ns.Driver.metrics.RecordCephFSSubvolume("mount", "failure")
		return nil, err
	}
	if err := ns.commitKernelEndpoints(ctx, &session); err != nil {
		return nil, err
	}
	return &csi.NodeStageVolumeResponse{}, nil
}

func (ns *NodeServer) handleSharedFilesystemUnstage(ctx context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
	err := ns.sharedTeardown(ctx, req.GetVolumeId(), "sharedfs_cleanup_deadline", func(ctx context.Context) error {
		stagingTargetPath := req.GetStagingTargetPath()
		if stagingTargetPath == "" {
			return status.Error(codes.InvalidArgument, "staging target path is required")
		}

		session, exists, err := ns.sharedFilesystemRecovery.store.Load(req.GetVolumeId())
		if err != nil {
			return err
		}
		if exists && session.StagingTargetPath != stagingTargetPath {
			return status.Error(codes.FailedPrecondition, "staging path differs from persisted session")
		}
		if !exists {
			if _, mounted, err := ns.mountPointForPath(stagingTargetPath); err == nil && !mounted {
				if _, err := os.Lstat(stagingTargetPath); os.IsNotExist(err) {
					return nil
				}
			}
			session = sharedFilesystemSession{VolumeID: req.GetVolumeId(), StagingTargetPath: stagingTargetPath}
		}
		if err := ns.verifySharedFilesystemStage(session.VolumeID, stagingTargetPath); err != nil {
			return cleanupStatus(codes.FailedPrecondition, err)
		}
		if err := ns.pruneSharedFilesystemUnpublishedTargets(ctx, &session); err != nil {
			return err
		}
		if len(session.PublishedTargets) != 0 {
			return status.Error(codes.FailedPrecondition, "volume still has published targets")
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		setTeardownPhase(ctx, "persist")
		session.Unstaging = true
		if err := ns.recordSharedFilesystemSession(session); err != nil {
			return err
		}
		if err := ns.finishSharedFilesystemUnstage(ctx, session); err != nil {
			return cleanupStatus(codes.FailedPrecondition, err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &csi.NodeUnstageVolumeResponse{}, nil
}

func (ns *NodeServer) handleSharedFilesystemPublish(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, sharedFilesystemAttemptTimeout)
	defer cancel()
	ctx, release, lockErr := ns.lockSharedFilesystemOperation(ctx, req.GetVolumeId())
	if lockErr != nil {
		return nil, lockErr
	}
	defer release()

	if err := ns.checkSharedValidationMount(ctx, req.GetVolumeId(), req.GetVolumeContext()); err != nil {
		return nil, err
	}

	volumeCapability := req.GetVolumeCapability()
	if volumeCapability == nil {
		return nil, status.Error(codes.InvalidArgument, "volume capability is required")
	}
	if _, ok := volumeCapability.GetAccessType().(*csi.VolumeCapability_Block); ok {
		return nil, status.Error(codes.InvalidArgument, "shared filesystem volumes require a filesystem volume capability")
	}

	stagingTargetPath := req.GetStagingTargetPath()
	targetPath := req.GetTargetPath()
	if stagingTargetPath == "" || targetPath == "" {
		return nil, status.Error(codes.InvalidArgument, "staging target path and target path are required")
	}

	if err := ns.ensureSharedFilesystemStageReady(ctx, req); err != nil {
		klog.V(0).ErrorS(err, "Shared filesystem staging target is not ready",
			"method", "handleSharedFilesystemPublish", "volumeID", req.GetVolumeId(),
			"stagingTargetPath", stagingTargetPath, "targetPath", targetPath)
		return nil, err
	}

	target := sharedFilesystemTargetFromPublishRequest(req)
	if err := validateSharedFilesystemMountOptions(target.MountOptions); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := ns.verifySharedFilesystemTargetMode(req.GetVolumeId(), targetPath, false); err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	if err := ns.updateSharedFilesystemPublishedTarget(ctx, req.GetVolumeId(), target, req.GetVolumeContext()); err != nil {
		return nil, err
	}
	if err := ns.publishSharedFilesystemTarget(ctx, stagingTargetPath, target); err != nil {
		if ns.sharedFilesystemRecovery != nil {
			ns.sharedFilesystemRecovery.enqueue(req.GetVolumeId(), "publish_target_failed")
		}
		klog.V(0).ErrorS(err, "Failed to publish shared filesystem volume",
			"method", "handleSharedFilesystemPublish", "stagingTargetPath", stagingTargetPath, "targetPath", targetPath, "accessType", reflect.TypeOf(volumeCapability.GetAccessType()).String())
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		return nil, status.Error(codes.Internal, "failed to publish volume")
	}

	return &csi.NodePublishVolumeResponse{}, nil
}

func (ns *NodeServer) ensureSharedFilesystemStageReady(ctx context.Context, req *csi.NodePublishVolumeRequest) error {
	volumeID := strings.TrimSpace(req.GetVolumeId())
	stagingTargetPath := strings.TrimSpace(req.GetStagingTargetPath())
	if volumeID == "" || stagingTargetPath == "" {
		return status.Error(codes.InvalidArgument, "volume ID and staging target path are required")
	}

	if err := ns.verifySharedFilesystemStage(volumeID, stagingTargetPath); err != nil {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	if err := ns.ensureSharedFilesystemSessionForPublish(ctx, req); err != nil {
		if _, ok := status.FromError(err); ok && ns.Driver.featureGates.CephFSStrictNodeBinding {
			return err
		}
		return status.Errorf(codes.FailedPrecondition, "cannot validate shared filesystem session before publish: %v", err)
	}

	stageCheck, err := ns.checkMountPoint("", stagingTargetPath, nil)
	if err != nil {
		return status.Errorf(codes.Internal, "failed to inspect shared filesystem staging target %s: %v", stagingTargetPath, err)
	}
	if !stageCheck.targetIsMountPoint {
		if ns.sharedFilesystemRecovery != nil {
			ns.sharedFilesystemRecovery.enqueue(volumeID, "publish_stage_missing")
		}
		return status.Errorf(codes.FailedPrecondition, "shared filesystem staging target %s is not mounted; restage the volume before publishing", stagingTargetPath)
	}
	if err := ns.sharedFS.probe(ctx, stagingTargetPath); err == nil {
		return nil
	} else if !isDisconnectedSharedFilesystemError(err) {
		if isSharedMountIOError(err) {
			return nodeErrorReason(status.Error(codes.FailedPrecondition, "CephFS mount I/O error"), "cephfs_mount_io_error")
		}
		return status.Errorf(codes.Internal, "failed to validate shared filesystem staging target %s: %v", stagingTargetPath, err)
	} else {
		if ns.Driver != nil && ns.Driver.metrics != nil {
			ns.Driver.metrics.RecordCephFSSubvolume("stale_mount_detected", "failure")
		}
		if ns.Driver != nil && ns.Driver.featureGates.CephFSSelfHealing && ns.sharedFilesystemRecovery != nil {
			targetPath := req.GetTargetPath()
			if err := ns.verifySharedFilesystemTargetMode(volumeID, targetPath, false); err != nil {
				return status.Error(codes.FailedPrecondition, err.Error())
			}
			if recoverErr := ns.sharedFilesystemRecovery.recoverVolumeLocked(ctx, volumeID, targetPath); recoverErr != nil {
				ns.sharedFilesystemRecovery.enqueue(volumeID, "publish_stage_stale")
				return nodeErrorReason(status.Errorf(codes.Unavailable, "stale shared filesystem staging target %s detected and recovery failed: %v", stagingTargetPath, recoverErr), "cephfs_mount_stale")
			}
			stageCheck, checkErr := ns.checkMountPoint("", stagingTargetPath, nil)
			if checkErr != nil {
				return status.Errorf(codes.Internal, "failed to inspect recovered shared filesystem staging target %s: %v", stagingTargetPath, checkErr)
			}
			if stageCheck.targetIsMountPoint {
				if staleErr := ns.sharedFS.probe(ctx, stagingTargetPath); staleErr == nil {
					return nil
				}
			}
		}
		if ns.sharedFilesystemRecovery != nil {
			ns.sharedFilesystemRecovery.enqueue(volumeID, "publish_stage_stale")
		}
		return nodeErrorReason(status.Errorf(codes.Unavailable, "stale shared filesystem staging target %s detected; recovery queued and publish should be retried", stagingTargetPath), "cephfs_mount_stale")
	}
}

func uniqueStrings(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	unique := make([]string, 0, len(values))
	for _, value := range values {
		trimmed := strings.TrimSpace(value)
		if trimmed == "" {
			continue
		}
		if _, ok := seen[trimmed]; ok {
			continue
		}
		seen[trimmed] = struct{}{}
		unique = append(unique, trimmed)
	}

	return unique
}

func (ns *NodeServer) publishSharedFilesystemTarget(ctx context.Context, stagingTargetPath string, target sharedFilesystemPublishedTarget) error {
	targetPath := strings.TrimSpace(target.TargetPath)
	if stagingTargetPath == "" || targetPath == "" {
		return status.Error(codes.InvalidArgument, "staging target path and target path are required")
	}

	mountCheck, err := ns.checkMountPoint(stagingTargetPath, targetPath, nil)
	if err != nil {
		return err
	}
	if mountCheck.targetIsMountPoint {
		if err := ns.sharedFS.probe(ctx, targetPath); err != nil {
			if ns.Driver != nil && ns.Driver.metrics != nil {
				ns.Driver.metrics.RecordCephFSSubvolume("stale_mount_detected", "failure")
			}
			return sharedProbeError(err, status.Errorf(codes.FailedPrecondition, "stale CephFS target detected at %s: %v", targetPath, err))
		}
		if err := ns.verifySharedFilesystemBind(stagingTargetPath, targetPath); err != nil {
			return err
		}
		return ns.verifySharedFilesystemTargetFlags(target)
	}

	if err := verifySharedFilesystemUnmountedLeaf(targetPath); err != nil {
		return err
	}
	if err := ns.sharedFS.mkdir(ctx, targetPath); err != nil {
		return err
	}
	options := append([]string{"bind"}, uniqueStrings(target.MountOptions)...)
	bindErr := ns.sharedFS.bind(ctx, stagingTargetPath, targetPath, options)
	// Inspect even a failed bind: its first syscall may have left a writable
	// target. Never accept that target on retry or mark it healthy in recovery.
	identityErr := ns.verifySharedFilesystemBind(stagingTargetPath, targetPath)
	flagsErr := ns.verifySharedFilesystemTargetFlags(target)
	if bindErr != nil {
		return fmt.Errorf("failed to bind shared filesystem target %s: %w", targetPath, bindErr)
	}
	if identityErr != nil {
		return identityErr
	}
	if flagsErr != nil {
		return flagsErr
	}
	return ns.sharedFS.probe(ctx, targetPath)
}

func (ns *NodeServer) mountSharedFilesystemSession(ctx context.Context, session sharedFilesystemSession) error {
	if err := ns.verifySharedFilesystemStage(session.VolumeID, session.StagingTargetPath); err != nil {
		return err
	}
	if err := ns.sharedFS.mkdir(ctx, session.StagingTargetPath); err != nil {
		return err
	}
	var err error
	switch session.Mounter {
	case sharedFilesystemMounterKernel:
		if session.TransportUnknown {
			return status.Error(codes.FailedPrecondition, "cannot mount kernel stage without verified transport policy")
		}
		if len(session.PendingMonitors) > 0 {
			session.ResolvedMonitors = session.PendingMonitors
		}
		err = ns.mountSharedFilesystemKernel(ctx, session)
	case sharedFilesystemMounterFuse:
		err = ns.mountSharedFilesystemFuse(ctx, session)
	default:
		return status.Errorf(codes.InvalidArgument, "unsupported CephFS mounter %q", session.Mounter)
	}
	if err != nil {
		return err
	}
	return ns.confirmSharedFilesystemStage(ctx, session.VolumeID, session.StagingTargetPath)
}

func (ns *NodeServer) confirmSharedFilesystemStage(ctx context.Context, volumeID, stagingTargetPath string) error {
	if err := ns.verifySharedFilesystemStage(volumeID, stagingTargetPath); err != nil {
		return err
	}
	if _, mounted, err := ns.mountPointForPath(stagingTargetPath); err != nil {
		return err
	} else if !mounted {
		return fmt.Errorf("CephFS stage was not mounted at the requested path")
	}
	return ns.sharedFS.probe(ctx, stagingTargetPath)
}

func (ns *NodeServer) mountSharedFilesystemFuse(ctx context.Context, session sharedFilesystemSession) error {
	if err := validateSharedFilesystemSession(session); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	confPath, err := ensureSharedFilesystemCephConf(session.StagingTargetPath)
	if err != nil {
		return err
	}
	args := []string{
		session.StagingTargetPath,
		"-c", confPath,
		"-m", strings.Join(session.Monitors, ","),
		"--id", session.UserID,
		"-k", session.KeyringPath,
		"--client_mountpoint", session.Subpath,
		"--client_fs", session.FSName,
	}
	if len(session.StageMountOptions) > 0 {
		args = append(args, "-o", strings.Join(canonicalStageOptions(session.StageMountOptions), ","))
	}

	if err := ns.sharedFS.fuse(ctx, session, args); err != nil {
		return status.Errorf(codes.Internal, "failed to mount CephFS volume: %v", err)
	}
	ns.Driver.metrics.RecordCephFSSubvolume("mount", "success")
	ns.recordSharedFilesystemTestStageMount(session)
	return nil
}

func (ns *NodeServer) prepareKernelEndpoints(ctx context.Context, session *sharedFilesystemSession) error {
	if session.Mounter != sharedFilesystemMounterKernel {
		return nil
	}
	session.PendingMonitors = nil
	if _, err := ns.mounter.Exec.LookPath("mount.ceph"); err == nil {
		return nil
	}
	endpoints, err := kernelCephFSMonitors(ctx, session.Monitors)
	if err != nil {
		return err
	}
	session.PendingMonitors = endpoints
	return nil
}

func (ns *NodeServer) commitKernelEndpoints(ctx context.Context, s *sharedFilesystemSession) error {
	if len(s.PendingMonitors) == 0 {
		return nil
	}
	infos, err := ns.sharedFS.mountInfo()
	if err != nil {
		return err
	}
	stage, err := localDiskMountAt(infos, s.StagingTargetPath)
	if err != nil || stage == nil {
		return fmt.Errorf("missing or ambiguous remounted kernel stage")
	}
	if err := verifyStageSource(ctx, *s, *stage); err != nil {
		return err
	}
	s.ResolvedMonitors = s.PendingMonitors
	s.PendingMonitors = nil
	return ns.recordSharedFilesystemSession(*s)
}

func (ns *NodeServer) checkKernelPrerequisites(session sharedFilesystemSession) error {
	if err := validateSharedFilesystemSession(session); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	if !ns.Driver.featureGates.CephFSKernelMounts {
		return status.Error(codes.FailedPrecondition, "CephFS kernel mounts require feature gate cephfsKernelMounts=true")
	}
	if err := sharedFilesystemKernelSupported(); err != nil {
		return status.Errorf(codes.FailedPrecondition, "CephFS kernel mount prerequisites failed: %v", err)
	}
	if strings.TrimSpace(session.SecretFilePath) == "" {
		return status.Error(codes.FailedPrecondition, "CephFS kernel mounts require a secretfile path")
	}

	return nil
}

func (ns *NodeServer) mountSharedFilesystemKernel(ctx context.Context, session sharedFilesystemSession) error {
	if err := ns.checkKernelPrerequisites(session); err != nil {
		return err
	}
	var args, options []string
	var mountErr error
	if _, err := ns.mounter.Exec.LookPath("mount.ceph"); err == nil {
		device := fmt.Sprintf("%s@.%s=%s", session.UserID, session.FSName, session.Subpath)
		args = []string{"-t", "ceph", device, session.StagingTargetPath}
		options = []string{
			"mon_addr=" + sharedFilesystemKernelMonitorOption(session.Monitors),
			"secretfile=" + session.SecretFilePath,
		}
		options = append(options, canonicalStageOptions(session.StageMountOptions)...)
		args = append(args, "-o", strings.Join(options, ","))
		_, mountErr = ns.sharedFS.run(ctx, "mount", args...)
	} else {
		monitors := session.ResolvedMonitors
		if len(monitors) == 0 {
			monitors, err = kernelCephFSMonitors(ctx, session.Monitors)
			if err != nil {
				return err
			}
		}
		options, err = directKernelCephFSOptions(session, monitors)
		if err != nil {
			return err
		}
		device := strings.Join(monitors, ",") + ":" + session.Subpath
		options = append(options, canonicalStageOptions(session.StageMountOptions)...)
		options = slices.DeleteFunc(options, func(o string) bool { return o == "_netdev" })
		mountErr = ns.sharedFS.direct(ctx, cephFSMountRequest{Device: device, Target: session.StagingTargetPath, SecretFilePath: session.SecretFilePath, Options: options})
	}
	// Never forward a mount diagnostic.
	if mountErr != nil {
		if ctx.Err() != nil {
			return status.FromContextError(ctx.Err()).Err()
		}
		return status.Error(codes.Internal, "failed to mount CephFS volume with kernel client")
	}
	ns.Driver.metrics.RecordCephFSSubvolume("mount", "success")
	ns.recordSharedFilesystemTestStageMount(session)
	return nil
}

// Without mount.ceph the kernel accepts the monitor-list device syntax and
// mds_namespace, with no helper to translate fs/secretfile.
func directKernelCephFSOptions(session sharedFilesystemSession, monitors []string) ([]string, error) {
	// The kernel defaults to messenger v1 even on the standard v2 port.
	// Match mount.ceph's v2 preference unless the caller chose a mode.
	preferV2 := true
	for _, monitor := range monitors {
		if !strings.HasSuffix(monitor, ":3300") {
			preferV2 = false
		}
	}
	for _, option := range session.StageMountOptions {
		name, _, _ := strings.Cut(option, "=")
		switch name {
		case "ms_mode":
			preferV2 = false
		case "key", "source":
			// key= selects a kernel keyring entry instead of the CSI key.
			return nil, status.Error(codes.InvalidArgument, "cannot override CephFS kernel credentials or source")
		}
	}

	options := []string{"name=" + session.UserID, "mds_namespace=" + session.FSName}
	if preferV2 {
		options = append(options, "ms_mode=prefer-crc")
	}
	return options, nil
}

// Resolve names in the CSI pod instead of relying on a kernel DNS upcall.
// Bracket IPv6 literals so a trailing port or subpath is unambiguous.
func kernelCephFSMonitors(ctx context.Context, monitors []string) ([]string, error) {
	var endpoints []string
	for _, monitor := range uniqueStrings(monitors) {
		host, port := monitor, "6789" // CEPH_MON_PORT for the monitor-list syntax
		if strings.HasPrefix(monitor, "[") && strings.HasSuffix(monitor, "]") {
			host = monitor[1 : len(monitor)-1]
			if net.ParseIP(host) == nil {
				return nil, status.Error(codes.InvalidArgument, "invalid bracketed CephFS monitor")
			}
		} else if net.ParseIP(monitor) == nil && strings.Contains(monitor, ":") {
			var err error
			host, port, err = net.SplitHostPort(monitor)
			if err != nil || host == "" {
				return nil, status.Error(codes.InvalidArgument, "invalid CephFS monitor address")
			}
			if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
				return nil, status.Error(codes.InvalidArgument, "invalid CephFS monitor port")
			}
		}
		ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		if err != nil || len(ips) == 0 {
			return nil, status.Errorf(codes.Unavailable, "cannot resolve CephFS monitor %q", host)
		}
		for _, ip := range ips {
			endpoints = append(endpoints, net.JoinHostPort(ip.Unmap().String(), port))
		}
	}
	return uniqueStrings(endpoints), nil
}

func (ns *NodeServer) recordSharedFilesystemTestStageMount(session sharedFilesystemSession) {
	fake, ok := ns.mounter.Interface.(*mount.FakeMounter)
	if !ok {
		return
	}
	for _, mountPoint := range fake.MountPoints {
		if mountPoint.Path == session.StagingTargetPath {
			return
		}
	}
	source := session.StagingTargetPath
	fsType := "fuse.ceph-fuse"
	if session.Mounter == sharedFilesystemMounterKernel {
		fsType = "ceph"
		endpoints := session.ResolvedMonitors
		if len(endpoints) == 0 {
			endpoints = session.Monitors
		}
		source = strings.Join(endpoints, ",") + ":" + session.Subpath
	}
	fake.MountPoints = append(fake.MountPoints, mount.MountPoint{
		Device: source,
		Path:   session.StagingTargetPath,
		Type:   fsType,
		Opts:   canonicalStageOptions(session.StageMountOptions),
	})
}

func sharedCephFSKeyringDir(stagingTargetPath string) string {
	return stagingTargetPath + sharedCephFSTempDirSuffix
}

func detectStaleSharedFilesystemMount(stagingTargetPath string) error {
	entries, err := os.ReadDir(stagingTargetPath)
	if err != nil {
		return err
	}
	if len(entries) == 0 {
		return nil
	}
	return nil
}

var detectSharedFilesystemMount = detectStaleSharedFilesystemMount

func isDisconnectedSharedFilesystemError(err error) bool {
	return errors.Is(err, syscall.ENOTCONN)
}

func sharedProbeError(cause, result error) error {
	if isDisconnectedSharedFilesystemError(cause) {
		return nodeErrorReason(result, "cephfs_mount_stale")
	}
	if isSharedMountIOError(cause) {
		return nodeErrorReason(result, "cephfs_mount_io_error")
	}
	return result
}

func isSharedMountIOError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, syscall.ESTALE) || errors.Is(err, syscall.EIO) || errors.Is(err, syscall.ENODEV) || errors.Is(err, syscall.ENXIO) {
		return true
	}
	// Keep the original stat command error available to recovery callers.
	for _, suffix := range []string{": Stale file handle", ": Input/output error", ": I/O error", ": No such device", ": No such device or address"} {
		if strings.HasSuffix(strings.TrimSpace(err.Error()), suffix) {
			return true
		}
	}
	return false
}
