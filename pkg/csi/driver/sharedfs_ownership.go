package driver

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	mount "k8s.io/mount-utils"
)

type sharedFilesystemVolumeData struct {
	DriverName   string `json:"driverName"`
	VolumeHandle string `json:"volumeHandle"`
	SpecVolID    string `json:"specVolID"`
	NodeName     string `json:"nodeName"`
}

// Kubelet stores this on the host filesystem beside, never inside, the mount.
func sharedFilesystemMetadataForDriver(path, driverName string) (sharedFilesystemVolumeData, error) {
	driverName = firstNonEmpty(driverName, DefaultDriverName)
	data, err := csiVolumeMetadata(path)
	if err != nil {
		return data, err
	}
	if data.DriverName != driverName || !opennebula.IsSharedFilesystemVolumeID(data.VolumeHandle) {
		return data, fmt.Errorf("mount metadata does not identify an OpenNebula CephFS volume at %s", path)
	}
	return data, nil
}

func csiVolumeMetadata(path string) (sharedFilesystemVolumeData, error) {
	var data sharedFilesystemVolumeData
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return data, fmt.Errorf("noncanonical shared filesystem path %q", path)
	}
	parent := filepath.Dir(path)
	for part := parent; part != "/"; part = filepath.Dir(part) {
		info, err := os.Lstat(part)
		if err != nil {
			return data, err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return data, fmt.Errorf("symlink in mount path %s", path)
		}
	}
	file, err := os.OpenFile(filepath.Join(parent, "vol_data.json"), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return data, err
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > 65536 {
		return data, fmt.Errorf("invalid CSI volume metadata")
	}
	payload, err := io.ReadAll(io.LimitReader(file, 65537))
	if err != nil {
		return data, err
	}
	if err := json.Unmarshal(payload, &data); err != nil {
		return data, err
	}
	return data, nil
}

func sharedFilesystemStageVolumeIDForDriver(path, driverName string) (string, error) {
	if filepath.Base(path) != "globalmount" {
		return "", fmt.Errorf("invalid staging path %s", path)
	}
	data, err := sharedFilesystemMetadataForDriver(path, driverName)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte(data.VolumeHandle))
	parent := filepath.Base(filepath.Dir(path))
	if parent != hex.EncodeToString(sum[:]) && parent != data.VolumeHandle {
		return "", fmt.Errorf("staging directory does not match volume handle at %s", path)
	}
	return data.VolumeHandle, nil
}

func (ns *NodeServer) configuredDriverName() string {
	if ns == nil || ns.Driver == nil {
		return DefaultDriverName
	}
	return ns.Driver.driverName()
}

func (ns *NodeServer) verifySharedFilesystemTarget(volumeID, path string) error {
	return ns.verifySharedFilesystemTargetMode(volumeID, path, true)
}

func (ns *NodeServer) verifySharedFilesystemTargetMode(volumeID, path string, allowAbsent bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return ns.verifyTargetContext(ctx, volumeID, path, allowAbsent)
}

func (ns *NodeServer) verifyTargetContext(ctx context.Context, volumeID, path string, allowAbsent bool) error {
	return ns.checkSharedTarget(ctx, volumeID, path, allowAbsent, false)
}

func (ns *NodeServer) verifyRetiringTarget(ctx context.Context, id, path string) error {
	return ns.checkSharedTarget(ctx, id, path, true, true)
}

func (ns *NodeServer) checkSharedTarget(ctx context.Context, volumeID, path string, allowAbsent, retiring bool) error {
	driverName := ns.configuredDriverName()
	err := ns.verifyPodTargetMetadata(volumeID, path)
	if allowAbsent && os.IsNotExist(err) {
		// CSI unpublish is idempotent after kubelet removed the target. Missing
		// metadata never authorizes unmounting an existing mount or directory.
		_, mounted, listErr := ns.mountPointForPath(path)
		if listErr == nil && !mounted {
			if _, statErr := os.Lstat(path); os.IsNotExist(statErr) {
				return nil
			}
		}
	}
	if err != nil {
		return err
	}
	infos, err := ns.sharedFS.mountInfo()
	if err != nil {
		return err
	}
	count := 0
	for _, target := range infos {
		if target.MountPoint != path {
			continue
		}
		count++
		if count > 1 || !isCephFSMount(target) {
			return fmt.Errorf("ambiguous target mount at %s", path)
		}
		matched := false
		for _, other := range infos {
			if filepath.Base(other.MountPoint) == "globalmount" && isCephFSMount(other) {
				owner, err := sharedFilesystemStageVolumeIDForDriver(other.MountPoint, driverName)
				if err == nil && owner == volumeID {
					if matched {
						return fmt.Errorf("ambiguous staging mount")
					}
					matched = true
					if !sameSharedFilesystemMount(target, other) && !isDisconnectedSharedFilesystemError(ns.sharedFS.probe(ctx, path)) {
						return fmt.Errorf("target mount identity mismatch at %s", path)
					}
				}
			}
			if other.MountPoint == path || !sameSharedFilesystemMount(target, other) {
				continue
			}
			if filepath.Base(other.MountPoint) == "globalmount" {
				owner, err := sharedFilesystemStageVolumeIDForDriver(other.MountPoint, driverName)
				if err != nil || owner != volumeID {
					return fmt.Errorf("target mount belongs to another volume")
				}
			} else if strings.Contains(other.MountPoint, "/volumes/kubernetes.io~csi/") {
				owner, err := sharedFilesystemMetadataForDriver(other.MountPoint, driverName)
				if err != nil || owner.VolumeHandle != volumeID {
					return fmt.Errorf("target mount identity has conflicting sibling ownership")
				}
			}
		}
		if !matched && retiring {
			if err := ns.verifyOrphanBind(ctx, volumeID, target, infos); err != nil {
				return err
			}
		} else if !matched && !isDisconnectedSharedFilesystemError(ns.sharedFS.probe(ctx, path)) {
			return fmt.Errorf("target mount identity mismatch: missing stage")
		}
	}
	if count == 0 {
		return verifySharedFilesystemUnmountedLeaf(path)
	}
	return nil
}

func sameSharedFilesystemMount(a, b mount.MountInfo) bool {
	return a.Major == b.Major && a.Minor == b.Minor && a.Root == b.Root && a.FsType == b.FsType
}

func isCephFSMount(info mount.MountInfo) bool {
	return isSharedFilesystemMountType(info.FsType)
}

func isSharedFilesystemMountType(fsType string) bool {
	return fsType == "ceph" || fsType == "fuse.ceph-fuse"
}

func (ns *NodeServer) verifySharedFilesystemStage(volumeID, path string) error {
	id, err := sharedFilesystemStageVolumeIDForDriver(path, ns.configuredDriverName())
	if err != nil {
		return err
	}
	if id != volumeID {
		return fmt.Errorf("stage ownership mismatch at %s", path)
	}
	infos, err := ns.sharedFS.mountInfo()
	if err != nil {
		return err
	}
	count := 0
	for _, stage := range infos {
		if stage.MountPoint != path {
			continue
		}
		count++
		if count > 1 || !isCephFSMount(stage) {
			return fmt.Errorf("ambiguous staging mount")
		}
		for _, other := range infos {
			if other.MountPoint != path && filepath.Base(other.MountPoint) == "globalmount" && sameSharedFilesystemMount(stage, other) {
				return fmt.Errorf("stage mount identity belongs to another volume")
			}
		}
	}
	if count == 0 {
		return verifySharedFilesystemUnmountedLeaf(path)
	}
	return nil
}

func (ns *NodeServer) verifySharedFilesystemSession(ctx context.Context, session sharedFilesystemSession) error {
	return ns.verifySharedFilesystemSessionMode(ctx, session, false)
}

func (ns *NodeServer) verifySharedFilesystemSessionMode(ctx context.Context, session sharedFilesystemSession, allowAbsent bool) error {
	if err := ns.verifySharedFilesystemStage(session.VolumeID, session.StagingTargetPath); err != nil {
		return err
	}
	id, err := sharedFilesystemStageVolumeIDForDriver(session.StagingTargetPath, ns.configuredDriverName())
	if err != nil {
		return err
	}
	if id != session.VolumeID {
		return fmt.Errorf("stage ownership mismatch at %s", session.StagingTargetPath)
	}
	metadata, err := opennebula.DecodeSharedVolumeID(id)
	if err != nil {
		return err
	}
	if metadata.FSName != session.FSName || metadata.Subpath != session.Subpath {
		return fmt.Errorf("CephFS subpath does not match the volume handle")
	}
	if session.KeyringPath != sharedCephFSKeyringPath(session.StagingTargetPath) || session.SecretFilePath != sharedCephFSSecretPath(session.StagingTargetPath) {
		return fmt.Errorf("credential paths do not belong to the staging path")
	}
	infos, err := ns.sharedFS.mountInfo()
	if err != nil {
		return err
	}
	var stage *mount.MountInfo
	for i := range infos {
		if infos[i].MountPoint == session.StagingTargetPath {
			if stage != nil || !isCephFSMount(infos[i]) {
				return fmt.Errorf("ambiguous staging mount")
			}
			stage = &infos[i]
			if err := verifyStageSource(ctx, session, *stage); err != nil {
				return err
			}
		}
	}
	for _, target := range session.PublishedTargets {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := ns.verifyTargetContext(ctx, session.VolumeID, target.TargetPath, allowAbsent); err != nil {
			return err
		}
		for _, info := range infos {
			if info.MountPoint != target.TargetPath {
				continue
			}
			if !isCephFSMount(info) {
				return fmt.Errorf("non-CephFS target mount at %s", target.TargetPath)
			}
			// A stale bind may refer to the previous superblock after a partial
			// recovery. It must never belong to another volume's stage.
			for _, other := range infos {
				if other.MountPoint != session.StagingTargetPath && filepath.Base(other.MountPoint) == "globalmount" && sameSharedFilesystemMount(info, other) {
					return fmt.Errorf("target %s belongs to another staging mount", target.TargetPath)
				}
			}
			if stage == nil || !sameSharedFilesystemMount(*stage, info) {
				if err := ns.sharedFS.probe(ctx, target.TargetPath); !isDisconnectedSharedFilesystemError(err) {
					return fmt.Errorf("target mount identity mismatch at %s", target.TargetPath)
				}
			}
		}
	}
	return nil
}

func (ns *NodeServer) discoverSharedFilesystemTargets(volumeID, stagePath string) ([]sharedFilesystemPublishedTarget, error) {
	driverName := ns.configuredDriverName()
	infos, err := ns.sharedFS.mountInfo()
	if err != nil {
		return nil, err
	}
	var stage *mount.MountInfo
	for i := range infos {
		if infos[i].MountPoint == stagePath {
			stage = &infos[i]
		}
	}
	if err := ns.verifySharedFilesystemStage(volumeID, stagePath); err != nil {
		return nil, err
	}
	var targets []sharedFilesystemPublishedTarget
	for _, info := range infos {
		if info.MountPoint == stagePath || !strings.Contains(info.MountPoint, "/volumes/kubernetes.io~csi/") || !isCephFSMount(info) {
			continue
		}
		data, err := csiVolumeMetadata(info.MountPoint)
		if err != nil {
			return nil, err
		}
		if data.DriverName != "" && data.DriverName != driverName && data.VolumeHandle != "" && data.VolumeHandle != volumeID && (stage == nil || !sameSharedFilesystemMount(*stage, info)) {
			continue
		}
		if data.DriverName != driverName || !opennebula.IsSharedFilesystemVolumeID(data.VolumeHandle) {
			return nil, fmt.Errorf("mount metadata does not identify an OpenNebula CephFS volume at %s", info.MountPoint)
		}
		if data.VolumeHandle != volumeID {
			if stage != nil && sameSharedFilesystemMount(*stage, info) {
				return nil, fmt.Errorf("stage mount has a target owned by another volume")
			}
			continue
		}
		if err := ns.verifySharedFilesystemTarget(volumeID, info.MountPoint); err != nil {
			return nil, err
		}
		options := append([]string(nil), info.MountOptions...)
		for _, option := range info.SuperOptions {
			if option == "ro" {
				options = append(options, option)
			}
		}
		targets = append(targets, sharedFilesystemPublishedTarget{TargetPath: info.MountPoint, MountIdentity: sharedBindIdentity(info), MountOptions: sharedFilesystemMountOptionsFromMountPoint(mount.MountPoint{Opts: options})})
	}
	return normalizeSharedFilesystemPublishedTargets(targets), nil
}

func (ns *NodeServer) verifySharedFilesystemBind(stagePath, targetPath string) error {
	infos, err := ns.sharedFS.mountInfo()
	if err != nil {
		return err
	}
	var stages, targets []mount.MountInfo
	for _, info := range infos {
		if info.MountPoint == stagePath {
			stages = append(stages, info)
		}
		if info.MountPoint == targetPath {
			targets = append(targets, info)
		}
	}
	if len(stages) != 1 || len(targets) != 1 || !isCephFSMount(stages[0]) || !sameSharedFilesystemMount(stages[0], targets[0]) {
		return fmt.Errorf("bind mount ownership mismatch at %s", targetPath)
	}
	return nil
}

// This check is used only after mountinfo proves that the leaf is unmounted;
// its ancestors and adjacent metadata live on the trusted kubelet host path.
func verifySharedFilesystemUnmountedLeaf(path string) error {
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("unmounted leaf is not a real directory at %s", path)
	}
	return nil
}

var errSharedFilesystemTargetFlags = errors.New("target mount flags differ from request")

func (ns *NodeServer) verifySharedFilesystemTargetFlags(target sharedFilesystemPublishedTarget) error {
	infos, err := ns.sharedFS.mountInfo()
	if err != nil {
		return err
	}
	var actual *mount.MountInfo
	for i := range infos {
		if infos[i].MountPoint == target.TargetPath {
			if actual != nil {
				return fmt.Errorf("ambiguous target mount")
			}
			actual = &infos[i]
		}
	}
	if actual == nil {
		return fmt.Errorf("target mount is missing at %s", target.TargetPath)
	}
	// util-linux may perform bind and flag application as separate syscalls.
	// Last requested flag wins, matching mount's option semantics.
	requested := make(map[string]bool)
	for _, option := range target.MountOptions {
		switch option {
		case "ro", "nosuid", "nodev", "noexec":
			requested[option] = true
		case "rw":
			requested["ro"] = false
		case "suid":
			requested["nosuid"] = false
		case "dev":
			requested["nodev"] = false
		case "exec":
			requested["noexec"] = false
		}
	}
	present := make(map[string]bool)
	for _, option := range actual.MountOptions {
		present[option] = true
	}
	for _, option := range actual.SuperOptions {
		if option == "ro" {
			present["ro"] = true
		}
	}
	for flag, want := range requested {
		if present[flag] != want {
			return fmt.Errorf("%w: %s at %s", errSharedFilesystemTargetFlags, flag, target.TargetPath)
		}
	}
	return nil
}

func verifyStageSource(ctx context.Context, session sharedFilesystemSession, stage mount.MountInfo) error {
	if !isCephFSMount(stage) || sharedFilesystemMounterFromMountType(stage.FsType) != session.Mounter {
		return fmt.Errorf("CephFS stage mounter mismatch")
	}
	if stage.FsType != "ceph" {
		return nil
	}
	mismatch := errors.New("kernel CephFS stage source mismatch")
	for _, o := range stage.SuperOptions {
		k, v, _ := strings.Cut(o, "=")
		if (k == "mds_namespace" && v != session.FSName) || (k == "name" && v != session.UserID) {
			return mismatch
		}
	}
	if prefix, subpath, ok := strings.Cut(stage.Source, "=/"); ok {
		user, fs, ok := strings.Cut(prefix, "@")
		if len(session.PendingMonitors) > 0 || !ok || user != session.UserID || !strings.HasSuffix(fs, "."+session.FSName) || "/"+subpath != session.Subpath {
			return mismatch
		}
		return nil
	}
	_, subpath, ok := strings.Cut(stage.Source, ":/")
	if !ok || "/"+subpath != session.Subpath {
		return mismatch
	}
	observed := parseMonitorsFromKernelMountDevice(stage.Source)
	if len(observed) == 0 {
		return mismatch
	}
	// Pending endpoints are persisted only after the previous stage is gone.
	// Verify that exact direct-mount source before promoting them.
	if len(session.PendingMonitors) > 0 {
		session.ResolvedMonitors = session.PendingMonitors
	}
	if len(session.ResolvedMonitors) > 0 {
		if !sameMonitorSet(observed, session.ResolvedMonitors) {
			return mismatch
		}
		return nil
	}
	if sameMonitorSet(observed, session.Monitors) {
		return nil
	}
	expected, err := kernelCephFSMonitors(ctx, session.Monitors)
	if err != nil || !sameMonitorSet(expected, observed) {
		return mismatch
	}
	return nil
}

func sameMonitorSet(a, b []string) bool {
	canonical := func(in []string) []string {
		values := slices.Clone(in)
		slices.Sort(values)
		return slices.Compact(values)
	}
	return slices.Equal(canonical(a), canonical(b))
}

func (ns *NodeServer) verifyPodTargetMetadata(id, path string) error {
	data, err := sharedFilesystemMetadataForDriver(path, ns.configuredDriverName())
	if err != nil {
		return err
	}
	if filepath.Base(path) != "mount" || filepath.Base(filepath.Dir(filepath.Dir(path))) != "kubernetes.io~csi" || podUIDFromKubeletPath(path) == "" {
		return fmt.Errorf("invalid CSI pod target %s", path)
	}
	if data.VolumeHandle != id || data.SpecVolID != filepath.Base(filepath.Dir(path)) || (data.NodeName != "" && data.NodeName != ns.Driver.nodeID) {
		return fmt.Errorf("volume ownership mismatch at %s", path)
	}
	return nil
}

func sharedBindIdentity(mp mount.MountInfo) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%d:%d %q %q %q", mp.Major, mp.Minor, mp.Root, mp.Source, mp.FsType))))
}

func (ns *NodeServer) verifyOrphanBind(ctx context.Context, id string, target mount.MountInfo, infos []mount.MountInfo) error {
	mismatch := fmt.Errorf("target mount identity mismatch: missing stage")
	s, ok, err := ns.sharedFilesystemRecovery.store.Load(id)
	if err != nil || !ok || s.VolumeID != id {
		return mismatch
	}
	meta, err := opennebula.DecodeSharedVolumeID(id)
	if err != nil || meta.FSName != s.FSName || meta.Subpath != s.Subpath || verifyStageSource(ctx, s, target) != nil {
		return mismatch
	}
	if !slices.ContainsFunc(s.PublishedTargets, func(t sharedFilesystemPublishedTarget) bool {
		return t.TargetPath == target.MountPoint && (t.MountIdentity == sharedBindIdentity(target) || (t.MountIdentity == "" && target.FsType == "ceph" && target.Root == "/"))
	}) {
		return mismatch
	}
	for _, other := range infos {
		if other.MountPoint == s.StagingTargetPath {
			return mismatch
		}
		if other.MountPoint == target.MountPoint || other.Major != target.Major || other.Minor != target.Minor {
			continue
		}
		if !sameSharedFilesystemMount(other, target) || ns.verifyPodTargetMetadata(id, other.MountPoint) != nil {
			return mismatch
		}
	}
	return nil
}
