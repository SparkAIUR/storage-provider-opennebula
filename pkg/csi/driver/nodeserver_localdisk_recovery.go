package driver

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/telemetry"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	mount "k8s.io/mount-utils"
	utilexec "k8s.io/utils/exec"
)

const (
	defaultLocalDiskSessionDir = "/var/lib/kubelet/plugins/csi.opennebula.io/localdisk-sessions"
)

var localDiskSessionRootPath = defaultLocalDiskSessionDir

type localDiskPublishedTarget struct {
	TargetPath   string   `json:"targetPath"`
	MountOptions []string `json:"mountOptions,omitempty"`
}

type localDiskSession struct {
	PendingTargets         []localDiskPublishedTarget `json:"pendingTargets,omitempty"`
	VolumeID               string                     `json:"volumeID"`
	VolumeName             string                     `json:"volumeName,omitempty"`
	StagingTargetPath      string                     `json:"stagingTargetPath"`
	DevicePath             string                     `json:"devicePath,omitempty"`
	DeviceSerial           string                     `json:"deviceSerial,omitempty"`
	OpenNebulaImageID      string                     `json:"opennebulaImageID,omitempty"`
	FSType                 string                     `json:"fsType,omitempty"`
	Identity               *LocalDiskIdentity         `json:"identity,omitempty"`
	StageMountOptions      []string                   `json:"stageMountOptions,omitempty"`
	PVCNamespace           string                     `json:"pvcNamespace,omitempty"`
	PVCName                string                     `json:"pvcName,omitempty"`
	PVName                 string                     `json:"pvName,omitempty"`
	PublishedTargets       []localDiskPublishedTarget `json:"publishedTargets,omitempty"`
	LastRecoveredAt        *time.Time                 `json:"lastRecoveredAt,omitempty"`
	LastRecoveryError      string                     `json:"lastRecoveryError,omitempty"`
	RecoveryAttempts       int                        `json:"recoveryAttempts,omitempty"`
	LastRecoveryMethod     string                     `json:"lastRecoveryMethod,omitempty"`
	LastRecoveryToken      string                     `json:"lastRecoveryToken,omitempty"`
	ConfirmationState      string                     `json:"confirmationState,omitempty"`
	ConfirmationDeadline   *time.Time                 `json:"confirmationDeadline,omitempty"`
	ExpectedTarget         string                     `json:"expectedTarget,omitempty"`
	ExpectedSerial         string                     `json:"expectedSerial,omitempty"`
	AttachmentState        string                     `json:"attachmentState,omitempty"`
	MetadataAttachedToNode bool                       `json:"metadataAttachedToNode,omitempty"`
	MetadataTarget         string                     `json:"metadataTarget,omitempty"`
	RecoveryMode           string                     `json:"recoveryMode,omitempty"`
	RecoveryTicket         string                     `json:"recoveryTicket,omitempty"`
	RecoveryAdoptedDevice  bool                       `json:"recoveryAdoptedDevice,omitempty"`
}

type localDiskMountHealth struct {
	Healthy     bool
	Stale       bool
	Reason      string
	MountSource string
	Message     string
}

type localDiskSessionStore struct {
	write sessionWriter
	root  string
	mu    sync.Mutex
}

func newLocalDiskSessionStore(root string) *localDiskSessionStore {
	root = strings.TrimSpace(root)
	if root == "" {
		root = defaultLocalDiskSessionDir
	}
	return &localDiskSessionStore{root: root}
}

func (s *localDiskSessionStore) Save(session localDiskSession) error {
	if strings.TrimSpace(session.VolumeID) == "" {
		return fmt.Errorf("local disk session is missing volume ID")
	}
	session.StageMountOptions = uniqueStrings(session.StageMountOptions)
	session.PublishedTargets = normalizeLocalDiskPublishedTargets(session.PublishedTargets)
	normalizeLocalDiskIdentity(session.Identity)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ensurePrivateSessionDirectory(s.root); err != nil {
		return err
	}
	payload, err := json.MarshalIndent(session, "", "  ")
	if err != nil {
		return err
	}
	targetPath := s.pathForVolume(session.VolumeID)
	return s.write.save(targetPath, payload)
}

func (s *localDiskSessionStore) Load(volumeID string) (localDiskSession, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	payload, err := os.ReadFile(s.pathForVolume(volumeID))
	if err != nil {
		if os.IsNotExist(err) {
			return localDiskSession{}, false, nil
		}
		return localDiskSession{}, false, err
	}
	var session localDiskSession
	if err := json.Unmarshal(payload, &session); err != nil {
		return localDiskSession{}, false, err
	}
	session.StageMountOptions = uniqueStrings(session.StageMountOptions)
	session.PublishedTargets = normalizeLocalDiskPublishedTargets(session.PublishedTargets)
	normalizeLocalDiskIdentity(session.Identity)
	return session, true, nil
}

func (s *localDiskSessionStore) Delete(volumeID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := os.Remove(s.pathForVolume(volumeID)); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func (s *localDiskSessionStore) List() ([]localDiskSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entries, err := os.ReadDir(s.root)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	sessions := make([]localDiskSession, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		payload, err := os.ReadFile(filepath.Join(s.root, entry.Name()))
		if err != nil {
			continue
		}
		var session localDiskSession
		if err := json.Unmarshal(payload, &session); err != nil {
			continue
		}
		session.StageMountOptions = uniqueStrings(session.StageMountOptions)
		session.PublishedTargets = normalizeLocalDiskPublishedTargets(session.PublishedTargets)
		normalizeLocalDiskIdentity(session.Identity)
		sessions = append(sessions, session)
	}
	return sessions, nil
}

func (s *localDiskSessionStore) pathForVolume(volumeID string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(volumeID)))
	return filepath.Join(s.root, hex.EncodeToString(sum[:])+".json")
}

func (ns *NodeServer) recordLocalDiskSession(session localDiskSession) {
	if ns == nil || ns.localDiskSessions == nil {
		return
	}
	if err := ns.localDiskSessions.Save(session); err != nil {
		klog.ErrorS(err, "Failed to persist local disk session", "volumeID", session.VolumeID)
	}
}

func localDiskReaderOnly(capability *csi.VolumeCapability) bool {
	mode := capability.GetAccessMode().GetMode()
	return mode == csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY || mode == csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY
}

// Access is monotonic: neither an explicit rw nor a later comma-separated
// option can relax a read-only request, capability, or staging mount.
func localDiskOptions(flags []string, readOnly, bind bool) []string {
	var options []string
	if bind {
		options = append(options, "bind")
	}
	for _, flag := range flags {
		for _, option := range splitCSV(flag) {
			switch option {
			case "ro":
				readOnly = true
			case "rw", "bind":
			default:
				options = append(options, option)
			}
		}
	}
	access := "rw"
	if readOnly {
		access = "ro"
	}
	return append(uniqueStrings(options), access)
}

func verifyLocalDiskAccess(mp mount.MountInfo, options []string) error {
	ro, rw := slices.Contains(mp.MountOptions, "ro"), slices.Contains(mp.MountOptions, "rw")
	if ro == rw || ro != slices.Contains(options, "ro") || (rw && slices.Contains(mp.SuperOptions, "ro")) {
		return fmt.Errorf("unexpected or ambiguous mount access at %s", mp.MountPoint)
	}
	for _, option := range options {
		switch option {
		case "nodev", "nosuid", "noexec", "noatime", "nodiratime":
			if !slices.Contains(mp.MountOptions, option) {
				return fmt.Errorf("missing %s at %s", option, mp.MountPoint)
			}
		}
	}
	return nil
}

func localDiskMountAt(infos []mount.MountInfo, path string) (*mount.MountInfo, error) {
	var result *mount.MountInfo
	for i, mp := range infos {
		if mp.MountPoint != path {
			continue
		}
		if result != nil || mp.Source == "" {
			return nil, fmt.Errorf("ambiguous mount at %s", path)
		}
		result = &infos[i]
	}
	return result, nil
}

func localDiskBackingDevice(mounter mount.Interface, device string) (nodeExpandDeviceID, error) {
	id, err := nodeExpandBackingIdentity(device)
	if err != nil {
		return nodeExpandDeviceID{}, err
	}
	// Only the in-memory mounter uses regular files as disk images.
	_, fake := mounter.(interface{ GetLog() []mount.FakeAction })
	if id.kind != unix.S_IFBLK && (!fake || id.kind != unix.S_IFREG) {
		return nodeExpandDeviceID{}, fmt.Errorf("not a block device: %s", device)
	}
	return id, nil
}

// Verify all sources, roots and per-mount flags from a single mountinfo
// snapshot. The bool reports presence of the requested leaf (stage or bind).
func (ns *NodeServer) verifyLocalDiskMounts(ctx context.Context, volumeID, stage, target, fsType string, expected nodeExpandDeviceID, stageOptions, targetOptions []string) (bool, error) {
	infos, err := ns.localMountInfo()
	if err != nil {
		return false, err
	}
	staged, err := localDiskMountAt(infos, stage)
	if err != nil {
		return false, err
	}
	if staged == nil {
		if target != "" {
			return false, fmt.Errorf("stage %s is not mounted", stage)
		}
		return false, nil
	}
	if staged.FsType != fsType || (fsType != "btrfs" && staged.Root != "/") {
		return false, fmt.Errorf("unexpected filesystem or root at %s", stage)
	}
	if err := verifyLocalDiskAccess(*staged, stageOptions); err != nil {
		return false, err
	}
	mounts := []mount.MountInfo{*staged}
	if target != "" {
		published, err := localDiskMountAt(infos, target)
		if err != nil {
			return false, err
		}
		if published != nil {
			if !sameSharedFilesystemMount(*staged, *published) {
				return false, fmt.Errorf("bind mount does not match stage at %s", target)
			}
			if err := verifyLocalDiskAccess(*published, targetOptions); err != nil {
				return false, err
			}
			mounts = append(mounts, *published)
		}
	}
	points := make([]mount.MountPoint, 0, len(mounts))
	for _, mp := range mounts {
		point := mount.MountPoint{Path: mp.MountPoint, Device: mp.Source, Type: mp.FsType}
		if expected.kind == unix.S_IFREG {
			point.Type = ""
		}
		points = append(points, point)
		if _, err := nodeVolumePathStat(point.Path); err != nil {
			return false, err
		}
		health, err := ns.evaluateLocalDiskMount(volumeID, point)
		if err != nil {
			return false, err
		}
		if !health.Healthy {
			return false, fmt.Errorf("unhealthy local disk mount at %s: %s", mp.MountPoint, health.Message)
		}
	}
	leaf := mounts[len(mounts)-1].MountPoint
	other := ""
	if leaf != stage {
		other = stage
	}
	_, binding, err := mountedDeviceFromPoints(ctx, leaf, other, points)
	if err != nil {
		return false, err
	}
	if binding.backing != expected {
		return false, fmt.Errorf("mount at %s does not belong to the expected disk", leaf)
	}
	if expected.kind == unix.S_IFBLK && (int(unix.Major(binding.filesystemDevice)) != staged.Major || int(unix.Minor(binding.filesystemDevice)) != staged.Minor) {
		return false, fmt.Errorf("kernel device differs from mountinfo at %s", stage)
	}
	return target == "" || leaf == target, nil
}

func validLocalDiskStagePath(volumeID, path, driver string) bool {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || strings.TrimSpace(volumeID) == "" {
		return false
	}
	parent := filepath.Dir(path)
	// Block staging is a directory named after the PV, never a mounted disk.
	if strings.HasSuffix(parent, "/plugins/kubernetes.io/csi/volumeDevices/staging") {
		return true
	}
	key := filepath.Base(parent)
	digest := sha256.Sum256([]byte(volumeID))
	return filepath.Base(path) == "globalmount" && (key == hex.EncodeToString(digest[:]) || key == volumeID) &&
		strings.HasSuffix(filepath.Dir(parent), "/plugins/kubernetes.io/csi/"+driver)
}

var localDiskMountReader = func(_ mount.Interface) func() ([]mount.MountInfo, error) {
	return func() ([]mount.MountInfo, error) { return mount.ParseMountInfo("/proc/self/mountinfo") }
}

// Operator reprobe uses the recorded session rather than an RPC-supplied path.
func cleanupLocalDiskStagePath(volumeID, stage string, mounter mount.Interface, sessions *localDiskSessionStore) error {
	if mounter == nil {
		mounter = mount.New("")
	}
	ns := &NodeServer{mounter: mount.NewSafeFormatAndMount(mounter, utilexec.New()), localDiskSessions: sessions, localMountInfo: localDiskMountReader(mounter)}
	return ns.cleanupLocalDiskStage(context.Background(), volumeID, stage)
}

func checkLocalDiskDirectory(stage string) error {
	if !filepath.IsAbs(stage) || filepath.Clean(stage) != stage || stage == "/" {
		return fmt.Errorf("invalid local disk directory %q", stage)
	}
	// Walk from the root so a dangling parent symlink cannot look absent.
	current := "/"
	for _, part := range strings.Split(strings.TrimPrefix(stage, "/"), "/") {
		current = filepath.Join(current, part)
		// macOS temp directories use the system /var and /tmp aliases.
		if runtime.GOOS == "darwin" && (current == "/var" || current == "/tmp") {
			if destination, err := os.Readlink(current); err == nil && destination == "private"+current {
				continue
			}
		}
		info, err := os.Lstat(current)
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("not a directory or symlink in stage path %s", current)
		}
	}
	return nil
}

func (ns *NodeServer) cleanupLocalDiskStage(ctx context.Context, volumeID, stage string) error {
	if strings.TrimSpace(volumeID) == "" || !filepath.IsAbs(stage) || filepath.Clean(stage) != stage || stage == "/" {
		return fmt.Errorf("invalid staging path")
	}
	session, exists, err := ns.loadLocalDiskSession(volumeID)
	if err != nil {
		return err
	}
	if exists && (session.VolumeID != volumeID || session.StagingTargetPath != stage) {
		return fmt.Errorf("staging session mismatch")
	}
	// Older operator-managed sessions can name a stage or stage-* directory.
	leaf := filepath.Base(stage)
	if !validLocalDiskStagePath(volumeID, stage, ns.configuredDriverName()) && (!exists || (leaf != "stage" && !strings.HasPrefix(leaf, "stage-"))) {
		return fmt.Errorf("invalid local disk stage %s", stage)
	}
	inspect := func() (*mount.MountInfo, error) {
		infos, err := ns.localMountInfo()
		if err != nil {
			return nil, err
		}
		for _, mp := range infos {
			if strings.HasPrefix(mp.MountPoint, stage+"/") {
				return nil, fmt.Errorf("nested mount beneath %s", stage)
			}
		}
		return localDiskMountAt(infos, stage)
	}
	mp, err := inspect()
	if err != nil {
		return err
	}
	if err := checkLocalDiskDirectory(stage); err != nil && (mp != nil || !os.IsNotExist(err)) {
		return err
	}
	if mp != nil {
		if !exists || leaf != "globalmount" || session.DevicePath == "" || session.FSType == "" {
			return fmt.Errorf("cannot prove mounted stage ownership")
		}
		expected, err := localDiskBackingDevice(ns.mounter.Interface, session.DevicePath)
		if err != nil {
			return err
		}
		mounted, err := ns.verifyLocalDiskMounts(ctx, volumeID, stage, "", session.FSType, expected, localDiskOptions(session.StageMountOptions, false, false), nil)
		if err != nil {
			return err
		}
		if !mounted {
			return fmt.Errorf("mount changed before unstage")
		}
		if err := ns.mounter.Unmount(stage); err != nil {
			return err
		}
		if remaining, err := inspect(); err != nil {
			return err
		} else if remaining != nil {
			return fmt.Errorf("mount remains at %s", stage)
		}
	}
	if err := checkLocalDiskDirectory(stage); err == nil {
		if err := os.Remove(stage); err != nil && !os.IsNotExist(err) {
			return err
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	if exists {
		return ns.localDiskSessions.Delete(volumeID)
	}
	return nil
}

func (ns *NodeServer) recordLocalDiskStageSession(ctx context.Context, req *csi.NodeStageVolumeRequest, devicePath, fsType string, mountOptions []string, identity *LocalDiskIdentity, report *LocalDeviceMissingReport) error {
	if req == nil || ns.localDiskSessions == nil {
		return fmt.Errorf("missing stage request or local disk session store")
	}
	publishContext := req.GetPublishContext()
	session := localDiskSession{
		VolumeID:          req.GetVolumeId(),
		VolumeName:        firstNonEmpty(strings.TrimSpace(publishContext["volumeName"]), req.GetVolumeId()),
		StagingTargetPath: req.GetStagingTargetPath(),
		DevicePath:        devicePath,
		DeviceSerial:      strings.TrimSpace(publishContext[publishContextDeviceSerial]),
		OpenNebulaImageID: strings.TrimSpace(publishContext[publishContextOpenNebulaImageID]),
		FSType:            fsType,
		Identity:          identity,
		StageMountOptions: append([]string(nil), mountOptions...),
		PVCNamespace:      strings.TrimSpace(publishContext[paramPVCNamespace]),
		PVCName:           strings.TrimSpace(publishContext[paramPVCName]),
		PVName:            strings.TrimSpace(publishContext[paramPVName]),
		RecoveryMode:      strings.TrimSpace(publishContext[publishContextRecoveryMode]),
		RecoveryTicket:    strings.TrimSpace(publishContext[publishContextRecoveryTicket]),
	}
	session.RecoveryAdoptedDevice = strings.EqualFold(strings.TrimSpace(publishContext[publishContextRecoveryAdoptedDevice]), "true")
	if existing, exists, err := ns.loadLocalDiskSession(session.VolumeID); err != nil {
		return err
	} else if exists {
		session.PublishedTargets = existing.PublishedTargets
		session.PendingTargets = existing.PendingTargets
	}
	if report == nil {
		if current, ok := ns.currentLocalDeviceReport(context.Background(), session.VolumeID); ok {
			report = &current
		}
	}
	if report != nil {
		session.RecoveryAttempts = report.RecoveryAttempts
		session.LastRecoveredAt = report.LastRecoveryAt
		session.LastRecoveryError = strings.TrimSpace(report.LastRecoveryError)
		session.LastRecoveryMethod = strings.TrimSpace(report.RecoveryMethod)
		session.LastRecoveryToken = strings.TrimSpace(report.RecoveryToken)
		session.ConfirmationState = strings.TrimSpace(report.ConfirmationState)
		session.ConfirmationDeadline = report.ConfirmationDeadline
		session.ExpectedTarget = firstNonEmpty(strings.TrimSpace(report.ExpectedTarget), strings.TrimSpace(session.VolumeName))
		session.ExpectedSerial = firstNonEmpty(strings.TrimSpace(report.DeviceSerial), strings.TrimSpace(session.DeviceSerial))
		session.AttachmentState = firstNonEmpty(strings.TrimSpace(report.AttachmentState), localDeviceAttachmentStateRuntimeConfirmedByNode)
		session.MetadataAttachedToNode = report.MetadataAttachedToNode
		session.MetadataTarget = strings.TrimSpace(report.MetadataTarget)
	} else {
		session.ExpectedTarget = strings.TrimSpace(session.VolumeName)
		session.ExpectedSerial = strings.TrimSpace(session.DeviceSerial)
	}
	if err := ns.localDiskSessions.Save(session); err != nil {
		return err
	}
	ns.recordSuccessfulLocalVolumeStage(ctx, session.VolumeID, publishContext, identity)
	return nil
}

func (ns *NodeServer) beginLocalPublish(session localDiskSession, target string, options []string) error {
	session.PendingTargets = normalizeLocalDiskPublishedTargets(append(session.PendingTargets, localDiskPublishedTarget{TargetPath: target, MountOptions: options}))
	return ns.localDiskSessions.Save(session)
}

func (ns *NodeServer) updateLocalDiskPublishedTarget(session localDiskSession, targetPath string, options []string) error {
	session.PendingTargets = slices.DeleteFunc(session.PendingTargets, func(t localDiskPublishedTarget) bool { return t.TargetPath == targetPath })
	// Save normalizes duplicates by path, retaining the latest options.
	session.PublishedTargets = append(session.PublishedTargets, localDiskPublishedTarget{TargetPath: targetPath, MountOptions: options})
	return ns.localDiskSessions.Save(session)
}

func (ns *NodeServer) removeLocalDiskPublishedTarget(volumeID, targetPath string) error {
	session, exists, err := ns.loadLocalDiskSession(volumeID)
	if err != nil || !exists {
		return err
	}
	filtered := make([]localDiskPublishedTarget, 0, len(session.PublishedTargets))
	for _, target := range session.PublishedTargets {
		if target.TargetPath == targetPath {
			continue
		}
		filtered = append(filtered, target)
	}
	session.PublishedTargets = filtered
	session.PendingTargets = slices.DeleteFunc(session.PendingTargets, func(t localDiskPublishedTarget) bool { return t.TargetPath == targetPath })
	return ns.localDiskSessions.Save(session)
}

func (ns *NodeServer) evaluateLocalDiskPath(volumeID, path string) (localDiskMountHealth, error) {
	if strings.TrimSpace(path) == "" {
		return localDiskMountHealth{}, fmt.Errorf("path is required")
	}
	if _, err := nodeVolumePathStat(path); err != nil {
		if isStaleLocalDiskPathError(err) {
			return localDiskMountHealth{Stale: true, Reason: "path_stale", Message: err.Error()}, nil
		}
		return localDiskMountHealth{}, err
	}
	mountPoint, ok, err := ns.mountPointForPath(path)
	if err != nil {
		return localDiskMountHealth{}, err
	}
	if !ok {
		return localDiskMountHealth{Healthy: true, Reason: "not_mountpoint"}, nil
	}
	return ns.evaluateLocalDiskMount(volumeID, mountPoint)
}

func (ns *NodeServer) evaluateLocalDiskMount(volumeID string, mountPoint mount.MountPoint) (localDiskMountHealth, error) {
	health := localDiskMountHealth{Healthy: true, Reason: "mounted", MountSource: mountPoint.Device}
	if mountPoint.Device == "" {
		return localDiskMountHealth{Stale: true, Reason: "missing_mount_source", Message: "mount point has no source device"}, nil
	}
	if filepath.IsAbs(mountPoint.Device) {
		if _, err := nodeVolumePathStat(mountPoint.Device); err != nil {
			if os.IsNotExist(err) || isStaleLocalDiskPathError(err) {
				return localDiskMountHealth{Stale: true, Reason: "source_missing", MountSource: mountPoint.Device, Message: err.Error()}, nil
			}
			return localDiskMountHealth{}, err
		}
		if session, exists, loadErr := ns.loadLocalDiskSession(volumeID); loadErr != nil {
			return localDiskMountHealth{}, loadErr
		} else if exists {
			if session.DeviceSerial != "" && !deviceMatchesSerial(mountPoint.Device, session.DeviceSerial) {
				return localDiskMountHealth{Stale: true, Reason: "serial_mismatch", MountSource: mountPoint.Device, Message: "mount source serial does not match expected volume serial"}, nil
			}
			if session.Identity != nil {
				observed := ns.observeLocalDiskIdentity(mountPoint.Device, session.FSType, nil)
				if matched, reason := localDiskIdentityMatches(session.Identity, observed); !matched {
					return localDiskMountHealth{Stale: true, Reason: "wrong_device_reuse", MountSource: mountPoint.Device, Message: reason}, nil
				}
			}
		}
		duplicatePath, err := ns.duplicateLocalDiskMount(volumeID, mountPoint.Device)
		if err != nil {
			return localDiskMountHealth{}, err
		}
		if duplicatePath != "" {
			return localDiskMountHealth{Stale: true, Reason: "duplicate_device_mount", MountSource: mountPoint.Device, Message: fmt.Sprintf("mount source %s is already tracked by another local disk session at %s", mountPoint.Device, duplicatePath)}, nil
		}
	}
	return health, nil
}

func (ns *NodeServer) duplicateLocalDiskMount(volumeID, devicePath string) (string, error) {
	if ns == nil || ns.localDiskSessions == nil || strings.TrimSpace(devicePath) == "" {
		return "", nil
	}
	sessions, err := ns.localDiskSessions.List()
	if err != nil {
		return "", err
	}
	current := normalizedRecoveryDeviceName(devicePath)
	for _, session := range sessions {
		if strings.TrimSpace(session.VolumeID) == strings.TrimSpace(volumeID) {
			continue
		}
		other := normalizedRecoveryDeviceName(firstNonEmpty(
			strings.TrimSpace(session.DevicePath),
			localDiskObservedMountSourceIdentity(session.Identity),
			localDiskObservedByIDPath(session.Identity),
		))
		if other == "" || other != current {
			continue
		}
		return firstNonEmpty(strings.TrimSpace(session.StagingTargetPath), strings.TrimSpace(session.VolumeID)), nil
	}
	return "", nil
}

func (ns *NodeServer) handleStaleLocalDiskPath(volumeID, volumePath string, cause error) error {
	return ns.staleDiskStats(context.Background(), volumeID, volumePath, cause, ns.observeLocalStats(volumeID, volumePath))
}

type localStatsObservation struct {
	session     localDiskSession
	leaf, stage mount.MountInfo
}

func (ns *NodeServer) observeLocalStats(id, path string) *localStatsObservation {
	s, ok, err := ns.loadLocalDiskSession(id)
	if err != nil || !ok || s.VolumeID != id || s.FSType == "" || (path != s.StagingTargetPath && !slices.ContainsFunc(s.PublishedTargets, func(t localDiskPublishedTarget) bool { return t.TargetPath == path })) {
		return nil
	}
	infos, err := ns.localMountInfo()
	if err != nil {
		return nil
	}
	leaf, err := localDiskMountAt(infos, path)
	if err != nil || leaf == nil {
		return nil
	}
	stage, err := localDiskMountAt(infos, s.StagingTargetPath)
	if err != nil || stage == nil {
		return nil
	}
	return &localStatsObservation{s, *leaf, *stage}
}

func (ns *NodeServer) staleDiskStats(ctx context.Context, volumeID, volumePath string, cause error, observed *localStatsObservation) (result error) {
	defer func() { result = nodeErrorReason(result, "local_disk_stale") }()
	ns.recordLocalVolumeHealth("stale_mount_detected", "observed")
	release, lockErr := ns.tryLockLocalDiskOperation(volumeID)
	if lockErr != nil {
		return lockErr
	}
	defer release()

	session, exists, err := ns.loadLocalDiskSession(volumeID)
	if err != nil || !exists {
		if err != nil {
			klog.ErrorS(err, "Failed to load local disk session for stale path", "volumeID", volumeID)
		}
		return status.Errorf(codes.FailedPrecondition, "stale local disk mount detected at %s: %v; restage the volume to recover", volumePath, cause)
	}
	if observed == nil || !reflect.DeepEqual(observed, ns.observeLocalStats(volumeID, volumePath)) || ns.verifyLocalOwnership(session, volumePath, session.DevicePath, false) != nil {
		return status.Error(codes.FailedPrecondition, "stale local disk mount detected without stable ownership")
	}
	ns.recordLocalDiskPVCWarning(session, eventReasonLocalVolumeStaleMount, fmt.Sprintf("stale local disk mount detected at %s: %v", volumePath, cause))
	if !ns.localRWOStaleMountRecoveryEnabled() {
		return status.Errorf(codes.FailedPrecondition, "stale local disk mount detected at %s: %v; local RWO stale mount recovery is disabled", volumePath, cause)
	}
	if err := ns.recoverLocalDiskSessionLocked(ctx, session, "volume_stats"); err != nil {
		ns.recordLocalDiskPVCWarning(session, eventReasonLocalVolumeRecoveryFailed, err.Error())
		return status.Errorf(codes.FailedPrecondition, "stale local disk mount detected at %s and recovery failed: %v", volumePath, err)
	}
	return status.Errorf(codes.FailedPrecondition, "stale local disk mount detected at %s; recovery completed and kubelet should retry stats", volumePath)
}

func (ns *NodeServer) recoverLocalDiskSession(ctx context.Context, session localDiskSession, reason string) error {
	release, lockErr := ns.tryLockLocalDiskOperation(session.VolumeID)
	if lockErr != nil {
		return lockErr
	}
	defer release()
	return ns.recoverLocalDiskSessionLocked(ctx, session, reason)
}

func (ns *NodeServer) recoverLocalDiskSessionLocked(ctx context.Context, session localDiskSession, reason string) error {
	if len(session.PendingTargets) > 0 {
		return fmt.Errorf("local publish awaiting reconciliation")
	}
	if session.FSType == "" {
		return fmt.Errorf("filesystem recovery requires a recorded filesystem type")
	}
	if !ns.localRWOStaleMountRecoveryEnabled() {
		return fmt.Errorf("local RWO stale mount recovery is disabled")
	}
	if !ns.localRWOActivePodRecoveryEnabled() {
		for _, target := range session.PublishedTargets {
			if podUID := podUIDFromKubeletPath(target.TargetPath); podUID != "" {
				exists, known := ns.podUIDExistsKnown(ctx, podUID)
				if !known {
					return fmt.Errorf("active-pod local RWO recovery could not confirm pod liveness for target %s", target.TargetPath)
				}
				if exists {
					return fmt.Errorf("active-pod local RWO recovery is disabled for target %s", target.TargetPath)
				}
			}
		}
	}
	maxAttempts := ns.localRWORecoveryMaxAttempts()
	if maxAttempts > 0 && session.RecoveryAttempts >= maxAttempts {
		return fmt.Errorf("local RWO recovery attempts exhausted for volume %s", session.VolumeID)
	}
	if session.LastRecoveredAt != nil && session.LastRecoveryError != "" {
		if wait := ns.localRWORecoveryBackoff() - time.Since(*session.LastRecoveredAt); wait > 0 {
			return fmt.Errorf("local RWO recovery for volume %s is backing off for %s after prior failure", session.VolumeID, wait.Round(time.Second))
		}
	}
	ns.recordLocalVolumeHealth("recovery", "attempted")
	ns.recordLocalDiskPVCEvent(session, eventReasonLocalVolumeRecoveryAttempted, fmt.Sprintf("attempting local RWO stale mount recovery for volume %s: %s", session.VolumeID, reason))

	devicePath, err := ns.resolveLocalDiskRecoveryDevice(ctx, session)
	if err != nil {
		return ns.recordLocalDiskRecoveryFailure(session, err)
	}
	if err := ns.verifyLocalOwnership(session, session.StagingTargetPath, devicePath, true); err != nil {
		return ns.recordLocalDiskRecoveryFailure(session, err)
	}
	for _, t := range session.PublishedTargets {
		if err := ns.verifyLocalOwnership(session, t.TargetPath, devicePath, true); err != nil {
			return ns.recordLocalDiskRecoveryFailure(session, err)
		}
	}
	// Cancellation is safe only before the first unmount. Complete this
	// synchronous transaction under the volume lock once teardown begins.
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, target := range session.PublishedTargets {
		if err := mount.CleanupMountPoint(target.TargetPath, ns.mounter.Interface, true); err != nil {
			return ns.recordLocalDiskRecoveryFailure(session, fmt.Errorf("failed to cleanup stale target %s: %w", target.TargetPath, err))
		}
	}
	if err := mount.CleanupMountPoint(session.StagingTargetPath, ns.mounter.Interface, true); err != nil {
		return ns.recordLocalDiskRecoveryFailure(session, fmt.Errorf("failed to cleanup stale stage %s: %w", session.StagingTargetPath, err))
	}
	if err := os.MkdirAll(session.StagingTargetPath, 0o775); err != nil {
		return ns.recordLocalDiskRecoveryFailure(session, err)
	}
	fsType := strings.TrimSpace(session.FSType)
	session.StageMountOptions = localDiskOptions(session.StageMountOptions, false, false)
	if err := ns.mounter.FormatAndMount(devicePath, session.StagingTargetPath, fsType, session.StageMountOptions); err != nil {
		return ns.recordLocalDiskRecoveryFailure(session, fmt.Errorf("failed to remount recovered device %s at %s: %w", devicePath, session.StagingTargetPath, err))
	}
	for i, target := range session.PublishedTargets {
		if err := os.MkdirAll(target.TargetPath, 0o750); err != nil {
			return ns.recordLocalDiskRecoveryFailure(session, fmt.Errorf("failed to recreate target %s: %w", target.TargetPath, err))
		}
		options := localDiskOptions(target.MountOptions, slices.Contains(session.StageMountOptions, "ro"), true)
		session.PublishedTargets[i].MountOptions = options
		if err := ns.mounter.Mount(session.StagingTargetPath, target.TargetPath, fsType, options); err != nil {
			return ns.recordLocalDiskRecoveryFailure(session, fmt.Errorf("failed to rebind recovered stage to %s: %w", target.TargetPath, err))
		}
	}
	now := time.Now().UTC()
	session.DevicePath = devicePath
	session.LastRecoveredAt = &now
	session.LastRecoveryError = ""
	session.RecoveryAttempts++
	if err := ns.localDiskSessions.Save(session); err != nil {
		return err
	}
	ns.recordLocalVolumeHealth("recovery", "succeeded")
	ns.recordLocalDiskPVCEvent(session, eventReasonLocalVolumeRecoverySucceeded, fmt.Sprintf("recovered stale local RWO mount for volume %s using %s", session.VolumeID, devicePath))
	return nil
}

func (ns *NodeServer) resolveLocalDiskRecoveryDevice(ctx context.Context, session localDiskSession) (string, error) {
	publishContext := map[string]string{}
	if session.DeviceSerial != "" {
		publishContext[publishContextDeviceSerial] = session.DeviceSerial
	}
	if session.OpenNebulaImageID != "" {
		publishContext[publishContextOpenNebulaImageID] = session.OpenNebulaImageID
	}
	volumeName := session.VolumeName
	if volumeName == "" {
		volumeName = session.DevicePath
	}
	timeout := ns.deviceDiscoveryTimeout(publishContext)
	devicePath, _, err := ns.deviceResolver.Resolve(ctx, session.VolumeID, volumeName, publishContext, timeout)
	if err != nil {
		return "", err
	}
	if session.DeviceSerial != "" && !deviceMatchesSerial(devicePath, session.DeviceSerial) {
		return "", fmt.Errorf("resolved device %s does not match expected serial %s", devicePath, session.DeviceSerial)
	}
	if ok, reason, observed := ns.verifyRecoveredDeviceIdentity(session, devicePath); !ok {
		ns.recordWrongDeviceIdentityRepairState(ctx, session, observed)
		ns.recordWrongDeviceIdentityReport(ctx, session, observed, errors.New(reason))
		return "", fmt.Errorf("resolved device identity for volume %s could not be proven during same-node recovery: %s", session.VolumeID, reason)
	}
	return devicePath, nil
}

func (ns *NodeServer) observeLocalDiskIdentity(devicePath, fsType string, publishContext map[string]string) *LocalDiskIdentity {
	identity := &LocalDiskIdentity{
		Version:              stateObjectVersion,
		ObservedAt:           time.Now().UTC(),
		AssertedByController: assertedLocalDiskControllerIdentity(publishContext),
	}
	if block := ns.observeLocalDiskBlockIdentity(devicePath); block != nil {
		if identity.ObservedFromDevice == nil {
			identity.ObservedFromDevice = &LocalDiskObservedIdentity{}
		}
		identity.ObservedFromDevice.Block = block
	}
	if filesystem := ns.observeLocalDiskFilesystemIdentity(devicePath, fsType); filesystem != nil {
		if identity.ObservedFromDevice == nil {
			identity.ObservedFromDevice = &LocalDiskObservedIdentity{}
		}
		identity.ObservedFromDevice.Filesystem = filesystem
	}
	normalizeLocalDiskIdentity(identity)
	return identity
}

func (ns *NodeServer) verifyRecoveredDeviceIdentity(session localDiskSession, devicePath string) (bool, string, *LocalDiskIdentity) {
	if session.Identity == nil {
		return true, "", nil
	}
	observed := ns.observeLocalDiskIdentity(devicePath, session.FSType, nil)
	ok, reason := localDiskIdentityMatches(session.Identity, observed)
	return ok, reason, observed
}

func localDiskIdentityMatches(expected, observed *LocalDiskIdentity) (bool, string) {
	if expected == nil {
		return true, ""
	}
	if observed == nil {
		return false, "observed identity missing"
	}
	normalizeLocalDiskIdentity(expected)
	normalizeLocalDiskIdentity(observed)

	expectedFSUUID := localDiskObservedFilesystemUUID(expected)
	expectedPartUUID := localDiskObservedPartitionUUID(expected)
	expectedFSType := localDiskObservedFilesystemType(expected)
	expectedSerial := localDiskObservedDeviceSerial(expected)
	expectedByID := localDiskObservedByIDPath(expected)

	observedFSUUID := localDiskObservedFilesystemUUID(observed)
	observedPartUUID := localDiskObservedPartitionUUID(observed)
	observedFSType := localDiskObservedFilesystemType(observed)
	observedSerial := localDiskObservedDeviceSerial(observed)
	observedByID := localDiskObservedByIDPath(observed)

	expectedHasFilesystemEvidence := expectedFSUUID != "" || expectedPartUUID != ""
	expectedHasBlockEvidence := expectedSerial != "" || expectedByID != ""
	if !expectedHasFilesystemEvidence && !expectedHasBlockEvidence {
		return false, "expected identity lacks independently observed filesystem or block-device evidence"
	}

	filesystemMatched := false
	if expectedFSUUID != "" && observedFSUUID != "" && !strings.EqualFold(expectedFSUUID, observedFSUUID) {
		return false, fmt.Sprintf("filesystem UUID mismatch expected=%s observed=%s", expectedFSUUID, observedFSUUID)
	}
	if expectedPartUUID != "" && observedPartUUID != "" && !strings.EqualFold(expectedPartUUID, observedPartUUID) {
		return false, fmt.Sprintf("partition UUID mismatch expected=%s observed=%s", expectedPartUUID, observedPartUUID)
	}
	if expectedFSType != "" && observedFSType != "" && !strings.EqualFold(expectedFSType, observedFSType) {
		return false, fmt.Sprintf("filesystem type mismatch expected=%s observed=%s", expectedFSType, observedFSType)
	}
	if expectedFSUUID != "" && observedFSUUID != "" && strings.EqualFold(expectedFSUUID, observedFSUUID) {
		filesystemMatched = true
	}
	if expectedPartUUID != "" && observedPartUUID != "" && strings.EqualFold(expectedPartUUID, observedPartUUID) {
		filesystemMatched = true
	}

	blockMatched := false
	if expectedSerial != "" && observedSerial != "" && !strings.EqualFold(expectedSerial, observedSerial) {
		return false, fmt.Sprintf("device serial mismatch expected=%s observed=%s", expectedSerial, observedSerial)
	}
	if expectedByID != "" && observedByID != "" && !sameObservedByIDPath(expectedByID, observedByID) {
		if expectedSerial != "" && observedSerial != "" && strings.EqualFold(expectedSerial, observedSerial) && isVirtioSCSIBusMigrationByID(expectedByID, observedByID) {
			blockMatched = true
		} else {
			return false, fmt.Sprintf("by-id path mismatch expected=%s observed=%s", expectedByID, observedByID)
		}
	}
	if expectedSerial != "" && observedSerial != "" && strings.EqualFold(expectedSerial, observedSerial) {
		blockMatched = true
	}
	if expectedByID != "" && observedByID != "" && sameObservedByIDPath(expectedByID, observedByID) {
		blockMatched = true
	}

	if !filesystemMatched && !blockMatched {
		return false, "observed identity lacks matching independently observed filesystem or block-device evidence"
	}
	return true, ""
}

func assertedLocalDiskControllerIdentity(publishContext map[string]string) *LocalDiskControllerAssertion {
	if len(publishContext) == 0 {
		return nil
	}
	asserted := &LocalDiskControllerAssertion{
		DeviceSerial:      strings.TrimSpace(publishContext[publishContextDeviceSerial]),
		OpenNebulaImageID: strings.TrimSpace(publishContext[publishContextOpenNebulaImageID]),
		DiskTarget:        strings.TrimSpace(publishContext["volumeName"]),
	}
	if asserted.DeviceSerial == "" && asserted.OpenNebulaImageID == "" && asserted.DiskTarget == "" {
		return nil
	}
	return asserted
}

func (ns *NodeServer) observeLocalDiskBlockIdentity(devicePath string) *LocalDiskObservedBlockIdentity {
	devicePath = strings.TrimSpace(devicePath)
	if devicePath == "" {
		return nil
	}
	block := &LocalDiskObservedBlockIdentity{
		DevicePath:          devicePath,
		MountSourceIdentity: devicePath,
	}
	if serial := observedDeviceSerial(ns, devicePath); serial != "" {
		block.DeviceSerial = serial
	}
	if byIDPath, ok := observedByIDPathForSerial(devicePath, block.DeviceSerial); ok {
		block.ByIDPath = byIDPath
	}
	if block.DevicePath == "" && block.ByIDPath == "" && block.DeviceSerial == "" && block.MountSourceIdentity == "" {
		return nil
	}
	return block
}

func (ns *NodeServer) observeLocalDiskFilesystemIdentity(devicePath, fsType string) *LocalDiskObservedFilesystemIdentity {
	devicePath = strings.TrimSpace(devicePath)
	identity := &LocalDiskObservedFilesystemIdentity{
		FilesystemType: strings.TrimSpace(fsType),
	}
	if ns != nil && ns.mounter != nil && ns.mounter.Exec != nil && devicePath != "" {
		if output, err := ns.mounter.Exec.Command("blkid", "-o", "export", devicePath).CombinedOutput(); err == nil {
			for _, line := range strings.Split(string(output), "\n") {
				key, value, ok := strings.Cut(strings.TrimSpace(line), "=")
				if !ok {
					continue
				}
				switch strings.TrimSpace(key) {
				case "UUID":
					identity.FilesystemUUID = strings.TrimSpace(value)
				case "TYPE":
					if identity.FilesystemType == "" {
						identity.FilesystemType = strings.TrimSpace(value)
					}
				case "PARTUUID":
					identity.PartitionUUID = strings.TrimSpace(value)
				}
			}
		}
	}
	if identity.FilesystemUUID == "" && identity.FilesystemType == "" && identity.PartitionUUID == "" {
		return nil
	}
	return identity
}

func observedByIDPathForSerial(devicePath, serial string) (string, bool) {
	devicePath = strings.TrimSpace(devicePath)
	if devicePath == "" {
		return "", false
	}
	resolvedDevice, err := nodeEvalSymlinks(devicePath)
	if err != nil {
		resolvedDevice = devicePath
	}
	candidates, err := nodeByIDGlob(filepath.Join(defaultDiskPath, "disk", "by-id", "*"))
	if err != nil {
		return "", false
	}
	sort.Strings(candidates)
	serial = strings.ToLower(strings.TrimSpace(serial))
	firstMatch := ""
	for _, candidate := range candidates {
		resolvedCandidate, err := nodeEvalSymlinks(candidate)
		if err != nil {
			continue
		}
		if resolvedCandidate == resolvedDevice {
			if firstMatch == "" {
				firstMatch = candidate
			}
			if serial != "" && strings.Contains(strings.ToLower(filepath.Base(candidate)), serial) {
				return candidate, true
			}
		}
	}
	if firstMatch != "" {
		return firstMatch, true
	}
	return "", false
}

func observedDeviceSerial(ns *NodeServer, devicePath string) string {
	serial, err := currentDeviceSerial(devicePath)
	if err != nil {
		return ""
	}
	return serial
}

func isVirtioSCSIBusMigrationByID(expected, observed string) bool {
	expBase := strings.ToLower(filepath.Base(strings.TrimSpace(expected)))
	obsBase := strings.ToLower(filepath.Base(strings.TrimSpace(observed)))
	return (strings.HasPrefix(expBase, "virtio-") && strings.HasPrefix(obsBase, "scsi-")) ||
		(strings.HasPrefix(expBase, "scsi-") && strings.HasPrefix(obsBase, "virtio-"))
}

func sameObservedByIDPath(expected, observed string) bool {
	expected = strings.TrimSpace(expected)
	observed = strings.TrimSpace(observed)
	if expected == "" || observed == "" {
		return false
	}
	return strings.EqualFold(filepath.Base(expected), filepath.Base(observed))
}

func (ns *NodeServer) recordLocalDiskRecoveryFailure(session localDiskSession, err error) error {
	session.RecoveryAttempts++
	session.LastRecoveryError = err.Error()
	now := time.Now().UTC()
	session.LastRecoveredAt = &now
	if persistErr := ns.localDiskSessions.Save(session); persistErr != nil {
		err = errors.Join(err, persistErr)
	}
	ns.recordLocalVolumeHealth("recovery", "failed")
	if !errors.Is(err, context.Canceled) {
		nodeID := ""
		if ns != nil && ns.Driver != nil {
			nodeID = ns.Driver.nodeID
		}
		telemetry.CaptureError(context.Background(), "node", "localdisk_recovery", err, map[string]string{
			"volume_id": session.VolumeID,
			"node_id":   nodeID,
		})
	}
	return err
}

func (ns *NodeServer) loadLocalDiskSession(volumeID string) (localDiskSession, bool, error) {
	if ns == nil || ns.localDiskSessions == nil {
		return localDiskSession{}, false, nil
	}
	return ns.localDiskSessions.Load(volumeID)
}

func (ns *NodeServer) localRWOStaleMountRecoveryEnabled() bool {
	return ns != nil && ns.Driver != nil && ns.Driver.featureGates.LocalRWOStaleMountRecovery
}

func (ns *NodeServer) localRWOActivePodRecoveryEnabled() bool {
	if ns == nil || ns.Driver == nil {
		return false
	}
	enabled, ok := ns.Driver.PluginConfig.GetBool(config.LocalRWOStaleMountActivePodRecoveryVar)
	return ok && enabled
}

func (ns *NodeServer) localRWORecoveryMaxAttempts() int {
	if ns == nil || ns.Driver == nil {
		return 3
	}
	attempts, ok := ns.Driver.PluginConfig.GetInt(config.LocalRWOStaleMountMaxAttemptsVar)
	if !ok || attempts <= 0 {
		return 3
	}
	return attempts
}

func (ns *NodeServer) localRWORecoveryBackoff() time.Duration {
	if ns == nil || ns.Driver == nil {
		return 10 * time.Second
	}
	seconds, ok := ns.Driver.PluginConfig.GetInt(config.LocalRWOStaleMountBackoffSecondsVar)
	if !ok || seconds <= 0 {
		seconds = 10
	}
	return time.Duration(seconds) * time.Second
}

func (ns *NodeServer) recordLocalVolumeHealth(operation, outcome string) {
	if ns != nil && ns.Driver != nil && ns.Driver.metrics != nil {
		ns.Driver.metrics.RecordLocalVolumeHealth(operation, outcome)
	}
}

func (ns *NodeServer) recordLocalDiskPVCEvent(session localDiskSession, reason, message string) {
	if session.PVCNamespace == "" || session.PVCName == "" {
		return
	}
	if ns != nil && ns.Driver != nil && ns.Driver.kubeRuntime != nil {
		ns.Driver.kubeRuntime.EmitPVCEvent(context.Background(), session.PVCNamespace, session.PVCName, reason, message)
	}
}

func (ns *NodeServer) recordLocalDiskPVCWarning(session localDiskSession, reason, message string) {
	if session.PVCNamespace == "" || session.PVCName == "" {
		return
	}
	if ns != nil && ns.Driver != nil && ns.Driver.kubeRuntime != nil {
		ns.Driver.kubeRuntime.EmitWarningEventOnPVC(context.Background(), session.PVCNamespace, session.PVCName, reason, message)
	}
}

func (ns *NodeServer) podUIDExistsKnown(ctx context.Context, uid string) (bool, bool) {
	if ns == nil || ns.Driver == nil || ns.Driver.kubeRuntime == nil {
		return false, false
	}
	exists, err := ns.Driver.kubeRuntime.PodUIDExistsOnNode(ctx, ns.Driver.nodeID, uid)
	if err != nil {
		klog.V(2).InfoS("Failed to confirm pod UID liveness", "podUID", uid, "err", err)
		return false, false
	}
	return exists, true
}

func (ns *NodeServer) mountPointForPath(path string) (mount.MountPoint, bool, error) {
	mountPoints, err := ns.mounter.List()
	if err != nil {
		return mount.MountPoint{}, false, err
	}
	for _, mountPoint := range mountPoints {
		if mountPoint.Path == path {
			return mountPoint, true, nil
		}
	}
	return mount.MountPoint{}, false, nil
}

func isStaleLocalDiskPathError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, unix.ESTALE) || errors.Is(err, unix.EIO) || errors.Is(err, unix.ENODEV) || errors.Is(err, unix.ENXIO) {
		return true
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "input/output error") ||
		strings.Contains(lower, "no such device") ||
		strings.Contains(lower, "transport endpoint is not connected")
}

func podUIDFromKubeletPath(path string) string {
	parts := strings.Split(filepath.Clean(path), string(os.PathSeparator))
	for i := 0; i+1 < len(parts); i++ {
		if parts[i] == "pods" {
			return parts[i+1]
		}
	}
	return ""
}

func normalizeLocalDiskPublishedTargets(targets []localDiskPublishedTarget) []localDiskPublishedTarget {
	seen := map[string]localDiskPublishedTarget{}
	order := make([]string, 0, len(targets))
	for _, target := range targets {
		target.TargetPath = strings.TrimSpace(target.TargetPath)
		if target.TargetPath == "" {
			continue
		}
		target.MountOptions = uniqueStrings(target.MountOptions)
		if _, ok := seen[target.TargetPath]; !ok {
			order = append(order, target.TargetPath)
		}
		seen[target.TargetPath] = target
	}
	normalized := make([]localDiskPublishedTarget, 0, len(order))
	for _, key := range order {
		normalized = append(normalized, seen[key])
	}
	return normalized
}

// Cleanup must be possible even when stat on the filesystem returns EIO.
// Use mountinfo and the backing device, never filesystem health, as authority.
func (ns *NodeServer) verifyLocalOwnership(session localDiskSession, path, device string, allowAbsent bool) error {
	infos, err := ns.localMountInfo()
	if err != nil {
		return err
	}
	return ns.verifyLocalOwnershipFromMountInfo(session, path, device, allowAbsent, infos)
}

func (ns *NodeServer) verifyLocalOwnershipFromMountInfo(session localDiskSession, path, device string, allowAbsent bool, infos []mount.MountInfo) error {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || path == "/" {
		return fmt.Errorf("unsafe local path")
	}
	if err := checkLocalDiskDirectory(filepath.Dir(path)); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("unsafe local target parent: %w", err)
	}
	for _, mp := range infos {
		if strings.HasPrefix(mp.MountPoint, path+"/") {
			return fmt.Errorf("nested local mount")
		}
	}
	leaf, err := localDiskMountAt(infos, path)
	if err != nil {
		return err
	}
	if leaf == nil {
		if info, err := os.Lstat(path); err == nil && info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("unsafe local target symlink")
		}
		if allowAbsent {
			return nil
		}
		return fmt.Errorf("local disk mount missing")
	}
	mismatch := fmt.Errorf("local mount ownership mismatch")
	if device == "" || session.VolumeID == "" {
		return mismatch
	}
	if path != session.StagingTargetPath && !slices.ContainsFunc(session.PublishedTargets, func(t localDiskPublishedTarget) bool { return t.TargetPath == path }) {
		return mismatch
	}
	if session.FSType == "" {
		var src, dst unix.Stat_t
		if nodeDeviceStat(device, &src) != nil || nodeDeviceStat(path, &dst) != nil || src.Mode&unix.S_IFMT != unix.S_IFBLK || dst.Mode&unix.S_IFMT != unix.S_IFBLK || src.Rdev != dst.Rdev {
			return mismatch
		}
		return nil
	}
	stage, err := localDiskMountAt(infos, session.StagingTargetPath)
	if err != nil || stage == nil || !sameSharedFilesystemMount(*stage, *leaf) || stage.FsType != session.FSType || (stage.Root != "/" && stage.FsType != "btrfs") {
		return mismatch
	}
	expected, err := localDiskBackingDevice(ns.mounter.Interface, device)
	if err != nil {
		return err
	}
	for _, source := range []string{stage.Source, leaf.Source} {
		actual, err := localDiskBackingDevice(ns.mounter.Interface, source)
		if err != nil || actual != expected {
			return mismatch
		}
	}
	if expected.kind == unix.S_IFBLK && stage.FsType != "btrfs" && (int(unix.Major(expected.device)) != stage.Major || int(unix.Minor(expected.device)) != stage.Minor) {
		return mismatch
	}
	return nil
}

// Kubelet keeps block metadata in <pv>/data beside dev, outside the
// per-pod publish tree. Derive all paths from the same canonical root.
func blockKubeletPaths(path string, stats bool) (root, pv, publish string, ok bool) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return
	}
	uid := filepath.Base(path)
	parent := filepath.Dir(path)
	grand := filepath.Dir(parent)
	root = filepath.Dir(grand)
	if !strings.HasSuffix(root, "/plugins/kubernetes.io/csi/volumeDevices") {
		return
	}
	pv = filepath.Base(parent)
	if stats {
		if pv != "dev" {
			return
		}
		pv = filepath.Base(grand)
	} else if filepath.Base(grand) != "publish" {
		return
	}
	publish = filepath.Join(root, "publish", pv, uid)
	return root, pv, publish, true
}

func (ns *NodeServer) localMetadataMatches(id, pv, path string) bool {
	data, err := csiVolumeMetadata(path)
	return err == nil && data.DriverName == ns.configuredDriverName() && data.VolumeHandle == id && data.SpecVolID == pv && (data.NodeName == "" || data.NodeName == ns.Driver.nodeID)
}

// Reconcile only for unpublish. A pending target is never active for
// stats or automatic rebinding. The normal ownership check still proves
// the mounted device independently of kubelet metadata.
func (ns *NodeServer) reconcileLocalTarget(ctx context.Context, s localDiskSession, id, path string) localDiskSession {
	has := func(t localDiskPublishedTarget) bool { return t.TargetPath == path }
	if slices.ContainsFunc(s.PublishedTargets, has) {
		return s
	}
	if slices.ContainsFunc(s.PendingTargets, has) {
		s.PublishedTargets = append(s.PublishedTargets, localDiskPublishedTarget{TargetPath: path})
		return s
	}
	if s.FSType != "" {
		pv := filepath.Base(filepath.Dir(path))
		uid := podUIDFromKubeletPath(path)
		if uid == "" || !strings.HasSuffix(path, "/pods/"+uid+"/volumes/kubernetes.io~csi/"+pv+"/mount") || (s.PVName != "" && s.PVName != pv) || !ns.localMetadataMatches(id, pv, path) {
			return s
		}
	} else {
		root, pv, _, ok := blockKubeletPaths(path, false)
		if !ok || (s.PVName != "" && s.PVName != pv) || (s.StagingTargetPath != "" && s.StagingTargetPath != filepath.Join(root, "staging", pv)) || !ns.localMetadataMatches(id, pv, filepath.Join(root, pv, "data", "device")) {
			return s
		}
		if s.VolumeID == "" {
			// Never infer the expected device from the mount being retired.
			s.DevicePath = ns.legacyBlockDevice(ctx, id, pv)
			if s.DevicePath == "" {
				return s
			}
			s.VolumeID = id
		}
	}
	s.PublishedTargets = append(s.PublishedTargets, localDiskPublishedTarget{TargetPath: path})
	return s
}

func (ns *NodeServer) legacyBlockDevice(ctx context.Context, id, pv string) string {
	rt := ns.Driver.kubeRuntime
	if rt != nil && rt.enabled && rt.client != nil {
		record, err := rt.client.CoreV1().PersistentVolumes().Get(ctx, pv, metav1.GetOptions{})
		if err != nil || record.Spec.CSI == nil || record.Spec.CSI.Driver != ns.configuredDriverName() || record.Spec.CSI.VolumeHandle != id {
			return ""
		}
		attrs := record.Spec.CSI.VolumeAttributes
		serial := attrs[publishContextDeviceSerial]
		if image := attrs[publishContextOpenNebulaImageID]; image != "" {
			n, err := strconv.Atoi(image)
			if err != nil || n < 0 {
				return ""
			}
			expected := fmt.Sprintf("onecsi-%d", n)
			if serial != "" && !strings.EqualFold(serial, expected) {
				return ""
			}
			serial = expected
		}
		if serial != "" {
			if resolved, ok := ns.deviceResolver.resolveByID(serial); ok {
				return resolved.DevicePath
			}
			return ""
		}
	}
	// Legacy handles may themselves be the configured device basename.
	if filepath.IsLocal(id) && filepath.Base(id) == id && id != "." {
		return ns.getDeviceName(id)
	}
	return ""
}

func (ns *NodeServer) verifyBlockStatsAlias(s localDiskSession, path string) error {
	mismatch := fmt.Errorf("unverified block stats alias")
	root, pv, publish, ok := blockKubeletPaths(path, true)
	if !ok || s.FSType != "" || s.StagingTargetPath != filepath.Join(root, "staging", pv) || (s.PVName != "" && pv != s.PVName) || !slices.ContainsFunc(s.PublishedTargets, func(t localDiskPublishedTarget) bool { return t.TargetPath == publish }) {
		return mismatch
	}
	if err := ns.verifyLocalOwnership(s, publish, s.DevicePath, false); err != nil {
		return err
	}
	s.PublishedTargets = append(s.PublishedTargets, localDiskPublishedTarget{TargetPath: path})
	if err := ns.verifyLocalOwnership(s, path, s.DevicePath, false); err != nil {
		return err
	}
	var alias, recorded unix.Stat_t
	if nodeDeviceStat(path, &alias) != nil || nodeDeviceStat(publish, &recorded) != nil || alias.Mode&unix.S_IFMT != unix.S_IFBLK || recorded.Mode&unix.S_IFMT != unix.S_IFBLK || alias.Rdev != recorded.Rdev {
		return mismatch
	}
	return nil
}
