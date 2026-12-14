package driver

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
	mount "k8s.io/mount-utils"
)

func syncSharedFilesystemDirectory(path string) error {
	dir, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	return dir.Sync()
}

func ensurePrivateSessionDirectory(path string) error {
	if err := os.MkdirAll(path, 0700); err != nil {
		return err
	}
	dir, err := openPrivateDirectory(path, false)
	if err != nil {
		return err
	}
	return dir.Close()
}

// Session stores may be hostPath mounts. Credential directories must be
// ordinary, private siblings of the stage, including before chmod.
func openPrivateDirectory(path string, credentials bool) (*os.File, error) {
	if credentials {
		if err := checkLocalDiskDirectory(filepath.Dir(path)); err != nil {
			return nil, err
		}
	}
	dir, err := os.OpenFile(path, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	valid := false
	defer func() {
		if !valid {
			_ = dir.Close()
		}
	}()
	info, err := dir.Stat()
	if err != nil {
		return nil, err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	mode := info.Mode() &^ os.ModeSetgid
	if !ok || int(stat.Uid) != os.Geteuid() || (mode != os.ModeDir|0700 && (credentials || mode != os.ModeDir|0755)) {
		return nil, fmt.Errorf("unsafe private directory")
	}
	if credentials && runtime.GOOS == "linux" {
		infos, err := mount.ParseMountInfo("/proc/self/mountinfo")
		if err != nil {
			return nil, err
		}
		for _, mp := range infos {
			if mp.MountPoint == path || strings.HasPrefix(mp.MountPoint, path+"/") {
				return nil, fmt.Errorf("mounted credential path")
			}
		}
	}
	current, err := os.Lstat(path)
	if err != nil || !os.SameFile(info, current) {
		return nil, fmt.Errorf("private directory changed")
	}
	if info.Mode() != os.ModeDir|0700 {
		if err := dir.Chmod(0700); err != nil {
			return nil, err
		}
	}
	valid = true
	return dir, nil
}

type sessionWriter func(string, []byte) error

func (write sessionWriter) save(target string, payload []byte) error {
	if write != nil {
		return write(target, payload)
	}
	return durableSharedFilesystemWrite(target, payload)
}

// Callers serialize writes per store or per staging path. Only reclaim
// regular siblings for this exact target. Never follow an abandoned link.
func durableSharedFilesystemWrite(target string, payload []byte) error {
	parent := filepath.Dir(target)
	dir, err := openPrivateDirectory(parent, strings.HasSuffix(parent, sharedCephFSTempDirSuffix))
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	dfd := int(dir.Fd())
	base := filepath.Base(target)
	prefix := base + ".tmp"
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return err
	}
	for _, name := range names {
		if name != prefix && !strings.HasPrefix(name, prefix+"-") {
			continue
		}
		var st unix.Stat_t
		if unix.Fstatat(dfd, name, &st, unix.AT_SYMLINK_NOFOLLOW) == nil && st.Mode&unix.S_IFMT == unix.S_IFREG {
			_ = unix.Unlinkat(dfd, name, 0)
		}
	}
	tmp := prefix + "-" + rand.Text()
	fd, err := unix.Openat(dfd, tmp, unix.O_CREAT|unix.O_EXCL|unix.O_WRONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0600)
	if err != nil {
		return err
	}
	file := os.NewFile(uintptr(fd), tmp)
	defer func() { _ = unix.Unlinkat(dfd, tmp, 0) }()
	if _, err := file.Write(payload); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := unix.Renameat(dfd, tmp, dfd, base); err != nil {
		return err
	}
	return dir.Sync()
}

// Persist the kubelet's cleanup direction before touching mounts. Tombstones
// survive session reconstruction and failed session writes; only a subsequent
// explicit NodePublish may clear them.
func (s *sharedFilesystemSessionStore) unpublishIntentPath(volumeID, target string) string {
	volume := sha256.Sum256([]byte(volumeID))
	sum := sha256.Sum256([]byte(target))
	return filepath.Join(s.root, hex.EncodeToString(volume[:])+"-"+hex.EncodeToString(sum[:])+".unpublish")
}

func (s *sharedFilesystemSessionStore) setUnpublishIntent(volumeID, target string, unpublish bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	path := s.unpublishIntentPath(volumeID, target)
	if !unpublish {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
		return syncSharedFilesystemDirectory(s.root)
	}
	if err := ensurePrivateSessionDirectory(s.root); err != nil {
		return err
	}
	return s.write.save(path, []byte("unpublish\n"))
}

func (s *sharedFilesystemSessionStore) isUnpublished(volumeID, target string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := os.Lstat(s.unpublishIntentPath(volumeID, target))
	if os.IsNotExist(err) {
		return false, nil
	}
	return err == nil, err
}

func (s *sharedFilesystemSessionStore) hasExactUnpublishIntent(volumeID, target string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	path := s.unpublishIntentPath(volumeID, target)
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() != int64(len("unpublish\n")) {
		return false
	}
	payload, err := os.ReadFile(path)
	return err == nil && string(payload) == "unpublish\n"
}

func (s *sharedFilesystemSessionStore) hasCompleteUnpublishHistory(session sharedFilesystemSession) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	known := make(map[string]struct{}, len(session.UnpublishedTargets))
	for _, target := range session.UnpublishedTargets {
		name := filepath.Base(s.unpublishIntentPath(session.VolumeID, target.TargetPath))
		if _, ok := known[name]; ok {
			return false
		}
		known[name] = struct{}{}
	}
	entries, err := os.ReadDir(s.root)
	if err != nil {
		return false
	}
	prefix := strings.TrimSuffix(filepath.Base(s.pathForVolume(session.VolumeID)), ".json") + "-"
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), prefix) && strings.HasSuffix(entry.Name(), ".unpublish") {
			if _, ok := known[entry.Name()]; !ok {
				return false
			}
		}
	}
	return true
}

func (ns *NodeServer) replaySharedFilesystemUnpublish(ctx context.Context, session *sharedFilesystemSession) (bool, error) {
	var active []sharedFilesystemPublishedTarget
	for _, target := range session.PublishedTargets {
		removed, err := ns.sharedFilesystemRecovery.store.isUnpublished(session.VolumeID, target.TargetPath)
		if err != nil {
			return false, err
		}
		if !removed {
			active = append(active, target)
			continue
		}
		if err := ns.verifyRetiringTarget(ctx, session.VolumeID, target.TargetPath); err != nil {
			return false, err
		}
		// Replay may start an unmount process, including during startup seed.
		// Its caller must retain the volume lock until that child exits.
		if _, ok := ctx.Value(sharedFilesystemFenceKey{}).(*sharedFilesystemFence); !ok {
			return false, fmt.Errorf("cannot replay CephFS unpublish without a volume fence")
		}
		if err := ns.cleanupSharedFilesystemPath(ctx, target.TargetPath); err != nil {
			return false, err
		}
		if err := session.rememberUnpublishedTarget(target); err != nil {
			return false, err
		}
	}
	if len(active) == len(session.PublishedTargets) {
		return false, nil
	}
	session.PublishedTargets = active
	return true, nil
}

func (ns *NodeServer) pruneSharedFilesystemUnpublishedTargets(ctx context.Context, session *sharedFilesystemSession) error {
	changed, err := ns.replaySharedFilesystemUnpublish(ctx, session)
	if err != nil || !changed {
		return err
	}
	return ns.recordSharedFilesystemSession(*session)
}

func (ns *NodeServer) confirmSharedFilesystemRecovery(ctx context.Context, session sharedFilesystemSession) error {
	health, err := ns.evaluateSharedFilesystemSession(ctx, session)
	if err != nil {
		return err
	}
	if health.RecoverStage || len(health.TargetsToRebind) != 0 {
		return fmt.Errorf("CephFS recovery did not establish healthy stage and targets")
	}
	if err := ns.verifySharedFilesystemSession(ctx, session); err != nil {
		return err
	}
	infos, err := ns.sharedFS.mountInfo()
	if err != nil {
		return err
	}
	for i, t := range session.PublishedTargets {
		mp, err := localDiskMountAt(infos, t.TargetPath)
		if err != nil || mp == nil {
			return fmt.Errorf("missing recovered target")
		}
		session.PublishedTargets[i].MountIdentity = sharedBindIdentity(*mp)
	}
	return ns.recordSharedFilesystemSession(session)
}

func (ns *NodeServer) finishSharedFilesystemUnstage(ctx context.Context, session sharedFilesystemSession) error {
	if err := ns.pruneSharedFilesystemUnpublishedTargets(ctx, &session); err != nil {
		return err
	}
	if len(session.PublishedTargets) != 0 {
		return fmt.Errorf("volume still has published targets; unpublish them before unstaging")
	}
	if err := ns.verifySharedFilesystemStage(session.VolumeID, session.StagingTargetPath); err != nil {
		return err
	}
	// Check actual mount references too, including targets missing from the store.
	infos, err := ns.sharedFS.mountInfo()
	if err != nil {
		return err
	}
	for _, stage := range infos {
		if stage.MountPoint != session.StagingTargetPath {
			continue
		}
		for _, other := range infos {
			if other.MountPoint != stage.MountPoint && sameSharedFilesystemMount(stage, other) {
				return fmt.Errorf("stage still has a mounted reference at %s", other.MountPoint)
			}
		}
	}
	if err := ns.cleanupSharedFilesystemPath(ctx, session.StagingTargetPath); err != nil {
		return err
	}
	setTeardownPhase(ctx, "credentials")
	if err := ns.cleanupSharedFilesystemCredentials(ctx, session.StagingTargetPath); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	setTeardownPhase(ctx, "delete")
	return ns.deleteSharedFilesystemSession(session.VolumeID)
}

func (ns *NodeServer) cleanupSharedFilesystemCredentials(ctx context.Context, stage string) error {
	dir := sharedCephFSKeyringDir(stage)
	_, err := os.Lstat(dir)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	infos, err := ns.sharedFS.mountInfo()
	if err != nil {
		return err
	}
	for _, mount := range infos {
		if mount.MountPoint == dir || strings.HasPrefix(mount.MountPoint, dir+"/") {
			return fmt.Errorf("credentials directory contains a mount")
		}
	}
	private, err := openPrivateDirectory(dir, true)
	if err != nil {
		return err
	}
	defer func() { _ = private.Close() }()
	names := []string{sharedCephFSKeyringFile, sharedCephFSSecretFile, sharedCephFSConfFile}
	entries, err := private.ReadDir(-1)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		for _, base := range names[:3] {
			if strings.HasPrefix(entry.Name(), base+".tmp-") || entry.Name() == base+".tmp" {
				names = append(names, entry.Name())
			}
		}
	}
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return err
		}
		path := filepath.Join(dir, name)
		info, err := os.Lstat(path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("refusing to remove nonregular credential file")
		}
		if err := unix.Unlinkat(int(private.Fd()), name, 0); err != nil {
			return err
		}
	}
	return ns.sharedFS.rmdir(ctx, dir)
}
