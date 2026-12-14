package driver

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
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
	dir, err := os.OpenFile(path, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	// Upgrade existing session stores created as 0755.
	return dir.Chmod(0700)
}

func durableSharedFilesystemWrite(tmp, target string, payload []byte) error {
	dir := filepath.Dir(target)
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if info.Mode() != os.ModeDir|0700 || filepath.Dir(tmp) != dir {
		return fmt.Errorf("invalid private directory")
	}
	if strings.HasSuffix(dir, sharedCephFSTempDirSuffix) {
		tmp += "-" + rand.Text()
	}
	file, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp) }()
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
	if err := os.Rename(tmp, target); err != nil {
		return err
	}
	return syncSharedFilesystemDirectory(filepath.Dir(target))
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
	return durableSharedFilesystemWrite(path+".tmp", path, []byte("unpublish\n"))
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
		if err := ns.verifyTargetContext(ctx, session.VolumeID, target.TargetPath, true); err != nil {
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
	return ns.verifySharedFilesystemSession(ctx, session)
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
	info, err := os.Lstat(dir)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode() != os.ModeDir|0700 {
		return fmt.Errorf("invalid credentials directory")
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
	names := []string{sharedCephFSKeyringFile, sharedCephFSSecretFile, sharedCephFSConfFile}
	entries, err := os.ReadDir(dir)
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
		if err := os.Remove(path); err != nil {
			return err
		}
	}
	return ns.sharedFS.rmdir(ctx, dir)
}
