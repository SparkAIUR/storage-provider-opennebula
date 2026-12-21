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
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/OpenNebula/one/src/oca/go/src/goca"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/telemetry"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/klog/v2"
	mount "k8s.io/mount-utils"
	"unicode"
)

const (
	sharedPublishContextCephFSMounter = "cephfsMounter"

	sharedCephFSSecretFile = "ceph.secret"
	sharedCephFSConfFile   = "ceph.conf"

	annotationCephFSMonitors     = "storage-provider.opennebula.sparkaiur.io/cephfs-monitors"
	annotationCephFSMountOptions = "storage-provider.opennebula.sparkaiur.io/cephfs-mount-options"

	defaultSharedFilesystemSessionDir           = "/var/lib/kubelet/plugins/csi.opennebula.io/cephfs-sessions"
	defaultSharedFilesystemRecoveryStartupDelay = 10 * time.Second
	defaultSharedFilesystemRecoveryInterval     = 2 * time.Minute
)

var (
	sharedFilesystemSessionRootPath      = defaultSharedFilesystemSessionDir
	sharedFilesystemRecoveryStartupDelay = defaultSharedFilesystemRecoveryStartupDelay
	sharedFilesystemRecoveryInterval     = defaultSharedFilesystemRecoveryInterval
	sharedFilesystemProcFilesystemsPath  = "/proc/filesystems"
)

type sharedFilesystemMounter string

const (
	sharedFilesystemMounterFuse   sharedFilesystemMounter = "fuse"
	sharedFilesystemMounterKernel sharedFilesystemMounter = "kernel"
)

type sharedFilesystemPublishedTarget struct {
	MountIdentity   string                     `json:"mountIdentity,omitempty"`
	TargetPath      string                     `json:"targetPath"`
	MountOptions    []string                   `json:"mountOptions,omitempty"`
	OrdinaryBinding *sharedFilesystemPVBinding `json:"ordinaryBinding,omitempty"`
}

type sharedFilesystemPVBinding struct {
	Driver         string    `json:"driver"`
	VolumeID       string    `json:"volumeID"`
	PVName         string    `json:"pvName"`
	PVUID          types.UID `json:"pvUID"`
	ClaimNamespace string    `json:"claimNamespace"`
	ClaimName      string    `json:"claimName"`
	ClaimUID       types.UID `json:"claimUID"`
}

func sharedFilesystemBinding(pv *corev1.PersistentVolume) sharedFilesystemPVBinding {
	ref := pv.Spec.ClaimRef
	return sharedFilesystemPVBinding{
		Driver: pv.Spec.CSI.Driver, VolumeID: pv.Spec.CSI.VolumeHandle, PVName: pv.Name, PVUID: pv.UID,
		ClaimNamespace: ref.Namespace, ClaimName: ref.Name, ClaimUID: ref.UID,
	}
}

const kernelPolicyVersion = 1

type sharedFilesystemSession struct {
	PolicyVersion      int                               `json:"policyVersion,omitempty"`
	PendingMonitors    []string                          `json:"pendingMonitors,omitempty"`
	ResolvedMonitors   []string                          `json:"resolvedMonitors,omitempty"`
	TransportUnknown   bool                              `json:"transportUnknown"`
	Unstaging          bool                              `json:"unstaging,omitempty"`
	VolumeID           string                            `json:"volumeID"`
	Mounter            sharedFilesystemMounter           `json:"mounter"`
	UserID             string                            `json:"userID"`
	StagingTargetPath  string                            `json:"stagingTargetPath"`
	Monitors           []string                          `json:"monitors"`
	FSName             string                            `json:"fsName"`
	Subpath            string                            `json:"subpath"`
	StageMountOptions  []string                          `json:"stageMountOptions,omitempty"`
	KeyringPath        string                            `json:"keyringPath,omitempty"`
	SecretFilePath     string                            `json:"secretFilePath,omitempty"`
	PublishedTargets   []sharedFilesystemPublishedTarget `json:"publishedTargets,omitempty"`
	UnpublishedTargets []sharedFilesystemPublishedTarget `json:"unpublishedTargets,omitempty"`
}

type sharedFilesystemSessionHealth struct {
	RecoverStage    bool
	Reason          string
	TargetsToRebind []sharedFilesystemPublishedTarget
}

type sharedFilesystemSessionStore struct {
	write sessionWriter
	root  string
	mu    sync.Mutex
}

type recoveryFailure struct {
	lastReported    time.Time
	transientPVList bool
}

type sharedFilesystemRecoveryManager struct {
	ns           *NodeServer
	store        *sharedFilesystemSessionStore
	queue        chan string
	mu           sync.Mutex
	queued       map[string]struct{}
	lastFailures map[string]recoveryFailure
	again        map[string]bool
	failures     map[string]int
}

func newSharedFilesystemRecoveryManager(ns *NodeServer) *sharedFilesystemRecoveryManager {
	if ns == nil || ns.Driver == nil {
		return nil
	}
	return &sharedFilesystemRecoveryManager{
		ns:           ns,
		store:        newSharedFilesystemSessionStore(sharedFilesystemSessionRootPath),
		queue:        make(chan string, 128),
		queued:       make(map[string]struct{}),
		lastFailures: make(map[string]recoveryFailure),
		again:        make(map[string]bool),
		failures:     make(map[string]int),
	}
}

func newSharedFilesystemSessionStore(root string) *sharedFilesystemSessionStore {
	root = strings.TrimSpace(root)
	if root == "" {
		root = defaultSharedFilesystemSessionDir
	}
	return &sharedFilesystemSessionStore{root: root}
}

func (s *sharedFilesystemSessionStore) Save(session sharedFilesystemSession) error {
	if strings.TrimSpace(session.VolumeID) == "" {
		return fmt.Errorf("shared filesystem session is missing volume ID")
	}
	if session.KeyringPath == "" && session.StagingTargetPath != "" {
		session.KeyringPath = sharedCephFSKeyringPath(session.StagingTargetPath)
	}
	if session.SecretFilePath == "" && session.StagingTargetPath != "" {
		session.SecretFilePath = sharedCephFSSecretPath(session.StagingTargetPath)
	}
	session.StageMountOptions = canonicalStageOptions(session.StageMountOptions)
	session.PublishedTargets = normalizeSharedFilesystemPublishedTargets(session.PublishedTargets)
	if len(session.UnpublishedTargets) != 0 && !session.tracksRetiredTargets() {
		session.UnpublishedTargets = nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := ensurePrivateSessionDirectory(s.root); err != nil {
		return err
	}
	if session.Mounter == sharedFilesystemMounterKernel {
		session.PolicyVersion = kernelPolicyVersion
	}
	payload, err := json.MarshalIndent(session, "", "  ")
	if err != nil {
		return err
	}

	targetPath := s.pathForVolume(session.VolumeID)
	return s.write.save(targetPath, payload)
}

func (s *sharedFilesystemSessionStore) Load(volumeID string) (sharedFilesystemSession, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.loadLocked(volumeID)
}

func (s *sharedFilesystemSessionStore) loadLocked(volumeID string) (sharedFilesystemSession, bool, error) {
	payload, err := os.ReadFile(s.pathForVolume(volumeID))
	if err != nil {
		if os.IsNotExist(err) {
			return sharedFilesystemSession{}, false, nil
		}
		return sharedFilesystemSession{}, false, err
	}
	session, err := decodeSharedSession(payload)
	if err != nil {
		return sharedFilesystemSession{}, false, err
	}
	if session.VolumeID != strings.TrimSpace(volumeID) {
		return sharedFilesystemSession{}, false, fmt.Errorf("persisted session volume does not match its record key")
	}
	return session, true, nil
}

func decodeSharedSession(payload []byte) (sharedFilesystemSession, error) {
	// A missing flag is not evidence that using the default transport is safe.
	session := sharedFilesystemSession{TransportUnknown: true}
	if err := json.Unmarshal(payload, &session); err != nil {
		return sharedFilesystemSession{}, err
	}
	if session.VolumeID == "" || session.VolumeID != strings.TrimSpace(session.VolumeID) {
		return sharedFilesystemSession{}, fmt.Errorf("invalid persisted session volume ID")
	}
	if session.Mounter != sharedFilesystemMounterKernel {
		session.TransportUnknown = false
	} else if session.PolicyVersion != kernelPolicyVersion {
		session.TransportUnknown = true
	}
	if session.KeyringPath == "" && session.StagingTargetPath != "" {
		session.KeyringPath = sharedCephFSKeyringPath(session.StagingTargetPath)
	}
	if session.SecretFilePath == "" && session.StagingTargetPath != "" {
		session.SecretFilePath = sharedCephFSSecretPath(session.StagingTargetPath)
	}
	session.StageMountOptions = canonicalStageOptions(session.StageMountOptions)
	session.PublishedTargets = normalizeSharedFilesystemPublishedTargets(session.PublishedTargets)
	if session.Mounter == "" {
		session.Mounter = sharedFilesystemMounterFuse
	}
	return session, nil
}

func (s *sharedFilesystemSessionStore) Delete(volumeID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := os.Remove(s.pathForVolume(volumeID)); err != nil && !os.IsNotExist(err) {
		return err
	}
	// After unstage has proved that all references are gone, cleanup intents
	// for this volume can no longer protect a recoverable mount.
	prefix := strings.TrimSuffix(filepath.Base(s.pathForVolume(volumeID)), ".json") + "-"
	entries, err := os.ReadDir(s.root)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasPrefix(entry.Name(), prefix) && strings.HasSuffix(entry.Name(), ".unpublish") {
			if err := os.Remove(filepath.Join(s.root, entry.Name())); err != nil {
				return err
			}
		}
	}
	return syncSharedFilesystemDirectory(s.root)
}

func (s *sharedFilesystemSessionStore) List() ([]sharedFilesystemSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	entries, err := os.ReadDir(s.root)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	sessions := make([]sharedFilesystemSession, 0, len(entries))
	var failures []error
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		payload, err := os.ReadFile(filepath.Join(s.root, entry.Name()))
		var session sharedFilesystemSession
		if err == nil {
			session, err = decodeSharedSession(payload)
		}
		if err == nil && entry.Name() != filepath.Base(s.pathForVolume(session.VolumeID)) {
			err = fmt.Errorf("persisted session filename does not match its volume")
		}
		if err != nil {
			failures = append(failures, fmt.Errorf("skipping session %q: %w", entry.Name(), err))
			continue
		}
		sessions = append(sessions, session)
	}
	sort.Slice(sessions, func(i, j int) bool {
		return sessions[i].VolumeID < sessions[j].VolumeID
	})
	return sessions, errors.Join(failures...)
}

func (s *sharedFilesystemSessionStore) pathForVolume(volumeID string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(volumeID)))
	return filepath.Join(s.root, hex.EncodeToString(sum[:])+".json")
}

func (m *sharedFilesystemRecoveryManager) Start(ctx context.Context) {
	if m == nil || m.ns == nil || m.ns.Driver == nil || !m.ns.Driver.featureGates.CephFSPersistentRecovery {
		return
	}
	go m.run(ctx)
}

func (m *sharedFilesystemRecoveryManager) run(ctx context.Context) {
	var workers sync.WaitGroup
	defer workers.Wait()
	for i := 0; i < 2; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case volumeID := <-m.queue:
					m.recoverQueuedVolume(ctx, volumeID)
				}
			}
		}()
	}
	select {
	case <-ctx.Done():
		return
	case <-time.After(sharedFilesystemRecoveryStartupDelay):
	}
	ticker := time.NewTicker(sharedFilesystemRecoveryInterval)
	defer ticker.Stop()
	for {
		attempt, cancel := context.WithTimeout(ctx, sharedFilesystemAttemptTimeout)
		m.seedSessionsFromMounts(attempt)
		cancel()
		m.enqueueUnhealthySessions(ctx, "sweep")
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (m *sharedFilesystemRecoveryManager) enqueue(volumeID, reason string) {
	if m == nil || strings.TrimSpace(volumeID) == "" {
		return
	}

	m.mu.Lock()
	if _, ok := m.queued[volumeID]; ok {
		if reason != "sweep" {
			m.again[volumeID] = true
		}
		m.mu.Unlock()
		return
	}
	m.queued[volumeID] = struct{}{}
	m.mu.Unlock()

	select {
	case m.queue <- volumeID:
		klog.V(4).InfoS("Queued shared filesystem recovery", "volumeID", volumeID, "reason", reason)
	default:
		m.mu.Lock()
		delete(m.queued, volumeID)
		m.mu.Unlock()
		klog.V(2).InfoS("Shared filesystem recovery queue is full", "volumeID", volumeID, "reason", reason)
	}
}

// Preserve the public gRPC error while identifying only transient list
// failures for the recovery worker's telemetry policy.
type transientPVListError struct{ error }

func (e *transientPVListError) Unwrap() error { return e.error }

func recoveryPVListError(err error, strict bool) error {
	var failure error
	if strict {
		failure = attachmentEvidenceUnavailable("cannot confirm CephFS PV ownership from the live PV list", err)
	} else {
		failure = fmt.Errorf("cannot confirm recovery PV ownership from the live PV list: %w", err)
	}
	if utilnet.IsConnectionRefused(err) || utilnet.IsConnectionReset(err) || utilnet.IsTimeout(err) ||
		utilnet.IsHTTP2ConnectionLost(err) || utilnet.IsProbableEOF(err) ||
		apierrors.IsTimeout(err) || apierrors.IsServerTimeout(err) || apierrors.IsTooManyRequests(err) ||
		apierrors.IsServiceUnavailable(err) || apierrors.IsInternalError(err) {
		return &transientPVListError{failure}
	}
	return failure
}

func (m *sharedFilesystemRecoveryManager) recoverQueuedVolume(ctx context.Context, volumeID string) {
	started := time.Now()
	err := m.recoverVolume(ctx, volumeID)
	m.mu.Lock()
	defer m.mu.Unlock()
	retry := m.again[volumeID] || err != nil
	delete(m.again, volumeID)
	delete(m.queued, volumeID)
	if err == nil {
		delete(m.failures, volumeID)
		delete(m.lastFailures, volumeID)
	} else {
		// Debounce only consecutive transient PV list failures. Neither the
		// pending metric nor the normal retry schedule depends on reporting.
		failure := m.lastFailures[volumeID]
		var transient *transientPVListError
		previousTransient := failure.transientPVList
		failure.transientPVList = errors.As(err, &transient)
		debounce := failure.transientPVList && !previousTransient
		if failure.lastReported.IsZero() || time.Since(failure.lastReported) > 10*time.Minute {
			klog.ErrorS(err, "Shared filesystem recovery failed", "volumeID", volumeID, "duration", time.Since(started))
			if !debounce && ctx.Err() == nil && !errors.Is(err, context.Canceled) {
				nodeID := ""
				if m.ns != nil && m.ns.Driver != nil {
					nodeID = m.ns.Driver.nodeID
				}
				telemetry.CaptureError(ctx, "node", "sharedfs_recovery", err, map[string]string{
					"volume_id": volumeID,
					"node_id":   nodeID,
				})
			}
			if !debounce {
				failure.lastReported = time.Now()
			}
		}
		m.lastFailures[volumeID] = failure
		outcome := "failed"
		if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) {
			outcome = "timeout"
		}
		m.ns.Driver.metrics.RecordCephFSSubvolume("recovery_attempt", outcome)
	}
	m.ns.Driver.metrics.cephFSRecoveryPending.Set(float64(len(m.lastFailures)))
	if retry && ctx.Err() == nil {
		m.failures[volumeID]++
		backoff := 5 * time.Second
		for i := 1; i < m.failures[volumeID] && backoff < sharedFilesystemRecoveryInterval; i++ {
			backoff *= 2
		}
		if backoff > sharedFilesystemRecoveryInterval {
			backoff = sharedFilesystemRecoveryInterval
		}
		time.AfterFunc(backoff, func() {
			if ctx.Err() == nil {
				m.enqueue(volumeID, "retry")
			}
		})
	}
}

// Enqueue without probing paths: a blocked volume must not starve the sweep.
func (m *sharedFilesystemRecoveryManager) enqueueUnhealthySessions(ctx context.Context, reason string) {
	sessions, err := m.store.List()
	if err != nil {
		klog.ErrorS(err, "Failed to read one or more shared filesystem sessions")
		if sessions == nil {
			return
		}
	}
	present := make(map[string]bool, len(sessions))
	for _, session := range sessions {
		present[session.VolumeID] = true
	}
	m.mu.Lock()
	for id := range m.lastFailures {
		if err == nil && !present[id] {
			delete(m.lastFailures, id)
		}
	}
	m.ns.Driver.metrics.cephFSRecoveryPending.Set(float64(len(m.lastFailures)))
	m.mu.Unlock()
	for _, session := range sessions {
		if ctx.Err() != nil {
			return
		}
		m.enqueue(session.VolumeID, reason)
	}
}

// Only a successful, empty owned-PV list proves absence. API errors
// (including NotFound on the list resource) cannot authorize cleanup.
func (m *sharedFilesystemRecoveryManager) confirmOrphanAbsence(ctx context.Context, session sharedFilesystemSession) bool {
	rt := m.ns.Driver.kubeRuntime
	if rt.client == nil || !rt.enabled {
		return false
	}
	for _, target := range session.PublishedTargets {
		uid := podUIDFromKubeletPath(target.TargetPath)
		if uid == "" {
			return false
		}
		if exists, known := m.ns.podUIDExistsKnown(ctx, uid); !known || exists {
			return false
		}
	}
	pvs, err := rt.ownedPVsForHandle(ctx, firstNonEmpty(rt.driverName, DefaultDriverName), session.VolumeID, -1)
	if err != nil {
		klog.V(2).InfoS("Skipping CephFS session GC because PV absence could not be confirmed", "volumeID", session.VolumeID, "err", err)
		return false
	}
	return len(pvs) == 0 && ctx.Err() == nil
}

func (m *sharedFilesystemRecoveryManager) garbageCollectOrphanedSession(ctx context.Context, session sharedFilesystemSession) (bool, error) {
	if m == nil || m.ns == nil || m.ns.Driver == nil || m.ns.Driver.kubeRuntime == nil || !m.ns.Driver.kubeRuntime.enabled || strings.TrimSpace(session.VolumeID) == "" {
		return false, nil
	}
	if !m.confirmOrphanAbsence(ctx, session) {
		return false, nil
	}
	if err := m.ns.verifySharedFilesystemSessionMode(ctx, session, true); err != nil {
		return false, nil
	}
	// Preflight every target before committing the cleanup direction.
	for _, target := range session.PublishedTargets {
		if _, mounted, err := m.ns.mountPointForPath(target.TargetPath); err != nil {
			return false, err
		} else if mounted {
			if err := m.ns.sharedFS.probe(ctx, target.TargetPath); !isDisconnectedSharedFilesystemError(err) {
				return false, nil
			}
		}
	}
	// Probes can block long enough for a PV or pod to reappear.
	if !m.confirmOrphanAbsence(ctx, session) {
		return false, nil
	}
	// Save each target's direction first. If interrupted, normal recovery can
	// prune those targets and repeat GC for the remaining orphaned targets.
	for _, target := range session.PublishedTargets {
		if err := m.store.setUnpublishIntent(session.VolumeID, target.TargetPath, true); err != nil {
			return false, err
		}
	}
	session.Unstaging = true
	if err := m.store.Save(session); err != nil {
		return false, err
	}
	if err := m.ns.finishSharedFilesystemUnstage(ctx, session); err != nil {
		return false, err
	}
	m.ns.Driver.metrics.RecordCephFSSubvolume("session_gc", "succeeded")
	klog.InfoS("Garbage collected orphaned CephFS session", "volumeID", session.VolumeID)
	return true, nil
}

func (m *sharedFilesystemRecoveryManager) recoverVolume(ctx context.Context, volumeID string) error {
	if m == nil || m.ns == nil {
		return nil
	}
	release, acquired := m.ns.Driver.operationLocks.TryAcquire("sharedfs:" + strings.TrimSpace(volumeID))
	if !acquired {
		return status.Error(codes.Aborted, "shared filesystem operation already in progress")
	}
	ctx, cancel := context.WithTimeout(ctx, sharedFilesystemAttemptTimeout)
	defer cancel()
	ctx, release = fenceSharedFilesystemOperation(ctx, release, func() { m.enqueue(volumeID, "process_reaped") })
	defer release()
	return m.recoverVolumeLocked(ctx, volumeID, "")
}

// The caller owns sharedfs:<volumeID>. Never acquire that lock again here.
func (m *sharedFilesystemRecoveryManager) recoverVolumeLocked(ctx context.Context, volumeID, publishTarget string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	session, exists, err := m.store.Load(volumeID)
	if err != nil {
		return err
	}
	if !exists {
		return nil // A queued exit can race a completed unstage.
	}
	if session.Unstaging {
		return m.ns.finishSharedFilesystemUnstage(ctx, session)
	}
	metadata, err := opennebula.DecodeSharedVolumeID(session.VolumeID)
	if err != nil {
		return err
	}
	if err := m.ns.pruneSharedFilesystemUnpublishedTargets(ctx, &session); err != nil {
		return err
	}
	if collected, err := m.garbageCollectOrphanedSession(ctx, session); collected || err != nil {
		return err
	}

	if err := m.ns.verifySharedFilesystemSession(ctx, session); err != nil {
		m.ns.Driver.metrics.RecordCephFSSubvolume("recovery_ownership", "rejected")
		return err
	}
	previousTargets := slices.Clone(session.PublishedTargets)
	if err := m.ns.verifySharedRecoveryBindings(ctx, &session, metadata, publishTarget, false, nil); err != nil {
		return err
	}
	policyRestored := false
	if session.TransportUnknown {
		if err := m.ns.refreshKernelPolicy(ctx, &session); err != nil {
			return err
		}
		policyRestored = !session.TransportUnknown
	}
	if policyRestored || !slices.EqualFunc(previousTargets, session.PublishedTargets, func(before, after sharedFilesystemPublishedTarget) bool {
		return before.OrdinaryBinding == after.OrdinaryBinding
	}) {
		if err := m.store.Save(session); err != nil {
			return err
		}
	}
	health, err := m.ns.evaluateSharedFilesystemSession(ctx, session)
	if err != nil {
		return err
	}
	if !health.RecoverStage && len(session.PendingMonitors) > 0 {
		// The previous process may have exited after mount but before promotion.
		if err := m.ns.commitKernelEndpoints(ctx, &session); err != nil {
			return err
		}
	}
	if !health.RecoverStage && len(health.TargetsToRebind) == 0 {
		return nil
	}

	m.ns.Driver.metrics.RecordCephFSSubvolume("recovery_attempt_"+string(session.Mounter), "attempted")

	if health.RecoverStage {
		if session.TransportUnknown {
			return fmt.Errorf("cannot recover kernel stage without verified transport policy")
		}
		// Check everything available locally before removing the old stage
		// or its binds. The mount still rechecks the credentials at use.
		if session.Mounter == sharedFilesystemMounterKernel {
			if err := m.ns.checkKernelPrerequisites(session); err != nil {
				return err
			}
			request := cephFSMountRequest{Target: session.StagingTargetPath, SecretFilePath: session.SecretFilePath}
			if _, err := request.readKey(); err != nil {
				return status.Error(codes.FailedPrecondition, "cannot verify CephFS kernel recovery credentials")
			}
		}
		if err := m.ns.prepareKernelEndpoints(ctx, &session); err != nil {
			return err
		}
		for _, target := range session.PublishedTargets {
			if err := m.ns.cleanupSharedFilesystemPath(ctx, target.TargetPath); err != nil {
				return fmt.Errorf("failed to cleanup stale target %s before stage recovery: %w", target.TargetPath, err)
			}
		}
		if err := m.ns.cleanupSharedFilesystemPath(ctx, session.StagingTargetPath); err != nil {
			return status.Errorf(codes.Internal, "failed to cleanup stale shared filesystem stage %s: %v", session.StagingTargetPath, err)
		}
		if session.Mounter == sharedFilesystemMounterKernel {
			// Only record the pending DNS result once the old mount is gone.
			if err := m.store.Save(session); err != nil {
				return err
			}
		}
		if err := m.ns.mountSharedFilesystemSession(ctx, session); err != nil {
			m.ns.Driver.metrics.RecordCephFSSubvolume("recovery_"+string(session.Mounter), "failed")
			return err
		}
		if err := m.ns.commitKernelEndpoints(ctx, &session); err != nil {
			return err
		}
		for _, target := range session.PublishedTargets {
			if err := m.ns.publishSharedFilesystemTarget(ctx, session.StagingTargetPath, target); err != nil {
				m.ns.Driver.metrics.RecordCephFSSubvolume("recovery_"+string(session.Mounter), "failed")
				return err
			}
		}
		if err := m.ns.confirmSharedFilesystemRecovery(ctx, session); err != nil {
			return err
		}
		m.ns.Driver.metrics.RecordCephFSSubvolume("recovery_"+string(session.Mounter), "succeeded")
		return nil
	}

	for _, target := range health.TargetsToRebind {
		if err := m.ns.cleanupSharedFilesystemPath(ctx, target.TargetPath); err != nil {
			return fmt.Errorf("failed to cleanup shared filesystem target %s before rebinding: %w", target.TargetPath, err)
		}
		if err := m.ns.publishSharedFilesystemTarget(ctx, session.StagingTargetPath, target); err != nil {
			m.ns.Driver.metrics.RecordCephFSSubvolume("recovery_"+string(session.Mounter), "failed")
			return err
		}
	}

	if err := m.ns.confirmSharedFilesystemRecovery(ctx, session); err != nil {
		return err
	}
	m.ns.Driver.metrics.RecordCephFSSubvolume("recovery_"+string(session.Mounter), "succeeded")
	return nil
}

func (ns *NodeServer) verifySharedSessionBindings(ctx context.Context, session *sharedFilesystemSession, publishTarget string, volumeContext map[string]string) error {
	gates := ns.Driver.featureGates
	if !gates.CephFSStrictNodeBinding && !gates.CephFSSelfHealing && !gates.CephFSPersistentRecovery {
		return nil
	}
	metadata, err := opennebula.DecodeSharedVolumeID(session.VolumeID)
	if err != nil {
		return err
	}
	if !gates.CephFSStrictNodeBinding && metadata.Mode != opennebula.SharedVolumeModeStatic {
		return nil
	}
	if err := ns.verifySharedFilesystemSession(ctx, *session); err != nil {
		return err
	}
	return ns.verifySharedRecoveryBindings(ctx, session, metadata, publishTarget, true, volumeContext)
}

func (ns *NodeServer) verifySharedRecoveryBindings(ctx context.Context, session *sharedFilesystemSession, metadata opennebula.SharedVolumeMetadata, publishTarget string, allowHealthyLocal bool, volumeContext map[string]string) error {
	strict := ns.Driver.featureGates.CephFSStrictNodeBinding
	runtime := ns.Driver.kubeRuntime
	if strict && (runtime == nil || !runtime.enabled || runtime.client == nil || runtime.inventoryNamespace == "") {
		return attachmentEvidenceUnavailable("live CephFS binding verification requires Kubernetes and the inventory namespace", nil)
	}
	targetPVs := make(map[string]struct{})
	for _, target := range session.PublishedTargets {
		targetPVs[filepath.Base(filepath.Dir(target.TargetPath))] = struct{}{}
	}
	var requestedPV string
	if publishTarget != "" && (strict || metadata.Mode == opennebula.SharedVolumeModeStatic) {
		requestedPV = filepath.Base(filepath.Dir(publishTarget))
		targetPVs[requestedPV] = struct{}{}
	}
	if runtime != nil {
		pvs, err := runtime.ownedPVsForHandle(ctx, firstNonEmpty(runtime.driverName, DefaultDriverName), session.VolumeID, -1)
		if err != nil {
			if !strict && allowHealthyLocal && len(targetPVs) == 1 && apierrors.IsForbidden(err) {
				_, mounted, mountErr := ns.mountPointForPath(session.StagingTargetPath)
				if mountErr == nil && mounted && ns.sharedFS.probe(ctx, session.StagingTargetPath) == nil {
					return nil
				}
			}
			return recoveryPVListError(err, strict)
		}
		if strict && !sharedBindingMatchesVolumeContext(pvs, requestedPV, volumeContext) {
			return attachmentEvidenceUnavailable("CephFS volume context conflicts with the live binding", nil)
		}
		proven := make(map[string]sharedFilesystemPVBinding)
		var retired func(*corev1.PersistentVolume) bool
		if ns.sharedFilesystemRecovery != nil {
			retired = func(pv *corev1.PersistentVolume) bool {
				return ns.proveRetiredStaticAlias(ctx, *session, pv)
			}
		}
		var stageContext map[string]string
		if requestedPV == "" {
			stageContext = volumeContext
		}
		if err := runtime.verifySharedRecoveryPV(ctx, session.VolumeID, metadata, targetPVs, pvs, retired, proven, strict, stageContext); err != nil {
			if strict && status.Code(err) == codes.Unknown {
				return attachmentEvidenceUnavailable("live CephFS binding is unverified", err)
			}
			return err
		}
		if metadata.Mode == opennebula.SharedVolumeModeStatic {
			for _, target := range session.UnpublishedTargets {
				if target.TargetPath == publishTarget && target.OrdinaryBinding != nil &&
					proven[filepath.Base(filepath.Dir(publishTarget))] != *target.OrdinaryBinding {
					return attachmentEvidenceUnavailable("persisted ordinary CephFS target binding changed", nil)
				}
			}
			for i := range session.PublishedTargets {
				target := &session.PublishedTargets[i]
				binding, ok := proven[filepath.Base(filepath.Dir(target.TargetPath))]
				if target.OrdinaryBinding != nil {
					if !ok || *target.OrdinaryBinding != binding {
						return attachmentEvidenceUnavailable("persisted ordinary CephFS target binding changed", nil)
					}
				} else if ok {
					target.OrdinaryBinding = &binding
				}
			}
		}
		return nil
	}
	if metadata.Mode == opennebula.SharedVolumeModeStatic && len(targetPVs) > 1 {
		return fmt.Errorf("static CephFS aliases require live PV and PVC binding verification")
	}
	return nil
}

func sharedBindingHints(volumeContext map[string]string) bool {
	return volumeContext[paramPVName] != "" || volumeContext[paramPVCUID] != "" ||
		volumeContext[paramPVCNamespace] != "" || volumeContext[paramPVCName] != ""
}

func matchesSharedBindingHints(pv *corev1.PersistentVolume, volumeContext map[string]string) bool {
	ref := pv.Spec.ClaimRef
	pvName, claimUID := volumeContext[paramPVName], volumeContext[paramPVCUID]
	namespace, claimName := volumeContext[paramPVCNamespace], volumeContext[paramPVCName]
	return pv.Status.Phase == corev1.VolumeBound && ref != nil &&
		(pvName == "" || pv.Name == pvName) && (claimUID == "" || string(ref.UID) == claimUID) &&
		(namespace == "" || ref.Namespace == namespace) && (claimName == "" || ref.Name == claimName)
}

func sharedBindingMatchesVolumeContext(pvs []*corev1.PersistentVolume, requestedPV string, volumeContext map[string]string) bool {
	if !sharedBindingHints(volumeContext) {
		return true
	}
	for _, pv := range pvs {
		if (requestedPV == "" || pv.Name == requestedPV) && matchesSharedBindingHints(pv, volumeContext) {
			return true
		}
	}
	return false
}

func (r *KubeRuntime) verifySharedRecoveryPV(ctx context.Context, volumeID string, metadata opennebula.SharedVolumeMetadata, targetPVs map[string]struct{}, pvs []*corev1.PersistentVolume, retired func(*corev1.PersistentVolume) bool, proven map[string]sharedFilesystemPVBinding, strict bool, volumeContext map[string]string) error {
	switch len(pvs) {
	case 0:
		return fmt.Errorf("cannot confirm recovery PV ownership: no owned PV for handle %s", volumeID)
	case 1:
		pv := pvs[0]
		for targetPV := range targetPVs {
			if targetPV != pv.Name {
				return fmt.Errorf("target does not belong to recovery PV")
			}
		}
		if metadata.Mode == opennebula.SharedVolumeModeStatic {
			ordinary, err := r.verifyOrdinaryStaticClaim(ctx, pv, false)
			if ordinary {
				proven[pv.Name] = sharedFilesystemBinding(pv)
			}
			return err
		}
		if strict {
			claim, err := r.readBoundSharedClaim(ctx, pv)
			if err != nil {
				return err
			}
			if r.scopedValidationClaimName(claim.Namespace, claim.Name) && possibleCephFSValidationClaim(claim, false) {
				return status.Error(codes.FailedPrecondition, opennebula.ErrCephFSInventoryValidationDisabled.Error())
			}
			return nil
		}
		return r.checkSharedValidationClaimReference(ctx, pv.Spec.ClaimRef, pv.Name, volumeID)
	}
	if metadata.Mode != opennebula.SharedVolumeModeStatic {
		return fmt.Errorf("cannot confirm recovery PV ownership: multiple owned PVs for handle %s", volumeID)
	}
	if strict && (len(targetPVs) == 0 || sharedBindingHints(volumeContext)) {
		live := false
		for _, pv := range pvs {
			if !pv.DeletionTimestamp.IsZero() || !matchesSharedBindingHints(pv, volumeContext) {
				continue
			}
			if _, err := r.readBoundSharedClaim(ctx, pv); err == nil {
				live = true
				break
			}
		}
		if !live {
			return attachmentEvidenceUnavailable("no live CephFS stage binding is verified", nil)
		}
	}
	if !strict && len(targetPVs) == 0 {
		for _, pv := range pvs {
			if pv.Status.Phase != corev1.VolumeBound {
				continue
			}
			if len(targetPVs) != 0 {
				return fmt.Errorf("cannot confirm recovery PV ownership: multiple bound PVs for handle %s", volumeID)
			}
			targetPVs[pv.Name] = struct{}{}
		}
		if len(targetPVs) == 0 {
			return fmt.Errorf("cannot confirm recovery PV ownership: no bound PV for handle %s", volumeID)
		}
	}
	if err := r.verifyOrdinaryStaticAliases(ctx, pvs, targetPVs, retired); err != nil {
		return err
	}
	for _, pv := range pvs {
		if _, target := targetPVs[pv.Name]; target && r.scopedValidationClaimName(pv.Spec.ClaimRef.Namespace, pv.Spec.ClaimRef.Name) {
			proven[pv.Name] = sharedFilesystemBinding(pv)
		}
	}
	return nil
}

func (ns *NodeServer) proveRetiredStaticAlias(ctx context.Context, session sharedFilesystemSession, pv *corev1.PersistentVolume) bool {
	if pv.Status.Phase != corev1.VolumeReleased || pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain ||
		!pv.DeletionTimestamp.IsZero() || strings.TrimSpace(string(pv.UID)) == "" {
		return false
	}
	expected := sharedFilesystemBinding(pv)
	store := ns.sharedFilesystemRecovery.store
	proven := false
	for _, target := range session.UnpublishedTargets {
		if filepath.Base(filepath.Dir(target.TargetPath)) != pv.Name {
			continue
		}
		binding := target.OrdinaryBinding
		if binding == nil || binding.Driver != expected.Driver || binding.VolumeID != expected.VolumeID ||
			binding.PVName != expected.PVName || strings.TrimSpace(string(binding.PVUID)) == "" ||
			strings.TrimSpace(string(binding.ClaimUID)) == "" ||
			!ns.Driver.kubeRuntime.scopedValidationClaimName(binding.ClaimNamespace, binding.ClaimName) ||
			(binding.ClaimUID == expected.ClaimUID &&
				(binding.ClaimNamespace != expected.ClaimNamespace || binding.ClaimName != expected.ClaimName)) ||
			!filepath.IsAbs(target.TargetPath) || filepath.Clean(target.TargetPath) != target.TargetPath ||
			filepath.Base(target.TargetPath) != "mount" || filepath.Base(filepath.Dir(filepath.Dir(target.TargetPath))) != "kubernetes.io~csi" ||
			podUIDFromKubeletPath(target.TargetPath) == "" ||
			!store.hasExactUnpublishIntent(session.VolumeID, target.TargetPath) ||
			ns.verifySharedFilesystemTarget(session.VolumeID, target.TargetPath) != nil {
			return false
		}
		proven = proven || *binding == expected
	}
	if !proven || !store.hasCompleteUnpublishHistory(session) {
		return false
	}
	runtime := ns.Driver.kubeRuntime
	claim, replaced, err := runtime.attachmentClaim(ctx, pv)
	if err != nil {
		return false
	}
	if claim != nil && (!replaced || claim.Namespace != expected.ClaimNamespace || claim.Name != expected.ClaimName ||
		runtime.verifyIndependentClaimBinding(ctx, pv, claim) != nil) {
		return false
	}
	targets, err := ns.discoverSharedFilesystemTargets(session.VolumeID, session.StagingTargetPath)
	if err != nil {
		return false
	}
	for _, target := range targets {
		if filepath.Base(filepath.Dir(target.TargetPath)) == pv.Name {
			return false
		}
	}
	return true
}

func (m *sharedFilesystemRecoveryManager) seedSessionsFromMounts(ctx context.Context) {
	if m == nil || m.ns == nil {
		return
	}

	mountPoints, err := m.ns.mounter.List()
	if err != nil {
		klog.ErrorS(err, "Failed to list mount points while seeding shared filesystem sessions")
		return
	}

	datastoreCache := make(map[int]opennebula.Datastore)
	for _, mountPoint := range mountPoints {
		volumeID, metaErr := sharedFilesystemStageVolumeIDForDriver(mountPoint.Path, m.ns.configuredDriverName())
		if metaErr != nil {
			continue
		}

		release, acquired := m.ns.Driver.operationLocks.TryAcquire("sharedfs:" + volumeID)
		if !acquired {
			continue
		}
		func() {
			// Replay can leave an unmount child running after cancellation.
			// Keep the fence local to this iteration and its volume lock.
			ctx, release := fenceSharedFilesystemOperation(ctx, release, func() { m.enqueue(volumeID, "process_reaped") })
			defer release()
			session, exists, err := m.store.Load(volumeID)
			if err != nil {
				klog.ErrorS(err, "Failed to load shared filesystem session during seed", "volumeID", volumeID)
				return
			}
			if exists && session.Unstaging {
				return
			}
			if !exists {
				session, err = m.ns.reconstructSharedFilesystemSessionFromMount(ctx, mountPoint, mountPoints, datastoreCache)
				if err != nil {
					klog.V(2).ErrorS(err, "Failed to reconstruct shared filesystem session from mount state", "stagePath", mountPoint.Path)
					return
				}
			}

			if exists && session.StagingTargetPath != mountPoint.Path {
				klog.ErrorS(fmt.Errorf("persisted staging path mismatch"), "Refusing CephFS session seed", "volumeID", volumeID)
				return
			}
			session.StagingTargetPath = mountPoint.Path
			if exists && session.Mounter != sharedFilesystemMounterFromMountType(mountPoint.Type) {
				klog.ErrorS(fmt.Errorf("persisted mounter mismatch"), "Refusing CephFS session seed", "volumeID", volumeID)
				return
			}
			if session.TransportUnknown {
				if err := m.ns.refreshKernelPolicy(ctx, &session); err != nil {
					klog.ErrorS(err, "Cannot verify kernel transport policy", "volumeID", volumeID)
					return
				}
			}

			if session.KeyringPath == "" {
				session.KeyringPath = sharedCephFSKeyringPath(mountPoint.Path)
			}
			if session.SecretFilePath == "" {
				session.SecretFilePath = sharedCephFSSecretPath(mountPoint.Path)
			}
			if session.UserID == "" {
				session.UserID = sharedFilesystemUserIDFromKeyring(session.KeyringPath)
			}
			targets, err := m.ns.discoverSharedFilesystemTargets(volumeID, mountPoint.Path)
			if err != nil {
				klog.ErrorS(err, "Cannot prove CephFS mount ownership", "stagePath", mountPoint.Path)
				return
			}
			session.PublishedTargets = normalizeSharedFilesystemPublishedTargets(append(session.PublishedTargets, targets...))
			if _, err := m.ns.replaySharedFilesystemUnpublish(ctx, &session); err != nil {
				klog.ErrorS(err, "Cannot replay CephFS unpublish intent", "volumeID", volumeID)
				return
			}
			if len(session.PublishedTargets) > 0 {
				if err := m.ns.verifySharedSessionBindings(ctx, &session, "", nil); err != nil {
					klog.ErrorS(err, "Cannot prove CephFS target bindings", "volumeID", volumeID)
					return
				}
			}
			if err := m.store.Save(session); err != nil {
				klog.ErrorS(err, "Failed to persist seeded shared filesystem session", "volumeID", volumeID)
			}
		}()
	}
}

func (ns *NodeServer) evaluateSharedFilesystemSession(ctx context.Context, session sharedFilesystemSession) (sharedFilesystemSessionHealth, error) {
	health := sharedFilesystemSessionHealth{}
	if strings.TrimSpace(session.StagingTargetPath) == "" {
		return health, nil
	}

	stageCheck, err := ns.checkMountPoint("", session.StagingTargetPath, nil)
	if err != nil {
		return health, err
	}
	if !stageCheck.targetIsMountPoint {
		health.RecoverStage = true
		health.Reason = "stage_missing"
		return health, nil
	}
	if err := ns.sharedFS.probe(ctx, session.StagingTargetPath); err != nil {
		if !isDisconnectedSharedFilesystemError(err) {
			return health, err
		}
		health.RecoverStage = true
		health.Reason = "stage_stale"
		return health, nil
	}

	for _, target := range session.PublishedTargets {
		targetCheck, err := ns.checkMountPoint(session.StagingTargetPath, target.TargetPath, nil)
		if err != nil {
			return health, err
		}
		if !targetCheck.targetIsMountPoint {
			health.TargetsToRebind = append(health.TargetsToRebind, target)
			continue
		}
		if err := ns.sharedFS.probe(ctx, target.TargetPath); err != nil {
			if !isDisconnectedSharedFilesystemError(err) {
				return health, err
			}
			health.TargetsToRebind = append(health.TargetsToRebind, target)
		} else if err := ns.verifySharedFilesystemTargetFlags(target); err != nil {
			if !errors.Is(err, errSharedFilesystemTargetFlags) {
				return health, err
			}
			health.TargetsToRebind = append(health.TargetsToRebind, target)
		}
	}
	health.TargetsToRebind = normalizeSharedFilesystemPublishedTargets(health.TargetsToRebind)
	return health, nil
}

func (ns *NodeServer) reconstructSharedFilesystemSessionFromMount(ctx context.Context, stageMount mount.MountPoint, mountPoints []mount.MountPoint, datastoreCache map[int]opennebula.Datastore) (sharedFilesystemSession, error) {
	volumeID, metaErr := sharedFilesystemStageVolumeIDForDriver(stageMount.Path, ns.configuredDriverName())
	if metaErr != nil {
		return sharedFilesystemSession{}, fmt.Errorf("stage path %s does not map to a shared filesystem volume", stageMount.Path)
	}

	metadata, err := opennebula.DecodeSharedVolumeID(volumeID)
	if err != nil {
		return sharedFilesystemSession{}, err
	}
	if stageMount.Type == "ceph" {
		infos, err := ns.sharedFS.mountInfo()
		if err != nil {
			return sharedFilesystemSession{}, err
		}
		mp, err := localDiskMountAt(infos, stageMount.Path)
		if err != nil || mp == nil || mp.FsType != "ceph" {
			return sharedFilesystemSession{}, fmt.Errorf("missing or ambiguous kernel stage")
		}
		stageMount.Opts = append(slices.Clone(stageMount.Opts), mp.MountOptions...)
		stageMount.Opts = append(stageMount.Opts, mp.SuperOptions...)
		stageMount.Device = mp.Source
	}

	datastore, ok := datastoreCache[metadata.DatastoreID]
	if !ok {
		datastore, err = ns.resolveSharedFilesystemDatastore(ctx, metadata.DatastoreID)
		if err != nil {
			if stageMount.Type == "ceph" {
				if parsedMonitors := parseMonitorsFromKernelMountDevice(stageMount.Device); len(parsedMonitors) > 0 {
					datastore = opennebula.Datastore{
						ID:      metadata.DatastoreID,
						Backend: "cephfs",
						CephFS:  &opennebula.CephFSDatastoreAttributes{Monitors: parsedMonitors},
					}
					err = nil
				}
			}
		}
		if err != nil {
			return sharedFilesystemSession{}, err
		}
		datastoreCache[metadata.DatastoreID] = opennebula.Datastore{ID: metadata.DatastoreID, CephFS: &opennebula.CephFSDatastoreAttributes{Monitors: slices.Clone(datastore.CephFS.Monitors)}}
	}

	session := sharedFilesystemSession{
		VolumeID:          volumeID,
		Mounter:           sharedFilesystemMounterFromMountType(stageMount.Type),
		UserID:            sharedFilesystemUserIDFromKeyring(sharedCephFSKeyringPath(stageMount.Path)),
		StagingTargetPath: stageMount.Path,
		Monitors:          append([]string(nil), datastore.CephFS.Monitors...),
		FSName:            metadata.FSName,
		Subpath:           metadata.Subpath,
		StageMountOptions: sharedStageOptionsFromMount(stageMount),
		KeyringPath:       sharedCephFSKeyringPath(stageMount.Path),
		SecretFilePath:    sharedCephFSSecretPath(stageMount.Path),
	}
	if session.Mounter == sharedFilesystemMounterKernel {
		if err := ns.restoreKernelPolicy(ctx, &session); err != nil {
			return sharedFilesystemSession{}, err
		}
		if err := verifyStageSource(ctx, session, mount.MountInfo{FsType: "ceph", Source: stageMount.Device, SuperOptions: stageMount.Opts}); err != nil {
			return sharedFilesystemSession{}, err
		}
		session.ResolvedMonitors = parseMonitorsFromKernelMountDevice(stageMount.Device)
	}
	if err := validateSharedFilesystemSession(session); err != nil {
		return sharedFilesystemSession{}, err
	}
	return session, nil
}

func mergeKernelPolicy(s *sharedFilesystemSession, opts []string) error {
	for _, o := range canonicalStageOptions(opts) {
		key, _, _ := strings.Cut(o, "=")
		if key != "ms_mode" && key != "recover_session" {
			continue
		}
		if err := validateSharedFilesystemMountOptions([]string{o}); err != nil {
			return err
		}
		for _, prior := range s.StageMountOptions {
			if strings.HasPrefix(prior, key+"=") && prior != o {
				return fmt.Errorf("conflicting CephFS %s evidence", key)
			}
		}
		if !slices.Contains(s.StageMountOptions, o) {
			s.StageMountOptions = append(s.StageMountOptions, o)
		}
	}
	s.TransportUnknown = !slices.ContainsFunc(s.StageMountOptions, func(o string) bool { return strings.HasPrefix(o, "ms_mode=") })
	return nil
}

// An old session may have been reconstructed without the transport
// flags. Only current, source-verified mountinfo or the exact PV can
// promote it. Keep old flags as constraints, never as proof by themselves.
func (ns *NodeServer) refreshKernelPolicy(ctx context.Context, s *sharedFilesystemSession) error {
	infos, err := ns.sharedFS.mountInfo()
	if err != nil {
		return err
	}
	stage, err := localDiskMountAt(infos, s.StagingTargetPath)
	if err != nil {
		return err
	}
	evidence := sharedFilesystemSession{VolumeID: s.VolumeID, StagingTargetPath: s.StagingTargetPath}
	if stage != nil {
		if err := verifyStageSource(ctx, *s, *stage); err != nil {
			return err
		}
		if err := mergeKernelPolicy(&evidence, stage.MountOptions); err != nil {
			return err
		}
		if err := mergeKernelPolicy(&evidence, stage.SuperOptions); err != nil {
			return err
		}
	}
	if err := ns.restoreKernelPolicy(ctx, &evidence); err != nil {
		return err
	}
	if err := mergeKernelPolicy(s, evidence.StageMountOptions); err != nil {
		return err
	}
	s.TransportUnknown = evidence.TransportUnknown
	return nil
}

// Datastore defaults and other sessions are not evidence of this
// volume's transport policy. Consult only the exact kubelet PV.
func (ns *NodeServer) restoreKernelPolicy(ctx context.Context, s *sharedFilesystemSession) error {
	if err := mergeKernelPolicy(s, nil); err != nil {
		return err
	}
	rt := ns.Driver.kubeRuntime
	if rt == nil || !rt.enabled || rt.client == nil {
		return nil
	}
	data, err := csiVolumeMetadata(s.StagingTargetPath)
	if err != nil || data.SpecVolID == "" || data.DriverName != ns.configuredDriverName() || data.VolumeHandle != s.VolumeID {
		return nil
	}
	pv, err := rt.client.CoreV1().PersistentVolumes().Get(ctx, data.SpecVolID, metav1.GetOptions{})
	if err != nil || pv.Name != data.SpecVolID || pv.Spec.CSI == nil || pv.Spec.CSI.Driver != ns.configuredDriverName() || pv.Spec.CSI.VolumeHandle != s.VolumeID {
		return nil
	}
	opts := splitCSV(pv.Spec.CSI.VolumeAttributes[sharedPublishContextCephFSMounts])
	for _, flags := range pv.Spec.MountOptions {
		opts = append(opts, splitCSV(flags)...)
	}
	return mergeKernelPolicy(s, opts)
}

func (ns *NodeServer) resolveSharedFilesystemDatastore(ctx context.Context, datastoreID int) (opennebula.Datastore, error) {
	if ns != nil && ns.Driver != nil && ns.Driver.kubeRuntime != nil && ns.Driver.kubeRuntime.enabled {
		if dsRecord, err := ns.Driver.kubeRuntime.OpenNebulaDatastoreByID(ctx, datastoreID); err == nil && dsRecord != nil {
			if rawMonitors := strings.TrimSpace(dsRecord.Annotations[annotationCephFSMonitors]); rawMonitors != "" {
				monitors := splitCSV(rawMonitors)
				mountOptions := splitCSV(dsRecord.Annotations[annotationCephFSMountOptions])
				if err := validateSharedFilesystemMonitors(monitors); err != nil {
					return opennebula.Datastore{}, fmt.Errorf("invalid CephFS monitors on OpenNebulaDatastore %s: %w", dsRecord.Name, err)
				}
				if err := validateSharedFilesystemMountOptions(mountOptions); err != nil {
					return opennebula.Datastore{}, fmt.Errorf("invalid CephFS mount options on OpenNebulaDatastore %s: %w", dsRecord.Name, err)
				}
				return opennebula.Datastore{
					ID:       datastoreID,
					Name:     dsRecord.Status.Name,
					Category: "FILE",
					Backend:  "cephfs",
					CephFS: &opennebula.CephFSDatastoreAttributes{
						Monitors:     monitors,
						MountOptions: mountOptions,
					},
				}, nil
			}
		}
	}

	if ns != nil && ns.sharedFilesystemRecovery != nil && ns.sharedFilesystemRecovery.store != nil {
		if sessions, err := ns.sharedFilesystemRecovery.store.List(); err == nil {
			for _, existing := range sessions {
				meta, decErr := opennebula.DecodeSharedVolumeID(existing.VolumeID)
				if decErr != nil || meta.DatastoreID != datastoreID || len(existing.Monitors) == 0 {
					continue
				}
				if validateSharedFilesystemMonitors(existing.Monitors) != nil {
					continue
				}
				return opennebula.Datastore{
					ID:       datastoreID,
					Category: "FILE",
					Backend:  "cephfs",
					CephFS: &opennebula.CephFSDatastoreAttributes{
						Monitors: append([]string(nil), existing.Monitors...),
					},
				}, nil
			}
		}
	}

	if ns != nil && ns.Driver != nil && ns.Driver.kubeRuntime != nil && ns.Driver.kubeRuntime.enabled && ns.Driver.kubeRuntime.client != nil {
		if pvs, err := ns.Driver.kubeRuntime.client.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{}); err == nil {
			driverName := ns.configuredDriverName()
			for _, pv := range pvs.Items {
				if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != driverName {
					continue
				}
				meta, decErr := opennebula.DecodeSharedVolumeID(pv.Spec.CSI.VolumeHandle)
				if decErr != nil || meta.DatastoreID != datastoreID {
					continue
				}
				monitors := splitCSV(pv.Spec.CSI.VolumeAttributes[sharedPublishContextCephFSMonitors])
				if len(monitors) == 0 || validateSharedFilesystemMonitors(monitors) != nil {
					continue
				}
				mountOptions := splitCSV(pv.Spec.CSI.VolumeAttributes[sharedPublishContextCephFSMounts])
				if validateSharedFilesystemMountOptions(mountOptions) != nil {
					mountOptions = nil
				}
				return opennebula.Datastore{
					ID:       datastoreID,
					Category: "FILE",
					Backend:  "cephfs",
					CephFS: &opennebula.CephFSDatastoreAttributes{
						Monitors:     monitors,
						MountOptions: mountOptions,
					},
				}, nil
			}
		}
	}

	if ns != nil && ns.Driver != nil {
		endpoint, endpointOK := ns.Driver.PluginConfig.GetString(config.OpenNebulaRPCEndpointVar)
		credentials, credentialsOK := ns.Driver.PluginConfig.GetString(config.OpenNebulaCredentialsVar)
		if endpointOK && credentialsOK && strings.TrimSpace(endpoint) != "" && strings.TrimSpace(credentials) != "" {
			client := opennebula.NewClient(opennebula.OpenNebulaConfig{
				Endpoint:    endpoint,
				Credentials: credentials,
			})
			pool, err := goca.NewController(client.Client).Datastores().InfoContext(ctx)
			if err != nil {
				return opennebula.Datastore{}, err
			}

			selection := opennebula.DatastoreSelectionConfig{
				Identifiers:  []string{fmt.Sprintf("%d", datastoreID)},
				AllowedTypes: []string{"cephfs"},
			}
			resolved, err := opennebula.ResolveDatastores(pool.Datastores, selection)
			if err != nil {
				return opennebula.Datastore{}, err
			}
			if len(resolved) == 0 {
				return opennebula.Datastore{}, fmt.Errorf("datastore %d was not resolved", datastoreID)
			}
			return resolved[0], nil
		}
	}

	return opennebula.Datastore{}, fmt.Errorf("CephFS monitor metadata for datastore %d is unavailable from Kubernetes OpenNebulaDatastore CRs or node sessions, and ONE_AUTH is not configured", datastoreID)
}

func parseMonitorsFromKernelMountDevice(device string) []string {
	prefix, _, ok := strings.Cut(strings.TrimSpace(device), ":/")
	if !ok || prefix == "" {
		return nil
	}
	parts := strings.Split(prefix, ",")
	monitors := make([]string, 0, len(parts))
	for _, part := range parts {
		trimmed := strings.TrimSpace(part)
		if trimmed != "" {
			monitors = append(monitors, trimmed)
		}
	}
	if err := validateSharedFilesystemMonitors(monitors); err != nil {
		return nil
	}
	return monitors
}

func (ns *NodeServer) acquireSharedFilesystemOperationLock(volumeID string) func() {
	if ns == nil || ns.Driver == nil || ns.Driver.operationLocks == nil {
		return func() {}
	}
	return ns.Driver.operationLocks.Acquire("sharedfs:" + strings.TrimSpace(volumeID))
}

func (ns *NodeServer) handleDisconnectedSharedFilesystemPath(volumeID, volumePath string, err error) error {
	if ns != nil && ns.Driver != nil {
		ns.Driver.metrics.RecordCephFSSubvolume("stale_mount_detected", "failure")
		if ns.sharedFilesystemRecovery != nil {
			ns.sharedFilesystemRecovery.enqueue(volumeID, "volume_stats")
		}
	}
	return nodeErrorReason(status.Errorf(codes.FailedPrecondition, "stale CephFS mount detected at %s: %v; restage the volume to recover", volumePath, err), "cephfs_mount_stale")
}

func (ns *NodeServer) recordSharedFilesystemSession(session sharedFilesystemSession) error {
	if ns == nil || ns.sharedFilesystemRecovery == nil {
		return fmt.Errorf("shared filesystem session store is unavailable")
	}
	return ns.sharedFilesystemRecovery.store.Save(session)
}

func (ns *NodeServer) deleteSharedFilesystemSession(volumeID string) error {
	if ns == nil || ns.sharedFilesystemRecovery == nil {
		return fmt.Errorf("shared filesystem session store is unavailable")
	}
	return ns.sharedFilesystemRecovery.store.Delete(volumeID)
}

func (ns *NodeServer) ensureSharedFilesystemSessionForPublish(ctx context.Context, req *csi.NodePublishVolumeRequest) error {
	if ns == nil || ns.sharedFilesystemRecovery == nil || req == nil {
		return nil
	}
	volumeID := strings.TrimSpace(req.GetVolumeId())
	if volumeID == "" {
		return nil
	}

	session, exists, err := ns.sharedFilesystemRecovery.store.Load(volumeID)
	if err != nil {
		return err
	}
	if exists {
		if session.Unstaging {
			return fmt.Errorf("volume is being unstaged")
		}
		if session.StagingTargetPath != req.GetStagingTargetPath() {
			return fmt.Errorf("staging path differs from persisted session")
		}
		if requested := firstNonEmpty(req.GetPublishContext()[sharedPublishContextCephFSMounter], req.GetVolumeContext()[storageClassParamCephFSMounter]); requested != "" {
			if mounter, err := normalizeSharedFilesystemMounter(requested); err != nil || mounter != session.Mounter {
				return status.Error(codes.FailedPrecondition, "CephFS mounter differs from persisted session; complete unstage first")
			}
		}
		infos, err := ns.sharedFS.mountInfo()
		if err != nil {
			return err
		}
		for _, stage := range infos {
			if stage.MountPoint == session.StagingTargetPath {
				if err := verifyStageSource(ctx, session, stage); err != nil {
					return err
				}
			}
		}
		if err := ns.pruneSharedFilesystemUnpublishedTargets(ctx, &session); err != nil {
			return err
		}
		if ns.Driver.featureGates.CephFSStrictNodeBinding {
			if err := ns.verifySharedFilesystemTargetMode(volumeID, req.GetTargetPath(), false); err != nil {
				return err
			}
			return ns.verifySharedSessionBindings(ctx, &session, req.GetTargetPath(), req.GetVolumeContext())
		}
		return nil
	}

	session, ok, err := ns.sharedFilesystemSessionFromPublishRequest(req)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("cannot reconstruct session from publish request")
	}
	if session.Mounter == sharedFilesystemMounterKernel {
		infos, err := ns.sharedFS.mountInfo()
		if err != nil {
			return err
		}
		stage, err := localDiskMountAt(infos, session.StagingTargetPath)
		if err != nil {
			return err
		}
		if stage != nil {
			opts := append(slices.Clone(stage.MountOptions), stage.SuperOptions...)
			if err := mergeKernelPolicy(&session, opts); err != nil {
				return err
			}
			if err := verifyStageSource(ctx, session, *stage); err != nil {
				return err
			}
			session.ResolvedMonitors = parseMonitorsFromKernelMountDevice(stage.Source)
		}
		if err := ns.restoreKernelPolicy(ctx, &session); err != nil {
			return err
		}
		if err := validateSharedFilesystemSession(session); err != nil {
			return err
		}
	}
	session.PublishedTargets, err = ns.discoverSharedFilesystemTargets(volumeID, session.StagingTargetPath)
	if err != nil {
		return err
	}
	if _, err := ns.replaySharedFilesystemUnpublish(ctx, &session); err != nil {
		return err
	}
	if err := ns.verifySharedFilesystemSession(ctx, session); err != nil {
		return err
	}
	targetPath := req.GetTargetPath()
	if err := ns.verifySharedFilesystemTargetMode(volumeID, targetPath, false); err != nil {
		return err
	}
	if err := ns.verifySharedSessionBindings(ctx, &session, targetPath, req.GetVolumeContext()); err != nil {
		return err
	}
	return ns.sharedFilesystemRecovery.store.Save(session)
}

func (ns *NodeServer) sharedFilesystemSessionFromPublishRequest(req *csi.NodePublishVolumeRequest) (sharedFilesystemSession, bool, error) {
	if req == nil {
		return sharedFilesystemSession{}, false, nil
	}
	stagingTargetPath := strings.TrimSpace(req.GetStagingTargetPath())
	publishContext := req.GetPublishContext()
	monitors := splitCSV(publishContext[sharedPublishContextCephFSMonitors])
	fsName := strings.TrimSpace(publishContext[sharedPublishContextCephFSFSName])
	subpath := strings.TrimSpace(publishContext[sharedPublishContextCephFSSubpath])
	if stagingTargetPath == "" || len(monitors) == 0 || fsName == "" || subpath == "" {
		return sharedFilesystemSession{}, false, nil
	}

	mounterName, err := normalizeSharedFilesystemMounter(firstNonEmpty(
		publishContext[sharedPublishContextCephFSMounter],
		req.GetVolumeContext()[storageClassParamCephFSMounter],
	))
	if err != nil {
		return sharedFilesystemSession{}, false, err
	}
	if mountPoint, mounted, err := ns.mountPointForPath(stagingTargetPath); err == nil && mounted {
		actual := sharedFilesystemMounterFromMountType(mountPoint.Type)
		if firstNonEmpty(publishContext[sharedPublishContextCephFSMounter], req.GetVolumeContext()[storageClassParamCephFSMounter]) != "" && actual != mounterName {
			return sharedFilesystemSession{}, false, fmt.Errorf("CephFS stage mounter mismatch")
		}
		mounterName = actual
	}

	keyringPath := sharedCephFSKeyringPath(stagingTargetPath)
	userID := sharedFilesystemUserIDFromKeyring(keyringPath)
	if userID == "" {
		return sharedFilesystemSession{}, false, nil
	}

	session := sharedFilesystemSession{
		VolumeID:          req.GetVolumeId(),
		Mounter:           mounterName,
		UserID:            userID,
		StagingTargetPath: stagingTargetPath,
		Monitors:          monitors,
		FSName:            fsName,
		Subpath:           subpath,
		StageMountOptions: sharedFilesystemStageMountOptionsFromPublishRequest(req),
		KeyringPath:       keyringPath,
		SecretFilePath:    sharedCephFSSecretPath(stagingTargetPath),
	}
	if err := validateSharedFilesystemSession(session); err != nil {
		return sharedFilesystemSession{}, false, status.Error(codes.InvalidArgument, err.Error())
	}
	return session, true, nil
}

func sharedFilesystemStageMountOptionsFromPublishRequest(req *csi.NodePublishVolumeRequest) []string {
	if req == nil {
		return nil
	}
	options := splitCSV(req.GetPublishContext()[sharedPublishContextCephFSMounts])
	if capability := req.GetVolumeCapability(); capability != nil && capability.GetMount() != nil {
		for _, flag := range capability.GetMount().GetMountFlags() {
			options = append(options, splitCSV(flag)...)
		}
	}
	if localDiskReaderOnly(req.GetVolumeCapability()) || strings.EqualFold(strings.TrimSpace(req.GetPublishContext()[sharedPublishContextCephFSReadonly]), "true") {
		options = append(slices.DeleteFunc(options, func(o string) bool { return o == "rw" }), "ro")
	}
	return canonicalStageOptions(options)
}

func (ns *NodeServer) updateSharedFilesystemPublishedTarget(ctx context.Context, volumeID string, target sharedFilesystemPublishedTarget, volumeContext map[string]string) error {
	store := ns.sharedFilesystemRecovery.store
	session, exists, err := store.Load(volumeID)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("shared filesystem session is missing")
	}
	targets := make([]sharedFilesystemPublishedTarget, 0, len(session.PublishedTargets)+1)
	replacingActive := false
	for _, existing := range session.PublishedTargets {
		if existing.TargetPath != target.TargetPath {
			targets = append(targets, existing)
		} else {
			replacingActive = true
			target.OrdinaryBinding = existing.OrdinaryBinding
		}
	}
	var priorRetirement *sharedFilesystemPublishedTarget
	if session.tracksRetiredTargets() {
		for i := range session.UnpublishedTargets {
			retired := &session.UnpublishedTargets[i]
			if retired.TargetPath == target.TargetPath {
				if replacingActive || priorRetirement != nil {
					return fmt.Errorf("conflicting retirement records for CephFS target %s", target.TargetPath)
				}
				priorRetirement = retired
				target.OrdinaryBinding = retired.OrdinaryBinding
			}
		}
	}
	infos, err := ns.sharedFS.mountInfo()
	if err != nil {
		return err
	}
	// Publish intent precedes the bind. Capture the verified source
	// superblock, never an existing, potentially stale target.
	stage, err := localDiskMountAt(infos, session.StagingTargetPath)
	if err != nil || stage == nil {
		return fmt.Errorf("cannot identify publish stage")
	}
	target.MountIdentity = sharedBindIdentity(*stage)
	session.PublishedTargets = append(targets, target)
	if err := ns.verifySharedSessionBindings(ctx, &session, target.TargetPath, volumeContext); err != nil {
		if ns.Driver.featureGates.CephFSStrictNodeBinding {
			return err
		}
		return status.Errorf(codes.FailedPrecondition, "cannot verify CephFS publish target bindings: %v", err)
	}
	published := &session.PublishedTargets[len(targets)]
	binding := published.OrdinaryBinding
	if binding != nil && (priorRetirement == nil || priorRetirement.OrdinaryBinding == nil) {
		pending, err := store.isUnpublished(volumeID, target.TargetPath)
		if err != nil {
			return err
		}
		if pending {
			published.OrdinaryBinding = nil
		}
	}
	session.UnpublishedTargets = removeSharedFilesystemTarget(session.UnpublishedTargets, target.TargetPath)
	if err := ns.recordSharedFilesystemSession(session); err != nil {
		return err
	}
	if err := store.setUnpublishIntent(volumeID, target.TargetPath, false); err != nil {
		return err
	}
	if published.OrdinaryBinding != binding {
		published.OrdinaryBinding = binding
		return ns.recordSharedFilesystemSession(session)
	}
	return nil
}

func (ns *NodeServer) removeSharedFilesystemPublishedTarget(volumeID, targetPath string) error {
	session, exists, err := ns.sharedFilesystemRecovery.store.Load(volumeID)
	if err != nil || !exists {
		return err
	}
	for _, target := range session.PublishedTargets {
		if target.TargetPath == targetPath {
			if err := session.rememberUnpublishedTarget(target); err != nil {
				return err
			}
			session.PublishedTargets = removeSharedFilesystemTarget(session.PublishedTargets, targetPath)
			return ns.recordSharedFilesystemSession(session)
		}
	}
	if !session.tracksRetiredTargets() {
		return nil
	}
	for _, retired := range session.UnpublishedTargets {
		if retired.TargetPath == targetPath {
			return nil
		}
	}
	if err := session.rememberUnpublishedTarget(sharedFilesystemPublishedTarget{TargetPath: targetPath}); err != nil {
		return err
	}
	return ns.recordSharedFilesystemSession(session)
}

func (session sharedFilesystemSession) tracksRetiredTargets() bool {
	metadata, err := opennebula.DecodeSharedVolumeID(session.VolumeID)
	return err == nil && metadata.Mode == opennebula.SharedVolumeModeStatic
}

func (session *sharedFilesystemSession) rememberUnpublishedTarget(target sharedFilesystemPublishedTarget) error {
	if !session.tracksRetiredTargets() {
		return nil
	}
	for _, retired := range session.UnpublishedTargets {
		if retired.TargetPath == target.TargetPath {
			return fmt.Errorf("conflicting retirement records for CephFS target %s", target.TargetPath)
		}
	}
	session.UnpublishedTargets = append(session.UnpublishedTargets, target)
	return nil
}

func removeSharedFilesystemTarget(targets []sharedFilesystemPublishedTarget, targetPath string) []sharedFilesystemPublishedTarget {
	remaining := targets[:0]
	for _, target := range targets {
		if target.TargetPath != targetPath {
			remaining = append(remaining, target)
		}
	}
	return remaining
}

func normalizeSharedFilesystemPublishedTargets(targets []sharedFilesystemPublishedTarget) []sharedFilesystemPublishedTarget {
	if len(targets) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(targets))
	normalized := make([]sharedFilesystemPublishedTarget, 0, len(targets))
	for _, target := range targets {
		target.TargetPath = strings.TrimSpace(target.TargetPath)
		if target.TargetPath == "" {
			continue
		}
		if _, ok := seen[target.TargetPath]; ok {
			continue
		}
		target.MountOptions = uniqueStrings(target.MountOptions)
		seen[target.TargetPath] = struct{}{}
		normalized = append(normalized, target)
	}
	sort.Slice(normalized, func(i, j int) bool {
		return normalized[i].TargetPath < normalized[j].TargetPath
	})
	return normalized
}

// Preserve the last choice in each mutually exclusive option family.
func canonicalStageOptions(options []string) []string {
	families := map[string]string{"ro": "rw", "noexec": "exec", "nosuid": "suid", "nodev": "dev", "strictatime": "atime", "relatime": "atime", "noatime": "atime", "nodiratime": "diratime", "async": "sync"}
	seen := map[string]bool{}
	var out []string
	for i := len(options) - 1; i >= 0; i-- {
		o := options[i]
		key := o
		if family, ok := families[o]; ok {
			key = family
		}
		if k, _, ok := strings.Cut(o, "="); ok && (k == "ms_mode" || k == "recover_session") {
			key = k
		}
		if !seen[key] {
			out = append(out, o)
			seen[key] = true
		}
	}
	slices.Reverse(out)
	return out
}

// Never persist kernel-generated Ceph options (including credentials).
func sharedStageOptionsFromMount(point mount.MountPoint) []string {
	var opts []string
	for _, o := range point.Opts {
		switch o {
		case "ro", "strictatime", "noatime", "nodiratime", "relatime", "nosuid", "nodev", "noexec", "sync", "dirsync":
			opts = append(opts, o)
		default:
			if strings.HasPrefix(o, "ms_mode=") || strings.HasPrefix(o, "recover_session=") {
				opts = append(opts, o)
			}
		}
	}
	return canonicalStageOptions(opts)
}

func sharedFilesystemMountOptionsFromMountPoint(mountPoint mount.MountPoint) []string {
	options := make([]string, 0, len(mountPoint.Opts))
	for _, option := range mountPoint.Opts {
		trimmed := strings.TrimSpace(option)
		switch trimmed {
		case "", "bind", "rw", "defaults":
			continue
		default:
			options = append(options, trimmed)
		}
	}
	return uniqueStrings(options)
}

func normalizeSharedFilesystemMounter(raw string) (sharedFilesystemMounter, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", string(sharedFilesystemMounterFuse):
		return sharedFilesystemMounterFuse, nil
	case string(sharedFilesystemMounterKernel):
		return sharedFilesystemMounterKernel, nil
	default:
		return "", fmt.Errorf("unsupported CephFS mounter %q", raw)
	}
}

func sharedFilesystemMounterFromMountType(fsType string) sharedFilesystemMounter {
	switch strings.ToLower(strings.TrimSpace(fsType)) {
	case "ceph":
		return sharedFilesystemMounterKernel
	default:
		return sharedFilesystemMounterFuse
	}
}

func sharedFilesystemStageMountOptions(req *csi.NodeStageVolumeRequest) []string {
	publishContext := req.GetPublishContext()
	options := splitCSV(publishContext[sharedPublishContextCephFSMounts])
	if capability := req.GetVolumeCapability(); capability != nil && capability.GetMount() != nil {
		for _, flag := range capability.GetMount().GetMountFlags() {
			options = append(options, splitCSV(flag)...)
		}
	}
	if localDiskReaderOnly(req.GetVolumeCapability()) || strings.EqualFold(strings.TrimSpace(publishContext[sharedPublishContextCephFSReadonly]), "true") {
		options = append(slices.DeleteFunc(options, func(o string) bool { return o == "rw" }), "ro")
	}
	return canonicalStageOptions(options)
}

func sharedFilesystemBindMountOptions(req *csi.NodePublishVolumeRequest) []string {
	options := make([]string, 0, 4)
	if capability := req.GetVolumeCapability(); capability != nil && capability.GetMount() != nil {
		for _, flags := range capability.GetMount().GetMountFlags() {
			for _, option := range splitCSV(flags) {
				// The CSI readonly field is authoritative even when mount flags
				// contain rw, including inside a comma-separated option string.
				if req.GetReadonly() && (option == "ro" || option == "rw") {
					continue
				}
				options = append(options, option)
			}
		}
	}
	if req.GetReadonly() {
		options = append(options, "ro")
	}
	// Keep the final occurrence of each option. Deduplicating the first ro in
	// ro,rw,ro would change the effective permission when the intent is saved.
	last := make(map[string]int, len(options))
	for i, option := range options {
		last[option] = i
	}
	result := make([]string, 0, len(last))
	for i, option := range options {
		if last[option] == i {
			result = append(result, option)
		}
	}
	return result
}

func sharedFilesystemSessionFromStageRequest(req *csi.NodeStageVolumeRequest) (sharedFilesystemSession, error) {
	mounterName, err := normalizeSharedFilesystemMounter(firstNonEmpty(
		req.GetPublishContext()[sharedPublishContextCephFSMounter],
		req.GetVolumeContext()[storageClassParamCephFSMounter],
	))
	if err != nil {
		return sharedFilesystemSession{}, status.Error(codes.InvalidArgument, err.Error())
	}

	publishContext := req.GetPublishContext()
	monitors := splitCSV(publishContext[sharedPublishContextCephFSMonitors])
	fsName := strings.TrimSpace(publishContext[sharedPublishContextCephFSFSName])
	subpath := strings.TrimSpace(publishContext[sharedPublishContextCephFSSubpath])
	if len(monitors) == 0 || fsName == "" || subpath == "" {
		return sharedFilesystemSession{}, status.Error(codes.InvalidArgument, "CephFS publish context is incomplete")
	}

	secrets := req.GetSecrets()
	userID := strings.TrimSpace(secrets[sharedNodeStageSecretUserIDKey])
	if userID == "" {
		return sharedFilesystemSession{}, status.Errorf(codes.InvalidArgument, "CephFS node staging requires secret key %q", sharedNodeStageSecretUserIDKey)
	}

	stagingTargetPath := req.GetStagingTargetPath()
	session := sharedFilesystemSession{
		VolumeID:          req.GetVolumeId(),
		Mounter:           mounterName,
		UserID:            userID,
		StagingTargetPath: stagingTargetPath,
		Monitors:          monitors,
		FSName:            fsName,
		Subpath:           subpath,
		StageMountOptions: sharedFilesystemStageMountOptions(req),
		KeyringPath:       sharedCephFSKeyringPath(stagingTargetPath),
		SecretFilePath:    sharedCephFSSecretPath(stagingTargetPath),
	}
	if err := validateSharedFilesystemSession(session); err != nil {
		return sharedFilesystemSession{}, status.Error(codes.InvalidArgument, err.Error())
	}
	return session, nil
}

func sharedFilesystemTargetFromPublishRequest(req *csi.NodePublishVolumeRequest) sharedFilesystemPublishedTarget {
	return sharedFilesystemPublishedTarget{
		TargetPath:   req.GetTargetPath(),
		MountOptions: sharedFilesystemBindMountOptions(req),
	}
}

func sharedCephFSKeyringPath(stagingTargetPath string) string {
	return filepath.Join(sharedCephFSKeyringDir(stagingTargetPath), sharedCephFSKeyringFile)
}

func sharedCephFSSecretPath(stagingTargetPath string) string {
	return filepath.Join(sharedCephFSKeyringDir(stagingTargetPath), sharedCephFSSecretFile)
}

func sharedCephFSConfPath(stagingTargetPath string) string {
	return filepath.Join(sharedCephFSKeyringDir(stagingTargetPath), sharedCephFSConfFile)
}

func ensureSharedFilesystemCephConf(stagingTargetPath string) (string, error) {
	keyringDir := sharedCephFSKeyringDir(stagingTargetPath)
	if err := os.MkdirAll(keyringDir, 0o700); err != nil {
		return "", status.Errorf(codes.Internal, "failed to create CephFS config directory: %v", err)
	}
	confPath := sharedCephFSConfPath(stagingTargetPath)
	if _, err := os.Stat(confPath); err == nil {
		return confPath, nil
	}
	contents := []byte("[global]\n")
	if err := durableSharedFilesystemWrite(confPath, contents); err != nil {
		return "", status.Errorf(codes.Internal, "failed to write CephFS config file: %v", err)
	}
	return confPath, nil
}

func ensureSharedFilesystemCredentials(stagingTargetPath, userID, userKey string) (string, string, error) {
	if err := validateSharedFilesystemUserID(userID); err != nil {
		return "", "", status.Error(codes.InvalidArgument, err.Error())
	}
	if err := validateSharedFilesystemUserKey(userKey); err != nil {
		return "", "", status.Error(codes.InvalidArgument, err.Error())
	}
	keyringDir := sharedCephFSKeyringDir(stagingTargetPath)
	if err := os.MkdirAll(keyringDir, 0o700); err != nil {
		return "", "", status.Errorf(codes.Internal, "failed to create CephFS credential directory: %v", err)
	}

	keyringPath := sharedCephFSKeyringPath(stagingTargetPath)
	keyringContents := []byte("[client." + userID + "]\n\tkey = " + userKey + "\n")
	if err := durableSharedFilesystemWrite(keyringPath, keyringContents); err != nil {
		return "", "", status.Errorf(codes.Internal, "failed to write CephFS keyring file: %v", err)
	}

	secretPath := sharedCephFSSecretPath(stagingTargetPath)
	if err := durableSharedFilesystemWrite(secretPath, []byte(userKey+"\n")); err != nil {
		return "", "", status.Errorf(codes.Internal, "failed to write CephFS secret file: %v", err)
	}

	return keyringPath, secretPath, nil
}

func validateSharedFilesystemSession(session sharedFilesystemSession) error {
	if err := validateSharedFilesystemUserID(session.UserID); err != nil {
		return err
	}
	if err := validateSharedFilesystemFSName(session.FSName); err != nil {
		return err
	}
	if err := validateSharedFilesystemSubpath(session.Subpath); err != nil {
		return err
	}
	if err := validateSharedFilesystemMonitors(session.Monitors); err != nil {
		return err
	}
	return validateSharedFilesystemMountOptions(session.StageMountOptions)
}

func hasControlOrWhitespace(value string) bool {
	for _, r := range value {
		if r < 0x20 || r == 0x7f || unicode.IsSpace(r) {
			return true
		}
	}
	return false
}

func validateSharedFilesystemUserID(userID string) error {
	if userID == "" {
		return fmt.Errorf("CephFS userID is required")
	}
	if strings.HasPrefix(userID, "-") || hasControlOrWhitespace(userID) || strings.ContainsAny(userID, ",=[]@/\\;\"") {
		return fmt.Errorf("invalid CephFS userID %q", userID)
	}
	return nil
}

func validateSharedFilesystemUserKey(userKey string) error {
	if userKey == "" {
		return fmt.Errorf("CephFS userKey is required")
	}
	if hasControlOrWhitespace(userKey) || strings.Contains(userKey, ",") {
		return fmt.Errorf("invalid CephFS userKey")
	}
	return nil
}

func validateSharedFilesystemFSName(fsName string) error {
	if fsName == "" {
		return fmt.Errorf("CephFS filesystem name is required")
	}
	if strings.HasPrefix(fsName, "-") || hasControlOrWhitespace(fsName) || strings.ContainsAny(fsName, ",=/\\@:;") {
		return fmt.Errorf("invalid CephFS filesystem name %q", fsName)
	}
	return nil
}

func validateSharedFilesystemSubpath(subpath string) error {
	if subpath == "" || !strings.HasPrefix(subpath, "/") {
		return fmt.Errorf("CephFS subpath %q must be an absolute path", subpath)
	}
	if hasControlOrWhitespace(subpath) || strings.ContainsAny(subpath, ",;\\") {
		return fmt.Errorf("invalid CephFS subpath %q", subpath)
	}
	for _, segment := range strings.Split(subpath, "/") {
		if segment == ".." {
			return fmt.Errorf("CephFS subpath %q must not contain parent traversal", subpath)
		}
	}
	return nil
}

func validateSharedFilesystemMonitors(monitors []string) error {
	if len(monitors) == 0 {
		return fmt.Errorf("CephFS monitors are required")
	}
	for _, mon := range monitors {
		if mon == "" || strings.HasPrefix(mon, "-") || hasControlOrWhitespace(mon) || strings.ContainsAny(mon, ",/=;") {
			return fmt.Errorf("invalid CephFS monitor %q", mon)
		}
	}
	return nil
}

func validateSharedFilesystemMountOptions(options []string) error {
	for _, option := range options {
		if option == "" || strings.HasPrefix(option, "-") || hasControlOrWhitespace(option) || strings.ContainsAny(option, ",;") {
			name, _, _ := strings.Cut(option, "=")
			return fmt.Errorf("invalid CephFS mount option %q", name)
		}
		key := strings.ToLower(strings.TrimSpace(option))
		if prefix, _, ok := strings.Cut(key, "="); ok {
			key = strings.TrimSpace(prefix)
		}
		switch key {
		case "ms_mode":
			switch option {
			case "ms_mode=secure", "ms_mode=crc", "ms_mode=legacy", "ms_mode=prefer-crc", "ms_mode=prefer-secure":
			default:
				return fmt.Errorf("invalid CephFS ms_mode")
			}
		case "recover_session":
			if option != "recover_session=clean" && option != "recover_session=no" {
				return fmt.Errorf("invalid CephFS recover_session")
			}
		case "key", "source", "secret", "secretfile", "mon_addr", "keyring", "conf", "name", "fs", "mds_namespace", "client_mountpoint", "client_fs":
			return fmt.Errorf("disallowed CephFS mount option %q", key)
		}
	}
	return nil
}

func sharedFilesystemUserIDFromKeyring(keyringPath string) string {
	payload, err := os.ReadFile(keyringPath)
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(string(payload), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "[client.") && strings.HasSuffix(line, "]") {
			return strings.TrimSuffix(strings.TrimPrefix(line, "[client."), "]")
		}
	}
	return ""
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func sharedFilesystemKernelSupported() error {
	supported, err := hostSupportsCephKernelClient(sharedFilesystemProcFilesystemsPath)
	if err != nil {
		return err
	}
	if !supported {
		return fmt.Errorf("host kernel does not expose CephFS client support in %s; on Omni/Talos this must come from the node image or system extensions", sharedFilesystemProcFilesystemsPath)
	}
	return nil
}

func hostSupportsCephKernelClient(procFilesystemsPath string) (bool, error) {
	payload, err := os.ReadFile(procFilesystemsPath)
	if err != nil {
		return false, err
	}
	for _, line := range strings.Split(string(payload), "\n") {
		fields := strings.Fields(strings.TrimSpace(line))
		if len(fields) == 0 {
			continue
		}
		if fields[len(fields)-1] == "ceph" {
			return true, nil
		}
	}
	return false, nil
}

func sharedFilesystemKernelMonitorOption(monitors []string) string {
	if len(monitors) == 0 {
		return ""
	}
	return strings.Join(uniqueStrings(monitors), "/")
}

func (ns *NodeServer) lockSharedFilesystemOperation(ctx context.Context, volumeID string) (context.Context, func(), error) {
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return ctx, nil, status.FromContextError(err).Err()
		}
		if release, ok := ns.Driver.operationLocks.TryAcquire("sharedfs:" + strings.TrimSpace(volumeID)); ok {
			ctx, release = fenceSharedFilesystemOperation(ctx, release, func() { ns.sharedFilesystemRecovery.enqueue(volumeID, "process_reaped") })
			return ctx, release, nil
		}
		select {
		case <-ctx.Done():
			return ctx, nil, status.FromContextError(ctx.Err()).Err()
		case <-ticker.C:
		}
	}
}
