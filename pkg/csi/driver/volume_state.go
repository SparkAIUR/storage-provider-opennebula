package driver

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"
)

const (
	volumeHistoryStateConfigMapName = "opennebula-csi-volume-history-state"
	volumeRepairStateConfigMapName  = "opennebula-csi-volume-repair-state"
	stateObjectVersion              = 1

	volumeHistoryEvidenceSourceObserved  = "observed"
	volumeHistoryEvidenceSourceBootstrap = "bootstrap_runtime_annotations"
)

type LocalDiskIdentity struct {
	Version              int                           `json:"version"`
	ObservedAt           time.Time                     `json:"observedAt,omitempty"`
	AssertedByController *LocalDiskControllerAssertion `json:"assertedByController,omitempty"`
	ObservedFromDevice   *LocalDiskObservedIdentity    `json:"observedFromDevice,omitempty"`

	LegacyDevicePath          string `json:"devicePath,omitempty"`
	LegacyDeviceSerial        string `json:"deviceSerial,omitempty"`
	LegacyFilesystemUUID      string `json:"filesystemUUID,omitempty"`
	LegacyFilesystemType      string `json:"filesystemType,omitempty"`
	LegacyPartitionUUID       string `json:"partitionUUID,omitempty"`
	LegacyOpenNebulaImageID   string `json:"openNebulaImageID,omitempty"`
	LegacyDiskTarget          string `json:"diskTarget,omitempty"`
	LegacyMountSourceIdentity string `json:"mountSourceIdentity,omitempty"`
}

type LocalDiskControllerAssertion struct {
	DeviceSerial      string `json:"deviceSerial,omitempty"`
	OpenNebulaImageID string `json:"openNebulaImageID,omitempty"`
	DiskTarget        string `json:"diskTarget,omitempty"`
}

type LocalDiskObservedBlockIdentity struct {
	DevicePath          string `json:"devicePath,omitempty"`
	ByIDPath            string `json:"byIDPath,omitempty"`
	DeviceSerial        string `json:"deviceSerial,omitempty"`
	MountSourceIdentity string `json:"mountSourceIdentity,omitempty"`
}

type LocalDiskObservedFilesystemIdentity struct {
	FilesystemUUID string `json:"filesystemUUID,omitempty"`
	FilesystemType string `json:"filesystemType,omitempty"`
	PartitionUUID  string `json:"partitionUUID,omitempty"`
}

type LocalDiskObservedIdentity struct {
	Block      *LocalDiskObservedBlockIdentity      `json:"block,omitempty"`
	Filesystem *LocalDiskObservedFilesystemIdentity `json:"filesystem,omitempty"`
}

type VolumeHistoryRecord struct {
	PendingPublishMove           *pendingPublishMove       `json:"pendingPublishMove,omitempty"`
	LastPublishMoveReceipt       string                    `json:"lastPublishMoveReceipt,omitempty"`
	PendingReplacementAttach     *replacementAttachAttempt `json:"pendingReplacementAttach,omitempty"`
	Version                      int                       `json:"version"`
	VolumeID                     string                    `json:"volumeID"`
	PVName                       string                    `json:"pvName,omitempty"`
	PVCNamespace                 string                    `json:"pvcNamespace,omitempty"`
	PVCName                      string                    `json:"pvcName,omitempty"`
	Backend                      string                    `json:"backend,omitempty"`
	DatastoreID                  int                       `json:"datastoreID,omitempty"`
	DatastoreName                string                    `json:"datastoreName,omitempty"`
	RestartOptimization          string                    `json:"restartOptimization,omitempty"`
	EvidenceSource               string                    `json:"evidenceSource,omitempty"`
	Bootstrapped                 bool                      `json:"bootstrapped,omitempty"`
	BootstrappedAt               time.Time                 `json:"bootstrappedAt,omitempty"`
	BootstrappedFields           []string                  `json:"bootstrappedFields,omitempty"`
	LastSuccessfulNodeName       string                    `json:"lastSuccessfulNodeName,omitempty"`
	LastSuccessfulNodeUID        string                    `json:"lastSuccessfulNodeUID,omitempty"`
	LastSuccessfulOpenNebulaVMID int                       `json:"lastSuccessfulOpenNebulaVMID,omitempty"`
	LastSuccessfulImageID        int                       `json:"lastSuccessfulImageID,omitempty"`
	LastSuccessfulDiskID         *int                      `json:"lastSuccessfulDiskID,omitempty"`
	LastSuccessfulTarget         string                    `json:"lastSuccessfulTarget,omitempty"`
	LastSuccessfulDeviceSerial   string                    `json:"lastSuccessfulDeviceSerial,omitempty"`
	LastSuccessfulPublishTime    time.Time                 `json:"lastSuccessfulPublishTime,omitempty"`
	LastSuccessfulStageTime      time.Time                 `json:"lastSuccessfulStageTime,omitempty"`
	LastSafeDetachNodeName       string                    `json:"lastSafeDetachNodeName,omitempty"`
	LastSafeDetachTime           time.Time                 `json:"lastSafeDetachTime,omitempty"`
	LastHealthyIdentity          *LocalDiskIdentity        `json:"lastHealthyIdentity,omitempty"`
}

type VolumeRepairState struct {
	Version                 int                `json:"version"`
	VolumeID                string             `json:"volumeID"`
	Classification          string             `json:"classification"`
	Reason                  string             `json:"reason,omitempty"`
	Message                 string             `json:"message,omitempty"`
	RequestedNode           string             `json:"requestedNode,omitempty"`
	LastKnownNodeName       string             `json:"lastKnownNodeName,omitempty"`
	LastKnownNodeUID        string             `json:"lastKnownNodeUID,omitempty"`
	LastKnownOpenNebulaVMID int                `json:"lastKnownOpenNebulaVMID,omitempty"`
	LastKnownImageID        int                `json:"lastKnownImageID,omitempty"`
	LastKnownDiskID         int                `json:"lastKnownDiskID,omitempty"`
	LastKnownTarget         string             `json:"lastKnownTarget,omitempty"`
	LastKnownDeviceSerial   string             `json:"lastKnownDeviceSerial,omitempty"`
	EvidenceSource          string             `json:"evidenceSource,omitempty"`
	RecoveryToken           string             `json:"recoveryToken,omitempty"`
	FailureCount            int                `json:"failureCount"`
	FirstObservedAt         time.Time          `json:"firstObservedAt"`
	LastObservedAt          time.Time          `json:"lastObservedAt"`
	LastObservedIdentity    *LocalDiskIdentity `json:"lastObservedIdentity,omitempty"`
	LastHealthyIdentity     *LocalDiskIdentity `json:"lastHealthyIdentity,omitempty"`
	fromLocalDeviceReport   bool
	persistedRuntimeMarker  string
}

type volumeWriteLock struct {
	ch   chan struct{}
	refs int
}

type VolumeHistoryManager struct {
	mu         sync.RWMutex
	runtime    *KubeRuntime
	namespace  string
	entries    map[string]VolumeHistoryRecord
	writeLocks map[string]*volumeWriteLock
}

func NewVolumeHistoryManager(runtime *KubeRuntime, namespace string) *VolumeHistoryManager {
	if strings.TrimSpace(namespace) == "" {
		namespace = namespaceFromServiceAccount()
	}
	return &VolumeHistoryManager{
		runtime:   runtime,
		namespace: namespace,
		entries:   map[string]VolumeHistoryRecord{},
	}
}

func (m *VolumeHistoryManager) LoadFromConfigMap(ctx context.Context) error {
	if m == nil || m.runtime == nil || !m.runtime.enabled {
		return nil
	}
	cm, err := m.runtime.GetConfigMap(ctx, m.namespace, volumeHistoryStateConfigMapName)
	if err != nil {
		if errors.IsNotFound(err) {
			m.mu.Lock()
			m.entries = map[string]VolumeHistoryRecord{}
			m.mu.Unlock()
			return nil
		}
		return err
	}
	loaded := map[string]VolumeHistoryRecord{}
	for key, raw := range cm.Data {
		var state VolumeHistoryRecord
		if err := unmarshalAuthorityJSON(raw, &state); err != nil {
			klog.Warningf("failed to decode volume history state %s: %v", key, err)
			continue
		}
		if strings.TrimSpace(state.VolumeID) == "" {
			state.VolumeID = key
		}
		normalizeVolumeHistoryRecord(&state)
		loaded[state.VolumeID] = state
	}
	m.mu.Lock()
	m.entries = loaded
	m.mu.Unlock()
	return nil
}

func (m *VolumeHistoryManager) Get(volumeID string) (VolumeHistoryRecord, bool) {
	if m == nil || strings.TrimSpace(volumeID) == "" {
		return VolumeHistoryRecord{}, false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	state, ok := m.entries[strings.TrimSpace(volumeID)]
	return state, ok
}

func (m *VolumeHistoryManager) Upsert(ctx context.Context, volumeID string, mutate func(*VolumeHistoryRecord)) (VolumeHistoryRecord, error) {
	return m.upsert(ctx, volumeID, func(state *VolumeHistoryRecord) error {
		mutate(state)
		return nil
	})
}

func (m *VolumeHistoryManager) upsert(ctx context.Context, volumeID string, mutate func(*VolumeHistoryRecord) error) (VolumeHistoryRecord, error) {
	return m.updateHistory(ctx, volumeID, false, mutate)
}

func (m *VolumeHistoryManager) updateHistory(ctx context.Context, volumeID string, conditional bool, mutate func(*VolumeHistoryRecord) error) (VolumeHistoryRecord, error) {
	if m == nil || strings.TrimSpace(volumeID) == "" {
		return VolumeHistoryRecord{}, nil
	}
	volumeID = strings.TrimSpace(volumeID)
	release, err := m.lockWrite(ctx, volumeID)
	if err != nil {
		return VolumeHistoryRecord{}, err
	}
	defer release()
	apply := func(state *VolumeHistoryRecord) error {
		state.VolumeID = volumeID
		state.Version = stateObjectVersion
		if err := mutate(state); err != nil {
			return err
		}
		state.VolumeID = volumeID
		normalizeVolumeHistoryRecord(state)
		return nil
	}
	state, _ := m.Get(volumeID)
	if m.runtime == nil || !m.runtime.enabled {
		if err := apply(&state); err != nil {
			return state, err
		}
		m.mu.Lock()
		m.entries[volumeID] = state
		m.mu.Unlock()
		return state, nil
	}
	cmClient := m.runtime.client.CoreV1().ConfigMaps(m.namespace)
	update := func() error {
		cm, err := cmClient.Get(ctx, volumeHistoryStateConfigMapName, metav1.GetOptions{})
		missing := errors.IsNotFound(err)
		if err != nil && !missing {
			return err
		}
		if missing {
			cm = &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: volumeHistoryStateConfigMapName, Namespace: m.namespace}}
		}
		state = VolumeHistoryRecord{}
		if conditional {
			if missing || cm.ResourceVersion == "" {
				return fmt.Errorf("conditional volume history resource version is unavailable")
			}
			state, err = decodeAttachmentHistory(cm.Data[volumeID], volumeID)
			if err != nil {
				return err
			}
		} else if raw := strings.TrimSpace(cm.Data[volumeID]); raw != "" {
			if err := unmarshalAuthorityJSON(raw, &state); err != nil {
				return err
			}
		}
		if err := apply(&state); err != nil {
			return err
		}
		payload, err := json.Marshal(state)
		if err != nil {
			return err
		}
		if cm.Data == nil {
			cm.Data = map[string]string{}
		}
		cm.Data[volumeID] = string(payload)
		if missing {
			_, err = cmClient.Create(ctx, cm, metav1.CreateOptions{})
			if errors.IsAlreadyExists(err) {
				return errors.NewConflict(corev1.Resource("configmaps"), volumeHistoryStateConfigMapName, err)
			}
		} else {
			_, err = cmClient.Update(ctx, cm, metav1.UpdateOptions{})
		}
		return err
	}
	if conditional {
		err = update()
	} else {
		err = retryOnConflict(retry.DefaultRetry, update)
	}
	if err != nil {
		return state, err
	}
	m.mu.Lock()
	m.entries[volumeID] = state
	m.mu.Unlock()
	return state, nil
}

func (m *VolumeHistoryManager) lockWrite(ctx context.Context, volumeID string) (func(), error) {
	m.mu.Lock()
	if m.writeLocks == nil {
		m.writeLocks = make(map[string]*volumeWriteLock)
	}
	entry := m.writeLocks[volumeID]
	if entry == nil {
		entry = &volumeWriteLock{ch: make(chan struct{}, 1)}
		m.writeLocks[volumeID] = entry
	}
	entry.refs++
	m.mu.Unlock()

	releaseRef := func() {
		m.mu.Lock()
		entry.refs--
		if entry.refs <= 0 && m.writeLocks[volumeID] == entry {
			delete(m.writeLocks, volumeID)
		}
		m.mu.Unlock()
	}

	select {
	case entry.ch <- struct{}{}:
		return func() {
			<-entry.ch
			releaseRef()
		}, nil
	case <-ctx.Done():
		releaseRef()
		return nil, ctx.Err()
	}
}

func (m *VolumeHistoryManager) Clear(ctx context.Context, volumeID string) error {
	return m.clearUnlessRetained(ctx, volumeID, nil)
}

var errVolumeHistoryRetained = fmt.Errorf("volume history is retained")

// clearUnlessRetained deletes the durable record only when retain, evaluated
// under the record's write lock against the exact durable value, allows it.
// The delete is conditional on that same value, so a record replaced after
// the decision is never removed by a decision made for its predecessor.
func (m *VolumeHistoryManager) clearUnlessRetained(ctx context.Context, volumeID string, retain func(VolumeHistoryRecord) bool) error {
	if m == nil || strings.TrimSpace(volumeID) == "" {
		return nil
	}
	volumeID = strings.TrimSpace(volumeID)
	release, err := m.lockWrite(ctx, volumeID)
	if err != nil {
		return err
	}
	defer release()
	if m.runtime != nil && m.runtime.enabled {
		cm, err := m.runtime.GetConfigMap(ctx, m.namespace, volumeHistoryStateConfigMapName)
		if err != nil && !errors.IsNotFound(err) {
			return err
		}
		if err == nil {
			if raw, present := cm.Data[volumeID]; present {
				history, err := decodeAttachmentHistory(raw, volumeID)
				if err != nil {
					return err
				}
				if history.PendingReplacementAttach != nil {
					return fmt.Errorf("replacement attachment holds volume history")
				}
				if retain != nil && retain(history) {
					return errVolumeHistoryRetained
				}
				if err := m.runtime.deleteConfigMapKeyIfCurrent(ctx, cm, volumeID, raw); err != nil {
					return err
				}
			}
		}
	}
	m.mu.Lock()
	delete(m.entries, volumeID)
	m.mu.Unlock()
	return nil
}

func (m *VolumeHistoryManager) RefreshEntry(ctx context.Context, volumeID string) error {
	if m == nil || m.runtime == nil || !m.runtime.enabled || strings.TrimSpace(volumeID) == "" {
		return nil
	}
	volumeID = strings.TrimSpace(volumeID)
	release, err := m.lockWrite(ctx, volumeID)
	if err != nil {
		return err
	}
	defer release()
	cm, err := m.runtime.GetConfigMap(ctx, m.namespace, volumeHistoryStateConfigMapName)
	if err != nil {
		if errors.IsNotFound(err) {
			m.mu.Lock()
			delete(m.entries, volumeID)
			m.mu.Unlock()
			return nil
		}
		return err
	}
	raw, present := cm.Data[volumeID]
	if !present {
		m.mu.Lock()
		delete(m.entries, volumeID)
		m.mu.Unlock()
		return nil
	}
	state, err := decodeAttachmentHistory(raw, volumeID)
	if err != nil {
		return err
	}
	normalizeVolumeHistoryRecord(&state)
	m.mu.Lock()
	m.entries[volumeID] = state
	m.mu.Unlock()
	return nil
}

func (m *VolumeHistoryManager) SeedFromRuntimeContext(ctx context.Context, volumeID string, runtimeCtx *VolumeRuntimeContext) (VolumeHistoryRecord, bool, error) {
	if m == nil || strings.TrimSpace(volumeID) == "" {
		return VolumeHistoryRecord{}, false, nil
	}
	volumeID = strings.TrimSpace(volumeID)
	existing, _ := m.Get(volumeID)
	if volumeHistoryHasObservedSuccess(existing) {
		return existing, false, nil
	}
	seed, ok := buildVolumeHistoryBootstrapEvidence(ctx, m.runtime, volumeID, runtimeCtx)
	if !ok {
		return existing, false, nil
	}
	merged, err := m.Upsert(ctx, volumeID, func(state *VolumeHistoryRecord) {
		if volumeHistoryHasObservedSuccess(*state) {
			return
		}
		mergeVolumeHistoryBootstrap(state, seed)
	})
	if err != nil {
		return merged, false, err
	}
	return merged, true, nil
}

func (m *VolumeHistoryManager) Snapshot() map[string]VolumeHistoryRecord {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	snapshot := make(map[string]VolumeHistoryRecord, len(m.entries))
	for key, state := range m.entries {
		snapshot[key] = state
	}
	return snapshot
}

type VolumeRepairStateManager struct {
	mu        sync.RWMutex
	runtime   *KubeRuntime
	namespace string
	entries   map[string]VolumeRepairState
}

func NewVolumeRepairStateManager(runtime *KubeRuntime, namespace string) *VolumeRepairStateManager {
	if strings.TrimSpace(namespace) == "" {
		namespace = namespaceFromServiceAccount()
	}
	return &VolumeRepairStateManager{
		runtime:   runtime,
		namespace: namespace,
		entries:   map[string]VolumeRepairState{},
	}
}

func (m *VolumeRepairStateManager) LoadFromConfigMap(ctx context.Context) error {
	if m == nil || m.runtime == nil || !m.runtime.enabled {
		return nil
	}
	cm, err := m.runtime.GetConfigMap(ctx, m.namespace, volumeRepairStateConfigMapName)
	if err != nil {
		if errors.IsNotFound(err) {
			m.mu.Lock()
			m.entries = map[string]VolumeRepairState{}
			m.mu.Unlock()
			return nil
		}
		return err
	}
	loaded := map[string]VolumeRepairState{}
	for key, raw := range cm.Data {
		var state VolumeRepairState
		if err := unmarshalAuthorityJSON(raw, &state); err != nil {
			klog.Warningf("failed to decode volume repair state %s: %v", key, err)
			continue
		}
		if strings.TrimSpace(state.VolumeID) == "" {
			state.VolumeID = key
		}
		if state.Classification == repairClassificationRuntimeAttachUnconfirmed {
			state.persistedRuntimeMarker = raw
		}
		state.Version = stateObjectVersion
		normalizeLocalDiskIdentity(state.LastObservedIdentity)
		normalizeLocalDiskIdentity(state.LastHealthyIdentity)
		loaded[state.VolumeID] = state
	}
	m.mu.Lock()
	m.entries = loaded
	m.mu.Unlock()
	return nil
}

func (m *VolumeRepairStateManager) Get(volumeID string) (VolumeRepairState, bool) {
	if m == nil || strings.TrimSpace(volumeID) == "" {
		return VolumeRepairState{}, false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	state, ok := m.entries[strings.TrimSpace(volumeID)]
	return state, ok
}

func localDeviceReportKeyNode(key, volumeID string) (string, bool) {
	node, matches := strings.CutSuffix(key, "."+sanitizeLocalDeviceReportKey(volumeID))
	return node, matches && len(validation.IsDNS1123Subdomain(node)) == 0
}

func localDeviceReportRoutesElsewhere(key, raw, volumeID string) (bool, error) {
	var identity struct {
		Node     string `json:"node"`
		VolumeID string `json:"volumeID"`
	}
	err := unmarshalAuthorityRoute(raw, &identity, "node", "volumeID")
	if stderrors.Is(err, errDuplicateAuthorityKey) {
		return false, err
	}
	identityIncomplete := strings.TrimSpace(identity.Node) == "" || strings.TrimSpace(identity.VolumeID) == ""
	keyTargetsVolume := volumeID != "" && strings.HasSuffix(key, "."+sanitizeLocalDeviceReportKey(volumeID))
	if volumeID != "" && identity.VolumeID != volumeID && (err != nil || identityIncomplete) && !keyTargetsVolume {
		node, handle, split := strings.Cut(key, ".")
		if split && handle != "" && len(validation.IsDNS1123Subdomain(node)) == 0 && len(validation.IsConfigMapKey(key)) == 0 {
			if err != nil {
				klog.Warningf("ignoring malformed unrelated node device report %s while checking volume %s: %v", key, volumeID, err)
			}
			return true, nil
		}
	}
	if err != nil {
		return false, err
	}
	if identityIncomplete || key != localDeviceReportKey(identity.Node, identity.VolumeID) {
		return false, fmt.Errorf("node device report identity is invalid")
	}
	if volumeID != "" && identity.VolumeID != volumeID {
		if key == localDeviceReportKey(identity.Node, volumeID) {
			return false, fmt.Errorf("node device report key is ambiguous")
		}
		return true, nil
	}
	return false, nil
}

func rejectLocalDeviceKeyCollision(ctx context.Context, runtime *KubeRuntime, key, volumeID string) error {
	if node, matches := localDeviceReportKeyNode(key, volumeID); matches {
		identity, err := runtime.NodeIdentity(ctx, node)
		if err != nil {
			return err
		}
		if identity.Exists {
			return fmt.Errorf("node device report key is ambiguous")
		}
	}
	return nil
}

func decodeLocalDeviceReport(key, raw, volumeID string) (LocalDeviceMissingReport, error) {
	var report LocalDeviceMissingReport
	if unrelated, err := localDeviceReportRoutesElsewhere(key, raw, volumeID); err != nil || unrelated {
		return report, err
	}
	if err := decodeCephRetentionProtection(raw, &report); err != nil {
		return report, err
	}
	if report.Attempts <= 0 || report.RecoveryAttempts < 0 || report.FirstObservedAt.IsZero() ||
		report.LastObservedAt.IsZero() || report.LastObservedAt.Before(report.FirstObservedAt) {
		return report, fmt.Errorf("node device report observation is invalid")
	}
	switch report.ConfirmationState {
	case "", localDeviceConfirmationStateInProgress, localDeviceConfirmationStatePending, localDeviceConfirmationStateConfirmed,
		localDeviceConfirmationStateTimedOut, localDeviceConfirmationStateRepairRequired:
	default:
		return report, fmt.Errorf("node device confirmation state is invalid")
	}
	switch report.FailureClass {
	case "", localDeviceFailureClassMissingDevice, localDeviceFailureClassRuntimeAttachmentMissing,
		localDeviceFailureClassMountFailed, localDeviceFailureClassWrongIdentity:
	default:
		return report, fmt.Errorf("node device failure class is invalid")
	}
	return report, nil
}

func (m *VolumeRepairStateManager) GetCurrent(ctx context.Context, volumeID string) (VolumeRepairState, bool, error) {
	if m == nil || strings.TrimSpace(volumeID) == "" {
		return VolumeRepairState{}, false, nil
	}
	if m.runtime == nil || !m.runtime.enabled {
		state, ok := m.Get(volumeID)
		return state, ok, nil
	}
	cm, err := m.runtime.GetConfigMap(ctx, m.namespace, volumeRepairStateConfigMapName)
	if err != nil && !errors.IsNotFound(err) {
		return VolumeRepairState{}, false, err
	}
	var state VolumeRepairState
	raw, present := "", false
	if err == nil {
		raw, present = cm.Data[volumeID]
	}
	if present {
		if err := decodeCephRetentionProtection(raw, &state); err != nil {
			return state, false, err
		}
		legacyRuntime := state.Version == 0 && state.Classification == repairClassificationRuntimeAttachUnconfirmed &&
			strings.TrimSpace(state.RequestedNode) != ""
		if state.VolumeID != volumeID || (state.Version != stateObjectVersion && !legacyRuntime) || strings.TrimSpace(state.Classification) == "" {
			return state, false, fmt.Errorf("repair record identity or schema is invalid for %s", volumeID)
		}
		if state.Classification != repairClassificationRuntimeAttachUnconfirmed {
			return state, true, nil
		}
		state.persistedRuntimeMarker = raw
	}
	cm, err = m.runtime.GetConfigMap(ctx, m.namespace, localDeviceStateConfigMapName)
	if errors.IsNotFound(err) {
		return state, state.VolumeID != "", nil
	}
	if err != nil {
		return VolumeRepairState{}, false, err
	}
	for key, raw := range cm.Data {
		report, err := decodeLocalDeviceReport(key, raw, volumeID)
		if err != nil {
			return VolumeRepairState{}, false, err
		}
		if report.VolumeID == "" {
			if err := rejectLocalDeviceKeyCollision(ctx, m.runtime, key, volumeID); err != nil {
				return VolumeRepairState{}, false, err
			}
			continue
		}
		if report.VolumeID != volumeID || (report.ConfirmationState != localDeviceConfirmationStateRepairRequired && localDeviceFailureClass(report) != localDeviceFailureClassWrongIdentity) {
			continue
		}
		classification := repairClassificationRuntimeAttachUnconfirmed
		if localDeviceFailureClass(report) == localDeviceFailureClassWrongIdentity {
			classification = repairClassificationWrongDeviceIdentity
		}
		return VolumeRepairState{
			fromLocalDeviceReport: true,
			LastHealthyIdentity:   report.ExpectedIdentity,
			Version:               stateObjectVersion, VolumeID: volumeID,
			Classification: classification,
			Reason:         localDeviceFailureClass(report), Message: report.LastRecoveryError,
			RequestedNode: report.Node, LastKnownNodeName: report.Node,
			LastKnownTarget:       firstNonEmpty(report.MetadataTarget, report.ExpectedTarget, report.VolumeName),
			LastKnownDeviceSerial: report.DeviceSerial, EvidenceSource: "local_device_report", RecoveryToken: report.RecoveryToken,
			FailureCount: report.RecoveryAttempts, FirstObservedAt: report.FirstObservedAt,
			LastObservedAt: report.LastObservedAt, LastObservedIdentity: report.ObservedIdentity,
		}, true, nil
	}
	return state, state.VolumeID != "", nil
}

func (m *VolumeRepairStateManager) ClearObserved(ctx context.Context, expected VolumeRepairState) error {
	if m == nil || expected.VolumeID == "" || expected.fromLocalDeviceReport {
		return nil
	}
	if m.runtime == nil || !m.runtime.enabled {
		m.mu.Lock()
		defer m.mu.Unlock()
		if current, ok := m.entries[expected.VolumeID]; ok && sameRepairStateObservation(current, expected) {
			delete(m.entries, expected.VolumeID)
		}
		return nil
	}
	cmClient := m.runtime.client.CoreV1().ConfigMaps(m.namespace)
	return retryOnConflict(retry.DefaultRetry, func() error {
		cm, err := cmClient.Get(ctx, volumeRepairStateConfigMapName, metav1.GetOptions{})
		if errors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		var current VolumeRepairState
		if raw := cm.Data[expected.VolumeID]; raw == "" {
			return nil
		} else if expected.persistedRuntimeMarker != "" && raw != expected.persistedRuntimeMarker {
			return nil
		} else if err := unmarshalAuthorityJSON(raw, &current); err != nil {
			return err
		}
		if !sameRepairStateObservation(current, expected) {
			return nil
		}
		delete(cm.Data, expected.VolumeID)
		if _, err := cmClient.Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
			return err
		}
		m.mu.Lock()
		if cached, ok := m.entries[expected.VolumeID]; ok && sameRepairStateObservation(cached, expected) {
			delete(m.entries, expected.VolumeID)
		}
		m.mu.Unlock()
		return nil
	})
}

func sameRepairStateObservation(current, expected VolumeRepairState) bool {
	return sameRepairStateSeries(current, expected) && current.FirstObservedAt.Equal(expected.FirstObservedAt) &&
		current.LastObservedAt.Equal(expected.LastObservedAt) && current.FailureCount == expected.FailureCount
}

func (m *VolumeRepairStateManager) Mark(ctx context.Context, state VolumeRepairState) (VolumeRepairState, error) {
	if m == nil || strings.TrimSpace(state.VolumeID) == "" {
		return state, nil
	}
	if state.Classification == repairClassificationRuntimeAttachUnconfirmed {
		return state, fmt.Errorf("runtime attachment repair must be committed through its local device report")
	}
	state.VolumeID = strings.TrimSpace(state.VolumeID)
	state.Version = stateObjectVersion
	state.Classification = strings.TrimSpace(state.Classification)
	state.RequestedNode = strings.TrimSpace(state.RequestedNode)
	state.LastKnownNodeName = strings.TrimSpace(state.LastKnownNodeName)
	state.LastKnownNodeUID = strings.TrimSpace(state.LastKnownNodeUID)
	state.LastKnownTarget = strings.TrimSpace(state.LastKnownTarget)
	state.LastKnownDeviceSerial = strings.TrimSpace(state.LastKnownDeviceSerial)
	state.EvidenceSource = strings.TrimSpace(state.EvidenceSource)
	normalizeLocalDiskIdentity(state.LastObservedIdentity)
	normalizeLocalDiskIdentity(state.LastHealthyIdentity)
	if state.Classification == repairClassificationWrongDeviceIdentity && !state.LastObservedAt.IsZero() {
		return m.persistWrongDeviceObservation(ctx, state)
	}
	now := time.Now().UTC()
	state.LastObservedAt = now

	m.mu.Lock()
	previous, hadPrevious := m.entries[state.VolumeID]
	if hadPrevious && sameRepairStateSeries(previous, state) {
		state.FirstObservedAt = previous.FirstObservedAt
		state.FailureCount = previous.FailureCount + 1
	} else {
		state.FirstObservedAt = now
		state.FailureCount = 1
	}
	m.mu.Unlock()

	if err := m.persistEntry(ctx, state); err != nil {
		return state, err
	}
	m.mu.Lock()
	m.entries[state.VolumeID] = state
	m.mu.Unlock()
	return state, nil
}

func wrongDeviceObservedAt(observed *LocalDiskIdentity) time.Time {
	if observed != nil && !observed.ObservedAt.IsZero() {
		return observed.ObservedAt
	}
	return time.Now().UTC()
}

func sameLocalDiskEvidence(first, second *LocalDiskIdentity) bool {
	if first == nil || second == nil {
		return first == second
	}
	a, b := *first, *second
	a.ObservedAt, b.ObservedAt = time.Time{}, time.Time{}
	return reflect.DeepEqual(a, b)
}

func (m *VolumeRepairStateManager) persistWrongDeviceObservation(ctx context.Context, observed VolumeRepairState) (VolumeRepairState, error) {
	merge := func(previous VolumeRepairState) (VolumeRepairState, bool) {
		current := observed
		if previous.Classification == repairClassificationWrongDeviceIdentity {
			sameNode := previous.RequestedNode == observed.RequestedNode && previous.LastKnownNodeName == observed.LastKnownNodeName
			if !observed.LastObservedAt.After(previous.LastObservedAt) {
				return previous, false
			}
			if sameNode {
				if sameLocalDiskEvidence(previous.LastHealthyIdentity, observed.LastHealthyIdentity) &&
					sameLocalDiskEvidence(previous.LastObservedIdentity, observed.LastObservedIdentity) {
					previous.LastObservedAt = observed.LastObservedAt
					return previous, true
				}
				current.FirstObservedAt = previous.FirstObservedAt
				current.FailureCount = previous.FailureCount + 1
				current.RecoveryToken = previous.RecoveryToken
				return current, true
			}
		}
		current.FirstObservedAt = observed.LastObservedAt
		current.FailureCount = 1
		return current, true
	}
	if m.runtime == nil || !m.runtime.enabled {
		m.mu.Lock()
		defer m.mu.Unlock()
		current, _ := merge(m.entries[observed.VolumeID])
		m.entries[observed.VolumeID] = current
		return current, nil
	}

	client := m.runtime.client.CoreV1().ConfigMaps(m.namespace)
	var current VolumeRepairState
	err := retryOnConflict(retry.DefaultRetry, func() error {
		cm, err := client.Get(ctx, volumeRepairStateConfigMapName, metav1.GetOptions{})
		missing := errors.IsNotFound(err)
		if err != nil && !missing {
			return err
		}
		var previous VolumeRepairState
		if !missing {
			if raw, present := cm.Data[observed.VolumeID]; present {
				if err := decodeCephRetentionProtection(raw, &previous); err != nil {
					return err
				}
				if previous.VolumeID != observed.VolumeID {
					return fmt.Errorf("wrong-device repair record identity changed")
				}
			}
		}
		var accepted bool
		current, accepted = merge(previous)
		if !accepted {
			return nil
		}
		payload, err := json.Marshal(current)
		if err != nil {
			return err
		}
		data := map[string]string{current.VolumeID: string(payload)}
		if missing {
			_, err := client.Create(ctx, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: volumeRepairStateConfigMapName, Namespace: m.namespace},
				Data:       data,
			}, metav1.CreateOptions{})
			if errors.IsAlreadyExists(err) {
				return errors.NewConflict(corev1.Resource("configmaps"), volumeRepairStateConfigMapName, err)
			}
			return err
		}
		patch, err := json.Marshal(map[string]any{"metadata": map[string]string{"resourceVersion": cm.ResourceVersion}, "data": data})
		if err != nil {
			return err
		}
		_, err = client.Patch(ctx, cm.Name, types.MergePatchType, patch, metav1.PatchOptions{})
		return err
	})
	if err != nil {
		return current, err
	}
	m.mu.Lock()
	if !m.entries[current.VolumeID].LastObservedAt.After(current.LastObservedAt) {
		m.entries[current.VolumeID] = current
	}
	m.mu.Unlock()
	return current, nil
}

func (m *VolumeRepairStateManager) Clear(ctx context.Context, volumeID string) error {
	if m == nil || strings.TrimSpace(volumeID) == "" {
		return nil
	}
	volumeID = strings.TrimSpace(volumeID)
	if m.runtime != nil && m.runtime.enabled {
		if err := m.runtime.DeleteConfigMapKey(ctx, m.namespace, volumeRepairStateConfigMapName, volumeID); err != nil {
			return err
		}
	}
	m.mu.Lock()
	delete(m.entries, volumeID)
	m.mu.Unlock()
	return nil
}

func (m *VolumeRepairStateManager) Snapshot() map[string]VolumeRepairState {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	snapshot := make(map[string]VolumeRepairState, len(m.entries))
	for key, state := range m.entries {
		snapshot[key] = state
	}
	return snapshot
}

func (m *VolumeRepairStateManager) persistEntry(ctx context.Context, state VolumeRepairState) error {
	if m == nil || m.runtime == nil || !m.runtime.enabled {
		return nil
	}
	payload, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("failed to marshal volume repair state: %w", err)
	}
	return m.runtime.UpsertConfigMapData(ctx, m.namespace, volumeRepairStateConfigMapName, map[string]string{
		state.VolumeID: string(payload),
	})
}

func sameRepairStateSeries(previous, next VolumeRepairState) bool {
	return strings.TrimSpace(previous.Classification) == strings.TrimSpace(next.Classification) &&
		strings.TrimSpace(previous.RequestedNode) == strings.TrimSpace(next.RequestedNode) &&
		strings.TrimSpace(previous.LastKnownNodeName) == strings.TrimSpace(next.LastKnownNodeName) &&
		previous.LastKnownImageID == next.LastKnownImageID &&
		previous.LastKnownDiskID == next.LastKnownDiskID
}

func normalizeLocalDiskIdentity(identity *LocalDiskIdentity) {
	if identity == nil {
		return
	}
	identity.Version = stateObjectVersion
	if identity.AssertedByController == nil && (identity.LegacyDeviceSerial != "" || identity.LegacyOpenNebulaImageID != "" || identity.LegacyDiskTarget != "") {
		identity.AssertedByController = &LocalDiskControllerAssertion{
			DeviceSerial:      identity.LegacyDeviceSerial,
			OpenNebulaImageID: identity.LegacyOpenNebulaImageID,
			DiskTarget:        identity.LegacyDiskTarget,
		}
	}
	if identity.ObservedFromDevice == nil && (identity.LegacyDevicePath != "" || identity.LegacyDeviceSerial != "" || identity.LegacyFilesystemUUID != "" || identity.LegacyFilesystemType != "" || identity.LegacyPartitionUUID != "" || identity.LegacyMountSourceIdentity != "") {
		identity.ObservedFromDevice = &LocalDiskObservedIdentity{
			Block: &LocalDiskObservedBlockIdentity{
				DevicePath:          identity.LegacyDevicePath,
				DeviceSerial:        identity.LegacyDeviceSerial,
				MountSourceIdentity: identity.LegacyMountSourceIdentity,
			},
			Filesystem: &LocalDiskObservedFilesystemIdentity{
				FilesystemUUID: identity.LegacyFilesystemUUID,
				FilesystemType: identity.LegacyFilesystemType,
				PartitionUUID:  identity.LegacyPartitionUUID,
			},
		}
	}
	if identity.AssertedByController != nil {
		identity.AssertedByController.DeviceSerial = strings.TrimSpace(identity.AssertedByController.DeviceSerial)
		identity.AssertedByController.OpenNebulaImageID = strings.TrimSpace(identity.AssertedByController.OpenNebulaImageID)
		identity.AssertedByController.DiskTarget = strings.TrimSpace(identity.AssertedByController.DiskTarget)
		if identity.AssertedByController.DeviceSerial == "" && identity.AssertedByController.OpenNebulaImageID == "" && identity.AssertedByController.DiskTarget == "" {
			identity.AssertedByController = nil
		}
	}
	if identity.ObservedFromDevice != nil {
		if identity.ObservedFromDevice.Block != nil {
			identity.ObservedFromDevice.Block.DevicePath = strings.TrimSpace(identity.ObservedFromDevice.Block.DevicePath)
			identity.ObservedFromDevice.Block.ByIDPath = strings.TrimSpace(identity.ObservedFromDevice.Block.ByIDPath)
			identity.ObservedFromDevice.Block.DeviceSerial = strings.TrimSpace(identity.ObservedFromDevice.Block.DeviceSerial)
			identity.ObservedFromDevice.Block.MountSourceIdentity = strings.TrimSpace(identity.ObservedFromDevice.Block.MountSourceIdentity)
			if identity.ObservedFromDevice.Block.DevicePath == "" && identity.ObservedFromDevice.Block.ByIDPath == "" && identity.ObservedFromDevice.Block.DeviceSerial == "" && identity.ObservedFromDevice.Block.MountSourceIdentity == "" {
				identity.ObservedFromDevice.Block = nil
			}
		}
		if identity.ObservedFromDevice.Filesystem != nil {
			identity.ObservedFromDevice.Filesystem.FilesystemUUID = strings.TrimSpace(identity.ObservedFromDevice.Filesystem.FilesystemUUID)
			identity.ObservedFromDevice.Filesystem.FilesystemType = strings.TrimSpace(identity.ObservedFromDevice.Filesystem.FilesystemType)
			identity.ObservedFromDevice.Filesystem.PartitionUUID = strings.TrimSpace(identity.ObservedFromDevice.Filesystem.PartitionUUID)
			if identity.ObservedFromDevice.Filesystem.FilesystemUUID == "" && identity.ObservedFromDevice.Filesystem.FilesystemType == "" && identity.ObservedFromDevice.Filesystem.PartitionUUID == "" {
				identity.ObservedFromDevice.Filesystem = nil
			}
		}
		if identity.ObservedFromDevice.Block == nil && identity.ObservedFromDevice.Filesystem == nil {
			identity.ObservedFromDevice = nil
		}
	}
	identity.LegacyDevicePath = ""
	identity.LegacyDeviceSerial = ""
	identity.LegacyFilesystemUUID = ""
	identity.LegacyFilesystemType = ""
	identity.LegacyPartitionUUID = ""
	identity.LegacyOpenNebulaImageID = ""
	identity.LegacyDiskTarget = ""
	identity.LegacyMountSourceIdentity = ""
}

func normalizeVolumeHistoryRecord(state *VolumeHistoryRecord) {
	if state == nil {
		return
	}
	state.Version = stateObjectVersion
	state.VolumeID = strings.TrimSpace(state.VolumeID)
	state.PVName = strings.TrimSpace(state.PVName)
	state.PVCNamespace = strings.TrimSpace(state.PVCNamespace)
	state.PVCName = strings.TrimSpace(state.PVCName)
	state.Backend = strings.TrimSpace(state.Backend)
	state.DatastoreName = strings.TrimSpace(state.DatastoreName)
	state.RestartOptimization = strings.TrimSpace(state.RestartOptimization)
	state.EvidenceSource = strings.TrimSpace(state.EvidenceSource)
	state.LastSuccessfulNodeName = strings.TrimSpace(state.LastSuccessfulNodeName)
	state.LastSuccessfulNodeUID = strings.TrimSpace(state.LastSuccessfulNodeUID)
	state.LastSuccessfulTarget = strings.TrimSpace(state.LastSuccessfulTarget)
	state.LastSuccessfulDeviceSerial = strings.TrimSpace(state.LastSuccessfulDeviceSerial)
	state.LastSafeDetachNodeName = strings.TrimSpace(state.LastSafeDetachNodeName)
	state.BootstrappedFields = compactSortedStrings(state.BootstrappedFields)
	if state.Bootstrapped && state.EvidenceSource == "" {
		state.EvidenceSource = volumeHistoryEvidenceSourceBootstrap
	}
	normalizeLocalDiskIdentity(state.LastHealthyIdentity)
}

func compactSortedStrings(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	seen := map[string]struct{}{}
	compacted := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		compacted = append(compacted, value)
	}
	sort.Strings(compacted)
	return compacted
}

func volumeHistoryHasObservedSuccess(state VolumeHistoryRecord) bool {
	return !state.LastSuccessfulPublishTime.IsZero() || !state.LastSuccessfulStageTime.IsZero()
}

func volumeHistoryEvidenceSource(state VolumeHistoryRecord) string {
	if volumeHistoryHasObservedSuccess(state) {
		return volumeHistoryEvidenceSourceObserved
	}
	return strings.TrimSpace(state.EvidenceSource)
}

func volumeHistoryHasLocalHistoricalEvidence(state VolumeHistoryRecord, runtimeCtx *VolumeRuntimeContext) bool {
	backend := firstNonEmpty(strings.TrimSpace(state.Backend), volumeRuntimeAnnotation(runtimeCtx, annotationBackend))
	if !strings.EqualFold(backend, "local") {
		return false
	}
	if volumeHistoryHasObservedSuccess(state) {
		return true
	}
	return state.Bootstrapped && strings.TrimSpace(state.LastSuccessfulNodeName) != ""
}

func historySupportsSameNodeProtection(state VolumeHistoryRecord, runtimeCtx *VolumeRuntimeContext) bool {
	if strings.TrimSpace(state.LastSuccessfulNodeName) == "" {
		return false
	}
	return volumeHistoryHasLocalHistoricalEvidence(state, runtimeCtx)
}

func buildVolumeHistoryBootstrapEvidence(ctx context.Context, runtime *KubeRuntime, volumeID string, runtimeCtx *VolumeRuntimeContext) (VolumeHistoryRecord, bool) {
	volumeID = strings.TrimSpace(volumeID)
	if volumeID == "" || runtimeCtx == nil {
		return VolumeHistoryRecord{}, false
	}
	backend := firstNonEmpty(strings.TrimSpace(runtimeCtx.Backend), volumeRuntimeAnnotation(runtimeCtx, annotationBackend))
	if !strings.EqualFold(backend, "local") {
		return VolumeHistoryRecord{}, false
	}
	if len(runtimeCtx.AccessModes) > 0 && !hasSingleWriterAccessMode(runtimeCtx.AccessModes) {
		return VolumeHistoryRecord{}, false
	}

	lastNode, lastNodeField := bootstrappedLastAttachedNode(runtimeCtx)
	if lastNode == "" {
		return VolumeHistoryRecord{}, false
	}

	fields := []string{}
	addField := func(field string) {
		fields = append(fields, field)
	}
	record := VolumeHistoryRecord{
		Version:                      stateObjectVersion,
		VolumeID:                     volumeID,
		PVName:                       strings.TrimSpace(runtimeCtx.PVName),
		PVCNamespace:                 strings.TrimSpace(runtimeCtx.PVCNamespace),
		PVCName:                      strings.TrimSpace(runtimeCtx.PVCName),
		Backend:                      backend,
		RestartOptimization:          firstNonEmpty(strings.TrimSpace(runtimeCtx.RestartMode), volumeRuntimeAnnotation(runtimeCtx, annotationRestartOpt)),
		EvidenceSource:               volumeHistoryEvidenceSourceBootstrap,
		Bootstrapped:                 true,
		BootstrappedAt:               time.Now().UTC(),
		LastSuccessfulNodeName:       lastNode,
		LastSuccessfulNodeUID:        "",
		LastSuccessfulPublishTime:    time.Time{},
		LastSuccessfulStageTime:      time.Time{},
		LastSuccessfulOpenNebulaVMID: 0,
	}
	if record.PVName != "" {
		addField("pvName")
	}
	if record.PVCNamespace != "" {
		addField("pvcNamespace")
	}
	if record.PVCName != "" {
		addField("pvcName")
	}
	addField("backend")
	if record.RestartOptimization != "" {
		addField("restartOptimization")
	}
	if lastNodeField != "" {
		addField(lastNodeField)
	}
	if runtimeCtx.DatastoreID > 0 {
		record.DatastoreID = runtimeCtx.DatastoreID
		addField("datastoreID")
	} else if parsed := parseIntOrZero(volumeRuntimeAnnotation(runtimeCtx, annotationDatastoreID)); parsed > 0 {
		record.DatastoreID = parsed
		addField("datastoreID")
	}
	if datastoreName := volumeRuntimeAnnotation(runtimeCtx, annotationDatastoreName); datastoreName != "" {
		record.DatastoreName = datastoreName
		addField("datastoreName")
	}
	if runtime != nil && runtime.enabled {
		if identity, err := runtime.NodeIdentity(ctx, lastNode); err == nil && identity.Exists {
			record.LastSuccessfulNodeUID = strings.TrimSpace(identity.UID)
			if record.LastSuccessfulNodeUID != "" {
				addField("lastAttachedNodeUID")
			}
		}
	}
	record.BootstrappedFields = compactSortedStrings(fields)
	normalizeVolumeHistoryRecord(&record)
	return record, true
}

func mergeVolumeHistoryBootstrap(state *VolumeHistoryRecord, seed VolumeHistoryRecord) {
	if state == nil || strings.TrimSpace(seed.VolumeID) == "" || volumeHistoryHasObservedSuccess(*state) {
		return
	}
	state.VolumeID = firstNonEmpty(state.VolumeID, seed.VolumeID)
	state.PVName = firstNonEmpty(state.PVName, seed.PVName)
	state.PVCNamespace = firstNonEmpty(state.PVCNamespace, seed.PVCNamespace)
	state.PVCName = firstNonEmpty(state.PVCName, seed.PVCName)
	state.Backend = firstNonEmpty(state.Backend, seed.Backend)
	if state.DatastoreID == 0 {
		state.DatastoreID = seed.DatastoreID
	}
	state.DatastoreName = firstNonEmpty(state.DatastoreName, seed.DatastoreName)
	state.RestartOptimization = firstNonEmpty(state.RestartOptimization, seed.RestartOptimization)
	state.LastSuccessfulNodeName = firstNonEmpty(state.LastSuccessfulNodeName, seed.LastSuccessfulNodeName)
	state.LastSuccessfulNodeUID = firstNonEmpty(state.LastSuccessfulNodeUID, seed.LastSuccessfulNodeUID)
	state.EvidenceSource = volumeHistoryEvidenceSourceBootstrap
	state.Bootstrapped = true
	if state.BootstrappedAt.IsZero() {
		state.BootstrappedAt = seed.BootstrappedAt
	}
	state.BootstrappedFields = compactSortedStrings(append(state.BootstrappedFields, seed.BootstrappedFields...))
}

func volumeRuntimeAnnotation(runtimeCtx *VolumeRuntimeContext, key string) string {
	if runtimeCtx == nil || strings.TrimSpace(key) == "" {
		return ""
	}
	if value := strings.TrimSpace(runtimeCtx.PVAnnotations[key]); value != "" {
		return value
	}
	return strings.TrimSpace(runtimeCtx.PVCAnnotations[key])
}

func bootstrappedLastAttachedNode(runtimeCtx *VolumeRuntimeContext) (string, string) {
	if runtimeCtx == nil {
		return "", ""
	}
	if value := strings.TrimSpace(runtimeCtx.PVAnnotations[annotationLastAttachedNode]); value != "" {
		return value, "pv.lastAttachedNode"
	}
	if value := strings.TrimSpace(runtimeCtx.PVCAnnotations[annotationLastAttachedNode]); value != "" {
		return value, "pvc.lastAttachedNode"
	}
	if value := placementSummaryLastAttachedNode(runtimeCtx.PVAnnotations); value != "" {
		return value, "pv.placementSummary.lastAttachedNode"
	}
	if value := placementSummaryLastAttachedNode(runtimeCtx.PVCAnnotations); value != "" {
		return value, "pvc.placementSummary.lastAttachedNode"
	}
	return "", ""
}

func placementSummaryLastAttachedNode(annotations map[string]string) string {
	raw := strings.TrimSpace(annotations[annotationPlacementSummary])
	if raw == "" {
		return ""
	}
	var report PlacementReport
	if err := json.Unmarshal([]byte(raw), &report); err != nil {
		return ""
	}
	return strings.TrimSpace(report.LastAttachedNode)
}

func localDiskAssertedDeviceSerial(identity *LocalDiskIdentity) string {
	if identity == nil || identity.AssertedByController == nil {
		return ""
	}
	return strings.TrimSpace(identity.AssertedByController.DeviceSerial)
}

func localDiskAssertedImageID(identity *LocalDiskIdentity) string {
	if identity == nil || identity.AssertedByController == nil {
		return ""
	}
	return strings.TrimSpace(identity.AssertedByController.OpenNebulaImageID)
}

func localDiskAssertedDiskTarget(identity *LocalDiskIdentity) string {
	if identity == nil || identity.AssertedByController == nil {
		return ""
	}
	return strings.TrimSpace(identity.AssertedByController.DiskTarget)
}

func localDiskObservedByIDPath(identity *LocalDiskIdentity) string {
	if identity == nil || identity.ObservedFromDevice == nil || identity.ObservedFromDevice.Block == nil {
		return ""
	}
	return strings.TrimSpace(identity.ObservedFromDevice.Block.ByIDPath)
}

func localDiskObservedDeviceSerial(identity *LocalDiskIdentity) string {
	if identity == nil || identity.ObservedFromDevice == nil || identity.ObservedFromDevice.Block == nil {
		return ""
	}
	return strings.TrimSpace(identity.ObservedFromDevice.Block.DeviceSerial)
}

func localDiskObservedMountSourceIdentity(identity *LocalDiskIdentity) string {
	if identity == nil || identity.ObservedFromDevice == nil || identity.ObservedFromDevice.Block == nil {
		return ""
	}
	return strings.TrimSpace(identity.ObservedFromDevice.Block.MountSourceIdentity)
}

func localDiskObservedFilesystemUUID(identity *LocalDiskIdentity) string {
	if identity == nil || identity.ObservedFromDevice == nil || identity.ObservedFromDevice.Filesystem == nil {
		return ""
	}
	return strings.TrimSpace(identity.ObservedFromDevice.Filesystem.FilesystemUUID)
}

func localDiskObservedFilesystemType(identity *LocalDiskIdentity) string {
	if identity == nil || identity.ObservedFromDevice == nil || identity.ObservedFromDevice.Filesystem == nil {
		return ""
	}
	return strings.TrimSpace(identity.ObservedFromDevice.Filesystem.FilesystemType)
}

func localDiskObservedPartitionUUID(identity *LocalDiskIdentity) string {
	if identity == nil || identity.ObservedFromDevice == nil || identity.ObservedFromDevice.Filesystem == nil {
		return ""
	}
	return strings.TrimSpace(identity.ObservedFromDevice.Filesystem.PartitionUUID)
}

func historyRequiresSafeRelease(state VolumeHistoryRecord) bool {
	if strings.TrimSpace(state.LastSuccessfulNodeName) == "" || state.LastSuccessfulPublishTime.IsZero() {
		return false
	}
	if state.LastSafeDetachTime.IsZero() {
		return true
	}
	return state.LastSafeDetachTime.Before(state.LastSuccessfulPublishTime)
}
