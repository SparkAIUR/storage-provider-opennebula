package driver

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/klog/v2"
)

const (
	hostArtifactStateConfigMapName = "opennebula-csi-host-artifact-state"
	hostArtifactReason             = "external_host_artifact_repair_required"
)

type HostArtifactQuarantineState struct {
	Key                 string    `json:"key"`
	Classification      string    `json:"classification"`
	Reason              string    `json:"reason"`
	Message             string    `json:"message"`
	VolumeID            string    `json:"volumeID,omitempty"`
	ImageID             int       `json:"imageID,omitempty"`
	NodeName            string    `json:"nodeName,omitempty"`
	VMID                int       `json:"vmID,omitempty"`
	HostID              int       `json:"hostID,omitempty"`
	HostName            string    `json:"hostName,omitempty"`
	SystemDatastoreID   int       `json:"systemDatastoreID,omitempty"`
	SystemDatastoreName string    `json:"systemDatastoreName,omitempty"`
	SystemDatastoreTM   string    `json:"systemDatastoreTM,omitempty"`
	DiskID              int       `json:"diskID,omitempty"`
	Target              string    `json:"target,omitempty"`
	LVName              string    `json:"lvName,omitempty"`
	FailureCount        int       `json:"failureCount"`
	FirstObservedAt     time.Time `json:"firstObservedAt"`
	LastObservedAt      time.Time `json:"lastObservedAt"`
	ExpiresAt           time.Time `json:"expiresAt"`
	RepairHint          string    `json:"repairHint,omitempty"`
}

type HostArtifactQuarantineManager struct {
	mu        sync.RWMutex
	runtime   *KubeRuntime
	namespace string
	entries   map[string]HostArtifactQuarantineState
}

func NewHostArtifactQuarantineManager(runtime *KubeRuntime, namespace string) *HostArtifactQuarantineManager {
	if strings.TrimSpace(namespace) == "" {
		namespace = namespaceFromServiceAccount()
	}
	return &HostArtifactQuarantineManager{
		runtime:   runtime,
		namespace: namespace,
		entries:   map[string]HostArtifactQuarantineState{},
	}
}

func (m *HostArtifactQuarantineManager) LoadFromConfigMap(ctx context.Context) error {
	if m == nil || m.runtime == nil || !m.runtime.enabled {
		return nil
	}
	cm, err := m.runtime.GetConfigMap(ctx, m.namespace, hostArtifactStateConfigMapName)
	if err != nil {
		if errors.IsNotFound(err) {
			m.mu.Lock()
			m.entries = map[string]HostArtifactQuarantineState{}
			m.mu.Unlock()
			return nil
		}
		return err
	}
	loaded := map[string]HostArtifactQuarantineState{}
	now := time.Now().UTC()
	for key, raw := range cm.Data {
		var state HostArtifactQuarantineState
		if err := unmarshalAuthorityJSON(raw, &state); err != nil {
			klog.Warningf("failed to decode host artifact quarantine state %s: %v", key, err)
			continue
		}
		if strings.TrimSpace(state.Key) == "" {
			state.Key = key
		}
		if state.ExpiresAt.IsZero() || state.ExpiresAt.After(now) {
			loaded[state.Key] = state
		}
	}
	m.mu.Lock()
	m.entries = loaded
	m.mu.Unlock()
	return nil
}

func (m *HostArtifactQuarantineManager) GetActive(key string, now time.Time) (HostArtifactQuarantineState, bool) {
	if m == nil || strings.TrimSpace(key) == "" {
		return HostArtifactQuarantineState{}, false
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	m.mu.RLock()
	state, ok := m.entries[strings.TrimSpace(key)]
	m.mu.RUnlock()
	if !ok || state.ExpiresAt.IsZero() || !state.ExpiresAt.After(now) {
		return HostArtifactQuarantineState{}, false
	}
	return state, true
}

func (m *HostArtifactQuarantineManager) activeForTarget(target opennebula.HostArtifactAttachmentTarget, persisted map[string]string, now time.Time) (HostArtifactQuarantineState, bool, error) {
	keys := hostArtifactTargetQuarantineKeys(target)
	if persisted == nil {
		for _, key := range keys {
			if state, active := m.GetActive(key, now); active {
				return state, true, nil
			}
		}
		return HostArtifactQuarantineState{}, false, nil
	}

	var active HostArtifactQuarantineState
	observed := make(map[string]HostArtifactQuarantineState, len(keys))
	for _, key := range keys {
		raw, present := persisted[key]
		if !present {
			continue
		}
		var state HostArtifactQuarantineState
		if err := decodeAttachmentQuarantine(raw, &state); err != nil {
			return HostArtifactQuarantineState{}, false, err
		}
		recordTarget := opennebula.HostArtifactAttachmentTarget{VMID: state.VMID, NodeName: state.NodeName, DiskID: state.DiskID}
		if state.Key != key || state.Key != recordTarget.Key() || strings.TrimSpace(state.VolumeID) == "" ||
			!validQuarantineObservation(state.FailureCount, state.FirstObservedAt, state.LastObservedAt, state.ExpiresAt) {
			return HostArtifactQuarantineState{}, false, fmt.Errorf("host artifact quarantine identity or expiry is unknown")
		}
		if state.ExpiresAt.IsZero() || state.ExpiresAt.After(now) {
			observed[key] = state
		}
		if active.Key == "" && state.ExpiresAt.After(now) {
			active = state
		}
	}
	m.mu.Lock()
	for _, key := range keys {
		delete(m.entries, key)
	}
	for key, state := range observed {
		m.entries[key] = state
	}
	m.mu.Unlock()
	return active, active.Key != "", nil
}

func (m *HostArtifactQuarantineManager) RefreshVolume(ctx context.Context, volumeID string) error {
	if m == nil || m.runtime == nil || !m.runtime.enabled || strings.TrimSpace(volumeID) == "" {
		return nil
	}
	volumeID = strings.TrimSpace(volumeID)
	cm, err := m.runtime.GetConfigMap(ctx, m.namespace, hostArtifactStateConfigMapName)
	if err != nil {
		if errors.IsNotFound(err) {
			m.mu.Lock()
			for key, state := range m.entries {
				if strings.TrimSpace(state.VolumeID) == volumeID {
					delete(m.entries, key)
				}
			}
			m.mu.Unlock()
			return nil
		}
		return err
	}
	updated, err := hostArtifactVolumeEntries(cm.Data, volumeID, time.Now().UTC())
	if err != nil {
		return err
	}
	m.mu.Lock()
	for key, state := range m.entries {
		if strings.TrimSpace(state.VolumeID) == volumeID {
			delete(m.entries, key)
		}
	}
	for key, state := range updated {
		m.entries[key] = state
	}
	m.mu.Unlock()
	return nil
}

func hostArtifactVolumeEntries(persisted map[string]string, volumeID string, now time.Time) (map[string]HostArtifactQuarantineState, error) {
	volumeID = strings.TrimSpace(volumeID)
	updated := map[string]HostArtifactQuarantineState{}
	for key, raw := range persisted {
		unrelated, err := hostArtifactRecordRoutesElsewhere(key, raw, volumeID, opennebula.HostArtifactAttachmentTarget{})
		if err != nil {
			return nil, err
		}
		if unrelated {
			continue
		}
		var state HostArtifactQuarantineState
		if err := unmarshalAuthorityJSON(raw, &state); err != nil {
			return nil, err
		}
		if strings.TrimSpace(state.VolumeID) != volumeID {
			continue
		}
		if state.ExpiresAt.IsZero() {
			if err := decodeAttachmentQuarantine(raw, &state); err != nil {
				return nil, err
			}
			target := opennebula.HostArtifactAttachmentTarget{VMID: state.VMID, NodeName: state.NodeName, DiskID: state.DiskID}
			if state.Key != key || key != firstNonEmpty(target.Key(), volumeID) ||
				!validQuarantineObservation(state.FailureCount, state.FirstObservedAt, state.LastObservedAt, state.ExpiresAt) {
				return nil, fmt.Errorf("host artifact quarantine observation is invalid")
			}
		} else if !state.ExpiresAt.After(now) {
			continue
		}
		if strings.TrimSpace(state.Key) == "" {
			state.Key = key
		}
		updated[state.Key] = state
	}
	return updated, nil
}

func (m *HostArtifactQuarantineManager) activeForAttach(volumeID string, target *opennebula.HostArtifactAttachmentTarget, persisted map[string]string, now time.Time) (HostArtifactQuarantineState, bool, error) {
	if target != nil {
		if state, active, err := m.activeForTarget(*target, persisted, now); err != nil || active {
			return state, active, err
		}
	}
	if persisted != nil {
		current, err := hostArtifactVolumeEntries(persisted, volumeID, now)
		if err != nil {
			return HostArtifactQuarantineState{}, false, err
		}
		for _, state := range current {
			if state.ExpiresAt.After(now) {
				return state, true, nil
			}
		}
	} else {
		for _, state := range m.Snapshot() {
			if strings.TrimSpace(state.VolumeID) == strings.TrimSpace(volumeID) &&
				state.ExpiresAt.After(now) {
				return state, true, nil
			}
		}
	}
	return HostArtifactQuarantineState{}, false, nil
}

func hostArtifactRecordRoutesElsewhere(key, raw, volumeID string, target opennebula.HostArtifactAttachmentTarget) (bool, error) {
	var route struct {
		Key      string `json:"key"`
		VolumeID string `json:"volumeID"`
		VMID     int    `json:"vmID"`
		NodeName string `json:"nodeName"`
		DiskID   int    `json:"diskID"`
		ImageID  int    `json:"imageID"`
	}
	if err := unmarshalAuthorityRoute(raw, &route, "key", "volumeID", "vmID", "nodeName", "diskID", "imageID"); err != nil {
		return false, err
	}
	recordTarget := opennebula.HostArtifactAttachmentTarget{VMID: route.VMID, NodeName: route.NodeName, DiskID: route.DiskID}
	recordVolume := strings.TrimSpace(route.VolumeID)
	volumeID = strings.TrimSpace(volumeID)
	expectedKey := firstNonEmpty(recordTarget.Key(), recordVolume)
	if recordVolume == "" || recordVolume == volumeID || key == volumeID ||
		key != expectedKey || (route.Key != "" && route.Key != key) ||
		(route.ImageID > 0 && route.ImageID == target.ImageID) {
		return false, nil
	}
	targetKeys := hostArtifactTargetQuarantineKeys(target)
	nodeKey := (opennebula.HostArtifactAttachmentTarget{NodeName: route.NodeName, DiskID: route.DiskID}).Key()
	return !slices.Contains(targetKeys, key) && !slices.Contains(targetKeys, nodeKey), nil
}

func (m *HostArtifactQuarantineManager) MarkFailure(ctx context.Context, state HostArtifactQuarantineState, threshold int, ttl time.Duration) (HostArtifactQuarantineState, bool, error) {
	if m == nil {
		return state, false, nil
	}
	state.Key = strings.TrimSpace(state.Key)
	if state.Key == "" {
		return state, false, nil
	}
	if threshold <= 0 {
		threshold = 1
	}
	if ttl <= 0 {
		ttl = time.Hour
	}
	now := time.Now().UTC()
	state.Classification = strings.TrimSpace(state.Classification)
	if state.Classification == "" {
		state.Classification = opennebula.HostArtifactConflictClassification
	}
	state.Reason = strings.TrimSpace(state.Reason)
	if state.Reason == "" {
		state.Reason = hostArtifactReason
	}
	state.LastObservedAt = now

	m.mu.RLock()
	previous, hadPrevious := m.entries[state.Key]
	m.mu.RUnlock()
	if hadPrevious && sameHostArtifactSeries(previous, state) {
		state.FirstObservedAt = previous.FirstObservedAt
		state.FailureCount = previous.FailureCount + 1
	} else {
		state.FirstObservedAt = now
		state.FailureCount = 1
	}
	active := state.FailureCount >= threshold
	if active {
		state.ExpiresAt = now.Add(ttl)
	} else {
		state.ExpiresAt = time.Time{}
	}

	if err := m.persistEntry(ctx, state); err != nil {
		return state, active, err
	}
	m.mu.Lock()
	m.entries[state.Key] = state
	m.mu.Unlock()
	return state, active, nil
}

func sameHostArtifactSeries(previous, next HostArtifactQuarantineState) bool {
	return strings.TrimSpace(previous.Classification) == strings.TrimSpace(next.Classification) &&
		previous.VMID == next.VMID &&
		previous.DiskID == next.DiskID &&
		strings.TrimSpace(previous.LVName) == strings.TrimSpace(next.LVName)
}

func (m *HostArtifactQuarantineManager) Clear(ctx context.Context, key string) error {
	if m == nil || strings.TrimSpace(key) == "" {
		return nil
	}
	key = strings.TrimSpace(key)
	if m.runtime != nil && m.runtime.enabled {
		if err := m.runtime.DeleteConfigMapKey(ctx, m.namespace, hostArtifactStateConfigMapName, key); err != nil {
			return err
		}
	}
	m.mu.Lock()
	delete(m.entries, key)
	m.mu.Unlock()
	return nil
}

func (m *HostArtifactQuarantineManager) ClearByVolume(ctx context.Context, volumeID string) error {
	volumeID = strings.TrimSpace(volumeID)
	if m == nil || volumeID == "" {
		return nil
	}
	keys := map[string]struct{}{}
	for key, state := range m.Snapshot() {
		if strings.TrimSpace(state.VolumeID) == volumeID || strings.TrimSpace(key) == volumeID {
			keys[key] = struct{}{}
		}
	}
	if m.runtime != nil && m.runtime.enabled {
		cm, err := m.runtime.GetConfigMap(ctx, m.namespace, hostArtifactStateConfigMapName)
		if err != nil && !errors.IsNotFound(err) {
			return err
		}
		if err == nil && cm != nil {
			for key, raw := range cm.Data {
				var state HostArtifactQuarantineState
				if jsonErr := json.Unmarshal([]byte(raw), &state); jsonErr == nil {
					if strings.TrimSpace(state.VolumeID) == volumeID || strings.TrimSpace(key) == volumeID {
						keys[key] = struct{}{}
					}
				} else if strings.TrimSpace(key) == volumeID {
					keys[key] = struct{}{}
				}
			}
		}
	}
	var firstErr error
	for key := range keys {
		if err := m.Clear(ctx, key); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (m *HostArtifactQuarantineManager) Snapshot() map[string]HostArtifactQuarantineState {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	snapshot := make(map[string]HostArtifactQuarantineState, len(m.entries))
	for key, state := range m.entries {
		snapshot[key] = state
	}
	return snapshot
}

func (m *HostArtifactQuarantineManager) persistEntry(ctx context.Context, state HostArtifactQuarantineState) error {
	if m == nil || m.runtime == nil || !m.runtime.enabled {
		return nil
	}
	payload, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("failed to marshal host artifact quarantine state: %w", err)
	}
	return m.runtime.UpsertConfigMapData(ctx, m.namespace, hostArtifactStateConfigMapName, map[string]string{
		state.Key: string(payload),
	})
}

func hostArtifactQuarantineMessage(state HostArtifactQuarantineState) string {
	if strings.TrimSpace(state.Message) != "" {
		if strings.TrimSpace(state.RepairHint) != "" {
			return fmt.Sprintf("%s; %s; host artifact quarantine active until %s after %d matching failure(s)", state.Message, state.RepairHint, state.ExpiresAt.Format(time.RFC3339), state.FailureCount)
		}
		return fmt.Sprintf("%s; host artifact quarantine active until %s after %d matching failure(s)", state.Message, state.ExpiresAt.Format(time.RFC3339), state.FailureCount)
	}
	return fmt.Sprintf("host artifact quarantine active for %s until %s after %d matching failure(s)", state.Key, state.ExpiresAt.Format(time.RFC3339), state.FailureCount)
}
