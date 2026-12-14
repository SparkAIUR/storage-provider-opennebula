package driver

import (
	"context"

	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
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
	quarantineStore[HostArtifactQuarantineState]
}

func NewHostArtifactQuarantineManager(runtime *KubeRuntime, namespace string) *HostArtifactQuarantineManager {
	m := &HostArtifactQuarantineManager{}
	m.init(runtime, namespace, hostArtifactStateConfigMapName, ConfigMapJSONStoreOptions[HostArtifactQuarantineState]{
		DefaultNamespace: true,
		UseAuthorityJSON: true,
		Quarantine:       true,
		StateLabel:       "host artifact quarantine state",
		PruneEntry:       func(raw string, now time.Time) bool { return pruneQuarantine(raw, now, hostQuarantineExpired) },
		DecodeEntry: func(key, _ string, state *HostArtifactQuarantineState) (string, bool) {
			if strings.TrimSpace(state.Key) == "" {
				state.Key = key
			}
			now := time.Now().UTC()
			return state.Key, !hostQuarantineExpired(*state, now)
		},
	})
	if m.Enabled() {
		verify := configuredQuarantineVerifier()
		m.verifier = func(ctx context.Context, state HostArtifactQuarantineState) bool {
			return verifyHostQuarantine(ctx, state, verify)
		}
	}
	return m
}

func (m *HostArtifactQuarantineManager) LoadFromConfigMap(ctx context.Context) error {
	if m == nil {
		return nil
	}
	return m.loadQuarantine(ctx, hostQuarantineExpired)
}

func (m *HostArtifactQuarantineManager) GetActive(key string, now time.Time) (HostArtifactQuarantineState, bool) {
	if m == nil || strings.TrimSpace(key) == "" {
		return HostArtifactQuarantineState{}, false
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	state, ok := m.GetTrimmed(key)
	if !ok || state.ExpiresAt.IsZero() || !state.ExpiresAt.After(now) {
		return HostArtifactQuarantineState{}, false
	}
	if m.verifyAndClear(context.Background(), strings.TrimSpace(key), state) {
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
		if !hostQuarantineExpired(state, now) {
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
	if m == nil || strings.TrimSpace(volumeID) == "" {
		return nil
	}
	volumeID = strings.TrimSpace(volumeID)
	if !m.Enabled() {
		m.verifyVolume(ctx, volumeID, m.Snapshot())
		return nil
	}
	cm, err := m.GetConfigMap(ctx)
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
	m.verifyVolume(ctx, volumeID, updated)
	return nil
}

func (m *HostArtifactQuarantineManager) verifyVolume(ctx context.Context, volumeID string, entries map[string]HostArtifactQuarantineState) {
	for key, state := range entries {
		if strings.TrimSpace(state.VolumeID) == volumeID && state.ExpiresAt.After(time.Now()) {
			m.verifyAndClear(ctx, key, state)
		}
	}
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
		}
		if hostQuarantineExpired(state, now) {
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
		ttl = defaultHostQuarantineTTL
	}
	state.Classification = strings.TrimSpace(state.Classification)
	if state.Classification == "" {
		state.Classification = opennebula.HostArtifactConflictClassification
	}
	state.Reason = strings.TrimSpace(state.Reason)
	if state.Reason == "" {
		state.Reason = hostArtifactReason
	}
	next, err := m.PatchConfigMapKeyWithRetry(ctx, state.Key, func(cm *corev1.ConfigMap, missing bool) (HostArtifactQuarantineState, bool, error) {
		var previous HostArtifactQuarantineState
		if !m.Enabled() {
			previous = m.entries[state.Key]
		} else if !missing {
			if raw, ok := cm.Data[state.Key]; ok {
				if err := decodeAttachmentQuarantine(raw, &previous); err != nil {
					return state, false, err
				}
				if previous.Key != state.Key {
					return state, false, fmt.Errorf("host quarantine key mismatch for %q", state.Key)
				}
			}
		}
		now := time.Now().UTC()
		next := state
		next.LastObservedAt = now
		next.FirstObservedAt = now
		next.FailureCount = 1
		if !hostQuarantineExpired(previous, now) && sameHostArtifactSeries(previous, state) {
			next.FirstObservedAt = previous.FirstObservedAt
			next.FailureCount = previous.FailureCount + 1
		}
		next.ExpiresAt = time.Time{}
		if next.FailureCount >= threshold {
			next.ExpiresAt = now.Add(ttl)
		}
		return next, true, nil
	}, func(cached, next HostArtifactQuarantineState) bool {
		return !cached.LastObservedAt.After(next.LastObservedAt)
	})
	m.pruneCache(hostQuarantineExpired)
	return next, err == nil && next.FailureCount >= threshold, err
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
	return m.Delete(ctx, strings.TrimSpace(key))
}

func (m *HostArtifactQuarantineManager) ClearByVolume(ctx context.Context, volumeID string) error {
	volumeID = strings.TrimSpace(volumeID)
	if m == nil || volumeID == "" {
		return nil
	}
	entries := m.Snapshot()
	now := time.Now().UTC()
	// A cold manager can collect expired entries. Never replace a cached
	// observation with a newer peer hold before the conditional delete.
	if m.Enabled() {
		cm, err := m.GetConfigMap(ctx)
		if err != nil && !errors.IsNotFound(err) {
			return err
		}
		if err == nil {
			for key, raw := range cm.Data {
				if _, cached := entries[key]; cached {
					continue
				}
				var state HostArtifactQuarantineState
				if decodeAttachmentQuarantine(raw, &state) == nil && state.Key == key && hostQuarantineExpired(state, now) {
					entries[key] = state
				}
			}
		}
	}
	var firstErr error
	for key, state := range entries {
		if strings.TrimSpace(state.VolumeID) != volumeID || retainPhysicalHold(state, now) {
			continue
		}
		if _, err := m.removeObserved(ctx, key, state); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (m *HostArtifactQuarantineManager) Snapshot() map[string]HostArtifactQuarantineState {
	if m == nil {
		return nil
	}
	return m.ConfigMapJSONStore.Snapshot()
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

func hostQuarantineExpired(state HostArtifactQuarantineState, now time.Time) bool {
	return quarantineExpired(state.FirstObservedAt, state.LastObservedAt, state.ExpiresAt, now, defaultHostQuarantineTTL)
}

// A deleted PV or Kubernetes node says nothing about the host's LV.
func retainPhysicalHold(state HostArtifactQuarantineState, now time.Time) bool {
	return (state.Classification == opennebula.HostArtifactConflictClassification || state.LVName != "") && !hostQuarantineExpired(state, now)
}
