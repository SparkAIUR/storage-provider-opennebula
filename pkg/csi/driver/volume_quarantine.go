package driver

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

const volumeQuarantineStateConfigMapName = "opennebula-csi-volume-quarantine-state"

type VolumeQuarantineState struct {
	VolumeID        string    `json:"volumeID"`
	Reason          string    `json:"reason"`
	Classification  string    `json:"classification"`
	Message         string    `json:"message"`
	RequestedNode   string    `json:"requestedNode,omitempty"`
	OwnerVMIDs      []int     `json:"ownerVMIDs,omitempty"`
	FailureCount    int       `json:"failureCount"`
	FirstObservedAt time.Time `json:"firstObservedAt"`
	LastObservedAt  time.Time `json:"lastObservedAt"`
	ExpiresAt       time.Time `json:"expiresAt"`
}

type VolumeQuarantineManager struct {
	ConfigMapJSONStore[VolumeQuarantineState]
}

func NewVolumeQuarantineManager(runtime *KubeRuntime, namespace string) *VolumeQuarantineManager {
	m := &VolumeQuarantineManager{}
	m.init(runtime, namespace, volumeQuarantineStateConfigMapName, ConfigMapJSONStoreOptions[VolumeQuarantineState]{
		DefaultNamespace: true,
		UseAuthorityJSON: true,
		StateLabel:       "volume quarantine state",
		DecodeEntry: func(key, _ string, state *VolumeQuarantineState) (string, bool) {
			if strings.TrimSpace(state.VolumeID) == "" {
				state.VolumeID = key
			}
			now := time.Now().UTC()
			return state.VolumeID, state.ExpiresAt.IsZero() || state.ExpiresAt.After(now)
		},
	})
	return m
}

func (m *VolumeQuarantineManager) LoadFromConfigMap(ctx context.Context) error {
	if m == nil {
		return nil
	}
	return m.Load(ctx)
}

func (m *VolumeQuarantineManager) GetActive(volumeID string, now time.Time) (VolumeQuarantineState, bool) {
	if m == nil || strings.TrimSpace(volumeID) == "" {
		return VolumeQuarantineState{}, false
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	state, ok := m.Get(volumeID)
	if !ok || state.ExpiresAt.IsZero() || !state.ExpiresAt.After(now) {
		return VolumeQuarantineState{}, false
	}
	return state, true
}

func (m *VolumeQuarantineManager) RefreshEntry(ctx context.Context, volumeID string) error {
	if m == nil {
		return nil
	}
	trimmed := strings.TrimSpace(volumeID)
	return m.RefreshKey(ctx, trimmed, func(raw string, _ bool) (VolumeQuarantineState, bool, error) {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			return VolumeQuarantineState{}, false, nil
		}
		var state VolumeQuarantineState
		if err := unmarshalAuthorityJSON(raw, &state); err != nil {
			return VolumeQuarantineState{}, false, err
		}
		if strings.TrimSpace(state.VolumeID) == "" {
			state.VolumeID = trimmed
		}
		if !state.ExpiresAt.IsZero() && !state.ExpiresAt.After(time.Now().UTC()) {
			return VolumeQuarantineState{}, false, nil
		}
		return state, true, nil
	})
}

func (m *VolumeQuarantineManager) MarkFailure(ctx context.Context, state VolumeQuarantineState, threshold int, ttl time.Duration) (VolumeQuarantineState, bool, error) {
	if m == nil || strings.TrimSpace(state.VolumeID) == "" {
		return state, false, nil
	}
	if threshold <= 0 {
		threshold = 2
	}
	if ttl <= 0 {
		ttl = 30 * time.Minute
	}
	state.VolumeID = strings.TrimSpace(state.VolumeID)
	state.Reason = strings.TrimSpace(state.Reason)
	state.Classification = strings.TrimSpace(state.Classification)
	state.RequestedNode = strings.TrimSpace(state.RequestedNode)
	state.OwnerVMIDs = slices.Clone(state.OwnerVMIDs)
	sort.Ints(state.OwnerVMIDs)

	// Recompute the series from the latest ConfigMap on every conflict. The
	// store holds its cache lock while computing in memory-only mode.
	next, err := m.PatchConfigMapKeyWithRetry(ctx, state.VolumeID, func(cm *corev1.ConfigMap, missing bool) (VolumeQuarantineState, bool, error) {
		var previous VolumeQuarantineState
		if !m.Enabled() {
			previous = m.entries[state.VolumeID]
		} else if !missing {
			if raw, ok := cm.Data[state.VolumeID]; ok {
				if err := decodeAttachmentQuarantine(raw, &previous); err != nil {
					return state, false, err
				}
				if previous.VolumeID != state.VolumeID {
					return state, false, fmt.Errorf("quarantine volume identity mismatch for %q", state.VolumeID)
				}
			}
		}
		now := time.Now().UTC()
		next := state
		next.LastObservedAt = now
		next.FirstObservedAt = now
		next.FailureCount = 1
		if previous.VolumeID != "" && sameQuarantineSeries(previous, next) {
			next.FirstObservedAt = previous.FirstObservedAt
			next.FailureCount = previous.FailureCount + 1
		}
		next.ExpiresAt = time.Time{}
		if next.FailureCount >= threshold {
			next.ExpiresAt = now.Add(ttl)
		}
		return next, true, nil
	}, func(cached, next VolumeQuarantineState) bool {
		return !cached.LastObservedAt.After(next.LastObservedAt)
	})
	return next, err == nil && next.FailureCount >= threshold, err
}

func sameQuarantineSeries(previous, next VolumeQuarantineState) bool {
	return strings.TrimSpace(previous.Reason) == strings.TrimSpace(next.Reason) &&
		strings.TrimSpace(previous.Classification) == strings.TrimSpace(next.Classification) &&
		strings.TrimSpace(previous.RequestedNode) == strings.TrimSpace(next.RequestedNode)
}

func (m *VolumeQuarantineManager) Clear(ctx context.Context, volumeID string) error {
	if m == nil || strings.TrimSpace(volumeID) == "" {
		return nil
	}
	return m.Delete(ctx, strings.TrimSpace(volumeID))
}

// clearIfCurrent is for cleanup based on a prior Snapshot. A new failure
// invalidates the cleanup decision, even when the volume ID is unchanged.
func (m *VolumeQuarantineManager) clearIfCurrent(ctx context.Context, volumeID string, observed VolumeQuarantineState) error {
	volumeID = strings.TrimSpace(volumeID)
	if m == nil || volumeID == "" || observed.VolumeID != volumeID {
		return nil
	}
	if m.Enabled() {
		cm, err := m.GetConfigMap(ctx)
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		if err == nil {
			if raw, ok := cm.Data[volumeID]; ok {
				var current VolumeQuarantineState
				if err := decodeAttachmentQuarantine(raw, &current); err != nil {
					return err
				}
				if reflect.DeepEqual(current, observed) {
					if err := m.runtime.deleteConfigMapKeyIfCurrent(ctx, cm, volumeID, raw); err != nil {
						return err
					}
				}
			}
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if reflect.DeepEqual(m.entries[volumeID], observed) {
		delete(m.entries, volumeID)
	}
	return nil
}

func (m *VolumeQuarantineManager) Snapshot() map[string]VolumeQuarantineState {
	if m == nil {
		return nil
	}
	return m.ConfigMapJSONStore.Snapshot()
}
