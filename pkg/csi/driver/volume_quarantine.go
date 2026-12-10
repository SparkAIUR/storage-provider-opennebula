package driver

import (
	"context"
	"sort"
	"strings"
	"time"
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
	now := time.Now().UTC()
	state.VolumeID = strings.TrimSpace(state.VolumeID)
	state.Reason = strings.TrimSpace(state.Reason)
	state.Classification = strings.TrimSpace(state.Classification)
	state.RequestedNode = strings.TrimSpace(state.RequestedNode)
	sort.Ints(state.OwnerVMIDs)
	state.LastObservedAt = now

	previous, hadPrevious := m.Get(state.VolumeID)
	if hadPrevious && sameQuarantineSeries(previous, state) {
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

	if err := m.Set(ctx, state.VolumeID, state); err != nil {
		return state, active, err
	}
	return state, active, nil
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

func (m *VolumeQuarantineManager) Snapshot() map[string]VolumeQuarantineState {
	if m == nil {
		return nil
	}
	return m.ConfigMapJSONStore.Snapshot()
}
