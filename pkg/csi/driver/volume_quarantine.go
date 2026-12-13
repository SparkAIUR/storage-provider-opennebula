package driver

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"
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
	quarantineStore[VolumeQuarantineState]
}

func NewVolumeQuarantineManager(runtime *KubeRuntime, namespace string) *VolumeQuarantineManager {
	m := &VolumeQuarantineManager{}
	m.init(runtime, namespace, volumeQuarantineStateConfigMapName, ConfigMapJSONStoreOptions[VolumeQuarantineState]{
		DefaultNamespace: true,
		UseAuthorityJSON: true,
		StateLabel:       "volume quarantine state",
		PruneEntry:       func(raw string, now time.Time) bool { return pruneQuarantine(raw, now, volumeQuarantineExpired) },
		DecodeEntry: func(key, _ string, state *VolumeQuarantineState) (string, bool) {
			if strings.TrimSpace(state.VolumeID) == "" {
				state.VolumeID = key
			}
			now := time.Now().UTC()
			return state.VolumeID, !volumeQuarantineExpired(*state, now)
		},
	})
	if m.Enabled() {
		verify := configuredQuarantineVerifier()
		m.verifier = func(ctx context.Context, state VolumeQuarantineState) bool {
			return validQuarantineObservation(state.FailureCount, state.FirstObservedAt, state.LastObservedAt, state.ExpiresAt) &&
				(state.Reason == metadataDriftReason || state.Classification == metadataDriftClassification) &&
				verify(ctx, opennebula.HostArtifactAttachmentTarget{VolumeHandle: state.VolumeID, NodeName: state.RequestedNode})
		}
	}
	return m
}

func (m *VolumeQuarantineManager) LoadFromConfigMap(ctx context.Context) error {
	if m == nil {
		return nil
	}
	return m.loadQuarantine(ctx, volumeQuarantineExpired)
}

func (m *VolumeQuarantineManager) GetActive(volumeID string, now time.Time) (VolumeQuarantineState, bool) {
	if m == nil || strings.TrimSpace(volumeID) == "" {
		return VolumeQuarantineState{}, false
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	volumeID = strings.TrimSpace(volumeID)
	state, ok := m.Get(volumeID)
	if !ok || state.ExpiresAt.IsZero() || !state.ExpiresAt.After(now) {
		return VolumeQuarantineState{}, false
	}
	if state.VolumeID == volumeID && m.verifyAndClear(context.Background(), volumeID, state) {
		return VolumeQuarantineState{}, false
	}
	return state, true
}

func (m *VolumeQuarantineManager) RefreshEntry(ctx context.Context, volumeID string) error {
	if m == nil {
		return nil
	}
	trimmed := strings.TrimSpace(volumeID)
	err := m.RefreshKey(ctx, trimmed, func(raw string, _ bool) (VolumeQuarantineState, bool, error) {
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
		if volumeQuarantineExpired(state, time.Now().UTC()) {
			return VolumeQuarantineState{}, false, nil
		}
		return state, true, nil
	})
	if err == nil {
		if state, ok := m.Get(trimmed); ok && state.VolumeID == trimmed && state.ExpiresAt.After(time.Now()) {
			m.verifyAndClear(ctx, trimmed, state)
		}
	}
	return err
}

func (m *VolumeQuarantineManager) MarkFailure(ctx context.Context, state VolumeQuarantineState, threshold int, ttl time.Duration) (VolumeQuarantineState, bool, error) {
	if m == nil || strings.TrimSpace(state.VolumeID) == "" {
		return state, false, nil
	}
	if threshold <= 0 {
		threshold = 2
	}
	if ttl <= 0 {
		ttl = defaultVolumeQuarantineTTL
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
		if previous.VolumeID != "" && !volumeQuarantineExpired(previous, now) && sameQuarantineSeries(previous, next) {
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
	m.pruneCache(volumeQuarantineExpired)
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
	_, err := m.removeObserved(ctx, volumeID, observed)
	return err
}

func (m *VolumeQuarantineManager) Snapshot() map[string]VolumeQuarantineState {
	if m == nil {
		return nil
	}
	return m.ConfigMapJSONStore.Snapshot()
}

const (
	defaultVolumeQuarantineTTL = 30 * time.Minute
	defaultHostQuarantineTTL   = time.Hour
)

// A zero expiry is a below-threshold observation, not an indefinite hold.
func quarantineExpired(first, last, expiry, now time.Time, ttl time.Duration) bool {
	if !expiry.IsZero() {
		return !expiry.After(now)
	}
	if last.IsZero() {
		last = first
	}
	return last.IsZero() || !last.Add(ttl).After(now)
}

func pruneQuarantine[T any](raw string, now time.Time, expired func(T, time.Time) bool) bool {
	// Discard empty legacy placeholders and broken JSON. Preserve ambiguous
	// protection records (duplicate/unknown fields or absent expiry) for
	// strict admission checks instead of interpreting them as expired.
	switch strings.TrimSpace(raw) {
	case "", "null", "{}", `""`, "[]":
		return true
	}
	if !json.Valid([]byte(raw)) {
		return true
	}
	var state T
	return decodeAttachmentQuarantine(raw, &state) == nil && expired(state, now)
}

func volumeQuarantineExpired(state VolumeQuarantineState, now time.Time) bool {
	return quarantineExpired(state.FirstObservedAt, state.LastObservedAt, state.ExpiresAt, now, defaultVolumeQuarantineTTL)
}

type quarantineStore[T any] struct {
	ConfigMapJSONStore[T]
	sweepOnce sync.Once
	verifier  func(context.Context, T) bool
	nextCheck map[string]time.Time
}

// Driver.Run supplies the controller lifetime context on initial load. Leader
// reloads must not start additional sweepers or replace that context.
func (s *quarantineStore[T]) loadQuarantine(ctx context.Context, expired func(T, time.Time) bool) error {
	if s.Enabled() && ctx.Done() != nil {
		s.sweepOnce.Do(func() {
			go func() {
				ticker := time.NewTicker(5 * time.Minute)
				defer ticker.Stop()
				for {
					select {
					case <-ctx.Done():
						return
					case <-ticker.C:
						if _, err := s.loadAndPrune(ctx); err != nil && !apierrors.IsNotFound(err) && ctx.Err() == nil {
							klog.V(2).InfoS("Quarantine sweep failed", "configMap", s.configMapName, "err", err)
						}
						s.pruneCache(expired)
					}
				}
			}()
		})
	}
	return s.Load(ctx)
}

func (s *quarantineStore[T]) pruneCache(expired func(T, time.Time) bool) {
	now := time.Now().UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, state := range s.entries {
		if expired(state, now) {
			delete(s.entries, key)
		}
	}
	for key, next := range s.nextCheck {
		if !next.After(now) {
			delete(s.nextCheck, key)
		}
	}
}

// Reserve a check before making any network calls. Concurrent queries and
// unsuccessful checks leave the hold active until the next verification.
func (s *quarantineStore[T]) verifyAndClear(ctx context.Context, key string, observed T) bool {
	now := time.Now()
	s.mu.Lock()
	if s.verifier == nil || now.Before(s.nextCheck[key]) {
		s.mu.Unlock()
		return false
	}
	if s.nextCheck == nil {
		s.nextCheck = make(map[string]time.Time)
	}
	s.nextCheck[key] = now.Add(30 * time.Second)
	s.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if !s.verifier(ctx, observed) || ctx.Err() != nil {
		return false
	}
	cleared, err := s.removeObserved(ctx, key, observed)
	if err != nil {
		klog.V(2).InfoS("Failed to clear verified quarantine", "configMap", s.configMapName, "key", key, "err", err)
	}
	return cleared
}

// A successful provider read authorizes removal of only the observation it
// checked. A renewed entry or a failed write must continue blocking admission.
func (s *quarantineStore[T]) removeObserved(ctx context.Context, key string, observed T) (bool, error) {
	if s.Enabled() {
		changed := false
		var initial *corev1.ConfigMap
		err := retryOnConflict(retry.DefaultRetry, func() error {
			cm, err := s.GetConfigMap(ctx)
			if apierrors.IsNotFound(err) {
				return nil
			}
			if err != nil {
				return err
			}
			if initial != nil && cm.UID != initial.UID {
				changed = true
				return nil
			}
			initial = cm
			raw, ok := cm.Data[key]
			if !ok {
				return nil
			}
			var current T
			if err := decodeAttachmentQuarantine(raw, &current); err != nil {
				return err
			}
			if !reflect.DeepEqual(current, observed) {
				changed = true
				return nil
			}
			delete(cm.Data, key)
			_, err = s.runtime.client.CoreV1().ConfigMaps(s.namespace).Update(ctx, cm, metav1.UpdateOptions{})
			return err
		})
		if err != nil || changed {
			return false, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if current, ok := s.entries[key]; ok && !reflect.DeepEqual(current, observed) {
		return false, nil
	}
	delete(s.entries, key)
	return true, nil
}
