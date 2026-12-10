package driver

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
)

const stickyAttachmentStateConfigMapName = "opennebula-csi-sticky-attachment-state"
const stickyAttachmentWatchResync = 30 * time.Second
const stickyAttachmentWatchTimeout = 10 * time.Minute
const stickyAttachmentWatchRetryWait = 5 * time.Second

type StickyAttachmentState struct {
	VolumeID           string    `json:"volumeID"`
	NodeID             string    `json:"nodeID"`
	Backend            string    `json:"backend"`
	DatastoreID        int       `json:"datastoreID"`
	PVCNamespace       string    `json:"pvcNamespace"`
	PVCName            string    `json:"pvcName"`
	PVCUID             types.UID `json:"pvcUID,omitempty"`
	StartedAt          time.Time `json:"startedAt"`
	ExpiresAt          time.Time `json:"expiresAt"`
	GraceSeconds       int       `json:"graceSeconds"`
	Reason             string    `json:"reason"`
	LastKnownNodeReady bool      `json:"lastKnownNodeReady"`
}

func (s StickyAttachmentState) pvcEventContext() *VolumeRuntimeContext {
	return &VolumeRuntimeContext{PVCNamespace: s.PVCNamespace, PVCName: s.PVCName, PVCUID: s.PVCUID}
}

type StickyAttachmentManager struct {
	ConfigMapJSONStore[StickyAttachmentState]
}

func NewStickyAttachmentManager(runtime *KubeRuntime, namespace string) *StickyAttachmentManager {
	m := &StickyAttachmentManager{}
	m.init(runtime, namespace, stickyAttachmentStateConfigMapName, ConfigMapJSONStoreOptions[StickyAttachmentState]{
		DefaultNamespace: false,
		UseAuthorityJSON: false,
		StateLabel:       "sticky attachment state",
		DecodeEntry: func(key, _ string, state *StickyAttachmentState) (string, bool) {
			if strings.TrimSpace(state.VolumeID) == "" {
				state.VolumeID = key
			}
			return state.VolumeID, true
		},
	})
	return m
}

func (m *StickyAttachmentManager) StartGrace(ctx context.Context, state StickyAttachmentState) error {
	if m == nil {
		return nil
	}
	if strings.TrimSpace(state.VolumeID) == "" {
		return fmt.Errorf("volumeID is required")
	}
	return m.Set(ctx, state.VolumeID, state)
}

func (m *StickyAttachmentManager) Get(volumeID string) (StickyAttachmentState, bool) {
	if m == nil {
		return StickyAttachmentState{}, false
	}
	return m.ConfigMapJSONStore.Get(volumeID)
}

func (m *StickyAttachmentManager) Snapshot() map[string]StickyAttachmentState {
	if m == nil {
		return map[string]StickyAttachmentState{}
	}
	return m.ConfigMapJSONStore.Snapshot()
}

func (m *StickyAttachmentManager) Clear(ctx context.Context, volumeID string) error {
	if m == nil || strings.TrimSpace(volumeID) == "" {
		return nil
	}
	return m.Delete(ctx, volumeID)
}

func (state StickyAttachmentState) maintenanceHold() bool {
	return state.Reason == maintenanceStickyReason || state.Reason == maintenanceReleaseReason
}

func (state StickyAttachmentState) matchesExpiredPublishMoveGrace(volume, node string, binding *VolumeRuntimeContext) bool {
	return state.VolumeID == volume && state.NodeID == node && state.Backend == "local" &&
		state.PVCUID == binding.PVCUID && state.PVCName == binding.PVCName && state.PVCNamespace == binding.PVCNamespace &&
		!state.StartedAt.IsZero() && !state.ExpiresAt.Before(state.StartedAt) && !state.ExpiresAt.After(time.Now())
}

func (m *StickyAttachmentManager) recheckReleasedPublishMoveGrace(ctx context.Context, volume, node string, binding *VolumeRuntimeContext, expected StickyAttachmentState) error {
	deny := attachmentEvidenceUnavailable("pending Publish destination detach custody is unverified", nil)
	if m == nil || !m.Enabled() || expected.Reason != maintenanceReleaseReason || !expected.LastKnownNodeReady ||
		!expected.matchesExpiredPublishMoveGrace(volume, node, binding) || expected.DatastoreID != binding.DatastoreID ||
		expected.GraceSeconds < 0 || expected.ExpiresAt.Sub(expected.StartedAt) != time.Duration(expected.GraceSeconds)*time.Second {
		return deny
	}
	if !m.publishMoveMaintenanceInactive(ctx) {
		return deny
	}
	cm, err := m.GetConfigMap(ctx)
	var current StickyAttachmentState
	if err != nil || unmarshalAuthorityJSON(cm.Data[volume], &current) != nil || current != expected {
		return deny
	}
	return ctx.Err()
}

func (m *StickyAttachmentManager) publishMoveMaintenanceInactive(ctx context.Context) bool {
	cm, err := m.runtime.GetConfigMap(ctx, m.namespace, hotplugStateConfigMapName)
	if err != nil {
		return errors.IsNotFound(err)
	}
	active, _ := maintenanceModeActive(cm.Data)
	return !active
}

func (m *StickyAttachmentManager) clearReleasedPublishMoveGrace(ctx context.Context, volume, node string, binding *VolumeRuntimeContext, maintenanceRelease string) error {
	deny := attachmentEvidenceUnavailable("pending Publish destination detach grace is unverified", nil)
	if m == nil || !m.Enabled() {
		if maintenanceRelease != "" {
			return deny
		}
		return nil
	}
	if maintenanceRelease != "" && !m.publishMoveMaintenanceInactive(ctx) {
		return deny
	}
	matches := func(state StickyAttachmentState) bool {
		releasedHold := (state.Reason == "stateful_restart" && binding.RestartMode == restartOptimizationAnnotationValue) ||
			state.maintenanceHold()
		return releasedHold && state.matchesExpiredPublishMoveGrace(volume, node, binding) &&
			(maintenanceRelease == "" || publishMoveDigest(state) == maintenanceRelease)
	}
	read := func() (*corev1.ConfigMap, string, error) {
		cm, err := m.GetConfigMap(ctx)
		if errors.IsNotFound(err) {
			return nil, "", nil
		}
		if err != nil {
			return nil, "", err
		}
		raw, present := cm.Data[volume]
		if present && raw == "" {
			return nil, "", deny
		}
		return cm, raw, nil
	}
	cm, raw, err := read()
	if err != nil {
		return deny
	}
	var released StickyAttachmentState
	if raw != "" {
		if err := unmarshalAuthorityJSON(raw, &released); err != nil || released.VolumeID != volume {
			return deny
		}
		if released.NodeID != node {
			if maintenanceRelease != "" {
				return deny
			}
			return nil
		}
		if !matches(released) || m.runtime.deleteConfigMapKeyIfCurrent(ctx, cm, volume, raw) != nil {
			return deny
		}
		if _, remaining, err := read(); err != nil || remaining != "" {
			return deny
		}
	}
	m.mu.Lock()
	if cached := m.entries[volume]; matches(cached) && (raw == "" || cached == released) {
		delete(m.entries, volume)
	}
	m.mu.Unlock()
	return nil
}

func (m *StickyAttachmentManager) Update(ctx context.Context, state StickyAttachmentState) error {
	if m == nil {
		return nil
	}
	if strings.TrimSpace(state.VolumeID) == "" {
		return fmt.Errorf("volumeID is required")
	}
	return m.Set(ctx, state.VolumeID, state)
}

func (m *StickyAttachmentManager) ListExpired(now time.Time) []StickyAttachmentState {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	expired := make([]StickyAttachmentState, 0)
	for _, entry := range m.entries {
		if !entry.ExpiresAt.After(now) {
			expired = append(expired, entry)
		}
	}
	return expired
}

func (m *StickyAttachmentManager) ListByReason(reason string) []StickyAttachmentState {
	if m == nil {
		return nil
	}
	reason = strings.TrimSpace(reason)
	m.mu.RLock()
	defer m.mu.RUnlock()
	states := make([]StickyAttachmentState, 0)
	for _, entry := range m.entries {
		if strings.TrimSpace(entry.Reason) == reason {
			states = append(states, entry)
		}
	}
	sort.Slice(states, func(i, j int) bool {
		return states[i].VolumeID < states[j].VolumeID
	})
	return states
}

func (m *StickyAttachmentManager) LoadFromConfigMap(ctx context.Context) error {
	if m == nil {
		return nil
	}
	return m.Load(ctx)
}

func (m *StickyAttachmentManager) RunConfigMapSync(ctx context.Context) {
	if m == nil {
		return
	}
	m.WatchSync(ctx, stickyAttachmentWatchTimeout, stickyAttachmentWatchResync, stickyAttachmentWatchRetryWait, "Sticky attachment state")
}
