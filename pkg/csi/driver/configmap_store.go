package driver

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"
)

// ConfigMapJSONStoreOptions configures a ConfigMapJSONStore instance.
type ConfigMapJSONStoreOptions[T any] struct {
	DefaultNamespace bool
	UseAuthorityJSON bool
	Quarantine       bool // Require strict decoding and an observed value before removal.
	StateLabel       string
	PruneEntry       func(raw string, now time.Time) bool
	DecodeEntry      func(key, raw string, state *T) (cacheKey string, keep bool)
}

// ConfigMapJSONStore manages an in-memory cache of typed JSON records backed by a Kubernetes ConfigMap.
// Managers embed it by value without copying after initialization so mu, runtime, namespace, and entries
// remain directly accessible within the package.
type ConfigMapJSONStore[T any] struct {
	mu            sync.RWMutex
	runtime       *KubeRuntime
	namespace     string
	configMapName string
	entries       map[string]T
	opts          ConfigMapJSONStoreOptions[T]
}

// NewConfigMapJSONStore allocates and initializes a ConfigMapJSONStore.
func NewConfigMapJSONStore[T any](runtime *KubeRuntime, namespace, configMapName string, opts ConfigMapJSONStoreOptions[T]) *ConfigMapJSONStore[T] {
	store := &ConfigMapJSONStore[T]{}
	store.init(runtime, namespace, configMapName, opts)
	return store
}

func (s *ConfigMapJSONStore[T]) init(runtime *KubeRuntime, namespace, configMapName string, opts ConfigMapJSONStoreOptions[T]) {
	if opts.DefaultNamespace && strings.TrimSpace(namespace) == "" {
		namespace = namespaceFromServiceAccount()
	}
	s.runtime = runtime
	s.namespace = namespace
	s.configMapName = configMapName
	s.entries = map[string]T{}
	s.opts = opts
}

// Enabled reports whether the store is backed by an active Kubernetes runtime.
func (s *ConfigMapJSONStore[T]) Enabled() bool {
	return s != nil && s.runtime != nil && s.runtime.enabled
}

// GetConfigMap fetches the backing ConfigMap from Kubernetes.
func (s *ConfigMapJSONStore[T]) GetConfigMap(ctx context.Context) (*corev1.ConfigMap, error) {
	return s.runtime.GetConfigMap(ctx, s.namespace, s.configMapName)
}

func (s *ConfigMapJSONStore[T]) stateLabel() string {
	if label := strings.TrimSpace(s.opts.StateLabel); label != "" {
		return label
	}
	return "configmap state"
}

// loadAndPrune is opt-in. Admission reads still use GetConfigMap and retain
// their strict validation. Retry from fresh data if another controller writes.
func (s *ConfigMapJSONStore[T]) loadAndPrune(ctx context.Context) (*corev1.ConfigMap, error) {
	if s.opts.PruneEntry == nil {
		return s.GetConfigMap(ctx)
	}
	var cm *corev1.ConfigMap
	err := retryOnConflict(retry.DefaultRetry, func() error {
		var err error
		cm, err = s.GetConfigMap(ctx)
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		initial := len(cm.Data)
		for key, raw := range cm.Data {
			if strings.TrimSpace(raw) == "" || s.opts.PruneEntry(raw, now) {
				delete(cm.Data, key)
			}
		}
		if len(cm.Data) == initial {
			return nil
		}
		cm, err = s.runtime.client.CoreV1().ConfigMaps(s.namespace).Update(ctx, cm, metav1.UpdateOptions{})
		return err
	})
	return cm, err
}

// Load refreshes the in-memory cache from the backing ConfigMap.
func (s *ConfigMapJSONStore[T]) Load(ctx context.Context) error {
	if !s.Enabled() {
		return nil
	}
	cm, err := s.loadAndPrune(ctx)
	if err != nil {
		if errors.IsNotFound(err) {
			s.mu.Lock()
			s.entries = map[string]T{}
			s.mu.Unlock()
			return nil
		}
		return err
	}
	loaded := map[string]T{}
	for key, raw := range cm.Data {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		var state T
		var decodeErr error
		if s.opts.UseAuthorityJSON {
			decodeErr = unmarshalAuthorityJSON(raw, &state)
		} else {
			decodeErr = json.Unmarshal([]byte(raw), &state)
		}
		if decodeErr != nil {
			klog.Warningf("failed to decode %s %s: %v", s.stateLabel(), key, decodeErr)
			continue
		}
		cacheKey := key
		keep := true
		if s.opts.DecodeEntry != nil {
			cacheKey, keep = s.opts.DecodeEntry(key, raw, &state)
		}
		if keep {
			loaded[cacheKey] = state
		}
	}
	s.mu.Lock()
	s.entries = loaded
	s.mu.Unlock()
	return nil
}

// Get returns the cached value for key if present.
func (s *ConfigMapJSONStore[T]) Get(key string) (T, bool) {
	var zero T
	if s == nil {
		return zero, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	state, ok := s.entries[key]
	return state, ok
}

// GetTrimmed trims whitespace from key and returns the cached value if non-empty and present.
func (s *ConfigMapJSONStore[T]) GetTrimmed(key string) (T, bool) {
	var zero T
	trimmed := strings.TrimSpace(key)
	if s == nil || trimmed == "" {
		return zero, false
	}
	return s.Get(trimmed)
}

// Snapshot returns a shallow copy of the cached entries.
func (s *ConfigMapJSONStore[T]) Snapshot() map[string]T {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	snapshot := make(map[string]T, len(s.entries))
	for key, state := range s.entries {
		snapshot[key] = state
	}
	return snapshot
}

// Persist marshals value as JSON and upserts it into the backing ConfigMap without updating the cache.
func (s *ConfigMapJSONStore[T]) Persist(ctx context.Context, key string, value T) error {
	if !s.Enabled() {
		return nil
	}
	payload, err := json.Marshal(value)
	if err != nil {
		if label := strings.TrimSpace(s.opts.StateLabel); label != "" {
			return fmt.Errorf("failed to marshal %s: %w", label, err)
		}
		return err
	}
	return s.runtime.UpsertConfigMapData(ctx, s.namespace, s.configMapName, map[string]string{
		key: string(payload),
	})
}

// Set persists value to the ConfigMap (when enabled) and updates the in-memory cache.
func (s *ConfigMapJSONStore[T]) Set(ctx context.Context, key string, value T) error {
	if s == nil {
		return nil
	}
	if err := s.Persist(ctx, key, value); err != nil {
		return err
	}
	s.mu.Lock()
	s.entries[key] = value
	s.mu.Unlock()
	return nil
}

// Delete removes key from the backing ConfigMap (when enabled) and from the in-memory cache.
func (s *ConfigMapJSONStore[T]) Delete(ctx context.Context, key string) error {
	if s == nil {
		return nil
	}
	if observed, ok := s.Get(key); ok {
		_, err := s.removeObserved(ctx, key, observed)
		return err
	}
	if s.Enabled() {
		// A cold replica has no observation authorizing quarantine removal.
		// Read through to surface API failures without adopting a peer's hold
		// as the basis for this or a repeated clear.
		if s.opts.Quarantine {
			cm, err := s.GetConfigMap(ctx)
			if errors.IsNotFound(err) {
				return nil
			}
			if err != nil {
				return err
			}
			if raw, present := cm.Data[key]; present {
				var state T
				return decodeAttachmentQuarantine(raw, &state)
			}
			return nil
		}
		return s.runtime.DeleteConfigMapKey(ctx, s.namespace, s.configMapName, key)
	}
	return nil
}

// RefreshKey reloads a single ConfigMap entry into the cache using decode.
func (s *ConfigMapJSONStore[T]) RefreshKey(ctx context.Context, key string, decode func(raw string, present bool) (T, bool, error)) error {
	key = strings.TrimSpace(key)
	if !s.Enabled() || key == "" {
		return nil
	}
	cm, err := s.GetConfigMap(ctx)
	if err != nil {
		if errors.IsNotFound(err) {
			s.mu.Lock()
			delete(s.entries, key)
			s.mu.Unlock()
			return nil
		}
		return err
	}
	raw, present := cm.Data[key]
	state, keep, err := decode(raw, present)
	if err != nil {
		return err
	}
	s.mu.Lock()
	if keep {
		s.entries[key] = state
	} else {
		delete(s.entries, key)
	}
	s.mu.Unlock()
	return nil
}

// UpdateConfigMapKey reads, mutates, and persists a single key via ConfigMap Get + Create/Update.
func (s *ConfigMapJSONStore[T]) UpdateConfigMapKey(
	ctx context.Context,
	key string,
	retryConflicts bool,
	decode func(cm *corev1.ConfigMap, missing bool) (T, error),
	apply func(*T) error,
) (T, error) {
	var zero T
	if s == nil {
		return zero, nil
	}
	if !s.Enabled() {
		state, _ := s.Get(key)
		if err := apply(&state); err != nil {
			return state, err
		}
		s.mu.Lock()
		s.entries[key] = state
		s.mu.Unlock()
		return state, nil
	}

	cmClient := s.runtime.client.CoreV1().ConfigMaps(s.namespace)
	var state T
	update := func() error {
		cm, err := cmClient.Get(ctx, s.configMapName, metav1.GetOptions{})
		missing := errors.IsNotFound(err)
		if err != nil && !missing {
			return err
		}
		if missing {
			cm = &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: s.configMapName, Namespace: s.namespace}}
		}
		state, err = decode(cm, missing)
		if err != nil {
			return err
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
		cm.Data[key] = string(payload)
		if missing {
			_, err = cmClient.Create(ctx, cm, metav1.CreateOptions{})
			if errors.IsAlreadyExists(err) {
				return errors.NewConflict(corev1.Resource("configmaps"), s.configMapName, err)
			}
		} else {
			_, err = cmClient.Update(ctx, cm, metav1.UpdateOptions{})
		}
		return err
	}
	var err error
	if retryConflicts {
		err = retryOnConflict(retry.DefaultRetry, update)
	} else {
		err = update()
	}
	if err != nil {
		return state, err
	}
	s.mu.Lock()
	s.entries[key] = state
	s.mu.Unlock()
	return state, nil
}

// PatchConfigMapKeyWithRetry reads, computes, and persists a single key via optimistic merge patch with conflict retry.
func (s *ConfigMapJSONStore[T]) PatchConfigMapKeyWithRetry(
	ctx context.Context,
	key string,
	compute func(cm *corev1.ConfigMap, missing bool) (T, bool, error),
	shouldCache func(cached, next T) bool,
) (T, error) {
	var zero T
	if s == nil {
		return zero, nil
	}
	if !s.Enabled() {
		s.mu.Lock()
		defer s.mu.Unlock()
		current, accepted, err := compute(nil, true)
		if err != nil {
			return current, err
		}
		if accepted && (shouldCache == nil || shouldCache(s.entries[key], current)) {
			s.entries[key] = current
		}
		return current, nil
	}

	client := s.runtime.client.CoreV1().ConfigMaps(s.namespace)
	var current T
	err := retryOnConflict(retry.DefaultRetry, func() error {
		cm, err := s.loadAndPrune(ctx)
		missing := errors.IsNotFound(err)
		if err != nil && !missing {
			return err
		}
		var accepted bool
		current, accepted, err = compute(cm, missing)
		if err != nil || !accepted {
			return err
		}
		payload, err := json.Marshal(current)
		if err != nil {
			return err
		}
		data := map[string]string{key: string(payload)}
		if missing {
			_, err := client.Create(ctx, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: s.configMapName, Namespace: s.namespace},
				Data:       data,
			}, metav1.CreateOptions{})
			if errors.IsAlreadyExists(err) {
				return errors.NewConflict(corev1.Resource("configmaps"), s.configMapName, err)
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
	s.mu.Lock()
	if shouldCache == nil || shouldCache(s.entries[key], current) {
		s.entries[key] = current
	}
	s.mu.Unlock()
	return current, nil
}

// WatchSync continuously loads and watches the backing ConfigMap until ctx is canceled.
func (s *ConfigMapJSONStore[T]) WatchSync(ctx context.Context, watchTimeout, resyncInterval, retryWait time.Duration, logLabel string) {
	if !s.Enabled() {
		return
	}
	_ = s.Load(ctx)
	for {
		if err := s.watchOnce(ctx, watchTimeout, resyncInterval); err != nil && ctx.Err() == nil {
			klog.V(2).InfoS(logLabel+" watch failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(retryWait):
		}
	}
}

func (s *ConfigMapJSONStore[T]) watchOnce(ctx context.Context, watchTimeout, resyncInterval time.Duration) error {
	timeout := int64(watchTimeout.Seconds())
	ns := strings.TrimSpace(s.namespace)
	if ns == "" {
		ns = namespaceFromServiceAccount()
	}
	watcher, err := s.runtime.client.CoreV1().ConfigMaps(ns).Watch(ctx, metav1.ListOptions{
		FieldSelector:  fields.OneTermEqualSelector("metadata.name", s.configMapName).String(),
		TimeoutSeconds: &timeout,
	})
	if err != nil {
		return err
	}
	defer watcher.Stop()

	ticker := time.NewTicker(resyncInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case _, ok := <-watcher.ResultChan():
			if !ok {
				return nil
			}
			_ = s.Load(ctx)
		case <-ticker.C:
			_ = s.Load(ctx)
		}
	}
}

// A successful provider read authorizes removal of only the observation it
// checked. A renewed entry or a failed write must continue blocking admission.
func (s *ConfigMapJSONStore[T]) removeObserved(ctx context.Context, key string, observed T) (bool, error) {
	if s.Enabled() {
		changed := false
		var initial *corev1.ConfigMap
		err := retryOnConflict(retry.DefaultRetry, func() error {
			cm, err := s.GetConfigMap(ctx)
			if errors.IsNotFound(err) {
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
			var decodeErr error
			if s.opts.Quarantine {
				decodeErr = decodeAttachmentQuarantine(raw, &current)
			} else if s.opts.UseAuthorityJSON {
				decodeErr = unmarshalAuthorityJSON(raw, &current)
			} else {
				decodeErr = json.Unmarshal([]byte(raw), &current)
			}
			if decodeErr != nil {
				return decodeErr
			}

			// Persisted timestamps have no monotonic clock component. Compare
			// their wire representations while preserving strict quarantine decoding.
			encoded, encodeErr := json.Marshal(observed)
			if encodeErr != nil {
				return encodeErr
			}
			var normalized T
			if err := json.Unmarshal(encoded, &normalized); err != nil {
				return err
			}
			if !reflect.DeepEqual(current, normalized) {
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
