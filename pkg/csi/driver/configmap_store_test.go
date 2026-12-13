package driver

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

type testStoreEntry struct {
	ID    string `json:"id"`
	Value int    `json:"value"`
	Keep  bool   `json:"keep"`
}

func TestConfigMapJSONStoreInMemoryAndNilSafety(t *testing.T) {
	var nilStore *ConfigMapJSONStore[testStoreEntry]
	require.False(t, nilStore.Enabled())
	_, ok := nilStore.Get("k1")
	require.False(t, ok)
	_, ok = nilStore.GetTrimmed(" k1 ")
	require.False(t, ok)
	require.Nil(t, nilStore.Snapshot())
	require.NoError(t, nilStore.Load(context.Background()))
	require.NoError(t, nilStore.Set(context.Background(), "k1", testStoreEntry{ID: "k1"}))
	require.NoError(t, nilStore.Delete(context.Background(), "k1"))
	require.NoError(t, nilStore.RefreshKey(context.Background(), "k1", func(string, bool) (testStoreEntry, bool, error) {
		return testStoreEntry{}, false, nil
	}))

	store := NewConfigMapJSONStore(nil, "", "test-cm", ConfigMapJSONStoreOptions[testStoreEntry]{
		DefaultNamespace: true,
	})
	require.False(t, store.Enabled())
	require.Equal(t, namespaceFromServiceAccount(), store.namespace)

	rawStore := NewConfigMapJSONStore(nil, "", "test-cm", ConfigMapJSONStoreOptions[testStoreEntry]{
		DefaultNamespace: false,
	})
	require.Equal(t, "", rawStore.namespace)

	require.NoError(t, store.Set(context.Background(), "k1", testStoreEntry{ID: "k1", Value: 42}))
	got, ok := store.Get("k1")
	require.True(t, ok)
	require.Equal(t, 42, got.Value)
	got, ok = store.GetTrimmed("  k1  ")
	require.True(t, ok)
	require.Equal(t, 42, got.Value)
	_, ok = store.GetTrimmed("   ")
	require.False(t, ok)

	snap := store.Snapshot()
	require.Len(t, snap, 1)
	snap["k2"] = testStoreEntry{ID: "k2"}
	_, ok = store.Get("k2")
	require.False(t, ok)

	require.NoError(t, store.Delete(context.Background(), "k1"))
	_, ok = store.Get("k1")
	require.False(t, ok)
}

func TestConfigMapJSONStoreLoadAndAuthorityJSON(t *testing.T) {
	ctx := context.Background()
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "store-cm", Namespace: "default"},
		Data: map[string]string{
			"k-valid": `{"value":10,"keep":true}`,
			"k-drop":  `{"id":"k-drop","value":20,"keep":false}`,
			"k-dup":   `{"id":"k-dup","ID":"other","value":30,"keep":true}`,
			"k-bad":   `{not-json`,
		},
	}
	client := fake.NewSimpleClientset(cm)
	rt := &KubeRuntime{client: client, enabled: true}

	authStore := NewConfigMapJSONStore(rt, "default", "store-cm", ConfigMapJSONStoreOptions[testStoreEntry]{
		UseAuthorityJSON: true,
		StateLabel:       "test state",
		DecodeEntry: func(key, _ string, state *testStoreEntry) (string, bool) {
			if strings.TrimSpace(state.ID) == "" {
				state.ID = key
			}
			return state.ID, state.Keep
		},
	})
	require.NoError(t, authStore.Load(ctx))
	snap := authStore.Snapshot()
	require.Len(t, snap, 1)
	require.Equal(t, testStoreEntry{ID: "k-valid", Value: 10, Keep: true}, snap["k-valid"])

	// Without authority JSON, duplicate folded keys are accepted by encoding/json.
	stdStore := NewConfigMapJSONStore(rt, "default", "store-cm", ConfigMapJSONStoreOptions[testStoreEntry]{
		UseAuthorityJSON: false,
	})
	require.NoError(t, stdStore.Load(ctx))
	require.Len(t, stdStore.Snapshot(), 3)

	// Missing ConfigMap clears existing in-memory cache without error.
	require.NoError(t, client.CoreV1().ConfigMaps("default").Delete(ctx, "store-cm", metav1.DeleteOptions{}))
	require.NoError(t, authStore.Load(ctx))
	require.Empty(t, authStore.Snapshot())
}

func TestConfigMapJSONStoreSetDeleteAndRefreshKey(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	rt := &KubeRuntime{client: client, enabled: true}
	store := NewConfigMapJSONStore(rt, "default", "store-cm", ConfigMapJSONStoreOptions[testStoreEntry]{
		StateLabel: "test state",
	})

	require.NoError(t, store.Set(ctx, "k1", testStoreEntry{ID: "k1", Value: 1, Keep: true}))
	require.NoError(t, store.Set(ctx, "k2", testStoreEntry{ID: "k2", Value: 2, Keep: true}))

	cm, err := client.CoreV1().ConfigMaps("default").Get(ctx, "store-cm", metav1.GetOptions{})
	require.NoError(t, err)
	require.Contains(t, cm.Data, "k1")
	require.Contains(t, cm.Data, "k2")

	// External update to k1 + RefreshKey.
	updatedPayload, err := json.Marshal(testStoreEntry{ID: "k1", Value: 99, Keep: true})
	require.NoError(t, err)
	cm.Data["k1"] = string(updatedPayload)
	_, err = client.CoreV1().ConfigMaps("default").Update(ctx, cm, metav1.UpdateOptions{})
	require.NoError(t, err)

	require.NoError(t, store.RefreshKey(ctx, " k1 ", func(raw string, present bool) (testStoreEntry, bool, error) {
		if !present {
			return testStoreEntry{}, false, nil
		}
		var out testStoreEntry
		if err := json.Unmarshal([]byte(raw), &out); err != nil {
			return out, false, err
		}
		return out, true, nil
	}))
	got, ok := store.Get("k1")
	require.True(t, ok)
	require.Equal(t, 99, got.Value)

	// Decode error leaves cache untouched and returns error.
	err = store.RefreshKey(ctx, "k1", func(string, bool) (testStoreEntry, bool, error) {
		return testStoreEntry{}, false, errors.New("decode boom")
	})
	require.EqualError(t, err, "decode boom")
	got, ok = store.Get("k1")
	require.True(t, ok)
	require.Equal(t, 99, got.Value)

	// Delete removes from ConfigMap and cache; deleting missing key is a no-op.
	require.NoError(t, store.Delete(ctx, "k1"))
	_, ok = store.Get("k1")
	require.False(t, ok)
	require.NoError(t, store.Delete(ctx, "missing"))

	// RefreshKey on deleted ConfigMap clears the key from cache.
	require.NoError(t, client.CoreV1().ConfigMaps("default").Delete(ctx, "store-cm", metav1.DeleteOptions{}))
	require.NoError(t, store.RefreshKey(ctx, "k2", func(string, bool) (testStoreEntry, bool, error) {
		return testStoreEntry{}, true, nil
	}))
	_, ok = store.Get("k2")
	require.False(t, ok)
}

func TestConfigMapJSONStoreUpdateAndPatchRetries(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	rt := &KubeRuntime{client: client, enabled: true}
	store := NewConfigMapJSONStore(rt, "default", "retry-cm", ConfigMapJSONStoreOptions[testStoreEntry]{})

	createAttempts := 0
	client.PrependReactor("create", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
		createAttempts++
		if createAttempts == 1 {
			return true, nil, apierrors.NewAlreadyExists(corev1.Resource("configmaps"), "retry-cm")
		}
		return false, nil, nil
	})
	updateAttempts := 0
	client.PrependReactor("update", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
		updateAttempts++
		if updateAttempts == 1 {
			return true, nil, apierrors.NewConflict(corev1.Resource("configmaps"), "retry-cm", errors.New("stale"))
		}
		return false, nil, nil
	})

	// UpdateConfigMapKey retries AlreadyExists on Create.
	updated, err := store.UpdateConfigMapKey(ctx, "k1", true,
		func(cm *corev1.ConfigMap, missing bool) (testStoreEntry, error) {
			if missing || cm.Data["k1"] == "" {
				return testStoreEntry{ID: "k1"}, nil
			}
			var out testStoreEntry
			err := json.Unmarshal([]byte(cm.Data["k1"]), &out)
			return out, err
		},
		func(s *testStoreEntry) error {
			s.Value += 5
			return nil
		},
	)
	require.NoError(t, err)
	require.Equal(t, 5, updated.Value)
	require.Equal(t, 2, createAttempts)

	// UpdateConfigMapKey retries Conflict on Update.
	updated, err = store.UpdateConfigMapKey(ctx, "k1", true,
		func(cm *corev1.ConfigMap, _ bool) (testStoreEntry, error) {
			var out testStoreEntry
			err := json.Unmarshal([]byte(cm.Data["k1"]), &out)
			return out, err
		},
		func(s *testStoreEntry) error {
			s.Value += 10
			return nil
		},
	)
	require.NoError(t, err)
	require.Equal(t, 15, updated.Value)
	require.Equal(t, 2, updateAttempts)

	// PatchConfigMapKeyWithRetry handles Patch conflicts and respects shouldCache.
	patchAttempts := 0
	client.PrependReactor("patch", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
		patchAttempts++
		if patchAttempts == 1 {
			return true, nil, apierrors.NewConflict(corev1.Resource("configmaps"), "retry-cm", errors.New("stale patch"))
		}
		return false, nil, nil
	})

	patched, err := store.PatchConfigMapKeyWithRetry(ctx, "k1",
		func(cm *corev1.ConfigMap, missing bool) (testStoreEntry, bool, error) {
			var cur testStoreEntry
			if !missing && cm.Data["k1"] != "" {
				if err := json.Unmarshal([]byte(cm.Data["k1"]), &cur); err != nil {
					return cur, false, err
				}
			}
			cur.Value = 42
			return cur, true, nil
		},
		func(cached, next testStoreEntry) bool {
			return next.Value > cached.Value
		},
	)
	require.NoError(t, err)
	require.Equal(t, 42, patched.Value)
	require.Equal(t, 2, patchAttempts)
	cached, ok := store.Get("k1")
	require.True(t, ok)
	require.Equal(t, 42, cached.Value)

	// shouldCache returning false keeps the newer cached entry.
	_, err = store.PatchConfigMapKeyWithRetry(ctx, "k1",
		func(_ *corev1.ConfigMap, _ bool) (testStoreEntry, bool, error) {
			return testStoreEntry{ID: "k1", Value: 7}, true, nil
		},
		func(cached, next testStoreEntry) bool {
			return next.Value > cached.Value
		},
	)
	require.NoError(t, err)
	cached, ok = store.Get("k1")
	require.True(t, ok)
	require.Equal(t, 42, cached.Value)
}

func TestConfigMapJSONStoreWatchSync(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "watch-cm", Namespace: "default"},
		Data:       map[string]string{"k1": `{"id":"k1","value":3}`},
	}
	client := fake.NewSimpleClientset(cm)
	rt := &KubeRuntime{client: client, enabled: true}
	store := NewConfigMapJSONStore(rt, "default", "watch-cm", ConfigMapJSONStoreOptions[testStoreEntry]{})

	done := make(chan struct{})
	go func() {
		store.WatchSync(ctx, time.Second, 50*time.Millisecond, 10*time.Millisecond, "test watch")
		close(done)
	}()

	require.Eventually(t, func() bool {
		got, ok := store.Get("k1")
		return ok && got.Value == 3
	}, 2*time.Second, 10*time.Millisecond)

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("WatchSync did not stop after context cancellation")
	}
}

func TestQuarantineConfigMapGC(t *testing.T) {
	ctx := t.Context()
	now := time.Now().UTC()
	old := now.Add(-2 * time.Hour)
	for _, name := range []string{volumeQuarantineStateConfigMapName, hostArtifactStateConfigMapName} {
		t.Run(name, func(t *testing.T) {
			cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name}, Data: map[string]string{"state": " \n\t", "blank": "", "broken": "{", "empty": "{}", "null": "null"}}
			for _, row := range []struct {
				key                 string
				first, last, expiry time.Time
			}{
				{"expired", old, old, old.Add(time.Hour)},
				{"old", old, old, time.Time{}},
				{"first", old, time.Time{}, time.Time{}},
				{"missing", time.Time{}, time.Time{}, time.Time{}},
				{"recent", old, now, time.Time{}},
				{"active", old, old, now.Add(time.Hour)},
			} {
				var state any = VolumeQuarantineState{VolumeID: row.key, Reason: "drift", FirstObservedAt: row.first, LastObservedAt: row.last, ExpiresAt: row.expiry, FailureCount: 1}
				if name == hostArtifactStateConfigMapName {
					state = HostArtifactQuarantineState{Key: row.key, VolumeID: row.key, Reason: hostArtifactReason, FirstObservedAt: row.first, LastObservedAt: row.last, ExpiresAt: row.expiry, FailureCount: 1}
				}
				data, err := json.Marshal(state)
				require.NoError(t, err)
				cm.Data[row.key] = string(data)
			}
			client := fake.NewSimpleClientset(cm)
			rt := &KubeRuntime{enabled: true, client: client}
			if name == hostArtifactStateConfigMapName {
				m := NewHostArtifactQuarantineManager(rt, "default")
				require.NoError(t, m.LoadFromConfigMap(ctx))
				require.Len(t, m.Snapshot(), 2)
			} else {
				m := NewVolumeQuarantineManager(rt, "default")
				require.NoError(t, m.LoadFromConfigMap(ctx))
				require.Len(t, m.Snapshot(), 2)
			}
			after, err := rt.GetConfigMap(ctx, "default", name)
			require.NoError(t, err)
			require.Equal(t, map[string]string{"active": cm.Data["active"], "recent": cm.Data["recent"]}, after.Data)
		})
	}
}

func TestQuarantineGCRechecksConflictAndResetsOldFailures(t *testing.T) {
	ctx := t.Context()
	now := time.Now().UTC()
	old := now.Add(-time.Hour)
	client := fake.NewSimpleClientset()
	m := NewVolumeQuarantineManager(&KubeRuntime{enabled: true, client: client}, "default")
	previous := VolumeQuarantineState{VolumeID: "vol", Reason: metadataDriftReason, FirstObservedAt: old, LastObservedAt: old, FailureCount: 1}
	require.NoError(t, m.Set(ctx, "vol", previous))
	renewed := previous
	renewed.LastObservedAt = now
	renewed.ExpiresAt = now.Add(time.Hour)
	injectQuarantineConflict(t, client, renewed)
	require.NoError(t, m.LoadFromConfigMap(ctx))
	require.Equal(t, renewed, m.Snapshot()["vol"])

	previous.VolumeID = "recently-reused"
	require.NoError(t, m.Set(ctx, previous.VolumeID, previous))
	require.NoError(t, m.runtime.UpsertConfigMapData(ctx, "default", volumeQuarantineStateConfigMapName, map[string]string{"state": " "}))
	first, active, err := m.MarkFailure(ctx, previous, 2, time.Hour)
	require.NoError(t, err)
	require.False(t, active)
	require.Equal(t, 1, first.FailureCount)
	require.True(t, first.FirstObservedAt.After(old))
	after, err := m.GetConfigMap(ctx)
	require.NoError(t, err)
	require.NotContains(t, after.Data, "state")
	require.Contains(t, after.Data, "vol")
}
