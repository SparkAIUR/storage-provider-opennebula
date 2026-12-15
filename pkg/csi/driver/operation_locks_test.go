package driver

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestOperationLocksSerializeSameKey(t *testing.T) {
	locks := NewOperationLocks()
	firstRelease := locks.Acquire("node:1")

	acquired := make(chan struct{})
	go func() {
		release := locks.Acquire("node:1")
		close(acquired)
		release()
	}()

	select {
	case <-acquired:
		t.Fatal("second acquire should have blocked on the same key")
	case <-time.After(10 * time.Millisecond):
	}

	firstRelease()

	select {
	case <-acquired:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("second acquire did not proceed after release")
	}
}

func TestOperationLocksAllowDifferentKeysConcurrently(t *testing.T) {
	locks := NewOperationLocks()
	held := locks.Acquire("node:1")
	defer held()

	acquired := make(chan struct{})
	go func() {
		release := locks.Acquire("node:2")
		close(acquired)
		release()
	}()

	select {
	case <-acquired:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("different keys should not block each other")
	}
}

func TestOperationLocksDeduplicateAndSortKeys(t *testing.T) {
	locks := NewOperationLocks()
	release := locks.Acquire("volume:1", "node:1", "volume:1")
	release()

	if len(locks.locks) != 0 {
		t.Fatalf("expected all lock refs to be released, got %d", len(locks.locks))
	}
}

func TestOperationLocksTryAcquireSameKey(t *testing.T) {
	locks := NewOperationLocks()
	release := locks.Acquire("node:1")
	defer release()

	tryRelease, ok := locks.TryAcquire("node:1")
	if ok {
		defer tryRelease()
		t.Fatal("try acquire should fail while the same key is held")
	}
}

func TestOperationLocksTryAcquireDifferentKey(t *testing.T) {
	locks := NewOperationLocks()
	release := locks.Acquire("node:1")
	defer release()

	tryRelease, ok := locks.TryAcquire("node:2")
	if !ok {
		t.Fatal("try acquire should succeed for a different key")
	}
	tryRelease()
}

func TestAcquireContextCancellationReleasesPartialLocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		locks := NewOperationLocks()
		unlock := locks.Acquire("b")
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			_, err := locks.AcquireContext(ctx, "b", "a", "a", "c")
			done <- err
		}()
		synctest.Wait()
		_, ok := locks.TryAcquire("a")
		require.False(t, ok)
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		require.Len(t, locks.locks, 1)
		release, ok := locks.TryAcquire("a")
		require.True(t, ok)
		release()
		unlock()
		require.Empty(t, locks.locks)
		_, err := locks.AcquireContext(ctx, "available")
		require.ErrorIs(t, err, context.Canceled)
		require.Empty(t, locks.locks)
	})
}
