package driver

import (
	"context"
	"sort"
	"sync"
)

type OperationLocks struct {
	mu    sync.Mutex
	locks map[string]*operationLockRef
}

type operationLockRef struct {
	held chan struct{}
	refs int
}

func NewOperationLocks() *OperationLocks {
	return &OperationLocks{
		locks: make(map[string]*operationLockRef),
	}
}

func (o *OperationLocks) Acquire(keys ...string) func() {
	unlock, _ := o.AcquireContext(context.Background(), keys...)
	return unlock
}

// AcquireContext releases partial acquisitions and all references on cancellation.
func (o *OperationLocks) AcquireContext(ctx context.Context, keys ...string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	normalized := normalizeLockKeys(keys)
	if len(normalized) == 0 {
		return func() {}, nil
	}

	refs := make([]*operationLockRef, 0, len(normalized))
	o.mu.Lock()
	for _, key := range normalized {
		ref := o.locks[key]
		if ref == nil {
			ref = &operationLockRef{held: make(chan struct{}, 1)}
			o.locks[key] = ref
		}
		ref.refs++
		refs = append(refs, ref)
	}
	o.mu.Unlock()

	acquired := 0
	release := func() {
		for i := acquired - 1; i >= 0; i-- {
			<-refs[i].held
		}

		o.mu.Lock()
		defer o.mu.Unlock()
		for idx, key := range normalized {
			ref := refs[idx]
			ref.refs--
			if ref.refs == 0 {
				delete(o.locks, key)
			}
		}
	}
	for _, ref := range refs {
		// A ready lock and a canceled context can both win the select.
		// Stop before taking another key if cancellation is already visible.
		if err := ctx.Err(); err != nil {
			release()
			return nil, err
		}
		select {
		case ref.held <- struct{}{}:
			acquired++
		case <-ctx.Done():
			release()
			return nil, ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		release()
		return nil, err
	}
	return release, nil
}

func (o *OperationLocks) TryAcquire(key string) (func(), bool) {
	normalized := normalizeLockKeys([]string{key})
	if len(normalized) == 0 {
		return func() {}, true
	}

	o.mu.Lock()
	ref := o.locks[normalized[0]]
	if ref == nil {
		ref = &operationLockRef{held: make(chan struct{}, 1)}
		o.locks[normalized[0]] = ref
	}
	ref.refs++
	o.mu.Unlock()

	select {
	case ref.held <- struct{}{}:
	default:
		o.mu.Lock()
		ref.refs--
		if ref.refs == 0 {
			delete(o.locks, normalized[0])
		}
		o.mu.Unlock()
		return nil, false
	}

	return func() {
		<-ref.held
		o.mu.Lock()
		defer o.mu.Unlock()
		ref.refs--
		if ref.refs == 0 {
			delete(o.locks, normalized[0])
		}
	}, true
}

func normalizeLockKeys(keys []string) []string {
	if len(keys) == 0 {
		return nil
	}

	set := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		if key == "" {
			continue
		}
		set[key] = struct{}{}
	}

	if len(set) == 0 {
		return nil
	}

	normalized := make([]string, 0, len(set))
	for key := range set {
		normalized = append(normalized, key)
	}
	sort.Strings(normalized)
	return normalized
}
