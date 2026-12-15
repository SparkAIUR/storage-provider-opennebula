package driver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/klog/v2"
)

const hotplugQueueStateConfigMapName = "opennebula-csi-hotplug-queue-state"

var (
	errHotplugQueueActiveLimit    = errors.New("hotplug queue active limit reached")
	errHotplugQueueCallerHeadroom = errors.New("hotplug queue caller deadline headroom reached")
)

type HotplugQueueTimeoutError struct {
	Node      string
	Operation string
	Volume    string
	Timeout   time.Duration
}

func (e *HotplugQueueTimeoutError) Error() string {
	if e == nil {
		return "hotplug queue timeout"
	}
	return fmt.Sprintf("timed out after %s waiting for hotplug queue on node %s for %s of volume %s", e.Timeout, e.Node, e.Operation, e.Volume)
}

type HotplugQueueActiveTimeoutError struct {
	Node      string
	Operation string
	Volume    string
	Timeout   time.Duration
}

func (e *HotplugQueueActiveTimeoutError) Error() string {
	if e == nil {
		return "hotplug queue active timeout"
	}
	return fmt.Sprintf("timed out after %s executing hotplug queue request on node %s for %s of volume %s", e.Timeout, e.Node, e.Operation, e.Volume)
}

type HotplugQueueStaleRequestError struct {
	Node      string
	Operation string
	Volume    string
	Reason    string
	Message   string
}

func (e *HotplugQueueStaleRequestError) Error() string {
	if e == nil {
		return "stale hotplug queue request"
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Reason != "" {
		return fmt.Sprintf("stale hotplug queue request for %s of volume %s on node %s: %s", e.Operation, e.Volume, e.Node, e.Reason)
	}
	return fmt.Sprintf("stale hotplug queue request for %s of volume %s on node %s", e.Operation, e.Volume, e.Node)
}

type HotplugQueuePausedError struct {
	Node      string
	Operation string
	Volume    string
	Reason    string
	Message   string
}

func (e *HotplugQueuePausedError) Error() string {
	if e == nil {
		return "hotplug queue request paused"
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Reason != "" {
		return fmt.Sprintf("hotplug queue request for %s of volume %s on node %s is paused: %s", e.Operation, e.Volume, e.Node, e.Reason)
	}
	return fmt.Sprintf("hotplug queue request for %s of volume %s on node %s is paused", e.Operation, e.Volume, e.Node)
}

type HotplugQueuePriority string

const (
	hotplugQueuePriorityCritical   HotplugQueuePriority = "critical"
	hotplugQueuePriorityNormal     HotplugQueuePriority = "normal"
	hotplugQueuePriorityBackground HotplugQueuePriority = "background"
)

type HotplugQueueValidationDecision string

const (
	HotplugQueueValidationValid     HotplugQueueValidationDecision = "valid"
	HotplugQueueValidationCompleted HotplugQueueValidationDecision = "completed"
	HotplugQueueValidationStale     HotplugQueueValidationDecision = "stale"
	HotplugQueueValidationPaused    HotplugQueueValidationDecision = "paused"
)

type HotplugQueueValidation struct {
	Err                 error
	Decision            HotplugQueueValidationDecision
	Reason              string
	Message             string
	AttachmentTarget    string
	PauseRescueEligible bool
	ReconcileDecision   *VolumeReconcileDecision
}

type (
	hotplugQueueAllowPauseRescueKey  struct{}
	hotplugQueueReconcileDecisionKey struct{}
)

func withAllowDetachPauseRescue(ctx context.Context) context.Context {
	if ctx == nil {
		return nil
	}
	return context.WithValue(ctx, hotplugQueueAllowPauseRescueKey{}, true)
}

func allowsDetachPauseRescue(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	allowed, _ := ctx.Value(hotplugQueueAllowPauseRescueKey{}).(bool)
	return allowed
}

func hotplugQueueReconcileDecisionFromContext(ctx context.Context) (*VolumeReconcileDecision, bool) {
	if ctx == nil {
		return nil, false
	}
	decision, ok := ctx.Value(hotplugQueueReconcileDecisionKey{}).(*VolumeReconcileDecision)
	return decision, ok && decision != nil
}

type HotplugQueueValidator func(ctx context.Context, node, operation, volume string) HotplugQueueValidation

type HotplugQueueItemSnapshot struct {
	ID         uint64               `json:"id"`
	Node       string               `json:"node"`
	Operation  string               `json:"operation"`
	Volume     string               `json:"volume"`
	Priority   HotplugQueuePriority `json:"priority"`
	EnqueuedAt time.Time            `json:"enqueuedAt"`
	StartedAt  *time.Time           `json:"startedAt,omitempty"`
	Coalesced  int                  `json:"coalesced,omitempty"`
}

type HotplugQueueNodeSnapshot struct {
	version          uint64
	Node             string                     `json:"node"`
	Active           *HotplugQueueItemSnapshot  `json:"active,omitempty"`
	Queued           []HotplugQueueItemSnapshot `json:"queued,omitempty"`
	QueuedCount      int                        `json:"queuedCount"`
	OldestAgeSeconds int64                      `json:"oldestAgeSeconds"`
	ActiveAgeSeconds int64                      `json:"activeAgeSeconds,omitempty"`
}

type hotplugQueueRequest struct {
	id               uint64
	generation       uint64
	stopTerm         func() bool
	node             string
	operation        string
	volume           string
	allowPauseRescue bool
	priority         HotplugQueuePriority
	enqueuedAt       time.Time
	startedAt        time.Time
	deadline         time.Time
	waitLimit        time.Duration
	coalesced        int
	waiters          int
	ctx              context.Context
	cancelReq        context.CancelCauseFunc
	fn               func(context.Context) error
	started          chan struct{}
	done             chan struct{}
	once             sync.Once
	err              error
}

type hotplugNodeQueue struct {
	active  *hotplugQueueRequest
	pending []*hotplugQueueRequest
	running bool
}

type HotplugQueueManager struct {
	mu          sync.Mutex
	runtime     *KubeRuntime
	namespace   string
	metrics     *DriverMetrics
	maxWait     time.Duration
	ageBoost    time.Duration
	dedupe      bool
	perItemWait time.Duration
	maxWaitCap  time.Duration
	maxActive   time.Duration
	validator   HotplugQueueValidator
	seq         atomic.Uint64
	nodes       map[string]*hotplugNodeQueue

	snapshotMu       sync.Mutex
	snapshotDebounce time.Duration
	snapshotSeq      atomic.Uint64
	snapshots        map[string]*hotplugSnapshotState
}

type hotplugSnapshotState struct {
	latest      HotplugQueueNodeSnapshot
	running     bool
	timer       *time.Timer
	lastPayload string
	persisted   bool
	failures    int
}

const hotplugSnapshotTimeout = 2 * time.Second
const hotplugSnapshotMaxRetries = 5

func NewHotplugQueueManager(runtime *KubeRuntime, namespace string, metrics *DriverMetrics, maxWait, ageBoost time.Duration) *HotplugQueueManager {
	if strings.TrimSpace(namespace) == "" {
		namespace = namespaceFromServiceAccount()
	}
	return &HotplugQueueManager{
		runtime:   runtime,
		namespace: namespace,
		metrics:   metrics,
		maxWait:   maxWait,
		ageBoost:  ageBoost,
		dedupe:    true,
		nodes:     map[string]*hotplugNodeQueue{},
	}
}

func (m *HotplugQueueManager) Configure(dedupe bool, perItemWait, maxWaitCap, maxActive time.Duration, validator HotplugQueueValidator) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dedupe = dedupe
	m.perItemWait = perItemWait
	m.maxWaitCap = maxWaitCap
	m.maxActive = maxActive
	m.validator = validator
}

func (m *HotplugQueueManager) SetSnapshotDebounce(debounce time.Duration) {
	if m == nil {
		return
	}
	if debounce < 0 {
		debounce = 0
	}
	m.snapshotMu.Lock()
	defer m.snapshotMu.Unlock()
	m.snapshotDebounce = debounce
}

func (m *HotplugQueueManager) Run(ctx context.Context, node, operation, volume string, priority HotplugQueuePriority, fn func(context.Context) error) error {
	if err := controllerDispatchError(ctx); err != nil {
		return err
	}
	if m == nil || node == "" {
		return fn(ctx)
	}
	// A coalesced request can outlive one waiter, but never its term.
	term := termFromContext(ctx)
	reqCtx, cancelReq := context.WithCancelCause(context.WithoutCancel(ctx))
	req := &hotplugQueueRequest{
		id:               m.seq.Add(1),
		generation:       term.generation,
		node:             node,
		operation:        operation,
		volume:           volume,
		allowPauseRescue: allowsDetachPauseRescue(ctx),
		priority:         priority,
		enqueuedAt:       time.Now().UTC(),
		waiters:          1,
		ctx:              reqCtx,
		cancelReq:        cancelReq,
		fn:               fn,
		started:          make(chan struct{}),
		done:             make(chan struct{}),
	}

	if term.lifetime != nil {
		req.stopTerm = context.AfterFunc(term.lifetime, func() { cancelReq(context.Canceled) })
	}
	req.deadline, _ = ctx.Deadline()
	req, coalesced := m.enqueue(req)
	waitLimit := req.waitLimit
	waitCtx := ctx
	var cancel context.CancelFunc
	if waitLimit > 0 {
		waitCtx, cancel = context.WithTimeout(ctx, waitLimit)
		defer cancel()
	}

	waitError := func() (string, error) {
		if err := ctx.Err(); err != nil {
			return "caller_done", err
		}
		return "timeout", &HotplugQueueTimeoutError{Node: node, Operation: operation, Volume: volume, Timeout: waitLimit}
	}
	if coalesced {
		select {
		case <-req.done:
			if err := ctx.Err(); err != nil {
				return err
			}
			var pausedErr *HotplugQueuePausedError
			if !req.allowPauseRescue && allowsDetachPauseRescue(ctx) &&
				errors.As(req.err, &pausedErr) && detachPauseCanReturnSuccess(pausedErr.Reason) {
				m.metrics.RecordHotplugQueueWait(operation, "coalesced_paused_rescue_retry", time.Since(req.enqueuedAt))
				return m.Run(ctx, node, operation, volume, priority, fn)
			}
			outcome := "coalesced_success"
			if req.err != nil {
				outcome = "coalesced_error"
			}
			m.metrics.RecordHotplugQueueWait(operation, outcome, time.Since(req.enqueuedAt))
			m.metrics.RecordHotplugQueueDispatch(operation, string(priority), outcome)
			return req.err
		case <-waitCtx.Done():
			outcome, err := waitError()
			m.leaveRequest(req, node, err, true)
			m.metrics.RecordHotplugQueueWait(operation, "coalesced_"+outcome, time.Since(req.enqueuedAt))
			m.metrics.RecordHotplugQueueDispatch(operation, string(priority), "coalesced_"+outcome)
			return err
		}
	}

	select {
	case <-req.started:
	case <-req.done:
	case <-waitCtx.Done():
		outcome, err := waitError()
		if m.leaveRequest(req, node, err, ctx.Err() != nil) {
			m.metrics.RecordHotplugQueueWait(operation, outcome, time.Since(req.enqueuedAt))
			m.metrics.RecordHotplugQueueDispatch(operation, string(priority), outcome)
			return err
		}
	}

	select {
	case <-req.done:
		err := req.err
		if callerErr := ctx.Err(); callerErr != nil {
			err = callerErr
		}
		outcome := "success"
		if err != nil {
			outcome = "error"
		}
		m.metrics.RecordHotplugQueueWait(operation, outcome, time.Since(req.enqueuedAt))
		m.metrics.RecordHotplugQueueDispatch(operation, string(priority), outcome)
		return err
	case <-ctx.Done():
		callerErr := ctx.Err()
		m.releaseWaiter(req, callerErr)
		m.metrics.RecordHotplugQueueWait(operation, "caller_done", time.Since(req.enqueuedAt))
		m.metrics.RecordHotplugQueueDispatch(operation, string(priority), "caller_done")
		return callerErr
	}
}

func (m *HotplugQueueManager) Snapshot() map[string]HotplugQueueNodeSnapshot {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]HotplugQueueNodeSnapshot, len(m.nodes))
	for node := range m.nodes {
		out[node] = m.snapshotLocked(node)
	}
	return out
}

func (m *HotplugQueueManager) HasVolume(volume string) bool {
	return m.hasVolume(volume, "")
}

func (m *HotplugQueueManager) hasVolume(volume, cleanupNode string) bool {
	if m == nil || volume == "" {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, nodeQueue := range m.nodes {
		if nodeQueue == nil {
			continue
		}
		if nodeQueue.active != nil && nodeQueue.active.volume == volume {
			return true
		}
		for _, req := range nodeQueue.pending {
			if req.volume == volume && (cleanupNode == "" || req.node == cleanupNode || req.operation != "attach") {
				return true
			}
		}
	}
	return false
}

func (m *HotplugQueueManager) enqueue(req *hotplugQueueRequest) (*hotplugQueueRequest, bool) {
	m.mu.Lock()
	nodeQueue := m.nodes[req.node]
	if nodeQueue == nil {
		nodeQueue = &hotplugNodeQueue{}
		m.nodes[req.node] = nodeQueue
	}
	if m.dedupe {
		if existing := findDuplicateRequest(nodeQueue, req); existing != nil {
			// Pending work can outlive its first waiter. Freeze the shared
			// deadline at dispatch so active callbacks never race a join.
			if existing.startedAt.IsZero() && (req.deadline.IsZero() || req.deadline.After(existing.deadline) && !existing.deadline.IsZero()) {
				existing.deadline = req.deadline
			}
			existing.coalesced++
			existing.waiters++
			snapshot := m.snapshotLocked(req.node)
			m.mu.Unlock()
			req.cleanup(nil)
			m.metrics.RecordHotplugQueueDispatch(req.operation, string(req.priority), "coalesced")
			m.metrics.RecordHotplugQueueCoalesced(req.operation, "joined")
			m.persistSnapshot(snapshot)
			return existing, true
		}
	}
	req.waitLimit = m.effectiveWaitLimitLocked(nodeQueue)
	nodeQueue.pending = append(nodeQueue.pending, req)
	shouldStart := !nodeQueue.running
	if shouldStart {
		nodeQueue.running = true
	}
	snapshot := m.snapshotLocked(req.node)
	m.recordDepthMetricsLocked()
	m.mu.Unlock()

	m.persistSnapshot(snapshot)
	if shouldStart {
		go m.runNodeQueue(req.node)
	}
	return req, false
}

func (m *HotplugQueueManager) leaveRequest(req *hotplugQueueRequest, node string, cancelErr error, callerCanceled bool) bool {
	if req == nil {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	nodeQueue := m.nodes[node]
	if nodeQueue == nil {
		return false
	}
	for idx, pending := range nodeQueue.pending {
		if pending.id != req.id {
			continue
		}
		if req.waiters > 0 {
			req.waiters--
		}
		if req.waiters > 0 {
			return true
		}
		nodeQueue.pending = slices.Delete(nodeQueue.pending, idx, idx+1)
		snapshot := m.snapshotLocked(node)
		m.recordDepthMetricsLocked()
		go m.persistSnapshot(snapshot)
		req.cleanup(cancelErr)
		req.complete(cancelErr)
		return true
	}
	if !callerCanceled {
		return false
	}
	if req.waiters > 0 {
		req.waiters--
	}
	if req.waiters == 0 {
		req.cleanup(cancelErr)
	}
	return true
}

func (m *HotplugQueueManager) releaseWaiter(req *hotplugQueueRequest, cancelErr error) {
	if m == nil || req == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if req.waiters > 0 {
		req.waiters--
	}
	if req.waiters == 0 {
		req.cleanup(cancelErr)
	}
}

func (m *HotplugQueueManager) runNodeQueue(node string) {
	for {
		req := m.next(node)
		if req == nil {
			return
		}
		close(req.started)
		err := m.runRequest(req)
		req.cleanup(nil)
		req.complete(err)
		m.finish(node, req.id)
	}
}

func (m *HotplugQueueManager) runRequest(req *hotplugQueueRequest) error {
	if m == nil || req == nil {
		return nil
	}
	if err := controllerDispatchError(req.ctx); err != nil {
		return err
	}
	runCtx := req.ctx
	if m.maxActive > 0 {
		var cancel context.CancelFunc
		runCtx, cancel = context.WithTimeoutCause(runCtx, m.maxActive, errHotplugQueueActiveLimit)
		defer cancel()
	}
	if !req.deadline.IsZero() {
		// Reserve up to ten seconds for readback and returning the RPC.
		remaining := time.Until(req.deadline)
		budget := remaining - min(remaining/10, 10*time.Second)
		if budget <= 0 {
			return context.DeadlineExceeded
		}
		if m.maxActive <= 0 || budget < m.maxActive {
			var cancel context.CancelFunc
			runCtx, cancel = context.WithTimeoutCause(runCtx, budget, errHotplugQueueCallerHeadroom)
			defer cancel()
		}
	}
	err := m.validateAndRun(runCtx, req)
	if callerErr := controllerDispatchError(req.ctx); callerErr != nil {
		return callerErr
	}
	if context.Cause(runCtx) == errHotplugQueueCallerHeadroom {
		return context.DeadlineExceeded
	}
	if context.Cause(runCtx) == errHotplugQueueActiveLimit {
		return &HotplugQueueActiveTimeoutError{
			Node:      req.node,
			Operation: req.operation,
			Volume:    req.volume,
			Timeout:   m.maxActive,
		}
	}
	return err
}

func (m *HotplugQueueManager) validateAndRun(runCtx context.Context, req *hotplugQueueRequest) error {
	if m.validator != nil {
		validation := m.validator(runCtx, req.node, req.operation, req.volume)
		if err := controllerDispatchError(runCtx); err != nil {
			return err
		}
		if validation.ReconcileDecision != nil {
			runCtx = context.WithValue(runCtx, hotplugQueueReconcileDecisionKey{}, validation.ReconcileDecision)
		}
		switch validation.Decision {
		case HotplugQueueValidationCompleted:
			m.metrics.RecordHotplugQueueDispatch(req.operation, string(req.priority), "completed")
			return nil
		case HotplugQueueValidationStale:
			m.metrics.RecordHotplugQueueDispatch(req.operation, string(req.priority), "stale")
			if validation.Err != nil {
				return validation.Err
			}
			return &HotplugQueueStaleRequestError{
				Node:      req.node,
				Operation: req.operation,
				Volume:    req.volume,
				Reason:    validation.Reason,
				Message:   validation.Message,
			}
		case HotplugQueueValidationPaused:
			if !req.allowPauseRescue || !validation.PauseRescueEligible {
				m.metrics.RecordHotplugQueueDispatch(req.operation, string(req.priority), "paused")
				return &HotplugQueuePausedError{
					Node:      req.node,
					Operation: req.operation,
					Volume:    req.volume,
					Reason:    validation.Reason,
					Message:   validation.Message,
				}
			}
		}
	}

	if err := controllerDispatchError(runCtx); err != nil {
		return err
	}
	return req.fn(runCtx)
}

func (m *HotplugQueueManager) next(node string) *hotplugQueueRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	nodeQueue := m.nodes[node]
	if nodeQueue == nil || len(nodeQueue.pending) == 0 {
		if nodeQueue != nil {
			nodeQueue.running = false
			delete(m.nodes, node)
			m.recordDepthMetricsLocked()
			go m.persistSnapshot(m.snapshotLocked(node))
		}
		return nil
	}

	now := time.Now()
	selectedIdx := 0
	selectedScore := m.effectivePriority(nodeQueue.pending[0], now)
	for idx := 1; idx < len(nodeQueue.pending); idx++ {
		score := m.effectivePriority(nodeQueue.pending[idx], now)
		if score < selectedScore {
			selectedIdx = idx
			selectedScore = score
		}
	}
	req := nodeQueue.pending[selectedIdx]
	nodeQueue.pending = slices.Delete(nodeQueue.pending, selectedIdx, selectedIdx+1)
	nodeQueue.active = req
	req.startedAt = time.Now().UTC()
	snapshot := m.snapshotLocked(node)
	m.recordDepthMetricsLocked()
	go m.persistSnapshot(snapshot)
	return req
}

func (m *HotplugQueueManager) finish(node string, id uint64) {
	m.mu.Lock()
	nodeQueue := m.nodes[node]
	if nodeQueue != nil && nodeQueue.active != nil && nodeQueue.active.id == id {
		nodeQueue.active = nil
	}
	snapshot := m.snapshotLocked(node)
	m.recordDepthMetricsLocked()
	m.mu.Unlock()
	m.persistSnapshot(snapshot)
}

func (m *HotplugQueueManager) effectivePriority(req *hotplugQueueRequest, now time.Time) int {
	base := 2
	switch req.priority {
	case hotplugQueuePriorityCritical:
		base = 0
	case hotplugQueuePriorityNormal:
		base = 1
	}
	if m.ageBoost <= 0 {
		return base
	}
	boosts := int(now.Sub(req.enqueuedAt) / m.ageBoost)
	if boosts > base {
		boosts = base
	}
	return base - boosts
}

func (m *HotplugQueueManager) effectiveWaitLimitLocked(nodeQueue *hotplugNodeQueue) time.Duration {
	wait := m.maxWait
	if wait <= 0 {
		return 0
	}
	if m.perItemWait > 0 && nodeQueue != nil {
		depthAhead := len(nodeQueue.pending)
		if nodeQueue.active != nil {
			depthAhead++
		}
		wait += time.Duration(depthAhead) * m.perItemWait
	}
	if m.maxWaitCap > 0 && wait > m.maxWaitCap {
		return m.maxWaitCap
	}
	return wait
}

func (m *HotplugQueueManager) snapshotLocked(node string) HotplugQueueNodeSnapshot {
	snapshot := HotplugQueueNodeSnapshot{Node: node, version: m.snapshotSeq.Add(1)}
	nodeQueue := m.nodes[node]
	if nodeQueue == nil {
		return snapshot
	}
	if nodeQueue.active != nil {
		active := requestSnapshot(nodeQueue.active)
		snapshot.Active = &active
		if !nodeQueue.active.startedAt.IsZero() {
			snapshot.ActiveAgeSeconds = int64(time.Since(nodeQueue.active.startedAt).Seconds())
		}
	}
	if len(nodeQueue.pending) > 0 {
		snapshot.Queued = make([]HotplugQueueItemSnapshot, 0, len(nodeQueue.pending))
		oldest := int64(0)
		now := time.Now()
		for _, req := range nodeQueue.pending {
			item := requestSnapshot(req)
			snapshot.Queued = append(snapshot.Queued, item)
			age := int64(now.Sub(req.enqueuedAt).Seconds())
			if age > oldest {
				oldest = age
			}
		}
		snapshot.QueuedCount = len(snapshot.Queued)
		snapshot.OldestAgeSeconds = oldest
	}
	return snapshot
}

func (m *HotplugQueueManager) recordDepthMetricsLocked() {
	if m == nil || m.metrics == nil {
		return
	}
	critical, normal, background := 0, 0, 0
	for _, nodeQueue := range m.nodes {
		if nodeQueue == nil {
			continue
		}
		if nodeQueue.active != nil {
			switch nodeQueue.active.priority {
			case hotplugQueuePriorityCritical:
				critical++
			case hotplugQueuePriorityNormal:
				normal++
			default:
				background++
			}
		}
		for _, req := range nodeQueue.pending {
			switch req.priority {
			case hotplugQueuePriorityCritical:
				critical++
			case hotplugQueuePriorityNormal:
				normal++
			default:
				background++
			}
		}
	}
	m.metrics.SetHotplugQueueDepth(string(hotplugQueuePriorityCritical), critical)
	m.metrics.SetHotplugQueueDepth(string(hotplugQueuePriorityNormal), normal)
	m.metrics.SetHotplugQueueDepth(string(hotplugQueuePriorityBackground), background)
}

func (m *HotplugQueueManager) persistSnapshot(snapshot HotplugQueueNodeSnapshot) {
	if m == nil || m.runtime == nil || !m.runtime.enabled || snapshot.Node == "" {
		return
	}
	if snapshot.version == 0 {
		snapshot.version = m.snapshotSeq.Add(1)
	}
	m.snapshotMu.Lock()
	defer m.snapshotMu.Unlock()
	if m.snapshots == nil {
		m.snapshots = make(map[string]*hotplugSnapshotState)
	}
	state := m.snapshots[snapshot.Node]
	if state == nil {
		state = &hotplugSnapshotState{}
		m.snapshots[snapshot.Node] = state
	}
	if snapshot.version <= state.latest.version {
		return
	}
	state.latest = snapshot
	state.failures = 0
	if state.running {
		return
	}
	delay := m.snapshotDebounce
	if snapshot.Active == nil && snapshot.QueuedCount == 0 {
		delay = 0
		if state.timer != nil {
			state.timer.Stop()
			state.timer = nil
		}
	}
	if state.timer == nil {
		state.timer = time.AfterFunc(delay, func() { m.flushPendingSnapshot(snapshot.Node) })
	}
}

func (m *HotplugQueueManager) flushPendingSnapshot(node string) {
	m.snapshotMu.Lock()
	state := m.snapshots[node]
	if state == nil || state.running {
		m.snapshotMu.Unlock()
		return
	}
	if state.timer != nil {
		state.timer.Stop()
		state.timer = nil
	}
	state.running = true
	for {
		snapshot := state.latest
		payload := ""
		if snapshot.Active != nil || snapshot.QueuedCount != 0 {
			encoded, err := json.Marshal(snapshot)
			if err != nil {
				state.running = false
				m.snapshotMu.Unlock()
				return
			}
			payload = string(encoded)
		}
		if state.persisted && state.lastPayload == payload {
			state.running = false
			m.snapshotMu.Unlock()
			return
		}
		m.snapshotMu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), hotplugSnapshotTimeout)
		err := m.runtime.setConfigMapSnapshot(ctx, m.namespace, hotplugQueueStateConfigMapName, node, payload)
		cancel()
		m.snapshotMu.Lock()
		state.persisted = false
		if state.latest.version != snapshot.version {
			continue
		}
		state.running = false
		if err == nil {
			state.lastPayload = payload
			state.persisted = true
			state.failures = 0
		} else {
			state.failures++
			klog.V(4).InfoS("Failed to persist hotplug queue snapshot", "node", node, "err", err, "attempt", state.failures)
			if state.failures <= hotplugSnapshotMaxRetries {
				delay := 100 * time.Millisecond * time.Duration(1<<(state.failures-1))
				state.timer = time.AfterFunc(delay, func() { m.flushPendingSnapshot(node) })
			}
		}
		m.snapshotMu.Unlock()
		return
	}
}

func requestSnapshot(req *hotplugQueueRequest) HotplugQueueItemSnapshot {
	item := HotplugQueueItemSnapshot{
		ID:         req.id,
		Node:       req.node,
		Operation:  req.operation,
		Volume:     req.volume,
		Priority:   req.priority,
		EnqueuedAt: req.enqueuedAt,
		Coalesced:  req.coalesced,
	}
	if !req.startedAt.IsZero() {
		started := req.startedAt
		item.StartedAt = &started
	}
	return item
}

func (req *hotplugQueueRequest) cleanup(cause error) {
	if req == nil || req.cancelReq == nil {
		return
	}
	if req.stopTerm != nil {
		req.stopTerm()
	}
	req.cancelReq(cause)
}

func (req *hotplugQueueRequest) complete(err error) {
	if req == nil {
		return
	}
	req.once.Do(func() {
		req.err = err
		close(req.done)
	})
}

func findDuplicateRequest(queue *hotplugNodeQueue, req *hotplugQueueRequest) *hotplugQueueRequest {
	if queue == nil || req == nil {
		return nil
	}
	if queue.active != nil && sameQueueRequest(queue.active, req) {
		return queue.active
	}
	for _, pending := range queue.pending {
		if sameQueueRequest(pending, req) {
			return pending
		}
	}
	return nil
}

func sameQueueRequest(a, b *hotplugQueueRequest) bool {
	return a != nil &&
		b != nil &&
		a.generation == b.generation &&
		a.node == b.node &&
		a.operation == b.operation &&
		a.volume == b.volume
}
