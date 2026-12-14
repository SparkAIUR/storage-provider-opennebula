package driver

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/klog/v2"
)

var serviceAccountNamespacePath = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

type ControllerLeadership struct {
	enabled          bool
	isLeader         atomic.Bool
	identity         string
	leaseName        string
	leaseNamespace   string
	mu               sync.RWMutex
	generation       uint64
	runElection      func(context.Context)
	termCtx          context.Context
	cancelTerm       context.CancelFunc
	reloadMu         sync.Mutex
	onStartedLeading func(context.Context) error
}

func (l *ControllerLeadership) SetOnStartedLeading(hook any) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	// Keep compatibility with callers that register a notification-only callback.
	switch fn := hook.(type) {
	case nil:
		l.onStartedLeading = nil
	case func(context.Context) error:
		l.onStartedLeading = fn
	case func(context.Context):
		l.onStartedLeading = func(ctx context.Context) error { fn(ctx); return nil }
	default:
		panic("invalid leadership callback")
	}
}

func (l *ControllerLeadership) runStartedLeadingHook(ctx context.Context) error {
	l.mu.RLock()
	fn := l.onStartedLeading
	l.mu.RUnlock()
	if fn == nil {
		return nil
	}
	// A delayed callback from an old term must finish before a new reload.
	l.reloadMu.Lock()
	defer l.reloadMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	reloadCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := fn(reloadCtx); err != nil {
		return err
	}
	return reloadCtx.Err()
}

func NewControllerLeadership(ctx context.Context, cfg config.CSIPluginConfig) (*ControllerLeadership, error) {
	leadership, err := prepareControllerLeadership(cfg)
	if err == nil && leadership.enabled {
		go leadership.runElection(ctx)
	}
	return leadership, err
}

func prepareControllerLeadership(cfg config.CSIPluginConfig) (*ControllerLeadership, error) {
	enabled, ok := cfg.GetBool(config.ControllerLeaderElectionEnabledVar)
	if !ok || !enabled {
		return &ControllerLeadership{}, nil
	}

	leaseName, ok := cfg.GetString(config.ControllerLeaderElectionLeaseNameVar)
	if !ok || strings.TrimSpace(leaseName) == "" {
		return nil, fmt.Errorf("%s must be set when controller leader election is enabled", config.ControllerLeaderElectionLeaseNameVar)
	}

	leaseNamespace, err := controllerLeaseNamespace(cfg)
	if err != nil {
		return nil, err
	}

	identity, err := os.Hostname()
	if err != nil {
		return nil, fmt.Errorf("failed to determine controller leader election identity: %w", err)
	}

	restConfig, err := rest.InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to initialize in-cluster config for controller leader election: %w", err)
	}
	config.ApplyKubeAPIClientRateLimit(restConfig, cfg)

	client, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize kubernetes client for controller leader election: %w", err)
	}

	leadership := &ControllerLeadership{
		enabled:        true,
		identity:       identity,
		leaseName:      leaseName,
		leaseNamespace: leaseNamespace,
	}

	leaseDuration := configDuration(cfg, config.ControllerLeaderElectionLeaseDurationVar, 45)
	renewDeadline := configDuration(cfg, config.ControllerLeaderElectionRenewDeadlineVar, 30)
	retryPeriod := configDuration(cfg, config.ControllerLeaderElectionRetryPeriodVar, 10)

	lock := &resourcelock.LeaseLock{
		LeaseMeta: metav1.ObjectMeta{
			Name:      leaseName,
			Namespace: leaseNamespace,
		},
		Client: client.CoordinationV1(),
		LockConfig: resourcelock.ResourceLockConfig{
			Identity: identity,
		},
	}

	leaderElector, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock:            lock,
		LeaseDuration:   leaseDuration,
		RenewDeadline:   renewDeadline,
		RetryPeriod:     retryPeriod,
		ReleaseOnCancel: true,
		Name:            DefaultDriverName + "-controller",
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: leadership.startedLeading,
			OnStoppedLeading: leadership.stoppedLeading,
			OnNewLeader: func(current string) {
				klog.V(2).InfoS("Observed controller leader election holder",
					"leaseName", leaseName,
					"leaseNamespace", leaseNamespace,
					"leaderIdentity", current)
			},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to initialize controller leader election: %w", err)
	}

	leadership.runElection = func(ctx context.Context) {
		runControllerLeaderElectionLoop(ctx, retryPeriod, leaderElector.Run)
	}

	return leadership, nil
}

func (l *ControllerLeadership) startedLeading(leaderCtx context.Context) {
	l.mu.Lock()
	// client-go starts this callback asynchronously. The term may already be over.
	if leaderCtx.Err() != nil {
		l.mu.Unlock()
		return
	}
	l.generation++
	term := l.generation
	if l.cancelTerm != nil {
		l.cancelTerm()
	}
	l.termCtx, l.cancelTerm = context.WithCancel(leaderCtx)
	leaderCtx = l.termCtx
	l.isLeader.Store(false)
	l.mu.Unlock()

	for delay := 250 * time.Millisecond; ; delay = min(5*time.Second, 2*delay) {
		err := l.runStartedLeadingHook(leaderCtx)
		if err == nil {
			break
		}
		klog.ErrorS(err, "Leader state reload failed, keeping admission closed")
		select {
		case <-leaderCtx.Done():
			return
		case <-time.After(delay):
		}
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.generation != term || leaderCtx.Err() != nil {
		return
	}
	l.isLeader.Store(true)
	klog.InfoS("Controller leader election acquired", "leaseName", l.leaseName, "leaseNamespace", l.leaseNamespace, "identity", l.identity)
}

func (l *ControllerLeadership) stoppedLeading() {
	l.mu.Lock()
	l.generation++
	if l.cancelTerm != nil {
		l.cancelTerm()
	}
	l.isLeader.Store(false)
	l.mu.Unlock()
	klog.InfoS("Controller leader election lost", "leaseName", l.leaseName, "leaseNamespace", l.leaseNamespace, "identity", l.identity)
}

func (l *ControllerLeadership) Enabled() bool {
	return l != nil && l.enabled
}

func (l *ControllerLeadership) IsLeader() bool {
	return l == nil || !l.enabled || l.isLeader.Load()
}

func (l *ControllerLeadership) UnavailableMessage() string {
	if l == nil || !l.enabled {
		return ""
	}
	return fmt.Sprintf(
		"controller replica is not leader for lease %s/%s; retry later",
		l.leaseNamespace,
		l.leaseName,
	)
}

func controllerLeaseNamespace(cfg config.CSIPluginConfig) (string, error) {
	if namespace, ok := cfg.GetString(config.ControllerLeaderElectionLeaseNamespaceVar); ok && strings.TrimSpace(namespace) != "" {
		return strings.TrimSpace(namespace), nil
	}

	if raw, err := os.ReadFile(serviceAccountNamespacePath); err == nil {
		namespace := strings.TrimSpace(string(raw))
		if namespace != "" {
			return namespace, nil
		}
	}

	return "", fmt.Errorf("%s must be set when controller leader election is enabled", config.ControllerLeaderElectionLeaseNamespaceVar)
}

func configDuration(cfg config.CSIPluginConfig, key string, fallback int) time.Duration {
	value, ok := cfg.GetInt(key)
	if !ok || value <= 0 {
		value = fallback
	}
	return time.Duration(value) * time.Second
}

func runControllerLeaderElectionLoop(ctx context.Context, retryPeriod time.Duration, run func(context.Context)) {
	if retryPeriod <= 0 {
		retryPeriod = time.Second
	}

	for {
		if ctx.Err() != nil {
			return
		}

		run(ctx)
		if ctx.Err() != nil {
			return
		}

		klog.InfoS("Controller leader election runner exited; restarting",
			"retryPeriod", retryPeriod)

		timer := time.NewTimer(retryPeriod)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return
		case <-timer.C:
		}
	}
}
