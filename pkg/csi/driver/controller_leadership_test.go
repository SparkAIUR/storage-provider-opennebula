package driver

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNewControllerLeadershipReturnsNoopWhenDisabled(t *testing.T) {
	cfg := config.LoadConfiguration()
	cfg.OverrideVal(config.ControllerLeaderElectionEnabledVar, false)

	leadership, err := NewControllerLeadership(context.Background(), cfg)
	if err != nil {
		t.Fatalf("expected disabled leadership init to succeed, got err=%v", err)
	}
	if leadership == nil {
		t.Fatal("expected non-nil leadership object")
	}
	if leadership.Enabled() {
		t.Fatal("expected leadership to be disabled")
	}
	if !leadership.IsLeader() {
		t.Fatal("disabled leadership should allow controller RPCs")
	}
}

func TestControllerLeaderInterceptorAllowsNonControllerMethods(t *testing.T) {
	leadership := &ControllerLeadership{enabled: true}
	interceptor := controllerLeaderInterceptor(leadership)

	called := false
	_, err := interceptor(context.Background(), "req", &grpc.UnaryServerInfo{
		FullMethod: "/csi.v1.Node/NodeGetInfo",
	}, func(ctx context.Context, req any) (any, error) {
		called = true
		return "ok", nil
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !called {
		t.Fatal("expected non-controller method to reach handler")
	}
}

func TestControllerLeaderInterceptorRejectsFollowerControllerRPCs(t *testing.T) {
	leadership := &ControllerLeadership{
		enabled:        true,
		leaseName:      "lease-a",
		leaseNamespace: "kube-system",
	}
	interceptor := controllerLeaderInterceptor(leadership)

	called := false
	_, err := interceptor(context.Background(), "req", &grpc.UnaryServerInfo{
		FullMethod: "/csi.v1.Controller/ControllerPublishVolume",
	}, func(ctx context.Context, req any) (any, error) {
		called = true
		return "ok", nil
	})

	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expected Unavailable, got %v", err)
	}
	if called {
		t.Fatal("expected follower controller RPC to be rejected before handler")
	}
}

func TestControllerLeaderInterceptorAllowsLeaderControllerRPCs(t *testing.T) {
	leadership := &ControllerLeadership{enabled: true}
	leadership.isLeader.Store(true)
	interceptor := controllerLeaderInterceptor(leadership)

	called := false
	_, err := interceptor(context.Background(), "req", &grpc.UnaryServerInfo{
		FullMethod: "/csi.v1.Controller/ControllerPublishVolume",
	}, func(ctx context.Context, req any) (any, error) {
		called = true
		return "ok", nil
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !called {
		t.Fatal("expected leader controller RPC to reach handler")
	}
}

func TestRunControllerLeaderElectionLoopRestartsRunnerUntilContextCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var runs atomic.Int32
	done := make(chan struct{})

	go func() {
		runControllerLeaderElectionLoop(ctx, time.Millisecond, func(context.Context) {
			if runs.Add(1) == 2 {
				cancel()
			}
		})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for leader election loop to exit")
	}

	if got := runs.Load(); got < 2 {
		t.Fatalf("expected loop to restart runner at least once, got %d runs", got)
	}
}

func TestRunControllerLeaderElectionLoopStopsWhenContextCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var runs atomic.Int32
	started := make(chan struct{})
	done := make(chan struct{})

	go func() {
		runControllerLeaderElectionLoop(ctx, time.Millisecond, func(ctx context.Context) {
			runs.Add(1)
			select {
			case <-started:
			default:
				close(started)
			}
			<-ctx.Done()
		})
		close(done)
	}()

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for runner start")
	}

	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for leader election loop to stop")
	}

	if got := runs.Load(); got != 1 {
		t.Fatalf("expected runner to execute once before shutdown, got %d", got)
	}
}

func TestControllerLeadershipLateReload(t *testing.T) {
	for _, stop := range []bool{true, false} {
		l := &ControllerLeadership{enabled: true}
		entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
		l.SetOnStartedLeading(func(context.Context) {
			close(entered)
			<-release
		})
		ctx, cancel := context.WithCancel(context.Background())
		go func() { defer close(done); l.startedLeading(ctx) }()
		<-entered
		if l.IsLeader() {
			t.Error("leader published before reload")
		}
		if stop {
			l.stoppedLeading()
		} else {
			cancel()
		}
		close(release)
		<-done
		cancel()
		if l.IsLeader() {
			t.Fatal("late reload restored leadership")
		}
		l.SetOnStartedLeading(nil)
		l.startedLeading(context.Background())
		if !l.IsLeader() {
			t.Fatal("next term did not acquire leadership")
		}
		l.stoppedLeading()
	}
}
