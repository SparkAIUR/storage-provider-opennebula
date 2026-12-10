package driver

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/telemetry"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestParseGRPCServerEndpointUnix(t *testing.T) {
	protocol, address, err := parseGRPCServerEndpoint("unix:///tmp/opennebula-csi.sock")
	if err != nil {
		t.Fatalf("expected unix endpoint to parse, got err=%v", err)
	}
	if protocol != "unix" {
		t.Fatalf("expected unix protocol, got %q", protocol)
	}
	if address != "/tmp/opennebula-csi.sock" {
		t.Fatalf("expected unix address, got %q", address)
	}
}

func TestParseGRPCServerEndpointTCP(t *testing.T) {
	protocol, address, err := parseGRPCServerEndpoint("tcp://127.0.0.1:10000")
	if err != nil {
		t.Fatalf("expected tcp endpoint to parse, got err=%v", err)
	}
	if protocol != "tcp" {
		t.Fatalf("expected tcp protocol, got %q", protocol)
	}
	if address != "127.0.0.1:10000" {
		t.Fatalf("expected tcp address, got %q", address)
	}
}

func TestParseGRPCServerEndpointRejectsUnsupportedProtocol(t *testing.T) {
	_, _, err := parseGRPCServerEndpoint("http://127.0.0.1:10000")
	if err == nil {
		t.Fatal("expected unsupported protocol to fail")
	}
}

func TestLogInterceptorPassesRequestThrough(t *testing.T) {
	called := false
	resp, err := logInterceptor(context.Background(), "req", &grpc.UnaryServerInfo{FullMethod: "/csi.v1.Node/NodeGetInfo"}, func(ctx context.Context, req any) (any, error) {
		called = true
		return "ok", nil
	})
	if err != nil {
		t.Fatalf("expected interceptor to return handler response, got err=%v", err)
	}
	if !called {
		t.Fatal("expected handler to be invoked")
	}
	if got := resp.(string); got != "ok" {
		t.Fatalf("expected response 'ok', got %q", got)
	}
}

func TestGRPCServerUDSStartAndImmediateStop(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "one-grpc-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socketPath := filepath.Join(dir, "csi.sock")
	srv := NewGRPCServer()
	srv.Start("unix://"+socketPath, NewIdentityServer(&Driver{name: DefaultDriverName, version: "test"}), nil, nil, nil)

	_, err = os.Stat(socketPath)
	require.NoError(t, err, "socket should be bound synchronously during Start")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	srv.Stop(ctx)
	srv.Wait()

	_, err = os.Stat(socketPath)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestGRPCServerTCPStartStopDoesNotRemoveFiles(t *testing.T) {
	wd := t.TempDir()
	t.Chdir(wd)
	sentinel := filepath.Join(wd, "127.0.0.1:0")
	require.NoError(t, os.WriteFile(sentinel, []byte("keep"), 0o600))

	srv := NewGRPCServer()
	srv.Start("tcp://127.0.0.1:0", NewIdentityServer(&Driver{name: DefaultDriverName, version: "test"}), nil, nil, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	srv.Stop(ctx)
	srv.Wait()

	_, err := os.Stat(sentinel)
	require.NoError(t, err, "TCP stop must not delete files matching address")
}

func TestGRPCServerForceStop(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "one-grpc-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socketPath := filepath.Join(dir, "csi.sock")
	srv := NewGRPCServer()
	srv.Start("unix://"+socketPath, NewIdentityServer(&Driver{name: DefaultDriverName, version: "test"}), nil, nil, nil)
	srv.ForceStop()
	srv.Wait()

	_, err = os.Stat(socketPath)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestGRPCServerLogInterceptorTelemetry(t *testing.T) {
	var mu sync.Mutex
	var payloads []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		mu.Lock()
		payloads = append(payloads, string(raw))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"ok"}`))
	}))
	defer srv.Close()

	t.Setenv("ONE_CSI_SENTRY_DSN", "http://pub@"+strings.TrimPrefix(srv.URL, "http://")+"/1")
	t.Setenv("ONE_CSI_SENTRY_CLUSTER", "grpc-test")
	flush, err := telemetry.InitFromEnv("controller", "v0.7.0")
	require.NoError(t, err)
	t.Cleanup(func() {
		flush()
		t.Setenv("ONE_CSI_SENTRY_DSN", "")
		t.Setenv("SENTRY_DSN", "")
		_, _ = telemetry.InitFromEnv("", "")
	})

	// Benign / leader-handoff statuses should be suppressed.
	_, err = logInterceptor(context.Background(), "req", &grpc.UnaryServerInfo{FullMethod: "/csi.v1.Controller/CreateVolume"}, func(ctx context.Context, req any) (any, error) {
		return nil, status.Error(codes.Aborted, "busy")
	})
	require.Error(t, err)

	_, err = logInterceptor(context.Background(), "req", &grpc.UnaryServerInfo{FullMethod: "/csi.v1.Controller/CreateVolume"}, func(ctx context.Context, req any) (any, error) {
		return nil, status.Error(codes.Unavailable, "controller replica is not leader for lease kube-system/opennebula-csi-controller; retry later")
	})
	require.Error(t, err)

	// Real gRPC error is captured.
	_, err = logInterceptor(context.Background(), "req", &grpc.UnaryServerInfo{FullMethod: "/csi.v1.Controller/CreateVolume"}, func(ctx context.Context, req any) (any, error) {
		return nil, status.Error(codes.Internal, "disk creation failed ONE_AUTH=oneadmin:pw")
	})
	require.Error(t, err)

	// Panic is captured and re-panicked.
	require.PanicsWithValue(t, "grpc-boom", func() {
		_, _ = logInterceptor(context.Background(), "req", &grpc.UnaryServerInfo{FullMethod: "/csi.v1.Controller/DeleteVolume"}, func(ctx context.Context, req any) (any, error) {
			panic("grpc-boom")
		})
	})

	flush()

	mu.Lock()
	joined := strings.Join(payloads, "\n")
	count := len(payloads)
	mu.Unlock()

	require.Equal(t, 2, count)
	require.Contains(t, joined, "/csi.v1.Controller/CreateVolume")
	require.Contains(t, joined, "grpc-boom")
	require.NotContains(t, joined, "oneadmin:pw")
	require.NotContains(t, joined, "not leader for lease")
}
