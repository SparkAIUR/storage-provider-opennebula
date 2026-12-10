package driver

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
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
