/*
Copyright 2025, OpenNebula Project, OpenNebula Systems.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package driver

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/telemetry"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/kubernetes-csi/csi-lib-utils/protosanitizer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
)

const (
	udsProtocol = "unix"
	tcpProtocol = "tcp"
)

type GRPCServer struct {
	mu       sync.Mutex
	endpoint string
	protocol string
	address  string
	listener net.Listener
	server   *grpc.Server
	wg       sync.WaitGroup
}

func NewGRPCServer() *GRPCServer {
	return &GRPCServer{}
}

// Server lifecycle
func (s *GRPCServer) Start(endpoint string, identityServer *IdentityServer, nodeServer *NodeServer, controllerServer *ControllerServer, leadership *ControllerLeadership) {
	protocol, address, err := parseGRPCServerEndpoint(endpoint)
	if err != nil {
		klog.Fatalf("could not initialize GRPC server: %s", err)
	}

	if protocol == udsProtocol {
		if err := os.Remove(address); err != nil && !os.IsNotExist(err) {
			klog.Warningf("failed to remove stale unix socket %s: %v", address, err)
		}
	}

	listener, err := net.Listen(protocol, address)
	if err != nil {
		klog.Fatalf("could not listen on %s: %s", address, err)
	}

	serverOptions := []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(logInterceptor, controllerLeaderInterceptor(leadership)),
	}
	server := grpc.NewServer(serverOptions...)

	if identityServer != nil {
		csi.RegisterIdentityServer(server, identityServer)
	}
	if nodeServer != nil {
		csi.RegisterNodeServer(server, nodeServer)
	}
	if controllerServer != nil {
		csi.RegisterControllerServer(server, controllerServer)
	}
	reflection.Register(server)

	s.mu.Lock()
	s.endpoint = endpoint
	s.protocol = protocol
	s.address = address
	s.listener = listener
	s.server = server
	s.mu.Unlock()

	s.wg.Add(1)
	go s.serve(listener, server, address)
}

func (s *GRPCServer) Wait() {
	s.wg.Wait()
}

// Stop attempts a graceful shutdown of the GRPC server, and will force stop if the context is canceled or times out.
func (s *GRPCServer) Stop(ctx context.Context) {
	s.mu.Lock()
	server := s.server
	listener := s.listener
	protocol := s.protocol
	address := s.address
	s.mu.Unlock()

	if server != nil {
		stopped := make(chan struct{})
		go func() {
			server.GracefulStop()
			close(stopped)
		}()

		select {
		case <-stopped:
			// GracefulStop finished
		case <-ctx.Done():
			// Timeout or cancellation, force stop
			server.Stop()
		}
	}

	if listener != nil {
		if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			klog.Warningf("error closing listener: %s", err)
		}
	}

	if protocol == udsProtocol && address != "" {
		if err := os.Remove(address); err != nil && !os.IsNotExist(err) {
			klog.Warningf("error removing unix socket %s: %v", address, err)
		}
	}
}

func (s *GRPCServer) ForceStop() {
	s.mu.Lock()
	server := s.server
	listener := s.listener
	protocol := s.protocol
	address := s.address
	s.mu.Unlock()

	if server != nil {
		server.Stop()
	}
	if listener != nil {
		if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			klog.Warningf("error closing listener: %s", err)
		}
	}
	if protocol == udsProtocol && address != "" {
		if err := os.Remove(address); err != nil && !os.IsNotExist(err) {
			klog.Warningf("error removing unix socket %s: %v", address, err)
		}
	}
}

func (s *GRPCServer) serve(listener net.Listener, server *grpc.Server, address string) {
	defer s.wg.Done()

	klog.Infof("Starting GRPC server on %s ...", address)
	if err := server.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		klog.Fatalf("GRPC server failed: %s", err)
	}
}

func controllerLeaderInterceptor(leadership *ControllerLeadership) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if leadership == nil || !leadership.Enabled() || !strings.HasPrefix(info.FullMethod, "/csi.v1.Controller/") {
			return handler(ctx, req)
		}
		leadership.mu.RLock()
		term := leadership.termCtx
		ready := leadership.IsLeader() && term != nil && term.Err() == nil
		leadership.mu.RUnlock()
		if !ready {
			return nil, status.Error(codes.Unavailable, leadership.UnavailableMessage())
		}
		rpc, cancel := context.WithCancel(ctx)
		defer cancel()
		stop := context.AfterFunc(term, cancel)
		defer stop()
		if term.Err() != nil {
			return nil, status.Error(codes.Unavailable, leadership.UnavailableMessage())
		}
		return handler(rpc, req)
	}
}

func parseGRPCServerEndpoint(endpoint string) (string, string, error) {

	endpointUrl, err := url.Parse(endpoint)
	if err != nil {
		return "", "", fmt.Errorf("invalid grpc endpoint: %s", err)
	}

	protocol := endpointUrl.Scheme
	address := endpointUrl.Host + endpointUrl.Path
	switch protocol {
	case udsProtocol:
		if address == "" {
			return "", "", fmt.Errorf("invalid Unix Domain Socket path: %s", err)
		}
	case tcpProtocol:
		if !strings.Contains(address, ":") {
			return "", "", fmt.Errorf("invalid TCP address, port required: %s", err)
		}
	default:
		return "", "", fmt.Errorf("grpc endpoint protocol not supported: %s", protocol)
	}

	return protocol, address, nil
}

func logInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	defer telemetry.RecoverPanic("grpc")

	var driver *Driver
	switch server := info.Server.(type) {
	case *ControllerServer:
		driver = server.driver
	case *NodeServer:
		driver = server.Driver
	}
	outcome := codes.Internal // a panic is recorded before RecoverPanic rethrows it
	backend := "unknown"
	if request, ok := req.(interface{ GetVolumeId() string }); ok && request.GetVolumeId() != "" {
		backend = "disk"
		if opennebula.IsSharedFilesystemVolumeID(request.GetVolumeId()) {
			backend = "cephfs"
		}
	}
	if driver != nil && driver.metrics != nil {
		started := time.Now()
		// Canonical method and status names distinguish terminal observations
		// from the handlers' existing snake_case operation series.
		method := info.FullMethod[strings.LastIndexByte(info.FullMethod, '/')+1:]
		defer func() {
			driver.metrics.RecordOperation(method, backend, outcome.String(), time.Since(started))
		}()
	}
	klog.V(3).Infof("GRPC call: %s", info.FullMethod)
	klog.V(5).Infof("GRPC request: %s", protosanitizer.StripSecrets(req))

	resp, err := handler(ctx, req)
	outcome = status.Code(err)
	if outcome == codes.Unknown {
		outcome = status.FromContextError(err).Code()
	}
	if err != nil {
		klog.ErrorS(nil, "GRPC error", "method", info.FullMethod, "error_reason", telemetry.GRPCErrorReason(err), "error", telemetry.ScrubString(err.Error()))
		telemetry.CaptureGRPCError(ctx, info.FullMethod, err, map[string]string{"backend": backend})
	} else {
		klog.V(5).Infof("GRPC response: %s", protosanitizer.StripSecrets(resp))
	}
	return resp, err
}
