package driver

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/telemetry"
	"k8s.io/klog/v2"
)

const (
	webhookHandlerBudget = 8 * time.Second
	webhookCertDir       = "/tls/webhook"
	webhookCertFile      = "tls.crt"
	webhookKeyFile       = "tls.key"
)

type webhookCertReloader struct {
	certPath  string
	keyPath   string
	mu        sync.Mutex
	certBytes []byte
	keyBytes  []byte
	cached    *tls.Certificate
}

func newWebhookCertReloader(certPath, keyPath string) (*webhookCertReloader, error) {
	r := &webhookCertReloader{
		certPath: certPath,
		keyPath:  keyPath,
	}
	if _, err := r.reloadIfNeeded(true); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *webhookCertReloader) getCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	return r.reloadIfNeeded(false)
}

func (r *webhookCertReloader) reloadIfNeeded(initial bool) (*tls.Certificate, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	certBytes, err := os.ReadFile(r.certPath)
	if err != nil {
		if !initial && r.cached != nil {
			klog.V(2).InfoS("Keeping cached webhook TLS certificate after read error", "certPath", r.certPath, "err", err)
			return r.cached, nil
		}
		return nil, err
	}
	keyBytes, err := os.ReadFile(r.keyPath)
	if err != nil {
		if !initial && r.cached != nil {
			klog.V(2).InfoS("Keeping cached webhook TLS key after read error", "keyPath", r.keyPath, "err", err)
			return r.cached, nil
		}
		return nil, err
	}
	if r.cached != nil && bytes.Equal(r.certBytes, certBytes) && bytes.Equal(r.keyBytes, keyBytes) {
		return r.cached, nil
	}
	pair, err := tls.X509KeyPair(certBytes, keyBytes)
	if err != nil {
		if !initial && r.cached != nil {
			klog.ErrorS(err, "Keeping last valid webhook TLS certificate after reload parse failure", "certPath", r.certPath, "keyPath", r.keyPath)
			telemetry.CaptureError(context.Background(), "webhook", "tls_reload_parse", err, map[string]string{
				"cert_path": r.certPath,
			})
			return r.cached, nil
		}
		return nil, err
	}
	r.certBytes = certBytes
	r.keyBytes = keyBytes
	r.cached = &pair
	return r.cached, nil
}

func newWebhookHTTPServer(d *Driver, addr, certPath, keyPath string) (*http.Server, net.Listener, *atomic.Bool, error) {
	reloader, err := newWebhookCertReloader(certPath, keyPath)
	if err != nil {
		return nil, nil, nil, err
	}
	ready := &atomic.Bool{}
	tlsConfig := &tls.Config{
		MinVersion:     tls.VersionTLS12,
		GetCertificate: reloader.getCertificate,
	}
	server := &http.Server{
		Addr:              addr,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
		TLSConfig:         tlsConfig,
		Handler: http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			if req.URL.Path == "/readyz" {
				if !ready.Load() {
					http.Error(rw, "webhook server is not ready", http.StatusServiceUnavailable)
					return
				}
				rw.WriteHeader(http.StatusOK)
				return
			}
			if req.URL.Path != lastNodePreferenceWebhookPath {
				http.NotFound(rw, req)
				return
			}
			// Bound slow body reads as well as subsequent API calls.
			_ = http.NewResponseController(rw).SetReadDeadline(time.Now().Add(webhookHandlerBudget))
			NewLastNodePreferenceWebhook(d).ServeHTTP(rw, req)
		}),
	}
	tcpListener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, nil, nil, err
	}
	ready.Store(true)
	return server, tls.NewListener(tcpListener, tlsConfig), ready, nil
}

func (d *Driver) maybeStartWebhookServer(ctx context.Context) {
	if d == nil || strings.TrimSpace(d.nodeID) != "" || !d.lastNodePreferenceWebhookEnabled() {
		return
	}

	port, ok := d.PluginConfig.GetInt(config.LastNodePreferenceWebhookPortVar)
	if !ok || port <= 0 {
		port = 9443
	}
	addr := ":" + strconv.Itoa(port)
	certPath := filepath.Join(webhookCertDir, webhookCertFile)
	keyPath := filepath.Join(webhookCertDir, webhookKeyFile)
	if _, err := os.Stat(certPath); err != nil {
		klog.V(2).InfoS("Skipping last-node preference webhook start because certificate is unavailable", "certPath", certPath, "err", err)
		return
	}
	if _, err := os.Stat(keyPath); err != nil {
		klog.V(2).InfoS("Skipping last-node preference webhook start because key is unavailable", "keyPath", keyPath, "err", err)
		return
	}

	server, listener, ready, err := newWebhookHTTPServer(d, addr, certPath, keyPath)
	if err != nil {
		klog.ErrorS(err, "Failed to initialize last-node preference webhook server", "addr", addr)
		telemetry.CaptureError(ctx, "webhook", "startup", err, map[string]string{
			"addr": addr,
		})
		return
	}

	go func() {
		<-ctx.Done()
		ready.Store(false)
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()

	go func() {
		klog.InfoS("Starting last-node preference webhook server", "addr", addr, "path", lastNodePreferenceWebhookPath)
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			ready.Store(false)
			klog.ErrorS(err, "Last-node preference webhook server failed")
			telemetry.CaptureError(ctx, "webhook", "serve", err, map[string]string{
				"addr": addr,
			})
		}
	}()
}

func (d *Driver) lastNodePreferenceWebhookEnabled() bool {
	if d == nil {
		return false
	}
	featureEnabled, ok := d.PluginConfig.GetBool(config.LastNodePreferenceEnabledVar)
	if ok && !featureEnabled {
		return false
	}
	webhookEnabled, ok := d.PluginConfig.GetBool(config.LastNodePreferenceWebhookEnabledVar)
	if !ok {
		return true
	}
	return webhookEnabled
}
