package driver

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/telemetry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

func writeTestWebhookCert(t *testing.T, certPath, keyPath string, serial int64) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: "webhook-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	derBytes, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	require.NoError(t, err)
	keyBytes, err := x509.MarshalECPrivateKey(priv)
	require.NoError(t, err)

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: derBytes})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyBytes})
	require.NoError(t, os.WriteFile(certPath, certPEM, 0600))
	require.NoError(t, os.WriteFile(keyPath, keyPEM, 0600))
}

func TestWebhookCertReloaderHotReloadsAndKeepsValidCertOnError(t *testing.T) {
	dir := t.TempDir()
	certPath := filepath.Join(dir, webhookCertFile)
	keyPath := filepath.Join(dir, webhookKeyFile)
	writeTestWebhookCert(t, certPath, keyPath, 101)

	reloader, err := newWebhookCertReloader(certPath, keyPath)
	require.NoError(t, err)

	cert1, err := reloader.getCertificate(nil)
	require.NoError(t, err)
	leaf1, err := x509.ParseCertificate(cert1.Certificate[0])
	require.NoError(t, err)
	require.Equal(t, int64(101), leaf1.SerialNumber.Int64())

	// Corrupt certificate on disk: reloader keeps returning the last valid certificate.
	require.NoError(t, os.WriteFile(certPath, []byte("not-valid-pem"), 0600))
	cached, err := reloader.getCertificate(nil)
	require.NoError(t, err)
	leafCached, err := x509.ParseCertificate(cached.Certificate[0])
	require.NoError(t, err)
	require.Equal(t, int64(101), leafCached.SerialNumber.Int64())

	// Write rotated certificate and key: reloader picks up serial 202.
	writeTestWebhookCert(t, certPath, keyPath, 202)
	cert2, err := reloader.getCertificate(nil)
	require.NoError(t, err)
	leaf2, err := x509.ParseCertificate(cert2.Certificate[0])
	require.NoError(t, err)
	require.Equal(t, int64(202), leaf2.SerialNumber.Int64())
}

func TestWebhookServerReadyzBindFailureAndTimeouts(t *testing.T) {
	dir := t.TempDir()
	certPath := filepath.Join(dir, webhookCertFile)
	keyPath := filepath.Join(dir, webhookKeyFile)
	writeTestWebhookCert(t, certPath, keyPath, 1)

	server, listener, ready, err := newWebhookHTTPServer(nil, "127.0.0.1:0", certPath, keyPath)
	require.NoError(t, err)
	defer listener.Close()

	assert.Equal(t, 10*time.Second, server.ReadHeaderTimeout)
	assert.Equal(t, 15*time.Second, server.ReadTimeout)
	assert.Equal(t, 15*time.Second, server.WriteTimeout)
	assert.Equal(t, 60*time.Second, server.IdleTimeout)

	go func() {
		_ = server.Serve(listener)
	}()
	defer server.Close()

	client := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		},
	}
	baseURL := "https://" + listener.Addr().String()
	resp, err := client.Get(baseURL + "/readyz")
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)

	ready.Store(false)
	resp, err = client.Get(baseURL + "/readyz")
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)

	// Binding an already occupied address fails synchronously.
	_, _, _, err = newWebhookHTTPServer(nil, listener.Addr().String(), certPath, keyPath)
	require.Error(t, err)
}

func TestMetricsServerTimeouts(t *testing.T) {
	cfg := config.LoadConfiguration()
	cfg.OverrideVal(config.MetricsEndpointVar, "127.0.0.1:0")
	ms := NewMetricsServer(cfg, NewDriverMetrics("test", "test"))
	require.NotNil(t, ms.server)
	assert.Equal(t, 5*time.Second, ms.server.ReadHeaderTimeout)
	assert.Equal(t, 15*time.Second, ms.server.ReadTimeout)
	assert.Equal(t, 15*time.Second, ms.server.WriteTimeout)
	assert.Equal(t, 60*time.Second, ms.server.IdleTimeout)
}

func TestLastNodePreferenceWebhookHTTPValidation(t *testing.T) {
	webhook := NewLastNodePreferenceWebhook(nil)

	t.Run("method not allowed", func(t *testing.T) {
		rw := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, lastNodePreferenceWebhookPath, nil)
		webhook.ServeHTTP(rw, req)
		assert.Equal(t, http.StatusMethodNotAllowed, rw.Code)
	})

	t.Run("malformed json without request does not panic", func(t *testing.T) {
		rw := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, lastNodePreferenceWebhookPath, bytes.NewBufferString("{bad"))
		webhook.ServeHTTP(rw, req)
		assert.Equal(t, http.StatusBadRequest, rw.Code)
		assert.Equal(t, "application/json", rw.Header().Get("Content-Type"))

		var review admissionv1.AdmissionReview
		require.NoError(t, json.Unmarshal(rw.Body.Bytes(), &review))
		assert.Equal(t, admissionv1.SchemeGroupVersion.String(), review.APIVersion)
		assert.Equal(t, "AdmissionReview", review.Kind)
		require.NotNil(t, review.Response)
		assert.False(t, review.Response.Allowed)
	})

	t.Run("nil request returns 400 with TypeMeta", func(t *testing.T) {
		rw := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, lastNodePreferenceWebhookPath, bytes.NewBufferString(`{"apiVersion":"admission.k8s.io/v1","kind":"AdmissionReview"}`))
		webhook.ServeHTTP(rw, req)
		assert.Equal(t, http.StatusBadRequest, rw.Code)
		assert.Equal(t, "application/json", rw.Header().Get("Content-Type"))

		var review admissionv1.AdmissionReview
		require.NoError(t, json.Unmarshal(rw.Body.Bytes(), &review))
		assert.Equal(t, "AdmissionReview", review.Kind)
		require.NotNil(t, review.Response)
		assert.False(t, review.Response.Allowed)
	})

	t.Run("oversized body rejected with 413", func(t *testing.T) {
		padding := bytes.Repeat([]byte("a"), maxAdmissionReviewBodyBytes+128)
		payload := append([]byte(`{"apiVersion":"admission.k8s.io/v1","kind":"AdmissionReview","request":{"uid":"oversized","extra":"`), padding...)
		payload = append(payload, []byte(`"}}`)...)
		rw := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, lastNodePreferenceWebhookPath, bytes.NewReader(payload))
		webhook.ServeHTTP(rw, req)
		assert.Equal(t, http.StatusRequestEntityTooLarge, rw.Code)
		assert.Equal(t, "application/json", rw.Header().Get("Content-Type"))
	})

	t.Run("falls back to request namespace and honors custom driver name", func(t *testing.T) {
		pv, pvc := newBoundWebhookPVAndPVC("vol-custom", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
		pv.Spec.CSI.Driver = "custom.csi.example.com"
		pv.Annotations[annotationLastAttachedNode] = "node-a"
		pvc.Namespace = "app-ns"
		pv.Spec.ClaimRef.Namespace = "app-ns"
		node := newReadyNode("node-a", true)
		node.Labels = map[string]string{corev1.LabelHostname: "host-a"}

		driver := newWebhookTestDriver(pv, pvc, node)
		driver.name = "custom.csi.example.com"
		driver.kubeRuntime.driverName = "custom.csi.example.com"
		driver.stickyAttachments = NewStickyAttachmentManager(driver.kubeRuntime, "default")
		driver.volumeHistory = NewVolumeHistoryManager(driver.kubeRuntime, "default")

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "app-0"},
			Spec: corev1.PodSpec{
				Volumes: []corev1.Volume{{
					Name:         "data",
					VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name}},
				}},
			},
		}
		rawPod, err := json.Marshal(pod)
		require.NoError(t, err)
		inReview := admissionv1.AdmissionReview{
			Request: &admissionv1.AdmissionRequest{
				UID:       "uid-custom",
				Namespace: "app-ns",
				Kind:      metav1.GroupVersionKind{Group: "", Version: "v1", Kind: "Pod"},
				Object:    runtime.RawExtension{Raw: rawPod},
			},
		}
		payload, err := json.Marshal(inReview)
		require.NoError(t, err)

		rw := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, lastNodePreferenceWebhookPath, bytes.NewReader(payload))
		NewLastNodePreferenceWebhook(driver).ServeHTTP(rw, req)
		assert.Equal(t, http.StatusOK, rw.Code)
		assert.Equal(t, "application/json", rw.Header().Get("Content-Type"))

		var outReview admissionv1.AdmissionReview
		require.NoError(t, json.Unmarshal(rw.Body.Bytes(), &outReview))
		assert.Equal(t, admissionv1.SchemeGroupVersion.String(), outReview.APIVersion)
		assert.Equal(t, "AdmissionReview", outReview.Kind)
		require.NotNil(t, outReview.Response)
		assert.True(t, outReview.Response.Allowed)
		assert.NotEmpty(t, outReview.Response.Patch)
	})
}

func TestWebhookServerReportsErrorsToSentry(t *testing.T) {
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
	flush, err := telemetry.InitFromEnv("controller", "v0.7.0")
	require.NoError(t, err)
	t.Cleanup(func() {
		flush()
		t.Setenv("ONE_CSI_SENTRY_DSN", "")
		t.Setenv("SENTRY_DSN", "")
		_, _ = telemetry.InitFromEnv("", "")
	})

	dir := t.TempDir()
	certPath := filepath.Join(dir, webhookCertFile)
	keyPath := filepath.Join(dir, webhookKeyFile)
	writeTestWebhookCert(t, certPath, keyPath, 101)

	reloader, err := newWebhookCertReloader(certPath, keyPath)
	require.NoError(t, err)

	require.NoError(t, os.WriteFile(certPath, []byte("invalid-pem"), 0600))
	cached, err := reloader.getCertificate(nil)
	require.NoError(t, err)
	require.NotNil(t, cached)

	flush()

	mu.Lock()
	joined := strings.Join(payloads, "\n")
	mu.Unlock()

	require.Contains(t, joined, "tls_reload_parse")
	require.Contains(t, joined, "webhook")
}
