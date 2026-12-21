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

package telemetry

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/getsentry/sentry-go"
	"github.com/getsentry/sentry-go/attribute"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type capturedEnvelope struct {
	ItemType string
	Payload  []byte
}

type mockSentryServer struct {
	server *httptest.Server
	dsn    string

	mu        sync.Mutex
	envelopes []capturedEnvelope
}

func newMockSentryServer(t *testing.T) *mockSentryServer {
	t.Helper()
	m := &mockSentryServer{}
	m.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var bodyReader io.Reader = r.Body
		if strings.EqualFold(r.Header.Get("Content-Encoding"), "gzip") {
			gz, err := gzip.NewReader(r.Body)
			if err == nil {
				defer gz.Close()
				bodyReader = gz
			}
		}
		raw, err := io.ReadAll(bodyReader)
		if err == nil {
			items := parseEnvelopeItems(raw)
			m.mu.Lock()
			m.envelopes = append(m.envelopes, items...)
			m.mu.Unlock()
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"ok"}`))
	}))
	t.Cleanup(func() {
		disableState()
		m.server.Close()
	})
	hostPort := strings.TrimPrefix(m.server.URL, "http://")
	m.dsn = "http://public@" + hostPort + "/1"
	return m
}

func parseEnvelopeItems(raw []byte) []capturedEnvelope {
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	// Skip envelope header line
	if !scanner.Scan() {
		return nil
	}

	var out []capturedEnvelope
	for scanner.Scan() {
		headerLine := bytes.TrimSpace(scanner.Bytes())
		if len(headerLine) == 0 {
			continue
		}
		var itemHeader struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(headerLine, &itemHeader); err != nil {
			continue
		}
		if !scanner.Scan() {
			break
		}
		payload := append([]byte(nil), scanner.Bytes()...)
		out = append(out, capturedEnvelope{
			ItemType: itemHeader.Type,
			Payload:  payload,
		})
	}
	return out
}

func (m *mockSentryServer) itemsOfType(itemType string) [][]byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out [][]byte
	for _, env := range m.envelopes {
		if env.ItemType == itemType {
			out = append(out, env.Payload)
		}
	}
	return out
}

func (m *mockSentryServer) reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.envelopes = nil
}

func clearSentryEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		envSentryDSN,
		envSentryDSNFallback,
		envSentryEnvironment,
		envSentryCluster,
		envSentryRelease,
		envSentrySampleRate,
		envSentryTracesSampleRate,
		envSentryLogsEnabled,
		envSentryDebug,
		envNodeID,
	} {
		t.Setenv(k, "")
	}
}

func TestInitFromEnvEmptyDSNIsCleanNoOp(t *testing.T) {
	clearSentryEnv(t)
	t.Cleanup(disableState)

	flush, err := InitFromEnv("controller", "v0.6.0")
	require.NoError(t, err)
	require.NotNil(t, flush)
	assert.False(t, Enabled())

	// All telemetry calls must safely no-op when disabled.
	CaptureGRPCError(context.Background(), "/csi.v1.Controller/CreateVolume", status.Error(codes.Internal, "boom"), nil)
	CaptureError(context.Background(), "webhook", "startup", errors.New("boom"), nil)
	LogError(context.Background(), "controller", "error message", map[string]string{"k": "v"})
	flush()

	eventID, err := SendTestEvent(context.Background(), "cli", "staging", "hello")
	require.Error(t, err)
	assert.Empty(t, eventID)

	assert.PanicsWithValue(t, "disabled-panic", func() {
		defer RecoverPanic("controller")
		panic("disabled-panic")
	})
}

func TestLoadEnvConfigParsingAndFallbacks(t *testing.T) {
	clearSentryEnv(t)

	// Defaults when optional vars unset
	t.Setenv(envSentryDSNFallback, "http://pub@example.com/2")
	cfg := loadEnvConfig("controller", "v0.6.0-default")
	assert.Equal(t, "http://pub@example.com/2", cfg.dsn)
	assert.Equal(t, "v0.6.0-default", cfg.release)
	assert.Equal(t, 1.0, cfg.sampleRate)
	assert.Equal(t, 0.1, cfg.tracesSampleRate)
	assert.True(t, cfg.logsEnabled)
	assert.False(t, cfg.debug)

	// Explicit overrides & ONE_CSI_SENTRY_DSN precedence
	t.Setenv(envSentryDSN, "http://primary@example.com/1")
	t.Setenv(envSentryEnvironment, "production")
	t.Setenv(envSentryCluster, "hpldb-prod")
	t.Setenv(envSentryRelease, "v0.7.0")
	t.Setenv(envSentrySampleRate, "0.5")
	t.Setenv(envSentryTracesSampleRate, "0.25")
	t.Setenv(envSentryLogsEnabled, "false")
	t.Setenv(envSentryDebug, "true")
	t.Setenv(envNodeID, "worker-03")

	cfg = loadEnvConfig("node", "v0.6.0-default")
	assert.Equal(t, "http://primary@example.com/1", cfg.dsn)
	assert.Equal(t, "production", cfg.environment)
	assert.Equal(t, "hpldb-prod", cfg.cluster)
	assert.Equal(t, "v0.7.0", cfg.release)
	assert.Equal(t, "worker-03", cfg.nodeID)
	assert.Equal(t, 0.5, cfg.sampleRate)
	assert.Equal(t, 0.25, cfg.tracesSampleRate)
	assert.False(t, cfg.logsEnabled)
	assert.True(t, cfg.debug)

	// Out-of-range / invalid values fall back cleanly
	t.Setenv(envSentrySampleRate, "2.5")
	t.Setenv(envSentryTracesSampleRate, "not-a-float")
	t.Setenv(envSentryLogsEnabled, "not-a-bool")
	cfg = loadEnvConfig("controller", "")
	assert.Equal(t, 1.0, cfg.sampleRate)
	assert.Equal(t, 0.1, cfg.tracesSampleRate)
	assert.True(t, cfg.logsEnabled)
}

func TestBeforeSendEventScrubsAllCredentials(t *testing.T) {
	cephKey := "AQB1234567890abcdefghijklmnopqrstuvwxyzABCD=="
	event := &sentry.Event{
		Message: "ONE_AUTH=oneadmin:superpass123 failed connecting to http://alice:bobpass@one.internal:2633/RPC2 with token=tok_live_999 and " + cephKey,
		Exception: []sentry.Exception{
			{
				Type:  "AuthError",
				Value: `Authorization: Bearer eyJhbGciOi.secret.sig; Cookie: sid=xyz123; secret="my-ceph-secret"; password=hunter2; key = ` + cephKey,
			},
		},
		Breadcrumbs: []*sentry.Breadcrumb{
			{
				Message: "rpc call user:pass@rpc.example.com failed with key=raw-secret-key",
				Data: map[string]interface{}{
					"Authorization": "Basic dXNlcjpwYXNz",
					"nested": map[string]interface{}{
						"token":   "abc-token",
						"payload": "password=inline-pw",
					},
					"safe": "datastore-100",
				},
			},
		},
		Request: &sentry.Request{
			URL:         "https://admin:topsecret@api.example.com/v1?token=qs-tok&safe=1",
			QueryString: "password=qs-pass&datastore=101",
			Cookies:     "session=cookie-secret",
			Data:        `{"ONE_AUTH":"oneadmin:pw","userKey":"` + cephKey + `","cluster":"c1"}`,
			Headers: map[string]string{
				"Authorization": "Bearer hdr-jwt-secret",
				"Cookie":        "sess=abc",
				"X-Request-Id":  "req-42",
			},
			Env: map[string]string{
				"ONE_AUTH": "oneadmin:envsecret",
			},
		},
		Tags: map[string]string{
			"component": "controller",
			"token":     "tag-secret",
			"detail":    "secret=inline-tag-secret",
		},
		Contexts: map[string]sentry.Context{
			"attributes": {
				"ONE_AUTH":    attribute.StringValue("oneadmin:attrpw"),
				"safe_attr":   attribute.StringValue("key=inline-attr-key"),
				"safe_number": attribute.IntValue(42),
			},
			"secret_context": {
				"anything": "exposed",
			},
		},
		User: sentry.User{
			Username: "oneadmin:userpw@host",
			Data: map[string]string{
				"api_key": "user-api-key",
			},
		},
	}

	got := beforeSendEvent(event, nil)
	require.NotNil(t, got)

	serialized, err := json.Marshal(got)
	require.NoError(t, err)
	raw := string(serialized)

	for _, leaked := range []string{
		"superpass123",
		"bobpass",
		"tok_live_999",
		cephKey,
		"eyJhbGciOi",
		"xyz123",
		"my-ceph-secret",
		"hunter2",
		"dXNlcjpwYXNz",
		"raw-secret-key",
		"abc-token",
		"inline-pw",
		"topsecret",
		"qs-tok",
		"qs-pass",
		"cookie-secret",
		"oneadmin:pw",
		"hdr-jwt-secret",
		"sess=abc",
		"envsecret",
		"tag-secret",
		"inline-tag-secret",
		"attrpw",
		"inline-attr-key",
		"userpw",
		"user-api-key",
		"exposed",
	} {
		assert.NotContains(t, raw, leaked, "scrubbed event must not contain %q", leaked)
	}

	assert.Equal(t, "req-42", got.Request.Headers["X-Request-Id"])
	assert.Equal(t, "controller", got.Tags["component"])
	assert.Equal(t, "datastore-100", got.Breadcrumbs[0].Data["safe"])
	assert.Equal(t, redactedValue, got.Request.Cookies)
	assert.Equal(t, redactedValue, got.Request.Env["ONE_AUTH"])
	assert.Contains(t, got.Message, redactedValue)
}

func TestBeforeSendLogScrubsAttributesAndBody(t *testing.T) {
	clearSentryEnv(t)
	stateMu.Lock()
	state = runtimeState{enabled: true, logsEnabled: true}
	stateMu.Unlock()
	t.Cleanup(disableState)

	cephKey := "AQB9876543210zyxwvutsrqponmlkjihgfedcbaABCD=="
	logEntry := &sentry.Log{
		Body: "mount failed with ONE_AUTH=oneadmin:pw123 and key=" + cephKey + " at http://u:p@10.0.0.1/path",
		Attributes: map[string]attribute.Value{
			"Authorization": attribute.StringValue("Bearer secret-token"),
			"Cookie":        attribute.StringValue("sid=cookie-val"),
			"token":         attribute.StringValue("tok-123"),
			"detail":        attribute.StringValue("secret=hidden-detail node=worker-1"),
			"lines":         attribute.StringSliceValue([]string{"password=abc", "datastore=100"}),
			"attempt":       attribute.IntValue(3),
		},
	}

	got := beforeSendLog(logEntry)
	require.NotNil(t, got)

	assert.NotContains(t, got.Body, "pw123")
	assert.NotContains(t, got.Body, cephKey)
	assert.NotContains(t, got.Body, "u:p@")
	assert.Equal(t, redactedValue, got.Attributes["Authorization"].AsString())
	assert.Equal(t, redactedValue, got.Attributes["Cookie"].AsString())
	assert.Equal(t, redactedValue, got.Attributes["token"].AsString())
	assert.NotContains(t, got.Attributes["detail"].AsString(), "hidden-detail")
	assert.Contains(t, got.Attributes["detail"].AsString(), "node=worker-1")
	assert.Equal(t, []string{"password=" + redactedValue, "datastore=100"}, got.Attributes["lines"].AsStringSlice())
	assert.Equal(t, int64(3), got.Attributes["attempt"].AsInt64())
}

func TestNoiseSuppressionAndFingerprinting(t *testing.T) {
	clearSentryEnv(t)
	mock := newMockSentryServer(t)

	t.Setenv(envSentryDSN, mock.dsn)
	t.Setenv(envSentryEnvironment, "staging")
	t.Setenv(envSentryCluster, "staging-a")
	t.Setenv(envNodeID, "node-07")

	flush, err := InitFromEnv("controller", "v0.7.0")
	require.NoError(t, err)
	require.True(t, Enabled())

	// Expected benign/transient gRPC statuses must be dropped.
	CaptureGRPCError(context.Background(), "/csi.v1.Controller/CreateVolume", status.Error(codes.Aborted, "operation already in progress"), nil)
	CaptureGRPCError(context.Background(), "/csi.v1.Controller/ControllerPublishVolume", status.Error(codes.Canceled, "client canceled"), nil)
	CaptureGRPCError(context.Background(), "/csi.v1.Controller/DeleteVolume", context.Canceled, nil)
	CaptureGRPCError(context.Background(), "/csi.v1.Controller/CreateVolume", status.Error(codes.Unavailable, "controller replica is not leader for lease kube-system/opennebula-csi-controller; retry later"), nil)

	// Real errors (including non-leader Unavailable) must be captured.
	CaptureGRPCError(context.Background(), "/csi.v1.Controller/CreateVolume", status.Error(codes.Unavailable, "opennebula xmlrpc endpoint unreachable"), map[string]string{"volume_id": "vol-1"})
	CaptureError(context.Background(), "webhook", "tls_reload_parse", errors.New("bad pem block with ONE_AUTH=oneadmin:secretpass"), nil)

	flush()

	events := mock.itemsOfType("event")
	require.Len(t, events, 2)

	var ev1, ev2 sentry.Event
	require.NoError(t, json.Unmarshal(events[0], &ev1))
	require.NoError(t, json.Unmarshal(events[1], &ev2))

	assert.Equal(t, "controller", ev1.Tags["component"])
	assert.Equal(t, "staging-a", ev1.Tags["cluster"])
	assert.Equal(t, "node-07", ev1.Tags["node_id"])
	assert.Equal(t, "/csi.v1.Controller/CreateVolume", ev1.Tags["grpc_method"])
	assert.Equal(t, "Unavailable", ev1.Tags["grpc_code"])
	assert.Equal(t, "/csi.v1.Controller/CreateVolume", ev1.Tags["operation"])
	assert.Equal(t, "vol-1", ev1.Tags["volume_id"])
	assert.Equal(t, "unknown", ev1.Tags["error_reason"])
	assert.Equal(t, []string{"controller", "/csi.v1.Controller/CreateVolume", "Unavailable", "unknown"}, ev1.Fingerprint)

	assert.Equal(t, "webhook", ev2.Tags["component"])
	assert.Equal(t, "tls_reload_parse", ev2.Tags["operation"])
	assert.Equal(t, []string{"webhook", "tls_reload_parse", "errors.errorString"}, ev2.Fingerprint)
	require.NotEmpty(t, ev2.Exception)
	assert.NotContains(t, ev2.Exception[0].Value, "secretpass")

	// Also verify beforeSendEvent drops non-leader events passed directly via hint or tags.
	assert.Nil(t, beforeSendEvent(&sentry.Event{Message: "ignored"}, &sentry.EventHint{
		OriginalException: status.Error(codes.Unavailable, "controller replica is not leader for lease ns/lease; retry later"),
	}))
	assert.Nil(t, beforeSendEvent(&sentry.Event{
		Tags:    map[string]string{"grpc_code": "Unavailable"},
		Message: "Controller replica is not leader for lease",
	}, nil))
	assert.NotNil(t, beforeSendEvent(&sentry.Event{
		Tags: map[string]string{"grpc_code": "Aborted"},
	}, nil))
}

func TestPhase1SentryReasons(t *testing.T) {
	clearSentryEnv(t)
	mock := newMockSentryServer(t)
	t.Setenv(envSentryDSN, mock.dsn)
	flush, err := InitFromEnv("controller", "test")
	require.NoError(t, err)
	const unpublish = "/csi.v1.Controller/ControllerUnpublishVolume"
	const publish = "/csi.v1.Controller/ControllerPublishVolume"
	const stats = "/csi.v1.Node/NodeGetVolumeStats"
	const wait = "a current Pod still references the volume on the detach node"
	const missing = "volume path /var/lib/kubelet/pods/pod-1/volumes/kubernetes.io~csi/pvc-1/mount was not found"
	capture := func(method string, code codes.Code, message string) {
		CaptureGRPCError(t.Context(), method, status.Error(code, message), nil)
	}
	capture(unpublish, codes.Unavailable, wait)
	capture(stats, codes.NotFound, missing)
	capture("/csi.v1.Node/NodeStageVolume", codes.Aborted, "local disk operation already in progress for volume disk-a")
	capture(unpublish, codes.Aborted, "unpublish completion is unverified while the volume is attached; retry the request")
	capture(publish, codes.Aborted, "publish completion requires capacity verification; retry the request")
	capture(publish, codes.Aborted, "invariant broken during retry")
	capture(publish, codes.Unavailable, "Publish PV or claim identity changed")
	capture(stats, codes.NotFound, "volume path /some/other/path was not found")
	capture(publish, codes.Unavailable, wait)
	for _, reason := range []string{"size_prev", "serial_mismatch", "untrusted-volume-123"} {
		st, err := status.New(codes.Unavailable, "detach disk identity or completed capacity is unverified").WithDetails(&errdetails.ErrorInfo{Domain: "csi.opennebula.io", Reason: reason})
		require.NoError(t, err)
		CaptureGRPCError(t.Context(), unpublish, st.Err(), map[string]string{"error_reason": "arbitrary"})
	}
	flush()
	var got []string
	for _, raw := range mock.itemsOfType("event") {
		var ev sentry.Event
		require.NoError(t, json.Unmarshal(raw, &ev))
		reason := ev.Tags["error_reason"]
		require.Equal(t, []string{"controller", ev.Tags["grpc_method"], ev.Tags["grpc_code"], reason}, ev.Fingerprint)
		got = append(got, ev.Tags["grpc_method"]+"/"+reason)
	}
	require.ElementsMatch(t, []string{unpublish + "/unpublish_completion_unverified", publish + "/publish_capacity_unverified", publish + "/unknown", publish + "/publish_identity_changed", stats + "/unknown", publish + "/pod_release_wait", unpublish + "/size_prev", unpublish + "/serial_mismatch", unpublish + "/unknown"}, got)
}

func TestRecoverPanicCapturesAndRepanics(t *testing.T) {
	clearSentryEnv(t)
	mock := newMockSentryServer(t)

	t.Setenv(envSentryDSN, mock.dsn)
	t.Setenv(envSentryCluster, "lab")
	flush, err := InitFromEnv("grpc", "v0.7.0")
	require.NoError(t, err)
	defer flush()

	assert.PanicsWithValue(t, "boom with token=supersecret-panic-token", func() {
		defer RecoverPanic("grpc")
		panic("boom with token=supersecret-panic-token")
	})

	events := mock.itemsOfType("event")
	require.Len(t, events, 1)
	raw := string(events[0])
	assert.NotContains(t, raw, "supersecret-panic-token")

	var ev sentry.Event
	require.NoError(t, json.Unmarshal(events[0], &ev))
	assert.Equal(t, "grpc", ev.Tags["component"])
	assert.Equal(t, "panic", ev.Tags["operation"])
	assert.Equal(t, []string{"grpc", "panic", "string"}, ev.Fingerprint)
}

func TestLogErrorAndSendTestEvent(t *testing.T) {
	clearSentryEnv(t)
	mock := newMockSentryServer(t)

	t.Setenv(envSentryDSN, mock.dsn)
	t.Setenv(envSentryCluster, "verify-cluster")
	t.Setenv(envSentryLogsEnabled, "true")

	flush, err := InitFromEnv("controller", "v0.7.0")
	require.NoError(t, err)

	LogError(context.Background(), "controller", "failed mount with ONE_AUTH=oneadmin:pw", map[string]string{
		"secret":    "never-leak-this",
		"datastore": "300",
	})

	eventID, err := SendTestEvent(context.Background(), "cli", "verify-cluster", "verification test")
	require.NoError(t, err)
	assert.NotEmpty(t, eventID)

	flush()

	events := mock.itemsOfType("event")
	require.NotEmpty(t, events)
	var testEv sentry.Event
	require.NoError(t, json.Unmarshal(events[0], &testEv))
	assert.Equal(t, "cli", testEv.Tags["component"])
	assert.Equal(t, "verify-cluster", testEv.Tags["cluster"])
	assert.Equal(t, "sentry-test", testEv.Tags["operation"])
	assert.Equal(t, "true", testEv.Tags["synthetic"])
	assert.Equal(t, "verification test", testEv.Message)

	logItems := mock.itemsOfType("log")
	require.NotEmpty(t, logItems)
	rawLogs := string(bytes.Join(logItems, []byte("\n")))
	assert.NotContains(t, rawLogs, "oneadmin:pw")
	assert.NotContains(t, rawLogs, "never-leak-this")
	assert.Contains(t, rawLogs, "datastore")
	assert.Contains(t, rawLogs, "300")

	// When logs are disabled, LogError does not emit logs.
	mock.reset()
	t.Setenv(envSentryLogsEnabled, "false")
	flush2, err := InitFromEnv("controller", "v0.7.0")
	require.NoError(t, err)
	LogError(context.Background(), "controller", "should not send", map[string]string{"datastore": "300"})
	flush2()
	time.Sleep(50 * time.Millisecond)
	assert.Empty(t, mock.itemsOfType("log"))
}

func TestGRPCErrorReasonBoundedDetails(t *testing.T) {
	for _, reason := range []string{"hotplug_transfer_in_progress",
		"topology_label_missing",
		"cephfs_mount_stale",
		"cephfs_mount_io_error",
		"local_disk_stale",
		"sharedfs_unpublish_deadline",
		"sharedfs_cleanup_deadline",
		"publish_placement_race",
		"publish_pv_read_error",
		"delete_volume_precondition",
		"delete_volume_provider_error",
		"delete_volume_cleanup_error",
		"etcd_request_timeout"} {
		st, err := status.New(codes.Unavailable, "operation failed").WithDetails(&errdetails.ErrorInfo{Reason: reason, Domain: "csi.opennebula.io"})
		require.NoError(t, err)
		require.Equal(t, reason, GRPCErrorReason(st.Err()))
	}
	require.Equal(t, "etcd_request_timeout", GRPCErrorReason(apierrors.NewTimeoutError("read failed", 1)))
	require.Equal(t, "kubernetes_api_transient", GRPCErrorReason(context.DeadlineExceeded))
}

func TestPhase1CaptureEtcdTimeout(t *testing.T) {
	clearSentryEnv(t)
	mock := newMockSentryServer(t)
	t.Setenv(envSentryDSN, mock.dsn)
	flush, err := InitFromEnv("controller", "test")
	require.NoError(t, err)
	CaptureError(t.Context(), "controller", "refresh", errors.New("read failed: etcdserver: request timed out"), nil)
	flush()
	events := mock.itemsOfType("event")
	require.Len(t, events, 1)
	var event sentry.Event
	require.NoError(t, json.Unmarshal(events[0], &event))
	require.Equal(t, "etcd_request_timeout", event.Tags["error_reason"])
}

func TestBoundedTransportAndStorageReasons(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{status.Error(codes.ResourceExhausted, "no configured datastores are compatible with required system datastores [55]"), "datastore_topology_mismatch"},
		{status.Error(codes.ResourceExhausted, "quota exceeded"), "unknown"},
		{status.Error(codes.Unavailable, "cannot confirm CephFS PV ownership from the live PV list"), "sharedfs_pv_ownership_unverified"},
		{errors.New("dial tcp 10.96.0.1:443: no route to host"), "kubernetes_api_transient"},
		{status.Error(codes.Unavailable, "connection refused"), "kubernetes_api_transient"},
		{errors.New("lookup kube: i/o timeout"), "kubernetes_api_transient"},
		{errors.New("GOCA client error [REQUEST_HTTP]: lookup one: i/o timeout"), "opennebula_transport_transient"},
		{errors.New("GOCA client error [REQUEST_HTTP]: context deadline exceeded"), "opennebula_transport_transient"},
		{errors.New("GOCA client error [REQUEST_HTTP]: x509: certificate expired"), "unknown"},
	} {
		require.Equal(t, tc.want, GRPCErrorReason(tc.err), tc.err.Error())
	}
	for _, domain := range []string{"external", "csi.opennebula.io"} {
		reason := "delete_volume_cleanup_error"
		if domain == "csi.opennebula.io" {
			reason = "unbounded-123"
		}
		st, err := status.New(codes.Internal, "failed").WithDetails(&errdetails.ErrorInfo{Domain: domain, Reason: reason})
		require.NoError(t, err)
		require.Equal(t, "unknown", GRPCErrorReason(st.Err()))
	}
}

func TestCaptureErrorBoundedFingerprint(t *testing.T) {
	clearSentryEnv(t)
	mock := newMockSentryServer(t)
	t.Setenv(envSentryDSN, mock.dsn)
	flush, err := InitFromEnv("controller", "test")
	require.NoError(t, err)
	CaptureError(t.Context(), "controller", "startup", errors.New("dial tcp 10.96.0.1:443: no route to host"), nil)
	CaptureError(t.Context(), "controller", "startup", errors.New("GOCA client error [REQUEST_HTTP]: lookup host: i/o timeout"), nil)
	CaptureError(t.Context(), "controller", "startup", status.Error(codes.ResourceExhausted, "no configured datastores are compatible"), nil)
	flush()
	events := mock.itemsOfType("event")
	require.Len(t, events, 3)
	want := map[string]string{"kubernetes_api_transient": "errors.errorString", "opennebula_transport_transient": "errors.errorString", "datastore_topology_mismatch": "ResourceExhausted"}
	for _, raw := range events {
		var ev sentry.Event
		require.NoError(t, json.Unmarshal(raw, &ev))
		reason := ev.Tags["error_reason"]
		require.Contains(t, want, reason)
		require.Equal(t, []string{"controller", "startup", want[reason], reason}, ev.Fingerprint)
		delete(want, reason)
	}
}

func TestInventoryBoundaryDeadlineTags(t *testing.T) {
	clearSentryEnv(t)
	mock := newMockSentryServer(t)
	t.Setenv(envSentryDSN, mock.dsn)
	flush, err := InitFromEnv("inventory-controller", "test")
	require.NoError(t, err)
	boundary := &BoundaryError{Source: "opennebula", Operation: "one.vmpool.infoextended", Stage: "rpc", Cause: context.DeadlineExceeded}
	err = errors.Join(fmt.Errorf("node hplsvcw03 VM 125: %w", boundary))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	CaptureError(t.Context(), "inventory-controller", "sync_nodes", err, map[string]string{"rpc_method": boundary.Operation, "stage": boundary.Stage})
	flush()
	events := mock.itemsOfType("event")
	require.Len(t, events, 1)
	var ev sentry.Event
	require.NoError(t, json.Unmarshal(events[0], &ev))
	require.Equal(t, "sync_nodes", ev.Tags["operation"])
	require.Equal(t, "opennebula_transport_transient", ev.Tags["error_reason"])
	require.Equal(t, boundary.Operation, ev.Tags["rpc_method"])
	require.Equal(t, "rpc", ev.Tags["stage"])
	require.NotContains(t, strings.Join(ev.Fingerprint, " "), "hplsvcw03")
	require.NotContains(t, strings.Join(ev.Fingerprint, " "), "125")
}
