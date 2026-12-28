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
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/getsentry/sentry-go"
	"github.com/getsentry/sentry-go/attribute"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/klog/v2"
)

const (
	envSentryDSN              = "ONE_CSI_SENTRY_DSN"
	envSentryDSNFallback      = "SENTRY_DSN"
	envSentryEnvironment      = "ONE_CSI_SENTRY_ENVIRONMENT"
	envSentryCluster          = "ONE_CSI_SENTRY_CLUSTER"
	envSentryRelease          = "ONE_CSI_SENTRY_RELEASE"
	envSentrySampleRate       = "ONE_CSI_SENTRY_SAMPLE_RATE"
	envSentryTracesSampleRate = "ONE_CSI_SENTRY_TRACES_SAMPLE_RATE"
	envSentryLogsEnabled      = "ONE_CSI_SENTRY_LOGS_ENABLED"
	envSentryDebug            = "ONE_CSI_SENTRY_DEBUG"
	envNodeID                 = "NODE_ID"

	defaultSampleRate       = 1.0
	defaultTracesSampleRate = 0.1
	defaultFlushTimeout     = 2 * time.Second
	testEventFlushTimeout   = 5 * time.Second
	redactedValue           = "[REDACTED]"
)

type envConfig struct {
	dsn              string
	environment      string
	cluster          string
	release          string
	nodeID           string
	sampleRate       float64
	tracesSampleRate float64
	logsEnabled      bool
	debug            bool
}

type runtimeState struct {
	enabled     bool
	logsEnabled bool
	component   string
	cluster     string
	nodeID      string
	environment string
	release     string
}

var (
	stateMu sync.RWMutex
	state   runtimeState
)

var (
	urlCredentialsPattern  = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)([^\s/@:]+):([^\s/@]+)@`)
	bareCredentialsPattern = regexp.MustCompile(`(^|[\s"'=,(])([^\s/:@"'=,(]+):([^\s/@"'=,)]+)@`)
	cephXKeyPattern        = regexp.MustCompile(`\bAQ[A-Za-z0-9+/]{34,}={0,2}\b`)
	jsonSecretPattern      = regexp.MustCompile(`(?i)"(one_auth|authorization|proxy-authorization|cookie|set-cookie|admin_?key|user_?key|api_?key|private_?key|ceph_?key|secret_?key|access_?key|auth_?key|key|secret|password|passwd|token|keyring)"(\s*:\s*)"([^"]*)"`)
	authHeaderPattern      = regexp.MustCompile(`(?i)\b(proxy-authorization|authorization)(\s*[:=]\s*)(?:"[^"]*"|'[^']*'|[^\r\n,;}\]]+)`)
	cookieHeaderPattern    = regexp.MustCompile(`(?i)\b(set-cookie|cookie)(\s*[:=]\s*)(?:"[^"]*"|'[^']*'|[^\r\n,}\]]+)`)
	bearerBasicPattern     = regexp.MustCompile(`(?i)\b(bearer|basic)\s+[A-Za-z0-9\-._~+/]+=*`)
	kvSecretPattern        = regexp.MustCompile(`(?i)\b(one_auth|admin_?key|user_?key|api_?key|private_?key|ceph_?key|secret_?key|access_?key|auth_?key|key|secret|password|passwd|token|keyring)(\s*[:=]\s*)(?:"([^"]*)"|'([^']*)'|([^\s,;}\]]+))`)
)

func loadEnvConfig(component, defaultRelease string) envConfig {
	dsn := strings.TrimSpace(os.Getenv(envSentryDSN))
	if dsn == "" {
		dsn = strings.TrimSpace(os.Getenv(envSentryDSNFallback))
	}

	release := strings.TrimSpace(os.Getenv(envSentryRelease))
	if release == "" {
		release = strings.TrimSpace(defaultRelease)
	}

	return envConfig{
		dsn:              dsn,
		environment:      strings.TrimSpace(os.Getenv(envSentryEnvironment)),
		cluster:          strings.TrimSpace(os.Getenv(envSentryCluster)),
		release:          release,
		nodeID:           strings.TrimSpace(os.Getenv(envNodeID)),
		sampleRate:       parseRateEnv(envSentrySampleRate, defaultSampleRate),
		tracesSampleRate: parseRateEnv(envSentryTracesSampleRate, defaultTracesSampleRate),
		logsEnabled:      parseBoolEnv(envSentryLogsEnabled, true),
		debug:            parseBoolEnv(envSentryDebug, false),
	}
}

func parseRateEnv(name string, fallback float64) float64 {
	raw, ok := os.LookupEnv(name)
	if !ok {
		return fallback
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fallback
	}
	parsed, err := strconv.ParseFloat(trimmed, 64)
	if err != nil || parsed < 0 || parsed > 1 {
		klog.Warningf("Invalid %s=%q; using default %v", name, trimmed, fallback)
		return fallback
	}
	return parsed
}

func parseBoolEnv(name string, fallback bool) bool {
	raw, ok := os.LookupEnv(name)
	if !ok {
		return fallback
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fallback
	}
	parsed, err := strconv.ParseBool(trimmed)
	if err != nil {
		klog.Warningf("Invalid %s=%q; using default %t", name, trimmed, fallback)
		return fallback
	}
	return parsed
}

// InitFromEnv initializes Sentry telemetry from ONE_CSI_SENTRY_* environment variables.
// When no DSN is configured, it leaves Sentry disabled and returns a no-op flush function.
func InitFromEnv(component, defaultRelease string) (func(), error) {
	cfg := loadEnvConfig(component, defaultRelease)
	comp := strings.TrimSpace(component)

	if cfg.dsn == "" {
		disableState()
		return func() {}, nil
	}

	opts := sentry.ClientOptions{
		Dsn:              cfg.dsn,
		Environment:      cfg.environment,
		Release:          cfg.release,
		SampleRate:       cfg.sampleRate,
		EnableTracing:    cfg.tracesSampleRate > 0,
		TracesSampleRate: cfg.tracesSampleRate,
		Debug:            cfg.debug,
		AttachStacktrace: true,
		BeforeSend:       beforeSendEvent,
		BeforeSendLog:    beforeSendLog,
	}

	if err := sentry.Init(opts); err != nil {
		disableState()
		return func() {}, err
	}

	stateMu.Lock()
	state = runtimeState{
		enabled:     true,
		logsEnabled: cfg.logsEnabled,
		component:   comp,
		cluster:     cfg.cluster,
		nodeID:      cfg.nodeID,
		environment: cfg.environment,
		release:     cfg.release,
	}
	stateMu.Unlock()

	sentry.ConfigureScope(func(scope *sentry.Scope) {
		setOrRemoveTag(scope, "component", comp)
		setOrRemoveTag(scope, "cluster", cfg.cluster)
		setOrRemoveTag(scope, "node_id", cfg.nodeID)
	})

	return func() {
		sentry.Flush(defaultFlushTimeout)
	}, nil
}

func disableState() {
	stateMu.Lock()
	state = runtimeState{}
	stateMu.Unlock()
	if hub := sentry.CurrentHub(); hub != nil {
		hub.BindClient(nil)
	}
}

func setOrRemoveTag(scope *sentry.Scope, key, value string) {
	if scope == nil {
		return
	}
	if value == "" {
		scope.RemoveTag(key)
		return
	}
	scope.SetTag(key, value)
}

func currentState() runtimeState {
	stateMu.RLock()
	defer stateMu.RUnlock()
	return state
}

// Enabled reports whether Sentry telemetry is initialized and active.
func Enabled() bool {
	return currentState().enabled
}

// CaptureGRPCError reports a failed gRPC call to Sentry with structured tags and fingerprint,
// suppressing expected transient or non-leader handoff statuses.
func CaptureGRPCError(ctx context.Context, fullMethod string, err error, tags map[string]string) {
	st := currentState()
	if !st.enabled || err == nil {
		return
	}
	method := strings.TrimSpace(fullMethod)
	if shouldDropGRPCError(err) || expectedCSIRetry(method, status.Convert(err)) {
		return
	}

	grpcCode := status.Convert(err).Code().String()
	reason := GRPCErrorReason(err)
	comp := strings.TrimSpace(tags["component"])
	if comp == "" {
		comp = st.component
	}
	if comp == "" {
		comp = "grpc"
	}
	if method == "" {
		method = "unknown"
	}

	hub := hubFromContext(ctx).Clone()
	hub.ConfigureScope(func(scope *sentry.Scope) {
		applyBaseTags(scope, st, comp)
		scope.SetTag("operation", method)
		scope.SetTag("grpc_method", method)
		scope.SetTag("grpc_code", grpcCode)
		applyExtraTags(scope, tags)
		scope.SetTag("error_reason", reason)
		scope.SetFingerprint([]string{comp, method, grpcCode, reason})
	})
	hub.CaptureException(err)
}

// CaptureError reports an operational error to Sentry with structured tags and deterministic fingerprinting.
func CaptureError(ctx context.Context, component, operation string, err error, tags map[string]string) {
	st := currentState()
	if !st.enabled || err == nil {
		return
	}
	if shouldDropGRPCError(err) {
		return
	}

	comp := strings.TrimSpace(component)
	if comp == "" {
		comp = st.component
	}
	if comp == "" {
		comp = "driver"
	}
	op := strings.TrimSpace(operation)
	if op == "" {
		op = "error"
	}

	grpcSt := status.Convert(err)
	errType := normalizedErrorType(err)
	if grpcSt.Code() != codes.OK && grpcSt.Code() != codes.Unknown {
		errType = grpcSt.Code().String()
	}

	hub := hubFromContext(ctx).Clone()
	hub.ConfigureScope(func(scope *sentry.Scope) {
		applyBaseTags(scope, st, comp)
		scope.SetTag("operation", op)
		if grpcSt.Code() != codes.OK && grpcSt.Code() != codes.Unknown {
			scope.SetTag("grpc_code", grpcSt.Code().String())
		}
		applyExtraTags(scope, tags)
		reason := GRPCErrorReason(err)
		scope.SetTag("error_reason", reason)
		fingerprint := []string{comp, op, errType}
		if reason != "unknown" {
			fingerprint = append(fingerprint, reason)
		}
		scope.SetFingerprint(fingerprint)
	})
	hub.CaptureException(err)
}

// RecoverPanic captures any active panic into Sentry when enabled, flushes, and re-panics.
func RecoverPanic(component string) {
	r := recover()
	if r == nil {
		return
	}

	st := currentState()
	if st.enabled {
		comp := strings.TrimSpace(component)
		if comp == "" {
			comp = st.component
		}
		if comp == "" {
			comp = "driver"
		}

		hub := sentry.CurrentHub().Clone()
		hub.ConfigureScope(func(scope *sentry.Scope) {
			applyBaseTags(scope, st, comp)
			scope.SetTag("operation", "panic")
			scope.SetFingerprint([]string{comp, "panic", normalizedPanicType(r)})
		})
		hub.RecoverWithContext(context.Background(), r)
		hub.Flush(defaultFlushTimeout)
	}

	panic(r)
}

// LogError emits a scrubbed structured error log via Sentry Logger when logs are enabled.
func LogError(ctx context.Context, component, message string, attrs map[string]string) {
	st := currentState()
	if !st.enabled || !st.logsEnabled {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	comp := strings.TrimSpace(component)
	if comp == "" {
		comp = st.component
	}

	entry := sentry.NewLogger(ctx).Error()
	if comp != "" {
		entry = entry.String("component", comp)
	}
	if st.cluster != "" {
		entry = entry.String("cluster", st.cluster)
	}
	if st.nodeID != "" {
		entry = entry.String("node_id", st.nodeID)
	}

	if len(attrs) > 0 {
		keys := make([]string, 0, len(attrs))
		for k := range attrs {
			if strings.TrimSpace(k) != "" {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		for _, k := range keys {
			if isSensitiveKey(k) {
				entry = entry.String(k, redactedValue)
			} else {
				entry = entry.String(k, ScrubString(attrs[k]))
			}
		}
	}

	entry.Emit(ScrubString(message))
}

// SendTestEvent emits a tagged verification event to Sentry and flushes it synchronously.
func SendTestEvent(ctx context.Context, component, cluster, message string) (string, error) {
	st := currentState()
	if !st.enabled {
		return "", errors.New("sentry telemetry is not enabled")
	}

	comp := strings.TrimSpace(component)
	if comp == "" {
		comp = st.component
	}
	if comp == "" {
		comp = "cli"
	}
	cl := strings.TrimSpace(cluster)
	if cl == "" {
		cl = st.cluster
	}
	msg := strings.TrimSpace(message)
	if msg == "" {
		msg = "opennebula-csi sentry verification event"
	}

	hub := hubFromContext(ctx).Clone()
	hub.ConfigureScope(func(scope *sentry.Scope) {
		scope.SetLevel(sentry.LevelInfo)
		applyBaseTags(scope, st, comp)
		if cl != "" {
			scope.SetTag("cluster", cl)
		}
		scope.SetTag("operation", "sentry-test")
		scope.SetTag("synthetic", "true")
		scope.SetFingerprint([]string{comp, "sentry-test", "verification"})
	})

	eventID := hub.CaptureMessage(msg)
	if eventID == nil || *eventID == "" {
		return "", errors.New("sentry did not return an event ID")
	}
	if !hub.Flush(testEventFlushTimeout) {
		return "", errors.New("timed out flushing sentry test event")
	}
	return string(*eventID), nil
}

func hubFromContext(ctx context.Context) *sentry.Hub {
	if ctx != nil {
		if hub := sentry.GetHubFromContext(ctx); hub != nil {
			return hub
		}
	}
	return sentry.CurrentHub()
}

func applyBaseTags(scope *sentry.Scope, st runtimeState, component string) {
	if component != "" {
		scope.SetTag("component", component)
	}
	if st.cluster != "" {
		scope.SetTag("cluster", st.cluster)
	}
	if st.nodeID != "" {
		scope.SetTag("node_id", st.nodeID)
	}
}

func applyExtraTags(scope *sentry.Scope, tags map[string]string) {
	if len(tags) == 0 {
		return
	}
	keys := make([]string, 0, len(tags))
	for k := range tags {
		if strings.TrimSpace(k) != "" {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	for _, k := range keys {
		scope.SetTag(k, tags[k])
	}
}

var missingPodMount = regexp.MustCompile(`^volume path /(?:[^/ ]+/)*pods/[^/ ]+/volumes/kubernetes\.io~csi/[^/ ]+/mount/? was not found$`)

const podReleaseWait = "a current Pod still references the volume on the detach node"

func expectedCSIRetry(method string, st *status.Status) bool {
	switch method {
	case "/csi.v1.Node/NodeGetVolumeStats":
		return st.Code() == codes.NotFound && missingPodMount.MatchString(st.Message())
	case "/csi.v1.Controller/ControllerUnpublishVolume":
		return st.Code() == codes.Unavailable && st.Message() == podReleaseWait
	}
	return false
}

// BoundaryError preserves the provider operation even when a client timeout
// reduces the underlying error to a bare context deadline.
type BoundaryError struct {
	Source, Operation, Stage string
	Cause                    error
	Transient                bool
}

func (e *BoundaryError) Error() string {
	return fmt.Sprintf("%s %s %s: %v", e.Source, e.Operation, e.Stage, e.Cause)
}
func (e *BoundaryError) Unwrap() error { return e.Cause }

// GRPCErrorReason is shared by logs and Sentry. Only bounded classifications
// may enter fingerprints, even when the status originates in another service.
func GRPCErrorReason(err error) string {
	if err == nil {
		return "unknown"
	}
	var boundary *BoundaryError
	if errors.As(err, &boundary) && boundary.Source == "opennebula" {
		if boundary.Transient || IsTransientTransport(boundary.Cause) {
			return "opennebula_transport_transient"
		}
		if boundary.Stage == "decode" {
			return "opennebula_inventory_invalid"
		}
		return "opennebula_rpc_error"
	}
	st := status.Convert(err)
	for _, detail := range st.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok && info.Domain == "csi.opennebula.io" {
			switch info.Reason {
			case "image_already_in_use", "size_prev", "resize_pending", "hotplug_busy", "vm_state",
				"disk_not_unique", "serial_mismatch", "capacity_unverified", "vm_info_error",
				"vm_identity", "disk_identity", "image_info_error", "image_identity", "image_ownership",
				"backend_unverified", "target_unverified", "census_mismatch",
				"hotplug_transfer_in_progress",
				"topology_label_missing",
				"cephfs_mount_stale",
				"cephfs_mount_io_error",
				"local_disk_stale",
				"sharedfs_unpublish_deadline",
				"sharedfs_cleanup_deadline",
				"ceph_retention_capacity_unverified",
				"ceph_retention_filesystem_resize_pending",
				"publish_pv_annotations_changed",
				"publish_placement_race",
				"publish_pv_read_error",
				"delete_volume_precondition",
				"delete_volume_provider_error",
				"delete_volume_cleanup_error",
				"etcd_request_timeout":
				return info.Reason
			}
		}
	}
	message := strings.ToLower(st.Message())
	if st.Code() == codes.ResourceExhausted && strings.Contains(message, "no configured datastores are compatible") {
		return "datastore_topology_mismatch"
	}
	if strings.Contains(message, "cannot confirm cephfs pv ownership from the live pv list") {
		return "sharedfs_pv_ownership_unverified"
	}
	if apierrors.IsTimeout(err) || apierrors.IsServerTimeout(err) || strings.Contains(message, "etcdserver: request timed out") {
		return "etcd_request_timeout"
	}
	if IsTransientTransport(err) {
		if strings.Contains(message, "request_http") || strings.Contains(message, "goca client error") || strings.Contains(message, "/rpc2") {
			return "opennebula_transport_transient"
		}
		return "kubernetes_api_transient"
	}
	switch st.Message() {
	case podReleaseWait:
		return "pod_release_wait"
	case "Publish PV or claim identity changed", "Publish claim identity is unverified":
		return "publish_identity_changed"
	case "publish completion requires capacity verification; retry the request":
		return "publish_capacity_unverified"
	case "unpublish completion is unverified while the volume is attached; retry the request":
		return "unpublish_completion_unverified"
	}
	if strings.Contains(st.Message(), "VM is busy in non-resize HOTPLUG state") {
		return "hotplug_busy"
	}
	return "unknown"
}

// IsTransientTransport also handles GOCA and gRPC errors that flatten the network cause into text.
func IsTransientTransport(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	var networkErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &networkErr) && networkErr.Timeout()) {
		return true
	}
	msg := strings.ToLower(err.Error())
	for _, fragment := range []string{
		"connection refused", "no route to host", "i/o timeout", "context deadline exceeded",
		"connection reset by peer", "network is unreachable", "temporary failure in name resolution", "connection timed out",
	} {
		if strings.Contains(msg, fragment) {
			return true
		}
	}
	return strings.Contains(msg, "request_http") && strings.Contains(msg, "timeout")
}

func shouldDropGRPCError(err error) bool {
	if err == nil {
		return true
	}
	if errors.Is(err, context.Canceled) {
		return true
	}
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	switch st.Code() {
	case codes.Aborted:
		message := strings.ToLower(strings.TrimSpace(st.Message()))
		return message == "busy" || message == "operation already in progress" ||
			message == "shared filesystem operation already in progress" ||
			message == "old attachment node is busy; retry publish" ||
			strings.HasPrefix(message, "local disk operation already in progress for volume ")
	case codes.Canceled:
		return true
	case codes.Unavailable:
		return strings.Contains(strings.ToLower(st.Message()), "not leader for lease")
	default:
		return false
	}
}

func normalizedErrorType(err error) string {
	if err == nil {
		return "none"
	}
	t := reflect.TypeOf(err)
	if t == nil {
		return "error"
	}
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if name := t.String(); name != "" {
		return name
	}
	return fmt.Sprintf("%T", err)
}

func normalizedPanicType(r any) string {
	if err, ok := r.(error); ok {
		return normalizedErrorType(err)
	}
	t := reflect.TypeOf(r)
	if t == nil {
		return "panic"
	}
	return t.String()
}

func beforeSendEvent(event *sentry.Event, hint *sentry.EventHint) *sentry.Event {
	if event == nil {
		return nil
	}
	if hint != nil && hint.OriginalException != nil {
		if shouldDropGRPCError(hint.OriginalException) || expectedCSIRetry(event.Tags["grpc_method"], status.Convert(hint.OriginalException)) {
			return nil
		}
	}
	if code, ok := event.Tags["grpc_code"]; ok {
		switch code {
		case codes.Canceled.String():
			return nil
		case codes.Unavailable.String():
			if eventContainsInsensitive(event, "not leader for lease") {
				return nil
			}
		}
	}
	scrubEvent(event)
	return event
}

func beforeSendLog(log *sentry.Log) *sentry.Log {
	if log == nil {
		return nil
	}
	if !currentState().logsEnabled {
		return nil
	}
	log.Body = ScrubString(log.Body)
	for k, v := range log.Attributes {
		if isSensitiveKey(k) {
			log.Attributes[k] = attribute.StringValue(redactedValue)
			continue
		}
		switch v.Type() {
		case attribute.STRING:
			log.Attributes[k] = attribute.StringValue(ScrubString(v.AsString()))
		case attribute.STRINGSLICE:
			orig := v.AsStringSlice()
			scrubbed := make([]string, len(orig))
			for i, item := range orig {
				scrubbed[i] = ScrubString(item)
			}
			log.Attributes[k] = attribute.StringSliceValue(scrubbed)
		}
	}
	return log
}

func eventContainsInsensitive(event *sentry.Event, needle string) bool {
	if strings.Contains(strings.ToLower(event.Message), needle) {
		return true
	}
	for _, ex := range event.Exception {
		if strings.Contains(strings.ToLower(ex.Value), needle) {
			return true
		}
	}
	return false
}

func scrubEvent(event *sentry.Event) {
	event.Message = ScrubString(event.Message)
	event.Transaction = ScrubString(event.Transaction)

	for i := range event.Exception {
		event.Exception[i].Value = ScrubString(event.Exception[i].Value)
		event.Exception[i].Type = ScrubString(event.Exception[i].Type)
	}

	for _, b := range event.Breadcrumbs {
		if b == nil {
			continue
		}
		b.Message = ScrubString(b.Message)
		scrubAnyMap(b.Data)
	}

	if event.Request != nil {
		event.Request.URL = ScrubString(event.Request.URL)
		event.Request.QueryString = ScrubString(event.Request.QueryString)
		if event.Request.Cookies != "" {
			event.Request.Cookies = redactedValue
		}
		event.Request.Data = ScrubString(event.Request.Data)
		scrubStringMap(event.Request.Headers)
		scrubStringMap(event.Request.Env)
	}

	scrubStringMap(event.Tags)

	for ctxKey, ctxVal := range event.Contexts {
		if isSensitiveKey(ctxKey) {
			event.Contexts[ctxKey] = sentry.Context{"value": redactedValue}
			continue
		}
		scrubAnyMap(ctxVal)
	}

	event.User.Email = ScrubString(event.User.Email)
	event.User.Username = ScrubString(event.User.Username)
	scrubStringMap(event.User.Data)
}

func scrubStringMap(m map[string]string) {
	for k, v := range m {
		if isSensitiveKey(k) {
			m[k] = redactedValue
		} else {
			m[k] = ScrubString(v)
		}
	}
}

func scrubAnyMap(m map[string]interface{}) {
	for k, v := range m {
		if isSensitiveKey(k) {
			m[k] = redactedValue
			continue
		}
		m[k] = scrubValue(v)
	}
}

func scrubValue(v interface{}) interface{} {
	switch val := v.(type) {
	case string:
		return ScrubString(val)
	case attribute.Value:
		switch val.Type() {
		case attribute.STRING:
			return attribute.StringValue(ScrubString(val.AsString()))
		case attribute.STRINGSLICE:
			orig := val.AsStringSlice()
			out := make([]string, len(orig))
			for i, item := range orig {
				out[i] = ScrubString(item)
			}
			return attribute.StringSliceValue(out)
		default:
			return val
		}
	case map[string]interface{}:
		scrubAnyMap(val)
		return val
	case map[string]string:
		scrubStringMap(val)
		return val
	case []interface{}:
		for i, item := range val {
			val[i] = scrubValue(item)
		}
		return val
	case []string:
		for i, item := range val {
			val[i] = ScrubString(item)
		}
		return val
	default:
		return v
	}
}

func isSensitiveKey(key string) bool {
	norm := strings.ToLower(strings.TrimSpace(key))
	if norm == "" {
		return false
	}
	if norm == "key" || norm == "cookies" || norm == "cookie" || norm == "set-cookie" {
		return true
	}
	for _, token := range []string{
		"one_auth",
		"authorization",
		"proxy-authorization",
		"secret",
		"password",
		"passwd",
		"token",
		"keyring",
		"adminkey",
		"admin_key",
		"userkey",
		"user_key",
		"ceph_key",
		"api_key",
		"apikey",
		"private_key",
		"credential",
		"dsn",
	} {
		if strings.Contains(norm, token) {
			return true
		}
	}
	return false
}

// ScrubString redacts credentials, tokens, cookies, CephX keys, and user:pass@ URLs from text.
func ScrubString(s string) string {
	if s == "" {
		return ""
	}
	out := urlCredentialsPattern.ReplaceAllString(s, "${1}"+redactedValue+"@")
	out = bareCredentialsPattern.ReplaceAllString(out, "${1}"+redactedValue+"@")
	out = jsonSecretPattern.ReplaceAllString(out, `"$1"$2"`+redactedValue+`"`)
	out = authHeaderPattern.ReplaceAllStringFunc(out, func(match string) string {
		parts := authHeaderPattern.FindStringSubmatch(match)
		if len(parts) < 3 {
			return redactedValue
		}
		return parts[1] + parts[2] + redactedValue
	})
	out = cookieHeaderPattern.ReplaceAllStringFunc(out, func(match string) string {
		parts := cookieHeaderPattern.FindStringSubmatch(match)
		if len(parts) < 3 {
			return redactedValue
		}
		return parts[1] + parts[2] + redactedValue
	})
	out = bearerBasicPattern.ReplaceAllString(out, "$1 "+redactedValue)
	out = kvSecretPattern.ReplaceAllStringFunc(out, func(match string) string {
		parts := kvSecretPattern.FindStringSubmatch(match)
		if len(parts) < 3 {
			return redactedValue
		}
		if strings.Contains(match[len(parts[1])+len(parts[2]):], `"`) && strings.HasPrefix(strings.TrimSpace(match[len(parts[1])+len(parts[2]):]), `"`) {
			return parts[1] + parts[2] + `"` + redactedValue + `"`
		}
		if strings.HasPrefix(strings.TrimSpace(match[len(parts[1])+len(parts[2]):]), `'`) {
			return parts[1] + parts[2] + `'` + redactedValue + `'`
		}
		return parts[1] + parts[2] + redactedValue
	})
	out = cephXKeyPattern.ReplaceAllString(out, redactedValue)
	return out
}
