package controller

import (
	"context"
	"errors"
	"fmt"
	"github.com/OpenNebula/one/src/oca/go/src/goca"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/telemetry"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	"github.com/prometheus/client_golang/prometheus"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/klog/v2"
	"math"
	"net/http"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	crlog "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	validationNamespace                                      = "kube-system"
	manualValidationMissingJobMessage                        = "validation held: previously started Job is missing"
	validationPVCPrefix                                      = inventoryv1alpha1.ValidationClaimNamePrefix
	validationJobPrefix                                      = "one-ds-validate-job-"
	benchmarkPVCPrefix                                       = inventoryv1alpha1.BenchmarkClaimNamePrefix
	benchmarkJobPrefix                                       = "one-ds-bench-job-"
	benchmarkFinalizer                                       = "storage-provider.opennebula.sparkaiur.io/benchmark-cleanup"
	benchmarkLabelComponent                                  = "app.kubernetes.io/component"
	benchmarkLabelRun                                        = "storage-provider.opennebula.sparkaiur.io/benchmark-run"
	benchmarkLabelDatastoreID                                = "storage-provider.opennebula.sparkaiur.io/datastore-id"
	benchmarkComponentValue                                  = "datastore-benchmark"
	defaultValidationActiveDeadlineSeconds int64             = 900
	eventReasonValidationTriggered                           = "ValidationTriggered"
	eventReasonValidationSucceeded                           = "ValidationSucceeded"
	eventReasonValidationFailed                              = "ValidationFailed"
	eventReasonProvisioningDisabled                          = "ProvisioningDisabled"
	eventReasonDiscoveryMismatch                             = "DiscoveryMismatch"
	eventReasonInventoryVMNotFound                           = "VMNotFound"
	eventReasonInventoryNodeNotFound                         = "NodeNotFound"
	annotationDatastoreID                                    = "storage-provider.opennebula.sparkaiur.io/datastore-id"
	annotationDatastoreName                                  = "storage-provider.opennebula.sparkaiur.io/datastore-name"
	validationClaimUIDAnnotation                             = "storage-provider.opennebula.sparkaiur.io/validation-claim-uid"
	validationCSIProvisioner                                 = "csi.opennebula.io"
	topologySystemDSLabel                                    = "topology.opennebula.sparkaiur.io/system-ds"
	nodeTopologyOwnerAnnotation                              = "storage-provider.opennebula.sparkaiur.io/managed-system-ds"
	hotplugStateConfigMapName                                = "opennebula-csi-hotplug-state"
	nodeDeviceStateConfigMapName                             = "opennebula-csi-node-device-state"
	hotplugDiagnosticsConfigMapName                          = "opennebula-csi-hotplug-diagnostics"
	sharedBackendAttr                                        = "SPARKAI_CSI_SHARE_BACKEND"
	defaultValidationImagePullPolicy       corev1.PullPolicy = corev1.PullIfNotPresent
	defaultSyncTickTimeout                                   = 60 * time.Second
)

type latestBenchmarkResult struct {
	RunName string
	Status  inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus
}

type Options struct {
	Namespace         string
	ValidationEnabled bool
	DefaultImage      string
}

type Syncer struct {
	client                       ctrlclient.Client
	apiReader                    ctrlclient.Reader
	scheme                       *runtime.Scheme
	kube                         kubernetes.Interface
	ctrl                         *goca.Controller
	orphanImages                 *prometheus.GaugeVec
	bridgeIdentities             opennebula.CephBridgeIdentities
	namespace                    string
	resyncDatastores             time.Duration
	resyncNodes                  time.Duration
	syncTimeout                  time.Duration
	nowFn                        func() time.Time
	validationEnabled            bool
	defaultValidationImage       string
	validationAllowedTypes       []string
	validationDefaultPolicy      string
	validationTopologyDisabled   bool
	validationTopologyUnverified bool
	hotplugDiagnosisConfig       opennebula.HotplugDiagnosisConfig
	syncDatastoresFn             func(context.Context) error
	syncNodesFn                  func(context.Context) error

	captureDatastoreError               func(context.Context, error)
	captureNodeErrorFn                  func(context.Context, error, map[string]string)
	nodeFailures                        *prometheus.CounterVec
	nodeTransientSince, nodeLastCapture time.Time
	healthMu                            sync.RWMutex
	previousDatastoreTransient          bool
	startedAt                           time.Time
	lastDatastoreSync                   time.Time
	lastNodeSync                        time.Time
}

func Run(ctx context.Context, cfg config.CSIPluginConfig, options Options) error {
	election, err := inventoryElectionDurations(cfg)
	if err != nil {
		return err
	}
	selectionConfig, err := cfg.WithControllerValidationSelection()
	if err != nil {
		return fmt.Errorf("load controller datastore settings for inventory validation: %w", err)
	}
	allowedTypes, _ := selectionConfig.GetStringSlice(config.AllowedDatastoreTypesVar)
	if len(allowedTypes) == 0 {
		allowedTypes = []string{"local"}
	}
	defaultPolicy, _ := selectionConfig.GetString(config.DatastorePolicyVar)
	topologyEnabled, topologyVerified := cfg.ControllerValidationTopology()
	rawIdentities, _ := cfg.GetString(config.CephBridgeIdentitiesVar)
	bridgeIdentities, err := opennebula.ParseCephBridgeIdentities(rawIdentities)
	if err != nil {
		return fmt.Errorf("%s: %w", config.CephBridgeIdentitiesVar, err)
	}
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return err
	}
	if err := storagev1.AddToScheme(scheme); err != nil {
		return err
	}
	if err := batchv1.AddToScheme(scheme); err != nil {
		return err
	}
	if err := inventoryv1alpha1.AddToScheme(scheme); err != nil {
		return err
	}

	restConfig, err := rest.InClusterConfig()
	if err != nil {
		return fmt.Errorf("failed to initialize in-cluster config for inventory controller: %w", err)
	}
	config.ApplyKubeAPIClientRateLimit(restConfig, cfg)

	metricsAddr, _ := cfg.GetString(config.MetricsEndpointVar)
	if metricsAddr == "" {
		metricsAddr = "0"
	}
	mgr, err := ctrl.NewManager(restConfig, ctrl.Options{
		Scheme:                 scheme,
		LeaderElection:         true,
		LeaseDuration:          &election.LeaseDuration,
		RenewDeadline:          &election.RenewDeadline,
		RetryPeriod:            &election.RetryPeriod,
		LeaderElectionID:       loadInventoryLeaderElectionID(cfg),
		HealthProbeBindAddress: ":8081",
		Metrics:                metricsserver.Options{BindAddress: metricsAddr},
	})
	if err != nil {
		return err
	}

	endpoint, ok := cfg.GetString(config.OpenNebulaRPCEndpointVar)
	if !ok {
		return fmt.Errorf("failed to get %s endpoint from config", config.OpenNebulaRPCEndpointVar)
	}
	credentials, ok := cfg.GetString(config.OpenNebulaCredentialsVar)
	if !ok {
		return fmt.Errorf("failed to get %s credentials from config", config.OpenNebulaCredentialsVar)
	}

	kube, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return err
	}

	providerClient := opennebula.NewClient(opennebula.OpenNebulaConfig{Endpoint: endpoint, Credentials: credentials})
	orphanImages, err := registerOrphanImageGauge()
	if err != nil {
		return err
	}
	defer metrics.Registry.Unregister(orphanImages)
	nodeFailures := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "opennebula_csi_inventory_node_sync_failures_total", Help: "Failed node inventory ticks by bounded reason."}, []string{"reason"})
	if err := metrics.Registry.Register(nodeFailures); err != nil {
		return err
	}
	defer metrics.Registry.Unregister(nodeFailures)
	syncer := &Syncer{
		client:                       mgr.GetClient(),
		orphanImages:                 orphanImages,
		nodeFailures:                 nodeFailures,
		bridgeIdentities:             bridgeIdentities,
		apiReader:                    mgr.GetAPIReader(),
		scheme:                       scheme,
		kube:                         kube,
		ctrl:                         goca.NewController(providerClient.Client),
		namespace:                    options.Namespace,
		resyncDatastores:             time.Duration(loadResync(cfg, config.InventoryControllerResyncDatastoresVar, 60)) * time.Second,
		resyncNodes:                  time.Duration(loadResync(cfg, config.InventoryControllerResyncNodesVar, 30)) * time.Second,
		validationEnabled:            options.ValidationEnabled,
		defaultValidationImage:       options.DefaultImage,
		validationAllowedTypes:       allowedTypes,
		validationDefaultPolicy:      defaultPolicy,
		validationTopologyDisabled:   !topologyEnabled,
		validationTopologyUnverified: !topologyVerified,
		hotplugDiagnosisConfig:       loadInventoryHotplugDiagnosisConfig(cfg),
	}

	if err := mgr.Add(syncer); err != nil {
		return err
	}
	if err := mgr.AddHealthzCheck("healthz", syncer.CheckHealthz); err != nil {
		return err
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		return err
	}

	return mgr.Start(ctx)
}

func (s *Syncer) NeedLeaderElection() bool {
	return true
}

func (s *Syncer) now() time.Time {
	if s != nil && s.nowFn != nil {
		return s.nowFn()
	}
	return time.Now()
}

func (s *Syncer) syncTickTimeout() time.Duration {
	if s != nil && s.syncTimeout > 0 {
		return s.syncTimeout
	}
	return defaultSyncTickTimeout
}

func (s *Syncer) markStarted() {
	if s == nil {
		return
	}
	s.healthMu.Lock()
	s.startedAt = s.now()
	s.healthMu.Unlock()
}

func (s *Syncer) recordDatastoreSyncSuccess() {
	if s == nil {
		return
	}
	s.healthMu.Lock()
	s.lastDatastoreSync = s.now()
	s.previousDatastoreTransient = false
	s.healthMu.Unlock()
}

func (s *Syncer) recordNodeSyncSuccess() {
	if s == nil {
		return
	}
	s.healthMu.Lock()
	s.lastNodeSync = s.now()
	s.healthMu.Unlock()
}

// CheckHealthz reports unhealthy once the sync loops have started and either
// datastore or node sync has failed to succeed within its freshness window.
func (s *Syncer) CheckHealthz(_ *http.Request) error {
	if s == nil {
		return nil
	}
	s.healthMu.RLock()
	startedAt := s.startedAt
	lastDS := s.lastDatastoreSync
	lastNode := s.lastNodeSync
	s.healthMu.RUnlock()

	if startedAt.IsZero() {
		return nil
	}
	now := s.now()
	dsInterval := s.resyncDatastores
	if dsInterval <= 0 {
		dsInterval = 60 * time.Second
	}
	nodeInterval := s.resyncNodes
	if nodeInterval <= 0 {
		nodeInterval = 30 * time.Second
	}
	timeout := s.syncTickTimeout()
	dsMaxStale := max(3*dsInterval, 2*timeout)
	nodeMaxStale := max(3*nodeInterval, 2*timeout)

	if lastDS.IsZero() {
		if age := now.Sub(startedAt); age > dsMaxStale {
			return fmt.Errorf("datastore inventory sync has not succeeded since startup (%s elapsed)", age.Round(time.Second))
		}
	} else if age := now.Sub(lastDS); age > dsMaxStale {
		return fmt.Errorf("datastore inventory sync is stale (%s since last success)", age.Round(time.Second))
	}

	if lastNode.IsZero() {
		if age := now.Sub(startedAt); age > nodeMaxStale {
			return fmt.Errorf("node inventory sync has not succeeded since startup (%s elapsed)", age.Round(time.Second))
		}
	} else if age := now.Sub(lastNode); age > nodeMaxStale {
		return fmt.Errorf("node inventory sync is stale (%s since last success)", age.Round(time.Second))
	}
	return nil
}

func (s *Syncer) Start(ctx context.Context) error {
	log := crlog.FromContext(ctx).WithName("inventory-sync")
	log.Info("starting inventory sync loops",
		"resyncDatastores", s.resyncDatastores.String(),
		"resyncNodes", s.resyncNodes.String(),
		"validationEnabled", s.validationEnabled,
	)
	s.markStarted()
	dsTicker := time.NewTicker(s.resyncDatastores)
	defer dsTicker.Stop()
	nodeTicker := time.NewTicker(s.resyncNodes)
	defer nodeTicker.Stop()

	_ = s.syncDatastoresOnce(ctx)
	_ = s.syncNodesOnce(ctx)

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-dsTicker.C:
			_ = s.syncDatastoresOnce(ctx)
		case <-nodeTicker.C:
			_ = s.syncNodesOnce(ctx)
		}
	}
}

func (s *Syncer) syncDatastoresOnce(ctx context.Context) error {
	tickCtx, cancel := context.WithTimeout(ctx, s.syncTickTimeout())
	defer cancel()
	var err error
	if s != nil && s.syncDatastoresFn != nil {
		err = s.syncDatastoresFn(tickCtx)
	} else {
		err = s.syncDatastores(tickCtx)
	}
	if err == nil {
		s.recordDatastoreSyncSuccess()
	} else {
		canceled := ctx.Err() != nil || errors.Is(err, context.Canceled)
		transient := !canceled && transientInventoryError(err)
		s.healthMu.Lock()
		first := transient && !s.previousDatastoreTransient
		s.previousDatastoreTransient = transient
		s.healthMu.Unlock()
		switch {
		case canceled:
			return err
		case first:
			klog.Warningf("Transient datastore inventory sync failure (%s), will retry on next tick", telemetry.GRPCErrorReason(err))
		default:
			ctrl.Log.Error(err, "datastore inventory sync failed")
			if s.captureDatastoreError != nil {
				s.captureDatastoreError(ctx, err)
			} else {
				telemetry.CaptureError(ctx, "inventory-controller", "sync_datastores", err, nil)
			}
		}
	}
	return err
}

func (s *Syncer) syncNodesOnce(ctx context.Context) error {
	tickCtx, cancel := context.WithTimeout(ctx, min(nodeTickTimeout, s.syncTickTimeout()))
	defer cancel()
	syncNodes := s.syncNodesFn
	if syncNodes == nil {
		syncNodes = s.syncNodes
	}
	err := syncNodes(tickCtx)
	if err == nil {
		err = tickCtx.Err()
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err == nil {
		s.recordNodeSyncSuccess()
	}
	s.observeNodeSync(ctx, err)
	return err
}

func (s *Syncer) reportNodeFailure(ctx context.Context, err error) {
	if s.nodeFailures != nil {
		s.nodeFailures.WithLabelValues(telemetry.GRPCErrorReason(err)).Inc()
	}
	s.captureNodeError(ctx, err)
}

func (s *Syncer) captureNodeError(ctx context.Context, err error) {
	ctrl.Log.Error(err, "Node inventory sync failed")
	var boundary *telemetry.BoundaryError
	var tags map[string]string
	if errors.As(err, &boundary) {
		tags = map[string]string{"rpc_method": boundary.Operation, "stage": boundary.Stage}
	}
	if s.captureNodeErrorFn != nil {
		s.captureNodeErrorFn(ctx, err, tags)
		return
	}
	telemetry.CaptureError(ctx, "inventory-controller", "sync_nodes", err, tags)
}

// Start serializes ticks. Aggregate per-node transient failures once per tick,
// keeping permanent failures out of the suppression window.
func (s *Syncer) observeNodeSync(ctx context.Context, err error) {
	var transient, permanent []error
	var split func(error)
	split = func(e error) {
		if e == nil {
			return
		}
		if joined, ok := e.(interface{ Unwrap() []error }); ok {
			for _, cause := range joined.Unwrap() {
				split(cause)
			}
			return
		}
		if errors.Is(e, context.Canceled) {
			return
		}
		if transientInventoryError(e) {
			transient = append(transient, e)
		} else {
			permanent = append(permanent, e)
		}
	}
	split(err)
	if len(permanent) > 0 {
		s.reportNodeFailure(ctx, errors.Join(permanent...))
	}
	now := s.now()
	if len(transient) == 0 {
		if !s.nodeTransientSince.IsZero() {
			if err == nil {
				ctrl.Log.Info("Node inventory recovered", "duration", now.Sub(s.nodeTransientSince))
			}
			s.nodeTransientSince, s.nodeLastCapture = time.Time{}, time.Time{}
		}
		return
	}
	failure := errors.Join(transient...)
	reason := telemetry.GRPCErrorReason(failure)
	if s.nodeFailures != nil {
		s.nodeFailures.WithLabelValues(reason).Inc()
	}
	if s.nodeTransientSince.IsZero() {
		s.nodeTransientSince = now
		klog.Warningf("Transient node inventory failure (%s), will retry on next tick", reason)
		return
	}
	if s.nodeLastCapture.IsZero() || now.Sub(s.nodeLastCapture) >= 15*time.Minute {
		s.nodeLastCapture = now
		s.captureNodeError(ctx, failure)
	}
}

func hasString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func removeString(values []string, target string) []string {
	filtered := values[:0]
	for _, value := range values {
		if value == target {
			continue
		}
		filtered = append(filtered, value)
	}
	return filtered
}

func int64Ptr(value int64) *int64 {
	return &value
}

func sortedKeys(values map[string]struct{}) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func stringPtr(value string) *string {
	return &value
}

func maxInt64(left, right int64) int64 {
	if left > right {
		return left
	}
	return right
}

func loadInventoryHotplugDiagnosisConfig(cfg config.CSIPluginConfig) opennebula.HotplugDiagnosisConfig {
	stuckAfter := loadResync(cfg, config.HotplugDiagnosticsStuckAfterSecondsVar, 300)
	progressWindow := loadResync(cfg, config.HotplugDiagnosticsProgressWindowSecondsVar, 60)
	return opennebula.HotplugDiagnosisConfig{
		StuckAfter:     time.Duration(stuckAfter) * time.Second,
		ProgressWindow: time.Duration(progressWindow) * time.Second,
	}
}

func loadInventoryLeaderElectionID(cfg config.CSIPluginConfig) string {
	value, ok := cfg.GetString(config.InventoryControllerLeaderElectionIDVar)
	if !ok || strings.TrimSpace(value) == "" {
		return "opennebula-csi-inventory-controller"
	}
	return strings.TrimSpace(value)
}

func inventoryElectionDurations(cfg config.CSIPluginConfig) (leaderelection.LeaderElectionConfig, error) {
	var election leaderelection.LeaderElectionConfig
	for _, setting := range []struct {
		key      string
		fallback int
		target   *time.Duration
	}{
		{"ONE_CSI_INVENTORY_LEADER_ELECTION_LEASE_DURATION_SECONDS", 45, &election.LeaseDuration},
		{"ONE_CSI_INVENTORY_LEADER_ELECTION_RENEW_DEADLINE_SECONDS", 30, &election.RenewDeadline},
		{"ONE_CSI_INVENTORY_LEADER_ELECTION_RETRY_PERIOD_SECONDS", 10, &election.RetryPeriod},
	} {
		seconds := int64(setting.fallback)
		if raw, ok := cfg.GetString(setting.key); ok {
			var err error
			seconds, err = strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
			if err != nil || seconds <= 0 || seconds > math.MaxInt64/int64(time.Second) {
				return election, fmt.Errorf("%s must be a positive integer duration in seconds", setting.key)
			}
		}
		*setting.target = time.Duration(seconds) * time.Second
	}
	if election.LeaseDuration <= election.RenewDeadline {
		return election, fmt.Errorf("inventory leader election: leaseDuration (%s) must exceed renewDeadline (%s)", election.LeaseDuration, election.RenewDeadline)
	}
	if float64(election.RenewDeadline) <= leaderelection.JitterFactor*float64(election.RetryPeriod) {
		return election, fmt.Errorf("inventory leader election: renewDeadline (%s) must exceed %g times retryPeriod (%s)", election.RenewDeadline, leaderelection.JitterFactor, election.RetryPeriod)
	}
	return election, nil
}

func loadResync(cfg config.CSIPluginConfig, key string, fallback int) int {
	value, ok := cfg.GetInt(key)
	if !ok || value <= 0 {
		return fallback
	}
	return value
}
