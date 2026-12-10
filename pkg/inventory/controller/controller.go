package controller

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/OpenNebula/one/src/oca/go/src/goca"
	"github.com/OpenNebula/one/src/oca/go/src/goca/parameters"
	datastoreSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/datastore"
	hostSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/host"
	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/shared"
	vmSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/vm"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	inventorycache "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/cache"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	crlog "sigs.k8s.io/controller-runtime/pkg/log"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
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

	healthMu          sync.RWMutex
	startedAt         time.Time
	lastDatastoreSync time.Time
	lastNodeSync      time.Time
}

func Run(ctx context.Context, cfg config.CSIPluginConfig, options Options) error {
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

	metricsAddr := "0"
	mgr, err := ctrl.NewManager(restConfig, ctrl.Options{
		Scheme:                 scheme,
		LeaderElection:         true,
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
	syncer := &Syncer{
		client:                       mgr.GetClient(),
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

	if err := s.syncDatastoresOnce(ctx); err != nil {
		ctrl.Log.Error(err, "initial datastore inventory sync failed")
	}
	if err := s.syncNodesOnce(ctx); err != nil {
		ctrl.Log.Error(err, "initial node inventory sync failed")
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-dsTicker.C:
			if err := s.syncDatastoresOnce(ctx); err != nil {
				ctrl.Log.Error(err, "datastore inventory sync failed")
			}
		case <-nodeTicker.C:
			if err := s.syncNodesOnce(ctx); err != nil {
				ctrl.Log.Error(err, "node inventory sync failed")
			}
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
	}
	return err
}

func (s *Syncer) syncNodesOnce(ctx context.Context) error {
	tickCtx, cancel := context.WithTimeout(ctx, s.syncTickTimeout())
	defer cancel()
	var err error
	if s != nil && s.syncNodesFn != nil {
		err = s.syncNodesFn(tickCtx)
	} else {
		err = s.syncNodes(tickCtx)
	}
	if err == nil {
		s.recordNodeSyncSuccess()
	}
	return err
}

func (s *Syncer) syncDatastores(ctx context.Context) error {
	log := crlog.FromContext(ctx).WithName("inventory-datastores")
	inventory, err := opennebula.ReadDatastoreInventory(ctx, s.ctrl)
	if err != nil {
		return err
	}
	pvs, err := s.kube.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	pvcs, err := s.kube.CoreV1().PersistentVolumeClaims("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	scs, err := s.kube.StorageV1().StorageClasses().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	vas, err := s.kube.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}

	pvcByNSName := make(map[string]corev1.PersistentVolumeClaim, len(pvcs.Items))
	for _, pvc := range pvcs.Items {
		pvcByNSName[pvc.Namespace+"/"+pvc.Name] = pvc
	}
	usageIndex := buildDatastoreUsageIndex(pvs.Items, pvcByNSName, scs.Items, vas.Items)

	var dsList inventoryv1alpha1.OpenNebulaDatastoreList
	if err := s.apiReader.List(ctx, &dsList); err != nil {
		return err
	}
	var syncErr error
	anyDSMutated := false
	discoveredIDs := make(map[int]datastoreSchema.Datastore, len(inventory.Datastores))
	for _, ds := range inventory.Datastores {
		discoveredIDs[ds.ID] = ds
		mutated, ensureErr := s.ensureDatastoreObject(ctx, ds, dsList.Items)
		if ensureErr != nil {
			log.Error(ensureErr, "failed ensuring datastore inventory object", "datastoreID", ds.ID, "datastoreName", ds.Name)
			syncErr = errors.Join(syncErr, ensureErr)
			continue
		}
		if mutated {
			anyDSMutated = true
		}
	}
	latestBenchmarks, benchErr := s.reconcileBenchmarkRunsAndSummarize(ctx, discoveredIDs, scs.Items)
	if benchErr != nil {
		log.Error(benchErr, "failed loading datastore benchmark runs")
		syncErr = errors.Join(syncErr, benchErr)
	}

	if anyDSMutated {
		if err := s.apiReader.List(ctx, &dsList); err != nil {
			return errors.Join(syncErr, err)
		}
	}
	log.Info("reconciling datastore inventory", "discoveredCount", len(inventory.Datastores), "objectCount", len(dsList.Items))

	hostPool := cachedHostPool{ctrl: s.ctrl}
	for _, item := range dsList.Items {
		specID := item.Spec.Discovery.OpenNebulaDatastoreID
		datastoreID, known := inventorycache.DatastoreRecordID(&item)
		if specID != nil {
			datastoreID, known = *specID, true
		}
		authoritative := true
		if specID == nil || !inventory.UnscopedIdentity {
			authoritative = false
			if known {
				record, found, err := inventorycache.ResolveDatastoreRecord(dsList.Items, datastoreID)
				authoritative = err == nil && found && record.Name == item.Name
			}
		}
		if !authoritative || specID == nil {
			status := item.DeepCopy()
			if authoritative {
				status.Status.OpenNebula.CompatibleSystemDatastores = inventory.Topology[datastoreID]
				status.Status.Usage.BoundClaims = nil
			}
			status.Status.ValidationEligible = false
			status.Status.Phase = inventoryv1alpha1.DatastorePhaseUnavailable
			for _, conditionType := range []string{"ProvisioningEnabled", "ProvisioningFeasible"} {
				meta.SetStatusCondition(&status.Status.Conditions, newCondition(conditionType, metav1.ConditionFalse,
					"ProvisioningBlocked", "Explicit datastore inventory authority is missing or ambiguous"))
			}
			if !apiequality.Semantic.DeepEqual(item.Status, status.Status) {
				if err := s.client.Status().Patch(ctx, status, ctrlclient.MergeFromWithOptions(&item, ctrlclient.MergeFromWithOptimisticLock{})); err != nil {
					log.Error(err, "failed to patch unauthoritative datastore status", "datastoreObject", item.Name)
					syncErr = errors.Join(syncErr, err)
					continue
				}
			}
			continue
		}
		ds, ok := discoveredIDs[datastoreID]
		base := item.DeepCopy()
		status := item.DeepCopy()
		if !ok {
			status.Status = inventoryv1alpha1.OpenNebulaDatastoreStatus{
				ObservedGeneration:    item.Generation,
				Phase:                 inventoryv1alpha1.DatastorePhaseUnavailable,
				Health:                inventoryv1alpha1.DatastoreHealthNotFound,
				ID:                    specID,
				Name:                  datastoreDisplayName(item, item.Status.OpenNebula),
				Backend:               item.Spec.Discovery.ExpectedBackend,
				CapacityDisplay:       unknownCapacityDisplay,
				StorageClassesDisplay: "-",
				MetricsDisplay:        validationMetricsDisplay(item.Status),
				LastValidationSummary: item.Status.LastValidationSummary,
				LastValidationAge:     validationAgeDisplay(item.Status.Validation),
				Validation:            item.Status.Validation,
				Conditions: []metav1.Condition{
					newCondition("Discovered", metav1.ConditionFalse, "DatastoreMissing", "Datastore was not found in OpenNebula"),
				},
			}
			if inventory.UnscopedIdentity || inventory.Unverified[datastoreID] {
				status.Status.Health = inventoryv1alpha1.DatastoreHealthLookupFailed
				status.Status.ID = item.Status.ID
				status.Status.OpenNebula = item.Status.OpenNebula
				status.Status.OpenNebula.CompatibleSystemDatastores = nil
				status.Status.Conditions = []metav1.Condition{
					newCondition("Discovered", metav1.ConditionFalse, "DatastoreUnverified", "OpenNebula datastore evidence is unverified"),
				}
			}
			refreshValidationDisplay(&status.Status)
			if isValidationMissingJobHeld(status.Status.Validation) {
				meta.SetStatusCondition(&status.Status.Conditions, datastoreValidationCondition(&item, status.Status.Backend, status.Status.Validation))
			}
			carryConditionTransitions(item.Status.Conditions, status.Status.Conditions)
			if apiequality.Semantic.DeepEqual(item.Status, status.Status) {
				continue
			}
			log.Info("patching datastore status",
				"datastoreObject", item.Name,
				"datastoreID", datastoreID,
				"phase", status.Status.Phase,
				"health", status.Status.Health,
			)
			if err := s.client.Status().Patch(ctx, status, ctrlclient.MergeFromWithOptions(base, ctrlclient.MergeFromWithOptimisticLock{})); err != nil {
				log.Error(err, "failed to patch datastore status", "datastoreObject", item.Name, "datastoreID", datastoreID)
				syncErr = errors.Join(syncErr, err)
				continue
			}
			log.Info("patched datastore status",
				"datastoreObject", item.Name,
				"datastoreID", datastoreID,
				"phase", status.Status.Phase,
				"name", status.Status.Name,
				"backend", status.Status.Backend,
				"capacityDisplay", status.Status.CapacityDisplay,
			)
			continue
		}
		normalized := normalizeDatastore(ds, inventory.Topology[ds.ID])
		status.Status = s.buildDatastoreStatusWithIndex(item, ds, normalized, usageIndex, latestBenchmarks[ds.ID])
		nextStatus := &status.Status
		candidate, strictlyProvisionable := inventory.Provisioning[ds.ID]
		feasibility := meta.FindStatusCondition(nextStatus.Conditions, "ProvisioningFeasible")
		if !isSystemDatastore(normalized) {
			if !strictlyProvisionable && feasibility != nil && feasibility.Status == metav1.ConditionTrue {
				feasibility.Status = metav1.ConditionFalse
				feasibility.Reason = "ProviderDatastoreIneligible"
				feasibility.Message = "Datastore does not meet OpenNebula CSI provisioning requirements"
			}
			if normalized.Enabled && item.ProvisioningEnabled() && item.Spec.Discovery.Allowed {
				prerequisite := normalized
				if strictlyProvisionable {
					prerequisite = candidate
				}
				if reason, prereqErr := s.checkDatastoreProvisioningPrerequisites(ctx, prerequisite, &hostPool); prereqErr != nil {
					nextStatus.Health = inventoryv1alpha1.DatastoreHealthLookupFailed
					nextStatus.Phase = inventoryv1alpha1.DatastorePhaseUnavailable
					if feasibility != nil {
						feasibility.Status = metav1.ConditionFalse
						feasibility.Reason = reason
						feasibility.Message = prereqErr.Error()
					}
				} else if strictlyProvisionable && inventorycache.CheckValidationDatastoreRecord(status, datastoreID) == nil {
					nextStatus.ValidationEligible = s.validationEligible(item, candidate)
				}
			}
		}
		carryConditionTransitions(item.Status.Conditions, nextStatus.Conditions)
		if !apiequality.Semantic.DeepEqual(item.Status, *nextStatus) {
			log.Info("patching datastore status",
				"datastoreObject", item.Name,
				"datastoreID", datastoreID,
				"phase", nextStatus.Phase,
				"health", nextStatus.Health,
			)
			if err := s.client.Status().Patch(ctx, status, ctrlclient.MergeFromWithOptions(base, ctrlclient.MergeFromWithOptimisticLock{})); err != nil {
				log.Error(err, "failed to patch datastore status", "datastoreObject", item.Name, "datastoreID", datastoreID)
				syncErr = errors.Join(syncErr, err)
				continue
			}
			log.Info("patched datastore status",
				"datastoreObject", item.Name,
				"datastoreID", datastoreID,
				"phase", nextStatus.Phase,
				"name", nextStatus.Name,
				"backend", nextStatus.Backend,
				"capacityDisplay", nextStatus.CapacityDisplay,
			)
		}
		if s.validationEnabled {
			if err := s.reconcileValidation(ctx, status); err != nil {
				ctrl.Log.Error(err, "failed reconciling datastore validation", "datastore", status.Name)
			}
		}
	}
	return syncErr
}

func (s *Syncer) syncNodes(ctx context.Context) error {
	log := crlog.FromContext(ctx).WithName("inventory-nodes")
	nodes, err := s.kube.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	vas, err := s.kube.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	pvs, err := s.kube.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}

	pvByName := make(map[string]corev1.PersistentVolume, len(pvs.Items))
	for _, pv := range pvs.Items {
		pvByName[pv.Name] = pv
	}
	vasByNode := make(map[string][]storagev1.VolumeAttachment, len(nodes.Items))
	for _, va := range vas.Items {
		if va.Spec.NodeName != "" {
			vasByNode[va.Spec.NodeName] = append(vasByNode[va.Spec.NodeName], va)
		}
	}

	var syncErr error
	for _, node := range nodes.Items {
		if err := s.ensureNodeObject(ctx, node); err != nil {
			log.Error(err, "failed ensuring node inventory object", "node", node.Name)
			syncErr = errors.Join(syncErr, err)
			continue
		}
	}

	var nodeList inventoryv1alpha1.OpenNebulaNodeList
	if err := s.client.List(ctx, &nodeList); err != nil {
		return errors.Join(syncErr, err)
	}
	log.Info("reconciling node inventory", "kubernetesNodeCount", len(nodes.Items), "objectCount", len(nodeList.Items))

	systemDatastore, err := opennebula.ReadSystemDatastoreResolver(ctx, s.ctrl)
	if err != nil {
		log.Error(err, "failed to list OpenNebula datastores for node inventory")
	}
	hotplugStates, err := s.loadHotplugStateMap(ctx)
	if err != nil {
		log.Error(err, "failed to load hotplug cooldown state")
	}
	hotplugObservations, err := s.loadHotplugObservationMap(ctx)
	if err != nil {
		log.Error(err, "failed to load hotplug diagnostics observations")
	}

	nodeByName := make(map[string]corev1.Node, len(nodes.Items))
	for _, node := range nodes.Items {
		nodeByName[node.Name] = node
	}

	vmResolver := &vmPoolResolver{ctrl: s.ctrl}
	pendingObservations := make(map[string]opennebula.HotplugObservation)
	for _, item := range nodeList.Items {
		base := item.DeepCopy()
		status := item.DeepCopy()
		node, ok := nodeByName[item.Name]
		if !ok {
			status.Status = inventoryv1alpha1.OpenNebulaNodeStatus{
				ObservedGeneration: item.Generation,
				Phase:              inventoryv1alpha1.NodePhaseNotFound,
				DisplayState:       "NodeMissing",
				Conditions: []metav1.Condition{
					newCondition("KubernetesNodeFound", metav1.ConditionFalse, "NodeMissing", "Kubernetes node was not found"),
				},
			}
			carryConditionTransitions(item.Status.Conditions, status.Status.Conditions)
			if apiequality.Semantic.DeepEqual(item.Status, status.Status) {
				continue
			}
			if err := s.client.Status().Patch(ctx, status, ctrlclient.MergeFrom(base)); err != nil {
				log.Error(err, "failed to patch missing node status", "node", item.Name)
				syncErr = errors.Join(syncErr, err)
				continue
			}
			continue
		}
		nextStatus, observation := s.buildNodeStatusWithResolver(ctx, item, node, vasByNode[node.Name], pvByName, systemDatastore, hotplugStates, hotplugObservations, vmResolver)
		if observation != nil {
			if prev, exists := hotplugObservations[observation.Node]; !exists || prev != *observation {
				pendingObservations[observation.Node] = *observation
			}
		}
		systemDSID := nextStatus.OpenNebula.SystemDatastoreID
		topologyNode, err := s.syncNodeTopologyLabel(ctx, node, systemDSID)
		if err != nil {
			log.Error(err, "failed to sync node topology label", "node", node.Name)
			nextStatus.OpenNebula.SystemDatastoreID = nil
			nextStatus.OpenNebula.SystemDatastoreName = ""
			nextStatus.SystemDatastoreDisplay = ""
		}
		labels := topologyNode.Labels
		terminating := !topologyNode.DeletionTimestamp.IsZero()
		conflictKey := inventoryv1alpha1.NodeSystemDatastoreConflictLabel
		for _, key := range []string{topologySystemDSLabel, conflictKey} {
			if value, present := labels[key]; present {
				nextStatus.Kubernetes.Labels[key] = value
			} else {
				delete(nextStatus.Kubernetes.Labels, key)
			}
		}
		label := labels[topologySystemDSLabel]
		_, conflict := labels[conflictKey]
		if _, valid := opennebula.ParseSystemDatastoreTopologyID(label); err == nil && !terminating && !conflict && valid {
			nextStatus.Storage.TopologySystemDatastore = label
		}
		condition := newCondition("TopologyResolved", boolCondition(nextStatus.Storage.TopologySystemDatastore != ""),
			"TopologyEvaluated", "Topology label evaluated")
		if terminating {
			condition.Reason = "NodeTerminating"
			condition.Message = "Kubernetes Node is terminating"
		} else if conflict && err == nil && systemDSID != nil && label != strconv.Itoa(*systemDSID) {
			condition.Reason = "ProviderTopologyConflict"
			condition.Message = "Node label conflicts with verified OpenNebula system datastore"
		} else if conflict {
			condition.Reason = "TopologyConflictRetained"
			condition.Message = "Node topology conflict label remains present"
		}
		nextStatus.Conditions = append(nextStatus.Conditions, condition)
		carryConditionTransitions(item.Status.Conditions, nextStatus.Conditions)
		status.Status = nextStatus
		if apiequality.Semantic.DeepEqual(item.Status, nextStatus) {
			continue
		}
		if err := s.client.Status().Patch(ctx, status, ctrlclient.MergeFrom(base)); err != nil {
			log.Error(err, "failed to patch node status", "node", item.Name)
			syncErr = errors.Join(syncErr, err)
			continue
		}
	}

	if len(pendingObservations) > 0 {
		if err := s.persistHotplugObservations(ctx, pendingObservations); err != nil {
			log.Error(err, "failed to persist hotplug diagnostics observations")
			syncErr = errors.Join(syncErr, err)
		}
	}

	return syncErr
}

func (s *Syncer) ensureDatastoreObject(ctx context.Context, ds datastoreSchema.Datastore, records []inventoryv1alpha1.OpenNebulaDatastore) (bool, error) {
	name := datastoreObjectName(ds.ID)
	current, found, err := inventorycache.ResolveDatastoreRecord(records, ds.ID)
	if err != nil {
		return false, nil
	}
	if found {
		if current.Name == name && current.Spec.Discovery.OpenNebulaDatastoreID != nil {
			desiredBackend := normalizeDatastoreBackend(ds)
			if current.Spec.Discovery.ExpectedBackend != desiredBackend {
				updated := current.DeepCopy()
				updated.Spec.Discovery.ExpectedBackend = desiredBackend
				if err := s.client.Update(ctx, updated); err != nil {
					return false, err
				}
				return true, nil
			}
		}
		return false, nil
	}
	obj := &inventoryv1alpha1.OpenNebulaDatastore{
		TypeMeta: metav1.TypeMeta{
			APIVersion: inventoryv1alpha1.SchemeGroupVersion.String(),
			Kind:       "OpenNebulaDatastore",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
		},
		Spec: inventoryv1alpha1.OpenNebulaDatastoreSpec{
			DisplayName: ds.Name,
			Enabled:     true,
			Validation: inventoryv1alpha1.OpenNebulaDatastoreValidationSpec{
				Mode: inventoryv1alpha1.DatastoreValidationModeDisabled,
			},
			Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{
				OpenNebulaDatastoreID: ptr.To(ds.ID),
				ExpectedBackend:       normalizeDatastoreBackend(ds),
				Allowed:               true,
			},
		},
	}
	if err := s.client.Create(ctx, obj); err != nil {
		return false, err
	}
	return true, nil
}

func (s *Syncer) ensureNodeObject(ctx context.Context, node corev1.Node) error {
	current := &inventoryv1alpha1.OpenNebulaNode{}
	err := s.client.Get(ctx, types.NamespacedName{Name: node.Name}, current)
	if err == nil {
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return err
	}
	obj := &inventoryv1alpha1.OpenNebulaNode{
		TypeMeta: metav1.TypeMeta{
			APIVersion: inventoryv1alpha1.SchemeGroupVersion.String(),
			Kind:       "OpenNebulaNode",
		},
		ObjectMeta: metav1.ObjectMeta{Name: node.Name},
		Spec: inventoryv1alpha1.OpenNebulaNodeSpec{
			OpenNebulaVMName: node.Name,
			Enabled:          true,
		},
	}
	return s.client.Create(ctx, obj)
}

type cachedHostPool struct {
	ctrl   *goca.Controller
	loaded bool
	hosts  []hostSchema.Host
	err    error
}

func (c *cachedHostPool) get(ctx context.Context) ([]hostSchema.Host, error) {
	if c.loaded {
		return c.hosts, c.err
	}
	c.loaded = true
	if c.ctrl == nil {
		c.err = fmt.Errorf("ceph bridge provider observation unavailable")
		return nil, c.err
	}
	pool, err := c.ctrl.Hosts().InfoContext(ctx)
	if err != nil {
		c.err = fmt.Errorf("ceph bridge availability unknown: %w", err)
		return nil, c.err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		c.err = ctxErr
		return nil, c.err
	}
	c.hosts = pool.Hosts
	return c.hosts, nil
}

func (s *Syncer) checkDatastoreProvisioningPrerequisites(ctx context.Context, ds opennebula.Datastore, hostPool *cachedHostPool) (string, error) {
	if err := ctx.Err(); err != nil {
		return "ProviderPrerequisiteUnknown", err
	}
	if !ds.Enabled {
		return "ProviderDisabled", fmt.Errorf("datastore %d is disabled in OpenNebula", ds.ID)
	}
	if !ds.RequiresCephBridge() {
		return "", nil
	}
	if ds.Ceph == nil {
		return "ProviderPrerequisiteFailed", fmt.Errorf("datastore %d has no Ceph bridge configuration", ds.ID)
	}
	hosts, err := hostPool.get(ctx)
	if err != nil {
		return "ProviderPrerequisiteUnknown", err
	}
	if err := opennebula.CephBridgeFeasible(ds, hosts, s.bridgeIdentities); err != nil {
		return "ProviderPrerequisiteFailed", err
	}
	return "", nil
}

type datastoreUsageIndex struct {
	attachedPVs    map[string]struct{}
	pvsByDatastore map[int][]corev1.PersistentVolume
	pvcByNSName    map[string]corev1.PersistentVolumeClaim
	scsByDatastore map[int][]storagev1.StorageClass
}

func buildDatastoreUsageIndex(pvs []corev1.PersistentVolume, pvcByNSName map[string]corev1.PersistentVolumeClaim, scs []storagev1.StorageClass, vas []storagev1.VolumeAttachment) datastoreUsageIndex {
	attachedPVs := make(map[string]struct{}, len(vas))
	for _, va := range vas {
		if va.Spec.Source.PersistentVolumeName != nil {
			attachedPVs[*va.Spec.Source.PersistentVolumeName] = struct{}{}
		}
	}
	pvsByDatastore := make(map[int][]corev1.PersistentVolume)
	for _, pv := range pvs {
		if pvDatastoreID, ok := datastoreIDFromPV(pv); ok {
			pvsByDatastore[pvDatastoreID] = append(pvsByDatastore[pvDatastoreID], pv)
		}
	}
	scsByDatastore := make(map[int][]storagev1.StorageClass)
	for _, sc := range scs {
		for _, id := range storageClassDatastoreIDs(sc) {
			scsByDatastore[id] = append(scsByDatastore[id], sc)
		}
	}
	return datastoreUsageIndex{
		attachedPVs:    attachedPVs,
		pvsByDatastore: pvsByDatastore,
		pvcByNSName:    pvcByNSName,
		scsByDatastore: scsByDatastore,
	}
}

func (s *Syncer) buildDatastoreStatus(item inventoryv1alpha1.OpenNebulaDatastore, ds datastoreSchema.Datastore, normalized opennebula.Datastore, pvs []corev1.PersistentVolume, pvcByNSName map[string]corev1.PersistentVolumeClaim, scs []storagev1.StorageClass, vas []storagev1.VolumeAttachment, benchmark *latestBenchmarkResult) inventoryv1alpha1.OpenNebulaDatastoreStatus {
	index := buildDatastoreUsageIndex(pvs, pvcByNSName, scs, vas)
	return s.buildDatastoreStatusWithIndex(item, ds, normalized, index, benchmark)
}

func (s *Syncer) buildDatastoreStatusWithIndex(item inventoryv1alpha1.OpenNebulaDatastore, ds datastoreSchema.Datastore, normalized opennebula.Datastore, index datastoreUsageIndex, benchmark *latestBenchmarkResult) inventoryv1alpha1.OpenNebulaDatastoreStatus {
	crdType := datastoreCRDType(normalized)
	crdBackend := normalizeDatastoreBackend(ds)
	if crdBackend == "local" && datastoreCRDBackend(normalized) != "local" {
		crdBackend = datastoreCRDBackend(normalized)
	}
	status := inventoryv1alpha1.OpenNebulaDatastoreStatus{
		ObservedGeneration: item.Generation,
		ID:                 ptr.To(normalized.ID),
		Name:               datastoreDisplayName(item, inventoryv1alpha1.OpenNebulaDatastoreOpenNebulaStatus{ID: ptr.To(normalized.ID), Name: normalized.Name, Type: crdType}),
		Type:               crdType,
		Backend:            crdBackend,
		OpenNebula: inventoryv1alpha1.OpenNebulaDatastoreOpenNebulaStatus{
			ID:                         ptr.To(normalized.ID),
			Name:                       normalized.Name,
			State:                      datastoreStateString(ds),
			DSMad:                      normalized.DSMad,
			TMMad:                      normalized.TMMad,
			Type:                       crdType,
			CompatibleSystemDatastores: append([]int(nil), normalized.CompatibleSystemDatastores...),
		},
		Capacity: inventoryv1alpha1.OpenNebulaDatastoreCapacityStatus{
			TotalBytes:      normalized.TotalBytes,
			FreeBytes:       normalized.FreeBytes,
			UsedBytesApprox: maxInt64(normalized.TotalBytes-normalized.FreeBytes, 0),
		},
	}

	storageClasses := make(map[string]struct{})
	for _, pv := range index.pvsByDatastore[normalized.ID] {
		status.Usage.PersistentVolumeCount++
		if quantity, ok := pv.Spec.Capacity[corev1.ResourceStorage]; ok {
			status.Capacity.ProvisionedPVBytes += quantity.Value()
		}
		if _, ok := index.attachedPVs[pv.Name]; ok {
			status.Usage.AttachedVolumeCount++
		}
		if pv.Spec.StorageClassName != "" {
			storageClasses[pv.Spec.StorageClassName] = struct{}{}
		}
		if pv.Spec.ClaimRef != nil {
			status.Usage.BoundPVCCount++
			status.Usage.BoundClaims = append(status.Usage.BoundClaims, inventoryv1alpha1.ObjectRefSummary{
				Namespace: pv.Spec.ClaimRef.Namespace,
				Name:      pv.Spec.ClaimRef.Name,
				UID:       string(pv.Spec.ClaimRef.UID),
			})
			if pvc, ok := index.pvcByNSName[pv.Spec.ClaimRef.Namespace+"/"+pv.Spec.ClaimRef.Name]; ok {
				if quantity, ok := pvc.Spec.Resources.Requests[corev1.ResourceStorage]; ok {
					status.Capacity.RequestedPVCBytes += quantity.Value()
				}
			}
		}
	}
	matchedSCs := index.scsByDatastore[normalized.ID]
	referencedByStorageClass := len(matchedSCs) > 0
	for _, sc := range matchedSCs {
		storageClasses[sc.Name] = struct{}{}
	}
	status.Usage.StorageClasses = sortedKeys(storageClasses)
	status.ReferencedByStorageClass = referencedByStorageClass
	status.ReferenceCount = int32(len(status.Usage.StorageClasses))
	status.Validation = item.Status.Validation
	status.StorageClassesDisplay = storageClassesDisplay(status.Usage.StorageClasses)
	status.CapacityDisplay = formatCapacityDisplay(status.Capacity.FreeBytes, status.Capacity.TotalBytes)
	status.LastValidationSummary = item.Status.LastValidationSummary
	status.MetricsDisplay = validationMetricsDisplay(status)
	if benchmark != nil {
		if summary := benchmarkSummaryDisplay(benchmark.Status); summary != "-" {
			status.MetricsDisplay = summary
		}
	}
	status.Health = datastoreHealthForDisplay(status.Capacity.TotalBytes, item.Spec.Discovery.ExpectedBackend, crdBackend)
	if !normalized.Enabled {
		status.Health = inventoryv1alpha1.DatastoreHealthInvalid
	}
	status.Phase = datastorePhaseForDisplay(status.Health, item.ProvisioningEnabled(), item.Spec.Discovery.Allowed, item.Spec.MaintenanceMode, referencedByStorageClass)
	status.LastValidationAge = validationAgeDisplay(status.Validation)
	refreshValidationDisplay(&status)
	status.StorageClassDetails = buildStorageClassDetails(matchedSCs, normalized)
	status.Conditions = datastoreConditions(item, normalized, status, benchmark)
	return status
}

type vmPoolRow struct {
	IDs   []string `xml:"ID"`
	Names []string `xml:"NAME"`
}

type vmPoolResolver struct {
	ctrl         *goca.Controller
	loaded       bool
	err          error
	byExactName  map[string][]int
	byLowerName  map[string][]int
	invalidNames map[string]error
	idCounts     map[int]int
}

func (r *vmPoolResolver) load(ctx context.Context) error {
	if r.loaded {
		return r.err
	}
	r.loaded = true
	if r.ctrl == nil {
		r.err = errors.New("opennebula controller is nil")
		return r.err
	}
	response, err := r.ctrl.Client.VMPoolInfo(ctx, parameters.PoolWhoAll, -1, -1, -1, "")
	if ctxErr := ctx.Err(); ctxErr != nil {
		r.err = ctxErr
		return r.err
	}
	if err != nil {
		r.err = fmt.Errorf("failed to list OpenNebula VMs: %w", err)
		return r.err
	}
	var pool struct {
		XMLName xml.Name    `xml:"VM_POOL"`
		VMs     []vmPoolRow `xml:"VM"`
	}
	if err := xml.Unmarshal([]byte(response.Body()), &pool); err != nil {
		r.err = err
		return r.err
	}
	r.byExactName = make(map[string][]int, len(pool.VMs))
	r.byLowerName = make(map[string][]int, len(pool.VMs))
	r.invalidNames = make(map[string]error)
	r.idCounts = make(map[int]int, len(pool.VMs))
	for _, row := range pool.VMs {
		for _, rawID := range row.IDs {
			if id, convErr := strconv.Atoi(strings.TrimSpace(rawID)); convErr == nil && id >= 0 {
				r.idCounts[id]++
			}
		}
		var rowErr error
		var id int
		if len(row.IDs) != 1 {
			rowErr = fmt.Errorf("%w: invalid multiplicity of VM ID", opennebula.ErrConflictingAttachmentEvidence)
		} else {
			parsed, convErr := strconv.Atoi(strings.TrimSpace(row.IDs[0]))
			if convErr != nil || parsed < 0 {
				rowErr = fmt.Errorf("%w: invalid VM ID", opennebula.ErrConflictingAttachmentEvidence)
			} else {
				id = parsed
			}
		}
		if rowErr == nil && (len(row.Names) != 1 || strings.TrimSpace(row.Names[0]) == "") {
			rowErr = fmt.Errorf("%w: invalid VM NAME", opennebula.ErrConflictingAttachmentEvidence)
		}
		if rowErr != nil {
			for _, name := range row.Names {
				key := strings.ToLower(name)
				if _, exists := r.invalidNames[key]; !exists {
					r.invalidNames[key] = rowErr
				}
			}
			continue
		}
		name := row.Names[0]
		r.byExactName[name] = append(r.byExactName[name], id)
		lower := strings.ToLower(name)
		r.byLowerName[lower] = append(r.byLowerName[lower], id)
	}
	return nil
}

func (r *vmPoolResolver) resolve(ctx context.Context, vmName string) (int, string, error) {
	if err := r.load(ctx); err != nil {
		return -1, opennebula.VMResolutionNotFound, err
	}
	if rowErr, bad := r.invalidNames[strings.ToLower(vmName)]; bad {
		return -1, opennebula.VMResolutionNotFound, rowErr
	}
	path := opennebula.VMResolutionByName
	matches := r.byExactName[vmName]
	if len(matches) == 0 {
		path = opennebula.VMResolutionPoolExactMatch
		matches = r.byLowerName[strings.ToLower(vmName)]
	}
	switch len(matches) {
	case 0:
		return -1, opennebula.VMResolutionNotFound, &opennebula.VMNotFoundError{Name: vmName}
	case 1:
		id := matches[0]
		if r.idCounts[id] > 1 {
			return -1, opennebula.VMResolutionNotFound, fmt.Errorf("%w: VM %d occurs under more than one identity", opennebula.ErrConflictingAttachmentEvidence, id)
		}
		return id, path, nil
	default:
		return -1, opennebula.VMResolutionDuplicateMatch, &opennebula.VMDuplicateNameError{Name: vmName, Match: append([]int(nil), matches...)}
	}
}

func (s *Syncer) buildNodeStatus(ctx context.Context, item inventoryv1alpha1.OpenNebulaNode, node corev1.Node, vas []storagev1.VolumeAttachment, pvByName map[string]corev1.PersistentVolume, systemDatastore func(int) (datastoreSchema.Datastore, error), hotplugStates map[string]opennebula.HotplugCooldownState, hotplugObservations map[string]opennebula.HotplugObservation) inventoryv1alpha1.OpenNebulaNodeStatus {
	status, _ := s.buildNodeStatusWithResolver(ctx, item, node, vas, pvByName, systemDatastore, hotplugStates, hotplugObservations, nil)
	return status
}

func (s *Syncer) buildNodeStatusWithResolver(ctx context.Context, item inventoryv1alpha1.OpenNebulaNode, node corev1.Node, vas []storagev1.VolumeAttachment, pvByName map[string]corev1.PersistentVolume, systemDatastore func(int) (datastoreSchema.Datastore, error), hotplugStates map[string]opennebula.HotplugCooldownState, hotplugObservations map[string]opennebula.HotplugObservation, vmResolver *vmPoolResolver) (inventoryv1alpha1.OpenNebulaNodeStatus, *opennebula.HotplugObservation) {
	log := crlog.FromContext(ctx).WithName("inventory-node-status")
	status := inventoryv1alpha1.OpenNebulaNodeStatus{
		ObservedGeneration: item.Generation,
		Kubernetes: inventoryv1alpha1.OpenNebulaNodeKubernetesStatus{
			Name:       node.Name,
			UID:        string(node.UID),
			ProviderID: node.Spec.ProviderID,
			Labels:     filteredNodeLabels(node.Labels),
			Taints:     append([]corev1.Taint(nil), node.Spec.Taints...),
			Addresses:  append([]corev1.NodeAddress(nil), node.Status.Addresses...),
			Conditions: convertNodeConditions(node.Status.Conditions),
		},
	}

	vmName := item.Spec.OpenNebulaVMName
	if strings.TrimSpace(vmName) == "" {
		vmName = node.Name
	}
	var (
		vmID           int
		resolutionPath string
		err            error
	)
	if vmResolver != nil {
		vmID, resolutionPath, err = vmResolver.resolve(ctx, vmName)
	} else {
		vmID, resolutionPath, err = opennebula.ResolveNodeVMID(ctx, s.ctrl, vmName)
	}
	if err != nil {
		log.Info("resolved node vm", "node", node.Name, "vmName", vmName, "resolutionPath", resolutionPath, "resolvedVMID", -1, "error", err.Error())
		status.Phase = inventoryv1alpha1.NodePhaseNotFound
		if _, ok := err.(*opennebula.VMDuplicateNameError); ok {
			status.DisplayState = "VMNotFound"
			status.Conditions = []metav1.Condition{
				newCondition("KubernetesNodeFound", metav1.ConditionTrue, "NodeFound", "Kubernetes node was found"),
				newCondition("OpenNebulaVMFound", metav1.ConditionFalse, "VMDuplicateMatch", "Multiple OpenNebula VMs matched the node name"),
			}
			return status, nil
		}
		status.DisplayState = "VMNotFound"
		status.Conditions = []metav1.Condition{
			newCondition("KubernetesNodeFound", metav1.ConditionTrue, "NodeFound", "Kubernetes node was found"),
			newCondition("OpenNebulaVMFound", metav1.ConditionFalse, "VMNotFound", "OpenNebula VM was not found"),
		}
		return status, nil
	}
	log.Info("resolved node vm", "node", node.Name, "vmName", vmName, "resolutionPath", resolutionPath, "resolvedVMID", vmID)
	response, err := s.ctrl.Client.VMInfo(ctx, vmID, true)
	var vmInfo *vmSchema.VM
	if err == nil {
		vmInfo, err = opennebula.DecodeVMObservation([]byte(response.Body()), vmID, vmName)
	}
	if err != nil {
		status.Phase = inventoryv1alpha1.NodePhaseDegraded
		status.DisplayState = "VMNotReady"
		status.Conditions = []metav1.Condition{
			newCondition("KubernetesNodeFound", metav1.ConditionTrue, "NodeFound", "Kubernetes node was found"),
			newCondition("OpenNebulaVMFound", metav1.ConditionFalse, "VMLookupFailed", "OpenNebula VM lookup failed"),
		}
		return status, nil
	}
	vmState, vmLCM, _ := vmInfo.State()
	systemHistory, systemHistoryErr := opennebula.DecodeVMSystemDatastoreHistory([]byte(response.Body()))
	hostID := 0
	hostName := ""
	if systemHistoryErr == nil {
		hostID = systemHistory.HID
		hostName = systemHistory.Hostname
	}
	status.OpenNebula = inventoryv1alpha1.OpenNebulaNodeOpenNebulaStatus{
		VMID:     vmInfo.ID,
		VMName:   vmInfo.Name,
		State:    vmState.String(),
		LCMState: vmLCM.String(),
		HostID:   hostID,
		HostName: hostName,
	}
	status.Hotplug.Ready = vmLCM == vmSchema.Running
	status.Hotplug.InCooldown = false
	diagnosis, observation := opennebula.ClassifyHotplugObservation(
		opennebula.BuildHotplugObservation(node.Name, vmInfo, nil),
		hotplugObservationPtr(hotplugObservations, node.Name),
		s.hotplugDiagnosisConfig,
	)
	status.Hotplug.Diagnosis = convertHotplugDiagnosisStatus(diagnosis)
	if systemHistoryErr == nil && systemDatastore != nil {
		if ds, err := systemDatastore(systemHistory.DSID); err == nil {
			status.OpenNebula.SystemDatastoreID = ptr.To(ds.ID)
			status.OpenNebula.SystemDatastoreName = ds.Name
			status.SystemDatastoreDisplay = fmt.Sprintf("%d:%s", ds.ID, ds.Name)
		}
	}
	if state, ok := hotplugStates[node.Name]; ok {
		status.Hotplug.InCooldown = state.PauseUntilReady || state.FailureCount == 0
		if !state.ExpiresAt.IsZero() {
			expires := metav1.NewTime(state.ExpiresAt)
			status.Hotplug.CooldownExpiresAt = &expires
		}
		status.Hotplug.LastCooldownOperation = state.Operation
		status.Hotplug.LastCooldownVolume = state.Volume
		attached := state.LastObservedAttached
		ready := state.LastObservedReady
		status.Hotplug.LastObservedAttached = &attached
		status.Hotplug.LastObservedReady = &ready
		status.Hotplug.FailureCount = state.FailureCount
		status.Hotplug.Reason = state.Reason
		status.Hotplug.PauseUntilReady = state.PauseUntilReady
		kubernetesReady := state.KubernetesReady
		openNebulaReady := state.OpenNebulaReady
		unschedulable := state.Unschedulable
		status.Hotplug.KubernetesReady = &kubernetesReady
		status.Hotplug.OpenNebulaReady = &openNebulaReady
		status.Hotplug.Unschedulable = &unschedulable
	}

	for _, va := range vas {
		if va.Spec.NodeName != node.Name || va.Spec.Source.PersistentVolumeName == nil {
			continue
		}
		recordNodeVolumeAttachmentStatus(&status, va, pvByName, vmInfo)
	}
	sort.Strings(status.Storage.AttachedVolumeIDs)
	status.AttachedVolumeHandlesDisplay = attachedVolumeHandlesDisplay(status.Storage.AttachedVolumeIDs)

	phase := inventoryv1alpha1.NodePhaseReady
	if !item.Spec.Enabled {
		phase = inventoryv1alpha1.NodePhaseDisabled
	} else if !status.Hotplug.Ready {
		phase = inventoryv1alpha1.NodePhaseDegraded
	} else if status.Hotplug.Diagnosis.Classification == opennebula.HotplugClassificationStuck {
		phase = inventoryv1alpha1.NodePhaseDegraded
	}
	status.Phase = phase
	status.DisplayState = nodeDisplayState(item.Spec.Enabled, status.Hotplug.InCooldown, status.Hotplug.Ready)
	switch status.Hotplug.Diagnosis.Classification {
	case opennebula.HotplugClassificationStuck:
		status.DisplayState = "HotplugStuck"
	case opennebula.HotplugClassificationProgressing:
		status.DisplayState = "HotplugProgressing"
	}
	status.Conditions = []metav1.Condition{
		newCondition("KubernetesNodeFound", metav1.ConditionTrue, "NodeFound", "Kubernetes node was found"),
		newCondition("OpenNebulaVMFound", metav1.ConditionTrue, "VMFound", "OpenNebula VM was found"),
		newCondition("VMReady", boolCondition(status.Hotplug.Ready), "VMReadinessEvaluated", "OpenNebula VM readiness evaluated"),
		newCondition("HotplugCooldown", boolCondition(status.Hotplug.InCooldown), boolReason(status.Hotplug.InCooldown, "CooldownActive", "CooldownClear"), "Controller hotplug cooldown state evaluated"),
		newCondition("HotplugProgressing", boolCondition(status.Hotplug.Diagnosis.Classification == opennebula.HotplugClassificationProgressing), boolReason(status.Hotplug.Diagnosis.Classification == opennebula.HotplugClassificationProgressing, "HotplugProgressing", "HotplugNotProgressing"), status.Hotplug.Diagnosis.Message),
		newCondition("HotplugStuck", boolCondition(status.Hotplug.Diagnosis.Classification == opennebula.HotplugClassificationStuck), boolReason(status.Hotplug.Diagnosis.Classification == opennebula.HotplugClassificationStuck, "HotplugStuck", "HotplugNotStuck"), status.Hotplug.Diagnosis.Message),
		newCondition("HotplugPressureAcceptable", boolCondition(status.ActiveHotplugPressure < 8), boolReason(status.ActiveHotplugPressure < 8, "HotplugPressureNormal", "HotplugPressureHigh"), fmt.Sprintf("Node has %d active CSI attachment(s)", status.ActiveHotplugPressure)),
	}
	return status, &observation
}

func recordNodeVolumeAttachmentStatus(status *inventoryv1alpha1.OpenNebulaNodeStatus, va storagev1.VolumeAttachment, pvByName map[string]corev1.PersistentVolume, vmInfo *vmSchema.VM) {
	if status == nil {
		return
	}
	status.ActiveHotplugPressure++
	if !va.Status.Attached || va.Spec.Source.PersistentVolumeName == nil {
		return
	}
	pv, ok := pvByName[*va.Spec.Source.PersistentVolumeName]
	if !ok || pv.Spec.CSI == nil {
		return
	}
	status.Storage.AttachedVolumeCount++
	status.Storage.AttachedVolumeIDs = append(status.Storage.AttachedVolumeIDs, pv.Spec.CSI.VolumeHandle)
	summary := inventoryv1alpha1.AttachedDiskSummary{
		VolumeHandle:     pv.Spec.CSI.VolumeHandle,
		PersistentDiskID: persistentDiskIDFromVM(vmInfo, pv.Spec.CSI.VolumeHandle),
	}
	if pv.Spec.ClaimRef != nil {
		summary.ClaimNamespace = pv.Spec.ClaimRef.Namespace
		summary.ClaimName = pv.Spec.ClaimRef.Name
	}
	status.Storage.AttachedPersistentDisks = append(status.Storage.AttachedPersistentDisks, summary)
}

func (s *Syncer) syncNodeTopologyLabel(ctx context.Context, node corev1.Node, systemDSID *int) (*corev1.Node, error) {
	conflictKey := inventoryv1alpha1.NodeSystemDatastoreConflictLabel
	_, conflictObserved := node.Labels[conflictKey]
	if !node.DeletionTimestamp.IsZero() ||
		(systemDSID == nil && node.Annotations[nodeTopologyOwnerAnnotation] == "" && !conflictObserved && !rc4ManagedTopologyLabel(node)) {
		return &node, nil
	}
	current, err := s.kube.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
	if err != nil {
		return &node, err
	}
	if node.UID == "" || current.UID != node.UID || current.ResourceVersion == "" {
		return &node, fmt.Errorf("node %s identity changed during topology observation", node.Name)
	}
	if !current.DeletionTimestamp.IsZero() {
		return current, nil
	}
	label := current.Labels[topologySystemDSLabel]
	owner := current.Annotations[nodeTopologyOwnerAnnotation]
	owned := (owner != "" && owner == label) || (owner == "" && rc4ManagedTopologyLabel(*current))
	labelPatch := map[string]any{}
	annotationPatch := map[string]any{}
	conflictValue, conflictPresent := current.Labels[conflictKey]
	conflict := conflictPresent
	if systemDSID != nil && (label == "" || owned) {
		desired := strconv.Itoa(*systemDSID)
		if label != desired {
			labelPatch[topologySystemDSLabel] = desired
		}
		if owner != desired {
			annotationPatch[nodeTopologyOwnerAnnotation] = desired
		}
		conflict = false
	} else {
		if owner != "" {
			annotationPatch[nodeTopologyOwnerAnnotation] = nil
		}
		switch {
		case owned:
			labelPatch[topologySystemDSLabel] = nil
			conflict = false
		case systemDSID != nil:
			conflict = label != strconv.Itoa(*systemDSID)
		case label == "":
			conflict = false
		}
	}
	if conflict && systemDSID != nil && conflictValue != "true" {
		labelPatch[conflictKey] = "true"
	} else if !conflict && conflictPresent {
		labelPatch[conflictKey] = nil
	}
	if len(labelPatch) == 0 && len(annotationPatch) == 0 {
		return current, nil
	}
	payload, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"uid": current.UID, "resourceVersion": current.ResourceVersion,
			"labels": labelPatch, "annotations": annotationPatch,
		},
	})
	if err != nil {
		return current, err
	}
	updated, err := s.kube.CoreV1().Nodes().Patch(ctx, node.Name, types.MergePatchType, payload, metav1.PatchOptions{FieldManager: "opennebula-csi"})
	if err != nil {
		return current, err
	}
	return updated, nil
}

func rc4ManagedTopologyLabel(node corev1.Node) bool {
	value := node.Labels[topologySystemDSLabel]
	if id, err := strconv.Atoi(value); err != nil || id <= 0 || strconv.Itoa(id) != value {
		return false
	}
	owned := false
	for _, field := range node.ManagedFields {
		if field.FieldsType != "FieldsV1" || field.FieldsV1 == nil {
			continue
		}
		raw, err := json.Marshal(field.FieldsV1)
		var fields map[string]map[string]map[string]json.RawMessage
		if err != nil || json.Unmarshal(raw, &fields) != nil {
			return false
		}
		if _, ok := fields["f:metadata"]["f:labels"]["f:"+topologySystemDSLabel]; !ok {
			continue
		}
		if owned || field.Manager != "opennebula-csi" || field.Operation != metav1.ManagedFieldsOperationUpdate ||
			field.APIVersion != "v1" || field.Subresource != "" {
			return false
		}
		owned = true
	}
	return owned
}

func (s *Syncer) reconcileBenchmarkRuns(ctx context.Context, discovered map[int]datastoreSchema.Datastore, scs []storagev1.StorageClass) error {
	var runList inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunList
	if err := s.apiReader.List(ctx, &runList); err != nil {
		return err
	}
	s.reconcileBenchmarkRunList(ctx, runList.Items, discovered, scs)
	return nil
}

func (s *Syncer) reconcileBenchmarkRunsAndSummarize(ctx context.Context, discovered map[int]datastoreSchema.Datastore, scs []storagev1.StorageClass) (map[int]*latestBenchmarkResult, error) {
	var reader ctrlclient.Reader = s.client
	if reader == nil {
		reader = s.apiReader
	}
	var runList inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunList
	if err := reader.List(ctx, &runList); err != nil {
		return nil, err
	}
	anyActive := s.reconcileBenchmarkRunList(ctx, runList.Items, discovered, scs)
	if anyActive {
		refreshReader := s.apiReader
		if refreshReader == nil {
			refreshReader = s.client
		}
		var refreshed inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunList
		if err := refreshReader.List(ctx, &refreshed); err != nil {
			return summarizeLatestBenchmarkResults(runList.Items), err
		}
		runList = refreshed
	}
	return summarizeLatestBenchmarkResults(runList.Items), nil
}

func (s *Syncer) reconcileBenchmarkRunList(ctx context.Context, items []inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, discovered map[int]datastoreSchema.Datastore, scs []storagev1.StorageClass) bool {
	var children map[string][]ctrlclient.Object
	var discoveryErr error
	discoveryDone := false
	anyActive := false
	for _, item := range items {
		var err error
		if !strings.EqualFold(item.Name, "auto") && !hasString(item.Finalizers, benchmarkAutoHandoff) &&
			(!item.DeletionTimestamp.IsZero() || item.Generation != item.Status.ObservedGeneration || !isTerminalValidationPhase(item.Status.Phase)) {
			anyActive = true
			if !discoveryDone {
				children, discoveryErr = s.listBenchmarkChildren(ctx)
				discoveryDone = true
			}
			err = discoveryErr
		} else if strings.EqualFold(item.Name, "auto") || hasString(item.Finalizers, benchmarkAutoHandoff) {
			anyActive = true
		}
		if err == nil {
			err = s.reconcileBenchmarkRun(ctx, item, discovered, scs, children[item.Name])
		}
		var pending *benchmarkPVCDeleteDenied
		var ownership *benchmarkOwnershipUnverified
		if errors.As(err, &pending) || errors.As(err, &ownership) ||
			errors.Is(err, opennebula.ErrCephFSInventoryValidationDisabled) || errors.Is(err, errValidationAllocationUnsettled) {
			err = errors.Join(err, s.setBenchmarkCleanupMessage(ctx, &item, err.Error()))
		} else if err == nil && strings.Contains(item.Status.Message, inventoryv1alpha1.BenchmarkCleanupPendingSeparator) {
			err = s.setBenchmarkCleanupMessage(ctx, &item, "")
		}
		if err != nil {
			crlog.FromContext(ctx).Error(err, "Reconcile benchmark run", "benchmarkRun", item.Name, "runUID", item.UID)
		}
	}
	return anyActive
}

func (s *Syncer) reconcileBenchmarkRun(ctx context.Context, item inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, discovered map[int]datastoreSchema.Datastore, scs []storagev1.StorageClass, children []ctrlclient.Object) error {
	if strings.EqualFold(item.Name, "auto") {
		return s.expandAutoBenchmarkRun(ctx, &item)
	}
	if item.UID == "" {
		return fmt.Errorf("benchmark run %s has no Kubernetes UID", item.Name)
	}
	if hasString(item.Finalizers, benchmarkAutoHandoff) {
		return s.reconcileHeldAutoBenchmark(ctx, &item)
	}
	current := item.DeepCopy()
	previous := item
	if item.Status.ObservedGeneration > 0 {
		previous.Generation = item.Status.ObservedGeneration
	}
	previous.Spec.DatastoreID = item.Status.DatastoreID
	if !item.DeletionTimestamp.IsZero() {
		if err := s.cleanupBenchmarkRunChildren(ctx, &item, &previous, children); err != nil {
			return err
		}
		if hasString(current.Finalizers, benchmarkFinalizer) {
			before := current.DeepCopy()
			current.Finalizers = removeString(current.Finalizers, benchmarkFinalizer)
			if err := s.client.Patch(ctx, current, ctrlclient.MergeFromWithOptions(before, ctrlclient.MergeFromWithOptimisticLock{})); err != nil {
				return err
			}
		}
		return nil
	}
	datastoreID := ptr.Deref(item.Spec.DatastoreID, -1)
	if datastoreID < 0 {
		if err := s.cleanupBenchmarkRunChildren(ctx, &item, &previous, children); err != nil {
			return err
		}
		return s.recordRejectedBenchmark(ctx, &item, "benchmark runs require a nonnegative spec.datastoreID")
	}
	if !hasString(current.Finalizers, benchmarkFinalizer) {
		before := current.DeepCopy()
		current.Finalizers = append(current.Finalizers, benchmarkFinalizer)
		if err := s.client.Patch(ctx, current, ctrlclient.MergeFromWithOptions(before, ctrlclient.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
		item = *current.DeepCopy()
	}
	ds, verified := discovered[datastoreID]
	datastoreName, backend := current.Status.DatastoreName, current.Status.Backend
	if verified {
		datastoreName, backend = ds.Name, normalizeDatastoreBackend(ds)
	}

	resolved := s.resolveBenchmarkRun(item, backend)
	jobName := inventoryv1alpha1.BenchmarkResourceName(benchmarkJobPrefix, resolved)
	pvcName := inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, resolved)

	if current.Status.ObservedGeneration != resolved.Generation {
		if err := s.cleanupBenchmarkResources(ctx, &previous, current.Status.JobName, current.Status.PVCName); err != nil {
			return err
		}
	}
	if current.Status.ObservedGeneration == resolved.Generation && isTerminalValidationPhase(current.Status.Phase) {
		if strings.Contains(current.Status.Message, historicalValidationMessage) {
			return nil
		}
		return s.cleanupBenchmarkResources(ctx, &resolved, jobName, pvcName)
	}
	if err := s.cleanupUnrecordedBenchmarkResources(ctx, &resolved, children, jobName, pvcName); err != nil {
		return err
	}
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: s.namespace, Name: jobName}}
	jobExists, jobErr := s.readBenchmarkResource(ctx, &resolved, job)
	terminal := validationJobTerminalCondition(job)
	succeeded := terminal != nil && terminal.Type == batchv1.JobComplete
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: s.namespace, Name: pvcName}}
	pvcExists, pvcErr := s.readBenchmarkResource(ctx, &resolved, pvc)
	if jobErr == nil && !jobExists && current.Status.ObservedGeneration == resolved.Generation &&
		current.Status.JobName == jobName && current.Status.PVCName == pvcName &&
		current.Status.StartedAt != nil && !current.Status.StartedAt.IsZero() &&
		recordedBenchmarkDatastoreMatches(current) {
		message, pending, hasPending := strings.Cut(current.Status.Message, inventoryv1alpha1.BenchmarkCleanupPendingSeparator)
		if message == inventoryv1alpha1.BenchmarkMissingJobHoldMessage &&
			current.Status.Summary == inventoryv1alpha1.BenchmarkHeldDisplay {
			return pvcErr
		}
		current.Status.Message = inventoryv1alpha1.BenchmarkMissingJobHoldMessage
		if hasPending {
			current.Status.Message += inventoryv1alpha1.BenchmarkCleanupPendingSeparator + pending
		}
		current.Status.Summary = inventoryv1alpha1.BenchmarkHeldDisplay
		return errors.Join(pvcErr, s.client.Status().Patch(ctx, current, ctrlclient.MergeFromWithOptions(&item, ctrlclient.MergeFromWithOptimisticLock{})))
	}
	err := errors.Join(jobErr, pvcErr)
	if err != nil {
		var ownership *benchmarkOwnershipUnverified
		if jobExists && succeeded && !errors.As(err, &ownership) {
			return s.recordBenchmarkBackingWait(ctx, current, &item, err)
		}
		return err
	}
	held := jobExists && validationJobHeld(job, pvc)
	var expectedJob *batchv1.Job
	if !jobExists || held {
		expectedJob, err = s.buildBenchmarkJob(&resolved, jobName, pvcName)
		if err != nil {
			return s.recordBenchmarkBackingWait(ctx, current, &item, err)
		}
	}
	admit := func(claim *corev1.PersistentVolumeClaim, checkStorage func(opennebula.Datastore) error) (bool, error) {
		fresh, message, err := s.admitBenchmarkWrite(ctx, &item, claim, checkStorage)
		if !held && errors.Is(err, opennebula.ErrCephFSInventoryValidationDisabled) {
			return false, s.recordBenchmarkBackingWait(ctx, current, &item, err)
		}
		if err != nil {
			return false, err
		}
		if message == "" {
			datastoreName, backend = fresh.Name, datastoreCRDBackend(fresh)
			resolved = s.resolveBenchmarkRun(item, backend)
			return true, nil
		}
		if held {
			return false, errors.New(message)
		}
		now := metav1.Now()
		current.Status = inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{
			ObservedGeneration: resolved.Generation,
			Phase:              inventoryv1alpha1.ValidationPhaseFailed,
			DatastoreID:        ptr.To(datastoreID),
			DatastoreName:      datastoreName,
			Backend:            backend,
			JobName:            jobName,
			PVCName:            pvcName,
			CompletedAt:        &now,
			Summary:            "-",
			Message:            message,
		}
		if err := s.client.Status().Patch(ctx, current, ctrlclient.MergeFromWithOptions(item.DeepCopy(), ctrlclient.MergeFromWithOptimisticLock{})); err != nil {
			return false, err
		}
		return false, s.cleanupBenchmarkResources(ctx, &resolved, jobName, pvcName)
	}

	if !pvcExists && !jobExists {
		var class *storagev1.StorageClass
		if name := resolved.Spec.StorageClassName; strings.TrimSpace(name) != "" {
			var err error
			class, err = s.readValidationStorageClass(ctx, name, datastoreID)
			if err != nil {
				return s.recordBenchmarkBackingWait(ctx, current, &item, err)
			}
		} else if len(scs) == 0 {
			if backend == "cephfs" {
				return s.recordBenchmarkBackingWait(ctx, current, &item, opennebula.ErrCephFSInventoryValidationDisabled)
			}
			return s.recordBenchmarkBackingWait(ctx, current, &item, noImmediateBenchmarkClass(datastoreID))
		}
		var classErr error
		admitted, err := admit(nil, func(datastore opennebula.Datastore) error {
			if class == nil {
				class = s.defaultBenchmarkStorageClass(scs, datastore)
				if class == nil {
					classErr = noImmediateBenchmarkClass(datastoreID)
					return classErr
				}
			}
			classErr = s.recheckValidationStorageClass(ctx, class, datastore)
			return classErr
		})
		if classErr != nil {
			return s.recordBenchmarkBackingWait(ctx, current, &item, classErr)
		}
		if err != nil {
			return err
		}
		if !admitted {
			return nil
		}
		resolved.Spec.StorageClassName = class.Name
		pvcObj, buildErr := s.buildBenchmarkPVC(&resolved, backend, pvcName)
		if buildErr != nil {
			now := metav1.Now()
			current.Status = inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{
				ObservedGeneration: resolved.Generation,
				Phase:              inventoryv1alpha1.ValidationPhaseFailed,
				DatastoreID:        ptr.To(datastoreID),
				DatastoreName:      datastoreName,
				Backend:            backend,
				JobName:            jobName,
				PVCName:            pvcName,
				CompletedAt:        &now,
				Message:            buildErr.Error(),
			}
			if err := s.client.Status().Patch(ctx, current, ctrlclient.MergeFromWithOptions(item.DeepCopy(), ctrlclient.MergeFromWithOptimisticLock{})); err != nil {
				return err
			}
			return nil
		}
		if err := s.client.Create(ctx, pvcObj); err != nil {
			return err
		}
		pvc = pvcObj
	}

	if !jobExists {
		if err := requireUnpinnedValidationClaim(pvc); err != nil {
			return err
		}
	}
	if !jobExists || held {
		backing, backingName, proofErr := s.boundValidationDatastore(ctx, pvc, datastoreID)
		if proofErr != nil {
			if held {
				return proofErr
			}
			return s.recordBenchmarkBackingWait(ctx, current, &item, proofErr)
		}
		admitted, err := admit(pvc, nil)
		if err != nil {
			return err
		}
		if !admitted {
			return nil
		}
		if err := s.recheckValidationBacking(ctx, pvc, backing); err != nil {
			if held {
				return err
			}
			return s.recordBenchmarkBackingWait(ctx, current, &item, err)
		}
		if err := s.startValidationJob(ctx, job, expectedJob, !jobExists, pvc, backing, resolved.Generation, func() error {
			if err := s.verifyDisposableValidationBacking(ctx, pvc, backing, datastoreID); err != nil {
				return err
			}
			_, message, err := s.admitBenchmarkWrite(ctx, &item, pvc, nil)
			if err != nil {
				return err
			}
			if message != "" {
				return errors.New(message)
			}
			if err := s.recheckValidationClaimBacking(ctx, pvc, backing); err != nil {
				return err
			}
			return s.verifyBenchmarkRun(ctx, &resolved)
		}); err != nil {
			return err
		}
		now := metav1.Now()
		current.Status = inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{
			ObservedGeneration: resolved.Generation,
			Phase:              inventoryv1alpha1.ValidationPhaseRunning,
			DatastoreID:        ptr.To(datastoreID),
			DatastoreName:      datastoreName,
			Backend:            backend,
			JobName:            jobName,
			PVCName:            pvcName,
			StartedAt:          &now,
			Message:            "benchmark job created",
		}
		current.Status.SelectedDatastoreID = ptr.To(datastoreID)
		current.Status.SelectedDatastoreName = backingName
		if err := s.client.Status().Patch(ctx, current, ctrlclient.MergeFromWithOptions(item.DeepCopy(), ctrlclient.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
		return nil
	}

	if pvcExists {
		if err := s.confirmValidationJobStart(ctx, job, pvc); err != nil {
			return err
		}
	}
	if pvcExists && !succeeded {
		if err := s.checkExistingValidationBacking(ctx, pvc); err != nil {
			return s.recordBenchmarkBackingWait(ctx, current, &item, err)
		}
	}
	nextStatus := current.Status
	if nextStatus.ObservedGeneration != resolved.Generation || nextStatus.JobName != jobName ||
		nextStatus.DatastoreID == nil || *nextStatus.DatastoreID != datastoreID {
		nextStatus = inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{}
	}
	nextStatus.ObservedGeneration = resolved.Generation
	nextStatus.DatastoreID = ptr.To(datastoreID)
	nextStatus.DatastoreName = datastoreName
	nextStatus.SelectedDatastoreID = nil
	nextStatus.SelectedDatastoreName = ""
	nextStatus.Backend = backend
	nextStatus.JobName = jobName
	nextStatus.PVCName = pvcName
	if nextStatus.StartedAt == nil {
		now := metav1.Now()
		nextStatus.StartedAt = &now
	}
	nextStatus.Phase = inventoryv1alpha1.ValidationPhaseRunning
	nextStatus.Message = "benchmark job is running"
	nextStatus.Summary = "-"

	if succeeded {
		if !pvcExists || !validationJobOwnsClaimBinding(job, pvc) {
			return s.recordBenchmarkBackingWait(ctx, current, &item, fmt.Errorf("successful Job %s does not identify its exact PVC", job.Name))
		}
		attempt, err := s.validationResultPod(ctx, job, corev1.PodSucceeded, pvc)
		if err != nil {
			return s.recordBenchmarkBackingWait(ctx, current, &item, err)
		}
		body, logErr, err := s.validationJobLogs(ctx, attempt, pvc.Name, nil)
		if err != nil {
			return s.recordBenchmarkBackingWait(ctx, current, &item, err)
		}
		name, err := s.verifyValidationResultBacking(ctx, job, pvc, datastoreID)
		if err != nil {
			return s.recordBenchmarkBackingWait(ctx, current, &item, err)
		}
		nextStatus.SelectedDatastoreID = ptr.To(datastoreID)
		nextStatus.SelectedDatastoreName = name
		now := metav1.Now()
		nextStatus.CompletedAt = &now
		nextStatus.Phase = inventoryv1alpha1.ValidationPhaseSucceeded
		nextStatus.Message = "benchmark completed successfully"
		nextStatus.Result = inventoryv1alpha1.ValidationResult{}
		nextStatus.FailureLog = ""
		var p99Nanoseconds *float64
		err = logErr
		if err == nil {
			nextStatus.Result, p99Nanoseconds, err = parseFIOResult(body)
		}
		if err == nil {
			result := nextStatus.Result
			nextStatus.Summary = fioMetricsDisplay(result, "first-job read p99")
			if thresholdErr := benchmarkThresholdFailure(result, p99Nanoseconds, resolved.Spec.Thresholds); thresholdErr != "" {
				nextStatus.Phase = inventoryv1alpha1.ValidationPhaseFailed
				nextStatus.Message = thresholdErr
			}
		} else {
			nextStatus.Message = "benchmark completed but successful fio metrics are unavailable: " + err.Error()
			nextStatus.FailureLog = validationLogExcerpt(body)
			if resolved.Spec.Thresholds != (inventoryv1alpha1.BenchmarkThresholds{}) {
				nextStatus.Phase = inventoryv1alpha1.ValidationPhaseFailed
			}
		}
		current.Status = nextStatus
		if err := s.client.Status().Patch(ctx, current, ctrlclient.MergeFromWithOptions(item.DeepCopy(), ctrlclient.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
		return s.cleanupBenchmarkResources(ctx, &resolved, jobName, pvcName)
	}
	if terminal != nil && terminal.Type == batchv1.JobFailed {
		if !pvcExists || !validationJobOwnsClaimBinding(job, pvc) {
			return s.recordBenchmarkBackingWait(ctx, current, &item, fmt.Errorf("failed Job %s does not identify its exact PVC", job.Name))
		}
		now := metav1.Now()
		nextStatus.CompletedAt = &now
		nextStatus.Phase = inventoryv1alpha1.ValidationPhaseFailed
		nextStatus.Message = "benchmark failed"
		nextStatus.Result = inventoryv1alpha1.ValidationResult{}
		attempt, err := s.validationResultPod(ctx, job, corev1.PodFailed, pvc)
		if err != nil {
			return s.recordBenchmarkBackingWait(ctx, current, &item, err)
		}
		nextStatus.FailureLog = ""
		if attempt != nil {
			body, logErr, err := s.validationJobLogs(ctx, attempt, pvc.Name, int64Ptr(80))
			if err != nil {
				return s.recordBenchmarkBackingWait(ctx, current, &item, err)
			}
			nextStatus.FailureLog = validationLogExcerpt(body)
			if logErr != nil {
				nextStatus.FailureLog = logErr.Error()
			}
		}
		if _, err := s.verifyValidationResultBacking(ctx, job, pvc, datastoreID); err != nil {
			return s.recordBenchmarkBackingWait(ctx, current, &item, err)
		}
		current.Status = nextStatus
		if err := s.client.Status().Patch(ctx, current, ctrlclient.MergeFromWithOptions(item.DeepCopy(), ctrlclient.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
		return s.cleanupBenchmarkResources(ctx, &resolved, jobName, pvcName)
	}

	current.Status = nextStatus
	if err := s.client.Status().Patch(ctx, current, ctrlclient.MergeFromWithOptions(item.DeepCopy(), ctrlclient.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	return nil
}

func (s *Syncer) recordRejectedBenchmark(ctx context.Context, item *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, message string) error {
	current := item.DeepCopy()
	current.Status = inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{
		ObservedGeneration: item.Generation,
		Phase:              inventoryv1alpha1.ValidationPhaseFailed,
		DatastoreID:        item.Spec.DatastoreID,
		Message:            message,
	}
	if apiequality.Semantic.DeepEqual(item.Status, current.Status) {
		return nil
	}
	return s.client.Status().Patch(ctx, current, ctrlclient.MergeFromWithOptions(item, ctrlclient.MergeFromWithOptimisticLock{}))
}

func (s *Syncer) resolveBenchmarkRun(item inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, backend string) inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun {
	resolved := *item.DeepCopy()
	applyBenchmarkFIOProfileDefaults(&resolved)
	inventoryv1alpha1.DefaultBenchmarkClaimTemplate(&resolved.Spec, backend)
	if strings.TrimSpace(resolved.Spec.Image) == "" {
		resolved.Spec.Image = s.defaultValidationImage
	}
	if resolved.Spec.ImagePullPolicy == "" {
		resolved.Spec.ImagePullPolicy = defaultValidationImagePullPolicy
	}
	if resolved.Spec.ActiveDeadlineSeconds == nil {
		resolved.Spec.ActiveDeadlineSeconds = int64Ptr(defaultValidationActiveDeadlineSeconds)
	}
	return resolved
}

func applyBenchmarkFIOProfileDefaults(run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) {
	switch strings.ToLower(strings.TrimSpace(run.Spec.Profile)) {
	case "latency":
		if len(run.Spec.FioArgs) == 0 {
			run.Spec.FioArgs = []string{"--name=latency", "--filename=/data/validation.bin", "--rw=randread", "--bs=4k", "--size=256Mi", "--iodepth=1", "--runtime=60", "--time_based"}
		}
	case "throughput":
		if len(run.Spec.FioArgs) == 0 {
			run.Spec.FioArgs = []string{"--name=throughput", "--filename=/data/validation.bin", "--rw=read", "--bs=1M", "--size=1Gi", "--iodepth=32", "--runtime=60", "--time_based"}
		}
	case "metadata":
		if len(run.Spec.FioArgs) == 0 {
			run.Spec.FioArgs = []string{"--name=metadata", "--directory=/data", "--rw=randrw", "--bs=4k", "--nrfiles=1024", "--filesize=64k", "--iodepth=16", "--runtime=60", "--time_based"}
		}
	case "rwx-contention":
		if len(run.Spec.FioArgs) == 0 {
			run.Spec.FioArgs = []string{"--name=rwx-contention", "--filename=/data/validation.bin", "--rw=randrw", "--bs=4k", "--size=512Mi", "--iodepth=16", "--runtime=60", "--time_based"}
		}
	}
}

func (s *Syncer) loadLatestBenchmarkResults(ctx context.Context) (map[int]*latestBenchmarkResult, error) {
	var runList inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunList
	if err := s.apiReader.List(ctx, &runList); err != nil {
		return nil, err
	}
	return summarizeLatestBenchmarkResults(runList.Items), nil
}

func summarizeLatestBenchmarkResults(items []inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) map[int]*latestBenchmarkResult {
	results := make(map[int]*latestBenchmarkResult)
	for i := range items {
		run := items[i]
		if run.Status.Phase != inventoryv1alpha1.ValidationPhaseSucceeded ||
			strings.Contains(run.Status.Message, historicalValidationMessage) ||
			run.Status.ObservedGeneration != run.Generation || run.Spec.DatastoreID == nil ||
			!ptr.Equal(run.Status.DatastoreID, run.Spec.DatastoreID) ||
			!ptr.Equal(run.Status.SelectedDatastoreID, run.Spec.DatastoreID) {
			continue
		}
		datastoreID := *run.Status.SelectedDatastoreID
		existing, ok := results[datastoreID]
		if !ok || benchmarkCompletedAfter(run.Status.CompletedAt, existing.Status.CompletedAt) {
			statusCopy := run.Status
			results[datastoreID] = &latestBenchmarkResult{
				RunName: run.Name,
				Status:  statusCopy,
			}
		}
	}
	return results
}

func (s *Syncer) reconcileValidation(ctx context.Context, ds *inventoryv1alpha1.OpenNebulaDatastore) error {
	nonce := ds.Spec.Validation.RunNonce
	id := ds.Spec.Discovery.OpenNebulaDatastoreID
	if ds.Spec.Validation.Mode != inventoryv1alpha1.DatastoreValidationModeManual ||
		strings.TrimSpace(nonce) == "" || ds.UID == "" {
		return nil
	}
	jobName := inventoryv1alpha1.ValidationResourceName(validationJobPrefix, ds.Name, nonce)
	pvcName := inventoryv1alpha1.ValidationResourceName(validationPVCPrefix, ds.Name, nonce)
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: jobName, Namespace: s.namespace}}
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: pvcName, Namespace: s.namespace}}
	if nonce == ds.Status.Validation.LastRunNonce && isTerminalValidationPhase(ds.Status.Validation.Phase) {
		if strings.Contains(ds.Status.Validation.Message, historicalValidationMessage) {
			return nil
		}
		return s.cleanupManualValidation(ctx, ds, job, pvc)
	}
	if id == nil {
		return nil
	}
	recordWait := func(reason error) error {
		status := &ds.Status.Validation
		message := "validation waiting for datastore verification: " + reason.Error()
		if status.LastRunNonce == nonce && status.Phase == inventoryv1alpha1.ValidationPhaseRunning && status.Message == message {
			return nil
		}
		var startedAt *metav1.Time
		if status.LastRunNonce == nonce && status.JobName == jobName {
			startedAt = status.LastRunTime
		}
		*status = inventoryv1alpha1.OpenNebulaDatastoreValidationStatus{
			LastRunTime:  startedAt,
			LastRunNonce: nonce, Phase: inventoryv1alpha1.ValidationPhaseRunning, JobName: jobName, Message: message,
		}
		return s.client.Status().Update(ctx, ds)
	}
	admit := func(claim *corev1.PersistentVolumeClaim, checkStorage func(opennebula.Datastore) error) error {
		_, _, message, err := s.verifyValidationDatastore(ctx, *id, checkStorage)
		if err != nil {
			return err
		}
		if message != "" {
			return errors.New(message)
		}
		if claim != nil {
			if err := s.verifyValidationClaim(ctx, claim); err != nil {
				return err
			}
		}
		_, err = inventorycache.ReadValidationDatastore(ctx, s.apiReader, *id, ds)
		return err
	}
	recordStarted := func() error {
		now := metav1.Now()
		ds.Status.Validation = inventoryv1alpha1.OpenNebulaDatastoreValidationStatus{
			LastRunTime: &now, LastRunNonce: nonce, Phase: inventoryv1alpha1.ValidationPhaseRunning,
			JobName: jobName, Message: "validation job created",
		}
		return s.client.Status().Update(ctx, ds)
	}
	jobErr := s.apiReader.Get(ctx, ctrlclient.ObjectKeyFromObject(job), job)
	createJob := apierrors.IsNotFound(jobErr)
	if jobErr != nil && !createJob {
		return jobErr
	}
	terminal := validationJobTerminalCondition(job)
	succeeded := terminal != nil && terminal.Type == batchv1.JobComplete
	start := &ds.Status.Validation
	if createJob && start.LastRunNonce == nonce && start.JobName == jobName &&
		start.LastRunTime != nil && !start.LastRunTime.IsZero() {
		before := ds.DeepCopy().Status
		start.Message = manualValidationMissingJobMessage
		refreshValidationDisplay(&ds.Status)
		meta.SetStatusCondition(&ds.Status.Conditions, datastoreValidationCondition(ds, ds.Status.Backend, *start))
		if apiequality.Semantic.DeepEqual(before, ds.Status) {
			return nil
		}
		return s.client.Status().Update(ctx, ds)
	}
	pvcErr := s.apiReader.Get(ctx, ctrlclient.ObjectKeyFromObject(pvc), pvc)
	missingClaim := apierrors.IsNotFound(pvcErr)
	held := jobErr == nil && validationJobHeld(job, pvc)
	if missingClaim && jobErr == nil {
		if held {
			return fmt.Errorf("held validation Job %s has no current request claim", jobName)
		}
		return recordWait(fmt.Errorf("validation Job %s has no observed PVC", jobName))
	}
	if pvcErr != nil && !missingClaim {
		if jobErr == nil && succeeded {
			return recordWait(pvcErr)
		}
		return pvcErr
	}
	var expectedJob *batchv1.Job
	if createJob || held {
		var err error
		expectedJob, err = s.buildValidationJob(ds, jobName, pvcName)
		if err != nil {
			return recordWait(err)
		}
	}
	if missingClaim {
		pvcObj, err := s.buildValidationPVC(ds, pvcName)
		if err != nil {
			return recordWait(err)
		}
		class, err := s.readValidationStorageClass(ctx, ptr.Deref(pvcObj.Spec.StorageClassName, ""), *id)
		if err != nil {
			return recordWait(err)
		}
		if err := admit(nil, func(datastore opennebula.Datastore) error {
			return s.recheckValidationStorageClass(ctx, class, datastore)
		}); err != nil {
			return recordWait(err)
		}
		if err := s.client.Create(ctx, pvcObj); err != nil {
			return err
		}
		pvc = pvcObj
	}
	if createJob {
		if err := requireUnpinnedValidationClaim(pvc); err != nil {
			return err
		}
	}
	if createJob || held {
		if !validationClaimMatches(pvc, manualValidationRequest(ds), *id, pvcName) {
			if held {
				return fmt.Errorf("held validation Job %s has no current request claim", jobName)
			}
			return recordWait(fmt.Errorf("PVC %s/%s is not controlled by OpenNebulaDatastore %s", pvc.Namespace, pvc.Name, ds.Name))
		}
		if err := inventoryv1alpha1.CheckManualValidationClaimTemplate(ds, pvc); err != nil {
			if held {
				return err
			}
			return recordWait(err)
		}
		backing, _, err := s.boundValidationDatastore(ctx, pvc, *id)
		if err != nil {
			if held {
				return err
			}
			return recordWait(err)
		}
		if err := admit(pvc, nil); err != nil {
			if held {
				return err
			}
			return recordWait(err)
		}
		if err := s.recheckValidationBacking(ctx, pvc, backing); err != nil {
			if held {
				return err
			}
			return recordWait(err)
		}
		if err := s.startValidationJob(ctx, job, expectedJob, createJob, pvc, backing, ds.Generation, func() error {
			if err := s.verifyDisposableValidationBacking(ctx, pvc, backing, *id); err != nil {
				return err
			}
			if err := admit(pvc, nil); err != nil {
				return err
			}
			if err := s.recheckValidationClaimBacking(ctx, pvc, backing); err != nil {
				return err
			}
			current, err := inventorycache.ReadValidationDatastore(ctx, s.apiReader, *id, ds)
			if err != nil {
				return err
			}
			if current.Spec.Validation.Mode != inventoryv1alpha1.DatastoreValidationModeManual ||
				manualValidationRequest(current) != manualValidationRequest(ds) {
				return fmt.Errorf("manual validation request changed before fio start")
			}
			return inventoryv1alpha1.CheckManualValidationClaimTemplate(current, pvc)
		}); err != nil {
			return err
		}
		return recordStarted()
	}
	owned := manualValidationOwnsResource(ds, job) && manualValidationOwnsResource(ds, pvc)
	if !owned || !validationJobOwnsClaimBinding(job, pvc) {
		return recordWait(fmt.Errorf("validation Job %s and PVC %s cannot be tied to this run; resources retained for operator verification", job.Name, pvc.Name))
	}
	if err := s.confirmValidationJobStart(ctx, job, pvc); err != nil {
		return err
	}
	if !succeeded {
		if err := s.checkExistingValidationBacking(ctx, pvc); err != nil {
			return recordWait(err)
		}
	}
	if terminal == nil {
		if authorization := job.Annotations[validationStartAuthorized]; authorization != "" && authorization == string(job.UID) &&
			(ds.Status.Validation.LastRunNonce != nonce || ds.Status.Validation.LastRunTime == nil) {
			return recordStarted()
		}
		return nil
	}

	now := metav1.Now()
	status := ds.Status.Validation
	status.LastCompletedTime = &now
	status.LastRunNonce = nonce
	status.Result = inventoryv1alpha1.ValidationResult{}
	status.Phase = inventoryv1alpha1.ValidationPhaseFailed
	status.Message = "validation failed"
	summary := ""
	if succeeded {
		attempt, err := s.validationResultPod(ctx, job, corev1.PodSucceeded, pvc)
		if err != nil {
			return recordWait(err)
		}
		body, logErr, err := s.validationJobLogs(ctx, attempt, pvc.Name, nil)
		if err != nil {
			return recordWait(err)
		}
		status.Phase = inventoryv1alpha1.ValidationPhaseSucceeded
		status.Message = "validation completed successfully"
		if logErr == nil {
			if result, _, err := parseFIOResult(body); err == nil {
				status.Result = result
				summary = fioMetricsDisplay(result, "first-job read p99")
			}
		}
	}
	if !succeeded {
		attempt, err := s.validationResultPod(ctx, job, corev1.PodFailed, pvc)
		if err != nil {
			return recordWait(err)
		}
		if attempt != nil {
			if err := s.recheckValidationResultPod(ctx, attempt, pvc.Name); err != nil {
				return recordWait(err)
			}
		}
	}
	if _, err := s.verifyValidationResultBacking(ctx, job, pvc, *id); err != nil {
		return recordWait(err)
	}
	ds.Status.Validation = status
	ds.Status.LastValidationSummary = summary
	refreshValidationDisplay(&ds.Status)
	if err := s.client.Status().Update(ctx, ds); err != nil {
		return err
	}
	return s.cleanupManualValidation(ctx, ds, job, pvc)
}

func manualValidationOwnsResource(ds *inventoryv1alpha1.OpenNebulaDatastore, object ctrlclient.Object) bool {
	if claim, ok := object.(*corev1.PersistentVolumeClaim); ok {
		nonce := ds.Spec.Validation.RunNonce
		return ds.Spec.Discovery.OpenNebulaDatastoreID != nil &&
			validationClaimMatches(claim, manualValidationRequest(ds), *ds.Spec.Discovery.OpenNebulaDatastoreID,
				inventoryv1alpha1.ValidationResourceName(validationPVCPrefix, ds.Name, nonce)) &&
			ptr.Deref(claim.Spec.StorageClassName, "") == ds.Spec.Validation.JobTemplate.StorageClassName
	}
	owner := validationDatastoreOwner(ds)
	ref := metav1.GetControllerOfNoCopy(object)
	return object.GetUID() != "" && ref != nil && ref.UID == owner.UID &&
		ref.Kind == owner.Kind && ref.Name == owner.Name && ref.APIVersion == owner.APIVersion
}

const historicalValidationMessage = ". Historical RC4 result without claim-specific backing proof. Job and claim retained for operator review."

func historicalValidationDisplay(phase, detail string) string {
	if detail == "" || detail == "-" {
		return "Historical " + phase
	}
	return "Historical " + phase + " (" + detail + ")"
}

func recordedBenchmarkDatastoreMatches(run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) bool {
	return ptr.Equal(run.Status.DatastoreID, run.Spec.DatastoreID) ||
		(run.Status.DatastoreID == nil && ptr.Deref(run.Spec.DatastoreID, -1) == 0)
}

func (s *Syncer) cleanupManualValidation(ctx context.Context, ds *inventoryv1alpha1.OpenNebulaDatastore, objects ...ctrlclient.Object) error {
	var owned []validationCleanupTarget
	for _, object := range objects {
		key := ctrlclient.ObjectKeyFromObject(object)
		if err := s.apiReader.Get(ctx, key, object); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return err
		}
		if !manualValidationOwnsResource(ds, object) {
			continue
		}
		if object.GetResourceVersion() == "" {
			return fmt.Errorf("manual validation resource %s has no resourceVersion for cleanup", key)
		}
		target, err := s.verifyValidationCleanupBacking(ctx, object)
		if err != nil {
			return err
		}
		owned = append(owned, target)
	}
	if err := s.verifyValidationCleanupReceipts(ctx, owned); err != nil {
		return err
	}
	for _, target := range owned {
		object := target.object
		key := ctrlclient.ObjectKeyFromObject(object)
		if err := s.recheckValidationCleanupBacking(ctx, target); err != nil {
			return err
		}
		if err := cleanupValidationResource(ctx, s.client, object); err != nil {
			if _, claim := object.(*corev1.PersistentVolumeClaim); claim && apierrors.IsForbidden(err) {
				return fmt.Errorf("manual cleanup required for validation PVC %s; have an authorized operator verify its request attribution to OpenNebulaDatastore %s (UID %s) and remove the exact claim: %w", key, ds.Name, ds.UID, err)
			}
			return fmt.Errorf("cleanup manual validation resource %s: %w", key, err)
		}
		if err := s.apiReader.Get(ctx, key, object); !apierrors.IsNotFound(err) {
			if err != nil {
				return err
			}
			return fmt.Errorf("manual validation resource %s still exists after deletion", key)
		}
	}
	return nil
}

func manualValidationRequest(ds *inventoryv1alpha1.OpenNebulaDatastore) inventoryv1alpha1.ValidationRequestIdentity {
	return inventoryv1alpha1.ValidationRequestIdentity{
		Kind: inventoryv1alpha1.ValidationDatastoreKind, Name: ds.Name, UID: ds.UID, Version: ds.Spec.Validation.RunNonce,
	}
}

func benchmarkValidationRequest(run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) inventoryv1alpha1.ValidationRequestIdentity {
	return inventoryv1alpha1.ValidationRequestIdentity{
		Kind: inventoryv1alpha1.ValidationBenchmarkKind, Name: run.Name, UID: run.UID, Version: strconv.FormatInt(run.Generation, 10),
	}
}

func validationClaimMatches(claim *corev1.PersistentVolumeClaim, request inventoryv1alpha1.ValidationRequestIdentity, datastore int, name string) bool {
	return claim.UID != "" && len(claim.OwnerReferences) == 0 && request.UID != "" && datastore >= 0 &&
		claim.Name == name && claim.Annotations[inventoryv1alpha1.ValidationClaimRequestAnnotation] == request.String() &&
		claim.Annotations[inventoryv1alpha1.ValidationClaimDatastoreAnnotation] == strconv.Itoa(datastore)
}

func validationDatastoreOwner(ds *inventoryv1alpha1.OpenNebulaDatastore) metav1.OwnerReference {
	return metav1.OwnerReference{
		APIVersion: inventoryv1alpha1.SchemeGroupVersion.String(), Kind: "OpenNebulaDatastore",
		Name: ds.Name, UID: ds.UID, Controller: ptr.To(true),
	}
}

func (s *Syncer) buildValidationPVC(ds *inventoryv1alpha1.OpenNebulaDatastore, pvcName string) (*corev1.PersistentVolumeClaim, error) {
	id := ds.Spec.Discovery.OpenNebulaDatastoreID
	if id == nil || *id < 0 {
		return nil, fmt.Errorf("validation claim requires a verified OpenNebula datastore ID")
	}
	size, accessModes, err := inventoryv1alpha1.ManualValidationClaimRequirements(ds)
	if err != nil {
		return nil, err
	}
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pvcName,
			Namespace: s.namespace,
			Annotations: map[string]string{
				inventoryv1alpha1.ValidationClaimDatastoreAnnotation: strconv.Itoa(*id),
				inventoryv1alpha1.ValidationClaimRequestAnnotation:   manualValidationRequest(ds).String(),
				validationStartBinding:                               validationPendingStart,
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      accessModes,
			StorageClassName: stringPtr(ds.Spec.Validation.JobTemplate.StorageClassName),
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: size,
				},
			},
		},
	}, nil
}

func (s *Syncer) buildBenchmarkPVC(run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, backend string, pvcName string) (*corev1.PersistentVolumeClaim, error) {
	id := ptr.Deref(run.Spec.DatastoreID, -1)
	if id < 0 {
		return nil, fmt.Errorf("benchmark claims require a nonnegative spec.datastoreID")
	}
	size, accessModes, err := inventoryv1alpha1.BenchmarkClaimRequirements(run.Spec, backend)
	if err != nil {
		return nil, err
	}
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pvcName,
			Namespace: s.namespace,
			Labels:    benchmarkResourceLabels(run),
			Annotations: map[string]string{
				inventoryv1alpha1.ValidationClaimDatastoreAnnotation: strconv.Itoa(id),
				inventoryv1alpha1.ValidationClaimRequestAnnotation:   benchmarkValidationRequest(run).String(),
				validationStartBinding:                               validationPendingStart,
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      accessModes,
			StorageClassName: stringPtr(run.Spec.StorageClassName),
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: size,
				},
			},
		},
	}, nil
}

func (s *Syncer) buildValidationJob(ds *inventoryv1alpha1.OpenNebulaDatastore, jobName, pvcName string) (*batchv1.Job, error) {
	image := ds.Spec.Validation.JobTemplate.Image
	if strings.TrimSpace(image) == "" {
		image = s.defaultValidationImage
	}
	policy := ds.Spec.Validation.JobTemplate.ImagePullPolicy
	if policy == "" {
		policy = defaultValidationImagePullPolicy
	}
	ttl := ds.Spec.Validation.JobTemplate.TTLSecondsAfterFinished
	command, args, err := validationFIOInvocation(ds.Spec.Validation.JobTemplate.FioArgs)
	if err != nil {
		return nil, err
	}
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:            jobName,
			Namespace:       s.namespace,
			OwnerReferences: []metav1.OwnerReference{validationDatastoreOwner(ds)},
		},
		Spec: batchv1.JobSpec{
			ActiveDeadlineSeconds:   validationActiveDeadlineSeconds(ds.Spec.Validation.JobTemplate.ActiveDeadlineSeconds),
			TTLSecondsAfterFinished: ttl,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					NodeSelector:  ds.Spec.Validation.JobTemplate.NodeSelector,
					Tolerations:   ds.Spec.Validation.JobTemplate.Tolerations,
					Containers: []corev1.Container{{
						Name:            "fio",
						Image:           image,
						ImagePullPolicy: policy,
						Command:         command,
						Args:            args,
						Resources:       ds.Spec.Validation.JobTemplate.Resources,
						VolumeMounts: []corev1.VolumeMount{{
							Name:      "data",
							MountPath: "/data",
						}},
					}},
					Volumes: []corev1.Volume{{
						Name: "data",
						VolumeSource: corev1.VolumeSource{
							PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
								ClaimName: pvcName,
							},
						},
					}},
				},
			},
		},
	}, nil
}

func (s *Syncer) buildBenchmarkJob(run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, jobName, pvcName string) (*batchv1.Job, error) {
	image := run.Spec.Image
	if strings.TrimSpace(image) == "" {
		image = s.defaultValidationImage
	}
	policy := run.Spec.ImagePullPolicy
	if policy == "" {
		policy = defaultValidationImagePullPolicy
	}
	ttl := run.Spec.TTLSecondsAfterFinished
	command, args, err := validationFIOInvocation(run.Spec.FioArgs)
	if err != nil {
		return nil, err
	}
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:            jobName,
			Namespace:       s.namespace,
			Labels:          benchmarkResourceLabels(run),
			OwnerReferences: []metav1.OwnerReference{benchmarkRunOwner(run)},
		},
		Spec: batchv1.JobSpec{
			ActiveDeadlineSeconds:   validationActiveDeadlineSeconds(run.Spec.ActiveDeadlineSeconds),
			TTLSecondsAfterFinished: ttl,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: benchmarkResourceLabels(run),
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					NodeSelector:  run.Spec.NodeSelector,
					Tolerations:   run.Spec.Tolerations,
					Containers: []corev1.Container{{
						Name:            "fio",
						Image:           image,
						ImagePullPolicy: policy,
						Command:         command,
						Args:            args,
						Resources:       run.Spec.Resources,
						VolumeMounts: []corev1.VolumeMount{{
							Name:      "data",
							MountPath: "/data",
						}},
					}},
					Volumes: []corev1.Volume{{
						Name: "data",
						VolumeSource: corev1.VolumeSource{
							PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
								ClaimName: pvcName,
							},
						},
					}},
				},
			},
		},
	}, nil
}

func validationJobTerminalCondition(job *batchv1.Job) *batchv1.JobCondition {
	if !job.DeletionTimestamp.IsZero() || job.Status.Active != 0 ||
		ptr.Deref(job.Status.Ready, 0) != 0 || ptr.Deref(job.Status.Terminating, 0) != 0 {
		return nil
	}
	var terminal *batchv1.JobCondition
	failureTarget := false
	for i := range job.Status.Conditions {
		condition := &job.Status.Conditions[i]
		if condition.Status != corev1.ConditionTrue {
			continue
		}
		switch condition.Type {
		case batchv1.JobFailureTarget:
			failureTarget = true
		case batchv1.JobComplete, batchv1.JobFailed:
			if terminal != nil {
				return nil
			}
			terminal = condition
		}
	}
	if failureTarget && terminal != nil && terminal.Type == batchv1.JobComplete {
		return nil
	}
	return terminal
}

func (s *Syncer) validationJobLogs(ctx context.Context, attempt *corev1.Pod, claimName string, tail *int64) (body []byte, logErr, proofErr error) {
	if err := s.recheckValidationResultPod(ctx, attempt, claimName); err != nil {
		return nil, nil, err
	}
	req := s.kube.CoreV1().Pods(attempt.Namespace).GetLogs(attempt.Name, &corev1.PodLogOptions{Container: "fio", TailLines: tail})
	stream, logErr := req.Stream(ctx)
	if logErr == nil {
		body, logErr = io.ReadAll(stream)
		_ = stream.Close()
	}
	if err := s.recheckValidationResultPod(ctx, attempt, claimName); err != nil {
		return nil, nil, err
	}
	return body, logErr, nil
}

func (s *Syncer) recheckValidationResultPod(ctx context.Context, attempt *corev1.Pod, claimName string) error {
	live, err := s.kube.CoreV1().Pods(attempt.Namespace).Get(ctx, attempt.Name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("recheck validation result Pod %s: %w", attempt.Name, err)
	}
	if live.UID != attempt.UID || live.Name != attempt.Name || live.Namespace != attempt.Namespace ||
		live.Status.Phase != attempt.Status.Phase || !live.DeletionTimestamp.IsZero() ||
		!apiequality.Semantic.DeepEqual(metav1.GetControllerOfNoCopy(live), metav1.GetControllerOfNoCopy(attempt)) {
		return fmt.Errorf("validation result Pod %s identity changed", attempt.Name)
	}
	actual, err := verifiedFIOContainer(&live.Spec, claimName)
	if err != nil {
		return fmt.Errorf("recheck validation result Pod %s: %w", attempt.Name, err)
	}
	expected := &attempt.Spec.Containers[0]
	if actual.Image != expected.Image || !slices.Equal(actual.Args, expected.Args) {
		return fmt.Errorf("validation result Pod %s differs from the verified fio invocation", attempt.Name)
	}
	return nil
}

func (s *Syncer) validationResultPod(ctx context.Context, job *batchv1.Job, phase corev1.PodPhase, claim *corev1.PersistentVolumeClaim) (*corev1.Pod, error) {
	if job.UID == "" {
		return nil, fmt.Errorf("validation Job %s has no Kubernetes UID", job.Name)
	}
	workload, err := verifiedFIOContainer(&job.Spec.Template.Spec, claim.Name)
	if err != nil {
		return nil, fmt.Errorf("validation Job %s: %w", job.Name, err)
	}
	pods, err := s.kube.CoreV1().Pods(job.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "job-name=" + job.Name,
	})
	if err != nil {
		return nil, err
	}
	if pods.Continue != "" {
		return nil, fmt.Errorf("incomplete Pod census for validation Job %s", job.Name)
	}
	var attempt *corev1.Pod
	for i := range pods.Items {
		pod := &pods.Items[i]
		owner := metav1.GetControllerOfNoCopy(pod)
		if pod.UID == "" || pod.Status.Phase != phase || owner == nil ||
			owner.UID != job.UID || owner.Name != job.Name || owner.Kind != "Job" ||
			owner.APIVersion != batchv1.SchemeGroupVersion.String() {
			continue
		}
		if !pod.DeletionTimestamp.IsZero() {
			return nil, fmt.Errorf("validation result Pod %s is terminating", pod.Name)
		}
		actual, err := verifiedFIOContainer(&pod.Spec, claim.Name)
		if err != nil {
			return nil, fmt.Errorf("validation result Pod %s: %w", pod.Name, err)
		}
		if pod.Namespace != claim.Namespace || actual.Image != workload.Image || !slices.Equal(actual.Args, workload.Args) {
			return nil, fmt.Errorf("validation result Pod %s differs from the verified fio invocation", pod.Name)
		}
		if attempt != nil && phase == corev1.PodSucceeded {
			return nil, fmt.Errorf("multiple successful pods owned by validation Job %s (UID %s)", job.Name, job.UID)
		}
		if attempt == nil || pod.CreationTimestamp.After(attempt.CreationTimestamp.Time) ||
			(pod.CreationTimestamp.Equal(&attempt.CreationTimestamp) && pod.Name > attempt.Name) {
			attempt = pod
		}
	}
	if attempt == nil {
		uncounted := job.Status.UncountedTerminatedPods
		if phase == corev1.PodFailed && len(pods.Items) == 0 &&
			job.Status.Failed == 0 && job.Status.Succeeded == 0 &&
			(uncounted == nil || (len(uncounted.Failed) == 0 && len(uncounted.Succeeded) == 0)) {
			return nil, nil
		}
		return nil, fmt.Errorf("no %s pod owned by validation Job %s (UID %s)", phase, job.Name, job.UID)
	}
	return attempt, nil
}

func (s *Syncer) recheckValidationResultJob(ctx context.Context, job *batchv1.Job) error {
	current := &batchv1.Job{}
	if err := s.apiReader.Get(ctx, ctrlclient.ObjectKeyFromObject(job), current); err != nil {
		return err
	}
	if job.UID == "" || job.ResourceVersion == "" || current.UID != job.UID ||
		current.ResourceVersion != job.ResourceVersion || !current.DeletionTimestamp.IsZero() {
		return fmt.Errorf("validation Job %s changed during result verification", job.Name)
	}
	return nil
}

func validationLogExcerpt(body []byte) string {
	trimmed := strings.TrimSpace(string(body))
	if len(trimmed) > 4000 {
		return trimmed[len(trimmed)-4000:]
	}
	return trimmed
}

func benchmarkThresholdFailure(result inventoryv1alpha1.ValidationResult, p99Nanoseconds *float64, thresholds inventoryv1alpha1.BenchmarkThresholds) string {
	if thresholds.MinReadIops != nil && (result.ReadIops == nil || *result.ReadIops < *thresholds.MinReadIops) {
		return fmt.Sprintf("read IOPS below threshold: got %s, want >= %d", pointerInt64Display(result.ReadIops), *thresholds.MinReadIops)
	}
	if thresholds.MinWriteIops != nil && (result.WriteIops == nil || *result.WriteIops < *thresholds.MinWriteIops) {
		return fmt.Sprintf("write IOPS below threshold: got %s, want >= %d", pointerInt64Display(result.WriteIops), *thresholds.MinWriteIops)
	}
	if thresholds.MinReadBwBytes != nil && (result.ReadBwBytes == nil || *result.ReadBwBytes < *thresholds.MinReadBwBytes) {
		return fmt.Sprintf("read bandwidth below threshold: got %s, want >= %d", pointerInt64Display(result.ReadBwBytes), *thresholds.MinReadBwBytes)
	}
	if thresholds.MinWriteBwBytes != nil && (result.WriteBwBytes == nil || *result.WriteBwBytes < *thresholds.MinWriteBwBytes) {
		return fmt.Sprintf("write bandwidth below threshold: got %s, want >= %d", pointerInt64Display(result.WriteBwBytes), *thresholds.MinWriteBwBytes)
	}
	if limit := thresholds.MaxLatencyP99Micros; limit != nil {
		if p99Nanoseconds == nil {
			return fmt.Sprintf("p99 latency is missing for an active fio direction: want <= %d us", *limit)
		}
		if *p99Nanoseconds > float64(*limit)*1000 {
			return fmt.Sprintf("maximum reported p99 latency above threshold: got %g us, want <= %d us", *p99Nanoseconds/1000, *limit)
		}
	}
	return ""
}

func pointerInt64Display(value *int64) string {
	if value == nil {
		return "<missing>"
	}
	return strconv.FormatInt(*value, 10)
}

func parseFIOResult(payload []byte) (inventoryv1alpha1.ValidationResult, *float64, error) {
	trimmed := strings.TrimSpace(string(payload))
	start := strings.Index(trimmed, "{")
	end := strings.LastIndex(trimmed, "}")
	if start < 0 || end < start {
		return inventoryv1alpha1.ValidationResult{}, nil, fmt.Errorf("fio result did not include a JSON object")
	}
	var decoded struct {
		Jobs []struct {
			Read  fioDirectionReport `json:"read"`
			Write fioDirectionReport `json:"write"`
		} `json:"jobs"`
	}
	if err := json.Unmarshal([]byte(trimmed[start:end+1]), &decoded); err != nil {
		return inventoryv1alpha1.ValidationResult{}, nil, err
	}
	if len(decoded.Jobs) == 0 {
		return inventoryv1alpha1.ValidationResult{}, nil, fmt.Errorf("fio result did not include jobs")
	}
	var worstP99 *float64
	completeP99 := true
	for _, job := range decoded.Jobs {
		for _, direction := range []fioDirectionReport{job.Read, job.Write} {
			if !direction.active() {
				continue
			}
			p99 := direction.ClatNS.Percentile["99.000000"]
			if p99 == nil || *p99 < 0 {
				completeP99 = false
			} else if worstP99 == nil || *p99 > *worstP99 {
				worstP99 = p99
			}
		}
	}
	job := decoded.Jobs[0]
	result := inventoryv1alpha1.ValidationResult{
		ReadIops:         fioIOPS(job.Read.IOPS),
		WriteIops:        fioIOPS(job.Write.IOPS),
		ReadBwBytes:      job.Read.BWBytes,
		WriteBwBytes:     job.Write.BWBytes,
		LatencyP50Micros: percentileMicros(job.Read.ClatNS.Percentile, "50.000000"),
		LatencyP99Micros: percentileMicros(job.Read.ClatNS.Percentile, "99.000000"),
	}
	if result == (inventoryv1alpha1.ValidationResult{}) && worstP99 == nil {
		return result, nil, fmt.Errorf("fio result did not include metrics")
	}
	if !completeP99 {
		worstP99 = nil
	}
	return result, worstP99, nil
}

type fioDirectionReport struct {
	IOPS     *float64 `json:"iops"`
	BWBytes  *int64   `json:"bw_bytes"`
	TotalIOs int64    `json:"total_ios"`
	IOBytes  int64    `json:"io_bytes"`
	ClatNS   struct {
		Samples    int64               `json:"N"`
		Percentile map[string]*float64 `json:"percentile"`
	} `json:"clat_ns"`
}

func (r fioDirectionReport) active() bool {
	return r.TotalIOs > 0 || r.IOBytes > 0 || ptr.Deref(r.IOPS, 0) > 0 || ptr.Deref(r.BWBytes, 0) > 0 ||
		r.ClatNS.Samples > 0 || len(r.ClatNS.Percentile) != 0
}

func fioIOPS(value *float64) *int64 {
	if value == nil || *value < 0 || *value >= math.MaxInt64 {
		return nil
	}
	return ptr.To(int64(*value))
}

func isTerminalValidationPhase(phase string) bool {
	switch phase {
	case inventoryv1alpha1.ValidationPhaseSucceeded, inventoryv1alpha1.ValidationPhaseFailed:
		return true
	default:
		return false
	}
}

func cleanupValidationResource(ctx context.Context, client ctrlclient.Client, obj ctrlclient.Object) error {
	opts := []ctrlclient.DeleteOption{}
	if uid := obj.GetUID(); uid != "" {
		preconditions := ctrlclient.Preconditions{UID: &uid}
		if rv := obj.GetResourceVersion(); rv != "" {
			preconditions.ResourceVersion = &rv
		}
		opts = append(opts, preconditions)
	}
	if _, ok := obj.(*batchv1.Job); ok {
		opts = append(opts, ctrlclient.PropagationPolicy(metav1.DeletePropagationBackground))
	}
	if err := client.Delete(ctx, obj, opts...); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

func benchmarkRunOwner(run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) metav1.OwnerReference {
	return metav1.OwnerReference{
		APIVersion: inventoryv1alpha1.SchemeGroupVersion.String(),
		Kind:       "OpenNebulaDatastoreBenchmarkRun",
		Name:       run.Name,
		UID:        run.UID,
		Controller: ptr.To(true),
	}
}

func benchmarkResourceLabels(run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) map[string]string {
	labels := map[string]string{
		benchmarkLabelComponent: benchmarkComponentValue,
	}
	if run != nil {
		labels[benchmarkLabelRun] = run.Name
		if run.Spec.DatastoreID != nil && *run.Spec.DatastoreID >= 0 {
			labels[benchmarkLabelDatastoreID] = strconv.Itoa(*run.Spec.DatastoreID)
		}
	}
	return labels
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

func validationActiveDeadlineSeconds(value *int64) *int64 {
	if value != nil {
		return value
	}
	return int64Ptr(defaultValidationActiveDeadlineSeconds)
}

func int64Ptr(value int64) *int64 {
	return &value
}

func datastoreObjectName(id int) string {
	return fmt.Sprintf("ds-%d", id)
}

func normalizeDatastore(ds datastoreSchema.Datastore, compatibility []int) opennebula.Datastore {
	result := opennebula.NormalizeDatastore(ds)
	result.CompatibleSystemDatastores = compatibility
	return result
}

func isSystemDatastore(ds opennebula.Datastore) bool {
	return strings.EqualFold(strings.TrimSpace(ds.Category), string(datastoreSchema.System))
}

func datastoreCRDType(ds opennebula.Datastore) string {
	switch strings.ToUpper(strings.TrimSpace(ds.Category)) {
	case string(datastoreSchema.Image):
		return string(datastoreSchema.Image)
	case string(datastoreSchema.System):
		return string(datastoreSchema.System)
	case string(datastoreSchema.File):
		return string(datastoreSchema.File)
	case "":
		return "UNKNOWN"
	default:
		return strings.ToUpper(strings.TrimSpace(ds.Category))
	}
}

func datastoreCRDBackend(ds opennebula.Datastore) string {
	for _, candidate := range []string{ds.Backend, ds.Type, ds.TMMad, ds.DSMad} {
		switch strings.ToLower(strings.TrimSpace(candidate)) {
		case "ceph", "rbd", "ceph-rbd":
			return "ceph-rbd"
		case "cephfs":
			return "cephfs"
		}
	}
	return "local"
}

func normalizeDatastoreBackend(ds datastoreSchema.Datastore) string {
	if backend, err := ds.Template.GetStr(sharedBackendAttr); err == nil {
		switch strings.ToLower(strings.TrimSpace(backend)) {
		case "ceph", "rbd", "ceph-rbd":
			return "ceph-rbd"
		case "cephfs":
			return "cephfs"
		}
	}
	return datastoreCRDBackend(opennebula.NormalizeDatastore(ds))
}

const unknownCapacityDisplay = "Unknown / Unknown (-)"

func datastoreDisplayName(item inventoryv1alpha1.OpenNebulaDatastore, ds inventoryv1alpha1.OpenNebulaDatastoreOpenNebulaStatus) string {
	if strings.TrimSpace(ds.Name) != "" {
		return ds.Name
	}
	if strings.TrimSpace(item.Spec.DisplayName) != "" {
		return item.Spec.DisplayName
	}
	if ds.ID != nil {
		return datastoreObjectName(*ds.ID)
	}
	return item.Name
}

func expectedBackendMismatch(expected, actual string) bool {
	trimmed := strings.ToLower(strings.TrimSpace(expected))
	return trimmed != "" && trimmed != "unknown" && trimmed != strings.ToLower(strings.TrimSpace(actual))
}

func datastoreHealthForDisplay(totalBytes int64, expectedBackend, actualBackend string) string {
	if totalBytes <= 0 {
		return inventoryv1alpha1.DatastoreHealthInvalid
	}
	if expectedBackendMismatch(expectedBackend, actualBackend) {
		return inventoryv1alpha1.DatastoreHealthBackendMismatch
	}
	return inventoryv1alpha1.DatastoreHealthHealthy
}

func datastorePhaseForDisplay(health string, enabled bool, allowed bool, maintenanceMode bool, referencedByStorageClass bool) string {
	if health != inventoryv1alpha1.DatastoreHealthHealthy {
		return inventoryv1alpha1.DatastorePhaseUnavailable
	}
	if maintenanceMode || !enabled || !allowed {
		return inventoryv1alpha1.DatastorePhaseDisabled
	}
	if referencedByStorageClass {
		return inventoryv1alpha1.DatastorePhaseEnabled
	}
	return inventoryv1alpha1.DatastorePhaseAvailable
}

func storageClassesDisplay(values []string) string {
	if len(values) == 0 {
		return "-"
	}
	return strings.Join(values, ",")
}

func formatCapacityDisplay(freeBytes, totalBytes int64) string {
	if totalBytes <= 0 {
		return unknownCapacityDisplay
	}
	usedBytes := maxInt64(totalBytes-freeBytes, 0)
	usedPercent := int(math.Round((float64(usedBytes) / float64(totalBytes)) * 100))
	return fmt.Sprintf("%s / %s (%d%%)", humanizeBytes(freeBytes), humanizeBytes(totalBytes), usedPercent)
}

func humanizeBytes(value int64) string {
	if value <= 0 {
		return "0 KB"
	}
	units := []string{"KB", "MB", "GB", "TB", "PB"}
	scaled := float64(value) / 1024.0
	unitIdx := 0
	for scaled >= 1024.0 && unitIdx < len(units)-1 {
		scaled /= 1024.0
		unitIdx++
	}
	return fmt.Sprintf("%d %s", int(math.Round(scaled)), units[unitIdx])
}

func validationMetricsDisplay(status inventoryv1alpha1.OpenNebulaDatastoreStatus) string {
	validation := status.Validation
	if validation.Phase != inventoryv1alpha1.ValidationPhaseSucceeded {
		return "-"
	}
	if strings.Contains(validation.Message, historicalValidationMessage) {
		metrics := fioMetricsDisplay(validation.Result, "p99")
		if metrics == "-" {
			return "-"
		}
		return historicalValidationDisplay(validation.Phase, metrics)
	}
	return recordedFIOMetricsDisplay(validation.Result, status.LastValidationSummary)
}

func benchmarkSummaryDisplay(status inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus) string {
	if status.Phase != inventoryv1alpha1.ValidationPhaseSucceeded {
		return "-"
	}
	return recordedFIOMetricsDisplay(status.Result, status.Summary)
}

func recordedFIOMetricsDisplay(result inventoryv1alpha1.ValidationResult, summary string) string {
	current := fioMetricsDisplay(result, "first-job read p99")
	if summary == current {
		return current
	}
	return fioMetricsDisplay(result, "p99")
}

func fioMetricsDisplay(result inventoryv1alpha1.ValidationResult, latencyLabel string) string {
	if result.ReadIops == nil && result.WriteIops == nil && result.LatencyP99Micros == nil {
		return "-"
	}
	return fmt.Sprintf("R:%s W:%s %s:%s", compactIOPS(result.ReadIops), compactIOPS(result.WriteIops), latencyLabel, humanizeLatency(result.LatencyP99Micros))
}

func (s *Syncer) validationEligible(ds inventoryv1alpha1.OpenNebulaDatastore, datastore opennebula.Datastore) bool {
	return datastore.Backend != "cephfs" && ds.Spec.Validation.Mode == inventoryv1alpha1.DatastoreValidationModeManual &&
		s.validateValidationDatastorePlacement(datastore, nil) == nil
}

func isValidationMissingJobHeld(status inventoryv1alpha1.OpenNebulaDatastoreValidationStatus) bool {
	return status.Phase == inventoryv1alpha1.ValidationPhaseRunning && status.Message == manualValidationMissingJobMessage
}

func refreshValidationDisplay(status *inventoryv1alpha1.OpenNebulaDatastoreStatus) {
	status.ValidationLastOutcome = validationLastOutcome(status.Validation)
	status.LastValidationPhase = validationPhaseDisplay(status.Validation)
	status.LastValidationSummary = validationSummaryDisplay(*status)
}

func validationLastOutcome(status inventoryv1alpha1.OpenNebulaDatastoreValidationStatus) string {
	if strings.Contains(status.Message, historicalValidationMessage) {
		return historicalValidationDisplay(status.Phase, "")
	}
	if isValidationMissingJobHeld(status) {
		return "Held"
	}
	switch status.Phase {
	case inventoryv1alpha1.ValidationPhaseSucceeded:
		return "Succeeded"
	case inventoryv1alpha1.ValidationPhaseFailed:
		return "Failed"
	case inventoryv1alpha1.ValidationPhaseRunning:
		return "Running"
	default:
		return "Unknown"
	}
}

func validationPhaseDisplay(status inventoryv1alpha1.OpenNebulaDatastoreValidationStatus) string {
	if strings.Contains(status.Message, historicalValidationMessage) {
		return historicalValidationDisplay(status.Phase, "")
	}
	if isValidationMissingJobHeld(status) {
		return "Held"
	}
	if strings.TrimSpace(status.Phase) == "" {
		return inventoryv1alpha1.ValidationPhaseIdle
	}
	return status.Phase
}

func validationAgeDisplay(status inventoryv1alpha1.OpenNebulaDatastoreValidationStatus) string {
	if strings.Contains(status.Message, historicalValidationMessage) {
		if status.LastCompletedTime == nil {
			return "Historical (completion time unavailable)"
		}
		return "Historical (" + humanizeDurationSince(status.LastCompletedTime.Time) + ")"
	}
	if status.LastCompletedTime != nil {
		return humanizeDurationSince(status.LastCompletedTime.Time)
	}
	if status.LastRunTime != nil {
		return humanizeDurationSince(status.LastRunTime.Time)
	}
	return "-"
}

func validationSummaryDisplay(datastoreStatus inventoryv1alpha1.OpenNebulaDatastoreStatus) string {
	status := datastoreStatus.Validation
	if isValidationMissingJobHeld(status) {
		return status.Message
	}
	metrics := validationMetricsDisplay(datastoreStatus)
	if strings.Contains(status.Message, historicalValidationMessage) && metrics == "-" {
		return historicalValidationDisplay(status.Phase, "")
	}
	if metrics != "-" {
		return metrics
	}
	switch status.Phase {
	case inventoryv1alpha1.ValidationPhaseRunning:
		return "Running"
	case inventoryv1alpha1.ValidationPhaseFailed:
		if strings.TrimSpace(status.Message) != "" {
			return status.Message
		}
		return "Failed"
	default:
		return "-"
	}
}

func benchmarkCompletedAfter(left, right *metav1.Time) bool {
	if left == nil {
		return false
	}
	if right == nil {
		return true
	}
	return left.After(right.Time)
}

func (s *Syncer) defaultBenchmarkStorageClass(scs []storagev1.StorageClass, datastore opennebula.Datastore) *storagev1.StorageClass {
	var selected *storagev1.StorageClass
	for i := range scs {
		sc := &scs[i]
		if (selected == nil || sc.Name < selected.Name) && s.validateNewValidationStorageClass(sc, datastore.ID) == nil &&
			s.validateValidationClassPlacement(sc, datastore) == nil {
			selected = sc
		}
	}
	return selected
}

func humanizeDurationSince(ts time.Time) string {
	if ts.IsZero() {
		return "-"
	}
	d := time.Since(ts)
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d.Round(time.Second).Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d.Round(time.Minute).Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh", int(d.Round(time.Hour).Hours()))
	default:
		return fmt.Sprintf("%dd", int(d.Round(24*time.Hour).Hours()/24))
	}
}

func compactIOPS(value *int64) string {
	if value == nil {
		return "-"
	}
	v := float64(*value)
	switch {
	case v >= 1_000_000:
		return fmt.Sprintf("%dM", int(math.Round(v/1_000_000)))
	case v >= 1_000:
		return fmt.Sprintf("%dk", int(math.Round(v/1_000)))
	default:
		return fmt.Sprintf("%d", *value)
	}
}

func humanizeLatency(micros *int64) string {
	if micros == nil {
		return "-"
	}
	switch {
	case *micros < 1_000:
		return fmt.Sprintf("%dµs", *micros)
	case *micros < 1_000_000:
		return fmt.Sprintf("%dms", int(math.Round(float64(*micros)/1_000.0)))
	default:
		return fmt.Sprintf("%ds", int(math.Round(float64(*micros)/1_000_000.0)))
	}
}

func datastoreStateString(ds datastoreSchema.Datastore) string {
	state, err := ds.State()
	if err != nil {
		return "unknown"
	}
	return state.String()
}

func datastoreIDFromPV(pv corev1.PersistentVolume) (int, bool) {
	if pv.Annotations == nil {
		return 0, false
	}
	value := strings.TrimSpace(pv.Annotations[annotationDatastoreID])
	if value == "" {
		return 0, false
	}
	id, err := strconv.Atoi(value)
	return id, err == nil
}

func storageClassDatastoreIDs(sc storagev1.StorageClass) []int {
	identifiers := strings.Split(sc.Parameters["datastoreIDs"], ",")
	ids := make([]int, 0, len(identifiers))
	for _, identifier := range identifiers {
		id, err := strconv.Atoi(strings.TrimSpace(identifier))
		if err == nil && !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	return ids
}

func storageClassUsesDatastore(sc storagev1.StorageClass, datastoreID int) bool {
	return slices.Contains(storageClassDatastoreIDs(sc), datastoreID)
}

func (s *Syncer) validateNewValidationStorageClass(sc *storagev1.StorageClass, datastoreID int) error {
	if storageClassSignalsCephFS(*sc) {
		return fmt.Errorf("StorageClass %s: %w", sc.Name, opennebula.ErrCephFSInventoryValidationDisabled)
	}
	if !sc.DeletionTimestamp.IsZero() || sc.Provisioner != validationCSIProvisioner ||
		strings.TrimSpace(sc.Parameters["datastoreIDs"]) != strconv.Itoa(datastoreID) {
		return fmt.Errorf("StorageClass %s must select only OpenNebula datastore %d", sc.Name, datastoreID)
	}
	if volumeBindingMode(sc) != storagev1.VolumeBindingImmediate {
		return fmt.Errorf("StorageClass %s must use Immediate volume binding for new validation claims; choose an Immediate StorageClass for datastore %d", sc.Name, datastoreID)
	}
	policy := strings.TrimSpace(sc.Parameters["datastoreSelectionPolicy"])
	if policy == "" {
		policy = s.validationDefaultPolicy
	}
	if _, err := opennebula.NewDatastoreSelector(opennebula.DatastoreSelectionPolicy(policy)); err != nil {
		return fmt.Errorf("StorageClass %s has an unsupported datastore selection policy", sc.Name)
	}
	return nil
}

func (s *Syncer) validateValidationClassPlacement(sc *storagev1.StorageClass, datastore opennebula.Datastore) error {
	if err := s.validateValidationDatastorePlacement(datastore, sc.AllowedTopologies); err != nil {
		return fmt.Errorf("StorageClass %s %w", sc.Name, err)
	}
	return nil
}

func (s *Syncer) validateValidationDatastorePlacement(datastore opennebula.Datastore, terms []corev1.TopologySelectorTerm) error {
	allowed := s.validationAllowedTypes
	if allowed == nil {
		allowed = []string{"local", "ceph", "cephfs"}
	}
	if !opennebula.DatastoreTypeAllowed(datastore, allowed) {
		return errors.New("selects a datastore backend not allowed by the CSI controller")
	}
	if s.validationTopologyUnverified {
		return errors.New("controller topology gate is unverified")
	}
	if !s.validationTopologyDisabled && !opennebula.DatastoreSatisfiesStorageClassTopology(datastore, terms) {
		return fmt.Errorf("topology does not match verified system datastores for datastore %d", datastore.ID)
	}
	return nil
}

func noImmediateBenchmarkClass(datastoreID int) error {
	return fmt.Errorf("no eligible Immediate StorageClass selects OpenNebula datastore %d; provide an explicit suitable spec.storageClassName or make a matching Immediate class available", datastoreID)
}

func volumeBindingMode(sc *storagev1.StorageClass) storagev1.VolumeBindingMode {
	return ptr.Deref(sc.VolumeBindingMode, storagev1.VolumeBindingImmediate)
}

func (s *Syncer) readValidationStorageClass(ctx context.Context, name string, datastoreID int) (*storagev1.StorageClass, error) {
	if name == "" {
		return nil, fmt.Errorf("an explicit StorageClass is required for datastore %d", datastoreID)
	}
	var sc storagev1.StorageClass
	if err := s.apiReader.Get(ctx, ctrlclient.ObjectKey{Name: name}, &sc); err != nil {
		return nil, fmt.Errorf("cannot read StorageClass %s: %w", name, err)
	}
	if sc.UID == "" {
		return nil, fmt.Errorf("StorageClass %s has no Kubernetes UID", name)
	}
	if err := s.validateNewValidationStorageClass(&sc, datastoreID); err != nil {
		return nil, err
	}
	return &sc, nil
}

func (s *Syncer) recheckValidationStorageClass(ctx context.Context, admitted *storagev1.StorageClass, datastore opennebula.Datastore) error {
	current, err := s.readValidationStorageClass(ctx, admitted.Name, datastore.ID)
	if err != nil {
		return err
	}
	if current.UID != admitted.UID {
		return fmt.Errorf("StorageClass %s identity changed before claim creation", admitted.Name)
	}
	return s.validateValidationClassPlacement(current, datastore)
}

func (s *Syncer) verifyValidationClaim(ctx context.Context, claim *corev1.PersistentVolumeClaim) error {
	var current corev1.PersistentVolumeClaim
	if err := s.apiReader.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), &current); err != nil {
		return err
	}
	if claim.UID == "" || current.UID != claim.UID || current.ResourceVersion != claim.ResourceVersion || !current.DeletionTimestamp.IsZero() {
		return fmt.Errorf("PVC %s/%s changed during datastore verification", claim.Namespace, claim.Name)
	}
	return nil
}

func (s *Syncer) boundValidationDatastore(ctx context.Context, pvc *corev1.PersistentVolumeClaim, requested int) (corev1.PersistentVolume, string, error) {
	pv, name, err := s.validationDatastoreBinding(ctx, pvc, requested)
	if err != nil {
		return pv, "", err
	}
	if err := s.verifyDisposableValidationBacking(ctx, pvc, pv, requested); err != nil {
		return pv, "", err
	}
	return pv, name, nil
}

func (s *Syncer) recheckValidationBacking(ctx context.Context, pvc *corev1.PersistentVolumeClaim, backing corev1.PersistentVolume) error {
	current, err := s.readValidationClaimPV(ctx, pvc)
	if err != nil {
		return err
	}
	if current.UID != backing.UID || backing.ResourceVersion == "" || current.ResourceVersion != backing.ResourceVersion {
		return fmt.Errorf("PV %s changed after backing verification for PVC %s/%s", backing.Name, pvc.Namespace, pvc.Name)
	}
	return nil
}

func (s *Syncer) recheckValidationClaimBacking(ctx context.Context, pvc *corev1.PersistentVolumeClaim, backing corev1.PersistentVolume) error {
	if err := s.verifyValidationClaim(ctx, pvc); err != nil {
		return err
	}
	if err := s.recheckValidationBacking(ctx, pvc, backing); err != nil {
		return err
	}
	return s.verifyValidationClaim(ctx, pvc)
}

func (s *Syncer) verifyValidationResultBacking(ctx context.Context, job *batchv1.Job, pvc *corev1.PersistentVolumeClaim, requested int) (string, error) {
	backing, name, err := s.boundValidationDatastore(ctx, pvc, requested)
	if err != nil {
		return "", err
	}
	if err := verifyValidationStartReceipt(job, pvc, backing); err != nil {
		return "", err
	}
	if err := s.recheckValidationResultJob(ctx, job); err != nil {
		return "", err
	}
	return name, s.recheckValidationClaimBacking(ctx, pvc, backing)
}

func (s *Syncer) validationDatastoreBinding(ctx context.Context, pvc *corev1.PersistentVolumeClaim, requested int) (corev1.PersistentVolume, string, error) {
	if pvc.UID == "" || !pvc.DeletionTimestamp.IsZero() || pvc.Status.Phase != corev1.ClaimBound || pvc.Spec.VolumeName == "" {
		return corev1.PersistentVolume{}, "", fmt.Errorf("PVC %s/%s is waiting for a verified binding to datastore %d before fio can start", pvc.Namespace, pvc.Name, requested)
	}
	pv, err := s.readValidationClaimPV(ctx, pvc)
	if err != nil {
		return pv, "", err
	}
	id, name, ok := selectedDatastoreFromPV(pv)
	if !ok {
		return pv, "", fmt.Errorf("PV %s has no verified OpenNebula datastore identity", pv.Name)
	}
	if id != requested {
		return pv, "", fmt.Errorf("PV %s is backed by datastore %d, expected %d", pv.Name, id, requested)
	}
	return pv, name, nil
}

func (s *Syncer) readValidationClaimPV(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (corev1.PersistentVolume, error) {
	var pv corev1.PersistentVolume
	if err := s.apiReader.Get(ctx, ctrlclient.ObjectKey{Name: pvc.Spec.VolumeName}, &pv); err != nil {
		return pv, fmt.Errorf("cannot verify PV %s for PVC %s/%s: %w", pvc.Spec.VolumeName, pvc.Namespace, pvc.Name, err)
	}
	claim := pv.Spec.ClaimRef
	if pvc.UID == "" || pv.UID == "" || !pv.DeletionTimestamp.IsZero() || claim == nil || claim.UID != pvc.UID ||
		claim.Namespace != pvc.Namespace || claim.Name != pvc.Name {
		return pv, fmt.Errorf("PV %s does not verify its binding to PVC %s/%s", pv.Name, pvc.Namespace, pvc.Name)
	}
	return pv, nil
}

func (s *Syncer) verifyDisposableValidationBacking(ctx context.Context, pvc *corev1.PersistentVolumeClaim, pv corev1.PersistentVolume, id int) error {
	csi := pv.Spec.CSI
	if csi == nil || csi.Driver != validationCSIProvisioner {
		return fmt.Errorf("PV %s has no verified OpenNebula backing for PVC %s/%s; resources retained", pv.Name, pvc.Namespace, pvc.Name)
	}
	volumeName := "pvc-" + string(pvc.UID)
	if err := checkValidationPVBackend(pv); err != nil {
		return err
	}

	rawImageID := csi.VolumeAttributes[opennebula.ValidationImageIDAttribute]
	imageID, err := strconv.Atoi(rawImageID)
	if err != nil || imageID < 0 || strconv.Itoa(imageID) != rawImageID || id < 0 ||
		pv.Name != volumeName || csi.VolumeHandle != volumeName ||
		pv.Annotations["pv.kubernetes.io/provisioned-by"] != validationCSIProvisioner {
		return fmt.Errorf("PV %s does not prove disposable native disk backing for PVC %s/%s; resources retained", pv.Name, pvc.Namespace, pvc.Name)
	}
	if err := opennebula.VerifyValidationDisk(ctx, s.ctrl, imageID, id, string(pvc.UID)); err != nil {
		return fmt.Errorf("PV %s does not prove disposable native disk backing for PVC %s/%s; resources retained: %w", pv.Name, pvc.Namespace, pvc.Name, err)
	}
	return nil
}

func checkValidationPVBackend(pv corev1.PersistentVolume) error {
	csi := pv.Spec.CSI
	if csi != nil && (opennebula.IsSharedFilesystemVolumeID(csi.VolumeHandle) ||
		csi.VolumeAttributes["storage-provider.opennebula.sparkaiur.io/backend"] == "cephfs") {
		return fmt.Errorf("PV %s: %w", pv.Name, opennebula.ErrCephFSInventoryValidationDisabled)
	}
	return nil
}

func (s *Syncer) checkExistingValidationBacking(ctx context.Context, pvc *corev1.PersistentVolumeClaim) error {
	if pvc.Spec.VolumeName != "" {
		pv, err := s.readValidationClaimPV(ctx, pvc)
		if err == nil {
			return checkValidationPVBackend(pv)
		}
		if !apierrors.IsNotFound(err) {
			return err
		}
	}
	name := ptr.Deref(pvc.Spec.StorageClassName, "")
	if name == "" {
		return nil
	}
	var class storagev1.StorageClass
	if err := s.apiReader.Get(ctx, ctrlclient.ObjectKey{Name: name}, &class); err != nil {
		return ctrlclient.IgnoreNotFound(err)
	}
	if storageClassSignalsCephFS(class) {
		return fmt.Errorf("StorageClass %s: %w", name, opennebula.ErrCephFSInventoryValidationDisabled)
	}
	return nil
}

type validationCleanupTarget struct {
	object  ctrlclient.Object
	pv      *corev1.PersistentVolume
	job     ctrlclient.ObjectKey
	receipt validationClaimStartReceipt
}

var errValidationAllocationUnsettled = errors.New("native allocation outcome is unverified")

func (s *Syncer) verifyValidationCleanupBacking(ctx context.Context, object ctrlclient.Object) (validationCleanupTarget, error) {
	target := validationCleanupTarget{object: object}
	pvc, claim := object.(*corev1.PersistentVolumeClaim)
	if !claim {
		return target, nil
	}
	if pvc.Spec.VolumeName == "" && pvc.Status.Phase != corev1.ClaimBound && pvc.Status.Phase != corev1.ClaimLost {
		if err := requireUnpinnedValidationClaim(pvc); err != nil {
			return target, err
		}
		if err := s.checkExistingValidationBacking(ctx, pvc); err != nil {
			return target, err
		}
		if pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName != "" {
			return target, fmt.Errorf("unbound fio PVC %s/%s (UID %s) for %s retained for operator review: %w",
				pvc.Namespace, pvc.Name, pvc.UID, pvc.Annotations[inventoryv1alpha1.ValidationClaimRequestAnnotation], errValidationAllocationUnsettled)
		}
		return target, nil
	}
	id, err := strconv.Atoi(pvc.Annotations[inventoryv1alpha1.ValidationClaimDatastoreAnnotation])
	if err != nil || id < 0 {
		return target, fmt.Errorf("PVC %s/%s has no verified datastore for cleanup; resources retained", pvc.Namespace, pvc.Name)
	}
	pv, _, err := s.boundValidationDatastore(ctx, pvc, id)
	if err != nil {
		return target, err
	}
	request, ok := inventoryv1alpha1.ParseValidationRequestIdentity(pvc.Annotations[inventoryv1alpha1.ValidationClaimRequestAnnotation])
	if !ok {
		return target, fmt.Errorf("PVC %s/%s has no exact fio request for cleanup", pvc.Namespace, pvc.Name)
	}
	if _, pinned := pvc.Annotations[validationStartJobUID]; pinned || pvc.Annotations[validationStartBinding] != validationPendingStart {
		target.receipt, err = readValidationClaimStartReceipt(pvc, pv)
		if err != nil {
			return target, err
		}
	}
	prefix, version := validationJobPrefix, request.Version
	if request.Kind == inventoryv1alpha1.ValidationBenchmarkKind {
		prefix = benchmarkJobPrefix
		version = fmt.Sprintf("%d-gen-%s", id, request.Version)
	}
	target.job = ctrlclient.ObjectKey{Namespace: pvc.Namespace, Name: inventoryv1alpha1.ValidationResourceName(prefix, request.Name, version)}
	target.pv = &pv
	return target, nil
}

func (s *Syncer) verifyValidationCleanupReceipts(ctx context.Context, targets []validationCleanupTarget) error {
	jobs := make(map[ctrlclient.ObjectKey]*batchv1.Job)
	for _, target := range targets {
		if job, ok := target.object.(*batchv1.Job); ok {
			jobs[ctrlclient.ObjectKeyFromObject(job)] = job
		}
	}
	for _, target := range targets {
		if target.pv == nil {
			continue
		}
		claim := target.object.(*corev1.PersistentVolumeClaim)
		var job batchv1.Job
		err := s.apiReader.Get(ctx, target.job, &job)
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		if err == nil {
			planned := jobs[target.job]
			if planned == nil || planned.UID != job.UID || planned.ResourceVersion != job.ResourceVersion {
				return fmt.Errorf("validation Job %s is outside the verified cleanup plan; claim retained", target.job)
			}
			if target.receipt.JobUID != "" {
				if err := target.receipt.verifyJob(&job, claim); err != nil {
					return err
				}
			} else if !ptr.Deref(job.Spec.Suspend, false) || job.Annotations[validationStartAuthorized] != "" ||
				!validationJobOwnsClaimBinding(&job, claim) || job.Spec.Template.Annotations[validationStartBinding] == "" {
				return fmt.Errorf("validation Job %s lacks an exact fio start receipt; resources retained", job.Name)
			}
			if !ptr.Deref(job.Spec.Suspend, false) && job.Annotations[validationStartAuthorized] != string(job.UID) {
				return fmt.Errorf("validation Job %s lacks an exact fio start receipt; resources retained", job.Name)
			}
		}
		if err := s.recheckValidationClaimBacking(ctx, claim, *target.pv); err != nil {
			return err
		}
	}
	return nil
}

func (s *Syncer) recheckValidationCleanupBacking(ctx context.Context, target validationCleanupTarget) error {
	if target.pv == nil {
		return nil
	}
	var job batchv1.Job
	if err := s.apiReader.Get(ctx, target.job, &job); !apierrors.IsNotFound(err) {
		if err != nil {
			return err
		}
		return fmt.Errorf("validation Job %s still exists; claim retained", target.job)
	}
	return s.recheckValidationClaimBacking(ctx, target.object.(*corev1.PersistentVolumeClaim), *target.pv)
}

func selectedDatastoreFromPV(pv corev1.PersistentVolume) (int, string, bool) {
	csi := pv.Spec.CSI
	if csi == nil || csi.Driver != validationCSIProvisioner || csi.VolumeHandle == "" {
		return 0, "", false
	}
	id, err := strconv.Atoi(csi.VolumeAttributes[annotationDatastoreID])
	if err != nil || id < 0 || strconv.Itoa(id) != csi.VolumeAttributes[annotationDatastoreID] {
		return 0, "", false
	}
	if observed, present := pv.Annotations[annotationDatastoreID]; present && observed != strconv.Itoa(id) {
		return 0, "", false
	}
	return id, strings.TrimSpace(csi.VolumeAttributes[annotationDatastoreName]), true
}

func bindValidationJobClaim(job *batchv1.Job, pvc *corev1.PersistentVolumeClaim) {
	if job.Spec.Template.Annotations == nil {
		job.Spec.Template.Annotations = make(map[string]string)
	}
	job.Spec.Template.Annotations[validationClaimUIDAnnotation] = string(pvc.UID)
}

func validationJobOwnsClaimBinding(job *batchv1.Job, pvc *corev1.PersistentVolumeClaim) bool {
	return pvc.UID != "" && job.Spec.Template.Annotations[validationClaimUIDAnnotation] == string(pvc.UID) &&
		validationJobReferencesClaim(job, pvc)
}

func validationJobReferencesClaim(job *batchv1.Job, pvc *corev1.PersistentVolumeClaim) bool {
	if job.Namespace != pvc.Namespace {
		return false
	}
	return validationVolumesReferenceClaim(job.Spec.Template.Spec.Volumes, pvc.Name)
}

func validationVolumesReferenceClaim(volumes []corev1.Volume, claimName string) bool {
	for _, volume := range volumes {
		if volume.Name == "data" && volume.PersistentVolumeClaim != nil && volume.PersistentVolumeClaim.ClaimName == claimName {
			return true
		}
	}
	return false
}

func (s *Syncer) recordBenchmarkBackingWait(ctx context.Context, current, before *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, reason error) error {
	status := &current.Status
	if status.ObservedGeneration != current.Generation {
		*status = inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{}
	}
	status.ObservedGeneration = current.Generation
	status.DatastoreID = current.Spec.DatastoreID
	status.SelectedDatastoreID = nil
	status.SelectedDatastoreName = ""
	status.Result = inventoryv1alpha1.ValidationResult{}
	status.CompletedAt = nil
	status.Phase = inventoryv1alpha1.ValidationPhaseRunning
	status.Summary = "-"
	status.Message = "benchmark waiting for datastore verification: " + reason.Error()
	if apiequality.Semantic.DeepEqual(before.Status, current.Status) {
		return nil
	}
	return s.client.Status().Patch(ctx, current, ctrlclient.MergeFromWithOptions(before, ctrlclient.MergeFromWithOptimisticLock{}))
}

func (s *Syncer) readBenchmarkResource(ctx context.Context, run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, object ctrlclient.Object) (bool, error) {
	key := ctrlclient.ObjectKeyFromObject(object)
	if err := s.apiReader.Get(ctx, key, object); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	if err := verifyBenchmarkResourceOwner(run, object); err != nil {
		return false, err
	}
	if object.GetUID() == "" {
		return false, fmt.Errorf("benchmark resource %s/%s has no Kubernetes UID", object.GetNamespace(), object.GetName())
	}
	if run.Spec.DatastoreID == nil {
		return false, fmt.Errorf("benchmark resource %s has no recorded datastore identity; resources retained", key)
	}
	for name, value := range benchmarkResourceLabels(run) {

		if object.GetLabels()[name] != value {
			return false, fmt.Errorf("benchmark resource %s has inconsistent labels for run %s", key.Name, run.Name)
		}
	}
	return true, nil
}

func verifyBenchmarkResourceOwner(run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, object ctrlclient.Object) error {
	kind := "Job"
	if claim, ok := object.(*corev1.PersistentVolumeClaim); ok {
		kind = "PVC"
		if run.Generation > 0 && validationClaimMatches(claim, benchmarkValidationRequest(run), ptr.Deref(run.Spec.DatastoreID, -1),
			inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run)) {
			return nil
		}
	} else {
		expected := benchmarkRunOwner(run)
		controller := metav1.GetControllerOfNoCopy(object)
		if controller != nil && expected.UID != "" && controller.UID == expected.UID &&
			controller.Name == expected.Name && controller.Kind == expected.Kind && controller.APIVersion == expected.APIVersion {
			return nil
		}
	}
	return &benchmarkOwnershipUnverified{kind: kind, key: ctrlclient.ObjectKeyFromObject(object),
		resourceUID: object.GetUID(), runName: run.Name, runUID: run.UID}
}

type benchmarkOwnershipUnverified struct {
	kind        string
	key         ctrlclient.ObjectKey
	resourceUID types.UID
	runName     string
	runUID      types.UID
}

func (e *benchmarkOwnershipUnverified) Error() string {
	return fmt.Sprintf("benchmark %s %s (UID %s) is not bound to run %s (UID %s); verify its Run attribution against original run records before manual cleanup",
		e.kind, e.key, e.resourceUID, e.runName, e.runUID)
}

func (s *Syncer) cleanupBenchmarkResources(ctx context.Context, run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, jobName, pvcName string) error {
	var owned []ctrlclient.Object
	var readErr error
	for _, object := range []ctrlclient.Object{
		&batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: s.namespace, Name: jobName}},
		&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: s.namespace, Name: pvcName}},
	} {
		if object.GetName() == "" {
			continue
		}
		exists, err := s.readBenchmarkResource(ctx, run, object)
		if err != nil {
			readErr = errors.Join(readErr, err)
		}
		if exists {
			owned = append(owned, object)
		}
	}
	if readErr != nil {
		return readErr
	}
	return s.deleteBenchmarkResources(ctx, owned)
}

func (s *Syncer) deleteBenchmarkResources(ctx context.Context, owned []ctrlclient.Object) error {
	targets := make([]validationCleanupTarget, 0, len(owned))
	for _, object := range owned {
		if object.GetUID() == "" || object.GetResourceVersion() == "" {
			return fmt.Errorf("benchmark resource %s/%s has no UID or resourceVersion for cleanup", object.GetNamespace(), object.GetName())
		}
		target, err := s.verifyValidationCleanupBacking(ctx, object)
		if err != nil {
			return err
		}
		targets = append(targets, target)
	}
	if err := s.verifyValidationCleanupReceipts(ctx, targets); err != nil {
		return err
	}
	for _, target := range targets {
		object := target.object
		if err := s.recheckValidationCleanupBacking(ctx, target); err != nil {
			return err
		}
		if err := cleanupValidationResource(ctx, s.client, object); err != nil {
			if _, claim := object.(*corev1.PersistentVolumeClaim); claim && apierrors.IsForbidden(err) {
				return &benchmarkPVCDeleteDenied{claim: ctrlclient.ObjectKeyFromObject(object), cause: err}
			}
			return fmt.Errorf("cleanup benchmark resource %s/%s: %w", object.GetNamespace(), object.GetName(), err)
		}
		if err := s.apiReader.Get(ctx, ctrlclient.ObjectKeyFromObject(object), object); !apierrors.IsNotFound(err) {
			if err != nil {
				return err
			}
			return fmt.Errorf("benchmark resource %s/%s still exists after deletion", object.GetNamespace(), object.GetName())
		}
	}
	return nil
}

type benchmarkPVCDeleteDenied struct {
	claim ctrlclient.ObjectKey
	cause error
}

func (e *benchmarkPVCDeleteDenied) Error() string {
	return fmt.Sprintf("manual cleanup required for benchmark PVC %s; have an authorized operator verify the request attribution against the Run UID and remove the exact claim", e.claim)
}

func (e *benchmarkPVCDeleteDenied) Unwrap() error { return e.cause }

func (s *Syncer) setBenchmarkCleanupMessage(ctx context.Context, item *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, pending string) error {
	current := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
	if err := s.apiReader.Get(ctx, ctrlclient.ObjectKeyFromObject(item), current); err != nil {
		return ctrlclient.IgnoreNotFound(err)
	}
	if current.UID != item.UID || current.Generation != item.Generation {
		return nil
	}
	message, _, _ := strings.Cut(current.Status.Message, inventoryv1alpha1.BenchmarkCleanupPendingSeparator)
	if pending != "" {
		message += inventoryv1alpha1.BenchmarkCleanupPendingSeparator + pending
	}
	if message == current.Status.Message {
		return nil
	}
	before := current.DeepCopy()
	current.Status.Message = message
	return s.client.Status().Patch(ctx, current, ctrlclient.MergeFromWithOptions(before, ctrlclient.MergeFromWithOptimisticLock{}))
}

func (s *Syncer) listBenchmarkChildren(ctx context.Context) (map[string][]ctrlclient.Object, error) {
	options := []ctrlclient.ListOption{
		ctrlclient.InNamespace(s.namespace),
		ctrlclient.MatchingLabels{benchmarkLabelComponent: benchmarkComponentValue},
	}
	var jobs batchv1.JobList
	if err := s.apiReader.List(ctx, &jobs, options...); err != nil {
		return nil, err
	}
	var pvcs corev1.PersistentVolumeClaimList
	if err := s.apiReader.List(ctx, &pvcs, options...); err != nil {
		return nil, err
	}
	children := make(map[string][]ctrlclient.Object)
	add := func(object ctrlclient.Object) {
		if run := object.GetLabels()[benchmarkLabelRun]; run != "" {
			children[run] = append(children[run], object)
		}
	}
	for i := range jobs.Items {
		add(&jobs.Items[i])
	}
	for i := range pvcs.Items {
		add(&pvcs.Items[i])
	}
	return children, nil
}

func (s *Syncer) cleanupUnrecordedBenchmarkResources(ctx context.Context, run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, children []ctrlclient.Object, currentJob, currentPVC string) error {
	var owned []ctrlclient.Object
	for _, object := range children {
		id := object.GetLabels()[benchmarkLabelDatastoreID]
		datastore, idErr := strconv.Atoi(id)
		if idErr != nil || datastore < 0 || strconv.Itoa(datastore) != id {
			continue
		}
		if claim, ok := object.(*corev1.PersistentVolumeClaim); ok {
			if claim.Name == currentPVC || claim.Name == run.Status.PVCName {
				continue
			}
			request, ok := inventoryv1alpha1.ParseValidationRequestIdentity(claim.Annotations[inventoryv1alpha1.ValidationClaimRequestAnnotation])
			if !ok {
				continue
			}
			generation, err := strconv.ParseInt(request.Version, 10, 64)
			if err != nil || generation < 1 || generation >= run.Generation {
				continue
			}
			prior := *run
			prior.Generation, prior.Spec.DatastoreID = generation, &datastore
			if verifyBenchmarkResourceOwner(&prior, claim) == nil {
				owned = append(owned, claim)
			}
			continue
		}
		if object.GetName() == currentJob || object.GetName() == run.Status.JobName ||
			verifyBenchmarkResourceOwner(run, object) != nil {
			continue
		}
		suffix, named := strings.CutPrefix(object.GetName(), inventoryv1alpha1.ValidationResourcePrefix(benchmarkJobPrefix, run.Name))
		_, hashErr := hex.DecodeString(suffix)
		if named && len(suffix) == 8 && hashErr == nil {
			owned = append(owned, object)
		}
	}
	if len(owned) == 0 {
		return nil
	}
	latest := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
	if err := s.apiReader.Get(ctx, ctrlclient.ObjectKeyFromObject(run), latest); err != nil {
		return err
	}
	if latest.UID != run.UID || latest.Generation != run.Generation ||
		latest.DeletionTimestamp.IsZero() != run.DeletionTimestamp.IsZero() {
		return fmt.Errorf("benchmark run %s changed during child discovery", run.Name)
	}
	return s.deleteBenchmarkResources(ctx, owned)
}

func (s *Syncer) cleanupBenchmarkRunChildren(ctx context.Context, run, previous *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, children []ctrlclient.Object) error {
	currentJob := inventoryv1alpha1.BenchmarkResourceName(benchmarkJobPrefix, *run)
	currentPVC := inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run)
	if err := s.cleanupBenchmarkResources(ctx, run, currentJob, currentPVC); err != nil {
		return err
	}
	if err := s.cleanupBenchmarkResources(ctx, previous, run.Status.JobName, run.Status.PVCName); err != nil {
		return err
	}
	return s.cleanupUnrecordedBenchmarkResources(ctx, run, children, currentJob, currentPVC)
}

func (s *Syncer) verifyValidationDatastore(ctx context.Context, id int, checkStorage func(opennebula.Datastore) error) (opennebula.Datastore, *inventoryv1alpha1.OpenNebulaDatastore, string, error) {
	datastore, providerErr := opennebula.VerifyProvisioningDatastore(ctx, s.ctrl, id)
	if checkStorage != nil && providerErr == nil && datastore.Backend != "cephfs" {
		if err := checkStorage(datastore); err != nil {
			return opennebula.Datastore{}, nil, "", err
		}
	}
	record, err := inventorycache.ReadValidationDatastore(ctx, s.apiReader, id, nil)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return opennebula.Datastore{}, nil, fmt.Sprintf("opennebuladatastore with ID %d was not found", id), nil
		}
		if errors.Is(err, inventorycache.ErrAmbiguousDatastoreAuthority) ||
			errors.Is(err, inventorycache.ErrValidationDatastoreHeld) {
			return opennebula.Datastore{}, nil, err.Error(), nil
		}
		return opennebula.Datastore{}, nil, "", err
	}
	if providerErr != nil {
		return opennebula.Datastore{}, nil, fmt.Sprintf("OpenNebula datastore %d is unavailable or unverified: %v", id, providerErr), nil
	}
	if datastore.Backend == "cephfs" {
		return opennebula.Datastore{}, nil, "", opennebula.ErrCephFSInventoryValidationDisabled
	}
	return datastore, record, "", nil
}

func (s *Syncer) admitBenchmarkWrite(ctx context.Context, run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, claim *corev1.PersistentVolumeClaim, checkStorage func(opennebula.Datastore) error) (opennebula.Datastore, string, error) {
	id := ptr.Deref(run.Spec.DatastoreID, -1)
	if id < 0 {
		return opennebula.Datastore{}, "benchmark runs require a nonnegative spec.datastoreID", nil
	}
	datastore, authority, message, err := s.verifyValidationDatastore(ctx, id, checkStorage)
	if err != nil {
		return opennebula.Datastore{}, "", err
	}
	if blocked, message, err := s.benchmarkPinnedNodeBlocked(ctx, run); blocked || err != nil {
		return opennebula.Datastore{}, message, err
	}
	if message != "" {
		return opennebula.Datastore{}, message, nil
	}
	if claim != nil {
		current := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: claim.Name, Namespace: claim.Namespace}}
		exists, err := s.readBenchmarkResource(ctx, run, current)
		if err != nil {
			return opennebula.Datastore{}, "", err
		}
		if !exists || claim.UID == "" || current.UID != claim.UID ||
			current.ResourceVersion != claim.ResourceVersion || !current.DeletionTimestamp.IsZero() {
			return opennebula.Datastore{}, "", fmt.Errorf("benchmark claim %s/%s changed before admission", claim.Namespace, claim.Name)
		}
		if err := inventoryv1alpha1.CheckBenchmarkClaimTemplate(run, datastore.Backend, current); err != nil {
			return opennebula.Datastore{}, "", err
		}
	}
	if err := s.verifyBenchmarkRun(ctx, run); err != nil {
		return opennebula.Datastore{}, "", err
	}
	if _, err := inventorycache.ReadValidationDatastore(ctx, s.apiReader, id, authority); err != nil {
		return opennebula.Datastore{}, "", err
	}
	return datastore, "", nil
}

func (s *Syncer) verifyBenchmarkRun(ctx context.Context, run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) error {
	var current inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun
	if err := s.apiReader.Get(ctx, ctrlclient.ObjectKeyFromObject(run), &current); err != nil {
		return err
	}
	if current.UID == "" || current.UID != run.UID || current.Generation != run.Generation || !current.DeletionTimestamp.IsZero() ||
		!ptr.Equal(current.Spec.DatastoreID, run.Spec.DatastoreID) ||
		(run.Name == "auto" && current.ResourceVersion != run.ResourceVersion) {
		return fmt.Errorf("benchmark run %s changed before admission", run.Name)
	}
	return nil
}

func (s *Syncer) benchmarkPinnedNodeBlocked(ctx context.Context, run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) (bool, string, error) {
	if run == nil {
		return false, "", nil
	}
	nodeName := strings.TrimSpace(run.Spec.NodeSelector[corev1.LabelHostname])
	if nodeName == "" {
		nodeName = strings.TrimSpace(run.Spec.NodeSelector["kubernetes.io/hostname"])
	}
	if nodeName == "" {
		return false, "", nil
	}
	reader := s.apiReader
	if reader == nil {
		reader = s.client
	}
	if reader == nil {
		return false, "", nil
	}
	var node inventoryv1alpha1.OpenNebulaNode
	if err := reader.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
		if apierrors.IsNotFound(err) {
			return true, fmt.Sprintf("benchmark pinned to node %s but no OpenNebulaNode inventory object exists", nodeName), nil
		}
		return false, "", err
	}
	if blocked, message := benchmarkOpenNebulaNodeBlocked(node); blocked {
		return true, message, nil
	}
	if blocked, message, err := s.benchmarkPinnedNodeDeviceStateBlocked(ctx, nodeName); blocked || err != nil {
		return blocked, message, err
	}
	return false, "", nil
}

func benchmarkOpenNebulaNodeBlocked(node inventoryv1alpha1.OpenNebulaNode) (bool, string) {
	name := strings.TrimSpace(node.Name)
	if name == "" {
		name = strings.TrimSpace(node.Status.Kubernetes.Name)
	}
	if strings.TrimSpace(node.Status.Phase) != inventoryv1alpha1.NodePhaseReady {
		return true, fmt.Sprintf("benchmark pinned to node %s but OpenNebulaNode phase is %q", name, node.Status.Phase)
	}
	if display := strings.TrimSpace(node.Status.DisplayState); display != "" && display != "Ready" {
		return true, fmt.Sprintf("benchmark pinned to node %s but OpenNebulaNode displayState is %q", name, display)
	}
	if !node.Status.Hotplug.Ready {
		return true, fmt.Sprintf("benchmark pinned to node %s but OpenNebula hotplug readiness is false", name)
	}
	if node.Status.Hotplug.InCooldown {
		return true, fmt.Sprintf("benchmark pinned to node %s but hotplug cooldown is active: %s", name, node.Status.Hotplug.Reason)
	}
	switch strings.TrimSpace(node.Status.Hotplug.Diagnosis.Classification) {
	case string(opennebula.HotplugClassificationStuck), string(opennebula.HotplugClassificationProgressing):
		return true, fmt.Sprintf("benchmark pinned to node %s but hotplug diagnosis is %q: %s", name, node.Status.Hotplug.Diagnosis.Classification, node.Status.Hotplug.Diagnosis.Message)
	}
	if node.Status.ActiveHotplugPressure >= 8 {
		return true, fmt.Sprintf("benchmark pinned to node %s but active hotplug pressure is high (%d)", name, node.Status.ActiveHotplugPressure)
	}
	return false, ""
}

type benchmarkNodeDeviceReport struct {
	Node              string `json:"node"`
	VolumeID          string `json:"volumeID"`
	FailureClass      string `json:"failureClass,omitempty"`
	AttachmentState   string `json:"attachmentState,omitempty"`
	ConfirmationState string `json:"confirmationState,omitempty"`
	Attempts          int    `json:"attempts,omitempty"`
}

func (s *Syncer) benchmarkPinnedNodeDeviceStateBlocked(ctx context.Context, nodeName string) (bool, string, error) {
	if s == nil || s.kube == nil || strings.TrimSpace(nodeName) == "" {
		return false, "", nil
	}
	cm, err := s.kube.CoreV1().ConfigMaps(s.namespace).Get(ctx, nodeDeviceStateConfigMapName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, "", nil
		}
		return false, "", err
	}
	for _, raw := range cm.Data {
		var report benchmarkNodeDeviceReport
		if err := json.Unmarshal([]byte(raw), &report); err != nil {
			continue
		}
		if strings.TrimSpace(report.Node) != strings.TrimSpace(nodeName) {
			continue
		}
		if !benchmarkNodeDeviceReportBlocks(report) {
			continue
		}
		return true, fmt.Sprintf("benchmark pinned to node %s but local device report for volume %s is unresolved (failureClass=%s attachmentState=%s confirmationState=%s)", nodeName, report.VolumeID, report.FailureClass, report.AttachmentState, report.ConfirmationState), nil
	}
	return false, "", nil
}

func benchmarkNodeDeviceReportBlocks(report benchmarkNodeDeviceReport) bool {
	switch strings.TrimSpace(report.ConfirmationState) {
	case "confirmed_by_node":
		return false
	case "pending_runtime_confirmation", "timed_out_waiting_for_node_confirmation", "repair_required_runtime_attach_unconfirmed":
		return true
	}
	if strings.TrimSpace(report.AttachmentState) == "runtime_confirmed_by_node" {
		return false
	}
	if strings.TrimSpace(report.AttachmentState) == "runtime_unconfirmed" {
		return true
	}
	switch strings.TrimSpace(report.FailureClass) {
	case "runtime_attachment_missing", "device_missing", "wrong_device_identity":
		return report.Attempts > 0
	default:
		return false
	}
}

func datastoreConditions(item inventoryv1alpha1.OpenNebulaDatastore, normalized opennebula.Datastore, status inventoryv1alpha1.OpenNebulaDatastoreStatus, benchmark *latestBenchmarkResult) []metav1.Condition {
	isSystem := isSystemDatastore(normalized)
	crdBackend := datastoreCRDBackend(normalized)
	if status.Backend != "" {
		crdBackend = status.Backend
	}

	provisioningAllowed := !isSystem && item.ProvisioningEnabled() && item.Spec.Discovery.Allowed && normalized.Enabled
	provisioningReason := "ProvisioningEnabled"
	provisioningMessage := "Datastore accepts new provisioning requests"
	switch {
	case !item.DeletionTimestamp.IsZero():
		provisioningReason = "DatastoreTerminating"
		provisioningMessage = "Datastore is terminating"
	case isSystem:
		provisioningReason = "SystemDatastore"
		provisioningMessage = "System datastores host VM disks and do not accept CSI provisioning"
	case item.Spec.MaintenanceMode:
		provisioningReason = "ProvisioningDisabled"
		provisioningMessage = maintenanceMessage(item.Spec.MaintenanceMessage)
	case !item.Spec.Enabled:
		provisioningReason = "ProvisioningDisabled"
		provisioningMessage = "Datastore provisioning is disabled"
	case !normalized.Enabled:
		provisioningReason = "ProviderDisabled"
		provisioningMessage = "Datastore is disabled in OpenNebula"
	case !item.Spec.Discovery.Allowed:
		provisioningReason = "DiscoveryDisallowed"
		provisioningMessage = "Datastore is excluded from CSI provisioning"
	}

	backendMatch := !expectedBackendMismatch(item.Spec.Discovery.ExpectedBackend, crdBackend)
	backendReason := boolReason(backendMatch, "DatastoreFound", "BackendMismatch")
	backendMessage := "Datastore backend matches expected backend"
	if !backendMatch {
		backendMessage = fmt.Sprintf("Expected backend %q, found %q", item.Spec.Discovery.ExpectedBackend, crdBackend)
	}

	capacityValid := status.Capacity.TotalBytes > 0

	referenceReason := "NoStorageClassReference"
	referenceMessage := "No StorageClass references this datastore"
	if status.ReferencedByStorageClass {
		referenceReason = "StorageClassReferenced"
		referenceMessage = fmt.Sprintf("%d StorageClass reference(s) found", status.ReferenceCount)
	}

	provisioningFeasible := provisioningAllowed && backendMatch && capacityValid
	provisioningFeasibleReason := boolReason(provisioningFeasible, "ProvisioningFeasible", "ProvisioningBlocked")
	provisioningFeasibleMessage := "Datastore is eligible for provisioning"
	if isSystem {
		provisioningFeasibleReason = "SystemDatastore"
		provisioningFeasibleMessage = "System datastores host VM disks and do not accept CSI provisioning"
	} else if !provisioningFeasible {
		provisioningFeasibleMessage = "Datastore is not currently eligible for provisioning; inspect ProvisioningEnabled, BackendMatch, and CapacityReported"
	}

	attachFeasible := true
	attachReason := "AttachFeasible"
	attachMessage := "Attach feasibility checks passed"
	if isSystem {
		attachReason = "SystemDatastoreTarget"
		attachMessage = "System datastore is an attachment target for VM disks"
	} else {
		requiresSystemDatastoreCompatibility := crdBackend == "ceph-rbd" ||
			(crdBackend == "local" && strings.Contains(strings.ToLower(strings.TrimSpace(normalized.TMMad)), "fs_lvm"))
		if requiresSystemDatastoreCompatibility {
			if len(normalized.CompatibleSystemDatastores) == 0 {
				attachFeasible = false
				attachReason = "NoCompatibleSystemDatastores"
				attachMessage = fmt.Sprintf("%s datastore does not report effective compatible system datastores", crdBackend)
			} else {
				attachMessage = fmt.Sprintf("%s datastore reports effective compatible system datastores %v", crdBackend, normalized.CompatibleSystemDatastores)
			}
		}
	}

	secretValid := true
	secretReason := "SecretsNotRequired"
	secretMessage := "No datastore-level secret references are required"
	if crdBackend == "cephfs" {
		secretReason = "StorageClassSecretsEvaluated"
		secretMessage = "CephFS StorageClass secret references were evaluated"
		for _, detail := range status.StorageClassDetails {
			for _, warning := range detail.Warnings {
				if strings.Contains(strings.ToLower(warning), "secret") {
					secretValid = false
					secretReason = "SecretReferencesIncomplete"
					secretMessage = warning
					break
				}
			}
			if !secretValid {
				break
			}
		}
	}

	benchmarkSucceeded := benchmark != nil && benchmark.Status.Phase == inventoryv1alpha1.ValidationPhaseSucceeded
	benchmarkReason := boolReason(benchmarkSucceeded, "BenchmarkSucceeded", "BenchmarkMissing")
	benchmarkMessage := "No successful benchmark result recorded"
	if benchmarkSucceeded {
		benchmarkMessage = benchmarkSummaryDisplay(benchmark.Status)
	}

	return []metav1.Condition{
		newCondition("Discovered", metav1.ConditionTrue, "DatastoreFound", "Datastore was discovered in OpenNebula"),
		newCondition("ProvisioningEnabled", boolCondition(provisioningAllowed), provisioningReason, provisioningMessage),
		newCondition("ProvisioningFeasible", boolCondition(provisioningFeasible), provisioningFeasibleReason, provisioningFeasibleMessage),
		newCondition("BackendMatch", boolCondition(backendMatch), backendReason, backendMessage),
		newCondition("CapacityReported", boolCondition(capacityValid), boolReason(capacityValid, "CapacityObserved", "CapacityInvalid"), boolMessage(capacityValid, "Datastore capacity reported from OpenNebula", "Datastore capacity is invalid or unavailable")),
		newCondition("AttachFeasible", boolCondition(attachFeasible), attachReason, attachMessage),
		newCondition("NodeSystemDatastoreCompatible", boolCondition(attachFeasible), attachReason, attachMessage),
		newCondition("CephSecretsValid", boolCondition(secretValid), secretReason, secretMessage),
		datastoreValidationCondition(&item, crdBackend, status.Validation),
		newCondition("RecentBenchmarkSucceeded", boolCondition(benchmarkSucceeded), benchmarkReason, benchmarkMessage),
		newCondition("ReferencedByStorageClass", boolCondition(status.ReferencedByStorageClass), referenceReason, referenceMessage),
	}
}

func datastoreValidationCondition(item *inventoryv1alpha1.OpenNebulaDatastore, backend string, validation inventoryv1alpha1.OpenNebulaDatastoreValidationStatus) metav1.Condition {
	validationHealth := boolCondition(validation.Phase != inventoryv1alpha1.ValidationPhaseFailed)
	validationReason := "ValidationPending"
	validationMessage := "No successful validation result recorded"
	switch validation.Phase {
	case inventoryv1alpha1.ValidationPhaseSucceeded:
		validationReason = "ValidationSucceeded"
		validationMessage = "Validation completed successfully"
	case inventoryv1alpha1.ValidationPhaseFailed:
		validationReason = "ValidationFailed"
		validationMessage = strings.TrimSpace(validation.Message)
		if validationMessage == "" {
			validationMessage = "Validation failed"
		}
	case inventoryv1alpha1.ValidationPhaseRunning:
		validationReason = "ValidationPending"
		validationMessage = "Validation job is running"
	}

	if strings.Contains(validation.Message, historicalValidationMessage) {
		validationHealth = metav1.ConditionUnknown
		validationReason = "ValidationHistorical"
		validationMessage = validation.Message
	} else if isValidationMissingJobHeld(validation) {
		validationHealth = metav1.ConditionUnknown
		validationReason = "ValidationHeld"
		validationMessage = validation.Message
	} else if backend == "cephfs" && item.Spec.Validation.Mode == inventoryv1alpha1.DatastoreValidationModeManual {
		validationHealth = metav1.ConditionUnknown
		validationReason = "ValidationBackendUnsupported"
		validationMessage = opennebula.ErrCephFSInventoryValidationDisabled.Error()
	}
	return newCondition("ValidationHealthy", validationHealth, validationReason, validationMessage)
}

func maintenanceMessage(message string) string {
	if trimmed := strings.TrimSpace(message); trimmed != "" {
		return trimmed
	}
	return "Datastore is in maintenance mode"
}

func buildStorageClassDetails(scs []storagev1.StorageClass, ds opennebula.Datastore) []inventoryv1alpha1.StorageClassDetail {
	backend := datastoreCRDBackend(ds)
	details := make([]inventoryv1alpha1.StorageClassDetail, 0)
	for _, sc := range scs {
		if !storageClassUsesDatastore(sc, ds.ID) {
			continue
		}
		mode := string(storagev1.VolumeBindingImmediate)
		if sc.VolumeBindingMode != nil {
			mode = string(*sc.VolumeBindingMode)
		}
		allowExpansion := false
		if sc.AllowVolumeExpansion != nil {
			allowExpansion = *sc.AllowVolumeExpansion
		}
		detail := inventoryv1alpha1.StorageClassDetail{
			Name:                 sc.Name,
			VolumeBindingMode:    mode,
			AllowVolumeExpansion: allowExpansion,
			BackendCompatible:    storageClassBackendCompatible(sc, backend),
		}
		if backend == "local" && mode == string(storagev1.VolumeBindingImmediate) {
			detail.Warnings = append(detail.Warnings, "local datastore uses Immediate binding")
		}
		if !allowExpansion {
			detail.Warnings = append(detail.Warnings, "volume expansion is disabled")
		}
		if backend == "cephfs" {
			if !hasCompleteCSISecretRef(sc.Parameters, "csi.storage.k8s.io/provisioner-secret-name", "csi.storage.k8s.io/provisioner-secret-namespace") {
				detail.Warnings = append(detail.Warnings, "cephfs provisioner secret references are incomplete")
			}
			if !hasCompleteCSISecretRef(sc.Parameters, "csi.storage.k8s.io/node-stage-secret-name", "csi.storage.k8s.io/node-stage-secret-namespace") {
				detail.Warnings = append(detail.Warnings, "cephfs node-stage secret references are incomplete")
			}
			if allowExpansion && !hasCompleteCSISecretRef(sc.Parameters, "csi.storage.k8s.io/controller-expand-secret-name", "csi.storage.k8s.io/controller-expand-secret-namespace") {
				detail.Warnings = append(detail.Warnings, "cephfs controller-expand secret references are incomplete")
			}
		}
		if !detail.BackendCompatible {
			detail.Warnings = append(detail.Warnings, "storage class backend does not match datastore backend")
		}
		details = append(details, detail)
	}
	sort.Slice(details, func(i, j int) bool {
		return details[i].Name < details[j].Name
	})
	return details
}

func storageClassBackendCompatible(sc storagev1.StorageClass, backend string) bool {
	driver := strings.ToLower(strings.TrimSpace(sc.Parameters["driver"]))
	switch backend {
	case "cephfs":
		if driver == "ceph" || driver == "rbd" {
			return false
		}
		if driver == "cephfs" || storageClassSignalsCephFS(sc) {
			return true
		}
		return true
	case "ceph-rbd":
		if driver == "cephfs" || storageClassSignalsCephFS(sc) {
			return false
		}
		if driver == "ceph" || driver == "rbd" {
			return true
		}
		return true
	case "local":
		if driver == "cephfs" || storageClassSignalsCephFS(sc) {
			return false
		}
		return true
	}
	return true
}

func storageClassSignalsCephFS(sc storagev1.StorageClass) bool {
	if strings.TrimSpace(sc.Parameters["sharedFilesystemPath"]) != "" || strings.TrimSpace(sc.Parameters["sharedFilesystemSubvolumeGroup"]) != "" {
		return true
	}
	if strings.EqualFold(strings.TrimSpace(sc.Parameters["driver"]), "cephfs") {
		return true
	}
	return false
}

func hasCompleteCSISecretRef(params map[string]string, nameKey, namespaceKey string) bool {
	return strings.TrimSpace(params[nameKey]) != "" && strings.TrimSpace(params[namespaceKey]) != ""
}

func nodeDisplayState(enabled, inCooldown, ready bool) string {
	switch {
	case !enabled:
		return "Disabled"
	case inCooldown:
		return "HotplugCooldown"
	case !ready:
		return "VMNotReady"
	default:
		return "Ready"
	}
}

func attachedVolumeHandlesDisplay(handles []string) string {
	if len(handles) == 0 {
		return "-"
	}
	if len(handles) <= 3 {
		return strings.Join(handles, ",")
	}
	return fmt.Sprintf("%s (+%d more)", strings.Join(handles[:3], ","), len(handles)-3)
}

func filteredNodeLabels(labels map[string]string) map[string]string {
	filtered := make(map[string]string)
	for key, value := range labels {
		switch {
		case strings.HasPrefix(key, "kubernetes.io/"),
			strings.HasPrefix(key, "node.kubernetes.io/"),
			strings.HasPrefix(key, "topology.kubernetes.io/"),
			strings.HasPrefix(key, "topology.opennebula.sparkaiur.io/"):
			filtered[key] = value
		}
	}
	return filtered
}

func convertNodeConditions(conditions []corev1.NodeCondition) []inventoryv1alpha1.NodeConditionSummary {
	converted := make([]inventoryv1alpha1.NodeConditionSummary, 0, len(conditions))
	for _, condition := range conditions {
		converted = append(converted, inventoryv1alpha1.NodeConditionSummary{
			Type:               string(condition.Type),
			Status:             string(condition.Status),
			Reason:             condition.Reason,
			Message:            condition.Message,
			LastTransitionTime: condition.LastTransitionTime,
		})
	}
	return converted
}

func newCondition(conditionType string, status metav1.ConditionStatus, reason, message string) metav1.Condition {
	return metav1.Condition{
		Type:               conditionType,
		Status:             status,
		Reason:             reason,
		Message:            message,
		LastTransitionTime: metav1.Now(),
	}
}

// carryConditionTransitions keeps the recorded lastTransitionTime of every
// condition whose status did not change. newCondition stamps the current time,
// so without this an unchanged observation would report a transition and force
// a status write on every resync.
func carryConditionTransitions(previous, next []metav1.Condition) {
	for i := range next {
		for _, recorded := range previous {
			if recorded.Type == next[i].Type {
				if recorded.Status == next[i].Status && !recorded.LastTransitionTime.IsZero() {
					next[i].LastTransitionTime = recorded.LastTransitionTime
				}
				break
			}
		}
	}
}

func boolCondition(value bool) metav1.ConditionStatus {
	if value {
		return metav1.ConditionTrue
	}
	return metav1.ConditionFalse
}

func boolReason(value bool, whenTrue, whenFalse string) string {
	if value {
		return whenTrue
	}
	return whenFalse
}

func boolMessage(value bool, whenTrue, whenFalse string) string {
	if value {
		return whenTrue
	}
	return whenFalse
}

func sortedKeys(values map[string]struct{}) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func persistentDiskIDFromVM(vmInfo *vmSchema.VM, volumeHandle string) int {
	if vmInfo == nil {
		return 0
	}
	target := strings.TrimSpace(volumeHandle)
	if target == "" {
		return 0
	}
	for _, disk := range vmInfo.Template.GetDisks() {
		imageName, err := disk.Get("IMAGE")
		if err != nil || strings.TrimSpace(imageName) != target {
			continue
		}
		imageID, err := disk.GetI(shared.ImageID)
		if err != nil {
			continue
		}
		return imageID
	}
	return 0
}

func percentileMicros(values map[string]*float64, key string) *int64 {
	value := values[key]
	if value == nil || *value < 0 || *value/1000 >= math.MaxInt64 {
		return nil
	}
	return ptr.To(int64(math.Round(*value / 1000)))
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

func (s *Syncer) loadHotplugStateMap(ctx context.Context) (map[string]opennebula.HotplugCooldownState, error) {
	cm, err := s.kube.CoreV1().ConfigMaps(s.namespace).Get(ctx, hotplugStateConfigMapName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return map[string]opennebula.HotplugCooldownState{}, nil
		}
		return nil, err
	}
	result := make(map[string]opennebula.HotplugCooldownState, len(cm.Data))
	for node, raw := range cm.Data {
		if node == "maintainenceMode" || node == "maintenanceMode" || node == "maintainenceReady" || node == "maintenanceReady" {
			continue
		}
		var state opennebula.HotplugCooldownState
		if err := json.Unmarshal([]byte(raw), &state); err != nil {
			continue
		}
		if !state.PauseUntilReady && !state.ExpiresAt.IsZero() && time.Now().After(state.ExpiresAt) {
			continue
		}
		result[node] = state
	}
	return result, nil
}

func (s *Syncer) loadHotplugObservationMap(ctx context.Context) (map[string]opennebula.HotplugObservation, error) {
	cm, err := s.kube.CoreV1().ConfigMaps(s.namespace).Get(ctx, hotplugDiagnosticsConfigMapName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return map[string]opennebula.HotplugObservation{}, nil
		}
		return nil, err
	}
	result := make(map[string]opennebula.HotplugObservation, len(cm.Data))
	for node, raw := range cm.Data {
		var observation opennebula.HotplugObservation
		if err := json.Unmarshal([]byte(raw), &observation); err != nil {
			continue
		}
		result[node] = observation
	}
	return result, nil
}

func (s *Syncer) persistHotplugObservations(ctx context.Context, observations map[string]opennebula.HotplugObservation) error {
	if s == nil || s.kube == nil || len(observations) == 0 {
		return nil
	}
	encoded := make(map[string]string, len(observations))
	for node, observation := range observations {
		if strings.TrimSpace(node) == "" {
			continue
		}
		payload, err := json.Marshal(observation)
		if err != nil {
			return fmt.Errorf("marshal hotplug observation for node %s: %w", node, err)
		}
		encoded[node] = string(payload)
	}
	if len(encoded) == 0 {
		return nil
	}
	cmClient := s.kube.CoreV1().ConfigMaps(s.namespace)
	current, err := cmClient.Get(ctx, hotplugDiagnosticsConfigMapName, metav1.GetOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return err
		}
		_, createErr := cmClient.Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: hotplugDiagnosticsConfigMapName, Namespace: s.namespace},
			Data:       encoded,
		}, metav1.CreateOptions{})
		return createErr
	}
	if current.Data == nil {
		current.Data = make(map[string]string, len(encoded))
	}
	changed := false
	for node, payload := range encoded {
		if current.Data[node] != payload {
			current.Data[node] = payload
			changed = true
		}
	}
	if !changed {
		return nil
	}
	_, updateErr := cmClient.Update(ctx, current, metav1.UpdateOptions{})
	return updateErr
}

func hotplugObservationPtr(values map[string]opennebula.HotplugObservation, node string) *opennebula.HotplugObservation {
	if len(values) == 0 {
		return nil
	}
	value, ok := values[node]
	if !ok {
		return nil
	}
	return &value
}

func convertHotplugDiagnosisStatus(diagnosis opennebula.HotplugDiagnosis) inventoryv1alpha1.OpenNebulaNodeHotplugDiagnosisStatus {
	status := inventoryv1alpha1.OpenNebulaNodeHotplugDiagnosisStatus{
		Classification:    diagnosis.Classification,
		Operation:         diagnosis.Operation,
		VolumeHandle:      diagnosis.VolumeHandle,
		PersistentDiskID:  diagnosis.PersistentDiskID,
		VMDiskID:          diagnosis.VMDiskID,
		DiskTarget:        diagnosis.DiskTarget,
		DiskAttachFlag:    diagnosis.DiskAttachFlag,
		AgeSeconds:        diagnosis.AgeSeconds,
		StuckAfterSeconds: diagnosis.StuckAfterSeconds,
		Reason:            diagnosis.Reason,
		Message:           diagnosis.Message,
		RecommendedAction: diagnosis.RecommendedAction,
	}
	if !diagnosis.FirstObservedAt.IsZero() {
		value := metav1.NewTime(diagnosis.FirstObservedAt)
		status.FirstObservedAt = &value
	}
	if !diagnosis.LastObservedAt.IsZero() {
		value := metav1.NewTime(diagnosis.LastObservedAt)
		status.LastObservedAt = &value
	}
	if !diagnosis.LastChangedAt.IsZero() {
		value := metav1.NewTime(diagnosis.LastChangedAt)
		status.LastChangedAt = &value
	}
	return status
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

func loadResync(cfg config.CSIPluginConfig, key string, fallback int) int {
	value, ok := cfg.GetInt(key)
	if !ok || value <= 0 {
		return fallback
	}
	return value
}
