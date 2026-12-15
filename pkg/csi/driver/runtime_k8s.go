package driver

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	inventorycache "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/cache"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	paramPVCName      = "csi.storage.k8s.io/pvc/name"
	paramPVCNamespace = "csi.storage.k8s.io/pvc/namespace"
	paramPVCUID       = "csi.storage.k8s.io/pvc/uid"
	paramPVName       = "csi.storage.k8s.io/pv/name"

	annotationBackend               = "storage-provider.opennebula.sparkaiur.io/backend"
	annotationDatastoreID           = "storage-provider.opennebula.sparkaiur.io/datastore-id"
	annotationDatastoreName         = "storage-provider.opennebula.sparkaiur.io/datastore-name"
	annotationSelectionPolicy       = "storage-provider.opennebula.sparkaiur.io/selection-policy"
	annotationPlacementSummary      = "storage-provider.opennebula.sparkaiur.io/placement-summary"
	annotationLastAttachedNode      = "storage-provider.opennebula.sparkaiur.io/last-attached-node"
	annotationRequiredNode          = "storage-provider.opennebula.sparkaiur.io/required-node"
	annotationRequiredNodeUntil     = "storage-provider.opennebula.sparkaiur.io/required-node-until"
	annotationPreferredNode         = "storage-provider.opennebula.sparkaiur.io/preferred-node"
	annotationPlacementReason       = "storage-provider.opennebula.sparkaiur.io/placement-reason"
	annotationRecoveryMode          = "storage-provider.opennebula.sparkaiur.io/recovery-mode"
	annotationRecoveryModeUntil     = "storage-provider.opennebula.sparkaiur.io/recovery-mode-until"
	annotationRecoveryTicket        = "storage-provider.opennebula.sparkaiur.io/recovery-ticket"
	annotationAdoptAttachedDevice   = "storage-provider.opennebula.sparkaiur.io/adopt-attached-device"
	annotationConfirmedDeviceSerial = "storage-provider.opennebula.sparkaiur.io/confirmed-device-serial"
	annotationConfirmedVolumeName   = "storage-provider.opennebula.sparkaiur.io/confirmed-volume-name"
	annotationRestartOpt            = "storage-provider.opennebula.sparkaiur.io/restart-optimization"
	annotationDetachGrace           = "storage-provider.opennebula.sparkaiur.io/detach-grace-seconds"
	annotationLastNodePref          = "storage-provider.opennebula.sparkaiur.io/last-node-preference"
	annotationPreferredLastNode     = "storage-provider.opennebula.sparkaiur.io/preferred-last-node"
	annotationAllowCrossNodeUntil   = "storage-provider.opennebula.sparkaiur.io/allow-cross-node-until"
	annotationRequiredNodeInjected  = "storage-provider.opennebula.sparkaiur.io/required-node-injected"
	annotationPreferredNodeInjected = "storage-provider.opennebula.sparkaiur.io/preferred-node-injected"
	annotationPlacementSource       = "storage-provider.opennebula.sparkaiur.io/placement-source"
	annotationPlacementDecision     = "storage-provider.opennebula.sparkaiur.io/placement-decision"
	annotationLastNodeInjected      = "storage-provider.opennebula.sparkaiur.io/last-node-preference-injected"
	annotationSystemDSAffinity      = "storage-provider.opennebula.sparkaiur.io/system-ds-affinity"
	annotationSystemDSInjected      = "storage-provider.opennebula.sparkaiur.io/system-ds-affinity-injected"
	annotationSelectedNode          = "volume.kubernetes.io/selected-node"

	annotationLegacyLastAttachedNode = "csi.opennebula.io/last-attached-node"

	restartOptimizationAnnotationValue = "sticky-local-restart-v1"
	lastNodePreferenceDisabledValue    = "disabled"

	topologySystemDSLabel = opennebula.SystemDatastoreTopologyKey
)

type validationClaimAuthority struct {
	claimUID            string
	datastoreID         int
	datastoreUID        types.UID
	datastoreGeneration int64
	request             string
}

func validationInventoryReadStatus(err error) error {
	if _, ok := status.FromError(err); ok {
		return err
	}
	if errors.IsNotFound(err) || stderrors.Is(err, inventorycache.ErrAmbiguousDatastoreAuthority) {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	return status.Error(codes.Unavailable, err.Error())
}

func inventoryValidationOwner(owner *metav1.OwnerReference) bool {
	return owner != nil && owner.APIVersion == inventoryv1alpha1.SchemeGroupVersion.String() &&
		(owner.Kind == "OpenNebulaDatastoreBenchmarkRun" || owner.Kind == "OpenNebulaDatastore")
}

func hasValidationClaimContract(claim *corev1.PersistentVolumeClaim) bool {
	_, datastore := claim.Annotations[inventoryv1alpha1.ValidationClaimDatastoreAnnotation]
	_, request := claim.Annotations[inventoryv1alpha1.ValidationClaimRequestAnnotation]
	return datastore || request || inventoryValidationOwner(metav1.GetControllerOfNoCopy(claim))
}

func (r *KubeRuntime) scopedValidationClaimName(namespace, name string) bool {
	return namespace != "" && namespace == r.inventoryNamespace && inventoryv1alpha1.IsValidationClaimName(name)
}

func (r *KubeRuntime) readScopedValidationClaim(ctx context.Context, ref *corev1.ObjectReference) (*corev1.PersistentVolumeClaim, error) {
	if r == nil || !r.enabled || r.client == nil || ref == nil || ref.UID == "" || !r.scopedValidationClaimName(ref.Namespace, ref.Name) {
		return nil, nil
	}
	claim, err := r.client.CoreV1().PersistentVolumeClaims(ref.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
	if errors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if claim.UID != ref.UID {
		return nil, nil
	}
	return claim, nil
}

func legacyCephFSBenchmarkClaim(claim *corev1.PersistentVolumeClaim) bool {
	labels := claim.Labels
	run := labels["storage-provider.opennebula.sparkaiur.io/benchmark-run"]
	component := labels["app.kubernetes.io/component"]
	return component == "datastore-benchmark" && run != "" &&
		len(claim.OwnerReferences) == 0 &&
		inventoryv1alpha1.IsValidationClaimName(claim.Name) &&
		claim.Name[:len(claim.Name)-8] ==
			inventoryv1alpha1.ValidationResourcePrefix(inventoryv1alpha1.BenchmarkClaimNamePrefix, run)
}

func possibleCephFSValidationClaim(claim *corev1.PersistentVolumeClaim, provenOrdinaryStatic bool) bool {
	return claim != nil && (hasValidationClaimContract(claim) || legacyCephFSBenchmarkClaim(claim) ||
		(!provenOrdinaryStatic && strings.HasPrefix(claim.Name, inventoryv1alpha1.ValidationClaimNamePrefix)))
}

func (r *KubeRuntime) checkSharedValidationClaimReference(ctx context.Context, ref *corev1.ObjectReference, pvName, volumeID string) error {
	if r == nil || ref == nil || !r.scopedValidationClaimName(ref.Namespace, ref.Name) {
		return nil
	}
	if strings.TrimSpace(string(ref.UID)) == "" ||
		(ref.Kind != "" && ref.Kind != "PersistentVolumeClaim") || (ref.APIVersion != "" && ref.APIVersion != "v1") {
		return attachmentEvidenceUnavailable("validation claim identity is unverified", nil)
	}
	claim, err := r.readScopedValidationClaim(ctx, ref)
	if err != nil {
		return attachmentEvidenceUnavailable("validation claim authority is unreadable", err)
	}
	if claim == nil || claim.Namespace != ref.Namespace || claim.Name != ref.Name {
		return attachmentEvidenceUnavailable("validation claim identity is unverified", nil)
	}
	if possibleCephFSValidationClaim(claim, true) {
		return status.Error(codes.FailedPrecondition, opennebula.ErrCephFSInventoryValidationDisabled.Error())
	}
	if possibleCephFSValidationClaim(claim, false) {
		metadata, err := opennebula.DecodeSharedVolumeID(volumeID)
		if err == nil && metadata.Mode == opennebula.SharedVolumeModeStatic && pvName != "" {
			pv, err := r.client.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
			if err != nil {
				return attachmentEvidenceUnavailable("shared validation PV is unreadable", err)
			}
			binding := pv.Spec.ClaimRef
			if pv.Name == pvName && pv.UID != "" && pv.Spec.CSI != nil && pv.Spec.CSI.VolumeHandle == volumeID &&
				pv.Spec.CSI.Driver == firstNonEmpty(r.driverName, DefaultDriverName) &&
				binding != nil && binding.UID == ref.UID && binding.Namespace == ref.Namespace && binding.Name == ref.Name {
				_, err := r.verifyOrdinaryStaticClaim(ctx, pv, true)
				return err
			}
		}
		return status.Error(codes.FailedPrecondition, opennebula.ErrCephFSInventoryValidationDisabled.Error())
	}
	if !claim.DeletionTimestamp.IsZero() || claim.Status.Phase != corev1.ClaimBound ||
		pvName == "" || claim.Spec.VolumeName != pvName {
		return attachmentEvidenceUnavailable("validation claim binding is unverified", nil)
	}
	return nil
}

func (r *KubeRuntime) readProvisioningValidationClaim(ctx context.Context, params map[string]string) (*corev1.PersistentVolumeClaim, error) {
	claimName, namespace := params[paramPVCName], params[paramPVCNamespace]
	if r == nil || !r.scopedValidationClaimName(namespace, claimName) {
		return nil, nil
	}
	if !r.enabled || r.client == nil {
		return nil, status.Error(codes.Unavailable, "Kubernetes claim identity cannot be verified")
	}
	claim, err := r.client.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, claimName, metav1.GetOptions{})
	if err != nil {
		return nil, validationInventoryReadStatus(fmt.Errorf("read provisioner claim: %w", err))
	}
	return claim, nil
}

func (r *KubeRuntime) validationClaimDatastore(ctx context.Context, volumeName string, params map[string]string, claim *corev1.PersistentVolumeClaim) (*validationClaimAuthority, error) {
	if claim == nil || !hasValidationClaimContract(claim) {
		return nil, nil
	}
	claimName, namespace := params[paramPVCName], params[paramPVCNamespace]
	rawID := claim.Annotations[inventoryv1alpha1.ValidationClaimDatastoreAnnotation]
	marker := claim.Annotations[inventoryv1alpha1.ValidationClaimRequestAnnotation]
	request, markedRequest := inventoryv1alpha1.ParseValidationRequestIdentity(marker)
	uid := string(claim.UID)
	if uid == "" || claim.Name != claimName || claim.Namespace != namespace ||
		volumeName != "pvc-"+uid || params[paramPVName] != volumeName ||
		(params[paramPVCUID] != "" && params[paramPVCUID] != uid) || !claim.DeletionTimestamp.IsZero() ||
		(claim.Status.Phase == corev1.ClaimBound && claim.Spec.VolumeName == "") ||
		(claim.Spec.VolumeName != "" && claim.Spec.VolumeName != volumeName) {
		return nil, fmt.Errorf("validation claim identity or volume binding differs")
	}
	id, err := strconv.Atoi(rawID)
	if err != nil || id < 0 || strconv.Itoa(id) != rawID || !markedRequest || len(claim.OwnerReferences) != 0 {
		return nil, fmt.Errorf("validation claim datastore or request marker is unverified")
	}
	if strings.TrimSpace(params[storageClassParamDatastoreIDs]) != rawID {
		return nil, fmt.Errorf("validation claim must select only OpenNebula datastore %d", id)
	}
	if r.inventoryClient == nil {
		return nil, status.Error(codes.Unavailable, "inventory runtime is not enabled")
	}

	var expectedName, requestVersion string
	var run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun
	if request.Kind == inventoryv1alpha1.ValidationBenchmarkKind {
		run = &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
		if err := r.inventoryClient.Get(ctx, types.NamespacedName{Name: request.Name}, run); err != nil {
			if errors.IsNotFound(err) {
				return nil, status.Error(codes.FailedPrecondition, "benchmark request no longer exists")
			}
			return nil, status.Error(codes.Unavailable, "benchmark request authority could not be read")
		}
		if run.Namespace != "" || run.Name != request.Name || run.UID != request.UID ||
			!run.DeletionTimestamp.IsZero() || run.Generation < 1 || run.Spec.DatastoreID == nil || *run.Spec.DatastoreID != id {
			return nil, fmt.Errorf("benchmark request identity or datastore changed")
		}
		expectedName = inventoryv1alpha1.BenchmarkResourceName(inventoryv1alpha1.BenchmarkClaimNamePrefix, *run)
		requestVersion = strconv.FormatInt(run.Generation, 10)
	}
	record, err := inventorycache.ReadValidationDatastore(ctx, r.inventoryClient, id, nil)
	if err != nil {
		return nil, validationInventoryReadStatus(err)
	}
	if run != nil {
		backend := strings.TrimSpace(record.Status.Backend)
		if backend == "" {
			backend = record.Spec.Discovery.ExpectedBackend
		}
		if err := inventoryv1alpha1.CheckBenchmarkClaimTemplate(run, backend, claim); err != nil {
			return nil, err
		}
	}
	if request.Kind == inventoryv1alpha1.ValidationDatastoreKind {
		validation := record.Spec.Validation
		if record.Name != request.Name || record.UID != request.UID ||
			validation.Mode != inventoryv1alpha1.DatastoreValidationModeManual || strings.TrimSpace(validation.RunNonce) == "" {
			return nil, fmt.Errorf("manual validation request identity or mode changed")
		}
		expectedName = inventoryv1alpha1.ValidationResourceName(inventoryv1alpha1.ValidationClaimNamePrefix, record.Name, validation.RunNonce)
		requestVersion = validation.RunNonce
		if err := inventoryv1alpha1.CheckManualValidationClaimTemplate(record, claim); err != nil {
			return nil, err
		}
	}
	if claimName != expectedName || request.Version != requestVersion {
		return nil, fmt.Errorf("validation claim no longer matches the current inventory request")
	}
	return &validationClaimAuthority{
		claimUID: uid, datastoreID: id, datastoreUID: record.UID, datastoreGeneration: record.Generation, request: marker,
	}, nil
}

type PlacementReport struct {
	Backend                     string `json:"backend,omitempty"`
	DatastoreID                 *int   `json:"datastoreID,omitempty"`
	DatastoreName               string `json:"datastoreName,omitempty"`
	SelectionPolicy             string `json:"selectionPolicy,omitempty"`
	FallbackUsed                *bool  `json:"fallbackUsed,omitempty"`
	CompatibilityAwareSelection *bool  `json:"compatibilityAwareSelection,omitempty"`
	LastAttachedNode            string `json:"lastAttachedNode,omitempty"`
	RestartOptimization         string `json:"restartOptimization,omitempty"`
	DetachGraceSeconds          int    `json:"detachGraceSeconds,omitempty"`
}

type VolumeRuntimeContext struct {
	PVName                  string
	pvUID                   types.UID
	pvClaimRef              *corev1.ObjectReference
	pvPhase                 corev1.PersistentVolumePhase
	pvDeleting              bool
	pvcPhase                corev1.PersistentVolumeClaimPhase
	pvcDeleting             bool
	PVCNamespace            string
	PVCName                 string
	PVCUID                  types.UID
	verifiedClaimBinding    bool
	PVAnnotations           map[string]string
	PVCAnnotations          map[string]string
	AccessModes             []corev1.PersistentVolumeAccessMode
	Backend                 string
	backendAttribute        string
	pvAttributes            map[string]string
	DatastoreID             int
	datastorePlacementKnown bool
	RestartMode             string
	DetachGraceHint         int
}

type KubeRuntime struct {
	driverName         string
	client             kubernetes.Interface
	inventoryClient    ctrlclient.Client
	inventoryNamespace string
	recorder           record.EventRecorder
	enabled            bool
	staleVAGrace       time.Duration

	inventoryNodeCacheMu sync.Mutex
	inventoryNodeCache   map[string]inventoryNodeCacheEntry
}

type inventoryNodeCacheEntry struct {
	node      *inventoryv1alpha1.OpenNebulaNode
	expiresAt time.Time
}

const hotplugStateConfigMapName = "opennebula-csi-hotplug-state"

type KubernetesNodeHealth struct {
	Ready         bool
	Unschedulable bool
}

func NewKubeRuntime(component string, pluginConfig config.CSIPluginConfig) *KubeRuntime {
	inventoryNamespace, _ := pluginConfig.GetString(config.InventoryControllerNamespaceVar)
	cfg, err := rest.InClusterConfig()
	if err != nil {
		klog.V(2).InfoS("Kubernetes runtime disabled", "reason", "not running in cluster", "err", err)
		return &KubeRuntime{inventoryNamespace: inventoryNamespace}
	}
	config.ApplyKubeAPIClientRateLimit(cfg, pluginConfig)

	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		klog.Warningf("failed to initialize Kubernetes client for runtime integrations: %v", err)
		return &KubeRuntime{inventoryNamespace: inventoryNamespace}
	}
	inventoryClient := newInventoryRuntimeClient(cfg)

	broadcaster := record.NewBroadcaster()
	broadcaster.StartStructuredLogging(0)
	broadcaster.StartRecordingToSink(&typedcorev1.EventSinkImpl{Interface: client.CoreV1().Events("")})
	recorder := broadcaster.NewRecorder(clientgoscheme.Scheme, corev1.EventSource{Component: component})

	return &KubeRuntime{
		driverName:         component,
		client:             client,
		inventoryClient:    inventoryClient,
		inventoryNamespace: inventoryNamespace,
		recorder:           recorder,
		enabled:            true,
		staleVAGrace:       90 * time.Second,
	}
}

func newInventoryRuntimeClient(cfg *rest.Config) ctrlclient.Client {
	scheme := kruntime.NewScheme()
	if err := inventoryv1alpha1.AddToScheme(scheme); err != nil {
		klog.V(2).InfoS("Inventory runtime client disabled", "err", err)
		return nil
	}
	client, err := ctrlclient.New(cfg, ctrlclient.Options{Scheme: scheme})
	if err != nil {
		klog.V(2).InfoS("Inventory runtime client disabled", "err", err)
		return nil
	}
	return client
}

func (r *KubeRuntime) EmitPVCEvent(ctx context.Context, namespace, name, reason, message string, expectedUID ...types.UID) {
	r.emitPVCEvent(ctx, namespace, name, corev1.EventTypeNormal, reason, message, expectedUID...)
}

func (r *KubeRuntime) emitPVCEvent(ctx context.Context, namespace, name, eventType, reason, message string, expectedUID ...types.UID) {
	if r == nil || !r.enabled || namespace == "" || name == "" {
		return
	}
	if len(expectedUID) != 0 && expectedUID[0] == "" {
		return
	}
	pvc, err := r.client.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		klog.V(2).InfoS("Skipping PVC event emission", "namespace", namespace, "name", name, "reason", reason, "err", err)
		return
	}
	if len(expectedUID) != 0 && pvc.UID != expectedUID[0] {
		return
	}
	r.emitNamespacedEvent(ctx, pvc.Namespace, pvc.Name, pvc.UID, "PersistentVolumeClaim", eventType, reason, message)
}

func (r *KubeRuntime) EmitPVEvent(ctx context.Context, name, reason, message string) {
	if r == nil || !r.enabled || name == "" {
		return
	}
	pv, err := r.client.CoreV1().PersistentVolumes().Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		klog.V(2).InfoS("Skipping PV event emission", "name", name, "reason", reason, "err", err)
		return
	}
	r.recorder.Eventf(pv, corev1.EventTypeNormal, reason, "%s", message)
}

func (r *KubeRuntime) EmitWarningEventOnPVC(ctx context.Context, namespace, name, reason, message string, expectedUID ...types.UID) {
	r.emitPVCEvent(ctx, namespace, name, corev1.EventTypeWarning, reason, message, expectedUID...)
}

func (r *KubeRuntime) annotateProvisionedPVAsync(ctx context.Context, pvName, driver, volume string, claim corev1.ObjectReference, report PlacementReport) {
	if r == nil || !r.enabled || pvName == "" || claim.UID == "" || claim.Namespace == "" || claim.Name == "" {
		return
	}

	go func() {
		pollCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()

		err := wait.PollUntilContextTimeout(pollCtx, time.Second, 30*time.Second, true, func(ctx context.Context) (bool, error) {
			pv, err := r.client.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
			if err != nil {
				return false, nil
			}
			ref := pv.Spec.ClaimRef
			if ref == nil || ref.UID == "" {
				return false, nil
			}
			if pv.UID == "" || pv.ResourceVersion == "" || pv.DeletionTimestamp != nil ||
				ref.UID != claim.UID || ref.Namespace != claim.Namespace || ref.Name != claim.Name ||
				pv.Spec.CSI == nil || pv.Spec.CSI.Driver != driver || pv.Spec.CSI.VolumeHandle != volume {
				return true, nil
			}
			payload, err := buildPVAnnotationPatch(report, pv)
			if err != nil {
				return false, err
			}
			_, err = r.client.CoreV1().PersistentVolumes().Patch(ctx, pvName, types.MergePatchType, payload, metav1.PatchOptions{})
			return err == nil, nil
		})
		if err != nil {
			klog.V(2).InfoS("Failed to annotate PV", "pvName", pvName, "err", err)
		}
	}()
}

func (r *KubeRuntime) annotatePublishedPVAsync(binding *VolumeRuntimeContext, driver, volume, node string, graceSeconds int) {
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		err := retry.OnError(retry.DefaultRetry, func(err error) bool {
			return errors.IsConflict(err) || errors.IsInvalid(err)
		}, func() error {
			return r.annotatePublishedPV(ctx, binding, driver, volume, node, graceSeconds)
		})
		if err != nil {
			if binding.PVAnnotations[annotationPublishMoveReceipt] != "" || binding.PVAnnotations[annotationAllowCrossNodeUntil] != "" {
				klog.V(2).InfoS("Failed to annotate published PV", "pvName", binding.PVName)
				return
			}
			klog.V(2).InfoS("Failed to annotate published PV", "pvName", binding.PVName, "err", err)
		}
	}()
}

func (r *KubeRuntime) annotatePublishedPV(ctx context.Context, binding *VolumeRuntimeContext, driver, volume, node string, graceSeconds int) error {
	if binding.pvUID == "" || binding.pvDeleting {
		return nil
	}
	pvs := r.client.CoreV1().PersistentVolumes()
	pv, err := pvs.Get(ctx, binding.PVName, metav1.GetOptions{})
	if err != nil || !publishPVIdentityMatches(pv, binding, driver, volume) ||
		!attachmentPlacementMatches(binding.PVAnnotations, pv) {
		return err
	}
	if binding.verifiedClaimBinding {
		pvc, reused, err := r.attachmentClaim(ctx, pv)
		if err != nil || reused || pvc == nil || pvc.UID != binding.PVCUID || pvc.Status.Phase != binding.pvcPhase ||
			pvc.DeletionTimestamp != nil || !samePublishAnnotations(binding.PVCAnnotations, pvc.Annotations) {
			return err
		}
	}
	updates, err := placementAnnotations(PlacementReport{
		LastAttachedNode:    node,
		RestartOptimization: binding.RestartMode,
		DetachGraceSeconds:  graceSeconds,
	}, pv)
	if err != nil {
		return err
	}
	annotations := cloneStringMap(pv.Annotations)
	for key, value := range updates {
		annotations[key] = value
	}
	patch := []map[string]any{
		{"op": "test", "path": "/metadata/uid", "value": pv.UID},
		{"op": "test", "path": "/spec/csi/driver", "value": driver},
		{"op": "test", "path": "/spec/csi/volumeHandle", "value": volume},
	}
	if pv.ResourceVersion != "" {
		patch = append(patch, map[string]any{"op": "test", "path": "/metadata/resourceVersion", "value": pv.ResourceVersion})
	}
	if len(pv.Annotations) != 0 {
		patch = append(patch, map[string]any{"op": "test", "path": "/metadata/annotations", "value": pv.Annotations})
	} else if pv.ResourceVersion == "" {
		return fmt.Errorf("PV annotation update requires resourceVersion when annotations are absent")
	}
	if pv.Spec.ClaimRef != nil {
		patch = append(patch, map[string]any{"op": "test", "path": "/spec/claimRef", "value": pv.Spec.ClaimRef})
	}
	patch = append(patch, map[string]any{"op": "add", "path": "/metadata/annotations", "value": annotations})
	payload, err := json.Marshal(patch)
	if err != nil {
		return err
	}
	_, err = pvs.Patch(ctx, pv.Name, types.JSONPatchType, payload, metav1.PatchOptions{})
	return err
}

func (r *KubeRuntime) GetNodeLabel(ctx context.Context, nodeName, labelKey string) (string, error) {
	if r == nil || !r.enabled {
		return "", fmt.Errorf("kubernetes runtime is not enabled")
	}
	if strings.TrimSpace(nodeName) == "" {
		return "", fmt.Errorf("node name is required")
	}
	if strings.TrimSpace(labelKey) == "" {
		return "", fmt.Errorf("label key is required")
	}

	node, err := r.client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		return "", err
	}

	return strings.TrimSpace(node.Labels[labelKey]), nil
}

func (r *KubeRuntime) GetNodeHostname(ctx context.Context, nodeName string) (string, error) {
	value, err := r.GetNodeLabel(ctx, nodeName, corev1.LabelHostname)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(value) != "" {
		return strings.TrimSpace(value), nil
	}
	return strings.TrimSpace(nodeName), nil
}

func (r *KubeRuntime) UpsertConfigMapData(ctx context.Context, namespace, name string, data map[string]string) error {
	if r == nil || !r.enabled {
		return fmt.Errorf("kubernetes runtime is not enabled")
	}
	if namespace == "" {
		namespace = namespaceFromServiceAccount()
	}
	cmClient := r.client.CoreV1().ConfigMaps(namespace)
	payload, err := json.Marshal(map[string]any{"data": data})
	if err != nil {
		return err
	}
	_, err = cmClient.Patch(ctx, name, types.MergePatchType, payload, metav1.PatchOptions{})
	if err == nil {
		return nil
	}
	if !errors.IsNotFound(err) {
		return err
	}
	_, err = cmClient.Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Data:       data,
	}, metav1.CreateOptions{})
	if errors.IsAlreadyExists(err) {
		_, err = cmClient.Patch(ctx, name, types.MergePatchType, payload, metav1.PatchOptions{})
	}
	return err
}

func hotplugSnapshotAnnotationKey(key string) string {
	keyHash := sha256.Sum256([]byte(key))
	return fmt.Sprintf("storage-provider.opennebula.sparkaiur.io/snapshot-%x", keyHash[:16])
}

// Snapshot writes carry the fetched resourceVersion, including deletion. A delayed
// request that outlives its timeout cannot overwrite a newer successful snapshot.
func (r *KubeRuntime) setConfigMapSnapshot(ctx context.Context, namespace, name, key, payload string) error {
	client := r.client.CoreV1().ConfigMaps(namespace)
	annotations := map[string]string{hotplugSnapshotAnnotationKey(key): uuid.NewString()}
	result := retryOnConflict(retry.DefaultRetry, func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		cm, err := client.Get(ctx, name, metav1.GetOptions{})
		if errors.IsNotFound(err) {
			data := map[string]string{}
			if payload != "" {
				data[key] = payload
			}
			_, err = client.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, Annotations: annotations}, Data: data}, metav1.CreateOptions{})
			if errors.IsAlreadyExists(err) {
				return errors.NewConflict(corev1.Resource("configmaps"), name, err)
			}
			return err
		}
		if err != nil {
			return err
		}
		var value any
		if payload != "" {
			value = payload
		}
		patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"resourceVersion": cm.ResourceVersion, "annotations": annotations}, "data": map[string]any{key: value}})
		if err != nil {
			return err
		}
		_, err = client.Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{})
		return err
	})
	if err := ctx.Err(); err != nil {
		return err
	}
	return result
}

func (r *KubeRuntime) DeleteConfigMapKey(ctx context.Context, namespace, name, key string) error {
	if r == nil || !r.enabled {
		return fmt.Errorf("kubernetes runtime is not enabled")
	}
	if namespace == "" {
		namespace = namespaceFromServiceAccount()
	}
	cmClient := r.client.CoreV1().ConfigMaps(namespace)
	payload, err := json.Marshal(map[string]any{
		"data": map[string]any{key: nil},
	})
	if err != nil {
		return err
	}
	_, err = cmClient.Patch(ctx, name, types.MergePatchType, payload, metav1.PatchOptions{})
	if errors.IsNotFound(err) {
		return nil
	}
	return err
}

func (r *KubeRuntime) deleteConfigMapKeyIfCurrent(ctx context.Context, observed *corev1.ConfigMap, key, value string) error {
	_, err := r.changeConfigMapKeyIfCurrent(ctx, observed, key, value, nil, nil)
	return err
}

// Keep the original UID and bytes across retries. Update carries the latest
// resourceVersion, so even a refresh between the GET and UPDATE is preserved.
func (r *KubeRuntime) changeConfigMapKeyIfCurrent(ctx context.Context, observed *corev1.ConfigMap, key, value string, replacement *string, stillCurrent func() bool) (bool, error) {
	client := r.client.CoreV1().ConfigMaps(observed.Namespace)
	changed := false
	err := retryOnConflict(retry.DefaultRetry, func() error {
		if err := controllerDispatchError(ctx); err != nil {
			return err
		}
		current, err := client.Get(ctx, observed.Name, metav1.GetOptions{})
		if errors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if raw, present := current.Data[key]; current.UID != observed.UID || !present || raw != value {
			return nil
		}
		if observed.Name == hotplugQueueStateConfigMapName {
			annotation := hotplugSnapshotAnnotationKey(key)
			before, had := observed.Annotations[annotation]
			after, has := current.Annotations[annotation]
			if had != has || before != after {
				return nil
			}
			delete(current.Annotations, annotation)
		}
		if replacement == nil {
			delete(current.Data, key)
		} else {
			current.Data[key] = *replacement
		}
		if stillCurrent != nil && !stillCurrent() {
			return nil
		}
		if err := controllerDispatchError(ctx); err != nil {
			return err
		}
		_, err = client.Update(ctx, current, metav1.UpdateOptions{})
		changed = err == nil
		return err
	})
	return changed, err
}

func (r *KubeRuntime) DeletePVAnnotation(ctx context.Context, pvName, key string) error {
	if r == nil || !r.enabled {
		return fmt.Errorf("kubernetes runtime is not enabled")
	}
	if strings.TrimSpace(pvName) == "" || strings.TrimSpace(key) == "" {
		return nil
	}
	return retryOnConflict(retry.DefaultRetry, func() error {
		pv, err := r.client.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
		if err != nil {
			if errors.IsNotFound(err) {
				return nil
			}
			return err
		}
		if len(pv.Annotations) == 0 {
			return nil
		}
		if _, ok := pv.Annotations[key]; !ok {
			return nil
		}
		delete(pv.Annotations, key)
		_, err = r.client.CoreV1().PersistentVolumes().Update(ctx, pv, metav1.UpdateOptions{})
		return err
	})
}

func (r *KubeRuntime) GetConfigMap(ctx context.Context, namespace, name string) (*corev1.ConfigMap, error) {
	if r == nil || !r.enabled {
		return nil, fmt.Errorf("kubernetes runtime is not enabled")
	}
	if namespace == "" {
		namespace = namespaceFromServiceAccount()
	}
	return r.client.CoreV1().ConfigMaps(namespace).Get(ctx, name, metav1.GetOptions{})
}

func (r *KubeRuntime) attachmentClaim(ctx context.Context, pv *corev1.PersistentVolume) (*corev1.PersistentVolumeClaim, bool, error) {
	claim := pv.Spec.ClaimRef
	if claim == nil {
		return nil, false, nil
	}
	if claim.UID == "" {
		return nil, false, fmt.Errorf("PV claim UID is unavailable")
	}
	pvc, err := r.client.CoreV1().PersistentVolumeClaims(claim.Namespace).Get(ctx, claim.Name, metav1.GetOptions{})
	if errors.IsNotFound(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if pvc.UID != "" && pvc.UID != claim.UID && pv.Status.Phase == corev1.VolumeReleased && pvc.Spec.VolumeName != pv.Name {
		return pvc, true, nil
	}
	if pvc.UID != claim.UID || pvc.Spec.VolumeName != pv.Name {
		return nil, false, fmt.Errorf("PV claim identity is unverified")
	}
	return pvc, false, nil
}

func (r *KubeRuntime) verifyReleasedClaimNameReuse(ctx context.Context, original *corev1.PersistentVolume, reused *corev1.PersistentVolumeClaim, readback bool) error {
	if original.Status.Phase != corev1.VolumeReleased {
		return attachmentEvidenceUnavailable("reused claim name has no verified independent binding", nil)
	}
	if readback && pendingReplacementClaim(original, reused) {
		return ctx.Err()
	}
	return r.verifyIndependentClaimBinding(ctx, original, reused)
}

func pendingReplacementClaim(original *corev1.PersistentVolume, reused *corev1.PersistentVolumeClaim) bool {
	claim := original.Spec.ClaimRef
	return claim != nil && claim.UID != "" && reused.UID != "" && reused.UID != claim.UID &&
		reused.Name == claim.Name && reused.Namespace == claim.Namespace &&
		reused.Status.Phase == corev1.ClaimPending && reused.Spec.VolumeName != original.Name
}

func (r *KubeRuntime) verifyIndependentClaimBinding(ctx context.Context, original *corev1.PersistentVolume, reused *corev1.PersistentVolumeClaim) error {
	if reused.UID == "" || !reused.DeletionTimestamp.IsZero() || reused.Status.Phase != corev1.ClaimBound ||
		reused.Spec.VolumeName == "" || reused.Spec.VolumeName == original.Name {
		return attachmentEvidenceUnavailable("reused claim name has no verified independent binding", nil)
	}
	other, err := r.client.CoreV1().PersistentVolumes().Get(ctx, reused.Spec.VolumeName, metav1.GetOptions{})
	if err != nil || other.Status.Phase != corev1.VolumeBound || other.DeletionTimestamp != nil || other.UID == "" || other.UID == original.UID ||
		other.Spec.ClaimRef == nil || other.Spec.ClaimRef.UID != reused.UID ||
		other.Spec.ClaimRef.Namespace != reused.Namespace || other.Spec.ClaimRef.Name != reused.Name ||
		(other.Spec.CSI != nil && other.Spec.CSI.Driver == original.Spec.CSI.Driver && other.Spec.CSI.VolumeHandle == original.Spec.CSI.VolumeHandle) {
		return attachmentEvidenceUnavailable("reused claim name has no verified independent binding", err)
	}
	return ctx.Err()
}

func (r *KubeRuntime) ResolveVolumeRuntimeContext(ctx context.Context, volumeHandle string) (*VolumeRuntimeContext, error) {
	if r == nil || !r.enabled {
		return nil, fmt.Errorf("kubernetes runtime is not enabled")
	}
	if strings.TrimSpace(volumeHandle) == "" {
		return nil, fmt.Errorf("volume handle is required")
	}

	pvs, err := r.client.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}

	driverName := firstNonEmpty(r.driverName, DefaultDriverName)
	matches := 0
	for _, pv := range pvs.Items {
		if pv.Spec.CSI != nil && pv.Spec.CSI.Driver == driverName && pv.Spec.CSI.VolumeHandle == volumeHandle {
			matches++
		}
	}
	if matches > 1 {
		return nil, fmt.Errorf("multiple owned persistent volumes for handle %s", volumeHandle)
	}
	for i := range pvs.Items {
		pv := &pvs.Items[i]
		if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != driverName || pv.Spec.CSI.VolumeHandle != volumeHandle {
			continue
		}

		return r.volumeRuntimeContext(ctx, pv), nil
	}

	return nil, fmt.Errorf("persistent volume for handle %s not found", volumeHandle)
}

func (r *KubeRuntime) volumeRuntimeContext(ctx context.Context, pv *corev1.PersistentVolume) *VolumeRuntimeContext {
	var pvc *corev1.PersistentVolumeClaim
	if ref := pv.Spec.ClaimRef; ref != nil {
		claim, err := r.client.CoreV1().PersistentVolumeClaims(ref.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
		if err == nil {
			pvc = claim
		}
	}
	return volumeRuntimeContextForClaim(pv, pvc)
}

func volumeRuntimeContextForClaim(pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim) *VolumeRuntimeContext {
	runtimeCtx := &VolumeRuntimeContext{
		PVName:        pv.Name,
		pvUID:         pv.UID,
		pvClaimRef:    pv.Spec.ClaimRef.DeepCopy(),
		pvPhase:       pv.Status.Phase,
		pvDeleting:    pv.DeletionTimestamp != nil,
		PVAnnotations: cloneStringMap(pv.Annotations),
		AccessModes:   append([]corev1.PersistentVolumeAccessMode(nil), pv.Spec.AccessModes...),
	}
	runtimeCtx.Backend = strings.TrimSpace(pv.Annotations[annotationBackend])
	runtimeCtx.backendAttribute = pv.Spec.CSI.VolumeAttributes[annotationBackend]
	runtimeCtx.pvAttributes = cloneStringMap(pv.Spec.CSI.VolumeAttributes)
	runtimeCtx.RestartMode = strings.TrimSpace(runtimeCtx.PVAnnotations[annotationRestartOpt])
	if rawGrace := strings.TrimSpace(runtimeCtx.PVAnnotations[annotationDetachGrace]); rawGrace != "" {
		if parsed, convErr := strconv.Atoi(rawGrace); convErr == nil {
			runtimeCtx.DetachGraceHint = parsed
		}
	}
	runtimeCtx.setDatastorePlacement(pv)

	if pv.Spec.ClaimRef != nil {
		runtimeCtx.PVCNamespace = pv.Spec.ClaimRef.Namespace
		runtimeCtx.PVCName = pv.Spec.ClaimRef.Name
		if pvc != nil && pv.Spec.ClaimRef.UID != "" && pvc.UID != pv.Spec.ClaimRef.UID {
			runtimeCtx.PVCNamespace = ""
			runtimeCtx.PVCName = ""
		} else if pvc != nil {
			runtimeCtx.PVCUID = pv.Spec.ClaimRef.UID
			runtimeCtx.pvcPhase, runtimeCtx.pvcDeleting = pvc.Status.Phase, pvc.DeletionTimestamp != nil
			runtimeCtx.verifiedClaimBinding = runtimeCtx.PVCUID != "" && pvc.Spec.VolumeName == pv.Name
			runtimeCtx.PVCAnnotations = cloneStringMap(pvc.Annotations)
			if runtimeCtx.RestartMode == "" {
				runtimeCtx.RestartMode = strings.TrimSpace(runtimeCtx.PVCAnnotations[annotationRestartOpt])
			}
			if runtimeCtx.DetachGraceHint == 0 {
				if rawGrace := strings.TrimSpace(runtimeCtx.PVCAnnotations[annotationDetachGrace]); rawGrace != "" {
					if parsed, convErr := strconv.Atoi(rawGrace); convErr == nil {
						runtimeCtx.DetachGraceHint = parsed
					}
				}
			}
		}
	}
	return runtimeCtx
}

func (r *KubeRuntime) PodUIDExists(ctx context.Context, uid string) (bool, error) {
	return r.PodUIDExistsOnNode(ctx, "", uid)
}

func (r *KubeRuntime) PodUIDExistsOnNode(ctx context.Context, nodeName, uid string) (bool, error) {
	if r == nil || !r.enabled {
		return false, fmt.Errorf("kubernetes runtime is not enabled")
	}
	uid = strings.TrimSpace(uid)
	if uid == "" {
		return false, fmt.Errorf("pod UID is required")
	}
	opts := metav1.ListOptions{}
	if trimmedNode := strings.TrimSpace(nodeName); trimmedNode != "" {
		opts.FieldSelector = fields.OneTermEqualSelector("spec.nodeName", trimmedNode).String()
	}
	pods, err := r.client.CoreV1().Pods("").List(ctx, opts)
	if err != nil {
		return false, err
	}
	for _, pod := range pods.Items {
		if string(pod.UID) == uid {
			return true, nil
		}
	}
	return false, nil
}

func (r *KubeRuntime) IsNodeReady(ctx context.Context, nodeName string) (bool, error) {
	health, err := r.NodeHealth(ctx, nodeName)
	if err != nil {
		return false, err
	}
	return health.Ready, nil
}

func (r *KubeRuntime) NodeHealth(ctx context.Context, nodeName string) (KubernetesNodeHealth, error) {
	if r == nil || !r.enabled {
		return KubernetesNodeHealth{}, fmt.Errorf("kubernetes runtime is not enabled")
	}
	node, err := r.client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		return KubernetesNodeHealth{}, err
	}
	health := KubernetesNodeHealth{Unschedulable: node.Spec.Unschedulable}
	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeReady {
			health.Ready = condition.Status == corev1.ConditionTrue
			return health, nil
		}
	}
	return health, nil
}

func (r *KubeRuntime) OpenNebulaNode(ctx context.Context, nodeName string) (*inventoryv1alpha1.OpenNebulaNode, error) {
	if r == nil || !r.enabled || r.inventoryClient == nil {
		return nil, fmt.Errorf("inventory runtime is not enabled")
	}
	nodeName = strings.TrimSpace(nodeName)
	if nodeName == "" {
		return nil, fmt.Errorf("node name is required")
	}
	now := time.Now().UTC()
	r.inventoryNodeCacheMu.Lock()
	if entry, ok := r.inventoryNodeCache[nodeName]; ok && entry.expiresAt.After(now) && entry.node != nil {
		cached := entry.node.DeepCopy()
		r.inventoryNodeCacheMu.Unlock()
		return cached, nil
	}
	r.inventoryNodeCacheMu.Unlock()

	node := &inventoryv1alpha1.OpenNebulaNode{}
	if err := r.inventoryClient.Get(ctx, types.NamespacedName{Name: nodeName}, node); err != nil {
		return nil, err
	}

	r.inventoryNodeCacheMu.Lock()
	if r.inventoryNodeCache == nil {
		r.inventoryNodeCache = map[string]inventoryNodeCacheEntry{}
	}
	r.inventoryNodeCache[nodeName] = inventoryNodeCacheEntry{
		node:      node.DeepCopy(),
		expiresAt: now.Add(5 * time.Second),
	}
	r.inventoryNodeCacheMu.Unlock()
	return node, nil
}

func (r *KubeRuntime) OpenNebulaDatastoreByID(ctx context.Context, datastoreID int) (*inventoryv1alpha1.OpenNebulaDatastore, error) {
	if r == nil || !r.enabled || r.inventoryClient == nil {
		return nil, fmt.Errorf("inventory runtime is not enabled")
	}
	if datastoreID < 0 {
		return nil, fmt.Errorf("datastore id is required")
	}

	var list inventoryv1alpha1.OpenNebulaDatastoreList
	if err := r.inventoryClient.List(ctx, &list); err != nil {
		return nil, err
	}
	item, found, err := inventorycache.ResolveDatastoreRecord(list.Items, datastoreID)
	if err != nil {
		return nil, err
	}
	if found {
		return item.DeepCopy(), nil
	}
	return nil, errors.NewNotFound(schema.GroupResource{
		Group: inventoryv1alpha1.SchemeGroupVersion.Group, Resource: "opennebuladatastores",
	}, strconv.Itoa(datastoreID))
}

func (r *KubeRuntime) VolumeDesiredOnNode(ctx context.Context, volumeHandle, nodeName string) (bool, string, error) {
	if r == nil || !r.enabled {
		return false, "", fmt.Errorf("kubernetes runtime is not enabled")
	}
	nodeName = strings.TrimSpace(nodeName)
	if strings.TrimSpace(volumeHandle) == "" || nodeName == "" {
		return false, "", nil
	}
	state, err := r.DesiredNodeForVolume(ctx, volumeHandle)
	if err != nil {
		return false, "", err
	}
	if !state.Desired {
		return false, state.DemandSourceOrReason(), nil
	}
	if state.MultipleNodes {
		for _, referencedNode := range state.ReferencedNodes {
			if strings.TrimSpace(referencedNode) == nodeName {
				return true, state.DemandSourceOrReason(), nil
			}
		}
		return false, state.DemandSourceOrReason(), nil
	}
	if strings.TrimSpace(state.NodeName) == nodeName {
		return true, state.DemandSourceOrReason(), nil
	}
	return false, state.DemandSourceOrReason(), nil
}

func (r *KubeRuntime) staleVolumeAttachmentGrace() time.Duration {
	if r == nil || r.staleVAGrace <= 0 {
		return 90 * time.Second
	}
	return r.staleVAGrace
}

func (r *KubeRuntime) AutomaticMaintenanceTrigger(ctx context.Context, nodeName string) (string, bool, error) {
	identity, err := r.NodeIdentity(ctx, nodeName)
	if err != nil {
		return "", false, err
	}
	if !identity.Exists {
		return "", false, nil
	}
	if identity.Unschedulable {
		draining, err := r.nodeHasTerminatingWorkloadPods(ctx, nodeName)
		if err != nil {
			return "", false, err
		}
		if draining {
			return protectionTriggerDrainInProgress, true, nil
		}
		return protectionTriggerNodeUnschedulable, true, nil
	}
	if !identity.Ready {
		return protectionTriggerNodeNotReady, true, nil
	}
	return "", false, nil
}

func (r *KubeRuntime) nodeHasTerminatingWorkloadPods(ctx context.Context, nodeName string) (bool, error) {
	if r == nil || !r.enabled {
		return false, fmt.Errorf("kubernetes runtime is not enabled")
	}
	nodeName = strings.TrimSpace(nodeName)
	if nodeName == "" {
		return false, nil
	}
	pods, err := r.client.CoreV1().Pods("").List(ctx, metav1.ListOptions{FieldSelector: "spec.nodeName=" + nodeName})
	if err != nil {
		return false, err
	}
	for idx := range pods.Items {
		pod := &pods.Items[idx]
		if pod.DeletionTimestamp == nil {
			continue
		}
		if podControllerKind(pod) == "DaemonSet" {
			continue
		}
		return true, nil
	}
	return false, nil
}

func podControllerKind(pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}
	for _, owner := range pod.OwnerReferences {
		if owner.Controller != nil && *owner.Controller {
			return strings.TrimSpace(owner.Kind)
		}
	}
	return ""
}

func (r *KubeRuntime) emitNamespacedEvent(ctx context.Context, namespace, name string, uid types.UID, kind, eventType, reason, message string) {
	if r == nil || !r.enabled || namespace == "" || name == "" {
		return
	}

	now := metav1.Now()
	event := &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: fmt.Sprintf("%s-", strings.ToLower(name)),
			Namespace:    namespace,
		},
		InvolvedObject: corev1.ObjectReference{
			Kind:       kind,
			Namespace:  namespace,
			Name:       name,
			UID:        uid,
			APIVersion: "v1",
		},
		Reason:              reason,
		Message:             message,
		Source:              corev1.EventSource{Component: DefaultDriverName},
		Type:                eventType,
		FirstTimestamp:      now,
		LastTimestamp:       now,
		Count:               1,
		ReportingController: DefaultDriverName,
	}

	if _, err := r.client.CoreV1().Events(namespace).Create(ctx, event, metav1.CreateOptions{}); err != nil {
		if errors.IsAlreadyExists(err) {
			return
		}
		klog.V(2).InfoS("Failed to emit namespaced event", "namespace", namespace, "name", name, "reason", reason, "err", err)
	}
}

func pvPlacementDatastoreID(pv *corev1.PersistentVolume) (*int, error) {
	var annotation *int
	if raw := strings.TrimSpace(pv.Annotations[annotationDatastoreID]); raw != "" {
		id, err := strconv.Atoi(raw)
		if err != nil || id < 0 {
			return nil, fmt.Errorf("invalid datastore-id annotation %q", raw)
		}
		annotation = &id
	}
	if csi := pv.Spec.CSI; csi != nil && csi.Driver == DefaultDriverName && csi.VolumeHandle != "" {
		if raw, present := csi.VolumeAttributes[annotationDatastoreID]; present {
			id, ok := opennebula.ParseSystemDatastoreTopologyID(raw)
			if !ok {
				return nil, fmt.Errorf("invalid CSI datastore-id attribute %q", raw)
			}
			if annotation != nil && *annotation != 0 && *annotation != id {
				return nil, fmt.Errorf("PV datastore-id annotation differs from CSI placement")
			}
			return &id, nil
		}
	}
	if annotation != nil && *annotation != 0 {
		return annotation, nil
	}
	return nil, nil
}

func (v *VolumeRuntimeContext) setDatastorePlacement(pv *corev1.PersistentVolume) {
	if id, _ := pvPlacementDatastoreID(pv); id != nil {
		v.DatastoreID, v.datastorePlacementKnown = *id, true
	}
}

func readPlacementReport(annotations map[string]string) (PlacementReport, error) {
	var report PlacementReport
	if recorded := annotations[annotationPlacementSummary]; recorded != "" {
		if err := json.Unmarshal([]byte(recorded), &report); err != nil {
			return PlacementReport{}, fmt.Errorf("failed to read placement summary: %w", err)
		}
	}
	return report, nil
}

func attachmentPlacementMatches(admitted map[string]string, pv *corev1.PersistentVolume) bool {
	placementKeys := []string{annotationBackend, annotationDatastoreID, annotationDatastoreName, annotationSelectionPolicy}
	if !samePublishAnnotations(admitted, pv.Annotations, placementKeys...) {
		return false
	}
	before, beforeErr := readPlacementReport(admitted)
	after, afterErr := readPlacementReport(pv.Annotations)
	if beforeErr != nil || afterErr != nil || before.LastAttachedNode != after.LastAttachedNode ||
		before.RestartOptimization != after.RestartOptimization || before.DetachGraceSeconds != after.DetachGraceSeconds {
		return false
	}

	beforeSummary, afterSummary := placementIdentityAnnotations(before), placementIdentityAnnotations(after)
	for _, key := range placementKeys {
		verified := pv.Spec.CSI.VolumeAttributes[key]
		if !verifiedPlacementChange(admitted[key], pv.Annotations[key], verified) ||
			!verifiedPlacementChange(beforeSummary[key], afterSummary[key], verified) {
			return false
		}
	}
	return true
}

func verifiedPlacementChange(before, current, verified string) bool {
	return before == current || (current != "" && current == verified)
}

func placementAnnotations(report PlacementReport, pv *corev1.PersistentVolume) (map[string]string, error) {
	merged, err := readPlacementReport(pv.Annotations)
	if err != nil {
		return nil, err
	}
	if merged.DatastoreID == nil || *merged.DatastoreID == 0 {
		merged.DatastoreID, _ = pvPlacementDatastoreID(pv)
	}
	update, err := json.Marshal(report)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal placement update: %w", err)
	}
	if err := json.Unmarshal(update, &merged); err != nil {
		return nil, fmt.Errorf("failed to merge placement summary: %w", err)
	}
	summary, err := json.Marshal(merged)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal placement summary: %w", err)
	}
	annotations := placementIdentityAnnotations(report)
	annotations[annotationPlacementSummary] = string(summary)
	if strings.TrimSpace(report.LastAttachedNode) != "" {
		annotations[annotationLastAttachedNode] = strings.TrimSpace(report.LastAttachedNode)
	}
	if strings.TrimSpace(report.RestartOptimization) != "" {
		annotations[annotationRestartOpt] = strings.TrimSpace(report.RestartOptimization)
	}
	if report.DetachGraceSeconds > 0 {
		annotations[annotationDetachGrace] = strconv.Itoa(report.DetachGraceSeconds)
	}

	return annotations, nil
}

func placementIdentityAnnotations(report PlacementReport) map[string]string {
	annotations := make(map[string]string)
	if report.Backend != "" {
		annotations[annotationBackend] = report.Backend
	}
	if report.DatastoreID != nil {
		annotations[annotationDatastoreID] = strconv.Itoa(*report.DatastoreID)
	}
	if report.DatastoreName != "" {
		annotations[annotationDatastoreName] = report.DatastoreName
	}
	if report.SelectionPolicy != "" {
		annotations[annotationSelectionPolicy] = report.SelectionPolicy
	}
	return annotations
}

func buildPVAnnotationPatch(report PlacementReport, observed *corev1.PersistentVolume) ([]byte, error) {
	annotations, err := placementAnnotations(report, observed)
	if err != nil {
		return nil, err
	}
	return json.Marshal(map[string]any{"metadata": map[string]any{
		"annotations": annotations, "uid": observed.UID, "resourceVersion": observed.ResourceVersion,
	}})
}

func namespaceFromServiceAccount() string {
	path := strings.TrimSpace(serviceAccountNamespacePath)
	if path == "" {
		return "default"
	}
	data, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return "default"
	}
	if value := strings.TrimSpace(string(data)); value != "" {
		return value
	}
	return "default"
}

func cloneStringMap(values map[string]string) map[string]string {
	if len(values) == 0 {
		return map[string]string{}
	}
	cloned := make(map[string]string, len(values))
	for key, value := range values {
		cloned[key] = value
	}
	return cloned
}
