package v1alpha1

import (
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	DatastoreValidationModeDisabled = "Disabled"
	DatastoreValidationModeManual   = "Manual"

	ValidationDatastoreKind            = "OpenNebulaDatastore"
	ValidationBenchmarkKind            = "OpenNebulaDatastoreBenchmarkRun"
	BenchmarkClaimNamePrefix           = "one-ds-bench-pvc-"
	ValidationClaimNamePrefix          = "one-ds-validate-pvc-"
	ValidationClaimRequestAnnotation   = "storage-provider.opennebula.sparkaiur.io/validation-request"
	ValidationClaimDatastoreAnnotation = "storage-provider.opennebula.sparkaiur.io/validation-datastore-id"

	DatastorePhaseEnabled     = "Enabled"
	DatastorePhaseAvailable   = "Available"
	DatastorePhaseDisabled    = "Disabled"
	DatastorePhaseUnavailable = "Unavailable"

	DatastoreHealthHealthy            = "Healthy"
	DatastoreHealthBackendMismatch    = "BackendMismatch"
	DatastoreHealthNotFound           = "NotFound"
	DatastoreHealthLookupFailed       = "LookupFailed"
	DatastoreHealthPrerequisiteFailed = "PrerequisiteFailed"
	DatastoreHealthInvalid            = "Invalid"

	NodePhaseReady    = "Ready"
	NodePhaseDegraded = "Degraded"
	NodePhaseDisabled = "Disabled"
	NodePhaseNotFound = "NotFound"

	NodeSystemDatastoreConflictLabel = "topology.opennebula.sparkaiur.io/system-ds-conflict"

	ValidationPhaseIdle      = "Idle"
	ValidationPhaseRunning   = "Running"
	ValidationPhaseSucceeded = "Succeeded"
	ValidationPhaseFailed    = "Failed"

	BenchmarkMissingJobHoldMessage   = "benchmark held: previously started Job is missing"
	BenchmarkHeldDisplay             = "Held"
	BenchmarkCleanupPendingSeparator = "\nCleanup pending: "
)

type ObjectRefSummary struct {
	Namespace string `json:"namespace,omitempty"`
	Name      string `json:"name,omitempty"`
	UID       string `json:"uid,omitempty"`
}

type ValidationJobTemplate struct {
	Image                   string                              `json:"image,omitempty"`
	ImagePullPolicy         corev1.PullPolicy                   `json:"imagePullPolicy,omitempty"`
	StorageClassName        string                              `json:"storageClassName,omitempty"`
	Size                    string                              `json:"size,omitempty"`
	AccessModes             []corev1.PersistentVolumeAccessMode `json:"accessModes,omitempty"`
	FioArgs                 []string                            `json:"fioArgs,omitempty"`
	NodeSelector            map[string]string                   `json:"nodeSelector,omitempty"`
	Tolerations             []corev1.Toleration                 `json:"tolerations,omitempty"`
	Resources               corev1.ResourceRequirements         `json:"resources,omitempty"`
	ActiveDeadlineSeconds   *int64                              `json:"activeDeadlineSeconds,omitempty"`
	TTLSecondsAfterFinished *int32                              `json:"ttlSecondsAfterFinished,omitempty"`
}

type OpenNebulaDatastoreValidationSpec struct {
	Mode        string                `json:"mode,omitempty"`
	JobTemplate ValidationJobTemplate `json:"jobTemplate,omitempty"`
	RunNonce    string                `json:"runNonce,omitempty"`
}

type OpenNebulaDatastoreDiscoverySpec struct {
	OpenNebulaDatastoreID *int   `json:"opennebulaDatastoreID,omitempty"`
	ExpectedBackend       string `json:"expectedBackend,omitempty"`
	Allowed               bool   `json:"allowed,omitempty"`
}

type OpenNebulaDatastoreSpec struct {
	DisplayName        string                            `json:"displayName,omitempty"`
	Enabled            bool                              `json:"enabled,omitempty"`
	MaintenanceMode    bool                              `json:"maintenanceMode,omitempty"`
	MaintenanceMessage string                            `json:"maintenanceMessage,omitempty"`
	Validation         OpenNebulaDatastoreValidationSpec `json:"validation,omitempty"`
	Discovery          OpenNebulaDatastoreDiscoverySpec  `json:"discovery"`
	Notes              string                            `json:"notes,omitempty"`
}

type OpenNebulaDatastoreOpenNebulaStatus struct {
	ID                         *int   `json:"id,omitempty"`
	Name                       string `json:"name,omitempty"`
	State                      string `json:"state,omitempty"`
	DSMad                      string `json:"dsMad,omitempty"`
	TMMad                      string `json:"tmMad,omitempty"`
	Type                       string `json:"type,omitempty"`
	ClusterIDs                 []int  `json:"clusterIDs,omitempty"`
	CompatibleSystemDatastores []int  `json:"compatibleSystemDatastores,omitempty"`
}

type OpenNebulaDatastoreCapacityStatus struct {
	TotalBytes         int64 `json:"totalBytes,omitempty"`
	FreeBytes          int64 `json:"freeBytes,omitempty"`
	UsedBytesApprox    int64 `json:"usedBytesApprox,omitempty"`
	ProvisionedPVBytes int64 `json:"provisionedPVBytes,omitempty"`
	RequestedPVCBytes  int64 `json:"requestedPVCBytes,omitempty"`
}

type OpenNebulaDatastoreUsageStatus struct {
	PersistentVolumeCount int32              `json:"persistentVolumeCount,omitempty"`
	BoundPVCCount         int32              `json:"boundPVCCount,omitempty"`
	AttachedVolumeCount   int32              `json:"attachedVolumeCount,omitempty"`
	StorageClasses        []string           `json:"storageClasses,omitempty"`
	BoundClaims           []ObjectRefSummary `json:"boundClaims,omitempty"`
}

type StorageClassDetail struct {
	Name                 string   `json:"name,omitempty"`
	VolumeBindingMode    string   `json:"volumeBindingMode,omitempty"`
	AllowVolumeExpansion bool     `json:"allowVolumeExpansion,omitempty"`
	BackendCompatible    bool     `json:"backendCompatible,omitempty"`
	Warnings             []string `json:"warnings,omitempty"`
}

type ValidationResult struct {
	ReadIops         *int64 `json:"readIops,omitempty"`
	WriteIops        *int64 `json:"writeIops,omitempty"`
	ReadBwBytes      *int64 `json:"readBwBytes,omitempty"`
	WriteBwBytes     *int64 `json:"writeBwBytes,omitempty"`
	LatencyP50Micros *int64 `json:"latencyP50Micros,omitempty"`
	LatencyP99Micros *int64 `json:"latencyP99Micros,omitempty"`
}

type BenchmarkThresholds struct {
	MinReadIops         *int64 `json:"minReadIops,omitempty"`
	MinWriteIops        *int64 `json:"minWriteIops,omitempty"`
	MinReadBwBytes      *int64 `json:"minReadBwBytes,omitempty"`
	MinWriteBwBytes     *int64 `json:"minWriteBwBytes,omitempty"`
	MaxLatencyP99Micros *int64 `json:"maxLatencyP99Micros,omitempty"`
}

type OpenNebulaDatastoreValidationStatus struct {
	LastRunTime       *metav1.Time     `json:"lastRunTime,omitempty"`
	LastCompletedTime *metav1.Time     `json:"lastCompletedTime,omitempty"`
	LastRunNonce      string           `json:"lastRunNonce,omitempty"`
	Phase             string           `json:"phase,omitempty"`
	JobName           string           `json:"jobName,omitempty"`
	Message           string           `json:"message,omitempty"`
	Result            ValidationResult `json:"result,omitempty"`
}

type OpenNebulaDatastoreStatus struct {
	ObservedGeneration       int64                               `json:"observedGeneration,omitempty"`
	Phase                    string                              `json:"phase,omitempty"`
	Health                   string                              `json:"health,omitempty"`
	ID                       *int                                `json:"id,omitempty"`
	Name                     string                              `json:"name,omitempty"`
	Type                     string                              `json:"type,omitempty"`
	Backend                  string                              `json:"backend,omitempty"`
	CapacityDisplay          string                              `json:"capacityDisplay,omitempty"`
	StorageClassesDisplay    string                              `json:"storageClassesDisplay,omitempty"`
	MetricsDisplay           string                              `json:"metricsDisplay,omitempty"`
	ReferencedByStorageClass bool                                `json:"referencedByStorageClass,omitempty"`
	ReferenceCount           int32                               `json:"referenceCount,omitempty"`
	ValidationEligible       bool                                `json:"validationEligible,omitempty"`
	ValidationLastOutcome    string                              `json:"validationLastOutcome,omitempty"`
	LastValidationAge        string                              `json:"lastValidationAge,omitempty"`
	LastValidationPhase      string                              `json:"lastValidationPhase,omitempty"`
	LastValidationSummary    string                              `json:"lastValidationSummary,omitempty"`
	OpenNebula               OpenNebulaDatastoreOpenNebulaStatus `json:"opennebula,omitempty"`
	Capacity                 OpenNebulaDatastoreCapacityStatus   `json:"capacity,omitempty"`
	Usage                    OpenNebulaDatastoreUsageStatus      `json:"usage,omitempty"`
	StorageClassDetails      []StorageClassDetail                `json:"storageClassDetails,omitempty"`
	Validation               OpenNebulaDatastoreValidationStatus `json:"validation,omitempty"`
	Conditions               []metav1.Condition                  `json:"conditions,omitempty"`
}

type OpenNebulaDatastoreBenchmarkRunSpec struct {
	DatastoreID             *int                                `json:"datastoreID,omitempty"`
	StorageClassName        string                              `json:"storageClassName,omitempty"`
	Profile                 string                              `json:"profile,omitempty"`
	Size                    string                              `json:"size,omitempty"`
	AccessModes             []corev1.PersistentVolumeAccessMode `json:"accessModes,omitempty"`
	FioArgs                 []string                            `json:"fioArgs,omitempty"`
	Thresholds              BenchmarkThresholds                 `json:"thresholds,omitempty"`
	Image                   string                              `json:"image,omitempty"`
	ImagePullPolicy         corev1.PullPolicy                   `json:"imagePullPolicy,omitempty"`
	NodeSelector            map[string]string                   `json:"nodeSelector,omitempty"`
	Tolerations             []corev1.Toleration                 `json:"tolerations,omitempty"`
	Resources               corev1.ResourceRequirements         `json:"resources,omitempty"`
	ActiveDeadlineSeconds   *int64                              `json:"activeDeadlineSeconds,omitempty"`
	TTLSecondsAfterFinished *int32                              `json:"ttlSecondsAfterFinished,omitempty"`
	Notes                   string                              `json:"notes,omitempty"`
}

type OpenNebulaDatastoreBenchmarkRunStatus struct {
	ObservedGeneration    int64            `json:"observedGeneration,omitempty"`
	Phase                 string           `json:"phase,omitempty"`
	DatastoreID           *int             `json:"datastoreID,omitempty"`
	DatastoreName         string           `json:"datastoreName,omitempty"`
	SelectedDatastoreID   *int             `json:"selectedDatastoreID,omitempty"`
	SelectedDatastoreName string           `json:"selectedDatastoreName,omitempty"`
	Backend               string           `json:"backend,omitempty"`
	JobName               string           `json:"jobName,omitempty"`
	PVCName               string           `json:"pvcName,omitempty"`
	StartedAt             *metav1.Time     `json:"startedAt,omitempty"`
	CompletedAt           *metav1.Time     `json:"completedAt,omitempty"`
	Summary               string           `json:"summary,omitempty"`
	Message               string           `json:"message,omitempty"`
	FailureLog            string           `json:"failureLog,omitempty"`
	Result                ValidationResult `json:"result,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=onedsbench
type OpenNebulaDatastoreBenchmarkRun struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   OpenNebulaDatastoreBenchmarkRunSpec   `json:"spec,omitempty"`
	Status OpenNebulaDatastoreBenchmarkRunStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type OpenNebulaDatastoreBenchmarkRunList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []OpenNebulaDatastoreBenchmarkRun `json:"items"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=oneds
type OpenNebulaDatastore struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   OpenNebulaDatastoreSpec   `json:"spec,omitempty"`
	Status OpenNebulaDatastoreStatus `json:"status,omitempty"`
}

func (in *OpenNebulaDatastore) ProvisioningEnabled() bool {
	return in.DeletionTimestamp.IsZero() && in.Spec.Enabled && !in.Spec.MaintenanceMode
}

// +kubebuilder:object:root=true
type OpenNebulaDatastoreList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []OpenNebulaDatastore `json:"items"`
}

type OpenNebulaNodeSpec struct {
	OpenNebulaVMName string `json:"opennebulaVMName,omitempty"`
	ClusterName      string `json:"clusterName,omitempty"`
	Enabled          bool   `json:"enabled,omitempty"`
}

type NodeConditionSummary struct {
	Type               string      `json:"type,omitempty"`
	Status             string      `json:"status,omitempty"`
	Reason             string      `json:"reason,omitempty"`
	Message            string      `json:"message,omitempty"`
	LastTransitionTime metav1.Time `json:"lastTransitionTime,omitempty"`
}

type AttachedDiskSummary struct {
	VolumeHandle     string `json:"volumeHandle,omitempty"`
	PersistentDiskID int    `json:"persistentDiskID,omitempty"`
	DeviceName       string `json:"deviceName,omitempty"`
	ClaimNamespace   string `json:"claimNamespace,omitempty"`
	ClaimName        string `json:"claimName,omitempty"`
}

type OpenNebulaNodeKubernetesStatus struct {
	Name       string                 `json:"name,omitempty"`
	UID        string                 `json:"uid,omitempty"`
	ProviderID string                 `json:"providerID,omitempty"`
	Labels     map[string]string      `json:"labels,omitempty"`
	Taints     []corev1.Taint         `json:"taints,omitempty"`
	Conditions []NodeConditionSummary `json:"conditions,omitempty"`
	Addresses  []corev1.NodeAddress   `json:"addresses,omitempty"`
}

type OpenNebulaNodeOpenNebulaStatus struct {
	VMID                int    `json:"vmID,omitempty"`
	VMName              string `json:"vmName,omitempty"`
	State               string `json:"state,omitempty"`
	LCMState            string `json:"lcmState,omitempty"`
	HostID              int    `json:"hostID,omitempty"`
	HostName            string `json:"hostName,omitempty"`
	ClusterID           int    `json:"clusterID,omitempty"`
	SystemDatastoreID   *int   `json:"systemDatastoreID,omitempty"`
	SystemDatastoreName string `json:"systemDatastoreName,omitempty"`
	Machine             string `json:"machine,omitempty"`
	SDDiskBus           string `json:"sdDiskBus,omitempty"`
	VirtioSCSIQueues    string `json:"virtioSCSIQueues,omitempty"`
	VirtioSCSIReady     *bool  `json:"virtioSCSIReady,omitempty"`
}

type OpenNebulaNodeStorageStatus struct {
	TopologySystemDatastore string                `json:"topologySystemDatastore,omitempty"`
	AttachedVolumeCount     int32                 `json:"attachedVolumeCount,omitempty"`
	AttachedVolumeIDs       []string              `json:"attachedVolumeIDs,omitempty"`
	AttachedPersistentDisks []AttachedDiskSummary `json:"attachedPersistentDisks,omitempty"`
}

type OpenNebulaNodeHotplugStatus struct {
	Ready                 bool                                 `json:"ready,omitempty"`
	InCooldown            bool                                 `json:"inCooldown,omitempty"`
	CooldownExpiresAt     *metav1.Time                         `json:"cooldownExpiresAt,omitempty"`
	LastCooldownOperation string                               `json:"lastCooldownOperation,omitempty"`
	LastCooldownVolume    string                               `json:"lastCooldownVolume,omitempty"`
	LastObservedAttached  *bool                                `json:"lastObservedAttached,omitempty"`
	LastObservedReady     *bool                                `json:"lastObservedReady,omitempty"`
	FailureCount          int                                  `json:"failureCount,omitempty"`
	Reason                string                               `json:"reason,omitempty"`
	PauseUntilReady       bool                                 `json:"pauseUntilReady,omitempty"`
	KubernetesReady       *bool                                `json:"kubernetesReady,omitempty"`
	OpenNebulaReady       *bool                                `json:"openNebulaReady,omitempty"`
	Unschedulable         *bool                                `json:"unschedulable,omitempty"`
	Diagnosis             OpenNebulaNodeHotplugDiagnosisStatus `json:"diagnosis,omitempty"`
}

type OpenNebulaNodeHotplugDiagnosisStatus struct {
	Classification    string       `json:"classification,omitempty"`
	Operation         string       `json:"operation,omitempty"`
	VolumeHandle      string       `json:"volumeHandle,omitempty"`
	PersistentDiskID  int          `json:"persistentDiskID,omitempty"`
	VMDiskID          int          `json:"vmDiskID,omitempty"`
	DiskTarget        string       `json:"diskTarget,omitempty"`
	DiskAttachFlag    string       `json:"diskAttachFlag,omitempty"`
	FirstObservedAt   *metav1.Time `json:"firstObservedAt,omitempty"`
	LastObservedAt    *metav1.Time `json:"lastObservedAt,omitempty"`
	LastChangedAt     *metav1.Time `json:"lastChangedAt,omitempty"`
	AgeSeconds        int64        `json:"ageSeconds,omitempty"`
	StuckAfterSeconds int64        `json:"stuckAfterSeconds,omitempty"`
	Reason            string       `json:"reason,omitempty"`
	Message           string       `json:"message,omitempty"`
	RecommendedAction string       `json:"recommendedAction,omitempty"`
}

type OpenNebulaNodeStatus struct {
	ObservedGeneration           int64                          `json:"observedGeneration,omitempty"`
	Phase                        string                         `json:"phase,omitempty"`
	DisplayState                 string                         `json:"displayState,omitempty"`
	ActiveHotplugPressure        int32                          `json:"activeHotplugPressure,omitempty"`
	SystemDatastoreDisplay       string                         `json:"systemDatastoreDisplay,omitempty"`
	AttachedVolumeHandlesDisplay string                         `json:"attachedVolumeHandlesDisplay,omitempty"`
	Kubernetes                   OpenNebulaNodeKubernetesStatus `json:"kubernetes,omitempty"`
	OpenNebula                   OpenNebulaNodeOpenNebulaStatus `json:"opennebula,omitempty"`
	Storage                      OpenNebulaNodeStorageStatus    `json:"storage,omitempty"`
	Hotplug                      OpenNebulaNodeHotplugStatus    `json:"hotplug,omitempty"`
	Conditions                   []metav1.Condition             `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=onenode
type OpenNebulaNode struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   OpenNebulaNodeSpec   `json:"spec,omitempty"`
	Status OpenNebulaNodeStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type OpenNebulaNodeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []OpenNebulaNode `json:"items"`
}

func BenchmarkResourceName(prefix string, run OpenNebulaDatastoreBenchmarkRun) string {
	if run.Spec.DatastoreID == nil || *run.Spec.DatastoreID < 0 {
		return ""
	}
	return ValidationResourceName(prefix, run.Name, fmt.Sprintf("%d-gen-%d", *run.Spec.DatastoreID, run.Generation))
}

func ValidationResourceName(prefix, name, nonce string) string {
	hash := sha1.Sum([]byte(name + ":" + nonce))
	suffix := hex.EncodeToString(hash[:])[:8]
	return ValidationResourcePrefix(prefix, name) + suffix
}

func ValidationResourcePrefix(prefix, name string) string {
	trimmed := name
	if len(trimmed) > 40 {
		trimmed = trimmed[:40]
	}
	trimmed = strings.Trim(trimmed, "-")
	return prefix + trimmed + "-"
}

type ValidationRequestIdentity struct {
	Kind, Name string
	UID        types.UID
	Version    string
}

func (r ValidationRequestIdentity) String() string {
	return r.Kind + "/" + r.Name + "/" + string(r.UID) + "/" + r.Version
}

func ParseValidationRequestIdentity(value string) (ValidationRequestIdentity, bool) {
	parts := strings.SplitN(value, "/", 4)
	if len(parts) != 4 || (parts[0] != ValidationDatastoreKind && parts[0] != ValidationBenchmarkKind) ||
		len(validation.IsDNS1123Subdomain(parts[1])) != 0 || parts[2] == "" || strings.TrimSpace(parts[3]) == "" {
		return ValidationRequestIdentity{}, false
	}
	return ValidationRequestIdentity{Kind: parts[0], Name: parts[1], UID: types.UID(parts[2]), Version: parts[3]}, true
}

func IsValidationClaimName(name string) bool {
	for _, prefix := range []string{BenchmarkClaimNamePrefix, ValidationClaimNamePrefix} {
		tail, matches := strings.CutPrefix(name, prefix)
		if !matches {
			continue
		}
		separator := strings.LastIndexByte(tail, '-')
		if separator < 1 || separator > 40 || len(tail)-separator != 9 ||
			len(validation.IsDNS1123Subdomain(tail[:separator])) != 0 {
			return false
		}
		suffix := tail[separator+1:]
		_, err := hex.DecodeString(suffix)
		return err == nil && suffix == strings.ToLower(suffix)
	}
	return false
}

func DefaultValidationPVCAccessModes(backend string) []corev1.PersistentVolumeAccessMode {
	if strings.EqualFold(strings.TrimSpace(backend), "cephfs") {
		return []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}
	}
	return []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
}

func NormalizeValidationPVCAccessModes(modes []corev1.PersistentVolumeAccessMode, backend string) ([]corev1.PersistentVolumeAccessMode, error) {
	if len(modes) == 0 {
		return append([]corev1.PersistentVolumeAccessMode(nil), DefaultValidationPVCAccessModes(backend)...), nil
	}

	allowed := map[corev1.PersistentVolumeAccessMode]struct{}{
		corev1.ReadWriteOnce: {},
		corev1.ReadOnlyMany:  {},
		corev1.ReadWriteMany: {},
	}
	normalized := make([]corev1.PersistentVolumeAccessMode, 0, len(modes))
	seen := make(map[corev1.PersistentVolumeAccessMode]struct{}, len(modes))
	for _, mode := range modes {
		trimmed := corev1.PersistentVolumeAccessMode(strings.TrimSpace(string(mode)))
		if _, ok := allowed[trimmed]; !ok {
			return nil, fmt.Errorf("unsupported PVC access mode %q; allowed values are ReadWriteOnce, ReadOnlyMany, ReadWriteMany", mode)
		}
		if _, ok := seen[trimmed]; ok {
			continue
		}
		seen[trimmed] = struct{}{}
		normalized = append(normalized, trimmed)
	}
	return normalized, nil
}

func ManualValidationClaimRequirements(ds *OpenNebulaDatastore) (resource.Quantity, []corev1.PersistentVolumeAccessMode, error) {
	template := ds.Spec.Validation.JobTemplate
	size := strings.TrimSpace(template.Size)
	if size == "" {
		size = "4Gi"
	}
	quantity, err := resource.ParseQuantity(size)
	if err != nil || quantity.Sign() <= 0 {
		return resource.Quantity{}, nil, fmt.Errorf("invalid manual validation PVC size %q", size)
	}
	backend := strings.TrimSpace(ds.Status.Backend)
	if backend == "" {
		backend = ds.Spec.Discovery.ExpectedBackend
	}
	modes, err := NormalizeValidationPVCAccessModes(template.AccessModes, backend)
	return quantity, modes, err
}

func DefaultBenchmarkClaimTemplate(spec *OpenNebulaDatastoreBenchmarkRunSpec, backend string) {
	profile := strings.ToLower(strings.TrimSpace(spec.Profile))
	if strings.TrimSpace(spec.Size) == "" {
		switch profile {
		case "latency", "metadata", "rwx-contention":
			spec.Size = "4Gi"
		case "throughput":
			spec.Size = "8Gi"
		default:
			spec.Size = "1Gi"
		}
	}
	if len(spec.AccessModes) == 0 {
		if profile == "rwx-contention" {
			spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}
		} else {
			spec.AccessModes = DefaultValidationPVCAccessModes(backend)
		}
	}
}

func BenchmarkClaimRequirements(spec OpenNebulaDatastoreBenchmarkRunSpec, backend string) (resource.Quantity, []corev1.PersistentVolumeAccessMode, error) {
	DefaultBenchmarkClaimTemplate(&spec, backend)
	size, err := resource.ParseQuantity(strings.TrimSpace(spec.Size))
	if err != nil || size.Sign() <= 0 {
		return resource.Quantity{}, nil, fmt.Errorf("invalid benchmark PVC size %q", spec.Size)
	}
	modes, err := NormalizeValidationPVCAccessModes(spec.AccessModes, backend)
	return size, modes, err
}

func CheckBenchmarkClaimTemplate(run *OpenNebulaDatastoreBenchmarkRun, backend string, claim *corev1.PersistentVolumeClaim) error {
	class := run.Spec.StorageClassName
	if claim.Spec.StorageClassName == nil || *claim.Spec.StorageClassName == "" ||
		(strings.TrimSpace(class) != "" && *claim.Spec.StorageClassName != class) {
		return fmt.Errorf("PVC %s/%s StorageClass differs from the current benchmark template", claim.Namespace, claim.Name)
	}
	size, modes, err := BenchmarkClaimRequirements(run.Spec, backend)
	if err != nil {
		return err
	}
	return checkValidationClaimRequirements(claim, size, modes, "benchmark")
}

func CheckManualValidationClaimTemplate(ds *OpenNebulaDatastore, claim *corev1.PersistentVolumeClaim) error {
	class := ds.Spec.Validation.JobTemplate.StorageClassName
	if strings.TrimSpace(class) == "" {
		return fmt.Errorf("manual validation request has no StorageClass")
	}
	if claim.Spec.StorageClassName == nil || *claim.Spec.StorageClassName != class {
		return fmt.Errorf("PVC %s/%s StorageClass differs from the current manual validation template", claim.Namespace, claim.Name)
	}
	size, modes, err := ManualValidationClaimRequirements(ds)
	if err != nil {
		return err
	}
	return checkValidationClaimRequirements(claim, size, modes, "manual validation")
}

func checkValidationClaimRequirements(claim *corev1.PersistentVolumeClaim, size resource.Quantity, modes []corev1.PersistentVolumeAccessMode, template string) error {
	if claim.Spec.Resources.Requests.Storage().Cmp(size) != 0 {
		return fmt.Errorf("PVC %s/%s storage request differs from the current %s template", claim.Namespace, claim.Name, template)
	}
	actual, err := NormalizeValidationPVCAccessModes(claim.Spec.AccessModes, "")
	if err != nil {
		return err
	}
	slices.Sort(actual)
	slices.Sort(modes)
	if len(claim.Spec.AccessModes) == 0 || !slices.Equal(actual, modes) {
		return fmt.Errorf("PVC %s/%s access modes differ from the current %s template", claim.Namespace, claim.Name, template)
	}
	return nil
}
