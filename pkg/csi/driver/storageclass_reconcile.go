package driver

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/validate/content"
	apivalidation "k8s.io/apimachinery/pkg/api/validation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

const (
	storageClassReconcileDataKey = "storageclasses.json"

	storageClassAnnotationChartManaged     = "storage-provider.opennebula.sparkaiur.io/chart-managed"
	storageClassAnnotationReleaseName      = "storage-provider.opennebula.sparkaiur.io/release-name"
	storageClassAnnotationReleaseNamespace = "storage-provider.opennebula.sparkaiur.io/release-namespace"
	storageClassAnnotationSpecHash         = "storage-provider.opennebula.sparkaiur.io/spec-hash"
	storageClassAnnotationAppliedSpecHash  = "storage-provider.opennebula.sparkaiur.io/applied-spec-hash"

	storageClassHelmReleaseNameAnnotation      = "meta.helm.sh/release-name"
	storageClassHelmReleaseNamespaceAnnotation = "meta.helm.sh/release-namespace"
	storageClassManagedByLabel                 = "app.kubernetes.io/managed-by"
	storageClassForeignOwnershipReason         = "foreign or partial ownership"

	storageClassManualMutationPolicyFail = "fail"
	storageClassManualMutationPolicySkip = "skip"
)

type StorageClassReconcileOptions struct {
	Namespace            string
	ConfigMapName        string
	ManualMutationPolicy string
	AdoptUnannotated     bool
	DeferMissingToHelm   bool
}

type storageClassCreateMissingFlag struct {
	deferToHelm *bool
}

func (f storageClassCreateMissingFlag) String() string {
	return strconv.FormatBool(f.deferToHelm != nil && !*f.deferToHelm)
}

func (f storageClassCreateMissingFlag) Set(value string) error {
	createMissing, err := strconv.ParseBool(value)
	if err != nil {
		return err
	}
	*f.deferToHelm = !createMissing
	return nil
}

func (storageClassCreateMissingFlag) IsBoolFlag() bool {
	return true
}

func BindStorageClassReconcileCLI(flags *flag.FlagSet) (*string, *StorageClassReconcileOptions) {
	mode := flags.String("mode", "driver", "Execution mode: driver, preflight, inventory-controller, inventory-validate, support-bundle, volume-health, local-disk-sessions, local-disk-reprobe, hotplug-diagnose, or storageclass-reconcile")
	opts := &StorageClassReconcileOptions{}
	flags.StringVar(&opts.Namespace, "storageclass-reconcile-namespace", "", "Namespace containing the storageclass-reconcile ConfigMap")
	flags.StringVar(&opts.ConfigMapName, "storageclass-reconcile-configmap", "", "ConfigMap containing desired chart-managed StorageClass fingerprints")
	flags.StringVar(&opts.ManualMutationPolicy, "storageclass-reconcile-manual-policy", storageClassManualMutationPolicyFail, "Manual StorageClass mutation policy for storageclass-reconcile mode: fail or skip")
	flags.BoolVar(&opts.AdoptUnannotated, "storageclass-reconcile-adopt-unannotated", true, "Adopt unannotated StorageClasses only when their live spec already matches the desired chart spec")
	flags.Var(storageClassCreateMissingFlag{deferToHelm: &opts.DeferMissingToHelm}, "storageclass-reconcile-create-missing", "Create desired StorageClasses that do not exist; the Helm pre-upgrade hook sets false so Helm creates them")
	return mode, opts
}

type StorageClassReconcileDesired struct {
	Name                 string                        `json:"name"`
	ReleaseName          string                        `json:"releaseName"`
	ReleaseNamespace     string                        `json:"releaseNamespace"`
	HelmReleaseNamespace string                        `json:"helmReleaseNamespace,omitempty"`
	SpecHash             string                        `json:"specHash,omitempty"`
	Annotations          map[string]string             `json:"annotations,omitempty"`
	Labels               map[string]string             `json:"labels,omitempty"`
	Provisioner          string                        `json:"provisioner"`
	ReclaimPolicy        string                        `json:"reclaimPolicy,omitempty"`
	AllowExpansion       bool                          `json:"allowVolumeExpansion"`
	AllowedTopologies    []corev1.TopologySelectorTerm `json:"allowedTopologies,omitempty"`
	MountOptions         []string                      `json:"mountOptions,omitempty"`
	VolumeBindingMode    string                        `json:"volumeBindingMode,omitempty"`
	Parameters           map[string]string             `json:"parameters,omitempty"`
}

type storageClassSpecFingerprint struct {
	Provisioner       string                        `json:"provisioner"`
	ReclaimPolicy     string                        `json:"reclaimPolicy,omitempty"`
	AllowExpansion    bool                          `json:"allowVolumeExpansion"`
	AllowedTopologies []corev1.TopologySelectorTerm `json:"allowedTopologies,omitempty"`
	MountOptions      []string                      `json:"mountOptions,omitempty"`
	VolumeBindingMode string                        `json:"volumeBindingMode,omitempty"`
	Parameters        map[string]string             `json:"parameters,omitempty"`
}

type storageClassReconcileResult struct {
	Name   string `json:"name"`
	Action string `json:"action"`
	Reason string `json:"reason,omitempty"`
}

func RunStorageClassReconcileCommand(ctx context.Context, pluginConfig config.CSIPluginConfig, opts StorageClassReconcileOptions, w io.Writer) error {
	restConfig, err := rest.InClusterConfig()
	if err != nil {
		return err
	}
	config.ApplyKubeAPIClientRateLimit(restConfig, pluginConfig)
	client, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return err
	}
	return RunStorageClassReconcile(ctx, client, opts, w)
}

func RunStorageClassReconcile(ctx context.Context, client kubernetes.Interface, opts StorageClassReconcileOptions, w io.Writer) error {
	if client == nil {
		return fmt.Errorf("kubernetes client is required")
	}
	opts.Namespace = strings.TrimSpace(opts.Namespace)
	opts.ConfigMapName = strings.TrimSpace(opts.ConfigMapName)
	if opts.Namespace == "" {
		opts.Namespace = namespaceFromServiceAccount()
	}
	if opts.ConfigMapName == "" {
		return fmt.Errorf("storageclass reconcile configmap name is required")
	}
	policy := normalizeStorageClassManualMutationPolicy(opts.ManualMutationPolicy)
	cm, err := client.CoreV1().ConfigMaps(opts.Namespace).Get(ctx, opts.ConfigMapName, metav1.GetOptions{})
	if err != nil {
		return err
	}
	desired, err := decodeStorageClassReconcileDesired(cm.Data[storageClassReconcileDataKey])
	if err != nil {
		return err
	}
	replacements := make(map[string]*storagev1.StorageClass, len(desired))
	for _, item := range desired {
		replacement, reason := desiredStorageClassObject(item, item.SpecHash)
		if reason != "" {
			result, err := blockStorageClassOwnership(storageClassReconcileResult{Name: item.Name}, item, storageClassManualMutationPolicyFail, reason)
			writeStorageClassReconcileResults(w, []storageClassReconcileResult{result})
			return err
		}
		if err := validateStorageClassReplacement(replacement); err != nil {
			return fmt.Errorf("invalid desired storageclass %q: %w", replacement.Name, err)
		}
		if _, duplicate := replacements[replacement.Name]; duplicate {
			return fmt.Errorf("duplicate desired storageclass %q", replacement.Name)
		}
		replacements[replacement.Name] = replacement
	}
	results := make([]storageClassReconcileResult, 0, len(desired))
	for _, item := range desired {
		result, err := reconcileOneStorageClass(ctx, client, item, replacements[item.Name], policy, opts.AdoptUnannotated, opts.DeferMissingToHelm)
		if result.Name != "" {
			results = append(results, result)
		}
		if err != nil {
			writeStorageClassReconcileResults(w, results)
			return err
		}
	}
	writeStorageClassReconcileResults(w, results)
	return nil
}

func reconcileOneStorageClass(ctx context.Context, client kubernetes.Interface, desired StorageClassReconcileDesired, replacement *storagev1.StorageClass, policy string, adoptUnannotated, deferMissingToHelm bool) (storageClassReconcileResult, error) {
	desiredHash := desired.SpecHash
	result := storageClassReconcileResult{Name: desired.Name}
	live, err := client.StorageV1().StorageClasses().Get(ctx, desired.Name, metav1.GetOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return result, err
		}
		if deferMissingToHelm {
			result.Action = "deferred"
			result.Reason = "missing; Helm creates it after the hook"
			return result, nil
		}
		if _, createErr := client.StorageV1().StorageClasses().Create(ctx, replacement, metav1.CreateOptions{}); createErr != nil {
			return result, createErr
		}
		result.Action = "created"
		return result, nil
	}
	owned := storageClassOwnedByRelease(live, desired.ReleaseName, desired.ReleaseNamespace)
	ownershipBlock := storageClassHelmOwnershipBlockReason(live.ObjectMeta, desired)
	if !owned {
		if ownershipBlock == "" && storageClassHasCSIAnnotations(live) {
			ownershipBlock = storageClassForeignOwnershipReason
		}
		if ownershipBlock != "" {
			return blockStorageClassOwnership(result, desired, policy, ownershipBlock)
		}
	}
	liveHash := storageClassLiveSpecHash(live)
	if !owned && (!adoptUnannotated || liveHash != desiredHash) {
		result.Action = "blocked"
		result.Reason = "not chart-owned"
		if policy == storageClassManualMutationPolicySkip {
			return result, nil
		}
		return result, fmt.Errorf("storageclass %s is not chart-owned by release %s/%s", desired.Name, desired.ReleaseNamespace, desired.ReleaseName)
	}
	if owned {
		appliedHash := strings.TrimSpace(live.Annotations[storageClassAnnotationAppliedSpecHash])
		if appliedHash == "" {
			result.Action = "blocked"
			result.Reason = "missing applied spec hash"
			if policy == storageClassManualMutationPolicySkip {
				return result, nil
			}
			return result, fmt.Errorf("storageclass %s is chart-owned but missing %s", desired.Name, storageClassAnnotationAppliedSpecHash)
		}
		if liveHash != appliedHash {
			result.Action = "blocked"
			result.Reason = "manual mutation detected"
			if policy == storageClassManualMutationPolicySkip {
				return result, nil
			}
			return result, fmt.Errorf("storageclass %s was manually modified: live spec hash %s does not match applied chart hash %s", desired.Name, liveHash, appliedHash)
		}
		if desiredHash == appliedHash {
			result.Action = "unchanged"
			return result, nil
		}
		if ownershipBlock != "" {
			return blockStorageClassOwnership(result, desired, policy, ownershipBlock)
		}
	}
	if live.DeletionTimestamp != nil {
		result.Action = "blocked"
		result.Reason = "already terminating"
		return result, fmt.Errorf("storageclass %s is already terminating. Reconcile will not adopt, delete or recreate it", desired.Name)
	}
	if !owned {
		updated := live.DeepCopy()
		ensureStorageClassReconcileAnnotations(updated, desired, desiredHash)
		if _, err := client.StorageV1().StorageClasses().Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
			return result, err
		}
		result.Action = "adopted"
		result.Reason = "live spec matched desired chart spec"
		return result, nil
	}
	// Delete only the exact object whose ownership and applied hash were just
	// verified. Any concurrent replacement (new UID) or mutation (new
	// resourceVersion) makes the API reject the delete, and every delete error,
	// including NotFound, stops before recreation: the class we verified is no
	// longer the class we would replace.
	uid := live.UID
	resourceVersion := live.ResourceVersion
	if uid == "" || resourceVersion == "" {
		result.Action = "blocked"
		result.Reason = "live identity unavailable"
		return result, fmt.Errorf("storageclass %s has no uid/resourceVersion; refusing unconditional delete", desired.Name)
	}
	if storageClassHasHelmClaim(live.ObjectMeta) && !storageClassHasHelmClaim(replacement.ObjectMeta) {
		return blockStorageClassOwnership(result, desired, storageClassManualMutationPolicyFail, storageClassDropsHelmOwnershipReason)
	}
	deleteOptions := metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &resourceVersion}}
	if err := client.StorageV1().StorageClasses().Delete(ctx, desired.Name, deleteOptions); err != nil {
		result.Action = "blocked"
		switch {
		case apierrors.IsConflict(err):
			result.Reason = "changed after verification"
			return result, fmt.Errorf("storageclass %s changed after ownership verification (uid %s, resourceVersion %s); not recreating: %w", desired.Name, uid, resourceVersion, err)
		case apierrors.IsNotFound(err):
			result.Reason = "deleted concurrently"
			return result, fmt.Errorf("storageclass %s disappeared after ownership verification (uid %s); not recreating: %w", desired.Name, uid, err)
		default:
			result.Reason = "delete failed"
			return result, fmt.Errorf("storageclass %s delete was not confirmed (uid %s, resourceVersion %s); not recreating: %w", desired.Name, uid, resourceVersion, err)
		}
	}
	remaining, err := client.StorageV1().StorageClasses().Get(ctx, desired.Name, metav1.GetOptions{})
	if !apierrors.IsNotFound(err) {
		result.Action = "blocked"
		switch {
		case err != nil:
			result.Reason = "deletion unverified"
			return result, fmt.Errorf("storageclass %s removal could not be verified after delete: %w", desired.Name, err)
		case remaining.UID != uid:
			result.Reason = "replaced after delete"
			return result, fmt.Errorf("storageclass %s was replaced after delete (previous UID %s, current UID %s)", desired.Name, uid, remaining.UID)
		default:
			result.Reason = "deletion pending"
			return result, fmt.Errorf("storageclass %s still exists after delete (UID %s)", desired.Name, uid)
		}
	}
	if _, err := client.StorageV1().StorageClasses().Create(ctx, replacement, metav1.CreateOptions{}); err != nil {
		return result, err
	}
	result.Action = "recreated"
	result.Reason = "chart spec hash changed"
	return result, nil
}

func decodeStorageClassReconcileDesired(raw string) ([]StorageClassReconcileDesired, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	var desired []StorageClassReconcileDesired
	if err := json.Unmarshal([]byte(raw), &desired); err != nil {
		return nil, fmt.Errorf("failed to decode storageclass reconcile payload: %w", err)
	}
	for i := range desired {
		item := &desired[i]
		item.Name = strings.TrimSpace(item.Name)
		hash := storageClassDesiredSpecHash(*item)
		if item.SpecHash != "" && strings.TrimSpace(item.SpecHash) != hash {
			return nil, fmt.Errorf("storageclass %s specHash differs from the desired spec", item.Name)
		}
		item.SpecHash = hash
	}
	return desired, nil
}

func desiredStorageClassObject(desired StorageClassReconcileDesired, desiredHash string) (*storagev1.StorageClass, string) {
	if reason := desiredStorageClassOwnershipBlockReason(desired); reason != "" {
		return nil, reason
	}
	annotations := cloneStringMap(desired.Annotations)
	labels := cloneStringMap(desired.Labels)
	sc := &storagev1.StorageClass{
		ObjectMeta: metav1.ObjectMeta{
			Name:        strings.TrimSpace(desired.Name),
			Labels:      labels,
			Annotations: annotations,
		},
		Provisioner:  firstNonEmpty(strings.TrimSpace(desired.Provisioner), DefaultDriverName),
		Parameters:   cloneStringMap(desired.Parameters),
		MountOptions: normalizeStorageClassMountOptions(desired.MountOptions),
	}
	if len(desired.AllowedTopologies) > 0 {
		sc.AllowedTopologies = normalizeStorageClassAllowedTopologies(desired.AllowedTopologies)
	}
	reclaim := storageClassReclaimPolicy(desired.ReclaimPolicy)
	sc.ReclaimPolicy = &reclaim
	allow := desired.AllowExpansion
	sc.AllowVolumeExpansion = &allow
	mode := storageClassBindingMode(desired.VolumeBindingMode)
	sc.VolumeBindingMode = &mode
	ensureStorageClassReconcileAnnotations(sc, desired, desiredHash)
	if strings.TrimSpace(desired.HelmReleaseNamespace) == "" {
		delete(sc.Annotations, storageClassHelmReleaseNameAnnotation)
		delete(sc.Annotations, storageClassHelmReleaseNamespaceAnnotation)
		if sc.Labels[storageClassManagedByLabel] == "Helm" {
			delete(sc.Labels, storageClassManagedByLabel)
		}
	}
	return sc, ""
}

func desiredStorageClassOwnershipBlockReason(desired StorageClassReconcileDesired) string {
	if strings.TrimSpace(desired.ReleaseName) == "" || strings.TrimSpace(desired.ReleaseNamespace) == "" {
		return "desired CSI release identity incomplete"
	}
	if strings.TrimSpace(desired.HelmReleaseNamespace) == "" {
		return ""
	}
	metadata := metav1.ObjectMeta{Annotations: desired.Annotations, Labels: desired.Labels}
	if reason := storageClassHelmOwnershipBlockReason(metadata, desired); reason != "" {
		return "invalid desired Helm ownership: " + reason
	}
	return ""
}

func validateStorageClassReplacement(sc *storagev1.StorageClass) error {
	errs := apivalidation.ValidateObjectMeta(&sc.ObjectMeta, false, apivalidation.NameIsDNSSubdomain, field.NewPath("metadata"))
	for _, message := range content.IsLabelKey(strings.ToLower(sc.Provisioner)) {
		errs = append(errs, field.Invalid(field.NewPath("provisioner"), sc.Provisioner, message))
	}
	switch *sc.ReclaimPolicy {
	case corev1.PersistentVolumeReclaimDelete, corev1.PersistentVolumeReclaimRetain:
	default:
		errs = append(errs, field.NotSupported(field.NewPath("reclaimPolicy"), *sc.ReclaimPolicy, []string{"Delete", "Retain"}))
	}
	switch *sc.VolumeBindingMode {
	case storagev1.VolumeBindingImmediate, storagev1.VolumeBindingWaitForFirstConsumer:
	default:
		errs = append(errs, field.NotSupported(field.NewPath("volumeBindingMode"), *sc.VolumeBindingMode, []string{"Immediate", "WaitForFirstConsumer"}))
	}
	const maxParameters = 512
	const maxParameterBytes = 256 * 1024
	parameters := field.NewPath("parameters")
	if len(sc.Parameters) > maxParameters {
		errs = append(errs, field.TooMany(parameters, len(sc.Parameters), maxParameters))
	}
	var size int
	for key, value := range sc.Parameters {
		if key == "" {
			errs = append(errs, field.Required(parameters, "parameter keys must be nonempty"))
		}
		size += len(key) + len(value)
	}
	if size > maxParameterBytes {
		errs = append(errs, field.TooLong(parameters, "", maxParameterBytes))
	}
	return append(errs, validateStorageClassTopologies(sc.AllowedTopologies)...).ToAggregate()
}

func validateStorageClassTopologies(topologies []corev1.TopologySelectorTerm) field.ErrorList {
	var errs field.ErrorList
	seen := make(map[string]bool, len(topologies))
	for i, topology := range topologies {
		path := field.NewPath("allowedTopologies").Index(i)
		expressions := path.Child("matchLabelExpressions")
		if len(topology.MatchLabelExpressions) == 0 {
			errs = append(errs, field.Required(expressions, "at least one label expression is required"))
		}
		keys := make(map[string][]string, len(topology.MatchLabelExpressions))
		for j, expression := range topology.MatchLabelExpressions {
			expr := expressions.Index(j)
			for _, message := range content.IsLabelKey(expression.Key) {
				errs = append(errs, field.Invalid(expr.Child("key"), expression.Key, message))
			}
			if _, duplicate := keys[expression.Key]; duplicate {
				errs = append(errs, field.Duplicate(expr.Child("key"), expression.Key))
			}
			if len(expression.Values) == 0 {
				errs = append(errs, field.Required(expr.Child("values"), "at least one label value is required"))
			}
			for k, value := range expression.Values {
				for _, message := range content.IsLabelValue(value) {
					errs = append(errs, field.Invalid(expr.Child("values").Index(k), value, message))
				}
			}
			values := slices.Clone(expression.Values)
			slices.Sort(values)
			keys[expression.Key] = slices.Compact(values)
		}
		key, _ := json.Marshal(keys)
		if seen[string(key)] {
			errs = append(errs, field.Duplicate(path, topology))
		}
		seen[string(key)] = true
	}
	return errs
}

func ensureStorageClassReconcileAnnotations(sc *storagev1.StorageClass, desired StorageClassReconcileDesired, desiredHash string) {
	if sc.Annotations == nil {
		sc.Annotations = map[string]string{}
	}
	sc.Annotations[storageClassAnnotationChartManaged] = "true"
	sc.Annotations[storageClassAnnotationReleaseName] = strings.TrimSpace(desired.ReleaseName)
	sc.Annotations[storageClassAnnotationReleaseNamespace] = strings.TrimSpace(desired.ReleaseNamespace)
	sc.Annotations[storageClassAnnotationSpecHash] = desiredHash
	sc.Annotations[storageClassAnnotationAppliedSpecHash] = desiredHash
}

func storageClassOwnedByRelease(sc *storagev1.StorageClass, releaseName, releaseNamespace string) bool {
	releaseName = strings.TrimSpace(releaseName)
	releaseNamespace = strings.TrimSpace(releaseNamespace)
	return releaseName != "" && releaseNamespace != "" &&
		strings.EqualFold(strings.TrimSpace(sc.Annotations[storageClassAnnotationChartManaged]), "true") &&
		strings.TrimSpace(sc.Annotations[storageClassAnnotationReleaseName]) == releaseName &&
		strings.TrimSpace(sc.Annotations[storageClassAnnotationReleaseNamespace]) == releaseNamespace
}

func storageClassHasCSIAnnotations(sc *storagev1.StorageClass) bool {
	for _, key := range [...]string{
		storageClassAnnotationChartManaged, storageClassAnnotationReleaseName, storageClassAnnotationReleaseNamespace,
		storageClassAnnotationSpecHash, storageClassAnnotationAppliedSpecHash,
	} {
		if _, present := sc.Annotations[key]; present {
			return true
		}
	}
	return false
}

func storageClassHasHelmClaim(metadata metav1.ObjectMeta) bool {
	_, hasHelmName := metadata.Annotations[storageClassHelmReleaseNameAnnotation]
	_, hasHelmNamespace := metadata.Annotations[storageClassHelmReleaseNamespaceAnnotation]
	return hasHelmName || hasHelmNamespace || metadata.Labels[storageClassManagedByLabel] == "Helm"
}

func storageClassHelmOwnershipBlockReason(metadata metav1.ObjectMeta, desired StorageClassReconcileDesired) string {
	if !storageClassHasHelmClaim(metadata) {
		return ""
	}
	desiredHelmNamespace := strings.TrimSpace(desired.HelmReleaseNamespace)
	if desiredHelmNamespace == "" {
		return "Helm owner unverifiable: payload lacks Helm release namespace"
	}
	helmName := metadata.Annotations[storageClassHelmReleaseNameAnnotation]
	helmNamespace := metadata.Annotations[storageClassHelmReleaseNamespaceAnnotation]
	if metadata.Labels[storageClassManagedByLabel] != "Helm" || helmName == "" || helmName != strings.TrimSpace(desired.ReleaseName) || helmNamespace != desiredHelmNamespace {
		return storageClassForeignOwnershipReason
	}
	return ""
}

const storageClassDropsHelmOwnershipReason = "replacement would drop Helm ownership"

func blockStorageClassOwnership(result storageClassReconcileResult, desired StorageClassReconcileDesired, policy, reason string) (storageClassReconcileResult, error) {
	result.Action = "blocked"
	result.Reason = reason
	if policy == storageClassManualMutationPolicySkip {
		return result, nil
	}
	return result, fmt.Errorf("storageclass %s blocked for CSI release %s/%s: %s", desired.Name, desired.ReleaseNamespace, desired.ReleaseName, reason)
}

func storageClassDesiredSpecHash(desired StorageClassReconcileDesired) string {
	return storageClassSpecHash(storageClassSpecFingerprint{
		Provisioner:       firstNonEmpty(strings.TrimSpace(desired.Provisioner), DefaultDriverName),
		ReclaimPolicy:     strings.TrimSpace(desired.ReclaimPolicy),
		AllowExpansion:    desired.AllowExpansion,
		AllowedTopologies: normalizeStorageClassAllowedTopologies(desired.AllowedTopologies),
		MountOptions:      normalizeStorageClassMountOptions(desired.MountOptions),
		VolumeBindingMode: strings.TrimSpace(desired.VolumeBindingMode),
		Parameters:        cloneStringMap(desired.Parameters),
	})
}

func storageClassLiveSpecHash(sc *storagev1.StorageClass) string {
	if sc == nil {
		return ""
	}
	reclaim := ""
	if sc.ReclaimPolicy != nil {
		reclaim = string(*sc.ReclaimPolicy)
	}
	allow := false
	if sc.AllowVolumeExpansion != nil {
		allow = *sc.AllowVolumeExpansion
	}
	mode := ""
	if sc.VolumeBindingMode != nil {
		mode = string(*sc.VolumeBindingMode)
	}
	return storageClassSpecHash(storageClassSpecFingerprint{
		Provisioner:       strings.TrimSpace(sc.Provisioner),
		ReclaimPolicy:     reclaim,
		AllowExpansion:    allow,
		AllowedTopologies: normalizeStorageClassAllowedTopologies(sc.AllowedTopologies),
		MountOptions:      normalizeStorageClassMountOptions(sc.MountOptions),
		VolumeBindingMode: mode,
		Parameters:        cloneStringMap(sc.Parameters),
	})
}

func storageClassReclaimPolicy(value string) corev1.PersistentVolumeReclaimPolicy {
	return corev1.PersistentVolumeReclaimPolicy(firstNonEmpty(strings.TrimSpace(value), string(corev1.PersistentVolumeReclaimDelete)))
}

func storageClassBindingMode(value string) storagev1.VolumeBindingMode {
	return storagev1.VolumeBindingMode(firstNonEmpty(strings.TrimSpace(value), string(storagev1.VolumeBindingImmediate)))
}

func storageClassSpecHash(spec storageClassSpecFingerprint) string {
	if spec.Parameters == nil {
		spec.Parameters = map[string]string{}
	}
	spec.AllowedTopologies = normalizeStorageClassAllowedTopologies(spec.AllowedTopologies)
	spec.MountOptions = normalizeStorageClassMountOptions(spec.MountOptions)
	payload, err := json.Marshal(map[string]interface{}{
		"allowVolumeExpansion": spec.AllowExpansion,
		"allowedTopologies":    spec.AllowedTopologies,
		"mountOptions":         spec.MountOptions,
		"parameters":           spec.Parameters,
		"provisioner":          spec.Provisioner,
		"reclaimPolicy":        storageClassReclaimPolicy(spec.ReclaimPolicy),
		"volumeBindingMode":    storageClassBindingMode(spec.VolumeBindingMode),
	})
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

func normalizeStorageClassAllowedTopologies(values []corev1.TopologySelectorTerm) []corev1.TopologySelectorTerm {
	if len(values) == 0 {
		return []corev1.TopologySelectorTerm{}
	}
	return append([]corev1.TopologySelectorTerm(nil), values...)
}

func normalizeStorageClassMountOptions(values []string) []string {
	if len(values) == 0 {
		return []string{}
	}
	return append([]string(nil), values...)
}

func normalizeStorageClassManualMutationPolicy(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case storageClassManualMutationPolicySkip:
		return storageClassManualMutationPolicySkip
	default:
		return storageClassManualMutationPolicyFail
	}
}

func writeStorageClassReconcileResults(w io.Writer, results []storageClassReconcileResult) {
	if w == nil {
		return
	}
	for _, result := range results {
		if result.Reason != "" {
			_, _ = fmt.Fprintf(w, "storageclass %s: %s (%s)\n", result.Name, result.Action, result.Reason)
		} else {
			_, _ = fmt.Fprintf(w, "storageclass %s: %s\n", result.Name, result.Action)
		}
	}
}
