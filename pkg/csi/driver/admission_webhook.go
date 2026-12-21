package driver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	lastNodePreferenceWebhookPath = "/mutate-v1-pod-last-node-preference"
	maxAdmissionReviewBodyBytes   = 2 << 20
)

type jsonPatchOperation struct {
	Op    string `json:"op"`
	Path  string `json:"path"`
	Value any    `json:"value,omitempty"`
}

type LastNodePreferenceWebhook struct {
	driver *Driver
}

type podNodePlacementDecision struct {
	TargetNode        string
	Required          bool
	Reason            string
	Source            string
	Sources           []string
	PlacementDecision string
}

type podVolumeBinding struct {
	pv  *corev1.PersistentVolume
	pvc *corev1.PersistentVolumeClaim
}

func NewLastNodePreferenceWebhook(driver *Driver) *LastNodePreferenceWebhook {
	return &LastNodePreferenceWebhook{driver: driver}
}

func admissionReviewTypeMeta() metav1.TypeMeta {
	return metav1.TypeMeta{
		APIVersion: admissionv1.SchemeGroupVersion.String(),
		Kind:       "AdmissionReview",
	}
}

func writeAdmissionReviewResponse(rw http.ResponseWriter, statusCode int, review admissionv1.AdmissionReview) {
	review.TypeMeta = admissionReviewTypeMeta()
	rw.Header().Set("Content-Type", "application/json")
	if statusCode > 0 {
		rw.WriteHeader(statusCode)
	}
	_ = json.NewEncoder(rw).Encode(review)
}

func writeAdmissionReviewError(rw http.ResponseWriter, statusCode int, uid types.UID, err error) {
	msg := "invalid admission review request"
	if err != nil {
		msg = err.Error()
	}
	writeAdmissionReviewResponse(rw, statusCode, admissionv1.AdmissionReview{
		Response: &admissionv1.AdmissionResponse{
			UID:     uid,
			Allowed: false,
			Result:  &metav1.Status{Message: msg},
		},
	})
}

func (w *LastNodePreferenceWebhook) ServeHTTP(rw http.ResponseWriter, req *http.Request) {
	ctx, cancel := context.WithTimeout(req.Context(), webhookHandlerBudget)
	defer cancel()
	if req.Method != http.MethodPost {
		rw.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	var review admissionv1.AdmissionReview
	limitedBody := http.MaxBytesReader(rw, req.Body, maxAdmissionReviewBodyBytes)
	if err := json.NewDecoder(limitedBody).Decode(&review); err != nil {
		statusCode := http.StatusBadRequest
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			statusCode = http.StatusRequestEntityTooLarge
		}
		var uid types.UID
		if review.Request != nil {
			uid = review.Request.UID
		}
		writeAdmissionReviewError(rw, statusCode, uid, err)
		return
	}
	if review.Request == nil {
		writeAdmissionReviewError(rw, http.StatusBadRequest, "", errors.New("admission review request is missing"))
		return
	}

	response := &admissionv1.AdmissionResponse{
		UID:     review.Request.UID,
		Allowed: true,
	}
	if review.Request.Kind.Kind != "Pod" {
		review.Response = response
		writeAdmissionReviewResponse(rw, http.StatusOK, review)
		return
	}

	var pod corev1.Pod
	if err := json.Unmarshal(review.Request.Object.Raw, &pod); err != nil {
		response.Allowed = false
		response.Result = &metav1.Status{Message: err.Error()}
		review.Response = response
		writeAdmissionReviewResponse(rw, http.StatusOK, review)
		return
	}
	if strings.TrimSpace(pod.Namespace) == "" {
		pod.Namespace = strings.TrimSpace(review.Request.Namespace)
	}

	patch, warnings, err := w.buildPatch(ctx, &pod)
	if err != nil {
		response.Allowed = false
		response.Result = &metav1.Status{Message: err.Error()}
		review.Response = response
		writeAdmissionReviewResponse(rw, http.StatusOK, review)
		return
	}
	if len(warnings) > 0 {
		response.Warnings = warnings
	}
	if len(patch) > 0 {
		rawPatch, err := json.Marshal(patch)
		if err != nil {
			response.Allowed = false
			response.Result = &metav1.Status{Message: err.Error()}
			review.Response = response
			writeAdmissionReviewResponse(rw, http.StatusOK, review)
			return
		}
		patchType := admissionv1.PatchTypeJSONPatch
		response.PatchType = &patchType
		response.Patch = rawPatch
	}
	review.Response = response
	writeAdmissionReviewResponse(rw, http.StatusOK, review)
}

func (w *LastNodePreferenceWebhook) buildPatch(ctx context.Context, pod *corev1.Pod) ([]jsonPatchOperation, []string, error) {
	if w == nil || w.driver == nil || w.driver.kubeRuntime == nil || !w.driver.kubeRuntime.enabled {
		return nil, nil, nil
	}
	if pod == nil || strings.TrimSpace(pod.Spec.NodeName) != "" {
		return nil, nil, nil
	}

	annotations := map[string]string{}
	var affinity corev1.Affinity
	affinityInitialized := false
	affinityChanged := false
	ensureAffinity := func() *corev1.Affinity {
		if !affinityInitialized {
			if pod.Spec.Affinity != nil {
				affinity = *pod.Spec.Affinity.DeepCopy()
			}
			affinityInitialized = true
		}
		return &affinity
	}

	bindings, warnings, err := w.boundPodVolumes(ctx, pod)
	if err != nil {
		return nil, warnings, err
	}
	systemDatastores, systemWarnings, err := w.resolveCompatibleSystemDatastores(ctx, pod, bindings)
	warnings = append(warnings, systemWarnings...)
	if err != nil {
		w.driver.metrics.RecordLastNodePreference("error", "system_ds_conflict")
		return nil, warnings, err
	}
	if len(systemDatastores) > 0 {
		applyRequiredNodeSelector(ensureAffinity(), corev1.NodeSelectorRequirement{
			Key:      topologySystemDSLabel,
			Operator: corev1.NodeSelectorOpIn,
			Values:   systemDatastores,
		}, false)
		applyRequiredNodeSelector(ensureAffinity(), corev1.NodeSelectorRequirement{
			Key:      inventoryv1alpha1.NodeSystemDatastoreConflictLabel,
			Operator: corev1.NodeSelectorOpDoesNotExist,
		}, false)
		annotations[annotationSystemDSAffinity] = strings.Join(systemDatastores, ",")
		annotations[annotationSystemDSInjected] = "true"
		affinityChanged = true
	}

	placement, placementWarnings, err := w.resolvePlacementNode(ctx, bindings)
	warnings = append(warnings, placementWarnings...)
	if err != nil {
		w.driver.metrics.RecordLastNodePreference("error", "resolution_failed")
		return nil, warnings, err
	}
	if strings.TrimSpace(placement.TargetNode) == "" {
		w.driver.metrics.RecordLastNodePreference("skipped", placement.Reason)
		return buildPodMutationPatch(pod, annotations, affinityChanged, ensureAffinity), warnings, nil
	}
	if placement.Required {
		node, err := w.driver.kubeRuntime.GetNode(ctx, placement.TargetNode)
		if err != nil {
			w.driver.metrics.RecordLastNodePreference("error", "node_lookup_failed")
			return nil, warnings, err
		}
		if placement.Source == protectionSourceHistoricalOwnership {
			if validation := nodeSchedulingValidation(node, pod, placement.TargetNode, "historical owner"); !validation.Valid() {
				warnings = append(warnings, historicalOwnershipSchedulerWarning(validation))
				w.driver.metrics.RecordLastNodePreference("skipped", softPlacementMetricReason(validation.Status))
				return buildPodMutationPatch(pod, annotations, affinityChanged, ensureAffinity), warnings, nil
			}
		}
		applyRequiredNodeSelector(ensureAffinity(), corev1.NodeSelectorRequirement{
			Key:      "metadata.name",
			Operator: corev1.NodeSelectorOpIn,
			Values:   []string{placement.TargetNode},
		}, true)
		projectedPod := *pod
		projectedPod.Spec.Affinity = &affinity
		if allowed, reason := podAllowsNodeTarget(&projectedPod, node); !allowed {
			w.driver.metrics.RecordLastNodePreference("error", "pod_constraint_conflict")
			return nil, warnings, fmt.Errorf("pod %s/%s scheduling constraints exclude required node %s: %s", pod.Namespace, pod.Name, placement.TargetNode, reason)
		}
		annotations[annotationRequiredNodeInjected] = placement.TargetNode
		annotations[annotationPlacementSource] = firstNonEmpty(strings.Join(placement.Sources, ","), protectionSourceExplicitRequiredNode)
		annotations[annotationPlacementDecision] = placementDecisionRequired
		affinityChanged = true
		w.driver.metrics.RecordLastNodePreference("injected", firstNonEmpty(placement.Source, "protected_required_node"))
		return buildPodMutationPatch(pod, annotations, affinityChanged, ensureAffinity), warnings, nil
	}
	if softPlacementRequiresFeatureGate(placement.Source) && !w.lastNodePreferenceEnabled() {
		w.driver.metrics.RecordLastNodePreference("skipped", "feature_disabled")
		return buildPodMutationPatch(pod, annotations, affinityChanged, ensureAffinity), warnings, nil
	}
	if softPlacementRequiresFeatureGate(placement.Source) && strings.EqualFold(strings.TrimSpace(pod.Annotations[annotationLastNodePref]), lastNodePreferenceDisabledValue) {
		w.driver.metrics.RecordLastNodePreference("skipped", "pod_opt_out")
		return buildPodMutationPatch(pod, annotations, affinityChanged, ensureAffinity), warnings, nil
	}
	node, err := w.driver.kubeRuntime.GetNode(ctx, placement.TargetNode)
	if err != nil {
		validation := nodeCandidateValidation{
			Node:   strings.TrimSpace(placement.TargetNode),
			Status: nodeCandidateValidationKubernetesLookupFailed,
			Message: fmt.Sprintf(
				"failed to look up %s %s in Kubernetes: %v",
				placementSourceTargetKind(placement.Source),
				strings.TrimSpace(placement.TargetNode),
				err,
			),
		}
		if apierrors.IsNotFound(err) {
			validation.Status = nodeCandidateValidationMissingKubernetesNode
			validation.Message = fmt.Sprintf("%s %s does not exist in Kubernetes", placementSourceTargetKind(placement.Source), strings.TrimSpace(placement.TargetNode))
		}
		warnings = append(warnings, softPlacementWarning(placement.Source, validation))
		w.driver.metrics.RecordLastNodePreference("skipped", softPlacementMetricReason(validation.Status))
		return buildPodMutationPatch(pod, annotations, affinityChanged, ensureAffinity), warnings, nil
	}
	if placement.Source == protectionSourceHistoricalOwnership || placement.Source == placementSourceLastAttachedNode {
		if validation := nodeSchedulingValidation(node, pod, placement.TargetNode, placementSourceTargetKind(placement.Source)); !validation.Valid() {
			warnings = append(warnings, softPlacementWarning(placement.Source, validation))
			w.driver.metrics.RecordLastNodePreference("skipped", softPlacementMetricReason(validation.Status))
			return buildPodMutationPatch(pod, annotations, affinityChanged, ensureAffinity), warnings, nil
		}
	}
	hostname := strings.TrimSpace(node.Labels[corev1.LabelHostname])
	if hostname == "" {
		hostname = strings.TrimSpace(placement.TargetNode)
	}
	if hasPreferredHostnameAffinity(pod, hostname) {
		w.driver.metrics.RecordLastNodePreference("skipped", "already_present")
		return buildPodMutationPatch(pod, annotations, affinityChanged, ensureAffinity), warnings, nil
	}
	appendPreferredHostname(ensureAffinity(), hostname)
	annotations[annotationPreferredNodeInjected] = placement.TargetNode
	annotations[annotationPlacementSource] = firstNonEmpty(strings.Join(placement.Sources, ","), placementSourceLastAttachedNode)
	annotations[annotationPlacementDecision] = placementDecisionPreferred
	affinityChanged = true
	w.driver.metrics.RecordLastNodePreference("injected", firstNonEmpty(placement.Source, "preferred_hostname"))
	return buildPodMutationPatch(pod, annotations, affinityChanged, ensureAffinity), warnings, nil
}

// Keep every agreeing source for the annotation, but use one policy source for
// scheduling and metrics. Only a purely historical requirement can be relaxed,
// and an operator preference still applies when automatic preferences are off.
func aggregateNodePlacement(candidates []podNodePlacementDecision) podNodePlacementDecision {
	priority := func(d podNodePlacementDecision) int {
		switch {
		case d.Required && d.Source != protectionSourceHistoricalOwnership:
			return 3
		case d.Required:
			return 2
		case !softPlacementRequiresFeatureGate(d.Source):
			return 1
		default:
			return 0
		}
	}
	chosen := candidates[0]
	sources := make(map[string]struct{})
	for _, candidate := range candidates {
		sources[candidate.Source] = struct{}{}
		if priority(candidate) > priority(chosen) ||
			(priority(candidate) == priority(chosen) && candidate.Source < chosen.Source) {
			chosen = candidate
		}
	}
	chosen.Sources = sortedSetValues(sources)
	return chosen
}

func (w *LastNodePreferenceWebhook) resolvePlacementNode(ctx context.Context, bindings []podVolumeBinding) (podNodePlacementDecision, []string, error) {
	decision := podNodePlacementDecision{Reason: "no_eligible_volume", PlacementDecision: placementDecisionNone}
	requiredDecisions := map[string][]podNodePlacementDecision{}
	preferredDecisions := map[string][]podNodePlacementDecision{}
	warnings := []string{}
	controller := &ControllerServer{driver: w.driver}
	for _, volume := range bindings {
		pv := volume.pv
		binding := volumeRuntimeContextForClaim(pv, volume.pvc)
		protection, err := controller.localRWOProtectionProjection(ctx, pv.Spec.CSI.VolumeHandle, "", binding, false, false)
		if err != nil {
			return decision, warnings, err
		}
		warnings = append(warnings, protection.Warnings...)
		if protection.ExplicitRequiredNodeExpired && protection.ExplicitRequiredNodeUntil != nil {
			warnings = append(warnings, fmt.Sprintf("ignoring expired required-node %s on PV %s because it expired at %s", protection.ExplicitRequiredNode, pv.Name, protection.ExplicitRequiredNodeUntil.Format(time.RFC3339)))
		}
		if protection.Invalid {
			if strings.TrimSpace(protection.Message) != "" {
				warnings = append(warnings, protection.Message)
			}
			return decision, warnings, fmt.Errorf("%s", protection.Message)
		}
		if protection.PlacementDecision == placementDecisionIgnored && strings.TrimSpace(protection.Message) != "" {
			warnings = append(warnings, protection.Message)
		}
		if !eligibleForLastNodePreferenceForDriver(pv, w.driverName()) {
			continue
		}
		if node := strings.TrimSpace(protection.RequiredNode); protection.Protected && node != "" {
			requiredDecisions[node] = append(requiredDecisions[node], podNodePlacementDecision{
				TargetNode:        node,
				Required:          true,
				Reason:            firstNonEmpty(protection.Reason, "protected_required_node"),
				Source:            firstNonEmpty(protection.PlacementSource, protection.Source),
				PlacementDecision: placementDecisionRequired,
			})
			continue
		}
		preferredNode := strings.TrimSpace(protection.PreferredNode)
		if preferredNode == "" {
			continue
		}
		preferredDecisions[preferredNode] = append(preferredDecisions[preferredNode], podNodePlacementDecision{
			TargetNode:        preferredNode,
			Reason:            firstNonEmpty(protection.Reason, "eligible"),
			Source:            firstNonEmpty(protection.PlacementSource, protection.Source),
			PlacementDecision: placementDecisionPreferred,
		})
	}
	switch len(requiredDecisions) {
	case 0:
	case 1:
		for node, required := range requiredDecisions {
			return aggregateNodePlacement(append(required, preferredDecisions[node]...)), warnings, nil
		}
	default:
		warnings = append(warnings, "conflicting local RWO volumes require different manual or protected nodes")
		return decision, warnings, fmt.Errorf("pod references local RWO volumes that require different nodes")
	}
	switch len(preferredDecisions) {
	case 0:
		return decision, warnings, nil
	case 1:
		for _, preferred := range preferredDecisions {
			return aggregateNodePlacement(preferred), warnings, nil
		}
	default:
		warnings = append(warnings, "skipping soft last-node preference because referenced PVCs disagree on preferred node")
		decision.Reason = "conflicting_nodes"
		return decision, warnings, nil
	}
	return decision, warnings, nil
}

func (w *LastNodePreferenceWebhook) resolveCompatibleSystemDatastores(ctx context.Context, pod *corev1.Pod, bindings []podVolumeBinding) ([]string, []string, error) {
	if w.driver.kubeRuntime.inventoryClient == nil {
		return nil, nil, nil
	}
	warnings := []string{}
	strict := w.failClosed()
	for _, binding := range bindings {
		strict = strict || requiresNode(binding.pv, binding.pvc)
	}
	// Reuse one lazy snapshot (including list failures) for this admission.
	runtime := &KubeRuntime{enabled: true, inventoryClient: &admissionInventory{Client: w.driver.kubeRuntime.inventoryClient}}
	var intersection map[string]struct{}
	seenVolume := false

	for _, volume := range bindings {
		pv := volume.pv
		values, reason, err := compatibleAdmissionDatastores(ctx, runtime, pv)
		if err != nil {
			if strict && !apierrors.IsNotFound(err) {
				return nil, warnings, fmt.Errorf("cannot resolve placement for PV %s: %w", pv.Name, err)
			}
			warnings = append(warnings, fmt.Sprintf("skipping PV %s for system datastore affinity: %v", pv.Name, err))
			continue
		}
		if len(values) == 0 {
			if reason != "" {
				warnings = append(warnings, fmt.Sprintf("skipping PV %s for system datastore affinity: %s", pv.Name, reason))
			}
			continue
		}
		current := stringSet(values)
		if !seenVolume {
			intersection = current
			seenVolume = true
			continue
		}
		intersection = intersectStringSets(intersection, current)
		if len(intersection) == 0 {
			return nil, warnings, fmt.Errorf("OpenNebula CSI PVCs on pod %s/%s require incompatible system datastore sets", pod.Namespace, pod.Name)
		}
	}

	if len(intersection) == 0 {
		return nil, warnings, nil
	}
	values := sortedSetValues(intersection)
	return values, warnings, nil
}

func (w *LastNodePreferenceWebhook) failClosed() bool {
	policy, _ := w.driver.PluginConfig.GetString(config.LastNodePreferenceWebhookFailurePolicyVar)
	return !strings.EqualFold(strings.TrimSpace(policy), "Ignore")
}

func requiresNode(pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim) bool {
	binding := &VolumeRuntimeContext{}
	if pv != nil {
		binding.PVAnnotations = pv.Annotations
	}
	if pvc != nil {
		binding.PVCAnnotations = pvc.Annotations
	}
	placement := explicitNodePlacementForRuntimeContext(binding)
	return placement.RequiredNode != "" && !placement.RequiredNodeExpired
}

func (w *LastNodePreferenceWebhook) boundPodVolumes(ctx context.Context, pod *corev1.Pod) ([]podVolumeBinding, []string, error) {
	var readErr error
	strict := w.failClosed()
	var bindings []podVolumeBinding
	var warnings []string
	seen := make(map[string]struct{}, len(pod.Spec.Volumes))
	for _, volume := range pod.Spec.Volumes {
		if volume.PersistentVolumeClaim == nil {
			continue
		}
		claimName := strings.TrimSpace(volume.PersistentVolumeClaim.ClaimName)
		if _, exists := seen[claimName]; claimName == "" || exists {
			continue
		}
		seen[claimName] = struct{}{}
		pv, pvc, err := w.boundPodVolume(ctx, pod.Namespace, claimName)
		// Only suppress a transient first read when a fresh point read proves
		// this claim belongs to another driver. Unknown ownership stays strict.
		if err != nil && pv == nil && transientAdmissionRead(err) && w.confirmForeignClaim(ctx, pod.Namespace, claimName, pvc) {
			continue
		}
		// A hard requirement on a later claim also covers earlier read failures.
		strict = strict || requiresNode(pv, pvc)
		if err != nil {
			readErr = errors.Join(readErr, err)
			warnings = append(warnings, err.Error())
		} else if pv != nil {
			bindings = append(bindings, podVolumeBinding{pv: pv, pvc: pvc})
		}
	}
	if strict && readErr != nil {
		return nil, warnings, readErr
	}
	return bindings, warnings, nil
}

func (w *LastNodePreferenceWebhook) boundPodVolume(ctx context.Context, namespace, claimName string) (*corev1.PersistentVolume, *corev1.PersistentVolumeClaim, error) {
	core := w.driver.kubeRuntime.client.CoreV1()
	pvc, err := core.PersistentVolumeClaims(namespace).Get(ctx, claimName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("cannot read PVC %s: %w", claimName, err)
	}
	if pvc.Namespace != namespace || pvc.Name != claimName || pvc.UID == "" ||
		pvc.Status.Phase != corev1.ClaimBound || pvc.DeletionTimestamp != nil || pvc.Spec.VolumeName == "" {
		return nil, nil, nil
	}
	pv, err := core.PersistentVolumes().Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
	if err != nil {
		return nil, pvc, fmt.Errorf("cannot read bound PV %s: %w", pvc.Spec.VolumeName, err)
	}
	if pv.Name != pvc.Spec.VolumeName || pv.UID == "" || pv.Status.Phase != corev1.VolumeBound ||
		pv.DeletionTimestamp != nil || pv.Spec.CSI == nil || strings.TrimSpace(pv.Spec.CSI.Driver) != w.driverName() {
		return nil, nil, nil
	}
	ref := pv.Spec.ClaimRef
	if ref == nil || ref.Namespace != pvc.Namespace || ref.Name != pvc.Name || ref.UID != pvc.UID {
		return nil, nil, nil
	}
	current, err := w.driver.kubeRuntime.readProvisioningPVC(ctx, namespace, claimName, string(pvc.UID))
	if apierrors.IsNotFound(err) || errors.Is(err, errSelectedClaimIncarnation) {
		return nil, nil, nil
	}
	if err != nil {
		return pv, pvc, fmt.Errorf("cannot recheck PVC %s: %w", claimName, err)
	}
	if current.Status.Phase != corev1.ClaimBound || current.Spec.VolumeName != pv.Name {
		return nil, nil, nil
	}
	return pv, current, nil
}

func (w *LastNodePreferenceWebhook) compatibleSystemDatastoresForPV(ctx context.Context, pv *corev1.PersistentVolume) ([]string, string, error) {
	return compatibleAdmissionDatastores(ctx, w.driver.kubeRuntime, pv)
}

type admissionInventory struct {
	ctrlclient.Client
	listed   bool
	snapshot inventoryv1alpha1.OpenNebulaDatastoreList
	err      error
}

func (c *admissionInventory) List(ctx context.Context, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
	out, ok := list.(*inventoryv1alpha1.OpenNebulaDatastoreList)
	if !ok || len(opts) != 0 {
		return c.Client.List(ctx, list, opts...)
	}
	if !c.listed {
		c.listed = true
		c.err = c.Client.List(ctx, &c.snapshot)
	}
	*out = c.snapshot
	return c.err
}

func compatibleAdmissionDatastores(ctx context.Context, runtime *KubeRuntime, pv *corev1.PersistentVolume) ([]string, string, error) {
	if opennebula.IsSharedFilesystemVolumeID(pv.Spec.CSI.VolumeHandle) || strings.EqualFold(strings.TrimSpace(pv.Annotations[annotationBackend]), "cephfs") {
		// Shared filesystems impose no system datastore affinity.
		return nil, "", nil
	}
	datastoreID, err := pvPlacementDatastoreID(pv)
	if err != nil {
		return nil, "", err
	}
	if datastoreID == nil {
		return nil, "PV datastore placement is unverified", nil
	}
	return runtime.compatibleSystemDatastoresForDatastore(ctx, *datastoreID)
}

func (w *LastNodePreferenceWebhook) lastNodePreferenceEnabled() bool {
	if w == nil || w.driver == nil {
		return false
	}
	enabled, ok := w.driver.PluginConfig.GetBool(config.LastNodePreferenceEnabledVar)
	if !ok {
		return true
	}
	return enabled
}

func (w *LastNodePreferenceWebhook) driverName() string {
	if w != nil && w.driver != nil && strings.TrimSpace(w.driver.name) != "" {
		return strings.TrimSpace(w.driver.name)
	}
	return DefaultDriverName
}

func eligibleForLastNodePreference(pv *corev1.PersistentVolume) bool {
	return eligibleForLastNodePreferenceForDriver(pv, DefaultDriverName)
}

func eligibleForLastNodePreferenceForDriver(pv *corev1.PersistentVolume, driverName string) bool {
	if pv == nil || pv.Spec.CSI == nil {
		return false
	}
	if strings.TrimSpace(driverName) == "" {
		driverName = DefaultDriverName
	}
	if strings.TrimSpace(pv.Spec.CSI.Driver) != strings.TrimSpace(driverName) {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(pv.Annotations[annotationBackend]), "local") {
		return false
	}
	if !hasSingleWriterAccessMode(pv.Spec.AccessModes) {
		return false
	}
	if opennebula.IsSharedFilesystemVolumeID(pv.Spec.CSI.VolumeHandle) {
		return false
	}
	return true
}

func hasPreferredHostnameAffinity(pod *corev1.Pod, hostname string) bool {
	if pod == nil || pod.Spec.Affinity == nil || pod.Spec.Affinity.NodeAffinity == nil {
		return false
	}
	for _, term := range pod.Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution {
		for _, expr := range term.Preference.MatchExpressions {
			if expr.Key != corev1.LabelHostname || expr.Operator != corev1.NodeSelectorOpIn {
				continue
			}
			for _, value := range expr.Values {
				if value == hostname {
					return true
				}
			}
		}
	}
	return false
}

func softPlacementRequiresFeatureGate(source string) bool {
	switch strings.TrimSpace(source) {
	case placementSourcePVPreferredNode, placementSourcePVCPreferredNode, placementSourceLegacyPreferredLastNode:
		return false
	default:
		return true
	}
}

func podAllowsNodeTarget(pod *corev1.Pod, node *corev1.Node) (bool, string) {
	if pod == nil || node == nil {
		return false, "pod or node is missing"
	}
	for key, value := range pod.Spec.NodeSelector {
		if label, present := node.Labels[key]; !present || label != value {
			return false, fmt.Sprintf("nodeSelector %s=%s excludes node %s", key, value, node.Name)
		}
	}
	if pod.Spec.Affinity == nil || pod.Spec.Affinity.NodeAffinity == nil || pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return true, ""
	}
	required := pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	for _, term := range required.NodeSelectorTerms {
		if nodeSelectorTermMatchesNode(term, node) {
			return true, ""
		}
	}
	return false, "required node affinity excludes the target node"
}

func nodeSelectorTermMatchesNode(term corev1.NodeSelectorTerm, node *corev1.Node) bool {
	if node == nil || (len(term.MatchExpressions) == 0 && len(term.MatchFields) == 0) {
		return false
	}
	for _, expr := range term.MatchExpressions {
		if !nodeSelectorRequirementMatchesNode(expr, node) {
			return false
		}
	}
	for _, expr := range term.MatchFields {
		if !nodeFieldSelectorRequirementMatchesNode(expr, node) {
			return false
		}
	}
	return true
}

func nodeSelectorRequirementMatchesNode(expr corev1.NodeSelectorRequirement, node *corev1.Node) bool {
	value, present := node.Labels[expr.Key]
	switch expr.Operator {
	case corev1.NodeSelectorOpIn:
		return present && containsString(expr.Values, value)
	case corev1.NodeSelectorOpNotIn:
		return !present || !containsString(expr.Values, value)
	case corev1.NodeSelectorOpExists:
		return present
	case corev1.NodeSelectorOpDoesNotExist:
		return !present
	case corev1.NodeSelectorOpGt:
		return nodeSelectorNumericCompare(value, expr.Values, func(left, right int) bool { return left > right })
	case corev1.NodeSelectorOpLt:
		return nodeSelectorNumericCompare(value, expr.Values, func(left, right int) bool { return left < right })
	default:
		return false
	}
}

func nodeFieldSelectorRequirementMatchesNode(expr corev1.NodeSelectorRequirement, node *corev1.Node) bool {
	var value string
	var present bool
	switch expr.Key {
	case "metadata.name":
		value = node.Name
		present = strings.TrimSpace(node.Name) != ""
	default:
		return false
	}
	switch expr.Operator {
	case corev1.NodeSelectorOpIn:
		return present && containsString(expr.Values, value)
	case corev1.NodeSelectorOpNotIn:
		return !present || !containsString(expr.Values, value)
	case corev1.NodeSelectorOpExists:
		return present
	case corev1.NodeSelectorOpDoesNotExist:
		return !present
	case corev1.NodeSelectorOpGt:
		return nodeSelectorNumericCompare(value, expr.Values, func(left, right int) bool { return left > right })
	case corev1.NodeSelectorOpLt:
		return nodeSelectorNumericCompare(value, expr.Values, func(left, right int) bool { return left < right })
	default:
		return false
	}
}

func nodeSelectorNumericCompare(leftRaw string, rightValues []string, compare func(int, int) bool) bool {
	if len(rightValues) == 0 {
		return false
	}
	left, err := strconv.Atoi(strings.TrimSpace(leftRaw))
	if err != nil {
		return false
	}
	right, err := strconv.Atoi(strings.TrimSpace(rightValues[0]))
	if err != nil {
		return false
	}
	return compare(left, right)
}

func buildPodMutationPatch(pod *corev1.Pod, annotations map[string]string, affinityChanged bool, affinityFn func() *corev1.Affinity) []jsonPatchOperation {
	patch := make([]jsonPatchOperation, 0, len(annotations)+2)
	if len(annotations) > 0 {
		if pod.Annotations == nil {
			patch = append(patch, jsonPatchOperation{Op: "add", Path: "/metadata/annotations", Value: map[string]string{}})
		}
		keys := make([]string, 0, len(annotations))
		for key := range annotations {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			patch = append(patch, jsonPatchOperation{Op: "add", Path: "/metadata/annotations/" + jsonPointerEscape(key), Value: annotations[key]})
		}
	}
	if affinityChanged {
		op := "add"
		if pod.Spec.Affinity != nil {
			op = "replace"
		}
		patch = append(patch, jsonPatchOperation{
			Op:    op,
			Path:  "/spec/affinity",
			Value: *affinityFn(),
		})
	}
	return patch
}

func appendPreferredHostname(affinity *corev1.Affinity, hostname string) {
	if affinity == nil || strings.TrimSpace(hostname) == "" {
		return
	}
	if affinity.NodeAffinity == nil {
		affinity.NodeAffinity = &corev1.NodeAffinity{}
	}
	affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution = append(affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution, corev1.PreferredSchedulingTerm{
		Weight: 100,
		Preference: corev1.NodeSelectorTerm{
			MatchExpressions: []corev1.NodeSelectorRequirement{{
				Key:      corev1.LabelHostname,
				Operator: corev1.NodeSelectorOpIn,
				Values:   []string{hostname},
			}},
		},
	})
}

func applyRequiredNodeSelector(affinity *corev1.Affinity, requirement corev1.NodeSelectorRequirement, matchField bool) {
	if affinity.NodeAffinity == nil {
		affinity.NodeAffinity = &corev1.NodeAffinity{}
	}
	required := affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	initial := required == nil
	if initial {
		required = &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{}}}
		affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution = required
	}
	for i := range required.NodeSelectorTerms {
		term := &required.NodeSelectorTerms[i]
		if !initial && len(term.MatchExpressions) == 0 && len(term.MatchFields) == 0 {
			continue
		}
		requirements := &term.MatchExpressions
		if matchField {
			requirements = &term.MatchFields
		}
		if !nodeSelectorHasRequirement(*requirements, requirement) {
			*requirements = append(*requirements, requirement)
		}
	}
}

func nodeSelectorHasRequirement(requirements []corev1.NodeSelectorRequirement, requirement corev1.NodeSelectorRequirement) bool {
	for _, expr := range requirements {
		if expr.Key == requirement.Key && expr.Operator == requirement.Operator &&
			len(expr.Values) == len(requirement.Values) && equalStringSets(expr.Values, requirement.Values) {
			return true
		}
	}
	return false
}

func stringSet(values []string) map[string]struct{} {
	set := make(map[string]struct{}, len(values))
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			set[trimmed] = struct{}{}
		}
	}
	return set
}

func intersectStringSets(left, right map[string]struct{}) map[string]struct{} {
	out := map[string]struct{}{}
	for value := range left {
		if _, ok := right[value]; ok {
			out[value] = struct{}{}
		}
	}
	return out
}

func sortedSetValues(set map[string]struct{}) []string {
	values := make([]string, 0, len(set))
	for value := range set {
		values = append(values, value)
	}
	sort.Strings(values)
	return values
}

func equalStringSets(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	leftSet := stringSet(left)
	for _, value := range right {
		if _, ok := leftSet[strings.TrimSpace(value)]; !ok {
			return false
		}
	}
	return true
}

func jsonPointerEscape(value string) string {
	value = strings.ReplaceAll(value, "~", "~0")
	value = strings.ReplaceAll(value, "/", "~1")
	return value
}

func transientAdmissionRead(err error) bool {
	var status apierrors.APIStatus
	return errors.As(err, &status) && status.Status().Code >= 500 && status.Status().Code < 600
}

func (w *LastNodePreferenceWebhook) confirmForeignClaim(ctx context.Context, namespace, name string, previous *corev1.PersistentVolumeClaim) bool {
	core := w.driver.kubeRuntime.client.CoreV1()
	pvc, err := core.PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil || pvc.Namespace != namespace || pvc.Name != name || pvc.UID == "" || pvc.DeletionTimestamp != nil || pvc.Status.Phase != corev1.ClaimBound || pvc.Spec.VolumeName == "" {
		return false
	}
	if previous != nil && (previous.UID != pvc.UID || previous.Spec.VolumeName != pvc.Spec.VolumeName) {
		return false
	}
	pv, err := core.PersistentVolumes().Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
	if err != nil || pv.Name != pvc.Spec.VolumeName || pv.UID == "" || pv.DeletionTimestamp != nil || pv.Status.Phase != corev1.VolumeBound {
		return false
	}
	ref := pv.Spec.ClaimRef
	if ref == nil || ref.Name != name || ref.Namespace != namespace || ref.UID != pvc.UID {
		return false
	}
	return pv.Spec.CSI == nil || (strings.TrimSpace(pv.Spec.CSI.Driver) != "" && strings.TrimSpace(pv.Spec.CSI.Driver) != w.driverName())
}
