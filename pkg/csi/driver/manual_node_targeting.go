package driver

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
)

const (
	placementSourcePVRequiredNode          = "pv_required_node"
	placementSourcePVCRequiredNode         = "pvc_required_node"
	placementSourcePVPreferredNode         = "pv_preferred_node"
	placementSourcePVCPreferredNode        = "pvc_preferred_node"
	placementSourceLegacyPreferredLastNode = "legacy_preferred_last_node"
	placementSourceLastAttachedNode        = "last_attached_node"

	placementDecisionNone        = "none"
	placementDecisionRequired    = "required"
	placementDecisionPreferred   = "preferred"
	placementDecisionIgnored     = "ignored"
	placementDecisionInvalid     = "invalid"
	placementDecisionConflicting = "conflicting"

	nodeCandidateValidationValid                   = "valid"
	nodeCandidateValidationMissingKubernetesNode   = "missing_k8s_node"
	nodeCandidateValidationTombstonedInventoryNode = "tombstoned_inventory_node"
	nodeCandidateValidationTopologyIncompatible    = "topology_incompatible"
	nodeCandidateValidationInventoryLookupFailed   = "inventory_lookup_failed"
	nodeCandidateValidationKubernetesLookupFailed  = "kubernetes_lookup_failed"
	nodeCandidateValidationUnschedulableK8sNode    = "unschedulable_k8s_node"
	nodeCandidateValidationNotReadyK8sNode         = "not_ready_k8s_node"
	nodeCandidateValidationUntoleratedTaint        = "untolerated_taint"
)

type explicitNodePlacement struct {
	RequiredNode           string
	RequiredNodeSource     string
	RequiredNodeUntil      *time.Time
	RequiredNodeExpired    bool
	PreferredNode          string
	PreferredNodeSource    string
	PlacementReason        string
	LegacyPreferredNode    string
	Warnings               []string
	RequiredNodeParseError error
	ExplicitPreferredNode  string
}

type nodeCandidateValidation struct {
	Node     string
	Hostname string
	Status   string
	Message  string
}

func (v nodeCandidateValidation) Valid() bool {
	return strings.TrimSpace(v.Status) == nodeCandidateValidationValid
}

func (v nodeCandidateValidation) SchedulerUnavailable() bool {
	switch strings.TrimSpace(v.Status) {
	case nodeCandidateValidationUnschedulableK8sNode, nodeCandidateValidationNotReadyK8sNode, nodeCandidateValidationUntoleratedTaint:
		return true
	default:
		return false
	}
}

func hasManualNodeTargetingAnnotations(runtimeCtx *VolumeRuntimeContext) bool {
	if runtimeCtx == nil {
		return false
	}
	for _, annotations := range []map[string]string{runtimeCtx.PVAnnotations, runtimeCtx.PVCAnnotations} {
		if strings.TrimSpace(annotations[annotationRequiredNode]) != "" {
			return true
		}
		if strings.TrimSpace(annotations[annotationPreferredNode]) != "" {
			return true
		}
		if strings.TrimSpace(annotations[annotationRequiredNodeUntil]) != "" {
			return true
		}
		if strings.TrimSpace(annotations[annotationPlacementReason]) != "" {
			return true
		}
	}
	return false
}

func explicitNodePlacementForRuntimeContext(runtimeCtx *VolumeRuntimeContext) explicitNodePlacement {
	placement := explicitNodePlacement{
		PlacementReason: strings.TrimSpace(firstNonEmpty(
			annotationValue(runtimeCtx, annotationPlacementReason, "pv"),
			annotationValue(runtimeCtx, annotationPlacementReason, "pvc"),
		)),
	}
	if runtimeCtx == nil {
		return placement
	}

	pvRequired := annotationValue(runtimeCtx, annotationRequiredNode, "pv")
	pvcRequired := annotationValue(runtimeCtx, annotationRequiredNode, "pvc")
	switch {
	case pvRequired != "":
		placement.RequiredNode = pvRequired
		placement.RequiredNodeSource = placementSourcePVRequiredNode
		if pvcRequired != "" && pvcRequired != pvRequired {
			placement.Warnings = append(placement.Warnings, fmt.Sprintf("PVC required-node %q is ignored because PV required-node %q takes precedence", pvcRequired, pvRequired))
		}
	case pvcRequired != "":
		placement.RequiredNode = pvcRequired
		placement.RequiredNodeSource = placementSourcePVCRequiredNode
	}

	if placement.RequiredNode != "" {
		rawUntil := strings.TrimSpace(firstNonEmpty(
			requiredNodeUntilForScope(runtimeCtx, placement.RequiredNodeSource),
			annotationValue(runtimeCtx, annotationRequiredNodeUntil, "pv"),
			annotationValue(runtimeCtx, annotationRequiredNodeUntil, "pvc"),
		))
		if rawUntil != "" {
			until, err := time.Parse(time.RFC3339, rawUntil)
			if err != nil {
				placement.RequiredNodeParseError = fmt.Errorf("invalid %s annotation %q: %w", annotationRequiredNodeUntil, rawUntil, err)
				return placement
			}
			expiry := until.UTC()
			placement.RequiredNodeUntil = &expiry
			if expiry.Before(time.Now().UTC()) {
				placement.RequiredNodeExpired = true
			}
		}
	}

	pvPreferred := annotationValue(runtimeCtx, annotationPreferredNode, "pv")
	pvcPreferred := annotationValue(runtimeCtx, annotationPreferredNode, "pvc")
	switch {
	case pvPreferred != "":
		placement.PreferredNode = pvPreferred
		placement.ExplicitPreferredNode = pvPreferred
		placement.PreferredNodeSource = placementSourcePVPreferredNode
		if pvcPreferred != "" && pvcPreferred != pvPreferred {
			placement.Warnings = append(placement.Warnings, fmt.Sprintf("PVC preferred-node %q is ignored because PV preferred-node %q takes precedence", pvcPreferred, pvPreferred))
		}
	case pvcPreferred != "":
		placement.PreferredNode = pvcPreferred
		placement.ExplicitPreferredNode = pvcPreferred
		placement.PreferredNodeSource = placementSourcePVCPreferredNode
	}

	if placement.PreferredNode == "" {
		legacyPreferred := annotationValue(runtimeCtx, annotationPreferredLastNode, "pv")
		if legacyPreferred != "" {
			placement.LegacyPreferredNode = legacyPreferred
			placement.PreferredNode = legacyPreferred
			placement.PreferredNodeSource = placementSourceLegacyPreferredLastNode
			placement.Warnings = append(placement.Warnings, fmt.Sprintf("PV annotation %s is deprecated and will be ignored in v0.6.0; use %s instead", annotationPreferredLastNode, annotationPreferredNode))
		}
	}

	return placement
}

func requiredNodeUntilForScope(runtimeCtx *VolumeRuntimeContext, source string) string {
	switch source {
	case placementSourcePVRequiredNode:
		return annotationValue(runtimeCtx, annotationRequiredNodeUntil, "pv")
	case placementSourcePVCRequiredNode:
		return annotationValue(runtimeCtx, annotationRequiredNodeUntil, "pvc")
	default:
		return ""
	}
}

func annotationValue(runtimeCtx *VolumeRuntimeContext, key, scope string) string {
	if runtimeCtx == nil {
		return ""
	}
	switch scope {
	case "pv":
		return strings.TrimSpace(runtimeCtx.PVAnnotations[key])
	case "pvc":
		return strings.TrimSpace(runtimeCtx.PVCAnnotations[key])
	default:
		return ""
	}
}

func volumeRuntimeContextFromPVAndPVC(pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim) *VolumeRuntimeContext {
	if pv == nil {
		return nil
	}
	runtimeCtx := &VolumeRuntimeContext{
		PVName:        pv.Name,
		PVAnnotations: cloneStringMap(pv.Annotations),
		AccessModes:   append([]corev1.PersistentVolumeAccessMode(nil), pv.Spec.AccessModes...),
	}
	runtimeCtx.Backend = strings.TrimSpace(runtimeCtx.PVAnnotations[annotationBackend])
	if rawDatastoreID := strings.TrimSpace(runtimeCtx.PVAnnotations[annotationDatastoreID]); rawDatastoreID != "" {
		if parsed, err := strconv.Atoi(rawDatastoreID); err == nil {
			runtimeCtx.DatastoreID = parsed
		}
	}
	runtimeCtx.RestartMode = strings.TrimSpace(runtimeCtx.PVAnnotations[annotationRestartOpt])
	if rawGrace := strings.TrimSpace(runtimeCtx.PVAnnotations[annotationDetachGrace]); rawGrace != "" {
		if parsed, err := strconv.Atoi(rawGrace); err == nil {
			runtimeCtx.DetachGraceHint = parsed
		}
	}
	if pvc != nil {
		runtimeCtx.PVCNamespace = pvc.Namespace
		runtimeCtx.PVCName = pvc.Name
		runtimeCtx.PVCAnnotations = cloneStringMap(pvc.Annotations)
		if runtimeCtx.RestartMode == "" {
			runtimeCtx.RestartMode = strings.TrimSpace(runtimeCtx.PVCAnnotations[annotationRestartOpt])
		}
		if runtimeCtx.DetachGraceHint == 0 {
			if rawGrace := strings.TrimSpace(runtimeCtx.PVCAnnotations[annotationDetachGrace]); rawGrace != "" {
				if parsed, err := strconv.Atoi(rawGrace); err == nil {
					runtimeCtx.DetachGraceHint = parsed
				}
			}
		}
	} else if pv.Spec.ClaimRef != nil {
		runtimeCtx.PVCNamespace = pv.Spec.ClaimRef.Namespace
		runtimeCtx.PVCName = pv.Spec.ClaimRef.Name
	}
	return runtimeCtx
}

func (r *KubeRuntime) GetNode(ctx context.Context, nodeName string) (*corev1.Node, error) {
	if r == nil || !r.enabled {
		return nil, fmt.Errorf("kubernetes runtime is not enabled")
	}
	nodeName = strings.TrimSpace(nodeName)
	if nodeName == "" {
		return nil, fmt.Errorf("node name is required")
	}
	return r.client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
}

func (r *KubeRuntime) SelectedNodeForPVC(ctx context.Context, namespace, name, expectedUID string) (string, error) {
	if r == nil || !r.enabled {
		return "", fmt.Errorf("kubernetes runtime is not enabled")
	}
	namespace = strings.TrimSpace(namespace)
	name = strings.TrimSpace(name)
	if namespace == "" || name == "" {
		return "", nil
	}
	pvc, err := r.client.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return "", err
	}
	if !pvc.DeletionTimestamp.IsZero() || (expectedUID != "" && expectedUID != string(pvc.UID)) {
		return "", fmt.Errorf("claim incarnation is unverified")
	}
	value, selected := pvc.Annotations[annotationSelectedNode]
	if selected && (value == "" || value != strings.TrimSpace(value)) {
		return "", fmt.Errorf("claim has an invalid selected node annotation")
	}
	return value, nil
}

func (r *KubeRuntime) CompatibleSystemDatastoresForRuntimeContext(ctx context.Context, runtimeCtx *VolumeRuntimeContext) ([]string, string, error) {
	if runtimeCtx == nil {
		return nil, "", nil
	}
	if !strings.EqualFold(strings.TrimSpace(runtimeCtx.Backend), "local") {
		return nil, "non-local backend is not topology restricted", nil
	}
	if runtimeCtx.DatastoreID == 0 {
		raw := strings.TrimSpace(runtimeCtx.PVAnnotations[annotationDatastoreID])
		if id, err := strconv.Atoi(raw); err != nil || id != 0 {
			return nil, "", fmt.Errorf("missing datastore-id annotation")
		}
	}
	return r.compatibleSystemDatastoresForDatastore(ctx, runtimeCtx.DatastoreID)
}

func (r *KubeRuntime) compatibleSystemDatastoresForDatastore(ctx context.Context, datastoreID int) ([]string, string, error) {
	if r == nil || !r.enabled {
		return nil, "", fmt.Errorf("kubernetes runtime is not enabled")
	}
	if r.inventoryClient == nil {
		return nil, "", fmt.Errorf("inventory runtime is not enabled")
	}
	if datastoreID < 0 {
		return nil, "", fmt.Errorf("datastore id is required")
	}
	datastore, err := r.OpenNebulaDatastoreByID(ctx, datastoreID)
	if err != nil {
		return nil, "", err
	}
	if strings.EqualFold(strings.TrimSpace(datastore.Status.Backend), "cephfs") {
		return nil, "shared filesystem datastores are node-agnostic", nil
	}
	if len(datastore.Status.OpenNebula.CompatibleSystemDatastores) == 0 {
		return nil, fmt.Sprintf("datastore %d does not report compatible system datastores", datastoreID), nil
	}
	values := make([]string, 0, len(datastore.Status.OpenNebula.CompatibleSystemDatastores))
	for _, id := range datastore.Status.OpenNebula.CompatibleSystemDatastores {
		if id < 0 {
			continue
		}
		values = append(values, strconv.Itoa(id))
	}
	sort.Strings(values)
	return values, "", nil
}

func (r *KubeRuntime) NodeSystemDatastore(ctx context.Context, nodeName string) (string, error) {
	if r == nil || !r.enabled {
		return "", fmt.Errorf("kubernetes runtime is not enabled")
	}
	node, err := r.GetNode(ctx, nodeName)
	if err != nil {
		return "", err
	}
	if !node.DeletionTimestamp.IsZero() {
		return "", fmt.Errorf("node %s is terminating", nodeName)
	}
	if _, conflict := node.Labels[inventoryv1alpha1.NodeSystemDatastoreConflictLabel]; conflict {
		return "", fmt.Errorf("node %s: %w", nodeName, errNodeSystemDatastoreConflict)
	}
	if value := node.Labels[topologySystemDSLabel]; value != "" {
		if _, ok := parseSystemDatastoreTopologyID(value); !ok {
			return "", fmt.Errorf("node %s reports an invalid system datastore label", nodeName)
		}
		return value, nil
	}
	if r.inventoryClient == nil {
		return "", nil
	}
	openNebulaNode := &inventoryv1alpha1.OpenNebulaNode{}
	if err := r.inventoryClient.Get(ctx, types.NamespacedName{Name: nodeName}, openNebulaNode); err != nil {
		if apierrors.IsNotFound(err) {
			return "", nil
		}
		return "", err
	}
	if uid := openNebulaNode.Status.Kubernetes.UID; uid == "" || uid != string(node.UID) || !openNebulaNode.DeletionTimestamp.IsZero() {
		return "", fmt.Errorf("inventory topology for node %s does not match its current UID", nodeName)
	}
	if value := openNebulaNode.Status.Storage.TopologySystemDatastore; value != "" {
		if _, ok := parseSystemDatastoreTopologyID(value); !ok {
			return "", fmt.Errorf("inventory for node %s reports an invalid system datastore topology value", nodeName)
		}
		return value, nil
	}
	if id := openNebulaNode.Status.OpenNebula.SystemDatastoreID; id != nil && *id >= 0 {
		return strconv.Itoa(*id), nil
	}
	return "", nil
}

func (r *KubeRuntime) ValidateManualNodeTarget(ctx context.Context, runtimeCtx *VolumeRuntimeContext, nodeName, targetKind string) error {
	validation := r.inspectNodeCandidate(ctx, runtimeCtx, nodeName, targetKind)
	if validation.Valid() {
		return nil
	}
	if strings.TrimSpace(validation.Message) == "" {
		return fmt.Errorf("%s %s is invalid", targetKind, nodeName)
	}
	return fmt.Errorf("%s", validation.Message)
}

func (r *KubeRuntime) inspectNodeCandidate(ctx context.Context, runtimeCtx *VolumeRuntimeContext, nodeName, targetKind string) nodeCandidateValidation {
	validation := nodeCandidateValidation{
		Node:   strings.TrimSpace(nodeName),
		Status: nodeCandidateValidationValid,
	}
	if r == nil || !r.enabled {
		validation.Status = nodeCandidateValidationKubernetesLookupFailed
		validation.Message = "kubernetes runtime is not enabled"
		return validation
	}
	if validation.Node == "" {
		validation.Status = nodeCandidateValidationMissingKubernetesNode
		validation.Message = fmt.Sprintf("%s is empty", targetKind)
		return validation
	}

	node, err := r.GetNode(ctx, validation.Node)
	if err != nil {
		if apierrors.IsNotFound(err) {
			validation.Status = nodeCandidateValidationMissingKubernetesNode
			validation.Message = fmt.Sprintf("%s %s does not exist in Kubernetes", targetKind, validation.Node)
			return validation
		}
		validation.Status = nodeCandidateValidationKubernetesLookupFailed
		validation.Message = fmt.Sprintf("failed to look up %s %s in Kubernetes: %v", targetKind, validation.Node, err)
		return validation
	}
	validation.Hostname = strings.TrimSpace(node.Labels[corev1.LabelHostname])
	if validation.Hostname == "" {
		validation.Hostname = validation.Node
	}

	if r.inventoryClient != nil {
		openNebulaNode, err := r.OpenNebulaNode(ctx, validation.Node)
		if err != nil {
			if apierrors.IsNotFound(err) {
				validation.Status = nodeCandidateValidationTombstonedInventoryNode
				validation.Message = fmt.Sprintf("%s %s is missing from OpenNebula inventory", targetKind, validation.Node)
				return validation
			}
			validation.Status = nodeCandidateValidationInventoryLookupFailed
			validation.Message = fmt.Sprintf("failed to look up %s %s in OpenNebula inventory: %v", targetKind, validation.Node, err)
			return validation
		}
		if strings.EqualFold(strings.TrimSpace(openNebulaNode.Status.Phase), inventoryv1alpha1.NodePhaseNotFound) {
			validation.Status = nodeCandidateValidationTombstonedInventoryNode
			validation.Message = fmt.Sprintf("%s %s is tombstoned in OpenNebula inventory", targetKind, validation.Node)
			return validation
		}
	}

	if r.inventoryClient == nil {
		return validation
	}

	compatibleSystemDatastores, reason, err := r.CompatibleSystemDatastoresForRuntimeContext(ctx, runtimeCtx)
	if err != nil {
		validation.Status = nodeCandidateValidationInventoryLookupFailed
		validation.Message = fmt.Sprintf("failed to resolve compatible system datastores for %s %s: %v", targetKind, validation.Node, err)
		return validation
	}
	if len(compatibleSystemDatastores) == 0 {
		return validation
	}
	nodeSystemDatastore, err := r.NodeSystemDatastore(ctx, validation.Node)
	if err != nil {
		validation.Status = nodeCandidateValidationInventoryLookupFailed
		validation.Message = fmt.Sprintf("failed to resolve system datastore for %s %s: %v", targetKind, validation.Node, err)
		return validation
	}
	if strings.TrimSpace(nodeSystemDatastore) == "" {
		validation.Status = nodeCandidateValidationTopologyIncompatible
		validation.Message = fmt.Sprintf("%s %s does not report topology system datastore compatibility (%s)", targetKind, validation.Node, reason)
		return validation
	}
	if !containsString(compatibleSystemDatastores, nodeSystemDatastore) {
		validation.Status = nodeCandidateValidationTopologyIncompatible
		validation.Message = fmt.Sprintf("%s %s is incompatible with compatible system datastores %v (node system datastore=%s)", targetKind, validation.Node, compatibleSystemDatastores, nodeSystemDatastore)
		return validation
	}
	return validation
}

func (r *KubeRuntime) inspectNodeSchedulingReadiness(ctx context.Context, nodeName, targetKind string) nodeCandidateValidation {
	validation := nodeCandidateValidation{
		Node:   strings.TrimSpace(nodeName),
		Status: nodeCandidateValidationValid,
	}
	if r == nil || !r.enabled {
		validation.Status = nodeCandidateValidationKubernetesLookupFailed
		validation.Message = "kubernetes runtime is not enabled"
		return validation
	}
	if validation.Node == "" {
		validation.Status = nodeCandidateValidationMissingKubernetesNode
		validation.Message = fmt.Sprintf("%s is empty", targetKind)
		return validation
	}
	node, err := r.GetNode(ctx, validation.Node)
	if err != nil {
		if apierrors.IsNotFound(err) {
			validation.Status = nodeCandidateValidationMissingKubernetesNode
			validation.Message = fmt.Sprintf("%s %s does not exist in Kubernetes", targetKind, validation.Node)
			return validation
		}
		validation.Status = nodeCandidateValidationKubernetesLookupFailed
		validation.Message = fmt.Sprintf("failed to look up %s %s in Kubernetes: %v", targetKind, validation.Node, err)
		return validation
	}
	return nodeSchedulingValidation(node, nil, validation.Node, targetKind)
}

func nodeSchedulingValidation(node *corev1.Node, pod *corev1.Pod, nodeName, targetKind string) nodeCandidateValidation {
	validation := nodeCandidateValidation{
		Node:   strings.TrimSpace(nodeName),
		Status: nodeCandidateValidationValid,
	}
	if node != nil {
		if validation.Node == "" {
			validation.Node = strings.TrimSpace(node.Name)
		}
		validation.Hostname = strings.TrimSpace(node.Labels[corev1.LabelHostname])
	}
	if validation.Node == "" {
		validation.Status = nodeCandidateValidationMissingKubernetesNode
		validation.Message = fmt.Sprintf("%s is empty", targetKind)
		return validation
	}
	if node == nil {
		validation.Status = nodeCandidateValidationMissingKubernetesNode
		validation.Message = fmt.Sprintf("%s %s does not exist in Kubernetes", targetKind, validation.Node)
		return validation
	}
	if validation.Hostname == "" {
		validation.Hostname = validation.Node
	}
	if node.Spec.Unschedulable {
		validation.Status = nodeCandidateValidationUnschedulableK8sNode
		validation.Message = fmt.Sprintf("%s %s is marked unschedulable", targetKind, validation.Node)
		return validation
	}
	if status, reason := nodeReadyConditionStatus(node); status != corev1.ConditionTrue {
		validation.Status = nodeCandidateValidationNotReadyK8sNode
		if strings.TrimSpace(reason) != "" {
			validation.Message = fmt.Sprintf("%s %s is not Ready (%s: %s)", targetKind, validation.Node, status, reason)
		} else {
			validation.Message = fmt.Sprintf("%s %s is not Ready (%s)", targetKind, validation.Node, status)
		}
		return validation
	}
	if pod != nil {
		for _, taint := range node.Spec.Taints {
			if taint.Effect != corev1.TaintEffectNoSchedule && taint.Effect != corev1.TaintEffectNoExecute {
				continue
			}
			if podToleratesTaint(pod, taint) {
				continue
			}
			validation.Status = nodeCandidateValidationUntoleratedTaint
			validation.Message = fmt.Sprintf("%s %s has untolerated taint %s=%s:%s", targetKind, validation.Node, taint.Key, taint.Value, taint.Effect)
			return validation
		}
	}
	return validation
}

func nodeReadyConditionStatus(node *corev1.Node) (corev1.ConditionStatus, string) {
	if node == nil {
		return corev1.ConditionUnknown, "node missing"
	}
	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeReady {
			return condition.Status, firstNonEmpty(condition.Reason, condition.Message)
		}
	}
	return corev1.ConditionUnknown, "Ready condition missing"
}

func podToleratesTaint(pod *corev1.Pod, taint corev1.Taint) bool {
	if pod == nil {
		return false
	}
	for _, toleration := range pod.Spec.Tolerations {
		if toleration.ToleratesTaint(klog.Background(), &taint, false) {
			return true
		}
	}
	return false
}

func historicalOwnershipSchedulerWarning(validation nodeCandidateValidation) string {
	if strings.TrimSpace(validation.Message) == "" {
		return fmt.Sprintf("historical ownership required-node was ignored: %s", strings.TrimSpace(validation.Status))
	}
	return fmt.Sprintf("historical ownership required-node was ignored: %s", validation.Message)
}

func softPlacementWarning(source string, validation nodeCandidateValidation) string {
	switch strings.TrimSpace(source) {
	case placementSourcePVPreferredNode, placementSourcePVCPreferredNode:
		return fmt.Sprintf("soft preferred-node was ignored: %s", validation.Message)
	case placementSourceLegacyPreferredLastNode:
		return fmt.Sprintf("soft preferred-last-node was ignored: %s", validation.Message)
	case placementSourceLastAttachedNode:
		return fmt.Sprintf("historical last-attached-node was ignored: %s", validation.Message)
	default:
		return fmt.Sprintf("soft placement hint was ignored: %s", validation.Message)
	}
}

func maintenanceHintWarning(source string, validation nodeCandidateValidation) string {
	switch strings.TrimSpace(source) {
	case placementSourcePVRequiredNode, placementSourcePVCRequiredNode:
		return fmt.Sprintf("maintenance ignored required-node hint: %s", validation.Message)
	case placementSourcePVPreferredNode, placementSourcePVCPreferredNode:
		return fmt.Sprintf("maintenance ignored preferred-node hint: %s", validation.Message)
	case placementSourceLegacyPreferredLastNode:
		return fmt.Sprintf("maintenance ignored preferred-last-node hint: %s", validation.Message)
	case placementSourceLastAttachedNode:
		return fmt.Sprintf("maintenance ignored historical last-attached-node hint: %s", validation.Message)
	case protectionSourceStickyReuse, protectionSourceExplicitMaintenance:
		return fmt.Sprintf("maintenance ignored sticky attachment hint: %s", validation.Message)
	case "live_attachment":
		return fmt.Sprintf("maintenance ignored live attachment hint: %s", validation.Message)
	default:
		return fmt.Sprintf("maintenance ignored node hint: %s", validation.Message)
	}
}

func placementSourceTargetKind(source string) string {
	switch strings.TrimSpace(source) {
	case placementSourcePVRequiredNode, placementSourcePVCRequiredNode:
		return "required-node"
	case placementSourcePVPreferredNode, placementSourcePVCPreferredNode:
		return "preferred-node"
	case placementSourceLegacyPreferredLastNode:
		return "preferred-last-node"
	case placementSourceLastAttachedNode:
		return "last-attached-node"
	default:
		return "node"
	}
}

func softPlacementMetricReason(status string) string {
	status = strings.TrimSpace(status)
	if status == "" {
		status = "unknown"
	}
	return "stale_soft_placement_" + status
}

func containsString(values []string, target string) bool {
	target = strings.TrimSpace(target)
	for _, value := range values {
		if strings.TrimSpace(value) == target {
			return true
		}
	}
	return false
}
