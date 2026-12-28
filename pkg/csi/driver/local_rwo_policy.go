package driver

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"k8s.io/klog/v2"
)

const (
	repairClassificationMissingImageRecord         = "missing_image_record"
	repairClassificationHistoricalNodeTombstone    = "historical_node_tombstone"
	repairClassificationProviderLookupInconsistent = "provider_lookup_inconsistent"
	repairClassificationWrongDeviceIdentity        = "wrong_device_identity"
	repairClassificationRuntimeAttachUnconfirmed   = "same_node_runtime_attach_unconfirmed"

	queueReasonDesiredStateChanged    = "desired_state_changed"
	queueReasonVolumeParked           = "volume_parked"
	queueReasonNodeTombstoned         = "node_tombstoned"
	queueReasonSameNodeReuseRequired  = "same_node_reuse_required"
	queueReasonVolumeQuarantined      = "volume_quarantined"
	queueReasonRepairRequired         = "repair_required"
	queueReasonRecoveryControlInvalid = "recovery_control_invalid"
	queueReasonManualRecoveryAdopted  = "manual_recovery_adopted"

	protectionReasonMaintenance          = "maintenance_cross_node_blocked"
	protectionReasonAutomaticMaintenance = "automatic_maintenance_cross_node_blocked"
	protectionReasonManualRequiredNode   = "manual_required_node"
	protectionReasonSticky               = "same_node_reuse_required"
	protectionReasonLocalDevice          = "local_device_recovery_active"
	protectionReasonHistory              = "historical_ownership_active"

	protectionSourceExplicitRequiredNode  = "explicit_required_node"
	protectionSourceExplicitPreferredNode = "explicit_preferred_node"
	protectionSourceExplicitMaintenance   = "explicit_maintenance"
	protectionSourceAutomaticMaintenance  = "automatic_maintenance"
	protectionSourceStickyReuse           = "sticky_reuse"
	protectionSourceLocalDeviceRecovery   = "local_device_recovery"
	protectionSourceHistoricalOwnership   = "historical_ownership"

	protectionTriggerDrainInProgress            = "drain_in_progress"
	protectionTriggerNodeUnschedulable          = "node_unschedulable"
	protectionTriggerNodeNotReady               = "node_not_ready"
	protectionTriggerControllerInferredSameNode = "controller_inferred_same_node_protection"
)

type LocalRWOProtectionDecision struct {
	Protected                   bool
	RequiredNode                string
	PreferredNode               string
	Reason                      string
	Source                      string
	PlacementSource             string
	PlacementDecision           string
	PlacementReason             string
	AutomaticTrigger            string
	Message                     string
	RuntimeContext              *VolumeRuntimeContext
	History                     VolumeHistoryRecord
	OverrideUsed                bool
	OverrideExpiresAt           time.Time
	Invalid                     bool
	ExplicitRequiredNode        string
	ExplicitRequiredNodeUntil   *time.Time
	ExplicitRequiredNodeExpired bool
	ExplicitPreferredNode       string
	LegacyPreferredNode         string
	InferredRequiredNode        string
	InferredReason              string
	InferredSource              string
	Warnings                    []string
}

type runtimeContextContextKey struct{}

func withRuntimeContext(ctx context.Context, runtimeCtx *VolumeRuntimeContext) context.Context {
	if ctx == nil || runtimeCtx == nil {
		return ctx
	}
	return context.WithValue(ctx, runtimeContextContextKey{}, runtimeCtx)
}

func runtimeContextFromContext(ctx context.Context) (*VolumeRuntimeContext, bool) {
	if ctx == nil {
		return nil, false
	}
	runtimeCtx, ok := ctx.Value(runtimeContextContextKey{}).(*VolumeRuntimeContext)
	return runtimeCtx, ok && runtimeCtx != nil
}

func (d LocalRWOProtectionDecision) crossNodeMoveOverride(targetNode string) bool {
	if !d.OverrideUsed {
		return false
	}
	ownerNode := strings.TrimSpace(firstNonEmpty(d.InferredRequiredNode, d.RequiredNode))
	targetNode = strings.TrimSpace(targetNode)
	if ownerNode == "" || targetNode == "" {
		return true
	}
	return targetNode != ownerNode
}

func (s *ControllerServer) localRWOProtectionDecision(ctx context.Context, volumeID, requestedNode string) (LocalRWOProtectionDecision, error) {
	return s.localRWOProtectionProjection(ctx, volumeID, requestedNode, nil, true, false)
}

func (s *ControllerServer) localRWOProtectionProjection(ctx context.Context, volumeID, requestedNode string, runtimeCtx *VolumeRuntimeContext, persist, ignoreExpiredSticky bool) (LocalRWOProtectionDecision, error) {
	decision := LocalRWOProtectionDecision{}
	if s == nil || s.driver == nil {
		return decision, nil
	}

	if runtimeCtx == nil {
		if ctxRuntime, ok := runtimeContextFromContext(ctx); ok && ctxRuntime != nil {
			runtimeCtx = ctxRuntime
		}
	}
	if runtimeCtx == nil && s.driver.kubeRuntime != nil && s.driver.kubeRuntime.enabled {
		if resolved, err := s.driver.kubeRuntime.ResolveVolumeRuntimeContext(ctx, volumeID); err == nil {
			runtimeCtx = resolved
		}
	}
	decision.RuntimeContext = runtimeCtx

	history := s.currentVolumeHistory(volumeID)
	if localRWOHistoryRuntimeContextDegraded(runtimeCtx) {
		history = s.refreshVolumeHistory(ctx, volumeID)
	}
	if history.PendingPublishMove == nil && !volumeHistoryHasObservedSuccess(history) {
		if persist {
			history = s.bootstrapVolumeHistoryEvidence(ctx, volumeID, runtimeCtx, history)
		} else if seed, ok := buildVolumeHistoryBootstrapEvidence(ctx, s.driver.kubeRuntime, volumeID, runtimeCtx); ok {
			mergeVolumeHistoryBootstrap(&history, seed)
			normalizeVolumeHistoryRecord(&history)
		}
	}
	decision.History = history

	explicitPlacement := explicitNodePlacementForRuntimeContext(runtimeCtx)
	decision.ExplicitRequiredNode = explicitPlacement.RequiredNode
	decision.ExplicitRequiredNodeUntil = explicitPlacement.RequiredNodeUntil
	decision.ExplicitRequiredNodeExpired = explicitPlacement.RequiredNodeExpired
	decision.ExplicitPreferredNode = explicitPlacement.ExplicitPreferredNode
	decision.LegacyPreferredNode = explicitPlacement.LegacyPreferredNode
	decision.PlacementReason = explicitPlacement.PlacementReason
	decision.Warnings = append(decision.Warnings, explicitPlacement.Warnings...)

	eligible := runtimeContextEligibleForMaintenance(runtimeCtx, volumeID) || strings.EqualFold(strings.TrimSpace(history.Backend), "local")
	if !eligible {
		if hasManualNodeTargetingAnnotations(runtimeCtx) {
			decision.PlacementDecision = placementDecisionIgnored
			decision.Message = fmt.Sprintf("manual node targeting annotations are ignored for non-local or shared volume %s", volumeID)
		}
		return decision, nil
	}

	inferredRequiredNode, inferredReason, inferredSource, automaticTrigger, err := s.inferredLocalRWORequiredNode(ctx, volumeID, runtimeCtx, history, ignoreExpiredSticky)
	if err != nil {
		return decision, err
	}
	decision.InferredRequiredNode = inferredRequiredNode
	decision.InferredReason = inferredReason
	decision.InferredSource = inferredSource
	decision.AutomaticTrigger = automaticTrigger

	if explicitPlacement.RequiredNodeParseError != nil {
		decision.Invalid = true
		decision.PlacementDecision = placementDecisionInvalid
		decision.Message = explicitPlacement.RequiredNodeParseError.Error()
		return decision, nil
	}
	if explicitPlacement.RequiredNodeExpired {
		decision.Warnings = append(decision.Warnings, fmt.Sprintf("explicit required-node %q expired at %s", explicitPlacement.RequiredNode, explicitPlacement.RequiredNodeUntil.Format(time.RFC3339)))
	}

	if explicitPlacement.RequiredNode != "" && !explicitPlacement.RequiredNodeExpired {
		if s.driver.kubeRuntime == nil || !s.driver.kubeRuntime.enabled {
			decision.Invalid = true
			decision.PlacementDecision = placementDecisionInvalid
			decision.Message = "kubernetes runtime is not enabled for manual node targeting validation"
			return decision, nil
		}
		if err := s.driver.kubeRuntime.ValidateManualNodeTarget(ctx, runtimeCtx, explicitPlacement.RequiredNode, "required-node"); err != nil {
			decision.Invalid = true
			decision.PlacementDecision = placementDecisionInvalid
			decision.Message = err.Error()
			return decision, nil
		}
		if inferredRequiredNode != "" && inferredRequiredNode != explicitPlacement.RequiredNode {
			if deadline, ok := crossNodeOverrideDeadline(runtimeCtx); ok && deadline.After(time.Now().UTC()) {
				decision.OverrideUsed = true
				decision.OverrideExpiresAt = deadline
			} else {
				decision.Invalid = true
				decision.PlacementDecision = placementDecisionConflicting
				decision.Message = fmt.Sprintf("explicit required-node %s conflicts with protected node %s for local RWO volume %s; use %s to authorize a bounded cross-node move", explicitPlacement.RequiredNode, inferredRequiredNode, volumeID, annotationAllowCrossNodeUntil)
				return decision, nil
			}
		}
		decision.Protected = true
		decision.RequiredNode = explicitPlacement.RequiredNode
		decision.Reason = protectionReasonManualRequiredNode
		decision.Source = protectionSourceExplicitRequiredNode
		decision.PlacementSource = explicitPlacement.RequiredNodeSource
		decision.PlacementDecision = placementDecisionRequired
		if strings.TrimSpace(requestedNode) == "" || strings.TrimSpace(requestedNode) == explicitPlacement.RequiredNode {
			return decision, nil
		}
		decision.Message = localRWOProtectionMessage(volumeID, requestedNode, explicitPlacement.RequiredNode, decision)
		return decision, nil
	}

	if inferredRequiredNode != "" {
		if inferredSource == protectionSourceHistoricalOwnership && strings.TrimSpace(requestedNode) != "" && strings.TrimSpace(requestedNode) != strings.TrimSpace(inferredRequiredNode) && s.driver.kubeRuntime != nil && s.driver.kubeRuntime.enabled {
			validation := s.driver.kubeRuntime.inspectNodeSchedulingReadiness(ctx, inferredRequiredNode, "historical owner")
			if validation.SchedulerUnavailable() {
				decision.PlacementDecision = placementDecisionIgnored
				decision.Message = historicalOwnershipSchedulerWarning(validation)
				decision.Warnings = append(decision.Warnings, decision.Message)
				return decision, nil
			}
		}
		decision.Protected = true
		decision.RequiredNode = inferredRequiredNode
		decision.Reason = inferredReason
		decision.Source = inferredSource
		decision.PlacementSource = inferredSource
		decision.PlacementDecision = placementDecisionRequired
		if strings.TrimSpace(requestedNode) != "" {
			if deadline, ok := crossNodeOverrideDeadline(runtimeCtx); ok && deadline.After(time.Now().UTC()) {
				decision.OverrideUsed = true
				decision.OverrideExpiresAt = deadline
			}
		}
		if strings.TrimSpace(requestedNode) == "" || strings.TrimSpace(requestedNode) == inferredRequiredNode {
			return decision, nil
		}
		if decision.OverrideUsed {
			decision.Message = fmt.Sprintf("allowing protected cross-node attach for local RWO volume %s from %s to %s until %s because override annotation %s is active", volumeID, inferredRequiredNode, requestedNode, decision.OverrideExpiresAt.Format(time.RFC3339), annotationAllowCrossNodeUntil)
			return decision, nil
		}
		decision.Message = localRWOProtectionMessage(volumeID, requestedNode, inferredRequiredNode, decision)
		return decision, nil
	}

	if explicitPlacement.PreferredNode != "" {
		decision.PlacementReason = firstNonEmpty(explicitPlacement.PlacementReason, decision.PlacementReason)
		if s.driver.kubeRuntime == nil || !s.driver.kubeRuntime.enabled {
			decision.Warnings = append(decision.Warnings, "manual preferred-node was ignored because kubernetes runtime is not enabled")
		} else if validation := s.driver.kubeRuntime.inspectNodeCandidate(ctx, runtimeCtx, explicitPlacement.PreferredNode, "preferred-node"); !validation.Valid() {
			decision.Warnings = append(decision.Warnings, softPlacementWarning(explicitPlacement.PreferredNodeSource, validation))
		} else {
			decision.PreferredNode = explicitPlacement.PreferredNode
			decision.Source = protectionSourceExplicitPreferredNode
			decision.PlacementSource = explicitPlacement.PreferredNodeSource
			decision.PlacementDecision = placementDecisionPreferred
			return decision, nil
		}
	}

	if historySupportsSameNodeProtection(history, runtimeCtx) {
		historicalNode := strings.TrimSpace(history.LastSuccessfulNodeName)
		if historicalNode != "" {
			if s.driver.kubeRuntime == nil || !s.driver.kubeRuntime.enabled {
				decision.PreferredNode = historicalNode
				decision.Source = protectionSourceHistoricalOwnership
				decision.PlacementSource = protectionSourceHistoricalOwnership
				decision.PlacementDecision = placementDecisionPreferred
			} else if validation := s.driver.kubeRuntime.inspectNodeCandidate(ctx, runtimeCtx, historicalNode, "historical owner"); !validation.Valid() {
				decision.PlacementDecision = placementDecisionIgnored
				decision.Warnings = append(decision.Warnings, softPlacementWarning(protectionSourceHistoricalOwnership, validation))
			} else if schedValidation := s.driver.kubeRuntime.inspectNodeSchedulingReadiness(ctx, historicalNode, "historical owner"); !schedValidation.Valid() {
				decision.PlacementDecision = placementDecisionIgnored
				decision.Warnings = append(decision.Warnings, softPlacementWarning(protectionSourceHistoricalOwnership, schedValidation))
			} else {
				decision.PreferredNode = historicalNode
				decision.Source = protectionSourceHistoricalOwnership
				decision.PlacementSource = protectionSourceHistoricalOwnership
				decision.PlacementDecision = placementDecisionPreferred
			}
		}
	}

	if decision.PreferredNode == "" && runtimeCtx != nil && strings.TrimSpace(runtimeCtx.PVAnnotations[annotationLastAttachedNode]) != "" {
		lastAttachedNode := strings.TrimSpace(runtimeCtx.PVAnnotations[annotationLastAttachedNode])
		if strings.TrimSpace(history.LastSuccessfulNodeName) != lastAttachedNode || !historySupportsSameNodeProtection(history, runtimeCtx) {
			if s.driver.kubeRuntime == nil || !s.driver.kubeRuntime.enabled {
				decision.PreferredNode = lastAttachedNode
				decision.PlacementSource = placementSourceLastAttachedNode
				decision.PlacementDecision = placementDecisionPreferred
			} else if validation := s.driver.kubeRuntime.inspectNodeCandidate(ctx, runtimeCtx, lastAttachedNode, "last-attached-node"); !validation.Valid() {
				decision.Warnings = append(decision.Warnings, softPlacementWarning(placementSourceLastAttachedNode, validation))
			} else {
				decision.PreferredNode = lastAttachedNode
				decision.PlacementSource = placementSourceLastAttachedNode
				decision.PlacementDecision = placementDecisionPreferred
			}
		}
	}
	if decision.PreferredNode == "" && explicitPlacement.LegacyPreferredNode != "" {
		if s.driver.kubeRuntime == nil || !s.driver.kubeRuntime.enabled {
			decision.PreferredNode = explicitPlacement.LegacyPreferredNode
			decision.PlacementSource = placementSourceLegacyPreferredLastNode
			decision.PlacementDecision = placementDecisionPreferred
		} else if validation := s.driver.kubeRuntime.inspectNodeCandidate(ctx, runtimeCtx, explicitPlacement.LegacyPreferredNode, "preferred-last-node"); !validation.Valid() {
			decision.Warnings = append(decision.Warnings, softPlacementWarning(placementSourceLegacyPreferredLastNode, validation))
		} else {
			decision.PreferredNode = explicitPlacement.LegacyPreferredNode
			decision.PlacementSource = placementSourceLegacyPreferredLastNode
			decision.PlacementDecision = placementDecisionPreferred
		}
	}
	return decision, nil
}

func localRWOHistoryRuntimeContextDegraded(runtimeCtx *VolumeRuntimeContext) bool {
	if runtimeCtx == nil {
		return true
	}
	if strings.TrimSpace(runtimeCtx.PVName) == "" {
		return true
	}
	return false
}

func (s *ControllerServer) inferredLocalRWORequiredNode(ctx context.Context, volumeID string, runtimeCtx *VolumeRuntimeContext, history VolumeHistoryRecord, ignoreExpiredSticky bool) (string, string, string, string, error) {
	requiredNode := ""
	reason := ""
	source := ""
	automaticTrigger := ""
	if state, ok := s.activeStickyAttachment(volumeID); ok && strings.TrimSpace(state.NodeID) != "" && (!ignoreExpiredSticky || state.ExpiresAt.IsZero() || state.ExpiresAt.After(time.Now().UTC())) {
		requiredNode = strings.TrimSpace(state.NodeID)
		reason = protectionReasonSticky
		source = protectionSourceStickyReuse
		if state.Reason == maintenanceStickyReason {
			reason = protectionReasonMaintenance
			source = protectionSourceExplicitMaintenance
		}
	}
	if requiredNode == "" {
		if report, ok, err := s.latestLocalDeviceReport(ctx, volumeID); err != nil {
			return "", "", "", "", err
		} else if ok && strings.TrimSpace(report.Node) != "" {
			requiredNode = strings.TrimSpace(report.Node)
			reason = protectionReasonLocalDevice
			source = protectionSourceLocalDeviceRecovery
		}
	}
	if requiredNode == "" && s.driver.maintenanceMode != nil && s.driver.maintenanceMode.Active() {
		requiredNode = maintenanceLastNodeForVolume(ctx, s.driver, runtimeCtx, volumeID)
		if requiredNode != "" {
			reason = protectionReasonMaintenance
			source = protectionSourceExplicitMaintenance
		}
	}
	if requiredNode == "" && historySupportsSameNodeProtection(history, runtimeCtx) {
		historicalNode := strings.TrimSpace(history.LastSuccessfulNodeName)
		if historicalNode != "" && s.driver.featureGates.LocalRWOAutoProtection && s.driver.kubeRuntime != nil && s.driver.kubeRuntime.enabled {
			if trigger, ok, err := s.driver.kubeRuntime.AutomaticMaintenanceTrigger(ctx, historicalNode); err == nil && ok {
				requiredNode = historicalNode
				reason = protectionReasonAutomaticMaintenance
				source = protectionSourceAutomaticMaintenance
				automaticTrigger = trigger
			} else if err != nil {
				// Fail closed when automatic maintenance node-health lookup fails.
				requiredNode = historicalNode
				reason = protectionReasonHistory
				source = protectionSourceHistoricalOwnership
				automaticTrigger = protectionTriggerControllerInferredSameNode
			}
		}
	}
	if requiredNode == "" {
		return "", "", "", "", nil
	}
	return requiredNode, reason, source, automaticTrigger, nil
}

func localRWOProtectionMessage(volumeID, requestedNode, requiredNode string, decision LocalRWOProtectionDecision) string {
	if strings.TrimSpace(decision.Source) == protectionSourceExplicitRequiredNode {
		return fmt.Sprintf(
			"manual local RWO required-node is active for volume %s: refusing publish to %s while required node is %s (%s source=%s)",
			volumeID,
			requestedNode,
			requiredNode,
			firstNonEmpty(decision.Reason, protectionReasonManualRequiredNode),
			firstNonEmpty(decision.PlacementSource, decision.Source),
		)
	}
	if strings.TrimSpace(decision.Source) == protectionSourceAutomaticMaintenance {
		return fmt.Sprintf(
			"automatic local RWO protection is active for volume %s: refusing cross-node attach to %s while protected node is %s (%s trigger=%s)",
			volumeID,
			requestedNode,
			requiredNode,
			firstNonEmpty(decision.Reason, protectionReasonAutomaticMaintenance),
			firstNonEmpty(decision.AutomaticTrigger, protectionTriggerControllerInferredSameNode),
		)
	}
	return fmt.Sprintf(
		"local RWO protection is active for volume %s: refusing cross-node attach to %s while protected node is %s (%s source=%s)",
		volumeID,
		requestedNode,
		requiredNode,
		firstNonEmpty(decision.Reason, protectionReasonHistory),
		firstNonEmpty(decision.Source, protectionSourceHistoricalOwnership),
	)
}

func crossNodeOverrideDeadline(runtimeCtx *VolumeRuntimeContext) (time.Time, bool) {
	if runtimeCtx == nil || runtimeCtx.PVAnnotations == nil {
		return time.Time{}, false
	}
	raw := strings.TrimSpace(runtimeCtx.PVAnnotations[annotationAllowCrossNodeUntil])
	if raw == "" {
		return time.Time{}, false
	}
	parsed, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, false
	}
	return parsed.UTC(), true
}

func (s *ControllerServer) activeStickyAttachment(volumeID string) (StickyAttachmentState, bool) {
	if s == nil || s.driver == nil || s.driver.stickyAttachments == nil {
		return StickyAttachmentState{}, false
	}
	return s.driver.stickyAttachments.Get(volumeID)
}

func (s *ControllerServer) latestLocalDeviceReport(ctx context.Context, volumeID string) (LocalDeviceMissingReport, bool, error) {
	if s == nil || s.driver == nil || s.driver.kubeRuntime == nil || !s.driver.kubeRuntime.enabled {
		return LocalDeviceMissingReport{}, false, nil
	}
	cm, err := s.driver.kubeRuntime.GetConfigMap(ctx, namespaceFromServiceAccount(), localDeviceStateConfigMapName)
	if apierrors.IsNotFound(err) {
		return LocalDeviceMissingReport{}, false, nil
	}
	if err != nil {
		return LocalDeviceMissingReport{}, false, attachmentEvidenceUnavailable("node device reports are unreadable", err)
	}
	var latest LocalDeviceMissingReport
	for key, raw := range cm.Data {
		unrelated, err := localDeviceReportRoutesElsewhere(key, raw, volumeID)
		if err != nil {
			return LocalDeviceMissingReport{}, false, attachmentEvidenceUnavailable("node device report is malformed", err)
		}
		if unrelated {
			if err := rejectLocalDeviceKeyCollision(ctx, s.driver.kubeRuntime, key, volumeID); err != nil {
				return LocalDeviceMissingReport{}, false, attachmentEvidenceUnavailable("node device report key is unverified", err)
			}
			continue
		}
		report, err := decodeLocalDeviceReport(key, raw, volumeID)
		if err != nil {
			return LocalDeviceMissingReport{}, false, attachmentEvidenceUnavailable("node device report is malformed", err)
		}
		if strings.TrimSpace(report.VolumeID) != strings.TrimSpace(volumeID) {
			continue
		}
		if latest.LastObservedAt.Before(report.LastObservedAt) {
			latest = report
		}
	}
	if strings.TrimSpace(latest.VolumeID) == "" {
		return LocalDeviceMissingReport{}, false, nil
	}
	return latest, true, nil
}

func (s *ControllerServer) rejectIfActiveRepairState(ctx context.Context, volumeID string, runtimeCtx *VolumeRuntimeContext) error {
	if s == nil || s.driver == nil || s.driver.volumeRepairState == nil {
		return nil
	}
	state, ok, err := s.driver.volumeRepairState.GetCurrent(ctx, volumeID)
	if err != nil {
		return status.Errorf(codes.Unavailable, "cannot verify current volume repair state: %v", err)
	}
	if !ok {
		return nil
	}
	message := firstNonEmpty(strings.TrimSpace(state.Message), fmt.Sprintf("repair-required state %s is active for volume %s", state.Classification, volumeID))
	s.recordPVCWarningFromRuntimeContext(ctx, runtimeCtx, eventReasonVolumeRepairRequired, message)
	s.driver.metrics.RecordVolumeRepairState(state.Classification, "active")
	return status.Error(codes.FailedPrecondition, message)
}

func (ns *NodeServer) verifyStageRepairObservation(expected *VolumeRepairState, identity *LocalDiskIdentity) error {
	if expected == nil {
		return nil
	}
	if firstNonEmpty(expected.RequestedNode, expected.LastKnownNodeName) != ns.Driver.nodeID {
		return status.Error(codes.FailedPrecondition, "repair authority requires verification on its affected node")
	}
	if expected.Classification == repairClassificationWrongDeviceIdentity {
		matches, _ := localDiskIdentityMatches(expected.LastHealthyIdentity, identity)
		if expected.LastHealthyIdentity == nil || identity == nil || !matches {
			return status.Error(codes.FailedPrecondition, "device does not resolve the observed wrong-identity repair")
		}
	}
	return nil
}

// The record was read before device verification. Never adopt a newer fault here.
func (ns *NodeServer) clearObservedStageRepair(ctx context.Context, volumeID string, expected *VolumeRepairState, identity *LocalDiskIdentity) error {
	if ns.Driver.volumeRepairState == nil {
		return nil
	}
	if expected == nil {
		if _, exists, err := ns.Driver.volumeRepairState.GetCurrent(ctx, volumeID); err != nil || exists {
			return status.Errorf(codes.Unavailable, "new repair authority appeared during staging; retry: %v", err)
		}
		return nil
	}
	if err := ns.verifyStageRepairObservation(expected, identity); err != nil {
		return err
	}
	if err := ns.Driver.volumeRepairState.ClearObserved(ctx, *expected); err != nil {
		return status.Errorf(codes.Unavailable, "cannot retire observed repair authority: %v", err)
	}
	if _, exists, err := ns.Driver.volumeRepairState.GetCurrent(ctx, expected.VolumeID); err != nil || exists {
		return status.Errorf(codes.Unavailable, "repair authority changed during staging; retry: %v", err)
	}
	ns.Driver.metrics.RecordVolumeRepairState(expected.Classification, "cleared")
	return nil
}

type successfulAttachmentObservation struct {
	nodeName, nodeUID, target, serial string
	vmID, imageID, diskID             int
	newAttachment                     bool
	adopted                           bool
	disk                              opennebula.VolumeDiskRecord
	replacementAttempt                *replacementAttachAttempt
}

var errRetainedAttachmentNodeChanged = errors.New("current Kubernetes Node UID does not match the retained attachment")

func (state VolumeHistoryRecord) checkAttachmentNode(observation successfulAttachmentObservation) error {
	if state.PendingReplacementAttach != nil || observation.replacementAttempt != nil {
		if state.PendingReplacementAttach == nil || observation.replacementAttempt == nil ||
			*state.PendingReplacementAttach != *observation.replacementAttempt || !observation.replacementAttempt.matchesHistory(state) ||
			observation.nodeUID != observation.replacementAttempt.ReplacementUID {
			return errRetainedAttachmentNodeChanged
		}
	}
	if !observation.newAttachment && !state.Bootstrapped && volumeHistoryHasObservedSuccess(state) &&
		state.LastSuccessfulNodeName == observation.nodeName && state.LastSuccessfulNodeUID != "" &&
		state.LastSuccessfulNodeUID != observation.nodeUID {
		return errRetainedAttachmentNodeChanged
	}
	return nil
}

func (state *VolumeHistoryRecord) observeSuccessfulAttachment(observation successfulAttachmentObservation) {
	nodeChanged := observation.newAttachment || (observation.nodeName != "" && observation.nodeName != state.LastSuccessfulNodeName) ||
		(observation.nodeUID != "" && state.LastSuccessfulNodeUID != "" && observation.nodeUID != state.LastSuccessfulNodeUID)
	vmChanged := observation.vmID > 0 && state.LastSuccessfulOpenNebulaVMID > 0 && observation.vmID != state.LastSuccessfulOpenNebulaVMID
	imageChanged := observation.imageID > 0 && state.LastSuccessfulImageID > 0 && observation.imageID != state.LastSuccessfulImageID
	diskChanged := (observation.diskID >= 0 && state.LastSuccessfulDiskID != nil && observation.diskID != *state.LastSuccessfulDiskID) ||
		(observation.target != "" && state.LastSuccessfulTarget != "" && observation.target != state.LastSuccessfulTarget) ||
		(observation.serial != "" && state.LastSuccessfulDeviceSerial != "" && !state.matchesDeviceSerial(observation.serial))
	if nodeChanged || vmChanged {
		state.LastSuccessfulNodeUID = ""
	}
	if nodeChanged || vmChanged || imageChanged {
		state.LastSuccessfulOpenNebulaVMID = 0
	}
	if nodeChanged || vmChanged || imageChanged || diskChanged {
		state.LastSuccessfulDiskID = nil
		state.LastSuccessfulTarget = ""
		state.LastSuccessfulDeviceSerial = ""
		state.LastHealthyIdentity = nil
	}
	state.LastSuccessfulNodeName = firstNonEmpty(observation.nodeName, state.LastSuccessfulNodeName)
	state.LastSuccessfulNodeUID = firstNonEmpty(observation.nodeUID, state.LastSuccessfulNodeUID)
	if observation.vmID > 0 {
		state.LastSuccessfulOpenNebulaVMID = observation.vmID
	}
	if observation.imageID > 0 {
		state.LastSuccessfulImageID = observation.imageID
	}
	if observation.diskID >= 0 {
		state.LastSuccessfulDiskID = new(observation.diskID)
	}
	state.LastSuccessfulTarget = firstNonEmpty(observation.target, state.LastSuccessfulTarget)
	state.LastSuccessfulDeviceSerial = firstNonEmpty(observation.serial, state.LastSuccessfulDeviceSerial)
}

func (state VolumeHistoryRecord) matchesDeviceSerial(serial string) bool {
	return serial == state.LastSuccessfulDeviceSerial || (state.LastSuccessfulImageID > 0 &&
		opennebula.DeviceSerialMatchesImage(serial, state.LastSuccessfulImageID) &&
		opennebula.DeviceSerialMatchesImage(state.LastSuccessfulDeviceSerial, state.LastSuccessfulImageID))
}

func (s *ControllerServer) publishNodeIdentity(ctx context.Context, nodeName string) (KubernetesNodeIdentity, error) {
	if s.driver.kubeRuntime == nil || !s.driver.kubeRuntime.enabled {
		return KubernetesNodeIdentity{}, nil
	}
	identity, err := s.driver.kubeRuntime.NodeIdentity(ctx, nodeName)
	if err != nil || identity.Deleting {
		return identity, attachmentEvidenceUnavailable("publish Kubernetes Node identity is unverified", err)
	}
	return identity, nil
}

type publishPVImageCheckKey struct{}

type publishPVAdmission struct {
	binding *VolumeRuntimeContext
	check   func(context.Context, *VolumeRuntimeContext) error
}

var publishAuthorityAnnotations = []string{
	annotationBackend, annotationDatastoreID, annotationDatastoreName, annotationSelectionPolicy,
	annotationRecoveryMode, annotationRecoveryModeUntil, annotationRecoveryTicket, annotationAdoptAttachedDevice,
	annotationConfirmedDeviceSerial, annotationConfirmedVolumeName, annotationRestartOpt, annotationDetachGrace,
	annotationRequiredNode, annotationRequiredNodeUntil, annotationPreferredNode, annotationAllowCrossNodeUntil,
	annotationLastAttachedNode, annotationLegacyLastAttachedNode, annotationLastNodePref, annotationPreferredLastNode,
	annotationPublishMoveReceipt,
}

func samePublishAnnotations(admitted, current map[string]string, ignored ...string) bool {
	// The post-publish placement patch verifies the summary and its datastore
	// fields separately in attachmentPlacementMatches. Admission ignores none.
	placementPatch := slices.Contains(ignored, annotationDatastoreID)
	// Compare both directions to catch additions and removals, even for
	// empty-valued flags and controls added by newer versions of the driver.
	matches := func(from, to map[string]string) bool {
		for key, value := range from {
			if other, ok := to[key]; ok && other == value {
				continue
			}
			if slices.Contains(ignored, key) || (placementPatch && key == annotationPlacementSummary) {
				continue
			}
			domain, _, _ := strings.Cut(key, "/")
			domain = "." + domain + "."
			if strings.Contains(domain, ".opennebula.") || strings.Contains(domain, ".csi.") || slices.Contains(publishAuthorityAnnotations, key) {
				return false
			}
		}
		return true
	}
	return matches(admitted, current) && matches(current, admitted)
}

type publishFillWindowKey struct{}

// The token also prevents a coalesced waiter from replaying the owner's admission.
type publishFillWindow struct {
	node       string
	authorized atomic.Bool
}
type publishPlacementFill struct {
	window  *publishFillWindow
	binding *VolumeRuntimeContext
	imageID int
}

func (*publishPlacementFill) Error() string {
	return "Publish placement metadata changed during admission"
}
func (e *publishPlacementFill) GRPCStatus() *status.Status {
	return publishEvidenceStatus("publish_placement_race", e.Error())
}

func publishEvidenceStatus(reason, message string) *status.Status {
	st := status.New(codes.Unavailable, message)
	detailed, err := st.WithDetails(&errdetails.ErrorInfo{Domain: "csi.opennebula.io", Reason: reason})
	if err != nil {
		return st
	}
	return detailed
}

func publishReadFailure(ctx context.Context) error {
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	return publishEvidenceStatus("publish_pv_read_error", "Publish PV or claim is unreadable").Err()
}

// Accept only additions backed by immutable CSI attributes or the values
// this publish would write. Existing values and authority flags stay pinned.
func (s *ControllerServer) verifiedPublishFill(binding *VolumeRuntimeContext, pv *corev1.PersistentVolume, node string) bool {
	if !binding.verifiedClaimBinding || binding.pvUID == "" || binding.PVCUID == "" || binding.pvDeleting || binding.pvcDeleting || node == "" {
		return false
	}
	before, after := binding.PVAnnotations, pv.Annotations
	expected := map[string]string{
		annotationLastAttachedNode: node,
		annotationRestartOpt:       binding.RestartMode, annotationDetachGrace: strconv.Itoa(s.effectiveDetachGraceSeconds(binding)),
	}
	for _, key := range []string{annotationBackend, annotationDatastoreID, annotationDatastoreName, annotationSelectionPolicy} {
		expected[key] = pv.Spec.CSI.VolumeAttributes[key]
	}
	ignored := []string{annotationPlacementSummary}
	for key, value := range expected {
		old, had := before[key]
		current, has := after[key]
		if had == has && old == current {
			continue
		}
		if old != "" || current == "" || current != value {
			return false
		}
		ignored = append(ignored, key)
	}
	if !samePublishAnnotations(before, after, ignored...) {
		return false
	}
	// A publish fill cannot displace a previously established maintenance owner.
	updated := *binding
	updated.PVAnnotations = after
	oldOwner, _ := bootstrappedLastAttachedNode(binding)
	newOwner, _ := bootstrappedLastAttachedNode(&updated)
	if oldOwner != newOwner && (oldOwner != "" || newOwner != node || (s.driver.maintenanceMode != nil && s.driver.maintenanceMode.Active())) {
		return false
	}
	if before[annotationPlacementSummary] == after[annotationPlacementSummary] {
		_, had := before[annotationPlacementSummary]
		_, has := after[annotationPlacementSummary]
		return had == has && len(ignored) > 1
	}
	old, err := readPlacementReport(before)
	var fresh PlacementReport
	if err != nil || decodeCephRetentionProtection(after[annotationPlacementSummary], &fresh) != nil {
		return false
	}
	prior, next := placementIdentityAnnotations(old), placementIdentityAnnotations(fresh)
	prior[annotationLastAttachedNode], next[annotationLastAttachedNode] = old.LastAttachedNode, fresh.LastAttachedNode
	prior[annotationRestartOpt], next[annotationRestartOpt] = old.RestartOptimization, fresh.RestartOptimization
	if old.DetachGraceSeconds != 0 {
		prior[annotationDetachGrace] = strconv.Itoa(old.DetachGraceSeconds)
	}
	if fresh.DetachGraceSeconds != 0 {
		next[annotationDetachGrace] = strconv.Itoa(fresh.DetachGraceSeconds)
	}
	for key, value := range expected {
		// placementAnnotations may carry a datastore ID from CSI attributes.
		inferredID := key == annotationDatastoreID && after[key] == "" && next[key] == value
		if next[key] != "" && next[key] != after[key] && !inferredID {
			return false
		}
		if after[key] != before[key] && next[key] != after[key] {
			return false
		}
		if prior[key] != next[key] && (prior[key] != "" || next[key] == "" || next[key] != value) {
			return false
		}
	}
	if fresh.Backend == "" && fresh.DatastoreID == nil && fresh.LastAttachedNode == "" {
		return false
	}
	return (old.FallbackUsed == nil || reflect.DeepEqual(old.FallbackUsed, fresh.FallbackUsed)) &&
		(old.CompatibilityAwareSelection == nil || reflect.DeepEqual(old.CompatibilityAwareSelection, fresh.CompatibilityAwareSelection))
}

func (s *ControllerServer) publishPVImageCheck(ctx context.Context, volumeID string, imageID int, binding *VolumeRuntimeContext, history VolumeHistoryRecord, requestedPin *string) (publishPVAdmission, error) {
	runtime := s.driver.kubeRuntime
	if runtime == nil || !runtime.enabled {
		if requestedPin != nil {
			return publishPVAdmission{}, attachmentEvidenceUnavailable("validation PV image pin cannot be verified", nil)
		}
		return publishPVAdmission{}, nil
	}
	if binding == nil {
		pv, err := s.ownedDeletionPV(ctx, volumeID)
		if err != nil {
			return publishPVAdmission{}, attachmentEvidenceUnavailable("Publish PV identity is unreadable", err)
		}
		if pv != nil {
			binding = runtime.volumeRuntimeContext(ctx, pv)
		}
	}
	var admittedAttributes map[string]string
	if binding != nil {
		admittedAttributes = binding.pvAttributes
	}
	check := func(ctx context.Context, binding *VolumeRuntimeContext) error {
		if binding == nil {
			pv, err := s.ownedDeletionPV(ctx, volumeID)
			if err != nil || pv != nil || requestedPin != nil {
				return attachmentEvidenceUnavailable("Publish PV identity changed or is unreadable", err)
			}
			return ctx.Err()
		}
		volumes := runtime.client.CoreV1().PersistentVolumes()
		pv, err := volumes.Get(ctx, binding.PVName, metav1.GetOptions{})
		if err != nil {
			return publishReadFailure(ctx)
		}
		if !publishPVIdentityMatches(pv, binding, s.driver.name, volumeID) {
			return attachmentEvidenceUnavailable("Publish PV or claim identity changed", nil)
		}
		if admittedAttributes == nil {
			admittedAttributes = cloneStringMap(pv.Spec.CSI.VolumeAttributes)
		} else if !maps.Equal(admittedAttributes, pv.Spec.CSI.VolumeAttributes) {
			return attachmentEvidenceUnavailable("Publish PV or claim identity changed", nil)
		}
		pin, pinned := pv.Spec.CSI.VolumeAttributes[opennebula.ValidationImageIDAttribute]
		if requestedPin != nil && (!pinned || pin != *requestedPin) {
			return attachmentEvidenceUnavailable("Publish image pin differs from the validation PV", nil)
		}
		if err := s.verifyPVImageAssertions(ctx, pv, imageID, history, false, nil); err != nil {
			return err
		}
		var claim *corev1.PersistentVolumeClaim
		if pv.Status.Phase == corev1.VolumeBound || binding.verifiedClaimBinding {
			if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.UID == "" {
				return attachmentEvidenceUnavailable("Publish claim identity is unverified", nil)
			}
			pvc, err := runtime.client.CoreV1().PersistentVolumeClaims(pv.Spec.ClaimRef.Namespace).Get(ctx, pv.Spec.ClaimRef.Name, metav1.GetOptions{})
			if err != nil {
				return publishReadFailure(ctx)
			}
			claim = pvc
			if pvc == nil || pvc.Spec.VolumeName != pv.Name || pvc.UID != pv.Spec.ClaimRef.UID || !binding.verifiedClaimBinding || pvc.UID != binding.PVCUID ||
				pvc.Name != binding.PVCName || pvc.Namespace != binding.PVCNamespace || pvc.Status.Phase != binding.pvcPhase ||
				(pvc.DeletionTimestamp != nil) != binding.pvcDeleting || !samePublishAnnotations(binding.PVCAnnotations, pvc.Annotations) ||
				pv.DeletionTimestamp != nil || pvc.DeletionTimestamp != nil {
				return attachmentEvidenceUnavailable("Publish claim identity is unverified", err)
			}
		}
		checkAnnotations := func(current *corev1.PersistentVolume) error {
			if samePublishAnnotations(binding.PVAnnotations, current.Annotations) {
				return nil
			}
			window, _ := ctx.Value(publishFillWindowKey{}).(*publishFillWindow)
			if window != nil && !window.authorized.Load() && s.verifiedPublishFill(binding, current, window.node) {
				return &publishPlacementFill{window: window, binding: volumeRuntimeContextForClaim(current, claim), imageID: imageID}
			}
			return publishEvidenceStatus("publish_pv_annotations_changed", "Publish PV authority annotations changed").Err()
		}
		if err := checkAnnotations(pv); err != nil {
			return err
		}
		current, err := volumes.Get(ctx, binding.PVName, metav1.GetOptions{})
		if err != nil {
			return publishReadFailure(ctx)
		}
		if !publishPVIdentityMatches(current, binding, s.driver.name, volumeID) || !reflect.DeepEqual(current.Spec.CSI.VolumeAttributes, pv.Spec.CSI.VolumeAttributes) {
			return attachmentEvidenceUnavailable("Publish PV or claim identity changed", nil)
		}
		if err := checkAnnotations(current); err != nil {
			return err
		}
		return ctx.Err()
	}
	return publishPVAdmission{binding: binding, check: check}, check(ctx, binding)
}

func publishPVMatches(pv *corev1.PersistentVolume, binding *VolumeRuntimeContext, driver, volumeID string) bool {
	return publishPVIdentityMatches(pv, binding, driver, volumeID) && samePublishAnnotations(binding.PVAnnotations, pv.Annotations)
}

func publishPVIdentityMatches(pv *corev1.PersistentVolume, binding *VolumeRuntimeContext, driver, volumeID string) bool {
	return pv != nil && pv.UID == binding.pvUID && pv.Spec.CSI != nil && pv.Spec.CSI.Driver == driver &&
		pv.Spec.CSI.VolumeHandle == volumeID && pv.Status.Phase == binding.pvPhase &&
		(pv.DeletionTimestamp != nil) == binding.pvDeleting && reflect.DeepEqual(binding.pvClaimRef, pv.Spec.ClaimRef) &&
		slices.Equal(pv.Spec.AccessModes, binding.AccessModes) && pv.Spec.CSI.VolumeAttributes[annotationBackend] == binding.backendAttribute
}

type publishProtectionCheckKey struct{}

func recheckPublishPVImage(ctx context.Context) error {
	if admission, ok := ctx.Value(publishPVImageCheckKey{}).(publishPVAdmission); ok {
		if err := admission.check(ctx, admission.binding); err != nil {
			return err
		}
	}
	if check, ok := ctx.Value(publishProtectionCheckKey{}).(func(context.Context) error); ok {
		return check(ctx)
	}
	return ctx.Err()
}

func (s *ControllerServer) publishProtectionCheck(ctx context.Context, volume, node string, binding *VolumeRuntimeContext, placement LocalRWOProtectionDecision, control VolumeRecoveryControlState, vmID, imageID int) (func(context.Context) error, error) {
	target := opennebula.HostArtifactAttachmentTarget{NodeName: node, VMID: vmID, ImageID: imageID, DiskID: -1}
	type activeProtection struct {
		repair VolumeRepairState
		volume VolumeQuarantineState
		hosts  map[string]HostArtifactQuarantineState
	}
	readAdoptionProtection := func(ctx context.Context) (activeProtection, error) {
		state := activeProtection{}
		if manager := s.driver.volumeRepairState; manager != nil {
			repair, active, err := manager.GetCurrent(ctx, volume)
			if err != nil {
				return state, err
			}
			if active {
				state.repair = repair
			}
		}
		now := time.Now().UTC()
		if manager := s.driver.volumeQuarantine; manager != nil {
			if err := manager.RefreshEntry(ctx, volume); err != nil {
				return state, err
			}
			state.volume, _ = manager.GetActive(volume, now)
		}
		if manager := s.driver.hostArtifactQuarantine; manager != nil {
			if err := manager.RefreshVolume(ctx, volume); err != nil {
				return state, err
			}
			if manager.runtime != nil && manager.runtime.enabled {
				cm, err := manager.runtime.GetConfigMap(ctx, manager.namespace, hostArtifactStateConfigMapName)
				if err != nil && !apierrors.IsNotFound(err) {
					return state, err
				}
				persisted := map[string]string{}
				if cm != nil {
					persisted = cm.Data
				}
				if _, _, err := manager.activeForTarget(target, persisted, now); err != nil {
					return state, err
				}
			}
			state.hosts = make(map[string]HostArtifactQuarantineState)
			keys := hostArtifactTargetQuarantineKeys(target)
			for _, entry := range manager.Snapshot() {
				if entry.ExpiresAt.After(now) && (entry.VolumeID == volume || slices.Contains(keys, entry.Key)) {
					state.hosts[entry.Key] = entry
				}
			}
		}
		return state, nil
	}
	var adoptedProtection activeProtection
	if control.AdoptionRequested() {
		var err error
		adoptedProtection, err = readAdoptionProtection(ctx)
		if err != nil {
			return nil, attachmentEvidenceUnavailable("Publish adoption protection is unverified", err)
		}
	}
	return func(ctx context.Context) error {
		if control.AdoptionRequested() {
			current, err := readAdoptionProtection(ctx)
			if err != nil || !reflect.DeepEqual(adoptedProtection, current) {
				return attachmentEvidenceUnavailable("Publish adoption protection changed or is unreadable", err)
			}
		} else if s.driver.kubeRuntime != nil && s.driver.kubeRuntime.enabled {
			if s.driver.volumeRepairState != nil && s.driver.volumeQuarantine != nil && s.driver.hostArtifactQuarantine != nil {
				if err := s.attachmentProtectionChecks(ctx, volume, binding, target); err != nil {
					return err
				}
			} else {
				if err := s.rejectIfActiveRepairState(ctx, volume, binding); err != nil {
					return err
				}
				current, err := readAdoptionProtection(ctx)
				if err != nil || current.volume.VolumeID != "" || len(current.hosts) != 0 {
					return attachmentEvidenceUnavailable("Publish quarantine is active or unreadable", err)
				}
			}
		}
		now := time.Now().UTC()
		if (placement.OverrideUsed && !placement.OverrideExpiresAt.After(now)) ||
			(placement.Source == protectionSourceExplicitRequiredNode && placement.ExplicitRequiredNodeUntil != nil && !placement.ExplicitRequiredNodeUntil.After(now)) {
			return attachmentEvidenceUnavailable("Publish placement grant expired during admission", nil)
		}
		if placement.OverrideUsed {
			if admission, ok := ctx.Value(publishPVImageCheckKey{}).(publishPVAdmission); ok && admission.binding != nil &&
				admission.binding.PVAnnotations[annotationAllowCrossNodeUntil] != "" {
				if deadline, valid := crossNodeOverrideDeadline(admission.binding); !valid || !deadline.After(now) {
					return attachmentEvidenceUnavailable("Publish placement renewal expired during admission", nil)
				}
			}
		}
		if control.Active() && control.ExpiresAt != nil && !control.ExpiresAt.After(now) {
			return attachmentEvidenceUnavailable("Publish recovery grant expired during admission", nil)
		}
		return ctx.Err()
	}, nil
}

func (s *ControllerServer) observePublishedDisk(ctx context.Context, volumeID, requestedNode string, imageID, vmID int, target, adoptedSerial string) (successfulAttachmentObservation, error) {
	_, moving := ctx.Value(publishMoveSourceKey{}).(publishMoveAdmission)
	observation := successfulAttachmentObservation{
		nodeName: strings.TrimSpace(requestedNode), target: strings.TrimSpace(target),
		imageID: imageID, vmID: vmID, diskID: -1, serial: fmt.Sprintf("onecsi-%d", imageID),
		adopted: adoptedSerial != "",
	}
	if (!observation.adopted && observation.target == "") || imageID <= 0 || vmID <= 0 {
		return observation, attachmentEvidenceUnavailable("publish attachment identity is incomplete", nil)
	}
	if observation.adopted && !opennebula.DeviceSerialMatchesImage(adoptedSerial, imageID) {
		return observation, attachmentEvidenceUnavailable("adoption serial differs from the verified image", nil)
	}

	var metadata *opennebula.VolumeAttachmentMetadata
	var censusErr error
	if inspector, ok := s.volumeProvider.(opennebula.VolumeAttachmentInspector); ok {
		metadata, censusErr = inspector.InspectVolumeAttachment(ctx, volumeID, requestedNode)
		if errors.Is(censusErr, opennebula.ErrConflictingAttachmentEvidence) || (censusErr != nil && adoptedSerial != "") {
			return observation, attachmentEvidenceUnavailable("publish attachment census is inconsistent or unverified", censusErr)
		}
	}
	var disks []opennebula.VolumeDiskRecord
	if metadata != nil && censusErr == nil {
		if metadata.ImageID != imageID || metadata.RequestedNodeID != vmID ||
			strings.TrimSpace(metadata.RequestedNode) != observation.nodeName ||
			(metadata.ImageName != "" && metadata.ImageName != volumeID) ||
			(metadata.VolumeHandle != "" && metadata.VolumeHandle != volumeID) {
			return observation, attachmentEvidenceUnavailable("publish attachment identity changed", nil)
		}
		if err := metadata.VerifyOwnership(); err != nil {
			return observation, attachmentEvidenceUnavailable("publish attachment ownership is unverified", err)
		}
		if (adoptedSerial != "" || moving) && len(metadata.ConflictingOwnerVMIDs()) != 0 {
			return observation, attachmentEvidenceUnavailable("publish has conflicting attachment owners", nil)
		}
		if !metadata.AttachedToRequestedNode {
			return observation, attachmentEvidenceUnavailable("publish attachment target changed", nil)
		}
		disks = metadata.DiskRecords
	} else {
		reader, ok := s.volumeProvider.(opennebula.VolumeDiskInspector)
		if !ok {
			return observation, attachmentEvidenceUnavailable("publish disk evidence is unavailable", censusErr)
		}
		currentImage, _, err := s.volumeProvider.VolumeExists(ctx, volumeID)
		if err != nil || currentImage != imageID {
			return observation, attachmentEvidenceUnavailable("publish image identity changed or is unverified", err)
		}
		disk, err := reader.InspectVolumeDisk(ctx, imageID, vmID)
		if err != nil || disk.NodeID != vmID {
			return observation, attachmentEvidenceUnavailable("publish disk evidence is unverified", err)
		}
		disks = []opennebula.VolumeDiskRecord{disk}
	}
	seen := false
	for _, disk := range disks {
		if disk.NodeID != vmID {
			continue
		}
		if seen || disk.DiskID < 0 || strings.TrimSpace(disk.Target) == "" {
			return observation, attachmentEvidenceUnavailable("publish disk slot or target is ambiguous or invalid", nil)
		}
		seen = true
		if serial := strings.TrimSpace(disk.Serial); (observation.adopted || serial != "") && !opennebula.DeviceSerialMatchesImage(serial, imageID) {
			return observation, attachmentEvidenceUnavailable("publish disk serial conflicts with the verified target", nil)
		}
		if observation.adopted && observation.target == "" {
			observation.target = strings.TrimSpace(disk.Target)
		}
		if strings.TrimSpace(disk.Target) == observation.target {
			if opennebula.DeviceSerialMatchesImage(disk.Serial, imageID) {
				disk.Serial = observation.serial
			}
			observation.diskID = disk.DiskID
			observation.disk = disk
		}
	}
	if observation.diskID < 0 {
		return observation, attachmentEvidenceUnavailable("publish attachment target changed", nil)
	}

	return observation, nil
}

func (s *ControllerServer) verifyPublishedAttachment(ctx context.Context, volumeID, requestedNode string, imageID, vmID int, target, adoptedSerial string, admittedNode KubernetesNodeIdentity, newAttachment bool) (successfulAttachmentObservation, error) {
	observation, err := s.observePublishedDisk(ctx, volumeID, requestedNode, imageID, vmID, target, adoptedSerial)
	if err != nil {
		return observation, err
	}
	observation.newAttachment = newAttachment
	currentVM, err := s.volumeProvider.NodeExists(ctx, requestedNode)
	if err != nil || currentVM != vmID {
		return observation, attachmentEvidenceUnavailable("publish VM identity changed or is unverified", err)
	}
	if err := s.checkPublishedAttachmentNode(ctx, volumeID, requestedNode, admittedNode, newAttachment); err != nil {
		return observation, err
	}
	if err := recheckPublishPVImage(ctx); err != nil {
		return observation, err
	}
	observation.nodeUID = admittedNode.UID
	return observation, ctx.Err()
}

func (s *ControllerServer) checkPublishedAttachmentNode(ctx context.Context, volumeID, nodeName string, admittedNode KubernetesNodeIdentity, newAttachment bool) error {
	if !newAttachment && s.driver.volumeHistory != nil && s.driver.kubeRuntime != nil && s.driver.kubeRuntime.enabled {
		history, err := s.readAttachmentHistory(ctx, volumeID)
		if err != nil {
			return attachmentEvidenceUnavailable("publish attachment history is unverified", err)
		}
		observation := successfulAttachmentObservation{nodeName: strings.TrimSpace(nodeName), nodeUID: admittedNode.UID}
		if err := history.checkAttachmentNode(observation); err != nil {
			return status.Error(codes.Unavailable, err.Error())
		}
	}
	currentNode, err := s.publishNodeIdentity(ctx, nodeName)
	if err != nil {
		return err
	}
	if currentNode.UID != admittedNode.UID || currentNode.Exists != admittedNode.Exists {
		return attachmentEvidenceUnavailable("publish Kubernetes Node identity changed", nil)
	}
	return ctx.Err()
}

func (state VolumeHistoryRecord) matchesPublishedDisk(observation successfulAttachmentObservation) bool {
	return state.LastSuccessfulNodeUID == observation.nodeUID && state.LastSuccessfulNodeName == observation.nodeName &&
		state.LastSuccessfulImageID == observation.imageID && state.LastSuccessfulOpenNebulaVMID == observation.vmID &&
		state.LastSuccessfulDiskID != nil && *state.LastSuccessfulDiskID == observation.diskID &&
		state.LastSuccessfulTarget == observation.target && state.LastSuccessfulDeviceSerial == observation.serial
}

func (s *ControllerServer) recordSuccessfulLocalVolumePublish(ctx context.Context, volumeID string, observation successfulAttachmentObservation, sourceContext map[string]string, runtimeCtx *VolumeRuntimeContext, adoptionTime time.Time, move *pendingPublishMove, verify func() error) error {
	strict := move != nil || !adoptionTime.IsZero() || observation.replacementAttempt != nil
	if s == nil || s.driver == nil || s.driver.volumeHistory == nil || strings.TrimSpace(volumeID) == "" {
		if strict {
			return attachmentEvidenceUnavailable("Publish history is unavailable", nil)
		}
		return nil
	}
	now := time.Now().UTC()
	if !adoptionTime.IsZero() {
		now = adoptionTime
	}
	_, err := s.driver.volumeHistory.updateHistory(ctx, volumeID, observation.replacementAttempt != nil, func(state *VolumeHistoryRecord) error {
		if !samePendingPublishMove(state.PendingPublishMove, move) ||
			(move != nil && !move.matchesHistory(*state)) {
			return attachmentEvidenceUnavailable("Publish move history changed", nil)
		}
		if err := verify(); err != nil {
			return err
		}
		if !adoptionTime.IsZero() && adoptionTime.Before(state.LastSuccessfulPublishTime) {
			return attachmentEvidenceUnavailable("Publish adoption was superseded", nil)
		}
		if err := state.checkAttachmentNode(observation); err != nil {
			return err
		}
		verified := false
		if admission, ok := ctx.Value(publishPVImageCheckKey{}).(publishPVAdmission); ok {
			verified = admission.binding != nil && admission.binding.verifiedClaimBinding
		} else {
			verified = s.publishHistoryBindingVerified(ctx, volumeID, observation.imageID, runtimeCtx)
		}
		if verified {
			state.PVName, state.PVCNamespace, state.PVCName = runtimeCtx.PVName, runtimeCtx.PVCNamespace, runtimeCtx.PVCName
		} else {
			state.PVName = firstNonEmpty(state.PVName, runtimeCtxField(runtimeCtx, func(v *VolumeRuntimeContext) string { return v.PVName }), strings.TrimSpace(sourceContext[paramPVName]))
			state.PVCNamespace = firstNonEmpty(state.PVCNamespace, runtimeCtxField(runtimeCtx, func(v *VolumeRuntimeContext) string { return v.PVCNamespace }), strings.TrimSpace(sourceContext[paramPVCNamespace]))
			state.PVCName = firstNonEmpty(state.PVCName, runtimeCtxField(runtimeCtx, func(v *VolumeRuntimeContext) string { return v.PVCName }), strings.TrimSpace(sourceContext[paramPVCName]))
		}
		if backend, err := runtimeCtx.verifiedAttachmentBackend(); err == nil {
			state.Backend = backend
		}
		if runtimeCtx != nil {
			if runtimeCtx.DatastoreID > 0 {
				state.DatastoreID = runtimeCtx.DatastoreID
			} else if parsed := parseIntOrZero(volumeRuntimeAnnotation(runtimeCtx, annotationDatastoreID)); parsed > 0 && state.DatastoreID == 0 {
				state.DatastoreID = parsed
			}
			state.DatastoreName = firstNonEmpty(volumeRuntimeAnnotation(runtimeCtx, annotationDatastoreName), state.DatastoreName)
			state.RestartOptimization = firstNonEmpty(strings.TrimSpace(runtimeCtx.RestartMode), volumeRuntimeAnnotation(runtimeCtx, annotationRestartOpt), state.RestartOptimization)
		}
		state.EvidenceSource = volumeHistoryEvidenceSourceObserved
		state.Bootstrapped = false
		state.BootstrappedAt = time.Time{}
		state.BootstrappedFields = nil
		state.PendingReplacementAttach = nil
		state.observeSuccessfulAttachment(observation)
		state.PendingPublishMove = nil
		if move != nil {
			state.LastPublishMoveReceipt = move.receipt()
		}
		state.LastSuccessfulPublishTime = now
		return nil
	})
	if errors.Is(err, errRetainedAttachmentNodeChanged) {
		return status.Error(codes.Unavailable, err.Error())
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.FailedPrecondition:
		return err
	}
	if strict {
		if err != nil {
			return attachmentEvidenceUnavailable("verified Publish attachment could not be persisted", nil)
		}
		current, err := s.readAttachmentHistory(ctx, volumeID)
		if err != nil || current.PendingReplacementAttach != nil || current.PendingPublishMove != nil ||
			(move != nil && current.LastPublishMoveReceipt != move.receipt()) ||
			!current.matchesPublishedDisk(observation) || !current.LastSuccessfulPublishTime.Equal(now) {
			return attachmentEvidenceUnavailable("verified Publish attachment readback failed", nil)
		}
	}
	if err == nil {
		s.driver.metrics.RecordVolumeHistory("publish", "persisted")
	}
	return nil
}

func (s *ControllerServer) publishHistoryBindingVerified(ctx context.Context, volumeID string, imageID int, admitted *VolumeRuntimeContext) bool {
	if admitted == nil || !admitted.verifiedClaimBinding || admitted.pvUID == "" || admitted.PVCUID == "" {
		return false
	}
	pv, err := s.ownedDeletionPV(ctx, volumeID)
	if err != nil || pv == nil || pv.UID != admitted.pvUID || pv.Name != admitted.PVName ||
		pv.DeletionTimestamp != nil || pv.Status.Phase != corev1.VolumeBound ||
		validateAttachmentImageAssertions(pv.Spec.CSI.VolumeAttributes, imageID) != nil {
		return false
	}
	pvc, replaced, err := s.driver.kubeRuntime.attachmentClaim(ctx, pv)
	return err == nil && !replaced && pvc != nil && pvc.UID == admitted.PVCUID &&
		pvc.Namespace == admitted.PVCNamespace && pvc.Name == admitted.PVCName &&
		pvc.DeletionTimestamp == nil && pvc.Status.Phase == corev1.ClaimBound &&
		s.recheckAttachmentBinding(ctx, pv, pvc, false) == nil
}

func (s *ControllerServer) recordSafeDetach(ctx context.Context, volumeID, nodeID string) {
	if _, err := s.recordSafeDetachReadback(ctx, volumeID, nodeID, 0, 0); err != nil {
		klog.V(3).InfoS("Safe detach history was not recorded", "volumeID", volumeID, "nodeID", nodeID)
	}
}

func (s *ControllerServer) recordSafeDetachReadback(ctx context.Context, volumeID, nodeID string, imageID, vmID int) (bool, error) {
	if s == nil || s.driver == nil || s.driver.volumeHistory == nil || strings.TrimSpace(volumeID) == "" {
		return false, nil
	}
	nodeID = strings.TrimSpace(nodeID)
	sourceReadback := false
	ordinaryWrite := false
	_, err := s.driver.volumeHistory.upsert(ctx, volumeID, func(state *VolumeHistoryRecord) error {
		sourceReadback = false
		ordinaryWrite = false
		move := state.PendingPublishMove
		if move != nil && move.Destination.Name == nodeID {
			return attachmentEvidenceUnavailable("pending Publish destination requires verified detach completion", nil)
		}
		if move != nil && move.Source.Name == nodeID {
			if move.Image != imageID || move.Source.VM != vmID || !move.matchesHistory(*state) {
				return attachmentEvidenceUnavailable("pending Publish source detach is unverified", nil)
			}
			if err := s.verifyPublishMoveRelease(ctx, imageID, move.Source); err != nil {
				return err
			}
			if _, err := s.checkPublishMoveScope(ctx, volumeID, move, *state); err != nil {
				return err
			}
			sourceReadback = true
		}
		ordinaryWrite = !sourceReadback
		if now := time.Now().UTC(); now.After(state.LastSafeDetachTime) {
			state.LastSafeDetachNodeName = nodeID
			state.LastSafeDetachTime = now
		}
		if sourceReadback {
			updated := *move
			updated.SourceReadback = publishMoveGeneration(*state)
			state.PendingPublishMove = &updated
		}
		return nil
	})
	if err == nil {
		s.driver.metrics.RecordVolumeHistory("safe_detach", "persisted")
	} else if ordinaryWrite {
		history, readErr := s.readAttachmentHistory(ctx, volumeID)
		if move := history.PendingPublishMove; readErr == nil && history.PendingReplacementAttach == nil &&
			(move == nil || (move.Source.Name != nodeID && move.Destination.Name != nodeID)) {
			klog.V(3).InfoS("Safe detach history was not recorded", "volumeID", volumeID, "nodeID", nodeID)
			return false, nil
		}
	}
	return sourceReadback, err
}

func (ns *NodeServer) recordSuccessfulLocalVolumeStage(ctx context.Context, volumeID string, publishContext map[string]string, identity *LocalDiskIdentity) {
	if ns == nil || ns.Driver == nil || ns.Driver.volumeHistory == nil || strings.TrimSpace(volumeID) == "" {
		return
	}
	normalizeLocalDiskIdentity(identity)
	observation := successfulAttachmentObservation{nodeName: strings.TrimSpace(ns.Driver.nodeID), diskID: -1}
	if observation.nodeName != "" && ns.Driver.kubeRuntime != nil && ns.Driver.kubeRuntime.enabled {
		if node, err := ns.Driver.kubeRuntime.NodeIdentity(ctx, observation.nodeName); err == nil && node.Exists {
			observation.nodeUID = strings.TrimSpace(node.UID)
		}
	}
	if identity != nil {
		observation.serial = firstNonEmpty(localDiskObservedDeviceSerial(identity), localDiskAssertedDeviceSerial(identity))
		observation.target = localDiskAssertedDiskTarget(identity)
	}
	_, err := ns.Driver.volumeHistory.upsert(ctx, volumeID, func(state *VolumeHistoryRecord) error {
		staged := observation
		if state.PendingPublishMove != nil {
			return attachmentEvidenceUnavailable("Stage history is blocked by a pending Publish move", nil)
		}
		if err := state.checkAttachmentNode(observation); err != nil {
			return err
		}
		targetDiffersFromPublishedDisk := state.LastSuccessfulDiskID != nil &&
			state.LastSuccessfulNodeName == observation.nodeName && state.LastSuccessfulNodeUID == observation.nodeUID &&
			state.matchesDeviceSerial(observation.serial) && observation.target != "" && observation.target != state.LastSuccessfulTarget
		if publishContext[publishContextRecoveryAdoptedDevice] != "" || targetDiffersFromPublishedDisk {
			runtime := ns.Driver.kubeRuntime
			if runtime == nil || !runtime.enabled || observation.nodeUID == "" || observation.nodeUID != state.LastSuccessfulNodeUID ||
				!opennebula.DeviceSerialMatchesImage(localDiskObservedDeviceSerial(identity), state.LastSuccessfulImageID) {
				return attachmentEvidenceUnavailable("adopted Stage attachment identity is unverified", nil)
			}
			pvc, err := runtime.client.CoreV1().PersistentVolumeClaims(publishContext[paramPVCNamespace]).Get(ctx, publishContext[paramPVCName], metav1.GetOptions{})
			if err != nil {
				return err
			}
			if err := ns.Driver.volumeRecoveryControl.verifyAdoptedGuestTarget(ctx, volumeID, observation.nodeName, publishContext[paramPVName], pvc, *state, publishContext); err != nil {
				return err
			}
			staged.target = state.LastSuccessfulTarget
			staged.serial = fmt.Sprintf("onecsi-%d", state.LastSuccessfulImageID)
		}
		state.PVName = firstNonEmpty(state.PVName, strings.TrimSpace(publishContext[paramPVName]))
		state.PVCNamespace = firstNonEmpty(state.PVCNamespace, strings.TrimSpace(publishContext[paramPVCNamespace]))
		state.PVCName = firstNonEmpty(state.PVCName, strings.TrimSpace(publishContext[paramPVCName]))
		if backend, err := verifiedAttachmentBackend("", publishContext[annotationBackend]); state.Backend == "" && err == nil {
			state.Backend = backend
		}
		state.EvidenceSource = volumeHistoryEvidenceSourceObserved
		state.Bootstrapped = false
		state.BootstrappedAt = time.Time{}
		state.BootstrappedFields = nil
		state.observeSuccessfulAttachment(staged)
		state.LastSuccessfulStageTime = time.Now().UTC()
		if identity != nil {
			state.LastHealthyIdentity = identity
			if imageID := parseIntOrZero(localDiskAssertedImageID(identity)); state.LastSuccessfulImageID == 0 && imageID > 0 {
				state.LastSuccessfulImageID = imageID
			}
		}
		return nil
	})
	if err == nil {
		ns.Driver.metrics.RecordVolumeHistory("stage", "persisted")
	}
}

func (ns *NodeServer) recordWrongDeviceIdentityRepairState(ctx context.Context, session localDiskSession, observed *LocalDiskIdentity) {
	if ns == nil || ns.Driver == nil || ns.Driver.volumeRepairState == nil || strings.TrimSpace(session.VolumeID) == "" {
		return
	}
	expected := session.Identity
	normalizeLocalDiskIdentity(expected)
	normalizeLocalDiskIdentity(observed)
	state := VolumeRepairState{
		Version:               stateObjectVersion,
		VolumeID:              session.VolumeID,
		Classification:        repairClassificationWrongDeviceIdentity,
		Message:               wrongDeviceIdentityMessage(session.VolumeID, expected, observed),
		RequestedNode:         strings.TrimSpace(ns.Driver.nodeID),
		LastKnownNodeName:     strings.TrimSpace(ns.Driver.nodeID),
		LastKnownImageID:      parseIntOrZero(localDiskAssertedImageID(expected)),
		LastKnownTarget:       localDiskAssertedDiskTarget(expected),
		LastKnownDeviceSerial: firstNonEmpty(localDiskObservedDeviceSerial(expected), localDiskAssertedDeviceSerial(expected)),
		EvidenceSource:        "node_stage_identity_check",
		LastObservedAt:        wrongDeviceObservedAt(observed),
		LastHealthyIdentity:   expected,
		LastObservedIdentity:  observed,
	}
	if persisted, err := ns.Driver.volumeRepairState.Mark(ctx, state); err == nil {
		ns.Driver.metrics.RecordVolumeRepairState(persisted.Classification, "observed")
	}
}

func wrongDeviceIdentityMessage(volumeID string, expected, observed *LocalDiskIdentity) string {
	return fmt.Sprintf(
		"wrong device identity for local RWO volume %s: expected asserted(serial=%s imageID=%s target=%s) observed(serial=%s byID=%s fsUUID=%s partUUID=%s); observed asserted(serial=%s imageID=%s target=%s) observed(serial=%s byID=%s fsUUID=%s partUUID=%s)",
		volumeID,
		identityField(expected, localDiskAssertedDeviceSerial),
		identityField(expected, localDiskAssertedImageID),
		identityField(expected, localDiskAssertedDiskTarget),
		identityField(expected, localDiskObservedDeviceSerial),
		identityField(expected, localDiskObservedByIDPath),
		identityField(expected, localDiskObservedFilesystemUUID),
		identityField(expected, localDiskObservedPartitionUUID),
		identityField(observed, localDiskAssertedDeviceSerial),
		identityField(observed, localDiskAssertedImageID),
		identityField(observed, localDiskAssertedDiskTarget),
		identityField(observed, localDiskObservedDeviceSerial),
		identityField(observed, localDiskObservedByIDPath),
		identityField(observed, localDiskObservedFilesystemUUID),
		identityField(observed, localDiskObservedPartitionUUID),
	)
}

func runtimeCtxField(runtimeCtx *VolumeRuntimeContext, getter func(*VolumeRuntimeContext) string) string {
	if runtimeCtx == nil || getter == nil {
		return ""
	}
	return strings.TrimSpace(getter(runtimeCtx))
}

func requestedNodeDiskEvidence(metadata *opennebula.VolumeAttachmentMetadata, requestedNode string) (int, string, string) {
	if metadata == nil {
		return 0, "", ""
	}
	requestedNode = strings.TrimSpace(requestedNode)
	for _, record := range metadata.DiskRecords {
		if strings.TrimSpace(record.NodeName) != requestedNode && metadata.RequestedNodeID > 0 && record.NodeID != metadata.RequestedNodeID {
			continue
		}
		return record.DiskID, strings.TrimSpace(record.Target), strings.TrimSpace(record.Serial)
	}
	if len(metadata.DiskRecords) == 1 {
		record := metadata.DiskRecords[0]
		return record.DiskID, strings.TrimSpace(record.Target), strings.TrimSpace(record.Serial)
	}
	return 0, "", ""
}

func (s *ControllerServer) classifyRepairRequiredLookup(ctx context.Context, volumeID, requestedNode string, runtimeCtx *VolumeRuntimeContext, history VolumeHistoryRecord, result *opennebula.VolumeLookupResult) error {
	if s == nil || s.driver == nil || s.driver.volumeRepairState == nil || result == nil {
		return nil
	}
	classification := ""
	message := ""
	evidenceSource := "provider_lookup"
	lastKnownNode := strings.TrimSpace(history.LastSuccessfulNodeName)
	lastKnownNodeUID := strings.TrimSpace(history.LastSuccessfulNodeUID)
	lastKnownVMID := history.LastSuccessfulOpenNebulaVMID
	lastKnownImageID := history.LastSuccessfulImageID
	lastKnownDiskID := 0
	if history.LastSuccessfulDiskID != nil {
		lastKnownDiskID = *history.LastSuccessfulDiskID
	}
	lastKnownTarget := strings.TrimSpace(history.LastSuccessfulTarget)
	lastKnownSerial := strings.TrimSpace(history.LastSuccessfulDeviceSerial)
	if history.Backend == "" && runtimeCtx != nil {
		history.Backend = runtimeCtx.Backend
	}
	if !volumeHistoryHasLocalHistoricalEvidence(history, runtimeCtx) {
		return nil
	}
	historySource := volumeHistoryEvidenceSource(history)
	if historySource != "" {
		evidenceSource = "provider_lookup+" + historySource
	}

	if lastKnownNode != "" && s.driver.kubeRuntime != nil && s.driver.kubeRuntime.enabled {
		if identity, err := s.driver.kubeRuntime.NodeIdentity(ctx, lastKnownNode); err == nil && (!identity.Exists || (lastKnownNodeUID != "" && identity.UID != "" && identity.UID != lastKnownNodeUID)) {
			classification = repairClassificationHistoricalNodeTombstone
			evidenceSource = firstNonEmpty(historySource, "volume_history") + "_node_identity"
			message = fmt.Sprintf("historical node tombstone for local RWO volume %s: last known node=%s uid=%s currentUID=%s lastKnownVMID=%d imageID=%d diskID=%d target=%s evidenceSource=%s bootstrapped=%t", volumeID, lastKnownNode, lastKnownNodeUID, identity.UID, lastKnownVMID, lastKnownImageID, lastKnownDiskID, lastKnownTarget, firstNonEmpty(historySource, "volume_history"), history.Bootstrapped)
		}
	}
	if classification == "" {
		switch result.Status {
		case opennebula.VolumeLookupNotFound, opennebula.VolumeLookupImageRecordMissing:
			classification = repairClassificationMissingImageRecord
			message = fmt.Sprintf("missing image record for local RWO volume %s: lastKnownImageID=%d lastKnownNode=%s lastKnownNodeUID=%s lastKnownVMID=%d lastKnownDiskID=%d lastKnownTarget=%s requestedNode=%s evidenceSource=%s bootstrapped=%t", volumeID, lastKnownImageID, lastKnownNode, lastKnownNodeUID, lastKnownVMID, lastKnownDiskID, lastKnownTarget, requestedNode, firstNonEmpty(historySource, "volume_history"), history.Bootstrapped)
		case opennebula.VolumeLookupProviderInconsistent:
			classification = repairClassificationProviderLookupInconsistent
			message = fmt.Sprintf("provider lookup inconsistent for local RWO volume %s: %s evidenceSource=%s bootstrapped=%t", volumeID, firstNonEmpty(result.Message, "OpenNebula lookup resolved an inconsistent image state"), firstNonEmpty(historySource, "volume_history"), history.Bootstrapped)
		default:
			return nil
		}
	}

	state := VolumeRepairState{
		Version:                 stateObjectVersion,
		VolumeID:                volumeID,
		Classification:          classification,
		Reason:                  queueReasonRepairRequired,
		Message:                 message,
		RequestedNode:           strings.TrimSpace(requestedNode),
		LastKnownNodeName:       lastKnownNode,
		LastKnownNodeUID:        lastKnownNodeUID,
		LastKnownOpenNebulaVMID: lastKnownVMID,
		LastKnownImageID:        lastKnownImageID,
		LastKnownDiskID:         lastKnownDiskID,
		LastKnownTarget:         lastKnownTarget,
		LastKnownDeviceSerial:   lastKnownSerial,
		EvidenceSource:          evidenceSource,
		LastHealthyIdentity:     history.LastHealthyIdentity,
	}
	persisted, err := s.driver.volumeRepairState.Mark(ctx, state)
	if err != nil {
		return status.Errorf(codes.FailedPrecondition, "%s", message)
	}
	s.driver.metrics.RecordVolumeRepairState(persisted.Classification, "observed")
	s.recordPVCWarningFromRuntimeContext(ctx, runtimeCtx, eventReasonVolumeRepairRequired, message)
	return status.Error(codes.FailedPrecondition, message)
}

func (s *ControllerServer) lookupVolumeForPublish(ctx context.Context, volumeID, requestedNode string) (*opennebula.VolumeLookupResult, VolumeHistoryRecord, *VolumeRuntimeContext, error) {
	return s.lookupVolumeForPublishWithContext(ctx, volumeID, requestedNode, nil)
}

func (s *ControllerServer) lookupVolumeForPublishWithContext(ctx context.Context, volumeID, requestedNode string, runtimeCtx *VolumeRuntimeContext) (*opennebula.VolumeLookupResult, VolumeHistoryRecord, *VolumeRuntimeContext, error) {
	result, history, resolvedCtx, err := s.lookupVolumeForAttachmentWithContext(ctx, volumeID, requestedNode, runtimeCtx)
	if err == nil && result.ImageID == 0 {
		return result, history, resolvedCtx, status.Error(codes.Unavailable, "volume identity is unknown")
	}
	return result, history, resolvedCtx, err
}

func lookupProvesImageZero(result *opennebula.VolumeLookupResult, volumeID string) bool {
	metadata := result.AttachmentMetadata
	return metadata != nil && metadata.ImageID == 0 && strings.TrimSpace(volumeID) != "" &&
		metadata.VolumeHandle == volumeID && metadata.ImageName == volumeID
}

func (s *ControllerServer) lookupVolumeForAttachmentWithContext(ctx context.Context, volumeID, requestedNode string, runtimeCtx *VolumeRuntimeContext) (*opennebula.VolumeLookupResult, VolumeHistoryRecord, *VolumeRuntimeContext, error) {
	history := s.currentVolumeHistory(volumeID)
	if runtimeCtx == nil {
		if ctxRuntime, ok := runtimeContextFromContext(ctx); ok && ctxRuntime != nil {
			runtimeCtx = ctxRuntime
		}
	}
	if runtimeCtx == nil && s != nil && s.driver != nil && s.driver.kubeRuntime != nil && s.driver.kubeRuntime.enabled {
		if resolved, err := s.driver.kubeRuntime.ResolveVolumeRuntimeContext(ctx, volumeID); err == nil {
			runtimeCtx = resolved
		}
	}
	if inspector, ok := s.volumeProvider.(opennebula.VolumeLookupInspector); ok {
		result, err := inspector.InspectVolumeLookup(ctx, volumeID, requestedNode)
		if err != nil {
			if errors.Is(err, opennebula.ErrVolumeNotFound) {
				result = &opennebula.VolumeLookupResult{Status: opennebula.VolumeLookupNotFound, VolumeHandle: volumeID, RequestedNode: requestedNode}
			} else if status.Code(err) == codes.FailedPrecondition {
				return nil, history, runtimeCtx, err
			} else {
				return nil, history, runtimeCtx, status.Errorf(codes.Unavailable, "volume lookup is unknown: %v", err)
			}
		}
		if result == nil {
			return nil, history, runtimeCtx, status.Error(codes.Unavailable, "volume lookup returned no observation")
		}
		if result.Status != opennebula.VolumeLookupPresent {
			history = s.refreshVolumeHistory(ctx, volumeID)
			history = s.bootstrapVolumeHistoryEvidence(ctx, volumeID, runtimeCtx, history)
		}
		switch result.Status {
		case opennebula.VolumeLookupPresent:
			if result.ImageID < 0 || (result.ImageID == 0 && !lookupProvesImageZero(result, volumeID)) {
				return result, history, runtimeCtx, status.Error(codes.Unavailable, "volume identity is unknown")
			}
			return result, history, runtimeCtx, nil
		case opennebula.VolumeLookupNotFound:
			if !volumeHistoryHasLocalHistoricalEvidence(history, runtimeCtx) {
				return result, history, runtimeCtx, fmt.Errorf("%w: %w", opennebula.ErrVolumeNotFound, status.Error(codes.NotFound, "volume not found"))
			}
			repairResult := *result
			repairResult.Status = opennebula.VolumeLookupImageRecordMissing
			repairResult.Message = firstNonEmpty(repairResult.Message, "provider lookup returned not found for a historically local RWO volume")
			return &repairResult, history, runtimeCtx, s.classifyRepairRequiredLookup(ctx, volumeID, requestedNode, runtimeCtx, history, &repairResult)
		case opennebula.VolumeLookupImageRecordMissing, opennebula.VolumeLookupProviderInconsistent:
			if volumeHistoryHasLocalHistoricalEvidence(history, runtimeCtx) {
				return result, history, runtimeCtx, s.classifyRepairRequiredLookup(ctx, volumeID, requestedNode, runtimeCtx, history, result)
			}
			return result, history, runtimeCtx, status.Error(codes.FailedPrecondition, firstNonEmpty(result.Message, "provider volume observations are inconsistent"))
		}
		return result, history, runtimeCtx, status.Error(codes.Unavailable, "volume lookup state is unknown")
	}

	imageID, sizeBytes, err := s.volumeProvider.VolumeExists(ctx, volumeID)
	if err != nil && !errors.Is(err, opennebula.ErrVolumeNotFound) && !opennebula.IsAuthoritativeVolumeAbsence(err) {
		return nil, history, runtimeCtx, status.Errorf(codes.Unavailable, "volume lookup is unknown: %v", err)
	}
	if err != nil || imageID == -1 {
		history = s.refreshVolumeHistory(ctx, volumeID)
		history = s.bootstrapVolumeHistoryEvidence(ctx, volumeID, runtimeCtx, history)
		if !volumeHistoryHasLocalHistoricalEvidence(history, runtimeCtx) {
			return nil, history, runtimeCtx, fmt.Errorf("%w: %w", opennebula.ErrVolumeNotFound, status.Error(codes.NotFound, "volume not found"))
		}
		result := &opennebula.VolumeLookupResult{
			Status:        opennebula.VolumeLookupImageRecordMissing,
			VolumeHandle:  volumeID,
			RequestedNode: requestedNode,
		}
		return result, history, runtimeCtx, s.classifyRepairRequiredLookup(ctx, volumeID, requestedNode, runtimeCtx, history, result)
	}
	if imageID < 0 {
		return nil, history, runtimeCtx, status.Error(codes.Unavailable, "volume identity is unknown")
	}
	return &opennebula.VolumeLookupResult{
		Status:        opennebula.VolumeLookupPresent,
		VolumeHandle:  volumeID,
		RequestedNode: requestedNode,
		ImageID:       imageID,
		SizeBytes:     int64(sizeBytes),
	}, history, runtimeCtx, nil
}

func (s *ControllerServer) bootstrapVolumeHistoryEvidence(ctx context.Context, volumeID string, runtimeCtx *VolumeRuntimeContext, history VolumeHistoryRecord) VolumeHistoryRecord {
	if s == nil || s.driver == nil || s.driver.volumeHistory == nil || volumeHistoryHasObservedSuccess(history) {
		return history
	}
	record, seeded, err := s.driver.volumeHistory.SeedFromRuntimeContext(ctx, volumeID, runtimeCtx)
	if err != nil {
		klog.V(3).InfoS("Failed to bootstrap volume history evidence", "volumeID", volumeID, "err", err)
		return history
	}
	if seeded {
		s.driver.metrics.RecordVolumeHistory("bootstrap", "persisted")
		return record
	}
	if strings.TrimSpace(record.VolumeID) != "" {
		return record
	}
	return history
}

func (s *ControllerServer) currentVolumeHistory(volumeID string) VolumeHistoryRecord {
	if s == nil || s.driver == nil || s.driver.volumeHistory == nil {
		return VolumeHistoryRecord{}
	}
	if record, ok := s.driver.volumeHistory.Get(volumeID); ok {
		return record
	}
	return VolumeHistoryRecord{}
}

func (s *ControllerServer) refreshVolumeHistory(ctx context.Context, volumeID string) VolumeHistoryRecord {
	if s == nil || s.driver == nil || s.driver.volumeHistory == nil || strings.TrimSpace(volumeID) == "" {
		return VolumeHistoryRecord{}
	}
	if err := s.driver.volumeHistory.RefreshEntry(ctx, volumeID); err != nil {
		klog.V(3).InfoS("Failed to refresh volume history state", "volumeID", volumeID, "err", err)
	}
	if record, ok := s.driver.volumeHistory.Get(volumeID); ok {
		return record
	}
	return VolumeHistoryRecord{}
}

func parseIntOrZero(value string) int {
	parsed, err := strconv.Atoi(strings.TrimSpace(value))
	if err != nil {
		return 0
	}
	return parsed
}

func identityField(identity *LocalDiskIdentity, getter func(*LocalDiskIdentity) string) string {
	if identity == nil || getter == nil {
		return "unknown"
	}
	value := strings.TrimSpace(getter(identity))
	if value == "" {
		return "unknown"
	}
	return value
}

func (s *ControllerServer) repairStateForQueue(ctx context.Context, volumeID string) (VolumeRepairState, bool, error) {
	if s == nil || s.driver == nil || s.driver.volumeRepairState == nil {
		return VolumeRepairState{}, false, nil
	}
	return s.driver.volumeRepairState.GetCurrent(ctx, volumeID)
}

func (s *ControllerServer) recordActiveRepairStateEvent(ctx context.Context, runtimeCtx *VolumeRuntimeContext, state VolumeRepairState) {
	if runtimeCtx == nil {
		return
	}
	s.recordPVCWarningFromRuntimeContext(ctx, runtimeCtx, eventReasonVolumeRepairRequired, firstNonEmpty(state.Message, fmt.Sprintf("repair-required state %s is active", state.Classification)))
}

func (s *ControllerServer) activeVolumeQuarantine(ctx context.Context, volumeID string) (VolumeQuarantineState, bool, error) {
	if s == nil || s.driver == nil || s.driver.volumeQuarantine == nil {
		return VolumeQuarantineState{}, false, nil
	}
	if err := s.driver.volumeQuarantine.RefreshEntry(ctx, volumeID); err != nil {
		return VolumeQuarantineState{}, false, attachmentEvidenceUnavailable("volume quarantine is unverified", err)
	}
	state, active := s.driver.volumeQuarantine.GetActive(volumeID, time.Now().UTC())
	return state, active, nil
}

func (s *ControllerServer) activeHostArtifactQuarantine(ctx context.Context, volumeID string) (bool, error) {
	if s == nil || s.driver == nil || s.driver.hostArtifactQuarantine == nil {
		return false, nil
	}
	if err := s.driver.hostArtifactQuarantine.RefreshVolume(ctx, volumeID); err != nil {
		return false, attachmentEvidenceUnavailable("host artifact quarantine is unverified", err)
	}
	now := time.Now().UTC()
	for _, state := range s.driver.hostArtifactQuarantine.Snapshot() {
		if strings.TrimSpace(state.VolumeID) == strings.TrimSpace(volumeID) && state.ExpiresAt.After(now) {
			return true, nil
		}
	}
	return false, nil
}

func (s *ControllerServer) recordCrossNodeOverrideUsed(ctx context.Context, binding *VolumeRuntimeContext) {
	s.driver.kubeRuntime.emitNamespacedEvent(ctx, binding.PVCNamespace, binding.PVCName, binding.PVCUID,
		"PersistentVolumeClaim", corev1.EventTypeNormal, eventReasonCrossNodeOverrideUsed, "verified the protected cross-node attachment")
}
