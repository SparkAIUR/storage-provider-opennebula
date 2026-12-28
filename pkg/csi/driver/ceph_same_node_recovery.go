package driver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/klog/v2"
)

// cephRetentionAuthority contains only identity and authority facts that must
// remain unchanged across the two bounded provider/Kubernetes observations.
// Resource versions and node heartbeats are deliberately not authority tokens.
type cephRetentionAuthority struct {
	PVName, PVCNamespace, PVCName, VAName string
	PVUID, PVCUID, NodeUID, VAUID         types.UID
	Capacity                              int64
	RequestedCapacity                     string
	ConsumerUIDs                          []string
	History                               VolumeHistoryRecord
	AttachmentMetadata                    map[string]string
	AdoptedTarget                         string
}

func cephRetentionUnavailable(message string, err error) error {
	return attachmentEvidenceUnavailable("cannot safely retain Ceph attachment: "+message, err)
}

// rescueCephSameNodeUnpublish completes only logical deletion of a stale VA.
// The disk stays owned by the same VM; no physical detach is asserted or recorded.
// This is separate from local-only maintenance and sticky-grace eligibility.
func (s *ControllerServer) rescueCephSameNodeUnpublish(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest, imageID, nodeID int, runtimeCtx *VolumeRuntimeContext) (handled bool, response *csi.ControllerUnpublishVolumeResponse, resultErr error) {
	defer func() {
		if handled && ctx.Err() != nil {
			response = nil
			resultErr = status.FromContextError(ctx.Err()).Err()
		}
	}()
	if s == nil || s.driver == nil || req == nil || s.driver.kubeRuntime == nil || !s.driver.kubeRuntime.enabled {
		return false, nil, nil
	}
	if s.driver.operationLocks == nil {
		return true, nil, cephRetentionUnavailable("operation locks are unavailable", nil)
	}
	release, err := s.driver.operationLocks.AcquireContext(ctx, controllerNodeLockKey(req.NodeId), controllerVolumeLockKey(req.VolumeId))
	if err != nil {
		return true, nil, status.FromContextError(err).Err()
	}
	defer release()
	desired, err := s.driver.kubeRuntime.DesiredNodeForVolume(ctx, req.VolumeId)
	if err != nil {
		return true, nil, cephRetentionUnavailable("desired-node lookup failed", err)
	}
	if desired.MultipleNodes {
		return true, nil, cephRetentionUnavailable("volume has consumers on multiple nodes", nil)
	}
	if !desired.Desired || desired.NodeName != req.NodeId {
		return false, nil, nil
	}
	if desired.DemandSource != volumeDemandSourceActivePod {
		return true, nil, cephRetentionUnavailable("current active Pod demand is unverified", nil)
	}
	if enabled, known := s.driver.PluginConfig.GetBool(config.StuckAttachmentReconcilerEnabledVar); known && !enabled {
		return true, nil, status.Error(codes.FailedPrecondition, "Ceph same-node retention requires the attachment reconciler for durable orphan cleanup")
	}
	first, err := s.cephRetentionAuthority(ctx, req, runtimeCtx, nodeID, -1)
	if err != nil {
		return true, nil, err
	}
	inspector, ok := s.volumeProvider.(opennebula.SameNodeRetentionInspector)
	if !ok {
		return true, nil, cephRetentionUnavailable("provider cannot verify stable same-node retention", nil)
	}
	firstDisk, err := inspector.InspectSameNodeRetention(ctx, req.VolumeId, req.NodeId)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return true, nil, status.FromContextError(ctxErr).Err()
	}
	if err != nil {
		return true, nil, cephRetentionUnavailable("provider observation failed", err)
	}
	if err := validateCephRetentionDisk(req, imageID, nodeID, first, firstDisk); err != nil {
		return true, nil, err
	}
	// A second owner census and fresh VM observation bounds external changes;
	// controller locks serialize our own operations but are not provider fencing.
	firstObservation := *firstDisk
	lastDisk, err := inspector.InspectSameNodeRetention(ctx, req.VolumeId, req.NodeId)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return true, nil, status.FromContextError(ctxErr).Err()
	}
	if err != nil {
		return true, nil, cephRetentionUnavailable("provider recheck failed", err)
	}
	if lastDisk == nil || !opennebula.DeviceSerialMatchesImage(lastDisk.DeviceSerial, imageID) {
		return true, nil, cephRetentionUnavailable("provider identity or capacity changed during retention checks", nil)
	}
	lastObservation := *lastDisk
	lastObservation.DeviceSerial = firstObservation.DeviceSerial
	if firstObservation != lastObservation {
		return true, nil, cephRetentionUnavailable("provider identity or capacity changed during retention checks", nil)
	}
	lastRuntime, err := s.driver.kubeRuntime.ResolveVolumeRuntimeContext(ctx, req.VolumeId)
	if err != nil {
		return true, nil, cephRetentionUnavailable("final volume runtime lookup failed", err)
	}
	last, err := s.cephRetentionAuthority(ctx, req, lastRuntime, nodeID, lastDisk.DiskID)
	if err != nil {
		return true, nil, err
	}
	if !reflect.DeepEqual(first, last) {
		return true, nil, cephRetentionUnavailable("Kubernetes identity or demand changed during retention checks", nil)
	}
	if err := ctx.Err(); err != nil {
		return true, nil, status.FromContextError(err).Err()
	}
	s.driver.metrics.RecordSameNodeRestartReuse("disk")
	if recorder := s.driver.kubeRuntime.recorder; recorder != nil {
		recorder.Event(&corev1.ObjectReference{
			APIVersion: "v1", Kind: "PersistentVolumeClaim", Namespace: last.PVCNamespace, Name: last.PVCName, UID: last.PVCUID,
		}, corev1.EventTypeNormal, eventReasonSameNodeDetachRescued, "retained the Ceph disk on the same node while completing logical attachment deletion")
	}
	return true, &csi.ControllerUnpublishVolumeResponse{}, nil
}

func validateCephRetentionDisk(req *csi.ControllerUnpublishVolumeRequest, imageID, nodeID int, authority *cephRetentionAuthority, disk *opennebula.SameNodeRetentionEvidence) error {
	if disk == nil || disk.VolumeID != req.VolumeId || disk.ImageID != imageID || disk.NodeID != nodeID || disk.DiskID < 0 || disk.Target == "" || disk.DeviceSerial == "" || disk.SizeBytes != authority.Capacity {
		return cephRetentionUnavailable("provider proof does not match the bound volume, VM or capacity", nil)
	}
	if err := validateAttachmentImageAssertions(authority.AttachmentMetadata, disk.ImageID); err != nil {
		return cephRetentionUnavailable("VolumeAttachment device identity contradicts the pinned image", err)
	}
	if target, present := authority.AttachmentMetadata["volumeName"]; present &&
		firstNonEmpty(authority.AdoptedTarget, strings.TrimPrefix(strings.TrimSpace(target), "/dev/")) != disk.Target {
		return cephRetentionUnavailable("VolumeAttachment target contradicts the current device", nil)
	}
	history := authority.History
	if !cephHistoryHasObservedAuthority(history) {
		return cephRetentionUnavailable("history has no observed success authority", nil)
	}
	for key, expected := range map[string]string{paramPVName: authority.PVName, paramPVCName: authority.PVCName, paramPVCNamespace: authority.PVCNamespace} {
		if observed, present := authority.AttachmentMetadata[key]; present && strings.TrimSpace(observed) != expected {
			return cephRetentionUnavailable("VolumeAttachment metadata contradicts the current binding", nil)
		}
	}
	if history.LastSuccessfulImageID != disk.ImageID || history.LastSuccessfulNodeName != req.NodeId || history.LastSuccessfulNodeUID != string(authority.NodeUID) || history.LastSuccessfulOpenNebulaVMID <= 0 || history.LastSuccessfulOpenNebulaVMID != disk.NodeID {
		return cephRetentionUnavailable("observed volume history does not match image and node identity", nil)
	}
	if (history.LastSuccessfulDiskID != nil && *history.LastSuccessfulDiskID != disk.DiskID) ||
		(history.LastSuccessfulTarget != "" && history.LastSuccessfulTarget != disk.Target) ||
		(history.LastSuccessfulDeviceSerial != "" && !opennebula.DeviceSerialMatchesImage(history.LastSuccessfulDeviceSerial, imageID)) {
		return cephRetentionUnavailable("current device identity contradicts observed history", nil)
	}
	if !opennebula.DeviceSerialMatchesImage(disk.DeviceSerial, imageID) {
		return cephRetentionUnavailable("device serial does not identify the pinned image", nil)
	}
	return nil
}

func cephRetentionAccessMode(modes []corev1.PersistentVolumeAccessMode) bool {
	return len(modes) == 1 && hasSingleWriterAccessMode(modes)
}

// Unused=False reports a Pod reference, not resize progress or proof of
// same-node demand. Ignore at most one such condition. Duplicates, conflicting
// usage reports and unknown conditions still block retention.
func retentionCapacityConditions(pvc *corev1.PersistentVolumeClaim) []corev1.PersistentVolumeClaimCondition {
	conditions := pvc.Status.Conditions
	for i, condition := range conditions {
		if condition.Type == corev1.PersistentVolumeClaimUnused && condition.Status == corev1.ConditionFalse {
			return slices.Delete(slices.Clone(conditions), i, i+1)
		}
	}
	return conditions
}

func completedRetentionCapacity(pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim) (int64, string, bool) {
	completed := pv.Spec.Capacity.Storage()
	requested := pvc.Spec.Resources.Requests.Storage()
	capacity := completed.Value()
	ok := requested.Sign() > 0 && requested.Cmp(*completed) <= 0 && capacity > 0 &&
		pvc.Status.Capacity.Storage().Cmp(*completed) == 0 && len(retentionCapacityConditions(pvc)) == 0 && len(pvc.Status.AllocatedResourceStatuses) == 0
	return capacity, requested.String(), ok
}

func (s *ControllerServer) cephRetentionAuthority(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest, runtimeCtx *VolumeRuntimeContext, nodeID, diskID int) (*cephRetentionAuthority, error) {
	backend, err := runtimeCtx.verifiedAttachmentBackend()
	if err != nil || !isCephBackend(backend) {
		return nil, cephRetentionUnavailable("Ceph backend identity changed", err)
	}
	runtime := s.driver.kubeRuntime
	pv, err := runtime.client.CoreV1().PersistentVolumes().Get(ctx, runtimeCtx.PVName, metav1.GetOptions{})
	if err != nil {
		return nil, cephRetentionUnavailable("PV lookup failed", err)
	}
	currentBackend, backendErr := persistentVolumeBackend(pv)
	if pv.UID == "" || pv.DeletionTimestamp != nil || pv.Status.Phase != corev1.VolumeBound || pv.Spec.CSI == nil || pv.Spec.CSI.Driver != s.driver.name || pv.Spec.CSI.VolumeHandle != req.VolumeId || pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.UID == "" || backendErr != nil || !isCephBackend(currentBackend) {
		return nil, cephRetentionUnavailable("bound PV identity is incomplete or inconsistent", nil)
	}
	pvc, err := runtime.client.CoreV1().PersistentVolumeClaims(pv.Spec.ClaimRef.Namespace).Get(ctx, pv.Spec.ClaimRef.Name, metav1.GetOptions{})
	if err != nil {
		return nil, cephRetentionUnavailable("PVC lookup failed", err)
	}
	if pvc.UID != pv.Spec.ClaimRef.UID || pvc.UID == "" || pvc.DeletionTimestamp != nil || pvc.Status.Phase != corev1.ClaimBound || pvc.Spec.VolumeName != pv.Name {
		return nil, cephRetentionUnavailable("bound PVC identity changed or is incomplete", nil)
	}
	if !cephRetentionAccessMode(pv.Spec.AccessModes) || !slices.Equal(pv.Spec.AccessModes, pvc.Spec.AccessModes) {
		return nil, status.Error(codes.FailedPrecondition, "Ceph same-node retention requires matching RWO or RWOP access modes")
	}
	capacity, requestedCapacity, ok := completedRetentionCapacity(pv, pvc)
	if !ok {
		// Distinguish a verified filesystem resize wait for diagnostics only.
		// Ordinary retention still requires fully completed capacity.
		reason := "ceph_retention_capacity_unverified"
		if markedFilesystemResizePending(pv, pvc) {
			reason = "ceph_retention_filesystem_resize_pending"
		}
		return nil, csiReasonError(codes.Unavailable, "cannot safely retain Ceph attachment: PVC capacity is pending or inconsistent", reason, nil)
	}
	identity, err := runtime.NodeIdentity(ctx, req.NodeId)
	if err != nil {
		return nil, cephRetentionUnavailable("node identity lookup failed", err)
	}
	if !identity.Exists || !identity.Ready || identity.Deleting || identity.UID == "" {
		return nil, cephRetentionUnavailable("node identity is unknown or not Ready", nil)
	}
	authority := &cephRetentionAuthority{PVName: pv.Name, PVUID: pv.UID, PVCNamespace: pvc.Namespace, PVCName: pvc.Name, PVCUID: pvc.UID, NodeUID: types.UID(identity.UID), Capacity: capacity, RequestedCapacity: requestedCapacity}
	attachments, err := s.detachVolumeAttachments(ctx, pv.Name, "")
	if err != nil {
		return nil, cephRetentionUnavailable("VolumeAttachment lookup failed", err)
	}
	for name, va := range attachments {
		if authority.VAUID != "" || va.attacher != s.driver.name || va.node != req.NodeId || va.uid == "" || !va.deleting || !va.attached {
			return nil, cephRetentionUnavailable("deleting VolumeAttachment ownership is ambiguous or unverified", nil)
		}
		authority.VAName = name
		authority.VAUID = va.uid
		authority.AttachmentMetadata = va.metadata
	}
	if authority.VAName == "" {
		return nil, cephRetentionUnavailable("owned deleting VolumeAttachment was not observed", nil)
	}
	if backend, present := authority.AttachmentMetadata[annotationBackend]; present && !isCephBackend(backend) {
		return nil, cephRetentionUnavailable("VolumeAttachment backend contradicts Ceph binding", nil)
	}
	currentRuntime := &VolumeRuntimeContext{PVName: pv.Name, PVCNamespace: pvc.Namespace, PVCName: pvc.Name, PVCUID: pvc.UID, PVAnnotations: cloneStringMap(pv.Annotations), PVCAnnotations: cloneStringMap(pvc.Annotations), Backend: backend, AccessModes: append([]corev1.PersistentVolumeAccessMode(nil), pv.Spec.AccessModes...)}
	control := resolvedRecoveryControlState(req.VolumeId, currentRuntime, VolumeRecoveryControlState{})
	if control.Invalid || control.Active() {
		return nil, status.Error(codes.FailedPrecondition, "Ceph same-node retention is blocked by active or invalid recovery controls")
	}
	history, err := s.readAttachmentHistory(ctx, req.VolumeId)
	if err != nil {
		return nil, cephRetentionUnavailable("volume history read failed", err)
	}
	if history.VolumeID != req.VolumeId || !cephHistoryHasObservedAuthority(history) {
		return nil, cephRetentionUnavailable("observed volume history is unavailable", nil)
	}
	if target, present := authority.AttachmentMetadata["volumeName"]; present &&
		strings.TrimPrefix(strings.TrimSpace(target), "/dev/") != history.LastSuccessfulTarget &&
		authority.AttachmentMetadata[publishContextRecoveryAdoptedDevice] != "" {
		if err := s.driver.volumeRecoveryControl.verifyAdoptedGuestTarget(ctx, req.VolumeId, req.NodeId, pv.Name, pvc, history, authority.AttachmentMetadata); err != nil {
			return nil, err
		}
		authority.AdoptedTarget = history.LastSuccessfulTarget
	}
	if err := validatePVImageAssertions(pv.Spec.CSI.VolumeAttributes, history.LastSuccessfulImageID); err != nil {
		return nil, err
	}
	target := opennebula.HostArtifactAttachmentTarget{
		NodeName: req.NodeId, VMID: nodeID, DiskID: diskID, ImageID: history.LastSuccessfulImageID,
	}
	if err := s.attachmentProtectionChecks(ctx, req.VolumeId, currentRuntime, target); err != nil {
		return nil, err
	}
	authority.History = history
	if err := s.recheckAttachmentAuthority(ctx, req.VolumeId, currentRuntime, target, pv, pvc, false); err != nil {
		return nil, err
	}
	readConsumers := func() ([]string, error) {
		var consumers []string
		pods, err := runtime.client.CoreV1().Pods(pvc.Namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			return nil, cephRetentionUnavailable("current Pod demand lookup failed", err)
		}
		for _, pod := range pods.Items {
			if pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
				continue
			}
			referencesPVC, err := podReferencesClaim(&pod, pvc.Name, pvc)
			if err != nil {
				return nil, cephRetentionUnavailable("current Pod claim is unverified", err)
			}
			if !referencesPVC {
				continue
			}
			if pod.UID == "" || pod.Spec.NodeName != req.NodeId {
				return nil, cephRetentionUnavailable("current Pod demand is ambiguous or cross-node", nil)
			}
			consumers = append(consumers, string(pod.UID))
		}
		if len(consumers) == 0 {
			return nil, cephRetentionUnavailable("current same-node Pod demand disappeared", nil)
		}
		if pv.Spec.AccessModes[0] == corev1.ReadWriteOncePod && len(consumers) != 1 {
			return nil, cephRetentionUnavailable("RWOP volume has multiple consumers", nil)
		}
		sort.Strings(consumers)
		return consumers, nil
	}
	authority.ConsumerUIDs, err = readConsumers()
	if err != nil {
		return nil, err
	}
	currentNode, err := runtime.NodeIdentity(ctx, req.NodeId)
	if err != nil || !currentNode.Exists || !currentNode.Ready || currentNode.Deleting || currentNode.UID != identity.UID {
		return nil, cephRetentionUnavailable("node identity or readiness changed during retention checks", err)
	}
	if err := s.recheckAttachmentAuthority(ctx, req.VolumeId, currentRuntime, target, pv, pvc, false); err != nil {
		return nil, err
	}
	finalConsumers, err := readConsumers()
	if err != nil {
		return nil, err
	}
	if !slices.Equal(authority.ConsumerUIDs, finalConsumers) {
		return nil, cephRetentionUnavailable("current Pod demand changed during retention checks", nil)
	}
	finalNode, err := runtime.NodeIdentity(ctx, req.NodeId)
	if err != nil || finalNode != currentNode {
		return nil, cephRetentionUnavailable("node identity or readiness changed during retention checks", err)
	}
	if err := s.recheckDetachVolumeAttachments(ctx, pv.Name, "", attachments); err != nil {
		return nil, err
	}
	if err := s.recheckAttachmentBinding(ctx, pv, pvc, false); err != nil {
		return nil, err
	}
	return authority, nil
}

func (s *ControllerServer) attachmentProtectionChecks(ctx context.Context, volumeID string, runtimeCtx *VolumeRuntimeContext, target opennebula.HostArtifactAttachmentTarget) error {
	if s.driver.volumeRepairState == nil || s.driver.volumeQuarantine == nil || s.driver.hostArtifactQuarantine == nil {
		return attachmentEvidenceUnavailable("protection state managers are unavailable", nil)
	}
	repair, active, err := s.driver.volumeRepairState.GetCurrent(ctx, volumeID)
	if err != nil {
		return attachmentEvidenceUnavailable("cannot verify current volume repair state", err)
	}
	if active {
		const message = "volume repair is required before attachment changes"
		s.recordPVCWarningFromRuntimeContext(ctx, runtimeCtx, eventReasonVolumeRepairRequired, message)
		s.driver.metrics.RecordVolumeRepairState(repair.Classification, "active")
		return status.Error(codes.FailedPrecondition, message)
	}
	quarantine := s.driver.volumeQuarantine
	volumeCM, err := quarantine.runtime.GetConfigMap(ctx, quarantine.namespace, volumeQuarantineStateConfigMapName)
	if err != nil && !apierrors.IsNotFound(err) {
		return attachmentEvidenceUnavailable("volume quarantine lookup failed", err)
	}
	var rawVolumeQuarantine string
	var volumeQuarantinePresent bool
	if err == nil {
		rawVolumeQuarantine, volumeQuarantinePresent = volumeCM.Data[volumeID]
	}
	if volumeQuarantinePresent {
		var state VolumeQuarantineState
		if decodeErr := decodeAttachmentQuarantine(rawVolumeQuarantine, &state); decodeErr != nil {
			return attachmentEvidenceUnavailable("volume quarantine is malformed", decodeErr)
		}
		if state.VolumeID != volumeID || (state.Reason == "" && state.Classification == "") || !validQuarantineObservation(state.FailureCount, state.FirstObservedAt, state.LastObservedAt, state.ExpiresAt) {
			return attachmentEvidenceUnavailable("volume quarantine identity or classification is unknown", nil)
		}
		if state.ExpiresAt.After(time.Now().UTC()) {
			return status.Error(codes.FailedPrecondition, "attachment change is blocked by volume quarantine")
		}
	}
	// RefreshVolume's legacy decoder skips malformed entries. Read and validate
	// this safety boundary directly so corrupt or unreadable state cannot permit ACK.
	manager := s.driver.hostArtifactQuarantine
	cm, err := manager.runtime.GetConfigMap(ctx, manager.namespace, hostArtifactStateConfigMapName)
	if err != nil && !apierrors.IsNotFound(err) {
		return attachmentEvidenceUnavailable("host artifact quarantine lookup failed", err)
	}
	targetKeys := hostArtifactTargetQuarantineKeys(target)
	if err == nil {
		for key, raw := range cm.Data {
			unrelated, err := hostArtifactRecordRoutesElsewhere(key, raw, volumeID, target)
			if err != nil {
				return attachmentEvidenceUnavailable("host artifact quarantine is malformed", err)
			}
			if unrelated {
				continue
			}
			var state HostArtifactQuarantineState
			if decodeErr := decodeAttachmentQuarantine(raw, &state); decodeErr != nil {
				return attachmentEvidenceUnavailable("host artifact quarantine is malformed", decodeErr)
			}
			recordTarget := opennebula.HostArtifactAttachmentTarget{VMID: state.VMID, NodeName: state.NodeName, DiskID: state.DiskID}
			recordVolume := strings.TrimSpace(state.VolumeID)
			matchesVolume := recordVolume == strings.TrimSpace(volumeID)
			expectedKey := firstNonEmpty(recordTarget.Key(), recordVolume)
			if state.Key != key || state.Key != expectedKey || recordVolume == "" ||
				!validQuarantineObservation(state.FailureCount, state.FirstObservedAt, state.LastObservedAt, state.ExpiresAt) {
				return attachmentEvidenceUnavailable("host artifact quarantine identity or expiry is unknown", nil)
			}
			if state.ImageID > 0 && target.ImageID > 0 && matchesVolume != (state.ImageID == target.ImageID) {
				return attachmentEvidenceUnavailable("host artifact quarantine contradicts volume ownership", nil)
			}
			if state.ExpiresAt.After(time.Now().UTC()) && (matchesVolume || slices.Contains(targetKeys, key)) {
				return status.Error(codes.FailedPrecondition, "attachment change is blocked by host artifact quarantine")
			}
		}
	}
	return nil
}

func attachmentEvidenceUnavailable(message string, err error) error {
	if err != nil {
		klog.V(2).InfoS("Attachment authority read failed", "check", message, "err", err)
	}
	return status.Error(codes.Unavailable, message)
}

func decodeAttachmentQuarantine(raw string, state any) error {
	if err := decodeCephRetentionProtection(raw, state); err != nil {
		return err
	}
	var fields struct {
		ExpiresAt *time.Time `json:"expiresAt"`
	}
	if err := json.Unmarshal([]byte(raw), &fields); err != nil {
		return err
	}
	if fields.ExpiresAt == nil {
		return fmt.Errorf("quarantine expiry is missing")
	}
	return nil
}

func validQuarantineObservation(count int, first, last, expiry time.Time) bool {
	return count > 0 && !first.IsZero() && !last.IsZero() && !last.Before(first) && (expiry.IsZero() || expiry.After(last))
}

// Unknown future fields are not evidence of an expired protection record.
func decodeCephRetentionProtection(raw string, target any) error {
	if strings.TrimSpace(raw) == "null" {
		return fmt.Errorf("protection record must be an object")
	}
	if err := requireUniqueAuthorityKeys(raw); err != nil {
		return err
	}
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err != nil {
			return err
		}
		return fmt.Errorf("protection record contains trailing JSON")
	}
	return nil
}

func cephHistoryHasObservedAuthority(history VolumeHistoryRecord) bool {
	return history.Version == stateObjectVersion && isCephBackend(history.Backend) &&
		volumeHistoryHasObservedSuccess(history) && !history.Bootstrapped &&
		(history.EvidenceSource == "" || history.EvidenceSource == volumeHistoryEvidenceSourceObserved)
}

var errAttachmentBackendUndeclared = errors.New("persistent volume backend is undeclared")

func verifiedAttachmentBackend(annotation, attribute string) (string, error) {
	annotation = strings.ToLower(strings.TrimSpace(annotation))
	attribute = strings.ToLower(strings.TrimSpace(attribute))
	if annotation != "" && attribute != "" && annotation != attribute {
		return "", fmt.Errorf("persistent volume backend assertions disagree")
	}
	backend := firstNonEmpty(annotation, attribute)
	switch backend {
	case "":
		return "", errAttachmentBackendUndeclared
	case "ceph", "cephfs", "local":
		return backend, nil
	default:
		return "", fmt.Errorf("persistent volume backend is unknown")
	}
}

func persistentVolumeBackend(pv *corev1.PersistentVolume) (string, error) {
	var attribute string
	if pv.Spec.CSI != nil {
		attribute = pv.Spec.CSI.VolumeAttributes[annotationBackend]
	}
	return verifiedAttachmentBackend(pv.Annotations[annotationBackend], attribute)
}

func (runtimeCtx *VolumeRuntimeContext) verifiedAttachmentBackend() (string, error) {
	if runtimeCtx == nil {
		return "", fmt.Errorf("volume runtime backend is unavailable")
	}
	return verifiedAttachmentBackend(runtimeCtx.Backend, runtimeCtx.backendAttribute)
}

func isCephBackend(backend string) bool {
	return strings.EqualFold(strings.TrimSpace(backend), "ceph")
}

func observedHistoryBackendForImage(history VolumeHistoryRecord, imageID int) string {
	if history.LastSuccessfulImageID != imageID || !volumeHistoryHasObservedSuccess(history) || history.Bootstrapped ||
		(history.EvidenceSource != "" && history.EvidenceSource != volumeHistoryEvidenceSourceObserved) {
		return ""
	}
	backend, _ := verifiedAttachmentBackend(history.Backend, "")
	return backend
}

func (s *ControllerServer) validationImagePinForHandle(ctx context.Context, volume string) (*int, error) {
	pv, err := s.ownedDeletionPV(ctx, volume)
	if err != nil {
		return nil, attachmentEvidenceUnavailable("validation PV identity is unreadable", err)
	}
	if pv == nil {
		return nil, nil
	}
	return s.validationPVImagePin(ctx, pv)
}

func (s *ControllerServer) validationPVImagePin(ctx context.Context, pv *corev1.PersistentVolume) (*int, error) {
	csi, ref := pv.Spec.CSI, pv.Spec.ClaimRef
	raw, present := csi.VolumeAttributes[opennebula.ValidationImageIDAttribute]
	if present {
		id, err := strconv.Atoi(raw)
		if err != nil || id < 0 || strconv.Itoa(id) != raw || ref == nil || ref.UID == "" ||
			pv.Name != "pvc-"+string(ref.UID) || csi.VolumeHandle != pv.Name {
			return nil, attachmentEvidenceUnavailable("validation PV image pin is unverified", nil)
		}
		return &id, nil
	}
	enrolled, err := s.pvHasValidationClaimContract(ctx, pv)
	if err != nil {
		return nil, err
	}
	if enrolled {
		return nil, attachmentEvidenceUnavailable("validation PV image pin is missing", nil)
	}
	return nil, nil
}

func (s *ControllerServer) pvHasValidationClaimContract(ctx context.Context, pv *corev1.PersistentVolume) (bool, error) {
	claim, err := s.driver.kubeRuntime.readScopedValidationClaim(ctx, pv.Spec.ClaimRef)
	if err != nil {
		return false, attachmentEvidenceUnavailable("validation claim authority is unreadable", err)
	}
	return claim != nil && hasValidationClaimContract(claim), nil
}

func (s *ControllerServer) checkSharedValidationClaim(ctx context.Context, volumeID string) error {
	metadata, err := opennebula.DecodeSharedVolumeID(volumeID)
	if err != nil {
		return attachmentEvidenceUnavailable("shared volume identity is unverified", err)
	}
	runtime := s.driver.kubeRuntime
	if runtime == nil || !runtime.enabled || runtime.inventoryNamespace == "" {
		return nil
	}
	pvs, err := runtime.ownedPVsForHandle(ctx, s.driver.name, volumeID, -1)
	if err != nil {
		return attachmentEvidenceUnavailable("shared validation PV is unreadable", err)
	}
	switch len(pvs) {
	case 0:
		return nil
	case 1:
		pv := pvs[0]
		return runtime.checkSharedValidationClaimReference(ctx, pv.Spec.ClaimRef, pv.Name, volumeID)
	}
	if metadata.Mode != opennebula.SharedVolumeModeStatic {
		return attachmentEvidenceUnavailable("shared validation PV is unreadable", nil)
	}
	return runtime.verifyOrdinaryStaticAliases(ctx, pvs, nil, nil)
}

func (r *KubeRuntime) verifyOrdinaryStaticAliases(ctx context.Context, pvs []*corev1.PersistentVolume, targetPVs map[string]struct{}, retired func(*corev1.PersistentVolume) bool) error {
	verifiedTargets := 0
	for _, pv := range pvs {
		ref := pv.Spec.ClaimRef
		available := pv.Status.Phase == corev1.VolumeAvailable && pv.DeletionTimestamp.IsZero()
		if ref == nil && available {
			continue
		}
		if ref == nil || len(validation.IsDNS1123Label(ref.Namespace)) != 0 ||
			len(validation.IsDNS1123Subdomain(ref.Name)) != 0 ||
			(ref.Kind != "" && ref.Kind != "PersistentVolumeClaim") || (ref.APIVersion != "" && ref.APIVersion != "v1") {
			return attachmentEvidenceUnavailable("shared validation PV is unreadable", nil)
		}
		scoped := r.scopedValidationClaimName(ref.Namespace, ref.Name)
		if ref.UID == "" && available && !scoped {
			continue
		}
		if strings.TrimSpace(string(ref.UID)) == "" {
			return attachmentEvidenceUnavailable("shared validation PV is unreadable", nil)
		}
		_, target := targetPVs[pv.Name]
		if scoped && !target && retired != nil && retired(pv) {
			continue
		}
		if scoped || target {
			if _, err := r.verifyOrdinaryStaticClaim(ctx, pv, true); err != nil {
				return err
			}
			if target {
				verifiedTargets++
			}
		}
	}
	if verifiedTargets != len(targetPVs) {
		return attachmentEvidenceUnavailable("exact static recovery PV binding is unverified", nil)
	}
	return nil
}

func (r *KubeRuntime) readBoundSharedClaim(ctx context.Context, pv *corev1.PersistentVolume) (*corev1.PersistentVolumeClaim, error) {
	ref := pv.Spec.ClaimRef
	if ref == nil || pv.Status.Phase != corev1.VolumeBound || !pv.DeletionTimestamp.IsZero() ||
		strings.TrimSpace(string(ref.UID)) == "" ||
		len(validation.IsDNS1123Label(ref.Namespace)) != 0 || len(validation.IsDNS1123Subdomain(ref.Name)) != 0 ||
		(ref.Kind != "" && ref.Kind != "PersistentVolumeClaim") || (ref.APIVersion != "" && ref.APIVersion != "v1") {
		return nil, attachmentEvidenceUnavailable("shared validation claim use is unverified", nil)
	}
	claim, replaced, err := r.attachmentClaim(ctx, pv)
	if err != nil || replaced || claim == nil || claim.Namespace != ref.Namespace || claim.Name != ref.Name ||
		claim.Status.Phase != corev1.ClaimBound || !claim.DeletionTimestamp.IsZero() {
		return nil, attachmentEvidenceUnavailable("shared validation claim use is unverified", err)
	}
	return claim, nil
}

func (r *KubeRuntime) verifyOrdinaryStaticClaim(ctx context.Context, pv *corev1.PersistentVolume, requireSelector bool) (bool, error) {
	claim, err := r.readBoundSharedClaim(ctx, pv)
	if err != nil {
		return false, err
	}
	if !r.scopedValidationClaimName(claim.Namespace, claim.Name) {
		return false, nil
	}
	selector, err := metav1.LabelSelectorAsSelector(claim.Spec.Selector)
	provenOrdinary := claim.Spec.Selector != nil && err == nil && !selector.Empty() && selector.Matches(labels.Set(pv.Labels))
	if possibleCephFSValidationClaim(claim, provenOrdinary) || (requireSelector && !provenOrdinary) {
		return false, attachmentEvidenceUnavailable("shared validation claim use is unverified", err)
	}
	return provenOrdinary, nil
}

func (s *ControllerServer) verifyPVImageAssertions(ctx context.Context, pv *corev1.PersistentVolume, imageID int, history VolumeHistoryRecord, imageAbsent bool, admittedBackend *string) error {
	attributes := pv.Spec.CSI.VolumeAttributes
	_, hasImage := attributes[publishContextOpenNebulaImageID]
	_, hasSerial := attributes[publishContextDeviceSerial]
	pin, err := s.validationPVImagePin(ctx, pv)
	if err != nil {
		return err
	}
	if pin != nil {
		if err := validatePVImageAssertions(attributes, imageID); err != nil {
			return err
		}
	}
	if pin == nil && !hasImage && !hasSerial && (admittedBackend == nil || *admittedBackend == "") {
		return nil
	}
	declared, err := persistentVolumeBackend(pv)
	if err != nil && !errors.Is(err, errAttachmentBackendUndeclared) {
		return attachmentEvidenceUnavailable("PV image backend is unverified", err)
	}
	historical := observedHistoryBackendForImage(history, imageID)
	var backend string
	if !imageAbsent {
		datastore, err := s.inspectVolumeDatastore(ctx, pv.Spec.CSI.VolumeHandle, imageID)
		if err != nil {
			return err
		}
		backend = datastore.Backend
		if admittedBackend != nil && *admittedBackend != "" && *admittedBackend != backend {
			return attachmentEvidenceUnavailable("PV deletion backend changed", nil)
		}
	} else if admittedBackend != nil && *admittedBackend != "" {
		backend = *admittedBackend
	} else {
		backend = historical
	}
	if backend != "" && ((declared != "" && declared != backend) ||
		(historical != "" && !strings.EqualFold(historical, backend))) {
		return attachmentEvidenceUnavailable("PV image backend contradicts verified evidence", nil)
	}
	if pin == nil && backend != "local" {
		if err := validatePVImageAssertions(attributes, imageID); err != nil {
			return err
		}
	}
	if !imageAbsent && admittedBackend != nil {
		*admittedBackend = backend
	}
	return nil
}

func (s *ControllerServer) verifyDetachPVImageAssertions(ctx context.Context, pv *corev1.PersistentVolume, imageID int, backend string) error {
	pin, err := s.validationPVImagePin(ctx, pv)
	if err != nil {
		return err
	}
	if pin != nil || isCephBackend(backend) {
		return validatePVImageAssertions(pv.Spec.CSI.VolumeAttributes, imageID)
	}
	return nil
}

func validatePVImageAssertions(attributes map[string]string, imageID int) error {
	if raw, pinned := attributes[opennebula.ValidationImageIDAttribute]; pinned && (imageID < 0 || raw != strconv.Itoa(imageID)) {
		return attachmentEvidenceUnavailable("validation PV image pin differs from the provider image", nil)
	}
	if validateAttachmentImageAssertions(attributes, imageID) != nil {
		return attachmentEvidenceUnavailable("PV image ID or device serial differs from the provider image", nil)
	}
	return nil
}

func validateAttachmentImageAssertions(metadata map[string]string, imageID int) error {
	if raw, present := metadata[publishContextOpenNebulaImageID]; present {
		observed, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || observed < 0 || observed != imageID {
			return fmt.Errorf("VolumeAttachment image identity does not match")
		}
	}
	if raw, present := metadata[publishContextDeviceSerial]; present && !opennebula.DeviceSerialMatchesImage(strings.TrimSpace(raw), imageID) {
		return fmt.Errorf("VolumeAttachment device serial does not match the image")
	}
	return nil
}

func (s *ControllerServer) readAttachmentHistory(ctx context.Context, volumeID string) (VolumeHistoryRecord, error) {
	manager := s.driver.volumeHistory
	if manager == nil {
		return VolumeHistoryRecord{}, fmt.Errorf("volume history manager is unavailable")
	}
	cm, err := manager.runtime.GetConfigMap(ctx, manager.namespace, volumeHistoryStateConfigMapName)
	if apierrors.IsNotFound(err) {
		return VolumeHistoryRecord{}, nil
	}
	if err != nil {
		return VolumeHistoryRecord{}, err
	}
	raw, present := cm.Data[volumeID]
	if !present {
		return VolumeHistoryRecord{}, nil
	}
	return decodeAttachmentHistory(raw, volumeID)
}

func decodeAttachmentHistory(raw, volumeID string) (VolumeHistoryRecord, error) {
	var history VolumeHistoryRecord
	if err := decodeCephRetentionProtection(raw, &history); err != nil {
		return VolumeHistoryRecord{}, err
	}
	if history.VolumeID != volumeID || (history.Version != stateObjectVersion && (history.Version != 0 || isCephBackend(history.Backend))) ||
		history.LastSuccessfulImageID < 0 || history.LastSuccessfulOpenNebulaVMID < 0 ||
		(history.LastSuccessfulDiskID != nil && *history.LastSuccessfulDiskID < 0) {
		return VolumeHistoryRecord{}, fmt.Errorf("volume history identity or schema is invalid")
	}
	return history, nil
}
