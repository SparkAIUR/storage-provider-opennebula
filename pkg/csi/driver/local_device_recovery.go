package driver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/container-storage-interface/spec/lib/go/csi"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"
)

const localDeviceStateConfigMapName = "opennebula-csi-node-device-state"

const (
	localDeviceFailureClassMissingDevice            = "device_missing"
	localDeviceFailureClassRuntimeAttachmentMissing = "runtime_attachment_missing"
	localDeviceFailureClassMountFailed              = "mount_failed"
	localDeviceFailureClassWrongIdentity            = "wrong_device_identity"

	localDeviceConfirmationStateInProgress     = "hotplug_in_progress"
	localDeviceConfirmationStatePending        = "pending_runtime_confirmation"
	localDeviceConfirmationStateConfirmed      = "confirmed_by_node"
	localDeviceConfirmationStateTimedOut       = "timed_out_waiting_for_node_confirmation"
	localDeviceConfirmationStateRepairRequired = "repair_required_runtime_attach_unconfirmed"

	localDeviceRecoveryMethodRuntimeRepublish        = "runtime_republish"
	localDeviceAttachmentStateMetadataAttached       = "metadata_attached"
	localDeviceAttachmentStateMetadataDetached       = "metadata_detached"
	localDeviceAttachmentStateRuntimeConfirmedByNode = "runtime_confirmed_by_node"
	localDeviceAttachmentStateRuntimeUnconfirmed     = "runtime_unconfirmed"
)

type LocalDeviceMissingReport struct {
	Node                   string             `json:"node"`
	VolumeID               string             `json:"volumeID"`
	VolumeName             string             `json:"volumeName,omitempty"`
	FailureClass           string             `json:"failureClass,omitempty"`
	ExpectedTarget         string             `json:"expectedTarget,omitempty"`
	DevicePath             string             `json:"devicePath,omitempty"`
	DeviceSerial           string             `json:"deviceSerial,omitempty"`
	OpenNebulaImageID      string             `json:"openNebulaImageID,omitempty"`
	FsType                 string             `json:"fsType,omitempty"`
	ResolvedBy             string             `json:"resolvedBy,omitempty"`
	ExpectedIdentity       *LocalDiskIdentity `json:"expectedIdentity,omitempty"`
	ObservedIdentity       *LocalDiskIdentity `json:"observedIdentity,omitempty"`
	PVCNamespace           string             `json:"pvcNamespace,omitempty"`
	PVCName                string             `json:"pvcName,omitempty"`
	PVName                 string             `json:"pvName,omitempty"`
	StagingTargetPath      string             `json:"stagingTargetPath,omitempty"`
	FirstObservedAt        time.Time          `json:"firstObservedAt"`
	LastObservedAt         time.Time          `json:"lastObservedAt"`
	Attempts               int                `json:"attempts"`
	LastError              string             `json:"lastError,omitempty"`
	RecoveryAttempts       int                `json:"recoveryAttempts,omitempty"`
	LastRecoveryAt         *time.Time         `json:"lastRecoveryAt,omitempty"`
	RecoveryMethod         string             `json:"recoveryMethod,omitempty"`
	RecoveryToken          string             `json:"recoveryToken,omitempty"`
	LastRecoveryError      string             `json:"lastRecoveryError,omitempty"`
	LastRecoveryOutcome    string             `json:"lastRecoveryOutcome,omitempty"`
	LastRecoverySignature  string             `json:"lastRecoverySignature,omitempty"`
	ConfirmationState      string             `json:"confirmationState,omitempty"`
	ConfirmationDeadline   *time.Time         `json:"confirmationDeadline,omitempty"`
	ConfirmationObservedAt *time.Time         `json:"confirmationObservedAt,omitempty"`
	AttachmentState        string             `json:"attachmentState,omitempty"`
	MetadataAttachedToNode bool               `json:"metadataAttachedToNode,omitempty"`
	MetadataNode           string             `json:"metadataNode,omitempty"`
	MetadataTarget         string             `json:"metadataTarget,omitempty"`
}

func (report *LocalDeviceMissingReport) recordFailureObservation(observedAt time.Time) bool {
	if report.FirstObservedAt.IsZero() || observedAt.Before(report.FirstObservedAt) {
		report.FirstObservedAt = observedAt
	}
	report.Attempts++
	if !observedAt.After(report.LastObservedAt) {
		return false
	}
	report.LastObservedAt = observedAt
	return true
}

type localDeviceRecoveryAttempt struct {
	Method           string
	ExpectedTarget   string
	AttachmentState  string
	MetadataAttached bool
	MetadataNode     string
	MetadataTarget   string
}

type localDeviceReportIdentity struct {
	PVCNamespace string
	PVCName      string
	PVName       string
}

func (ns *NodeServer) recordLocalDeviceMissing(ctx context.Context, volumeID, volumeName, stagingTargetPath string, publishContext map[string]string, cause error) {
	if ns == nil || ns.Driver == nil || ns.Driver.kubeRuntime == nil || !ns.Driver.kubeRuntime.enabled {
		return
	}
	if enabled, ok := ns.Driver.PluginConfig.GetBool(config.LocalDeviceRecoveryEnabledVar); ok && !enabled {
		return
	}
	volumeID = strings.TrimSpace(volumeID)
	node := strings.TrimSpace(ns.Driver.nodeID)
	if volumeID == "" || node == "" || opennebula.IsSharedFilesystemVolumeID(volumeID) {
		return
	}
	if backend := strings.TrimSpace(publishContext[annotationBackend]); backend != "" && !strings.EqualFold(backend, "local") {
		return
	}

	now := time.Now().UTC()
	key := localDeviceReportKey(node, volumeID)
	namespace := namespaceFromServiceAccount()
	identity := ns.localDeviceReportIdentity(ctx, volumeID, publishContext)
	var attempts int
	err := updateLocalDeviceReportIf(ctx, ns.Driver.kubeRuntime, namespace, key, func(report *LocalDeviceMissingReport) bool {
		if report.VolumeID != "" && (report.VolumeID != volumeID || report.Node != node) {
			return false
		}
		if localDeviceFailureClass(*report) == localDeviceFailureClassWrongIdentity || report.ConfirmationState == localDeviceConfirmationStateRepairRequired {
			return false
		}
		if !report.LastObservedAt.IsZero() && !now.After(report.LastObservedAt) {
			report.recordFailureObservation(now)
			return true
		}
		if report.ConfirmationState == localDeviceConfirmationStateConfirmed && report.LastRecoveryOutcome == localDeviceConfirmationStateConfirmed {
			*report = LocalDeviceMissingReport{}
		}
		report.Node = node
		report.VolumeID = volumeID
		report.VolumeName = strings.TrimSpace(volumeName)
		report.FailureClass = localDeviceFailureClassRuntimeAttachmentMissing
		report.ExpectedTarget = strings.TrimSpace(volumeName)
		report.DevicePath = ""
		report.DeviceSerial = strings.TrimSpace(publishContext[publishContextDeviceSerial])
		report.OpenNebulaImageID = strings.TrimSpace(publishContext[publishContextOpenNebulaImageID])
		report.FsType = ""
		report.ResolvedBy = ""
		report.PVCNamespace = identity.PVCNamespace
		report.PVCName = identity.PVCName
		report.PVName = identity.PVName
		report.StagingTargetPath = strings.TrimSpace(stagingTargetPath)
		report.recordFailureObservation(now)
		attempts = report.Attempts
		if report.ConfirmationState == "" {
			report.AttachmentState = localDeviceAttachmentStateRuntimeUnconfirmed
		}
		report.LastError = ""
		if cause != nil {
			report.LastError = cause.Error()
		}
		return true
	})
	if err != nil {
		klog.V(2).InfoS("Failed to persist local device missing report",
			"node", node, "volumeID", volumeID, "configMap", localDeviceStateConfigMapName, "err", err)
		return
	}
	if ns.Driver.metrics != nil {
		ns.Driver.metrics.RecordLocalVolumeHealth("device_missing", "reported")
	}
	minAttempts := 3
	if configured, ok := ns.Driver.PluginConfig.GetInt(config.LocalDeviceRecoveryMinAttemptsVar); ok && configured > 0 {
		minAttempts = configured
	}
	if attempts > 0 && (attempts == 1 || attempts%minAttempts == 0) {
		message := fmt.Sprintf("node %s reported missing local device for volume %s after %d attempt(s): %v", node, volumeID, attempts, cause)
		ns.recordPVCWarningFromPublishContext(ctx, publishContext, eventReasonLocalDeviceMissingReported, message)
	}
}

func (ns *NodeServer) recordLocalDeviceMountFailure(ctx context.Context, volumeID, volumeName, devicePath, stagingTargetPath, fsType string, resolution deviceResolutionResult, publishContext map[string]string, cause error) {
	if ns == nil || ns.Driver == nil || ns.Driver.kubeRuntime == nil || !ns.Driver.kubeRuntime.enabled {
		return
	}
	if enabled, ok := ns.Driver.PluginConfig.GetBool(config.LocalDeviceRecoveryEnabledVar); ok && !enabled {
		return
	}
	volumeID = strings.TrimSpace(volumeID)
	node := strings.TrimSpace(ns.Driver.nodeID)
	if volumeID == "" || node == "" || opennebula.IsSharedFilesystemVolumeID(volumeID) {
		return
	}
	if backend := strings.TrimSpace(publishContext[annotationBackend]); backend != "" && !strings.EqualFold(backend, "local") {
		return
	}

	now := time.Now().UTC()
	key := localDeviceReportKey(node, volumeID)
	namespace := namespaceFromServiceAccount()
	identity := ns.localDeviceReportIdentity(ctx, volumeID, publishContext)
	var attempts int
	err := updateLocalDeviceReportIf(ctx, ns.Driver.kubeRuntime, namespace, key, func(report *LocalDeviceMissingReport) bool {
		if report.VolumeID != "" && (report.VolumeID != volumeID || report.Node != node) {
			return false
		}
		if localDeviceFailureClass(*report) == localDeviceFailureClassWrongIdentity || report.ConfirmationState == localDeviceConfirmationStateRepairRequired || report.ConfirmationState == localDeviceConfirmationStateInProgress {
			return false
		}
		if !report.recordFailureObservation(now) {
			return true
		}
		report.Node = node
		report.VolumeID = volumeID
		report.VolumeName = strings.TrimSpace(volumeName)
		report.FailureClass = localDeviceFailureClassMountFailed
		report.ExpectedTarget = strings.TrimSpace(volumeName)
		report.DevicePath = strings.TrimSpace(devicePath)
		report.DeviceSerial = strings.TrimSpace(publishContext[publishContextDeviceSerial])
		report.OpenNebulaImageID = strings.TrimSpace(publishContext[publishContextOpenNebulaImageID])
		report.FsType = strings.TrimSpace(fsType)
		report.ResolvedBy = strings.TrimSpace(resolution.ResolvedBy)
		report.PVCNamespace = identity.PVCNamespace
		report.PVCName = identity.PVCName
		report.PVName = identity.PVName
		report.StagingTargetPath = strings.TrimSpace(stagingTargetPath)
		attempts = report.Attempts
		report.AttachmentState = localDeviceAttachmentStateRuntimeConfirmedByNode
		report.ConfirmationState = ""
		report.ConfirmationDeadline = nil
		report.RecoveryToken = ""
		report.LastError = ""
		if cause != nil {
			report.LastError = cause.Error()
		}
		return true
	})
	if err != nil {
		klog.V(2).InfoS("Failed to persist local device mount failure report",
			"node", node, "volumeID", volumeID, "devicePath", devicePath, "configMap", localDeviceStateConfigMapName, "err", err)
		return
	}
	if ns.Driver.metrics != nil {
		ns.Driver.metrics.RecordLocalVolumeHealth("device_mount_failed", "reported")
	}
	minAttempts := 3
	if configured, ok := ns.Driver.PluginConfig.GetInt(config.LocalDeviceRecoveryMinAttemptsVar); ok && configured > 0 {
		minAttempts = configured
	}
	if attempts > 0 && (attempts == 1 || attempts%minAttempts == 0) {
		message := fmt.Sprintf("node %s failed to mount local device %s for volume %s after %d attempt(s) (fsType=%s resolvedBy=%s): %v", node, devicePath, volumeID, attempts, fsType, resolution.ResolvedBy, cause)
		ns.recordPVCWarningFromPublishContext(ctx, publishContext, eventReasonLocalDeviceMountFailed, message)
	}
}

func (ns *NodeServer) recordWrongDeviceIdentityReport(ctx context.Context, session localDiskSession, observed *LocalDiskIdentity, cause error) {
	if ns == nil || ns.Driver == nil || ns.Driver.kubeRuntime == nil || !ns.Driver.kubeRuntime.enabled {
		return
	}
	volumeID := strings.TrimSpace(session.VolumeID)
	node := strings.TrimSpace(ns.Driver.nodeID)
	if volumeID == "" || node == "" {
		return
	}
	observedAt := wrongDeviceObservedAt(observed)
	key := localDeviceReportKey(node, volumeID)
	namespace := namespaceFromServiceAccount()
	distinct := false
	err := updateLocalDeviceReportIf(ctx, ns.Driver.kubeRuntime, namespace, key, func(report *LocalDeviceMissingReport) bool {
		distinct = false
		if report.VolumeID != "" && (report.VolumeID != volumeID || report.Node != node) {
			return false
		}
		if localDeviceFailureClass(*report) == localDeviceFailureClassWrongIdentity {
			if !observedAt.After(report.LastObservedAt) {
				return false
			}
			if sameLocalDiskEvidence(report.ExpectedIdentity, session.Identity) && sameLocalDiskEvidence(report.ObservedIdentity, observed) {
				report.LastObservedAt = observedAt
				return true
			}
		}
		if !report.recordFailureObservation(observedAt) {
			return true
		}
		distinct = true
		report.Node = node
		report.VolumeID = volumeID
		report.VolumeName = strings.TrimSpace(session.VolumeName)
		report.FailureClass = localDeviceFailureClassWrongIdentity
		report.ResolvedBy = ""
		report.ExpectedTarget = firstNonEmpty(strings.TrimSpace(localDiskAssertedDiskTarget(session.Identity)), report.ExpectedTarget)
		report.DevicePath = strings.TrimSpace(session.DevicePath)
		report.DeviceSerial = firstNonEmpty(strings.TrimSpace(session.DeviceSerial), localDiskAssertedDeviceSerial(session.Identity), report.DeviceSerial)
		report.OpenNebulaImageID = strings.TrimSpace(session.OpenNebulaImageID)
		report.FsType = strings.TrimSpace(session.FSType)
		report.PVCNamespace = strings.TrimSpace(session.PVCNamespace)
		report.PVCName = strings.TrimSpace(session.PVCName)
		report.PVName = strings.TrimSpace(session.PVName)
		report.StagingTargetPath = strings.TrimSpace(session.StagingTargetPath)
		report.ExpectedIdentity = session.Identity
		report.ObservedIdentity = observed
		if report.RecoveryToken == "" && report.ConfirmationState != localDeviceConfirmationStateInProgress && report.ConfirmationState != localDeviceConfirmationStateRepairRequired {
			report.AttachmentState = localDeviceAttachmentStateRuntimeConfirmedByNode
			report.ConfirmationState = localDeviceConfirmationStateConfirmed
			report.ConfirmationDeadline = nil
		}
		report.LastError = ""
		if cause != nil {
			report.LastError = cause.Error()
		}
		return true
	})
	if err != nil {
		klog.V(2).InfoS("Failed to persist wrong-device identity report", "node", node, "volumeID", volumeID, "err", err)
		return
	}
	if distinct {
		ns.recordPVCWarningFromPublishContext(ctx, map[string]string{
			paramPVCNamespace: session.PVCNamespace,
			paramPVCName:      session.PVCName,
		}, eventReasonWrongDeviceIdentity, wrongDeviceIdentityMessage(volumeID, session.Identity, observed))
	}
}

func (ns *NodeServer) currentLocalDeviceReport(ctx context.Context, volumeID string) (LocalDeviceMissingReport, bool) {
	report, exists, _ := ns.readLocalDeviceReport(ctx, volumeID)
	return report, exists
}

// Staging must distinguish absent authority from unreadable authority.
func (ns *NodeServer) readLocalDeviceReport(ctx context.Context, volumeID string) (LocalDeviceMissingReport, bool, error) {
	if ns == nil || ns.Driver == nil || ns.Driver.kubeRuntime == nil || !ns.Driver.kubeRuntime.enabled {
		return LocalDeviceMissingReport{}, false, nil
	}
	node := strings.TrimSpace(ns.Driver.nodeID)
	volumeID = strings.TrimSpace(volumeID)
	cm, err := ns.Driver.kubeRuntime.GetConfigMap(ctx, namespaceFromServiceAccount(), localDeviceStateConfigMapName)
	if apierrors.IsNotFound(err) {
		return LocalDeviceMissingReport{}, false, nil
	}
	if err != nil {
		return LocalDeviceMissingReport{}, false, err
	}
	raw := strings.TrimSpace(cm.Data[localDeviceReportKey(node, volumeID)])
	if raw == "" {
		return LocalDeviceMissingReport{}, false, nil
	}
	var report LocalDeviceMissingReport
	if err := unmarshalAuthorityJSON(raw, &report); err != nil {
		return report, false, err
	}
	if report.Node != node || report.VolumeID != volumeID {
		return report, false, fmt.Errorf("local device report identity mismatch")
	}
	return report, true, nil
}

func (ns *NodeServer) readLocalDeviceRecoveryAuthority(ctx context.Context, volumeID string) (*LocalDeviceMissingReport, *VolumeRepairState, error) {
	report, exists, err := ns.readLocalDeviceReport(ctx, volumeID)
	if err != nil {
		return nil, nil, status.Errorf(codes.Unavailable, "cannot read local recovery authority: %v", err)
	}
	if report.ConfirmationState == localDeviceConfirmationStateInProgress || (report.RecoveryToken != "" && report.RecoveryMethod == "") {
		return nil, nil, status.Error(codes.Unavailable, "local device recovery is still in progress; retry node verification")
	}
	var reportRef *LocalDeviceMissingReport
	if exists {
		reportRef = &report
	}
	var repairRef *VolumeRepairState
	if ns.Driver.volumeRepairState != nil {
		state, exists, err := ns.Driver.volumeRepairState.GetCurrent(ctx, volumeID)
		if err != nil {
			return nil, nil, status.Errorf(codes.Unavailable, "cannot read current repair authority: %v", err)
		}
		if exists {
			repairRef = &state
		}
	}
	return reportRef, repairRef, nil
}

func localDeviceReportSerials(report *LocalDeviceMissingReport) []string {
	if report == nil {
		return nil
	}
	normalizeLocalDiskIdentity(report.ExpectedIdentity)
	return []string{report.DeviceSerial, localDiskObservedDeviceSerial(report.ExpectedIdentity), localDiskAssertedDeviceSerial(report.ExpectedIdentity)}
}

func verifyLocalDeviceReportIdentity(report *LocalDeviceMissingReport, observed *LocalDiskIdentity, publishContext map[string]string) error {
	normalizeLocalDiskIdentity(observed)
	for _, serial := range append(localDeviceReportSerials(report), publishContext[publishContextDeviceSerial]) {
		if serial = strings.TrimSpace(serial); serial != "" && !strings.EqualFold(serial, localDiskObservedDeviceSerial(observed)) {
			return status.Error(codes.FailedPrecondition, "observed device serial does not match expected volume identity")
		}
	}
	if report != nil && ((report.ExpectedIdentity != nil && report.ExpectedIdentity.ObservedFromDevice != nil) || localDeviceFailureClass(*report) == localDeviceFailureClassWrongIdentity) {
		if matches, _ := localDiskIdentityMatches(report.ExpectedIdentity, observed); report.ExpectedIdentity == nil || observed == nil || !matches {
			return status.Error(codes.FailedPrecondition, "observed device does not match retained volume identity")
		}
	}
	return nil
}

func (ns *NodeServer) confirmLocalDeviceRecovery(ctx context.Context, report *LocalDeviceMissingReport, volumeID, devicePath string, observed *LocalDiskIdentity, publishContext map[string]string) error {
	if err := verifyLocalDeviceReportIdentity(report, observed, publishContext); err != nil {
		return err
	}
	if ns == nil || ns.Driver == nil || ns.Driver.kubeRuntime == nil || !ns.Driver.kubeRuntime.enabled {
		return nil
	}
	volumeID = strings.TrimSpace(volumeID)
	node := strings.TrimSpace(ns.Driver.nodeID)
	if node == "" || volumeID == "" {
		return nil
	}
	if report == nil {
		_, exists, err := ns.readLocalDeviceReport(ctx, volumeID)
		if err != nil || exists {
			return status.Errorf(codes.Unavailable, "recovery authority changed during node verification: %v", err)
		}
		return nil
	}
	if report.ConfirmationState == localDeviceConfirmationStateInProgress || (report.RecoveryToken != "" && report.RecoveryMethod == "") {
		return status.Error(codes.Unavailable, "local device recovery is still in progress; retry node verification")
	}
	key := localDeviceReportKey(node, volumeID)
	now := time.Now().UTC()
	confirmed := *report
	updated := false
	err := updateLocalDeviceReportIf(ctx, ns.Driver.kubeRuntime, namespaceFromServiceAccount(), key, func(current *LocalDeviceMissingReport) bool {
		updated = false
		if !sameLocalDeviceReportEpisode(*current, *report) {
			return false
		}
		current.DevicePath = firstNonEmpty(strings.TrimSpace(devicePath), current.DevicePath)
		current.FailureClass = localDeviceFailureClassMissingDevice
		current.AttachmentState = localDeviceAttachmentStateRuntimeConfirmedByNode
		current.ConfirmationState = localDeviceConfirmationStateConfirmed
		current.ConfirmationDeadline = nil
		current.MetadataAttachedToNode = true
		current.MetadataNode = node
		if now.After(current.LastObservedAt) {
			current.LastObservedAt = now
		}
		current.LastRecoveryOutcome = localDeviceConfirmationStateConfirmed
		current.LastRecoveryError = ""
		current.ConfirmationObservedAt = &now
		current.ObservedIdentity = observed
		confirmed = *current
		updated = true
		return true
	})
	if err != nil || !updated {
		return status.Errorf(codes.Unavailable, "recovery authority changed during node verification; retry: %v", err)
	}
	if report.RecoveryMethod != "" || report.ConfirmationState != "" {
		ns.recordPVCEventFromPublishContext(ctx, publishContext, eventReasonLocalDeviceRecoverySucceeded, fmt.Sprintf("node confirmed local device visibility for volume %s on node %s", volumeID, node))
	}
	if err := clearLocalDeviceReportIf(ctx, ns.Driver.kubeRuntime, namespaceFromServiceAccount(), key, confirmed); err != nil {
		return status.Errorf(codes.Unavailable, "cannot retire confirmed recovery report: %v", err)
	}
	if _, exists, err := ns.readLocalDeviceReport(ctx, volumeID); err != nil || exists {
		return status.Errorf(codes.Unavailable, "recovery authority changed during confirmation; retry: %v", err)
	}
	return nil
}

func (ns *NodeServer) localDeviceReportIdentity(ctx context.Context, volumeID string, publishContext map[string]string) localDeviceReportIdentity {
	identity := localDeviceReportIdentity{
		PVCNamespace: strings.TrimSpace(publishContext[paramPVCNamespace]),
		PVCName:      strings.TrimSpace(publishContext[paramPVCName]),
		PVName:       strings.TrimSpace(publishContext[paramPVName]),
	}
	if identity.PVCNamespace != "" && identity.PVCName != "" && identity.PVName != "" {
		return identity
	}
	if ns == nil || ns.Driver == nil || ns.Driver.kubeRuntime == nil || !ns.Driver.kubeRuntime.enabled {
		return identity
	}
	runtimeCtx, err := ns.Driver.kubeRuntime.ResolveVolumeRuntimeContext(ctx, volumeID)
	if err != nil || runtimeCtx == nil {
		return identity
	}
	if identity.PVCNamespace == "" {
		identity.PVCNamespace = strings.TrimSpace(runtimeCtx.PVCNamespace)
	}
	if identity.PVCName == "" {
		identity.PVCName = strings.TrimSpace(runtimeCtx.PVCName)
	}
	if identity.PVName == "" {
		identity.PVName = strings.TrimSpace(runtimeCtx.PVName)
	}
	return identity
}

func (s *ControllerServer) runLocalDeviceRecovery(ctx context.Context) {
	interval := s.localDeviceRecoveryInterval()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	s.reconcileLocalDeviceRecovery(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.reconcileLocalDeviceRecovery(ctx)
		}
	}
}

func (s *ControllerServer) reconcileLocalDeviceRecovery(ctx context.Context) {
	if s == nil || s.driver == nil || s.driver.kubeRuntime == nil || !s.driver.kubeRuntime.enabled || s.volumeProvider == nil {
		return
	}
	ctx, cancel := s.driver.controllerLeadership.bindTerm(ctx)
	defer cancel()
	if controllerDispatchError(ctx) != nil {
		return
	}
	cm, err := s.driver.kubeRuntime.GetConfigMap(ctx, namespaceFromServiceAccount(), localDeviceStateConfigMapName)
	if err != nil {
		if !apierrors.IsNotFound(err) {
			klog.V(2).InfoS("Failed to read local device recovery reports", "configMap", localDeviceStateConfigMapName, "err", err)
		}
		return
	}
	if len(cm.Data) == 0 {
		return
	}

	keys := make([]string, 0, len(cm.Data))
	for key := range cm.Data {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	now := time.Now().UTC()
	for _, key := range keys {
		if controllerDispatchError(ctx) != nil {
			return
		}
		raw := strings.TrimSpace(cm.Data[key])
		if raw == "" {
			continue
		}
		var report LocalDeviceMissingReport
		if err := unmarshalAuthorityJSON(raw, &report); err != nil {
			klog.V(2).InfoS("Skipping malformed local device recovery report", "key", key, "err", err)
			continue
		}
		if refreshed, changed, refreshErr := s.refreshLocalDeviceReportConfirmationState(ctx, key, report, now); refreshErr != nil {
			klog.V(3).InfoS("Failed to refresh local device recovery confirmation state", "key", key, "err", refreshErr)
			continue
		} else {
			report = refreshed
			if changed {
				continue
			}
		}
		if ready, reason := s.localDeviceReportReady(report, now); !ready {
			if reason == "repair_required_wrong_identity" || reason == "repair_required_runtime_attach_unconfirmed" {
				if err := s.markLocalDeviceRecoverySkipped(ctx, key, report, reason, nil); err != nil {
					klog.V(3).InfoS("Failed to persist local device recovery skip", "key", key, "reason", reason, "err", err)
				}
			}
			klog.V(5).InfoS("Local device recovery report is not ready", "key", key, "reason", reason)
			continue
		}
		if err := s.recoverLocalDeviceReport(ctx, key, report); err != nil {
			klog.V(2).InfoS("Local device recovery failed", "key", key, "node", report.Node, "volumeID", report.VolumeID, "err", err)
		}
	}
}

func (s *ControllerServer) recoverLocalDeviceReport(ctx context.Context, key string, report LocalDeviceMissingReport) error {
	node := strings.TrimSpace(report.Node)
	volumeID := strings.TrimSpace(report.VolumeID)
	if node == "" || volumeID == "" {
		_ = s.clearLocalDeviceReport(ctx, key)
		return nil
	}

	runtimeCtx, err := s.driver.kubeRuntime.ResolveVolumeRuntimeContext(ctx, volumeID)
	if err != nil {
		if strings.Contains(err.Error(), "persistent volume for handle") {
			return s.clearLocalDeviceReportWithEvent(ctx, key, report, nil, "persistent volume no longer exists")
		}
		return s.markLocalDeviceRecoverySkipped(ctx, key, report, "runtime_context_unavailable", err)
	}
	if !runtimeContextEligibleForMaintenance(runtimeCtx, volumeID) {
		return s.clearLocalDeviceReportWithEvent(ctx, key, report, runtimeCtx, "volume is not an eligible local single-writer disk")
	}
	recoveryControl, recoveryErr := s.recoveryControlState(ctx, volumeID, runtimeCtx)
	if recoveryErr != nil {
		return s.markLocalDeviceRecoverySkipped(ctx, key, report, "recovery_control_unavailable", recoveryErr)
	}
	s.recordRecoveryModeExpiryWarning(ctx, runtimeCtx, recoveryControl)
	if recoveryControl.Invalid {
		return s.markLocalDeviceRecoverySkipped(ctx, key, report, "recovery_control_invalid", fmt.Errorf("%s", recoveryControl.Message))
	}
	if recoveryControl.Active() && recoveryControl.SuppressRepairActions {
		return s.markLocalDeviceRecoverySkipped(ctx, key, report, recoveryControl.QueueBlockReason(), nil)
	}
	desired, desiredReason, err := s.driver.kubeRuntime.VolumeDesiredOnNode(ctx, volumeID, node)
	if err != nil {
		return s.markLocalDeviceRecoverySkipped(ctx, key, report, "desired_state_unavailable", err)
	}
	if !desired {
		return s.clearLocalDeviceReportWithEvent(ctx, key, report, runtimeCtx, fmt.Sprintf("volume is no longer desired on node %s", node))
	}
	kubeReady, err := s.driver.kubeRuntime.IsNodeReady(ctx, node)
	if err != nil {
		return s.markLocalDeviceRecoverySkipped(ctx, key, report, "kubernetes_node_unavailable", err)
	}
	if !kubeReady {
		return s.markLocalDeviceRecoverySkipped(ctx, key, report, "kubernetes_node_not_ready", nil)
	}
	vmReady, err := s.volumeProvider.NodeReady(ctx, node)
	if err != nil {
		return s.markLocalDeviceRecoverySkipped(ctx, key, report, "opennebula_node_unavailable", err)
	}
	if !vmReady {
		return s.markLocalDeviceRecoverySkipped(ctx, key, report, "opennebula_node_not_ready", nil)
	}
	volumeNumericID, _, err := s.volumeProvider.VolumeExists(ctx, volumeID)
	if err != nil {
		return s.markLocalDeviceRecoverySkipped(ctx, key, report, "volume_lookup_failed", err)
	}
	if volumeNumericID == -1 {
		return s.clearLocalDeviceReportWithEvent(ctx, key, report, runtimeCtx, "OpenNebula volume no longer exists")
	}
	nodeNumericID, err := s.volumeProvider.NodeExists(ctx, node)
	if err != nil {
		return s.markLocalDeviceRecoverySkipped(ctx, key, report, "node_lookup_failed", err)
	}
	if nodeNumericID == -1 {
		return s.clearLocalDeviceReportWithEvent(ctx, key, report, runtimeCtx, "OpenNebula node no longer exists")
	}

	message := fmt.Sprintf("attempting same-node device recovery for local RWO volume %s on node %s after %d missing-device report(s) (%s)", volumeID, node, report.Attempts, desiredReason)
	if localDeviceFailureClass(report) == localDeviceFailureClassMountFailed {
		message = fmt.Sprintf("attempting same-node device recovery for local RWO volume %s on node %s after %d mount failure report(s) using %s (%s)", volumeID, node, report.Attempts, strings.TrimSpace(report.DevicePath), desiredReason)
	}
	s.recordLocalDeviceRecoveryEvent(ctx, report, runtimeCtx, eventReasonLocalDeviceRecoveryAttempted, message)
	if s.driver.metrics != nil {
		s.driver.metrics.RecordLocalVolumeHealth("device_recovery", "attempted")
	}

	attempt, report, err := s.executeLocalDeviceRecovery(ctx, report, runtimeCtx, volumeNumericID, nodeNumericID)
	if dispatchErr := controllerDispatchError(ctx); dispatchErr != nil {
		return dispatchErr
	}
	if err != nil {
		if s.driver.metrics != nil {
			s.driver.metrics.RecordLocalVolumeHealth("device_recovery", "failed")
		}
		s.recordLocalDeviceRecoveryEvent(ctx, report, runtimeCtx, eventReasonLocalDeviceRecoveryFailed, fmt.Sprintf("same-node device recovery for volume %s on node %s failed: %v", volumeID, node, err))
		return s.updateLocalDeviceRecoveryFailure(ctx, key, report, err)
	}

	if attempt == nil {
		return nil
	}
	if s.driver.metrics != nil {
		s.driver.metrics.RecordLocalVolumeHealth("device_recovery", "pending_runtime_confirmation")
	}
	window := s.localDeviceRecoveryConfirmationWindow(report)
	deadline := time.Now().UTC().Add(window)
	if updated, err := s.markLocalDeviceRecoveryPendingConfirmation(ctx, key, report, attempt, deadline); err != nil || !updated {
		return err
	}
	s.recordLocalDeviceRecoveryEvent(ctx, report, runtimeCtx, eventReasonLocalDeviceRecoveryPending, fmt.Sprintf("same-node device recovery for volume %s on node %s completed at the controller; fresh node verification is required", volumeID, node))
	return nil
}

func (s *ControllerServer) executeLocalDeviceRecovery(ctx context.Context, report LocalDeviceMissingReport, runtimeCtx *VolumeRuntimeContext, volumeNumericID, nodeNumericID int) (*localDeviceRecoveryAttempt, LocalDeviceMissingReport, error) {
	node := strings.TrimSpace(report.Node)
	volumeID := strings.TrimSpace(report.VolumeID)
	params := localDeviceRecoveryParams(report, runtimeCtx)
	// A canceled waiter may return while its callback is still running.
	// Only publish the finished episode, and never block on an abandoned waiter.
	type recoveryResult struct {
		episode LocalDeviceMissingReport
		attempt *localDeviceRecoveryAttempt
	}
	result := make(chan recoveryResult, 1)
	err := s.withQueuedHotplug(ctx, node, "reattach", volumeID, hotplugQueuePriorityCritical, func(queueCtx context.Context) error {
		episode := report
		var attempt *localDeviceRecoveryAttempt
		defer func() { result <- recoveryResult{episode, attempt} }()
		releaseLocks, lockErr := s.driver.operationLocks.AcquireContext(queueCtx, controllerNodeLockKey(node), controllerVolumeLockKey(volumeID))
		if lockErr != nil {
			return lockErr
		}
		defer releaseLocks()

		publishNode, err := s.publishNodeIdentity(queueCtx, node)
		if err != nil || !publishNode.Exists || publishNode.UID == "" {
			return attachmentEvidenceUnavailable("local recovery Node identity is unverified", err)
		}

		if desired, reason, err := s.driver.kubeRuntime.VolumeDesiredOnNode(queueCtx, volumeID, node); err != nil {
			return fmt.Errorf("failed to confirm same-node desired state: %w", err)
		} else if !desired {
			return fmt.Errorf("volume is no longer desired on node %s", node)
		} else {
			klog.V(3).InfoS("Confirmed local device recovery desired state", "volumeID", volumeID, "node", node, "reason", reason)
		}

		if s.driver.volumeHistory != nil {
			history, err := s.readAttachmentHistory(queueCtx, volumeID)
			if err != nil || history.PendingReplacementAttach != nil {
				return attachmentEvidenceUnavailable("local recovery attachment history is unverified or replacement is pending", err)
			}
		}

		if hostArtifactErr := s.rejectIfHostArtifactQuarantineActiveForVolumeNode(queueCtx, volumeID, node, params); hostArtifactErr != nil {
			return hostArtifactErr
		}
		if active, err := s.activeHostArtifactQuarantine(queueCtx, volumeID); err != nil {
			return err
		} else if active {
			return fmt.Errorf("host artifact quarantine is active for volume %s", volumeID)
		}

		if err := s.rejectIfActiveRepairState(queueCtx, volumeID, runtimeCtx); err != nil {
			return err
		}
		target, attachedErr := s.volumeProvider.GetVolumeInNode(queueCtx, volumeNumericID, nodeNumericID)
		if attachedErr == nil {
			message := fmt.Sprintf("volume %s remains metadata-attached to node %s at %s; automatic detach is disabled without a node no-mount handoff; drain consumers and repair the attachment manually", volumeID, node, target)
			var err error
			episode, _, err = s.updateLocalDeviceRecoveryReport(queueCtx, localDeviceReportKey(node, volumeID), report, func(current *LocalDeviceMissingReport) {
				current.ConfirmationState = localDeviceConfirmationStateRepairRequired
				current.ConfirmationDeadline = nil
				current.AttachmentState = localDeviceAttachmentStateMetadataAttached
				current.MetadataAttachedToNode = true
				current.MetadataNode = node
				current.MetadataTarget = target
				current.LastRecoveryError = message
				current.LastRecoveryOutcome = localDeviceConfirmationStateRepairRequired
			})
			return err
		}
		if !errors.Is(attachedErr, opennebula.ErrAttachmentNotFound) {
			return status.Errorf(codes.Unavailable, "attachment state is unknown: %v", attachedErr)
		}
		inspector, ok := s.volumeProvider.(opennebula.VolumeAttachmentInspector)
		if !ok {
			return fmt.Errorf("cannot verify attachment absence: %w", attachedErr)
		}
		metadata, err := inspector.InspectVolumeAttachment(queueCtx, volumeID, node)
		if err != nil {
			return fmt.Errorf("cannot verify attachment absence: %w", err)
		}
		if metadata == nil || metadata.VolumeHandle != volumeID || metadata.ImageID != volumeNumericID || metadata.RequestedNodeID != nodeNumericID || metadata.AttachedToRequestedNode || metadata.ImageRunningVMs != 0 || len(metadata.ImageVMIDs) != 0 || len(metadata.DiskRecords) != 0 {
			return fmt.Errorf("attachment absence is not proven for volume %s on node %s", volumeID, node)
		}
		sizeBytes, sizeErr := s.volumeProvider.ResolveVolumeSizeBytes(queueCtx, volumeID)
		if err := controllerDispatchError(queueCtx); err != nil {
			return err
		}
		var started bool
		episode, started, err = s.beginLocalDeviceRecovery(queueCtx, localDeviceReportKey(node, volumeID), report)
		if err != nil || !started {
			return err
		}
		attempt = &localDeviceRecoveryAttempt{
			ExpectedTarget:  firstNonEmpty(strings.TrimSpace(report.ExpectedTarget), strings.TrimSpace(report.VolumeName)),
			AttachmentState: localDeviceAttachmentStateMetadataDetached,
			MetadataNode:    node,
			Method:          localDeviceRecoveryMethodRuntimeRepublish,
		}

		attachStarted := time.Now()
		request := &csi.ControllerPublishVolumeRequest{VolumeId: volumeID, NodeId: node, VolumeContext: params}
		attachCtx := s.authorizeHostArtifactAttach(s.publishMutationContext(queueCtx, request, nodeNumericID, volumeNumericID, publishNode, false), request)
		if err := controllerDispatchError(attachCtx); err != nil {
			return err
		}
		if err := s.volumeProvider.AttachVolume(attachCtx, volumeID, node, false, params); err != nil {
			if conflict, ok := opennebula.AsHostArtifactConflictError(err); ok {
				return s.handleHostArtifactConflictForVolumeNode(queueCtx, volumeID, node, params, conflict)
			}
			s.handleHotplugTimeout(queueCtx, node, volumeID, params, "attach", "disk", err)
			return fmt.Errorf("failed to attach volume back to same node: %w", err)
		}
		target, err = s.volumeProvider.GetVolumeInNode(queueCtx, volumeNumericID, nodeNumericID)
		if err != nil {
			return status.Errorf(codes.Unavailable, "failed to confirm recovered same-node attachment: %v", err)
		}
		if err := controllerDispatchError(queueCtx); err != nil {
			return err
		}
		attempt.AttachmentState = localDeviceAttachmentStateRuntimeUnconfirmed
		attempt.MetadataAttached = true
		attempt.MetadataTarget = strings.TrimSpace(target)
		if sizeErr == nil {
			s.driver.observeAdaptiveTimeout(queueCtx, "attach", "disk", sizeBytes, time.Since(attachStarted))
		}
		s.clearHotplugGuardState(queueCtx, node)
		s.clearStickyReuseState(queueCtx, volumeID, node, "disk")
		s.annotateRestartOptimization(runtimeCtx, volumeID, node, s.effectiveDetachGraceSeconds(runtimeCtx))
		klog.V(1).InfoS("Local device recovery reattached volume",
			"volumeID", volumeID, "node", node, "target", target)
		return nil
	})
	select {
	case completed := <-result:
		if err != nil {
			return nil, completed.episode, err
		}
		return completed.attempt, completed.episode, nil
	default:
		// Canceled or coalesced before our callback published a result.
		return nil, report, err
	}
}

func (s *ControllerServer) localDeviceReportReady(report LocalDeviceMissingReport, now time.Time) (bool, string) {
	if strings.TrimSpace(report.Node) == "" || strings.TrimSpace(report.VolumeID) == "" {
		return false, "missing_identity"
	}
	if localDeviceFailureClass(report) == localDeviceFailureClassWrongIdentity {
		return false, "repair_required_wrong_identity"
	}
	if strings.TrimSpace(report.ConfirmationState) == localDeviceConfirmationStateRepairRequired {
		return false, "repair_required_runtime_attach_unconfirmed"
	}
	if strings.TrimSpace(report.ConfirmationState) == localDeviceConfirmationStateConfirmed {
		return false, "confirmed_by_node"
	}
	if strings.TrimSpace(report.ConfirmationState) == localDeviceConfirmationStateInProgress {
		return false, localDeviceConfirmationStateInProgress
	}
	if strings.TrimSpace(report.ConfirmationState) == localDeviceConfirmationStatePending {
		if report.ConfirmationDeadline == nil || report.ConfirmationDeadline.After(now) {
			return false, "pending_runtime_confirmation"
		}
	}
	if report.Attempts < s.localDeviceRecoveryMinAttempts() {
		return false, "min_attempts"
	}
	firstObserved := report.FirstObservedAt
	if firstObserved.IsZero() {
		firstObserved = report.LastObservedAt
	}
	if !firstObserved.IsZero() && now.Sub(firstObserved) < s.localDeviceRecoveryMinAge() {
		return false, "min_age"
	}
	if report.LastRecoveryAt != nil && s.localDeviceRecoveryCooldown() > 0 && now.Sub(*report.LastRecoveryAt) < s.localDeviceRecoveryCooldown() {
		return false, "cooldown"
	}
	if maxAttempts := s.localDeviceRecoveryMaxAttempts(); maxAttempts > 0 && report.RecoveryAttempts >= maxAttempts {
		if report.LastRecoveryAt == nil || !report.LastObservedAt.After(*report.LastRecoveryAt) {
			return false, "max_recovery_attempts"
		}
		currentSignature := localDeviceRecoverySignature(report)
		if strings.TrimSpace(report.LastRecoverySignature) == "" || currentSignature == report.LastRecoverySignature {
			return false, "max_recovery_attempts_same_failure"
		}
	}
	return true, ""
}

func (s *ControllerServer) refreshLocalDeviceReportConfirmationState(ctx context.Context, key string, report LocalDeviceMissingReport, now time.Time) (LocalDeviceMissingReport, bool, error) {
	if (report.ConfirmationState != localDeviceConfirmationStatePending && report.ConfirmationState != localDeviceConfirmationStateInProgress) || report.ConfirmationDeadline == nil || report.ConfirmationDeadline.IsZero() || report.ConfirmationDeadline.After(now) {
		return report, false, nil
	}
	message := fmt.Sprintf("same-node runtime attach for volume %s on node %s was not confirmed by NodeStageVolume or raw-block NodePublishVolume before %s", report.VolumeID, report.Node, report.ConfirmationDeadline.Format(time.RFC3339))
	state := localDeviceConfirmationStateTimedOut
	eventMessage := message + "; controller will re-evaluate the same-node recovery episode"
	if maxAttempts := s.localDeviceRecoveryMaxAttempts(); report.ConfirmationState == localDeviceConfirmationStateInProgress || (maxAttempts > 0 && report.RecoveryAttempts >= maxAttempts) {
		state = localDeviceConfirmationStateRepairRequired
		eventMessage = message + "; automatic same-node recovery is now blocked pending manual repair"
	}
	current, updated, err := s.updateLocalDeviceRecoveryReport(ctx, key, report, func(current *LocalDeviceMissingReport) {
		current.AttachmentState = localDeviceAttachmentStateRuntimeUnconfirmed
		current.ConfirmationState = state
		current.ConfirmationDeadline = nil
		current.MetadataNode = report.Node
		current.LastRecoveryError = message
		current.LastRecoveryOutcome = state
		current.ConfirmationObservedAt = &now
	})
	if err != nil || !updated {
		return current, true, err
	}

	s.recordLocalDeviceRecoveryEvent(ctx, current, nil, eventReasonLocalDeviceRecoveryFailed, eventMessage)
	if s.driver != nil && s.driver.metrics != nil {
		s.driver.metrics.RecordLocalVolumeHealth("device_recovery", state)
	}
	return current, true, nil
}

func (s *ControllerServer) updateLocalDeviceRecoveryFailure(ctx context.Context, key string, report LocalDeviceMissingReport, cause error) error {
	if localDeviceFailureClass(report) == localDeviceFailureClassWrongIdentity || report.ConfirmationState == localDeviceConfirmationStateRepairRequired {
		return nil
	}
	now := time.Now().UTC()
	message := "unknown error"
	if cause != nil {
		message = cause.Error()
	}
	_, _, err := s.updateLocalDeviceRecoveryReport(ctx, key, report, func(current *LocalDeviceMissingReport) {
		if current.RecoveryToken == "" {
			current.RecoveryAttempts++
			current.LastRecoveryAt = &now
			current.RecoveryMethod = ""
			current.ConfirmationState = ""
			current.ConfirmationDeadline = nil
			current.ConfirmationObservedAt = nil
			current.MetadataAttachedToNode = false
			current.MetadataNode = current.Node
			current.MetadataTarget = ""
		}
		current.AttachmentState = localDeviceAttachmentStateRuntimeUnconfirmed
		current.LastRecoveryError = message
		current.LastRecoveryOutcome = "failed"
		current.LastRecoverySignature = localDeviceRecoverySignature(*current)
	})
	return err
}

func (s *ControllerServer) markLocalDeviceRecoverySkipped(ctx context.Context, key string, report LocalDeviceMissingReport, reason string, cause error) error {
	message := reason
	if cause != nil {
		message = fmt.Sprintf("%s: %v", reason, cause)
	}
	if report.ConfirmationState == localDeviceConfirmationStateRepairRequired && report.LastRecoveryError != "" {
		message = report.LastRecoveryError
	}
	klog.V(3).InfoS("Skipping local device recovery", "node", report.Node, "volumeID", report.VolumeID, "reason", message)
	if s.driver != nil && s.driver.metrics != nil {
		s.driver.metrics.RecordLocalVolumeHealth("device_recovery", "skipped_"+reason)
	}
	if strings.TrimSpace(report.LastRecoveryOutcome) == "skipped" && strings.TrimSpace(report.LastRecoveryError) == strings.TrimSpace(message) {
		return nil
	}
	s.recordLocalDeviceRecoveryEvent(ctx, report, nil, eventReasonLocalDeviceRecoverySkipped, fmt.Sprintf("skipped local device recovery for volume %s on node %s: %s", report.VolumeID, report.Node, message))
	_, _, err := s.updateLocalDeviceRecoveryReport(ctx, key, report, func(current *LocalDeviceMissingReport) {
		current.LastRecoveryError = message
		current.LastRecoveryOutcome = "skipped"
	})
	return err
}

func (s *ControllerServer) beginLocalDeviceRecovery(ctx context.Context, key string, report LocalDeviceMissingReport) (LocalDeviceMissingReport, bool, error) {
	now := time.Now().UTC()
	deadline := now.Add(s.localDeviceRecoveryConfirmationWindow(report))
	token := fmt.Sprintf("%s-%d", sanitizeLocalDeviceReportKey(report.VolumeID), now.UnixNano())
	return s.updateLocalDeviceRecoveryReport(ctx, key, report, func(current *LocalDeviceMissingReport) {
		current.RecoveryAttempts++
		current.LastRecoveryAt = &now
		current.RecoveryMethod = ""
		current.RecoveryToken = token
		current.ConfirmationState = localDeviceConfirmationStateInProgress
		current.ConfirmationDeadline = &deadline
		current.ConfirmationObservedAt = nil
		current.AttachmentState = localDeviceAttachmentStateRuntimeUnconfirmed
		current.LastRecoveryError = ""
		current.LastRecoveryOutcome = localDeviceConfirmationStateInProgress
		current.LastRecoverySignature = localDeviceRecoverySignature(*current)
	})
}

func (s *ControllerServer) markLocalDeviceRecoveryPendingConfirmation(ctx context.Context, key string, report LocalDeviceMissingReport, attempt *localDeviceRecoveryAttempt, deadline time.Time) (bool, error) {
	if attempt == nil {
		return false, fmt.Errorf("local device recovery attempt is required")
	}
	updated := false
	err := updateLocalDeviceReportIf(ctx, s.driver.kubeRuntime, namespaceFromServiceAccount(), key, func(current *LocalDeviceMissingReport) bool {
		updated = false
		if report.RecoveryToken == "" || current.RecoveryToken != report.RecoveryToken ||
			current.Node == "" || current.Node != report.Node || current.VolumeID == "" || current.VolumeID != report.VolumeID ||
			!current.FirstObservedAt.Equal(report.FirstObservedAt) || current.RecoveryAttempts != report.RecoveryAttempts ||
			current.LastRecoveryAt == nil || report.LastRecoveryAt == nil || !current.LastRecoveryAt.Equal(*report.LastRecoveryAt) {
			return false
		}
		if current.ConfirmationState == localDeviceConfirmationStateInProgress {
			current.ConfirmationState = localDeviceConfirmationStatePending
			current.LastRecoveryOutcome = localDeviceConfirmationStatePending
			current.ConfirmationDeadline = &deadline
		}
		if localDeviceFailureClass(*current) != localDeviceFailureClassWrongIdentity {
			current.ExpectedTarget = firstNonEmpty(current.ExpectedTarget, strings.TrimSpace(attempt.ExpectedTarget), strings.TrimSpace(current.VolumeName))
		}
		current.RecoveryMethod = strings.TrimSpace(attempt.Method)
		current.MetadataAttachedToNode = attempt.MetadataAttached
		current.MetadataNode = firstNonEmpty(strings.TrimSpace(attempt.MetadataNode), current.Node)
		current.MetadataTarget = strings.TrimSpace(attempt.MetadataTarget)
		updated = true
		return true
	})
	return updated && err == nil, err
}

func (s *ControllerServer) updateLocalDeviceRecoveryReport(ctx context.Context, key string, expected LocalDeviceMissingReport, mutate func(*LocalDeviceMissingReport)) (LocalDeviceMissingReport, bool, error) {
	var result LocalDeviceMissingReport
	var updated bool
	err := updateLocalDeviceReportIf(ctx, s.driver.kubeRuntime, namespaceFromServiceAccount(), key, func(current *LocalDeviceMissingReport) bool {
		result = *current
		updated = false
		if !sameLocalDeviceReportEpisode(*current, expected) {
			return false
		}
		mutate(current)
		result = *current
		updated = true
		return true
	})
	return result, updated && err == nil, err
}

func sameLocalDeviceReportEpisode(current, expected LocalDeviceMissingReport) bool {
	return current.Node != "" && current.Node == expected.Node && current.VolumeID == expected.VolumeID &&
		current.FirstObservedAt.Equal(expected.FirstObservedAt) && current.RecoveryToken == expected.RecoveryToken &&
		current.ConfirmationState == expected.ConfirmationState && current.RecoveryAttempts == expected.RecoveryAttempts &&
		localDeviceFailureClass(current) == localDeviceFailureClass(expected) &&
		(current.RecoveryToken != "" || current.LastObservedAt.Equal(expected.LastObservedAt))
}

func clearLocalDeviceReportIf(ctx context.Context, runtime *KubeRuntime, namespace, key string, expected LocalDeviceMissingReport) error {
	return updateLocalDeviceReportIf(ctx, runtime, namespace, key, func(current *LocalDeviceMissingReport) bool {
		if !sameLocalDeviceReportEpisode(*current, expected) {
			return false
		}
		*current = LocalDeviceMissingReport{}
		return true
	})
}

func (s *ControllerServer) clearLocalDeviceReportWithEvent(ctx context.Context, key string, report LocalDeviceMissingReport, runtimeCtx *VolumeRuntimeContext, reason string) error {
	if s.driver != nil && s.driver.metrics != nil {
		s.driver.metrics.RecordLocalVolumeHealth("device_recovery", "cleared")
	}
	s.recordLocalDeviceRecoveryEvent(ctx, report, runtimeCtx, eventReasonLocalDeviceRecoverySkipped, fmt.Sprintf("cleared missing-device report for volume %s: %s", report.VolumeID, reason))
	return clearLocalDeviceReportIf(ctx, s.driver.kubeRuntime, namespaceFromServiceAccount(), key, report)
}

func (s *ControllerServer) clearLocalDeviceReport(ctx context.Context, key string) error {
	if err := controllerDispatchError(ctx); err != nil {
		return err
	}
	return s.driver.kubeRuntime.DeleteConfigMapKey(ctx, namespaceFromServiceAccount(), localDeviceStateConfigMapName, key)
}

func (s *ControllerServer) recordLocalDeviceRecoveryEvent(ctx context.Context, report LocalDeviceMissingReport, runtimeCtx *VolumeRuntimeContext, reason, message string) {
	namespace := strings.TrimSpace(report.PVCNamespace)
	name := strings.TrimSpace(report.PVCName)
	if runtimeCtx != nil {
		if namespace == "" {
			namespace = runtimeCtx.PVCNamespace
		}
		if name == "" {
			name = runtimeCtx.PVCName
		}
	}
	if namespace == "" || name == "" || s == nil || s.driver == nil || s.driver.kubeRuntime == nil {
		return
	}
	if strings.HasSuffix(reason, "Failed") || strings.HasSuffix(reason, "Skipped") {
		s.driver.kubeRuntime.EmitWarningEventOnPVC(ctx, namespace, name, reason, message)
		return
	}
	s.driver.kubeRuntime.EmitPVCEvent(ctx, namespace, name, reason, message)
}

func updateLocalDeviceReport(ctx context.Context, runtime *KubeRuntime, namespace, key string, mutate func(*LocalDeviceMissingReport)) error {
	return updateLocalDeviceReportIf(ctx, runtime, namespace, key, func(report *LocalDeviceMissingReport) bool {
		mutate(report)
		return true
	})
}

func updateLocalDeviceReportIf(ctx context.Context, runtime *KubeRuntime, namespace, key string, mutate func(*LocalDeviceMissingReport) bool) error {
	if runtime == nil || !runtime.enabled {
		return fmt.Errorf("kubernetes runtime is not enabled")
	}
	if namespace == "" {
		namespace = namespaceFromServiceAccount()
	}
	cmClient := runtime.client.CoreV1().ConfigMaps(namespace)
	return retryOnConflict(retry.DefaultRetry, func() error {
		current, err := cmClient.Get(ctx, localDeviceStateConfigMapName, metav1.GetOptions{})
		report := LocalDeviceMissingReport{}
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return err
			}
			if !mutate(&report) {
				return nil
			}
			payload, marshalErr := json.Marshal(report)
			if marshalErr != nil {
				return marshalErr
			}
			if err := controllerDispatchError(ctx); err != nil {
				return err
			}
			_, err = cmClient.Create(ctx, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: localDeviceStateConfigMapName, Namespace: namespace},
				Data:       map[string]string{key: string(payload)},
			}, metav1.CreateOptions{})
			if apierrors.IsAlreadyExists(err) {
				return apierrors.NewConflict(corev1.Resource("configmaps"), localDeviceStateConfigMapName, err)
			}
			return err
		}
		if current.Data == nil {
			current.Data = map[string]string{}
		}
		if raw := strings.TrimSpace(current.Data[key]); raw != "" {
			if err := unmarshalAuthorityJSON(raw, &report); err != nil {
				return fmt.Errorf("cannot mutate malformed local device report %s: %w", key, err)
			}
		}
		if !mutate(&report) {
			return nil
		}
		payload, err := json.Marshal(report)
		if err != nil {
			return err
		}
		if report.VolumeID == "" {
			delete(current.Data, key)
		} else {
			current.Data[key] = string(payload)
		}
		if err := controllerDispatchError(ctx); err != nil {
			return err
		}
		_, err = cmClient.Update(ctx, current, metav1.UpdateOptions{})
		return err
	})
}

func localDeviceRecoveryParams(report LocalDeviceMissingReport, runtimeCtx *VolumeRuntimeContext) map[string]string {
	params := map[string]string{
		annotationBackend: "local",
	}
	if value := strings.TrimSpace(report.PVCNamespace); value != "" {
		params[paramPVCNamespace] = value
	} else if runtimeCtx != nil && runtimeCtx.PVCNamespace != "" {
		params[paramPVCNamespace] = runtimeCtx.PVCNamespace
	}
	if value := strings.TrimSpace(report.PVCName); value != "" {
		params[paramPVCName] = value
	} else if runtimeCtx != nil && runtimeCtx.PVCName != "" {
		params[paramPVCName] = runtimeCtx.PVCName
	}
	if value := strings.TrimSpace(report.PVName); value != "" {
		params[paramPVName] = value
	} else if runtimeCtx != nil && runtimeCtx.PVName != "" {
		params[paramPVName] = runtimeCtx.PVName
	}
	if value := strings.TrimSpace(report.DeviceSerial); value != "" {
		params[publishContextDeviceSerial] = value
	}
	if value := strings.TrimSpace(report.OpenNebulaImageID); value != "" {
		params[publishContextOpenNebulaImageID] = value
	}
	return params
}

func localDeviceFailureClass(report LocalDeviceMissingReport) string {
	switch strings.TrimSpace(report.FailureClass) {
	case localDeviceFailureClassRuntimeAttachmentMissing:
		return localDeviceFailureClassRuntimeAttachmentMissing
	case localDeviceFailureClassMountFailed:
		return localDeviceFailureClassMountFailed
	case localDeviceFailureClassWrongIdentity:
		return localDeviceFailureClassWrongIdentity
	default:
		return localDeviceFailureClassMissingDevice
	}
}

func localDeviceRecoverySignature(report LocalDeviceMissingReport) string {
	parts := []string{
		localDeviceFailureClass(report),
		strings.TrimSpace(report.VolumeName),
		strings.TrimSpace(report.ExpectedTarget),
		strings.TrimSpace(report.DevicePath),
		strings.TrimSpace(report.DeviceSerial),
		strings.TrimSpace(report.OpenNebulaImageID),
		strings.TrimSpace(report.FsType),
		strings.TrimSpace(report.ResolvedBy),
		strings.TrimSpace(report.StagingTargetPath),
	}
	return strings.Join(parts, "|")
}

func localDeviceReportKey(node, volumeID string) string {
	return sanitizeLocalDeviceReportKey(node) + "." + sanitizeLocalDeviceReportKey(volumeID)
}

func sanitizeLocalDeviceReportKey(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "unknown"
	}
	replacer := strings.NewReplacer("/", "_", "\\", "_", ":", "_", " ", "_")
	return replacer.Replace(value)
}

func (s *ControllerServer) localDeviceRecoveryEnabled() bool {
	if s == nil || s.driver == nil {
		return false
	}
	enabled, ok := s.driver.PluginConfig.GetBool(config.LocalDeviceRecoveryEnabledVar)
	return !ok || enabled
}

func (s *ControllerServer) localDeviceRecoveryMinAttempts() int {
	attempts, ok := s.driver.PluginConfig.GetInt(config.LocalDeviceRecoveryMinAttemptsVar)
	if !ok || attempts <= 0 {
		return 3
	}
	return attempts
}

func (s *ControllerServer) localDeviceRecoveryMinAge() time.Duration {
	seconds, ok := s.driver.PluginConfig.GetInt(config.LocalDeviceRecoveryMinAgeSecondsVar)
	if !ok || seconds < 0 {
		seconds = 60
	}
	return time.Duration(seconds) * time.Second
}

func (s *ControllerServer) localDeviceRecoveryInterval() time.Duration {
	seconds, ok := s.driver.PluginConfig.GetInt(config.LocalDeviceRecoveryIntervalSecondsVar)
	if !ok || seconds <= 0 {
		seconds = 15
	}
	return time.Duration(seconds) * time.Second
}

func (s *ControllerServer) localDeviceRecoveryCooldown() time.Duration {
	seconds, ok := s.driver.PluginConfig.GetInt(config.LocalDeviceRecoveryCooldownSecondsVar)
	if !ok || seconds < 0 {
		seconds = 300
	}
	return time.Duration(seconds) * time.Second
}

func (s *ControllerServer) localDeviceRecoveryMaxAttempts() int {
	attempts, ok := s.driver.PluginConfig.GetInt(config.LocalDeviceRecoveryMaxAttemptsVar)
	if !ok || attempts <= 0 {
		return 2
	}
	return attempts
}

func (s *ControllerServer) localDeviceRecoveryConfirmationWindow(report LocalDeviceMissingReport) time.Duration {
	window := s.localDeviceRecoveryCooldown()
	if window <= 0 {
		window = 45 * time.Second
	}
	if window < 30*time.Second {
		window = 30 * time.Second
	}
	if strings.TrimSpace(report.LastRecoveryOutcome) == localDeviceConfirmationStateTimedOut && window < time.Minute {
		window = time.Minute
	}
	return window
}
