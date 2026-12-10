package driver

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"io"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	mount "k8s.io/mount-utils"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

type HotplugDiagnoseOptions struct {
	Node string
}

type LocalDiskReprobeOptions struct {
	VolumeID       string
	AllowPublished bool
}

type LocalDiskSessionsReport struct {
	Timestamp time.Time                    `json:"timestamp"`
	Sessions  []LocalDiskSessionDiagnostic `json:"sessions"`
}

type LocalDiskReprobeReport struct {
	Timestamp              time.Time                   `json:"timestamp"`
	VolumeID               string                      `json:"volumeID"`
	StagingTargetPath      string                      `json:"stagingTargetPath,omitempty"`
	PublishedGuardBypassed bool                        `json:"publishedGuardBypassed,omitempty"`
	CleanupPerformed       bool                        `json:"cleanupPerformed,omitempty"`
	Message                string                      `json:"message,omitempty"`
	Before                 *LocalDiskSessionDiagnostic `json:"before,omitempty"`
	After                  *LocalDiskSessionDiagnostic `json:"after,omitempty"`
}

type LocalDiskSessionDiagnostic struct {
	VolumeID                         string             `json:"volumeID"`
	PVName                           string             `json:"pvName,omitempty"`
	PVCNamespace                     string             `json:"pvcNamespace,omitempty"`
	PVCName                          string             `json:"pvcName,omitempty"`
	StagingTargetPath                string             `json:"stagingTargetPath,omitempty"`
	PublishedTargets                 []string           `json:"publishedTargets,omitempty"`
	LastHealthyIdentity              *LocalDiskIdentity `json:"lastHealthyIdentity,omitempty"`
	FailureClass                     string             `json:"failureClass,omitempty"`
	RecoveryAttempts                 int                `json:"recoveryAttempts,omitempty"`
	LastRecoveredAt                  *time.Time         `json:"lastRecoveredAt,omitempty"`
	LastRecoveryMethod               string             `json:"lastRecoveryMethod,omitempty"`
	LastRecoveryToken                string             `json:"lastRecoveryToken,omitempty"`
	LastRecoveryError                string             `json:"lastRecoveryError,omitempty"`
	ConfirmationState                string             `json:"confirmationState,omitempty"`
	ConfirmationDeadline             *time.Time         `json:"confirmationDeadline,omitempty"`
	ExpectedTarget                   string             `json:"expectedTarget,omitempty"`
	ExpectedSerial                   string             `json:"expectedSerial,omitempty"`
	ExpectedVolumeName               string             `json:"expectedVolumeName,omitempty"`
	AttachmentState                  string             `json:"attachmentState,omitempty"`
	MetadataAttachedToNode           bool               `json:"metadataAttachedToNode,omitempty"`
	MetadataTarget                   string             `json:"metadataTarget,omitempty"`
	LastObservedDevicePath           string             `json:"lastObservedDevicePath,omitempty"`
	LastObservedByIDPath             string             `json:"lastObservedByIDPath,omitempty"`
	CurrentStageMountSource          string             `json:"currentStageMountSource,omitempty"`
	CurrentStageMountState           string             `json:"currentStageMountState,omitempty"`
	CurrentStageMountMessage         string             `json:"currentStageMountMessage,omitempty"`
	CurrentStageMountMatchesExpected bool               `json:"currentStageMountMatchesExpected,omitempty"`
	RecoveryMode                     string             `json:"recoveryMode,omitempty"`
	RecoveryTicket                   string             `json:"recoveryTicket,omitempty"`
	RecoveryAdoptedDevice            bool               `json:"recoveryAdoptedDevice,omitempty"`
}

type HotplugQueueRisk struct {
	Node             string `json:"node"`
	Reason           string `json:"reason"`
	Classification   string `json:"classification,omitempty"`
	Operation        string `json:"operation,omitempty"`
	Volume           string `json:"volume,omitempty"`
	ActiveAgeSeconds int64  `json:"activeAgeSeconds,omitempty"`
	QueuedCount      int    `json:"queuedCount,omitempty"`
	OldestAgeSeconds int64  `json:"oldestAgeSeconds,omitempty"`
	Message          string `json:"message"`
}

type HotplugDiagnoseReport struct {
	Timestamp          time.Time                              `json:"timestamp"`
	Node               string                                 `json:"node,omitempty"`
	Diagnostics        map[string]opennebula.HotplugDiagnosis `json:"diagnostics"`
	Queue              map[string]HotplugQueueNodeSnapshot    `json:"queue"`
	Risks              []HotplugQueueRisk                     `json:"risks,omitempty"`
	RecoveryMode       string                                 `json:"recoveryMode"`
	RecoveryActionMode string                                 `json:"recoveryActionMode"`
}

func RunHotplugDiagnoseCommand(ctx context.Context, cfg config.CSIPluginConfig, opts HotplugDiagnoseOptions, w io.Writer) error {
	kubeClient, _, err := preflightKubeClients()
	if err != nil {
		return err
	}
	queue := typedHotplugQueueSnapshot(ctx, kubeClient)
	diagnostics := hotplugDiagnosticSnapshot(ctx, kubeClient, cfg)
	if node := strings.TrimSpace(opts.Node); node != "" {
		filteredQueue := map[string]HotplugQueueNodeSnapshot{}
		if snapshot, ok := queue[node]; ok {
			filteredQueue[node] = snapshot
		}
		filteredDiagnostics := map[string]opennebula.HotplugDiagnosis{}
		if diagnosis, ok := diagnostics[node]; ok {
			filteredDiagnostics[node] = diagnosis
		}
		queue = filteredQueue
		diagnostics = filteredDiagnostics
	}
	report := HotplugDiagnoseReport{
		Timestamp:          time.Now().UTC(),
		Node:               strings.TrimSpace(opts.Node),
		Diagnostics:        diagnostics,
		Queue:              queue,
		Risks:              buildHotplugQueueRisks(queue, diagnostics, cfg),
		RecoveryMode:       getString(cfg, config.HotplugDiagnosticsRecoveryModeVar),
		RecoveryActionMode: "read-only",
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(report)
}

func RunLocalDiskSessionsCommand(ctx context.Context, w io.Writer) error {
	kubeClient, _, err := preflightKubeClients()
	if err != nil {
		kubeClient = nil
	}
	sessions, err := collectLocalDiskSessionDiagnosticsWithKube(ctx, kubeClient)
	if err != nil {
		return err
	}
	report := LocalDiskSessionsReport{
		Timestamp: time.Now().UTC(),
		Sessions:  sessions,
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(report)
}

func RunLocalDiskReprobeCommand(ctx context.Context, opts LocalDiskReprobeOptions, w io.Writer) error {
	kubeClient, _, err := preflightKubeClients()
	if err != nil {
		kubeClient = nil
	}
	report, err := runLocalDiskReprobeCommand(ctx, kubeClient, opts)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(report)
}

func currentMountSources() map[string]string {
	result := map[string]string{}
	mountPoints, err := mount.New("").List()
	if err != nil {
		return result
	}
	for _, mountPoint := range mountPoints {
		result[mountPoint.Path] = mountPoint.Device
	}
	return result
}

func localSessionForVolume(sessions []localDiskSession, volumeID string) (localDiskSession, bool) {
	for _, session := range sessions {
		if session.VolumeID == volumeID {
			return session, true
		}
	}
	return localDiskSession{}, false
}

func sharedSessionForVolume(sessions []sharedFilesystemSession, volumeID string) (sharedFilesystemSession, bool) {
	for _, session := range sessions {
		if session.VolumeID == volumeID {
			return session, true
		}
	}
	return sharedFilesystemSession{}, false
}

func localDiskDiagnosticForVolume(diagnostics []LocalDiskSessionDiagnostic, volumeID string) (LocalDiskSessionDiagnostic, bool) {
	volumeID = strings.TrimSpace(volumeID)
	for _, diagnostic := range diagnostics {
		if strings.TrimSpace(diagnostic.VolumeID) == volumeID {
			return diagnostic, true
		}
	}
	return LocalDiskSessionDiagnostic{}, false
}

func collectLocalDiskSessionDiagnostics() ([]LocalDiskSessionDiagnostic, error) {
	return collectLocalDiskSessionDiagnosticsWithKube(context.Background(), nil)
}

var operatorMounter = func() mount.Interface {
	return mount.New("")
}

func runLocalDiskReprobeCommand(ctx context.Context, kubeClient kubernetes.Interface, opts LocalDiskReprobeOptions) (LocalDiskReprobeReport, error) {
	return runLocalDiskReprobeCommandWithMounter(ctx, kubeClient, opts, operatorMounter())
}

func runLocalDiskReprobeCommandWithMounter(ctx context.Context, kubeClient kubernetes.Interface, opts LocalDiskReprobeOptions, mounter mount.Interface) (LocalDiskReprobeReport, error) {
	volumeID := strings.TrimSpace(opts.VolumeID)
	if volumeID == "" {
		return LocalDiskReprobeReport{}, fmt.Errorf("volume ID must be provided")
	}
	if opennebula.IsSharedFilesystemVolumeID(volumeID) {
		return LocalDiskReprobeReport{}, fmt.Errorf("local-disk-reprobe only supports local disk volumes")
	}

	diagnostics, err := collectLocalDiskSessionDiagnosticsWithKube(ctx, kubeClient)
	if err != nil {
		return LocalDiskReprobeReport{}, err
	}
	before, ok := localDiskDiagnosticForVolume(diagnostics, volumeID)
	if !ok {
		return LocalDiskReprobeReport{}, fmt.Errorf("no node-local session or local device report was found for volume %s", volumeID)
	}
	report := LocalDiskReprobeReport{
		Timestamp:         time.Now().UTC(),
		VolumeID:          volumeID,
		StagingTargetPath: strings.TrimSpace(before.StagingTargetPath),
		Before:            &before,
	}
	if report.StagingTargetPath == "" {
		return report, fmt.Errorf("volume %s has no staging target path in node-local diagnostics", volumeID)
	}
	if len(before.PublishedTargets) > 0 {
		if !opts.AllowPublished {
			return report, fmt.Errorf("volume %s still has published targets; rerun with -allow-published-reprobe and recovery-mode=manual if you intend to unstage it anyway", volumeID)
		}
		if err := requireCurrentManualRecovery(ctx, kubeClient, volumeID); err != nil {
			return report, err
		}
		report.PublishedGuardBypassed = true
	}

	if err := cleanupLocalDiskStagePath(volumeID, report.StagingTargetPath, mounter, newLocalDiskSessionStore(localDiskSessionRootPath)); err != nil {
		return report, err
	}
	report.CleanupPerformed = true
	report.Message = fmt.Sprintf("cleaned staging target path %s for volume %s and removed any persisted local-disk session so the next publish must reprobe node-local device state", report.StagingTargetPath, volumeID)

	afterDiagnostics, afterErr := collectLocalDiskSessionDiagnosticsWithKube(ctx, kubeClient)
	if afterErr == nil {
		if after, ok := localDiskDiagnosticForVolume(afterDiagnostics, volumeID); ok {
			report.After = &after
		}
	}
	if report.After == nil {
		report.After = &LocalDiskSessionDiagnostic{
			VolumeID:                 volumeID,
			StagingTargetPath:        report.StagingTargetPath,
			CurrentStageMountState:   "missing",
			CurrentStageMountMessage: "stage path cleanup completed and no node-local session remained for this volume",
		}
	}
	return report, nil
}

func requireCurrentManualRecovery(ctx context.Context, kubeClient kubernetes.Interface, volumeID string) error {
	if kubeClient == nil {
		return fmt.Errorf("cannot verify current manual recovery for volume %s without Kubernetes", volumeID)
	}
	runtime := &KubeRuntime{client: kubeClient, enabled: true}
	runtimeCtx, err := runtime.ResolveVolumeRuntimeContext(ctx, volumeID)
	if err != nil {
		return fmt.Errorf("cannot verify current manual recovery for volume %s: %w", volumeID, err)
	}
	if runtimeCtx.PVCName != "" {
		pvc, err := kubeClient.CoreV1().PersistentVolumeClaims(runtimeCtx.PVCNamespace).Get(ctx, runtimeCtx.PVCName, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("cannot verify current PVC recovery annotations: %w", err)
		}
		runtimeCtx.PVCAnnotations = cloneStringMap(pvc.Annotations)
	}
	control := resolvedRecoveryControlState(volumeID, runtimeCtx, VolumeRecoveryControlState{})
	if !control.ManualActive() || control.ExpiresAt == nil {
		return fmt.Errorf("volume %s requires current recovery-mode=manual with a future recovery-mode-until before forcing an unstage", volumeID)
	}
	return nil
}

func collectLocalDiskSessionDiagnosticsWithKube(ctx context.Context, kubeClient kubernetes.Interface) ([]LocalDiskSessionDiagnostic, error) {
	sessions, err := newLocalDiskSessionStore(localDiskSessionRootPath).List()
	if err != nil {
		return nil, err
	}
	mountSources := currentMountSources()
	reports := map[string]LocalDeviceMissingReport{}
	if kubeClient != nil {
		reports = localDeviceReportSnapshot(ctx, kubeClient)
	}
	diagnostics := make([]LocalDiskSessionDiagnostic, 0, len(sessions)+len(reports))
	seen := map[string]struct{}{}
	for _, session := range sessions {
		diagnostics = append(diagnostics, localDiskSessionDiagnostic(session, reports[session.VolumeID], mountSources))
		seen[strings.TrimSpace(session.VolumeID)] = struct{}{}
	}
	for volumeID, report := range reports {
		if _, ok := seen[volumeID]; ok {
			continue
		}
		diagnostics = append(diagnostics, localDiskReportDiagnostic(report, mountSources))
	}
	sort.Slice(diagnostics, func(i, j int) bool {
		if diagnostics[i].PVCNamespace != diagnostics[j].PVCNamespace {
			return diagnostics[i].PVCNamespace < diagnostics[j].PVCNamespace
		}
		if diagnostics[i].PVCName != diagnostics[j].PVCName {
			return diagnostics[i].PVCName < diagnostics[j].PVCName
		}
		return diagnostics[i].VolumeID < diagnostics[j].VolumeID
	})
	return diagnostics, nil
}

func supportBundleLocalDiskSessionDiagnostics(ctx context.Context, kubeClient kubernetes.Interface) ([]LocalDiskSessionDiagnostic, string) {
	diagnostics, err := collectLocalDiskSessionDiagnosticsWithKube(ctx, kubeClient)
	if err == nil {
		if len(diagnostics) == 0 {
			if _, statErr := os.Stat(localDiskSessionRootPath); statErr == nil {
				return diagnostics, ""
			}
		} else {
			return diagnostics, ""
		}
	}
	if err != nil {
		return nil, fmt.Sprintf("node-local disk sessions were not readable from this container (%v); run opennebula-csi --mode=local-disk-sessions on a node plugin pod for node-side session evidence", err)
	}
	return nil, "node-local disk sessions are not readable from this container; run opennebula-csi --mode=local-disk-sessions on a node plugin pod for node-side session evidence"
}

func localDiskSessionDiagnostic(session localDiskSession, report LocalDeviceMissingReport, mountSources map[string]string) LocalDiskSessionDiagnostic {
	targets := make([]string, 0, len(session.PublishedTargets))
	for _, target := range session.PublishedTargets {
		if trimmed := strings.TrimSpace(target.TargetPath); trimmed != "" {
			targets = append(targets, trimmed)
		}
	}
	sort.Strings(targets)
	identity := session.Identity
	normalizeLocalDiskIdentity(identity)
	diagnostic := LocalDiskSessionDiagnostic{
		VolumeID:               strings.TrimSpace(session.VolumeID),
		PVName:                 strings.TrimSpace(session.PVName),
		PVCNamespace:           strings.TrimSpace(session.PVCNamespace),
		PVCName:                strings.TrimSpace(session.PVCName),
		StagingTargetPath:      strings.TrimSpace(session.StagingTargetPath),
		PublishedTargets:       targets,
		LastHealthyIdentity:    identity,
		RecoveryAttempts:       session.RecoveryAttempts,
		LastRecoveredAt:        session.LastRecoveredAt,
		LastRecoveryMethod:     strings.TrimSpace(session.LastRecoveryMethod),
		LastRecoveryToken:      strings.TrimSpace(session.LastRecoveryToken),
		LastRecoveryError:      strings.TrimSpace(session.LastRecoveryError),
		ConfirmationState:      strings.TrimSpace(session.ConfirmationState),
		ConfirmationDeadline:   session.ConfirmationDeadline,
		ExpectedTarget:         strings.TrimSpace(session.ExpectedTarget),
		ExpectedSerial:         strings.TrimSpace(session.ExpectedSerial),
		ExpectedVolumeName:     strings.TrimSpace(session.VolumeName),
		AttachmentState:        strings.TrimSpace(session.AttachmentState),
		MetadataAttachedToNode: session.MetadataAttachedToNode,
		MetadataTarget:         strings.TrimSpace(session.MetadataTarget),
		LastObservedDevicePath: strings.TrimSpace(session.DevicePath),
		LastObservedByIDPath:   localDiskObservedByIDPath(identity),
		RecoveryMode:           strings.TrimSpace(session.RecoveryMode),
		RecoveryTicket:         strings.TrimSpace(session.RecoveryTicket),
		RecoveryAdoptedDevice:  session.RecoveryAdoptedDevice,
	}
	diagnostic = mergeLocalDiskReportDiagnostic(diagnostic, report)
	return enrichLocalDiskSessionMountDiagnostic(diagnostic, mountSources)
}

func localDiskReportDiagnostic(report LocalDeviceMissingReport, mountSources map[string]string) LocalDiskSessionDiagnostic {
	diagnostic := mergeLocalDiskReportDiagnostic(LocalDiskSessionDiagnostic{
		VolumeID:               strings.TrimSpace(report.VolumeID),
		PVName:                 strings.TrimSpace(report.PVName),
		PVCNamespace:           strings.TrimSpace(report.PVCNamespace),
		PVCName:                strings.TrimSpace(report.PVCName),
		StagingTargetPath:      strings.TrimSpace(report.StagingTargetPath),
		FailureClass:           localDeviceFailureClass(report),
		RecoveryAttempts:       report.RecoveryAttempts,
		LastRecoveredAt:        report.LastRecoveryAt,
		LastRecoveryMethod:     strings.TrimSpace(report.RecoveryMethod),
		LastRecoveryToken:      strings.TrimSpace(report.RecoveryToken),
		LastRecoveryError:      strings.TrimSpace(report.LastRecoveryError),
		ConfirmationState:      strings.TrimSpace(report.ConfirmationState),
		ConfirmationDeadline:   report.ConfirmationDeadline,
		ExpectedTarget:         strings.TrimSpace(report.ExpectedTarget),
		ExpectedSerial:         strings.TrimSpace(report.DeviceSerial),
		ExpectedVolumeName:     strings.TrimSpace(report.VolumeName),
		AttachmentState:        strings.TrimSpace(report.AttachmentState),
		MetadataAttachedToNode: report.MetadataAttachedToNode,
		MetadataTarget:         strings.TrimSpace(report.MetadataTarget),
		LastObservedDevicePath: strings.TrimSpace(report.DevicePath),
	}, report)
	return enrichLocalDiskSessionMountDiagnostic(diagnostic, mountSources)
}

func mergeLocalDiskReportDiagnostic(diagnostic LocalDiskSessionDiagnostic, report LocalDeviceMissingReport) LocalDiskSessionDiagnostic {
	if strings.TrimSpace(report.VolumeID) == "" {
		return diagnostic
	}
	diagnostic.FailureClass = firstNonEmpty(diagnostic.FailureClass, localDeviceFailureClass(report))
	diagnostic.RecoveryAttempts = maxInt(diagnostic.RecoveryAttempts, report.RecoveryAttempts)
	if diagnostic.LastRecoveredAt == nil {
		diagnostic.LastRecoveredAt = report.LastRecoveryAt
	}
	diagnostic.LastRecoveryMethod = firstNonEmpty(diagnostic.LastRecoveryMethod, strings.TrimSpace(report.RecoveryMethod))
	diagnostic.LastRecoveryToken = firstNonEmpty(diagnostic.LastRecoveryToken, strings.TrimSpace(report.RecoveryToken))
	diagnostic.LastRecoveryError = firstNonEmpty(diagnostic.LastRecoveryError, strings.TrimSpace(report.LastRecoveryError))
	diagnostic.ConfirmationState = firstNonEmpty(diagnostic.ConfirmationState, strings.TrimSpace(report.ConfirmationState))
	if diagnostic.ConfirmationDeadline == nil {
		diagnostic.ConfirmationDeadline = report.ConfirmationDeadline
	}
	diagnostic.ExpectedTarget = firstNonEmpty(diagnostic.ExpectedTarget, strings.TrimSpace(report.ExpectedTarget), strings.TrimSpace(report.VolumeName))
	diagnostic.ExpectedSerial = firstNonEmpty(diagnostic.ExpectedSerial, strings.TrimSpace(report.DeviceSerial))
	diagnostic.ExpectedVolumeName = firstNonEmpty(diagnostic.ExpectedVolumeName, strings.TrimSpace(report.VolumeName))
	diagnostic.AttachmentState = firstNonEmpty(diagnostic.AttachmentState, strings.TrimSpace(report.AttachmentState))
	diagnostic.MetadataAttachedToNode = diagnostic.MetadataAttachedToNode || report.MetadataAttachedToNode
	diagnostic.MetadataTarget = firstNonEmpty(diagnostic.MetadataTarget, strings.TrimSpace(report.MetadataTarget))
	diagnostic.LastObservedDevicePath = firstNonEmpty(diagnostic.LastObservedDevicePath, strings.TrimSpace(report.DevicePath))
	return diagnostic
}

func enrichLocalDiskSessionMountDiagnostic(diagnostic LocalDiskSessionDiagnostic, mountSources map[string]string) LocalDiskSessionDiagnostic {
	stagePath := strings.TrimSpace(diagnostic.StagingTargetPath)
	if stagePath == "" {
		return diagnostic
	}
	mountSource := strings.TrimSpace(mountSources[stagePath])
	diagnostic.CurrentStageMountSource = mountSource
	if mountSource == "" {
		diagnostic.CurrentStageMountState = "missing"
		diagnostic.CurrentStageMountMessage = "stage path is not present in the current mount table"
		return diagnostic
	}
	expectedSource := normalizedRecoveryDeviceName(firstNonEmpty(diagnostic.LastObservedDevicePath, diagnostic.LastObservedByIDPath))
	observedSource := normalizedRecoveryDeviceName(mountSource)
	if expectedSource != "" && observedSource == expectedSource {
		diagnostic.CurrentStageMountMatchesExpected = true
		diagnostic.CurrentStageMountState = "confirmed"
		diagnostic.CurrentStageMountMessage = fmt.Sprintf("stage path is mounted from expected device source %s", mountSource)
		return diagnostic
	}
	if diagnostic.ExpectedSerial != "" && strings.Contains(strings.ToLower(mountSource), strings.ToLower(diagnostic.ExpectedSerial)) {
		diagnostic.CurrentStageMountMatchesExpected = true
		diagnostic.CurrentStageMountState = "confirmed"
		diagnostic.CurrentStageMountMessage = fmt.Sprintf("stage path source %s matches expected serial %s", mountSource, diagnostic.ExpectedSerial)
		return diagnostic
	}
	diagnostic.CurrentStageMountState = "mismatch"
	diagnostic.CurrentStageMountMessage = fmt.Sprintf("stage path source %s does not match expected device evidence", mountSource)
	return diagnostic
}

func resolveByIDForReport(serial, fallback string) (string, string) {
	if strings.TrimSpace(serial) == "" {
		return "", fallback
	}
	candidates, err := nodeByIDGlob(filepath.Join(defaultDiskPath, "disk", "by-id", "*"))
	if err != nil {
		return "", fallback
	}
	for _, candidate := range candidates {
		if !strings.Contains(strings.ToLower(filepath.Base(candidate)), strings.ToLower(serial)) {
			continue
		}
		resolved, err := nodeEvalSymlinks(candidate)
		if err != nil {
			return candidate, fallback
		}
		return candidate, resolved
	}
	return "", fallback
}

func hotplugDiagnosticSnapshot(ctx context.Context, kubeClient kubernetes.Interface, cfg config.CSIPluginConfig) map[string]opennebula.HotplugDiagnosis {
	snapshot := map[string]opennebula.HotplugDiagnosis{}
	cm, err := kubeClient.CoreV1().ConfigMaps(namespaceFromServiceAccount()).Get(ctx, hotplugDiagnosticsConfigMapName, metav1.GetOptions{})
	if err != nil {
		return snapshot
	}
	diagnosisConfig := loadHotplugDiagnosisConfig(cfg)
	now := time.Now().UTC()
	for node, raw := range cm.Data {
		var observation opennebula.HotplugObservation
		if err := json.Unmarshal([]byte(raw), &observation); err != nil {
			continue
		}
		if observation.Node == "" {
			observation.Node = node
		}
		current := observation
		current.LastObservedAt = now
		diagnosis, _ := opennebula.ClassifyHotplugObservation(current, &observation, diagnosisConfig)
		snapshot[node] = diagnosis
	}
	return snapshot
}

func buildHotplugQueueRisks(queue map[string]HotplugQueueNodeSnapshot, diagnostics map[string]opennebula.HotplugDiagnosis, cfg config.CSIPluginConfig) []HotplugQueueRisk {
	risks := make([]HotplugQueueRisk, 0)
	activeLimit := int64(loadHotplugQueueMaxActive(cfg).Seconds())
	stuckAfter := int64(loadHotplugDiagnosisConfig(cfg).StuckAfter.Seconds())
	if activeLimit <= 0 {
		activeLimit = 900
	}
	if stuckAfter <= 0 {
		stuckAfter = 300
	}
	maxWait := int64(loadHotplugQueueMaxWaitCap(cfg).Seconds())
	if maxWait <= 0 {
		maxWait = int64(loadHotplugQueueMaxWait(cfg).Seconds())
	}
	for node, snapshot := range queue {
		diagnosis := diagnostics[node]
		if snapshot.Active != nil && diagnosis.Classification == opennebula.HotplugClassificationStuck {
			risks = append(risks, HotplugQueueRisk{
				Node:             node,
				Reason:           "opennebula_hotplug_stuck",
				Classification:   diagnosis.Classification,
				Operation:        snapshot.Active.Operation,
				Volume:           snapshot.Active.Volume,
				ActiveAgeSeconds: snapshot.ActiveAgeSeconds,
				QueuedCount:      snapshot.QueuedCount,
				OldestAgeSeconds: snapshot.OldestAgeSeconds,
				Message:          diagnosis.Message,
			})
			continue
		}
		if snapshot.Active != nil && snapshot.ActiveAgeSeconds >= activeLimit {
			risks = append(risks, HotplugQueueRisk{
				Node:             node,
				Reason:           "active_request_exceeded_timeout",
				Classification:   diagnosis.Classification,
				Operation:        snapshot.Active.Operation,
				Volume:           snapshot.Active.Volume,
				ActiveAgeSeconds: snapshot.ActiveAgeSeconds,
				QueuedCount:      snapshot.QueuedCount,
				OldestAgeSeconds: snapshot.OldestAgeSeconds,
				Message:          fmt.Sprintf("active hotplug request has been running for %ds, beyond configured max active time %ds", snapshot.ActiveAgeSeconds, activeLimit),
			})
			continue
		}
		if snapshot.Active != nil && snapshot.ActiveAgeSeconds >= stuckAfter && snapshot.QueuedCount > 0 {
			risks = append(risks, HotplugQueueRisk{
				Node:             node,
				Reason:           "queue_blocked_by_long_active_request",
				Classification:   diagnosis.Classification,
				Operation:        snapshot.Active.Operation,
				Volume:           snapshot.Active.Volume,
				ActiveAgeSeconds: snapshot.ActiveAgeSeconds,
				QueuedCount:      snapshot.QueuedCount,
				OldestAgeSeconds: snapshot.OldestAgeSeconds,
				Message:          fmt.Sprintf("%d queued request(s) are waiting behind an active hotplug request that has run for %ds", snapshot.QueuedCount, snapshot.ActiveAgeSeconds),
			})
			continue
		}
		if snapshot.QueuedCount > 0 && maxWait > 0 && snapshot.OldestAgeSeconds >= maxWait {
			risks = append(risks, HotplugQueueRisk{
				Node:             node,
				Reason:           "queued_request_wait_exceeded",
				Classification:   diagnosis.Classification,
				QueuedCount:      snapshot.QueuedCount,
				OldestAgeSeconds: snapshot.OldestAgeSeconds,
				Message:          fmt.Sprintf("oldest queued hotplug request has waited for %ds, beyond configured wait cap %ds", snapshot.OldestAgeSeconds, maxWait),
			})
		}
	}
	sort.Slice(risks, func(i, j int) bool {
		if risks[i].Reason == risks[j].Reason {
			return risks[i].Node < risks[j].Node
		}
		return risks[i].Reason < risks[j].Reason
	})
	return risks
}
