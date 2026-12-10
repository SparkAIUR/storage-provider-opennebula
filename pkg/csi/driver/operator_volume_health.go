package driver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	inventorycache "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/cache"
	"io"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"os"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"strconv"
	"strings"
	"time"
)

type InventoryValidateOptions struct {
	DatastoreID  int
	StorageClass string
	Size         string
	AccessModes  []corev1.PersistentVolumeAccessMode
	FioArgs      []string
	Timeout      time.Duration
}

type VolumeHealthOptions struct {
	VolumeID string
	PVName   string
	PVC      string
}

type inventoryValidateResult struct {
	DatastoreID *int   `json:"datastoreID,omitempty"`
	Name        string `json:"name"`
	Phase       string `json:"phase"`
	Summary     string `json:"summary"`
	Message     string `json:"message,omitempty"`
	RunName     string `json:"runName"`
	RunNonce    string `json:"runNonce,omitempty"`
}

type VolumeHealthReport struct {
	PVName               string                               `json:"pvName,omitempty"`
	PVCNamespace         string                               `json:"pvcNamespace,omitempty"`
	PVCName              string                               `json:"pvcName,omitempty"`
	VolumeID             string                               `json:"volumeID,omitempty"`
	VolumeAttachment     string                               `json:"volumeAttachment,omitempty"`
	NodeName             string                               `json:"nodeName,omitempty"`
	OpenNebulaImageID    string                               `json:"opennebulaImageID,omitempty"`
	OpenNebulaAttachment *opennebula.VolumeAttachmentMetadata `json:"openNebulaAttachment,omitempty"`
	AnnotationAudit      []AnnotationAuditFinding             `json:"annotationAudit,omitempty"`
	ExpectedSerial       string                               `json:"expectedSerial,omitempty"`
	ByIDPath             string                               `json:"byIDPath,omitempty"`
	ResolvedDevicePath   string                               `json:"resolvedDevicePath,omitempty"`
	StagePath            string                               `json:"stagePath,omitempty"`
	MountPath            string                               `json:"mountPath,omitempty"`
	MountSource          string                               `json:"mountSource,omitempty"`
	Status               string                               `json:"status"`
	Reason               string                               `json:"reason,omitempty"`
	Message              string                               `json:"message,omitempty"`
}

func RunInventoryValidateCommand(ctx context.Context, cfg config.CSIPluginConfig, opts InventoryValidateOptions, w io.Writer) error {
	if opts.DatastoreID < 0 {
		return fmt.Errorf("datastore ID must be provided")
	}
	if strings.TrimSpace(opts.StorageClass) == "" {
		return fmt.Errorf("storage class must be provided")
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 15 * time.Minute
	}

	client, err := inventoryClient()
	if err != nil {
		return err
	}
	return runInventoryValidation(ctx, client, opts, w)
}

func runInventoryValidation(ctx context.Context, client ctrlclient.Client, opts InventoryValidateOptions, w io.Writer) error {
	ds, err := findDatastoreByID(ctx, client, opts.DatastoreID)
	if err != nil {
		return err
	}

	runName := fmt.Sprintf("ds-%d-%d", opts.DatastoreID, time.Now().Unix())
	benchmarkRun := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
		TypeMeta: metav1.TypeMeta{
			APIVersion: inventoryv1alpha1.SchemeGroupVersion.String(),
			Kind:       "OpenNebulaDatastoreBenchmarkRun",
		},
		ObjectMeta: metav1.ObjectMeta{Name: runName},
		Spec: inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{
			DatastoreID:      &opts.DatastoreID,
			StorageClassName: opts.StorageClass,
			Size:             opts.Size,
			AccessModes:      append([]corev1.PersistentVolumeAccessMode(nil), opts.AccessModes...),
			FioArgs:          append([]string(nil), opts.FioArgs...),
		},
	}
	if err := client.Create(ctx, benchmarkRun); err != nil {
		return fmt.Errorf("failed to create datastore benchmark run: %w", err)
	}

	deadlineCtx, cancel := context.WithTimeout(ctx, opts.Timeout)
	defer cancel()

	var phase, message string
	timeout := func() error {
		err := fmt.Errorf("timed out waiting for validation run %s on datastore %d: %w", runName, opts.DatastoreID, context.DeadlineExceeded)
		if phase == "" && message == "" {
			return err
		}
		return fmt.Errorf("%w (last phase %q, message %q)", err, phase, message)
	}
	for {
		current := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
		if err := client.Get(deadlineCtx, ctrlclient.ObjectKey{Name: runName}, current); err != nil {
			if errors.Is(deadlineCtx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
				return timeout()
			}
			return err
		}
		phase, message = current.Status.Phase, current.Status.Message
		statusMessage, _, _ := strings.Cut(message, inventoryv1alpha1.BenchmarkCleanupPendingSeparator)
		if phase == inventoryv1alpha1.ValidationPhaseRunning && statusMessage == inventoryv1alpha1.BenchmarkMissingJobHoldMessage {
			phase = inventoryv1alpha1.BenchmarkHeldDisplay
		}
		switch phase {
		case inventoryv1alpha1.ValidationPhaseSucceeded, inventoryv1alpha1.ValidationPhaseFailed:
			result := inventoryValidateResult{
				DatastoreID: current.Status.DatastoreID,
				Name:        ds.Status.Name,
				Phase:       phase,
				Summary:     benchmarkSummaryForCommand(current.Status),
				Message:     message,
				RunName:     runName,
				RunNonce:    runName,
			}
			enc := json.NewEncoder(w)
			enc.SetIndent("", "  ")
			return enc.Encode(result)
		}
		select {
		case <-deadlineCtx.Done():
			if errors.Is(deadlineCtx.Err(), context.DeadlineExceeded) {
				return timeout()
			}
			return deadlineCtx.Err()
		case <-time.After(5 * time.Second):
		}
	}
}

func RunVolumeHealthCommand(ctx context.Context, cfg config.CSIPluginConfig, opts VolumeHealthOptions, w io.Writer) error {
	kubeClient, _, err := preflightKubeClients()
	if err != nil {
		return err
	}
	var invClient ctrlclient.Client
	if restConfig, err := loadKubeRestConfig(); err == nil {
		invClient = newInventoryRuntimeClient(restConfig)
	}
	reports, err := collectVolumeHealthReports(ctx, kubeClient, invClient, cfg, opts)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(reports)
}

func findDatastoreByID(ctx context.Context, client ctrlclient.Client, datastoreID int) (*inventoryv1alpha1.OpenNebulaDatastore, error) {
	var list inventoryv1alpha1.OpenNebulaDatastoreList
	if err := client.List(ctx, &list); err != nil {
		return nil, err
	}
	record, found, err := inventorycache.ResolveDatastoreRecord(list.Items, datastoreID)
	if err != nil {
		return nil, err
	}
	if found && record.Spec.Discovery.OpenNebulaDatastoreID != nil {
		return record, nil
	}
	return nil, fmt.Errorf("opennebuladatastore with ID %d was not found", datastoreID)
}

func collectVolumeHealthReports(ctx context.Context, kubeClient kubernetes.Interface, invClient ctrlclient.Client, cfg config.CSIPluginConfig, opts VolumeHealthOptions) ([]VolumeHealthReport, error) {
	pvs, err := kubeClient.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	vas, err := kubeClient.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	return projectVolumeHealthReports(ctx, kubeClient, invClient, cfg, opts, pvs.Items, vas.Items), nil
}

func projectVolumeHealthReports(ctx context.Context, kubeClient kubernetes.Interface, invClient ctrlclient.Client, cfg config.CSIPluginConfig, opts VolumeHealthOptions, pvs []corev1.PersistentVolume, vas []storagev1.VolumeAttachment) []VolumeHealthReport {
	localSessions, _ := newLocalDiskSessionStore(localDiskSessionRootPath).List()
	sharedSessions, _ := newSharedFilesystemSessionStore(sharedFilesystemSessionRootPath).List()
	mountSources := currentMountSources()
	openNebulaMetadata := openNebulaAttachmentMetadataSnapshot(ctx, cfg, pvs, vas)
	auditRuntime := &KubeRuntime{client: kubeClient, inventoryClient: invClient, enabled: true}

	reports := make([]VolumeHealthReport, 0)
	for _, pv := range pvs {
		if pv.Spec.CSI == nil || !volumeHealthMatches(pv, opts) {
			continue
		}
		report := VolumeHealthReport{
			PVName:   pv.Name,
			VolumeID: pv.Spec.CSI.VolumeHandle,
			Status:   "unknown",
		}
		if pv.Spec.ClaimRef != nil {
			report.PVCNamespace = pv.Spec.ClaimRef.Namespace
			report.PVCName = pv.Spec.ClaimRef.Name
			if pvc, pvcErr := kubeClient.CoreV1().PersistentVolumeClaims(report.PVCNamespace).Get(ctx, report.PVCName, metav1.GetOptions{}); pvcErr == nil {
				pvcCopy := pvc
				report.AnnotationAudit = append(report.AnnotationAudit, auditSoftPlacementAnnotations(ctx, auditRuntime, &pv, pvcCopy)...)
				report.AnnotationAudit = append(report.AnnotationAudit, auditVolumeAnnotations("pvc", pvc.Annotations)...)
			} else {
				report.AnnotationAudit = append(report.AnnotationAudit, auditSoftPlacementAnnotations(ctx, auditRuntime, &pv, nil)...)
			}
		} else {
			report.AnnotationAudit = append(report.AnnotationAudit, auditSoftPlacementAnnotations(ctx, auditRuntime, &pv, nil)...)
		}
		report.AnnotationAudit = append(report.AnnotationAudit, auditVolumeAnnotations("pv", pv.Annotations)...)
		for _, va := range vas {
			if va.Spec.Source.PersistentVolumeName == nil || *va.Spec.Source.PersistentVolumeName != pv.Name {
				continue
			}
			report.VolumeAttachment = va.Name
			report.NodeName = va.Spec.NodeName
			break
		}
		if metadata, ok := openNebulaMetadata[metadataSnapshotKey(report.VolumeID, report.NodeName)]; ok {
			report.OpenNebulaAttachment = metadata
			if metadata.ImageID > 0 {
				report.OpenNebulaImageID = strconv.Itoa(metadata.ImageID)
			}
		}
		if session, ok := localSessionForVolume(localSessions, report.VolumeID); ok {
			report.StagePath = session.StagingTargetPath
			report.ExpectedSerial = session.DeviceSerial
			report.OpenNebulaImageID = firstNonEmpty(session.OpenNebulaImageID, report.OpenNebulaImageID)
			report.ResolvedDevicePath = session.DevicePath
			report.ByIDPath, report.ResolvedDevicePath = resolveByIDForReport(session.DeviceSerial, report.ResolvedDevicePath)
			report.MountSource = mountSources[session.StagingTargetPath]
			report.MountPath = session.StagingTargetPath
			report.Status, report.Reason, report.Message = classifyVolumeHealthReport(report)
			reports = append(reports, report)
			for _, target := range session.PublishedTargets {
				targetReport := report
				targetReport.MountPath = target.TargetPath
				targetReport.MountSource = mountSources[target.TargetPath]
				targetReport.Status, targetReport.Reason, targetReport.Message = classifyVolumeHealthReport(targetReport)
				reports = append(reports, targetReport)
			}
			continue
		}
		if session, ok := sharedSessionForVolume(sharedSessions, report.VolumeID); ok {
			report.StagePath = session.StagingTargetPath
			report.MountPath = session.StagingTargetPath
			report.MountSource = mountSources[session.StagingTargetPath]
			report.Status = "cephfs-session"
			report.Reason = "CephFSSessionPresent"
			reports = append(reports, report)
			for _, target := range session.PublishedTargets {
				targetReport := report
				targetReport.MountPath = target.TargetPath
				targetReport.MountSource = mountSources[target.TargetPath]
				reports = append(reports, targetReport)
			}
			continue
		}
		report.Status = "no-node-session"
		report.Reason = "SessionNotFound"
		report.Message = "No local node session was found in this container"
		if status, reason, message, ok := classifyOpenNebulaMetadataHealth(report); ok {
			report.Status, report.Reason, report.Message = status, reason, message
		}
		reports = append(reports, report)
	}
	return reports
}

func volumeHealthMatches(pv corev1.PersistentVolume, opts VolumeHealthOptions) bool {
	if strings.TrimSpace(opts.VolumeID) != "" && pv.Spec.CSI.VolumeHandle != strings.TrimSpace(opts.VolumeID) {
		return false
	}
	if strings.TrimSpace(opts.PVName) != "" && pv.Name != strings.TrimSpace(opts.PVName) {
		return false
	}
	if strings.TrimSpace(opts.PVC) != "" {
		namespace, name, ok := strings.Cut(strings.TrimSpace(opts.PVC), "/")
		if !ok || pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Namespace != namespace || pv.Spec.ClaimRef.Name != name {
			return false
		}
	}
	return true
}

func classifyVolumeHealthReport(report VolumeHealthReport) (string, string, string) {
	if status, reason, message, ok := classifyOpenNebulaMetadataHealth(report); ok {
		return status, reason, message
	}
	if strings.TrimSpace(report.MountPath) == "" {
		return "unknown", "MountPathMissing", "No node mount path was available"
	}
	if strings.TrimSpace(report.MountSource) == "" {
		return "stale", "MountSourceMissing", "Mount path is not present in the current mount table"
	}
	if strings.HasPrefix(report.MountSource, "/dev/") {
		if _, err := os.Stat(report.MountSource); err != nil {
			return "stale", "MountSourceDeviceMissing", err.Error()
		}
		if report.ExpectedSerial != "" && !strings.Contains(strings.ToLower(report.MountSource), strings.ToLower(report.ExpectedSerial)) && report.ByIDPath != "" && report.ResolvedDevicePath != report.MountSource {
			return "stale", "DeviceSerialMoved", fmt.Sprintf("expected serial %s resolves to %s but mount source is %s", report.ExpectedSerial, report.ResolvedDevicePath, report.MountSource)
		}
	}
	return "healthy", "MountPresent", "Mount source is present"
}

func classifyOpenNebulaMetadataHealth(report VolumeHealthReport) (string, string, string, bool) {
	if report.OpenNebulaAttachment == nil {
		return "", "", "", false
	}
	if attachmentMetadataDriftDetected(report.OpenNebulaAttachment) && strings.TrimSpace(report.NodeName) != "" {
		return "stale", "OpenNebulaMetadataDrift", metadataDriftMessage(report.OpenNebulaAttachment, report.VolumeID, report.NodeName), true
	}
	if strings.TrimSpace(report.NodeName) == "" && report.OpenNebulaAttachment.ImageRunningVMs > 0 {
		return "attention", "OpenNebulaMetadataOwnerPresent", fmt.Sprintf("OpenNebula image %d reports runningVMs=%d ownerVMs=%s but Kubernetes has no selected VolumeAttachment node in this report", report.OpenNebulaAttachment.ImageID, report.OpenNebulaAttachment.ImageRunningVMs, firstNonEmpty(intList(report.OpenNebulaAttachment.ImageVMIDs), "unknown")), true
	}
	return "", "", "", false
}

func openNebulaAttachmentMetadataSnapshot(ctx context.Context, cfg config.CSIPluginConfig, pvs []corev1.PersistentVolume, vas []storagev1.VolumeAttachment) map[string]*opennebula.VolumeAttachmentMetadata {
	snapshot := map[string]*opennebula.VolumeAttachmentMetadata{}
	endpoint, endpointOK := cfg.GetString(config.OpenNebulaRPCEndpointVar)
	credentials, credentialsOK := cfg.GetString(config.OpenNebulaCredentialsVar)
	if !endpointOK || !credentialsOK || strings.TrimSpace(endpoint) == "" || strings.TrimSpace(credentials) == "" {
		return snapshot
	}
	identities, err := loadCephBridgeIdentities(cfg)
	if err != nil {
		return snapshot
	}
	provider, err := opennebula.NewPersistentDiskVolumeProvider(opennebula.NewClient(opennebula.OpenNebulaConfig{
		Endpoint:    endpoint,
		Credentials: credentials,
	}), loadHotplugTimeoutPolicy(cfg), identities)
	if err != nil {
		return snapshot
	}

	nodeByPV := map[string]string{}
	for _, va := range vas {
		if va.Spec.Source.PersistentVolumeName == nil {
			continue
		}
		if strings.TrimSpace(va.Spec.NodeName) == "" {
			continue
		}
		nodeByPV[strings.TrimSpace(*va.Spec.Source.PersistentVolumeName)] = strings.TrimSpace(va.Spec.NodeName)
	}

	for _, pv := range pvs {
		if pv.Spec.CSI == nil || strings.TrimSpace(pv.Spec.CSI.Driver) != DefaultDriverName || opennebula.IsSharedFilesystemVolumeID(pv.Spec.CSI.VolumeHandle) {
			continue
		}
		volumeID := strings.TrimSpace(pv.Spec.CSI.VolumeHandle)
		if volumeID == "" {
			continue
		}
		nodeName := nodeByPV[pv.Name]
		metadata, err := provider.InspectVolumeAttachment(ctx, volumeID, nodeName)
		if err != nil {
			continue
		}
		snapshot[metadataSnapshotKey(volumeID, nodeName)] = metadata
	}
	return snapshot
}

func metadataSnapshotKey(volumeID, nodeName string) string {
	return strings.TrimSpace(volumeID) + "\x00" + strings.TrimSpace(nodeName)
}

func validationSummaryForCommand(status inventoryv1alpha1.OpenNebulaDatastoreStatus) string {
	if strings.TrimSpace(status.LastValidationSummary) != "" && status.LastValidationSummary != "-" {
		return status.LastValidationSummary
	}
	if strings.TrimSpace(status.Validation.Message) != "" {
		return status.Validation.Message
	}
	return status.Validation.Phase
}

func benchmarkSummaryForCommand(status inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus) string {
	if strings.TrimSpace(status.Summary) != "" && status.Summary != "-" {
		return status.Summary
	}
	if strings.TrimSpace(status.Message) != "" {
		return status.Message
	}
	return status.Phase
}
