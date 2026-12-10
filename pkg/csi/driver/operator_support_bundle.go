package driver

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	"io"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"math"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sort"
	"strings"
	"time"
)

type ControllerContainerDiagnostic struct {
	Name                  string     `json:"name"`
	Ready                 bool       `json:"ready"`
	Started               *bool      `json:"started,omitempty"`
	RestartCount          int32      `json:"restartCount,omitempty"`
	State                 string     `json:"state,omitempty"`
	LastTerminationReason string     `json:"lastTerminationReason,omitempty"`
	LastFinishedAt        *time.Time `json:"lastFinishedAt,omitempty"`
}

type ControllerPodDiagnostic struct {
	Name       string                          `json:"name"`
	Namespace  string                          `json:"namespace,omitempty"`
	NodeName   string                          `json:"nodeName,omitempty"`
	PodIP      string                          `json:"podIP,omitempty"`
	Phase      string                          `json:"phase,omitempty"`
	StartTime  *time.Time                      `json:"startTime,omitempty"`
	AgeSeconds int64                           `json:"ageSeconds,omitempty"`
	Containers []ControllerContainerDiagnostic `json:"containers,omitempty"`
}

type HotplugQueueReasonSnapshot struct {
	EventReason    string    `json:"eventReason"`
	QueueReason    string    `json:"queueReason,omitempty"`
	Count          int       `json:"count"`
	LastMessage    string    `json:"lastMessage,omitempty"`
	LastObservedAt time.Time `json:"lastObservedAt,omitempty"`
}

type StorageClassImmutableFieldSnapshot struct {
	Name                 string            `json:"name"`
	Provisioner          string            `json:"provisioner"`
	ReclaimPolicy        string            `json:"reclaimPolicy,omitempty"`
	VolumeBindingMode    string            `json:"volumeBindingMode,omitempty"`
	AllowVolumeExpansion bool              `json:"allowVolumeExpansion,omitempty"`
	Parameters           map[string]string `json:"parameters,omitempty"`
	ParametersHash       string            `json:"parametersHash,omitempty"`
}

type SupportBundle struct {
	Timestamp                 time.Time                                           `json:"timestamp"`
	Config                    map[string]any                                      `json:"config"`
	FeatureGates              FeatureGates                                        `json:"featureGates"`
	ControllerLeadership      map[string]any                                      `json:"controllerLeadership"`
	ControllerPods            []ControllerPodDiagnostic                           `json:"controllerPods,omitempty"`
	HotplugCooldowns          map[string]any                                      `json:"hotplugCooldowns"`
	StickyAttachments         map[string]any                                      `json:"stickyAttachments"`
	VolumeHistory             map[string]VolumeHistoryRecord                      `json:"volumeHistory"`
	VolumeRepairState         map[string]VolumeRepairState                        `json:"volumeRepairState"`
	VolumeRecoveryControl     map[string]VolumeRecoveryControlState               `json:"volumeRecoveryControl"`
	VolumeDemand              map[string]VolumeDesiredState                       `json:"volumeDemand"`
	LastNodeProtection        map[string]LocalRWOProtectionDecision               `json:"lastNodeProtection"`
	VolumeQuarantine          map[string]any                                      `json:"volumeQuarantine"`
	HostArtifactQuarantine    map[string]any                                      `json:"hostArtifactQuarantine"`
	LocalDeviceReports        map[string]LocalDeviceMissingReport                 `json:"localDeviceReports"`
	NodeLocalDiskSessions     []LocalDiskSessionDiagnostic                        `json:"nodeLocalDiskSessions,omitempty"`
	NodeLocalSessionReference string                                              `json:"nodeLocalSessionReference,omitempty"`
	HotplugQueue              map[string]any                                      `json:"hotplugQueue"`
	HotplugDiagnostics        map[string]opennebula.HotplugDiagnosis              `json:"hotplugDiagnostics"`
	HotplugQueueRisks         []HotplugQueueRisk                                  `json:"hotplugQueueRisks,omitempty"`
	HotplugQueueRecentReasons []HotplugQueueReasonSnapshot                        `json:"hotplugQueueRecentReasons,omitempty"`
	AdaptiveTimeouts          map[string]any                                      `json:"adaptiveTimeouts"`
	AdaptiveRecommendations   map[string]any                                      `json:"adaptiveRecommendations"`
	Datastores                []inventoryv1alpha1.OpenNebulaDatastore             `json:"datastores"`
	BenchmarkRuns             []inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun `json:"benchmarkRuns"`
	Nodes                     []inventoryv1alpha1.OpenNebulaNode                  `json:"nodes"`
	StorageClassAudit         []inventoryv1alpha1.StorageClassDetail              `json:"storageClassAudit"`
	StorageClassImmutables    []StorageClassImmutableFieldSnapshot                `json:"storageClassImmutables"`
	VolumeHealth              []VolumeHealthReport                                `json:"volumeHealth,omitempty"`
	VolumeAttachments         []storagev1.VolumeAttachment                        `json:"volumeAttachments"`
	Events                    []corev1.Event                                      `json:"events"`
}

func RunSupportBundleCommand(ctx context.Context, cfg config.CSIPluginConfig, w io.Writer) error {
	kubeClient, _, err := preflightKubeClients()
	if err != nil {
		return err
	}
	invClient, err := inventoryClient()
	if err != nil {
		return err
	}

	return writeSupportBundle(ctx, cfg, kubeClient, invClient, w)
}

func writeSupportBundle(ctx context.Context, cfg config.CSIPluginConfig, kubeClient kubernetes.Interface, invClient ctrlclient.Client, w io.Writer) error {
	var dsList inventoryv1alpha1.OpenNebulaDatastoreList
	if err := invClient.List(ctx, &dsList); err != nil {
		return err
	}
	var nodeList inventoryv1alpha1.OpenNebulaNodeList
	if err := invClient.List(ctx, &nodeList); err != nil {
		return err
	}
	var benchmarkList inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunList
	if err := invClient.List(ctx, &benchmarkList); err != nil {
		return err
	}

	scList, err := kubeClient.StorageV1().StorageClasses().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	pvList, err := kubeClient.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	vaList, err := kubeClient.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	volumeHealth := projectVolumeHealthReports(ctx, kubeClient, invClient, cfg, VolumeHealthOptions{}, pvList.Items, vaList.Items)
	eventList, err := kubeClient.CoreV1().Events("").List(ctx, metav1.ListOptions{Limit: 50})
	if err != nil {
		return err
	}
	controllerPodList, err := kubeClient.CoreV1().Pods(namespaceFromServiceAccount()).List(ctx, metav1.ListOptions{
		LabelSelector: "app.kubernetes.io/component=controller",
	})
	if err != nil {
		return err
	}
	hotplugSnapshot := map[string]any{}
	if cm, cmErr := kubeClient.CoreV1().ConfigMaps(namespaceFromServiceAccount()).Get(ctx, hotplugStateConfigMapName, metav1.GetOptions{}); cmErr == nil {
		for node, raw := range cm.Data {
			var parsed any
			if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
				hotplugSnapshot[node] = raw
				continue
			}
			hotplugSnapshot[node] = parsed
		}
	}
	stickySnapshot := configMapJSONSnapshot(ctx, kubeClient, stickyAttachmentStateConfigMapName)
	volumeQuarantineSnapshot := configMapJSONSnapshot(ctx, kubeClient, volumeQuarantineStateConfigMapName)
	hostArtifactSnapshot := configMapJSONSnapshot(ctx, kubeClient, hostArtifactStateConfigMapName)
	localDeviceSnapshot := localDeviceReportSnapshot(ctx, kubeClient)
	queueSnapshot := configMapJSONSnapshot(ctx, kubeClient, hotplugQueueStateConfigMapName)
	typedQueueSnapshot := typedHotplugQueueSnapshot(ctx, kubeClient)
	hotplugDiagnostics := hotplugDiagnosticSnapshot(ctx, kubeClient, cfg)
	adaptiveSnapshot := configMapJSONSnapshot(ctx, kubeClient, adaptiveTimeoutObservationsConfigMapName)
	adaptiveRecommendations := adaptiveRecommendationSnapshot(cfg, adaptiveSnapshot)
	volumeHistorySnapshot, volumeRepairSnapshot, volumeRecoverySnapshot, volumeDemandSnapshot, protectionSnapshot := collectSupportBundleLocalRWOSnapshot(ctx, cfg, kubeClient, invClient, pvList.Items, vaList)
	nodeLocalDiskSessions, nodeLocalSessionReference := supportBundleLocalDiskSessionDiagnostics(ctx, kubeClient)
	volumeRecoverySnapshot = enrichRecoveryControlSupportSnapshot(volumeRecoverySnapshot, volumeDemandSnapshot, nodeLocalDiskSessions, volumeQuarantineSnapshot, hostArtifactSnapshot)

	bundle := SupportBundle{
		Timestamp:    time.Now().UTC(),
		Config:       supportBundleConfig(cfg),
		FeatureGates: loadFeatureGates(cfg),
		ControllerLeadership: map[string]any{
			"enabled":        getBool(cfg, config.ControllerLeaderElectionEnabledVar),
			"leaseName":      getString(cfg, config.ControllerLeaderElectionLeaseNameVar),
			"leaseNamespace": getString(cfg, config.ControllerLeaderElectionLeaseNamespaceVar),
			"leaseDuration":  getInt(cfg, config.ControllerLeaderElectionLeaseDurationVar),
			"renewDeadline":  getInt(cfg, config.ControllerLeaderElectionRenewDeadlineVar),
			"retryPeriod":    getInt(cfg, config.ControllerLeaderElectionRetryPeriodVar),
		},
		ControllerPods:            controllerPodDiagnostics(controllerPodList.Items),
		HotplugCooldowns:          hotplugSnapshot,
		StickyAttachments:         stickySnapshot,
		VolumeHistory:             volumeHistorySnapshot,
		VolumeRepairState:         volumeRepairSnapshot,
		VolumeRecoveryControl:     volumeRecoverySnapshot,
		VolumeDemand:              volumeDemandSnapshot,
		LastNodeProtection:        protectionSnapshot,
		VolumeQuarantine:          volumeQuarantineSnapshot,
		HostArtifactQuarantine:    hostArtifactSnapshot,
		LocalDeviceReports:        localDeviceSnapshot,
		NodeLocalDiskSessions:     nodeLocalDiskSessions,
		NodeLocalSessionReference: nodeLocalSessionReference,
		HotplugQueue:              queueSnapshot,
		HotplugDiagnostics:        hotplugDiagnostics,
		HotplugQueueRisks:         buildHotplugQueueRisks(typedQueueSnapshot, hotplugDiagnostics, cfg),
		HotplugQueueRecentReasons: summarizeHotplugQueueReasons(eventList.Items),
		AdaptiveTimeouts:          adaptiveSnapshot,
		AdaptiveRecommendations:   adaptiveRecommendations,
		Datastores:                dsList.Items,
		BenchmarkRuns:             benchmarkList.Items,
		Nodes:                     nodeList.Items,
		StorageClassAudit:         flattenStorageClassDetails(dsList.Items, scList.Items),
		StorageClassImmutables:    storageClassImmutableFieldSnapshots(scList.Items),
		VolumeHealth:              volumeHealth,
		VolumeAttachments:         vaList.Items,
		Events:                    eventList.Items,
	}

	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(bundle)
}

func controllerPodDiagnostics(pods []corev1.Pod) []ControllerPodDiagnostic {
	if len(pods) == 0 {
		return nil
	}
	now := time.Now().UTC()
	diagnostics := make([]ControllerPodDiagnostic, 0, len(pods))
	for _, pod := range pods {
		diagnostic := ControllerPodDiagnostic{
			Name:      pod.Name,
			Namespace: pod.Namespace,
			NodeName:  pod.Spec.NodeName,
			PodIP:     pod.Status.PodIP,
			Phase:     string(pod.Status.Phase),
		}
		if pod.Status.StartTime != nil && !pod.Status.StartTime.IsZero() {
			started := pod.Status.StartTime.UTC()
			diagnostic.StartTime = &started
			diagnostic.AgeSeconds = int64(now.Sub(started).Seconds())
		}
		diagnostic.Containers = controllerContainerDiagnostics(pod.Status.ContainerStatuses)
		diagnostics = append(diagnostics, diagnostic)
	}
	sort.Slice(diagnostics, func(i, j int) bool {
		return diagnostics[i].Name < diagnostics[j].Name
	})
	return diagnostics
}

func controllerContainerDiagnostics(statuses []corev1.ContainerStatus) []ControllerContainerDiagnostic {
	if len(statuses) == 0 {
		return nil
	}
	diagnostics := make([]ControllerContainerDiagnostic, 0, len(statuses))
	for _, status := range statuses {
		diagnostic := ControllerContainerDiagnostic{
			Name:         status.Name,
			Ready:        status.Ready,
			Started:      status.Started,
			RestartCount: status.RestartCount,
			State:        controllerContainerState(status.State),
		}
		if terminated := status.LastTerminationState.Terminated; terminated != nil {
			diagnostic.LastTerminationReason = terminated.Reason
			if !terminated.FinishedAt.IsZero() {
				finished := terminated.FinishedAt.UTC()
				diagnostic.LastFinishedAt = &finished
			}
		}
		diagnostics = append(diagnostics, diagnostic)
	}
	sort.Slice(diagnostics, func(i, j int) bool {
		return diagnostics[i].Name < diagnostics[j].Name
	})
	return diagnostics
}

func controllerContainerState(state corev1.ContainerState) string {
	switch {
	case state.Running != nil:
		return "running"
	case state.Waiting != nil:
		return "waiting"
	case state.Terminated != nil:
		return "terminated"
	default:
		return ""
	}
}

func collectSupportBundleLocalRWOSnapshot(ctx context.Context, cfg config.CSIPluginConfig, kubeClient kubernetes.Interface, invClient ctrlclient.Client, pvs []corev1.PersistentVolume, vaSnapshot *storagev1.VolumeAttachmentList) (map[string]VolumeHistoryRecord, map[string]VolumeRepairState, map[string]VolumeRecoveryControlState, map[string]VolumeDesiredState, map[string]LocalRWOProtectionDecision) {
	runtime := &KubeRuntime{client: kubeClient, inventoryClient: invClient, enabled: true, staleVAGrace: loadStaleVolumeAttachmentGrace(cfg)}
	driver := &Driver{
		PluginConfig: cfg,
		kubeRuntime:  runtime,
		featureGates: loadFeatureGates(cfg),
	}
	driver.stickyAttachments = NewStickyAttachmentManager(runtime, "")
	driver.volumeHistory = NewVolumeHistoryManager(runtime, "")
	driver.volumeRepairState = NewVolumeRepairStateManager(runtime, "")
	driver.volumeRecoveryControl = NewVolumeRecoveryControlManager(runtime, "")
	_ = driver.stickyAttachments.LoadFromConfigMap(ctx)
	_ = driver.volumeHistory.LoadFromConfigMap(ctx)
	_ = driver.volumeRepairState.LoadFromConfigMap(ctx)
	_ = driver.volumeRecoveryControl.LoadFromConfigMap(ctx)
	driver.maintenanceMode = NewMaintenanceModeManager(driver, "")
	if cm, err := runtime.GetConfigMap(ctx, namespaceFromServiceAccount(), hotplugStateConfigMapName); err == nil && driver.maintenanceMode != nil {
		active, alias := maintenanceModeActive(cm.Data)
		driver.maintenanceMode.setState(active, parseMaintenanceBool(cm.Data[maintenanceReadyKey]), alias)
	}

	historySnapshot := map[string]VolumeHistoryRecord{}
	if driver.volumeHistory != nil {
		historySnapshot = driver.volumeHistory.Snapshot()
		for volume, history := range historySnapshot {
			history.PendingReplacementAttach = nil
			history.PendingPublishMove = nil
			history.LastPublishMoveReceipt = ""
			historySnapshot[volume] = history
		}
	}
	repairSnapshot := map[string]VolumeRepairState{}
	if driver.volumeRepairState != nil {
		repairSnapshot = driver.volumeRepairState.Snapshot()
	}
	recoverySnapshot := map[string]VolumeRecoveryControlState{}
	if driver.volumeRecoveryControl != nil {
		recoverySnapshot = driver.volumeRecoveryControl.Snapshot()
	}
	var attached map[string]string
	var conflicts map[string]struct{}
	if driver.maintenanceMode.Active() {
		attached, conflicts = maintenanceAttachedNodesByPV(vaSnapshot.Items)
	}
	pvIndex := buildPVHandleIndex(pvs, firstNonEmpty(runtime.driverName, DefaultDriverName))
	demandSnapshot := map[string]VolumeDesiredState{}
	protectionSnapshot := map[string]LocalRWOProtectionDecision{}
	for idx := range pvs {
		pv := &pvs[idx]
		if !eligibleForLastNodePreference(pv) {
			continue
		}
		handle := pv.Spec.CSI.VolumeHandle
		var runtimeCtx *VolumeRuntimeContext
		if indexedPV, unique := pvIndex.lookup(handle); unique {
			runtimeCtx = runtime.volumeRuntimeContext(ctx, indexedPV)
			if attached != nil {
				if node, _ := driver.maintenanceMode.projectMaintenanceNode(ctx, pv, runtimeCtx, attached, conflicts, nil); node != "" {
					if runtimeCtx.PVAnnotations == nil {
						runtimeCtx.PVAnnotations = map[string]string{}
					}
					runtimeCtx.PVAnnotations[annotationLastAttachedNode] = node
				}
			}
			if desiredState, err := desiredNodeForIndexedVolume(ctx, runtime, indexedPV, runtimeCtx, vaSnapshot); err == nil {
				demandSnapshot[handle] = desiredState
			}
		}
		existingRecoveryState := recoverySnapshot[handle]
		recoveryState := resolvedRecoveryControlState(handle, runtimeCtx, existingRecoveryState)
		if recoveryState.Active() || recoveryState.Expired || recoveryState.Invalid || recoveryState.Adopted || strings.TrimSpace(recoveryState.Mode) != "" || strings.TrimSpace(recoveryState.Warning) != "" || strings.TrimSpace(recoveryState.Message) != "" {
			recoverySnapshot[handle] = recoveryState
		}
		decision, err := (&ControllerServer{driver: driver}).localRWOProtectionProjection(ctx, handle, "", runtimeCtx, false, false)
		decision.History.PendingReplacementAttach = nil
		decision.History.PendingPublishMove = nil
		decision.History.LastPublishMoveReceipt = ""
		if decision.RuntimeContext != nil {
			delete(decision.RuntimeContext.PVAnnotations, annotationPublishMoveReceipt)
			delete(decision.RuntimeContext.PVAnnotations, annotationAllowCrossNodeUntil)
			delete(decision.RuntimeContext.PVCAnnotations, annotationPublishMoveReceipt)
			delete(decision.RuntimeContext.PVCAnnotations, annotationAllowCrossNodeUntil)
		}
		if decision.History.VolumeID != "" {
			historySnapshot[handle] = decision.History
		}
		if err != nil {
			protectionSnapshot[handle] = LocalRWOProtectionDecision{
				Reason:  "evaluation_error",
				Message: err.Error(),
			}
			continue
		}
		if decision.Protected || strings.TrimSpace(decision.Reason) != "" || strings.TrimSpace(decision.PreferredNode) != "" || strings.TrimSpace(decision.ExplicitRequiredNode) != "" || strings.TrimSpace(decision.ExplicitPreferredNode) != "" || strings.TrimSpace(decision.PlacementDecision) != "" || len(decision.Warnings) > 0 {
			protectionSnapshot[handle] = decision
		}
	}
	return historySnapshot, repairSnapshot, recoverySnapshot, demandSnapshot, protectionSnapshot
}

type pvHandleIndex struct {
	pvs    map[string]*corev1.PersistentVolume
	counts map[string]int
}

func buildPVHandleIndex(pvs []corev1.PersistentVolume, driverName string) pvHandleIndex {
	driverName = firstNonEmpty(driverName, DefaultDriverName)
	index := pvHandleIndex{
		pvs:    make(map[string]*corev1.PersistentVolume, len(pvs)),
		counts: make(map[string]int, len(pvs)),
	}
	for i := range pvs {
		pv := &pvs[i]
		if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != driverName {
			continue
		}
		handle := pv.Spec.CSI.VolumeHandle
		index.counts[handle]++
		if index.counts[handle] == 1 {
			index.pvs[handle] = pv
		} else {
			delete(index.pvs, handle)
		}
	}
	return index
}

func (idx pvHandleIndex) lookup(handle string) (*corev1.PersistentVolume, bool) {
	if idx.counts[handle] != 1 {
		return nil, false
	}
	pv := idx.pvs[handle]
	return pv, pv != nil
}

func desiredNodeForIndexedVolume(ctx context.Context, r *KubeRuntime, pv *corev1.PersistentVolume, runtimeCtx *VolumeRuntimeContext, attachmentSnapshot *storagev1.VolumeAttachmentList) (VolumeDesiredState, error) {
	if r == nil || !r.enabled {
		return VolumeDesiredState{}, fmt.Errorf("kubernetes runtime is not enabled")
	}
	if pv == nil || runtimeCtx == nil {
		return VolumeDesiredState{}, fmt.Errorf("persistent volume context is required")
	}
	state := VolumeDesiredState{
		PVName:       runtimeCtx.PVName,
		PVCNamespace: runtimeCtx.PVCNamespace,
		PVCName:      runtimeCtx.PVCName,
		PVPhase:      pv.Status.Phase,
		PVDeleting:   !pv.DeletionTimestamp.IsZero(),
	}
	if state.PVDeleting {
		state.Reason = "persistent_volume_deleting"
		return state, nil
	}
	if pv.Status.Phase == corev1.VolumeReleased || pv.Status.Phase == corev1.VolumeFailed {
		state.Reason = "persistent_volume_" + strings.ToLower(string(pv.Status.Phase))
		return state, nil
	}
	if runtimeCtx.PVCNamespace == "" || runtimeCtx.PVCName == "" {
		state.Reason = "unbound_volume"
		return state, nil
	}
	pvc, err := r.client.CoreV1().PersistentVolumeClaims(runtimeCtx.PVCNamespace).Get(ctx, runtimeCtx.PVCName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			state.Reason = "persistent_volume_claim_not_found"
			return state, nil
		}
		return state, err
	}
	state.PVCDeleting = pvc.DeletionTimestamp != nil
	if state.PVCDeleting {
		state.Reason = "persistent_volume_claim_deleting"
		return state, nil
	}

	nodes := map[string]struct{}{}
	pods, err := r.client.CoreV1().Pods(runtimeCtx.PVCNamespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return state, err
	}
	for idx := range pods.Items {
		pod := &pods.Items[idx]
		if pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		referencesPVC, err := podReferencesClaim(pod, pvc.Name, pvc)
		if err != nil {
			return state, err
		}
		if !referencesPVC {
			continue
		}
		if nodeName := strings.TrimSpace(pod.Spec.NodeName); nodeName != "" {
			nodes[nodeName] = struct{}{}
		}
	}
	if len(nodes) == 1 {
		for node := range nodes {
			state.Desired = true
			state.NodeName = node
			state.Reason = volumeDemandSourceActivePod
			state.DemandSource = volumeDemandSourceActivePod
			state.ReferencedNodes = []string{node}
			return state, nil
		}
	}
	if len(nodes) > 1 {
		state.Desired = true
		state.MultipleNodes = true
		state.Reason = volumeDemandSourceMultipleActivePods
		state.DemandSource = volumeDemandSourceMultipleActivePods
		for node := range nodes {
			state.ReferencedNodes = append(state.ReferencedNodes, node)
		}
		sort.Strings(state.ReferencedNodes)
		return state, nil
	}

	vas := attachmentSnapshot
	if vas == nil {
		vas, err = r.client.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
		if err != nil {
			return state, err
		}
	}
	var attachmentNames []string
	var attachmentNodes []string
	transitionalNodes := map[string]struct{}{}
	now := time.Now().UTC()
	for idx := range vas.Items {
		va := &vas.Items[idx]
		if pv.Spec.CSI == nil || va.Spec.Attacher != pv.Spec.CSI.Driver || !matchesVolumeAttachment(runtimeCtx.PVName, va) {
			continue
		}
		if strings.TrimSpace(va.Spec.NodeName) == "" || !va.DeletionTimestamp.IsZero() {
			continue
		}
		state.AttachmentResidue = true
		attachmentNames = append(attachmentNames, strings.TrimSpace(va.Name))
		attachmentNodes = append(attachmentNodes, strings.TrimSpace(va.Spec.NodeName))
		if volumeAttachmentIsTransitional(va, now, r.staleVolumeAttachmentGrace()) {
			transitionalNodes[strings.TrimSpace(va.Spec.NodeName)] = struct{}{}
		}
	}
	if len(attachmentNames) > 0 {
		sort.Strings(attachmentNames)
		sort.Strings(attachmentNodes)
		state.AttachmentNames = attachmentNames
		state.AttachmentNodes = attachmentNodes
	}
	if len(transitionalNodes) == 1 {
		for node := range transitionalNodes {
			state.Desired = true
			state.NodeName = node
			state.Reason = volumeDemandSourceTransitionalVolumeAttachment
			state.DemandSource = volumeDemandSourceTransitionalVolumeAttachment
			state.ReferencedNodes = []string{node}
			return state, nil
		}
	}
	if len(transitionalNodes) > 1 {
		state.Desired = true
		state.MultipleNodes = true
		state.Reason = volumeDemandSourceTransitionalVolumeAttachment
		state.DemandSource = volumeDemandSourceTransitionalVolumeAttachment
		for node := range transitionalNodes {
			state.ReferencedNodes = append(state.ReferencedNodes, node)
		}
		sort.Strings(state.ReferencedNodes)
		return state, nil
	}
	if state.AttachmentResidue {
		state.Reason = volumeDemandSourceVolumeParked
		state.DemandSource = volumeDemandSourceStaleVolumeAttachment
		return state, nil
	}
	state.Reason = volumeDemandSourceVolumeParked
	state.DemandSource = volumeDemandSourceVolumeParked
	return state, nil
}

func enrichRecoveryControlSupportSnapshot(snapshot map[string]VolumeRecoveryControlState, demand map[string]VolumeDesiredState, sessions []LocalDiskSessionDiagnostic, quarantine map[string]any, hostArtifacts map[string]any) map[string]VolumeRecoveryControlState {
	if len(snapshot) == 0 {
		return snapshot
	}
	diagnosticsByVolume := map[string]LocalDiskSessionDiagnostic{}
	for _, diagnostic := range sessions {
		if volumeID := strings.TrimSpace(diagnostic.VolumeID); volumeID != "" {
			diagnosticsByVolume[volumeID] = diagnostic
		}
	}
	enriched := make(map[string]VolumeRecoveryControlState, len(snapshot))
	for volumeID, state := range snapshot {
		state.ExpectedDeviceSerial = firstNonEmpty(state.ExpectedDeviceSerial, state.ConfirmedDeviceSerial, state.AdoptedDeviceSerial)
		state.ExpectedVolumeName = firstNonEmpty(state.ExpectedVolumeName, state.ConfirmedVolumeName, state.AdoptedVolumeName)
		state.ActualGuestVisibleDevice = firstNonEmpty(state.ActualGuestVisibleDevice, state.AdoptedVolumeName)
		if session, ok := diagnosticsByVolume[volumeID]; ok {
			state.ExpectedDeviceSerial = firstNonEmpty(state.ExpectedDeviceSerial, session.ExpectedSerial)
			state.ExpectedVolumeName = firstNonEmpty(state.ExpectedVolumeName, session.ExpectedVolumeName, session.ExpectedTarget)
			state.ActualGuestVisibleDevice = firstNonEmpty(state.ActualGuestVisibleDevice, session.LastObservedDevicePath, session.LastObservedByIDPath)
			state.CurrentStageMountSource = firstNonEmpty(state.CurrentStageMountSource, session.CurrentStageMountSource)
			state.CurrentStageMountMatchesExpected = state.CurrentStageMountMatchesExpected || session.CurrentStageMountMatchesExpected
		}
		if desiredState, ok := demand[volumeID]; ok && state.QueueBlockerReason == "" && state.ManualActive() {
			state.QueueBlockerReason = state.QueueBlockReason()
			state.QueueBlockerMessage = state.QueueBlockMessage(volumeID, firstNonEmpty(desiredState.NodeName, state.AdoptedNode), "attach")
		}
		if quarantineState, ok := typedVolumeQuarantineSnapshotValue(quarantine[volumeID]); ok {
			state.VolumeQuarantineReason = firstNonEmpty(state.VolumeQuarantineReason, quarantineState.Reason)
			state.VolumeQuarantineMessage = firstNonEmpty(state.VolumeQuarantineMessage, quarantineState.Message)
		}
		for _, value := range hostArtifacts {
			hostArtifactState, ok := typedHostArtifactSnapshotValue(value)
			if !ok || strings.TrimSpace(hostArtifactState.VolumeID) != volumeID {
				continue
			}
			state.HostArtifactReason = firstNonEmpty(state.HostArtifactReason, hostArtifactState.Reason)
			state.HostArtifactMessage = firstNonEmpty(state.HostArtifactMessage, hostArtifactState.Message)
			break
		}
		switch {
		case state.Adopted:
			state.ManualState = "adopted"
		case state.AdoptionRequested():
			state.ManualState = "adopt_requested"
		case state.ManualActive():
			state.ManualState = "manual_mode"
		case state.ObserveActive():
			state.ManualState = "observe_mode"
		}
		enriched[volumeID] = state
	}
	return enriched
}

func typedVolumeQuarantineSnapshotValue(value any) (VolumeQuarantineState, bool) {
	if value == nil {
		return VolumeQuarantineState{}, false
	}
	payload, err := json.Marshal(value)
	if err != nil {
		return VolumeQuarantineState{}, false
	}
	var state VolumeQuarantineState
	if err := json.Unmarshal(payload, &state); err != nil {
		return VolumeQuarantineState{}, false
	}
	return state, true
}

func typedHostArtifactSnapshotValue(value any) (HostArtifactQuarantineState, bool) {
	if value == nil {
		return HostArtifactQuarantineState{}, false
	}
	payload, err := json.Marshal(value)
	if err != nil {
		return HostArtifactQuarantineState{}, false
	}
	var state HostArtifactQuarantineState
	if err := json.Unmarshal(payload, &state); err != nil {
		return HostArtifactQuarantineState{}, false
	}
	return state, true
}

func summarizeHotplugQueueReasons(events []corev1.Event) []HotplugQueueReasonSnapshot {
	type queueReasonKey struct {
		eventReason string
		queueReason string
	}
	grouped := map[queueReasonKey]HotplugQueueReasonSnapshot{}
	for _, event := range events {
		eventReason := strings.TrimSpace(event.Reason)
		switch eventReason {
		case eventReasonHotplugQueueStale, eventReasonHotplugQueueTimeout, eventReasonHotplugCooldown:
		default:
			continue
		}
		queueReason := supportBundleQueueReason(eventReason, event.Message)
		key := queueReasonKey{eventReason: eventReason, queueReason: queueReason}
		current := grouped[key]
		current.EventReason = eventReason
		current.QueueReason = queueReason
		current.Count++
		observedAt := supportBundleEventObservedAt(event)
		if current.LastObservedAt.Before(observedAt) {
			current.LastObservedAt = observedAt
			current.LastMessage = strings.TrimSpace(event.Message)
		}
		grouped[key] = current
	}
	snapshot := make([]HotplugQueueReasonSnapshot, 0, len(grouped))
	for _, item := range grouped {
		snapshot = append(snapshot, item)
	}
	sort.Slice(snapshot, func(i, j int) bool {
		if snapshot[i].EventReason != snapshot[j].EventReason {
			return snapshot[i].EventReason < snapshot[j].EventReason
		}
		if snapshot[i].QueueReason != snapshot[j].QueueReason {
			return snapshot[i].QueueReason < snapshot[j].QueueReason
		}
		return snapshot[i].LastObservedAt.After(snapshot[j].LastObservedAt)
	})
	return snapshot
}

func supportBundleQueueReason(eventReason, message string) string {
	trimmed := strings.TrimSpace(message)
	if trimmed == "" {
		return ""
	}
	switch eventReason {
	case eventReasonHotplugQueueStale, eventReasonHotplugCooldown:
		if idx := strings.LastIndex(trimmed, ": "); idx >= 0 && idx+2 < len(trimmed) {
			return strings.TrimSpace(trimmed[idx+2:])
		}
	}
	return ""
}

func supportBundleEventObservedAt(event corev1.Event) time.Time {
	if event.Series != nil && !event.Series.LastObservedTime.IsZero() {
		return event.Series.LastObservedTime.UTC()
	}
	if !event.EventTime.IsZero() {
		return event.EventTime.UTC()
	}
	if !event.LastTimestamp.IsZero() {
		return event.LastTimestamp.UTC()
	}
	if !event.FirstTimestamp.IsZero() {
		return event.FirstTimestamp.UTC()
	}
	return event.CreationTimestamp.UTC()
}

func storageClassImmutableFieldSnapshots(classes []storagev1.StorageClass) []StorageClassImmutableFieldSnapshot {
	snapshots := make([]StorageClassImmutableFieldSnapshot, 0, len(classes))
	for _, class := range classes {
		mode := ""
		if class.VolumeBindingMode != nil {
			mode = string(*class.VolumeBindingMode)
		}
		reclaimPolicy := ""
		if class.ReclaimPolicy != nil {
			reclaimPolicy = string(*class.ReclaimPolicy)
		}
		allowExpansion := false
		if class.AllowVolumeExpansion != nil {
			allowExpansion = *class.AllowVolumeExpansion
		}
		params := cloneStringMap(class.Parameters)
		snapshots = append(snapshots, StorageClassImmutableFieldSnapshot{
			Name:                 class.Name,
			Provisioner:          class.Provisioner,
			ReclaimPolicy:        reclaimPolicy,
			VolumeBindingMode:    mode,
			AllowVolumeExpansion: allowExpansion,
			Parameters:           params,
			ParametersHash:       storageClassParametersHash(params),
		})
	}
	sort.Slice(snapshots, func(i, j int) bool {
		return snapshots[i].Name < snapshots[j].Name
	})
	return snapshots
}

func storageClassParametersHash(params map[string]string) string {
	if len(params) == 0 {
		return ""
	}
	keys := make([]string, 0, len(params))
	for key := range params {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	canonical := make(map[string]string, len(params))
	for _, key := range keys {
		canonical[key] = params[key]
	}
	payload, err := json.Marshal(canonical)
	if err != nil {
		return ""
	}
	sum := sha1.Sum(payload)
	return hex.EncodeToString(sum[:])
}

func adaptiveRecommendationSnapshot(cfg config.CSIPluginConfig, observations map[string]any) map[string]any {
	recommendations := map[string]any{}
	trackerCfg := loadAdaptiveTimeoutConfig(cfg)
	for source, raw := range observations {
		rawJSON, err := json.Marshal(raw)
		if err != nil {
			continue
		}
		tracker := opennebula.NewAdaptiveTimeoutTracker(trackerCfg)
		if err := tracker.UnmarshalJSON(rawJSON); err != nil {
			continue
		}
		sourceRecommendations := map[string]opennebula.HotplugTimeoutRecommendation{}
		for rawKey, snapshot := range tracker.Snapshot() {
			recommendation := tracker.Recommend(snapshot.Key, adaptiveStaticFloor(cfg, snapshot.Key))
			sourceRecommendations[rawKey] = recommendation
		}
		recommendations[source] = sourceRecommendations
	}
	return recommendations
}

func adaptiveStaticFloor(cfg config.CSIPluginConfig, key opennebula.HotplugObservationKey) time.Duration {
	if key.Operation == "device_resolution" {
		timeoutSeconds, ok := cfg.GetInt(config.NodeDeviceDiscoveryTimeoutVar)
		if !ok || timeoutSeconds <= 0 {
			timeoutSeconds = 30
		}
		return time.Duration(timeoutSeconds) * time.Second
	}
	sizeBytes := adaptiveRepresentativeSizeBytes(key.SizeBucket)
	policy := loadHotplugTimeoutPolicy(cfg)
	timeout := policy.BaseTimeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	if sizeBytes > 0 && policy.Per100GiB > 0 {
		sizeGi := int64(math.Ceil(float64(sizeBytes) / float64(1024*1024*1024)))
		increments := int64(math.Ceil(float64(sizeGi) / 100.0))
		if increments < 1 {
			increments = 1
		}
		timeout += time.Duration(increments) * policy.Per100GiB
	}
	if policy.MaxTimeout > 0 && timeout > policy.MaxTimeout {
		timeout = policy.MaxTimeout
	}
	if timeout < policy.BaseTimeout {
		timeout = policy.BaseTimeout
	}
	return timeout
}

func adaptiveRepresentativeSizeBytes(bucket string) int64 {
	switch bucket {
	case "le20Gi":
		return 20 * 1024 * 1024 * 1024
	case "gt20Gi-le100Gi":
		return 100 * 1024 * 1024 * 1024
	case "gt100Gi-le500Gi":
		return 500 * 1024 * 1024 * 1024
	case "gt500Gi":
		return 1024 * 1024 * 1024 * 1024
	default:
		return 20 * 1024 * 1024 * 1024
	}
}

func supportBundleConfig(cfg config.CSIPluginConfig) map[string]any {
	return map[string]any{
		"endpoint":                                getString(cfg, config.OpenNebulaRPCEndpointVar),
		"defaultDatastores":                       getString(cfg, config.DefaultDatastoresVar),
		"datastoreSelectionPolicy":                getString(cfg, config.DatastorePolicyVar),
		"allowedDatastoreTypes":                   getString(cfg, config.AllowedDatastoreTypesVar),
		"metricsEndpoint":                         getString(cfg, config.MetricsEndpointVar),
		"vmHotplugTimeoutBaseSeconds":             getInt(cfg, config.VMHotplugTimeoutBaseVar),
		"vmHotplugTimeoutPer100GiSeconds":         getInt(cfg, config.VMHotplugTimeoutPer100GiVar),
		"vmHotplugTimeoutMaxSeconds":              getInt(cfg, config.VMHotplugTimeoutMaxVar),
		"vmHotplugCooldownSeconds":                getInt(cfg, config.VMHotplugStuckCooldownSecondsVar),
		"nodeDeviceDiscoveryTimeoutSeconds":       getInt(cfg, config.NodeDeviceDiscoveryTimeoutVar),
		"hotplugQueueEnabled":                     getBool(cfg, config.HotplugQueueEnabledVar),
		"hotplugQueueMaxWaitSeconds":              getInt(cfg, config.HotplugQueueMaxWaitSecondsVar),
		"hotplugQueueAgeBoostSeconds":             getInt(cfg, config.HotplugQueueAgeBoostSecondsVar),
		"hotplugQueueDedupeEnabled":               getBool(cfg, config.HotplugQueueDedupeEnabledVar),
		"hotplugQueuePerItemWaitSeconds":          getInt(cfg, config.HotplugQueuePerItemWaitSecondsVar),
		"hotplugQueueMaxWaitCapSeconds":           getInt(cfg, config.HotplugQueueMaxWaitCapSecondsVar),
		"hotplugQueueMaxActiveSeconds":            getInt(cfg, config.HotplugQueueMaxActiveSecondsVar),
		"hotplugQueueSnapshotDebounceSeconds":     getInt(cfg, config.HotplugQueueSnapshotDebounceSecondsVar),
		"hotplugDiagnosticsEnabled":               getBool(cfg, config.HotplugDiagnosticsEnabledVar),
		"hotplugDiagnosticsStuckAfterSeconds":     getInt(cfg, config.HotplugDiagnosticsStuckAfterSecondsVar),
		"hotplugDiagnosticsProgressWindowSeconds": getInt(cfg, config.HotplugDiagnosticsProgressWindowSecondsVar),
		"hotplugDiagnosticsRecoveryMode":          getString(cfg, config.HotplugDiagnosticsRecoveryModeVar),
		"nodeHotplugGuardEnabled":                 getBool(cfg, config.NodeHotplugGuardEnabledVar),
		"nodeHotplugGuardFailureThreshold":        getInt(cfg, config.NodeHotplugGuardFailureThresholdVar),
		"nodeHotplugGuardRequireKubernetesReady":  getBool(cfg, config.NodeHotplugGuardRequireKubernetesReadyVar),
		"nodeHotplugGuardRequireOpenNebulaReady":  getBool(cfg, config.NodeHotplugGuardRequireOpenNebulaReadyVar),
		"localRestartOptimizationEnabled":         getBool(cfg, config.LocalRestartOptimizationEnabledVar),
		"localRestartDetachGraceSeconds":          getInt(cfg, config.LocalRestartDetachGraceSecondsVar),
		"localRestartDetachGraceMaxSeconds":       getInt(cfg, config.LocalRestartDetachGraceMaxSecondsVar),
		"localRestartRequireNodeReady":            getBool(cfg, config.LocalRestartRequireNodeReadyVar),
		"maintenanceReleaseMinSeconds":            getInt(cfg, config.MaintenanceReleaseMinSecondsVar),
		"maintenanceReleaseMaxSeconds":            getInt(cfg, config.MaintenanceReleaseMaxSecondsVar),
		"metadataDriftQuarantineEnabled":          getBool(cfg, config.MetadataDriftQuarantineEnabledVar),
		"metadataDriftQuarantineFailureThreshold": getInt(cfg, config.MetadataDriftQuarantineFailureThresholdVar),
		"metadataDriftQuarantineTTLSeconds":       getInt(cfg, config.MetadataDriftQuarantineTTLSecondsVar),
		"hostArtifactQuarantineEnabled":           getBool(cfg, config.HostArtifactQuarantineEnabledVar),
		"hostArtifactQuarantineFailureThreshold":  getInt(cfg, config.HostArtifactQuarantineFailureThresholdVar),
		"hostArtifactQuarantineTTLSeconds":        getInt(cfg, config.HostArtifactQuarantineTTLSecondsVar),
		"localDeviceRecoveryEnabled":              getBool(cfg, config.LocalDeviceRecoveryEnabledVar),
		"localDeviceRecoveryMinAttempts":          getInt(cfg, config.LocalDeviceRecoveryMinAttemptsVar),
		"localDeviceRecoveryMinAgeSeconds":        getInt(cfg, config.LocalDeviceRecoveryMinAgeSecondsVar),
		"localDeviceRecoveryIntervalSeconds":      getInt(cfg, config.LocalDeviceRecoveryIntervalSecondsVar),
		"localDeviceRecoveryCooldownSeconds":      getInt(cfg, config.LocalDeviceRecoveryCooldownSecondsVar),
		"localDeviceRecoveryMaxAttemptsPerVolume": getInt(cfg, config.LocalDeviceRecoveryMaxAttemptsVar),
		"stuckAttachmentStaleVAGraceSeconds":      getInt(cfg, config.StuckAttachmentStaleVAGraceSecondsVar),
		"localRWOStaleMountActivePodRecovery":     getBool(cfg, config.LocalRWOStaleMountActivePodRecoveryVar),
		"localRWOStaleMountMaxAttempts":           getInt(cfg, config.LocalRWOStaleMountMaxAttemptsVar),
		"localRWOStaleMountBackoffSeconds":        getInt(cfg, config.LocalRWOStaleMountBackoffSecondsVar),
		"inventoryControllerEnabled":              getBool(cfg, config.InventoryControllerEnabledVar),
		"inventoryAuthorityMode":                  getString(cfg, config.InventoryDatastoreAuthorityModeVar),
		"inventoryValidationEnabled":              getBool(cfg, config.InventoryValidationEnabledVar),
		"inventoryValidationDefaultImage":         getString(cfg, config.InventoryValidationDefaultImageVar),
		"preflightLocalImmediateBindingPolicy":    getString(cfg, config.PreflightLocalImmediateBindingPolicyVar),
	}
}

func flattenStorageClassDetails(datastores []inventoryv1alpha1.OpenNebulaDatastore, classes []storagev1.StorageClass) []inventoryv1alpha1.StorageClassDetail {
	byName := make(map[string]inventoryv1alpha1.StorageClassDetail)
	for _, ds := range datastores {
		for _, detail := range ds.Status.StorageClassDetails {
			existing, ok := byName[detail.Name]
			if !ok {
				byName[detail.Name] = detail
				continue
			}
			existing.Warnings = append(existing.Warnings, detail.Warnings...)
			byName[detail.Name] = existing
		}
	}
	result := make([]inventoryv1alpha1.StorageClassDetail, 0, len(classes))
	for _, class := range classes {
		if detail, ok := byName[class.Name]; ok {
			result = append(result, detail)
		}
	}
	return result
}
