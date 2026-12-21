package controller

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"github.com/OpenNebula/one/src/oca/go/src/goca"
	gocaerrors "github.com/OpenNebula/one/src/oca/go/src/goca/errors"
	"github.com/OpenNebula/one/src/oca/go/src/goca/parameters"
	datastoreSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/datastore"
	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/shared"
	vmSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/vm"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/telemetry"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	"net/http"
	crlog "sigs.k8s.io/controller-runtime/pkg/log"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Pool callers share the result (including errors) across all nodes in a tick.
func inventoryRead[T any](ctx context.Context, read func(context.Context) (T, error)) (T, error) {
	// Reserve half the tick for subsequent reads and status writes, once per pool.
	if deadline, ok := ctx.Deadline(); ok {
		poolCtx, cancel := context.WithTimeout(ctx, time.Until(deadline)/2)
		defer cancel()
		ctx = poolCtx
	}
	return inventoryReadWithTimeout(ctx, 10*time.Second, read)
}

func inventoryPointRead[T any](ctx context.Context, read func(context.Context) (T, error)) (T, error) {
	// A point lookup gets one deadline shared by all attempts.
	ctx, cancel := context.WithTimeout(ctx, inventoryVMTimeout)
	defer cancel()
	return inventoryReadWithTimeout(ctx, inventoryVMTimeout, read)
}

func transientInventoryError(err error) bool {
	if err == nil {
		return false
	}
	var joined interface{ Unwrap() []error }
	if errors.As(err, &joined) {
		for _, cause := range joined.Unwrap() {
			if !transientInventoryError(cause) {
				return false
			}
		}
		return true
	}
	var boundary *telemetry.BoundaryError
	if errors.As(err, &boundary) {
		return boundary.Transient
	}
	var response *gocaerrors.ResponseError
	if errors.As(err, &response) {
		return response.Code == gocaerrors.OneActionError && strings.EqualFold(strings.TrimSpace(response.Msg), "provider unavailable")
	}
	var client *gocaerrors.ClientError
	if errors.As(err, &client) {
		if client.Code == gocaerrors.ClientRespHTTP && client.HttpResp != nil {
			switch client.HttpResp.StatusCode {
			case http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
				return true
			default:
				return false
			}
		}
		if client.Code != gocaerrors.ClientReqHTTP && client.Code != gocaerrors.ClientGRPCFault {
			return false
		}
	}
	return telemetry.IsTransientTransport(err) || apierrors.IsTimeout(err) || apierrors.IsServerTimeout(err) || apierrors.IsTooManyRequests(err) || apierrors.IsServiceUnavailable(err)
}

func inventoryReadWithTimeout[T any](ctx context.Context, budget time.Duration, read func(context.Context) (T, error)) (T, error) {
	var value T
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		if ctx.Err() != nil {
			return value, ctx.Err()
		}
		if attempt > 0 {
			if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < 500*time.Millisecond {
				break
			}
			select {
			case <-ctx.Done():
				return value, ctx.Err()
			case <-time.After(50 * time.Millisecond):
			}
		}
		call, cancel := context.WithTimeout(ctx, budget)
		value, err = read(call)
		if call.Err() != nil {
			err = call.Err()
		}
		cancel()
		if ctx.Err() != nil {
			return value, ctx.Err()
		}
		if !transientInventoryError(err) {
			break
		}
	}
	return value, err
}

func (s *Syncer) syncNodes(ctx context.Context) error {
	log := crlog.FromContext(ctx).WithName("inventory-nodes")
	nodes, err := s.kube.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	vas, err := s.kube.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	pvs, err := s.kube.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}

	pvByName := make(map[string]corev1.PersistentVolume, len(pvs.Items))
	for _, pv := range pvs.Items {
		pvByName[pv.Name] = pv
	}
	vasByNode := make(map[string][]storagev1.VolumeAttachment, len(nodes.Items))
	for _, va := range vas.Items {
		if va.Spec.NodeName != "" {
			vasByNode[va.Spec.NodeName] = append(vasByNode[va.Spec.NodeName], va)
		}
	}

	var syncErr error
	for _, node := range nodes.Items {
		if err := s.ensureNodeObject(ctx, node); err != nil {
			log.Error(err, "failed ensuring node inventory object", "node", node.Name)
			syncErr = errors.Join(syncErr, err)
			continue
		}
	}

	var nodeList inventoryv1alpha1.OpenNebulaNodeList
	if err := s.client.List(ctx, &nodeList); err != nil {
		return errors.Join(syncErr, err)
	}
	log.Info("reconciling node inventory", "kubernetesNodeCount", len(nodes.Items), "objectCount", len(nodeList.Items))

	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(nodeTickTimeout)
	}
	readCtx, stopReads := context.WithDeadline(ctx, deadline.Add(-nodePublishReserve))
	defer stopReads()
	systemDatastore, err := inventoryRead(readCtx, func(ctx context.Context) (func(int) (datastoreSchema.Datastore, error), error) {
		return opennebula.ReadSystemDatastoreResolver(ctx, s.ctrl)
	})
	if err != nil {
		return errors.Join(syncErr, providerError("one.datastorepool.info", "rpc", err))
	}
	hotplugStates, err := s.loadHotplugStateMap(ctx)
	if err != nil {
		return errors.Join(syncErr, fmt.Errorf("failed to load hotplug cooldown state: %w", err))
	}
	hotplugObservations, err := s.loadHotplugObservationMap(ctx)
	if err != nil {
		return errors.Join(syncErr, fmt.Errorf("failed to load hotplug diagnostics observations: %w", err))
	}

	nodeByName := make(map[string]corev1.Node, len(nodes.Items))
	for _, node := range nodes.Items {
		nodeByName[node.Name] = node
	}

	vmResolver := &vmPoolResolver{ctrl: s.ctrl}
	if err := vmResolver.load(readCtx); err != nil {
		return errors.Join(syncErr, err)
	}
	observations := s.readNodeVMs(readCtx, nodeList.Items, nodeByName, vmResolver)
	stopReads()
	var integrityErr error
	retired := make(map[string]opennebula.HotplugObservation)
	var pvRefs map[string]map[string]struct{}
	pendingObservations := make(map[string]opennebula.HotplugObservation)
	for i, item := range nodeList.Items {
		if err := ctx.Err(); err != nil {
			return errors.Join(syncErr, err)
		}
		result := observations[i]
		if result.readErr != nil {
			syncErr = errors.Join(syncErr, fmt.Errorf("node %s: %w", item.Name, result.readErr))
			continue
		}
		var datastore *datastoreSchema.Datastore
		if result.vm != nil && len(result.vm.HistoryRecords) > 0 {
			ds, err := systemDatastore(result.vm.HistoryRecords[0].DSID)
			if err != nil {
				result.integrityErr = providerError("one.datastorepool.info", "decode", err)
			} else {
				datastore = &ds
			}
		}
		if result.integrityErr != nil {
			integrityErr = errors.Join(integrityErr, fmt.Errorf("node %s: %w", item.Name, result.integrityErr))
		}
		base, err := s.currentNodeInventory(ctx, &item)
		if err != nil {
			syncErr = errors.Join(syncErr, err)
			continue
		}
		status := base.DeepCopy()
		node, ok := nodeByName[item.Name]
		if !ok {
			// A replacement may have appeared while VM reads were pending.
			if _, err := s.kube.CoreV1().Nodes().Get(ctx, item.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				if err == nil {
					err = fmt.Errorf("%w: node %s reappeared", errInventoryChanged, item.Name)
				}
				syncErr = errors.Join(syncErr, err)
				continue
			}
			if pvRefs == nil {
				pvRefs = indexPVNodeReferences(pvs.Items)
			}
			retirement := missingNodeCondition(ctx, vmResolver, item, pvRefs[item.Name], vasByNode[item.Name])
			status.Status = inventoryv1alpha1.OpenNebulaNodeStatus{
				ObservedGeneration: item.Generation,
				Phase:              inventoryv1alpha1.NodePhaseNotFound,
				DisplayState:       "NodeMissing",
				Conditions: []metav1.Condition{
					newCondition("KubernetesNodeFound", metav1.ConditionFalse, "NodeMissing", "Kubernetes node was not found"),
					retirement,
				},
			}
			if previous, exists := hotplugObservations[item.Name]; exists && previous.Node == item.Name && retirement.Status == metav1.ConditionTrue {
				retired[item.Name] = previous
			}
			carryConditionTransitions(item.Status.Conditions, status.Status.Conditions)
			if apiequality.Semantic.DeepEqual(item.Status, status.Status) {
				continue
			}
			if err := s.patchNodeObservation(ctx, status, base); err != nil {
				delete(retired, item.Name)
				log.Error(err, "failed to patch missing node status", "node", item.Name)
				syncErr = errors.Join(syncErr, err)
				continue
			}
			continue
		}
		nextStatus, observation := s.buildNodeStatusFromObservation(item, node, vasByNode[node.Name], pvByName, datastore, hotplugStates, hotplugObservations, result)
		systemDSID := nextStatus.OpenNebula.SystemDatastoreID
		topologyNode, err := s.syncNodeTopologyLabel(ctx, node, systemDSID)
		if err != nil {
			log.Error(err, "failed to sync node topology label", "node", node.Name)
			syncErr = errors.Join(syncErr, err)
			continue
		}
		labels := topologyNode.Labels
		terminating := !topologyNode.DeletionTimestamp.IsZero()
		conflictKey := inventoryv1alpha1.NodeSystemDatastoreConflictLabel
		for _, key := range []string{topologySystemDSLabel, conflictKey} {
			if value, present := labels[key]; present {
				nextStatus.Kubernetes.Labels[key] = value
			} else {
				delete(nextStatus.Kubernetes.Labels, key)
			}
		}
		label := labels[topologySystemDSLabel]
		_, conflict := labels[conflictKey]
		if _, valid := opennebula.ParseSystemDatastoreTopologyID(label); !terminating && !conflict && valid {
			nextStatus.Storage.TopologySystemDatastore = label
		}
		condition := newCondition("TopologyResolved", boolCondition(nextStatus.Storage.TopologySystemDatastore != ""),
			"TopologyEvaluated", "Topology label evaluated")
		if terminating {
			condition.Reason = "NodeTerminating"
			condition.Message = "Kubernetes Node is terminating"
		} else if conflict && systemDSID != nil && label != strconv.Itoa(*systemDSID) {
			condition.Reason = "ProviderTopologyConflict"
			condition.Message = "Node label conflicts with verified OpenNebula system datastore"
		} else if conflict {
			condition.Reason = "TopologyConflictRetained"
			condition.Message = "Node topology conflict label remains present"
		}
		nextStatus.Conditions = append(nextStatus.Conditions, condition)
		carryConditionTransitions(item.Status.Conditions, nextStatus.Conditions)
		changed := nodeStatusChanged(item.Status, nextStatus)
		if observation != nil && (changed || observationDue(hotplugObservations[node.Name], *observation)) {
			pendingObservations[node.Name] = *observation
		}
		status.Status = nextStatus
		if !changed {
			continue
		}
		if err := s.patchNodeObservation(ctx, status, base); err != nil {
			if apierrors.IsConflict(err) || apierrors.IsNotFound(err) || errors.Is(err, errInventoryChanged) {
				delete(pendingObservations, node.Name)
			}
			log.Error(err, "failed to patch node status", "node", item.Name)
			syncErr = errors.Join(syncErr, err)
			continue
		}
	}

	if len(pendingObservations)+len(retired) > 0 {
		if err := s.publishNodeDiagnostics(ctx, nodeList.Items, nodeByName, pendingObservations, retired); err != nil {
			log.Error(err, "failed to persist hotplug diagnostics observations")
			syncErr = errors.Join(syncErr, err)
		}
	}

	if integrityErr != nil {
		s.reportNodeFailure(ctx, integrityErr)
	}
	return syncErr
}

// Include retained PVs and historical placement hints. A negative selector
// excludes a node and is not evidence that the volume needs that node.
func indexPVNodeReferences(pvs []corev1.PersistentVolume) map[string]map[string]struct{} {
	refs := make(map[string]map[string]struct{})
	add := func(node, pv string) {
		node = strings.TrimSpace(node)
		if node == "" {
			return
		}
		if refs[node] == nil {
			refs[node] = make(map[string]struct{})
		}
		refs[node][pv] = struct{}{}
	}
	addSelector := func(pv, key string, requirements []corev1.NodeSelectorRequirement) {
		for _, req := range requirements {
			if req.Key == key && req.Operator == corev1.NodeSelectorOpIn {
				for _, value := range req.Values {
					add(value, pv)
				}
			}
		}
	}
	for i := range pvs {
		pv := &pvs[i]
		if affinity := pv.Spec.NodeAffinity; affinity != nil && affinity.Required != nil {
			for _, term := range affinity.Required.NodeSelectorTerms {
				addSelector(pv.Name, corev1.LabelHostname, term.MatchExpressions)
				addSelector(pv.Name, "metadata.name", term.MatchFields)
			}
		}
		for _, key := range []string{
			"volume.kubernetes.io/selected-node", "csi.opennebula.io/last-attached-node",
			"storage-provider.opennebula.sparkaiur.io/last-attached-node",
			"storage-provider.opennebula.sparkaiur.io/preferred-last-node",
			"storage-provider.opennebula.sparkaiur.io/preferred-node",
			"storage-provider.opennebula.sparkaiur.io/required-node",
		} {
			add(pv.Annotations[key], pv.Name)
		}
		if csi := pv.Spec.CSI; csi != nil {
			for _, key := range []string{"node", "nodeName", "nodeID", "nodeId", "node-name", "node-id", "hostname", "selectedNode", "lastAttachedNode", corev1.LabelHostname} {
				add(csi.VolumeAttributes[key], pv.Name)
			}
		}
	}
	return refs
}

func missingNodeCondition(ctx context.Context, resolver *vmPoolResolver, item inventoryv1alpha1.OpenNebulaNode, pvs map[string]struct{}, vas []storagev1.VolumeAttachment) metav1.Condition {
	const condition = "StaleNodeMissing"
	if len(pvs) > 0 || len(vas) > 0 {
		if pvs == nil {
			pvs = make(map[string]struct{})
		}
		attachments := make(map[string]struct{}, len(vas))
		for _, va := range vas {
			attachments[va.Name] = struct{}{}
			if name := va.Spec.Source.PersistentVolumeName; name != nil && *name != "" {
				pvs[*name] = struct{}{}
			}
		}
		var blockers []string
		if len(pvs) > 0 {
			blockers = append(blockers, "PVs "+strings.Join(sortedKeys(pvs), ", "))
		}
		if len(attachments) > 0 {
			blockers = append(blockers, "VolumeAttachments "+strings.Join(sortedKeys(attachments), ", "))
		}
		return newCondition(condition, metav1.ConditionFalse, "ReferencingPVsPresent",
			"Keep this OpenNebulaNode. References remain in "+strings.Join(blockers, " and "))
	}
	vmName := strings.TrimSpace(item.Spec.OpenNebulaVMName)
	if vmName == "" {
		vmName = item.Name
	}
	id, _, err := resolver.resolve(ctx, vmName)
	var missing *opennebula.VMNotFoundError
	switch {
	case err == nil:
		return newCondition(condition, metav1.ConditionFalse, "VMStillPresent",
			fmt.Sprintf("Keep this OpenNebulaNode. OpenNebula VM %s (ID %d) still exists", vmName, id))
	case !errors.As(err, &missing) || resolver.incompleteNames:
		return newCondition(condition, metav1.ConditionUnknown, "VMLookupFailed",
			"Keep this OpenNebulaNode. Could not verify absence of VM "+vmName)
	default:
		return newCondition(condition, metav1.ConditionTrue, "NoReferencingPVs",
			"No matching VM, referencing PVs or VolumeAttachments found. This OpenNebulaNode is a candidate for removal")
	}
}

func (s *Syncer) ensureNodeObject(ctx context.Context, node corev1.Node) error {
	current := &inventoryv1alpha1.OpenNebulaNode{}
	err := s.client.Get(ctx, types.NamespacedName{Name: node.Name}, current)
	if err == nil {
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return err
	}
	obj := &inventoryv1alpha1.OpenNebulaNode{
		TypeMeta: metav1.TypeMeta{
			APIVersion: inventoryv1alpha1.SchemeGroupVersion.String(),
			Kind:       "OpenNebulaNode",
		},
		ObjectMeta: metav1.ObjectMeta{Name: node.Name},
		Spec: inventoryv1alpha1.OpenNebulaNodeSpec{
			OpenNebulaVMName: node.Name,
			Enabled:          true,
		},
	}
	return s.client.Create(ctx, obj)
}

type vmPoolRow struct {
	IDs   []string `xml:"ID"`
	Names []string `xml:"NAME"`
}

type vmPoolResolver struct {
	ctrl            *goca.Controller
	loaded          bool
	err             error
	byExactName     map[string][]int
	byLowerName     map[string][]int
	invalidNames    map[string]error
	incompleteNames bool
	idCounts        map[int]int
}

func (r *vmPoolResolver) load(ctx context.Context) error {
	if r.loaded {
		return r.err
	}
	r.loaded = true
	if r.ctrl == nil {
		r.err = errors.New("opennebula controller is nil")
		return r.err
	}
	type vmPool struct {
		XMLName xml.Name    `xml:"VM_POOL"`
		VMs     []vmPoolRow `xml:"VM"`
	}
	stage := "rpc"
	pool, err := inventoryRead(ctx, func(ctx context.Context) (vmPool, error) {
		var result vmPool
		response, err := r.ctrl.Client.VMPoolInfo(ctx, parameters.PoolWhoAll, -1, -1, -1, "")
		opennebula.CloseClientErrorResponse(err)
		if err == nil && ctx.Err() == nil {
			stage = "decode"
			if response == nil {
				return result, errors.New("empty VM pool response")
			}
			err = xml.Unmarshal([]byte(response.Body()), &result)
		}
		return result, err
	})
	if err != nil {
		r.err = providerError("one.vmpool.info", stage, err)
		return r.err
	}
	r.byExactName = make(map[string][]int, len(pool.VMs))
	r.byLowerName = make(map[string][]int, len(pool.VMs))
	r.invalidNames = make(map[string]error)
	r.idCounts = make(map[int]int, len(pool.VMs))
	for _, row := range pool.VMs {
		for _, rawID := range row.IDs {
			if id, convErr := strconv.Atoi(strings.TrimSpace(rawID)); convErr == nil && id >= 0 {
				r.idCounts[id]++
			}
		}
		var rowErr error
		var id int
		if len(row.IDs) != 1 {
			rowErr = fmt.Errorf("%w: invalid multiplicity of VM ID", opennebula.ErrConflictingAttachmentEvidence)
		} else {
			parsed, convErr := strconv.Atoi(strings.TrimSpace(row.IDs[0]))
			if convErr != nil || parsed < 0 {
				rowErr = fmt.Errorf("%w: invalid VM ID", opennebula.ErrConflictingAttachmentEvidence)
			} else {
				id = parsed
			}
		}
		if rowErr == nil && (len(row.Names) != 1 || strings.TrimSpace(row.Names[0]) == "") {
			rowErr = fmt.Errorf("%w: invalid VM NAME", opennebula.ErrConflictingAttachmentEvidence)
		}
		if rowErr != nil {
			// An unnamed VM cannot be ruled out for a missing node.
			if len(row.Names) != 1 || strings.TrimSpace(row.Names[0]) == "" {
				r.incompleteNames = true
			}
			for _, name := range row.Names {
				key := strings.ToLower(name)
				if _, exists := r.invalidNames[key]; !exists {
					r.invalidNames[key] = rowErr
				}
			}
			continue
		}
		name := row.Names[0]
		r.byExactName[name] = append(r.byExactName[name], id)
		lower := strings.ToLower(name)
		r.byLowerName[lower] = append(r.byLowerName[lower], id)
	}
	return nil
}

func (r *vmPoolResolver) resolve(ctx context.Context, vmName string) (int, string, error) {
	if err := r.load(ctx); err != nil {
		return -1, opennebula.VMResolutionNotFound, err
	}
	if rowErr, bad := r.invalidNames[strings.ToLower(vmName)]; bad {
		return -1, opennebula.VMResolutionNotFound, rowErr
	}
	path := opennebula.VMResolutionByName
	matches := r.byExactName[vmName]
	if len(matches) == 0 {
		path = opennebula.VMResolutionPoolExactMatch
		matches = r.byLowerName[strings.ToLower(vmName)]
	}
	switch len(matches) {
	case 0:
		return -1, opennebula.VMResolutionNotFound, &opennebula.VMNotFoundError{Name: vmName}
	case 1:
		id := matches[0]
		if r.idCounts[id] > 1 {
			return -1, opennebula.VMResolutionNotFound, fmt.Errorf("%w: VM %d occurs under more than one identity", opennebula.ErrConflictingAttachmentEvidence, id)
		}
		return id, path, nil
	default:
		return -1, opennebula.VMResolutionDuplicateMatch, &opennebula.VMDuplicateNameError{Name: vmName, Match: append([]int(nil), matches...)}
	}
}

func (s *Syncer) buildNodeStatusFromObservation(item inventoryv1alpha1.OpenNebulaNode, node corev1.Node, vas []storagev1.VolumeAttachment, pvByName map[string]corev1.PersistentVolume, datastore *datastoreSchema.Datastore, hotplugStates map[string]opennebula.HotplugCooldownState, hotplugObservations map[string]opennebula.HotplugObservation, result inventoryVMResult) (inventoryv1alpha1.OpenNebulaNodeStatus, *opennebula.HotplugObservation) {
	status := inventoryv1alpha1.OpenNebulaNodeStatus{
		ObservedGeneration: item.Generation,
		Kubernetes: inventoryv1alpha1.OpenNebulaNodeKubernetesStatus{
			Name:       node.Name,
			UID:        string(node.UID),
			ProviderID: node.Spec.ProviderID,
			Labels:     filteredNodeLabels(node.Labels),
			Taints:     append([]corev1.Taint(nil), node.Spec.Taints...),
			Addresses:  append([]corev1.NodeAddress(nil), node.Status.Addresses...),
			Conditions: convertNodeConditions(node.Status.Conditions),
		},
	}

	if result.resolutionErr != nil {
		status.Phase = inventoryv1alpha1.NodePhaseNotFound
		status.DisplayState = "VMNotFound"
		status.Conditions = []metav1.Condition{
			newCondition("KubernetesNodeFound", metav1.ConditionTrue, "NodeFound", "Kubernetes node was found"),
			newCondition("OpenNebulaVMFound", metav1.ConditionFalse, "VMNotFound", "OpenNebula VM was not found"),
		}
		return status, nil
	}
	vmInfo := result.vm
	if vmInfo == nil {
		status.Phase = inventoryv1alpha1.NodePhaseDegraded
		status.DisplayState = "VMNotReady"
		reason, message := "VMLookupFailed", "OpenNebula VM lookup failed"
		var duplicate *opennebula.VMDuplicateNameError
		if errors.As(result.integrityErr, &duplicate) {
			reason, message = "VMDuplicateMatch", "Multiple OpenNebula VMs matched the node name"
		}
		status.Conditions = []metav1.Condition{
			newCondition("KubernetesNodeFound", metav1.ConditionTrue, "NodeFound", "Kubernetes node was found"),
			newCondition("OpenNebulaVMFound", metav1.ConditionFalse, reason, message),
		}
		return status, nil
	}
	vmState, vmLCM, _ := vmInfo.State()
	var systemHistory vmSchema.HistoryRecord
	if len(vmInfo.HistoryRecords) == 1 {
		systemHistory = vmInfo.HistoryRecords[0]
	}
	scsi := opennebula.InspectVMVirtioSCSI(vmInfo)
	status.OpenNebula = inventoryv1alpha1.OpenNebulaNodeOpenNebulaStatus{
		VMID:             vmInfo.ID,
		VMName:           vmInfo.Name,
		State:            vmState.String(),
		LCMState:         vmLCM.String(),
		HostID:           systemHistory.HID,
		HostName:         systemHistory.Hostname,
		Machine:          scsi.Machine,
		SDDiskBus:        scsi.SDDiskBus,
		VirtioSCSIQueues: scsi.VirtioSCSIQueues,
	}
	if scsi.Observed {
		status.OpenNebula.VirtioSCSIReady = ptr.To(scsi.HasVirtioSCSIController)
	}
	status.Hotplug.Ready = vmLCM == vmSchema.Running
	status.Hotplug.InCooldown = false
	diagnosis, observation := opennebula.ClassifyHotplugObservation(
		opennebula.BuildHotplugObservation(node.Name, vmInfo, s.hotplugDiagnosisConfig.Now),
		hotplugObservationPtr(hotplugObservations, node.Name),
		s.hotplugDiagnosisConfig,
	)
	status.Hotplug.Diagnosis = convertHotplugDiagnosisStatus(diagnosis)
	if datastore != nil {
		status.OpenNebula.SystemDatastoreID = ptr.To(datastore.ID)
		status.OpenNebula.SystemDatastoreName = datastore.Name
		status.SystemDatastoreDisplay = fmt.Sprintf("%d:%s", datastore.ID, datastore.Name)
	}
	if state, ok := hotplugStates[node.Name]; ok {
		status.Hotplug.InCooldown = state.PauseUntilReady || state.FailureCount == 0
		if !state.ExpiresAt.IsZero() {
			expires := metav1.NewTime(state.ExpiresAt)
			status.Hotplug.CooldownExpiresAt = &expires
		}
		status.Hotplug.LastCooldownOperation = state.Operation
		status.Hotplug.LastCooldownVolume = state.Volume
		attached := state.LastObservedAttached
		ready := state.LastObservedReady
		status.Hotplug.LastObservedAttached = &attached
		status.Hotplug.LastObservedReady = &ready
		status.Hotplug.FailureCount = state.FailureCount
		status.Hotplug.Reason = state.Reason
		status.Hotplug.PauseUntilReady = state.PauseUntilReady
		kubernetesReady := state.KubernetesReady
		openNebulaReady := state.OpenNebulaReady
		unschedulable := state.Unschedulable
		status.Hotplug.KubernetesReady = &kubernetesReady
		status.Hotplug.OpenNebulaReady = &openNebulaReady
		status.Hotplug.Unschedulable = &unschedulable
	}

	for _, va := range vas {
		if va.Spec.NodeName != node.Name || va.Spec.Attacher != validationCSIProvisioner ||
			va.DeletionTimestamp != nil || va.Spec.Source.PersistentVolumeName == nil {
			continue
		}
		pv, ok := pvByName[*va.Spec.Source.PersistentVolumeName]
		if !ok || pv.Spec.CSI == nil || pv.Spec.CSI.Driver != validationCSIProvisioner ||
			strings.TrimSpace(pv.Spec.CSI.VolumeHandle) == "" {
			continue
		}
		recordNodeVolumeAttachmentStatus(&status, va, pvByName, vmInfo)
	}
	sort.Strings(status.Storage.AttachedVolumeIDs)
	status.AttachedVolumeHandlesDisplay = attachedVolumeHandlesDisplay(status.Storage.AttachedVolumeIDs)

	phase := inventoryv1alpha1.NodePhaseReady
	if !item.Spec.Enabled {
		phase = inventoryv1alpha1.NodePhaseDisabled
	} else if result.integrityErr != nil || !status.Hotplug.Ready {
		phase = inventoryv1alpha1.NodePhaseDegraded
	} else if status.Hotplug.Diagnosis.Classification == opennebula.HotplugClassificationStuck {
		phase = inventoryv1alpha1.NodePhaseDegraded
	}
	status.Phase = phase
	status.DisplayState = nodeDisplayState(item.Spec.Enabled, status.Hotplug.InCooldown, status.Hotplug.Ready)
	switch status.Hotplug.Diagnosis.Classification {
	case opennebula.HotplugClassificationStuck:
		status.DisplayState = "HotplugStuck"
	case opennebula.HotplugClassificationProgressing:
		status.DisplayState = "HotplugProgressing"
	}
	if result.integrityErr != nil {
		status.DisplayState = "DatastoreUnverified"
	}
	scsiCond := newCondition("VirtioSCSIReady", metav1.ConditionUnknown, "VMTemplateMissing", "OpenNebula VM template was unavailable for SCSI bus inspection")
	if scsi.Observed {
		switch {
		case scsi.HasVirtioSCSIController:
			msg := fmt.Sprintf("VM machine=%q exposes virtio-scsi controller (SD_DISK_BUS=%q, VIRTIO_SCSI_QUEUES=%q)", scsi.Machine, scsi.SDDiskBus, scsi.VirtioSCSIQueues)
			if _, qErr := opennebula.ValidateVirtioSCSIQueues(scsi.VirtioSCSIQueues); qErr != nil {
				msg += fmt.Sprintf(" [warning: %v]", qErr)
			}
			scsiCond = newCondition("VirtioSCSIReady", metav1.ConditionTrue, "VirtioSCSIConfigured", msg)
		case scsi.IsQ35Risk():
			extra := ""
			if scsi.HasRawVirtioSCSIController {
				extra += "; RAW virtio-scsi controller alone does not switch OpenNebula sd* attachments away from SATA"
			}
			if scsi.LegacyContextHDA {
				extra += "; CONTEXT/TARGET=\"hda\" indicates legacy i440fx config until cold reboot"
			}
			var msg string
			if scsi.ImplicitQ35 {
				msg = fmt.Sprintf("VM omits OS/MACHINE (arch=%q; cold-boots as q35 on OpenNebula 7.4.2) with SD_DISK_BUS=%q%s; sd* disks fall back to 6-port SATA/AHCI; set OS=[SD_DISK_BUS=\"scsi\"] and FEATURES=[VIRTIO_SCSI_QUEUES=\"auto\"]", scsi.Arch, scsi.SDDiskBus, extra)
			} else {
				msg = fmt.Sprintf("q35 VM has SD_DISK_BUS=%q without virtio-scsi controller%s; sd* disks fall back to 6-port SATA/AHCI; set OS=[SD_DISK_BUS=\"scsi\"] and FEATURES=[VIRTIO_SCSI_QUEUES=\"auto\"]", scsi.SDDiskBus, extra)
			}
			scsiCond = newCondition("VirtioSCSIReady", metav1.ConditionFalse, "Q35SATAFallbackRisk", msg)
		default:
			msg := fmt.Sprintf("VM machine=%q has SD_DISK_BUS=%q without virtio-scsi controller", scsi.Machine, scsi.SDDiskBus)
			if scsi.HasRawVirtioSCSIController {
				msg += " (RAW virtio-scsi controller alone does not enable OS/SD_DISK_BUS=\"scsi\")"
			}
			scsiCond = newCondition("VirtioSCSIReady", metav1.ConditionFalse, "SDDiskBusNotSCSI", msg)
		}
	}
	status.Conditions = []metav1.Condition{
		newCondition("KubernetesNodeFound", metav1.ConditionTrue, "NodeFound", "Kubernetes node was found"),
		newCondition("OpenNebulaVMFound", metav1.ConditionTrue, "VMFound", "OpenNebula VM was found"),
		newCondition("VMReady", boolCondition(status.Hotplug.Ready), "VMReadinessEvaluated", "OpenNebula VM readiness evaluated"),
		newCondition("HotplugCooldown", boolCondition(status.Hotplug.InCooldown), boolReason(status.Hotplug.InCooldown, "CooldownActive", "CooldownClear"), "Controller hotplug cooldown state evaluated"),
		newCondition("HotplugProgressing", boolCondition(status.Hotplug.Diagnosis.Classification == opennebula.HotplugClassificationProgressing), boolReason(status.Hotplug.Diagnosis.Classification == opennebula.HotplugClassificationProgressing, "HotplugProgressing", "HotplugNotProgressing"), status.Hotplug.Diagnosis.Message),
		newCondition("HotplugStuck", boolCondition(status.Hotplug.Diagnosis.Classification == opennebula.HotplugClassificationStuck), boolReason(status.Hotplug.Diagnosis.Classification == opennebula.HotplugClassificationStuck, "HotplugStuck", "HotplugNotStuck"), status.Hotplug.Diagnosis.Message),
		newCondition("HotplugPressureAcceptable", boolCondition(status.ActiveHotplugPressure < 8), boolReason(status.ActiveHotplugPressure < 8, "HotplugPressureNormal", "HotplugPressureHigh"), fmt.Sprintf("Node has %d active CSI attachment(s)", status.ActiveHotplugPressure)),
		scsiCond,
	}
	return status, &observation
}

func recordNodeVolumeAttachmentStatus(status *inventoryv1alpha1.OpenNebulaNodeStatus, va storagev1.VolumeAttachment, pvByName map[string]corev1.PersistentVolume, vmInfo *vmSchema.VM) {
	if status == nil {
		return
	}
	status.ActiveHotplugPressure++
	if !va.Status.Attached || va.Spec.Source.PersistentVolumeName == nil {
		return
	}
	pv, ok := pvByName[*va.Spec.Source.PersistentVolumeName]
	if !ok || pv.Spec.CSI == nil {
		return
	}
	status.Storage.AttachedVolumeCount++
	status.Storage.AttachedVolumeIDs = append(status.Storage.AttachedVolumeIDs, pv.Spec.CSI.VolumeHandle)
	summary := inventoryv1alpha1.AttachedDiskSummary{
		VolumeHandle:     pv.Spec.CSI.VolumeHandle,
		PersistentDiskID: persistentDiskIDFromVM(vmInfo, pv.Spec.CSI.VolumeHandle),
	}
	if pv.Spec.ClaimRef != nil {
		summary.ClaimNamespace = pv.Spec.ClaimRef.Namespace
		summary.ClaimName = pv.Spec.ClaimRef.Name
	}
	status.Storage.AttachedPersistentDisks = append(status.Storage.AttachedPersistentDisks, summary)
}

func (s *Syncer) syncNodeTopologyLabel(ctx context.Context, node corev1.Node, systemDSID *int) (*corev1.Node, error) {
	conflictKey := inventoryv1alpha1.NodeSystemDatastoreConflictLabel
	current, err := s.kube.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
	if err != nil {
		return &node, err
	}
	if node.UID == "" || current.UID != node.UID || current.ResourceVersion == "" {
		return &node, fmt.Errorf("node %s identity changed during topology observation", node.Name)
	}
	if !current.DeletionTimestamp.IsZero() {
		return current, nil
	}
	label := current.Labels[topologySystemDSLabel]
	owner := current.Annotations[nodeTopologyOwnerAnnotation]
	owned := (owner != "" && owner == label) || (owner == "" && rc4ManagedTopologyLabel(*current))
	labelPatch := map[string]any{}
	annotationPatch := map[string]any{}
	conflictValue, conflictPresent := current.Labels[conflictKey]
	conflict := conflictPresent
	if systemDSID != nil && (label == "" || owned) {
		desired := strconv.Itoa(*systemDSID)
		if label != desired {
			labelPatch[topologySystemDSLabel] = desired
		}
		if owner != desired {
			annotationPatch[nodeTopologyOwnerAnnotation] = desired
		}
		conflict = false
	} else {
		if owner != "" {
			annotationPatch[nodeTopologyOwnerAnnotation] = nil
		}
		switch {
		case owned:
			labelPatch[topologySystemDSLabel] = nil
			conflict = false
		case systemDSID != nil:
			conflict = label != strconv.Itoa(*systemDSID)
		case label == "":
			conflict = false
		}
	}
	if conflict && systemDSID != nil && conflictValue != "true" {
		labelPatch[conflictKey] = "true"
	} else if !conflict && conflictPresent {
		labelPatch[conflictKey] = nil
	}
	if len(labelPatch) == 0 && len(annotationPatch) == 0 {
		return current, nil
	}
	payload, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"uid": current.UID, "resourceVersion": current.ResourceVersion,
			"labels": labelPatch, "annotations": annotationPatch,
		},
	})
	if err != nil {
		return current, err
	}
	updated, err := s.kube.CoreV1().Nodes().Patch(ctx, node.Name, types.MergePatchType, payload, metav1.PatchOptions{FieldManager: "opennebula-csi"})
	if err != nil {
		return current, err
	}
	return updated, nil
}

func rc4ManagedTopologyLabel(node corev1.Node) bool {
	value := node.Labels[topologySystemDSLabel]
	if id, err := strconv.Atoi(value); err != nil || id <= 0 || strconv.Itoa(id) != value {
		return false
	}
	owned := false
	for _, field := range node.ManagedFields {
		if field.FieldsType != "FieldsV1" || field.FieldsV1 == nil {
			continue
		}
		raw, err := json.Marshal(field.FieldsV1)
		var fields map[string]map[string]map[string]json.RawMessage
		if err != nil || json.Unmarshal(raw, &fields) != nil {
			return false
		}
		if _, ok := fields["f:metadata"]["f:labels"]["f:"+topologySystemDSLabel]; !ok {
			continue
		}
		if owned || field.Manager != "opennebula-csi" || field.Operation != metav1.ManagedFieldsOperationUpdate ||
			field.APIVersion != "v1" || field.Subresource != "" {
			return false
		}
		owned = true
	}
	return owned
}

func nodeDisplayState(enabled, inCooldown, ready bool) string {
	switch {
	case !enabled:
		return "Disabled"
	case inCooldown:
		return "HotplugCooldown"
	case !ready:
		return "VMNotReady"
	default:
		return "Ready"
	}
}

func attachedVolumeHandlesDisplay(handles []string) string {
	if len(handles) == 0 {
		return "-"
	}
	if len(handles) <= 3 {
		return strings.Join(handles, ",")
	}
	return fmt.Sprintf("%s (+%d more)", strings.Join(handles[:3], ","), len(handles)-3)
}

func filteredNodeLabels(labels map[string]string) map[string]string {
	filtered := make(map[string]string)
	for key, value := range labels {
		switch {
		case strings.HasPrefix(key, "kubernetes.io/"),
			strings.HasPrefix(key, "node.kubernetes.io/"),
			strings.HasPrefix(key, "topology.kubernetes.io/"),
			strings.HasPrefix(key, "topology.opennebula.sparkaiur.io/"):
			filtered[key] = value
		}
	}
	return filtered
}

func convertNodeConditions(conditions []corev1.NodeCondition) []inventoryv1alpha1.NodeConditionSummary {
	converted := make([]inventoryv1alpha1.NodeConditionSummary, 0, len(conditions))
	for _, condition := range conditions {
		converted = append(converted, inventoryv1alpha1.NodeConditionSummary{
			Type:               string(condition.Type),
			Status:             string(condition.Status),
			Reason:             condition.Reason,
			Message:            condition.Message,
			LastTransitionTime: condition.LastTransitionTime,
		})
	}
	return converted
}

func persistentDiskIDFromVM(vmInfo *vmSchema.VM, volumeHandle string) int {
	if vmInfo == nil {
		return 0
	}
	target := strings.TrimSpace(volumeHandle)
	if target == "" {
		return 0
	}
	for _, disk := range vmInfo.Template.GetDisks() {
		imageName, err := disk.Get("IMAGE")
		if err != nil || strings.TrimSpace(imageName) != target {
			continue
		}
		imageID, err := disk.GetI(shared.ImageID)
		if err != nil {
			continue
		}
		return imageID
	}
	return 0
}

func (s *Syncer) loadHotplugStateMap(ctx context.Context) (map[string]opennebula.HotplugCooldownState, error) {
	cm, err := s.kube.CoreV1().ConfigMaps(s.namespace).Get(ctx, hotplugStateConfigMapName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return map[string]opennebula.HotplugCooldownState{}, nil
		}
		return nil, err
	}
	result := make(map[string]opennebula.HotplugCooldownState, len(cm.Data))
	for node, raw := range cm.Data {
		if node == "maintainenceMode" || node == "maintenanceMode" || node == "maintainenceReady" || node == "maintenanceReady" {
			continue
		}
		var state opennebula.HotplugCooldownState
		if err := json.Unmarshal([]byte(raw), &state); err != nil {
			continue
		}
		if !state.PauseUntilReady && !state.ExpiresAt.IsZero() && time.Now().After(state.ExpiresAt) {
			continue
		}
		result[node] = state
	}
	return result, nil
}

func (s *Syncer) loadHotplugObservationMap(ctx context.Context) (map[string]opennebula.HotplugObservation, error) {
	cm, err := s.kube.CoreV1().ConfigMaps(s.namespace).Get(ctx, hotplugDiagnosticsConfigMapName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return map[string]opennebula.HotplugObservation{}, nil
		}
		return nil, err
	}
	result := make(map[string]opennebula.HotplugObservation, len(cm.Data))
	for node, raw := range cm.Data {
		var observation opennebula.HotplugObservation
		if err := json.Unmarshal([]byte(raw), &observation); err != nil {
			continue
		}
		result[node] = observation
	}
	return result, nil
}

// Recheck identities after serial patches. A remapped or replaced node must
// not inherit diagnostics queued for its predecessor, even on retirement.
func (s *Syncer) publishNodeDiagnostics(ctx context.Context, bases []inventoryv1alpha1.OpenNebulaNode, nodes map[string]corev1.Node, pending, retired map[string]opennebula.HotplugObservation) error {
	var inventory inventoryv1alpha1.OpenNebulaNodeList
	if err := s.nodeInventoryReader().List(ctx, &inventory); err != nil {
		return err
	}
	live, err := s.kube.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	byName := make(map[string]*inventoryv1alpha1.OpenNebulaNode, len(inventory.Items))
	for i := range inventory.Items {
		item := &inventory.Items[i]
		byName[item.Name] = item
	}
	uids := make(map[string]types.UID, len(live.Items))
	for _, n := range live.Items {
		uids[n.Name] = n.UID
	}
	var changed error
	for _, base := range bases {
		name := base.Name
		_, adding := pending[name]
		_, removing := retired[name]
		if !adding && !removing {
			continue
		}
		uid, present := uids[name]
		if !sameNodeMapping(byName[name], &base) || present != adding || (adding && uid != nodes[name].UID) {
			delete(pending, name)
			delete(retired, name)
			changed = errors.Join(changed, fmt.Errorf("%w: %s", errInventoryChanged, name))
		}
	}
	return errors.Join(changed, s.persistHotplugObservations(ctx, pending, retired))
}

func (s *Syncer) persistHotplugObservations(ctx context.Context, observations, retired map[string]opennebula.HotplugObservation) error {
	if s == nil || s.kube == nil || len(observations)+len(retired) == 0 {
		return nil
	}
	encoded := make(map[string]string, len(observations))
	for node, observation := range observations {
		if strings.TrimSpace(node) == "" {
			continue
		}
		payload, err := json.Marshal(observation)
		if err != nil {
			return fmt.Errorf("marshal hotplug observation for node %s: %w", node, err)
		}
		encoded[node] = string(payload)
	}
	cmClient := s.kube.CoreV1().ConfigMaps(s.namespace)
	return retry.OnError(retry.DefaultRetry, func(err error) bool { return apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) }, func() error {
		current, err := cmClient.Get(ctx, hotplugDiagnosticsConfigMapName, metav1.GetOptions{})
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return err
			}
			if len(encoded) == 0 {
				return nil
			}
			_, createErr := cmClient.Create(ctx, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: hotplugDiagnosticsConfigMapName, Namespace: s.namespace},
				Data:       encoded,
			}, metav1.CreateOptions{})
			return createErr
		}
		if current.Data == nil {
			current.Data = make(map[string]string, len(encoded))
		}
		changed := false
		for node, previous := range retired {
			var latest opennebula.HotplugObservation
			if json.Unmarshal([]byte(current.Data[node]), &latest) == nil && latest == previous {
				delete(current.Data, node)
				changed = true
			}
		}
		for node, payload := range encoded {
			var latest opennebula.HotplugObservation
			if json.Unmarshal([]byte(current.Data[node]), &latest) == nil && latest.LastObservedAt.After(observations[node].LastObservedAt) {
				continue
			}
			if current.Data[node] != payload {
				current.Data[node] = payload
				changed = true
			}
		}
		if !changed {
			return nil
		}
		_, updateErr := cmClient.Update(ctx, current, metav1.UpdateOptions{})
		return updateErr
	})
}

func hotplugObservationPtr(values map[string]opennebula.HotplugObservation, node string) *opennebula.HotplugObservation {
	if len(values) == 0 {
		return nil
	}
	value, ok := values[node]
	if !ok {
		return nil
	}
	return &value
}

func convertHotplugDiagnosisStatus(diagnosis opennebula.HotplugDiagnosis) inventoryv1alpha1.OpenNebulaNodeHotplugDiagnosisStatus {
	status := inventoryv1alpha1.OpenNebulaNodeHotplugDiagnosisStatus{
		Classification:    diagnosis.Classification,
		Operation:         diagnosis.Operation,
		VolumeHandle:      diagnosis.VolumeHandle,
		PersistentDiskID:  diagnosis.PersistentDiskID,
		VMDiskID:          diagnosis.VMDiskID,
		DiskTarget:        diagnosis.DiskTarget,
		DiskAttachFlag:    diagnosis.DiskAttachFlag,
		AgeSeconds:        diagnosis.AgeSeconds,
		StuckAfterSeconds: diagnosis.StuckAfterSeconds,
		Reason:            diagnosis.Reason,
		Message:           diagnosis.Message,
		RecommendedAction: diagnosis.RecommendedAction,
	}
	if !diagnosis.FirstObservedAt.IsZero() {
		value := metav1.NewTime(diagnosis.FirstObservedAt)
		status.FirstObservedAt = &value
	}
	if !diagnosis.LastObservedAt.IsZero() {
		value := metav1.NewTime(diagnosis.LastObservedAt)
		status.LastObservedAt = &value
	}
	if !diagnosis.LastChangedAt.IsZero() {
		value := metav1.NewTime(diagnosis.LastChangedAt)
		status.LastChangedAt = &value
	}
	return status
}
