package controller

import (
	"context"
	"errors"
	"fmt"
	"github.com/OpenNebula/one/src/oca/go/src/goca"
	datastoreSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/datastore"
	hostSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/host"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	inventorycache "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/cache"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"math"
	ctrl "sigs.k8s.io/controller-runtime"
	crlog "sigs.k8s.io/controller-runtime/pkg/log"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

func (s *Syncer) syncDatastores(ctx context.Context) error {
	log := crlog.FromContext(ctx).WithName("inventory-datastores")
	inventory, err := opennebula.ReadDatastoreInventory(ctx, s.ctrl)
	if err != nil {
		return err
	}
	pvs, err := s.kube.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	pvcs, err := s.kube.CoreV1().PersistentVolumeClaims("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	scs, err := s.kube.StorageV1().StorageClasses().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	vas, err := s.kube.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}

	pvcByNSName := make(map[string]corev1.PersistentVolumeClaim, len(pvcs.Items))
	for _, pvc := range pvcs.Items {
		pvcByNSName[pvc.Namespace+"/"+pvc.Name] = pvc
	}
	usageIndex := buildDatastoreUsageIndex(pvs.Items, pvcByNSName, scs.Items, vas.Items)

	var dsList inventoryv1alpha1.OpenNebulaDatastoreList
	if err := s.apiReader.List(ctx, &dsList); err != nil {
		return err
	}
	var syncErr error
	anyDSMutated := false
	discoveredIDs := make(map[int]datastoreSchema.Datastore, len(inventory.Datastores))
	for _, ds := range inventory.Datastores {
		discoveredIDs[ds.ID] = ds
		mutated, ensureErr := s.ensureDatastoreObject(ctx, ds, dsList.Items)
		if ensureErr != nil {
			log.Error(ensureErr, "failed ensuring datastore inventory object", "datastoreID", ds.ID, "datastoreName", ds.Name)
			syncErr = errors.Join(syncErr, ensureErr)
			continue
		}
		if mutated {
			anyDSMutated = true
		}
	}
	latestBenchmarks, benchErr := s.reconcileBenchmarkRunsAndSummarize(ctx, discoveredIDs, scs.Items)
	if benchErr != nil {
		log.Error(benchErr, "failed loading datastore benchmark runs")
		syncErr = errors.Join(syncErr, benchErr)
	}

	if anyDSMutated {
		if err := s.apiReader.List(ctx, &dsList); err != nil {
			return errors.Join(syncErr, err)
		}
	}
	log.Info("reconciling datastore inventory", "discoveredCount", len(inventory.Datastores), "objectCount", len(dsList.Items))

	hostPool := cachedHostPool{ctrl: s.ctrl}
	for _, item := range dsList.Items {
		specID := item.Spec.Discovery.OpenNebulaDatastoreID
		datastoreID, known := inventorycache.DatastoreRecordID(&item)
		if specID != nil {
			datastoreID, known = *specID, true
		}
		authoritative := true
		if specID == nil || !inventory.UnscopedIdentity {
			authoritative = false
			if known {
				record, found, err := inventorycache.ResolveDatastoreRecord(dsList.Items, datastoreID)
				authoritative = err == nil && found && record.Name == item.Name
			}
		}
		if !authoritative || specID == nil {
			status := item.DeepCopy()
			if authoritative {
				status.Status.OpenNebula.CompatibleSystemDatastores = inventory.Topology[datastoreID]
				status.Status.Usage.BoundClaims = nil
			}
			status.Status.ValidationEligible = false
			status.Status.Phase = inventoryv1alpha1.DatastorePhaseUnavailable
			for _, conditionType := range []string{"ProvisioningEnabled", "ProvisioningFeasible"} {
				meta.SetStatusCondition(&status.Status.Conditions, newCondition(conditionType, metav1.ConditionFalse,
					"ProvisioningBlocked", "Explicit datastore inventory authority is missing or ambiguous"))
			}
			if !apiequality.Semantic.DeepEqual(item.Status, status.Status) {
				if err := s.patchStatusMergeOptimistic(ctx, status, &item); err != nil {
					log.Error(err, "failed to patch unauthoritative datastore status", "datastoreObject", item.Name)
					syncErr = errors.Join(syncErr, err)
					continue
				}
			}
			continue
		}
		ds, ok := discoveredIDs[datastoreID]
		base := item.DeepCopy()
		status := item.DeepCopy()
		if !ok {
			status.Status = inventoryv1alpha1.OpenNebulaDatastoreStatus{
				ObservedGeneration:    item.Generation,
				Phase:                 inventoryv1alpha1.DatastorePhaseUnavailable,
				Health:                inventoryv1alpha1.DatastoreHealthNotFound,
				ID:                    specID,
				Name:                  datastoreDisplayName(item, item.Status.OpenNebula),
				Backend:               item.Spec.Discovery.ExpectedBackend,
				CapacityDisplay:       unknownCapacityDisplay,
				StorageClassesDisplay: "-",
				MetricsDisplay:        validationMetricsDisplay(item.Status),
				LastValidationSummary: item.Status.LastValidationSummary,
				LastValidationAge:     validationAgeDisplay(item.Status.Validation),
				Validation:            item.Status.Validation,
				Conditions: []metav1.Condition{
					newCondition("Discovered", metav1.ConditionFalse, "DatastoreMissing", "Datastore was not found in OpenNebula"),
				},
			}
			if inventory.UnscopedIdentity || inventory.Unverified[datastoreID] {
				status.Status.Health = inventoryv1alpha1.DatastoreHealthLookupFailed
				status.Status.ID = item.Status.ID
				status.Status.OpenNebula = item.Status.OpenNebula
				status.Status.OpenNebula.CompatibleSystemDatastores = nil
				status.Status.Conditions = []metav1.Condition{
					newCondition("Discovered", metav1.ConditionFalse, "DatastoreUnverified", "OpenNebula datastore evidence is unverified"),
				}
			}
			refreshValidationDisplay(&status.Status)
			if isValidationMissingJobHeld(status.Status.Validation) {
				meta.SetStatusCondition(&status.Status.Conditions, datastoreValidationCondition(&item, status.Status.Backend, status.Status.Validation))
			}
			carryConditionTransitions(item.Status.Conditions, status.Status.Conditions)
			if apiequality.Semantic.DeepEqual(item.Status, status.Status) {
				continue
			}
			log.Info("patching datastore status",
				"datastoreObject", item.Name,
				"datastoreID", datastoreID,
				"phase", status.Status.Phase,
				"health", status.Status.Health,
			)
			if err := s.patchStatusMergeOptimistic(ctx, status, base); err != nil {
				log.Error(err, "failed to patch datastore status", "datastoreObject", item.Name, "datastoreID", datastoreID)
				syncErr = errors.Join(syncErr, err)
				continue
			}
			log.Info("patched datastore status",
				"datastoreObject", item.Name,
				"datastoreID", datastoreID,
				"phase", status.Status.Phase,
				"name", status.Status.Name,
				"backend", status.Status.Backend,
				"capacityDisplay", status.Status.CapacityDisplay,
			)
			continue
		}
		normalized := normalizeDatastore(ds, inventory.Topology[ds.ID])
		status.Status = s.buildDatastoreStatusWithIndex(item, ds, normalized, usageIndex, latestBenchmarks[ds.ID])
		nextStatus := &status.Status
		candidate, strictlyProvisionable := inventory.Provisioning[ds.ID]
		feasibility := meta.FindStatusCondition(nextStatus.Conditions, "ProvisioningFeasible")
		if !isSystemDatastore(normalized) {
			if !strictlyProvisionable && feasibility != nil && feasibility.Status == metav1.ConditionTrue {
				feasibility.Status = metav1.ConditionFalse
				feasibility.Reason = "ProviderDatastoreIneligible"
				feasibility.Message = "Datastore does not meet OpenNebula CSI provisioning requirements"
			}
			if normalized.Enabled && item.ProvisioningEnabled() && item.Spec.Discovery.Allowed {
				prerequisite := normalized
				if strictlyProvisionable {
					prerequisite = candidate
				}
				if reason, prereqErr := s.checkDatastoreProvisioningPrerequisites(ctx, prerequisite, &hostPool); prereqErr != nil {
					nextStatus.Health = inventoryv1alpha1.DatastoreHealthPrerequisiteFailed
					nextStatus.Phase = inventoryv1alpha1.DatastorePhaseUnavailable
					if feasibility != nil {
						feasibility.Status = metav1.ConditionFalse
						feasibility.Reason = reason
						feasibility.Message = prereqErr.Error()
					}
				} else if strictlyProvisionable && inventorycache.CheckValidationDatastoreRecord(status, datastoreID) == nil {
					nextStatus.ValidationEligible = s.validationEligible(item, candidate)
				}
			}
		}
		carryConditionTransitions(item.Status.Conditions, nextStatus.Conditions)
		if !apiequality.Semantic.DeepEqual(item.Status, *nextStatus) {
			log.Info("patching datastore status",
				"datastoreObject", item.Name,
				"datastoreID", datastoreID,
				"phase", nextStatus.Phase,
				"health", nextStatus.Health,
			)
			if err := s.patchStatusMergeOptimistic(ctx, status, base); err != nil {
				log.Error(err, "failed to patch datastore status", "datastoreObject", item.Name, "datastoreID", datastoreID)
				syncErr = errors.Join(syncErr, err)
				continue
			}
			log.Info("patched datastore status",
				"datastoreObject", item.Name,
				"datastoreID", datastoreID,
				"phase", nextStatus.Phase,
				"name", nextStatus.Name,
				"backend", nextStatus.Backend,
				"capacityDisplay", nextStatus.CapacityDisplay,
			)
		}
		if s.validationEnabled {
			if err := s.reconcileValidation(ctx, status); err != nil {
				ctrl.Log.Error(err, "failed reconciling datastore validation", "datastore", status.Name)
			}
		}
	}
	// A failed read-only audit must not block datastore reconciliation or
	// replace the last complete observation with zeroes.
	if s.orphanImages != nil {
		if err := s.auditOrphanImages(ctx, pvs.Items, discoveredIDs); err != nil {
			log.Error(err, "orphan image audit failed, retaining previous metrics")
		}
	}
	return syncErr
}

func (s *Syncer) ensureDatastoreObject(ctx context.Context, ds datastoreSchema.Datastore, records []inventoryv1alpha1.OpenNebulaDatastore) (bool, error) {
	name := datastoreObjectName(ds.ID)
	current, found, err := inventorycache.ResolveDatastoreRecord(records, ds.ID)
	if err != nil {
		return false, nil
	}
	if found {
		if current.Name == name && current.Spec.Discovery.OpenNebulaDatastoreID != nil {
			desiredBackend := normalizeDatastoreBackend(ds)
			if current.Spec.Discovery.ExpectedBackend != desiredBackend {
				updated := current.DeepCopy()
				updated.Spec.Discovery.ExpectedBackend = desiredBackend
				if err := s.client.Update(ctx, updated); err != nil {
					return false, err
				}
				return true, nil
			}
		}
		return false, nil
	}
	obj := &inventoryv1alpha1.OpenNebulaDatastore{
		TypeMeta: metav1.TypeMeta{
			APIVersion: inventoryv1alpha1.SchemeGroupVersion.String(),
			Kind:       "OpenNebulaDatastore",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
		},
		Spec: inventoryv1alpha1.OpenNebulaDatastoreSpec{
			DisplayName: ds.Name,
			Enabled:     true,
			Validation: inventoryv1alpha1.OpenNebulaDatastoreValidationSpec{
				Mode: inventoryv1alpha1.DatastoreValidationModeDisabled,
			},
			Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{
				OpenNebulaDatastoreID: ptr.To(ds.ID),
				ExpectedBackend:       normalizeDatastoreBackend(ds),
				Allowed:               true,
			},
		},
	}
	if err := s.client.Create(ctx, obj); err != nil {
		return false, err
	}
	return true, nil
}

type cachedHostPool struct {
	ctrl   *goca.Controller
	loaded bool
	hosts  []hostSchema.Host
	err    error
}

func (c *cachedHostPool) get(ctx context.Context) ([]hostSchema.Host, error) {
	if c.loaded {
		return c.hosts, c.err
	}
	c.loaded = true
	if c.ctrl == nil {
		c.err = fmt.Errorf("ceph bridge provider observation unavailable")
		return nil, c.err
	}
	pool, err := c.ctrl.Hosts().InfoContext(ctx)
	if err != nil {
		c.err = fmt.Errorf("ceph bridge availability unknown: %w", err)
		return nil, c.err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		c.err = ctxErr
		return nil, c.err
	}
	c.hosts = pool.Hosts
	return c.hosts, nil
}

func (s *Syncer) checkDatastoreProvisioningPrerequisites(ctx context.Context, ds opennebula.Datastore, hostPool *cachedHostPool) (string, error) {
	if err := ctx.Err(); err != nil {
		return "ProviderPrerequisiteUnknown", err
	}
	if !ds.Enabled {
		return "ProviderDisabled", fmt.Errorf("datastore %d is disabled in OpenNebula", ds.ID)
	}
	if !ds.RequiresCephBridge() {
		return "", nil
	}
	if ds.Ceph == nil {
		return "ProviderPrerequisiteFailed", fmt.Errorf("datastore %d has no Ceph bridge configuration", ds.ID)
	}
	hosts, err := hostPool.get(ctx)
	if err != nil {
		return "ProviderPrerequisiteUnknown", err
	}
	if err := opennebula.CephBridgeFeasible(ds, hosts, s.bridgeIdentities); err != nil {
		return "ProviderPrerequisiteFailed", err
	}
	return "", nil
}

type datastoreUsageIndex struct {
	attachedPVs    map[string]struct{}
	pvsByDatastore map[int][]corev1.PersistentVolume
	pvcByNSName    map[string]corev1.PersistentVolumeClaim
	scsByDatastore map[int][]storagev1.StorageClass
}

func buildDatastoreUsageIndex(pvs []corev1.PersistentVolume, pvcByNSName map[string]corev1.PersistentVolumeClaim, scs []storagev1.StorageClass, vas []storagev1.VolumeAttachment) datastoreUsageIndex {
	attachedPVs := make(map[string]struct{}, len(vas))
	for _, va := range vas {
		if va.Spec.Source.PersistentVolumeName != nil {
			attachedPVs[*va.Spec.Source.PersistentVolumeName] = struct{}{}
		}
	}
	pvsByDatastore := make(map[int][]corev1.PersistentVolume)
	for _, pv := range pvs {
		if pvDatastoreID, ok := datastoreIDFromPV(pv); ok {
			pvsByDatastore[pvDatastoreID] = append(pvsByDatastore[pvDatastoreID], pv)
		}
	}
	scsByDatastore := make(map[int][]storagev1.StorageClass)
	for _, sc := range scs {
		for _, id := range storageClassDatastoreIDs(sc) {
			scsByDatastore[id] = append(scsByDatastore[id], sc)
		}
	}
	return datastoreUsageIndex{
		attachedPVs:    attachedPVs,
		pvsByDatastore: pvsByDatastore,
		pvcByNSName:    pvcByNSName,
		scsByDatastore: scsByDatastore,
	}
}

func (s *Syncer) buildDatastoreStatus(item inventoryv1alpha1.OpenNebulaDatastore, ds datastoreSchema.Datastore, normalized opennebula.Datastore, pvs []corev1.PersistentVolume, pvcByNSName map[string]corev1.PersistentVolumeClaim, scs []storagev1.StorageClass, vas []storagev1.VolumeAttachment, benchmark *latestBenchmarkResult) inventoryv1alpha1.OpenNebulaDatastoreStatus {
	index := buildDatastoreUsageIndex(pvs, pvcByNSName, scs, vas)
	return s.buildDatastoreStatusWithIndex(item, ds, normalized, index, benchmark)
}

func (s *Syncer) buildDatastoreStatusWithIndex(item inventoryv1alpha1.OpenNebulaDatastore, ds datastoreSchema.Datastore, normalized opennebula.Datastore, index datastoreUsageIndex, benchmark *latestBenchmarkResult) inventoryv1alpha1.OpenNebulaDatastoreStatus {
	crdType := datastoreCRDType(normalized)
	crdBackend := normalizeDatastoreBackend(ds)
	if crdBackend == "local" && datastoreCRDBackend(normalized) != "local" {
		crdBackend = datastoreCRDBackend(normalized)
	}
	status := inventoryv1alpha1.OpenNebulaDatastoreStatus{
		ObservedGeneration: item.Generation,
		ID:                 ptr.To(normalized.ID),
		Name:               datastoreDisplayName(item, inventoryv1alpha1.OpenNebulaDatastoreOpenNebulaStatus{ID: ptr.To(normalized.ID), Name: normalized.Name, Type: crdType}),
		Type:               crdType,
		Backend:            crdBackend,
		OpenNebula: inventoryv1alpha1.OpenNebulaDatastoreOpenNebulaStatus{
			ID:                         ptr.To(normalized.ID),
			Name:                       normalized.Name,
			State:                      datastoreStateString(ds),
			DSMad:                      normalized.DSMad,
			TMMad:                      normalized.TMMad,
			Type:                       crdType,
			CompatibleSystemDatastores: append([]int(nil), normalized.CompatibleSystemDatastores...),
		},
		Capacity: inventoryv1alpha1.OpenNebulaDatastoreCapacityStatus{
			TotalBytes:      normalized.TotalBytes,
			FreeBytes:       normalized.FreeBytes,
			UsedBytesApprox: maxInt64(normalized.TotalBytes-normalized.FreeBytes, 0),
		},
	}

	storageClasses := make(map[string]struct{})
	for _, pv := range index.pvsByDatastore[normalized.ID] {
		status.Usage.PersistentVolumeCount++
		if quantity, ok := pv.Spec.Capacity[corev1.ResourceStorage]; ok {
			status.Capacity.ProvisionedPVBytes += quantity.Value()
		}
		if _, ok := index.attachedPVs[pv.Name]; ok {
			status.Usage.AttachedVolumeCount++
		}
		if pv.Spec.StorageClassName != "" {
			storageClasses[pv.Spec.StorageClassName] = struct{}{}
		}
		if pv.Spec.ClaimRef != nil {
			status.Usage.BoundPVCCount++
			status.Usage.BoundClaims = append(status.Usage.BoundClaims, inventoryv1alpha1.ObjectRefSummary{
				Namespace: pv.Spec.ClaimRef.Namespace,
				Name:      pv.Spec.ClaimRef.Name,
				UID:       string(pv.Spec.ClaimRef.UID),
			})
			if pvc, ok := index.pvcByNSName[pv.Spec.ClaimRef.Namespace+"/"+pv.Spec.ClaimRef.Name]; ok {
				if quantity, ok := pvc.Spec.Resources.Requests[corev1.ResourceStorage]; ok {
					status.Capacity.RequestedPVCBytes += quantity.Value()
				}
			}
		}
	}
	matchedSCs := index.scsByDatastore[normalized.ID]
	referencedByStorageClass := len(matchedSCs) > 0
	for _, sc := range matchedSCs {
		storageClasses[sc.Name] = struct{}{}
	}
	status.Usage.StorageClasses = sortedKeys(storageClasses)
	status.ReferencedByStorageClass = referencedByStorageClass
	status.ReferenceCount = int32(len(status.Usage.StorageClasses))
	status.Validation = item.Status.Validation
	status.StorageClassesDisplay = storageClassesDisplay(status.Usage.StorageClasses)
	status.CapacityDisplay = formatCapacityDisplay(status.Capacity.FreeBytes, status.Capacity.TotalBytes)
	status.LastValidationSummary = item.Status.LastValidationSummary
	status.MetricsDisplay = validationMetricsDisplay(status)
	if benchmark != nil {
		if summary := benchmarkSummaryDisplay(benchmark.Status); summary != "-" {
			status.MetricsDisplay = summary
		}
	}
	status.Health = datastoreHealthForDisplay(status.Capacity.TotalBytes, item.Spec.Discovery.ExpectedBackend, crdBackend)
	if !normalized.Enabled {
		status.Health = inventoryv1alpha1.DatastoreHealthInvalid
	}
	status.Phase = datastorePhaseForDisplay(status.Health, item.ProvisioningEnabled(), item.Spec.Discovery.Allowed, item.Spec.MaintenanceMode, referencedByStorageClass)
	status.LastValidationAge = validationAgeDisplay(status.Validation)
	refreshValidationDisplay(&status)
	status.StorageClassDetails = buildStorageClassDetails(matchedSCs, normalized)
	status.Conditions = datastoreConditions(item, normalized, status, benchmark)
	return status
}

func datastoreObjectName(id int) string {
	return fmt.Sprintf("ds-%d", id)
}

func normalizeDatastore(ds datastoreSchema.Datastore, compatibility []int) opennebula.Datastore {
	result := opennebula.NormalizeDatastore(ds)
	result.CompatibleSystemDatastores = compatibility
	return result
}

func isSystemDatastore(ds opennebula.Datastore) bool {
	return strings.EqualFold(strings.TrimSpace(ds.Category), string(datastoreSchema.System))
}

func datastoreCRDType(ds opennebula.Datastore) string {
	switch strings.ToUpper(strings.TrimSpace(ds.Category)) {
	case string(datastoreSchema.Image):
		return string(datastoreSchema.Image)
	case string(datastoreSchema.System):
		return string(datastoreSchema.System)
	case string(datastoreSchema.File):
		return string(datastoreSchema.File)
	case "":
		return "UNKNOWN"
	default:
		return strings.ToUpper(strings.TrimSpace(ds.Category))
	}
}

func datastoreCRDBackend(ds opennebula.Datastore) string {
	for _, candidate := range []string{ds.Backend, ds.Type, ds.TMMad, ds.DSMad} {
		switch strings.ToLower(strings.TrimSpace(candidate)) {
		case "ceph", "rbd", "ceph-rbd":
			return "ceph-rbd"
		case "cephfs":
			return "cephfs"
		}
	}
	return "local"
}

func normalizeDatastoreBackend(ds datastoreSchema.Datastore) string {
	if backend, err := ds.Template.GetStr(sharedBackendAttr); err == nil {
		switch strings.ToLower(strings.TrimSpace(backend)) {
		case "ceph", "rbd", "ceph-rbd":
			return "ceph-rbd"
		case "cephfs":
			return "cephfs"
		}
	}
	return datastoreCRDBackend(opennebula.NormalizeDatastore(ds))
}

const unknownCapacityDisplay = "Unknown / Unknown (-)"

func datastoreDisplayName(item inventoryv1alpha1.OpenNebulaDatastore, ds inventoryv1alpha1.OpenNebulaDatastoreOpenNebulaStatus) string {
	if strings.TrimSpace(ds.Name) != "" {
		return ds.Name
	}
	if strings.TrimSpace(item.Spec.DisplayName) != "" {
		return item.Spec.DisplayName
	}
	if ds.ID != nil {
		return datastoreObjectName(*ds.ID)
	}
	return item.Name
}

func expectedBackendMismatch(expected, actual string) bool {
	trimmed := strings.ToLower(strings.TrimSpace(expected))
	return trimmed != "" && trimmed != "unknown" && trimmed != strings.ToLower(strings.TrimSpace(actual))
}

func datastoreHealthForDisplay(totalBytes int64, expectedBackend, actualBackend string) string {
	if totalBytes <= 0 {
		return inventoryv1alpha1.DatastoreHealthInvalid
	}
	if expectedBackendMismatch(expectedBackend, actualBackend) {
		return inventoryv1alpha1.DatastoreHealthBackendMismatch
	}
	return inventoryv1alpha1.DatastoreHealthHealthy
}

func datastorePhaseForDisplay(health string, enabled bool, allowed bool, maintenanceMode bool, referencedByStorageClass bool) string {
	if health != inventoryv1alpha1.DatastoreHealthHealthy {
		return inventoryv1alpha1.DatastorePhaseUnavailable
	}
	if maintenanceMode || !enabled || !allowed {
		return inventoryv1alpha1.DatastorePhaseDisabled
	}
	if referencedByStorageClass {
		return inventoryv1alpha1.DatastorePhaseEnabled
	}
	return inventoryv1alpha1.DatastorePhaseAvailable
}

func storageClassesDisplay(values []string) string {
	if len(values) == 0 {
		return "-"
	}
	return strings.Join(values, ",")
}

func formatCapacityDisplay(freeBytes, totalBytes int64) string {
	if totalBytes <= 0 {
		return unknownCapacityDisplay
	}
	usedBytes := maxInt64(totalBytes-freeBytes, 0)
	usedPercent := int(math.Round((float64(usedBytes) / float64(totalBytes)) * 100))
	return fmt.Sprintf("%s / %s (%d%%)", humanizeBytes(freeBytes), humanizeBytes(totalBytes), usedPercent)
}

func humanizeBytes(value int64) string {
	if value <= 0 {
		return "0 KB"
	}
	units := []string{"KB", "MB", "GB", "TB", "PB"}
	scaled := float64(value) / 1024.0
	unitIdx := 0
	for scaled >= 1024.0 && unitIdx < len(units)-1 {
		scaled /= 1024.0
		unitIdx++
	}
	return fmt.Sprintf("%d %s", int(math.Round(scaled)), units[unitIdx])
}

func validationMetricsDisplay(status inventoryv1alpha1.OpenNebulaDatastoreStatus) string {
	validation := status.Validation
	if validation.Phase != inventoryv1alpha1.ValidationPhaseSucceeded {
		return "-"
	}
	if strings.Contains(validation.Message, historicalValidationMessage) {
		metrics := fioMetricsDisplay(validation.Result, "p99")
		if metrics == "-" {
			return "-"
		}
		return historicalValidationDisplay(validation.Phase, metrics)
	}
	return recordedFIOMetricsDisplay(validation.Result, status.LastValidationSummary)
}

func benchmarkSummaryDisplay(status inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus) string {
	if status.Phase != inventoryv1alpha1.ValidationPhaseSucceeded {
		return "-"
	}
	return recordedFIOMetricsDisplay(status.Result, status.Summary)
}

func recordedFIOMetricsDisplay(result inventoryv1alpha1.ValidationResult, summary string) string {
	current := fioMetricsDisplay(result, "first-job read p99")
	if summary == current {
		return current
	}
	return fioMetricsDisplay(result, "p99")
}

func fioMetricsDisplay(result inventoryv1alpha1.ValidationResult, latencyLabel string) string {
	if result.ReadIops == nil && result.WriteIops == nil && result.LatencyP99Micros == nil {
		return "-"
	}
	return fmt.Sprintf("R:%s W:%s %s:%s", compactIOPS(result.ReadIops), compactIOPS(result.WriteIops), latencyLabel, humanizeLatency(result.LatencyP99Micros))
}

func (s *Syncer) validationEligible(ds inventoryv1alpha1.OpenNebulaDatastore, datastore opennebula.Datastore) bool {
	return datastore.Backend != "cephfs" && ds.Spec.Validation.Mode == inventoryv1alpha1.DatastoreValidationModeManual &&
		s.validateValidationDatastorePlacement(datastore, nil) == nil
}

func isValidationMissingJobHeld(status inventoryv1alpha1.OpenNebulaDatastoreValidationStatus) bool {
	return status.Phase == inventoryv1alpha1.ValidationPhaseRunning && status.Message == manualValidationMissingJobMessage
}

func refreshValidationDisplay(status *inventoryv1alpha1.OpenNebulaDatastoreStatus) {
	status.ValidationLastOutcome = validationLastOutcome(status.Validation)
	status.LastValidationPhase = validationPhaseDisplay(status.Validation)
	status.LastValidationSummary = validationSummaryDisplay(*status)
}

func validationLastOutcome(status inventoryv1alpha1.OpenNebulaDatastoreValidationStatus) string {
	if strings.Contains(status.Message, historicalValidationMessage) {
		return historicalValidationDisplay(status.Phase, "")
	}
	if isValidationMissingJobHeld(status) {
		return "Held"
	}
	switch status.Phase {
	case inventoryv1alpha1.ValidationPhaseSucceeded:
		return "Succeeded"
	case inventoryv1alpha1.ValidationPhaseFailed:
		return "Failed"
	case inventoryv1alpha1.ValidationPhaseRunning:
		return "Running"
	default:
		return "Unknown"
	}
}

func validationPhaseDisplay(status inventoryv1alpha1.OpenNebulaDatastoreValidationStatus) string {
	if strings.Contains(status.Message, historicalValidationMessage) {
		return historicalValidationDisplay(status.Phase, "")
	}
	if isValidationMissingJobHeld(status) {
		return "Held"
	}
	if strings.TrimSpace(status.Phase) == "" {
		return inventoryv1alpha1.ValidationPhaseIdle
	}
	return status.Phase
}

func validationAgeDisplay(status inventoryv1alpha1.OpenNebulaDatastoreValidationStatus) string {
	if strings.Contains(status.Message, historicalValidationMessage) {
		if status.LastCompletedTime == nil {
			return "Historical (completion time unavailable)"
		}
		return "Historical (" + humanizeDurationSince(status.LastCompletedTime.Time) + ")"
	}
	if status.LastCompletedTime != nil {
		return humanizeDurationSince(status.LastCompletedTime.Time)
	}
	if status.LastRunTime != nil {
		return humanizeDurationSince(status.LastRunTime.Time)
	}
	return "-"
}

func validationSummaryDisplay(datastoreStatus inventoryv1alpha1.OpenNebulaDatastoreStatus) string {
	status := datastoreStatus.Validation
	if isValidationMissingJobHeld(status) {
		return status.Message
	}
	metrics := validationMetricsDisplay(datastoreStatus)
	if strings.Contains(status.Message, historicalValidationMessage) && metrics == "-" {
		return historicalValidationDisplay(status.Phase, "")
	}
	if metrics != "-" {
		return metrics
	}
	switch status.Phase {
	case inventoryv1alpha1.ValidationPhaseRunning:
		return "Running"
	case inventoryv1alpha1.ValidationPhaseFailed:
		if strings.TrimSpace(status.Message) != "" {
			return status.Message
		}
		return "Failed"
	default:
		return "-"
	}
}

func benchmarkCompletedAfter(left, right *metav1.Time) bool {
	if left == nil {
		return false
	}
	if right == nil {
		return true
	}
	return left.After(right.Time)
}

func (s *Syncer) defaultBenchmarkStorageClass(scs []storagev1.StorageClass, datastore opennebula.Datastore) *storagev1.StorageClass {
	var selected *storagev1.StorageClass
	for i := range scs {
		sc := &scs[i]
		if (selected == nil || sc.Name < selected.Name) && s.validateNewValidationStorageClass(sc, datastore.ID) == nil &&
			s.validateValidationClassPlacement(sc, datastore) == nil {
			selected = sc
		}
	}
	return selected
}

func humanizeDurationSince(ts time.Time) string {
	if ts.IsZero() {
		return "-"
	}
	d := time.Since(ts)
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d.Round(time.Second).Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d.Round(time.Minute).Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh", int(d.Round(time.Hour).Hours()))
	default:
		return fmt.Sprintf("%dd", int(d.Round(24*time.Hour).Hours()/24))
	}
}

func compactIOPS(value *int64) string {
	if value == nil {
		return "-"
	}
	v := float64(*value)
	switch {
	case v >= 1_000_000:
		return fmt.Sprintf("%dM", int(math.Round(v/1_000_000)))
	case v >= 1_000:
		return fmt.Sprintf("%dk", int(math.Round(v/1_000)))
	default:
		return fmt.Sprintf("%d", *value)
	}
}

func humanizeLatency(micros *int64) string {
	if micros == nil {
		return "-"
	}
	switch {
	case *micros < 1_000:
		return fmt.Sprintf("%dµs", *micros)
	case *micros < 1_000_000:
		return fmt.Sprintf("%dms", int(math.Round(float64(*micros)/1_000.0)))
	default:
		return fmt.Sprintf("%ds", int(math.Round(float64(*micros)/1_000_000.0)))
	}
}

func datastoreStateString(ds datastoreSchema.Datastore) string {
	state, err := ds.State()
	if err != nil {
		return "unknown"
	}
	return state.String()
}

func datastoreIDFromPV(pv corev1.PersistentVolume) (int, bool) {
	if pv.Annotations == nil {
		return 0, false
	}
	value := strings.TrimSpace(pv.Annotations[annotationDatastoreID])
	if value == "" {
		return 0, false
	}
	id, err := strconv.Atoi(value)
	return id, err == nil
}

func storageClassDatastoreIDs(sc storagev1.StorageClass) []int {
	identifiers := strings.Split(sc.Parameters["datastoreIDs"], ",")
	ids := make([]int, 0, len(identifiers))
	for _, identifier := range identifiers {
		id, err := strconv.Atoi(strings.TrimSpace(identifier))
		if err == nil && !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	return ids
}

func storageClassUsesDatastore(sc storagev1.StorageClass, datastoreID int) bool {
	return slices.Contains(storageClassDatastoreIDs(sc), datastoreID)
}

func datastoreConditions(item inventoryv1alpha1.OpenNebulaDatastore, normalized opennebula.Datastore, status inventoryv1alpha1.OpenNebulaDatastoreStatus, benchmark *latestBenchmarkResult) []metav1.Condition {
	isSystem := isSystemDatastore(normalized)
	crdBackend := datastoreCRDBackend(normalized)
	if status.Backend != "" {
		crdBackend = status.Backend
	}

	provisioningAllowed := !isSystem && item.ProvisioningEnabled() && item.Spec.Discovery.Allowed && normalized.Enabled
	provisioningReason := "ProvisioningEnabled"
	provisioningMessage := "Datastore accepts new provisioning requests"
	switch {
	case !item.DeletionTimestamp.IsZero():
		provisioningReason = "DatastoreTerminating"
		provisioningMessage = "Datastore is terminating"
	case isSystem:
		provisioningReason = "SystemDatastore"
		provisioningMessage = "System datastores host VM disks and do not accept CSI provisioning"
	case item.Spec.MaintenanceMode:
		provisioningReason = "ProvisioningDisabled"
		provisioningMessage = maintenanceMessage(item.Spec.MaintenanceMessage)
	case !item.Spec.Enabled:
		provisioningReason = "ProvisioningDisabled"
		provisioningMessage = "Datastore provisioning is disabled"
	case !normalized.Enabled:
		provisioningReason = "ProviderDisabled"
		provisioningMessage = "Datastore is disabled in OpenNebula"
	case !item.Spec.Discovery.Allowed:
		provisioningReason = "DiscoveryDisallowed"
		provisioningMessage = "Datastore is excluded from CSI provisioning"
	}

	backendMatch := !expectedBackendMismatch(item.Spec.Discovery.ExpectedBackend, crdBackend)
	backendReason := boolReason(backendMatch, "DatastoreFound", "BackendMismatch")
	backendMessage := "Datastore backend matches expected backend"
	if !backendMatch {
		backendMessage = fmt.Sprintf("Expected backend %q, found %q", item.Spec.Discovery.ExpectedBackend, crdBackend)
	}

	capacityValid := status.Capacity.TotalBytes > 0

	referenceReason := "NoStorageClassReference"
	referenceMessage := "No StorageClass references this datastore"
	if status.ReferencedByStorageClass {
		referenceReason = "StorageClassReferenced"
		referenceMessage = fmt.Sprintf("%d StorageClass reference(s) found", status.ReferenceCount)
	}

	provisioningFeasible := provisioningAllowed && backendMatch && capacityValid
	provisioningFeasibleReason := boolReason(provisioningFeasible, "ProvisioningFeasible", "ProvisioningBlocked")
	provisioningFeasibleMessage := "Datastore is eligible for provisioning"
	if isSystem {
		provisioningFeasibleReason = "SystemDatastore"
		provisioningFeasibleMessage = "System datastores host VM disks and do not accept CSI provisioning"
	} else if !provisioningFeasible {
		provisioningFeasibleMessage = "Datastore is not currently eligible for provisioning; inspect ProvisioningEnabled, BackendMatch, and CapacityReported"
	}

	attachFeasible := true
	attachReason := "AttachFeasible"
	attachMessage := "Attach feasibility checks passed"
	if isSystem {
		attachReason = "SystemDatastoreTarget"
		attachMessage = "System datastore is an attachment target for VM disks"
	} else {
		requiresSystemDatastoreCompatibility := crdBackend == "ceph-rbd" ||
			(crdBackend == "local" && strings.Contains(strings.ToLower(strings.TrimSpace(normalized.TMMad)), "fs_lvm"))
		if requiresSystemDatastoreCompatibility {
			if len(normalized.CompatibleSystemDatastores) == 0 {
				attachFeasible = false
				attachReason = "NoCompatibleSystemDatastores"
				attachMessage = fmt.Sprintf("%s datastore does not report effective compatible system datastores", crdBackend)
			} else {
				attachMessage = fmt.Sprintf("%s datastore reports effective compatible system datastores %v", crdBackend, normalized.CompatibleSystemDatastores)
			}
		}
	}

	secretValid := true
	secretReason := "SecretsNotRequired"
	secretMessage := "No datastore-level secret references are required"
	if crdBackend == "cephfs" {
		secretReason = "StorageClassSecretsEvaluated"
		secretMessage = "CephFS StorageClass secret references were evaluated"
		for _, detail := range status.StorageClassDetails {
			for _, warning := range detail.Warnings {
				if strings.Contains(strings.ToLower(warning), "secret") {
					secretValid = false
					secretReason = "SecretReferencesIncomplete"
					secretMessage = warning
					break
				}
			}
			if !secretValid {
				break
			}
		}
	}

	benchmarkSucceeded := benchmark != nil && benchmark.Status.Phase == inventoryv1alpha1.ValidationPhaseSucceeded
	benchmarkReason := boolReason(benchmarkSucceeded, "BenchmarkSucceeded", "BenchmarkMissing")
	benchmarkMessage := "No successful benchmark result recorded"
	if benchmarkSucceeded {
		benchmarkMessage = benchmarkSummaryDisplay(benchmark.Status)
	}

	return []metav1.Condition{
		newCondition("Discovered", metav1.ConditionTrue, "DatastoreFound", "Datastore was discovered in OpenNebula"),
		newCondition("ProvisioningEnabled", boolCondition(provisioningAllowed), provisioningReason, provisioningMessage),
		newCondition("ProvisioningFeasible", boolCondition(provisioningFeasible), provisioningFeasibleReason, provisioningFeasibleMessage),
		newCondition("BackendMatch", boolCondition(backendMatch), backendReason, backendMessage),
		newCondition("CapacityReported", boolCondition(capacityValid), boolReason(capacityValid, "CapacityObserved", "CapacityInvalid"), boolMessage(capacityValid, "Datastore capacity reported from OpenNebula", "Datastore capacity is invalid or unavailable")),
		newCondition("AttachFeasible", boolCondition(attachFeasible), attachReason, attachMessage),
		newCondition("NodeSystemDatastoreCompatible", boolCondition(attachFeasible), attachReason, attachMessage),
		newCondition("CephSecretsValid", boolCondition(secretValid), secretReason, secretMessage),
		datastoreValidationCondition(&item, crdBackend, status.Validation),
		newCondition("RecentBenchmarkSucceeded", boolCondition(benchmarkSucceeded), benchmarkReason, benchmarkMessage),
		newCondition("ReferencedByStorageClass", boolCondition(status.ReferencedByStorageClass), referenceReason, referenceMessage),
	}
}

func datastoreValidationCondition(item *inventoryv1alpha1.OpenNebulaDatastore, backend string, validation inventoryv1alpha1.OpenNebulaDatastoreValidationStatus) metav1.Condition {
	validationHealth := boolCondition(validation.Phase != inventoryv1alpha1.ValidationPhaseFailed)
	validationReason := "ValidationPending"
	validationMessage := "No successful validation result recorded"
	switch validation.Phase {
	case inventoryv1alpha1.ValidationPhaseSucceeded:
		validationReason = "ValidationSucceeded"
		validationMessage = "Validation completed successfully"
	case inventoryv1alpha1.ValidationPhaseFailed:
		validationReason = "ValidationFailed"
		validationMessage = strings.TrimSpace(validation.Message)
		if validationMessage == "" {
			validationMessage = "Validation failed"
		}
	case inventoryv1alpha1.ValidationPhaseRunning:
		validationReason = "ValidationPending"
		validationMessage = "Validation job is running"
	}

	if strings.Contains(validation.Message, historicalValidationMessage) {
		validationHealth = metav1.ConditionUnknown
		validationReason = "ValidationHistorical"
		validationMessage = validation.Message
	} else if isValidationMissingJobHeld(validation) {
		validationHealth = metav1.ConditionUnknown
		validationReason = "ValidationHeld"
		validationMessage = validation.Message
	} else if backend == "cephfs" && item.Spec.Validation.Mode == inventoryv1alpha1.DatastoreValidationModeManual {
		validationHealth = metav1.ConditionUnknown
		validationReason = "ValidationBackendUnsupported"
		validationMessage = opennebula.ErrCephFSInventoryValidationDisabled.Error()
	}
	return newCondition("ValidationHealthy", validationHealth, validationReason, validationMessage)
}

func maintenanceMessage(message string) string {
	if trimmed := strings.TrimSpace(message); trimmed != "" {
		return trimmed
	}
	return "Datastore is in maintenance mode"
}

func buildStorageClassDetails(scs []storagev1.StorageClass, ds opennebula.Datastore) []inventoryv1alpha1.StorageClassDetail {
	backend := datastoreCRDBackend(ds)
	details := make([]inventoryv1alpha1.StorageClassDetail, 0)
	for _, sc := range scs {
		if !storageClassUsesDatastore(sc, ds.ID) {
			continue
		}
		mode := string(storagev1.VolumeBindingImmediate)
		if sc.VolumeBindingMode != nil {
			mode = string(*sc.VolumeBindingMode)
		}
		allowExpansion := false
		if sc.AllowVolumeExpansion != nil {
			allowExpansion = *sc.AllowVolumeExpansion
		}
		detail := inventoryv1alpha1.StorageClassDetail{
			Name:                 sc.Name,
			VolumeBindingMode:    mode,
			AllowVolumeExpansion: allowExpansion,
			BackendCompatible:    storageClassBackendCompatible(sc, backend),
		}
		if backend == "local" && mode == string(storagev1.VolumeBindingImmediate) {
			detail.Warnings = append(detail.Warnings, "local datastore uses Immediate binding")
		}
		if !allowExpansion {
			detail.Warnings = append(detail.Warnings, "volume expansion is disabled")
		}
		if backend == "cephfs" {
			if !hasCompleteCSISecretRef(sc.Parameters, "csi.storage.k8s.io/provisioner-secret-name", "csi.storage.k8s.io/provisioner-secret-namespace") {
				detail.Warnings = append(detail.Warnings, "cephfs provisioner secret references are incomplete")
			}
			if !hasCompleteCSISecretRef(sc.Parameters, "csi.storage.k8s.io/node-stage-secret-name", "csi.storage.k8s.io/node-stage-secret-namespace") {
				detail.Warnings = append(detail.Warnings, "cephfs node-stage secret references are incomplete")
			}
			if allowExpansion && !hasCompleteCSISecretRef(sc.Parameters, "csi.storage.k8s.io/controller-expand-secret-name", "csi.storage.k8s.io/controller-expand-secret-namespace") {
				detail.Warnings = append(detail.Warnings, "cephfs controller-expand secret references are incomplete")
			}
		}
		if !detail.BackendCompatible {
			detail.Warnings = append(detail.Warnings, "storage class backend does not match datastore backend")
		}
		details = append(details, detail)
	}
	sort.Slice(details, func(i, j int) bool {
		return details[i].Name < details[j].Name
	})
	return details
}

func storageClassBackendCompatible(sc storagev1.StorageClass, backend string) bool {
	driver := strings.ToLower(strings.TrimSpace(sc.Parameters["driver"]))
	switch backend {
	case "cephfs":
		if driver == "ceph" || driver == "rbd" {
			return false
		}
		if driver == "cephfs" || storageClassSignalsCephFS(sc) {
			return true
		}
		return true
	case "ceph-rbd":
		if driver == "cephfs" || storageClassSignalsCephFS(sc) {
			return false
		}
		if driver == "ceph" || driver == "rbd" {
			return true
		}
		return true
	case "local":
		if driver == "cephfs" || storageClassSignalsCephFS(sc) {
			return false
		}
		return true
	}
	return true
}

func storageClassSignalsCephFS(sc storagev1.StorageClass) bool {
	if strings.TrimSpace(sc.Parameters["sharedFilesystemPath"]) != "" || strings.TrimSpace(sc.Parameters["sharedFilesystemSubvolumeGroup"]) != "" {
		return true
	}
	if strings.EqualFold(strings.TrimSpace(sc.Parameters["driver"]), "cephfs") {
		return true
	}
	return false
}

func hasCompleteCSISecretRef(params map[string]string, nameKey, namespaceKey string) bool {
	return strings.TrimSpace(params[nameKey]) != "" && strings.TrimSpace(params[namespaceKey]) != ""
}
