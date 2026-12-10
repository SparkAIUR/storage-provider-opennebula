package controller

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	datastoreSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/datastore"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	inventorycache "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/cache"
	"io"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"maps"
	"math"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	crlog "sigs.k8s.io/controller-runtime/pkg/log"
	"slices"
	"strconv"
	"strings"
)

func (s *Syncer) reconcileBenchmarkRuns(ctx context.Context, discovered map[int]datastoreSchema.Datastore, scs []storagev1.StorageClass) error {
	var runList inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunList
	if err := s.apiReader.List(ctx, &runList); err != nil {
		return err
	}
	s.reconcileBenchmarkRunList(ctx, runList.Items, discovered, scs)
	return nil
}

func (s *Syncer) reconcileBenchmarkRunsAndSummarize(ctx context.Context, discovered map[int]datastoreSchema.Datastore, scs []storagev1.StorageClass) (map[int]*latestBenchmarkResult, error) {
	var reader ctrlclient.Reader = s.client
	if reader == nil {
		reader = s.apiReader
	}
	var runList inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunList
	if err := reader.List(ctx, &runList); err != nil {
		return nil, err
	}
	anyActive := s.reconcileBenchmarkRunList(ctx, runList.Items, discovered, scs)
	if anyActive {
		refreshReader := s.apiReader
		if refreshReader == nil {
			refreshReader = s.client
		}
		var refreshed inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunList
		if err := refreshReader.List(ctx, &refreshed); err != nil {
			return summarizeLatestBenchmarkResults(runList.Items), err
		}
		runList = refreshed
	}
	return summarizeLatestBenchmarkResults(runList.Items), nil
}

func (s *Syncer) reconcileBenchmarkRunList(ctx context.Context, items []inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, discovered map[int]datastoreSchema.Datastore, scs []storagev1.StorageClass) bool {
	var children map[string][]ctrlclient.Object
	var discoveryErr error
	discoveryDone := false
	anyActive := false
	for _, item := range items {
		var err error
		if !strings.EqualFold(item.Name, "auto") && !hasString(item.Finalizers, benchmarkAutoHandoff) &&
			(!item.DeletionTimestamp.IsZero() || item.Generation != item.Status.ObservedGeneration || !isTerminalValidationPhase(item.Status.Phase)) {
			anyActive = true
			if !discoveryDone {
				children, discoveryErr = s.listBenchmarkChildren(ctx)
				discoveryDone = true
			}
			err = discoveryErr
		} else if strings.EqualFold(item.Name, "auto") || hasString(item.Finalizers, benchmarkAutoHandoff) {
			anyActive = true
		}
		if err == nil {
			err = s.reconcileBenchmarkRun(ctx, item, discovered, scs, children[item.Name])
		}
		var pending *benchmarkPVCDeleteDenied
		var ownership *benchmarkOwnershipUnverified
		if errors.As(err, &pending) || errors.As(err, &ownership) ||
			errors.Is(err, opennebula.ErrCephFSInventoryValidationDisabled) || errors.Is(err, errValidationAllocationUnsettled) {
			err = errors.Join(err, s.setBenchmarkCleanupMessage(ctx, &item, err.Error()))
		} else if err == nil && strings.Contains(item.Status.Message, inventoryv1alpha1.BenchmarkCleanupPendingSeparator) {
			err = s.setBenchmarkCleanupMessage(ctx, &item, "")
		}
		if err != nil {
			crlog.FromContext(ctx).Error(err, "Reconcile benchmark run", "benchmarkRun", item.Name, "runUID", item.UID)
		}
	}
	return anyActive
}

func (s *Syncer) reconcileBenchmarkRun(ctx context.Context, item inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, discovered map[int]datastoreSchema.Datastore, scs []storagev1.StorageClass, children []ctrlclient.Object) error {
	if strings.EqualFold(item.Name, "auto") {
		return s.expandAutoBenchmarkRun(ctx, &item)
	}
	if item.UID == "" {
		return fmt.Errorf("benchmark run %s has no Kubernetes UID", item.Name)
	}
	if hasString(item.Finalizers, benchmarkAutoHandoff) {
		return s.reconcileHeldAutoBenchmark(ctx, &item)
	}
	current := item.DeepCopy()
	previous := item
	if item.Status.ObservedGeneration > 0 {
		previous.Generation = item.Status.ObservedGeneration
	}
	previous.Spec.DatastoreID = item.Status.DatastoreID
	if !item.DeletionTimestamp.IsZero() {
		if err := s.cleanupBenchmarkRunChildren(ctx, &item, &previous, children); err != nil {
			return err
		}
		if hasString(current.Finalizers, benchmarkFinalizer) {
			before := current.DeepCopy()
			current.Finalizers = removeString(current.Finalizers, benchmarkFinalizer)
			if err := s.patchObjectMergeOptimistic(ctx, current, before); err != nil {
				return err
			}
		}
		return nil
	}
	datastoreID := ptr.Deref(item.Spec.DatastoreID, -1)
	if datastoreID < 0 {
		if err := s.cleanupBenchmarkRunChildren(ctx, &item, &previous, children); err != nil {
			return err
		}
		return s.recordRejectedBenchmark(ctx, &item, "benchmark runs require a nonnegative spec.datastoreID")
	}
	if !hasString(current.Finalizers, benchmarkFinalizer) {
		before := current.DeepCopy()
		current.Finalizers = append(current.Finalizers, benchmarkFinalizer)
		if err := s.patchObjectMergeOptimistic(ctx, current, before); err != nil {
			return err
		}
		item = *current.DeepCopy()
	}
	ds, verified := discovered[datastoreID]
	datastoreName, backend := current.Status.DatastoreName, current.Status.Backend
	if verified {
		datastoreName, backend = ds.Name, normalizeDatastoreBackend(ds)
	}

	resolved := s.resolveBenchmarkRun(item, backend)
	jobName := inventoryv1alpha1.BenchmarkResourceName(benchmarkJobPrefix, resolved)
	pvcName := inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, resolved)

	if current.Status.ObservedGeneration != resolved.Generation {
		if err := s.cleanupBenchmarkResources(ctx, &previous, current.Status.JobName, current.Status.PVCName); err != nil {
			return err
		}
	}
	if current.Status.ObservedGeneration == resolved.Generation && isTerminalValidationPhase(current.Status.Phase) {
		if strings.Contains(current.Status.Message, historicalValidationMessage) {
			return nil
		}
		return s.cleanupBenchmarkResources(ctx, &resolved, jobName, pvcName)
	}
	if err := s.cleanupUnrecordedBenchmarkResources(ctx, &resolved, children, jobName, pvcName); err != nil {
		return err
	}
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: s.namespace, Name: jobName}}
	jobExists, jobErr := s.readBenchmarkResource(ctx, &resolved, job)
	terminal := validationJobTerminalCondition(job)
	succeeded := terminal != nil && terminal.Type == batchv1.JobComplete
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: s.namespace, Name: pvcName}}
	pvcExists, pvcErr := s.readBenchmarkResource(ctx, &resolved, pvc)
	if jobErr == nil && !jobExists && current.Status.ObservedGeneration == resolved.Generation &&
		current.Status.JobName == jobName && current.Status.PVCName == pvcName &&
		current.Status.StartedAt != nil && !current.Status.StartedAt.IsZero() &&
		recordedBenchmarkDatastoreMatches(current) {
		message, pending, hasPending := strings.Cut(current.Status.Message, inventoryv1alpha1.BenchmarkCleanupPendingSeparator)
		if message == inventoryv1alpha1.BenchmarkMissingJobHoldMessage &&
			current.Status.Summary == inventoryv1alpha1.BenchmarkHeldDisplay {
			return pvcErr
		}
		current.Status.Message = inventoryv1alpha1.BenchmarkMissingJobHoldMessage
		if hasPending {
			current.Status.Message += inventoryv1alpha1.BenchmarkCleanupPendingSeparator + pending
		}
		current.Status.Summary = inventoryv1alpha1.BenchmarkHeldDisplay
		return errors.Join(pvcErr, s.patchStatusMergeOptimistic(ctx, current, &item))
	}
	err := errors.Join(jobErr, pvcErr)
	if err != nil {
		var ownership *benchmarkOwnershipUnverified
		if jobExists && succeeded && !errors.As(err, &ownership) {
			return s.recordBenchmarkBackingWait(ctx, current, &item, err)
		}
		return err
	}
	held := jobExists && validationJobHeld(job, pvc)
	var expectedJob *batchv1.Job
	if !jobExists || held {
		expectedJob, err = s.buildBenchmarkJob(&resolved, jobName, pvcName)
		if err != nil {
			return s.recordBenchmarkBackingWait(ctx, current, &item, err)
		}
	}
	admit := func(claim *corev1.PersistentVolumeClaim, checkStorage func(opennebula.Datastore) error) (bool, error) {
		fresh, message, err := s.admitBenchmarkWrite(ctx, &item, claim, checkStorage)
		if !held && errors.Is(err, opennebula.ErrCephFSInventoryValidationDisabled) {
			return false, s.recordBenchmarkBackingWait(ctx, current, &item, err)
		}
		if err != nil {
			return false, err
		}
		if message == "" {
			datastoreName, backend = fresh.Name, datastoreCRDBackend(fresh)
			resolved = s.resolveBenchmarkRun(item, backend)
			return true, nil
		}
		if held {
			return false, errors.New(message)
		}
		now := metav1.Now()
		current.Status = inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{
			ObservedGeneration: resolved.Generation,
			Phase:              inventoryv1alpha1.ValidationPhaseFailed,
			DatastoreID:        ptr.To(datastoreID),
			DatastoreName:      datastoreName,
			Backend:            backend,
			JobName:            jobName,
			PVCName:            pvcName,
			CompletedAt:        &now,
			Summary:            "-",
			Message:            message,
		}
		if err := s.patchStatusMergeOptimistic(ctx, current, item.DeepCopy()); err != nil {
			return false, err
		}
		return false, s.cleanupBenchmarkResources(ctx, &resolved, jobName, pvcName)
	}

	if !pvcExists && !jobExists {
		var class *storagev1.StorageClass
		if name := resolved.Spec.StorageClassName; strings.TrimSpace(name) != "" {
			var err error
			class, err = s.readValidationStorageClass(ctx, name, datastoreID)
			if err != nil {
				return s.recordBenchmarkBackingWait(ctx, current, &item, err)
			}
		} else if len(scs) == 0 {
			if backend == "cephfs" {
				return s.recordBenchmarkBackingWait(ctx, current, &item, opennebula.ErrCephFSInventoryValidationDisabled)
			}
			return s.recordBenchmarkBackingWait(ctx, current, &item, noImmediateBenchmarkClass(datastoreID))
		}
		var classErr error
		admitted, err := admit(nil, func(datastore opennebula.Datastore) error {
			if class == nil {
				class = s.defaultBenchmarkStorageClass(scs, datastore)
				if class == nil {
					classErr = noImmediateBenchmarkClass(datastoreID)
					return classErr
				}
			}
			classErr = s.recheckValidationStorageClass(ctx, class, datastore)
			return classErr
		})
		if classErr != nil {
			return s.recordBenchmarkBackingWait(ctx, current, &item, classErr)
		}
		if err != nil {
			return err
		}
		if !admitted {
			return nil
		}
		resolved.Spec.StorageClassName = class.Name
		pvcObj, buildErr := s.buildBenchmarkPVC(&resolved, backend, pvcName)
		if buildErr != nil {
			now := metav1.Now()
			current.Status = inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{
				ObservedGeneration: resolved.Generation,
				Phase:              inventoryv1alpha1.ValidationPhaseFailed,
				DatastoreID:        ptr.To(datastoreID),
				DatastoreName:      datastoreName,
				Backend:            backend,
				JobName:            jobName,
				PVCName:            pvcName,
				CompletedAt:        &now,
				Message:            buildErr.Error(),
			}
			if err := s.patchStatusMergeOptimistic(ctx, current, item.DeepCopy()); err != nil {
				return err
			}
			return nil
		}
		if err := s.client.Create(ctx, pvcObj); err != nil {
			return err
		}
		pvc = pvcObj
	}

	if !jobExists {
		if err := requireUnpinnedValidationClaim(pvc); err != nil {
			return err
		}
	}
	if !jobExists || held {
		backing, backingName, proofErr := s.boundValidationDatastore(ctx, pvc, datastoreID)
		if proofErr != nil {
			if held {
				return proofErr
			}
			return s.recordBenchmarkBackingWait(ctx, current, &item, proofErr)
		}
		admitted, err := admit(pvc, nil)
		if err != nil {
			return err
		}
		if !admitted {
			return nil
		}
		if err := s.recheckValidationBacking(ctx, pvc, backing); err != nil {
			if held {
				return err
			}
			return s.recordBenchmarkBackingWait(ctx, current, &item, err)
		}
		if err := s.startValidationJob(ctx, job, expectedJob, !jobExists, pvc, backing, resolved.Generation, func() error {
			if err := s.verifyDisposableValidationBacking(ctx, pvc, backing, datastoreID); err != nil {
				return err
			}
			_, message, err := s.admitBenchmarkWrite(ctx, &item, pvc, nil)
			if err != nil {
				return err
			}
			if message != "" {
				return errors.New(message)
			}
			if err := s.recheckValidationClaimBacking(ctx, pvc, backing); err != nil {
				return err
			}
			return s.verifyBenchmarkRun(ctx, &resolved)
		}); err != nil {
			return err
		}
		now := metav1.Now()
		current.Status = inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{
			ObservedGeneration: resolved.Generation,
			Phase:              inventoryv1alpha1.ValidationPhaseRunning,
			DatastoreID:        ptr.To(datastoreID),
			DatastoreName:      datastoreName,
			Backend:            backend,
			JobName:            jobName,
			PVCName:            pvcName,
			StartedAt:          &now,
			Message:            "benchmark job created",
		}
		current.Status.SelectedDatastoreID = ptr.To(datastoreID)
		current.Status.SelectedDatastoreName = backingName
		if err := s.patchStatusMergeOptimistic(ctx, current, item.DeepCopy()); err != nil {
			return err
		}
		return nil
	}

	if pvcExists {
		if err := s.confirmValidationJobStart(ctx, job, pvc); err != nil {
			return err
		}
	}
	if pvcExists && !succeeded {
		if err := s.checkExistingValidationBacking(ctx, pvc); err != nil {
			return s.recordBenchmarkBackingWait(ctx, current, &item, err)
		}
	}
	nextStatus := current.Status
	if nextStatus.ObservedGeneration != resolved.Generation || nextStatus.JobName != jobName ||
		nextStatus.DatastoreID == nil || *nextStatus.DatastoreID != datastoreID {
		nextStatus = inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{}
	}
	nextStatus.ObservedGeneration = resolved.Generation
	nextStatus.DatastoreID = ptr.To(datastoreID)
	nextStatus.DatastoreName = datastoreName
	nextStatus.SelectedDatastoreID = nil
	nextStatus.SelectedDatastoreName = ""
	nextStatus.Backend = backend
	nextStatus.JobName = jobName
	nextStatus.PVCName = pvcName
	if nextStatus.StartedAt == nil {
		now := metav1.Now()
		nextStatus.StartedAt = &now
	}
	nextStatus.Phase = inventoryv1alpha1.ValidationPhaseRunning
	nextStatus.Message = "benchmark job is running"
	nextStatus.Summary = "-"

	if succeeded {
		if !pvcExists || !validationJobOwnsClaimBinding(job, pvc) {
			return s.recordBenchmarkBackingWait(ctx, current, &item, fmt.Errorf("successful Job %s does not identify its exact PVC", job.Name))
		}
		attempt, err := s.validationResultPod(ctx, job, corev1.PodSucceeded, pvc)
		if err != nil {
			return s.recordBenchmarkBackingWait(ctx, current, &item, err)
		}
		body, logErr, err := s.validationJobLogs(ctx, attempt, pvc.Name, nil)
		if err != nil {
			return s.recordBenchmarkBackingWait(ctx, current, &item, err)
		}
		name, err := s.verifyValidationResultBacking(ctx, job, pvc, datastoreID)
		if err != nil {
			return s.recordBenchmarkBackingWait(ctx, current, &item, err)
		}
		nextStatus.SelectedDatastoreID = ptr.To(datastoreID)
		nextStatus.SelectedDatastoreName = name
		now := metav1.Now()
		nextStatus.CompletedAt = &now
		nextStatus.Phase = inventoryv1alpha1.ValidationPhaseSucceeded
		nextStatus.Message = "benchmark completed successfully"
		nextStatus.Result = inventoryv1alpha1.ValidationResult{}
		nextStatus.FailureLog = ""
		var p99Nanoseconds *float64
		err = logErr
		if err == nil {
			nextStatus.Result, p99Nanoseconds, err = parseFIOResult(body)
		}
		if err == nil {
			result := nextStatus.Result
			nextStatus.Summary = fioMetricsDisplay(result, "first-job read p99")
			if thresholdErr := benchmarkThresholdFailure(result, p99Nanoseconds, resolved.Spec.Thresholds); thresholdErr != "" {
				nextStatus.Phase = inventoryv1alpha1.ValidationPhaseFailed
				nextStatus.Message = thresholdErr
			}
		} else {
			nextStatus.Message = "benchmark completed but successful fio metrics are unavailable: " + err.Error()
			nextStatus.FailureLog = validationLogExcerpt(body)
			if resolved.Spec.Thresholds != (inventoryv1alpha1.BenchmarkThresholds{}) {
				nextStatus.Phase = inventoryv1alpha1.ValidationPhaseFailed
			}
		}
		current.Status = nextStatus
		if err := s.patchStatusMergeOptimistic(ctx, current, item.DeepCopy()); err != nil {
			return err
		}
		return s.cleanupBenchmarkResources(ctx, &resolved, jobName, pvcName)
	}
	if terminal != nil && terminal.Type == batchv1.JobFailed {
		if !pvcExists || !validationJobOwnsClaimBinding(job, pvc) {
			return s.recordBenchmarkBackingWait(ctx, current, &item, fmt.Errorf("failed Job %s does not identify its exact PVC", job.Name))
		}
		now := metav1.Now()
		nextStatus.CompletedAt = &now
		nextStatus.Phase = inventoryv1alpha1.ValidationPhaseFailed
		nextStatus.Message = "benchmark failed"
		nextStatus.Result = inventoryv1alpha1.ValidationResult{}
		attempt, err := s.validationResultPod(ctx, job, corev1.PodFailed, pvc)
		if err != nil {
			return s.recordBenchmarkBackingWait(ctx, current, &item, err)
		}
		nextStatus.FailureLog = ""
		if attempt != nil {
			body, logErr, err := s.validationJobLogs(ctx, attempt, pvc.Name, int64Ptr(80))
			if err != nil {
				return s.recordBenchmarkBackingWait(ctx, current, &item, err)
			}
			nextStatus.FailureLog = validationLogExcerpt(body)
			if logErr != nil {
				nextStatus.FailureLog = logErr.Error()
			}
		}
		if _, err := s.verifyValidationResultBacking(ctx, job, pvc, datastoreID); err != nil {
			return s.recordBenchmarkBackingWait(ctx, current, &item, err)
		}
		current.Status = nextStatus
		if err := s.patchStatusMergeOptimistic(ctx, current, item.DeepCopy()); err != nil {
			return err
		}
		return s.cleanupBenchmarkResources(ctx, &resolved, jobName, pvcName)
	}

	current.Status = nextStatus
	if err := s.patchStatusMergeOptimistic(ctx, current, item.DeepCopy()); err != nil {
		return err
	}
	return nil
}

func (s *Syncer) recordRejectedBenchmark(ctx context.Context, item *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, message string) error {
	current := item.DeepCopy()
	current.Status = inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{
		ObservedGeneration: item.Generation,
		Phase:              inventoryv1alpha1.ValidationPhaseFailed,
		DatastoreID:        item.Spec.DatastoreID,
		Message:            message,
	}
	if apiequality.Semantic.DeepEqual(item.Status, current.Status) {
		return nil
	}
	return s.patchStatusMergeOptimistic(ctx, current, item)
}

func (s *Syncer) resolveBenchmarkRun(item inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, backend string) inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun {
	resolved := *item.DeepCopy()
	applyBenchmarkFIOProfileDefaults(&resolved)
	inventoryv1alpha1.DefaultBenchmarkClaimTemplate(&resolved.Spec, backend)
	if strings.TrimSpace(resolved.Spec.Image) == "" {
		resolved.Spec.Image = s.defaultValidationImage
	}
	if resolved.Spec.ImagePullPolicy == "" {
		resolved.Spec.ImagePullPolicy = defaultValidationImagePullPolicy
	}
	if resolved.Spec.ActiveDeadlineSeconds == nil {
		resolved.Spec.ActiveDeadlineSeconds = int64Ptr(defaultValidationActiveDeadlineSeconds)
	}
	return resolved
}

func applyBenchmarkFIOProfileDefaults(run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) {
	switch strings.ToLower(strings.TrimSpace(run.Spec.Profile)) {
	case "latency":
		if len(run.Spec.FioArgs) == 0 {
			run.Spec.FioArgs = []string{"--name=latency", "--filename=/data/validation.bin", "--rw=randread", "--bs=4k", "--size=256Mi", "--iodepth=1", "--runtime=60", "--time_based"}
		}
	case "throughput":
		if len(run.Spec.FioArgs) == 0 {
			run.Spec.FioArgs = []string{"--name=throughput", "--filename=/data/validation.bin", "--rw=read", "--bs=1M", "--size=1Gi", "--iodepth=32", "--runtime=60", "--time_based"}
		}
	case "metadata":
		if len(run.Spec.FioArgs) == 0 {
			run.Spec.FioArgs = []string{"--name=metadata", "--directory=/data", "--rw=randrw", "--bs=4k", "--nrfiles=1024", "--filesize=64k", "--iodepth=16", "--runtime=60", "--time_based"}
		}
	case "rwx-contention":
		if len(run.Spec.FioArgs) == 0 {
			run.Spec.FioArgs = []string{"--name=rwx-contention", "--filename=/data/validation.bin", "--rw=randrw", "--bs=4k", "--size=512Mi", "--iodepth=16", "--runtime=60", "--time_based"}
		}
	}
}

func (s *Syncer) loadLatestBenchmarkResults(ctx context.Context) (map[int]*latestBenchmarkResult, error) {
	var runList inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunList
	if err := s.apiReader.List(ctx, &runList); err != nil {
		return nil, err
	}
	return summarizeLatestBenchmarkResults(runList.Items), nil
}

func summarizeLatestBenchmarkResults(items []inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) map[int]*latestBenchmarkResult {
	results := make(map[int]*latestBenchmarkResult)
	for i := range items {
		run := items[i]
		if run.Status.Phase != inventoryv1alpha1.ValidationPhaseSucceeded ||
			strings.Contains(run.Status.Message, historicalValidationMessage) ||
			run.Status.ObservedGeneration != run.Generation || run.Spec.DatastoreID == nil ||
			!ptr.Equal(run.Status.DatastoreID, run.Spec.DatastoreID) ||
			!ptr.Equal(run.Status.SelectedDatastoreID, run.Spec.DatastoreID) {
			continue
		}
		datastoreID := *run.Status.SelectedDatastoreID
		existing, ok := results[datastoreID]
		if !ok || benchmarkCompletedAfter(run.Status.CompletedAt, existing.Status.CompletedAt) {
			statusCopy := run.Status
			results[datastoreID] = &latestBenchmarkResult{
				RunName: run.Name,
				Status:  statusCopy,
			}
		}
	}
	return results
}

func (s *Syncer) reconcileValidation(ctx context.Context, ds *inventoryv1alpha1.OpenNebulaDatastore) error {
	nonce := ds.Spec.Validation.RunNonce
	id := ds.Spec.Discovery.OpenNebulaDatastoreID
	if ds.Spec.Validation.Mode != inventoryv1alpha1.DatastoreValidationModeManual ||
		strings.TrimSpace(nonce) == "" || ds.UID == "" {
		return nil
	}
	jobName := inventoryv1alpha1.ValidationResourceName(validationJobPrefix, ds.Name, nonce)
	pvcName := inventoryv1alpha1.ValidationResourceName(validationPVCPrefix, ds.Name, nonce)
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: jobName, Namespace: s.namespace}}
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: pvcName, Namespace: s.namespace}}
	if nonce == ds.Status.Validation.LastRunNonce && isTerminalValidationPhase(ds.Status.Validation.Phase) {
		if strings.Contains(ds.Status.Validation.Message, historicalValidationMessage) {
			return nil
		}
		return s.cleanupManualValidation(ctx, ds, job, pvc)
	}
	if id == nil {
		return nil
	}
	recordWait := func(reason error) error {
		status := &ds.Status.Validation
		message := "validation waiting for datastore verification: " + reason.Error()
		if status.LastRunNonce == nonce && status.Phase == inventoryv1alpha1.ValidationPhaseRunning && status.Message == message {
			return nil
		}
		var startedAt *metav1.Time
		if status.LastRunNonce == nonce && status.JobName == jobName {
			startedAt = status.LastRunTime
		}
		*status = inventoryv1alpha1.OpenNebulaDatastoreValidationStatus{
			LastRunTime:  startedAt,
			LastRunNonce: nonce, Phase: inventoryv1alpha1.ValidationPhaseRunning, JobName: jobName, Message: message,
		}
		return s.client.Status().Update(ctx, ds)
	}
	admit := func(claim *corev1.PersistentVolumeClaim, checkStorage func(opennebula.Datastore) error) error {
		_, _, message, err := s.verifyValidationDatastore(ctx, *id, checkStorage)
		if err != nil {
			return err
		}
		if message != "" {
			return errors.New(message)
		}
		if claim != nil {
			if err := s.verifyValidationClaim(ctx, claim); err != nil {
				return err
			}
		}
		_, err = inventorycache.ReadValidationDatastore(ctx, s.apiReader, *id, ds)
		return err
	}
	recordStarted := func() error {
		now := metav1.Now()
		ds.Status.Validation = inventoryv1alpha1.OpenNebulaDatastoreValidationStatus{
			LastRunTime: &now, LastRunNonce: nonce, Phase: inventoryv1alpha1.ValidationPhaseRunning,
			JobName: jobName, Message: "validation job created",
		}
		return s.client.Status().Update(ctx, ds)
	}
	jobErr := s.apiReader.Get(ctx, ctrlclient.ObjectKeyFromObject(job), job)
	createJob := apierrors.IsNotFound(jobErr)
	if jobErr != nil && !createJob {
		return jobErr
	}
	terminal := validationJobTerminalCondition(job)
	succeeded := terminal != nil && terminal.Type == batchv1.JobComplete
	start := &ds.Status.Validation
	if createJob && start.LastRunNonce == nonce && start.JobName == jobName &&
		start.LastRunTime != nil && !start.LastRunTime.IsZero() {
		before := ds.DeepCopy().Status
		start.Message = manualValidationMissingJobMessage
		refreshValidationDisplay(&ds.Status)
		meta.SetStatusCondition(&ds.Status.Conditions, datastoreValidationCondition(ds, ds.Status.Backend, *start))
		if apiequality.Semantic.DeepEqual(before, ds.Status) {
			return nil
		}
		return s.client.Status().Update(ctx, ds)
	}
	pvcErr := s.apiReader.Get(ctx, ctrlclient.ObjectKeyFromObject(pvc), pvc)
	missingClaim := apierrors.IsNotFound(pvcErr)
	held := jobErr == nil && validationJobHeld(job, pvc)
	if missingClaim && jobErr == nil {
		if held {
			return fmt.Errorf("held validation Job %s has no current request claim", jobName)
		}
		return recordWait(fmt.Errorf("validation Job %s has no observed PVC", jobName))
	}
	if pvcErr != nil && !missingClaim {
		if jobErr == nil && succeeded {
			return recordWait(pvcErr)
		}
		return pvcErr
	}
	var expectedJob *batchv1.Job
	if createJob || held {
		var err error
		expectedJob, err = s.buildValidationJob(ds, jobName, pvcName)
		if err != nil {
			return recordWait(err)
		}
	}
	if missingClaim {
		pvcObj, err := s.buildValidationPVC(ds, pvcName)
		if err != nil {
			return recordWait(err)
		}
		class, err := s.readValidationStorageClass(ctx, ptr.Deref(pvcObj.Spec.StorageClassName, ""), *id)
		if err != nil {
			return recordWait(err)
		}
		if err := admit(nil, func(datastore opennebula.Datastore) error {
			return s.recheckValidationStorageClass(ctx, class, datastore)
		}); err != nil {
			return recordWait(err)
		}
		if err := s.client.Create(ctx, pvcObj); err != nil {
			return err
		}
		pvc = pvcObj
	}
	if createJob {
		if err := requireUnpinnedValidationClaim(pvc); err != nil {
			return err
		}
	}
	if createJob || held {
		if !validationClaimMatches(pvc, manualValidationRequest(ds), *id, pvcName) {
			if held {
				return fmt.Errorf("held validation Job %s has no current request claim", jobName)
			}
			return recordWait(fmt.Errorf("PVC %s/%s is not controlled by OpenNebulaDatastore %s", pvc.Namespace, pvc.Name, ds.Name))
		}
		if err := inventoryv1alpha1.CheckManualValidationClaimTemplate(ds, pvc); err != nil {
			if held {
				return err
			}
			return recordWait(err)
		}
		backing, _, err := s.boundValidationDatastore(ctx, pvc, *id)
		if err != nil {
			if held {
				return err
			}
			return recordWait(err)
		}
		if err := admit(pvc, nil); err != nil {
			if held {
				return err
			}
			return recordWait(err)
		}
		if err := s.recheckValidationBacking(ctx, pvc, backing); err != nil {
			if held {
				return err
			}
			return recordWait(err)
		}
		if err := s.startValidationJob(ctx, job, expectedJob, createJob, pvc, backing, ds.Generation, func() error {
			if err := s.verifyDisposableValidationBacking(ctx, pvc, backing, *id); err != nil {
				return err
			}
			if err := admit(pvc, nil); err != nil {
				return err
			}
			if err := s.recheckValidationClaimBacking(ctx, pvc, backing); err != nil {
				return err
			}
			current, err := inventorycache.ReadValidationDatastore(ctx, s.apiReader, *id, ds)
			if err != nil {
				return err
			}
			if current.Spec.Validation.Mode != inventoryv1alpha1.DatastoreValidationModeManual ||
				manualValidationRequest(current) != manualValidationRequest(ds) {
				return fmt.Errorf("manual validation request changed before fio start")
			}
			return inventoryv1alpha1.CheckManualValidationClaimTemplate(current, pvc)
		}); err != nil {
			return err
		}
		return recordStarted()
	}
	owned := manualValidationOwnsResource(ds, job) && manualValidationOwnsResource(ds, pvc)
	if !owned || !validationJobOwnsClaimBinding(job, pvc) {
		return recordWait(fmt.Errorf("validation Job %s and PVC %s cannot be tied to this run; resources retained for operator verification", job.Name, pvc.Name))
	}
	if err := s.confirmValidationJobStart(ctx, job, pvc); err != nil {
		return err
	}
	if !succeeded {
		if err := s.checkExistingValidationBacking(ctx, pvc); err != nil {
			return recordWait(err)
		}
	}
	if terminal == nil {
		if authorization := job.Annotations[validationStartAuthorized]; authorization != "" && authorization == string(job.UID) &&
			(ds.Status.Validation.LastRunNonce != nonce || ds.Status.Validation.LastRunTime == nil) {
			return recordStarted()
		}
		return nil
	}

	now := metav1.Now()
	status := ds.Status.Validation
	status.LastCompletedTime = &now
	status.LastRunNonce = nonce
	status.Result = inventoryv1alpha1.ValidationResult{}
	status.Phase = inventoryv1alpha1.ValidationPhaseFailed
	status.Message = "validation failed"
	summary := ""
	if succeeded {
		attempt, err := s.validationResultPod(ctx, job, corev1.PodSucceeded, pvc)
		if err != nil {
			return recordWait(err)
		}
		body, logErr, err := s.validationJobLogs(ctx, attempt, pvc.Name, nil)
		if err != nil {
			return recordWait(err)
		}
		status.Phase = inventoryv1alpha1.ValidationPhaseSucceeded
		status.Message = "validation completed successfully"
		if logErr == nil {
			if result, _, err := parseFIOResult(body); err == nil {
				status.Result = result
				summary = fioMetricsDisplay(result, "first-job read p99")
			}
		}
	}
	if !succeeded {
		attempt, err := s.validationResultPod(ctx, job, corev1.PodFailed, pvc)
		if err != nil {
			return recordWait(err)
		}
		if attempt != nil {
			if err := s.recheckValidationResultPod(ctx, attempt, pvc.Name); err != nil {
				return recordWait(err)
			}
		}
	}
	if _, err := s.verifyValidationResultBacking(ctx, job, pvc, *id); err != nil {
		return recordWait(err)
	}
	ds.Status.Validation = status
	ds.Status.LastValidationSummary = summary
	refreshValidationDisplay(&ds.Status)
	if err := s.client.Status().Update(ctx, ds); err != nil {
		return err
	}
	return s.cleanupManualValidation(ctx, ds, job, pvc)
}

func manualValidationOwnsResource(ds *inventoryv1alpha1.OpenNebulaDatastore, object ctrlclient.Object) bool {
	if claim, ok := object.(*corev1.PersistentVolumeClaim); ok {
		nonce := ds.Spec.Validation.RunNonce
		return ds.Spec.Discovery.OpenNebulaDatastoreID != nil &&
			validationClaimMatches(claim, manualValidationRequest(ds), *ds.Spec.Discovery.OpenNebulaDatastoreID,
				inventoryv1alpha1.ValidationResourceName(validationPVCPrefix, ds.Name, nonce)) &&
			ptr.Deref(claim.Spec.StorageClassName, "") == ds.Spec.Validation.JobTemplate.StorageClassName
	}
	owner := validationDatastoreOwner(ds)
	ref := metav1.GetControllerOfNoCopy(object)
	return object.GetUID() != "" && ref != nil && ref.UID == owner.UID &&
		ref.Kind == owner.Kind && ref.Name == owner.Name && ref.APIVersion == owner.APIVersion
}

const historicalValidationMessage = ". Historical RC4 result without claim-specific backing proof. Job and claim retained for operator review."

func historicalValidationDisplay(phase, detail string) string {
	if detail == "" || detail == "-" {
		return "Historical " + phase
	}
	return "Historical " + phase + " (" + detail + ")"
}

func recordedBenchmarkDatastoreMatches(run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) bool {
	return ptr.Equal(run.Status.DatastoreID, run.Spec.DatastoreID) ||
		(run.Status.DatastoreID == nil && ptr.Deref(run.Spec.DatastoreID, -1) == 0)
}

func (s *Syncer) cleanupManualValidation(ctx context.Context, ds *inventoryv1alpha1.OpenNebulaDatastore, objects ...ctrlclient.Object) error {
	var owned []validationCleanupTarget
	for _, object := range objects {
		key := ctrlclient.ObjectKeyFromObject(object)
		if err := s.apiReader.Get(ctx, key, object); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return err
		}
		if !manualValidationOwnsResource(ds, object) {
			continue
		}
		if object.GetResourceVersion() == "" {
			return fmt.Errorf("manual validation resource %s has no resourceVersion for cleanup", key)
		}
		target, err := s.verifyValidationCleanupBacking(ctx, object)
		if err != nil {
			return err
		}
		owned = append(owned, target)
	}
	if err := s.verifyValidationCleanupReceipts(ctx, owned); err != nil {
		return err
	}
	for _, target := range owned {
		object := target.object
		key := ctrlclient.ObjectKeyFromObject(object)
		if err := s.recheckValidationCleanupBacking(ctx, target); err != nil {
			return err
		}
		if err := cleanupValidationResource(ctx, s.client, object); err != nil {
			if _, claim := object.(*corev1.PersistentVolumeClaim); claim && apierrors.IsForbidden(err) {
				return fmt.Errorf("manual cleanup required for validation PVC %s; have an authorized operator verify its request attribution to OpenNebulaDatastore %s (UID %s) and remove the exact claim: %w", key, ds.Name, ds.UID, err)
			}
			return fmt.Errorf("cleanup manual validation resource %s: %w", key, err)
		}
		if err := s.apiReader.Get(ctx, key, object); !apierrors.IsNotFound(err) {
			if err != nil {
				return err
			}
			return fmt.Errorf("manual validation resource %s still exists after deletion", key)
		}
	}
	return nil
}

func manualValidationRequest(ds *inventoryv1alpha1.OpenNebulaDatastore) inventoryv1alpha1.ValidationRequestIdentity {
	return inventoryv1alpha1.ValidationRequestIdentity{
		Kind: inventoryv1alpha1.ValidationDatastoreKind, Name: ds.Name, UID: ds.UID, Version: ds.Spec.Validation.RunNonce,
	}
}

func benchmarkValidationRequest(run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) inventoryv1alpha1.ValidationRequestIdentity {
	return inventoryv1alpha1.ValidationRequestIdentity{
		Kind: inventoryv1alpha1.ValidationBenchmarkKind, Name: run.Name, UID: run.UID, Version: strconv.FormatInt(run.Generation, 10),
	}
}

func validationClaimMatches(claim *corev1.PersistentVolumeClaim, request inventoryv1alpha1.ValidationRequestIdentity, datastore int, name string) bool {
	return claim.UID != "" && len(claim.OwnerReferences) == 0 && request.UID != "" && datastore >= 0 &&
		claim.Name == name && claim.Annotations[inventoryv1alpha1.ValidationClaimRequestAnnotation] == request.String() &&
		claim.Annotations[inventoryv1alpha1.ValidationClaimDatastoreAnnotation] == strconv.Itoa(datastore)
}

func validationDatastoreOwner(ds *inventoryv1alpha1.OpenNebulaDatastore) metav1.OwnerReference {
	return metav1.OwnerReference{
		APIVersion: inventoryv1alpha1.SchemeGroupVersion.String(), Kind: "OpenNebulaDatastore",
		Name: ds.Name, UID: ds.UID, Controller: ptr.To(true),
	}
}

func (s *Syncer) buildValidationPVC(ds *inventoryv1alpha1.OpenNebulaDatastore, pvcName string) (*corev1.PersistentVolumeClaim, error) {
	id := ds.Spec.Discovery.OpenNebulaDatastoreID
	if id == nil || *id < 0 {
		return nil, fmt.Errorf("validation claim requires a verified OpenNebula datastore ID")
	}
	size, accessModes, err := inventoryv1alpha1.ManualValidationClaimRequirements(ds)
	if err != nil {
		return nil, err
	}
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pvcName,
			Namespace: s.namespace,
			Annotations: map[string]string{
				inventoryv1alpha1.ValidationClaimDatastoreAnnotation: strconv.Itoa(*id),
				inventoryv1alpha1.ValidationClaimRequestAnnotation:   manualValidationRequest(ds).String(),
				validationStartBinding:                               validationPendingStart,
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      accessModes,
			StorageClassName: stringPtr(ds.Spec.Validation.JobTemplate.StorageClassName),
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: size,
				},
			},
		},
	}, nil
}

func (s *Syncer) buildBenchmarkPVC(run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, backend string, pvcName string) (*corev1.PersistentVolumeClaim, error) {
	id := ptr.Deref(run.Spec.DatastoreID, -1)
	if id < 0 {
		return nil, fmt.Errorf("benchmark claims require a nonnegative spec.datastoreID")
	}
	size, accessModes, err := inventoryv1alpha1.BenchmarkClaimRequirements(run.Spec, backend)
	if err != nil {
		return nil, err
	}
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pvcName,
			Namespace: s.namespace,
			Labels:    benchmarkResourceLabels(run),
			Annotations: map[string]string{
				inventoryv1alpha1.ValidationClaimDatastoreAnnotation: strconv.Itoa(id),
				inventoryv1alpha1.ValidationClaimRequestAnnotation:   benchmarkValidationRequest(run).String(),
				validationStartBinding:                               validationPendingStart,
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      accessModes,
			StorageClassName: stringPtr(run.Spec.StorageClassName),
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: size,
				},
			},
		},
	}, nil
}

type fioJobSpec struct {
	name                    string
	pvcName                 string
	labels                  map[string]string
	owner                   metav1.OwnerReference
	image                   string
	imagePullPolicy         corev1.PullPolicy
	fioArgs                 []string
	activeDeadlineSeconds   *int64
	ttlSecondsAfterFinished *int32
	nodeSelector            map[string]string
	tolerations             []corev1.Toleration
	resources               corev1.ResourceRequirements
}

func (s *Syncer) buildFIOJob(spec fioJobSpec) (*batchv1.Job, error) {
	image := spec.image
	if strings.TrimSpace(image) == "" {
		image = s.defaultValidationImage
	}
	policy := spec.imagePullPolicy
	if policy == "" {
		policy = defaultValidationImagePullPolicy
	}
	command, args, err := validationFIOInvocation(spec.fioArgs)
	if err != nil {
		return nil, err
	}
	var templateMeta metav1.ObjectMeta
	if spec.labels != nil {
		templateMeta.Labels = maps.Clone(spec.labels)
	}
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:            spec.name,
			Namespace:       s.namespace,
			Labels:          maps.Clone(spec.labels),
			OwnerReferences: []metav1.OwnerReference{spec.owner},
		},
		Spec: batchv1.JobSpec{
			ActiveDeadlineSeconds:   validationActiveDeadlineSeconds(spec.activeDeadlineSeconds),
			TTLSecondsAfterFinished: spec.ttlSecondsAfterFinished,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: templateMeta,
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					NodeSelector:  spec.nodeSelector,
					Tolerations:   spec.tolerations,
					Containers: []corev1.Container{{
						Name:            "fio",
						Image:           image,
						ImagePullPolicy: policy,
						Command:         command,
						Args:            args,
						Resources:       spec.resources,
						VolumeMounts: []corev1.VolumeMount{{
							Name:      "data",
							MountPath: "/data",
						}},
					}},
					Volumes: []corev1.Volume{{
						Name: "data",
						VolumeSource: corev1.VolumeSource{
							PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
								ClaimName: spec.pvcName,
							},
						},
					}},
				},
			},
		},
	}, nil
}

func (s *Syncer) buildValidationJob(ds *inventoryv1alpha1.OpenNebulaDatastore, jobName, pvcName string) (*batchv1.Job, error) {
	tpl := ds.Spec.Validation.JobTemplate
	return s.buildFIOJob(fioJobSpec{
		name:                    jobName,
		pvcName:                 pvcName,
		owner:                   validationDatastoreOwner(ds),
		image:                   tpl.Image,
		imagePullPolicy:         tpl.ImagePullPolicy,
		fioArgs:                 tpl.FioArgs,
		activeDeadlineSeconds:   tpl.ActiveDeadlineSeconds,
		ttlSecondsAfterFinished: tpl.TTLSecondsAfterFinished,
		nodeSelector:            tpl.NodeSelector,
		tolerations:             tpl.Tolerations,
		resources:               tpl.Resources,
	})
}

func (s *Syncer) buildBenchmarkJob(run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, jobName, pvcName string) (*batchv1.Job, error) {
	return s.buildFIOJob(fioJobSpec{
		name:                    jobName,
		pvcName:                 pvcName,
		labels:                  benchmarkResourceLabels(run),
		owner:                   benchmarkRunOwner(run),
		image:                   run.Spec.Image,
		imagePullPolicy:         run.Spec.ImagePullPolicy,
		fioArgs:                 run.Spec.FioArgs,
		activeDeadlineSeconds:   run.Spec.ActiveDeadlineSeconds,
		ttlSecondsAfterFinished: run.Spec.TTLSecondsAfterFinished,
		nodeSelector:            run.Spec.NodeSelector,
		tolerations:             run.Spec.Tolerations,
		resources:               run.Spec.Resources,
	})
}

func validationJobTerminalCondition(job *batchv1.Job) *batchv1.JobCondition {
	if !job.DeletionTimestamp.IsZero() || job.Status.Active != 0 ||
		ptr.Deref(job.Status.Ready, 0) != 0 || ptr.Deref(job.Status.Terminating, 0) != 0 {
		return nil
	}
	var terminal *batchv1.JobCondition
	failureTarget := false
	for i := range job.Status.Conditions {
		condition := &job.Status.Conditions[i]
		if condition.Status != corev1.ConditionTrue {
			continue
		}
		switch condition.Type {
		case batchv1.JobFailureTarget:
			failureTarget = true
		case batchv1.JobComplete, batchv1.JobFailed:
			if terminal != nil {
				return nil
			}
			terminal = condition
		}
	}
	if failureTarget && terminal != nil && terminal.Type == batchv1.JobComplete {
		return nil
	}
	return terminal
}

func (s *Syncer) validationJobLogs(ctx context.Context, attempt *corev1.Pod, claimName string, tail *int64) (body []byte, logErr, proofErr error) {
	if err := s.recheckValidationResultPod(ctx, attempt, claimName); err != nil {
		return nil, nil, err
	}
	req := s.kube.CoreV1().Pods(attempt.Namespace).GetLogs(attempt.Name, &corev1.PodLogOptions{Container: "fio", TailLines: tail})
	stream, logErr := req.Stream(ctx)
	if logErr == nil {
		body, logErr = io.ReadAll(stream)
		_ = stream.Close()
	}
	if err := s.recheckValidationResultPod(ctx, attempt, claimName); err != nil {
		return nil, nil, err
	}
	return body, logErr, nil
}

func (s *Syncer) recheckValidationResultPod(ctx context.Context, attempt *corev1.Pod, claimName string) error {
	live, err := s.kube.CoreV1().Pods(attempt.Namespace).Get(ctx, attempt.Name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("recheck validation result Pod %s: %w", attempt.Name, err)
	}
	if live.UID != attempt.UID || live.Name != attempt.Name || live.Namespace != attempt.Namespace ||
		live.Status.Phase != attempt.Status.Phase || !live.DeletionTimestamp.IsZero() ||
		!apiequality.Semantic.DeepEqual(metav1.GetControllerOfNoCopy(live), metav1.GetControllerOfNoCopy(attempt)) {
		return fmt.Errorf("validation result Pod %s identity changed", attempt.Name)
	}
	actual, err := verifiedFIOContainer(&live.Spec, claimName)
	if err != nil {
		return fmt.Errorf("recheck validation result Pod %s: %w", attempt.Name, err)
	}
	expected := &attempt.Spec.Containers[0]
	if actual.Image != expected.Image || !slices.Equal(actual.Args, expected.Args) {
		return fmt.Errorf("validation result Pod %s differs from the verified fio invocation", attempt.Name)
	}
	return nil
}

func (s *Syncer) validationResultPod(ctx context.Context, job *batchv1.Job, phase corev1.PodPhase, claim *corev1.PersistentVolumeClaim) (*corev1.Pod, error) {
	if job.UID == "" {
		return nil, fmt.Errorf("validation Job %s has no Kubernetes UID", job.Name)
	}
	workload, err := verifiedFIOContainer(&job.Spec.Template.Spec, claim.Name)
	if err != nil {
		return nil, fmt.Errorf("validation Job %s: %w", job.Name, err)
	}
	pods, err := s.kube.CoreV1().Pods(job.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "job-name=" + job.Name,
	})
	if err != nil {
		return nil, err
	}
	if pods.Continue != "" {
		return nil, fmt.Errorf("incomplete Pod census for validation Job %s", job.Name)
	}
	var attempt *corev1.Pod
	for i := range pods.Items {
		pod := &pods.Items[i]
		owner := metav1.GetControllerOfNoCopy(pod)
		if pod.UID == "" || pod.Status.Phase != phase || owner == nil ||
			owner.UID != job.UID || owner.Name != job.Name || owner.Kind != "Job" ||
			owner.APIVersion != batchv1.SchemeGroupVersion.String() {
			continue
		}
		if !pod.DeletionTimestamp.IsZero() {
			return nil, fmt.Errorf("validation result Pod %s is terminating", pod.Name)
		}
		actual, err := verifiedFIOContainer(&pod.Spec, claim.Name)
		if err != nil {
			return nil, fmt.Errorf("validation result Pod %s: %w", pod.Name, err)
		}
		if pod.Namespace != claim.Namespace || actual.Image != workload.Image || !slices.Equal(actual.Args, workload.Args) {
			return nil, fmt.Errorf("validation result Pod %s differs from the verified fio invocation", pod.Name)
		}
		if attempt != nil && phase == corev1.PodSucceeded {
			return nil, fmt.Errorf("multiple successful pods owned by validation Job %s (UID %s)", job.Name, job.UID)
		}
		if attempt == nil || pod.CreationTimestamp.After(attempt.CreationTimestamp.Time) ||
			(pod.CreationTimestamp.Equal(&attempt.CreationTimestamp) && pod.Name > attempt.Name) {
			attempt = pod
		}
	}
	if attempt == nil {
		uncounted := job.Status.UncountedTerminatedPods
		if phase == corev1.PodFailed && len(pods.Items) == 0 &&
			job.Status.Failed == 0 && job.Status.Succeeded == 0 &&
			(uncounted == nil || (len(uncounted.Failed) == 0 && len(uncounted.Succeeded) == 0)) {
			return nil, nil
		}
		return nil, fmt.Errorf("no %s pod owned by validation Job %s (UID %s)", phase, job.Name, job.UID)
	}
	return attempt, nil
}

func (s *Syncer) recheckValidationResultJob(ctx context.Context, job *batchv1.Job) error {
	current := &batchv1.Job{}
	if err := s.apiReader.Get(ctx, ctrlclient.ObjectKeyFromObject(job), current); err != nil {
		return err
	}
	if job.UID == "" || job.ResourceVersion == "" || current.UID != job.UID ||
		current.ResourceVersion != job.ResourceVersion || !current.DeletionTimestamp.IsZero() {
		return fmt.Errorf("validation Job %s changed during result verification", job.Name)
	}
	return nil
}

func validationLogExcerpt(body []byte) string {
	trimmed := strings.TrimSpace(string(body))
	if len(trimmed) > 4000 {
		return trimmed[len(trimmed)-4000:]
	}
	return trimmed
}

func benchmarkThresholdFailure(result inventoryv1alpha1.ValidationResult, p99Nanoseconds *float64, thresholds inventoryv1alpha1.BenchmarkThresholds) string {
	if thresholds.MinReadIops != nil && (result.ReadIops == nil || *result.ReadIops < *thresholds.MinReadIops) {
		return fmt.Sprintf("read IOPS below threshold: got %s, want >= %d", pointerInt64Display(result.ReadIops), *thresholds.MinReadIops)
	}
	if thresholds.MinWriteIops != nil && (result.WriteIops == nil || *result.WriteIops < *thresholds.MinWriteIops) {
		return fmt.Sprintf("write IOPS below threshold: got %s, want >= %d", pointerInt64Display(result.WriteIops), *thresholds.MinWriteIops)
	}
	if thresholds.MinReadBwBytes != nil && (result.ReadBwBytes == nil || *result.ReadBwBytes < *thresholds.MinReadBwBytes) {
		return fmt.Sprintf("read bandwidth below threshold: got %s, want >= %d", pointerInt64Display(result.ReadBwBytes), *thresholds.MinReadBwBytes)
	}
	if thresholds.MinWriteBwBytes != nil && (result.WriteBwBytes == nil || *result.WriteBwBytes < *thresholds.MinWriteBwBytes) {
		return fmt.Sprintf("write bandwidth below threshold: got %s, want >= %d", pointerInt64Display(result.WriteBwBytes), *thresholds.MinWriteBwBytes)
	}
	if limit := thresholds.MaxLatencyP99Micros; limit != nil {
		if p99Nanoseconds == nil {
			return fmt.Sprintf("p99 latency is missing for an active fio direction: want <= %d us", *limit)
		}
		if *p99Nanoseconds > float64(*limit)*1000 {
			return fmt.Sprintf("maximum reported p99 latency above threshold: got %g us, want <= %d us", *p99Nanoseconds/1000, *limit)
		}
	}
	return ""
}

func pointerInt64Display(value *int64) string {
	if value == nil {
		return "<missing>"
	}
	return strconv.FormatInt(*value, 10)
}

func parseFIOResult(payload []byte) (inventoryv1alpha1.ValidationResult, *float64, error) {
	trimmed := strings.TrimSpace(string(payload))
	start := strings.Index(trimmed, "{")
	end := strings.LastIndex(trimmed, "}")
	if start < 0 || end < start {
		return inventoryv1alpha1.ValidationResult{}, nil, fmt.Errorf("fio result did not include a JSON object")
	}
	var decoded struct {
		Jobs []struct {
			Read  fioDirectionReport `json:"read"`
			Write fioDirectionReport `json:"write"`
		} `json:"jobs"`
	}
	if err := json.Unmarshal([]byte(trimmed[start:end+1]), &decoded); err != nil {
		return inventoryv1alpha1.ValidationResult{}, nil, err
	}
	if len(decoded.Jobs) == 0 {
		return inventoryv1alpha1.ValidationResult{}, nil, fmt.Errorf("fio result did not include jobs")
	}
	var worstP99 *float64
	completeP99 := true
	for _, job := range decoded.Jobs {
		for _, direction := range []fioDirectionReport{job.Read, job.Write} {
			if !direction.active() {
				continue
			}
			p99 := direction.ClatNS.Percentile["99.000000"]
			if p99 == nil || *p99 < 0 {
				completeP99 = false
			} else if worstP99 == nil || *p99 > *worstP99 {
				worstP99 = p99
			}
		}
	}
	job := decoded.Jobs[0]
	result := inventoryv1alpha1.ValidationResult{
		ReadIops:         fioIOPS(job.Read.IOPS),
		WriteIops:        fioIOPS(job.Write.IOPS),
		ReadBwBytes:      job.Read.BWBytes,
		WriteBwBytes:     job.Write.BWBytes,
		LatencyP50Micros: percentileMicros(job.Read.ClatNS.Percentile, "50.000000"),
		LatencyP99Micros: percentileMicros(job.Read.ClatNS.Percentile, "99.000000"),
	}
	if result == (inventoryv1alpha1.ValidationResult{}) && worstP99 == nil {
		return result, nil, fmt.Errorf("fio result did not include metrics")
	}
	if !completeP99 {
		worstP99 = nil
	}
	return result, worstP99, nil
}

type fioDirectionReport struct {
	IOPS     *float64 `json:"iops"`
	BWBytes  *int64   `json:"bw_bytes"`
	TotalIOs int64    `json:"total_ios"`
	IOBytes  int64    `json:"io_bytes"`
	ClatNS   struct {
		Samples    int64               `json:"N"`
		Percentile map[string]*float64 `json:"percentile"`
	} `json:"clat_ns"`
}

func (r fioDirectionReport) active() bool {
	return r.TotalIOs > 0 || r.IOBytes > 0 || ptr.Deref(r.IOPS, 0) > 0 || ptr.Deref(r.BWBytes, 0) > 0 ||
		r.ClatNS.Samples > 0 || len(r.ClatNS.Percentile) != 0
}

func fioIOPS(value *float64) *int64 {
	if value == nil || *value < 0 || *value >= math.MaxInt64 {
		return nil
	}
	return ptr.To(int64(*value))
}

func isTerminalValidationPhase(phase string) bool {
	switch phase {
	case inventoryv1alpha1.ValidationPhaseSucceeded, inventoryv1alpha1.ValidationPhaseFailed:
		return true
	default:
		return false
	}
}

func cleanupValidationResource(ctx context.Context, client ctrlclient.Client, obj ctrlclient.Object) error {
	opts := []ctrlclient.DeleteOption{}
	if uid := obj.GetUID(); uid != "" {
		preconditions := ctrlclient.Preconditions{UID: &uid}
		if rv := obj.GetResourceVersion(); rv != "" {
			preconditions.ResourceVersion = &rv
		}
		opts = append(opts, preconditions)
	}
	if _, ok := obj.(*batchv1.Job); ok {
		opts = append(opts, ctrlclient.PropagationPolicy(metav1.DeletePropagationBackground))
	}
	if err := client.Delete(ctx, obj, opts...); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

func benchmarkRunOwner(run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) metav1.OwnerReference {
	return metav1.OwnerReference{
		APIVersion: inventoryv1alpha1.SchemeGroupVersion.String(),
		Kind:       "OpenNebulaDatastoreBenchmarkRun",
		Name:       run.Name,
		UID:        run.UID,
		Controller: ptr.To(true),
	}
}

func benchmarkResourceLabels(run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) map[string]string {
	labels := map[string]string{
		benchmarkLabelComponent: benchmarkComponentValue,
	}
	if run != nil {
		labels[benchmarkLabelRun] = run.Name
		if run.Spec.DatastoreID != nil && *run.Spec.DatastoreID >= 0 {
			labels[benchmarkLabelDatastoreID] = strconv.Itoa(*run.Spec.DatastoreID)
		}
	}
	return labels
}

func validationActiveDeadlineSeconds(value *int64) *int64 {
	if value != nil {
		return value
	}
	return int64Ptr(defaultValidationActiveDeadlineSeconds)
}

func (s *Syncer) validateNewValidationStorageClass(sc *storagev1.StorageClass, datastoreID int) error {
	if storageClassSignalsCephFS(*sc) {
		return fmt.Errorf("StorageClass %s: %w", sc.Name, opennebula.ErrCephFSInventoryValidationDisabled)
	}
	if !sc.DeletionTimestamp.IsZero() || sc.Provisioner != validationCSIProvisioner ||
		strings.TrimSpace(sc.Parameters["datastoreIDs"]) != strconv.Itoa(datastoreID) {
		return fmt.Errorf("StorageClass %s must select only OpenNebula datastore %d", sc.Name, datastoreID)
	}
	if volumeBindingMode(sc) != storagev1.VolumeBindingImmediate {
		return fmt.Errorf("StorageClass %s must use Immediate volume binding for new validation claims; choose an Immediate StorageClass for datastore %d", sc.Name, datastoreID)
	}
	policy := strings.TrimSpace(sc.Parameters["datastoreSelectionPolicy"])
	if policy == "" {
		policy = s.validationDefaultPolicy
	}
	if _, err := opennebula.NewDatastoreSelector(opennebula.DatastoreSelectionPolicy(policy)); err != nil {
		return fmt.Errorf("StorageClass %s has an unsupported datastore selection policy", sc.Name)
	}
	return nil
}

func (s *Syncer) validateValidationClassPlacement(sc *storagev1.StorageClass, datastore opennebula.Datastore) error {
	if err := s.validateValidationDatastorePlacement(datastore, sc.AllowedTopologies); err != nil {
		return fmt.Errorf("StorageClass %s %w", sc.Name, err)
	}
	return nil
}

func (s *Syncer) validateValidationDatastorePlacement(datastore opennebula.Datastore, terms []corev1.TopologySelectorTerm) error {
	allowed := s.validationAllowedTypes
	if allowed == nil {
		allowed = []string{"local", "ceph", "cephfs"}
	}
	if !opennebula.DatastoreTypeAllowed(datastore, allowed) {
		return errors.New("selects a datastore backend not allowed by the CSI controller")
	}
	if s.validationTopologyUnverified {
		return errors.New("controller topology gate is unverified")
	}
	if !s.validationTopologyDisabled && !opennebula.DatastoreSatisfiesStorageClassTopology(datastore, terms) {
		return fmt.Errorf("topology does not match verified system datastores for datastore %d", datastore.ID)
	}
	return nil
}

func noImmediateBenchmarkClass(datastoreID int) error {
	return fmt.Errorf("no eligible Immediate StorageClass selects OpenNebula datastore %d; provide an explicit suitable spec.storageClassName or make a matching Immediate class available", datastoreID)
}

func volumeBindingMode(sc *storagev1.StorageClass) storagev1.VolumeBindingMode {
	return ptr.Deref(sc.VolumeBindingMode, storagev1.VolumeBindingImmediate)
}

func (s *Syncer) readValidationStorageClass(ctx context.Context, name string, datastoreID int) (*storagev1.StorageClass, error) {
	if name == "" {
		return nil, fmt.Errorf("an explicit StorageClass is required for datastore %d", datastoreID)
	}
	var sc storagev1.StorageClass
	if err := s.apiReader.Get(ctx, ctrlclient.ObjectKey{Name: name}, &sc); err != nil {
		return nil, fmt.Errorf("cannot read StorageClass %s: %w", name, err)
	}
	if sc.UID == "" {
		return nil, fmt.Errorf("StorageClass %s has no Kubernetes UID", name)
	}
	if err := s.validateNewValidationStorageClass(&sc, datastoreID); err != nil {
		return nil, err
	}
	return &sc, nil
}

func (s *Syncer) recheckValidationStorageClass(ctx context.Context, admitted *storagev1.StorageClass, datastore opennebula.Datastore) error {
	current, err := s.readValidationStorageClass(ctx, admitted.Name, datastore.ID)
	if err != nil {
		return err
	}
	if current.UID != admitted.UID {
		return fmt.Errorf("StorageClass %s identity changed before claim creation", admitted.Name)
	}
	return s.validateValidationClassPlacement(current, datastore)
}

func (s *Syncer) verifyValidationClaim(ctx context.Context, claim *corev1.PersistentVolumeClaim) error {
	var current corev1.PersistentVolumeClaim
	if err := s.apiReader.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), &current); err != nil {
		return err
	}
	if claim.UID == "" || current.UID != claim.UID || current.ResourceVersion != claim.ResourceVersion || !current.DeletionTimestamp.IsZero() {
		return fmt.Errorf("PVC %s/%s changed during datastore verification", claim.Namespace, claim.Name)
	}
	return nil
}

func (s *Syncer) boundValidationDatastore(ctx context.Context, pvc *corev1.PersistentVolumeClaim, requested int) (corev1.PersistentVolume, string, error) {
	pv, name, err := s.validationDatastoreBinding(ctx, pvc, requested)
	if err != nil {
		return pv, "", err
	}
	if err := s.verifyDisposableValidationBacking(ctx, pvc, pv, requested); err != nil {
		return pv, "", err
	}
	return pv, name, nil
}

func (s *Syncer) recheckValidationBacking(ctx context.Context, pvc *corev1.PersistentVolumeClaim, backing corev1.PersistentVolume) error {
	current, err := s.readValidationClaimPV(ctx, pvc)
	if err != nil {
		return err
	}
	if current.UID != backing.UID || backing.ResourceVersion == "" || current.ResourceVersion != backing.ResourceVersion {
		return fmt.Errorf("PV %s changed after backing verification for PVC %s/%s", backing.Name, pvc.Namespace, pvc.Name)
	}
	return nil
}

func (s *Syncer) recheckValidationClaimBacking(ctx context.Context, pvc *corev1.PersistentVolumeClaim, backing corev1.PersistentVolume) error {
	if err := s.verifyValidationClaim(ctx, pvc); err != nil {
		return err
	}
	if err := s.recheckValidationBacking(ctx, pvc, backing); err != nil {
		return err
	}
	return s.verifyValidationClaim(ctx, pvc)
}

func (s *Syncer) verifyValidationResultBacking(ctx context.Context, job *batchv1.Job, pvc *corev1.PersistentVolumeClaim, requested int) (string, error) {
	backing, name, err := s.boundValidationDatastore(ctx, pvc, requested)
	if err != nil {
		return "", err
	}
	if err := verifyValidationStartReceipt(job, pvc, backing); err != nil {
		return "", err
	}
	if err := s.recheckValidationResultJob(ctx, job); err != nil {
		return "", err
	}
	return name, s.recheckValidationClaimBacking(ctx, pvc, backing)
}

func (s *Syncer) validationDatastoreBinding(ctx context.Context, pvc *corev1.PersistentVolumeClaim, requested int) (corev1.PersistentVolume, string, error) {
	if pvc.UID == "" || !pvc.DeletionTimestamp.IsZero() || pvc.Status.Phase != corev1.ClaimBound || pvc.Spec.VolumeName == "" {
		return corev1.PersistentVolume{}, "", fmt.Errorf("PVC %s/%s is waiting for a verified binding to datastore %d before fio can start", pvc.Namespace, pvc.Name, requested)
	}
	pv, err := s.readValidationClaimPV(ctx, pvc)
	if err != nil {
		return pv, "", err
	}
	id, name, ok := selectedDatastoreFromPV(pv)
	if !ok {
		return pv, "", fmt.Errorf("PV %s has no verified OpenNebula datastore identity", pv.Name)
	}
	if id != requested {
		return pv, "", fmt.Errorf("PV %s is backed by datastore %d, expected %d", pv.Name, id, requested)
	}
	return pv, name, nil
}

func (s *Syncer) readValidationClaimPV(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (corev1.PersistentVolume, error) {
	var pv corev1.PersistentVolume
	if err := s.apiReader.Get(ctx, ctrlclient.ObjectKey{Name: pvc.Spec.VolumeName}, &pv); err != nil {
		return pv, fmt.Errorf("cannot verify PV %s for PVC %s/%s: %w", pvc.Spec.VolumeName, pvc.Namespace, pvc.Name, err)
	}
	claim := pv.Spec.ClaimRef
	if pvc.UID == "" || pv.UID == "" || !pv.DeletionTimestamp.IsZero() || claim == nil || claim.UID != pvc.UID ||
		claim.Namespace != pvc.Namespace || claim.Name != pvc.Name {
		return pv, fmt.Errorf("PV %s does not verify its binding to PVC %s/%s", pv.Name, pvc.Namespace, pvc.Name)
	}
	return pv, nil
}

func (s *Syncer) verifyDisposableValidationBacking(ctx context.Context, pvc *corev1.PersistentVolumeClaim, pv corev1.PersistentVolume, id int) error {
	csi := pv.Spec.CSI
	if csi == nil || csi.Driver != validationCSIProvisioner {
		return fmt.Errorf("PV %s has no verified OpenNebula backing for PVC %s/%s; resources retained", pv.Name, pvc.Namespace, pvc.Name)
	}
	volumeName := "pvc-" + string(pvc.UID)
	if err := checkValidationPVBackend(pv); err != nil {
		return err
	}

	rawImageID := csi.VolumeAttributes[opennebula.ValidationImageIDAttribute]
	imageID, err := strconv.Atoi(rawImageID)
	if err != nil || imageID < 0 || strconv.Itoa(imageID) != rawImageID || id < 0 ||
		pv.Name != volumeName || csi.VolumeHandle != volumeName ||
		pv.Annotations["pv.kubernetes.io/provisioned-by"] != validationCSIProvisioner {
		return fmt.Errorf("PV %s does not prove disposable native disk backing for PVC %s/%s; resources retained", pv.Name, pvc.Namespace, pvc.Name)
	}
	if err := opennebula.VerifyValidationDisk(ctx, s.ctrl, imageID, id, string(pvc.UID)); err != nil {
		return fmt.Errorf("PV %s does not prove disposable native disk backing for PVC %s/%s; resources retained: %w", pv.Name, pvc.Namespace, pvc.Name, err)
	}
	return nil
}

func checkValidationPVBackend(pv corev1.PersistentVolume) error {
	csi := pv.Spec.CSI
	if csi != nil && (opennebula.IsSharedFilesystemVolumeID(csi.VolumeHandle) ||
		csi.VolumeAttributes["storage-provider.opennebula.sparkaiur.io/backend"] == "cephfs") {
		return fmt.Errorf("PV %s: %w", pv.Name, opennebula.ErrCephFSInventoryValidationDisabled)
	}
	return nil
}

func (s *Syncer) checkExistingValidationBacking(ctx context.Context, pvc *corev1.PersistentVolumeClaim) error {
	if pvc.Spec.VolumeName != "" {
		pv, err := s.readValidationClaimPV(ctx, pvc)
		if err == nil {
			return checkValidationPVBackend(pv)
		}
		if !apierrors.IsNotFound(err) {
			return err
		}
	}
	name := ptr.Deref(pvc.Spec.StorageClassName, "")
	if name == "" {
		return nil
	}
	var class storagev1.StorageClass
	if err := s.apiReader.Get(ctx, ctrlclient.ObjectKey{Name: name}, &class); err != nil {
		return ctrlclient.IgnoreNotFound(err)
	}
	if storageClassSignalsCephFS(class) {
		return fmt.Errorf("StorageClass %s: %w", name, opennebula.ErrCephFSInventoryValidationDisabled)
	}
	return nil
}

type validationCleanupTarget struct {
	object  ctrlclient.Object
	pv      *corev1.PersistentVolume
	job     ctrlclient.ObjectKey
	receipt validationClaimStartReceipt
}

var errValidationAllocationUnsettled = errors.New("native allocation outcome is unverified")

func (s *Syncer) verifyValidationCleanupBacking(ctx context.Context, object ctrlclient.Object) (validationCleanupTarget, error) {
	target := validationCleanupTarget{object: object}
	pvc, claim := object.(*corev1.PersistentVolumeClaim)
	if !claim {
		return target, nil
	}
	if pvc.Spec.VolumeName == "" && pvc.Status.Phase != corev1.ClaimBound && pvc.Status.Phase != corev1.ClaimLost {
		if err := requireUnpinnedValidationClaim(pvc); err != nil {
			return target, err
		}
		if err := s.checkExistingValidationBacking(ctx, pvc); err != nil {
			return target, err
		}
		if pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName != "" {
			return target, fmt.Errorf("unbound fio PVC %s/%s (UID %s) for %s retained for operator review: %w",
				pvc.Namespace, pvc.Name, pvc.UID, pvc.Annotations[inventoryv1alpha1.ValidationClaimRequestAnnotation], errValidationAllocationUnsettled)
		}
		return target, nil
	}
	id, err := strconv.Atoi(pvc.Annotations[inventoryv1alpha1.ValidationClaimDatastoreAnnotation])
	if err != nil || id < 0 {
		return target, fmt.Errorf("PVC %s/%s has no verified datastore for cleanup; resources retained", pvc.Namespace, pvc.Name)
	}
	pv, _, err := s.boundValidationDatastore(ctx, pvc, id)
	if err != nil {
		return target, err
	}
	request, ok := inventoryv1alpha1.ParseValidationRequestIdentity(pvc.Annotations[inventoryv1alpha1.ValidationClaimRequestAnnotation])
	if !ok {
		return target, fmt.Errorf("PVC %s/%s has no exact fio request for cleanup", pvc.Namespace, pvc.Name)
	}
	if _, pinned := pvc.Annotations[validationStartJobUID]; pinned || pvc.Annotations[validationStartBinding] != validationPendingStart {
		target.receipt, err = readValidationClaimStartReceipt(pvc, pv)
		if err != nil {
			return target, err
		}
	}
	prefix, version := validationJobPrefix, request.Version
	if request.Kind == inventoryv1alpha1.ValidationBenchmarkKind {
		prefix = benchmarkJobPrefix
		version = fmt.Sprintf("%d-gen-%s", id, request.Version)
	}
	target.job = ctrlclient.ObjectKey{Namespace: pvc.Namespace, Name: inventoryv1alpha1.ValidationResourceName(prefix, request.Name, version)}
	target.pv = &pv
	return target, nil
}

func (s *Syncer) verifyValidationCleanupReceipts(ctx context.Context, targets []validationCleanupTarget) error {
	jobs := make(map[ctrlclient.ObjectKey]*batchv1.Job)
	for _, target := range targets {
		if job, ok := target.object.(*batchv1.Job); ok {
			jobs[ctrlclient.ObjectKeyFromObject(job)] = job
		}
	}
	for _, target := range targets {
		if target.pv == nil {
			continue
		}
		claim := target.object.(*corev1.PersistentVolumeClaim)
		var job batchv1.Job
		err := s.apiReader.Get(ctx, target.job, &job)
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		if err == nil {
			planned := jobs[target.job]
			if planned == nil || planned.UID != job.UID || planned.ResourceVersion != job.ResourceVersion {
				return fmt.Errorf("validation Job %s is outside the verified cleanup plan; claim retained", target.job)
			}
			if target.receipt.JobUID != "" {
				if err := target.receipt.verifyJob(&job, claim); err != nil {
					return err
				}
			} else if !ptr.Deref(job.Spec.Suspend, false) || job.Annotations[validationStartAuthorized] != "" ||
				!validationJobOwnsClaimBinding(&job, claim) || job.Spec.Template.Annotations[validationStartBinding] == "" {
				return fmt.Errorf("validation Job %s lacks an exact fio start receipt; resources retained", job.Name)
			}
			if !ptr.Deref(job.Spec.Suspend, false) && job.Annotations[validationStartAuthorized] != string(job.UID) {
				return fmt.Errorf("validation Job %s lacks an exact fio start receipt; resources retained", job.Name)
			}
		}
		if err := s.recheckValidationClaimBacking(ctx, claim, *target.pv); err != nil {
			return err
		}
	}
	return nil
}

func (s *Syncer) recheckValidationCleanupBacking(ctx context.Context, target validationCleanupTarget) error {
	if target.pv == nil {
		return nil
	}
	var job batchv1.Job
	if err := s.apiReader.Get(ctx, target.job, &job); !apierrors.IsNotFound(err) {
		if err != nil {
			return err
		}
		return fmt.Errorf("validation Job %s still exists; claim retained", target.job)
	}
	return s.recheckValidationClaimBacking(ctx, target.object.(*corev1.PersistentVolumeClaim), *target.pv)
}

func selectedDatastoreFromPV(pv corev1.PersistentVolume) (int, string, bool) {
	csi := pv.Spec.CSI
	if csi == nil || csi.Driver != validationCSIProvisioner || csi.VolumeHandle == "" {
		return 0, "", false
	}
	id, err := strconv.Atoi(csi.VolumeAttributes[annotationDatastoreID])
	if err != nil || id < 0 || strconv.Itoa(id) != csi.VolumeAttributes[annotationDatastoreID] {
		return 0, "", false
	}
	if observed, present := pv.Annotations[annotationDatastoreID]; present && observed != strconv.Itoa(id) {
		return 0, "", false
	}
	return id, strings.TrimSpace(csi.VolumeAttributes[annotationDatastoreName]), true
}

func bindValidationJobClaim(job *batchv1.Job, pvc *corev1.PersistentVolumeClaim) {
	if job.Spec.Template.Annotations == nil {
		job.Spec.Template.Annotations = make(map[string]string)
	}
	job.Spec.Template.Annotations[validationClaimUIDAnnotation] = string(pvc.UID)
}

func validationJobOwnsClaimBinding(job *batchv1.Job, pvc *corev1.PersistentVolumeClaim) bool {
	return pvc.UID != "" && job.Spec.Template.Annotations[validationClaimUIDAnnotation] == string(pvc.UID) &&
		validationJobReferencesClaim(job, pvc)
}

func validationJobReferencesClaim(job *batchv1.Job, pvc *corev1.PersistentVolumeClaim) bool {
	if job.Namespace != pvc.Namespace {
		return false
	}
	return validationVolumesReferenceClaim(job.Spec.Template.Spec.Volumes, pvc.Name)
}

func validationVolumesReferenceClaim(volumes []corev1.Volume, claimName string) bool {
	for _, volume := range volumes {
		if volume.Name == "data" && volume.PersistentVolumeClaim != nil && volume.PersistentVolumeClaim.ClaimName == claimName {
			return true
		}
	}
	return false
}

func (s *Syncer) recordBenchmarkBackingWait(ctx context.Context, current, before *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, reason error) error {
	status := &current.Status
	if status.ObservedGeneration != current.Generation {
		*status = inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{}
	}
	status.ObservedGeneration = current.Generation
	status.DatastoreID = current.Spec.DatastoreID
	status.SelectedDatastoreID = nil
	status.SelectedDatastoreName = ""
	status.Result = inventoryv1alpha1.ValidationResult{}
	status.CompletedAt = nil
	status.Phase = inventoryv1alpha1.ValidationPhaseRunning
	status.Summary = "-"
	status.Message = "benchmark waiting for datastore verification: " + reason.Error()
	if apiequality.Semantic.DeepEqual(before.Status, current.Status) {
		return nil
	}
	return s.patchStatusMergeOptimistic(ctx, current, before)
}

func (s *Syncer) readBenchmarkResource(ctx context.Context, run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, object ctrlclient.Object) (bool, error) {
	key := ctrlclient.ObjectKeyFromObject(object)
	if err := s.apiReader.Get(ctx, key, object); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	if err := verifyBenchmarkResourceOwner(run, object); err != nil {
		return false, err
	}
	if object.GetUID() == "" {
		return false, fmt.Errorf("benchmark resource %s/%s has no Kubernetes UID", object.GetNamespace(), object.GetName())
	}
	if run.Spec.DatastoreID == nil {
		return false, fmt.Errorf("benchmark resource %s has no recorded datastore identity; resources retained", key)
	}
	for name, value := range benchmarkResourceLabels(run) {

		if object.GetLabels()[name] != value {
			return false, fmt.Errorf("benchmark resource %s has inconsistent labels for run %s", key.Name, run.Name)
		}
	}
	return true, nil
}

func verifyBenchmarkResourceOwner(run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, object ctrlclient.Object) error {
	kind := "Job"
	if claim, ok := object.(*corev1.PersistentVolumeClaim); ok {
		kind = "PVC"
		if run.Generation > 0 && validationClaimMatches(claim, benchmarkValidationRequest(run), ptr.Deref(run.Spec.DatastoreID, -1),
			inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run)) {
			return nil
		}
	} else {
		expected := benchmarkRunOwner(run)
		controller := metav1.GetControllerOfNoCopy(object)
		if controller != nil && expected.UID != "" && controller.UID == expected.UID &&
			controller.Name == expected.Name && controller.Kind == expected.Kind && controller.APIVersion == expected.APIVersion {
			return nil
		}
	}
	return &benchmarkOwnershipUnverified{kind: kind, key: ctrlclient.ObjectKeyFromObject(object),
		resourceUID: object.GetUID(), runName: run.Name, runUID: run.UID}
}

type benchmarkOwnershipUnverified struct {
	kind        string
	key         ctrlclient.ObjectKey
	resourceUID types.UID
	runName     string
	runUID      types.UID
}

func (e *benchmarkOwnershipUnverified) Error() string {
	return fmt.Sprintf("benchmark %s %s (UID %s) is not bound to run %s (UID %s); verify its Run attribution against original run records before manual cleanup",
		e.kind, e.key, e.resourceUID, e.runName, e.runUID)
}

func (s *Syncer) cleanupBenchmarkResources(ctx context.Context, run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, jobName, pvcName string) error {
	var owned []ctrlclient.Object
	var readErr error
	for _, object := range []ctrlclient.Object{
		&batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: s.namespace, Name: jobName}},
		&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: s.namespace, Name: pvcName}},
	} {
		if object.GetName() == "" {
			continue
		}
		exists, err := s.readBenchmarkResource(ctx, run, object)
		if err != nil {
			readErr = errors.Join(readErr, err)
		}
		if exists {
			owned = append(owned, object)
		}
	}
	if readErr != nil {
		return readErr
	}
	return s.deleteBenchmarkResources(ctx, owned)
}

func (s *Syncer) deleteBenchmarkResources(ctx context.Context, owned []ctrlclient.Object) error {
	targets := make([]validationCleanupTarget, 0, len(owned))
	for _, object := range owned {
		if object.GetUID() == "" || object.GetResourceVersion() == "" {
			return fmt.Errorf("benchmark resource %s/%s has no UID or resourceVersion for cleanup", object.GetNamespace(), object.GetName())
		}
		target, err := s.verifyValidationCleanupBacking(ctx, object)
		if err != nil {
			return err
		}
		targets = append(targets, target)
	}
	if err := s.verifyValidationCleanupReceipts(ctx, targets); err != nil {
		return err
	}
	for _, target := range targets {
		object := target.object
		if err := s.recheckValidationCleanupBacking(ctx, target); err != nil {
			return err
		}
		if err := cleanupValidationResource(ctx, s.client, object); err != nil {
			if _, claim := object.(*corev1.PersistentVolumeClaim); claim && apierrors.IsForbidden(err) {
				return &benchmarkPVCDeleteDenied{claim: ctrlclient.ObjectKeyFromObject(object), cause: err}
			}
			return fmt.Errorf("cleanup benchmark resource %s/%s: %w", object.GetNamespace(), object.GetName(), err)
		}
		if err := s.apiReader.Get(ctx, ctrlclient.ObjectKeyFromObject(object), object); !apierrors.IsNotFound(err) {
			if err != nil {
				return err
			}
			return fmt.Errorf("benchmark resource %s/%s still exists after deletion", object.GetNamespace(), object.GetName())
		}
	}
	return nil
}

type benchmarkPVCDeleteDenied struct {
	claim ctrlclient.ObjectKey
	cause error
}

func (e *benchmarkPVCDeleteDenied) Error() string {
	return fmt.Sprintf("manual cleanup required for benchmark PVC %s; have an authorized operator verify the request attribution against the Run UID and remove the exact claim", e.claim)
}

func (e *benchmarkPVCDeleteDenied) Unwrap() error { return e.cause }

func (s *Syncer) setBenchmarkCleanupMessage(ctx context.Context, item *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, pending string) error {
	current := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
	if err := s.apiReader.Get(ctx, ctrlclient.ObjectKeyFromObject(item), current); err != nil {
		return ctrlclient.IgnoreNotFound(err)
	}
	if current.UID != item.UID || current.Generation != item.Generation {
		return nil
	}
	message, _, _ := strings.Cut(current.Status.Message, inventoryv1alpha1.BenchmarkCleanupPendingSeparator)
	if pending != "" {
		message += inventoryv1alpha1.BenchmarkCleanupPendingSeparator + pending
	}
	if message == current.Status.Message {
		return nil
	}
	before := current.DeepCopy()
	current.Status.Message = message
	return s.patchStatusMergeOptimistic(ctx, current, before)
}

func (s *Syncer) listBenchmarkChildren(ctx context.Context) (map[string][]ctrlclient.Object, error) {
	options := []ctrlclient.ListOption{
		ctrlclient.InNamespace(s.namespace),
		ctrlclient.MatchingLabels{benchmarkLabelComponent: benchmarkComponentValue},
	}
	var jobs batchv1.JobList
	if err := s.apiReader.List(ctx, &jobs, options...); err != nil {
		return nil, err
	}
	var pvcs corev1.PersistentVolumeClaimList
	if err := s.apiReader.List(ctx, &pvcs, options...); err != nil {
		return nil, err
	}
	children := make(map[string][]ctrlclient.Object)
	add := func(object ctrlclient.Object) {
		if run := object.GetLabels()[benchmarkLabelRun]; run != "" {
			children[run] = append(children[run], object)
		}
	}
	for i := range jobs.Items {
		add(&jobs.Items[i])
	}
	for i := range pvcs.Items {
		add(&pvcs.Items[i])
	}
	return children, nil
}

func (s *Syncer) cleanupUnrecordedBenchmarkResources(ctx context.Context, run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, children []ctrlclient.Object, currentJob, currentPVC string) error {
	var owned []ctrlclient.Object
	for _, object := range children {
		id := object.GetLabels()[benchmarkLabelDatastoreID]
		datastore, idErr := strconv.Atoi(id)
		if idErr != nil || datastore < 0 || strconv.Itoa(datastore) != id {
			continue
		}
		if claim, ok := object.(*corev1.PersistentVolumeClaim); ok {
			if claim.Name == currentPVC || claim.Name == run.Status.PVCName {
				continue
			}
			request, ok := inventoryv1alpha1.ParseValidationRequestIdentity(claim.Annotations[inventoryv1alpha1.ValidationClaimRequestAnnotation])
			if !ok {
				continue
			}
			generation, err := strconv.ParseInt(request.Version, 10, 64)
			if err != nil || generation < 1 || generation >= run.Generation {
				continue
			}
			prior := *run
			prior.Generation, prior.Spec.DatastoreID = generation, &datastore
			if verifyBenchmarkResourceOwner(&prior, claim) == nil {
				owned = append(owned, claim)
			}
			continue
		}
		if object.GetName() == currentJob || object.GetName() == run.Status.JobName ||
			verifyBenchmarkResourceOwner(run, object) != nil {
			continue
		}
		suffix, named := strings.CutPrefix(object.GetName(), inventoryv1alpha1.ValidationResourcePrefix(benchmarkJobPrefix, run.Name))
		_, hashErr := hex.DecodeString(suffix)
		if named && len(suffix) == 8 && hashErr == nil {
			owned = append(owned, object)
		}
	}
	if len(owned) == 0 {
		return nil
	}
	latest := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
	if err := s.apiReader.Get(ctx, ctrlclient.ObjectKeyFromObject(run), latest); err != nil {
		return err
	}
	if latest.UID != run.UID || latest.Generation != run.Generation ||
		latest.DeletionTimestamp.IsZero() != run.DeletionTimestamp.IsZero() {
		return fmt.Errorf("benchmark run %s changed during child discovery", run.Name)
	}
	return s.deleteBenchmarkResources(ctx, owned)
}

func (s *Syncer) cleanupBenchmarkRunChildren(ctx context.Context, run, previous *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, children []ctrlclient.Object) error {
	currentJob := inventoryv1alpha1.BenchmarkResourceName(benchmarkJobPrefix, *run)
	currentPVC := inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run)
	if err := s.cleanupBenchmarkResources(ctx, run, currentJob, currentPVC); err != nil {
		return err
	}
	if err := s.cleanupBenchmarkResources(ctx, previous, run.Status.JobName, run.Status.PVCName); err != nil {
		return err
	}
	return s.cleanupUnrecordedBenchmarkResources(ctx, run, children, currentJob, currentPVC)
}

func (s *Syncer) verifyValidationDatastore(ctx context.Context, id int, checkStorage func(opennebula.Datastore) error) (opennebula.Datastore, *inventoryv1alpha1.OpenNebulaDatastore, string, error) {
	datastore, providerErr := opennebula.VerifyProvisioningDatastore(ctx, s.ctrl, id)
	if checkStorage != nil && providerErr == nil && datastore.Backend != "cephfs" {
		if err := checkStorage(datastore); err != nil {
			return opennebula.Datastore{}, nil, "", err
		}
	}
	record, err := inventorycache.ReadValidationDatastore(ctx, s.apiReader, id, nil)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return opennebula.Datastore{}, nil, fmt.Sprintf("opennebuladatastore with ID %d was not found", id), nil
		}
		if errors.Is(err, inventorycache.ErrAmbiguousDatastoreAuthority) ||
			errors.Is(err, inventorycache.ErrValidationDatastoreHeld) {
			return opennebula.Datastore{}, nil, err.Error(), nil
		}
		return opennebula.Datastore{}, nil, "", err
	}
	if providerErr != nil {
		return opennebula.Datastore{}, nil, fmt.Sprintf("OpenNebula datastore %d is unavailable or unverified: %v", id, providerErr), nil
	}
	if datastore.Backend == "cephfs" {
		return opennebula.Datastore{}, nil, "", opennebula.ErrCephFSInventoryValidationDisabled
	}
	return datastore, record, "", nil
}

func (s *Syncer) admitBenchmarkWrite(ctx context.Context, run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, claim *corev1.PersistentVolumeClaim, checkStorage func(opennebula.Datastore) error) (opennebula.Datastore, string, error) {
	id := ptr.Deref(run.Spec.DatastoreID, -1)
	if id < 0 {
		return opennebula.Datastore{}, "benchmark runs require a nonnegative spec.datastoreID", nil
	}
	datastore, authority, message, err := s.verifyValidationDatastore(ctx, id, checkStorage)
	if err != nil {
		return opennebula.Datastore{}, "", err
	}
	if blocked, message, err := s.benchmarkPinnedNodeBlocked(ctx, run); blocked || err != nil {
		return opennebula.Datastore{}, message, err
	}
	if message != "" {
		return opennebula.Datastore{}, message, nil
	}
	if claim != nil {
		current := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: claim.Name, Namespace: claim.Namespace}}
		exists, err := s.readBenchmarkResource(ctx, run, current)
		if err != nil {
			return opennebula.Datastore{}, "", err
		}
		if !exists || claim.UID == "" || current.UID != claim.UID ||
			current.ResourceVersion != claim.ResourceVersion || !current.DeletionTimestamp.IsZero() {
			return opennebula.Datastore{}, "", fmt.Errorf("benchmark claim %s/%s changed before admission", claim.Namespace, claim.Name)
		}
		if err := inventoryv1alpha1.CheckBenchmarkClaimTemplate(run, datastore.Backend, current); err != nil {
			return opennebula.Datastore{}, "", err
		}
	}
	if err := s.verifyBenchmarkRun(ctx, run); err != nil {
		return opennebula.Datastore{}, "", err
	}
	if _, err := inventorycache.ReadValidationDatastore(ctx, s.apiReader, id, authority); err != nil {
		return opennebula.Datastore{}, "", err
	}
	return datastore, "", nil
}

func (s *Syncer) verifyBenchmarkRun(ctx context.Context, run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) error {
	var current inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun
	if err := s.apiReader.Get(ctx, ctrlclient.ObjectKeyFromObject(run), &current); err != nil {
		return err
	}
	if current.UID == "" || current.UID != run.UID || current.Generation != run.Generation || !current.DeletionTimestamp.IsZero() ||
		!ptr.Equal(current.Spec.DatastoreID, run.Spec.DatastoreID) ||
		(run.Name == "auto" && current.ResourceVersion != run.ResourceVersion) {
		return fmt.Errorf("benchmark run %s changed before admission", run.Name)
	}
	return nil
}

func (s *Syncer) benchmarkPinnedNodeBlocked(ctx context.Context, run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) (bool, string, error) {
	if run == nil {
		return false, "", nil
	}
	nodeName := strings.TrimSpace(run.Spec.NodeSelector[corev1.LabelHostname])
	if nodeName == "" {
		nodeName = strings.TrimSpace(run.Spec.NodeSelector["kubernetes.io/hostname"])
	}
	if nodeName == "" {
		return false, "", nil
	}
	reader := s.apiReader
	if reader == nil {
		reader = s.client
	}
	if reader == nil {
		return false, "", nil
	}
	var node inventoryv1alpha1.OpenNebulaNode
	if err := reader.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
		if apierrors.IsNotFound(err) {
			return true, fmt.Sprintf("benchmark pinned to node %s but no OpenNebulaNode inventory object exists", nodeName), nil
		}
		return false, "", err
	}
	if blocked, message := benchmarkOpenNebulaNodeBlocked(node); blocked {
		return true, message, nil
	}
	if blocked, message, err := s.benchmarkPinnedNodeDeviceStateBlocked(ctx, nodeName); blocked || err != nil {
		return blocked, message, err
	}
	return false, "", nil
}

func benchmarkOpenNebulaNodeBlocked(node inventoryv1alpha1.OpenNebulaNode) (bool, string) {
	name := strings.TrimSpace(node.Name)
	if name == "" {
		name = strings.TrimSpace(node.Status.Kubernetes.Name)
	}
	if strings.TrimSpace(node.Status.Phase) != inventoryv1alpha1.NodePhaseReady {
		return true, fmt.Sprintf("benchmark pinned to node %s but OpenNebulaNode phase is %q", name, node.Status.Phase)
	}
	if display := strings.TrimSpace(node.Status.DisplayState); display != "" && display != "Ready" {
		return true, fmt.Sprintf("benchmark pinned to node %s but OpenNebulaNode displayState is %q", name, display)
	}
	if !node.Status.Hotplug.Ready {
		return true, fmt.Sprintf("benchmark pinned to node %s but OpenNebula hotplug readiness is false", name)
	}
	if node.Status.Hotplug.InCooldown {
		return true, fmt.Sprintf("benchmark pinned to node %s but hotplug cooldown is active: %s", name, node.Status.Hotplug.Reason)
	}
	switch strings.TrimSpace(node.Status.Hotplug.Diagnosis.Classification) {
	case string(opennebula.HotplugClassificationStuck), string(opennebula.HotplugClassificationProgressing):
		return true, fmt.Sprintf("benchmark pinned to node %s but hotplug diagnosis is %q: %s", name, node.Status.Hotplug.Diagnosis.Classification, node.Status.Hotplug.Diagnosis.Message)
	}
	if node.Status.ActiveHotplugPressure >= 8 {
		return true, fmt.Sprintf("benchmark pinned to node %s but active hotplug pressure is high (%d)", name, node.Status.ActiveHotplugPressure)
	}
	return false, ""
}

type benchmarkNodeDeviceReport struct {
	Node              string `json:"node"`
	VolumeID          string `json:"volumeID"`
	FailureClass      string `json:"failureClass,omitempty"`
	AttachmentState   string `json:"attachmentState,omitempty"`
	ConfirmationState string `json:"confirmationState,omitempty"`
	Attempts          int    `json:"attempts,omitempty"`
}

func (s *Syncer) benchmarkPinnedNodeDeviceStateBlocked(ctx context.Context, nodeName string) (bool, string, error) {
	if s == nil || s.kube == nil || strings.TrimSpace(nodeName) == "" {
		return false, "", nil
	}
	cm, err := s.kube.CoreV1().ConfigMaps(s.namespace).Get(ctx, nodeDeviceStateConfigMapName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, "", nil
		}
		return false, "", err
	}
	for _, raw := range cm.Data {
		var report benchmarkNodeDeviceReport
		if err := json.Unmarshal([]byte(raw), &report); err != nil {
			continue
		}
		if strings.TrimSpace(report.Node) != strings.TrimSpace(nodeName) {
			continue
		}
		if !benchmarkNodeDeviceReportBlocks(report) {
			continue
		}
		return true, fmt.Sprintf("benchmark pinned to node %s but local device report for volume %s is unresolved (failureClass=%s attachmentState=%s confirmationState=%s)", nodeName, report.VolumeID, report.FailureClass, report.AttachmentState, report.ConfirmationState), nil
	}
	return false, "", nil
}

func benchmarkNodeDeviceReportBlocks(report benchmarkNodeDeviceReport) bool {
	switch strings.TrimSpace(report.ConfirmationState) {
	case "confirmed_by_node":
		return false
	case "pending_runtime_confirmation", "timed_out_waiting_for_node_confirmation", "repair_required_runtime_attach_unconfirmed":
		return true
	}
	if strings.TrimSpace(report.AttachmentState) == "runtime_confirmed_by_node" {
		return false
	}
	if strings.TrimSpace(report.AttachmentState) == "runtime_unconfirmed" {
		return true
	}
	switch strings.TrimSpace(report.FailureClass) {
	case "runtime_attachment_missing", "device_missing", "wrong_device_identity":
		return report.Attempts > 0
	default:
		return false
	}
}

func percentileMicros(values map[string]*float64, key string) *int64 {
	value := values[key]
	if value == nil || *value < 0 || *value/1000 >= math.MaxInt64 {
		return nil
	}
	return ptr.To(int64(math.Round(*value / 1000)))
}
