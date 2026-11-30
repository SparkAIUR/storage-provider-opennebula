package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	validationStartBinding    = "storage-provider.opennebula.sparkaiur.io/validation-start-binding"
	validationStartJobUID     = "storage-provider.opennebula.sparkaiur.io/validation-start-job-uid"
	validationStartAuthorized = "storage-provider.opennebula.sparkaiur.io/validation-start-authorized"
	validationStartedSuffix   = "/started"
	validationPendingStart    = "pending"
)

func validationJobHeld(job *batchv1.Job, claim *corev1.PersistentVolumeClaim) bool {
	_, gated := job.Spec.Template.Annotations[validationStartBinding]
	pinned := claim.Annotations[validationStartJobUID]
	return (gated || pinned != "") && (ptr.Deref(job.Spec.Suspend, false) || job.UID == "" ||
		strings.TrimSuffix(pinned, validationStartedSuffix) != string(job.UID) ||
		job.Annotations[validationStartAuthorized] != string(job.UID))
}

func requireUnpinnedValidationClaim(claim *corev1.PersistentVolumeClaim) error {
	_, pinned := claim.Annotations[validationStartJobUID]
	receipt, receipted := claim.Annotations[validationStartBinding]
	if pinned || (receipted && receipt != validationPendingStart) {
		return fmt.Errorf("PVC %s/%s already holds an exact fio Job identity; resources retained", claim.Namespace, claim.Name)
	}
	return nil
}

type validationStartIdentity struct {
	RequestGeneration int64
	Request           string
	PVUID             types.UID
	ImageID           string
}

func validationStartBacking(claim *corev1.PersistentVolumeClaim, backing corev1.PersistentVolume, generation int64) validationStartIdentity {
	return validationStartIdentity{generation, claim.Annotations[inventoryv1alpha1.ValidationClaimRequestAnnotation], backing.UID,
		backing.Spec.CSI.VolumeAttributes[opennebula.ValidationImageIDAttribute]}
}

type validationClaimStartReceipt struct {
	validationStartIdentity
	ClaimUID  types.UID
	JobUID    types.UID
	Datastore string
}

func readValidationClaimStartReceipt(claim *corev1.PersistentVolumeClaim, backing corev1.PersistentVolume) (validationClaimStartReceipt, error) {
	var receipt validationClaimStartReceipt
	raw := claim.Annotations[validationStartBinding]
	request, ok := inventoryv1alpha1.ParseValidationRequestIdentity(claim.Annotations[inventoryv1alpha1.ValidationClaimRequestAnnotation])
	pinned := strings.TrimSuffix(claim.Annotations[validationStartJobUID], validationStartedSuffix)
	if json.Unmarshal([]byte(raw), &receipt) != nil || !ok || receipt.RequestGeneration < 1 ||
		receipt.ClaimUID == "" || receipt.ClaimUID != claim.UID || receipt.JobUID == "" || string(receipt.JobUID) != pinned ||
		receipt.Datastore != claim.Annotations[inventoryv1alpha1.ValidationClaimDatastoreAnnotation] {
		return receipt, fmt.Errorf("PVC %s/%s lacks an exact fio start receipt; resources retained", claim.Namespace, claim.Name)
	}
	canonical, err := json.Marshal(receipt)
	if err != nil {
		return receipt, err
	}
	if raw != string(canonical) ||
		(request.Kind == inventoryv1alpha1.ValidationBenchmarkKind && request.Version != strconv.FormatInt(receipt.RequestGeneration, 10)) ||
		receipt.validationStartIdentity != validationStartBacking(claim, backing, receipt.RequestGeneration) {
		return receipt, fmt.Errorf("PVC %s/%s does not match its verified fio start binding; resources retained", claim.Namespace, claim.Name)
	}
	return receipt, nil
}

func (receipt validationClaimStartReceipt) verifyJob(job *batchv1.Job, claim *corev1.PersistentVolumeClaim) error {
	if job.UID != receipt.JobUID || !validationJobOwnsClaimBinding(job, claim) {
		return fmt.Errorf("validation Job %s differs from the PVC fio start receipt; resources retained", job.Name)
	}
	binding, err := json.Marshal(receipt.validationStartIdentity)
	if err != nil {
		return err
	}
	if job.Spec.Template.Annotations[validationStartBinding] != string(binding) {
		return fmt.Errorf("validation Job %s does not match its verified fio start binding", job.Name)
	}
	return nil
}

func verifyValidationStartReceipt(job *batchv1.Job, claim *corev1.PersistentVolumeClaim, backing corev1.PersistentVolume) error {
	if ptr.Deref(job.Spec.Suspend, false) || job.UID == "" ||
		job.Annotations[validationStartAuthorized] != string(job.UID) ||
		claim.Annotations[validationStartJobUID] != string(job.UID)+validationStartedSuffix {
		return fmt.Errorf("validation Job %s lacks an exact fio start receipt", job.Name)
	}
	receipt, err := readValidationClaimStartReceipt(claim, backing)
	if err != nil {
		return err
	}
	return receipt.verifyJob(job, claim)
}

func readHeldValidationStartReceipt(job *batchv1.Job, claim *corev1.PersistentVolumeClaim, backing corev1.PersistentVolume) (validationClaimStartReceipt, error) {
	if claim.Annotations[validationStartJobUID] != string(job.UID) {
		return validationClaimStartReceipt{}, fmt.Errorf("PVC %s/%s does not hold the exact fio Job UID; resources retained", claim.Namespace, claim.Name)
	}
	receipt, err := readValidationClaimStartReceipt(claim, backing)
	if err != nil {
		return receipt, err
	}
	return receipt, receipt.verifyJob(job, claim)
}

func (s *Syncer) startValidationJob(ctx context.Context, job, expected *batchv1.Job, create bool,
	claim *corev1.PersistentVolumeClaim, backing corev1.PersistentVolume, requestGeneration int64,
	authorize func() error) error {
	if requestGeneration < 1 || backing.UID == "" || backing.ResourceVersion == "" || claim.ResourceVersion == "" {
		return fmt.Errorf("fio start identity is incomplete for PVC %s/%s", claim.Namespace, claim.Name)
	}
	bindValidationJobClaim(expected, claim)
	identity := validationStartBacking(claim, backing, requestGeneration)
	if !create {
		receipt, err := readHeldValidationStartReceipt(job, claim, backing)
		if err != nil {
			return err
		}
		request, _ := inventoryv1alpha1.ParseValidationRequestIdentity(receipt.Request)
		if request.Kind == inventoryv1alpha1.ValidationDatastoreKind {
			identity.RequestGeneration = receipt.RequestGeneration
		}
	}
	binding, err := json.Marshal(identity)
	if err != nil {
		return err
	}
	expected.Spec.Template.Annotations[validationStartBinding] = string(binding)
	expected.Spec.Suspend = ptr.To(true)
	if create {
		expected.DeepCopyInto(job)
		if err := s.client.Create(ctx, job); err != nil {
			return err
		}
	}
	if !stagedValidationJobMatches(job, expected) {
		return fmt.Errorf("fio Job %s/%s differs from the held workload; resources retained", job.Namespace, job.Name)
	}
	if create {
		receipt := validationClaimStartReceipt{identity, claim.UID, job.UID, claim.Annotations[inventoryv1alpha1.ValidationClaimDatastoreAnnotation]}
		proof, err := json.Marshal(receipt)
		if err != nil {
			return err
		}
		if err := s.recordValidationJobUID(ctx, claim, string(job.UID), string(proof)); err != nil {
			return err
		}
		if _, err := readHeldValidationStartReceipt(job, claim, backing); err != nil {
			return err
		}
	}
	if err := authorize(); err != nil {
		return err
	}
	started := job.DeepCopy()
	if started.Annotations == nil {
		started.Annotations = make(map[string]string)
	}
	started.Annotations[validationStartAuthorized] = string(job.UID)
	patch, err := json.Marshal([]struct {
		Op    string `json:"op"`
		Path  string `json:"path"`
		Value any    `json:"value"`
	}{
		{"test", "/metadata/uid", job.UID},
		{"test", "/metadata/resourceVersion", job.ResourceVersion},
		{"replace", "/spec/suspend", false},
		{"add", "/metadata/annotations", started.Annotations},
	})
	if err != nil {
		return err
	}
	if err := s.client.Patch(ctx, started, ctrlclient.RawPatch(types.JSONPatchType, patch)); err != nil {
		return err
	}
	return s.confirmValidationJobStart(ctx, started, claim)
}

func (s *Syncer) confirmValidationJobStart(ctx context.Context, job *batchv1.Job, claim *corev1.PersistentVolumeClaim) error {
	if _, gated := job.Spec.Template.Annotations[validationStartBinding]; !gated ||
		validationJobHeld(job, claim) || claim.Annotations[validationStartJobUID] != string(job.UID) {
		return nil
	}
	return s.recordValidationJobUID(ctx, claim, string(job.UID)+validationStartedSuffix, "")
}

func (s *Syncer) recordValidationJobUID(ctx context.Context, claim *corev1.PersistentVolumeClaim, value, proof string) error {
	pinned := claim.DeepCopy()
	pinned.Annotations[validationStartJobUID] = value
	if proof != "" {
		pinned.Annotations[validationStartBinding] = proof
	}
	if err := s.client.Patch(ctx, pinned, ctrlclient.MergeFromWithOptions(claim, ctrlclient.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	*claim = *pinned
	return nil
}

func stagedValidationJobMatches(job, expected *batchv1.Job) bool {
	if job.UID == "" || job.ResourceVersion == "" || job.Generation != 1 || !job.DeletionTimestamp.IsZero() ||
		job.Name != expected.Name || job.Namespace != expected.Namespace || !ptr.Deref(job.Spec.Suspend, false) ||
		job.Annotations[validationStartAuthorized] != "" ||
		job.Status.StartTime != nil || job.Status.CompletionTime != nil ||
		job.Status.Active != 0 || job.Status.Succeeded != 0 || job.Status.Failed != 0 ||
		ptr.Deref(job.Status.Ready, 0) != 0 || ptr.Deref(job.Status.Terminating, 0) != 0 ||
		!apiequality.Semantic.DeepEqual(job.OwnerReferences, expected.OwnerReferences) {
		return false
	}
	if uncounted := job.Status.UncountedTerminatedPods; uncounted != nil &&
		(len(uncounted.Succeeded) != 0 || len(uncounted.Failed) != 0) {
		return false
	}
	for _, condition := range job.Status.Conditions {
		if condition.Type != batchv1.JobSuspended || condition.Status != corev1.ConditionTrue {
			return false
		}
	}
	actualSpec := job.Spec.DeepCopy()
	generated := map[string]string{
		batchv1.ControllerUidLabel: string(job.UID), "controller-uid": string(job.UID),
		batchv1.JobNameLabel: job.Name, "job-name": job.Name,
	}
	for key, value := range generated {
		if existing, present := actualSpec.Template.Labels[key]; present {
			if existing != value {
				return false
			}
			delete(actualSpec.Template.Labels, key)
		}
	}
	if selector := actualSpec.Selector; selector != nil {
		if len(selector.MatchExpressions) != 0 || len(selector.MatchLabels) != 1 ||
			selector.MatchLabels[batchv1.ControllerUidLabel] != string(job.UID) {
			return false
		}
		actualSpec.Selector = nil
	}
	expectedSpec := expected.Spec.DeepCopy()
	defaultValidationJobSpec(actualSpec)
	defaultValidationJobSpec(expectedSpec)
	return apiequality.Semantic.DeepEqual(actualSpec, expectedSpec)
}

func defaultValidationJobSpec(spec *batchv1.JobSpec) {
	spec.Parallelism = ptr.To(ptr.Deref(spec.Parallelism, 1))
	spec.Completions = ptr.To(ptr.Deref(spec.Completions, 1))
	spec.BackoffLimit = ptr.To(ptr.Deref(spec.BackoffLimit, 6))
	spec.CompletionMode = ptr.To(ptr.Deref(spec.CompletionMode, batchv1.NonIndexedCompletion))
	spec.ManualSelector = ptr.To(ptr.Deref(spec.ManualSelector, false))
	spec.PodReplacementPolicy = ptr.To(ptr.Deref(spec.PodReplacementPolicy, batchv1.TerminatingOrFailed))
	pod := &spec.Template.Spec
	if pod.DNSPolicy == "" {
		pod.DNSPolicy = corev1.DNSClusterFirst
	}
	if pod.SchedulerName == "" {
		pod.SchedulerName = corev1.DefaultSchedulerName
	}
	pod.TerminationGracePeriodSeconds = ptr.To(ptr.Deref(pod.TerminationGracePeriodSeconds, 30))
	pod.EnableServiceLinks = ptr.To(ptr.Deref(pod.EnableServiceLinks, true))
	if pod.SecurityContext == nil {
		pod.SecurityContext = &corev1.PodSecurityContext{}
	}
	for i := range pod.Containers {
		container := &pod.Containers[i]
		if container.TerminationMessagePath == "" {
			container.TerminationMessagePath = corev1.TerminationMessagePathDefault
		}
		if container.TerminationMessagePolicy == "" {
			container.TerminationMessagePolicy = corev1.TerminationMessageReadFile
		}
	}
}
