package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestValidationFIOStartsOnlyAfterHeldJobAuthorization(t *testing.T) {
	for _, workflow := range []string{"benchmark", "manual"} {
		for _, scenario := range []string{
			"unchanged", "cancel during prior PV read", "claim deleted during prior PV read", "claim deleted during authorization PV read",
			"cancel after create", "claim deleted after create",
			"PV changed after create", "workload changed after create", "unexpected workload admitted",
			"resume held Job", "resume after PV metadata update", "resume after PV rebinding",
			"resume after PV starts terminating", "replacement Job after restart",
			"resume manual after display edit", "resume manual after maintenance enabled", "resume manual after workload edit",
			"resume manual after claim size edit", "resume manual after claim access edit", "resume manual after equivalent claim edit",
			"resume manual after claim class edit", "manual claim class edit after create",
			"manual existing claim size differs", "manual existing claim access modes differ", "manual existing claim class differs",
			"manual existing claim has no requested class",
			"benchmark existing claim size differs", "benchmark existing claim access modes differ",
			"resume benchmark with changed claim size", "resume benchmark with equivalent claim size",
			"create acknowledgement lost", "release acknowledgement lost",
			"finished Job removed by TTL", "finished Job removed by TTL and claim removed",
			"successful Job without Pod", "successful Job with mismatched Pod", "attributed Pod without logs",
			"Pod disappears during log read", "Pod is replaced during log read", "failed Job Pod identity is lost",
			"attributed successful Job", "successful Job with recreated PV", "stored result with recreated PV",
			"manual generation changed after start", "manual generation changed before cleanup",
			"cleanup after TTL with recreated PV", "cleanup after Job deletion with recreated PV",
			"cleanup after Job deletion without receipt", "cleanup with terminating Job and recreated PV",
			"generation rollover after TTL with recreated PV", "parent deletion after TTL with recreated PV",
			"attributed failed Job", "failed Job claim disappears", "failed Job backing changes", "failed Job with recreated PV",
			"failed Job without Pod", "failed Job Pod census denied", "failed Job Pod identity ambiguous", "failed Job without Pod loses backing",
			"successful Job with wrong Pod claim", "successful Job with wrong Pod mount", "failed Job with missing Pod mount",
			"successful Job with changed Pod argv", "successful Job with changed Pod command",
			"successful Job with shadowing Pod mount", "successful Job with Pod subpath",
			"nonterminal success criteria", "nonterminal failure target", "nonterminal terminating Pod",
			"nonterminal conflicting conditions", "nonterminal Complete with failure target",
		} {
			t.Run(workflow+"/"+scenario, func(t *testing.T) {
				manualResume := strings.HasPrefix(scenario, "resume manual ")
				existingManualClaimEdit := strings.HasPrefix(scenario, "manual existing claim")
				existingBenchmarkClaimEdit := strings.HasPrefix(scenario, "benchmark existing claim")
				benchmarkResume := strings.HasPrefix(scenario, "resume benchmark ")
				classEditAfterCreate := scenario == "manual claim class edit after create"
				if ((strings.HasPrefix(scenario, "manual generation") || manualResume || existingManualClaimEdit || classEditAfterCreate) && workflow != "manual") ||
					((strings.HasPrefix(scenario, "generation rollover") || strings.HasPrefix(scenario, "parent deletion") ||
						existingBenchmarkClaimEdit || benchmarkResume) && workflow != "benchmark") {
					t.Skip("scenario applies to the other workflow")
				}
				ctx := context.Background()
				ds := benchmarkAdmissionDatastore()
				ds.Spec.Validation.Mode = inventoryv1alpha1.DatastoreValidationModeManual
				ds.Spec.Validation.RunNonce = "fixture"
				ds.Spec.Validation.JobTemplate.StorageClassName = "local"
				if scenario == "resume manual after equivalent claim edit" {
					ds.Spec.Validation.JobTemplate.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce, corev1.ReadOnlyMany}
				}
				run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
					ObjectMeta: metav1.ObjectMeta{Name: "fio-start", Generation: 1, UID: "fixture-run",
						Finalizers: []string{benchmarkFinalizer}},
					Spec: inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(111), StorageClassName: "local"},
				}
				ttlRemoved := strings.HasPrefix(scenario, "finished Job removed by TTL")
				nonterminal := strings.HasPrefix(scenario, "nonterminal ")
				wrongPodStorage := scenario == "successful Job with wrong Pod claim" ||
					scenario == "successful Job with wrong Pod mount" || scenario == "failed Job with missing Pod mount"
				wrongPodInvocation := scenario == "successful Job with changed Pod argv" || scenario == "successful Job with changed Pod command"
				wrongPodMount := scenario == "successful Job with shadowing Pod mount" || scenario == "successful Job with Pod subpath"
				lostPodIdentity := scenario == "Pod disappears during log read" || scenario == "Pod is replaced during log read" || scenario == "failed Job Pod identity is lost"
				failedJob := scenario == "attributed failed Job" || scenario == "failed Job claim disappears" ||
					scenario == "failed Job backing changes" || scenario == "failed Job with recreated PV"
				recreatedPV := scenario == "successful Job with recreated PV" || scenario == "failed Job with recreated PV"
				cleanupReplay := strings.HasPrefix(scenario, "cleanup after Job deletion") || scenario == "manual generation changed before cleanup"
				cleanupTTL := strings.Contains(scenario, "after TTL with recreated PV")
				cleanupTerminating := scenario == "cleanup with terminating Job and recreated PV"
				storedResult := scenario == "stored result with recreated PV" || cleanupReplay || cleanupTTL || cleanupTerminating
				manualGenerationChange := scenario == "manual generation changed after start"
				podlessFailure := strings.HasPrefix(scenario, "failed Job without Pod") ||
					scenario == "failed Job Pod census denied" || scenario == "failed Job Pod identity ambiguous"
				completing := strings.HasPrefix(scenario, "successful Job") || scenario == "attributed Pod without logs" ||
					nonterminal || wrongPodStorage || lostPodIdentity || failedJob || podlessFailure ||
					scenario == "attributed successful Job" || storedResult || manualGenerationChange
				if ttlRemoved || cleanupTTL {
					ds.Spec.Validation.JobTemplate.TTLSecondsAfterFinished = ptr.To(int32(0))
					run.Spec.TTLSecondsAfterFinished = ptr.To(int32(0))
				}
				ctrl, provider := benchmarkProviderFixture(t)
				s := &Syncer{namespace: "default", ctrl: ctrl, kube: fake.NewSimpleClientset()}
				var claim *corev1.PersistentVolumeClaim
				var err error
				if workflow == "manual" {
					claim, err = s.buildValidationPVC(ds, inventoryv1alpha1.ValidationResourceName(validationPVCPrefix, ds.Name, "fixture"))
				} else {
					claim, err = s.buildBenchmarkPVC(run, "local", inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run))
				}
				require.NoError(t, err)
				claim.UID = "fio-start-claim"
				pv := benchmarkFixtureBind(provider, claim, 111)
				switch scenario {
				case "manual existing claim size differs":
					ds.Spec.Validation.JobTemplate.Size = "8Gi"
				case "manual existing claim access modes differ":
					ds.Spec.Validation.JobTemplate.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany}
				case "manual existing claim class differs":
					ds.Spec.Validation.JobTemplate.StorageClassName = "other-local"
				case "manual existing claim has no requested class":
					ds.Spec.Validation.JobTemplate.StorageClassName = ""
					claim.Spec.StorageClassName = nil
				case "benchmark existing claim size differs":
					claim.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("8Gi")
				case "benchmark existing claim access modes differ":
					claim.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany}
				}
				cancel := func(c ctrlclient.Client) error {
					if workflow == "benchmark" {
						return c.Delete(ctx, run.DeepCopy())
					}
					var live inventoryv1alpha1.OpenNebulaDatastore
					if err := c.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), &live); err != nil {
						return err
					}
					live.Generation++
					live.Spec.Validation.RunNonce = "new-request"
					return c.Update(ctx, &live)
				}
				interrupted := errors.New("fixture interrupted write")
				var creates, attempts, starts, pvReads, interruptedPVCDeletes int
				resuming := strings.HasPrefix(scenario, "resume ")
				interruptedStart := resuming || scenario == "replacement Job after restart"
				scheme := rc4FixtureScheme(t)
				require.NoError(t, storagev1.AddToScheme(scheme))
				client := ctrlfake.NewClientBuilder().WithScheme(scheme).
					WithStatusSubresource(run, ds, &batchv1.Job{}, claim).
					WithObjects(ds, run, claim, pv, benchmarkFixtureClass("local", 111)).
					WithInterceptorFuncs(interceptor.Funcs{
						Get: func(ctx context.Context, c ctrlclient.WithWatch, key ctrlclient.ObjectKey, obj ctrlclient.Object, opts ...ctrlclient.GetOption) error {
							if err := c.Get(ctx, key, obj, opts...); err != nil {
								return err
							}
							if _, isPV := obj.(*corev1.PersistentVolume); isPV {
								pvReads++
								if (pvReads == 2 && scenario == "claim deleted during prior PV read") ||
									(pvReads == 3 && scenario == "claim deleted during authorization PV read") {
									return c.Delete(ctx, claim.DeepCopy())
								}
								if pvReads == 2 && scenario == "cancel during prior PV read" {
									return cancel(c)
								}
							}
							return nil
						},
						Create: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.CreateOption) error {
							job, isJob := obj.(*batchv1.Job)
							if !isJob {
								return createBenchmarkFixtureObject(ctx, c, obj, opts...)
							}
							creates++
							require.True(t, ptr.Deref(job.Spec.Suspend, false))
							if scenario == "unexpected workload admitted" {
								job.Spec.Template.Spec.Containers[0].Args = []string{"fixture changed"}
							}
							if err := createBenchmarkFixtureObject(ctx, c, job, opts...); err != nil {
								return err
							}
							switch scenario {
							case "create acknowledgement lost":
								return interrupted
							case "cancel after create":
								return cancel(c)
							case "manual claim class edit after create":
								var live inventoryv1alpha1.OpenNebulaDatastore
								if err := c.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), &live); err != nil {
									return err
								}
								live.Generation++
								live.Spec.Validation.JobTemplate.StorageClassName = "other-local"
								return c.Update(ctx, &live)
							case "claim deleted after create":
								return c.Delete(ctx, claim.DeepCopy())
							case "PV changed after create":
								var live corev1.PersistentVolume
								if err := c.Get(ctx, ctrlclient.ObjectKeyFromObject(pv), &live); err != nil {
									return err
								}
								live.Spec.ClaimRef.UID = "wrong-claim"
								return c.Update(ctx, &live)
							case "workload changed after create":
								updated := job.DeepCopy()
								updated.Generation++
								updated.Spec.Template.Spec.Containers[0].Args = []string{"fixture changed"}
								return c.Update(ctx, updated)
							}
							return nil
						},
						Delete: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.DeleteOption) error {
							if _, isClaim := obj.(*corev1.PersistentVolumeClaim); isClaim && cleanupReplay && interruptedPVCDeletes == 0 {
								interruptedPVCDeletes++
								return interrupted
							}
							return c.Delete(ctx, obj, opts...)
						},
						Patch: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, patch ctrlclient.Patch, opts ...ctrlclient.PatchOption) error {
							job, isJob := obj.(*batchv1.Job)
							if !isJob {
								return c.Patch(ctx, obj, patch, opts...)
							}
							attempts++
							var pinned corev1.PersistentVolumeClaim
							claimKey := ctrlclient.ObjectKey{Namespace: job.Namespace, Name: job.Spec.Template.Spec.Volumes[0].PersistentVolumeClaim.ClaimName}
							require.NoError(t, c.Get(ctx, claimKey, &pinned))
							var bound corev1.PersistentVolume
							require.NoError(t, c.Get(ctx, ctrlclient.ObjectKey{Name: pinned.Spec.VolumeName}, &bound))
							var receipt struct {
								ClaimUID string
								JobUID   string
								PVUID    string
								ImageID  string
							}
							require.NoError(t, json.Unmarshal([]byte(pinned.Annotations[validationStartBinding]), &receipt))
							require.Equal(t, string(pinned.UID), receipt.ClaimUID)
							require.Equal(t, string(job.UID), receipt.JobUID)
							require.Equal(t, string(bound.UID), receipt.PVUID)
							require.Equal(t, bound.Spec.CSI.VolumeAttributes["storage-provider.opennebula.sparkaiur.io/validation-image-id"], receipt.ImageID)
							if interruptedStart {
								return interrupted
							}
							if err := c.Patch(ctx, job, patch, opts...); err != nil {
								return err
							}
							require.False(t, ptr.Deref(job.Spec.Suspend, true))
							starts++
							if scenario == "release acknowledgement lost" {
								return interrupted
							}
							return nil
						},
					}).Build()
				s.client, s.apiReader = client, client
				reconcile := func(syncer *Syncer) error {
					if workflow == "manual" {
						var live inventoryv1alpha1.OpenNebulaDatastore
						require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), &live))
						return syncer.reconcileValidation(ctx, &live)
					}
					var live inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), &live))
					return syncer.reconcileBenchmarkRun(ctx, live, nil, nil, nil)
				}

				err = reconcile(s)
				if existingBenchmarkClaimEdit {
					if scenario == "benchmark existing claim size differs" {
						require.ErrorContains(t, err, "storage request differs")
					} else {
						require.ErrorContains(t, err, "access modes differ")
					}
					var jobs batchv1.JobList
					require.NoError(t, client.List(ctx, &jobs))
					require.Empty(t, jobs.Items)
					var retained corev1.PersistentVolumeClaim
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), &retained))
					require.Equal(t, claim.UID, retained.UID)
					return
				}
				if existingManualClaimEdit {
					require.NoError(t, err)
					require.Zero(t, creates)
					require.Zero(t, attempts)
					var retained corev1.PersistentVolumeClaim
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), &retained))
					require.Equal(t, claim.UID, retained.UID)
					require.Equal(t, claim.Spec, retained.Spec)
					require.Equal(t, claim.Annotations[validationStartBinding], retained.Annotations[validationStartBinding])
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
					switch scenario {
					case "manual existing claim size differs":
						require.Contains(t, ds.Status.Validation.Message, "storage request differs")
					case "manual existing claim access modes differ":
						require.Contains(t, ds.Status.Validation.Message, "access modes differ")
					case "manual existing claim class differs":
						require.Contains(t, ds.Status.Validation.Message, "StorageClass differs")
					case "manual existing claim has no requested class":
						require.Contains(t, ds.Status.Validation.Message, "no StorageClass")
					}
					return
				}
				if scenario == "unchanged" || ttlRemoved || completing {
					require.NoError(t, err)
				} else {
					require.Error(t, err)
				}
				require.Equal(t, 1, creates)
				if classEditAfterCreate {
					require.ErrorContains(t, err, "inventory authority changed")
					require.Zero(t, attempts)
					var retained corev1.PersistentVolumeClaim
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), &retained))
					require.Equal(t, claim.UID, retained.UID)
					require.Equal(t, claim.Spec, retained.Spec)
					require.NotEqual(t, validationPendingStart, retained.Annotations[validationStartBinding])
					require.NotEmpty(t, retained.Annotations[validationStartBinding])
				}
				recreatePV := func() error {
					replacement := new(corev1.PersistentVolume)
					if err := client.Get(ctx, ctrlclient.ObjectKeyFromObject(pv), replacement); err != nil {
						return err
					}
					if err := client.Delete(ctx, replacement); err != nil {
						return err
					}
					replacement.UID, replacement.ResourceVersion = "replacement-pv", ""
					return client.Create(ctx, replacement)
				}
				if completing {
					var jobs batchv1.JobList
					require.NoError(t, client.List(ctx, &jobs))
					require.Len(t, jobs.Items, 1)
					job := &jobs.Items[0]
					pod := successfulValidationPod(job)
					markValidationJobComplete(job)
					if storedResult {
						require.NoError(t, client.Status().Update(ctx, job))
						result := inventoryv1alpha1.ValidationResult{ReadIops: ptr.To(int64(321))}
						if workflow == "manual" {
							require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
							ds.Status.Validation.Phase = inventoryv1alpha1.ValidationPhaseSucceeded
							ds.Status.Validation.Result = result
							require.NoError(t, client.Status().Update(ctx, ds))
						} else {
							require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
							run.Status.Phase = inventoryv1alpha1.ValidationPhaseSucceeded
							run.Status.Result = result
							require.NoError(t, client.Status().Update(ctx, run))
						}
						if cleanupReplay {
							require.ErrorIs(t, reconcile(s), interrupted)
							require.True(t, apierrors.IsNotFound(client.Get(ctx, ctrlclient.ObjectKeyFromObject(job), job)))
						}
						if cleanupTTL {
							require.Equal(t, ptr.To(int32(0)), job.Spec.TTLSecondsAfterFinished)
							require.NoError(t, client.Delete(ctx, job))
						}
						if cleanupTerminating {
							job.Finalizers = []string{"fixture.test/hold"}
							require.NoError(t, client.Update(ctx, job))
							require.NoError(t, client.Delete(ctx, job))
							require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(job), job))
							require.False(t, job.DeletionTimestamp.IsZero())
						}
						if scenario == "manual generation changed before cleanup" {
							require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
							ds.Generation++
							ds.Spec.MaintenanceMode = true
							require.NoError(t, client.Update(ctx, ds))
							require.NoError(t, reconcile(s))
							require.True(t, apierrors.IsNotFound(client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim)))
							require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
							require.Equal(t, result, ds.Status.Validation.Result)
							return
						}
						want := "does not match its verified fio start binding"
						if scenario == "cleanup after Job deletion without receipt" {
							require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim))
							delete(claim.Annotations, validationStartBinding)
							require.NoError(t, client.Update(ctx, claim))
							want = "lacks an exact fio start receipt"
						} else {
							require.NoError(t, recreatePV())
						}
						if scenario == "generation rollover after TTL with recreated PV" {
							run.Generation++
							run.Spec.Size = "2Gi"
							require.NoError(t, client.Update(ctx, run))
						}
						if scenario == "parent deletion after TTL with recreated PV" {
							require.NoError(t, cancel(client))
						}
						require.ErrorContains(t, reconcile(s), want)
						if !cleanupTTL && !cleanupReplay {
							require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(job), job))
						}
						require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim))
						if workflow == "manual" {
							require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
							require.Equal(t, inventoryv1alpha1.ValidationPhaseSucceeded, ds.Status.Validation.Phase)
							require.Equal(t, result, ds.Status.Validation.Result)
						} else {
							require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
							require.Equal(t, inventoryv1alpha1.ValidationPhaseSucceeded, run.Status.Phase)
							require.Equal(t, result, run.Status.Result)
						}
						return
					}
					var waitingKube *fake.Clientset
					switch scenario {
					case "failed Job without Pod", "failed Job Pod census denied", "failed Job Pod identity ambiguous", "failed Job without Pod loses backing":
						job.Status.Succeeded = 0
						job.Status.Conditions[0].Type = batchv1.JobFailed
						job.Status.Conditions[0].Reason = "DeadlineExceeded"
						waitingKube = fake.NewSimpleClientset()
						if scenario == "failed Job Pod identity ambiguous" {
							pod.Status.Phase = corev1.PodFailed
							pod.OwnerReferences[0].UID = "another-job"
							waitingKube = fake.NewSimpleClientset(pod)
						}
						waitingKube.PrependReactor("list", "pods", func(ktesting.Action) (bool, runtime.Object, error) {
							switch scenario {
							case "failed Job Pod census denied":
								return true, nil, fmt.Errorf("fixture Pod census denied")
							case "failed Job without Pod loses backing":
								if err := client.Delete(ctx, claim.DeepCopy()); err != nil {
									return true, nil, err
								}
							}
							return false, nil, nil
						})
						s.kube = waitingKube
					case "successful Job with mismatched Pod":
						pod.OwnerReferences[0].UID = "another-job"
						s.kube = fake.NewSimpleClientset(pod)
					case "successful Job with wrong Pod claim":
						pod.Spec.Volumes[0].PersistentVolumeClaim.ClaimName = "other-claim"
					case "successful Job with wrong Pod mount":
						pod.Spec.Containers[0].VolumeMounts[0].MountPath = "/other"
					case "successful Job with changed Pod argv":
						for i, arg := range pod.Spec.Containers[0].Args {
							if arg == "--runtime=30" {
								pod.Spec.Containers[0].Args[i] = "--runtime=31"
							}
						}
					case "successful Job with changed Pod command":
						pod.Spec.Containers[0].Command = []string{"/usr/bin/fio"}
					case "successful Job with shadowing Pod mount":
						pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{Name: "other", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}})
						pod.Spec.Containers[0].VolumeMounts = append(pod.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{Name: "other", MountPath: "/data/fio-shadow"})
					case "successful Job with Pod subpath":
						pod.Spec.Containers[0].VolumeMounts[0].SubPath = "alternate"
					case "failed Job with missing Pod mount":
						job.Status.Succeeded, job.Status.Failed = 0, 1
						job.Status.Conditions[0].Type = batchv1.JobFailed
						pod.Status.Phase = corev1.PodFailed
						pod.Spec.Containers[0].VolumeMounts = nil
					case "attributed Pod without logs", "Pod disappears during log read", "Pod is replaced during log read",
						"failed Job Pod identity is lost", "attributed failed Job", "failed Job claim disappears", "failed Job backing changes",
						"attributed successful Job", "successful Job with recreated PV", "failed Job with recreated PV", "manual generation changed after start":
						if failedJob || scenario == "failed Job Pod identity is lost" {
							job.Status.Succeeded, job.Status.Failed = 0, 1
							job.Status.Conditions[0].Type = batchv1.JobFailed
							pod.Status.Phase = corev1.PodFailed
						}
						pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{Name: "kube-api-access-test", VolumeSource: corev1.VolumeSource{
							Projected: &corev1.ProjectedVolumeSource{},
						}})
						pod.Spec.Containers[0].VolumeMounts = append(pod.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{
							Name: "kube-api-access-test", MountPath: "/var/run/secrets/kubernetes.io/serviceaccount", ReadOnly: true,
						})
						var podRead, logStarted, backingChanged atomic.Bool
						changeBacking := func() {
							if !backingChanged.CompareAndSwap(false, true) {
								return
							}
							switch scenario {
							case "successful Job with recreated PV", "failed Job with recreated PV":
								if err := recreatePV(); err != nil {
									t.Error(err)
								}
							case "failed Job claim disappears":
								if err := client.Delete(ctx, claim.DeepCopy()); err != nil {
									t.Error(err)
								}
							case "failed Job backing changes":
								var live corev1.PersistentVolume
								if err := client.Get(ctx, ctrlclient.ObjectKeyFromObject(pv), &live); err != nil {
									t.Error(err)
									return
								}
								live.Spec.ClaimRef.UID = "unrelated-claim"
								if err := client.Update(ctx, &live); err != nil {
									t.Error(err)
								}
							}
						}
						podPath := "/api/v1/namespaces/default/pods/" + pod.Name
						server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
							switch r.URL.Path {
							case "/api/v1/namespaces/default/pods":
								w.Header().Set("Content-Type", "application/json")
								if err := json.NewEncoder(w).Encode(corev1.PodList{
									TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PodList"}, Items: []corev1.Pod{*pod},
								}); err != nil {
									t.Error(err)
								}
							case podPath:
								podRead.Store(true)
								if (workflow == "manual" && pod.Status.Phase == corev1.PodFailed) || logStarted.Load() {
									changeBacking()
								}
								if logStarted.Load() && scenario == "Pod disappears during log read" {
									http.NotFound(w, r)
									return
								}
								live := pod.DeepCopy()
								if (logStarted.Load() && (scenario == "Pod is replaced during log read" || scenario == "failed Job Pod identity is lost")) ||
									(workflow == "manual" && scenario == "failed Job Pod identity is lost") {
									live.UID = "replacement-pod"
								}
								writeValidationPodFixture(t, w, live)
							case podPath + "/log":
								if !podRead.Load() {
									t.Error("logs requested before the Pod identity was rechecked")
								}
								logStarted.Store(true)
								if scenario == "attributed Pod without logs" {
									http.NotFound(w, r)
									return
								}
								if workflow == "manual" && pod.Status.Phase == corev1.PodFailed {
									t.Error("manual failure must not read logs")
								}
								if pod.Status.Phase == corev1.PodFailed {
									_, _ = w.Write([]byte("fio attempt failed"))
								} else {
									_, _ = w.Write([]byte(`{"jobs":[{"read":{"iops":999}}]}`))
								}
							default:
								t.Errorf("unexpected API request %s", r.URL.Path)
								http.NotFound(w, r)
							}
						}))
						t.Cleanup(server.Close)
						s.kube, err = kubernetes.NewForConfig(&rest.Config{Host: server.URL})
						require.NoError(t, err)
					case "nonterminal success criteria":
						job.Status.Conditions[0].Type = batchv1.JobSuccessCriteriaMet
					case "nonterminal failure target":
						job.Status.Succeeded, job.Status.Failed = 0, 1
						job.Status.Conditions[0].Type = batchv1.JobFailureTarget
						pod.Status.Phase = corev1.PodFailed
					case "nonterminal terminating Pod":
						job.Status.Terminating = ptr.To(int32(1))
					case "nonterminal conflicting conditions":
						job.Status.Conditions = append(job.Status.Conditions, batchv1.JobCondition{Type: batchv1.JobFailed, Status: corev1.ConditionTrue})
					case "nonterminal Complete with failure target":
						job.Status.Conditions = append(job.Status.Conditions, batchv1.JobCondition{Type: batchv1.JobFailureTarget, Status: corev1.ConditionTrue})
					}
					if nonterminal || wrongPodStorage || wrongPodInvocation || wrongPodMount {
						waitingKube = fake.NewSimpleClientset(pod)
						s.kube = waitingKube
					}
					if manualGenerationChange {
						require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
						ds.Generation++
						ds.Spec.MaintenanceMode = true
						require.NoError(t, client.Update(ctx, ds))
					}
					require.NoError(t, client.Status().Update(ctx, job))
					require.NoError(t, reconcile(s))
					var phase, message string
					if workflow == "manual" {
						require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
						phase, message = ds.Status.Validation.Phase, ds.Status.Validation.Message
					} else {
						require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
						phase, message = run.Status.Phase, run.Status.Message
					}
					jobErr := client.Get(ctx, ctrlclient.ObjectKeyFromObject(job), job)
					claimErr := client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim)
					if nonterminal {
						require.Equal(t, inventoryv1alpha1.ValidationPhaseRunning, phase)
						require.Empty(t, waitingKube.Actions())
						require.NoError(t, jobErr)
						require.NoError(t, claimErr)
					} else if wrongPodStorage || wrongPodInvocation || wrongPodMount {
						require.Equal(t, inventoryv1alpha1.ValidationPhaseRunning, phase)
						require.Contains(t, message, "validation result Pod")
						for _, action := range waitingKube.Actions() {
							require.True(t, action.Matches("list", "pods"), "%v", action)
						}
						require.NoError(t, jobErr)
						require.NoError(t, claimErr)
					} else if lostPodIdentity {
						require.Equal(t, inventoryv1alpha1.ValidationPhaseRunning, phase)
						require.Contains(t, message, "validation result Pod")
						require.Empty(t, ds.Status.Validation.Result)
						require.Empty(t, run.Status.Result)
						require.Empty(t, run.Status.FailureLog)
						require.NoError(t, jobErr)
						require.NoError(t, claimErr)
					} else if podlessFailure {
						require.Empty(t, run.Status.FailureLog)
						for _, action := range waitingKube.Actions() {
							require.True(t, action.Matches("list", "pods"), "%v", action)
						}
						if scenario == "failed Job without Pod" {
							require.Equal(t, inventoryv1alpha1.ValidationPhaseFailed, phase)
							require.True(t, apierrors.IsNotFound(jobErr))
							require.True(t, apierrors.IsNotFound(claimErr))
						} else {
							require.Equal(t, inventoryv1alpha1.ValidationPhaseRunning, phase)
							require.NoError(t, jobErr)
							switch scenario {
							case "failed Job Pod census denied":
								require.Contains(t, message, "fixture Pod census denied")
								require.NoError(t, claimErr)
							case "failed Job Pod identity ambiguous":
								require.Contains(t, message, "no Failed pod owned by validation Job")
								require.NoError(t, claimErr)
							default:
								require.Contains(t, message, "not found")
								require.True(t, apierrors.IsNotFound(claimErr))
							}
						}
					} else if recreatedPV {
						require.Equal(t, inventoryv1alpha1.ValidationPhaseRunning, phase)
						require.Contains(t, message, "does not match its verified fio start binding")
						require.Empty(t, ds.Status.Validation.Result)
						require.Empty(t, run.Status.Result)
						require.NoError(t, jobErr)
						require.NoError(t, claimErr)
					} else if scenario == "attributed successful Job" || manualGenerationChange {
						require.Equal(t, inventoryv1alpha1.ValidationPhaseSucceeded, phase)
						if workflow == "manual" {
							require.Equal(t, ptr.To(int64(999)), ds.Status.Validation.Result.ReadIops)
						} else {
							require.Equal(t, ptr.To(int64(999)), run.Status.Result.ReadIops)
						}
						require.True(t, apierrors.IsNotFound(jobErr))
						require.True(t, apierrors.IsNotFound(claimErr))
					} else if scenario == "attributed failed Job" {
						require.Equal(t, inventoryv1alpha1.ValidationPhaseFailed, phase)
						require.True(t, apierrors.IsNotFound(jobErr))
						require.True(t, apierrors.IsNotFound(claimErr))
						if workflow == "benchmark" {
							require.Equal(t, "fio attempt failed", run.Status.FailureLog)
						}
					} else if failedJob {
						require.Equal(t, inventoryv1alpha1.ValidationPhaseRunning, phase)
						require.Empty(t, run.Status.FailureLog)
						require.NoError(t, jobErr)
						if scenario == "failed Job claim disappears" {
							require.Contains(t, message, "not found")
							require.True(t, apierrors.IsNotFound(claimErr))
						} else {
							require.Contains(t, message, "does not verify its binding to PVC")
							require.NoError(t, claimErr)
						}
						require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(pv), &corev1.PersistentVolume{}))
					} else if scenario == "attributed Pod without logs" {
						require.Equal(t, inventoryv1alpha1.ValidationPhaseSucceeded, phase)
						require.True(t, apierrors.IsNotFound(jobErr))
						require.True(t, apierrors.IsNotFound(claimErr))
					} else {
						require.Equal(t, inventoryv1alpha1.ValidationPhaseRunning, phase)
						require.Contains(t, message, "no Succeeded pod owned by validation Job")
						require.NoError(t, jobErr)
						require.NoError(t, claimErr)
					}
					return
				}
				if ttlRemoved {
					var jobs batchv1.JobList
					require.NoError(t, client.List(ctx, &jobs))
					require.Len(t, jobs.Items, 1)
					finished := &jobs.Items[0]
					finishedUID := finished.UID
					require.Equal(t, ptr.To(int32(0)), finished.Spec.TTLSecondsAfterFinished)
					require.Equal(t, 1, starts)
					var claimed corev1.PersistentVolumeClaim
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), &claimed))
					receipt := string(finishedUID) + "/started"
					require.Equal(t, receipt, claimed.Annotations[validationStartJobUID])
					finished.Status.Succeeded = 1
					finished.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
					require.NoError(t, client.Status().Update(ctx, finished))
					require.NoError(t, client.Delete(ctx, finished))
					removeClaim := scenario == "finished Job removed by TTL and claim removed"
					if removeClaim {
						require.NoError(t, client.Delete(ctx, &claimed))
					}
					if workflow == "manual" {
						require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
					} else {
						require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
					}
					checkHeld := func() {
						t.Helper()
						if workflow == "manual" {
							before := ds.Status.Validation
							require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
							require.NotNil(t, ds.Status.Validation.LastRunTime)
							require.Contains(t, ds.Status.Validation.Message, "held: previously started Job is missing")
							if before.LastRunTime != nil {
								require.Equal(t, before.LastRunTime, ds.Status.Validation.LastRunTime)
							}
						} else {
							before := run.Status
							require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
							require.NotNil(t, run.Status.StartedAt)
							require.Contains(t, run.Status.Message, "held: previously started Job is missing")
							if before.StartedAt != nil {
								require.Equal(t, before.StartedAt, run.Status.StartedAt)
							}
						}
					}
					require.NoError(t, reconcile(s))
					checkHeld()
					require.NoError(t, client.List(ctx, &jobs))
					require.Empty(t, jobs.Items)
					if removeClaim {
						var claims corev1.PersistentVolumeClaimList
						require.NoError(t, client.List(ctx, &claims))
						require.Empty(t, claims.Items)
					} else {
						require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), &claimed))
						require.Equal(t, claim.UID, claimed.UID)
						require.Equal(t, receipt, claimed.Annotations[validationStartJobUID])
					}
					require.Equal(t, 1, creates)
					require.Equal(t, 1, starts)

					var name string
					if workflow == "manual" {
						require.NoError(t, cancel(client))
						name = inventoryv1alpha1.ValidationResourceName(validationPVCPrefix, ds.Name, "new-request")
					} else {
						require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
						run.Generation++
						run.Spec.Size = "2Gi"
						require.NoError(t, client.Update(ctx, run))
						name = inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run)
					}
					require.NotEqual(t, claim.Name, name)
					require.NoError(t, reconcile(s))
					if workflow == "manual" {
						require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
						require.Nil(t, ds.Status.Validation.LastRunTime)
					} else {
						require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
						require.Nil(t, run.Status.StartedAt)
					}
					bindBenchmarkFixtureClaim(t, provider, client, name, 111)
					require.NoError(t, reconcile(s))
					require.NoError(t, client.List(ctx, &jobs))
					require.Len(t, jobs.Items, 1)
					require.NotEqual(t, finishedUID, jobs.Items[0].UID)
					require.False(t, ptr.Deref(jobs.Items[0].Spec.Suspend, true))
					require.Equal(t, 2, starts)
					return
				}
				if resuming || scenario == "replacement Job after restart" ||
					scenario == "create acknowledgement lost" || scenario == "release acknowledgement lost" {
					interruptedStart = false
					var livePV corev1.PersistentVolume
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(pv), &livePV))
					switch scenario {
					case "resume after PV metadata update":
						before := livePV.ResourceVersion
						livePV.Annotations["fixture.test/note"] = "unrelated"
						require.NoError(t, client.Update(ctx, &livePV))
						require.NotEqual(t, before, livePV.ResourceVersion)
					case "resume after PV rebinding":
						livePV.Spec.ClaimRef.UID = "different-claim"
						require.NoError(t, client.Update(ctx, &livePV))
					case "resume after PV starts terminating":
						livePV.Finalizers = []string{"kubernetes.io/pv-protection"}
						require.NoError(t, client.Update(ctx, &livePV))
						require.NoError(t, client.Delete(ctx, &livePV))
					}
					if scenario == "replacement Job after restart" {
						var jobs batchv1.JobList
						require.NoError(t, client.List(ctx, &jobs))
						require.Len(t, jobs.Items, 1)
						replacement := jobs.Items[0].DeepCopy()
						require.NoError(t, client.Delete(ctx, replacement))
						replacement.UID, replacement.ResourceVersion = "replacement-job", ""
						require.NoError(t, client.Create(ctx, replacement))
					}
					var heldJob batchv1.Job
					var heldClaim corev1.PersistentVolumeClaim
					if benchmarkResume {
						require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), &heldClaim))
						size := "8Gi"
						if scenario == "resume benchmark with equivalent claim size" {
							size = "1024Mi"
						}
						heldClaim.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse(size)
						require.NoError(t, client.Update(ctx, &heldClaim))
					}
					if manualResume {
						jobKey := ctrlclient.ObjectKey{Namespace: s.namespace, Name: inventoryv1alpha1.ValidationResourceName(validationJobPrefix, ds.Name, ds.Spec.Validation.RunNonce)}
						require.NoError(t, client.Get(ctx, jobKey, &heldJob))
						require.True(t, ptr.Deref(heldJob.Spec.Suspend, false))
						require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), &heldClaim))
						require.Equal(t, string(heldJob.UID), heldClaim.Annotations[validationStartJobUID])
						require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
						ds.Generation++
						switch scenario {
						case "resume manual after display edit":
							ds.Spec.DisplayName = "Updated display name"
						case "resume manual after maintenance enabled":
							ds.Spec.MaintenanceMode = true
						case "resume manual after workload edit":
							ds.Spec.Validation.JobTemplate.FioArgs = []string{"--runtime=31"}
						case "resume manual after claim size edit":
							ds.Spec.Validation.JobTemplate.Size = "8Gi"
						case "resume manual after claim access edit":
							ds.Spec.Validation.JobTemplate.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany}
						case "resume manual after claim class edit":
							ds.Spec.Validation.JobTemplate.StorageClassName = "other-local"
						case "resume manual after equivalent claim edit":
							ds.Spec.Validation.JobTemplate.Size = "4096Mi"
							ds.Spec.Validation.JobTemplate.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany, corev1.ReadWriteOnce}
						}
						require.NoError(t, client.Update(ctx, ds))
					}
					restarted := &Syncer{namespace: "default", ctrl: ctrl, kube: s.kube, client: client, apiReader: client}
					err := reconcile(restarted)
					switch scenario {
					case "resume benchmark with changed claim size":
						require.ErrorContains(t, err, "storage request differs")
					case "resume manual after maintenance enabled":
						require.ErrorContains(t, err, "inventory authority rejected datastore")
					case "resume manual after workload edit":
						require.ErrorContains(t, err, "differs from the held workload")
					case "resume manual after claim size edit":
						require.ErrorContains(t, err, "storage request differs")
					case "resume manual after claim access edit":
						require.ErrorContains(t, err, "access modes differ")
					case "resume manual after claim class edit":
						require.ErrorContains(t, err, "StorageClass differs")
					case "replacement Job after restart", "create acknowledgement lost":
						require.ErrorContains(t, err, "does not hold the exact fio Job UID")
					case "resume after PV rebinding", "resume after PV starts terminating":
						require.Error(t, err)
					default:
						require.NoError(t, err)
					}
					if manualResume {
						var job batchv1.Job
						var currentClaim corev1.PersistentVolumeClaim
						require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(&heldJob), &job))
						require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(&heldClaim), &currentClaim))
						require.Equal(t, heldJob.UID, job.UID)
						require.Equal(t, heldJob.Spec.Template, job.Spec.Template)
						require.Equal(t, heldClaim.UID, currentClaim.UID)
						require.Equal(t, heldClaim.Spec, currentClaim.Spec)
						require.Equal(t, heldClaim.Annotations[validationStartBinding], currentClaim.Annotations[validationStartBinding])
						if scenario == "resume manual after display edit" || scenario == "resume manual after equivalent claim edit" {
							require.Equal(t, 2, attempts)
							require.Equal(t, string(job.UID)+validationStartedSuffix, currentClaim.Annotations[validationStartJobUID])
						} else {
							require.Equal(t, 1, attempts)
							require.Equal(t, heldClaim.Annotations[validationStartJobUID], currentClaim.Annotations[validationStartJobUID])
						}
					}
				}
				var jobs batchv1.JobList
				require.NoError(t, client.List(ctx, &jobs))
				require.Len(t, jobs.Items, 1)
				if scenario == "unchanged" || scenario == "resume held Job" ||
					scenario == "resume after PV metadata update" || scenario == "release acknowledgement lost" ||
					scenario == "resume manual after display edit" || scenario == "resume manual after equivalent claim edit" ||
					scenario == "resume benchmark with equivalent claim size" {
					require.Equal(t, 1, creates)
					require.Equal(t, 1, starts)
					require.False(t, ptr.Deref(jobs.Items[0].Spec.Suspend, true))
				} else {
					require.Zero(t, starts)
					require.True(t, ptr.Deref(jobs.Items[0].Spec.Suspend, false))
				}
				if scenario == "release acknowledgement lost" {
					require.Equal(t, 1, attempts)
				}
			})
		}
	}
}

func TestValidationFIORejectsUnmanagedWorkBeforeProvisioning(t *testing.T) {
	for _, workflow := range []string{"manual", "benchmark", "auto"} {
		for _, input := range [][]string{
			{"--filename=/tmp/validation.bin"},
			{"--filename", "/data/link"},
			{"--directory=/data/../tmp"},
			{"--filename_format=../../../tmp/output"},
			{"--ioengine=external:/tmp/library"},
			{"--read_iolog=/tmp/replay"},
			{"/data/validation.fio"},
			{"--name=$(printf foo)"},
			{"--runtime", "30; true"},
		} {
			t.Run(workflow+"/"+input[0], func(t *testing.T) {
				ctx := context.Background()
				ds := benchmarkAdmissionDatastore()
				ds.Spec.Validation.Mode = inventoryv1alpha1.DatastoreValidationModeManual
				ds.Spec.Validation.RunNonce = "fixture"
				ds.Spec.Validation.JobTemplate.StorageClassName = "local"
				ds.Spec.Validation.JobTemplate.FioArgs = input
				run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
					ObjectMeta: metav1.ObjectMeta{Name: workflow, Generation: 1, UID: "fixture-run"},
					Spec: inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{
						DatastoreID: ptr.To(111), StorageClassName: "local", FioArgs: input,
					},
				}
				ctrl, provider := benchmarkProviderFixture(t)
				datastoreReads := 0
				provider.beforeDatastoreRead = func() { datastoreReads++ }
				scheme := rc4FixtureScheme(t)
				require.NoError(t, storagev1.AddToScheme(scheme))
				client := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(ds, run).
					WithObjects(ds, run, benchmarkFixtureClass("local", 111)).Build()
				s := &Syncer{namespace: "default", ctrl: ctrl, client: client, apiReader: client, kube: fake.NewSimpleClientset()}
				if workflow == "manual" {
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
					require.NoError(t, s.reconcileValidation(ctx, ds))
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
					require.Contains(t, ds.Status.Validation.Message, "fioArgs")
				} else {
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
					require.NoError(t, s.reconcileBenchmarkRun(ctx, *run, nil, nil, nil))
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
					require.Contains(t, run.Status.Message, "fioArgs")
				}
				var jobs batchv1.JobList
				var claims corev1.PersistentVolumeClaimList
				var runs inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunList
				require.NoError(t, client.List(ctx, &jobs))
				require.NoError(t, client.List(ctx, &claims))
				require.NoError(t, client.List(ctx, &runs))
				require.Empty(t, jobs.Items)
				require.Empty(t, claims.Items)
				require.Len(t, runs.Items, 1)
				provider.mu.Lock()
				defer provider.mu.Unlock()
				require.Zero(t, datastoreReads)
			})
		}
	}
}

func writeValidationPodFixture(t *testing.T, w http.ResponseWriter, pod *corev1.Pod) {
	t.Helper()
	live := pod.DeepCopy()
	live.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(live); err != nil {
		t.Error(err)
	}
}

func TestValidationFIOProgramUsesManagedDirectory(t *testing.T) {
	bin := t.TempDir()
	pvc := t.TempDir()
	olderAttempt := filepath.Join(pvc, "fio.retained")
	keep := filepath.Join(olderAttempt, "data")
	require.NoError(t, os.Mkdir(olderAttempt, 0700))
	require.NoError(t, os.WriteFile(keep, []byte("keep"), 0600))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "mktemp"), []byte(`#!/bin/sh
set -eu
test "$#" -eq 2
test "$1" = "-d"
test "$2" = /data/fio.XXXXXXXXXX
mkdir -m 700 "$FIXTURE_TARGET"
printf '%s\n' "$FIXTURE_TARGET"
`), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "fio"), []byte(`#!/bin/sh
set -eu
for arg do
    case "$arg" in
        --directory=*) test -d "${arg#*=}" ;;
    esac
    printf '%s\n' "$arg"
done
printf 'data' > "$FIXTURE_TARGET/fio-data"
ln -s "$FIXTURE_KEEP" "$FIXTURE_TARGET/other"
exit "$FIXTURE_EXIT"
`), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "rm"), []byte(`#!/bin/sh
set -eu
test "$#" -eq 3
test "$1" = "-rf"
test "$2" = "--"
test "$3" = "$FIXTURE_TARGET"
if [ "$FIXTURE_CLEANUP_FAILS" = "true" ]; then exit 23; fi
exec /bin/rm "$@"
`), 0700))
	for _, result := range []struct {
		name, status string
		code         int
		cleanupFails bool
	}{
		{"success", "0", 0, false},
		{"failed fio", "17", 17, false},
		{"successful fio with cleanup error", "0", 1, true},
		{"failed fio with cleanup error", "17", 17, true},
	} {
		t.Run(result.name, func(t *testing.T) {
			target := filepath.Join(pvc, "fio."+strings.ReplaceAll(result.name, " ", "-"))
			command, args, err := validationFIOInvocation([]string{"--runtime", "12", "--directory=/data"})
			require.NoError(t, err)
			execution := exec.Command(command[0], append(command[1:], args...)...)
			execution.Env = []string{"PATH=" + bin + ":/bin:/usr/bin", "FIXTURE_TARGET=" + target,
				"FIXTURE_KEEP=" + keep, "FIXTURE_EXIT=" + result.status,
				fmt.Sprintf("FIXTURE_CLEANUP_FAILS=%t", result.cleanupFails)}
			output, err := execution.CombinedOutput()
			if result.code == 0 {
				require.NoError(t, err, "%s", output)
			} else {
				var failure *exec.ExitError
				require.ErrorAs(t, err, &failure)
				require.Equal(t, result.code, failure.ExitCode(), "%s", output)
			}
			expected := []string{
				"--name=validate", "--bs=4k", "--iodepth=16", "--runtime=12", "--rw=randrw", "--size=256Mi",
				"--time_based=1", "--directory=" + target, "--output-format=json",
			}
			if result.cleanupFails {
				expected = append(expected, "fio: could not remove managed attempt directory "+target)
				require.FileExists(t, filepath.Join(target, "fio-data"))
			} else {
				require.NoDirExists(t, target)
			}
			require.Equal(t, expected, strings.Split(strings.TrimSpace(string(output)), "\n"))
			surviving, err := os.ReadFile(keep)
			require.NoError(t, err)
			require.Equal(t, "keep", string(surviving))
		})
	}
}
