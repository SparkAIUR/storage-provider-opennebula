package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/OpenNebula/one/src/oca/go/src/goca"
	datastoreSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/datastore"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestBenchmarkAdmissionSurvivesItsOwnAttachmentAndRestart(t *testing.T) {
	for _, restartAt := range []string{"running", "before-status", "after-pvc-healthy", "after-pvc-unverified", "after-pvc-repointed"} {
		t.Run(restartAt, func(t *testing.T) {
			ctx := context.Background()
			scheme := runtime.NewScheme()
			require.NoError(t, storagev1.AddToScheme(scheme))
			require.NoError(t, corev1.AddToScheme(scheme))
			require.NoError(t, batchv1.AddToScheme(scheme))
			require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
			run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{ObjectMeta: metav1.ObjectMeta{Name: "admission", Generation: 1, UID: "admission-run"}, Spec: inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(111), StorageClassName: "local", NodeSelector: map[string]string{corev1.LabelHostname: "node-a"}}}
			node := &inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}, Status: inventoryv1alpha1.OpenNebulaNodeStatus{Phase: inventoryv1alpha1.NodePhaseReady, DisplayState: "Ready", ActiveHotplugPressure: 7, Hotplug: inventoryv1alpha1.OpenNebulaNodeHotplugStatus{Ready: true}}}
			datastore := benchmarkAdmissionDatastore()
			client := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run, node, datastore, &batchv1.Job{}, &corev1.PersistentVolumeClaim{}).WithObjects(run, node, datastore, benchmarkFixtureClass("local", 111)).WithInterceptorFuncs(interceptor.Funcs{Create: createBenchmarkFixtureObject}).Build()
			kube := fake.NewSimpleClientset()
			ctrl, provider := benchmarkProviderFixture(t)
			s := &Syncer{client: client, apiReader: client, kube: kube, namespace: "default", ctrl: ctrl}
			ds := datastoreSchema.Datastore{ID: 111, Name: "local"}
			discovered := map[int]datastoreSchema.Datastore{111: ds}
			require.NoError(t, s.reconcileBenchmarkRuns(ctx, discovered, nil))
			bindBenchmarkFixtureClaim(t, provider, client, inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run), 111)
			current := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
			jobName := inventoryv1alpha1.BenchmarkResourceName(benchmarkJobPrefix, *run)
			if restartAt == "running" || restartAt == "before-status" {
				require.NoError(t, s.reconcileBenchmarkRuns(ctx, discovered, nil))
				require.NoError(t, client.Get(ctx, types.NamespacedName{Name: run.Name}, current))
				require.Equal(t, inventoryv1alpha1.ValidationPhaseRunning, current.Status.Phase)
				if restartAt == "before-status" {
					current.Status = inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{}
					require.NoError(t, client.Status().Update(ctx, current))
				}
				require.NoError(t, client.Get(ctx, types.NamespacedName{Name: node.Name}, node))
				node.Status.ActiveHotplugPressure = 8
				require.NoError(t, client.Status().Update(ctx, node))
			}
			switch restartAt {
			case "after-pvc-unverified":
				provider.mu.Lock()
				provider.datastoreIDs = nil
				provider.mu.Unlock()
			case "running", "before-status", "after-pvc-repointed":
				require.NoError(t, client.Get(ctx, types.NamespacedName{Name: datastore.Name}, datastore))
				datastore.Spec.Discovery.OpenNebulaDatastoreID = ptr.To(112)
				require.NoError(t, client.Update(ctx, datastore))
			}
			s = &Syncer{client: client, apiReader: client, kube: kube, namespace: "default", ctrl: ctrl}
			require.NoError(t, s.reconcileBenchmarkRuns(ctx, discovered, nil))
			require.NoError(t, client.Get(ctx, types.NamespacedName{Name: run.Name}, current))
			if restartAt == "after-pvc-unverified" || restartAt == "after-pvc-repointed" {
				require.Equal(t, inventoryv1alpha1.ValidationPhaseFailed, current.Status.Phase)
				var jobs batchv1.JobList
				var pvcs corev1.PersistentVolumeClaimList
				require.NoError(t, client.List(ctx, &jobs))
				require.NoError(t, client.List(ctx, &pvcs))
				require.Empty(t, jobs.Items)
				require.Empty(t, pvcs.Items)
				return
			}
			require.Equal(t, inventoryv1alpha1.ValidationPhaseRunning, current.Status.Phase)
			job := &batchv1.Job{}
			require.NoError(t, client.Get(ctx, types.NamespacedName{Name: jobName, Namespace: "default"}, job))
			markValidationJobComplete(job)
			require.NoError(t, client.Status().Update(ctx, job))
			_, err := kube.CoreV1().Pods(job.Namespace).Create(ctx, successfulValidationPod(job), metav1.CreateOptions{})
			require.NoError(t, err)
			require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, nil))
			require.NoError(t, client.Get(ctx, types.NamespacedName{Name: run.Name}, current))
			require.Equal(t, inventoryv1alpha1.ValidationPhaseSucceeded, current.Status.Phase)
			var jobs batchv1.JobList
			var pvcs corev1.PersistentVolumeClaimList
			require.NoError(t, client.List(ctx, &jobs))
			require.NoError(t, client.List(ctx, &pvcs))
			require.Empty(t, jobs.Items)
			require.Empty(t, pvcs.Items)
		})
	}
}

func TestBenchmarkAdmissionRejectsInitialPressureBeforeCreatingResources(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	require.NoError(t, storagev1.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, batchv1.AddToScheme(scheme))
	require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
	run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{ObjectMeta: metav1.ObjectMeta{Name: "blocked", Generation: 1, UID: "blocked-run"}, Spec: inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(111), StorageClassName: "local", NodeSelector: map[string]string{corev1.LabelHostname: "node-a"}}}
	node := &inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}, Status: inventoryv1alpha1.OpenNebulaNodeStatus{Phase: inventoryv1alpha1.NodePhaseReady, DisplayState: "Ready", ActiveHotplugPressure: 8, Hotplug: inventoryv1alpha1.OpenNebulaNodeHotplugStatus{Ready: true}}}
	client := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run).WithObjects(run, node, benchmarkAdmissionDatastore(), benchmarkFixtureClass("local", 111)).Build()
	s := &Syncer{client: client, apiReader: client, kube: fake.NewSimpleClientset(), namespace: "default"}
	require.NoError(t, s.reconcileBenchmarkRuns(ctx, map[int]datastoreSchema.Datastore{111: {ID: 111, Name: "local"}}, nil))
	current := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
	require.NoError(t, client.Get(ctx, types.NamespacedName{Name: run.Name}, current))
	require.Equal(t, inventoryv1alpha1.ValidationPhaseFailed, current.Status.Phase)
	require.Contains(t, current.Status.Message, "node-a")
	var jobs batchv1.JobList
	var pvcs corev1.PersistentVolumeClaimList
	require.NoError(t, client.List(ctx, &jobs))
	require.NoError(t, client.List(ctx, &pvcs))
	require.Empty(t, jobs.Items)
	require.Empty(t, pvcs.Items)
}

func TestBenchmarkAdmissionRechecksAfterPVCAndPVWork(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		retained   bool
	}{
		{"datastore-repoint-during-pvc-create", "ambiguous inventory datastore authority", false},
		{"provider-row-disappears-during-pvc-create", "unavailable or unverified", false},
		{"provider-row-disappears-during-pv-read", "unavailable or unverified", true},
		{"node-pressure-during-pv-read", "node-a", true},
		{"maintenance-during-class-read", "inventory authority rejected datastore 111", false},
		{"termination-during-pv-read", "inventory authority rejected datastore 111", true},
	} {
		name, want, retained := tc.name, tc.want, tc.retained
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			scheme := runtime.NewScheme()
			require.NoError(t, storagev1.AddToScheme(scheme))
			require.NoError(t, corev1.AddToScheme(scheme))
			require.NoError(t, batchv1.AddToScheme(scheme))
			require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
			run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
				ObjectMeta: metav1.ObjectMeta{Name: "bench", Generation: 1, UID: "bench-run"},
				Spec: inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{
					DatastoreID: ptr.To(111), StorageClassName: "local", NodeSelector: map[string]string{corev1.LabelHostname: "node-a"},
				},
			}
			datastore := benchmarkAdmissionDatastore()
			if name == "termination-during-pv-read" {
				datastore.Finalizers = []string{"fixture.test/hold"}
			}
			node := &inventoryv1alpha1.OpenNebulaNode{
				ObjectMeta: metav1.ObjectMeta{Name: "node-a"},
				Status: inventoryv1alpha1.OpenNebulaNodeStatus{
					Phase: inventoryv1alpha1.NodePhaseReady, DisplayState: "Ready", ActiveHotplugPressure: 7,
					Hotplug: inventoryv1alpha1.OpenNebulaNodeHotplugStatus{Ready: true},
				},
			}
			ds := datastoreSchema.Datastore{ID: 111, Name: "local"}
			ctrl, provider := benchmarkProviderFixture(t)
			s := &Syncer{kube: fake.NewSimpleClientset(), namespace: "default", ctrl: ctrl}
			removeProviderRow := func() {
				provider.mu.Lock()
				provider.datastoreIDs = nil
				provider.mu.Unlock()
			}
			builder := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run, node, &corev1.PersistentVolumeClaim{}).WithObjects(run, node, datastore, benchmarkFixtureClass("local", 111))
			if retained {
				resolved := s.resolveBenchmarkRun(*run, "local")
				pvc, err := s.buildBenchmarkPVC(&resolved, "local", inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, resolved))
				require.NoError(t, err)
				pvc.UID = "retained-pvc"
				builder.WithObjects(pvc, benchmarkFixtureBind(provider, pvc, 111))
			}
			changed, jobCreates := false, 0
			client := builder.WithInterceptorFuncs(interceptor.Funcs{
				Create: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.CreateOption) error {
					switch obj.(type) {
					case *batchv1.Job:
						jobCreates++
					case *corev1.PersistentVolumeClaim:
						require.False(t, retained)
						if name == "provider-row-disappears-during-pvc-create" {
							removeProviderRow()
						} else {
							require.NoError(t, c.Get(ctx, ctrlclient.ObjectKeyFromObject(datastore), datastore))
							datastore.Spec.Discovery.OpenNebulaDatastoreID = ptr.To(112)
							require.NoError(t, c.Update(ctx, datastore))
						}
						changed = true
					}
					return createBenchmarkFixtureObject(ctx, c, obj, opts...)
				},
				Get: func(ctx context.Context, c ctrlclient.WithWatch, key ctrlclient.ObjectKey, obj ctrlclient.Object, opts ...ctrlclient.GetOption) error {
					if _, sc := obj.(*storagev1.StorageClass); sc && name == "maintenance-during-class-read" {
						require.NoError(t, c.Get(ctx, ctrlclient.ObjectKeyFromObject(datastore), datastore))
						datastore.Spec.MaintenanceMode = true
						require.NoError(t, c.Update(ctx, datastore))
						changed = true
					}
					if _, pv := obj.(*corev1.PersistentVolume); pv && retained {
						if name == "provider-row-disappears-during-pv-read" {
							removeProviderRow()
						} else if name == "termination-during-pv-read" {
							require.NoError(t, c.Delete(ctx, datastore))
						} else {
							require.NoError(t, c.Get(ctx, ctrlclient.ObjectKeyFromObject(node), node))
							node.Status.ActiveHotplugPressure = 8
							require.NoError(t, c.Status().Update(ctx, node))
						}
						changed = true
					}
					return c.Get(ctx, key, obj, opts...)
				},
			}).Build()
			s.client, s.apiReader = client, client
			require.NoError(t, s.reconcileBenchmarkRuns(ctx, map[int]datastoreSchema.Datastore{111: ds}, nil))
			if !retained && name != "maintenance-during-class-read" {
				bindBenchmarkFixtureClaim(t, provider, client, inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run), 111)
				require.NoError(t, s.reconcileBenchmarkRuns(ctx, map[int]datastoreSchema.Datastore{111: ds}, nil))
			}
			require.True(t, changed)
			require.Zero(t, jobCreates)
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
			require.Equal(t, inventoryv1alpha1.ValidationPhaseFailed, run.Status.Phase)
			require.Contains(t, run.Status.Message, want)
		})
	}
}

func TestBenchmarkJobRequiresRequestedBinding(t *testing.T) {
	for _, tc := range []struct {
		name, selector, message string
		backing                 *int
		mode                    opennebula.SharedVolumeMode
		makeJob                 bool
	}{
		{name: "owned bound claim", backing: ptr.To(111), selector: "111", makeJob: true},
		{name: "retained disk rebound", backing: ptr.To(111), selector: "111", message: "does not prove disposable native disk backing"},
		{name: "unverifiable legacy disk", backing: ptr.To(111), selector: "111", message: "does not prove disposable native disk backing"},
		{name: "wrong disk handle", backing: ptr.To(111), selector: "111", message: "does not prove disposable native disk backing"},
		{name: "wrong provider disk owner", backing: ptr.To(111), selector: "111", message: "does not prove disposable native disk backing"},
		{name: "static CephFS binding", backing: ptr.To(111), selector: "111", mode: opennebula.SharedVolumeModeStatic, message: "CephFS inventory fio is disabled in RC1"},
		{name: "forged CephFS path", backing: ptr.To(111), selector: "111", mode: opennebula.SharedVolumeModeDynamic, message: "CephFS inventory fio is disabled in RC1"},
		{name: "dynamic CephFS binding", backing: ptr.To(111), selector: "111", mode: opennebula.SharedVolumeModeDynamic, message: "CephFS inventory fio is disabled in RC1"},
		{name: "bound to another datastore", backing: ptr.To(222), selector: "111", message: "backed by datastore 222, expected 111"},
		{name: "exclusive delayed binding", selector: "111", message: "waiting for a verified binding"},
		{name: "delayed binding permits fallback", selector: "111,222", message: "waiting for a verified binding"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
				ObjectMeta: metav1.ObjectMeta{Name: "binding", Generation: 1, UID: "binding-run"},
				Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(111), StorageClassName: "local"},
			}
			ctrl, provider := benchmarkProviderFixture(t)
			s := &Syncer{namespace: "default", ctrl: ctrl, kube: fake.NewSimpleClientset()}
			claim, err := s.buildBenchmarkPVC(run, "local", inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run))
			require.NoError(t, err)
			claim.UID = "bound-fixture"
			class := benchmarkFixtureClass("local", 111)
			class.Parameters["datastoreIDs"] = tc.selector
			class.VolumeBindingMode = ptr.To(storagev1.VolumeBindingWaitForFirstConsumer)
			scheme := runtime.NewScheme()
			require.NoError(t, corev1.AddToScheme(scheme))
			require.NoError(t, batchv1.AddToScheme(scheme))
			require.NoError(t, storagev1.AddToScheme(scheme))
			require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
			builder := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run).
				WithObjects(run, benchmarkAdmissionDatastore(), class)
			var pv *corev1.PersistentVolume
			foreignDisk := false
			if tc.backing != nil {
				pv = validationBindingFixture(t, provider, claim, *tc.backing, tc.mode)
				foreignDisk = alterValidationDiskBinding(provider, claim, pv, tc.name)
				if tc.name == "forged CephFS path" {
					metadata, err := opennebula.DecodeSharedVolumeID(pv.Spec.CSI.VolumeHandle)
					require.NoError(t, err)
					metadata.Subpath = "/application"
					pv.Spec.CSI.VolumeHandle, err = opennebula.EncodeSharedVolumeID(metadata)
					require.NoError(t, err)
					foreignDisk = true
				}
				builder.WithObjects(pv)
			}
			client := builder.WithObjects(claim).WithInterceptorFuncs(interceptor.Funcs{Create: createBenchmarkFixtureObject}).Build()
			s.client, s.apiReader = client, client
			require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, nil))
			var jobs batchv1.JobList
			require.NoError(t, client.List(ctx, &jobs))
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
			if !tc.makeJob {
				require.Empty(t, jobs.Items)
				require.Contains(t, run.Status.Message, tc.message)
				require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim))
				if tc.mode != "" || foreignDisk {
					job := testBenchmarkJob(t, s, run, inventoryv1alpha1.BenchmarkResourceName(benchmarkJobPrefix, *run), claim.Name)
					bindValidationJobClaim(job, claim)
					markValidationJobComplete(job)
					require.NoError(t, client.Create(ctx, job))
					s.kube = fake.NewSimpleClientset(successfulValidationPod(job))
					require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, nil))
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
					require.Equal(t, inventoryv1alpha1.ValidationPhaseRunning, run.Status.Phase)
					require.Nil(t, run.Status.SelectedDatastoreID)
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(job), job))
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim))
					if tc.mode != "" || foreignDisk {
						run.Status.Phase = inventoryv1alpha1.ValidationPhaseFailed
						run.Status.ObservedGeneration = run.Generation
						require.NoError(t, client.Status().Update(ctx, run))
						require.ErrorContains(t, s.reconcileBenchmarkRun(ctx, *run, nil, nil, nil), "retained")
						require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(job), job))
						require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim))
						require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(pv), pv))
					}
				}
				return
			}
			require.Len(t, jobs.Items, 1)
			require.Equal(t, string(claim.UID), jobs.Items[0].Spec.Template.Annotations[validationClaimUIDAnnotation])
			require.Equal(t, tc.backing, run.Status.SelectedDatastoreID)
		})
	}
}

func TestBenchmarkChoosesImmediateClassForNewClaims(t *testing.T) {
	for _, name := range []string{"direct", "auto", "topology-disabled"} {
		for _, eligible := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/eligible=%t", name, eligible), func(t *testing.T) {
				ctx := context.Background()
				run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
					ObjectMeta: metav1.ObjectMeta{Name: name, Generation: 1, UID: "class-test-run"},
					Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(111)},
				}
				delayed := benchmarkFixtureClass("a-delayed", 111)
				delayed.VolumeBindingMode = ptr.To(storagev1.VolumeBindingWaitForFirstConsumer)
				static := benchmarkFixtureClass("b-static", 111)
				static.VolumeBindingMode = ptr.To(storagev1.VolumeBindingImmediate)
				static.Parameters["sharedFilesystemPath"] = "/application"
				dynamic := benchmarkFixtureClass("c-dynamic", 111)
				dynamic.VolumeBindingMode = ptr.To(storagev1.VolumeBindingImmediate)
				dynamic.Parameters["driver"] = "cephfs"
				badPolicy := benchmarkFixtureClass("d-invalid-policy", 111)
				badPolicy.Parameters["datastoreSelectionPolicy"] = "ordred"
				disjoint := benchmarkFixtureClass("e-disjoint", 111)
				disjoint.AllowedTopologies = []corev1.TopologySelectorTerm{{MatchLabelExpressions: []corev1.TopologySelectorLabelRequirement{{Key: opennebula.SystemDatastoreTopologyKey, Values: []string{"105"}}}}}
				immediate := benchmarkFixtureClass("z-immediate", 111)
				immediate.AllowedTopologies = []corev1.TopologySelectorTerm{{MatchLabelExpressions: []corev1.TopologySelectorLabelRequirement{{Key: opennebula.SystemDatastoreTopologyKey, Values: []string{"104"}}}}}
				immediate.VolumeBindingMode = ptr.To(storagev1.VolumeBindingImmediate)
				immediate.Parameters["datastoreSelectionPolicy"] = " ORDERED "
				if !eligible {
					immediate.Parameters["datastoreIDs"] = "222"
				}
				scheme := runtime.NewScheme()
				require.NoError(t, corev1.AddToScheme(scheme))
				require.NoError(t, batchv1.AddToScheme(scheme))
				require.NoError(t, storagev1.AddToScheme(scheme))
				require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
				client := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run).
					WithObjects(run, benchmarkAdmissionDatastore(), delayed, static, dynamic, badPolicy, disjoint, immediate).
					WithInterceptorFuncs(interceptor.Funcs{Create: createBenchmarkFixtureObject}).Build()
				ctrl, provider := benchmarkProviderFixture(t)
				provider.datastorePoolXML = `<DATASTORE_POOL><DATASTORE><ID>111</ID><NAME>images</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>ssh</TM_MAD><STATE>0</STATE><TEMPLATE><COMPATIBLE_SYS_DS>104</COMPATIBLE_SYS_DS></TEMPLATE></DATASTORE><DATASTORE><ID>104</ID><NAME>system</NAME><TYPE>SYSTEM</TYPE><TM_MAD>ssh</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>`
				s := &Syncer{client: client, apiReader: client, namespace: "default", ctrl: ctrl, validationTopologyDisabled: name == "topology-disabled"}
				classes := []storagev1.StorageClass{*delayed, *static, *dynamic, *badPolicy, *disjoint, *immediate}
				require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, classes))
				if name == "auto" {
					require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, classes))
				}
				var claims corev1.PersistentVolumeClaimList
				require.NoError(t, client.List(ctx, &claims))
				if name == "topology-disabled" {
					require.Len(t, claims.Items, 1)
					require.Equal(t, ptr.To("e-disjoint"), claims.Items[0].Spec.StorageClassName)
				} else if eligible {
					require.Len(t, claims.Items, 1)
					require.Equal(t, ptr.To("z-immediate"), claims.Items[0].Spec.StorageClassName)
				} else {
					require.Empty(t, claims.Items)
					var runs inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunList
					require.NoError(t, client.List(ctx, &runs))
					require.Len(t, runs.Items, 1)
					require.NotEqual(t, "auto", runs.Items[0].Name)
					require.Equal(t, inventoryv1alpha1.ValidationPhaseRunning, runs.Items[0].Status.Phase)
					require.Contains(t, runs.Items[0].Status.Message, "no eligible Immediate StorageClass selects OpenNebula datastore 111")
				}
				var jobs batchv1.JobList
				require.NoError(t, client.List(ctx, &jobs))
				require.Empty(t, jobs.Items)
			})
		}
	}
}

func TestNewValidationClaimsRequireVerifiedTopology(t *testing.T) {
	for _, request := range []string{"default benchmark", "explicit benchmark", "manual"} {
		for _, topology := range []string{"verified", "missing", "disabled"} {
			t.Run(request+"/"+topology, func(t *testing.T) {
				ctx := context.Background()
				ds := benchmarkAdmissionDatastore()
				if request == "manual" {
					ds.Spec.Validation.Mode = inventoryv1alpha1.DatastoreValidationModeManual
					ds.Spec.Validation.RunNonce = "fixture"
					ds.Spec.Validation.JobTemplate.StorageClassName = "local"
				}
				run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
					ObjectMeta: metav1.ObjectMeta{Name: "topology", Generation: 1, UID: "topology-run"},
					Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(111)},
				}
				if request == "explicit benchmark" {
					run.Spec.StorageClassName = "local"
				}
				class := benchmarkFixtureClass("local", 111)
				scheme := rc4FixtureScheme(t)
				require.NoError(t, storagev1.AddToScheme(scheme))
				client := ctrlfake.NewClientBuilder().WithScheme(scheme).
					WithStatusSubresource(run, ds).WithObjects(run, ds, class).
					WithInterceptorFuncs(interceptor.Funcs{Create: createBenchmarkFixtureObject}).Build()
				ctrl, provider := benchmarkProviderFixture(t)
				if topology != "verified" {
					provider.mu.Lock()
					provider.datastorePoolXML = `<DATASTORE_POOL><DATASTORE><ID>111</ID><NAME>images</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>ssh</TM_MAD><STATE>0</STATE><TEMPLATE><COMPATIBLE_SYS_DS>104</COMPATIBLE_SYS_DS></TEMPLATE></DATASTORE></DATASTORE_POOL>`
					provider.mu.Unlock()
				}
				s := &Syncer{client: client, apiReader: client, namespace: "default", ctrl: ctrl, validationTopologyDisabled: topology == "disabled"}
				if request == "manual" {
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
					require.NoError(t, s.reconcileValidation(ctx, ds))
				} else {
					require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, []storagev1.StorageClass{*class}))
				}
				var claims corev1.PersistentVolumeClaimList
				require.NoError(t, client.List(ctx, &claims))
				if topology == "missing" {
					require.Empty(t, claims.Items)
					if request == "manual" {
						require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
						require.Contains(t, ds.Status.Validation.Message, "topology does not match verified system datastores")
					} else {
						require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
						if request == "default benchmark" {
							require.Contains(t, run.Status.Message, "no eligible Immediate StorageClass")
						} else {
							require.Contains(t, run.Status.Message, "topology does not match verified system datastores")
						}
					}
					return
				}
				require.Len(t, claims.Items, 1)
				require.Equal(t, ptr.To("local"), claims.Items[0].Spec.StorageClassName)
			})
		}
	}
}

func TestValidationClaimRejectsStorageClassReplacementDuringAdmission(t *testing.T) {
	for _, kind := range []string{"benchmark", "manual"} {
		for _, change := range []string{"same selector and mode", "different datastore", "different binding mode", "initial delayed class", "initial static path", "initial unsupported policy", "initial inherited unsupported policy", "disjoint topology", "backend excluded", "replacement static path", "replacement unsupported policy", "maintenance during final class read", "replacement after final class read"} {
			t.Run(kind+"/"+change, func(t *testing.T) {
				ctx := context.Background()
				ds := benchmarkAdmissionDatastore()
				ds.UID = "datastore"
				ds.Spec.Validation.Mode = inventoryv1alpha1.DatastoreValidationModeManual
				ds.Spec.Validation.RunNonce = "fixture"
				ds.Spec.Validation.JobTemplate.StorageClassName = "local"
				run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
					ObjectMeta: metav1.ObjectMeta{Name: "benchmark", Generation: 1, UID: "benchmark"},
					Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(111), StorageClassName: "local"},
				}
				class := benchmarkFixtureClass("local", 111)
				switch change {
				case "initial static path":
					class.Parameters["sharedFilesystemPath"] = "/application"
				case "initial delayed class":
					class.VolumeBindingMode = ptr.To(storagev1.VolumeBindingWaitForFirstConsumer)
				case "initial unsupported policy":
					class.Parameters["datastoreSelectionPolicy"] = "ordred"
				case "disjoint topology":
					class.AllowedTopologies = []corev1.TopologySelectorTerm{{MatchLabelExpressions: []corev1.TopologySelectorLabelRequirement{{Key: opennebula.SystemDatastoreTopologyKey, Values: []string{"105"}}}}}
				}
				scheme := runtime.NewScheme()
				require.NoError(t, corev1.AddToScheme(scheme))
				require.NoError(t, batchv1.AddToScheme(scheme))
				require.NoError(t, storagev1.AddToScheme(scheme))
				require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
				var changed bool
				var replaceErr error
				classReads := 0
				client := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(ds, run).WithObjects(ds, run, class).
					WithInterceptorFuncs(interceptor.Funcs{
						Create: createBenchmarkFixtureObject,
						Get: func(ctx context.Context, c ctrlclient.WithWatch, key ctrlclient.ObjectKey, obj ctrlclient.Object, opts ...ctrlclient.GetOption) error {
							if _, ok := obj.(*storagev1.StorageClass); ok {
								classReads++
								if classReads == 2 && change == "maintenance during final class read" {
									fresh := &inventoryv1alpha1.OpenNebulaDatastore{}
									require.NoError(t, c.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), fresh))
									fresh.Spec.MaintenanceMode = true
									require.NoError(t, c.Update(ctx, fresh))
									changed = true
								}
							}
							if change == "replacement after final class read" && classReads == 2 && !changed {
								_, benchmark := obj.(*inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun)
								_, manual := obj.(*inventoryv1alpha1.OpenNebulaDatastore)
								if (kind == "benchmark" && benchmark) || (kind == "manual" && manual) {
									require.NoError(t, c.Delete(ctx, class))
									replacement := benchmarkFixtureClass("local", 222)
									replacement.UID = "replacement-class"
									require.NoError(t, c.Create(ctx, replacement))
									changed = true
								}
							}
							return c.Get(ctx, key, obj, opts...)
						},
					}).Build()
				ctrl, provider := benchmarkProviderFixture(t)
				s := &Syncer{client: client, apiReader: client, namespace: "default", ctrl: ctrl}
				if change == "initial inherited unsupported policy" {
					s.validationDefaultPolicy = "ordred"
				}
				if change == "backend excluded" {
					s.validationAllowedTypes = []string{"local"}
				}
				provider.mu.Lock()
				provider.beforeDatastoreRead = func() {
					if strings.HasPrefix(change, "initial ") || change == "disjoint topology" || change == "backend excluded" || change == "maintenance during final class read" || change == "replacement after final class read" || changed {
						return
					}
					changed = true
					replaceErr = client.Delete(ctx, class)
					if replaceErr != nil {
						return
					}
					replacement := class.DeepCopy()
					replacement.UID, replacement.ResourceVersion = "replacement-class", ""
					if change == "different datastore" {
						replacement.Parameters["datastoreIDs"] = "222"
					}
					if change == "replacement static path" {
						replacement.Parameters["sharedFilesystemPath"] = "/application"
					}
					if change == "different binding mode" {
						replacement.VolumeBindingMode = ptr.To(storagev1.VolumeBindingWaitForFirstConsumer)
					}
					if change == "replacement unsupported policy" {
						replacement.Parameters["datastoreSelectionPolicy"] = "ordred"
					}
					replaceErr = client.Create(ctx, replacement)
				}
				provider.mu.Unlock()
				var message string
				if kind == "manual" {
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
					err := s.reconcileValidation(ctx, ds)
					if change != "maintenance during final class read" || !apierrors.IsConflict(err) {
						require.NoError(t, err)
					}
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
					message = ds.Status.Validation.Message
				} else {
					require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, nil))
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
					message = run.Status.Message
				}
				provider.mu.Lock()
				require.Equal(t, !strings.HasPrefix(change, "initial ") && change != "disjoint topology" && change != "backend excluded", changed)
				require.NoError(t, replaceErr)
				provider.mu.Unlock()
				if change == "replacement after final class read" {
					var claims corev1.PersistentVolumeClaimList
					require.NoError(t, client.List(ctx, &claims))
					require.Len(t, claims.Items, 1)
					require.Equal(t, "111", claims.Items[0].Annotations[inventoryv1alpha1.ValidationClaimDatastoreAnnotation])
					require.Empty(t, claims.Items[0].OwnerReferences)
					request := "OpenNebulaDatastoreBenchmarkRun/benchmark/benchmark/1"
					if kind == "manual" {
						request = "OpenNebulaDatastore/" + ds.Name + "/datastore/fixture"
					}
					require.Equal(t, request, claims.Items[0].Annotations[inventoryv1alpha1.ValidationClaimRequestAnnotation])
					require.Equal(t, "local", ptr.Deref(claims.Items[0].Spec.StorageClassName, ""))
					var jobs batchv1.JobList
					require.NoError(t, client.List(ctx, &jobs))
					require.Empty(t, jobs.Items)
					return
				}
				if change == "maintenance during final class read" {
					require.Equal(t, 2, classReads)
					if kind == "benchmark" {
						require.Contains(t, message, "inventory authority rejected datastore 111")
					}
				} else if change == "initial static path" || change == "replacement static path" {
					require.Contains(t, message, "CephFS inventory fio is disabled in RC1")
				} else if change == "different datastore" {
					require.Contains(t, message, "must select only OpenNebula datastore 111")
				} else if change == "different binding mode" || change == "initial delayed class" {
					require.Contains(t, message, "must use Immediate volume binding")
				} else if strings.HasSuffix(change, "unsupported policy") {
					require.Contains(t, message, "unsupported datastore selection policy")
				} else if change == "disjoint topology" {
					require.Contains(t, message, "topology does not match verified system datastores")
				} else if change == "backend excluded" {
					require.Contains(t, message, "backend not allowed by the CSI controller")
				} else {
					require.Contains(t, message, "identity changed before claim creation")
				}
				var claims corev1.PersistentVolumeClaimList
				require.NoError(t, client.List(ctx, &claims))
				require.Empty(t, claims.Items)
			})
		}
	}
}

func TestManualValidationRequiresRequestedBinding(t *testing.T) {
	for _, tc := range []struct {
		name    string
		backing *int
		mode    opennebula.SharedVolumeMode
		message string
	}{
		{name: "unbound singleton class", message: "waiting for a verified binding"},
		{name: "different datastore", backing: ptr.To(222), message: "backed by datastore 222, expected 111"},
		{name: "bound delayed claim", backing: ptr.To(111), message: "validation job created"},
		{name: "terminating datastore", backing: ptr.To(111), message: "inventory authority rejected datastore 111"},
		{name: "retained disk rebound", backing: ptr.To(111), message: "does not prove disposable native disk backing"},
		{name: "unverifiable legacy disk", backing: ptr.To(111), message: "does not prove disposable native disk backing"},
		{name: "wrong disk handle", backing: ptr.To(111), message: "does not prove disposable native disk backing"},
		{name: "wrong provider disk owner", backing: ptr.To(111), message: "does not prove disposable native disk backing"},
		{name: "static CephFS binding", backing: ptr.To(111), mode: opennebula.SharedVolumeModeStatic, message: "CephFS inventory fio is disabled in RC1"},
		{name: "forged CephFS path", backing: ptr.To(111), mode: opennebula.SharedVolumeModeDynamic, message: "CephFS inventory fio is disabled in RC1"},
		{name: "dynamic CephFS binding", backing: ptr.To(111), mode: opennebula.SharedVolumeModeDynamic, message: "CephFS inventory fio is disabled in RC1"},
		{name: "competing authority during PV read", backing: ptr.To(111), message: "ambiguous inventory datastore authority"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			ds := benchmarkAdmissionDatastore()
			ds.UID = "validated-datastore"
			if tc.name == "terminating datastore" {
				now := metav1.Now()
				ds.DeletionTimestamp = &now
				ds.Finalizers = []string{"fixture.test/hold"}
			}
			ds.Spec.Validation.Mode = inventoryv1alpha1.DatastoreValidationModeManual
			ds.Spec.Validation.RunNonce = "fixture"
			ds.Spec.Validation.JobTemplate.StorageClassName = "local"
			ctrl, provider := benchmarkProviderFixture(t)
			s := &Syncer{namespace: "default", ctrl: ctrl, kube: fake.NewSimpleClientset()}
			claim, err := s.buildValidationPVC(ds, inventoryv1alpha1.ValidationResourceName(validationPVCPrefix, ds.Name, "fixture"))
			require.NoError(t, err)
			claim.UID = "manual-claim"
			scheme := runtime.NewScheme()
			require.NoError(t, corev1.AddToScheme(scheme))
			require.NoError(t, batchv1.AddToScheme(scheme))
			require.NoError(t, storagev1.AddToScheme(scheme))
			require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
			builder := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(ds)
			var pv *corev1.PersistentVolume
			foreignDisk := false
			if tc.backing != nil {
				pv = validationBindingFixture(t, provider, claim, *tc.backing, tc.mode)
				foreignDisk = alterValidationDiskBinding(provider, claim, pv, tc.name)
				if tc.name == "forged CephFS path" {
					metadata, err := opennebula.DecodeSharedVolumeID(pv.Spec.CSI.VolumeHandle)
					require.NoError(t, err)
					metadata.Subpath = "/application"
					pv.Spec.CSI.VolumeHandle, err = opennebula.EncodeSharedVolumeID(metadata)
					require.NoError(t, err)
					foreignDisk = true
				}
				builder.WithObjects(pv)
			}
			class := benchmarkFixtureClass("local", 111)
			class.VolumeBindingMode = ptr.To(storagev1.VolumeBindingWaitForFirstConsumer)
			competingRecordCreated := false
			client := builder.WithObjects(ds, claim, class).
				WithInterceptorFuncs(interceptor.Funcs{Create: createBenchmarkFixtureObject, Get: func(ctx context.Context, c ctrlclient.WithWatch, key ctrlclient.ObjectKey, obj ctrlclient.Object, opts ...ctrlclient.GetOption) error {
					if _, pv := obj.(*corev1.PersistentVolume); pv && tc.name == "competing authority during PV read" && !competingRecordCreated {
						competitor := benchmarkAdmissionDatastore()
						competitor.Name = "competing-record"
						require.NoError(t, c.Create(ctx, competitor))
						competingRecordCreated = true
					}
					return c.Get(ctx, key, obj, opts...)
				}}).Build()
			s.client, s.apiReader = client, client
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))

			require.NoError(t, s.reconcileValidation(ctx, ds))
			var jobs batchv1.JobList
			require.NoError(t, client.List(ctx, &jobs))
			if tc.name == "bound delayed claim" {
				require.Len(t, jobs.Items, 1)
			} else {
				require.Empty(t, jobs.Items)
			}
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
			require.Contains(t, ds.Status.Validation.Message, tc.message)
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim))
			if tc.mode != "" || foreignDisk {
				job := testManualValidationJob(t, s, ds, inventoryv1alpha1.ValidationResourceName(validationJobPrefix, ds.Name, "fixture"), claim.Name)
				bindValidationJobClaim(job, claim)
				job.UID = "old-job"
				markValidationJobComplete(job)
				require.NoError(t, client.Create(ctx, job))
				s.kube = fake.NewSimpleClientset(successfulValidationPod(job))
				require.NoError(t, s.reconcileValidation(ctx, ds))
				require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
				require.Equal(t, inventoryv1alpha1.ValidationPhaseRunning, ds.Status.Validation.Phase)
				require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(job), job))
				require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim))
				if tc.mode != "" || foreignDisk {
					ds.Status.Validation.Phase = inventoryv1alpha1.ValidationPhaseFailed
					require.NoError(t, client.Status().Update(ctx, ds))
					require.ErrorContains(t, s.reconcileValidation(ctx, ds), "retained")
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(job), job))
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim))
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(pv), pv))
				}
			}
		})
	}
}

func TestManualValidationRetriesOwnedCleanup(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	ds := benchmarkAdmissionDatastore()
	ds.UID = "manual-datastore"
	ds.CreationTimestamp = metav1.NewTime(base)
	ds.Spec.Validation.Mode = inventoryv1alpha1.DatastoreValidationModeManual
	ds.Spec.Validation.RunNonce = "manual"
	ds.Spec.Validation.JobTemplate.StorageClassName = "local"
	ctrl, provider := benchmarkProviderFixture(t)
	s := &Syncer{ctrl: ctrl, namespace: "default", kube: fake.NewSimpleClientset()}
	pvcName := inventoryv1alpha1.ValidationResourceName(validationPVCPrefix, ds.Name, "manual")
	jobName := inventoryv1alpha1.ValidationResourceName(validationJobPrefix, ds.Name, "manual")
	claim, err := s.buildValidationPVC(ds, pvcName)
	require.NoError(t, err)
	job := testManualValidationJob(t, s, ds, jobName, pvcName)
	claim.UID, job.UID = "claim", "job"
	claim.CreationTimestamp = metav1.NewTime(base.Add(time.Minute))
	job.CreationTimestamp = metav1.NewTime(base.Add(2 * time.Minute))
	markValidationJobComplete(job)
	s.kube = fake.NewSimpleClientset(successfulValidationPod(job))
	pv := benchmarkFixtureBind(provider, claim, 111)
	started := metav1.NewTime(base.Add(3 * time.Minute))
	ds.Status.Validation = inventoryv1alpha1.OpenNebulaDatastoreValidationStatus{
		LastRunNonce: "manual", JobName: jobName, LastRunTime: &started, Phase: inventoryv1alpha1.ValidationPhaseRunning,
	}
	enrollValidationResultFixture(t, job, claim, pv, ds.Generation)
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, batchv1.AddToScheme(scheme))
	require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
	require.Empty(t, claim.OwnerReferences)
	forbidPVCDelete := true
	pvcDeleteAttempts := 0
	client := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(ds).WithObjects(ds, claim, job, pv).
		WithInterceptorFuncs(interceptor.Funcs{Delete: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.DeleteOption) error {
			if _, deletingDatastore := obj.(*inventoryv1alpha1.OpenNebulaDatastore); deletingDatastore {
				return c.Delete(ctx, obj, opts...)
			}
			preconditions := (&ctrlclient.DeleteOptions{}).ApplyOptions(opts).Preconditions
			require.NotNil(t, preconditions)
			require.Equal(t, obj.GetUID(), *preconditions.UID)
			require.Equal(t, obj.GetResourceVersion(), *preconditions.ResourceVersion)
			if _, isClaim := obj.(*corev1.PersistentVolumeClaim); isClaim {
				pvcDeleteAttempts++
				if forbidPVCDelete {
					return apierrors.NewForbidden(schema.GroupResource{Resource: "persistentvolumeclaims"}, obj.GetName(), errors.New("fixture permission denied"))
				}
			}
			return c.Delete(ctx, obj, opts...)
		}}).Build()
	s.client, s.apiReader = client, client
	key := ctrlclient.ObjectKeyFromObject(ds)
	require.NoError(t, client.Get(ctx, key, ds))
	err = s.reconcileValidation(ctx, ds)
	require.NoError(t, client.Get(ctx, key, ds))
	require.ErrorContains(t, err, "verify its request attribution to OpenNebulaDatastore")
	require.Equal(t, inventoryv1alpha1.ValidationPhaseSucceeded, ds.Status.Validation.Phase)
	require.True(t, apierrors.IsNotFound(client.Get(ctx, ctrlclient.ObjectKey{Namespace: "default", Name: jobName}, job)))
	require.True(t, apierrors.IsForbidden(err))
	require.Equal(t, 1, pvcDeleteAttempts)
	require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim))
	require.Empty(t, claim.OwnerReferences)
	require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(pv), pv))

	forbidPVCDelete = false
	pv.Spec.ClaimRef.UID = "wrong-claim"
	require.NoError(t, client.Update(ctx, pv))
	require.ErrorContains(t, s.reconcileValidation(ctx, ds), "does not verify its binding")
	require.Equal(t, 1, pvcDeleteAttempts)
	require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim))
	pv.Spec.ClaimRef.UID = claim.UID
	require.NoError(t, client.Update(ctx, pv))
	require.NoError(t, s.reconcileValidation(ctx, ds))
	require.Equal(t, 2, pvcDeleteAttempts)
	require.True(t, apierrors.IsNotFound(client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim)))
}

func TestBenchmarkAdmissionRechecksRunAndClaimAfterProviderRead(t *testing.T) {
	for _, tc := range []struct {
		name       string
		mutateRead int
		replacePVC bool
		wantPVCs   int
	}{
		{name: "delete run before PVC", mutateRead: 1},
		{name: "delete run before Job", mutateRead: 2, wantPVCs: 1},
		{name: "replace retained PVC before Job", mutateRead: 1, replacePVC: true, wantPVCs: 1},
		{name: "delete auto before expansion", mutateRead: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			name := "bench"
			if tc.name == "delete auto before expansion" {
				name = "auto"
			}
			run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
				ObjectMeta: metav1.ObjectMeta{Name: name, Generation: 1, UID: "bench-run", Finalizers: []string{benchmarkFinalizer}},
				Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(111), StorageClassName: "local"},
			}
			scheme := runtime.NewScheme()
			require.NoError(t, storagev1.AddToScheme(scheme))
			require.NoError(t, corev1.AddToScheme(scheme))
			require.NoError(t, batchv1.AddToScheme(scheme))
			require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
			ctrl, provider := benchmarkProviderFixture(t)
			s := &Syncer{namespace: "default", ctrl: ctrl}
			builder := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run, &corev1.PersistentVolumeClaim{}).
				WithObjects(run, benchmarkAdmissionDatastore(), benchmarkFixtureClass("local", 111)).
				WithInterceptorFuncs(interceptor.Funcs{Create: createBenchmarkFixtureObject})
			var retained *corev1.PersistentVolumeClaim
			if tc.replacePVC {
				var err error
				retained, err = s.buildBenchmarkPVC(run, "local", inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run))
				require.NoError(t, err)
				retained.UID = "old-claim"
				builder.WithObjects(retained, benchmarkFixtureBind(provider, retained, 111))
			}
			client := builder.Build()
			s.client, s.apiReader = client, client
			var reads int
			var mutationErr error
			provider.mu.Lock()
			provider.beforeDatastoreRead = func() {
				reads++
				if reads != tc.mutateRead {
					return
				}
				if retained == nil {
					mutationErr = client.Delete(ctx, run.DeepCopy())
					return
				}
				mutationErr = client.Delete(ctx, retained.DeepCopy())
				if mutationErr == nil {
					replacement := retained.DeepCopy()
					replacement.UID, replacement.ResourceVersion = "replacement-claim", ""
					mutationErr = client.Create(ctx, replacement)
				}
			}
			provider.mu.Unlock()

			require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, nil))
			if tc.mutateRead == 2 {
				bindBenchmarkFixtureClaim(t, provider, client, inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run), 111)
				require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, nil))
			}
			provider.mu.Lock()
			observedReads, updateErr := reads, mutationErr
			provider.mu.Unlock()
			require.Equal(t, tc.mutateRead, observedReads)
			require.NoError(t, updateErr)
			var runs inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunList
			var jobs batchv1.JobList
			var pvcs corev1.PersistentVolumeClaimList
			require.NoError(t, client.List(ctx, &runs))
			require.NoError(t, client.List(ctx, &jobs))
			require.NoError(t, client.List(ctx, &pvcs))
			require.Empty(t, jobs.Items)
			require.Len(t, runs.Items, 1)
			require.Equal(t, run.UID, runs.Items[0].UID)
			require.Len(t, pvcs.Items, tc.wantPVCs)
			if tc.replacePVC {
				require.Equal(t, types.UID("replacement-claim"), pvcs.Items[0].UID)
			} else {
				require.False(t, runs.Items[0].DeletionTimestamp.IsZero())
			}
		})
	}
}

func TestValidationBackingRecheckedAtPointOfUse(t *testing.T) {
	for _, workflow := range []string{"benchmark", "manual"} {
		for _, tc := range []struct{ stage, change, want string }{
			{"provider", "unchanged", ""},
			{"provider", "terminating", "does not verify its binding"},
			{"provider", "rebound", "does not verify its binding"},
			{"provider", "changed image pin", "changed after backing verification"},
			{"final authority", "terminating", "does not verify its binding"},
			{"current result", "terminating", "does not verify its binding"},
			{"current result", "claim terminating", "changed during datastore verification"},
			{"cleanup", "changed image pin", "changed after backing verification"},
			{"cleanup", "claim terminating", "changed during datastore verification"},
		} {
			t.Run(workflow+"/"+tc.stage+"/"+tc.change, func(t *testing.T) {
				ctx := context.Background()
				scheme := runtime.NewScheme()
				require.NoError(t, corev1.AddToScheme(scheme))
				require.NoError(t, batchv1.AddToScheme(scheme))
				require.NoError(t, storagev1.AddToScheme(scheme))
				require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
				ds := benchmarkAdmissionDatastore()
				ds.Spec.Validation.Mode = inventoryv1alpha1.DatastoreValidationModeManual
				ds.Spec.Validation.RunNonce = "fixture"
				ds.Spec.Validation.JobTemplate.StorageClassName = "local"
				run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
					ObjectMeta: metav1.ObjectMeta{Name: "pv-race", Generation: 1, UID: "pv-race-run", Finalizers: []string{benchmarkFinalizer}},
					Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(111), StorageClassName: "local"},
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
				claim.UID = "claim-kept"
				if tc.change == "claim terminating" {
					claim.Finalizers = []string{"kubernetes.io/pvc-protection"}
				}
				pv := benchmarkFixtureBind(provider, claim, 111)
				pv.Finalizers = []string{"fixture.test/hold"}
				mutations := 0
				changePV := func(c ctrlclient.Client) error {
					mutations++
					if tc.change == "terminating" {
						return c.Delete(ctx, pv.DeepCopy())
					}
					var current corev1.PersistentVolume
					if err := c.Get(ctx, ctrlclient.ObjectKeyFromObject(pv), &current); err != nil {
						return err
					}
					if tc.change == "rebound" {
						current.Spec.ClaimRef.UID = "another-claim"
					} else {
						current.Spec.CSI.VolumeAttributes[opennebula.ValidationImageIDAttribute] = "987"
					}
					return c.Update(ctx, &current)
				}
				builder := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run, ds, claim)
				if tc.stage == "current result" || tc.stage == "cleanup" {
					var job *batchv1.Job
					if workflow == "manual" {
						job = testManualValidationJob(t, s, ds, inventoryv1alpha1.ValidationResourceName(validationJobPrefix, ds.Name, "fixture"), claim.Name)
					} else {
						job = testBenchmarkJob(t, s, run, inventoryv1alpha1.BenchmarkResourceName(benchmarkJobPrefix, *run), claim.Name)
					}
					job.UID = "completed-job"
					markValidationJobComplete(job)
					generation := run.Generation
					if workflow == "manual" {
						generation = ds.Generation
					}
					enrollValidationResultFixture(t, job, claim, pv, generation)
					s.kube = fake.NewSimpleClientset(successfulValidationPod(job))
					builder.WithObjects(job)
					if tc.stage == "cleanup" {
						ds.Status.Validation.LastRunNonce = ds.Spec.Validation.RunNonce
						ds.Status.Validation.Phase = inventoryv1alpha1.ValidationPhaseSucceeded
						run.Status.ObservedGeneration = run.Generation
						run.Status.Phase = inventoryv1alpha1.ValidationPhaseSucceeded
						run.Status.DatastoreID = run.Spec.DatastoreID
					}
				}
				armed := false
				var authorityReads, claimReads, pvReads, claimDeletes int
				client := builder.WithObjects(ds, run, claim, pv, benchmarkFixtureClass("local", 111)).
					WithInterceptorFuncs(interceptor.Funcs{
						Create: createBenchmarkFixtureObject,
						List: func(ctx context.Context, c ctrlclient.WithWatch, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
							if err := c.List(ctx, list, opts...); err != nil {
								return err
							}
							if _, ok := list.(*inventoryv1alpha1.OpenNebulaDatastoreList); ok && tc.stage == "final authority" {
								authorityReads++
								if authorityReads == 2 {
									return changePV(c)
								}
							}
							return nil
						},
						Get: func(ctx context.Context, c ctrlclient.WithWatch, key ctrlclient.ObjectKey, object ctrlclient.Object, opts ...ctrlclient.GetOption) error {
							if err := c.Get(ctx, key, object, opts...); err != nil {
								return err
							}
							if _, ok := object.(*corev1.PersistentVolumeClaim); ok && armed && tc.stage == "current result" && tc.change != "claim terminating" {
								claimReads++
								if claimReads == 2 {
									return changePV(c)
								}
							}
							if _, ok := object.(*corev1.PersistentVolume); ok && armed && tc.change == "claim terminating" {
								pvReads++
								if pvReads == 2 {
									mutations++
									return c.Delete(ctx, claim.DeepCopy())
								}
							}
							return nil
						},
						Delete: func(ctx context.Context, c ctrlclient.WithWatch, object ctrlclient.Object, opts ...ctrlclient.DeleteOption) error {
							if _, claim := object.(*corev1.PersistentVolumeClaim); claim {
								claimDeletes++
							}
							if err := c.Delete(ctx, object, opts...); err != nil {
								return err
							}
							if _, job := object.(*batchv1.Job); job && tc.stage == "cleanup" && tc.change != "claim terminating" {
								return changePV(c)
							}
							return nil
						},
					}).Build()
				s.client, s.apiReader = client, client
				require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
				require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
				require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim))
				observedClaim := claim.DeepCopy()
				var reads int
				var mutationErr error
				provider.mu.Lock()
				provider.beforeDatastoreRead = func() {
					reads++
					if reads == 1 && tc.stage == "provider" && tc.change != "unchanged" {
						mutationErr = changePV(client)
					}
				}
				provider.mu.Unlock()

				armed = true
				var message string
				if workflow == "manual" {
					err = s.reconcileValidation(ctx, ds)
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
					message = ds.Status.Validation.Message
				} else {
					err = s.reconcileBenchmarkRun(ctx, *run, nil, nil, nil)
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
					message = run.Status.Message
				}
				provider.mu.Lock()
				observedReads, updateErr, observedMutations := reads, mutationErr, mutations
				provider.mu.Unlock()
				if tc.stage == "provider" || tc.stage == "final authority" {
					if tc.want == "" {
						require.Equal(t, 2, observedReads)
					} else {
						require.Equal(t, 1, observedReads)
					}
				}
				require.NoError(t, updateErr)
				require.Zero(t, claimDeletes)
				require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim))
				require.Equal(t, observedClaim.UID, claim.UID)
				if tc.change == "claim terminating" {
					require.False(t, claim.DeletionTimestamp.IsZero())
				} else if tc.want != "" {
					require.Equal(t, observedClaim, claim)
				}
				var currentPV corev1.PersistentVolume
				require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(pv), &currentPV))
				require.Equal(t, pv.UID, currentPV.UID)
				require.Equal(t, tc.change == "terminating", !currentPV.DeletionTimestamp.IsZero())
				var jobs batchv1.JobList
				require.NoError(t, client.List(ctx, &jobs))
				if tc.want == "" {
					require.NoError(t, err)
					require.Zero(t, observedMutations)
					require.Len(t, jobs.Items, 1)
					require.Equal(t, string(claim.UID), jobs.Items[0].Spec.Template.Annotations[validationClaimUIDAnnotation])
					require.Equal(t, string(jobs.Items[0].UID)+"/started", claim.Annotations[validationStartJobUID])
					require.False(t, ptr.Deref(jobs.Items[0].Spec.Suspend, true))
					require.Contains(t, message, "job created")
					return
				}
				require.Equal(t, 1, observedMutations)
				if tc.stage == "cleanup" {
					require.ErrorContains(t, err, tc.want)
					if tc.change == "claim terminating" {
						require.Len(t, jobs.Items, 1)
					} else {
						require.Empty(t, jobs.Items)
					}
				} else {
					require.NoError(t, err)
					if tc.stage == "current result" {
						require.Len(t, jobs.Items, 1)
						require.Equal(t, int32(1), jobs.Items[0].Status.Succeeded)
						if workflow == "manual" {
							require.Equal(t, inventoryv1alpha1.ValidationPhaseRunning, ds.Status.Validation.Phase)
						} else {
							require.Equal(t, inventoryv1alpha1.ValidationPhaseRunning, run.Status.Phase)
							latest, err := s.loadLatestBenchmarkResults(ctx)
							require.NoError(t, err)
							require.Empty(t, latest)
						}
					} else {
						require.Empty(t, jobs.Items)
					}
					require.Contains(t, message, "waiting for datastore verification")
					require.Contains(t, message, tc.want)
				}
			})
		}
	}
}

func TestValidationWritesRecheckDatastoreAfterOwnerRead(t *testing.T) {
	for _, tc := range []struct {
		name, drift, message string
		manual, bound        bool
	}{
		{"benchmark PVC", "maintenance", "inventory authority rejected datastore", false, false},
		{"benchmark Job", "termination", "inventory authority rejected datastore", false, true},
		{"benchmark Job claim read", "maintenance", "inventory authority rejected datastore", false, true},
		{"auto", "duplicate", "ambiguous inventory datastore authority", false, false},
		{"auto", "termination", "inventory authority rejected datastore", false, false},
		{"manual PVC", "duplicate", "ambiguous inventory datastore authority", true, false},
		{"manual PVC", "termination", "inventory authority rejected datastore", true, false},
		{"manual Job", "duplicate", "ambiguous inventory datastore authority", true, true},
		{"benchmark datastore edited", "generation", "inventory authority changed", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			runName := "benchmark"
			if tc.name == "auto" {
				runName = "auto"
			}
			run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
				ObjectMeta: metav1.ObjectMeta{Name: runName, Generation: 1, UID: "run", Finalizers: []string{benchmarkFinalizer}},
				Spec: inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{
					DatastoreID: ptr.To(111), StorageClassName: "local",
				},
			}
			ds := benchmarkAdmissionDatastore()
			ds.Finalizers = []string{"fixture.test/hold"}
			ds.Spec.Validation.Mode = inventoryv1alpha1.DatastoreValidationModeManual
			ds.Spec.Validation.RunNonce = "fixture"
			ds.Spec.Validation.JobTemplate.StorageClassName = "local"
			scheme := runtime.NewScheme()
			require.NoError(t, storagev1.AddToScheme(scheme))
			require.NoError(t, corev1.AddToScheme(scheme))
			require.NoError(t, batchv1.AddToScheme(scheme))
			require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
			ctrl, provider := benchmarkProviderFixture(t)
			s := &Syncer{namespace: "default", ctrl: ctrl}
			builder := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run, ds).
				WithObjects(run, ds, benchmarkFixtureClass("local", 111))
			if tc.bound {
				var claim *corev1.PersistentVolumeClaim
				var err error
				if tc.manual {
					claim, err = s.buildValidationPVC(ds, inventoryv1alpha1.ValidationResourceName(validationPVCPrefix, ds.Name, "fixture"))
				} else {
					claim, err = s.buildBenchmarkPVC(run, "local", inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run))
				}
				require.NoError(t, err)
				claim.UID = "original-claim"
				builder.WithObjects(claim, benchmarkFixtureBind(provider, claim, 111))
			}
			armed, injected, writes, claimReads, datastoreReads := false, false, 0, 0, 0
			inject := func(ctx context.Context, c ctrlclient.WithWatch) error {
				injected = true
				current := &inventoryv1alpha1.OpenNebulaDatastore{}
				require.NoError(t, c.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), current))
				switch tc.drift {
				case "maintenance":
					current.Spec.MaintenanceMode = true
					return c.Update(ctx, current)
				case "termination":
					return c.Delete(ctx, current)
				case "duplicate":
					duplicate := benchmarkAdmissionDatastore()
					duplicate.Name, duplicate.UID = "duplicate", "duplicate-uid"
					return c.Create(ctx, duplicate)
				case "generation":
					current.Generation++
					return c.Update(ctx, current)
				}
				return nil
			}
			client := builder.WithInterceptorFuncs(interceptor.Funcs{
				List: func(ctx context.Context, c ctrlclient.WithWatch, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
					if _, readingAuthority := list.(*inventoryv1alpha1.OpenNebulaDatastoreList); tc.manual && armed && readingAuthority {
						datastoreReads++
						if datastoreReads == 2 {
							if err := inject(ctx, c); err != nil {
								return err
							}
						}
					}
					return c.List(ctx, list, opts...)
				},
				Create: func(ctx context.Context, c ctrlclient.WithWatch, object ctrlclient.Object, opts ...ctrlclient.CreateOption) error {
					writes++
					return createBenchmarkFixtureObject(ctx, c, object, opts...)
				},
				Get: func(ctx context.Context, c ctrlclient.WithWatch, key ctrlclient.ObjectKey, object ctrlclient.Object, opts ...ctrlclient.GetOption) error {
					if err := c.Get(ctx, key, object, opts...); err != nil {
						return err
					}
					_, readingRun := object.(*inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun)
					_, readingClaim := object.(*corev1.PersistentVolumeClaim)
					if armed && readingClaim {
						claimReads++
					}
					finalRead := !tc.manual && readingRun
					if tc.name == "benchmark Job claim read" {
						finalRead = readingClaim && claimReads == 2
					}
					if !armed || injected || !finalRead {
						return nil
					}
					return inject(ctx, c)
				},
			}).Build()
			s.client, s.apiReader = client, client
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
			armed = true
			if tc.manual {
				err := s.reconcileValidation(ctx, ds)
				if tc.drift == "termination" {
					require.True(t, apierrors.IsConflict(err), "%v", err)
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
					require.False(t, ds.DeletionTimestamp.IsZero())
				} else {
					require.NoError(t, err)
					require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
					require.Contains(t, ds.Status.Validation.Message, tc.message)
				}
			} else {
				require.ErrorContains(t, s.reconcileBenchmarkRun(ctx, *run, nil, nil, nil), tc.message)
			}
			require.True(t, injected)
			require.Zero(t, writes)
			var claims corev1.PersistentVolumeClaimList
			require.NoError(t, client.List(ctx, &claims))
			if tc.bound {
				require.Len(t, claims.Items, 1)
				require.Equal(t, types.UID("original-claim"), claims.Items[0].UID)
			} else {
				require.Empty(t, claims.Items)
			}
		})
	}
}

func TestAutoBenchmarkExpansionReplaysExactChild(t *testing.T) {
	for _, scenario := range []string{"metadata conflict", "ambiguous create", "conflicting child", "consumed child deleted", "terminating unacknowledged child", "edited terminating unacknowledged child", "superseded request"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := context.Background()
			request := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
				ObjectMeta: metav1.ObjectMeta{Name: "auto", UID: "operator-auto", Generation: 1},
				Spec: inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{
					DatastoreID: ptr.To(111), StorageClassName: "local",
				},
			}
			ctrl, provider := benchmarkProviderFixture(t)
			scheme := rc4FixtureScheme(t)
			require.NoError(t, storagev1.AddToScheme(scheme))
			deleteAttempts, childrenCreated := 0, 0
			terminating := scenario == "terminating unacknowledged child" || scenario == "edited terminating unacknowledged child"
			lostCreate := scenario == "ambiguous create" || scenario == "conflicting child" || terminating || scenario == "superseded request"
			ambiguous := errors.New("benchmark child create response lost")
			client := ctrlfake.NewClientBuilder().WithScheme(scheme).
				WithStatusSubresource(request, &corev1.PersistentVolumeClaim{}).
				WithObjects(request, benchmarkAdmissionDatastore(), benchmarkFixtureClass("local", 111)).
				WithInterceptorFuncs(interceptor.Funcs{
					Create: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.CreateOption) error {
						err := createBenchmarkFixtureObject(ctx, c, obj, opts...)
						if _, child := obj.(*inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun); err == nil && child {
							childrenCreated++
							if lostCreate && childrenCreated == 1 {
								return ambiguous
							}
						}
						return err
					},
					Delete: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.DeleteOption) error {
						if obj.GetName() != "auto" {
							return c.Delete(ctx, obj, opts...)
						}
						preconditions := (&ctrlclient.DeleteOptions{}).ApplyOptions(opts).Preconditions
						require.NotNil(t, preconditions)
						require.Equal(t, request.UID, *preconditions.UID)
						require.Equal(t, obj.GetResourceVersion(), *preconditions.ResourceVersion)
						deleteAttempts++
						if deleteAttempts != 1 || lostCreate {
							return c.Delete(ctx, obj, opts...)
						}
						edit := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
						require.NoError(t, c.Get(ctx, ctrlclient.ObjectKey{Name: "auto"}, edit))
						edit.Annotations = map[string]string{"fixture.test/note": "metadata changed"}
						require.NoError(t, c.Update(ctx, edit))
						return apierrors.NewConflict(schema.GroupResource{Resource: "opennebuladatastorebenchmarkruns"}, "auto", errors.New("stale resourceVersion"))
					},
				}).Build()
			s := &Syncer{client: client, apiReader: client, namespace: "default", ctrl: ctrl}
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKey{Name: "auto"}, request))
			err := s.reconcileBenchmarkRun(ctx, *request, nil, nil, nil)
			if lostCreate {
				require.ErrorIs(t, err, ambiguous)
			} else {
				require.True(t, apierrors.IsConflict(err), "%v", err)
			}
			var before inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunList
			require.NoError(t, client.List(ctx, &before))
			require.Len(t, before.Items, 2)
			var child inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun
			for _, run := range before.Items {
				if run.Name != "auto" {
					child = run
				}
			}
			require.True(t, strings.HasPrefix(child.Name, "ds-111-"))
			require.Empty(t, child.Spec.Size)
			require.Empty(t, child.OwnerReferences)
			if scenario == "edited terminating unacknowledged child" {
				child.Generation++
				child.Spec.Size = "2Gi"
				require.NoError(t, client.Update(ctx, &child))
			}
			if scenario == "consumed child deleted" || terminating {
				require.NoError(t, client.Delete(ctx, &child))
				err := client.Get(ctx, ctrlclient.ObjectKeyFromObject(&child), &child)
				if terminating {
					require.NoError(t, err)
					require.False(t, child.DeletionTimestamp.IsZero())
					require.NoError(t, s.reconcileBenchmarkRun(ctx, child, nil, nil, nil))
				} else {
					require.True(t, apierrors.IsNotFound(err))
				}
				restarted := &Syncer{client: client, apiReader: client, namespace: "default", ctrl: ctrl}
				require.NoError(t, client.Get(ctx, ctrlclient.ObjectKey{Name: "auto"}, request))
				if terminating {
					require.Empty(t, request.Status.Message)
				}
				require.NoError(t, restarted.reconcileBenchmarkRun(ctx, *request, nil, nil, nil))
				require.NoError(t, restarted.reconcileBenchmarkRuns(ctx, nil, nil))
				var runs inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunList
				var claims corev1.PersistentVolumeClaimList
				var jobs batchv1.JobList
				require.NoError(t, client.List(ctx, &runs))
				require.NoError(t, client.List(ctx, &claims))
				require.NoError(t, client.List(ctx, &jobs))
				require.Empty(t, runs.Items)
				require.Empty(t, claims.Items)
				require.Empty(t, jobs.Items)
				require.Equal(t, 1, childrenCreated)
				return
			}
			if scenario == "superseded request" {
				require.NoError(t, client.Get(ctx, ctrlclient.ObjectKey{Name: "auto"}, request))
				request.Generation++
				require.NoError(t, client.Update(ctx, request))
				require.NoError(t, s.reconcileBenchmarkRun(ctx, child, nil, nil, nil))
				require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(&child), &child))
				require.False(t, child.DeletionTimestamp.IsZero())
				require.NoError(t, s.reconcileBenchmarkRun(ctx, child, nil, nil, nil))
				require.True(t, apierrors.IsNotFound(client.Get(ctx, ctrlclient.ObjectKeyFromObject(&child), &child)))
				require.NoError(t, s.reconcileBenchmarkRun(ctx, *request, nil, nil, nil))
				var runs inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunList
				require.NoError(t, client.List(ctx, &runs))
				require.Len(t, runs.Items, 1)
				require.NotEqual(t, child.Name, runs.Items[0].Name)
				require.Equal(t, 2, childrenCreated)
				return
			}
			if scenario == "conflicting child" {
				child.Spec.Size = "2Gi"
				require.NoError(t, client.Update(ctx, &child))
			}
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKey{Name: "auto"}, request))
			err = s.reconcileBenchmarkRun(ctx, *request, nil, nil, nil)
			var after inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunList
			require.NoError(t, client.List(ctx, &after))
			if scenario == "conflicting child" {
				require.ErrorContains(t, err, "both resources retained")
				require.Len(t, after.Items, 2)
				require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(&child), &child))
				require.Equal(t, "2Gi", child.Spec.Size)
				return
			}
			require.NoError(t, err)
			require.Len(t, after.Items, 1)
			require.Equal(t, child.UID, after.Items[0].UID)
			require.Equal(t, child.Name, after.Items[0].Name)
			require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, nil))
			var claims corev1.PersistentVolumeClaimList
			require.NoError(t, client.List(ctx, &claims))
			require.Len(t, claims.Items, 1)
			bindBenchmarkFixtureClaim(t, provider, client, claims.Items[0].Name, 111)
			require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, nil))
			var jobs batchv1.JobList
			require.NoError(t, client.List(ctx, &jobs))
			require.Len(t, jobs.Items, 1)
		})
	}
}

func TestAutoBenchmarkAcceptedHandoffSurvivesGenerationEdit(t *testing.T) {
	for _, scenario := range []string{
		"child first", "parent first", "accepted child disappeared", "accepted child replaced",
		"edited child parent first", "edited child first", "edited child without parent",
		"edited terminating child without parent", "edited terminating child with receipt", "edited terminating child parent first",
	} {
		t.Run(scenario, func(t *testing.T) {
			ctx := context.Background()
			parent := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
				ObjectMeta: metav1.ObjectMeta{Name: "auto", UID: "edited-auto", Generation: 1},
				Spec: inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{
					DatastoreID: ptr.To(111), StorageClassName: "local",
				},
			}
			ctrl, provider := benchmarkProviderFixture(t)
			scheme := rc4FixtureScheme(t)
			require.NoError(t, storagev1.AddToScheme(scheme))
			interrupted := errors.New("interrupted before releasing the accepted child")
			blockChildPatch := true
			client := ctrlfake.NewClientBuilder().WithScheme(scheme).
				WithStatusSubresource(parent, &corev1.PersistentVolumeClaim{}).
				WithObjects(parent, benchmarkAdmissionDatastore(), benchmarkFixtureClass("local", 111)).
				WithInterceptorFuncs(interceptor.Funcs{
					Create: createBenchmarkFixtureObject,
					Patch: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, patch ctrlclient.Patch, opts ...ctrlclient.PatchOption) error {
						if _, run := obj.(*inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun); run && obj.GetName() != "auto" && blockChildPatch {
							return interrupted
						}
						return c.Patch(ctx, obj, patch, opts...)
					},
				}).Build()
			s := &Syncer{client: client, apiReader: client, namespace: "default", ctrl: ctrl}
			parentKey := ctrlclient.ObjectKeyFromObject(parent)
			require.NoError(t, client.Get(ctx, parentKey, parent))
			require.ErrorIs(t, s.reconcileBenchmarkRun(ctx, *parent, nil, nil, nil), interrupted)
			require.NoError(t, client.Get(ctx, parentKey, parent))
			require.EqualValues(t, 1, parent.Status.ObservedGeneration)

			var runs inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunList
			require.NoError(t, client.List(ctx, &runs))
			require.Len(t, runs.Items, 2)
			var accepted inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun
			for _, run := range runs.Items {
				if run.Name != "auto" {
					accepted = run
				}
			}
			require.NotEmpty(t, accepted.UID)
			require.Contains(t, accepted.Finalizers, benchmarkAutoHandoff)
			acceptedKey := ctrlclient.ObjectKeyFromObject(&accepted)
			blockChildPatch = false
			if scenario == "accepted child disappeared" || scenario == "accepted child replaced" {
				require.NoError(t, s.reconcileBenchmarkRun(ctx, accepted, nil, nil, nil))
				live := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
				require.NoError(t, client.Get(ctx, acceptedKey, live))
				require.NoError(t, client.Delete(ctx, live))
				require.True(t, apierrors.IsNotFound(client.Get(ctx, acceptedKey, live)))
				if scenario == "accepted child replaced" {
					require.NoError(t, client.Create(ctx, &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
						ObjectMeta: metav1.ObjectMeta{Name: accepted.Name, UID: "foreign-child"},
						Spec:       accepted.Spec,
					}))
				}
			}
			if !strings.HasPrefix(scenario, "edited terminating") {
				parent.Generation++
				parent.Spec.Size = "2Gi"
				require.NoError(t, client.Update(ctx, parent))
			}

			restarted := &Syncer{client: client, apiReader: client, namespace: "default", ctrl: ctrl}
			if strings.HasPrefix(scenario, "edited ") {
				accepted.Generation++
				accepted.Spec.Size = "2Gi"
				require.NoError(t, client.Update(ctx, &accepted))
				withoutParent := strings.HasSuffix(scenario, "without parent")
				terminating := strings.HasPrefix(scenario, "edited terminating")
				if withoutParent {
					require.NoError(t, client.Delete(ctx, parent))
				}
				if terminating {
					require.NoError(t, client.Delete(ctx, &accepted))
				}
				require.NoError(t, client.Get(ctx, acceptedKey, &accepted))
				first := accepted
				if strings.HasSuffix(scenario, "parent first") {
					first = *parent
				}
				err := restarted.reconcileBenchmarkRun(ctx, first, nil, nil, nil)
				if terminating {
					require.NoError(t, err)
					require.NoError(t, restarted.reconcileBenchmarkRuns(ctx, nil, nil))
					require.True(t, apierrors.IsNotFound(client.Get(ctx, acceptedKey, &accepted)))
					require.True(t, apierrors.IsNotFound(client.Get(ctx, parentKey, parent)))
					var runs inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunList
					require.NoError(t, client.List(ctx, &runs))
					require.Empty(t, runs.Items)
					var claims corev1.PersistentVolumeClaimList
					require.NoError(t, client.List(ctx, &claims))
					require.Empty(t, claims.Items)
					return
				}
				require.ErrorContains(t, err, "changed from its creation generation")
				require.NoError(t, restarted.reconcileBenchmarkRuns(ctx, nil, nil))
				require.NoError(t, client.Get(ctx, acceptedKey, &accepted))
				require.Contains(t, accepted.Finalizers, benchmarkAutoHandoff)
				require.EqualValues(t, 2, accepted.Generation)
				require.Equal(t, "2Gi", accepted.Spec.Size)
				require.Equal(t, terminating, !accepted.DeletionTimestamp.IsZero())
				if !withoutParent {
					require.NoError(t, client.Get(ctx, parentKey, parent))
					require.EqualValues(t, 1, parent.Status.ObservedGeneration)
				}
				var claims corev1.PersistentVolumeClaimList
				require.NoError(t, client.List(ctx, &claims))
				require.Empty(t, claims.Items)
				return
			}
			if scenario == "child first" {
				require.NoError(t, restarted.reconcileBenchmarkRun(ctx, accepted, nil, nil, nil))
			}
			err := restarted.reconcileBenchmarkRun(ctx, *parent, nil, nil, nil)
			if scenario == "accepted child replaced" {
				require.ErrorContains(t, err, "differs from the recorded receipt")
				require.NoError(t, client.Get(ctx, parentKey, parent))
				require.EqualValues(t, 1, parent.Status.ObservedGeneration)
				require.NoError(t, client.Get(ctx, acceptedKey, &accepted))
				require.Equal(t, types.UID("foreign-child"), accepted.UID)
				return
			}
			require.NoError(t, err)
			require.True(t, apierrors.IsNotFound(client.Get(ctx, parentKey, parent)))
			wantSizes := map[string]int{"": 1, "2Gi": 1}
			if scenario == "accepted child disappeared" {
				delete(wantSizes, "")
			} else {
				live := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
				require.NoError(t, client.Get(ctx, acceptedKey, live))
				require.Equal(t, accepted.UID, live.UID)
				require.True(t, live.DeletionTimestamp.IsZero())
				require.NotContains(t, live.Finalizers, benchmarkAutoHandoff)
			}
			require.NoError(t, client.List(ctx, &runs))
			sizes := make(map[string]int)
			jobCounts := make(map[types.UID]int)
			for _, run := range runs.Items {
				sizes[run.Spec.Size]++
				jobCounts[run.UID] = 1
			}
			require.Equal(t, wantSizes, sizes)
			require.NoError(t, restarted.reconcileBenchmarkRuns(ctx, nil, nil))
			var claims corev1.PersistentVolumeClaimList
			require.NoError(t, client.List(ctx, &claims))
			require.Len(t, claims.Items, len(wantSizes))
			for _, claim := range claims.Items {
				bindBenchmarkFixtureClaim(t, provider, client, claim.Name, 111)
			}
			require.NoError(t, restarted.reconcileBenchmarkRuns(ctx, nil, nil))
			require.NoError(t, restarted.reconcileBenchmarkRuns(ctx, nil, nil))
			var jobs batchv1.JobList
			require.NoError(t, client.List(ctx, &jobs))
			actualJobCounts := make(map[types.UID]int)
			for _, job := range jobs.Items {
				owner := metav1.GetControllerOf(&job)
				require.NotNil(t, owner)
				actualJobCounts[owner.UID]++
			}
			require.Equal(t, jobCounts, actualJobCounts)
		})
	}
}

func TestBenchmarkAdmissionRejectsFreshCephFSProfile(t *testing.T) {
	for _, name := range []string{"direct", "auto"} {
		for _, valid := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/profile-valid-%t", name, valid), func(t *testing.T) {
				ctx := context.Background()
				run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
					ObjectMeta: metav1.ObjectMeta{Name: name, Generation: 1, UID: types.UID(name + "-run")},
					Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(111), StorageClassName: "shared"},
				}
				scheme := runtime.NewScheme()
				require.NoError(t, storagev1.AddToScheme(scheme))
				require.NoError(t, corev1.AddToScheme(scheme))
				require.NoError(t, batchv1.AddToScheme(scheme))
				require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
				client := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run, &corev1.PersistentVolumeClaim{}).
					WithObjects(run, benchmarkAdmissionDatastore(), benchmarkFixtureClass("shared", 111)).WithInterceptorFuncs(interceptor.Funcs{Create: createBenchmarkFixtureObject}).Build()
				ctrl, provider := benchmarkProviderFixture(t)
				group := ""
				if valid {
					group = "<SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP>csi</SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP>"
				}
				provider.mu.Lock()
				provider.datastorePoolXML = `<DATASTORE_POOL><DATASTORE><ID>111</ID><NAME>fresh-shared</NAME><TYPE>FILE</TYPE>
<DS_MAD>fs</DS_MAD><TM_MAD>ssh</TM_MAD><STATE>0</STATE><TEMPLATE><SPARKAI_CSI_SHARE_BACKEND>cephfs</SPARKAI_CSI_SHARE_BACKEND>
<SPARKAI_CSI_CEPHFS_FS_NAME>fixture</SPARKAI_CSI_CEPHFS_FS_NAME><SPARKAI_CSI_CEPHFS_ROOT_PATH>/volumes</SPARKAI_CSI_CEPHFS_ROOT_PATH>` +
					group + `<CEPH_HOST>fixture-mon</CEPH_HOST></TEMPLATE></DATASTORE></DATASTORE_POOL>`
				provider.mu.Unlock()
				s := &Syncer{client: client, apiReader: client, namespace: "default", ctrl: ctrl}
				require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, nil))
				var runs inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunList
				var jobs batchv1.JobList
				var pvcs corev1.PersistentVolumeClaimList
				require.NoError(t, client.List(ctx, &runs))
				require.NoError(t, client.List(ctx, &jobs))
				require.NoError(t, client.List(ctx, &pvcs))
				require.Len(t, runs.Items, 1)
				require.Equal(t, name, runs.Items[0].Name)
				require.Empty(t, jobs.Items)
				require.Empty(t, pvcs.Items)
				if valid {
					require.Contains(t, runs.Items[0].Status.Message, "CephFS inventory fio is disabled in RC1")
				} else {
					require.Equal(t, inventoryv1alpha1.ValidationPhaseFailed, runs.Items[0].Status.Phase)
					require.Contains(t, runs.Items[0].Status.Message, "SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP")
				}
			})
		}
	}
}

func testBenchmarkJob(t *testing.T, s *Syncer, run *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, jobName, claimName string) *batchv1.Job {
	t.Helper()
	job, err := s.buildBenchmarkJob(run, jobName, claimName)
	require.NoError(t, err)
	return job
}

func testManualValidationJob(t *testing.T, s *Syncer, ds *inventoryv1alpha1.OpenNebulaDatastore, jobName, claimName string) *batchv1.Job {
	t.Helper()
	job, err := s.buildValidationJob(ds, jobName, claimName)
	require.NoError(t, err)
	return job
}

func enrollValidationResultFixture(t *testing.T, job *batchv1.Job, claim *corev1.PersistentVolumeClaim, pv *corev1.PersistentVolume, generation int64) {
	t.Helper()
	bindValidationJobClaim(job, claim)
	binding := validationStartIdentity{
		RequestGeneration: generation, Request: claim.Annotations[inventoryv1alpha1.ValidationClaimRequestAnnotation],
		PVUID: pv.UID, ImageID: pv.Spec.CSI.VolumeAttributes[opennebula.ValidationImageIDAttribute],
	}
	template, err := json.Marshal(binding)
	require.NoError(t, err)
	proof, err := json.Marshal(validationClaimStartReceipt{
		validationStartIdentity: binding, ClaimUID: claim.UID, JobUID: job.UID,
		Datastore: claim.Annotations[inventoryv1alpha1.ValidationClaimDatastoreAnnotation],
	})
	require.NoError(t, err)
	job.Spec.Template.Annotations[validationStartBinding] = string(template)
	job.Annotations = map[string]string{validationStartAuthorized: string(job.UID)}
	job.Spec.Suspend = ptr.To(false)
	claim.Annotations[validationStartBinding] = string(proof)
	claim.Annotations[validationStartJobUID] = string(job.UID) + validationStartedSuffix
}

func markValidationJobComplete(job *batchv1.Job) {
	job.Status.Succeeded = 1
	job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
}

func successfulValidationPod(job *batchv1.Job) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: job.Name + "-attempt", Namespace: job.Namespace, UID: "successful-attempt",
			Labels: map[string]string{"job-name": job.Name},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: job.Name, UID: job.UID, Controller: ptr.To(true),
			}},
		},
		Spec:   *job.Spec.Template.Spec.DeepCopy(),
		Status: corev1.PodStatus{Phase: corev1.PodSucceeded},
	}
}

func benchmarkFixtureClass(name string, id int) *storagev1.StorageClass {
	return &storagev1.StorageClass{
		ObjectMeta:        metav1.ObjectMeta{Name: name, UID: types.UID(name + "-class")},
		Provisioner:       "csi.opennebula.io",
		VolumeBindingMode: ptr.To(storagev1.VolumeBindingImmediate),
		Parameters:        map[string]string{"datastoreIDs": fmt.Sprint(id)},
	}
}

func benchmarkFixtureBind(provider *statusWriteProvider, claim *corev1.PersistentVolumeClaim, id int) *corev1.PersistentVolume {
	claim.Spec.VolumeName = "pvc-" + string(claim.UID)
	claim.Status.Phase = corev1.ClaimBound
	provider.mu.Lock()
	if provider.validationImages == nil {
		provider.validationImages = make(map[int]string)
	}
	imageID := 400 + len(provider.validationImages)
	provider.validationImages[imageID] = fmt.Sprintf(
		"<IMAGE><ID>%d</ID><NAME>%s</NAME><DATASTORE_ID>%d</DATASTORE_ID><TEMPLATE><OWNER>csi.opennebula.io</OWNER><CSI_VALIDATION_CLAIM_UID>%s</CSI_VALIDATION_CLAIM_UID></TEMPLATE></IMAGE>",
		imageID, claim.Spec.VolumeName, id, claim.UID)
	provider.mu.Unlock()
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: claim.Spec.VolumeName, UID: "bound-pv",
			Annotations: map[string]string{"pv.kubernetes.io/provisioned-by": "csi.opennebula.io"},
		},
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef: &corev1.ObjectReference{Namespace: claim.Namespace, Name: claim.Name, UID: claim.UID},
			PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{
				Driver: "csi.opennebula.io", VolumeHandle: claim.Spec.VolumeName,
				VolumeAttributes: map[string]string{
					annotationDatastoreID: fmt.Sprint(id), opennebula.ValidationImageIDAttribute: fmt.Sprint(imageID),
				},
			}},
		},
	}
}

func alterValidationDiskBinding(provider *statusWriteProvider, claim *corev1.PersistentVolumeClaim, pv *corev1.PersistentVolume, scenario string) bool {
	switch scenario {
	case "retained disk rebound":
		pv.Name = "pvc-previous-application-claim"
		pv.Spec.CSI.VolumeHandle = pv.Name
		pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimDelete
		claim.Spec.VolumeName = pv.Name
	case "unverifiable legacy disk":
		delete(pv.Spec.CSI.VolumeAttributes, opennebula.ValidationImageIDAttribute)
	case "wrong disk handle":
		pv.Spec.CSI.VolumeHandle = "pvc-previous-application-claim"
	case "wrong provider disk owner":
		provider.mu.Lock()
		defer provider.mu.Unlock()
		for id, body := range provider.validationImages {
			provider.validationImages[id] = strings.Replace(body,
				"<CSI_VALIDATION_CLAIM_UID>"+string(claim.UID)+"</CSI_VALIDATION_CLAIM_UID>",
				"<CSI_VALIDATION_CLAIM_UID>previous-application-claim</CSI_VALIDATION_CLAIM_UID>", 1)
		}
	default:
		return false
	}
	return true
}

func validationBindingFixture(t *testing.T, provider *statusWriteProvider, claim *corev1.PersistentVolumeClaim, id int, mode opennebula.SharedVolumeMode) *corev1.PersistentVolume {
	t.Helper()
	pv := benchmarkFixtureBind(provider, claim, id)
	if mode == "" {
		return pv
	}
	metadata := opennebula.SharedVolumeMetadata{
		DatastoreID: id, Backend: "cephfs", FSName: "fixture", Mode: mode, Subpath: "/application",
	}
	if mode == opennebula.SharedVolumeModeDynamic {
		delete(pv.Spec.CSI.VolumeAttributes, opennebula.ValidationImageIDAttribute)
		metadata.SubvolumeGroup = "validation"
		metadata.SubvolumeName = "one-csi-pvc-" + string(claim.UID)
		metadata.Subpath = "/volumes/validation/" + metadata.SubvolumeName
	}
	handle, err := opennebula.EncodeSharedVolumeID(metadata)
	require.NoError(t, err)
	pv.Spec.CSI.VolumeHandle = handle
	return pv
}

func bindBenchmarkFixtureClaim(t *testing.T, provider *statusWriteProvider, client ctrlclient.Client, name string, id int) {
	t.Helper()
	ctx := context.Background()
	claim := &corev1.PersistentVolumeClaim{}
	require.NoError(t, client.Get(ctx, ctrlclient.ObjectKey{Namespace: "default", Name: name}, claim))
	require.NoError(t, client.Create(ctx, benchmarkFixtureBind(provider, claim, id)))
	require.NoError(t, client.Update(ctx, claim))
	claim.Status.Phase = corev1.ClaimBound
	require.NoError(t, client.Status().Update(ctx, claim))
}

func benchmarkAdmissionDatastore() *inventoryv1alpha1.OpenNebulaDatastore {
	item := &inventoryv1alpha1.OpenNebulaDatastore{ObjectMeta: metav1.ObjectMeta{Name: "custom-local", UID: "fixture-datastore", Generation: 1}}
	item.Spec.Enabled = true
	item.Spec.Discovery.Allowed = true
	item.Spec.Discovery.OpenNebulaDatastoreID = ptr.To(111)
	item.Status.ID = ptr.To(111)
	return item
}

func TestBenchmarkAdmissionUsesDatastoreIdentityForDirectAndAutoRuns(t *testing.T) {
	for _, name := range []string{"direct", "auto"} {
		for _, state := range []string{"healthy", "repointed", "duplicate", "provider missing", "terminating"} {
			t.Run(name+"/"+state, func(t *testing.T) {
				ctx := context.Background()
				scheme := runtime.NewScheme()
				require.NoError(t, storagev1.AddToScheme(scheme))
				require.NoError(t, corev1.AddToScheme(scheme))
				require.NoError(t, batchv1.AddToScheme(scheme))
				require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
				run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
					ObjectMeta: metav1.ObjectMeta{Name: name, Generation: 1, UID: types.UID(name + "-run")},
					Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(111), StorageClassName: "local", Profile: "throughput"},
				}
				datastore := benchmarkAdmissionDatastore()
				builder := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run, &corev1.PersistentVolumeClaim{}).WithObjects(run)
				switch state {
				case "terminating":
					now := metav1.Now()
					datastore.DeletionTimestamp = &now
					datastore.Finalizers = []string{"fixture.test/hold"}
				case "repointed":
					datastore.Status.OpenNebula.ID = ptr.To(0)
				case "duplicate":
					duplicate := datastore.DeepCopy()
					duplicate.Name = "ds-111"
					builder.WithObjects(duplicate)
				}
				client := builder.WithObjects(datastore, benchmarkFixtureClass("local", 111)).WithInterceptorFuncs(interceptor.Funcs{Create: createBenchmarkFixtureObject}).Build()
				ctrl, provider := benchmarkProviderFixture(t)
				if state == "provider missing" {
					provider.mu.Lock()
					provider.datastoreIDs = nil
					provider.mu.Unlock()
				}
				s := &Syncer{client: client, apiReader: client, kube: fake.NewSimpleClientset(), namespace: "default", ctrl: ctrl}
				discovered := map[int]datastoreSchema.Datastore{111: {ID: 111, Name: "local"}}
				require.NoError(t, s.reconcileBenchmarkRuns(ctx, discovered, nil))
				if name == "auto" && state == "healthy" {
					require.NoError(t, s.reconcileBenchmarkRuns(ctx, discovered, nil))
				}
				if state == "healthy" {
					var claims corev1.PersistentVolumeClaimList
					require.NoError(t, client.List(ctx, &claims))
					require.Len(t, claims.Items, 1)
					bindBenchmarkFixtureClaim(t, provider, client, claims.Items[0].Name, 111)
					require.NoError(t, s.reconcileBenchmarkRuns(ctx, discovered, nil))
				}
				var runs inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunList
				var jobs batchv1.JobList
				var pvcs corev1.PersistentVolumeClaimList
				require.NoError(t, client.List(ctx, &runs))
				require.NoError(t, client.List(ctx, &jobs))
				require.NoError(t, client.List(ctx, &pvcs))
				require.Len(t, runs.Items, 1)
				if state == "healthy" {
					require.Len(t, jobs.Items, 1)
					require.Len(t, pvcs.Items, 1)
					requested := pvcs.Items[0].Spec.Resources.Requests[corev1.ResourceStorage]
					require.EqualValues(t, 8<<30, requested.Value())
					require.Equal(t, "throughput", runs.Items[0].Spec.Profile)
					require.Equal(t, inventoryv1alpha1.ValidationPhaseRunning, runs.Items[0].Status.Phase)
				} else {
					require.Empty(t, jobs.Items)
					require.Empty(t, pvcs.Items)
					require.Equal(t, name, runs.Items[0].Name)
					require.Equal(t, inventoryv1alpha1.ValidationPhaseFailed, runs.Items[0].Status.Phase)
					if state == "provider missing" {
						require.Contains(t, runs.Items[0].Status.Message, "unavailable or unverified")
					} else if state == "terminating" {
						require.Contains(t, runs.Items[0].Status.Message, "inventory authority rejected datastore 111")
					} else {
						require.Contains(t, runs.Items[0].Status.Message, "ambiguous inventory datastore authority")
					}
				}
				if name != "auto" || state != "provider missing" {
					return
				}
				failed := runs.Items[0].DeepCopy()
				require.EqualValues(t, 1, failed.Status.ObservedGeneration)
				provider.mu.Lock()
				provider.datastoreIDs = []int{111}
				provider.mu.Unlock()
				for range 2 {
					require.NoError(t, s.reconcileBenchmarkRuns(ctx, discovered, nil))
				}
				require.NoError(t, client.List(ctx, &runs))
				require.Len(t, runs.Items, 1)
				require.Equal(t, failed.UID, runs.Items[0].UID)
				require.Equal(t, failed.Status, runs.Items[0].Status)
				require.NoError(t, client.List(ctx, &pvcs))
				require.Empty(t, pvcs.Items)
				require.NoError(t, client.List(ctx, &jobs))
				require.Empty(t, jobs.Items)

				next := runs.Items[0].DeepCopy()
				next.Generation++
				next.Spec.Size = "2Gi"
				require.NoError(t, client.Update(ctx, next))
				for range 2 {
					require.NoError(t, s.reconcileBenchmarkRuns(ctx, discovered, nil))
				}
				require.NoError(t, client.List(ctx, &runs))
				require.Len(t, runs.Items, 1)
				require.NotEqual(t, failed.UID, runs.Items[0].UID)
				require.Equal(t, "auto-run/2", runs.Items[0].Annotations[benchmarkAutoOrigin])
				require.Equal(t, "2Gi", runs.Items[0].Spec.Size)
				require.NoError(t, client.List(ctx, &pvcs))
				require.Len(t, pvcs.Items, 1)
				requested := pvcs.Items[0].Spec.Resources.Requests[corev1.ResourceStorage]
				require.EqualValues(t, 2<<30, requested.Value())
				bindBenchmarkFixtureClaim(t, provider, client, pvcs.Items[0].Name, 111)
				require.NoError(t, s.reconcileBenchmarkRuns(ctx, discovered, nil))
				require.NoError(t, client.List(ctx, &jobs))
				require.Len(t, jobs.Items, 1)
				require.False(t, ptr.Deref(jobs.Items[0].Spec.Suspend, true))
			})
		}
	}
}

func TestBenchmarkDatastoreIDPresence(t *testing.T) {
	for _, name := range []string{"direct", "auto"} {
		for _, document := range []string{`{}`, `{"spec":{}}`, `{"spec":{"datastoreID":0}}`} {
			t.Run(name+"/"+document, func(t *testing.T) {
				ctx := context.Background()
				run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
				require.NoError(t, json.Unmarshal([]byte(document), run))
				explicit := strings.Contains(document, `"datastoreID"`)
				copy := run.DeepCopy()
				var output inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun
				wire, err := json.Marshal(copy)
				require.NoError(t, err)
				require.NoError(t, json.Unmarshal(wire, &output))
				if explicit {
					require.Equal(t, ptr.To(0), output.Spec.DatastoreID)
					*copy.Spec.DatastoreID = 111
					require.Equal(t, ptr.To(0), run.Spec.DatastoreID)
				} else {
					require.Nil(t, output.Spec.DatastoreID)
				}
				run.ObjectMeta = metav1.ObjectMeta{Name: name, Generation: 1, UID: "presence-run"}
				class := benchmarkFixtureClass("zero", 0)
				class.VolumeBindingMode = ptr.To(storagev1.VolumeBindingImmediate)
				datastore := benchmarkAdmissionDatastore()
				datastore.Spec.Discovery.OpenNebulaDatastoreID, datastore.Status.ID = ptr.To(0), ptr.To(0)
				scheme := runtime.NewScheme()
				require.NoError(t, storagev1.AddToScheme(scheme))
				require.NoError(t, corev1.AddToScheme(scheme))
				require.NoError(t, batchv1.AddToScheme(scheme))
				require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
				client := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run, &corev1.PersistentVolumeClaim{}).
					WithObjects(run, datastore, class).WithInterceptorFuncs(interceptor.Funcs{Create: createBenchmarkFixtureObject}).Build()
				ctrl, provider := benchmarkProviderFixture(t)
				provider.mu.Lock()
				provider.datastoreIDs = []int{0}
				provider.mu.Unlock()
				s := &Syncer{client: client, apiReader: client, namespace: "default", ctrl: ctrl}
				classes := []storagev1.StorageClass{*class}
				require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, classes))
				require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, classes))
				var claims corev1.PersistentVolumeClaimList
				require.NoError(t, client.List(ctx, &claims))
				if explicit {
					require.Len(t, claims.Items, 1)
					require.Equal(t, "0", claims.Items[0].Annotations[inventoryv1alpha1.ValidationClaimDatastoreAnnotation])
					bindBenchmarkFixtureClaim(t, provider, client, claims.Items[0].Name, 0)
					require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, classes))
				} else {
					require.Empty(t, claims.Items)
					var runs inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunList
					require.NoError(t, client.List(ctx, &runs))
					require.Len(t, runs.Items, 1)
					require.Equal(t, name, runs.Items[0].Name)
					require.Nil(t, runs.Items[0].Spec.DatastoreID)
				}
				var jobs batchv1.JobList
				require.NoError(t, client.List(ctx, &jobs))
				if explicit {
					require.Len(t, jobs.Items, 1)
				} else {
					require.Empty(t, jobs.Items)
				}
			})
		}
	}
}

func benchmarkProviderFixture(t *testing.T) (*goca.Controller, *statusWriteProvider) {
	t.Helper()
	s, _, provider, _ := statusWriteFixture(t)
	provider.mu.Lock()
	provider.datastoreIDs = []int{111}
	provider.validationTopology = true
	provider.mu.Unlock()
	return s.ctrl, provider
}

func createBenchmarkFixtureObject(ctx context.Context, client ctrlclient.WithWatch, object ctrlclient.Object, opts ...ctrlclient.CreateOption) error {
	switch object.(type) {
	case *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, *batchv1.Job:
		if object.GetGeneration() == 0 {
			object.SetGeneration(1)
		}
	}
	if object.GetUID() == "" {
		object.SetUID(types.UID("fixture-" + object.GetName()))
	}
	return client.Create(ctx, object, opts...)
}

const (
	rc4ManualJob   = "one-ds-validate-job-manual-store-cef08194"
	rc4ManualClaim = "one-ds-validate-pvc-manual-store-cef08194"
	rc4ZeroJob     = "one-ds-bench-job-legacy-69f2c525"
	rc4ZeroClaim   = "one-ds-bench-pvc-legacy-69f2c525"
)

func rc4Time(minute int) metav1.Time {
	return metav1.NewTime(time.Date(2026, 11, 1, 0, minute, 0, 0, time.UTC))
}

func rc4StorageObjects(jobName, claimName, datastoreID string, failed bool, labels map[string]string) (*batchv1.Job, *corev1.PersistentVolumeClaim, *corev1.PersistentVolume) {
	volume := corev1.Volume{Name: "data", VolumeSource: corev1.VolumeSource{
		PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claimName},
	}}
	jobStatus := batchv1.JobStatus{Succeeded: 1, CompletionTime: ptr.To(rc4Time(5)), Conditions: []batchv1.JobCondition{
		{Type: batchv1.JobComplete, Status: corev1.ConditionTrue, LastTransitionTime: rc4Time(5)},
	}}
	if failed {
		jobStatus = batchv1.JobStatus{Failed: 1, Conditions: []batchv1.JobCondition{
			{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, LastTransitionTime: rc4Time(5)},
		}}
	}
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: jobName, Namespace: "default", UID: "legacy-job", CreationTimestamp: rc4Time(2), Labels: labels},
		Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Volumes:       []corev1.Volume{volume},
			Containers: []corev1.Container{{
				Name: "fio", Image: "alpine:3.22", ImagePullPolicy: corev1.PullIfNotPresent,
				Command:      []string{"/bin/sh", "-c"},
				Args:         []string{"set -eu; if ! command -v fio >/dev/null 2>&1; then if command -v apk >/dev/null 2>&1; then apk add --no-cache fio >/dev/null; else echo 'fio binary is unavailable and apk is not installed' >&2; exit 1; fi; fi; fio --name=validate --filename=/data/validation.bin --rw=randrw --bs=4k --size=256Mi --iodepth=16 --runtime=30 --time_based --output-format=json"},
				VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/data"}},
			}},
		}}},
		Status: jobStatus,
	}
	claim := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: claimName, Namespace: "default", UID: "legacy-claim", CreationTimestamp: rc4Time(1), Labels: labels},
		Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pvc-legacy-claim", StorageClassName: ptr.To("local")},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-legacy-claim", UID: "rc4-pv"},
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef: &corev1.ObjectReference{Namespace: "default", Name: claimName, UID: "legacy-claim"},
			PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{
				Driver: "csi.opennebula.io", VolumeHandle: "pvc-legacy-claim",
				VolumeAttributes: map[string]string{"storage-provider.opennebula.sparkaiur.io/datastore-id": datastoreID},
			}},
		},
	}
	return job, claim, pv
}

func rc4FixtureScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, batchv1.AddToScheme(scheme))
	require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
	return scheme
}

func TestManualRetainsOwnerlessRC4FIO(t *testing.T) {
	for _, mode := range []string{"unrecorded success", "unrecorded failure", "stored historical result"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			ds := &inventoryv1alpha1.OpenNebulaDatastore{
				ObjectMeta: metav1.ObjectMeta{Name: "manual-store", UID: "manual-datastore", CreationTimestamp: rc4Time(0), Generation: 1},
				Spec: inventoryv1alpha1.OpenNebulaDatastoreSpec{
					Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{OpenNebulaDatastoreID: ptr.To(111)},
					Validation: inventoryv1alpha1.OpenNebulaDatastoreValidationSpec{
						Mode: inventoryv1alpha1.DatastoreValidationModeManual, RunNonce: "manual",
						JobTemplate: inventoryv1alpha1.ValidationJobTemplate{StorageClassName: "local"},
					},
				},
				Status: inventoryv1alpha1.OpenNebulaDatastoreStatus{Validation: inventoryv1alpha1.OpenNebulaDatastoreValidationStatus{
					LastRunNonce: "manual", JobName: rc4ManualJob, LastRunTime: ptr.To(rc4Time(3)), Phase: "Running",
				}},
			}
			failed := mode == "unrecorded failure"
			if mode == "stored historical result" {
				ds.Status.Validation.Phase = "Succeeded"
				ds.Status.Validation.Message = "validation completed successfully" + historicalValidationMessage
				ds.Status.Validation.Result.ReadIops = ptr.To(int64(120))
				ds.Status.Validation.LastCompletedTime = ptr.To(rc4Time(5))
			}
			job, claim, pv := rc4StorageObjects(rc4ManualJob, rc4ManualClaim, "111", failed, nil)
			kube := fake.NewSimpleClientset(rc4ResultPod(job, failed))
			client := ctrlfake.NewClientBuilder().WithScheme(rc4FixtureScheme(t)).WithStatusSubresource(ds).
				WithObjects(ds, job, claim, pv).Build()
			s := &Syncer{namespace: "default", client: client, apiReader: client, kube: kube}
			key := ctrlclient.ObjectKeyFromObject(ds)
			require.NoError(t, client.Get(ctx, key, ds))
			before := ds.DeepCopy().Status.Validation
			for range 2 {
				require.NoError(t, client.Get(ctx, key, ds))
				require.NoError(t, s.reconcileValidation(ctx, ds))
			}
			require.NoError(t, client.Get(ctx, key, ds))
			got := ds.Status.Validation
			if mode == "stored historical result" {
				require.Equal(t, before, got)
				require.Equal(t, "Historical Succeeded", validationLastOutcome(got))
			} else {
				require.Equal(t, "Running", got.Phase)
				require.Empty(t, got.Result)
				require.Nil(t, got.LastCompletedTime)
				require.Contains(t, got.Message, "resources retained for operator verification")
			}
			require.Empty(t, kube.Actions())
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(job), job))
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim))
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(pv), pv))
			require.Empty(t, job.OwnerReferences)
			require.Empty(t, claim.OwnerReferences)
		})
	}
}

func rc4ResultPod(job *batchv1.Job, failed bool) *corev1.Pod {
	pod := successfulValidationPod(job)
	pod.Name, pod.UID, pod.CreationTimestamp = "legacy-fio", "legacy-pod", rc4Time(3)
	if failed {
		pod.Status.Phase = corev1.PodFailed
	}
	return pod
}

const rc4ZeroBenchmarkWire = `{
	"apiVersion":"storageprovider.opennebula.sparkaiur.io/v1alpha1",
	"kind":"OpenNebulaDatastoreBenchmarkRun",
	"metadata":{"name":"legacy","uid":"legacy-run","generation":1,"creationTimestamp":"2026-11-01T00:00:00Z","finalizers":["storage-provider.opennebula.sparkaiur.io/benchmark-cleanup"]},
	"spec":{"datastoreID":0},
	"status":{"observedGeneration":1,"phase":"Running","jobName":"one-ds-bench-job-legacy-69f2c525","pvcName":"one-ds-bench-pvc-legacy-69f2c525","startedAt":"2026-11-01T00:03:00Z"}
}`

func TestBenchmarkHoldsRecordedRC4ZeroStartAfterBothChildrenDisappear(t *testing.T) {
	for _, scenario := range []string{"recorded zero", "old hold display", "nonzero", "new generation", "no recorded start"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := context.Background()
			run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
			require.NoError(t, json.Unmarshal([]byte(rc4ZeroBenchmarkWire), run))
			switch scenario {
			case "old hold display":
				run.Status.Message = "benchmark held: previously started Job is missing"
				run.Status.Summary = "-"
			case "nonzero":
				run.Spec.DatastoreID = ptr.To(111)
				run.Status.JobName = inventoryv1alpha1.BenchmarkResourceName(benchmarkJobPrefix, *run)
				run.Status.PVCName = inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run)
			case "new generation":
				run.Generation++
			case "no recorded start":
				run.Status.StartedAt = nil
			}
			id := *run.Spec.DatastoreID
			run.Spec.StorageClassName = "local"
			ds := benchmarkAdmissionDatastore()
			ds.Spec.Discovery.OpenNebulaDatastoreID, ds.Status.ID = ptr.To(id), ptr.To(id)
			class := benchmarkFixtureClass("local", id)
			s, client, provider, writes := statusWriteFixture(t, run, ds, class)
			s.validationTopologyDisabled = true
			provider.mu.Lock()
			provider.datastoreIDs = []int{id}
			provider.mu.Unlock()
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
			recorded := run.Status
			require.NoError(t, s.reconcileBenchmarkRun(ctx, *run, nil, nil, nil))
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
			var jobs batchv1.JobList
			var claims corev1.PersistentVolumeClaimList
			require.NoError(t, client.List(ctx, &jobs))
			require.NoError(t, client.List(ctx, &claims))
			require.Empty(t, jobs.Items)
			if scenario == "recorded zero" || scenario == "old hold display" {
				require.Empty(t, claims.Items)
				recorded.Message, recorded.Summary = "benchmark held: previously started Job is missing", "Held"
				require.Equal(t, recorded, run.Status)
				*writes = 0
				require.NoError(t, s.reconcileBenchmarkRun(ctx, *run, nil, nil, nil))
				require.Zero(t, *writes)
			} else {
				require.Len(t, claims.Items, 1)
				require.Equal(t, inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run), claims.Items[0].Name)
				require.NotEqual(t, "Held", run.Status.Summary)
			}
		})
	}
}

func TestBenchmarkHoldsRecordedRC4StartWithSurvivingClaim(t *testing.T) {
	for _, jobReadFails := range []bool{false, true} {
		t.Run(fmt.Sprintf("job read fails=%t", jobReadFails), func(t *testing.T) {
			ctx := context.Background()
			run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
			require.NoError(t, json.Unmarshal([]byte(rc4ZeroBenchmarkWire), run))
			_, claim, _ := rc4StorageObjects(run.Status.JobName, run.Status.PVCName, "0", false, map[string]string{
				benchmarkLabelComponent: benchmarkComponentValue,
				benchmarkLabelRun:       run.Name,
			})
			s, client, _, writes := statusWriteFixture(t, run, claim)
			s.namespace = claim.Namespace
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim))
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
			recorded := run.Status
			if jobReadFails {
				timeout := apierrors.NewTimeoutError("Job read timed out", 1)
				s.apiReader = interceptor.NewClient(client.(ctrlclient.WithWatch), interceptor.Funcs{
					Get: func(ctx context.Context, c ctrlclient.WithWatch, key ctrlclient.ObjectKey, obj ctrlclient.Object, opts ...ctrlclient.GetOption) error {
						if _, job := obj.(*batchv1.Job); job {
							return timeout
						}
						return c.Get(ctx, key, obj, opts...)
					},
				})
				require.ErrorIs(t, s.reconcileBenchmarkRun(ctx, *run, nil, nil, nil), timeout)
				require.Zero(t, *writes)
				require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
				require.Equal(t, recorded, run.Status)
				return
			}

			require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, nil))
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
			require.Contains(t, run.Status.Message, "benchmark held: previously started Job is missing\nCleanup pending: ")
			require.Contains(t, run.Status.Message, "is not bound to run legacy (UID legacy-run)")
			recorded.Message, recorded.Summary = run.Status.Message, "Held"
			require.Equal(t, recorded, run.Status)
			var surviving corev1.PersistentVolumeClaim
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), &surviving))
			require.Equal(t, claim, &surviving)
			var jobs batchv1.JobList
			require.NoError(t, client.List(ctx, &jobs))
			require.Empty(t, jobs.Items)

			*writes = 0
			require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, nil))
			require.Zero(t, *writes)
		})
	}
}

func TestBenchmarkRetainsOwnerlessRC4FIO(t *testing.T) {
	for _, mode := range []string{"unrecorded success", "unrecorded failure", "stored historical result"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
			require.NoError(t, json.Unmarshal([]byte(rc4ZeroBenchmarkWire), run))
			failed := mode == "unrecorded failure"
			if mode == "stored historical result" {
				run.Status.Phase = "Succeeded"
				run.Status.Message = "benchmark completed successfully" + historicalValidationMessage
				run.Status.Result.ReadIops = ptr.To(int64(120))
				run.Status.DatastoreID, run.Status.SelectedDatastoreID = ptr.To(0), ptr.To(0)
				run.Status.CompletedAt = ptr.To(rc4Time(5))
			}
			job, claim, pv := rc4StorageObjects(rc4ZeroJob, rc4ZeroClaim, "0", failed, map[string]string{
				"app.kubernetes.io/component": "datastore-benchmark", "storage-provider.opennebula.sparkaiur.io/benchmark-run": "legacy",
			})
			kube := fake.NewSimpleClientset(rc4ResultPod(job, failed))
			client := ctrlfake.NewClientBuilder().WithScheme(rc4FixtureScheme(t)).WithStatusSubresource(run).
				WithObjects(run, job, claim, pv).Build()
			s := &Syncer{namespace: "default", client: client, apiReader: client, kube: kube}
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
			before := run.DeepCopy().Status
			for range 2 {
				require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, nil))
			}
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
			if mode == "stored historical result" {
				require.Equal(t, before, run.Status)
			} else {
				require.Equal(t, "Running", run.Status.Phase)
				require.Empty(t, run.Status.Result)
				require.Nil(t, run.Status.CompletedAt)
				require.Contains(t, run.Status.Message, "verify its Run attribution against original run records")
			}
			results, err := s.loadLatestBenchmarkResults(ctx)
			require.NoError(t, err)
			require.Empty(t, results)
			require.Empty(t, kube.Actions())
			require.Contains(t, run.Finalizers, benchmarkFinalizer)
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(job), job))
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim))
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(pv), pv))
			require.Empty(t, job.OwnerReferences)
			require.Empty(t, claim.OwnerReferences)
		})
	}
}

func TestBenchmarkReportsAndRetainsOwnerlessRC4Children(t *testing.T) {
	for _, phase := range []string{"completed job", "generation change", "run deletion"} {
		t.Run(phase, func(t *testing.T) {
			ctx := context.Background()
			run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
				ObjectMeta: metav1.ObjectMeta{Name: "legacy", UID: "legacy-run", Generation: 1, Finalizers: []string{benchmarkFinalizer}},
				Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(111)},
			}
			s := &Syncer{namespace: "default"}
			const jobName = "one-ds-bench-job-legacy-fcb285c9"
			const pvcName = "one-ds-bench-pvc-legacy-fcb285c9"
			job, pvc, _ := rc4StorageObjects(jobName, pvcName, "111", false, map[string]string{
				"app.kubernetes.io/component": "datastore-benchmark", "storage-provider.opennebula.sparkaiur.io/benchmark-run": "legacy",
				"storage-provider.opennebula.sparkaiur.io/datastore-id": "111",
			})
			run.Status = inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{
				ObservedGeneration: 1, DatastoreID: ptr.To(111), Phase: inventoryv1alpha1.ValidationPhaseRunning,
				JobName: jobName, PVCName: pvcName, Message: "benchmark job is running",
			}
			if phase == "generation change" {
				run.Generation++
			}
			unrelated := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
				ObjectMeta: metav1.ObjectMeta{Name: "unrelated", UID: "unrelated-run", Generation: 1},
				Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(111)},
			}
			scheme := runtime.NewScheme()
			require.NoError(t, corev1.AddToScheme(scheme))
			require.NoError(t, batchv1.AddToScheme(scheme))
			require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
			client := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run, unrelated).
				WithObjects(run, job, pvc, unrelated).Build()
			s.client, s.apiReader = client, client
			if phase == "run deletion" {
				require.NoError(t, client.Delete(ctx, run))
			}
			require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, nil))
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
			require.Contains(t, run.Finalizers, benchmarkFinalizer)
			require.Equal(t, inventoryv1alpha1.ValidationPhaseRunning, run.Status.Phase)
			require.EqualValues(t, 1, run.Status.ObservedGeneration)
			require.Contains(t, run.Status.Message, fmt.Sprintf("benchmark Job default/%s (UID legacy-job)", jobName))
			require.Contains(t, run.Status.Message, fmt.Sprintf("benchmark PVC default/%s (UID legacy-claim)", pvcName))
			require.Contains(t, run.Status.Message, "verify its Run attribution against original run records")
			var jobs batchv1.JobList
			var claims corev1.PersistentVolumeClaimList
			require.NoError(t, client.List(ctx, &jobs))
			require.NoError(t, client.List(ctx, &claims))
			require.Len(t, jobs.Items, 1)
			require.Len(t, claims.Items, 1)
			require.Empty(t, jobs.Items[0].OwnerReferences)
			require.Empty(t, claims.Items[0].OwnerReferences)
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(unrelated), unrelated))
			require.Contains(t, unrelated.Status.Message, "no eligible Immediate StorageClass")
		})
	}
}

func TestBenchmarkRunCannotAdoptOrCleanResourcesFromOtherIncarnations(t *testing.T) {
	for _, owner := range []string{"older Run", "missing", "non-controller"} {
		for _, deleting := range []bool{false, true} {
			t.Run(fmt.Sprintf("owner=%s/deleting=%t", owner, deleting), func(t *testing.T) {
				ctx := context.Background()
				run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
					ObjectMeta: metav1.ObjectMeta{Name: "same-name", UID: "current-run", Generation: 1, Finalizers: []string{benchmarkFinalizer}},
					Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(111)},
				}
				if deleting {
					now := metav1.Now()
					run.DeletionTimestamp = &now
				}
				s := &Syncer{namespace: "default"}
				old := run.DeepCopy()
				old.UID = "previous-run"
				job := testBenchmarkJob(t, s, old, inventoryv1alpha1.BenchmarkResourceName(benchmarkJobPrefix, *run), inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run))
				job.UID = "old-job"
				markValidationJobComplete(job)
				switch owner {
				case "missing":
					job.OwnerReferences = nil
				case "non-controller":
					job.OwnerReferences = []metav1.OwnerReference{benchmarkRunOwner(run)}
					job.OwnerReferences[0].Controller = ptr.To(false)
				}
				scheme := runtime.NewScheme()
				require.NoError(t, storagev1.AddToScheme(scheme))
				require.NoError(t, batchv1.AddToScheme(scheme))
				require.NoError(t, corev1.AddToScheme(scheme))
				require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
				client := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run, job).WithObjects(run, job).Build()
				s.client, s.apiReader = client, client
				err := s.reconcileBenchmarkRun(ctx, *run, nil, nil, nil)
				require.ErrorContains(t, err, "is not bound to run same-name (UID current-run)")
				require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
				require.Empty(t, run.Status.Phase)
				require.Equal(t, []string{benchmarkFinalizer}, run.Finalizers)
				require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(job), job))
				require.Equal(t, types.UID("old-job"), job.UID)
			})
		}
	}
}

func TestValidationCleanupRetainsUnboundClaimWithUnsettledAllocation(t *testing.T) {
	for _, phase := range []string{"manual terminal", "benchmark cancellation", "benchmark rollover"} {
		t.Run(phase, func(t *testing.T) {
			ctx := context.Background()
			ctrl, provider := benchmarkProviderFixture(t)
			s := &Syncer{namespace: "default", ctrl: ctrl}
			ds := benchmarkAdmissionDatastore()
			ds.Spec.Validation.Mode = inventoryv1alpha1.DatastoreValidationModeManual
			ds.Spec.Validation.RunNonce = "fixture"
			ds.Spec.Validation.JobTemplate.StorageClassName = "local"
			ds.Status.Validation.LastRunNonce = "fixture"
			ds.Status.Validation.Phase = inventoryv1alpha1.ValidationPhaseFailed
			run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
				ObjectMeta: metav1.ObjectMeta{Name: "pending", UID: "pending-run", Generation: 1, Finalizers: []string{benchmarkFinalizer}},
				Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(111), StorageClassName: "local"},
			}
			var claim *corev1.PersistentVolumeClaim
			var err error
			if phase == "manual terminal" {
				claim, err = s.buildValidationPVC(ds, inventoryv1alpha1.ValidationResourceName(validationPVCPrefix, ds.Name, "fixture"))
			} else {
				claim, err = s.buildBenchmarkPVC(run, "local", inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run))
				run.Status.ObservedGeneration, run.Status.DatastoreID = run.Generation, run.Spec.DatastoreID
			}
			require.NoError(t, err)
			claim.UID = "pending-claim"
			claim.Status.Phase = corev1.ClaimPending
			benchmarkFixtureBind(provider, claim.DeepCopy(), 111)
			run.Status.PVCName = claim.Name
			switch phase {
			case "benchmark cancellation":
				now := metav1.Now()
				run.DeletionTimestamp = &now
			case "benchmark rollover":
				run.Generation++
			}
			scheme := rc4FixtureScheme(t)
			require.NoError(t, storagev1.AddToScheme(scheme))
			client := ctrlfake.NewClientBuilder().WithScheme(scheme).
				WithObjects(ds, run, claim, benchmarkFixtureClass("local", 111)).Build()
			s.client, s.apiReader = client, client
			if phase == "manual terminal" {
				err = s.reconcileValidation(ctx, ds)
			} else {
				err = s.reconcileBenchmarkRun(ctx, *run, nil, nil, nil)
			}
			require.ErrorContains(t, err, "native allocation outcome is unverified")
			var retained corev1.PersistentVolumeClaim
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), &retained))
			require.Equal(t, claim.UID, retained.UID)
			require.Equal(t, claim.Annotations, retained.Annotations)
			require.Empty(t, retained.Spec.VolumeName)
			require.True(t, retained.DeletionTimestamp.IsZero())
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
			require.Contains(t, run.Finalizers, benchmarkFinalizer)
		})
	}
}

func TestBenchmarkGenerationWaitsForRecordedChildrenToBeRemoved(t *testing.T) {
	for _, tc := range []struct {
		name string
		id   *int
	}{
		{"healthy", ptr.To(111)},
		{"negative", ptr.To(-1)},
		{"missing", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			previous := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
				ObjectMeta: metav1.ObjectMeta{Name: "generation", UID: "same-run", Generation: 1, Finalizers: []string{benchmarkFinalizer}},
				Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(112), StorageClassName: "local"},
			}
			ctrl, provider := benchmarkProviderFixture(t)
			s := &Syncer{namespace: "default", ctrl: ctrl}
			jobName := inventoryv1alpha1.BenchmarkResourceName(benchmarkJobPrefix, *previous)
			pvcName := inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *previous)
			job := testBenchmarkJob(t, s, previous, jobName, pvcName)
			pvc, err := s.buildBenchmarkPVC(previous, "local", pvcName)
			require.NoError(t, err)
			job.UID, pvc.UID = "prior-job", "prior-pvc"
			pvc.Spec.StorageClassName = ptr.To("")
			run := previous.DeepCopy()
			run.Generation, run.Spec.DatastoreID = 2, tc.id
			run.Status = inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{
				ObservedGeneration: 1, DatastoreID: ptr.To(112), Phase: inventoryv1alpha1.ValidationPhaseRunning,
				JobName: jobName, PVCName: pvcName,
			}
			scheme := runtime.NewScheme()
			require.NoError(t, storagev1.AddToScheme(scheme))
			require.NoError(t, batchv1.AddToScheme(scheme))
			require.NoError(t, corev1.AddToScheme(scheme))
			require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
			pending := errors.New("prior PVC deletion pending")
			allowPVCDelete := false
			client := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run, &corev1.PersistentVolumeClaim{}).
				WithObjects(run, job, pvc, benchmarkAdmissionDatastore(), benchmarkFixtureClass("local", 111)).
				WithInterceptorFuncs(interceptor.Funcs{
					Create: createBenchmarkFixtureObject,
					Delete: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.DeleteOption) error {
						pre := (&ctrlclient.DeleteOptions{}).ApplyOptions(opts).Preconditions
						require.NotNil(t, pre)
						require.Equal(t, obj.GetUID(), *pre.UID)
						require.Equal(t, obj.GetResourceVersion(), *pre.ResourceVersion)
						if obj.GetUID() == "prior-pvc" && !allowPVCDelete {
							return pending
						}
						return c.Delete(ctx, obj, opts...)
					},
				}).Build()
			s.client, s.apiReader = client, client
			require.ErrorIs(t, s.reconcileBenchmarkRun(ctx, *run, nil, nil, nil), pending)
			current := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), current))
			require.Equal(t, run.Status, current.Status)
			var jobs batchv1.JobList
			var pvcs corev1.PersistentVolumeClaimList
			require.NoError(t, client.List(ctx, &jobs))
			require.NoError(t, client.List(ctx, &pvcs))
			require.Empty(t, jobs.Items)
			require.Len(t, pvcs.Items, 1)
			require.Equal(t, types.UID("prior-pvc"), pvcs.Items[0].UID)

			allowPVCDelete = true
			require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, nil))
			if tc.name != "healthy" {
				require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), current))
				require.EqualValues(t, 2, current.Status.ObservedGeneration)
				require.Equal(t, inventoryv1alpha1.ValidationPhaseFailed, current.Status.Phase)
				require.Contains(t, current.Status.Message, "spec.datastoreID")
				require.Empty(t, current.Status.JobName)
				require.Empty(t, current.Status.PVCName)
				require.NoError(t, client.List(ctx, &jobs))
				require.NoError(t, client.List(ctx, &pvcs))
				require.Empty(t, jobs.Items)
				require.Empty(t, pvcs.Items)
				return
			}
			bindBenchmarkFixtureClaim(t, provider, client, inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run), 111)
			require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, nil))
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), current))
			require.EqualValues(t, 2, current.Status.ObservedGeneration)
			require.Equal(t, inventoryv1alpha1.ValidationPhaseRunning, current.Status.Phase)
			require.NotEqual(t, jobName, current.Status.JobName)
			require.NotEqual(t, pvcName, current.Status.PVCName)
			require.NoError(t, client.List(ctx, &jobs))
			require.NoError(t, client.List(ctx, &pvcs))
			require.Len(t, jobs.Items, 1)
			require.Len(t, pvcs.Items, 1)
			require.Equal(t, current.Status.JobName, jobs.Items[0].Name)
			require.Equal(t, current.Status.PVCName, pvcs.Items[0].Name)
		})
	}
}

func TestBenchmarkPriorZeroCleanupRequiresExplicitIdentity(t *testing.T) {
	for _, missing := range []string{"status datastore", "child label", ""} {
		t.Run("missing "+missing, func(t *testing.T) {
			ctx := context.Background()
			run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
				ObjectMeta: metav1.ObjectMeta{Name: "modern-zero", UID: "modern-run", Generation: 1,
					Finalizers: []string{benchmarkFinalizer}},
				Spec: inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(0), StorageClassName: "local"},
			}
			s := &Syncer{namespace: "default"}
			jobName := inventoryv1alpha1.BenchmarkResourceName(benchmarkJobPrefix, *run)
			claimName := inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run)
			job := testBenchmarkJob(t, s, run, jobName, claimName)
			claim, err := s.buildBenchmarkPVC(run, "local", claimName)
			require.NoError(t, err)
			job.UID, claim.UID = "modern-job", "modern-claim"
			claim.Spec.StorageClassName = ptr.To("")
			run.Generation++
			run.Status = inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{
				ObservedGeneration: 1, DatastoreID: ptr.To(0), JobName: jobName, PVCName: claimName,
			}
			if missing == "status datastore" {
				run.Status.DatastoreID = nil
			}
			if missing == "child label" {
				delete(claim.Labels, benchmarkLabelDatastoreID)
			}
			scheme := rc4FixtureScheme(t)
			require.NoError(t, storagev1.AddToScheme(scheme))
			client := ctrlfake.NewClientBuilder().WithScheme(scheme).WithObjects(run, job, claim).Build()
			s.client, s.apiReader = client, client
			require.NoError(t, client.Delete(ctx, run))
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
			err = s.reconcileBenchmarkRun(ctx, *run, nil, nil, nil)
			if missing == "" {
				require.NoError(t, err)
				require.True(t, apierrors.IsNotFound(client.Get(ctx, ctrlclient.ObjectKeyFromObject(job), job)))
				require.True(t, apierrors.IsNotFound(client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim)))
				return
			}
			require.Error(t, err)
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(job), job))
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim))
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
			require.Contains(t, run.Finalizers, benchmarkFinalizer)
		})
	}
}

func TestBenchmarkRunFinalizerSurvivesPartialCleanup(t *testing.T) {
	ctx := context.Background()
	run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
		ObjectMeta: metav1.ObjectMeta{Name: "cleanup", UID: "cleanup-run", Generation: 1, Finalizers: []string{benchmarkFinalizer}},
		Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(111)},
	}
	now := metav1.Now()
	run.DeletionTimestamp = &now
	s := &Syncer{namespace: "default"}
	pvcName := inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run)
	pvc, err := s.buildBenchmarkPVC(run, "local", pvcName)
	require.NoError(t, err)
	job := testBenchmarkJob(t, s, run, inventoryv1alpha1.BenchmarkResourceName(benchmarkJobPrefix, *run), pvcName)
	job.UID, pvc.UID = "owned-job", "owned-pvc"
	run.Status.ObservedGeneration, run.Status.DatastoreID = 1, ptr.To(111)
	run.Status.JobName, run.Status.PVCName = job.Name, pvc.Name
	run.Spec.DatastoreID = nil
	scheme := runtime.NewScheme()
	require.NoError(t, storagev1.AddToScheme(scheme))
	require.NoError(t, batchv1.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
	refused := apierrors.NewForbidden(schema.GroupResource{Resource: "persistentvolumeclaims"}, pvcName, errors.New("inventory ServiceAccount cannot delete PVCs"))
	denyPVC := true
	client := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run).WithObjects(run, job, pvc).
		WithInterceptorFuncs(interceptor.Funcs{
			Delete: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.DeleteOption) error {
				preconditions := (&ctrlclient.DeleteOptions{}).ApplyOptions(opts).Preconditions
				require.NotNil(t, preconditions)
				require.Equal(t, obj.GetUID(), *preconditions.UID)
				require.Equal(t, obj.GetResourceVersion(), *preconditions.ResourceVersion)
				if obj.GetUID() == pvc.UID && denyPVC {
					return refused
				}
				return c.Delete(ctx, obj, opts...)
			},
		}).Build()
	s.client, s.apiReader = client, client
	require.ErrorIs(t, s.reconcileBenchmarkRun(ctx, *run, nil, nil, nil), refused)
	key := ctrlclient.ObjectKeyFromObject(run)
	require.NoError(t, client.Get(ctx, key, run))
	require.Equal(t, []string{benchmarkFinalizer}, run.Finalizers)
	require.True(t, apierrors.IsNotFound(client.Get(ctx, ctrlclient.ObjectKeyFromObject(job), &batchv1.Job{})))
	require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(pvc), pvc))
	require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, nil))
	require.NoError(t, client.Get(ctx, key, run))
	require.Equal(t, []string{benchmarkFinalizer}, run.Finalizers)
	require.Contains(t, run.Status.Message, "Cleanup pending")
	require.Contains(t, run.Status.Message, "verify the request attribution against the Run UID")
	require.Contains(t, run.Status.Message, pvcName)
	denyPVC = false
	require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, nil))
	require.True(t, apierrors.IsNotFound(client.Get(ctx, key, run)))
	require.True(t, apierrors.IsNotFound(client.Get(ctx, ctrlclient.ObjectKeyFromObject(pvc), pvc)))
}

func TestBenchmarkRecoversChildrenAfterStatusConflict(t *testing.T) {
	for _, deleting := range []bool{false, true} {
		t.Run(fmt.Sprintf("deleting=%t", deleting), func(t *testing.T) {
			ctx := context.Background()
			run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
				ObjectMeta: metav1.ObjectMeta{Name: "unrecorded", UID: "same-run", Generation: 1, Finalizers: []string{benchmarkFinalizer}},
				Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(0), StorageClassName: "local"},
			}
			ctrl, provider := benchmarkProviderFixture(t)
			provider.mu.Lock()
			provider.datastoreIDs = []int{0}
			provider.mu.Unlock()
			datastore := benchmarkAdmissionDatastore()
			datastore.Spec.Discovery.OpenNebulaDatastoreID, datastore.Status.ID = ptr.To(0), ptr.To(0)
			s := &Syncer{namespace: "default", ctrl: ctrl}
			scheme := runtime.NewScheme()
			require.NoError(t, storagev1.AddToScheme(scheme))
			require.NoError(t, batchv1.AddToScheme(scheme))
			require.NoError(t, corev1.AddToScheme(scheme))
			require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
			conflict := apierrors.NewConflict(schema.GroupResource{Resource: "opennebuladatastorebenchmarkruns"}, run.Name, errors.New("run changed"))
			failPatch := true
			jobLists, claimLists := 0, 0
			other := run.DeepCopy()
			other.Generation = 9
			foreign := testBenchmarkJob(t, s, other, inventoryv1alpha1.BenchmarkResourceName(benchmarkJobPrefix, *other), "unrelated")
			foreign.UID = "unrelated-job"
			foreign.OwnerReferences[0].UID = "different-run"
			priorPVC, err := s.buildBenchmarkPVC(run, "local", inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run))
			require.NoError(t, err)
			priorPVC.UID = "prior-claim"
			priorPV := benchmarkFixtureBind(provider, priorPVC, 0)
			unrelated := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
				ObjectMeta: metav1.ObjectMeta{Name: "another-run", UID: "another-uid", Generation: 1},
				Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(222)},
			}
			client := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run).
				WithObjects(run, datastore, foreign, unrelated, priorPVC, priorPV, benchmarkFixtureClass("local", 0)).
				WithInterceptorFuncs(interceptor.Funcs{
					Create: createBenchmarkFixtureObject,
					List: func(ctx context.Context, c ctrlclient.WithWatch, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
						switch list.(type) {
						case *batchv1.JobList:
							jobLists++
						case *corev1.PersistentVolumeClaimList:
							claimLists++
						}
						return c.List(ctx, list, opts...)
					},
					SubResourcePatch: func(ctx context.Context, c ctrlclient.Client, resource string, obj ctrlclient.Object, patch ctrlclient.Patch, opts ...ctrlclient.SubResourcePatchOption) error {
						if failPatch {
							return conflict
						}
						return c.SubResource(resource).Patch(ctx, obj, patch, opts...)
					},
					Delete: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.DeleteOption) error {
						if _, run := obj.(*inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun); !run {
							pre := (&ctrlclient.DeleteOptions{}).ApplyOptions(opts).Preconditions
							require.NotNil(t, pre)
							require.Equal(t, obj.GetUID(), *pre.UID)
							require.Equal(t, obj.GetResourceVersion(), *pre.ResourceVersion)
						}
						return c.Delete(ctx, obj, opts...)
					},
				}).Build()
			s.client, s.apiReader = client, client
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
			oldJob := ctrlclient.ObjectKey{Namespace: s.namespace, Name: inventoryv1alpha1.BenchmarkResourceName(benchmarkJobPrefix, *run)}
			oldPVC := ctrlclient.ObjectKey{Namespace: s.namespace, Name: inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run)}
			require.ErrorIs(t, s.reconcileBenchmarkRun(ctx, *run, nil, nil, nil), conflict)
			require.NoError(t, client.Get(ctx, oldJob, &batchv1.Job{}))
			priorClaim := &corev1.PersistentVolumeClaim{}
			require.NoError(t, client.Get(ctx, oldPVC, priorClaim))
			require.Equal(t, "0", priorClaim.Labels[benchmarkLabelDatastoreID])
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
			require.Empty(t, run.Status.PVCName)
			require.Empty(t, run.Status.JobName)
			run.Generation++
			require.NoError(t, client.Update(ctx, run))
			if deleting {
				require.NoError(t, client.Delete(ctx, run))
			}
			failPatch = false
			require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, nil))
			require.Equal(t, 1, jobLists)
			require.Equal(t, 1, claimLists)
			require.True(t, apierrors.IsNotFound(client.Get(ctx, oldJob, &batchv1.Job{})))
			require.True(t, apierrors.IsNotFound(client.Get(ctx, oldPVC, &corev1.PersistentVolumeClaim{})))
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(foreign), foreign))
			err = client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run)
			if deleting {
				require.True(t, apierrors.IsNotFound(err))
			} else {
				require.NoError(t, err)
				require.Equal(t, inventoryv1alpha1.ValidationPhaseRunning, run.Status.Phase)
				require.EqualValues(t, 2, run.Status.ObservedGeneration)
				require.Equal(t, ptr.To(0), run.Status.DatastoreID)
				require.NotEqual(t, oldPVC.Name, run.Status.PVCName)
			}
		})
	}
}

func TestBenchmarkMetricsComeFromOwnedSuccessfulAttempt(t *testing.T) {
	for _, tc := range []struct {
		name, log, phase, message           string
		terminalFailure, retry, loseBacking bool
	}{
		{name: "passing retry", log: `{"jobs":[{"read":{"iops":120,"clat_ns":{"percentile":{"99.000000":5000}}}}]}`, phase: inventoryv1alpha1.ValidationPhaseSucceeded},
		{name: "missing fio output", log: "invalid log from successful attempt", phase: inventoryv1alpha1.ValidationPhaseFailed, message: "metrics are unavailable"},
		{name: "missing latency", log: `{"jobs":[{"read":{"iops":120}}]}`, phase: inventoryv1alpha1.ValidationPhaseFailed, message: "p99 latency is missing"},
		{name: "fraction over threshold", log: `{"jobs":[{"read":{"iops":120,"clat_ns":{"percentile":{"99.000000":10490}}}}]}`, phase: inventoryv1alpha1.ValidationPhaseFailed, message: "maximum reported p99 latency above threshold: got 10.49 us"},
		{name: "write-only with inactive read", log: `{"jobs":[{"read":{"iops":0,"total_ios":0},"write":{"iops":120,"clat_ns":{"percentile":{"99.000000":5000}}}}]}`, phase: inventoryv1alpha1.ValidationPhaseSucceeded},
		{name: "slow write direction", log: `{"jobs":[{"read":{"iops":120,"clat_ns":{"percentile":{"99.000000":8000}}},"write":{"iops":120,"clat_ns":{"percentile":{"99.000000":30000}}}}]}`, phase: inventoryv1alpha1.ValidationPhaseFailed, message: "maximum reported p99 latency above threshold: got 30 us"},
		{name: "slow later job", log: `{"jobs":[{"read":{"iops":120,"clat_ns":{"percentile":{"99.000000":8000}}}},{"read":{"iops":20,"clat_ns":{"percentile":{"99.000000":30000}}}}]}`, phase: inventoryv1alpha1.ValidationPhaseFailed, message: "maximum reported p99 latency above threshold: got 30 us"},
		{name: "missing active write latency", log: `{"jobs":[{"read":{"iops":120,"clat_ns":{"percentile":{"99.000000":8000}}},"write":{"total_ios":12}}]}`, phase: inventoryv1alpha1.ValidationPhaseFailed, message: "p99 latency is missing"},
		{name: "null active write latency", log: `{"jobs":[{"read":{"iops":120,"clat_ns":{"percentile":{"99.000000":8000}}},"write":{"total_ios":12,"clat_ns":{"percentile":{"99.000000":null}}}}]}`, phase: inventoryv1alpha1.ValidationPhaseFailed, message: "p99 latency is missing"},
		{name: "terminal failure", terminalFailure: true, phase: inventoryv1alpha1.ValidationPhaseFailed, message: "benchmark failed"},
		{name: "could not verify backing at completion", log: `{"jobs":[{"read":{"iops":120}}]}`, phase: inventoryv1alpha1.ValidationPhaseRunning, message: "cannot verify PV", loseBacking: true},
		{name: "missing start receipt", log: `{"jobs":[{"read":{"iops":120}}]}`, phase: inventoryv1alpha1.ValidationPhaseRunning, message: "lacks an exact fio start receipt"},
		{name: "retry still running", retry: true, phase: inventoryv1alpha1.ValidationPhaseRunning},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
				ObjectMeta: metav1.ObjectMeta{Name: "metrics", UID: "metrics-run", Generation: 1, Finalizers: []string{benchmarkFinalizer}},
				Spec: inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{
					DatastoreID: ptr.To(111), Thresholds: inventoryv1alpha1.BenchmarkThresholds{
						MinReadIops: ptr.To(int64(100)), MaxLatencyP99Micros: ptr.To(int64(10)),
					},
				},
			}
			if tc.name == "write-only with inactive read" {
				run.Spec.Thresholds.MinReadIops = nil
			}
			if tc.retry {
				run.Generation++
				old := metav1.NewTime(time.Unix(1000, 0))
				run.Status = inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{
					ObservedGeneration: 1, DatastoreID: ptr.To(222), Phase: inventoryv1alpha1.ValidationPhaseSucceeded,
					StartedAt: &old, CompletedAt: &old, FailureLog: "previous attempt",
					Result: inventoryv1alpha1.ValidationResult{ReadIops: ptr.To(int64(999))},
				}
			}
			ctrl, provider := benchmarkProviderFixture(t)
			s := &Syncer{ctrl: ctrl, namespace: "default"}
			jobName := inventoryv1alpha1.BenchmarkResourceName(benchmarkJobPrefix, *run)
			claim, err := s.buildBenchmarkPVC(run, "local", inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run))
			require.NoError(t, err)
			claim.UID = "metrics-claim"
			pv := benchmarkFixtureBind(provider, claim, 111)
			job := testBenchmarkJob(t, s, run, jobName, claim.Name)
			bindValidationJobClaim(job, claim)
			job.UID, job.Status.Failed = "metrics-job", 1
			if tc.name != "missing start receipt" && !tc.retry {
				enrollValidationResultFixture(t, job, claim, pv, run.Generation)
			}
			switch {
			case tc.terminalFailure:
				job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}
			case !tc.retry:
				markValidationJobComplete(job)
			}
			owner := metav1.OwnerReference{APIVersion: "batch/v1", Kind: "Job", Name: jobName, UID: job.UID, Controller: ptr.To(true)}
			pod := func(name string, phase corev1.PodPhase) corev1.Pod {
				return corev1.Pod{ObjectMeta: metav1.ObjectMeta{
					Name: name, UID: types.UID(name), Namespace: s.namespace, OwnerReferences: []metav1.OwnerReference{owner},
				}, Spec: *job.Spec.Template.Spec.DeepCopy(), Status: corev1.PodStatus{Phase: phase}}
			}
			foreign := pod("foreign", corev1.PodSucceeded)
			foreign.OwnerReferences[0].UID = "previous-job"
			attempts := []corev1.Pod{pod("failed-first", corev1.PodFailed), foreign}
			if !tc.terminalFailure && !tc.retry {
				attempts = append(attempts, pod("successful-retry", corev1.PodSucceeded))
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/api/v1/namespaces/default/pods":
					w.Header().Set("Content-Type", "application/json")
					if err := json.NewEncoder(w).Encode(corev1.PodList{
						TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PodList"}, Items: attempts,
					}); err != nil {
						t.Error(err)
					}
				case r.URL.Path == "/api/v1/namespaces/default/pods/successful-retry" && !tc.terminalFailure && !tc.retry:
					writeValidationPodFixture(t, w, &attempts[2])
				case r.URL.Path == "/api/v1/namespaces/default/pods/failed-first" && tc.terminalFailure:
					writeValidationPodFixture(t, w, &attempts[0])
				case strings.HasSuffix(r.URL.Path, "/successful-retry/log") && !tc.terminalFailure && !tc.retry:
					_, _ = fmt.Fprint(w, tc.log)
				case strings.HasSuffix(r.URL.Path, "/failed-first/log") && tc.terminalFailure:
					_, _ = fmt.Fprint(w, "fio failed on the owned attempt")
				default:
					t.Errorf("unexpected API request for %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			t.Cleanup(server.Close)
			s.kube, err = kubernetes.NewForConfig(&rest.Config{Host: server.URL})
			require.NoError(t, err)
			scheme := runtime.NewScheme()
			require.NoError(t, storagev1.AddToScheme(scheme))
			require.NoError(t, batchv1.AddToScheme(scheme))
			require.NoError(t, corev1.AddToScheme(scheme))
			require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
			builder := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run).WithObjects(run, job, claim)
			if !tc.loseBacking {
				builder.WithObjects(pv)
			}
			client := builder.Build()
			s.client, s.apiReader = client, client

			require.NoError(t, s.reconcileBenchmarkRuns(ctx, nil, nil))
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
			require.Equal(t, tc.phase, run.Status.Phase)
			require.Contains(t, run.Status.Message, tc.message)
			switch {
			case tc.terminalFailure:
				require.Equal(t, "fio failed on the owned attempt", run.Status.FailureLog)
			case tc.name == "missing fio output":
				require.Equal(t, tc.log, run.Status.FailureLog)
			case tc.name == "write-only with inactive read":
				require.Equal(t, ptr.To(int64(120)), run.Status.Result.WriteIops)
				require.Nil(t, run.Status.Result.LatencyP99Micros)
				require.Contains(t, run.Status.Summary, "first-job read p99:-")
			case tc.name == "slow write direction" || tc.name == "slow later job":
				require.Equal(t, ptr.To(int64(8)), run.Status.Result.LatencyP99Micros)
				require.Contains(t, run.Status.Summary, "first-job read p99:8µs")
			case tc.phase == inventoryv1alpha1.ValidationPhaseSucceeded:
				require.Equal(t, ptr.To(int64(120)), run.Status.Result.ReadIops)
			case tc.loseBacking || tc.name == "missing start receipt":
				require.Empty(t, run.Status.Result)
				require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(job), job))
			case tc.retry:
				require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(job), job))
				require.Equal(t, ptr.To(111), run.Status.DatastoreID)
				require.Nil(t, run.Status.CompletedAt)
				require.Empty(t, run.Status.Result)
				require.Empty(t, run.Status.FailureLog)
				require.True(t, run.Status.StartedAt.After(time.Unix(1000, 0)))
			}
		})
	}
}

func TestBenchmarkIndexUsesOnlyCurrentRecordedResults(t *testing.T) {
	ctx := context.Background()
	run := func(name string, specID, observedID int, observedGeneration int64) *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun {
		return &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
			ObjectMeta: metav1.ObjectMeta{Name: name, Generation: 2},
			Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(specID)},
			Status: inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{
				ObservedGeneration: observedGeneration, DatastoreID: ptr.To(observedID), SelectedDatastoreID: ptr.To(observedID), Phase: inventoryv1alpha1.ValidationPhaseSucceeded,
			},
		}
	}
	current := run("current", 0, 0, 2)
	s, _, _, _ := statusWriteFixture(t, current, run("repointed", 222, 111, 1), run("old-generation", 333, 333, 1), run("conflicting", 444, 555, 2))
	results, err := s.loadLatestBenchmarkResults(ctx)
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.Contains(t, results, 0)
	require.Equal(t, current.Name, results[0].RunName)
}

func TestBenchmarkCleanupConflictDoesNotStallDatastoreSync(t *testing.T) {
	ctx := context.Background()
	now := metav1.Now()
	deleting := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
		ObjectMeta: metav1.ObjectMeta{
			Name: "a-deleting", Generation: 1, UID: "deleting-run",
			DeletionTimestamp: &now, Finalizers: []string{benchmarkFinalizer},
		},
		Spec: inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(100)},
	}
	legacy := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
		Namespace: "kube-system", Name: inventoryv1alpha1.BenchmarkResourceName(benchmarkJobPrefix, *deleting), UID: "legacy-job",
		Labels: benchmarkResourceLabels(deleting),
	}}
	unrelated := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
		ObjectMeta: metav1.ObjectMeta{Name: "z-unrelated", Generation: 1, UID: "unrelated-run"},
		Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(222), StorageClassName: "for-222"},
	}
	datastore := benchmarkAdmissionDatastore()
	datastore.Spec.Discovery.OpenNebulaDatastoreID = ptr.To(100)
	datastore.Status.ID = ptr.To(100)
	s, client, _, _ := statusWriteFixture(t, deleting, legacy, unrelated, datastore, benchmarkFixtureClass("for-222", 222))

	require.NoError(t, s.syncDatastores(ctx))
	require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(deleting), deleting))
	require.Equal(t, []string{benchmarkFinalizer}, deleting.Finalizers)
	require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(legacy), legacy))
	require.Equal(t, types.UID("legacy-job"), legacy.UID)
	require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(unrelated), unrelated))
	require.Equal(t, inventoryv1alpha1.ValidationPhaseFailed, unrelated.Status.Phase)
	require.Contains(t, unrelated.Status.Message, "ID 222 was not found")
	var jobs batchv1.JobList
	var claims corev1.PersistentVolumeClaimList
	require.NoError(t, client.List(ctx, &jobs))
	require.NoError(t, client.List(ctx, &claims))
	require.Len(t, jobs.Items, 1)
	require.Equal(t, legacy.UID, jobs.Items[0].UID)
	require.Empty(t, claims.Items)
	require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(datastore), datastore))
	require.Equal(t, "ceph", datastore.Status.OpenNebula.Name)
}

func TestBenchmarkParentDeletionRequiresExplicitVerifiedPVCCleanup(t *testing.T) {
	for _, propagation := range []metav1.DeletionPropagation{"", metav1.DeletePropagationForeground} {
		t.Run(fmt.Sprintf("propagation=%q", propagation), func(t *testing.T) {
			ctx := context.Background()
			run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
				ObjectMeta: metav1.ObjectMeta{Name: "reclaim", UID: "run-uid", Generation: 1, Finalizers: []string{benchmarkFinalizer}},
				Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(111), StorageClassName: "local"},
			}
			s, client, provider, _ := statusWriteFixture(t, run)
			name := inventoryv1alpha1.BenchmarkResourceName(benchmarkPVCPrefix, *run)
			claim, err := s.buildBenchmarkPVC(run, "local", name)
			require.NoError(t, err)
			claim.UID = "bound-claim"
			pv := benchmarkFixtureBind(provider, claim, 111)
			require.NoError(t, client.Create(ctx, claim))

			var deleteOptions []ctrlclient.DeleteOption
			if propagation != "" {
				deleteOptions = append(deleteOptions, ctrlclient.PropagationPolicy(propagation))
			}
			require.NoError(t, client.Delete(ctx, run, deleteOptions...))
			key := ctrlclient.ObjectKeyFromObject(run)
			require.NoError(t, client.Get(ctx, key, run))
			require.NotNil(t, run.DeletionTimestamp)
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim))
			require.Empty(t, claim.OwnerReferences)

			require.ErrorContains(t, s.reconcileBenchmarkRun(ctx, *run, nil, nil, nil), "cannot verify PV")
			require.NoError(t, client.Get(ctx, key, run))
			require.Contains(t, run.Finalizers, benchmarkFinalizer)
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim))

			require.NoError(t, client.Create(ctx, pv))
			const requestKey = "storage-provider.opennebula.sparkaiur.io/validation-request"
			original := claim.Annotations[requestKey]
			claim.Annotations[requestKey] = "OpenNebulaDatastoreBenchmarkRun/reclaim/previous-run/1"
			require.NoError(t, client.Update(ctx, claim))
			require.ErrorContains(t, s.reconcileBenchmarkRun(ctx, *run, nil, nil, nil), "is not bound to run")
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim))

			claim.Annotations[requestKey] = original
			require.NoError(t, client.Update(ctx, claim))
			require.NoError(t, s.reconcileBenchmarkRun(ctx, *run, nil, nil, nil))
			require.True(t, apierrors.IsNotFound(client.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), claim)))
			require.True(t, apierrors.IsNotFound(client.Get(ctx, key, run)))
		})
	}
}
