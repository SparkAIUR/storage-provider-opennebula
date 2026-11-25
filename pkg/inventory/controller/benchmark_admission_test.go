package controller

import (
	"context"
	"testing"

	datastoreSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/datastore"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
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
			require.NoError(t, corev1.AddToScheme(scheme))
			require.NoError(t, batchv1.AddToScheme(scheme))
			require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
			run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{ObjectMeta: metav1.ObjectMeta{Name: "admission", Generation: 1}, Spec: inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: 111, StorageClassName: "local", NodeSelector: map[string]string{corev1.LabelHostname: "node-a"}}}
			node := &inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}, Status: inventoryv1alpha1.OpenNebulaNodeStatus{Phase: inventoryv1alpha1.NodePhaseReady, DisplayState: "Ready", ActiveHotplugPressure: 7, Hotplug: inventoryv1alpha1.OpenNebulaNodeHotplugStatus{Ready: true}}}
			datastore := benchmarkAdmissionDatastore()
			client := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run, node, datastore, &batchv1.Job{}).WithObjects(run, node, datastore).Build()
			kube := fake.NewSimpleClientset()
			s := &Syncer{client: client, apiReader: client, kube: kube, namespace: "default"}
			ds := datastoreSchema.Datastore{ID: 111, Name: "local"}
			discovered := map[int]datastoreSchema.Datastore{111: ds}
			require.NoError(t, s.reconcileBenchmarkRuns(ctx, discovered, nil))
			current := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
			require.NoError(t, client.Get(ctx, types.NamespacedName{Name: run.Name}, current))
			require.Equal(t, inventoryv1alpha1.ValidationPhaseRunning, current.Status.Phase)
			jobName, pvcName := current.Status.JobName, current.Status.PVCName
			if restartAt != "running" {
				current.Status = inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{}
				require.NoError(t, client.Status().Update(ctx, current))
			}
			switch restartAt {
			case "after-pvc-healthy", "after-pvc-unverified", "after-pvc-repointed":
				require.NoError(t, client.Delete(ctx, &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: jobName, Namespace: "default"}}))
			}
			if restartAt != "after-pvc-healthy" {
				require.NoError(t, client.Get(ctx, types.NamespacedName{Name: node.Name}, node))
				node.Status.ActiveHotplugPressure = 8
				require.NoError(t, client.Status().Update(ctx, node))
			}
			switch restartAt {
			case "after-pvc-unverified":
				discovered = nil
			case "running", "before-status", "after-pvc-repointed":
				require.NoError(t, client.Get(ctx, types.NamespacedName{Name: datastore.Name}, datastore))
				datastore.Spec.Discovery.OpenNebulaDatastoreID = ptr.To(112)
				require.NoError(t, client.Update(ctx, datastore))
			}
			s = &Syncer{client: client, apiReader: client, kube: kube, namespace: "default"}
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
			require.NoError(t, client.Get(ctx, types.NamespacedName{Name: pvcName, Namespace: "default"}, &corev1.PersistentVolumeClaim{}))
			job := &batchv1.Job{}
			require.NoError(t, client.Get(ctx, types.NamespacedName{Name: jobName, Namespace: "default"}, job))
			job.Status.Succeeded = 1
			require.NoError(t, client.Status().Update(ctx, job))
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
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, batchv1.AddToScheme(scheme))
	require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
	run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{ObjectMeta: metav1.ObjectMeta{Name: "blocked", Generation: 1}, Spec: inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: 111, NodeSelector: map[string]string{corev1.LabelHostname: "node-a"}}}
	node := &inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}, Status: inventoryv1alpha1.OpenNebulaNodeStatus{Phase: inventoryv1alpha1.NodePhaseReady, DisplayState: "Ready", ActiveHotplugPressure: 8, Hotplug: inventoryv1alpha1.OpenNebulaNodeHotplugStatus{Ready: true}}}
	client := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run).WithObjects(run, node, benchmarkAdmissionDatastore()).Build()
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
	for _, retained := range []bool{false, true} {
		name := "datastore-repoint-during-pvc-create"
		want := "ambiguous inventory datastore authority"
		if retained {
			name, want = "node-pressure-during-pv-read", "node-a"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			scheme := runtime.NewScheme()
			require.NoError(t, corev1.AddToScheme(scheme))
			require.NoError(t, batchv1.AddToScheme(scheme))
			require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
			run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
				ObjectMeta: metav1.ObjectMeta{Name: "bench", Generation: 1},
				Spec: inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{
					DatastoreID: 111, StorageClassName: "local", NodeSelector: map[string]string{corev1.LabelHostname: "node-a"},
				},
			}
			datastore := benchmarkAdmissionDatastore()
			node := &inventoryv1alpha1.OpenNebulaNode{
				ObjectMeta: metav1.ObjectMeta{Name: "node-a"},
				Status: inventoryv1alpha1.OpenNebulaNodeStatus{
					Phase: inventoryv1alpha1.NodePhaseReady, DisplayState: "Ready", ActiveHotplugPressure: 7,
					Hotplug: inventoryv1alpha1.OpenNebulaNodeHotplugStatus{Ready: true},
				},
			}
			ds := datastoreSchema.Datastore{ID: 111, Name: "local"}
			s := &Syncer{kube: fake.NewSimpleClientset(), namespace: "default"}
			builder := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run, node).WithObjects(run, node, datastore)
			if retained {
				resolved := s.resolveBenchmarkRun(*run, ds, nil)
				pvc, err := s.buildBenchmarkPVC(&resolved, ds, benchmarkResourceName(benchmarkPVCPrefix, resolved))
				require.NoError(t, err)
				pvc.Spec.VolumeName = "bound-volume"
				builder.WithObjects(pvc, &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "bound-volume"}})
			}
			changed, jobCreates := false, 0
			client := builder.WithInterceptorFuncs(interceptor.Funcs{
				Create: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.CreateOption) error {
					switch obj.(type) {
					case *batchv1.Job:
						jobCreates++
					case *corev1.PersistentVolumeClaim:
						require.False(t, retained)
						require.NoError(t, c.Get(ctx, ctrlclient.ObjectKeyFromObject(datastore), datastore))
						datastore.Spec.Discovery.OpenNebulaDatastoreID = ptr.To(112)
						require.NoError(t, c.Update(ctx, datastore))
						changed = true
					}
					return c.Create(ctx, obj, opts...)
				},
				Get: func(ctx context.Context, c ctrlclient.WithWatch, key ctrlclient.ObjectKey, obj ctrlclient.Object, opts ...ctrlclient.GetOption) error {
					if _, pv := obj.(*corev1.PersistentVolume); pv {
						require.True(t, retained)
						require.NoError(t, c.Get(ctx, ctrlclient.ObjectKeyFromObject(node), node))
						node.Status.ActiveHotplugPressure = 8
						require.NoError(t, c.Status().Update(ctx, node))
						changed = true
					}
					return c.Get(ctx, key, obj, opts...)
				},
			}).Build()
			s.client, s.apiReader = client, client
			require.NoError(t, s.reconcileBenchmarkRuns(ctx, map[int]datastoreSchema.Datastore{111: ds}, nil))
			require.True(t, changed)
			require.Zero(t, jobCreates)
			require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(run), run))
			require.Equal(t, inventoryv1alpha1.ValidationPhaseFailed, run.Status.Phase)
			require.Contains(t, run.Status.Message, want)
		})
	}
}

func benchmarkAdmissionDatastore() *inventoryv1alpha1.OpenNebulaDatastore {
	item := &inventoryv1alpha1.OpenNebulaDatastore{ObjectMeta: metav1.ObjectMeta{Name: "custom-local"}}
	item.Spec.Discovery.OpenNebulaDatastoreID = ptr.To(111)
	item.Status.ID = ptr.To(111)
	return item
}

func TestBenchmarkAdmissionUsesDatastoreIdentityForDirectAndAutoRuns(t *testing.T) {
	for _, name := range []string{"direct", "auto"} {
		for _, state := range []string{"healthy", "repointed", "duplicate"} {
			t.Run(name+"/"+state, func(t *testing.T) {
				ctx := context.Background()
				scheme := runtime.NewScheme()
				require.NoError(t, corev1.AddToScheme(scheme))
				require.NoError(t, batchv1.AddToScheme(scheme))
				require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
				run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
					ObjectMeta: metav1.ObjectMeta{Name: name, Generation: 1},
					Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: 111, StorageClassName: "local"},
				}
				datastore := benchmarkAdmissionDatastore()
				builder := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run).WithObjects(run)
				switch state {
				case "repointed":
					datastore.Status.OpenNebula.ID = ptr.To(0)
				case "duplicate":
					duplicate := datastore.DeepCopy()
					duplicate.Name = "ds-111"
					builder.WithObjects(duplicate)
				}
				client := builder.WithObjects(datastore).Build()
				s := &Syncer{client: client, apiReader: client, kube: fake.NewSimpleClientset(), namespace: "default"}
				discovered := map[int]datastoreSchema.Datastore{111: {ID: 111, Name: "local"}}
				require.NoError(t, s.reconcileBenchmarkRuns(ctx, discovered, nil))
				if name == "auto" && state == "healthy" {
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
					require.Equal(t, inventoryv1alpha1.ValidationPhaseRunning, runs.Items[0].Status.Phase)
				} else {
					require.Empty(t, jobs.Items)
					require.Empty(t, pvcs.Items)
					require.Equal(t, name, runs.Items[0].Name)
					require.Equal(t, inventoryv1alpha1.ValidationPhaseFailed, runs.Items[0].Status.Phase)
					require.Contains(t, runs.Items[0].Status.Message, "ambiguous inventory datastore authority")
				}
			})
		}
	}
}
