package driver

import (
	"context"
	"testing"

	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	inventorycache "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/cache"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func topologyRecord(name string, specID, statusID int, systemDatastores ...int) *inventoryv1alpha1.OpenNebulaDatastore {
	item := &inventoryv1alpha1.OpenNebulaDatastore{}
	item.Name = name
	item.Spec.Enabled = true
	item.Spec.Discovery.Allowed = true
	item.Spec.Discovery.OpenNebulaDatastoreID = ptr.To(specID)
	item.Status.ID = ptr.To(statusID)
	item.Status.Backend = "local"
	item.Status.OpenNebula.CompatibleSystemDatastores = systemDatastores
	return item
}

func topologyRuntime(t *testing.T, records ...*inventoryv1alpha1.OpenNebulaDatastore) *KubeRuntime {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
	builder := ctrlfake.NewClientBuilder().WithScheme(scheme)
	for _, record := range records {
		builder = builder.WithObjects(record)
	}
	return &KubeRuntime{enabled: true, inventoryClient: builder.Build()}
}

func TestInventoryTopologyRefusesAmbiguousDatastoreRecord(t *testing.T) {
	cases := map[string][]*inventoryv1alpha1.OpenNebulaDatastore{
		"zero repointed to positive": {topologyRecord("custom", 100, 0, 9)},
		"positive repointed to zero": {topologyRecord("custom", 0, 100, 9)},
		"duplicate spec identity":    {topologyRecord("aaa-legacy", 100, 100, 9), topologyRecord("ds-100", 100, 100, 0)},
		"stale status association":   {topologyRecord("aaa-stale", 200, 100, 9), topologyRecord("ds-100", 100, 100, 0)},
	}
	for name, records := range cases {
		t.Run(name, func(t *testing.T) {
			r := topologyRuntime(t, records...)
			_, err := r.OpenNebulaDatastoreByID(context.Background(), 100)
			require.ErrorIs(t, err, inventorycache.ErrAmbiguousDatastoreAuthority)
			_, _, err = r.compatibleSystemDatastoresForDatastore(context.Background(), 100)
			require.ErrorIs(t, err, inventorycache.ErrAmbiguousDatastoreAuthority)
		})
	}
}

func TestInventoryTopologyUsesCanonicalDatastoreRecord(t *testing.T) {
	r := topologyRuntime(t, topologyRecord("ds-100", 100, 100, 102, 101), topologyRecord("ds-200", 200, 200, 9))
	values, reason, err := r.compatibleSystemDatastoresForDatastore(context.Background(), 100)
	require.NoError(t, err)
	require.Empty(t, reason)
	require.Equal(t, []string{"101", "102"}, values)
	zero := topologyRuntime(t, topologyRecord("custom-zero", 0, 0, 104))
	values, _, err = zero.compatibleSystemDatastoresForDatastore(context.Background(), 0)
	require.NoError(t, err)
	require.Equal(t, []string{"104"}, values)
	_, err = r.OpenNebulaDatastoreByID(context.Background(), 300)
	require.Error(t, err)
}

func TestInventoryTopologyRetainsExplicitZeroInRecoveryAndPodAdmission(t *testing.T) {
	ctx := context.Background()
	runtime := topologyRuntime(t, topologyRecord("ds-0", 0, 0, 0, 106))
	pv, pvc := newLocalPVAndPVC("zero-topology", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
		map[string]string{annotationDatastoreID: "0"})
	values, _, err := runtime.CompatibleSystemDatastoresForRuntimeContext(ctx, volumeRuntimeContextFromPVAndPVC(pv, pvc))
	require.NoError(t, err)
	require.Equal(t, []string{"0", "106"}, values)
	webhook := &LastNodePreferenceWebhook{driver: &Driver{kubeRuntime: runtime}}
	values, _, err = webhook.compatibleSystemDatastoresForPV(ctx, pv)
	require.NoError(t, err)
	require.Equal(t, []string{"0", "106"}, values)
}
