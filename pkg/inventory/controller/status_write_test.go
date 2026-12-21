package controller

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenNebula/one/src/oca/go/src/goca"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	inventorycache "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/cache"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/klog/v2/textlogger"
	"k8s.io/utils/ptr"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	crlog "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

type statusWriteProvider struct {
	mu                  sync.Mutex
	datastoreState      int
	freeMB              int
	vmLCMState          int
	vmHistory           string
	vmTemplate          string
	vmInfoPrefix        string
	vmRows              map[int]string
	failMethod          string
	failures            int
	validationImages    map[int]string
	imagePoolXML        string
	datastoreIDs        []int
	validationTopology  bool
	datastorePoolXML    string
	beforeDatastoreRead func()
	beforeStatusPatch   func(context.Context, ctrlclient.Client, ctrlclient.Object)
}

// statusWriteFixture runs the real datastore and node sync against an XML-RPC
// provider and counts every status subresource write the controller sends.
func statusWriteFixture(t *testing.T, objects ...ctrlclient.Object) (*Syncer, ctrlclient.Client, *statusWriteProvider, *int) {
	t.Helper()
	provider := &statusWriteProvider{freeMB: 10000, vmLCMState: 3, datastoreIDs: []int{100}}
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var call struct {
			Method string `xml:"methodName"`
			Params []struct {
				Int *int `xml:"value>i4"`
				Alt *int `xml:"value>int"`
				I8  *int `xml:"value>i8"`
			} `xml:"params>param"`
		}
		require.NoError(t, xml.NewDecoder(r.Body).Decode(&call))
		provider.mu.Lock()
		defer provider.mu.Unlock()
		ok, body, code := 1, "", 0
		tplXML := `<TEMPLATE/>`
		if provider.vmTemplate != "" {
			tplXML = `<TEMPLATE>` + provider.vmTemplate + `</TEMPLATE>`
		}
		vm := fmt.Sprintf(`<VM><ID>11</ID><NAME>node-test</NAME><STATE>3</STATE><LCM_STATE>%d</LCM_STATE>%s%s</VM>`, provider.vmLCMState, tplXML, provider.vmHistory)
		switch call.Method {
		case "one.datastorepool.info":
			if provider.beforeDatastoreRead != nil {
				provider.beforeDatastoreRead()
			}
			body = "<DATASTORE_POOL>"
			var compatible string
			if provider.validationTopology {
				compatible = "<COMPATIBLE_SYS_DS>104</COMPATIBLE_SYS_DS>"
				body += `<DATASTORE><ID>104</ID><NAME>system</NAME><TYPE>SYSTEM</TYPE><TM_MAD>ssh</TM_MAD><STATE>0</STATE></DATASTORE>`
			}
			for _, id := range provider.datastoreIDs {
				body += fmt.Sprintf(`<DATASTORE><ID>%d</ID><NAME>ceph</NAME><TYPE>IMAGE</TYPE><DS_MAD>ceph</DS_MAD><TM_MAD>ceph</TM_MAD><STATE>%d</STATE><TOTAL_MB>20000</TOTAL_MB><FREE_MB>%d</FREE_MB><TEMPLATE>%s<DISK_TYPE>RBD</DISK_TYPE><BRIDGE_LIST>bridge</BRIDGE_LIST><CEPH_HOST>fixture-mon</CEPH_HOST><POOL_NAME>fixture-pool</POOL_NAME><CEPH_USER>fixture-user</CEPH_USER><CEPH_SECRET>fixture-secret</CEPH_SECRET></TEMPLATE></DATASTORE>`, id, provider.datastoreState, provider.freeMB, compatible)
			}
			body += "</DATASTORE_POOL>"
			if provider.datastorePoolXML != "" {
				body = provider.datastorePoolXML
			}
		case "one.hostpool.info":
			body = `<HOST_POOL><HOST><ID>1</ID><NAME>bridge</NAME><STATE>2</STATE></HOST></HOST_POOL>`
		case "one.vmpool.info":
			body = "<VM_POOL>" + vm + "</VM_POOL>"
			if provider.vmRows != nil {
				body = "<VM_POOL>"
				for _, row := range provider.vmRows {
					body += row
				}
				body += "</VM_POOL>"
			}
		case "one.imagepool.info":
			body = provider.imagePoolXML
		case "one.vmpool.infoextended":
			body = "<VM_POOL>" + strings.Replace(vm, "<VM>", "<VM>"+provider.vmInfoPrefix, 1) + "</VM_POOL>"
			if provider.vmRows != nil {
				param := call.Params[2]
				for _, id := range []*int{param.Int, param.Alt, param.I8} {
					if id != nil {
						body = "<VM_POOL>" + provider.vmRows[*id] + "</VM_POOL>"
					}
				}
			}
		case "one.image.info":
			require.GreaterOrEqual(t, len(call.Params), 2)
			param := call.Params[1]
			if id := param.Int; id != nil {
				body = provider.validationImages[*id]
			} else if id := param.Alt; id != nil {
				body = provider.validationImages[*id]
			} else if id := param.I8; id != nil {
				body = provider.validationImages[*id]
			}
			if body == "" {
				t.Errorf("unexpected validation image lookup for %+v", param)
				ok, body, code = 0, "missing validation image", 0x800
			}
		default:
			t.Errorf("unexpected XML-RPC method %s", call.Method)
			ok, body, code = 0, "unexpected", 0x800
		}
		if call.Method == provider.failMethod && provider.failures > 0 {
			provider.failures--
			ok, body, code = 0, "provider unavailable", 0x800
		}
		var escaped strings.Builder
		require.NoError(t, xml.EscapeText(&escaped, []byte(body)))
		_, err := fmt.Fprintf(w, `<methodResponse><params><param><value><array><data><value><boolean>%d</boolean></value><value><string>%s</string></value><value><int>%d</int></value></data></array></value></param></params></methodResponse>`, ok, escaped.String(), code)
		require.NoError(t, err)
	}))
	t.Cleanup(endpoint.Close)
	scheme := runtime.NewScheme()
	require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, batchv1.AddToScheme(scheme))
	require.NoError(t, storagev1.AddToScheme(scheme))
	statusWrites := 0
	client := ctrlfake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&inventoryv1alpha1.OpenNebulaDatastore{}, &inventoryv1alpha1.OpenNebulaNode{},
			&inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}).
		WithObjects(objects...).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, c ctrlclient.Client, subResource string, obj ctrlclient.Object, patch ctrlclient.Patch, opts ...ctrlclient.SubResourcePatchOption) error {
				statusWrites++
				if provider.beforeStatusPatch != nil {
					provider.beforeStatusPatch(ctx, c, obj)
				}
				return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
			},
			SubResourceUpdate: func(ctx context.Context, c ctrlclient.Client, subResource string, obj ctrlclient.Object, opts ...ctrlclient.SubResourceUpdateOption) error {
				statusWrites++
				return c.SubResource(subResource).Update(ctx, obj, opts...)
			},
		}).Build()
	identities, err := opennebula.ParseCephBridgeIdentities("")
	require.NoError(t, err)
	kube := fake.NewSimpleClientset(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-test", UID: "node-uid", ResourceVersion: "1"}})
	syncer := &Syncer{bridgeIdentities: identities, client: client, apiReader: client, kube: kube, namespace: "kube-system",
		ctrl: goca.NewController(opennebula.NewClient(opennebula.OpenNebulaConfig{Endpoint: endpoint.URL, Credentials: "fixture:fixture"}).Client)}
	return syncer, client, provider, &statusWrites
}

func conditionsByType(conditions []metav1.Condition) map[string]metav1.Condition {
	result := make(map[string]metav1.Condition, len(conditions))
	for _, condition := range conditions {
		result[condition.Type] = condition
	}
	return result
}

func backdateConditions(conditions []metav1.Condition, past metav1.Time) {
	for i := range conditions {
		conditions[i].LastTransitionTime = past
	}
}

func TestDatastoreSyncWritesStatusOnlyWhenObservationChanges(t *testing.T) {
	ctx := context.Background()
	item := &inventoryv1alpha1.OpenNebulaDatastore{
		ObjectMeta: metav1.ObjectMeta{Name: datastoreObjectName(100), Generation: 1},
		Spec:       inventoryv1alpha1.OpenNebulaDatastoreSpec{Enabled: true, Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{OpenNebulaDatastoreID: ptr.To(100), ExpectedBackend: "ceph-rbd", Allowed: true}},
	}
	missing := &inventoryv1alpha1.OpenNebulaDatastore{
		ObjectMeta: metav1.ObjectMeta{Name: datastoreObjectName(404), Generation: 1},
		Spec:       inventoryv1alpha1.OpenNebulaDatastoreSpec{Enabled: true, Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{OpenNebulaDatastoreID: ptr.To(404), ExpectedBackend: "ceph-rbd", Allowed: true}},
	}
	syncer, client, provider, statusWrites := statusWriteFixture(t, item, missing)
	read := func(name string) *inventoryv1alpha1.OpenNebulaDatastore {
		current := &inventoryv1alpha1.OpenNebulaDatastore{}
		require.NoError(t, client.Get(ctx, types.NamespacedName{Name: name}, current))
		return current
	}

	require.NoError(t, syncer.syncDatastores(ctx))
	require.Equal(t, 2, *statusWrites, "the first observation of each datastore is recorded")
	past := metav1.NewTime(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
	for _, name := range []string{item.Name, missing.Name} {
		current := read(name)
		require.NotEmpty(t, current.Status.Conditions)
		backdateConditions(current.Status.Conditions, past)
		require.NoError(t, client.Status().Update(ctx, current))
	}
	recorded, recordedMissing := read(item.Name), read(missing.Name)

	*statusWrites = 0
	for range 3 {
		require.NoError(t, syncer.syncDatastores(ctx))
	}
	require.Zero(t, *statusWrites, "an unchanged provider observation sends no status write")
	require.Equal(t, recorded.ResourceVersion, read(item.Name).ResourceVersion)
	require.Equal(t, recordedMissing.ResourceVersion, read(missing.Name).ResourceVersion)
	require.Equal(t, recorded.Status, read(item.Name).Status)

	provider.mu.Lock()
	provider.freeMB = 9000
	provider.mu.Unlock()
	require.NoError(t, syncer.syncDatastores(ctx))
	require.Equal(t, 1, *statusWrites, "a capacity change is still recorded")
	afterCapacity := read(item.Name)
	require.EqualValues(t, 9000*1024*1024, afterCapacity.Status.Capacity.FreeBytes)
	for _, condition := range afterCapacity.Status.Conditions {
		require.True(t, condition.LastTransitionTime.Equal(&past), "%s did not transition", condition.Type)
	}

	*statusWrites = 0
	provider.mu.Lock()
	provider.datastoreState = 1
	provider.mu.Unlock()
	require.NoError(t, syncer.syncDatastores(ctx))
	require.Equal(t, 1, *statusWrites, "a provider-disabled transition is recorded")
	before, after := conditionsByType(afterCapacity.Status.Conditions), conditionsByType(read(item.Name).Status.Conditions)
	require.Equal(t, metav1.ConditionTrue, before["ProvisioningEnabled"].Status)
	require.Equal(t, metav1.ConditionFalse, after["ProvisioningEnabled"].Status)
	require.Equal(t, "ProviderDisabled", after["ProvisioningEnabled"].Reason)
	transitioned := 0
	for conditionType, condition := range after {
		if condition.Status != before[conditionType].Status {
			transitioned++
			require.True(t, condition.LastTransitionTime.After(past.Time), "%s transitioned", conditionType)
			continue
		}
		require.True(t, condition.LastTransitionTime.Equal(&past), "%s did not transition", conditionType)
	}
	require.Positive(t, transitioned)
}

func TestDatastoreSyncPersistsOnlyVerifiedSystemTopology(t *testing.T) {
	ctx := context.Background()
	syncer, client, provider, _ := statusWriteFixture(t)
	provider.mu.Lock()
	provider.datastorePoolXML = `<DATASTORE_POOL>
<DATASTORE><ID>100</ID><NAME>lvm</NAME><TYPE>IMAGE</TYPE><STATE>0</STATE><DS_MAD>fs</DS_MAD><TM_MAD>fs_lvm_ssh</TM_MAD><TEMPLATE><COMPATIBLE_SYS_DS>0,104,105,106,107</COMPATIBLE_SYS_DS></TEMPLATE></DATASTORE>
<DATASTORE><ID>200</ID><NAME>bad-image</NAME><TYPE>IMAGE</TYPE><STATE>0</STATE><DS_MAD>fs</DS_MAD><TM_MAD>ceph</TM_MAD><TEMPLATE><DISK_TYPE>RBD</DISK_TYPE><COMPATIBLE_SYS_DS>106</COMPATIBLE_SYS_DS></TEMPLATE></DATASTORE>
<DATASTORE><ID>0</ID><NAME>zero</NAME><TYPE>1</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD><TEMPLATE><TYPE>SYSTEM</TYPE></TEMPLATE></DATASTORE>
<DATASTORE><ID>104</ID><NAME>conflicting</NAME><TYPE>FILE</TYPE><TM_MAD>ceph</TM_MAD><TEMPLATE><TYPE>SYSTEM</TYPE></TEMPLATE></DATASTORE>
<DATASTORE><ID>105</ID><NAME>legitimate-ceph</NAME><TYPE>SYSTEM</TYPE><TM_MAD>ceph</TM_MAD></DATASTORE>
<DATASTORE><ID>106</ID><NAME>healthy</NAME><TYPE>SYSTEM</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD></DATASTORE>
<DATASTORE><ID>107</ID><NAME>duplicate-a</NAME><TYPE>SYSTEM</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD></DATASTORE>
<DATASTORE><ID>107</ID><NAME>duplicate-b</NAME><TYPE>SYSTEM</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD></DATASTORE>
</DATASTORE_POOL>`
	provider.mu.Unlock()
	require.NoError(t, syncer.syncDatastores(ctx))
	var item inventoryv1alpha1.OpenNebulaDatastore
	require.NoError(t, client.Get(ctx, ctrlclient.ObjectKey{Name: datastoreObjectName(100)}, &item))
	require.Equal(t, []int{0, 106}, item.Status.OpenNebula.CompatibleSystemDatastores)
	require.True(t, apierrors.IsNotFound(client.Get(ctx, ctrlclient.ObjectKey{Name: datastoreObjectName(200)}, &item)))
}

func TestDatastoreSyncRefreshesStatusOnlyTopologyWithoutProvisioningAuthority(t *testing.T) {
	ctx := context.Background()
	legacy := &inventoryv1alpha1.OpenNebulaDatastore{
		ObjectMeta: metav1.ObjectMeta{Name: "legacy-datastore", Generation: 1},
		Spec: inventoryv1alpha1.OpenNebulaDatastoreSpec{
			Enabled: true, Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{Allowed: true},
		},
		Status: inventoryv1alpha1.OpenNebulaDatastoreStatus{
			OpenNebula: inventoryv1alpha1.OpenNebulaDatastoreOpenNebulaStatus{Name: "legacy-zero", CompatibleSystemDatastores: []int{99}},
		},
	}
	syncer, client, provider, _ := statusWriteFixture(t, legacy)
	authority := inventorycache.NewProviderForClient(client, inventorycache.AuthorityModeStrict)
	const image = `<DATASTORE><ID>0</ID><NAME>local</NAME><TYPE>IMAGE</TYPE><STATE>0</STATE><DS_MAD>fs</DS_MAD><TM_MAD>ssh</TM_MAD><TOTAL_MB>1000</TOTAL_MB><TEMPLATE><COMPATIBLE_SYS_DS>106</COMPATIBLE_SYS_DS></TEMPLATE></DATASTORE>`
	const system = `<DATASTORE><ID>106</ID><NAME>system</NAME><TYPE>SYSTEM</TYPE><STATE>0</STATE><TM_MAD>ssh</TM_MAD></DATASTORE>`
	_, err := syncer.kube.CoreV1().PersistentVolumes().Create(ctx, &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "scoped-pv", Annotations: map[string]string{annotationDatastoreID: "0"}},
		Spec:       corev1.PersistentVolumeSpec{ClaimRef: &corev1.ObjectReference{Namespace: "other", Name: "private-pvc", UID: "private-uid"}},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	for _, tc := range []struct {
		rows string
		want []int
	}{
		{rows: image + system, want: []int{106}},
		{rows: image + system + system},
		{rows: image},
		{rows: ""},
		{rows: image + system, want: []int{106}},
	} {
		provider.mu.Lock()
		provider.datastorePoolXML = "<DATASTORE_POOL>" + tc.rows + "</DATASTORE_POOL>"
		provider.mu.Unlock()
		require.NoError(t, syncer.syncDatastores(ctx))
		require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(legacy), legacy))
		require.Nil(t, legacy.Status.ID)
		require.Nil(t, legacy.Status.OpenNebula.ID)
		require.Empty(t, legacy.Status.Usage.BoundClaims)
		require.ElementsMatch(t, tc.want, legacy.Status.OpenNebula.CompatibleSystemDatastores)
		require.Nil(t, legacy.Spec.Discovery.OpenNebulaDatastoreID)
		require.Error(t, authority.AuthorizeDatastore(ctx, 0))
		require.True(t, apierrors.IsNotFound(client.Get(ctx, ctrlclient.ObjectKey{Name: "ds-0"}, &inventoryv1alpha1.OpenNebulaDatastore{})))
	}
}

func TestDatastoreSyncRetainsCustomAuthorityAndRejectsUnverifiedRows(t *testing.T) {
	ctx := context.Background()
	item := benchmarkAdmissionDatastore()
	item.Spec.Enabled, item.Spec.Discovery.Allowed = true, true
	syncer, client, provider, _ := statusWriteFixture(t, item, benchmarkFixtureClass("local", 111))
	local := func(id int, name, state string) string {
		return fmt.Sprintf(`<DATASTORE><ID>%d</ID><NAME>%s</NAME><TYPE>IMAGE</TYPE>%s<DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><FREE_MB>1000</FREE_MB><TOTAL_MB>2000</TOTAL_MB></DATASTORE>`, id, name, state)
	}
	const ready = "<STATE>0</STATE>"
	custom := local(111, "observed-local", ready)
	healthy := local(114, "healthy", ready)
	pool := func(rows string) {
		provider.mu.Lock()
		provider.datastorePoolXML = "<DATASTORE_POOL>" + rows + "</DATASTORE_POOL>"
		provider.mu.Unlock()
	}
	pool(custom + healthy)
	authority := inventorycache.NewProviderForClient(client, inventorycache.AuthorityModeStrict)
	for range 2 {
		require.NoError(t, syncer.syncDatastores(ctx))
		require.NoError(t, authority.AuthorizeDatastore(ctx, 111))
		var customRecord inventoryv1alpha1.OpenNebulaDatastore
		require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(item), &customRecord))
		require.Equal(t, ptr.To(111), customRecord.Status.OpenNebula.ID)
		require.Equal(t, "observed-local", customRecord.Status.OpenNebula.Name)
		require.True(t, apierrors.IsNotFound(client.Get(ctx, ctrlclient.ObjectKey{Name: "ds-111"}, &customRecord)))
	}

	for _, name := range []string{"direct", "auto"} {
		run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
			ObjectMeta: metav1.ObjectMeta{Name: name, Generation: 1, UID: types.UID(name + "-run")},
			Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(111), StorageClassName: "local"},
		}
		require.NoError(t, client.Create(ctx, run))
	}
	pool(local(111, "unverified-local", "<STATE>1</STATE>"+ready) +
		local(112, "duplicate-a", ready) + local(112, "duplicate-b", ready) + healthy)
	require.NoError(t, syncer.syncDatastores(ctx))
	require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(item), item))
	require.Equal(t, inventoryv1alpha1.DatastorePhaseUnavailable, item.Status.Phase)
	require.Equal(t, inventoryv1alpha1.DatastoreHealthLookupFailed, item.Status.Health)
	require.Equal(t, ptr.To(111), item.Status.OpenNebula.ID)
	require.Equal(t, "observed-local", item.Status.OpenNebula.Name)
	require.Empty(t, item.Status.OpenNebula.CompatibleSystemDatastores)
	require.Error(t, authority.AuthorizeDatastore(ctx, 111))
	require.NoError(t, authority.AuthorizeDatastore(ctx, 114))
	require.True(t, apierrors.IsNotFound(client.Get(ctx, ctrlclient.ObjectKey{Name: "ds-112"}, &inventoryv1alpha1.OpenNebulaDatastore{})))
	var runs inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunList
	var jobs batchv1.JobList
	var pvcs corev1.PersistentVolumeClaimList
	require.NoError(t, client.List(ctx, &runs))
	require.NoError(t, client.List(ctx, &jobs))
	require.NoError(t, client.List(ctx, &pvcs))
	require.Len(t, runs.Items, 2)
	for _, run := range runs.Items {
		require.Equal(t, inventoryv1alpha1.ValidationPhaseFailed, run.Status.Phase)
		require.Contains(t, run.Status.Message, "unverified")
	}
	require.Empty(t, jobs.Items)
	require.Empty(t, pvcs.Items)
}

func TestDatastoreSyncTreatsUnscopedProviderIDAsUnverified(t *testing.T) {
	for _, id := range []string{"", "<ID>malformed</ID>", "<ID>100<EXTRA/></ID>"} {
		t.Run(fmt.Sprintf("row-id=%q", id), func(t *testing.T) {
			ctx := context.Background()
			syncer, client, provider, _ := statusWriteFixture(t)
			require.NoError(t, syncer.syncDatastores(ctx))
			var original inventoryv1alpha1.OpenNebulaDatastore
			key := ctrlclient.ObjectKey{Name: datastoreObjectName(100)}
			require.NoError(t, client.Get(ctx, key, &original))
			require.Equal(t, ptr.To(100), original.Status.OpenNebula.ID)

			provider.mu.Lock()
			provider.datastorePoolXML = "<DATASTORE_POOL><DATASTORE>" + id + "<NAME>ceph</NAME></DATASTORE>" +
				"<DATASTORE><ID>111</ID><NAME>local</NAME><TYPE>IMAGE</TYPE><STATE>0</STATE><DS_MAD>fs</DS_MAD><TM_MAD>ssh</TM_MAD></DATASTORE></DATASTORE_POOL>"
			provider.mu.Unlock()
			require.NoError(t, syncer.syncDatastores(ctx))
			var current inventoryv1alpha1.OpenNebulaDatastore
			require.NoError(t, client.Get(ctx, key, &current))
			require.Equal(t, original.Status.OpenNebula.ID, current.Status.OpenNebula.ID)
			require.Equal(t, original.Status.OpenNebula.Name, current.Status.OpenNebula.Name)
			require.Equal(t, original.Status.OpenNebula.State, current.Status.OpenNebula.State)
			require.Equal(t, inventoryv1alpha1.DatastoreHealthLookupFailed, current.Status.Health)
			require.Equal(t, "DatastoreUnverified", conditionsByType(current.Status.Conditions)["Discovered"].Reason)
			require.Error(t, inventorycache.NewProviderForClient(client, inventorycache.AuthorityModeStrict).AuthorizeDatastore(ctx, 100))
			require.True(t, apierrors.IsNotFound(client.Get(ctx, ctrlclient.ObjectKey{Name: datastoreObjectName(111)}, &current)))
		})
	}
}

func TestDatastoreSyncClearsEligibilityWhenInventoryAuthorityIsLost(t *testing.T) {
	for _, conflict := range []string{"competing explicit", "competing status only", "contradictory status only", "previously infeasible", "repointed", "withdrawn"} {
		t.Run(conflict, func(t *testing.T) {
			ctx := context.Background()
			item := benchmarkAdmissionDatastore()
			item.Spec.Validation.Mode = inventoryv1alpha1.DatastoreValidationModeManual
			syncer, client, provider, writes := statusWriteFixture(t, item)
			syncer.validationTopologyDisabled = true
			provider.mu.Lock()
			provider.datastoreIDs = []int{111}
			provider.mu.Unlock()
			require.NoError(t, syncer.syncDatastores(ctx))
			key := ctrlclient.ObjectKeyFromObject(item)
			require.NoError(t, client.Get(ctx, key, item))
			require.True(t, item.Status.ValidationEligible)
			require.Equal(t, metav1.ConditionTrue, conditionsByType(item.Status.Conditions)["ProvisioningFeasible"].Status)
			if conflict == "previously infeasible" {
				meta.SetStatusCondition(&item.Status.Conditions, metav1.Condition{
					Type: "ProvisioningFeasible", Status: metav1.ConditionFalse, Reason: "ProviderPrerequisiteUnknown",
					Message: "fixture observation unavailable", LastTransitionTime: metav1.NewTime(time.Unix(1, 0)),
				})
				require.NoError(t, client.Status().Update(ctx, item))
			}

			if conflict == "repointed" || conflict == "withdrawn" {
				item.Spec.Discovery.OpenNebulaDatastoreID = nil
				if conflict == "repointed" {
					item.Spec.Discovery.OpenNebulaDatastoreID = ptr.To(112)
				}
				require.NoError(t, client.Update(ctx, item))
			} else {
				competitor := item.DeepCopy()
				competitor.ObjectMeta = metav1.ObjectMeta{Name: "competing-datastore", UID: "competitor", Generation: 1}
				if conflict == "competing status only" || conflict == "contradictory status only" {
					competitor.Spec.Discovery.OpenNebulaDatastoreID = nil
				}
				if conflict == "contradictory status only" {
					competitor.Status.OpenNebula.ID = ptr.To(112)
				}
				require.NoError(t, client.Create(ctx, competitor))
				competitor.Status.ValidationEligible = true
				require.NoError(t, client.Status().Update(ctx, competitor))
			}

			var snapshots inventoryv1alpha1.OpenNebulaDatastoreList
			require.NoError(t, client.List(ctx, &snapshots))
			require.NoError(t, syncer.syncDatastores(ctx))
			for _, prior := range snapshots.Items {
				current := &inventoryv1alpha1.OpenNebulaDatastore{}
				require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(&prior), current))
				require.False(t, current.Status.ValidationEligible)
				require.Equal(t, inventoryv1alpha1.DatastorePhaseUnavailable, current.Status.Phase)
				conditions := conditionsByType(current.Status.Conditions)
				for _, conditionType := range []string{"ProvisioningEnabled", "ProvisioningFeasible"} {
					condition := conditions[conditionType]
					require.Equal(t, metav1.ConditionFalse, condition.Status)
					require.Equal(t, "ProvisioningBlocked", condition.Reason)
					require.Contains(t, condition.Message, "authority")
					require.False(t, condition.LastTransitionTime.IsZero())
					if conflict == "previously infeasible" && prior.Name == item.Name && conditionType == "ProvisioningFeasible" {
						require.True(t, condition.LastTransitionTime.Equal(ptr.To(metav1.NewTime(time.Unix(1, 0)))))
					}
					meta.SetStatusCondition(&prior.Status.Conditions, condition)
				}
				prior.Status.Phase = inventoryv1alpha1.DatastorePhaseUnavailable
				prior.Status.ValidationEligible = false
				require.Equal(t, prior.Status, current.Status)
				require.Equal(t, prior.Spec, current.Spec)
				require.Equal(t, prior.UID, current.UID)
			}
			_, err := inventorycache.ReadValidationDatastore(ctx, client, 111, nil)
			require.ErrorIs(t, err, inventorycache.ErrAmbiguousDatastoreAuthority)
			*writes = 0
			require.NoError(t, syncer.syncDatastores(ctx))
			require.Zero(t, *writes)
			if conflict == "withdrawn" {
				require.NoError(t, client.Get(ctx, key, item))
				item.Spec.Discovery.OpenNebulaDatastoreID = ptr.To(111)
				require.NoError(t, client.Update(ctx, item))
				require.NoError(t, syncer.syncDatastores(ctx))
				require.NoError(t, client.Get(ctx, key, item))
				require.True(t, item.Status.ValidationEligible)
				require.Equal(t, inventoryv1alpha1.DatastorePhaseAvailable, item.Status.Phase)
				conditions := conditionsByType(item.Status.Conditions)
				require.Equal(t, metav1.ConditionTrue, conditions["ProvisioningEnabled"].Status)
				require.Equal(t, metav1.ConditionTrue, conditions["ProvisioningFeasible"].Status)
			}
		})
	}
}

func TestDatastoreSyncProjectsAndRetainsMissingValidationJobHold(t *testing.T) {
	ctx := context.Background()
	item := benchmarkAdmissionDatastore()
	item.Spec.Validation.Mode = inventoryv1alpha1.DatastoreValidationModeManual
	item.Spec.Validation.RunNonce = "fixture"
	item.Spec.Validation.JobTemplate.StorageClassName = "local"
	start := metav1.NewTime(time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC))
	item.Status.Validation = inventoryv1alpha1.OpenNebulaDatastoreValidationStatus{
		Phase:       inventoryv1alpha1.ValidationPhaseRunning,
		JobName:     inventoryv1alpha1.ValidationResourceName(validationJobPrefix, item.Name, "fixture"),
		LastRunTime: &start, LastRunNonce: "fixture", Message: "validation job created",
	}
	syncer, client, provider, writes := statusWriteFixture(t, item)
	provider.mu.Lock()
	provider.datastoreIDs = []int{111}
	provider.mu.Unlock()
	require.NoError(t, syncer.syncDatastores(ctx))
	key := ctrlclient.ObjectKeyFromObject(item)
	require.NoError(t, client.Get(ctx, key, item))
	require.Equal(t, "Running", item.Status.LastValidationPhase)
	require.Equal(t, "Validation job is running", conditionsByType(item.Status.Conditions)["ValidationHealthy"].Message)
	prior := item.Status.Validation

	syncer.validationEnabled = true
	checkHeld := func() {
		t.Helper()
		require.NoError(t, client.Get(ctx, key, item))
		require.Equal(t, "Held", item.Status.LastValidationPhase)
		require.Equal(t, "Held", item.Status.ValidationLastOutcome)
		require.Contains(t, item.Status.LastValidationSummary, "previously started Job is missing")
		condition := conditionsByType(item.Status.Conditions)["ValidationHealthy"]
		require.Equal(t, "ValidationHeld", condition.Reason)
		require.Equal(t, metav1.ConditionUnknown, condition.Status)
		require.Contains(t, condition.Message, "previously started Job is missing")
		history := item.Status.Validation
		history.Message = prior.Message
		require.Equal(t, prior, history)
	}
	require.NoError(t, syncer.syncDatastores(ctx))
	checkHeld()
	*writes = 0
	require.NoError(t, syncer.syncDatastores(ctx))
	checkHeld()
	require.Zero(t, *writes)

	provider.mu.Lock()
	provider.datastoreIDs = nil
	provider.mu.Unlock()
	require.NoError(t, syncer.syncDatastores(ctx))
	checkHeld()
	var jobs batchv1.JobList
	var claims corev1.PersistentVolumeClaimList
	require.NoError(t, client.List(ctx, &jobs))
	require.NoError(t, client.List(ctx, &claims))
	require.Empty(t, jobs.Items)
	require.Empty(t, claims.Items)
}

func TestDatastoreSyncPreservesRepointedAuthority(t *testing.T) {
	for _, from := range []int{0, 101} {
		for _, present := range []bool{false, true} {
			t.Run(fmt.Sprintf("from=%d/destination-present=%t", from, present), func(t *testing.T) {
				ctx := context.Background()
				to := 101 - from
				item := &inventoryv1alpha1.OpenNebulaDatastore{ObjectMeta: metav1.ObjectMeta{Name: "custom-maintenance"}}
				item.Spec.Discovery.OpenNebulaDatastoreID = ptr.To(from)
				item.Spec.Enabled, item.Spec.Discovery.Allowed, item.Spec.MaintenanceMode = true, true, true
				syncer, client, provider, _ := statusWriteFixture(t, item)
				provider.mu.Lock()
				provider.datastoreIDs = []int{from, to}
				provider.mu.Unlock()
				require.NoError(t, syncer.syncDatastores(ctx))
				key := ctrlclient.ObjectKeyFromObject(item)
				require.NoError(t, client.Get(ctx, key, item))
				require.Equal(t, ptr.To(from), item.Status.ID)
				require.Equal(t, ptr.To(from), item.Status.OpenNebula.ID)
				item.Spec.Discovery.OpenNebulaDatastoreID = ptr.To(to)
				require.NoError(t, client.Update(ctx, item))
				before := item.DeepCopy()
				if !present {
					provider.mu.Lock()
					provider.datastoreIDs = []int{from}
					provider.mu.Unlock()
				}
				require.NoError(t, syncer.syncDatastores(ctx))
				require.NoError(t, client.Get(ctx, key, item))
				require.Equal(t, inventoryv1alpha1.DatastorePhaseUnavailable, item.Status.Phase)
				before.Status.Phase = inventoryv1alpha1.DatastorePhaseUnavailable
				for _, conditionType := range []string{"ProvisioningEnabled", "ProvisioningFeasible"} {
					condition := conditionsByType(item.Status.Conditions)[conditionType]
					require.Equal(t, metav1.ConditionFalse, condition.Status)
					require.Equal(t, "ProvisioningBlocked", condition.Reason)
					meta.SetStatusCondition(&before.Status.Conditions, condition)
				}
				require.Equal(t, before.Status, item.Status)
				blockedVersion := item.ResourceVersion
				require.NoError(t, syncer.syncDatastores(ctx))
				require.NoError(t, client.Get(ctx, key, item))
				require.Equal(t, blockedVersion, item.ResourceVersion)

				authority := inventorycache.NewProviderForClient(client, inventorycache.AuthorityModeStrict)
				for _, id := range []int{from, to} {
					require.ErrorIs(t, authority.AuthorizeDatastore(ctx, id), inventorycache.ErrAmbiguousDatastoreAuthority)
				}
			})
		}
	}
}

func TestDatastoreSyncRejectsStatusWriteRacingRepoint(t *testing.T) {
	for _, present := range []bool{false, true} {
		t.Run(fmt.Sprintf("provider-present=%t", present), func(t *testing.T) {
			ctx := context.Background()
			item := &inventoryv1alpha1.OpenNebulaDatastore{ObjectMeta: metav1.ObjectMeta{Name: "custom-maintenance"}}
			item.Spec.Discovery.OpenNebulaDatastoreID = ptr.To(100)
			item.Spec.Enabled, item.Spec.Discovery.Allowed, item.Spec.MaintenanceMode = true, true, true
			syncer, client, provider, _ := statusWriteFixture(t, item)
			require.NoError(t, syncer.syncDatastores(ctx))
			key := ctrlclient.ObjectKeyFromObject(item)
			require.NoError(t, client.Get(ctx, key, item))
			before := item.DeepCopy()
			provider.mu.Lock()
			if present {
				provider.freeMB--
			} else {
				provider.datastoreIDs = nil
			}
			provider.mu.Unlock()
			repointed := false
			provider.beforeStatusPatch = func(ctx context.Context, c ctrlclient.Client, obj ctrlclient.Object) {
				if obj.GetName() != item.Name {
					return
				}
				live := &inventoryv1alpha1.OpenNebulaDatastore{}
				require.NoError(t, c.Get(ctx, key, live))
				live.Spec.Discovery.OpenNebulaDatastoreID = ptr.To(0)
				require.NoError(t, c.Update(ctx, live))
				repointed = true
			}
			require.True(t, apierrors.IsConflict(syncer.syncDatastores(ctx)))
			require.True(t, repointed)
			require.NoError(t, client.Get(ctx, key, item))
			require.Equal(t, ptr.To(0), item.Spec.Discovery.OpenNebulaDatastoreID)
			require.Equal(t, before.Status, item.Status)
		})
	}
}

func TestNodeSyncClearsVerifiedZeroWhenDatastoreAuthorityIsLost(t *testing.T) {
	const system = `<DATASTORE><ID>0</ID><NAME>system-zero</NAME><TYPE>SYSTEM</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD><STATE>0</STATE></DATASTORE>`
	for _, tc := range []struct {
		name, history, rows string
	}{
		{"missing history datastore", "", system},
		{"empty history datastore", "<DS_ID/>", system},
		{"malformed history datastore", "<DS_ID>0<EXTRA/></DS_ID>", system},
		{"missing system datastore", "<DS_ID>0</DS_ID>", ""},
		{"duplicate system datastore", "<DS_ID>0</DS_ID>", system + system},
		{"malformed system datastore state", "<DS_ID>0</DS_ID>", strings.Replace(system, "<STATE>0", "<STATE>9", 1)},
		{"wrong datastore category", "<DS_ID>0</DS_ID>", strings.Replace(system, "SYSTEM", "FILE", 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			syncer, client, provider, _ := statusWriteFixture(t)
			provider.mu.Lock()
			provider.vmHistory = "<HISTORY_RECORDS><HISTORY><SEQ>0</SEQ><DS_ID>0</DS_ID></HISTORY></HISTORY_RECORDS>"
			provider.datastorePoolXML = "<DATASTORE_POOL>" + system + "</DATASTORE_POOL>"
			provider.mu.Unlock()
			require.NoError(t, syncer.syncNodes(ctx))
			node, err := syncer.kube.CoreV1().Nodes().Get(ctx, "node-test", metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, "0", node.Labels[topologySystemDSLabel])
			require.Equal(t, "0", node.Annotations[nodeTopologyOwnerAnnotation])
			node.Labels["fixture-label"] = "preserved"
			_, err = syncer.kube.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})
			require.NoError(t, err)
			provider.mu.Lock()
			provider.vmHistory = "<HISTORY_RECORDS><HISTORY><SEQ>1</SEQ>" + tc.history + "</HISTORY></HISTORY_RECORDS>"
			provider.datastorePoolXML = "<DATASTORE_POOL>" + tc.rows + "</DATASTORE_POOL>"
			provider.mu.Unlock()
			require.NoError(t, syncer.syncNodes(ctx))
			node, err = syncer.kube.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
			require.NoError(t, err)
			require.NotContains(t, node.Labels, topologySystemDSLabel)
			require.NotContains(t, node.Annotations, nodeTopologyOwnerAnnotation)
			require.Equal(t, "preserved", node.Labels["fixture-label"])
			var current inventoryv1alpha1.OpenNebulaNode
			require.NoError(t, client.Get(ctx, types.NamespacedName{Name: node.Name}, &current))
			require.Nil(t, current.Status.OpenNebula.SystemDatastoreID)
			require.Empty(t, current.Status.Storage.TopologySystemDatastore)
		})
	}
}

func TestNodeSyncRejectsConflictingVMInfoBeforePublishingTopology(t *testing.T) {
	for name, prefix := range map[string]string{
		"ID": "<ID>12</ID>", "name": "<NAME>another-vm</NAME>",
		"state": "<STATE>8</STATE>", "LCM state": "<LCM_STATE>4</LCM_STATE>",
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			syncer, client, provider, _ := statusWriteFixture(t)
			provider.mu.Lock()
			provider.vmHistory = "<HISTORY_RECORDS><HISTORY><SEQ>0</SEQ><DS_ID>0</DS_ID></HISTORY></HISTORY_RECORDS>"
			provider.datastorePoolXML = "<DATASTORE_POOL><DATASTORE><ID>0</ID><NAME>system-zero</NAME><TYPE>SYSTEM</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>"
			provider.mu.Unlock()
			require.NoError(t, syncer.syncNodes(ctx))
			var current inventoryv1alpha1.OpenNebulaNode
			key := types.NamespacedName{Name: "node-test"}
			require.NoError(t, client.Get(ctx, key, &current))
			require.Equal(t, ptr.To(0), current.Status.OpenNebula.SystemDatastoreID)
			require.True(t, current.Status.Hotplug.Ready)

			provider.mu.Lock()
			provider.vmInfoPrefix = prefix
			provider.mu.Unlock()
			require.NoError(t, syncer.syncNodes(ctx))
			require.NoError(t, client.Get(ctx, key, &current))
			require.Equal(t, "VMNotReady", current.Status.DisplayState)
			require.Nil(t, current.Status.OpenNebula.SystemDatastoreID)
			require.False(t, current.Status.Hotplug.Ready)
			node, err := syncer.kube.CoreV1().Nodes().Get(ctx, key.Name, metav1.GetOptions{})
			require.NoError(t, err)
			require.NotContains(t, node.Labels, topologySystemDSLabel)
		})
	}
}

func TestNodeSyncReconcilesOnlyProvenRC4TopologyLabels(t *testing.T) {
	for _, manager := range []string{"opennebula-csi", "kubectl-label", ""} {
		t.Run(manager, func(t *testing.T) {
			ctx := context.Background()
			syncer, client, provider, _ := statusWriteFixture(t)
			node, err := syncer.kube.CoreV1().Nodes().Get(ctx, "node-test", metav1.GetOptions{})
			require.NoError(t, err)
			conflictKey := inventoryv1alpha1.NodeSystemDatastoreConflictLabel
			node.Labels = map[string]string{topologySystemDSLabel: "104", conflictKey: "false"}
			if manager != "" {
				var fields metav1.FieldsV1
				require.NoError(t, json.Unmarshal([]byte(`{"f:metadata":{"f:labels":{"f:topology.opennebula.sparkaiur.io/system-ds":{}}}}`), &fields))
				node.ManagedFields = []metav1.ManagedFieldsEntry{
					{Manager: manager, Operation: metav1.ManagedFieldsOperationUpdate, APIVersion: "v1", FieldsType: "FieldsV1", FieldsV1: &fields},
				}
			}
			_, err = syncer.kube.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})
			require.NoError(t, err)
			provider.mu.Lock()
			provider.vmHistory = "<HISTORY_RECORDS><HISTORY><SEQ>1</SEQ><DS_ID>0</DS_ID></HISTORY></HISTORY_RECORDS>"
			provider.datastorePoolXML = `<DATASTORE_POOL><DATASTORE><ID>0</ID><NAME>system-zero</NAME><TYPE>SYSTEM</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>`
			provider.mu.Unlock()
			require.NoError(t, syncer.syncNodes(ctx))
			node, err = syncer.kube.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
			require.NoError(t, err)
			var current inventoryv1alpha1.OpenNebulaNode
			require.NoError(t, client.Get(ctx, types.NamespacedName{Name: node.Name}, &current))
			require.Equal(t, ptr.To(0), current.Status.OpenNebula.SystemDatastoreID)
			if manager == "opennebula-csi" {
				require.Equal(t, "0", node.Labels[topologySystemDSLabel])
				require.Equal(t, "0", node.Annotations[nodeTopologyOwnerAnnotation])
				require.Equal(t, "0", current.Status.Storage.TopologySystemDatastore)
				require.NotContains(t, node.Labels, conflictKey)
				require.NotContains(t, current.Status.Kubernetes.Labels, conflictKey)
			} else {
				require.Equal(t, "104", node.Labels[topologySystemDSLabel])
				require.Equal(t, "true", node.Labels[conflictKey])
				require.Equal(t, "true", current.Status.Kubernetes.Labels[conflictKey])
				require.Empty(t, current.Status.Storage.TopologySystemDatastore)
				require.Equal(t, "ProviderTopologyConflict", conditionsByType(current.Status.Conditions)["TopologyResolved"].Reason)

				node.Labels[topologySystemDSLabel] = "0"
				node.Labels[conflictKey] = "false"
				_, err = syncer.kube.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})
				require.NoError(t, err)
				require.NoError(t, syncer.syncNodes(ctx))
				node, err = syncer.kube.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
				require.NoError(t, err)
				require.NotContains(t, node.Labels, conflictKey)
				require.Equal(t, "0", node.Labels[topologySystemDSLabel])
				require.NoError(t, client.Get(ctx, types.NamespacedName{Name: node.Name}, &current))
				require.NotContains(t, current.Status.Kubernetes.Labels, conflictKey)
				require.Equal(t, "0", current.Status.Storage.TopologySystemDatastore)
			}
		})
	}
}

func TestNodeSyncReportsTopologyAndConflictFromTheSameNodeRead(t *testing.T) {
	conflictKey := inventoryv1alpha1.NodeSystemDatastoreConflictLabel
	for _, tc := range []struct {
		name        string
		listed      *string
		current     *string
		status      metav1.ConditionStatus
		reason      string
		label       string
		resolved    string
		terminating bool
		owned       bool
	}{
		{"added conflict", nil, ptr.To("false"), metav1.ConditionFalse, "TopologyConflictRetained", "106", "", false, false},
		{"changed conflict value", ptr.To("true"), ptr.To(""), metav1.ConditionFalse, "TopologyConflictRetained", "106", "", false, false},
		{"removed conflict", ptr.To("true"), nil, metav1.ConditionTrue, "TopologyEvaluated", "106", "106", false, false},
		{"removed conflict with malformed label", ptr.To("true"), nil, metav1.ConditionFalse, "TopologyEvaluated", "0106", "", false, false},
		{"terminating with valid label", nil, nil, metav1.ConditionFalse, "NodeTerminating", "106", "", true, false},
		{"terminating with owned label", nil, nil, metav1.ConditionFalse, "NodeTerminating", "106", "", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			syncer, client, provider, _ := statusWriteFixture(t)
			nodes := syncer.kube.CoreV1().Nodes()
			node, err := nodes.Get(ctx, "node-test", metav1.GetOptions{})
			require.NoError(t, err)
			node.Annotations = map[string]string{nodeTopologyOwnerAnnotation: "104"}
			node.Labels = map[string]string{topologySystemDSLabel: "104"}
			if tc.listed != nil {
				node.Labels[conflictKey] = *tc.listed
			}
			listed, err := nodes.Update(ctx, node, metav1.UpdateOptions{})
			require.NoError(t, err)
			provider.beforeDatastoreRead = func() {
				provider.beforeDatastoreRead = nil
				current := listed.DeepCopy()
				current.Annotations = nil
				current.Labels = map[string]string{topologySystemDSLabel: tc.label}
				if tc.terminating {
					current.DeletionTimestamp = ptr.To(metav1.Now())
				}
				if tc.owned {
					current.Annotations = map[string]string{nodeTopologyOwnerAnnotation: tc.label}
				}
				if tc.current != nil {
					current.Labels[conflictKey] = *tc.current
				}
				_, err := nodes.Update(ctx, current, metav1.UpdateOptions{})
				require.NoError(t, err)
			}

			require.NoError(t, syncer.syncNodes(ctx))
			var observed inventoryv1alpha1.OpenNebulaNode
			require.NoError(t, client.Get(ctx, types.NamespacedName{Name: node.Name}, &observed))
			require.Nil(t, observed.Status.OpenNebula.SystemDatastoreID)
			require.Equal(t, tc.label, observed.Status.Kubernetes.Labels[topologySystemDSLabel])
			if tc.current == nil {
				require.NotContains(t, observed.Status.Kubernetes.Labels, conflictKey)
			} else {
				require.Contains(t, observed.Status.Kubernetes.Labels, conflictKey)
				require.Equal(t, *tc.current, observed.Status.Kubernetes.Labels[conflictKey])
			}
			require.Equal(t, tc.resolved, observed.Status.Storage.TopologySystemDatastore)
			condition := conditionsByType(observed.Status.Conditions)["TopologyResolved"]
			require.Equal(t, tc.status, condition.Status)
			require.Equal(t, tc.reason, condition.Reason)
			if tc.owned {
				live, err := nodes.Get(ctx, node.Name, metav1.GetOptions{})
				require.NoError(t, err)
				require.Equal(t, tc.label, live.Labels[topologySystemDSLabel])
				require.Equal(t, tc.label, live.Annotations[nodeTopologyOwnerAnnotation])
			}
		})
	}
}

func TestNodeSyncValidatesListedTopologyWhenVMLookupFails(t *testing.T) {
	for _, tc := range []struct {
		label, resolved, reason string
		status                  metav1.ConditionStatus
		terminating             bool
	}{
		{"0104", "", "TopologyEvaluated", metav1.ConditionFalse, false},
		{"0", "0", "TopologyEvaluated", metav1.ConditionTrue, false},
		{"104", "", "NodeTerminating", metav1.ConditionFalse, true},
	} {
		t.Run(tc.label, func(t *testing.T) {
			ctx := context.Background()
			syncer, client, provider, _ := statusWriteFixture(t)
			provider.vmInfoPrefix = "<ID>12</ID>"
			nodes := syncer.kube.CoreV1().Nodes()
			node, err := nodes.Get(ctx, "node-test", metav1.GetOptions{})
			require.NoError(t, err)
			node.Labels = map[string]string{topologySystemDSLabel: tc.label}
			if tc.terminating {
				node.DeletionTimestamp = ptr.To(metav1.Now())
			}
			_, err = nodes.Update(ctx, node, metav1.UpdateOptions{})
			require.NoError(t, err)

			require.NoError(t, syncer.syncNodes(ctx))
			var observed inventoryv1alpha1.OpenNebulaNode
			require.NoError(t, client.Get(ctx, types.NamespacedName{Name: node.Name}, &observed))
			require.Equal(t, "VMNotReady", observed.Status.DisplayState)
			require.Equal(t, tc.label, observed.Status.Kubernetes.Labels[topologySystemDSLabel])
			require.Equal(t, tc.resolved, observed.Status.Storage.TopologySystemDatastore)
			condition := conditionsByType(observed.Status.Conditions)["TopologyResolved"]
			require.Equal(t, tc.status, condition.Status)
			require.Equal(t, tc.reason, condition.Reason)
		})
	}
}

func TestNodeSyncPreservesConditionTransitionsAndSkipsUnchangedStatus(t *testing.T) {
	ctx := context.Background()
	gone := &inventoryv1alpha1.OpenNebulaNode{
		ObjectMeta: metav1.ObjectMeta{Name: "node-gone", Generation: 1},
		Spec:       inventoryv1alpha1.OpenNebulaNodeSpec{OpenNebulaVMName: "node-gone", Enabled: true},
	}
	syncer, client, provider, statusWrites := statusWriteFixture(t, gone)
	read := func(name string) *inventoryv1alpha1.OpenNebulaNode {
		current := &inventoryv1alpha1.OpenNebulaNode{}
		require.NoError(t, client.Get(ctx, types.NamespacedName{Name: name}, current))
		return current
	}

	require.NoError(t, syncer.syncNodes(ctx))
	require.Equal(t, 2, *statusWrites, "the first observation of each node is recorded")
	past := metav1.NewTime(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
	configMaps := syncer.kube.CoreV1().ConfigMaps(syncer.namespace)
	configMap, err := configMaps.Get(ctx, hotplugDiagnosticsConfigMapName, metav1.GetOptions{})
	require.NoError(t, err)
	var observation opennebula.HotplugObservation
	require.NoError(t, json.Unmarshal([]byte(configMap.Data["node-test"]), &observation))
	observation.FirstObservedAt = past.Time
	observation.LastObservedAt = past.Time
	observation.LastChangedAt = past.Time
	payload, err := json.Marshal(observation)
	require.NoError(t, err)
	configMap.Data["node-test"] = string(payload)
	_, err = configMaps.Update(ctx, configMap, metav1.UpdateOptions{})
	require.NoError(t, err)

	for _, name := range []string{"node-test", gone.Name} {
		current := read(name)
		require.NotEmpty(t, current.Status.Conditions)
		backdateConditions(current.Status.Conditions, past)
		if name == "node-test" {
			diagnosis := &current.Status.Hotplug.Diagnosis
			diagnosis.FirstObservedAt = &past
			diagnosis.LastObservedAt = &past
			diagnosis.LastChangedAt = &past
		}
		require.NoError(t, client.Status().Update(ctx, current))
	}
	recordedGone := read(gone.Name)
	require.Equal(t, inventoryv1alpha1.NodePhaseNotFound, recordedGone.Status.Phase)

	*statusWrites = 0
	require.NoError(t, syncer.syncNodes(ctx))
	// The backdated healthy observation is due for a heartbeat.
	require.Equal(t, 1, *statusWrites, "only the observed node is refreshed")
	require.Equal(t, recordedGone.ResourceVersion, read(gone.Name).ResourceVersion, "an unchanged missing node is not rewritten")
	ready := read("node-test")
	require.Equal(t, inventoryv1alpha1.NodePhaseReady, ready.Status.Phase)
	diagnosis := ready.Status.Hotplug.Diagnosis
	require.NotNil(t, diagnosis.LastObservedAt)
	require.True(t, diagnosis.LastObservedAt.After(past.Time), "hotplug observation time advances")
	require.True(t, diagnosis.FirstObservedAt.Equal(&past), "first observation time is preserved")
	require.True(t, diagnosis.LastChangedAt.Equal(&past), "last change time is preserved")

	refreshedConfigMap, err := configMaps.Get(ctx, hotplugDiagnosticsConfigMapName, metav1.GetOptions{})
	require.NoError(t, err)
	var persisted opennebula.HotplugObservation
	require.NoError(t, json.Unmarshal([]byte(refreshedConfigMap.Data["node-test"]), &persisted))
	require.True(t, persisted.LastObservedAt.After(past.Time), "persisted observation time advances")
	require.True(t, persisted.FirstObservedAt.Equal(past.Time), "persisted first observation time is preserved")
	require.True(t, persisted.LastChangedAt.Equal(past.Time), "persisted last change time is preserved")

	for _, condition := range ready.Status.Conditions {
		require.True(t, condition.LastTransitionTime.Equal(&past), "%s did not transition", condition.Type)
	}

	provider.mu.Lock()
	provider.vmLCMState = 17 // HOTPLUG
	provider.mu.Unlock()
	require.NoError(t, syncer.syncNodes(ctx))
	before, after := conditionsByType(ready.Status.Conditions), conditionsByType(read("node-test").Status.Conditions)
	require.Equal(t, metav1.ConditionTrue, before["VMReady"].Status)
	require.Equal(t, metav1.ConditionFalse, after["VMReady"].Status)
	for conditionType, condition := range after {
		if condition.Status != before[conditionType].Status {
			require.True(t, condition.LastTransitionTime.After(past.Time), "%s transitioned", conditionType)
			continue
		}
		require.True(t, condition.LastTransitionTime.Equal(&past), "%s did not transition", conditionType)
	}
}

func TestNodeSyncStatusPatchSurvivesConcurrentSpecUpdate(t *testing.T) {
	ctx := context.Background()
	syncer, client, provider, statusWrites := statusWriteFixture(t)
	require.NoError(t, syncer.syncNodes(ctx))

	provider.mu.Lock()
	provider.vmLCMState = 17 // force a status transition write on next syncNodes
	mutated := false
	provider.beforeStatusPatch = func(ctx context.Context, c ctrlclient.Client, obj ctrlclient.Object) {
		nodeObj, ok := obj.(*inventoryv1alpha1.OpenNebulaNode)
		if !ok || nodeObj.Name != "node-test" || mutated {
			return
		}
		mutated = true
		live := &inventoryv1alpha1.OpenNebulaNode{}
		require.NoError(t, c.Get(ctx, types.NamespacedName{Name: "node-test"}, live))
		if live.Annotations == nil {
			live.Annotations = map[string]string{}
		}
		live.Annotations["concurrent-edit"] = "preserved"
		require.NoError(t, c.Update(ctx, live))
	}
	provider.mu.Unlock()

	*statusWrites = 0
	require.NoError(t, syncer.syncNodes(ctx))
	require.True(t, mutated)
	require.Equal(t, 2, *statusWrites, "conflict followed by a guarded retry after an unrelated annotation edit")

	var current inventoryv1alpha1.OpenNebulaNode
	require.NoError(t, client.Get(ctx, types.NamespacedName{Name: "node-test"}, &current))
	require.Equal(t, "preserved", current.Annotations["concurrent-edit"])
	require.Equal(t, inventoryv1alpha1.NodePhaseDegraded, current.Status.Phase)
}

func TestNodeSyncBatchesVMPoolAndHotplugDiagnosticsAndIsolatesErrors(t *testing.T) {
	ctx := context.Background()
	var vmPoolCalls atomic.Int32
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var call struct {
			Method string `xml:"methodName"`
			Params []struct {
				Int *int `xml:"value>i4"`
				Alt *int `xml:"value>int"`
				I8  *int `xml:"value>i8"`
			} `xml:"params>param"`
		}
		require.NoError(t, xml.NewDecoder(r.Body).Decode(&call))
		ok, body, code := 1, "", 0
		switch call.Method {
		case "one.datastorepool.info":
			body = `<DATASTORE_POOL><DATASTORE><ID>0</ID><NAME>system-zero</NAME><TYPE>SYSTEM</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>`
		case "one.vmpool.info":
			vmPoolCalls.Add(1)
			body = `<VM_POOL><VM><ID>11</ID><NAME>node-a</NAME></VM><VM><ID>12</ID><NAME>node-b</NAME></VM><VM><ID>13</ID><NAME>node-c</NAME></VM></VM_POOL>`
		case "one.vmpool.infoextended":
			vmID := 0
			if len(call.Params) >= 3 {
				switch {
				case call.Params[2].Int != nil:
					vmID = *call.Params[2].Int
				case call.Params[2].Alt != nil:
					vmID = *call.Params[2].Alt
				case call.Params[2].I8 != nil:
					vmID = *call.Params[2].I8
				}
			}
			vmNames := map[int]string{11: "node-a", 12: "node-b", 13: "node-c"}
			name := vmNames[vmID]
			body = fmt.Sprintf(`<VM_POOL><VM><ID>%d</ID><NAME>%s</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE/><HISTORY_RECORDS><HISTORY><SEQ>0</SEQ><DS_ID>0</DS_ID><HID>1</HID><HOSTNAME>hv-1</HOSTNAME></HISTORY></HISTORY_RECORDS></VM></VM_POOL>`, vmID, name)
		default:
			ok, body, code = 0, "unexpected", 0x800
		}
		var escaped strings.Builder
		require.NoError(t, xml.EscapeText(&escaped, []byte(body)))
		_, err := fmt.Fprintf(w, `<methodResponse><params><param><value><array><data><value><boolean>%d</boolean></value><value><string>%s</string></value><value><int>%d</int></value></data></array></value></param></params></methodResponse>`, ok, escaped.String(), code)
		require.NoError(t, err)
	}))
	t.Cleanup(endpoint.Close)

	scheme := runtime.NewScheme()
	require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))

	failErr := errors.New("injected node-b status patch error")
	client := ctrlfake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&inventoryv1alpha1.OpenNebulaNode{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, c ctrlclient.Client, subResource string, obj ctrlclient.Object, patch ctrlclient.Patch, opts ...ctrlclient.SubResourcePatchOption) error {
				if obj.GetName() == "node-b" {
					return failErr
				}
				return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
			},
		}).Build()

	kube := fake.NewSimpleClientset(
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "uid-a", ResourceVersion: "1"}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-b", UID: "uid-b", ResourceVersion: "1"}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-c", UID: "uid-c", ResourceVersion: "1"}},
	)
	var cmWrites atomic.Int32
	kube.PrependReactor("create", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if createAction, ok := action.(k8stesting.CreateAction); ok {
			if cm, ok := createAction.GetObject().(*corev1.ConfigMap); ok && cm.Name == hotplugDiagnosticsConfigMapName {
				cmWrites.Add(1)
			}
		}
		return false, nil, nil
	})
	kube.PrependReactor("update", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if updateAction, ok := action.(k8stesting.UpdateAction); ok {
			if cm, ok := updateAction.GetObject().(*corev1.ConfigMap); ok && cm.Name == hotplugDiagnosticsConfigMapName {
				cmWrites.Add(1)
			}
		}
		return false, nil, nil
	})

	syncer := &Syncer{
		client:    client,
		apiReader: client,
		kube:      kube,
		namespace: "kube-system",
		ctrl:      goca.NewController(opennebula.NewClient(opennebula.OpenNebulaConfig{Endpoint: endpoint.URL, Credentials: "fixture:fixture"}).Client),
	}

	err := syncer.syncNodes(ctx)
	require.ErrorIs(t, err, failErr)
	require.EqualValues(t, 1, vmPoolCalls.Load(), "one.vmpool.info must be called once per syncNodes tick")
	require.EqualValues(t, 1, cmWrites.Load(), "hotplug-diagnostics ConfigMap must be written once per syncNodes tick")

	for _, name := range []string{"node-a", "node-c"} {
		var current inventoryv1alpha1.OpenNebulaNode
		require.NoError(t, client.Get(ctx, types.NamespacedName{Name: name}, &current))
		require.Equal(t, inventoryv1alpha1.NodePhaseReady, current.Status.Phase)
	}
	cm, cmErr := kube.CoreV1().ConfigMaps("kube-system").Get(ctx, hotplugDiagnosticsConfigMapName, metav1.GetOptions{})
	require.NoError(t, cmErr)
	require.Len(t, cm.Data, 3)
}

func TestDatastoreSyncIsolatesPerItemErrors(t *testing.T) {
	ctx := context.Background()
	ds100 := &inventoryv1alpha1.OpenNebulaDatastore{
		ObjectMeta: metav1.ObjectMeta{Name: datastoreObjectName(100), Generation: 1},
		Spec:       inventoryv1alpha1.OpenNebulaDatastoreSpec{Enabled: true, Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{OpenNebulaDatastoreID: ptr.To(100), ExpectedBackend: "ceph-rbd", Allowed: true}},
	}
	ds101 := &inventoryv1alpha1.OpenNebulaDatastore{
		ObjectMeta: metav1.ObjectMeta{Name: datastoreObjectName(101), Generation: 1},
		Spec:       inventoryv1alpha1.OpenNebulaDatastoreSpec{Enabled: true, Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{OpenNebulaDatastoreID: ptr.To(101), ExpectedBackend: "ceph-rbd", Allowed: true}},
	}
	syncer, _, provider, _ := statusWriteFixture(t, ds100, ds101)
	provider.mu.Lock()
	provider.datastoreIDs = []int{100, 101}
	provider.mu.Unlock()

	failErr := errors.New("injected ds-100 patch error")
	baseClient := syncer.client.(ctrlclient.WithWatch)
	wrapped := interceptor.NewClient(baseClient, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c ctrlclient.Client, subResource string, obj ctrlclient.Object, patch ctrlclient.Patch, opts ...ctrlclient.SubResourcePatchOption) error {
			if obj.GetName() == "ds-100" {
				return failErr
			}
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	})
	syncer.client = wrapped
	syncer.apiReader = wrapped

	err := syncer.syncDatastores(ctx)
	require.ErrorIs(t, err, failErr)

	var current101 inventoryv1alpha1.OpenNebulaDatastore
	require.NoError(t, baseClient.Get(ctx, types.NamespacedName{Name: "ds-101"}, &current101))
	require.Equal(t, inventoryv1alpha1.DatastoreHealthHealthy, current101.Status.Health)
	require.Equal(t, inventoryv1alpha1.DatastorePhaseAvailable, current101.Status.Phase)
}

func TestNodeSyncSelectsMaxSeqHistoryRecordForHostAndDatastore(t *testing.T) {
	ctx := context.Background()
	syncer, client, provider, _ := statusWriteFixture(t)
	provider.mu.Lock()
	provider.datastorePoolXML = `<DATASTORE_POOL><DATASTORE><ID>106</ID><NAME>sys-latest</NAME><TYPE>SYSTEM</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>`
	provider.vmHistory = `<HISTORY_RECORDS>` +
		`<HISTORY><SEQ>1</SEQ><DS_ID>104</DS_ID><HID>1</HID><HOSTNAME>host-old</HOSTNAME></HISTORY>` +
		`<HISTORY><SEQ>5</SEQ><DS_ID>106</DS_ID><HID>5</HID><HOSTNAME>host-latest</HOSTNAME></HISTORY>` +
		`<HISTORY><SEQ>2</SEQ><DS_ID>105</DS_ID><HID>2</HID><HOSTNAME>host-mid</HOSTNAME></HISTORY>` +
		`</HISTORY_RECORDS>`
	provider.mu.Unlock()

	require.NoError(t, syncer.syncNodes(ctx))
	var current inventoryv1alpha1.OpenNebulaNode
	require.NoError(t, client.Get(ctx, types.NamespacedName{Name: "node-test"}, &current))
	require.Equal(t, 5, current.Status.OpenNebula.HostID)
	require.Equal(t, "host-latest", current.Status.OpenNebula.HostName)
	require.Equal(t, ptr.To(106), current.Status.OpenNebula.SystemDatastoreID)
	require.Equal(t, "sys-latest", current.Status.OpenNebula.SystemDatastoreName)
}

func TestNodeSyncPopulatesVirtioSCSIStatusAndCondition(t *testing.T) {
	ctx := context.Background()
	syncer, client, provider, _ := statusWriteFixture(t)

	provider.mu.Lock()
	provider.vmTemplate = `<OS><MACHINE>q35</MACHINE><SD_DISK_BUS>scsi</SD_DISK_BUS></OS><FEATURES><VIRTIO_SCSI_QUEUES>auto</VIRTIO_SCSI_QUEUES></FEATURES>`
	provider.mu.Unlock()
	require.NoError(t, syncer.syncNodes(ctx))

	var current inventoryv1alpha1.OpenNebulaNode
	require.NoError(t, client.Get(ctx, types.NamespacedName{Name: "node-test"}, &current))
	require.Equal(t, "q35", current.Status.OpenNebula.Machine)
	require.Equal(t, "scsi", current.Status.OpenNebula.SDDiskBus)
	require.Equal(t, "auto", current.Status.OpenNebula.VirtioSCSIQueues)
	require.Equal(t, ptr.To(true), current.Status.OpenNebula.VirtioSCSIReady)
	conds := conditionsByType(current.Status.Conditions)
	require.Equal(t, metav1.ConditionTrue, conds["VirtioSCSIReady"].Status)
	require.Equal(t, "VirtioSCSIConfigured", conds["VirtioSCSIReady"].Reason)

	provider.mu.Lock()
	provider.vmTemplate = `<OS><MACHINE>q35</MACHINE></OS>`
	provider.mu.Unlock()
	require.NoError(t, syncer.syncNodes(ctx))
	require.NoError(t, client.Get(ctx, types.NamespacedName{Name: "node-test"}, &current))
	require.Equal(t, ptr.To(false), current.Status.OpenNebula.VirtioSCSIReady)
	conds = conditionsByType(current.Status.Conditions)
	require.Equal(t, metav1.ConditionFalse, conds["VirtioSCSIReady"].Status)
	require.Equal(t, "Q35SATAFallbackRisk", conds["VirtioSCSIReady"].Reason)

	provider.mu.Lock()
	provider.vmTemplate = `<OS><ARCH>x86_64</ARCH></OS><CONTEXT><TARGET>hda</TARGET></CONTEXT><RAW><TYPE>kvm</TYPE><DATA>&lt;devices&gt;&lt;controller type='scsi' model='virtio-scsi'/&gt;&lt;/devices&gt;</DATA></RAW>`
	provider.mu.Unlock()
	require.NoError(t, syncer.syncNodes(ctx))
	require.NoError(t, client.Get(ctx, types.NamespacedName{Name: "node-test"}, &current))
	require.Equal(t, ptr.To(false), current.Status.OpenNebula.VirtioSCSIReady)
	conds = conditionsByType(current.Status.Conditions)
	require.Equal(t, metav1.ConditionFalse, conds["VirtioSCSIReady"].Status)
	require.Equal(t, "Q35SATAFallbackRisk", conds["VirtioSCSIReady"].Reason)
	require.Contains(t, conds["VirtioSCSIReady"].Message, "cold-boots as q35")
}

func TestNodeSyncHotplugPressureCountsOnlyActiveOpenNebulaAttachments(t *testing.T) {
	ctx := context.Background()
	syncer, client, _, _ := statusWriteFixture(t)
	for _, tc := range []struct {
		name, attacher, driver        string
		attached, deleting, missingPV bool
	}{
		{"attached", validationCSIProvisioner, validationCSIProvisioner, true, false, false},
		{"pending", validationCSIProvisioner, validationCSIProvisioner, false, false, false},
		{"foreign", "other.csi", validationCSIProvisioner, true, false, false},
		{"wrong-pv", validationCSIProvisioner, "other.csi", true, false, false},
		{"deleting", validationCSIProvisioner, validationCSIProvisioner, true, true, false},
		{"missing", validationCSIProvisioner, validationCSIProvisioner, false, false, true},
	} {
		if !tc.missingPV {
			_, err := syncer.kube.CoreV1().PersistentVolumes().Create(ctx, &corev1.PersistentVolume{
				ObjectMeta: metav1.ObjectMeta{Name: tc.name},
				Spec: corev1.PersistentVolumeSpec{PersistentVolumeSource: corev1.PersistentVolumeSource{
					CSI: &corev1.CSIPersistentVolumeSource{Driver: tc.driver, VolumeHandle: "vol-" + tc.name},
				}},
			}, metav1.CreateOptions{})
			require.NoError(t, err)
		}
		va := &storagev1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Name: tc.name},
			Spec: storagev1.VolumeAttachmentSpec{NodeName: "node-test", Attacher: tc.attacher,
				Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: ptr.To(tc.name)}},
			Status: storagev1.VolumeAttachmentStatus{Attached: tc.attached},
		}
		if tc.deleting {
			va.DeletionTimestamp = ptr.To(metav1.Now())
		}
		_, err := syncer.kube.StorageV1().VolumeAttachments().Create(ctx, va, metav1.CreateOptions{})
		require.NoError(t, err)
	}
	require.NoError(t, syncer.syncNodes(ctx))
	var node inventoryv1alpha1.OpenNebulaNode
	require.NoError(t, client.Get(ctx, types.NamespacedName{Name: "node-test"}, &node))
	require.EqualValues(t, 2, node.Status.ActiveHotplugPressure)
	require.Equal(t, []string{"vol-attached"}, node.Status.Storage.AttachedVolumeIDs)
}

func TestNodeSyncPreservesHotplugEpisodeAcrossObservations(t *testing.T) {
	ctx := context.Background()
	syncer, client, provider, _ := statusWriteFixture(t)
	start := time.Date(2026, 4, 28, 12, 0, 0, 0, time.UTC)
	now := start.Add(-time.Hour)
	syncer.hotplugDiagnosisConfig.Now = func() time.Time { return now }
	require.NoError(t, syncer.syncNodes(ctx))
	provider.mu.Lock()
	provider.vmLCMState = 17 // HOTPLUG
	provider.mu.Unlock()
	for _, seconds := range []int64{0, 60, 300} {
		now = start.Add(time.Duration(seconds) * time.Second)
		require.NoError(t, syncer.syncNodes(ctx))
		observations, err := syncer.loadHotplugObservationMap(ctx)
		require.NoError(t, err)
		require.Equal(t, start, observations["node-test"].EpisodeStartedAt)
		require.Equal(t, start.Add(-time.Hour), observations["node-test"].FirstObservedAt)

		var node inventoryv1alpha1.OpenNebulaNode
		require.NoError(t, client.Get(ctx, types.NamespacedName{Name: "node-test"}, &node))
		require.EqualValues(t, seconds, node.Status.Hotplug.Diagnosis.AgeSeconds)
		want := "HotplugProgressing"
		if seconds == 300 {
			want = "HotplugStuck"
		}
		require.Equal(t, want, node.Status.DisplayState)
	}
}

func TestDatastoreSyncOrphanImages(t *testing.T) {
	var logs strings.Builder
	ctx := crlog.IntoContext(context.Background(), textlogger.NewLogger(textlogger.NewConfig(textlogger.Output(&logs))))
	syncer, _, provider, _ := statusWriteFixture(t)
	gauge, err := registerOrphanImageGauge()
	require.NoError(t, err)
	t.Cleanup(func() { metrics.Registry.Unregister(gauge) })
	syncer.orphanImages = gauge
	scrape := func() string {
		w := httptest.NewRecorder()
		promhttp.HandlerFor(metrics.Registry, promhttp.HandlerOpts{}).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		require.Equal(t, http.StatusOK, w.Code)
		return w.Body.String()
	}
	for _, pv := range []corev1.PersistentVolume{
		{ObjectMeta: metav1.ObjectMeta{Name: "pvc-name"}},
		{ObjectMeta: metav1.ObjectMeta{Name: "pv-a"}, Spec: corev1.PersistentVolumeSpec{PersistentVolumeSource: corev1.PersistentVolumeSource{
			CSI: &corev1.CSIPersistentVolumeSource{Driver: validationCSIProvisioner, VolumeHandle: "pvc-handle"},
		}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "pv-b"}, Spec: corev1.PersistentVolumeSpec{PersistentVolumeSource: corev1.PersistentVolumeSource{
			CSI: &corev1.CSIPersistentVolumeSource{Driver: validationCSIProvisioner, VolumeHandle: "other", VolumeAttributes: map[string]string{"imageID": "3"}},
		}}, Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased}},
	} {
		_, err := syncer.kube.CoreV1().PersistentVolumes().Create(ctx, &pv, metav1.CreateOptions{})
		require.NoError(t, err)
	}
	image := func(id int, name, owner string, running int) string {
		return fmt.Sprintf("<IMAGE><ID>%d</ID><NAME>%s</NAME><DATASTORE_ID>100</DATASTORE_ID><TEMPLATE><OWNER>%s</OWNER></TEMPLATE><RUNNING_VMS>%d</RUNNING_VMS></IMAGE>", id, name, owner, running)
	}
	provider.mu.Lock()
	provider.datastoreIDs = []int{100, 101}
	provider.imagePoolXML = "<IMAGE_POOL>" +
		image(1, "pvc-name", validationCSIProvisioner, 0) +
		image(2, "pvc-handle", validationCSIProvisioner, 0) +
		image(3, "pvc-attr", validationCSIProvisioner, 0) +
		image(4, "pvc-active", validationCSIProvisioner, 1) +
		image(5, "pvc-foreign", "other", 0) +
		image(6, "pvc-orphan", validationCSIProvisioner, 0) +
		image(7, "pvc-orphan-two", validationCSIProvisioner, 0) + "</IMAGE_POOL>"
	provider.mu.Unlock()
	require.NoError(t, syncer.syncDatastores(ctx))
	const ds100 = `opennebula_csi_inventory_orphan_images{datastore_id="100",datastore_name="ceph"}`
	const ds101 = `opennebula_csi_inventory_orphan_images{datastore_id="101",datastore_name="ceph"}`
	first := scrape()
	require.Contains(t, first, ds100+" 2\n")
	require.Contains(t, first, ds101+" 0\n")
	require.Contains(t, logs.String(), "orphanCount=2")
	require.Contains(t, logs.String(), "6/pvc-orphan")
	require.Contains(t, logs.String(), "7/pvc-orphan-two")

	// An invalid response must not make the previous orphans look resolved.
	provider.mu.Lock()
	provider.imagePoolXML = "<UNEXPECTED/>"
	provider.mu.Unlock()
	require.NoError(t, syncer.syncDatastores(ctx))
	require.Contains(t, scrape(), ds100+" 2\n")

	provider.mu.Lock()
	provider.datastoreIDs = []int{100}
	provider.imagePoolXML = "<IMAGE_POOL/>"
	provider.mu.Unlock()
	require.NoError(t, syncer.syncDatastores(ctx))
	last := scrape()
	require.Contains(t, last, ds100+" 0\n")
	require.NotContains(t, last, ds101)
}

func TestNodeSyncMissingNodeReferences(t *testing.T) {
	ctx := context.Background()
	missing := &inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: "gone"}}
	syncer, client, _, writes := statusWriteFixture(t, missing)
	syncer.kube = fake.NewSimpleClientset(
		&corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv-legacy", Annotations: map[string]string{"csi.opennebula.io/last-attached-node": "gone"}}},
		&corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv-attr"}, Spec: corev1.PersistentVolumeSpec{PersistentVolumeSource: corev1.PersistentVolumeSource{
			CSI: &corev1.CSIPersistentVolumeSource{VolumeAttributes: map[string]string{"nodeName": "gone"}},
		}}},
		&corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv-affinity"}, Spec: corev1.PersistentVolumeSpec{
			NodeAffinity: &corev1.VolumeNodeAffinity{Required: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
				MatchExpressions: []corev1.NodeSelectorRequirement{{Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpIn, Values: []string{"gone", "other"}}},
			}}}},
		}},
		&corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv-excluded"}, Spec: corev1.PersistentVolumeSpec{
			NodeAffinity: &corev1.VolumeNodeAffinity{Required: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
				MatchExpressions: []corev1.NodeSelectorRequirement{{Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpNotIn, Values: []string{"gone"}}},
			}}}},
		}},
		&storagev1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Name: "va-stale"}, Spec: storagev1.VolumeAttachmentSpec{
			NodeName: "gone", Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: ptr.To("pv-attached")},
		}},
	)
	read := func() metav1.Condition {
		require.NoError(t, syncer.syncNodes(ctx))
		var current inventoryv1alpha1.OpenNebulaNode
		require.NoError(t, client.Get(ctx, types.NamespacedName{Name: missing.Name}, &current))
		require.Equal(t, "NodeMissing", current.Status.DisplayState)
		return conditionsByType(current.Status.Conditions)["StaleNodeMissing"]
	}
	blocked := read()
	require.Equal(t, metav1.ConditionFalse, blocked.Status)
	require.Equal(t, "ReferencingPVsPresent", blocked.Reason)
	require.Contains(t, blocked.Message, "pv-affinity, pv-attached, pv-attr, pv-legacy")
	require.Contains(t, blocked.Message, "va-stale")
	require.NotContains(t, blocked.Message, "pv-excluded")
	require.Equal(t, blocked, read())
	require.Equal(t, 1, *writes)

	for _, name := range []string{"pv-affinity", "pv-legacy", "pv-attr"} {
		require.NoError(t, syncer.kube.CoreV1().PersistentVolumes().Delete(ctx, name, metav1.DeleteOptions{}))
	}
	require.Equal(t, "ReferencingPVsPresent", read().Reason, "a dangling attachment still blocks removal")
	require.NoError(t, syncer.kube.StorageV1().VolumeAttachments().Delete(ctx, "va-stale", metav1.DeleteOptions{}))
	clear := read()
	require.Equal(t, metav1.ConditionTrue, clear.Status)
	require.Equal(t, "NoReferencingPVs", clear.Reason)
}

func TestNodeSyncMissingNodeWithVM(t *testing.T) {
	ctx := context.Background()
	missing := &inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: "gone"}, Spec: inventoryv1alpha1.OpenNebulaNodeSpec{OpenNebulaVMName: "node-test"}}
	syncer, client, _, _ := statusWriteFixture(t, missing)
	require.NoError(t, syncer.syncNodes(ctx))
	require.NoError(t, client.Get(ctx, types.NamespacedName{Name: missing.Name}, missing))
	condition := conditionsByType(missing.Status.Conditions)["StaleNodeMissing"]
	require.Equal(t, metav1.ConditionFalse, condition.Status)
	require.Equal(t, "VMStillPresent", condition.Reason)
}

func TestMissingNodeConditionRequiresConfirmedVMAbsence(t *testing.T) {
	item := inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: "gone"}}
	for _, resolver := range []*vmPoolResolver{
		{loaded: true, err: errors.New("unavailable")},
		{loaded: true, incompleteNames: true},
		{loaded: true, byExactName: map[string][]int{"gone": {1, 2}}},
	} {
		condition := missingNodeCondition(context.Background(), resolver, item, nil, nil)
		require.Equal(t, metav1.ConditionUnknown, condition.Status)
		require.Equal(t, "VMLookupFailed", condition.Reason)
	}
}

func TestNodeSyncHealthyWriteBudget(t *testing.T) {
	s, _, provider, writes := statusWriteFixture(t)
	ctx := context.Background()
	now := time.Now().UTC()
	s.hotplugDiagnosisConfig.Now = func() time.Time { return now }
	kube := s.kube.(*fake.Clientset)
	updates := 0
	kube.PrependReactor("update", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		updates++
		if updates == 1 {
			return true, nil, apierrors.NewConflict(corev1.Resource("configmaps"), hotplugDiagnosticsConfigMapName, errors.New("stale"))
		}
		return false, nil, nil
	})
	require.NoError(t, s.syncNodes(ctx))
	for poll := range 9 {
		provider.mu.Lock()
		provider.vmInfoPrefix = fmt.Sprintf("<LAST_POLL>%d</LAST_POLL>", poll+1)
		provider.mu.Unlock()
		now = now.Add(30 * time.Second)
		require.NoError(t, s.syncNodes(ctx))
	}
	require.Equal(t, 1, *writes)
	require.Zero(t, updates)
	now = now.Add(30 * time.Second)
	require.NoError(t, s.syncNodes(ctx))
	require.Equal(t, 2, *writes)
	require.Equal(t, 2, updates)
	provider.mu.Lock()
	provider.vmLCMState = 17
	provider.mu.Unlock()
	for range 2 {
		now = now.Add(30 * time.Second)
		require.NoError(t, s.syncNodes(ctx))
	}
	require.Equal(t, 4, *writes)
	require.Equal(t, 4, updates)
}

func TestNodeSyncTransientProviderOutage(t *testing.T) {
	for _, method := range []string{"one.datastorepool.info", "one.vmpool.info", "one.vmpool.infoextended"} {
		t.Run(method, func(t *testing.T) {
			s, _, p, _ := statusWriteFixture(t)
			ctx := context.Background()
			p.validationTopology = true
			p.vmHistory = "<HISTORY_RECORDS><HISTORY><SEQ>0</SEQ><DS_ID>104</DS_ID></HISTORY></HISTORY_RECORDS>"
			require.NoError(t, s.syncNodes(ctx))
			p.mu.Lock()
			p.failMethod, p.failures = method, 10
			p.mu.Unlock()
			err := s.syncNodes(ctx)
			node, getErr := s.kube.CoreV1().Nodes().Get(ctx, "node-test", metav1.GetOptions{})
			require.NoError(t, getErr)
			require.Equal(t, "104", node.Labels[topologySystemDSLabel])
			require.Equal(t, "104", node.Annotations[nodeTopologyOwnerAnnotation])
			require.Error(t, err)
			p.mu.Lock()
			remaining := p.failures
			p.failures = 1
			p.mu.Unlock()
			require.Equal(t, 7, remaining, "three bounded attempts")
			require.NoError(t, s.syncNodes(ctx))
		})
	}
}

func TestNodeSyncTopologyPatchFailure(t *testing.T) {
	s, _, p, _ := statusWriteFixture(t)
	p.validationTopology = true
	p.vmHistory = "<HISTORY_RECORDS><HISTORY><SEQ>0</SEQ><DS_ID>104</DS_ID></HISTORY></HISTORY_RECORDS>"
	failure := errors.New("patch failed")
	s.kube.(*fake.Clientset).PrependReactor("patch", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, failure
	})
	require.ErrorIs(t, s.syncNodes(context.Background()), failure)
}

func TestNodeSyncPrunesOnlyVerifiedRetiredDiagnostics(t *testing.T) {
	ctx := context.Background()
	gone := &inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: "gone"}}
	present := &inventoryv1alpha1.OpenNebulaNode{ObjectMeta: metav1.ObjectMeta{Name: "present"}, Spec: inventoryv1alpha1.OpenNebulaNodeSpec{OpenNebulaVMName: "node-test"}}
	s, _, p, _ := statusWriteFixture(t, gone, present)
	s.kube = fake.NewSimpleClientset(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: hotplugDiagnosticsConfigMapName, Namespace: s.namespace},
		Data:       map[string]string{"gone": `{"node":"gone"}`, "present": `{"node":"present"}`, "unknown": `{"node":"unknown"}`},
	})
	p.failMethod, p.failures = "one.vmpool.info", 3
	require.Error(t, s.syncNodes(ctx))
	observed, err := s.loadHotplugObservationMap(ctx)
	require.NoError(t, err)
	require.Len(t, observed, 3)
	require.NoError(t, s.syncNodes(ctx))
	observed, err = s.loadHotplugObservationMap(ctx)
	require.NoError(t, err)
	require.NotContains(t, observed, "gone")
	require.Contains(t, observed, "present")
	require.Contains(t, observed, "unknown")
}

func TestInventoryReadReservesTickForLaterNodes(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	calls := 0
	_, err := inventoryRead(ctx, func(call context.Context) (int, error) {
		calls++
		<-call.Done()
		return 0, call.Err()
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 1, calls)
	_, err = inventoryRead(ctx, func(call context.Context) (int, error) { return 1, call.Err() })
	require.NoError(t, err)
}

func TestNodeSyncRechecksPendingDiagnosticsAfterStatusWrites(t *testing.T) {
	s, c, p, _ := statusWriteFixture(t)
	ctx := t.Context()
	p.beforeStatusPatch = func(ctx context.Context, _ ctrlclient.Client, _ ctrlclient.Object) {
		nodes := s.kube.CoreV1().Nodes()
		require.NoError(t, nodes.Delete(ctx, "node-test", metav1.DeleteOptions{}))
		_, err := nodes.Create(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-test", UID: "replacement", ResourceVersion: "2"}}, metav1.CreateOptions{})
		require.NoError(t, err)
	}
	require.ErrorIs(t, s.syncNodes(ctx), errInventoryChanged)
	obs, err := s.loadHotplugObservationMap(ctx)
	require.NoError(t, err)
	require.Empty(t, obs)
	p.mu.Lock()
	p.beforeStatusPatch = nil
	p.mu.Unlock()
	require.NoError(t, s.syncNodes(ctx))
	var current inventoryv1alpha1.OpenNebulaNode
	require.NoError(t, c.Get(ctx, types.NamespacedName{Name: "node-test"}, &current))
	require.Equal(t, "replacement", current.Status.Kubernetes.UID)
}

func TestNodeStatusConflictCannotReplayAcrossRemap(t *testing.T) {
	s, c, p, writes := statusWriteFixture(t)
	ctx := t.Context()
	key := types.NamespacedName{Name: "node-test"}
	p.beforeStatusPatch = func(ctx context.Context, client ctrlclient.Client, _ ctrlclient.Object) {
		var current inventoryv1alpha1.OpenNebulaNode
		require.NoError(t, client.Get(ctx, key, &current))
		current.Spec.OpenNebulaVMName = "different"
		require.NoError(t, client.Update(ctx, &current))
	}
	require.ErrorIs(t, s.syncNodes(ctx), errInventoryChanged)
	require.Equal(t, 1, *writes)
	var current inventoryv1alpha1.OpenNebulaNode
	require.NoError(t, c.Get(ctx, key, &current))
	require.Equal(t, "different", current.Spec.OpenNebulaVMName)
	require.Empty(t, current.Status.Phase)
	obs, err := s.loadHotplugObservationMap(ctx)
	require.NoError(t, err)
	require.Empty(t, obs)
}
