package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"k8s.io/utils/ptr"
	"sync/atomic"
	"testing"

	inventory "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
	client "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

type delayedAuthorityClient struct {
	client.Client
	calls                  atomic.Int32
	oldStarted, releaseOld chan struct{}
}

func (c *delayedAuthorityClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	n := c.calls.Add(1)
	out := list.(*inventory.OpenNebulaDatastoreList)
	if n == 1 {
		close(c.oldStarted)
		<-c.releaseOld
	}
	item := inventory.OpenNebulaDatastore{}
	item.Spec.Discovery.OpenNebulaDatastoreID = ptr.To(100)
	item.Spec.Discovery.Allowed = true
	item.Spec.Enabled = n == 1
	out.Items = []inventory.OpenNebulaDatastore{item}
	return nil
}
func TestFreshAuthorityCannotBeOverwrittenByDelayedOldObservation(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, inventory.AddToScheme(scheme))
	c := &delayedAuthorityClient{Client: fake.NewClientBuilder().WithScheme(scheme).Build(), oldStarted: make(chan struct{}), releaseOld: make(chan struct{})}
	p := &Provider{client: c, enabled: true, authorityMode: AuthorityModeStrict}
	done := make(chan error, 1)
	go func() { done <- p.refresh(context.Background()) }()
	<-c.oldStarted
	require.Error(t, p.AuthorizeDatastore(context.Background(), 100))
	close(c.releaseOld)
	require.NoError(t, <-done)
	// Even after an older enabled response wins the observation cache, mutation re-reads authority.
	require.Error(t, p.AuthorizeDatastore(context.Background(), 100))
}
func TestFreshAuthorityRejectsMaintenanceAndMissing(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, inventory.AddToScheme(scheme))
	item := &inventory.OpenNebulaDatastore{}
	item.Name = "ds"
	item.Spec.Enabled = true
	item.Spec.MaintenanceMode = true
	item.Spec.Discovery.Allowed = true
	item.Spec.Discovery.OpenNebulaDatastoreID = ptr.To(100)
	p := &Provider{client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(item).Build(), enabled: true, authorityMode: AuthorityModeStrict}
	require.Error(t, p.AuthorizeDatastore(context.Background(), 100))
	require.Error(t, p.AuthorizeDatastore(context.Background(), 101))
}

func TestFreshAuthorityChecksClonePairInOneObservation(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, inventory.AddToScheme(scheme))
	var reads int
	c := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		List: func(_ context.Context, _ client.WithWatch, list client.ObjectList, _ ...client.ListOption) error {
			reads++
			list.(*inventory.OpenNebulaDatastoreList).Items = []inventory.OpenNebulaDatastore{
				*authorityRecord("destination", 101, reads == 2),
				*authorityRecord("source", 100, reads == 1),
			}
			return nil
		},
	}).Build()
	p := NewProviderForClient(c, AuthorityModeStrict)
	ctx := context.Background()
	require.ErrorContains(t, p.AuthorizeDatastores(ctx, 101, 100), "rejected datastore 100")
	require.Equal(t, 1, reads)
	require.ErrorContains(t, p.AuthorizeDatastores(ctx, 101, 100), "rejected datastore 101")
	require.Equal(t, 2, reads)
	require.NoError(t, p.AuthorizeDatastores(ctx, 101, 100))
	require.Equal(t, 3, reads)
}

func TestTerminatingDatastoreRetiresLiveAndCachedEligibility(t *testing.T) {
	ctx := context.Background()
	terminating := authorityRecord("ds-100", 100, false)
	terminating.Finalizers = []string{"fixture.test/hold"}
	p := authorityProvider(t, AuthorityModePermissive, terminating, authorityRecord("ds-101", 101, false))
	require.NoError(t, p.refresh(ctx))
	require.NoError(t, p.AuthorizeDatastore(ctx, 100))
	_, err := p.FilterIdentifiers([]string{"100"})
	require.NoError(t, err)

	require.NoError(t, p.client.Delete(ctx, terminating))
	require.NoError(t, p.client.Get(ctx, client.ObjectKeyFromObject(terminating), terminating))
	require.False(t, terminating.DeletionTimestamp.IsZero())
	require.Error(t, p.AuthorizeDatastore(ctx, 100))
	require.NoError(t, p.refresh(ctx))
	_, err = p.FilterIdentifiers([]string{"100"})
	require.Error(t, err)
	eligible, err := p.FilterIdentifiers([]string{"101"})
	require.NoError(t, err)
	require.Equal(t, []string{"101"}, eligible)
	require.NoError(t, p.AuthorizeDatastore(ctx, 101))
}

func authorityRecord(name string, id int, maintenance bool) *inventory.OpenNebulaDatastore {
	item := &inventory.OpenNebulaDatastore{}
	item.Name = name
	item.Spec.Enabled = true
	item.Spec.MaintenanceMode = maintenance
	item.Spec.Discovery.Allowed = true
	item.Spec.Discovery.OpenNebulaDatastoreID = ptr.To(id)
	return item
}

func authorityProvider(t *testing.T, mode string, records ...*inventory.OpenNebulaDatastore) *Provider {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, inventory.AddToScheme(scheme))
	builder := fake.NewClientBuilder().WithScheme(scheme)
	for _, record := range records {
		builder = builder.WithObjects(record)
	}
	return NewProviderForClient(builder.Build(), mode)
}

func TestDuplicateRecordCannotOverrideMaintenanceHold(t *testing.T) {
	for _, duplicate := range []string{"aaa-legacy", "zzz-legacy"} {
		t.Run(duplicate, func(t *testing.T) {
			p := authorityProvider(t, AuthorityModeStrict, authorityRecord("ds-100", 100, true), authorityRecord(duplicate, 100, false))
			err := p.AuthorizeDatastore(context.Background(), 100)
			require.ErrorIs(t, err, ErrAmbiguousDatastoreAuthority)

			// The cached eligibility filter must agree with fresh authority.
			require.NoError(t, p.refresh(context.Background()))
			_, err = p.FilterIdentifiers([]string{"100"})
			require.Error(t, err)
		})
	}
}

func TestStaleAssociationIsAmbiguous(t *testing.T) {
	stale := authorityRecord("ds-100", 101, false)
	stale.Status.ID = ptr.To(100)
	p := authorityProvider(t, AuthorityModeStrict, stale, authorityRecord("ds-101-new", 101, false))
	require.ErrorIs(t, p.AuthorizeDatastore(context.Background(), 100), ErrAmbiguousDatastoreAuthority)
	require.ErrorIs(t, p.AuthorizeDatastore(context.Background(), 101), ErrAmbiguousDatastoreAuthority)
	require.NoError(t, p.refresh(context.Background()))
	_, err := p.FilterIdentifiers([]string{"100"})
	require.Error(t, err)
	_, err = p.FilterIdentifiers([]string{"101"})
	require.Error(t, err)
}

func TestHealthyCanonicalAndMissingRecordSemantics(t *testing.T) {
	healthy := authorityRecord("ds-100", 100, false)
	healthy.Status.ID = ptr.To(100)
	healthy.Status.Phase = inventory.DatastorePhaseEnabled
	inactive := authorityRecord("ds-102", 102, false)
	inactive.Status.ID = ptr.To(102)
	inactive.Status.Phase = inventory.DatastorePhaseUnavailable
	records := []*inventory.OpenNebulaDatastore{healthy, inactive}

	strict := authorityProvider(t, AuthorityModeStrict, records...)
	require.NoError(t, strict.AuthorizeDatastore(context.Background(), 100))
	require.Error(t, strict.AuthorizeDatastore(context.Background(), 101))
	require.Error(t, strict.AuthorizeDatastore(context.Background(), 102))
	require.NoError(t, strict.refresh(context.Background()))
	filtered, err := strict.FilterIdentifiers([]string{"100", "default"})
	require.NoError(t, err)
	require.Equal(t, []string{"100", "default"}, filtered)

	permissive := authorityProvider(t, AuthorityModePermissive, records...)
	require.NoError(t, permissive.AuthorizeDatastore(context.Background(), 101))
	require.Error(t, permissive.AuthorizeDatastore(context.Background(), 102))
}

func TestResolveDatastoreRecordUsesSingleAuthoritativeRecord(t *testing.T) {
	healthy := authorityRecord("ds-100", 100, false)
	healthy.Status.ID = ptr.To(100)
	other := authorityRecord("ds-0", 0, false)
	items := []inventory.OpenNebulaDatastore{*other, *healthy}
	record, found, err := ResolveDatastoreRecord(items, 100)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "ds-100", record.Name)
	record, found, err = ResolveDatastoreRecord(items, 0)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "ds-0", record.Name)
	_, found, err = ResolveDatastoreRecord(items, 7)
	require.NoError(t, err)
	require.False(t, found)
}

func TestLegacyStatusOnlyRecordHoldsButNeverGrants(t *testing.T) {
	legacy := func(name string, statusID int, maintenance bool) *inventory.OpenNebulaDatastore {
		item := &inventory.OpenNebulaDatastore{}
		require.NoError(t, json.Unmarshal([]byte(fmt.Sprintf(
			`{"metadata":{"name":%q},"spec":{"enabled":true,"maintenanceMode":%t,"discovery":{"allowed":true}},"status":{"id":%d,"phase":"Enabled"}}`,
			name, maintenance, statusID)), item))
		require.Nil(t, item.Spec.Discovery.OpenNebulaDatastoreID)
		return item
	}
	healthy, held := legacy("legacy-1", 1, false), legacy("legacy-2", 2, true)

	record, found, err := ResolveDatastoreRecord([]inventory.OpenNebulaDatastore{*healthy, *held}, 1)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "legacy-1", record.Name)

	strict := authorityProvider(t, AuthorityModeStrict, healthy, held)
	require.Error(t, strict.AuthorizeDatastore(context.Background(), 1), "status-only record must not grant in strict mode")
	require.Error(t, strict.AuthorizeDatastore(context.Background(), 2))
	require.NoError(t, strict.refresh(context.Background()))
	_, err = strict.FilterIdentifiers([]string{"1"})
	require.Error(t, err)

	permissive := authorityProvider(t, AuthorityModePermissive, healthy, held)
	require.NoError(t, permissive.AuthorizeDatastore(context.Background(), 1))
	require.Error(t, permissive.AuthorizeDatastore(context.Background(), 2), "status-only maintenance hold must be honoured")
	require.NoError(t, permissive.refresh(context.Background()))
	_, err = permissive.FilterIdentifiers([]string{"1"})
	require.NoError(t, err)
	_, err = permissive.FilterIdentifiers([]string{"2"})
	require.Error(t, err)
}

func TestRepointedCanonicalRecordKeepsHold(t *testing.T) {
	// ds-100 was held, then its discovery spec was re-pointed to 101 and the
	// controller reconciled status to 101. The canonical name still claims 100.
	repointed := authorityRecord("ds-100", 101, true)
	repointed.Status.ID = ptr.To(101)
	for _, mode := range []string{AuthorityModeStrict, AuthorityModePermissive} {
		t.Run(mode, func(t *testing.T) {
			p := authorityProvider(t, mode, repointed)
			for _, id := range []int{100, 101} {
				err := p.AuthorizeDatastore(context.Background(), id)
				require.ErrorIs(t, err, ErrAmbiguousDatastoreAuthority)
				require.NotContains(t, err.Error(), "ds-100", "workload-facing errors omit inventory object names")
			}
			require.NoError(t, p.refresh(context.Background()))
			_, err := p.FilterIdentifiers([]string{"100"})
			require.Error(t, err)
		})
	}
}

func TestNestedProviderIdentityConflictIsAmbiguous(t *testing.T) {
	// A held record whose topology projection observed provider datastore 100
	// while its discovery and status name 201.
	held := authorityRecord("ds-201", 201, true)
	held.Status.ID = ptr.To(201)
	held.Status.OpenNebula.ID = ptr.To(100)
	p := authorityProvider(t, AuthorityModeStrict, held, authorityRecord("ds-100", 100, false))
	require.ErrorIs(t, p.AuthorizeDatastore(context.Background(), 100), ErrAmbiguousDatastoreAuthority)
	require.ErrorIs(t, p.AuthorizeDatastore(context.Background(), 201), ErrAmbiguousDatastoreAuthority)
}

func TestNoncanonicalDatastoreZeroPreservesAuthority(t *testing.T) {
	for _, tc := range []struct {
		name, status string
		spec         int
		conflict     bool
	}{
		{"legacy zero repointed to positive", `{"phase":"Enabled","opennebula":{"name":"system","state":"READY"}}`, 101, true},
		{"serialized status zero repointed to positive", `{"id":0,"phase":"Enabled"}`, 101, true},
		{"serialized provider zero repointed to positive", `{"opennebula":{"id":0}}`, 101, true},
		{"positive repointed to explicit zero", `{"id":101,"opennebula":{"id":101}}`, 0, true},
		{"observed zero", `{"phase":"Enabled","opennebula":{"name":"system","state":"READY"}}`, 0, false},
		{"unobserved positive", `{}`, 101, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var item inventory.OpenNebulaDatastore
			require.NoError(t, json.Unmarshal([]byte(fmt.Sprintf(
				`{"metadata":{"name":"custom"},"spec":{"enabled":true,"discovery":{"allowed":true,"opennebulaDatastoreID":%d}},"status":%s}`,
				tc.spec, tc.status)), &item))
			provider := authorityProvider(t, AuthorityModeStrict, &item)
			ctx := context.Background()
			require.NoError(t, provider.refresh(ctx))
			if tc.conflict {
				for _, id := range []int{0, 101} {
					require.ErrorIs(t, provider.AuthorizeDatastore(ctx, id), ErrAmbiguousDatastoreAuthority)
					_, err := provider.FilterIdentifiers([]string{fmt.Sprint(id)})
					require.Error(t, err)
				}
				return
			}
			require.NoError(t, provider.AuthorizeDatastore(ctx, tc.spec))
			_, found, err := ResolveDatastoreRecord([]inventory.OpenNebulaDatastore{item}, 101-tc.spec)
			require.NoError(t, err)
			require.False(t, found)
		})
	}
}
