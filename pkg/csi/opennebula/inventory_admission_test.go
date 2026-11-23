package opennebula

import (
	"context"
	"fmt"
	"testing"

	inventory "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	inventorycache "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/cache"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

const admissionLocalDatastoreXML = `<DATASTORE><ID>%d</ID><NAME>%s</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE><FREE_MB>10000</FREE_MB><TOTAL_MB>20000</TOTAL_MB></DATASTORE>`

func inventoryRecord(name string, id int, enabled, maintenance bool) *inventory.OpenNebulaDatastore {
	item := &inventory.OpenNebulaDatastore{}
	item.Name = name
	item.Spec.Enabled = enabled
	item.Spec.MaintenanceMode = maintenance
	item.Spec.Discovery.Allowed = true
	item.Spec.Discovery.OpenNebulaDatastoreID = id
	return item
}

func inventoryAuthority(t *testing.T, mode string, records ...*inventory.OpenNebulaDatastore) func(context.Context, int) error {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, inventory.AddToScheme(scheme))
	builder := fake.NewClientBuilder().WithScheme(scheme)
	for _, record := range records {
		builder = builder.WithObjects(record)
	}
	return inventorycache.NewProviderForClient(builder.Build(), mode).AuthorizeDatastore
}

// createThroughAdmission drives the caller-visible CreateVolume path against a
// GoCA fixture and reports how many provider mutations were issued.
func createThroughAdmission(t *testing.T, pool string, selection DatastoreSelectionConfig) (int, error) {
	t.Helper()
	mutations := 0
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		switch method {
		case "one.datastorepool.info":
			return true, "<DATASTORE_POOL>" + pool + "</DATASTORE_POOL>", 0
		case "one.image.allocate":
			mutations++
			return true, "42", 0
		case "one.image.info":
			return true, `<IMAGE><ID>42</ID><NAME>new-volume</NAME><STATE>1</STATE><SIZE>128</SIZE><DATASTORE_ID>100</DATASTORE_ID><TEMPLATE></TEMPLATE></IMAGE>`, 0
		default:
			return false, "unexpected " + method, 0
		}
	})
	_, err := p.CreateVolume(context.Background(), "new-volume", 128*sizeConversion, "csi.opennebula.io", false, "ext4", nil, selection)
	return mutations, err
}

func TestInventoryAdmissionRefusesAmbiguousOrHeldDatastoreWithoutMutation(t *testing.T) {
	canonicalPool := fmt.Sprintf(admissionLocalDatastoreXML, 100, "default")
	cases := map[string]struct {
		pool        string
		identifiers []string
		records     []*inventory.OpenNebulaDatastore
	}{
		"duplicate record sorted before the held canonical record": {
			pool: canonicalPool, identifiers: []string{"100"},
			records: []*inventory.OpenNebulaDatastore{inventoryRecord("aaa-legacy", 100, true, false), inventoryRecord("ds-100", 100, true, true)},
		},
		"duplicate record sorted after the held canonical record": {
			pool: canonicalPool, identifiers: []string{"100"},
			records: []*inventory.OpenNebulaDatastore{inventoryRecord("ds-100", 100, true, true), inventoryRecord("zzz-legacy", 100, true, false)},
		},
		"default alias resolves to the held datastore": {
			pool: canonicalPool, identifiers: []string{"default"},
			records: []*inventory.OpenNebulaDatastore{inventoryRecord("ds-100", 100, true, true), inventoryRecord("zzz-legacy", 100, true, false)},
		},
		"stale association observes the requested datastore": {
			pool: canonicalPool, identifiers: []string{"100"},
			records: func() []*inventory.OpenNebulaDatastore {
				stale := inventoryRecord("ds-100", 101, true, false)
				stale.Status.ID = 100
				return []*inventory.OpenNebulaDatastore{stale}
			}(),
		},
		"duplicate OpenNebula datastore identity": {
			pool:        canonicalPool + fmt.Sprintf(admissionLocalDatastoreXML, 100, "shadow"),
			identifiers: []string{"100"},
			records:     []*inventory.OpenNebulaDatastore{inventoryRecord("ds-100", 100, true, false)},
		},
		"duplicate default alias": {
			pool:        canonicalPool + fmt.Sprintf(admissionLocalDatastoreXML, 101, "default"),
			identifiers: []string{"default"},
			records:     []*inventory.OpenNebulaDatastore{inventoryRecord("ds-100", 100, true, false), inventoryRecord("ds-101", 101, true, false)},
		},
		"maintenance hold on the canonical record": {
			pool: canonicalPool, identifiers: []string{"100"},
			records: []*inventory.OpenNebulaDatastore{inventoryRecord("ds-100", 100, true, true)},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			mutations, err := createThroughAdmission(t, tc.pool, DatastoreSelectionConfig{
				Authorize:    inventoryAuthority(t, inventorycache.AuthorityModeStrict, tc.records...),
				Identifiers:  tc.identifiers,
				Policy:       DatastoreSelectionPolicyOrdered,
				AllowedTypes: []string{"local"},
			})
			require.Error(t, err)
			require.Zero(t, mutations, "ambiguous or held datastore must not be mutated")
		})
	}
}

func TestInventoryAdmissionAuthorizesHealthyCanonicalDatastore(t *testing.T) {
	canonicalPool := fmt.Sprintf(admissionLocalDatastoreXML, 100, "default")
	for _, identifier := range []string{"100", "default"} {
		t.Run(identifier, func(t *testing.T) {
			record := inventoryRecord("ds-100", 100, true, false)
			record.Status.ID = 100
			record.Status.Phase = inventory.DatastorePhaseAvailable
			mutations, err := createThroughAdmission(t, canonicalPool, DatastoreSelectionConfig{
				Authorize:    inventoryAuthority(t, inventorycache.AuthorityModeStrict, record),
				Identifiers:  []string{identifier},
				Policy:       DatastoreSelectionPolicyOrdered,
				AllowedTypes: []string{"local"},
			})
			require.NoError(t, err)
			require.Equal(t, 1, mutations)
		})
	}
	t.Run("permissive without inventory record", func(t *testing.T) {
		mutations, err := createThroughAdmission(t, canonicalPool, DatastoreSelectionConfig{
			Authorize:    inventoryAuthority(t, inventorycache.AuthorityModePermissive),
			Identifiers:  []string{"100"},
			Policy:       DatastoreSelectionPolicyOrdered,
			AllowedTypes: []string{"local"},
		})
		require.NoError(t, err)
		require.Equal(t, 1, mutations)
	})
}

func TestInventoryAdmissionRefusesRepeatedRawPoolIdentity(t *testing.T) {
	// GoCA keeps one value of a repeated scalar; the raw row names both.
	pool := `<DATASTORE><ID>100</ID><ID>101</ID><NAME>default</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE><FREE_MB>10000</FREE_MB><TOTAL_MB>20000</TOTAL_MB></DATASTORE>`
	for _, identifier := range []string{"101", "default"} {
		t.Run(identifier, func(t *testing.T) {
			mutations, err := createThroughAdmission(t, pool, DatastoreSelectionConfig{
				Authorize: inventoryAuthority(t, inventorycache.AuthorityModeStrict,
					inventoryRecord("ds-100", 100, true, true), inventoryRecord("ds-101", 101, true, false)),
				Identifiers:  []string{identifier},
				Policy:       DatastoreSelectionPolicyOrdered,
				AllowedTypes: []string{"local"},
			})
			require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
			require.Zero(t, mutations)
		})
	}
}

func TestDiskCloneRechecksAdmissionAtDispatch(t *testing.T) {
	// A legacy source without CSI_IMAGE_ID is normalized before dispatch. The
	// maintenance hold lands while that metadata write is in flight.
	normalized := false
	held := false
	sourceXML := func() string {
		identity := ""
		if normalized {
			identity = "<CSI_IMAGE_ID>7</CSI_IMAGE_ID>"
		}
		return `<IMAGE><ID>7</ID><NAME>source</NAME><STATE>1</STATE><SIZE>128</SIZE><DATASTORE_ID>100</DATASTORE_ID><TEMPLATE><OWNER>csi.opennebula.io</OWNER>` + identity + `</TEMPLATE></IMAGE>`
	}
	clones := 0
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		switch method {
		case "one.imagepool.info":
			return true, "<IMAGE_POOL>" + sourceXML() + "</IMAGE_POOL>", 0
		case "one.image.info":
			return true, sourceXML(), 0
		case "one.image.update":
			normalized = true
			held = true
			return true, "7", 0
		case "one.datastorepool.info":
			return true, "<DATASTORE_POOL>" + fmt.Sprintf(admissionLocalDatastoreXML, 100, "default") + "</DATASTORE_POOL>", 0
		case "one.image.clone":
			clones++
			return true, "8", 0
		default:
			return false, "unexpected " + method, 0x800
		}
	})
	denied := fmt.Errorf("datastore 100 entered maintenance")
	_, err := p.CloneVolume(context.Background(), "child", "source", DatastoreSelectionConfig{
		Authorize: func(context.Context, int) error {
			if held {
				return denied
			}
			return nil
		},
		Identifiers:        []string{"100"},
		AllowedTypes:       []string{"local"},
		CloneRequiredBytes: 128 * sizeConversion,
	})
	require.True(t, normalized, "the fixture must exercise source normalization")
	require.ErrorIs(t, err, denied)
	require.Zero(t, clones, "a hold installed during source normalization must stop the clone")
}

func TestInventoryAdmissionRepeatedNamesOnlyBlockTheDefaultAlias(t *testing.T) {
	healthy := fmt.Sprintf(admissionLocalDatastoreXML, 100, "default")
	unrelated := `<DATASTORE><ID>700</ID><NAME>a</NAME><NAME>b</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE><FREE_MB>10000</FREE_MB><TOTAL_MB>20000</TOTAL_MB></DATASTORE>`
	aliasClaim := `<DATASTORE><ID>700</ID><NAME>default</NAME><NAME>other</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE><FREE_MB>10000</FREE_MB><TOTAL_MB>20000</TOTAL_MB></DATASTORE>`
	selection := func(identifier string) DatastoreSelectionConfig {
		return DatastoreSelectionConfig{
			Authorize:    inventoryAuthority(t, inventorycache.AuthorityModeStrict, inventoryRecord("ds-100", 100, true, false)),
			Identifiers:  []string{identifier},
			Policy:       DatastoreSelectionPolicyOrdered,
			AllowedTypes: []string{"local"},
		}
	}
	mutations, err := createThroughAdmission(t, healthy+unrelated, selection("default"))
	require.NoError(t, err, "unrelated repeated names must not block a healthy target")
	require.Equal(t, 1, mutations)
	mutations, err = createThroughAdmission(t, healthy+aliasClaim, selection("100"))
	require.NoError(t, err, "a numeric request is not decided by names")
	require.Equal(t, 1, mutations)
	mutations, err = createThroughAdmission(t, healthy+aliasClaim, selection("default"))
	require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
	require.Zero(t, mutations)
}
