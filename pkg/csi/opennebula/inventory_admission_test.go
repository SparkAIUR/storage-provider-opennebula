package opennebula

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	datastoreSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/datastore"
	inventory "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	inventorycache "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/cache"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

const admissionLocalDatastoreXML = `<DATASTORE><ID>%d</ID><NAME>%s</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE><FREE_MB>10000</FREE_MB><TOTAL_MB>20000</TOTAL_MB></DATASTORE>`

func inventoryRecord(name string, id int, enabled, maintenance bool) *inventory.OpenNebulaDatastore {
	item := &inventory.OpenNebulaDatastore{}
	item.Name = name
	item.Spec.Enabled = enabled
	item.Spec.MaintenanceMode = maintenance
	item.Spec.Discovery.Allowed = true
	item.Spec.Discovery.OpenNebulaDatastoreID = ptr.To(id)
	return item
}

func inventoryAuthority(t *testing.T, mode string, records ...*inventory.OpenNebulaDatastore) func(context.Context, ...int) error {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, inventory.AddToScheme(scheme))
	builder := fake.NewClientBuilder().WithScheme(scheme)
	for _, record := range records {
		builder = builder.WithObjects(record)
	}
	return inventorycache.NewProviderForClient(builder.Build(), mode).AuthorizeDatastores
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
				stale.Status.ID = ptr.To(100)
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
			record.Status.ID = ptr.To(100)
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
		Authorize: func(context.Context, ...int) error {
			if held {
				return denied
			}
			return nil
		},
		Identifiers:   []string{"100"},
		AllowedTypes:  []string{"local"},
		RequiredBytes: 128 * sizeConversion,
	})
	require.True(t, normalized, "the fixture must exercise source normalization")
	require.ErrorIs(t, err, denied)
	require.Zero(t, clones, "a hold installed during source normalization must stop the clone")
}

func TestDiskCloneSourceHoldBlocksLegacyNormalizationAcrossDatastores(t *testing.T) {
	const source = `<IMAGE><ID>7</ID><NAME>source</NAME><STATE>1</STATE><SIZE>128</SIZE><DATASTORE_ID>100</DATASTORE_ID><TEMPLATE><OWNER>csi.opennebula.io</OWNER></TEMPLATE></IMAGE>`
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		switch method {
		case "one.imagepool.info":
			return true, "<IMAGE_POOL>" + source + "</IMAGE_POOL>", 0
		case "one.image.info":
			return true, source, 0
		case "one.datastorepool.info":
			return true, "<DATASTORE_POOL>" + fmt.Sprintf(admissionLocalDatastoreXML, 101, "destination") + "</DATASTORE_POOL>", 0
		default:
			t.Errorf("unexpected operation %s", method)
			return false, "unexpected " + method, 0x800
		}
	})
	denied := errors.New("source datastore is held")
	var checked []int
	_, err := p.CloneVolume(context.Background(), "child", "source", DatastoreSelectionConfig{
		Identifiers: []string{"101"}, AllowedTypes: []string{"local"},
		Authorize: func(_ context.Context, ids ...int) error {
			checked = append(checked, ids...)
			for _, id := range ids {
				if id == 100 {
					return denied
				}
			}
			return nil
		},
	})
	require.ErrorIs(t, err, denied)
	require.Equal(t, []int{101, 101, 100}, checked)
}

func TestDiskCloneDestinationHoldPreventsSourceNormalization(t *testing.T) {
	const source = `<IMAGE><ID>7</ID><NAME>source</NAME><STATE>1</STATE><SIZE>128</SIZE><DATASTORE_ID>100</DATASTORE_ID><TEMPLATE><OWNER>csi.opennebula.io</OWNER></TEMPLATE></IMAGE>`
	sourceRecord := inventoryRecord("source", 100, true, false)
	healthy := inventoryAuthority(t, inventorycache.AuthorityModeStrict, sourceRecord, inventoryRecord("destination", 101, true, false))
	held := inventoryAuthority(t, inventorycache.AuthorityModeStrict, sourceRecord, inventoryRecord("destination", 101, true, true))
	var poolReads, writes atomic.Int32
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		switch method {
		case "one.imagepool.info":
			return true, "<IMAGE_POOL>" + source + "</IMAGE_POOL>", 0
		case "one.image.info":
			return true, source, 0
		case "one.datastorepool.info":
			poolReads.Add(1)
			return true, "<DATASTORE_POOL>" + fmt.Sprintf(admissionLocalDatastoreXML, 101, "destination") + "</DATASTORE_POOL>", 0
		case "one.image.update", "one.image.clone":
			writes.Add(1)
		}
		return false, "unexpected provider request", 0x800
	})
	var checks [][]int
	_, err := p.CloneVolume(context.Background(), "child", "source", DatastoreSelectionConfig{
		Identifiers: []string{"101"}, AllowedTypes: []string{"local"},
		Authorize: func(ctx context.Context, ids ...int) error {
			checks = append(checks, ids)
			if poolReads.Load() >= 3 {
				return held(ctx, ids...)
			}
			return healthy(ctx, ids...)
		},
	})
	require.ErrorContains(t, err, "inventory authority rejected datastore 101")
	require.Equal(t, [][]int{{101}, {101, 100}}, checks)
	require.Zero(t, writes.Load())
}

func TestDiskCloneChecksSourceDatastoreEvidenceAndReadback(t *testing.T) {
	for _, tc := range []struct {
		name, before, after string
		writes              int
	}{
		{"nested", "<DATASTORE_ID>100<EXTRA/></DATASTORE_ID>", "", 0},
		{"negative", "<DATASTORE_ID>-1</DATASTORE_ID>", "", 0},
		{"missing", "", "", 0},
		{"duplicate", "<DATASTORE_ID>100</DATASTORE_ID><DATASTORE_ID>100</DATASTORE_ID>", "", 0},
		{"changed readback", "<DATASTORE_ID>0</DATASTORE_ID>", "<DATASTORE_ID>100</DATASTORE_ID>", 1},
		{"canonical zero", "<DATASTORE_ID>0</DATASTORE_ID>", "<DATASTORE_ID>0</DATASTORE_ID>", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := func(field, identity string) string {
				return `<IMAGE><ID>7</ID><NAME>source</NAME><STATE>1</STATE><SIZE>128</SIZE>` + field +
					`<TEMPLATE><OWNER>csi.opennebula.io</OWNER>` + identity + `</TEMPLATE></IMAGE>`
			}
			writes := 0
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				switch method {
				case "one.imagepool.info":
					return true, "<IMAGE_POOL>" + source(tc.before, "") + "</IMAGE_POOL>", 0
				case "one.image.info":
					if writes > 0 {
						return true, source(tc.after, "<CSI_IMAGE_ID>7</CSI_IMAGE_ID>"), 0
					}
					return true, source(tc.before, ""), 0
				case "one.datastorepool.info":
					return true, "<DATASTORE_POOL>" + fmt.Sprintf(admissionLocalDatastoreXML, 101, "destination") + "</DATASTORE_POOL>", 0
				case "one.image.update":
					writes++
					return true, "7", 0
				default:
					t.Errorf("unexpected operation %s", method)
					return false, "unexpected " + method, 0x800
				}
			})
			stopBeforeDispatch := errors.New("destination held after normalization")
			var checked []int
			_, err := p.CloneVolume(context.Background(), "child", "source", DatastoreSelectionConfig{
				Identifiers: []string{"101"}, AllowedTypes: []string{"local"},
				Authorize: func(_ context.Context, ids ...int) error {
					checked = append(checked, ids...)
					if len(checked) == 4 {
						return stopBeforeDispatch
					}
					return nil
				},
			})
			require.Equal(t, tc.writes, writes)
			if tc.name == "canonical zero" {
				require.ErrorIs(t, err, stopBeforeDispatch)
				require.Equal(t, []int{101, 101, 0, 101}, checked)
			} else {
				require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
				if tc.writes == 1 {
					require.Equal(t, []int{101, 101, 0}, checked)
				} else {
					require.Empty(t, checked)
				}
			}
		})
	}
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

func TestDuplicateSystemDatastoreIsNotCompatibleByRowOrder(t *testing.T) {
	imageDS := newTypedTestDatastore(131, "PRODKUBE2", "fs", "fs_lvm_ssh", "0", map[string]string{"COMPATIBLE_SYS_DS": "104,123"})
	localSystem := newTypedTestDatastore(104, "DEVONeb1", "", "fs_lvm_ssh", "1", nil)
	cephSystem := newTypedTestDatastore(123, "ceph-system", "", "ceph", "1", map[string]string{"DISK_TYPE": "RBD"})
	shadowLocal := newTypedTestDatastore(123, "shadow", "", "fs_lvm_ssh", "1", nil)
	for _, pool := range [][]datastoreSchema.Datastore{
		{imageDS, localSystem, cephSystem, shadowLocal},
		{imageDS, localSystem, shadowLocal, cephSystem},
	} {
		require.Equal(t, []int{104}, EffectiveCompatibleSystemDatastores(imageDS, pool))
	}
}

func TestInventoryAdmissionUnrelatedRepeatedIDRowDoesNotBlockHealthyTarget(t *testing.T) {
	healthy := fmt.Sprintf(admissionLocalDatastoreXML, 100, "default")
	unrelated := `<DATASTORE><ID>700</ID><ID>701</ID><NAME>other</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE><FREE_MB>10000</FREE_MB><TOTAL_MB>20000</TOTAL_MB></DATASTORE>`
	for _, identifier := range []string{"100", "default"} {
		mutations, err := createThroughAdmission(t, healthy+unrelated, DatastoreSelectionConfig{
			Authorize:    inventoryAuthority(t, inventorycache.AuthorityModeStrict, inventoryRecord("ds-100", 100, true, false)),
			Identifiers:  []string{identifier},
			Policy:       DatastoreSelectionPolicyOrdered,
			AllowedTypes: []string{"local"},
		})
		require.NoError(t, err)
		require.Equal(t, 1, mutations)
	}
	// The unverified row cannot stand in for either of its IDs.
	mutations, err := createThroughAdmission(t, healthy+unrelated, DatastoreSelectionConfig{
		Identifiers:  []string{"701"},
		Policy:       DatastoreSelectionPolicyOrdered,
		AllowedTypes: []string{"local"},
	})
	require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
	require.Zero(t, mutations)
	mutations, err = createThroughAdmission(t, `<DATASTORE><ID>x</ID><NAME>bad</NAME></DATASTORE>`+healthy, DatastoreSelectionConfig{
		Identifiers:  []string{"100"},
		Policy:       DatastoreSelectionPolicyOrdered,
		AllowedTypes: []string{"local"},
	})
	require.ErrorIs(t, err, ErrConflictingAttachmentEvidence, "an undeterminable row could be any datastore")
	require.Zero(t, mutations)
}

func TestInventoryAdmissionMultiIDClaimOnDefaultIsRefused(t *testing.T) {
	healthy := fmt.Sprintf(admissionLocalDatastoreXML, 100, "default")
	claim := `<DATASTORE><ID>100</ID><ID>101</ID><NAME>other</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE><FREE_MB>10000</FREE_MB><TOTAL_MB>20000</TOTAL_MB></DATASTORE>`
	mutations, err := createThroughAdmission(t, healthy+claim, DatastoreSelectionConfig{
		Authorize:    inventoryAuthority(t, inventorycache.AuthorityModeStrict, inventoryRecord("ds-100", 100, true, false)),
		Identifiers:  []string{"default"},
		Policy:       DatastoreSelectionPolicyOrdered,
		AllowedTypes: []string{"local"},
	})
	require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
	require.Zero(t, mutations)
}

// diskCloneProvenanceFixture acknowledges a clone of image 7 into target 8.
// The target inherits the source's CSI_IMAGE_ID and needs provenance.
func diskCloneProvenanceFixture(t *testing.T, targetXML string, onClone func() error, onTargetRead func(int)) (*PersistentDiskVolumeProvider, *int, *bool, *string) {
	source := `<IMAGE><ID>7</ID><NAME>source</NAME><STATE>1</STATE><SIZE>128</SIZE><DATASTORE_ID>100</DATASTORE_ID><TEMPLATE><OWNER>csi.opennebula.io</OWNER><CSI_IMAGE_ID>7</CSI_IMAGE_ID></TEMPLATE></IMAGE>`
	var args []fixtureParam
	cloned, updates, targetReads := false, 0, 0
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		switch method {
		case "one.imagepool.info":
			body := source
			if cloned {
				body += targetXML
			}
			return true, "<IMAGE_POOL>" + body + "</IMAGE_POOL>", 0
		case "one.image.info":
			if args[1].number() == 8 {
				targetReads++
				if onTargetRead != nil {
					onTargetRead(targetReads)
				}
				return true, targetXML, 0
			}
			return true, source, 0
		case "one.datastorepool.info":
			return true, "<DATASTORE_POOL>" + fmt.Sprintf(admissionLocalDatastoreXML, 100, "default") + "</DATASTORE_POOL>", 0
		case "one.image.clone":
			cloned = true
			if onClone != nil {
				if err := onClone(); err != nil {
					return false, err.Error(), 0x800
				}
			}
			return true, "8", 0
		case "one.image.update":
			updates++
			require.Equal(t, 8, args[1].number())
			require.Equal(t, 1, args[3].number())
			for _, field := range strings.Split(strings.TrimSpace(args[2].String), "\n") {
				key, quoted, found := strings.Cut(field, "=")
				require.True(t, found)
				key = strings.TrimSpace(key)
				require.Contains(t, []string{"CSI_IMAGE_ID", "CSI_CLONE_SOURCE_IMAGE_ID", requestedSizeTag}, key)
				value, err := strconv.Unquote(strings.TrimSpace(quoted))
				require.NoError(t, err)
				_, err = strconv.Atoi(value)
				require.NoError(t, err)
				openTag, closeTag := "<"+key+">", "</"+key+">"
				if start := strings.Index(targetXML, openTag); start >= 0 {
					end := strings.Index(targetXML[start:], closeTag)
					require.NotEqual(t, -1, end)
					targetXML = targetXML[:start] + openTag + value + targetXML[start+end:]
				} else {
					targetXML = strings.Replace(targetXML, "</TEMPLATE>", openTag+value+closeTag+"</TEMPLATE>", 1)
				}
			}
			return true, "8", 0
		default:
			return false, "unexpected " + method, 0x800
		}
	}, func(_ string, raw []byte) { args = fixtureArgs(t, raw) })
	return p, &updates, &cloned, &targetXML
}

const diskCloneTargetXML = `<IMAGE><ID>8</ID><NAME>child</NAME><STATE>1</STATE><SIZE>128</SIZE><DATASTORE_ID>100</DATASTORE_ID><TEMPLATE><OWNER>csi.opennebula.io</OWNER><CSI_IMAGE_ID>7</CSI_IMAGE_ID></TEMPLATE></IMAGE>`

func TestDiskCloneHoldAfterDispatchBlocksProvenanceWrite(t *testing.T) {
	held := false
	p, updates, cloned, _ := diskCloneProvenanceFixture(t, diskCloneTargetXML, func() error { held = true; return nil }, nil)
	denied := fmt.Errorf("datastore 100 entered maintenance")
	_, err := p.CloneVolume(context.Background(), "child", "source", DatastoreSelectionConfig{
		Authorize: func(context.Context, ...int) error {
			if held {
				return denied
			}
			return nil
		},
		Identifiers:   []string{"100"},
		AllowedTypes:  []string{"local"},
		RequiredBytes: 128 * sizeConversion,
	})
	require.True(t, *cloned)
	require.ErrorIs(t, err, denied)
	require.Zero(t, *updates, "the new target's provenance is not written under a hold")
}

func TestDiskCloneRechecksDatastoreAfterTargetAuthorityRead(t *testing.T) {
	for _, retry := range []bool{false, true} {
		t.Run(fmt.Sprintf("lost-acknowledgement=%t", retry), func(t *testing.T) {
			ctx := context.Background()
			held := false
			lost := fmt.Errorf("clone acknowledgement lost")
			denied := fmt.Errorf("datastore 100 entered maintenance")
			p, updates, cloned, _ := diskCloneProvenanceFixture(t, diskCloneTargetXML, func() error {
				if retry {
					return lost
				}
				return nil
			}, func(read int) {
				if read == 3 {
					held = true
				}
			})
			selection := DatastoreSelectionConfig{
				Identifiers: []string{"100"}, AllowedTypes: []string{"local"},
				Authorize: func(_ context.Context, ids ...int) error {
					require.Equal(t, []int{100}, ids)
					if held {
						return denied
					}
					return nil
				},
			}
			if retry {
				_, err := p.CloneVolume(ctx, "child", "source", selection)
				require.ErrorContains(t, err, lost.Error())
				require.False(t, held)
			}
			_, err := p.CloneVolume(ctx, "child", "source", selection)
			require.ErrorIs(t, err, denied)
			require.True(t, held)
			require.True(t, *cloned)
			require.Zero(t, *updates)
		})
	}
}

func TestDiskCloneAdmittedTargetReceivesProvenance(t *testing.T) {
	p, updates, cloned, target := diskCloneProvenanceFixture(t, diskCloneTargetXML, nil, nil)
	result, err := p.CloneVolume(context.Background(), "child", "source", DatastoreSelectionConfig{
		Authorize:     func(context.Context, ...int) error { return nil },
		Identifiers:   []string{"100"},
		AllowedTypes:  []string{"local"},
		RequiredBytes: 128 * sizeConversion,
	})
	require.NoError(t, err)
	require.True(t, *cloned)
	require.Equal(t, 1, *updates, "an admitted target receives provenance")
	require.Contains(t, *target, "<CSI_IMAGE_ID>8</CSI_IMAGE_ID>")
	require.Contains(t, *target, "<CSI_CLONE_SOURCE_IMAGE_ID>7</CSI_CLONE_SOURCE_IMAGE_ID>")
	require.Equal(t, 100, result.Datastore.ID)
}

func TestDiskCloneRepeatedTargetDatastoreIsNotWritten(t *testing.T) {
	repeated := strings.Replace(diskCloneTargetXML, "<DATASTORE_ID>100</DATASTORE_ID>", "<DATASTORE_ID>101</DATASTORE_ID><DATASTORE_ID>100</DATASTORE_ID>", 1)
	p, updates, cloned, _ := diskCloneProvenanceFixture(t, repeated, nil, nil)
	_, err := p.CloneVolume(context.Background(), "child", "source", DatastoreSelectionConfig{
		Authorize:     func(context.Context, ...int) error { return nil },
		Identifiers:   []string{"100"},
		AllowedTypes:  []string{"local"},
		RequiredBytes: 128 * sizeConversion,
	})
	require.True(t, *cloned)
	require.Error(t, err)
	require.Zero(t, *updates, "an image with ambiguous datastore identity is not written")
}

func TestGetCapacityKeepsEstablishedResolution(t *testing.T) {
	// Capacity is advisory: duplicate "default" rows keep RC4 behavior while
	// provisioning refuses them.
	last := strings.Replace(fmt.Sprintf(admissionLocalDatastoreXML, 101, "default"), "<FREE_MB>10000</FREE_MB>", "<FREE_MB>3000</FREE_MB>", 1)
	pool := fmt.Sprintf(admissionLocalDatastoreXML, 100, "default") + last
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		if method == "one.datastorepool.info" {
			return true, "<DATASTORE_POOL>" + pool + "</DATASTORE_POOL>", 0
		}
		return false, "unexpected " + method, 0x800
	})
	capacity, err := p.GetCapacity(context.Background(), DatastoreSelectionConfig{Identifiers: []string{"default"}, Policy: DatastoreSelectionPolicyOrdered, AllowedTypes: []string{"local"}})
	require.NoError(t, err)
	require.EqualValues(t, 3000*1024*1024, capacity)
	mutations, err := createThroughAdmission(t, pool, DatastoreSelectionConfig{Identifiers: []string{"default"}, Policy: DatastoreSelectionPolicyOrdered, AllowedTypes: []string{"local"}})
	require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
	require.Zero(t, mutations)
}

func TestProvisioningVerifiesRequiredSystemDatastoreRawAuthority(t *testing.T) {
	image := fmt.Sprintf(admissionLocalDatastoreXML, 100, "default")
	image = strings.Replace(image, "<TM_MAD>local</TM_MAD>", "<TM_MAD>fs_lvm_ssh</TM_MAD><TEMPLATE><COMPATIBLE_SYS_DS>0,9</COMPATIBLE_SYS_DS></TEMPLATE>", 1)
	const system = `<DATASTORE><ID>%d</ID><NAME>system</NAME>%s</DATASTORE>`
	const ambiguous = "<TYPE>SYSTEM</TYPE><TM_MAD>ceph</TM_MAD><TM_MAD>fs_lvm_ssh</TM_MAD>"
	selection := DatastoreSelectionConfig{
		Identifiers: []string{"default"}, AllowedTypes: []string{"local"}, RequiredSystemDatastores: []int{0},
	}
	for _, tc := range []struct{ name, fields string }{
		{"root driver", ambiguous},
		{"root type", "<TYPE>IMAGE</TYPE><TYPE>SYSTEM</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD>"},
		{"contradictory categories", "<TYPE>SYSTEM</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD><TEMPLATE><TYPE>IMAGE</TYPE></TEMPLATE>"},
		{"fallback type", "<TM_MAD>fs_lvm_ssh</TM_MAD><TEMPLATE><TYPE>IMAGE</TYPE><TYPE>SYSTEM</TYPE></TEMPLATE>"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mutations, err := createThroughAdmission(t, image+fmt.Sprintf(system, 0, tc.fields), selection)
			require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
			require.Zero(t, mutations)
		})
	}
	mutations, err := createThroughAdmission(t, image+
		fmt.Sprintf(system, 0, "<TYPE>1</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD><TEMPLATE><TYPE>SYSTEM_DS</TYPE></TEMPLATE>")+
		fmt.Sprintf(system, 9, ambiguous), selection)
	require.NoError(t, err)
	require.Equal(t, 1, mutations)
}

func TestProvisioningAdvertisesOnlyVerifiedSystemDatastores(t *testing.T) {
	image := fmt.Sprintf(admissionLocalDatastoreXML, 100, "default")
	image = strings.Replace(image, "<TM_MAD>local</TM_MAD>", "<TM_MAD>fs_lvm_ssh</TM_MAD><TEMPLATE><COMPATIBLE_SYS_DS>0,9,10,11,12,13,14</COMPATIBLE_SYS_DS></TEMPLATE>", 1)
	pool := "<DATASTORE_POOL>" + image +
		`<DATASTORE><ID>0</ID><NAME>verified-system</NAME><TYPE>SYSTEM</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD></DATASTORE>
		<DATASTORE><ID>9</ID><NAME>conflicting-driver</NAME><TYPE>SYSTEM</TYPE><TM_MAD>ceph</TM_MAD><TM_MAD>fs_lvm_ssh</TM_MAD></DATASTORE>
		<DATASTORE><ID>10</ID><NAME>image-only</NAME><TYPE>IMAGE</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD></DATASTORE>
		<DATASTORE><ID>11</ID><NAME>driver-missing</NAME><TYPE>SYSTEM</TYPE></DATASTORE>
		<DATASTORE><ID>12</ID><NAME>incompatible</NAME><TYPE>SYSTEM</TYPE><TM_MAD>ceph</TM_MAD></DATASTORE>
		<DATASTORE><ID>13</ID><NAME>duplicate-a</NAME><TYPE>SYSTEM</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD></DATASTORE>
		<DATASTORE><ID>13</ID><NAME>duplicate-b</NAME><TYPE>SYSTEM</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD></DATASTORE>
		<DATASTORE><ID>14</ID><NAME>category-conflict</NAME><TYPE>SYSTEM</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD><TEMPLATE><TYPE>IMAGE</TYPE></TEMPLATE></DATASTORE>
		</DATASTORE_POOL>`
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		require.Equal(t, "one.datastorepool.info", method)
		return true, pool, 0
	})
	for _, required := range [][]int{nil, {0}, {9, 0}} {
		t.Run(fmt.Sprint(required), func(t *testing.T) {
			selection := DatastoreSelectionConfig{
				Identifiers: []string{"100"}, AllowedTypes: []string{"local"}, RequiredSystemDatastores: required,
			}
			result, err := p.ResolveProvisioningDatastores(context.Background(), selection)
			require.NoError(t, err)
			require.Len(t, result, 1)
			require.Equal(t, []int{0}, result[0].CompatibleSystemDatastores)
		})
	}
}

func TestProvisioningAndInventoryRejectMalformedTopologyDeclaration(t *testing.T) {
	image := fmt.Sprintf(admissionLocalDatastoreXML, 100, "default")
	image = strings.Replace(image, "<TM_MAD>local</TM_MAD>", "<TM_MAD>fs_lvm_ssh</TM_MAD><TEMPLATE><COMPATIBLE_SYS_DS>0,typo</COMPATIBLE_SYS_DS></TEMPLATE>", 1)
	system := `<DATASTORE><ID>0</ID><NAME>system</NAME><TYPE>SYSTEM</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD></DATASTORE>`
	for _, required := range [][]int{nil, {0}} {
		mutations, err := createThroughAdmission(t, image+system, DatastoreSelectionConfig{
			Identifiers: []string{"100"}, AllowedTypes: []string{"local"}, RequiredSystemDatastores: required,
		})
		require.ErrorContains(t, err, "invalid COMPATIBLE_SYS_DS")
		require.Zero(t, mutations)
	}
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		require.Equal(t, "one.datastorepool.info", method)
		return true, "<DATASTORE_POOL>" + image + system + "</DATASTORE_POOL>", 0
	})
	capacity, err := p.GetCapacity(context.Background(), DatastoreSelectionConfig{
		Identifiers: []string{"100"}, AllowedTypes: []string{"local"}, RequiredSystemDatastores: []int{0},
	})
	require.NoError(t, err)
	require.EqualValues(t, 10000*1024*1024, capacity)
	inventory, err := ReadDatastoreInventory(context.Background(), p.ctrl)
	require.NoError(t, err)
	require.True(t, inventory.Unverified[100])
	require.Empty(t, inventory.Topology[100])
}

func TestSystemDatastoreTopologyRequiresValidExplicitState(t *testing.T) {
	image := fmt.Sprintf(admissionLocalDatastoreXML, 100, "default")
	image = strings.Replace(image, "<TM_MAD>local</TM_MAD>", "<TM_MAD>fs_lvm_ssh</TM_MAD><TEMPLATE><COMPATIBLE_SYS_DS>104</COMPATIBLE_SYS_DS></TEMPLATE>", 1)
	for _, tc := range []struct {
		state   string
		allowed bool
	}{
		{"", true},
		{"<STATE>0</STATE>", true},
		{"<STATE>1</STATE>", true},
		{"<STATE>9</STATE>", false},
		{"<STATE/>", false},
		{"<STATE>0<INVALID/></STATE>", false},
	} {
		t.Run(tc.state, func(t *testing.T) {
			rows := image + "<DATASTORE><ID>104</ID><NAME>system</NAME><TYPE>SYSTEM</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD>" + tc.state + "</DATASTORE>"
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				require.Equal(t, "one.datastorepool.info", method)
				return true, "<DATASTORE_POOL>" + rows + "</DATASTORE_POOL>", 0
			})
			cfg := DatastoreSelectionConfig{Identifiers: []string{"100"}, AllowedTypes: []string{"local"}, RequiredSystemDatastores: []int{104}}
			resolved, err := p.ResolveProvisioningDatastores(context.Background(), cfg)
			inventory, inventoryErr := ReadDatastoreInventory(context.Background(), p.ctrl)
			require.NoError(t, inventoryErr)
			if tc.allowed {
				require.NoError(t, err)
				require.Len(t, resolved, 1)
				require.Equal(t, []int{104}, resolved[0].CompatibleSystemDatastores)
				require.Equal(t, []int{104}, inventory.Topology[100])
			} else {
				require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
				require.Empty(t, inventory.Topology[100])
			}
		})
	}
}

func TestInventoryAdmissionValidatesRawStateBeforeSelection(t *testing.T) {
	base := fmt.Sprintf(admissionLocalDatastoreXML, 100, "default")
	for _, state := range []string{
		"",
		"<STATE/>",
		"<STATE>2</STATE>",
		"<STATE>0</STATE><STATE>1</STATE>",
		"<STATE>1</STATE><STATE>0</STATE>",
	} {
		for _, identifier := range []string{"100", "default"} {
			t.Run(identifier+state, func(t *testing.T) {
				selected := strings.Replace(base, "<STATE>0</STATE>", state, 1)
				selection := DatastoreSelectionConfig{
					Identifiers: []string{identifier}, AllowedTypes: []string{"local"},
				}
				mutations, err := createThroughAdmission(t, selected, selection)
				require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
				require.Zero(t, mutations)
				unrelated := strings.Replace(selected, "<ID>100</ID><NAME>default</NAME>", "<ID>900</ID><NAME>unrelated</NAME>", 1)
				mutations, err = createThroughAdmission(t, unrelated+base, selection)
				require.NoError(t, err)
				require.Equal(t, 1, mutations)
			})
		}
	}
}

func TestDiskCloneRepeatedLineageIsNotWritten(t *testing.T) {
	repeated := strings.Replace(diskCloneTargetXML, "<CSI_IMAGE_ID>7</CSI_IMAGE_ID>", "<CSI_IMAGE_ID>7</CSI_IMAGE_ID><CSI_IMAGE_ID>9</CSI_IMAGE_ID>", 1)
	p, updates, cloned, _ := diskCloneProvenanceFixture(t, repeated, nil, nil)
	_, err := p.CloneVolume(context.Background(), "child", "source", DatastoreSelectionConfig{
		Authorize:     func(context.Context, ...int) error { return nil },
		Identifiers:   []string{"100"},
		AllowedTypes:  []string{"local"},
		RequiredBytes: 128 * sizeConversion,
	})
	require.True(t, *cloned)
	require.Error(t, err)
	require.Zero(t, *updates, "repeated lineage is not normalized")
}

func TestProvisioningRejectsContradictoryImageCategories(t *testing.T) {
	base := fmt.Sprintf(admissionLocalDatastoreXML, 0, "default")
	conflict := strings.Replace(base, "</DATASTORE>", "<TEMPLATE><TYPE>SYSTEM</TYPE></TEMPLATE></DATASTORE>", 1)
	for _, identifier := range []string{"0", "default"} {
		t.Run(identifier, func(t *testing.T) {
			selection := DatastoreSelectionConfig{Identifiers: []string{identifier}, AllowedTypes: []string{"local"}}
			mutations, err := createThroughAdmission(t, conflict, selection)
			require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
			require.Zero(t, mutations)
			allowed := strings.Replace(conflict, "<TEMPLATE><TYPE>SYSTEM</TYPE>", "<TEMPLATE><TYPE>0</TYPE>", 1)
			mutations, err = createThroughAdmission(t, allowed, selection)
			require.NoError(t, err)
			require.Equal(t, 1, mutations)
		})
	}
}

func TestStrictCephDiskTypeAuthorityForProvisioningAndAttachment(t *testing.T) {
	for _, tc := range []struct {
		name, root, template string
		conflict             bool
	}{
		{"different numeric root", "<DISK_TYPE>0</DISK_TYPE>", "<DISK_TYPE>RBD</DISK_TYPE>", true},
		{"different textual root", "<DISK_TYPE>FILE</DISK_TYPE>", "<DISK_TYPE>RBD</DISK_TYPE>", true},
		{"different template", "<DISK_TYPE>3</DISK_TYPE>", "<DISK_TYPE>FILE</DISK_TYPE>", true},
		{"numeric root and textual template", "<DISK_TYPE>3</DISK_TYPE>", "<DISK_TYPE>rbd</DISK_TYPE>", false},
		{"numeric root only", "<DISK_TYPE>3</DISK_TYPE>", "", false},
		{"template only", "", "<DISK_TYPE>RBD</DISK_TYPE>", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const attrs = "<BRIDGE_LIST>bridge</BRIDGE_LIST><CEPH_HOST>mon</CEPH_HOST><POOL_NAME>one</POOL_NAME><CEPH_USER>csi</CEPH_USER><CEPH_SECRET>fixture</CEPH_SECRET>"
			image := "<DATASTORE><ID>42</ID><NAME>default</NAME><TYPE>IMAGE</TYPE><STATE>0</STATE><DS_MAD>ceph</DS_MAD><TM_MAD>ceph</TM_MAD>" +
				tc.root + "<TEMPLATE>" + tc.template + attrs + "<COMPATIBLE_SYS_DS>0,9</COMPATIBLE_SYS_DS></TEMPLATE></DATASTORE>"
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				require.Equal(t, "one.datastorepool.info", method)
				return true, "<DATASTORE_POOL>" + image +
					"<DATASTORE><ID>0</ID><TYPE>SYSTEM</TYPE><TM_MAD>ceph</TM_MAD><DISK_TYPE>3</DISK_TYPE><TEMPLATE><DISK_TYPE>RBD</DISK_TYPE>" + attrs + "</TEMPLATE></DATASTORE>" +
					"<DATASTORE><ID>9</ID><TYPE>SYSTEM</TYPE><TM_MAD>ceph</TM_MAD><DISK_TYPE>0</DISK_TYPE><TEMPLATE><DISK_TYPE>RBD</DISK_TYPE></TEMPLATE></DATASTORE></DATASTORE_POOL>", 0
			})
			ctx := context.Background()
			for _, selector := range []string{"42", "default"} {
				result, err := p.ResolveProvisioningDatastores(ctx, DatastoreSelectionConfig{
					Identifiers: []string{selector}, AllowedTypes: []string{"ceph"},
				})
				if tc.conflict {
					require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
				} else {
					require.NoError(t, err)
					require.Len(t, result, 1)
					require.Equal(t, "RBD", result[0].DiskType)
					require.Equal(t, []int{0}, result[0].CompatibleSystemDatastores)
				}
			}
			attachment, err := p.attachmentDatastore(ctx, 42)
			if tc.conflict {
				require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
			} else {
				require.NoError(t, err)
				require.Equal(t, "RBD", attachment.DiskType)
			}
		})
	}
}

func TestProvisioningAdvertisesOnlyAttachableCephSystemDatastores(t *testing.T) {
	const connection = "<CEPH_HOST>fixture-mon</CEPH_HOST><POOL_NAME>fixture-pool</POOL_NAME><CEPH_USER>fixture-user</CEPH_USER><CEPH_SECRET>fixture-secret</CEPH_SECRET><CEPH_CONF>fixture-conf</CEPH_CONF><CEPH_KEY>fixture-key</CEPH_KEY>"
	base := "<TEMPLATE><DISK_TYPE>RBD</DISK_TYPE><BRIDGE_LIST>fixture-bridge</BRIDGE_LIST>" + connection
	pool := "<DATASTORE_POOL><DATASTORE><ID>42</ID><NAME>image</NAME><TYPE>IMAGE</TYPE><STATE>0</STATE><DS_MAD>ceph</DS_MAD><TM_MAD>ceph</TM_MAD>" +
		base + "<COMPATIBLE_SYS_DS>0,1,2,3,4,5,6,7,8,9</COMPATIBLE_SYS_DS></TEMPLATE></DATASTORE>"
	system := func(id int, transfer, content string) string {
		return fmt.Sprintf("<DATASTORE><ID>%d</ID><TYPE>SYSTEM</TYPE><TM_MAD>%s</TM_MAD>%s</DATASTORE>", id, transfer, content)
	}
	pool += system(0, "ceph", base+"</TEMPLATE>") + system(1, "ssh", "") + system(2, "local", "")
	for i, field := range []string{"mon", "pool", "user", "secret", "conf", "key"} {
		pool += system(i+3, "ceph", strings.Replace(base, "fixture-"+field, "mismatched-"+field, 1)+"</TEMPLATE>")
	}
	pool += system(9, "ceph", "<TEMPLATE><DISK_TYPE>RBD</DISK_TYPE></TEMPLATE>") + "</DATASTORE_POOL>"

	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		require.Equal(t, "one.datastorepool.info", method)
		return true, pool, 0
	})
	selection := DatastoreSelectionConfig{Identifiers: []string{"42"}, AllowedTypes: []string{"ceph"}}
	result, err := p.ResolveProvisioningDatastores(context.Background(), selection)
	require.NoError(t, err)
	require.Len(t, result, 1)
	require.Equal(t, []int{0, 1}, result[0].CompatibleSystemDatastores)
	for id := 2; id <= 9; id++ {
		selection.RequiredSystemDatastores = []int{id}
		_, err := p.ResolveProvisioningDatastores(context.Background(), selection)
		require.Error(t, err)
		require.NotContains(t, err.Error(), "mismatched-")
	}
}

func TestStrictDiskAllocationRequiresImageCategory(t *testing.T) {
	for _, row := range []struct {
		name, category string
		valid          bool
	}{
		{"absent", "", false},
		{"file-only", "<TYPE>FILE</TYPE>", false},
		{"root IMAGE", "<TYPE>IMAGE</TYPE>", true},
		{"template IMAGE", "<TEMPLATE><TYPE>IMAGE_DS</TYPE></TEMPLATE>", true},
	} {
		t.Run(row.name, func(t *testing.T) {
			body := strings.NewReplacer(
				"<TYPE>IMAGE</TYPE>", row.category,
				"<TM_MAD>local</TM_MAD>", "<TM_MAD>ssh</TM_MAD>",
			).Replace(fmt.Sprintf(admissionLocalDatastoreXML, 100, "default"))
			for _, identifier := range []string{"100", "default"} {
				mutations, err := createThroughAdmission(t, body, DatastoreSelectionConfig{
					Identifiers: []string{identifier}, AllowedTypes: []string{"local"},
				})
				if row.valid {
					require.NoError(t, err)
					require.Equal(t, 1, mutations)
				} else {
					require.True(t, IsDatastoreConfigError(err))
					require.Zero(t, mutations)
				}
			}
		})
	}
}

func TestStrictImageDriversAgreeBeforeAllocation(t *testing.T) {
	for _, tc := range []struct {
		dsMad, tmMad string
		rejected     bool
	}{
		{"fs", "ceph", true},
		{"ceph", "ssh", true},
		{"fs", "bogus", true},
		{"fs", "ssh", false},
		{"fs", "shared", false},
		{"fs", "qcow2", false},
		{"fs_lvm", "fs_lvm_ssh", false},
		{"local", "local", false},
	} {
		t.Run(tc.dsMad+"/"+tc.tmMad, func(t *testing.T) {
			pool := strings.NewReplacer(
				"<DS_MAD>fs</DS_MAD>", "<DS_MAD>"+tc.dsMad+"</DS_MAD>",
				"<TM_MAD>local</TM_MAD>", "<TM_MAD>"+tc.tmMad+"</TM_MAD>",
				"</DATASTORE>", "<TEMPLATE><DISK_TYPE>RBD</DISK_TYPE></TEMPLATE></DATASTORE>",
			).Replace(fmt.Sprintf(admissionLocalDatastoreXML, 100, "default"))
			selection := DatastoreSelectionConfig{Identifiers: []string{"100"}, AllowedTypes: []string{"local", "ceph"}}
			mutations, err := createThroughAdmission(t, pool, selection)
			if tc.rejected {
				require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
				require.Zero(t, mutations)
			} else {
				require.NoError(t, err)
				require.Equal(t, 1, mutations)
			}
		})
	}
}

func TestDiskProvisioningRejectsCephFSAfterRouting(t *testing.T) {
	const source = `<IMAGE><ID>7</ID><NAME>source</NAME><STATE>1</STATE><SIZE>128</SIZE><DATASTORE_ID>100</DATASTORE_ID><TEMPLATE><OWNER>csi.opennebula.io</OWNER></TEMPLATE></IMAGE>`
	const reply = `<IMAGE><ID>42</ID><NAME>volume</NAME><STATE>1</STATE><SIZE>128</SIZE><DATASTORE_ID>301</DATASTORE_ID><TEMPLATE></TEMPLATE></IMAGE>`
	diskDefault := fmt.Sprintf(admissionLocalDatastoreXML, 100, "default")
	sharedDefault := strings.Replace(fmt.Sprintf(cephFSCloneDatastoreXML, 301, 301), "<NAME>cephfs-301</NAME>", "<NAME>default</NAME>", 1)
	selection := DatastoreSelectionConfig{Identifiers: []string{"default"}, AllowedTypes: []string{"local", "cephfs"}}
	for _, operation := range []string{"create", "clone", "reply"} {
		t.Run(operation, func(t *testing.T) {
			var moved atomic.Bool
			var mutations atomic.Int32
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				switch method {
				case "one.datastorepool.info":
					row := diskDefault
					if moved.Load() {
						row = sharedDefault
					}
					return true, "<DATASTORE_POOL>" + row + "</DATASTORE_POOL>", 0
				case "one.imagepool.info":
					return true, "<IMAGE_POOL>" + source + "</IMAGE_POOL>", 0
				case "one.image.info":
					if operation == "reply" {
						return true, reply, 0
					}
					return true, source, 0
				case "one.image.allocate", "one.image.update", "one.image.clone":
					mutations.Add(1)
				}
				return false, "unexpected " + method, 0x800
			})
			ctx := context.Background()
			routing, err := p.ResolveProvisioningDatastores(ctx, selection)
			require.NoError(t, err)
			require.Len(t, routing, 1)
			require.Equal(t, 100, routing[0].ID)
			moved.Store(true)
			switch operation {
			case "create":
				_, err = p.CreateVolume(ctx, "volume", 128*sizeConversion, "csi.opennebula.io", false, "", nil, selection)
			case "clone":
				_, err = p.CloneVolume(ctx, "volume", "source", selection)
			case "reply":
				wrong, err := p.ResolveProvisioningDatastores(ctx, selection)
				require.NoError(t, err)
				require.Len(t, wrong, 1)
				require.Equal(t, 301, wrong[0].ID)
				_, _, err = p.InspectDiskForResponse(ctx, "volume", 42, &wrong[0], nil, selection)
				require.Equal(t, codes.Unavailable, status.Code(err), "%v", err)
				require.Zero(t, mutations.Load())
				return
			}
			require.True(t, IsDatastoreConfigError(err), "%v", err)
			require.Zero(t, mutations.Load())
		})
	}
}

func TestDiskProvisioningRechecksOriginalSelector(t *testing.T) {
	const name = "new-volume"
	const pinned = `<IMAGE><ID>42</ID><NAME>new-volume</NAME><STATE>1</STATE><SIZE>128</SIZE><DATASTORE_ID>100</DATASTORE_ID><TEMPLATE><OWNER>csi.opennebula.io</OWNER></TEMPLATE></IMAGE>`
	base := fmt.Sprintf(admissionLocalDatastoreXML, 100, "images")
	diskDefault := fmt.Sprintf(admissionLocalDatastoreXML, 101, "default")
	sharedDefault := strings.Replace(fmt.Sprintf(cephFSCloneDatastoreXML, 301, 301), "<NAME>cephfs-301</NAME>", "<NAME>default</NAME>", 1)
	selection := DatastoreSelectionConfig{
		Identifiers: []string{"100", "default"}, AllowedTypes: []string{"local", "cephfs"}, Policy: DatastoreSelectionPolicyOrdered,
	}
	for _, stage := range []string{"before allocation", "after allocation", "reply"} {
		t.Run(stage, func(t *testing.T) {
			var moved atomic.Bool
			var poolReads, allocations atomic.Int32
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				switch method {
				case "one.datastorepool.info":
					read := poolReads.Add(1)
					if moved.Load() || (stage == "before allocation" && read > 1) {
						return true, "<DATASTORE_POOL>" + base + sharedDefault + "</DATASTORE_POOL>", 0
					}
					return true, "<DATASTORE_POOL>" + base + diskDefault + "</DATASTORE_POOL>", 0
				case "one.image.allocate":
					allocations.Add(1)
					if stage == "after allocation" {
						moved.Store(true)
					}
					return true, "42", 0
				case "one.image.info":
					return true, pinned, 0
				default:
					return false, "unexpected " + method, 0x800
				}
			})
			ctx := context.Background()
			result, err := p.CreateVolume(ctx, name, 128*sizeConversion, "csi.opennebula.io", false, "ext4", nil, selection)
			switch stage {
			case "reply":
				require.NoError(t, err)
				require.Equal(t, 100, result.Datastore.ID)
				for _, expected := range []*Datastore{nil, &result.Datastore} {
					ds, _, err := p.InspectDiskForResponse(ctx, name, 42, expected, nil, selection)
					require.NoError(t, err)
					require.Equal(t, 100, ds.ID)
				}
				moved.Store(true)
				for _, expected := range []*Datastore{nil, &result.Datastore} {
					_, _, err := p.InspectDiskForResponse(ctx, name, 42, expected, nil, selection)
					require.Equal(t, codes.Unavailable, status.Code(err), "%v", err)
				}
			case "before allocation":
				require.Equal(t, codes.Unavailable, status.Code(err), "%v", err)
				require.Zero(t, allocations.Load())
			case "after allocation":
				require.Equal(t, codes.Unavailable, status.Code(err), "%v", err)
				require.EqualValues(t, 1, allocations.Load())
			}
		})
	}
}

func TestValidationDiskAllocationAndReadbackBindExactClaim(t *testing.T) {
	const uid = "fixture-claim"
	const name = "pvc-fixture-claim"
	var allocatedTemplate string
	var diskMarker string
	var disabled atomic.Bool
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		switch method {
		case "one.datastorepool.info":
			return true, "<DATASTORE_POOL>" + fmt.Sprintf(admissionLocalDatastoreXML, 100, "default") + "</DATASTORE_POOL>", 0
		case "one.image.allocate":
			for _, line := range strings.Split(allocatedTemplate, "\n") {
				key, quoted, _ := strings.Cut(line, "=")
				if strings.TrimSpace(key) == "CSI_VALIDATION_CLAIM_UID" {
					value, err := strconv.Unquote(strings.TrimSpace(quoted))
					require.NoError(t, err)
					diskMarker = value
				}
			}
			return true, "42", 0
		case "one.image.info":
			state := 1
			if disabled.Load() {
				state = 3
			}
			return true, fmt.Sprintf(`<IMAGE><ID>42</ID><NAME>%s</NAME><STATE>%d</STATE><SIZE>2</SIZE><DATASTORE_ID>100</DATASTORE_ID><TEMPLATE><OWNER>csi.opennebula.io</OWNER><CSI_VALIDATION_CLAIM_UID>%s</CSI_VALIDATION_CLAIM_UID></TEMPLATE></IMAGE>`, name, state, diskMarker), 0
		default:
			t.Errorf("unexpected OpenNebula request %s", method)
			return false, "unexpected request", 0x800
		}
	}, func(method string, body []byte) {
		if method == "one.image.allocate" {
			allocatedTemplate = fixtureArgs(t, body)[1].String
		}
	})
	ctx := context.Background()
	selection := DatastoreSelectionConfig{Identifiers: []string{"100"}, Policy: DatastoreSelectionPolicyOrdered, AllowedTypes: []string{"local"}, ValidationClaimUID: uid, LimitBytes: 2 * sizeConversion}
	result, err := p.CreateVolume(ctx, name, 1100*1024, "csi.opennebula.io", false, "ext4", nil, selection)
	require.NoError(t, err)
	require.Equal(t, ptr.To(42), result.ImageID)
	require.NoError(t, p.VerifyValidationDisk(ctx, 42, 100, uid))
	require.Error(t, p.VerifyValidationDisk(ctx, 42, 100, "different-claim"))
	require.Error(t, p.VerifyValidationDisk(ctx, 7, 100, uid))
	require.Error(t, p.VerifyValidationDisk(ctx, 42, 101, uid))
	placement, capacity, err := p.InspectDiskForResponse(ctx, name, 42, &result.Datastore, nil, selection)
	require.NoError(t, err)
	require.Equal(t, 100, placement.ID)
	require.EqualValues(t, 2*sizeConversion, result.CapacityBytes)
	require.EqualValues(t, 2*sizeConversion, capacity)
	disabled.Store(true)
	_, _, err = p.InspectDiskForResponse(ctx, name, 42, &result.Datastore, nil, selection)
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.ErrorContains(t, err, "readiness is unverified")
}

func TestProvisioningRanksOnlyEligiblePreferredTopology(t *testing.T) {
	image := func(id, system int) string {
		row := fmt.Sprintf(admissionLocalDatastoreXML, id, fmt.Sprintf("ds-%d", id))
		topology := fmt.Sprintf("<TM_MAD>fs_lvm_ssh</TM_MAD><TEMPLATE><COMPATIBLE_SYS_DS>%d</COMPATIBLE_SYS_DS></TEMPLATE>", system)
		return strings.Replace(row, "<TM_MAD>local</TM_MAD>", topology, 1)
	}
	pool := "<DATASTORE_POOL>" + image(100, 0) + image(101, 104) + image(102, 104) +
		`<DATASTORE><ID>0</ID><NAME>system-zero</NAME><TYPE>SYSTEM</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD></DATASTORE>
		  <DATASTORE><ID>104</ID><NAME>system-104</NAME><TYPE>SYSTEM</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD></DATASTORE></DATASTORE_POOL>`
	for _, tc := range []struct {
		name                      string
		required, preferred, want []int
	}{
		{"preferred system moves both compatible candidates forward", []int{0, 104}, []int{104, 0}, []int{102, 101, 100}},
		{"explicit zero preference", []int{0, 104}, []int{0}, []int{100, 102, 101}},
		{"unverified preference falls back", []int{0, 104}, []int{200}, []int{100, 102, 101}},
		{"preference outside requisite cannot make a candidate eligible", []int{0}, []int{104}, []int{100}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				require.Equal(t, "one.datastorepool.info", method)
				return true, pool, 0
			})
			resolved, err := p.ResolveProvisioningDatastores(context.Background(), DatastoreSelectionConfig{
				Identifiers: []string{"100", "102", "101"}, AllowedTypes: []string{"local"}, Policy: DatastoreSelectionPolicyOrdered,
				RequiredSystemDatastores: tc.required, PreferredSystemDatastores: tc.preferred,
			})
			require.NoError(t, err)
			var actual []int
			for _, ds := range resolved {
				actual = append(actual, ds.ID)
			}
			require.Equal(t, tc.want, actual)
		})
	}
}
