package opennebula

import (
	"context"
	"encoding/xml"
	"fmt"
	"strconv"
	"strings"
	"testing"

	img "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/image"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fixtureParam struct {
	Int    int    `xml:"int"`
	I4     int    `xml:"i4"`
	I8     int    `xml:"i8"`
	String string `xml:"string"`
}

func fixtureArgs(t *testing.T, raw []byte) []fixtureParam {
	t.Helper()
	var call struct {
		Params []struct {
			Value fixtureParam `xml:"value"`
		} `xml:"params>param"`
	}
	require.NoError(t, xml.Unmarshal(raw, &call))
	out := []fixtureParam{}
	for _, p := range call.Params {
		out = append(out, p.Value)
	}
	return out
}
func (v fixtureParam) number() int { return v.Int + v.I4 + v.I8 }

func TestCloneLostAcknowledgementRestartAndCloneOfClone(t *testing.T) {
	for _, tc := range []struct {
		name            string
		lost            bool
		grownSourceSize int
	}{{"fresh", false, 128}, {"lost", true, 128}, {"lost and source grew", true, 256}} {
		t.Run(tc.name, func(t *testing.T) {
			// OpenNebula atomically copies source TEMPLATE during clone. No transient CLONING_ID is used.
			self := map[int]int{7: 7}
			sizes := map[int]int{7: 128}
			parent := map[int]int{}
			markers := map[int]int64{7: 134217728}
			var updates []int
			names := map[int]string{7: "source"}
			var args []fixtureParam
			mutations := 0
			next := 8
			lost := tc.lost
			attached := false
			imageXML := func(id int) string {
				state := 1
				if attached && id == 8 {
					state = 8
				}
				return fmt.Sprintf(`<IMAGE><ID>%d</ID><NAME>%s</NAME><STATE>%d</STATE><SIZE>%d</SIZE><DATASTORE_ID>100</DATASTORE_ID><PERSISTENT>1</PERSISTENT><TEMPLATE><OWNER>csi.opennebula.io</OWNER><CSI_IMAGE_ID>%d</CSI_IMAGE_ID><CSI_CLONE_SOURCE_IMAGE_ID>%d</CSI_CLONE_SOURCE_IMAGE_ID><CSI_REQUESTED_SIZE_BYTES>%d</CSI_REQUESTED_SIZE_BYTES></TEMPLATE></IMAGE>`, id, names[id], state, sizes[id], self[id], parent[id], markers[id])
			}
			// The original source has no parent.
			imageXMLValid := func(id int) string {
				return strings.ReplaceAll(imageXML(id), "<CSI_CLONE_SOURCE_IMAGE_ID>0</CSI_CLONE_SOURCE_IMAGE_ID>", "")
			}
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				switch method {
				case "one.imagepool.info":
					body := "<IMAGE_POOL>"
					for id := 7; id < next; id++ {
						body += imageXMLValid(id)
					}
					return true, body + "</IMAGE_POOL>", 0
				case "one.image.info":
					return true, imageXMLValid(args[1].number()), 0
				case "one.datastorepool.info":
					return true, `<DATASTORE_POOL><DATASTORE><ID>100</ID><NAME>default</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE><FREE_MB>128</FREE_MB><TOTAL_MB>20000</TOTAL_MB></DATASTORE></DATASTORE_POOL>`, 0
				case "one.image.clone":
					require.Equal(t, 100, args[3].number())
					src := args[1].number()
					id := next
					next++
					sizes[id] = sizes[src]
					self[id] = self[src]
					parent[id] = parent[src]
					markers[id] = markers[src]
					names[id] = args[2].String
					mutations++
					if lost {
						lost = false
						return false, "acknowledgement lost", 0x800
					}
					return true, strconv.Itoa(id), 0
				case "one.vm.info":
					require.True(t, attached)
					require.Equal(t, 11, args[1].number())
					return true, `<VM><ID>11</ID><NAME>node-test</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE><DISK><IMAGE_ID>8</IMAGE_ID><DISK_ID>2</DISK_ID><TARGET>vdb</TARGET><SIZE>128</SIZE></DISK></TEMPLATE></VM>`, 0
				case "one.image.update":
					id := args[1].number()
					updates = append(updates, id)
					require.Equal(t, 1, args[3].number())
					update := map[string]string{}
					for _, line := range strings.Split(strings.TrimSpace(args[2].String), "\n") {
						key, raw, ok := strings.Cut(line, "=")
						require.True(t, ok)
						value, err := strconv.Unquote(strings.TrimSpace(raw))
						require.NoError(t, err)
						update[strings.TrimSpace(key)] = value
					}
					expected := map[int]map[string]string{
						8: {"CSI_IMAGE_ID": "8", "CSI_CLONE_SOURCE_IMAGE_ID": "7", "CSI_REQUESTED_SIZE_BYTES": "134217728"},
						9: {"CSI_IMAGE_ID": "9", "CSI_CLONE_SOURCE_IMAGE_ID": "8", "CSI_REQUESTED_SIZE_BYTES": "134217728"},
					}
					require.Equal(t, expected[id], update)
					if value, ok := update["CSI_IMAGE_ID"]; ok {
						self[id], _ = strconv.Atoi(value)
					}
					if value, ok := update["CSI_CLONE_SOURCE_IMAGE_ID"]; ok {
						parent[id], _ = strconv.Atoi(value)
					}
					if value, ok := update["CSI_REQUESTED_SIZE_BYTES"]; ok {
						markers[id], _ = strconv.ParseInt(value, 10, 64)
					}
					return true, strconv.Itoa(id), 0
				default:
					t.Errorf("unexpected method %s", method)
					return false, "unexpected", 0x800
				}
			}, func(_ string, raw []byte) { args = fixtureArgs(t, raw) })
			selection := DatastoreSelectionConfig{Identifiers: []string{"100"}, AllowedTypes: []string{"local"}}
			tooLarge := selection
			tooLarge.RequiredBytes = 256 * 1024 * 1024
			_, err := p.CloneVolume(context.Background(), "child", "source", tooLarge)
			require.ErrorIs(t, err, ErrCloneCapacity)
			require.Zero(t, mutations)
			require.Empty(t, updates)
			selection.LimitBytes = 128 * 1024 * 1024
			result, err := p.CloneVolume(context.Background(), "child", "source", selection)
			if tc.lost {
				require.ErrorContains(t, err, "acknowledgement lost")
				attached = true
				require.ErrorContains(t, p.RestoreVolumeCapacity(context.Background(), "child", 11, 8), "clone capacity is not normalized")
				attached = false
			} else {
				require.NoError(t, err)
				require.EqualValues(t, 134217728, result.CapacityBytes)
			}
			require.Equal(t, 1, mutations)
			markers[7] = 268435456
			sizes[7] = tc.grownSourceSize
			restarted := *p
			result, err = restarted.CloneVolume(context.Background(), "child", "source", selection)
			require.NoError(t, err)
			require.True(t, result.Reused)
			require.EqualValues(t, 128*sizeConversion, result.CapacityBytes)
			require.Equal(t, 1, mutations)
			require.Equal(t, 7, parent[8])
			require.Equal(t, 8, self[8])
			require.EqualValues(t, 268435456, markers[7])
			require.EqualValues(t, 134217728, markers[8])
			attached = true
			require.NoError(t, restarted.RestoreVolumeCapacity(context.Background(), "child", 11, 8))
			attached = false
			require.Equal(t, []int{8}, updates)
			markers[8] = 268435456
			result, err = restarted.CloneVolume(context.Background(), "child", "source", selection)
			require.ErrorIs(t, err, ErrCloneCapacity)
			require.ErrorContains(t, err, "no independent target capacity proof for the requested range")
			require.Nil(t, result)
			unbounded := selection
			unbounded.LimitBytes = 0
			result, err = restarted.CloneVolume(context.Background(), "child", "source", unbounded)
			require.NoError(t, err)
			require.EqualValues(t, 134217728, result.CapacityBytes)
			require.EqualValues(t, 268435456, markers[8])
			require.Equal(t, []int{8}, updates)
			markers[8] = 134217728
			if tc.grownSourceSize == 256 {
				_, err = restarted.CloneVolume(context.Background(), "new-child", "source", selection)
				require.ErrorIs(t, err, ErrCloneCapacity)
				require.Equal(t, 1, mutations)
			}
			for _, invalidSize := range []int{64, 256} {
				sizes[8] = invalidSize
				bounded := selection
				bounded.RequiredBytes = 128 * sizeConversion
				_, err = restarted.CloneVolume(context.Background(), "child", "source", bounded)
				require.ErrorIs(t, err, ErrCloneCapacity)
				require.Equal(t, 1, mutations)
			}
			sizes[8] = 128
			_, err = restarted.CloneVolume(context.Background(), "grandchild", "child", selection)
			require.NoError(t, err)
			require.Equal(t, 2, mutations)
			require.Equal(t, 8, parent[9])
			require.Equal(t, 9, self[9])
		})
	}
}

func TestDiskCloneRejectsNegativeCapacityBounds(t *testing.T) {
	for _, tc := range []struct {
		name            string
		required, limit int64
	}{
		{"required", -1, 0},
		{"limit", 128 * sizeConversion, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				calls++
				return false, "unexpected " + method, 0x800
			})
			result, err := p.CloneVolume(context.Background(), "child", "source", DatastoreSelectionConfig{
				RequiredBytes: tc.required, LimitBytes: tc.limit,
			})
			require.Nil(t, result)
			require.Equal(t, codes.InvalidArgument, status.Code(err))
			require.Zero(t, calls)
		})
	}
}

func TestFreshCloneRejectsUnverifiedNativeSourceSize(t *testing.T) {
	const source = `<IMAGE><ID>7</ID><NAME>source</NAME><STATE>1</STATE><SIZE>128</SIZE><DATASTORE_ID>100</DATASTORE_ID><TEMPLATE><OWNER>csi.opennebula.io</OWNER><CSI_REQUESTED_SIZE_BYTES>268435456</CSI_REQUESTED_SIZE_BYTES></TEMPLATE></IMAGE>`
	for _, tc := range []struct {
		name, size string
		err        error
	}{
		{"missing", "", ErrConflictingAttachmentEvidence},
		{"malformed", "<SIZE>unknown</SIZE>", ErrConflictingAttachmentEvidence},
		{"nested", "<SIZE>128<other/></SIZE>", ErrConflictingAttachmentEvidence},
		{"zero", "<SIZE>0</SIZE>", ErrCloneCapacity},
		{"overflow", "<SIZE>8796093022208</SIZE>", ErrCloneCapacity},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads, writes := 0, 0
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				switch method {
				case "one.imagepool.info":
					return true, "<IMAGE_POOL>" + source + "</IMAGE_POOL>", 0
				case "one.image.info":
					reads++
					if reads == 1 {
						return true, source, 0
					}
					return true, strings.Replace(source, "<SIZE>128</SIZE>", tc.size, 1), 0
				case "one.datastorepool.info":
					return true, "<DATASTORE_POOL>" + fmt.Sprintf(admissionLocalDatastoreXML, 100, "default") + "</DATASTORE_POOL>", 0
				case "one.image.update", "one.image.clone":
					writes++
				}
				return false, "unexpected operation", 0x800
			})
			result, err := p.CloneVolume(context.Background(), "child", "source", DatastoreSelectionConfig{
				Identifiers: []string{"100"}, AllowedTypes: []string{"local"},
			})
			require.ErrorIs(t, err, tc.err)
			require.Nil(t, result)
			require.Zero(t, writes)
		})
	}
}

func TestFreshCloneRechecksCapacityAtDispatch(t *testing.T) {
	for _, scenario := range []string{
		"growth during normalization", "shrink during initial selection", "free space drops", "growth before fallback",
		"unconverged growth at admission", "unconverged growth during initial selection", "unconverged growth before fallback",
	} {
		t.Run(scenario, func(t *testing.T) {
			var args []fixtureParam
			var attempted []int
			size, reads := 128, 0
			unconverged := scenario == "unconverged growth at admission"
			normalized := scenario != "growth during normalization"
			image := func() string {
				self := ""
				if normalized {
					self = "<CSI_IMAGE_ID>7</CSI_IMAGE_ID>"
				}
				marker := ""
				if unconverged {
					marker = "<CSI_REQUESTED_SIZE_BYTES>268435456</CSI_REQUESTED_SIZE_BYTES>"
				}
				return fmt.Sprintf(`<IMAGE><ID>7</ID><NAME>source</NAME><STATE>1</STATE><SIZE>%d</SIZE><DATASTORE_ID>100</DATASTORE_ID><TEMPLATE><OWNER>csi.opennebula.io</OWNER>%s%s</TEMPLATE></IMAGE>`, size, self, marker)
			}
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				switch method {
				case "one.imagepool.info":
					return true, "<IMAGE_POOL>" + image() + "</IMAGE_POOL>", 0
				case "one.image.info":
					require.Equal(t, 7, args[1].number())
					return true, image(), 0
				case "one.image.update":
					require.False(t, normalized)
					normalized, size = true, 256
					return true, "7", 0
				case "one.datastorepool.info":
					reads++
					if reads == 1 && scenario == "shrink during initial selection" {
						size = 64
					}
					if reads == 1 && scenario == "unconverged growth during initial selection" {
						unconverged = true
					}
					destination := fmt.Sprintf(admissionLocalDatastoreXML, 100, "primary")
					if reads >= 2 && scenario == "free space drops" {
						destination = strings.Replace(destination, "<FREE_MB>10000</FREE_MB>", "<FREE_MB>64</FREE_MB>", 1)
					}
					return true, "<DATASTORE_POOL>" + destination + fmt.Sprintf(admissionLocalDatastoreXML, 101, "fallback") + "</DATASTORE_POOL>", 0
				case "one.image.clone":
					attempted = append(attempted, args[3].number())
					if scenario == "unconverged growth before fallback" {
						unconverged = true
					} else {
						size = 256
					}
					return false, "not enough free space", 0x800
				default:
					t.Errorf("unexpected operation %s", method)
					return false, "unexpected operation", 0x800
				}
			}, func(_ string, raw []byte) { args = fixtureArgs(t, raw) })
			selection := DatastoreSelectionConfig{
				Identifiers: []string{"100"}, AllowedTypes: []string{"local"}, Policy: DatastoreSelectionPolicyOrdered,
				RequiredBytes: 128 * 1024 * 1024, LimitBytes: 128 * 1024 * 1024,
			}
			if strings.HasSuffix(scenario, "before fallback") {
				selection.Identifiers = append(selection.Identifiers, "101")
			}
			_, err := p.CloneVolume(context.Background(), "child", "source", selection)
			if scenario == "free space drops" {
				require.True(t, IsDatastoreCapacityError(err), "%v", err)
			} else {
				require.ErrorIs(t, err, ErrCloneCapacity)
			}
			if strings.HasPrefix(scenario, "unconverged growth") {
				require.ErrorContains(t, err, "native capacity 134217728 bytes below its verified capacity marker of 268435456 bytes")
			}
			if strings.HasSuffix(scenario, "before fallback") {
				require.Equal(t, []int{100}, attempted)
			} else {
				require.Empty(t, attempted)
			}
		})
	}
}

func TestFreshCloneRechecksAuthorityAfterFinalSourceRead(t *testing.T) {
	const source = `<IMAGE><ID>7</ID><NAME>source</NAME><STATE>1</STATE><SIZE>128</SIZE><DATASTORE_ID>100</DATASTORE_ID><TEMPLATE><OWNER>csi.opennebula.io</OWNER><CSI_IMAGE_ID>7</CSI_IMAGE_ID></TEMPLATE></IMAGE>`
	sharedDefault := strings.Replace(fmt.Sprintf(cephFSCloneDatastoreXML, 301, 301), "<NAME>cephfs-301</NAME>", "<NAME>default</NAME>", 1)
	for _, attempt := range []string{"primary", "fallback"} {
		for _, authority := range []string{"inventory", "topology", "selector"} {
			t.Run(attempt+"/"+authority, func(t *testing.T) {
				var args []fixtureParam
				var attempted []int
				sourceReads := 0
				revoked := false
				p := lifecycleFixture(t, func(method string) (bool, string, int) {
					switch method {
					case "one.imagepool.info":
						return true, "<IMAGE_POOL>" + source + "</IMAGE_POOL>", 0
					case "one.image.info":
						sourceReads++
						if sourceReads == 3 && attempt == "primary" || len(attempted) == 1 && attempt == "fallback" {
							revoked = true
						}
						return true, source, 0
					case "one.datastorepool.info":
						fallback := fmt.Sprintf(admissionLocalDatastoreXML, 101, "default")
						if authority == "selector" && revoked {
							fallback = sharedDefault
						}
						return true, "<DATASTORE_POOL>" + fmt.Sprintf(admissionLocalDatastoreXML, 100, "primary") + fallback + "</DATASTORE_POOL>", 0
					case "one.image.clone":
						attempted = append(attempted, args[3].number())
						return false, "not enough free space", 0x800
					default:
						t.Errorf("unexpected operation %s", method)
						return false, "unexpected operation", 0x800
					}
				}, func(_ string, raw []byte) { args = fixtureArgs(t, raw) })
				denied := fmt.Errorf("%s authorization revoked during source read", authority)
				check := func() error {
					if revoked {
						return denied
					}
					return nil
				}
				selection := DatastoreSelectionConfig{
					Identifiers: []string{"100", "default"}, AllowedTypes: []string{"local", "cephfs"}, Policy: DatastoreSelectionPolicyOrdered,
				}
				switch authority {
				case "inventory":
					selection.Authorize = func(context.Context, ...int) error { return check() }
				case "topology":
					selection.RecheckSelectedTopology = func(context.Context) error { return check() }
				}
				result, err := p.CloneVolume(context.Background(), "child", "source", selection)
				require.Nil(t, result)
				if attempt == "fallback" {
					require.Equal(t, []int{100}, attempted)
				} else {
					require.Empty(t, attempted)
				}
				if authority == "selector" {
					require.Equal(t, codes.Unavailable, status.Code(err), "%v", err)
				} else {
					require.ErrorIs(t, err, denied)
				}
			})
		}
	}
}

func TestCloneProvenanceRejectsNameOnlyWithoutMutation(t *testing.T) {
	mutations := 0
	p := lifecycleFixture(t, func(string) (bool, string, int) { mutations++; return false, "unexpected", 0x800 })
	var target img.Image
	require.NoError(t, xml.Unmarshal([]byte(`<IMAGE><ID>8</ID><NAME>child</NAME><TEMPLATE><OWNER>csi.opennebula.io</OWNER></TEMPLATE></IMAGE>`), &target))
	err := p.verifyCloneTarget(context.Background(), &target, 0, nil)
	require.ErrorIs(t, err, ErrCloneConflict)
	require.Zero(t, mutations)
}

func TestCloneFinalReadbackRequiresLineageAndNativeCapacity(t *testing.T) {
	const source = `<IMAGE><ID>0</ID><NAME>source</NAME><STATE>1</STATE><SIZE>128</SIZE><DATASTORE_ID>100</DATASTORE_ID><TEMPLATE><OWNER>csi.opennebula.io</OWNER><CSI_IMAGE_ID>0</CSI_IMAGE_ID></TEMPLATE></IMAGE>`
	const target = `<IMAGE><ID>8</ID><NAME>child</NAME><STATE>1</STATE><SIZE>128</SIZE><DATASTORE_ID>100</DATASTORE_ID><TEMPLATE><OWNER>csi.opennebula.io</OWNER><CSI_IMAGE_ID>8</CSI_IMAGE_ID><CSI_CLONE_SOURCE_IMAGE_ID>0</CSI_CLONE_SOURCE_IMAGE_ID></TEMPLATE></IMAGE>`
	for _, existing := range []bool{false, true} {
		for _, tc := range []struct {
			name, old, replacement string
			success                bool
			requiredMiB            int64
			ambiguous              bool
		}{
			{name: "explicit zero parent", success: true},
			{name: "marker exceeds native and requested upper bound", ambiguous: true},
			{name: "legacy marker alone fits larger request", requiredMiB: 256, ambiguous: true},
			{name: "native capacity proves larger request", old: "<SIZE>128</SIZE>", replacement: "<SIZE>256</SIZE>", requiredMiB: 256, success: true},
			{name: "missing size", old: "<SIZE>128</SIZE>"},
			{name: "empty size", old: "<SIZE>128</SIZE>", replacement: "<SIZE/>"},
			{name: "zero size", old: "<SIZE>128</SIZE>", replacement: "<SIZE>0</SIZE>"},
			{name: "undersized", old: "<SIZE>128</SIZE>", replacement: "<SIZE>64</SIZE>"},
			{name: "overflow", old: "<SIZE>128</SIZE>", replacement: "<SIZE>8796093022208</SIZE>"},
			{name: "missing parent", old: "<CSI_CLONE_SOURCE_IMAGE_ID>0</CSI_CLONE_SOURCE_IMAGE_ID>"},
			{name: "missing self", old: "<CSI_IMAGE_ID>8</CSI_IMAGE_ID>"},
			{name: "missing owner", old: "<OWNER>csi.opennebula.io</OWNER>"},
			{name: "different owner", old: "<OWNER>csi.opennebula.io</OWNER>", replacement: "<OWNER>operator</OWNER>"},
		} {
			if !existing && tc.requiredMiB > 128 {
				continue
			}
			t.Run(fmt.Sprintf("existing=%t/%s", existing, tc.name), func(t *testing.T) {
				var args []fixtureParam
				clones, targetReads := 0, 0
				p := lifecycleFixture(t, func(method string) (bool, string, int) {
					switch method {
					case "one.imagepool.info":
						body := source
						if existing {
							body += target
						}
						return true, "<IMAGE_POOL>" + body + "</IMAGE_POOL>", 0
					case "one.image.info":
						if args[1].number() == 0 {
							return true, source, 0
						}
						require.Equal(t, 8, args[1].number())
						targetReads++
						if targetReads == 3 {
							observed := target
							if tc.ambiguous {
								observed = strings.Replace(target, "</TEMPLATE>", "<CSI_REQUESTED_SIZE_BYTES>268435456</CSI_REQUESTED_SIZE_BYTES></TEMPLATE>", 1)
							}
							return true, strings.Replace(observed, tc.old, tc.replacement, 1), 0
						}
						return true, target, 0
					case "one.datastorepool.info":
						return true, "<DATASTORE_POOL>" + fmt.Sprintf(admissionLocalDatastoreXML, 100, "default") + "</DATASTORE_POOL>", 0
					case "one.image.clone":
						require.Zero(t, args[1].number())
						clones++
						return true, "8", 0
					default:
						t.Errorf("unexpected operation %s", method)
						return false, "unexpected", 0x800
					}
				}, func(_ string, raw []byte) { args = fixtureArgs(t, raw) })
				requested := max(128, tc.requiredMiB) * 1024 * 1024
				selection := DatastoreSelectionConfig{Identifiers: []string{"100"}, AllowedTypes: []string{"local"}, RequiredBytes: requested, LimitBytes: requested}
				result, err := p.CloneVolume(context.Background(), "child", "source", selection)
				require.Equal(t, 3, targetReads)
				if existing {
					require.Zero(t, clones)
				} else {
					require.Equal(t, 1, clones)
				}
				if tc.success {
					require.NoError(t, err)
					require.Equal(t, requested, result.CapacityBytes)
				} else {
					require.Error(t, err)
					require.Nil(t, result)
					if tc.ambiguous {
						require.ErrorIs(t, err, ErrCloneCapacity)
						require.ErrorContains(t, err, "legacy marker of 268435456 bytes has no independent target capacity proof")
					}
				}
			})
		}
	}
}

func TestCloneFreshTargetCapacityReadback(t *testing.T) {
	for _, capacity := range []int{64, 128, 256} {
		t.Run(fmt.Sprint(capacity), func(t *testing.T) {
			cloned := false
			source := `<IMAGE><ID>7</ID><NAME>source</NAME><STATE>1</STATE><SIZE>128</SIZE><DATASTORE_ID>100</DATASTORE_ID><TEMPLATE><OWNER>csi.opennebula.io</OWNER><CSI_IMAGE_ID>7</CSI_IMAGE_ID></TEMPLATE></IMAGE>`
			target := fmt.Sprintf(`<IMAGE><ID>8</ID><NAME>child</NAME><STATE>1</STATE><SIZE>%d</SIZE><DATASTORE_ID>100</DATASTORE_ID><TEMPLATE><OWNER>csi.opennebula.io</OWNER><CSI_IMAGE_ID>8</CSI_IMAGE_ID><CSI_CLONE_SOURCE_IMAGE_ID>7</CSI_CLONE_SOURCE_IMAGE_ID></TEMPLATE></IMAGE>`, capacity)
			var args []fixtureParam
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				switch method {
				case "one.imagepool.info":
					body := source
					if cloned {
						body += target
					}
					return true, "<IMAGE_POOL>" + body + "</IMAGE_POOL>", 0
				case "one.image.info":
					if args[1].number() == 7 {
						return true, source, 0
					}
					return true, target, 0
				case "one.datastorepool.info":
					return true, `<DATASTORE_POOL><DATASTORE><ID>100</ID><NAME>default</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE><FREE_MB>10000</FREE_MB><TOTAL_MB>20000</TOTAL_MB></DATASTORE></DATASTORE_POOL>`, 0
				case "one.image.clone":
					cloned = true
					return true, "8", 0
				default:
					t.Errorf("unexpected method %s", method)
					return false, "unexpected", 0x800
				}
			}, func(_ string, raw []byte) { args = fixtureArgs(t, raw) })
			selection := DatastoreSelectionConfig{Identifiers: []string{"100"}, AllowedTypes: []string{"local"}, RequiredBytes: 128 * sizeConversion, LimitBytes: 128 * sizeConversion}
			result, err := p.CloneVolume(context.Background(), "child", "source", selection)
			if capacity == 128 {
				require.NoError(t, err)
				require.EqualValues(t, 128*sizeConversion, result.CapacityBytes)
			} else {
				require.ErrorIs(t, err, ErrCloneCapacity)
				require.Nil(t, result)
			}
			require.True(t, cloned)
		})
	}
}
