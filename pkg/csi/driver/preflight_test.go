package driver

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	datastoreSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/datastore"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	testingexec "k8s.io/utils/exec/testing"
)

func TestParseSecretRefsCSV(t *testing.T) {
	refs, err := ParseSecretRefsCSV("storage/cephfs-node,omni/cephfs-admin")
	assert.NoError(t, err)
	assert.Equal(t, []SecretRef{
		{Namespace: "storage", Name: "cephfs-node"},
		{Namespace: "omni", Name: "cephfs-admin"},
	}, refs)
}

func TestParseSecretRefsCSVRejectsInvalidValue(t *testing.T) {
	_, err := ParseSecretRefsCSV("missing-namespace")
	assert.Error(t, err)
}

func TestRunPreflightCommandOutputsJSONFailure(t *testing.T) {
	cfg := config.LoadConfiguration()
	cfg.OverrideVal(config.OpenNebulaRPCEndpointVar, "")
	cfg.OverrideVal(config.OpenNebulaCredentialsVar, "")

	var buf bytes.Buffer
	err := RunPreflightCommand(context.Background(), cfg, nil, PreflightOptions{}, "json", &buf)
	assert.Error(t, err)
	assert.Contains(t, buf.String(), "\"passed\": false")
	assert.Contains(t, buf.String(), "\"check\": \"opennebula_auth\"")
}

func TestRunPreflightCommandOutputsText(t *testing.T) {
	cfg := config.LoadConfiguration()
	cfg.OverrideVal(config.OpenNebulaRPCEndpointVar, "")
	cfg.OverrideVal(config.OpenNebulaCredentialsVar, "")

	var buf bytes.Buffer
	err := RunPreflightCommand(context.Background(), cfg, nil, PreflightOptions{}, "text", &buf)
	assert.Error(t, err)
	assert.True(t, strings.Contains(buf.String(), "[FAIL] opennebula_auth"))
}

func TestCheckLocalImmediateBindingWarnsForLocalImmediate(t *testing.T) {
	cfg := config.LoadConfiguration()
	cfg.OverrideVal(config.PreflightLocalImmediateBindingPolicyVar, "warn")
	client := fake.NewSimpleClientset(&storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "local-immediate"},
		Provisioner: DefaultDriverName,
		Parameters: map[string]string{
			storageClassParamDatastoreIDs: "100",
		},
	})

	runner := NewPreflightRunner(cfg, &testingexec.FakeExec{
		LookPathFunc: func(path string) (string, error) {
			return path, nil
		},
	}, PreflightOptions{})
	_, checks := runPreflightStorageClassAudit(runner, client, []datastoreSchema.Datastore{
		{ID: 100, Name: "local-ds", DSMad: "fs", TMMad: "local", StateRaw: 0, Type: "IMAGE"},
	})

	assert.Equal(t, "warn", checks["local_immediate_binding"].Outcome)
	assert.Contains(t, checks["local_immediate_binding"].Message, "local-immediate")
}

func TestCheckLocalImmediateBindingFailsWhenPolicyRequiresIt(t *testing.T) {
	mode := storagev1.VolumeBindingImmediate
	cfg := config.LoadConfiguration()
	cfg.OverrideVal(config.PreflightLocalImmediateBindingPolicyVar, "fail")
	client := fake.NewSimpleClientset(&storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "local-immediate"},
		Provisioner: DefaultDriverName,
		Parameters: map[string]string{
			storageClassParamDatastoreIDs: "100",
		},
		VolumeBindingMode: &mode,
	})

	runner := NewPreflightRunner(cfg, nil, PreflightOptions{})
	_, checks := runPreflightStorageClassAudit(runner, client, []datastoreSchema.Datastore{
		{ID: 100, Name: "local-ds", DSMad: "fs", TMMad: "local", StateRaw: 0, Type: "IMAGE"},
	})

	assert.Equal(t, "fail", checks["local_immediate_binding"].Outcome)
	assert.Contains(t, checks["local_immediate_binding"].Message, "Immediate")
}

func TestCheckLocalImmediateBindingPassesForWaitForFirstConsumer(t *testing.T) {
	mode := storagev1.VolumeBindingWaitForFirstConsumer
	cfg := config.LoadConfiguration()
	client := fake.NewSimpleClientset(&storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "local-wffc"},
		Provisioner: DefaultDriverName,
		Parameters: map[string]string{
			storageClassParamDatastoreIDs: "100",
		},
		VolumeBindingMode: &mode,
	})

	runner := NewPreflightRunner(cfg, nil, PreflightOptions{})
	_, checks := runPreflightStorageClassAudit(runner, client, []datastoreSchema.Datastore{
		{ID: 100, Name: "local-ds", DSMad: "fs", TMMad: "local", StateRaw: 0, Type: "IMAGE"},
	})

	assert.Equal(t, "pass", checks["local_immediate_binding"].Outcome)
	assert.Contains(t, checks["local_immediate_binding"].Message, "no local-backed StorageClasses")
}

func TestInspectStorageClassesIncludesWarnings(t *testing.T) {
	cfg := config.LoadConfiguration()
	immediate := storagev1.VolumeBindingImmediate
	client := fake.NewSimpleClientset(&storagev1.StorageClass{
		ObjectMeta:           metav1.ObjectMeta{Name: "local-immediate"},
		Provisioner:          DefaultDriverName,
		Parameters:           map[string]string{storageClassParamDatastoreIDs: "100"},
		VolumeBindingMode:    &immediate,
		AllowVolumeExpansion: boolPtrPreflight(false),
	})

	runner := NewPreflightRunner(cfg, nil, PreflightOptions{})
	summaries, _ := runPreflightStorageClassAudit(runner, client, []datastoreSchema.Datastore{
		{ID: 100, Name: "local-ds", DSMad: "fs", TMMad: "local", StateRaw: 0, Type: "IMAGE"},
	})

	assert.Len(t, summaries, 1)
	assert.Equal(t, "local", summaries[0].Backend)
	assert.NotEmpty(t, summaries[0].Warnings)
}

func TestInspectStorageClassesWarnsOnMixedBackends(t *testing.T) {
	cfg := config.LoadConfiguration()
	client := fake.NewSimpleClientset(&storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "mixed"},
		Provisioner: DefaultDriverName,
		Parameters: map[string]string{
			storageClassParamDatastoreIDs: "100,300",
		},
	})

	runner := NewPreflightRunner(cfg, nil, PreflightOptions{})
	summaries, _ := runPreflightStorageClassAudit(runner, client, []datastoreSchema.Datastore{
		newPreflightDatastore(100, "local-a", "fs", "local", "IMAGE", nil),
		newPreflightDatastore(300, "cephfs-a", "fs", "shared", "FILE", map[string]string{
			"SPARKAI_CSI_SHARE_BACKEND":          "cephfs",
			"SPARKAI_CSI_CEPHFS_FS_NAME":         "cephfs-prod",
			"SPARKAI_CSI_CEPHFS_ROOT_PATH":       "/kubernetes",
			"SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP": "csi",
			"CEPH_HOST":                          "mon1,mon2",
		}),
	})

	assert.Len(t, summaries, 1)
	assert.Equal(t, "mixed", summaries[0].Backend)
	assert.Equal(t, "unverified", summaries[0].ValidationSupport)
	assert.Contains(t, summaries[0].Warnings, "storage class mixes CephFS and disk datastores; use separate StorageClasses per backend")
}

func TestPreflightReportsStorageClassValidationSupport(t *testing.T) {
	cephFS := map[string]string{
		"SPARKAI_CSI_SHARE_BACKEND":          "cephfs",
		"SPARKAI_CSI_CEPHFS_FS_NAME":         "cephfs-prod",
		"SPARKAI_CSI_CEPHFS_ROOT_PATH":       "/kubernetes",
		"SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP": "csi",
		"CEPH_HOST":                          "mon1,mon2",
	}
	for _, tc := range []struct {
		name, selector, parameter, value, backend, verdict string
		delayed                                            bool
	}{
		{"verified disk", "100", "", "", "local", "manual", false},
		{"disk without verified system datastore", "101", "", "", "local", "unverified", false},
		{"supported disk policy", "100", storageClassParamDatastoreSelectionPolicy, " ORDERED ", "local", "manual", false},
		{"unsupported disk policy", "100", storageClassParamDatastoreSelectionPolicy, "ordred", "local", "unverified", false},
		{"unsupported CephFS policy", "300", storageClassParamDatastoreSelectionPolicy, "ordred", "cephfs", "inventory-fio-disabled", false},
		{"delayed disk", "100", "", "", "local", "unverified", true},
		{"implicit disk", "", "", "", "local", "unverified", false},
		{"disk alias", "default", "", "", "local", "unverified", false},
		{"unresolved", "999", "", "", "unknown", "unverified", false},
		{"multiple disks", "100,101", "", "", "local", "unverified", false},
		{"mixed", "100,300", "", "", "mixed", "unverified", false},
		{"all CephFS", "300,301", "", "", "cephfs", "inventory-fio-disabled", true},
		{"explicit CephFS unresolved", "999", "driver", "cephfs", "cephfs", "inventory-fio-disabled", false},
		{"explicit CephFS mixed", "100,300", "driver", "CephFS", "mixed", "inventory-fio-disabled", false},
		{"CephFS path unresolved", "999", "sharedFilesystemPath", "/application", "unknown", "inventory-fio-disabled", false},
		{"CephFS group unresolved", "999", "sharedFilesystemSubvolumeGroup", "application", "unknown", "inventory-fio-disabled", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config.LoadConfiguration()
			cfg.OverrideVal(config.DefaultDatastoresVar, "100")
			parameters := map[string]string{storageClassParamDatastoreIDs: tc.selector}
			if tc.parameter != "" {
				parameters[tc.parameter] = tc.value
			}
			live := &storagev1.StorageClass{
				ObjectMeta: metav1.ObjectMeta{Name: "validation-class"}, Provisioner: DefaultDriverName,
				Parameters: parameters,
			}
			if tc.delayed {
				mode := storagev1.VolumeBindingWaitForFirstConsumer
				live.VolumeBindingMode = &mode
			}
			pending := live.DeepCopy()
			pending.Name = "pending-validation-class"
			client := fake.NewSimpleClientset(live)
			runner := NewPreflightRunner(cfg, nil, PreflightOptions{
				RequirePendingStorageClasses: true, PendingStorageClassesConfigured: true,
				PendingStorageClasses: []storagev1.StorageClass{*pending},
			})
			summaries, checks := runPreflightStorageClassAudit(runner, client, []datastoreSchema.Datastore{
				newPreflightDatastore(100, "default", "fs", "local", "IMAGE", map[string]string{"COMPATIBLE_SYS_DS": "104"}),
				newPreflightDatastore(101, "other", "fs", "local", "IMAGE", map[string]string{"COMPATIBLE_SYS_DS": "105"}),
				newPreflightDatastore(104, "system", "", "ssh", "SYSTEM", nil),
				newPreflightDatastore(300, "cephfs-a", "fs", "shared", "FILE", cephFS),
				newPreflightDatastore(301, "cephfs-b", "fs", "shared", "FILE", cephFS),
			})
			require.Equal(t, "pass", checks["storageclass_audit"].Outcome)
			if tc.value == "ordred" {
				check := checks["storageclass_datastore_resolution"]
				require.Equal(t, "fail", check.Outcome)
				require.Contains(t, check.Message, "unsupported datastore selection policy")
				require.Contains(t, check.Message, "validation-class")
				require.Contains(t, check.Message, "pending-validation-class")
			}
			report := PreflightReport{Passed: true, StorageClasses: summaries}
			var out bytes.Buffer
			require.NoError(t, writePreflightReport(report, "json", &out))
			var decoded PreflightReport
			require.NoError(t, json.Unmarshal(out.Bytes(), &decoded))
			require.Len(t, decoded.StorageClasses, 2)
			require.False(t, decoded.StorageClasses[0].Pending)
			require.True(t, decoded.StorageClasses[1].Pending)
			for _, summary := range decoded.StorageClasses {
				require.Equal(t, tc.verdict, summary.ValidationSupport)
				require.Equal(t, tc.backend, summary.Backend)
				if tc.value == "ordred" {
					require.Contains(t, summary.Warnings, "unsupported datastore selection policy")
				}
			}
			out.Reset()
			require.NoError(t, writePreflightReport(report, "text", &out))
			lines := strings.Split(strings.TrimSpace(out.String()), "\n")
			require.Len(t, lines, 3)
			for _, line := range lines[1:] {
				fields := strings.Fields(line)
				require.Contains(t, fields, "validation="+tc.verdict)
				require.Contains(t, fields, "backend="+tc.backend)
			}
		})
	}
}

func TestInspectStorageClassesUsesStandardCephFSSecretRefs(t *testing.T) {
	cfg := config.LoadConfiguration()
	allowExpansion := true
	client := fake.NewSimpleClientset(&storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "cephfs"},
		Provisioner: DefaultDriverName,
		Parameters: map[string]string{
			storageClassParamDatastoreIDs:                           "300",
			"sharedFilesystemSubvolumeGroup":                        "csi",
			"csi.storage.k8s.io/provisioner-secret-name":            "cephfs-provisioner",
			"csi.storage.k8s.io/provisioner-secret-namespace":       "kube-system",
			"csi.storage.k8s.io/node-stage-secret-name":             "cephfs-node-stage",
			"csi.storage.k8s.io/node-stage-secret-namespace":        "kube-system",
			"csi.storage.k8s.io/controller-expand-secret-name":      "cephfs-provisioner",
			"csi.storage.k8s.io/controller-expand-secret-namespace": "kube-system",
		},
		AllowVolumeExpansion: &allowExpansion,
	})

	runner := NewPreflightRunner(cfg, nil, PreflightOptions{})
	summaries, _ := runPreflightStorageClassAudit(runner, client, []datastoreSchema.Datastore{
		newPreflightDatastore(300, "cephfs-a", "fs", "shared", "FILE", map[string]string{
			"SPARKAI_CSI_SHARE_BACKEND":          "cephfs",
			"SPARKAI_CSI_CEPHFS_FS_NAME":         "cephfs-prod",
			"SPARKAI_CSI_CEPHFS_ROOT_PATH":       "/kubernetes",
			"SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP": "csi",
			"CEPH_HOST":                          "mon1,mon2",
		}),
	})

	assert.Len(t, summaries, 1)
	assert.Equal(t, "cephfs", summaries[0].Backend)
	assert.Equal(t, "inventory-fio-disabled", summaries[0].ValidationSupport)
	assert.NotContains(t, summaries[0].Warnings, "cephfs provisioner secret refs incomplete")
	assert.NotContains(t, summaries[0].Warnings, "cephfs node-stage secret refs incomplete")
	assert.NotContains(t, summaries[0].Warnings, "cephfs controller-expand secret refs incomplete")
}

func TestInspectStorageClassesWarnsWhenKernelCephFSMounterIsUnsupported(t *testing.T) {
	cfg := config.LoadConfiguration()
	client := fake.NewSimpleClientset(&storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "cephfs-kernel"},
		Provisioner: DefaultDriverName,
		Parameters: map[string]string{
			storageClassParamDatastoreIDs:                     "300",
			storageClassParamCephFSMounter:                    "kernel",
			"sharedFilesystemSubvolumeGroup":                  "csi",
			"csi.storage.k8s.io/provisioner-secret-name":      "cephfs-provisioner",
			"csi.storage.k8s.io/provisioner-secret-namespace": "kube-system",
			"csi.storage.k8s.io/node-stage-secret-name":       "cephfs-node-stage",
			"csi.storage.k8s.io/node-stage-secret-namespace":  "kube-system",
		},
	})

	originalProcFilesystems := sharedFilesystemProcFilesystemsPath
	tempProc := filepath.Join(t.TempDir(), "filesystems")
	assert.NoError(t, os.WriteFile(tempProc, []byte("nodev\text4\n"), 0o644))
	sharedFilesystemProcFilesystemsPath = tempProc
	t.Cleanup(func() {
		sharedFilesystemProcFilesystemsPath = originalProcFilesystems
	})

	runner := NewPreflightRunner(cfg, nil, PreflightOptions{})
	summaries, _ := runPreflightStorageClassAudit(runner, client, []datastoreSchema.Datastore{
		newPreflightDatastore(300, "cephfs-a", "fs", "shared", "FILE", map[string]string{
			"SPARKAI_CSI_SHARE_BACKEND":          "cephfs",
			"SPARKAI_CSI_CEPHFS_FS_NAME":         "cephfs-prod",
			"SPARKAI_CSI_CEPHFS_ROOT_PATH":       "/kubernetes",
			"SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP": "csi",
			"CEPH_HOST":                          "mon1,mon2",
		}),
	})

	assert.Len(t, summaries, 1)
	assert.Equal(t, "kernel", summaries[0].Mounter)
	assert.Contains(t, summaries[0].Warnings, "cephfs kernel mounts requested but feature gate cephfsKernelMounts is disabled")
	assert.NotEmpty(t, summaries[0].Warnings)
}

func boolPtrPreflight(value bool) *bool {
	return &value
}

func newPreflightDatastore(id int, name, dsMad, tmMad, datastoreType string, attrs map[string]string) datastoreSchema.Datastore {
	tpl := datastoreSchema.NewTemplate()
	for key, value := range attrs {
		tpl.AddPair(key, value)
	}

	return datastoreSchema.Datastore{
		ID:       id,
		Name:     name,
		DSMad:    dsMad,
		TMMad:    tmMad,
		Type:     datastoreType,
		StateRaw: 0,
		Template: *tpl,
	}
}

func runPreflightStorageClassAudit(runner *PreflightRunner, client kubernetes.Interface, pool []datastoreSchema.Datastore) ([]PreflightStorageClassSummary, map[string]PreflightCheckResult) {
	checks := map[string]PreflightCheckResult{}
	resolve := func(selection opennebula.DatastoreSelectionConfig) ([]opennebula.Datastore, error) {
		return opennebula.ResolveDatastores(pool, selection)
	}
	summaries := runner.auditStorageClasses(context.Background(), client, resolve, resolve, func(check, outcome, message string) {
		checks[check] = PreflightCheckResult{Check: check, Outcome: outcome, Message: message}
	})
	return summaries, checks
}
