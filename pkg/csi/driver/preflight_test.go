package driver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	datastoreSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/datastore"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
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
	summaries := runner.auditStorageClasses(context.Background(), client, nil, resolve, resolve, func(check, outcome, message string) {
		checks[check] = PreflightCheckResult{Check: check, Outcome: outcome, Message: message}
	})
	return summaries, checks
}

func TestPreflightRunnerRunEndToEndAndCustomDriverName(t *testing.T) {
	oneServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		text := string(body)
		w.Header().Set("Content-Type", "text/xml")
		switch {
		case strings.Contains(text, "one.system.version"):
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><methodResponse><params><param><value><array><data><value><boolean>1</boolean></value><value><string>7.4.2</string></value><value><int>0</int></value></data></array></value></param></params></methodResponse>`))
		case strings.Contains(text, "one.datastorepool.info"):
			poolXML := `<DATASTORE_POOL><DATASTORE><ID>100</ID><UID>0</UID><GID>0</GID><UNAME>oneadmin</UNAME><GNAME>oneadmin</GNAME><NAME>local-ds</NAME><PERMISSIONS><OWNER_U>1</OWNER_U><OWNER_M>1</OWNER_M><OWNER_A>0</OWNER_A><GROUP_U>1</GROUP_U><GROUP_M>0</GROUP_M><GROUP_A>0</GROUP_A><OTHER_U>0</OTHER_U><OTHER_M>0</OTHER_M><OTHER_A>0</OTHER_A></PERMISSIONS><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><BASE_PATH>/var/lib/one//datastores/100</BASE_PATH><TYPE>0</TYPE><DISK_TYPE>0</DISK_TYPE><STATE>0</STATE><CLUSTERS><ID>0</ID></CLUSTERS><TOTAL_MB>10240</TOTAL_MB><FREE_MB>8192</FREE_MB><USED_MB>2048</USED_MB><TEMPLATE><DS_MAD><![CDATA[fs]]></DS_MAD><TM_MAD><![CDATA[local]]></TM_MAD><TYPE><![CDATA[IMAGE_DS]]></TYPE></TEMPLATE></DATASTORE></DATASTORE_POOL>`
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><methodResponse><params><param><value><array><data><value><boolean>1</boolean></value><value><string>` + strings.ReplaceAll(strings.ReplaceAll(poolXML, "<", "&lt;"), ">", "&gt;") + `</string></value><value><int>0</int></value></data></array></value></param></params></methodResponse>`))
		default:
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><methodResponse><params><param><value><array><data><value><boolean>0</boolean></value><value><string>unsupported</string></value><value><int>1</int></value></data></array></value></param></params></methodResponse>`))
		}
	}))
	t.Cleanup(oneServer.Close)

	kubeClient := fake.NewSimpleClientset(
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "cephfs-secret", Namespace: "kube-system"}},
		&storagev1.StorageClass{
			ObjectMeta:        metav1.ObjectMeta{Name: "custom-local"},
			Provisioner:       "custom.opennebula.io",
			VolumeBindingMode: func() *storagev1.VolumeBindingMode { m := storagev1.VolumeBindingWaitForFirstConsumer; return &m }(),
			Parameters:        map[string]string{storageClassParamDatastoreIDs: "100"},
		},
	)
	kubeClient.Resources = []*metav1.APIResourceList{
		{
			GroupVersion: "snapshot.storage.k8s.io/v1",
			APIResources: []metav1.APIResource{{Name: "volumesnapshots"}, {Name: "volumesnapshotcontents"}},
		},
	}

	origKubeClients := preflightKubeClients
	preflightKubeClients = func() (kubernetes.Interface, discovery.DiscoveryInterface, error) {
		return kubeClient, kubeClient.Discovery(), nil
	}
	t.Cleanup(func() { preflightKubeClients = origKubeClients })

	cfg := config.LoadConfiguration()
	cfg.OverrideVal(config.OpenNebulaRPCEndpointVar, oneServer.URL)
	cfg.OverrideVal(config.OpenNebulaCredentialsVar, "oneadmin:password")
	cfg.OverrideVal(config.DefaultDatastoresVar, "100")

	runner := NewPreflightRunner(cfg, &testingexec.FakeExec{
		LookPathFunc: func(path string) (string, error) { return path, nil },
	}, PreflightOptions{
		DriverName:               "custom.opennebula.io",
		Datastores:               []string{"100"},
		NodeStageSecretRefs:      []SecretRef{{Namespace: "kube-system", Name: "cephfs-secret"}},
		RequireSnapshotCRDs:      true,
		RequireServiceMonitorCRD: true,
	})
	report := runner.Run(context.Background())
	require.False(t, report.Passed, "missing servicemonitor CRD should fail")
	require.Len(t, report.StorageClasses, 1)
	require.Equal(t, "custom-local", report.StorageClasses[0].Name)

	kubeClient.Resources = append(kubeClient.Resources, &metav1.APIResourceList{
		GroupVersion: "monitoring.coreos.com/v1",
		APIResources: []metav1.APIResource{{Name: "servicemonitors"}},
	})
	report = runner.Run(context.Background())
	require.True(t, report.Passed, "all preflight checks should pass: %+v", report.Results)
}

func TestPreflightVMVirtioSCSIReadinessAndDiscardValidation(t *testing.T) {
	for _, tc := range []struct {
		name          string
		guardMode     string
		vmTemplate    string
		scParams      map[string]string
		expectOutcome string
		expectPassed  bool
	}{
		{
			name:          "compliant q35 node passes",
			guardMode:     "strict",
			vmTemplate:    `<OS><MACHINE>q35</MACHINE><SD_DISK_BUS>scsi</SD_DISK_BUS></OS><FEATURES><VIRTIO_SCSI_QUEUES>auto</VIRTIO_SCSI_QUEUES></FEATURES>`,
			scParams:      map[string]string{storageClassParamDatastoreIDs: "100", "devPrefix": "sd", "discard": "unmap"},
			expectOutcome: "pass",
			expectPassed:  true,
		},
		{
			name:          "non-compliant q35 node warns in warn mode",
			guardMode:     "warn",
			vmTemplate:    `<OS><MACHINE>q35</MACHINE></OS>`,
			scParams:      map[string]string{storageClassParamDatastoreIDs: "100", "devPrefix": "sd"},
			expectOutcome: "warn",
			expectPassed:  true,
		},
		{
			name:          "non-compliant q35 node fails in strict mode with sd class",
			guardMode:     "strict",
			vmTemplate:    `<OS><MACHINE>q35</MACHINE></OS>`,
			scParams:      map[string]string{storageClassParamDatastoreIDs: "100", "devPrefix": "sd"},
			expectOutcome: "fail",
			expectPassed:  false,
		},
		{
			name:          "invalid discard parameter fails preflight",
			guardMode:     "warn",
			vmTemplate:    `<OS><MACHINE>q35</MACHINE><SD_DISK_BUS>scsi</SD_DISK_BUS></OS><FEATURES><VIRTIO_SCSI_QUEUES>auto</VIRTIO_SCSI_QUEUES></FEATURES>`,
			scParams:      map[string]string{storageClassParamDatastoreIDs: "100", "discard": "invalid"},
			expectOutcome: "pass",
			expectPassed:  false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vmPoolXML := fmt.Sprintf(`<VM_POOL><VM><ID>574</ID><NAME>worker-1</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE>%s</TEMPLATE></VM></VM_POOL>`, tc.vmTemplate)
			esc := func(s string) string {
				return strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;").Replace(s)
			}
			oneServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				text := string(body)
				w.Header().Set("Content-Type", "text/xml")
				switch {
				case strings.Contains(text, "one.system.version"):
					_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><methodResponse><params><param><value><array><data><value><boolean>1</boolean></value><value><string>7.4.2</string></value><value><int>0</int></value></data></array></value></param></params></methodResponse>`))
				case strings.Contains(text, "one.datastorepool.info"):
					dsPool := `<DATASTORE_POOL><DATASTORE><ID>100</ID><NAME>local-ds</NAME><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><TYPE>0</TYPE><STATE>0</STATE><FREE_MB>8192</FREE_MB><TEMPLATE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><TYPE>IMAGE_DS</TYPE></TEMPLATE></DATASTORE></DATASTORE_POOL>`
					_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><methodResponse><params><param><value><array><data><value><boolean>1</boolean></value><value><string>` + esc(dsPool) + `</string></value><value><int>0</int></value></data></array></value></param></params></methodResponse>`))
				case strings.Contains(text, "one.vmpool.infoextended"):
					_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><methodResponse><params><param><value><array><data><value><boolean>1</boolean></value><value><string>` + esc(vmPoolXML) + `</string></value><value><int>0</int></value></data></array></value></param></params></methodResponse>`))
				default:
					_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><methodResponse><params><param><value><array><data><value><boolean>0</boolean></value><value><string>unsupported</string></value><value><int>1</int></value></data></array></value></param></params></methodResponse>`))
				}
			}))
			t.Cleanup(oneServer.Close)

			wffc := storagev1.VolumeBindingWaitForFirstConsumer
			kubeClient := fake.NewSimpleClientset(
				&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker-1"}},
				&storagev1.StorageClass{
					ObjectMeta:        metav1.ObjectMeta{Name: "ceph-sd"},
					Provisioner:       DefaultDriverName,
					VolumeBindingMode: &wffc,
					Parameters:        tc.scParams,
				},
			)
			origKubeClients := preflightKubeClients
			preflightKubeClients = func() (kubernetes.Interface, discovery.DiscoveryInterface, error) {
				return kubeClient, kubeClient.Discovery(), nil
			}
			t.Cleanup(func() { preflightKubeClients = origKubeClients })

			cfg := config.LoadConfiguration()
			cfg.OverrideVal(config.OpenNebulaRPCEndpointVar, oneServer.URL)
			cfg.OverrideVal(config.OpenNebulaCredentialsVar, "oneadmin:password")
			cfg.OverrideVal(config.DefaultDatastoresVar, "100")
			cfg.OverrideVal(config.Q35SCSIGuardModeVar, tc.guardMode)

			runner := NewPreflightRunner(cfg, &testingexec.FakeExec{
				LookPathFunc: func(path string) (string, error) { return path, nil },
			}, PreflightOptions{Datastores: []string{"100"}})
			report := runner.Run(context.Background())
			require.Equal(t, tc.expectPassed, report.Passed, "%+v", report.Results)
			checks := map[string]PreflightCheckResult{}
			for _, res := range report.Results {
				checks[res.Check] = res
			}
			require.Equal(t, tc.expectOutcome, checks["vm_virtio_scsi_readiness"].Outcome)
		})
	}
}

func TestPreflightVMVirtioSCSIReadinessFollowupCases(t *testing.T) {
	esc := func(s string) string {
		return strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;").Replace(s)
	}
	serveVM := func(t *testing.T, vmPoolXML string) *httptest.Server {
		t.Helper()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			text := string(body)
			w.Header().Set("Content-Type", "text/xml")
			switch {
			case strings.Contains(text, "one.system.version"):
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><methodResponse><params><param><value><array><data><value><boolean>1</boolean></value><value><string>7.4.2</string></value><value><int>0</int></value></data></array></value></param></params></methodResponse>`))
			case strings.Contains(text, "one.datastorepool.info"):
				dsPool := `<DATASTORE_POOL><DATASTORE><ID>100</ID><NAME>local-ds</NAME><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><TYPE>0</TYPE><STATE>0</STATE><FREE_MB>8192</FREE_MB><TEMPLATE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><TYPE>IMAGE_DS</TYPE></TEMPLATE></DATASTORE></DATASTORE_POOL>`
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><methodResponse><params><param><value><array><data><value><boolean>1</boolean></value><value><string>` + esc(dsPool) + `</string></value><value><int>0</int></value></data></array></value></param></params></methodResponse>`))
			case strings.Contains(text, "one.vmpool.infoextended"):
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><methodResponse><params><param><value><array><data><value><boolean>1</boolean></value><value><string>` + esc(vmPoolXML) + `</string></value><value><int>0</int></value></data></array></value></param></params></methodResponse>`))
			default:
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><methodResponse><params><param><value><array><data><value><boolean>0</boolean></value><value><string>unsupported</string></value><value><int>1</int></value></data></array></value></param></params></methodResponse>`))
			}
		}))
		t.Cleanup(srv.Close)
		return srv
	}
	withKube := func(t *testing.T, kubeClient kubernetes.Interface) {
		t.Helper()
		orig := preflightKubeClients
		preflightKubeClients = func() (kubernetes.Interface, discovery.DiscoveryInterface, error) {
			return kubeClient, kubeClient.Discovery(), nil
		}
		t.Cleanup(func() { preflightKubeClients = orig })
	}
	wffc := storagev1.VolumeBindingWaitForFirstConsumer
	scSD := &storagev1.StorageClass{
		ObjectMeta:        metav1.ObjectMeta{Name: "ceph-sd"},
		Provisioner:       DefaultDriverName,
		VolumeBindingMode: &wffc,
		Parameters:        map[string]string{storageClassParamDatastoreIDs: "100", "devPrefix": "sd"},
	}
	scVD := &storagev1.StorageClass{
		ObjectMeta:        metav1.ObjectMeta{Name: "ceph-vd"},
		Provisioner:       DefaultDriverName,
		VolumeBindingMode: &wffc,
		Parameters:        map[string]string{storageClassParamDatastoreIDs: "100", "devPrefix": "vd"},
	}
	checkMap := func(report PreflightReport) map[string]PreflightCheckResult {
		out := map[string]PreflightCheckResult{}
		for _, r := range report.Results {
			out[r.Check] = r
		}
		return out
	}

	t.Run("unset OS/MACHINE on x86_64 fails strict and RAW alone fails strict", func(t *testing.T) {
		srv := serveVM(t, `<VM_POOL><VM><ID>101</ID><NAME>worker-1</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE><OS><ARCH>x86_64</ARCH></OS><RAW><DATA>&lt;devices&gt;&lt;controller type='scsi' model='virtio-scsi'/&gt;&lt;/devices&gt;</DATA></RAW></TEMPLATE></VM></VM_POOL>`)
		withKube(t, fake.NewSimpleClientset(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker-1"}}, scSD))
		cfg := config.LoadConfiguration()
		cfg.OverrideVal(config.OpenNebulaRPCEndpointVar, srv.URL)
		cfg.OverrideVal(config.OpenNebulaCredentialsVar, "oneadmin:password")
		cfg.OverrideVal(config.DefaultDatastoresVar, "100")
		cfg.OverrideVal(config.Q35SCSIGuardModeVar, "strict")
		report := NewPreflightRunner(cfg, &testingexec.FakeExec{LookPathFunc: func(p string) (string, error) { return p, nil }}, PreflightOptions{Datastores: []string{"100"}}).Run(context.Background())
		checks := checkMap(report)
		require.False(t, report.Passed)
		require.Equal(t, "fail", checks["vm_virtio_scsi_readiness"].Outcome)
		require.Contains(t, checks["vm_virtio_scsi_readiness"].Message, "machineUnset=true")
	})

	t.Run("control-plane NoSchedule and cordoned nodes warn instead of failing strict when workers pass", func(t *testing.T) {
		srv := serveVM(t, `<VM_POOL>`+
			`<VM><ID>1</ID><NAME>cp-1</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE><OS><MACHINE>q35</MACHINE></OS></TEMPLATE></VM>`+
			`<VM><ID>2</ID><NAME>w-cordoned</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE><OS><MACHINE>q35</MACHINE></OS></TEMPLATE></VM>`+
			`<VM><ID>3</ID><NAME>w-ready</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE><OS><MACHINE>q35</MACHINE><SD_DISK_BUS>scsi</SD_DISK_BUS></OS><FEATURES><VIRTIO_SCSI_QUEUES>auto</VIRTIO_SCSI_QUEUES></FEATURES></TEMPLATE></VM>`+
			`</VM_POOL>`)
		cpNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "cp-1"},
			Spec:       corev1.NodeSpec{Taints: []corev1.Taint{{Key: "node-role.kubernetes.io/control-plane", Effect: corev1.TaintEffectNoSchedule}}},
		}
		cordonedNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "w-cordoned"},
			Spec:       corev1.NodeSpec{Unschedulable: true},
		}
		readyNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "w-ready"}}
		withKube(t, fake.NewSimpleClientset(cpNode, cordonedNode, readyNode, scSD))
		cfg := config.LoadConfiguration()
		cfg.OverrideVal(config.OpenNebulaRPCEndpointVar, srv.URL)
		cfg.OverrideVal(config.OpenNebulaCredentialsVar, "oneadmin:password")
		cfg.OverrideVal(config.DefaultDatastoresVar, "100")
		cfg.OverrideVal(config.Q35SCSIGuardModeVar, "strict")
		report := NewPreflightRunner(cfg, &testingexec.FakeExec{LookPathFunc: func(p string) (string, error) { return p, nil }}, PreflightOptions{Datastores: []string{"100"}}).Run(context.Background())
		checks := checkMap(report)
		require.True(t, report.Passed)
		require.Equal(t, "warn", checks["vm_virtio_scsi_readiness"].Outcome)
		require.Contains(t, checks["vm_virtio_scsi_readiness"].Message, "control-plane/cordoned node(s)")
	})

	t.Run("non-q35 nodes without SD_DISK_BUS=scsi never claim verified virtio-scsi", func(t *testing.T) {
		srv := serveVM(t, `<VM_POOL><VM><ID>1</ID><NAME>w-i440</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE><OS><MACHINE>pc-i440fx-8.2</MACHINE></OS></TEMPLATE></VM></VM_POOL>`)
		withKube(t, fake.NewSimpleClientset(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "w-i440"}}, scSD))
		cfg := config.LoadConfiguration()
		cfg.OverrideVal(config.OpenNebulaRPCEndpointVar, srv.URL)
		cfg.OverrideVal(config.OpenNebulaCredentialsVar, "oneadmin:password")
		cfg.OverrideVal(config.DefaultDatastoresVar, "100")
		cfg.OverrideVal(config.Q35SCSIGuardModeVar, "strict")
		report := NewPreflightRunner(cfg, &testingexec.FakeExec{LookPathFunc: func(p string) (string, error) { return p, nil }}, PreflightOptions{Datastores: []string{"100"}}).Run(context.Background())
		checks := checkMap(report)
		require.Equal(t, "pass", checks["vm_virtio_scsi_readiness"].Outcome)
		require.NotContains(t, checks["vm_virtio_scsi_readiness"].Message, "verified virtio-scsi controller and queues")
		require.Contains(t, checks["vm_virtio_scsi_readiness"].Message, "non-q35 node(s)")
	})

	t.Run("virtioSCSIMigrationOverride with devPrefix=vd classes fails strict on non-compliant worker", func(t *testing.T) {
		srv := serveVM(t, `<VM_POOL><VM><ID>1</ID><NAME>worker-1</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE><OS><MACHINE>q35</MACHINE></OS></TEMPLATE></VM></VM_POOL>`)
		withKube(t, fake.NewSimpleClientset(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker-1"}}, scVD))
		cfg := config.LoadConfiguration()
		cfg.OverrideVal(config.OpenNebulaRPCEndpointVar, srv.URL)
		cfg.OverrideVal(config.OpenNebulaCredentialsVar, "oneadmin:password")
		cfg.OverrideVal(config.DefaultDatastoresVar, "100")
		cfg.OverrideVal(config.Q35SCSIGuardModeVar, "strict")
		cfg.OverrideVal(config.VirtioSCSIMigrationOverrideVar, true)
		report := NewPreflightRunner(cfg, &testingexec.FakeExec{LookPathFunc: func(p string) (string, error) { return p, nil }}, PreflightOptions{Datastores: []string{"100"}}).Run(context.Background())
		checks := checkMap(report)
		require.False(t, report.Passed)
		require.Equal(t, "fail", checks["vm_virtio_scsi_readiness"].Outcome)
	})

	t.Run("invalid guardMode and invalid StorageClass devPrefix fail preflight", func(t *testing.T) {
		srv := serveVM(t, `<VM_POOL></VM_POOL>`)
		badSC := &storagev1.StorageClass{
			ObjectMeta:        metav1.ObjectMeta{Name: "bad-prefix"},
			Provisioner:       DefaultDriverName,
			VolumeBindingMode: &wffc,
			Parameters:        map[string]string{storageClassParamDatastoreIDs: "100", "devPrefix": "nvme"},
		}
		withKube(t, fake.NewSimpleClientset(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker-1"}}, badSC))
		cfg := config.LoadConfiguration()
		cfg.OverrideVal(config.OpenNebulaRPCEndpointVar, srv.URL)
		cfg.OverrideVal(config.OpenNebulaCredentialsVar, "oneadmin:password")
		cfg.OverrideVal(config.DefaultDatastoresVar, "100")
		cfg.OverrideVal(config.Q35SCSIGuardModeVar, "enforce")
		report := NewPreflightRunner(cfg, &testingexec.FakeExec{LookPathFunc: func(p string) (string, error) { return p, nil }}, PreflightOptions{Datastores: []string{"100"}}).Run(context.Background())
		checks := checkMap(report)
		require.False(t, report.Passed)
		require.Equal(t, "fail", checks["storageclass_dev_prefix_param"].Outcome)
		require.Equal(t, "fail", checks["vm_virtio_scsi_readiness"].Outcome)
	})

	t.Run("Nodes().List error fails mandatory preflight", func(t *testing.T) {
		srv := serveVM(t, `<VM_POOL></VM_POOL>`)
		kubeClient := fake.NewSimpleClientset(scSD)
		kubeClient.PrependReactor("list", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("nodes list forbidden")
		})
		withKube(t, kubeClient)
		cfg := config.LoadConfiguration()
		cfg.OverrideVal(config.OpenNebulaRPCEndpointVar, srv.URL)
		cfg.OverrideVal(config.OpenNebulaCredentialsVar, "oneadmin:password")
		cfg.OverrideVal(config.DefaultDatastoresVar, "100")
		report := NewPreflightRunner(cfg, &testingexec.FakeExec{LookPathFunc: func(p string) (string, error) { return p, nil }}, PreflightOptions{
			Datastores:                      []string{"100"},
			PendingStorageClassesConfigured: true,
			RequirePendingStorageClasses:    true,
			PendingStorageClasses:           []storagev1.StorageClass{*scSD},
		}).Run(context.Background())
		checks := checkMap(report)
		require.False(t, report.Passed)
		require.Equal(t, "fail", checks["vm_virtio_scsi_readiness"].Outcome)
		require.Contains(t, checks["vm_virtio_scsi_readiness"].Message, "failed to list Kubernetes nodes")
	})
}
