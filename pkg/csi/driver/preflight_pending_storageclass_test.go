package driver

import (
	"bytes"
	"context"
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	datastoreSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/datastore"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/stretchr/testify/require"
	"helm.sh/helm/v3/pkg/chartutil"
	"helm.sh/helm/v3/pkg/releaseutil"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	utilexec "k8s.io/utils/exec"
	testingexec "k8s.io/utils/exec/testing"
	"sigs.k8s.io/yaml"
)

func TestPreflightAuditsPendingStorageClasses(t *testing.T) {
	const prefix = "opennebula-csi/templates/"
	localImmediate := map[string]any{"name": "local", "parameters": map[string]any{"datastoreIDs": 100}}
	localWaiting := map[string]any{
		"name": "local", "volumeBindingMode": "WaitForFirstConsumer", "parameters": map[string]any{"datastoreIDs": 100},
	}
	cephKernel := map[string]any{"name": "ceph", "parameters": map[string]any{"datastoreIDs": 300, "cephfsMounter": "kernel"}}
	pool := []datastoreSchema.Datastore{
		newPreflightDatastore(100, "local-a", "fs", "local", "IMAGE", nil),
		newPreflightDatastore(300, "cephfs-a", "fs", "shared", "FILE", map[string]string{
			"SPARKAI_CSI_SHARE_BACKEND":          "cephfs",
			"SPARKAI_CSI_CEPHFS_FS_NAME":         "cephfs-prod",
			"SPARKAI_CSI_CEPHFS_ROOT_PATH":       "/kubernetes",
			"SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP": "csi",
			"CEPH_HOST":                          "mon1,mon2",
		}),
	}
	exec := &testingexec.FakeExec{LookPathFunc: func(path string) (string, error) {
		if path == "mount.ceph" {
			return "", os.ErrNotExist
		}
		return path, nil
	}}
	liveLocal := &storagev1.StorageClass{
		ObjectMeta: metav1.ObjectMeta{Name: "local"}, Provisioner: DefaultDriverName,
		Parameters: map[string]string{"datastoreIDs": "100"},
	}
	liveWaiting := liveLocal.DeepCopy()
	waiting := storagev1.VolumeBindingWaitForFirstConsumer
	liveWaiting.VolumeBindingMode = &waiting
	liveCeph := &storagev1.StorageClass{
		ObjectMeta: metav1.ObjectMeta{Name: "ceph"}, Provisioner: DefaultDriverName,
		Parameters: map[string]string{"datastoreIDs": "300", "cephfsMounter": "fuse"},
	}
	for _, upgrade := range []bool{false, true} {
		phase := "install"
		if upgrade {
			phase = "upgrade"
		}
		for _, tc := range []struct {
			name, policy, local, kernel string
			classes                     []any
			live                        []runtime.Object
			pendingNames                []string
		}{
			{name: "local fail", policy: "fail", local: "fail", kernel: "skip", classes: []any{localImmediate}, pendingNames: []string{"local"}},
			{name: "local warn", policy: "warn", local: "warn", kernel: "skip", classes: []any{localImmediate}, pendingNames: []string{"local"}},
			{name: "kernel prerequisite", policy: "fail", local: "pass", kernel: "fail", classes: []any{cephKernel}, pendingNames: []string{"ceph"}},
			{name: "valid class", policy: "fail", local: "pass", kernel: "skip", classes: []any{localWaiting}, pendingNames: []string{"local"}},
			{name: "valid live classes take precedence", policy: "fail", local: "pass", kernel: "skip", classes: []any{localImmediate, cephKernel}, live: []runtime.Object{liveWaiting, liveCeph}},
			{name: "invalid live class takes precedence", policy: "fail", local: "fail", kernel: "skip", classes: []any{localWaiting}, live: []runtime.Object{liveLocal}},
			{name: "no classes", policy: "fail", local: "pass", kernel: "skip", classes: []any{}},
		} {
			t.Run(phase+"/"+tc.name, func(t *testing.T) {
				values := map[string]any{
					"storageClasses":        tc.classes,
					"storageClassReconcile": map[string]any{"enabled": true},
					"preflight":             map[string]any{"enabled": true, "failReleaseOnError": true, "localImmediateBindingPolicy": tc.policy},
				}
				release := chartutil.ReleaseOptions{Name: "fixture", Namespace: "fixture", Revision: 1, IsUpgrade: upgrade, IsInstall: !upgrade}
				rendered, err := renderChartForRelease(t, values, release)
				require.NoError(t, err)
				var job batchv1.Job
				require.NoError(t, yaml.UnmarshalStrict([]byte(rendered[prefix+"preflight-job.yaml"]), &job))
				require.Len(t, job.Spec.Template.Spec.Containers, 1)
				var raw, policy string
				var matches int
				for _, variable := range job.Spec.Template.Spec.Containers[0].Env {
					switch variable.Name {
					case PreflightPendingStorageClassesEnv:
						raw = variable.Value
						matches++
					case config.PreflightLocalImmediateBindingPolicyVar:
						policy = variable.Value
					}
				}
				require.Equal(t, 1, matches)
				require.Equal(t, tc.policy, policy)
				pending, err := ParsePendingStorageClasses(raw)
				require.NoError(t, err)
				if len(tc.classes) == 0 {
					require.Equal(t, "[]", raw)
				}

				var ordinary []storagev1.StorageClass
				for _, document := range releaseutil.SplitManifests(rendered[prefix+"csi-storageclass.yaml"]) {
					var class storagev1.StorageClass
					require.NoError(t, yaml.UnmarshalStrict([]byte(document), &class))
					require.Equal(t, "StorageClass", class.Kind)
					require.NotContains(t, class.Annotations, "helm.sh/hook")
					ordinary = append(ordinary, class)
				}
				require.Len(t, ordinary, len(tc.classes))
				require.Len(t, pending, len(ordinary))
				var ordinaryNames, projectedNames []string
				for _, class := range ordinary {
					ordinaryNames = append(ordinaryNames, class.Name)
				}
				for _, class := range pending {
					projectedNames = append(projectedNames, class.Name)
				}
				require.ElementsMatch(t, ordinaryNames, projectedNames)

				cfg := config.LoadConfiguration()
				cfg.OverrideVal(config.PreflightLocalImmediateBindingPolicyVar, policy)
				cfg.OverrideVal(config.FeatureGatesVar, "cephfsKernelMounts=false")
				runner := NewPreflightRunner(cfg, exec, PreflightOptions{
					PendingStorageClasses: pending, PendingStorageClassesConfigured: true, RequirePendingStorageClasses: true,
				})
				client := fake.NewSimpleClientset(tc.live...)
				summaries, checks := runPreflightStorageClassAudit(runner, client, pool)
				require.Equal(t, tc.local, checks["local_immediate_binding"].Outcome)
				require.Equal(t, tc.kernel, checks["cephfs_kernel_mount_prereqs"].Outcome)
				require.Equal(t, "pass", checks["storageclass_audit"].Outcome)
				require.Len(t, client.Actions(), 1)
				require.Equal(t, "list", client.Actions()[0].GetVerb())
				require.Len(t, summaries, len(tc.live)+len(tc.pendingNames))
				var pendingNames []string
				for _, summary := range summaries {
					if summary.Pending {
						pendingNames = append(pendingNames, summary.Name)
					}
				}
				require.ElementsMatch(t, tc.pendingNames, pendingNames)
				if tc.local == "fail" || tc.local == "warn" {
					message := checks["local_immediate_binding"].Message
					if len(tc.pendingNames) > 0 {
						require.Contains(t, message, "local (pending chart class) uses Immediate")
					} else {
						require.Contains(t, message, "local uses Immediate")
						require.NotContains(t, message, "pending chart class")
					}
				}
				if tc.kernel == "fail" {
					require.Contains(t, checks["cephfs_kernel_mount_prereqs"].Message, `required binary "mount.ceph"`)
					require.Equal(t, "cephfs", summaries[0].Backend)
					require.Equal(t, "kernel", summaries[0].Mounter)
				}

				if upgrade && tc.name == "valid class" {
					var reconcileJob batchv1.Job
					var input corev1.ConfigMap
					require.NoError(t, yaml.UnmarshalStrict([]byte(rendered[prefix+"storageclass-reconcile-job.yaml"]), &reconcileJob))
					require.NoError(t, yaml.UnmarshalStrict([]byte(rendered[prefix+"storageclass-reconcile-configmap.yaml"]), &input))
					_, opts, err := parseStorageClassJobArgs(reconcileJob.Spec.Template.Spec.Containers[0].Args)
					require.NoError(t, err)
					client := fake.NewSimpleClientset(&input)
					var out bytes.Buffer
					require.NoError(t, RunStorageClassReconcile(context.Background(), client, opts, &out))
					require.Equal(t, "storageclass local: deferred (missing; Helm creates it after the hook)\n", out.String())
					require.Empty(t, storageClassCreates(client))
				}
			})
		}
	}
}

func TestAdvisoryPreflightOmitsPendingStorageClasses(t *testing.T) {
	rendered, err := renderUpgradeChart(t, map[string]any{
		"preflight":      map[string]any{"enabled": true, "failReleaseOnError": false},
		"storageClasses": []any{map[string]any{"name": "fixture"}},
	})
	require.NoError(t, err)
	var job batchv1.Job
	require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/preflight-job.yaml"]), &job))
	require.Len(t, job.Spec.Template.Spec.Containers, 1)
	require.NotContains(t, job.Spec.Template.Spec.Containers[0].Args, "--preflight-require-pending-storageclasses")
	for _, variable := range job.Spec.Template.Spec.Containers[0].Env {
		require.NotEqual(t, PreflightPendingStorageClassesEnv, variable.Name)
	}
}

func TestPendingStorageClassEnvironmentPreservesLiteralDollars(t *testing.T) {
	const fixtureCredential = "fixture-only-credential"
	const literalMounter = "$(ONE_AUTH) $ $$"
	rendered, err := renderMandatoryPreflightClasses(t, map[string]any{
		"name": "literal-ceph",
		"parameters": map[string]any{
			preflightBackendDriverParameter: "cephfs",
			storageClassParamCephFSMounter:  literalMounter,
		},
	})
	require.NoError(t, err)
	var ordinary storagev1.StorageClass
	require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/csi-storageclass.yaml"]), &ordinary))
	require.Equal(t, literalMounter, ordinary.Parameters[storageClassParamCephFSMounter])
	encoded := pendingStorageClassJobInput(t, rendered)
	require.Contains(t, encoded, "$$(ONE_AUTH)")
	delivered := strings.NewReplacer("$$", "$", "$(ONE_AUTH)", fixtureCredential).Replace(encoded)
	pending, err := ParsePendingStorageClasses(delivered)
	require.NoError(t, err)
	require.Len(t, pending, 1)
	require.Equal(t, ordinary.Name, pending[0].Name)
	require.Equal(t, ordinary.Parameters, pending[0].Parameters)

	runner := NewPreflightRunner(config.LoadConfiguration(), nil, PreflightOptions{
		PendingStorageClasses: pending, PendingStorageClassesConfigured: true, RequirePendingStorageClasses: true,
	})
	summaries, _ := runPreflightStorageClassAudit(runner, fake.NewSimpleClientset(), nil)
	require.Len(t, summaries, 1)
	require.Equal(t, "cephfs", summaries[0].Backend)
	require.Equal(t, literalMounter, summaries[0].Mounter)
	for _, format := range []string{"text", "json"} {
		var out bytes.Buffer
		require.NoError(t, writePreflightReport(PreflightReport{Passed: true, StorageClasses: summaries}, format, &out))
		require.Contains(t, out.String(), literalMounter)
		require.NotContains(t, out.String(), fixtureCredential)
		require.NotContains(t, out.String(), delivered)
	}
}

func TestPreflightRejectsMalformedPendingStorageClasses(t *testing.T) {
	const private = "private-parameter-value"
	const valid = `{"metadata":{"name":"fixture.example"},"provisioner":"csi.opennebula.io","volumeBindingMode":"Immediate","allowVolumeExpansion":false,"parameters":{}}`
	invalid := []struct {
		name string
		raw  string
	}{
		{"empty input", ""},
		{"malformed JSON", private},
		{"null input", "null"},
		{"object input", valid},
		{"null record", `[null]`},
		{"incomplete record", `[{"metadata":{"name":"new-class"}}]`},
		{"missing name", "[" + strings.Replace(valid, `"name":"fixture.example"`, "", 1) + "]"},
		{"invalid name", "[" + strings.Replace(valid, "fixture.example", "invalid/"+private, 1) + "]"},
		{"duplicate name", "[" + valid + "," + valid + "]"},
		{"missing provisioner", "[" + strings.Replace(valid, `"provisioner":"csi.opennebula.io",`, "", 1) + "]"},
		{"foreign provisioner", "[" + strings.Replace(valid, "csi.opennebula.io", "other.example", 1) + "]"},
		{"missing binding mode", "[" + strings.Replace(valid, `"volumeBindingMode":"Immediate",`, "", 1) + "]"},
		{"invalid binding mode", "[" + strings.Replace(valid, "Immediate", private, 1) + "]"},
		{"missing expansion", "[" + strings.Replace(valid, `"allowVolumeExpansion":false,`, "", 1) + "]"},
		{"null expansion", "[" + strings.Replace(valid, "false", "null", 1) + "]"},
		{"missing parameters", "[" + strings.Replace(valid, `,"parameters":{}`, "", 1) + "]"},
		{"null parameters", "[" + strings.Replace(valid, `"parameters":{}`, `"parameters":null`, 1) + "]"},
		{"array parameters", "[" + strings.Replace(valid, `"parameters":{}`, `"parameters":[]`, 1) + "]"},
		{"unsupported parameter", "[" + strings.Replace(valid, `"parameters":{}`, `"parameters":{"`+private+`":"fixture"}`, 1) + "]"},
		{"non-string parameter", "[" + strings.Replace(valid, `"parameters":{}`, `"parameters":{"datastoreIDs":100}`, 1) + "]"},
		{"null parameter", "[" + strings.Replace(valid, `"parameters":{}`, `"parameters":{"datastoreIDs":null}`, 1) + "]"},
		{"non-projected field", "[" + strings.Replace(valid, `"parameters":{}`, `"parameters":{},"mountOptions":["`+private+`"]`, 1) + "]"},
		{"trailing JSON", "[" + valid + "] {}"},
	}
	for _, parameter := range []string{
		"csi.storage.k8s.io/provisioner-secret-name", "csi.storage.k8s.io/provisioner-secret-namespace",
		"csi.storage.k8s.io/node-stage-secret-name", "csi.storage.k8s.io/node-stage-secret-namespace",
		"csi.storage.k8s.io/controller-expand-secret-name", "csi.storage.k8s.io/controller-expand-secret-namespace",
	} {
		for _, value := range []string{`"` + private + `"`, `""`, `" present "`, "null"} {
			parameters := fmt.Sprintf(`"parameters":{%q:%s}`, parameter, value)
			invalid = append(invalid, struct{ name, raw string }{
				parameter + "=" + value,
				"[" + strings.Replace(valid, `"parameters":{}`, parameters, 1) + "]",
			})
		}
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			pending, err := ParsePendingStorageClasses(tc.raw)
			require.Error(t, err)
			require.NotContains(t, err.Error(), private)
			require.Nil(t, pending)

			var out bytes.Buffer
			err = RunPreflightCommand(context.Background(), config.LoadConfiguration(), nil, PreflightOptions{
				PendingStorageClasses: pending, PendingStorageClassesConfigured: true, RequirePendingStorageClasses: true,
			}, "text", &out)
			require.ErrorContains(t, err, "preflight checks failed")
			require.Contains(t, out.String(), "[FAIL] pending_storageclasses:")
			require.NotContains(t, out.String(), private)
			require.NotContains(t, out.String(), "opennebula_auth")
		})
	}
	empty, err := ParsePendingStorageClasses("[]")
	require.NoError(t, err)
	require.Equal(t, []storagev1.StorageClass{}, empty)
	classes, err := ParsePendingStorageClasses("[" + valid + "]")
	require.NoError(t, err)
	require.Len(t, classes, 1)
	require.Equal(t, "fixture.example", classes[0].Name)
}

func TestPreflightFeasibilitySelectionPreservesStorageClassDefaults(t *testing.T) {
	pool := []datastoreSchema.Datastore{
		newPreflightDatastore(100, "local-default", "fs", "local", "IMAGE", nil),
		newPreflightDatastore(200, "rbd-preflight", "ceph", "ceph", "IMAGE", map[string]string{
			"DISK_TYPE": "RBD", "POOL_NAME": "fixture-pool", "CEPH_HOST": "fixture-monitor",
			"CEPH_USER": "fixture-user", "CEPH_SECRET": "fixture-reference", "BRIDGE_LIST": "192.0.2.10",
		}),
	}
	for _, source := range []string{"live", "pending", "pending without flag"} {
		for _, tc := range []struct {
			name, backend, outcome string
			parameters             map[string]string
		}{
			{name: "local default", backend: "local", outcome: "fail"},
			{name: "explicit RBD", backend: "ceph-rbd", outcome: "pass", parameters: map[string]string{storageClassParamDatastoreIDs: "200"}},
		} {
			t.Run(source+"/"+tc.name, func(t *testing.T) {
				cfg := config.LoadConfiguration()
				cfg.OverrideVal(config.DefaultDatastoresVar, "100")
				cfg.OverrideVal(config.AllowedDatastoreTypesVar, "local,ceph,cephfs")
				cfg.OverrideVal(config.PreflightLocalImmediateBindingPolicyVar, "fail")
				immediate := storagev1.VolumeBindingImmediate
				class := storagev1.StorageClass{
					ObjectMeta: metav1.ObjectMeta{Name: "fixture"}, Provisioner: DefaultDriverName,
					VolumeBindingMode: &immediate, AllowVolumeExpansion: boolPtrPreflight(false), Parameters: tc.parameters,
				}
				opts := PreflightOptions{Datastores: []string{"200"}}
				client := fake.NewSimpleClientset()
				if source == "live" {
					client = fake.NewSimpleClientset(&class)
				} else {
					opts.PendingStorageClasses = []storagev1.StorageClass{class}
					opts.PendingStorageClassesConfigured = true
					opts.RequirePendingStorageClasses = source == "pending"
				}
				runner := NewPreflightRunner(cfg, nil, opts)
				selection, configured, err := runner.selectionConfig()
				require.NoError(t, err)
				require.True(t, configured)
				resolved, err := opennebula.ResolveDatastores(pool, selection)
				require.NoError(t, err)
				require.Len(t, resolved, 1)
				require.Equal(t, 200, resolved[0].ID)
				require.Equal(t, "ceph", resolved[0].Backend)

				summaries, checks := runPreflightStorageClassAudit(runner, client, pool)
				if source == "pending without flag" {
					require.Empty(t, summaries)
					require.Equal(t, "pass", checks["local_immediate_binding"].Outcome)
				} else {
					require.Len(t, summaries, 1)
					require.Equal(t, tc.backend, summaries[0].Backend)
					require.Equal(t, tc.outcome, checks["local_immediate_binding"].Outcome)
				}
				defaults, ok := cfg.GetStringSlice(config.DefaultDatastoresVar)
				require.True(t, ok)
				require.Equal(t, []string{"100"}, defaults)
			})
		}
	}
}

func TestPreflightUsesControllerDatastoreEnvironment(t *testing.T) {
	var extraRows, liveClasses atomic.Value
	extraRows.Store("")
	liveClasses.Store("[]")
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var call struct {
			Method string `xml:"methodName"`
		}
		if err := xml.NewDecoder(r.Body).Decode(&call); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var response string
		switch call.Method {
		case "one.system.version":
			response = "7.4.0"
		case "one.datastorepool.info":
			response = `<DATASTORE_POOL>
<DATASTORE><ID>100</ID><NAME>local</NAME><TYPE>IMAGE</TYPE><STATE>0</STATE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><TOTAL_MB>1024</TOTAL_MB><FREE_MB>512</FREE_MB><TEMPLATE><COMPATIBLE_SYS_DS>104</COMPATIBLE_SYS_DS></TEMPLATE></DATASTORE>
<DATASTORE><ID>104</ID><NAME>system</NAME><TYPE>SYSTEM</TYPE><STATE>0</STATE><TM_MAD>ssh</TM_MAD></DATASTORE>
<DATASTORE><ID>200</ID><NAME>rbd</NAME><TYPE>IMAGE</TYPE><STATE>0</STATE><DS_MAD>ceph</DS_MAD><TM_MAD>ceph</TM_MAD><TOTAL_MB>1024</TOTAL_MB><FREE_MB>512</FREE_MB><TEMPLATE>
<DISK_TYPE>RBD</DISK_TYPE><BRIDGE_LIST>bridge.example.invalid</BRIDGE_LIST><CEPH_HOST>` + r.Host + `</CEPH_HOST><POOL_NAME>volumes</POOL_NAME><CEPH_USER>csi</CEPH_USER><CEPH_SECRET>fixture</CEPH_SECRET>
</TEMPLATE></DATASTORE>` + extraRows.Load().(string) + "</DATASTORE_POOL>"
		case "one.hostpool.info":
			response = `<HOST_POOL><HOST><ID>7</ID><NAME>bridge.example.invalid</NAME><STATE>2</STATE></HOST></HOST_POOL>`
		default:
			t.Errorf("unexpected API %s", call.Method)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var escaped strings.Builder
		require.NoError(t, xml.EscapeText(&escaped, []byte(response)))
		_, err := fmt.Fprintf(w, `<methodResponse><params><param><value><array><data><value><boolean>1</boolean></value><value><string>%s</string></value><value><int>0</int></value></data></array></value></param></params></methodResponse>`, escaped.String())
		require.NoError(t, err)
	}))
	t.Cleanup(provider.Close)
	kube := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("unexpected Kubernetes request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/apis/storage.k8s.io/v1/storageclasses":
			_, err := fmt.Fprintf(w, `{"apiVersion":"storage.k8s.io/v1","kind":"StorageClassList","items":%s}`, liveClasses.Load().(string))
			require.NoError(t, err)
		case "/api/v1/nodes":
			_, err := w.Write([]byte(`{"apiVersion":"v1","kind":"NodeList","items":[]}`))
			require.NoError(t, err)
		default:
			t.Errorf("unexpected Kubernetes request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(kube.Close)
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, os.WriteFile(kubeconfig, []byte(fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: fixture
  cluster: {server: %s}
contexts:
- name: fixture
  context: {cluster: fixture}
current-context: fixture
`, kube.URL)), 0600))
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	t.Setenv("KUBECONFIG", kubeconfig)
	for _, key := range []string{preflightCensusDefaultDatastores, preflightCensusAllowedTypes, preflightCensusDatastorePolicy} {
		t.Setenv(key, "")
		require.NoError(t, os.Unsetenv(key))
	}
	t.Run("bridge proof applies only to Ceph RBD", func(t *testing.T) {
		extraRows.Store(`<DATASTORE><ID>300</ID><NAME>shared</NAME><TYPE>FILE</TYPE><STATE>0</STATE><DS_MAD>fs</DS_MAD><TM_MAD>ssh</TM_MAD><TEMPLATE>
<SPARKAI_CSI_SHARE_BACKEND>cephfs</SPARKAI_CSI_SHARE_BACKEND><SPARKAI_CSI_CEPHFS_FS_NAME>fixture</SPARKAI_CSI_CEPHFS_FS_NAME>
<SPARKAI_CSI_CEPHFS_ROOT_PATH>/fixture</SPARKAI_CSI_CEPHFS_ROOT_PATH><SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP>csi</SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP>
<CEPH_HOST>` + provider.Listener.Addr().String() + `</CEPH_HOST></TEMPLATE></DATASTORE>`)
		t.Cleanup(func() { extraRows.Store("") })
		for _, ds := range []struct{ id, backend string }{{"100", "local"}, {"300", "cephfs"}} {
			for _, tc := range []struct {
				name             string
				mandatory, bound bool
				outcome, message string
			}{
				{"mandatory without binding", true, false, "pass", "datastore provisioning feasibility verified"},
				{"mandatory with binding", true, true, "fail", "configured Ceph bridge binding requires a Ceph RBD datastore"},
				{"advisory with binding", false, true, "pass", "datastore provisioning feasibility verified"},
			} {
				t.Run(ds.backend+"/"+tc.name, func(t *testing.T) {
					cfg := config.LoadConfiguration()
					cfg.OverrideVal(config.OpenNebulaRPCEndpointVar, provider.URL)
					cfg.OverrideVal(config.OpenNebulaCredentialsVar, "fixture:fixture")
					cfg.OverrideVal(config.AllowedDatastoreTypesVar, ds.backend)
					binding := ""
					if tc.bound {
						binding = fmt.Sprintf(`{"version":1,"datastores":[{"datastoreID":%s,"configFingerprint":"sha256:%s","endpoints":[{"endpoint":"192.0.2.10","hostID":7,"hostName":"bridge.example.invalid"}]}]}`, ds.id, strings.Repeat("a", 64))
					}
					cfg.OverrideVal(config.CephBridgeIdentitiesVar, binding)
					exec := &testingexec.FakeExec{LookPathFunc: func(path string) (string, error) { return path, nil }}
					report := NewPreflightRunner(cfg, exec, PreflightOptions{
						Datastores: []string{ds.id}, RequirePendingStorageClasses: tc.mandatory,
						PendingStorageClasses: []storagev1.StorageClass{}, PendingStorageClassesConfigured: tc.mandatory,
					}).Run(context.Background())
					require.Equal(t, tc.outcome == "pass", report.Passed, "%+v", report.Results)
					require.Contains(t, report.Results, PreflightCheckResult{
						Check: "datastore_" + ds.id + "_feasibility", Outcome: tc.outcome, Message: tc.message,
					})
					for _, result := range report.Results {
						require.NotContains(t, result.Check, "_bridge_fingerprint")
					}
				})
			}
		}
	})
	const invalidPolicy = "ordred-fixture"
	const defaultRow = `<DATASTORE><ID>%d</ID><NAME>default</NAME><TYPE>IMAGE</TYPE><STATE>0</STATE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><TOTAL_MB>1024</TOTAL_MB><FREE_MB>512</FREE_MB><TEMPLATE/></DATASTORE>`
	ambiguousDefault := fmt.Sprintf(defaultRow, 400) + fmt.Sprintf(defaultRow, 401)
	ambiguousState := strings.Replace(fmt.Sprintf(defaultRow, 400), "<STATE>0</STATE>", "<STATE>0</STATE><STATE>1</STATE>", 1)
	missingState := strings.Replace(fmt.Sprintf(defaultRow, 400), "<STATE>0</STATE>", "", 1)
	conflictingDrivers := strings.NewReplacer(
		"<TM_MAD>local</TM_MAD>", "<TM_MAD>ceph</TM_MAD>",
		"<TEMPLATE/>", "<TEMPLATE><DISK_TYPE>RBD</DISK_TYPE></TEMPLATE>",
	).Replace(fmt.Sprintf(defaultRow, 400))
	defaultSelector := []corev1.EnvVar{{Name: config.DefaultDatastoresVar, Value: "default"}}
	localDefaults := []corev1.EnvVar{
		{Name: config.DefaultDatastoresVar, Value: "100"},
		{Name: config.AllowedDatastoreTypesVar, Value: "local"},
		{Name: config.DatastorePolicyVar, Value: "ordered"},
	}
	sharedLocal := []corev1.EnvVar{{Name: config.DefaultDatastoresVar, Value: "100"}}
	var optionalDefaults []corev1.EnvVar
	for _, key := range []string{config.DefaultDatastoresVar, config.AllowedDatastoreTypesVar, config.DatastorePolicyVar} {
		optionalDefaults = append(optionalDefaults, corev1.EnvVar{Name: key, ValueFrom: &corev1.EnvVarSource{
			ConfigMapKeyRef: &corev1.ConfigMapKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: "fixture-datastores"}, Key: key, Optional: boolPtrPreflight(true),
			},
		}})
	}
	for _, tc := range []struct {
		name, backend, binding, localOutcome      string
		explicitDatastores                        []string
		sharedEnv, extraEnv                       []corev1.EnvVar
		classPolicy, sharedPolicy, providerRows   string
		wantCensusFailure, wantFeasibilityFailure bool
		optionalKeysResolveEmpty                  bool
	}{
		{name: "shared defaults", backend: "ceph-rbd", binding: "Immediate", localOutcome: "pass"},
		{name: "explicit feasibility target", backend: "local", binding: "WaitForFirstConsumer", localOutcome: "pass",
			explicitDatastores: []string{"200"}, extraEnv: localDefaults},
		{name: "implicit feasibility target", backend: "local", binding: "Immediate", localOutcome: "fail", extraEnv: localDefaults},
		{name: "shared literal", backend: "local", localOutcome: "pass", explicitDatastores: []string{"200"}, sharedEnv: sharedLocal},
		{name: "controller overrides shared literal", backend: "ceph-rbd", localOutcome: "pass", explicitDatastores: []string{"200"},
			sharedEnv: sharedLocal, extraEnv: []corev1.EnvVar{{Name: config.DefaultDatastoresVar, Value: "200"}}},
		{name: "missing optional datastore keys", backend: "ceph-rbd", localOutcome: "pass", extraEnv: optionalDefaults},
		{name: "resolved empty datastore keys", backend: "local", localOutcome: "pass", extraEnv: optionalDefaults, optionalKeysResolveEmpty: true},
		{name: "ambiguous default in census", providerRows: ambiguousDefault, extraEnv: defaultSelector, wantCensusFailure: true},
		{name: "ambiguous default in feasibility", providerRows: ambiguousDefault, explicitDatastores: []string{"default"}, wantFeasibilityFailure: true},
		{name: "conflicting state in census", providerRows: ambiguousState, extraEnv: defaultSelector, wantCensusFailure: true},
		{name: "conflicting state in feasibility", providerRows: ambiguousState, explicitDatastores: []string{"400"}, wantFeasibilityFailure: true},
		{name: "missing state in census", providerRows: missingState, extraEnv: defaultSelector, wantCensusFailure: true},
		{name: "missing state in feasibility", providerRows: missingState, explicitDatastores: []string{"400"}, wantFeasibilityFailure: true},
		{name: "conflicting drivers in census", providerRows: conflictingDrivers, extraEnv: defaultSelector, wantCensusFailure: true},
		{name: "conflicting drivers in feasibility", providerRows: conflictingDrivers, explicitDatastores: []string{"400"}, wantFeasibilityFailure: true},
		{name: "unrelated conflicting row", providerRows: ambiguousState, backend: "ceph-rbd", localOutcome: "pass"},
		{name: "unsupported class policy", classPolicy: invalidPolicy, wantCensusFailure: true},
		{name: "unsupported shared policy", sharedPolicy: invalidPolicy, wantFeasibilityFailure: true},
		{name: "unsupported census policy", extraEnv: []corev1.EnvVar{{Name: config.DatastorePolicyVar, Value: invalidPolicy}}, wantCensusFailure: true},
		{name: "class policy takes precedence", backend: "ceph-rbd", localOutcome: "pass", classPolicy: "autopilot",
			extraEnv: []corev1.EnvVar{{Name: config.DatastorePolicyVar, Value: invalidPolicy}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			extraRows.Store(tc.providerRows)
			binding := tc.binding
			if binding == "" {
				binding = "WaitForFirstConsumer"
			}
			sharedPolicy := tc.sharedPolicy
			if sharedPolicy == "" {
				sharedPolicy = "least-used"
			}
			values := map[string]any{
				"driver": map[string]any{"defaultDatastores": []string{"200"}, "allowedDatastoreTypes": []string{"local", "ceph"},
					"datastoreSelectionPolicy": sharedPolicy, "env": preflightControllerEnvValues(t, tc.sharedEnv...)["extraEnv"]},
				"preflight": map[string]any{"enabled": true, "failReleaseOnError": true,
					"datastores": tc.explicitDatastores, "localImmediateBindingPolicy": "fail"},
				"controller": preflightControllerEnvValues(t, tc.extraEnv...),
				"storageClasses": []any{map[string]any{"name": "fixture-class", "volumeBindingMode": binding,
					"parameters": map[string]any{"datastoreSelectionPolicy": tc.classPolicy}}},
			}
			rendered, err := renderUpgradeChart(t, values)
			require.NoError(t, err)
			var job batchv1.Job
			require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/preflight-job.yaml"]), &job))
			for _, env := range job.Spec.Template.Spec.Containers[0].Env {
				switch env.Name {
				case config.DefaultDatastoresVar, config.AllowedDatastoreTypesVar, config.DatastorePolicyVar, config.PreflightLocalImmediateBindingPolicyVar,
					preflightCensusDefaultDatastores, preflightCensusAllowedTypes, preflightCensusDatastorePolicy:
					if env.ValueFrom != nil {
						require.NotNil(t, env.ValueFrom.ConfigMapKeyRef)
						require.Equal(t, boolPtrPreflight(true), env.ValueFrom.ConfigMapKeyRef.Optional)
						if !tc.optionalKeysResolveEmpty {
							continue
						}
					}
					t.Setenv(env.Name, env.Value)
				}
			}
			classes, err := ParsePendingStorageClasses(pendingStorageClassJobInput(t, rendered))
			require.NoError(t, err)
			if tc.optionalKeysResolveEmpty {
				t.Chdir(t.TempDir())
				require.NoError(t, os.WriteFile("opennebula-csi-config.yaml", []byte(`ONE_CSI_DEFAULT_DATASTORES: [100]
ONE_CSI_ALLOWED_DATASTORE_TYPES: local
ONE_CSI_DATASTORE_SELECTION_POLICY: autopilot
`), 0600))
			}
			cfg := config.LoadConfiguration()
			cfg.OverrideVal(config.OpenNebulaRPCEndpointVar, provider.URL)
			cfg.OverrideVal(config.OpenNebulaCredentialsVar, "fixture:fixture")
			cfg.OverrideVal(config.CephBridgeIdentitiesVar, "")
			exec := &testingexec.FakeExec{LookPathFunc: func(path string) (string, error) { return path, nil }}
			runner := NewPreflightRunner(cfg, exec, PreflightOptions{
				Datastores: tc.explicitDatastores, RequirePendingStorageClasses: true,
				PendingStorageClasses: classes, PendingStorageClassesConfigured: true,
			})
			report := runner.Run(context.Background())
			checks := make(map[string]PreflightCheckResult)
			for _, result := range report.Results {
				require.NotContains(t, result.Message, invalidPolicy)
				checks[result.Check] = result
			}
			require.Equal(t, "pass", checks["opennebula_auth"].Outcome, "%+v", report.Results)
			require.Equal(t, !(tc.wantFeasibilityFailure || tc.wantCensusFailure || tc.localOutcome == "fail"), report.Passed, "%+v", report.Results)
			if tc.wantFeasibilityFailure {
				require.Equal(t, "fail", checks["datastore_resolution"].Outcome)
				if tc.sharedPolicy != "" {
					require.Contains(t, checks["datastore_resolution"].Message, "unsupported datastore selection policy")
				} else {
					require.Contains(t, checks["datastore_resolution"].Message, "unable to resolve datastores")
					require.NotContains(t, checks, "datastore_400_feasibility")
				}
				return
			}
			require.Equal(t, "pass", checks["datastore_200_feasibility"].Outcome)
			require.NotContains(t, checks, "datastore_100_feasibility")
			if tc.wantCensusFailure {
				require.Equal(t, "fail", checks["storageclass_datastore_resolution"].Outcome)
				require.Contains(t, checks["storageclass_datastore_resolution"].Message, "fixture-class")
				return
			}
			require.Len(t, report.StorageClasses, 1)
			require.Equal(t, tc.backend, report.StorageClasses[0].Backend)
			require.Equal(t, "pass", checks["storageclass_datastore_resolution"].Outcome)
			require.Equal(t, tc.localOutcome, checks["local_immediate_binding"].Outcome)
		})
	}
	t.Run("advisory resolves duplicate rows only for reporting", func(t *testing.T) {
		liveClasses.Store(`[{"apiVersion":"storage.k8s.io/v1","kind":"StorageClass","metadata":{"name":"advisory-local"},"provisioner":"csi.opennebula.io","volumeBindingMode":"Immediate","parameters":{"datastoreIDs":"100"}}]`)
		cfg := config.LoadConfiguration()
		cfg.OverrideVal(config.OpenNebulaRPCEndpointVar, provider.URL)
		cfg.OverrideVal(config.OpenNebulaCredentialsVar, "fixture:fixture")
		cfg.OverrideVal(config.CephBridgeIdentitiesVar, "")
		cfg.OverrideVal(config.AllowedDatastoreTypesVar, "local")
		cfg.OverrideVal(config.PreflightLocalImmediateBindingPolicyVar, "warn")
		t.Setenv("ONE_CSI_VALIDATION_CONTROLLER_ALLOWED_DATASTORE_TYPES", "local")
		t.Setenv("ONE_CSI_VALIDATION_CONTROLLER_DATASTORE_SELECTION_POLICY", "ordered")
		t.Setenv("ONE_CSI_VALIDATION_CONTROLLER_FEATURE_GATES", "topologyAccessibility=true")
		exec := &testingexec.FakeExec{LookPathFunc: func(path string) (string, error) { return path, nil }}
		runner := NewPreflightRunner(cfg, exec, PreflightOptions{Datastores: []string{"100"}})
		for _, tc := range []struct{ rows, verdict string }{
			{"", "manual"},
			{fmt.Sprintf(defaultRow, 100), "unverified"},
			{`<DATASTORE><ID>104</ID><NAME>system-conflict</NAME><TYPE>SYSTEM</TYPE><STATE>0</STATE><TM_MAD>ssh</TM_MAD></DATASTORE>`, "unverified"},
		} {
			extraRows.Store(tc.rows)
			report := runner.Run(context.Background())
			require.True(t, report.Passed, "%+v", report.Results)
			require.Len(t, report.StorageClasses, 1)
			require.Equal(t, "local", report.StorageClasses[0].Backend)
			require.Equal(t, tc.verdict, report.StorageClasses[0].ValidationSupport)
		}
	})
}

func TestMandatoryPreflightMirrorsControllerDatastoreKeyRefs(t *testing.T) {
	want := []corev1.EnvVar{
		{Name: config.DefaultDatastoresVar, Value: "200"},
		{Name: config.DatastorePolicyVar, Value: "least-used"},
		{Name: config.DefaultDatastoresVar, ValueFrom: &corev1.EnvVarSource{
			ConfigMapKeyRef: &corev1.ConfigMapKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "settings"}, Key: "default", Optional: boolPtrPreflight(true)},
		}},
		{Name: config.DatastorePolicyVar, ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "preferences"}, Key: "policy", Optional: boolPtrPreflight(false)},
		}},
	}
	const unrelated = "CONTROLLER_ONLY"
	values := map[string]any{
		"driver":     map[string]any{"defaultDatastores": []string{"200"}},
		"preflight":  map[string]any{"enabled": true, "failReleaseOnError": true},
		"controller": preflightControllerEnvValues(t, want[2], corev1.EnvVar{Name: unrelated, Value: "$(POD_NAME)"}, want[3]),
	}
	const prefix = "opennebula-csi/templates/"
	const preflight = prefix + "preflight-job.yaml"
	rendered, err := renderUpgradeChart(t, values)
	require.NoError(t, err)
	var job batchv1.Job
	var controller appsv1.StatefulSet
	require.NoError(t, yaml.UnmarshalStrict([]byte(rendered[preflight]), &job))
	require.NoError(t, yaml.UnmarshalStrict([]byte(rendered[prefix+"csi-controller-server.yaml"]), &controller))
	require.Equal(t, controller.Namespace, job.Namespace)
	assertOrderedOverrides := func(env []corev1.EnvVar, isController bool) {
		t.Helper()
		var matching []corev1.EnvVar
		var hasUnrelated bool
		for _, item := range env {
			switch item.Name {
			case config.DefaultDatastoresVar, config.DatastorePolicyVar, preflightCensusDefaultDatastores, preflightCensusDatastorePolicy:
				matching = append(matching, item)
			case unrelated:
				hasUnrelated = true
			}
		}
		expected := append([]corev1.EnvVar(nil), want...)
		if !isController {
			expected[2].Name = preflightCensusDefaultDatastores
			expected[3].Name = preflightCensusDatastorePolicy
		}
		require.Equal(t, expected, matching)
		require.Equal(t, isController, hasUnrelated)
	}
	assertOrderedOverrides(job.Spec.Template.Spec.Containers[0].Env, false)
	require.Equal(t, "opennebula-csi", controller.Spec.Template.Spec.Containers[0].Name)
	assertOrderedOverrides(controller.Spec.Template.Spec.Containers[0].Env, true)

	values["preflight"] = map[string]any{"enabled": true, "failReleaseOnError": false}
	advisory, err := renderUpgradeChart(t, values)
	require.NoError(t, err)
	delete(values, "controller")
	baseline, err := renderUpgradeChart(t, values)
	require.NoError(t, err)
	const policyAlias = "ONE_CSI_VALIDATION_CONTROLLER_DATASTORE_SELECTION_POLICY"
	ordinary := func(rendered map[string]string, policy string) batchv1.Job {
		t.Helper()
		var job batchv1.Job
		require.NoError(t, yaml.UnmarshalStrict([]byte(rendered[preflight]), &job))
		container := &job.Spec.Template.Spec.Containers[0]
		require.Contains(t, container.Env, corev1.EnvVar{Name: policyAlias, Value: policy})
		container.Env = slices.DeleteFunc(container.Env, func(env corev1.EnvVar) bool { return env.Name == policyAlias })
		return job
	}
	require.Equal(t, ordinary(baseline, "least-used"), ordinary(advisory, "unverified"))
}

func TestMandatoryPreflightRejectsPodDependentDatastoreInputs(t *testing.T) {
	for _, tc := range []struct {
		name, setting string
		env           corev1.EnvVar
	}{
		{name: "fieldRef", setting: "driver.defaultDatastores", env: corev1.EnvVar{
			Name: config.DefaultDatastoresVar, ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}},
		}},
		{name: "resourceFieldRef", setting: "driver.allowedDatastoreTypes", env: corev1.EnvVar{
			Name: config.AllowedDatastoreTypesVar, ValueFrom: &corev1.EnvVarSource{ResourceFieldRef: &corev1.ResourceFieldSelector{Resource: "limits.cpu"}},
		}},
		{name: "dependent literal", setting: "driver.datastoreSelectionPolicy", env: corev1.EnvVar{
			Name: config.DatastorePolicyVar, Value: "$(FIXTURE_VALUE)",
		}},
		{name: "literal with key reference", setting: "driver.defaultDatastores", env: corev1.EnvVar{
			Name: config.DefaultDatastoresVar, Value: "FIXTURE_VALUE", ValueFrom: &corev1.EnvVarSource{
				ConfigMapKeyRef: &corev1.ConfigMapKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "settings"}, Key: "ids"},
			},
		}},
	} {
		for _, source := range []struct{ section, key string }{{"driver", "env"}, {"controller", "extraEnv"}} {
			t.Run(source.section+"/"+tc.name, func(t *testing.T) {
				values := map[string]any{
					"preflight":    map[string]any{"enabled": true, "failReleaseOnError": true},
					source.section: map[string]any{source.key: preflightControllerEnvValues(t, tc.env)["extraEnv"]},
				}
				_, err := renderUpgradeChart(t, values)
				require.ErrorContains(t, err, "mandatory preflight cannot mirror "+source.section+"."+source.key+" "+tc.env.Name)
				require.ErrorContains(t, err, "shared "+tc.setting+" setting")
				require.NotContains(t, err.Error(), "FIXTURE_VALUE")
				values["preflight"] = map[string]any{"enabled": true, "failReleaseOnError": false}
				_, err = renderUpgradeChart(t, values)
				require.NoError(t, err)
				values["preflight"] = map[string]any{"enabled": false, "failReleaseOnError": true}
				_, err = renderUpgradeChart(t, values)
				require.NoError(t, err)
			})
		}
	}
}

func TestMandatoryPreflightReservesCensusAliases(t *testing.T) {
	for _, source := range []struct{ section, key string }{{"driver", "env"}, {"controller", "extraEnv"}} {
		for _, alias := range []string{preflightCensusDefaultDatastores, preflightCensusAllowedTypes, preflightCensusDatastorePolicy} {
			t.Run(source.section+"/"+alias, func(t *testing.T) {
				values := map[string]any{
					"preflight":    map[string]any{"enabled": true, "failReleaseOnError": true},
					source.section: map[string]any{source.key: preflightControllerEnvValues(t, corev1.EnvVar{Name: alias, Value: "fixture-override"})["extraEnv"]},
				}
				_, err := renderUpgradeChart(t, values)
				require.ErrorContains(t, err, "mandatory preflight reserves "+alias+" in "+source.section+"."+source.key)
				require.NotContains(t, err.Error(), "fixture-override")
				values["preflight"] = map[string]any{"enabled": true, "failReleaseOnError": false}
				_, err = renderUpgradeChart(t, values)
				require.NoError(t, err)
			})
		}
	}
}

func TestMandatoryPreflightAcceptsNullDatastoreEnvSources(t *testing.T) {
	selector := map[string]any{"name": "settings", "key": "datastore-ids", "optional": true}
	objectRef := corev1.LocalObjectReference{Name: "settings"}
	configMapSource := &corev1.EnvVarSource{ConfigMapKeyRef: &corev1.ConfigMapKeySelector{
		LocalObjectReference: objectRef, Key: "datastore-ids", Optional: boolPtrPreflight(true),
	}}
	secretSource := &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
		LocalObjectReference: objectRef, Key: "datastore-ids", Optional: boolPtrPreflight(true),
	}}
	for _, tc := range []struct {
		name      string
		value     any
		valueFrom any
		want      corev1.EnvVar
	}{
		{name: "null literal", valueFrom: map[string]any{"secretKeyRef": selector}, want: corev1.EnvVar{ValueFrom: secretSource}},
		{name: "null valueFrom", value: "100", want: corev1.EnvVar{Value: "100"}},
		{name: "null sibling references", valueFrom: map[string]any{
			"configMapKeyRef": selector, "secretKeyRef": nil, "fieldRef": nil, "resourceFieldRef": nil,
		}, want: corev1.EnvVar{ValueFrom: configMapSource}},
		{name: "null ConfigMap reference", valueFrom: map[string]any{"secretKeyRef": selector, "configMapKeyRef": nil},
			want: corev1.EnvVar{ValueFrom: secretSource}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entry := map[string]any{"name": config.DefaultDatastoresVar, "value": tc.value, "valueFrom": tc.valueFrom}
			rendered, err := renderUpgradeChart(t, map[string]any{
				"preflight":  map[string]any{"enabled": true, "failReleaseOnError": true},
				"driver":     map[string]any{"env": []any{entry}},
				"controller": map[string]any{"extraEnv": []any{entry}},
			})
			require.NoError(t, err)
			var job batchv1.Job
			require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/preflight-job.yaml"]), &job))
			var refs []corev1.EnvVar
			for _, env := range job.Spec.Template.Spec.Containers[0].Env {
				if env.Name == config.DefaultDatastoresVar || env.Name == preflightCensusDefaultDatastores {
					refs = append(refs, env)
				}
			}
			shared, census := tc.want, tc.want
			shared.Name, census.Name = config.DefaultDatastoresVar, preflightCensusDefaultDatastores
			require.Equal(t, []corev1.EnvVar{shared, census}, refs)
		})
	}
}

func TestPreflightImageIdentity(t *testing.T) {
	const repository, mirror, tag = "registry.example/csi", "mirror.example/csi", "candidate"
	digest := "sha256:" + strings.Repeat("a", 64)
	otherDigest := "sha256:" + strings.Repeat("b", 64)
	uppercaseDigest := "sha256:" + strings.Repeat("A", 64)
	for _, tc := range []struct {
		name, controllerDigest, wantImage string
		override                          map[string]any
		advisory, disabled, reject        bool
	}{
		{name: "default inheritance", wantImage: repository + ":" + tag},
		{name: "digest inheritance", controllerDigest: digest, wantImage: repository + "@" + digest},
		{name: "identical explicit reference", override: map[string]any{"repository": repository, "tag": tag}, wantImage: repository + ":" + tag},
		{name: "pinned mirror", controllerDigest: digest, override: map[string]any{"repository": mirror, "digest": digest}, wantImage: mirror + "@" + digest},
		{name: "different digest", controllerDigest: digest, override: map[string]any{"repository": repository, "digest": otherDigest}, reject: true},
		{name: "matching digest only", controllerDigest: digest, override: map[string]any{"digest": digest}, wantImage: repository + "@" + digest},
		{name: "different digest only", controllerDigest: digest, override: map[string]any{"digest": otherDigest}, reject: true},
		{name: "digest only with tagged controller", override: map[string]any{"digest": otherDigest}, reject: true},
		{name: "different tag only", override: map[string]any{"tag": "other"}, reject: true},
		{name: "same tag different repository", override: map[string]any{"repository": mirror}, reject: true},
		{name: "unpinned mirror", controllerDigest: digest, override: map[string]any{"repository": mirror}, reject: true},
		{name: "invalid matching digests", controllerDigest: uppercaseDigest, override: map[string]any{"repository": mirror, "digest": uppercaseDigest}, reject: true},
		{name: "advisory repository only", override: map[string]any{"repository": mirror}, advisory: true, wantImage: mirror + ":" + tag},
		{name: "advisory repository and digest", controllerDigest: digest, override: map[string]any{"repository": mirror, "digest": otherDigest}, advisory: true, wantImage: mirror + "@" + otherDigest},
		{name: "advisory tag only", controllerDigest: digest, override: map[string]any{"tag": "advisory"}, advisory: true, wantImage: repository + ":advisory"},
		{name: "advisory digest only with pinned controller", controllerDigest: digest, override: map[string]any{"digest": otherDigest}, advisory: true, wantImage: repository + "@" + digest},
		{name: "advisory digest only with tagged controller", override: map[string]any{"digest": otherDigest}, advisory: true, wantImage: repository + ":" + tag},
		{name: "disabled override", override: map[string]any{"repository": mirror}, disabled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			preflight := map[string]any{"enabled": !tc.disabled, "failReleaseOnError": !tc.advisory}
			if tc.override != nil {
				preflight["image"] = tc.override
			}
			rendered, err := renderUpgradeChart(t, map[string]any{
				"image":     map[string]any{"repository": repository, "tag": tag, "digest": tc.controllerDigest},
				"preflight": preflight,
			})
			if tc.reject {
				require.ErrorContains(t, err, "leave preflight.image unset to inherit it or use a mirror pinned to the controller image's digest")
				return
			}
			require.NoError(t, err)
			var controller appsv1.StatefulSet
			require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/csi-controller-server.yaml"]), &controller))
			wantController := repository + ":" + tag
			if tc.controllerDigest != "" {
				wantController = repository + "@" + tc.controllerDigest
			}
			require.Equal(t, "opennebula-csi", controller.Spec.Template.Spec.Containers[0].Name)
			require.Equal(t, wantController, controller.Spec.Template.Spec.Containers[0].Image)
			jobManifest := rendered["opennebula-csi/templates/preflight-job.yaml"]
			if tc.disabled {
				require.Empty(t, releaseutil.SplitManifests(jobManifest))
				return
			}
			var job batchv1.Job
			require.NoError(t, yaml.UnmarshalStrict([]byte(jobManifest), &job))
			require.Len(t, job.Spec.Template.Spec.Containers, 1)
			require.Equal(t, tc.wantImage, job.Spec.Template.Spec.Containers[0].Image)
			if !tc.advisory {
				require.Contains(t, job.Spec.Template.Spec.Containers[0].Args, "--preflight-require-pending-storageclasses")
			}
		})
	}
}

func TestReconcileImageRequiresRepositoryOrTagOverride(t *testing.T) {
	const repository = "registry.example/csi"
	mainDigest := "sha256:" + strings.Repeat("a", 64)
	digest := "sha256:" + strings.Repeat("b", 64)
	for _, tc := range []struct {
		name, want string
		override   map[string]any
	}{
		{name: "digest only", override: map[string]any{"digest": digest}, want: repository + "@" + mainDigest},
		{name: "repository and digest", override: map[string]any{"repository": "mirror.example/csi", "digest": digest}, want: "mirror.example/csi@" + digest},
		{name: "tag only", override: map[string]any{"tag": "reconcile"}, want: repository + ":reconcile"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rendered, err := renderUpgradeChart(t, map[string]any{
				"image":                 map[string]any{"repository": repository, "digest": mainDigest},
				"storageClassReconcile": map[string]any{"enabled": true, "image": tc.override},
				"storageClasses":        []any{map[string]any{"name": "fixture", "parameters": map[string]any{"datastoreIDs": "100"}}},
			})
			require.NoError(t, err)
			var job batchv1.Job
			require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/storageclass-reconcile-job.yaml"]), &job))
			require.Len(t, job.Spec.Template.Spec.Containers, 1)
			require.Equal(t, tc.want, job.Spec.Template.Spec.Containers[0].Image)
		})
	}
}

func TestMandatoryPreflightFailsUnresolvedStorageClassDatastores(t *testing.T) {
	const invalidSelector = "unresolvable-fixture-datastore"
	class := storagev1.StorageClass{
		ObjectMeta: metav1.ObjectMeta{Name: "fixture"}, Provisioner: DefaultDriverName,
		Parameters: map[string]string{storageClassParamDatastoreIDs: invalidSelector},
	}
	for _, source := range []string{"live", "pending", "advisory"} {
		t.Run(source, func(t *testing.T) {
			cfg := config.LoadConfiguration()
			cfg.OverrideVal(config.PreflightLocalImmediateBindingPolicyVar, "fail")
			opts := PreflightOptions{RequirePendingStorageClasses: source != "advisory"}
			var objects []runtime.Object
			if source == "pending" {
				opts.PendingStorageClasses = []storagev1.StorageClass{class}
			} else {
				objects = append(objects, &class)
			}
			runner := NewPreflightRunner(cfg, nil, opts)
			_, checks := runPreflightStorageClassAudit(runner, fake.NewSimpleClientset(objects...), nil)
			require.Equal(t, "pass", checks["local_immediate_binding"].Outcome)
			const check = "storageclass_datastore_resolution"
			if source == "advisory" {
				require.NotContains(t, checks, check)
				return
			}
			require.Equal(t, "fail", checks[check].Outcome)
			require.Contains(t, checks[check].Message, "StorageClasses: fixture")
			require.NotContains(t, checks[check].Message, invalidSelector)
		})
	}
}

func preflightControllerEnvValues(t *testing.T, env ...corev1.EnvVar) map[string]any {
	t.Helper()
	encoded, err := yaml.Marshal(map[string]any{"extraEnv": env})
	require.NoError(t, err)
	values, err := chartutil.ReadValues(encoded)
	require.NoError(t, err)
	return values.AsMap()
}

func TestPendingStorageClassProjectionOmitsUnusedData(t *testing.T) {
	const annotation = "discarded-annotation"
	largeAnnotation := annotation + strings.Repeat("x", 140*1024)
	rendered, err := renderMandatoryPreflightClasses(t,
		map[string]any{
			"name":                 "bounded",
			"volumeBindingMode":    "WaitForFirstConsumer",
			"allowVolumeExpansion": true,
			"reclaimPolicy":        "Retain",
			"annotations":          map[string]any{"fixture.example/annotation": largeAnnotation},
			"labels":               map[string]any{"fixture.example/label": "discarded-label"},
			"mountOptions":         []any{"discarded-mount"},
			"allowedTopologies": []any{map[string]any{"matchLabelExpressions": []any{
				map[string]any{"key": "fixture.example/topology", "values": []any{"discarded-topology"}},
			}}},
			"parameters": map[string]any{
				storageClassParamDatastoreIDs:                300,
				storageClassParamDatastoreSelectionPolicy:    "ordered",
				storageClassParamCephFSMounter:               "fuse",
				preflightBackendDriverParameter:              "cephfs",
				preflightProvisionerSecretNameParameter:      " provisioner-fixture-name ",
				preflightProvisionerSecretNSParameter:        "provisioner-fixture-namespace",
				preflightNodeStageSecretNameParameter:        "node-stage-fixture-name",
				preflightNodeStageSecretNSParameter:          "node-stage-fixture-namespace",
				preflightControllerExpandSecretNameParameter: "expansion-fixture-name",
				preflightControllerExpandSecretNSParameter:   "expansion-fixture-namespace",
				"unrelatedParameter":                         "discarded-parameter",
			},
		},
		map[string]any{
			"name": "whitespace",
			"parameters": map[string]any{
				preflightNodeStageSecretNameParameter: " \t ",
				preflightNodeStageSecretNSParameter:   "namespace-only-fixture",
			},
		},
	)
	require.NoError(t, err)
	var ordinary storagev1.StorageClass
	documents := releaseutil.SplitManifests(rendered["opennebula-csi/templates/csi-storageclass.yaml"])
	require.Len(t, documents, 2)
	require.NoError(t, yaml.UnmarshalStrict([]byte(documents["manifest-0"]), &ordinary))
	require.Equal(t, "bounded", ordinary.Name)
	require.Equal(t, largeAnnotation, ordinary.Annotations["fixture.example/annotation"])
	encoded := pendingStorageClassJobInput(t, rendered)
	require.Less(t, len(encoded), 2048)
	for _, omitted := range []string{
		annotation, "discarded-label", "discarded-mount", "discarded-topology", "discarded-parameter",
		"provisioner-fixture-name", "provisioner-fixture-namespace", "node-stage-fixture-name", "node-stage-fixture-namespace",
		"expansion-fixture-name", "expansion-fixture-namespace", "namespace-only-fixture",
	} {
		require.NotContains(t, encoded, omitted)
	}
	projected, err := ParsePendingStorageClasses(encoded)
	require.NoError(t, err)
	waiting := storagev1.VolumeBindingWaitForFirstConsumer
	immediate := storagev1.VolumeBindingImmediate
	require.Equal(t, []storagev1.StorageClass{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "bounded"}, Provisioner: DefaultDriverName,
			VolumeBindingMode: &waiting, AllowVolumeExpansion: boolPtrPreflight(true),
			AllowedTopologies: []corev1.TopologySelectorTerm{{}},
			Parameters: map[string]string{
				storageClassParamDatastoreIDs:                "300",
				storageClassParamDatastoreSelectionPolicy:    "ordered",
				storageClassParamCephFSMounter:               "fuse",
				preflightBackendDriverParameter:              "cephfs",
				preflightProvisionerSecretNameParameter:      "present",
				preflightProvisionerSecretNSParameter:        "present",
				preflightNodeStageSecretNameParameter:        "present",
				preflightNodeStageSecretNSParameter:          "present",
				preflightControllerExpandSecretNameParameter: "present",
				preflightControllerExpandSecretNSParameter:   "present",
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "whitespace"}, Provisioner: DefaultDriverName,
			VolumeBindingMode: &immediate, AllowVolumeExpansion: boolPtrPreflight(false),
			Parameters: map[string]string{preflightNodeStageSecretNSParameter: "present"},
		},
	}, projected)
}

func TestPendingStorageClassProjectionLimitIncludesDollarEscaping(t *testing.T) {
	const limit = 96 * 1024
	params := map[string]any{storageClassParamCephFSMounter: "$"}
	class := map[string]any{"name": "bounded", "parameters": params}
	rendered, err := renderMandatoryPreflightClasses(t, class)
	require.NoError(t, err)
	baseSize := len(pendingStorageClassJobInput(t, rendered))
	require.Less(t, baseSize, limit)

	params[storageClassParamCephFSMounter] = "$" + strings.Repeat("x", limit-baseSize)
	rendered, err = renderMandatoryPreflightClasses(t, class)
	require.NoError(t, err)
	require.Len(t, pendingStorageClassJobInput(t, rendered), limit)

	params[storageClassParamCephFSMounter] = strings.Repeat("$", limit/2)
	_, err = renderMandatoryPreflightClasses(t, class)
	require.ErrorContains(t, err, "configured storageClasses projection is too large for mandatory preflight")
	require.ErrorContains(t, err, "exceeds the 96 KiB (98304 bytes) limit")
	require.Regexp(t, "encoded size [0-9]+ bytes", err.Error())
}

func TestValidationClassTopologyAndControllerSelectionSurviveChartProjection(t *testing.T) {
	terms := func(values ...string) []any {
		return []any{map[string]any{"matchLabelExpressions": []any{
			map[string]any{"key": opennebula.SystemDatastoreTopologyKey, "values": values},
		}}}
	}
	classes := []any{
		map[string]any{"name": "disjoint", "parameters": map[string]any{"datastoreIDs": "100"}, "allowedTopologies": terms("105")},
		map[string]any{"name": "compatible", "parameters": map[string]any{"datastoreIDs": "100", "datastoreSelectionPolicy": "ordered"}, "allowedTopologies": terms("104", "105")},
		map[string]any{"name": "unsupported-term", "parameters": map[string]any{"datastoreIDs": "100"}, "allowedTopologies": []any{map[string]any{"matchLabelExpressions": []any{
			map[string]any{"key": "fixture.example/zone", "values": []string{"private-zone"}},
		}}}},
	}
	rendered, err := renderUpgradeChart(t, map[string]any{
		"inventoryController": map[string]any{"enabled": true},
		"controller": preflightControllerEnvValues(t, corev1.EnvVar{Name: config.AllowedDatastoreTypesVar, Value: "local"},
			corev1.EnvVar{Name: config.DatastorePolicyVar, Value: "ordred"}),
		"preflight":      map[string]any{"enabled": true, "failReleaseOnError": true},
		"storageClasses": classes,
	})
	require.NoError(t, err)
	var deployment appsv1.Deployment
	require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/inventory-controller.yaml"]), &deployment))
	inventorySelectionEnv := map[string]string{}
	for _, entry := range deployment.Spec.Template.Spec.Containers[0].Env {
		if strings.HasPrefix(entry.Name, "ONE_CSI_VALIDATION_CONTROLLER_") {
			require.Nil(t, entry.ValueFrom)
			inventorySelectionEnv[entry.Name] = entry.Value
		}
	}
	require.Equal(t, "local", inventorySelectionEnv["ONE_CSI_VALIDATION_CONTROLLER_ALLOWED_DATASTORE_TYPES"])
	require.Equal(t, "ordred", inventorySelectionEnv["ONE_CSI_VALIDATION_CONTROLLER_DATASTORE_SELECTION_POLICY"])
	projected, err := ParsePendingStorageClasses(pendingStorageClassJobInput(t, rendered))
	require.NoError(t, err)
	require.Len(t, projected, len(classes))
	require.Equal(t, []corev1.TopologySelectorTerm{{}}, projected[2].AllowedTopologies)

	var live []runtime.Object
	for _, document := range releaseutil.SplitManifests(rendered["opennebula-csi/templates/csi-storageclass.yaml"]) {
		var class storagev1.StorageClass
		require.NoError(t, yaml.UnmarshalStrict([]byte(document), &class))
		live = append(live, &class)
	}
	pool := []datastoreSchema.Datastore{
		newPreflightDatastore(100, "images", "fs", "ssh", "IMAGE", map[string]string{"COMPATIBLE_SYS_DS": "104"}),
		newPreflightDatastore(104, "system", "", "ssh", "SYSTEM", nil),
	}
	for _, allowed := range []string{"local", "ceph"} {
		t.Run(allowed, func(t *testing.T) {
			t.Setenv(preflightCensusAllowedTypes, allowed)
			t.Setenv("ONE_CSI_VALIDATION_CONTROLLER_ALLOWED_DATASTORE_TYPES", allowed)
			t.Setenv(preflightCensusDatastorePolicy, inventorySelectionEnv["ONE_CSI_VALIDATION_CONTROLLER_DATASTORE_SELECTION_POLICY"])
			cfg := config.LoadConfiguration()
			runner := NewPreflightRunner(cfg, nil, PreflightOptions{RequirePendingStorageClasses: true, PendingStorageClasses: projected})
			for _, client := range []*fake.Clientset{fake.NewSimpleClientset(live...), fake.NewSimpleClientset()} {
				summaries, checks := runPreflightStorageClassAudit(runner, client, pool)
				require.Equal(t, "fail", checks["storageclass_datastore_resolution"].Outcome)
				require.Len(t, summaries, len(classes))
				for _, summary := range summaries {
					want := "unverified"
					if summary.Name == "compatible" && allowed == "local" {
						want = "manual"
					}
					require.Equal(t, want, summary.ValidationSupport, summary.Name)
					if summary.Name == "disjoint" && allowed == "local" {
						require.Contains(t, summary.Warnings, "storage class topology does not match verified system datastores")
					}
				}
			}
		})
	}
	for _, tc := range []struct {
		name, types, policy, gate, disjoint, compatible string
		mandatory                                       bool
	}{
		{"mandatory disabled topology", "local", "ordered", "false", "manual", "manual", true},
		{"mandatory enabled topology", "local", "ordered", "true", "unverified", "manual", true},
		{"advisory disabled topology", "local", "ordered", "false", "manual", "manual", false},
		{"advisory enabled topology", "local", "ordered", "true", "unverified", "manual", false},
		{"advisory excludes local", "ceph", "ordered", "false", "unverified", "unverified", false},
		{"advisory unknown policy", "local", "unverified", "false", "unverified", "manual", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rendered, err := renderUpgradeChart(t, map[string]any{
				"inventoryController": map[string]any{"enabled": true},
				"controller": preflightControllerEnvValues(t,
					corev1.EnvVar{Name: config.AllowedDatastoreTypesVar, Value: tc.types},
					corev1.EnvVar{Name: config.DatastorePolicyVar, Value: tc.policy},
					corev1.EnvVar{Name: config.FeatureGatesVar, Value: "topologyAccessibility=" + tc.gate}),
				"preflight":      map[string]any{"enabled": true, "failReleaseOnError": tc.mandatory},
				"storageClasses": classes,
			})
			require.NoError(t, err)
			var job batchv1.Job
			var inventory appsv1.Deployment
			require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/preflight-job.yaml"]), &job))
			require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/inventory-controller.yaml"]), &inventory))
			for workload, env := range map[string][]corev1.EnvVar{
				"preflight": job.Spec.Template.Spec.Containers[0].Env,
				"inventory": inventory.Spec.Template.Spec.Containers[0].Env,
			} {
				t.Run(workload, func(t *testing.T) {
					aliases := map[string]string{}
					for _, e := range env {
						if strings.HasPrefix(e.Name, "ONE_CSI_VALIDATION_CONTROLLER_") {
							require.Nil(t, e.ValueFrom)
							t.Setenv(e.Name, e.Value)
							aliases[e.Name] = e.Value
						}
					}
					require.Len(t, aliases, 3)
					cfg := config.LoadConfiguration()
					cfg.OverrideVal(config.AllowedDatastoreTypesVar, "local,ceph")
					runner := NewPreflightRunner(cfg, nil, PreflightOptions{RequirePendingStorageClasses: tc.mandatory, PendingStorageClasses: projected})
					clients := []*fake.Clientset{fake.NewSimpleClientset(live...)}
					if tc.mandatory {
						clients = append(clients, fake.NewSimpleClientset())
					}
					for _, client := range clients {
						summaries, checks := runPreflightStorageClassAudit(runner, client, pool)
						if tc.mandatory {
							require.Equal(t, "pass", checks["storageclass_datastore_resolution"].Outcome)
						} else {
							require.NotContains(t, checks, "storageclass_datastore_resolution")
						}
						require.Len(t, summaries, len(classes))
						for _, summary := range summaries {
							if summary.Name == "compatible" {
								require.Equal(t, tc.compatible, summary.ValidationSupport)
							} else {
								require.Equal(t, tc.disjoint, summary.ValidationSupport, summary.Name)
							}
						}
					}
				})
			}
		})
	}
}

func TestValidationSelectionReferencesRespectExistingAccess(t *testing.T) {
	for _, setting := range []struct{ key, alias, fallback string }{
		{config.AllowedDatastoreTypesVar, "ONE_CSI_VALIDATION_CONTROLLER_ALLOWED_DATASTORE_TYPES", "local"},
		{config.DatastorePolicyVar, "ONE_CSI_VALIDATION_CONTROLLER_DATASTORE_SELECTION_POLICY", "ordered"},
	} {
		for _, source := range []string{"existing optional ConfigMap", "new ConfigMap", "Secret"} {
			t.Run(setting.key+"/"+source, func(t *testing.T) {
				keyRef := map[string]any{"name": "controller-selection", "key": "selection", "optional": true}
				sourceName := "configMapKeyRef"
				ref := map[string]any{"configMapKeyRef": keyRef, "secretKeyRef": nil}
				if source == "Secret" {
					sourceName = "secretKeyRef"
					ref = map[string]any{"secretKeyRef": keyRef, "configMapKeyRef": nil}
				}
				controller := map[string]any{"extraEnv": []any{map[string]any{"name": setting.key, "valueFrom": ref}}}
				inventory := map[string]any{"enabled": true, "extraEnv": []any{map[string]any{"name": setting.key, "value": "wrong-inventory-default"}}}
				if source == "existing optional ConfigMap" {
					inventory["extraEnv"] = append(inventory["extraEnv"].([]any), map[string]any{
						"name": "EXISTING_SELECTION_SOURCE", "valueFrom": map[string]any{sourceName: keyRef},
					})
				}
				rendered, err := renderUpgradeChart(t, map[string]any{
					"driver":     map[string]any{"allowedDatastoreTypes": []string{"local"}, "datastoreSelectionPolicy": "ordered"},
					"controller": controller, "inventoryController": inventory,
					"featureGates":   map[string]any{"topologyAccessibility": false},
					"preflight":      map[string]any{"enabled": true, "failReleaseOnError": true},
					"storageClasses": []any{map[string]any{"name": "validated", "parameters": map[string]any{"datastoreIDs": "100"}}},
				})
				require.NoError(t, err)
				var deployment appsv1.Deployment
				require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/inventory-controller.yaml"]), &deployment))
				var job batchv1.Job
				require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/preflight-job.yaml"]), &job))
				var renderedAliases [][]corev1.EnvVar
				for _, env := range [][]corev1.EnvVar{deployment.Spec.Template.Spec.Containers[0].Env, job.Spec.Template.Spec.Containers[0].Env} {
					var aliases []corev1.EnvVar
					for _, entry := range env {
						if entry.Name == setting.alias {
							aliases = append(aliases, entry)
						}
						if entry.Name == "ONE_CSI_VALIDATION_CONTROLLER_FEATURE_GATES" {
							require.False(t, config.TopologyAccessibility(entry.Value))
							t.Setenv(entry.Name, entry.Value)
						}
					}
					renderedAliases = append(renderedAliases, aliases)
				}
				require.Equal(t, renderedAliases[0], renderedAliases[1])
				aliases := renderedAliases[0]
				want := "unverified"
				if source == "existing optional ConfigMap" {
					require.Len(t, aliases, 2)
					require.Equal(t, setting.fallback, aliases[0].Value)
					require.NotNil(t, aliases[1].ValueFrom)
					require.Nil(t, aliases[1].ValueFrom.SecretKeyRef)
					require.Equal(t, "selection", aliases[1].ValueFrom.ConfigMapKeyRef.Key)
					require.True(t, *aliases[1].ValueFrom.ConfigMapKeyRef.Optional)
					want = "manual"
				} else {
					require.Equal(t, []corev1.EnvVar{{Name: setting.alias, Value: "unverified"}}, aliases)
				}
				for _, alias := range aliases {
					if alias.ValueFrom == nil {
						t.Setenv(alias.Name, alias.Value)
					}
				}
				cfg := config.LoadConfiguration()
				cfg.OverrideVal(config.AllowedDatastoreTypesVar, "local")
				cfg.OverrideVal(config.DatastorePolicyVar, "ordered")
				projected, err := ParsePendingStorageClasses(pendingStorageClassJobInput(t, rendered))
				require.NoError(t, err)
				runner := NewPreflightRunner(cfg, nil, PreflightOptions{RequirePendingStorageClasses: true, PendingStorageClasses: projected})
				summaries, checks := runPreflightStorageClassAudit(runner, fake.NewSimpleClientset(), []datastoreSchema.Datastore{
					newPreflightDatastore(100, "images", "fs", "ssh", "IMAGE", nil),
				})
				require.Equal(t, "pass", checks["storageclass_datastore_resolution"].Outcome)
				require.Len(t, summaries, 1)
				require.Equal(t, want, summaries[0].ValidationSupport)
			})
		}
	}
}

func TestValidationSelectionMirrorsSharedSecretReferences(t *testing.T) {
	for _, mandatory := range []bool{false, true} {
		for _, setting := range []struct{ key, alias, secretKey string }{
			{config.AllowedDatastoreTypesVar, "ONE_CSI_VALIDATION_CONTROLLER_ALLOWED_DATASTORE_TYPES", "types"},
			{config.DatastorePolicyVar, "ONE_CSI_VALIDATION_CONTROLLER_DATASTORE_SELECTION_POLICY", "policy"},
			{config.FeatureGatesVar, "ONE_CSI_VALIDATION_CONTROLLER_FEATURE_GATES", "gates"},
		} {
			t.Run(fmt.Sprintf("%s/mandatory=%t", setting.key, mandatory), func(t *testing.T) {
				shared := &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: "shared-selection"},
					Key:                  setting.secretKey,
					Optional:             boolPtrPreflight(true),
				}
				for _, scope := range []string{"shared setting", "shared controller override", "different key", "required override"} {
					t.Run(scope, func(t *testing.T) {
						sharedEnv := corev1.EnvVar{Name: setting.key, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: shared}}
						override := sharedEnv.DeepCopy()
						var controller map[string]any
						if scope != "shared setting" {
							sharedEnv.Name = "EXISTING_SHARED_SELECTION"
							if scope == "different key" {
								override.ValueFrom.SecretKeyRef.Key = "unshared"
							}
							if scope == "required override" {
								override.ValueFrom.SecretKeyRef.Optional = boolPtrPreflight(false)
							}
							controller = preflightControllerEnvValues(t, *override)
						}
						rendered, err := renderUpgradeChart(t, map[string]any{
							"driver": map[string]any{
								"env":                      preflightControllerEnvValues(t, sharedEnv)["extraEnv"],
								"allowedDatastoreTypes":    []string{"local"},
								"datastoreSelectionPolicy": "ordered",
							},
							"controller":          controller,
							"featureGates":        map[string]any{"topologyAccessibility": false},
							"inventoryController": map[string]any{"enabled": true},
							"preflight":           map[string]any{"enabled": true, "failReleaseOnError": mandatory},
						})
						require.NoError(t, err)
						var deployment appsv1.Deployment
						require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/inventory-controller.yaml"]), &deployment))
						var job batchv1.Job
						require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/preflight-job.yaml"]), &job))
						for _, env := range [][]corev1.EnvVar{deployment.Spec.Template.Spec.Containers[0].Env, job.Spec.Template.Spec.Containers[0].Env} {
							var aliases []corev1.EnvVar
							for _, entry := range env {
								if entry.Name == setting.alias {
									aliases = append(aliases, entry)
								}
							}
							if scope == "different key" || scope == "required override" {
								require.Equal(t, []corev1.EnvVar{{Name: setting.alias, Value: "unverified"}}, aliases)
								continue
							}
							require.Len(t, aliases, 2)
							require.Nil(t, aliases[0].ValueFrom)
							switch setting.secretKey {
							case "types":
								require.Equal(t, "local", aliases[0].Value)
							case "policy":
								require.Equal(t, "ordered", aliases[0].Value)
							case "gates":
								require.NotEmpty(t, aliases[0].Value)
								require.False(t, config.TopologyAccessibility(aliases[0].Value))
							}
							require.Equal(t, corev1.EnvVar{Name: setting.alias, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: shared}}, aliases[1])
						}
					})
				}
			})
		}
	}
}

func TestPendingStorageClassProjectionPreservesAuditVerdicts(t *testing.T) {
	pool := []datastoreSchema.Datastore{
		newPreflightDatastore(100, "local-a", "fs", "local", "IMAGE", nil),
		newPreflightDatastore(200, "ceph-a", "ceph", "ceph", "IMAGE", map[string]string{
			"DISK_TYPE": "RBD", "POOL_NAME": "fixture-pool", "CEPH_HOST": "fixture-monitor",
			"CEPH_USER": "fixture-user", "CEPH_SECRET": "fixture-reference", "BRIDGE_LIST": "192.0.2.10",
		}),
		newPreflightDatastore(300, "cephfs-a", "fs", "shared", "FILE", map[string]string{
			"SPARKAI_CSI_SHARE_BACKEND": "cephfs", "SPARKAI_CSI_CEPHFS_FS_NAME": "cephfs-prod",
			"SPARKAI_CSI_CEPHFS_ROOT_PATH": "/kubernetes", "SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP": "csi", "CEPH_HOST": "mon1,mon2",
		}),
	}
	procFile := filepath.Join(t.TempDir(), "filesystems")
	require.NoError(t, os.WriteFile(procFile, []byte("nodev\tceph\n"), 0o644))
	oldProc := sharedFilesystemProcFilesystemsPath
	sharedFilesystemProcFilesystemsPath = procFile
	t.Cleanup(func() { sharedFilesystemProcFilesystemsPath = oldProc })

	cases := []struct {
		name, ids, backend, mounter, local, kernel string
		selector, selection                        string
		mismatch                                   bool
	}{
		{name: "local", ids: "100", backend: "local", local: "fail", kernel: "skip"},
		{name: "rbd", ids: "200", backend: "ceph-rbd", local: "pass", kernel: "skip"},
		{name: "fuse", ids: "300", backend: "cephfs", mounter: "fuse", local: "pass", kernel: "skip"},
		{name: "kernel", ids: "300", backend: "cephfs", mounter: "kernel", local: "pass", kernel: "pass"},
		{name: "kernel-with-group", ids: "300", backend: "cephfs", mounter: "kernel", local: "pass", kernel: "pass", selector: storageClassParamSharedFilesystemGroup, selection: "fixture-subvolume-group"},
		{name: "disk-with-driver", ids: "100", backend: "local", local: "pass", kernel: "skip", mismatch: true, selector: preflightBackendDriverParameter, selection: "cephfs"},
		{name: "disk-with-path", ids: "100", backend: "local", local: "pass", kernel: "skip", mismatch: true, selector: storageClassParamSharedFilesystemPath, selection: "/fixture/nonprojected/path"},
		{name: "disk-with-group", ids: "100", backend: "local", local: "pass", kernel: "skip", mismatch: true, selector: storageClassParamSharedFilesystemGroup, selection: "fixture-subvolume-group"},
		{name: "local-and-cephfs", ids: "100,300", backend: "mixed", local: "pass", kernel: "skip"},
		{name: "local-and-rbd", ids: "100,200", backend: "mixed", local: "fail", kernel: "skip"},
	}
	classes := make([]any, 0, len(cases))
	for _, tc := range cases {
		bindingMode := storagev1.VolumeBindingImmediate
		if tc.name == "local-and-cephfs" || tc.mismatch {
			bindingMode = storagev1.VolumeBindingWaitForFirstConsumer
		}
		params := map[string]any{storageClassParamDatastoreIDs: tc.ids, storageClassParamCephFSMounter: tc.mounter}
		if tc.mismatch {
			params[storageClassParamCephFSMounter] = "kernel"
		}
		if tc.selector != "" {
			params[tc.selector] = tc.selection
		}
		classes = append(classes, map[string]any{
			"name":              tc.name,
			"volumeBindingMode": string(bindingMode),
			"parameters":        params,
		})
	}
	rendered, err := renderMandatoryPreflightClasses(t, classes...)
	require.NoError(t, err)
	ordinary := map[string]storagev1.StorageClass{}
	for _, document := range releaseutil.SplitManifests(rendered["opennebula-csi/templates/csi-storageclass.yaml"]) {
		var class storagev1.StorageClass
		require.NoError(t, yaml.UnmarshalStrict([]byte(document), &class))
		ordinary[class.Name] = class
	}
	projected, err := ParsePendingStorageClasses(pendingStorageClassJobInput(t, rendered))
	require.NoError(t, err)
	require.Len(t, projected, len(cases))
	cfg := config.LoadConfiguration()
	cfg.OverrideVal(config.PreflightLocalImmediateBindingPolicyVar, "fail")
	cfg.OverrideVal(config.AllowedDatastoreTypesVar, "local,ceph,cephfs")
	cfg.OverrideVal(config.FeatureGatesVar, "cephfsKernelMounts=false")
	exec := &testingexec.FakeExec{LookPathFunc: func(path string) (string, error) { return path, nil }}

	for index, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			liveClass := ordinary[tc.name]
			pendingClass := projected[index]
			require.Equal(t, tc.name, pendingClass.Name)
			require.Equal(t, tc.name, liveClass.Name)
			if tc.selector == storageClassParamSharedFilesystemPath || tc.selector == storageClassParamSharedFilesystemGroup {
				require.Equal(t, tc.selection, liveClass.Parameters[tc.selector])
				require.Equal(t, "present", pendingClass.Parameters[tc.selector])
			}
			liveRunner := NewPreflightRunner(cfg, exec, PreflightOptions{})
			live, liveChecks := runPreflightStorageClassAudit(liveRunner, fake.NewSimpleClientset(&liveClass), pool)
			pendingRunner := NewPreflightRunner(cfg, exec, PreflightOptions{
				PendingStorageClasses: []storagev1.StorageClass{pendingClass}, PendingStorageClassesConfigured: true, RequirePendingStorageClasses: true,
			})
			pending, pendingChecks := runPreflightStorageClassAudit(pendingRunner, fake.NewSimpleClientset(), pool)
			require.Len(t, pending, 1)
			require.Len(t, live, 1)
			require.Equal(t, tc.backend, pending[0].Backend)
			require.Equal(t, tc.mounter, pending[0].Mounter)
			require.True(t, pending[0].Pending)
			live[0].Pending = true
			require.Equal(t, live, pending)
			const cephFSDiskWarning = "storage class mixes CephFS and disk datastores; use separate StorageClasses per backend"
			mandatoryLive := NewPreflightRunner(cfg, exec, PreflightOptions{
				PendingStorageClassesConfigured: true, RequirePendingStorageClasses: true,
			})
			_, mandatoryLiveChecks := runPreflightStorageClassAudit(mandatoryLive, fake.NewSimpleClientset(&liveClass), pool)
			if tc.name == "local-and-cephfs" {
				require.Equal(t, storagev1.VolumeBindingWaitForFirstConsumer, *liveClass.VolumeBindingMode)
				require.Contains(t, pending[0].Warnings, cephFSDiskWarning)
				for _, checks := range []map[string]PreflightCheckResult{pendingChecks, mandatoryLiveChecks} {
					result := checks["storageclass_datastore_resolution"]
					require.Equal(t, "fail", result.Outcome)
					require.Contains(t, result.Message, "StorageClasses mix CephFS and disk datastores")
				}
				require.NotContains(t, liveChecks, "storageclass_datastore_resolution")
			} else if tc.mismatch {
				for _, checks := range []map[string]PreflightCheckResult{pendingChecks, mandatoryLiveChecks} {
					result := checks["storageclass_datastore_resolution"]
					require.Equal(t, "fail", result.Outcome)
					require.Contains(t, result.Message, "request CephFS but do not resolve to CephFS datastores")
				}
			} else {
				require.NotContains(t, pending[0].Warnings, cephFSDiskWarning)
				require.Equal(t, "pass", pendingChecks["storageclass_datastore_resolution"].Outcome)
				require.Equal(t, "pass", mandatoryLiveChecks["storageclass_datastore_resolution"].Outcome)
			}
			require.Equal(t, tc.local, liveChecks["local_immediate_binding"].Outcome)
			require.Equal(t, tc.local, pendingChecks["local_immediate_binding"].Outcome)
			require.Equal(t, tc.kernel, liveChecks["cephfs_kernel_mount_prereqs"].Outcome)
			require.Equal(t, tc.kernel, pendingChecks["cephfs_kernel_mount_prereqs"].Outcome)
			if tc.mounter == "kernel" {
				require.Contains(t, pending[0].Warnings, "cephfs kernel mounts requested but feature gate cephfsKernelMounts is disabled")
				for _, checks := range []map[string]PreflightCheckResult{liveChecks, pendingChecks} {
					for _, result := range checks {
						require.NotEqual(t, "fail", result.Outcome, result.Check)
					}
				}
			}
		})
	}
}

func renderMandatoryPreflightClasses(t *testing.T, classes ...any) (map[string]string, error) {
	t.Helper()
	return renderUpgradeChart(t, map[string]any{
		"preflight":      map[string]any{"enabled": true, "failReleaseOnError": true},
		"storageClasses": classes,
	})
}

func pendingStorageClassJobInput(t *testing.T, rendered map[string]string) string {
	t.Helper()
	var job batchv1.Job
	require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/preflight-job.yaml"]), &job))
	require.Len(t, job.Spec.Template.Spec.Containers, 1)
	for _, variable := range job.Spec.Template.Spec.Containers[0].Env {
		if variable.Name == PreflightPendingStorageClassesEnv {
			return variable.Value
		}
	}
	t.Fatal("mandatory Job is missing the pending StorageClass input")
	return ""
}

func TestPreflightPendingStorageClassesProjectDevPrefixAndDiscard(t *testing.T) {
	rendered, err := renderMandatoryPreflightClasses(t, map[string]any{
		"name":              "ceph-scsi",
		"volumeBindingMode": "WaitForFirstConsumer",
		"parameters": map[string]any{
			"datastoreIDs": "124",
			"devPrefix":    "sd",
			"discard":      "unmap",
		},
	})
	require.NoError(t, err)
	raw := pendingStorageClassJobInput(t, rendered)
	classes, parseErr := ParsePendingStorageClasses(raw)
	require.NoError(t, parseErr)
	require.Len(t, classes, 1)
	require.Equal(t, "sd", classes[0].Parameters["devPrefix"])
	require.Equal(t, "unmap", classes[0].Parameters["discard"])
}

func TestPreflightPendingStorageClassesAuditUpdatesToExistingLiveClasses(t *testing.T) {
	wffc := storagev1.VolumeBindingWaitForFirstConsumer
	liveClass := storagev1.StorageClass{
		ObjectMeta:        metav1.ObjectMeta{Name: "ceph-shared"},
		Provisioner:       DefaultDriverName,
		VolumeBindingMode: &wffc,
		Parameters:        map[string]string{storageClassParamDatastoreIDs: "100", "devPrefix": "vd", "discard": "unmap"},
	}
	pendingClass := storagev1.StorageClass{
		ObjectMeta:        metav1.ObjectMeta{Name: "ceph-shared"},
		Provisioner:       DefaultDriverName,
		VolumeBindingMode: &wffc,
		Parameters:        map[string]string{storageClassParamDatastoreIDs: "100", "devPrefix": "sd", "discard": "bogus"},
	}
	pool := []datastoreSchema.Datastore{
		newPreflightDatastore(100, "local-ds", "fs", "local", "IMAGE", map[string]string{"COMPATIBLE_SYS_DS": "0"}),
		newPreflightDatastore(0, "system", "ssh", "ssh", "SYSTEM", nil),
	}
	cfg := config.LoadConfiguration()
	runner := NewPreflightRunner(cfg, &testingexec.FakeExec{
		LookPathFunc: func(p string) (string, error) { return p, nil },
	}, PreflightOptions{
		PendingStorageClasses:           []storagev1.StorageClass{pendingClass},
		PendingStorageClassesConfigured: true,
		RequirePendingStorageClasses:    true,
	})
	_, checks := runPreflightStorageClassAudit(runner, fake.NewSimpleClientset(&liveClass), pool)
	require.Equal(t, "fail", checks["storageclass_discard_param"].Outcome)
	require.Contains(t, checks["storageclass_discard_param"].Message, "ceph-shared (pending chart class)")
}

func TestPreflightKernelCephFSRuntime(t *testing.T) {
	withSharedFilesystemTestPaths(t)
	sharedFilesystemProcFilesystemsPath = filepath.Join(t.TempDir(), "filesystems")
	class := &storagev1.StorageClass{
		ObjectMeta: metav1.ObjectMeta{Name: "kernel"}, Provisioner: DefaultDriverName,
		Parameters: map[string]string{"datastoreIDs": "300", "cephfsMounter": "kernel"},
	}
	pool := []datastoreSchema.Datastore{newPreflightDatastore(300, "cephfs-a", "fs", "shared", "FILE", map[string]string{
		"SPARKAI_CSI_SHARE_BACKEND": "cephfs", "SPARKAI_CSI_CEPHFS_FS_NAME": "cephfs-prod",
		"SPARKAI_CSI_CEPHFS_ROOT_PATH": "/kubernetes", "SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP": "csi", "CEPH_HOST": "mon1",
	})}
	for _, tc := range []struct {
		name, outcome, detail                           string
		helper, disabled, noKernel, noMount, noInternal bool
	}{
		{name: "helper", helper: true, outcome: "pass", detail: "mount.ceph"},
		{name: "direct", outcome: "pass", detail: "mount -i"},
		{name: "disabled", disabled: true, outcome: "fail", detail: "cephfsKernelMounts=true"},
		{name: "missing mount", noMount: true, outcome: "fail", detail: `required binary "mount"`},
		{name: "missing internal mode", noInternal: true, outcome: "fail", detail: "mount -i"},
		{name: "no kernel", noKernel: true, outcome: "fail", detail: "host kernel"},
		{name: "helper without kernel", helper: true, noKernel: true, outcome: "fail", detail: "host kernel"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := "nodev\tceph\n"
			if tc.noKernel {
				fs = "nodev\text4\n"
			}
			require.NoError(t, os.WriteFile(sharedFilesystemProcFilesystemsPath, []byte(fs), 0600))
			cfg := config.LoadConfiguration()
			cfg.OverrideVal(config.FeatureGatesVar, fmt.Sprintf("cephfsKernelMounts=%t", !tc.disabled))
			exec := &testingexec.FakeExec{LookPathFunc: func(name string) (string, error) {
				if (name == "mount.ceph" && !tc.helper) || (name == "mount" && tc.noMount) {
					return "", os.ErrNotExist
				}
				return name, nil
			}}
			exec.CommandScript = []testingexec.FakeCommandAction{func(name string, args ...string) utilexec.Cmd {
				require.Equal(t, "mount", name)
				require.Equal(t, []string{"-i", "--help"}, args)
				return &testingexec.FakeCmd{CombinedOutputScript: []testingexec.FakeAction{func() ([]byte, []byte, error) {
					if tc.noInternal {
						return []byte("usage: mount"), nil, nil
					}
					return []byte(" -i, --internal-only"), nil, nil
				}}}
			}}
			runner := NewPreflightRunner(cfg, exec, PreflightOptions{})
			summaries, checks := runPreflightStorageClassAudit(runner, fake.NewSimpleClientset(class), pool)
			check := checks["cephfs_kernel_mount_prereqs"]
			require.Equal(t, tc.outcome, check.Outcome)
			require.Contains(t, check.Message, tc.detail)
			if tc.outcome == "fail" {
				require.Contains(t, summaries[0].Warnings, check.Message)
			}
		})
	}
}
