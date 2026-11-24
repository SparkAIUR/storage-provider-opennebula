package driver

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"

	datastoreSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/datastore"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/stretchr/testify/require"
	"helm.sh/helm/v3/pkg/chartutil"
	"helm.sh/helm/v3/pkg/releaseutil"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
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
				require.ElementsMatch(t, ordinary, pending)

				cfg := config.LoadConfiguration()
				cfg.OverrideVal(config.PreflightLocalImmediateBindingPolicyVar, policy)
				runner := NewPreflightRunner(cfg, exec, PreflightOptions{
					PendingStorageClasses: pending, PendingStorageClassesConfigured: true,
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
	const literalMounter = "$(ONE_AUTH)"
	rendered, err := renderUpgradeChart(t, map[string]any{
		"preflight": map[string]any{"enabled": true, "failReleaseOnError": true},
		"storageClasses": []any{map[string]any{
			"name": "literal-ceph",
			"parameters": map[string]any{
				"driver":                       "cephfs",
				storageClassParamCephFSMounter: literalMounter,
				"literalDollars":               "$ $$ $(ONE_AUTH)",
			},
		}},
	})
	require.NoError(t, err)
	var ordinary storagev1.StorageClass
	require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/csi-storageclass.yaml"]), &ordinary))
	require.Equal(t, literalMounter, ordinary.Parameters[storageClassParamCephFSMounter])
	var job batchv1.Job
	require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/preflight-job.yaml"]), &job))
	require.Len(t, job.Spec.Template.Spec.Containers, 1)
	var encoded string
	for _, variable := range job.Spec.Template.Spec.Containers[0].Env {
		if variable.Name == PreflightPendingStorageClassesEnv {
			encoded = variable.Value
		}
	}
	require.Contains(t, encoded, "$$(ONE_AUTH)")
	delivered := strings.NewReplacer("$$", "$", literalMounter, fixtureCredential).Replace(encoded)
	pending, err := ParsePendingStorageClasses(delivered)
	require.NoError(t, err)
	require.Equal(t, []storagev1.StorageClass{ordinary}, pending)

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
		require.NotContains(t, out.String(), "literalDollars")
	}
}

func TestPreflightRejectsMalformedPendingStorageClasses(t *testing.T) {
	const private = "private-parameter-value"
	for _, raw := range []string{"", private, "null", `[null]`, `[{"metadata":{"name":" "},"parameters":{"example":"` + private + `"}}]`} {
		pending, err := ParsePendingStorageClasses(raw)
		require.Error(t, err)
		require.NotContains(t, err.Error(), private)
		require.Nil(t, pending)

		var out bytes.Buffer
		err = RunPreflightCommand(context.Background(), config.LoadConfiguration(), nil, PreflightOptions{
			PendingStorageClasses: pending, PendingStorageClassesConfigured: true,
		}, "text", &out)
		require.ErrorContains(t, err, "preflight checks failed")
		require.Contains(t, out.String(), "[FAIL] pending_storageclasses:")
		require.NotContains(t, out.String(), private)
		require.NotContains(t, out.String(), "opennebula_auth")
	}
}
