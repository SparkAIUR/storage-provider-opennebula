package main

import (
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/driver"
	"github.com/stretchr/testify/require"
	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/chartutil"
	"helm.sh/helm/v3/pkg/engine"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"
)

const pendingStorageClassesFlag = "preflight-require-pending-storageclasses"

func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "preflight-current-fixture" {
		os.Args = append(os.Args[:1], os.Args[2:]...)
		main()
	}
	os.Exit(m.Run())
}

func TestMandatoryPreflightJobRequiresPendingStorageClasses(t *testing.T) {
	chart, err := loader.Load("../../helm/opennebula-csi")
	require.NoError(t, err)
	digest := "sha256:" + strings.Repeat("a", 64)
	for _, phase := range []string{"install", "upgrade"} {
		for _, image := range []string{"default", "override"} {
			t.Run(phase+"/"+image, func(t *testing.T) {
				preflight := map[string]any{"enabled": true, "failReleaseOnError": true}
				values := map[string]any{
					"credentials": map[string]any{"existingSecret": map[string]any{"name": "fixture"}},
					"preflight":   preflight,
				}
				if image == "override" {
					values["image"] = map[string]any{"digest": digest}
					preflight["image"] = map[string]any{"repository": "example.invalid/preflight", "digest": digest}
				}
				release := chartutil.ReleaseOptions{
					Name: "fixture", Namespace: "fixture", Revision: 1,
					IsInstall: phase == "install", IsUpgrade: phase == "upgrade",
				}
				renderValues, err := chartutil.ToRenderValues(chart, values, release, chartutil.DefaultCapabilities)
				require.NoError(t, err)
				rendered, err := engine.Render(chart, renderValues)
				require.NoError(t, err)
				var job batchv1.Job
				require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/preflight-job.yaml"]), &job))
				require.Len(t, job.Spec.Template.Spec.Containers, 1)
				container := job.Spec.Template.Spec.Containers[0]
				if image == "override" {
					require.Equal(t, "example.invalid/preflight@"+digest, container.Image)
				}
				var pendingEnv string
				for _, variable := range container.Env {
					if variable.Name == driver.PreflightPendingStorageClassesEnv {
						pendingEnv = variable.Name + "=" + variable.Value
					}
				}
				require.Equal(t, driver.PreflightPendingStorageClassesEnv+"=[]", pendingEnv)

				require.Contains(t, container.Args, "--"+pendingStorageClassesFlag)

				const malformed = "fixture-invalid-pending-payload"
				for _, input := range []struct {
					name, env, report string
				}{
					{name: "missing", report: "[FAIL] pending_storageclasses: " + driver.PreflightPendingStorageClassesEnv + " is required"},
					{name: "malformed", env: driver.PreflightPendingStorageClassesEnv + "=" + malformed, report: "[FAIL] pending_storageclasses: expected a JSON array"},
					{name: "empty array", env: pendingEnv, report: "[PASS] pending_storageclasses: received 0 chart StorageClasses"},
				} {
					t.Run(input.name, func(t *testing.T) {
						cmd := exec.Command(os.Args[0], append([]string{"preflight-current-fixture"}, container.Args...)...)
						cmd.Env = []string{config.CephBridgeIdentitiesVar + `={"version":99,"datastores":[]}`}
						if input.env != "" {
							cmd.Env = append(cmd.Env, input.env)
						}
						output, err := cmd.CombinedOutput()
						var exitError *exec.ExitError
						require.ErrorAs(t, err, &exitError, "%s", output)
						require.Equal(t, 1, exitError.ExitCode(), "%s", output)
						require.Contains(t, string(output), input.report)
						require.NotContains(t, string(output), malformed)
						if input.name == "empty array" {
							require.Contains(t, string(output), "[FAIL] ceph_bridge_identities")
						} else {
							require.NotContains(t, string(output), "ceph_bridge_identities")
						}
					})
				}
			})
		}
	}
}

func TestMandatoryPreflightRejectsAmbiguousStorageClassJSON(t *testing.T) {
	const projection = `[{"metadata":{"name":"local"},"provisioner":"csi.opennebula.io","volumeBindingMode":"WaitForFirstConsumer","allowVolumeExpansion":false,"parameters":{"driver":"local"},"allowedTopologies":[{"matchLabelExpressions":[{"key":"topology.opennebula.sparkaiur.io/system-ds","values":["104"]}]}]}]`
	for _, input := range []struct {
		name, member, replacement string
	}{
		{name: "canonical projection"},
		{name: "duplicate binding", member: `"volumeBindingMode":"WaitForFirstConsumer"`, replacement: `"volumeBindingMode":"Immediate","volumeBindingMode":"WaitForFirstConsumer"`},
		{name: "duplicate class name", member: `"name":"local"`, replacement: `"name":"other","name":"local"`},
		{name: "duplicate parameter", member: `"driver":"local"`, replacement: `"driver":"ceph","dr\u0069ver":"local"`},
		{name: "duplicate topology term fields", member: `"matchLabelExpressions":`, replacement: `"matchLabelExpressions":[],"matchLabelExpressions":`},
		{name: "duplicate topology values", member: `"values":["104"]`, replacement: `"values":["105"],"values":["104"]`},
		{name: "case alias for metadata", member: `"metadata":`, replacement: `"Metadata":`},
		{name: "case alias for class name", member: `"name":`, replacement: `"Name":`},
		{name: "case alias for parameter", member: `"driver":`, replacement: `"Driver":`},
		{name: "case alias for topology expressions", member: `"matchLabelExpressions":`, replacement: `"MatchLabelExpressions":`},
		{name: "case alias for topology values", member: `"values":`, replacement: `"Values":`},
	} {
		t.Run(input.name, func(t *testing.T) {
			payload := projection
			if input.member != "" {
				require.Contains(t, projection, input.member)
				payload = strings.Replace(projection, input.member, input.replacement, 1)
			}
			cmd := exec.Command(os.Args[0], "preflight-current-fixture", "--mode=preflight", "--"+pendingStorageClassesFlag)
			cmd.Env = []string{
				config.CephBridgeIdentitiesVar + `={"version":99,"datastores":[]}`,
				driver.PreflightPendingStorageClassesEnv + "=" + payload,
			}
			output, err := cmd.CombinedOutput()
			var exitError *exec.ExitError
			require.ErrorAs(t, err, &exitError, "%s", output)
			require.Equal(t, 1, exitError.ExitCode(), "%s", output)
			if input.member == "" {
				require.Contains(t, string(output), "[PASS] pending_storageclasses: received 1 chart StorageClasses")
				require.Contains(t, string(output), "[FAIL] ceph_bridge_identities")
			} else {
				require.Contains(t, string(output), "[FAIL] pending_storageclasses: expected a JSON array")
				require.NotContains(t, string(output), "ceph_bridge_identities")
			}
		})
	}
}

func TestPreflightIgnoresPendingStorageClassesWithoutFlag(t *testing.T) {
	for _, payload := range []string{"fixture-invalid-pending-payload", "[]"} {
		cmd := exec.Command(os.Args[0], "preflight-current-fixture", "--mode=preflight")
		cmd.Env = []string{
			config.CephBridgeIdentitiesVar + `={"version":99,"datastores":[]}`,
			driver.PreflightPendingStorageClassesEnv + "=" + payload,
		}
		output, err := cmd.CombinedOutput()
		var exitError *exec.ExitError
		require.ErrorAs(t, err, &exitError, "%s", output)
		require.Equal(t, 1, exitError.ExitCode(), "%s", output)
		require.Contains(t, string(output), "[FAIL] ceph_bridge_identities")
		require.NotContains(t, string(output), "pending_storageclasses")
	}
}

func TestBuildDriverOptionsWiresMaxVolumesPerNode(t *testing.T) {
	origMax := *maxVolumesPerNode
	origNode := *nodeID
	origName := *driverName
	origEndpoint := *pluginEndpoint
	t.Cleanup(func() {
		*maxVolumesPerNode = origMax
		*nodeID = origNode
		*driverName = origName
		*pluginEndpoint = origEndpoint
	})

	*maxVolumesPerNode = 128
	*nodeID = "node-x"
	*driverName = "custom.csi.io"
	*pluginEndpoint = "unix:///tmp/custom.sock"

	cfg := config.LoadConfiguration()
	opts, err := buildDriverOptions(cfg)
	require.NoError(t, err)
	require.Equal(t, int64(128), opts.MaxVolumesPerNode)
	require.Equal(t, "node-x", opts.NodeID)
	require.Equal(t, "custom.csi.io", opts.DriverName)
	require.Equal(t, "unix:///tmp/custom.sock", opts.GRPCServerEndpoint)

	*maxVolumesPerNode = math.MaxUint64
	_, err = buildDriverOptions(cfg)
	require.Error(t, err)
}

func TestMainCLIHelpersAndValidation(t *testing.T) {
	require.Nil(t, splitCSV(""))
	require.Equal(t, []string{"100", "101"}, splitCSV(" 100 , , 101 "))

	require.Nil(t, parsePersistentVolumeAccessModes(nil))
	require.Equal(t, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce, corev1.ReadWriteMany},
		parsePersistentVolumeAccessModes([]string{"ReadWriteOnce", " ", "ReadWriteMany"}))

	origMode := *mode
	origNodeSecrets := *preflightNodeStageSecrets
	origProvSecrets := *preflightProvisionerSecrets
	t.Cleanup(func() {
		*mode = origMode
		*preflightNodeStageSecrets = origNodeSecrets
		*preflightProvisionerSecrets = origProvSecrets
	})

	cfg := config.LoadConfiguration()
	*mode = "unknown-mode"
	require.Equal(t, 1, handle(cfg))

	*mode = "preflight"
	*preflightNodeStageSecrets = "bad-secret-ref"
	require.Equal(t, 1, handle(cfg))

	*preflightNodeStageSecrets = ""
	*preflightProvisionerSecrets = "bad-prov-ref"
	require.Equal(t, 1, handle(cfg))
}

func TestComponentForMode(t *testing.T) {
	require.Equal(t, "controller", componentForMode("driver", ""))
	require.Equal(t, "controller", componentForMode("", ""))
	require.Equal(t, "node", componentForMode("driver", "worker-1"))
	require.Equal(t, "inventory-controller", componentForMode("inventory-controller", ""))
	require.Equal(t, "cli", componentForMode("sentry-test", ""))
	require.Equal(t, "preflight", componentForMode("preflight", ""))
}

func TestSentryTestModeCLI(t *testing.T) {
	t.Run("disabled returns exit code 1", func(t *testing.T) {
		cmd := exec.Command(os.Args[0], "preflight-current-fixture", "--mode=sentry-test")
		cmd.Env = []string{}
		var stdout, stderr strings.Builder
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		err := cmd.Run()
		var exitErr *exec.ExitError
		require.ErrorAs(t, err, &exitErr)
		require.Equal(t, 1, exitErr.ExitCode())
		require.Empty(t, strings.TrimSpace(stdout.String()))
	})

	t.Run("enabled prints only event ID and never DSN", func(t *testing.T) {
		received := make(chan string, 4)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			received <- string(raw)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"ok"}`))
		}))
		defer srv.Close()

		dsn := "http://publickey@" + strings.TrimPrefix(srv.URL, "http://") + "/42"
		cmd := exec.Command(os.Args[0], "preflight-current-fixture", "--mode=sentry-test")
		cmd.Env = []string{
			"ONE_CSI_SENTRY_DSN=" + dsn,
			"ONE_CSI_SENTRY_CLUSTER=test-cluster",
		}
		var stdout, stderr strings.Builder
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		require.NoError(t, cmd.Run(), "stderr=%s", stderr.String())

		out := strings.TrimSpace(stdout.String())
		require.NotEmpty(t, out)
		require.NotContains(t, out, "\n")
		require.NotContains(t, out, dsn)
		require.NotContains(t, out, "publickey")
		require.NotContains(t, stderr.String(), dsn)
		require.NotContains(t, stderr.String(), "publickey")
		require.NotEmpty(t, <-received)
	})
}
