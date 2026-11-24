package main

import (
	"flag"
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
	"k8s.io/klog/v2"
	"sigs.k8s.io/yaml"
)

const pendingStorageClassesFlag = "preflight-require-pending-storageclasses"

func TestMain(m *testing.M) {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "preflight-current-fixture":
			os.Args = append(os.Args[:1], os.Args[2:]...)
			main()
		case "preflight-legacy-fixture":
			legacy := flag.NewFlagSet("preflight", flag.ExitOnError)
			klog.InitFlags(legacy)
			flag.CommandLine.VisitAll(func(definition *flag.Flag) {
				if definition.Name != pendingStorageClassesFlag {
					legacy.Var(definition.Value, definition.Name, definition.Usage)
				}
			})
			_ = legacy.Parse(os.Args[2:])
			os.Exit(0)
		}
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

				cmd := exec.Command(os.Args[0], append([]string{"preflight-legacy-fixture"}, container.Args...)...)
				output, err := cmd.CombinedOutput()
				var exitError *exec.ExitError
				require.ErrorAs(t, err, &exitError, "%s", output)
				require.Equal(t, 2, exitError.ExitCode(), "%s", output)
				require.Contains(t, string(output), "flag provided but not defined: -"+pendingStorageClassesFlag)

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
