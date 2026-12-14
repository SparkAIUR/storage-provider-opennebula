package driver

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"

	"github.com/google/cel-go/cel"
	"github.com/stretchr/testify/require"
	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/chartutil"
	"helm.sh/helm/v3/pkg/engine"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilversion "k8s.io/apimachinery/pkg/util/version"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/klog/v2"
	"sigs.k8s.io/yaml"
)

func TestChartRendersStrictNodeTopologyOptIn(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(strconv.FormatBool(enabled), func(t *testing.T) {
			chart, err := loader.Load("../../../helm/opennebula-csi")
			require.NoError(t, err)
			input := map[string]interface{}{"credentials": map[string]interface{}{"existingSecret": map[string]interface{}{
				"name": "fixture", "userKey": "user", "passwordKey": "password",
			}}}
			if enabled {
				input["node"] = map[string]interface{}{"requireTopology": true}
			}
			values, err := chartutil.ToRenderValues(chart, input, chartutil.ReleaseOptions{Name: "test", Namespace: "default"}, chartutil.DefaultCapabilities)
			require.NoError(t, err)
			rendered, err := engine.Render(chart, values)
			require.NoError(t, err)
			var nodes appsv1.DaemonSet
			require.NoError(t, yaml.UnmarshalStrict([]byte(rendered[chart.Metadata.Name+"/templates/csi-node-server.yaml"]), &nodes))
			var settings []corev1.EnvVar
			for _, container := range nodes.Spec.Template.Spec.Containers {
				if container.Name != "opennebula-csi" {
					continue
				}
				for _, env := range container.Env {
					if env.Name == "ONE_CSI_NODE_REQUIRE_TOPOLOGY" {
						settings = append(settings, env)
					}
				}
			}
			require.Equal(t, []corev1.EnvVar{{Name: "ONE_CSI_NODE_REQUIRE_TOPOLOGY", Value: strconv.FormatBool(enabled)}}, settings)
		})
	}
}

func TestChartPreservesExplicitBooleanSettings(t *testing.T) {
	for _, setting := range []string{"absent", "true", "false"} {
		for _, metrics := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/metrics-%t", setting, metrics), func(t *testing.T) {
				chart, err := loader.Load("../../../helm/opennebula-csi")
				require.NoError(t, err)
				attacher := chart.Values["controller"].(map[string]interface{})["attacher"].(map[string]interface{})
				reconcile := chart.Values["storageClassReconcile"].(map[string]interface{})
				delete(attacher, "httpEndpointEnabled")
				delete(reconcile, "adoptUnannotated")
				want := setting != "false"
				if setting != "absent" {
					attacher["httpEndpointEnabled"] = want
					reconcile["adoptUnannotated"] = want
				}
				reconcile["enabled"] = true
				values, err := chartutil.ToRenderValues(chart, map[string]interface{}{
					"credentials":    map[string]interface{}{"existingSecret": map[string]interface{}{"name": "dummy", "userKey": "user", "passwordKey": "pass"}},
					"storageClasses": []interface{}{map[string]interface{}{"name": "local", "parameters": map[string]interface{}{"datastoreIDs": "100"}}},
					"metrics":        map[string]interface{}{"enabled": metrics, "controller": map[string]interface{}{"serviceMonitor": map[string]interface{}{"enabled": true}}},
				}, chartutil.ReleaseOptions{Name: "test", Namespace: "default", Revision: 1, IsUpgrade: true}, chartutil.DefaultCapabilities)
				require.NoError(t, err)
				rendered, err := engine.Render(chart, values)
				require.NoError(t, err)
				prefix := chart.Metadata.Name + "/templates/"
				var job batchv1.Job
				require.NoError(t, yaml.UnmarshalStrict([]byte(rendered[prefix+"storageclass-reconcile-job.yaml"]), &job))
				require.Equal(t, "Job", job.Kind)
				require.Len(t, job.Spec.Template.Spec.Containers, 1)
				require.Contains(t, job.Spec.Template.Spec.Containers[0].Args, fmt.Sprintf("--storageclass-reconcile-adopt-unannotated=%t", want))

				var controller appsv1.StatefulSet
				require.NoError(t, yaml.UnmarshalStrict([]byte(rendered[prefix+"csi-controller-server.yaml"]), &controller))
				foundAttacher := false
				for _, container := range controller.Spec.Template.Spec.Containers {
					if container.Name != "csi-attacher" {
						continue
					}
					foundAttacher = true
					hasEndpoint := false
					for _, arg := range container.Args {
						if strings.HasPrefix(arg, "--http-endpoint=") {
							hasEndpoint = true
						}
					}
					require.Equal(t, want, hasEndpoint)
					hasPort := false
					for _, port := range container.Ports {
						if port.Name == "att-metrics" {
							hasPort = true
						}
					}
					require.Equal(t, want, hasPort)
				}
				require.True(t, foundAttacher)

				services := k8syaml.NewYAMLOrJSONDecoder(strings.NewReader(rendered[prefix+"csi-metrics-services.yaml"]), 4096)
				foundService := false
				for {
					var service corev1.Service
					err := services.Decode(&service)
					if err == io.EOF {
						break
					}
					require.NoError(t, err)
					if service.Labels["app.kubernetes.io/component"] != "controller" {
						continue
					}
					foundService = true
					hasAttacher := false
					for _, port := range service.Spec.Ports {
						if port.Name == "att-metrics" {
							hasAttacher = true
							require.Equal(t, "att-metrics", port.TargetPort.StrVal)
						}
					}
					require.Equal(t, want, hasAttacher)
				}
				require.Equal(t, metrics, foundService)

				monitors := k8syaml.NewYAMLOrJSONDecoder(strings.NewReader(rendered[prefix+"csi-metrics-servicemonitors.yaml"]), 4096)
				foundMonitor := false
				for {
					var monitor struct {
						metav1.TypeMeta `json:",inline"`
						Metadata        metav1.ObjectMeta `json:"metadata"`
						Spec            struct {
							Endpoints []struct {
								Port string `json:"port"`
							} `json:"endpoints"`
						} `json:"spec"`
					}
					err := monitors.Decode(&monitor)
					if err == io.EOF {
						break
					}
					require.NoError(t, err)
					if monitor.Metadata.Labels["app.kubernetes.io/component"] != "controller" {
						continue
					}
					foundMonitor = true
					require.Equal(t, "ServiceMonitor", monitor.Kind)
					hasAttacher := false
					for _, endpoint := range monitor.Spec.Endpoints {
						if endpoint.Port == "att-metrics" {
							hasAttacher = true
						}
					}
					require.Equal(t, want, hasAttacher)
				}
				require.Equal(t, metrics, foundMonitor)
			})
		}
	}
}

const (
	reconcileTestDriverRepository = "registry.example.test/fixture/csi-driver"
	reconcileTestDriverTag        = "fixture-tag"
)

func parseStorageClassJobArgs(args []string) (string, StorageClassReconcileOptions, error) {
	flags := flag.NewFlagSet("storageclass-reconcile", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	klog.InitFlags(flags)
	mode, opts := BindStorageClassReconcileCLI(flags)
	err := flags.Parse(args)
	if err == nil && flags.NArg() != 0 {
		err = fmt.Errorf("unexpected positional arguments: %v", flags.Args())
	}
	return *mode, *opts, err
}

func TestStorageClassReconcileRenderContract(t *testing.T) {
	helm := os.Getenv("STORAGECLASS_RECONCILE_HELM")
	if helm == "" {
		t.Skip("set STORAGECLASS_RECONCILE_HELM to run the Helm CLI integration")
	}
	version, err := exec.Command(helm, "version", "--template", "{{.Version}}").Output()
	require.NoError(t, err)
	actual := strings.TrimSpace(string(version))
	parsed, err := utilversion.ParseSemantic(actual)
	require.NoError(t, err)
	require.True(t, parsed.AtLeast(utilversion.MustParseSemantic("v3.14.0")), "Helm >= v3.14.0 required, got %s", actual)
	if expected := os.Getenv("STORAGECLASS_RECONCILE_EXPECTED_HELM_VERSION"); expected != "" {
		require.Equal(t, expected, actual)
	}
	chartDir := os.Getenv("STORAGECLASS_RECONCILE_CHART_DIR")
	if chartDir == "" {
		chartDir = "../../../helm/opennebula-csi"
	}
	for _, mode := range []string{"default", "disabled", "enabled", "no-classes"} {
		t.Run(mode, func(t *testing.T) {
			classValues := `[{"name":"opennebula-local","parameters":{"datastoreIDs":100}},{"name":"opennebula-added","parameters":{"datastoreIDs":101}}]`
			if mode == "no-classes" {
				classValues = "[]"
			}
			jobs, inputs, classes := renderStorageClassReconcileContract(t, helm, chartDir, mode, classValues)
			if mode != "enabled" {
				require.Empty(t, jobs)
				require.Empty(t, inputs)
				return
			}
			require.Len(t, jobs, 1)
			require.Len(t, inputs, 1)
			job, input := jobs[0], inputs[0]
			require.Equal(t, job.Namespace, input.Namespace)
			require.Len(t, job.Spec.Template.Spec.Containers, 1)
			container := job.Spec.Template.Spec.Containers[0]
			require.Equal(t, reconcileTestDriverRepository+":"+reconcileTestDriverTag, container.Image)
			require.Empty(t, container.Command, "the Job must use the CSI driver image entrypoint")
			args := container.Args
			runMode, opts, err := parseStorageClassJobArgs(args)
			require.NoError(t, err)
			require.Equal(t, "storageclass-reconcile", runMode)
			invalid := append(append([]string(nil), args...), "--storageclass-reconcile-configmap-unknown=input")
			_, _, err = parseStorageClassJobArgs(invalid)
			require.Error(t, err)
			require.Equal(t, input.Name, opts.ConfigMapName)
			require.Equal(t, input.Namespace, opts.Namespace)
			require.Equal(t, "pre-upgrade", job.Annotations["helm.sh/hook"])
			require.Equal(t, "pre-upgrade", input.Annotations["helm.sh/hook"])
			jobWeight, err := strconv.Atoi(job.Annotations["helm.sh/hook-weight"])
			require.NoError(t, err)
			inputWeight, err := strconv.Atoi(input.Annotations["helm.sh/hook-weight"])
			require.NoError(t, err)
			require.Less(t, inputWeight, jobWeight)
			// The hook entry point leaves missing classes to Helm and reconciles
			// only classes that already exist.
			require.True(t, opts.DeferMissingToHelm)
			desired, err := decodeStorageClassReconcileDesired(input.Data["storageclasses.json"])
			require.NoError(t, err)
			require.Len(t, desired, 2)
			expectedDatastores := map[string]string{"opennebula-local": "100", "opennebula-added": "101"}
			require.Len(t, classes, len(expectedDatastores))
			chartHashes := make(map[string]string, len(classes))
			for name, datastore := range expectedDatastores {
				require.Contains(t, classes, name)
				class := classes[name]
				require.NotContains(t, class.Annotations, "helm.sh/hook", name)
				require.Equal(t, datastore, class.Parameters["datastoreIDs"], name)
				appliedHash := class.Annotations["storage-provider.opennebula.sparkaiur.io/applied-spec-hash"]
				require.NotEmpty(t, appliedHash, name)
				require.Equal(t, appliedHash, storageClassLiveSpecHash(&class), name)
				chartHashes[name] = appliedHash
			}
			payloadHashes := make(map[string]string, len(desired))
			for _, item := range desired {
				payloadHashes[item.Name] = item.SpecHash
				require.Equal(t, "reconcile", item.ReleaseName)
				require.Equal(t, "default", item.HelmReleaseNamespace)
				require.Equal(t, chartHashes[item.Name], storageClassDesiredSpecHash(item), item.Name)
			}
			require.Equal(t, chartHashes, payloadHashes)

			_, _, previousClasses := renderStorageClassReconcileContract(t, helm, chartDir, "disabled",
				`[{"name":"opennebula-local","parameters":{"datastoreIDs":99}}]`)
			require.Len(t, previousClasses, 1)
			require.Contains(t, previousClasses, "opennebula-local")
			previous := previousClasses["opennebula-local"]
			require.NotContains(t, previous.Annotations, "helm.sh/hook")
			require.Equal(t, "99", previous.Parameters["datastoreIDs"])
			previousHash := previous.Annotations["storage-provider.opennebula.sparkaiur.io/applied-spec-hash"]
			require.NotEmpty(t, previousHash)
			require.NotEqual(t, chartHashes[previous.Name], previousHash)
			require.Equal(t, previousHash, storageClassLiveSpecHash(&previous))
			live := previous.DeepCopy()
			require.Equal(t, "Helm", live.Labels["app.kubernetes.io/managed-by"])
			live.Annotations["meta.helm.sh/release-name"] = "reconcile"
			live.Annotations["meta.helm.sh/release-namespace"] = "default"
			live.UID, live.ResourceVersion = "uid-rendered", "11"
			client := fake.NewSimpleClientset(&input, live)
			seen := enforceStorageClassDeletePreconditions(t, client, nil)
			var result bytes.Buffer
			require.NoError(t, RunStorageClassReconcile(context.Background(), client, opts, &result))
			require.Equal(t, "storageclass opennebula-local: recreated (chart spec hash changed)\nstorageclass opennebula-added: deferred (missing; Helm creates it after the hook)\n", result.String())
			require.Len(t, *seen, 1)
			wantUID, wantRV := types.UID("uid-rendered"), "11"
			require.Equal(t, &metav1.Preconditions{UID: &wantUID, ResourceVersion: &wantRV}, (*seen)[0].Preconditions)
			require.Equal(t, []string{"opennebula-local"}, storageClassCreates(client))
			class, err := client.StorageV1().StorageClasses().Get(context.Background(), "opennebula-local", metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, DefaultDriverName, class.Provisioner)
			require.Equal(t, "100", class.Parameters["datastoreIDs"])
			require.Equal(t, chartHashes[class.Name], class.Annotations["storage-provider.opennebula.sparkaiur.io/applied-spec-hash"])
			_, err = client.StorageV1().StorageClasses().Get(context.Background(), "opennebula-added", metav1.GetOptions{})
			require.True(t, apierrors.IsNotFound(err))
		})
	}
}

func renderStorageClassReconcileContract(t *testing.T, helm, chartDir, mode, classValues string) ([]batchv1.Job, []corev1.ConfigMap, map[string]storagev1.StorageClass) {
	t.Helper()
	args := []string{"template", "reconcile", chartDir, "--namespace", "default", "--is-upgrade",
		"--set", "credentials.existingSecret.name=dummy,credentials.existingSecret.userKey=user,credentials.existingSecret.passwordKey=pass",
		"--set-string", "image.repository=" + reconcileTestDriverRepository + ",image.tag=" + reconcileTestDriverTag + ",image.digest=",
		"--set-json", "storageClasses=" + classValues}
	if mode != "default" {
		args = append(args, "--set", fmt.Sprintf("storageClassReconcile.enabled=%t", mode != "disabled"))
	}
	output, err := exec.Command(helm, args...).Output()
	require.NoError(t, err)

	var jobs []batchv1.Job
	var inputs []corev1.ConfigMap
	classes := map[string]storagev1.StorageClass{}
	decoder := k8syaml.NewYAMLOrJSONDecoder(bytes.NewReader(output), 4096)
	for {
		var raw json.RawMessage
		err := decoder.Decode(&raw)
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		if len(bytes.TrimSpace(raw)) == 0 {
			continue
		}
		var meta metav1.TypeMeta
		require.NoError(t, json.Unmarshal(raw, &meta))
		switch meta.Kind {
		case "Job":
			var job batchv1.Job
			require.NoError(t, json.Unmarshal(raw, &job))
			reconcile := job.Labels["app.kubernetes.io/component"] == "storageclass-reconcile" ||
				job.Spec.Template.Labels["app.kubernetes.io/component"] == "storageclass-reconcile"
			for _, container := range job.Spec.Template.Spec.Containers {
				argv := append(append([]string(nil), container.Command...), container.Args...)
				runMode, _, _ := parseStorageClassJobArgs(argv)
				reconcile = reconcile || runMode == "storageclass-reconcile"
			}
			if reconcile {
				jobs = append(jobs, job)
			}
		case "ConfigMap":
			var cm corev1.ConfigMap
			require.NoError(t, json.Unmarshal(raw, &cm))
			_, hasInput := cm.Data["storageclasses.json"]
			if hasInput || cm.Labels["app.kubernetes.io/component"] == "storageclass-reconcile" {
				inputs = append(inputs, cm)
			}
		case "StorageClass":
			require.Equal(t, "storage.k8s.io/v1", meta.APIVersion)
			var class storagev1.StorageClass
			require.NoError(t, json.Unmarshal(raw, &class))
			require.NotContains(t, classes, class.Name, "duplicate StorageClass")
			classes[class.Name] = class
		}
	}
	return jobs, inputs, classes
}

func renderChartTemplatesWithInput(t *testing.T, overrides map[string]interface{}) map[string]string {
	t.Helper()
	rendered, err := renderChartResult(t, overrides)
	require.NoError(t, err)
	return rendered
}
func TestChartHealthPort(t *testing.T) {
	for _, port := range []int{-1, 0, 65536, 9810, 8688} {
		_, err := renderChartResult(t, map[string]interface{}{"node": map[string]interface{}{"healthzPort": port}})
		require.ErrorContains(t, err, "healthzPort")
	}
}
func renderChartResult(t *testing.T, overrides map[string]interface{}) (map[string]string, error) {
	chart, err := loader.Load("../../../helm/opennebula-csi")
	require.NoError(t, err)
	base := map[string]interface{}{
		"credentials": map[string]interface{}{
			"existingSecret": map[string]interface{}{
				"name": "fixture", "userKey": "user", "passwordKey": "password",
			},
		},
	}
	for k, v := range overrides {
		base[k] = v
	}
	values, err := chartutil.ToRenderValues(chart, base, chartutil.ReleaseOptions{
		Name: "rel", Namespace: "opennebula-csi", Revision: 1, IsUpgrade: true,
	}, chartutil.DefaultCapabilities)
	require.NoError(t, err)
	return engine.Render(chart, values)
}

func decodeRBACDocuments(t *testing.T, manifest string) ([]rbacv1.ClusterRole, []rbacv1.Role, []rbacv1.RoleBinding) {
	t.Helper()
	var clusterRoles []rbacv1.ClusterRole
	var roles []rbacv1.Role
	var roleBindings []rbacv1.RoleBinding
	dec := k8syaml.NewYAMLOrJSONDecoder(strings.NewReader(manifest), 4096)
	for {
		var raw json.RawMessage
		err := dec.Decode(&raw)
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		if len(bytes.TrimSpace(raw)) == 0 {
			continue
		}
		var meta metav1.TypeMeta
		require.NoError(t, json.Unmarshal(raw, &meta))
		switch meta.Kind {
		case "ClusterRole":
			var cr rbacv1.ClusterRole
			require.NoError(t, json.Unmarshal(raw, &cr))
			clusterRoles = append(clusterRoles, cr)
		case "Role":
			var r rbacv1.Role
			require.NoError(t, json.Unmarshal(raw, &r))
			roles = append(roles, r)
		case "RoleBinding":
			var rb rbacv1.RoleBinding
			require.NoError(t, json.Unmarshal(raw, &rb))
			roleBindings = append(roleBindings, rb)
		}
	}
	return clusterRoles, roles, roleBindings
}

func assertRestrictedContainerSecurityContext(t *testing.T, c corev1.Container) {
	t.Helper()
	require.NotNil(t, c.SecurityContext, "container %s must set securityContext", c.Name)
	require.NotNil(t, c.SecurityContext.RunAsNonRoot)
	require.True(t, *c.SecurityContext.RunAsNonRoot)
	require.NotNil(t, c.SecurityContext.RunAsUser)
	require.EqualValues(t, 65532, *c.SecurityContext.RunAsUser)
	require.NotNil(t, c.SecurityContext.ReadOnlyRootFilesystem)
	require.True(t, *c.SecurityContext.ReadOnlyRootFilesystem)
	require.NotNil(t, c.SecurityContext.AllowPrivilegeEscalation)
	require.False(t, *c.SecurityContext.AllowPrivilegeEscalation)
	require.NotNil(t, c.SecurityContext.Capabilities)
	require.Equal(t, []corev1.Capability{"ALL"}, c.SecurityContext.Capabilities.Drop)
	require.NotNil(t, c.SecurityContext.SeccompProfile)
	require.Equal(t, corev1.SeccompProfileTypeRuntimeDefault, c.SecurityContext.SeccompProfile.Type)
}

func TestChartNodeSecurityAndRBAC(t *testing.T) {
	rendered := renderChartTemplatesWithInput(t, nil)

	var ds appsv1.DaemonSet
	require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/csi-node-server.yaml"]), &ds))
	require.Len(t, ds.Spec.Template.Spec.Containers, 3)

	main := ds.Spec.Template.Spec.Containers[0]
	require.Equal(t, "opennebula-csi", main.Name)
	envNames := map[string]bool{}
	for _, env := range main.Env {
		envNames[env.Name] = true
	}
	require.False(t, envNames["ONE_AUTH"], "node DaemonSet must not receive ONE_AUTH")
	require.False(t, envNames["ONE_XMLRPC"], "node DaemonSet must not receive ONE_XMLRPC")
	require.True(t, envNames["ONE_CSI_CEPH_BRIDGE_IDENTITIES"])
	require.NotNil(t, main.SecurityContext)
	require.NotNil(t, main.SecurityContext.Privileged)
	require.True(t, *main.SecurityContext.Privileged)
	require.NotNil(t, main.SecurityContext.RunAsUser)
	require.EqualValues(t, 0, *main.SecurityContext.RunAsUser)
	require.NotNil(t, main.SecurityContext.RunAsNonRoot)
	require.False(t, *main.SecurityContext.RunAsNonRoot)

	for _, sidecar := range ds.Spec.Template.Spec.Containers[1:] {
		require.NotNil(t, sidecar.SecurityContext, "sidecar %s must set securityContext", sidecar.Name)
		require.NotNil(t, sidecar.SecurityContext.ReadOnlyRootFilesystem)
		require.True(t, *sidecar.SecurityContext.ReadOnlyRootFilesystem)
		require.NotNil(t, sidecar.SecurityContext.AllowPrivilegeEscalation)
		require.False(t, *sidecar.SecurityContext.AllowPrivilegeEscalation)
		require.Equal(t, []corev1.Capability{"ALL"}, sidecar.SecurityContext.Capabilities.Drop)
		require.Equal(t, corev1.SeccompProfileTypeRuntimeDefault, sidecar.SecurityContext.SeccompProfile.Type)
	}

	clusterRoles, _, _ := decodeRBACDocuments(t, rendered["opennebula-csi/templates/rbac-csi-node-server.yaml"])
	require.Len(t, clusterRoles, 1)
	rulesByResource := map[string][]string{}
	for _, rule := range clusterRoles[0].Rules {
		for _, res := range rule.Resources {
			rulesByResource[res] = rule.Verbs
		}
	}
	require.Equal(t, []string{"get"}, rulesByResource["persistentvolumeclaims"])
	require.ElementsMatch(t, []string{"get", "list"}, rulesByResource["persistentvolumes"])
	require.ElementsMatch(t, []string{"list"}, rulesByResource["pods"])
	require.ElementsMatch(t, []string{"get", "list"}, rulesByResource["opennebuladatastores"])
}

func TestChartControllerSidecarLeasesSecurityAndScopedRBAC(t *testing.T) {
	rendered := renderChartTemplatesWithInput(t, map[string]interface{}{
		"preflight":             map[string]interface{}{"enabled": true},
		"featureGates":          map[string]interface{}{"cephfsSnapshots": true},
		"snapshotter":           map[string]interface{}{"enabled": true},
		"inventoryController":   map[string]interface{}{"enabled": true},
		"storageClassReconcile": map[string]interface{}{"enabled": true},
		"storageClasses":        []interface{}{map[string]interface{}{"name": "local", "parameters": map[string]interface{}{"datastoreIDs": "100"}}},
	})

	var sts appsv1.StatefulSet
	require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/csi-controller-server.yaml"]), &sts))
	require.NotNil(t, sts.Spec.Template.Spec.SecurityContext)
	require.NotNil(t, sts.Spec.Template.Spec.SecurityContext.RunAsNonRoot)
	require.True(t, *sts.Spec.Template.Spec.SecurityContext.RunAsNonRoot)

	hasTmpVol := false
	for _, vol := range sts.Spec.Template.Spec.Volumes {
		if vol.Name == "tmp" {
			hasTmpVol = true
		}
	}
	require.True(t, hasTmpVol)

	leaseSidecars := map[string]bool{}
	for _, c := range sts.Spec.Template.Spec.Containers {
		assertRestrictedContainerSecurityContext(t, c)
		if c.Name == "csi-provisioner" || c.Name == "csi-attacher" || c.Name == "csi-resizer" || c.Name == "csi-snapshotter" {
			leaseSidecars[c.Name] = true
			require.Contains(t, c.Args, "--leader-election-lease-duration=45s")
			require.Contains(t, c.Args, "--leader-election-renew-deadline=30s")
			require.Contains(t, c.Args, "--leader-election-retry-period=10s")
		}
	}
	require.Len(t, leaseSidecars, 4)

	var inv appsv1.Deployment
	require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/inventory-controller.yaml"]), &inv))
	assertRestrictedContainerSecurityContext(t, inv.Spec.Template.Spec.Containers[0])

	for _, jobTmpl := range []string{"opennebula-csi/templates/preflight-job.yaml", "opennebula-csi/templates/storageclass-reconcile-job.yaml"} {
		var job batchv1.Job
		require.NoError(t, yaml.UnmarshalStrict([]byte(rendered[jobTmpl]), &job))
		require.Len(t, job.Spec.Template.Spec.Containers, 1, "expected 1 container in %s", jobTmpl)
		assertRestrictedContainerSecurityContext(t, job.Spec.Template.Spec.Containers[0])
	}

	ctrlCRs, ctrlRoles, ctrlBindings := decodeRBACDocuments(t, rendered["opennebula-csi/templates/rbac-csi-controller-server.yaml"])
	require.Len(t, ctrlCRs, 2)
	for _, cr := range ctrlCRs {
		for _, rule := range cr.Rules {
			for _, res := range rule.Resources {
				require.NotEqual(t, "configmaps", res, "controller ClusterRole %s must not grant configmaps", cr.Name)
				require.NotEqual(t, "leases", res, "controller ClusterRole %s must not grant leases", cr.Name)
				if res == "secrets" {
					require.Equal(t, []string{"get"}, rule.Verbs)
				}
			}
		}
	}
	require.Len(t, ctrlRoles, 1)
	require.Len(t, ctrlBindings, 1)

	invCRs, invRoles, invBindings := decodeRBACDocuments(t, rendered["opennebula-csi/templates/rbac-inventory-controller.yaml"])
	require.Len(t, invCRs, 1)
	for _, rule := range invCRs[0].Rules {
		for _, res := range rule.Resources {
			require.NotContains(t, []string{"configmaps", "leases", "jobs", "pods", "pods/log"}, res)
			if res == "persistentvolumes" || res == "persistentvolumeclaims" {
				require.Equal(t, []string{"get", "list", "watch"}, rule.Verbs)
			}
			if res == "nodes" {
				require.Equal(t, []string{"get", "list", "watch", "patch"}, rule.Verbs)
			}
		}
	}
	require.Len(t, invRoles, 1)
	require.Len(t, invBindings, 1)
}

func TestChartLastNodeWebhookModesAndDefaults(t *testing.T) {
	extractWebhook := func(t *testing.T, manifest string) (admissionregistrationv1.MutatingWebhookConfiguration, bool, bool) {
		t.Helper()
		var mwc admissionregistrationv1.MutatingWebhookConfiguration
		hasSecret := false
		hasCert := false
		dec := k8syaml.NewYAMLOrJSONDecoder(strings.NewReader(manifest), 4096)
		for {
			var raw json.RawMessage
			err := dec.Decode(&raw)
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			if len(bytes.TrimSpace(raw)) == 0 {
				continue
			}
			var meta metav1.TypeMeta
			require.NoError(t, json.Unmarshal(raw, &meta))
			switch meta.Kind {
			case "Secret":
				hasSecret = true
			case "Certificate":
				hasCert = true
			case "MutatingWebhookConfiguration":
				require.NoError(t, json.Unmarshal(raw, &mwc))
			}
		}
		return mwc, hasSecret, hasCert
	}

	// Default replicaCount=1 -> Ignore
	r1 := renderChartTemplatesWithInput(t, nil)
	mwc1, sec1, cert1 := extractWebhook(t, r1["opennebula-csi/templates/last-node-preference-webhook.yaml"])
	require.True(t, sec1)
	require.False(t, cert1)
	require.Len(t, mwc1.Webhooks, 1)
	require.Equal(t, admissionregistrationv1.SideEffectClassNone, *mwc1.Webhooks[0].SideEffects)
	require.NotNil(t, mwc1.Webhooks[0].TimeoutSeconds)
	require.EqualValues(t, 10, *mwc1.Webhooks[0].TimeoutSeconds)
	conditions := mwc1.Webhooks[0].MatchConditions
	require.Len(t, conditions, 2)
	require.Equal(t, "exclude-driver-infrastructure", conditions[0].Name)
	require.Equal(t, "unassigned-pod-with-pvc", conditions[1].Name)
	env, err := cel.NewEnv(cel.Variable("object", cel.DynType))
	require.NoError(t, err)
	ast, issues := env.Compile(conditions[1].Expression)
	require.NoError(t, issues.Err())
	program, err := env.Program(ast)
	require.NoError(t, err)
	pvc := map[string]any{"persistentVolumeClaim": map[string]any{"claimName": "data"}}
	other := map[string]any{"emptyDir": map[string]any{}}
	for _, tc := range []struct {
		spec  map[string]any
		match bool
	}{
		{map[string]any{}, false},
		{map[string]any{"volumes": []any{other}}, false},
		{map[string]any{"volumes": []any{other, pvc}}, true},
		{map[string]any{"volumes": []any{pvc}, "nodeName": ""}, true},
		{map[string]any{"volumes": []any{pvc}, "nodeName": "node-a"}, false},
	} {
		result, _, err := program.Eval(map[string]any{"object": map[string]any{"spec": tc.spec}})
		require.NoError(t, err)
		require.Equal(t, tc.match, result.Value(), "pod spec %v", tc.spec)
	}
	require.NotNil(t, mwc1.Webhooks[0].FailurePolicy)
	require.Equal(t, admissionregistrationv1.Ignore, *mwc1.Webhooks[0].FailurePolicy)
	require.NotNil(t, mwc1.Webhooks[0].NamespaceSelector)
	require.Equal(t, metav1.LabelSelectorOpNotIn, mwc1.Webhooks[0].NamespaceSelector.MatchExpressions[0].Operator)
	require.Equal(t, []string{"kube-system"}, mwc1.Webhooks[0].NamespaceSelector.MatchExpressions[0].Values)

	// replicaCount=2 -> Fail
	r2 := renderChartTemplatesWithInput(t, map[string]interface{}{
		"controller": map[string]interface{}{"replicaCount": 2},
	})
	mwc2, _, _ := extractWebhook(t, r2["opennebula-csi/templates/last-node-preference-webhook.yaml"])
	require.Equal(t, admissionregistrationv1.Fail, *mwc2.Webhooks[0].FailurePolicy)

	// existingSecret -> no Secret rendered, secret name wired in controller StatefulSet
	rExisting := renderChartTemplatesWithInput(t, map[string]interface{}{
		"driver": map[string]interface{}{
			"lastNodePreference": map[string]interface{}{
				"webhook": map[string]interface{}{
					"failurePolicy":  "Fail",
					"existingSecret": map[string]interface{}{"name": "custom-wh-tls", "caBundle": "Y2E="},
				},
			},
		},
	})
	mwcEx, secEx, certEx := extractWebhook(t, rExisting["opennebula-csi/templates/last-node-preference-webhook.yaml"])
	require.False(t, secEx)
	require.False(t, certEx)
	require.Equal(t, admissionregistrationv1.Fail, *mwcEx.Webhooks[0].FailurePolicy)
	require.Equal(t, []byte("ca"), mwcEx.Webhooks[0].ClientConfig.CABundle)

	// certManager -> Certificate rendered, no inline Secret
	rCM := renderChartTemplatesWithInput(t, map[string]interface{}{
		"driver": map[string]interface{}{
			"lastNodePreference": map[string]interface{}{
				"webhook": map[string]interface{}{
					"certManager": map[string]interface{}{
						"enabled":   true,
						"issuerRef": map[string]interface{}{"kind": "ClusterIssuer", "name": "letsencrypt"},
					},
				},
			},
		},
	})
	mwcCM, secCM, certCM := extractWebhook(t, rCM["opennebula-csi/templates/last-node-preference-webhook.yaml"])
	require.False(t, secCM)
	require.True(t, certCM)
	require.Contains(t, mwcCM.Annotations, "cert-manager.io/inject-ca-from")
}

func TestChartRendersSentryEnv(t *testing.T) {
	findContainerEnvs := func(t *testing.T, rendered map[string]string) map[string]map[string]corev1.EnvVar {
		t.Helper()
		out := map[string]map[string]corev1.EnvVar{}

		var sts appsv1.StatefulSet
		require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/csi-controller-server.yaml"]), &sts))
		for _, c := range sts.Spec.Template.Spec.Containers {
			if c.Name == "opennebula-csi" {
				out["controller"] = map[string]corev1.EnvVar{}
				for _, e := range c.Env {
					out["controller"][e.Name] = e
				}
			}
		}

		var ds appsv1.DaemonSet
		require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/csi-node-server.yaml"]), &ds))
		for _, c := range ds.Spec.Template.Spec.Containers {
			if c.Name == "opennebula-csi" {
				out["node"] = map[string]corev1.EnvVar{}
				for _, e := range c.Env {
					out["node"][e.Name] = e
				}
			}
		}

		var inv appsv1.Deployment
		require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/inventory-controller.yaml"]), &inv))
		for _, c := range inv.Spec.Template.Spec.Containers {
			if c.Name == "inventory-controller" {
				out["inventory"] = map[string]corev1.EnvVar{}
				for _, e := range c.Env {
					out["inventory"][e.Name] = e
				}
			}
		}

		require.Len(t, out, 3)
		return out
	}

	t.Run("disabled emits no sentry env vars or dsn", func(t *testing.T) {
		inlineDSN := "https://secretkey@sentry.example.invalid/99"
		rendered := renderChartTemplatesWithInput(t, map[string]interface{}{
			"inventoryController": map[string]interface{}{"enabled": true},
			"sentry": map[string]interface{}{
				"enabled": false,
				"dsn":     inlineDSN,
			},
		})
		for name, manifest := range rendered {
			require.NotContains(t, manifest, "ONE_CSI_SENTRY_", "template %s must not emit sentry env vars when disabled", name)
			require.NotContains(t, manifest, inlineDSN, "template %s must not emit sentry dsn when disabled", name)
		}
		envsByComp := findContainerEnvs(t, rendered)
		for comp, envs := range envsByComp {
			require.NotContains(t, envs, "ONE_CSI_SENTRY_DSN", comp)
		}
	})

	t.Run("enabled with existingSecret prefers secretKeyRef over inline dsn", func(t *testing.T) {
		inlineDSN := "https://should-not-appear@sentry.example.invalid/1"
		rendered := renderChartTemplatesWithInput(t, map[string]interface{}{
			"inventoryController": map[string]interface{}{"enabled": true},
			"sentry": map[string]interface{}{
				"enabled": true,
				"dsn":     inlineDSN,
				"existingSecret": map[string]interface{}{
					"name": "sentry-credentials",
					"key":  "DSN_KEY",
				},
				"environment":      "production",
				"cluster":          "prod-eu-1",
				"release":          "v0.7.0",
				"sampleRate":       "0.5",
				"tracesSampleRate": "0.2",
				"logsEnabled":      false,
			},
		})
		for name, manifest := range rendered {
			require.NotContains(t, manifest, inlineDSN, "template %s must not emit inline dsn when existingSecret is set", name)
		}
		envsByComp := findContainerEnvs(t, rendered)
		for comp, envs := range envsByComp {
			dsnEnv, ok := envs["ONE_CSI_SENTRY_DSN"]
			require.True(t, ok, "missing ONE_CSI_SENTRY_DSN on %s", comp)
			require.Empty(t, dsnEnv.Value, comp)
			require.NotNil(t, dsnEnv.ValueFrom, comp)
			require.NotNil(t, dsnEnv.ValueFrom.SecretKeyRef, comp)
			require.Equal(t, "sentry-credentials", dsnEnv.ValueFrom.SecretKeyRef.Name, comp)
			require.Equal(t, "DSN_KEY", dsnEnv.ValueFrom.SecretKeyRef.Key, comp)

			require.Equal(t, "production", envs["ONE_CSI_SENTRY_ENVIRONMENT"].Value, comp)
			require.Equal(t, "prod-eu-1", envs["ONE_CSI_SENTRY_CLUSTER"].Value, comp)
			require.Equal(t, "v0.7.0", envs["ONE_CSI_SENTRY_RELEASE"].Value, comp)
			require.Equal(t, "0.5", envs["ONE_CSI_SENTRY_SAMPLE_RATE"].Value, comp)
			require.Equal(t, "0.2", envs["ONE_CSI_SENTRY_TRACES_SAMPLE_RATE"].Value, comp)
			require.Equal(t, "false", envs["ONE_CSI_SENTRY_LOGS_ENABLED"].Value, comp)
		}
	})

	t.Run("enabled with inline dsn emits literal env", func(t *testing.T) {
		inlineDSN := "https://pub@sentry.example.invalid/2"
		rendered := renderChartTemplatesWithInput(t, map[string]interface{}{
			"inventoryController": map[string]interface{}{"enabled": true},
			"sentry": map[string]interface{}{
				"enabled": true,
				"dsn":     inlineDSN,
			},
		})
		envsByComp := findContainerEnvs(t, rendered)
		for comp, envs := range envsByComp {
			dsnEnv, ok := envs["ONE_CSI_SENTRY_DSN"]
			require.True(t, ok, comp)
			require.Equal(t, inlineDSN, dsnEnv.Value, comp)
			require.Nil(t, dsnEnv.ValueFrom, comp)
			require.Equal(t, "1.0", envs["ONE_CSI_SENTRY_SAMPLE_RATE"].Value, comp)
			require.Equal(t, "0.1", envs["ONE_CSI_SENTRY_TRACES_SAMPLE_RATE"].Value, comp)
			require.Equal(t, "true", envs["ONE_CSI_SENTRY_LOGS_ENABLED"].Value, comp)
		}
	})
}

func TestChartRendersDiskBusPolicyControllerOnly(t *testing.T) {
	chart, err := loader.Load("../../../helm/opennebula-csi")
	require.NoError(t, err)
	values, err := chartutil.ToRenderValues(chart, map[string]interface{}{
		"credentials": map[string]interface{}{"existingSecret": map[string]interface{}{
			"name": "fixture", "userKey": "user", "passwordKey": "password",
		}},
		"driver": map[string]interface{}{
			"diskBus": map[string]interface{}{
				"defaultDevPrefix":            "sd",
				"q35SCSIGuardMode":            "strict",
				"virtioSCSIMigrationOverride": true,
			},
		},
		"preflight": map[string]interface{}{"enabled": true, "failReleaseOnError": true},
	}, chartutil.ReleaseOptions{Name: "test", Namespace: "kube-system", Revision: 1, IsUpgrade: true}, chartutil.DefaultCapabilities)
	require.NoError(t, err)
	rendered, err := engine.Render(chart, values)
	require.NoError(t, err)

	envMap := func(envs []corev1.EnvVar) map[string]string {
		out := make(map[string]string, len(envs))
		for _, e := range envs {
			out[e.Name] = e.Value
		}
		return out
	}

	var ctrl appsv1.StatefulSet
	require.NoError(t, yaml.UnmarshalStrict([]byte(rendered[chart.Metadata.Name+"/templates/csi-controller-server.yaml"]), &ctrl))
	var ctrlEnvs map[string]string
	for _, c := range ctrl.Spec.Template.Spec.Containers {
		if c.Name == "opennebula-csi" {
			ctrlEnvs = envMap(c.Env)
		}
	}
	require.Equal(t, "sd", ctrlEnvs["ONE_CSI_DEFAULT_DEV_PREFIX"])
	require.Equal(t, "strict", ctrlEnvs["ONE_CSI_Q35_SCSI_GUARD_MODE"])
	require.Equal(t, "true", ctrlEnvs["ONE_CSI_VIRTIO_SCSI_MIGRATION_OVERRIDE"])

	var pfJob batchv1.Job
	require.NoError(t, yaml.UnmarshalStrict([]byte(rendered[chart.Metadata.Name+"/templates/preflight-job.yaml"]), &pfJob))
	pfEnvs := envMap(pfJob.Spec.Template.Spec.Containers[0].Env)
	require.Equal(t, "sd", pfEnvs["ONE_CSI_DEFAULT_DEV_PREFIX"])
	require.Equal(t, "strict", pfEnvs["ONE_CSI_Q35_SCSI_GUARD_MODE"])
	require.Equal(t, "true", pfEnvs["ONE_CSI_VIRTIO_SCSI_MIGRATION_OVERRIDE"])

	var nodeDS appsv1.DaemonSet
	require.NoError(t, yaml.UnmarshalStrict([]byte(rendered[chart.Metadata.Name+"/templates/csi-node-server.yaml"]), &nodeDS))
	var nodeEnvs map[string]string
	for _, c := range nodeDS.Spec.Template.Spec.Containers {
		if c.Name == "opennebula-csi" {
			nodeEnvs = envMap(c.Env)
		}
	}
	require.NotContains(t, nodeEnvs, "ONE_CSI_DEFAULT_DEV_PREFIX")
	require.NotContains(t, nodeEnvs, "ONE_CSI_Q35_SCSI_GUARD_MODE")
	require.NotContains(t, nodeEnvs, "ONE_CSI_VIRTIO_SCSI_MIGRATION_OVERRIDE")
}

func TestChartRenderUdevSettleTimeout(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value any
		want  string
	}{
		{"unset", nil, "10"},
		{"zero", 0, "0"},
		{"positive", 17, "17"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rendered := renderChartTemplatesWithInput(t, map[string]any{
				"driver": map[string]any{"nodeDeviceCache": map[string]any{"udevSettleTimeoutSeconds": tc.value}},
			})
			var nodes appsv1.DaemonSet
			require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/csi-node-server.yaml"]), &nodes))
			var values []string
			for _, c := range nodes.Spec.Template.Spec.Containers {
				if c.Name == "opennebula-csi" {
					for _, env := range c.Env {
						if env.Name == "ONE_CSI_NODE_DEVICE_UDEV_SETTLE_TIMEOUT_SECONDS" {
							values = append(values, env.Value)
						}
					}
				}
			}
			require.Equal(t, []string{tc.want}, values)
		})
	}
}

func TestChartRenderNodeHostNetworkForKernelCephFS(t *testing.T) {
	for _, tc := range []struct {
		name       string
		values     map[string]any
		wantHost   bool
		wantDNSPol corev1.DNSPolicy
	}{
		{"default", nil, false, ""},
		{"kernel cephfs gate enabled", map[string]any{"featureGates": map[string]any{"cephfsKernelMounts": true}}, true, corev1.DNSClusterFirstWithHostNet},
		{"explicit node hostNetwork", map[string]any{"node": map[string]any{"hostNetwork": true}}, true, corev1.DNSClusterFirstWithHostNet},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rendered := renderChartTemplatesWithInput(t, tc.values)
			var nodes appsv1.DaemonSet
			require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/csi-node-server.yaml"]), &nodes))
			require.Equal(t, tc.wantHost, nodes.Spec.Template.Spec.HostNetwork)
			require.Equal(t, tc.wantDNSPol, nodes.Spec.Template.Spec.DNSPolicy)
		})
	}
}

func TestChartNodeHealthAndMetrics(t *testing.T) {
	for _, port := range []string{"9808", "19808"} {
		values := map[string]interface{}{"metrics": map[string]interface{}{"enabled": false, "driver": map[string]interface{}{"enabled": false}}}
		if port != "9808" {
			values["node"] = map[string]interface{}{"healthzPort": 19808}
		}
		node := renderChartTemplatesWithInput(t, values)["opennebula-csi/templates/csi-node-server.yaml"]
		require.Equal(t, 3, strings.Count(node, "path: /healthz, port: "+port))
		require.Contains(t, node, "--health-port="+port)
		require.Contains(t, node, "name: healthz")
		require.Contains(t, node, "containerPort: "+port)
		require.NotContains(t, node, ":9810")
		require.Regexp(t, `ONE_CSI_METRICS_ENDPOINT\s+value: ""`, node)
	}
}
