package driver

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/chartutil"
	"helm.sh/helm/v3/pkg/engine"
	"helm.sh/helm/v3/pkg/release"
	"helm.sh/helm/v3/pkg/releaseutil"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"sigs.k8s.io/yaml"
)

const (
	rbacReleaseNamespace   = "csi-system"
	reconcileRBACNamespace = "csi-override"
)

// renderedChart is every rendered document, typed by kind and keyed the way
// the API server stores it.
type renderedChart struct {
	renderedRBAC
	docs       map[string]string      // kind/namespace/name -> manifest
	files      map[string]string      // template path -> rendered text
	jobs       map[string]batchv1.Job // component -> Job
	configMaps map[string]corev1.ConfigMap
}

func renderChartForRBAC(t *testing.T, releaseName string, revision int, values map[string]interface{}) renderedChart {
	t.Helper()
	chart, err := loader.Load("../../../helm/opennebula-csi")
	require.NoError(t, err)
	if _, ok := values["credentials"]; !ok {
		values["credentials"] = map[string]interface{}{"existingSecret": map[string]interface{}{"name": "fixture"}}
	}
	ctx, err := chartutil.ToRenderValues(chart, values, chartutil.ReleaseOptions{Name: releaseName, Namespace: rbacReleaseNamespace, Revision: revision, IsUpgrade: true}, chartutil.DefaultCapabilities)
	require.NoError(t, err)
	files, err := engine.Render(chart, ctx)
	require.NoError(t, err)
	out := renderedChart{
		renderedRBAC: renderedRBAC{
			clusterRoles: map[string]rbacv1.ClusterRole{},
			roles:        map[string]rbacv1.Role{},
		},
		docs:       map[string]string{},
		files:      map[string]string{},
		jobs:       map[string]batchv1.Job{},
		configMaps: map[string]corev1.ConfigMap{},
	}
	for path, raw := range files {
		if !strings.HasSuffix(path, ".yaml") || strings.TrimSpace(raw) == "" {
			continue
		}
		out.files[path] = raw
		decoder := k8syaml.NewYAMLOrJSONDecoder(strings.NewReader(raw), 4096)
		for {
			var object map[string]interface{}
			if err := decoder.Decode(&object); err == io.EOF {
				break
			} else {
				require.NoError(t, err, path)
			}
			if len(object) == 0 {
				continue
			}
			doc, err := yaml.Marshal(object)
			require.NoError(t, err)
			var meta struct {
				Kind     string
				Metadata struct{ Name, Namespace string }
			}
			require.NoError(t, yaml.Unmarshal(doc, &meta))
			key := meta.Kind + "/" + meta.Metadata.Namespace + "/" + meta.Metadata.Name
			_, duplicate := out.docs[key]
			require.False(t, duplicate, "duplicate rendered object %s", key)
			out.docs[key] = string(doc)
			switch meta.Kind {
			case "ClusterRole":
				var v rbacv1.ClusterRole
				require.NoError(t, yaml.Unmarshal(doc, &v))
				out.clusterRoles[v.Name] = v
			case "ClusterRoleBinding":
				var v rbacv1.ClusterRoleBinding
				require.NoError(t, yaml.Unmarshal(doc, &v))
				out.clusterRoleBindings = append(out.clusterRoleBindings, v)
			case "Role":
				var v rbacv1.Role
				require.NoError(t, yaml.Unmarshal(doc, &v))
				out.roles[v.Namespace+"/"+v.Name] = v
			case "RoleBinding":
				var v rbacv1.RoleBinding
				require.NoError(t, yaml.Unmarshal(doc, &v))
				out.roleBindings = append(out.roleBindings, v)
			case "Job":
				var v batchv1.Job
				require.NoError(t, yaml.Unmarshal(doc, &v))
				out.jobs[v.Labels["app.kubernetes.io/component"]] = v
			case "ConfigMap":
				var v corev1.ConfigMap
				require.NoError(t, yaml.Unmarshal(doc, &v))
				out.configMaps[v.Name] = v
			}
		}
	}
	return out
}

func (c renderedChart) jobServiceAccount(t *testing.T, job batchv1.Job) rbacv1.Subject {
	t.Helper()
	account := rbacv1.Subject{Kind: "ServiceAccount", Name: job.Spec.Template.Spec.ServiceAccountName, Namespace: job.Namespace}
	_, exists := c.docs["ServiceAccount/"+account.Namespace+"/"+account.Name]
	require.True(t, exists, "missing ServiceAccount %s/%s for Job %s", account.Namespace, account.Name, job.Name)
	return account
}

func reconcileRBACValues(enabled bool, classes ...string) map[string]interface{} {
	list := []interface{}{}
	for index, name := range classes {
		list = append(list, map[string]interface{}{"name": name, "parameters": map[string]interface{}{"datastoreIDs": fmt.Sprint(100 + index)}})
	}
	return map[string]interface{}{
		"namespaceOverride":     reconcileRBACNamespace,
		"storageClassReconcile": map[string]interface{}{"enabled": enabled},
		"storageClasses":        list,
		"preflight":             map[string]interface{}{"enabled": true, "failReleaseOnError": true},
	}
}

func TestStorageClassReconcileHookHasDedicatedLeastPrivilegeIdentity(t *testing.T) {
	rendered := renderChartForRBAC(t, "rel", 14, reconcileRBACValues(true, "one-local", "one-cephfs"))
	job := rendered.jobs["storageclass-reconcile"]
	require.Equal(t, reconcileRBACNamespace, job.Namespace)
	account := rendered.jobServiceAccount(t, job)
	require.Equal(t, "rel-opennebula-csi-storageclass-reconcile-r14", account.Name)
	var clusterBinding rbacv1.ClusterRoleBinding
	require.NoError(t, yaml.Unmarshal([]byte(rendered.docs["ClusterRoleBinding//"+account.Name]), &clusterBinding))
	require.Equal(t, []rbacv1.Subject{account}, clusterBinding.Subjects)
	var namespaceBinding rbacv1.RoleBinding
	require.NoError(t, yaml.Unmarshal([]byte(rendered.docs["RoleBinding/"+account.Namespace+"/"+account.Name]), &namespaceBinding))
	require.Equal(t, []rbacv1.Subject{account}, namespaceBinding.Subjects)
	controllerAccount := rbacv1.Subject{Kind: "ServiceAccount", Name: "rel-opennebula-csi-controller-sa", Namespace: reconcileRBACNamespace}
	require.NotEqual(t, controllerAccount.Name, account.Name)
	input := "rel-opennebula-csi-storageclass-reconcile-r14"
	require.Contains(t, rendered.configMaps, input)

	// Exactly the configured classes may be read, adopted or replaced.
	for _, class := range []string{"one-local", "one-cephfs"} {
		for _, verb := range []string{"get", "update", "delete"} {
			require.True(t, rendered.allows(account, verb, "storage.k8s.io", "storageclasses", "", class), "%s %s", verb, class)
		}
	}
	for _, verb := range []string{"get", "update", "delete", "patch"} {
		require.False(t, rendered.allows(account, verb, "storage.k8s.io", "storageclasses", "", "unrelated-class"), "%s unrelated-class", verb)
	}
	require.True(t, rendered.allows(account, "create", "storage.k8s.io", "storageclasses", "", ""))
	for _, verb := range []string{"list", "watch", "deletecollection"} {
		require.False(t, rendered.allows(account, verb, "storage.k8s.io", "storageclasses", "", ""), verb)
	}
	require.False(t, rendered.allows(account, "patch", "storage.k8s.io", "storageclasses", "", "one-local"))
	// Only its own input ConfigMap, only get, only in the Job namespace.
	require.True(t, rendered.allows(account, "get", "", "configmaps", job.Namespace, input))
	require.False(t, rendered.allows(account, "get", "", "configmaps", job.Namespace, "rel-opennebula-csi-storageclass-reconcile-r13"))
	for _, namespace := range []string{"default", rbacReleaseNamespace} {
		require.False(t, rendered.allows(account, "get", "", "configmaps", namespace, input))
	}
	for _, verb := range []string{"list", "update", "delete", "create"} {
		require.False(t, rendered.allows(account, verb, "", "configmaps", job.Namespace, input), verb)
	}
	require.False(t, rendered.allows(account, "get", "", "secrets", job.Namespace, "fixture"))
	require.False(t, rendered.allows(account, "get", "", "persistentvolumeclaims", "default", "data"))

	// All identity hooks declare Helm's cleanup policy and run before the Job,
	// including on the first upgrade from a chart that ran it as the controller.
	files := map[string]string{}
	for path, raw := range rendered.files {
		if strings.Contains(path, "storageclass-reconcile") {
			files[path] = raw
		}
	}
	hooks, manifests, err := releaseutil.SortManifests(files, chartutil.DefaultCapabilities.APIVersions, releaseutil.InstallOrder)
	require.NoError(t, err)
	require.Empty(t, manifests, "reconcile objects must all be hooks")
	weights := map[string]int{}
	policies := map[string][]release.HookDeletePolicy{}
	for _, hook := range hooks {
		require.Equal(t, []release.HookEvent{release.HookPreUpgrade}, hook.Events, hook.Kind)
		require.Equal(t, account.Name, hook.Name, hook.Kind)
		weights[hook.Kind] = hook.Weight
		policies[hook.Kind] = hook.DeletePolicies
	}
	require.ElementsMatch(t, []string{"ServiceAccount", "ClusterRole", "ClusterRoleBinding", "Role", "RoleBinding", "ConfigMap", "Job"}, keys(weights))
	for _, kind := range []string{"ServiceAccount", "ClusterRole", "Role"} {
		require.Less(t, weights[kind], weights["ClusterRoleBinding"], kind)
		require.Less(t, weights[kind], weights["RoleBinding"], kind)
	}
	require.Less(t, weights["ClusterRoleBinding"], weights["Job"])
	require.Less(t, weights["RoleBinding"], weights["Job"])
	require.Less(t, weights["ConfigMap"], weights["Job"])
	for _, kind := range []string{"ServiceAccount", "ClusterRole", "ClusterRoleBinding", "Role", "RoleBinding"} {
		require.ElementsMatch(t, []release.HookDeletePolicy{release.HookBeforeHookCreation, release.HookSucceeded}, policies[kind], kind)
	}
	// Failure evidence keeps its existing policies.
	require.Equal(t, []release.HookDeletePolicy{release.HookBeforeHookCreation}, policies["ConfigMap"])
	require.Equal(t, []release.HookDeletePolicy{release.HookSucceeded}, policies["Job"])

	// The always-running controller can still read StorageClasses for its
	// callers (provisioner sidecar, support bundle) but no longer write them.
	for _, verb := range []string{"get", "list", "watch"} {
		require.True(t, rendered.allows(controllerAccount, verb, "storage.k8s.io", "storageclasses", "", "one-local"), verb)
	}
	for _, verb := range []string{"create", "update", "patch", "delete"} {
		require.False(t, rendered.allows(controllerAccount, verb, "storage.k8s.io", "storageclasses", "", "one-local"), verb)
	}
}

func keys(values map[string]int) []string {
	out := make([]string, 0, len(values))
	for key := range values {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

func TestStorageClassReconcileIdentityAbsentWhenHookDisabled(t *testing.T) {
	for name, values := range map[string]map[string]interface{}{
		"disabled":   reconcileRBACValues(false, "one-local"),
		"no classes": reconcileRBACValues(true),
	} {
		t.Run(name, func(t *testing.T) {
			rendered := renderChartForRBAC(t, "rel", 3, values)
			for key := range rendered.docs {
				require.NotContains(t, key, "storageclass-reconcile", key)
			}
			require.NotContains(t, rendered.jobs, "storageclass-reconcile")
			controller := rbacv1.Subject{Kind: "ServiceAccount", Name: "rel-opennebula-csi-controller-sa", Namespace: reconcileRBACNamespace}
			require.True(t, rendered.allows(controller, "list", "storage.k8s.io", "storageclasses", "", ""))
			require.False(t, rendered.allows(controller, "create", "storage.k8s.io", "storageclasses", "", ""))
		})
	}
}

func TestNodePluginKeepsOnlyPointClaimReads(t *testing.T) {
	rendered := renderChartForRBAC(t, "rel", 1, reconcileRBACValues(false))
	node := rbacv1.Subject{Kind: "ServiceAccount", Name: "rel-opennebula-csi-node-sa", Namespace: reconcileRBACNamespace}
	// Cross-namespace bound-claim point GET used by the node runtime.
	for _, namespace := range []string{"default", "tenant-a"} {
		require.True(t, rendered.allows(node, "get", "", "persistentvolumeclaims", namespace, "data"), namespace)
		for _, verb := range []string{"list", "watch", "update", "patch", "delete"} {
			require.False(t, rendered.allows(node, verb, "", "persistentvolumeclaims", namespace, "data"), "%s in %s", verb, namespace)
		}
	}
	require.False(t, rendered.allows(node, "list", "", "persistentvolumeclaims", "", ""))
}

// The rendered hook identity is enforced against the real reconcile path: a
// fake API server denies every request the rendered RBAC would deny, and both
// an ordinary owned recreation and a deferred missing class still succeed.
func TestStorageClassReconcileRunsWithinRenderedHookPermissions(t *testing.T) {
	const name = "opennebula-local"
	values := reconcileRBACValues(true, name, "opennebula-added")
	values["storageClasses"].([]interface{})[0].(map[string]interface{})["allowVolumeExpansion"] = true
	rendered := renderChartForRBAC(t, "rel", 9, values)
	job := rendered.jobs["storageclass-reconcile"]
	require.Equal(t, reconcileRBACNamespace, job.Namespace)
	account := rendered.jobServiceAccount(t, job)
	_, opts, err := parseStorageClassJobArgs(job.Spec.Template.Spec.Containers[0].Args)
	require.NoError(t, err)
	input := rendered.configMaps[opts.ConfigMapName]
	require.Equal(t, job.Namespace, opts.Namespace)
	require.Equal(t, job.Namespace, input.Namespace)

	previous := renderChartForRBAC(t, "rel", 8, reconcileRBACValues(true, name))
	var live storagev1.StorageClass
	for key, doc := range previous.docs {
		if strings.HasPrefix(key, "StorageClass//"+name) {
			require.NoError(t, yaml.Unmarshal([]byte(doc), &live))
		}
	}
	require.Equal(t, name, live.Name)
	live.UID, live.ResourceVersion = "uid-live", "5"
	// Helm stamps its ownership annotations when it applies the rendered class.
	live.Annotations["meta.helm.sh/release-name"] = "rel"
	live.Annotations["meta.helm.sh/release-namespace"] = rbacReleaseNamespace

	client := fake.NewSimpleClientset(&input, &live)
	denied := []string{}
	client.PrependReactor("*", "*", func(action k8stesting.Action) (bool, runtime.Object, error) {
		resource := action.GetResource()
		requestName := ""
		switch a := action.(type) {
		case k8stesting.GetAction:
			requestName = a.GetName()
		case k8stesting.DeleteAction:
			requestName = a.GetName()
		case k8stesting.UpdateAction:
			requestName = a.GetObject().(metav1.Object).GetName()
		}
		if rendered.allows(account, action.GetVerb(), resource.Group, resource.Resource, action.GetNamespace(), requestName) {
			return false, nil, nil
		}
		denied = append(denied, fmt.Sprintf("%s %s/%s %s", action.GetVerb(), resource.Resource, action.GetNamespace(), requestName))
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: resource.Group, Resource: resource.Resource}, requestName, fmt.Errorf("denied by rendered RBAC"))
	})

	var out bytes.Buffer
	require.NoError(t, RunStorageClassReconcile(context.Background(), client, opts, &out))
	require.Empty(t, denied)
	require.Equal(t, "storageclass opennebula-local: recreated (chart spec hash changed)\nstorageclass opennebula-added: deferred (missing; Helm creates it after the hook)\n", out.String())
}

func TestControllerBenchmarkAuthorityRBAC(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("inventory=%t", enabled), func(t *testing.T) {
			rendered := renderChartForRBAC(t, "fixture", 1, map[string]interface{}{
				"inventoryController": map[string]interface{}{"enabled": enabled},
			})
			var account rbacv1.Subject
			for _, binding := range rendered.clusterRoleBindings {
				if strings.HasSuffix(binding.RoleRef.Name, "-provisioner-role") {
					require.Len(t, binding.Subjects, 1)
					account = binding.Subjects[0]
				}
			}
			require.NotEmpty(t, account.Name)
			const group = "storageprovider.opennebula.sparkaiur.io"
			const runs = "opennebuladatastorebenchmarkruns"
			require.Equal(t, enabled, rendered.allows(account, "get", group, runs, "", "recorded-run"))
			for _, verb := range []string{"list", "watch", "create", "update", "patch", "delete"} {
				require.False(t, rendered.allows(account, verb, group, runs, "", "recorded-run"), verb)
			}
			require.False(t, rendered.allows(account, "get", "", "pods/log", rbacReleaseNamespace, "fio"))
		})
	}
}
