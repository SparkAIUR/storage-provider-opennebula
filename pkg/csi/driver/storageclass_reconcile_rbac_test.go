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

const reconcileRBACNamespace = "csi-system"

// renderedChart is every rendered document, typed by kind and keyed the way
// the API server stores it.
type renderedChart struct {
	docs                map[string]string // kind/namespace/name -> manifest
	files               map[string]string // template path -> rendered text
	clusterRoles        map[string]rbacv1.ClusterRole
	clusterRoleBindings []rbacv1.ClusterRoleBinding
	roles               map[string]rbacv1.Role // namespace/name
	roleBindings        []rbacv1.RoleBinding
	jobs                map[string]batchv1.Job // component -> Job
	configMaps          map[string]corev1.ConfigMap
}

func renderChartForRBAC(t *testing.T, revision int, values map[string]interface{}) renderedChart {
	t.Helper()
	chart, err := loader.Load("../../../helm/opennebula-csi")
	require.NoError(t, err)
	if _, ok := values["credentials"]; !ok {
		values["credentials"] = map[string]interface{}{"existingSecret": map[string]interface{}{"name": "fixture"}}
	}
	ctx, err := chartutil.ToRenderValues(chart, values, chartutil.ReleaseOptions{Name: "rel", Namespace: reconcileRBACNamespace, Revision: revision, IsUpgrade: true}, chartutil.DefaultCapabilities)
	require.NoError(t, err)
	files, err := engine.Render(chart, ctx)
	require.NoError(t, err)
	out := renderedChart{docs: map[string]string{}, files: map[string]string{}, clusterRoles: map[string]rbacv1.ClusterRole{}, roles: map[string]rbacv1.Role{}, jobs: map[string]batchv1.Job{}, configMaps: map[string]corev1.ConfigMap{}}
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
			require.NotContains(t, out.docs, key, "duplicate rendered object")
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

// can evaluates Kubernetes RBAC for a named request by the exact ServiceAccount:
// only rules reachable through a binding whose subjects include that account
// count, every dimension must match ("*" is a wildcard), and resourceNames
// restrict the request to those names (a name-less request never matches them).
func (c renderedChart) can(account, verb, group, resource, namespace, name string) bool {
	match := func(values []string, want string) bool {
		for _, value := range values {
			if value == "*" || value == want {
				return true
			}
		}
		return false
	}
	allows := func(rules []rbacv1.PolicyRule) bool {
		for _, rule := range rules {
			if !match(rule.Verbs, verb) || !match(rule.APIGroups, group) || !match(rule.Resources, resource) {
				continue
			}
			if len(rule.ResourceNames) == 0 || (name != "" && match(rule.ResourceNames, name)) {
				return true
			}
		}
		return false
	}
	bound := func(subjects []rbacv1.Subject) bool {
		for _, subject := range subjects {
			if subject.Kind == "ServiceAccount" && subject.Name == account && subject.Namespace == reconcileRBACNamespace {
				return true
			}
		}
		return false
	}
	for _, binding := range c.clusterRoleBindings {
		if binding.RoleRef.Kind == "ClusterRole" && bound(binding.Subjects) && allows(c.clusterRoles[binding.RoleRef.Name].Rules) {
			return true
		}
	}
	if namespace == "" {
		return false
	}
	for _, binding := range c.roleBindings {
		if binding.Namespace != namespace || !bound(binding.Subjects) {
			continue
		}
		var rules []rbacv1.PolicyRule
		switch binding.RoleRef.Kind {
		case "Role":
			rules = c.roles[namespace+"/"+binding.RoleRef.Name].Rules
		case "ClusterRole":
			rules = c.clusterRoles[binding.RoleRef.Name].Rules
		}
		if allows(rules) {
			return true
		}
	}
	return false
}

func reconcileRBACValues(enabled bool, classes ...string) map[string]interface{} {
	list := []interface{}{}
	for index, name := range classes {
		list = append(list, map[string]interface{}{"name": name, "parameters": map[string]interface{}{"datastoreIDs": fmt.Sprint(100 + index)}})
	}
	return map[string]interface{}{
		"storageClassReconcile": map[string]interface{}{"enabled": enabled},
		"storageClasses":        list,
		"preflight":             map[string]interface{}{"enabled": true, "failReleaseOnError": true},
	}
}

func TestStorageClassReconcileHookHasDedicatedLeastPrivilegeIdentity(t *testing.T) {
	rendered := renderChartForRBAC(t, 14, reconcileRBACValues(true, "one-local", "one-cephfs"))
	job := rendered.jobs["storageclass-reconcile"]
	account := job.Spec.Template.Spec.ServiceAccountName
	require.Equal(t, "rel-opennebula-csi-storageclass-reconcile-r14", account)
	controllerAccount := "rel-opennebula-csi-controller-sa"
	require.NotEqual(t, controllerAccount, account)
	input := "rel-opennebula-csi-storageclass-reconcile-r14"
	require.Contains(t, rendered.configMaps, input)

	// Exactly the configured classes may be read, adopted or replaced.
	for _, class := range []string{"one-local", "one-cephfs"} {
		for _, verb := range []string{"get", "update", "delete"} {
			require.True(t, rendered.can(account, verb, "storage.k8s.io", "storageclasses", "", class), "%s %s", verb, class)
		}
	}
	for _, verb := range []string{"get", "update", "delete", "patch"} {
		require.False(t, rendered.can(account, verb, "storage.k8s.io", "storageclasses", "", "unrelated-class"), "%s unrelated-class", verb)
	}
	require.True(t, rendered.can(account, "create", "storage.k8s.io", "storageclasses", "", ""))
	for _, verb := range []string{"list", "watch", "deletecollection"} {
		require.False(t, rendered.can(account, verb, "storage.k8s.io", "storageclasses", "", ""), verb)
	}
	require.False(t, rendered.can(account, "patch", "storage.k8s.io", "storageclasses", "", "one-local"))
	// Only its own input ConfigMap, only get, only in the release namespace.
	require.True(t, rendered.can(account, "get", "", "configmaps", reconcileRBACNamespace, input))
	require.False(t, rendered.can(account, "get", "", "configmaps", reconcileRBACNamespace, "rel-opennebula-csi-storageclass-reconcile-r13"))
	require.False(t, rendered.can(account, "get", "", "configmaps", "default", input))
	for _, verb := range []string{"list", "update", "delete", "create"} {
		require.False(t, rendered.can(account, verb, "", "configmaps", reconcileRBACNamespace, input), verb)
	}
	require.False(t, rendered.can(account, "get", "", "secrets", reconcileRBACNamespace, "fixture"))
	require.False(t, rendered.can(account, "get", "", "persistentvolumeclaims", "default", "data"))

	// Every identity object is a pre-upgrade hook removed after the hook run,
	// ordered so the Job's identity exists before the Job even on the first
	// upgrade from a chart that ran it as the controller.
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
		require.Equal(t, account, hook.Name, hook.Kind)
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
		require.True(t, rendered.can(controllerAccount, verb, "storage.k8s.io", "storageclasses", "", "one-local"), verb)
	}
	for _, verb := range []string{"create", "update", "patch", "delete"} {
		require.False(t, rendered.can(controllerAccount, verb, "storage.k8s.io", "storageclasses", "", "one-local"), verb)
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
			rendered := renderChartForRBAC(t, 3, values)
			for key := range rendered.docs {
				require.NotContains(t, key, "storageclass-reconcile", key)
			}
			require.NotContains(t, rendered.jobs, "storageclass-reconcile")
			controller := "rel-opennebula-csi-controller-sa"
			require.True(t, rendered.can(controller, "list", "storage.k8s.io", "storageclasses", "", ""))
			require.False(t, rendered.can(controller, "create", "storage.k8s.io", "storageclasses", "", ""))
		})
	}
}

func TestNodePluginKeepsOnlyPointClaimReads(t *testing.T) {
	rendered := renderChartForRBAC(t, 1, reconcileRBACValues(false))
	node := "rel-opennebula-csi-node-sa"
	// Cross-namespace bound-claim point GET used by the node runtime.
	for _, namespace := range []string{"default", "tenant-a"} {
		require.True(t, rendered.can(node, "get", "", "persistentvolumeclaims", namespace, "data"), namespace)
		for _, verb := range []string{"list", "watch", "update", "patch", "delete"} {
			require.False(t, rendered.can(node, verb, "", "persistentvolumeclaims", namespace, "data"), "%s in %s", verb, namespace)
		}
	}
	require.False(t, rendered.can(node, "list", "", "persistentvolumeclaims", "", ""))
}

// The rendered hook identity is enforced against the real reconcile path: a
// fake API server denies every request the rendered RBAC would deny, and both
// an ordinary owned recreation and a deferred missing class still succeed.
func TestStorageClassReconcileRunsWithinRenderedHookPermissions(t *testing.T) {
	const name = "opennebula-local"
	values := reconcileRBACValues(true, name, "opennebula-added")
	values["storageClasses"].([]interface{})[0].(map[string]interface{})["allowVolumeExpansion"] = true
	rendered := renderChartForRBAC(t, 9, values)
	job := rendered.jobs["storageclass-reconcile"]
	account := job.Spec.Template.Spec.ServiceAccountName
	_, opts, err := parseStorageClassJobArgs(job.Spec.Template.Spec.Containers[0].Args)
	require.NoError(t, err)
	input := rendered.configMaps[opts.ConfigMapName]

	previous := renderChartForRBAC(t, 8, reconcileRBACValues(true, name))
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
	live.Annotations["meta.helm.sh/release-namespace"] = reconcileRBACNamespace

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
		if rendered.can(account, action.GetVerb(), resource.Group, resource.Resource, action.GetNamespace(), requestName) {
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
