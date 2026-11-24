package driver

import (
	"fmt"
	"maps"
	"slices"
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
	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/yaml"
)

// preflightRBAC is the rendered preflight permission set, keyed the way the API
// server stores it (namespaced objects by namespace and name).
type preflightRBAC struct {
	renderedRBAC
	job   batchv1.Job
	hooks []*release.Hook
}

type renderedRBAC struct {
	clusterRoles        map[string]rbacv1.ClusterRole
	clusterRoleBindings []rbacv1.ClusterRoleBinding
	roles               map[string]rbacv1.Role // namespace/name
	roleBindings        []rbacv1.RoleBinding
}

func renderPreflightRBAC(t *testing.T, releaseName string, revision int, preflight map[string]interface{}) preflightRBAC {
	t.Helper()
	chart, err := loader.Load("../../../helm/opennebula-csi")
	require.NoError(t, err)
	values := map[string]interface{}{
		"credentials": map[string]interface{}{"existingSecret": map[string]interface{}{"name": "fixture"}},
		"preflight":   preflight,
	}
	ctx, err := chartutil.ToRenderValues(chart, values, chartutil.ReleaseOptions{Name: releaseName, Namespace: "csi-system", Revision: revision, IsUpgrade: true}, chartutil.DefaultCapabilities)
	require.NoError(t, err)
	rendered, err := engine.Render(chart, ctx)
	require.NoError(t, err)

	out := preflightRBAC{renderedRBAC: renderedRBAC{
		clusterRoles: map[string]rbacv1.ClusterRole{},
		roles:        map[string]rbacv1.Role{},
	}}
	files := map[string]string{}
	seen := map[string]struct{}{}
	for path, raw := range rendered {
		if !strings.Contains(path, "/templates/preflight-") {
			continue
		}
		files[path] = raw
		for _, doc := range strings.Split(raw, "\n---") {
			var meta struct {
				Kind     string
				Metadata struct{ Name, Namespace string }
			}
			require.NoError(t, yaml.Unmarshal([]byte(doc), &meta))
			if meta.Kind == "" {
				continue
			}
			key := meta.Kind + "/" + meta.Metadata.Namespace + "/" + meta.Metadata.Name
			_, duplicate := seen[key]
			require.False(t, duplicate, "duplicate rendered object %s", key)
			seen[key] = struct{}{}
			switch meta.Kind {
			case "Job":
				require.NoError(t, yaml.UnmarshalStrict([]byte(doc), &out.job))
			case "ClusterRole":
				var role rbacv1.ClusterRole
				require.NoError(t, yaml.UnmarshalStrict([]byte(doc), &role))
				out.clusterRoles[role.Name] = role
			case "ClusterRoleBinding":
				var binding rbacv1.ClusterRoleBinding
				require.NoError(t, yaml.UnmarshalStrict([]byte(doc), &binding))
				out.clusterRoleBindings = append(out.clusterRoleBindings, binding)
			case "Role":
				var role rbacv1.Role
				require.NoError(t, yaml.UnmarshalStrict([]byte(doc), &role))
				out.roles[role.Namespace+"/"+role.Name] = role
			case "RoleBinding":
				var binding rbacv1.RoleBinding
				require.NoError(t, yaml.UnmarshalStrict([]byte(doc), &binding))
				out.roleBindings = append(out.roleBindings, binding)
			}
		}
	}
	hooks, _, err := releaseutil.SortManifests(files, chartutil.DefaultCapabilities.APIVersions, releaseutil.InstallOrder)
	require.NoError(t, err)
	out.hooks = hooks
	return out
}

func (r preflightRBAC) allowsNamedSecret(verb string, ref SecretRef) bool {
	account := rbacv1.Subject{
		Kind:      "ServiceAccount",
		Name:      r.job.Spec.Template.Spec.ServiceAccountName,
		Namespace: r.job.Namespace,
	}
	return r.allows(account, verb, "", "secrets", ref.Namespace, ref.Name)
}

func (r renderedRBAC) allows(account rbacv1.Subject, verb, group, resource, namespace, name string) bool {
	matches := func(values []string, value string) bool {
		return slices.Contains(values, value) || slices.Contains(values, "*")
	}
	allows := func(rules []rbacv1.PolicyRule) bool {
		return slices.ContainsFunc(rules, func(rule rbacv1.PolicyRule) bool {
			return matches(rule.Verbs, verb) && matches(rule.APIGroups, group) && matches(rule.Resources, resource) &&
				(len(rule.ResourceNames) == 0 || (name != "" && slices.Contains(rule.ResourceNames, name)))
		})
	}
	for _, binding := range r.clusterRoleBindings {
		if binding.RoleRef.APIGroup == rbacv1.GroupName && binding.RoleRef.Kind == "ClusterRole" &&
			slices.Contains(binding.Subjects, account) && allows(r.clusterRoles[binding.RoleRef.Name].Rules) {
			return true
		}
	}
	if namespace == "" {
		return false
	}
	for _, binding := range r.roleBindings {
		if binding.Namespace != namespace || binding.RoleRef.APIGroup != rbacv1.GroupName ||
			!slices.Contains(binding.Subjects, account) {
			continue
		}
		switch binding.RoleRef.Kind {
		case "Role":
			if allows(r.roles[binding.Namespace+"/"+binding.RoleRef.Name].Rules) {
				return true
			}
		case "ClusterRole":
			if allows(r.clusterRoles[binding.RoleRef.Name].Rules) {
				return true
			}
		}
	}
	return false
}

// jobSecretRefs parses the rendered preflight Job arguments with the same
// parser the preflight binary uses, so the RBAC check follows what the Job
// will actually read.
func jobSecretRefs(t *testing.T, job batchv1.Job) map[string][]string {
	t.Helper()
	require.Len(t, job.Spec.Template.Spec.Containers, 1)
	refs := map[string][]string{}
	for _, arg := range job.Spec.Template.Spec.Containers[0].Args {
		for _, flagName := range []string{"--preflight-node-stage-secrets=", "--preflight-provisioner-secrets="} {
			if raw, ok := strings.CutPrefix(arg, flagName); ok {
				parsed, err := ParseSecretRefsCSV(raw)
				require.NoError(t, err)
				for _, ref := range parsed {
					if !slices.Contains(refs[ref.Namespace], ref.Name) {
						refs[ref.Namespace] = append(refs[ref.Namespace], ref.Name)
					}
				}
			}
		}
	}
	for _, names := range refs {
		slices.Sort(names)
	}
	return refs
}

func assertPreflightSecretGrants(t *testing.T, rendered preflightRBAC, account string, expected map[string][]string) {
	t.Helper()
	subjects := []rbacv1.Subject{{Kind: "ServiceAccount", Name: account, Namespace: "csi-system"}}
	roleRef := rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: account}
	require.Len(t, rendered.roles, len(expected))
	require.Len(t, rendered.roleBindings, len(expected))
	for namespace, names := range expected {
		key := namespace + "/" + account
		require.Contains(t, rendered.roles, key)
		rules := rendered.roles[key].Rules
		require.Len(t, rules, 1, key)
		rule := rules[0]
		rule.ResourceNames = slices.Sorted(slices.Values(rule.ResourceNames))
		require.Equal(t, rbacv1.PolicyRule{
			APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"get"}, ResourceNames: names,
		}, rule, key)
	}
	for _, binding := range rendered.roleBindings {
		require.Contains(t, expected, binding.Namespace)
		require.Equal(t, account, binding.Name)
		require.Equal(t, roleRef, binding.RoleRef)
		require.Equal(t, subjects, binding.Subjects)
	}
}

func TestPreflightSecretReadsAreScopedToConfiguredNamespaces(t *testing.T) {
	multiNamespace := map[string]interface{}{
		"nodeStageSecretRefs": []interface{}{
			map[string]interface{}{"namespace": "csi-system", "name": "cephfs-node"},
			map[string]interface{}{"namespace": "ceph-csi", "name": "cephfs-shared"},
		},
		"provisionerSecretRefs": []interface{}{
			map[string]interface{}{"namespace": "csi-system", "name": "cephfs-prov"},
			map[string]interface{}{"namespace": "on", "name": "cephfs-shared"},
			map[string]interface{}{"namespace": "ceph-csi", "name": "cephfs-shared"},
		},
	}
	sameNamespace := map[string]interface{}{
		"nodeStageSecretRefs":   []interface{}{map[string]interface{}{"namespace": "csi-system", "name": "cephfs"}},
		"provisionerSecretRefs": []interface{}{map[string]interface{}{"namespace": "csi-system", "name": "cephfs"}},
	}
	for _, tc := range []struct {
		name        string
		refs        map[string]interface{}
		secretNames map[string][]string
		denied      []SecretRef
	}{
		{
			name: "different namespaces with a shared secret name",
			refs: multiNamespace,
			secretNames: map[string][]string{
				"ceph-csi":   {"cephfs-shared"},
				"csi-system": {"cephfs-node", "cephfs-prov"},
				"on":         {"cephfs-shared"},
			},
			denied: []SecretRef{{Namespace: "kube-system", Name: "cephfs-node"}, {Namespace: "csi-system", Name: "fixture"}},
		},
		{
			name:        "node-stage and provisioner share one secret in the release namespace",
			refs:        sameNamespace,
			secretNames: map[string][]string{"csi-system": {"cephfs"}},
			denied:      []SecretRef{{Namespace: "csi-system", Name: "other"}, {Namespace: "csi-system", Name: "fixture"}},
		},
		{
			name:        "no secret refs",
			secretNames: map[string][]string{},
			denied:      []SecretRef{{Namespace: "csi-system", Name: "fixture"}, {Namespace: "default", Name: "cephfs"}},
		},
	} {
		for _, mandatory := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/mandatory=%t", tc.name, mandatory), func(t *testing.T) {
				preflight := map[string]interface{}{"enabled": true, "failReleaseOnError": mandatory}
				for key, value := range tc.refs {
					preflight[key] = value
				}
				rendered := renderPreflightRBAC(t, "fixture", 14, preflight)
				account := rendered.job.Spec.Template.Spec.ServiceAccountName
				require.NotEmpty(t, account)

				require.Len(t, rendered.clusterRoles, 1)
				require.ElementsMatch(t, []rbacv1.PolicyRule{
					{APIGroups: []string{"storage.k8s.io"}, Resources: []string{"storageclasses", "csidrivers"}, Verbs: []string{"get", "list"}},
					{APIGroups: []string{"apiextensions.k8s.io"}, Resources: []string{"customresourcedefinitions"}, Verbs: []string{"get", "list"}},
				}, rendered.clusterRoles[account].Rules)
				require.Len(t, rendered.clusterRoleBindings, 1)
				clusterBinding := rendered.clusterRoleBindings[0]
				require.Equal(t, account, clusterBinding.Name)
				require.Equal(t, rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: account}, clusterBinding.RoleRef)
				require.Equal(t, []rbacv1.Subject{{Kind: "ServiceAccount", Name: account, Namespace: "csi-system"}}, clusterBinding.Subjects)

				assertPreflightSecretGrants(t, rendered, account, tc.secretNames)
				require.Equal(t, tc.secretNames, jobSecretRefs(t, rendered.job))
				namespaces := slices.Sorted(maps.Keys(tc.secretNames))
				otherNamespaces := append([]string{"default"}, namespaces...)
				unbound := rendered
				unbound.job.Namespace = "default"
				for namespace, names := range tc.secretNames {
					for _, name := range names {
						ref := SecretRef{Namespace: namespace, Name: name}
						require.True(t, rendered.allowsNamedSecret("get", ref), "get Secret %s/%s", namespace, name)
						require.False(t, unbound.allowsNamedSecret("get", ref), "same-named ServiceAccount in default cannot get Secret %s/%s", namespace, name)
						for _, verb := range []string{"update", "patch", "delete", "list", "watch"} {
							require.False(t, rendered.allowsNamedSecret(verb, ref), "%s Secret %s/%s", verb, namespace, name)
						}
						for _, other := range otherNamespaces {
							if !slices.Contains(tc.secretNames[other], name) {
								require.False(t, rendered.allowsNamedSecret("get", SecretRef{Namespace: other, Name: name}), "get Secret %s/%s", other, name)
							}
						}
					}
				}
				for _, ref := range tc.denied {
					require.False(t, rendered.allowsNamedSecret("get", ref), "get Secret %s/%s", ref.Namespace, ref.Name)
				}

				if !mandatory {
					require.Empty(t, rendered.hooks)
					require.Equal(t, "keep", rendered.clusterRoles[account].Annotations["helm.sh/resource-policy"])
					for _, role := range rendered.roles {
						require.Empty(t, role.Annotations)
					}
					for _, binding := range rendered.roleBindings {
						require.Empty(t, binding.Annotations)
					}
					return
				}

				assertMandatoryPreflightHookLifecycle(t, rendered.hooks, account, namespaces)
			})
		}
	}
}

func assertMandatoryPreflightHookLifecycle(t *testing.T, hooks []*release.Hook, account string, namespaces []string) {
	t.Helper()
	require.Len(t, hooks, 4+2*len(namespaces))
	weights := map[string]int{"ServiceAccount": -20, "ClusterRole": -20, "Role": -20, "ClusterRoleBinding": -10, "RoleBinding": -10, "Job": 0}
	sort.SliceStable(hooks, func(i, j int) bool {
		if hooks[i].Weight == hooks[j].Weight {
			return hooks[i].Name < hooks[j].Name
		}
		return hooks[i].Weight < hooks[j].Weight
	})

	for _, jobFails := range []bool{false, true} {
		t.Run(fmt.Sprintf("jobFails=%t", jobFails), func(t *testing.T) {
			retained := []string{"ServiceAccount/csi-system/" + account, "ClusterRole//" + account, "ClusterRoleBinding//" + account}
			active := map[string]*release.Hook{}
			for _, hook := range hooks {
				require.Contains(t, weights, hook.Kind)
				require.Equal(t, weights[hook.Kind], hook.Weight, hook.Kind)
				require.ElementsMatch(t, []release.HookEvent{release.HookPreInstall, release.HookPreUpgrade}, hook.Events)
				var manifest struct {
					Metadata struct{ Namespace string }
				}
				require.NoError(t, yaml.Unmarshal([]byte(hook.Manifest), &manifest))
				namespace := manifest.Metadata.Namespace
				key := hook.Kind + "/" + namespace + "/" + hook.Name
				switch hook.Kind {
				case "Role", "RoleBinding":
					require.ElementsMatch(t, []release.HookDeletePolicy{release.HookBeforeHookCreation, release.HookSucceeded}, hook.DeletePolicies)
				case "Job":
					require.Equal(t, []release.HookDeletePolicy{release.HookSucceeded}, hook.DeletePolicies)
					for _, key := range retained {
						require.Contains(t, active, key)
					}
					for _, namespace := range namespaces {
						require.Contains(t, active, "Role/"+namespace+"/"+account)
						require.Contains(t, active, "RoleBinding/"+namespace+"/"+account)
					}
					if jobFails {
						retained = append(retained, key)
					}
				default:
					require.Equal(t, []release.HookDeletePolicy{release.HookBeforeHookCreation}, hook.DeletePolicies)
				}
				active[key] = hook
			}
			var remaining []string
			for key, hook := range active {
				if !slices.Contains(hook.DeletePolicies, release.HookSucceeded) || (jobFails && hook.Kind == "Job") {
					remaining = append(remaining, key)
				}
			}
			require.ElementsMatch(t, retained, remaining)
		})
	}
}

func TestPreflightNamespacedSecretGrantMatchesBinaryParsing(t *testing.T) {
	rendered := renderPreflightRBAC(t, "fixture", 3, map[string]interface{}{
		"enabled": true,
		"nodeStageSecretRefs": []interface{}{
			map[string]interface{}{"namespace": " ceph-trim ", "name": " trimmed-secret "},
		},
		"provisionerSecretRefs": []interface{}{
			map[string]interface{}{"namespace": "", "name": "orphan"},
		},
	})
	account := rendered.job.Spec.Template.Spec.ServiceAccountName
	assertPreflightSecretGrants(t, rendered, account, map[string][]string{"ceph-trim": {"trimmed-secret"}})
	var nodeRefs []SecretRef
	for _, arg := range rendered.job.Spec.Template.Spec.Containers[0].Args {
		if raw, ok := strings.CutPrefix(arg, "--preflight-node-stage-secrets="); ok {
			parsed, err := ParseSecretRefsCSV(raw)
			require.NoError(t, err)
			nodeRefs = append(nodeRefs, parsed...)
		}
	}
	require.Equal(t, []SecretRef{{Namespace: "ceph-trim", Name: "trimmed-secret"}}, nodeRefs)
	// A ref without a namespace is not granted anywhere; the Job still fails
	// on it exactly as before because its argument is unchanged.
	require.False(t, rendered.allowsNamedSecret("get", SecretRef{Namespace: "csi-system", Name: "orphan"}))
	require.Contains(t, rendered.job.Spec.Template.Spec.Containers[0].Args, "--preflight-provisioner-secrets=/orphan")
	_, err := ParseSecretRefsCSV("/orphan")
	require.Error(t, err)
}

func TestPreflightNonStringSecretRefsReceiveNoGrant(t *testing.T) {
	for _, mandatory := range []bool{true, false} {
		t.Run(fmt.Sprintf("mandatory=%t", mandatory), func(t *testing.T) {
			rendered := renderPreflightRBAC(t, "fixture", 3, map[string]interface{}{
				"enabled":            true,
				"failReleaseOnError": mandatory,
				"nodeStageSecretRefs": []interface{}{
					map[string]interface{}{"namespace": "ceph-csi", "name": 123},
				},
				"provisionerSecretRefs": []interface{}{
					map[string]interface{}{"namespace": true, "name": "cephfs"},
				},
			})
			require.Empty(t, rendered.roles)
			require.Empty(t, rendered.roleBindings)
			args := rendered.job.Spec.Template.Spec.Containers[0].Args
			require.Contains(t, args, "--preflight-node-stage-secrets=ceph-csi/%!s(int=123)")
			require.Contains(t, args, "--preflight-provisioner-secrets=%!s(bool=true)/cephfs")
		})
	}
}

func TestPreflightNamespacedGrantsKeepRevisionNames(t *testing.T) {
	refs := []interface{}{map[string]interface{}{"namespace": "ceph-csi", "name": "cephfs"}}
	for _, name := range []string{"fixture", strings.Repeat("long-release-", 6)} {
		previous := ""
		for _, revision := range []int{12, 13, 105} {
			rendered := renderPreflightRBAC(t, name, revision, map[string]interface{}{"enabled": true, "nodeStageSecretRefs": refs})
			account := rendered.job.Spec.Template.Spec.ServiceAccountName
			require.LessOrEqual(t, len(account), 63)
			require.True(t, strings.HasSuffix(account, fmt.Sprintf("-preflight-r%d", revision)), account)
			require.NotEqual(t, previous, account)
			previous = account
			assertPreflightSecretGrants(t, rendered, account, map[string][]string{"ceph-csi": {"cephfs"}})
		}
	}
}
