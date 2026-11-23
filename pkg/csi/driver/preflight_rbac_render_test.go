package driver

import (
	"fmt"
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
	job                 batchv1.Job
	clusterRoles        map[string]rbacv1.ClusterRole
	clusterRoleBindings []rbacv1.ClusterRoleBinding
	roles               map[string]rbacv1.Role // namespace/name
	roleBindings        []rbacv1.RoleBinding
	hooks               []*release.Hook
	objects             map[string]string // kind/namespace/name -> raw manifest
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

	out := preflightRBAC{clusterRoles: map[string]rbacv1.ClusterRole{}, roles: map[string]rbacv1.Role{}, objects: map[string]string{}}
	files := map[string]string{}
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
			_, duplicate := out.objects[key]
			require.False(t, duplicate, "duplicate rendered object %s", key)
			out.objects[key] = doc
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

// ruleAllows applies Kubernetes RBAC PolicyRule matching (documented in
// https://kubernetes.io/docs/reference/access-authn-authz/rbac/): every listed
// dimension must match, "*" is a wildcard, and resourceNames, when present,
// restrict the request to those names (so name-less verbs such as list never
// match a resourceNames rule).
func ruleAllows(rule rbacv1.PolicyRule, verb, group, resource, name string) bool {
	has := func(values []string, want string) bool {
		for _, value := range values {
			if value == "*" || value == want {
				return true
			}
		}
		return false
	}
	if !has(rule.Verbs, verb) || !has(rule.APIGroups, group) || !has(rule.Resources, resource) {
		return false
	}
	if len(rule.ResourceNames) == 0 {
		return true
	}
	for _, allowed := range rule.ResourceNames {
		if name != "" && allowed == name {
			return true
		}
	}
	return false
}

func subjectIs(subjects []rbacv1.Subject, account, namespace string) bool {
	for _, subject := range subjects {
		if subject.Kind == "ServiceAccount" && subject.Name == account && subject.Namespace == namespace {
			return true
		}
	}
	return false
}

// allows answers whether ServiceAccount account/accountNamespace may perform
// verb on group/resource name in namespace (empty namespace = cluster scope).
func (r preflightRBAC) allows(account, accountNamespace, verb, group, resource, namespace, name string) bool {
	for _, binding := range r.clusterRoleBindings {
		if binding.RoleRef.Kind != "ClusterRole" || !subjectIs(binding.Subjects, account, accountNamespace) {
			continue
		}
		for _, rule := range r.clusterRoles[binding.RoleRef.Name].Rules {
			if ruleAllows(rule, verb, group, resource, name) {
				return true
			}
		}
	}
	if namespace == "" {
		return false
	}
	for _, binding := range r.roleBindings {
		if binding.Namespace != namespace || !subjectIs(binding.Subjects, account, accountNamespace) {
			continue
		}
		var rules []rbacv1.PolicyRule
		switch binding.RoleRef.Kind {
		case "Role":
			rules = r.roles[namespace+"/"+binding.RoleRef.Name].Rules
		case "ClusterRole":
			rules = r.clusterRoles[binding.RoleRef.Name].Rules
		}
		for _, rule := range rules {
			if ruleAllows(rule, verb, group, resource, name) {
				return true
			}
		}
	}
	return false
}

// jobSecretRefs parses the rendered preflight Job arguments with the same
// parser the preflight binary uses, so the RBAC check follows what the Job
// will actually read.
func jobSecretRefs(t *testing.T, job batchv1.Job) []SecretRef {
	t.Helper()
	require.Len(t, job.Spec.Template.Spec.Containers, 1)
	var refs []SecretRef
	for _, arg := range job.Spec.Template.Spec.Containers[0].Args {
		for _, flagName := range []string{"--preflight-node-stage-secrets=", "--preflight-provisioner-secrets="} {
			if raw, ok := strings.CutPrefix(arg, flagName); ok {
				parsed, err := ParseSecretRefsCSV(raw)
				require.NoError(t, err)
				refs = append(refs, parsed...)
			}
		}
	}
	return refs
}

func TestPreflightSecretReadsAreScopedToConfiguredNamespaces(t *testing.T) {
	multiNamespace := map[string]interface{}{
		"nodeStageSecretRefs": []interface{}{
			map[string]interface{}{"namespace": "csi-system", "name": "cephfs-node"},
			map[string]interface{}{"namespace": "ceph-csi", "name": "cephfs-shared"},
		},
		"provisionerSecretRefs": []interface{}{
			map[string]interface{}{"namespace": "csi-system", "name": "cephfs-prov"},
			map[string]interface{}{"namespace": "tenant-a", "name": "cephfs-shared"},
			map[string]interface{}{"namespace": "ceph-csi", "name": "cephfs-shared"},
		},
	}
	sameNamespace := map[string]interface{}{
		"nodeStageSecretRefs":   []interface{}{map[string]interface{}{"namespace": "csi-system", "name": "cephfs"}},
		"provisionerSecretRefs": []interface{}{map[string]interface{}{"namespace": "csi-system", "name": "cephfs"}},
	}
	for _, tc := range []struct {
		name       string
		refs       map[string]interface{}
		namespaces []string
		// secrets the preflight must NOT be able to read
		denied [][2]string
	}{
		{
			name:       "different namespaces with a shared secret name",
			refs:       multiNamespace,
			namespaces: []string{"ceph-csi", "csi-system", "tenant-a"},
			denied:     [][2]string{{"default", "cephfs-shared"}, {"tenant-a", "cephfs-node"}, {"ceph-csi", "cephfs-prov"}, {"csi-system", "cephfs-shared"}, {"kube-system", "cephfs-node"}, {"csi-system", "fixture"}},
		},
		{
			name:       "node-stage and provisioner share one secret in the release namespace",
			refs:       sameNamespace,
			namespaces: []string{"csi-system"},
			denied:     [][2]string{{"default", "cephfs"}, {"csi-system", "other"}, {"csi-system", "fixture"}},
		},
		{
			name:   "no secret refs",
			refs:   map[string]interface{}{},
			denied: [][2]string{{"csi-system", "fixture"}, {"default", "cephfs"}},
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

				// Existing cluster discovery permissions are unchanged.
				for _, check := range [][3]string{{"storage.k8s.io", "storageclasses"}, {"storage.k8s.io", "csidrivers"}, {"apiextensions.k8s.io", "customresourcedefinitions"}} {
					for _, verb := range []string{"get", "list"} {
						require.True(t, rendered.allows(account, "csi-system", verb, check[0], check[1], "", ""), "%s %s", verb, check[1])
					}
				}

				// Every secret the Job will read is readable, exactly there.
				refs := jobSecretRefs(t, rendered.job)
				for _, ref := range refs {
					require.True(t, rendered.allows(account, "csi-system", "get", "", "secrets", ref.Namespace, ref.Name), "%s/%s", ref.Namespace, ref.Name)
				}
				// No cluster-wide or cross-namespace secret access, and no listing.
				for _, deny := range tc.denied {
					require.False(t, rendered.allows(account, "csi-system", "get", "", "secrets", deny[0], deny[1]), "%s/%s", deny[0], deny[1])
				}
				for _, ns := range append([]string{"csi-system", "default"}, tc.namespaces...) {
					for _, verb := range []string{"list", "watch", "update", "delete"} {
						require.False(t, rendered.allows(account, "csi-system", verb, "", "secrets", ns, ""), "%s secrets in %s", verb, ns)
					}
				}
				for _, role := range rendered.clusterRoles {
					for _, rule := range role.Rules {
						require.NotContains(t, rule.Resources, "secrets", "ClusterRole %s must not grant secrets", role.Name)
					}
				}

				// One Role/RoleBinding per configured namespace, named like the
				// rest of the revision's preflight RBAC.
				var gotNamespaces []string
				for key, role := range rendered.roles {
					require.Equal(t, account, role.Name, key)
					gotNamespaces = append(gotNamespaces, role.Namespace)
				}
				sort.Strings(gotNamespaces)
				if len(tc.namespaces) == 0 {
					require.Empty(t, gotNamespaces)
					require.Empty(t, rendered.roleBindings)
					require.Empty(t, refs)
				} else {
					require.Equal(t, tc.namespaces, gotNamespaces)
				}
				require.Len(t, rendered.roleBindings, len(tc.namespaces))
				for _, binding := range rendered.roleBindings {
					require.Equal(t, account, binding.Name)
					require.Equal(t, rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "Role", Name: account}, binding.RoleRef)
					require.Equal(t, []rbacv1.Subject{{Kind: "ServiceAccount", Name: account, Namespace: "csi-system"}}, binding.Subjects)
				}

				// Lifecycle annotations mirror the existing cluster-scoped objects.
				clusterRole := rendered.clusterRoles[account]
				var clusterBinding rbacv1.ClusterRoleBinding
				for _, binding := range rendered.clusterRoleBindings {
					if binding.Name == account {
						clusterBinding = binding
					}
				}
				for _, role := range rendered.roles {
					require.Equal(t, clusterRole.Annotations, role.Annotations)
				}
				for _, binding := range rendered.roleBindings {
					require.Equal(t, clusterBinding.Annotations, binding.Annotations)
				}
				if !mandatory {
					require.Empty(t, rendered.hooks)
					require.Equal(t, "keep", clusterRole.Annotations["helm.sh/resource-policy"])
					return
				}

				// Helm executes pre-upgrade hooks in weight order: every RBAC
				// object, including the namespaced grants, exists before the Job.
				weight := map[string]int{}
				for _, hook := range rendered.hooks {
					upgrade := false
					for _, event := range hook.Events {
						upgrade = upgrade || event == release.HookPreUpgrade
					}
					require.True(t, upgrade, hook.Name)
					weight[hook.Kind] = hook.Weight
				}
				require.Len(t, rendered.hooks, 4+2*len(tc.namespaces))
				require.Less(t, weight["ServiceAccount"], weight["Job"])
				require.Less(t, weight["ClusterRole"], weight["ClusterRoleBinding"])
				require.Less(t, weight["ClusterRoleBinding"], weight["Job"])
				if len(tc.namespaces) > 0 {
					require.Equal(t, weight["ClusterRole"], weight["Role"])
					require.Equal(t, weight["ClusterRoleBinding"], weight["RoleBinding"])
				}
				require.Equal(t, 0, weight["Job"], "preflight Job keeps Helm's default hook weight")
			})
		}
	}
}

func TestPreflightNamespacedSecretGrantMatchesBinaryParsing(t *testing.T) {
	rendered := renderPreflightRBAC(t, "fixture", 3, map[string]interface{}{
		"enabled": true,
		"nodeStageSecretRefs": []interface{}{
			map[string]interface{}{"namespace": " ceph-csi ", "name": " cephfs-node "},
			map[string]interface{}{"namespace": "ceph-csi", "name": "cephfs-node"},
		},
		"provisionerSecretRefs": []interface{}{
			map[string]interface{}{"namespace": "", "name": "orphan"},
		},
	})
	account := rendered.job.Spec.Template.Spec.ServiceAccountName
	// The binary trims refs, so the trimmed name is granted exactly once.
	require.Len(t, rendered.roles, 1)
	require.Equal(t, []string{"cephfs-node"}, rendered.roles["ceph-csi/"+account].Rules[0].ResourceNames)
	require.True(t, rendered.allows(account, "csi-system", "get", "", "secrets", "ceph-csi", "cephfs-node"))
	// A ref without a namespace is not granted anywhere; the Job still fails
	// on it exactly as before because its argument is unchanged.
	require.False(t, rendered.allows(account, "csi-system", "get", "", "secrets", "csi-system", "orphan"))
	require.Contains(t, rendered.job.Spec.Template.Spec.Containers[0].Args, "--preflight-provisioner-secrets=/orphan")
	_, err := ParseSecretRefsCSV("/orphan")
	require.Error(t, err)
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
			require.Contains(t, rendered.objects, "Role/ceph-csi/"+account)
			require.Contains(t, rendered.objects, "RoleBinding/ceph-csi/"+account)
			require.True(t, rendered.allows(account, "csi-system", "get", "", "secrets", "ceph-csi", "cephfs"))
		}
	}
}
