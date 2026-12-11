package driver

import (
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"helm.sh/helm/v3/pkg/chartutil"
	"helm.sh/helm/v3/pkg/release"
	"helm.sh/helm/v3/pkg/releaseutil"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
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
	rendered := renderChartForRBAC(t, releaseName, revision, map[string]interface{}{"preflight": preflight})
	files := map[string]string{}
	for path, raw := range rendered.files {
		if strings.Contains(path, "/templates/preflight-") {
			files[path] = raw
		}
	}
	hooks, _, err := releaseutil.SortManifests(files, chartutil.DefaultCapabilities.APIVersions, releaseutil.InstallOrder)
	require.NoError(t, err)
	job := rendered.jobs["preflight"]
	rendered.jobServiceAccount(t, job)
	return preflightRBAC{renderedRBAC: rendered.renderedRBAC, job: job, hooks: hooks}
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

func parseJobSecretRefs(t *testing.T, job batchv1.Job, flag string) ([]SecretRef, error) {
	t.Helper()
	for _, arg := range job.Spec.Template.Spec.Containers[0].Args {
		if raw, ok := strings.CutPrefix(arg, "--"+flag+"="); ok {
			return ParseSecretRefsCSV(raw)
		}
	}
	t.Fatalf("Job has no %s argument", flag)
	return nil, nil
}

func assertPreflightSecretGrants(t *testing.T, rendered preflightRBAC, account string, expected map[string][]string, advisory bool) {
	t.Helper()
	subjects := []rbacv1.Subject{{Kind: "ServiceAccount", Name: account, Namespace: rbacReleaseNamespace}}
	roleRef := rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: account}
	roleCount := 0
	for _, role := range rendered.roles {
		if role.Name != account {
			continue
		}
		roleCount++
		require.Contains(t, expected, role.Namespace)
		require.Len(t, role.Rules, 1, role.Namespace)
		rule := role.Rules[0]
		rule.ResourceNames = slices.Sorted(slices.Values(rule.ResourceNames))
		require.Equal(t, rbacv1.PolicyRule{
			APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"get"}, ResourceNames: expected[role.Namespace],
		}, rule, role.Namespace)
		if advisory {
			require.Empty(t, role.Annotations)
		}
	}
	require.Equal(t, len(expected), roleCount)
	bindingCount := 0
	for _, binding := range rendered.roleBindings {
		if binding.Name != account {
			continue
		}
		bindingCount++
		require.Contains(t, expected, binding.Namespace)
		require.Equal(t, roleRef, binding.RoleRef)
		require.Equal(t, subjects, binding.Subjects)
		if advisory {
			require.Empty(t, binding.Annotations)
		}
	}
	require.Equal(t, len(expected), bindingCount)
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

				require.Contains(t, rendered.clusterRoles, account)
				require.ElementsMatch(t, []rbacv1.PolicyRule{
					{APIGroups: []string{""}, Resources: []string{"nodes"}, Verbs: []string{"get", "list"}},
					{APIGroups: []string{"storage.k8s.io"}, Resources: []string{"storageclasses", "csidrivers"}, Verbs: []string{"get", "list"}},
					{APIGroups: []string{"apiextensions.k8s.io"}, Resources: []string{"customresourcedefinitions"}, Verbs: []string{"get", "list"}},
				}, rendered.clusterRoles[account].Rules)
				var clusterBindings []rbacv1.ClusterRoleBinding
				for _, binding := range rendered.clusterRoleBindings {
					if binding.Name == account {
						clusterBindings = append(clusterBindings, binding)
					}
				}
				require.Len(t, clusterBindings, 1)
				clusterBinding := clusterBindings[0]
				require.Equal(t, rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: account}, clusterBinding.RoleRef)
				require.Equal(t, []rbacv1.Subject{{Kind: "ServiceAccount", Name: account, Namespace: rbacReleaseNamespace}}, clusterBinding.Subjects)

				assertPreflightSecretGrants(t, rendered, account, tc.secretNames, !mandatory)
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
	weights := map[string]int{"ServiceAccount": -30, "ClusterRole": -30, "Role": -30, "ClusterRoleBinding": -25, "RoleBinding": -25, "Job": -20}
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
	assertPreflightSecretGrants(t, rendered, account, map[string][]string{"ceph-trim": {"trimmed-secret"}}, false)
	var nodeRefs []SecretRef
	for _, arg := range rendered.job.Spec.Template.Spec.Containers[0].Args {
		if raw, ok := strings.CutPrefix(arg, "--preflight-node-stage-secrets="); ok {
			parsed, err := ParseSecretRefsCSV(raw)
			require.NoError(t, err)
			nodeRefs = append(nodeRefs, parsed...)
		}
	}
	require.Equal(t, []SecretRef{{Namespace: "ceph-trim", Name: "trimmed-secret"}}, nodeRefs)
	require.False(t, rendered.allowsNamedSecret("get", SecretRef{Namespace: "csi-system", Name: "orphan"}))
	_, err := parseJobSecretRefs(t, rendered.job, "preflight-provisioner-secrets")
	require.ErrorContains(t, err, "entry 1")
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
			assertPreflightSecretGrants(t, rendered, rendered.job.Spec.Template.Spec.ServiceAccountName, nil, !mandatory)
			for _, flag := range []string{"preflight-node-stage-secrets", "preflight-provisioner-secrets"} {
				_, err := parseJobSecretRefs(t, rendered.job, flag)
				require.ErrorContains(t, err, "entry 1")
			}
		})
	}
}

func TestPreflightMalformedSecretRefsReceiveNoGrant(t *testing.T) {
	for _, mandatory := range []bool{false, true} {
		t.Run(fmt.Sprintf("mandatory=%t", mandatory), func(t *testing.T) {
			longNamespace := strings.Repeat("n", 64)
			longName := strings.Repeat("a", 254)
			rendered := renderPreflightRBAC(t, "fixture", 3, map[string]interface{}{
				"enabled":            true,
				"failReleaseOnError": mandatory,
				"nodeStageSecretRefs": []interface{}{
					map[string]interface{}{"namespace": "ceph csi", "name": "node-stage"},
					map[string]interface{}{"namespace": "ceph-csi", "name": `bad"name`},
					map[string]interface{}{"namespace": "ceph-csi", "name": "node.stage"},
				},
				"provisionerSecretRefs": []interface{}{
					map[string]interface{}{"namespace": longNamespace, "name": "admin"},
					map[string]interface{}{"namespace": "ceph-csi", "name": longName},
					map[string]interface{}{"namespace": "ceph.csi", "name": "admin"},
					map[string]interface{}{"namespace": "ceph-csi", "name": "provisioner"},
				},
			})
			assertPreflightSecretGrants(t, rendered, rendered.job.Spec.Template.Spec.ServiceAccountName,
				map[string][]string{"ceph-csi": {"node.stage", "provisioner"}}, !mandatory)
			for _, flag := range []string{"preflight-node-stage-secrets", "preflight-provisioner-secrets"} {
				_, err := parseJobSecretRefs(t, rendered.job, flag)
				require.ErrorContains(t, err, "entry 1")
			}
		})
	}
}

func TestPreflightRejectsMalformedSecretDespiteValidSiblingGrant(t *testing.T) {
	for _, mandatory := range []bool{false, true} {
		for _, malformedGroup := range []string{"nodeStage", "provisioner"} {
			t.Run(fmt.Sprintf("mandatory=%t/%s", mandatory, malformedGroup), func(t *testing.T) {
				values := map[string]interface{}{"enabled": true, "failReleaseOnError": mandatory}
				for _, group := range []string{"nodeStage", "provisioner"} {
					name := "shared"
					if group == malformedGroup {
						name = "shared,"
					}
					values[group+"SecretRefs"] = []interface{}{map[string]interface{}{"namespace": "ceph-csi", "name": name}}
				}
				rendered := renderPreflightRBAC(t, "fixture", 3, values)
				assertPreflightSecretGrants(t, rendered, rendered.job.Spec.Template.Spec.ServiceAccountName,
					map[string][]string{"ceph-csi": {"shared"}}, !mandatory)
				for group, flag := range map[string]string{
					"nodeStage": "preflight-node-stage-secrets", "provisioner": "preflight-provisioner-secrets",
				} {
					refs, err := parseJobSecretRefs(t, rendered.job, flag)
					if group == malformedGroup {
						require.ErrorContains(t, err, "entry 1")
						require.Nil(t, refs)
					} else {
						require.NoError(t, err)
						require.Equal(t, []SecretRef{{Namespace: "ceph-csi", Name: "shared"}}, refs)
					}
				}
			})
		}
	}
}

func TestPreflightNamespacedGrantsKeepRevisionNames(t *testing.T) {
	refs := []interface{}{map[string]interface{}{"namespace": "ceph-csi", "name": "cephfs"}}
	for _, name := range []string{"fixture", longHookReleaseName} {
		previous := ""
		for _, revision := range []int{12, 13, 105} {
			rendered := renderPreflightRBAC(t, name, revision, map[string]interface{}{"enabled": true, "nodeStageSecretRefs": refs})
			account := rendered.job.Spec.Template.Spec.ServiceAccountName
			require.LessOrEqual(t, len(account), 63)
			require.True(t, strings.HasSuffix(account, fmt.Sprintf("-preflight-r%d", revision)), account)
			require.NotEqual(t, previous, account)
			previous = account
			assertPreflightSecretGrants(t, rendered, account, map[string][]string{"ceph-csi": {"cephfs"}}, false)
		}
	}
}

func TestPreflightHookRunsBeforeStorageClassReconcile(t *testing.T) {
	rendered, err := renderUpgradeChart(t, map[string]any{
		"preflight":             map[string]any{"enabled": true, "failReleaseOnError": true},
		"storageClassReconcile": map[string]any{"enabled": true},
		"storageClasses": []any{map[string]any{
			"name":              "ceph-scsi",
			"volumeBindingMode": "WaitForFirstConsumer",
			"parameters":        map[string]any{"datastoreIDs": "100", "devPrefix": "sd"},
		}},
	})
	require.NoError(t, err)

	var preflightJob, reconcileJob batchv1.Job
	var reconcileCM corev1.ConfigMap
	require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/preflight-job.yaml"]), &preflightJob))
	require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/storageclass-reconcile-configmap.yaml"]), &reconcileCM))
	require.NoError(t, yaml.UnmarshalStrict([]byte(rendered["opennebula-csi/templates/storageclass-reconcile-job.yaml"]), &reconcileJob))

	pfWeight, err := strconv.Atoi(preflightJob.Annotations["helm.sh/hook-weight"])
	require.NoError(t, err)
	cmWeight, err := strconv.Atoi(reconcileCM.Annotations["helm.sh/hook-weight"])
	require.NoError(t, err)
	recWeight, err := strconv.Atoi(reconcileJob.Annotations["helm.sh/hook-weight"])
	require.NoError(t, err)
	require.Less(t, pfWeight, cmWeight)
	require.Less(t, cmWeight, recWeight)
}
