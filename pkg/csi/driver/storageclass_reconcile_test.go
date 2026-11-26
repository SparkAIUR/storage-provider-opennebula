package driver

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/chartutil"
	"helm.sh/helm/v3/pkg/engine"
	"helm.sh/helm/v3/pkg/releaseutil"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"sigs.k8s.io/yaml"
)

const (
	chartStorageClassFixedHash       = "bd485083439dc95e036bae5c8e7d0f1a425bb912e0d276e89904925b4e40b4fe"
	chartStorageClassExpandableHash  = "0dbf49f5c04eb481020b5a89c97a825a1c51aa08b64ea44be3ce22dd36fc2171"
	chartStorageClassTopologyHash    = "61219f3ecfc045807332bf715a7c3f8fc8bce25d984bd170329e0c3f71e1a857"
	storageClassFixtureHelmNamespace = "helm-system"
)

func TestStorageClassReconcileRecreatesUnmodifiedChartManagedClass(t *testing.T) {
	const name = "opennebula-local"
	prior, _ := renderStorageClassReconcileFixture(t, storageClassReconcileValues(name, false))
	target, input := renderStorageClassReconcileFixture(t, storageClassReconcileValues(name, true))
	live := prior[name].DeepCopy()
	live.UID, live.ResourceVersion = "uid-live", "7"
	wantHash := target[name].Annotations[storageClassAnnotationAppliedSpecHash]
	require.Equal(t, chartStorageClassExpandableHash, wantHash)

	withoutHash := input.DeepCopy()
	desired, err := decodeStorageClassReconcileDesired(withoutHash.Data[storageClassReconcileDataKey])
	require.NoError(t, err)
	require.Len(t, desired, 1)
	desired[0].SpecHash = ""
	withoutHash.Data[storageClassReconcileDataKey] = storageClassReconcilePayload(t, desired)
	for _, tc := range []struct {
		name  string
		input *corev1.ConfigMap
	}{{"rendered input", input}, {"desired hash omitted", withoutHash}} {
		t.Run(tc.name, func(t *testing.T) {
			client := fake.NewSimpleClientset(live.DeepCopy(), tc.input)
			var out bytes.Buffer
			opts := StorageClassReconcileOptions{Namespace: tc.input.Namespace, ConfigMapName: tc.input.Name}
			require.NoError(t, RunStorageClassReconcile(context.Background(), client, opts, &out))
			require.Contains(t, out.String(), "recreated")

			updated, err := client.StorageV1().StorageClasses().Get(context.Background(), name, metav1.GetOptions{})
			require.NoError(t, err)
			require.NotNil(t, updated.AllowVolumeExpansion)
			require.True(t, *updated.AllowVolumeExpansion)
			require.Equal(t, wantHash, updated.Annotations[storageClassAnnotationAppliedSpecHash])
			require.Equal(t, wantHash, storageClassLiveSpecHash(updated))
			require.Equal(t, "Helm", updated.Labels["app.kubernetes.io/managed-by"])
			require.Equal(t, "rel", updated.Annotations["meta.helm.sh/release-name"])
			require.Equal(t, storageClassFixtureHelmNamespace, updated.Annotations["meta.helm.sh/release-namespace"])
			require.Equal(t, "default", updated.Annotations["storage-provider.opennebula.sparkaiur.io/release-namespace"])
		})
	}
}

func TestStorageClassReconcileRejectsUnboundDesiredHashBeforeBatchActions(t *testing.T) {
	for _, tc := range []struct {
		field  string
		mutate func(*StorageClassReconcileDesired)
	}{
		{"provisioner", func(d *StorageClassReconcileDesired) { d.Provisioner = "example.invalid/other" }},
		{"reclaim policy", func(d *StorageClassReconcileDesired) { d.ReclaimPolicy = "Retain" }},
		{"expansion flag", func(d *StorageClassReconcileDesired) { d.AllowExpansion = true }},
		{"allowed topologies", func(d *StorageClassReconcileDesired) {
			d.AllowedTopologies = []corev1.TopologySelectorTerm{{MatchLabelExpressions: []corev1.TopologySelectorLabelRequirement{
				{Key: "example.invalid/zone", Values: []string{"west"}},
			}}}
		}},
		{"mount options", func(d *StorageClassReconcileDesired) { d.MountOptions = []string{"discard"} }},
		{"binding mode", func(d *StorageClassReconcileDesired) { d.VolumeBindingMode = "Immediate" }},
		{"parameters", func(d *StorageClassReconcileDesired) { d.Parameters["datastoreIDs"] = "102" }},
	} {
		t.Run(tc.field, func(t *testing.T) {
			class := testDesiredStorageClass("forged", false)
			tc.mutate(&class)
			live := ownedOutdatedStorageClass(t, class.Name)
			live.Annotations = nil
			client := reconcileFixture(t, []StorageClassReconcileDesired{
				testDesiredStorageClass("valid-first", false), class,
			}, live)
			err := RunStorageClassReconcile(context.Background(), client, StorageClassReconcileOptions{
				Namespace: "default", ConfigMapName: "sc-reconcile", AdoptUnannotated: true,
			}, nil)
			require.ErrorContains(t, err, "storageclass forged specHash differs from the desired spec")
			for _, action := range client.Actions() {
				require.NotEqual(t, storageClassGVR, action.GetResource())
			}
		})
	}
}

func TestStorageClassReconcileRejectsAmbiguousPayloadBeforeBatchActions(t *testing.T) {
	const payload = `[
		{"name":"valid-first","releaseName":"rel","releaseNamespace":"default"},
		{
			"name":"existing","releaseName":"rel","releaseNamespace":"default",
			"annotations":{"example.invalid/Owner":"storage"},
			"labels":{"example.invalid/Team":"storage","example.invalid/team":"platform"},
			"parameters":{"datastoreIDs":"102"},
			"allowedTopologies":[{"matchLabelExpressions":[{"key":"example.invalid/zone","values":["west"]}]}]
		}
	]`
	for _, tc := range []struct {
		name, member, replacement string
	}{
		{name: "canonical payload"},
		{name: "duplicate class name", member: `"name":"existing"`, replacement: `"name":"other","name":"existing"`},
		{name: "aliased class name", member: `"name":"existing"`, replacement: `"Name":"existing"`},
		{name: "duplicate annotation", member: `"example.invalid/Owner":"storage"`, replacement: `"example.invalid/Owner":"other","example.invalid/Owner":"storage"`},
		{name: "duplicate label", member: `"example.invalid/Team":"storage"`, replacement: `"example.invalid/Team":"other","example.invalid/Team":"storage"`},
		{name: "duplicate parameter", member: `"datastoreIDs":"102"`, replacement: `"datastoreIDs":"999","datastore\u0049Ds":"102"`},
		{name: "duplicate topology term member", member: `"matchLabelExpressions":`, replacement: `"matchLabelExpressions":[],"matchLabelExpressions":`},
		{name: "duplicate topology expression values", member: `"values":["west"]`, replacement: `"values":["east"],"values":["west"]`},
		{name: "aliased topology expression key", member: `"key":"example.invalid/zone"`, replacement: `"Key":"example.invalid/zone"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			raw := payload
			if tc.member != "" {
				require.Contains(t, raw, tc.member)
				raw = strings.Replace(raw, tc.member, tc.replacement, 1)
			}
			live := ownedOutdatedStorageClass(t, "existing")
			input := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sc-reconcile"},
				Data:       map[string]string{storageClassReconcileDataKey: raw},
			}
			client := fake.NewSimpleClientset(live, input)
			opts := StorageClassReconcileOptions{Namespace: input.Namespace, ConfigMapName: input.Name}
			var out bytes.Buffer
			err := RunStorageClassReconcile(ctx, client, opts, &out)
			if tc.member != "" {
				require.ErrorContains(t, err, "failed to decode storageclass reconcile payload")
				require.Empty(t, out.String())
				require.Len(t, client.Actions(), 1)
				require.True(t, client.Actions()[0].Matches("get", "configmaps"))
				return
			}
			require.NoError(t, err)
			require.Contains(t, out.String(), "storageclass valid-first: created")
			require.Contains(t, out.String(), "storageclass existing: recreated")
			after, err := client.StorageV1().StorageClasses().Get(ctx, "existing", metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, "102", after.Parameters["datastoreIDs"])
			require.Equal(t, "storage", after.Annotations["example.invalid/Owner"])
			require.Equal(t, "storage", after.Labels["example.invalid/Team"])
			require.Equal(t, "platform", after.Labels["example.invalid/team"])
		})
	}
}

func TestStorageClassReconcileValidatesEntireReplacementBatchBeforeWrites(t *testing.T) {
	for _, tc := range []struct {
		field  string
		mutate func(*StorageClassReconcileDesired)
	}{
		{"metadata.name", func(d *StorageClassReconcileDesired) { d.Name = "invalid/name" }},
		{"provisioner", func(d *StorageClassReconcileDesired) { d.Provisioner = "bad domain/driver" }},
		{"reclaimPolicy", func(d *StorageClassReconcileDesired) { d.ReclaimPolicy = "Keep" }},
		{"volumeBindingMode", func(d *StorageClassReconcileDesired) { d.VolumeBindingMode = "WaitForConsumer" }},
		{"allowedTopologies", func(d *StorageClassReconcileDesired) {
			d.AllowedTopologies = []corev1.TopologySelectorTerm{{MatchLabelExpressions: []corev1.TopologySelectorLabelRequirement{
				{Key: "example.invalid/zone", Values: []string{"bad zone"}},
			}}}
		}},
		{"parameters", func(d *StorageClassReconcileDesired) { d.Parameters[""] = "value" }},
		{"parameters", func(d *StorageClassReconcileDesired) { d.Parameters["large"] = strings.Repeat("a", 256*1024) }},
		{"metadata.labels", func(d *StorageClassReconcileDesired) { d.Labels = map[string]string{"app": "bad label"} }},
		{"metadata.annotations", func(d *StorageClassReconcileDesired) {
			d.Annotations = map[string]string{"example.invalid/annotation": strings.Repeat("a", 256*1024)}
		}},
	} {
		t.Run(tc.field, func(t *testing.T) {
			ctx := context.Background()
			live := ownedOutdatedStorageClass(t, "existing")
			invalid := testDesiredStorageClass(live.Name, true)
			tc.mutate(&invalid)
			invalid.SpecHash = storageClassDesiredSpecHash(invalid)
			client := reconcileFixture(t, []StorageClassReconcileDesired{testDesiredStorageClass("valid-first", false), invalid}, live)
			require.ErrorContains(t, RunStorageClassReconcile(ctx, client, StorageClassReconcileOptions{
				Namespace: "default", ConfigMapName: "sc-reconcile",
			}, nil), tc.field)
			for _, action := range client.Actions() {
				require.NotEqual(t, storageClassGVR, action.GetResource())
			}
			after, err := client.StorageV1().StorageClasses().Get(ctx, live.Name, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, live, after)
		})
	}
}

func TestStorageClassReconcileBindsAPIDefaultsForOmittedFields(t *testing.T) {
	const name = "opennebula-defaults"
	values := storageClassReconcileValues(name, false)
	values["volumeBindingMode"] = "Immediate"
	classes, input := renderStorageClassReconcileFixture(t, values)
	wantHash := classes[name].Annotations[storageClassAnnotationAppliedSpecHash]
	var payload []StorageClassReconcileDesired
	require.NoError(t, json.Unmarshal([]byte(input.Data[storageClassReconcileDataKey]), &payload))
	require.Len(t, payload, 1)
	desired := payload[0]
	desired.ReclaimPolicy, desired.VolumeBindingMode = "", ""

	for _, hash := range []string{wantHash, ""} {
		t.Run(fmt.Sprintf("hash-supplied-%t", hash != ""), func(t *testing.T) {
			ctx := context.Background()
			desired.SpecHash = hash
			client := reconcileFixture(t, []StorageClassReconcileDesired{desired})
			opts := StorageClassReconcileOptions{Namespace: "default", ConfigMapName: "sc-reconcile"}
			var out bytes.Buffer
			require.NoError(t, RunStorageClassReconcile(ctx, client, opts, &out))
			require.Equal(t, "storageclass "+name+": created\n", out.String())
			created, err := client.StorageV1().StorageClasses().Get(ctx, name, metav1.GetOptions{})
			require.NoError(t, err)
			require.NotNil(t, created.ReclaimPolicy)
			require.NotNil(t, created.VolumeBindingMode)
			require.Equal(t, corev1.PersistentVolumeReclaimDelete, *created.ReclaimPolicy)
			require.Equal(t, storagev1.VolumeBindingImmediate, *created.VolumeBindingMode)
			require.Equal(t, wantHash, created.Annotations[storageClassAnnotationAppliedSpecHash])

			out.Reset()
			require.NoError(t, RunStorageClassReconcile(ctx, client, opts, &out))
			require.Equal(t, "storageclass "+name+": unchanged\n", out.String())
			require.Equal(t, []string{name}, storageClassCreates(client))
		})
	}
}

func TestStorageClassReconcileTreatsMissingAllowedTopologiesAsEmpty(t *testing.T) {
	const name = "opennebula-local"
	prior, _ := renderStorageClassReconcileFixture(t, storageClassReconcileValues(name, false))
	live := prior[name].DeepCopy()
	live.UID, live.ResourceVersion = "uid-live", "7"
	require.Empty(t, live.AllowedTopologies)
	priorHash := live.Annotations[storageClassAnnotationAppliedSpecHash]
	require.Equal(t, chartStorageClassFixedHash, priorHash)
	require.Equal(t, priorHash, storageClassLiveSpecHash(live))

	topologies := []corev1.TopologySelectorTerm{
		{
			MatchLabelExpressions: []corev1.TopologySelectorLabelRequirement{
				{
					Key:    "topology.opennebula.sparkaiur.io/system-ds",
					Values: []string{"100", "104"},
				},
			},
		},
	}
	values := storageClassReconcileValues(name, false)
	values["allowedTopologies"] = topologies
	target, input := renderStorageClassReconcileFixture(t, values)
	wantHash := target[name].Annotations[storageClassAnnotationAppliedSpecHash]
	require.Equal(t, chartStorageClassTopologyHash, wantHash)
	client := fake.NewSimpleClientset(live, input)

	var out bytes.Buffer
	err := RunStorageClassReconcile(context.Background(), client, StorageClassReconcileOptions{
		Namespace:     input.Namespace,
		ConfigMapName: input.Name,
	}, &out)
	require.NoError(t, err)
	require.Contains(t, out.String(), "recreated")
	updated, err := client.StorageV1().StorageClasses().Get(context.Background(), name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, topologies, updated.AllowedTopologies)
	require.Equal(t, wantHash, updated.Annotations[storageClassAnnotationAppliedSpecHash])
	require.Equal(t, wantHash, storageClassLiveSpecHash(updated))
}

func TestStorageClassReconcileRejectsManualMutationByDefault(t *testing.T) {
	desired := testDesiredStorageClass("opennebula-local", false)
	live, reason := desiredStorageClassObject(desired, desired.SpecHash)
	require.Empty(t, reason)
	live.Parameters["datastoreIDs"] = "999"

	payload := storageClassReconcilePayload(t, []StorageClassReconcileDesired{testDesiredStorageClass("opennebula-local", true)})
	client := fake.NewSimpleClientset(
		live,
		&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: "sc-reconcile", Namespace: "default"},
			Data:       map[string]string{storageClassReconcileDataKey: payload},
		},
	)

	err := RunStorageClassReconcile(context.Background(), client, StorageClassReconcileOptions{
		Namespace:     "default",
		ConfigMapName: "sc-reconcile",
	}, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "manually modified")
}

func TestStorageClassReconcileAdoptsUnannotatedExactMatch(t *testing.T) {
	desired := testDesiredStorageClass("opennebula-local", true)
	_, renderedInput := renderStorageClassReconcileFixture(t, storageClassReconcileValues(desired.Name, true))
	for _, tc := range []struct {
		name        string
		annotations map[string]string
		labels      map[string]string
	}{
		{name: "unannotated"},
		{name: "instance label only", labels: map[string]string{"app.kubernetes.io/instance": "other"}},
		{
			name: "exact Helm owner with namespace override and different instance",
			annotations: map[string]string{
				"meta.helm.sh/release-name":      "rel",
				"meta.helm.sh/release-namespace": storageClassFixtureHelmNamespace,
			},
			labels: map[string]string{"app.kubernetes.io/managed-by": "Helm", "app.kubernetes.io/instance": "other"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			live, reason := desiredStorageClassObject(desired, desired.SpecHash)
			require.Empty(t, reason)
			live.Annotations, live.Labels = tc.annotations, tc.labels
			client := fake.NewSimpleClientset(live, renderedInput)
			opts := StorageClassReconcileOptions{Namespace: renderedInput.Namespace, ConfigMapName: renderedInput.Name, AdoptUnannotated: true}
			var out bytes.Buffer
			require.NoError(t, RunStorageClassReconcile(context.Background(), client, opts, &out))
			require.Equal(t, "storageclass opennebula-local: adopted (live spec matched desired chart spec)\n", out.String())
			updated, err := client.StorageV1().StorageClasses().Get(context.Background(), desired.Name, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, "true", updated.Annotations[storageClassAnnotationChartManaged])
			require.Equal(t, desired.ReleaseName, updated.Annotations[storageClassAnnotationReleaseName])
			require.Equal(t, desired.ReleaseNamespace, updated.Annotations[storageClassAnnotationReleaseNamespace])
			require.Equal(t, chartStorageClassExpandableHash, updated.Annotations[storageClassAnnotationAppliedSpecHash])
			require.Equal(t, tc.labels, updated.Labels)
			for key, value := range tc.annotations {
				require.Equal(t, value, updated.Annotations[key], key)
			}
		})
	}
}

func TestStorageClassReconcileLegacyPayloadDoesNotInferHelmOwner(t *testing.T) {
	const name = "opennebula-local"
	const blocked = "Helm owner unverifiable: payload lacks Helm release namespace"
	ctx := context.Background()
	target, input := renderStorageClassReconcileFixture(t, storageClassReconcileValues(name, true))
	prior, _ := renderStorageClassReconcileFixture(t, storageClassReconcileValues(name, false))
	desired, err := decodeStorageClassReconcileDesired(input.Data[storageClassReconcileDataKey])
	require.NoError(t, err)
	require.Len(t, desired, 1)
	require.Equal(t, "default", desired[0].ReleaseNamespace)
	require.Equal(t, storageClassFixtureHelmNamespace, desired[0].HelmReleaseNamespace)
	desired[0].HelmReleaseNamespace = ""
	desired[0].Annotations["meta.helm.sh/release-name"] = "rel"
	desired[0].Annotations["meta.helm.sh/release-namespace"] = "default"
	input.Data[storageClassReconcileDataKey] = storageClassReconcilePayload(t, desired)
	opts := StorageClassReconcileOptions{Namespace: input.Namespace, ConfigMapName: input.Name, AdoptUnannotated: true}

	adoptable := target[name].DeepCopy()
	adoptable.Annotations, adoptable.Labels = nil, nil
	recreatable := prior[name].DeepCopy()
	delete(recreatable.Annotations, "meta.helm.sh/release-name")
	delete(recreatable.Annotations, "meta.helm.sh/release-namespace")
	delete(recreatable.Labels, "app.kubernetes.io/managed-by")
	recreatable.UID, recreatable.ResourceVersion = "uid-verified", "7"

	for _, operation := range []struct {
		name string
		live *storagev1.StorageClass
	}{{"adopt", adoptable}, {"recreate", recreatable}} {
		for _, claim := range []struct {
			name          string
			helmName      string
			helmNamespace string
			managedByHelm bool
		}{
			{name: "matches CSI namespace", helmName: "rel", helmNamespace: "default", managedByHelm: true},
			{name: "matches original Helm namespace", helmName: "rel", helmNamespace: storageClassFixtureHelmNamespace, managedByHelm: true},
			{name: "name only", helmName: "rel"},
			{name: "namespace only", helmNamespace: "default"},
			{name: "manager only", managedByHelm: true},
		} {
			t.Run(operation.name+"/"+claim.name, func(t *testing.T) {
				live := operation.live.DeepCopy()
				if live.Annotations == nil {
					live.Annotations = map[string]string{}
				}
				if claim.helmName != "" {
					live.Annotations["meta.helm.sh/release-name"] = claim.helmName
				}
				if claim.helmNamespace != "" {
					live.Annotations["meta.helm.sh/release-namespace"] = claim.helmNamespace
				}
				if claim.managedByHelm {
					if live.Labels == nil {
						live.Labels = map[string]string{}
					}
					live.Labels["app.kubernetes.io/managed-by"] = "Helm"
				}
				client := fake.NewSimpleClientset(input, live)
				var out bytes.Buffer
				require.ErrorContains(t, RunStorageClassReconcile(ctx, client, opts, &out), blocked)
				require.Equal(t, "storageclass opennebula-local: blocked ("+blocked+")\n", out.String())
				for _, action := range client.Actions() {
					if action.GetResource() == storageClassGVR {
						require.Equal(t, "get", action.GetVerb())
					}
				}
				after, err := client.StorageV1().StorageClasses().Get(ctx, name, metav1.GetOptions{})
				require.NoError(t, err)
				require.Equal(t, live, after)
			})
		}
	}

	for _, tc := range []struct {
		name       string
		live       *storagev1.StorageClass
		wantResult string
	}{
		{name: "create", wantResult: "created"},
		{name: "adopt", live: adoptable, wantResult: "adopted (live spec matched desired chart spec)"},
		{name: "recreate", live: recreatable, wantResult: "recreated (chart spec hash changed)"},
	} {
		t.Run(tc.name+" without a live Helm claim", func(t *testing.T) {
			client := fake.NewSimpleClientset(input)
			if tc.live != nil {
				client = fake.NewSimpleClientset(input, tc.live.DeepCopy())
			}
			var out bytes.Buffer
			require.NoError(t, RunStorageClassReconcile(ctx, client, opts, &out))
			require.Equal(t, "storageclass opennebula-local: "+tc.wantResult+"\n", out.String())
			after, err := client.StorageV1().StorageClasses().Get(ctx, name, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, "default", after.Annotations[storageClassAnnotationReleaseNamespace])
			require.Equal(t, chartStorageClassExpandableHash, after.Annotations[storageClassAnnotationAppliedSpecHash])
			require.NotContains(t, after.Annotations, "meta.helm.sh/release-name")
			require.NotContains(t, after.Annotations, "meta.helm.sh/release-namespace")
			require.NotEqual(t, "Helm", after.Labels["app.kubernetes.io/managed-by"])
		})
	}
}

func TestStorageClassReconcileHookUsesHelmReleaseOwnership(t *testing.T) {
	const name = "opennebula-local"
	ctx := context.Background()
	prior, _ := renderStorageClassReconcileFixture(t, storageClassReconcileValues(name, false))
	live := prior[name].DeepCopy()
	live.UID, live.ResourceVersion = "uid-verified", "7"
	values := storageClassReconcileValues(name, true)
	values["labels"] = map[string]any{"app.kubernetes.io/managed-by": "custom", "example.com/class": "local"}
	values["annotations"] = map[string]any{
		"meta.helm.sh/release-name": "old-release", "meta.helm.sh/release-namespace": "default",
		"example.com/class-description": "local volumes",
	}
	rendered, prefix := renderStorageClassReconcileTemplates(t, values)
	var input corev1.ConfigMap
	require.NoError(t, yaml.UnmarshalStrict([]byte(rendered[prefix+"storageclass-reconcile-configmap.yaml"]), &input))
	desired, err := decodeStorageClassReconcileDesired(input.Data[storageClassReconcileDataKey])
	require.NoError(t, err)
	require.Len(t, desired, 1)
	require.Equal(t, "rel", desired[0].ReleaseName)
	require.Equal(t, "default", desired[0].ReleaseNamespace)
	wantLabels := map[string]string{"app.kubernetes.io/managed-by": "Helm", "example.com/class": "local"}
	wantAnnotations := map[string]string{
		"meta.helm.sh/release-name":                                  "rel",
		"meta.helm.sh/release-namespace":                             storageClassFixtureHelmNamespace,
		"example.com/class-description":                              "local volumes",
		"storage-provider.opennebula.sparkaiur.io/release-namespace": "default",
	}
	for key, value := range wantLabels {
		require.Equal(t, value, desired[0].Labels[key], key)
	}
	for key, value := range wantAnnotations {
		require.Equal(t, value, desired[0].Annotations[key], key)
	}

	var job batchv1.Job
	require.NoError(t, yaml.UnmarshalStrict([]byte(rendered[prefix+"storageclass-reconcile-job.yaml"]), &job))
	require.Len(t, job.Spec.Template.Spec.Containers, 1)
	mode, opts, err := parseStorageClassJobArgs(job.Spec.Template.Spec.Containers[0].Args)
	require.NoError(t, err)
	require.Equal(t, "storageclass-reconcile", mode)
	require.True(t, opts.DeferMissingToHelm)
	client := fake.NewSimpleClientset(&input, live)
	var out bytes.Buffer
	require.NoError(t, RunStorageClassReconcile(ctx, client, opts, &out))
	require.Equal(t, "storageclass opennebula-local: recreated (chart spec hash changed)\n", out.String())
	require.Equal(t, []string{name}, storageClassCreates(client))
	recreated, err := client.StorageV1().StorageClasses().Get(ctx, name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, chartStorageClassExpandableHash, storageClassLiveSpecHash(recreated))
	for key, value := range wantLabels {
		require.Equal(t, value, recreated.Labels[key], key)
	}
	for key, value := range wantAnnotations {
		require.Equal(t, value, recreated.Annotations[key], key)
	}
}

func TestStorageClassReconcileRejectsIncompleteCSIReleaseIdentity(t *testing.T) {
	const name = "opennebula-local"
	const blocked = "desired CSI release identity incomplete"
	ctx := context.Background()
	target, input := renderStorageClassReconcileFixture(t, storageClassReconcileValues(name, true))
	adoptable := target[name].DeepCopy()
	adoptable.Annotations, adoptable.Labels = nil, nil
	manualPayload := storageClassReconcilePayload(t, []StorageClassReconcileDesired{testDesiredStorageClass(name, true)})
	flags := flag.NewFlagSet("manual", flag.ContinueOnError)
	_, opts := BindStorageClassReconcileCLI(flags)
	require.NoError(t, flags.Parse([]string{
		"--mode=storageclass-reconcile",
		"--storageclass-reconcile-namespace=" + input.Namespace,
		"--storageclass-reconcile-configmap=" + input.Name,
	}))

	for _, field := range []string{"releaseName", "releaseNamespace"} {
		for _, invalid := range []struct {
			name  string
			value json.RawMessage
		}{{name: "omitted"}, {name: "whitespace", value: json.RawMessage(`" \t "`)}} {
			t.Run(field+"/"+invalid.name, func(t *testing.T) {
				var payload []map[string]json.RawMessage
				require.NoError(t, json.Unmarshal([]byte(manualPayload), &payload))
				if invalid.value == nil {
					delete(payload[0], field)
				} else {
					payload[0][field] = invalid.value
				}
				raw, err := json.Marshal(payload)
				require.NoError(t, err)
				configMap := input.DeepCopy()
				configMap.Data[storageClassReconcileDataKey] = string(raw)

				for _, operation := range []struct {
					name    string
					objects []runtime.Object
				}{{name: "create", objects: []runtime.Object{configMap}}, {name: "adopt", objects: []runtime.Object{configMap, adoptable.DeepCopy()}}} {
					t.Run(operation.name, func(t *testing.T) {
						client := fake.NewSimpleClientset(operation.objects...)
						var out bytes.Buffer
						require.ErrorContains(t, RunStorageClassReconcile(ctx, client, *opts, &out), blocked)
						require.Equal(t, "storageclass "+name+": blocked ("+blocked+")\n", out.String())
						for _, action := range client.Actions() {
							if action.GetResource() == storageClassGVR {
								require.Equal(t, "get", action.GetVerb())
							}
						}
						after, err := client.StorageV1().StorageClasses().Get(ctx, name, metav1.GetOptions{})
						if operation.name == "adopt" {
							require.NoError(t, err)
							require.Equal(t, adoptable, after)
						} else {
							require.True(t, apierrors.IsNotFound(err), "%v", err)
						}
					})
				}
			})
		}
	}
}

func TestStorageClassReconcileRejectsInvalidDesiredHelmOwnership(t *testing.T) {
	const name = "opennebula-local"
	const blocked = "invalid desired Helm ownership: foreign or partial ownership"
	ctx := context.Background()
	prior, _ := renderStorageClassReconcileFixture(t, storageClassReconcileValues(name, false))
	live := prior[name].DeepCopy()
	live.UID, live.ResourceVersion = "uid-verified", "7"
	target, _ := renderStorageClassReconcileFixture(t, storageClassReconcileValues(name, true))
	adoptable := target[name].DeepCopy()
	adoptable.Annotations, adoptable.Labels = nil, nil
	for _, claim := range []struct {
		name        string
		manager     string
		annotations map[string]string
	}{
		{name: "Helm manager only", manager: "Helm"},
		{
			name: "Helm manager without release namespace", manager: "Helm",
			annotations: map[string]string{"meta.helm.sh/release-name": "rel"},
		},
		{
			name: "Helm manager without release name", manager: "Helm",
			annotations: map[string]string{"meta.helm.sh/release-namespace": storageClassFixtureHelmNamespace},
		},
		{
			name: "custom manager with release name", manager: "custom",
			annotations: map[string]string{"meta.helm.sh/release-name": "rel"},
		},
		{
			name: "custom manager with release namespace", manager: "custom",
			annotations: map[string]string{"meta.helm.sh/release-namespace": storageClassFixtureHelmNamespace},
		},
		{
			name: "foreign release name", manager: "Helm",
			annotations: map[string]string{"meta.helm.sh/release-name": "other"},
		},
		{
			name: "foreign release namespace", manager: "Helm",
			annotations: map[string]string{"meta.helm.sh/release-namespace": "default"},
		},
		{
			name: "empty release name", manager: "Helm",
			annotations: map[string]string{"meta.helm.sh/release-name": ""},
		},
	} {
		desired := testDesiredStorageClass(name, true)
		desired.HelmReleaseNamespace = storageClassFixtureHelmNamespace
		desired.Labels = map[string]string{"app.kubernetes.io/managed-by": claim.manager}
		desired.Annotations = claim.annotations
		for _, operation := range []struct {
			name string
			live *storagev1.StorageClass
		}{{name: "create"}, {name: "recreate", live: live}, {name: "adopt", live: adoptable}} {
			t.Run(claim.name+"/"+operation.name, func(t *testing.T) {
				flags := flag.NewFlagSet(operation.name, flag.ContinueOnError)
				_, opts := BindStorageClassReconcileCLI(flags)
				require.NoError(t, flags.Parse([]string{"--storageclass-reconcile-namespace=default", "--storageclass-reconcile-configmap=sc-reconcile"}))
				var objects []runtime.Object
				if operation.live != nil {
					objects = append(objects, operation.live.DeepCopy())
				}
				client := reconcileFixture(t, []StorageClassReconcileDesired{desired}, objects...)
				var out bytes.Buffer
				require.ErrorContains(t, RunStorageClassReconcile(ctx, client, *opts, &out), blocked)
				require.Equal(t, "storageclass opennebula-local: blocked ("+blocked+")\n", out.String())
				for _, action := range client.Actions() {
					if action.GetResource() == storageClassGVR {
						require.Equal(t, "get", action.GetVerb())
					}
				}
				if operation.live != nil {
					after, err := client.StorageV1().StorageClasses().Get(ctx, name, metav1.GetOptions{})
					require.NoError(t, err)
					require.Equal(t, operation.live, after)
				}
			})
		}
	}
}

func TestStorageClassReconcileCreatesReusableHelmOwnership(t *testing.T) {
	const name = "opennebula-local"
	ctx := context.Background()
	_, original := renderStorageClassReconcileFixture(t, storageClassReconcileValues(name, false))
	_, expanded := renderStorageClassReconcileFixture(t, storageClassReconcileValues(name, true))
	client := fake.NewSimpleClientset(original)
	flags := flag.NewFlagSet("manual", flag.ContinueOnError)
	_, opts := BindStorageClassReconcileCLI(flags)
	require.NoError(t, flags.Parse([]string{"--storageclass-reconcile-namespace=" + original.Namespace, "--storageclass-reconcile-configmap=" + original.Name}))

	for _, step := range []struct {
		input      *corev1.ConfigMap
		wantResult string
		wantHash   string
		version    string
	}{
		{original, "created", chartStorageClassFixedHash, "1"},
		{expanded, "recreated (chart spec hash changed)", chartStorageClassExpandableHash, "2"},
		{original, "recreated (chart spec hash changed)", chartStorageClassFixedHash, "3"},
	} {
		require.NoError(t, client.Tracker().Update(corev1.SchemeGroupVersion.WithResource("configmaps"), step.input, step.input.Namespace))
		var out bytes.Buffer
		require.NoError(t, RunStorageClassReconcile(ctx, client, *opts, &out))
		require.Equal(t, "storageclass opennebula-local: "+step.wantResult+"\n", out.String())
		class, err := client.StorageV1().StorageClasses().Get(ctx, name, metav1.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, step.wantHash, storageClassLiveSpecHash(class))
		require.Equal(t, "Helm", class.Labels["app.kubernetes.io/managed-by"])
		require.Equal(t, "rel", class.Annotations["meta.helm.sh/release-name"])
		require.Equal(t, storageClassFixtureHelmNamespace, class.Annotations["meta.helm.sh/release-namespace"])
		class.UID, class.ResourceVersion = types.UID("uid-"+step.version), step.version
		require.NoError(t, client.Tracker().Update(storageClassGVR, class, ""))
	}
}

func TestStorageClassReconcileBlocksForeignOrPartialOwnership(t *testing.T) {
	const name = "opennebula-local"
	desired, input := renderStorageClassReconcileFixture(t, storageClassReconcileValues(name, true))
	prior, _ := renderStorageClassReconcileFixture(t, storageClassReconcileValues(name, false))
	for _, tc := range []struct {
		name        string
		annotations map[string]string
		labels      map[string]string
		csiOwned    bool
	}{
		{
			name: "other CSI release",
			annotations: map[string]string{
				"storage-provider.opennebula.sparkaiur.io/chart-managed":     "true",
				"storage-provider.opennebula.sparkaiur.io/release-name":      "other",
				"storage-provider.opennebula.sparkaiur.io/release-namespace": "default",
			},
		},
		{
			name: "other CSI release namespace",
			annotations: map[string]string{
				"storage-provider.opennebula.sparkaiur.io/chart-managed":     "true",
				"storage-provider.opennebula.sparkaiur.io/release-name":      "rel",
				"storage-provider.opennebula.sparkaiur.io/release-namespace": "other",
			},
		},
		{name: "CSI managed marker alone", annotations: map[string]string{"storage-provider.opennebula.sparkaiur.io/chart-managed": "true"}},
		{name: "CSI release name alone", annotations: map[string]string{"storage-provider.opennebula.sparkaiur.io/release-name": "rel"}},
		{name: "CSI release namespace alone", annotations: map[string]string{"storage-provider.opennebula.sparkaiur.io/release-namespace": "default"}},
		{name: "CSI desired hash alone", annotations: map[string]string{"storage-provider.opennebula.sparkaiur.io/spec-hash": chartStorageClassExpandableHash}},
		{name: "empty CSI applied hash", annotations: map[string]string{"storage-provider.opennebula.sparkaiur.io/applied-spec-hash": ""}},
		{
			name:        "other Helm release",
			annotations: map[string]string{"meta.helm.sh/release-name": "other", "meta.helm.sh/release-namespace": storageClassFixtureHelmNamespace},
			labels:      map[string]string{"app.kubernetes.io/managed-by": "Helm"},
		},
		{
			name:        "Helm owner matches CSI namespace only",
			annotations: map[string]string{"meta.helm.sh/release-name": "rel", "meta.helm.sh/release-namespace": "default"},
			labels:      map[string]string{"app.kubernetes.io/managed-by": "Helm"},
		},
		{name: "Helm name alone", annotations: map[string]string{"meta.helm.sh/release-name": "rel"}},
		{name: "Helm namespace alone", annotations: map[string]string{"meta.helm.sh/release-namespace": "default"}},
		{name: "Helm manager alone", labels: map[string]string{"app.kubernetes.io/managed-by": "Helm"}},
		{
			name:        "exact Helm annotations without manager",
			annotations: map[string]string{"meta.helm.sh/release-name": "rel", "meta.helm.sh/release-namespace": storageClassFixtureHelmNamespace},
		},
		{
			name:        "exact Helm annotations with other manager",
			annotations: map[string]string{"meta.helm.sh/release-name": "rel", "meta.helm.sh/release-namespace": storageClassFixtureHelmNamespace},
			labels:      map[string]string{"app.kubernetes.io/managed-by": "kubectl"},
		},
		{
			name:        "CSI-owned outdated class with foreign Helm owner",
			annotations: map[string]string{"meta.helm.sh/release-name": "rel", "meta.helm.sh/release-namespace": "default"},
			labels:      map[string]string{"app.kubernetes.io/managed-by": "Helm"},
			csiOwned:    true,
		},
		{
			name:        "CSI-owned outdated class with partial Helm claim",
			annotations: map[string]string{"meta.helm.sh/release-name": "rel"},
			labels:      map[string]string{"app.kubernetes.io/managed-by": "Helm"},
			csiOwned:    true,
		},
	} {
		for _, policy := range []string{"fail", "skip"} {
			t.Run(tc.name+"/"+policy, func(t *testing.T) {
				live := desired[name].DeepCopy()
				live.Annotations, live.Labels = tc.annotations, tc.labels
				if tc.csiOwned {
					live = prior[name].DeepCopy()
					delete(live.Annotations, "meta.helm.sh/release-name")
					delete(live.Annotations, "meta.helm.sh/release-namespace")
					for key, value := range tc.annotations {
						live.Annotations[key] = value
					}
					live.Labels = tc.labels
					require.Equal(t, chartStorageClassFixedHash, live.Annotations[storageClassAnnotationAppliedSpecHash])
				}
				live.UID, live.ResourceVersion = "uid-live", "7"
				before := live.DeepCopy()
				client := fake.NewSimpleClientset(live, input)
				var out bytes.Buffer
				opts := StorageClassReconcileOptions{Namespace: input.Namespace, ConfigMapName: input.Name, AdoptUnannotated: true, ManualMutationPolicy: policy}
				err := RunStorageClassReconcile(context.Background(), client, opts, &out)
				if policy == "fail" {
					require.ErrorContains(t, err, "foreign or partial ownership")
				} else {
					require.NoError(t, err)
				}
				require.Equal(t, "storageclass opennebula-local: blocked (foreign or partial ownership)\n", out.String())
				for _, action := range client.Actions() {
					if action.GetResource() == storageClassGVR {
						require.Equal(t, "get", action.GetVerb())
					}
				}
				after, err := client.StorageV1().StorageClasses().Get(context.Background(), name, metav1.GetOptions{})
				require.NoError(t, err)
				require.Equal(t, before, after)
			})
		}
	}
}

func TestStorageClassReconcileChecksOwnershipOnUnchangedSpec(t *testing.T) {
	const name = "opennebula-local"
	desired, input := renderStorageClassReconcileFixture(t, storageClassReconcileValues(name, true))
	for _, claim := range []struct {
		name, releaseName, releaseNamespace, outcome string
	}{
		{"current", "rel", storageClassFixtureHelmNamespace, "unchanged"},
		{"foreign", "other", storageClassFixtureHelmNamespace, "blocked (foreign or partial ownership)"},
		{"partial", "rel", "", "blocked (foreign or partial ownership)"},
	} {
		for _, policy := range []string{"fail", "skip"} {
			t.Run(claim.name+"/"+policy, func(t *testing.T) {
				live := desired[name].DeepCopy()
				live.Annotations["meta.helm.sh/release-name"] = claim.releaseName
				if claim.releaseNamespace == "" {
					delete(live.Annotations, "meta.helm.sh/release-namespace")
				} else {
					live.Annotations["meta.helm.sh/release-namespace"] = claim.releaseNamespace
				}
				client := fake.NewSimpleClientset(live, input)
				var out bytes.Buffer
				opts := StorageClassReconcileOptions{Namespace: input.Namespace, ConfigMapName: input.Name, ManualMutationPolicy: policy}
				err := RunStorageClassReconcile(context.Background(), client, opts, &out)
				if claim.name != "current" && policy == "fail" {
					require.ErrorContains(t, err, "foreign or partial ownership")
				} else {
					require.NoError(t, err)
				}
				require.Equal(t, "storageclass opennebula-local: "+claim.outcome+"\n", out.String())
				require.Len(t, client.Actions(), 2)
				require.True(t, client.Actions()[1].Matches("get", "storageclasses"))
			})
		}
	}
}

func storageClassReconcileValues(name string, allowExpansion bool) map[string]any {
	return map[string]any{
		"name":                 name,
		"allowVolumeExpansion": allowExpansion,
		"volumeBindingMode":    "WaitForFirstConsumer",
		"parameters":           map[string]any{"datastoreIDs": "101"},
	}
}

func renderStorageClassReconcileTemplates(t *testing.T, classes ...any) (map[string]string, string) {
	t.Helper()
	chart, err := loader.Load("../../../helm/opennebula-csi")
	require.NoError(t, err)
	values, err := chartutil.ToRenderValues(chart, map[string]any{
		"credentials":           map[string]any{"existingSecret": map[string]any{"name": "fixture"}},
		"namespaceOverride":     "default",
		"storageClassReconcile": map[string]any{"enabled": true},
		"storageClasses":        classes,
	}, chartutil.ReleaseOptions{Name: "rel", Namespace: storageClassFixtureHelmNamespace, Revision: 2, IsUpgrade: true}, chartutil.DefaultCapabilities)
	require.NoError(t, err)
	rendered, err := engine.Render(chart, values)
	require.NoError(t, err)
	return rendered, chart.Metadata.Name + "/templates/"
}

func renderStorageClassReconcileFixture(t *testing.T, classes ...any) (map[string]*storagev1.StorageClass, *corev1.ConfigMap) {
	t.Helper()
	rendered, prefix := renderStorageClassReconcileTemplates(t, classes...)
	objects := make(map[string]*storagev1.StorageClass, len(classes))
	for _, doc := range releaseutil.SplitManifests(rendered[prefix+"csi-storageclass.yaml"]) {
		var class storagev1.StorageClass
		require.NoError(t, yaml.UnmarshalStrict([]byte(doc), &class))
		require.Equal(t, "StorageClass", class.Kind)
		require.NotContains(t, class.Annotations, "helm.sh/hook", class.Name)
		require.NotEmpty(t, class.Annotations[storageClassAnnotationAppliedSpecHash], class.Name)
		require.NotContains(t, objects, class.Name)
		require.Equal(t, "Helm", class.Labels["app.kubernetes.io/managed-by"], class.Name)
		class.Annotations["meta.helm.sh/release-name"] = "rel"
		class.Annotations["meta.helm.sh/release-namespace"] = storageClassFixtureHelmNamespace
		objects[class.Name] = &class
	}
	require.Len(t, objects, len(classes))
	var input corev1.ConfigMap
	require.NoError(t, yaml.UnmarshalStrict([]byte(rendered[prefix+"storageclass-reconcile-configmap.yaml"]), &input))
	require.Equal(t, "ConfigMap", input.Kind)
	require.NotEmpty(t, input.Data[storageClassReconcileDataKey])
	return objects, &input
}

func testDesiredStorageClass(name string, allowExpansion bool) StorageClassReconcileDesired {
	specHash := chartStorageClassFixedHash
	if allowExpansion {
		specHash = chartStorageClassExpandableHash
	}
	return StorageClassReconcileDesired{
		Name:              name,
		ReleaseName:       "rel",
		ReleaseNamespace:  "default",
		SpecHash:          specHash,
		Provisioner:       DefaultDriverName,
		ReclaimPolicy:     string(corev1.PersistentVolumeReclaimDelete),
		AllowExpansion:    allowExpansion,
		VolumeBindingMode: string(storagev1.VolumeBindingWaitForFirstConsumer),
		Parameters:        map[string]string{"datastoreIDs": "101"},
	}
}

func storageClassReconcilePayload(t *testing.T, desired []StorageClassReconcileDesired) string {
	t.Helper()
	payload, err := json.Marshal(desired)
	require.NoError(t, err)
	return string(payload)
}

var storageClassGVR = storagev1.SchemeGroupVersion.WithResource("storageclasses")

// enforceStorageClassDeletePreconditions makes the fake clientset honor
// metav1.Preconditions the way the API server does (409 Conflict on UID or
// resourceVersion mismatch, 404 when absent); the stock object tracker ignores
// them. beforeDelete runs first so a test can inject a concurrent change that
// lands between the reconciler's Get and its Delete. Every DeleteOptions the
// reconciler sends is recorded.
func enforceStorageClassDeletePreconditions(t *testing.T, client *fake.Clientset, beforeDelete func()) *[]metav1.DeleteOptions {
	t.Helper()
	var seen []metav1.DeleteOptions
	client.PrependReactor("delete", "storageclasses", func(action k8stesting.Action) (bool, runtime.Object, error) {
		del := action.(k8stesting.DeleteActionImpl)
		seen = append(seen, del.DeleteOptions)
		if beforeDelete != nil {
			beforeDelete()
		}
		current, err := client.Tracker().Get(storageClassGVR, "", del.Name)
		if err != nil {
			return true, nil, err
		}
		meta := current.(*storagev1.StorageClass)
		if pre := del.DeleteOptions.Preconditions; pre != nil {
			if pre.UID != nil && *pre.UID != meta.UID {
				return true, nil, apierrors.NewConflict(storageClassGVR.GroupResource(), del.Name, fmt.Errorf("Precondition failed: UID in precondition: %v, UID in object meta: %v", *pre.UID, meta.UID))
			}
			if pre.ResourceVersion != nil && *pre.ResourceVersion != meta.ResourceVersion {
				return true, nil, apierrors.NewConflict(storageClassGVR.GroupResource(), del.Name, fmt.Errorf("Precondition failed: ResourceVersion in precondition: %v, ResourceVersion in object meta: %v", *pre.ResourceVersion, meta.ResourceVersion))
			}
		}
		return false, nil, nil
	})
	return &seen
}

func storageClassCreates(client *fake.Clientset) []string {
	var names []string
	for _, action := range client.Actions() {
		if action.GetVerb() == "create" && action.GetResource() == storageClassGVR {
			names = append(names, action.(k8stesting.CreateAction).GetObject().(*storagev1.StorageClass).Name)
		}
	}
	return names
}

func reconcileFixture(t *testing.T, desired []StorageClassReconcileDesired, objects ...runtime.Object) *fake.Clientset {
	t.Helper()
	objects = append(objects, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "sc-reconcile", Namespace: "default"},
		Data:       map[string]string{storageClassReconcileDataKey: storageClassReconcilePayload(t, desired)},
	})
	return fake.NewSimpleClientset(objects...)
}

func ownedOutdatedStorageClass(t *testing.T, name string) *storagev1.StorageClass {
	t.Helper()
	old := testDesiredStorageClass(name, false)
	live, reason := desiredStorageClassObject(old, old.SpecHash)
	require.Empty(t, reason)
	live.UID, live.ResourceVersion = "uid-verified", "7"
	return live
}

func TestStorageClassReconcileDeletePreconditionsStopRecreationOnRace(t *testing.T) {
	for _, tc := range []struct {
		name   string
		race   func(t *testing.T, client *fake.Clientset)
		reason string
	}{
		{
			name: "resourceVersion changed by concurrent update",
			race: func(t *testing.T, client *fake.Clientset) {
				obj, err := client.Tracker().Get(storageClassGVR, "", "opennebula-local")
				require.NoError(t, err)
				mutated := obj.(*storagev1.StorageClass).DeepCopy()
				mutated.ResourceVersion = "8"
				mutated.Annotations["operator.example/touched"] = "true"
				require.NoError(t, client.Tracker().Update(storageClassGVR, mutated, ""))
			},
			reason: "changed after ownership verification",
		},
		{
			name: "uid changed by concurrent delete and recreate",
			race: func(t *testing.T, client *fake.Clientset) {
				require.NoError(t, client.Tracker().Delete(storageClassGVR, "", "opennebula-local"))
				replacement := ownedOutdatedStorageClass(t, "opennebula-local")
				replacement.UID, replacement.ResourceVersion = "uid-replacement", "9"
				replacement.Annotations = map[string]string{"operator.example/owner": "someone-else"}
				require.NoError(t, client.Tracker().Add(replacement))
			},
			reason: "changed after ownership verification",
		},
		{
			name: "deleted concurrently",
			race: func(t *testing.T, client *fake.Clientset) {
				require.NoError(t, client.Tracker().Delete(storageClassGVR, "", "opennebula-local"))
			},
			reason: "disappeared after ownership verification",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := reconcileFixture(t, []StorageClassReconcileDesired{testDesiredStorageClass("opennebula-local", true)}, ownedOutdatedStorageClass(t, "opennebula-local"))
			seen := enforceStorageClassDeletePreconditions(t, client, func() { tc.race(t, client) })
			var out bytes.Buffer
			err := RunStorageClassReconcile(context.Background(), client, StorageClassReconcileOptions{Namespace: "default", ConfigMapName: "sc-reconcile"}, &out)
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.reason)
			require.Contains(t, out.String(), "storageclass opennebula-local: blocked")

			require.Len(t, *seen, 1)
			wantUID, wantRV := types.UID("uid-verified"), "7"
			require.Equal(t, &metav1.Preconditions{UID: &wantUID, ResourceVersion: &wantRV}, (*seen)[0].Preconditions)
			require.Empty(t, storageClassCreates(client), "reconcile must not recreate after an unconfirmed delete")

			after, getErr := client.Tracker().Get(storageClassGVR, "", "opennebula-local")
			if tc.name == "deleted concurrently" {
				require.True(t, apierrors.IsNotFound(getErr))
				return
			}
			require.NoError(t, getErr)
			require.NotEqual(t, "uid-verified/7", string(after.(*storagev1.StorageClass).UID)+"/"+after.(*storagev1.StorageClass).ResourceVersion)
		})
	}
}

func TestStorageClassReconcileOwnedRecreationSendsVerifiedPreconditions(t *testing.T) {
	const name = "opennebula-local"
	prior, _ := renderStorageClassReconcileFixture(t, storageClassReconcileValues(name, false))
	target, input := renderStorageClassReconcileFixture(t, storageClassReconcileValues(name, true))
	live := prior[name].DeepCopy()
	live.UID, live.ResourceVersion = "uid-verified", "7"
	require.Equal(t, "default", live.Annotations[storageClassAnnotationReleaseNamespace])
	client := fake.NewSimpleClientset(live, input)
	seen := enforceStorageClassDeletePreconditions(t, client, nil)

	var out bytes.Buffer
	opts := StorageClassReconcileOptions{Namespace: input.Namespace, ConfigMapName: input.Name}
	require.NoError(t, RunStorageClassReconcile(context.Background(), client, opts, &out))
	require.Equal(t, "storageclass opennebula-local: recreated (chart spec hash changed)\n", out.String())
	require.Len(t, *seen, 1)
	wantUID, wantRV := types.UID("uid-verified"), "7"
	require.Equal(t, &metav1.Preconditions{UID: &wantUID, ResourceVersion: &wantRV}, (*seen)[0].Preconditions)
	require.Equal(t, []string{"opennebula-local"}, storageClassCreates(client))
	actions := client.Actions()
	require.Len(t, actions, 5)
	require.True(t, actions[2].Matches("delete", "storageclasses"))
	require.True(t, actions[3].Matches("get", "storageclasses"))
	require.True(t, actions[4].Matches("create", "storageclasses"))
	updated, err := client.StorageV1().StorageClasses().Get(context.Background(), name, metav1.GetOptions{})
	require.NoError(t, err)
	require.True(t, *updated.AllowVolumeExpansion)
	require.Equal(t, "rel", updated.Annotations["meta.helm.sh/release-name"])
	require.Equal(t, storageClassFixtureHelmNamespace, updated.Annotations["meta.helm.sh/release-namespace"])
	require.Equal(t, "default", updated.Annotations[storageClassAnnotationReleaseNamespace])
	wantHash := target[name].Annotations[storageClassAnnotationAppliedSpecHash]
	require.Equal(t, chartStorageClassExpandableHash, wantHash)
	require.Equal(t, wantHash, updated.Annotations[storageClassAnnotationAppliedSpecHash])
	require.Equal(t, wantHash, storageClassLiveSpecHash(updated))
}

func TestStorageClassReconcileStopsOnUnconfirmedDelete(t *testing.T) {
	live := ownedOutdatedStorageClass(t, "opennebula-local")
	client := reconcileFixture(t, []StorageClassReconcileDesired{testDesiredStorageClass(live.Name, true)}, live)
	deleteErr := apierrors.NewInternalError(fmt.Errorf("storage backend unavailable"))
	deleteCalls := 0
	client.PrependReactor("delete", "storageclasses", func(k8stesting.Action) (bool, runtime.Object, error) {
		deleteCalls++
		return true, nil, deleteErr
	})

	var out bytes.Buffer
	err := RunStorageClassReconcile(context.Background(), client, StorageClassReconcileOptions{Namespace: "default", ConfigMapName: "sc-reconcile"}, &out)
	require.ErrorContains(t, err, "delete was not confirmed")
	require.ErrorIs(t, err, deleteErr)
	require.Equal(t, "storageclass opennebula-local: blocked (delete failed)\n", out.String())
	require.Equal(t, 1, deleteCalls)
	require.Empty(t, storageClassCreates(client))
}

func TestStorageClassReconcileRequiresConfirmedRemovalAfterDelete(t *testing.T) {
	flags := flag.NewFlagSet("manual", flag.ContinueOnError)
	_, manual := BindStorageClassReconcileCLI(flags)
	require.NoError(t, flags.Parse([]string{"--storageclass-reconcile-namespace=default", "--storageclass-reconcile-configmap=sc-reconcile"}))
	require.False(t, manual.DeferMissingToHelm)
	hook := *manual
	hook.DeferMissingToHelm = true

	name := "opennebula-local"
	desired := testDesiredStorageClass(name, true)
	readErr := apierrors.NewInternalError(fmt.Errorf("storage backend unavailable during readback"))
	for _, entry := range []struct {
		name string
		opts StorageClassReconcileOptions
	}{{"manual CLI", *manual}, {"pre-upgrade hook", hook}} {
		for _, tc := range []struct {
			reason     string
			diagnostic string
			readErr    error
			after      func(*testing.T, *fake.Clientset, *storagev1.StorageClass)
		}{
			{
				reason:     "deletion pending",
				diagnostic: "still exists after delete (UID uid-verified)",
				after: func(t *testing.T, client *fake.Clientset, live *storagev1.StorageClass) {
					current := live.DeepCopy()
					now := metav1.Now()
					current.DeletionTimestamp = &now
					current.Finalizers = []string{metav1.FinalizerDeleteDependents}
					current.ResourceVersion = "8"
					require.NoError(t, client.Tracker().Update(storageClassGVR, current, ""))
				},
			},
			{
				reason:     "replaced after delete",
				diagnostic: "was replaced after delete (previous UID uid-verified, current UID uid-replacement)",
				after: func(t *testing.T, client *fake.Clientset, live *storagev1.StorageClass) {
					require.NoError(t, client.Tracker().Delete(storageClassGVR, "", live.Name))
					replacement := live.DeepCopy()
					replacement.UID, replacement.ResourceVersion = "uid-replacement", "9"
					require.NoError(t, client.Tracker().Add(replacement))
				},
			},
			{
				reason:     "deletion unverified",
				diagnostic: "removal could not be verified after delete",
				readErr:    readErr,
				after: func(t *testing.T, client *fake.Clientset, live *storagev1.StorageClass) {
					require.NoError(t, client.Tracker().Delete(storageClassGVR, "", live.Name))
				},
			},
		} {
			t.Run(entry.name+"/"+tc.reason, func(t *testing.T) {
				live := ownedOutdatedStorageClass(t, name)
				client := reconcileFixture(t, []StorageClassReconcileDesired{desired}, live)
				deleted := false
				client.PrependReactor("delete", "storageclasses", func(k8stesting.Action) (bool, runtime.Object, error) {
					tc.after(t, client, live)
					deleted = true
					return true, nil, nil
				})
				if tc.readErr != nil {
					client.PrependReactor("get", "storageclasses", func(k8stesting.Action) (bool, runtime.Object, error) {
						if !deleted {
							return false, nil, nil
						}
						return true, nil, tc.readErr
					})
				}

				var out bytes.Buffer
				err := RunStorageClassReconcile(context.Background(), client, entry.opts, &out)
				require.ErrorContains(t, err, tc.diagnostic)
				if tc.readErr != nil {
					require.ErrorIs(t, err, tc.readErr)
				}
				require.Equal(t, "storageclass opennebula-local: blocked ("+tc.reason+")\n", out.String())
				require.Empty(t, storageClassCreates(client))
				actions := client.Actions()
				require.Len(t, actions, 4)
				require.True(t, actions[2].Matches("delete", "storageclasses"))
				require.True(t, actions[3].Matches("get", "storageclasses"))
			})
		}
	}
}

func TestStorageClassReconcileTerminatingClasses(t *testing.T) {
	desired := testDesiredStorageClass("opennebula-local", true)
	unchanged, reason := desiredStorageClassObject(desired, desired.SpecHash)
	require.Empty(t, reason)
	adoptable := unchanged.DeepCopy()
	adoptable.Annotations = nil
	adoptable.UID, adoptable.ResourceVersion = "uid-adoptable", "8"
	unowned := ownedOutdatedStorageClass(t, desired.Name)
	unowned.Annotations = nil
	manuallyModified := ownedOutdatedStorageClass(t, desired.Name)
	manuallyModified.Parameters["datastoreIDs"] = "999"

	for _, entry := range []struct {
		name        string
		flags       []string
		deferToHelm bool
		policy      string
	}{
		{
			name:   "manual CLI defaults",
			policy: "fail",
		},
		{
			name:        "pre-upgrade hook with skip policy",
			flags:       []string{"--storageclass-reconcile-create-missing=false", "--storageclass-reconcile-manual-policy=skip"},
			deferToHelm: true,
			policy:      "skip",
		},
	} {
		t.Run(entry.name, func(t *testing.T) {
			flags := flag.NewFlagSet(entry.name, flag.ContinueOnError)
			_, opts := BindStorageClassReconcileCLI(flags)
			args := []string{"--storageclass-reconcile-namespace=default", "--storageclass-reconcile-configmap=sc-reconcile"}
			require.NoError(t, flags.Parse(append(args, entry.flags...)))
			require.Equal(t, entry.deferToHelm, opts.DeferMissingToHelm)
			require.Equal(t, entry.policy, opts.ManualMutationPolicy)
			require.True(t, opts.AdoptUnannotated)

			for _, tc := range []struct {
				name      string
				live      *storagev1.StorageClass
				result    string
				errorText string
				skippable bool
			}{
				{
					name:      "owned outdated",
					live:      ownedOutdatedStorageClass(t, desired.Name),
					result:    "blocked (already terminating)",
					errorText: "is already terminating. Reconcile will not adopt, delete or recreate it",
				},
				{
					name:      "unannotated exact match",
					live:      adoptable,
					result:    "blocked (already terminating)",
					errorText: "is already terminating. Reconcile will not adopt, delete or recreate it",
				},
				{
					name:      "unowned different spec",
					live:      unowned,
					result:    "blocked (not chart-owned)",
					errorText: "is not chart-owned",
					skippable: true,
				},
				{
					name:      "owned manually modified",
					live:      manuallyModified,
					result:    "blocked (manual mutation detected)",
					errorText: "was manually modified",
					skippable: true,
				},
				{name: "owned unchanged", live: unchanged, result: "unchanged"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					live := tc.live.DeepCopy()
					now := metav1.Now()
					live.DeletionTimestamp = &now
					live.Finalizers = []string{metav1.FinalizerDeleteDependents}
					client := reconcileFixture(t, []StorageClassReconcileDesired{desired}, live)

					var out bytes.Buffer
					err := RunStorageClassReconcile(context.Background(), client, *opts, &out)
					if tc.errorText == "" || (tc.skippable && entry.policy == "skip") {
						require.NoError(t, err)
					} else {
						require.ErrorContains(t, err, "storageclass opennebula-local "+tc.errorText)
					}
					require.Equal(t, "storageclass opennebula-local: "+tc.result+"\n", out.String())
					var actions []string
					for _, action := range client.Actions() {
						if action.GetResource() == storageClassGVR {
							actions = append(actions, action.GetVerb())
						}
					}
					require.Equal(t, []string{"get"}, actions)
				})
			}
		})
	}
}

func TestStorageClassReconcileRefusesDeleteWithoutLiveIdentity(t *testing.T) {
	live := ownedOutdatedStorageClass(t, "opennebula-local")
	live.UID, live.ResourceVersion = "", ""
	client := reconcileFixture(t, []StorageClassReconcileDesired{testDesiredStorageClass("opennebula-local", true)}, live)
	err := RunStorageClassReconcile(context.Background(), client, StorageClassReconcileOptions{Namespace: "default", ConfigMapName: "sc-reconcile"}, nil)
	require.ErrorContains(t, err, "refusing unconditional delete")
	for _, action := range client.Actions() {
		require.NotContains(t, []string{"delete", "create"}, action.GetVerb())
	}
}

func TestStorageClassReconcileCreateMissingFlag(t *testing.T) {
	const flagName = "storageclass-reconcile-create-missing"
	for _, tc := range []struct {
		name        string
		args        []string
		deferToHelm bool
	}{
		{name: "omitted"},
		{name: "explicit false", args: []string{"--" + flagName + "=false"}, deferToHelm: true},
		{name: "explicit true overrides false", args: []string{"--" + flagName + "=false", "--" + flagName + "=true"}},
		{name: "bare flag overrides false", args: []string{"--" + flagName + "=false", "--" + flagName}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags := flag.NewFlagSet(tc.name, flag.ContinueOnError)
			_, opts := BindStorageClassReconcileCLI(flags)
			require.Equal(t, "true", flags.Lookup(flagName).DefValue)
			require.NoError(t, flags.Parse(tc.args))
			require.Equal(t, tc.deferToHelm, opts.DeferMissingToHelm)
		})
	}
}

func TestStorageClassReconcileMissingClassCreationDependsOnEntryPoint(t *testing.T) {
	const localName, addedName, unchangedName = "opennebula-local", "opennebula-added", "opennebula-unchanged"
	prior, _ := renderStorageClassReconcileFixture(t,
		storageClassReconcileValues(localName, false), storageClassReconcileValues(unchangedName, false))
	_, input := renderStorageClassReconcileFixture(t,
		storageClassReconcileValues(localName, true), storageClassReconcileValues(addedName, true), storageClassReconcileValues(unchangedName, false))
	localLive := prior[localName].DeepCopy()
	localLive.UID, localLive.ResourceVersion = "uid-verified", "7"
	unchangedLive := prior[unchangedName].DeepCopy()
	unchangedLive.UID, unchangedLive.ResourceVersion = "uid-unchanged", "3"

	t.Run("direct Go defaults create missing classes", func(t *testing.T) {
		client := reconcileFixture(t, []StorageClassReconcileDesired{testDesiredStorageClass(addedName, true)})
		var out bytes.Buffer
		opts := StorageClassReconcileOptions{Namespace: "default", ConfigMapName: "sc-reconcile"}
		require.NoError(t, RunStorageClassReconcile(context.Background(), client, opts, &out))
		require.Equal(t, "storageclass opennebula-added: created\n", out.String())
		require.Equal(t, []string{"opennebula-added"}, storageClassCreates(client))
		_, err := client.StorageV1().StorageClasses().Get(context.Background(), "opennebula-added", metav1.GetOptions{})
		require.NoError(t, err)
	})

	t.Run("manual CLI default creates missing classes", func(t *testing.T) {
		flags := flag.NewFlagSet("manual", flag.ContinueOnError)
		_, opts := BindStorageClassReconcileCLI(flags)
		require.NoError(t, flags.Parse([]string{"--storageclass-reconcile-namespace=" + input.Namespace, "--storageclass-reconcile-configmap=" + input.Name}))
		require.False(t, opts.DeferMissingToHelm)

		client := fake.NewSimpleClientset(localLive.DeepCopy(), unchangedLive.DeepCopy(), input)
		var out bytes.Buffer
		require.NoError(t, RunStorageClassReconcile(context.Background(), client, *opts, &out))
		require.Equal(t, "storageclass opennebula-local: recreated (chart spec hash changed)\nstorageclass opennebula-added: created\nstorageclass opennebula-unchanged: unchanged\n", out.String())
		require.ElementsMatch(t, []string{"opennebula-local", "opennebula-added"}, storageClassCreates(client))
	})

	t.Run("pre-upgrade hook leaves missing classes to Helm", func(t *testing.T) {
		client := fake.NewSimpleClientset(localLive.DeepCopy(), unchangedLive.DeepCopy(), input)
		var out bytes.Buffer
		opts := StorageClassReconcileOptions{Namespace: input.Namespace, ConfigMapName: input.Name, DeferMissingToHelm: true}
		require.NoError(t, RunStorageClassReconcile(context.Background(), client, opts, &out))
		require.Equal(t, "storageclass opennebula-local: recreated (chart spec hash changed)\nstorageclass opennebula-added: deferred (missing; Helm creates it after the hook)\nstorageclass opennebula-unchanged: unchanged\n", out.String())
		require.Equal(t, []string{"opennebula-local"}, storageClassCreates(client))
		_, err := client.StorageV1().StorageClasses().Get(context.Background(), "opennebula-added", metav1.GetOptions{})
		require.True(t, apierrors.IsNotFound(err))
		kept, err := client.StorageV1().StorageClasses().Get(context.Background(), "opennebula-unchanged", metav1.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, unchangedLive, kept)
	})
}

// A Helm-installed class carries Helm's ownership claim. Replacing it is only
// allowed when the replacement keeps that exact claim; a manual payload that
// would recreate it without the claim must stop before the delete.
func TestStorageClassReconcileRecreateKeepsVerifiedHelmOwner(t *testing.T) {
	const name = "opennebula-local"
	ctx := context.Background()
	helmOwned := func() *storagev1.StorageClass {
		prior, _ := renderStorageClassReconcileFixture(t, storageClassReconcileValues(name, false))
		live := prior[name].DeepCopy()
		live.UID, live.ResourceVersion = "uid-helm", "21"
		live.Labels["app.kubernetes.io/managed-by"] = "Helm"
		live.Annotations["meta.helm.sh/release-name"] = "rel"
		live.Annotations["meta.helm.sh/release-namespace"] = storageClassFixtureHelmNamespace
		return live
	}

	t.Run("manual payload without the claim is blocked before delete", func(t *testing.T) {
		live := helmOwned()
		_, input := renderStorageClassReconcileFixture(t, storageClassReconcileValues(name, true))
		desired, err := decodeStorageClassReconcileDesired(input.Data[storageClassReconcileDataKey])
		require.NoError(t, err)
		require.Len(t, desired, 1)
		require.Equal(t, storageClassFixtureHelmNamespace, desired[0].HelmReleaseNamespace)
		delete(desired[0].Labels, "app.kubernetes.io/managed-by")
		delete(desired[0].Annotations, "meta.helm.sh/release-name")
		delete(desired[0].Annotations, "meta.helm.sh/release-namespace")
		payload, err := json.Marshal(desired)
		require.NoError(t, err)
		input.Data[storageClassReconcileDataKey] = string(payload)
		client := fake.NewSimpleClientset(input, live.DeepCopy())

		var out bytes.Buffer
		err = RunStorageClassReconcile(ctx, client, StorageClassReconcileOptions{Namespace: input.Namespace, ConfigMapName: input.Name}, &out)
		require.ErrorContains(t, err, storageClassDropsHelmOwnershipReason)
		require.Equal(t, "storageclass opennebula-local: blocked ("+storageClassDropsHelmOwnershipReason+")\n", out.String())
		for _, action := range client.Actions() {
			if action.GetResource() == storageClassGVR {
				require.Contains(t, []string{"get"}, action.GetVerb())
			}
		}
		kept, err := client.StorageV1().StorageClasses().Get(ctx, name, metav1.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, live, kept)
	})

	t.Run("chart hook payload recreates with the identical claim", func(t *testing.T) {
		live := helmOwned()
		rendered, prefix := renderStorageClassReconcileTemplates(t, storageClassReconcileValues(name, true))
		var input corev1.ConfigMap
		require.NoError(t, yaml.UnmarshalStrict([]byte(rendered[prefix+"storageclass-reconcile-configmap.yaml"]), &input))
		var job batchv1.Job
		require.NoError(t, yaml.UnmarshalStrict([]byte(rendered[prefix+"storageclass-reconcile-job.yaml"]), &job))
		_, opts, err := parseStorageClassJobArgs(job.Spec.Template.Spec.Containers[0].Args)
		require.NoError(t, err)
		client := fake.NewSimpleClientset(&input, live)

		require.NoError(t, RunStorageClassReconcile(ctx, client, opts, nil))
		require.Equal(t, []string{name}, storageClassCreates(client))
		recreated, err := client.StorageV1().StorageClasses().Get(ctx, name, metav1.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, "Helm", recreated.Labels["app.kubernetes.io/managed-by"])
		require.Equal(t, "rel", recreated.Annotations["meta.helm.sh/release-name"])
		require.Equal(t, storageClassFixtureHelmNamespace, recreated.Annotations["meta.helm.sh/release-namespace"])
	})
}
