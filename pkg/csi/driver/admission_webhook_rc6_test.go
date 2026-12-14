package driver

import (
	"context"
	"errors"
	"testing"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
)

func TestAdmissionWebhookPartialClaimRead(t *testing.T) {
	for _, tc := range []struct {
		name, policy, resource string
		read                   int
		hard, deny             bool
	}{
		{"claim", "Fail", "persistentvolumeclaims", 1, false, true},
		{"volume", "Fail", "persistentvolumes", 1, false, true},
		{"recheck", "Fail", "persistentvolumeclaims", 2, false, true},
		{"required on failed volume", "Ignore", "persistentvolumeclaims", 2, true, true},
		{"required on readable sibling", "Ignore", "persistentvolumes", 1, true, true},
		{"soft", "Ignore", "persistentvolumeclaims", 2, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			modes := []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
			a, first := newBoundWebhookPVAndPVC("a", modes, nil)
			b, second := newBoundWebhookPVAndPVC("b", modes, nil)
			if tc.hard {
				if tc.read == 2 {
					b.Annotations[annotationRequiredNode] = "node-a"
				} else {
					a.Annotations[annotationRequiredNode] = "node-a"
				}
			}
			d := newWebhookTestDriver(a, first, b, second, newReadyNode("node-a", true))
			d.PluginConfig.OverrideVal(config.LastNodePreferenceWebhookFailurePolicyVar, tc.policy)
			failure := errors.New("transport unavailable")
			count := 0
			d.kubeRuntime.client.(*fake.Clientset).PrependReactor("get", tc.resource, func(action k8stesting.Action) (bool, runtime.Object, error) {
				name := action.(k8stesting.GetAction).GetName()
				if name == second.Name || name == b.Name {
					count++
					if count == tc.read {
						return true, nil, failure
					}
				}
				return false, nil, nil
			})
			pod := &corev1.Pod{}
			pod.Namespace = first.Namespace
			for _, claim := range []string{second.Name, first.Name} {
				pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{Name: claim, VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim}}})
			}
			patch, warnings, err := NewLastNodePreferenceWebhook(d).buildPatch(context.Background(), pod)
			require.Equal(t, tc.read, count)
			if tc.deny {
				require.ErrorIs(t, err, failure)
				require.Empty(t, patch)
			} else {
				require.NoError(t, err)
				require.NotEmpty(t, warnings)
			}
		})
	}
}

func TestAdmissionWebhookForeignReadIsolation(t *testing.T) {
	for _, tc := range []struct {
		name, resource               string
		managed, hard, expired, deny bool
	}{
		{"first PVC 503", "persistentvolumeclaims", false, false, false, false},
		{"foreign PV 503", "persistentvolumes", false, true, false, false},
		{"managed PVC 503", "persistentvolumeclaims", true, false, false, true},
		{"hard sibling", "persistentvolumes", true, true, false, true},
		{"expired hard sibling", "persistentvolumes", true, true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			modes := []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
			a, first := newBoundWebhookPVAndPVC("a", modes, nil)
			b, second := newBoundWebhookPVAndPVC("b", modes, nil)
			_, pending := newBoundWebhookPVAndPVC("pending", modes, nil)
			pending.Status.Phase = corev1.ClaimPending
			if !tc.managed {
				a.Spec.CSI.Driver = "foreign"
			}
			b.Spec.CSI.Driver = "foreign"
			policy := "Fail"
			if tc.hard {
				policy = "Ignore"
				b.Spec.CSI.Driver = DefaultDriverName
				b.Annotations[annotationRequiredNode] = "node"
				if tc.expired {
					b.Annotations[annotationRequiredNodeUntil] = "2000-01-01T00:00:00Z"
				}
			}
			d := newWebhookTestDriver(a, first, b, second, pending)
			d.PluginConfig.OverrideVal(config.LastNodePreferenceWebhookFailurePolicyVar, policy)
			failed := false
			d.kubeRuntime.client.(*fake.Clientset).PrependReactor("get", tc.resource, func(action k8stesting.Action) (bool, runtime.Object, error) {
				name := action.(k8stesting.GetAction).GetName()
				if !failed && (name == first.Name || name == a.Name) {
					failed = true
					return true, nil, apierrors.NewServiceUnavailable("transient")
				}
				return false, nil, nil
			})
			pod := &corev1.Pod{}
			pod.Namespace = first.Namespace
			for _, claim := range []string{first.Name, pending.Name, second.Name} {
				pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim}}})
			}
			_, _, err := NewLastNodePreferenceWebhook(d).boundPodVolumes(t.Context(), pod)
			require.True(t, failed)
			require.Equal(t, tc.deny, err != nil)
		})
	}
}

type admissionListCounter struct {
	ctrlclient.Client
	count int
}

func (c *admissionListCounter) List(ctx context.Context, obj ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
	c.count++
	return c.Client.List(ctx, obj, opts...)
}
func TestAdmissionWebhookSingleSnapshotPerRequest(t *testing.T) {
	a, first := newBoundWebhookPVAndPVC("a", nil, map[string]string{annotationDatastoreID: "111"})
	b, second := newBoundWebhookPVAndPVC("b", nil, map[string]string{annotationDatastoreID: "112"})
	d := newWebhookTestDriver(a, first, b, second)
	reader := &admissionListCounter{Client: newInventoryFakeClient(t, topologyRecord("ds-a", 111, 111, 104, 105), topologyRecord("ds-b", 112, 112, 105, 106))}
	d.kubeRuntime.inventoryClient = reader
	w := NewLastNodePreferenceWebhook(d)
	for i := 1; i <= 2; i++ {
		values, _, err := w.resolveCompatibleSystemDatastores(t.Context(), &corev1.Pod{}, []podVolumeBinding{{pv: a, pvc: first}, {pv: b, pvc: second}})
		require.NoError(t, err)
		require.Equal(t, []string{"105"}, values)
		require.Equal(t, i, reader.count)
	}
}
