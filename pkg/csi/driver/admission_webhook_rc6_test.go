package driver

import (
	"context"
	"errors"
	"testing"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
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
