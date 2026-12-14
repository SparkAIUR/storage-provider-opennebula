package driver

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"
)

const hotplugDiagnosticsConfigMapName = "opennebula-csi-hotplug-diagnostics"

type hotplugDiagnoseProvider interface {
	DiagnoseNodeHotplug(ctx context.Context, node string, previous *opennebula.HotplugObservation, cfg opennebula.HotplugDiagnosisConfig) (opennebula.HotplugDiagnosis, opennebula.HotplugObservation, error)
}

func (s *ControllerServer) diagnoseAndPersistHotplug(ctx context.Context, node string) (opennebula.HotplugDiagnosis, bool) {
	if s == nil || s.driver == nil || !hotplugDiagnosticsEnabled(s.driver.PluginConfig) {
		return opennebula.HotplugDiagnosis{}, false
	}
	provider, ok := s.volumeProvider.(hotplugDiagnoseProvider)
	if !ok {
		return opennebula.HotplugDiagnosis{}, false
	}
	previous := s.loadHotplugObservation(ctx, node)
	diagnosis, observation, err := provider.DiagnoseNodeHotplug(ctx, node, previous, loadHotplugDiagnosisConfig(s.driver.PluginConfig))
	if err != nil {
		klog.V(2).InfoS("Failed to diagnose OpenNebula hotplug state", "node", node, "err", err)
		return opennebula.HotplugDiagnosis{}, false
	}
	if observation.Node == node {
		s.persistHotplugObservation(ctx, observation, previous)
	}
	if s.driver.metrics != nil {
		s.driver.metrics.RecordHotplugDiagnosis(diagnosis.Classification, diagnosis.Reason)
		s.driver.metrics.SetHotplugStateAge(diagnosis.Node, diagnosis.LCMState, diagnosis.Classification, diagnosis.AgeSeconds)
	}
	return diagnosis, true
}

func (s *ControllerServer) loadHotplugObservation(ctx context.Context, node string) *opennebula.HotplugObservation {
	if s == nil || s.driver == nil || s.driver.kubeRuntime == nil || !s.driver.kubeRuntime.enabled || strings.TrimSpace(node) == "" {
		return nil
	}
	cm, err := s.driver.kubeRuntime.GetConfigMap(ctx, namespaceFromServiceAccount(), hotplugDiagnosticsConfigMapName)
	if err != nil {
		if !apierrors.IsNotFound(err) {
			klog.V(4).InfoS("Failed to load hotplug diagnosis observation", "node", node, "err", err)
		}
		return nil
	}
	raw := strings.TrimSpace(cm.Data[node])
	if raw == "" {
		return nil
	}
	var observation opennebula.HotplugObservation
	if err := json.Unmarshal([]byte(raw), &observation); err != nil {
		klog.V(4).InfoS("Failed to unmarshal hotplug diagnosis observation", "node", node, "err", err)
		return nil
	}
	return &observation
}

func (s *ControllerServer) persistHotplugObservation(ctx context.Context, observation opennebula.HotplugObservation, previous *opennebula.HotplugObservation) {
	if s == nil || s.driver == nil || s.driver.kubeRuntime == nil || !s.driver.kubeRuntime.enabled || strings.TrimSpace(observation.Node) == "" {
		return
	}
	payload, err := json.Marshal(observation)
	if err != nil {
		klog.V(4).InfoS("Failed to marshal hotplug diagnosis observation", "node", observation.Node, "err", err)
		return
	}
	runtime := s.driver.kubeRuntime
	ns := namespaceFromServiceAccount()
	maps := runtime.client.CoreV1().ConfigMaps(ns)
	seen := previous != nil
	err = retry.OnError(retry.DefaultRetry, func(err error) bool { return apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) }, func() error {
		cm, err := maps.Get(ctx, hotplugDiagnosticsConfigMapName, metav1.GetOptions{})
		create := apierrors.IsNotFound(err)
		if create {
			cm = &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: hotplugDiagnosticsConfigMapName, Namespace: ns}}
		} else if err != nil {
			return err
		}
		if raw, exists := cm.Data[observation.Node]; exists {
			seen = true
			var latest opennebula.HotplugObservation
			if json.Unmarshal([]byte(raw), &latest) != nil || !observation.LastObservedAt.After(latest.LastObservedAt) {
				return nil
			}
		} else if seen {
			// Inventory retired the entry during diagnosis or a conflicting update.
			return nil
		}
		node, err := runtime.GetNode(ctx, observation.Node)
		if err != nil {
			return err
		}
		if node.DeletionTimestamp != nil {
			return nil
		}
		if cm.Data == nil {
			cm.Data = map[string]string{}
		}
		cm.Data[observation.Node] = string(payload)
		if create {
			_, err = maps.Create(ctx, cm, metav1.CreateOptions{})
		} else {
			_, err = maps.Update(ctx, cm, metav1.UpdateOptions{})
		}
		return err
	})
	if err != nil {
		klog.V(4).InfoS("Failed to persist hotplug diagnosis observation", "node", observation.Node, "err", err)
	}
}

func hotplugDiagnosticsEnabled(cfg config.CSIPluginConfig) bool {
	enabled, ok := cfg.GetBool(config.HotplugDiagnosticsEnabledVar)
	return !ok || enabled
}
