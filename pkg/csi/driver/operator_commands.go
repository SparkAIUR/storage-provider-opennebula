package driver

import (
	"context"
	"encoding/json"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"os"
	"path/filepath"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"strings"
)

var inventoryClient = defaultInventoryClient

func defaultInventoryClient() (ctrlclient.Client, error) {
	_, _, err := preflightKubeClients()
	if err != nil {
		return nil, err
	}
	restConfig, err := loadKubeRestConfig()
	if err != nil {
		return nil, err
	}
	scheme := runtime.NewScheme()
	if err := inventoryv1alpha1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	return ctrlclient.New(restConfig, ctrlclient.Options{Scheme: scheme})
}

func loadKubeRestConfig() (*rest.Config, error) {
	cfg, err := rest.InClusterConfig()
	if err == nil {
		return cfg, nil
	}
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	if kubeconfig := strings.TrimSpace(os.Getenv("KUBECONFIG")); kubeconfig != "" {
		loadingRules.ExplicitPath = kubeconfig
	} else if home, homeErr := os.UserHomeDir(); homeErr == nil {
		loadingRules.ExplicitPath = filepath.Join(home, ".kube", "config")
	}
	return clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		loadingRules,
		&clientcmd.ConfigOverrides{},
	).ClientConfig()
}

func configMapJSONSnapshot(ctx context.Context, kubeClient kubernetes.Interface, name string) map[string]any {
	snapshot := map[string]any{}
	cm, err := kubeClient.CoreV1().ConfigMaps(namespaceFromServiceAccount()).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return snapshot
	}
	for key, raw := range cm.Data {
		var parsed any
		if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
			snapshot[key] = raw
			continue
		}
		snapshot[key] = parsed
	}
	return snapshot
}

func localDeviceReportSnapshot(ctx context.Context, kubeClient kubernetes.Interface) map[string]LocalDeviceMissingReport {
	snapshot := map[string]LocalDeviceMissingReport{}
	if kubeClient == nil {
		return snapshot
	}
	cm, err := kubeClient.CoreV1().ConfigMaps(namespaceFromServiceAccount()).Get(ctx, localDeviceStateConfigMapName, metav1.GetOptions{})
	if err != nil {
		return snapshot
	}
	for key, raw := range cm.Data {
		var report LocalDeviceMissingReport
		if err := unmarshalAuthorityJSON(raw, &report); err != nil {
			continue
		}
		if strings.TrimSpace(report.VolumeID) == "" {
			continue
		}
		if strings.TrimSpace(report.Node) == "" {
			report.Node = key
		}
		snapshot[strings.TrimSpace(report.VolumeID)] = report
	}
	return snapshot
}

func typedHotplugQueueSnapshot(ctx context.Context, kubeClient kubernetes.Interface) map[string]HotplugQueueNodeSnapshot {
	snapshot := map[string]HotplugQueueNodeSnapshot{}
	cm, err := kubeClient.CoreV1().ConfigMaps(namespaceFromServiceAccount()).Get(ctx, hotplugQueueStateConfigMapName, metav1.GetOptions{})
	if err != nil {
		return snapshot
	}
	for node, raw := range cm.Data {
		var parsed HotplugQueueNodeSnapshot
		if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
			continue
		}
		if parsed.Node == "" {
			parsed.Node = node
		}
		snapshot[node] = parsed
	}
	return snapshot
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func getString(cfg config.CSIPluginConfig, key string) string {
	value, _ := cfg.GetString(key)
	return value
}

func getInt(cfg config.CSIPluginConfig, key string) int {
	value, _ := cfg.GetInt(key)
	return value
}

func getBool(cfg config.CSIPluginConfig, key string) bool {
	value, _ := cfg.GetBool(key)
	return value
}
