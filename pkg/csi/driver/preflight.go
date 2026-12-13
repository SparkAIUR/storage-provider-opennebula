package driver

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/OpenNebula/one/src/oca/go/src/goca"
	"github.com/OpenNebula/one/src/oca/go/src/goca/parameters"
	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/vm"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	utilexec "k8s.io/utils/exec"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	kjson "sigs.k8s.io/json"
)

type SecretRef struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

type PreflightOptions struct {
	DriverName                      string
	Datastores                      []string
	NodeStageSecretRefs             []SecretRef
	ProvisionerSecretRefs           []SecretRef
	RequireSnapshotCRDs             bool
	RequireServiceMonitorCRD        bool
	PendingStorageClasses           []storagev1.StorageClass
	PendingStorageClassesConfigured bool
	RequirePendingStorageClasses    bool
}

const (
	PreflightPendingStorageClassesEnv = "ONE_CSI_PREFLIGHT_PENDING_STORAGECLASSES"
	preflightCensusDefaultDatastores  = "ONE_CSI_PREFLIGHT_CENSUS_DEFAULT_DATASTORES"
	preflightCensusAllowedTypes       = "ONE_CSI_PREFLIGHT_CENSUS_ALLOWED_DATASTORE_TYPES"
	preflightCensusDatastorePolicy    = "ONE_CSI_PREFLIGHT_CENSUS_DATASTORE_SELECTION_POLICY"

	preflightBackendDriverParameter              = "driver"
	preflightProvisionerSecretNameParameter      = "csi.storage.k8s.io/provisioner-secret-name"
	preflightProvisionerSecretNSParameter        = "csi.storage.k8s.io/provisioner-secret-namespace"
	preflightNodeStageSecretNameParameter        = "csi.storage.k8s.io/node-stage-secret-name"
	preflightNodeStageSecretNSParameter          = "csi.storage.k8s.io/node-stage-secret-namespace"
	preflightControllerExpandSecretNameParameter = "csi.storage.k8s.io/controller-expand-secret-name"
	preflightControllerExpandSecretNSParameter   = "csi.storage.k8s.io/controller-expand-secret-namespace"
)

type PreflightCheckResult struct {
	Check   string `json:"check"`
	Outcome string `json:"outcome"`
	Message string `json:"message"`
}

type PreflightStorageClassSummary struct {
	Name                 string   `json:"name"`
	Pending              bool     `json:"pending,omitempty"`
	Backend              string   `json:"backend"`
	Mounter              string   `json:"mounter,omitempty"`
	VolumeBindingMode    string   `json:"volumeBindingMode"`
	AllowVolumeExpansion bool     `json:"allowVolumeExpansion"`
	ValidationSupport    string   `json:"validationSupport"`
	Warnings             []string `json:"warnings,omitempty"`
}

type PreflightReport struct {
	Passed         bool                           `json:"passed"`
	Results        []PreflightCheckResult         `json:"results"`
	StorageClasses []PreflightStorageClassSummary `json:"storageClasses,omitempty"`
}

type PreflightRunner struct {
	Config  config.CSIPluginConfig
	Exec    utilexec.Interface
	Options PreflightOptions
}

func NewPreflightRunner(cfg config.CSIPluginConfig, exec utilexec.Interface, opts PreflightOptions) *PreflightRunner {
	if exec == nil {
		exec = utilexec.New()
	}

	return &PreflightRunner{
		Config:  cfg,
		Exec:    exec,
		Options: opts,
	}
}

func (r *PreflightRunner) driverName() string {
	if r == nil {
		return DefaultDriverName
	}
	return firstNonEmpty(r.Options.DriverName, DefaultDriverName)
}

func (r *PreflightRunner) Run(ctx context.Context) PreflightReport {
	results := make([]PreflightCheckResult, 0, 8)
	failed := false

	appendResult := func(check, outcome, message string) {
		results = append(results, PreflightCheckResult{
			Check:   check,
			Outcome: outcome,
			Message: message,
		})
		if outcome == "fail" {
			failed = true
		}
	}

	if r.Options.RequirePendingStorageClasses {
		if !r.Options.PendingStorageClassesConfigured {
			appendResult("pending_storageclasses", "fail", PreflightPendingStorageClassesEnv+" is required")
			return PreflightReport{Passed: false, Results: results}
		}
		if r.Options.PendingStorageClasses == nil {
			appendResult("pending_storageclasses", "fail", "expected a JSON array of valid projected StorageClasses")
			return PreflightReport{Passed: false, Results: results}
		}
		appendResult("pending_storageclasses", "pass", fmt.Sprintf("received %d chart StorageClasses", len(r.Options.PendingStorageClasses)))
	}

	bridgeIdentities, err := loadCephBridgeIdentities(r.Config)
	if err != nil {
		appendResult("ceph_bridge_identities", "fail", err.Error())
		return PreflightReport{Passed: false, Results: results}
	}
	endpoint, _ := r.Config.GetString(config.OpenNebulaRPCEndpointVar)
	credentials, _ := r.Config.GetString(config.OpenNebulaCredentialsVar)
	if strings.TrimSpace(endpoint) == "" || strings.TrimSpace(credentials) == "" {
		appendResult("opennebula_auth", "fail", "ONE_XMLRPC and ONE_AUTH must both be configured")
		return PreflightReport{Passed: false, Results: results}
	}

	client := opennebula.NewClient(opennebula.OpenNebulaConfig{
		Endpoint:    endpoint,
		Credentials: credentials,
	})
	if err := client.Probe(ctx); err != nil {
		appendResult("opennebula_auth", "fail", fmt.Sprintf("failed to reach OpenNebula API: %v", err))
		return PreflightReport{Passed: false, Results: results}
	}
	appendResult("opennebula_auth", "pass", fmt.Sprintf("connected to OpenNebula API at %s", endpoint))

	ctrl := goca.NewController(client.Client)
	var resolve func(opennebula.DatastoreSelectionConfig) ([]opennebula.Datastore, error)
	if r.Options.RequirePendingStorageClasses {
		resolve, err = opennebula.ReadDatastoreAuditResolver(ctx, ctrl)
	} else {
		pool, poolErr := ctrl.Datastores().InfoContext(ctx)
		err = poolErr
		if err == nil {
			resolve = func(selection opennebula.DatastoreSelectionConfig) ([]opennebula.Datastore, error) {
				return opennebula.ResolveDatastores(pool.Datastores, selection)
			}
		}
	}
	if err != nil {
		message := fmt.Sprintf("failed to list OpenNebula datastores: %v", err)
		if r.Options.RequirePendingStorageClasses {
			message = "unable to verify the OpenNebula datastore pool for mandatory preflight"
		}
		appendResult("datastore_resolution", "fail", message)
		return PreflightReport{Passed: false, Results: results}
	}

	selection, hasDatastores, err := r.selectionConfig()
	if err != nil {
		appendResult("datastore_resolution", "fail", err.Error())
		return PreflightReport{Passed: false, Results: results}
	}

	resolvedDatastores := []opennebula.Datastore{}
	if !hasDatastores {
		appendResult("datastore_resolution", "skip", "no preflight datastores were configured; skipping datastore validation")
	} else {
		resolvedDatastores, err = resolve(selection)
		if err != nil {
			message := err.Error()
			if r.Options.RequirePendingStorageClasses {
				message = "unable to resolve datastores for the feasibility check; verify the preflight selector and driver datastore settings"
			}
			appendResult("datastore_resolution", "fail", message)
			return PreflightReport{Passed: false, Results: results}
		}
		names := make([]string, 0, len(resolvedDatastores))
		for _, ds := range resolvedDatastores {
			names = append(names, fmt.Sprintf("%d(%s:%s)", ds.ID, ds.Category, ds.Backend))
			check := fmt.Sprintf("datastore_%d_feasibility", ds.ID)
			requiresBridge := ds.RequiresCephBridge()
			hasBinding := bridgeIdentities.HasDatastoreBinding(ds.ID)
			if r.Options.RequirePendingStorageClasses && hasBinding && !requiresBridge {
				appendResult(check, "fail", "configured Ceph bridge binding requires a Ceph RBD datastore")
				continue
			}
			fingerprint := ""
			if requiresBridge && ds.Ceph != nil {
				var fingerprintErr error
				fingerprint, fingerprintErr = opennebula.CephBridgeConfigFingerprint(ds)
				if fingerprintErr != nil {
					appendResult(fmt.Sprintf("datastore_%d_bridge_fingerprint", ds.ID), "fail", fingerprintErr.Error())
				} else {
					appendResult(fmt.Sprintf("datastore_%d_bridge_fingerprint", ds.ID), "pass", "computed Ceph bridge configuration fingerprint: "+fingerprint)
				}
			}
			if err := opennebula.ProvisioningFeasible(ctx, ctrl, ds, bridgeIdentities); err != nil {
				appendResult(check, "fail", err.Error())
			} else if fingerprint != "" && hasBinding {
				appendResult(check, "pass", "reviewed Ceph bridge binding and current registered-host eligibility verified")
			} else if fingerprint != "" {
				appendResult(check, "pass", "literal registered Ceph bridge hosts are eligible")
			} else {
				appendResult(check, "pass", "datastore provisioning feasibility verified")
			}
		}
		appendResult("datastore_resolution", "pass", fmt.Sprintf("validated datastores: %s", strings.Join(names, ", ")))
	}

	if err := r.requireBinary("ceph"); err != nil {
		appendResult("ceph_binary", "fail", err.Error())
	} else {
		appendResult("ceph_binary", "pass", "found ceph in PATH")
	}

	if err := r.requireBinary("ceph-fuse"); err != nil {
		appendResult("ceph_fuse_binary", "fail", err.Error())
	} else {
		appendResult("ceph_fuse_binary", "pass", "found ceph-fuse in PATH")
	}

	monitorErr := r.checkMonitorReachability(ctx, resolvedDatastores)
	switch {
	case monitorErr == nil && len(resolvedDatastores) > 0:
		appendResult("ceph_monitor_reachability", "pass", "successfully reached all discovered Ceph/CephFS monitors")
	case monitorErr == nil:
		appendResult("ceph_monitor_reachability", "skip", "no Ceph or CephFS datastores selected; skipping monitor reachability checks")
	default:
		appendResult("ceph_monitor_reachability", "fail", monitorErr.Error())
	}

	kubeClient, discoClient, kubeErr := preflightKubeClients()
	if kubeErr != nil {
		if len(r.Options.NodeStageSecretRefs) > 0 || len(r.Options.ProvisionerSecretRefs) > 0 || r.Options.RequireSnapshotCRDs || r.Options.RequireServiceMonitorCRD || r.Options.RequirePendingStorageClasses {
			appendResult("kubernetes_api", "fail", fmt.Sprintf("failed to initialize Kubernetes client for preflight: %v", kubeErr))
		} else {
			appendResult("kubernetes_api", "skip", "Kubernetes client not available; skipping cluster-scoped preflight checks")
		}
		appendResult("cephfs_kernel_mount_prereqs", "skip", "Kubernetes client not available; skipping CephFS kernel StorageClass audit")
	} else {
		appendResult("kubernetes_api", "pass", "connected to Kubernetes API for cluster-scoped preflight checks")

		if err := checkSecretRefs(ctx, kubeClient, append(r.Options.NodeStageSecretRefs, r.Options.ProvisionerSecretRefs...)...); err != nil {
			appendResult("secret_refs", "fail", err.Error())
		} else if len(r.Options.NodeStageSecretRefs)+len(r.Options.ProvisionerSecretRefs) > 0 {
			appendResult("secret_refs", "pass", "validated referenced Kubernetes secrets")
		} else {
			appendResult("secret_refs", "skip", "no secret references were configured for preflight validation")
		}

		if r.Options.RequireSnapshotCRDs {
			if err := requireAPIResource(discoClient, "snapshot.storage.k8s.io/v1", "volumesnapshots", "volumesnapshotcontents"); err != nil {
				appendResult("snapshot_crds", "fail", err.Error())
			} else {
				appendResult("snapshot_crds", "pass", "snapshot.storage.k8s.io CRDs are available")
			}
		} else {
			appendResult("snapshot_crds", "skip", "snapshot CRD validation was not requested")
		}

		if r.Options.RequireServiceMonitorCRD {
			if err := requireAPIResource(discoClient, "monitoring.coreos.com/v1", "servicemonitors"); err != nil {
				appendResult("servicemonitor_crd", "fail", err.Error())
			} else {
				appendResult("servicemonitor_crd", "pass", "monitoring.coreos.com ServiceMonitor CRD is available")
			}
		} else {
			appendResult("servicemonitor_crd", "skip", "ServiceMonitor CRD validation was not requested")
		}

		validationResolve := resolve
		if !r.Options.RequirePendingStorageClasses {
			validationResolve, _ = opennebula.ReadProvisioningDatastoreResolver(ctx, ctrl)
		}
		storageClassSummaries := r.auditStorageClasses(ctx, kubeClient, ctrl, resolve, validationResolve, appendResult)
		return PreflightReport{
			Passed:         !failed,
			Results:        results,
			StorageClasses: storageClassSummaries,
		}
	}

	return PreflightReport{
		Passed:         !failed,
		Results:        results,
		StorageClasses: nil,
	}
}

func RunPreflightCommand(ctx context.Context, cfg config.CSIPluginConfig, exec utilexec.Interface, opts PreflightOptions, output string, w io.Writer) error {
	return writePreflightReport(NewPreflightRunner(cfg, exec, opts).Run(ctx), output, w)
}

func writePreflightReport(report PreflightReport, output string, w io.Writer) error {
	switch strings.ToLower(strings.TrimSpace(output)) {
	case "", "text":
		for _, result := range report.Results {
			_, _ = fmt.Fprintf(w, "[%s] %s: %s\n", strings.ToUpper(result.Outcome), result.Check, result.Message)
		}
		if len(report.StorageClasses) > 0 {
			_, _ = fmt.Fprintln(w, "StorageClasses:")
			for _, summary := range report.StorageClasses {
				warnings := "-"
				if len(summary.Warnings) > 0 {
					warnings = strings.Join(summary.Warnings, "; ")
				}
				_, _ = fmt.Fprintf(w, "- %s backend=%s mounter=%s binding=%s expansion=%t validation=%s warnings=%s\n",
					preflightStorageClassName(summary.Name, summary.Pending), summary.Backend, summary.Mounter, summary.VolumeBindingMode, summary.AllowVolumeExpansion, summary.ValidationSupport, warnings)
			}
		}
	case "json":
		encoder := json.NewEncoder(w)
		encoder.SetIndent("", "  ")
		if err := encoder.Encode(report); err != nil {
			return fmt.Errorf("failed to encode preflight report: %w", err)
		}
	default:
		return fmt.Errorf("unsupported preflight output format %q", output)
	}

	if !report.Passed {
		return fmt.Errorf("preflight checks failed")
	}

	return nil
}

func ParsePendingStorageClasses(raw string) ([]storagev1.StorageClass, error) {
	return ParsePendingStorageClassesForDriver(raw, DefaultDriverName)
}

func ParsePendingStorageClassesForDriver(raw, driverName string) ([]storagev1.StorageClass, error) {
	driverName = firstNonEmpty(driverName, DefaultDriverName)
	var records []struct {
		Metadata struct {
			Name string `json:"name"`
		} `json:"metadata"`
		Provisioner          string                        `json:"provisioner"`
		VolumeBindingMode    *storagev1.VolumeBindingMode  `json:"volumeBindingMode"`
		AllowVolumeExpansion *bool                         `json:"allowVolumeExpansion"`
		Parameters           map[string]*string            `json:"parameters"`
		AllowedTopologies    []corev1.TopologySelectorTerm `json:"allowedTopologies,omitempty"`
	}
	if strictErrors, err := kjson.UnmarshalStrict([]byte(raw), &records); err != nil || len(strictErrors) != 0 || records == nil {
		return nil, fmt.Errorf("pending StorageClasses must be a JSON array of projected StorageClasses")
	}
	classes := make([]storagev1.StorageClass, 0, len(records))
	names := make(map[string]struct{}, len(records))
	for index, record := range records {
		name := record.Metadata.Name
		if len(validation.IsDNS1123Subdomain(name)) != 0 {
			return nil, fmt.Errorf("pending StorageClass at index %d has an invalid name", index)
		}
		if _, duplicate := names[name]; duplicate {
			return nil, fmt.Errorf("pending StorageClass at index %d has a duplicate name", index)
		}
		names[name] = struct{}{}
		if record.Provisioner != driverName {
			return nil, fmt.Errorf("pending StorageClass at index %d has an invalid provisioner", index)
		}
		if record.VolumeBindingMode == nil || (*record.VolumeBindingMode != storagev1.VolumeBindingImmediate && *record.VolumeBindingMode != storagev1.VolumeBindingWaitForFirstConsumer) {
			return nil, fmt.Errorf("pending StorageClass at index %d requires a valid volumeBindingMode", index)
		}
		if record.AllowVolumeExpansion == nil {
			return nil, fmt.Errorf("pending StorageClass at index %d requires allowVolumeExpansion", index)
		}
		if record.Parameters == nil {
			return nil, fmt.Errorf("pending StorageClass at index %d requires a parameters object", index)
		}
		for _, term := range record.AllowedTopologies {
			if len(term.MatchLabelExpressions) > 1 || (len(term.MatchLabelExpressions) == 1 &&
				term.MatchLabelExpressions[0].Key != opennebula.SystemDatastoreTopologyKey) {
				return nil, fmt.Errorf("pending StorageClass at index %d has an unsupported topology projection", index)
			}
		}
		parameters := make(map[string]string, len(record.Parameters))
		for key, value := range record.Parameters {
			switch key {
			case storageClassParamSharedFilesystemPath, storageClassParamSharedFilesystemGroup,
				preflightProvisionerSecretNameParameter, preflightProvisionerSecretNSParameter,
				preflightNodeStageSecretNameParameter, preflightNodeStageSecretNSParameter,
				preflightControllerExpandSecretNameParameter, preflightControllerExpandSecretNSParameter:
				if value == nil || *value != "present" {
					return nil, fmt.Errorf("pending StorageClass at index %d has an invalid presence marker", index)
				}
			case storageClassParamDatastoreIDs, storageClassParamDatastoreSelectionPolicy,
				preflightBackendDriverParameter, storageClassParamCephFSMounter,
				"devPrefix", "discard":
				if value == nil {
					return nil, fmt.Errorf("pending StorageClass at index %d has a non-string parameter", index)
				}
			default:
				return nil, fmt.Errorf("pending StorageClass at index %d has an unsupported parameter", index)
			}
			parameters[key] = *value
		}
		classes = append(classes, storagev1.StorageClass{
			ObjectMeta: metav1.ObjectMeta{Name: name}, Provisioner: record.Provisioner,
			VolumeBindingMode: record.VolumeBindingMode, AllowVolumeExpansion: record.AllowVolumeExpansion,
			Parameters: parameters, AllowedTopologies: record.AllowedTopologies,
		})
	}
	return classes, nil
}

func ParseSecretRefsCSV(raw string) ([]SecretRef, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}

	refs := make([]SecretRef, 0)
	for _, part := range strings.Split(raw, ",") {
		value := strings.TrimSpace(part)
		if value == "" {
			continue
		}

		namespace, name, ok := strings.Cut(value, "/")
		if !ok || strings.TrimSpace(namespace) == "" || strings.TrimSpace(name) == "" {
			return nil, fmt.Errorf("invalid secret reference %q; expected namespace/name", value)
		}

		refs = append(refs, SecretRef{
			Namespace: strings.TrimSpace(namespace),
			Name:      strings.TrimSpace(name),
		})
	}

	return refs, nil
}

func (r *PreflightRunner) selectionConfig() (opennebula.DatastoreSelectionConfig, bool, error) {
	var params map[string]string
	if len(r.Options.Datastores) > 0 {
		params = map[string]string{storageClassParamDatastoreIDs: strings.Join(r.Options.Datastores, ",")}
	}

	driver := &Driver{PluginConfig: r.Config}
	selection, err := driver.GetDatastoreSelectionConfig(params)
	if err != nil {
		if len(r.Options.Datastores) == 0 {
			if defaults, ok := r.Config.GetStringSlice(config.DefaultDatastoresVar); !ok || len(defaults) == 0 {
				return opennebula.DatastoreSelectionConfig{}, false, nil
			}
		}
		return opennebula.DatastoreSelectionConfig{}, false, err
	}

	if r.Options.RequirePendingStorageClasses {
		if _, err := opennebula.NewDatastoreSelector(selection.Policy); err != nil {
			return opennebula.DatastoreSelectionConfig{}, false, fmt.Errorf("unsupported datastore selection policy for the feasibility check; verify driver.datastoreSelectionPolicy")
		}
	}
	return selection, true, nil
}

func (r *PreflightRunner) requireBinary(name string) error {
	if r.Exec == nil {
		return fmt.Errorf("exec interface is not configured")
	}
	if _, err := r.Exec.LookPath(name); err != nil {
		return fmt.Errorf("required binary %q was not found in PATH", name)
	}
	return nil
}

func (r *PreflightRunner) checkMonitorReachability(ctx context.Context, datastores []opennebula.Datastore) error {
	uniqueTargets := make(map[string]struct{})
	for _, datastore := range datastores {
		switch datastore.Backend {
		case "ceph":
			if datastore.Ceph == nil {
				continue
			}
			for _, target := range expandMonitorTargets(datastore.Ceph.CephHost) {
				uniqueTargets[target] = struct{}{}
			}
		case "cephfs":
			if datastore.CephFS == nil {
				continue
			}
			for _, target := range expandMonitorTargets(strings.Join(datastore.CephFS.Monitors, ",")) {
				uniqueTargets[target] = struct{}{}
			}
		}
	}

	if len(uniqueTargets) == 0 {
		return nil
	}

	for target := range uniqueTargets {
		conn, err := (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, "tcp", target)
		if err != nil {
			return fmt.Errorf("failed to reach Ceph monitor %s: %w", target, err)
		}
		_ = conn.Close()
	}

	return nil
}

func expandMonitorTargets(raw string) []string {
	replacer := strings.NewReplacer(",", " ", ";", " ")
	parts := strings.Fields(replacer.Replace(strings.TrimSpace(raw)))
	targets := make([]string, 0, len(parts)*2)
	seen := make(map[string]struct{})

	appendTarget := func(value string) {
		if value == "" {
			return
		}
		if _, ok := seen[value]; ok {
			return
		}
		seen[value] = struct{}{}
		targets = append(targets, value)
	}

	for _, part := range parts {
		if _, _, err := net.SplitHostPort(part); err == nil {
			appendTarget(part)
			continue
		}

		host := strings.Trim(part, "[]")
		appendTarget(net.JoinHostPort(host, "3300"))
		appendTarget(net.JoinHostPort(host, "6789"))
	}

	return targets
}

func checkSecretRefs(ctx context.Context, client kubernetes.Interface, refs ...SecretRef) error {
	for _, ref := range refs {
		if strings.TrimSpace(ref.Namespace) == "" || strings.TrimSpace(ref.Name) == "" {
			return fmt.Errorf("secret reference must include namespace and name")
		}

		_, err := client.CoreV1().Secrets(ref.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
		if err == nil {
			continue
		}
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("secret %s/%s was not found", ref.Namespace, ref.Name)
		}
		return fmt.Errorf("failed to read secret %s/%s: %w", ref.Namespace, ref.Name, err)
	}

	return nil
}

func requireAPIResource(discoveryClient discovery.DiscoveryInterface, groupVersion string, resources ...string) error {
	resourceList, err := discoveryClient.ServerResourcesForGroupVersion(groupVersion)
	if err != nil {
		return fmt.Errorf("required API group %s is not available: %w", groupVersion, err)
	}

	available := make(map[string]struct{}, len(resourceList.APIResources))
	for _, resource := range resourceList.APIResources {
		available[resource.Name] = struct{}{}
	}

	for _, resource := range resources {
		if _, ok := available[resource]; !ok {
			return fmt.Errorf("required resource %s in API group %s is not available", resource, groupVersion)
		}
	}

	return nil
}

var preflightKubeClients = defaultPreflightKubeClients

func defaultPreflightKubeClients() (kubernetes.Interface, discovery.DiscoveryInterface, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
		if kubeconfig := strings.TrimSpace(os.Getenv("KUBECONFIG")); kubeconfig != "" {
			loadingRules.ExplicitPath = kubeconfig
		} else if home, homeErr := os.UserHomeDir(); homeErr == nil {
			loadingRules.ExplicitPath = filepath.Join(home, ".kube", "config")
		}

		cfg, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
			loadingRules,
			&clientcmd.ConfigOverrides{},
		).ClientConfig()
		if err != nil {
			return nil, nil, err
		}
	}

	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, nil, err
	}

	return client, client.Discovery(), nil
}

type preflightStorageClass struct {
	class                        storagev1.StorageClass
	pending                      bool
	datastores                   []opennebula.Datastore
	unsupportedPolicy            bool
	disjointTopology             bool
	validationDatastore          *opennebula.Datastore
	validationSettingsUnverified bool
}

func preflightStorageClassName(name string, pending bool) string {
	if pending {
		return name + " (pending chart class)"
	}
	return name
}

func (r *PreflightRunner) auditStorageClasses(ctx context.Context, client kubernetes.Interface, ctrl *goca.Controller, resolve, validationResolve func(opennebula.DatastoreSelectionConfig) ([]opennebula.Datastore, error), appendResult func(check, outcome, message string)) []PreflightStorageClassSummary {
	live, err := client.StorageV1().StorageClasses().List(ctx, metav1.ListOptions{})
	if err != nil {
		appendResult("cephfs_kernel_mount_prereqs", "skip", "live StorageClass list unavailable")
		appendResult("local_immediate_binding", "fail", fmt.Sprintf("failed to list storage classes for local binding validation: %v", err))
		appendResult("storageclass_audit", "skip", "live StorageClass list unavailable")
		return nil
	}
	var pending []storagev1.StorageClass
	if r.Options.RequirePendingStorageClasses {
		pending = r.Options.PendingStorageClasses
	}
	census := make([]preflightStorageClass, 0, len(live.Items)+len(pending))
	liveNames := make(map[string]struct{}, len(live.Items))
	driverName := r.driverName()
	for _, class := range live.Items {
		liveNames[class.Name] = struct{}{}
		if class.Provisioner == driverName {
			census = append(census, preflightStorageClass{class: class})
		}
	}
	for _, class := range pending {
		if _, exists := liveNames[class.Name]; !exists && class.Provisioner == driverName {
			census = append(census, preflightStorageClass{class: class, pending: true})
		}
	}
	censusConfig := r.Config
	if r.Options.RequirePendingStorageClasses {
		censusConfig, err = r.Config.WithDatastoreEnvAliases(preflightCensusDefaultDatastores, preflightCensusAllowedTypes, preflightCensusDatastorePolicy)
	}
	if err != nil {
		appendResult("storageclass_datastore_resolution", "fail", "failed to load datastore configuration for the StorageClass audit")
		return nil
	}
	driver := &Driver{PluginConfig: censusConfig}
	validationConfig, validationErr := r.Config.WithControllerValidationSelection()
	var validationTypes []string
	var validationPolicy string
	if validationErr == nil {
		validationTypes, _ = validationConfig.GetStringSlice(config.AllowedDatastoreTypesVar)
		validationPolicy, _ = validationConfig.GetString(config.DatastorePolicyVar)
	}
	topologyEnabled, topologyVerified := r.Config.ControllerValidationTopology()
	var unresolved, mixed, incompatibleSharedFilesystem, unsupportedPolicy []string
	for i := range census {
		entry := &census[i]
		name := preflightStorageClassName(entry.class.Name, entry.pending)
		selection, err := driver.GetDatastoreSelectionConfig(entry.class.Parameters)
		if err == nil {
			if _, err := opennebula.NewDatastoreSelector(selection.Policy); err != nil {
				entry.unsupportedPolicy = true
				unsupportedPolicy = append(unsupportedPolicy, name)
				selection.Policy = opennebula.DatastoreSelectionPolicyLeastUsed
			}
			datastores, err := resolve(selection)
			if err == nil {
				entry.datastores = datastores
			}
		}
		if len(entry.datastores) == 0 {
			unresolved = append(unresolved, name)
		} else if opennebula.ValidateNoMixedSharedFilesystemCandidates(entry.datastores) != nil {
			mixed = append(mixed, name)
		} else if storageClassRequestsSharedFilesystem(entry.class.Parameters) && !anyCandidateBackend(entry.datastores, "cephfs") {
			incompatibleSharedFilesystem = append(incompatibleSharedFilesystem, name)
		}
		identifier := strings.TrimSpace(entry.class.Parameters[storageClassParamDatastoreIDs])
		if id, err := strconv.Atoi(identifier); err == nil && id >= 0 && strconv.Itoa(id) == identifier && validationResolve != nil {
			candidates, err := validationResolve(opennebula.DatastoreSelectionConfig{
				Identifiers: []string{identifier}, AllowedTypes: []string{"local", "ceph", "cephfs"},
				Policy: opennebula.DatastoreSelectionPolicyLeastUsed,
			})
			if err != nil || len(candidates) != 1 {
				continue
			}
			datastore := candidates[0]
			entry.validationDatastore = &datastore
			policy := strings.TrimSpace(entry.class.Parameters[storageClassParamDatastoreSelectionPolicy])
			if policy == "" {
				policy = validationPolicy
			}
			_, policyErr := opennebula.NewDatastoreSelector(opennebula.DatastoreSelectionPolicy(policy))
			entry.validationSettingsUnverified = validationErr != nil || policyErr != nil ||
				!opennebula.DatastoreTypeAllowed(datastore, validationTypes) || !topologyVerified
			entry.disjointTopology = topologyVerified && topologyEnabled &&
				!opennebula.DatastoreSatisfiesStorageClassTopology(datastore, entry.class.AllowedTopologies)
		}
	}
	if r.Options.RequirePendingStorageClasses {
		var failures []string
		if len(unresolved) > 0 {
			failures = append(failures, "unable to resolve provisioning datastores for StorageClasses: "+strings.Join(unresolved, ", "))
		}
		if len(mixed) > 0 {
			failures = append(failures, "StorageClasses mix CephFS and disk datastores: "+strings.Join(mixed, ", "))
		}
		if len(incompatibleSharedFilesystem) > 0 {
			failures = append(failures, "StorageClasses request CephFS but do not resolve to CephFS datastores: "+strings.Join(incompatibleSharedFilesystem, ", "))
		}
		if len(unsupportedPolicy) > 0 {
			failures = append(failures, "StorageClasses use an unsupported datastore selection policy: "+strings.Join(unsupportedPolicy, ", "))
		}
		if len(failures) != 0 {
			appendResult("storageclass_datastore_resolution", "fail", strings.Join(failures, "; "))
		} else {
			appendResult("storageclass_datastore_resolution", "pass", "resolved provisioning datastores for all CSI StorageClasses")
		}
	}

	summaries := r.inspectStorageClasses(census)
	if anyCephFSKernelMounter(summaries) {
		if detail, err := r.validateCephFSKernelMounterRuntime(ctx); err != nil {
			appendResult("cephfs_kernel_mount_prereqs", "fail", err.Error())
			for i := range summaries {
				if summaries[i].Backend == "cephfs" && summaries[i].Mounter == string(sharedFilesystemMounterKernel) {
					summaries[i].Warnings = append(summaries[i].Warnings, err.Error())
				}
			}
		} else {
			appendResult("cephfs_kernel_mount_prereqs", "pass", detail)
		}
	} else {
		appendResult("cephfs_kernel_mount_prereqs", "skip", "no CephFS StorageClasses request kernel mounts")
	}
	outcome, message := r.checkLocalImmediateBinding(census)
	appendResult("local_immediate_binding", outcome, message)
	var invalidDiscard, invalidDevPrefix []string
	effectiveClasses := effectivePreflightStorageClasses(census, pending, r.Options.RequirePendingStorageClasses, driverName)
	for _, entry := range effectiveClasses {
		className := preflightStorageClassName(entry.class.Name, entry.pending)
		if rawDiscard, present := entry.class.Parameters["discard"]; present {
			if _, discardErr := opennebula.ValidateDiscardParam(rawDiscard); discardErr != nil {
				invalidDiscard = append(invalidDiscard, fmt.Sprintf("%s (%v)", className, discardErr))
			}
		}
		if rawDevPrefix, present := entry.class.Parameters["devPrefix"]; present {
			if _, devPrefixErr := opennebula.ValidateDevPrefix(rawDevPrefix); devPrefixErr != nil {
				invalidDevPrefix = append(invalidDevPrefix, fmt.Sprintf("%s (%v)", className, devPrefixErr))
			}
		}
	}
	if len(invalidDiscard) > 0 {
		appendResult("storageclass_discard_param", "fail", strings.Join(invalidDiscard, "; "))
	}
	if len(invalidDevPrefix) > 0 {
		appendResult("storageclass_dev_prefix_param", "fail", strings.Join(invalidDevPrefix, "; "))
	}
	r.auditVMVirtioSCSIReadiness(ctx, client, ctrl, effectiveClasses, appendResult)
	appendResult("storageclass_audit", "pass", fmt.Sprintf("inspected %d CSI StorageClasses", len(summaries)))
	return summaries
}

func effectivePreflightStorageClasses(liveCensus []preflightStorageClass, pending []storagev1.StorageClass, requirePending bool, driverName string) []preflightStorageClass {
	if !requirePending || len(pending) == 0 {
		return liveCensus
	}
	pendingByName := make(map[string]storagev1.StorageClass, len(pending))
	for _, class := range pending {
		if class.Provisioner == driverName {
			pendingByName[class.Name] = class
		}
	}
	out := make([]preflightStorageClass, 0, len(liveCensus)+len(pendingByName))
	seen := make(map[string]struct{}, len(liveCensus)+len(pendingByName))
	for _, entry := range liveCensus {
		if pendingClass, shadowed := pendingByName[entry.class.Name]; shadowed {
			updated := entry
			updated.class = pendingClass
			updated.pending = true
			out = append(out, updated)
		} else {
			out = append(out, entry)
		}
		seen[entry.class.Name] = struct{}{}
	}
	for _, class := range pending {
		if class.Provisioner != driverName {
			continue
		}
		if _, alreadyIncluded := seen[class.Name]; !alreadyIncluded {
			out = append(out, preflightStorageClass{class: class, pending: true})
		}
	}
	return out
}

func isSchedulableWorkerNode(node corev1.Node) bool {
	if node.Spec.Unschedulable {
		return false
	}
	for _, taint := range node.Spec.Taints {
		if (taint.Key == "node-role.kubernetes.io/control-plane" || taint.Key == "node-role.kubernetes.io/master") &&
			(taint.Effect == corev1.TaintEffectNoSchedule || taint.Effect == corev1.TaintEffectNoExecute) {
			return false
		}
	}
	return true
}

func formatPreflightVMNodeDetail(nodeName string, vmID int, scsi opennebula.VMVirtioSCSIStatus) string {
	var flags []string
	flags = append(flags, fmt.Sprintf("vm=%d", vmID), fmt.Sprintf("sdDiskBus=%q", scsi.SDDiskBus))
	if scsi.ImplicitQ35 {
		flags = append(flags, "machineUnset=true")
	} else if scsi.Machine != "" {
		flags = append(flags, fmt.Sprintf("machine=%q", scsi.Machine))
	}
	if scsi.LegacyContextHDA {
		flags = append(flags, `context="hda"`)
	}
	if scsi.HasRawVirtioSCSIController {
		flags = append(flags, "rawSCSIWithoutSDDiskBus=true")
	}
	return fmt.Sprintf("%s(%s)", nodeName, strings.Join(flags, ","))
}

func (r *PreflightRunner) auditVMVirtioSCSIReadiness(ctx context.Context, client kubernetes.Interface, ctrl *goca.Controller, census []preflightStorageClass, appendResult func(check, outcome, message string)) {
	if client == nil || ctrl == nil {
		appendResult("vm_virtio_scsi_readiness", "skip", "Kubernetes or OpenNebula client unavailable; skipping VM SCSI bus readiness check")
		return
	}
	rawMode, _ := r.Config.GetString(config.Q35SCSIGuardModeVar)
	guardMode, guardErr := opennebula.ValidateQ35SCSIGuardMode(rawMode)
	if guardErr != nil {
		appendResult("vm_virtio_scsi_readiness", "fail", fmt.Sprintf("invalid %s: %v", config.Q35SCSIGuardModeVar, guardErr))
		return
	}
	rawDefaultDevPrefix, _ := r.Config.GetString(config.DefaultDevPrefixVar)
	configuredDefaultDevPrefix, devPrefixErr := opennebula.ValidateDevPrefix(rawDefaultDevPrefix)
	if devPrefixErr != nil {
		appendResult("vm_virtio_scsi_readiness", "fail", fmt.Sprintf("invalid %s: %v", config.DefaultDevPrefixVar, devPrefixErr))
		return
	}

	nodeList, err := client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		outcome := "warn"
		if r.Options.RequirePendingStorageClasses {
			outcome = "fail"
		}
		appendResult("vm_virtio_scsi_readiness", outcome, fmt.Sprintf("failed to list Kubernetes nodes for OpenNebula VM SCSI readiness check: %v", err))
		return
	}
	if len(nodeList.Items) == 0 {
		appendResult("vm_virtio_scsi_readiness", "skip", "no Kubernetes nodes available for OpenNebula VM SCSI readiness check")
		return
	}
	vmPool, err := ctrl.VMs().InfoExtendedContext(ctx, int(parameters.PoolWhoAll), -1, -1, -1)
	if err != nil || vmPool == nil {
		appendResult("vm_virtio_scsi_readiness", "warn", "unable to inspect OpenNebula VM pool for q35 virtio-scsi readiness")
		return
	}

	exactVMs := make(map[string][]*vm.VM, len(vmPool.VMs))
	lowerVMs := make(map[string][]*vm.VM, len(vmPool.VMs))
	for i := range vmPool.VMs {
		candidate := &vmPool.VMs[i]
		exactVMs[candidate.Name] = append(exactVMs[candidate.Name], candidate)
		lowerVMs[strings.ToLower(candidate.Name)] = append(lowerVMs[strings.ToLower(candidate.Name)], candidate)
	}

	matched := 0
	readyCount := 0
	var nonCompliantWorkers []string
	var nonCompliantNonWorkers []string
	var missingQueues []string
	var invalidQueues []string
	for _, node := range nodeList.Items {
		matches := exactVMs[node.Name]
		if len(matches) == 0 {
			matches = lowerVMs[strings.ToLower(node.Name)]
		}
		if len(matches) != 1 {
			continue
		}
		matched++
		vmInfo := matches[0]
		scsi := opennebula.InspectVMVirtioSCSI(vmInfo)
		if !scsi.Observed {
			continue
		}
		if scsi.HasVirtioSCSIController {
			readyCount++
			if scsi.VirtioSCSIQueues == "" {
				missingQueues = append(missingQueues, fmt.Sprintf("%s(vm=%d)", node.Name, vmInfo.ID))
			} else if _, qErr := opennebula.ValidateVirtioSCSIQueues(scsi.VirtioSCSIQueues); qErr != nil {
				invalidQueues = append(invalidQueues, fmt.Sprintf("%s(vm=%d,queues=%q)", node.Name, vmInfo.ID, scsi.VirtioSCSIQueues))
			}
			continue
		}
		if scsi.IsQ35Risk() {
			detail := formatPreflightVMNodeDetail(node.Name, vmInfo.ID, scsi)
			if isSchedulableWorkerNode(node) {
				nonCompliantWorkers = append(nonCompliantWorkers, detail)
			} else {
				nonCompliantNonWorkers = append(nonCompliantNonWorkers, detail)
			}
		}
	}
	if matched == 0 {
		appendResult("vm_virtio_scsi_readiness", "skip", "no cluster nodes matched OpenNebula VMs for SCSI bus inspection")
		return
	}

	migrationOverride, _ := r.Config.GetBool(config.VirtioSCSIMigrationOverrideVar)
	usesSDBlock := migrationOverride
	if !usesSDBlock {
		for _, entry := range census {
			if storageClassRequestsSharedFilesystem(entry.class.Parameters) || anyCandidateBackend(entry.datastores, "cephfs") {
				continue
			}
			prefix := strings.TrimSpace(entry.class.Parameters["devPrefix"])
			if prefix == "" {
				prefix = configuredDefaultDevPrefix
			}
			if prefix == "" || strings.EqualFold(prefix, "sd") {
				usesSDBlock = true
				break
			}
		}
	}

	if len(nonCompliantWorkers) > 0 {
		msg := fmt.Sprintf("q35 schedulable worker VM(s) lack OS/SD_DISK_BUS=\"scsi\" (%s); sd* attachments fall back to 6-port SATA/AHCI unless OS=[SD_DISK_BUS=\"scsi\"] and FEATURES=[VIRTIO_SCSI_QUEUES=\"auto\"] are set", strings.Join(nonCompliantWorkers, ", "))
		if len(nonCompliantNonWorkers) > 0 {
			msg += fmt.Sprintf(" (control-plane/cordoned nodes also unconfigured: %s)", strings.Join(nonCompliantNonWorkers, ", "))
		}
		switch {
		case guardMode == opennebula.Q35SCSIGuardModeOff:
			appendResult("vm_virtio_scsi_readiness", "skip", msg)
		case guardMode == opennebula.Q35SCSIGuardModeStrict && usesSDBlock:
			appendResult("vm_virtio_scsi_readiness", "fail", msg)
		default:
			appendResult("vm_virtio_scsi_readiness", "warn", msg)
		}
		return
	}
	if len(nonCompliantNonWorkers) > 0 {
		msg := fmt.Sprintf("all schedulable worker nodes satisfy virtio-scsi readiness; control-plane/cordoned node(s) still lack OS/SD_DISK_BUS=\"scsi\" (%s)", strings.Join(nonCompliantNonWorkers, ", "))
		if guardMode == opennebula.Q35SCSIGuardModeOff {
			appendResult("vm_virtio_scsi_readiness", "skip", msg)
		} else {
			appendResult("vm_virtio_scsi_readiness", "warn", msg)
		}
		return
	}
	if readyCount == 0 {
		appendResult("vm_virtio_scsi_readiness", "pass", fmt.Sprintf("inspected %d non-q35 node(s); none declare OS/SD_DISK_BUS=\"scsi\"", matched))
		return
	}
	if len(invalidQueues) > 0 {
		appendResult("vm_virtio_scsi_readiness", "warn", fmt.Sprintf("virtio-scsi controller ready on %d node(s), but invalid FEATURES/VIRTIO_SCSI_QUEUES configured on: %s", readyCount, strings.Join(invalidQueues, ", ")))
		return
	}
	if len(missingQueues) > 0 {
		appendResult("vm_virtio_scsi_readiness", "pass", fmt.Sprintf("verified virtio-scsi readiness on %d node(s); consider FEATURES=[VIRTIO_SCSI_QUEUES=\"auto\"] on: %s", readyCount, strings.Join(missingQueues, ", ")))
		return
	}
	appendResult("vm_virtio_scsi_readiness", "pass", fmt.Sprintf("verified virtio-scsi controller and queues on %d node(s)", readyCount))
}

func (r *PreflightRunner) checkLocalImmediateBinding(census []preflightStorageClass) (string, string) {
	policy := normalizeLocalImmediateBindingPolicy(r.Config)
	warnings := make([]string, 0)
	for _, entry := range census {
		storageClass := entry.class
		if volumeBindingMode(storageClass) != storagev1.VolumeBindingWaitForFirstConsumer && slices.ContainsFunc(entry.datastores, func(ds opennebula.Datastore) bool {
			return ds.Backend == "local"
		}) {
			warnings = append(warnings, fmt.Sprintf("%s uses Immediate binding for local-backed provisioning", preflightStorageClassName(storageClass.Name, entry.pending)))
		}
	}

	if len(warnings) == 0 {
		return "pass", "no local-backed StorageClasses use Immediate binding"
	}
	if policy == "fail" {
		return "fail", strings.Join(warnings, "; ")
	}
	return "warn", strings.Join(warnings, "; ")
}

func (r *PreflightRunner) inspectStorageClasses(census []preflightStorageClass) []PreflightStorageClassSummary {
	summaries := make([]PreflightStorageClassSummary, 0)
	for _, entry := range census {
		storageClass := entry.class
		backend := storageClassBackendSummary(entry.datastores, storageClass.Parameters[preflightBackendDriverParameter])
		mounter := ""
		if backend == "cephfs" {
			normalized, err := normalizeSharedFilesystemMounter(storageClass.Parameters[storageClassParamCephFSMounter])
			if err != nil {
				mounter = strings.TrimSpace(storageClass.Parameters[storageClassParamCephFSMounter])
			} else {
				mounter = string(normalized)
			}
		}
		mode := string(volumeBindingMode(storageClass))
		allowExpansion := false
		if storageClass.AllowVolumeExpansion != nil {
			allowExpansion = *storageClass.AllowVolumeExpansion
		}
		summary := PreflightStorageClassSummary{
			Name:                 storageClass.Name,
			Pending:              entry.pending,
			Backend:              backend,
			Mounter:              mounter,
			VolumeBindingMode:    mode,
			AllowVolumeExpansion: allowExpansion,
			ValidationSupport:    entry.validationSupport(backend),
		}
		if entry.unsupportedPolicy {
			summary.Warnings = append(summary.Warnings, "unsupported datastore selection policy")
		}
		if entry.disjointTopology {
			summary.Warnings = append(summary.Warnings, "storage class topology does not match verified system datastores")
		}
		if opennebula.ValidateNoMixedSharedFilesystemCandidates(entry.datastores) != nil {
			summary.Warnings = append(summary.Warnings, "storage class mixes CephFS and disk datastores; use separate StorageClasses per backend")
		}
		if backend == "local" && volumeBindingMode(storageClass) != storagev1.VolumeBindingWaitForFirstConsumer {
			summary.Warnings = append(summary.Warnings, "local datastore should use WaitForFirstConsumer")
		}
		if !allowExpansion {
			summary.Warnings = append(summary.Warnings, "volume expansion disabled")
		}
		if backend == "cephfs" {
			if rawMounter := strings.TrimSpace(storageClass.Parameters[storageClassParamCephFSMounter]); rawMounter != "" {
				if _, err := normalizeSharedFilesystemMounter(rawMounter); err != nil {
					summary.Warnings = append(summary.Warnings, err.Error())
				}
			}
			if !hasCompleteCSISecretRef(storageClass.Parameters, preflightProvisionerSecretNameParameter, preflightProvisionerSecretNSParameter) {
				summary.Warnings = append(summary.Warnings, "cephfs provisioner secret refs incomplete")
			}
			if !hasCompleteCSISecretRef(storageClass.Parameters, preflightNodeStageSecretNameParameter, preflightNodeStageSecretNSParameter) {
				summary.Warnings = append(summary.Warnings, "cephfs node-stage secret refs incomplete")
			}
			if allowExpansion && !hasCompleteCSISecretRef(storageClass.Parameters, preflightControllerExpandSecretNameParameter, preflightControllerExpandSecretNSParameter) {
				summary.Warnings = append(summary.Warnings, "cephfs controller-expand secret refs incomplete")
			}
			if mounter == string(sharedFilesystemMounterKernel) && !loadFeatureGates(r.Config).CephFSKernelMounts {
				summary.Warnings = append(summary.Warnings, "cephfs kernel mounts requested but feature gate cephfsKernelMounts is disabled")
			}
		}
		summaries = append(summaries, summary)
	}
	return summaries
}

func anyCephFSKernelMounter(summaries []PreflightStorageClassSummary) bool {
	for _, summary := range summaries {
		if summary.Backend == "cephfs" && summary.Mounter == string(sharedFilesystemMounterKernel) {
			return true
		}
	}
	return false
}

func (r *PreflightRunner) validateCephFSKernelMounterRuntime(ctx context.Context) (string, error) {
	helperErr := r.requireBinary("mount.ceph")
	if helperErr != nil && !loadFeatureGates(r.Config).CephFSKernelMounts {
		return "", fmt.Errorf("%w; direct kernel mounts require cephfsKernelMounts=true", helperErr)
	}
	if err := sharedFilesystemKernelSupported(); err != nil {
		return "", err
	}
	if err := r.requireBinary("mount"); err != nil {
		return "", err
	}
	if helperErr == nil {
		return "kernel CephFS support and mount.ceph helper available", nil
	}
	// Probe the option parser once per audit without requiring CAP_SYS_ADMIN.
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	help, err := r.Exec.CommandContext(ctx, "mount", "-i", "--help").CombinedOutput()
	if err != nil || !strings.Contains(string(help), "--internal-only") {
		return "", fmt.Errorf("%w; direct kernel mounts require mount -i (--internal-only)", helperErr)
	}
	return "kernel CephFS support and direct mount -i available (cephfsKernelMounts=true)", nil
}

func (entry preflightStorageClass) validationSupport(backend string) string {
	datastore := entry.validationDatastore
	if backend == "cephfs" || (datastore != nil && datastore.Backend == "cephfs") || storageClassRequestsSharedFilesystem(entry.class.Parameters) {
		return "inventory-fio-disabled"
	}
	if entry.disjointTopology || entry.validationSettingsUnverified || datastore == nil || !entry.class.DeletionTimestamp.IsZero() ||
		volumeBindingMode(entry.class) != storagev1.VolumeBindingImmediate {
		return "unverified"
	}
	if datastore.Backend == "local" || datastore.Backend == "ceph" {
		return "manual"
	}
	return "unverified"
}

func storageClassBackendSummary(datastores []opennebula.Datastore, driverName string) string {
	if len(datastores) > 0 {
		backend := datastores[0].Backend
		for _, datastore := range datastores[1:] {
			if datastore.Backend != backend {
				return "mixed"
			}
		}
		if backend == "ceph" {
			return "ceph-rbd"
		}
		return backend
	}
	switch strings.ToLower(strings.TrimSpace(driverName)) {
	case "cephfs":
		return "cephfs"
	case "ceph", "rbd":
		return "ceph-rbd"
	}
	return "unknown"
}

func hasCompleteCSISecretRef(params map[string]string, nameKey, namespaceKey string) bool {
	return strings.TrimSpace(params[nameKey]) != "" && strings.TrimSpace(params[namespaceKey]) != ""
}

func normalizeLocalImmediateBindingPolicy(cfg config.CSIPluginConfig) string {
	value, ok := cfg.GetString(config.PreflightLocalImmediateBindingPolicyVar)
	if !ok {
		return "warn"
	}
	value = strings.ToLower(strings.TrimSpace(value))
	switch value {
	case "fail":
		return "fail"
	default:
		return "warn"
	}
}

func volumeBindingMode(storageClass storagev1.StorageClass) storagev1.VolumeBindingMode {
	if storageClass.VolumeBindingMode == nil {
		return storagev1.VolumeBindingImmediate
	}
	return *storageClass.VolumeBindingMode
}
