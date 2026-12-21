package controller

import (
	"context"
	"encoding/xml"
	"errors"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	datastoreSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/datastore"
	vmSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/vm"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
)

func TestSyncerStartRunsInitialAndPeriodicSyncLoops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var datastoreCalls atomic.Int32
	var nodeCalls atomic.Int32

	s := &Syncer{
		resyncDatastores: 5 * time.Millisecond,
		resyncNodes:      5 * time.Millisecond,
		syncDatastoresFn: func(context.Context) error {
			datastoreCalls.Add(1)
			if datastoreCalls.Load() >= 2 && nodeCalls.Load() >= 2 {
				cancel()
			}
			return nil
		},
		syncNodesFn: func(context.Context) error {
			nodeCalls.Add(1)
			if datastoreCalls.Load() >= 2 && nodeCalls.Load() >= 2 {
				cancel()
			}
			return nil
		},
	}

	done := make(chan error, 1)
	go func() {
		done <- s.Start(ctx)
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("expected sync loop to stop cleanly, got err=%v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for sync loop to stop")
	}

	if datastoreCalls.Load() < 2 {
		t.Fatalf("expected datastore sync to run at least twice, got %d", datastoreCalls.Load())
	}
	if nodeCalls.Load() < 2 {
		t.Fatalf("expected node sync to run at least twice, got %d", nodeCalls.Load())
	}
}

func TestSyncerStartContinuesAfterInitialSyncErrors(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var datastoreCalls atomic.Int32
	var nodeCalls atomic.Int32

	s := &Syncer{
		resyncDatastores: 5 * time.Millisecond,
		resyncNodes:      5 * time.Millisecond,
		syncDatastoresFn: func(context.Context) error {
			call := datastoreCalls.Add(1)
			if call == 1 {
				return context.DeadlineExceeded
			}
			if call >= 2 && nodeCalls.Load() >= 2 {
				cancel()
			}
			return nil
		},
		syncNodesFn: func(context.Context) error {
			call := nodeCalls.Add(1)
			if call == 1 {
				return context.DeadlineExceeded
			}
			if call >= 2 && datastoreCalls.Load() >= 2 {
				cancel()
			}
			return nil
		},
	}

	done := make(chan error, 1)
	go func() {
		done <- s.Start(ctx)
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("expected sync loop to stop cleanly, got err=%v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for sync loop to stop")
	}

	if datastoreCalls.Load() < 2 {
		t.Fatalf("expected datastore sync to continue after initial failure, got %d calls", datastoreCalls.Load())
	}
	if nodeCalls.Load() < 2 {
		t.Fatalf("expected node sync to continue after initial failure, got %d calls", nodeCalls.Load())
	}
}

func TestBuildDatastoreStatusEnabled(t *testing.T) {
	s := &Syncer{}
	item := inventoryv1alpha1.OpenNebulaDatastore{
		ObjectMeta: metav1.ObjectMeta{Name: "ds-111", Generation: 3},
		Spec: inventoryv1alpha1.OpenNebulaDatastoreSpec{
			DisplayName: "lvm_local_image",
			Enabled:     true,
			Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{
				OpenNebulaDatastoreID: ptr.To(111),
				ExpectedBackend:       "local",
				Allowed:               true,
			},
		},
	}
	ds := datastoreSchema.Datastore{
		ID:      111,
		Name:    "lvm_local_image",
		Type:    "IMAGE",
		TMMad:   "fs_lvm_ssh",
		DSMad:   "fs",
		TotalMB: 20 * 1024 * 1024,
		FreeMB:  12 * 1024 * 1024,
	}
	scs := []storagev1.StorageClass{{
		ObjectMeta: metav1.ObjectMeta{Name: "opennebula-default-rwo"},
		Parameters: map[string]string{"datastoreIDs": "111"},
	}}

	status := s.buildDatastoreStatus(item, ds, normalizeDatastore(ds, nil), nil, nil, scs, nil, nil)
	if status.Phase != inventoryv1alpha1.DatastorePhaseEnabled {
		t.Fatalf("expected phase %q, got %q", inventoryv1alpha1.DatastorePhaseEnabled, status.Phase)
	}
	if status.Health != inventoryv1alpha1.DatastoreHealthHealthy {
		t.Fatalf("expected health %q, got %q", inventoryv1alpha1.DatastoreHealthHealthy, status.Health)
	}
	if status.Name != "lvm_local_image" {
		t.Fatalf("expected name to be datastore name, got %q", status.Name)
	}
	if status.Type != "IMAGE" {
		t.Fatalf("expected type IMAGE, got %q", status.Type)
	}
	if status.Backend != "local" {
		t.Fatalf("expected backend local, got %q", status.Backend)
	}
	if status.StorageClassesDisplay != "opennebula-default-rwo" {
		t.Fatalf("unexpected storageClassesDisplay: %q", status.StorageClassesDisplay)
	}
	if status.CapacityDisplay != "12 TB / 20 TB (40%)" {
		t.Fatalf("unexpected capacityDisplay: %q", status.CapacityDisplay)
	}
}

func TestBuildDatastoreStatusAvailableDisabledAndUnavailable(t *testing.T) {
	s := &Syncer{}
	base := inventoryv1alpha1.OpenNebulaDatastore{
		ObjectMeta: metav1.ObjectMeta{Name: "ds-100", Generation: 1},
		Spec: inventoryv1alpha1.OpenNebulaDatastoreSpec{
			Enabled: true,
			Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{
				OpenNebulaDatastoreID: ptr.To(100),
				ExpectedBackend:       "local",
				Allowed:               true,
			},
		},
	}
	ds := datastoreSchema.Datastore{
		ID:      100,
		Name:    "default",
		Type:    "IMAGE",
		TMMad:   "ssh",
		TotalMB: 3 * 1024 * 1024,
		FreeMB:  3 * 1024 * 1024,
	}

	available := s.buildDatastoreStatus(base, ds, normalizeDatastore(ds, nil), nil, nil, nil, nil, nil)
	if available.Phase != inventoryv1alpha1.DatastorePhaseAvailable {
		t.Fatalf("expected available phase, got %q", available.Phase)
	}

	disabledItem := base.DeepCopy()
	disabledItem.Spec.Enabled = false
	disabled := s.buildDatastoreStatus(*disabledItem, ds, normalizeDatastore(ds, nil), nil, nil, []storagev1.StorageClass{{
		ObjectMeta: metav1.ObjectMeta{Name: "sc"},
		Parameters: map[string]string{"datastoreIDs": "100"},
	}}, nil, nil)
	if disabled.Phase != inventoryv1alpha1.DatastorePhaseDisabled {
		t.Fatalf("expected disabled phase, got %q", disabled.Phase)
	}

	maintenanceItem := base.DeepCopy()
	maintenanceItem.Spec.MaintenanceMode = true
	maintenanceItem.Spec.MaintenanceMessage = "operator drain"
	maintenance := s.buildDatastoreStatus(*maintenanceItem, ds, normalizeDatastore(ds, nil), nil, nil, []storagev1.StorageClass{{
		ObjectMeta: metav1.ObjectMeta{Name: "sc"},
		Parameters: map[string]string{"datastoreIDs": "100"},
	}}, nil, nil)
	if maintenance.Phase != inventoryv1alpha1.DatastorePhaseDisabled {
		t.Fatalf("expected maintenance datastore to be disabled, got %q", maintenance.Phase)
	}
	if !maintenance.ReferencedByStorageClass || maintenance.ReferenceCount != 1 {
		t.Fatalf("expected maintenance datastore reference count to be tracked, got referenced=%t count=%d", maintenance.ReferencedByStorageClass, maintenance.ReferenceCount)
	}

	unavailableItem := base.DeepCopy()
	unavailableItem.Spec.Discovery.ExpectedBackend = "ceph-rbd"
	unavailable := s.buildDatastoreStatus(*unavailableItem, ds, normalizeDatastore(ds, nil), nil, nil, nil, nil, nil)
	if unavailable.Phase != inventoryv1alpha1.DatastorePhaseUnavailable {
		t.Fatalf("expected unavailable phase, got %q", unavailable.Phase)
	}
	if unavailable.Health != inventoryv1alpha1.DatastoreHealthBackendMismatch {
		t.Fatalf("expected backend mismatch health, got %q", unavailable.Health)
	}
}

func TestBuildDatastoreStatusStorageClassDetails(t *testing.T) {
	s := &Syncer{}
	item := inventoryv1alpha1.OpenNebulaDatastore{
		ObjectMeta: metav1.ObjectMeta{Name: "ds-111", Generation: 1},
		Spec: inventoryv1alpha1.OpenNebulaDatastoreSpec{
			Enabled: true,
			Validation: inventoryv1alpha1.OpenNebulaDatastoreValidationSpec{
				Mode: inventoryv1alpha1.DatastoreValidationModeManual,
			},
			Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{
				OpenNebulaDatastoreID: ptr.To(111),
				ExpectedBackend:       "local",
				Allowed:               true,
			},
		},
	}
	ds := datastoreSchema.Datastore{
		ID:      111,
		Name:    "lvm_local_image",
		Type:    "IMAGE",
		TMMad:   "fs_lvm_ssh",
		DSMad:   "fs",
		TotalMB: 1024,
		FreeMB:  512,
	}
	immediate := storagev1.VolumeBindingImmediate
	status := s.buildDatastoreStatus(item, ds, normalizeDatastore(ds, []int{104}), nil, nil, []storagev1.StorageClass{{
		ObjectMeta:           metav1.ObjectMeta{Name: "opennebula-local"},
		Parameters:           map[string]string{"datastoreIDs": "111"},
		VolumeBindingMode:    &immediate,
		AllowVolumeExpansion: boolPtr(false),
	}}, nil, nil)
	if len(status.StorageClassDetails) != 1 {
		t.Fatalf("expected one storage class detail, got %d", len(status.StorageClassDetails))
	}
	if len(status.StorageClassDetails[0].Warnings) < 2 {
		t.Fatalf("expected storage class warnings to be populated, got %#v", status.StorageClassDetails[0].Warnings)
	}
}

func TestBuildStorageClassDetailsDetectsBackendMismatch(t *testing.T) {
	ds := opennebula.Datastore{ID: 111, Name: "local-a", Backend: "local"}
	details := buildStorageClassDetails([]storagev1.StorageClass{{
		ObjectMeta: metav1.ObjectMeta{Name: "cephfs-on-local"},
		Parameters: map[string]string{
			"datastoreIDs":                   "111",
			"sharedFilesystemSubvolumeGroup": "csi",
		},
	}}, ds)

	if len(details) != 1 {
		t.Fatalf("expected one storage class detail, got %d", len(details))
	}
	if details[0].BackendCompatible {
		t.Fatalf("expected backend compatibility to be false, got %#v", details[0])
	}
	if len(details[0].Warnings) == 0 || details[0].Warnings[len(details[0].Warnings)-1] != "storage class backend does not match datastore backend" {
		t.Fatalf("expected backend mismatch warning, got %#v", details[0].Warnings)
	}
}

func TestBuildStorageClassDetailsCephFSUsesStandardSecretRefs(t *testing.T) {
	ds := opennebula.Datastore{ID: 300, Name: "cephfs-a", Backend: "cephfs"}
	allowExpansion := true
	details := buildStorageClassDetails([]storagev1.StorageClass{{
		ObjectMeta: metav1.ObjectMeta{Name: "cephfs"},
		Parameters: map[string]string{
			"datastoreIDs":                                          "300",
			"sharedFilesystemSubvolumeGroup":                        "csi",
			"csi.storage.k8s.io/provisioner-secret-name":            "cephfs-provisioner",
			"csi.storage.k8s.io/provisioner-secret-namespace":       "kube-system",
			"csi.storage.k8s.io/node-stage-secret-name":             "cephfs-node-stage",
			"csi.storage.k8s.io/node-stage-secret-namespace":        "kube-system",
			"csi.storage.k8s.io/controller-expand-secret-name":      "cephfs-provisioner",
			"csi.storage.k8s.io/controller-expand-secret-namespace": "kube-system",
		},
		AllowVolumeExpansion: &allowExpansion,
	}}, ds)

	if len(details) != 1 {
		t.Fatalf("expected one storage class detail, got %d", len(details))
	}
	for _, warning := range details[0].Warnings {
		if strings.Contains(warning, "secret references are incomplete") {
			t.Fatalf("expected complete standard secret refs to suppress cephfs warnings, got %#v", details[0].Warnings)
		}
	}
}

func TestNormalizeDatastoreTypeAndBackend(t *testing.T) {
	ds := datastoreSchema.Datastore{
		ID:      104,
		Name:    "one-csi-cephfs",
		Type:    "2",
		TMMad:   "ssh",
		DSMad:   "fs",
		TotalMB: 1024,
		FreeMB:  512,
	}
	ds.Template.AddPair(sharedBackendAttr, "cephfs")

	status := (&Syncer{}).buildDatastoreStatus(
		inventoryv1alpha1.OpenNebulaDatastore{
			ObjectMeta: metav1.ObjectMeta{Name: "ds-104", Generation: 1},
			Spec: inventoryv1alpha1.OpenNebulaDatastoreSpec{
				Enabled: true,
				Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{
					OpenNebulaDatastoreID: ptr.To(104),
					ExpectedBackend:       "cephfs",
					Allowed:               true,
				},
			},
		},
		ds,
		normalizeDatastore(ds, nil),
		nil,
		nil,
		nil,
		nil,
		nil,
	)
	if status.Type != string(datastoreSchema.File) {
		t.Fatalf("expected datastore type %q, got %q", datastoreSchema.File, status.Type)
	}
	if status.Backend != "cephfs" {
		t.Fatalf("expected datastore backend cephfs, got %q", status.Backend)
	}
}

func TestValidationMetricsDisplayAndCapacityFallback(t *testing.T) {
	read := int64(12000)
	write := int64(8000)
	p99 := int64(4000)
	status := inventoryv1alpha1.OpenNebulaDatastoreValidationStatus{
		Phase: inventoryv1alpha1.ValidationPhaseSucceeded,
		Result: inventoryv1alpha1.ValidationResult{
			ReadIops:         &read,
			WriteIops:        &write,
			LatencyP99Micros: &p99,
		},
	}
	if got := validationMetricsDisplay(inventoryv1alpha1.OpenNebulaDatastoreStatus{Validation: status}); got != "R:12k W:8k p99:4ms" {
		t.Fatalf("unexpected metrics display: %q", got)
	}
	if got := validationMetricsDisplay(inventoryv1alpha1.OpenNebulaDatastoreStatus{}); got != "-" {
		t.Fatalf("expected empty validation display to be '-', got %q", got)
	}
	if got := formatCapacityDisplay(0, 0); got != unknownCapacityDisplay {
		t.Fatalf("expected unknown capacity display, got %q", got)
	}
	if got := formatCapacityDisplay(93*1024*1024*1024, 3*1024*1024*1024*1024); got != "93 GB / 3 TB (97%)" {
		t.Fatalf("unexpected capacity display for 93GB/3TB: %q", got)
	}
}

func TestBuildDatastoreStatusPrefersLatestBenchmarkMetrics(t *testing.T) {
	s := &Syncer{}
	item := inventoryv1alpha1.OpenNebulaDatastore{
		ObjectMeta: metav1.ObjectMeta{Name: "ds-111", Generation: 1},
		Spec: inventoryv1alpha1.OpenNebulaDatastoreSpec{
			Enabled: true,
			Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{
				OpenNebulaDatastoreID: ptr.To(111),
				ExpectedBackend:       "local",
				Allowed:               true,
			},
			Validation: inventoryv1alpha1.OpenNebulaDatastoreValidationSpec{
				Mode: inventoryv1alpha1.DatastoreValidationModeManual,
			},
		},
		Status: inventoryv1alpha1.OpenNebulaDatastoreStatus{
			Validation: inventoryv1alpha1.OpenNebulaDatastoreValidationStatus{
				Phase: inventoryv1alpha1.ValidationPhaseSucceeded,
				Result: inventoryv1alpha1.ValidationResult{
					ReadIops: int64PtrTest(1000),
				},
			},
		},
	}
	ds := datastoreSchema.Datastore{ID: 111, Name: "default", Type: "IMAGE", TMMad: "ssh", TotalMB: 1024, FreeMB: 512}
	benchmark := &latestBenchmarkResult{
		RunName: "ds-111-20260326",
		Status: inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{
			Phase:   inventoryv1alpha1.ValidationPhaseSucceeded,
			Summary: "R:12k W:8k first-job read p99:4ms",
			Result: inventoryv1alpha1.ValidationResult{
				ReadIops:         int64PtrTest(12000),
				WriteIops:        int64PtrTest(8000),
				LatencyP99Micros: int64PtrTest(4000),
			},
		},
	}
	status := s.buildDatastoreStatus(item, ds, normalizeDatastore(ds, nil), nil, nil, nil, nil, benchmark)
	if status.MetricsDisplay != "R:12k W:8k first-job read p99:4ms" {
		t.Fatalf("expected benchmark metrics display to win, got %q", status.MetricsDisplay)
	}
	for _, scenario := range []struct {
		summary string
		want    string
		p99     *int64
	}{
		{"R:- W:8k p99:0µs", "R:- W:8k p99:0µs", int64PtrTest(0)},
		{"R:- W:8k first-job read p99:-", "R:- W:8k first-job read p99:-", nil},
		{"-", "R:- W:8k p99:4ms", int64PtrTest(4000)},
		{"R:- W:8k first-job read p99:0µs", "R:- W:8k p99:4ms", int64PtrTest(4000)},
		{"arbitrary summary", "R:- W:8k p99:4ms", int64PtrTest(4000)},
	} {
		result := inventoryv1alpha1.ValidationResult{WriteIops: int64PtrTest(8000), LatencyP99Micros: scenario.p99}
		item.Status.Validation.Result = result
		item.Status.LastValidationSummary = scenario.summary
		benchmark.Status.Result = result
		benchmark.Status.Summary = scenario.summary
		manual := s.buildDatastoreStatus(item, ds, normalizeDatastore(ds, nil), nil, nil, nil, nil, nil)
		require.Equal(t, scenario.want, manual.MetricsDisplay)
		require.Equal(t, scenario.want, manual.LastValidationSummary)
		withBenchmark := s.buildDatastoreStatus(item, ds, normalizeDatastore(ds, nil), nil, nil, nil, nil, benchmark)
		require.Equal(t, scenario.want, withBenchmark.MetricsDisplay)
		require.Equal(t, scenario.want, meta.FindStatusCondition(withBenchmark.Conditions, "RecentBenchmarkSucceeded").Message)
	}

}

func TestBenchmarkHelpers(t *testing.T) {
	scs := []storagev1.StorageClass{
		{ObjectMeta: metav1.ObjectMeta{Name: "b"}, Provisioner: "csi.opennebula.io", Parameters: map[string]string{"datastoreIDs": "111"}},
		{ObjectMeta: metav1.ObjectMeta{Name: "a"}, Provisioner: "csi.opennebula.io", Parameters: map[string]string{"datastoreIDs": "111"}},
		{ObjectMeta: metav1.ObjectMeta{Name: "0-multi"}, Provisioner: "csi.opennebula.io", Parameters: map[string]string{"datastoreIDs": "111,222"}},
	}
	datastore := opennebula.Datastore{ID: 111, Type: "local", CompatibleSystemDatastores: []int{104}}
	if got := (&Syncer{}).defaultBenchmarkStorageClass(scs, datastore); got == nil || got.Name != "a" {
		t.Fatalf("expected sorted default storage class, got %+v", got)
	}
	run := inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
		ObjectMeta: metav1.ObjectMeta{Name: "ds-111-20260326", Generation: 7},
		Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(111)},
	}
	if got := inventoryv1alpha1.BenchmarkResourceName(benchmarkJobPrefix, run); got == inventoryv1alpha1.BenchmarkResourceName(benchmarkJobPrefix, inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
		ObjectMeta: metav1.ObjectMeta{Name: "ds-111-20260326", Generation: 8},
		Spec:       inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{DatastoreID: ptr.To(111)},
	}) {
		t.Fatalf("expected benchmark resource names to vary by generation")
	}
}

func TestResolveBenchmarkRunDefaultsCephFSAccessModesAndDeadline(t *testing.T) {
	s := &Syncer{defaultValidationImage: "ghcr.io/sparkaiur/fio:latest"}
	item := inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
		ObjectMeta: metav1.ObjectMeta{Name: "bench", Generation: 2},
		Spec: inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{
			DatastoreID: ptr.To(300),
		},
	}
	resolved := s.resolveBenchmarkRun(item, "cephfs")
	if len(resolved.Spec.AccessModes) != 1 || resolved.Spec.AccessModes[0] != corev1.ReadWriteMany {
		t.Fatalf("expected cephfs default benchmark access mode RWX, got %#v", resolved.Spec.AccessModes)
	}
	if resolved.Spec.ActiveDeadlineSeconds == nil || *resolved.Spec.ActiveDeadlineSeconds != defaultValidationActiveDeadlineSeconds {
		t.Fatalf("expected default benchmark activeDeadlineSeconds=%d, got %#v", defaultValidationActiveDeadlineSeconds, resolved.Spec.ActiveDeadlineSeconds)
	}
	if resolved.Spec.Image != "ghcr.io/sparkaiur/fio:latest" {
		t.Fatalf("expected default validation image to be injected, got %q", resolved.Spec.Image)
	}
}

func TestResolveBenchmarkRunAppliesRWXContentionProfile(t *testing.T) {
	s := &Syncer{}
	item := inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
		ObjectMeta: metav1.ObjectMeta{Name: "bench", Generation: 2},
		Spec: inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{
			DatastoreID: ptr.To(300),
			Profile:     "rwx-contention",
		},
	}
	resolved := s.resolveBenchmarkRun(item, "cephfs")
	if len(resolved.Spec.AccessModes) != 1 || resolved.Spec.AccessModes[0] != corev1.ReadWriteMany {
		t.Fatalf("expected RWX profile access mode, got %#v", resolved.Spec.AccessModes)
	}
	if strings.TrimSpace(resolved.Spec.Size) == "" || len(resolved.Spec.FioArgs) == 0 {
		t.Fatalf("expected profile defaults to populate size and fio args, got size=%q args=%#v", resolved.Spec.Size, resolved.Spec.FioArgs)
	}
}

func TestBenchmarkThresholdFailure(t *testing.T) {
	readIops := int64(10)
	minReadIops := int64(20)
	message := benchmarkThresholdFailure(inventoryv1alpha1.ValidationResult{ReadIops: &readIops}, nil, inventoryv1alpha1.BenchmarkThresholds{MinReadIops: &minReadIops})
	if !strings.Contains(message, "read IOPS below threshold") {
		t.Fatalf("expected read threshold failure, got %q", message)
	}
}

func TestBuildBenchmarkPVCRejectsUnsupportedAccessMode(t *testing.T) {
	s := &Syncer{}
	run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
		Spec: inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{
			DatastoreID: ptr.To(111),
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOncePod},
		},
	}
	pvc, err := s.buildBenchmarkPVC(run, "local", "pvc")
	require.ErrorContains(t, err, "unsupported PVC access mode \"ReadWriteOncePod\"")
	require.Nil(t, pvc)
}

func TestValidationFIOCanonicalTuning(t *testing.T) {
	_, args, err := validationFIOInvocation([]string{
		"--name", "smoke", "--iodepth=8", "--runtime", "15", "--time_based",
		"--size", "1Gi", "--direct", "0", "--filename=/data/validation.bin",
	})
	require.NoError(t, err)
	require.Equal(t, []string{
		"--name=smoke", "--bs=4k", "--direct=0", "--iodepth=8", "--runtime=15",
		"--rw=randrw", "--size=1Gi", "--time_based=1",
	}, args[2:])

	for _, profile := range []string{"smoke", "latency", "throughput", "metadata", "rwx-contention"} {
		t.Run(profile, func(t *testing.T) {
			run := inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{Spec: inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{Profile: profile}}
			applyBenchmarkFIOProfileDefaults(&run)
			job, err := (&Syncer{}).buildBenchmarkJob(&run, "bench", "bench-claim")
			require.NoError(t, err)
			args := job.Spec.Template.Spec.Containers[0].Args[2:]
			switch profile {
			case "smoke":
				require.Contains(t, args, "--runtime=30")
			case "latency":
				require.Contains(t, args, "--iodepth=1")
			case "throughput":
				require.Contains(t, args, "--bs=1M")
			case "metadata":
				require.Contains(t, args, "--nrfiles=1024")
			case "rwx-contention":
				require.Contains(t, args, "--size=512Mi")
			}
		})
	}
}

func TestParseFIOResultSkipsLeadingNoise(t *testing.T) {
	payload := []byte("note: queue depth will be capped at 1\n{\"jobs\":[{\"read\":{\"iops\":12000,\"bw_bytes\":4096,\"clat_ns\":{\"percentile\":{\"50.000000\":4000000,\"99.000000\":5000000}}},\"write\":{\"iops\":8000,\"bw_bytes\":2048,\"clat_ns\":{\"percentile\":{\"99.000000\":6000000}}}}]}")
	result, worstP99, err := parseFIOResult(payload)
	if err != nil {
		t.Fatalf("expected fio payload with warning prefix to parse, got %v", err)
	}
	if result.ReadIops == nil || *result.ReadIops != 12000 {
		t.Fatalf("unexpected read iops: %#v", result.ReadIops)
	}
	if result.WriteIops == nil || *result.WriteIops != 8000 {
		t.Fatalf("unexpected write iops: %#v", result.WriteIops)
	}
	require.Equal(t, ptr.To(int64(4000)), result.LatencyP50Micros)
	require.Equal(t, ptr.To(int64(5000)), result.LatencyP99Micros)
	require.Equal(t, ptr.To(float64(6000000)), worstP99)
}

func TestParseFIOResultPreservesFirstReportForSequentialPhases(t *testing.T) {
	payload := []byte(`{"jobs":[{"jobname":"phase-1","read":{"iops":60,"bw_bytes":4096,"clat_ns":{"percentile":{"99.000000":6000}}}},{"jobname":"phase-2","job options":{"stonewall":"1"},"read":{"iops":60,"bw_bytes":4096,"clat_ns":{"percentile":{"99.000000":9000}}}}]}`)
	result, worstP99, err := parseFIOResult(payload)
	require.NoError(t, err)
	require.Equal(t, ptr.To(int64(60)), result.ReadIops)
	require.Equal(t, ptr.To(int64(4096)), result.ReadBwBytes)
	require.Equal(t, ptr.To(int64(6)), result.LatencyP99Micros)
	require.Equal(t, ptr.To(float64(9000)), worstP99)
	require.Contains(t, benchmarkThresholdFailure(result, worstP99, inventoryv1alpha1.BenchmarkThresholds{MinReadIops: ptr.To(int64(100))}), "read IOPS below threshold")
}

func TestBuildDatastoreStatusCountsPVCsAndClaims(t *testing.T) {
	s := &Syncer{}
	item := inventoryv1alpha1.OpenNebulaDatastore{
		ObjectMeta: metav1.ObjectMeta{Name: "ds-111", Generation: 1},
		Spec: inventoryv1alpha1.OpenNebulaDatastoreSpec{
			Enabled: true,
			Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{
				OpenNebulaDatastoreID: ptr.To(111),
				Allowed:               true,
			},
		},
	}
	ds := datastoreSchema.Datastore{
		ID:      111,
		Name:    "lvm_local_image",
		Type:    "IMAGE",
		TMMad:   "ssh",
		TotalMB: 1024,
		FreeMB:  512,
	}
	pv := corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "pv-a",
			Annotations: map[string]string{annotationDatastoreID: "111"},
		},
		Spec: corev1.PersistentVolumeSpec{
			StorageClassName: "sc-a",
			Capacity:         corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("2Gi")},
			ClaimRef: &corev1.ObjectReference{
				Namespace: "db",
				Name:      "claim-a",
				UID:       "uid-a",
			},
		},
	}
	pvc := corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "db", Name: "claim-a"},
		Spec: corev1.PersistentVolumeClaimSpec{
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			},
		},
	}

	status := s.buildDatastoreStatus(item, ds, normalizeDatastore(ds, nil), []corev1.PersistentVolume{pv}, map[string]corev1.PersistentVolumeClaim{"db/claim-a": pvc}, nil, nil, nil)
	if status.Usage.BoundPVCCount != 1 {
		t.Fatalf("expected 1 bound PVC, got %d", status.Usage.BoundPVCCount)
	}
	if status.Capacity.ProvisionedPVBytes == 0 || status.Capacity.RequestedPVCBytes == 0 {
		t.Fatalf("expected non-zero provisioned/requested bytes, got pv=%d pvc=%d", status.Capacity.ProvisionedPVBytes, status.Capacity.RequestedPVCBytes)
	}
	if len(status.Usage.BoundClaims) != 1 || status.Usage.BoundClaims[0].Name != "claim-a" {
		t.Fatalf("unexpected bound claims: %#v", status.Usage.BoundClaims)
	}
}

func TestNodeDisplayState(t *testing.T) {
	if got := nodeDisplayState(true, false, true); got != "Ready" {
		t.Fatalf("expected Ready, got %q", got)
	}
	if got := nodeDisplayState(true, true, false); got != "HotplugCooldown" {
		t.Fatalf("expected HotplugCooldown, got %q", got)
	}
	if got := nodeDisplayState(true, false, false); got != "VMNotReady" {
		t.Fatalf("expected VMNotReady, got %q", got)
	}
}

func TestRecordNodeVolumeAttachmentStatusSeparatesPressureFromAttachedStorage(t *testing.T) {
	pvAttached := "pv-attached"
	pvFailed := "pv-failed"
	pvByName := map[string]corev1.PersistentVolume{
		pvAttached: {
			Spec: corev1.PersistentVolumeSpec{
				ClaimRef: &corev1.ObjectReference{Namespace: "monitoring", Name: "prometheus-db"},
				PersistentVolumeSource: corev1.PersistentVolumeSource{
					CSI: &corev1.CSIPersistentVolumeSource{
						VolumeHandle: "pvc-attached",
					},
				},
			},
		},
		pvFailed: {
			Spec: corev1.PersistentVolumeSpec{
				ClaimRef: &corev1.ObjectReference{Namespace: "monitoring", Name: "prometheus-pending-db"},
				PersistentVolumeSource: corev1.PersistentVolumeSource{
					CSI: &corev1.CSIPersistentVolumeSource{
						VolumeHandle: "pvc-failed",
					},
				},
			},
		},
	}

	status := inventoryv1alpha1.OpenNebulaNodeStatus{}
	recordNodeVolumeAttachmentStatus(&status, storagev1.VolumeAttachment{
		Spec: storagev1.VolumeAttachmentSpec{
			Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: &pvFailed},
		},
		Status: storagev1.VolumeAttachmentStatus{Attached: false},
	}, pvByName, nil)

	if status.ActiveHotplugPressure != 1 {
		t.Fatalf("expected failed VolumeAttachment to count as hotplug pressure, got %d", status.ActiveHotplugPressure)
	}
	if status.Storage.AttachedVolumeCount != 0 || len(status.Storage.AttachedVolumeIDs) != 0 || len(status.Storage.AttachedPersistentDisks) != 0 {
		t.Fatalf("expected failed VolumeAttachment not to report attached storage, got storage=%#v", status.Storage)
	}

	recordNodeVolumeAttachmentStatus(&status, storagev1.VolumeAttachment{
		Spec: storagev1.VolumeAttachmentSpec{
			Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: &pvAttached},
		},
		Status: storagev1.VolumeAttachmentStatus{Attached: true},
	}, pvByName, nil)

	if status.ActiveHotplugPressure != 2 {
		t.Fatalf("expected both VolumeAttachments to count as hotplug pressure, got %d", status.ActiveHotplugPressure)
	}
	if status.Storage.AttachedVolumeCount != 1 {
		t.Fatalf("expected only attached VolumeAttachment to count as attached storage, got %d", status.Storage.AttachedVolumeCount)
	}
	if len(status.Storage.AttachedVolumeIDs) != 1 || status.Storage.AttachedVolumeIDs[0] != "pvc-attached" {
		t.Fatalf("unexpected attached volume IDs: %#v", status.Storage.AttachedVolumeIDs)
	}
	if len(status.Storage.AttachedPersistentDisks) != 1 {
		t.Fatalf("expected one attached disk summary, got %#v", status.Storage.AttachedPersistentDisks)
	}
	summary := status.Storage.AttachedPersistentDisks[0]
	if summary.VolumeHandle != "pvc-attached" || summary.ClaimNamespace != "monitoring" || summary.ClaimName != "prometheus-db" {
		t.Fatalf("unexpected attached disk summary: %#v", summary)
	}
}

func TestSelectedDatastoreFromPVReadsProvisionedAttributes(t *testing.T) {
	pv := corev1.PersistentVolume{
		Spec: corev1.PersistentVolumeSpec{PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{
			Driver: "csi.opennebula.io", VolumeHandle: "volume",
			VolumeAttributes: map[string]string{annotationDatastoreID: "0", annotationDatastoreName: "default"},
		}}},
	}
	id, name, ok := selectedDatastoreFromPV(pv)
	if !ok || id != 0 || name != "default" {
		t.Fatalf("expected selected datastore 0/default, got id=%d name=%q ok=%v", id, name, ok)
	}
	pv.Annotations = map[string]string{annotationDatastoreID: "130"}
	if _, _, ok := selectedDatastoreFromPV(pv); ok {
		t.Fatal("expected contradictory datastore identity to be refused")
	}
}

func TestBenchmarkOpenNebulaNodeBlockedForHotplugRisk(t *testing.T) {
	node := inventoryv1alpha1.OpenNebulaNode{
		ObjectMeta: metav1.ObjectMeta{Name: "hplbravow01"},
		Status: inventoryv1alpha1.OpenNebulaNodeStatus{
			Phase:        inventoryv1alpha1.NodePhaseReady,
			DisplayState: "HotplugStuck",
			Hotplug: inventoryv1alpha1.OpenNebulaNodeHotplugStatus{
				Ready: true,
				Diagnosis: inventoryv1alpha1.OpenNebulaNodeHotplugDiagnosisStatus{
					Classification: opennebula.HotplugClassificationStuck,
					Message:        "VM remained in HOTPLUG",
				},
			},
		},
	}
	blocked, message := benchmarkOpenNebulaNodeBlocked(node)
	if !blocked || !strings.Contains(message, "HotplugStuck") {
		t.Fatalf("expected hotplug-stuck node to block benchmark, blocked=%v message=%q", blocked, message)
	}
}

func TestBenchmarkNodeDeviceReportBlocksRuntimeMissing(t *testing.T) {
	report := benchmarkNodeDeviceReport{
		Node:            "hplbravow01",
		VolumeID:        "pvc-test",
		FailureClass:    "runtime_attachment_missing",
		AttachmentState: "runtime_unconfirmed",
		Attempts:        2,
	}
	if !benchmarkNodeDeviceReportBlocks(report) {
		t.Fatal("expected unresolved runtime-missing device report to block pinned benchmark")
	}
	report.ConfirmationState = "confirmed_by_node"
	if benchmarkNodeDeviceReportBlocks(report) {
		t.Fatal("expected confirmed device report not to block pinned benchmark")
	}
}

func TestSyncNodeTopologyLabelPatchesSystemDatastore(t *testing.T) {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "node-uid", ResourceVersion: "1", Labels: map[string]string{corev1.LabelHostname: "node-a"}}}
	s := &Syncer{kube: fake.NewSimpleClientset(node)}

	if _, err := s.syncNodeTopologyLabel(context.Background(), *node, ptr.To(104)); err != nil {
		t.Fatalf("syncNodeTopologyLabel failed: %v", err)
	}
	updated, err := s.kube.CoreV1().Nodes().Get(context.Background(), "node-a", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to get patched node: %v", err)
	}
	if got := updated.Labels[topologySystemDSLabel]; got != "104" {
		t.Fatalf("expected topology system datastore label 104, got %q", got)
	}
}

func TestSyncNodeTopologyLabelPreservesReplacementAndOperatorLabels(t *testing.T) {
	ctx := context.Background()
	observed := corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name: "node-a", UID: "old-node", ResourceVersion: "1",
		Labels:      map[string]string{topologySystemDSLabel: "0"},
		Annotations: map[string]string{nodeTopologyOwnerAnnotation: "0"},
	}}
	replacement := observed.DeepCopy()
	replacement.UID = "new-node"
	replacement.Annotations = nil
	s := &Syncer{kube: fake.NewSimpleClientset(replacement)}
	if _, err := s.syncNodeTopologyLabel(ctx, observed, nil); err == nil {
		t.Fatal("expected stale node observation to fail")
	}
	if _, err := s.syncNodeTopologyLabel(ctx, *replacement, nil); err != nil {
		t.Fatal(err)
	}
	current, err := s.kube.CoreV1().Nodes().Get(ctx, observed.Name, metav1.GetOptions{})
	if err != nil || current.Labels[topologySystemDSLabel] != "0" {
		t.Fatalf("expected replacement's operator label to survive: %v, %v", current, err)
	}
}

func TestSyncNodeTopologyLabelRetainsConflictWithoutProviderEvidence(t *testing.T) {
	ctx := context.Background()
	key := inventoryv1alpha1.NodeSystemDatastoreConflictLabel
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name: "node-a", UID: "node-uid", ResourceVersion: "1",
		Labels: map[string]string{topologySystemDSLabel: "104", key: "false"},
	}}
	s := &Syncer{kube: fake.NewSimpleClientset(node)}
	observed, err := s.syncNodeTopologyLabel(ctx, *node, nil)
	require.NoError(t, err)
	require.Equal(t, node.Labels, observed.Labels)
	live, err := s.kube.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, node.Labels, live.Labels)
}

func TestPersistentDiskIDFromVMMatchesImageName(t *testing.T) {
	require.Zero(t, persistentDiskIDFromVM(nil, "pvc-uid-123"))

	rawVM := `<VM><ID>10</ID><NAME>node-a</NAME><TEMPLATE>` +
		`<DISK><DISK_ID>0</DISK_ID><IMAGE>os-image</IMAGE><IMAGE_ID>5</IMAGE_ID></DISK>` +
		`<DISK><DISK_ID>1</DISK_ID><IMAGE> pvc-uid-123 </IMAGE><IMAGE_ID>42</IMAGE_ID></DISK>` +
		`</TEMPLATE></VM>`
	var vm vmSchema.VM
	require.NoError(t, xml.Unmarshal([]byte(rawVM), &vm))

	require.Equal(t, 42, persistentDiskIDFromVM(&vm, "pvc-uid-123"))
	require.Equal(t, 0, persistentDiskIDFromVM(&vm, "pvc-missing"))
	require.Equal(t, 0, persistentDiskIDFromVM(&vm, ""))
}

func TestSyncerBoundedTicksAndHealthzFreshness(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	var dsDeadline, nodeDeadline bool
	s := &Syncer{
		resyncDatastores: 60 * time.Second,
		resyncNodes:      30 * time.Second,
		syncTimeout:      45 * time.Second,
		nowFn:            func() time.Time { return now },
		syncDatastoresFn: func(ctx context.Context) error {
			var deadline time.Time
			deadline, dsDeadline = ctx.Deadline()
			require.InDelta(t, 45, time.Until(deadline).Seconds(), 1)
			return nil
		},
		syncNodesFn: func(ctx context.Context) error {
			var deadline time.Time
			deadline, nodeDeadline = ctx.Deadline()
			require.InDelta(t, 27, time.Until(deadline).Seconds(), 1)
			return nil
		},
	}

	require.NoError(t, s.CheckHealthz(nil), "healthz must pass before Start")

	s.markStarted()
	require.NoError(t, s.CheckHealthz(nil), "healthz must pass during startup grace before first sync")

	require.NoError(t, s.syncDatastoresOnce(context.Background()))
	require.NoError(t, s.syncNodesOnce(context.Background()))
	require.True(t, dsDeadline, "syncDatastoresOnce must bound tick context with deadline")
	require.True(t, nodeDeadline, "syncNodesOnce must bound tick context with deadline")
	require.NoError(t, s.CheckHealthz(nil))

	now = now.Add(100 * time.Second)
	require.ErrorContains(t, s.CheckHealthz(nil), "node inventory sync is stale")

	require.NoError(t, s.syncNodesOnce(context.Background()))
	require.NoError(t, s.CheckHealthz(nil))

	now = now.Add(85 * time.Second)
	require.ErrorContains(t, s.CheckHealthz(nil), "datastore inventory sync is stale")
}

func boolPtr(value bool) *bool {
	return &value
}

func int64PtrTest(value int64) *int64 {
	return &value
}

func TestInventoryElectionStartup(t *testing.T) {
	for _, tc := range []struct{ lease, renew, retry, want string }{
		{"21", "20", "19", "renewDeadline"},
		{"45", "12", "10", "renewDeadline"},
		{"30", "30", "10", "leaseDuration"},
		{"29", "30", "10", "leaseDuration"},
		{"45", "30", "0", "RETRY_PERIOD_SECONDS"},
		{"bad", "30", "10", "LEASE_DURATION_SECONDS"},
		{"45", "30", "10", ""},
		{"21", "20", "16", ""},
	} {
		t.Run(tc.lease+"-"+tc.renew+"-"+tc.retry, func(t *testing.T) {
			t.Setenv("ONE_CSI_INVENTORY_LEADER_ELECTION_LEASE_DURATION_SECONDS", tc.lease)
			t.Setenv("ONE_CSI_INVENTORY_LEADER_ELECTION_RENEW_DEADLINE_SECONDS", tc.renew)
			t.Setenv("ONE_CSI_INVENTORY_LEADER_ELECTION_RETRY_PERIOD_SECONDS", tc.retry)
			cfg := config.LoadConfiguration()
			if tc.want != "" {
				require.ErrorContains(t, Run(t.Context(), cfg, Options{}), tc.want)
				return
			}
			_, err := inventoryElectionDurations(cfg)
			require.NoError(t, err)
		})
	}
}

func TestDatastoreSyncDebouncesTransientFailures(t *testing.T) {
	transient := errors.New("GOCA client error [REQUEST_HTTP]: lookup one: i/o timeout")
	permanent := errors.New("authentication failed")
	var result error
	var captures []error
	s := &Syncer{
		syncDatastoresFn:      func(context.Context) error { return result },
		captureDatastoreError: func(_ context.Context, err error) { captures = append(captures, err) },
	}
	for i, tc := range []struct {
		err   error
		count int
	}{
		{transient, 0}, {nil, 0}, {transient, 0}, {context.DeadlineExceeded, 1}, {transient, 2},
		{permanent, 3}, {transient, 3}, {errors.Join(transient, permanent), 4},
		{transient, 4}, {context.Canceled, 4}, {transient, 4}, {nil, 4},
	} {
		result = tc.err
		require.ErrorIs(t, s.syncDatastoresOnce(t.Context()), result)
		require.Len(t, captures, tc.count, "tick %d", i)
		if i == 0 {
			require.True(t, s.lastDatastoreSync.IsZero())
		}
	}
	require.Equal(t, []error{context.DeadlineExceeded, transient, permanent, errors.Join(transient, permanent)}, captures)
	require.False(t, s.lastDatastoreSync.IsZero())
}
