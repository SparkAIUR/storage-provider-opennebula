package driver

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/telemetry"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
)

func TestPhase1DetachPendingConsumer(t *testing.T) {
	for _, tc := range []struct {
		name    string
		node    string
		mode    corev1.PersistentVolumeAccessMode
		allowed bool
	}{
		{"unscheduled", "", corev1.ReadWriteOnce, true},
		{"unscheduled-rwop", "", corev1.ReadWriteOncePod, true},
		{"scheduled-pending", "node-old", corev1.ReadWriteOnce, false},
		{"unscheduled-shared", "", corev1.ReadOnlyMany, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pv, pvc := newLocalPVAndPVC("volume-test", []corev1.PersistentVolumeAccessMode{tc.mode}, nil)
			pod := activePodForPVC("replacement", pvc.Name, tc.node)
			pod.Status.Phase = corev1.PodPending
			d := newStickyTestDriver(t, pv, pvc, newReadyNode("node-old", true))
			d.PluginConfig.OverrideVal(config.LocalRestartOptimizationEnabledVar, false)
			reads := 0
			provider, wire := nodeAttachmentProvider(t, func(method string, ctx context.Context) {
				if method == "one.image.info" {
					reads++
					if reads == 6 {
						_, err := d.kubeRuntime.client.CoreV1().Pods(pvc.Namespace).Create(ctx, pod, metav1.CreateOptions{})
						require.NoError(t, err)
					}
				}
			})
			client := reviewControllerClient(t, NewControllerServer(d, provider, nil))
			_, err := client.ControllerUnpublishVolume(t.Context(), &csi.ControllerUnpublishVolumeRequest{VolumeId: "volume-test", NodeId: "node-old"})
			wire.mu.Lock()
			defer wire.mu.Unlock()
			require.GreaterOrEqual(t, reads, 6)
			if tc.allowed {
				require.NoError(t, err)
				require.Equal(t, []string{"detach:41"}, wire.mutations)
			} else {
				require.Equal(t, codes.Unavailable, status.Code(err))
				require.Zero(t, wire.detachAttempts)
			}
		})
	}
}

func TestPhase1AttachConflictAcrossGRPC(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("volume-test", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	node := newReadyNode("node-old", true)
	d := newStickyTestDriver(t, pv, pvc, node, activePodForPVC("consumer", pvc.Name, node.Name))
	provider, wire := nodeAttachmentProvider(t)
	wire.mu.Lock()
	delete(wire.disks, 41)
	wire.attachRefusal = "image-in-use"
	wire.mu.Unlock()
	client := reviewControllerClient(t, NewControllerServer(d, provider, nil))
	_, err := client.ControllerPublishVolume(t.Context(), newPublishReq("volume-test", node.Name))
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	require.Equal(t, "image_already_in_use", telemetry.GRPCErrorReason(err))
	requirePublishMetrics(t, d, "failed_precondition")
	wire.mu.Lock()
	defer wire.mu.Unlock()
	require.Equal(t, 1, wire.attachAttempts)
	require.Empty(t, wire.mutations)
}

func TestPhase1PublishRecheck(t *testing.T) {
	for _, tc := range []struct {
		name    string
		change  func(*corev1.PersistentVolume)
		allowed bool
	}{
		{"kubernetes", func(pv *corev1.PersistentVolume) {
			pv.Annotations["pv.kubernetes.io/bound-by-controller"] = "yes"
			pv.ResourceVersion = "17"
		}, true},
		{"custom", func(pv *corev1.PersistentVolume) { pv.Annotations["backup.example.org/stamp"] = "updated" }, true},
		{"provider", func(pv *corev1.PersistentVolume) {
			pv.Annotations["storage-provider.opennebula.sparkaiur.io/new-control"] = "true"
		}, false},
		{"provider-alias", func(pv *corev1.PersistentVolume) {
			pv.Annotations["storageprovider.opennebula.sparkaiur.io/new-control"] = ""
		}, false},
		{"legacy", func(pv *corev1.PersistentVolume) { delete(pv.Annotations, "csi.opennebula.io/control") }, false},
		{"csi", func(pv *corev1.PersistentVolume) { pv.Annotations["csi.storage.k8s.io/key"] = "different" }, false},
		{"uid", func(pv *corev1.PersistentVolume) { pv.UID = "other" }, false},
		{"claim", func(pv *corev1.PersistentVolume) { pv.Spec.ClaimRef.UID = "other" }, false},
		{"modes", func(pv *corev1.PersistentVolume) { pv.Spec.AccessModes[0] = corev1.ReadOnlyMany }, false},
		{"handle", func(pv *corev1.PersistentVolume) { pv.Spec.CSI.VolumeHandle = "other" }, false},
		{"attributes", func(pv *corev1.PersistentVolume) { pv.Spec.CSI.VolumeAttributes["disk"] = "other" }, false},
		{"deletion", func(pv *corev1.PersistentVolume) { stamp := metav1.Now(); pv.DeletionTimestamp = &stamp }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			pv, pvc := newLocalPVAndPVC("volume-test", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
			pv.Status.Phase = corev1.VolumeBound
			pvc.Status.Phase = corev1.ClaimBound
			pv.Annotations["csi.opennebula.io/control"] = "original"
			pv.Spec.CSI.VolumeAttributes = map[string]string{"disk": "original"}
			d := newStickyTestDriver(t, pv, pvc)
			s := NewControllerServer(d, nil, nil)
			binding := volumeRuntimeContextForClaim(pv, pvc)
			admission, err := s.publishPVImageCheck(ctx, "volume-test", 7, binding, VolumeHistoryRecord{}, nil)
			require.NoError(t, err)
			tc.change(pv)
			_, err = d.kubeRuntime.client.CoreV1().PersistentVolumes().Update(ctx, pv, metav1.UpdateOptions{})
			require.NoError(t, err)
			err = admission.check(ctx, admission.binding)
			switch tc.name {
			case "provider", "provider-alias", "legacy", "csi":
				require.Equal(t, "publish_pv_annotations_changed", telemetry.GRPCErrorReason(err))
			case "uid", "claim":
				require.Equal(t, "publish_identity_changed", telemetry.GRPCErrorReason(err))
			}
			if tc.allowed {
				require.NoError(t, err)
			} else {
				require.Equal(t, codes.Unavailable, status.Code(err))
			}
		})
	}
}

func TestPhase1GRPCScrubsDirectLog(t *testing.T) {
	defer klog.CaptureState().Restore()
	var output bytes.Buffer
	klog.LogToStderr(false)
	klog.SetOutput(&output)
	want := status.Error(codes.Internal, "creation failed ONE_AUTH=oneadmin:private-password")
	info := &grpc.UnaryServerInfo{FullMethod: "/csi.v1.Controller/CreateVolume"}
	_, err := logInterceptor(t.Context(), &csi.CreateVolumeRequest{}, info, func(context.Context, any) (any, error) {
		return nil, want
	})
	require.ErrorIs(t, err, want)
	klog.Flush()
	require.Contains(t, output.String(), "creation failed")
	require.NotContains(t, output.String(), "private-password")
}

func TestPhase1GRPCMetrics(t *testing.T) {
	d := &Driver{metrics: NewDriverMetrics("test", "test")}
	controller := &ControllerServer{driver: d}
	node := &NodeServer{Driver: d}
	for _, tc := range []struct {
		server  any
		method  string
		request any
		result  error
	}{
		{controller, "/csi.v1.Controller/ControllerUnpublishVolume", &csi.ControllerUnpublishVolumeRequest{VolumeId: "disk-7"}, nil},
		{controller, "/csi.v1.Controller/ControllerUnpublishVolume", &csi.ControllerUnpublishVolumeRequest{VolumeId: "disk-7"}, status.Error(codes.Unavailable, "a current Pod still references the volume on the detach node")},
		{controller, "/csi.v1.Controller/ControllerExpandVolume", &csi.ControllerExpandVolumeRequest{VolumeId: "disk-7"}, nil},
		{controller, "/csi.v1.Controller/ControllerExpandVolume", &csi.ControllerExpandVolumeRequest{VolumeId: "disk-7"}, status.Error(codes.FailedPrecondition, "capacity")},
		{node, "/csi.v1.Node/NodeGetVolumeStats", &csi.NodeGetVolumeStatsRequest{VolumeId: "disk-7"}, status.Error(codes.NotFound, "volume path /var/lib/kubelet/pods/abc/volumes/kubernetes.io~csi/pvc-test/mount was not found")},
		{node, "/csi.v1.Node/NodeGetInfo", &csi.NodeGetInfoRequest{}, nil},
	} {
		_, err := logInterceptor(t.Context(), tc.request, &grpc.UnaryServerInfo{Server: tc.server, FullMethod: tc.method}, func(context.Context, any) (any, error) { return nil, tc.result })
		require.ErrorIs(t, err, tc.result)
	}
	families, err := d.metrics.registry.Gather()
	require.NoError(t, err)
	expected := []string{
		"ControllerUnpublishVolume/disk/OK", "ControllerUnpublishVolume/disk/Unavailable",
		"ControllerExpandVolume/disk/OK", "ControllerExpandVolume/disk/FailedPrecondition",
		"NodeGetVolumeStats/disk/NotFound", "NodeGetInfo/unknown/OK",
	}
	var counters, histograms []string
	for _, family := range families {
		if family.GetName() != "opennebula_csi_operation_total" && family.GetName() != "opennebula_csi_operation_duration_seconds" {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, l := range metric.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			key := labels["operation"] + "/" + labels["backend"] + "/" + labels["outcome"]
			if metric.Counter != nil {
				require.Equal(t, 1.0, metric.Counter.GetValue())
				counters = append(counters, key)
			} else {
				require.EqualValues(t, 1, metric.Histogram.GetSampleCount())
				var bounds []float64
				for _, bucket := range metric.Histogram.Bucket {
					bounds = append(bounds, bucket.GetUpperBound())
				}
				require.Equal(t, []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 15, 30, 60, 120, 300, 600, 900, 960, 1800}, bounds)
				histograms = append(histograms, key)
			}
		}
	}
	require.ElementsMatch(t, expected, counters)
	require.ElementsMatch(t, expected, histograms)
}

func TestPhase1MetricsPath(t *testing.T) {
	t.Setenv("ONE_CSI_METRICS_PATH", "/custom/scrape")
	cfg := config.LoadConfiguration()
	cfg.OverrideVal(config.MetricsEndpointVar, "127.0.0.1:0")
	server := NewMetricsServer(cfg, NewDriverMetrics("test", "test"))
	for path, expected := range map[string]int{"/custom/scrape": 200, "/metrics": 404} {
		w := httptest.NewRecorder()
		server.server.Handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		require.Equal(t, expected, w.Code)
	}
	cfg.OverrideVal("ONE_CSI_METRICS_PATH", "")
	server = NewMetricsServer(cfg, NewDriverMetrics("test", "test"))
	w := httptest.NewRecorder()
	server.server.Handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	require.Equal(t, http.StatusOK, w.Code)
}

func TestPhase1DeleteReasons(t *testing.T) {
	for _, tc := range []struct {
		err    error
		code   codes.Code
		reason string
	}{
		{status.Error(codes.FailedPrecondition, "private"), codes.FailedPrecondition, "delete_volume_precondition"},
		{errors.New("private"), codes.Internal, "delete_volume_provider_error"},
		{context.Canceled, codes.Canceled, "delete_volume_provider_error"},
		{context.DeadlineExceeded, codes.DeadlineExceeded, "delete_volume_provider_error"},
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			provider := &MockOpenNebulaVolumeProviderTestify{}
			provider.On("DeleteVolume", mock.Anything, "disk").Return(tc.err).Once()
			cs := getTestControllerServer(provider)
			_, err := cs.DeleteVolume(t.Context(), &csi.DeleteVolumeRequest{VolumeId: "disk"})
			require.Equal(t, tc.code, status.Code(err))
			require.NotContains(t, err.Error(), "private")
			require.Equal(t, tc.reason, telemetry.GRPCErrorReason(err))
			details := status.Convert(err).Details()
			require.Len(t, details, 1)
			require.Equal(t, map[string]string{"backend": "disk", "phase": "delete"}, details[0].(*errdetails.ErrorInfo).Metadata)
			provider.AssertExpectations(t)
		})
	}
}

func TestPhase1StrictTopologyReason(t *testing.T) {
	node := newReadyNode("worker", true)
	node.Labels = nil
	driver := newStickyTestDriver(t, node)
	driver.nodeID = node.Name
	driver.featureGates.TopologyAccessibility = true
	driver.featureGates.NodeRequireTopology = true
	_, err := driver.nodeAccessibleTopology(t.Context())
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.Equal(t, "topology_label_missing", telemetry.GRPCErrorReason(err))
}

func requirePublishMetrics(t *testing.T, d *Driver, want string) {
	t.Helper()
	families, err := d.metrics.registry.Gather()
	require.NoError(t, err)
	for _, name := range []string{"opennebula_csi_handler_operation_total", "opennebula_csi_handler_operation_duration_seconds", "opennebula_csi_controller_publish_duration_seconds"} {
		var outcomes []string
		for _, family := range families {
			if family.GetName() != name {
				continue
			}
			for _, metric := range family.Metric {
				for _, label := range metric.Label {
					if label.GetName() == "outcome" {
						outcomes = append(outcomes, label.GetValue())
					}
				}
				require.EqualValues(t, 1, uint64(metric.GetCounter().GetValue())+metric.GetHistogram().GetSampleCount())
			}
		}
		require.Equal(t, []string{want}, outcomes, name)
	}
}
