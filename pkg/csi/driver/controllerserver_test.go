/*
Copyright 2025, OpenNebula Project, OpenNebula Systems.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package driver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"k8s.io/utils/ptr"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	inventorycache "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/cache"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

const (
	volumeSize                   = 10 * 1024 * 1024
	datastoreSize                = 100 * 1024 * 1024 * 1024
	sharedFilesystemTestVolumeID = "cephfs:eyJiYWNrZW5kIjoiY2VwaGZzIiwiZGF0YXN0b3JlSUQiOjMwMCwiZnNOYW1lIjoiY2VwaGZzLXByb2QiLCJtb2RlIjoiZHluYW1pYyIsInN1YnZvbHVtZUdyb3VwIjoiY3NpIiwic3VicGF0aCI6Ii9rdWJlcm5ldGVzL2R5bmFtaWMvb25lLWNzaS1kZW1vIiwic3Vidm9sdW1lTmFtZSI6Im9uZS1jc2ktZGVtbyJ9"
)

func getTestControllerServer(mockProvider *MockOpenNebulaVolumeProviderTestify) *ControllerServer {
	return getTestControllerServerWithAllowedTypes(mockProvider, &MockSharedFilesystemProviderTestify{}, "local")
}

func getTestControllerServerWithAllowedTypes(mockProvider *MockOpenNebulaVolumeProviderTestify, sharedProvider *MockSharedFilesystemProviderTestify, allowedTypes string) *ControllerServer {
	pluginConfig := config.LoadConfiguration()
	pluginConfig.OverrideVal(config.DefaultDatastoresVar, "100,101")
	pluginConfig.OverrideVal(config.AllowedDatastoreTypesVar, allowedTypes)

	driver := &Driver{
		name:               DefaultDriverName,
		version:            driverVersion,
		grpcServerEndpoint: DefaultGRPCServerEndpoint,
		nodeID:             "test-controller-id",
		PluginConfig:       pluginConfig,
		metrics:            NewDriverMetrics(driverVersion, "test"),
		hotplugGuard:       NewHotplugGuard(5 * time.Minute),
		operationLocks:     NewOperationLocks(),
	}

	return NewControllerServer(driver, mockProvider, sharedProvider)
}

func getTestControllerServerWithDriver(mockProvider *MockOpenNebulaVolumeProviderTestify, sharedProvider *MockSharedFilesystemProviderTestify, driver *Driver) *ControllerServer {
	return NewControllerServer(driver, mockProvider, sharedProvider)
}

func newTestDriver() *Driver {
	pluginConfig := config.LoadConfiguration()
	pluginConfig.OverrideVal(config.DefaultDatastoresVar, "100,101")
	pluginConfig.OverrideVal(config.AllowedDatastoreTypesVar, "local")

	return &Driver{
		name:               DefaultDriverName,
		version:            driverVersion,
		grpcServerEndpoint: DefaultGRPCServerEndpoint,
		nodeID:             "test-controller-id",
		PluginConfig:       pluginConfig,
		metrics:            NewDriverMetrics(driverVersion, "test"),
		featureGates:       FeatureGates{DetachedDiskExpansion: true},
		hotplugGuard:       NewHotplugGuard(5 * time.Minute),
		operationLocks:     NewOperationLocks(),
	}
}

func newStickyTestDriver(t *testing.T, objects ...runtime.Object) *Driver {
	t.Helper()
	pluginConfig := config.LoadConfiguration()
	pluginConfig.OverrideVal(config.DefaultDatastoresVar, "100,101")
	pluginConfig.OverrideVal(config.AllowedDatastoreTypesVar, "local")
	pluginConfig.OverrideVal(config.LocalRestartOptimizationEnabledVar, true)
	pluginConfig.OverrideVal(config.LocalRestartDetachGraceSecondsVar, 90)
	pluginConfig.OverrideVal(config.LocalRestartDetachGraceMaxSecondsVar, 300)
	pluginConfig.OverrideVal(config.LocalRestartRequireNodeReadyVar, false)

	client := fake.NewSimpleClientset(objects...)
	runtime := &KubeRuntime{client: client, enabled: true}

	driver := &Driver{
		name:               DefaultDriverName,
		version:            driverVersion,
		grpcServerEndpoint: DefaultGRPCServerEndpoint,
		nodeID:             "",
		PluginConfig:       pluginConfig,
		metrics:            NewDriverMetrics(driverVersion, "test"),
		hotplugGuard:       NewHotplugGuard(5 * time.Minute),
		operationLocks:     NewOperationLocks(),
		kubeRuntime:        runtime,
	}
	driver.stickyAttachments = NewStickyAttachmentManager(runtime, "default")
	driver.volumeHistory = NewVolumeHistoryManager(runtime, "default")
	driver.volumeRepairState = NewVolumeRepairStateManager(runtime, "default")
	driver.volumeRecoveryControl = NewVolumeRecoveryControlManager(runtime, "default")
	driver.volumeQuarantine = NewVolumeQuarantineManager(runtime, "default")
	driver.hostArtifactQuarantine = NewHostArtifactQuarantineManager(runtime, "default")
	require.NoError(t, driver.stickyAttachments.LoadFromConfigMap(context.Background()))
	require.NoError(t, driver.volumeHistory.LoadFromConfigMap(context.Background()))
	require.NoError(t, driver.volumeRepairState.LoadFromConfigMap(context.Background()))
	require.NoError(t, driver.volumeRecoveryControl.LoadFromConfigMap(context.Background()))
	return driver
}

func newInventoryFakeClient(t *testing.T, objects ...ctrlclient.Object) ctrlclient.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
	return ctrlfake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
}

func newLocalPVAndPVC(volumeHandle string, accessModes []corev1.PersistentVolumeAccessMode, pvcAnnotations map[string]string) (*corev1.PersistentVolume, *corev1.PersistentVolumeClaim) {
	pvAnnotations := map[string]string{
		annotationBackend:         "local",
		annotationDatastoreID:     "1",
		annotationDatastoreName:   "default",
		annotationSelectionPolicy: "least-used",
	}
	pvcAnnotationCopy := map[string]string{}
	for key, value := range pvcAnnotations {
		pvcAnnotationCopy[key] = value
		if key == annotationBackend || key == annotationDatastoreID || key == annotationDatastoreName || key == annotationSelectionPolicy {
			pvAnnotations[key] = value
		}
	}
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "pv-" + volumeHandle,
			UID:         types.UID("pv-" + volumeHandle + "-uid"),
			Annotations: pvAnnotations,
		},
		Spec: corev1.PersistentVolumeSpec{
			AccessModes: accessModes,
			ClaimRef: &corev1.ObjectReference{
				Namespace: "default",
				Name:      "pvc-" + volumeHandle,
				UID:       types.UID("pvc-" + volumeHandle + "-uid"),
			},
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{
					Driver:       DefaultDriverName,
					VolumeHandle: volumeHandle,
				},
			},
		},
	}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   "default",
			Name:        "pvc-" + volumeHandle,
			UID:         types.UID("pvc-" + volumeHandle + "-uid"),
			Annotations: pvcAnnotationCopy,
		},
	}
	pvc.Spec.VolumeName = pv.Name
	return pv, pvc
}

func newReadyNode(name string, ready bool) *corev1.Node {
	conditionStatus := corev1.ConditionFalse
	if ready {
		conditionStatus = corev1.ConditionTrue
	}
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name + "-uid")},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{
				Type:   corev1.NodeReady,
				Status: conditionStatus,
			}},
		},
	}
}

func newPublishReq(volumeID, nodeID string) *csi.ControllerPublishVolumeRequest {
	return &csi.ControllerPublishVolumeRequest{
		VolumeId: volumeID,
		NodeId:   nodeID,
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{FsType: "xfs"},
			},
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
		},
	}
}

func TestCreateVolume(t *testing.T) {
	const volumeSize = int64(1024 * 1024 * 1024) // 1GiB
	const verifiedCapacity = volumeSize + 32*1024*1024

	tcs := []struct {
		name                string
		createVolumeRequest *csi.CreateVolumeRequest
		expectResponse      *csi.CreateVolumeResponse
		expectError         bool
		setupMock           func(m *MockOpenNebulaVolumeProviderTestify)
	}{
		{
			name: "TestBasicVolumeCreation",
			createVolumeRequest: &csi.CreateVolumeRequest{
				Name: "test-volume",
				CapacityRange: &csi.CapacityRange{
					RequiredBytes: volumeSize,
					LimitBytes:    2 * volumeSize,
				},
				VolumeCapabilities: []*csi.VolumeCapability{
					{
						AccessType: &csi.VolumeCapability_Mount{
							Mount: &csi.VolumeCapability_MountVolume{
								FsType: "",
							},
						},
						AccessMode: &csi.VolumeCapability_AccessMode{
							Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
						},
					},
				},
				Parameters: map[string]string{
					storageClassParamDatastoreIDs: "100",
					"type":                        "BLOCK",
				},
			},
			expectResponse: &csi.CreateVolumeResponse{
				Volume: &csi.Volume{
					VolumeId:      "test-volume",
					CapacityBytes: verifiedCapacity,
				},
			},
			expectError: false,
			setupMock: func(m *MockOpenNebulaVolumeProviderTestify) {
				datastore := opennebula.Datastore{ID: 100, Name: "ds-100", Type: "local", Backend: "local", Category: "IMAGE"}
				m.On("VolumeExists", mock.Anything, "test-volume").
					Return(-1, -1, nil)
				m.On(
					"CreateVolume",
					mock.Anything,
					"test-volume",
					volumeSize,
					mock.Anything,
					false,
					"",
					map[string]string{"type": "BLOCK", "devPrefix": "sd"},
					opennebula.DatastoreSelectionConfig{
						Identifiers:  []string{"100"},
						Policy:       opennebula.DatastoreSelectionPolicyLeastUsed,
						AllowedTypes: []string{"local"},
						LimitBytes:   2 * volumeSize,
					},
				).Return(&opennebula.VolumeCreateResult{ImageID: ptr.To(7), Datastore: datastore, CapacityBytes: volumeSize}, nil)
				m.On("InspectDiskForResponse", mock.Anything, "test-volume", 7, &datastore, (*int)(nil), mock.Anything).
					Return(datastore, verifiedCapacity, nil).Once()
			},
		},
		{
			name: "TestVolumeCreationWithoutName",
			createVolumeRequest: &csi.CreateVolumeRequest{
				Name: "",
				CapacityRange: &csi.CapacityRange{
					RequiredBytes: volumeSize,
				},
				VolumeCapabilities: []*csi.VolumeCapability{
					{
						AccessType: &csi.VolumeCapability_Mount{
							Mount: &csi.VolumeCapability_MountVolume{
								FsType: "ext4",
							},
						},
						AccessMode: &csi.VolumeCapability_AccessMode{
							Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
						},
					},
				},
			},
			expectResponse: nil,
			expectError:    true,
			setupMock:      func(m *MockOpenNebulaVolumeProviderTestify) {},
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			mockProvider := &MockOpenNebulaVolumeProviderTestify{}
			if tc.setupMock != nil {
				tc.setupMock(mockProvider)
			}

			cs := getTestControllerServer(mockProvider)
			response, err := cs.CreateVolume(context.Background(), tc.createVolumeRequest)

			if tc.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}

			if tc.expectResponse != nil {
				assert.Equal(t, tc.expectResponse.Volume.CapacityBytes, response.Volume.CapacityBytes)
				assert.Equal(t, tc.expectResponse.Volume.VolumeId, response.Volume.VolumeId)
			} else if !tc.expectError {
				assert.NotNil(t, response)
			}

			mockProvider.AssertExpectations(t)
		})
	}
}

func TestCreateVolumeReturnsUnavailableWhenExistingVolumeIsNotReady(t *testing.T) {
	mockProvider := &MockOpenNebulaVolumeProviderTestify{}
	cs := getTestControllerServer(mockProvider)

	mockProvider.On("VolumeExists", mock.Anything, "test-volume").Return(101, 1024*1024*1024, nil)
	mockProvider.On("InspectDiskForResponse", mock.Anything, "test-volume", 101, (*opennebula.Datastore)(nil), (*int)(nil), mock.Anything).
		Return(opennebula.Datastore{}, int64(0), status.Error(codes.Unavailable, "disk image identity or readiness is unverified")).Once()

	_, err := cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-volume",
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: int64(1024 * 1024 * 1024),
		},
		VolumeCapabilities: []*csi.VolumeCapability{{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{},
			},
			AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
		}},
		Parameters: map[string]string{storageClassParamDatastoreIDs: "100"},
	})

	require.Error(t, err)
	assert.Equal(t, codes.Unavailable, status.Code(err))
	assert.Contains(t, err.Error(), "readiness is unverified")
	mockProvider.AssertExpectations(t)
}

func TestCreateVolumeReturnsUnavailableWhenVolumeLookupFails(t *testing.T) {
	mockProvider := &MockOpenNebulaVolumeProviderTestify{}
	cs := getTestControllerServer(mockProvider)

	mockProvider.On("VolumeExists", mock.Anything, "test-volume").Return(-1, -1, errors.New("permission denied"))

	_, err := cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-volume",
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: int64(1024 * 1024 * 1024),
		},
		VolumeCapabilities: []*csi.VolumeCapability{{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{},
			},
			AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
		}},
		Parameters: map[string]string{storageClassParamDatastoreIDs: "100"},
	})

	require.Error(t, err)
	assert.Equal(t, codes.Unavailable, status.Code(err))
	assert.Contains(t, err.Error(), "failed to verify whether volume")
	mockProvider.AssertExpectations(t)
}

func TestCreateVolumeAddsUUIDToVolumeContext(t *testing.T) {
	mockProvider := &MockOpenNebulaVolumeProviderTestify{}
	cs := getTestControllerServer(mockProvider)
	cs.driver.kubeRuntime = &KubeRuntime{enabled: true, client: fake.NewSimpleClientset(&corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "vela", Name: "data-pvc", UID: "20e586e1-da88-448a-a6ed-1c855822bc75"},
	})}

	mockProvider.On("VolumeExists", mock.Anything, "test-volume").Return(-1, -1, nil)
	mockProvider.On(
		"CreateVolume",
		mock.Anything,
		"test-volume",
		int64(1024*1024*1024),
		mock.Anything,
		false,
		"",
		map[string]string{"type": "BLOCK", "devPrefix": "sd"},
		opennebula.DatastoreSelectionConfig{
			Identifiers:  []string{"100"},
			Policy:       opennebula.DatastoreSelectionPolicyLeastUsed,
			AllowedTypes: []string{"local"},
		},
	).Return(&opennebula.VolumeCreateResult{ImageID: ptr.To(7), Datastore: opennebula.Datastore{ID: 100, Name: "ds-100", Type: "local", Backend: "local", Category: "IMAGE"}}, nil)

	resp, err := cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-volume",
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: int64(1024 * 1024 * 1024),
		},
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
		Parameters: map[string]string{
			storageClassParamDatastoreIDs: "100",
			"type":                        "BLOCK",
			paramPVCUID:                   "20e586e1-da88-448a-a6ed-1c855822bc75",
			paramPVCName:                  "data-pvc",
			paramPVCNamespace:             "vela",
			paramPVName:                   "pvc-20e586e1-da88-448a-a6ed-1c855822bc75",
		},
	})

	require.NoError(t, err)
	require.NotNil(t, resp.GetVolume())
	assert.Equal(t, "20e586e1-da88-448a-a6ed-1c855822bc75", resp.GetVolume().GetVolumeContext()[volumeContextUUID])
	assert.Equal(t, "20e586e1-da88-448a-a6ed-1c855822bc75", resp.GetVolume().GetVolumeContext()[paramPVCUID])
	assert.Equal(t, "data-pvc", resp.GetVolume().GetVolumeContext()[paramPVCName])
	assert.Equal(t, "vela", resp.GetVolume().GetVolumeContext()[paramPVCNamespace])
	assert.Equal(t, "pvc-20e586e1-da88-448a-a6ed-1c855822bc75", resp.GetVolume().GetVolumeContext()[paramPVName])
	assert.Equal(t, "local", resp.GetVolume().GetVolumeContext()[annotationBackend])
	assert.Equal(t, "100", resp.GetVolume().GetVolumeContext()[annotationDatastoreID])
	assert.Equal(t, "ds-100", resp.GetVolume().GetVolumeContext()[annotationDatastoreName])
	assert.Equal(t, "least-used", resp.GetVolume().GetVolumeContext()[annotationSelectionPolicy])
	assert.Equal(t, "BLOCK", resp.GetVolume().GetVolumeContext()["type"])
	mockProvider.AssertExpectations(t)
}

func TestPublishContextForVolumeIncludesDedicatedDeviceDiscoveryTimeout(t *testing.T) {
	mockProvider := &MockOpenNebulaVolumeProviderTestify{}
	cs := getTestControllerServer(mockProvider)

	publishContext := cs.publishContextForVolume(context.Background(), "pvc-1", successfulAttachmentObservation{imageID: 1, target: "sdd", serial: "onecsi-1"}, 30*time.Second, map[string]string{
		paramPVCName:      "data-pvc",
		paramPVCNamespace: "default",
		paramPVName:       "pv-data-pvc",
	})

	assert.Equal(t, "sdd", publishContext["volumeName"])
	assert.Equal(t, "180", publishContext[publishContextHotplugTimeoutSeconds])
	assert.Equal(t, "30", publishContext[publishContextDeviceDiscoveryTimeoutSeconds])
	assert.Equal(t, "1", publishContext[publishContextOpenNebulaImageID])
	assert.Equal(t, "onecsi-1", publishContext[publishContextDeviceSerial])
	assert.Equal(t, "data-pvc", publishContext[paramPVCName])
	assert.Equal(t, "default", publishContext[paramPVCNamespace])
	assert.Equal(t, "pv-data-pvc", publishContext[paramPVName])
}

func TestNodeDeviceDiscoveryTimeoutCapsToHotplugTimeout(t *testing.T) {
	mockProvider := &MockOpenNebulaVolumeProviderTestify{}
	cs := getTestControllerServer(mockProvider)
	cs.driver.PluginConfig.OverrideVal(config.NodeDeviceDiscoveryTimeoutVar, 30)

	timeout := cs.nodeDeviceDiscoveryTimeout("disk", 1, 15*time.Second)

	assert.Equal(t, 15*time.Second, timeout)
}

func selectConflictingTopologyNode(cs *ControllerServer) map[string]string {
	cs.driver.featureGates.TopologyAccessibility = true
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "selected-topology-node", UID: "selected-node-uid", Labels: map[string]string{
		topologySystemDSLabel: "104", inventoryv1alpha1.NodeSystemDatastoreConflictLabel: "true",
	}}}
	claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Namespace: "default", Name: "topology-claim", UID: "selected-claim-uid", Annotations: map[string]string{annotationSelectedNode: node.Name},
	}}
	cs.driver.kubeRuntime = &KubeRuntime{client: fake.NewSimpleClientset(node, claim), enabled: true}
	return map[string]string{storageClassParamDatastoreIDs: "100", paramPVCNamespace: claim.Namespace, paramPVCName: claim.Name}
}

func TestCreateVolumeEnforcesValidationClaimDatastore(t *testing.T) {
	for _, tc := range []struct {
		name     string
		manual   bool
		intended int
		selected int
		code     codes.Code
	}{
		{"benchmark class replaced", false, 111, 222, codes.FailedPrecondition},
		{"manual class replaced", true, 111, 222, codes.FailedPrecondition},
		{"manual exact zero", true, 0, 0, codes.OK},
		{"manual changed claim size", true, 111, 111, codes.FailedPrecondition},
		{"manual changed claim access modes", true, 111, 111, codes.FailedPrecondition},
		{"manual changed claim class", true, 111, 111, codes.FailedPrecondition},
		{"manual equivalent claim template", true, 111, 111, codes.OK},
		{"legacy manual pending CephFS", true, 111, 111, codes.FailedPrecondition},
		{"legacy benchmark pending CephFS", false, 111, 111, codes.FailedPrecondition},
		{"benchmark exact datastore", false, 111, 111, codes.OK},
		{"benchmark default datastore alias", false, 111, 111, codes.FailedPrecondition},
		{"manual default datastore alias", true, 111, 111, codes.FailedPrecondition},
		{"benchmark multiple identifiers", false, 111, 111, codes.FailedPrecondition},
		{"reuse benchmark default datastore alias", false, 111, 111, codes.FailedPrecondition},
		{"benchmark changed claim size", false, 111, 111, codes.FailedPrecondition},
		{"benchmark changed claim access modes", false, 111, 111, codes.FailedPrecondition},
		{"benchmark equivalent default claim", false, 111, 111, codes.OK},
		{"benchmark profile claim", false, 111, 111, codes.OK},
		{"ordinary other namespace", false, 111, 222, codes.OK},
		{"ordinary malformed lookalike", false, 111, 222, codes.OK},
		{"ordinary scoped lookalike", false, 111, 222, codes.OK},
		{"scoped lookup unavailable", false, 111, 111, codes.Unavailable},
		{"benchmark omitted datastore", false, 0, 0, codes.FailedPrecondition},
		{"benchmark static CephFS path", false, 111, 111, codes.FailedPrecondition},
		{"manual static CephFS path", true, 111, 111, codes.FailedPrecondition},
		{"forged association", false, 111, 111, codes.FailedPrecondition},
		{"copied request generation", false, 111, 111, codes.FailedPrecondition},
		{"copied manual nonce", true, 111, 111, codes.FailedPrecondition},
		{"stale owner UID", false, 111, 111, codes.FailedPrecondition},
		{"fresh run edit after allocation", false, 111, 111, codes.FailedPrecondition},
		{"fresh manual nonce after allocation", true, 111, 111, codes.FailedPrecondition},
		{"fresh maintenance after allocation", true, 111, 111, codes.Unavailable},
		{"fresh topology after allocation", false, 111, 111, codes.Unavailable},
		{"fresh manual nonce before response verification", true, 111, 111, codes.FailedPrecondition},
		{"fresh run edit before response verification", false, 111, 111, codes.FailedPrecondition},
		{"fresh benchmark claim size changed after allocation", false, 111, 111, codes.FailedPrecondition},
		{"fresh placement disabled before response verification", false, 111, 111, codes.Unavailable},
		{"fresh image changed before response verification", true, 111, 111, codes.FailedPrecondition},
		{"fresh validation image disabled before response verification", true, 111, 111, codes.Unavailable},
		{"reuse run edit during topology read", false, 111, 111, codes.FailedPrecondition},
		{"reuse manual nonce after pin", true, 111, 111, codes.FailedPrecondition},
		{"reuse run generation after pin", false, 111, 111, codes.FailedPrecondition},
		{"late run edit", false, 111, 111, codes.FailedPrecondition},
		{"late run deletion", false, 111, 111, codes.FailedPrecondition},
		{"inventory benchmark get disabled", false, 111, 111, codes.Unavailable},
		{"late manual nonce", true, 111, 111, codes.FailedPrecondition},
		{"late maintenance hold", false, 111, 111, codes.Unavailable},
		{"late maintenance during run read", false, 111, 111, codes.Unavailable},
		{"late termination during run read", false, 111, 111, codes.Unavailable},
		{"late duplicate during run read", false, 111, 111, codes.FailedPrecondition},
		{"released hold still cached", false, 111, 111, codes.OK},
		{"benchmark dynamic CephFS", false, 111, 111, codes.FailedPrecondition},
		{"manual dynamic CephFS", true, 111, 111, codes.FailedPrecondition},
		{"reuse authorized", false, 111, 111, codes.OK},
		{"reuse topology changed before final image read", false, 111, 111, codes.Unavailable},
		{"reuse foreign disk", false, 111, 111, codes.FailedPrecondition},
		{"reuse authority unavailable", false, 111, 111, codes.Unavailable},
		{"reuse wrong datastore", false, 111, 111, codes.FailedPrecondition},
		{"reuse provider disabled before final image read", false, 100, 100, codes.Unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			className := "validation"
			ds := &inventoryv1alpha1.OpenNebulaDatastore{
				ObjectMeta: metav1.ObjectMeta{Name: "fixture", UID: "datastore-uid", Generation: 1},
				Spec: inventoryv1alpha1.OpenNebulaDatastoreSpec{
					Enabled: true,
					Discovery: inventoryv1alpha1.OpenNebulaDatastoreDiscoverySpec{
						OpenNebulaDatastoreID: &tc.intended, Allowed: true,
					},
					Validation: inventoryv1alpha1.OpenNebulaDatastoreValidationSpec{
						Mode: inventoryv1alpha1.DatastoreValidationModeManual, RunNonce: "nonce-1",
						JobTemplate: inventoryv1alpha1.ValidationJobTemplate{StorageClassName: className},
					},
				},
			}
			run := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
				ObjectMeta: metav1.ObjectMeta{Name: "fixture", UID: "run-uid", Generation: 1},
				Spec: inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunSpec{
					DatastoreID: &tc.intended, StorageClassName: className, Size: "4Gi",
				},
			}
			claimName, request := "one-ds-bench-pvc-fixture-fed9e7e2", "OpenNebulaDatastoreBenchmarkRun/fixture/run-uid/1"
			if tc.manual {
				claimName, request = "one-ds-validate-pvc-fixture-5b59e95b", "OpenNebulaDatastore/fixture/datastore-uid/nonce-1"
			}
			claim := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "inventory", Name: claimName, UID: "claim-uid",
					Annotations: map[string]string{
						inventoryv1alpha1.ValidationClaimDatastoreAnnotation: fmt.Sprint(tc.intended),
						inventoryv1alpha1.ValidationClaimRequestAnnotation:   request,
					},
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: &className,
					AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("4Gi")},
					},
				},
			}
			switch tc.name {
			case "legacy manual pending CephFS", "legacy benchmark pending CephFS":
				claim.Annotations = nil
				claim.Status.Phase = corev1.ClaimPending
				if !tc.manual {
					claim.Labels = map[string]string{
						"app.kubernetes.io/component":                            "datastore-benchmark",
						"storage-provider.opennebula.sparkaiur.io/benchmark-run": "fixture",
					}
				}
			case "manual changed claim size":
				ds.Spec.Validation.JobTemplate.Size = "8Gi"
			case "manual changed claim access modes":
				ds.Spec.Validation.JobTemplate.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany}
			case "manual changed claim class":
				ds.Spec.Validation.JobTemplate.StorageClassName = "other-validation"
			case "manual equivalent claim template":
				ds.Spec.Validation.JobTemplate.Size = "4096Mi"
				ds.Spec.Validation.JobTemplate.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany, corev1.ReadWriteOnce}
				claim.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce, corev1.ReadOnlyMany}
			case "benchmark changed claim size":
				claim.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("8Gi")
			case "benchmark changed claim access modes":
				claim.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany}
			case "benchmark equivalent default claim":
				run.Spec.Size = ""
				claim.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("1024Mi")
			case "benchmark profile claim":
				run.Spec.Size, run.Spec.Profile = "", "rwx-contention"
				claim.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}
			case "ordinary other namespace":
				claim.Namespace, claim.Annotations, claim.OwnerReferences = "application", nil, nil
			case "ordinary malformed lookalike":
				claim.Name, claim.Annotations, claim.OwnerReferences = "one-ds-bench-pvc-cache", nil, nil
			case "ordinary scoped lookalike":
				claim.Annotations, claim.OwnerReferences = nil, nil
			case "benchmark omitted datastore":
				claim.Name = "one-ds-bench-pvc-fixture-5c35eed2"
				run.Spec.DatastoreID = nil
			case "reuse provider disabled before final image read":
				claim.Name = "one-ds-bench-pvc-fixture-24496d72"
			case "forged association":
				claim.Name = "one-ds-bench-pvc-fixture-00000000"
			case "copied request generation":
				claim.Annotations[inventoryv1alpha1.ValidationClaimRequestAnnotation] = "OpenNebulaDatastoreBenchmarkRun/fixture/run-uid/2"
			case "copied manual nonce":
				claim.Annotations[inventoryv1alpha1.ValidationClaimRequestAnnotation] = "OpenNebulaDatastore/fixture/datastore-uid/nonce-2"
			case "stale owner UID":
				run.UID = "replacement-run"
			}
			var mutateOnRunRead atomic.Bool
			if tc.name == "late termination during run read" {
				ds.Finalizers = []string{"fixture.test/hold"}
			}
			if tc.name == "released hold still cached" {
				ds.Spec.MaintenanceMode = true
			}
			scheme := runtime.NewScheme()
			require.NoError(t, inventoryv1alpha1.AddToScheme(scheme))
			inventory := ctrlfake.NewClientBuilder().WithScheme(scheme).WithObjects(ds, run).
				WithInterceptorFuncs(interceptor.Funcs{
					Get: func(ctx context.Context, c ctrlclient.WithWatch, key ctrlclient.ObjectKey, object ctrlclient.Object, opts ...ctrlclient.GetOption) error {
						_, readingRun := object.(*inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun)
						if readingRun {
							assert.Equal(t, ctrlclient.ObjectKey{Name: run.Name}, key)
							if tc.name == "inventory benchmark get disabled" {
								return errors.New("private diagnostic fixture")
							}
						}
						if err := c.Get(ctx, key, object, opts...); err != nil {
							return err
						}
						if !readingRun || !mutateOnRunRead.CompareAndSwap(true, false) {
							return nil
						}
						current := &inventoryv1alpha1.OpenNebulaDatastore{}
						if err := c.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), current); err != nil {
							return err
						}
						switch tc.name {
						case "late maintenance during run read":
							current.Spec.MaintenanceMode = true
							return c.Update(ctx, current)
						case "late termination during run read":
							return c.Delete(ctx, current)
						case "late duplicate during run read":
							current.Name, current.UID, current.ResourceVersion = "duplicate", "duplicate-uid", ""
							return c.Create(ctx, current)
						}
						return nil
					},
				}).Build()
			selected := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
				Name: "fixture-node", UID: "fixture-node-uid", Labels: map[string]string{topologySystemDSLabel: "200"},
			}}
			duringTopology := tc.name == "reuse run edit during topology read"
			if duringTopology {
				claim.Annotations["volume.kubernetes.io/selected-node"] = selected.Name
			}
			kube := fake.NewSimpleClientset(claim, selected)
			var allocations atomic.Int32
			var providerVerified, authorityChanged atomic.Bool
			if duringTopology {
				kube.PrependReactor("get", "nodes", func(ktesting.Action) (bool, runtime.Object, error) {
					if providerVerified.Load() && authorityChanged.CompareAndSwap(false, true) {
						run.Generation++
						assert.NoError(t, inventory.Update(ctx, run))
					}
					return false, nil, nil
				})
			}
			changeAfterProviderProof := func() {
				switch tc.name {
				case "fresh manual nonce before response verification":
					ds.Spec.Validation.RunNonce = "nonce-2"
					require.NoError(t, inventory.Update(ctx, ds))
					authorityChanged.Store(true)
				case "fresh run edit before response verification":
					run.Generation++
					require.NoError(t, inventory.Update(ctx, run))
					authorityChanged.Store(true)
				case "fresh run edit after allocation", "reuse run generation after pin":
					run.Generation++
					require.NoError(t, inventory.Update(ctx, run))
				case "fresh manual nonce after allocation", "reuse manual nonce after pin":
					ds.Spec.Validation.RunNonce = "nonce-2"
					require.NoError(t, inventory.Update(ctx, ds))
				case "fresh maintenance after allocation":
					ds.Spec.MaintenanceMode = true
					require.NoError(t, inventory.Update(ctx, ds))
				case "fresh benchmark claim size changed after allocation":
					live := claim.DeepCopy()
					live.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("8Gi")
					_, err := kube.CoreV1().PersistentVolumeClaims(live.Namespace).Update(ctx, live, metav1.UpdateOptions{})
					require.NoError(t, err)
				case "fresh topology after allocation":
					live, err := kube.CoreV1().PersistentVolumeClaims(claim.Namespace).Get(ctx, claim.Name, metav1.GetOptions{})
					require.NoError(t, err)
					live.Annotations["volume.kubernetes.io/selected-node"] = "new-node"
					_, err = kube.CoreV1().PersistentVolumeClaims(claim.Namespace).Update(ctx, live, metav1.UpdateOptions{})
					require.NoError(t, err)
				}
			}
			volumeName := "pvc-claim-uid"
			provider := &MockOpenNebulaVolumeProviderTestify{}
			shared := &MockSharedFilesystemProviderTestify{}
			reuse := strings.HasPrefix(tc.name, "reuse ")
			sharedValidation := strings.HasSuffix(tc.name, "dynamic CephFS")
			datastore := opennebula.Datastore{ID: tc.selected, Name: fmt.Sprintf("ds-%d", tc.selected), Type: "local", Backend: "local", Category: "IMAGE", Enabled: true}
			if sharedValidation {
				datastore.Type, datastore.Backend, datastore.Category = "cephfs", "cephfs", "FILE"
			}
			initial := provider.On("ResolveProvisioningDatastores", mock.Anything, mock.Anything).Return([]opennebula.Datastore{datastore}, nil)
			freshLateChange := strings.HasPrefix(tc.name, "fresh ")
			disableDuringPin := tc.name == "reuse provider disabled before final image read"
			verifyFreshDisk := !reuse && !strings.HasPrefix(tc.name, "ordinary ") && (tc.code == codes.OK || freshLateChange)
			if !reuse || disableDuringPin || tc.name == "reuse benchmark default datastore alias" {
				if verifyFreshDisk {
					initial.Once()
				} else {
					initial.Maybe()
				}
			}
			if verifyFreshDisk {
				if tc.name == "fresh placement disabled before response verification" {
					provider.On("ResolveProvisioningDatastores", mock.Anything, mock.Anything).
						Return([]opennebula.Datastore(nil), errors.New("datastore is disabled")).Once()
				} else {
					provider.On("ResolveProvisioningDatastores", mock.Anything, mock.Anything).
						Return([]opennebula.Datastore{datastore}, nil).Once()
					var imageErr error
					if tc.name == "fresh image changed before response verification" {
						imageErr = status.Error(codes.FailedPrecondition, "validation image no longer has the claimed identity")
					}
					provider.On("VerifyValidationDisk", mock.Anything, 7, datastore.ID, "claim-uid").
						Return(imageErr).Once()
					if tc.name == "fresh validation image disabled before response verification" {
						provider.On("InspectDiskForResponse", mock.Anything, volumeName, 7, &datastore, (*int)(nil), mock.Anything).
							Return(opennebula.Datastore{}, int64(0), status.Error(codes.Unavailable, "disk image identity or readiness is unverified")).
							Once()
					}
				}
			}
			if reuse && !disableDuringPin && tc.name != "reuse benchmark default datastore alias" {
				initial.Once()
				provider.On("VolumeExists", mock.Anything, volumeName).Return(7, volumeSize, nil).Once()
				provider.On("VolumeReadyWithTimeout", 7).Return(true, nil).Once()
				current := datastore
				current.CompatibleSystemDatastores = []int{200}
				if tc.name == "reuse topology changed before final image read" {
					provider.On("ResolveProvisioningDatastores", mock.Anything, mock.Anything).
						Return([]opennebula.Datastore(nil), fmt.Errorf("datastore 111 does not support required system datastore 200")).Once().
						Run(func(args mock.Arguments) {
							assert.Equal(t, []int{200}, args.Get(1).(opennebula.DatastoreSelectionConfig).RequiredSystemDatastores)
						})
				} else {
					if tc.name == "reuse authorized" {
						current.CompatibleSystemDatastores = []int{200, 201}
					}
					var placementObserved bool
					provider.On("ResolveProvisioningDatastores", mock.Anything, mock.Anything).
						Return([]opennebula.Datastore{current}, nil).Once().
						Run(func(mock.Arguments) { placementObserved = true })
					var proofErr error
					if tc.name == "reuse foreign disk" || tc.name == "reuse wrong datastore" {
						proofErr = status.Error(codes.FailedPrecondition, "no disposable image ownership on the admitted datastore")
					}
					provider.On("VerifyValidationDisk", mock.Anything, 7, datastore.ID, "claim-uid").Return(proofErr).Once().
						Run(func(mock.Arguments) {
							assert.True(t, placementObserved)
							providerVerified.Store(true)
							changeAfterProviderProof()
						})
				}
			} else if tc.code == codes.OK || strings.HasPrefix(tc.name, "late ") || freshLateChange {
				provider.On("VolumeExists", mock.Anything, volumeName).Return(-1, -1, nil).Once()
				create := provider.On("CreateVolume", mock.Anything, volumeName, mock.Anything, mock.Anything, false, "", mock.Anything, mock.Anything).
					Return(&opennebula.VolumeCreateResult{ImageID: ptr.To(7), Datastore: datastore}, nil).Once()
				create.Run(func(args mock.Arguments) {
					var changeErr error
					if strings.HasSuffix(tc.name, "during run read") {
						mutateOnRunRead.Store(true)
					}
					switch tc.name {
					case "late run edit":
						run.Generation++
						changeErr = inventory.Update(ctx, run)
					case "late run deletion":
						changeErr = inventory.Delete(ctx, run)
					case "late manual nonce":
						ds.Spec.Validation.RunNonce = "nonce-2"
						changeErr = inventory.Update(ctx, ds)
					case "late maintenance hold":
						ds.Spec.MaintenanceMode = true
						changeErr = inventory.Update(ctx, ds)
					}
					if !assert.NoError(t, changeErr) {
						create.Return(nil, changeErr)
						return
					}
					selection := args.Get(7).(opennebula.DatastoreSelectionConfig)
					if !strings.HasPrefix(tc.name, "ordinary ") && assert.NotNil(t, selection.Authorize) {
						assert.Equal(t, "claim-uid", selection.ValidationClaimUID)
						if err := selection.Authorize(ctx, tc.selected); err != nil {
							create.Return(nil, err)
							return
						}
						assert.Error(t, selection.Authorize(ctx, tc.selected+1))
						imageID := 7
						create.Return(&opennebula.VolumeCreateResult{Datastore: datastore, ImageID: &imageID}, nil)
					}
					allocations.Add(1)
					changeAfterProviderProof()
				})
			}
			skipLookup := tc.name == "ordinary other namespace" || tc.name == "ordinary malformed lookalike"
			var lookups atomic.Int32
			if skipLookup || tc.name == "scoped lookup unavailable" {
				kube.PrependReactor("get", "persistentvolumeclaims", func(ktesting.Action) (bool, runtime.Object, error) {
					lookups.Add(1)
					if skipLookup {
						assert.EqualValues(t, 1, allocations.Load(), "unscoped claim read before allocation")
					}
					return true, nil, fmt.Errorf("temporary Kubernetes failure")
				})
			}
			controller := getTestControllerServerWithAllowedTypes(provider, shared, "local,cephfs")
			if reuse {
				controller.volumeProvider = staleAttachmentTestProvider{provider}
			}
			var imageReads, disabledPoolReads atomic.Int32
			if disableDuringPin {
				disk, wire := nodeAttachmentProvider(t, func(method string, _ context.Context) {
					if method == "one.image.info" {
						imageReads.Add(1)
					}
				})
				wire.mu.Lock()
				wire.disks = nil
				wire.imageName, wire.imageSizeMiB, wire.marker = volumeName, 10, volumeSize
				wire.imageTemplateFields = "<OWNER>csi.opennebula.io</OWNER><CSI_VALIDATION_CLAIM_UID>claim-uid</CSI_VALIDATION_CLAIM_UID>"
				wire.alterDatastorePool = func(body string) string {
					if imageReads.Load() >= 3 {
						disabledPoolReads.Add(1)
						return strings.Replace(body, "<STATE>0</STATE>", "<STATE>1</STATE>", 1)
					}
					return body
				}
				wire.mu.Unlock()
				controller.volumeProvider = disk
				t.Cleanup(func() {
					wire.mu.Lock()
					defer wire.mu.Unlock()
					require.Empty(t, wire.mutations)
				})
			}
			if tc.name == "reuse authority unavailable" {
				controller.driver.inventoryEligibility = &unavailableValidationAuthority{
					fakeInventoryEligibilityProvider{filtered: []string{"111"}},
				}
			}
			if tc.name == "released hold still cached" {
				cacheContext, cancel := context.WithCancel(ctx)
				t.Cleanup(cancel)
				cached := inventorycache.NewProviderForClient(inventory, inventorycache.AuthorityModeStrict)
				require.NoError(t, cached.Start(cacheContext))
				require.NoError(t, inventory.Get(ctx, ctrlclient.ObjectKeyFromObject(ds), ds))
				ds.Spec.MaintenanceMode = false
				require.NoError(t, inventory.Update(ctx, ds))
				_, cachedErr := cached.FilterIdentifiers([]string{"111"})
				require.Error(t, cachedErr)
				controller.driver.inventoryEligibility = cached
			}
			controller.driver.kubeRuntime = &KubeRuntime{
				client: kube, inventoryClient: inventory, inventoryNamespace: "inventory", enabled: true,
			}
			var topology *csi.TopologyRequirement
			if tc.name == "reuse topology changed before final image read" || tc.name == "reuse authorized" || tc.name == "fresh topology after allocation" || duringTopology {
				controller.driver.featureGates.TopologyAccessibility = true
				topology = &csi.TopologyRequirement{Requisite: []*csi.Topology{topologyForSystemDatastore("200")}}
			}
			client := reviewControllerClient(t, controller)
			params := map[string]string{
				paramPVCName: claim.Name, paramPVCNamespace: claim.Namespace, paramPVName: volumeName,
				storageClassParamDatastoreIDs: fmt.Sprint(tc.selected),
			}
			if skipLookup {
				params[paramPVCUID] = string(claim.UID)
			}
			switch tc.name {
			case "benchmark default datastore alias", "manual default datastore alias", "reuse benchmark default datastore alias":
				params[storageClassParamDatastoreIDs] = "default"
			case "benchmark multiple identifiers":
				params[storageClassParamDatastoreIDs] = "111,111"
			}
			if tc.name == "manual dynamic CephFS" || strings.HasSuffix(tc.name, "pending CephFS") {
				params["driver"] = "cephfs"
			}
			if strings.HasSuffix(tc.name, "static CephFS path") {
				params[storageClassParamSharedFilesystemPath] = "/application"
			}
			response, err := client.CreateVolume(ctx, &csi.CreateVolumeRequest{
				Name:          volumeName,
				CapacityRange: &csi.CapacityRange{RequiredBytes: volumeSize},
				VolumeCapabilities: []*csi.VolumeCapability{{
					AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
					AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
				}},
				Parameters:                params,
				AccessibilityRequirements: topology,
			})
			require.Equal(t, tc.code, status.Code(err), "%v", err)
			if strings.Contains(tc.name, "datastore alias") || tc.name == "benchmark multiple identifiers" {
				require.ErrorContains(t, err, "must select only OpenNebula datastore 111")
				require.Empty(t, provider.Calls)
			}
			if tc.name == "fresh manual nonce before response verification" || tc.name == "fresh run edit before response verification" || duringTopology {
				require.True(t, authorityChanged.Load())
			}
			if tc.name == "reuse topology changed before final image read" || tc.name == "fresh placement disabled before response verification" || disableDuringPin {
				require.Nil(t, response)
				require.ErrorContains(t, err, "provisioned disk datastore or topology changed")
			}
			if disableDuringPin {
				require.EqualValues(t, 3, imageReads.Load())
				require.EqualValues(t, 1, disabledPoolReads.Load())
			}
			if tc.name == "reuse authorized" {
				accessible := response.GetVolume().GetAccessibleTopology()
				require.Len(t, accessible, 2)
				require.Equal(t, map[string]string{opennebula.SystemDatastoreTopologyKey: "200"}, accessible[0].GetSegments())
				require.Equal(t, map[string]string{opennebula.SystemDatastoreTopologyKey: "201"}, accessible[1].GetSegments())
			}
			if tc.code == codes.OK {
				require.Equal(t, volumeName, response.GetVolume().GetVolumeId())
				if strings.HasPrefix(tc.name, "ordinary ") {
					require.NotContains(t, response.GetVolume().GetVolumeContext(), opennebula.ValidationImageIDAttribute)
				} else {
					require.Equal(t, "7", response.GetVolume().GetVolumeContext()[opennebula.ValidationImageIDAttribute])
				}
				if reuse {
					require.Zero(t, allocations.Load())
				} else {
					require.EqualValues(t, 1, allocations.Load())
				}
			} else {
				require.Nil(t, response)
				if freshLateChange {
					require.EqualValues(t, 1, allocations.Load())
				} else {
					require.Zero(t, allocations.Load())
				}
			}
			if skipLookup {
				require.Eventually(t, func() bool { return lookups.Load() == 1 }, 2*time.Second, 5*time.Millisecond)
			} else if tc.name == "scoped lookup unavailable" {
				require.EqualValues(t, 1, lookups.Load())
			}
			if sharedValidation || strings.HasSuffix(tc.name, "static CephFS path") || strings.HasSuffix(tc.name, "pending CephFS") {
				require.ErrorContains(t, err, "CephFS inventory fio is disabled in RC1")
				shared.AssertNotCalled(t, "CreateSharedVolume", mock.Anything, mock.Anything)
			}
			if tc.name == "reuse authority unavailable" {
				require.ErrorContains(t, err, "inventory read timeout")
			}
			if tc.name == "inventory benchmark get disabled" {
				require.ErrorContains(t, err, "benchmark request authority could not be read")
				require.NotContains(t, err.Error(), "private diagnostic fixture")
			}
			if tc.name == "late maintenance hold" || tc.name == "late maintenance during run read" || tc.name == "late termination during run read" {
				require.ErrorContains(t, err, "inventory authority rejected datastore")
			}
			if strings.HasSuffix(tc.name, "during run read") {
				require.False(t, mutateOnRunRead.Load())
			}
			shared.AssertExpectations(t)
			provider.AssertExpectations(t)
		})
	}
}

type unavailableValidationAuthority struct {
	fakeInventoryEligibilityProvider
}

func (*unavailableValidationAuthority) AuthorizeDatastores(context.Context, ...int) error {
	return errors.New("inventory read timeout")
}

func TestCreateVolumeReportsOnlyVerifiedDiskPlacement(t *testing.T) {
	for _, operation := range []string{"create", "clone", "reuse", "clone reuse"} {
		for _, observation := range []string{"topology changed", "foreign claim", "foreign driver", "foreign handle", "verified PV"} {
			t.Run(operation+"/"+observation, func(t *testing.T) {
				ctx := context.Background()
				provider := &MockOpenNebulaVolumeProviderTestify{}
				controller := getTestControllerServer(provider)
				controller.driver.featureGates.TopologyAccessibility = true
				node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
					Name: "fixture-node", UID: "node-uid", Labels: map[string]string{topologySystemDSLabel: "200"},
				}}
				claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
					Name: "application", Namespace: "default", UID: "fixture-claim",
					Annotations: map[string]string{"volume.kubernetes.io/selected-node": node.Name},
				}}
				pv := &corev1.PersistentVolume{
					ObjectMeta: metav1.ObjectMeta{Name: "pvc-fixture-claim", UID: "fixture-pv", ResourceVersion: "1"},
					Spec: corev1.PersistentVolumeSpec{
						ClaimRef: &corev1.ObjectReference{Namespace: claim.Namespace, Name: claim.Name, UID: claim.UID},
						PersistentVolumeSource: corev1.PersistentVolumeSource{
							CSI: &corev1.CSIPersistentVolumeSource{Driver: controller.driver.name, VolumeHandle: "pvc-fixture-claim"},
						},
					},
				}
				pv.Annotations = map[string]string{
					annotationSelectionPolicy:  "least-used",
					annotationLastAttachedNode: "previous-node",
					annotationPlacementSummary: `{"datastoreID":100,"selectionPolicy":"least-used","fallbackUsed":true,"compatibilityAwareSelection":true,"lastAttachedNode":"previous-node"}`,
				}
				switch observation {
				case "foreign claim":
					pv.Spec.ClaimRef.UID = "replacement-claim"
				case "foreign driver":
					pv.Spec.CSI.Driver = "other.csi.example"
				case "foreign handle":
					pv.Spec.CSI.VolumeHandle = "other-volume"
				}
				kube := fake.NewSimpleClientset(claim, node, pv)
				controller.driver.kubeRuntime = &KubeRuntime{client: kube, enabled: true}
				datastore := opennebula.Datastore{ID: 100, Name: "local-disk", Type: "local", Backend: "local", Category: "IMAGE", CompatibleSystemDatastores: []int{200}}
				initialResolution := provider.On("ResolveProvisioningDatastores", mock.Anything, mock.Anything).
					Return([]opennebula.Datastore{datastore}, nil).Once()
				expectedDatastore := &datastore
				if operation == "reuse" {
					expectedDatastore = nil
				} else {
					initialResolution.Twice()
				}
				result := &opennebula.VolumeCreateResult{ImageID: ptr.To(7), Datastore: datastore, CapacityBytes: volumeSize, Reused: operation == "clone reuse"}
				req := &csi.CreateVolumeRequest{
					Name: "pvc-fixture-claim", CapacityRange: &csi.CapacityRange{RequiredBytes: volumeSize},
					VolumeCapabilities: []*csi.VolumeCapability{{
						AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
						AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
					}},
					Parameters: map[string]string{
						paramPVName: "pvc-fixture-claim", paramPVCName: claim.Name, paramPVCNamespace: claim.Namespace,
						paramPVCUID:                   string(claim.UID),
						storageClassParamDatastoreIDs: "100",
					},
				}
				switch operation {
				case "clone", "clone reuse":
					result.CloneSourceImageID = ptr.To(6)
					req.VolumeContentSource = &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
						Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: "source-volume"},
					}}
					provider.On("CloneVolume", mock.Anything, req.Name, "source-volume", mock.Anything).Return(result, nil).Once()
				case "reuse":
					provider.On("VolumeExists", mock.Anything, req.Name).Return(7, volumeSize, nil).Once()
				case "create":
					provider.On("VolumeExists", mock.Anything, req.Name).Return(-1, -1, nil).Once()
					provider.On("CreateVolume", mock.Anything, req.Name, mock.Anything, mock.Anything, false, "", mock.Anything, mock.Anything).
						Return(result, nil).Once()
				}
				provider.On("InspectDiskForResponse", mock.Anything, req.Name, 7, expectedDatastore, result.CloneSourceImageID, mock.Anything).
					Return(datastore, int64(volumeSize), nil).Once().Run(func(mock.Arguments) {
					if observation == "topology changed" {
						updated := node.DeepCopy()
						updated.Labels[topologySystemDSLabel] = "201"
						require.NoError(t, kube.Tracker().Update(corev1.SchemeGroupVersion.WithResource("nodes"), updated, ""))
					}
				})
				synctest.Test(t, func(t *testing.T) {
					response, err := controller.CreateVolume(ctx, req)
					if observation == "topology changed" {
						require.Equal(t, codes.Unavailable, status.Code(err))
						require.ErrorContains(t, err, "selected claim or node topology changed")
						require.Nil(t, response)
					} else {
						require.NoError(t, err)
						require.Equal(t, req.Name, response.GetVolume().GetVolumeId())
						require.Equal(t, "100", response.GetVolume().GetVolumeContext()[annotationDatastoreID])
						if operation == "reuse" || result.Reused {
							require.NotContains(t, response.GetVolume().GetVolumeContext(), annotationSelectionPolicy)
						}
					}
				})
				var selected, patches int
				for _, action := range kube.Actions() {
					if action.Matches("create", "events") {
						event := action.(ktesting.CreateAction).GetObject().(*corev1.Event)
						require.Equal(t, claim.UID, event.InvolvedObject.UID)
						if event.Reason == eventReasonDatastoreSelected {
							selected++
						}
					}
					if action.Matches("patch", "persistentvolumes") {
						patches++
					}
				}
				current, err := kube.CoreV1().PersistentVolumes().Get(ctx, pv.Name, metav1.GetOptions{})
				require.NoError(t, err)
				if observation == "verified PV" {
					require.Equal(t, 1, patches)
					require.Equal(t, "100", current.Annotations[annotationDatastoreID])
					var summary map[string]json.RawMessage
					require.NoError(t, json.Unmarshal([]byte(current.Annotations[annotationPlacementSummary]), &summary))
					require.JSONEq(t, `"previous-node"`, string(summary["lastAttachedNode"]))
					if operation == "reuse" || result.Reused {
						require.Equal(t, "least-used", current.Annotations[annotationSelectionPolicy])
						require.JSONEq(t, `"least-used"`, string(summary["selectionPolicy"]))
						require.JSONEq(t, "true", string(summary["fallbackUsed"]))
						require.JSONEq(t, "true", string(summary["compatibilityAwareSelection"]))
					} else {
						require.JSONEq(t, "false", string(summary["fallbackUsed"]))
					}
				} else {
					require.Zero(t, patches)
					require.Equal(t, pv.Annotations, current.Annotations)
				}
				wantSelection := observation != "topology changed" && operation != "reuse" && !result.Reused
				if wantSelection {
					require.Equal(t, 1, selected)
				} else {
					require.Zero(t, selected)
				}
				metrics, err := controller.driver.metrics.registry.Gather()
				require.NoError(t, err)
				var selectionMetrics int
				for _, metric := range metrics {
					switch metric.GetName() {
					case "opennebula_csi_datastore_selection_total", "opennebula_csi_datastore_free_bytes", "opennebula_csi_datastore_total_bytes":
						selectionMetrics++
					}
				}
				if wantSelection {
					require.Equal(t, 3, selectionMetrics)
				} else {
					require.Zero(t, selectionMetrics)
				}
				provider.AssertExpectations(t)
			})
		}
	}
}

func TestCreateVolumeRejectsDiskOnConflictingTopologyNode(t *testing.T) {
	provider := &MockOpenNebulaVolumeProviderTestify{}
	cs := getTestControllerServerWithAllowedTypes(provider, nil, "local,cephfs")
	provider.On("ResolveProvisioningDatastores", mock.Anything, mock.Anything).
		Return([]opennebula.Datastore{{ID: 100, Backend: "local", Type: "local"}}, nil).Once()
	resp, err := cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "disk-volume",
		VolumeCapabilities: []*csi.VolumeCapability{{
			AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
			AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
		}},
		Parameters: selectConflictingTopologyNode(cs),
	})
	require.Nil(t, resp)
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.ErrorContains(t, err, "conflicts with verified OpenNebula topology")
	provider.AssertExpectations(t)
}

func TestAdvertisedNodeTopologyIsUsableForProvisioning(t *testing.T) {
	for _, tc := range []struct {
		name, label, override, want string
		requiredID                  int
		disabled, conflict          bool
	}{
		{name: "canonical label", label: "104", want: "104", requiredID: 104},
		{name: "exact zero agreement", label: "0", override: "0", want: "0"},
		{name: "live label takes precedence over override", label: "104", override: "0", want: "104", requiredID: 104},
		{name: "requisite conflicts with selected node", label: "104", override: "0", want: "104", requiredID: 104, conflict: true},
		{name: "absent live evidence suppresses override", override: "0"},
		{name: "malformed live evidence suppresses override", label: "0104", override: "104"},
		{name: "noncanonical label", label: "0104"},
		{name: "noncanonical override", override: "0104"},
		{name: "whitespace is not canonical", override: " 104 "},
		{name: "valid label with invalid override", label: "104", override: "104.0", want: "104", requiredID: 104},
		{name: "topology disabled", label: "104", override: "0", disabled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			node := newReadyNode("worker", true)
			node.Labels = map[string]string{topologySystemDSLabel: tc.label}
			ns := getTestNodeServer(nil)
			ns.Driver.nodeID = node.Name
			ns.Driver.featureGates.TopologyAccessibility = !tc.disabled
			ns.Driver.PluginConfig.OverrideVal(config.NodeTopologySystemDSVar, tc.override)
			ns.Driver.kubeRuntime = &KubeRuntime{client: fake.NewSimpleClientset(node), enabled: true}
			info, err := ns.NodeGetInfo(ctx, &csi.NodeGetInfoRequest{})
			require.NoError(t, err)
			topology := info.GetAccessibleTopology()
			if tc.want == "" {
				require.Nil(t, topology)
				return
			}
			require.Equal(t, map[string]string{topologySystemDSLabel: tc.want}, topology.GetSegments())

			provider := &MockOpenNebulaVolumeProviderTestify{}
			cs := getTestControllerServerWithAllowedTypes(provider, nil, "local")
			cs.driver.featureGates.TopologyAccessibility = true
			claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
				Name: "application", Namespace: "default", UID: "selected-claim",
				Annotations: map[string]string{annotationSelectedNode: info.GetNodeId()},
			}}
			cs.driver.kubeRuntime = &KubeRuntime{client: fake.NewSimpleClientset(node, claim), enabled: true}
			ds := opennebula.Datastore{ID: 100, Type: "local", Backend: "local", Category: "IMAGE", CompatibleSystemDatastores: []int{tc.requiredID}}
			selection := mock.MatchedBy(func(cfg opennebula.DatastoreSelectionConfig) bool {
				if tc.conflict {
					return len(cfg.RequiredSystemDatastores) == 0
				}
				return reflect.DeepEqual([]int{tc.requiredID}, cfg.RequiredSystemDatastores) &&
					len(cfg.PreferredSystemDatastores) == 0
			})
			const name = "pvc-selected-claim"
			resolver := provider.On("ResolveProvisioningDatastores", mock.Anything, selection).Return([]opennebula.Datastore{ds}, nil)
			if tc.conflict {
				resolver.Once()
			} else {
				resolver.Twice()
			}
			if !tc.conflict {
				provider.On("VolumeExists", mock.Anything, name).Return(-1, -1, nil).Once()
				provider.On("CreateVolume", mock.Anything, name, mock.Anything, mock.Anything, false, "", mock.Anything, selection).
					Return(&opennebula.VolumeCreateResult{ImageID: ptr.To(7), Datastore: ds}, nil).Once()
			}
			requisite := topology
			if tc.conflict {
				requisite = &csi.Topology{Segments: map[string]string{topologySystemDSLabel: "0"}}
			}
			created, err := cs.CreateVolume(ctx, &csi.CreateVolumeRequest{
				Name: name, Parameters: map[string]string{
					storageClassParamDatastoreIDs: "100", paramPVCName: claim.Name, paramPVCNamespace: claim.Namespace,
					paramPVCUID: string(claim.UID), paramPVName: name,
				},
				AccessibilityRequirements: &csi.TopologyRequirement{
					Requisite: []*csi.Topology{requisite},
					Preferred: []*csi.Topology{topology},
				},
				VolumeCapabilities: []*csi.VolumeCapability{{
					AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
					AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
				}},
			})
			if tc.conflict {
				require.Equal(t, codes.Unavailable, status.Code(err))
				require.ErrorContains(t, err, "outside CSI requisite")
				require.Nil(t, created)
				provider.AssertNotCalled(t, "CreateVolume")
			} else {
				require.NoError(t, err)
				require.Equal(t, []*csi.Topology{topology}, created.GetVolume().GetAccessibleTopology())
			}
			provider.AssertExpectations(t)
		})
	}
}

func TestCreateVolumeKeepsDiskWithinRequisiteTopology(t *testing.T) {
	malformed := &csi.Topology{Segments: map[string]string{topologySystemDSLabel: "104.0"}}
	compound := &csi.Topology{Segments: map[string]string{topologySystemDSLabel: "104", "fixture.example/zone": "east"}}
	for _, tc := range []struct {
		name, selected, drift      string
		requisite, preferred       []*csi.Topology
		required, ranking          []int
		clone, reuse, wrongBacking bool
		disabled                   bool
		code                       codes.Code
	}{
		{name: "decimal label cannot authorize allocation", requisite: []*csi.Topology{malformed}, code: codes.ResourceExhausted},
		{name: "compound term cannot authorize clone", requisite: []*csi.Topology{compound}, clone: true, code: codes.ResourceExhausted},
		{name: "empty and unusable terms cannot authorize reuse", selected: "0", requisite: []*csi.Topology{nil, malformed, compound}, reuse: true, code: codes.ResourceExhausted},
		{name: "complete alternative authorizes placement", requisite: []*csi.Topology{compound, malformed, topologyForSystemDatastore("0")}, required: []int{0}},
		{name: "unsupported preference stays advisory", preferred: []*csi.Topology{compound, malformed, topologyForSystemDatastore("0")}, ranking: []int{0}},
		{name: "selected zero drift before create", selected: "0", requisite: []*csi.Topology{topologyForSystemDatastore("104")}, code: codes.Unavailable},
		{name: "selected zero drift before clone", selected: "0", requisite: []*csi.Topology{topologyForSystemDatastore("104")}, clone: true, code: codes.Unavailable},
		{name: "selected zero drift before reuse", selected: "0", requisite: []*csi.Topology{topologyForSystemDatastore("104")}, reuse: true, code: codes.Unavailable},
		{name: "selected zero in mixed requisite", selected: "0", requisite: []*csi.Topology{topologyForSystemDatastore("104"), topologyForSystemDatastore("0")}, preferred: []*csi.Topology{topologyForSystemDatastore("104")}, required: []int{0}},
		{name: "preferred alone ranks without filtering", preferred: []*csi.Topology{topologyForSystemDatastore("104")}, ranking: []int{104}},
		{name: "clone passes preferred zero and fallback", clone: true, requisite: []*csi.Topology{topologyForSystemDatastore("104"), topologyForSystemDatastore("0")},
			preferred: []*csi.Topology{topologyForSystemDatastore("0"), topologyForSystemDatastore("104")}, required: []int{104, 0}, ranking: []int{0, 104}},
		{name: "selected node missing", selected: "104", drift: "missing node", code: codes.Unavailable},
		{name: "selected node topology malformed", selected: "014", code: codes.Unavailable},
		{name: "selected node stale inventory", selected: "104", drift: "stale", clone: true, code: codes.Unavailable},
		{name: "claim read failed before disk reuse", selected: "104", drift: "claim read", reuse: true, code: codes.Unavailable},
		{name: "selected zero without requisite", selected: "0", required: []int{0}},
		{name: "zero requisite without selected node", requisite: []*csi.Topology{topologyForSystemDatastore("0")}, required: []int{0}, reuse: true},
		{name: "existing disk outside requisite", requisite: []*csi.Topology{topologyForSystemDatastore("0")}, required: []int{0}, reuse: true, wrongBacking: true, code: codes.Unavailable},
		{name: "disabled creates on unlabeled selected node", selected: "unlabeled", requisite: []*csi.Topology{malformed}, disabled: true},
		{name: "disabled clones on unlabeled selected node", selected: "unlabeled", clone: true, disabled: true},
		{name: "disabled reuses on unlabeled selected node", selected: "unlabeled", reuse: true, disabled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := &MockOpenNebulaVolumeProviderTestify{}
			cs := getTestControllerServerWithAllowedTypes(provider, nil, "local")
			cs.driver.featureGates.TopologyAccessibility = !tc.disabled
			const volume = "topology-volume"
			params := map[string]string{storageClassParamDatastoreIDs: "100"}
			if tc.selected != "" {
				node := newReadyNode("worker", true)
				node.Labels = map[string]string{topologySystemDSLabel: tc.selected}
				if tc.selected == "unlabeled" {
					node.Labels = nil
				}
				claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
					Namespace: "default", Name: "claim", UID: "selected-claim-uid", Annotations: map[string]string{annotationSelectedNode: node.Name},
				}}
				client := fake.NewSimpleClientset(node, claim)
				cs.driver.kubeRuntime = &KubeRuntime{client: client, enabled: true}
				switch tc.drift {
				case "missing node":
					require.NoError(t, client.CoreV1().Nodes().Delete(context.Background(), node.Name, metav1.DeleteOptions{}))
				case "stale":
					node.UID, node.Labels = "new-node", nil
					_, err := client.CoreV1().Nodes().Update(context.Background(), node, metav1.UpdateOptions{})
					require.NoError(t, err)
					cs.driver.kubeRuntime.inventoryClient = newInventoryFakeClient(t, &inventoryv1alpha1.OpenNebulaNode{
						ObjectMeta: metav1.ObjectMeta{Name: node.Name},
						Status: inventoryv1alpha1.OpenNebulaNodeStatus{
							Kubernetes: inventoryv1alpha1.OpenNebulaNodeKubernetesStatus{UID: "old-node"},
							Storage:    inventoryv1alpha1.OpenNebulaNodeStorageStatus{TopologySystemDatastore: "104"},
						},
					})
				case "claim read":
					client.PrependReactor("get", "persistentvolumeclaims", func(ktesting.Action) (bool, runtime.Object, error) {
						return true, nil, fmt.Errorf("claim request timed out")
					})
				}
				params[paramPVCName], params[paramPVCNamespace] = claim.Name, claim.Namespace
			}
			selection := mock.MatchedBy(func(cfg opennebula.DatastoreSelectionConfig) bool {
				return reflect.DeepEqual(tc.required, cfg.RequiredSystemDatastores) &&
					reflect.DeepEqual(tc.ranking, cfg.PreferredSystemDatastores)
			})
			ds := opennebula.Datastore{ID: 100, Type: "local", Backend: "local", Category: "IMAGE", CompatibleSystemDatastores: []int{0}}
			resolver := provider.On("ResolveProvisioningDatastores", mock.Anything, selection).Return([]opennebula.Datastore{ds}, nil)
			if !tc.reuse && tc.code == codes.OK {
				resolver.Twice()
			} else {
				resolver.Once()
			}
			if tc.reuse && (tc.code == codes.OK || tc.wrongBacking) {
				cs.volumeProvider = staleAttachmentTestProvider{provider}
				provider.On("VolumeExists", mock.Anything, volume).Return(7, volumeSize, nil).Once()
				existing := ds
				if tc.wrongBacking {
					existing.CompatibleSystemDatastores = []int{104}
				}
				provider.On("InspectDiskForResponse", mock.Anything, volume, 7, (*opennebula.Datastore)(nil), (*int)(nil), selection).Return(existing, int64(volumeSize), nil).Once()
			} else if tc.clone && tc.code == codes.OK {
				provider.On("CloneVolume", mock.Anything, volume, "source", selection).
					Return(&opennebula.VolumeCreateResult{ImageID: ptr.To(7), CloneSourceImageID: ptr.To(6), Datastore: ds}, nil).Once()
			} else if tc.code == codes.OK {
				provider.On("VolumeExists", mock.Anything, volume).Return(-1, -1, nil).Once()
				provider.On("CreateVolume", mock.Anything, volume, mock.Anything, mock.Anything, false, "", mock.Anything, selection).
					Return(&opennebula.VolumeCreateResult{ImageID: ptr.To(7), Datastore: ds}, nil).Once()
			}

			req := &csi.CreateVolumeRequest{
				Name: volume, Parameters: params,
				CapacityRange:             &csi.CapacityRange{RequiredBytes: volumeSize},
				AccessibilityRequirements: &csi.TopologyRequirement{Requisite: tc.requisite, Preferred: tc.preferred},
				VolumeCapabilities: []*csi.VolumeCapability{{
					AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
					AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
				}},
			}
			if tc.clone {
				req.VolumeContentSource = &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
					Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: "source"},
				}}
			}
			_, err := cs.CreateVolume(context.Background(), req)
			require.Equal(t, tc.code, status.Code(err), "%v", err)
			if tc.disabled {
				for _, action := range cs.driver.kubeRuntime.client.(*fake.Clientset).Actions() {
					require.NotEqual(t, "nodes", action.GetResource().Resource)
				}
			}
			provider.AssertExpectations(t)
		})
	}
}

func TestCreateVolumeRejectsWrongClaimWithUnsupportedRequisite(t *testing.T) {
	provider := &MockOpenNebulaVolumeProviderTestify{}
	shared := &MockSharedFilesystemProviderTestify{}
	cs := getTestControllerServerWithAllowedTypes(provider, shared, "cephfs")
	params := selectConflictingTopologyNode(cs)
	params[paramPVCUID] = "predecessor-claim-uid"
	response, err := cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name:               "cephfs-claim",
		Parameters:         params,
		VolumeCapabilities: []*csi.VolumeCapability{newPublishReq("cephfs-claim", "node").VolumeCapability},
		AccessibilityRequirements: &csi.TopologyRequirement{Requisite: []*csi.Topology{
			{Segments: map[string]string{"topology.kubernetes.io/zone": "east"}},
		}},
	})
	require.Nil(t, response)
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.ErrorContains(t, err, "selected claim incarnation")
	require.Empty(t, provider.Calls)
	require.Empty(t, shared.Calls)
}

func TestCreateVolumeHoldsCephFSWhenClaimIncarnationIsLost(t *testing.T) {
	for _, stage := range []string{"absent", "terminating", "replaced before reply"} {
		t.Run(stage, func(t *testing.T) {
			ctx := context.Background()
			provider := &MockOpenNebulaVolumeProviderTestify{}
			shared := &MockSharedFilesystemProviderTestify{}
			cs := getTestControllerServerWithAllowedTypes(provider, shared, "cephfs")
			cs.driver.featureGates.TopologyAccessibility = false
			claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
				Namespace: "default", Name: "shared-claim", UID: "original-claim",
			}}
			kube := fake.NewSimpleClientset()
			pvcs := kube.CoreV1().PersistentVolumeClaims(claim.Namespace)
			if stage != "absent" {
				if stage == "terminating" {
					now := metav1.Now()
					claim.DeletionTimestamp = &now
				}
				_, err := pvcs.Create(ctx, claim, metav1.CreateOptions{})
				require.NoError(t, err)
			}
			cs.driver.kubeRuntime = &KubeRuntime{client: kube, enabled: true}
			datastore := opennebula.Datastore{ID: 100, Backend: "cephfs", Type: "cephfs"}
			provider.On("ResolveProvisioningDatastores", mock.Anything, mock.Anything).
				Return([]opennebula.Datastore{datastore}, nil).Once()
			if stage == "replaced before reply" {
				shared.On("CreateSharedVolume", mock.Anything, mock.Anything).
					Return(&opennebula.SharedVolumeCreateResult{VolumeID: "cephfs:original", Datastore: datastore}, nil).
					Once().Run(func(args mock.Arguments) {
					selection := args.Get(1).(opennebula.SharedVolumeRequest).Selection
					require.NotNil(t, selection.RecheckProvisioningClaim)
					require.NoError(t, selection.CheckProvisioningClaim(ctx))
					require.NoError(t, pvcs.Delete(ctx, claim.Name, metav1.DeleteOptions{}))
					replacement := claim.DeepCopy()
					replacement.UID = "replacement-claim"
					_, err := pvcs.Create(ctx, replacement, metav1.CreateOptions{})
					require.NoError(t, err)
				})
			}
			response, err := cs.CreateVolume(ctx, &csi.CreateVolumeRequest{
				Name: "cephfs-claim",
				Parameters: map[string]string{
					storageClassParamDatastoreIDs: "100", paramPVCNamespace: claim.Namespace, paramPVCName: claim.Name,
				},
				VolumeCapabilities: []*csi.VolumeCapability{newPublishReq("cephfs-claim", "node").VolumeCapability},
			})
			require.Nil(t, response)
			require.Equal(t, codes.Unavailable, status.Code(err), "%v", err)
			require.ErrorContains(t, err, "claim incarnation")
			provider.AssertExpectations(t)
			shared.AssertExpectations(t)
		})
	}
}

func TestCreateVolumeRejectionEventsStayWithRequestClaim(t *testing.T) {
	const uid = "20e586e1-da88-448a-a6ed-1c855822bc75"
	for _, stage := range []string{"configuration", "candidate resolution", "disk allocation"} {
		for _, identity := range []string{"canonical", "explicit", "replaced", "unverified", "conflicting"} {
			t.Run(stage+"/"+identity, func(t *testing.T) {
				ctx := context.Background()
				provider := &MockOpenNebulaVolumeProviderTestify{}
				cs := getTestControllerServer(provider)
				cs.driver.featureGates.TopologyAccessibility = false
				claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
					Namespace: "default", Name: "application", UID: uid,
				}}
				params := map[string]string{
					storageClassParamDatastoreIDs: "100", paramPVCNamespace: claim.Namespace, paramPVCName: claim.Name,
				}
				name := "pvc-" + uid
				switch identity {
				case "explicit":
					name, params[paramPVCUID] = "custom-volume", uid
				case "replaced":
					claim.UID = "replacement-claim"
				case "unverified":
					name = "custom-volume"
				case "conflicting":
					params[paramPVCUID] = "replacement-claim"
					claim.UID = "replacement-claim"
				}
				kube := fake.NewSimpleClientset(claim)
				cs.driver.kubeRuntime = &KubeRuntime{client: kube, enabled: true}
				rejected := opennebula.NewDatastoreConfigError("fixture datastore rejected")
				switch stage {
				case "configuration":
					params[storageClassParamDatastoreIDs] = ","
				case "candidate resolution":
					provider.On("ResolveProvisioningDatastores", mock.Anything, mock.Anything).Return([]opennebula.Datastore(nil), rejected).Once()
				case "disk allocation":
					ds := opennebula.Datastore{ID: 100, Backend: "local", Type: "local"}
					provider.On("ResolveProvisioningDatastores", mock.Anything, mock.Anything).Return([]opennebula.Datastore{ds}, nil).Once()
					provider.On("VolumeExists", mock.Anything, name).Return(-1, -1, nil).Once()
					provider.On("CreateVolume", mock.Anything, name, mock.Anything, mock.Anything, false, "xfs", mock.Anything, mock.Anything).
						Return((*opennebula.VolumeCreateResult)(nil), rejected).Once()
				}
				res, err := cs.CreateVolume(ctx, &csi.CreateVolumeRequest{
					Name: name, Parameters: params,
					VolumeCapabilities: []*csi.VolumeCapability{newPublishReq(name, "node").VolumeCapability},
				})
				require.Nil(t, res)
				require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
				events, err := kube.CoreV1().Events(claim.Namespace).List(ctx, metav1.ListOptions{})
				require.NoError(t, err)
				if identity == "canonical" || identity == "explicit" {
					require.Len(t, events.Items, 1)
					event := events.Items[0]
					require.EqualValues(t, uid, event.InvolvedObject.UID)
					require.Equal(t, eventReasonDatastoreRejected, event.Reason)
					require.Equal(t, corev1.EventTypeWarning, event.Type)
				} else {
					require.Empty(t, events.Items)
				}
				provider.AssertExpectations(t)
			})
		}
	}
}

func TestCreateVolumeCephFSEventsStayWithVerifiedClaim(t *testing.T) {
	const uid = "20e586e1-da88-448a-a6ed-1c855822bc75"
	for _, operation := range []string{"create", "clone", "restore", "create rejected", "reuse create", "reuse clone", "reuse restore"} {
		for _, replaced := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/replaced=%t", operation, replaced), func(t *testing.T) {
				ctx := context.Background()
				operation, reused := strings.CutPrefix(operation, "reuse ")
				provider := &MockOpenNebulaVolumeProviderTestify{}
				shared := &MockSharedFilesystemProviderTestify{}
				cs := getTestControllerServerWithAllowedTypes(provider, shared, "cephfs")
				cs.driver.featureGates.CephFSClones = true
				cs.driver.featureGates.CephFSSnapshots = true
				claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
					Namespace: "default", Name: "shared-claim", UID: uid,
				}}
				pv := &corev1.PersistentVolume{
					ObjectMeta: metav1.ObjectMeta{Name: "pvc-" + uid, UID: "pv-uid", ResourceVersion: "1", Annotations: map[string]string{
						annotationPlacementSummary: `{"selectionPolicy":"least-used","fallbackUsed":true}`,
					}},
					Spec: corev1.PersistentVolumeSpec{
						ClaimRef: &corev1.ObjectReference{Namespace: claim.Namespace, Name: claim.Name, UID: claim.UID},
						PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{
							Driver: DefaultDriverName, VolumeHandle: "cephfs:fixture",
						}},
					},
				}
				kube := fake.NewSimpleClientset(claim, pv)
				cs.driver.kubeRuntime = &KubeRuntime{client: kube, enabled: true}
				ds := opennebula.Datastore{ID: 100, Backend: "cephfs", Type: "cephfs"}
				provider.On("ResolveProvisioningDatastores", mock.Anything, mock.Anything).Return([]opennebula.Datastore{ds}, nil).Once()
				req := &csi.CreateVolumeRequest{
					Name: "pvc-" + uid,
					Parameters: map[string]string{
						storageClassParamDatastoreIDs: "100", paramPVCNamespace: claim.Namespace, paramPVCName: claim.Name, paramPVName: pv.Name,
					},
					VolumeCapabilities: []*csi.VolumeCapability{newPublishReq("shared-claim", "node").VolumeCapability},
				}
				method := "CreateSharedVolume"
				reasons := []string{eventReasonDatastoreFallback, eventReasonDatastoreSelected}
				result := &opennebula.SharedVolumeCreateResult{VolumeID: "cephfs:fixture", Datastore: ds, Reused: reused, FallbackUsed: !reused}
				var providerErr error
				wantCode := codes.OK
				switch operation {
				case "clone":
					req.VolumeContentSource = &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
						Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: "cephfs:source"},
					}}
				case "restore":
					req.VolumeContentSource = &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Snapshot{
						Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: "cephfs-snapshot:fixture"},
					}}
				case "create rejected":
					_, providerErr = opennebula.DecodeSharedVolumeSnapshotID("cephfs-snapshot:invalid")
					require.True(t, opennebula.IsDatastoreConfigError(providerErr))
					result, wantCode = nil, codes.InvalidArgument
					reasons = []string{eventReasonDatastoreRejected}
				}
				if req.VolumeContentSource != nil {
					method = "CloneSharedVolume"
					reasons = append([]string{eventReasonCloneCreated}, reasons...)
				}
				if reused {
					reasons = nil
				}
				if replaced {
					reasons = nil
					if wantCode == codes.OK {
						wantCode = codes.Unavailable
					}
				}
				shared.On(method, mock.Anything, mock.Anything).Return(result, providerErr).Once().Run(func(mock.Arguments) {
					if replaced {
						pvcs := kube.CoreV1().PersistentVolumeClaims(claim.Namespace)
						require.NoError(t, pvcs.Delete(ctx, claim.Name, metav1.DeleteOptions{}))
						replacement := claim.DeepCopy()
						replacement.UID = "replacement-claim"
						_, err := pvcs.Create(ctx, replacement, metav1.CreateOptions{})
						require.NoError(t, err)
					}
				})
				synctest.Test(t, func(t *testing.T) {
					response, err := cs.CreateVolume(ctx, req)
					require.Equal(t, wantCode, status.Code(err), "%v", err)
					if wantCode != codes.OK {
						require.Nil(t, response)
					} else if reused {
						require.NotContains(t, response.GetVolume().GetVolumeContext(), annotationSelectionPolicy)
					}
				})
				var actual []string
				for _, action := range kube.Actions() {
					if action.Matches("create", "events") {
						event := action.(ktesting.CreateAction).GetObject().(*corev1.Event)
						require.EqualValues(t, uid, event.InvolvedObject.UID)
						actual = append(actual, event.Reason)
					}
				}
				require.Equal(t, reasons, actual)
				if reused && !replaced {
					current, err := kube.CoreV1().PersistentVolumes().Get(ctx, pv.Name, metav1.GetOptions{})
					require.NoError(t, err)
					require.Equal(t, "100", current.Annotations[annotationDatastoreID])
					require.JSONEq(t, `{"datastoreID":100,"selectionPolicy":"least-used","fallbackUsed":true}`, current.Annotations[annotationPlacementSummary])
				}
				provider.AssertExpectations(t)
				shared.AssertExpectations(t)
			})
		}
	}
}

func TestCreateVolumeCreatesSharedFilesystemVolumeForRWX(t *testing.T) {
	mockProvider := &MockOpenNebulaVolumeProviderTestify{}
	sharedProvider := &MockSharedFilesystemProviderTestify{}
	cs := getTestControllerServerWithAllowedTypes(mockProvider, sharedProvider, "local,cephfs")
	parameters := selectConflictingTopologyNode(cs)
	mockProvider.On("ResolveProvisioningDatastores", mock.Anything, opennebula.DatastoreSelectionConfig{
		Identifiers:  []string{"100"},
		Policy:       opennebula.DatastoreSelectionPolicyLeastUsed,
		AllowedTypes: []string{"local", "cephfs"},
	}).Return([]opennebula.Datastore{{
		ID:      100,
		Name:    "cephfs-file",
		Backend: "cephfs",
		Type:    "cephfs",
	}}, nil)

	expected := opennebula.SharedVolumeRequest{
		Name:      "rwx-volume",
		SizeBytes: int64(1024 * 1024 * 1024),
		Selection: opennebula.DatastoreSelectionConfig{
			RequiredBytes: 1 << 30,
			Identifiers:   []string{"100"},
			Policy:        opennebula.DatastoreSelectionPolicyLeastUsed,
			AllowedTypes:  []string{"local", "cephfs"},
		},
		Parameters: parameters,
		Secrets: map[string]string{
			"adminID":  "csi-admin",
			"adminKey": "super-secret",
		},
	}
	sharedProvider.On("CreateSharedVolume", mock.Anything, mock.MatchedBy(func(req opennebula.SharedVolumeRequest) bool {
		if req.Selection.RecheckProvisioningClaim == nil {
			return false
		}
		req.Selection.RecheckProvisioningClaim = nil
		return reflect.DeepEqual(expected, req)
	})).Return(&opennebula.SharedVolumeCreateResult{
		VolumeID:      "cephfs:eyJiYWNrZW5kIjoiY2VwaGZzIiwiZGF0YXN0b3JlSUQiOjEwMCwiZnNOYW1lIjoiY2VwaGZzIiwibW9kZSI6ImR5bmFtaWMiLCJzdWJ2b2x1bWVHcm91cCI6ImNzaSIsInN1YnBhdGgiOiIvdm9sdW1lcy9jc2ktcHZjIn0",
		CapacityBytes: int64(1024 * 1024 * 1024),
		Datastore:     opennebula.Datastore{ID: 100, Name: "cephfs-file", Backend: "cephfs", CompatibleSystemDatastores: []int{104}},
		Metadata: opennebula.SharedVolumeMetadata{
			Backend: "cephfs",
			Mode:    opennebula.SharedVolumeModeDynamic,
		},
	}, nil)

	resp, err := cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		AccessibilityRequirements: &csi.TopologyRequirement{Requisite: []*csi.Topology{
			{Segments: map[string]string{"topology.kubernetes.io/zone": "east"}},
		}},
		Name: "rwx-volume",
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: int64(1024 * 1024 * 1024),
		},
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{FsType: "xfs"},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
				},
			},
		},
		Parameters: parameters,
		Secrets: map[string]string{
			"adminID":  "csi-admin",
			"adminKey": "super-secret",
		},
	})

	require.NoError(t, err)
	require.Empty(t, resp.GetVolume().GetAccessibleTopology())
	assert.Equal(t, "cephfs:eyJiYWNrZW5kIjoiY2VwaGZzIiwiZGF0YXN0b3JlSUQiOjEwMCwiZnNOYW1lIjoiY2VwaGZzIiwibW9kZSI6ImR5bmFtaWMiLCJzdWJ2b2x1bWVHcm91cCI6ImNzaSIsInN1YnBhdGgiOiIvdm9sdW1lcy9jc2ktcHZjIn0", resp.GetVolume().GetVolumeId())
	assert.Equal(t, resp.GetVolume().GetVolumeId(), resp.GetVolume().GetVolumeContext()[volumeContextUUID])
	assert.Equal(t, "cephfs", resp.GetVolume().GetVolumeContext()[annotationBackend])
	assert.Equal(t, "100", resp.GetVolume().GetVolumeContext()[annotationDatastoreID])
	assert.Equal(t, "cephfs-file", resp.GetVolume().GetVolumeContext()[annotationDatastoreName])
	assert.Equal(t, "least-used", resp.GetVolume().GetVolumeContext()[annotationSelectionPolicy])
	mockProvider.AssertExpectations(t)
	sharedProvider.AssertExpectations(t)
}

func TestCreateVolumeCreatesSharedFilesystemVolumeForCephFSRWO(t *testing.T) {
	mockProvider := &MockOpenNebulaVolumeProviderTestify{}
	sharedProvider := &MockSharedFilesystemProviderTestify{}
	cs := getTestControllerServerWithAllowedTypes(mockProvider, sharedProvider, "local,cephfs")
	mockProvider.On("ResolveProvisioningDatastores", mock.Anything, opennebula.DatastoreSelectionConfig{
		Identifiers:  []string{"100"},
		Policy:       opennebula.DatastoreSelectionPolicyLeastUsed,
		AllowedTypes: []string{"local", "cephfs"},
	}).Return([]opennebula.Datastore{{
		ID:      100,
		Name:    "cephfs-file",
		Backend: "cephfs",
		Type:    "cephfs",
	}}, nil)

	sharedProvider.On("CreateSharedVolume", mock.Anything, opennebula.SharedVolumeRequest{
		Name:      "rwo-cephfs",
		SizeBytes: 512 << 20,
		Selection: opennebula.DatastoreSelectionConfig{
			LimitBytes:   512 << 20,
			Identifiers:  []string{"100"},
			Policy:       opennebula.DatastoreSelectionPolicyLeastUsed,
			AllowedTypes: []string{"local", "cephfs"},
		},
		Parameters: map[string]string{
			storageClassParamDatastoreIDs:          "100",
			storageClassParamSharedFilesystemGroup: "csi",
		},
		Secrets: map[string]string{
			"adminID":  "csi-admin",
			"adminKey": "super-secret",
		},
	}).Return(&opennebula.SharedVolumeCreateResult{
		VolumeID:      "cephfs:rwo",
		CapacityBytes: 256 << 20,
		Datastore:     opennebula.Datastore{ID: 100, Name: "cephfs-file"},
		Metadata: opennebula.SharedVolumeMetadata{
			Backend: "cephfs",
			Mode:    opennebula.SharedVolumeModeDynamic,
		},
	}, nil)

	resp, err := cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "rwo-cephfs",
		CapacityRange: &csi.CapacityRange{
			LimitBytes: 512 << 20,
		},
		VolumeCapabilities: []*csi.VolumeCapability{{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{FsType: "xfs"},
			},
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
		}},
		Parameters: map[string]string{
			storageClassParamDatastoreIDs:          "100",
			storageClassParamSharedFilesystemGroup: "csi",
		},
		Secrets: map[string]string{
			"adminID":  "csi-admin",
			"adminKey": "super-secret",
		},
	})

	assert.NoError(t, err)
	assert.Equal(t, "cephfs:rwo", resp.GetVolume().GetVolumeId())
	require.EqualValues(t, 256<<20, resp.GetVolume().GetCapacityBytes())
	mockProvider.AssertExpectations(t)
	sharedProvider.AssertExpectations(t)
}

func TestCreateVolumeRejectsMixedBackendsBeforeTopologyFiltering(t *testing.T) {
	const sharedDatastore = `<DATASTORE><ID>300</ID><NAME>shared</NAME><TYPE>2</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>shared</TM_MAD><STATE>0</STATE><FREE_MB>10000</FREE_MB><TOTAL_MB>20000</TOTAL_MB><TEMPLATE><TYPE>FILE_DS</TYPE><SPARKAI_CSI_SHARE_BACKEND>cephfs</SPARKAI_CSI_SHARE_BACKEND><SPARKAI_CSI_CEPHFS_FS_NAME>fixture</SPARKAI_CSI_CEPHFS_FS_NAME><SPARKAI_CSI_CEPHFS_ROOT_PATH>/kubernetes</SPARKAI_CSI_CEPHFS_ROOT_PATH><SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP>csi</SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP><CEPH_HOST>fixture.invalid</CEPH_HOST></TEMPLATE></DATASTORE>`
	for _, operation := range []string{"create", "clone", "restore"} {
		for _, topology := range []string{"no constraints", "incompatible", "ambiguous"} {
			t.Run(operation+"/"+topology, func(t *testing.T) {
				provider, wire := nodeAttachmentProvider(t)
				required := "999"
				if topology == "ambiguous" {
					required = "200"
				}
				wire.mu.Lock()
				wire.alterDatastorePool = func(body string) string {
					body = strings.Replace(body, "</DATASTORE>", "<TEMPLATE><COMPATIBLE_SYS_DS>200</COMPATIBLE_SYS_DS></TEMPLATE></DATASTORE>", 1)
					add := sharedDatastore
					if topology == "ambiguous" {
						add += `<DATASTORE><ID>200</ID><NAME>duplicate-system</NAME><TYPE>SYSTEM</TYPE><TM_MAD>ssh</TM_MAD><STATE>0</STATE></DATASTORE>`
					}
					return strings.Replace(body, "</DATASTORE_POOL>", add+"</DATASTORE_POOL>", 1)
				}
				wire.mu.Unlock()
				shared := &MockSharedFilesystemProviderTestify{}
				cs := getTestControllerServerWithAllowedTypes(&MockOpenNebulaVolumeProviderTestify{}, shared, "local,cephfs")
				cs.volumeProvider = provider
				cs.driver.featureGates.TopologyAccessibility = true
				cs.driver.featureGates.CephFSClones = true
				cs.driver.featureGates.CephFSSnapshots = true
				req := &csi.CreateVolumeRequest{
					Name: "mixed", Parameters: map[string]string{storageClassParamDatastoreIDs: "100,300"},
					VolumeCapabilities: []*csi.VolumeCapability{newPublishReq("mixed", "node").VolumeCapability},
					AccessibilityRequirements: &csi.TopologyRequirement{Requisite: []*csi.Topology{
						topologyForSystemDatastore(required),
					}},
				}
				if topology == "no constraints" {
					req.AccessibilityRequirements = nil
				}
				result := &opennebula.SharedVolumeCreateResult{VolumeID: "cephfs:fixture"}
				if operation == "create" {
					shared.On("CreateSharedVolume", mock.Anything, mock.Anything).Return(result, nil).Maybe()
				} else {
					shared.On("CloneSharedVolume", mock.Anything, mock.Anything).Return(result, nil).Maybe()
					if operation == "clone" {
						req.VolumeContentSource = &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
							Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: "cephfs:source"},
						}}
					} else {
						req.VolumeContentSource = &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Snapshot{
							Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: "cephfs-snapshot:fixture"},
						}}
					}
				}
				res, err := cs.CreateVolume(context.Background(), req)
				require.Nil(t, res)
				require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
				require.ErrorContains(t, err, "mixes CephFS and disk datastores")
				require.Empty(t, shared.Calls)
				wire.mu.Lock()
				defer wire.mu.Unlock()
				require.Empty(t, wire.mutations)
			})
		}
	}
}

func TestControllerGetCapabilitiesIncludesCloneAndListSnapshots(t *testing.T) {
	cs := getTestControllerServer(&MockOpenNebulaVolumeProviderTestify{})

	resp, err := cs.ControllerGetCapabilities(context.Background(), &csi.ControllerGetCapabilitiesRequest{})
	assert.NoError(t, err)

	var cloneCap bool
	var listSnapshotsCap bool
	for _, capability := range resp.GetCapabilities() {
		rpc := capability.GetRpc()
		if rpc == nil {
			continue
		}
		if rpc.GetType() == csi.ControllerServiceCapability_RPC_CLONE_VOLUME {
			cloneCap = true
		}
		if rpc.GetType() == csi.ControllerServiceCapability_RPC_LIST_SNAPSHOTS {
			listSnapshotsCap = true
		}
	}

	assert.True(t, cloneCap, "controller must advertise CLONE_VOLUME capability")
	assert.True(t, listSnapshotsCap, "controller must advertise LIST_SNAPSHOTS capability")
}

func TestCreateVolumeIncludesAccessibleTopologyWhenEnabled(t *testing.T) {
	mockProvider := &MockOpenNebulaVolumeProviderTestify{}
	sharedProvider := &MockSharedFilesystemProviderTestify{}
	pluginConfig := config.LoadConfiguration()
	pluginConfig.OverrideVal(config.DefaultDatastoresVar, "100")
	pluginConfig.OverrideVal(config.AllowedDatastoreTypesVar, "local")

	driver := &Driver{
		name:               DefaultDriverName,
		version:            driverVersion,
		grpcServerEndpoint: DefaultGRPCServerEndpoint,
		nodeID:             "test-controller-id",
		PluginConfig:       pluginConfig,
		featureGates: FeatureGates{
			TopologyAccessibility: true,
		},
	}

	datastore := opennebula.Datastore{
		ID:                         100,
		Name:                       "image-ds",
		Type:                       "local",
		Backend:                    "local",
		Category:                   "IMAGE",
		CompatibleSystemDatastores: []int{111, 112},
	}
	mockProvider.On("ResolveProvisioningDatastores", mock.Anything, mock.Anything).
		Return([]opennebula.Datastore{datastore}, nil).Twice()

	mockProvider.On("VolumeExists", mock.Anything, "topology-volume").Return(-1, -1, nil)
	mockProvider.On(
		"CreateVolume",
		mock.Anything,
		"topology-volume",
		int64(1024*1024*1024),
		mock.Anything,
		false,
		"",
		map[string]string{"devPrefix": "sd"},
		opennebula.DatastoreSelectionConfig{
			VerifyProvisionedTopology: true,
			Identifiers:               []string{"100"},
			Policy:                    opennebula.DatastoreSelectionPolicyLeastUsed,
			AllowedTypes:              []string{"local"},
		},
	).Return(&opennebula.VolumeCreateResult{
		ImageID:       ptr.To(7),
		Datastore:     datastore,
		CapacityBytes: int64(1024 * 1024 * 1024),
	}, nil)

	cs := getTestControllerServerWithDriver(mockProvider, sharedProvider, driver)
	resp, err := cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "topology-volume",
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: int64(1024 * 1024 * 1024),
		},
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
		Parameters: map[string]string{
			storageClassParamDatastoreIDs: "100",
		},
	})

	assert.NoError(t, err)
	if assert.Len(t, resp.GetVolume().GetAccessibleTopology(), 2) {
		assert.Equal(t, "111", resp.GetVolume().GetAccessibleTopology()[0].Segments[topologySystemDSLabel])
		assert.Equal(t, "112", resp.GetVolume().GetAccessibleTopology()[1].Segments[topologySystemDSLabel])
	}
	mockProvider.AssertExpectations(t)
}

func TestCreateVolumePassesSelectedTopologyToDatastoreSelection(t *testing.T) {
	mockProvider := &MockOpenNebulaVolumeProviderTestify{}
	sharedProvider := &MockSharedFilesystemProviderTestify{}
	pluginConfig := config.LoadConfiguration()
	pluginConfig.OverrideVal(config.DefaultDatastoresVar, "131")
	pluginConfig.OverrideVal(config.AllowedDatastoreTypesVar, "local")

	driver := &Driver{
		name:               DefaultDriverName,
		version:            driverVersion,
		grpcServerEndpoint: DefaultGRPCServerEndpoint,
		nodeID:             "test-controller-id",
		PluginConfig:       pluginConfig,
		metrics:            NewDriverMetrics(driverVersion, "test"),
		featureGates: FeatureGates{
			TopologyAccessibility: true,
		},
	}

	expectedSelection := opennebula.DatastoreSelectionConfig{
		VerifyProvisionedTopology: true,
		Identifiers:               []string{"131"},
		Policy:                    opennebula.DatastoreSelectionPolicyLeastUsed,
		AllowedTypes:              []string{"local"},
		RequiredSystemDatastores:  []int{123},
		PreferredSystemDatastores: []int{104},
	}
	datastore := opennebula.Datastore{ID: 131, Name: "PRODKUBE2", Type: "local", Backend: "local", Category: "IMAGE"}
	mockProvider.On("ResolveProvisioningDatastores", mock.Anything, mock.Anything).
		Return([]opennebula.Datastore{datastore}, nil).Twice()

	mockProvider.On("VolumeExists", mock.Anything, "topology-filtered-volume").Return(-1, -1, nil)
	mockProvider.On(
		"CreateVolume",
		mock.Anything,
		"topology-filtered-volume",
		int64(1024*1024*1024),
		mock.Anything,
		false,
		"",
		map[string]string{"devPrefix": "sd"},
		expectedSelection,
	).Return(&opennebula.VolumeCreateResult{
		ImageID:       ptr.To(7),
		Datastore:     datastore,
		CapacityBytes: int64(1024 * 1024 * 1024),
	}, nil)

	cs := getTestControllerServerWithDriver(mockProvider, sharedProvider, driver)
	_, err := cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "topology-filtered-volume",
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: int64(1024 * 1024 * 1024),
		},
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
		Parameters: map[string]string{
			storageClassParamDatastoreIDs: "131",
		},
		AccessibilityRequirements: &csi.TopologyRequirement{
			Requisite: []*csi.Topology{topologyForSystemDatastore("123")},
			Preferred: []*csi.Topology{topologyForSystemDatastore("104")},
		},
	})

	assert.NoError(t, err)
	mockProvider.AssertExpectations(t)
}

func TestCreateVolumeRejectsReadWriteManyBlockVolume(t *testing.T) {
	mockProvider := &MockOpenNebulaVolumeProviderTestify{}
	sharedProvider := &MockSharedFilesystemProviderTestify{}
	cs := getTestControllerServerWithAllowedTypes(mockProvider, sharedProvider, "local,cephfs")

	_, err := cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "rwx-block-volume",
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: int64(1024 * 1024 * 1024),
		},
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Block{
					Block: &csi.VolumeCapability_BlockVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
				},
			},
		},
		Parameters: map[string]string{
			storageClassParamDatastoreIDs: "100",
		},
	})

	assert.Error(t, err)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	assert.Contains(t, err.Error(), "filesystem volume capability")
	mockProvider.AssertExpectations(t)
	sharedProvider.AssertExpectations(t)
}

func TestCreateVolumeClonesFromSourceVolume(t *testing.T) {
	const requiredCapacity = int64(1024 * 1024 * 1024)
	const verifiedCapacity = requiredCapacity + 64*1024*1024
	mockProvider := &MockOpenNebulaVolumeProviderTestify{}
	sharedProvider := &MockSharedFilesystemProviderTestify{}
	cs := getTestControllerServerWithAllowedTypes(mockProvider, sharedProvider, "local")

	datastore := opennebula.Datastore{ID: 100, Name: "fast-local", Type: "local", Backend: "local", Category: "IMAGE"}
	mockProvider.On("ResolveProvisioningDatastores", mock.Anything, mock.Anything).
		Return([]opennebula.Datastore{datastore}, nil).Twice()

	mockProvider.On("CloneVolume", mock.Anything, "clone-volume", "source-volume", opennebula.DatastoreSelectionConfig{RequiredBytes: requiredCapacity,
		LimitBytes:   2 * requiredCapacity,
		Identifiers:  []string{"100"},
		Policy:       opennebula.DatastoreSelectionPolicyLeastUsed,
		AllowedTypes: []string{"local"},
		DevPrefix:    "sd",
	}).Return(&opennebula.VolumeCreateResult{
		ImageID:            ptr.To(7),
		CloneSourceImageID: ptr.To(6),
		Datastore:          datastore,
		CapacityBytes:      requiredCapacity,
	}, nil)
	mockProvider.On("InspectDiskForResponse", mock.Anything, "clone-volume", 7, &datastore, ptr.To(6), mock.Anything).
		Return(datastore, verifiedCapacity, nil).Once()

	resp, err := cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "clone-volume",
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: requiredCapacity,
			LimitBytes:    2 * requiredCapacity,
		},
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{FsType: "xfs"},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
		Parameters: map[string]string{
			storageClassParamDatastoreIDs: "100",
		},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Volume{
				Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: "source-volume"},
			},
		},
	})

	assert.NoError(t, err)
	assert.Equal(t, "clone-volume", resp.GetVolume().GetVolumeId())
	assert.Equal(t, verifiedCapacity, resp.GetVolume().GetCapacityBytes())
	if assert.NotNil(t, resp.GetVolume().GetContentSource()) {
		assert.Equal(t, "source-volume", resp.GetVolume().GetContentSource().GetVolume().GetVolumeId())
	}
	mockProvider.AssertExpectations(t)
}

func TestCreateVolumeRejectsSnapshotRestoreForDiskPath(t *testing.T) {
	mockProvider := &MockOpenNebulaVolumeProviderTestify{}
	sharedProvider := &MockSharedFilesystemProviderTestify{}
	cs := getTestControllerServerWithAllowedTypes(mockProvider, sharedProvider, "local")

	_, err := cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "restore-volume",
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: int64(1024 * 1024 * 1024),
		},
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{FsType: "xfs"},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
		Parameters: map[string]string{
			storageClassParamDatastoreIDs: "100",
		},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: "image-snapshot:10:1"},
			},
		},
	})

	assert.Error(t, err)
	assert.Equal(t, codes.Unimplemented, status.Code(err))
	assert.Contains(t, err.Error(), "snapshot")
}

func TestDeleteVolume(t *testing.T) {
	tcs := []struct {
		name                string
		deleteVolumeRequest *csi.DeleteVolumeRequest
		setupMock           func(m *MockOpenNebulaVolumeProviderTestify)
		expectResponse      *csi.DeleteVolumeResponse
		expectError         bool
	}{
		{
			name: "TestBasicVolumeDeletion",
			deleteVolumeRequest: &csi.DeleteVolumeRequest{
				VolumeId: "test-volume-id",
			},
			setupMock: func(m *MockOpenNebulaVolumeProviderTestify) {
				m.On("DeleteVolume", mock.Anything, "test-volume-id").Return(nil)
			},
			expectResponse: &csi.DeleteVolumeResponse{},
			expectError:    false,
		},
		{
			name: "TestDeleteNonExistentVolume",
			deleteVolumeRequest: &csi.DeleteVolumeRequest{
				VolumeId: "non-existent-volume",
			},
			setupMock: func(m *MockOpenNebulaVolumeProviderTestify) {
				m.On("DeleteVolume", mock.Anything, "non-existent-volume").Return(nil)
			},
			expectResponse: &csi.DeleteVolumeResponse{},
			expectError:    false,
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			mockProvider := new(MockOpenNebulaVolumeProviderTestify)
			if tc.setupMock != nil {
				tc.setupMock(mockProvider)
			}

			cs := getTestControllerServer(mockProvider)
			response, err := cs.DeleteVolume(context.Background(), tc.deleteVolumeRequest)

			if tc.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}

			if tc.expectResponse != nil {
				assert.Equal(t, tc.expectResponse, response)
			} else if !tc.expectError {
				assert.NotNil(t, response)
			}

			mockProvider.AssertExpectations(t)
		})
	}
}

func TestControllerPublishVolume(t *testing.T) {
	tcs := []struct {
		name                           string
		controllerPublishVolumeRequest *csi.ControllerPublishVolumeRequest
		setupMock                      func(m *MockOpenNebulaVolumeProviderTestify)
		expectResponse                 *csi.ControllerPublishVolumeResponse
		expectError                    bool
	}{
		{
			name: "TestBasicVolumeAttach",
			controllerPublishVolumeRequest: &csi.ControllerPublishVolumeRequest{
				VolumeId: "1234",
				NodeId:   "test-node-id",
				VolumeCapability: &csi.VolumeCapability{
					AccessType: &csi.VolumeCapability_Mount{
						Mount: &csi.VolumeCapability_MountVolume{
							FsType: "ext4",
						},
					},
					AccessMode: &csi.VolumeCapability_AccessMode{
						Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
					},
				},
			},
			setupMock: func(m *MockOpenNebulaVolumeProviderTestify) {
				m.On("VolumeExists", mock.Anything, "1234").Return(1, 1, nil)
				m.On("NodeExists", mock.Anything, "test-node-id").Return(1, nil)
				m.On("GetVolumeInNode", mock.Anything, 1, 1).Twice().Return("", fmt.Errorf("volume not attached to node: %w", opennebula.ErrAttachmentNotFound))
				m.On("AttachVolume", mock.Anything, "1234", "test-node-id", false, mock.Anything).Return(nil)
				m.On("GetVolumeInNode", mock.Anything, 1, 1).Times(4).Return("attached-volume", nil)
			},
			expectResponse: &csi.ControllerPublishVolumeResponse{
				PublishContext: map[string]string{
					"volumeName":                                "attached-volume",
					publishContextDeviceSerial:                  "onecsi-1",
					publishContextOpenNebulaImageID:             "1",
					publishContextHotplugTimeoutSeconds:         "180",
					publishContextDeviceDiscoveryTimeoutSeconds: "30",
				},
			},
			expectError: false,
		},
		{
			name: "TestCephAttachValidationFailureMapsToFailedPrecondition",
			controllerPublishVolumeRequest: &csi.ControllerPublishVolumeRequest{
				VolumeId: "1234",
				NodeId:   "test-node-id",
				VolumeCapability: &csi.VolumeCapability{
					AccessType: &csi.VolumeCapability_Mount{
						Mount: &csi.VolumeCapability_MountVolume{
							FsType: "ext4",
						},
					},
					AccessMode: &csi.VolumeCapability_AccessMode{
						Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
					},
				},
			},
			setupMock: func(m *MockOpenNebulaVolumeProviderTestify) {
				m.On("VolumeExists", mock.Anything, "1234").Return(1, 1, nil)
				m.On("NodeExists", mock.Anything, "test-node-id").Return(1, nil)
				m.On("GetVolumeInNode", mock.Anything, 1, 1).Twice().Return("", fmt.Errorf("volume not attached to node: %w", opennebula.ErrAttachmentNotFound))
				m.On("AttachVolume", mock.Anything, "1234", "test-node-id", false, mock.Anything).
					Return(opennebula.NewDatastoreConfigError("ceph datastore mismatch"))
			},
			expectResponse: nil,
			expectError:    true,
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			mockProvider := new(MockOpenNebulaVolumeProviderTestify)
			if tc.setupMock != nil {
				tc.setupMock(mockProvider)
			}

			cs := getTestControllerServer(mockProvider)
			response, err := cs.ControllerPublishVolume(context.Background(), tc.controllerPublishVolumeRequest)

			if tc.expectError {
				assert.Error(t, err)
				if tc.name == "TestCephAttachValidationFailureMapsToFailedPrecondition" {
					assert.Equal(t, codes.FailedPrecondition, status.Code(err))
				}
			} else {
				assert.NoError(t, err)
			}

			if tc.expectResponse != nil {
				assert.Equal(t, tc.expectResponse, response)
			} else if !tc.expectError {
				assert.NotNil(t, response)
			}

			mockProvider.AssertExpectations(t)
		})
	}
}

func TestControllerPublishVolumeIncludesAttachFailureDetailInInternalError(t *testing.T) {
	mockProvider := new(MockOpenNebulaVolumeProviderTestify)
	cs := getTestControllerServer(mockProvider)

	mockProvider.On("VolumeExists", mock.Anything, "vol-attach-fail").Return(1, 1, nil)
	mockProvider.On("NodeExists", mock.Anything, "test-node-id").Return(1, nil)
	mockProvider.On("GetVolumeInNode", mock.Anything, 1, 1).Twice().Return("", fmt.Errorf("volume not attached to node: %w", opennebula.ErrAttachmentNotFound))
	mockProvider.On("AttachVolume", mock.Anything, "vol-attach-fail", "test-node-id", false, mock.Anything).Return(errors.New("attachdisk: target already in use"))

	_, err := cs.ControllerPublishVolume(context.Background(), &csi.ControllerPublishVolumeRequest{
		VolumeId: "vol-attach-fail",
		NodeId:   "test-node-id",
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{FsType: "ext4"}},
			AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
		},
	})

	require.Error(t, err)
	assert.Equal(t, codes.Internal, status.Code(err))
	assert.Contains(t, err.Error(), "attachdisk: target already in use")
	mockProvider.AssertExpectations(t)
}

func TestControllerRejectsInventoryCephFSPublishAndReclaim(t *testing.T) {
	ctx := context.Background()
	shared := &MockSharedFilesystemProviderTestify{}
	controller := getTestControllerServerWithAllowedTypes(&MockOpenNebulaVolumeProviderTestify{}, shared, "cephfs")
	claim := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name: "one-ds-bench-pvc-legacy-7978faad", Namespace: "inventory", UID: "legacy-claim",
			Labels: map[string]string{
				"app.kubernetes.io/component":                            "datastore-benchmark",
				"storage-provider.opennebula.sparkaiur.io/benchmark-run": "legacy",
				"storage-provider.opennebula.sparkaiur.io/datastore-id":  "300",
			},
		},
		Spec:   corev1.PersistentVolumeClaimSpec{VolumeName: "pvc-legacy-claim", StorageClassName: ptr.To("legacy-shared")},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-legacy-claim", UID: "existing-pv"},
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef: &corev1.ObjectReference{Name: claim.Name, Namespace: claim.Namespace, UID: claim.UID},
			PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{
				Driver: controller.driver.name, VolumeHandle: sharedFilesystemTestVolumeID,
			}},
		},
	}
	kube := fake.NewSimpleClientset(claim, pv)
	lookupFailed := false
	kube.PrependReactor("get", "persistentvolumeclaims", func(ktesting.Action) (bool, runtime.Object, error) {
		if lookupFailed {
			return true, nil, errors.New("fixture PVC lookup failure")
		}
		return false, nil, nil
	})
	controller.driver.kubeRuntime = &KubeRuntime{client: kube, enabled: true, inventoryNamespace: claim.Namespace}
	_, err := controller.ControllerPublishVolume(ctx, newSharedFilesystemControllerPublishReq())
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.ErrorContains(t, err, "CephFS inventory fio is disabled in RC1")
	_, err = controller.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: sharedFilesystemTestVolumeID})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.ErrorContains(t, err, "CephFS inventory fio is disabled in RC1")
	lookupFailed = true
	_, err = controller.ControllerPublishVolume(ctx, newSharedFilesystemControllerPublishReq())
	require.Equal(t, codes.Unavailable, status.Code(err))
	_, err = controller.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: sharedFilesystemTestVolumeID})
	require.Equal(t, codes.Unavailable, status.Code(err))
	lookupFailed = false
	shared.AssertNotCalled(t, "PublishSharedVolume", mock.Anything, mock.Anything, mock.Anything)
	shared.AssertNotCalled(t, "DeleteSharedVolume", mock.Anything, mock.Anything, mock.Anything)

	require.NoError(t, kube.CoreV1().PersistentVolumeClaims(claim.Namespace).Delete(ctx, claim.Name, metav1.DeleteOptions{}))
	pv.Status.Phase = corev1.VolumeReleased
	_, err = kube.CoreV1().PersistentVolumes().Update(ctx, pv, metav1.UpdateOptions{})
	require.NoError(t, err)
	assertHeld := func() {
		_, err := controller.ControllerPublishVolume(ctx, newSharedFilesystemControllerPublishReq())
		require.Equal(t, codes.Unavailable, status.Code(err))
		_, err = controller.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: sharedFilesystemTestVolumeID})
		require.Equal(t, codes.Unavailable, status.Code(err))
	}
	assertHeld()
	ordinary := claim.DeepCopy()
	ordinary.UID = "new-ordinary-claim"
	ordinary.Labels = nil
	_, err = kube.CoreV1().PersistentVolumeClaims(claim.Namespace).Create(ctx, ordinary, metav1.CreateOptions{})
	require.NoError(t, err)
	assertHeld()
	pv.Spec.ClaimRef.UID = ""
	_, err = kube.CoreV1().PersistentVolumes().Update(ctx, pv, metav1.UpdateOptions{})
	require.NoError(t, err)
	assertHeld()
	shared.AssertNotCalled(t, "PublishSharedVolume", mock.Anything, mock.Anything, mock.Anything)
	shared.AssertNotCalled(t, "DeleteSharedVolume", mock.Anything, mock.Anything, mock.Anything)

	pv.Spec.ClaimRef.UID = ordinary.UID
	pv.Status.Phase = corev1.VolumeBound
	_, err = kube.CoreV1().PersistentVolumes().Update(ctx, pv, metav1.UpdateOptions{})
	require.NoError(t, err)
	shared.On("PublishSharedVolume", mock.Anything, sharedFilesystemTestVolumeID, false).
		Return(map[string]string{"shareBackend": "cephfs"}, nil).Twice()
	_, err = controller.ControllerPublishVolume(ctx, newSharedFilesystemControllerPublishReq())
	require.NoError(t, err)

	pv.Spec.ClaimRef.Namespace = "application"
	_, err = kube.CoreV1().PersistentVolumes().Update(ctx, pv, metav1.UpdateOptions{})
	require.NoError(t, err)
	_, err = controller.ControllerPublishVolume(ctx, newSharedFilesystemControllerPublishReq())
	require.NoError(t, err)
	shared.On("DeleteSharedVolume", mock.Anything, sharedFilesystemTestVolumeID, mock.Anything).Return(nil).Once()
	_, err = controller.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: sharedFilesystemTestVolumeID})
	require.NoError(t, err)
	shared.AssertExpectations(t)
}

func TestControllerSharedPathReuseRequiresOrdinaryClaimReferences(t *testing.T) {
	for _, scenario := range []string{"ordinary static path", "available alias", "outside namespace name collision",
		"ordinary prebinding", "validation prebinding", "terminating prebinding", "scoped ordinary binding", "single scoped ordinary binding",
		"scoped ownerless collision", "scoped selector mismatch", "scoped nonreciprocal binding", "scoped replaced claim",
		"enrolled claim", "legacy benchmark claim", "legacy benchmark conflicting datastore", "legacy benchmark operator-named PV", "missing validation claim", "unreadable validation claim",
		"incomplete claim reference", "bound alias without claim", "terminating available alias", "dynamic handle"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := context.Background()
			metadata := opennebula.SharedVolumeMetadata{
				Mode: opennebula.SharedVolumeModeStatic, DatastoreID: 300, FSName: "fixture", Subpath: "/shared/data",
			}
			if scenario == "dynamic handle" {
				metadata.Mode, metadata.SubvolumeName = opennebula.SharedVolumeModeDynamic, "fixture-subvolume"
			}
			handle, err := opennebula.EncodeSharedVolumeID(metadata)
			require.NoError(t, err)
			shared := &MockSharedFilesystemProviderTestify{}
			controller := getTestControllerServerWithAllowedTypes(&MockOpenNebulaVolumeProviderTestify{}, shared, "cephfs")
			prior := &corev1.PersistentVolume{
				ObjectMeta: metav1.ObjectMeta{Name: "a-prior", UID: "prior-pv"},
				Spec: corev1.PersistentVolumeSpec{
					PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
					ClaimRef:                      &corev1.ObjectReference{Namespace: "apps", Name: "original-data", UID: "previous-claim"},
					PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{
						Driver: controller.driver.name, VolumeHandle: handle,
					}},
				},
				Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
			}
			current := prior.DeepCopy()
			current.Name, current.UID, current.Status.Phase = "z-current", "current-pv", corev1.VolumeBound
			claim := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Namespace: "inventory", Name: "ordinary-data", UID: "current-claim"},
				Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: current.Name},
				Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
			}
			switch scenario {
			case "available alias", "terminating available alias":
				prior.Spec.ClaimRef, prior.Status.Phase = nil, corev1.VolumeAvailable
				if scenario == "terminating available alias" {
					prior.DeletionTimestamp = ptr.To(metav1.Now())
					prior.Finalizers = []string{"kubernetes.io/pv-protection"}
				}
			case "outside namespace name collision":
				claim.Namespace, claim.Name = "apps", "one-ds-validate-pvc-fixture-fed9e7e2"
			case "ordinary prebinding", "validation prebinding", "terminating prebinding":
				prior.Status.Phase = corev1.VolumeAvailable
				prior.Spec.ClaimRef = &corev1.ObjectReference{Namespace: "apps", Name: "future-data"}
				if scenario == "validation prebinding" {
					prior.Spec.ClaimRef.Namespace = "inventory"
					prior.Spec.ClaimRef.Name = "one-ds-validate-pvc-fixture-fed9e7e2"
				}
				if scenario == "terminating prebinding" {
					prior.DeletionTimestamp = ptr.To(metav1.Now())
					prior.Finalizers = []string{"kubernetes.io/pv-protection"}
				}
			case "scoped ordinary binding", "single scoped ordinary binding", "scoped ownerless collision", "scoped selector mismatch", "scoped nonreciprocal binding", "scoped replaced claim":
				claim.Name = "one-ds-validate-pvc-fixture-fed9e7e2"
				if scenario != "scoped ownerless collision" {
					current.Labels = map[string]string{"fixture.example/static-path": "data"}
					claim.Spec.Selector = &metav1.LabelSelector{MatchLabels: map[string]string{"fixture.example/static-path": "data"}}
				}
				if scenario == "scoped selector mismatch" {
					claim.Spec.Selector.MatchLabels["fixture.example/static-path"] = "other"
				}
				if scenario == "scoped nonreciprocal binding" {
					claim.Spec.VolumeName = "other"
				}
			case "enrolled claim", "missing validation claim", "unreadable validation claim":
				claim.Name = "one-ds-validate-pvc-fixture-fed9e7e2"
				claim.Annotations = map[string]string{inventoryv1alpha1.ValidationClaimDatastoreAnnotation: "300"}
				current.Labels = map[string]string{"fixture.example/static-path": "data"}
				claim.Spec.Selector = &metav1.LabelSelector{MatchLabels: map[string]string{"fixture.example/static-path": "data"}}
			case "legacy benchmark claim", "legacy benchmark conflicting datastore", "legacy benchmark operator-named PV":
				claim.Name = "one-ds-bench-pvc-legacy-7978faad"
				claim.Labels = map[string]string{
					"app.kubernetes.io/component":                            "datastore-benchmark",
					"storage-provider.opennebula.sparkaiur.io/benchmark-run": "legacy",
					"storage-provider.opennebula.sparkaiur.io/datastore-id":  "300",
				}
				if scenario != "legacy benchmark operator-named PV" {
					current.Name, claim.Spec.VolumeName = "pvc-current-claim", "pvc-current-claim"
				}
				if scenario != "legacy benchmark claim" {
					claim.Labels["storage-provider.opennebula.sparkaiur.io/datastore-id"] = "299"
					current.Labels = map[string]string{"fixture.example/static-path": "data"}
					claim.Spec.Selector = &metav1.LabelSelector{MatchLabels: current.Labels}
				}
			case "incomplete claim reference":
				prior.Spec.ClaimRef.UID = ""
			case "bound alias without claim":
				prior.Spec.ClaimRef, prior.Status.Phase = nil, corev1.VolumeBound
			}
			current.Spec.ClaimRef = &corev1.ObjectReference{Namespace: claim.Namespace, Name: claim.Name, UID: claim.UID}
			if scenario == "scoped replaced claim" {
				current.Spec.ClaimRef.UID = "previous-claim"
			}
			objects := []runtime.Object{prior, current}
			if scenario == "single scoped ordinary binding" {
				objects = []runtime.Object{current}
			}
			if scenario != "missing validation claim" {
				objects = append(objects, claim)
			}
			kube := fake.NewSimpleClientset(objects...)
			if scenario == "unreadable validation claim" {
				kube.PrependReactor("get", "persistentvolumeclaims", func(ktesting.Action) (bool, runtime.Object, error) {
					return true, nil, errors.New("fixture PVC lookup failure")
				})
			}
			controller.driver.kubeRuntime = &KubeRuntime{client: kube, enabled: true, inventoryNamespace: "inventory"}
			ordinary := scenario == "ordinary static path" || scenario == "available alias" ||
				scenario == "outside namespace name collision" || scenario == "ordinary prebinding" || scenario == "scoped ordinary binding" || scenario == "single scoped ordinary binding"
			if ordinary {
				shared.On("PublishSharedVolume", mock.Anything, handle, false).
					Return(map[string]string{"cephfsSubpath": "/shared/data"}, nil).Once()
				shared.On("DeleteSharedVolume", mock.Anything, handle, mock.Anything).Return(nil).Once()
			}
			request := newSharedFilesystemControllerPublishReq()
			request.VolumeId = handle
			published, publishErr := controller.ControllerPublishVolume(ctx, request)
			_, deleteErr := controller.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: handle})
			if ordinary {
				require.NoError(t, publishErr)
				require.Equal(t, "/shared/data", published.GetPublishContext()["cephfsSubpath"])
				require.NoError(t, deleteErr)
			} else {
				require.Equal(t, codes.Unavailable, status.Code(publishErr))
				require.Equal(t, codes.Unavailable, status.Code(deleteErr))
				require.Empty(t, shared.Calls)
			}
			shared.AssertExpectations(t)
		})
	}
}

func TestControllerPublishVolumeReturnsSharedFilesystemPublishContext(t *testing.T) {
	mockProvider := new(MockOpenNebulaVolumeProviderTestify)
	sharedProvider := new(MockSharedFilesystemProviderTestify)
	cs := getTestControllerServerWithAllowedTypes(mockProvider, sharedProvider, "local,cephfs")

	sharedProvider.On("PublishSharedVolume", mock.Anything, sharedFilesystemTestVolumeID, false).Return(map[string]string{
		"shareBackend":   "cephfs",
		"cephfsMonitors": "mon1,mon2",
		"cephfsFSName":   "cephfs-prod",
		"cephfsSubpath":  "/kubernetes/dynamic/one-csi-demo",
		"cephfsReadonly": "false",
	}, nil)

	resp, err := cs.ControllerPublishVolume(context.Background(), newSharedFilesystemControllerPublishReq())

	assert.NoError(t, err)
	assert.Equal(t, "cephfs", resp.GetPublishContext()["shareBackend"])
	mockProvider.AssertNotCalled(t, "NodeExists", mock.Anything, "test-node-id")
	mockProvider.AssertExpectations(t)
	sharedProvider.AssertExpectations(t)
}

func TestControllerPublishVolumeAppliesSharedFilesystemMounterOverride(t *testing.T) {
	mockProvider := new(MockOpenNebulaVolumeProviderTestify)
	sharedProvider := new(MockSharedFilesystemProviderTestify)
	cs := getTestControllerServerWithAllowedTypes(mockProvider, sharedProvider, "local,cephfs")

	sharedProvider.On("PublishSharedVolume", mock.Anything, sharedFilesystemTestVolumeID, false).Return(map[string]string{
		"shareBackend":                    "cephfs",
		sharedPublishContextCephFSMounter: "fuse",
	}, nil)

	req := newSharedFilesystemControllerPublishReq()
	req.VolumeContext = map[string]string{storageClassParamCephFSMounter: "kernel"}

	resp, err := cs.ControllerPublishVolume(context.Background(), req)

	require.NoError(t, err)
	assert.Equal(t, "kernel", resp.GetPublishContext()[sharedPublishContextCephFSMounter])
	mockProvider.AssertNotCalled(t, "NodeExists", mock.Anything, "test-node-id")
	mockProvider.AssertExpectations(t)
	sharedProvider.AssertExpectations(t)
}

func TestControllerPublishVolumeMapsSharedFilesystemProviderErrors(t *testing.T) {
	tcs := []struct {
		name       string
		publishErr error
		code       codes.Code
	}{
		{name: "config", publishErr: opennebula.NewDatastoreConfigError("cephfs config invalid"), code: codes.FailedPrecondition},
		{name: "capacity", publishErr: opennebula.NewDatastoreCapacityError("cephfs capacity exhausted"), code: codes.ResourceExhausted},
		{name: "internal", publishErr: errors.New("cephfs publish failed"), code: codes.Internal},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			mockProvider := new(MockOpenNebulaVolumeProviderTestify)
			sharedProvider := new(MockSharedFilesystemProviderTestify)
			cs := getTestControllerServerWithAllowedTypes(mockProvider, sharedProvider, "local,cephfs")

			sharedProvider.On("PublishSharedVolume", mock.Anything, sharedFilesystemTestVolumeID, false).Return(nil, tc.publishErr)

			_, err := cs.ControllerPublishVolume(context.Background(), newSharedFilesystemControllerPublishReq())

			require.Error(t, err)
			assert.Equal(t, tc.code, status.Code(err))
			mockProvider.AssertNotCalled(t, "NodeExists", mock.Anything, "test-node-id")
			mockProvider.AssertExpectations(t)
			sharedProvider.AssertExpectations(t)
		})
	}
}

func TestControllerUnpublishVolumeSkipsSharedFilesystemNodeValidation(t *testing.T) {
	mockProvider := new(MockOpenNebulaVolumeProviderTestify)
	sharedProvider := new(MockSharedFilesystemProviderTestify)
	cs := getTestControllerServerWithAllowedTypes(mockProvider, sharedProvider, "local,cephfs")

	resp, err := cs.ControllerUnpublishVolume(context.Background(), &csi.ControllerUnpublishVolumeRequest{
		VolumeId: sharedFilesystemTestVolumeID,
		NodeId:   "test-node-id",
	})

	require.NoError(t, err)
	assert.NotNil(t, resp)
	mockProvider.AssertNotCalled(t, "VolumeExists", mock.Anything, sharedFilesystemTestVolumeID)
	mockProvider.AssertNotCalled(t, "NodeExists", mock.Anything, "test-node-id")
	mockProvider.AssertNotCalled(t, "DetachVolume", mock.Anything, mock.Anything, mock.Anything)
	mockProvider.AssertExpectations(t)
	sharedProvider.AssertExpectations(t)
}

func newSharedFilesystemControllerPublishReq() *csi.ControllerPublishVolumeRequest {
	return &csi.ControllerPublishVolumeRequest{
		VolumeId: sharedFilesystemTestVolumeID,
		NodeId:   "test-node-id",
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{FsType: "xfs"},
			},
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
			},
		},
	}
}

func TestDeleteVolumeRoutesSharedFilesystemVolumes(t *testing.T) {
	mockProvider := new(MockOpenNebulaVolumeProviderTestify)
	sharedProvider := new(MockSharedFilesystemProviderTestify)
	cs := getTestControllerServerWithAllowedTypes(mockProvider, sharedProvider, "local,cephfs")

	sharedProvider.On("DeleteSharedVolume", mock.Anything, mock.Anything, map[string]string{
		"adminID":  "csi-admin",
		"adminKey": "super-secret",
	}).Return(nil)

	resp, err := cs.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{
		VolumeId: sharedFilesystemTestVolumeID,
		Secrets: map[string]string{
			"adminID":  "csi-admin",
			"adminKey": "super-secret",
		},
	})

	assert.NoError(t, err)
	assert.NotNil(t, resp)
	mockProvider.AssertExpectations(t)
	sharedProvider.AssertExpectations(t)
}

func TestListVolumes(t *testing.T) {
	tcs := []struct {
		name               string
		listVolumesRequest *csi.ListVolumesRequest
		setupMock          func(m *MockOpenNebulaVolumeProviderTestify)
		expectError        bool
		expectResponse     *csi.ListVolumesResponse
		expectVolumeCount  int
	}{
		{
			name: "TestListAllVolumes",
			listVolumesRequest: &csi.ListVolumesRequest{
				MaxEntries: 10,
			},
			setupMock: func(m *MockOpenNebulaVolumeProviderTestify) {
				m.On("ListVolumes", mock.Anything, "csi.opennebula.io", int32(11), "").Return([]string{"1"}, nil)
			},
			expectError: false,
			expectResponse: &csi.ListVolumesResponse{
				Entries: []*csi.ListVolumesResponse_Entry{
					{
						Volume: &csi.Volume{
							VolumeId: "1",
						},
					},
				},
			},
			expectVolumeCount: 1,
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			mockProvider := new(MockOpenNebulaVolumeProviderTestify)
			if tc.setupMock != nil {
				tc.setupMock(mockProvider)
			}

			cs := getTestControllerServer(mockProvider)
			response, err := cs.ListVolumes(context.Background(), tc.listVolumesRequest)

			if tc.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, response)
				assert.Equal(t, tc.expectResponse, response)
				assert.Equal(t, tc.expectVolumeCount, len(response.Entries))
			}

			mockProvider.AssertExpectations(t)
		})
	}
}

func TestGetCapacity(t *testing.T) {
	tcs := []struct {
		name               string
		getCapacityRequest *csi.GetCapacityRequest
		setupMock          func(m *MockOpenNebulaVolumeProviderTestify)
		expectError        bool
		expectResponse     *csi.GetCapacityResponse
		expectCapacity     int64
	}{
		{
			name: "TestGetCapacity",
			getCapacityRequest: &csi.GetCapacityRequest{
				VolumeCapabilities: []*csi.VolumeCapability{
					{
						AccessType: &csi.VolumeCapability_Mount{
							Mount: &csi.VolumeCapability_MountVolume{
								FsType: "ext4",
							},
						},
						AccessMode: &csi.VolumeCapability_AccessMode{
							Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
						},
					},
				},
			},
			setupMock: func(m *MockOpenNebulaVolumeProviderTestify) {
				m.On(
					"GetCapacity",
					mock.Anything,
					opennebula.DatastoreSelectionConfig{
						Identifiers:  []string{"100", "101"},
						Policy:       opennebula.DatastoreSelectionPolicyLeastUsed,
						AllowedTypes: []string{"local"},
					},
				).Return(int64(datastoreSize), nil)
			},
			expectError: false,
			expectResponse: &csi.GetCapacityResponse{
				AvailableCapacity: datastoreSize,
			},
			expectCapacity: datastoreSize,
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			mockProvider := new(MockOpenNebulaVolumeProviderTestify)
			if tc.setupMock != nil {
				tc.setupMock(mockProvider)
			}

			cs := getTestControllerServer(mockProvider)
			response, err := cs.GetCapacity(context.Background(), tc.getCapacityRequest)

			if tc.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, response)
				assert.Equal(t, tc.expectResponse, response)
				assert.Equal(t, tc.expectCapacity, response.AvailableCapacity)
			}

			mockProvider.AssertExpectations(t)
		})
	}
}

func TestControllerExpandVolume(t *testing.T) {
	const expandedSize = int64(2 * 1024 * 1024 * 1024)

	tcs := []struct {
		name             string
		request          *csi.ControllerExpandVolumeRequest
		setupMock        func(m *MockOpenNebulaVolumeProviderTestify)
		expectError      bool
		expectNodeExpand bool
	}{
		{
			name: "FilesystemVolumeRequiresNodeExpansion",
			request: &csi.ControllerExpandVolumeRequest{
				VolumeId: "test-volume",
				CapacityRange: &csi.CapacityRange{
					RequiredBytes: expandedSize,
				},
				VolumeCapability: &csi.VolumeCapability{
					AccessType: &csi.VolumeCapability_Mount{
						Mount: &csi.VolumeCapability_MountVolume{
							FsType: "ext4",
						},
					},
				},
			},
			setupMock: func(m *MockOpenNebulaVolumeProviderTestify) {
				m.On("ExpandVolume", mock.Anything, "test-volume", expandedSize, false).Return(expandedSize, nil)
			},
			expectNodeExpand: true,
		},
		{
			name: "BlockVolumeSkipsNodeExpansion",
			request: &csi.ControllerExpandVolumeRequest{
				VolumeId: "test-volume",
				CapacityRange: &csi.CapacityRange{
					RequiredBytes: expandedSize,
				},
				VolumeCapability: &csi.VolumeCapability{
					AccessType: &csi.VolumeCapability_Block{
						Block: &csi.VolumeCapability_BlockVolume{},
					},
				},
			},
			setupMock: func(m *MockOpenNebulaVolumeProviderTestify) {
				m.On("ExpandVolume", mock.Anything, "test-volume", expandedSize, false).Return(expandedSize, nil)
			},
			expectNodeExpand: false,
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			mockProvider := new(MockOpenNebulaVolumeProviderTestify)
			if tc.setupMock != nil {
				tc.setupMock(mockProvider)
			}

			cs := getTestControllerServer(mockProvider)
			response, err := cs.ControllerExpandVolume(context.Background(), tc.request)

			if tc.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, expandedSize, response.CapacityBytes)
				assert.Equal(t, tc.expectNodeExpand, response.NodeExpansionRequired)
			}

			mockProvider.AssertExpectations(t)
		})
	}
}

func TestCreateSnapshot(t *testing.T) {
	provider := &MockOpenNebulaVolumeProviderTestify{}
	cs := getTestControllerServer(provider)
	response, err := cs.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{Name: "snap-1", SourceVolumeId: "test-volume"})
	require.Equal(t, codes.Unimplemented, status.Code(err))
	require.Nil(t, response)
	provider.AssertNotCalled(t, "CreateSnapshot", mock.Anything, mock.Anything, mock.Anything)
}

func TestCreateSnapshotCreatesSharedFilesystemSnapshotWhenEnabled(t *testing.T) {
	mockProvider := &MockOpenNebulaVolumeProviderTestify{}
	sharedProvider := &MockSharedFilesystemProviderTestify{}
	cs := getTestControllerServerWithAllowedTypes(mockProvider, sharedProvider, "local,cephfs")
	cs.driver.featureGates.CephFSSnapshots = true
	now := time.Now().UTC()

	sharedProvider.On("CreateSharedSnapshot", mock.Anything, "cephfs:source", "snap-1", map[string]string{
		"adminID":  "csi-admin",
		"adminKey": "super-secret",
	}).Return(&opennebula.VolumeSnapshot{
		SnapshotID:     "cephfs-snapshot:test",
		SourceVolumeID: "cephfs:source",
		CreationTime:   now,
		SizeBytes:      int64(1024 * 1024 * 1024),
		ReadyToUse:     true,
	}, nil)

	resp, err := cs.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{
		Name:           "snap-1",
		SourceVolumeId: "cephfs:source",
		Secrets: map[string]string{
			"adminID":  "csi-admin",
			"adminKey": "super-secret",
		},
	})

	assert.NoError(t, err)
	assert.Equal(t, "cephfs-snapshot:test", resp.GetSnapshot().GetSnapshotId())
	sharedProvider.AssertExpectations(t)
}

func TestDeleteSnapshot(t *testing.T) {
	mockProvider := &MockOpenNebulaVolumeProviderTestify{}
	cs := getTestControllerServer(mockProvider)

	mockProvider.On("DeleteSnapshot", mock.Anything, "image-snapshot:10:1").Return(nil)

	resp, err := cs.DeleteSnapshot(context.Background(), &csi.DeleteSnapshotRequest{
		SnapshotId: "image-snapshot:10:1",
	})

	assert.NoError(t, err)
	assert.Equal(t, &csi.DeleteSnapshotResponse{}, resp)
	mockProvider.AssertExpectations(t)
}

func TestDeleteSnapshotDeletesSharedFilesystemSnapshotWhenEnabled(t *testing.T) {
	mockProvider := &MockOpenNebulaVolumeProviderTestify{}
	sharedProvider := &MockSharedFilesystemProviderTestify{}
	cs := getTestControllerServerWithAllowedTypes(mockProvider, sharedProvider, "local,cephfs")
	cs.driver.featureGates.CephFSSnapshots = true

	sharedProvider.On("DeleteSharedSnapshot", mock.Anything, "cephfs-snapshot:test", mock.Anything).Return(nil)

	resp, err := cs.DeleteSnapshot(context.Background(), &csi.DeleteSnapshotRequest{
		SnapshotId: "cephfs-snapshot:test",
	})

	assert.NoError(t, err)
	assert.Equal(t, &csi.DeleteSnapshotResponse{}, resp)
	sharedProvider.AssertExpectations(t)
}

func TestListSnapshotsForwardsCephFSCredentials(t *testing.T) {
	for _, snapshotID := range []string{"cephfs-snapshot:test", ""} {
		t.Run(snapshotID, func(t *testing.T) {
			provider := &MockOpenNebulaVolumeProviderTestify{}
			shared := &MockSharedFilesystemProviderTestify{}
			server := getTestControllerServerWithAllowedTypes(provider, shared, "local,cephfs")
			server.driver.featureGates.CephFSSnapshots = true
			secrets := map[string]string{"adminID": "fixture", "adminKey": "fixture-key"}
			shared.On("ListSharedSnapshots", mock.Anything, snapshotID, "cephfs:source", int32(1), "", secrets).
				Return([]opennebula.VolumeSnapshot{{
					SnapshotID: "cephfs-snapshot:test", SourceVolumeID: "cephfs:source", SizeBytes: 1 << 30, ReadyToUse: true,
				}}, "", nil).Once()
			response, err := server.ListSnapshots(context.Background(), &csi.ListSnapshotsRequest{
				SnapshotId: snapshotID, SourceVolumeId: "cephfs:source", MaxEntries: 1, Secrets: secrets,
			})
			require.NoError(t, err)
			require.Len(t, response.Entries, 1)
			require.EqualValues(t, 1<<30, response.Entries[0].Snapshot.SizeBytes)
			shared.AssertExpectations(t)
		})
	}
}

func TestListSnapshots(t *testing.T) {
	mockProvider := &MockOpenNebulaVolumeProviderTestify{}
	cs := getTestControllerServer(mockProvider)
	now := time.Now().UTC()

	mockProvider.On("ListSnapshots", mock.Anything, "", "test-volume", int32(10), "").Return([]opennebula.VolumeSnapshot{
		{
			SnapshotID:     "image-snapshot:10:1",
			SourceVolumeID: "test-volume",
			CreationTime:   now,
			SizeBytes:      int64(1024 * 1024 * 1024),
			ReadyToUse:     true,
		},
	}, "", nil)

	resp, err := cs.ListSnapshots(context.Background(), &csi.ListSnapshotsRequest{
		SourceVolumeId: "test-volume",
		MaxEntries:     10,
	})

	assert.NoError(t, err)
	if assert.Len(t, resp.GetEntries(), 1) {
		assert.Equal(t, "image-snapshot:10:1", resp.GetEntries()[0].GetSnapshot().GetSnapshotId())
	}
	mockProvider.AssertExpectations(t)
}

func TestCreateVolumeClonesSharedFilesystemVolumeWhenEnabled(t *testing.T) {
	mockProvider := &MockOpenNebulaVolumeProviderTestify{}
	sharedProvider := &MockSharedFilesystemProviderTestify{}
	cs := getTestControllerServerWithAllowedTypes(mockProvider, sharedProvider, "local,cephfs")
	parameters := selectConflictingTopologyNode(cs)
	cs.driver.featureGates.CephFSClones = true
	mockProvider.On("ResolveProvisioningDatastores", mock.Anything, opennebula.DatastoreSelectionConfig{
		Identifiers:  []string{"100"},
		Policy:       opennebula.DatastoreSelectionPolicyLeastUsed,
		AllowedTypes: []string{"local", "cephfs"},
	}).Return([]opennebula.Datastore{{
		ID:      100,
		Name:    "cephfs-file",
		Backend: "cephfs",
		Type:    "cephfs",
	}}, nil)

	expected := opennebula.SharedVolumeCloneRequest{
		Name:      "rwx-clone",
		SizeBytes: 512 << 20,
		Selection: opennebula.DatastoreSelectionConfig{
			LimitBytes:    768 << 20,
			RequiredBytes: 512 << 20,
			Identifiers:   []string{"100"},
			Policy:        opennebula.DatastoreSelectionPolicyLeastUsed,
			AllowedTypes:  []string{"local", "cephfs"},
		},
		Parameters: parameters,
		Secrets: map[string]string{
			"adminID":  "csi-admin",
			"adminKey": "super-secret",
		},
		SourceVolumeID: "cephfs:source",
	}
	sharedProvider.On("CloneSharedVolume", mock.Anything, mock.MatchedBy(func(req opennebula.SharedVolumeCloneRequest) bool {
		if req.Selection.RecheckProvisioningClaim == nil {
			return false
		}
		req.Selection.RecheckProvisioningClaim = nil
		return reflect.DeepEqual(expected, req)
	})).Return(&opennebula.SharedVolumeCreateResult{
		VolumeID:      "cephfs:clone",
		CapacityBytes: 640 << 20,
		Datastore:     opennebula.Datastore{ID: 100, Name: "cephfs-file", Backend: "cephfs", CompatibleSystemDatastores: []int{104}},
		Metadata:      opennebula.SharedVolumeMetadata{Backend: "cephfs", Mode: opennebula.SharedVolumeModeDynamic},
	}, nil)

	resp, err := cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		AccessibilityRequirements: &csi.TopologyRequirement{Requisite: []*csi.Topology{
			{Segments: map[string]string{"topology.kubernetes.io/zone": "east"}},
		}},
		Name: "rwx-clone",
		CapacityRange: &csi.CapacityRange{
			LimitBytes:    768 << 20,
			RequiredBytes: 512 << 20,
		},
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{FsType: "xfs"},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
				},
			},
		},
		Parameters: parameters,
		Secrets: map[string]string{
			"adminID":  "csi-admin",
			"adminKey": "super-secret",
		},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Volume{
				Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: "cephfs:source"},
			},
		},
	})

	require.NoError(t, err)
	require.Empty(t, resp.GetVolume().GetAccessibleTopology())
	assert.Equal(t, "cephfs:clone", resp.GetVolume().GetVolumeId())
	require.EqualValues(t, 640<<20, resp.GetVolume().GetCapacityBytes())
	sharedProvider.AssertExpectations(t)
}

func TestCreateVolumeRestoresSharedFilesystemSnapshotWhenEnabled(t *testing.T) {
	mockProvider := &MockOpenNebulaVolumeProviderTestify{}
	sharedProvider := &MockSharedFilesystemProviderTestify{}
	cs := getTestControllerServerWithAllowedTypes(mockProvider, sharedProvider, "local,cephfs")
	parameters := selectConflictingTopologyNode(cs)
	cs.driver.featureGates.CephFSClones = true
	cs.driver.featureGates.CephFSSnapshots = true
	mockProvider.On("ResolveProvisioningDatastores", mock.Anything, opennebula.DatastoreSelectionConfig{
		Identifiers:  []string{"100"},
		Policy:       opennebula.DatastoreSelectionPolicyLeastUsed,
		AllowedTypes: []string{"local", "cephfs"},
	}).Return([]opennebula.Datastore{{
		ID:      100,
		Name:    "cephfs-file",
		Backend: "cephfs",
		Type:    "cephfs",
	}}, nil)

	expected := opennebula.SharedVolumeCloneRequest{
		Name:      "rwx-restore",
		SizeBytes: 512 << 20,
		Selection: opennebula.DatastoreSelectionConfig{
			LimitBytes:   512 << 20,
			Identifiers:  []string{"100"},
			Policy:       opennebula.DatastoreSelectionPolicyLeastUsed,
			AllowedTypes: []string{"local", "cephfs"},
		},
		Parameters: parameters,
		Secrets: map[string]string{
			"adminID":  "csi-admin",
			"adminKey": "super-secret",
		},
		SourceSnapshotID: "cephfs-snapshot:test",
	}
	sharedProvider.On("CloneSharedVolume", mock.Anything, mock.MatchedBy(func(req opennebula.SharedVolumeCloneRequest) bool {
		if req.Selection.RecheckProvisioningClaim == nil {
			return false
		}
		req.Selection.RecheckProvisioningClaim = nil
		return reflect.DeepEqual(expected, req)
	})).Return(&opennebula.SharedVolumeCreateResult{
		VolumeID:      "cephfs:restore",
		CapacityBytes: 256 << 20,
		Datastore:     opennebula.Datastore{ID: 100, Name: "cephfs-file", Backend: "cephfs", CompatibleSystemDatastores: []int{104}},
		Metadata:      opennebula.SharedVolumeMetadata{Backend: "cephfs", Mode: opennebula.SharedVolumeModeDynamic},
	}, nil)

	resp, err := cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		AccessibilityRequirements: &csi.TopologyRequirement{Requisite: []*csi.Topology{
			{Segments: map[string]string{"topology.kubernetes.io/zone": "east"}},
		}},
		Name: "rwx-restore",
		CapacityRange: &csi.CapacityRange{
			LimitBytes: 512 << 20,
		},
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{FsType: "xfs"},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
				},
			},
		},
		Parameters: parameters,
		Secrets: map[string]string{
			"adminID":  "csi-admin",
			"adminKey": "super-secret",
		},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: "cephfs-snapshot:test"},
			},
		},
	})

	require.NoError(t, err)
	require.Empty(t, resp.GetVolume().GetAccessibleTopology())
	assert.Equal(t, "cephfs:restore", resp.GetVolume().GetVolumeId())
	require.EqualValues(t, 256<<20, resp.GetVolume().GetCapacityBytes())
	sharedProvider.AssertExpectations(t)
}

func TestControllerExpandVolumeExpandsSharedFilesystemWhenEnabled(t *testing.T) {
	mockProvider := &MockOpenNebulaVolumeProviderTestify{}
	sharedProvider := &MockSharedFilesystemProviderTestify{}
	cs := getTestControllerServerWithAllowedTypes(mockProvider, sharedProvider, "local,cephfs")
	cs.driver.featureGates.CephFSExpansion = true

	sharedProvider.On("ExpandSharedVolume", mock.Anything, "cephfs:volume", int64(2*1024*1024*1024), mock.Anything).Return(int64(2*1024*1024*1024), nil)

	resp, err := cs.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
		VolumeId: "cephfs:volume",
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: int64(2 * 1024 * 1024 * 1024),
		},
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{FsType: "xfs"},
			},
		},
	})

	assert.NoError(t, err)
	assert.False(t, resp.GetNodeExpansionRequired())
	assert.Equal(t, int64(2*1024*1024*1024), resp.GetCapacityBytes())
	sharedProvider.AssertExpectations(t)
}

func TestControllerExpandVolumePassesDetachedExpansionGate(t *testing.T) {
	mockProvider := new(MockOpenNebulaVolumeProviderTestify)
	cs := getTestControllerServer(mockProvider)
	cs.driver.featureGates.DetachedDiskExpansion = true

	mockProvider.On("ExpandVolume", mock.Anything, "test-volume", int64(2*1024*1024*1024), true).Return(int64(2*1024*1024*1024), nil)

	resp, err := cs.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
		VolumeId: "test-volume",
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: int64(2 * 1024 * 1024 * 1024),
		},
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{FsType: "ext4"},
			},
		},
	})

	assert.NoError(t, err)
	assert.Equal(t, int64(2*1024*1024*1024), resp.GetCapacityBytes())
	mockProvider.AssertExpectations(t)
}

func TestControllerUnpublishVolume(t *testing.T) {
	tcs := []struct {
		name                             string
		controllerUnpublishVolumeRequest *csi.ControllerUnpublishVolumeRequest
		setupMock                        func(m *MockOpenNebulaVolumeProviderTestify)
		expectResponse                   *csi.ControllerUnpublishVolumeResponse
		expectError                      bool
	}{
		{
			name: "TestBasicVolumeDetach",
			controllerUnpublishVolumeRequest: &csi.ControllerUnpublishVolumeRequest{
				VolumeId: "test-volume-id",
				NodeId:   "test-node-id",
			},
			setupMock: func(m *MockOpenNebulaVolumeProviderTestify) {
				m.On("VolumeExists", mock.Anything, "test-volume-id").Return(1, 1, nil)
				m.On("NodeExists", mock.Anything, "test-node-id").Return(42, nil)
				m.On("GetVolumeInNode", mock.Anything, 1, 42).Return("attached-target", nil).Twice()
				m.On("DetachVolume", mock.Anything, "test-volume-id", "test-node-id").Return(nil)
			},
			expectResponse: &csi.ControllerUnpublishVolumeResponse{},
			expectError:    false,
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			mockProvider := new(MockOpenNebulaVolumeProviderTestify)
			if tc.setupMock != nil {
				tc.setupMock(mockProvider)
			}

			cs := getTestControllerServer(mockProvider)
			response, err := cs.ControllerUnpublishVolume(context.Background(), tc.controllerUnpublishVolumeRequest)

			if tc.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}

			if tc.expectResponse != nil {
				assert.Equal(t, tc.expectResponse, response)
			} else if !tc.expectError {
				assert.NotNil(t, response)
			}

			mockProvider.AssertExpectations(t)
		})
	}
}

func TestControllerUnpublishVolumeIncludesDetachFailureDetailInInternalError(t *testing.T) {
	mockProvider := new(MockOpenNebulaVolumeProviderTestify)
	cs := getTestControllerServer(mockProvider)

	mockProvider.On("VolumeExists", mock.Anything, "vol-detach-fail").Return(1, 1, nil)
	mockProvider.On("NodeExists", mock.Anything, "test-node-id").Return(1, nil)
	mockProvider.On("GetVolumeInNode", mock.Anything, 1, 1).Return("attached-volume", nil)
	mockProvider.On("DetachVolume", mock.Anything, "vol-detach-fail", "test-node-id").Return(errors.New("detachdisk: vm not in running state"))

	_, err := cs.ControllerUnpublishVolume(context.Background(), &csi.ControllerUnpublishVolumeRequest{
		VolumeId: "vol-detach-fail",
		NodeId:   "test-node-id",
	})

	require.Error(t, err)
	assert.Equal(t, codes.Internal, status.Code(err))
	assert.Contains(t, err.Error(), "detachdisk: vm not in running state")
	mockProvider.AssertExpectations(t)
}

func TestControllerUnpublishVolumeStartsStickyDetachGraceForOptedInLocalPVC(t *testing.T) {
	for _, datastore := range []string{"", "0", "111"} {
		t.Run("datastore="+datastore, func(t *testing.T) {
			pv, pvc := newLocalPVAndPVC("vol-sticky", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
				annotationRestartOpt:  restartOptimizationAnnotationValue,
				annotationDetachGrace: "120",
			})
			pv.ResourceVersion = "1"
			pv.Annotations[annotationPlacementSummary] = `{"selectionPolicy":"least-used","fallbackUsed":true,"compatibilityAwareSelection":true}`
			if datastore == "" {
				delete(pv.Annotations, annotationDatastoreID)
			} else {
				pv.Annotations[annotationDatastoreID] = datastore
				pv.Spec.CSI.VolumeAttributes = map[string]string{annotationDatastoreID: datastore}
			}
			driver := newStickyTestDriver(t, pv, pvc)
			mockProvider := new(MockOpenNebulaVolumeProviderTestify)
			mockProvider.On("VolumeExists", mock.Anything, "vol-sticky").Return(1, 1, nil)
			mockProvider.On("NodeExists", mock.Anything, "node-1").Return(41, nil)
			mockProvider.On("GetVolumeInNode", mock.Anything, 1, 41).Return("vdb", nil).Twice()

			cs := getTestControllerServerWithDriver(mockProvider, &MockSharedFilesystemProviderTestify{}, driver)
			synctest.Test(t, func(t *testing.T) {
				resp, err := cs.ControllerUnpublishVolume(context.Background(), &csi.ControllerUnpublishVolumeRequest{
					VolumeId: "vol-sticky",
					NodeId:   "node-1",
				})
				require.NoError(t, err)
				require.NotNil(t, resp)
			})
			current, err := driver.kubeRuntime.client.CoreV1().PersistentVolumes().Get(context.Background(), pv.Name, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, "node-1", current.Annotations[annotationLastAttachedNode])
			got, present := current.Annotations[annotationDatastoreID]
			require.Equal(t, datastore != "", present)
			require.Equal(t, datastore, got)
			var summary map[string]json.RawMessage
			require.NoError(t, json.Unmarshal([]byte(current.Annotations[annotationPlacementSummary]), &summary))
			require.JSONEq(t, `"least-used"`, string(summary["selectionPolicy"]))
			require.JSONEq(t, "true", string(summary["fallbackUsed"]))
			require.JSONEq(t, "true", string(summary["compatibilityAwareSelection"]))
			require.JSONEq(t, `"node-1"`, string(summary["lastAttachedNode"]))

			state, ok := driver.stickyAttachments.Get("vol-sticky")
			require.True(t, ok)
			assert.Equal(t, "node-1", state.NodeID)
			assert.Equal(t, 120, state.GraceSeconds)
			mockProvider.AssertNotCalled(t, "DetachVolume", mock.Anything, "vol-sticky", "node-1")
			mockProvider.AssertExpectations(t)
		})
	}
}

func TestControllerUnpublishVolumeStartsMaintenanceHold(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-maint-hold", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{annotationRecoveryMode: recoveryModeManual})
	driver := newStickyTestDriver(t, pv, pvc)
	driver.PluginConfig.OverrideVal(config.MaintenanceReleaseMaxSecondsVar, 1200)
	driver.maintenanceMode = NewMaintenanceModeManager(driver, "default")
	driver.maintenanceMode.setState(true, true, false)

	mockProvider := new(MockOpenNebulaVolumeProviderTestify)
	mockProvider.On("VolumeExists", mock.Anything, "vol-maint-hold").Return(1, 1, nil)
	mockProvider.On("NodeExists", mock.Anything, "node-1").Return(41, nil)
	mockProvider.On("GetVolumeInNode", mock.Anything, 1, 41).Return("vdb", nil).Once()

	cs := getTestControllerServerWithDriver(mockProvider, &MockSharedFilesystemProviderTestify{}, driver)
	resp, err := cs.ControllerUnpublishVolume(context.Background(), &csi.ControllerUnpublishVolumeRequest{
		VolumeId: "vol-maint-hold",
		NodeId:   "node-1",
	})
	require.NoError(t, err)
	require.NotNil(t, resp)

	state, ok := driver.stickyAttachments.Get("vol-maint-hold")
	require.True(t, ok)
	assert.Equal(t, maintenanceStickyReason, state.Reason)
	assert.Equal(t, "node-1", state.NodeID)
	require.True(t, cs.currentVolumeHistory("vol-maint-hold").LastSafeDetachTime.IsZero())
	mockProvider.AssertNotCalled(t, "DetachVolume", mock.Anything, "vol-maint-hold", "node-1")
	mockProvider.AssertExpectations(t)
}

func TestControllerPublishVolumeBlocksCrossNodeDuringMaintenance(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-maint-block", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pv.Annotations[annotationLastAttachedNode] = "node-old"
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-old"}}
	driver := newStickyTestDriver(t, pv, pvc, node)
	driver.maintenanceMode = NewMaintenanceModeManager(driver, "default")
	driver.maintenanceMode.setState(true, true, false)

	mockProvider := new(MockOpenNebulaVolumeProviderTestify)
	mockProvider.On("VolumeExists", mock.Anything, "vol-maint-block").Return(1, 1, nil)
	mockProvider.On("NodeExists", mock.Anything, "node-new").Return(42, nil)

	cs := getTestControllerServerWithDriver(mockProvider, &MockSharedFilesystemProviderTestify{}, driver)
	resp, err := cs.ControllerPublishVolume(context.Background(), newPublishReq("vol-maint-block", "node-new"))
	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Equal(t, codes.Unavailable, status.Code(err))
	mockProvider.AssertNotCalled(t, "GetVolumeInNode", mock.Anything, 1, 42)
	mockProvider.AssertNotCalled(t, "AttachVolume", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	mockProvider.AssertExpectations(t)
}

func TestControllerPublishVolumeRejectsOpenNebulaMetadataDriftAndQuarantines(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-drift", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pvc.Spec.VolumeName = pv.Name
	driver := newStickyTestDriver(t, pv, pvc)
	driver.PluginConfig.OverrideVal(config.MetadataDriftQuarantineFailureThresholdVar, 2)
	driver.PluginConfig.OverrideVal(config.MetadataDriftQuarantineTTLSecondsVar, 1800)

	provider := new(MockOpenNebulaVolumeProviderTestify)
	provider.On("VolumeExists", mock.Anything, "vol-drift").Return(488, volumeSize, nil)
	provider.On("NodeExists", mock.Anything, "node-new").Return(181, nil)
	provider.On("GetVolumeInNode", mock.Anything, 488, 181).Return("", fmt.Errorf("not attached: %w", opennebula.ErrAttachmentNotFound)).Times(4)
	provider.On("InspectVolumeAttachment", mock.Anything, "vol-drift", "node-new").Return(&opennebula.VolumeAttachmentMetadata{
		VolumeHandle:    "vol-drift",
		ImageID:         488,
		ImageState:      "USED_PERS",
		ImageRunningVMs: 1,
		ImageVMIDs:      []int{160},
		RequestedNode:   "node-new",
		RequestedNodeID: 181,
		DiskRecords: []opennebula.VolumeDiskRecord{{
			NodeName: "node-old",
			NodeID:   160,
			DiskID:   12,
			Target:   "sdd",
		}},
	}, nil).Twice()

	cs := NewControllerServer(driver, provider, &MockSharedFilesystemProviderTestify{})
	req := newPublishReq("vol-drift", "node-new")
	_, err := cs.ControllerPublishVolume(context.Background(), req)
	require.Error(t, err)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	assert.Contains(t, err.Error(), "OpenNebula metadata drift")

	_, err = cs.ControllerPublishVolume(context.Background(), req)
	require.Error(t, err)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))

	cm, err := driver.kubeRuntime.client.CoreV1().ConfigMaps("default").Get(context.Background(), volumeQuarantineStateConfigMapName, metav1.GetOptions{})
	require.NoError(t, err)
	var state VolumeQuarantineState
	require.NoError(t, json.Unmarshal([]byte(cm.Data["vol-drift"]), &state))
	assert.Equal(t, 2, state.FailureCount)
	assert.True(t, state.ExpiresAt.After(time.Now()))
	assert.Equal(t, metadataDriftReason, state.Reason)
	provider.AssertNotCalled(t, "AttachVolume", mock.Anything, "vol-drift", "node-new", false, mock.Anything)
	provider.AssertExpectations(t)
}

func TestControllerPublishVolumeClassifiesHostArtifactConflictAndQuarantines(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-host-artifact", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pvc.Spec.VolumeName = pv.Name
	driver := newStickyTestDriver(t, pv, pvc)
	driver.PluginConfig.OverrideVal(config.HostArtifactQuarantineFailureThresholdVar, 1)
	driver.PluginConfig.OverrideVal(config.HostArtifactQuarantineTTLSecondsVar, 3600)

	conflict := &opennebula.HostArtifactConflictError{
		Classification: opennebula.HostArtifactConflictClassification,
		Target: opennebula.HostArtifactAttachmentTarget{
			VolumeHandle:        "vol-host-artifact",
			ImageID:             233,
			NodeName:            "node-161",
			VMID:                161,
			DiskID:              2,
			Target:              "sdb",
			LVName:              "lv-one-161-2",
			SystemDatastoreID:   104,
			SystemDatastoreName: "DEVONeb1",
			SystemDatastoreTM:   "fs_lvm_ssh",
		},
		RawMessage: `ATTACHDISK: Logical volume "lv-one-161-2" already exists`,
		Cause:      errors.New("attach failed"),
	}

	provider := new(MockOpenNebulaVolumeProviderTestify)
	provider.On("VolumeExists", mock.Anything, "vol-host-artifact").Return(233, volumeSize, nil)
	provider.On("NodeExists", mock.Anything, "node-161").Return(161, nil)
	provider.On("GetVolumeInNode", mock.Anything, 233, 161).Return("", fmt.Errorf("not attached: %w", opennebula.ErrAttachmentNotFound)).Twice()
	provider.On("AttachVolume", mock.Anything, "vol-host-artifact", "node-161", false, mock.Anything).Return(conflict).Once()

	cs := NewControllerServer(driver, provider, &MockSharedFilesystemProviderTestify{})
	_, err := cs.ControllerPublishVolume(context.Background(), newPublishReq("vol-host-artifact", "node-161"))
	require.Error(t, err)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	assert.Contains(t, err.Error(), "lv-one-161-2")

	cm, err := driver.kubeRuntime.client.CoreV1().ConfigMaps("default").Get(context.Background(), hostArtifactStateConfigMapName, metav1.GetOptions{})
	require.NoError(t, err)
	var state HostArtifactQuarantineState
	require.NoError(t, json.Unmarshal([]byte(cm.Data["vm-161.disk-2"]), &state))
	assert.Equal(t, 1, state.FailureCount)
	assert.True(t, state.ExpiresAt.After(time.Now()))
	assert.Equal(t, "vol-host-artifact", state.VolumeID)
	assert.Equal(t, "lv-one-161-2", state.LVName)
	assert.Contains(t, state.RepairHint, "read-only quarantine")
	provider.AssertExpectations(t)
}

func TestControllerPublishVolumeBlocksActiveHostArtifactQuarantine(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-host-artifact-active", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pvc.Spec.VolumeName = pv.Name
	driver := newStickyTestDriver(t, pv, pvc)
	_, active, err := driver.hostArtifactQuarantine.MarkFailure(context.Background(), HostArtifactQuarantineState{
		Key:            "vm-161.disk-2",
		Classification: opennebula.HostArtifactConflictClassification,
		Reason:         hostArtifactReason,
		VolumeID:       "vol-host-artifact-active",
		NodeName:       "node-161",
		VMID:           161,
		DiskID:         2,
		LVName:         "lv-one-161-2",
		Message:        "stale host LV lv-one-161-2 blocks attach",
	}, 1, time.Hour)
	require.NoError(t, err)
	require.True(t, active)

	provider := new(MockOpenNebulaVolumeProviderTestify)
	provider.On("VolumeExists", mock.Anything, "vol-host-artifact-active").Return(233, volumeSize, nil)
	provider.On("NodeExists", mock.Anything, "node-161").Return(161, nil)

	cs := NewControllerServer(driver, provider, &MockSharedFilesystemProviderTestify{})
	_, err = cs.ControllerPublishVolume(context.Background(), newPublishReq("vol-host-artifact-active", "node-161"))
	require.Error(t, err)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	assert.Contains(t, err.Error(), "host artifact quarantine is active")
	provider.AssertNotCalled(t, "GetVolumeInNode", mock.Anything, mock.Anything, mock.Anything)
	provider.AssertNotCalled(t, "AttachVolume", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	provider.AssertExpectations(t)
}

func TestControllerPublishRedactsPersistedSlotQuarantine(t *testing.T) {
	for _, mode := range []string{"same-handle-rebound", "observe-same-handle-rebound", "other-volume", "observe-other-volume", "refresh-unavailable", "target-unavailable", "empty-slot"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			const volume = "vol-request"
			const generic = "host artifact quarantine is active for the requested attachment slot"
			pv, pvc := newLocalPVAndPVC(volume, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
			if strings.HasPrefix(mode, "observe-") {
				pv.Annotations[annotationRecoveryMode] = recoveryModeObserve
			}
			if strings.HasSuffix(mode, "rebound") {
				pvc.Namespace, pvc.UID = "new-tenant", "new-claim"
				pv.Spec.ClaimRef.Namespace, pv.Spec.ClaimRef.UID = pvc.Namespace, pvc.UID
			}
			driver := newStickyTestDriver(t, pv, pvc, newReadyNode("node-161", true))
			owner := "different-tenant-volume"
			if strings.HasSuffix(mode, "rebound") {
				owner = volume
			}
			now := time.Now().UTC()
			state := HostArtifactQuarantineState{
				Key: "vm-161.disk-2", VolumeID: owner, VMID: 161, DiskID: 2, FailureCount: 1,
				FirstObservedAt: now, LastObservedAt: now, ExpiresAt: now.Add(time.Hour),
				Message: "private provider error lv-one-161-2", RepairHint: "private repair hint",
			}
			payload, err := json.Marshal(state)
			require.NoError(t, err)
			if mode == "empty-slot" {
				payload = nil
			}
			require.NoError(t, driver.kubeRuntime.UpsertConfigMapData(ctx, "default", hostArtifactStateConfigMapName, map[string]string{state.Key: string(payload)}))
			var quarantineCleared atomic.Bool
			if mode == "refresh-unavailable" {
				driver.kubeRuntime.client.(*fake.Clientset).PrependReactor("get", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
					if action.(ktesting.GetAction).GetName() == hostArtifactStateConfigMapName && quarantineCleared.Load() {
						return true, nil, errors.New("quarantine refresh unavailable")
					}
					return false, nil, nil
				})
			}
			require.Empty(t, driver.hostArtifactQuarantine.Snapshot())
			provider := new(MockOpenNebulaVolumeProviderTestify)
			provider.On("VolumeExists", mock.Anything, volume).Return(233, volumeSize, nil)
			provider.On("NodeExists", mock.Anything, "node-161").Return(161, nil)
			var targetErr error
			if mode == "target-unavailable" {
				targetErr = errors.New("provider-private target error")
			}
			provider.On("InspectHostArtifactAttachmentTarget", mock.Anything, volume, "node-161", mock.Anything).
				Return(&opennebula.HostArtifactAttachmentTarget{VMID: 161, DiskID: 2}, targetErr).Once().Run(func(mock.Arguments) {
				if mode == "refresh-unavailable" {
					configMaps := driver.kubeRuntime.client.CoreV1().ConfigMaps("default")
					cm, err := configMaps.Get(ctx, hostArtifactStateConfigMapName, metav1.GetOptions{})
					require.NoError(t, err)
					delete(cm.Data, state.Key)
					_, err = configMaps.Update(ctx, cm, metav1.UpdateOptions{})
					require.NoError(t, err)
					quarantineCleared.Store(true)
				}
			})
			if mode == "observe-other-volume" {
				provider.On("GetVolumeInNode", mock.Anything, 233, 161).Return("vdb", nil)
			}
			client := reviewControllerClient(t, NewControllerServer(driver, provider, nil))
			reply, err := client.ControllerPublishVolume(ctx, newPublishReq(volume, "node-161"))
			events, eventErr := driver.kubeRuntime.client.CoreV1().Events(pvc.Namespace).List(ctx, metav1.ListOptions{})
			require.NoError(t, eventErr)
			var warnings []string
			for _, event := range events.Items {
				if event.Reason == eventReasonHostArtifactQuarantined {
					require.Equal(t, pvc.UID, event.InvolvedObject.UID)
					warnings = append(warnings, event.Message)
				}
			}
			switch mode {
			case "same-handle-rebound", "other-volume":
				require.Equal(t, codes.FailedPrecondition, status.Code(err))
				require.Nil(t, reply)
				require.Equal(t, generic, status.Convert(err).Message())
				require.Equal(t, []string{generic}, warnings)
			case "target-unavailable", "empty-slot", "refresh-unavailable":
				require.Equal(t, codes.Unavailable, status.Code(err))
				require.Nil(t, reply)
				require.NotContains(t, err.Error(), "provider-private")
				require.Empty(t, warnings)
				if mode == "refresh-unavailable" {
					require.True(t, quarantineCleared.Load())
				}
			case "observe-same-handle-rebound":
				require.Equal(t, codes.FailedPrecondition, status.Code(err))
				require.Nil(t, reply)
				require.NotContains(t, err.Error(), "private")
				require.Equal(t, []string{generic}, warnings)
			case "observe-other-volume":
				require.NoError(t, err)
				require.NotNil(t, reply)
				require.Equal(t, []string{generic}, warnings)
			}
			provider.AssertNotCalled(t, "AttachVolume", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			provider.AssertExpectations(t)
		})
	}
}

func TestControllerUnpublishVolumeClassifiesDetachMetadataDrift(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-detach-drift", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pvc.Spec.VolumeName = pv.Name
	driver := newStickyTestDriver(t, pv, pvc, newReadyNode("node-old", true))
	driver.PluginConfig.OverrideVal(config.MetadataDriftQuarantineFailureThresholdVar, 1)

	provider := new(MockOpenNebulaVolumeProviderTestify)
	provider.On("VolumeExists", mock.Anything, "vol-detach-drift").Return(489, volumeSize, nil)
	provider.On("NodeExists", mock.Anything, "node-old").Return(160, nil)
	provider.On("GetVolumeInNode", mock.Anything, 489, 160).Return("sdd", nil).Twice()
	provider.On("DetachVolume", mock.Anything, "vol-detach-drift", "node-old").Return(errors.New("DETACHDISK: Could not detach sdd")).Once()
	provider.On("InspectVolumeAttachment", mock.Anything, "vol-detach-drift", "node-old").Return(&opennebula.VolumeAttachmentMetadata{
		VolumeHandle:            "vol-detach-drift",
		ImageID:                 489,
		ImageState:              "USED_PERS",
		ImageRunningVMs:         1,
		ImageVMIDs:              []int{160},
		RequestedNode:           "node-old",
		RequestedNodeID:         160,
		AttachedToRequestedNode: true,
		DiskRecords: []opennebula.VolumeDiskRecord{{
			NodeName: "node-old",
			NodeID:   160,
			DiskID:   12,
			Target:   "sdd",
		}},
	}, nil).Once()

	cs := NewControllerServer(driver, provider, &MockSharedFilesystemProviderTestify{})
	_, err := cs.ControllerUnpublishVolume(context.Background(), &csi.ControllerUnpublishVolumeRequest{
		VolumeId: "vol-detach-drift",
		NodeId:   "node-old",
	})
	require.Error(t, err)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	assert.Contains(t, err.Error(), "OpenNebula detach failed")

	cm, err := driver.kubeRuntime.client.CoreV1().ConfigMaps("default").Get(context.Background(), volumeQuarantineStateConfigMapName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Contains(t, cm.Data, "vol-detach-drift")
	provider.AssertExpectations(t)
}

func TestControllerPublishVolumeRejectsAlreadyAttachedWhenLocalDeviceUnconfirmed(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-runtime-missing", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	pvc.Spec.VolumeName = pv.Name
	report := LocalDeviceMissingReport{
		Node:              "node-161",
		VolumeID:          "vol-runtime-missing",
		VolumeName:        "sdb",
		FailureClass:      localDeviceFailureClassRuntimeAttachmentMissing,
		ExpectedTarget:    "sdb",
		DeviceSerial:      "onecsi-244",
		OpenNebulaImageID: "244",
		FirstObservedAt:   time.Now().UTC().Add(-time.Minute),
		LastObservedAt:    time.Now().UTC(),
		Attempts:          3,
		AttachmentState:   localDeviceAttachmentStateRuntimeUnconfirmed,
	}
	payload, err := json.Marshal(report)
	require.NoError(t, err)
	driver := newStickyTestDriver(t, pv, pvc, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: localDeviceStateConfigMapName, Namespace: namespaceFromServiceAccount()},
		Data: map[string]string{
			localDeviceReportKey("node-161", "vol-runtime-missing"): string(payload),
		},
	})

	provider := new(MockOpenNebulaVolumeProviderTestify)
	provider.On("VolumeExists", mock.Anything, "vol-runtime-missing").Return(244, volumeSize, nil)
	provider.On("NodeExists", mock.Anything, "node-161").Return(161, nil)
	provider.On("GetVolumeInNode", mock.Anything, 244, 161).Return("sdb", nil).Once()

	cs := NewControllerServer(driver, provider, &MockSharedFilesystemProviderTestify{})
	_, err = cs.ControllerPublishVolume(context.Background(), newPublishReq("vol-runtime-missing", "node-161"))
	require.Error(t, err)
	assert.Equal(t, codes.Unavailable, status.Code(err))
	assert.Contains(t, err.Error(), "runtime attachment")
	provider.AssertNotCalled(t, "AttachVolume", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	provider.AssertExpectations(t)
}

func TestControllerPublishVolumeReusesStickyAttachmentOnSameNode(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-reuse", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
		annotationRestartOpt: restartOptimizationAnnotationValue,
	})
	driver := newStickyTestDriver(t, pv, pvc)
	require.NoError(t, driver.stickyAttachments.StartGrace(context.Background(), StickyAttachmentState{
		VolumeID:     "vol-reuse",
		NodeID:       "node-1",
		Backend:      "local",
		PVCNamespace: "default",
		PVCName:      "pvc-vol-reuse",
		StartedAt:    time.Now().Add(-10 * time.Second),
		ExpiresAt:    time.Now().Add(90 * time.Second),
		GraceSeconds: 90,
		Reason:       "stateful_restart",
	}))

	mockProvider := new(MockOpenNebulaVolumeProviderTestify)
	mockProvider.On("VolumeExists", mock.Anything, "vol-reuse").Return(1, 1, nil)
	mockProvider.On("NodeExists", mock.Anything, "node-1").Return(41, nil)
	mockProvider.On("GetVolumeInNode", mock.Anything, 1, 41).Return("", fmt.Errorf("not attached: %w", opennebula.ErrAttachmentNotFound)).Once()
	mockProvider.On("GetVolumeInNode", mock.Anything, 1, 41).Return("vdc", nil).Times(5)

	cs := getTestControllerServerWithDriver(mockProvider, &MockSharedFilesystemProviderTestify{}, driver)
	resp, err := cs.ControllerPublishVolume(context.Background(), newPublishReq("vol-reuse", "node-1"))
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, "vdc", resp.GetPublishContext()["volumeName"])
	_, ok := driver.stickyAttachments.Get("vol-reuse")
	assert.False(t, ok)
	mockProvider.AssertNotCalled(t, "AttachVolume", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	mockProvider.AssertNotCalled(t, "DetachVolume", mock.Anything, mock.Anything, mock.Anything)
	mockProvider.AssertExpectations(t)
}

func TestControllerPublishVolumeBlocksStickyAttachmentOnDifferentNode(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-move", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
		annotationRestartOpt: restartOptimizationAnnotationValue,
	})
	driver := newStickyTestDriver(t, pv, pvc)
	require.NoError(t, driver.stickyAttachments.StartGrace(context.Background(), StickyAttachmentState{
		VolumeID:     "vol-move",
		NodeID:       "node-old",
		Backend:      "local",
		PVCNamespace: "default",
		PVCName:      "pvc-vol-move",
		StartedAt:    time.Now().Add(-10 * time.Second),
		ExpiresAt:    time.Now().Add(90 * time.Second),
		GraceSeconds: 90,
		Reason:       "stateful_restart",
	}))

	mockProvider := new(MockOpenNebulaVolumeProviderTestify)
	mockProvider.On("VolumeExists", mock.Anything, "vol-move").Return(1, 1, nil)
	mockProvider.On("NodeExists", mock.Anything, "node-new").Return(42, nil)

	cs := getTestControllerServerWithDriver(mockProvider, &MockSharedFilesystemProviderTestify{}, driver)
	resp, err := cs.ControllerPublishVolume(context.Background(), newPublishReq("vol-move", "node-new"))
	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Equal(t, codes.Unavailable, status.Code(err))
	_, ok := driver.stickyAttachments.Get("vol-move")
	assert.True(t, ok)
	mockProvider.AssertNotCalled(t, "GetVolumeInNode", mock.Anything, 1, 42)
	mockProvider.AssertNotCalled(t, "DetachVolume", mock.Anything, mock.Anything, mock.Anything)
	mockProvider.AssertNotCalled(t, "AttachVolume", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	mockProvider.AssertNotCalled(t, "NodeExists", mock.Anything, "node-old")
	mockProvider.AssertExpectations(t)
}

func TestControllerPublishVolumeAllowsOverrideForProtectedCrossNodeAttach(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-move-override", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
		annotationRestartOpt: restartOptimizationAnnotationValue,
	})
	pv.Annotations[annotationAllowCrossNodeUntil] = time.Now().UTC().Add(5 * time.Minute).Format(time.RFC3339)
	pv.ResourceVersion = "1"
	driver := newStickyTestDriver(t, pv, pvc, newReadyNode("node-old", true), newReadyNode("node-new", true))
	require.NoError(t, driver.stickyAttachments.StartGrace(context.Background(), StickyAttachmentState{
		VolumeID:     "vol-move-override",
		NodeID:       "node-old",
		Backend:      "local",
		PVCNamespace: "default",
		PVCName:      "pvc-vol-move-override",
		StartedAt:    time.Now().Add(-10 * time.Second),
		ExpiresAt:    time.Now().Add(90 * time.Second),
		GraceSeconds: 90,
		Reason:       "stateful_restart",
	}))

	mockProvider := new(MockOpenNebulaVolumeProviderTestify)
	mockProvider.On("VolumeExists", mock.Anything, "vol-move-override").Return(1, 1, nil)
	mockProvider.On("NodeExists", mock.Anything, "node-new").Return(42, nil)
	mockProvider.On("NodeExists", mock.Anything, "node-old").Return(41, nil)
	mockProvider.On("GetVolumeInNode", mock.Anything, 1, 42).Return("", fmt.Errorf("not attached: %w", opennebula.ErrAttachmentNotFound)).Twice()
	mockProvider.On("GetVolumeInNode", mock.Anything, 1, 41).Return("vdc", nil).Once()
	mockProvider.On("GetVolumeInNode", mock.Anything, 1, 41).Return("", opennebula.ErrAttachmentNotFound).Twice()
	mockProvider.On("DetachVolume", mock.Anything, "vol-move-override", "node-old").Return(nil).Once()
	mockProvider.On("AttachVolume", mock.Anything, "vol-move-override", "node-new", false, mock.Anything).Return(nil).Once()
	mockProvider.On("GetVolumeInNode", mock.Anything, 1, 42).Return("vdd", nil).Times(6)

	cs := getTestControllerServerWithDriver(mockProvider, &MockSharedFilesystemProviderTestify{}, driver)
	resp, err := cs.ControllerPublishVolume(context.Background(), newPublishReq("vol-move-override", "node-new"))
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, "vdd", resp.GetPublishContext()["volumeName"])
	_, ok := driver.stickyAttachments.Get("vol-move-override")
	assert.False(t, ok)
	updatedPV, getErr := driver.kubeRuntime.client.CoreV1().PersistentVolumes().Get(context.Background(), pv.Name, metav1.GetOptions{})
	require.NoError(t, getErr)
	assert.NotContains(t, updatedPV.Annotations, annotationAllowCrossNodeUntil)
	mockProvider.AssertExpectations(t)
}

func TestControllerPublishVolumeClearsStickyWhenOldAttachmentAlreadyAbsent(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-absent", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
		annotationRestartOpt: restartOptimizationAnnotationValue,
	})
	driver := newStickyTestDriver(t, pv, pvc)
	require.NoError(t, driver.stickyAttachments.StartGrace(context.Background(), StickyAttachmentState{
		VolumeID:     "vol-absent",
		NodeID:       "node-old",
		Backend:      "local",
		PVCNamespace: "default",
		PVCName:      "pvc-vol-absent",
		StartedAt:    time.Now().Add(-10 * time.Second),
		ExpiresAt:    time.Now().Add(90 * time.Second),
		GraceSeconds: 90,
		Reason:       "stateful_restart",
	}))

	mockProvider := new(MockOpenNebulaVolumeProviderTestify)
	mockProvider.On("NodeExists", mock.Anything, "node-old").Return(41, nil)
	mockProvider.On("GetVolumeInNode", mock.Anything, 1, 41).Return("", fmt.Errorf("already absent: %w", opennebula.ErrAttachmentNotFound)).Once()

	cs := getTestControllerServerWithDriver(mockProvider, &MockSharedFilesystemProviderTestify{}, driver)
	handled, resp, err := cs.reuseStickyAttachment(context.Background(), newPublishReq("vol-absent", "node-new"), 1, 42, KubernetesNodeIdentity{})
	require.NoError(t, err)
	assert.False(t, handled)
	assert.Nil(t, resp)
	_, ok := driver.stickyAttachments.Get("vol-absent")
	assert.False(t, ok)
	mockProvider.AssertNotCalled(t, "DetachVolume", mock.Anything, mock.Anything, mock.Anything)
	mockProvider.AssertExpectations(t)
}

func TestControllerPublishVolumeBlocksCrossNodeWhenOldNodeHotplugStuck(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-stuck", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
		annotationRestartOpt: restartOptimizationAnnotationValue,
	})
	driver := newStickyTestDriver(t, pv, pvc)
	driver.kubeRuntime.inventoryClient = newInventoryFakeClient(t, &inventoryv1alpha1.OpenNebulaNode{
		ObjectMeta: metav1.ObjectMeta{Name: "node-old"},
		Status: inventoryv1alpha1.OpenNebulaNodeStatus{
			DisplayState: "HotplugStuck",
			Hotplug: inventoryv1alpha1.OpenNebulaNodeHotplugStatus{
				Diagnosis: inventoryv1alpha1.OpenNebulaNodeHotplugDiagnosisStatus{
					Classification: opennebula.HotplugClassificationStuck,
					Operation:      "attach",
					VolumeHandle:   "vol-stuck",
					DiskAttachFlag: "YES",
				},
			},
		},
	})
	require.NoError(t, driver.stickyAttachments.StartGrace(context.Background(), StickyAttachmentState{
		VolumeID:     "vol-stuck",
		NodeID:       "node-old",
		Backend:      "local",
		PVCNamespace: "default",
		PVCName:      "pvc-vol-stuck",
		StartedAt:    time.Now().Add(-10 * time.Second),
		ExpiresAt:    time.Now().Add(90 * time.Second),
		GraceSeconds: 90,
		Reason:       "stateful_restart",
	}))

	mockProvider := new(MockOpenNebulaVolumeProviderTestify)
	mockProvider.On("VolumeExists", mock.Anything, "vol-stuck").Return(1, 1, nil)
	mockProvider.On("NodeExists", mock.Anything, "node-new").Return(42, nil)

	cs := getTestControllerServerWithDriver(mockProvider, &MockSharedFilesystemProviderTestify{}, driver)
	resp, err := cs.ControllerPublishVolume(context.Background(), newPublishReq("vol-stuck", "node-new"))
	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Equal(t, codes.Unavailable, status.Code(err))
	mockProvider.AssertNotCalled(t, "GetVolumeInNode", mock.Anything, 1, 42)
	mockProvider.AssertNotCalled(t, "DetachVolume", mock.Anything, mock.Anything, mock.Anything)
	mockProvider.AssertExpectations(t)
}

func TestControllerUnpublishVolumeRescuesSameNodeDesiredVolume(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-rescue", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{annotationRecoveryMode: recoveryModeManual})
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-rescue", Namespace: "default"},
		Spec: corev1.PodSpec{
			NodeName: "node-1",
			Volumes: []corev1.Volume{{
				Name: "data",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	driver := newStickyTestDriver(t, pv, pvc, pod)

	mockProvider := new(MockOpenNebulaVolumeProviderTestify)
	mockProvider.On("VolumeExists", mock.Anything, "vol-rescue").Return(1, 1, nil)
	mockProvider.On("NodeExists", mock.Anything, "node-1").Return(41, nil)
	mockProvider.On("GetVolumeInNode", mock.Anything, 1, 41).Return("vdb", nil).Twice()

	cs := getTestControllerServerWithDriver(mockProvider, &MockSharedFilesystemProviderTestify{}, driver)
	resp, err := cs.ControllerUnpublishVolume(context.Background(), &csi.ControllerUnpublishVolumeRequest{
		VolumeId: "vol-rescue",
		NodeId:   "node-1",
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.True(t, cs.currentVolumeHistory("vol-rescue").LastSafeDetachTime.IsZero())
	mockProvider.AssertNotCalled(t, "DetachVolume", mock.Anything, mock.Anything, mock.Anything)
	mockProvider.AssertExpectations(t)
}

func TestExpireStickyDetachClearsAlreadyAbsentAttachment(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-expired-absent", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	driver := newStickyTestDriver(t, pv, pvc)
	state := StickyAttachmentState{
		VolumeID:     "vol-expired-absent",
		NodeID:       "node-1",
		Backend:      "local",
		PVCNamespace: "default",
		PVCName:      "pvc-vol-expired-absent",
		StartedAt:    time.Now().Add(-2 * time.Minute),
		ExpiresAt:    time.Now().Add(-time.Minute),
		GraceSeconds: 60,
		Reason:       "stateful_restart",
	}
	require.NoError(t, driver.stickyAttachments.StartGrace(context.Background(), state))

	mockProvider := new(MockOpenNebulaVolumeProviderTestify)
	mockProvider.On("VolumeExists", mock.Anything, "vol-expired-absent").Return(1, 1, nil)
	mockProvider.On("NodeExists", mock.Anything, "node-1").Return(41, nil)
	mockProvider.On("GetVolumeInNode", mock.Anything, 1, 41).Return("", fmt.Errorf("already absent: %w", opennebula.ErrAttachmentNotFound)).Once()

	cs := getTestControllerServerWithDriver(mockProvider, &MockSharedFilesystemProviderTestify{}, driver)
	cs.expireStickyDetach(context.Background(), state)

	_, ok := driver.stickyAttachments.Get("vol-expired-absent")
	assert.False(t, ok)
	mockProvider.AssertNotCalled(t, "DetachVolume", mock.Anything, mock.Anything, mock.Anything)
	mockProvider.AssertExpectations(t)
}

func TestMaintenanceAttachedNodesIgnoresDeletingVolumeAttachments(t *testing.T) {
	now := metav1.Now()
	pvName := "pv-vol"
	attached, conflicts := maintenanceAttachedNodesByPV([]storagev1.VolumeAttachment{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "va-deleting", DeletionTimestamp: &now},
			Spec: storagev1.VolumeAttachmentSpec{
				NodeName: "node-a",
				Source:   storagev1.VolumeAttachmentSource{PersistentVolumeName: &pvName},
			},
			Status: storagev1.VolumeAttachmentStatus{Attached: true},
		},
	})
	assert.Empty(t, attached)
	assert.Empty(t, conflicts)
}

func TestControllerUnpublishVolumeBypassesStickyDetachWhenNodeNotReady(t *testing.T) {
	pv, pvc := newLocalPVAndPVC("vol-bypass", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, map[string]string{
		annotationRestartOpt: restartOptimizationAnnotationValue,
	})
	node := newReadyNode("node-1", false)
	driver := newStickyTestDriver(t, pv, pvc, node)
	driver.PluginConfig.OverrideVal(config.LocalRestartRequireNodeReadyVar, true)

	mockProvider := new(MockOpenNebulaVolumeProviderTestify)
	mockProvider.On("VolumeExists", mock.Anything, "vol-bypass").Return(1, 1, nil)
	mockProvider.On("NodeExists", mock.Anything, "node-1").Return(41, nil)
	mockProvider.On("GetVolumeInNode", mock.Anything, 1, 41).Return("vdb", nil).Twice()
	mockProvider.On("DetachVolume", mock.Anything, "vol-bypass", "node-1").Return(nil).Once()

	cs := getTestControllerServerWithDriver(mockProvider, &MockSharedFilesystemProviderTestify{}, driver)
	resp, err := cs.ControllerUnpublishVolume(context.Background(), &csi.ControllerUnpublishVolumeRequest{
		VolumeId: "vol-bypass",
		NodeId:   "node-1",
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
	_, ok := driver.stickyAttachments.Get("vol-bypass")
	assert.False(t, ok)
	mockProvider.AssertExpectations(t)
}

func TestControllerUnpublishVolumePausesHotplugAfterUnhealthyNodeFailures(t *testing.T) {
	node := newReadyNode("node-1", false)
	pv, pvc := newLocalPVAndPVC("vol-pause", []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, nil)
	driver := newStickyTestDriver(t, pv, pvc, node)
	driver.PluginConfig.OverrideVal(config.NodeHotplugGuardEnabledVar, true)
	driver.PluginConfig.OverrideVal(config.NodeHotplugGuardFailureThresholdVar, 2)
	driver.PluginConfig.OverrideVal(config.NodeHotplugGuardRequireKubernetesReadyVar, true)
	driver.PluginConfig.OverrideVal(config.NodeHotplugGuardRequireOpenNebulaReadyVar, true)

	timeoutErr := &opennebula.HotplugTimeoutError{
		Operation:            "detach",
		Volume:               "vol-pause",
		Node:                 "node-1",
		Timeout:              time.Second,
		LastObservedAttached: true,
		LastObservedReady:    true,
		Cause:                errors.New("wrong state HOTPLUG"),
	}
	mockProvider := new(MockOpenNebulaVolumeProviderTestify)
	mockProvider.On("VolumeExists", mock.Anything, "vol-pause").Return(1, 1, nil)
	mockProvider.On("NodeExists", mock.Anything, "node-1").Return(41, nil)
	mockProvider.On("GetVolumeInNode", mock.Anything, 1, 41).Return("vdb", nil).Times(5)
	mockProvider.On("NodeReady", mock.Anything, "node-1").Return(true, nil).Times(3)
	mockProvider.On("DetachVolume", mock.Anything, "vol-pause", "node-1").Return(timeoutErr).Twice()

	cs := getTestControllerServerWithDriver(mockProvider, &MockSharedFilesystemProviderTestify{}, driver)
	req := &csi.ControllerUnpublishVolumeRequest{VolumeId: "vol-pause", NodeId: "node-1"}

	_, err := cs.ControllerUnpublishVolume(context.Background(), req)
	require.Error(t, err)
	assert.Equal(t, codes.Internal, status.Code(err))

	_, err = cs.ControllerUnpublishVolume(context.Background(), req)
	require.Error(t, err)
	assert.Equal(t, codes.Internal, status.Code(err))

	_, err = cs.ControllerUnpublishVolume(context.Background(), req)
	require.Error(t, err)
	assert.Equal(t, codes.Unavailable, status.Code(err))

	state, ok := driver.hotplugGuard.Get("node-1")
	require.True(t, ok)
	assert.True(t, state.PauseUntilReady)
	assert.Equal(t, 2, state.FailureCount)
	assert.Equal(t, "kubernetes_node_not_ready", state.Reason)
	assert.False(t, state.KubernetesReady)
	assert.True(t, state.OpenNebulaReady)
	mockProvider.AssertExpectations(t)
}

func TestHotplugGuardTreatsUnschedulableAsUnhealthyOnlyDuringMaintenance(t *testing.T) {
	node := newReadyNode("node-1", true)
	node.Spec.Unschedulable = true
	driver := newStickyTestDriver(t, node)
	driver.PluginConfig.OverrideVal(config.NodeHotplugGuardRequireKubernetesReadyVar, true)
	driver.PluginConfig.OverrideVal(config.NodeHotplugGuardRequireOpenNebulaReadyVar, true)

	mockProvider := new(MockOpenNebulaVolumeProviderTestify)
	mockProvider.On("NodeReady", mock.Anything, "node-1").Return(true, nil).Twice()
	cs := getTestControllerServerWithDriver(mockProvider, &MockSharedFilesystemProviderTestify{}, driver)

	health := cs.nodeHotplugHealth(context.Background(), "node-1", false)
	require.True(t, health.KubernetesReady)
	require.True(t, health.OpenNebulaReady)
	require.True(t, health.Unschedulable)
	assert.False(t, cs.hotplugNodeUnhealthy(health))

	driver.maintenanceMode = NewMaintenanceModeManager(driver, "default")
	driver.maintenanceMode.setState(true, false, false)
	health = cs.nodeHotplugHealth(context.Background(), "node-1", false)
	assert.True(t, cs.hotplugNodeUnhealthy(health))
	assert.Equal(t, "kubernetes_node_unschedulable", cs.hotplugUnhealthyReason(health))
	mockProvider.AssertExpectations(t)
}

func TestHotplugGuardCleanupClearsReadyCordonedNodeOutsideMaintenance(t *testing.T) {
	node := newReadyNode("node-1", true)
	node.Spec.Unschedulable = true
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: hotplugStateConfigMapName, Namespace: namespaceFromServiceAccount()},
		Data:       map[string]string{"node-1": "stale"},
	}
	driver := newStickyTestDriver(t, node, cm)
	driver.PluginConfig.OverrideVal(config.NodeHotplugGuardEnabledVar, true)
	driver.PluginConfig.OverrideVal(config.NodeHotplugGuardRequireKubernetesReadyVar, true)
	driver.PluginConfig.OverrideVal(config.NodeHotplugGuardRequireOpenNebulaReadyVar, true)
	driver.maintenanceMode = NewMaintenanceModeManager(driver, "default")
	driver.maintenanceMode.setState(true, false, false)
	paused := driver.hotplugGuard.MarkPaused(opennebula.HotplugCooldownState{
		Node:            "node-1",
		Operation:       "detach",
		Volume:          "vol-1",
		KubernetesReady: false,
		OpenNebulaReady: false,
		Unschedulable:   true,
	})

	mockProvider := new(MockOpenNebulaVolumeProviderTestify)
	mockProvider.On("NodeReady", mock.Anything, "node-1").Return(true, nil).Twice()
	cs := getTestControllerServerWithDriver(mockProvider, &MockSharedFilesystemProviderTestify{}, driver)

	cs.persistHotplugStateSnapshot(t.Context(), paused)
	cs.reconcileHotplugGuardCleanup(context.Background())
	_, ok := driver.hotplugGuard.Get("node-1")
	assert.True(t, ok)
	updated, err := driver.kubeRuntime.client.CoreV1().ConfigMaps(namespaceFromServiceAccount()).Get(context.Background(), hotplugStateConfigMapName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Contains(t, updated.Data, "node-1")

	driver.maintenanceMode.setState(false, false, false)
	cs.reconcileHotplugGuardCleanup(context.Background())
	_, ok = driver.hotplugGuard.Get("node-1")
	assert.False(t, ok)
	updated, err = driver.kubeRuntime.client.CoreV1().ConfigMaps(namespaceFromServiceAccount()).Get(context.Background(), hotplugStateConfigMapName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.NotContains(t, updated.Data, "node-1")
	mockProvider.AssertExpectations(t)
}

func TestLoadHotplugGuardStateIsReadOnlyUntilLeaderCleanup(t *testing.T) {
	expiredState := opennebula.HotplugCooldownState{
		Node:      "node-expired",
		Operation: "detach",
		Volume:    "vol-expired",
		ExpiresAt: time.Now().Add(-time.Hour),
	}
	activeState := opennebula.HotplugCooldownState{
		Node:      "node-active",
		Operation: "attach",
		Volume:    "vol-active",
		ExpiresAt: time.Now().Add(time.Hour),
	}
	expiredPayload, err := json.Marshal(expiredState)
	require.NoError(t, err)
	activePayload, err := json.Marshal(activeState)
	require.NoError(t, err)
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: hotplugStateConfigMapName, Namespace: namespaceFromServiceAccount()},
		Data: map[string]string{
			"node-expired":          string(expiredPayload),
			"node-active":           string(activePayload),
			maintenanceModeKey:      "false",
			maintenanceReadyKey:     "true",
			maintenanceModeAliasKey: "false",
		},
	}
	driver := newStickyTestDriver(t, cm)
	driver.kubeRuntime.client.(*fake.Clientset).ClearActions()

	require.NoError(t, driver.loadHotplugGuardState(context.Background()))

	_, expiredLoaded := driver.hotplugGuard.Get("node-expired")
	assert.False(t, expiredLoaded)
	_, activeLoaded := driver.hotplugGuard.Get("node-active")
	assert.True(t, activeLoaded)
	updated, err := driver.kubeRuntime.client.CoreV1().ConfigMaps(namespaceFromServiceAccount()).Get(context.Background(), hotplugStateConfigMapName, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, cm.Data, updated.Data)
	for _, action := range driver.kubeRuntime.client.(*fake.Clientset).Actions() {
		require.Equal(t, "get", action.GetVerb())
	}
	driver.controllerLeadership = &ControllerLeadership{enabled: true}
	driver.PluginConfig.OverrideVal(config.NodeHotplugGuardEnabledVar, true)
	driver.PluginConfig.OverrideVal(config.NodeHotplugGuardRequireKubernetesReadyVar, false)
	provider := new(MockOpenNebulaVolumeProviderTestify)
	provider.On("NodeReady", mock.Anything, "node-active").Return(false, nil)
	server := &ControllerServer{driver: driver, volumeProvider: provider}
	server.reconcileHotplugGuardCleanup(t.Context())
	require.Len(t, driver.kubeRuntime.client.(*fake.Clientset).Actions(), 2)
	driver.controllerLeadership.startedLeading(t.Context())
	server.reconcileHotplugGuardCleanup(t.Context())
	updated, err = driver.kubeRuntime.GetConfigMap(t.Context(), cm.Namespace, cm.Name)
	require.NoError(t, err)
	assert.NotContains(t, updated.Data, "node-expired")
	assert.Contains(t, updated.Data, "node-active")
	assert.Contains(t, updated.Data, maintenanceModeKey)
	assert.Contains(t, updated.Data, maintenanceReadyKey)
}

func TestControllerPublishVolumeSerializesSameNodeHotplug(t *testing.T) {
	mockProvider := new(MockOpenNebulaVolumeProviderTestify)
	provider := &serializingVolumeProvider{MockOpenNebulaVolumeProviderTestify: mockProvider}
	provider.attachGate = make(chan struct{})
	provider.attachStarted = make(chan struct{}, 2)
	provider.attachFinished = make(chan struct{}, 2)

	cs := NewControllerServer(newTestDriver(), provider, &MockSharedFilesystemProviderTestify{})

	mockProvider.On("VolumeExists", mock.Anything, "vol-1").Return(1, 1, nil)
	mockProvider.On("VolumeExists", mock.Anything, "vol-2").Return(2, 1, nil)
	mockProvider.On("NodeExists", mock.Anything, "node-1").Return(41, nil)
	mockProvider.On("GetVolumeInNode", mock.Anything, 1, 41).Return("", fmt.Errorf("not attached: %w", opennebula.ErrAttachmentNotFound)).Twice()
	mockProvider.On("GetVolumeInNode", mock.Anything, 2, 41).Return("", fmt.Errorf("not attached: %w", opennebula.ErrAttachmentNotFound)).Twice()
	mockProvider.On("ResolveVolumeSizeBytes", mock.Anything, "vol-1").Return(int64(300*1024*1024*1024), nil).Maybe()
	mockProvider.On("ResolveVolumeSizeBytes", mock.Anything, "vol-2").Return(int64(300*1024*1024*1024), nil).Maybe()
	mockProvider.On("ComputeHotplugTimeout", int64(300*1024*1024*1024)).Return(5 * time.Minute).Maybe()
	mockProvider.On("AttachVolume", mock.Anything, "vol-1", "node-1", false, mock.Anything).Return(nil).Once()
	mockProvider.On("AttachVolume", mock.Anything, "vol-2", "node-1", false, mock.Anything).Return(nil).Once()
	mockProvider.On("GetVolumeInNode", mock.Anything, 1, 41).Return("sdb", nil).Times(4)
	mockProvider.On("GetVolumeInNode", mock.Anything, 2, 41).Return("sdc", nil).Times(4)

	errs := make(chan error, 2)
	go func() {
		_, err := cs.ControllerPublishVolume(context.Background(), newPublishReq("vol-1", "node-1"))
		errs <- err
	}()
	<-provider.attachStarted

	go func() {
		_, err := cs.ControllerPublishVolume(context.Background(), newPublishReq("vol-2", "node-1"))
		errs <- err
	}()

	select {
	case <-provider.attachStarted:
		t.Fatal("expected second same-node publish to remain queued until the first attach completed")
	case err := <-errs:
		t.Fatalf("expected second same-node publish to remain queued, got early completion: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	close(provider.attachGate)
	<-provider.attachFinished
	assert.NoError(t, <-errs)
	<-provider.attachStarted
	<-provider.attachFinished

	assert.NoError(t, <-errs)
	assert.Equal(t, int32(1), atomic.LoadInt32(&provider.maxConcurrentAttach))
	mockProvider.AssertExpectations(t)
}

func TestControllerExpandVolumeSerializesWithPublishOnSameVolume(t *testing.T) {
	mockProvider := new(MockOpenNebulaVolumeProviderTestify)
	provider := &serializingVolumeProvider{MockOpenNebulaVolumeProviderTestify: mockProvider}
	provider.attachGate = make(chan struct{})
	provider.attachStarted = make(chan struct{}, 1)
	provider.attachFinished = make(chan struct{}, 1)
	provider.expandGate = make(chan struct{})
	provider.expandStarted = make(chan struct{}, 1)
	provider.expandFinished = make(chan struct{}, 1)

	cs := NewControllerServer(newTestDriver(), provider, &MockSharedFilesystemProviderTestify{})

	mockProvider.On("ExpandVolume", mock.Anything, "vol-1", int64(2*1024*1024*1024), true).Return(int64(2*1024*1024*1024), nil).Once()
	mockProvider.On("VolumeExists", mock.Anything, "vol-1").Return(1, 1, nil)
	mockProvider.On("NodeExists", mock.Anything, "node-1").Return(41, nil)
	mockProvider.On("GetVolumeInNode", mock.Anything, 1, 41).Return("", fmt.Errorf("not attached: %w", opennebula.ErrAttachmentNotFound)).Twice()
	mockProvider.On("ResolveVolumeSizeBytes", mock.Anything, "vol-1").Return(int64(2*1024*1024*1024), nil).Maybe()
	mockProvider.On("ComputeHotplugTimeout", int64(2*1024*1024*1024)).Return(3 * time.Minute).Maybe()
	mockProvider.On("AttachVolume", mock.Anything, "vol-1", "node-1", false, mock.Anything).Return(nil).Once()
	mockProvider.On("GetVolumeInNode", mock.Anything, 1, 41).Return("sdb", nil).Times(4)

	errs := make(chan error, 2)
	go func() {
		_, err := cs.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
			VolumeId: "vol-1",
			CapacityRange: &csi.CapacityRange{
				RequiredBytes: int64(2 * 1024 * 1024 * 1024),
			},
		})
		errs <- err
	}()
	<-provider.expandStarted

	go func() {
		_, err := cs.ControllerPublishVolume(context.Background(), newPublishReq("vol-1", "node-1"))
		errs <- err
	}()

	select {
	case <-provider.attachStarted:
		t.Fatal("expected expand to hold the volume lock until completion")
	case <-time.After(20 * time.Millisecond):
	}

	close(provider.expandGate)
	<-provider.expandFinished
	close(provider.attachGate)
	<-provider.attachFinished

	assert.NoError(t, <-errs)
	assert.NoError(t, <-errs)
	mockProvider.AssertExpectations(t)
}

type MockOpenNebulaVolumeProviderTestify struct {
	mock.Mock
}

type serializingVolumeProvider struct {
	*MockOpenNebulaVolumeProviderTestify
	attachGate          chan struct{}
	attachStarted       chan struct{}
	attachFinished      chan struct{}
	expandGate          chan struct{}
	expandStarted       chan struct{}
	expandFinished      chan struct{}
	concurrentAttach    int32
	maxConcurrentAttach int32
}

type MockSharedFilesystemProviderTestify struct {
	mock.Mock
}

func (m *MockOpenNebulaVolumeProviderTestify) hasExpectation(method string) bool {
	for _, call := range m.ExpectedCalls {
		if call.Method == method {
			return true
		}
	}
	return false
}

func (m *MockOpenNebulaVolumeProviderTestify) CreateVolume(ctx context.Context, name string, size int64, owner string, immutable bool, fsType string, params map[string]string, selection opennebula.DatastoreSelectionConfig) (*opennebula.VolumeCreateResult, error) {
	args := m.Called(ctx, name, size, owner, immutable, fsType, params, selection)
	if result := args.Get(0); result != nil {
		return result.(*opennebula.VolumeCreateResult), args.Error(1)
	}
	return nil, args.Error(1)
}

func (m *MockOpenNebulaVolumeProviderTestify) ResolveProvisioningDatastores(ctx context.Context, selection opennebula.DatastoreSelectionConfig) ([]opennebula.Datastore, error) {
	if !m.hasExpectation("ResolveProvisioningDatastores") {
		return []opennebula.Datastore{{
			ID:       100,
			Name:     "ds-100",
			Backend:  "local",
			Type:     "local",
			Category: "IMAGE",
		}}, nil
	}
	args := m.Called(ctx, selection)
	return args.Get(0).([]opennebula.Datastore), args.Error(1)
}

func (m *MockOpenNebulaVolumeProviderTestify) InspectDiskForResponse(ctx context.Context, volume string, imageID int, expected *opennebula.Datastore, cloneSourceID *int, selection opennebula.DatastoreSelectionConfig) (opennebula.Datastore, int64, error) {
	var datastore opennebula.Datastore
	if expected != nil {
		current, err := opennebula.ReadProvisionedDiskDatastore(ctx, *expected, selection, m.ResolveProvisioningDatastores)
		if err != nil {
			return datastore, 0, err
		}
		datastore = current
	}
	if claimUID := selection.ValidationClaimUID; claimUID != "" {
		if err := m.VerifyValidationDisk(ctx, imageID, expected.ID, claimUID); err != nil {
			return opennebula.Datastore{}, 0, err
		}
	}
	if expected != nil && !m.hasExpectation("InspectDiskForResponse") {
		return datastore, selection.RequiredBytes, nil
	}
	args := m.Called(ctx, volume, imageID, expected, cloneSourceID, selection)
	return args.Get(0).(opennebula.Datastore), args.Get(1).(int64), args.Error(2)
}

func (m *MockOpenNebulaVolumeProviderTestify) VerifyValidationDisk(ctx context.Context, imageID, datastoreID int, claimUID string) error {
	return m.Called(ctx, imageID, datastoreID, claimUID).Error(0)
}

func (m *MockOpenNebulaVolumeProviderTestify) CloneVolume(ctx context.Context, name string, sourceVolume string, selection opennebula.DatastoreSelectionConfig) (*opennebula.VolumeCreateResult, error) {
	args := m.Called(ctx, name, sourceVolume, selection)
	if result := args.Get(0); result != nil {
		return result.(*opennebula.VolumeCreateResult), args.Error(1)
	}
	return nil, args.Error(1)
}

func (m *MockOpenNebulaVolumeProviderTestify) DeleteVolume(ctx context.Context, volume string) error {
	args := m.Called(ctx, volume)
	return args.Error(0)
}

func (m *MockOpenNebulaVolumeProviderTestify) ExpandVolume(ctx context.Context, volume string, size int64, allowDetached bool) (int64, error) {
	args := m.Called(ctx, volume, size, allowDetached)
	return args.Get(0).(int64), args.Error(1)
}

func (m *MockOpenNebulaVolumeProviderTestify) AttachVolume(ctx context.Context, volume string, node string, immutable bool, params map[string]string) error {
	args := m.Called(ctx, volume, node, immutable, params)
	return args.Error(0)
}

func (p *serializingVolumeProvider) AttachVolume(ctx context.Context, volume string, node string, immutable bool, params map[string]string) error {
	current := atomic.AddInt32(&p.concurrentAttach, 1)
	for {
		max := atomic.LoadInt32(&p.maxConcurrentAttach)
		if current <= max || atomic.CompareAndSwapInt32(&p.maxConcurrentAttach, max, current) {
			break
		}
	}
	if p.attachStarted != nil {
		p.attachStarted <- struct{}{}
	}
	if p.attachGate != nil {
		<-p.attachGate
	}
	if p.attachFinished != nil {
		p.attachFinished <- struct{}{}
	}
	atomic.AddInt32(&p.concurrentAttach, -1)
	return p.MockOpenNebulaVolumeProviderTestify.AttachVolume(ctx, volume, node, immutable, params)
}

func (m *MockOpenNebulaVolumeProviderTestify) VerifyAttachmentBackend(ctx context.Context, _, _ string, _, _ int, _ string) error {
	return ctx.Err()
}

func (m *MockOpenNebulaVolumeProviderTestify) DetachVolumeWithAuthority(ctx context.Context, volume, node string, vmID int, _ string, verifyOwner opennebula.DetachOwnerCheck, authorize opennebula.DetachAuthorization) (bool, error) {
	imageID, _, err := m.VolumeExists(ctx, volume)
	if err != nil {
		return false, err
	}
	if verifyOwner != nil {
		if _, err := verifyOwner(ctx, imageID, vmID, 0); err != nil {
			return false, err
		}
	}
	if err := authorize(ctx, imageID, vmID, 0); err != nil {
		return false, err
	}
	err = m.DetachVolume(ctx, volume, node)
	return err == nil, err
}

func (m *MockOpenNebulaVolumeProviderTestify) DetachVolume(ctx context.Context, volume string, node string) error {
	args := m.Called(ctx, volume, node)
	return args.Error(0)
}

func (m *MockOpenNebulaVolumeProviderTestify) ListVolumes(ctx context.Context, volume string, maxEntries int32, startingToken string) ([]string, error) {
	args := m.Called(ctx, volume, maxEntries, startingToken)
	return args.Get(0).([]string), args.Error(1)
}

func (m *MockOpenNebulaVolumeProviderTestify) GetCapacity(ctx context.Context, selection opennebula.DatastoreSelectionConfig) (int64, error) {
	args := m.Called(ctx, selection)
	return args.Get(0).(int64), args.Error(1)
}

func (m *MockOpenNebulaVolumeProviderTestify) VolumeExists(ctx context.Context, volume string) (int, int, error) {
	if !m.hasExpectation("VolumeExists") {
		return 1, volumeSize, nil
	}
	args := m.Called(ctx, volume)
	return args.Get(0).(int), args.Get(1).(int), args.Error(2)
}

func (m *MockOpenNebulaVolumeProviderTestify) CreateSnapshot(ctx context.Context, sourceVolume string, snapshotName string) (*opennebula.VolumeSnapshot, error) {
	args := m.Called(ctx, sourceVolume, snapshotName)
	if result := args.Get(0); result != nil {
		return result.(*opennebula.VolumeSnapshot), args.Error(1)
	}
	return nil, args.Error(1)
}

func (m *MockOpenNebulaVolumeProviderTestify) DeleteSnapshot(ctx context.Context, snapshotID string) error {
	args := m.Called(ctx, snapshotID)
	return args.Error(0)
}

func (m *MockOpenNebulaVolumeProviderTestify) ListSnapshots(ctx context.Context, snapshotID string, sourceVolumeID string, maxEntries int32, startingToken string) ([]opennebula.VolumeSnapshot, string, error) {
	args := m.Called(ctx, snapshotID, sourceVolumeID, maxEntries, startingToken)
	return args.Get(0).([]opennebula.VolumeSnapshot), args.String(1), args.Error(2)
}

func (m *MockOpenNebulaVolumeProviderTestify) NodeExists(ctx context.Context, node string) (int, error) {
	args := m.Called(ctx, node)
	return args.Get(0).(int), args.Error(1)
}

func (m *MockOpenNebulaVolumeProviderTestify) GetVolumeInNode(ctx context.Context, volumeID int, nodeID int) (string, error) {
	args := m.Called(ctx, volumeID, nodeID)
	return args.Get(0).(string), args.Error(1)
}

func (m *MockOpenNebulaVolumeProviderTestify) RestoreVolumeCapacity(ctx context.Context, volume string, vmID, imageID int) error {
	if !m.hasExpectation("RestoreVolumeCapacity") {
		return nil
	}
	return m.Called(ctx, volume, vmID, imageID).Error(0)
}

func (m *MockOpenNebulaVolumeProviderTestify) ResolveVolumeSizeBytes(ctx context.Context, volume string) (int64, error) {
	if !m.hasExpectation("ResolveVolumeSizeBytes") {
		return int64(10 * 1024 * 1024 * 1024), nil
	}
	args := m.Called(ctx, volume)
	return args.Get(0).(int64), args.Error(1)
}

func (m *MockOpenNebulaVolumeProviderTestify) ComputeHotplugTimeout(sizeBytes int64) time.Duration {
	if !m.hasExpectation("ComputeHotplugTimeout") {
		return 3 * time.Minute
	}
	args := m.Called(sizeBytes)
	return args.Get(0).(time.Duration)
}

func (m *MockOpenNebulaVolumeProviderTestify) HotplugPolicy() opennebula.HotplugTimeoutPolicy {
	if !m.hasExpectation("HotplugPolicy") {
		return opennebula.HotplugTimeoutPolicy{
			BaseTimeout:  time.Minute,
			Per100GiB:    time.Minute,
			MaxTimeout:   15 * time.Minute,
			PollInterval: time.Second,
		}
	}
	args := m.Called()
	if policy := args.Get(0); policy != nil {
		return policy.(opennebula.HotplugTimeoutPolicy)
	}
	return opennebula.HotplugTimeoutPolicy{}
}

func (m *MockOpenNebulaVolumeProviderTestify) NodeReady(ctx context.Context, node string) (bool, error) {
	if !m.hasExpectation("NodeReady") {
		return false, nil
	}
	args := m.Called(ctx, node)
	return args.Bool(0), args.Error(1)
}

func (m *MockOpenNebulaVolumeProviderTestify) VolumeReadyWithTimeout(ctx context.Context, volumeID int) (bool, error) {
	if !m.hasExpectation("VolumeReadyWithTimeout") {
		return true, nil
	}
	args := m.Called(volumeID)
	return args.Bool(0), args.Error(1)
}

func (m *MockOpenNebulaVolumeProviderTestify) ListCurrentAttachments(ctx context.Context) ([]opennebula.ObservedAttachment, opennebula.VMNameInventory, error) {
	if !m.hasExpectation("ListCurrentAttachments") {
		return nil, nil, nil
	}
	args := m.Called(ctx)
	attachments, _ := args.Get(0).([]opennebula.ObservedAttachment)
	names, _ := args.Get(1).(opennebula.VMNameInventory)
	return attachments, names, args.Error(2)
}

func (m *MockOpenNebulaVolumeProviderTestify) InspectVolumeDisk(ctx context.Context, imageID, vmID int) (opennebula.VolumeDiskRecord, error) {
	target, err := m.GetVolumeInNode(ctx, imageID, vmID)
	return opennebula.VolumeDiskRecord{NodeID: vmID, DiskID: 1, Target: target}, err
}

func (m *MockOpenNebulaVolumeProviderTestify) InspectVolumeAttachment(ctx context.Context, volume string, node string) (*opennebula.VolumeAttachmentMetadata, error) {
	if !m.hasExpectation("InspectVolumeAttachment") {
		return nil, nil
	}
	args := m.Called(ctx, volume, node)
	if metadata := args.Get(0); metadata != nil {
		return metadata.(*opennebula.VolumeAttachmentMetadata), args.Error(1)
	}
	return nil, args.Error(1)
}

func (m *MockOpenNebulaVolumeProviderTestify) InspectVolumeLookup(ctx context.Context, volume string, requestedNode string) (*opennebula.VolumeLookupResult, error) {
	if !m.hasExpectation("InspectVolumeLookup") {
		if m.hasExpectation("VolumeExists") {
			imageID, sizeBytes, err := m.VolumeExists(ctx, volume)
			if err != nil {
				return nil, err
			}
			if imageID == -1 {
				return &opennebula.VolumeLookupResult{
					Status:        opennebula.VolumeLookupNotFound,
					VolumeHandle:  volume,
					RequestedNode: requestedNode,
				}, nil
			}
			return &opennebula.VolumeLookupResult{
				Status:        opennebula.VolumeLookupPresent,
				VolumeHandle:  volume,
				ImageID:       imageID,
				SizeBytes:     int64(sizeBytes),
				RequestedNode: requestedNode,
			}, nil
		}
		return &opennebula.VolumeLookupResult{
			Status:        opennebula.VolumeLookupPresent,
			VolumeHandle:  volume,
			ImageID:       1,
			SizeBytes:     volumeSize,
			RequestedNode: requestedNode,
		}, nil
	}
	args := m.Called(ctx, volume, requestedNode)
	if result := args.Get(0); result != nil {
		return result.(*opennebula.VolumeLookupResult), args.Error(1)
	}
	return nil, args.Error(1)
}

func (m *MockOpenNebulaVolumeProviderTestify) InspectHostArtifactAttachmentTarget(ctx context.Context, volume string, node string, params map[string]string) (*opennebula.HostArtifactAttachmentTarget, error) {
	if !m.hasExpectation("InspectHostArtifactAttachmentTarget") {
		return nil, nil
	}
	args := m.Called(ctx, volume, node, params)
	if target := args.Get(0); target != nil {
		return target.(*opennebula.HostArtifactAttachmentTarget), args.Error(1)
	}
	return nil, args.Error(1)
}

func (p *serializingVolumeProvider) ExpandVolume(ctx context.Context, volume string, size int64, allowDetached bool) (int64, error) {
	if p.expandStarted != nil {
		p.expandStarted <- struct{}{}
	}
	if p.expandGate != nil {
		<-p.expandGate
	}
	if p.expandFinished != nil {
		p.expandFinished <- struct{}{}
	}
	return p.MockOpenNebulaVolumeProviderTestify.ExpandVolume(ctx, volume, size, allowDetached)
}

func (m *MockSharedFilesystemProviderTestify) CreateSharedVolume(ctx context.Context, req opennebula.SharedVolumeRequest) (*opennebula.SharedVolumeCreateResult, error) {
	args := m.Called(ctx, req)
	if result := args.Get(0); result != nil {
		return result.(*opennebula.SharedVolumeCreateResult), args.Error(1)
	}
	return nil, args.Error(1)
}

func (m *MockSharedFilesystemProviderTestify) CloneSharedVolume(ctx context.Context, req opennebula.SharedVolumeCloneRequest) (*opennebula.SharedVolumeCreateResult, error) {
	args := m.Called(ctx, req)
	if result := args.Get(0); result != nil {
		return result.(*opennebula.SharedVolumeCreateResult), args.Error(1)
	}
	return nil, args.Error(1)
}

func (m *MockSharedFilesystemProviderTestify) DeleteSharedVolume(ctx context.Context, volumeID string, secrets map[string]string) error {
	args := m.Called(ctx, volumeID, secrets)
	return args.Error(0)
}

func (m *MockSharedFilesystemProviderTestify) ExpandSharedVolume(ctx context.Context, volumeID string, sizeBytes int64, secrets map[string]string) (int64, error) {
	args := m.Called(ctx, volumeID, sizeBytes, secrets)
	return args.Get(0).(int64), args.Error(1)
}

func (m *MockSharedFilesystemProviderTestify) CreateSharedSnapshot(ctx context.Context, sourceVolumeID string, snapshotName string, secrets map[string]string) (*opennebula.VolumeSnapshot, error) {
	args := m.Called(ctx, sourceVolumeID, snapshotName, secrets)
	if result := args.Get(0); result != nil {
		return result.(*opennebula.VolumeSnapshot), args.Error(1)
	}
	return nil, args.Error(1)
}

func (m *MockSharedFilesystemProviderTestify) DeleteSharedSnapshot(ctx context.Context, snapshotID string, secrets map[string]string) error {
	args := m.Called(ctx, snapshotID, secrets)
	return args.Error(0)
}

func (m *MockSharedFilesystemProviderTestify) ListSharedSnapshots(ctx context.Context, snapshotID string, sourceVolumeID string, maxEntries int32, startingToken string, secrets map[string]string) ([]opennebula.VolumeSnapshot, string, error) {
	args := m.Called(ctx, snapshotID, sourceVolumeID, maxEntries, startingToken, secrets)
	return args.Get(0).([]opennebula.VolumeSnapshot), args.String(1), args.Error(2)
}

func (m *MockSharedFilesystemProviderTestify) PublishSharedVolume(ctx context.Context, volumeID string, readonly bool) (map[string]string, error) {
	args := m.Called(ctx, volumeID, readonly)
	if result := args.Get(0); result != nil {
		return result.(map[string]string), args.Error(1)
	}
	return nil, args.Error(1)
}

func (m *MockSharedFilesystemProviderTestify) ValidateSharedVolume(ctx context.Context, volumeID string) (*opennebula.SharedVolumeMetadata, error) {
	args := m.Called(ctx, volumeID)
	if result := args.Get(0); result != nil {
		return result.(*opennebula.SharedVolumeMetadata), args.Error(1)
	}
	return nil, args.Error(1)
}

func TestCreateVolumePersistsDefaultSDDevPrefixAndRejectsInvalidDiscard(t *testing.T) {
	blockCap := func(fsType string) *csi.VolumeCapability {
		return &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{FsType: fsType}},
			AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
		}
	}
	t.Run("block volume defaults omitted devPrefix to sd and normalizes discard", func(t *testing.T) {
		mockProvider := &MockOpenNebulaVolumeProviderTestify{}
		cs := getTestControllerServer(mockProvider)
		mockProvider.On("VolumeExists", mock.Anything, "vol-sd").Return(-1, -1, nil)
		imageID := 55
		mockProvider.On("CreateVolume", mock.Anything, "vol-sd", mock.Anything, mock.Anything, false, "ext4", mock.MatchedBy(func(params map[string]string) bool {
			return params["devPrefix"] == "sd" && params["discard"] == "unmap"
		}), mock.Anything).Return(&opennebula.VolumeCreateResult{
			ImageID:       &imageID,
			Datastore:     opennebula.Datastore{ID: 100, Name: "ds-100", Category: "IMAGE", Type: "local", Backend: "local"},
			CapacityBytes: 1 << 30,
		}, nil)

		resp, err := cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
			Name:               "vol-sd",
			CapacityRange:      &csi.CapacityRange{RequiredBytes: 1 << 30},
			VolumeCapabilities: []*csi.VolumeCapability{blockCap("ext4")},
			Parameters: map[string]string{
				"datastoreIDs": "100",
				"discard":      " UNMAP ",
			},
		})
		require.NoError(t, err)
		require.Equal(t, "sd", resp.GetVolume().GetVolumeContext()["devPrefix"])
		require.Equal(t, "unmap", resp.GetVolume().GetVolumeContext()["discard"])
		mockProvider.AssertExpectations(t)
	})

	t.Run("invalid discard returns InvalidArgument", func(t *testing.T) {
		mockProvider := &MockOpenNebulaVolumeProviderTestify{}
		cs := getTestControllerServer(mockProvider)

		_, err := cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
			Name:               "vol-bad-discard",
			CapacityRange:      &csi.CapacityRange{RequiredBytes: 1 << 30},
			VolumeCapabilities: []*csi.VolumeCapability{blockCap("ext4")},
			Parameters: map[string]string{
				"datastoreIDs": "100",
				"discard":      "always",
			},
		})
		require.Error(t, err)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	})
}

func TestCooldownCleanupPreservesConcurrentRefresh(t *testing.T) {
	for _, mode := range []string{"local", "persisted", "recreated", "update-conflict", "lost-term"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			const node = "node-1"
			cm := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: hotplugStateConfigMapName, Namespace: namespaceFromServiceAccount(), UID: "original", ResourceVersion: "1"},
				Data:       map[string]string{maintenanceModeKey: "false"},
			}
			d := newStickyTestDriver(t, cm)
			d.PluginConfig.OverrideVal(config.NodeHotplugGuardEnabledVar, true)
			d.PluginConfig.OverrideVal(config.NodeHotplugGuardRequireKubernetesReadyVar, false)
			d.PluginConfig.OverrideVal(config.NodeHotplugGuardRequireOpenNebulaReadyVar, true)
			d.controllerLeadership = &ControllerLeadership{enabled: true}
			d.controllerLeadership.startedLeading(ctx)
			provider := new(MockOpenNebulaVolumeProviderTestify)
			server := &ControllerServer{driver: d, volumeProvider: provider}
			original := d.hotplugGuard.MarkPaused(opennebula.HotplugCooldownState{Node: node, Volume: "old"})
			server.persistHotplugStateSnapshot(ctx, original)
			wantLocal := original
			wantRaw, err := json.Marshal(original)
			require.NoError(t, err)
			client := d.kubeRuntime.client.(*fake.Clientset)
			refreshed := original
			refreshed.Volume = "fresh"
			freshRaw, err := json.Marshal(refreshed)
			require.NoError(t, err)
			provider.On("NodeReady", mock.Anything, node).Run(func(mock.Arguments) {
				switch mode {
				case "local":
					wantLocal = d.hotplugGuard.MarkPaused(refreshed)
				case "persisted":
					server.persistHotplugStateSnapshot(ctx, refreshed)
					wantRaw = freshRaw
				case "recreated":
					cms := client.CoreV1().ConfigMaps(cm.Namespace)
					require.NoError(t, cms.Delete(ctx, cm.Name, metav1.DeleteOptions{}))
					replacement := cm.DeepCopy()
					replacement.UID = "replacement"
					replacement.Data[node] = string(wantRaw)
					_, err := cms.Create(ctx, replacement, metav1.CreateOptions{})
					require.NoError(t, err)
				case "update-conflict":
					client.PrependReactor("update", "configmaps", func(a ktesting.Action) (bool, runtime.Object, error) {
						next := cm.DeepCopy()
						next.ResourceVersion = "2"
						next.Data[node] = string(freshRaw)
						require.NoError(t, client.Tracker().Update(a.GetResource(), next, cm.Namespace))
						wantRaw = freshRaw
						return true, nil, apierrors.NewConflict(corev1.Resource("configmaps"), cm.Name, errors.New("refreshed"))
					})
				case "lost-term":
					d.controllerLeadership.stoppedLeading()
					d.controllerLeadership.startedLeading(ctx)
				}
			}).Return(true, nil).Once()
			server.reconcileHotplugGuardCleanup(ctx)
			provider.AssertExpectations(t)
			got, err := d.kubeRuntime.GetConfigMap(ctx, cm.Namespace, cm.Name)
			require.NoError(t, err)
			require.Equal(t, string(wantRaw), got.Data[node])
			require.Equal(t, wantLocal, d.hotplugGuard.Snapshot()[node])
			require.Equal(t, "false", got.Data[maintenanceModeKey])
		})
	}
}

func TestControllerVolumeLockCancellation(t *testing.T) {
	for _, op := range []string{"clone", "delete", "expand"} {
		t.Run(op, func(t *testing.T) {
			provider := new(MockOpenNebulaVolumeProviderTestify)
			server := getTestControllerServerWithAllowedTypes(provider, nil, "local")
			provider.On("ResolveProvisioningDatastores", mock.Anything, mock.Anything).Return([]opennebula.Datastore{{ID: 100, Name: "local", Type: "local", Backend: "local", Category: "IMAGE"}}, nil).Maybe()
			locks := server.driver.operationLocks
			const id = "source-volume"
			lock := controllerVolumeLockKey(id)
			unlock := locks.Acquire(lock)
			defer unlock()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			result := make(chan error, 1)
			go func() {
				var err error
				capacity := &csi.CapacityRange{RequiredBytes: 1 << 30}
				switch op {
				case "clone":
					_, err = server.CreateVolume(ctx, &csi.CreateVolumeRequest{
						Name: "clone-volume", CapacityRange: capacity,
						VolumeCapabilities:  []*csi.VolumeCapability{{AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{FsType: "xfs"}}, AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER}}},
						Parameters:          map[string]string{storageClassParamDatastoreIDs: "100"},
						VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: id}}},
					})
				case "delete":
					_, err = server.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: id})
				case "expand":
					_, err = server.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{VolumeId: id, CapacityRange: capacity})
				}
				result <- err
			}()
			require.Eventually(t, func() bool {
				locks.mu.Lock()
				defer locks.mu.Unlock()
				return locks.locks[lock].refs == 2
			}, time.Second, time.Millisecond)
			cancel()
			select {
			case err := <-result:
				require.Equal(t, codes.Canceled, status.Code(err))
			case <-time.After(time.Second):
				t.Fatal("RPC still waiting on held volume lock")
			}
		})
	}
}

func TestExpiredCooldownCleanupRechecksCacheAndConfigMap(t *testing.T) {
	for _, refresh := range []string{"local", "persisted"} {
		t.Run(refresh, func(t *testing.T) {
			const node = "node-expired"
			expired, err := json.Marshal(opennebula.HotplugCooldownState{Node: node, ExpiresAt: time.Now().UTC().Add(-time.Hour)})
			require.NoError(t, err)
			cm := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: hotplugStateConfigMapName, Namespace: namespaceFromServiceAccount(), UID: "original", ResourceVersion: "1"},
				Data:       map[string]string{node: string(expired)},
			}
			d := newStickyTestDriver(t, cm)
			d.PluginConfig.OverrideVal(config.NodeHotplugGuardEnabledVar, true)
			server := &ControllerServer{driver: d}
			client := d.kubeRuntime.client.(*fake.Clientset)
			reads := 0
			want := string(expired)
			client.PrependReactor("get", "configmaps", func(a ktesting.Action) (bool, runtime.Object, error) {
				reads++
				if reads == 2 {
					fresh := opennebula.HotplugCooldownState{Node: node, PauseUntilReady: true}
					if refresh == "local" {
						d.hotplugGuard.MarkPaused(fresh)
					} else {
						raw, err := json.Marshal(fresh)
						require.NoError(t, err)
						want = string(raw)
						next := cm.DeepCopy()
						next.Data[node] = want
						next.ResourceVersion = "2"
						require.NoError(t, client.Tracker().Update(a.GetResource(), next, cm.Namespace))
					}
				}
				return false, nil, nil
			})
			server.reconcileHotplugGuardCleanup(t.Context())
			require.Equal(t, 2, reads)
			current, err := d.kubeRuntime.GetConfigMap(t.Context(), cm.Namespace, cm.Name)
			require.NoError(t, err)
			require.Equal(t, want, current.Data[node])
			if refresh == "local" {
				require.True(t, d.hotplugGuard.Snapshot()[node].PauseUntilReady)
			}
		})
	}
}
