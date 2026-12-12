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

package opennebula

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gocaerrors "github.com/OpenNebula/one/src/oca/go/src/goca/errors"
	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/shared"
	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/vm"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	maxRetries     = 5
	retryDelay     = 2 * time.Second
	volumeName     = "volume-test"
	volumeSize     = 10 * 1024 * 1024
	testDriverName = "csi-test.opennebula.io"
)

func TestPersistentDiskLifecycle(t *testing.T) {
	if os.Getenv("RUN_OPENNEBULA_INTEGRATION_TESTS") != "1" {
		t.Skip("set RUN_OPENNEBULA_INTEGRATION_TESTS=1 to run OpenNebula integration tests")
	}

	cfg := OpenNebulaConfig{
		Endpoint:    os.Getenv(config.OpenNebulaRPCEndpointVar),
		Credentials: os.Getenv(config.OpenNebulaCredentialsVar),
	}

	if cfg.Endpoint == "" || cfg.Credentials == "" {
		t.Skipf("%s or %s not set, skipping integration test",
			config.OpenNebulaRPCEndpointVar,
			config.OpenNebulaCredentialsVar)
	}

	client := NewClient(cfg)
	if client == nil {
		t.Fatal("failed to create OpenNebula client")
	}

	volumeProvider, err := NewPersistentDiskVolumeProvider(client, HotplugTimeoutPolicy{
		BaseTimeout:  60 * time.Second,
		Per100GiB:    60 * time.Second,
		MaxTimeout:   5 * time.Minute,
		PollInterval: time.Second,
	}, CephBridgeIdentities{})
	if err != nil {
		t.Fatalf("failed to create PersistentDiskVolumeProvider: %v", err)
	}
	if volumeProvider == nil {
		t.Fatal("PersistentDiskVolumeProvider is nil")
	}

	ctx := context.Background()
	selection := DatastoreSelectionConfig{
		Identifiers:  getIntegrationTestDatastores(),
		Policy:       DatastoreSelectionPolicyLeastUsed,
		AllowedTypes: []string{"local"},
	}

	params := map[string]string{
		"devPrefix": "vd",
	}

	volumeTestName := fmt.Sprintf("%s-%s", volumeName, uuid.New().String())
	created, err := volumeProvider.CreateVolume(ctx, volumeTestName, volumeSize, testDriverName, false, "ext4", params, selection)
	if err != nil {
		t.Fatalf("failed to create volume: %v", err)
	}
	t.Logf("volume created successfully: %s", volumeTestName)

	if created.ImageID != nil {
		readyCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		ready, err := volumeProvider.VolumeReadyWithTimeout(readyCtx, *created.ImageID)
		if err != nil || !ready {
			t.Fatalf("volume %s not ready: ready=%t err=%v", volumeTestName, ready, err)
		}
	}

	volumes, err := volumeProvider.ListVolumes(ctx, testDriverName, 10, "")
	if err != nil {
		t.Fatalf("failed to list volumes: %v", err)
	}
	if len(volumes) == 0 {
		t.Fatal("no volumes found after creation")
	}
	t.Logf("found %d volumes after creation", len(volumes))
	t.Logf("volumes: %v", volumes)

	dataStoreSize, err := volumeProvider.GetCapacity(ctx, selection)
	if err != nil {
		t.Fatalf("failed to list volumes: %v", err)
	}
	t.Logf("datastore size: %d", dataStoreSize)

	err = volumeProvider.DeleteVolume(ctx, volumeTestName)
	if err != nil {
		t.Fatalf("failed to delete volume %s: %v", volumeTestName, err)
	}
	t.Logf("volume %s deleted successfully", volumeTestName)
}

func TestPersistentDiskDetachedExpansion(t *testing.T) {
	if os.Getenv("RUN_OPENNEBULA_INTEGRATION_TESTS") != "1" {
		t.Skip("set RUN_OPENNEBULA_INTEGRATION_TESTS=1 to run OpenNebula integration tests")
	}

	cfg := OpenNebulaConfig{
		Endpoint:    os.Getenv(config.OpenNebulaRPCEndpointVar),
		Credentials: os.Getenv(config.OpenNebulaCredentialsVar),
	}
	if cfg.Endpoint == "" || cfg.Credentials == "" {
		t.Skipf("%s or %s not set, skipping integration test",
			config.OpenNebulaRPCEndpointVar,
			config.OpenNebulaCredentialsVar)
	}

	client := NewClient(cfg)
	volumeProvider, err := NewPersistentDiskVolumeProvider(client, HotplugTimeoutPolicy{
		BaseTimeout:  60 * time.Second,
		Per100GiB:    60 * time.Second,
		MaxTimeout:   5 * time.Minute,
		PollInterval: time.Second,
	}, CephBridgeIdentities{})
	require.NoError(t, err)

	ctx := context.Background()
	selection := DatastoreSelectionConfig{
		Identifiers:  getIntegrationTestDatastores(),
		Policy:       DatastoreSelectionPolicyLeastUsed,
		AllowedTypes: []string{"local"},
	}

	params := map[string]string{
		"devPrefix": "vd",
	}

	volumeTestName := fmt.Sprintf("%s-expand-%s", volumeName, uuid.New().String())
	initialSize := int64(128 * 1024 * 1024)
	expandedSize := int64(256 * 1024 * 1024)

	_, err = volumeProvider.CreateVolume(ctx, volumeTestName, initialSize, testDriverName, false, "ext4", params, selection)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = volumeProvider.DeleteVolume(ctx, volumeTestName)
	})

	// The legacy allowDetached flag cannot re-enable unqualified backend growth.
	newSize, err := volumeProvider.ExpandVolume(ctx, volumeTestName, expandedSize, true)
	require.Error(t, err)
	require.True(t, IsDatastoreConfigError(err))
	require.ErrorContains(t, err, "detached disk growth is unsupported")
	require.Zero(t, newSize)
	_, resolvedSize, err := volumeProvider.VolumeExists(ctx, volumeTestName)
	require.NoError(t, err)
	assert.Equal(t, initialSize, int64(resolvedSize))
}

func getIntegrationTestDatastores() []string {
	values := config.LoadConfiguration()
	if datastores, ok := values.GetStringSlice(config.DefaultDatastoresVar); ok && len(datastores) > 0 {
		return datastores
	}

	return []string{"default"}
}

func TestLatestHistoryDatastoreID(t *testing.T) {
	vmInfo := &vm.VM{
		ID: 42,
		HistoryRecords: []vm.HistoryRecord{
			{SEQ: 0, DSID: 100},
			{SEQ: 1, DSID: 200},
			{SEQ: 2, DSID: 150},
		},
	}

	dsID, err := latestHistoryDatastoreID(vmInfo)
	require.NoError(t, err)
	assert.Equal(t, 150, dsID)
}

func TestLatestHistoryDatastoreIDAcceptsZeroSystemDatastore(t *testing.T) {
	vmInfo := &vm.VM{
		ID: 42,
		HistoryRecords: []vm.HistoryRecord{
			{SEQ: 0, DSID: -1},
			{SEQ: 1, DSID: 0},
		},
	}

	dsID, err := latestHistoryDatastoreID(vmInfo)
	require.NoError(t, err)
	assert.Equal(t, 0, dsID)
}

func TestLatestHistoryDatastoreIDRequiresSystemDatastoreHistory(t *testing.T) {
	_, err := latestHistoryDatastoreID(&vm.VM{ID: 42})
	require.Error(t, err)
	assert.True(t, IsDatastoreConfigError(err))
	assert.Contains(t, err.Error(), "system datastore history")
}

func TestIsHotplugStateError(t *testing.T) {
	require.True(t, isHotplugStateError(fmt.Errorf("OpenNebula error: wrong state HOTPLUG")))
	require.True(t, isHotplugStateError(fmt.Errorf("wrong state hotplug")))
	require.False(t, isHotplugStateError(fmt.Errorf("wrong state running")))
	require.False(t, isHotplugStateError(nil))
}

func TestHostArtifactConflictFromMessageParsesLocalLVName(t *testing.T) {
	conflict, ok := HostArtifactConflictFromMessage(
		`ATTACHDISK: Logical volume "lv-one-161-2" already exists`,
		HostArtifactAttachmentTarget{NodeName: "hplbravow02", ImageID: 233},
		fmt.Errorf("attach failed"),
	)

	require.True(t, ok)
	require.NotNil(t, conflict)
	assert.Equal(t, HostArtifactConflictClassification, conflict.Classification)
	assert.Equal(t, 161, conflict.Target.VMID)
	assert.Equal(t, 2, conflict.Target.DiskID)
	assert.Equal(t, "lv-one-161-2", conflict.Target.LVName)
	assert.Contains(t, conflict.Error(), "lv=lv-one-161-2")
}

func TestHostArtifactConflictFromMessageDoesNotInventPredictedLVName(t *testing.T) {
	conflict, ok := HostArtifactConflictFromMessage(
		`ATTACHDISK: transfer manager failed; see more details in VM log`,
		HostArtifactAttachmentTarget{
			NodeName: "hplbravow01",
			VMID:     160,
			DiskID:   2,
			Target:   "sdb",
			LVName:   "lv-one-160-2",
		},
		fmt.Errorf("attach failed"),
	)

	require.True(t, ok)
	require.NotNil(t, conflict)
	assert.Equal(t, 160, conflict.Target.VMID)
	assert.Zero(t, conflict.Target.DiskID)
	assert.Empty(t, conflict.Target.Target)
	assert.Empty(t, conflict.Target.LVName)
	assert.Equal(t, "vm-160", conflict.Target.Key())
	assert.NotContains(t, conflict.Error(), "lv-one-160-2")
}

func TestNextAvailableDiskIDIncludesContextDisk(t *testing.T) {
	tpl := vm.NewTemplate()
	root := shared.NewDisk()
	root.Add(shared.DiskID, 0)
	root.Add(shared.TargetDisk, "sda")
	rootVector := root.Vector
	tpl.Elements = append(tpl.Elements, &rootVector)
	require.NoError(t, tpl.AddPairToVec("CONTEXT", "DISK_ID", 1))
	require.NoError(t, tpl.AddPairToVec("CONTEXT", "TARGET", "sdb"))

	vmInfo := &vm.VM{ID: 161, Template: *tpl}

	assert.Equal(t, 2, nextAvailableDiskID(vmInfo))
	assert.Equal(t, "sdc", nextAvailableDiskTarget(vmInfo, map[string]string{"devPrefix": "sd"}))
}

func TestNextAvailableDiskTargetSkipsContextTargetWithWhitespaceAndCase(t *testing.T) {
	tpl := vm.NewTemplate()
	root := shared.NewDisk()
	root.Add(shared.DiskID, 0)
	root.Add(shared.TargetDisk, "sda")
	rootVector := root.Vector
	tpl.Elements = append(tpl.Elements, &rootVector)
	require.NoError(t, tpl.AddPairToVec("CONTEXT", "DISK_ID", 1))
	require.NoError(t, tpl.AddPairToVec("CONTEXT", "TARGET", " sdb "))

	vmInfo := &vm.VM{ID: 552, Template: *tpl}
	assert.Equal(t, "sdc", nextAvailableDiskTarget(vmInfo, map[string]string{"devPrefix": "sd"}))
	assert.Equal(t, "vda", nextAvailableDiskTarget(vmInfo, map[string]string{"devPrefix": "vd"}))
}

func TestComputeHotplugTimeoutScalesWithVolumeSize(t *testing.T) {
	provider := &PersistentDiskVolumeProvider{
		hotplugPolicy: HotplugTimeoutPolicy{
			BaseTimeout: 120 * time.Second,
			Per100GiB:   60 * time.Second,
			MaxTimeout:  15 * time.Minute,
		},
	}

	assert.Equal(t, 3*time.Minute, provider.ComputeHotplugTimeout(1*1024*1024*1024))
	assert.Equal(t, 5*time.Minute, provider.ComputeHotplugTimeout(300*1024*1024*1024))
	assert.Equal(t, 6*time.Minute, provider.ComputeHotplugTimeout(301*1024*1024*1024))
}

func TestComputeHotplugTimeoutClampsToMax(t *testing.T) {
	provider := &PersistentDiskVolumeProvider{
		hotplugPolicy: HotplugTimeoutPolicy{
			BaseTimeout: 120 * time.Second,
			Per100GiB:   60 * time.Second,
			MaxTimeout:  5 * time.Minute,
		},
	}

	assert.Equal(t, 5*time.Minute, provider.ComputeHotplugTimeout(900*1024*1024*1024))
}

func TestWaitForAttachStateReturnsHotplugTimeoutError(t *testing.T) {
	provider := &PersistentDiskVolumeProvider{}

	err := provider.waitForAttachState(context.Background(), 5*time.Millisecond, time.Millisecond, func(context.Context) (bool, bool, error) {
		return false, false, nil
	}, nil, "vol-a", "node-a")

	var timeoutErr *HotplugTimeoutError
	require.ErrorAs(t, err, &timeoutErr)
	assert.Equal(t, "attach", timeoutErr.Operation)
	assert.False(t, timeoutErr.LastObservedAttached)
	assert.False(t, timeoutErr.LastObservedReady)
	assert.Equal(t, 5*time.Millisecond, timeoutErr.Timeout)
}

func TestWaitForDetachStateReturnsHotplugTimeoutError(t *testing.T) {
	provider := &PersistentDiskVolumeProvider{}

	err := provider.waitForDetachState(context.Background(), 5*time.Millisecond, time.Millisecond, func(context.Context) (bool, bool, error) {
		return true, false, nil
	}, nil, "vol-a", "node-a")

	var timeoutErr *HotplugTimeoutError
	require.ErrorAs(t, err, &timeoutErr)
	assert.Equal(t, "detach", timeoutErr.Operation)
	assert.True(t, timeoutErr.LastObservedAttached)
	assert.False(t, timeoutErr.LastObservedReady)
	assert.Equal(t, 5*time.Millisecond, timeoutErr.Timeout)
}

func TestWaitForDetachStateSucceedsWhenVolumeAbsentAndNodeNotReady(t *testing.T) {
	provider := &PersistentDiskVolumeProvider{}

	err := provider.waitForDetachState(context.Background(), 50*time.Millisecond, time.Millisecond, func(context.Context) (bool, bool, error) {
		return false, false, nil
	}, nil, "vol-a", "node-a")

	require.NoError(t, err)
}

func TestWaitForAttachStateRetriesAfterNodeBecomesReady(t *testing.T) {
	provider := &PersistentDiskVolumeProvider{}
	retryCount := 0
	attached := false

	err := provider.waitForAttachState(context.Background(), 50*time.Millisecond, time.Millisecond, func(context.Context) (bool, bool, error) {
		if retryCount == 0 {
			return false, true, nil
		}
		if attached {
			return true, true, nil
		}
		return false, false, nil
	}, func(context.Context) error {
		retryCount++
		attached = true
		return nil
	}, "vol-a", "node-a")

	require.NoError(t, err)
	assert.Equal(t, 1, retryCount)
}

func TestWaitForAttachStateRetriesHotplugUntilSuccess(t *testing.T) {
	provider := &PersistentDiskVolumeProvider{}
	retryCount := 0

	err := provider.waitForAttachState(context.Background(), 50*time.Millisecond, time.Millisecond, func(context.Context) (bool, bool, error) {
		if retryCount >= 2 {
			return true, true, nil
		}
		return false, true, nil
	}, func(context.Context) error {
		retryCount++
		if retryCount == 1 {
			return fmt.Errorf("wrong state HOTPLUG")
		}
		return nil
	}, "vol-a", "node-a")

	require.NoError(t, err)
	assert.Equal(t, 2, retryCount)
}

func TestWaitForAttachStateFailsOnNonHotplugRetryError(t *testing.T) {
	provider := &PersistentDiskVolumeProvider{}

	err := provider.waitForAttachState(context.Background(), 50*time.Millisecond, time.Millisecond, func(context.Context) (bool, bool, error) {
		return false, true, nil
	}, func(context.Context) error {
		return fmt.Errorf("permission denied")
	}, "vol-a", "node-a")

	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to retry attach")
}

func TestWaitForDetachStateRetriesAfterNodeBecomesReady(t *testing.T) {
	provider := &PersistentDiskVolumeProvider{}
	retryCount := 0
	attached := true

	err := provider.waitForDetachState(context.Background(), 50*time.Millisecond, time.Millisecond, func(context.Context) (bool, bool, error) {
		if retryCount == 0 {
			return true, true, nil
		}
		if !attached {
			return false, true, nil
		}
		return true, false, nil
	}, func(context.Context) error {
		retryCount++
		attached = false
		return nil
	}, "vol-a", "node-a")

	require.NoError(t, err)
	assert.Equal(t, 1, retryCount)
}

func TestWaitForDetachStateRetriesHotplugUntilSuccess(t *testing.T) {
	provider := &PersistentDiskVolumeProvider{}
	retryCount := 0

	err := provider.waitForDetachState(context.Background(), 50*time.Millisecond, time.Millisecond, func(context.Context) (bool, bool, error) {
		if retryCount >= 2 {
			return false, true, nil
		}
		return true, true, nil
	}, func(context.Context) error {
		retryCount++
		if retryCount == 1 {
			return &gocaerrors.ResponseError{Code: gocaerrors.OneActionError, Msg: "wrong state HOTPLUG"}
		}
		return nil
	}, "vol-a", "node-a")

	require.NoError(t, err)
	assert.Equal(t, 2, retryCount)
}

func TestWaitForDetachStateFailsOnNonHotplugRetryError(t *testing.T) {
	provider := &PersistentDiskVolumeProvider{}

	err := provider.waitForDetachState(context.Background(), 50*time.Millisecond, time.Millisecond, func(context.Context) (bool, bool, error) {
		return true, true, nil
	}, func(context.Context) error {
		return fmt.Errorf("permission denied")
	}, "vol-a", "node-a")

	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to retry detach")
}

func TestImageStatusFailFastOnErrorAndDisabled(t *testing.T) {
	for _, tc := range []struct {
		name     string
		state    int
		tmpl     string
		expected string
	}{
		{"error with message", 5, "<ERROR>rbd import failed</ERROR>", "rbd import failed"},
		{"error without message", 5, "", "ERROR"},
		{"disabled with message", 3, "<ERROR>image disabled by admin</ERROR>", "image disabled by admin"},
	} {
		t.Run("ready/"+tc.name, func(t *testing.T) {
			var infoCalls atomic.Int32
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				infoCalls.Add(1)
				return true, fmt.Sprintf(`<IMAGE><ID>7</ID><NAME>vol-err</NAME><STATE>%d</STATE><SIZE>128</SIZE><TEMPLATE>%s</TEMPLATE></IMAGE>`, tc.state, tc.tmpl), 0
			})
			ready, err := p.volumeReadyContext(context.Background(), 7)
			require.False(t, ready)
			require.ErrorContains(t, err, tc.expected)
			require.EqualValues(t, 1, infoCalls.Load())
		})
	}

	t.Run("deleted fail fast with ERROR", func(t *testing.T) {
		p := lifecycleFixture(t, func(method string) (bool, string, int) {
			return true, `<IMAGE><ID>7</ID><NAME>vol-err</NAME><STATE>5</STATE><SIZE>128</SIZE><TEMPLATE><ERROR>delete hook failed</ERROR></TEMPLATE></IMAGE>`, 0
		})
		done, err := p.volumeDeletedContext(context.Background(), 7)
		require.False(t, done)
		require.ErrorContains(t, err, "delete hook failed")
	})

	t.Run("delete snapshot fail fast with ERROR", func(t *testing.T) {
		deleted := false
		p := lifecycleFixture(t, func(method string) (bool, string, int) {
			switch method {
			case "one.imagepool.info":
				return true, `<IMAGE_POOL><IMAGE><ID>7</ID><NAME>source</NAME></IMAGE></IMAGE_POOL>`, 0
			case "one.vmpool.info", "one.vmpool.infoextended":
				return true, `<VM_POOL/>`, 0
			case "one.image.snapshotdelete":
				deleted = true
				return true, "7", 0
			case "one.image.info":
				if deleted {
					return true, `<IMAGE><ID>7</ID><NAME>source</NAME><STATE>5</STATE><SIZE>128</SIZE><RUNNING_VMS>0</RUNNING_VMS><VMS/><CLONING_OPS>0</CLONING_OPS><SNAPSHOTS><SNAPSHOT><ID>3</ID></SNAPSHOT></SNAPSHOTS><TEMPLATE><OWNER>csi.opennebula.io</OWNER><ERROR>snapshot rm error</ERROR></TEMPLATE></IMAGE>`, 0
				}
				return true, `<IMAGE><ID>7</ID><NAME>source</NAME><STATE>1</STATE><SIZE>128</SIZE><RUNNING_VMS>0</RUNNING_VMS><VMS/><CLONING_OPS>0</CLONING_OPS><SNAPSHOTS><SNAPSHOT><ID>3</ID></SNAPSHOT></SNAPSHOTS><TEMPLATE><OWNER>csi.opennebula.io</OWNER></TEMPLATE></IMAGE>`, 0
			default:
				return false, "unexpected", 0x800
			}
		})
		err := p.DeleteSnapshot(context.Background(), EncodeVolumeSnapshotID(7, 3))
		require.ErrorContains(t, err, "snapshot rm error")
	})
}

func TestCreateVolumeMiBRoundingAndOverflow(t *testing.T) {
	for _, tc := range []struct {
		name     string
		reqBytes int64
		wantMiB  int64
	}{
		{"1 byte rounds to 1 MiB", 1, 1},
		{"1100 KiB rounds to 2 MiB", 1100 * 1024, 2},
		{"1 MiB + 1 byte rounds to 2 MiB", sizeConversion + 1, 2},
		{"exact 128 MiB stays 128 MiB", 128 * sizeConversion, 128},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var allocatedSize string
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				switch method {
				case "one.datastorepool.info":
					return true, `<DATASTORE_POOL><DATASTORE><ID>100</ID><NAME>default</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE><FREE_MB>10000</FREE_MB><TOTAL_MB>20000</TOTAL_MB></DATASTORE></DATASTORE_POOL>`, 0
				case "one.image.allocate":
					return true, "42", 0
				case "one.image.info":
					return true, fmt.Sprintf(`<IMAGE><ID>42</ID><NAME>vol-round</NAME><STATE>1</STATE><SIZE>%d</SIZE><DATASTORE_ID>100</DATASTORE_ID></IMAGE>`, tc.wantMiB), 0
				default:
					return false, "unexpected " + method, 0x800
				}
			}, func(method string, body []byte) {
				if method == "one.image.allocate" {
					allocatedSize = fixtureArgs(t, body)[1].String
				}
			})
			res, err := p.CreateVolume(context.Background(), "vol-round", tc.reqBytes, "csi.opennebula.io", false, "ext4", nil, DatastoreSelectionConfig{
				Identifiers:  []string{"100"},
				AllowedTypes: []string{"local"},
			})
			require.NoError(t, err)
			assert.Equal(t, tc.wantMiB*sizeConversion, res.CapacityBytes)
			assert.Contains(t, allocatedSize, fmt.Sprintf(`SIZE="%d"`, tc.wantMiB))
		})
	}

	p := &PersistentDiskVolumeProvider{}
	_, err := p.CreateVolume(context.Background(), "vol-overflow", math.MaxInt64, "csi.opennebula.io", false, "ext4", nil, DatastoreSelectionConfig{
		Identifiers:  []string{"100"},
		AllowedTypes: []string{"local"},
	})
	require.Error(t, err)
	assert.Equal(t, codes.OutOfRange, status.Code(err))
}

func TestCreateAndCloneVolumeMultiDatastoreFallback(t *testing.T) {
	cephDS := func(id int, bridge string) string {
		return fmt.Sprintf(`<DATASTORE><ID>%d</ID><NAME>ceph-%d</NAME><TYPE>IMAGE</TYPE><DS_MAD>ceph</DS_MAD><TM_MAD>ceph</TM_MAD><DISK_TYPE>RBD</DISK_TYPE><STATE>0</STATE><FREE_MB>10000</FREE_MB><TOTAL_MB>20000</TOTAL_MB><TEMPLATE><DISK_TYPE>RBD</DISK_TYPE><POOL_NAME>one</POOL_NAME><CEPH_HOST>mon1</CEPH_HOST><CEPH_USER>csi</CEPH_USER><CEPH_SECRET>sec</CEPH_SECRET><BRIDGE_LIST>%s</BRIDGE_LIST></TEMPLATE></DATASTORE>`, id, id, bridge)
	}
	localDS := func(id int) string {
		return fmt.Sprintf(`<DATASTORE><ID>%d</ID><NAME>local-%d</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE><FREE_MB>10000</FREE_MB><TOTAL_MB>20000</TOTAL_MB></DATASTORE>`, id, id)
	}

	t.Run("CreateVolume falls back when first fails ProvisioningFeasible", func(t *testing.T) {
		var allocatedDS int
		p := lifecycleFixture(t, func(method string) (bool, string, int) {
			switch method {
			case "one.datastorepool.info":
				return true, "<DATASTORE_POOL>" + cephDS(200, "down-bridge") + cephDS(201, "healthy-bridge") + "</DATASTORE_POOL>", 0
			case "one.hostpool.info":
				return true, `<HOST_POOL><HOST><ID>1</ID><NAME>healthy-bridge</NAME><STATE>2</STATE></HOST><HOST><ID>2</ID><NAME>down-bridge</NAME><STATE>4</STATE></HOST></HOST_POOL>`, 0
			case "one.image.allocate":
				return true, "55", 0
			case "one.image.info":
				return true, `<IMAGE><ID>55</ID><NAME>vol-fb</NAME><STATE>1</STATE><SIZE>128</SIZE><DATASTORE_ID>201</DATASTORE_ID></IMAGE>`, 0
			default:
				return false, "unexpected " + method, 0x800
			}
		}, func(method string, body []byte) {
			if method == "one.image.allocate" {
				allocatedDS = fixtureArgs(t, body)[2].number()
			}
		})
		res, err := p.CreateVolume(context.Background(), "vol-fb", 128*sizeConversion, "csi.opennebula.io", false, "ext4", nil, DatastoreSelectionConfig{
			Identifiers:  []string{"200", "201"},
			AllowedTypes: []string{"ceph"},
			Policy:       DatastoreSelectionPolicyOrdered,
		})
		require.NoError(t, err)
		assert.Equal(t, 201, allocatedDS)
		assert.Equal(t, 201, res.Datastore.ID)
		assert.True(t, res.FallbackUsed)
		assert.Equal(t, []int{200, 201}, res.AttemptedDatastoreIDs)
	})

	t.Run("CreateVolume falls back on Authorize and aggregates when all fail", func(t *testing.T) {
		p := lifecycleFixture(t, func(method string) (bool, string, int) {
			switch method {
			case "one.datastorepool.info":
				return true, "<DATASTORE_POOL>" + localDS(100) + localDS(101) + "</DATASTORE_POOL>", 0
			case "one.image.allocate":
				return true, "55", 0
			case "one.image.info":
				return true, `<IMAGE><ID>55</ID><NAME>vol-fb</NAME><STATE>1</STATE><SIZE>128</SIZE><DATASTORE_ID>101</DATASTORE_ID></IMAGE>`, 0
			default:
				return false, "unexpected " + method, 0x800
			}
		})
		res, err := p.CreateVolume(context.Background(), "vol-fb", 128*sizeConversion, "csi.opennebula.io", false, "ext4", nil, DatastoreSelectionConfig{
			Identifiers:  []string{"100", "101"},
			AllowedTypes: []string{"local"},
			Policy:       DatastoreSelectionPolicyOrdered,
			Authorize: func(_ context.Context, ids ...int) error {
				if ids[0] == 100 {
					return errors.New("ds 100 held")
				}
				return nil
			},
		})
		require.NoError(t, err)
		assert.True(t, res.FallbackUsed)
		assert.Equal(t, 101, res.Datastore.ID)

		err100 := errors.New("ds 100 denied")
		err101 := errors.New("ds 101 denied")
		_, err = p.CreateVolume(context.Background(), "vol-fail", 128*sizeConversion, "csi.opennebula.io", false, "ext4", nil, DatastoreSelectionConfig{
			Identifiers:  []string{"100", "101"},
			AllowedTypes: []string{"local"},
			Policy:       DatastoreSelectionPolicyOrdered,
			Authorize: func(_ context.Context, ids ...int) error {
				if ids[0] == 100 {
					return err100
				}
				return err101
			},
		})
		require.Error(t, err)
		assert.ErrorIs(t, err, err100)
		assert.ErrorIs(t, err, err101)
	})

	t.Run("CloneVolume falls back on Authorize and aggregates when all fail", func(t *testing.T) {
		sourceXML := `<IMAGE><ID>7</ID><NAME>source</NAME><STATE>1</STATE><SIZE>128</SIZE><DATASTORE_ID>100</DATASTORE_ID><TEMPLATE><OWNER>csi.opennebula.io</OWNER><CSI_IMAGE_ID>7</CSI_IMAGE_ID></TEMPLATE></IMAGE>`
		childXML := `<IMAGE><ID>8</ID><NAME>child</NAME><STATE>1</STATE><SIZE>128</SIZE><DATASTORE_ID>101</DATASTORE_ID><TEMPLATE><OWNER>csi.opennebula.io</OWNER><CSI_IMAGE_ID>8</CSI_IMAGE_ID><CSI_CLONE_SOURCE_IMAGE_ID>7</CSI_CLONE_SOURCE_IMAGE_ID></TEMPLATE></IMAGE>`
		cloned := false
		var args []fixtureParam
		p := lifecycleFixture(t, func(method string) (bool, string, int) {
			switch method {
			case "one.imagepool.info":
				return true, "<IMAGE_POOL>" + sourceXML + "</IMAGE_POOL>", 0
			case "one.image.info":
				if cloned && args[1].number() == 8 {
					return true, childXML, 0
				}
				return true, sourceXML, 0
			case "one.datastorepool.info":
				return true, "<DATASTORE_POOL>" + localDS(100) + localDS(101) + "</DATASTORE_POOL>", 0
			case "one.image.clone":
				cloned = true
				return true, "8", 0
			default:
				return false, "unexpected " + method, 0x800
			}
		}, func(_ string, raw []byte) { args = fixtureArgs(t, raw) })

		res, err := p.CloneVolume(context.Background(), "child", "source", DatastoreSelectionConfig{
			Identifiers:  []string{"100", "101"},
			AllowedTypes: []string{"local"},
			Policy:       DatastoreSelectionPolicyOrdered,
			Authorize: func(_ context.Context, ids ...int) error {
				if ids[0] == 100 {
					return errors.New("ds 100 held")
				}
				return nil
			},
		})
		require.NoError(t, err)
		assert.True(t, res.FallbackUsed)
		assert.Equal(t, 101, res.Datastore.ID)
		assert.Equal(t, []int{100, 101}, res.AttemptedDatastoreIDs)

		cloned = false
		errA, errB := errors.New("clone 100 denied"), errors.New("clone 101 denied")
		_, err = p.CloneVolume(context.Background(), "child", "source", DatastoreSelectionConfig{
			Identifiers:  []string{"100", "101"},
			AllowedTypes: []string{"local"},
			Policy:       DatastoreSelectionPolicyOrdered,
			Authorize: func(_ context.Context, ids ...int) error {
				if ids[0] == 100 {
					return errA
				}
				return errB
			},
		})
		require.Error(t, err)
		assert.ErrorIs(t, err, errA)
		assert.ErrorIs(t, err, errB)
	})
}

func TestWaitHotplugParentCancellationAndDeadlineCtx(t *testing.T) {
	provider := &PersistentDiskVolumeProvider{}

	t.Run("attach returns parent context error directly and passes deadlineCtx", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var observedDeadline bool
		err := provider.waitForAttachState(ctx, time.Second, time.Millisecond, func(c context.Context) (bool, bool, error) {
			_, observedDeadline = c.Deadline()
			cancel()
			return false, false, nil
		}, nil, "vol-a", "node-a")
		require.True(t, observedDeadline)
		require.ErrorIs(t, err, context.Canceled)
		var timeoutErr *HotplugTimeoutError
		assert.False(t, errors.As(err, &timeoutErr))
	})

	t.Run("detach returns parent context error directly and passes deadlineCtx", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var observedDeadline bool
		err := provider.waitForDetachState(ctx, time.Second, time.Millisecond, func(c context.Context) (bool, bool, error) {
			_, observedDeadline = c.Deadline()
			cancel()
			return true, false, nil
		}, nil, "vol-a", "node-a")
		require.True(t, observedDeadline)
		require.ErrorIs(t, err, context.Canceled)
		var timeoutErr *HotplugTimeoutError
		assert.False(t, errors.As(err, &timeoutErr))
	})
}

func TestDetachVolumeHotplugVsResizeAndLatestVMError(t *testing.T) {
	t.Run("non-resize ACTIVE/HOTPLUG waits for RUNNING and detaches", func(t *testing.T) {
		var lcmCalls atomic.Int32
		detached := false
		p := lifecycleFixture(t, func(method string) (bool, string, int) {
			switch method {
			case "one.vmpool.info", "one.vmpool.infoextended":
				disks := `<DISK><IMAGE_ID>7</IMAGE_ID><DISK_ID>2</DISK_ID><TARGET>vdb</TARGET><SIZE>128</SIZE><TM_MAD>local</TM_MAD></DISK>`
				if detached {
					disks = ""
				}
				return true, fmt.Sprintf(`<VM_POOL><VM><ID>11</ID><NAME>node-test</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE>%s</TEMPLATE></VM></VM_POOL>`, disks), 0
			case "one.imagepool.info":
				return true, `<IMAGE_POOL><IMAGE><ID>7</ID><NAME>volume-test</NAME></IMAGE></IMAGE_POOL>`, 0
			case "one.datastorepool.info":
				return true, `<DATASTORE_POOL><DATASTORE><ID>100</ID><NAME>images</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>`, 0
			case "one.image.info":
				state := 8
				vms := "<VMS><ID>11</ID></VMS>"
				running := 1
				if detached {
					state = 1
					vms = "<VMS/>"
					running = 0
				}
				return true, fmt.Sprintf(`<IMAGE><ID>7</ID><NAME>volume-test</NAME><STATE>%d</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><DATASTORE_ID>100</DATASTORE_ID><RUNNING_VMS>%d</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS>%s</IMAGE>`, state, running, vms), 0
			case "one.vm.info":
				lcm := 17 // HOTPLUG
				if lcmCalls.Add(1) >= 4 {
					lcm = 3 // RUNNING
				}
				disks := `<DISK><IMAGE_ID>7</IMAGE_ID><DISK_ID>2</DISK_ID><TARGET>vdb</TARGET><SIZE>128</SIZE><TM_MAD>local</TM_MAD></DISK>`
				if detached {
					disks = ""
				}
				return true, fmt.Sprintf(`<VM><ID>11</ID><NAME>node-test</NAME><STATE>3</STATE><LCM_STATE>%d</LCM_STATE><TEMPLATE>%s</TEMPLATE></VM>`, lcm, disks), 0
			case "one.vm.detach":
				detached = true
				return true, "11", 0
			default:
				return false, "unexpected " + method, 0x800
			}
		})
		require.NoError(t, p.DetachVolume(context.Background(), "volume-test", "node-test"))
		assert.True(t, detached)
	})

	t.Run("active resize fails closed", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			lcm    int
			marker string
		}{
			{"LCM DiskResize", int(vm.DiskResize), ""},
			{"LCM HotplugResize", int(vm.HotplugResize), ""},
			{"RESIZE marker", 3, "<RESIZE>YES</RESIZE>"},
			{"SIZE_PREV marker", 3, "<SIZE_PREV>64</SIZE_PREV>"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var detaches atomic.Int32
				p := lifecycleFixture(t, func(method string) (bool, string, int) {
					switch method {
					case "one.vmpool.info":
						return true, `<VM_POOL><VM><ID>11</ID><NAME>node-test</NAME></VM></VM_POOL>`, 0
					case "one.imagepool.info":
						return true, `<IMAGE_POOL><IMAGE><ID>7</ID><NAME>volume-test</NAME></IMAGE></IMAGE_POOL>`, 0
					case "one.image.info":
						return true, `<IMAGE><ID>7</ID><NAME>volume-test</NAME><STATE>8</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><RUNNING_VMS>1</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS><ID>11</ID></VMS></IMAGE>`, 0
					case "one.vm.info":
						return true, fmt.Sprintf(`<VM><ID>11</ID><NAME>node-test</NAME><STATE>3</STATE><LCM_STATE>%d</LCM_STATE><TEMPLATE><DISK><IMAGE_ID>7</IMAGE_ID><DISK_ID>2</DISK_ID><TARGET>vdb</TARGET><SIZE>128</SIZE>%s</DISK></TEMPLATE></VM>`, tc.lcm, tc.marker), 0
					case "one.vm.detach":
						detaches.Add(1)
						return true, "11", 0
					default:
						return false, "unexpected " + method, 0x800
					}
				})
				err := p.DetachVolume(context.Background(), "volume-test", "node-test")
				require.Error(t, err)
				assert.Zero(t, detaches.Load())
			})
		}
	})

	t.Run("failure appends latestVMError and wraps inner errors", func(t *testing.T) {
		p := lifecycleFixture(t, func(method string) (bool, string, int) {
			switch method {
			case "one.vmpool.info":
				return true, `<VM_POOL><VM><ID>11</ID><NAME>node-test</NAME></VM></VM_POOL>`, 0
			case "one.imagepool.info":
				return true, `<IMAGE_POOL><IMAGE><ID>7</ID><NAME>volume-test</NAME></IMAGE></IMAGE_POOL>`, 0
			case "one.datastorepool.info":
				return true, `<DATASTORE_POOL><DATASTORE><ID>100</ID><NAME>images</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>`, 0
			case "one.image.info":
				return true, `<IMAGE><ID>7</ID><NAME>volume-test</NAME><STATE>8</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><DATASTORE_ID>100</DATASTORE_ID><RUNNING_VMS>1</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS><ID>11</ID></VMS></IMAGE>`, 0
			case "one.vm.info":
				return true, `<VM><ID>11</ID><NAME>node-test</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE><DISK><IMAGE_ID>7</IMAGE_ID><DISK_ID>2</DISK_ID><TARGET>vdb</TARGET><SIZE>128</SIZE><TM_MAD>local</TM_MAD></DISK></TEMPLATE><USER_TEMPLATE><ERROR>kvm detach refused</ERROR></USER_TEMPLATE></VM>`, 0
			case "one.vm.detach":
				return false, "detach action rejected", 0x800
			default:
				return false, "unexpected " + method, 0x800
			}
		})
		err := p.DetachVolume(context.Background(), "volume-test", "node-test")
		require.Error(t, err)
		assert.ErrorContains(t, err, "kvm detach refused")
		assert.ErrorContains(t, err, "detach action rejected")
		var respErr *gocaerrors.ResponseError
		assert.ErrorAs(t, err, &respErr)
	})
}

func TestListVolumesFiltersSortsAndPaginates(t *testing.T) {
	var poolXMLParams string
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		require.Equal(t, "one.imagepool.info", method)
		return true, `<IMAGE_POOL>
			<IMAGE><ID>30</ID><NAME>vol-30</NAME><TEMPLATE><OWNER>csi-a</OWNER></TEMPLATE></IMAGE>
			<IMAGE><ID>10</ID><NAME>vol-10</NAME><TEMPLATE><OWNER>csi-a</OWNER></TEMPLATE></IMAGE>
			<IMAGE><ID>20</ID><NAME>vol-other</NAME><TEMPLATE><OWNER>csi-b</OWNER></TEMPLATE></IMAGE>
			<IMAGE><ID>25</ID><NAME>vol-25</NAME><TEMPLATE><OWNER>csi-a</OWNER></TEMPLATE></IMAGE>
		</IMAGE_POOL>`, 0
	}, func(_ string, raw []byte) {
		var call struct {
			Params []struct {
				Value struct {
					Int int `xml:"int"`
					I4  int `xml:"i4"`
				} `xml:"value"`
			} `xml:"params>param"`
		}
		require.NoError(t, xml.Unmarshal(raw, &call))
		require.Len(t, call.Params, 4)
		poolXMLParams = fmt.Sprintf("%d,%d,%d",
			call.Params[1].Value.Int+call.Params[1].Value.I4,
			call.Params[2].Value.Int+call.Params[2].Value.I4,
			call.Params[3].Value.Int+call.Params[3].Value.I4)
	})

	page1, err := p.ListVolumes(context.Background(), "csi-a", 2, "")
	require.NoError(t, err)
	assert.Equal(t, "-2,-1,-1", poolXMLParams)
	assert.Equal(t, []string{"vol-10", "vol-25"}, page1)

	page2, err := p.ListVolumes(context.Background(), "csi-a", 2, "2")
	require.NoError(t, err)
	assert.Equal(t, []string{"vol-30"}, page2)

	_, err = p.ListVolumes(context.Background(), "csi-a", -1, "")
	require.Error(t, err)
	_, err = p.ListVolumes(context.Background(), "csi-a", 1, "bad")
	require.Error(t, err)
	_, err = p.ListVolumes(context.Background(), "csi-a", 1, "99")
	require.Error(t, err)
}

func TestListCurrentAttachmentsBatchesPoolLookupsAndFallsBack(t *testing.T) {
	var imagePoolCalls, datastorePoolCalls atomic.Int32
	var imageInfoIDs []int
	var args []fixtureParam
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		switch method {
		case "one.vmpool.infoextended":
			return true, `<VM_POOL>
				<VM><ID>11</ID><NAME>node-a</NAME><TEMPLATE>
					<DISK><IMAGE_ID>7</IMAGE_ID><DISK_ID>0</DISK_ID><TARGET>vda</TARGET><SERIAL>onecsi-7</SERIAL></DISK>
					<DISK><IMAGE_ID>8</IMAGE_ID><DISK_ID>1</DISK_ID><TARGET>vdb</TARGET><SERIAL>onecsi-8</SERIAL></DISK>
					<DISK><IMAGE_ID>9</IMAGE_ID><DISK_ID>2</DISK_ID><TARGET>vdc</TARGET><SERIAL>onecsi-9</SERIAL></DISK>
				</TEMPLATE></VM>
			</VM_POOL>`, 0
		case "one.imagepool.info":
			imagePoolCalls.Add(1)
			return true, `<IMAGE_POOL>
				<IMAGE><ID>7</ID><NAME>vol-7</NAME><DATASTORE_ID>100</DATASTORE_ID></IMAGE>
				<IMAGE><ID>8</ID><NAME>vol-8</NAME><DATASTORE_ID>100</DATASTORE_ID></IMAGE>
			</IMAGE_POOL>`, 0
		case "one.image.info":
			id := args[1].number()
			imageInfoIDs = append(imageInfoIDs, id)
			return true, fmt.Sprintf(`<IMAGE><ID>%d</ID><NAME>vol-%d</NAME><DATASTORE_ID>100</DATASTORE_ID></IMAGE>`, id, id), 0
		case "one.datastorepool.info":
			datastorePoolCalls.Add(1)
			return true, `<DATASTORE_POOL><DATASTORE><ID>100</ID><NAME>images</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>`, 0
		default:
			return false, "unexpected " + method, 0x800
		}
	}, func(_ string, raw []byte) { args = fixtureArgs(t, raw) })

	attachments, inventory, err := p.ListCurrentAttachments(context.Background())
	require.NoError(t, err)
	require.Len(t, attachments, 3)
	assert.Equal(t, []int{11}, inventory["node-a"])
	assert.EqualValues(t, 1, imagePoolCalls.Load())
	assert.EqualValues(t, 1, datastorePoolCalls.Load())
	assert.Equal(t, []int{9}, imageInfoIDs, "only image 9 missing from pool should trigger per-ID ImageInfo")
	for _, a := range attachments {
		assert.Equal(t, "local", a.Backend)
	}
}

func TestAttachVolumeReusesLookupAndPollsWithPinnedIDs(t *testing.T) {
	var attached atomic.Bool
	var pollActive atomic.Bool
	var poolCallsDuringPoll atomic.Int32
	var setupImagePoolCalls, setupImageInfoCalls atomic.Int32
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		if pollActive.Load() && (method == "one.vmpool.info" || method == "one.vmpool.infoextended" || method == "one.imagepool.info") {
			poolCallsDuringPoll.Add(1)
		}
		switch method {
		case "one.vmpool.info":
			return true, `<VM_POOL><VM><ID>11</ID><NAME>node-a</NAME></VM></VM_POOL>`, 0
		case "one.imagepool.info":
			if !pollActive.Load() {
				setupImagePoolCalls.Add(1)
			}
			return true, `<IMAGE_POOL><IMAGE><ID>7</ID><NAME>vol-7</NAME></IMAGE></IMAGE_POOL>`, 0
		case "one.image.info":
			if !pollActive.Load() {
				setupImageInfoCalls.Add(1)
			}
			if attached.Load() {
				return true, `<IMAGE><ID>7</ID><NAME>vol-7</NAME><STATE>8</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><DATASTORE_ID>100</DATASTORE_ID><RUNNING_VMS>1</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS><ID>11</ID></VMS></IMAGE>`, 0
			}
			return true, `<IMAGE><ID>7</ID><NAME>vol-7</NAME><STATE>1</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><DATASTORE_ID>100</DATASTORE_ID><RUNNING_VMS>0</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS/></IMAGE>`, 0
		case "one.datastorepool.info":
			return true, `<DATASTORE_POOL><DATASTORE><ID>100</ID><NAME>images</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE></DATASTORE><DATASTORE><ID>0</ID><NAME>system</NAME><TYPE>SYSTEM</TYPE><TM_MAD>ssh</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>`, 0
		case "one.vm.info":
			disks := ""
			if attached.Load() {
				disks = `<DISK><IMAGE_ID>7</IMAGE_ID><DISK_ID>0</DISK_ID><TARGET>vda</TARGET><SERIAL>onecsi-7</SERIAL><SIZE>128</SIZE></DISK>`
			}
			return true, fmt.Sprintf(`<VM><ID>11</ID><NAME>node-a</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE>%s</TEMPLATE><HISTORY_RECORDS><HISTORY><SEQ>0</SEQ><DS_ID>0</DS_ID></HISTORY></HISTORY_RECORDS></VM>`, disks), 0
		case "one.vm.attach":
			attached.Store(true)
			pollActive.Store(true)
			return true, "11", 0
		default:
			return false, "unexpected " + method, 0x800
		}
	})

	require.NoError(t, p.AttachVolume(context.Background(), "vol-7", "node-a", false, nil))
	assert.EqualValues(t, 1, setupImagePoolCalls.Load(), "setup should look up image pool once")
	assert.EqualValues(t, 1, setupImageInfoCalls.Load(), "setup should read image info once")
	assert.Zero(t, poolCallsDuringPoll.Load(), "waitForAttachState must not download VM or image pools")
}

func TestInspectVMVirtioSCSI(t *testing.T) {
	decodeVM := func(t *testing.T, xmlBody string) *vm.VM {
		t.Helper()
		var parsed vm.VM
		require.NoError(t, xml.Unmarshal([]byte(xmlBody), &parsed))
		return &parsed
	}

	assert.False(t, InspectVMVirtioSCSI(nil).Observed)
	assert.False(t, InspectVMVirtioSCSI(&vm.VM{ID: 1}).Observed)

	compliant := InspectVMVirtioSCSI(decodeVM(t, `<VM><ID>574</ID><TEMPLATE><OS><MACHINE>q35</MACHINE><SD_DISK_BUS>scsi</SD_DISK_BUS></OS><FEATURES><VIRTIO_SCSI_QUEUES>auto</VIRTIO_SCSI_QUEUES></FEATURES></TEMPLATE></VM>`))
	assert.True(t, compliant.Observed)
	assert.Equal(t, "q35", compliant.Machine)
	assert.True(t, compliant.IsQ35)
	assert.Equal(t, "scsi", compliant.SDDiskBus)
	assert.Equal(t, "auto", compliant.VirtioSCSIQueues)
	assert.True(t, compliant.HasVirtioSCSIController)

	rawSCSI := InspectVMVirtioSCSI(decodeVM(t, `<VM><ID>2</ID><TEMPLATE><OS><MACHINE>pc-q35-8.2</MACHINE></OS><RAW><DATA>&lt;devices&gt;&lt;controller type='scsi' index='0' model='virtio-scsi'/&gt;&lt;/devices&gt;</DATA></RAW></TEMPLATE></VM>`))
	assert.True(t, rawSCSI.IsQ35)
	assert.True(t, rawSCSI.IsQ35Risk())
	assert.True(t, rawSCSI.HasRawVirtioSCSIController)
	assert.False(t, rawSCSI.HasVirtioSCSIController)

	rawCommented := InspectVMVirtioSCSI(decodeVM(t, `<VM><ID>5</ID><TEMPLATE><OS><MACHINE>q35</MACHINE></OS><RAW><TYPE>kvm</TYPE><DATA>&lt;!-- &lt;controller type='scsi' model='virtio-scsi'/&gt; --&gt;</DATA></RAW><RAW><TYPE>xen</TYPE><DATA>&lt;controller type='scsi' model='virtio-scsi'/&gt;</DATA></RAW></TEMPLATE></VM>`))
	assert.False(t, rawCommented.HasRawVirtioSCSIController)
	assert.False(t, rawCommented.HasVirtioSCSIController)

	unsetMachine := InspectVMVirtioSCSI(decodeVM(t, `<VM><ID>6</ID><TEMPLATE><OS><ARCH>x86_64</ARCH></OS><CONTEXT><TARGET>hda</TARGET></CONTEXT></TEMPLATE></VM>`))
	assert.True(t, unsetMachine.Observed)
	assert.True(t, unsetMachine.MachineUnset)
	assert.True(t, unsetMachine.ImplicitQ35)
	assert.True(t, unsetMachine.IsQ35Risk())
	assert.True(t, unsetMachine.LegacyContextHDA)
	assert.False(t, unsetMachine.HasVirtioSCSIController)

	_, err := ValidateVirtioSCSIQueues("auto")
	require.NoError(t, err)
	_, err = ValidateVirtioSCSIQueues("4")
	require.NoError(t, err)
	for _, bad := range []string{"0", "-1", "yes"} {
		_, err = ValidateVirtioSCSIQueues(bad)
		require.Error(t, err, bad)
	}
	_, err = ValidateQ35SCSIGuardMode("enforce")
	require.Error(t, err)
	_, err = ValidateDevPrefix("nvme")
	require.Error(t, err)
	_, err = ValidateDevPrefix("sd")
	require.NoError(t, err)

	missing := InspectVMVirtioSCSI(decodeVM(t, `<VM><ID>3</ID><TEMPLATE><OS><MACHINE>q35</MACHINE></OS></TEMPLATE></VM>`))
	assert.True(t, missing.Observed)
	assert.True(t, missing.IsQ35)
	assert.False(t, missing.HasVirtioSCSIController)

	i440 := InspectVMVirtioSCSI(decodeVM(t, `<VM><ID>4</ID><TEMPLATE><OS><MACHINE>pc-i440fx-8.2</MACHINE></OS></TEMPLATE></VM>`))
	assert.True(t, i440.Observed)
	assert.False(t, i440.IsQ35)
	assert.False(t, i440.IsQ35Risk())
}

func TestAttachVolumeQ35SCSIGuardAndDiskParams(t *testing.T) {
	for _, tc := range []struct {
		name             string
		guardMode        string
		vmTemplate       string
		params           map[string]string
		expectCode       codes.Code
		expectAttach     bool
		expectDiscard    bool
		expectVirtioBLKQ bool
	}{
		{
			name:         "strict mode blocks q35 without scsi bus",
			guardMode:    Q35SCSIGuardModeStrict,
			vmTemplate:   `<OS><MACHINE>q35</MACHINE></OS><CONTEXT><DISK_ID>1</DISK_ID><TARGET>sdb</TARGET></CONTEXT>`,
			params:       map[string]string{"devPrefix": "sd", "discard": "unmap"},
			expectCode:   codes.FailedPrecondition,
			expectAttach: false,
		},
		{
			name:             "warn mode allows attach and sets DISCARD without VIRTIO_BLK_QUEUES",
			guardMode:        Q35SCSIGuardModeWarn,
			vmTemplate:       `<OS><MACHINE>q35</MACHINE></OS>`,
			params:           map[string]string{"devPrefix": "sd", "discard": "UNMAP", "virtioBLKQueues": "4"},
			expectAttach:     true,
			expectDiscard:    true,
			expectVirtioBLKQ: false,
		},
		{
			name:             "compliant q35 VM succeeds in strict mode",
			guardMode:        Q35SCSIGuardModeStrict,
			vmTemplate:       `<OS><MACHINE>q35</MACHINE><SD_DISK_BUS>scsi</SD_DISK_BUS></OS><FEATURES><VIRTIO_SCSI_QUEUES>auto</VIRTIO_SCSI_QUEUES></FEATURES>`,
			params:           map[string]string{"devPrefix": "sd", "discard": "unmap", "virtioBLKQueues": "4"},
			expectAttach:     true,
			expectDiscard:    true,
			expectVirtioBLKQ: false,
		},
		{
			name:             "vd disk retains VIRTIO_BLK_QUEUES",
			guardMode:        Q35SCSIGuardModeStrict,
			vmTemplate:       `<OS><MACHINE>q35</MACHINE></OS>`,
			params:           map[string]string{"devPrefix": "vd", "virtioBLKQueues": "4"},
			expectAttach:     true,
			expectVirtioBLKQ: true,
		},
		{
			name:         "invalid discard is rejected before attach",
			guardMode:    Q35SCSIGuardModeWarn,
			vmTemplate:   `<OS><MACHINE>q35</MACHINE><SD_DISK_BUS>scsi</SD_DISK_BUS></OS>`,
			params:       map[string]string{"devPrefix": "sd", "discard": "bogus"},
			expectCode:   codes.Internal, // provider returns *datastoreConfigError mapped in ControllerServer
			expectAttach: false,
		},
		{
			name:         "unset OS/MACHINE on x86_64 blocks in strict mode",
			guardMode:    Q35SCSIGuardModeStrict,
			vmTemplate:   `<OS><ARCH>x86_64</ARCH></OS><CONTEXT><TARGET>hda</TARGET></CONTEXT>`,
			params:       map[string]string{"devPrefix": "sd"},
			expectCode:   codes.FailedPrecondition,
			expectAttach: false,
		},
		{
			name:          "explicit pc-i440fx allows sd attach in strict mode",
			guardMode:     Q35SCSIGuardModeStrict,
			vmTemplate:    `<OS><ARCH>x86_64</ARCH><MACHINE>pc-i440fx-8.2</MACHINE></OS>`,
			params:        map[string]string{"devPrefix": "sd"},
			expectAttach:  true,
			expectDiscard: false,
		},
		{
			name:         "RAW virtio-scsi without OS/SD_DISK_BUS fails strict mode",
			guardMode:    Q35SCSIGuardModeStrict,
			vmTemplate:   `<OS><MACHINE>q35</MACHINE></OS><RAW><DATA>&lt;devices&gt;&lt;controller type='scsi' model='virtio-scsi'/&gt;&lt;/devices&gt;</DATA></RAW>`,
			params:       map[string]string{"devPrefix": "sd"},
			expectCode:   codes.FailedPrecondition,
			expectAttach: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var attached atomic.Bool
			var attachPayload string
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				switch method {
				case "one.vmpool.info":
					return true, `<VM_POOL><VM><ID>11</ID><NAME>node-a</NAME></VM></VM_POOL>`, 0
				case "one.imagepool.info":
					return true, `<IMAGE_POOL><IMAGE><ID>7</ID><NAME>vol-7</NAME></IMAGE></IMAGE_POOL>`, 0
				case "one.image.info":
					if attached.Load() {
						return true, `<IMAGE><ID>7</ID><NAME>vol-7</NAME><STATE>8</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><DATASTORE_ID>100</DATASTORE_ID><RUNNING_VMS>1</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS><ID>11</ID></VMS></IMAGE>`, 0
					}
					return true, `<IMAGE><ID>7</ID><NAME>vol-7</NAME><STATE>1</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><DATASTORE_ID>100</DATASTORE_ID><RUNNING_VMS>0</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS/></IMAGE>`, 0
				case "one.datastorepool.info":
					return true, `<DATASTORE_POOL><DATASTORE><ID>100</ID><NAME>images</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE></DATASTORE><DATASTORE><ID>0</ID><NAME>system</NAME><TYPE>SYSTEM</TYPE><TM_MAD>ssh</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>`, 0
				case "one.vm.info":
					disk := ""
					if attached.Load() {
						target := "sda"
						if tc.params["devPrefix"] == "vd" {
							target = "vda"
						}
						disk = fmt.Sprintf(`<DISK><IMAGE_ID>7</IMAGE_ID><DISK_ID>0</DISK_ID><TARGET>%s</TARGET><SERIAL>onecsi-7</SERIAL><SIZE>128</SIZE></DISK>`, target)
					}
					return true, fmt.Sprintf(`<VM><ID>11</ID><NAME>node-a</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE>%s%s</TEMPLATE><HISTORY_RECORDS><HISTORY><SEQ>0</SEQ><DS_ID>0</DS_ID></HISTORY></HISTORY_RECORDS></VM>`, tc.vmTemplate, disk), 0
				case "one.vm.attach":
					attached.Store(true)
					return true, "11", 0
				default:
					return false, "unexpected " + method, 0x800
				}
			}, func(method string, raw []byte) {
				if method == "one.vm.attach" {
					attachPayload = string(raw)
				}
			})
			p.SetDiskBusPolicy(DiskBusPolicy{Q35SCSIGuardMode: tc.guardMode})

			err := p.AttachVolume(context.Background(), "vol-7", "node-a", false, tc.params)
			if tc.expectAttach {
				require.NoError(t, err)
				assert.True(t, attached.Load())
				if tc.expectDiscard {
					assert.Contains(t, attachPayload, `DISCARD`)
					assert.Contains(t, attachPayload, `unmap`)
				} else {
					assert.NotContains(t, attachPayload, `DISCARD`)
				}
				if tc.expectVirtioBLKQ {
					assert.Contains(t, attachPayload, `VIRTIO_BLK_QUEUES`)
				} else {
					assert.NotContains(t, attachPayload, `VIRTIO_BLK_QUEUES`)
				}
				return
			}
			require.Error(t, err)
			assert.False(t, attached.Load())
			if tc.name == "invalid discard is rejected before attach" {
				assert.True(t, IsDatastoreConfigError(err))
			} else {
				assert.Equal(t, tc.expectCode, status.Code(err))
			}
		})
	}
}

func TestAttachVolumeVirtioSCSIMigrationOverrideAndDefaultDevPrefix(t *testing.T) {
	t.Run("migration override rewrites vd to sd and merges image DEV_PREFIX on compliant VM", func(t *testing.T) {
		var attached, imageUpdated atomic.Bool
		var attachPayload, updatePayload string
		p := lifecycleFixture(t, func(method string) (bool, string, int) {
			switch method {
			case "one.vmpool.info":
				return true, `<VM_POOL><VM><ID>11</ID><NAME>node-a</NAME></VM></VM_POOL>`, 0
			case "one.imagepool.info":
				return true, `<IMAGE_POOL><IMAGE><ID>7</ID><NAME>vol-7</NAME></IMAGE></IMAGE_POOL>`, 0
			case "one.image.info":
				devPrefix := "vd"
				if imageUpdated.Load() {
					devPrefix = "sd"
				}
				if attached.Load() {
					return true, fmt.Sprintf(`<IMAGE><ID>7</ID><NAME>vol-7</NAME><STATE>8</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><DATASTORE_ID>100</DATASTORE_ID><RUNNING_VMS>1</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS><ID>11</ID></VMS><TEMPLATE><DEV_PREFIX>%s</DEV_PREFIX></TEMPLATE></IMAGE>`, devPrefix), 0
				}
				return true, fmt.Sprintf(`<IMAGE><ID>7</ID><NAME>vol-7</NAME><STATE>1</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><DATASTORE_ID>100</DATASTORE_ID><RUNNING_VMS>0</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS/><TEMPLATE><DEV_PREFIX>%s</DEV_PREFIX></TEMPLATE></IMAGE>`, devPrefix), 0
			case "one.image.update":
				imageUpdated.Store(true)
				return true, "7", 0
			case "one.datastorepool.info":
				return true, `<DATASTORE_POOL><DATASTORE><ID>100</ID><NAME>images</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE></DATASTORE><DATASTORE><ID>0</ID><NAME>system</NAME><TYPE>SYSTEM</TYPE><TM_MAD>ssh</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>`, 0
			case "one.vm.info":
				disk := ""
				if attached.Load() {
					disk = `<DISK><IMAGE_ID>7</IMAGE_ID><DISK_ID>0</DISK_ID><TARGET>sda</TARGET><SERIAL>onecsi-7</SERIAL><SIZE>128</SIZE></DISK>`
				}
				return true, fmt.Sprintf(`<VM><ID>11</ID><NAME>node-a</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE><OS><MACHINE>q35</MACHINE><SD_DISK_BUS>scsi</SD_DISK_BUS></OS>%s</TEMPLATE><HISTORY_RECORDS><HISTORY><SEQ>0</SEQ><DS_ID>0</DS_ID></HISTORY></HISTORY_RECORDS></VM>`, disk), 0
			case "one.vm.attach":
				attached.Store(true)
				return true, "11", 0
			default:
				return false, "unexpected " + method, 0x800
			}
		}, func(method string, raw []byte) {
			if method == "one.image.update" {
				updatePayload = string(raw)
			}
			if method == "one.vm.attach" {
				attachPayload = string(raw)
			}
		})
		p.SetDiskBusPolicy(DiskBusPolicy{Q35SCSIGuardMode: Q35SCSIGuardModeStrict, VirtioSCSIMigrationOverride: true})

		require.NoError(t, p.AttachVolume(context.Background(), "vol-7", "node-a", false, map[string]string{"devPrefix": "vd", "virtioBLKQueues": "4"}))
		assert.True(t, imageUpdated.Load())
		assert.Contains(t, updatePayload, `DEV_PREFIX = &#34;sd&#34;`)
		assert.Contains(t, strings.ReplaceAll(attachPayload, "&#34;", `"`), `DEV_PREFIX="sd"`)
		assert.NotContains(t, attachPayload, `VIRTIO_BLK_QUEUES`)
	})

	t.Run("migration override refuses non-compliant q35 VM in strict mode", func(t *testing.T) {
		var attached atomic.Bool
		p := lifecycleFixture(t, func(method string) (bool, string, int) {
			switch method {
			case "one.vmpool.info":
				return true, `<VM_POOL><VM><ID>11</ID><NAME>node-a</NAME></VM></VM_POOL>`, 0
			case "one.imagepool.info":
				return true, `<IMAGE_POOL><IMAGE><ID>7</ID><NAME>vol-7</NAME></IMAGE></IMAGE_POOL>`, 0
			case "one.image.info":
				return true, `<IMAGE><ID>7</ID><NAME>vol-7</NAME><STATE>1</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><DATASTORE_ID>100</DATASTORE_ID><RUNNING_VMS>0</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS/><TEMPLATE><DEV_PREFIX>vd</DEV_PREFIX></TEMPLATE></IMAGE>`, 0
			case "one.datastorepool.info":
				return true, `<DATASTORE_POOL><DATASTORE><ID>100</ID><NAME>images</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE></DATASTORE><DATASTORE><ID>0</ID><NAME>system</NAME><TYPE>SYSTEM</TYPE><TM_MAD>ssh</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>`, 0
			case "one.vm.info":
				return true, `<VM><ID>11</ID><NAME>node-a</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE><OS><MACHINE>q35</MACHINE></OS></TEMPLATE><HISTORY_RECORDS><HISTORY><SEQ>0</SEQ><DS_ID>0</DS_ID></HISTORY></HISTORY_RECORDS></VM>`, 0
			case "one.vm.attach":
				attached.Store(true)
				return true, "11", 0
			default:
				return false, "unexpected " + method, 0x800
			}
		})
		p.SetDiskBusPolicy(DiskBusPolicy{Q35SCSIGuardMode: Q35SCSIGuardModeStrict, VirtioSCSIMigrationOverride: true})

		err := p.AttachVolume(context.Background(), "vol-7", "node-a", false, map[string]string{"devPrefix": "vd"})
		require.Error(t, err)
		assert.Equal(t, codes.FailedPrecondition, status.Code(err))
		assert.False(t, attached.Load())
	})
}

func TestCreateVolumeDefaultsDevPrefixToSDAndValidatesDiscard(t *testing.T) {
	var createPayload string
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		switch method {
		case "one.datastorepool.info":
			return true, `<DATASTORE_POOL><DATASTORE><ID>100</ID><NAME>images</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE><FREE_MB>4096</FREE_MB></DATASTORE><DATASTORE><ID>0</ID><NAME>system</NAME><TYPE>SYSTEM</TYPE><TM_MAD>ssh</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>`, 0
		case "one.image.allocate":
			return true, "42", 0
		case "one.image.info":
			return true, `<IMAGE><ID>42</ID><NAME>vol-sd</NAME><STATE>1</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><DATASTORE_ID>100</DATASTORE_ID><RUNNING_VMS>0</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS/></IMAGE>`, 0
		default:
			return false, "unexpected " + method, 0x800
		}
	}, func(method string, raw []byte) {
		if method == "one.image.allocate" {
			createPayload = string(raw)
		}
	})

	_, err := p.CreateVolume(context.Background(), "vol-sd", 128*1024*1024, "csi", false, "ext4", map[string]string{}, DatastoreSelectionConfig{
		Identifiers:  []string{"100"},
		Policy:       DatastoreSelectionPolicyLeastUsed,
		AllowedTypes: []string{"local"},
	})
	require.NoError(t, err)
	assert.Contains(t, strings.ReplaceAll(createPayload, "&#34;", `"`), `DEV_PREFIX="sd"`)

	_, err = p.CreateVolume(context.Background(), "vol-bad", 128*1024*1024, "csi", false, "ext4", map[string]string{"discard": "trim"}, DatastoreSelectionConfig{
		Identifiers:  []string{"100"},
		Policy:       DatastoreSelectionPolicyLeastUsed,
		AllowedTypes: []string{"local"},
	})
	require.Error(t, err)
	assert.True(t, IsDatastoreConfigError(err))
}

func TestAttachFollowupH6AndM3Guards(t *testing.T) {
	t.Run("migration override does not mutate image when authorize rejects", func(t *testing.T) {
		var imageUpdated atomic.Bool
		p := lifecycleFixture(t, func(method string) (bool, string, int) {
			switch method {
			case "one.vmpool.info":
				return true, `<VM_POOL><VM><ID>11</ID><NAME>node-a</NAME></VM></VM_POOL>`, 0
			case "one.imagepool.info":
				return true, `<IMAGE_POOL><IMAGE><ID>7</ID><NAME>vol-7</NAME></IMAGE></IMAGE_POOL>`, 0
			case "one.image.info":
				return true, `<IMAGE><ID>7</ID><NAME>vol-7</NAME><STATE>1</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><DATASTORE_ID>100</DATASTORE_ID><RUNNING_VMS>0</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS/><TEMPLATE><DEV_PREFIX>vd</DEV_PREFIX></TEMPLATE></IMAGE>`, 0
			case "one.image.update":
				imageUpdated.Store(true)
				return true, "7", 0
			case "one.datastorepool.info":
				return true, `<DATASTORE_POOL><DATASTORE><ID>100</ID><NAME>images</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE></DATASTORE><DATASTORE><ID>0</ID><NAME>system</NAME><TYPE>SYSTEM</TYPE><TM_MAD>ssh</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>`, 0
			case "one.vm.info":
				return true, `<VM><ID>11</ID><NAME>node-a</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE><OS><MACHINE>q35</MACHINE><SD_DISK_BUS>scsi</SD_DISK_BUS></OS></TEMPLATE><HISTORY_RECORDS><HISTORY><SEQ>0</SEQ><DS_ID>0</DS_ID></HISTORY></HISTORY_RECORDS></VM>`, 0
			default:
				return false, "unexpected " + method, 0x800
			}
		})
		p.SetDiskBusPolicy(DiskBusPolicy{Q35SCSIGuardMode: Q35SCSIGuardModeStrict, VirtioSCSIMigrationOverride: true})
		ctx := WithAttachAuthorization(context.Background(), func(context.Context, *HostArtifactAttachmentTarget) error {
			return status.Error(codes.FailedPrecondition, "admission rejected")
		})
		err := p.AttachVolume(ctx, "vol-7", "node-a", false, map[string]string{"devPrefix": "vd"})
		require.Error(t, err)
		assert.Equal(t, codes.FailedPrecondition, status.Code(err))
		assert.False(t, imageUpdated.Load(), "image DEV_PREFIX must not mutate when admission rejects")
	})

	t.Run("legacy empty params devPrefix with image DEV_PREFIX=sd triggers strict q35 guard", func(t *testing.T) {
		var attached atomic.Bool
		p := lifecycleFixture(t, func(method string) (bool, string, int) {
			switch method {
			case "one.vmpool.info":
				return true, `<VM_POOL><VM><ID>11</ID><NAME>node-a</NAME></VM></VM_POOL>`, 0
			case "one.imagepool.info":
				return true, `<IMAGE_POOL><IMAGE><ID>7</ID><NAME>vol-7</NAME></IMAGE></IMAGE_POOL>`, 0
			case "one.image.info":
				return true, `<IMAGE><ID>7</ID><NAME>vol-7</NAME><STATE>1</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><DATASTORE_ID>100</DATASTORE_ID><RUNNING_VMS>0</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS/><TEMPLATE><DEV_PREFIX>sd</DEV_PREFIX></TEMPLATE></IMAGE>`, 0
			case "one.datastorepool.info":
				return true, `<DATASTORE_POOL><DATASTORE><ID>100</ID><NAME>images</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE></DATASTORE><DATASTORE><ID>0</ID><NAME>system</NAME><TYPE>SYSTEM</TYPE><TM_MAD>ssh</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>`, 0
			case "one.vm.info":
				return true, `<VM><ID>11</ID><NAME>node-a</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE><OS><MACHINE>q35</MACHINE></OS></TEMPLATE><HISTORY_RECORDS><HISTORY><SEQ>0</SEQ><DS_ID>0</DS_ID></HISTORY></HISTORY_RECORDS></VM>`, 0
			case "one.vm.attach":
				attached.Store(true)
				return true, "11", 0
			default:
				return false, "unexpected " + method, 0x800
			}
		})
		p.SetDiskBusPolicy(DiskBusPolicy{Q35SCSIGuardMode: Q35SCSIGuardModeStrict})
		err := p.AttachVolume(context.Background(), "vol-7", "node-a", false, map[string]string{})
		require.Error(t, err)
		assert.Equal(t, codes.FailedPrecondition, status.Code(err))
		assert.False(t, attached.Load())
	})

	t.Run("nextAvailableDiskTarget skips uppercase CONTEXT/TARGET SDB and InspectHostArtifactAttachmentTarget honors policy", func(t *testing.T) {
		var vmInfo vm.VM
		require.NoError(t, xml.Unmarshal([]byte(`<VM><ID>11</ID><TEMPLATE><DISK><TARGET>SDA</TARGET></DISK><CONTEXT><TARGET>SDB</TARGET></CONTEXT></TEMPLATE></VM>`), &vmInfo))
		assert.Equal(t, "sdc", nextAvailableDiskTarget(&vmInfo, map[string]string{"devPrefix": "sd"}))

		p := lifecycleFixture(t, func(method string) (bool, string, int) {
			switch method {
			case "one.vmpool.info":
				return true, `<VM_POOL><VM><ID>11</ID><NAME>node-a</NAME></VM></VM_POOL>`, 0
			case "one.imagepool.info":
				return true, `<IMAGE_POOL><IMAGE><ID>7</ID><NAME>vol-7</NAME></IMAGE></IMAGE_POOL>`, 0
			case "one.image.info":
				return true, `<IMAGE><ID>7</ID><NAME>vol-7</NAME><STATE>1</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><DATASTORE_ID>100</DATASTORE_ID><RUNNING_VMS>0</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS/></IMAGE>`, 0
			case "one.datastorepool.info":
				return true, `<DATASTORE_POOL><DATASTORE><ID>100</ID><NAME>images</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>fs_lvm_ssh</TM_MAD><STATE>0</STATE><TEMPLATE><COMPATIBLE_SYS_DS>0</COMPATIBLE_SYS_DS></TEMPLATE></DATASTORE><DATASTORE><ID>0</ID><NAME>system</NAME><TYPE>SYSTEM</TYPE><TM_MAD>fs_lvm_ssh</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>`, 0
			case "one.vm.info":
				return true, `<VM><ID>11</ID><NAME>node-a</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE><OS><MACHINE>q35</MACHINE><SD_DISK_BUS>scsi</SD_DISK_BUS></OS><DISK><IMAGE_ID>1</IMAGE_ID><DISK_ID>0</DISK_ID><TARGET>sda</TARGET></DISK><CONTEXT><DISK_ID>1</DISK_ID><TARGET>sdb</TARGET></CONTEXT></TEMPLATE><HISTORY_RECORDS><HISTORY><SEQ>0</SEQ><DS_ID>0</DS_ID><HID>5</HID><HOSTNAME>h1</HOSTNAME></HISTORY></HISTORY_RECORDS></VM>`, 0
			default:
				return false, "unexpected " + method, 0x800
			}
		})
		p.SetDiskBusPolicy(DiskBusPolicy{Q35SCSIGuardMode: Q35SCSIGuardModeStrict, VirtioSCSIMigrationOverride: true})
		target, err := p.InspectHostArtifactAttachmentTarget(context.Background(), "vol-7", "node-a", map[string]string{"devPrefix": "vd"})
		require.NoError(t, err)
		require.NotNil(t, target)
		assert.Equal(t, "sdc", target.Target)
	})

	t.Run("unobserved VM template refuses sd attach in strict mode", func(t *testing.T) {
		p := lifecycleFixture(t, func(method string) (bool, string, int) {
			switch method {
			case "one.vmpool.info":
				return true, `<VM_POOL><VM><ID>11</ID><NAME>node-a</NAME></VM></VM_POOL>`, 0
			case "one.imagepool.info":
				return true, `<IMAGE_POOL><IMAGE><ID>7</ID><NAME>vol-7</NAME></IMAGE></IMAGE_POOL>`, 0
			case "one.image.info":
				return true, `<IMAGE><ID>7</ID><NAME>vol-7</NAME><STATE>1</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><DATASTORE_ID>100</DATASTORE_ID><RUNNING_VMS>0</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS/></IMAGE>`, 0
			case "one.datastorepool.info":
				return true, `<DATASTORE_POOL><DATASTORE><ID>100</ID><NAME>images</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE></DATASTORE><DATASTORE><ID>0</ID><NAME>system</NAME><TYPE>SYSTEM</TYPE><TM_MAD>ssh</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>`, 0
			case "one.vm.info":
				return true, `<VM><ID>11</ID><NAME>node-a</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE/><HISTORY_RECORDS><HISTORY><SEQ>0</SEQ><DS_ID>0</DS_ID></HISTORY></HISTORY_RECORDS></VM>`, 0
			default:
				return false, "unexpected " + method, 0x800
			}
		})
		p.SetDiskBusPolicy(DiskBusPolicy{Q35SCSIGuardMode: Q35SCSIGuardModeStrict})
		err := p.AttachVolume(context.Background(), "vol-7", "node-a", false, map[string]string{"devPrefix": "sd"})
		require.Error(t, err)
		assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	})
}

func TestCloneVolumeReconcilesDevPrefix(t *testing.T) {
	sourceXML := `<IMAGE><ID>7</ID><NAME>source</NAME><STATE>1</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><DATASTORE_ID>100</DATASTORE_ID><RUNNING_VMS>0</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS/><TEMPLATE><OWNER>csi.opennebula.io</OWNER><CSI_IMAGE_ID>7</CSI_IMAGE_ID><DEV_PREFIX>vd</DEV_PREFIX></TEMPLATE></IMAGE>`
	childXML := `<IMAGE><ID>8</ID><NAME>child</NAME><STATE>1</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><DATASTORE_ID>100</DATASTORE_ID><RUNNING_VMS>0</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS/><TEMPLATE><OWNER>csi.opennebula.io</OWNER><CSI_IMAGE_ID>8</CSI_IMAGE_ID><CSI_CLONE_SOURCE_IMAGE_ID>7</CSI_CLONE_SOURCE_IMAGE_ID><DEV_PREFIX>vd</DEV_PREFIX></TEMPLATE></IMAGE>`
	var cloned, imageUpdated atomic.Bool
	var args []fixtureParam
	var updatePayload string
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		switch method {
		case "one.imagepool.info":
			return true, `<IMAGE_POOL>` + sourceXML + `</IMAGE_POOL>`, 0
		case "one.image.info":
			if cloned.Load() && len(args) > 1 && args[1].number() == 8 {
				if imageUpdated.Load() {
					return true, strings.Replace(childXML, "<DEV_PREFIX>vd", "<DEV_PREFIX>sd", 1), 0
				}
				return true, childXML, 0
			}
			return true, sourceXML, 0
		case "one.image.clone":
			cloned.Store(true)
			return true, "8", 0
		case "one.image.update":
			require.Equal(t, 8, args[1].number())
			require.False(t, imageUpdated.Swap(true), "prefix should only be written once")
			return true, "8", 0
		case "one.datastorepool.info":
			return true, `<DATASTORE_POOL><DATASTORE><ID>100</ID><NAME>images</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE><FREE_MB>4096</FREE_MB><TEMPLATE><COMPATIBLE_SYS_DS>0</COMPATIBLE_SYS_DS></TEMPLATE></DATASTORE><DATASTORE><ID>0</ID><NAME>system</NAME><TYPE>SYSTEM</TYPE><TM_MAD>ssh</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>`, 0
		default:
			return false, "unexpected " + method, 0x800
		}
	}, func(method string, raw []byte) {
		args = fixtureArgs(t, raw)
		if method == "one.image.update" {
			updatePayload = string(raw)
		}
	})

	res, err := p.CloneVolume(context.Background(), "child", "source", DatastoreSelectionConfig{
		Identifiers:  []string{"100"},
		Policy:       DatastoreSelectionPolicyLeastUsed,
		AllowedTypes: []string{"local"},
		DevPrefix:    "sd",
	})
	require.NoError(t, err)
	require.NotNil(t, res)
	require.NotNil(t, res.ImageID)
	assert.Equal(t, 8, *res.ImageID)
	assert.True(t, imageUpdated.Load(), "clone should reconcile DEV_PREFIX when target StorageClass specifies sd")
	assert.Contains(t, updatePayload, "DEV_PREFIX = &#34;sd&#34;")
}
