package opennebula

import (
	"context"
	"errors"
	"fmt"
	"html"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/vm"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestHotplugTransferStates(t *testing.T) {
	for _, state := range []vm.LCMState{vm.Hotplug, vm.HotplugSnapshot, vm.HotplugResize, vm.HotplugSaveas, vm.HotplugPrologPoweroff, vm.HotplugEpilogPoweroff} {
		require.True(t, isActiveHotplugTransferLCMState(state), state.String())
	}
	for _, state := range []vm.LCMState{vm.Running, vm.HotplugNic, vm.Prolog, vm.Epilog, vm.LcmInit, 999} {
		require.False(t, isActiveHotplugTransferLCMState(state))
	}
	for _, state := range []string{"HOTPLUG_PROLOG", "HOTPLUG_EPILOG", "HOTPLUG_EPILOG_POWEROFF", "HOTPLUG_PROLOG_SLAVE", "HOTPLUG_EPILOG_SLAVE"} {
		err := hotplugTransferRefusal(fmt.Errorf("wrong state %s: private detail", state))
		require.NotNil(t, err)
		require.Equal(t, state, err.LCMState)
		require.Equal(t, codes.Unavailable, status.Code(err))
		require.NotContains(t, err.Error(), "private detail")
	}
	require.Nil(t, hotplugTransferRefusal(errors.New("wrong state HOTPLUG_NIC")))
	require.Nil(t, hotplugTransferRefusal(errors.New("wrong state HOTPLUG_EPILOG_FAILURE")))
}

func TestHotplugTransferDeadline(t *testing.T) {
	t.Setenv(config.HotplugActiveTransferMaxTimeoutSecondsVar, "")
	cfg := config.LoadConfiguration()
	require.Equal(t, time.Hour, activeTransferTimeout(WithHotplugTransferConfig(t.Context(), cfg)))
	t.Setenv(config.HotplugActiveTransferMaxTimeoutSecondsVar, "35")
	require.Equal(t, 35*time.Second, activeTransferTimeout(t.Context()))
	cfg.OverrideVal(config.HotplugActiveTransferMaxTimeoutSecondsVar, 40)
	p := &PersistentDiskVolumeProvider{hotplugPolicy: HotplugTimeoutPolicy{BaseTimeout: 10 * time.Second, Per100GiB: 5 * time.Second}}
	for _, op := range []string{"attach", "detach"} {
		wait, state := p.waitForAttachState, "HOTPLUG_PROLOG"
		if op == "detach" {
			wait, state = p.waitForDetachState, "HOTPLUG_EPILOG"
		}
		for _, scenario := range []string{"complete", "caller deadline", "cap", "inactive", "settled", "size floor"} {
			t.Run(op+"/"+scenario, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					ctx := WithHotplugTransferConfig(t.Context(), cfg)
					if scenario == "caller deadline" {
						var cancel context.CancelFunc
						ctx, cancel = context.WithTimeout(ctx, 12*time.Second)
						defer cancel()
					}
					initial := p.ComputeHotplugTimeout(200 << 30)
					if scenario == "size floor" {
						initial = p.ComputeHotplugTimeout(800 << 30)
					}
					start := time.Now()
					err := wait(ctx, initial, time.Second, func(context.Context) (bool, bool, error) {
						if scenario == "complete" && time.Since(start) >= 25*time.Second {
							return op == "attach", true, nil
						}
						if scenario == "inactive" || (scenario == "settled" && time.Since(start) >= 10*time.Second) {
							return op == "detach", false, nil
						}
						return false, false, &HotplugTransferInProgressError{LCMState: state}
					}, nil, "vol", "node")
					elapsed := time.Since(start)
					if scenario == "complete" {
						require.NoError(t, err)
						require.Greater(t, elapsed, initial)
						return
					}
					if scenario == "inactive" || scenario == "settled" {
						require.ErrorAs(t, err, new(*HotplugTimeoutError))
						require.Equal(t, initial, elapsed)
						return
					}
					var transfer *HotplugTransferInProgressError
					require.ErrorAs(t, err, &transfer)
					require.Equal(t, state, transfer.LCMState)
					require.Equal(t, codes.Unavailable, status.Code(err))
					require.ErrorIs(t, err, context.DeadlineExceeded)
					limit := max(initial, 40*time.Second)
					if scenario == "caller deadline" {
						limit = 12 * time.Second
					}
					require.Equal(t, limit, elapsed)
				})
			})
		}
	}
}

func TestHotplugTransferLifecycle(t *testing.T) {
	for _, tc := range []struct {
		name, operation, annotation, prefix, want string
		noSCSI, refused                           bool
	}{
		{name: "PV", operation: "attach", annotation: "pv", prefix: "vd", want: "sd"},
		{name: "claim", operation: "attach", annotation: "claim", want: "sd"},
		{name: "retry bus changed", operation: "attach", annotation: "pv", prefix: "vd", want: "sd"},
		{name: "merge revoked", operation: "attach", annotation: "pv", prefix: "vd", want: "sd"},
		{name: "partial migration", operation: "attach", annotation: "pv", prefix: "vd", want: "sd"},
		{name: "legacy", operation: "attach", prefix: "vd", want: "vd"},
		{name: "strict", operation: "attach", annotation: "pv", prefix: "vd", noSCSI: true},
		{name: "attach refused", operation: "attach", prefix: "vd", refused: true},
		{name: "detach refused", operation: "detach", refused: true},
		{name: "detach epilog", operation: "detach"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var attached, updated atomic.Bool
			var rpcCount, polls atomic.Int32
			var payload atomic.Value
			attached.Store(tc.operation == "detach")
			p := lifecycleFixture(t, func(method string) (bool, string, int) {
				switch method {
				case "one.vmpool.info", "one.vmpool.infoextended":
					return true, `<VM_POOL><VM><ID>11</ID><NAME>node-a</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE/></VM></VM_POOL>`, 0
				case "one.imagepool.info":
					return true, `<IMAGE_POOL><IMAGE><ID>7</ID><NAME>vol-7</NAME></IMAGE></IMAGE_POOL>`, 0
				case "one.datastorepool.info":
					return true, `<DATASTORE_POOL><DATASTORE><ID>100</ID><NAME>images</NAME><TYPE>IMAGE</TYPE><DS_MAD>fs</DS_MAD><TM_MAD>local</TM_MAD><STATE>0</STATE></DATASTORE><DATASTORE><ID>0</ID><NAME>system</NAME><TYPE>SYSTEM</TYPE><TM_MAD>ssh</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>`, 0
				case "one.image.info":
					state, running, vms, prefix := 1, 0, "", "vd"
					if attached.Load() {
						state, running, vms = 8, 1, "<ID>11</ID>"
					}
					if updated.Load() {
						prefix = "sd"
					}
					return true, fmt.Sprintf(`<IMAGE><ID>7</ID><NAME>vol-7</NAME><STATE>%d</STATE><SIZE>128</SIZE><PERSISTENT>1</PERSISTENT><DATASTORE_ID>100</DATASTORE_ID><RUNNING_VMS>%d</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS>%s</VMS><TEMPLATE><DEV_PREFIX>%s</DEV_PREFIX></TEMPLATE></IMAGE>`, state, running, vms, prefix), 0
				case "one.vm.info":
					lcm, bus, disk := vm.Running, "<SD_DISK_BUS>scsi</SD_DISK_BUS>", ""
					if tc.noSCSI || (tc.name == "retry bus changed" && rpcCount.Load() > 0) {
						bus = ""
					}
					if tc.operation == "detach" && !attached.Load() && polls.Add(1) == 1 {
						lcm = vm.HotplugEpilogPoweroff
					}
					if attached.Load() {
						prefix := "vd"
						if updated.Load() {
							prefix = "sd"
						}
						disk = fmt.Sprintf(`<DISK><IMAGE_ID>7</IMAGE_ID><DISK_ID>2</DISK_ID><TARGET>%sb</TARGET><SERIAL>onecsi-7</SERIAL><SIZE>128</SIZE><TM_MAD>local</TM_MAD></DISK>`, prefix)
						if tc.operation == "attach" && polls.Add(1) == 1 {
							lcm = vm.HotplugPrologPoweroff
						}
					}
					return true, fmt.Sprintf(`<VM><ID>11</ID><NAME>node-a</NAME><STATE>3</STATE><LCM_STATE>%d</LCM_STATE><TEMPLATE><OS><MACHINE>q35</MACHINE>%s</OS>%s</TEMPLATE><HISTORY_RECORDS><HISTORY><SEQ>0</SEQ><DS_ID>0</DS_ID></HISTORY></HISTORY_RECORDS></VM>`, lcm, bus, disk), 0
				case "one.image.update":
					updated.Store(true)
					return true, "7", 0
				case "one.vm.attach", "one.vm.detach":
					if rpcCount.Add(1) == 1 {
						switch tc.name {
						case "retry bus changed":
							return false, "wrong state HOTPLUG_NIC", 0x800
						case "partial migration":
							return false, "attach refused", 0x800
						}
					}
					if tc.refused {
						return false, "wrong state HOTPLUG_EPILOG_POWEROFF: private detail", 0x800
					}
					attached.Store(method == "one.vm.attach")
					return true, "11", 0
				}
				return false, "unexpected " + method, 0x800
			}, func(method string, raw []byte) {
				if method == "one.vm.attach" {
					payload.Store(html.UnescapeString(string(raw)))
				}
			})
			p.SetDiskBusPolicy(DiskBusPolicy{Q35SCSIGuardMode: Q35SCSIGuardModeStrict})
			ann := map[string]string{MigrateDevPrefixAnnotation: "sd"}
			ctx := t.Context()
			switch tc.annotation {
			case "pv":
				ctx = WithDevPrefixMigration(ctx, "vol-7", ann, nil)
			case "claim":
				ctx = WithDevPrefixMigration(ctx, "vol-7", nil, ann)
			default:
				ctx = WithDevPrefixMigration(ctx, "different-volume", ann, nil)
			}
			if tc.name == "merge revoked" {
				ctx = WithAttachAuthorization(ctx, func(context.Context, *HostArtifactAttachmentTarget) error {
					if updated.Load() {
						return status.Error(codes.Unavailable, "grant revoked")
					}
					return nil
				})
			}
			var err error
			if tc.operation == "detach" {
				err = p.DetachVolume(ctx, "vol-7", "node-a")
			} else {
				err = p.AttachVolume(ctx, "vol-7", "node-a", false, map[string]string{"devPrefix": tc.prefix, "virtioBLKQueues": "4", MigrateDevPrefixAnnotation: "sd"})
			}
			require.False(t, p.DiskBusPolicy().VirtioSCSIMigrationOverride)
			require.Equal(t, tc.want == "sd", updated.Load())
			switch tc.name {
			case "retry bus changed":
				require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
				require.EqualValues(t, 1, rpcCount.Load())
				return
			case "merge revoked":
				require.ErrorContains(t, err, "grant revoked")
				require.Zero(t, rpcCount.Load())
				return
			case "partial migration":
				require.Error(t, err)
				require.NoError(t, p.AttachVolume(ctx, "vol-7", "node-a", false, map[string]string{"devPrefix": "vd"}))
				require.EqualValues(t, 2, rpcCount.Load())
				require.Contains(t, payload.Load().(string), "DEV_PREFIX=\"sd\"")
				return
			}
			if tc.noSCSI {
				require.Equal(t, codes.FailedPrecondition, status.Code(err))
				require.Zero(t, rpcCount.Load())
				return
			}
			require.EqualValues(t, 1, rpcCount.Load(), "%v", err)
			if tc.refused {
				require.ErrorAs(t, err, new(*HotplugTransferInProgressError))
				require.Equal(t, codes.Unavailable, status.Code(err))
				require.NotContains(t, err.Error(), "private detail")
				return
			}
			require.NoError(t, err)
			require.GreaterOrEqual(t, polls.Load(), int32(2))
			if tc.operation == "detach" {
				return
			}
			require.Contains(t, payload.Load(), `DEV_PREFIX="`+tc.want+`"`)
			if tc.want == "sd" {
				require.NotContains(t, payload.Load(), "VIRTIO_BLK_QUEUES")
			}
		})
	}
}

func TestHotplugTransferDiagnosis(t *testing.T) {
	for _, state := range []vm.LCMState{vm.Hotplug, vm.HotplugPrologPoweroff, vm.HotplugEpilogPoweroff, vm.HotplugResize} {
		now := time.Now()
		old := hotplugObservation("node", now.Add(-10*time.Minute), "same")
		old.LCMStateRaw = int(state)
		old.DiskAttachFlag = "YES"
		current := old
		current.LastObservedAt = now
		d, _ := ClassifyHotplugObservation(current, &old, HotplugDiagnosisConfig{})
		require.Equal(t, HotplugClassificationProgressing, d.Classification, state.String())
	}
}
