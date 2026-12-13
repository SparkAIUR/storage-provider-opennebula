package opennebula

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/vm"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
)

const MigrateDevPrefixAnnotation = "storage-provider.opennebula.sparkaiur.io/migrate-dev-prefix"

type migrateDevPrefixKey struct{}

// WithDevPrefixMigration scopes a verified Kubernetes opt-in to one volume.
// CSI volume attributes alone cannot authorize an image template update.
func WithDevPrefixMigration(ctx context.Context, volume string, pv, claim map[string]string) context.Context {
	if pv[MigrateDevPrefixAnnotation] == "sd" || claim[MigrateDevPrefixAnnotation] == "sd" {
		return context.WithValue(ctx, migrateDevPrefixKey{}, volume)
	}
	return ctx
}

// DevPrefixMigrationRequested checks the volume handle admitted by the controller.
func DevPrefixMigrationRequested(ctx context.Context, volume string) bool {
	handle, _ := ctx.Value(migrateDevPrefixKey{}).(string)
	return volume != "" && handle == volume
}

type transferTimeoutKey struct{}

// WithHotplugTransferConfig propagates the driver's configured timeout to provider calls.
func WithHotplugTransferConfig(ctx context.Context, cfg config.CSIPluginConfig) context.Context {
	seconds, ok := cfg.GetInt(config.HotplugActiveTransferMaxTimeoutSecondsVar)
	if !ok {
		return ctx
	}
	return context.WithValue(ctx, transferTimeoutKey{}, seconds)
}

func activeTransferTimeout(ctx context.Context) time.Duration {
	seconds, ok := ctx.Value(transferTimeoutKey{}).(int)
	if !ok {
		// Background and direct provider callers may have no CSI request context.
		seconds, _ = strconv.Atoi(os.Getenv(config.HotplugActiveTransferMaxTimeoutSecondsVar))
	}
	if seconds <= 0 || int64(seconds) > math.MaxInt64/int64(time.Second) {
		seconds = config.DefaultHotplugActiveTransferMaxTimeoutSeconds
	}
	return time.Duration(seconds) * time.Second
}

// HotplugTransferInProgressError reports a busy disk transfer without treating
// intermediate image ownership or stale VM errors as evidence of a conflict.
type HotplugTransferInProgressError struct {
	LCMState string
	Cause    error
}

func (e *HotplugTransferInProgressError) Error() string {
	return fmt.Sprintf("OpenNebula hotplug transfer in progress (%s), retry later", e.LCMState)
}
func (e *HotplugTransferInProgressError) Unwrap() error { return e.Cause }
func (e *HotplugTransferInProgressError) GRPCStatus() *status.Status {
	return providerStatus(codes.Unavailable, e.Error(), "hotplug_transfer_in_progress")
}

func isActiveHotplugTransferLCMState(state vm.LCMState) bool {
	switch state {
	case vm.Hotplug, vm.HotplugSnapshot, vm.HotplugResize, vm.HotplugSaveas,
		vm.HotplugSaveasPoweroff, vm.HotplugSaveasSuspended, vm.HotplugSaveasUndeployed, vm.HotplugSaveasStopped,
		vm.HotplugPrologPoweroff, vm.HotplugEpilogPoweroff:
		return true
	}
	return false
}

// Check the allowlisted raw state first. GoCA's State validation predates
// HotplugResize and some save-as variants defined in the same SDK.
func hotplugReady(info *vm.VM) (bool, error) {
	state := vm.LCMState(info.LCMStateRaw)
	if isActiveHotplugTransferLCMState(state) {
		return false, &HotplugTransferInProgressError{LCMState: state.String()}
	}
	_, lcm, err := info.State()
	if err != nil {
		return false, fmt.Errorf("failed to get VM state: %w", err)
	}
	return lcm == vm.Running, nil
}

// Plain prolog/epilog and slave variants have no separate numeric constants
// in the pinned GoCA SDK. Only accept explicit wrong-state replies.
var transferRefusalPattern = regexp.MustCompile(`(?i)\bwrong state (HOTPLUG_(?:PROLOG|EPILOG)(?:_POWEROFF|_SLAVE)?)\b`)

func hotplugTransferRefusal(err error) *HotplugTransferInProgressError {
	if err == nil {
		return nil
	}
	match := transferRefusalPattern.FindStringSubmatch(err.Error())
	if match == nil {
		return nil
	}
	return &HotplugTransferInProgressError{LCMState: strings.ToUpper(match[1]), Cause: err}
}

type hotplugPoll struct {
	ctx     context.Context
	cancel  context.CancelFunc
	start   time.Time
	timeout time.Duration
	nextLog time.Time
}

func newHotplugPoll(parent context.Context, timeout time.Duration) *hotplugPoll {
	start := time.Now()
	ctx, cancel := context.WithDeadline(parent, start.Add(timeout))
	return &hotplugPoll{ctx: ctx, cancel: cancel, start: start, timeout: timeout, nextLog: start.Add(time.Minute)}
}

func (p *hotplugPoll) close() { p.cancel() }

// observe keeps polling while the pinned VM reports a transfer. Only the
// observation is repeated here, never the mutation or its authorization.
// The size-scaled initial timeout is a floor. Both deadlines start at the
// original poll start, so an ongoing copy cannot renew its budget forever.
func (p *hotplugPoll) observe(parent context.Context, ticks <-chan time.Time, observe func(context.Context) (bool, bool, error), operation, volume, node string) (bool, bool, error) {
	var active *HotplugTransferInProgressError
	for {
		if p.ctx.Err() == nil {
			attached, ready, err := observe(p.ctx)
			var current *HotplugTransferInProgressError
			if errors.As(err, &current) {
				active = current
			} else if p.ctx.Err() == nil || active == nil {
				return attached, ready, err
			}
		}
		if active == nil {
			return false, false, p.ctx.Err()
		}
		if p.ctx.Err() != nil {
			limit := activeTransferTimeout(parent)
			if parent.Err() != nil || limit <= p.timeout || !time.Now().Before(p.start.Add(limit)) {
				return false, false, &HotplugTransferInProgressError{LCMState: active.LCMState, Cause: p.ctx.Err()}
			}
			p.cancel()
			p.timeout = limit
			p.ctx, p.cancel = context.WithDeadline(parent, p.start.Add(limit))
			p.nextLog = time.Time{}
		}
		if now := time.Now(); !now.Before(p.nextLog) {
			klog.InfoS("Waiting for active OpenNebula hotplug transfer",
				"operation", operation, "volume", volume, "node", node,
				"lcmState", active.LCMState, "elapsed", now.Sub(p.start), "timeout", p.timeout)
			p.nextLog = now.Add(time.Minute)
		}
		select {
		case <-p.ctx.Done():
		case <-ticks:
		}
	}
}
