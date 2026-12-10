package driver

import (
	"context"

	"k8s.io/klog/v2"
)

func (d *Driver) reloadLeaderState(ctx context.Context) {
	if d == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if d.volumeHistory != nil {
		if err := d.volumeHistory.LoadFromConfigMap(ctx); err != nil {
			klog.V(1).InfoS("Failed to reload volume history state on leadership start", "err", err)
		}
	}
	if d.volumeRepairState != nil {
		if err := d.volumeRepairState.LoadFromConfigMap(ctx); err != nil {
			klog.V(1).InfoS("Failed to reload volume repair state on leadership start", "err", err)
		}
	}
	if d.volumeRecoveryControl != nil {
		if err := d.volumeRecoveryControl.LoadFromConfigMap(ctx); err != nil {
			klog.V(1).InfoS("Failed to reload volume recovery control state on leadership start", "err", err)
		}
	}
	if d.volumeQuarantine != nil {
		if err := d.volumeQuarantine.LoadFromConfigMap(ctx); err != nil {
			klog.V(1).InfoS("Failed to reload volume quarantine state on leadership start", "err", err)
		}
	}
	if d.hostArtifactQuarantine != nil {
		if err := d.hostArtifactQuarantine.LoadFromConfigMap(ctx); err != nil {
			klog.V(1).InfoS("Failed to reload host artifact quarantine state on leadership start", "err", err)
		}
	}
	if d.stickyAttachments != nil {
		if err := d.stickyAttachments.LoadFromConfigMap(ctx); err != nil {
			klog.V(1).InfoS("Failed to reload sticky attachment state on leadership start", "err", err)
		}
	}
	if d.hotplugGuard != nil {
		for node := range d.hotplugGuard.Snapshot() {
			d.hotplugGuard.Clear(node)
		}
		if err := d.loadHotplugGuardState(ctx); err != nil {
			klog.V(1).InfoS("Failed to reload hotplug guard state on leadership start", "err", err)
		}
	}
	if d.adaptiveTimeouts != nil {
		if err := d.loadAdaptiveTimeoutObservations(ctx); err != nil {
			klog.V(1).InfoS("Failed to reload adaptive timeout observations on leadership start", "err", err)
		}
	}
}
