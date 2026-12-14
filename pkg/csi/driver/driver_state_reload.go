package driver

import (
	"context"
	"fmt"
)

func (d *Driver) reloadLeaderState(ctx context.Context) error {
	if d == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if d.volumeHistory != nil {
		if err := d.volumeHistory.LoadFromConfigMap(ctx); err != nil {
			return fmt.Errorf("reload volume history state on leadership start: %w", err)
		}
	}
	if d.volumeRepairState != nil {
		if err := d.volumeRepairState.LoadFromConfigMap(ctx); err != nil {
			return fmt.Errorf("reload volume repair state on leadership start: %w", err)
		}
	}
	if d.volumeRecoveryControl != nil {
		if err := d.volumeRecoveryControl.LoadFromConfigMap(ctx); err != nil {
			return fmt.Errorf("reload volume recovery control state on leadership start: %w", err)
		}
	}
	if d.volumeQuarantine != nil {
		if err := d.volumeQuarantine.LoadFromConfigMap(ctx); err != nil {
			return fmt.Errorf("reload volume quarantine state on leadership start: %w", err)
		}
	}
	if d.hostArtifactQuarantine != nil {
		if err := d.hostArtifactQuarantine.LoadFromConfigMap(ctx); err != nil {
			return fmt.Errorf("reload host artifact quarantine state on leadership start: %w", err)
		}
	}
	if d.stickyAttachments != nil {
		if err := d.stickyAttachments.LoadFromConfigMap(ctx); err != nil {
			return fmt.Errorf("reload sticky attachment state on leadership start: %w", err)
		}
	}

	if d.adaptiveTimeouts != nil {
		if err := d.loadAdaptiveTimeoutObservations(ctx); err != nil {
			return fmt.Errorf("reload adaptive timeout observations on leadership start: %w", err)
		}
	}
	if d.hotplugGuard != nil {
		return d.loadHotplugGuardState(ctx)
	}
	return nil
}
