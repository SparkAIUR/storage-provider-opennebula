package driver

import "testing"

// admittedProviderPatch is the one.system.version reply served by the Ceph
// replacement fixtures. The suite runs on OpenNebula 7.4.0 by default and
// TestCephReplacementPathsOnOpenNebula742 repeats the version-pinned scenarios
// on 7.4.2. Driver tests are sequential, so the rerun can swap this value.
var admittedProviderPatch = "7.4.0"

// deniedProviderPatches maps replacement-attach retry modes to provider
// versions that must be denied before any attach is sent, whichever admitted
// patch the rest of the scenario uses.
var deniedProviderPatches = map[string]string{
	"other-version":               "7.4.1",
	"other-version-next-patch":    "7.4.3",
	"other-version-vendor-suffix": "7.4.2-ee",
	"other-version-padded":        "7.4.2 ",
}

// replacementRetryRerunModes limits TestControllerPublishReplacementAttachRetry
// to the named modes. Nil runs the whole matrix, which is the 7.4.0 default.
var replacementRetryRerunModes map[string]bool

// The second admitted patch repeats one mode from each family of the retry
// matrix: marker readback after a lost reply, prepared and armed restarts,
// abandoned attempts with their detach receipts, retired sources, distinct
// replacement VMs, orphan cleanup, the refusals that must not attach, and every
// denied version. The whole matrix stays on 7.4.0, where it also guards the
// shared logic behind the version gate.
var replacementRetryModesOn742 = []string{
	"lost-reply", "foreign-marker", "duplicate-marker", "external-disk", "unknown", "final-refusal",
	"prepared-outage", "armed-outage", "armed-lost-ack", "competing-arm",
	"prepared-abandoned", "prepared-abandoned-destination", "prepared-abandoned-waiting-distinct-vm",
	"prepared-abandoned-retired-pinned-distinct-vm", "prepared-abandoned-retired-without-va",
	"distinct-vm", "distinct-vm-lost-reply", "distinct-vm-inflight", "distinct-vm-original-gone-at-admission",
	"distinct-vm-still-owned", "distinct-vm-marker-mismatch",
	"same-vm-abandoned-replay", "same-vm-abandoned-replay-wire-retired",
	"distinct-vm-abandoned", "distinct-vm-abandoned-replay", "distinct-vm-abandoned-replay-wire-retired",
	"distinct-vm-abandoned-replay-detach-lag-retry", "distinct-vm-abandoned-detach-reply",
	"distinct-vm-orphan", "distinct-vm-orphan-wire-retired", "distinct-vm-orphan-republish",
	"other-version", "other-version-next-patch", "other-version-vendor-suffix", "other-version-padded",
}

// These are the scenarios whose outcome depends on the version-pinned Ceph
// replacement attach, marker readback, release and stale-attachment checks:
// each one fails on a 7.4.2 provider when only 7.4.0 is admitted. They keep
// their own positive and negative assertions; only the provider version changes.
func TestCephReplacementPathsOnOpenNebula742(t *testing.T) {
	previousPatch, previousModes := admittedProviderPatch, replacementRetryRerunModes
	admittedProviderPatch = "7.4.2"
	replacementRetryRerunModes = make(map[string]bool, len(replacementRetryModesOn742))
	for _, mode := range replacementRetryModesOn742 {
		replacementRetryRerunModes[mode] = true
	}
	t.Cleanup(func() { admittedProviderPatch, replacementRetryRerunModes = previousPatch, previousModes })
	for _, scenario := range []struct {
		name string
		run  func(*testing.T)
	}{
		{"PublishAndStagePreserveRetainedNodeUIDUntilFreshAttach", TestPublishAndStagePreserveRetainedNodeUIDUntilFreshAttach},
		{"CephStaticPublishStageAndRebindRetainThenReconcile", TestCephStaticPublishStageAndRebindRetainThenReconcile},
		{"ControllerPublishReplacementAttachRetry", TestControllerPublishReplacementAttachRetry},
		{"RecreatedNodeConvergesOldVolumeAttachment", TestRecreatedNodeConvergesOldVolumeAttachment},
		{"ControllerMarkedReplacementWithRenewedDemand", TestControllerMarkedReplacementWithRenewedDemand},
	} {
		t.Run(scenario.name, scenario.run)
	}
}
