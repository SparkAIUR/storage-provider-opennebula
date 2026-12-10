package driver

import (
	"os"
	"testing"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAdaptiveTimeoutSourceIDUsesValidConfigMapDataKeys(t *testing.T) {
	assert.Equal(t, "", (*Driver)(nil).adaptiveTimeoutSourceID())
	assert.Equal(t, "controller", (&Driver{}).adaptiveTimeoutSourceID())
	assert.Equal(t, "node.hplbravow02", (&Driver{nodeID: "hplbravow02"}).adaptiveTimeoutSourceID())
	assert.Equal(t, "node.node_a_1", (&Driver{nodeID: "node/a:1"}).adaptiveTimeoutSourceID())
	assert.Equal(t, "___", sanitizeConfigMapDataKey(":::"))
}

func TestNewDriverLoadsFeatureGatesFromConfig(t *testing.T) {
	cfg := config.LoadConfiguration()
	cfg.OverrideVal(config.FeatureGatesVar, "detachedDiskExpansion=false,cephfsExpansion=false,cephfsPersistentRecovery=true")

	d := NewDriver(&DriverOptions{
		NodeID:             "node-a",
		DriverName:         DefaultDriverName,
		GRPCServerEndpoint: DefaultGRPCServerEndpoint,
		PluginConfig:       cfg,
	})

	assert.Equal(t, "node-a", d.nodeID)
	assert.False(t, d.featureGates.DetachedDiskExpansion)
	assert.False(t, d.featureGates.CephFSExpansion)
	assert.True(t, d.featureGates.CephFSPersistentRecovery)
	assert.NotNil(t, d.operationLocks)
	assert.NotNil(t, d.hotplugGuard)
}

func TestLoadHotplugTimeoutPolicyUsesLegacyFallbackAndBounds(t *testing.T) {
	cfg := config.LoadConfiguration()
	cfg.OverrideVal(config.VMHotplugTimeoutBaseVar, 0)
	cfg.OverrideVal(config.VMHotplugTimeoutVar, 150)
	cfg.OverrideVal(config.VMHotplugTimeoutPer100GiVar, -1)
	cfg.OverrideVal(config.VMHotplugTimeoutMaxVar, 60)

	policy := loadHotplugTimeoutPolicy(cfg)

	assert.Equal(t, 150, int(policy.BaseTimeout.Seconds()))
	assert.Equal(t, 60, int(policy.Per100GiB.Seconds()))
	assert.Equal(t, 150, int(policy.MaxTimeout.Seconds()))
	assert.Equal(t, 1, int(policy.PollInterval.Seconds()))
}

// The expected values are the documented defaults of ONE_CSI_FEATURE_GATES
// (README "Feature gates"; localRWOAutoProtection is documented as false),
// resolved through the same configuration entry point the driver uses. The
// full-struct comparison rejects a misspelled, missing, or later-overridden
// gate in the default string, which a substring check over the raw value
// would accept.
func TestNewDriverResolvesDocumentedFeatureGateDefaults(t *testing.T) {
	t.Chdir(t.TempDir())
	require.NoError(t, os.WriteFile("opennebula-csi-config.yaml", []byte("{}\n"), 0600))
	if previous, ok := os.LookupEnv(config.FeatureGatesVar); ok {
		require.NoError(t, os.Unsetenv(config.FeatureGatesVar))
		t.Cleanup(func() { _ = os.Setenv(config.FeatureGatesVar, previous) })
	}
	cfg := config.LoadConfiguration()

	d := NewDriver(&DriverOptions{
		NodeID:             "node-a",
		DriverName:         DefaultDriverName,
		GRPCServerEndpoint: DefaultGRPCServerEndpoint,
		PluginConfig:       cfg,
	})

	require.Equal(t, FeatureGates{
		CompatibilityAwareSelection: true,
		DetachedDiskExpansion:       false,
		CephFSExpansion:             true,
		CephFSSnapshots:             false,
		CephFSClones:                false,
		CephFSSelfHealing:           false,
		CephFSPersistentRecovery:    true,
		CephFSKernelMounts:          false,
		LocalRWOStaleMountRecovery:  false,
		LocalRWOAutoProtection:      false,
		TopologyAccessibility:       true,
	}, d.featureGates)
}
