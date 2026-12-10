package config

import (
	"os"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"
)

func useEmptyConfigFile(t *testing.T) {
	t.Helper()
	t.Chdir(t.TempDir())
	require.NoError(t, os.WriteFile("opennebula-csi-config.yaml", []byte("{}\n"), 0600))
}

func TestGetStringSliceParsesCSVValues(t *testing.T) {
	cfg := LoadConfiguration()
	cfg.OverrideVal(DefaultDatastoresVar, "100, 101 ,default")

	values, ok := cfg.GetStringSlice(DefaultDatastoresVar)
	require.True(t, ok)
	assert.Equal(t, []string{"100", "101", "default"}, values)
}

func TestDatastoreEnvAliasFallthrough(t *testing.T) {
	const (
		idsAlias    = "FIXTURE_CENSUS_IDS"
		typesAlias  = "FIXTURE_CENSUS_TYPES"
		policyAlias = "FIXTURE_CENSUS_POLICY"
	)
	for _, tc := range []struct {
		name, file, policy string
		present            bool
		ids, types         []string
	}{
		{name: "absent optional keys preserve shared settings", policy: "ordered", ids: []string{"100"}, types: []string{"local"}},
		{name: "empty keys use file settings", present: true, policy: "autopilot", ids: []string{"200"}, types: []string{"ceph"},
			file: "ONE_CSI_DEFAULT_DATASTORES: [200]\nONE_CSI_ALLOWED_DATASTORE_TYPES: ceph\nONE_CSI_DATASTORE_SELECTION_POLICY: autopilot\n"},
		{name: "empty keys use built-in settings", present: true, policy: "least-used", types: []string{"local", "ceph", "cephfs"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			contents := tc.file
			if contents == "" {
				contents = "{}\n"
			}
			t.Chdir(t.TempDir())
			require.NoError(t, os.WriteFile("opennebula-csi-config.yaml", []byte(contents), 0600))
			t.Setenv(DefaultDatastoresVar, "100")
			t.Setenv(AllowedDatastoreTypesVar, "local")
			t.Setenv(DatastorePolicyVar, "ordered")
			for _, key := range []string{idsAlias, typesAlias, policyAlias} {
				t.Setenv(key, "")
				if !tc.present {
					require.NoError(t, os.Unsetenv(key))
				}
			}
			shared := LoadConfiguration()
			census, err := shared.WithDatastoreEnvAliases(idsAlias, typesAlias, policyAlias)
			require.NoError(t, err)
			ids, _ := census.GetStringSlice(DefaultDatastoresVar)
			types, _ := census.GetStringSlice(AllowedDatastoreTypesVar)
			policy, _ := census.GetString(DatastorePolicyVar)
			require.Equal(t, tc.ids, ids)
			require.Equal(t, tc.types, types)
			require.Equal(t, tc.policy, policy)
			ids, _ = shared.GetStringSlice(DefaultDatastoresVar)
			types, _ = shared.GetStringSlice(AllowedDatastoreTypesVar)
			policy, _ = shared.GetString(DatastorePolicyVar)
			require.Equal(t, []string{"100"}, ids)
			require.Equal(t, []string{"local"}, types)
			require.Equal(t, "ordered", policy)
		})
	}
}

func TestNodeExpandDefaults(t *testing.T) {
	useEmptyConfigFile(t)
	t.Setenv(NodeExpandVerifyTimeoutSecondsVar, "")
	t.Setenv(NodeExpandRetryIntervalSecondsVar, "")
	t.Setenv(NodeExpandSizeToleranceBytesVar, "")
	cfg := LoadConfiguration()

	verifyTimeout, ok := cfg.GetInt(NodeExpandVerifyTimeoutSecondsVar)
	require.True(t, ok)
	assert.Equal(t, 120, verifyTimeout)

	retryInterval, ok := cfg.GetInt(NodeExpandRetryIntervalSecondsVar)
	require.True(t, ok)
	assert.Equal(t, 2, retryInterval)

	sizeToleranceBytes, ok := cfg.GetInt(NodeExpandSizeToleranceBytesVar)
	require.True(t, ok)
	assert.Equal(t, 134217728, sizeToleranceBytes)
}

func TestNodeExpandOverrides(t *testing.T) {
	cfg := LoadConfiguration()
	cfg.OverrideVal(NodeExpandVerifyTimeoutSecondsVar, 30)
	cfg.OverrideVal(NodeExpandRetryIntervalSecondsVar, 5)
	cfg.OverrideVal(NodeExpandSizeToleranceBytesVar, 67108864)

	verifyTimeout, ok := cfg.GetInt(NodeExpandVerifyTimeoutSecondsVar)
	require.True(t, ok)
	assert.Equal(t, 30, verifyTimeout)

	retryInterval, ok := cfg.GetInt(NodeExpandRetryIntervalSecondsVar)
	require.True(t, ok)
	assert.Equal(t, 5, retryInterval)

	sizeToleranceBytes, ok := cfg.GetInt(NodeExpandSizeToleranceBytesVar)
	require.True(t, ok)
	assert.Equal(t, 67108864, sizeToleranceBytes)
}

func TestApplyKubeAPIClientRateLimit(t *testing.T) {
	cfg := LoadConfiguration()
	cfg.OverrideVal(KubeAPIQPSVar, 50)
	cfg.OverrideVal(KubeAPIBurstVar, 100)
	restConfig := &rest.Config{}

	ApplyKubeAPIClientRateLimit(restConfig, cfg)

	assert.Equal(t, float32(50), restConfig.QPS)
	assert.Equal(t, 100, restConfig.Burst)
}

func TestCephBridgeIdentityConfigurationIsEmptyByDefault(t *testing.T) {
	useEmptyConfigFile(t)
	t.Setenv(CephBridgeIdentitiesVar, "")
	cfg := LoadConfiguration()
	raw, ok := cfg.GetString(CephBridgeIdentitiesVar)
	require.True(t, ok)
	require.Empty(t, raw)
	t.Setenv(CephBridgeIdentitiesVar, `{"version":1,"datastores":[]}`)
	raw, ok = cfg.GetString(CephBridgeIdentitiesVar)
	require.True(t, ok)
	require.Equal(t, `{"version":1,"datastores":[]}`, raw)
}

func TestDefaultFeatureGatesAndHotplugTimeoutAligned(t *testing.T) {
	useEmptyConfigFile(t)
	t.Setenv(FeatureGatesVar, "")
	t.Setenv(VMHotplugTimeoutVar, "")
	cfg := LoadConfiguration()

	gates, ok := cfg.GetString(FeatureGatesVar)
	require.True(t, ok)
	assert.Contains(t, gates, "detachedDiskExpansion=false")

	timeout, ok := cfg.GetInt(VMHotplugTimeoutVar)
	require.True(t, ok)
	assert.Equal(t, 120, timeout)
}

func TestConfigConcurrentReadWrite(t *testing.T) {
	cfg := LoadConfiguration()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				if idx%2 == 0 {
					cfg.OverrideVal(VMHotplugTimeoutVar, 120+j)
					cfg.OverrideVal(DefaultDatastoresVar, "100,101")
				} else {
					_, _ = cfg.GetInt(VMHotplugTimeoutVar)
					_, _ = cfg.GetStringSlice(DefaultDatastoresVar)
					_, _ = cfg.GetBool(LastNodePreferenceEnabledVar)
					_, _ = cfg.GetString(DatastorePolicyVar)
				}
			}
		}(i)
	}
	wg.Wait()
}
