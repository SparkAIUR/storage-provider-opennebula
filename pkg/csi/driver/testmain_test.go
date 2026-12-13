package driver

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	// Isolate unit tests from ambient Kubernetes pod service-account mounts (e.g. ARC runners).
	serviceAccountNamespacePath = ""
	os.Exit(m.Run())
}

func TestNamespaceFromServiceAccountReadsCustomPath(t *testing.T) {
	orig := serviceAccountNamespacePath
	t.Cleanup(func() {
		serviceAccountNamespacePath = orig
	})

	nsFile := filepath.Join(t.TempDir(), "namespace")
	require.NoError(t, os.WriteFile(nsFile, []byte("custom-ns\n"), 0o600))
	serviceAccountNamespacePath = nsFile

	assert.Equal(t, "custom-ns", namespaceFromServiceAccount())
}
