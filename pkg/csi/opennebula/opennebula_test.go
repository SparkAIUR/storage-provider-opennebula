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
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOpenNebulaClientProbe(t *testing.T) {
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

	ctx := context.Background()

	if err := client.Probe(ctx); err != nil {
		t.Fatalf("Probe failed: %v", err)
	}
}

func TestNewOpenNebulaHTTPClientSetsFiniteTimeouts(t *testing.T) {
	client := newOpenNebulaHTTPClient()
	require.NotNil(t, client)
	assert.Equal(t, openNebulaHTTPTimeout, client.Timeout)

	transport, ok := client.Transport.(*http.Transport)
	require.True(t, ok)
	assert.NotNil(t, transport.DialContext)
	assert.Equal(t, openNebulaTLSHandshakeTimeout, transport.TLSHandshakeTimeout)
	assert.Equal(t, openNebulaResponseHeaderTimeout, transport.ResponseHeaderTimeout)
	assert.Equal(t, openNebulaIdleConnTimeout, transport.IdleConnTimeout)
	assert.Equal(t, openNebulaExpectContinueTimeout, transport.ExpectContinueTimeout)
	assert.Greater(t, client.Timeout, time.Duration(0))
}

func TestOpenNebulaClientProbeVersions(t *testing.T) {
	for _, tc := range []struct {
		version string
		wantErr bool
	}{
		{version: "7.4.2-1", wantErr: false},
		{version: "7.3.0", wantErr: true},
	} {
		t.Run(tc.version, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/xml")
				_, err := fmt.Fprintf(w, `<?xml version="1.0"?><methodResponse><params><param><value><array><data><value><boolean>1</boolean></value><value><string>%s</string></value><value><int>0</int></value></data></array></value></param></params></methodResponse>`, tc.version)
				require.NoError(t, err)
			}))
			defer server.Close()

			client := NewClient(OpenNebulaConfig{
				Endpoint:    server.URL,
				Credentials: "fixture:fixture",
			})
			require.NotNil(t, client)
			err := client.Probe(context.Background())
			if tc.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "unsupported OpenNebula server version")
			} else {
				require.NoError(t, err)
			}
		})
	}
}
