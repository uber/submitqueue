// Copyright (c) 2025 Uber Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/fake"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"go.uber.org/zap/zaptest"

	phttp "github.com/uber/submitqueue/platform/http"
)

func TestNewProfiles_RequiresAzureDevOpsWorkloadIdentity(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "projected-token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("service-account-token"), 0o600))
	env := map[string]string{
		"AZURE_DEVOPS_TENANT_ID":     "11111111-1111-1111-1111-111111111111",
		"AZURE_DEVOPS_CLIENT_ID":     "22222222-2222-2222-2222-222222222222",
		"AZURE_FEDERATED_TOKEN_FILE": tokenFile,
	}
	for key, value := range env {
		t.Setenv(key, value)
	}
	cfg, err := loadProfilesConfig(writeProfiles(t, `
queues:
  - name: release
    buildRunner:
      type: azuredevops
      baseUrl: https://dev.azure.com/org/project
      pipeline: "31"
`))
	require.NoError(t, err)
	logger := zaptest.NewLogger(t)
	_, err = newProfiles(t.Context(), logger, tally.NoopScope, nil, nil, tangoDeps{}, cfg)
	require.NoError(t, err)
	for key := range env {
		t.Run("missing "+key, func(t *testing.T) {
			t.Setenv(key, "")
			_, err := newProfiles(t.Context(), logger, tally.NoopScope, nil, nil, tangoDeps{}, cfg)
			require.Error(t, err)
		})
	}
}

func TestAzureDevOpsAuthTransportUsesBearerToken(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		calls.Add(1)
		assert.Equal(t, "Bearer fake_token", req.Header.Get("Authorization"))
		assert.Equal(t, "/org/project/_apis/build/builds/42", req.URL.Path)
		fmt.Fprint(w, `{"id":42}`)
	}))
	t.Cleanup(server.Close)

	client, err := phttp.NewClient(server.URL + "/org/project")
	require.NoError(t, err)
	credential := &fake.TokenCredential{}
	client.Transport = &azureDevOpsAuthTransport{next: client.Transport, credential: credential}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "/_apis/build/builds/42", nil)
	require.NoError(t, err)
	resp, err := client.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Empty(t, req.Header.Get("Authorization"))

	credential.SetError(errors.New("token unavailable"))
	_, err = client.Do(req)
	require.Error(t, err)
	assert.EqualValues(t, 1, calls.Load())
}
