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
	"fmt"
	"net/http"
	"os"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"

	phttp "github.com/uber/submitqueue/platform/http"
)

const azureDevOpsScope = "499b84ac-1321-427f-aa17-267ca6975798/.default"

func newAzureDevOpsHTTPClient(cfg buildRunnerConfig) (*http.Client, error) {
	client, err := phttp.NewClient(cfg.BaseURL)
	if err != nil {
		return nil, fmt.Errorf("invalid baseUrl: %w", err)
	}
	transport := &azureDevOpsAuthTransport{next: client.Transport}
	if cfg.TokenEnv != "" {
		token, ok := tokenFrom(cfg.TokenEnv)
		if !ok {
			return nil, fmt.Errorf("missing PAT in %s", cfg.TokenEnv)
		}
		transport.pat = token
	} else {
		tenantID := os.Getenv("AZURE_DEVOPS_TENANT_ID")
		clientID := os.Getenv("AZURE_DEVOPS_CLIENT_ID")
		tokenFile := os.Getenv("AZURE_FEDERATED_TOKEN_FILE")
		if tenantID == "" || clientID == "" || tokenFile == "" {
			return nil, fmt.Errorf("Entra workload identity requires AZURE_DEVOPS_TENANT_ID, AZURE_DEVOPS_CLIENT_ID, and AZURE_FEDERATED_TOKEN_FILE")
		}
		credential, err := azidentity.NewWorkloadIdentityCredential(&azidentity.WorkloadIdentityCredentialOptions{
			TenantID:      tenantID,
			ClientID:      clientID,
			TokenFilePath: tokenFile,
		})
		if err != nil {
			return nil, fmt.Errorf("initialize Entra workload identity: %w", err)
		}
		transport.credential = credential
	}
	client.Transport = transport
	client.Timeout = timeoutOr(cfg.Timeout, defaultHTTPTimeout)
	// Azure can redirect an unauthenticated API call to its sign-in page.
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return client, nil
}

type azureDevOpsAuthTransport struct {
	next       http.RoundTripper
	pat        string
	credential azcore.TokenCredential
}

func (t *azureDevOpsAuthTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	request := req.Clone(req.Context())
	if t.credential == nil {
		request.SetBasicAuth("", t.pat)
	} else {
		token, err := t.credential.GetToken(req.Context(), policy.TokenRequestOptions{Scopes: []string{azureDevOpsScope}})
		if err != nil {
			if req.Body != nil {
				req.Body.Close()
			}
			return nil, fmt.Errorf("acquire Azure DevOps access token: %w", err)
		}
		request.Header.Set("Authorization", "Bearer "+token.Token)
	}
	return t.next.RoundTrip(request)
}
