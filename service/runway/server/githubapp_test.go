// Copyright (c) 2026 Uber Technologies, Inc.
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
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/uber/submitqueue/service/githubauth"
)

func TestLoadMergeConfig_GitHubApp(t *testing.T) {
	cfg, err := loadMergeConfig(writeConfig(t, `
defaults:
  merger: {type: noop}
queues:
  - name: git
    merger:
      type: git
      remoteUrl: https://github.com/o/r.git
      checkoutPath: /var/checkouts/r
      githubApp: {appId: Iv23li, installationId: 7, privateKeyEnv: SQ_APP_KEY}
  - name: api
    merger:
      type: github
      owner: o
      repo: r
      githubApp: {appId: Iv23li, installationId: 7, privateKeyEnv: SQ_APP_KEY}
`))
	require.NoError(t, err)

	git := cfg.Queues[0].Merger
	require.NotNil(t, git.GitHubApp)
	assert.Equal(t, githubauth.DefaultAPIBaseURL, git.GitHubApp.APIBaseURL)
	assert.Equal(t, "x-access-token", git.TokenUser)
	assert.True(t, git.needsHTTPCredential())
	assert.NotNil(t, cfg.Queues[1].Merger.GitHubApp)
}

func TestLoadMergeConfig_RejectsBadGitHubApps(t *testing.T) {
	tests := []struct {
		name     string
		contents string
	}{
		{
			name:     "app alongside a token",
			contents: "defaults:\n  merger: {type: git, remoteUrl: https://github.com/o/r.git, checkoutPath: /c, tokenEnv: T, githubApp: {appId: a, installationId: 1, privateKeyEnv: K}}\n",
		},
		{
			name:     "app without a remote to authenticate to",
			contents: "defaults:\n  merger: {type: git, checkoutPath: /c, githubApp: {appId: a, installationId: 1, privateKeyEnv: K}}\n",
		},
		{
			name:     "incomplete app on the github merger",
			contents: "defaults:\n  merger: {type: github, owner: o, repo: r, githubApp: {appId: a, privateKeyEnv: K}}\n",
		},
		{
			name:     "app alongside a token on the github merger",
			contents: "defaults:\n  merger: {type: github, owner: o, repo: r, tokenEnv: T, githubApp: {appId: a, installationId: 1, privateKeyEnv: K}}\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadMergeConfig(writeConfig(t, tt.contents))
			require.Error(t, err)
		})
	}
}

// rotatingTokenSource hands out a new token on every call and counts them.
type rotatingTokenSource struct{ calls atomic.Int64 }

func (r *rotatingTokenSource) Token() (*oauth2.Token, error) {
	return &oauth2.Token{AccessToken: fmt.Sprintf("ghs_%d", r.calls.Add(1))}, nil
}

func appCheckout(t *testing.T) mergerConfig {
	t.Helper()
	checkout := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(checkout, ".git"), 0o755))
	return mergerConfig{
		Type:         mergerTypeGit,
		RemoteURL:    "https://github.com/o/r.git",
		CheckoutPath: checkout,
		TokenUser:    "x-access-token",
		GitHubApp:    &githubauth.AppConfig{AppID: "Iv23li", InstallationID: 7, PrivateKeyEnv: "K"},
	}
}

func readCredential(t *testing.T, cfg mergerConfig) string {
	t.Helper()
	content, err := os.ReadFile(filepath.Join(cfg.CheckoutPath, ".git", credentialFile))
	require.NoError(t, err)
	return string(content)
}

func basicFor(token string) string {
	return base64.StdEncoding.EncodeToString([]byte("x-access-token:" + token))
}

func TestStoreCredential_ReplacesTheToken(t *testing.T) {
	cfg := appCheckout(t)
	source := &rotatingTokenSource{}

	require.NoError(t, storeCredential(cfg, source))
	assert.Contains(t, readCredential(t, cfg), basicFor("ghs_1"))

	require.NoError(t, storeCredential(cfg, source))
	assert.Contains(t, readCredential(t, cfg), basicFor("ghs_2"))
	assert.NotContains(t, readCredential(t, cfg), basicFor("ghs_1"))
}

func TestStoreCredential_RequiresACredential(t *testing.T) {
	assert.Error(t, storeCredential(appCheckout(t), nil))
}

// cachedTokenSource stands in for an installation token source: it hands out
// the same token until told to move on.
type cachedTokenSource struct{ token string }

func (c *cachedTokenSource) Token() (*oauth2.Token, error) {
	return &oauth2.Token{AccessToken: c.token}, nil
}

func TestCheckoutAuth_RewritesTheCredentialOnlyWhenTheTokenChanges(t *testing.T) {
	cfg := appCheckout(t)
	source := &cachedTokenSource{token: "ghs_first"}
	auth := checkoutAuth{cfg: cfg, source: source}
	path := filepath.Join(cfg.CheckoutPath, ".git", credentialFile)

	require.NoError(t, auth.Refresh(context.Background()))
	first, err := os.Stat(path)
	require.NoError(t, err)

	require.NoError(t, auth.Refresh(context.Background()))
	again, err := os.Stat(path)
	require.NoError(t, err)
	assert.True(t, os.SameFile(first, again), "a token the file already holds is not rewritten")

	source.token = "ghs_second"
	require.NoError(t, auth.Refresh(context.Background()))
	assert.Contains(t, readCredential(t, cfg), basicFor("ghs_second"))
}

func TestCheckoutAuth_SurfacesATokenFailure(t *testing.T) {
	cfg := appCheckout(t)
	auth := checkoutAuth{cfg: cfg, source: oauth2.ReuseTokenSource(nil, failingSource{})}
	assert.ErrorContains(t, auth.Refresh(context.Background()), "mint failed")
}

type failingSource struct{}

func (failingSource) Token() (*oauth2.Token, error) { return nil, errors.New("mint failed") }

func TestMergerBuilder_SharesOneSourcePerApp(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	t.Setenv("TEST_RUNWAY_APP_KEY", string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})))

	app := githubauth.AppConfig{AppID: "Iv23li", InstallationID: 7, PrivateKeyEnv: "TEST_RUNWAY_APP_KEY", APIBaseURL: githubauth.DefaultAPIBaseURL}
	b := &mergerBuilder{}
	first, err := b.credential(mergerConfig{Type: mergerTypeGit, GitHubApp: &app})
	require.NoError(t, err)
	again, err := b.credential(mergerConfig{Type: mergerTypeGitHub, GitHubApp: &app})
	require.NoError(t, err)
	assert.True(t, first == again, "targets authenticating as one installation share its token")

	none, err := b.credential(mergerConfig{Type: mergerTypeGit})
	require.NoError(t, err)
	assert.Nil(t, none)
}

func TestMergerBuilder_GitHubAppKeyMustBeSet(t *testing.T) {
	app := githubauth.AppConfig{AppID: "Iv23li", InstallationID: 7, PrivateKeyEnv: "TEST_RUNWAY_APP_KEY_UNSET", APIBaseURL: githubauth.DefaultAPIBaseURL}
	_, err := (&mergerBuilder{}).credential(mergerConfig{Type: mergerTypeGit, GitHubApp: &app})
	assert.ErrorContains(t, err, "TEST_RUNWAY_APP_KEY_UNSET")
}
