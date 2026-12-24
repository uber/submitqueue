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
	"encoding/pem"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"go.uber.org/zap/zaptest"
	"golang.org/x/oauth2"

	"github.com/uber/submitqueue/service/githubauth"
)

// setAppKey puts a freshly generated GitHub App private key in env.
func setAppKey(t *testing.T, env string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	t.Setenv(env, string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})))
}

func TestLoadProfilesConfig_GitHubApp(t *testing.T) {
	path := writeProfiles(t, `
defaults:
  changeProvider:
    type: github
    github:
      githubApp: {appId: Iv23li, installationId: 7, privateKeyEnv: SQ_APP_KEY}
  validator:
    type: github
    githubApp: {appId: Iv23li, installationId: 7, privateKeyEnv: SQ_APP_KEY}
  buildRunner:
    type: githubactions
    owner: uber
    repo: sq-sandbox
    workflow: validate.yml
    githubApp: {appId: Iv23li, installationId: 7, privateKeyEnv: SQ_APP_KEY, apiBaseUrl: https://ghe.example.com/api/v3}
`)

	cfg, err := loadProfilesConfig(path)
	require.NoError(t, err)

	// A block that chose an app does not also pick up the GITHUB_TOKEN default.
	gh := cfg.Defaults.ChangeProvider.GitHub
	assert.Empty(t, gh.TokenEnv)
	require.NotNil(t, gh.GitHubApp)
	assert.Equal(t, githubauth.DefaultAPIBaseURL, gh.GitHubApp.APIBaseURL)
	assert.Empty(t, cfg.Defaults.Validator.TokenEnv)
	assert.Empty(t, cfg.Defaults.BuildRunner.TokenEnv)
	assert.Equal(t, "https://ghe.example.com/api/v3", cfg.Defaults.BuildRunner.GitHubApp.APIBaseURL)
}

func TestLoadProfilesConfig_RejectsBadGitHubApps(t *testing.T) {
	tests := []struct {
		name     string
		contents string
	}{
		{
			name:     "app alongside a token on the change provider",
			contents: "defaults:\n  changeProvider:\n    type: github\n    github:\n      tokenEnv: GH\n      githubApp: {appId: a, installationId: 1, privateKeyEnv: K}\n",
		},
		{
			name:     "app alongside a token on the validator",
			contents: "defaults:\n  validator: {type: github, tokenEnv: GH, githubApp: {appId: a, installationId: 1, privateKeyEnv: K}}\n",
		},
		{
			name:     "app alongside a token on the git change provider",
			contents: "defaults:\n  changeProvider:\n    type: git\n    git: {remoteUrl: https://github.com/o/r.git, target: main, repoPath: /r, tokenEnv: GH, githubApp: {appId: a, installationId: 1, privateKeyEnv: K}}\n",
		},
		{
			name:     "app without an installation",
			contents: "defaults:\n  buildRunner: {type: githubactions, owner: o, repo: r, workflow: w.yml, githubApp: {appId: a, privateKeyEnv: K}}\n",
		},
		{
			name:     "app without a key",
			contents: "defaults:\n  validator: {type: github, githubApp: {appId: a, installationId: 1}}\n",
		},
		{
			name:     "app on the buildkite runner",
			contents: "defaults:\n  buildRunner: {type: buildkite, baseUrl: https://api.buildkite.com/v2/organizations/o/pipelines/p/builds, tokenEnv: BK, githubApp: {appId: a, installationId: 1, privateKeyEnv: K}}\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadProfilesConfig(writeProfiles(t, tt.contents))
			require.Error(t, err)
		})
	}
}

func TestNewProfiles_BuildsGitHubAppClients(t *testing.T) {
	// Building reads and parses the key but mints nothing: the first token is
	// requested by the first API call.
	setAppKey(t, "TEST_SQ_APP_KEY")
	cfg, err := loadProfilesConfig(writeProfiles(t, `
defaults:
  changeProvider:
    type: github
    github:
      githubApp: {appId: Iv23li, installationId: 7, privateKeyEnv: TEST_SQ_APP_KEY}
  validator:
    type: github
    githubApp: {appId: Iv23li, installationId: 7, privateKeyEnv: TEST_SQ_APP_KEY}
queues:
  - name: gh
`))
	require.NoError(t, err)

	_, err = newProfiles(context.Background(), zaptest.NewLogger(t), tally.NoopScope, nil, nil, tangoDeps{}, cfg)
	require.NoError(t, err)
}

func TestNewProfiles_FailsWhenAGitHubAppKeyIsMissing(t *testing.T) {
	// Unlike an unset tokenEnv, which routing tolerates, a block names an app
	// only on purpose, so a missing key is a deployment mistake everywhere.
	for name, contents := range map[string]string{
		"github change provider":  "defaults:\n  changeProvider:\n    type: github\n    github:\n      githubApp: {appId: a, installationId: 1, privateKeyEnv: TEST_SQ_APP_KEY_UNSET}\n",
		"routing change provider": "defaults:\n  changeProvider:\n    type: routing\n    github:\n      githubApp: {appId: a, installationId: 1, privateKeyEnv: TEST_SQ_APP_KEY_UNSET}\n",
		"github validator":        "queues:\n  - name: gh\n    validator: {type: github, githubApp: {appId: a, installationId: 1, privateKeyEnv: TEST_SQ_APP_KEY_UNSET}}\n",
	} {
		t.Run(name, func(t *testing.T) {
			cfg, err := loadProfilesConfig(writeProfiles(t, contents))
			require.NoError(t, err)

			_, err = newProfiles(context.Background(), zaptest.NewLogger(t), tally.NoopScope, nil, nil, tangoDeps{}, cfg)
			assert.ErrorContains(t, err, "TEST_SQ_APP_KEY_UNSET")
		})
	}
}

func TestGitHubTokenSource_SharesOneSourcePerApp(t *testing.T) {
	// Every component authenticating as one installation shares a cached
	// token, rather than each minting its own against the same rate limit.
	setAppKey(t, "TEST_SQ_APP_KEY")
	app := githubauth.AppConfig{AppID: "Iv23li", InstallationID: 7, PrivateKeyEnv: "TEST_SQ_APP_KEY", APIBaseURL: githubauth.DefaultAPIBaseURL}
	other := app
	other.InstallationID = 8

	b := &profileBuilder{}
	first, ok, err := b.githubTokenSource("", &app, "test")
	require.NoError(t, err)
	require.True(t, ok)
	again, _, err := b.githubTokenSource("", &app, "test")
	require.NoError(t, err)
	elsewhere, _, err := b.githubTokenSource("", &other, "test")
	require.NoError(t, err)

	assert.True(t, first == again, "the same app shares one source")
	assert.False(t, first == elsewhere, "a different installation gets its own")
}

func TestGitHubTokenSource_UnsetTokenIsNotAnError(t *testing.T) {
	source, ok, err := (&profileBuilder{}).githubTokenSource("TEST_SQ_TOKEN_UNSET", nil, "test")
	require.NoError(t, err)
	assert.False(t, ok)
	assert.Nil(t, source)
}

type failingTokenSource struct{}

func (failingTokenSource) Token() (*oauth2.Token, error) {
	return nil, errors.New("mint failed")
}

func TestTokenAuth_WritesNothingWhenTheCredentialFails(t *testing.T) {
	repo := t.TempDir()
	auth := tokenAuth{source: failingTokenSource{}, tokenUser: "x-access-token"}

	err := auth.Apply(context.Background(), repo, "https://github.com/o/r.git")
	assert.ErrorContains(t, err, "mint failed")
	_, statErr := os.Stat(filepath.Join(repo, credentialFile))
	assert.True(t, os.IsNotExist(statErr))
}
