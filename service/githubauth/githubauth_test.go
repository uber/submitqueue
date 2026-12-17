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

package githubauth

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAppConfigNormalizeAndValidate(t *testing.T) {
	valid := AppConfig{AppID: "Iv23liClientID", InstallationID: 7, PrivateKeyEnv: "TEST_GITHUB_APP_KEY"}

	cfg := valid
	require.NoError(t, cfg.NormalizeAndValidate())
	assert.Equal(t, DefaultAPIBaseURL, cfg.APIBaseURL)

	enterprise := valid
	enterprise.APIBaseURL = "https://ghe.example.com/api/v3"
	require.NoError(t, enterprise.NormalizeAndValidate())
	assert.Equal(t, "https://ghe.example.com/api/v3", enterprise.APIBaseURL)

	for name, mutate := range map[string]func(*AppConfig){
		"no appId":          func(c *AppConfig) { c.AppID = "" },
		"no installationId": func(c *AppConfig) { c.InstallationID = 0 },
		"no privateKeyEnv":  func(c *AppConfig) { c.PrivateKeyEnv = "" },
	} {
		t.Run(name, func(t *testing.T) {
			c := valid
			mutate(&c)
			assert.Error(t, c.NormalizeAndValidate())
		})
	}
}

func TestAppConfigTokenSourceMintsWithTheKeyFromTheEnvironment(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/app/installations/7/access_tokens", r.URL.Path)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"token":"ghs_minted","expires_at":"` + time.Now().Add(time.Hour).UTC().Format(time.RFC3339) + `"}`))
	}))
	t.Cleanup(server.Close)

	t.Setenv("TEST_GITHUB_APP_KEY", string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})))
	cfg := AppConfig{AppID: "Iv23liClientID", InstallationID: 7, PrivateKeyEnv: "TEST_GITHUB_APP_KEY", APIBaseURL: server.URL}
	src, err := cfg.TokenSource()
	require.NoError(t, err)
	tok, err := src.Token()
	require.NoError(t, err)
	assert.Equal(t, "ghs_minted", tok.AccessToken)
}

func TestAppConfigTokenSourceNeedsTheKey(t *testing.T) {
	cfg := AppConfig{AppID: "Iv23liClientID", InstallationID: 7, PrivateKeyEnv: "TEST_GITHUB_APP_KEY_UNSET", APIBaseURL: DefaultAPIBaseURL}
	_, err := cfg.TokenSource()
	assert.ErrorContains(t, err, "TEST_GITHUB_APP_KEY_UNSET")

	t.Setenv("TEST_GITHUB_APP_KEY_BAD", "not a PEM key")
	cfg.PrivateKeyEnv = "TEST_GITHUB_APP_KEY_BAD"
	_, err = cfg.TokenSource()
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "not a PEM key", "errors never echo the key")
}

func TestEnvTokenSourceReadsTheVariableOnEveryCall(t *testing.T) {
	src := EnvTokenSource("TEST_GITHUB_TOKEN")

	_, err := src.Token()
	assert.ErrorContains(t, err, "is not set")

	t.Setenv("TEST_GITHUB_TOKEN", "")
	_, err = src.Token()
	assert.ErrorContains(t, err, "is empty")

	t.Setenv("TEST_GITHUB_TOKEN", "first")
	tok, err := src.Token()
	require.NoError(t, err)
	assert.Equal(t, "first", tok.AccessToken)

	t.Setenv("TEST_GITHUB_TOKEN", "rotated")
	tok, err = src.Token()
	require.NoError(t, err)
	assert.Equal(t, "rotated", tok.AccessToken)
}
