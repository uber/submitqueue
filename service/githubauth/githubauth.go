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

// Package githubauth holds the GitHub credential configuration shared by
// service wiring: a token read from the environment, or a GitHub App
// installation whose short-lived tokens are minted as needed. Either way the
// credential reaches its user as an oauth2.TokenSource.
package githubauth

import (
	"errors"
	"fmt"
	"os"
	"time"

	"golang.org/x/oauth2"

	"github.com/uber/submitqueue/platform/githubapp"
	phttp "github.com/uber/submitqueue/platform/http"
)

const (
	// DefaultAPIBaseURL is the public GitHub REST API root.
	DefaultAPIBaseURL = "https://api.github.com"

	// mintTimeout bounds each installation token request.
	mintTimeout = 30 * time.Second
)

// AppConfig authenticates as an installation of a GitHub App. It is the
// alternative to naming a token's environment variable, for deployments whose
// GitHub organization does not allow long-lived personal tokens.
//
// Like tokenEnv, it carries no secret: the private key is read from the
// environment variable PrivateKeyEnv names, so the configuration stays
// committable.
type AppConfig struct {
	// AppID identifies the app: its client ID, or its numeric app ID.
	AppID string `yaml:"appId"`
	// InstallationID identifies the app's installation on the account that
	// owns the repositories.
	InstallationID int64 `yaml:"installationId"`
	// PrivateKeyEnv names the environment variable holding one of the app's
	// PEM-encoded private keys — never the key itself.
	PrivateKeyEnv string `yaml:"privateKeyEnv"`
	// APIBaseURL is the REST API root tokens are minted from. Defaults to the
	// public GitHub API; set it for GitHub Enterprise Server.
	APIBaseURL string `yaml:"apiBaseUrl"`
}

// NormalizeAndValidate fills in defaults and checks the fields the app needs.
// It does not read the environment; TokenSource does, when the credential is
// built.
func (c *AppConfig) NormalizeAndValidate() error {
	if c.AppID == "" {
		return errors.New("githubApp requires appId")
	}
	if c.InstallationID <= 0 {
		return errors.New("githubApp requires a positive installationId")
	}
	if c.PrivateKeyEnv == "" {
		return errors.New("githubApp requires privateKeyEnv")
	}
	if c.APIBaseURL == "" {
		c.APIBaseURL = DefaultAPIBaseURL
	}
	return nil
}

// TokenSource reads the app's private key from the environment and returns a
// source of installation tokens that refreshes them before they expire.
func (c AppConfig) TokenSource() (oauth2.TokenSource, error) {
	key, ok := os.LookupEnv(c.PrivateKeyEnv)
	if !ok || key == "" {
		return nil, fmt.Errorf("environment variable %q named by privateKeyEnv is not set", c.PrivateKeyEnv)
	}
	client, err := phttp.NewClient(c.APIBaseURL)
	if err != nil {
		return nil, fmt.Errorf("invalid githubApp apiBaseUrl %q: %w", c.APIBaseURL, err)
	}
	client.Timeout = mintTimeout
	return githubapp.NewTokenSource(githubapp.Params{
		AppID:          c.AppID,
		InstallationID: c.InstallationID,
		PrivateKey:     []byte(key),
		HTTPClient:     client,
	})
}

// EnvTokenSource returns a source that reads the token from the named
// environment variable on every call, so a credential replaced in the
// environment takes effect without rebuilding whatever holds the source. An
// unset or empty variable is an error.
func EnvTokenSource(env string) oauth2.TokenSource {
	return envTokenSource(env)
}

type envTokenSource string

func (e envTokenSource) Token() (*oauth2.Token, error) {
	token, ok := os.LookupEnv(string(e))
	if !ok {
		return nil, fmt.Errorf("environment variable %q named by tokenEnv is not set", string(e))
	}
	if token == "" {
		return nil, fmt.Errorf("environment variable %q named by tokenEnv is empty", string(e))
	}
	return &oauth2.Token{AccessToken: token}, nil
}
