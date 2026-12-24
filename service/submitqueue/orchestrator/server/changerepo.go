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
	"context"
	"fmt"
	"path/filepath"

	"golang.org/x/oauth2"

	"github.com/uber/submitqueue/platform/git/credential"
	gitrepo "github.com/uber/submitqueue/platform/git/repo"
	"github.com/uber/submitqueue/service/githubauth"
)

// credentialFile holds the git configuration fragment carrying a token. It is
// written inside the repository and included from its config, so the token
// never appears in a remote URL — which git echoes back into error messages,
// and from there into logs and dead-letter payloads.
const credentialFile = "submitqueue-changeprovider-credentials.config"

// tokenAuth is the default gitrepo.Auth: a credential read from an
// environment variable, or minted for a GitHub App installation, and presented
// to git as an HTTP header.
//
// It is deliberately here in the wiring rather than in gitrepo. gitrepo takes
// an Auth and calls it; what a credential is and where it comes from is a
// deployment's business, so a deployment that mints short-lived tokens or
// reads a secrets manager supplies its own implementation instead of this one
// and changes nothing else.
type tokenAuth struct {
	source    oauth2.TokenSource
	tokenUser string
}

// Apply writes the credential fragment, or removes it when the remote needs
// none, so a repository that stops using a token stops carrying one.
//
// Called before every fetch rather than once, which is what lets a short-lived
// credential be refreshed: the source is asked again each time, and either
// reads the variable again or hands back an installation token that is not
// about to expire.
func (a tokenAuth) Apply(ctx context.Context, repoPath, remoteURL string) error {
	path := filepath.Join(repoPath, credentialFile)

	if !credential.IsHTTP(remoteURL) {
		return credential.Remove(path)
	}

	token, err := a.source.Token()
	if err != nil {
		return fmt.Errorf("could not get a credential for %q: %w", remoteURL, err)
	}

	if _, err := credential.Write(path, remoteURL, a.tokenUser, token.AccessToken); err != nil {
		return err
	}

	// include.path resolves relative to the config file holding it, so the bare
	// filename lands beside it. A bare repository's config is at its root.
	return gitrepo.SetConfig(ctx, repoPath, "include.path", credentialFile)
}

// newChangeRepo builds the local copy a git change provider reads through, and
// provisions it.
//
// Provisioning happens here, at wiring time, rather than on first use: a change
// provider is resolved once per message on the validate path, so a clone
// started there would sit inside a retry loop and report an unreachable remote
// as a queue processing failure instead of a service that is misconfigured.
//
// source is nil when the remote needs no credential.
func newChangeRepo(ctx context.Context, cfg gitProviderConfig, source oauth2.TokenSource) (*gitrepo.Repo, error) {
	var auth gitrepo.Auth
	if source != nil {
		auth = tokenAuth{source: source, tokenUser: cfg.TokenUser}
	}

	repo, err := gitrepo.NewRepo(gitrepo.RepoConfig{
		Path:      cfg.RepoPath,
		RemoteURL: cfg.RemoteURL,
		Remote:    cfg.Remote,
		Target:    cfg.Target,
		Auth:      auth,
	})
	if err != nil {
		return nil, err
	}
	if err := repo.Provision(ctx); err != nil {
		return nil, fmt.Errorf("could not provision change repository %q: %w", cfg.RepoPath, err)
	}
	return repo, nil
}

// changeRepoCredential returns the credential a git change provider's copy
// fetches with, or nil when its block configures none. A token named by
// tokenEnv is read again on every fetch, as it always has been, so a missing
// variable surfaces when the copy is provisioned.
func (b *profileBuilder) changeRepoCredential(cfg gitProviderConfig, where string) (oauth2.TokenSource, error) {
	if cfg.GitHubApp != nil {
		return b.githubAppTokenSource(*cfg.GitHubApp, where)
	}
	if cfg.TokenEnv != "" {
		return githubauth.EnvTokenSource(cfg.TokenEnv), nil
	}
	return nil, nil
}
