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

// Package githubapp authenticates as an installation of a GitHub App.
//
// A GitHub App has no long-lived token. It proves its identity with a JSON Web
// Token signed by its private key and exchanges that for an installation access
// token, which GitHub expires after an hour. NewTokenSource performs the
// exchange whenever the cached token nears expiry, so a caller holding the
// source has a valid credential for as long as it runs.
package githubapp

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"time"

	"golang.org/x/oauth2"

	"github.com/uber/submitqueue/platform/githubapi"
	phttp "github.com/uber/submitqueue/platform/http"
)

const (
	// RefreshBefore is how long before its expiry a cached installation token is
	// replaced. A token handed out is therefore good for at least this long,
	// which covers any single request and leaves a caller that copies the token
	// elsewhere time to copy it again.
	RefreshBefore = 10 * time.Minute

	// jwtLifetime is how long each app JWT is valid. GitHub rejects one that is
	// valid for more than ten minutes.
	jwtLifetime = 9 * time.Minute

	// clockSkew backdates the JWT's issue time, so GitHub accepts it even when
	// its clock runs slightly behind this host's.
	clockSkew = time.Minute
)

// Params configures NewTokenSource.
type Params struct {
	// AppID identifies the app as the JWT issuer: its client ID, or its
	// numeric app ID.
	AppID string
	// InstallationID identifies the app's installation on the account that
	// owns the repositories the tokens are for.
	InstallationID int64
	// PrivateKey is one of the app's private keys, PEM-encoded as GitHub
	// issues it.
	PrivateKey []byte
	// HTTPClient reaches the GitHub REST API: its transport roots relative
	// paths at the API (platform/http.BaseURLTransport). It must not
	// authenticate with the source being built, which would recurse.
	HTTPClient *http.Client
}

// NewTokenSource returns a source of installation access tokens for the
// configured installation. It is safe for concurrent use and mints a token
// only when the one it holds is within RefreshBefore of expiry.
//
// The private key is parsed here, so a malformed key fails at construction
// rather than on the first request.
func NewTokenSource(p Params) (oauth2.TokenSource, error) {
	if p.AppID == "" {
		return nil, errors.New("github app: app ID is required")
	}
	if p.InstallationID <= 0 {
		return nil, errors.New("github app: installation ID must be positive")
	}
	if p.HTTPClient == nil {
		return nil, errors.New("github app: HTTP client is required")
	}
	key, err := ParsePrivateKey(p.PrivateKey)
	if err != nil {
		return nil, fmt.Errorf("github app: %w", err)
	}
	src := &installationSource{
		appID:          p.AppID,
		installationID: p.InstallationID,
		key:            key,
		client:         p.HTTPClient,
		now:            time.Now,
	}
	return oauth2.ReuseTokenSourceWithExpiry(nil, src, RefreshBefore), nil
}

// ParsePrivateKey decodes a PEM-encoded RSA private key in either PKCS #1 form,
// which is how GitHub issues app keys, or PKCS #8. Its errors never include key
// material.
func ParsePrivateKey(pemBytes []byte) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode(pemBytes)
	if block == nil {
		return nil, errors.New("private key is not PEM-encoded")
	}
	if key, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
		return key, nil
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, errors.New("private key is neither a PKCS #1 nor a PKCS #8 key")
	}
	key, ok := parsed.(*rsa.PrivateKey)
	if !ok {
		return nil, errors.New("private key is not an RSA key")
	}
	return key, nil
}

// installationSource mints a new installation token on every call. It is
// wrapped in oauth2.ReuseTokenSourceWithExpiry, which supplies the caching and
// the locking.
type installationSource struct {
	appID          string
	installationID int64
	key            *rsa.PrivateKey
	client         *http.Client
	now            func() time.Time
}

// accessTokenResponse is the part of GitHub's reply to an installation token
// request this package reads.
type accessTokenResponse struct {
	Token     string    `json:"token"`
	ExpiresAt time.Time `json:"expires_at"`
}

// Token exchanges a freshly signed app JWT for an installation token.
//
// oauth2.TokenSource gives Token no context, so the request runs under the
// HTTP client's own timeout.
func (s *installationSource) Token() (*oauth2.Token, error) {
	jwt, err := signJWT(s.key, s.appID, s.now())
	if err != nil {
		return nil, fmt.Errorf("github app: sign JWT: %w", err)
	}
	path := fmt.Sprintf("/app/installations/%d/access_tokens", s.installationID)
	status, body, err := phttp.SendRequest(context.Background(), s.client, http.MethodPost, path, nil, func(req *http.Request) {
		githubapi.SetRESTHeaders(req)
		req.Header.Set("Authorization", "Bearer "+jwt)
	})
	if err != nil {
		return nil, fmt.Errorf("github app: request installation token: %w", err)
	}
	if status != http.StatusCreated {
		return nil, fmt.Errorf("github app: request installation token for installation %d: %w", s.installationID, phttp.NewStatusError(status, body))
	}
	var resp accessTokenResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("github app: decode installation token: %w", err)
	}
	if resp.Token == "" || resp.ExpiresAt.IsZero() {
		return nil, errors.New("github app: installation token response lacks a token or its expiry")
	}
	return &oauth2.Token{AccessToken: resp.Token, TokenType: "Bearer", Expiry: resp.ExpiresAt}, nil
}

// signJWT builds the RS256-signed JWT that authenticates as the app itself.
func signJWT(key *rsa.PrivateKey, appID string, now time.Time) (string, error) {
	header, err := json.Marshal(map[string]string{"alg": "RS256", "typ": "JWT"})
	if err != nil {
		return "", err
	}
	claims, err := json.Marshal(map[string]any{
		"iat": now.Add(-clockSkew).Unix(),
		"exp": now.Add(jwtLifetime).Unix(),
		"iss": appID,
	})
	if err != nil {
		return "", err
	}
	signingInput := encodeSegment(header) + "." + encodeSegment(claims)
	digest := sha256.Sum256([]byte(signingInput))
	signature, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
	if err != nil {
		return "", err
	}
	return signingInput + "." + encodeSegment(signature), nil
}

// encodeSegment is the unpadded base64url encoding JWT segments use.
func encodeSegment(b []byte) string {
	return base64.RawURLEncoding.EncodeToString(b)
}
