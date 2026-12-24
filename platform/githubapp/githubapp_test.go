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

package githubapp

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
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
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/uber/submitqueue/platform/githubapi"
	phttp "github.com/uber/submitqueue/platform/http"
)

const (
	testAppID          = "Iv23liTestClientID"
	testInstallationID = 42
)

func testKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	return key
}

func pkcs1PEM(key *rsa.PrivateKey) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
}

// fakeGitHub serves the installation token endpoint, checking each request's
// JWT against the app's public key, and answers with reply(n) for the nth
// request.
func fakeGitHub(t *testing.T, key *rsa.PrivateKey, reply func(n int32) (int, string)) (*http.Client, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, fmt.Sprintf("/api/v3/app/installations/%d/access_tokens", testInstallationID), r.URL.Path)
		assert.Equal(t, "application/vnd.github+json", r.Header.Get("Accept"))
		assert.Equal(t, githubapi.Version, r.Header.Get("X-GitHub-Api-Version"))
		jwt, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if assert.True(t, ok, "the app authenticates with a bearer JWT") {
			assertAppJWT(t, &key.PublicKey, jwt)
		}
		status, body := reply(n)
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	// A GitHub Enterprise style API root with a path, which every request
	// must resolve beneath.
	client, err := phttp.NewClient(server.URL + "/api/v3")
	require.NoError(t, err)
	return client, &calls
}

func assertAppJWT(t *testing.T, pub *rsa.PublicKey, jwt string) {
	t.Helper()
	parts := strings.Split(jwt, ".")
	require.Len(t, parts, 3)

	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	require.NoError(t, err)
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	require.NoError(t, rsa.VerifyPKCS1v15(pub, crypto.SHA256, digest[:], signature), "JWT is signed by the app key")

	var header map[string]string
	decodeSegment(t, parts[0], &header)
	assert.Equal(t, map[string]string{"alg": "RS256", "typ": "JWT"}, header)

	var claims struct {
		Iat int64  `json:"iat"`
		Exp int64  `json:"exp"`
		Iss string `json:"iss"`
	}
	decodeSegment(t, parts[1], &claims)
	assert.Equal(t, testAppID, claims.Iss)
	assert.LessOrEqual(t, claims.Exp-claims.Iat, int64((10 * time.Minute).Seconds()), "GitHub rejects JWTs valid for more than ten minutes")
	assert.Less(t, claims.Iat, time.Now().Unix(), "issue time is backdated for clock skew")
	assert.Greater(t, claims.Exp, time.Now().Unix())
}

func decodeSegment(t *testing.T, segment string, into any) {
	t.Helper()
	raw, err := base64.RawURLEncoding.DecodeString(segment)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, into))
}

func tokenReply(token string, expiresIn time.Duration) (int, string) {
	return http.StatusCreated, fmt.Sprintf(`{"token":%q,"expires_at":%q,"permissions":{"contents":"read"}}`,
		token, time.Now().Add(expiresIn).UTC().Format(time.RFC3339))
}

func newSource(t *testing.T, key *rsa.PrivateKey, client *http.Client) oauth2.TokenSource {
	t.Helper()
	src, err := NewTokenSource(Params{AppID: testAppID, InstallationID: testInstallationID, PrivateKey: pkcs1PEM(key), HTTPClient: client})
	require.NoError(t, err)
	return src
}

func TestTokenSourceMintsOnceAndReusesTheToken(t *testing.T) {
	key := testKey(t)
	client, calls := fakeGitHub(t, key, func(int32) (int, string) { return tokenReply("ghs_first", time.Hour) })
	src := newSource(t, key, client)

	for range 3 {
		tok, err := src.Token()
		require.NoError(t, err)
		assert.Equal(t, "ghs_first", tok.AccessToken)
		assert.Equal(t, "Bearer", tok.TokenType)
	}
	assert.Equal(t, int32(1), calls.Load(), "a token with an hour left is reused")
}

func TestTokenSourceReplacesATokenNearExpiry(t *testing.T) {
	key := testKey(t)
	client, calls := fakeGitHub(t, key, func(n int32) (int, string) {
		if n == 1 {
			// Inside RefreshBefore: usable now, but too close to expiry to hand out again.
			return tokenReply("ghs_expiring", RefreshBefore/2)
		}
		return tokenReply("ghs_fresh", time.Hour)
	})
	src := newSource(t, key, client)

	first, err := src.Token()
	require.NoError(t, err)
	assert.Equal(t, "ghs_expiring", first.AccessToken)
	second, err := src.Token()
	require.NoError(t, err)
	assert.Equal(t, "ghs_fresh", second.AccessToken)
	assert.Equal(t, int32(2), calls.Load())
}

func TestTokenSourceKeepsGitHubsRejectionInTheErrorChain(t *testing.T) {
	key := testKey(t)
	client, _ := fakeGitHub(t, key, func(int32) (int, string) {
		return http.StatusUnauthorized, `{"message":"A JSON web token could not be decoded"}`
	})
	_, err := newSource(t, key, client).Token()
	require.Error(t, err)

	var statusErr *phttp.StatusError
	require.True(t, errors.As(err, &statusErr), "the status code stays classifiable")
	assert.Equal(t, http.StatusUnauthorized, statusErr.StatusCode)
	assert.Contains(t, err.Error(), fmt.Sprint(testInstallationID))
}

func TestTokenSourceRejectsAReplyWithoutATokenOrExpiry(t *testing.T) {
	for name, body := range map[string]string{
		"no token":  `{"expires_at":"2099-01-01T00:00:00Z"}`,
		"no expiry": `{"token":"ghs_x"}`,
		"not JSON":  `<html>`,
	} {
		t.Run(name, func(t *testing.T) {
			key := testKey(t)
			client, _ := fakeGitHub(t, key, func(int32) (int, string) { return http.StatusCreated, body })
			_, err := newSource(t, key, client).Token()
			assert.Error(t, err)
		})
	}
}

func TestNewTokenSourceValidatesItsParams(t *testing.T) {
	key := testKey(t)
	valid := Params{AppID: testAppID, InstallationID: testInstallationID, PrivateKey: pkcs1PEM(key), HTTPClient: http.DefaultClient}

	for name, mutate := range map[string]func(*Params){
		"no app ID":          func(p *Params) { p.AppID = "" },
		"no installation ID": func(p *Params) { p.InstallationID = 0 },
		"no HTTP client":     func(p *Params) { p.HTTPClient = nil },
		"key not PEM":        func(p *Params) { p.PrivateKey = []byte("not a key") },
		"key truncated in PEM": func(p *Params) {
			p.PrivateKey = pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: []byte("junk")})
		},
	} {
		t.Run(name, func(t *testing.T) {
			p := valid
			mutate(&p)
			_, err := NewTokenSource(p)
			assert.Error(t, err)
		})
	}

	_, err := NewTokenSource(valid)
	assert.NoError(t, err)
}

func TestParsePrivateKeyAcceptsPKCS1AndPKCS8RSAKeysOnly(t *testing.T) {
	key := testKey(t)

	parsed, err := ParsePrivateKey(pkcs1PEM(key))
	require.NoError(t, err)
	assert.True(t, key.Equal(parsed))

	der, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	parsed, err = ParsePrivateKey(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	require.NoError(t, err)
	assert.True(t, key.Equal(parsed))

	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	der, err = x509.MarshalPKCS8PrivateKey(ecKey)
	require.NoError(t, err)
	_, err = ParsePrivateKey(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	assert.ErrorContains(t, err, "not an RSA key")
}
