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

package githubtestrepo

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	phttp "github.com/uber/submitqueue/platform/http"
)

func TestFixturesUseIndependentMergeTargetsAndCleanThemUp(t *testing.T) {
	const repoPath = "/repos/test/repo"
	created := make(chan string, 2)
	deleted := make(chan string, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == repoPath:
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]string{"default_branch": "shared-main"}))
		case req.Method == http.MethodGet && req.URL.Path == repoPath+"/git/ref/heads/shared-main":
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"object": map[string]string{"sha": "base-head"}}))
		case req.Method == http.MethodPost && req.URL.Path == repoPath+"/git/refs":
			var body struct{ Ref, SHA string }
			if !assert.NoError(t, json.NewDecoder(req.Body).Decode(&body)) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			assert.Equal(t, "base-head", body.SHA)
			created <- strings.TrimPrefix(body.Ref, "refs/heads/")
			w.WriteHeader(http.StatusCreated)
		case req.Method == http.MethodDelete && strings.HasPrefix(req.URL.Path, repoPath+"/git/refs/heads/"):
			deleted <- strings.TrimPrefix(req.URL.Path, repoPath+"/git/refs/heads/")
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected GitHub request: %s %s", req.Method, req.URL.Path)
			http.NotFound(w, req)
		}
	}))
	t.Cleanup(server.Close)

	baseURL, err := url.Parse(server.URL)
	require.NoError(t, err)
	originalTransport := http.DefaultTransport
	http.DefaultTransport = &phttp.BaseURLTransport{BaseURL: baseURL, Next: originalTransport}
	t.Cleanup(func() { http.DefaultTransport = originalTransport })
	t.Setenv(TokenEnv, "test-token")
	t.Setenv(RepoEnv, "test/repo")

	var targets []string
	t.Run("fixtures", func(t *testing.T) {
		first, second := New(t), New(t)
		require.NotEqual(t, first.Trunk(), second.Trunk())
		require.NotEqual(t, "shared-main", first.Trunk())
		require.NotEqual(t, "shared-main", second.Trunk())
		targets = []string{first.Trunk(), second.Trunk()}
	})

	require.Len(t, created, 2)
	require.Len(t, deleted, 2)
	assert.ElementsMatch(t, targets, []string{<-created, <-created})
	assert.ElementsMatch(t, targets, []string{<-deleted, <-deleted})
}
