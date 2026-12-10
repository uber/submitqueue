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

package azuredevops

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/uber/submitqueue/platform/base/change"
	phttp "github.com/uber/submitqueue/platform/http"
	"github.com/uber/submitqueue/submitqueue/core/changeset"
	changesetfake "github.com/uber/submitqueue/submitqueue/core/changeset/fake"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/buildrunner"
)

func testRunner(t *testing.T, resolver changeset.Resolver, handle http.HandlerFunc) buildrunner.BuildRunner {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		user, token, ok := req.BasicAuth()
		assert.True(t, ok)
		assert.Empty(t, user)
		assert.Equal(t, "test-pat", token)
		assert.Equal(t, "7.1", req.URL.Query().Get("api-version"))
		if req.Method != http.MethodGet {
			assert.Equal(t, "application/json", req.Header.Get("Content-Type"))
		}
		handle(w, req)
	}))
	t.Cleanup(server.Close)
	client, err := phttp.NewClient(server.URL + "/org/project")
	require.NoError(t, err)
	return NewBuildRunner(Params{
		Config: buildrunner.Config{QueueName: "release"},
		Client: client, Token: "test-pat", PipelineID: "31", Resolver: resolver,
	})
}

func TestTriggerQueuesSpeculationPaths(t *testing.T) {
	const (
		a = "github://github.com/example/repo/pull/1/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		b = "github://github.com/example/repo/pull/2/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		c = "github://github.com/example/repo/pull/3/cccccccccccccccccccccccccccccccccccccccc"
		d = "github://github.com/example/repo/pull/4/dddddddddddddddddddddddddddddddddddddddd"
	)
	resolver := changesetfake.New().
		Set("first", change.Change{URIs: []string{b, a}}).
		Set("second", change.Change{URIs: []string{c}}).
		Set("head", change.Change{URIs: []string{d}})
	dispatched := make(chan map[string]string, 2)
	runner := testRunner(t, resolver, func(w http.ResponseWriter, req *http.Request) {
		assert.Equal(t, http.MethodPost, req.Method)
		assert.Equal(t, "/org/project/_apis/pipelines/31/runs", req.URL.Path)
		var body struct {
			Resources struct {
				Repositories map[string]map[string]string `json:"repositories"`
			} `json:"resources"`
			Parameters map[string]string `json:"templateParameters"`
		}
		assert.NoError(t, json.NewDecoder(req.Body).Decode(&body))
		assert.Equal(t, "refs/heads/main", body.Resources.Repositories["self"]["refName"])
		dispatched <- body.Parameters
		fmt.Fprint(w, `{"id":47}`)
	})

	for _, tt := range []struct {
		base     []entity.Batch
		wantBase []string
		meta     entity.BuildMetadata
		wantMeta string
	}{
		{[]entity.Batch{{ID: "first"}, {ID: "second"}}, []string{b, a, c}, entity.BuildMetadata{"trace": "x"}, `{"trace":"x"}`},
		{nil, []string{}, nil, `{}`},
	} {
		id, err := runner.Trigger(t.Context(), tt.base, entity.Batch{ID: "head"}, tt.meta)
		require.NoError(t, err)
		assert.Equal(t, "47", id.ID)

		params := <-dispatched
		assert.Equal(t, "release", params["sq_queue"])
		assert.JSONEq(t, tt.wantMeta, params["sq_metadata"])
		var base, head []string
		require.NoError(t, json.Unmarshal([]byte(params["sq_base_uris"]), &base))
		require.NoError(t, json.Unmarshal([]byte(params["sq_head_uris"]), &head))
		assert.Equal(t, tt.wantBase, base)
		assert.Equal(t, []string{d}, head)
	}
}

func TestTriggerResolutionFailure(t *testing.T) {
	failure := errors.New("batch unavailable")
	runner := testRunner(t, changesetfake.New().FailWith(failure), func(http.ResponseWriter, *http.Request) {
		assert.Fail(t, "unexpected Azure request")
	})
	for _, base := range [][]entity.Batch{nil, {{ID: "base"}}} {
		_, err := runner.Trigger(t.Context(), base, entity.Batch{ID: "head"}, nil)
		require.ErrorIs(t, err, failure)
	}
}

func TestTriggerFailure(t *testing.T) {
	for _, tt := range []struct {
		name string
		code int
		body string
	}{
		{"missing ID", 200, `{}`},
		{"invalid ID", 200, `{"id": -1}`},
		{"invalid JSON", 200, "not JSON"},
		{"permission denied", 403, ""},
		{"throttled", 429, ""},
		{"unavailable", 503, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var calls atomic.Int32
			runner := testRunner(t, changesetfake.New(), func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				w.WriteHeader(tt.code)
				fmt.Fprint(w, tt.body)
			})
			id, err := runner.Trigger(t.Context(), nil, entity.Batch{}, nil)
			require.Error(t, err)
			assert.Empty(t, id.ID)
			assert.EqualValues(t, 1, calls.Load())
			if tt.code >= 400 {
				var response *phttp.StatusError
				require.ErrorAs(t, err, &response)
				assert.Equal(t, tt.code, response.StatusCode)
			}
		})
	}
}

func TestStatus(t *testing.T) {
	const webURL = "https://dev.azure.com/org/project/_build/results?buildId=47"
	for _, tt := range []struct {
		state, result string
		want          entity.BuildStatus
	}{
		{"notStarted", "", entity.BuildStatusAccepted},
		{"postponed", "", entity.BuildStatusAccepted},
		{"inProgress", "succeeded", entity.BuildStatusRunning},
		{"cancelling", "", entity.BuildStatusRunning},
		{"completed", "succeeded", entity.BuildStatusSucceeded},
		{"completed", "partiallySucceeded", entity.BuildStatusFailed},
		{"completed", "failed", entity.BuildStatusFailed},
		{"completed", "canceled", entity.BuildStatusCancelled},
		{"futureState", "", entity.BuildStatusUnknown},
	} {
		t.Run(tt.state+"/"+tt.result, func(t *testing.T) {
			runner := testRunner(t, nil, func(w http.ResponseWriter, req *http.Request) {
				assert.Equal(t, http.MethodGet, req.Method)
				assert.Equal(t, "/org/project/_apis/build/builds/47", req.URL.Path)
				fmt.Fprintf(w, `{"id":47,"status":%q,"result":%q,"_links":{"web":{"href":%q}}}`, tt.state, tt.result, webURL)
			})
			status, meta, err := runner.Status(t.Context(), entity.BuildID{ID: "47"})
			require.NoError(t, err)
			assert.Equal(t, tt.want, status)
			assert.Equal(t, webURL, meta["url"])
		})
	}
}

func TestStatusErrors(t *testing.T) {
	for _, tt := range []struct {
		name string
		code int
		body string
	}{
		{"missing build", 404, ""},
		{"missing status", 200, `{"id":47}`},
		{"missing result", 200, `{"id":47,"status":"completed"}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			runner := testRunner(t, nil, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tt.code)
				fmt.Fprint(w, tt.body)
			})
			status, _, err := runner.Status(t.Context(), entity.BuildID{ID: "47"})
			require.Error(t, err)
			assert.Equal(t, entity.BuildStatusUnknown, status)
			if tt.code == http.StatusNotFound {
				var response *phttp.StatusError
				require.ErrorAs(t, err, &response)
				assert.Equal(t, tt.code, response.StatusCode)
			}
		})
	}
}

func TestMalformedBuildID(t *testing.T) {
	runner := testRunner(t, nil, func(http.ResponseWriter, *http.Request) {
		assert.Fail(t, "unexpected Azure request")
	})
	for _, value := range []string{"", "0", "-1", "12/3"} {
		id := entity.BuildID{ID: value}
		_, _, err := runner.Status(t.Context(), id)
		require.Error(t, err)
		require.Error(t, runner.Cancel(t.Context(), id))
	}
}

func TestCancel(t *testing.T) {
	type reply struct {
		method string
		code   int
		status string
	}
	active := reply{"GET", 200, "inProgress"}
	stopping := reply{"GET", 200, "cancelling"}
	completed := reply{"GET", 200, "completed"}
	for _, tt := range []struct {
		name          string
		replies       []reply
		wantErrorCode int
	}{
		{"request cancellation", []reply{active, {"PATCH", 200, "cancelling"}}, 0},
		{"already cancelling", []reply{stopping}, 0},
		{"already completed", []reply{completed}, 0},
		{"completed during cancellation", []reply{active, {"PATCH", 400, ""}, completed}, 0},
		{"concurrent cancellation", []reply{active, {"PATCH", 409, ""}, stopping}, 0},
		{"active after rejection", []reply{active, {"PATCH", 409, ""}, active}, 409},
		{"permission denied", []reply{active, {"PATCH", 403, ""}}, 403},
		{"retryable error", []reply{active, {"PATCH", 503, ""}}, 503},
		{"missing build", []reply{{"GET", 404, ""}}, 404},
	} {
		t.Run(tt.name, func(t *testing.T) {
			steps := make(chan reply, len(tt.replies))
			for _, r := range tt.replies {
				steps <- r
			}
			close(steps)
			runner := testRunner(t, nil, func(w http.ResponseWriter, req *http.Request) {
				step, ok := <-steps
				if !assert.True(t, ok, "unexpected request") {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				assert.Equal(t, step.method, req.Method)
				assert.Equal(t, "/org/project/_apis/build/builds/47", req.URL.Path)
				if req.Method == http.MethodPatch {
					body, err := io.ReadAll(req.Body)
					assert.NoError(t, err)
					assert.JSONEq(t, `{"status":"cancelling"}`, string(body))
				}
				w.WriteHeader(step.code)
				fmt.Fprintf(w, `{"id":47,"status":%q}`, step.status)
			})
			err := runner.Cancel(t.Context(), entity.BuildID{ID: "47"})
			if tt.wantErrorCode == 0 {
				require.NoError(t, err)
			} else {
				var response *phttp.StatusError
				require.ErrorAs(t, err, &response)
				assert.Equal(t, tt.wantErrorCode, response.StatusCode)
			}
			assert.Empty(t, steps)
		})
	}
}
