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
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"go.uber.org/zap"

	"github.com/uber/submitqueue/platform/base/change"
	"github.com/uber/submitqueue/platform/errs"
	"github.com/uber/submitqueue/submitqueue/entity"
	githubprovider "github.com/uber/submitqueue/submitqueue/extension/changeprovider/github"
	githubvalidator "github.com/uber/submitqueue/submitqueue/extension/validator/github"
)

type fixtureTransport func(*http.Request) (*http.Response, error)

func (f fixtureTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestPrimaryErrorClassifiers_GraphQLRateLimits(t *testing.T) {
	// Exercise both public callers with the production classifier wiring.
	processor := errs.NewClassifierProcessor(primaryErrorClassifiers()...)
	request := entity.Request{Change: change.Change{URIs: []string{
		"github://github.com/uber/submitqueue/pull/123/abcdef0123456789abcdef0123456789abcdef01",
	}}}
	for _, tt := range []struct {
		name      string
		status    int
		body      string
		limited   bool
		wantError bool
		wantRetry bool
	}{
		{"graphql_primary_limit", 200, `{"data":null,"errors":[{"type":"RATE_LIMITED","message":"API rate limit exceeded"}]}`, true, true, true},
		{"graphql_secondary_limit", 403, `{"message":"You have exceeded a secondary rate limit."}`, true, true, true},
		{"http_429_control", 429, `{"message":"rate limited"}`, true, true, true},
		{"http_503_control", 503, `{"message":"unavailable"}`, false, true, true},
		{"graphql_forbidden_control", 200, `{"errors":[{"type":"FORBIDDEN","message":"Resource not accessible"}]}`, false, true, false},
		{"http_403_permission_control", 403, `{"message":"Resource not accessible"}`, false, true, false},
		{"valid_data_control", 200, `{"data":{"repository":{"pullRequest":{"number":123,"headRefOid":"abcdef0123456789abcdef0123456789abcdef01","reviewDecision":"APPROVED","mergeStateStatus":"CLEAN","files":{"nodes":[{"path":"main.go"}],"pageInfo":{"hasNextPage":false}}}}}}`, false, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			client := &http.Client{Transport: fixtureTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				assert.Equal(t, "/graphql", r.URL.Path)
				headers := http.Header{}
				if tt.limited {
					headers.Set("X-RateLimit-Remaining", "0")
					headers.Set("X-RateLimit-Reset", "2000000000")
					headers.Set("Retry-After", "60")
				}
				return &http.Response{StatusCode: tt.status, Header: headers, Body: io.NopCloser(strings.NewReader(tt.body)), Request: r}, nil
			})}
			provider := githubprovider.NewProvider(githubprovider.Params{HTTPClient: client, Logger: zap.NewNop().Sugar(), MetricsScope: tally.NoopScope})
			validator, err := githubvalidator.New(githubvalidator.Params{HTTPClient: client, Host: "github.com", Logger: zap.NewNop().Sugar(), MetricsScope: tally.NoopScope})
			require.NoError(t, err)
			for _, caller := range []struct {
				name string
				call func() error
			}{
				{"provider", func() error { _, err := provider.Get(context.Background(), request); return err }},
				{"validator", func() error { return validator.Validate(context.Background(), request) }},
			} {
				t.Run(caller.name, func(t *testing.T) {
					err := caller.call()
					if !tt.wantError {
						require.NoError(t, err)
						return
					}
					require.Error(t, err)
					classified := processor.Process(err)
					t.Logf("retryable=%t dependency=%t error=%v", errs.IsRetryable(classified), errs.IsDependencyError(classified), classified)
					assert.Equal(t, tt.wantRetry, errs.IsRetryable(classified))
					if tt.limited {
						var deadline errs.RetryDeadline
						require.ErrorAs(t, classified, &deadline)
						assert.Equal(t, int64(2000000000000), deadline.RetryAtMs())
					}
				})
			}
			assert.Equal(t, 2, calls)
		})
	}
}
