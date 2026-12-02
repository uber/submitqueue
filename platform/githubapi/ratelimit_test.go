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

package githubapi

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	phttp "github.com/uber/submitqueue/platform/http"
)

type rateLimitTransport func(*http.Request) (*http.Response, error)

func (f rateLimitTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestQueryGraphQL_RateLimit(t *testing.T) {
	for _, tt := range []struct {
		name    string
		status  int
		body    string
		headers http.Header
		delay   time.Duration
	}{
		{"primary limit", 200, `{"errors":[{"type":"RATE_LIMITED","message":"API rate limit exceeded"}]}`, http.Header{"X-Ratelimit-Remaining": {"0"}, "X-Ratelimit-Reset": {"future"}}, time.Hour},
		{"secondary limit", 403, `{"message":"You have exceeded a secondary rate limit."}`, http.Header{"Retry-After": {"120"}}, 2 * time.Minute},
		{"secondary GraphQL", 200, `{"errors":[{"message":"You have exceeded a secondary rate limit."}]}`, nil, time.Minute},
		{"429", 429, `{}`, http.Header{"Retry-After": {"90"}}, 90 * time.Second},
		{"later reset wins", 403, `{}`, http.Header{"Retry-After": {"60"}, "X-Ratelimit-Remaining": {"0"}, "X-Ratelimit-Reset": {"future"}}, time.Hour},
		{"reset ignored with remaining quota", 403, `{"message":"secondary rate limit"}`, http.Header{"Retry-After": {"120"}, "X-Ratelimit-Remaining": {"5"}, "X-Ratelimit-Reset": {"future"}}, 2 * time.Minute},
		{"HTTP date", 429, `{}`, http.Header{"Retry-After": {"date"}}, 2 * time.Minute},
		{"missing deadline", 429, `{}`, nil, time.Minute},
		{"malformed deadline", 429, `{}`, http.Header{"Retry-After": {"invalid"}, "X-Ratelimit-Remaining": {"0"}, "X-Ratelimit-Reset": {"invalid"}}, time.Minute},
		{"overflow deadline", 429, `{}`, http.Header{"Retry-After": {"9223372036854775807"}, "X-Ratelimit-Remaining": {"0"}, "X-Ratelimit-Reset": {"9223372036854775807"}}, time.Minute},
		{"past deadline", 429, `{}`, http.Header{"Retry-After": {"-1"}, "X-Ratelimit-Remaining": {"0"}, "X-Ratelimit-Reset": {"past"}}, time.Minute},
		{"permission denied", 403, `{"message":"Resource not accessible"}`, nil, 0},
		{"GraphQL forbidden", 200, `{"errors":[{"type":"FORBIDDEN","message":"Resource not accessible"}]}`, nil, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				now := time.Now()
				if reset := tt.headers.Get("X-RateLimit-Reset"); reset == "future" || reset == "past" {
					delta := time.Hour
					if reset == "past" {
						delta = -time.Minute
					}
					tt.headers.Set("X-RateLimit-Reset", strconv.FormatInt(now.Add(delta).Unix(), 10))
				}
				if tt.headers.Get("Retry-After") == "date" {
					tt.headers.Set("Retry-After", now.Add(2*time.Minute).UTC().Format(http.TimeFormat))
				}
				client := &http.Client{Transport: rateLimitTransport(func(r *http.Request) (*http.Response, error) {
					return &http.Response{StatusCode: tt.status, Header: tt.headers, Body: io.NopCloser(strings.NewReader(tt.body)), Request: r}, nil
				})}
				var data any
				err := QueryGraphQL(context.Background(), client, GraphQLRequest{}, &data)
				require.Error(t, err)
				var limited *RateLimitError
				require.Equal(t, tt.delay > 0, errors.As(err, &limited))
				if tt.delay > 0 {
					assert.Equal(t, now.Add(tt.delay).UnixMilli(), limited.RetryAtMs())
				}
				if tt.status != 200 {
					var statusErr *phttp.StatusError
					require.ErrorAs(t, err, &statusErr)
					assert.Equal(t, tt.status, statusErr.StatusCode)
					assert.Equal(t, tt.body, statusErr.Body)
				} else {
					var gqlErr graphQLErrors
					require.ErrorAs(t, err, &gqlErr)
				}
			})
		})
	}
}
