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
	"math"
	"net/http"
	"strconv"
	"time"
)

// RateLimitError preserves a GitHub throttle response and its earliest retry
// time. It does not classify the failure; hosts opt into the GitHub classifier.
type RateLimitError struct {
	cause     error
	retryAtMs int64
}

func (e *RateLimitError) Error() string    { return e.cause.Error() }
func (e *RateLimitError) Unwrap() error    { return e.cause }
func (e *RateLimitError) RetryAtMs() int64 { return e.retryAtMs }

func newRateLimitError(cause error, headers http.Header) *RateLimitError {
	now := time.Now().UnixMilli()
	deadline := int64(0)
	if seconds, err := strconv.ParseInt(headers.Get("Retry-After"), 10, 64); err == nil && seconds > 0 && seconds <= (math.MaxInt64-now)/1000 {
		deadline = now + seconds*1000
	} else if date, err := http.ParseTime(headers.Get("Retry-After")); err == nil {
		deadline = date.UnixMilli()
	}
	if headers.Get("X-RateLimit-Remaining") == "0" {
		if seconds, err := strconv.ParseInt(headers.Get("X-RateLimit-Reset"), 10, 64); err == nil && seconds > 0 && seconds <= math.MaxInt64/1000 {
			deadline = max(deadline, seconds*1000)
		}
	}
	if deadline <= now {
		// GitHub prescribes at least one minute when a secondary limit has no usable deadline.
		deadline = now + time.Minute.Milliseconds()
	}
	return &RateLimitError{cause: cause, retryAtMs: deadline}
}
