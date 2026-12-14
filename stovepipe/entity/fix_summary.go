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

package entity

// FixSummary is the versioned milestone projection for one fix associated with a request.
type FixSummary struct {
	// RequestID identifies the request within the queue.
	RequestID string
	// ExecutorID identifies the executor within the queue.
	ExecutorID string
	// FixID identifies the fix within the executor.
	FixID string
	// SubmittedAtMs is the earliest retained submission time in Unix milliseconds, or zero if absent.
	SubmittedAtMs int64
	// DispatchedAtMs is the retained tracking-receipt time in Unix milliseconds, or zero if absent.
	DispatchedAtMs int64
	// AvailableAtMs is the earliest retained verified availability time in Unix milliseconds, or zero if absent.
	AvailableAtMs int64
	// ChangeURL is the verified URL associated with AvailableAtMs, or empty if absent.
	ChangeURL string
	// Version is the positive optimistic-lock version.
	Version int32
}
