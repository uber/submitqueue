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

// ListFixAttemptsByRequestIDRequest selects a page of fix milestones for one request.
type ListFixAttemptsByRequestIDRequest struct {
	// Queue scopes RequestID.
	Queue string
	// RequestID identifies the request within Queue.
	RequestID string
	// PageSize is the maximum number of results; zero uses the default.
	PageSize int32
	// PageToken is an opaque continuation; empty starts at the first entry.
	PageToken string
}

// ListFixAttemptsByRequestIDResult contains retained fix milestones.
type ListFixAttemptsByRequestIDResult struct {
	// FixAttempts are ordered by bytewise executor ID and then fix ID.
	FixAttempts []FixSummary
	// NextPageToken is empty if no further entry was observed.
	NextPageToken string
}
