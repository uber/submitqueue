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

// ListProjectHistoryRequest selects retained project observations within a queue.
type ListProjectHistoryRequest struct {
	// Queue identifies the configured queue.
	Queue string
	// Project optionally selects one project; empty includes all projects in the queue.
	Project string
	// PageSize is the maximum number of observations; zero selects the default.
	PageSize int32
	// PageToken is the opaque continuation bound to the project filter and request window.
	PageToken string
	// AcceptedAtOrAfterMs is the inclusive request-acceptance bound in Unix milliseconds when supplied.
	AcceptedAtOrAfterMs int64
	// HasAcceptedAtOrAfterMs distinguishes an explicit lower bound from the default zero.
	HasAcceptedAtOrAfterMs bool
	// AcceptedBeforeMs is the exclusive request-acceptance bound in Unix milliseconds when supplied.
	AcceptedBeforeMs int64
	// HasAcceptedBeforeMs distinguishes an explicit upper bound from server now on the first page.
	HasAcceptedBeforeMs bool
}

// ListProjectHistoryResult is one page of retained observations, not complete coverage.
type ListProjectHistoryResult struct {
	// Entries follow descending request-acceptance order, then ascending bytewise project order.
	Entries []ProjectLog
	// NextPageToken continues after the last examined request/project, including requests without observations.
	// Pages can be empty with a continuation; an empty token ends the observed request window.
	NextPageToken string
	// AcceptedAtOrAfterMs is the inclusive request-acceptance window bound in Unix milliseconds.
	AcceptedAtOrAfterMs int64
	// AcceptedBeforeMs is the exclusive request-acceptance window bound in Unix milliseconds.
	AcceptedBeforeMs int64
}
