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

// RequestSummary is the materialized current view of a validation request.
type RequestSummary struct {
	// RequestID is the canonical decimal request identifier, unique within Queue.
	RequestID string
	// Queue is the queue containing the request.
	Queue string
	// URI is the commit validated by the request.
	URI string
	// BaseURI is the incremental-validation baseline and is empty before selection or for a full build.
	BaseURI string
	// ProjectAnalysisEnabled is the retained decision, nil until a known value is projected.
	ProjectAnalysisEnabled *bool
	// State is the current durable request lifecycle state.
	State RequestState
	// RequestVersion is the version of the request state represented by this summary.
	RequestVersion int32
	// StateTimestampMs is when the represented state was first retained, in Unix milliseconds.
	StateTimestampMs int64
	// AcceptedAtMs is the original acceptance timestamp in Unix milliseconds; zero means unknown and a positive value is immutable.
	AcceptedAtMs int64
	// ProjectResultsCompletedAtMs is when project analysis finished or was abandoned, in Unix milliseconds.
	// Zero means unknown and a positive value is immutable.
	ProjectResultsCompletedAtMs int64
	// ProjectCount is the number of recorded project results; zero means none recorded.
	ProjectCount int32
	// BrokenProjectCount counts recorded project results with degree above DegreeGreen.
	BrokenProjectCount int32
	// OutcomeReason is the reason for the represented state; empty means unavailable or inapplicable.
	OutcomeReason RequestOutcomeReason
	// Version is the optimistic-lock version of this materialized view.
	Version int32
}
