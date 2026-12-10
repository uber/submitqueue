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

package entity

import "encoding/json"

// RequestState defines the internal state of a Stovepipe validation request as it moves
// through the pipeline. States are internal and used to implement a state machine; a
// customer-facing status type may be layered on top later, as in SubmitQueue.
type RequestState string

const (
	// RequestStateUnknown is the unreachable zero value. It is set by default when the
	// structure is initialized and should never be seen in the system.
	RequestStateUnknown RequestState = ""
	// RequestStateAccepted is the initial state of a request: a new commit has been observed
	// for the queue. Its strategy is either unspecified or explicitly full.
	RequestStateAccepted RequestState = "accepted"
	// RequestStateProcessing means process admitted the request, recorded build strategy and
	// baseline, and published to build.
	RequestStateProcessing RequestState = "processing"
	// RequestStateSuperseded means process skipped the request because a newer head exists.
	RequestStateSuperseded RequestState = "superseded"
	// RequestStateSucceeded means the build validating this request's commit reached a
	// successful terminal status.
	RequestStateSucceeded RequestState = "succeeded"
	// RequestStateFailed means the build validating this request's commit reached an
	// unsuccessful terminal status, or the request could never complete and was forced to a
	// conservative unsuccessful outcome (see workflow.md's fail-closed posture).
	RequestStateFailed RequestState = "failed"
	// RequestStateCancelled means the build validating this request's commit was cancelled
	// before reaching a verdict. Distinct from failed: what a cancellation implies for
	// greenness is decided where greenness is recorded, not here.
	RequestStateCancelled RequestState = "cancelled"
)

// IsTerminal returns true if the state is one the pipeline never advances past: superseded (a
// newer head preempted this request before it was validated) or one of the three build
// outcomes. Greenness derived from an outcome is a separate fact recorded against the URI, so
// it is not part of this lifecycle.
func (s RequestState) IsTerminal() bool {
	switch s {
	case RequestStateSuperseded, RequestStateSucceeded, RequestStateFailed, RequestStateCancelled:
		return true
	default:
		return false
	}
}

// HasBuildOutcome returns true if the state records the terminal status of this request's
// build: succeeded, failed, or cancelled. Superseded requests never ran a build, so they are
// terminal without an outcome.
func (s RequestState) HasBuildOutcome() bool {
	switch s {
	case RequestStateSucceeded, RequestStateFailed, RequestStateCancelled:
		return true
	default:
		return false
	}
}

// BuildStrategy defines how build validates the request's commit.
type BuildStrategy string

const (
	// BuildStrategyUnknown leaves validation scope unspecified until admission.
	BuildStrategyUnknown BuildStrategy = ""
	// BuildStrategyIncrementalSinceGreen validates only the delta since the pinned baseline URI.
	BuildStrategyIncrementalSinceGreen BuildStrategy = "incremental_since_green"
	// BuildStrategyFull validates the whole repo from scratch.
	BuildStrategyFull BuildStrategy = "full"
)

// Request represents a single validation of a queue at a particular commit. The queue reports
// a newly observed commit, Stovepipe mints a Request (identity scoped by the queue), and
// the request flows through the pipeline accumulating state.
type Request struct {
	// ****************
	// Immutable fields, fixed at request entity creation
	// ****************

	// ID is the canonical decimal request identifier, unique within Queue.
	ID string `json:"id"`
	// Queue is the name of the queue (a named repo+ref) being validated. Together with ID it
	// identifies the request and is the stable handle the ingest caller supplies.
	Queue string `json:"queue"`
	// URI is the opaque, VCS-agnostic locator of the commit under validation, as produced by the
	// SourceControl extension.
	URI string `json:"uri"`

	// ****************
	// Validation scope — immutable once processing
	// ****************

	// BuildStrategy is the validation scope. Full on an accepted request is an explicit override.
	BuildStrategy BuildStrategy `json:"build_strategy"`
	// BaseURI is the base URI to be used for this request when the strategy is incremental.
	// Empty for full builds and cold start.
	BaseURI string `json:"base_uri"`

	// ProjectAnalysisEnabled is the decision retained before tracking registration.
	// Once recorded it is immutable; nil means no decision was recorded.
	ProjectAnalysisEnabled *bool `json:"project_analysis_enabled,omitempty"`

	// ****************
	// Following fields could be changed throughout the lifecycle of the request
	// ****************

	// State is the current state of the request in the pipeline.
	State RequestState `json:"state"`
	// BuildID identifies the associated CI build and is empty before it is triggered.
	BuildID string `json:"build_id"`
	// TerminalBuildID is the build that established this request's terminal
	// state. It is empty when no build established the terminal state.
	TerminalBuildID string `json:"terminal_build_id"`
	// OutcomeReason is the durable reason for the current terminal state. It is empty while
	// the request is nonterminal and on requests made terminal before reasons were persisted.
	OutcomeReason RequestOutcomeReason `json:"outcome_reason"`
	// Version is the version of the object. It is used for optimistic locking.
	// Versioning starts at 1 and is incremented for each change to the object.
	Version int32 `json:"version"`
	// Metadata contains namespaced extension state retained across lifecycle transitions.
	Metadata map[string]json.RawMessage `json:"metadata,omitempty"`
}
