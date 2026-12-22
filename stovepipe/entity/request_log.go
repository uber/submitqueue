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

import "fmt"

// RequestEvent identifies a retained occurrence that does not change request state.
type RequestEvent string

const (
	// RequestEventUnknown is the unset event value.
	RequestEventUnknown RequestEvent = ""
	// RequestEventAdmitted records that a request was admitted for validation.
	RequestEventAdmitted RequestEvent = "admitted"
	// RequestEventBuildTriggered records that a build was durably accepted.
	RequestEventBuildTriggered RequestEvent = "build_triggered"
	// RequestEventBuildFinished records that a build first reached a terminal status.
	RequestEventBuildFinished RequestEvent = "build_finished"
	// RequestEventValidationFactRecorded records that an immutable validation verdict was established.
	RequestEventValidationFactRecorded RequestEvent = "validation_fact_recorded"
	// RequestEventProjectFactsRecorded records that all project validation facts for a request were established.
	RequestEventProjectFactsRecorded RequestEvent = "project_facts_recorded"
	// RequestEventProjectIssuesRecorded records completed project-issue attribution for a request.
	RequestEventProjectIssuesRecorded RequestEvent = "project_issues_recorded"
	// RequestEventProjectAnalysisCompleted records that project status and issue attribution are complete.
	RequestEventProjectAnalysisCompleted RequestEvent = "project_analysis_completed"
	// RequestEventProjectAnalysisAbandoned records unfinished project analysis after primary processing stopped.
	RequestEventProjectAnalysisAbandoned RequestEvent = "project_analysis_abandoned"
	// RequestEventGreenProjectIndexFinished records the outcome of indexing a request's green project facts.
	RequestEventGreenProjectIndexFinished RequestEvent = "green_project_index_finished"
	// RequestEventRecordAbandoned records that record-stage work stopped after exhausting retries.
	RequestEventRecordAbandoned RequestEvent = "record_abandoned"
	// RequestEventBuildAnalysisAbandoned records incomplete build analysis, not a validation outcome.
	RequestEventBuildAnalysisAbandoned RequestEvent = "build_analysis_abandoned"
	// RequestEventBuildAnalysisCompleted records completed issue analysis for the winning terminal build.
	RequestEventBuildAnalysisCompleted RequestEvent = "build_analysis_completed"
	// RequestEventIssueTrackingStarted records the start of per-request issue result recording.
	RequestEventIssueTrackingStarted RequestEvent = "issue_tracking_started"
	// RequestEventIssuesReconciled records completed final issue reconciliation for a build.
	RequestEventIssuesReconciled RequestEvent = "issues_reconciled"
	// RequestEventIssueTrackingAbandoned records unfinished issue reconciliation after primary processing stopped.
	RequestEventIssueTrackingAbandoned RequestEvent = "issue_tracking_abandoned"
	// RequestEventFixSubmitted records an identified repair attempt associated with a build issue.
	RequestEventFixSubmitted RequestEvent = "fix_submitted"
	// RequestEventFixDispatched records receipt of tracking information for a fix associated with the request.
	RequestEventFixDispatched RequestEvent = "fix_dispatched"
	// RequestEventFixAvailable records a verified change associated with an accepted fix.
	RequestEventFixAvailable RequestEvent = "fix_available"
	// RequestEventFixSubmissionSkipped records a repair decision with no eligible open issue.
	RequestEventFixSubmissionSkipped RequestEvent = "fix_submission_skipped"
	// RequestEventFixSubmissionAbandoned records stopped repair submission with an unknown acceptance outcome.
	RequestEventFixSubmissionAbandoned RequestEvent = "fix_submission_abandoned"
)

// GreenProjectIndexOutcome describes a finished indexing pass for a request.
type GreenProjectIndexOutcome string

const (
	// GreenProjectIndexOutcomeUnknown is the unset outcome.
	GreenProjectIndexOutcomeUnknown GreenProjectIndexOutcome = ""
	// GreenProjectIndexOutcomeIndexed means all recorded passes were indexed for a lineage.
	GreenProjectIndexOutcomeIndexed GreenProjectIndexOutcome = "indexed"
	// GreenProjectIndexOutcomeNoGreenFacts means the request had no recorded project passes.
	GreenProjectIndexOutcomeNoGreenFacts GreenProjectIndexOutcome = "no_green_facts"
	// GreenProjectIndexOutcomeOffTrunk means the request's change was not on the ordered trunk.
	GreenProjectIndexOutcomeOffTrunk GreenProjectIndexOutcome = "off_trunk"
)

// RequestOutcomeReason identifies the durable domain reason for a terminal request state.
type RequestOutcomeReason string

const (
	// RequestOutcomeReasonUnknown is the unset outcome reason.
	RequestOutcomeReasonUnknown RequestOutcomeReason = ""
	// RequestOutcomeReasonBuildSucceeded indicates that the request's build succeeded.
	RequestOutcomeReasonBuildSucceeded RequestOutcomeReason = "build_succeeded"
	// RequestOutcomeReasonBuildFailed indicates that the request's build failed.
	RequestOutcomeReasonBuildFailed RequestOutcomeReason = "build_failed"
	// RequestOutcomeReasonBuildCancelled indicates that the request's build was cancelled.
	RequestOutcomeReasonBuildCancelled RequestOutcomeReason = "build_cancelled"
	// RequestOutcomeReasonProcessingFailed indicates that validation could not be prepared.
	RequestOutcomeReasonProcessingFailed RequestOutcomeReason = "processing_failed"
	// RequestOutcomeReasonBuildPollingExhausted indicates that build status could not be resolved.
	RequestOutcomeReasonBuildPollingExhausted RequestOutcomeReason = "build_polling_exhausted"
	// RequestOutcomeReasonValidationTimeout indicates that validation exceeded its allowed duration.
	RequestOutcomeReasonValidationTimeout RequestOutcomeReason = "validation_timeout"
	// RequestOutcomeReasonSupersededByNewerHead indicates that a newer request replaced this one.
	RequestOutcomeReasonSupersededByNewerHead RequestOutcomeReason = "superseded_by_newer_head"
)

// RequestLog is one immutable request state or explanatory lifecycle occurrence.
type RequestLog struct {
	// ID is the stable identity of the occurrence within the request.
	ID string `json:"id"`
	// Queue is the logical queue containing the request and scopes RequestID.
	Queue string `json:"queue"`
	// RequestID identifies the request whose log contains this record.
	RequestID string `json:"request_id"`
	// TimestampMs is when the occurrence was first retained, in Unix milliseconds.
	TimestampMs int64 `json:"timestamp_ms"`
	// State is the durable request state recorded by a state record and is unset on an event record.
	State RequestState `json:"state"`
	// Event identifies the occurrence recorded by an event record and is unset on a state record.
	Event RequestEvent `json:"event"`
	// RequestVersion is the durable request version recorded by a state record and is zero on an event record.
	RequestVersion int32 `json:"request_version"`
	// OutcomeReason is the durable domain reason for a terminal request state and is otherwise unset.
	OutcomeReason RequestOutcomeReason `json:"outcome_reason"`
	// Metadata contains optional occurrence context; nil and empty maps are equivalent.
	Metadata map[string]string `json:"metadata"`
}

// Validate verifies the invariants required for a newly persisted request log.
func (e RequestLog) Validate() error {
	if e.ID == "" {
		return fmt.Errorf("request log ID must not be empty")
	}
	if e.Queue == "" {
		return fmt.Errorf("request log queue must not be empty")
	}
	if e.RequestID == "" {
		return fmt.Errorf("request log request ID must not be empty")
	}
	if e.TimestampMs <= 0 {
		return fmt.Errorf("request log timestamp must be positive")
	}
	if (e.State == RequestStateUnknown) == (e.Event == RequestEventUnknown) {
		return fmt.Errorf("request log must contain exactly one of state and event")
	}
	if e.State != RequestStateUnknown {
		return e.validateState()
	}
	return e.validateEvent()
}

func (e RequestLog) validateState() error {
	if e.RequestVersion <= 0 {
		return fmt.Errorf("state log must have a positive request version")
	}
	switch e.State {
	case RequestStateAccepted, RequestStateProcessing:
		if e.OutcomeReason != RequestOutcomeReasonUnknown {
			return fmt.Errorf("non-terminal state log must not contain terminal context")
		}
	case RequestStateSuperseded:
		if e.OutcomeReason != RequestOutcomeReasonSupersededByNewerHead {
			return fmt.Errorf("superseded state log has invalid outcome context")
		}
	case RequestStateSucceeded:
		if e.OutcomeReason != RequestOutcomeReasonBuildSucceeded {
			return fmt.Errorf("succeeded state log has invalid outcome context")
		}
	case RequestStateFailed:
		if !isFailureReason(e.OutcomeReason) {
			return fmt.Errorf("failed state log has invalid outcome context")
		}
	case RequestStateCancelled:
		if e.OutcomeReason != RequestOutcomeReasonBuildCancelled {
			return fmt.Errorf("cancelled state log has invalid outcome context")
		}
	default:
		return fmt.Errorf("unknown request state %q", e.State)
	}
	return nil
}

func (e RequestLog) validateEvent() error {
	if e.RequestVersion != 0 || e.OutcomeReason != RequestOutcomeReasonUnknown {
		return fmt.Errorf("event log must not contain request-state context")
	}
	switch e.Event {
	case RequestEventAdmitted, RequestEventBuildTriggered, RequestEventBuildFinished, RequestEventValidationFactRecorded,
		RequestEventProjectFactsRecorded, RequestEventProjectIssuesRecorded, RequestEventProjectAnalysisCompleted, RequestEventProjectAnalysisAbandoned,
		RequestEventGreenProjectIndexFinished, RequestEventRecordAbandoned, RequestEventBuildAnalysisAbandoned, RequestEventBuildAnalysisCompleted,
		RequestEventIssueTrackingStarted, RequestEventIssuesReconciled, RequestEventIssueTrackingAbandoned,
		RequestEventFixSubmitted, RequestEventFixDispatched, RequestEventFixAvailable, RequestEventFixSubmissionSkipped, RequestEventFixSubmissionAbandoned:
	default:
		return fmt.Errorf("unknown request event %q", e.Event)
	}
	return nil
}

func isFailureReason(reason RequestOutcomeReason) bool {
	switch reason {
	case RequestOutcomeReasonBuildFailed,
		RequestOutcomeReasonProcessingFailed,
		RequestOutcomeReasonBuildPollingExhausted,
		RequestOutcomeReasonValidationTimeout:
		return true
	default:
		return false
	}
}
