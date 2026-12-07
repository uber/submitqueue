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

import "encoding/json"

// FixReport is an immutable callback from a repair executor; it need not describe a terminal outcome.
type FixReport struct {
	// Queue scopes the repair submission and its reports.
	Queue string
	// ExecutorID scopes the opaque FixID within the queue.
	ExecutorID string
	// FixID is the executor-issued identifier shared by the associated submissions.
	FixID string
	// ReportID identifies one immutable occurrence within the fix; empty denotes the original singleton.
	ReportID string
	// Payload is an executor-owned JSON object, at most 256 KiB.
	Payload json.RawMessage
}

// FixState is the observed lifecycle of one accepted fix.
type FixState string

const (
	FixStateSkipped      FixState = "skipped"
	FixStatePending      FixState = "pending"
	FixStateSucceeded    FixState = "succeeded"
	FixStateFailed       FixState = "failed"
	FixStateInconclusive FixState = "inconclusive"
)

// FixObservation is a complete snapshot of an executor's known outcome.
type FixObservation struct {
	// State is pending until the executor has a terminal outcome.
	State FixState `json:"state"`
	// ChangeURLs contains stable canonical URLs for all known published or existing changes for this fix.
	ChangeURLs []string `json:"change_urls,omitempty"`
	// ExistingChangeURLs is the subset identified as pre-existing rather than newly published.
	ExistingChangeURLs []string `json:"existing_change_urls,omitempty"`
	// Reason is a stable outcome detail, empty when none is available.
	Reason string `json:"reason,omitempty"`
}

// FixAvailability records the first verified observation of one change URL.
type FixAvailability struct {
	// Reused indicates that the executor explicitly identified an existing change.
	Reused bool `json:"reused,omitempty"`
}

// FixReportProgress is the observed outcome and polling budget of one callback occurrence.
type FixReportProgress struct {
	// FixObservation contains only the outcome of this report.
	FixObservation
	// Checks counts automatic observations or terminal dispositions; manual observations do not consume the poll budget.
	Checks int32 `json:"checks"`
	// NextCheckAt is the earliest next poll in Unix milliseconds, or zero if no poll is scheduled.
	NextCheckAt int64 `json:"next_check_at,omitempty"`
}

// FixTrackingState is a versioned snapshot shared by the reports of one fix.
type FixTrackingState struct {
	// FixObservation is the most recent outcome of the unnamed report.
	FixObservation
	// Availability retains the first observation per distinct change URL, even if a later snapshot omits it.
	Availability map[string]FixAvailability `json:"availability,omitempty"`
	// NextCheckAt is the unnamed report's earliest next poll in Unix milliseconds, or zero if none is scheduled.
	NextCheckAt int64 `json:"next_check_at,omitempty"`
	// Reports contains the independent progress of named reports, keyed by occurrence ID.
	Reports map[string]FixReportProgress `json:"reports,omitempty"`
	// UnnamedChecks is the automatic poll budget used by the unnamed report.
	UnnamedChecks int32 `json:"unnamed_checks,omitempty"`
	// Version guards replacement of the entire snapshot, including shared availability.
	Version int32 `json:"-"`
}
