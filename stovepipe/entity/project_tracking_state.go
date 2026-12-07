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

import (
	"fmt"

	"github.com/uber/submitqueue/platform/base/id"
)

// ProjectTrackingPhase identifies the work represented by a project-tracking checkpoint.
type ProjectTrackingPhase string

const (
	// ProjectTrackingPhaseUnknown is the unset phase.
	ProjectTrackingPhaseUnknown ProjectTrackingPhase = ""
	// ProjectTrackingPhaseRefreshing represents application of retained project results.
	ProjectTrackingPhaseRefreshing ProjectTrackingPhase = "refreshing"
	// ProjectTrackingPhaseFinalizing represents reconciliation of remaining broken projects.
	ProjectTrackingPhaseFinalizing ProjectTrackingPhase = "finalizing"
	// ProjectTrackingPhaseFinalized marks a finished request.
	ProjectTrackingPhaseFinalized ProjectTrackingPhase = "finalized"
	// ProjectTrackingPhaseAbandoning represents unfinished work being stopped.
	ProjectTrackingPhaseAbandoning ProjectTrackingPhase = "abandoning"
	// ProjectTrackingPhaseAbandoned marks work stopped without completing its range.
	ProjectTrackingPhaseAbandoned ProjectTrackingPhase = "abandoned"
)

// ProjectTrackingState is the queue-scoped source boundary and resumable project cursor.
type ProjectTrackingState struct {
	// RequestID identifies the current or most recently finished request.
	RequestID string `json:"request_id"`
	// CursorProject identifies the current project, revisited on continuation.
	// Empty starts the current phase's range.
	CursorProject string `json:"cursor_project"`
	// Phase identifies active, finalized, or abandoned work.
	Phase ProjectTrackingPhase `json:"phase"`
	// Version is the positive optimistic-lock version of this checkpoint.
	Version int32 `json:"version"`
}

func (s ProjectTrackingState) Validate() error {
	if err := id.Validate(s.RequestID); err != nil {
		return fmt.Errorf("invalid project tracking request ID: %w", err)
	}

	if s.Version <= 0 {
		return fmt.Errorf("project tracking requires a positive version")
	}

	switch s.Phase {
	case ProjectTrackingPhaseRefreshing, ProjectTrackingPhaseFinalizing, ProjectTrackingPhaseFinalized,
		ProjectTrackingPhaseAbandoning, ProjectTrackingPhaseAbandoned:
		return nil
	default:
		return fmt.Errorf("invalid project tracking phase %q", s.Phase)
	}
}
