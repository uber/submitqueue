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
	"math"

	"github.com/uber/submitqueue/platform/base/id"
)

// ProjectStateSource identifies the evidence used to determine a project's state.
type ProjectStateSource string

const (
	// ProjectStateSourceUnknown is the unset source.
	ProjectStateSourceUnknown ProjectStateSource = ""
	// ProjectStateSourceFact identifies an explicit retained project fact.
	ProjectStateSourceFact ProjectStateSource = "project_fact"
	// ProjectStateSourceBaselineUnchanged identifies absence from a completed baseline comparison.
	ProjectStateSourceBaselineUnchanged ProjectStateSource = "baseline_unchanged"
	// ProjectStateSourceRepositoryGreen identifies repository-wide success.
	ProjectStateSourceRepositoryGreen ProjectStateSource = "repository_green"
)

// ProjectLog is an immutable degree observation identified by project and request within a queue.
// An observation that ends a breakage retains its opening even though the current summary clears it.
type ProjectLog struct {
	// Project identifies the project within the queue.
	Project string
	// RequestID identifies the request responsible for this occurrence.
	RequestID string
	// Degree is the observed breakage degree in [0, 1]; zero is green.
	Degree float64
	// TimestampMs is when this occurrence was first retained, in Unix milliseconds.
	TimestampMs int64
	// StateSource identifies the evidence used to determine the recorded state.
	StateSource ProjectStateSource
	// FirstBrokenRequestID identifies the associated breakage's opening; empty when none applies.
	FirstBrokenRequestID string
	// BrokenSinceMs is when the associated breakage was first observed, in Unix milliseconds; zero when none applies.
	BrokenSinceMs int64
}

// Validate checks observation identity, degree, and optional breakage opening.
func (l ProjectLog) Validate() error {
	if l.Project == "" {
		return fmt.Errorf("project log requires a project")
	}
	if err := id.Validate(l.RequestID); err != nil {
		return fmt.Errorf("invalid project log request ID: %w", err)
	}
	if l.TimestampMs <= 0 {
		return fmt.Errorf("project log requires a positive timestamp")
	}
	if math.IsNaN(l.Degree) || l.Degree < DegreeGreen || l.Degree > DegreeBroken {
		return fmt.Errorf("project log degree must be in [0, 1]")
	}
	switch l.StateSource {
	case ProjectStateSourceFact:
	case ProjectStateSourceBaselineUnchanged, ProjectStateSourceRepositoryGreen:
		if l.Degree != DegreeGreen {
			return fmt.Errorf("inferred project state must have a green degree")
		}
	default:
		return fmt.Errorf("invalid project state source %q", l.StateSource)
	}
	if l.FirstBrokenRequestID == "" {
		if l.BrokenSinceMs != 0 {
			return fmt.Errorf("project log opening timestamp requires an opening request")
		}
		if l.Degree != DegreeGreen {
			return fmt.Errorf("broken project observation requires an opening request")
		}
		return nil
	}
	order, err := id.Compare(l.FirstBrokenRequestID, l.RequestID)
	if err != nil {
		return fmt.Errorf("invalid project log opening: %w", err)
	}
	if order > 0 || l.BrokenSinceMs <= 0 {
		return fmt.Errorf("project log requires a positive opening timestamp and an opening no newer than its request")
	}
	return nil
}
