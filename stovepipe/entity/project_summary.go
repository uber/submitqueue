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

// ProjectSummary retains a project's latest applied state and any active breakage within a queue.
// A green summary does not imply that every later request assessed the project.
type ProjectSummary struct {
	// Project identifies the project within the queue.
	Project string
	// Degree is the observed breakage degree in [0, 1]; zero is green.
	Degree float64
	// RequestID identifies the latest applied request in queue ingest order.
	RequestID string
	// ChangedAtMs is when this state was first recorded or last changed, in Unix milliseconds.
	ChangedAtMs int64
	// FirstBrokenRequestID identifies the current broken period; empty when green.
	FirstBrokenRequestID string
	// BrokenSinceMs is when the current broken period was recorded, in Unix milliseconds; zero when green.
	BrokenSinceMs int64
	// Version is the positive optimistic-lock version of this projection.
	Version int32
}

func (s ProjectSummary) Validate() error {
	if s.Project == "" {
		return fmt.Errorf("project summary requires a project")
	}

	if math.IsNaN(s.Degree) || s.Degree < DegreeGreen || s.Degree > DegreeBroken {
		return fmt.Errorf("project summary degree must be in [0, 1]")
	}

	if err := id.Validate(s.RequestID); err != nil {
		return fmt.Errorf("invalid project summary request ID: %w", err)
	}

	if s.ChangedAtMs <= 0 || s.Version <= 0 {
		return fmt.Errorf("project summary requires a positive transition timestamp and version")
	}

	if s.Degree == DegreeGreen {
		if s.FirstBrokenRequestID != "" || s.BrokenSinceMs != 0 {
			return fmt.Errorf("green project summary must not retain an active broken period")
		}
		return nil
	}

	order, err := id.Compare(s.FirstBrokenRequestID, s.RequestID)
	if err != nil {
		return fmt.Errorf("invalid project summary broken-period request ID: %w", err)
	}

	if order > 0 || s.BrokenSinceMs <= 0 {
		return fmt.Errorf("project summary requires a positive broken timestamp and an opening no newer than its latest request")
	}

	return nil
}
