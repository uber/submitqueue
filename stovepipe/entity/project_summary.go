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

// ProjectSummary is the latest observed project result within a queue.
// Green summaries remain present to reject older observations.
type ProjectSummary struct {
	// Project identifies the project within the queue.
	Project string
	// Degree is the observed breakage degree in [0, 1]; zero is green.
	Degree float64
	// RequestID identifies the source observation in queue ingest order.
	RequestID string
	// ObservedAtMs is the source result's recording timestamp in Unix milliseconds.
	ObservedAtMs int64
	// FirstBrokenRequestID identifies the current broken period; empty when green.
	FirstBrokenRequestID string
	// BrokenSinceMs is the current broken period's start in Unix milliseconds; zero when green.
	BrokenSinceMs int64
	// LastGreenRequestID identifies the newest retained project-green result; empty if unknown.
	LastGreenRequestID string
	// Version is the positive optimistic-lock version of this projection.
	Version int32
}

func (s ProjectSummary) Validate() error {
	if s.Project == "" || math.IsNaN(s.Degree) || s.Degree < DegreeGreen || s.Degree > DegreeBroken {
		return fmt.Errorf("project summary requires a project and degree in [0, 1]")
	}
	if err := id.Validate(s.RequestID); err != nil {
		return fmt.Errorf("invalid project summary request ID: %w", err)
	}
	if s.LastGreenRequestID != "" {
		order, err := id.Compare(s.LastGreenRequestID, s.RequestID)
		if err != nil || order > 0 {
			return fmt.Errorf("project recovery must not follow its latest observation")
		}
	}
	if s.ObservedAtMs <= 0 || s.Version <= 0 {
		return fmt.Errorf("project summary requires a positive observation timestamp and version")
	}
	if s.Degree == DegreeGreen {
		if s.FirstBrokenRequestID != "" || s.BrokenSinceMs != 0 {
			return fmt.Errorf("green project summary must not retain an active broken period")
		}
		return nil
	}

	if s.LastGreenRequestID != "" {
		order, err := id.Compare(s.FirstBrokenRequestID, s.LastGreenRequestID)
		if err != nil || order <= 0 {
			return fmt.Errorf("project broken period must follow its project-green result")
		}
	}
	order, err := id.Compare(s.FirstBrokenRequestID, s.RequestID)
	if err != nil {
		return fmt.Errorf("invalid project summary broken-period request ID: %w", err)
	}
	if order > 0 || s.BrokenSinceMs <= 0 {
		return fmt.Errorf("project summary requires a positive broken timestamp and an opening no newer than its observation")
	}
	return nil
}
