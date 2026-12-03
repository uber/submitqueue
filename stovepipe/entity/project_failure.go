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

// ProjectFailure references a retained broken fact in source-request order.
type ProjectFailure struct {
	// Project identifies the project within the queue.
	Project string
	// RequestID identifies the source fact in numeric request order.
	RequestID string
	// URI identifies the commit containing the original fact.
	URI string
	// ObservedAtMs is the fact's original recording timestamp in Unix milliseconds.
	ObservedAtMs int64
}

func NewProjectFailure(fact ValidationFact) (ProjectFailure, error) {
	if fact.Project == "" || fact.URI == "" || fact.CreatedAt <= 0 || math.IsNaN(fact.Degree) || fact.Degree <= DegreeGreen || fact.Degree > DegreeBroken {
		return ProjectFailure{}, fmt.Errorf("project failure requires a project, URI, positive timestamp and degree in (0, 1]")
	}
	if err := id.Validate(fact.RequestID); err != nil {
		return ProjectFailure{}, err
	}
	return ProjectFailure{Project: fact.Project, RequestID: fact.RequestID, URI: fact.URI, ObservedAtMs: fact.CreatedAt}, nil
}
