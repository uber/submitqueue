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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestProjectTrackingStateValidate(t *testing.T) {
	for _, tt := range []struct {
		name    string
		change  func(*ProjectTrackingState)
		invalid bool
	}{
		{name: "refreshing"},
		{name: "finalizing", change: func(s *ProjectTrackingState) { s.Phase = ProjectTrackingPhaseFinalizing }},
		{name: "finalized", change: func(s *ProjectTrackingState) { s.Phase = ProjectTrackingPhaseFinalized }},
		{name: "abandoning", change: func(s *ProjectTrackingState) { s.Phase = ProjectTrackingPhaseAbandoning }},
		{name: "abandoned", change: func(s *ProjectTrackingState) { s.Phase = ProjectTrackingPhaseAbandoned }},
		{name: "current project", change: func(s *ProjectTrackingState) { s.CursorProject = "service" }},
		{name: "missing request", change: func(s *ProjectTrackingState) { s.RequestID = int64(0) }, invalid: true},
		{name: "invalid request", change: func(s *ProjectTrackingState) { s.RequestID = int64(-1) }, invalid: true},
		{name: "zero version", change: func(s *ProjectTrackingState) { s.Version = 0 }, invalid: true},
		{name: "negative version", change: func(s *ProjectTrackingState) { s.Version = -1 }, invalid: true},
		{name: "unset phase", change: func(s *ProjectTrackingState) { s.Phase = ProjectTrackingPhaseUnknown }, invalid: true},
		{name: "invalid phase", change: func(s *ProjectTrackingState) { s.Phase = "invalid" }, invalid: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			state := ProjectTrackingState{RequestID: int64(10), Phase: ProjectTrackingPhaseRefreshing, Version: 1}
			if tt.change != nil {
				tt.change(&state)
			}
			if tt.invalid {
				require.Error(t, state.Validate())
			} else {
				require.NoError(t, state.Validate())
			}
		})
	}
}
