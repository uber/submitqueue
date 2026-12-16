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
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestProjectSummaryValidate(t *testing.T) {
	for _, tt := range []struct {
		name    string
		change  func(*ProjectSummary)
		invalid bool
	}{
		{name: "broken"},
		{name: "partial", change: func(s *ProjectSummary) { s.Degree = DegreePartial }},
		{name: "green without a broken period", change: func(s *ProjectSummary) {
			s.Degree = DegreeGreen
			s.FirstBrokenRequestID = int64(0)
			s.BrokenSinceMs = 0
		}},
		{name: "opening request", change: func(s *ProjectSummary) { s.FirstBrokenRequestID = s.RequestID }},
		{name: "empty project", change: func(s *ProjectSummary) { s.Project = "" }, invalid: true},
		{name: "negative degree", change: func(s *ProjectSummary) { s.Degree = -0.1 }, invalid: true},
		{name: "degree above one", change: func(s *ProjectSummary) { s.Degree = 1.1 }, invalid: true},
		{name: "not a number", change: func(s *ProjectSummary) { s.Degree = math.NaN() }, invalid: true},
		{name: "positive infinity", change: func(s *ProjectSummary) { s.Degree = math.Inf(1) }, invalid: true},
		{name: "negative infinity", change: func(s *ProjectSummary) { s.Degree = math.Inf(-1) }, invalid: true},
		{name: "invalid request ID", change: func(s *ProjectSummary) { s.RequestID = int64(-1) }, invalid: true},
		{name: "invalid timestamp", change: func(s *ProjectSummary) { s.ChangedAtMs = 0 }, invalid: true},
		{name: "invalid version", change: func(s *ProjectSummary) { s.Version = 0 }, invalid: true},
		{name: "missing broken period", change: func(s *ProjectSummary) { s.FirstBrokenRequestID = int64(0) }, invalid: true},
		{name: "future broken period", change: func(s *ProjectSummary) { s.FirstBrokenRequestID = int64(3) }, invalid: true},
		{name: "missing broken timestamp", change: func(s *ProjectSummary) { s.BrokenSinceMs = 0 }, invalid: true},
		{name: "green with broken reference", change: func(s *ProjectSummary) {
			s.Degree = DegreeGreen
			s.BrokenSinceMs = 0
		}, invalid: true},
		{name: "green with broken timestamp", change: func(s *ProjectSummary) {
			s.Degree = DegreeGreen
			s.FirstBrokenRequestID = int64(0)
		}, invalid: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			summary := ProjectSummary{Project: "service", Degree: DegreeBroken, RequestID: int64(2), ChangedAtMs: 1000,
				FirstBrokenRequestID: int64(1), BrokenSinceMs: 1000, Version: 1}
			if tt.change != nil {
				tt.change(&summary)
			}
			if tt.invalid {
				require.Error(t, summary.Validate())
			} else {
				require.NoError(t, summary.Validate())
			}
		})
	}
}
