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

func TestProjectLogValidate(t *testing.T) {
	valid := ProjectLog{Project: "service", RequestID: "10", Degree: DegreeGreen,
		TimestampMs: 2000, StateSource: ProjectStateSourceFact, FirstBrokenRequestID: "9", BrokenSinceMs: 1000}
	for _, test := range []struct {
		name   string
		change func(*ProjectLog)
		valid  bool
	}{
		{name: "green with retained opening", valid: true},
		{name: "green without breakage", valid: true, change: func(l *ProjectLog) { l.FirstBrokenRequestID = ""; l.BrokenSinceMs = 0 }},
		{name: "baseline observation", valid: true, change: func(l *ProjectLog) { l.StateSource = ProjectStateSourceBaselineUnchanged }},
		{name: "repository observation", valid: true, change: func(l *ProjectLog) { l.StateSource = ProjectStateSourceRepositoryGreen }},
		{name: "clock skew", valid: true, change: func(l *ProjectLog) { l.TimestampMs = 500 }},
		{name: "same request opening", valid: true, change: func(l *ProjectLog) { l.FirstBrokenRequestID = l.RequestID; l.Degree = DegreeBroken }},
		{name: "fractional degree", valid: true, change: func(l *ProjectLog) { l.Degree = 0.25 }},
		{name: "broken degree", valid: true, change: func(l *ProjectLog) { l.Degree = DegreeBroken }},
		{name: "empty project", change: func(l *ProjectLog) { l.Project = "" }},
		{name: "noncanonical request", change: func(l *ProjectLog) { l.RequestID = "010" }},
		{name: "overflow request", change: func(l *ProjectLog) { l.RequestID = "9223372036854775808" }},
		{name: "missing request", change: func(l *ProjectLog) { l.RequestID = "" }},
		{name: "invalid opening", change: func(l *ProjectLog) { l.FirstBrokenRequestID = "x" }},
		{name: "newer opening", change: func(l *ProjectLog) { l.FirstBrokenRequestID = "11" }},
		{name: "zero timestamp", change: func(l *ProjectLog) { l.TimestampMs = 0 }},
		{name: "negative timestamp", change: func(l *ProjectLog) { l.TimestampMs = -1 }},
		{name: "zero opening timestamp", change: func(l *ProjectLog) { l.BrokenSinceMs = 0 }},
		{name: "negative opening timestamp", change: func(l *ProjectLog) { l.BrokenSinceMs = -1 }},
		{name: "timestamp without opening", change: func(l *ProjectLog) { l.FirstBrokenRequestID = "" }},
		{name: "broken degree without opening", change: func(l *ProjectLog) { l.Degree = DegreeBroken; l.FirstBrokenRequestID = ""; l.BrokenSinceMs = 0 }},
		{name: "NaN degree", change: func(l *ProjectLog) { l.Degree = math.NaN() }},
		{name: "infinite degree", change: func(l *ProjectLog) { l.Degree = math.Inf(1) }},
		{name: "negative degree", change: func(l *ProjectLog) { l.Degree = -0.1 }},
		{name: "oversized degree", change: func(l *ProjectLog) { l.Degree = 1.1 }},
		{name: "unset source", change: func(l *ProjectLog) { l.StateSource = ProjectStateSourceUnknown }},
		{name: "invalid source", change: func(l *ProjectLog) { l.StateSource = "other" }},
		{name: "broken repository inference", change: func(l *ProjectLog) { l.Degree = DegreeBroken; l.StateSource = ProjectStateSourceRepositoryGreen }},
		{name: "broken baseline inference", change: func(l *ProjectLog) { l.Degree = DegreePartial; l.StateSource = ProjectStateSourceBaselineUnchanged }},
	} {
		t.Run(test.name, func(t *testing.T) {
			log := valid
			if test.change != nil {
				test.change(&log)
			}
			if test.valid {
				require.NoError(t, log.Validate())
			} else {
				require.Error(t, log.Validate())
			}
		})
	}
}
