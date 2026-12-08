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

package queueconfig

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func testStages() Stages {
	return Stages{
		FixTrack:             defaultFixTrack(),
		QueueHealthMetrics:   defaultMetricsConfig(),
		OpenIssueMetrics:     defaultMetricsConfig(),
		BrokenProjectMetrics: defaultMetricsConfig(),
		SchedulingMetrics:    DefaultStages().SchedulingMetrics,
		Process:              Process{MaxConcurrent: 2, GateWaitDelayMs: 11},
		BuildSignal:          BuildSignal{AcceptedPollDelayMs: 12, RunningPollDelayMs: 13},
		BuildAnalysis:        BuildAnalysis{PollDelayMs: 14},
		ProjectTrack:         ProjectTrack{RecheckDelayMs: 17},
		IssueTrack:           IssueTrack{RecheckDelayMs: 15, RecoveryWaitDelayMs: 16},
	}
}

func TestStagesValidateEveryStage(t *testing.T) {
	valid := testStages()
	require.NoError(t, valid.Validate())

	for _, tt := range []struct {
		name       string
		invalidate func(*Stages)
	}{
		{"process", func(c *Stages) { c.Process = Process{} }},
		{"build signal", func(c *Stages) { c.BuildSignal = BuildSignal{} }},
		{"build analysis", func(c *Stages) { c.BuildAnalysis = BuildAnalysis{} }},
		{"project tracking", func(c *Stages) { c.ProjectTrack = ProjectTrack{} }},
		{"issue tracking", func(c *Stages) { c.IssueTrack = IssueTrack{} }},
		{"fix tracking", func(c *Stages) { c.FixTrack = FixTrack{} }},
		{"queue health metrics", func(c *Stages) { c.QueueHealthMetrics = MetricsConfig{} }},
		{"open issue metrics", func(c *Stages) { c.OpenIssueMetrics = MetricsConfig{} }},
		{"broken project metrics", func(c *Stages) { c.BrokenProjectMetrics = MetricsConfig{} }},
		{"scheduling metrics", func(c *Stages) { c.SchedulingMetrics = MetricsConfig{} }},
		{"zero initial delay", func(c *Stages) { c.FixTrack.InitialPollDelayMs = 0 }},
		{"negative initial delay", func(c *Stages) { c.FixTrack.InitialPollDelayMs = -1 }},
		{"cap below initial delay", func(c *Stages) { c.FixTrack.MaxPollDelayMs = c.FixTrack.InitialPollDelayMs - 1 }},
		{"zero budget", func(c *Stages) { c.FixTrack.MaxPendingChecks = 0 }},
		{"negative budget", func(c *Stages) { c.FixTrack.MaxPendingChecks = -1 }},
		{"zero queue health period", func(c *Stages) { c.QueueHealthMetrics.PeriodMs = 0 }},
		{"negative queue health period", func(c *Stages) { c.QueueHealthMetrics.PeriodMs = -1 }},
		{"zero queue health timeout", func(c *Stages) { c.QueueHealthMetrics.TimeoutMs = 0 }},
		{"negative queue health timeout", func(c *Stages) { c.QueueHealthMetrics.TimeoutMs = -1 }},
		{"zero open issue period", func(c *Stages) { c.OpenIssueMetrics.PeriodMs = 0 }},
		{"negative open issue period", func(c *Stages) { c.OpenIssueMetrics.PeriodMs = -1 }},
		{"zero open issue timeout", func(c *Stages) { c.OpenIssueMetrics.TimeoutMs = 0 }},
		{"negative open issue timeout", func(c *Stages) { c.OpenIssueMetrics.TimeoutMs = -1 }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := valid
			tt.invalidate(&cfg)

			require.Error(t, cfg.Validate())
		})
	}
}
