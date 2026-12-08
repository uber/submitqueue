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

// StageOverrides contains optional configuration grouped by stage.
// Validate the resolved result after applying shared and per-queue overrides.
type StageOverrides struct {
	// Process contains optional configuration for the process stage.
	Process ProcessOverrides `yaml:"process"`

	// BuildSignal contains optional configuration for the build-signal stage.
	BuildSignal BuildSignalOverrides `yaml:"buildSignal"`

	// BuildAnalysis contains optional configuration for the build-analysis stage.
	BuildAnalysis BuildAnalysisOverrides `yaml:"buildAnalysis"`

	// ProjectAnalysis contains optional project-analysis settings.
	ProjectAnalysis ProjectAnalysisOverrides `yaml:"projectAnalysis"`

	// ProjectTrack contains optional project-tracking settings.
	ProjectTrack ProjectTrackOverrides `yaml:"projectTrack"`

	// IssueTrack contains optional configuration for the issue-tracking stage.
	IssueTrack IssueTrackOverrides `yaml:"issueTrack"`

	// FixTrack contains optional configuration for the fix-tracking stage.
	FixTrack FixTrackOverrides `yaml:"fixTrack"`

	// QueueHealthMetrics contains optional queue-health collection settings.
	QueueHealthMetrics MetricsOverrides `yaml:"queueHealthMetrics"`

	// OpenIssueMetrics contains optional open-issue collection settings.
	OpenIssueMetrics MetricsOverrides `yaml:"openIssueMetrics"`

	// BrokenProjectMetrics contains optional broken-project collection settings.
	BrokenProjectMetrics MetricsOverrides `yaml:"brokenProjectMetrics"`

	// SchedulingMetrics contains optional scheduling-health collection settings.
	SchedulingMetrics MetricsOverrides `yaml:"schedulingMetrics"`
}

// Apply copies base and applies each stage's overrides.
func (o StageOverrides) Apply(base Stages) Stages {
	return Stages{
		Process:              o.Process.Apply(base.Process),
		BuildSignal:          o.BuildSignal.Apply(base.BuildSignal),
		BuildAnalysis:        o.BuildAnalysis.Apply(base.BuildAnalysis),
		ProjectAnalysis:      o.ProjectAnalysis.Apply(base.ProjectAnalysis),
		ProjectTrack:         o.ProjectTrack.Apply(base.ProjectTrack),
		IssueTrack:           o.IssueTrack.Apply(base.IssueTrack),
		FixTrack:             o.FixTrack.Apply(base.FixTrack),
		QueueHealthMetrics:   o.QueueHealthMetrics.Apply(base.QueueHealthMetrics),
		OpenIssueMetrics:     o.OpenIssueMetrics.Apply(base.OpenIssueMetrics),
		SchedulingMetrics:    o.SchedulingMetrics.Apply(base.SchedulingMetrics),
		BrokenProjectMetrics: o.BrokenProjectMetrics.Apply(base.BrokenProjectMetrics),
	}
}

// DefaultStages returns independent values for standard stage behavior.
// Providers apply explicit shared and per-queue settings over this baseline.
func DefaultStages() Stages {
	return Stages{
		Process:              defaultProcess(),
		BuildSignal:          defaultBuildSignal(),
		BuildAnalysis:        defaultBuildAnalysis(),
		ProjectAnalysis:      defaultProjectAnalysis(),
		ProjectTrack:         defaultProjectTrack(),
		IssueTrack:           defaultIssueTrack(),
		FixTrack:             defaultFixTrack(),
		QueueHealthMetrics:   defaultMetricsConfig(),
		OpenIssueMetrics:     defaultMetricsConfig(),
		SchedulingMetrics:    defaultMetricsConfig(),
		BrokenProjectMetrics: defaultMetricsConfig(),
	}
}
