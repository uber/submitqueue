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

// ProjectAnalysis controls project analysis and its dependent tracking.
type ProjectAnalysis struct {
	// Enabled selects project analysis and tracking at admission.
	// Requests retain this setting for their lifetime.
	Enabled bool `json:"enabled" yaml:"enabled"`
}

// ProjectAnalysisOverrides contains optional project-analysis settings.
type ProjectAnalysisOverrides struct {
	// Enabled overrides the queue's inherited project-analysis policy.
	Enabled *bool `yaml:"enabled"`
}

// Apply copies base and replaces explicitly supplied settings.
func (o ProjectAnalysisOverrides) Apply(base ProjectAnalysis) ProjectAnalysis {
	if o.Enabled != nil {
		base.Enabled = *o.Enabled
	}
	return base
}

func defaultProjectAnalysis() ProjectAnalysis {
	return ProjectAnalysis{}
}
