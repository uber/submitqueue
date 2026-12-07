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

// FixTrack is the observation policy for retained fix reports.
type FixTrack struct {
	// ManualWake disables automatic rechecks of pending reports; the zero value enables polling.
	ManualWake bool `json:"manual_wake" yaml:"manual_wake"`
}

// FixTrackOverrides contains optional configuration for fix tracking.
type FixTrackOverrides struct {
	// ManualWake overrides the queue's inherited wake policy when present.
	ManualWake *bool `yaml:"manualWake"`
}

// Apply copies base and replaces only explicitly supplied settings.
func (o FixTrackOverrides) Apply(base FixTrack) FixTrack {
	if o.ManualWake != nil {
		base.ManualWake = *o.ManualWake
	}
	return base
}
