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
	"fmt"
	"time"
)

// ProjectTrack contains configuration for the project-tracking stage.
type ProjectTrack struct {
	// RecheckDelayMs is the positive delay between project-tracking checks, in milliseconds.
	RecheckDelayMs int64 `json:"recheck_delay_ms" yaml:"recheck_delay_ms"`
}

// Validate checks the project-tracking stage's configuration constraints.
func (c ProjectTrack) Validate() error {
	if c.RecheckDelayMs <= 0 {
		return fmt.Errorf("RecheckDelayMs must be positive, got %d", c.RecheckDelayMs)
	}
	return nil
}

// ProjectTrackOverrides contains optional project-tracking settings.
type ProjectTrackOverrides struct {
	// RecheckDelay overrides the delay before checking project-tracking readiness again.
	RecheckDelay *time.Duration `yaml:"recheckDelay"`
}

// Apply copies base and replaces explicitly supplied settings, truncated to milliseconds.
func (o ProjectTrackOverrides) Apply(base ProjectTrack) ProjectTrack {
	if o.RecheckDelay != nil {
		base.RecheckDelayMs = o.RecheckDelay.Milliseconds()
	}
	return base
}

func defaultProjectTrack() ProjectTrack {
	return ProjectTrack{RecheckDelayMs: (30 * time.Second).Milliseconds()}
}
