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

// FixTrack is the observation policy for retained fix reports.
type FixTrack struct {
	// ManualWake disables automatic rechecks of pending reports; the zero value enables polling.
	ManualWake bool `json:"manual_wake" yaml:"manual_wake"`

	// InitialPollDelayMs is the positive initial polling interval, in milliseconds.
	InitialPollDelayMs int64 `json:"initial_poll_delay_ms" yaml:"initial_poll_delay_ms"`

	// MaxPollDelayMs caps the polling interval and must not be below InitialPollDelayMs.
	MaxPollDelayMs int64 `json:"max_poll_delay_ms" yaml:"max_poll_delay_ms"`

	// MaxPendingChecks is the positive observation budget for an automatically polled report.
	MaxPendingChecks int32 `json:"max_pending_checks" yaml:"max_pending_checks"`
}

// Validate checks the polling intervals and observation budget, including in manual mode.
func (c FixTrack) Validate() error {
	if c.InitialPollDelayMs <= 0 {
		return fmt.Errorf("initial polling delay must be positive")
	}
	if c.MaxPollDelayMs < c.InitialPollDelayMs {
		return fmt.Errorf("maximum polling delay must not be below initial polling delay")
	}
	if c.MaxPendingChecks <= 0 {
		return fmt.Errorf("pending-check budget must be positive")
	}
	return nil
}

// FixTrackOverrides contains optional configuration for fix tracking.
type FixTrackOverrides struct {
	// ManualWake overrides the queue's inherited wake policy when present.
	ManualWake *bool `yaml:"manualWake"`

	// InitialPollDelay overrides the initial polling interval.
	InitialPollDelay *time.Duration `yaml:"initialPollDelay"`

	// MaxPollDelay overrides the maximum polling interval.
	MaxPollDelay *time.Duration `yaml:"maxPollDelay"`

	// MaxPendingChecks overrides the observation budget.
	MaxPendingChecks *int32 `yaml:"maxPendingChecks"`
}

// Apply copies base and replaces only explicitly supplied settings.
func (o FixTrackOverrides) Apply(base FixTrack) FixTrack {
	if o.ManualWake != nil {
		base.ManualWake = *o.ManualWake
	}
	if o.InitialPollDelay != nil {
		base.InitialPollDelayMs = o.InitialPollDelay.Milliseconds()
	}
	if o.MaxPollDelay != nil {
		base.MaxPollDelayMs = o.MaxPollDelay.Milliseconds()
	}
	if o.MaxPendingChecks != nil {
		base.MaxPendingChecks = *o.MaxPendingChecks
	}
	return base
}

func defaultFixTrack() FixTrack {
	return FixTrack{
		InitialPollDelayMs: (30 * time.Second).Milliseconds(),
		MaxPollDelayMs:     (15 * time.Minute).Milliseconds(),
		MaxPendingChecks:   128,
	}
}
