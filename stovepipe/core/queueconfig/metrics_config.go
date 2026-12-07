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

// MetricsConfig contains configuration for a queue's metric-collection task.
type MetricsConfig struct {
	// PeriodMs is the positive interval between observation starts, in milliseconds.
	PeriodMs int64 `json:"period_ms" yaml:"period_ms"`

	// TimeoutMs is the positive time budget for each observation, in milliseconds.
	TimeoutMs int64 `json:"timeout_ms" yaml:"timeout_ms"`
}

// Validate checks the observation interval and time budget.
func (c MetricsConfig) Validate() error {
	if c.PeriodMs <= 0 || c.TimeoutMs <= 0 {
		return fmt.Errorf("observation period and timeout must be positive")
	}
	return nil
}

// MetricsOverrides contains optional metric-collection settings.
type MetricsOverrides struct {
	// Period overrides the interval between observation starts.
	Period *time.Duration `yaml:"period"`

	// Timeout overrides the observation time budget.
	Timeout *time.Duration `yaml:"timeout"`
}

// Apply copies base and replaces explicitly supplied settings, truncated to milliseconds.
func (o MetricsOverrides) Apply(base MetricsConfig) MetricsConfig {
	if o.Period != nil {
		base.PeriodMs = o.Period.Milliseconds()
	}
	if o.Timeout != nil {
		base.TimeoutMs = o.Timeout.Milliseconds()
	}
	return base
}

func defaultMetricsConfig() MetricsConfig {
	return MetricsConfig{
		PeriodMs:  time.Minute.Milliseconds(),
		TimeoutMs: (45 * time.Second).Milliseconds(),
	}
}
